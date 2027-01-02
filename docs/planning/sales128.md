# Active-State Scaling · 128-Order Aggregate-Only Profile (`sales128`)

**Tracking issue:** [#960](https://github.com/trickle-labs/rockstream2/issues/960) · **Base revision:** `740c9c036c3ea7488e9134b5ba893e9072c4402d` · **Status:** Gate A **APPROVE WITH NOTES** (fresh-context independent review incorporated)

This document records **Gate A** for issue #960: the first binding reason 33 orders are refused in `ms147-v1/`, a comparison of the three design candidates, the selected minimal opt-in design, and deterministic resource/byte/work/version derivations. It preserves PI-01, INV-01–10, ADR 0024, `v11`, all existing `ms105-v1/`–`ms147-v1/` profiles, and all MS-147/MS-148/MS-153 physical, recovery, debt, and width-one supervised finality limits.

## 1. Objective and Matched Fixture Shape

Target query (exact existing types, PostgreSQL `numeric` scale 2, typed unordered bag semantics):

```sql
SELECT c.region, COUNT(*) AS order_count, SUM(o.amount) AS revenue
FROM customers c JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.region;
```

Matched 32- vs 128-order fixture shape (same group count and active-key structure):

- **8 distinct regions** (`r0`..`r7`, within the unchanged 16-group `Target::Sales` limit).
- **32-order arm:** 32 orders across 8 regions (**4 orders/region**, within the unchanged 31-orders-per-region limit).
- **128-order arm:** 128 orders across 8 regions (**16 orders/region**, within the unchanged 31-orders-per-region limit).
- Every order matches an existing customer row in `customers` (so all 32 / 128 orders genuinely contribute to `order_count` and `revenue`).
- Using a shared customer distribution (e.g., 16 customers, 2 per region, or 32 customers, 4 per region, or 128 customers, 16 per region — all `<= 1,024` total source rows), single-order amount/owner updates have matched affected-key fanout (`1` order, `1` or `2` groups) at both 32 and 128 orders. A separate customer-region move exercises multi-order fanout and charges all required matching orders.

## 2. First Binding Reason 33 Orders Are Refused in `ms147-v1/`

In `ms147-v1/`, `state::MS147_MAX_ORDERS` is aliased to `lifecycle::ROWS` (`32`) in [state.rs:36](../../crates/rock-cli/src/native/state.rs). The 33rd order is refused at:

1. **Seed receipt construction:** `seed_receipt_from_rows` ([state.rs:531](../../crates/rock-cli/src/native/state.rs)) returns `Err("MS-147 order capacity")`.
2. **Ordinary transaction apply:** `State::apply_bound` ([state.rs:989](../../crates/rock-cli/src/native/state.rs)) returns `Err("MS-147 order capacity")`.
3. **Cold verification:** `State::verify` ([state.rs:1730](../../crates/rock-cli/src/native/state.rs)) returns `Err("MS-147 order capacity")`.
4. **Pending lifecycle snapshot restore:** `State::restore_ms146_snapshot` ([lifecycle.rs:788](../../crates/rock-cli/src/native/state/lifecycle.rs)) returns `Err("MS-147 order capacity")`.
5. **Lifecycle backward-scan invariant:** [lifecycle.rs:13](../../crates/rock-cli/src/native/state/lifecycle.rs) has `const _: () = assert!(MS147_TURN >= super::MS147_MAX_ORDERS);` and [lifecycle.rs:1660](../../crates/rock-cli/src/native/state/lifecycle.rs) checks `turn < super::MS147_MAX_ORDERS` for `orders_first` (`ApplicationQuery::Anti | ApplicationQuery::NotIn`).

Why `ms147-v1/` caps orders at 32:

- `ms147-v1/` **unconditionally maintains per-order `b'P'` rows** (`State.paired: BTreeMap<i64, (i64, i64)>`) via `State::project` even when `Target::Sales` is selected. `State::verify` requires `orders == self.paired.len()` when unfailed ([state.rs:1741](../../crates/rock-cli/src/native/state.rs)), and `lifecycle.rs:1168` requires `orders_cut == cut` when unfailed.
- `recovery_tail::ms147_data_rows()` ([recovery_tail.rs:36-43](../../crates/rock-cli/src/native/recovery_tail.rs)) computes `2 * MAX_TX_CHANGES + 2 * groups + MS147_MAX_ORDERS + 1` (`129` for `Target::Sales` with `groups = 16`).
- `recovery_tail::MS147_MAX_CAPTURE_ROWS` (`2,114`) assumes `1,024 (C/O) + 1,024 (B) + 32 (S) + 32 (P) + 1 (0head) + 1 (catalog)`.
- `Target::Group` delivery caps `Rows::Group` at `MAX_POSITION_ROWS = 32`.

## 3. Candidate Comparison

| Criterion | A0: Unchanged `ms147-v1/` (32 orders) | **A1 (Selected): Opt-in aggregate-only `sales128` inside `ms147-v1/`** | A2: 128 orders keeping `b'P'` per-order output |
| --- | --- | --- | --- |
| Order cap | 32 (refuses 33) | **128 (refuses 129)** | 128 (refuses 129) |
| Per-order `b'P'` rows | Maintained (up to 32) | **Omitted / unsupported** (`paired` empty, `counts[2] == 0`, `orders_cut == 0`, `failed == None`) | Maintained (up to 128) |
| Allowed `Target` | `Sales`, `Group`, `View` | **`Target::Sales` only** (rejects `Group`, `View`) | `Sales` only (`Group` capped at 32) |
| Allowed `ApplicationQuery` | All 10 | **Rejects `Anti` and `NotIn`** (keeps `MS147_TURN = 32` unchanged) | Requires enlarging `MS147_TURN` to 128 |
| `orders` / `orders stale` command | Supported | **Explicitly refused** (`unsupported command`) | Supported |
| `overlap` regional `r2..r5` (`<= 16` groups) | Supported | Retained (all bounded by `<= 16` regions); `orders-1` (`b'P'`) omitted & refused | Supported |
| Hot-path order count check | `self.order_images().count()` scan | **`live_order_count` incremental counter** (reconciled in `restore` & `verify`; zero `O(|orders|)` scan on ordinary updates) | Same |
| `direct` mode | Supported | **Explicitly refused** | Supported |
| Max seed batch rows (at 1,024 source rows) | `1,024 + 16 + 32 + 3 = 1,075` | **`1,024 + 16 + 0 + 3 = 1,043`** (`-32`) | `1,024 + 16 + 128 + 3 = 1,171` (`+96`) |
| Max ordinary data WAL rows (32-change tx) | `64 + 32 + 32 + 1 = 129` | **`64 + 32 + 0 + 1 = 97`** (`<= 129`) | `64 + 32 + 32 + 1 = 129` (requires decoupling `ms147_data_rows` from `MS147_MAX_ORDERS`) |
| Max recovery capture rows | `2,114` | **`2,066`** (`<= 2,114`, `-48`) | `2,210` (`+96` — requires raising `MS147_MAX_CAPTURE_ROWS`) |
| Single-order amount update WAL rows | `4` (`O` + `S` + `P` + `0head`) | **`3` (`O` + `S` + `0head`)** | `4` (`O` + `S` + `P` + `0head`) |
| Incompatible reopen protection | Existing `ms147-v1/` checks | **Explicit `sales128` flag in sealed `0head` + `agg128-v1` catalog suffix; bidirectional mismatch refusal** | Requires new profile identity |
| Reuse of MS-148/153 `#900`/`#901`/supervision | Complete | **100% reused verbatim** (no duplicate storage engine, commit path, or prefix fork) | Same |

**Decision: Select A1.** It is strictly smaller in batch rows, capture rows, WAL rows, and serialized bytes than both A0 and A2, requires raising **zero** shared physical/recovery/version/capture constants, preserves `ms147-v1/` unchanged (still refuses 33 orders and still maintains `b'P'`), and explicitly refuses unsupported per-order targets/commands rather than silently omitting their work.

## 4. Exact Profile Identity and Changed / Unchanged Contracts

### Activation & Identity

- Selector: `ROCKSTREAM_NATIVE_SALES128=1` (opt-in; absent = `false`; any other value fails closed with `"invalid sales128 profile"`).
- Prerequisites: requires `ROCKSTREAM_NATIVE_MS147=1`, `ROCKSTREAM_NATIVE_TARGET=sales`, no `ROCKSTREAM_NATIVE_DIRECT`, and an `ApplicationQuery` other than `Anti` or `NotIn`.
- Durable identity (inside existing `ms147-v1/<db>/` path so all `#900` LIST contradiction, `#901` WAL-end agreement, MS-148 physical budget, and width-one supervision code are reused directly):
  - `State` adds `#[serde(default, skip_serializing_if = "is_false")] sales128: bool` (covered by the existing HMAC seal over serialized `State` and counts).
  - `catalog_name` appends `/agg128-v1` when `self.sales128` is true (`"{name}/ms147-v1/{query_id}/Sales/agg128-v1"`).
  - `preflight.rs` accepts optional `sales128: Option<bool>`, rejects `Some(false)`, and when `Some(true)` requires `ms147 == Some(true)` and `counts[2] == 0`.
  - `recovery_tail::decode_head` ([recovery_tail.rs:1166](../../crates/rock-cli/src/native/recovery_tail.rs)) rejects any mismatch between `state.sales128()` and the configured `sales128` mode (`Err("store/head format mismatch")`), and rejects `orders_cut != 0 || failed.is_some() || sizes[2] != 0`, non-`Target::Sales`, `direct_mode()`, or `Anti | NotIn` when `sales128` is true.
  - `recovery_tail::classify` ([recovery_tail.rs:1443](../../crates/rock-cli/src/native/recovery_tail.rs)) rejects any `[b'P', ..]` WAL record (put or tombstone) when `sales128` is active.
  - `cdc.rs` ([cdc.rs:20,875,1004,1019](../../crates/rock-cli/src/native/cdc.rs)) uses `SALES128_ORDER_ROWS = 128` and `query_bounded` for `orders` when `sales128` is active, keeping `MS147_ORDER_ROWS = 32` and the existing `query` path unchanged for `ms147-v1/`.
  - All format-equality checks in `lifecycle.rs` (`:517,1288,1304,1383,1427,1445,1460`) include `self.sales128 == prior.sales128`.
  - Plain `ms147-v1/` stores (without `sales128: true`) cannot be opened with `ROCKSTREAM_NATIVE_SALES128=1`, and `sales128` stores cannot be opened without `ROCKSTREAM_NATIVE_SALES128=1`. No migration, no new default.

### Changed Behavior (Only When `sales128` Is True)

| Surface | `ms147-v1/` (unchanged) | `sales128` (opt-in) |
| --- | --- | --- |
| Order cap (`seed_receipt_from_rows`, `apply_bound`, `verify`, `restore_ms146_snapshot`) | `32` (`MS147_MAX_ORDERS`), refuses `33` | `128` (`SALES128_MAX_ORDERS`), refuses `129` |
| Per-order projection `b'P'` (`State::project`) | Writes/updates/deletes `b'P'` and `orders_cut` | Skipped; `paired` empty, `counts[2] == 0`, `orders_cut == SourceEnd(0)`, `failed == None` |
| `State::verify` & `lifecycle::validate_lifecycle` | Requires `orders == paired.len()` and `orders_cut == cut` when unfailed | Requires `paired.is_empty()`, `orders_cut == SourceEnd(0)`, `failed == None`, and `orders <= 128` |
| `State::restore` `[b'P', ..]` record | Accepted up to `counts[2]` | Rejected (`counts[2] == 0`) |
| `State::result("orders" | "orders stale")` | Returns paired rows | Returns `{"error":"unsupported command"}` |
| `recovery_tail::sales128_data_rows()` | Uses `ms147_data_rows() = 129` (Sales) / `161` (other) | `SALES128_MAX_ORDINARY_DATA_VERSIONS = 2 * 32 + 2 * 16 + 0 + 1 = 97` (`<= 129`, threaded from verified `sales128` identity; #964) |
| `recovery_tail::sales128_pending_rows(current, snapshot)` | Uses `ms147_data_rows() = 129` | Uses `sales128_data_rows() = 97` (threaded from verified `sales128` identity; #964) |
| `ProfileVersionLedger` (per-`Authority`) | Uses `MS147_MAX_ORDINARY_DATA_VERSIONS = 129` | Uses verified `sales128` identity (`97` for `sales128`, `129` unchanged for all other profiles; #964) |

### Unchanged Contracts

- `MS147_MAX_ORDERS = 32` remains unchanged for `ms147-v1/` (still refuses 33 orders).
- `MS147_SOURCE_ROWS = 1,024`, `MS147_SOURCE_BYTES = 65,536`, `MAX_TX_CHANGES = 32`, ordinary transaction bytes `16 KiB`.
- `Target::Sales` limits: `16` regions max, `1..=31` orders per region.
- `MS147_MAX_BATCH_ROWS = 1,185`, `MS147_MAX_CAPTURE_ROWS = 2,114`, `MS147_MAX_ORDINARY_DATA_VERSIONS = 129`, `MS147_MAX_SURVIVING_HEADS = 128`.
- `ONLINE_VERSIONS = 8,192`, `ONLINE_HEAD = 96 KiB`, `ONLINE_WAL = 512 KiB`.
- `MS147_LIMITS` (per-kernel: `input_rows = 1,024`, `state_rows = 1,184`, `output_rows = 64`, `bytes = 8 MiB`, `work = 1.5B`).
- `MS147_AGGREGATE_LIMITS` (`input_rows = 1,024`, `state_rows = 7,392`, `output_rows = 1,024`, `bytes = 32 MiB`, `work = 4B`).
- `MS147_RECOVERY_WORK = 2B`, `DRAIN_WORK = 256 KiB`, `OPEN_WORK = 768 KiB`, `BUILD_WORK = 1 MiB`.
- Physical pools (`O`, `R`, `B`, `C`, `H`, `G`, `T`), pressure (`1,536 / 160 MiB`), hard stop (`2,560 / 256 MiB`), settlement (`<= 64 / 8 MiB`), `RSS = 384 MiB`.
- `v11`, `ms105-v1/`–`ms146-v1/`, width-one supervised finality/custody, zero new version credits, no warm replenishment, no MS-200 reopening.

## 5. Deterministic Resource & Byte Derivations

### Encoded Source Bytes (worst-case & matched fixture)

All canonical row sizes below include the 9-byte key (`b'C'` or `b'O'` + 8-byte big-endian `i64` ID) plus compact `serde_json` value bytes:

- Canonical `Row::C` (`b'C'` + 8-byte ID + `{"C":[id,"region"]}`):
  - Short region (`id=1, "r0"`): `9 + 14 = 23 B`.
  - Typical 32-byte ASCII region (`id=1, "a"*32`): `9 + 44 = 53 B` (original table used conservative `56 B`).
  - Extreme `i64::MIN` + 32-byte ASCII region: `9 + 63 = 72 B`.
  - Extreme `i64::MIN` + 32 `"` quotes (JSON-escaped): `9 + 95 = 104 B`.
  - Extreme `i64::MIN` + 32 control bytes (`\u0001`, 6 bytes each): `9 + 223 = 232 B` (matches [evidence/ms148/funding.md](../../evidence/ms148/funding.md) `223 B` value bound).
- Canonical `Row::O` (`b'O'` + 8-byte ID + `{"O":[id,cid,amt]}`):
  - Typical (`1, 1, 100`): `9 + 15 = 24 B` (original table used conservative `39 B`).
  - Extreme `i64::MIN` IDs + positive `DECIMAL(18,2)` (`999_999_999_999_999_999`): `9 + 68 = 77 B`.
  - Extreme `i64::MIN` IDs + negative `DECIMAL(18,2)` (`-999_999_999_999_999_999`) or positive `i64::MAX`: `9 + 69 = 78 B`.
  - Unconstrained `i64::MIN` × 3: `9 + 70 = 79 B`.
- **Matched fixture (`128 C + 128 O`, typical 32-byte ASCII regions):** `128 * 53 + 128 * 24 = 9,856 B` (earlier conservative `56/39` estimate: `12,160 B`, `18.6%` of `65,536 B`).
- **Full `896 C + 128 O`, typical 32-byte ASCII regions:** `896 * 53 + 128 * 24 = 50,560 B` (earlier conservative `56/39` estimate: `55,168 B`, `84.2%` of `65,536 B`).
- **Full `896 C + 128 O`, extreme `i64::MIN` + 32-byte ASCII / `78 B` orders:** `896 * 72 + 128 * 78 = 74,496 B` (**exceeds `MS147_SOURCE_BYTES = 65,536 B`** and fails closed at runtime). Full 1,024-row capacity is therefore **not** guaranteed for arbitrary extreme IDs/escaped regions.

### WriteBatch, Capture & Version Debt

All formulas below match [`ProfileVersionLedger`](../../crates/rock-cli/src/native/recovery_tail.rs) exactly (`#964` reconciliation):

- `build_cycle_versions_for_data(N, d) = (N + 1) + pending_extension_versions_for_data(0, N, d) = 2 * N + 1 + 6 * d + 6` (`2 * N + 6 * d + 7`).
  - **Actual legacy production ledger reservation (`ProfileVersionLedger::from_verified` / `build_cycle_versions`):** uses `MS147_MAX_ORDINARY_DATA_VERSIONS = 129`, giving **`2,829`** at `N = 1,024` (earlier table misstated `2,701` using `2*(N+1) + 5*d + 6`, undercounting by `128`).
  - **Actual `sales128` production ledger reservation (`ProfileVersionLedger::from_verified_profile(..., true)`):** uses `SALES128_MAX_ORDINARY_DATA_VERSIONS = 97`, giving **`2,637`** at `N = 1,024` (earlier table misstated `2,541`, undercounting by `96`).
  - **Hypothetical `d = 161` calculation (not used by `ProfileVersionLedger`):** `ms147_data_rows()` returns `161` only for non-`Target::Sales` `ms147-v1/` sequence/pending-row sizing (`db.rs`), whereas `ProfileVersionLedger` always uses `129` (non-`sales128`) or `97` (`sales128`). At hypothetical `d = 161`, `2*N + 1 + 6*d + 6 = 3,021` (earlier table misstated `2,861`, undercounting by `160`).
- `pending_extension_versions_for_data(tail_len, N, d) = (4 - tail_len) * d + (N + d) + 6 + d`:
  - `N = 1,024, d = 129` (actual legacy production `ProfileVersionLedger`): `tail 0..=4` -> `1,804 / 1,675 / 1,546 / 1,417 / 1,288`.
  - `N = 1,024, d = 161` (hypothetical calculation only, not used by `ProfileVersionLedger`): `tail 0..=4` -> `1,996 / 1,835 / 1,674 / 1,513 / 1,352`.
  - `N = 1,024, d = 97` (actual `sales128` production `ProfileVersionLedger`): `tail 0..=4` -> `1,612 / 1,515 / 1,418 / 1,321 / 1,224`.
- Tightening `sales128` prospective reservation from `129` to `97` (`#964`) lowers **admission thresholds only** (`-32` ordinary data, `-64..-192` pending extension, `-192` build cycle). It creates **zero** new version credits, does not change `ONLINE_VERSIONS = 8,192`, and does not change any actual `wal_rows` debit.

| Metric | Worst-case `ms147-v1/` (`N=1,024`, `O=32`) | Worst-case `sales128` (`N=1,024`, `O=128`) | Matched `sales128` (`128 C + 128 O`, 8 regions) | Ceiling |
| --- | ---: | ---: | ---: | ---: |
| Seed WriteBatch rows (incl. `catalog`, `owner`, `0head`) | `1,075` | `1,043` | `267` | `1,185` |
| Seed non-owner version debt | `1,074` | `1,042` | `266` | `8,192` |
| Ordinary 32-change data WAL rows | `129` (Sales) / `161` (other) | `97` | `<= 97` | `129` |
| Single-order amount update WAL rows | `4` | `3` | `3` | `129` |
| Inline B-cancel data batch rows | `1,153` (`data=129 + 1,024 B`; `1,185` for `groups=32`) | `1,121` | `<= 353` | `1,185` |
| Recovery live-key capture rows | `2,114` | `2,066` | `522` (`<= 530`) | `2,114` |
| Pending reserve `pending_rows(N, None)` | `2,185` (Sales `d=129`) / `2,217` (other `d=161`) | `2,153` | `617` | `8,192` |
| Pending reserve `pending_rows(N, Some(N))` | `1,289` (Sales `d=129`) / `1,353` (other `d=161`) | `1,225` | `457` | `8,192` |
| Full Build cycle debt (`2*N + 1 + 6*d + 6`) | `2,829` (Sales `d=129`; `3,021` other `d=161`) | `2,637` (`d=97`) | `1,101` (`N=256, d=97`) | `8,192` |
| Surviving online `0head`s | `<= 128` | `<= 128` | `<= 128` | `128` |
| Per-kernel `JoinCountEngine` state rows | `1,184` | `1,184` | `<= 352` | `1,184` |
| Aggregate state rows | `7,392` | `7,392` | `<= 7,392` | `7,392` |
| Aggregate work (fresh / recovery) | `<= 4B / <= 2B` | `<= 4B / <= 2B` | `<= 4B / <= 2B` | `4B / 2B` |

### Retained `896C+128O` Recovery Route Observation (`#962` / `#964`)

- `Ms147Route::RESTORE = 425,588,092` is a **pre-open minimum remaining-work threshold** checked by `Counters::check_ms147_route(route)` in `db.rs:671` before writer epoch claim (not a hard cap on restore cost, and not the `1,449,957,144` spendable balance `MS147_CONSTRUCTION - FIXED`).
- On `#962` (`cdb9ab8f`), the `896C + 128O` (`1,024`-row) component cold-restore witnesses used `463,799,671` (short regions, `+9.0%` over `RESTORE`) and `505,959,415` (32-byte regions, `+18.9%` over `RESTORE`), fitting inside `MS147_CONSTRUCTION - FIXED = 1,449,957,144` (`32.0%` / `34.9%`).
- Full `896C + 128O` recovery completion inside all routes is **not** claimed.

### Static Screen for a Hypothetical 256-Order Profile (`#964`)

- `Target::Sales` enforces `<= 16` distinct regions and `1..=31` orders per region (`delivery/output.rs:80,119,124`).
- `8 regions × 31 orders/region = 248` max orders, which **first binds before 256**. A hypothetical 256-order profile would therefore require **`>= 9` regions** at cap `31` (`9 × 31 = 279` max, still within the 16-region ceiling). No 256-order profile is implemented or authorized.

### Conclusion

**Gate A result: GO (Candidate A1), scoped to the admitted `sales128` subset — not a full `1,024`-row envelope fit.** Raising active-order capacity from 32 to 128 genuinely contributing orders requires no increases to shared MS-147/MS-148/MS-153 physical, recovery, version-debt, batch, capture, head, kernel, or aggregate limits when scoped to the opt-in aggregate-only `sales128` profile (omitting `b'P'` per-order output and refusing incompatible targets, queries, commands, and reopens). However, full `896C + 128O` (`1,024`-row) coverage is **not** claimed:
- Extreme canonical encodings (`896 * 72 + 128 * 78 = 74,496 B`) exceed `MS147_SOURCE_BYTES = 65,536 B` and fail closed at runtime.
- Retained `#962` component cold-restore witnesses at `896C + 128O` (`463,799,671` short / `505,959,415` 32-byte) exceed the pre-open `Ms147Route::RESTORE = 425,588,092` minimum remaining-work threshold, even though both fit inside the `1,449,957,144` spendable balance (`MS147_CONSTRUCTION - FIXED`).
- Full-route `896C + 128O` recovery completion remains unproved.
