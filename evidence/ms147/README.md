# MS-147 · Larger-State Admission and Recovery Evidence

[Tracking issue #765](https://github.com/trickle-labs/rockstream2/issues/765) · [Specification](../../docs/planning/ms147.md) · [Sanitized report](report.json) · [Diagnostic driver](../../scripts/native_ms147_diagnostic.py) · [Reducer](report.py) · [MS-146 baseline](../ms146/README.md) · [G2 Quint models](../../models/g2/README.md)

**Status:** **Formally accepted** at `main` `c59315d88013715007ce61a5d5ec4d1b44cd10d5` for the opt-in `ms147-v1/` 1,024-row developer profile ([maintainer acceptance](https://github.com/trickle-labs/rockstream2/issues/765#issuecomment-8091371197)), covering Gate 2 ([PR #768](https://github.com/trickle-labs/rockstream2/pull/768), `0e226d53`), Phase B ([PR #769](https://github.com/trickle-labs/rockstream2/pull/769), `7c0ef5b2`), and Phase C ([PR #770](https://github.com/trickle-labs/rockstream2/pull/770), `c59315d8`). **This acceptance does not extend to production qualification, cloud-provider qualification, unsupported workload sizes, or a successor milestone.** This evidence validates the opt-in `ms147-v1/` developer profile up to its `1,024`-row (`<= 32` orders, `<= 64 KiB` canonical source bytes) envelope under unchanged physical ceilings (`768` objects, `48 MiB`, `384 MiB` RSS, `512 KiB` WAL reserve, `8,192` online versions, `96 KiB` `0head`, `256 KiB` `DRAIN_WORK`, `768 KiB` `OPEN_WORK`), preserving SlateDB `0.18.1`, [ADR 0024](../../docs/adr/0024-object-native-commit.md), [PI-01](../../docs/planning/requirements.md#binding-product-invariants-p0), `v11`, `ms105-v1/` through `ms146-v1/`, default-off MS-110 source replacement, and paused MS-200 unchanged.

**Maintenance after acceptance.** The [PI-01 incident and compatibility repair](../ms148/prefix.md#compatibility-repair) concern private indexed Anti and NOT IN reconstruction. Historical MS-147 acceptance and measurements stand. Affected promotion, L3, L4, dependent L6 and Phase B remain on hold pending the complete funding and supervision proof.

---

## 1. Provenance & Pinned Identities

| Artifact | Verified Identity |
| --- | --- |
| Gate 1 design & probes | Integrated on `main` at `b19008843b1e3af98e2396086b6f203e8d54d462` |
| Gate 2 resource contract (`PR #768`) | Integrated on `main` at `0e226d530448ed3d2d6e8bda16ec92b725032822` |
| Phase B production implementation (`PR #769`) | Integrated on `main` at `7c0ef5b247ba4b794afc0305be6e2ec2e3dbcf6d` (candidate `05f414e4dc49a132ea8924363a1907cab5952077`, 5/5 hosted CI passed, fresh-context `Gemini Neon (High)` approved) |
| Phase C formal models, Stage 1–3 evidence & docs (`PR #770`) | Integrated on `main` at `c59315d88013715007ce61a5d5ec4d1b44cd10d5` (candidate `f665d066eca6d80494890c5d6ed7c7fc9bf178af`, 5/5 PR CI + 3/3 post-merge `main` CI passed, fresh-context `Gemini Neon (High)` approved; formally accepted in [#765](https://github.com/trickle-labs/rockstream2/issues/765#issuecomment-8091371197)) |
| Live campaign source revision | `55c3db366799245e93c70e4836fea6792c2d1a89` (branch `ms147/phasec-models-and-evidence`, zero Rust production changes beyond `7c0ef5b2`) |
| Source tree pin SHA-256 | `f4191f25d790bdace2aab55c24cd354d4e215de14272d6761a0cdcddb794d172` |
| Unmodified debug binary SHA-256 (`--features test-publication-gate`) | `0a9a60297713a7c2ceed0045a25f1c0fe06e9cdfe66e94465a54f208edf57edf` |
| Private live JSONL trace (`4,207` lines, `6,432,316` B) | SHA-256 `f9e9bb34e8df2c3a428cfa791383cbf13aabf8fd3a3a4347ea984c44a6507520` |
| PostgreSQL 18.7 & settings pin | `server_version_num = 180007`, settings SHA-256 `5c07ee5cf774cbd4a27ee152c00d361ae10d163b9804ddbdc5671640b7178086` |
| Pinned Silo image & local Docker daemon | `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`, daemon `5cfbcc23-d323-498f-a0bd-d841b48ff27a Docker Desktop 29.10.1` |
| Formal Quint toolchain | Pinned Quint `0.35.0` (`models/g2/package-lock.json`); Apalache `0.63.0` runs in hosted `proofs` CI |

---

## 2. Stage 1 & Stage 2a–2b Live Comparison (`32` vs. `256` vs. `1,024` Rows on `ms147-v1/`)

Seven fresh isolated fixtures executed in the preregistered progressive and counterbalanced schedule:
`control32-0` (Stage 1: `31 → 32` rows) → `intermediate256-0` (Stage 2a: `255 → 256` rows) → `target1024-0`, `target1024-1`, `control32-1`, `control32-2`, `target1024-2` (Stage 2b: `1,023 → 1,024` rows, `+992` unrelated 32-byte customers relative to Stage 1).

Because all three scales include customer `9`, **all three arms produce 100% identical outputs across all 12 cuts including Window 3 `D1` and `D2`**, cleanly isolating the pure effect of `+992` unrelated source rows with zero output confounding. Every fixture exercises:
- five base results (`sales`, `orders`, `r2`–`r5`) plus Q4 `EXISTS` (`Semi`, `Plan::Indexed` Build 1 and `Plan::Indexed` Build 2 replacement);
- SQLite transactional delivery (`register`, `snapshot`, 12 incremental deliveries, `renew` in Window 2, `cancel`);
- Window 3 `SIGKILL` after transaction `B` → `inspect-stale` → `drain_process(Low, 896)` → `1.2 s` age wait → cold resume → post-recovery `B` delivery before the 33 s `D1` deadline → first cold update (`D1`) and retraction (`D2`);
- three settlement/compaction drains verifying physical WAL deletion, prior L0 disappearance, and `< 18` settled objects.

All 7 fixtures passed every invariant (`observed: true`, `issues: []`, `12/12` offered/published transactions, `0` transport retries, maximum schedule lateness `11.287 ms <= 100 ms`, `100%` `cleanup_verified`).

### 2.1 Paired Comparison (`control32` vs. `target1024`, `+992` Unrelated Customers, `3` Counterbalanced Pairs) & Stage 2a (`256`-Row Gate)

| Metric | Stage 1 `control32` median (`31→32`) | Stage 2a `intermediate256-0` (`255→256`) | Stage 2b `target1024` median (`1,023→1,024`) | Median Δ (`1,024 − 32`) | Target / Control |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Warm incremental locality (12 cuts across restart)** | | | | | |
| `copied_images_median` *(whole-source copies per apply)* | **`0.0`** | **`0.0`** | **`0.0`** | **`0.0`** | **`1.000×`** |
| `staged_row_clones_median` | **`9.0`** | **`9.0`** | **`9.0`** | **`0.0`** | **`1.000×`** |
| `affected_keys_median` / `probes_median` / `visits_median` | **`2 / 14 / 6`** | **`2 / 14 / 6`** | **`2 / 14 / 6`** | **`0 / 0 / 0`** | **`1.000×`** |
| `warmup_head_serialized_bytes` *(compact `sequence=1` `SeedReceipt` `0head`)* | **`1,787 B`** | **`1,782 B`** | **`1,793 B`** | **`+6 B`** | **`1.003×`** |
| `warmup_data_put_bytes` *(1-batch `b'C'/b'O'` seed + `0head`)* | `3,888 B` | `14,122 B` | `49,488 B` | `+45,600 B` | `12.728×` |
| `head_serialized_bytes` *(12 warm data `0head`s)* | **`26,921 B`** | **`26,953 B`** | **`26,971 B`** | **`+54 B`** | **`1.002×`** |
| `data_put_bytes` *(12 warm data batch PUTs)* | **`27,821 B`** | **`27,853 B`** | **`27,871 B`** | **`+54 B`** | **`1.002×`** |
| `control_commits_work` *(ack/renew/protect/release/cancel)* | `20` | `20` | `20` | `0` | `1.000×` |
| `control_serialized_bytes_work` / `control_put_bytes_work` | **`42,073 B`** | **`42,122 B`** | **`42,156 B`** | **`+91 B`** | **`1.002×`** |
| `control_serialized_bytes_total` *(incl. 7 `sequence=1` warmup controls)* | **`56,359 B`** | **`56,353 B`** | **`56,448 B`** | **`+89 B`** | **`1.002×`** |
| `control_put_bytes_total` *(incl. `b'B'` puts on warmup `Build 1` & `Build 2`)* | `58,871 B` | `79,343 B` | `150,148 B` | `+91,277 B` | `2.550×` |
| `commit_to_read_ms_median` / `matched_commit_to_read_ms_median` | `214.9 / 218.5 ms` | `215.0 / 215.0 ms` | `226.9 / 227.6 ms` | `+16.0 / +14.6 ms` | `1.056× / 1.041×` |
| `commit_to_client_ms_median` *(12 cuts incl. W3 B recovery)* | `224.8 ms` | `225.3 ms` | `237.0 ms` | `+17.2 ms` | `1.054×` |
| **Remote bytes, requests & physical maintenance** | | | | | |
| `work_put_bytes` *(all work-phase Silo PUTs incl. L0/compacted SSTs)* | `93,569 B` | `118,432 B` | `189,553 B` | `+95,984 B` | `2.026×` |
| `total_put_bytes` *(full lifecycle incl. seed/warmup/drains)* | `209,713 B` | `372,638 B` | `928,763 B` | `+718,783 B` | `4.429×` |
| `proxy_peak_bytes` (`proxy_peak_objects`, ceiling `768` / `48 MiB`) | `61,090 B` (`36`) | `194,717 B` (`38`) | `634,169 B` (`37`) | `+573,079 B` (`+1`) | `10.381×` |
| `settled_bytes_max` (`settled_objects_max`, ceiling `18` / `3.25 MiB`) | **`19,401 B` (`11`)** | **`35,874 B` (`12`)** | **`88,680 B` (`12`)** | `+69,280 B` (`+1`) | `4.571×` |
| `total_proxy_requests` / `work_proxy_requests` / `drain_proxy_requests` | `4,314 / 899 / 2,417` | `4,282 / 835 / 2,462` | `4,377 / 906 / 2,395` | `+63 / -3 / +24` | `1.015× / 1.008× / 0.991×` |
| `transport_retries` | `0` | `0` | `0` | `0` | `1.000×` |
| **Cold recovery (PI-01 complete local loss), CPU & RSS** | | | | | |
| `init_ready_ms` / `indexed_build1_ms` / `indexed_replace_ms` | `413.6 / 36.6 / 42.0 ms` | `476.3 / 45.4 / 51.2 ms` | `911.6 / 67.6 / 81.3 ms` | `+475.8 / +31.5 / +36.2 ms` | `2.204× / 1.848× / 1.935×` |
| `activation_work` *(vs. `2,000M` recovery cap)* | **`354.53M`** | **`417.31M`** | **`695.13M`** | `+340.59M` (`343k/row`) | **`1.961×`** (`34.8%` of cap) |
| `inspect_plus_resume_ms` (`inspect_stale` / `resume`) | `1,254.8 ms` (`226.5 / 1,028.3`) | `1,411.9 ms` (`224.1 / 1,187.8`) | **`1,393.3 ms`** (`315.1 / 1,065.8`) | `+107.3 ms` | **`1.110×`** |
| `offline_drain_ms` / `total_ex_age_wait_ms` | `204.3 / 1,457.3 ms` | `222.6 / 1,634.5 ms` | `360.5 / 1,760.9 ms` | `+138.5 / +245.8 ms` | `1.765× / 1.208×` |
| `first_cold_update_ms` *(W3 `D1` after cold resume)* | `216.4 ms` | `212.8 ms` | **`227.5 ms`** | `+11.2 ms` | **`1.052×`** |
| `worker_exit_peak_rss_bytes` *(vs. `384 MiB` cap)* | `37.57 MB` (`35.8 MiB`) | `39.11 MB` (`37.3 MiB`) | **`42.58 MB` (`40.6 MiB`)** | `+5.01 MB` | **`1.133×`** (`10.6%` of cap) |
| `work_worker_cpu_s` / `worker_exit_cpu_seconds` | `1.03 / 4.207 s` | `1.21 / 6.239 s` | `1.09 / 5.074 s` | `+0.02 / +0.610 s` | `1.058× / 1.206×` |
| `postgres_comparator_total_ms` *(12-cut PG 18.7 batch baseline)* | `28.4 ms` | `30.1 ms` | `36.1 ms` | `+7.7 ms` | `1.272×` |

Per-operation proxy totals (`GET`, `HEAD`, `LIST`, `PUT`, `DELETE`, `MULTI_DELETE`) and Window 3 settled inventory breakdowns by object class (`compacted`, `wal`, `manifest`, `compactions`, `other`) are recorded for every fixture in [`report.json`](report.json). For `target1024-2`, Window 3 settled inventory is `11` objects (`88,681 B`): `4` compacted SSTs (`80,252 B`), `3` WAL files (`6,757 B`), `1` manifest (`1,162 B`), `1` compactions file (`506 B`), and `2` markers (`4 B`); `settled_objects_max = 12 < 18` reflects Window 1's `5` compacted SSTs (`12` objects, `88,620 B`; Window 2 had `3` compacted SSTs / `10` objects).

### 2.2 Attribution Notes

- **Compact `SeedReceipt` eliminated `sequence == 1` warmup control scaling:** In MS-146, adding `+26` rows inflated `control_serialized_bytes_total` by `+21.9%` (`+12,147 B`) because all 7 `sequence == 1` warmup controls re-serialized the inline bootstrap `receipt.2`. In MS-147, adding `+992` rows changed `warmup_head_serialized_bytes` by `+6 B` (`1,787 → 1,793 B`, `1.003×`) and `control_serialized_bytes_total` by `+89 B` (`56,359 → 56,448 B`, `1.002×`).
- **Warm data and control commits remain `O(1)` in unrelated rows (`+0.2%`):** Across 32× larger source state, `head_serialized_bytes` (`+54 B`, `1.002×`), `data_put_bytes` (`+54 B`, `1.002×`), `control_serialized_bytes_work` (`+91 B`, `1.002×`), `copied_images` (`0.0`), `staged_row_clones` (`9.0`), `affected_keys` (`2.0`), `probes` (`14.0`), and `visits` (`6.0`) remain flat.
- **Why `work_put_bytes` (`2.026×`) and `total_put_bytes` (`4.429×`) grow with total source rows while `data_put_bytes` (`1.002×`) is flat:** `data_put_bytes` measures the logical WAL `WriteBatch` payload written by Rockstream on the 12 warm data transactions (`27,871 B`). `work_put_bytes` and `total_put_bytes` measure all physical Silo `PUT`s including SlateDB L0 flushes, background compaction rewrites of the `~55 KiB` base customer SST, and the `2 × 1,023` keyed `b'B'` snapshot rows written during warmup `Build 1` and `Build 2` (`control_put_bytes_total - control_serialized_bytes_total = 93,700 B` for `2,046` `b'B'` puts).

---

## 3. Stage 2c–2g Variations & Independent One-Over Refusal Boundaries

All five additional live fixtures passed (`observed: true`, `issues: []`, `cleanup_verified: true`) on exact commit `55c3db366799245e93c70e4836fea6792c2d1a89`:

| Stage | Fixture | Verified Live Outcome |
| --- | --- | --- |
| **Stage 2c** | `boundary_1025` (`1,022 C + 3 O = 1,025` rows) | Fail-closed in `94.6 ms` (`exit_code = 1`, `refusal_guard = "snapshot count"`), **`0` nonempty WAL objects (`0 B`), `0` compacted SSTs** (`7` total bucket objects = empty metadata + `0`-byte WAL fence). |
| **Stage 2d** | `lifecycle_variation` (`1,023` seed rows) | `Build 1 → Activate` (`Plan::Indexed`), `Build 2 → 4` pending tails + 5th-tail inline cancel (`status = "cancelled"`, `reason = "capacity"`, `0` leaked `b'B'` keys), `Build 3 → Activate`, **`Build 4` refused by `ProfileVersionLedger`** (`{"status": "rejected"}`), `Drop` → `SIGKILL` → `inspect-stale` → `drain_process(Low, 896)` → cold reopen (ledger reinitialized from verified surviving versions) → `Build 5 → Activate` (`Plan::Indexed`, `activation_work = 712.11M < 2,000M`) → post-rebuild CDC update (`TX_B`) verified (`6.20 s`). |
| **Stage 2e** | `affected_key_and_output_variations` (`995 → 1,024` rows) | **Affected-key variation** at fixed `995` rows: `1` key (`affected_keys = 1, probes = 8, visits = 4, copied_images = 0, staged_row_clones = 3, head = 1,923 B, put = 1,954 B`) vs. `16` keys (`affected_keys = 16, probes = 70, visits = 6, copied_images = 0, staged_row_clones = 48, head = 3,643 B, put = 4,283 B`). **Output variation**: `3 orders / 2 regions (head = 1,923 B)` → `17 orders / 16 regions (head = 6,145 B, put = 6,649 B)` → exact `32 orders / 16 regions / 1,024 rows (head = 6,184 B, put = 6,724 B)`, confirming `O(\|Output\|)` `0head` attribution cleanly distinct from unrelated source rows. |
| **Stage 2f** | `boundary_33_orders` (`990 C + 33 O = 1,023 <= 1,024` rows) | Isolates the `32`-order cap independently of `1,024` total rows: fail-closed at PostgreSQL wire decode in `106.2 ms` (`exit_code = 1`, `refusal_guard = "postgres row count"`, `setup.sql.query` `max_rows = 32`), **`0` nonempty WAL objects (`0 B`), `0` compacted SSTs**. |
| **Stage 2g** | `boundary_17_sales_groups` (`992 C + 18 O = 1,010 <= 1,024` rows, `17` regions `> 16`) | Isolates the preserved `Target::Sales` `16`-group delivery output cap independently of both `1,024` rows and `32` orders: fail-closed in `527.8 ms` (`exit_code = 1`, `refusal_guard = "sales output capacity"`, `state/delivery/output.rs:80`), **`0` nonempty WAL objects (`0 B`), `0` compacted SSTs**. |

---

## 4. Stage 3 · 10,000-Row Static Screen & Refusal

Per [`docs/planning/ms147.md`](../../docs/planning/ms147.md#stage-3--10000-row-static-screen-and-refusal), no live 10,000-row run was launched (`live_execution_attempted: false`, `admitted: false`). The recorded static refusal in [`report.json`](report.json) verifies three binding ceilings:
1. **`ONLINE_VERSIONS = 8,192`:** `10,000` distinct live source versions alone exceed `8,192` before `b'B'` snapshots, output, owner records, or tombstones.
2. **`MS147_SOURCE_ROWS = 1,024`:** `10,000` rows exceed the admitted `1,024`-row profile cap.
3. **`MS147_SOURCE_BYTES = 65,536 B` (`64 KiB`):** Representative 32-byte regions require `558,773 B > 65,536 B`, exceeding `256-KiB DRAIN_WORK` and `512-KiB ONLINE_WAL` for `b'B'` snapshots.

Both `ms146-v1/` (`32` rows) and `ms147-v1/` (`1,024` rows) remain preserved unchanged. Reopening `10,000` rows requires a separately authorized physical/recovery contract decision outside MS-147.

---

## 5. Formal Verification Summary (`models/g2/`)

All three G2 Quint specifications were extended for MS-147 (`models/g2/README.md`, `models/g2/check.sh`) while preserving every existing MS-110, MS-120, and MS-146 test and invariant:
- **`models/g2/reconstruction.qnt`:** Compact sequence-1 `SeedReceipt` (`seedPresent`, `seedCount`, `seedBytes`, `seedDigest`), sequence-1-only digest lifetime (`seedLifetime`), head compaction (`compacted`) with Layer-3 final-keyspace validation, and `format == 147` isolation. **23/23 tests passing** (11 MS-146 + 4 positive + 8 negative MS-147), exact `reconstruction.py` / `reconstruction.traces` match, local 1,000-sample `safe` run passed; `models/g2/check.sh` runs Apalache `0.63.0` bounded symbolic verification (`--invariant safe --max-steps 12`) in hosted `proofs` CI.
- **`models/g2/lifecycle.qnt`:** Keyed `b'B'` snapshot pairing (`bCount`, `bOp`, `bCorrupt`), `Plan::Indexed` lock (`indexedLocked`, `plan == 1`), conservative `ONLINE_VERSIONS = 8,192` version-debt ledger (`seedVersions = 1,090`, `fullCycleVersions = 2,694`, `bControlVersions = 1,025`, `ordinaryDataVersions = 129`, `inlineCancelVersions = 1,153`), and `compactReopen`. **24/24 tests passing** (17 MS-120 + 2 positive + 5 negative MS-147), 1,000-sample `safe` run passed.
- **`models/g2/maintenance.qnt`:** Surviving online heads (`<= 128`), online versions (`<= 8,192`), `2B` recovery work budget (`workUsed <= 2,000` million with `cleanupWork = 100` reserve), and `compact`. **15/15 tests passing** (10 MS-110 + 2 positive + 3 negative MS-147), 1,000-sample `safe` run passed.

---

## 6. Review Provenance & Historical Disclosures

Per `VERIFICATION.md` (*"a later passing run does not by itself explain an earlier failure"*) and `docs/planning/ms147.md` §9–10:
- **Phase B (`PR #769`, `05f414e4`, merged at `7c0ef5b2`):** Approved by fresh-context `Gemini Neon (High)` reviewer after resolving Blocking Finding #1 (format-parameterized `activation_work_for_format`, `recovery_tail` work charges, compile-time fresh aggregate work assertion, cold-drain precharges) and 4 non-blocking findings; 5/5 hosted CI checks passed.
- **Phase C pre-execution admission (`64c9845d` → `5f0036cc` → `73aa040b` → `55c3db36`):** Fresh-context `Gemini Neon (High)` reviewer rejected `64c9845d` with 3 blocking findings (`report.py` plain-text `exit ...` parsing via `ms145_report.load()`, missing Stage 2e/2f affected-key & output variations, and missing §9 per-op/class/rate reducer exports and segment hygiene checks), approved `5f0036cc`, and re-approved `73aa040b` and `55c3db36`.
- **Earlier live campaign runs preserved honestly:**
  1. First live run on `5f0036cc` passed all 7 counterbalanced Stage 1 / Stage 2a–2b fixtures, Stage 2c (`1,025`-row refusal), Stage 2d (`1,023`-row lifecycle variation), and the Stage 2e affected-key sub-test (`1` vs. `16` keys), then failed closed during Stage 2e when inserting a 17th distinct `sales` region because `state/delivery/output.rs:80` enforces the preserved `Target::Sales` `16`-group output cap (`"sales output capacity"`). Commit `73aa040b` bounded Stage 2e to exact `16` regions / `32` orders / `1,024` rows and added Stage 2g to empirically verify the `17`-group refusal (`527.8 ms`, `0` nonempty WAL/SSTs).
  2. Second live run on `73aa040b` passed all 7 counterbalanced fixtures plus Stage 2c, 2d, and 2e, and failed Stage 2f's guard-string assertion because `cdc.rs` refused the 33rd order even earlier at PostgreSQL wire decode (`setup.sql.query` `max_rows = 32` → `"postgres row count"`, `exit_code = 1`, `0` nonempty WAL/SSTs) before reaching `append_snapshot_for_format`. Commit `55c3db36` matched `"postgres row count"` in the stderr guard list, and the final unified 12-live-fixture + Stage 3 campaign ran cleanly end-to-end (`exit 0`, `observed: true`, `issues: []`, `trace_sha256 = f9e9bb34...`).

---

## 7. Strategic Next Decision (`docs/planning/ms147.md` §11)

Measured evidence across `32 → 256 → 1,024` rows identifies the actual next binding limits cleanly:
1. **Hard physical/version ceiling beyond `1,024` rows (`ONLINE_VERSIONS = 8,192` and `S_max = 64 KiB` / `DRAIN_WORK = 256 KiB`):** At `1,024` rows, eager cold `activation_work` is only `695.1M / 2,000M` (`34.8%`), `inspect_plus_resume` is `1.39 s`, and peak RSS is `40.6 MiB / 384 MiB` (`10.6%`). Neither eager cold reconstruction nor RAM is the binding limit at `1,024` rows — **the conservative `ONLINE_VERSIONS = 8,192` debt budget (which refused Build 4 at `1,023` rows) and the `64-KiB` canonical source-byte / `256-KiB` `DRAIN_WORK` compaction/WAL budget bind first**, and statically refuse `10,000` rows.
2. **Output-cardinality bounds (`Target::Sales` `16` groups, `32` orders, `96-KiB` `0head`):** Expanding matched output beyond `16` sales groups or `32` orders hits preserved output/delivery limits (`"sales output capacity"`, `"postgres row count"` / `MS147_MAX_ORDERS`) independently of unrelated source rows.
3. **Recommendation:** Do **not** build speculative demand-driven cold hydration yet (cold recovery is `1.39 s` and `34.8%` of work cap at `1,024` rows). Choose the next milestone from a concrete partner workload requirement: either (a) a separately authorized physical/version/compaction-reclamation contract if `> 1,024` source rows is needed, (b) output-local persistence if `> 16` sales groups / `> 32` matched orders is needed, or (c) production qualification if the bounded `1,024`-row profile already covers the target workload.

---

## 8. Reproduction & Verification Commands

```sh
# Offline Python harness, reducer, and workspace contract tests:
python3 -B -m unittest discover -s scripts -p 'native_ms147*_tests.py' -v
python3 -B -m unittest discover -s evidence/ms147 -p '*test*.py' -v

# Rust MS-147 deterministic unit & cold-recovery tests:
cargo test -p rock-cli --features test-publication-gate --locked --offline native::online::tests::ms147

# Quint formal model tests & bounded verification:
models/g2/check.sh --proofs-only

# Build pinned debug binary outside clean checkout:
CARGO_TARGET_DIR=/tmp/ms147-campaign-target \
  cargo build --locked --offline -p rock-cli --features test-publication-gate --bin rockstream

# Execute full live Stage 1 / Stage 2a-2g / Stage 3 campaign (PostgreSQL 18.7 + pinned Silo):
python3 -B scripts/native_ms147_diagnostic.py \
  --binary /tmp/ms147-campaign-target/debug/rockstream \
  --binary-sha256 "$BIN_SHA" \
  --source-revision "$REV" \
  --source-tree-sha256 "$TREE" \
  --docker-daemon "$DAEMON" \
  --output /tmp/ms147-live-final-trace.jsonl \
  --include-boundary-and-variations

# Deterministically regenerate sanitized report.json:
python3 -B evidence/ms147/report.py /tmp/ms147-live-final-trace.jsonl \
  --json-out evidence/ms147/report.json
```
