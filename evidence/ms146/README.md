# MS-146 · Bounded State-Locality and Keyed Persistence Evidence

[Tracking issue #759](https://github.com/trickle-labs/rockstream2/issues/759) · [Specification](../../docs/planning/ms146.md) · [Sanitized report](report.json) · [Diagnostic driver](../../scripts/native_ms146_diagnostic.py) · [Reducer](report.py) · [MS-145 baseline](../ms145/README.md)

**Status:** **Formally accepted** at main `32199b3758ee6a9633c3623cf9748a5094f9ead0` for the verified bounded state-locality and keyed-persistence profile ([maintainer acceptance](https://github.com/trickle-labs/rockstream2/issues/759#issuecomment-8069217560)), following independent `gemini-4-neon:high` reviews ([authorization update](https://github.com/trickle-labs/rockstream2/issues/759#issuecomment-8066345966)). **Acceptance does not authorize a successor milestone or a production release**, and keeps SlateDB `0.18.1`, ADR 0024, PI-01, `v11`, default-off MS-110 source replacement, and paused MS-200 unchanged. This evidence validates bounded state-locality on the opt-in `ms146-v1/` developer profile within its `32`-row verified envelope (`33`-row fail-closed refusal) — not production readiness, larger-state execution (`~1,000` / `~10,000` rows), output-cardinality locality for queries whose output grows with source state, or design-partner economics.

---

## 1. Provenance & Pinned Identities

| Artifact | Verified Identity |
| --- | --- |
| Integrated `View::apply` staging (`PR #761`) | Merged to `main` at `5fa6859f88806fb4401d787f1ced11fe6fdeb67b` |
| Integrated specification (`PR #760`) | Merged to `main` at `4ad05e3100ee1c673bfb674c10ed58773c6d2d91` |
| Integrated `ms146-v1/` format & controls (`PR #762`) | Merged to `main` at `837bd9ffba3b4cedbcbf46327c993d57e27ddc8a` |
| Live campaign source revision | `3c03ae5b56deae7e5616f4095d3a3f384898414f` (branch `ms146/campaign-and-evidence`, zero Rust production changes beyond `837bd9ff`) |
| Source tree pin SHA-256 | `3aebae96dae79a0f2be865bee0b0bd25cc16d1d11a2c8dcfdadab0e6fd6459fa` |
| Unmodified debug binary SHA-256 (`--features test-publication-gate`) | `61020f5f898dec49b340ae73bcff02cb9f72c582a89ed537a5cd1f836cadb83a` |
| Private live JSONL trace (`3,390` lines, `2,891,827` B) | SHA-256 `c8dc7d1dc8d1ce894da42315ad43b08426494a05c164e7e9ce881e6755fdccd8` |
| PostgreSQL 18.7 & settings pin | `server_version_num = 180007`, settings SHA-256 `5c07ee5cf774cbd4a27ee152c00d361ae10d163b9804ddbdc5671640b7178086` |
| Pinned Silo image & local Docker daemon | `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`, daemon `d603234e-2e51-44cc-a405-055c0683ea8d Docker Desktop 29.10.2` |
| Accepted MS-145 baseline (`ms140-v2/`) | [`evidence/ms145/report.json`](../ms145/report.json) (accepted at `160805c287ef40f365e38d404f0dc00ae6272c5d`, identical workload, PostgreSQL 18.7 settings, Silo digest, and Docker daemon) |

---

## 2. Stage A Live Comparison (`5` vs. `31–32` Images, `ms146-v1/` vs. MS-145 Baseline)

Six fresh local fixtures ran in the identical counterbalanced schedule `small-0, large-0, large-1, small-1, small-2, large-2` (`Small`: `5` seed / `6` peak images; `Large`: `31` seed / `32` peak images via 26 unmatched 32-byte customers), running five base results, Q4 `EXISTS` (`Semi`, scan build then indexed replacement), SQLite transactional delivery, Window 3 SIGKILL + `inspect-stale` + `drain_process(Low, 896)` + `1.2 s` age wait + cold resume + B delivery before the 33 s deadline, and D1/D2 continuation checks.

All 6 Stage A fixtures passed every invariant (`observed: true`, `issues: []`): maximum schedule lateness `5.276 ms` (`<= 100 ms`), exact independent PostgreSQL/SQLite bags on all 12 cuts × 6 fixtures (including Large D1 divergence and D2 convergence), `100%` `cleanup_verified`, zero unreferenced debt growth, and `settled_objects_max = 10` (`< 18`).

### 2.1 Primary Locality Comparison Against Accepted MS-145 Baseline

| Metric | MS-145 (`ms140-v2`) Small → Large | MS-146 (`ms146-v1`) Small → Large | Large−Small Growth Eliminated |
| --- | ---: | ---: | ---: |
| **`copied_images_median`** *(whole-view clones per apply)* | `5.0 → 31.0` (`6.200×`, `+26.0`) | **`0.0 → 0.0` (`1.000×`, `+0.0`)** | **100.0%** (`staged_row_clones` constant `9.0 → 9.0`) |
| **`head_serialized_bytes`** *(12 data commits across restart)* | `27,160 → 41,821 B` (`1.540×`, `+14,661 B`) | **`26,279 → 26,578 B` (`1.011×`, `+301 B`)** | **97.9%** (`-36.4%` absolute Large bytes) |
| **`work_put_bytes`** *(all work-phase Silo PUTs)* | `85,771 → 124,270 B` (`1.449×`, `+38,499 B`) | **`84,152 → 86,793 B` (`1.031×`, `+2,605 B`)** | **93.2%** (`-30.2%` absolute Large bytes) |
| **`settled_bytes_max`** *(settled Silo storage)* | `17,119 → 26,231 B` (`1.532×`, `+9,125 B`) | **`16,671 → 18,598 B` (`1.116×`, `+1,930 B`)** | **78.8%** (`settled_objects_max = 10 < 18`) |
| **`total_put_bytes`** *(full lifecycle incl. seed/warmup/drains)* | `186,616 → 282,676 B` (`1.515×`, `+96,062 B`) | **`183,408 → 215,993 B` (`1.178×`, `+32,608 B`)** | **66.1%** (`-23.6%` absolute Large bytes) |
| **`proxy_peak_bytes`** *(peak live Silo bytes)* | `36,560 → 73,997 B` (`2.024×`, `+37,437 B`) | **`46,633 → 61,830 B` (`1.326×`, `+15,197 B`)** | **59.4%** (`-16.4%` absolute Large peak; `34` peak objects) |
| **`activation_work`** *(cold reconstruction vs. `100M` cap)* | `22.41M → 27.04M` (`1.206×`) | **`22.40M → 26.93M` (`1.202×`)** | Linear in admitted rows (per spec §4 Increment C) |

### 2.2 Detailed MS-146 Per-Pair Measurements (`Δ_i = Large_i − Small_i`, `Δ_row = +26`)

| Metric | Small median | Large median | Median Δ | `[min Δ, max Δ]` | Large / Small |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Warm incremental data commits (12 cuts across restart)** | | | | | |
| `affected_keys_median` / `probes_median` / `visits_median` | `2 / 14 / 6` | `2 / 14 / 6` | `0 / 0 / 0` | `[0, 0]` | `1.000×` |
| `copied_images_median` / `staged_row_clones_median` | `0.0` / `9.0` | `0.0` / `9.0` | `0.0` / `0.0` | `[0, 0]` | `1.000×` |
| `head_serialized_bytes` *(12 data `0head`s)* | **26,279** | **26,578** | **+301** | `[+295, +320]` | **1.011×** |
| `data_put_bytes` *(12 data batch PUT values)* | **27,170** | **27,478** | **+310** | `[+304, +329]` | **1.011×** |
| `commit_to_read_ms_median` / `matched_commit_to_read_ms_median` | `276.7` / `275.9` | `250.2` / `268.1` | `-8.7` / `-9.4` | `[-27.3, -3.1]` | `0.904×` / `0.972×` |
| `commit_to_client_ms_median` *(12 cuts incl. W3 B recovery)* | `286.6` | `260.4` | `-6.3` | `[-27.7, -6.2]` | `0.909×` |
| **Warm administrative & delivery control commits** | | | | | |
| `control_commits_work` *(ack/renew/protect/release/cancel)* | `20` | `20` | `0` | `[0, 0]` | `1.000×` |
| `control_serialized_bytes_work` *(20 work-phase controls)* | **41,213** | **41,502** | **+293** | `[+273, +304]` | **1.007×** |
| `control_put_bytes_work` *(20 work-phase controls)* | **41,213** | **41,502** | **+293** | `[+273, +304]` | **1.007×** |
| `control_serialized_bytes_total` *(incl. 7 `sequence=1` warmup controls)* | `55,355` | `67,500` | `+12,147` | `[+12,123, +12,160]` | `1.219×` |
| `control_put_bytes_total` *(incl. `b'B'` puts on warmup `Build` 1 & 2)* | `55,529` | `70,012` | `+14,485` | `[+14,461, +14,498]` | `1.261×` |
| **Remote bytes, requests & physical maintenance** | | | | | |
| `work_put_bytes` | **84,152** | **86,793** | **+2,605** | `[+2,143, +3,181]` | **1.031×** |
| `total_put_bytes` | `183,408` | `215,993` | `+32,608` | `[+32,573, +32,679]` | `1.178×` |
| `proxy_peak_bytes` (`proxy_peak_objects` = `34` both) | `46,633` | `61,830` | `+15,197` | `[+15,193, +15,199]` | `1.326×` |
| `settled_bytes_max` (`settled_objects_max` = `10` both) | `16,671` | `18,598` | `+1,930` | `[+1,927, +1,938]` | `1.116×` |
| `total_proxy_requests` / `work_proxy_requests` / `drain_proxy_requests` | `4,212 / 839 / 2,372` | `4,252 / 845 / 2,379` | `+40 / -24 / -5` | — | `1.010× / 1.007× / 1.003×` |
| **Cold reconstruction, CPU & RSS** | | | | | |
| `activation_work` *(vs. `100M` hard cap)* | `22,402,563` | `26,926,536` | `+4,523,985` | `[+4,523,973, +4,524,065]` | `1.202×` |
| `inspect_plus_resume_ms` (`inspect_stale` / `resume`) | `1,102.3` (`240.6 / 897.0`) | `1,209.5` (`237.4 / 917.4`) | `+107.3` | `[+4.2, +201.0]` | `1.097×` |
| `first_cold_update_ms` | `280.1` | `287.3` | `-41.3` | `[-45.5, +14.8]` | `1.026×` |
| `worker_exit_peak_rss_bytes` *(vs. `384 MiB` cap)* | `35,766,272` | `36,192,256` | `+475,136` | `[+114,688, +655,360]` | `1.012×` |
| `work_worker_cpu_s` / `worker_exit_cpu_seconds` | `0.77` / `3.333` | `0.68` / `3.260` | `-0.10` / `-0.070` | — | `0.883×` / `0.978×` |

### 2.3 Attribution Notes & Explicit Disclosures

- **Why steady-state warm deltas are `+1.1%` (`+301 B` data) and `+0.7%` (`+293 B` control):** Window 3 `D1` intentionally matches customer 9 in `Large` only, adding one real output row to `sales`, `r2`–`r5`, `Lifecycle.app`, and `Delivery.history` until `D2` retracts it. Across matched `A`/`B` cuts with equal output, `ms146-v1/` `0head` serialization is `O(1)` in unrelated unmatched rows.
- **Why `control_serialized_bytes_total` (including warmup) rose `+12,147 B` while `control_serialized_bytes_work` rose only `+293 B`:** All 7 warmup control commits (`Build 1`, `Activate 1`, `Build 2`, `Activate 2`, `grant`, `register`, `ack`) execute at `sequence == 1` before any subsequent data transaction replaces `State.receipt` (which holds the 31-row bootstrap `tx.changes`, `+1,687 B` vs. `Small`). `7 × 1,687 B ≈ 11,809 B`, and `control_put_bytes_total - control_serialized_bytes_total` (`+2,338 B`) is the exact `2 × 26 = 52` extra `b'B'` snapshot rows written during warmup `Build 1` and `Build 2`. Once Window 1's first data commit replaces `State.receipt`, all 20 work-phase control commits remain flat (`+0.7%`).
- **Residual output-cardinality cost:** As documented in [`docs/planning/ms146.md`](../../docs/planning/ms146.md), Option A eliminates `O(|Source|)` `0head` scaling for queries whose output excludes unmatched rows (`Semi`, bounded-region `RegionalSales`), while queries whose output grows with source rows (`Left`, `NullableLeft`, `Anti`, `NotIn`, `Distinct`, `Grouped`) still pay `O(|Output|)` inside `0head` (`Lifecycle.app` + up to `4` `Delivery.history` copies + `1` `Pin.copy`, capped by `DELIVERY = 44,896 B` and `ONLINE_HEAD = 96 KiB`).

---

## 3. Stage B Boundary Screening (`~1,000` & `~10,000` Unrelated Rows)

Per [`docs/planning/ms146.md`](../../docs/planning/ms146.md#5-verification--staged-experiments), Stage B reports the highest verified unmodified envelope and the first demonstrated binding limit without forcing limits:

- **Highest verified unmodified `ms146-v1/` envelope:** **`32` source rows** (verified live in Stage A at `31 → 32` peak images with full PI-01 durability, crash recovery, and reclamation).
- **Empirically verified first binding limit (`33` rows, live 7th fixture in `report.json`):** Seeding `33` rows (`30` customers + `3` orders) into PostgreSQL 18.7 and launching unmodified `rockstream native init` with `ROCKSTREAM_NATIVE_MS146=1` failed closed in **`111.6 ms`** (`exit_code = 1`, `refusal_guard = "snapshot count"` from `cdc::ROWS = 32` at `crates/rock-cli/src/native/cdc.rs:17, 815`), emitting zero stdout, **`0` non-empty WAL objects (`wal_bytes = 0`)**, **`0` compacted SST objects** (only SlateDB's initial `manifest/`/`compactions/` metadata and `1` empty `0`-byte WAL fence from `Authority::open`), and `cleanup_verified = true`.
- **Code-verified blocking limits for `~1,000` and `~10,000` unrelated rows (unadmitted without a separate reviewed software-limit profile):**
  - **`~1,000` rows:** Blocked by `cdc::ROWS = 32` (`cdc.rs:17`), `lifecycle::ROWS = 32` (`state/lifecycle.rs:10`, plus `View::MAX_CURRENT_ROWS`, `Delivery`, `preflight::Map32`), `MAX_TX_CHANGES = 32` (`state.rs`), `MAX_ROWS = 256` (`state.rs`), `LIMITS.work = 100,000,000` / `DELIVERY_LIMITS.work = 40,000,000` (`mod.rs`, projecting exhaustion near `~441` images under eager replay), and `MAX_BATCH_ROWS = 771` (`recovery_tail.rs`: a single `Build` start at `N = 1,000` writes `1,001 > 771` batch rows and `capture()` caps at `770`).
  - **`~10,000` rows:** Blocked by all `1,000`-row limits above **plus** `ONLINE_WAL = 512 KiB` (`recovery_budget.rs:24`: single `Build`-start `WriteBatch` with `10,000` `b'B'` puts ≈ `~800 KiB+ > 512 KiB`) and `ONLINE_VERSIONS = 8,192` (`recovery_tail.rs`: one `Build` + `Activate`/`Cancel` cycle writes `20,000 > 8,192` `b'B'` versions). Physical ceilings (`768` objects / `48 MiB` / `384 MiB` RSS / `64–68` WAL files) remain unchanged.

---

## 4. Review Provenance & Historical Disclosures

Under the maintainer authorization recorded in [#759](https://github.com/trickle-labs/rockstream2/issues/759#issuecomment-8066345966), verified separate-context **`gemini-4-neon:high`** reviews approved every MS-146 gate:
- `PR #761` (`57687f0a`): approved by separate-context `gemini-4-neon:high` (`6ad88b4f-0aa1-467c-8605-1e87701a0d72`, line 645).
- `PR #760` (`69704eae`): approved by separate-context `gemini-4-neon:high` (`ms146-spec-reviewer-r2`, 82 tool calls) after resolving `SPEC-REV-B1–B4` and `SPEC-REV2-B1`.
- `PR #762` (`a703b4aa`): approved by separate-context `gemini-4-neon:high` (`ms146-impl-reviewer`, 67 tool calls); non-blocking test nits `IMPL-REV-N1` & `IMPL-REV-N2` resolved in this PR.
- Experiment admission (`465f5940`): admitted by separate-context `gemini-4-neon:high` (`ms146-admission-reviewer-r3`) after resolving `ADM-B1–B4` and `ADM-N1–N2`.
- **Historical campaign failure preserved:** The first live run on `465f5940` completed all 6 Stage A fixtures cleanly (`observed: true`) and triggered the genuine 33-row `"snapshot count"` refusal in the 7th Stage B fixture, but failed its harness assertion `len(wal_objects) == 0` because SlateDB `0.18.1` writes a `0`-byte WAL fence (`wal/00000000000000000001.sst`, `0 B`) during `Authority::open` prior to `Source::bootstrap_native`. Commit `3c03ae5b` refined the Stage B check to distinguish empty `0`-byte WAL fences from non-empty WAL/data bytes (`nonempty_wal_objects_after_refusal == 0`, `wal_bytes_after_refusal == 0`, `compacted_objects_after_refusal == 0`), and the unified 7-fixture live campaign re-ran cleanly (`CAMPAIGN_EXIT=0`, `REDUCER_EXIT=0`, `trace_sha256 = c8dc7d1d...`).
- Final evidence review (`77df4167`): approved by separate-context `gemini-4-neon:high` (`ms146-evidence-reviewer`, 47 tool calls, byte-for-byte reproduction of `report.json` against the raw private live trace).
- Historical model-substitution disclosures (`4cdef65e`, `9d2f1dee`, `51f72985`, and `ead9f2e7` turn 1) remain preserved verbatim in [`docs/planning/ms146.md`](../../docs/planning/ms146.md) and `#759` and were not treated as satisfying the `gemini-4-neon:high` gate.

---

## 5. Reproduction & Verification Commands

```sh
# Offline unit, negative-control, and Rust deterministic control suites:
python3 -B -m unittest discover -s scripts -p 'native_ms146*_tests.py' -v
python3 -B -m unittest discover -s evidence/ms146 -p '*test*.py' -v
cargo test -p rock-cli --locked --offline native::online::tests::ms146

# Build pinned debug binary outside clean checkout:
CARGO_TARGET_DIR=/tmp/ms146-campaign-target \
  cargo build --locked --offline -p rock-cli --features test-publication-gate --bin rockstream

# Execute bounded 6-fixture Stage A + 33-row Stage B boundary live campaign:
python3 -B scripts/native_ms146_diagnostic.py \
  --binary /tmp/ms146-campaign-target/debug/rockstream \
  --binary-sha256 "$BIN_SHA" \
  --source-revision "$REV" \
  --source-tree-sha256 "$TREE" \
  --docker-daemon "$DAEMON" \
  --output /tmp/ms146-live-final-trace.jsonl \
  --include-stage-b-boundary

# Deterministically regenerate sanitized report.json:
python3 -B evidence/ms146/report.py /tmp/ms146-live-final-trace.jsonl \
  --ms145-report evidence/ms145/report.json \
  --json-out evidence/ms146/report.json
```
