# MS-153A.1 v8 Evidence Package (`evidence/ms153a/a1/`)

**Base:** `9fd69f53e858f1e8c0865799679d513e4940372a` (PR #926, MS-153A.0 v7) · **SlateDB `0.19.0`** · **`object_store 0.14.3`** · **Issue:** #903 (`Refs #903`).

## Scope and Disposition

**Disposition: COMPLETE & INDEPENDENTLY VERIFIED FOLLOWING PR #942 (`5d0598c0`) — pending exact-revision review, PR merge, and hosted CI completion.** Zero production behavior, dependency (`slatedb 0.19.0`, `object_store 0.14.3`), original-archive (`evidence/ms153a/a0/`, `a1_l1`–`a1_l3`, `a1_l1_v2`–`a1_l3_v2`), or MS-151 changes:

- **R14 resource accounting (`r_suite_summary.json`):** Reuses MS-148 `recovery_dispatch::Witness` (`BudgetPoolObs`) and a test-only `R14StoreMeter` below `Charged` (zero changes to `recovery_dispatch.rs` or production code). Explicitly distinguishes:
  - **Physical inventory** (`pre_open: 45 obj / 262,109 B` -> `post_activate: 57 / 346,477 B` -> `post_cut9: 58 / 348,891 B` -> `post_close: 61 / 353,569 B`, all `< 2,560 obj` and `< 256 MiB`) from **cumulative dispatch** (`before_close -> after_close`: `put_attempts 20 -> 23`, `put_work 18 -> 21`, `put_control 2 -> 2`, `put_confirmed 20 -> 23`, `put_bytes 87,306 -> 91,984 B`, `put_failed 0`, `put_retries 0`, `get_calls 386 -> 392`, `get_ok 64 -> 65`, `get_failed 322 -> 327`, `get_bytes 256,232 -> 256,233 B`, `list_calls 18` / `375` entries / `0` errors, `delete_calls 7` / `7` ok / `0` refused, `version_reserved_delta 4`, pool `calls 4,096 -> 4,088`, `put_objects 111 -> 108`, `put_bytes 6,291,456 -> 6,286,778`, `ordinary_spent 1 -> 4`, `work_denied = false`, `control_denied = false`).
  - **Sampled RSS** (`before_open: 40,648,704` -> `before_activate: 40,779,776` -> `after_activate: 40,828,928` -> `after_cut9: 40,845,312` -> `after_close: 40,878,080` B, `peak_sampled = 40,878,080 B < 384 MiB`) from OS HWM peak RSS (`unavailable_without_unsafe_or_libc; sampled_rss_only`).
  - **Logical work spendable margin:** Corrected from unadjusted `2,000,000,000 − spent` to spendable budget `2,000,000,000 − 210,773,846 = 1,789,226,154`. Baseline `5d0598c0` arithmetic: `1,789,226,154 − 759,696,032 = 1,029,530,122` (unadjusted `1,240,303,968`). Freshly measured run: `1,789,226,154 − 759,695,506 = 1,029,530,648` (unadjusted `1,240,304,494`).
  - **Simulated Tokio time vs wall time:** `tokio_time_paused = true`; simulated `opened = 7,987 ms < 12,000 ms`, `activated = 13,259 ms < 20,000 ms`, `closed = 13,259 ms`; wall `opened = 8 ms`, `activated = 64 ms`, `closed = 70 ms`.
- **Complete independent v8 §5 continuation oracle (`forks_summary.json`, `r_suite_summary.json`):** `check_oracle_at_cut` / `verify_oracle_at_cut` independently derive and check exact 32-row canonical source images (`expected_source_images`), full `(SourceEnd, xid, changes)` receipt tuple (`expected_receipt`), `mapping` (`1`), `source`, `orders_source`, `r3_source`, `gap`/`gaps`, ownership `sequence >= 1`, `pending_tail_len == None`, folded WAL debits (`expected_folded_wal_debit`: `0` dup, `4` same-customer, `5` region move at `cut 31->32` / `32->33`, independent of product `wal_rows()`), all six result bags (`sales`, `orders`, `r2`, `r3`, `r4`, `r5`), ledger `R`, and **post-close durable state reconciliation** (manifest + `physical_exposure` + `recovery_tail::verify_with_versions`, `final_closed_e0_r = 8,144 >= final_r`) across `L1–L5`, `C4a/C4b (R1)`, `R2`, `R3`, `R4`, `R5`, and `R13`.
- **Continuation oracle negative controls:** `ms153a1_oracle_negative_controls` verifies single-fault sensitivity for wrong source image, wrong receipt, wrong mapping, wrong `source` / `orders_source` / `r3_source`, invalid ownership sequence (`0`), unexpected pending Build tail, wrong folded WAL debit (`4` vs `5` at `cut 31->32`), wrong ledger `R`, and wrong result bag (`r4`).
- **Preserved PR #942 results:** Offline branch-aware replay (`ms153a1_replay`, 10 single-fault controls), R5 pre-GC recovery (`PRE_GC_GATE`), R7 protected pending Build (`32` raw `b'B'` rows + `1` raw `0head`/delivery row + pin), original `a0` (`153/153` `SHA256SUMS` OK) and original `a1_l1`–`a1_l3` / `a1_l1_v2`–`a1_l3_v2` archives remain intact and byte-identical.

- Untouched #926 archive (`evidence/ms153a/a0/`): preserved byte-identical (`153/153` `SHA256SUMS` OK).
- A.0 checker repairs (`crates/rock-cli/src/native/online/tests/ms153a0/`): V2 view-to-physical mapping verification added; silent SST/WAL error-skipping replaced with `Incomplete` failures; H1 checkpoint identity/reference/expiry/replacement audited (`h1_checkpoint_audit.json`); single shared H2a/H2b recapture executed into `a0_recapture/h2/` with 73 `PutAttempt`, 12 `VersionHandle`, and 12 `VersionDurable` witnesses.
- Proofs & funding: `closure.md`, `freeze.md` (0.18.1 `888,547` + 0.19.0 `creator_epoch_size = 8` = `888,555`, margin `160,021`, automatic final replay freeze at `slatedb-0.19.0/src/db.rs:544`), `funding.md` (`773,624,816` continuation, `1,679,038,691` total, `110,187,463` margin), `limits.md`.
- Implementation: pure bounded `classify_inherited` + `CompactedIds` (`db/inherited.rs`, `db.rs`), typed `Ms147Route::{Stock, Drain, ReconcileSelected}` (`counters.rs`), bounded `RawRestoreCapture` (`state.rs`, `recovery_tail.rs`), specialized `verify_reconciled_activation` (`recovery_tail.rs`, `db.rs`, `mod.rs`).

## Commands Run

```sh
export MS153A1_TRACE_DIR="$PWD/evidence/ms153a/a1"
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a1_unit -- --test-threads=1
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a1_funding -- --test-threads=1
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a1_histories -- --ignored --nocapture --test-threads=1
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a1_replay -- --ignored --nocapture --test-threads=1
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate -- --test-threads=1
```

## Index

- [`closure.md`](closure.md) — version closure invariant and producer matrix
- [`freeze.md`](freeze.md) — SlateDB 0.18.1 / 0.19.0 memtable freeze ceiling & replay induction
- [`inherited.md`](inherited.md) — pure bounded classifier dispositions & trust boundary
- [`reconciliation.md`](reconciliation.md) — C4b raw capture, postcondition & startup verification
- [`funding.md`](funding.md) — typed continuation routes, margins, sensitivities & MS-148 math
- [`limits.md`](limits.md) — preregistered fixtures, limits & stop conditions
- [`replay.md`](replay.md) — offline replay instructions & A.0 audit/recapture results
- [`results.tsv`](results.tsv) — machine-readable case status
- [`cleanup.md`](cleanup.md) — teardown, finality & untouched #926 verification
- [`h1_checkpoint_audit.json`](h1_checkpoint_audit.json) — H1 checkpoint lineage (`m=7..10`)
- [`replay_report.json`](replay_report.json) — offline replay summary for #926 + H2 recapture
