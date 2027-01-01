# MS-153A.1 v8 Evidence Package (`evidence/ms153a/a1/`)

**Base:** `9fd69f53e858f1e8c0865799679d513e4940372a` (PR #926, MS-153A.0 v7) · **SlateDB `0.19.0`** · **`object_store 0.14.3`** · **Issue:** #903 (`Refs #903`).

## Scope and Disposition

**Disposition: FINALIZED & INDEPENDENTLY VERIFIED FOLLOWING PR #941 (`7f15a67c`) — pending exact-revision review, PR merge, and hosted CI completion.** All five remaining verification gaps after PR #941 are resolved with zero production behavior, dependency, original-archive, or MS-151 changes:

- **Offline replay & single-fault controls (no recapture):** Original `evidence/ms153a/a0/` (`153/153` `SHA256SUMS` OK) and original `evidence/ms153a/a1/a1_l1`–`a1_l3` and `a1_l1_v2`–`a1_l3_v2` archives are preserved byte-identical. `PutSuppressed` now requires an exact outstanding admitted attempt, branch, and path; `Interrupted` mode independently validates and reconciles parent teardown PUT accounting (`parent_teardown_summary`) separately from focus-branch accounting; `ColdReset` validates `predecessor_epoch >= 1`, `new_epoch == predecessor_epoch + 1`, monotonic epoch, exact `cut`, fork provenance, and attempt finality. Ten single-fault controls reject at their exact intended first predicates, including L2 ordinal 73 with a nonexistent attempt ID (`known_attempt` @ ord 73), wrong branch (`suppression_branch_matches` @ ord 73), wrong path (`suppression_path_matches` @ ord 73), bad `ColdReset` epoch, bad `ColdReset` cut, and missing fork provenance.
- **R5 pre-GC gate:** Added a minimal test-only `PreGcGate` (`PRE_GC_GATE`) in `db.rs` immediately after successful `verify_reconciled_activation` and strictly before `collect_idle`. `r5_c4b_actual` captures the exact isolated post-verify, pre-GC prefix (`42` objects / `39,902` B vs parent post-GC `13` objects / `9,659` B) and recovers it via `drain_then_open` through the full v8 §5 continuation oracle (`r0=8153`, `final_r=8019`).
- **R7 complete obligation check:** `r7_c4b_pending_build_and_delivery` now independently verifies complete pending Build snapshot (`32 == 32` rows, byte-for-byte identical raw `b'B'` rows), tail (`1 == 1`), protected delivery pin, and raw `0head`/delivery obligation bytes (`1` row exact) before cancellation or extension (`r0=8121`).
- **R14 unified trace:** `r14_concurrent_resource_accounting` reconciles simultaneous RSS (`peak=40,370,176 B < 384 MiB`), physical dispatch exposure (`45 -> 49 -> 50` objects, `262,141 -> 267,597 -> 270,012 B`), logical work (`759,696,032 / 2,000,000,000`), deadlines, simulated Tokio time (`opened=7,976 ms`, `activated=13,248 ms < 20,000 ms`, `tokio_time_paused=true`) vs measured wall elapsed time (`opened=11 ms`, `activated=76 ms`), protected pin, and continuation (`pre_activate_r=7,172`, `post_cut9_r=7,168`) in one trace.
- **Complete independent v8 §5 continuation oracle:** `verify_oracle_at_cut` validates `source`, `cut`, `images`, `lineage`, exact independent `["sales", "orders", "r2", "r3", "r4", "r5"]` bags, ledger `R`, and physical exposure (`< 2,560` objects, `< 256 MiB`) at pre-input, every single change (reoffer/dup, correction, and 32 subsequent changes), and final closed state across L1–L5, C4a/C4b (R1), R2, R3, R4, R5, and R13.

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
