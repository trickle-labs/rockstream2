# MS-153A.1 v8 Evidence Package (`evidence/ms153a/a1/`)

**Base:** `9fd69f53e858f1e8c0865799679d513e4940372a` (PR #926, MS-153A.0 v7) · **SlateDB `0.19.0`** · **`object_store 0.14.3`** · **Issue:** #903 (`Refs #903`).

## Scope and Disposition

**Disposition: RECONCILED ON `main` `d5feaa6e` (pending exact-revision review, PR merge, and hosted CI completion) — core implementation, prospective charging, subcompaction output validation, recorder pre-dispatch reservation, A.0 prerequisite reconciliation, proofs, funding (with `CLASSIFY_WORK`), `C1`, `C2a`, `C2b`, `C3a`–`C3c`, `C4a`/`C4b`, `C5a` (via `ms148_recovery::inherited_worker`), `C5b`, `C5c` (version, `spec_type`, `ctx_type`, legacy `Running` `output_ssts` normalization), real charged `L1`–`L3` submission-cut forks (with `after_version_reserved_abort` / `before_put_gate` / `after_put_gate`, cold recovery, reoffer/duplicate, correction + 32 changes, and sealed replay archives `a1_l1`–`a1_l3`), distinct `L4` (pre-feedback) / `L5` (lost feedback reply) cuts, `R1`–`R14` (including `R4` recovery from resulting prefix and `R13` actual terminal job pruning + cold recovery), deletion-rich cold reopen, and cold recovery + correction + 32 changes are verified locally.**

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
