# MS-153A.1 v8 — C4b Reconciliation & Activated-Owner Postcondition (`reconciliation.md`)

Implementation:
- `crates/rock-cli/src/native/recovery_tail.rs`: `RawRestoreCapture` (bounded `2,114` non-owner rows, owned bytes, uniqueness, excludes `b"owner"`), `verify_reconciled_activation`.
- `crates/rock-cli/src/native/state.rs`: `restore_overlap_ms146_with_capture` records raw rows in the single existing restore scan (no second scan, no SST slice pinning).
- `crates/rock-cli/src/native/db.rs`: `C4bRequirement` carried transiently from `prepare` to `Authority`; `verify_c4b_and_startup_collect` waits for idle, reads fresh `jobs` first then `manifest`, validates `< 4` L0s / no active job / compatible epochs, invokes `verify_reconciled_activation` on the same command meter, then runs startup GC.
- `crates/rock-cli/src/native/mod.rs`: allocates `RawRestoreCapture` only when `authority.c4b_requirement().is_some()`, verifies before `online::recover`, expiry, admission, feedback, or READY, and immediately drops the capture buffer.

## Activated-Owner Postcondition

Checked arithmetic against pre-open `C4bRequirement`:
- `manifest.writer_epoch() == req.writer_epoch + 1` (equals `activated_epoch`)
- `manifest.last_l0_seq() == req.verified_storage_seq + 1`
- `manifest.replay_after_wal_id() == req.verified_wal_highwater + 2`
- `manifest.next_wal_sst_id() == req.verified_wal_highwater + 3`
- Empty active WAL suffix by metered listing above `expected_replay_after`
- Exact owner boundary `(path, activated_epoch, expected_continuation, expected_ready_tail)`
- Exact non-owner raw image match against `RawRestoreCapture`
- `post_versions_left >= req.preopen_versions_left` and unchanged ledger `R == req.preopen_versions_left`
