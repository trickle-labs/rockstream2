# MS-153A.1 v8 Evidence Package (`evidence/ms153a/a1/`)

**Base:** `9fd69f53e858f1e8c0865799679d513e4940372a` (PR #926, MS-153A.0 v7) · **SlateDB `0.19.0`** · **`object_store 0.14.3`** · **Issue:** #903 (`Refs #903`).

## Scope and Disposition

**Disposition: COMPLETE & INDEPENDENTLY VERIFIED (post-PR #945 follow-up) — authorizes A.2 observation review only (not credit release, replenishment, deployment or release).** Zero production behavior, dependency (`slatedb 0.19.0`, `object_store 0.14.3`), original-archive (`evidence/ms153a/a0/`, `a1_l1`–`a1_l3`, `a1_l1_v2`–`a1_l3_v2`), or MS-151 changes. No R14 or A.0 reruns or unnecessary recaptures:

- **Observer-isolated `verify_post_close_durable` (`forks_summary.json`, `observer_isolation_control.json`):**
  - Isolates **both** `MEMORY` and `WITNESS` via a dedicated disposable `ForkWitness` inside `verify_post_close_durable_with_obligations`. Independently reconciles `put_attempts == put_precheck_refusals + put_charge_accepted + put_charge_denied`, `put_charge_accepted >= put_forwarded >= put_confirmed`, `put_attempts == put_terminal_ok + put_terminal_failed`, and `parent_inventory_unchanged == true`.
  - Recorded branches (`L1–L3`) assert identical `Recorder` event length and `BranchState` immediately before/after disposable-fork verification and exact `Sealed` ledger balance (`remaining_balance == final_r`).
  - Targeted semantic control (`ms153a1_post_close_observer_isolation`, `observer_isolation_control.json`): positive isolated run leaks `0` events into outer `ForkWitness` and `0` events into `Recorder` (`branch_unchanged = true`, `parent_inventory_unchanged = true`, `sealed_ledger_remaining = 8,153`, `isolated_put_attempts = 6`); negative unisolated control leaks `6` events (detecting the pre-fix PR #945 bug).
- **Completed R7 C4b pending-Build & protected-delivery §5 continuation (`forks_summary.json`):**
  - Pre-extension obligations verified unchanged across C4b `OutputAlreadySelected`: `pre_pending_status = "pending"`, `snapshot_count = 32`, `tail_len = 1`, `raw_b_snapshot_rows_exact = 32`, `raw_delivery_head_rows_exact = 1`, `protected_pin_preserved = true`, `r0 = 8,121`.
  - Completed full §5 continuation (`correction_cut = 4`, `32` more changes `cuts 5..=36`, `final_cut = 36`). Pending Build tail remained bounded (`<= 4`) and hit exact `TAIL = 4` inline capacity cancellation at `cut 7`, emitting all `32` `b'B'` snapshot tombstones (`post_recovery_inline_cancel_tombstone_wal_rows = 32`, `post_recovery_data_wal_rows = 134`, `post_recovery_settle_wal_rows = 0`, `post_recovery_wal_rows = 166`, `final_r = 8,121 − 166 = 7,955`, `final_closed_e0_r = 8,144 >= 7,955`).
  - Protected delivery pin (`protected 1`) survived both the §5 continuation and the isolated post-close durable fork reopen (`drain_then_open`, `protected_pin_verified = true`, `witness.reconciled = true`, `10/10` PUTs, `parent_inventory_unchanged = true`).
- **Targeted L4/L5, R3, R13 post-close durable verification (`l4_l5_r3_r13_post_close_summary.json`, `ms153a1_l4_l5_r3_r13_post_close`):**
  - Executed **without** rerunning R14 (`r14_rerun = false`) to establish post-close durable verification missing from pre-PR #945 `r_suite_summary.json`.
  - All four histories (`l4_pre_feedback`, `l5_lost_feedback`, `r3_owner_wal_recovery`, `r13_cold_continuation`) pass exact source images, receipt mapping, all six result bags, folded WAL accounting, closed-state version reconciliation, and isolated `MEMORY`/`WITNESS` post-close durable fork verification (`L4/L5`: `drain_then_open`, `16/16` PUTs; `R3/R13`: `direct_open`, `6/6` PUTs; `parent_inventory_unchanged = true`, `witness.reconciled = true`).
- **Isolated 1,024-row R14 (preserved unmodified from PR #945, `r14_isolated_summary.json`, `ms153a1_r14_isolated`):**
  - **Corrected row population:** Reuses `ms148_windows::source_images(n, cut)` (`n − 5 = 1,019` padding rows) and `check_ms148_lineage` / `check_ms148_state`. Asserts actual `rows.len() == 1,024`, `restored_rows == 1,024`, and `final_rows == 1,024` rather than hardcoding the exported count. (The earlier PR #943 `r_suite_summary.json` R14 entry seeded 997 rows and is **retained as a superseded observation**.)
  - **Actual OS peak RSS:** Isolated single-process execution wrapped with macOS `/usr/bin/time -l` (`rusage.ru_maxrss`): **`41,058,304` B (~39.16 MiB < 384 MiB)**; in-process sampled RSS peak `40,910,848` B.
  - **Completed subsequent merge & manifest transition:** `pre_open: manifest 13 (l0=4, sst=01MB9GBEBCX6CM9W4RTYK2PFE6)` -> `before_merge: manifest 18 (l0=1, sst=01MB9GBVRBCEYC8HHPNPKHW7E3)` -> `after_merge: manifest 23 (l0=0, sst=01MB9GBZSPBB11F0M1KQ9JQS61)` (`manifest_transitioned = true`, `compacted_sst_changed = true`, `completed = true`).
  - **Delayed GET & simulated vs wall time:** `delayed_get_fired = true`, `tokio_time_paused = true`; simulated `opened = 7,968 ms < 12,000 ms`, `activated = 13,240 ms < 20,000 ms`, `closed = 17,530 ms`; wall `opened = 16 ms`, `activated = 78 ms`, `closed = 132 ms`.
  - **Physical inventory vs cumulative dispatch:** Inventory `pre_open: 45 obj / 267,763 B` -> `post_activate: 57 / 354,024 B` -> `post_cut9: 74 / 452,490 B` -> `post_close: 75 / 453,180 B` (`< 2,560 obj`, `< 256 MiB`). Dispatch `before_close -> after_close`: `put_attempts 36 -> 37` (`put_work 34 -> 35`, `put_control 2 -> 2`, `put_bytes 185,251 -> 185,941 B`, `put_failed 0`, `put_retries 0`), `get_calls 554 -> 555` (`get_ok 76`, `get_failed 478 -> 479`, `get_bytes 343,472 B`), `list_calls 20` / `498` entries / `0` errors, `delete_calls 7/7 ok`, `version_reserved_delta 12`, pool `calls 4,047 -> 4,043`, `put_objects 101 -> 100`, `put_bytes 6,207,662 -> 6,206,972`, `ordinary_spent 11 -> 12`, `work_denied = false`, `control_denied = false`.
  - **Logical work & continuation:** Spendable margin `1,789,226,154 − 776,562,796 = 1,012,663,358` (unadjusted `1,223,437,204`). Protected delivery pin preserved; continuation through cut 11 (`pre_activate_r = 7,145`, `post_recovery_wal_rows = 12` = 4+4+4, `final_r = 7,133`).
- **Complete independent v8 §5 continuation oracle & post-close durable reopen (`forks_summary.json`):** `verify_post_close_durable` reopens a read-only fork of each closed store (`L1–L3`, `C4a/C4b (R1)`, `R2`, `R4`, `R5`, `R7`, reusing `ms148_windows::source_images(32, cut)`) to verify exact final selected durable images, authenticated head, receipt, source cut, all six result bags (`sales`, `orders`, `r2`, `r3`, `r4`, `r5`), owner continuation, and version accounting without mutating the closed store.
- **Continuation oracle negative controls:** `ms153a1_oracle_negative_controls` verifies single-fault sensitivity for wrong source image, wrong receipt, wrong mapping, wrong `source` / `orders_source` / `r3_source`, invalid ownership sequence (`0`), unexpected pending Build tail, wrong folded WAL debit (`4` vs `5` at `cut 31->32`), wrong ledger `R`, wrong result bag (`r4`), wrong `floor`, unexpected `gap`/`gaps`, and wrong `state_cut`.
- **Superseded PR #943 R14 entry (`r_suite_summary.json`):** Retained unmodified for provenance (997-row seed before the 1,024-row fix above; sampled RSS only).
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
