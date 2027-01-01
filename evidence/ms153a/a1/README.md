# MS-153A.1 v8 Evidence Package (`evidence/ms153a/a1/`)

**Base:** `9fd69f53e858f1e8c0865799679d513e4940372a` (PR #926, MS-153A.0 v7) · **SlateDB `0.19.0`** · **`object_store 0.14.3`** · **Issue:** #903 (`Refs #903`).

## Scope and Disposition

**Disposition: INDEPENDENTLY RECONCILED ON `main` `cfb2ee78` — pending exact-revision review, PR merge, and hosted CI completion.** All remaining verification gaps after PR #940 are closed locally with zero production behavior, dependency, A.0 archive, or MS-151 changes:

- **Branch-aware replay & untouched original archives:** Original `evidence/ms153a/a0/` (`153/153` `SHA256SUMS` OK) and original `evidence/ms153a/a1/a1_l1`–`a1_l3` archives are preserved byte-identical. Read-only `reconstruct_original_cut_prefix` verifies the proven pre-seal prefixes of `a1_l1` (ord `1..=67`, 6 parent cleanup ordinals), `a1_l2` (ord `1..=74`, 24 parent cleanup ordinals), and `a1_l3` (ord `1..=74`, 23 parent cleanup ordinals) without inventing missing fork provenance.
- **Fresh branch-aware `a1_l1_v2`–`a1_l3_v2` archives:** Recorded with real `Fork` (`parent_branch=0 → child_branch=1`), isolated parent cleanup, `ColdReset`, duplicate/reoffer, distinguishing cut-3 correction, and 32 subsequent changes. `ReplayMode::Interrupted { focus_branch: 1 }` passes **positively** on all three (`sealed=true`, `remaining_balance=8015`, `cold_resets=1`, `parent_cleanup_events_isolated = 7/25/24`).
- **Single-fault semantic controls:** Reject at exact intended first predicates: `l1_reserve_delta_after_mismatch` → `reservation_after_balance` at ordinal `66`, `l1_cold_reset_r0_inflated` → `cold_reset_r0_matches_baseline` at ordinal `105`, `l2_cold_reset_unbound_b_dropped` → `cold_reset_closed_b_matches` at ordinal `130`, `l3_cold_reset_baseline_e0_shrunk` → `cold_reset_baseline_matches_selected` at ordinal `129`.
- **Actual C4b R2/R5/R7 & R14:** `r2_c4b_actual` (post-terminal `Failed` cold recovery, `direct_open`, `r0=8153`, `final_r=8019`), `r5_c4b_actual` (post-verify pre-GC cold recovery, `drain_then_open`, `r0=8153`, `final_r=8019`), `r7_c4b_pending_build_and_delivery` (`OutputAlreadySelected`, `post_pending_build_preserved=true`, `post_pending_tail_len=1`, `protected_pin_preserved=true`, `r0_preserved=8121`), and `r14_concurrent_resource_accounting` (1,024 rows, `delayed_get_fired=true`, `opened_ms=7978`, `activated_ms=13250 < 20000`, `total_work_spent=759695604 < 2000000000`, `protected_pin_preserved=true`).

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
