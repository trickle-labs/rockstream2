# MS-153A.1 v8 — Offline Replay & A.0 Audit (`replay.md`)

```sh
export MS153A1_TRACE_DIR="$PWD/evidence/ms153a/a1"
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a1_replay -- --ignored --nocapture --test-threads=1
```

## Observed Results (`replay_report.json` & `h1_checkpoint_audit.json`)

- **Untouched #926 H0:** `R = 8,101`, V2 view-to-physical marker check PASS, zero silent SST/WAL errors.
- **Untouched #926 H1:** `R = 8,105`, V2 view-to-physical marker check PASS, zero silent SST/WAL errors.
  - `m=7` (4 L0s, 0 runs, 0 checkpoints)
  - `m+1=8` (compactor protective checkpoint `c3c9c930-c9b9-47b0-9088-5dc215b743d9`, `manifest_id=8`, `has_expire_time=true`)
  - `m+2=9` (0 L0s, 1 run, protective checkpoint preserved)
  - `m+3=10` (0 L0s, 1 run, protective checkpoint preserved + writer checkpoint `bc88bb6e-67fb-40b2-8fe6-cf930a5056b5` `ms153a0-h1-writer`, `manifest_id=10`, `has_expire_time=true`)
- **Single shared H2a/H2b recapture (`a0_recapture/h2/`):**
  - `345` events (vs 78 in #926), `73` `PutAttempt` events (vs 0), `12` `VersionHandle` events (vs 0), `12` `VersionDurable` events (vs 0).
  - 2 branches replayed cleanly.
  - Fault overlay `swap_j3_run_handles_to_j2`: `SafetyFailure at ordinal=311 branch=0 predicate=wrong_run_handles_at_equal_cardinality`.
- **Untouched original L1–L3 archives (`a1_l1/`, `a1_l2/`, `a1_l3/` — read-only cut-prefix reconstruction, no invented fork provenance):**
  - `a1_l1`: seal ordinal `67`, `6` parent cleanup ordinals separated, `R=8,149`, `pending_debit=4`, `saw_submit=false`.
  - `a1_l2`: seal ordinal `74`, `24` parent cleanup ordinals separated, `R=8,149`, `pending_debit=4`, `saw_suppression=true`, `saw_wal_effect=false`.
  - `a1_l3`: seal ordinal `74`, `23` parent cleanup ordinals separated, `R=8,149`, `pending_debit=0`, `saw_wal_effect=true`, `saw_confirm=false`, `saw_durable=false`.
- **Fresh branch-aware L1–L3 archives (`a1_l1_v2/`, `a1_l2_v2/`, `a1_l3_v2/` — positive `ReplayMode::Interrupted { focus_branch: 1 }`):**
  - `a1_l1_v2`: `sealed=true`, `remaining_balance=8,015`, `cold_resets=1`, `parent_cleanup_events_isolated=7`, `final_selected_count=52`.
  - `a1_l2_v2`: `sealed=true`, `remaining_balance=8,015`, `cold_resets=1`, `parent_cleanup_events_isolated=25`, `final_selected_count=52`.
  - `a1_l3_v2`: `sealed=true`, `remaining_balance=8,015`, `cold_resets=1`, `parent_cleanup_events_isolated=24`, `final_selected_count=56`.
- **Single-fault semantic controls (exact intended first predicate):**
  - `l1_reserve_delta_after_mismatch` (`delta 4 -> 3`, `after=8,149`): `SafetyFailure at ordinal=66 branch=0 predicate=reservation_after_balance detail=expected after=8150, got 8149`.
  - `l1_cold_reset_r0_inflated` (`r0 + 1`): `SafetyFailure at ordinal=105 branch=1 predicate=cold_reset_r0_matches_baseline detail=claimed R0=8154 != 8192 - E0 = 8153`.
  - `l2_cold_reset_unbound_b_dropped` (`closed_unbound_b -> 0`): `SafetyFailure at ordinal=130 branch=1 predicate=cold_reset_closed_b_matches detail=claimed closed_unbound_b=0 != pending_debit=4`.
  - `l3_cold_reset_baseline_e0_shrunk` (`baseline_e0 - 1`): `SafetyFailure at ordinal=129 branch=1 predicate=cold_reset_baseline_matches_selected detail=claimed E0=42 != selected=43`.
