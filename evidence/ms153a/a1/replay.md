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
- **Sealed L1–L3 submission-cut archives (`a1_l1/`, `a1_l2/`, `a1_l3/`):**
  - `a1_l1`: `VersionReserved 8153->8149`, zero `VersionSubmitted`; replay rejects at `pending_zero_at_seal` (`pending_debit=4`).
  - `a1_l2`: `VersionReserved 8153->8149`, `PutForward`, `PutSuppressed`, zero `PutEffect`; replay rejects at `no_admitted_suppression`.
  - `a1_l3`: `VersionReserved 8153->8149`, physical WAL `PutEffect ok=true`, zero `PutConfirm`/`VersionDurable` before gate fork.
  - Single-fault semantic control on `a1_l1` (`VersionReserved` delta `4 -> 3`, `after 8149 -> 8150` preserving ordinals): `SafetyFailure at ordinal=67 branch=0 predicate=sealed_balance_matches detail=sealed balance 8149 != replay 8150`.
