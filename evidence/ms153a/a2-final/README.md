# MS-153A.2 Final Observe-Only Verification (`evidence/ms153a/a2-final/`)

**Base:** `a1941f06944d97b90c8c4625223434646ddd6eeb` (`main`, post-PR #950 `8964add0` + PR #951) · **SlateDB `0.19.0`** (`53c649b2`) · **`object_store 0.14.3`** · **Tracking:** #924

## Disposition

**`useful_candidate_observed_no_install` (`authorizes_a3: false`).**
- All four remaining MS-153A.2 observe-only gaps resolved without enabling installation, replenishment, waiting, forced GC, retries into success, larger histories, or live campaigns.
- PR #950's [`evidence/ms153a/a2-checkpoint/`](../a2-checkpoint/) and all earlier archives (`a0/`, `a1/`, `a2/`, `a2-preventive/`, `preventive/`) are preserved byte-identically.
- Default behavior remains disabled (`VersionBarrierMode::Disabled`, `allow_compaction_checkpoints: false`).

## Gaps Resolved

1. **Funding (control vs. work pools):** Aligned `MS153A2_MIN_CONTROL_CALLS` to `326` (`3 * (16 + 1 + 16 + 1 + 16) + (16 + 128) + 16 = 310` observation read calls routed via `self.store`, plus `8` cleanup + `8` held ordinary control) and `MS153A2_MIN_WORK_CALLS` to `128` (`16` optional flush/retry/background via `self.db`, plus `111` work + `1` WAL held ordinary), with `MS153A2_MIN_WORK_PUTS = 2` and `MS153A2_MIN_WORK_PUT_BYTES = 1,572,864`. Added `ObservePoolHeadroom` / `check_observe_pool_headroom` exposing in-flight exposure (`dispatched - confirmed`), and tested exact and one-short boundaries on all four pool dimensions with zero unfunded dispatch.
2. **Held offer:** Added immutable `HeldOffer` carrying `source`, `incarnation`, actual `Tx`, SHA-256 `payload_digest`, and `original_deadline`. Constructed and retained the actual ordinary transaction before refusal, validated digest/identity/cut/deadline at entry, clamped the outer deadline to `original_deadline`, and revalidated after observation. Added negative controls for payload tampering, incarnation substitution, source substitution, wrong LSN, and expiry.
3. **Timeouts:** Refactored `try_observe_version_barrier_with_budget_and_deadline` to mutate `VersionBarrierReport` and `Counters` in place across `tokio::time::timeout`, preserving all incurred `work_spent`, `calls_after`, `exposure_after`, `q_seq`, `manifest_id`, `compactions_id`, `metadata_reads`, `flushed`, and `ledger_after` on every exit including genuine mid-observation timeout, and setting `mutation_finality_unknown = true` on timeout or flush failure. Added a `DelayStore` mid-observation timeout test verifying non-zero preserved work, control-call debit, `q_seq`, exposure, and unchanged ledger.
4. **Verification:** Reused canonical `Verified::check_definition`, `continuation`, and `ready_tail` checks alongside complete `M0 == M1` topology, `jobs0 == jobs1`, settled compaction checkpoints, protection flags, and empty suffix checks. Enforced both `archived_control_equivalent` and `candidate_remaining == independent_candidate` as hard `assert!` acceptance conditions.

## Fresh 32-Image Preventive Observe Results (`summary.json`)

Reused archived disabled control: [`evidence/ms153a/a2-preventive/summary.json`](../a2-preventive/summary.json) (`#control`). Both `archived_control_equivalent: true` and `independent_candidate_reconciled: true` passed hard assertions.

| Field | Value |
| --- | ---: |
| Accepted ordinary changes | `1,976` |
| Committed cut / held offer cut | `1,977` / `1,978` |
| Held offer fingerprint | `cut=1978:xid=1978:inc=1:sha256=d0799052b2605e1a` |
| Held offer SHA-256 digest | `d0799052b2605e1aadacfe9542dfdafa84fd3cad955662b1a4f18c4411fbe0e4` |
| First actual refusal | `"MS-147 recovery version reserve"` (`original_refusal_retained: true`) |
| Preventive episodes | `10` (`peak = 396` objects / `670,365` B) |
| Ledger before -> after | `[1977, 127]` -> `[1977, 127]` (unchanged) |
| `q_seq` / `verified_seq` / `last_l0_seq` / `oracle_sequence` | `1,977` / `1,977` / `1,977` / `1,977` |
| `manifest_id` / `final_manifest_id` / `independent_manifest_id` | `754` / `754` / `754` |
| `compactions_id` / `final_compactions_id` | `618` / `618` |
| `replay_after_wal_id` / `suffix_files` | `1,978` / `0` |
| `l0_count` / `active_jobs` / `flushed` / `mutation_finality_unknown` | `3` (`< 4`) / `false` / `false` / `false` |
| `checkpoint_count` / `independent_checkpoint_count` / `protected_count` | `6` / `6` / `6` (all settled internal compaction checkpoints) |
| `expected_head_matches` | `true` |
| `candidate_remaining` / `independent_candidate` / `terminal_verified_remaining` | `8,141` (`8,192 - 51`) |
| Useful candidate check (`R < 129 <= 8,192 - C`) | `127 < 129 <= 8,141` (`gain = 8,014`) |
| `metadata_reads` / `elapsed_ms` | `2` / `5 ms` (`<= 12,000 ms`) |
| `work_budget` / `work_spent` / `work_margin` | `668,782,928` / `11,144,710` / `657,638,218` |
| Provisional 4B allowance / unallocated margin | `938,214,362` / `269,431,434` |
| `control_call_reserve` / `work_call_reserve` | `326` / `128` |
| `calls_before` -> `calls_after` (`[work, control]`) | `[4089, 4095]` -> `[4089, 4076]` (`19` control calls spent) |
| `exposure_before` -> `exposure_after` (`[objects, bytes]`) | `[10, 16724]` -> `[10, 16724]` (matches `store_stats.failed`) |
| `store_size_at_refusal` | `[201, 341,121]` |
| `store_stats.deletes` / `sst_deletes` | `[3,769, 6,474,113]` / `584` |
| `close_result` | `Ok(null)` |
| Wall time (full test incl. 1,976 updates) | `79.40 s` (`79.61 s` real) |
| OS peak RSS (`/usr/bin/time -l`) | `107,773,952` B (`~102.78 MiB < 384 MiB`) |

## Limits

- Completion authorizes separately scoped A.3 review only. **`authorizes_a3: false`.**
- Exclusive single-credential ownership, MS-151, #897 deferral, and all existing limits/dependencies remain unchanged.

## Commands Run

```sh
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_ -- --test-threads=1
/usr/bin/time -l env MS153A2_FINAL_TRACE_DIR="$PWD/evidence/ms153a/a2-final" cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_checkpoint_32_preventive_observe -- --ignored --nocapture --test-threads=1
(cd evidence/ms153a/a2-final && shasum -a 256 README.md summary.json > SHA256SUMS && shasum -a 256 -c SHA256SUMS)
```
