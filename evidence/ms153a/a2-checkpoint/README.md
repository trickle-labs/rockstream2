# MS-153A.2 Checkpoint-Closure Observe-Only Verification (`evidence/ms153a/a2-checkpoint/`)

**Base:** `c6f399944f9c92bd4d46fb90b5831bd51bba147a` (`main`, PR #948 + PR #949) · **SlateDB `0.19.0`** (`53c649b2`) · **`object_store 0.14.3`** · **Tracking:** #924

## Disposition

**`useful_candidate_observed_no_install` (`authorizes_a3: false`).**
- Proof-first gate passed: [`checkpoint-closure.md`](checkpoint-closure.md) was independently reviewed (`PROOF_APPROVED`, 0 BLOCKER/MAJOR/MEDIUM findings; 3 LOW notes applied) against pinned SlateDB `0.19.0` source, `crates/rock-cli/src/native/`, and reused H1/C2a/b/C4a/b/R5 archives before enabling the opt-in eligibility extension (`allow_compaction_checkpoints: true`).
- Original archives (`a0/`, `a1/`, `a2/`, `a2-preventive/`, `preventive/`) are preserved untouched.
- Default behavior remains disabled (`VersionBarrierMode::Disabled`, `allow_compaction_checkpoints: false`). No credit installation, replenishment, waiting, forced GC, retries into success, larger histories, live campaigns, or A.3 authorization occurred.

## Fresh 32-Image Preventive Observe Results (`summary.json`)

Reused archived disabled control: [`evidence/ms153a/a2-preventive/summary.json`](../a2-preventive/summary.json) (`#control`). All 15 checked equivalence fields matched (`archived_control_equivalent: true`).

| Field | Value |
| --- | ---: |
| Accepted ordinary changes | `1,976` |
| Committed cut / held offer | `1,977` / `1,978` (`cut=1978:order=101`) |
| First actual refusal | `"MS-147 recovery version reserve"` (`original_refusal_retained: true`) |
| Preventive episodes | `10` (`peak = 396` objects / `670,177` B) |
| Ledger before -> after | `[1977, 127]` -> `[1977, 127]` (unchanged) |
| `q_seq` / `verified_seq` / `last_l0_seq` / `oracle_sequence` | `1,977` / `1,977` / `1,977` / `1,977` |
| `manifest_id` / `final_manifest_id` / `independent_manifest_id` | `754` / `754` / `754` |
| `compactions_id` / `final_compactions_id` | `618` / `618` |
| `replay_after_wal_id` / `suffix_files` | `1,978` / `0` |
| `l0_count` / `active_jobs` / `flushed` | `3` (`< 4`) / `false` / `false` |
| `checkpoint_count` / `independent_checkpoint_count` / `protected_count` | `8` / `8` / `8` (all settled internal compaction checkpoints) |
| `expected_head_matches` | `true` |
| `candidate_remaining` / `independent_candidate` / `terminal_verified_remaining` | `8,141` (`8,192 - 51`) |
| Useful candidate check (`R < 129 <= 8,192 - C`) | `127 < 129 <= 8,141` (`gain = 8,014`) |
| Observe outcome | `Observed { would_admit: true, reason: "useful candidate observed without installation" }` |
| `metadata_reads` / `elapsed_ms` | `2` / `6 ms` (`<= 12,000 ms`) |
| `work_budget` / `work_spent` / `work_margin` | `668,782,928` / `11,185,550` / `657,597,378` |
| Provisional 4B allowance / unallocated margin | `938,214,362` / `269,431,434` |
| `calls_before` -> `calls_after` (`[work, control]`) | `[4091, 4095]` -> `[4091, 4076]` (`19` control calls spent) |
| `store_size_at_refusal` | `[244, 422,610]` |
| `store_stats.deletes` / `sst_deletes` | `[3,726, 6,392,408]` / `574` |
| `close_result` | `Ok(null)` |
| Wall time (full test incl. 1,976 updates) | `77.68 s` (`78.79 s` real) |
| OS peak RSS (`/usr/bin/time -l`, precompiled) | `107,659,264` B (`~102.67 MiB < 384 MiB`) |

## Limitations & Follow-Ups

- **Control-call pool note:** On this run, `calls_before -> calls_after` moved `[4091, 4095] -> [4091, 4076]` (`19` control calls spent, `0` work calls spent) because read-only metadata/SST requests charge the `control` pool. Both pools had massive headroom (`4,091` / `4,095`). Before any multi-page/live/Silo or A.3 promotion, align `MS153A2_MIN_CONTROL_CALLS` with the full `310 + 16 = 326` read-call reserve.
- **Open assumptions:** Exclusive single-credential ownership, upstream #900 (contradictory `LIST` pagination) and #901 (pre-claim WAL-end agreement) remain unchanged from [`a1/closure.md`](../a1/closure.md).
- **No A.3 authorization:** `authorizes_a3: false`.

## Commands Run

```sh
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_ -- --test-threads=1
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate --no-run
/usr/bin/time -l env MS153A2_CHECKPOINT_TRACE_DIR="$PWD/evidence/ms153a/a2-checkpoint" cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_checkpoint_32_preventive_observe -- --ignored --nocapture --test-threads=1
(cd evidence/ms153a/a2-checkpoint && shasum -a 256 checkpoint-closure.md README.md summary.json > SHA256SUMS && shasum -a 256 -c SHA256SUMS)
```
