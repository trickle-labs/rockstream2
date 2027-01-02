# MS-153A.2 Corrected Observe-Only Verification (`evidence/ms153a/a2-verified/`)

**Base:** `8ccf8a147a6708fb46bca43a050a837d64c8cbea` (`main`, post-PR #953) · **SlateDB `0.19.0`** (`53c649b2`) · **`object_store 0.14.3`** · **Tracking:** #924

## Disposition

**`useful_candidate_observed_no_install` (`authorizes_a3: false`).**
- Resolves the remaining MS-153A.2 observe-only verification gaps after PR #953 without enabling installation, replenishment, waiting, forced GC, retries into success, larger histories, or live campaigns.
- All prior archives (`a0/`, `a1/`, `a2/`, `a2-checkpoint/`, `a2-final/`, `a2-preventive/`, `preventive/`) are preserved byte-identically.
- Default behavior remains disabled (`VersionBarrierMode::Disabled`, `allow_compaction_checkpoints: false`).

## Gaps Resolved

1. **Held-offer ordering (`db.rs`, `online/tests/ms153a2.rs`):** `HeldOffer` now carries `offer_time` alongside `source`, `incarnation`, actual immutable `Tx`, SHA-256 `payload_digest`, and `original_deadline`. Construction validates `original_deadline >= offer_time`, and observation rejects a future `offer_time`. In `run_32_preventive_arm`, the actual immutable `HeldOffer` is constructed **before** the ordinary admission decision (`admit_ms147_ordinary_data`), its exact transaction is used on the accepted path, and the exact same `HeldOffer` (including `offer_time`, `original_deadline`, `source`, `incarnation`, `tx`, and `payload_digest`) is preserved through refusal and observation without reconstruction or deadline reset. Added `ms153a2_held_offer_ordering_and_identity_preservation`.
2. **Accounting (`db.rs`, `recovery_budget.rs`, `online/tests/ms153a2.rs`):** Corrected the documented PUT reservation to **`1,572,824` bytes** (`1 MiB + 524,248`) without changing the existing constant `MS153A2_MIN_WORK_PUT_BYTES = (1 << 20) + 524_248` (note: prior `a2-final/README.md` misstated this as `1,572,864` and is preserved byte-identically). Replaced both `unwrap_or(0)` calls in `Budget::observe_pool_headroom` with checked, fail-closed error propagation (`exposure objects underflow`, `exposure bytes underflow`), and ensured `try_observe_version_barrier_with_budget_and_deadline` fails closed with `InvalidEvidence` rather than swallowing an accounting error. Added `ms153a2_exposure_underflow_fails_closed` and explicit `assert_eq!(MS153A2_MIN_WORK_PUT_BYTES, 1_572_824)`.

## Corrected 32-Image Preventive Observe Results (`summary.json`)

Reused proof: [`evidence/ms153a/a2-checkpoint/checkpoint-closure.md`](../a2-checkpoint/checkpoint-closure.md).
Reused archived disabled control: [`evidence/ms153a/a2-preventive/summary.json`](../a2-preventive/summary.json) (`#control`).
Both `archived_control_equivalent: true` and `independent_candidate_reconciled: true` passed hard assertions.

| Field | Value |
| --- | ---: |
| Accepted ordinary changes | `1,976` |
| Committed cut / held offer cut | `1,977` / `1,978` |
| Held offer constructed before admission | `true` (`pre_admission_elapsed_ms = 0`) |
| Held offer source / incarnation / xid | `ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1` / `1` / `1,978` |
| Held offer fingerprint | `cut=1978:xid=1978:inc=1:sha256=d0799052b2605e1a` |
| Held offer SHA-256 digest | `d0799052b2605e1aadacfe9542dfdafa84fd3cad955662b1a4f18c4411fbe0e4` |
| First actual refusal | `"MS-147 recovery version reserve"` (`original_refusal_retained: true`) |
| Preventive episodes | `10` (`effective_before` max `394` objects / `676,306` B; store peak `396` / `677,703` B) |
| Ledger before -> after | `[1977, 127]` -> `[1977, 127]` (unchanged) |
| `q_seq` / `verified_seq` / `last_l0_seq` / `oracle_sequence` | `1,977` / `1,977` / `1,977` / `1,977` |
| `manifest_id` / `final_manifest_id` / `independent_manifest_id` | `754` / `754` / `754` |
| `compactions_id` / `final_compactions_id` | `618` / `618` |
| `replay_after_wal_id` / `suffix_files` | `1,978` / `0` |
| `l0_count` / `active_jobs` / `flushed` / `mutation_finality_unknown` | `3` (`< 4`) / `false` / `false` / `false` |
| `checkpoint_count` / `independent_checkpoint_count` / `protected_count` | `7` / `7` / `7` (all settled internal compaction checkpoints) |
| `expected_head_matches` | `true` |
| `independent_e_count` (`C`) | `51` |
| `candidate_remaining` / `independent_candidate` / `terminal_verified_remaining` | `8,141` (`8,192 - 51`) |
| Useful candidate check (`R < 129 <= 8,192 - C`) | `127 < 129 <= 8,141` (`gain = 8,014`) |
| `metadata_reads` / `elapsed_ms` | `2` / `4 ms` (`<= 12,000 ms`) |
| `work_budget` / `work_spent` / `work_margin` | `668,782,928` / `11,185,374` / `657,597,554` |
| Provisional 4B allowance / unallocated margin | `938,214,362` / `269,431,434` |
| `control_call_reserve` / `work_call_reserve` | `326` / `128` |
| `work.puts` reserve (`MS153A2_MIN_WORK_PUTS` / `MS153A2_MIN_WORK_PUT_BYTES`) | `2` objects / `1,572,824` B (`1 MiB + 524,248`) |
| `calls_before` -> `calls_after` (`[work, control]`) | `[4089, 4095]` -> `[4089, 4076]` (`19` control calls spent) |
| `exposure_before` -> `exposure_after` (`[objects, bytes]`) | `[8, 13576]` -> `[8, 13576]` (matches `store_stats.failed`) |
| `store_size_at_refusal` | `[238, 405,135]` |
| `store_stats.puts` / `deletes` / `sst_deletes` | `[3,996, 6,834,684]` / `[3,732, 6,415,921]` / `579` |
| `close_result` | `Ok(null)` |
| Wall time (full test incl. 1,976 updates) | `75.73 s` (`75.93 s` real) |
| OS peak RSS (`/usr/bin/time -l`) | `108,888,064` B (`~103.84 MiB < 384 MiB`) |

## Limits

- Completion permits separately scoped A.3 review only. **`authorizes_a3: false`.**
- Exclusive single-credential ownership, MS-151, #897 deferral, and all existing limits/dependencies remain unchanged.

## Commands Run

```sh
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_ -- --test-threads=1
/usr/bin/time -l env MS153A2_CHECKPOINT_TRACE_DIR="$PWD/evidence/ms153a/a2-verified" cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_checkpoint_32_preventive_observe -- --ignored --nocapture --test-threads=1
(cd evidence/ms153a/a2-verified && shasum -a 256 README.md summary.json > SHA256SUMS && shasum -a 256 -c SHA256SUMS)
```
