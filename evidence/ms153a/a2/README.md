# MS-153A.2 Evidence Package (`evidence/ms153a/a2/`)

**Base:** `25351ae1` (PR #944 LIST protections + PR #946 MS-153A.1 v8 completion) · **Spec:** `docs/planning/ms153a.md` at `4e2c5b131720e0c67c5a73efb91c2b3c75a5be2d` · **SlateDB `0.19.0`** · **`object_store 0.14.3`**

## Authorization & Scope

Separate MS-153A.2 observe-only authorization for the initial 32-image component gate, **without releasing version credits**. Preserves:
- SlateDB `0.19.0` and `object_store 0.14.3`
- PR #944 LIST contradiction protections
- MS-151, #897 deferral, immutable subscription grants, and all existing `a0/` and `a1/` archives
- Default-disabled barrier mode (`VersionBarrierMode::Disabled`), zero credit installation, zero durable authority changes

## Funding Proof (Inside 4B Service Envelope)

- `MS147_AGGREGATE_LIMITS.work`: `4,000,000,000`
- Protected kernels: `2 × 1,500,000,000 = 3,000,000,000`
- Protected ordinary non-kernel + turn + cleanup:
  - `MS147_FRESH_NON_KERNEL_WORK` = `36,174,720`
  - `subscription::TURN_WORK` = `3,000,000`
  - `ms147_cleanup_work()` = `22,610,918`
  - Subtotal = `61,785,638`
- Remaining 4B allowance (matches provisional pricing): **`938,214,362`**
- Proven worst-case A.2 observation bound (`recovery_tail::ms153a2_observe_work_bound()`): **`656,656,640`**
  - Empty replay suffix (`files.len() == 0`), `VERIFY_BYTES` (48 MiB), `8,192` non-owner rows, `8,192` owner rows (`<= 1,024` B), `128` surviving `0head` rows (`MS147_HEAD_MAP_ITEMS = 160` per `preflight::preflight` and `recovery_tail.rs:2251`, `25×` per byte for `<= 1` MiB head space), `MS147_SEED_CHECK_WORK`, selected-head comparison, `head_match_work`, expected-head byte equality (`<= 1` MiB), pre/post `CLASSIFY_WORK`, pre/post WAL listings, pre/post remote manifest/compactions reads, and final metadata equality check.
  - Note: Using legacy `MAX_HEAD_MAP_ITEMS = 1,280` (`5 × 256`) would yield `1,134,188,800` (`> 938,214,362`). MS-147 enforces `160` (`5 × 32`) via `preflight::preflight`.
- Unallocated spare margin inside 4B: **`281,557,722`**
- `MS147_RECOVERY_WORK`: **`2,000,000,000`** with unavailable reserve **`210,773,846`** (`1,789,226,154` spendable) — **completely untouched**.

## Implementation Summary

- `crates/rock-cli/src/native/recovery_tail.rs`:
  - `ProfileVersionLedger`: monotonic checked `generation: u64` + read-only `snapshot() -> (u64, usize)`. Failed `reserve()` leaves both `generation` and `remaining` unchanged.
  - `verify_with_versions_and_head(...)` / `selected_with_head(...)`: optional metered expected-head byte equality flag for the newest surviving `0head`; cold `verify_with_versions(...)` unchanged.
  - `ms153a2_observe_work_bound()`: checked exact worst-case observation work derivation.
- `crates/rock-cli/src/native/recovery_budget.rs`:
  - Read-only `Budget::observe_headroom()` returning `(work.calls, control.calls, work.puts.objects, work.puts.bytes, work_denied, control_denied)` with zero mutation.
- `crates/rock-cli/src/native/db.rs`:
  - `VersionBarrierMode::{Disabled, Observe}` (no `Install` mode in A.2).
  - `VersionBarrierBinding`, `VersionBarrierOutcome`, `VersionBarrierReport`.
  - Private `Authority::try_observe_version_barrier(...)` and `try_observe_version_barrier_with_budget(...)`.
- `crates/rock-cli/src/native/mod.rs`:
  - Captures `pending_at_entry = state.pending()` before `turns.before_input`; keeps default disabled with zero credit installation.

## Verification Results

### Unit & Funding Controls (`ms153a2_funding_proof`, `ms153a2_unit_controls`)

Passed (`2 passed, 1 ignored`, `0.05s`):
- Funding proof: `observe_bound = 656,656,640 <= 938,214,362` (margin `281,557,722`); 2B recovery and `210,773,846` reserve untouched; `ProfileVersionLedger` monotonic generation & overflow safety; `128/129` ordinary guard boundary.
- Unit controls: `Disabled` mode (0 reads), `remaining = 129` (`Ineligible`), stale `path` / `epoch` / `ledger_generation` / `ledger_remaining`, unsupported states (`pending_at_entry`, `unresolved_submission`, `has_active_grant`, `has_protected_delivery`, `has_reader_pin`), one-short funding (`bound - 1` -> `Unfunded`, 0 reads), exact funding (`bound` -> `Observed { would_admit: true }`, `ledger_after == ledger_before`), corrupted canonical head (`InvalidEvidence`, `expected_head_matches == Some(false)`), malformed WAL filename (`InvalidEvidence`), and optional flush (`flushed == true`, `metadata_reads == 3`, `suffix_files == 0`, `ledger_after == ledger_before`).

### Matched 32-Image Component Histories (`ms153a2_matched_32_histories`, `summary.json`)

Executed on the **exact frozen MS-148 ordinary uninterrupted schedule** (delivery enabled without registered clients, Q4 absent, no lifecycle commands, SlateDB `0.19.0`, `InMemory` store, `/usr/bin/time -l` OS peak RSS = **`107,790,336` B (~102.80 MiB < 384 MiB)**, wall `51.88 s` for both arms):

| Field | Control (`Disabled`) | Observe (`Observe`) |
| --- | ---: | ---: |
| Accepted ordinary changes | `780` | `780` |
| Committed cut / held offer | `781` / `782` | `781` / `782` |
| First actual refusal | `"storage pressure"` | `"storage pressure"` |
| Ledger before -> after | `[781, 4985]` -> `[781, 4985]` | `[781, 4985]` -> `[781, 4985]` |
| Independent `E` / `8192 - E` | `56` / `8136` | `56` / `8136` |
| Prospective retirements | `3151` | `3151` |
| Manifest / `last_l0_seq` / L0 / checkpoints | `295` / `781` / `4` / `48` | `295` / `781` / `4` / `48` |
| Store size at refusal | `[1536, 2,914,456]` | `[1536, 2,914,558]` |
| Deletes / `sst_deletes` | `[30, 39,160]` / `0` | `[30, 39,162]` / `0` |
| Observe outcome | — | `Ineligible { reason: "ordinary version guard not refused" }` |
| Observe reads / work spent | — | `0` / `0` |

Cross-check: running existing `ms148_windows` (`MS148_ROWS=32 MS148_ARM=ordinary MS148_SERVICE=uninterrupted`) on `main` (`25351ae1`) produced the **same** first refusal (`"storage pressure"` at `cut=781`, `offered=782`, `effective=[1538, 2,915,124]`, `remaining=4,985`, `l0=4`, `deletes=[28, 38,606]`, `sst_deletes=0`).

## Disposition

**STOP / OBSTRUCTED (`authorizes_a3 = false`).**
On the frozen MS-148 32-image ordinary uninterrupted `InMemory` component schedule under SlateDB `0.19.0`, the first actual refusal is physical `"storage pressure"` (`1,536` objects, `l0 = 4`, `48` checkpoints, `remaining = 4,985`), **before** the ordinary version guard (`< 129`) is ever reached. The observe-only barrier correctly declined without probing or mutating the ledger. **A.3 is not authorized from this run.** No credit installation, replenishment, retry into success, dependency change, or live campaign was performed.

## Commands Run

```sh
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_ -- --test-threads=1
/usr/bin/time -l env MS153A2_TRACE_DIR="$PWD/evidence/ms153a/a2" cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_matched_32_histories -- --ignored --test-threads=1
shasum -a 256 -c evidence/ms153a/a2/SHA256SUMS
```
