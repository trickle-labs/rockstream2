# MS-153A.2 Matched 32-Image Ordinary Observe-Only History (Preventive Enabled)

**Branch:** `ms153a2-observe-32` (PR #948, reconciled with `main` `559effa6` and PR #949 `c0507bf4`) · **SlateDB `0.19.0`** · **`object_store 0.14.3`**

## Disposition

**`obstructed_or_ineligible` (`authorizes_a3: false`).**
- Original PR #948 `evidence/ms153a/a2/` (`"storage pressure"` at `cut = 781`, `1,536` objects) is preserved untouched.
- Enabling preventive maintenance (`PreventiveMaintenanceMode::Enabled` in the test harness only; production default remains `Disabled`) resolved the physical-pressure obstruction: both arms ran **10 settled preventive episodes** (`peak = 396` objects) and reached the **exact natural 129-version guard** at `committed_cut = 1,977` (`accepted_ordinary_changes = 1,976`, `held_offer_cut = 1,978`, `first_refusal = "MS-147 recovery version reserve"`, `ledger_before == ledger_after == [1977, 127]`).
- At the first genuine ordinary version refusal (`cut = 1,977`), every non-checkpoint producer condition was satisfied (`q_seq == last_l0_seq == oracle_sequence == 1977`, `suffix_files = 0`, `l0_count = 3 < 4`, `active_jobs = false`, `flushed = false`, `independent_e_count = 51`, `independent_candidate = 8,141`, prospective gain `8,014 >= 129`), and both pools were funded (`work_calls = 4,091`, `control_calls = 4,095`, `work_put_objects = 109`, `work_denied = false`, `control_denied = false`).
- However, unexpired checkpoints created by the ordinary `CHECKPOINT_LIFETIME = 2 s` cadence were still present at refusal time (`5` on control, `8` on observe; `terminal_protected_count = 5` / `8`). Per the A.2 rule (**never wait, collect, or retry inside the barrier to manufacture eligibility**), the observe-only barrier faithfully returned:
  - `outcome: { "kind": "ineligible", "reason": "checkpoints present" }`
  - `metadata_reads: 1`, `verified_seq: null`, `candidate_remaining: null`, `work_spent: 2,810,880` (`work_budget = 666,161,408`, margin `663,350,528`), `ledger_before == ledger_after == [1977, 127]`.
- **A.3 is NOT authorized from this run.** No credit installation, replenishment, wait, collection, or retry inside the barrier was performed.

## Matched Arm Comparison (`summary.json`)

| Field | Control (`Disabled`, preventive enabled) | Observe (`Observe`, preventive enabled) |
| --- | ---: | ---: |
| Accepted ordinary changes | `1,976` | `1,976` |
| Committed cut / held offer | `1,977` / `1,978` | `1,977` / `1,978` |
| Held offer fingerprint | `cut=1978:order=101` | `cut=1978:order=101` |
| First actual refusal | `"MS-147 recovery version reserve"` | `"MS-147 recovery version reserve"` |
| Preventive episodes | `10` | `10` |
| Ledger before -> after | `[1977, 127]` -> `[1977, 127]` | `[1977, 127]` -> `[1977, 127]` |
| `terminal_q_seq` / `last_l0_seq` / `oracle_sequence` | `1977` / `1977` / `1977` | `1977` / `1977` / `1977` |
| `terminal_manifest_id` / `compactions_id` | `754` / `618` | `754` / `618` |
| `terminal_l0_count` / `active_jobs` / `suffix` | `3` / `false` / `—` | `3` / `false` / `0` |
| `terminal_checkpoint_count` / `protected_count` | `5` / `5` | `8` / `8` |
| Independent `E` / `8192 - E` | `51` / `8,141` | `51` / `8,141` |
| `store_size_at_refusal` | `[185, 313,298]` | `[249, 431,087]` |
| `store_stats.peak` | `[396, 679,668]` | `[396, 677,965]` |
| `store_stats.deletes` / `sst_deletes` | `[3,785, 6,501,452]` / `588` | `[3,721, 6,397,409]` / `574` |
| Observe outcome | — | `Ineligible { reason: "checkpoints present" }` |
| `close_result` | `Ok(null)` | `Ok(null)` |

## Notes

- **4B work bound:** `observe_work_budget = 666,161,408 <= 938,214,362` (margin `272,052,954`), covering all 3 passes (pre, optional post-flush, final) and `MS147_STOP.objects = 2,560`.
- **Peak RSS:** The run that wrote `summary.json` compiled `rock-cli` inside `/usr/bin/time -l` (`1,649,049,600` B reflects `rustc`); the test-only run without recompilation recorded `107,708,416` B (~`102.72 MiB < 384 MiB`).
- **Diagnostic helper note:** The earlier run stopped inside `Store::eligible(&refs)` because that helper asserts `refs["protected"] == []`, which is false when unexpired checkpoints exist at refusal cut `1,977`. `run_32_preventive_arm` was updated to record `terminal_protected_count` directly and only call `store.eligible` when `protected_count == 0`.

## Command Run

```sh
/usr/bin/time -l env MS153A2_PREVENTIVE_TRACE_DIR="$PWD/evidence/ms153a/a2-preventive" cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a2_matched_32_preventive_histories -- --ignored --nocapture --test-threads=1
(cd evidence/ms153a/a2-preventive && shasum -a 256 -c SHA256SUMS)
```
