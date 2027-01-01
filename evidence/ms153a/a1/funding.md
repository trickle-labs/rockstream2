# MS-153A.1 v8 — Recovery Route Funding & Historical Sensitivities (`funding.md`)

Reused baseline: [`evidence/ms148/funding.md`](../../ms148/funding.md) · Code: `crates/rock-cli/src/native/counters.rs`, `recovery_budget.rs`, `recovery_dispatch.rs`.

## Logical Work Budget (2,000,000,000 Total)

- Total budget: `2,000,000,000`
- Unavailable reserve: `210,773,846`
- Spendable construction budget: **`1,789,226,154`**
- Fixed startup subtotal `F`: **`339,269,010`** (lifecycle `286,531,584` + activation maps `26,438,016` + head allowances `688,128` + cleanup `22,610,918` + delivery `3,000,000` + init `364`). Leaves `1,449,957,144` after `F`.
- Restore reserve: `27,864,636 + 2 × 198,861,728 =` **`425,588,092`**
- Stock inventory capture: `2,560 × 1,024 =` **`2,621,440`**
- Heartbeat recheck including capture: `64 Mi =` **`67,108,864`** (recheck alone `64,487,424`)
- Wider `P` (33B key + 1,024B value): `563,523,425` (stock) / `563,527,317` (drain)
- Canonical `P`: `529,164,605` (stock) / `529,168,497` (drain)
- General selected `Q`: **`248,265,744`** (canonical `216,214,779`)
- Conditional idle `Q` (3 L0s + 1 run, `h = 4`, `o = 7`): `19,956,872 + 151,507,660 + 50,855 + 1,454,080 + 50,331,648 =` **`223,301,115`** (retained for analysis; general `Q` remains enforced in production).

## Typed Continuation Routes (`Ms147Route`)

Proposed additional C4b comparison allowances (from `evidence/ms148/funding.md:234-257`):
- Raw capture (`recovery_tail::capture`): `21,436,140`
- Lookup & equality (`Versions::observe` + `compare`): `33,324,032`
- Snapshot metadata (`selected`): `45,010,808`
- **Subtotal:** `99,770,980`
- With general `Q = 248,265,744`: `348,036,724`

| Route | Required Remaining Before Mutation | Construction Total (with `CLASSIFY_WORK`) | Margin vs `1,789,226,154` |
| --- | ---: | ---: | ---: |
| `Stock` | `425,588,092` | `1,333,688,943` | **`+455,537,211`** |
| `Stock` + heartbeat recheck | `425,588,092` | `1,398,176,367` | **`+391,049,787`** |
| `Drain` (selected `Q`) | `673,853,836` | `1,579,337,139` | **`+209,889,015`** |
| `Stock` + unrestricted 2nd `P` (rejected) | — | `1,894,525,392` | **`-105,299,238`** |
| `ReconcileSelected` (general `Q` only) | `673,853,836` | `1,581,954,687` | **`+207,271,467`** |
| **`ReconcileSelected` (general `Q` + comparison allowances)** | **`773,624,816`** | **`1,681,725,667`** | **`+107,500,487`** |

**Prospective adapter charges (enforced at runtime):**
- `inherited::CLASSIFY_WORK = 2,560 * 1,024 + 65,536 = 2,686,976` (charged in `db.rs::prepare` before `classify_inherited` and `validate_subcompaction_context`).
- `RawRestoreCapture` row copies in `state.rs::restore_mode_for_request_inner` prospectively charge `key.len() + value.len()` before copying (bounded inside `C4B_CAPTURE = 21,436,140`).
- `verify_reconciled_activation` prospectively charges `expected_image.work_cost()` before `to_images()`, plus `1,024` per canonical WAL suffix listing entry (bounded inside `C4B_LOOKUP_EQ = 33,324,032`).
- General `Q = 248,265,744` remains enforced in production (`Ms147Route::SELECTED_Q`).

**Calculation (historical wider sensitivities):**
- Additional historical sensitivities (`lifecycle depth 82,862,080 + live seed 1,454,080 + cleanup owner 180 + live head 4,989,538 = 89,305,878`, plus `45,010,808` snapshot metadata on `P`):
  - Wider `P` + general `Q`: margin = **`-24,129,223`**
  - Wider `P` + conditional idle `Q`: margin = **`+835,406`**
  - Canonical `P = 529,164,605` (saving `34,358,820`) + general `Q`: margin = **`+10,229,597`**
- New `classify_inherited` classifier uses bounded fixed-width projections on the already-fetched manifest, jobs, and inventory (negligible relative to the `110,187,463` margin; explicitly priced in `ms153a1_funding`).

## Physical Control & Recovery Grants (Unchanged)

| Pool | PUT Attempts | Bytes |
| --- | ---: | ---: |
| Recovery total | `64` | `8 MiB` |
| Stock work | `54` | `6 MiB` |
| Startup GC | `4` | `1 MiB` |
| Fence + owner | `2` | `0.5 MiB` |
| Exclusive drain work | `12` | `3.5 MiB` |
| Cleanup (2 independent grants) | `4` each | `0.5 MiB` each |
| Single request / response cap | — | `2 MiB` each |

## Historical MS-148 Arithmetic Reconciliation

- Ordinary (`32` / `256` / `1,024` images): `1,976` / `1,921` / `1,732` accepted changes; `R = 127` / `125` / `125`.
- Lifecycle `1,024`: `8,192 - (1,031 + 2,050 + 2,734 + 673 + 12) = 1,692` (`< 2,829` required for second Build).
- Lifecycle `256`: `8,192 - (263 + 514 + 2,734 + 673 + 12) = 3,996`; physical `136 + 441 + 8 × 120 = 1,537` (`>= 1,536`, refused by strict `< 1,536`).
- Scope note: Arithmetic reconciliation only; raw MS-148 live trace replay is unavailable in this workspace and marked unknown (no new live campaign executed).

## R14 Corrected Spendable Margin

- Spendable budget: `2,000,000,000 − 210,773,846 = 1,789,226,154`.
- PR #942 baseline (`5d0598c0`) spendable margin: `1,789,226,154 − 759,696,032 = 1,029,530,122` (prior summary reported unadjusted `2,000,000,000 − 759,696,032 = 1,240,303,968`).
- Current `r_suite_summary.json` measured run: `1,789,226,154 − 759,695,506 = 1,029,530,648` (unadjusted `1,240,304,494`).
