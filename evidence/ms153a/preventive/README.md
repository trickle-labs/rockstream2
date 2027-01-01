# MS-153A Preventive Maintenance Feasibility Evidence (`evidence/ms153a/preventive/`)

**Base:** `559effa63a2d90948ebc4d5100245693af979678` (`main`) · **SlateDB `0.19.0`** · **`object_store 0.14.3`** · **Related:** PR #948 (A.2 **STOP / OBSTRUCTED** retained unchanged)

## Disposition

**FEASIBLE (default-disabled ordinary `ms147-v1/` CDC preventive-maintenance slice).**
- Resolves the PR #948 physical-maintenance obstruction (`"storage pressure"` at `cut = 781`, `1,536` objects, `sst_deletes = 0`) on the 32-image ordinary `InMemory` component schedule under SlateDB `0.19.0`.
- Reaches the **exact natural 129-version guard**: `committed_cut = 1,977`, `first_refusal = "MS-147 recovery version reserve"`, `ledger_remaining = 127` (`< 129`).
- **PR #948's A.2 disposition remains STOP / OBSTRUCTED.** This result authorizes consideration of a separate A.2 observation review only (no credit installation, no A.2 expansion, no larger-size campaign, no release qualification).

## Scope & Preserved Limits

- Production path is **default-disabled** (`PreventiveMaintenanceMode::Disabled`) for ordinary `ms147-v1/` CDC only.
- Preserves pending-entry exclusion (`has_pending`), delivery ack-grace protection (`delivery_responding`), authority, mutation finality, typed identifier reserves, and the 32-revision compaction stall guard.
- Reuses existing `Budget`, `inventory`, `online_gc_ready`, `collect_once`, `CHECKPOINT_LIFETIME = 2s`, and MS-148 trigger/settlement constants.
- No forced compaction, gratuitous flush, artificial clock advancement, extra grant cycling, or unsupported retry.
- Unchanged limits: trigger `384` objects / `80 MiB`, settlement `<= 64` objects / `8 MiB`, GC grant `4` PUTs / `1 MiB`, physical pressure `1,536` objects / `160 MiB`, hard containment `2,560` objects / `256 MiB`, episode deadline `<= 12 s` (`48` polls × `250 ms`), prospective control-call reserve `48 * 8 + (effective_objects + 128) + 128` (`1,024` at `384` objects, `2,175` at `1,535`, `3,199` at `2,559`, all `<= 4,096`).
- Preserves SlateDB `0.19.0`, `object_store 0.14.3`, MS-151, #897 deferral, immutable grants, and untouched `a0/` and `a1/` archives.

## Key Observed Results (`summary.json`)

- **Episodes:** `10` bounded preventive maintenance episodes, all `settled = true`, all `gc_ran = true`.
- **First preventive episode causal witness (`cut = 193`):**
  - `effective_before`: `394` objects / `665,707` B (`>= 384`)
  - `effective_after`: `7` objects / `10,165` B (`<= 64` objects / `8 MiB`)
  - `elapsed_ms`: `1,279` ms (`<= 12,000` ms), `polls = 6`
  - `control_put_objects_spent = 3`, `control_put_bytes_spent = 758` B (`<= 4` PUTs / `1 MiB`)
  - `control_calls_spent = 459` (`<= 1,024` reserve)
  - `ledger_before = 7,373`, `ledger_after = 7,373` (unchanged version balance)
  - `eligible_after = []` (zero remaining eligible debt), `refs["protected"] = []` (asserted in `Store::eligible`), `verified_remaining = 8,148`
  - `store_stats`: `deletes = [390, 656,300]`, `sst_deletes = 59`, `peak = [396, 666,463]`
- **All 10 episodes range:**
  - `effective_before`: `384..394` objects
  - `effective_after`: `7..29` objects (`10,165..50,992` B)
  - `elapsed_ms`: `765..1,519` ms
  - `control_put_objects_spent`: `3` (`576..1,152` B)
  - `control_calls_spent`: `414..459`
  - `ledger_before == ledger_after` on all 10 episodes
- **End of run (`cut = 1,977`):**
  - `first_refusal`: `"MS-147 recovery version reserve"`
  - `ledger_remaining`: `127` (`< 129`)
  - `final_store_stats`: `peak = [396, 680,307]` (vs `1,536` obstruction in PR #948), `deletes = [3,779, 6,487,234]`, `sst_deletes = 584`, `puts = [3,995, 6,827,925]`, `gets = 8,299`, `lists = 4,169`, `failed = [7, 11,406]` (normal concurrent manifest CAS conflicts)
  - `close_result`: `Ok(null)`
  - Wall time: `77.41 s`, OS peak RSS (`/usr/bin/time -l`): `108,888,064` B (~103.84 MiB `< 384 MiB`)

> **Note on `checkpoints_before` / `checkpoints_after`:** These report fields sample `self.db.manifest()` (SlateDB's locally cached manifest view, which polls at `250 ms`), so they may lag behind the remote manifest right after `collect_once` commits. Remote checkpoint pruning is confirmed by `manifest_after = manifest_before + 1` (e.g., `76 -> 77`), `Store::eligible` asserting `refs["protected"] == []`, and `390` deleted objects including `59` SST deletes in episode 1.

## Commands Run

```sh
cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a_preventive -- --test-threads=1
/usr/bin/time -l env MS153A_PREVENTIVE_TRACE_DIR="$PWD/evidence/ms153a/preventive" cargo test -p rock-cli --bin rockstream --locked --offline --features test-publication-gate ms153a_preventive_32_ordinary -- --ignored --nocapture --test-threads=1
(cd evidence/ms153a/preventive && shasum -a 256 -c SHA256SUMS)
```
