# MS-153A.1 v8 — Memtable Freeze Ceiling & Recovery Induction (`freeze.md`)

**Baseline:** Rockstream `9fd69f53e858f1e8c0865799679d513e4940372a` · **SlateDB `0.19.0`** (`l0_sst_size_bytes = 1,048,576`, `max_unflushed_bytes = 4,194,304`, `max_wal_flushes_before_l0_flush = 4,096`, `block_size = 4,096`, `block_alignment = false`, `min_filter_keys = 1,000`).

## Historical 0.18.1 Bound vs Exact 0.19.0 Bound

- **Calculation (0.18.1 historical baseline):** Estimated encoded size ceiling of any canonical active memtable = **888,547 bytes**, leaving **160,029 bytes** below the `1,048,576`-byte automatic freeze threshold (`db.rs:138`).
- **Source reasoning (0.19.0 delta):** Comparing `slatedb-0.19.0/src/format/sst.rs:1150-1325`, `format/block.rs:68-85`, `format/row.rs:172-182`, and `filter.rs:114-119`:
  - `estimate_encoded_size_compacted` computes:
    - `row_encoded = raw_entries_bytes + (2 + 2 + 4 + 1) * entry_num`
    - `n_blocks = ceil(row_encoded / 4096)`
    - `data_blocks = row_encoded + 2 * entry_num + 4 * n_blocks`
    - `index_size = n_blocks * (12 + 2) + 4`
    - `meta_size = 12 + 16 + 16 + 1 + 1 + 12 + 16 + 1 + creator_epoch_size + 4 + 8 + 2`
    - `filter_size = 0` when `entry_num < 1000`, else `2 + (2 + 19 + 8) + (ceil(entry_num * bits_per_key / 8) + 2) + 4`
    - `stats_size = 24 + 16 + n_blocks * 6 + 4`
  - **Only estimator change in 0.19.0:** `let creator_epoch_size = SIZEOF_U64;` (**+8 bytes**) at `slatedb-0.19.0/src/format/sst.rs:1286`.
- **Calculation (0.19.0 bound):** `888,547 + 8 = 888,555 bytes`, leaving **160,021 bytes** of margin below `1,048,576`.

## Trigger Analysis

1. **Size trigger (`max_unflushed_bytes = 4 MiB`, `l0_sst_size_bytes = 1 MiB`):** Canonical worst-case active memtable (`≤ 2,114` non-owner rows, bounded source images + pending Build snapshot/tails + inline cancellation + projections + Sales + catalog + head + controls + owner + exact first overlap) stays at or below `888,555 bytes < 1,048,576 bytes` (margin `160,021 bytes`).
2. **WAL-count trigger (`max_wal_flushes_before_l0_flush = 4,096`):** Online admission bounds unflushed distance strictly well below 4,096 (single command + recovery owner flush << 4,096).
3. **Separate activation owner & automatic final replay freeze (0.19.0):**
   - `slatedb-0.19.0/src/db.rs:539-548` calls `self.memtable_flusher.refresh_manifest().await?` and **automatically freezes** the last replayed memtable with `current_memtable_wal_id` before returning from `DbBuilder::build()`.
   - Therefore, on a nonfresh open, the subsequent `Owner` write enters a fresh empty active memtable (size ≪ 1 MiB), preventing automatic freeze with a stale WAL watermark before explicit activation.
   - `wal_replay.rs:145-175` skips entries with `seq <= min_seq`, preserves `last_consumed_wal_file_id` even on an empty replayed memtable, and never moves the WAL watermark backwards.
   - Repeated interruptions within the supported supervision contract re-enter from a verified manifest and contiguous suffix satisfying the exact same hypotheses.

## Limits of This Argument

- Applies only to pinned SlateDB `0.19.0` with `writer_settings` (`db.rs:171-258`).
- Any future SlateDB upgrade, changed `l0_sst_size_bytes` / `max_unflushed_bytes`, or changed MS-147 record-size cap invalidates this bound and requires re-derivation.
