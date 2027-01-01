# MS-153A.1 v8 — Version Closure Proof (`closure.md`)

**Baseline:** Rockstream `9fd69f53e858f1e8c0865799679d513e4940372a` (PR #926, MS-153A.0 v7) · **SlateDB `0.19.0`** (registry checksum `238766384428bce0908259281bc51d12b1cf9c33d65acde821e5ce9b7eec36b5`) · **`object_store 0.14.3`** (`051c2a7c924939feca727590c50b06d1dbe6cd3842f017c5229980cfabbf9c89`).

Every statement below is labelled **source reasoning**, **measured evidence**, **calculation**, or **assumption**.

## Scope and Invariant

**Assumptions (not all observable by a single recovering worker):**
1. Single exclusively owned installation (`ms147-v1/<id>`) with one serialized writer at a time (`EpochClaim::ExpectCurrent`).
2. Canonical stock `OnlineScheduler` lineage (`db.rs:210-258`) with `l0_max_ssts = 4`, `l0_max_ssts_per_key = 4`, `max_subcompactions = 1` for newly planned jobs, `worker_heartbeat_timeout = 8s`, `heartbeat_interval = 5s`.
3. Atomic conditional object creation (`PutMode::Create`), strongly consistent complete `GET`/`LIST`/`DELETE`, unique stable object identities, and definitive predecessor I/O finality before takeover.
4. Relaunch uses fresh entropy. No outside mutations, TTL, merge operands, custom filters, segmented trees, shared/projected views, trivial moves, or incremental commits.

**Definitions:**
- `V = 8192` (`ONLINE_VERSIONS`).
- Each identity is an exact non-owner `(key bytes, storage sequence)` scoped to the installation, keeping original kind (`Value` | `Tombstone`) and value bytes. Owner records (`b"owner"`) and empty fences are verified independently.
- `S(t)` = authoritative selected SST identities in manifest at revision `t`.
- `W(t)` = contiguous replay suffix above `replay_after_wal_id` after at most one byte-exact first overlap.
- `E(t) = S(t) ∪ W(t)`. Multiplicity is validated before set conversion.
- `D(t)` = distinct identities funded after hypothetical serialized cut 0 (including unbound unresolved reservations `B`).
- **Invariant:** At every authoritative effect (including intermediate retries), `E(t) ⊆ S(0) ∪ D(t)`. Locally, any identity once absent after selection never returns on that lineage (`no_forbidden_return`). With `0 ≤ R ≤ V`, `R + |A| + sum(B) = V`, and `E(t) ⊆ A`, `R + U ≤ V` holds where `U` is the maximum recoverable count without another debit.

## Producer Matrix and Induction

Number nonempty L0 views `F1…Fn` by first publication (never ULID ordering). Canonical tree has newest-first L0 `[Fn…F(k+1)]` and at most one run 0 carrying surviving history through `k` and watermark `Fk` (`n = k = 0` initially).

| Producer / Step | Pinned Source Basis | Claim & Proof Step | Falsifying Control | Residual Uncertainty |
| --- | --- | --- | --- | --- |
| **Foreground & WAL** | `db.rs:1336-1405` (**source reasoning**) | `reserve(wal_rows)` commits under `version_ledger` mutex before `VersionSubmitted` and `db.write(batch)`. Unbound reservation `B` stays charged across lost/suppressed attempts; refund on timeout/absence is forbidden. | L1 (pause after debit), L2 (suppress WAL), L3 (lost reply after WAL effect) | Pre-cut queued writes, controls, maintenance, feedback, and older snapshots must be excluded at cut 0 (**assumption**). |
| **Flush** | `slatedb-0.19.0/src/db.rs:405-450`, `batch_write.rs`, `memtable_flusher/manifest_writer.rs` (**source reasoning**) | Freeze stamps `replay_after_wal_id`; ready prefix publishes strictly advancing WAL floor and L0 views in sequence order. Empty upload adds no index. `E' ⊆ E` (modulo already-funded `D`). | H0 flush steps; deletion-rich flush/tombstone history | None under single serialized writer with `max_wal_flushes_before_l0_flush = 4096`. |
| **Schedule** | `db.rs:210-258` (`OnlineScheduler`), `compactor_state.rs` (**source reasoning**) | Proposes only when `l0.len() >= 4` and no active job exists. Skips `max(0, l0 + runs - 8)` newest views; consumes oldest consecutive suffix `J` (4..=8 L0s) plus run 0 iff present. Single active job prevents competing run replacement. | C5b pure classifier (`[5,4,3,2,1]` accepts `[4,3,2,1]`, rejects `[5,4,3,2]`) | Depends on canonical scheduler history (**assumption**). |
| **Replace** | `slatedb-0.19.0/src/compaction_worker.rs`, `retention_iterator.rs`, `compactor.rs`, `compactor_state.rs:1271-1272` (**source reasoning**) | For consumed input `I` and output `O`, compaction preserves only entries from `I` with unchanged kind and bytes (`O ⊆ I`). `S' = (S - I) ∪ O`, `k` advances to `j`, V2 marker `last_compacted_l0_sst_view_id = J[0]`. | C3a natural 3-job chain; C3b injected J2/swapped handles; C4a/C4b crash cuts | V2 drops `last_compacted_l0_sst_id`; verified via pre-merge L0 view-to-physical mapping (**measured evidence** in A.0 archive). |
| **Stale writer** | `slatedb-0.19.0/src/memtable_flusher/manifest_writer.rs`, `manifest/mod.rs` (**source reasoning**) | On `AlreadyExists`, reload remote manifest, take remote run and V2 marker `Fj`. Local `[Fp…F(q+1)]`: hit with `q < j ≤ p` trims absorbed suffix; miss with `j ≤ q` is already trimmed; `j > p` excluded by sole-writer ordered publication. | C1 (`ms153a0-h1-writer` real `AlreadyExists` retry, m+1→m+3) | Expiry metadata verified separately from structural preservation. |
| **Stale compactor** | `slatedb-0.19.0/src/compactor_state_protocols.rs`, `compactor_state.rs` (**source reasoning**) | On conflict, reload, checkpoint again, merge current writer L0s above marker; preserve newer L0s, checkpoints, WAL progress. Terminal `Compacted` with missing L0s transitions to `Failed` without rollback (`compactor.rs:1139-1154`). | C2a detached checkpoint competitor; C3c synthetic obsolete J2; C4b | Natural reachability of C3c-style obsolete jobs is excluded by `classify_inherited` preflight. |
| **Authority & GC** | `slatedb-txn-obj`, `garbage_collector/manifest_gc.rs`, `compactions_gc.rs` (**source reasoning**) | Conditional `PUT` (`If-None-Match` / `Create`) ensures at most one winner per revision. GC deletes only below `manifest.boundary` / `compactions.boundary`. Late creates at or below boundary cannot become current head. | C2b isolated stock manifest-only GC post-write rejection | Relies on strongly consistent `LIST` (open risks #900 pagination, #901 pre-claim WAL end). |

## SlateDB 0.19.0 Deltas vs 0.18.1

1. **`creator_epoch_size = SIZEOF_U64` (+8 bytes)** in `slatedb-0.19.0/src/format/sst.rs:1286`. Accounted in `freeze.md`.
2. **Automatic final replay freeze** in `slatedb-0.19.0/src/db.rs:539-548`: after WAL replay completes, SlateDB calls `self.memtable_flusher.refresh_manifest().await?` and freezes the replayed memtable with `current_memtable_wal_id` in the background. Any post-open `Owner` batch therefore lands in a fresh memtable after that freeze (separate activation owner).
3. **V2 manifest marker:** `last_compacted_l0_sst_view_id` is persisted; `last_compacted_l0_sst_id` is dropped on V2 decode and mapped from the pre-merge manifest's L0 list.
4. **Open upstream risks:** #900 (contradictory `LIST` pagination) and #901 (pre-claim WAL-end agreement) remain explicit assumptions, not covered by single-page `InMemory` fixtures.
