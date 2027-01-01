# MS-153A Checkpoint-Closure Proof Extension (`checkpoint-closure.md`)

**Status:** Independently reviewed — **PROOF_APPROVED** (`e54f1fe2`, 0 BLOCKER/MAJOR/MEDIUM findings; 3 LOW notes applied below) · **Base:** `c6f399944f9c92bd4d46fb90b5831bd51bba147a` (`main`, PR #948 + PR #949) · **SlateDB:** `0.19.0` (`53c649b2`, registry checksum `238766384428bce0908259281bc51d12b1cf9c33d65acde821e5ce9b7eec36b5`) · **`object_store`:** `0.14.3` (`051c2a7c924939feca727590c50b06d1dbe6cd3842f017c5229980cfabbf9c89`) · **Tracking:** #924

Every claim below is labelled **source reasoning**, **measured evidence**, **calculation**, or **assumption**.

## 1. Narrow Extension Proposed

Extend the MS-153A.2 observe-only eligibility check so that unexpired **settled internal compaction checkpoints** in `m0.checkpoints()` / `m1.checkpoints()` do **not** by themselves disqualify an observation. Keep the original exclusion for **every** unsupported, unsettled, named, non-expiring, current-manifest, duplicate, or uncertain checkpoint descriptor, and for non-empty `external_dbs()`.

This extension **does not**:
- wait for checkpoint expiry, force GC, delete checkpoints, or alter `CHECKPOINT_LIFETIME = 2s`;
- change any physical protection, `Budget`, `inventory`, `effective` exposure, settlement threshold, or version accounting rule;
- install version credits, replenish the ledger, or authorize A.3.

## 2. Scope and Assumptions

Retain all assumptions from [`evidence/ms153a/a1/closure.md`](../a1/closure.md):
1. (**assumption**) Single exclusively owned installation (`ms147-v1/<id>`) with one serialized writer (`EpochClaim::ExpectCurrent`), no `DbReader`, no clone, no external administrative mutations, and no concurrent outside checkpoint creation.
2. (**assumption**) Canonical stock `OnlineScheduler` lineage (`crates/rock-cli/src/native/db.rs:197-253`): `l0_max_ssts = ONLINE_L0` (4), `l0_max_ssts_per_key = ONLINE_L0` (4), `worker_heartbeat_timeout = 8s`, `heartbeat_interval = 5s`, `max_subcompactions = 1` for newly planned jobs, `checkpoint_lifetime = CHECKPOINT_LIFETIME = Duration::from_secs(2)` (`db.rs:89,219`), `garbage_collector_options = None`.
3. (**assumption**) Atomic conditional object creation (`PutMode::Create`), strongly consistent complete `GET`/`LIST`/`DELETE`, unique stable object identities, and definitive predecessor I/O finality before takeover.
4. (**assumption**) Fresh writer entropy; no TTL, merge operands, custom filters, segmented trees, shared/projected views, trivial moves, or incremental commits.
5. (**assumption**) Well-behaved system clock (non-negative elapsed tick for `create_time` -> `expire_time` delta checks; a backward jump `t2 < t1` causes `delta > CHECKPOINT_LIFETIME`, and a forward stall `t2 - t1 >= 2s` causes `delta <= 0`; both fail closed).

## 3. Exclusive Producer Provenance

- (**source reasoning**) Rockstream production code under `crates/rock-cli/src/native/` contains **zero** calls to `create_checkpoint`, `begin_checkpoint`, `write_checkpoint`, `DbReader`, or `Db::clone`/`.clone_db`. Only test modules invoke checkpoint creation (`ms153a0/histories.rs:386`, `ms153a1_real.rs:241`).
- (**source reasoning**) In SlateDB `0.19.0`, non-compactor checkpoint producers are:
  - `Db::begin_checkpoint` / `Db::create_checkpoint` (`src/checkpoint.rs:118-145`) and `memtable_flusher/manifest_writer.rs:781` (user checkpoint API — unused by Rockstream);
  - `DbReader` (`src/db_reader.rs:198,283,305,393` — unused by Rockstream);
  - `clone.rs` (`src/clone.rs:239,419` — unused by Rockstream; also tracked via `external_dbs`);
  - `admin.rs` (`src/admin.rs:571` — unused by Rockstream production code; excluded by exclusive ownership).
- (**source reasoning**) Therefore, under exclusive ownership, the **sole** internal producer of checkpoints is `compactor_state_protocols.rs:261-278` (`write_manifest`):
  ```rust
  let checkpoint_id = self.rand.rng().gen_uuid();
  self.manifest.write_checkpoint(
      checkpoint_id,
      &CheckpointOptions {
          lifetime: Some(self.checkpoint_lifetime), // CHECKPOINT_LIFETIME = 2s
          ..CheckpointOptions::default()
      },
  ).await?;
  self.state.merge_remote_manifest(self.manifest.prepare_dirty()?);
  let dirty = self.state.manifest().clone();
  self.manifest.update(dirty).await
  ```
- (**source reasoning**) `ManifestStore::make_new_checkpoint` (`src/manifest/store.rs:170-189`) and `StoredManifest::new_checkpoint` (`src/manifest/store.rs:350-365`) construct:
  - `id`: fresh UUID (`self.rand.rng().gen_uuid()`);
  - `manifest_id`: `inner.id().next()` (the manifest revision written by `write_checkpoint` itself);
  - `expire_time`: `Some(clock.now() + CHECKPOINT_LIFETIME)` (second `clock.now()` call is `create_time`, so under a non-regressing clock `0 < expire_time - create_time <= CHECKPOINT_LIFETIME`);
  - `name`: `None`.
- (**source reasoning**) When `write_manifest` completes, `self.manifest.update(dirty)` publishes a strictly higher manifest revision (`> checkpoint.manifest_id`). Thus every **settled** internal compaction checkpoint satisfies all of the following checked descriptor predicates (enforced in the observe-only barrier on both `m0` and `m1`):
  1. `manifest.external_dbs().is_empty()`;
  2. unique `cp.id` across `manifest.checkpoints()`;
  3. `cp.name.is_none()`;
  4. `cp.expire_time` is `Some(exp)` with `exp > cp.create_time` and `exp.signed_duration_since(cp.create_time) <= chrono::Duration::from_std(CHECKPOINT_LIFETIME)`;
  5. `cp.manifest_id > 0 && cp.manifest_id < manifest.id()`.
  Any descriptor failing any predicate is rejected as `Ineligible` (preserving the original exclusion for unsupported or uncertain states).

## 4. Latest-Only Recovery

- (**source reasoning**) In SlateDB `0.19.0`, non-GC production callers of `read_manifest(checkpoint.manifest_id)` are limited to `src/db/builder.rs:2043`, `src/db_reader.rs:202,476`, and `src/clone.rs:322` (explicit checkpoint-open / clone paths); GC tasks (`manifest_gc.rs`, `compacted_gc.rs`, `wal_gc.rs`, `detach_gc.rs`) only protect referenced artifacts or remove expired entries. Rockstream's writer open and `recovery_tail::verify_with_versions_and_head` read **only** the latest manifest revision `m_latest`.
- (**source reasoning**) Therefore, an entry in `manifest.checkpoints()` never causes recovery to load, merge, or resurrect SSTs or WAL records from `checkpoint.manifest_id`.

## 5. No Retired-Identity Return Across Transitions

For any identity `(key, storage_sequence)` retired from `E(t) = S(t) ∪ W(t)` of the latest manifest:

| Transition | Pinned Source Basis | Argument |
| --- | --- | --- |
| **Publication** | `compactor_state_protocols.rs:261-278`, `manifest/store.rs:192-218` (**source reasoning**) | `write_checkpoint` appends only a `Checkpoint` metadata entry to `core.checkpoints`; it does not modify `core.tree`, `core.replay_after_wal_id`, or `core.last_l0_seq`. The subsequent `manifest.update` publishes `O ⊆ I` replacement as proved in `a1/closure.md`. |
| **Conflict retry** | `compactor_state_protocols.rs:285-296`, `compactor_state.rs:1080-1102` (**source reasoning**) | `merge_remote_manifest` copies `remote_manifest.value.core.checkpoints.clone()` verbatim and merges only `tree` from the writer (`my_db_state.tree.merge_from_writer(&remote.tree)`). A sequenced write conflict between `write_checkpoint` and `manifest.update` can leave an orphaned earlier-attempt checkpoint (`cp1.manifest_id < cp2.manifest_id < m_latest.id()`) with no active job until expiry; it satisfies all §3 predicates and never re-adds absorbed L0s or superseded run SSTs to `tree`. |
| **Interruption** | `compactor_state_protocols.rs:265-278` (**source reasoning**) | A crash between `write_checkpoint` and `manifest.update` leaves a checkpoint entry pointing to `m_cp` with unchanged `tree`, `replay_after_wal_id`, and `last_l0_seq`. On reopen, `Db` opens only the latest manifest (`m_cp` if no later write occurred). Note: the barrier requires `cp.manifest_id < m0.id()` and no active jobs, so an unsettled checkpoint pointing to `m0.id()` is rejected. |
| **GC** | `garbage_collector.rs:427-463`, `manifest_gc.rs:106-125`, `compacted_gc.rs:76,248`, `wal_gc.rs:63,75-84` (**source reasoning**) | GC only *protects* referenced manifests/SSTs/WALs from deletion until `filter_expired_checkpoints` drops entries with `expire_time <= utc_now`. GC never adds an SST, WAL, or identity to `m_latest.core.tree` or the replay suffix. |
| **Reopen** | `a1/closure.md` + §4 above (**source reasoning**) | Reopening after close or crash loads only `m_latest`. Retained historical SSTs/WALs protected by checkpoints remain physically present (and charged in inventory/exposure), never returning to `S(t)` or `W(t)`. |

## 6. Unchanged Physical Protection and Accounting

- (**source reasoning**) Active checkpoints continue to protect referenced manifests, SSTs, and WALs inside SlateDB's GC tasks exactly as before.
- (**source reasoning**) Rockstream's `Budget`, `inventory`, `effective` exposure, physical pool limits (`1,536` / `2,560` objects, `160 MiB` / `256 MiB`), `CHECKPOINT_LIFETIME = 2s`, and MS-148 preventive trigger/settlement thresholds are completely unchanged.
- (**calculation**) Retaining extra objects for up to `2s` affects only physical inventory/exposure (already bounded and monitored by preventive maintenance) and never reduces `S(t)` or `W(t)` version charges.

## 7. Reused Archive Evidence

- **H1** ([`evidence/ms153a/a1/h1_checkpoint_audit.json`](../a1/h1_checkpoint_audit.json), **measured evidence**): Internal compactor checkpoint `c3c9c930-c9b9-47b0-9088-5dc215b743d9` created at `m=8` (`name: null`, `has_expire_time: true`, `manifest_id: 8`) is preserved verbatim across `m=9` (compaction `l0: 4 -> 0, runs: 0 -> 1`) and `m=10` (writer `AlreadyExists` retry adding `ms153a0-h1-writer` at `manifest_id: 10`), with no resurrection of compacted L0s.
- **C2a / C2b** ([`evidence/ms153a/a1/results.tsv`](../a1/results.tsv), `ms153a1_histories`, **measured evidence**): Detached checkpoint `AlreadyExists` conflict retry and isolated GC post-write rejection / same-UUID retry confirm checkpoint preservation and latest-only manifest boundary.
- **C4a / C4b** ([`evidence/ms153a/a1/forks_summary.json`](../a1/forks_summary.json), **measured evidence**): Interrupted compaction manifest updates and `OutputAlreadySelected` reconciliation preserve exact `E(t)` with no retired-identity return.
- **R5** ([`evidence/ms153a/a1/forks_summary.json`](../a1/forks_summary.json), **measured evidence**): Pre-GC recovery preserves protected obligations and exact cut.

## 8. Residual Uncertainty and Limits

- (**assumption**) This proof cannot rule out an external process holding the same bucket credentials creating a checkpoint that happens to match `name: None`, `0 < expire_time - create_time <= 2s`, and `0 < manifest_id < m0.id()`. That is excluded by assumption 1 (exclusive ownership and single credential holder), matching `a1/closure.md`.
- (**assumption**) Open upstream risks #900 (contradictory `LIST` pagination) and #901 (pre-claim WAL-end agreement) remain explicit assumptions, unchanged from `a1/closure.md`.
- **Non-claim:** This proof authorizes **observe-only** eligibility review for settled internal compaction checkpoints only. It does **not** authorize version-credit installation, replenishment, waiting, forced GC, or A.3 (`authorizes_a3: false`).
