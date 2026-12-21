//! One serialized writer under supervised exclusion. The bucket name is
//! the never-reused installation ID. No local cache or second commit record.
use super::{
    Outcome, State,
    recovery_budget::{Budget, Cost},
    recovery_dispatch, recovery_tail,
};
use futures_util::TryStreamExt;
use object_store::ObjectStore;
use serde_json::{Value, json};
use slatedb::{
    Db, GarbageCollectorBuilder, Settings, WriteBatch,
    admin::Admin,
    config::{FlushOptions, FlushType, GarbageCollectorDirectoryOptions, GarbageCollectorOptions},
};
use std::{sync::Arc, time::Duration};

#[derive(Default)]
struct Inventory {
    cost: Cost,
    manifest: u64,
    last_wal: u64,
    wal: usize,
    compactions: u64,
}

async fn inventory(store: &dyn ObjectStore, path: &str) -> Outcome<Inventory> {
    let mut list = store.list(None);
    let mut total = Inventory::default();
    let prefix = format!("{path}/");
    while let Some(item) = list.try_next().await? {
        let name = item
            .location
            .as_ref()
            .strip_prefix(&prefix)
            .ok_or("wrong store identity")?;
        if let Some(id) = name
            .rsplit('/')
            .next()
            .and_then(|s| s.strip_suffix(".compactions"))
        {
            total.compactions = total.compactions.max(id.parse()?);
        }
        if path.starts_with("ms110-v2/") {
            if item.size > 2 << 20 {
                return Err("oversize storage object".into());
            }
            let revision = |dir: &str, suffix: &str| -> Outcome<u64> {
                let id = name
                    .strip_prefix(dir)
                    .and_then(|n| n.strip_suffix(suffix))
                    .ok_or("wrong storage key")?
                    .parse::<u64>()?;
                if id == 0 || name != format!("{dir}{id:020}{suffix}") {
                    return Err("invalid storage id".into());
                }
                Ok(id)
            };
            match name.split_once('/') {
                Some(("wal", _)) => total.last_wal = total.last_wal.max(revision("wal/", ".sst")?),
                Some(("manifest", _)) => {
                    total.manifest = total.manifest.max(revision("manifest/", ".manifest")?)
                }
                Some(("compactions", _)) => {
                    revision("compactions/", ".compactions")?;
                }
                Some(("gc", "manifest.boundary" | "compactions.boundary")) => {}
                Some(("compacted", file))
                    if file.strip_suffix(".sst").is_some_and(|id| {
                        id.len() == 26
                            && id
                                .bytes()
                                .all(|v| v.is_ascii_uppercase() || v.is_ascii_digit())
                    }) => {}
                _ => return Err("unexpected storage object".into()),
            }
        }
        total.cost.objects += 1;
        total.wal += usize::from(name.starts_with("wal/"));
        total.cost.bytes = total
            .cost
            .bytes
            .checked_add(item.size)
            .ok_or("inventory overflow")?;
        if total.cost.objects > 768 || total.cost.bytes > 48 * 1024 * 1024 {
            return Err("recovery reserve".into());
        }
    }
    Ok(total)
}

fn settings(ms110: bool) -> Settings {
    let tick = Duration::from_millis(250);
    let mut settings = Settings {
        flush_interval: None,
        manifest_poll_interval: tick,
        manifest_update_timeout: Duration::from_secs(5),
        object_store_max_retries: Some(0),
        max_unflushed_bytes: 4 << 20,
        l0_sst_size_bytes: 1 << 20,
        garbage_collector_options: None,
        ..Default::default()
    };
    if let Some(c) = &mut settings.compactor_options {
        if ms110 {
            // A small owner-only run may never match the seed's size tier.
            c.scheduler_options
                .insert("sorted_run_consolidation_threshold".into(), "2".into());
        }
        c.poll_interval = tick;
        // Recover a killed compaction before the eight-L0 flush limit
        // strands idle replacements behind the default 30-second timeout.
        c.worker_heartbeat_timeout = Duration::from_secs(2);
        c.commit_compacted_interval = tick;
        c.manifest_update_timeout = settings.manifest_update_timeout;
        c.checkpoint_lifetime = Duration::from_secs(2);
        c.max_concurrent_compactions = 1;
        c.object_store_max_retries = Some(0);
        if let Some(w) = &mut c.worker {
            w.compactions_poll_interval = tick;
            w.heartbeat_interval = tick;
            w.max_concurrent_compactions = 1;
            w.max_fetch_tasks = 1;
            w.object_store_max_retries = Some(0);
        }
    }
    settings
}

pub(super) struct Maintenance {
    manifest: slatedb::VersionedManifest,
    revision: u64,
}

pub(super) struct Authority {
    pub db: Db,
    pub(super) epoch: u64,
    store: Arc<dyn ObjectStore>,
    path: String,
    budget: Option<Budget>,
    through: u64,
}

struct Prepared {
    path: String,
    store: Arc<dyn ObjectStore>,
    writer: Arc<dyn ObjectStore>,
    budget: Option<Budget>,
    expected: u64,
    through: u64,
    maintenance: Option<(slatedb::VersionedManifest, recovery_tail::Verified)>,
}

async fn prepare(
    port: u16,
    bucket: &str,
    fresh: bool,
    overlap: bool,
    drain: bool,
) -> Outcome<Prepared> {
    let version = match std::env::var("ROCKSTREAM_NATIVE_MS110") {
        Ok(value) if value == "1" => "ms110-v2",
        Err(std::env::VarError::NotPresent) if overlap => "ms106-v1",
        Err(std::env::VarError::NotPresent) => "ms105-v1",
        _ => return Err("invalid native format".into()),
    };
    if drain && version != "ms110-v2" {
        return Err("drain requires MS-110".into());
    }
    let path = format!("{version}/{bucket}");
    let budget = (version == "ms110-v2").then(|| Budget::new(&path));
    let store = match &budget {
        Some(b) => recovery_dispatch::store(port, bucket, Arc::new(b.clone()))?,
        None => super::super::silo_store(port, bucket, 1)?,
    };
    let total = inventory(store.as_ref(), &path).await?;
    if fresh != (total.cost.objects == 0) {
        return Err("wrong store identity".into());
    }
    // Db::open can initialize an absent manifest. Require the existing
    // manifest and a contiguous replay range before claiming its epoch.
    let mut last_wal = 0;
    let mut files = 0;
    let mut maintenance = None;
    let mut remaining = u64::from(u32::MAX) - 2;
    let expected = if fresh {
        0
    } else {
        let manifest = Admin::builder(path.clone(), store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing manifest")?;
        if !manifest.initialized() || !manifest.external_dbs().is_empty() {
            return Err("wrong store identity".into());
        }
        let epoch = manifest.writer_epoch();
        if budget.is_some() {
            let admin = Admin::builder(path.clone(), store.clone()).build();
            let jobs = admin
                .read_compactions(None)
                .await?
                .ok_or("missing compactions")?;
            if manifest.id() != total.manifest
                || jobs.id() != total.compactions
                || jobs.compactor_epoch() > manifest.compactor_epoch()
            {
                return Err("inconsistent metadata".into());
            }
            let verified = recovery_tail::verify(store.clone(), &path, &manifest).await?;
            files = verified.files;
            if (verified.files > 66) != drain {
                return Err(if drain {
                    "drain requires 67 or 68 verified WAL files"
                } else {
                    "verified WAL requires exclusive native drain"
                }
                .into());
            }
            last_wal = manifest
                .replay_after_wal_id()
                .checked_add(u64::try_from(verified.files)?)
                .ok_or("WAL overflow")?;
            let run = manifest
                .compacted()
                .iter()
                .map(|r| r.id)
                .chain(
                    jobs.recent_compactions()
                        .filter_map(|job| job.spec().destination()),
                )
                .max()
                .unwrap_or(0);
            // Every adopted revision, epoch, run or sequence consumes a PUT.
            // Leave the native WAL search window and run successor intact.
            remaining = u64::from((u32::MAX - run).saturating_sub(2))
                .min(u64::MAX - manifest.id().max(jobs.id()))
                .min(u64::MAX - epoch.max(manifest.compactor_epoch()))
                .min(u64::MAX - verified.seq)
                .min(u64::MAX - last_wal - 128);
            if drain {
                maintenance = Some((manifest, verified));
            }
        } else {
            let mut wal = store.list(Some(&format!("{path}/wal").into()));
            let mut ids = Vec::new();
            while let Some(item) = wal.try_next().await? {
                let id = item
                    .location
                    .filename()
                    .and_then(|s| s.strip_suffix(".sst"))
                    .ok_or("invalid WAL name")?
                    .parse::<u64>()?;
                if id > manifest.replay_after_wal_id() {
                    if ids.len() == 64 {
                        return Err("replay reserve".into());
                    }
                    ids.push(id);
                }
            }
            ids.sort_unstable();
            let mut last = manifest.replay_after_wal_id();
            for id in ids {
                if last.checked_add(1) != Some(id) {
                    return Err("missing WAL".into());
                }
                last = id;
            }
        }
        epoch
    };
    let budget = if let Some(control) = budget {
        let available = Budget::credits(total.cost, remaining);
        let required = if drain { 3 } else { 4 };
        let terminal = match std::env::var("ROCKSTREAM_NATIVE_TERMINAL") {
            Err(std::env::VarError::NotPresent) => false,
            Ok(v) if v == "confirmed" && available < required && !fresh => true,
            _ => return Err("invalid terminal recovery".into()),
        };
        match control
            .clone()
            .activate(total.cost, last_wal, drain, remaining, files, terminal)
        {
            Ok(writer) => Some(writer),
            Err(error)
                if total.cost.pressure()
                    && Budget::credits(Cost::default(), remaining) > available =>
            {
                // Excluded predecessors, validated authority and no writer. A
                // cleanup-only invocation can discharge failed-delete debt
                // without another epoch, fence or owner. Reopen only on a new
                // invocation after the supervisor drains outstanding I/O.
                control.cleanup(total.cost, remaining)?;
                collect_once(&path, store.clone()).await;
                control.check()?;
                let after = inventory(store.as_ref(), &path).await?;
                return Err(format!(
                    "{error} after offline collection: {} objects, {} bytes",
                    after.cost.objects, after.cost.bytes
                )
                .into());
            }
            Err(error) => {
                return Err(format!("{error}, {available} recovery attempts available").into());
            }
        }
    } else {
        None
    };
    let writer = match &budget {
        Some(b) => recovery_dispatch::store(port, bucket, Arc::new(b.clone()))?,
        None => store.clone(),
    };
    Ok(Prepared {
        path,
        store,
        writer,
        budget,
        expected,
        through: last_wal,
        maintenance,
    })
}

pub(super) async fn drain(
    port: u16,
    bucket: &str,
    engine: &mut super::Engine<'_>,
    mode: Option<u8>,
) -> Outcome<()> {
    let prepared = prepare(port, bucket, false, mode.is_some(), true).await?;
    let (manifest, verified) = prepared.maintenance.ok_or("missing replay evidence")?;
    super::recovery_drain::drain(
        prepared.writer,
        &prepared.path,
        settings(true),
        &manifest,
        &verified,
        engine,
        mode,
    )
    .await?;
    inventory(prepared.store.as_ref(), &prepared.path).await?;
    prepared.budget.ok_or("missing drain budget")?.check()
}

async fn collect_once(path: &str, store: Arc<dyn ObjectStore>) {
    // INV-04/09. No GC during replay, uncertain writes or takeover.
    // Fence deletion requires exclusion of even delayed predecessor I/O.
    let directory = Some(GarbageCollectorDirectoryOptions {
        interval: None,
        min_age: Duration::from_secs(1),
        dry_run: false,
    });
    GarbageCollectorBuilder::new(path, store)
        .with_options(GarbageCollectorOptions {
            wal_options: directory,
            wal_fence_options: directory,
            manifest_options: directory,
            compacted_options: directory,
            compactions_options: directory,
            detach_options: None,
            boundary_files_enabled: true,
            object_store_max_retries: Some(0),
            ..Default::default()
        })
        .build()
        .run_gc_once()
        .await;
}

impl Authority {
    pub(super) fn ms110(&self) -> bool {
        self.budget.is_some()
    }

    pub async fn open(port: u16, bucket: &str, fresh: bool, overlap: bool) -> Outcome<Self> {
        let Prepared {
            path,
            store,
            writer,
            budget,
            expected,
            through,
            ..
        } = prepare(port, bucket, fresh, overlap, false).await?;
        let epoch = expected.checked_add(1).ok_or("writer epoch exhausted")?;
        let db = Db::builder(path.clone(), writer)
            .with_settings(settings(budget.is_some()))
            .with_db_cache_disabled()
            .with_expected_epoch(expected)
            .build()
            .await?;
        let this = Self {
            db,
            epoch,
            store,
            path,
            budget,
            through,
        };
        this.check()?;
        if !fresh {
            let owner = this.db.get(b"owner").await?.ok_or("missing owner")?;
            let saved = std::str::from_utf8(&owner)?
                .strip_prefix(&format!("{}:", this.path))
                .ok_or("wrong store identity")?
                .parse::<u64>()?;
            // Failed opens may have fenced without writing an owner marker.
            if saved == 0 || saved > expected {
                return Err("invalid prior epoch".into());
            }
        }
        Ok(this)
    }

    pub async fn activate(&self) -> Outcome<()> {
        self.flush().await?;
        if self.budget.is_some() {
            let manifest = Admin::builder(self.path.clone(), self.store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing activation manifest")?;
            if manifest.writer_epoch() != self.epoch
                || manifest.replay_after_wal_id() < self.through + 1
                || manifest.last_l0_seq() != self.db.snapshot()?.seq()
                || self.db.get(b"owner").await?.as_deref()
                    != Some(format!("{}:{}", self.path, self.epoch).as_bytes())
            {
                return Err("unconfirmed activation".into());
            }
        }
        self.check()
    }

    pub async fn close(&self) -> Outcome<()> {
        // A denial is terminal. Do not mint a shutdown grant shared with
        // background work or attempt a close on a failed authority.
        self.check()?;
        self.db.close().await?;
        // SlateDB can log a shutdown error without returning it.
        if let Some(b) = &self.budget {
            b.check()?;
        }
        Ok(())
    }

    pub fn check(&self) -> Outcome<()> {
        if let Some(b) = &self.budget {
            b.check()?;
        }
        let status = self.db.status();
        if status.close_reason.is_some() || status.current_manifest.writer_epoch() != self.epoch {
            return Err("lost writer".into());
        }
        Ok(())
    }

    pub async fn commit(&self, mut batch: WriteBatch, activation: bool) -> Outcome<()> {
        self.check()?;
        if activation {
            batch.put(b"owner", format!("{}:{}", self.path, self.epoch));
        }
        if !batch.is_empty() {
            let handle = self.db.write(batch).await?;
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if !activation {
                super::hit("before")?;
            }
            self.db.flush().await?;
            handle.await_durable().await?;
            self.check()?;
        }
        Ok(())
    }

    pub async fn flush(&self) -> Outcome<()> {
        self.db
            .flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
        Ok(())
    }

    pub async fn collect(&self) -> Outcome<()> {
        self.check()?;
        collect_once(&self.path, self.store.clone()).await;
        self.check()
    }

    pub async fn monitor(&self, previous: &mut Option<Maintenance>) -> Outcome<()> {
        self.collect().await?;
        let before = self.budget.as_ref().map(Budget::before_list).transpose()?;
        let total = inventory(self.store.as_ref(), &self.path).await?;
        if let (Some(b), Some(start)) = (&self.budget, before) {
            b.refresh(start, total.cost, None)?;
        }
        if total.cost.pressure() {
            return Err("storage pressure".into());
        }
        // A failed job can return to Scheduled indefinitely, writing new
        // .compactions versions even without input and with successful GC.
        let manifest = self.db.manifest();
        if let Some(old) = previous
            && old.manifest.compacted() == manifest.compacted()
            && old.manifest.last_compacted_l0_sst_view_id()
                == manifest.last_compacted_l0_sst_view_id()
        {
            let attempts = total
                .compactions
                .checked_sub(old.revision)
                .ok_or("compaction regression")?;
            if attempts >= 32 {
                return Err("compaction stalled".into());
            }
        } else {
            *previous = Some(Maintenance {
                manifest,
                revision: total.compactions,
            });
        }
        Ok(())
    }

    pub async fn admit(&self) -> Outcome<()> {
        // run_gc_once logs individual delete failures. Only actual inventory
        // can release the charge for failed or still in-flight deletions.
        let mut before = self.budget.as_ref().map(Budget::before_list).transpose()?;
        let mut total = inventory(self.store.as_ref(), &self.path).await?;
        if total.cost.pressure() {
            self.collect().await?;
            before = self.budget.as_ref().map(Budget::before_list).transpose()?;
            total = inventory(self.store.as_ref(), &self.path).await?;
            if total.cost.pressure() {
                return Err("storage pressure".into());
            }
        }
        if let (Some(b), Some(start)) = (&self.budget, before) {
            let replay = self.db.manifest().replay_after_wal_id();
            let last = total.last_wal.max(replay);
            if last - replay >= 64 || last.checked_add(133).is_none() {
                return Err("replay reserve".into());
            }
            b.refresh(start, total.cost, Some(last + 1))?;
        }
        self.check()
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub async fn references(&self) -> Outcome<Value> {
        self.check()?;
        let admin = Admin::builder(self.path.clone(), self.store.clone()).build();
        let head = admin.read_manifest(None).await?.ok_or("missing manifest")?;
        if head.writer_epoch() != self.epoch || head.checkpoints().len() > 8 {
            return Err("unverified reference sample".into());
        }
        let mut protected = Vec::new();
        for checkpoint in head.checkpoints() {
            let prior = admin
                .read_manifest(Some(checkpoint.manifest_id))
                .await?
                .ok_or("missing protected manifest")?;
            protected.push(prior);
        }
        self.check()?;
        Ok(json!({"head":head,"protected":protected}))
    }

    pub async fn stats(&self, state: &State) -> Outcome<Value> {
        let total = inventory(self.store.as_ref(), &self.path).await?;
        let manifest = self.db.manifest();
        Ok(
            json!({"cut":state.cut,"sequence":state.sequence,"floor":state.cut,"receipts":1,
            "objects":total.cost.objects,"bytes":total.cost.bytes,"wal":total.wal,"epoch":self.epoch,
            "replay_after":manifest.replay_after_wal_id(),
            "last_compacted":manifest.last_compacted_l0_sst_view_id().map(|id|id.to_string())}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use slatedb::config::CloseOptions;

    #[tokio::test]
    async fn excluded_cleanup_releases_old_fences_but_preserves_replay() -> Outcome<()> {
        let path = "ms110-v2/cleanup";
        let store = Arc::new(InMemory::new());
        for i in 1..=3 {
            let db = Db::builder(path, store.clone())
                .with_settings(settings(true))
                .build()
                .await?;
            if i < 3 {
                db.put(b"owner", format!("{path}:{i}")).await?;
                db.flush().await?;
                db.flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await?;
            }
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
        }
        let admin = Admin::builder(path, store.clone()).build();
        let mark = admin
            .read_manifest(None)
            .await?
            .unwrap()
            .replay_after_wal_id();
        assert_eq!(mark, 4);
        assert_eq!(inventory(store.as_ref(), path).await?.wal, 5);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        collect_once(path, store.clone()).await;
        let mut ids: Vec<_> = store
            .list(Some(&format!("{path}/wal").into()))
            .map_ok(|o| o.location.to_string())
            .try_collect()
            .await?;
        ids.sort();
        assert_eq!(
            ids,
            [
                format!("{path}/wal/{mark:020}.sst"),
                format!("{path}/wal/{:020}.sst", mark + 1)
            ]
        );
        Ok(())
    }
}
