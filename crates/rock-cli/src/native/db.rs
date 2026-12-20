//! One serialized writer under supervised exclusion. The bucket name is
//! the never-reused installation ID. No local cache or second commit record.
use super::{Outcome, State};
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
    objects: usize,
    bytes: u64,
    wal: usize,
    compactions: u64,
}

impl Inventory {
    fn pressure(&self) -> bool {
        self.objects >= 256 || self.bytes >= 16 * 1024 * 1024
    }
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
        total.objects += 1;
        total.wal += usize::from(name.starts_with("wal/"));
        total.bytes = total
            .bytes
            .checked_add(item.size)
            .ok_or("inventory overflow")?;
        if total.objects > 768 || total.bytes > 48 * 1024 * 1024 {
            return Err("recovery reserve".into());
        }
    }
    Ok(total)
}

fn settings() -> Settings {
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
    epoch: u64,
    store: Arc<dyn ObjectStore>,
    path: String,
}

impl Authority {
    pub async fn open(port: u16, bucket: &str, fresh: bool, overlap: bool) -> Outcome<Self> {
        let store = super::super::silo_store(port, bucket, 1)?;
        let path = format!("{}/{bucket}", if overlap { "ms106-v1" } else { "ms105-v1" });
        let total = inventory(store.as_ref(), &path).await?;
        if fresh != (total.objects == 0) {
            return Err("wrong store identity".into());
        }
        // Db::open can initialize an absent manifest. Require the existing
        // manifest and a contiguous replay range before claiming its epoch.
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
            manifest.writer_epoch()
        };
        let epoch = expected.checked_add(1).ok_or("writer epoch exhausted")?;
        let db = Db::builder(path.clone(), store.clone())
            .with_settings(settings())
            .with_db_cache_disabled()
            .with_expected_epoch(expected)
            .build()
            .await?;
        let this = Self {
            db,
            epoch,
            store,
            path,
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

    pub fn check(&self) -> Outcome<()> {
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
        // INV-04/09. No GC during replay, uncertain writes or takeover.
        // Fence deletion requires exclusion of even delayed predecessor I/O.
        let directory = Some(GarbageCollectorDirectoryOptions {
            interval: None,
            min_age: Duration::from_secs(1),
            dry_run: false,
        });
        GarbageCollectorBuilder::new(self.path.clone(), self.store.clone())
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
        self.check()
    }

    pub async fn monitor(&self, previous: &mut Option<Maintenance>) -> Outcome<()> {
        self.collect().await?;
        let total = inventory(self.store.as_ref(), &self.path).await?;
        if total.pressure() {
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
        if inventory(self.store.as_ref(), &self.path).await?.pressure() {
            self.collect().await?;
            if inventory(self.store.as_ref(), &self.path).await?.pressure() {
                return Err("storage pressure".into());
            }
        }
        self.check()
    }

    pub async fn stats(&self, state: &State) -> Outcome<Value> {
        let total = inventory(self.store.as_ref(), &self.path).await?;
        let manifest = self.db.manifest();
        Ok(
            json!({"cut":state.cut,"sequence":state.sequence,"floor":state.cut,"receipts":1,
            "objects":total.objects,"bytes":total.bytes,"wal":total.wal,"epoch":self.epoch,
            "replay_after":manifest.replay_after_wal_id(),
            "last_compacted":manifest.last_compacted_l0_sst_view_id().map(|id|id.to_string())}),
        )
    }
}
