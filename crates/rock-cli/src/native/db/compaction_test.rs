use super::*;
use async_trait::async_trait;
use futures_util::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as StoreResult,
    path::Path,
};
use slatedb::{
    admin::Admin,
    compactor::{CompactionStatus, SourceId},
    object_store::{ObjectStore, memory::InMemory},
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const PATH: &str = "ms120-v1/online";

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::native) enum Seven {
    Capture,
    Fence,
    Claim,
    Clean,
    Delay,
    Reject(usize),
}

#[derive(Default)]
pub(in crate::native) struct CountPuts {
    inner: Arc<InMemory>,
    non_wal_puts: AtomicUsize,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    seven: Option<Seven>,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) hits: AtomicUsize,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) captured: std::sync::Mutex<Option<InMemory>>,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) held: tokio::sync::Notify,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) release: tokio::sync::Notify,
    delay: std::sync::atomic::AtomicBool,
    inventory_lists: AtomicUsize,
    fail_list: AtomicUsize,
    fail_after_prefix_list: AtomicUsize,
    directory_lists: AtomicUsize,
    deletes: Arc<AtomicUsize>,
    refuse_deletes: std::sync::atomic::AtomicBool,
}

impl CountPuts {
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn seven(inner: Arc<InMemory>, mode: Seven) -> Arc<Self> {
        Arc::new(Self {
            seven: Some(mode),
            ..Self::track(inner)
        })
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    async fn seven_put(
        &self,
        mode: Seven,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let jobs = path.as_ref().ends_with(".compactions");
        let fence = path.as_ref().contains("/wal/") && payload.content_length() == 0;
        let output = path.as_ref().contains("/compacted/") && payload.content_length() > 64 << 10;
        let reject = |cause: &'static str| object_store::Error::Generic {
            store: "counted-in-memory",
            source: slatedb_common::retry::NonRetryable(cause.into()).into(),
        };
        match mode {
            Seven::Fence if fence => {
                self.hits.fetch_add(1, Ordering::SeqCst);
                eprintln!("FAULT rejected fence {path}");
                return Err(reject("fence unavailable"));
            }
            Seven::Claim if jobs && self.hits.fetch_add(1, Ordering::SeqCst) >= 2 => {
                eprintln!("DELAYED no-effect {path}");
                self.held.notify_one();
                tokio::time::timeout(Duration::from_secs(12), self.release.notified())
                    .await
                    .expect("claim release deadline");
                return Err(reject("job claim unavailable"));
            }
            Seven::Reject(n) if output && self.hits.fetch_add(1, Ordering::SeqCst) < n => {
                eprintln!("FAULT rejected output {path}");
                return Err(object_store::Error::NotSupported {
                    source: "injected output rejection".into(),
                });
            }
            Seven::Delay if output && self.hits.fetch_add(1, Ordering::SeqCst) == 0 => {
                eprintln!("FAULT delayed output {path}");
                tokio::time::sleep(Duration::from_millis(5200)).await;
                eprintln!("RELEASE output {path}");
            }
            _ => (),
        }
        let result = self
            .inner
            .put_opts(path, payload, opts)
            .await
            .inspect_err(|e| {
                eprintln!("STORE failed {path} {e}");
            })?;
        // Keep the Scheduled cut or the last jobs history before startup GC.
        if jobs
            && match mode {
                Seven::Capture => {
                    self.delay.load(Ordering::SeqCst)
                        && self.hits.fetch_add(1, Ordering::SeqCst) == 1
                }
                Seven::Clean | Seven::Delay | Seven::Reject(_) => true,
                _ => false,
            }
        {
            *self.captured.lock().unwrap() = Some(self.inner.fork());
        }
        Ok(result)
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn track(inner: Arc<InMemory>) -> Self {
        Self {
            inner,
            ..Default::default()
        }
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn arm(&self) {
        self.delay.store(true, Ordering::SeqCst);
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn delayed(&self) -> bool {
        !self.delay.load(Ordering::SeqCst)
    }

    fn charge(&self, path: &Path) {
        if !path.as_ref().split('/').any(|part| part == "wal") {
            self.non_wal_puts.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl fmt::Debug for CountPuts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CountPuts")
    }
}
impl fmt::Display for CountPuts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("counted-in-memory")
    }
}

#[async_trait]
impl ObjectStore for CountPuts {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.charge(path);
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if let Some(mode) = self.seven {
            return self.seven_put(mode, path, payload, opts).await;
        }
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.charge(path);
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> StoreResult<GetResult> {
        if path.as_ref().contains("/compacted/") && self.delay.swap(false, Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5200)).await;
        }
        self.inner.get_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let deletes = self.deletes.clone();
        let denied = self.refuse_deletes.load(Ordering::Relaxed);
        self.inner
            .delete_stream(Box::pin(paths.and_then(move |path| {
                deletes.fetch_add(1, Ordering::Relaxed);
                std::future::ready(if denied {
                    Err(object_store::Error::Generic {
                        store: "in-memory",
                        source: "delete denied".into(),
                    })
                } else {
                    Ok(path)
                })
            })))
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        if prefix.is_none() {
            let list = self.inventory_lists.fetch_add(1, Ordering::Relaxed) + 1;
            if list == self.fail_list.load(Ordering::Relaxed) {
                let error = futures_util::stream::once(async {
                    Err(object_store::Error::Generic {
                        store: "in-memory",
                        source: "inventory unavailable".into(),
                    })
                });
                if list == self.fail_after_prefix_list.load(Ordering::Relaxed) {
                    return Box::pin(self.inner.list(prefix).take(1).chain(error));
                }
                return Box::pin(error);
            }
        } else {
            self.directory_lists.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }
    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> StoreResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

async fn flush(db: &Db) -> Outcome<()> {
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    Ok(())
}

async fn legacy_writer(store: Arc<CountPuts>) -> Outcome<Authority> {
    let path = "ms106-v1/pressure";
    let mut settings = writer_settings(false, path);
    settings.compactor_options = None;
    let db = Db::builder(path, store.clone())
        .with_settings(settings)
        .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(0))
        .build()
        .await?;
    Ok(Authority {
        db,
        epoch: 1,
        store,
        path: path.into(),
        format: super::super::NativeFormat::Legacy,
        sales128: false,
        budget: None,
        c4b: None,
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_versions: None,
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_compacted: Vec::new(),
        #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
        witness: None,
        version_ledger: None,
        through: 0,
        continuation: Default::default(),
        control_serialized_bytes: Default::default(),
        control_put_bytes: Default::default(),
        control_commits: Default::default(),
    })
}

async fn fill_objects(writer: &Authority, target: usize) -> Outcome<()> {
    let count = inventory(writer.store.as_ref(), &writer.path)
        .await?
        .cost
        .objects;
    for i in count..target {
        let path = Path::from(format!("{}/padding/{i}", writer.path));
        writer.store.put(&path, PutPayload::default()).await?;
    }
    Ok(())
}

async fn age_backlog(writer: &Authority, store: &CountPuts) -> Outcome<()> {
    for value in [b"old", b"new"] {
        writer.db.put(b"k", value).await?;
        flush(&writer.db).await?;
    }
    // Make the fixed backlog eligible under the real one-second minimum age.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    store.refuse_deletes.store(true, Ordering::Relaxed);
    writer.startup_collect().await
}

#[tokio::test]
async fn legacy_idle_monitor_limits_repeated_deletes_and_drains_on_relief() -> Outcome<()> {
    let store = Arc::new(CountPuts::default());
    let writer = legacy_writer(store.clone()).await?;
    age_backlog(&writer, &store).await?;
    let stock = inventory(store.as_ref(), &writer.path).await?;
    let mut monitor = Maintenance::default();
    let mut attempts = [0; 6];
    for count in &mut attempts {
        let lists = store.inventory_lists.load(Ordering::Relaxed);
        let directories = store.directory_lists.load(Ordering::Relaxed);
        let deletes = store.deletes.load(Ordering::Relaxed);
        writer.monitor(&mut monitor).await?;
        assert_eq!(store.inventory_lists.load(Ordering::Relaxed), lists + 1);
        *count = store.deletes.load(Ordering::Relaxed) - deletes;
        assert_eq!(
            store.directory_lists.load(Ordering::Relaxed) > directories,
            *count > 0
        );
    }
    let n = attempts[0];
    assert!(n > 0);
    assert_eq!(attempts, [n, 0, 0, n, 0, 0]);
    assert_eq!(
        inventory(store.as_ref(), &writer.path).await?.cost,
        stock.cost
    );
    store.refuse_deletes.store(false, Ordering::Relaxed);
    writer.monitor(&mut monitor).await?;
    assert!(inventory(store.as_ref(), &writer.path).await?.cost.objects < stock.cost.objects);
    assert_eq!(writer.db.get(b"k").await?.unwrap().as_ref(), b"new");
    writer.close().await
}

#[tokio::test]
async fn legacy_idle_monitor_observes_stalls_even_on_deferred_polls() -> Outcome<()> {
    let store = Arc::new(CountPuts::default());
    let writer = legacy_writer(store.clone()).await?;
    let mut monitor = Maintenance::default();
    writer.monitor(&mut monitor).await?;
    let head = writer.db.manifest();
    let mut anchor = Maintenance::default();
    anchor.observe(head.clone(), 7)?;
    assert!(anchor.observe(head.clone(), 6).is_err());
    assert!(anchor.observe(head, 40).is_err());
    fill_objects(&writer, 254).await?;
    let lists = store.inventory_lists.load(Ordering::Relaxed);
    let directories = store.directory_lists.load(Ordering::Relaxed);
    // Model just the revisions seen by inventory, outside the collector's directories.
    for revision in [31, 32] {
        let key = Path::from(format!("{}/sample/{revision}.compactions", writer.path));
        store.inner.put(&key, PutPayload::default()).await?;
        let result = writer.monitor(&mut monitor).await;
        if revision == 31 {
            result?;
        } else {
            assert_eq!(result.unwrap_err().to_string(), "compaction stalled");
        }
    }
    // Revision 32 also reaches pressure. A sweep must not mask the first stall sample.
    assert_eq!(store.directory_lists.load(Ordering::Relaxed), directories);
    assert_eq!(store.inventory_lists.load(Ordering::Relaxed), lists + 2);
    writer.close().await
}

#[tokio::test]
async fn legacy_idle_monitor_rechecks_pressure_before_claiming_relief() -> Outcome<()> {
    for bytes in [false, true] {
        let store = Arc::new(CountPuts::default());
        let writer = legacy_writer(store.clone()).await?;
        age_backlog(&writer, &store).await?;
        let mut monitor = Maintenance::default();
        writer.monitor(&mut monitor).await?;
        let stock = inventory(store.as_ref(), &writer.path).await?.cost;
        if bytes {
            let size = (16 << 20) - 1 - usize::try_from(stock.bytes)?;
            let path = Path::from(format!("{}/padding", writer.path));
            store.inner.put(&path, vec![0; size].into()).await?;
        } else {
            fill_objects(&writer, 255).await?;
        }
        let initial = store.deletes.load(Ordering::Relaxed);
        let lists = store.inventory_lists.load(Ordering::Relaxed);
        writer.monitor(&mut monitor).await?;
        assert_eq!(store.deletes.load(Ordering::Relaxed), initial);
        assert_eq!(store.inventory_lists.load(Ordering::Relaxed), lists + 1);
        let key = Path::from(format!("{}/one", writer.path));
        store.inner.put(&key, vec![1].into()).await?;
        store.refuse_deletes.store(bytes, Ordering::Relaxed);
        let result = writer.monitor(&mut monitor).await;
        assert_eq!(store.inventory_lists.load(Ordering::Relaxed), lists + 3);
        assert!(store.deletes.load(Ordering::Relaxed) > initial);
        if bytes {
            assert_eq!(result.unwrap_err().to_string(), "storage pressure");
        } else {
            result?;
            assert!(inventory(store.as_ref(), &writer.path).await?.cost.objects < 256);
        }
        assert_eq!(writer.db.get(b"k").await?.unwrap().as_ref(), b"new");
        writer.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn legacy_idle_monitor_requires_inventory_before_and_after_pressure_gc() -> Outcome<()> {
    for (failed, after_prefix) in [(1, false), (2, false), (2, true)] {
        let store = Arc::new(CountPuts::default());
        let writer = legacy_writer(store.clone()).await?;
        let mut monitor = Maintenance::default();
        writer.monitor(&mut monitor).await?;
        let directories = store.directory_lists.load(Ordering::Relaxed);
        fill_objects(&writer, 256).await?;
        let lists = store.inventory_lists.load(Ordering::Relaxed);
        let failing_list = lists + failed;
        store.fail_list.store(failing_list, Ordering::Relaxed);
        if after_prefix {
            store
                .fail_after_prefix_list
                .store(failing_list, Ordering::Relaxed);
        }
        let error = writer.monitor(&mut monitor).await.unwrap_err();
        assert!(
            error.to_string().contains("inventory unavailable"),
            "{error}"
        );
        assert_eq!(
            store.inventory_lists.load(Ordering::Relaxed),
            lists + failed
        );
        assert_eq!(
            store.directory_lists.load(Ordering::Relaxed) > directories,
            failed == 2
        );
        writer.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn inherited_mixed_job_releases_l0_and_keeps_latest_deletion() -> Outcome<()> {
    let store = Arc::new(CountPuts::default());
    let admin = Admin::builder(PATH, store.clone()).build();
    let build = || writer_builder(PATH.into(), store.clone(), Some(&Budget::new(PATH)));
    let db = build()?.build().await?;
    for _ in 0..4 {
        db.put(b"deleted", b"old").await?;
        flush(&db).await?;
    }
    tokio::time::timeout(Duration::from_secs(6), async {
        while db.manifest().compacted().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    db.close().await?;

    // Leave one scheduled job unclaimed across a writer change.
    let mut settings = writer_settings(true, PATH);
    let mut options = settings.compactor_options.take().unwrap();
    options.worker = None;
    let compactor = slatedb::CompactorBuilder::new(PATH, store.clone())
        .with_options(options)
        .with_scheduler_supplier(Arc::new(OnlineSupplier));
    let db = Db::builder(PATH, store.clone())
        .with_settings(settings)
        .with_compactor_builder(compactor)
        .build()
        .await?;
    for _ in 0..3 {
        db.put(b"retained", b"new").await?;
        flush(&db).await?;
    }
    db.delete(b"deleted").await?;
    flush(&db).await?;
    let id = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            if let Some(jobs) = admin.read_compactions(None).await?
                && let Some(job) = jobs
                    .recent_compactions()
                    .find(|j| j.status() == CompactionStatus::Scheduled)
            {
                assert!(online_job(job.spec()));
                assert_eq!(job.spec().sources().len(), 5);
                assert!(job.spec().has_sr_sources());
                break Ok::<_, slatedb::Error>(job.id());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    db.close().await?;
    assert!(!online_job(&CompactionSpec::new(
        vec![SourceId::SortedRun(1), SourceId::SortedRun(0)],
        0
    )));
    let head = admin.read_manifest(None).await?.unwrap();
    assert_eq!((head.l0().len(), head.compacted().len()), (4, 1));

    // A scheduled merge can still win both manifest updates against GC.
    // A full L0 is not eligible even before the worker claims the job.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            wait_for_online_gc(PATH, store.clone())
        )
        .await
        .is_err()
    );
    store.non_wal_puts.store(0, Ordering::SeqCst);
    store.delay.store(true, Ordering::SeqCst);
    let db = build()?.build().await?;
    db.put(b"owner", b"cold").await?;
    tokio::time::timeout(Duration::from_secs(12), flush(&db)).await??;
    assert!(!store.delay.load(Ordering::SeqCst));
    tokio::time::timeout(
        Duration::from_secs(3),
        wait_for_online_gc(PATH, store.clone()),
    )
    .await??;
    let stable = admin.read_manifest(None).await?.unwrap();
    assert!(stable.l0().len() < ONLINE_L0);
    assert!(
        !admin
            .read_compactions(None)
            .await?
            .unwrap()
            .recent_compactions()
            .any(|job| job.active())
    );
    assert_eq!(db.get(b"deleted").await?, None);
    db.close().await?;
    let puts = store.non_wal_puts.load(Ordering::SeqCst);
    assert!(puts <= 25, "cold non-WAL PUTs {puts}");
    eprintln!("inherited mixed job through close: {puts} non-WAL PUTs");
    let jobs = admin.read_compactions(None).await?.unwrap();
    let job = jobs.recent_compactions().find(|j| j.id() == id).unwrap();
    assert_eq!(job.status(), CompactionStatus::Completed);
    assert_eq!(job.output_ssts().len(), 1);
    let db = build()?.build().await?;
    assert_eq!(db.manifest().compacted().len(), 1);
    assert_eq!(db.get(b"deleted").await?, None);
    assert_eq!(db.get(b"retained").await?.unwrap().as_ref(), b"new");
    db.close().await?;
    Ok(())
}
