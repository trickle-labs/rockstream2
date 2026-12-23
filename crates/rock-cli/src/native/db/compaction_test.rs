use super::*;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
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

struct CountPuts {
    inner: Arc<InMemory>,
    non_wal_puts: AtomicUsize,
    delay: std::sync::atomic::AtomicBool,
}

impl CountPuts {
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
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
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

#[tokio::test]
async fn inherited_mixed_job_releases_l0_and_keeps_latest_deletion() -> Outcome<()> {
    let store = Arc::new(CountPuts {
        inner: Arc::new(InMemory::new()),
        non_wal_puts: AtomicUsize::new(0),
        delay: false.into(),
    });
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
