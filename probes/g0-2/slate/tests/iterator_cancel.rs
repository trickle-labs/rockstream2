use async_trait::async_trait;
use futures_util::stream::BoxStream;
use slatedb::{
    config::{DbReaderOptions, FlushOptions, FlushType, ScanOptions, Settings},
    object_store::{self as os, memory::InMemory, path::Path, ObjectStore},
    BlockCachePolicy, Db, DbReader, DbReaderMode,
};
use std::{
    fmt, future,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[derive(Debug)]
struct HeldRangeStore {
    inner: Arc<dyn ObjectStore>,
    hold_ranges: AtomicBool,
    gets: AtomicUsize,
    started: Arc<AtomicUsize>,
    in_flight: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    started_ranges: Arc<Mutex<Vec<String>>>,
    dropped_ranges: Arc<Mutex<Vec<String>>>,
}

impl HeldRangeStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            hold_ranges: AtomicBool::new(false),
            gets: AtomicUsize::new(0),
            started: Arc::new(AtomicUsize::new(0)),
            in_flight: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicUsize::new(0)),
            started_ranges: Arc::new(Mutex::new(Vec::new())),
            dropped_ranges: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl fmt::Display for HeldRangeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "held-range({})", self.inner)
    }
}

struct RangeReadGuard {
    in_flight: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
    dropped_ranges: Arc<Mutex<Vec<String>>>,
    request: String,
}

impl Drop for RangeReadGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.dropped.fetch_add(1, Ordering::SeqCst);
        self.dropped_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(self.request.clone());
    }
}

#[async_trait]
impl ObjectStore for HeldRangeStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: os::PutPayload,
        options: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: os::GetOptions,
    ) -> os::Result<os::GetResult> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if options.range.is_some() && self.hold_ranges.load(Ordering::SeqCst) {
            let request = format!("{location} {:?}", options.range);
            self.started_ranges.lock().unwrap().push(request.clone());
            self.started.fetch_add(1, Ordering::SeqCst);
            self.in_flight.fetch_add(1, Ordering::SeqCst);
            let _guard = RangeReadGuard {
                in_flight: self.in_flight.clone(),
                dropped: self.dropped.clone(),
                dropped_ranges: self.dropped_ranges.clone(),
                request,
            };
            future::pending().await
        } else {
            self.inner.get_opts(location, options).await
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> os::Result<os::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: os::CopyOptions) -> os::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn dropping_slate_scan_cancels_held_range_fetches() {
    let base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let held = Arc::new(HeldRangeStore::new(base));
    let store: Arc<dyn ObjectStore> = held.clone();
    let path = "iterator-cancel-test";
    let writer = Db::builder(path, store.clone())
        .with_settings(Settings {
            flush_interval: None,
            ..Settings::default()
        })
        .with_db_cache_disabled()
        .with_block_cache_policy(BlockCachePolicy::default().with_flush_targets(&[]))
        .build()
        .await
        .unwrap();
    for key in 0..128_u32 {
        writer
            .put(format!("key-{key:04}"), vec![b'x'; 256])
            .await
            .unwrap();
    }
    writer
        .flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    writer.close().await.unwrap();

    let reader = DbReader::builder(path, store.clone())
        .with_reader_mode(DbReaderMode::FollowLatest)
        .with_options(DbReaderOptions {
            // Keep the background manifest/WAL poller out of this scan cancellation check.
            manifest_poll_interval: Duration::from_secs(60 * 60),
            skip_wal_replay: true,
            ..DbReaderOptions::default()
        })
        .with_db_cache_disabled()
        .build()
        .await
        .unwrap();
    let mut rows = reader
        .scan_with_options(
            b"key-0000".as_slice()..b"key-9999".as_slice(),
            &ScanOptions::default(),
        )
        .await
        .unwrap();
    assert!(rows.next().await.unwrap().is_some());
    let gets_before = held.gets.load(Ordering::SeqCst);
    held.hold_ranges.store(true, Ordering::SeqCst);
    let scan = tokio::spawn(async move {
        while rows.next().await?.is_some() {}
        Ok::<(), slatedb::Error>(())
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        while held.started.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("scan did not dispatch a ranged store read");
    assert!(held.gets.load(Ordering::SeqCst) > gets_before);
    assert!(held.in_flight.load(Ordering::SeqCst) > 0);
    let started_ranges = held
        .started_ranges
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert!(!started_ranges.is_empty());
    assert!(
        started_ranges
            .iter()
            .all(|request| request.starts_with("iterator-cancel-test/compacted/")),
        "scan dispatched a non-compacted range: {started_ranges:?}"
    );

    scan.abort();
    assert!(scan.await.unwrap_err().is_cancelled());
    let scan_quiesced = tokio::time::timeout(Duration::from_secs(5), async {
        while held.in_flight.load(Ordering::SeqCst) != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    let in_flight_after_scan_drop = held.in_flight.load(Ordering::SeqCst);
    assert!(
        scan_quiesced && in_flight_after_scan_drop == 0,
        "scan drop left a range read in flight: started={} in_flight={} dropped={}",
        held.started.load(Ordering::SeqCst),
        in_flight_after_scan_drop,
        held.dropped.load(Ordering::SeqCst),
    );
    assert_eq!(
        held.dropped.load(Ordering::SeqCst),
        held.started.load(Ordering::SeqCst),
        "all scan-owned range futures must be dropped before reader close"
    );
    let close_finished = matches!(
        tokio::time::timeout(Duration::from_secs(5), reader.close()).await,
        Ok(Ok(()))
    );
    let close_quiesced = tokio::time::timeout(Duration::from_secs(5), async {
        while held.in_flight.load(Ordering::SeqCst) != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert!(
        scan_quiesced,
        "scan abort left local range fetches in flight: {:?}",
        held.started_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    );
    assert_eq!(
        held.dropped.load(Ordering::SeqCst),
        held.started.load(Ordering::SeqCst),
        "started_ranges={:?} dropped_ranges={:?} in_flight_after_scan_drop={} scan_quiesced={} close_finished={} close_quiesced={}",
        held.started_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        held.dropped_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        in_flight_after_scan_drop,
        scan_quiesced,
        close_finished,
        close_quiesced,
    );
}
