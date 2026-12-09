use super::*;
use futures_util::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::time::{Duration, Instant};

const IDLE_WINDOW: Duration = Duration::from_secs(6);

/// Counts calls at the ObjectStore boundary passed to SlateDB. GET bytes are
/// the reported object length (`meta.size`), not range-level bytes transferred.
/// The wrapped LocalConditionalStore's local GET used to emulate conditional
/// PUT is below this boundary and is therefore not counted as a SlateDB call.
#[derive(Debug)]
struct MeteredStore {
    inner: Arc<dyn ObjectStore>,
    counters: Arc<StoreMetrics>,
    slate_paths: SlatePathMeters,
    delete_paths: Arc<AtomicUsize>,
    delete_stream_calls: AtomicUsize,
    copy_calls: AtomicUsize,
}

#[derive(Debug, Default)]
struct SlatePathMeters {
    wal: RequestMeter,
    manifest: RequestMeter,
    compacted: RequestMeter,
    compactions: RequestMeter,
    other: RequestMeter,
}

impl SlatePathMeters {
    fn meter(&self, path: &str) -> Option<&RequestMeter> {
        if !path.starts_with("g2/db/") {
            return None;
        }
        Some(if path.contains("/wal/") {
            &self.wal
        } else if path.contains("/manifest/") {
            &self.manifest
        } else if path.contains("/compacted/") {
            &self.compacted
        } else if path.contains("compactions") {
            &self.compactions
        } else {
            &self.other
        })
    }

    fn snapshot(&self) -> SlatePathSnapshot {
        SlatePathSnapshot {
            wal: self.wal.snapshot(),
            manifest: self.manifest.snapshot(),
            compacted: self.compacted.snapshot(),
            compactions: self.compactions.snapshot(),
            other: self.other.snapshot(),
        }
    }

    fn reset(&self) {
        self.wal.reset();
        self.manifest.reset();
        self.compacted.reset();
        self.compactions.reset();
        self.other.reset();
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct SlatePathSnapshot {
    wal: MeterSnapshot,
    manifest: MeterSnapshot,
    compacted: MeterSnapshot,
    compactions: MeterSnapshot,
    other: MeterSnapshot,
}

impl SlatePathSnapshot {
    fn delta(self, before: Self) -> Self {
        Self {
            wal: self.wal.delta(before.wal),
            manifest: self.manifest.delta(before.manifest),
            compacted: self.compacted.delta(before.compacted),
            compactions: self.compactions.delta(before.compactions),
            other: self.other.delta(before.other),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct ActivitySnapshot {
    namespaces: StoreSnapshot,
    slate_paths: SlatePathSnapshot,
    delete_stream_calls: usize,
    delete_paths: usize,
    copy_calls: usize,
}

impl MeteredStore {
    fn new(inner: Arc<dyn ObjectStore>, counters: Arc<StoreMetrics>) -> Self {
        Self {
            inner,
            counters,
            slate_paths: SlatePathMeters::default(),
            delete_paths: Arc::new(AtomicUsize::new(0)),
            delete_stream_calls: AtomicUsize::new(0),
            copy_calls: AtomicUsize::new(0),
        }
    }

    fn note_get(&self, path: &str) {
        if let Some(meter) = self.counters.meter(path) {
            meter.note_get();
        }
        if let Some(meter) = self.slate_paths.meter(path) {
            meter.note_get();
        }
    }

    fn note_get_bytes(&self, path: &str, bytes: usize) {
        if let Some(meter) = self.counters.meter(path) {
            meter.note_get_bytes(bytes);
        }
        if let Some(meter) = self.slate_paths.meter(path) {
            meter.note_get_bytes(bytes);
        }
    }

    fn note_put(&self, path: &str, bytes: usize) {
        if let Some(meter) = self.counters.meter(path) {
            meter.note_put(bytes);
        }
        if let Some(meter) = self.slate_paths.meter(path) {
            meter.note_put(bytes);
        }
    }

    fn note_list(&self, path: &str) {
        if let Some(meter) = self.counters.meter(path) {
            meter.note_list();
        }
        if let Some(meter) = self.slate_paths.meter(path) {
            meter.note_list();
        }
    }

    fn snapshot(&self) -> ActivitySnapshot {
        ActivitySnapshot {
            namespaces: self.counters.snapshot(),
            slate_paths: self.slate_paths.snapshot(),
            delete_stream_calls: self.delete_stream_calls.load(Ordering::Relaxed),
            delete_paths: self.delete_paths.load(Ordering::Relaxed),
            copy_calls: self.copy_calls.load(Ordering::Relaxed),
        }
    }

    fn reset(&self) {
        self.counters.reset();
        self.slate_paths.reset();
        self.delete_stream_calls.store(0, Ordering::Relaxed);
        self.delete_paths.store(0, Ordering::Relaxed);
        self.copy_calls.store(0, Ordering::Relaxed);
    }
}

impl ActivitySnapshot {
    fn delta(self, before: Self) -> Self {
        Self {
            namespaces: self.namespaces.delta(before.namespaces),
            slate_paths: self.slate_paths.delta(before.slate_paths),
            delete_stream_calls: self.delete_stream_calls - before.delete_stream_calls,
            delete_paths: self.delete_paths - before.delete_paths,
            copy_calls: self.copy_calls - before.copy_calls,
        }
    }
}

impl fmt::Display for MeteredStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("p28-metered-local-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for MeteredStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.note_put(location.as_ref(), payload.content_length());
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if let Some(meter) = self.counters.meter(location.as_ref()) {
            meter.note_multipart_put();
        }
        if let Some(meter) = self.slate_paths.meter(location.as_ref()) {
            meter.note_multipart_put();
        }
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.note_get(location.as_ref());
        let result = self.inner.get_opts(location, options).await?;
        let object_bytes =
            usize::try_from(result.meta.size).expect("test object size must fit the local usize");
        self.note_get_bytes(location.as_ref(), object_bytes);
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.delete_stream_calls.fetch_add(1, Ordering::Relaxed);
        let delete_paths = self.delete_paths.clone();
        self.inner
            .delete_stream(Box::pin(locations.inspect(move |result| {
                if result.is_ok() {
                    delete_paths.fetch_add(1, Ordering::Relaxed);
                }
            })))
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Some(prefix) = prefix {
            self.note_list(prefix.as_ref());
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<ListResult> {
        if let Some(prefix) = prefix {
            self.note_list(prefix.as_ref());
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.copy_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.copy_opts(from, to, options).await
    }
}

fn report(stage: &str, activity: &MeteredStore, before: ActivitySnapshot, elapsed: Duration) {
    eprintln!(
        "P2.8 idle-request baseline: stage={stage} elapsed_ms={} activity={:?}",
        elapsed.as_millis(),
        activity.snapshot().delta(before)
    );
}

#[tokio::test]
async fn local_slatedb_idle_request_baseline_keeps_exact_w1g_cuts() {
    let (plan, schemas) = plans();
    let history = fixture(fence(1), &schemas);
    assert_eq!(history.len(), 4, "the frozen W1-G trace has four epochs");
    let (durable_limits, limits) = runtime_limits();
    assert_eq!(durable_limits.max_input_segments, 4);
    assert_eq!(durable_limits.max_attempts, 4);
    assert_eq!(limits.max_snapshot_bytes, 64 * 1024);

    let root = new_dir("p28-idle-cost");
    let counters = Arc::new(StoreMetrics::default());
    let local = local_store_with_boundaries(&root, None).store;
    let activity = Arc::new(MeteredStore::new(local, counters));
    let store: Arc<dyn ObjectStore> = activity.clone();

    // Counter control: a failing SlateDB-prefix GET must be counted as an
    // attempted request, then excluded from the frozen sample.
    let missing = object_store::path::Path::from("g2/db/counter-control-missing");
    let control_before = activity.snapshot();
    assert!(store.get(&missing).await.is_err());
    let control = activity.snapshot().delta(control_before);
    assert_eq!(control.namespaces.slate.gets, 1);
    assert_eq!(control.slate_paths.other.gets, 1);
    activity.reset();

    let open_started = Instant::now();
    let mut runtime = open_runtime(store.clone(), 1, &plan, schemas.clone()).await;
    report(
        "open_empty",
        &activity,
        ActivitySnapshot::default(),
        open_started.elapsed(),
    );
    activity.reset();

    let generation_started = Instant::now();
    let generation_before = activity.snapshot();
    runtime
        .register_generation(CLIENT, GENERATION)
        .await
        .unwrap();
    report(
        "register_generation",
        &activity,
        generation_before,
        generation_started.elapsed(),
    );

    assert!(observed(&runtime.pin_cut(Epoch(0)).unwrap().read().await.unwrap()).is_empty());
    activity.reset();
    let seed_before = activity.snapshot();
    let seed_started = Instant::now();
    let AcceptResult::Accepted(seed_token) =
        runtime.accept(history[0].input.clone()).await.unwrap()
    else {
        panic!("frozen W1-G seed was rejected")
    };
    let seed_accepted = activity.snapshot();
    eprintln!(
        "P2.8 idle-request baseline: stage=seed_accept accepted_activity={:?}",
        seed_accepted.delta(seed_before)
    );
    assert_eq!(runtime.status().published_upper, Epoch(0));
    runtime.wait_for_publication(seed_token).await.unwrap();
    report(
        "seed_accept_and_publish",
        &activity,
        seed_before,
        seed_started.elapsed(),
    );
    let seed_expected = expected(&history[0].customers, &history[0].orders);
    assert_eq!(
        observed(&runtime.pin_cut(Epoch(1)).unwrap().read().await.unwrap()),
        seed_expected,
        "independent raw W1-G result at exclusive upper 1"
    );
    let held_pin = runtime.pin_cut(Epoch(1)).unwrap();
    let flush_before = activity.snapshot();
    let flush_started = Instant::now();
    runtime.db.as_ref().unwrap().flush().await.unwrap();
    report(
        "explicit_quiescent_flush",
        &activity,
        flush_before,
        flush_started.elapsed(),
    );

    // One six-second idle window is frozen to span the one-second manifest
    // poll and one five-second compactor poll defaults. No settings are changed.
    activity.reset();
    let idle_before = activity.snapshot();
    let idle_started = Instant::now();
    tokio::time::sleep(IDLE_WINDOW).await;
    report("idle_6s", &activity, idle_before, idle_started.elapsed());

    let pinned_before = activity.snapshot();
    let pinned_started = Instant::now();
    assert_eq!(observed(&held_pin.read().await.unwrap()), seed_expected);
    report(
        "retained_pin_read_cut_1",
        &activity,
        pinned_before,
        pinned_started.elapsed(),
    );

    let mut accepted_elapsed_us = Vec::new();
    for (index, cut) in history.iter().enumerate().skip(1) {
        activity.reset();
        let burst_before = activity.snapshot();
        let accepted_started = Instant::now();
        let AcceptResult::Accepted(token) = runtime.accept(cut.input.clone()).await.unwrap() else {
            panic!("frozen W1-G epoch {index} was rejected")
        };
        let after_accept = activity.snapshot();
        let status = runtime.status();
        assert_eq!(status.accepted_upper, Epoch((index + 1) as u64));
        assert!(status.published_upper <= status.accepted_upper);
        let outstanding_after_accept = status.accepted_upper.0 - status.published_upper.0;
        runtime.wait_for_publication(token).await.unwrap();
        let elapsed = accepted_started.elapsed();
        accepted_elapsed_us.push(elapsed.as_micros());
        let after_publication = activity.snapshot();
        eprintln!(
            "P2.8 idle-request baseline: stage=active_epoch_{index} accepted_activity={:?} publication_activity={:?} elapsed_ms={} outstanding_after_accept={} published_upper={}",
            after_accept.delta(burst_before),
            after_publication.delta(after_accept),
            elapsed.as_millis(),
            outstanding_after_accept,
            runtime.status().published_upper.0
        );
        assert_eq!(runtime.status().published_upper, Epoch((index + 1) as u64));
        assert_eq!(
            observed(
                &runtime
                    .pin_cut(Epoch((index + 1) as u64))
                    .unwrap()
                    .read()
                    .await
                    .unwrap()
            ),
            expected(&cut.customers, &cut.orders),
            "independent raw W1-G result at every published upper"
        );
        report("active_epoch_total", &activity, burst_before, elapsed);
    }
    let retained_read_before = activity.snapshot();
    let retained_read_started = Instant::now();
    assert_eq!(observed(&held_pin.read().await.unwrap()), seed_expected);
    report(
        "retained_pin_read_after_burst",
        &activity,
        retained_read_before,
        retained_read_started.elapsed(),
    );
    drop(held_pin);

    let expected_cuts: Vec<_> = std::iter::once((Epoch(0), BTreeMap::new()))
        .chain(history.iter().enumerate().map(|(index, cut)| {
            (
                Epoch((index + 1) as u64),
                expected(&cut.customers, &cut.orders),
            )
        }))
        .collect();
    assert_eq!(expected_cuts.len(), 5);
    drop(runtime);

    activity.reset();
    let reopen_before = activity.snapshot();
    let reopen_started = Instant::now();
    let recovered = open_runtime(store, 2, &plan, schemas.clone()).await;
    report(
        "owner_generation_2_reopen",
        &activity,
        reopen_before,
        reopen_started.elapsed(),
    );
    assert_eq!(recovered.status().accepted_upper, Epoch(4));
    assert_eq!(recovered.status().published_upper, Epoch(4));
    activity.reset();
    let recovery_reads_before = activity.snapshot();
    let recovery_reads_started = Instant::now();
    for (upper, expected_result) in expected_cuts {
        assert_eq!(
            observed(&recovered.pin_cut(upper).unwrap().read().await.unwrap()),
            expected_result,
            "independent W1-G exact cut after cold SlateDB reopen at {upper:?}"
        );
    }
    report(
        "recovered_exact_cuts_0_through_4",
        &activity,
        recovery_reads_before,
        recovery_reads_started.elapsed(),
    );
    eprintln!(
        "P2.8 idle-request baseline summary: idle_window_seconds={} active_epoch_elapsed_us={accepted_elapsed_us:?} final_status={:?} process_memory=not_attributed cloud_provider=not_tested; compaction is visible per stage in slate_paths.compacted",
        IDLE_WINDOW.as_secs(),
        recovered.status()
    );
    drop(recovered);
    std::fs::remove_dir_all(root).unwrap();
}
