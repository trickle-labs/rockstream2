//! Independent inventory at the in-memory store, below all production grants.
use super::*;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as StoreResult,
    path::Path,
};
use std::sync::Mutex;

#[derive(Default, Debug)]
struct Inventory {
    files: BTreeMap<Path, u64>,
    bytes: u64,
    pending: usize,
    peak: [u64; 2],
    puts: [u64; 2],
    failed: [u64; 2],
    deletes: [u64; 2],
    sst_deletes: u64,
    gets: u64,
    lists: u64,
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[async_trait]
pub(super) trait StoreRecorder: std::fmt::Debug + Send + Sync {
    async fn before_put_gate(
        &self,
        branch_id: u64,
        attempt_id: u64,
        path: &Path,
        payload: &PutPayload,
        opts: &PutOptions,
    );
    async fn after_put_gate(
        &self,
        _branch_id: u64,
        _attempt_id: u64,
        _path: &Path,
        _payload: &PutPayload,
        _opts: &PutOptions,
        _ok: bool,
    ) {
    }
    fn record_put_sync(
        &self,
        branch_id: u64,
        attempt_id: Option<u64>,
        inner: &InMemory,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult>;
    fn record_delete_sync(&self, branch_id: u64, inner: &InMemory, path: Path)
    -> StoreResult<Path>;
}

#[derive(Default, Debug)]
pub(super) struct Store {
    pub inner: Arc<InMemory>,
    inventory: Arc<Mutex<Inventory>>,
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    recorder: Option<(u64, Arc<dyn StoreRecorder>)>,
}

impl Store {
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub fn with_recorder(
        inner: Arc<InMemory>,
        branch_id: u64,
        recorder: Arc<dyn StoreRecorder>,
    ) -> Self {
        Self {
            inner,
            inventory: Arc::new(Mutex::new(Inventory::default())),
            recorder: Some((branch_id, recorder)),
        }
    }

    pub fn size(&self) -> (usize, u64) {
        let i = self.inventory.lock().unwrap();
        (i.files.len() + i.pending, i.bytes)
    }

    pub fn failed(&self) -> [u64; 2] {
        self.inventory.lock().unwrap().failed
    }

    pub fn stats(&self) -> Value {
        let i = self.inventory.lock().unwrap();
        json!({"failed":i.failed,"peak":i.peak,"puts":i.puts,"deletes":i.deletes,"sst_deletes":i.sst_deletes,"gets":i.gets,"lists":i.lists})
    }

    // Exclusive quiescence after checkpoint expiry. The current manifest protects
    // the replay boundary WAL itself. SlateDB uses SST ULID age, not store mtime.
    pub async fn eligible(&self, refs: &Value) -> Outcome<Vec<String>> {
        let head = &refs["head"];
        assert_eq!(refs["protected"], json!([]));
        let views = head["l0"].as_array().unwrap().iter().chain(
            head["compacted"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|run| run["sst_views"].as_array().unwrap()),
        );
        let selected: BTreeSet<_> = views.map(|v| v["sst"]["id"].as_str().unwrap()).collect();
        let before = subscription::now()?.checked_sub(1000).ok_or("clock")?;
        let cutoff = before
            .min(refs["gc"]["newest_l0_ms"].as_u64().unwrap())
            .min(refs["gc"]["compaction_low_watermark_ms"].as_u64().unwrap());
        let mut old = Vec::new();
        let mut list = self.inner.list(None);
        while let Some(m) = list.try_next().await? {
            let name = m.location.as_ref().strip_prefix("ms147-v1/test/").unwrap();
            let (dir, file) = name.split_once('/').unwrap();
            let id = file.split_once('.').unwrap().0;
            let aged = u64::try_from(m.last_modified.timestamp_millis())? < before;
            let eligible = match dir {
                "compacted" => {
                    !selected.contains(id) && id.parse::<ulid::Ulid>()?.timestamp_ms() < cutoff
                }
                "manifest" => aged && id.parse::<u64>()? < head["id"].as_u64().unwrap(),
                "compactions" => {
                    aged && id.parse::<u64>()?
                        < refs["gc"]["compactions_revision"].as_u64().unwrap()
                }
                "wal" => aged && id.parse::<u64>()? < head["replay_after_wal_id"].as_u64().unwrap(),
                "gc" => false,
                _ => return Err("unknown object class".into()),
            };
            if eligible {
                old.push(name.to_owned());
            }
        }
        Ok(old)
    }

    pub async fn inventory(&self) -> Outcome<BTreeMap<String, u64>> {
        let actual = self
            .inner
            .list(None)
            .map_ok(|m| (m.location, m.size))
            .try_collect::<BTreeMap<_, _>>()
            .await?;
        let i = self.inventory.lock().unwrap();
        assert_eq!(i.pending, 0);
        assert_eq!(i.files, actual);
        assert_eq!(i.bytes, actual.values().sum::<u64>());
        Ok(actual
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect())
    }
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MS-148 in-memory inventory")
    }
}

#[async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let bytes = u64::try_from(payload.content_length()).unwrap();
        {
            let mut i = self.inventory.lock().unwrap();
            let objects = i.files.len() + i.pending + 1;
            let projected = i.bytes.checked_add(bytes).unwrap();
            assert!(
                objects < 2560 && projected < 256 << 20,
                "censored: fixture budget exhausted"
            );
            i.pending += 1;
            i.bytes = projected;
            i.peak = [
                i.peak[0].max(u64::try_from(objects).unwrap()),
                i.peak[1].max(projected),
            ];
            i.puts[0] += 1;
            i.puts[1] += bytes;
        }
        #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
        if let Some((branch_id, recorder)) = &self.recorder {
            let attempt_id = opts
                .extensions
                .get::<crate::native::recovery_dispatch::AttemptId>()
                .map(|a| a.0);
            recorder
                .before_put_gate(*branch_id, attempt_id.unwrap_or(0), path, &payload, &opts)
                .await;
            let result = recorder.record_put_sync(
                *branch_id,
                attempt_id,
                self.inner.as_ref(),
                path,
                payload.clone(),
                opts.clone(),
            );
            recorder
                .after_put_gate(
                    *branch_id,
                    attempt_id.unwrap_or(0),
                    path,
                    &payload,
                    &opts,
                    result.is_ok(),
                )
                .await;
            let mut i = self.inventory.lock().unwrap();
            i.pending -= 1;
            let released = if result.is_ok() {
                i.files.insert(path.clone(), bytes).unwrap_or(0)
            } else {
                i.failed[0] += 1;
                i.failed[1] += bytes;
                bytes
            };
            i.bytes -= released;
            return result;
        }
        let result = self.inner.put_opts(path, payload, opts).await;
        let mut i = self.inventory.lock().unwrap();
        i.pending -= 1;
        let released = if result.is_ok() {
            i.files.insert(path.clone(), bytes).unwrap_or(0)
        } else {
            // Failed creates leave no file in InMemory. Their production dispatch
            // is still charged until the end of this writer's custody.
            i.failed[0] += 1;
            i.failed[1] += bytes;
            bytes
        };
        i.bytes -= released;
        result
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        panic!("unexpected multipart")
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> StoreResult<GetResult> {
        self.inventory.lock().unwrap().gets += 1;
        self.inner.get_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        let inventory = self.inventory.clone();
        #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
        if let Some((branch_id, recorder)) = &self.recorder {
            use futures_util::StreamExt;
            let inner = self.inner.clone();
            let recorder = recorder.clone();
            let branch_id = *branch_id;
            return Box::pin(paths.map(move |item| {
                let path = item?;
                let res = recorder.record_delete_sync(branch_id, inner.as_ref(), path)?;
                let mut i = inventory.lock().unwrap();
                if let Some(size) = i.files.remove(&res) {
                    i.bytes -= size;
                    i.deletes[0] += 1;
                    i.deletes[1] += size;
                    i.sst_deletes += u64::from(res.as_ref().contains("/compacted/"));
                }
                Ok(res)
            }));
        }
        Box::pin(self.inner.delete_stream(paths).inspect_ok(move |path| {
            let mut i = inventory.lock().unwrap();
            if let Some(size) = i.files.remove(path) {
                i.bytes -= size;
                i.deletes[0] += 1;
                i.deletes[1] += size;
                i.sst_deletes += u64::from(path.as_ref().contains("/compacted/"));
            }
        }))
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inventory.lock().unwrap().lists += 1;
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inventory.lock().unwrap().lists += 1;
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> StoreResult<()> {
        panic!("unexpected copy")
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> StoreResult<()> {
        panic!("unexpected rename")
    }
}

#[tokio::test]
async fn failed_create_is_not_settlement_credit() -> Outcome<()> {
    use object_store::PutMode;
    let store = Store::default();
    let path = Path::from("test");
    store.put(&path, vec![1].into()).await?;
    let opts = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    assert!(matches!(
        store.put_opts(&path, vec![2].into(), opts).await,
        Err(object_store::Error::AlreadyExists { .. })
    ));
    assert_eq!(store.size(), (1, 1));
    assert_eq!(store.failed(), [1, 1]);
    let sample = |size, puts| {
        let telemetry = json!({"budget":{"confirmed":[1,1],"dispatched":[puts,puts]}});
        Exposure::new(size, &telemetry, &telemetry).unwrap()
    };
    assert!(sample((64, 8 << 20), 1).settled());
    assert!(!sample((64, 1), 2).settled());
    assert!(!sample((1, 8 << 20), 2).settled());
    assert!(!sample((383, (80 << 20) - 1), 1).pressure());
    assert!(sample((383, 1), 2).pressure());
    assert!(sample((1, (80 << 20) - 1), 2).pressure());
    assert!(!sample((60, (28 << 20) - 1), 1).prebuild(false));
    assert!(sample((60, 1), 2).prebuild(false));
    assert!(sample((1, (28 << 20) - 1), 2).prebuild(false));
    Ok(())
}
