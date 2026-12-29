//! Isolate one logical caller per meter. Concurrent callers and the live
//! writer can share the backing store without charging each other's requests.
//! This counts store calls, not S3 pages, retries or HTTP framing.
use super::*;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as StoreResult,
    memory::InMemory, path::Path,
};
use slatedb_txn_obj::{
    ObjectCodec, TransactionalStorageProtocol, object_store::ObjectStoreSequencedStorageProtocol,
};
use std::sync::Mutex;

#[derive(Debug)]
struct Meter {
    inner: Arc<InMemory>,
    lists: Mutex<Vec<&'static str>>,
    gets: Mutex<Vec<(&'static str, bool, u16)>>,
}

impl Meter {
    fn new(inner: &Arc<InMemory>) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            lists: Mutex::default(),
            gets: Mutex::default(),
        })
    }

    fn take_lists(&self) -> Vec<&'static str> {
        std::mem::take(&mut *self.lists.lock().unwrap())
    }

    fn take_gets(&self) -> Vec<(&'static str, bool, u16)> {
        std::mem::take(&mut *self.gets.lock().unwrap())
    }
}

impl std::fmt::Display for Meter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MS106 test meter")
    }
}

#[async_trait]
impl ObjectStore for Meter {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> StoreResult<GetResult> {
        // Force the two refresh futures to interleave in the concurrent test.
        tokio::task::yield_now().await;
        let conditional = opts.if_none_match.is_some();
        let result = self.inner.get_opts(path, opts).await;
        // Only distinguish the fixed synthetic versions used below.
        let file = path.filename().unwrap_or_default();
        let class = match path.extension() {
            Some("boundary") => "boundary",
            Some("manifest" | "compactions") => match file.split('.').next() {
                Some("00000000000000000002") => "v2",
                Some("00000000000000000003") => "v3",
                _ => "version",
            },
            _ => "other",
        };
        let status = match &result {
            Ok(_) => 200,
            Err(object_store::Error::NotModified { .. }) => 304,
            Err(object_store::Error::NotFound { .. }) => 404,
            Err(_) => 0,
        };
        let mut calls = self.gets.lock().unwrap();
        assert!(calls.len() < 512);
        calls.push((class, conditional, status));
        result
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let class = match prefix.and_then(Path::filename) {
            None => "root",
            Some("manifest") => "manifest",
            Some("compactions") => "compactions",
            Some("wal") => "wal",
            Some("compacted") => "sst",
            _ => "other",
        };
        let mut calls = self.lists.lock().unwrap();
        assert!(calls.len() < 64);
        calls.push(class);
        self.inner.list(prefix)
    }

    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> StoreResult<ListResult> {
        panic!("unmetered delimiter listing")
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> StoreResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

struct Codec;

impl ObjectCodec<Bytes> for Codec {
    fn encode(&self, value: &Bytes) -> Bytes {
        value.clone()
    }

    fn decode(&self, bytes: &Bytes) -> Result<Bytes, Box<dyn std::error::Error + Send + Sync>> {
        Ok(bytes.clone())
    }
}

#[tokio::test]
async fn refreshes_probe_the_successor_and_revalidate_the_boundary() -> Outcome<()> {
    for name in ["manifest", "compactions"] {
        let store = Arc::new(InMemory::new());
        let root = Path::from("fixture");
        let boundary = root.clone().join("gc").join(format!("{name}.boundary"));
        store.put(&boundary, vec![b'0'].into()).await?;
        let open = |meter: Arc<Meter>| {
            ObjectStoreSequencedStorageProtocol::new(&root, meter, name, name, Box::new(Codec))
        };
        let writer = open(Meter::new(&store));
        let first = writer.write(None, &Bytes::from_static(b"one")).await?;
        let a = Meter::new(&store);
        let b = Meter::new(&store);
        let left = open(a.clone());
        let right = open(b.clone());
        assert_eq!(left.try_read_latest().await?.unwrap().0, first);
        assert_eq!(right.try_read_latest().await?.unwrap().0, first);
        for meter in [&a, &b] {
            assert_eq!(meter.take_lists(), [name]);
            assert_eq!(meter.take_gets().len(), 2);
        }
        let (l, r) = tokio::join!(left.try_read_latest(), right.try_read_latest());
        assert_eq!(l?.unwrap().0, first);
        assert_eq!(r?.unwrap().0, first);
        let miss = ("v2", false, 404);
        let unchanged = ("boundary", true, 304);
        for meter in [&a, &b] {
            assert_eq!(meter.take_gets(), [miss, unchanged]);
        }
        let value = Bytes::from_static(b"two");
        let second = writer.write(Some(first), &value).await?;
        assert_eq!(left.try_read_latest().await?.unwrap().0, second);
        let hit = ("v2", false, 200);
        let miss = ("v3", false, 404);
        assert_eq!(a.take_gets(), [hit, miss, unchanged]);
        store.put(&boundary, vec![b'1'].into()).await?;
        assert_eq!(left.try_read_latest().await?.unwrap().0, second);
        let changed = ("boundary", true, 200);
        assert_eq!(a.take_gets(), [miss, changed]);
        assert_eq!(right.try_read_latest().await?.unwrap().0, second);
        assert_eq!(b.take_gets(), [hit, miss, changed]);
        assert!(a.take_lists().is_empty() && b.take_lists().is_empty());
        println!("{name}: two independent warm refreshes revalidated the boundary");
    }
    Ok(())
}

#[tokio::test]
async fn attribute_ms106_inventory_sweep_and_pressure_lists() -> Outcome<()> {
    let store = Arc::new(InMemory::new());
    let path = "ms106-v1/test";
    // Keep background writer calls off the meter, including during GC.
    let builder = writer_builder(path.to_owned(), store.clone(), None)?;
    let db = builder.build().await?;
    let meter = Meter::new(&store);
    let authority = Authority {
        epoch: db.manifest().writer_epoch(),
        db,
        store: meter.clone(),
        path: path.into(),
        format: super::super::NativeFormat::Legacy,
        budget: None,
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_versions: None,
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_compacted: Vec::new(),
        version_ledger: None,
        through: 0,
        continuation: recovery_tail::Continuation::Normal,
        control_serialized_bytes: Default::default(),
        control_put_bytes: Default::default(),
        control_commits: Default::default(),
    };
    let mut monitor = Maintenance::default();
    authority.admit().await?;
    assert_eq!(meter.take_lists(), ["root"]);
    let state = State::new_overlap("a:1".into(), 5);
    authority.stats(&state).await?;
    assert_eq!(meter.take_lists(), ["root"]);
    authority.monitor(&mut monitor).await?;
    let full = meter.take_lists();
    println!("MS106 full monitor: {full:?}");
    // Pinned single-page control. Measure a changed plan before updating
    // this expectation, rather than projecting eight onto the live trace.
    assert_eq!(full.len(), 8);
    assert_eq!(full.last(), Some(&"root"));
    assert!(full.contains(&"sst"));
    for class in ["manifest", "wal", "compactions"] {
        assert_eq!(full.iter().filter(|&&name| name == class).count(), 2);
    }
    for _ in 0..2 {
        authority.monitor(&mut monitor).await?;
        assert_eq!(meter.take_lists(), ["root"]);
    }
    authority.monitor(&mut monitor).await?;
    assert_eq!(meter.take_lists(), full);
    authority.collect().await?;
    assert_eq!(meter.take_lists(), full[..full.len() - 1]);

    // Unknown objects count toward pressure and will not be reclaimed by GC.
    for i in 0..257 {
        let key = Path::from(format!("{path}/padding/{i}"));
        store.put(&key, vec![0].into()).await?;
    }
    let error = authority.monitor(&mut monitor).await.unwrap_err();
    assert_eq!(error.to_string(), "storage pressure");
    let pressure = meter.take_lists();
    println!("MS106 forced monitor: {pressure:?}");
    assert_eq!(pressure[0], "root");
    assert_eq!(pressure[1..], full);
    authority.db.close().await?;
    Ok(())
}
