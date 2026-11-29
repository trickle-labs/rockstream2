//! Local regression for the Azure-adapter/SlateDB retry interaction; no provider access.

#[path = "../src/azure_no_copy.rs"]
mod azure_no_copy;

use async_trait::async_trait;
use futures_util::stream::BoxStream;
use slatedb::{
    object_store::{
        self as os,
        azure::MicrosoftAzureBuilder,
        client::{
            ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
            HttpResponse, HttpService,
        },
        memory::InMemory,
        path::Path,
        ObjectStore, ObjectStoreExt,
    },
    Db, WriteBatch,
};
use std::{
    fmt,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

#[derive(Debug)]
struct FakePendingService {
    calls: Arc<AtomicUsize>,
    copy_status: Option<&'static str>,
}
#[async_trait]
impl HttpService for FakePendingService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        assert!(request.headers().contains_key("x-ms-copy-source"));
        self.calls.fetch_add(1, Ordering::Relaxed);
        let mut response = HttpResponse::new(Vec::<u8>::new().into());
        *response.status_mut() = 202.try_into().unwrap();
        if let Some(copy_status) = self.copy_status {
            response
                .headers_mut()
                .insert("x-ms-copy-status", copy_status.parse().unwrap());
        }
        Ok(response)
    }
}

// This hypothetical guard is test-only. Once sent, a pending copy may still run.
#[derive(Debug)]
struct HypotheticalPendingGuard(FakePendingService);
#[async_trait]
impl HttpService for HypotheticalPendingGuard {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let response = self.0.call(request).await?;
        if response
            .headers()
            .get("x-ms-copy-status")
            .is_some_and(|status| status == "pending")
        {
            return Err(HttpError::new(
                HttpErrorKind::Unknown,
                std::io::Error::other("copy outcome indeterminate"),
            ));
        }
        Ok(response)
    }
}

#[derive(Debug)]
struct FakeConnector {
    calls: Arc<AtomicUsize>,
    copy_status: Option<&'static str>,
}
impl HttpConnector for FakeConnector {
    fn connect(&self, _: &ClientOptions) -> os::Result<HttpClient> {
        Ok(HttpClient::new(HypotheticalPendingGuard(
            FakePendingService {
                calls: self.calls.clone(),
                copy_status: self.copy_status,
            },
        )))
    }
}

fn fake_azure(calls: Arc<AtomicUsize>, copy_status: Option<&'static str>) -> Arc<dyn ObjectStore> {
    Arc::new(
        MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name("test-container")
            .with_access_key("MDEyMzQ1Njc4OWFiY2RlZg==")
            .with_retry(os::RetryConfig {
                max_retries: 3,
                ..Default::default()
            })
            .with_http_connector(FakeConnector { calls, copy_status })
            .build()
            .unwrap(),
    )
}

#[derive(Debug)]
struct MixedStore {
    memory: Arc<dyn ObjectStore>,
    copy: Arc<dyn ObjectStore>,
    copy_calls: Arc<AtomicUsize>,
}
impl fmt::Display for MixedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "mixed-copy-test")
    }
}
#[async_trait]
impl ObjectStore for MixedStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: os::PutPayload,
        options: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.memory.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.memory.put_multipart_opts(path, options).await
    }
    async fn get_opts(&self, path: &Path, options: os::GetOptions) -> os::Result<os::GetResult> {
        self.memory.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        self.memory.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.memory.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> os::Result<os::ListResult> {
        self.memory.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: os::CopyOptions) -> os::Result<()> {
        self.copy_calls.fetch_add(1, Ordering::Relaxed);
        self.copy.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn generic_pending_error_is_retried_by_slate_admin() {
    tokio::time::timeout(Duration::from_secs(8), exercise())
        .await
        .expect("bounded local harness timed out")
        .unwrap();
}

async fn exercise() -> Result<(), Box<dyn std::error::Error>> {
    let direct_calls = Arc::new(AtomicUsize::new(0));
    let direct = fake_azure(direct_calls.clone(), Some("pending"));
    let error = direct
        .copy(&Path::from("source"), &Path::from("dest"))
        .await
        .unwrap_err();
    assert!(matches!(error, os::Error::Generic { .. }));
    assert!(error.to_string().contains("copy outcome indeterminate"));
    assert_eq!(
        direct_calls.load(Ordering::Relaxed),
        1,
        "object_store must not retry Unknown HTTP errors"
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(MixedStore {
        memory: Arc::new(InMemory::new()),
        copy: fake_azure(calls.clone(), Some("pending")),
        copy_calls: Arc::new(AtomicUsize::new(0)),
    });
    let checkpoint = prepare_checkpoint(store.clone()).await?;
    let admin = slatedb::admin::AdminBuilder::new("clone", store.clone()).build();
    let clone = admin
        .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
            "source", checkpoint,
        ))
        .build();
    let result = tokio::time::timeout(Duration::from_secs(3), clone).await;
    assert!(
        result.is_err(),
        "clone unexpectedly returned instead of retrying: {result:?}"
    );
    assert!(
        calls.load(Ordering::Relaxed) >= 2,
        "expected repeated copy dispatches, got {}",
        calls.load(Ordering::Relaxed)
    );

    // An actually unsupported operation can fail before dispatch; this control
    // must not be used to relabel a copy that the provider already accepted.
    let guarded_dispatches = Arc::new(AtomicUsize::new(0));
    let guarded_calls = Arc::new(AtomicUsize::new(0));
    let guarded_inner: Arc<dyn ObjectStore> = Arc::new(MixedStore {
        memory: Arc::new(InMemory::new()),
        copy: fake_azure(guarded_dispatches.clone(), Some("pending")),
        copy_calls: guarded_calls.clone(),
    });
    let guarded: Arc<dyn ObjectStore> =
        Arc::new(azure_no_copy::AzureNoCopyStore::new(guarded_inner));
    let guarded_checkpoint = prepare_checkpoint(guarded.clone()).await?;
    let guarded_admin = slatedb::admin::AdminBuilder::new("clone", guarded.clone()).build();
    let guarded_clone = guarded_admin
        .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
            "source",
            guarded_checkpoint,
        ))
        .build();
    let error = tokio::time::timeout(Duration::from_secs(3), guarded_clone)
        .await
        .expect("pre-dispatch rejection retried unexpectedly")
        .unwrap_err();
    assert!(error.to_string().contains("copy disabled before dispatch"));
    assert_eq!(guarded_calls.load(Ordering::Relaxed), 0);
    assert_eq!(guarded_dispatches.load(Ordering::Relaxed), 0);
    Ok(())
}

async fn prepare_checkpoint(
    store: Arc<dyn ObjectStore>,
) -> Result<uuid::Uuid, Box<dyn std::error::Error>> {
    let db = Db::open("source", store).await?;
    let mut batch = WriteBatch::new();
    batch.put("key", "value");
    db.write(batch).await?.await_durable().await?;
    let checkpoint = db
        .create_checkpoint(
            slatedb::config::CheckpointScope::Durable,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await?;
    db.close().await?;
    Ok(checkpoint.id)
}

#[tokio::test]
async fn no_copy_responses_are_reached_for_any_fake_status() {
    for status in [Some("pending"), Some("failed"), None, Some("success")] {
        let calls = Arc::new(AtomicUsize::new(0));
        let guarded = azure_no_copy::AzureNoCopyStore::new(fake_azure(calls.clone(), status));
        assert!(matches!(
            guarded
                .copy(&Path::from("source"), &Path::from("dest"))
                .await,
            Err(os::Error::NotSupported { .. })
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn azure_guard_disables_copy_and_rename_before_dispatch(
) -> Result<(), Box<dyn std::error::Error>> {
    let memory = Arc::new(InMemory::new());
    memory.put(&Path::from("source"), "value".into()).await?;
    let guarded = azure_no_copy::AzureNoCopyStore::new(memory.clone());
    assert!(matches!(
        guarded
            .copy(&Path::from("source"), &Path::from("copy"))
            .await,
        Err(os::Error::NotSupported { .. })
    ));
    assert!(matches!(
        guarded
            .copy_if_not_exists(&Path::from("source"), &Path::from("copy"))
            .await,
        Err(os::Error::NotSupported { .. })
    ));
    assert!(matches!(
        guarded
            .rename(&Path::from("source"), &Path::from("copy"))
            .await,
        Err(os::Error::NotSupported { .. })
    ));
    assert!(matches!(
        guarded
            .rename_if_not_exists(&Path::from("source"), &Path::from("copy"))
            .await,
        Err(os::Error::NotSupported { .. })
    ));
    assert_eq!(
        memory
            .get(&Path::from("source"))
            .await?
            .bytes()
            .await?
            .as_ref(),
        b"value"
    );
    assert!(matches!(
        memory.get(&Path::from("copy")).await,
        Err(os::Error::NotFound { .. })
    ));
    Ok(())
}
