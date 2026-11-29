//! Local adapter regression, not Azure conformance or a cleanup guarantee.

use async_trait::async_trait;
use slatedb::object_store::{
    azure::MicrosoftAzureBuilder,
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpService,
    },
    path::Path,
    ObjectStore, ObjectStoreExt, RetryConfig,
};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

#[derive(Debug, Clone)]
struct FakeAzure {
    status: u16,
    copy_status: Option<&'static str>,
    calls: Arc<AtomicUsize>,
    saw_copy: Arc<AtomicBool>,
}

#[async_trait]
impl HttpService for FakeAzure {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.saw_copy.store(
            request.headers().contains_key("x-ms-copy-source"),
            Ordering::Relaxed,
        );
        let mut response = HttpResponse::new(Vec::<u8>::new().into());
        *response.status_mut() = self.status.try_into().unwrap();
        response
            .headers_mut()
            .insert("etag", "\"fake-etag\"".parse().unwrap());
        if let Some(copy_status) = self.copy_status {
            response
                .headers_mut()
                .insert("x-ms-copy-status", copy_status.parse().unwrap());
        }
        Ok(response)
    }
}

#[derive(Debug)]
struct FakeConnector {
    service: FakeAzure,
    reject_copy: bool,
}

impl HttpConnector for FakeConnector {
    fn connect(&self, _: &ClientOptions) -> slatedb::object_store::Result<HttpClient> {
        if self.reject_copy {
            Ok(HttpClient::new(RejectCopy(self.service.clone())))
        } else {
            Ok(HttpClient::new(self.service.clone()))
        }
    }
}

// Test-only fail-closed guard. It is not installed in the executable probe.
#[derive(Debug)]
struct RejectCopy(FakeAzure);

#[async_trait]
impl HttpService for RejectCopy {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if request.headers().contains_key("x-ms-copy-source") {
            return Err(HttpError::new(
                HttpErrorKind::Unknown,
                std::io::Error::other("server-side copy disabled"),
            ));
        }
        self.0.call(request).await
    }
}

fn fake_store(
    status: u16,
    copy_status: Option<&'static str>,
    reject_copy: bool,
) -> (impl ObjectStore, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let saw_copy = Arc::new(AtomicBool::new(false));
    let service = FakeAzure {
        status,
        copy_status,
        calls: calls.clone(),
        saw_copy: saw_copy.clone(),
    };
    let retry = RetryConfig {
        max_retries: 0,
        ..Default::default()
    };
    let store = MicrosoftAzureBuilder::new()
        .with_account("testaccount")
        .with_container_name("test-container")
        .with_access_key("MDEyMzQ1Njc4OWFiY2RlZg==")
        .with_retry(retry)
        .with_http_connector(FakeConnector {
            service,
            reject_copy,
        })
        .build()
        .unwrap();
    (store, calls, saw_copy)
}

#[tokio::test]
async fn accepted_copy_is_success_even_if_response_reports_pending() {
    // `failed` and a missing status on 202 are deliberately malformed controls.
    for copy_status in [Some("pending"), Some("success"), Some("failed"), None] {
        let (store, calls, saw_copy) = fake_store(202, copy_status, false);
        assert!(store
            .copy(&Path::from("source"), &Path::from("dest"))
            .await
            .is_ok());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(saw_copy.load(Ordering::Relaxed));
    }
    let (store, calls, saw_copy) = fake_store(500, None, false);
    assert!(store
        .copy(&Path::from("source"), &Path::from("dest"))
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(saw_copy.load(Ordering::Relaxed));
}

#[tokio::test]
async fn test_only_guard_rejects_copy_before_transport_but_allows_put() {
    let (store, calls, saw_copy) = fake_store(202, Some("pending"), true);
    store
        .put(&Path::from("normal"), "payload".into())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(!saw_copy.load(Ordering::Relaxed));
    let error = store
        .copy(&Path::from("source"), &Path::from("dest"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("server-side copy disabled"));
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "copy must not reach the transport"
    );
}
