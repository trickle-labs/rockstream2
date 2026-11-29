//! Connector-level observations; not transmitted bytes or billed operations.

use async_trait::async_trait;
use slatedb::object_store::{
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
    },
    Result,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

#[derive(Debug, Default)]
pub struct HttpMetrics {
    attempts: AtomicU64,
    request_body_declared_bytes: AtomicU64,
    status_2xx: AtomicU64,
    status_4xx: AtomicU64,
    status_5xx: AtomicU64,
    status_other: AtomicU64,
    transport_errors: AtomicU64,
}

fn add(counter: &AtomicU64, value: u64) {
    let mut old = counter.load(Ordering::Relaxed);
    loop {
        let next = old
            .checked_add(value)
            .expect("HTTP metrics counter overflow");
        match counter.compare_exchange_weak(old, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(actual) => old = actual,
        }
    }
}

impl HttpMetrics {
    pub fn report(&self, success: bool) {
        println!("HTTP_SYNTHETIC_AGGREGATE outcome={} attempts={} request_body_declared_bytes={} status_2xx={} status_4xx={} status_5xx={} status_other={} transport_errors={}",
            if success { "pass" } else { "fail" }, self.attempts.load(Ordering::Relaxed), self.request_body_declared_bytes.load(Ordering::Relaxed),
            self.status_2xx.load(Ordering::Relaxed), self.status_4xx.load(Ordering::Relaxed),
            self.status_5xx.load(Ordering::Relaxed), self.status_other.load(Ordering::Relaxed),
            self.transport_errors.load(Ordering::Relaxed));
    }
}

#[derive(Debug)]
pub struct CountingConnector {
    pub inner: Arc<dyn HttpConnector>,
    pub metrics: Arc<HttpMetrics>,
}

impl HttpConnector for CountingConnector {
    fn connect(&self, options: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(CountingService {
            inner: self.inner.connect(options)?,
            metrics: self.metrics.clone(),
        }))
    }
}

#[derive(Debug)]
struct CountingService {
    inner: HttpClient,
    metrics: Arc<HttpMetrics>,
}

#[async_trait]
impl HttpService for CountingService {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        add(&self.metrics.attempts, 1);
        add(
            &self.metrics.request_body_declared_bytes,
            u64::try_from(request.body().content_length())
                .expect("HTTP request body length overflow"),
        );
        let result = self.inner.execute(request).await;
        match &result {
            Ok(response) => {
                let status = response.status();
                let counter = if status.is_success() {
                    &self.metrics.status_2xx
                } else if status.is_client_error() {
                    &self.metrics.status_4xx
                } else if status.is_server_error() {
                    &self.metrics.status_5xx
                } else {
                    &self.metrics.status_other
                };
                add(counter, 1);
            }
            Err(_) => add(&self.metrics.transport_errors, 1),
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::{
        aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, path::Path, ObjectStore,
        ObjectStoreExt, RetryConfig,
    };
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct FakeConnector;
    impl HttpConnector for FakeConnector {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(FakeService(AtomicUsize::new(0))))
        }
    }
    #[derive(Debug)]
    struct FakeService(AtomicUsize);
    #[async_trait]
    impl HttpService for FakeService {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            let status = match self.0.fetch_add(1, Ordering::Relaxed) {
                0 => 503,
                1 => 200,
                2 => 403,
                _ => {
                    return Err(HttpError::new(
                        slatedb::object_store::client::HttpErrorKind::Unknown,
                        std::io::Error::other("local fake transport error"),
                    ))
                }
            };
            let mut response = HttpResponse::new(Vec::<u8>::new().into());
            *response.status_mut() = status.try_into().unwrap();
            response
                .headers_mut()
                .insert("etag", "\"v1\"".parse().unwrap());
            Ok(response)
        }
    }

    #[tokio::test]
    async fn sdk_retry_and_failed_request_are_observed_as_attempts() {
        let metrics = Arc::new(HttpMetrics::default());
        let connector = CountingConnector {
            inner: Arc::new(FakeConnector),
            metrics: metrics.clone(),
        };
        let retry = RetryConfig {
            max_retries: 1,
            ..Default::default()
        };
        let store = AmazonS3Builder::new()
            .with_bucket_name("g0-probe")
            .with_region("us-east-1")
            .with_endpoint("http://127.0.0.1:1")
            .with_allow_http(true)
            .with_access_key_id("local")
            .with_secret_access_key("local-test-only")
            .with_retry(retry)
            .with_http_connector(connector)
            .build()
            .unwrap();
        verify_retry_and_errors(&store, &metrics).await;
    }

    #[tokio::test]
    async fn azure_builder_uses_the_same_connector() {
        let metrics = Arc::new(HttpMetrics::default());
        let connector = CountingConnector {
            inner: Arc::new(FakeConnector),
            metrics: metrics.clone(),
        };
        let retry = RetryConfig {
            max_retries: 1,
            ..Default::default()
        };
        let store = MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name("test-container")
            .with_access_key("MDEyMzQ1Njc4OWFiY2RlZg==")
            .with_retry(retry)
            .with_http_connector(connector)
            .build()
            .unwrap();
        verify_retry_and_errors(&store, &metrics).await;
    }

    async fn verify_retry_and_errors(store: &dyn ObjectStore, metrics: &HttpMetrics) {
        store.put(&Path::from("a"), "abc".into()).await.unwrap();
        assert!(store.put(&Path::from("b"), "de".into()).await.is_err());
        assert!(store.put(&Path::from("c"), "fg".into()).await.is_err());
        assert_eq!(metrics.attempts.load(Ordering::Relaxed), 4);
        assert_eq!(
            metrics.request_body_declared_bytes.load(Ordering::Relaxed),
            10
        );
        assert_eq!(metrics.status_2xx.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.status_4xx.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.status_5xx.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.status_other.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.transport_errors.load(Ordering::Relaxed), 1);
    }
}
