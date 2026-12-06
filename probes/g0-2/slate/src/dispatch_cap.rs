//! Process-local worker allotment; not a restart-safe campaign-wide budget.
//! Blob Batch parts have their own ceiling, equal to the HTTP-attempt ceiling.
//! Cost accounting uses outer HTTP attempts plus batch delete parts.

use async_trait::async_trait;
use http_body_util::{BodyExt, Limited};
use slatedb::object_store::{
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpResponseBody, HttpService,
    },
    Result,
};
use std::{
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

#[derive(Debug)]
pub struct DispatchBudget {
    max_attempts: u64,
    max_batch_delete_parts: u64,
    max_body_bytes: u64,
    max_response_bytes_per_attempt: usize,
    deadline: Option<(std::time::Instant, time::OffsetDateTime)>,
    control_path: Option<String>,
    control_attempt_reserve: u64,
    response_limit_exceeded: AtomicBool,
    used: Mutex<(u64, u64, u64, u64)>,
}

impl DispatchBudget {
    pub fn new(
        max_attempts: u64,
        max_body_bytes: u64,
        max_response_bytes_per_attempt: usize,
    ) -> Self {
        Self {
            max_attempts,
            max_batch_delete_parts: max_attempts,
            max_body_bytes,
            max_response_bytes_per_attempt,
            deadline: None,
            control_path: None,
            control_attempt_reserve: 0,
            response_limit_exceeded: AtomicBool::new(false),
            used: Mutex::new((0, 0, 0, 0)),
        }
    }

    pub(crate) fn with_deadline(
        mut self,
        deadline: Option<(std::time::Instant, time::OffsetDateTime)>,
    ) -> Self {
        self.deadline = deadline;
        self
    }

    pub(crate) fn with_control_attempt_reserve(mut self, path: String, attempts: u64) -> Self {
        self.control_path = Some(path);
        self.control_attempt_reserve = attempts;
        self
    }

    fn reserve(
        &self,
        bytes: u64,
        control: bool,
        batch_delete_parts: u64,
    ) -> std::result::Result<(), HttpError> {
        let denied = || {
            HttpError::new(
                HttpErrorKind::Unknown,
                io::Error::other("dispatch allotment unavailable or exhausted"),
            )
        };
        let mut used = self.used.lock().map_err(|_| denied())?;
        if self.response_limit_exceeded.load(Ordering::SeqCst)
            || self.deadline.is_some_and(|(deadline, expires)| {
                std::time::Instant::now() >= deadline || time::OffsetDateTime::now_utc() >= expires
            })
        {
            return Err(denied());
        }
        let attempts = used
            .0
            .checked_add(1)
            .filter(|n| *n <= self.max_attempts)
            .ok_or_else(denied)?;
        let control_attempts = if control {
            used.2
                .checked_add(1)
                .filter(|n| *n <= self.control_attempt_reserve)
                .ok_or_else(denied)?
        } else {
            used.2
        };
        if !control
            && used
                .0
                .checked_sub(used.2)
                .and_then(|n| n.checked_add(1))
                .is_none_or(|n| {
                    n > self
                        .max_attempts
                        .saturating_sub(self.control_attempt_reserve)
                })
        {
            return Err(denied());
        }
        let bytes = used
            .1
            .checked_add(bytes)
            .filter(|n| *n <= self.max_body_bytes)
            .ok_or_else(denied)?;
        let batch_delete_parts = used
            .3
            .checked_add(batch_delete_parts)
            .filter(|n| *n <= self.max_batch_delete_parts)
            .ok_or_else(denied)?;
        *used = (attempts, bytes, control_attempts, batch_delete_parts);
        Ok(())
    }
}

#[derive(Debug)]
pub struct CappedConnector {
    pub inner: Arc<dyn HttpConnector>,
    pub budget: Arc<DispatchBudget>,
}

impl HttpConnector for CappedConnector {
    fn connect(&self, options: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(CappedService {
            inner: self.inner.connect(options)?,
            budget: self.budget.clone(),
        }))
    }
}

#[derive(Debug)]
struct CappedService {
    inner: HttpClient,
    budget: Arc<DispatchBudget>,
}

#[async_trait]
impl HttpService for CappedService {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let bytes = u64::try_from(request.body().content_length()).map_err(|_| {
            HttpError::new(
                HttpErrorKind::Unknown,
                io::Error::other("request body length exceeds allotment"),
            )
        })?;
        let batch_delete_parts = crate::blob_batch::delete_targets(&request)
            .map(|targets| u64::try_from(targets.len()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let control = request.method() == "GET"
            && self.budget.control_path.as_deref() == Some(request.uri().path());
        self.budget.reserve(bytes, control, batch_delete_parts)?;
        // Admitted requests remain charged even if transport fails or is cancelled.
        let response = self.inner.execute(request).await?;
        let budget = self.budget.clone();
        Ok(response.map(|body| {
            let limited = Limited::new(body, budget.max_response_bytes_per_attempt);
            HttpResponseBody::new(limited.map_err(
                move |error| match error.downcast::<HttpError>() {
                    Ok(error) => *error,
                    Err(_) => {
                        budget.response_limit_exceeded.store(true, Ordering::SeqCst);
                        HttpError::new(
                            HttpErrorKind::Decode,
                            io::Error::other("response body exceeds worker per-attempt allotment"),
                        )
                    }
                },
            ))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn dispatch_at_either_deadline_is_refused() {
        let budget = || DispatchBudget::new(1, 1, 1);
        let now = time::OffsetDateTime::now_utc();
        assert!(budget()
            .with_deadline(Some((
                std::time::Instant::now(),
                now + time::Duration::hours(1)
            )))
            .reserve(1, false, 0)
            .is_err());
        assert!(budget()
            .with_deadline(Some((
                std::time::Instant::now() + std::time::Duration::from_secs(1),
                now
            )))
            .reserve(1, false, 0)
            .is_err());
    }

    #[derive(Debug)]
    struct Fake(Arc<AtomicU64>);
    impl HttpConnector for Fake {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(FakeService(self.0.clone())))
        }
    }
    #[derive(Debug)]
    struct FakeService(Arc<AtomicU64>);
    #[async_trait]
    impl HttpService for FakeService {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(HttpError::new(
                HttpErrorKind::Unknown,
                io::Error::other("fake transport failure"),
            ))
        }
    }
    fn request(len: usize) -> HttpRequest {
        HttpRequest::new(vec![0; len].into())
    }
    fn blob_batch_request(parts: usize) -> HttpRequest {
        let boundary = "batch_abcdefghijklmnopqrstuv";
        let mut body = String::new();
        for index in 0..parts {
            body.push_str(&format!(
                "--{boundary}\r\nContent-Type: application/http\r\nContent-Transfer-Encoding: binary\r\nContent-ID: {index}\r\n\r\nDELETE /container/run/object-{index}?sig=opaque HTTP/1.1\r\nContent-Length: 0\r\n\r\n\r\n"
            ));
        }
        body.push_str(&format!("--{boundary}--\r\n"));
        let mut request = HttpRequest::new(body.clone().into());
        *request.method_mut() = "POST".parse().unwrap();
        *request.uri_mut() = "https://example.invalid/container?restype=container&comp=batch"
            .parse()
            .unwrap();
        request.headers_mut().insert(
            "content-type",
            format!("multipart/mixed; boundary={boundary}")
                .parse()
                .unwrap(),
        );
        request
            .headers_mut()
            .insert("content-length", body.len().to_string().parse().unwrap());
        request
    }

    #[tokio::test]
    async fn capped_connector_charges_each_blob_batch_part() {
        let calls = Arc::new(AtomicU64::new(0));
        let budget = Arc::new(DispatchBudget::new(3, 4096, 1024));
        let client = client(budget.clone(), calls.clone());
        assert!(client.execute(blob_batch_request(2)).await.is_err());
        assert!(client.execute(blob_batch_request(2)).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let used = *budget.used.lock().unwrap();
        assert_eq!(used.0, 1);
        assert_eq!(used.3, 2);
    }

    fn client(budget: Arc<DispatchBudget>, calls: Arc<AtomicU64>) -> HttpClient {
        CappedConnector {
            inner: Arc::new(Fake(calls)),
            budget,
        }
        .connect(&ClientOptions::new())
        .unwrap()
    }
    #[tokio::test]
    async fn denied_bytes_do_not_consume_an_attempt_and_transport_failure_does() {
        let calls = Arc::new(AtomicU64::new(0));
        let budget = Arc::new(DispatchBudget::new(2, 3, 1024));
        let a = client(budget.clone(), calls.clone());
        let b = client(budget.clone(), calls.clone());
        assert!(a.execute(request(4)).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(a.execute(request(2)).await.is_err());
        assert!(b.execute(request(2)).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(b.execute(request(1)).await.is_err());
        assert!(a.execute(request(0)).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(*budget.used.lock().unwrap(), (2, 3, 0, 0));
    }

    #[test]
    fn blob_batch_requests_and_parts_have_separate_bounded_quotas() {
        let budget = DispatchBudget::new(2, 1024, 1024);
        budget.reserve(100, false, 2).unwrap();
        budget.reserve(100, false, 0).unwrap();
        assert!(budget.reserve(100, false, 0).is_err());
        assert_eq!(*budget.used.lock().unwrap(), (2, 200, 0, 2));

        let parts = DispatchBudget::new(2, 1024, 1024);
        parts.reserve(100, false, 2).unwrap();
        assert!(parts.reserve(100, false, 1).is_err());
        assert_eq!(*parts.used.lock().unwrap(), (1, 100, 0, 2));
    }

    #[test]
    fn blob_batch_subrequests_cannot_spend_the_control_reserve() {
        let budget = DispatchBudget::new(3, 1024, 1024)
            .with_control_attempt_reserve("/container/run/control".to_owned(), 1);
        budget.reserve(100, false, 2).unwrap();
        budget.reserve(100, false, 0).unwrap();
        assert!(budget.reserve(100, false, 0).is_err());
        budget.reserve(0, true, 0).unwrap();
        assert_eq!(*budget.used.lock().unwrap(), (3, 200, 1, 2));
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_attempts_share_one_exact_allotment() {
        let calls = Arc::new(AtomicU64::new(0));
        let budget = Arc::new(DispatchBudget::new(7, 7, 1024));
        let client = Arc::new(client(budget.clone(), calls.clone()));
        let barrier = Arc::new(tokio::sync::Barrier::new(100));
        let tasks = (0..100).map(|_| {
            let client = client.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                client.execute(request(1)).await
            })
        });
        let results = futures_util::future::join_all(tasks).await;
        assert!(results.into_iter().all(|result| result.unwrap().is_err()));
        assert_eq!(calls.load(Ordering::SeqCst), 7);
        assert_eq!(*budget.used.lock().unwrap(), (7, 7, 0, 0));
    }

    #[tokio::test]
    async fn data_requests_cannot_spend_the_reserved_control_attempts() {
        let calls = Arc::new(AtomicU64::new(0));
        let budget = Arc::new(
            DispatchBudget::new(6, 0, 1024)
                .with_control_attempt_reserve("/container/run/control".to_owned(), 1),
        );
        let client = client(budget.clone(), calls.clone());
        for _ in 0..3 {
            let mut req = request(0);
            *req.method_mut() = "PUT".parse().unwrap();
            *req.uri_mut() = "https://example.invalid/container/run/data"
                .parse()
                .unwrap();
            assert!(client.execute(req).await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let mut control = request(0);
        *control.method_mut() = "GET".parse().unwrap();
        *control.uri_mut() = "https://example.invalid/container/run/control"
            .parse()
            .unwrap();
        assert!(client.execute(control).await.is_err());
        let mut remaining_data = request(0);
        *remaining_data.method_mut() = "PUT".parse().unwrap();
        *remaining_data.uri_mut() = "https://example.invalid/container/run/data"
            .parse()
            .unwrap();
        assert!(client.execute(remaining_data).await.is_err());
        let mut last_data = request(0);
        *last_data.method_mut() = "PUT".parse().unwrap();
        *last_data.uri_mut() = "https://example.invalid/container/run/data"
            .parse()
            .unwrap();
        assert!(client.execute(last_data).await.is_err());
        let mut denied_data = request(0);
        *denied_data.method_mut() = "PUT".parse().unwrap();
        *denied_data.uri_mut() = "https://example.invalid/container/run/data"
            .parse()
            .unwrap();
        assert!(client.execute(denied_data).await.is_err());
        let mut spent_control = request(0);
        *spent_control.method_mut() = "GET".parse().unwrap();
        *spent_control.uri_mut() = "https://example.invalid/container/run/control"
            .parse()
            .unwrap();
        assert!(client.execute(spent_control).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert_eq!(*budget.used.lock().unwrap(), (6, 0, 1, 0));
    }
    #[derive(Debug)]
    struct StreamingResponse;

    #[async_trait]
    impl HttpService for StreamingResponse {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            use bytes::Bytes;
            use http_body::Frame;
            use http_body_util::StreamBody;
            use slatedb::object_store::client::HttpResponseBody;

            let frames = [b"ab", b"cd"].map(|data| Ok(Frame::data(Bytes::from_static(data))));
            let body = StreamBody::new(futures_util::stream::iter(frames));
            Ok(HttpResponse::new(HttpResponseBody::new(body)))
        }
    }

    #[tokio::test]
    async fn response_stream_cannot_exceed_the_per_attempt_allowance() {
        let exact = CappedService {
            inner: HttpClient::new(StreamingResponse),
            budget: Arc::new(DispatchBudget::new(1, 0, 4)),
        };
        let response = exact.call(request(0)).await.unwrap();
        assert_eq!(
            response.into_body().bytes().await.unwrap().as_ref(),
            b"abcd"
        );

        let client = CappedService {
            inner: HttpClient::new(StreamingResponse),
            budget: Arc::new(DispatchBudget::new(2, 3, 3)),
        };
        let response = client.call(request(0)).await.unwrap();
        assert!(!response.headers().contains_key("content-length"));
        let mut stream = response.into_body().bytes_stream();
        use futures_util::StreamExt;
        assert_eq!(stream.next().await.unwrap().unwrap().as_ref(), b"ab");
        assert!(stream.next().await.unwrap().is_err());
        assert!(client.call(request(0)).await.is_err());
        assert_eq!(*client.budget.used.lock().unwrap(), (1, 0, 0, 0));
    }

    #[test]
    fn overflow_and_poison_fail_closed() {
        let budget = DispatchBudget::new(u64::MAX, u64::MAX, 1024);
        *budget.used.lock().unwrap() = (u64::MAX, 0, 0, 0);
        assert!(budget.reserve(0, false, 0).is_err());
        *budget.used.lock().unwrap() = (0, u64::MAX, 0, 0);
        assert!(budget.reserve(1, false, 0).is_err());
        assert_eq!(*budget.used.lock().unwrap(), (0, u64::MAX, 0, 0));
        let poisoned = Arc::new(DispatchBudget::new(1, 1, 1024));
        let other = poisoned.clone();
        assert!(std::thread::spawn(move || {
            let _guard = other.used.lock().unwrap();
            panic!("poison test");
        })
        .join()
        .is_err());
        assert!(poisoned.reserve(0, false, 0).is_err());
    }

    #[tokio::test]
    async fn rejected_requests_do_not_reach_metrics_or_transport() {
        let metrics = Arc::new(crate::http_metrics::HttpMetrics::default());
        let calls = Arc::new(AtomicU64::new(0));
        let budget = Arc::new(DispatchBudget::new(0, 100, 1024));
        let counted = crate::http_metrics::CountingConnector {
            inner: Arc::new(Fake(calls.clone())),
            metrics: metrics.clone(),
        };
        let capped = CappedConnector {
            inner: Arc::new(counted),
            budget: budget.clone(),
        };
        let client = capped.connect(&ClientOptions::new()).unwrap();
        assert!(client.execute(request(5)).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(*budget.used.lock().unwrap(), (0, 0, 0, 0));
        assert_eq!(
            metrics
                .class_snapshot()
                .iter()
                .map(|c| c.attempts)
                .sum::<u64>(),
            0
        );
    }
    #[tokio::test]
    async fn rejected_journal_intent_does_not_consume_allotment() {
        use std::os::unix::fs::DirBuilderExt;
        let dir = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("dispatch-cap-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let journal =
            Arc::new(super::super::MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let moved = dir.with_extension("moved");
        std::fs::rename(&dir, &moved).unwrap();
        let calls = Arc::new(AtomicU64::new(0));
        let budget = Arc::new(DispatchBudget::new(1, 10, 1024));
        let capped = CappedConnector {
            inner: Arc::new(Fake(calls.clone())),
            budget: budget.clone(),
        };
        let guarded = super::super::JournalConnector {
            inner: Arc::new(capped),
            journal,
            force_ambiguous: false,
        };
        let client = guarded.connect(&ClientOptions::new()).unwrap();
        let mut req = request(5);
        *req.method_mut() = "PUT".parse().unwrap();
        *req.uri_mut() = "https://example.invalid/object?sig=secret".parse().unwrap();
        assert!(client.execute(req).await.is_err());
        assert_eq!(*budget.used.lock().unwrap(), (0, 0, 0, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        std::fs::remove_dir_all(moved).unwrap();
    }
}
