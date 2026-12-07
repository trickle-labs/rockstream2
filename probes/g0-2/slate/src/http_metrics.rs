//! Connector-level observations; not transmitted bytes or billed operations.

use async_trait::async_trait;
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use slatedb::object_store::{
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpResponseBody, HttpService,
    },
    signer::Url,
    Result,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, OnceLock,
};
use std::{pin::Pin, task::Context, task::Poll, time::Instant};

const MAX_GET_DIAGNOSTICS: usize = 1024;

#[derive(Debug, Default)]
pub struct HttpMetrics {
    attempts: AtomicU64,
    request_body_declared_bytes: AtomicU64,
    status_2xx: AtomicU64,
    status_4xx: AtomicU64,
    status_5xx: AtomicU64,
    status_other: AtomicU64,
    transport_errors: AtomicU64,
    copied_logical_bytes: AtomicU64,
    in_flight: AtomicU64,
    sealed: AtomicBool,
    first_http_started: OnceLock<Instant>,
    provider_errors_dropped: AtomicU64,
    body_diagnostics_dropped: AtomicU64,
    classes: [ClassCounters; CLASS_NAMES.len()],
    layout: Option<LayoutCounters>,
    provider_errors: Mutex<Vec<String>>,
    body_diagnostics: Mutex<Vec<String>>,
}

#[derive(Clone)]
struct ProviderErrorTarget {
    path_sha256: String,
    prefix_selector_sha256: String,
    version_selector_sha256: String,
    snapshot_selector_sha256: String,
}

fn selector_sha256(request: &HttpRequest, name: &str) -> String {
    let Ok(url) = Url::parse(&request.uri().to_string()) else {
        return "unparseable".to_owned();
    };
    let mut values = url
        .query_pairs()
        .filter(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned());
    let Some(value) = values.next() else {
        return "none".to_owned();
    };
    if values.next().is_some() {
        return "duplicate".to_owned();
    }
    format!("{:x}", Sha256::digest(value.as_bytes()))
}

fn provider_error_target(request: &HttpRequest) -> Option<ProviderErrorTarget> {
    (request.method().as_str() == "GET").then(|| ProviderErrorTarget {
        path_sha256: format!("{:x}", Sha256::digest(request.uri().path().as_bytes())),
        prefix_selector_sha256: selector_sha256(request, "prefix"),
        version_selector_sha256: selector_sha256(request, "versionid"),
        snapshot_selector_sha256: selector_sha256(request, "snapshot"),
    })
}

fn response_body_diagnostic(
    target: Option<&ProviderErrorTarget>,
    class: &str,
    attempt: u64,
    since_first_http_us: u128,
    response_headers_elapsed_us: u128,
    status: u16,
    advertised_bytes: Option<u64>,
    consumed_bytes: u64,
    terminal: &str,
) -> Option<String> {
    let target = target?;
    let request_id_sha256 = format!(
        "{:x}",
        Sha256::digest(
            format!(
                "GET\n{attempt}\n{}\n{}\n{}\n{}",
                target.path_sha256,
                target.prefix_selector_sha256,
                target.version_selector_sha256,
                target.snapshot_selector_sha256,
            )
            .as_bytes()
        )
    );
    Some(format!(
        "HTTP_RESPONSE_BODY method=GET class={class} attempt={attempt} transport_request_id_sha256={request_id_sha256} since_first_http_us={since_first_http_us} response_headers_elapsed_us={response_headers_elapsed_us} path_sha256={} prefix_selector_sha256={} version_selector_sha256={} snapshot_selector_sha256={} status={status} advertised_bytes={} consumed_bytes={consumed_bytes} terminal={terminal}",
        target.path_sha256,
        target.prefix_selector_sha256,
        target.version_selector_sha256,
        target.snapshot_selector_sha256,
        advertised_bytes.map_or_else(|| "unknown".to_owned(), |bytes| bytes.to_string()),
    ))
}

fn provider_error(
    target: Option<&ProviderErrorTarget>,
    attempt: u64,
    since_first_http_us: u128,
    response_headers_elapsed_us: u128,
    response: &HttpResponse,
) -> Option<String> {
    let status = response.status();
    if !status.is_client_error() && !status.is_server_error() {
        return None;
    }
    let target = target?;
    let error_code = response
        .headers()
        .get("x-ms-error-code")
        .and_then(|value| value.to_str().ok())
        .map(|value| match value {
            "BlobNotFound"
            | "ContainerNotFound"
            | "AuthenticationFailed"
            | "AuthorizationPermissionMismatch"
            | "AuthorizationFailure"
            | "AuthorizationSourceIPMismatch" => value,
            _ => "other",
        })
        .unwrap_or("unknown");
    let request_id_sha256 = response
        .headers()
        .get("x-ms-request-id")
        .map(|value| format!("{:x}", Sha256::digest(value.as_bytes())))
        .unwrap_or_else(|| "none".to_owned());
    Some(format!(
        "HTTP_PROVIDER_ERROR method=GET attempt={attempt} since_first_http_us={since_first_http_us} response_headers_elapsed_us={response_headers_elapsed_us} path_sha256={} version_selector_sha256={} snapshot_selector_sha256={} azure_request_id_sha256={request_id_sha256} status={} azure_error_code={error_code}",
        target.path_sha256,
        target.version_selector_sha256,
        target.snapshot_selector_sha256,
        status.as_u16(),
    ))
}

pub const LAYOUT_SCOPES: [&str; 4] = ["pure-history", "hybrid", "copy-control", "unattributed"];

#[derive(Debug)]
struct LayoutCounters {
    container: String,
    run_prefix: String,
    classes: [[ClassCounters; CLASS_NAMES.len()]; LAYOUT_SCOPES.len()],
    copied_bytes: [AtomicU64; LAYOUT_SCOPES.len()],
}

impl LayoutCounters {
    fn strip_run_prefix<'a>(&self, value: &'a str) -> &'a str {
        value
            .strip_prefix(&self.run_prefix)
            .and_then(|suffix| suffix.strip_prefix('/'))
            .unwrap_or_default()
    }

    fn key_scope(&self, key: &str) -> usize {
        let key = self.strip_run_prefix(key);
        if key.starts_with("layout-comparison/pure-history/")
            || key.starts_with("synthetic-history/")
        {
            0
        } else if key.starts_with("layout-comparison/hybrid/")
            || key.starts_with("synthetic-delta/")
        {
            1
        } else if key.starts_with("copy-control/") {
            2
        } else {
            3
        }
    }

    fn blob_batch_scope(&self, targets: &[(&str, &str)]) -> usize {
        let prefix = format!("/{}/", self.container);
        let mut scopes = targets.iter().map(|(path, _)| {
            path.strip_prefix(&prefix)
                .map(|key| self.key_scope(key))
                .unwrap_or(3)
        });
        let first = scopes.next().unwrap_or(3);
        if scopes.all(|scope| scope == first) {
            first
        } else {
            3
        }
    }

    fn scope(&self, request: &HttpRequest, class: usize) -> usize {
        let path = request.uri().path().strip_prefix('/').unwrap_or_default();
        if let Some(key) = path
            .strip_prefix(&self.container)
            .and_then(|suffix| suffix.strip_prefix('/'))
        {
            return self.key_scope(key);
        }
        if path != self.container {
            return 3;
        }
        if CLASS_NAMES[class] == "list" {
            if let Ok(url) = Url::parse(&request.uri().to_string()) {
                let mut pairs = url.query_pairs().filter(|(key, _)| key == "prefix");
                if let Some((_, prefix)) = pairs.next() {
                    if pairs.next().is_none() {
                        return self.key_scope(&prefix);
                    }
                }
            }
        }
        3
    }
}

pub const CLASS_NAMES: [&str; 9] = [
    "get",
    "head",
    "list",
    "put",
    "delete",
    "copy",
    "block",
    "blocklist",
    "other",
];

#[derive(Debug, Default)]
struct ClassCounters {
    attempts: AtomicU64,
    request_bytes: AtomicU64,
    responses_2xx: AtomicU64,
    responses_4xx: AtomicU64,
    responses_5xx: AtomicU64,
    responses_other: AtomicU64,
    transport_errors: AtomicU64,
    response_advertised_bytes: AtomicU64,
    response_consumed_bytes: AtomicU64,
    response_body_errors: AtomicU64,
    response_body_incomplete: AtomicU64,
    response_length_unknown: AtomicU64,
    blob_batch_requests: AtomicU64,
    blob_batch_delete_parts: AtomicU64,
    blob_batch_response_parts_validated: AtomicU64,
    blob_batch_response_2xx_parts_validated: AtomicU64,
    blob_batch_response_validation_errors: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClassSnapshot {
    pub attempts: u64,
    pub request_bytes: u64,
    pub responses_2xx: u64,
    pub responses_4xx: u64,
    pub responses_5xx: u64,
    pub responses_other: u64,
    pub transport_errors: u64,
    pub response_advertised_bytes: u64,
    pub response_consumed_bytes: u64,
    pub response_body_errors: u64,
    pub response_body_incomplete: u64,
    pub response_length_unknown: u64,
    pub blob_batch_requests: u64,
    pub blob_batch_delete_parts: u64,
    pub blob_batch_response_parts_validated: u64,
    pub blob_batch_response_2xx_parts_validated: u64,
    pub blob_batch_response_validation_errors: u64,
}

impl ClassSnapshot {
    pub fn checked_difference(self, before: Self) -> Option<Self> {
        Some(Self {
            attempts: self.attempts.checked_sub(before.attempts)?,
            request_bytes: self.request_bytes.checked_sub(before.request_bytes)?,
            responses_2xx: self.responses_2xx.checked_sub(before.responses_2xx)?,
            responses_4xx: self.responses_4xx.checked_sub(before.responses_4xx)?,
            responses_5xx: self.responses_5xx.checked_sub(before.responses_5xx)?,
            responses_other: self.responses_other.checked_sub(before.responses_other)?,
            transport_errors: self.transport_errors.checked_sub(before.transport_errors)?,
            response_advertised_bytes: self
                .response_advertised_bytes
                .checked_sub(before.response_advertised_bytes)?,
            response_consumed_bytes: self
                .response_consumed_bytes
                .checked_sub(before.response_consumed_bytes)?,
            response_body_errors: self
                .response_body_errors
                .checked_sub(before.response_body_errors)?,
            response_body_incomplete: self
                .response_body_incomplete
                .checked_sub(before.response_body_incomplete)?,
            response_length_unknown: self
                .response_length_unknown
                .checked_sub(before.response_length_unknown)?,
            blob_batch_requests: self
                .blob_batch_requests
                .checked_sub(before.blob_batch_requests)?,
            blob_batch_delete_parts: self
                .blob_batch_delete_parts
                .checked_sub(before.blob_batch_delete_parts)?,
            blob_batch_response_parts_validated: self
                .blob_batch_response_parts_validated
                .checked_sub(before.blob_batch_response_parts_validated)?,
            blob_batch_response_2xx_parts_validated: self
                .blob_batch_response_2xx_parts_validated
                .checked_sub(
                before.blob_batch_response_2xx_parts_validated,
            )?,
            blob_batch_response_validation_errors: self
                .blob_batch_response_validation_errors
                .checked_sub(before.blob_batch_response_validation_errors)?,
        })
    }
}

impl ClassCounters {
    fn snapshot(&self) -> ClassSnapshot {
        ClassSnapshot {
            attempts: self.attempts.load(Ordering::Relaxed),
            request_bytes: self.request_bytes.load(Ordering::Relaxed),
            responses_2xx: self.responses_2xx.load(Ordering::Relaxed),
            responses_4xx: self.responses_4xx.load(Ordering::Relaxed),
            responses_5xx: self.responses_5xx.load(Ordering::Relaxed),
            responses_other: self.responses_other.load(Ordering::Relaxed),
            transport_errors: self.transport_errors.load(Ordering::Relaxed),
            response_advertised_bytes: self.response_advertised_bytes.load(Ordering::Relaxed),
            response_consumed_bytes: self.response_consumed_bytes.load(Ordering::Relaxed),
            response_body_errors: self.response_body_errors.load(Ordering::Relaxed),
            response_body_incomplete: self.response_body_incomplete.load(Ordering::Relaxed),
            response_length_unknown: self.response_length_unknown.load(Ordering::Relaxed),
            blob_batch_requests: self.blob_batch_requests.load(Ordering::Relaxed),
            blob_batch_delete_parts: self.blob_batch_delete_parts.load(Ordering::Relaxed),
            blob_batch_response_parts_validated: self
                .blob_batch_response_parts_validated
                .load(Ordering::Relaxed),
            blob_batch_response_2xx_parts_validated: self
                .blob_batch_response_2xx_parts_validated
                .load(Ordering::Relaxed),
            blob_batch_response_validation_errors: self
                .blob_batch_response_validation_errors
                .load(Ordering::Relaxed),
        }
    }
}

// Classify only known operation markers; paths, queries and header values are never emitted.
fn class(request: &HttpRequest) -> usize {
    let mut comp = None;
    let mut list_type = None;
    let mut resource_type = None;
    let mut multipart = false;
    let mut unknown_query = false;
    let mut block_id = false;
    let mut listing_option = false;
    for pair in request.uri().query().unwrap_or("").split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match key {
            "comp" if comp.replace(value).is_some() => return 8,
            "list-type" if list_type.replace(value).is_some() => return 8,
            "restype" if resource_type.replace(value).is_some() => return 8,
            "uploadId" | "partNumber" | "uploads" => multipart = true,
            "blockid" => block_id = true,
            "prefix" | "delimiter" | "marker" | "maxresults" | "continuation-token"
            | "max-keys" | "encoding-type" => listing_option = true,
            "" | "comp" | "list-type" | "restype" | "sig" | "sv" | "sp" | "spr" | "se" | "st"
            | "sr" | "si" | "sip" | "srt" | "ss" | "skoid" | "sktid" | "skt" | "ske" | "sks"
            | "skv" | "saoid" | "suoid" | "scid" | "sdd" | "ses" | "rscc" | "rscd" | "rsce"
            | "rscl" | "rsct" => {}
            _ => unknown_query = true,
        }
    }
    let method = request.method().as_str();
    if multipart || unknown_query {
        return 8;
    }
    if block_id && comp != Some("block") {
        return 8;
    }
    if listing_option && comp.is_none() && list_type.is_none() {
        return 8;
    }
    if resource_type.is_some()
        && !(method == "GET" && comp == Some("list") && resource_type == Some("container"))
    {
        return 8;
    }
    if request.headers().contains_key("x-ms-copy-source")
        || request.headers().contains_key("x-amz-copy-source")
    {
        return if method == "PUT" && comp.is_none() {
            5
        } else {
            8
        };
    }
    match (method, comp, list_type) {
        ("GET", Some("list"), None) | ("GET", None, Some("2")) => 2,
        ("GET", None, None) => 0,
        ("HEAD", None, None) => 1,
        ("PUT", Some("block"), None) => 6,
        ("PUT", Some("blocklist"), None) => 7,
        ("PUT", None, None) => 3,
        ("DELETE", None, None) => 4,
        _ => 8,
    }
}

fn response_length(response: &HttpResponse) -> Option<u64> {
    let mut values = response.headers().get_all("content-length").iter();
    let first = values.next()?.to_str().ok()?;
    if values.next().is_some() || first.is_empty() || !first.bytes().all(|v| v.is_ascii_digit()) {
        return None;
    }
    first.parse().ok()
}

fn add(counter: &AtomicU64, value: u64) -> u64 {
    let mut old = counter.load(Ordering::Relaxed);
    loop {
        let next = old
            .checked_add(value)
            .expect("HTTP metrics counter overflow");
        match counter.compare_exchange_weak(old, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(actual) => old = actual,
        }
    }
}

impl HttpMetrics {
    pub(crate) fn for_azure_layout(container: String, run_prefix: String) -> Self {
        Self {
            layout: Some(LayoutCounters {
                container,
                run_prefix,
                classes: Default::default(),
                copied_bytes: Default::default(),
            }),
            ..Self::default()
        }
    }

    pub(crate) fn layout_class_snapshot(
        &self,
    ) -> Option<[[ClassSnapshot; CLASS_NAMES.len()]; LAYOUT_SCOPES.len()]> {
        let layout = self.layout.as_ref()?;
        Some(std::array::from_fn(|scope| {
            std::array::from_fn(|class| layout.classes[scope][class].snapshot())
        }))
    }

    fn counters(&self, class: usize, scope: Option<usize>) -> impl Iterator<Item = &ClassCounters> {
        std::iter::once(&self.classes[class]).chain(
            self.layout
                .as_ref()
                .zip(scope)
                .map(|(layout, scope)| &layout.classes[scope][class]),
        )
    }

    fn record_provider_error(&self, error: String) {
        if let Ok(mut errors) = self.provider_errors.lock() {
            if errors.len() < MAX_GET_DIAGNOSTICS {
                errors.push(error);
            } else {
                add(&self.provider_errors_dropped, 1);
            }
        } else {
            add(&self.provider_errors_dropped, 1);
        }
    }

    fn record_response_body_diagnostic(&self, diagnostic: String) {
        if let Ok(mut diagnostics) = self.body_diagnostics.lock() {
            if diagnostics.len() < MAX_GET_DIAGNOSTICS {
                diagnostics.push(diagnostic);
            } else {
                add(&self.body_diagnostics_dropped, 1);
            }
        } else {
            add(&self.body_diagnostics_dropped, 1);
        }
    }

    pub(crate) fn record_copy_bytes(&self, destination: &str, bytes: u64) {
        // This is the total from a single copy adapter with a bounded allowance.
        self.copied_logical_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        if let Some(layout) = &self.layout {
            add(&layout.copied_bytes[layout.key_scope(destination)], bytes);
        }
    }

    pub(crate) fn layout_copy_bytes(&self) -> Option<[u64; LAYOUT_SCOPES.len()]> {
        let layout = self.layout.as_ref()?;
        Some(std::array::from_fn(|scope| {
            layout.copied_bytes[scope].load(Ordering::Relaxed)
        }))
    }

    pub(crate) fn copied_logical_bytes(&self) -> u64 {
        self.copied_logical_bytes.load(Ordering::Relaxed)
    }

    pub fn class_snapshot(&self) -> [ClassSnapshot; CLASS_NAMES.len()] {
        std::array::from_fn(|index| self.classes[index].snapshot())
    }

    pub(crate) fn in_flight(&self) -> u64 {
        self.in_flight.load(Ordering::SeqCst)
    }

    pub(crate) async fn seal_and_wait_for_quiescence(
        &self,
        timeout: std::time::Duration,
    ) -> Result<(), &'static str> {
        self.sealed.store(true, Ordering::SeqCst);
        self.wait_for_quiescence(timeout).await
    }

    #[cfg(test)]
    pub(crate) fn is_sealed(&self) -> bool {
        self.sealed.load(Ordering::SeqCst)
    }

    pub(crate) async fn wait_for_quiescence(
        &self,
        timeout: std::time::Duration,
    ) -> Result<(), &'static str> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut previous = self.class_snapshot();
        let mut stable_samples = 0;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let in_flight = self.in_flight();
            let current = self.class_snapshot();
            let complete = current
                .iter()
                .all(|row| row.response_body_errors == 0 && row.response_body_incomplete == 0);
            if in_flight == 0 && complete && current == previous {
                stable_samples += 1;
                if stable_samples == 3 {
                    return Ok(());
                }
            } else {
                stable_samples = 0;
            }
            previous = current;
        }
        Err("HTTP metrics did not quiesce")
    }

    #[cfg(not(test))]
    pub fn idle_counts(&self) -> [u64; 4] {
        [
            self.attempts.load(Ordering::Relaxed),
            self.status_4xx.load(Ordering::Relaxed),
            self.status_5xx.load(Ordering::Relaxed),
            self.transport_errors.load(Ordering::Relaxed),
        ]
    }

    pub fn report(&self, success: bool) {
        println!("HTTP_SYNTHETIC_AGGREGATE outcome={} attempts={} request_body_declared_bytes={} status_2xx={} status_4xx={} status_5xx={} status_other={} transport_errors={}",
            if success { "pass" } else { "fail" }, self.attempts.load(Ordering::Relaxed), self.request_body_declared_bytes.load(Ordering::Relaxed),
            self.status_2xx.load(Ordering::Relaxed), self.status_4xx.load(Ordering::Relaxed),
            self.status_5xx.load(Ordering::Relaxed), self.status_other.load(Ordering::Relaxed),
            self.transport_errors.load(Ordering::Relaxed));
        for (name, metrics) in CLASS_NAMES.into_iter().zip(self.class_snapshot()) {
            println!("{}", format_class(name, metrics));
        }
        if let Ok(errors) = self.provider_errors.lock() {
            for error in errors.iter() {
                println!("{error}");
            }
        }
        println!(
            "HTTP_PROVIDER_ERROR_DROPPED count={}",
            self.provider_errors_dropped.load(Ordering::Relaxed)
        );
        if let Ok(diagnostics) = self.body_diagnostics.lock() {
            for diagnostic in diagnostics.iter() {
                println!("{diagnostic}");
            }
        }
        println!(
            "HTTP_RESPONSE_BODY_DIAGNOSTIC_DROPPED count={}",
            self.body_diagnostics_dropped.load(Ordering::Relaxed)
        );
    }
}

pub(crate) fn format_class(name: &str, metrics: ClassSnapshot) -> String {
    format!("HTTP_CLASS class={name} attempts={} request_body_declared_bytes={} status_2xx={} status_4xx={} status_5xx={} status_other={} transport_errors={} response_content_length_advertised_bytes={} response_body_consumed_bytes={} response_body_errors={} response_body_incomplete={} response_length_unknown={} blob_batch_requests={} blob_batch_delete_parts={} blob_batch_response_parts_validated={} blob_batch_response_2xx_parts_validated={} blob_batch_response_validation_errors={}",
        metrics.attempts, metrics.request_bytes, metrics.responses_2xx, metrics.responses_4xx,
        metrics.responses_5xx, metrics.responses_other, metrics.transport_errors,
        metrics.response_advertised_bytes, metrics.response_consumed_bytes, metrics.response_body_errors, metrics.response_body_incomplete, metrics.response_length_unknown,
        metrics.blob_batch_requests, metrics.blob_batch_delete_parts,
        metrics.blob_batch_response_parts_validated, metrics.blob_batch_response_2xx_parts_validated,
        metrics.blob_batch_response_validation_errors)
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
pub struct BatchResponseValidationConnector {
    pub inner: Arc<dyn HttpConnector>,
    pub metrics: Arc<HttpMetrics>,
}

impl HttpConnector for BatchResponseValidationConnector {
    fn connect(&self, options: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(BatchResponseValidationService {
            inner: self.inner.connect(options)?,
            metrics: self.metrics.clone(),
        }))
    }
}

#[derive(Debug)]
struct BatchResponseValidationService {
    inner: HttpClient,
    metrics: Arc<HttpMetrics>,
}

impl BatchResponseValidationService {
    fn record_response_validation(
        &self,
        scope: Option<usize>,
        result: Option<crate::blob_batch::DeleteResponseSummary>,
    ) {
        for counters in self.metrics.counters(8, scope) {
            match result {
                Some(result) => {
                    add(
                        &counters.blob_batch_response_parts_validated,
                        result.parts as u64,
                    );
                    add(
                        &counters.blob_batch_response_2xx_parts_validated,
                        result.successful_parts as u64,
                    );
                }
                None => {
                    add(&counters.blob_batch_response_validation_errors, 1);
                }
            }
        }
    }
}

fn invalid_batch_response() -> HttpError {
    HttpError::new(
        HttpErrorKind::Decode,
        std::io::Error::other("invalid Azure Blob Batch response"),
    )
}

#[async_trait]
impl HttpService for BatchResponseValidationService {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        if !crate::blob_batch::is_delete_candidate(&request) {
            return self.inner.execute(request).await;
        }
        let targets =
            crate::blob_batch::delete_targets(&request).ok_or_else(invalid_batch_response)?;
        let expected_parts = targets.len();
        let scope = self
            .metrics
            .layout
            .as_ref()
            .map(|layout| layout.blob_batch_scope(&targets));
        drop(targets);
        self.metrics.in_flight.fetch_add(1, Ordering::SeqCst);
        let _validation_guard = InFlightGuard(self.metrics.clone());
        let response = self.inner.execute(request).await?;
        let status = response.status().as_u16();
        let advertised_length = response_length(&response);
        let valid_length_header = response.headers().get_all("content-length").iter().count() <= 1
            && (response.headers().get("content-length").is_none() || advertised_length.is_some());
        let content_types = response.headers().get_all("content-type");
        let content_type = (content_types.iter().count() == 1)
            .then(|| content_types.iter().next())
            .flatten()
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let (parts, mut body) = response.into_parts();
        // shortcut: object_store 0.14.2 buffers 20 batches; captures add at most 1.25 MiB, excluding transport-owned frames and allocator overhead; revisit if SDK concurrency or the cap changes.
        let mut captured = Vec::new();
        if let Err(error) = captured.try_reserve_exact(crate::blob_batch::MAX_BATCH_RESPONSE_BYTES)
        {
            self.record_response_validation(scope, None);
            return Err(HttpError::new(HttpErrorKind::Unknown, error));
        }
        if captured.capacity() > crate::blob_batch::MAX_BATCH_RESPONSE_BYTES {
            self.record_response_validation(scope, None);
            return Err(invalid_batch_response());
        }
        while let Some(frame) = body.frame().await {
            let frame = frame?;
            let Some(data) = frame.data_ref() else {
                self.record_response_validation(scope, None);
                return Err(invalid_batch_response());
            };
            if captured
                .len()
                .checked_add(data.len())
                .is_none_or(|length| length > crate::blob_batch::MAX_BATCH_RESPONSE_BYTES)
            {
                self.record_response_validation(scope, None);
                return Err(invalid_batch_response());
            }
            captured.extend_from_slice(data);
        }
        if status != 202
            || !valid_length_header
            || advertised_length
                .is_some_and(|length| usize::try_from(length).ok() != Some(captured.len()))
        {
            self.record_response_validation(scope, None);
            return Err(invalid_batch_response());
        }
        let Some(summary) = crate::blob_batch::validate_delete_response(
            status,
            content_type.as_deref(),
            &captured,
            expected_parts,
        ) else {
            self.record_response_validation(scope, None);
            return Err(invalid_batch_response());
        };
        self.record_response_validation(scope, Some(summary));
        let body: HttpResponseBody = captured.into();
        Ok(HttpResponse::from_parts(parts, body))
    }
}

#[derive(Debug)]
struct CountingService {
    inner: HttpClient,
    metrics: Arc<HttpMetrics>,
}

struct InFlightGuard(Arc<HttpMetrics>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let previous = self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
        assert!(previous > 0, "HTTP in-flight request counter underflow");
    }
}

struct CountedResponseBody {
    inner: HttpResponseBody,
    metrics: Arc<HttpMetrics>,
    class_index: usize,
    scope: Option<usize>,
    guard: Option<InFlightGuard>,
    advertised_bytes: Option<u64>,
    consumed_bytes: u64,
    complete: bool,
    attempt: u64,
    since_first_http_us: u128,
    response_headers_elapsed_us: u128,
    status: u16,
    request_target: Option<ProviderErrorTarget>,
}

impl CountedResponseBody {
    fn finish(&mut self, terminal: &str) {
        self.complete = true;
        if let Some(diagnostic) = response_body_diagnostic(
            self.request_target.as_ref(),
            CLASS_NAMES[self.class_index],
            self.attempt,
            self.since_first_http_us,
            self.response_headers_elapsed_us,
            self.status,
            self.advertised_bytes,
            self.consumed_bytes,
            terminal,
        ) {
            self.metrics.record_response_body_diagnostic(diagnostic);
        }
        self.guard = None;
    }

    fn record_body_error(&self) {
        for class in self.metrics.counters(self.class_index, self.scope) {
            add(&class.response_body_errors, 1);
        }
    }
}

impl Drop for CountedResponseBody {
    fn drop(&mut self) {
        if !self.complete {
            for class in self.metrics.counters(self.class_index, self.scope) {
                add(&class.response_body_incomplete, 1);
            }
            if let Some(diagnostic) = response_body_diagnostic(
                self.request_target.as_ref(),
                CLASS_NAMES[self.class_index],
                self.attempt,
                self.since_first_http_us,
                self.response_headers_elapsed_us,
                self.status,
                self.advertised_bytes,
                self.consumed_bytes,
                "early_drop",
            ) {
                self.metrics.record_response_body_diagnostic(diagnostic);
            }
        }
    }
}

impl Body for CountedResponseBody {
    type Data = <HttpResponseBody as Body>::Data;
    type Error = HttpError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.complete {
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let bytes =
                        u64::try_from(data.len()).expect("HTTP response body length overflow");
                    for class in this.metrics.counters(this.class_index, this.scope) {
                        add(&class.response_consumed_bytes, bytes);
                    }
                    this.consumed_bytes = this
                        .consumed_bytes
                        .checked_add(bytes)
                        .expect("HTTP response body length overflow");
                }
                let advertised_complete = this
                    .advertised_bytes
                    .is_some_and(|expected| expected == this.consumed_bytes);
                if advertised_complete
                    || (this.advertised_bytes.is_none() && this.inner.is_end_stream())
                {
                    this.finish("complete");
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.record_body_error();
                this.finish("read_error");
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                let body_error = this
                    .advertised_bytes
                    .is_some_and(|expected| expected != this.consumed_bytes);
                if body_error {
                    this.record_body_error();
                }
                this.finish(if body_error { "read_error" } else { "complete" });
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.complete
            || (self.advertised_bytes == Some(self.consumed_bytes) && self.inner.is_end_stream())
            || (self.advertised_bytes.is_none() && self.inner.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[async_trait]
impl HttpService for CountingService {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let head_request = request.method().as_str() == "HEAD";
        self.metrics.in_flight.fetch_add(1, Ordering::SeqCst);
        let guard = InFlightGuard(self.metrics.clone());
        if self.metrics.sealed.load(Ordering::SeqCst) {
            drop(guard);
            return Err(HttpError::new(
                slatedb::object_store::client::HttpErrorKind::Unknown,
                std::io::Error::other("HTTP dispatch is sealed"),
            ));
        }
        let class_index = class(&request);
        let provider_error_target = provider_error_target(&request);
        let batch_targets = (class_index == 8)
            .then(|| crate::blob_batch::delete_targets(&request))
            .flatten();
        let scope = self.metrics.layout.as_ref().map(|layout| {
            batch_targets
                .as_ref()
                .map(|targets| layout.blob_batch_scope(targets))
                .unwrap_or_else(|| layout.scope(&request, class_index))
        });
        let counters = || self.metrics.counters(class_index, scope);
        let body_bytes = u64::try_from(request.body().content_length())
            .expect("HTTP request body length overflow");
        for class in counters() {
            add(&class.attempts, 1);
            add(&class.request_bytes, body_bytes);
        }
        if let Some(targets) = &batch_targets {
            let global = &self.metrics.classes[class_index];
            add(&global.blob_batch_requests, 1);
            add(
                &global.blob_batch_delete_parts,
                u64::try_from(targets.len()).expect("Blob Batch part count overflow"),
            );
            if let Some(layout) = &self.metrics.layout {
                for (path, _) in targets {
                    let prefix = format!("/{}/", layout.container);
                    let part_scope = path
                        .strip_prefix(&prefix)
                        .map(|key| layout.key_scope(key))
                        .unwrap_or(3);
                    add(
                        &layout.classes[part_scope][class_index].blob_batch_delete_parts,
                        1,
                    );
                }
                add(
                    &layout.classes[scope.unwrap_or(3)][class_index].blob_batch_requests,
                    1,
                );
            }
        }
        let attempt = add(&self.metrics.attempts, 1);
        add(&self.metrics.request_body_declared_bytes, body_bytes);
        drop(batch_targets);
        let since_first_http_us = self
            .metrics
            .first_http_started
            .get_or_init(Instant::now)
            .elapsed()
            .as_micros();
        let request_started = Instant::now();
        let result = self.inner.execute(request).await;
        let response_headers_elapsed_us = request_started.elapsed().as_micros();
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
                let length = response_length(response);
                for class in counters() {
                    let outcomes = if status.is_success() {
                        &class.responses_2xx
                    } else if status.is_client_error() {
                        &class.responses_4xx
                    } else if status.is_server_error() {
                        &class.responses_5xx
                    } else {
                        &class.responses_other
                    };
                    add(outcomes, 1);
                    match length {
                        Some(bytes) => {
                            add(&class.response_advertised_bytes, bytes);
                        }
                        None => {
                            add(&class.response_length_unknown, 1);
                        }
                    }
                }
                if let Some(error) = provider_error(
                    provider_error_target.as_ref(),
                    attempt,
                    since_first_http_us,
                    response_headers_elapsed_us,
                    &response,
                ) {
                    self.metrics.record_provider_error(error);
                }
            }
            Err(_) => {
                for class in counters() {
                    add(&class.transport_errors, 1);
                }
                add(&self.metrics.transport_errors, 1);
            }
        }
        result.map(|response| {
            let status = response.status();
            let advertised_bytes = response_length(&response);
            let (parts, body) = response.into_parts();
            if head_request
                || status.is_informational()
                || matches!(status.as_u16(), 204 | 205 | 304)
                || (advertised_bytes == Some(0) && body.is_end_stream())
                || (advertised_bytes.is_none() && body.is_end_stream())
            {
                drop(guard);
                return HttpResponse::from_parts(parts, body);
            }
            HttpResponse::from_parts(
                parts,
                HttpResponseBody::new(CountedResponseBody {
                    inner: body,
                    metrics: self.metrics.clone(),
                    class_index,
                    scope,
                    guard: Some(guard),
                    advertised_bytes,
                    consumed_bytes: 0,
                    complete: false,
                    attempt,
                    since_first_http_us,
                    response_headers_elapsed_us,
                    status: status.as_u16(),
                    request_target: provider_error_target.clone(),
                }),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use slatedb::object_store::{
        aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, path::Path, ObjectStore,
        ObjectStoreExt, RetryConfig,
    };
    use std::sync::atomic::AtomicUsize;

    fn request(method: &str, uri: &str) -> HttpRequest {
        let mut request = HttpRequest::new(Vec::<u8>::new().into());
        *request.method_mut() = method.parse().unwrap();
        *request.uri_mut() = uri.parse().unwrap();
        request
    }

    #[test]
    fn provider_get_error_is_bounded_and_redacts_the_request_target() {
        let target_request = request(
            "GET",
            "https://example.invalid/container/private-root?versionid=version%2Fsecret&snapshot=snapshot%2Fsecret&sig=do-not-log",
        );
        let target = provider_error_target(&target_request).unwrap();
        let mut response = HttpResponse::new(Vec::<u8>::new().into());
        *response.status_mut() = 404_u16.try_into().unwrap();
        response
            .headers_mut()
            .insert("x-ms-error-code", "BlobNotFound".parse().unwrap());
        response
            .headers_mut()
            .insert("x-ms-request-id", "request-id-secret".parse().unwrap());

        let diagnostic = provider_error(Some(&target), 7, 11, 13, &response).unwrap();
        assert_eq!(
            diagnostic,
            format!(
                "HTTP_PROVIDER_ERROR method=GET attempt=7 since_first_http_us=11 response_headers_elapsed_us=13 path_sha256={} version_selector_sha256={:x} snapshot_selector_sha256={:x} azure_request_id_sha256={:x} status=404 azure_error_code=BlobNotFound",
                target.path_sha256,
                Sha256::digest(b"version/secret"),
                Sha256::digest(b"snapshot/secret"),
                Sha256::digest(b"request-id-secret"),
            )
        );
        for secret in [
            "private-root",
            "version/secret",
            "snapshot/secret",
            "do-not-log",
            "request-id-secret",
        ] {
            assert!(!diagnostic.contains(secret));
        }
        assert!(provider_error(None, 7, 11, 13, &response).is_none());
        let post = request(
            "POST",
            "https://example.invalid/container/private-root?sig=do-not-log",
        );
        assert!(provider_error_target(&post).is_none());
        let mut success = HttpResponse::new(Vec::<u8>::new().into());
        *success.status_mut() = 200_u16.try_into().unwrap();
        assert!(provider_error(Some(&target), 7, 11, 13, &success).is_none());

        let duplicate = request(
            "GET",
            "https://example.invalid/container/private-root?versionid=first&versionid=second&sig=do-not-log",
        );
        assert_eq!(
            provider_error_target(&duplicate)
                .unwrap()
                .version_selector_sha256,
            "duplicate"
        );

        let metrics = HttpMetrics::default();
        for _ in 0..MAX_GET_DIAGNOSTICS {
            metrics.record_provider_error("safe diagnostic".to_owned());
        }
        assert_eq!(
            metrics.provider_errors.lock().unwrap().len(),
            MAX_GET_DIAGNOSTICS
        );
        assert_eq!(metrics.provider_errors_dropped.load(Ordering::Relaxed), 0);
        metrics.record_provider_error("safe diagnostic".to_owned());
        assert_eq!(
            metrics.provider_errors.lock().unwrap().len(),
            MAX_GET_DIAGNOSTICS
        );
        assert_eq!(metrics.provider_errors_dropped.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn counting_service_records_sanitized_get_provider_error() {
        #[derive(Debug)]
        struct Forbidden;

        #[async_trait]
        impl HttpService for Forbidden {
            async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
                let mut response = HttpResponse::new(Vec::<u8>::new().into());
                *response.status_mut() = 403_u16.try_into().unwrap();
                response
                    .headers_mut()
                    .insert("x-ms-error-code", "AuthorizationFailure".parse().unwrap());
                response
                    .headers_mut()
                    .insert("x-ms-request-id", "provider-request-id".parse().unwrap());
                Ok(response)
            }
        }

        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner: HttpClient::new(Forbidden),
            metrics: metrics.clone(),
        };
        let uri = "https://example.invalid/container/private-root?versionid=version-selector&sig=do-not-log";
        drop(service.call(request("GET", uri)).await.unwrap());

        let errors = metrics.provider_errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains(&format!(
            "path_sha256={:x}",
            Sha256::digest(b"/container/private-root")
        )));
        assert!(errors[0].contains(&format!(
            "version_selector_sha256={:x}",
            Sha256::digest(b"version-selector")
        )));
        assert!(errors[0].contains(&format!(
            "azure_request_id_sha256={:x}",
            Sha256::digest(b"provider-request-id")
        )));
        assert!(errors[0].contains("attempt=1 "));
        assert!(errors[0].contains("since_first_http_us="));
        assert!(errors[0].contains("response_headers_elapsed_us="));
        assert!(errors[0].contains("status=403 azure_error_code=AuthorizationFailure"));
        for secret in [
            "private-root",
            "version-selector",
            "do-not-log",
            "provider-request-id",
        ] {
            assert!(!errors[0].contains(secret));
        }
    }

    fn batch_request(content_id: &str) -> HttpRequest {
        let boundary = "batch_abcdefghijklmnopqrstuv";
        let target = "/container/run/object?sig=do-not-log";
        let body = format!(
            "--{boundary}\r\nContent-Type: application/http\r\nContent-Transfer-Encoding: binary\r\nContent-ID: 0\r\n\r\nDELETE {target} HTTP/1.1\r\nContent-Length: 0\r\nAuthorization: Bearer do-not-log\r\n\r\n\r\n--{boundary}--\r\n"
        )
        .replace("Content-ID: 0", &format!("Content-ID: {content_id}"));
        let mut request = request(
            "POST",
            "https://example.invalid/container?restype=container&comp=batch",
        );
        *request.body_mut() = body.clone().into();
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

    fn batch_response(include_id: bool) -> Vec<u8> {
        let id = if include_id { "Content-ID: 0\r\n" } else { "" };
        format!(
            "--batchresponse_test\r\nContent-Type: application/http\r\n{id}\r\nHTTP/1.1 202 Accepted\r\n\r\n--batchresponse_test--\r\n"
        )
        .into_bytes()
    }

    #[derive(Debug)]
    struct BatchResponseConnector {
        body: Arc<Vec<u8>>,
        calls: Arc<AtomicUsize>,
    }

    impl HttpConnector for BatchResponseConnector {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(BatchResponseService {
                body: self.body.clone(),
                calls: self.calls.clone(),
            }))
        }
    }

    #[derive(Debug)]
    struct BatchResponseService {
        body: Arc<Vec<u8>>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl HttpService for BatchResponseService {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let mut response = HttpResponse::new(self.body.as_ref().clone().into());
            *response.status_mut() = 202_u16.try_into().unwrap();
            response.headers_mut().insert(
                "content-type",
                "multipart/mixed; boundary=batchresponse_test"
                    .parse()
                    .unwrap(),
            );
            Ok(response)
        }
    }

    fn batch_client(
        dir: &std::path::Path,
        metrics: Arc<HttpMetrics>,
        body: Vec<u8>,
        calls: Arc<AtomicUsize>,
    ) -> HttpClient {
        use crate::mutation_journal::{JournalConnector, MutationJournal};
        let journal = Arc::new(MutationJournal::create(dir, uuid::Uuid::new_v4()).unwrap());
        let counted: Arc<dyn HttpConnector> = Arc::new(CountingConnector {
            inner: Arc::new(BatchResponseConnector {
                body: Arc::new(body),
                calls,
            }),
            metrics: metrics.clone(),
        });
        let journaled: Arc<dyn HttpConnector> = Arc::new(JournalConnector {
            inner: counted,
            journal,
            force_ambiguous: false,
        });
        BatchResponseValidationConnector {
            inner: journaled,
            metrics,
        }
        .connect(&ClientOptions::new())
        .unwrap()
    }

    fn journal_text(dir: &std::path::Path) -> String {
        let path = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
            .unwrap();
        std::fs::read_to_string(path).unwrap()
    }

    fn private_temp_dir() -> std::path::PathBuf {
        use std::os::unix::fs::DirBuilderExt;
        let dir = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("g02-batch-validation-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn batch_validator_replays_valid_unknown_length_body_after_journaling_202() {
        let dir = private_temp_dir();
        let metrics = Arc::new(HttpMetrics::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let client = batch_client(&dir, metrics.clone(), batch_response(true), calls.clone());
        let response = client.execute(batch_request("0")).await.unwrap();
        assert_eq!(response.status().as_u16(), 202);
        assert_eq!(
            response.into_body().bytes().await.unwrap().as_ref(),
            batch_response(true)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let snapshot = metrics.class_snapshot()[8];
        assert_eq!(snapshot.blob_batch_response_parts_validated, 1);
        assert_eq!(snapshot.blob_batch_response_2xx_parts_validated, 1);
        assert_eq!(snapshot.blob_batch_response_validation_errors, 0);
        let report = format_class("other", snapshot);
        assert!(report.contains("blob_batch_response_parts_validated=1"));
        assert!(report.contains("blob_batch_response_2xx_parts_validated=1"));
        assert!(report.contains("blob_batch_response_validation_errors=0"));
        let journal = journal_text(&dir);
        assert!(journal.contains("\"state\":\"ambiguous\",\"status\":202"));
        assert!(!journal.contains("do-not-log") && !journal.contains("Bearer"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn batch_validator_rejects_unknown_length_body_over_capture_cap() {
        let dir = private_temp_dir();
        let metrics = Arc::new(HttpMetrics::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let client = batch_client(
            &dir,
            metrics.clone(),
            vec![b'x'; crate::blob_batch::MAX_BATCH_RESPONSE_BYTES + 1],
            calls.clone(),
        );
        assert!(client.execute(batch_request("0")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let snapshot = metrics.class_snapshot()[8];
        assert_eq!(snapshot.response_length_unknown, 1);
        assert_eq!(snapshot.blob_batch_response_parts_validated, 0);
        assert_eq!(snapshot.blob_batch_response_validation_errors, 1);
        let journal = journal_text(&dir);
        assert!(journal.contains("\"state\":\"ambiguous\",\"status\":202"));
        assert!(!journal.contains("do-not-log"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn batch_validator_rejects_bad_request_before_dispatch_and_bad_response_after_202_journal(
    ) {
        let dir = private_temp_dir();
        let metrics = Arc::new(HttpMetrics::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let client = batch_client(&dir, metrics.clone(), batch_response(false), calls.clone());
        assert!(client.execute(batch_request("1")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.class_snapshot()[8].attempts, 0);
        assert!(!journal_text(&dir).contains("\"event\":\"dispatch\""));

        assert!(client.execute(batch_request("0")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let snapshot = metrics.class_snapshot()[8];
        assert_eq!(snapshot.blob_batch_response_parts_validated, 0);
        assert_eq!(snapshot.blob_batch_response_validation_errors, 1);
        let journal = journal_text(&dir);
        assert!(journal.contains("\"state\":\"ambiguous\",\"status\":202"));
        assert!(!journal.contains("do-not-log") && !journal.contains("Bearer"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn layout_attribution_follows_exact_blob_paths_and_unambiguous_listing_prefixes() {
        let metrics = HttpMetrics::for_azure_layout("container".into(), "run".into());
        let layout = metrics.layout.unwrap();
        for (path, expected) in [
            ("container/run/layout-comparison/pure-history/root", "pure-history"),
            ("container/run/layout-comparison/hybrid/index/manifest", "hybrid"),
            ("container/run/synthetic-history/root", "pure-history"),
            ("container/run/synthetic-delta/root", "hybrid"),
            ("container/run/copy-control/source/wal", "copy-control"),
            ("container/run/layout-comparison/hybrid-lookalike/root", "unattributed"),
            ("container/run-sibling/layout-comparison/hybrid/root", "unattributed"),
            ("other/run/layout-comparison/hybrid/root", "unattributed"),
            ("container?restype=container&comp=list&prefix=run%2Flayout-comparison%2Fhybrid%2Findex%2F", "hybrid"),
            ("container?restype=container&comp=list&prefix=run%2Flayout-comparison%2Fhybrid", "unattributed"),
            ("container?restype=container&comp=list&prefix=run%2Fcopy-control%2F&prefix=run", "unattributed"),
            ("container?restype=container&comp=list", "unattributed"),
        ] {
            let req = request("GET", &format!("https://example.invalid/{path}"));
            assert_eq!(LAYOUT_SCOPES[layout.scope(&req, class(&req))], expected);
        }
    }

    #[test]
    fn classifies_known_markers_and_fails_closed_on_ambiguous_ones() {
        for (method, suffix, expected) in [
            ("GET", "", "get"),
            ("HEAD", "", "head"),
            ("GET", "?comp=list&sig=secret", "list"),
            ("GET", "?list-type=2", "list"),
            ("PUT", "", "put"),
            ("DELETE", "", "delete"),
            ("PUT", "?comp=block&sig=secret", "block"),
            ("PUT", "?comp=blocklist", "blocklist"),
            ("PUT", "?comp=block&comp=list", "other"),
            ("PUT", "?uploadId=id&partNumber=1", "other"),
            ("GET", "?prefix=maybe-list", "other"),
            ("PUT", "?restype=container", "other"),
            ("PUT", "?unknown=secret", "other"),
            ("POST", "?comp=batch", "other"),
        ] {
            let req = request(
                method,
                &format!("https://example.invalid/container/key{suffix}"),
            );
            assert_eq!(CLASS_NAMES[class(&req)], expected);
        }
        let mut req = request("PUT", "https://example.invalid/container/key");
        req.headers_mut().insert(
            "x-ms-copy-source",
            "https://example.invalid/source?sig=secret".parse().unwrap(),
        );
        assert_eq!(CLASS_NAMES[class(&req)], "copy");
    }

    #[tokio::test]
    async fn blob_batch_parts_are_counted_and_attributed_without_logging_targets() {
        #[derive(Debug)]
        struct Success;
        #[async_trait]
        impl HttpService for Success {
            async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
                let mut response = HttpResponse::new(Vec::<u8>::new().into());
                *response.status_mut() = 202_u16.try_into().unwrap();
                Ok(response)
            }
        }

        let boundary = "batch_abcdefghijklmnopqrstuv";
        let target = "/container/run/layout-comparison/pure-history/root?sig=opaque";
        let body = format!(
            "--{boundary}\r\nContent-Type: application/http\r\nContent-Transfer-Encoding: binary\r\nContent-ID: 0\r\n\r\nDELETE {target} HTTP/1.1\r\nContent-Length: 0\r\n\r\n\r\n--{boundary}--\r\n"
        );
        let mut req = request(
            "POST",
            "https://example.invalid/container?restype=container&comp=batch",
        );
        *req.body_mut() = body.clone().into();
        req.headers_mut().insert(
            "content-type",
            format!("multipart/mixed; boundary={boundary}")
                .parse()
                .unwrap(),
        );
        req.headers_mut()
            .insert("content-length", body.len().to_string().parse().unwrap());

        let metrics = Arc::new(HttpMetrics::for_azure_layout(
            "container".into(),
            "run".into(),
        ));
        let service = CountingService {
            inner: HttpClient::new(Success),
            metrics: metrics.clone(),
        };
        drop(service.call(req).await.unwrap());

        let global = metrics.class_snapshot()[8];
        assert_eq!(global.attempts, 1);
        assert_eq!(global.blob_batch_requests, 1);
        assert_eq!(global.blob_batch_delete_parts, 1);
        let scopes = metrics.layout_class_snapshot().unwrap();
        assert_eq!(scopes[0][8].attempts, 1);
        assert_eq!(scopes[0][8].blob_batch_requests, 1);
        assert_eq!(scopes[0][8].blob_batch_delete_parts, 1);
        assert_eq!(scopes[3][8].attempts, 0);
        let report = format_class("other", global);
        assert!(!report.contains("opaque") && !report.contains("pure-history"));
    }

    #[test]
    fn snapshot_difference_is_checked_for_all_fields() {
        let before = ClassSnapshot {
            attempts: 2,
            request_bytes: 8,
            ..Default::default()
        };
        let after = ClassSnapshot {
            attempts: 3,
            request_bytes: 12,
            responses_2xx: 1,
            ..Default::default()
        };
        let diff = after.checked_difference(before).unwrap();
        assert_eq!(
            (diff.attempts, diff.request_bytes, diff.responses_2xx),
            (1, 4, 1)
        );
        assert!(before.checked_difference(after).is_none());
        let error = ClassSnapshot {
            response_body_errors: 1,
            ..Default::default()
        };
        assert!(ClassSnapshot::default().checked_difference(error).is_none());
        let incomplete = ClassSnapshot {
            response_body_incomplete: 1,
            ..Default::default()
        };
        assert!(ClassSnapshot::default()
            .checked_difference(incomplete)
            .is_none());
    }

    #[test]
    fn advertised_response_length_must_be_single_bounded_integer() {
        let mut response = HttpResponse::new(Vec::<u8>::new().into());
        assert_eq!(response_length(&response), None);
        response
            .headers_mut()
            .insert("content-length", "4".parse().unwrap());
        assert_eq!(response_length(&response), Some(4));
        response
            .headers_mut()
            .append("content-length", "5".parse().unwrap());
        assert_eq!(response_length(&response), None);
        response
            .headers_mut()
            .insert("content-length", "18446744073709551616".parse().unwrap());
        assert_eq!(response_length(&response), None);
        response
            .headers_mut()
            .insert("content-length", "-1".parse().unwrap());
        assert_eq!(response_length(&response), None);
    }

    #[tokio::test]
    async fn response_bytes_count_only_frames_consumed_by_caller() {
        #[derive(Debug)]
        struct BodyService;
        #[async_trait]
        impl HttpService for BodyService {
            async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
                let mut response = HttpResponse::new(b"data".to_vec().into());
                response
                    .headers_mut()
                    .insert("content-length", "4".parse().unwrap());
                Ok(response)
            }
        }
        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner: HttpClient::new(BodyService),
            metrics: metrics.clone(),
        };
        let response = service
            .call(request("GET", "https://example.invalid/key"))
            .await
            .unwrap();
        assert_eq!(metrics.class_snapshot()[0].response_advertised_bytes, 4);
        assert_eq!(metrics.class_snapshot()[0].response_consumed_bytes, 0);
        assert_eq!(
            response.into_body().bytes().await.unwrap().as_ref(),
            b"data"
        );
        assert_eq!(metrics.class_snapshot()[0].response_consumed_bytes, 4);
        drop(
            service
                .call(request("GET", "https://example.invalid/key"))
                .await
                .unwrap(),
        );
        let snapshot = metrics.class_snapshot()[0];
        assert_eq!(snapshot.response_consumed_bytes, 4);
        assert_eq!(snapshot.response_advertised_bytes, 8);
        assert_eq!(snapshot.response_body_incomplete, 1);
        let diagnostics = metrics.body_diagnostics.lock().unwrap();
        assert_eq!(diagnostics.len(), 2);
        assert!(diagnostics[0].ends_with("terminal=complete"));
        assert!(diagnostics[1].ends_with("terminal=early_drop"));
        assert!(metrics
            .seal_and_wait_for_quiescence(std::time::Duration::from_millis(500))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn head_and_bodyless_status_lengths_are_not_bodies() {
        #[derive(Debug)]
        struct BodylessService;
        #[async_trait]
        impl HttpService for BodylessService {
            async fn call(
                &self,
                request: HttpRequest,
            ) -> std::result::Result<HttpResponse, HttpError> {
                let mut response = HttpResponse::new(b"data".to_vec().into());
                response
                    .headers_mut()
                    .insert("content-length", "4".parse().unwrap());
                if let Some(status) = request
                    .uri()
                    .path()
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .parse()
                    .ok()
                {
                    *response.status_mut() = status;
                }
                Ok(response)
            }
        }
        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner: HttpClient::new(BodylessService),
            metrics: metrics.clone(),
        };
        for (method, path) in [
            ("HEAD", "200"),
            ("GET", "204"),
            ("GET", "205"),
            ("GET", "304"),
        ] {
            drop(
                service
                    .call(request(method, &format!("https://example.invalid/{path}")))
                    .await
                    .unwrap(),
            );
        }
        let snapshots = metrics.class_snapshot();
        assert_eq!(snapshots[0].attempts, 3);
        assert_eq!(snapshots[0].responses_2xx, 2);
        assert_eq!(snapshots[0].responses_other, 1);
        assert_eq!(snapshots[0].response_advertised_bytes, 12);
        assert_eq!(snapshots[0].response_consumed_bytes, 0);
        assert_eq!(snapshots[0].response_body_incomplete, 0);
        assert_eq!(snapshots[1].attempts, 1);
        assert_eq!(snapshots[1].response_advertised_bytes, 4);
        assert_eq!(snapshots[1].response_consumed_bytes, 0);
        assert_eq!(snapshots[1].response_body_incomplete, 0);
        metrics
            .seal_and_wait_for_quiescence(std::time::Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cancelled_unresponsive_request_releases_local_slot_but_stays_unclassified() {
        #[derive(Debug)]
        struct Unresponsive;
        #[async_trait]
        impl HttpService for Unresponsive {
            async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
                std::future::pending().await
            }
        }

        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner: HttpClient::new(Unresponsive),
            metrics: metrics.clone(),
        };
        let task = tokio::spawn(async move {
            service
                .call(request("GET", "https://example.invalid/key"))
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(metrics.in_flight(), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(metrics.in_flight(), 0);
        assert_eq!(metrics.class_snapshot()[0].attempts, 1);
        metrics
            .seal_and_wait_for_quiescence(std::time::Duration::from_millis(500))
            .await
            .unwrap();
        let snapshot = metrics.class_snapshot()[0];
        assert_eq!(snapshot.attempts, 1);
        assert_eq!(snapshot.responses_2xx, 0);
        assert_eq!(snapshot.responses_4xx, 0);
        assert_eq!(snapshot.responses_5xx, 0);
        assert_eq!(snapshot.responses_other, 0);
        assert_eq!(snapshot.transport_errors, 0);
        assert!(metrics.is_sealed());
    }

    #[tokio::test]
    async fn sealed_service_rejects_late_call_without_counting_a_connector_attempt() {
        #[derive(Debug)]
        struct Responds(Arc<AtomicUsize>);
        #[async_trait]
        impl HttpService for Responds {
            async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
                self.0.fetch_add(1, Ordering::Relaxed);
                let mut response = HttpResponse::new(Vec::<u8>::new().into());
                *response.status_mut() = 200_u16.try_into().unwrap();
                Ok(response)
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let inner = HttpClient::new(Responds(calls.clone()));
        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner,
            metrics: metrics.clone(),
        };
        drop(
            service
                .call(request("GET", "https://example.invalid/key"))
                .await
                .unwrap(),
        );
        metrics
            .seal_and_wait_for_quiescence(std::time::Duration::from_secs(1))
            .await
            .unwrap();
        let sealed_snapshot = metrics.class_snapshot();
        assert!(service
            .call(request("GET", "https://example.invalid/key"))
            .await
            .is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.class_snapshot(), sealed_snapshot);
    }

    #[derive(Debug)]
    struct MultipleFrames {
        fail_after_first: bool,
    }

    #[async_trait]
    impl HttpService for MultipleFrames {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            use bytes::Bytes;
            use http_body::Frame;
            let mut frames = vec![Ok(Frame::data(Bytes::from_static(b"abc")))];
            if self.fail_after_first {
                frames.push(Err(HttpError::new(
                    slatedb::object_store::client::HttpErrorKind::Timeout,
                    std::io::Error::other("body read failed"),
                )));
            } else {
                frames.push(Ok(Frame::data(Bytes::from_static(b"defg"))));
            }
            let body = http_body_util::StreamBody::new(futures_util::stream::iter(frames));
            Ok(HttpResponse::new(HttpResponseBody::new(body)))
        }
    }

    #[tokio::test]
    async fn partial_multiframe_read_and_drop_count_only_polled_bytes() {
        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner: HttpClient::new(MultipleFrames {
                fail_after_first: false,
            }),
            metrics: metrics.clone(),
        };
        let response = service
            .call(request(
                "GET",
                "https://example.invalid/container/private-path/diagnostic?comp=list&prefix=private%2Fdiagnostic&sig=do-not-log",
            ))
            .await
            .unwrap();
        let mut body = response.into_body();
        let first = body.frame().await.unwrap().unwrap();
        assert_eq!(first.data_ref().unwrap().as_ref(), b"abc");
        drop(body);
        let snapshot = metrics.class_snapshot()[2];
        assert_eq!(snapshot.response_consumed_bytes, 3);
        assert_eq!(snapshot.response_body_errors, 0);
        assert_eq!(snapshot.response_body_incomplete, 1);
        let diagnostics = metrics.body_diagnostics.lock().unwrap();
        assert_eq!(diagnostics.len(), 1);
        assert!(diagnostics[0].starts_with(
            "HTTP_RESPONSE_BODY method=GET class=list attempt=1 transport_request_id_sha256="
        ));
        assert!(diagnostics[0].contains(
            "status=200 advertised_bytes=unknown consumed_bytes=3 terminal=early_drop"
        ));
        for sensitive in ["private-path", "diagnostic", "private", "do-not-log"] {
            assert!(!diagnostics[0].contains(sensitive));
        }
        assert!(metrics
            .seal_and_wait_for_quiescence(std::time::Duration::from_millis(500))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn body_error_after_data_is_counted_and_propagated_unchanged() {
        let metrics = Arc::new(HttpMetrics::default());
        let service = CountingService {
            inner: HttpClient::new(MultipleFrames {
                fail_after_first: true,
            }),
            metrics: metrics.clone(),
        };
        let response = service
            .call(request("GET", "https://example.invalid/key"))
            .await
            .unwrap();
        let mut body = response.into_body();
        assert_eq!(
            body.frame()
                .await
                .unwrap()
                .unwrap()
                .data_ref()
                .unwrap()
                .as_ref(),
            b"abc"
        );
        let error = body.frame().await.unwrap().unwrap_err();
        assert_eq!(
            error.kind(),
            slatedb::object_store::client::HttpErrorKind::Timeout
        );
        assert!(error.to_string().contains("body read failed"));
        let snapshot = metrics.class_snapshot()[0];
        assert_eq!(snapshot.response_consumed_bytes, 3);
        assert_eq!(snapshot.response_body_errors, 1);
        assert_eq!(snapshot.response_body_incomplete, 0);
        assert_eq!(snapshot.transport_errors, 0);
        assert_eq!(snapshot.responses_2xx, 1);
        assert!(metrics.body_diagnostics.lock().unwrap()[0].ends_with("terminal=read_error"));
    }

    #[tokio::test]
    async fn failed_journal_intent_is_not_counted_as_transport_attempt() {
        use crate::mutation_journal::{JournalConnector, MutationJournal};
        use std::os::unix::fs::DirBuilderExt;
        let dir = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("g02-http-metrics-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let moved = dir.with_extension("moved");
        std::fs::rename(&dir, &moved).unwrap();
        let metrics = Arc::new(HttpMetrics::default());
        let counted = CountingConnector {
            inner: Arc::new(FakeConnector),
            metrics: metrics.clone(),
        };
        let connector = JournalConnector {
            inner: Arc::new(counted),
            journal,
            force_ambiguous: false,
        };
        let client = connector.connect(&ClientOptions::new()).unwrap();
        assert!(client
            .execute(request("PUT", "https://example.invalid/container/key"))
            .await
            .is_err());
        assert_eq!(metrics.attempts.load(Ordering::Relaxed), 0);
        assert_eq!(
            metrics
                .class_snapshot()
                .iter()
                .map(|item| item.attempts)
                .sum::<u64>(),
            0
        );
        std::fs::remove_dir_all(moved).unwrap();
    }

    #[tokio::test]
    async fn loopback_attempts_match_independent_server_observations() {
        use crate::mutation_journal::OneShotConnector;
        use std::{
            io::{Read, Write},
            net::TcpListener,
            time::Duration,
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            let mut observed = Vec::new();
            while observed.len() < 5 && std::time::Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(3)))
                            .unwrap();
                        let mut data = Vec::new();
                        let head_end = loop {
                            let mut chunk = [0; 1024];
                            let size = stream.read(&mut chunk).unwrap();
                            assert!(size > 0 && data.len() + size <= 16384);
                            data.extend_from_slice(&chunk[..size]);
                            if let Some(pos) = data.windows(4).position(|v| v == b"\r\n\r\n") {
                                break pos + 4;
                            }
                        };
                        let head = std::str::from_utf8(&data[..head_end]).unwrap();
                        let method = head.split(' ').next().unwrap().to_owned();
                        let length = head
                            .lines()
                            .filter_map(|line| line.split_once(':'))
                            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                            .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                            .unwrap_or(0);
                        while data.len() - head_end < length {
                            let mut chunk = [0; 1024];
                            let size = stream.read(&mut chunk).unwrap();
                            assert!(size > 0 && data.len() + size <= 16384);
                            data.extend_from_slice(&chunk[..size]);
                        }
                        observed.push((method, length));
                        let response: Option<&[u8]> = match observed.len() {
                            1 => Some(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                            2 => Some(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                            3 => Some(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata"),
                            4 => Some(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                            _ => None,
                        };
                        if let Some(response) = response {
                            stream.write_all(response).unwrap();
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5))
                    }
                    Err(error) => panic!("loopback accept failed: {error}"),
                }
            }
            observed
        });
        let metrics = Arc::new(HttpMetrics::default());
        let connector = CountingConnector {
            inner: Arc::new(OneShotConnector::new(true).unwrap()),
            metrics: metrics.clone(),
        };
        let client = connector.connect(&ClientOptions::new()).unwrap();
        let before = metrics.class_snapshot();
        let target = format!("http://{address}/container/object");
        for expected in [503, 201] {
            let mut put = request("PUT", &target);
            *put.body_mut() = b"abc".to_vec().into();
            assert_eq!(
                client.execute(put).await.unwrap().status().as_u16(),
                expected
            );
        }
        let list = request("GET", &format!("{target}?comp=list&sig=secret"));
        let list = client.execute(list).await.unwrap();
        assert_eq!(list.status().as_u16(), 200);
        assert_eq!(list.into_body().bytes().await.unwrap().as_ref(), b"data");
        assert_eq!(
            client
                .execute(request("DELETE", &target))
                .await
                .unwrap()
                .status()
                .as_u16(),
            403
        );
        assert!(client.execute(request("GET", &target)).await.is_err());
        let observed = server.join().unwrap();
        assert_eq!(
            observed,
            [
                ("PUT".into(), 3),
                ("PUT".into(), 3),
                ("GET".into(), 0),
                ("DELETE".into(), 0),
                ("GET".into(), 0)
            ]
        );
        let after = metrics.class_snapshot();
        let delta: Vec<_> = after
            .into_iter()
            .zip(before)
            .map(|(after, before)| after.checked_difference(before).unwrap())
            .collect();
        assert_eq!(
            (
                delta[3].attempts,
                delta[3].request_bytes,
                delta[3].responses_5xx,
                delta[3].responses_2xx
            ),
            (2, 6, 1, 1)
        );
        assert_eq!(
            (
                delta[2].attempts,
                delta[2].responses_2xx,
                delta[2].response_advertised_bytes,
                delta[2].response_consumed_bytes
            ),
            (1, 1, 4, 4)
        );
        assert_eq!((delta[4].attempts, delta[4].responses_4xx), (1, 1));
        assert_eq!((delta[0].attempts, delta[0].transport_errors), (1, 1));
        assert_eq!(delta.iter().map(|item| item.attempts).sum::<u64>(), 5);
        assert_eq!(metrics.attempts.load(Ordering::Relaxed), 5);
        assert_eq!(
            metrics.request_body_declared_bytes.load(Ordering::Relaxed),
            6
        );
        assert_eq!(metrics.status_2xx.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.status_4xx.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.status_5xx.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.transport_errors.load(Ordering::Relaxed), 1);
        for (name, snapshot) in CLASS_NAMES.into_iter().zip(delta) {
            let report = format_class(name, snapshot);
            assert!(
                !report.contains("secret")
                    && !report.contains("container")
                    && !report.contains("object")
            );
        }
    }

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
