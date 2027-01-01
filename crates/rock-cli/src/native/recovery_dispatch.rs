//! Charge below the object_store retry loop, including paginated lists and SlateDB background I/O.
use async_trait::async_trait;
use http_body_util::{BodyExt, Limited};
use object_store::{
    ObjectStore,
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpResponseBody, HttpService,
    },
};
use serde::Deserialize;
use slatedb_common::retry::NonRetryable;
use std::{
    collections::HashMap,
    fmt::Debug,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

// Match the Silo proxy's per-request and per-response ceilings.
pub(super) const BODY_BYTES: usize = 2 << 20;
const S3_LIST_NS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
type ListScope = [u8; 32];
type ListToken = [u8; 32];
type SequencedRevisions = HashMap<String, u64>;
pub(super) type RevisionWitnesses = Arc<Mutex<SequencedRevisions>>;

#[derive(Debug, Default)]
struct ListHistory {
    transitions: HashMap<ListToken, Option<ListToken>>,
    revisions: SequencedRevisions,
    witnesses: Option<SequencedRevisions>,
}

// shortcut: one same-scope list per execution context; upgrade if a caller polls concurrent list streams.
type ListPages = HashMap<(ListScope, Option<tokio::task::Id>), ListHistory>;

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct AttemptId(pub u64);

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub(super) struct BudgetPoolObs {
    pub budget_id: usize,
    pub control: bool,
    pub calls: usize,
    pub put_objects: u64,
    pub put_bytes: u64,
    pub attempts: u64,
    pub dispatched_objects: u64,
    pub dispatched_bytes: u64,
    pub confirmed_objects: u64,
    pub confirmed_bytes: u64,
    pub append_state: String,
    pub cleanup_manifest_allowed: bool,
    pub cleanup_manifest_puts: u8,
    pub cleanup_gc_manifest_puts: u8,
    pub cleanup_gc_compactions_puts: u8,
    pub ordinary_spent: u64,
    pub ordinary_ids: u64,
    pub successor_puts: u64,
    pub remaining_ids: u64,
    pub startup_complete: bool,
    pub work_denied: bool,
    pub control_denied: bool,
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[allow(clippy::too_many_arguments)]
pub(super) trait Witness: Debug + Send + Sync {
    fn begin_put_attempt(
        &self,
        path: &str,
        bytes: u64,
        opts: &object_store::PutOptions,
        payload: &object_store::PutPayload,
    ) -> Option<u64>;
    fn record_put_precheck_refusal(&self, attempt_id: u64, path: &str, bytes: u64, reason: &str);
    fn record_put_charge_decision(
        &self,
        attempt_id: u64,
        control: bool,
        path: &str,
        bytes: u64,
        accepted: bool,
        already_denied: bool,
        before: BudgetPoolObs,
        after: BudgetPoolObs,
    );
    fn record_put_forward(&self, attempt_id: u64, path: &str, bytes: u64);
    fn record_put_confirm(
        &self,
        attempt_id: u64,
        budget_id: usize,
        control: bool,
        bytes: u64,
        before_objects: u64,
        before_bytes: u64,
        after_objects: u64,
        after_bytes: u64,
        denied: bool,
    );
    fn record_put_terminal(&self, attempt_id: u64, ok: bool, error_class: Option<&str>);
    fn record_read_list_denial(&self, op: &str, path: Option<&str>, reason: &str);
    fn record_delete_admission(&self, path: &str, allowed: bool, reason: Option<&str>);
    fn record_version_reserved(
        &self,
        before: usize,
        delta: usize,
        after: usize,
        accepted: bool,
        error: Option<&str>,
    );
    fn after_version_reserved_abort(&self, _before: usize, _delta: usize, _after: usize) -> bool {
        false
    }
    fn record_version_submitted(&self, expected_seq: Option<u64>);
    fn record_version_handle(
        &self,
        expected_seq: Option<u64>,
        handle_seq: Option<u64>,
        error: Option<&str>,
    );
    fn record_version_durable(&self, seq: u64, error: Option<&str>);
    fn record_version_caller_outcome(&self, seq: u64, ok: bool, error: Option<&str>);
}

pub(super) trait Charge: Debug + Send + Sync {
    fn charge(&self, put: Option<(&str, u64)>) -> bool;
    fn confirmed(&self, bytes: u64);
    fn deny(&self);
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    fn charge_witnessed(
        &self,
        put: Option<(&str, u64)>,
        _attempt_id: u64,
        _witness: &dyn Witness,
    ) -> bool {
        self.charge(put)
    }
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    fn confirmed_witnessed(&self, bytes: u64, _attempt_id: u64, _witness: &dyn Witness) {
        self.confirmed(bytes);
    }
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
tokio::task_local! {
    // Exercise preparation and both writer paths without HTTP or a live bucket.
    pub(super) static MEMORY: Arc<dyn ObjectStore>;
    pub(super) static WITNESS: Arc<dyn Witness>;
}

pub(super) fn store(
    port: u16,
    bucket: &str,
    path: &str,
    charge: Arc<dyn Charge>,
    latest_revisions: RevisionWitnesses,
) -> super::Outcome<Arc<dyn ObjectStore>> {
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    if port == 0
        && let Ok(store) = MEMORY.try_with(Arc::clone)
    {
        let witness = WITNESS.try_with(Arc::clone).ok();
        return Ok(Arc::new(memory::Charged(store, charge, witness)));
    }
    // A redirect or transport retry below the connector would bypass admission.
    let client = reqwest::Client::builder()
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(12))
        .build()
        .map_err(|_| "Silo transport configuration failed")?;
    let store = crate::silo_builder(port, bucket, 1)?
        .with_http_connector(Dispatch {
            inner: HttpClient::new(client),
            authority: format!("127.0.0.1:{port}"),
            bucket: format!("/{bucket}"),
            path: path.to_owned(),
            charge,
            list_pages: Arc::default(),
            latest_revisions,
        })
        .build()
        .map_err(|_| "Silo object-store configuration failed")?;
    Ok(Arc::new(store))
}

#[derive(Clone, Debug)]
struct Dispatch {
    inner: HttpClient,
    authority: String,
    bucket: String,
    path: String,
    charge: Arc<dyn Charge>,
    list_pages: Arc<Mutex<ListPages>>,
    latest_revisions: RevisionWitnesses,
}

impl HttpConnector for Dispatch {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

fn refused() -> HttpError {
    HttpError::new(
        HttpErrorKind::InvalidRequest,
        NonRetryable(Box::new(io::Error::other("Silo dispatch refused"))),
    )
}

fn denied(charge: &dyn Charge) -> HttpError {
    charge.deny();
    refused()
}

fn limited(body: HttpResponseBody, charge: Arc<dyn Charge>) -> HttpResponseBody {
    HttpResponseBody::new(Limited::new(body, BODY_BYTES).map_err(move |error| {
        match error.downcast::<HttpError>() {
            Ok(error) => *error,
            Err(_) => denied(charge.as_ref()),
        }
    }))
}

#[derive(Debug)]
enum RequestClass<'a> {
    Other {
        key: Option<&'a str>,
        put: Option<(&'a str, u64)>,
    },
    List {
        scope: [u8; 32],
        token: Option<String>,
        prefix: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListContent {
    key: String,
    size: u64,
    last_modified: chrono::DateTime<chrono::Utc>,
    #[serde(rename = "ETag")]
    e_tag: Option<String>,
}

#[derive(Deserialize)]
struct ListPage {
    #[serde(rename = "IsTruncated")]
    truncated: bool,
    #[serde(rename = "KeyCount")]
    key_count: u64,
    #[serde(rename = "Contents", default)]
    contents: Vec<ListContent>,
    #[serde(rename = "CommonPrefixes", default)]
    common_prefixes: Vec<serde::de::IgnoredAny>,
    #[serde(rename = "NextContinuationToken")]
    next_token: Option<String>,
}

fn has_single_list_document(body: &[u8]) -> bool {
    use quick_xml::events::Event;
    use quick_xml::name::ResolveResult;

    let mut reader = quick_xml::reader::NsReader::from_reader(body);
    let mut depth = 0usize;
    let mut root_seen = false;
    loop {
        match reader.read_resolved_event() {
            Ok((namespace, Event::Start(element))) => {
                if !matches!(namespace, ResolveResult::Bound(value) if value.as_ref() == S3_LIST_NS)
                {
                    return false;
                }
                if depth == 0 {
                    if root_seen || element.name().local_name().as_ref() != "ListBucketResult" {
                        return false;
                    }
                    root_seen = true;
                }
                let Some(next) = depth.checked_add(1) else {
                    return false;
                };
                depth = next;
            }
            Ok((namespace, Event::Empty(element))) => {
                if !matches!(namespace, ResolveResult::Bound(value) if value.as_ref() == S3_LIST_NS)
                {
                    return false;
                }
                if depth == 0 {
                    if root_seen || element.name().local_name().as_ref() != "ListBucketResult" {
                        return false;
                    }
                    root_seen = true;
                }
            }
            Ok((_, Event::End(_))) => {
                let Some(next) = depth.checked_sub(1) else {
                    return false;
                };
                depth = next;
            }
            Ok((_, Event::Text(text))) if depth == 0 => {
                if !text.as_ref().chars().all(char::is_whitespace) {
                    return false;
                }
            }
            Ok((_, Event::CData(_))) if depth == 0 => return false,
            Ok((_, Event::DocType(_))) if root_seen => return false,
            Ok((_, Event::Eof)) => return root_seen && depth == 0,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
}

fn digest(value: &str) -> [u8; 32] {
    ring::digest::digest(&ring::digest::SHA256, value.as_bytes())
        .as_ref()
        .try_into()
        .expect("SHA-256 digest length")
}

impl Dispatch {
    fn classify<'a>(&self, request: &'a HttpRequest) -> Result<RequestClass<'a>, HttpError> {
        let reject = || denied(self.charge.as_ref());
        let uri = request.uri();
        let headers = request.headers();
        let len = request.body().content_length();
        if uri.scheme_str() != Some("http")
            || uri.authority().map(|a| a.as_str()) != Some(&self.authority)
            || headers.contains_key("x-amz-copy-source")
            || headers.contains_key("transfer-encoding")
            || len > BODY_BYTES
        {
            return Err(reject());
        }
        let suffix = uri.path().strip_prefix(&self.bucket).ok_or_else(reject)?;
        let method = request.method().as_str();
        if let Some(query) = uri.query() {
            let list = method == "GET" && len == 0 && query.split('&').any(|q| q == "list-type=2");
            let delete = method == "POST"
                && query == "delete"
                && headers
                    .get("content-type")
                    .is_some_and(|v| v == "application/xml");
            return if suffix.is_empty() && list {
                let mut scope = uri.path().to_owned();
                let mut list_scope = form_urlencoded::Serializer::new(String::new());
                let mut token = None;
                let mut prefix = None;
                for (key, value) in form_urlencoded::parse(query.as_bytes()) {
                    if key == "continuation-token" {
                        if token.replace(value.into_owned()).is_some() {
                            return Err(reject());
                        }
                    } else if key == "prefix" {
                        if prefix.replace(value.into_owned()).is_some() {
                            return Err(reject());
                        }
                        list_scope.append_pair(&key, prefix.as_deref().unwrap_or_default());
                    } else {
                        list_scope.append_pair(&key, &value);
                    }
                }
                scope.push('?');
                scope.push_str(&list_scope.finish());
                Ok(RequestClass::List {
                    scope: digest(&scope),
                    token,
                    prefix,
                })
            } else if suffix.is_empty() && delete {
                Ok(RequestClass::Other {
                    key: None,
                    put: None,
                })
            } else {
                Err(reject())
            };
        }
        // Only literal SlateDB keys. No escaping or normalization below admission.
        let key = suffix.strip_prefix('/').ok_or_else(reject)?;
        if key.split('/').any(|part| matches!(part, "" | "." | ".."))
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_./".contains(&b))
        {
            return Err(reject());
        }
        match method {
            "GET" | "HEAD" | "DELETE" if len == 0 => Ok(RequestClass::Other {
                key: Some(key),
                put: None,
            }),
            "PUT" => {
                let mut lengths = headers.get_all("content-length").iter();
                let declared = lengths
                    .next()
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse().ok());
                if declared != Some(len) || lengths.next().is_some() {
                    return Err(reject());
                }
                Ok(RequestClass::Other {
                    key: Some(key),
                    put: Some((key, u64::try_from(len).map_err(|_| reject())?)),
                })
            }
            _ => Err(reject()),
        }
    }

    fn validate_list(
        &self,
        body: &[u8],
        token: Option<&str>,
        prefix: Option<&str>,
        scope: ListScope,
    ) -> bool {
        if !has_single_list_document(body) {
            return false;
        }
        let Ok(page) = quick_xml::de::from_reader::<_, ListPage>(body) else {
            return false;
        };
        if !page.common_prefixes.is_empty() {
            return false;
        }
        if page.contents.iter().any(|entry| {
            let _ = (&entry.size, &entry.last_modified, &entry.e_tag);
            object_store::path::Path::parse(&entry.key).is_err()
        }) {
            return false;
        }
        let Ok(entries) = u64::try_from(page.contents.len()) else {
            return false;
        };
        if entries != page.key_count {
            return false;
        }
        let next = page.next_token.filter(|value| !value.is_empty());
        if page.truncated != next.is_some()
            || next.as_deref().is_some_and(|next| token == Some(next))
        {
            return false;
        }
        let walk = (scope, tokio::task::try_id());
        let Ok(mut pages) = self.list_pages.lock() else {
            return false;
        };
        let history = pages.entry(walk).or_default();
        let Some(witnesses) = history.witnesses.as_ref() else {
            return false;
        };
        if let Some(token) = token {
            let incoming = digest(token);
            let outgoing = next.as_deref().map(digest);
            if let Some(previous) = history.transitions.get(&incoming) {
                return previous == &outgoing;
            }
            let mut cursor = outgoing;
            while let Some(current) = cursor {
                if current == incoming {
                    return false;
                }
                cursor = history.transitions.get(&current).copied().flatten();
            }
            history.transitions.insert(incoming, outgoing);
        }
        for entry in &page.contents {
            if let Some((namespace, revision)) = sequenced_revision(&entry.key, &self.path) {
                history
                    .revisions
                    .entry(namespace.to_owned())
                    .and_modify(|highest| *highest = (*highest).max(revision))
                    .or_insert(revision);
            }
        }
        if !page.truncated {
            let Ok(mut latest) = self.latest_revisions.lock() else {
                return false;
            };
            for (namespace, witnessed) in witnesses {
                if prefix.is_none_or(|prefix| namespace_in_prefix(namespace, prefix))
                    && history
                        .revisions
                        .get(namespace)
                        .is_none_or(|listed| listed < witnessed)
                {
                    return false;
                }
            }
            for (namespace, revision) in &history.revisions {
                latest
                    .entry(namespace.clone())
                    .and_modify(|highest| *highest = (*highest).max(*revision))
                    .or_insert(*revision);
            }
            pages.remove(&walk);
        }
        true
    }

    fn remember_revision(&self, key: &str) -> bool {
        let Some((namespace, revision)) = sequenced_revision(key, &self.path) else {
            return true;
        };
        let Ok(mut latest) = self.latest_revisions.lock() else {
            return false;
        };
        latest
            .entry(namespace.to_owned())
            .and_modify(|highest| *highest = (*highest).max(revision))
            .or_insert(revision);
        true
    }
}

fn sequenced_revision<'a>(key: &'a str, root: &str) -> Option<(&'a str, u64)> {
    let (namespace, filename) = key.rsplit_once('/')?;
    let (revision, suffix) = filename.split_once('.')?;
    let relative = namespace.strip_prefix(root)?.strip_prefix('/')?;
    if revision.len() != 20
        || !matches!(
            (relative, suffix),
            ("manifest", "manifest") | ("compactions", "compactions")
        )
    {
        return None;
    }
    Some((namespace, revision.parse().ok()?))
}

fn namespace_in_prefix(namespace: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    prefix.is_empty()
        || namespace == prefix
        || namespace
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

#[async_trait]
impl HttpService for Dispatch {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let class = self.classify(&request)?;
        let (key, put, list) = match class {
            RequestClass::Other { key, put } => (key, put, None),
            RequestClass::List {
                scope,
                token,
                prefix,
            } => (None, None, Some((scope, token, prefix))),
        };
        let list_task_id = list.as_ref().map(|_| tokio::task::try_id());
        let observe_key = key
            .filter(|_| matches!(request.method().as_str(), "GET" | "HEAD" | "PUT"))
            .map(str::to_owned);
        if !self.charge.charge(put) {
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            {
                let class = match put.and_then(|(k, _)| k.split('/').nth(2)) {
                    Some("wal") => "wal",
                    Some("manifest") => "manifest",
                    Some("compacted") => "compacted",
                    Some("compactions") => "compactions",
                    Some("gc") => "gc",
                    Some(_) => "other",
                    None => "non-put",
                };
                eprintln!(
                    "BUDGET_DENIED method={} bytes={} class={class}",
                    request.method(),
                    put.map_or(0, |(_, n)| n),
                );
            }
            return Err(refused());
        }
        if let Some((scope, None, _)) = &list {
            let witnesses = self
                .latest_revisions
                .lock()
                .map_err(|_| denied(self.charge.as_ref()))?
                .clone();
            // Overlapping GETs have no order relative to this listing.
            let history = ListHistory {
                witnesses: Some(witnesses),
                ..ListHistory::default()
            };
            self.list_pages
                .lock()
                .map_err(|_| denied(self.charge.as_ref()))?
                .insert((*scope, list_task_id.flatten()), history);
        }
        let put_bytes = put.map(|(_, n)| n);
        // Errors and cancellation never refund an attempt or confirm a write.
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        let deleting = matches!(request.method().as_str(), "DELETE" | "POST");
        let response = self.inner.execute(request).await.map_err(|error| {
            if list.is_some() {
                denied(self.charge.as_ref())
            } else {
                error
            }
        })?;
        // A 206 can contain valid XML for only part of the requested inventory.
        if list.is_some() && response.status().as_u16() != 200 {
            return Err(denied(self.charge.as_ref()));
        }
        let successful = response.status().is_success();
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if deleting && response.status().is_success() {
            super::hit("reclaim").map_err(|_| denied(self.charge.as_ref()))?;
        }
        let charge = self.charge.clone();
        if let Some(length) = response.headers().get("content-length")
            && length
                .to_str()
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .is_none_or(|n| n > BODY_BYTES)
        {
            return Err(denied(charge.as_ref()));
        }
        if let Some(bytes) = put_bytes
            && response.status().is_success()
        {
            charge.confirmed(bytes);
        }
        let body = match list {
            Some((scope, token, prefix)) => {
                let (parts, body) = response.into_parts();
                let bytes = limited(body, charge)
                    .bytes()
                    .await
                    .map_err(|_| denied(self.charge.as_ref()))?;
                if !self.validate_list(&bytes, token.as_deref(), prefix.as_deref(), scope) {
                    return Err(denied(self.charge.as_ref()));
                }
                return Ok(HttpResponse::from_parts(parts, bytes.into()));
            }
            _ => response.map(|body| limited(body, charge)),
        };
        if successful && observe_key.is_some_and(|key| !self.remember_revision(&key)) {
            return Err(denied(self.charge.as_ref()));
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{FutureExt, TryStreamExt};
    use object_store::{ObjectStoreExt, PutMode, PutOptions, path::Path};
    use slatedb_common::retry::should_retry;
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    const WAL: &str = "ms110-v3/test/wal/00000000000000000001.sst";

    #[derive(Debug, Default)]
    struct Ledger {
        attempts: Mutex<Vec<Option<(String, u64)>>>,
        confirmed: Mutex<Vec<u64>>,
        denied: AtomicBool,
    }

    impl Charge for Ledger {
        fn charge(&self, put: Option<(&str, u64)>) -> bool {
            if self.denied.load(Ordering::SeqCst) {
                return false;
            }
            self.attempts
                .lock()
                .unwrap()
                .push(put.map(|(key, n)| (key.to_owned(), n)));
            true
        }

        fn confirmed(&self, bytes: u64) {
            self.confirmed.lock().unwrap().push(bytes);
        }

        fn deny(&self) {
            self.denied.store(true, Ordering::SeqCst);
        }
    }

    #[derive(Clone, Debug)]
    enum Reply {
        Status(u16),
        Pending,
        Lost,
        LostBody,
        Oversized,
        OversizedChunked,
        OversizedHeader,
        Exact,
        Object(String),
        Xml(String),
        Chunked(String),
    }
    use Reply::*;

    #[derive(Debug)]
    struct Script {
        calls: Arc<AtomicUsize>,
        replies: Arc<[Reply]>,
        requests: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl HttpService for Script {
        async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
            let reply = &self.replies[self.calls.fetch_add(1, Ordering::SeqCst)];
            self.requests
                .lock()
                .unwrap()
                .push(format!("{} {}", req.method(), req.uri()));
            let body: HttpResponseBody = match reply {
                Pending => return std::future::pending().await,
                Lost => {
                    return Err(HttpError::new(
                        HttpErrorKind::Interrupted,
                        io::Error::other("lost reply"),
                    ));
                }
                LostBody => {
                    use http_body::Frame;
                    use http_body_util::StreamBody;

                    let frames = futures_util::stream::iter([
                        Ok::<_, HttpError>(Frame::data(bytes::Bytes::from_static(b"<List"))),
                        Err(HttpError::new(
                            HttpErrorKind::Interrupted,
                            io::Error::other("lost list body"),
                        )),
                    ]);
                    HttpResponseBody::new(StreamBody::new(frames))
                }
                Oversized => vec![0; BODY_BYTES + 1].into(),
                OversizedChunked => {
                    use http_body::Frame;
                    use http_body_util::StreamBody;

                    let frames = futures_util::stream::iter((0..=BODY_BYTES / 1024).map(|_| {
                        Ok::<_, HttpError>(Frame::data(bytes::Bytes::from(vec![0; 1024])))
                    }));
                    HttpResponseBody::new(StreamBody::new(frames))
                }
                Exact => vec![0; BODY_BYTES].into(),
                Object(body) => body.clone().into(),
                Xml(xml) => xml.clone().into(),
                Chunked(xml) => {
                    use http_body::Frame;
                    use http_body_util::StreamBody;

                    let chunks = xml
                        .as_bytes()
                        .chunks(7)
                        .map(bytes::Bytes::copy_from_slice)
                        .collect::<Vec<_>>();
                    let frames = futures_util::stream::iter(
                        chunks
                            .into_iter()
                            .map(|bytes| Ok::<_, HttpError>(Frame::data(bytes))),
                    );
                    HttpResponseBody::new(StreamBody::new(frames))
                }
                _ if req.method() == "POST" => {
                    format!("<DeleteResult><Deleted><Key>{WAL}</Key></Deleted></DeleteResult>")
                        .into()
                }
                _ if req.method() == "GET" => {
                    let page = if req.uri().query().unwrap().contains("continuation-token=") {
                        "<KeyCount>0</KeyCount><IsTruncated>false</IsTruncated>"
                    } else {
                        "<KeyCount>0</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken>"
                    };
                    format!(
                        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{page}</ListBucketResult>"
                    )
                    .into()
                }
                _ => Vec::new().into(),
            };
            let mut response = HttpResponse::new(body);
            if let Status(code) = reply {
                *response.status_mut() = (*code).try_into().unwrap();
            }
            if matches!(reply, OversizedHeader) {
                response
                    .headers_mut()
                    .insert("content-length", (BODY_BYTES + 1).into());
            }
            if let Object(body) = reply {
                response
                    .headers_mut()
                    .insert("content-length", body.len().into());
            }
            response
                .headers_mut()
                .insert("etag", "\"etag\"".parse().unwrap());
            Ok(response)
        }
    }

    fn fixture(replies: &[Reply]) -> (Dispatch, Arc<Ledger>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let charge = Arc::new(Ledger::default());
        let client = Dispatch {
            inner: HttpClient::new(Script {
                calls: calls.clone(),
                replies: replies.to_vec().into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: charge.clone(),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        (client, charge, calls)
    }

    fn scripted_store(replies: &[Reply]) -> (impl ObjectStore, Arc<Ledger>, Arc<AtomicUsize>) {
        let (client, charge, calls) = fixture(replies);
        let store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();
        (store, charge, calls)
    }

    #[derive(Debug)]
    struct MeteredBudget {
        budget: super::super::recovery_budget::Budget,
        attempts: AtomicUsize,
    }

    impl Charge for MeteredBudget {
        fn charge(&self, put: Option<(&str, u64)>) -> bool {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Charge::charge(&self.budget, put)
        }

        fn confirmed(&self, bytes: u64) {
            Charge::confirmed(&self.budget, bytes);
        }

        fn deny(&self) {
            Charge::deny(&self.budget);
        }
    }

    fn list_page(entries: &[(String, u64)], truncated: bool, token: Option<&str>) -> String {
        let contents = entries
            .iter()
            .map(|(key, bytes)| {
                format!(
                    "<Contents><Key>{key}</Key><LastModified>2027-01-01T00:00:00.000Z</LastModified><ETag>&quot;etag&quot;</ETag><Size>{bytes}</Size></Contents>"
                )
            })
            .collect::<String>();
        let token = token.map_or_else(String::new, |token| {
            format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                token.replace('&', "&amp;")
            )
        });
        format!(
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><KeyCount>{}</KeyCount><IsTruncated>{truncated}</IsTruncated>{token}{contents}</ListBucketResult>",
            entries.len()
        )
    }

    async fn cleanup_decision(
        known_objects: usize,
        visible: &[(String, u64)],
        final_truncated: bool,
    ) -> (
        Result<super::super::recovery_budget::Cost, String>,
        Result<(), String>,
        Vec<String>,
        usize,
        usize,
    ) {
        use super::super::recovery_budget::{Budget, LOW_DRAIN_TAIL};

        const PATH: &str = "ms147-v1/test";
        const FIRST_TOKEN: &str = "opaque+/&one";
        const SECOND_TOKEN: &str = "opaque+/&two";
        let pages = [
            list_page(&visible[..1000], true, Some(FIRST_TOKEN)),
            list_page(&visible[1000..2000], true, Some(SECOND_TOKEN)),
            list_page(&visible[2000..], final_truncated, None),
        ];
        let calls = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let budget = Budget::new(PATH);
        let charge = Arc::new(MeteredBudget {
            budget: budget.clone(),
            attempts: AtomicUsize::new(0),
        });
        let client = Dispatch {
            inner: HttpClient::new(Script {
                calls: calls.clone(),
                replies: pages.into_iter().map(Xml).collect::<Vec<_>>().into(),
                requests: requests.clone(),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: charge.clone(),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();
        let inventory = super::super::db::inventory_cost_for_test(&store, PATH)
            .await
            .map_err(|error| error.to_string());
        let decision = match &inventory {
            Ok(inventory) => budget
                .cleanup_stage(
                    *inventory,
                    LOW_DRAIN_TAIL,
                    66,
                    true,
                    0,
                    false,
                    false,
                    false,
                    super::super::recovery_tail::Continuation::Low,
                    LOW_DRAIN_TAIL,
                )
                .map_err(|error| error.to_string()),
            Err(error) => Err(error.clone()),
        };
        println!(
            "MS153_DECISION known={known_objects} inventory={:?} listed_pages={} charged_attempts={} cleanup={}",
            inventory,
            calls.load(Ordering::SeqCst),
            charge.attempts.load(Ordering::SeqCst),
            if decision.is_ok() {
                "granted"
            } else {
                "refused"
            },
        );
        (
            inventory,
            decision,
            requests.lock().unwrap().clone(),
            calls.load(Ordering::SeqCst),
            charge.attempts.load(Ordering::SeqCst),
        )
    }

    #[tokio::test]
    async fn contradictory_list_cannot_authorize_the_cleanup_boundary() {
        use super::super::recovery_budget::Cost;

        let complete: Vec<_> = (0..2_556)
            .map(|id| (format!("ms147-v1/test/compacted/{id:026X}.sst"), 1))
            .collect();
        let (small_inventory, small, small_requests, small_pages, small_charges) =
            cleanup_decision(2_555, &complete[..2_555], false).await;
        assert_eq!(
            small_inventory,
            Ok(Cost {
                objects: 2_555,
                bytes: 2_555
            })
        );
        assert!(small.is_ok());
        assert_eq!(small_pages, 3);
        assert_eq!(small_charges, small_pages);

        let (full_inventory, full, full_requests, full_pages, full_charges) =
            cleanup_decision(2_556, &complete, false).await;
        assert_eq!(
            full_inventory,
            Ok(Cost {
                objects: 2_556,
                bytes: 2_556
            })
        );
        assert_eq!(
            full.as_ref().err().map(String::as_str),
            Some("recovery reserve")
        );
        assert_eq!(full_pages, 3);
        assert_eq!(full_charges, full_pages);

        let (short_inventory, short, short_requests, short_pages, short_charges) =
            cleanup_decision(2_556, &complete[..2_555], true).await;
        assert!(short_inventory.is_err());
        assert_eq!(
            short.as_ref().err().map(|error| error.as_str()),
            short_inventory.as_ref().err().map(String::as_str)
        );
        assert_eq!(short_pages, 3, "the SDK must not synthesize another page");
        assert_eq!(short_charges, short_pages);

        let token1 = "continuation-token=opaque%2B%2F%26one";
        let token2 = "continuation-token=opaque%2B%2F%26two";
        for requests in [&small_requests, &full_requests, &short_requests] {
            assert_eq!(requests.len(), 3);
            assert!(requests[0].starts_with("GET http://127.0.0.1:9000/test?"));
            assert!(
                requests[1].contains(token1),
                "first token: {:?}",
                requests[1]
            );
            assert!(
                requests[2].contains(token2),
                "second token: {:?}",
                requests[2]
            );
        }
        assert!(
            short.is_err(),
            "known 2,556-object inventory ended normally at 2,555 and cleanup was granted"
        );
    }

    #[tokio::test]
    #[ignore = "requires the pinned local Silo fixture"]
    async fn pinned_silo_list_metadata_passes_the_budgeted_connector() {
        use super::super::recovery_budget::Budget;
        use std::collections::BTreeSet;

        let port = std::env::var("ROCKSTREAM_SILO_PORT")
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let bucket = std::env::var("ROCKSTREAM_SILO_BUCKET").unwrap();
        let path = "ms147-v1/list-contract";
        let charge = Arc::new(MeteredBudget {
            budget: Budget::new(path),
            attempts: AtomicUsize::new(0),
        });
        let store = super::store(port, &bucket, path, charge.clone(), Arc::default()).unwrap();
        let entries = store.list(None).try_collect::<Vec<_>>().await.unwrap();
        let actual = entries
            .iter()
            .map(|entry| entry.location.to_string())
            .collect::<BTreeSet<_>>();
        let expected = (0..1_001)
            .map(|object_id| format!("{path}/compacted/{object_id:026X}.sst"))
            .collect::<BTreeSet<_>>();

        assert_eq!(
            entries.len(),
            expected.len(),
            "duplicate Silo listing entry"
        );
        assert_eq!(actual, expected);
        assert!(entries.iter().all(|entry| entry.size == 1));
        assert_eq!(charge.attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn successful_list_pages_require_consistent_metadata() {
        let invalid = [
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><IsTruncated>false</IsTruncated></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>true</IsTruncated></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated><NextContinuationToken>stale</NextContinuationToken></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated><IsTruncated>true</IsTruncated></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>sometimes</IsTruncated></ListBucketResult>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>hidden/</Prefix></CommonPrefixes></ListBucketResult>"),
            format!("<WrongRoot xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></WrongRoot>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult><Another/>"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>trailing text"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\">"),
            format!("<ListBucketResult xmlns=\"{S3_LIST_NS}\"><KeyCount xmlns=\"urn:not-s3\">0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"),
            "<ListBucketResult><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>".into(),
            "<ListBucketResult xmlns=\"urn:not-s3\"><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>".into(),
        ];
        for page in invalid {
            let replies = [Xml(page.clone())];
            let (store, charge, calls) = scripted_store(&replies);
            let error = store.list(None).try_next().await.unwrap_err();
            assert!(!should_retry(&error), "invalid metadata retried: {page}");
            assert!(charge.denied.load(Ordering::SeqCst), "not denied: {page}");
            assert_eq!(calls.load(Ordering::SeqCst), 1, "dispatch count: {page}");
            assert_eq!(charge.attempts.lock().unwrap().len(), 1, "charge: {page}");
        }
    }

    #[tokio::test]
    async fn list_pages_reject_nonprogress_and_multi_page_cycles() {
        let cycles = [
            vec![
                Xml(list_page(&[], true, Some("a"))),
                Xml(list_page(&[], true, Some("a"))),
            ],
            vec![
                Xml(list_page(&[], true, Some("a"))),
                Xml(list_page(&[], true, Some("b"))),
                Xml(list_page(&[], true, Some("a"))),
            ],
        ];
        for replies in cycles {
            let expected = replies.len();
            let (store, charge, calls) = scripted_store(&replies);
            let error = store.list(None).try_next().await.unwrap_err();
            assert!(!should_retry(&error));
            assert!(charge.denied.load(Ordering::SeqCst));
            assert_eq!(calls.load(Ordering::SeqCst), expected);
            assert_eq!(charge.attempts.lock().unwrap().len(), expected);
        }
    }

    #[tokio::test]
    async fn independent_list_walks_do_not_share_continuation_history() {
        let replies = [
            Xml(list_page(&[], true, Some("a"))),
            Xml(list_page(&[], false, None)),
            Xml(list_page(&[], true, Some("a"))),
            Xml(list_page(&[], true, Some("b"))),
            Xml(list_page(&[], false, None)),
        ];
        let (client, _, calls) = fixture(&replies);
        let store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();
        assert!(
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .list(None)
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn valid_chunked_list_and_chunked_response_limit_are_enforced() {
        let object = (
            "ms110-v3/test/compacted/00000000000000000000000001.sst".into(),
            1,
        );
        let replies = [Chunked(list_page(&[object], false, None))];
        let (store, _, calls) = scripted_store(&replies);
        let listed = store.list(None).try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let replies = [OversizedChunked];
        let (store, charge, calls) = scripted_store(&replies);
        let error = store.list(None).try_next().await.unwrap_err();
        assert!(!should_retry(&error));
        assert!(charge.denied.load(Ordering::SeqCst));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(charge.attempts.lock().unwrap().len(), 1);
    }

    async fn assert_failed_work_pool_listing_latches_both_pools(status: u16) {
        use super::super::recovery_budget::{Budget, Cost};

        const PATH: &str = "ms147-v1/test";
        let control = Budget::new(PATH);
        let work = control
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
            .unwrap();
        let replies = if status == 206 {
            vec![Status(status), Xml(list_page(&[], false, None))]
        } else {
            vec![Status(status)]
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let work_client = Dispatch {
            inner: HttpClient::new(Script {
                calls: calls.clone(),
                replies: replies.into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(work.clone()),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let work_store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(work_client)
            .build()
            .unwrap();
        let gc_list_error = work_store.list(None).try_next().await;
        assert!(gc_list_error.is_err());
        assert!(!should_retry(gc_list_error.as_ref().unwrap_err()));
        drop(gc_list_error); // A collector may swallow this error and continue.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(control.check().is_err());
        assert!(work.check().is_err());
        let before = work.before_list().unwrap();
        assert!(work.refresh(before, Cost::default(), None).is_err());
        assert!(
            work.refresh_pending(before, Cost::default(), u64::MAX, 0, 0)
                .is_err()
        );

        let mutation_calls = Arc::new(AtomicUsize::new(0));
        let control_client = Dispatch {
            inner: HttpClient::new(Script {
                calls: mutation_calls.clone(),
                replies: Arc::from([]),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(control),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let key = "test/ms147-v1/test/manifest/00000000000000000001.manifest";
        assert!(control_client.call(request("PUT", key, 1)).await.is_err());
        assert!(
            control_client
                .call(request("DELETE", key, 0))
                .await
                .is_err()
        );
        let mut multi_delete = request("POST", "test?delete", 0);
        multi_delete
            .headers_mut()
            .insert("content-type", "application/xml".parse().unwrap());
        assert!(control_client.call(multi_delete).await.is_err());
        assert_eq!(mutation_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn failed_work_pool_listing_latches_both_pools_before_mutations_dispatch() {
        for status in [503, 206] {
            assert_failed_work_pool_listing_latches_both_pools(status).await;
        }
    }

    #[tokio::test]
    async fn witnessed_manifest_revision_rejects_before_cleanup_dispatch() {
        use super::super::recovery_budget::{Budget, Cost};

        const NAMESPACE: &str = "ms147-v1/test/manifest";
        let witness = format!("{NAMESPACE}/00000000000000000504.manifest");
        let regressed = format!("{NAMESPACE}/00000000000000000500.manifest");
        let control = Budget::new("ms147-v1/test");
        let work = control
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
            .unwrap();
        let point_calls = Arc::new(AtomicUsize::new(0));
        let list_calls = Arc::new(AtomicUsize::new(0));
        let latest_revisions = RevisionWitnesses::default();
        let point_client = Dispatch {
            inner: HttpClient::new(Script {
                calls: point_calls.clone(),
                replies: vec![Object("manifest 504".into())].into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(work.clone()),
            list_pages: Arc::default(),
            latest_revisions: latest_revisions.clone(),
        };
        let list_client = Dispatch {
            inner: HttpClient::new(Script {
                calls: list_calls.clone(),
                replies: vec![Xml(list_page(&[(regressed, 1)], false, None))].into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(work.clone()),
            list_pages: Arc::default(),
            latest_revisions,
        };
        let point_store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(point_client)
            .build()
            .unwrap();
        let list_store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(list_client.clone())
            .build()
            .unwrap();

        point_store
            .get(&Path::from(witness))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let error = list_store
            .list(Some(&Path::from(NAMESPACE)))
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();

        assert!(!should_retry(&error));
        assert!(control.check().is_err());
        assert!(work.check().is_err());
        assert_eq!(point_calls.load(Ordering::SeqCst), 1);
        assert_eq!(list_calls.load(Ordering::SeqCst), 1);
        assert!(
            list_client
                .call(request(
                    "DELETE",
                    &format!("test/{NAMESPACE}/00000000000000000500.manifest"),
                    0,
                ))
                .await
                .is_err()
        );
        assert_eq!(list_calls.load(Ordering::SeqCst), 1, "cleanup reached Silo");
    }

    #[tokio::test]
    async fn legitimate_manifest_retirement_keeps_a_newer_revision_visible() {
        const NAMESPACE: &str = "ms147-v1/test/manifest";
        let witness = format!("{NAMESPACE}/00000000000000000504.manifest");
        let successor = format!("{NAMESPACE}/00000000000000000505.manifest");
        let (store, charge, calls) = scripted_store(&[
            Object("manifest 504".into()),
            Xml(list_page(&[(successor, 1)], false, None)),
        ]);

        store
            .get(&Path::from(witness))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let listed = store
            .list(Some(&Path::from(NAMESPACE)))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(listed.len(), 1);
        assert!(!charge.denied.load(Ordering::SeqCst));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(charge.attempts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn compactions_revision_regression_refuses_but_successor_is_valid() {
        const NAMESPACE: &str = "ms147-v1/test/compactions";
        for (listed_revision, refused) in [(500, true), (505, false)] {
            let witness = format!("{NAMESPACE}/00000000000000000504.compactions");
            let listed = format!("{NAMESPACE}/{listed_revision:020}.compactions");
            let (store, charge, calls) = scripted_store(&[
                Object("compactions 504".into()),
                Xml(list_page(&[(listed, 1)], false, None)),
            ]);
            store
                .get(&Path::from(witness))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();

            let result = store
                .list(Some(&Path::from(NAMESPACE)))
                .try_collect::<Vec<_>>()
                .await;
            assert_eq!(
                result.is_err(),
                refused,
                "listed revision {listed_revision}"
            );
            assert_eq!(charge.denied.load(Ordering::SeqCst), refused);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn overlapping_listing_does_not_contradict_a_later_get_witness() {
        use tokio::sync::Notify;

        const NAMESPACE: &str = "ms147-v1/test/manifest";
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let charge = Arc::new(Ledger::default());
        let client = Dispatch {
            inner: HttpClient::new(OverlappingList {
                started: started.clone(),
                release: release.clone(),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: charge.clone(),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let store = Arc::new(
            crate::silo_builder(9000, "test", 1)
                .unwrap()
                .with_http_connector(client)
                .build()
                .unwrap(),
        );
        let listing = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .list(Some(&Path::from(NAMESPACE)))
                    .try_collect::<Vec<_>>()
                    .await
            })
        };
        started.notified().await;
        store
            .get(&Path::from(format!(
                "{NAMESPACE}/00000000000000000505.manifest"
            )))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        release.notify_one();

        let listed = listing.await.unwrap().unwrap();
        assert_eq!(listed.len(), 1);
        assert!(!charge.denied.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn concurrent_same_scope_list_walks_keep_separate_page_history() {
        let calls = Arc::new(AtomicUsize::new(0));
        let charge = Arc::new(Ledger::default());
        let client = Dispatch {
            inner: HttpClient::new(ConcurrentLists {
                starts: AtomicUsize::new(0),
                first_pages: Arc::new(tokio::sync::Barrier::new(2)),
                calls: calls.clone(),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: charge.clone(),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let store = Arc::new(
            crate::silo_builder(9000, "test", 1)
                .unwrap()
                .with_http_connector(client)
                .build()
                .unwrap(),
        );
        let first = {
            let store = store.clone();
            tokio::spawn(async move { store.list(None).try_collect::<Vec<_>>().await })
        };
        let second = tokio::spawn(async move { store.list(None).try_collect::<Vec<_>>().await });
        assert!(first.await.unwrap().unwrap().is_empty());
        assert!(second.await.unwrap().unwrap().is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(charge.attempts.lock().unwrap().len(), 4);
        assert!(!charge.denied.load(Ordering::SeqCst));
    }

    #[derive(Debug)]
    struct OverlappingList {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl HttpService for OverlappingList {
        async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let body = if request.uri().query().is_some() {
                self.started.notify_one();
                self.release.notified().await;
                list_page(
                    &[(
                        "ms147-v1/test/manifest/00000000000000000504.manifest".into(),
                        1,
                    )],
                    false,
                    None,
                )
            } else {
                "manifest 505".to_owned()
            };
            let mut response = HttpResponse::new(body.clone().into());
            response
                .headers_mut()
                .insert("content-length", body.len().into());
            Ok(response)
        }
    }

    #[derive(Debug)]
    struct ConcurrentLists {
        starts: AtomicUsize,
        first_pages: Arc<tokio::sync::Barrier>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl HttpService for ConcurrentLists {
        async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let query = request.uri().query().unwrap_or_default();
            let token = form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == "continuation-token")
                .map(|(_, value)| value.into_owned());
            self.calls.fetch_add(1, Ordering::SeqCst);
            let body = if token.is_some() {
                list_page(&[], false, None)
            } else {
                let start = self.starts.fetch_add(1, Ordering::SeqCst);
                self.first_pages.wait().await;
                let token = if start == 0 { "walk-a" } else { "walk-b" };
                list_page(&[], true, Some(token))
            };
            Ok(HttpResponse::new(body.into()))
        }
    }

    #[tokio::test]
    async fn invalid_control_pool_listing_prevents_activation() {
        use super::super::recovery_budget::{Budget, Cost};

        const PATH: &str = "ms147-v1/test";
        let budget = Budget::new(PATH);
        let calls = Arc::new(AtomicUsize::new(0));
        let client = Dispatch {
            inner: HttpClient::new(Script {
                calls: calls.clone(),
                replies: vec![Xml(list_page(&[], true, None))].into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(budget.clone()),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();

        assert!(store.list(None).try_next().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(budget.check().is_err());
        assert!(
            budget
                .activate(Cost::default(), 64, false, u64::MAX, 64, false)
                .is_err()
        );
    }

    #[tokio::test]
    async fn sdk_fence_retry_data_delete_and_list_charge_each_dispatch() {
        let (client, charge, calls) = fixture(&[
            Status(409),
            Status(200),
            Status(200),
            Status(200),
            Status(200),
            Status(200),
        ]);
        let store = crate::silo_builder(9000, "test", 2)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();
        let key = Path::from(WAL);
        store
            .put_opts(&key, Default::default(), PutOptions::from(PutMode::Create))
            .await
            .unwrap();
        store.put(&key, vec![1, 2, 3].into()).await.unwrap();
        store.delete(&key).await.unwrap();
        assert!(store.list(None).try_next().await.unwrap().is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert_eq!(
            *charge.attempts.lock().unwrap(),
            [
                Some((WAL.into(), 0)),
                Some((WAL.into(), 0)),
                Some((WAL.into(), 3)),
                None,
                None,
                None
            ]
        );
        assert_eq!(*charge.confirmed.lock().unwrap(), [0, 3]);
    }

    #[tokio::test]
    async fn cleanup_manifest_limit_is_enforced_at_the_dispatch_boundary() {
        use super::super::{
            recovery_budget::{Budget, Cost, LOW_DRAIN_TAIL, MAX_MANIFEST_BYTES},
            recovery_tail::Continuation::Low,
        };

        static REPLIES: [Reply; 3] = [Status(200), Status(200), Status(200)];
        let budget = Budget::new("ms110-v3/test");
        budget
            .cleanup_stage(
                Cost::default(),
                LOW_DRAIN_TAIL,
                66,
                true,
                0,
                false,
                true,
                false,
                Low,
                LOW_DRAIN_TAIL,
            )
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let client = Dispatch {
            inner: HttpClient::new(Script {
                calls: calls.clone(),
                replies: REPLIES.to_vec().into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(budget.clone()),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();
        let exact = Path::from("ms110-v3/test/manifest/00000000000000000001.manifest");
        store
            .put(
                &exact,
                vec![0; usize::try_from(MAX_MANIFEST_BYTES).unwrap()].into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("ms110-v3/test/gc/manifest.boundary"),
                vec![0; 20].into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("ms110-v3/test/gc/compactions.boundary"),
                vec![0; 20].into(),
            )
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(budget.check().is_ok());

        static OVERSIZED_REPLIES: [Reply; 1] = [Status(200)];
        let oversized_budget = Budget::new("ms110-v3/test");
        oversized_budget
            .cleanup_stage(
                Cost::default(),
                LOW_DRAIN_TAIL,
                66,
                true,
                0,
                false,
                true,
                false,
                Low,
                LOW_DRAIN_TAIL,
            )
            .unwrap();
        let oversized_calls = Arc::new(AtomicUsize::new(0));
        let oversized_client = Dispatch {
            inner: HttpClient::new(Script {
                calls: oversized_calls.clone(),
                replies: OVERSIZED_REPLIES.to_vec().into(),
                requests: Arc::new(Mutex::new(Vec::new())),
            }),
            authority: "127.0.0.1:9000".into(),
            bucket: "/test".into(),
            path: "ms147-v1/test".into(),
            charge: Arc::new(oversized_budget.clone()),
            list_pages: Arc::default(),
            latest_revisions: Arc::default(),
        };
        let oversized_store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(oversized_client)
            .build()
            .unwrap();
        assert!(
            oversized_store
                .put(
                    &Path::from("ms110-v3/test/manifest/00000000000000000002.manifest"),
                    vec![0; usize::try_from(MAX_MANIFEST_BYTES + 1).unwrap()].into()
                )
                .await
                .is_err()
        );
        assert_eq!(oversized_calls.load(Ordering::SeqCst), 0);
        assert!(oversized_budget.check().is_err());
    }

    #[tokio::test]
    async fn exhausted_grant_blocks_the_configured_transport() {
        let charge = Arc::new(Ledger::default());
        charge.deny();
        let store = store(0, "test", "ms110-v3/test", charge.clone(), Arc::default()).unwrap();
        let error = store
            .put(&Path::from(WAL), Default::default())
            .await
            .unwrap_err();
        assert!(NonRetryable::find(&error).is_some());
        assert!(charge.confirmed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sdk_copy_and_multipart_latch_without_dispatch() {
        for copy in [true, false] {
            let (client, charge, _) = fixture(&[]);
            let store = crate::silo_builder(9000, "test", 1)
                .unwrap()
                .with_http_connector(client)
                .build()
                .unwrap();
            let key = Path::from(WAL);
            let error = if copy {
                store.copy(&Path::from("source"), &key).await.unwrap_err()
            } else {
                store.put_multipart(&key).await.unwrap_err()
            };
            assert!(!should_retry(&error));
            assert!(charge.denied.load(Ordering::SeqCst));
            assert!(store.put(&key, Default::default()).await.is_err());
            assert!(charge.attempts.lock().unwrap().is_empty());
        }
    }

    fn request(method: &str, path: &str, bytes: usize) -> HttpRequest {
        let mut request = HttpRequest::new(vec![0; bytes].into());
        *request.uri_mut() = format!("http://127.0.0.1:9000/{path}").parse().unwrap();
        *request.method_mut() = method.parse().unwrap();
        request.headers_mut().insert("content-length", bytes.into());
        request
    }

    #[tokio::test]
    async fn unclassified_requests_latch_before_dispatch() {
        let mut wrong_length = request("PUT", "test/key", 1);
        wrong_length
            .headers_mut()
            .insert("content-length", 0.into());
        for request in [
            wrong_length,
            request("PUT", "other/key", 0),
            request("PUT", "test/../key", 0),
            request("PUT", "test/key%2fx", 0),
            request("PUT", "test/key?uploadId=x", 0),
            request("POST", "test/key?delete", 0),
            request("PATCH", "test/key", 0),
            request("PUT", "test/key", BODY_BYTES + 1),
        ] {
            let (client, charge, _) = fixture(&[]);
            assert!(client.call(request).await.is_err());
            assert!(charge.denied.load(Ordering::SeqCst));
            assert!(charge.attempts.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn cancellation_transport_failure_and_server_error_never_confirm() {
        let (client, charge, calls) = fixture(&[Pending, Lost, Status(503)]);
        let put = || client.call(request("PUT", "test/key", 1));
        assert!(put().now_or_never().is_none());
        assert!(put().await.is_err());
        assert_eq!(put().await.unwrap().status(), 503);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(charge.attempts.lock().unwrap().len(), 3);
        assert!(charge.confirmed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn exact_body_limit_passes_and_oversized_headers_refuse_confirmation() {
        let (client, charge, _) = fixture(&[Exact, OversizedHeader]);
        let put = || client.call(request("PUT", "test/key", BODY_BYTES));
        let body = put().await.unwrap().into_body().bytes().await.unwrap();
        assert_eq!(body.len(), 2_097_152);
        assert!(put().await.is_err());
        assert_eq!(*charge.confirmed.lock().unwrap(), [2_097_152]);
        assert!(charge.denied.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn streaming_response_overflow_latches_and_stops_slate_retries() {
        let (client, charge, _) = fixture(&[Oversized]);
        let store = crate::silo_builder(9000, "test", 1)
            .unwrap()
            .with_http_connector(client)
            .build()
            .unwrap();
        let error = store.list(None).try_next().await.unwrap_err();
        assert!(!should_retry(&error));
        assert!(charge.denied.load(Ordering::SeqCst));
        assert!(store.list(None).try_next().await.is_err());
    }

    #[tokio::test]
    async fn list_transport_and_body_failures_latch_the_budget() {
        for reply in [Lost, LostBody] {
            let (store, charge, calls) = scripted_store(&[reply]);
            let error = store.list(None).try_next().await.unwrap_err();
            assert!(!should_retry(&error));
            assert!(charge.denied.load(Ordering::SeqCst));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(charge.attempts.lock().unwrap().len(), 1);
        }
    }
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
mod memory {
    use super::*;
    use futures_util::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
        Result as StoreResult, path::Path,
    };
    // One call per operation or deletion. Live runs measure HTTP retries, framing and pagination.
    #[derive(Debug)]
    pub(super) struct Charged(
        pub Arc<dyn ObjectStore>,
        pub Arc<dyn Charge>,
        pub Option<Arc<dyn Witness>>,
    );
    fn check_call(charge: &dyn Charge) -> StoreResult<()> {
        charge
            .charge(None)
            .then_some(())
            .ok_or_else(|| object_store::Error::NotSupported {
                source: "in-memory dispatch refused".into(),
            })
    }

    impl std::fmt::Display for Charged {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("charged in-memory store")
        }
    }
    #[async_trait]
    impl ObjectStore for Charged {
        async fn put_opts(
            &self,
            path: &Path,
            payload: PutPayload,
            mut opts: PutOptions,
        ) -> StoreResult<PutResult> {
            let len = u64::try_from(payload.content_length()).unwrap();

            let attempt_id = if let Some(witness) = &self.2 {
                let Some(id) = witness.begin_put_attempt(path.as_ref(), len, &opts, &payload)
                else {
                    return Err(object_store::Error::NotSupported {
                        source: "ms153a0 recorder capacity exhausted before admission".into(),
                    });
                };
                Some(id)
            } else {
                None
            };

            if payload.content_length() > BODY_BYTES {
                if let (Some(witness), Some(id)) = (&self.2, attempt_id) {
                    witness.record_put_precheck_refusal(
                        id,
                        path.as_ref(),
                        len,
                        "body_bytes_exceeded",
                    );
                    witness.record_put_terminal(id, false, Some("precheck_refusal"));
                }
                return Err(object_store::Error::NotSupported {
                    source: "in-memory dispatch refused".into(),
                });
            }
            let admitted = if let (Some(witness), Some(id)) = (&self.2, attempt_id) {
                self.1
                    .charge_witnessed(Some((path.as_ref(), len)), id, witness.as_ref())
            } else {
                self.1.charge(Some((path.as_ref(), len)))
            };
            if !admitted {
                if let (Some(witness), Some(id)) = (&self.2, attempt_id) {
                    witness.record_put_terminal(id, false, Some("budget_refusal"));
                }
                return Err(object_store::Error::NotSupported {
                    source: "in-memory dispatch refused".into(),
                });
            }
            if let (Some(witness), Some(id)) = (&self.2, attempt_id) {
                opts.extensions.insert(AttemptId(id));
                witness.record_put_forward(id, path.as_ref(), len);
            }
            let result = self.0.put_opts(path, payload, opts).await;
            if result.is_ok() {
                if let (Some(witness), Some(id)) = (&self.2, attempt_id) {
                    self.1.confirmed_witnessed(len, id, witness.as_ref());
                    witness.record_put_terminal(id, true, None);
                } else {
                    self.1.confirmed(len);
                }
            } else if let (Some(witness), Some(id)) = (&self.2, attempt_id) {
                let err_class = match result.as_ref().err() {
                    Some(object_store::Error::AlreadyExists { .. }) => "AlreadyExists",
                    Some(object_store::Error::Precondition { .. }) => "Precondition",
                    Some(object_store::Error::NotFound { .. }) => "NotFound",
                    Some(object_store::Error::NotSupported { .. }) => "NotSupported",
                    Some(_) => "Other",
                    None => "Unknown",
                };
                witness.record_put_terminal(id, false, Some(err_class));
            }
            result
        }
        async fn put_multipart_opts(
            &self,
            path: &Path,
            opts: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            panic!("unexpected multipart {path} {opts:?}");
        }
        async fn get_opts(&self, path: &Path, opts: GetOptions) -> StoreResult<GetResult> {
            if let Err(err) = check_call(self.1.as_ref()) {
                if let Some(witness) = &self.2 {
                    witness.record_read_list_denial("get", Some(path.as_ref()), "budget_refusal");
                }
                return Err(err);
            }
            let result = self.0.get_opts(path, opts).await?;
            assert!(result.range.end - result.range.start <= BODY_BYTES as u64);
            Ok(result)
        }
        fn delete_stream(
            &self,
            paths: BoxStream<'static, StoreResult<Path>>,
        ) -> BoxStream<'static, StoreResult<Path>> {
            use futures_util::TryStreamExt;
            let charge = self.1.clone();
            let witness = self.2.clone();
            self.0.delete_stream(Box::pin(paths.and_then(move |path| {
                let res = check_call(charge.as_ref());
                if let Some(w) = &witness {
                    w.record_delete_admission(
                        path.as_ref(),
                        res.is_ok(),
                        res.is_err().then_some("budget_refusal"),
                    );
                }
                std::future::ready(res.map(|()| path))
            })))
        }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
            if !self.1.charge(None) {
                if let Some(witness) = &self.2 {
                    witness.record_read_list_denial(
                        "list",
                        prefix.map(AsRef::as_ref),
                        "budget_refusal",
                    );
                }
                return Box::pin(futures_util::stream::once(async {
                    Err(object_store::Error::NotSupported {
                        source: "in-memory inventory refused".into(),
                    })
                }));
            }
            self.0.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
            if let Err(err) = check_call(self.1.as_ref()) {
                if let Some(witness) = &self.2 {
                    witness.record_read_list_denial(
                        "list_with_delimiter",
                        prefix.map(AsRef::as_ref),
                        "budget_refusal",
                    );
                }
                return Err(err);
            }
            self.0.list_with_delimiter(prefix).await
        }
        async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> StoreResult<()> {
            self.0.copy_opts(from, to, opts).await
        }
        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            opts: RenameOptions,
        ) -> StoreResult<()> {
            self.0.rename_opts(from, to, opts).await
        }
    }
}
