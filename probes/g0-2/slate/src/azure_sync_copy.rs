//! Narrow Put Blob From URL adapter for disposable G0.2; live SAS remains gated.
use crate::copy_claims::CopyClaims;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use slatedb::object_store::{
    self as os,
    azure::{AzureAuthorizer, AzureCredential},
    client::{HttpClient, HttpRequest},
    path::Path,
    signer::Url,
    ObjectStore,
};
use std::{
    fmt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Mutex;
pub(crate) const MAX_SOURCE: u64 = 256 * 1024 * 1024;

pub struct AzureSyncCopyStore {
    inner: Arc<dyn ObjectStore>,
    account: String,
    container: String,
    prefix: Path,
    client: HttpClient,
    claims: CopyClaims,
    left: Mutex<u64>,
    fatal: Arc<AtomicBool>,
    metrics: Option<Arc<crate::http_metrics::HttpMetrics>>,
}
impl fmt::Debug for AzureSyncCopyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Azure synchronous diagnostic copy")
    }
}
impl fmt::Display for AzureSyncCopyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Azure synchronous diagnostic copy")
    }
}
fn failure() -> os::Error {
    os::Error::Generic {
        store: "Azure synchronous diagnostic copy",
        source: Box::new(std::io::Error::other("copy outcome unavailable; stop run")),
    }
}
fn etag(v: &str) -> bool {
    let b = v.as_bytes();
    (3..=512).contains(&b.len())
        && b.first() == Some(&b'"')
        && b.last() == Some(&b'"')
        && b[1..b.len() - 1]
            .iter()
            .all(|x| *x == 0x21 || (0x23..=0x7e).contains(x))
}
struct PendingPut<'a> {
    fatal: &'a AtomicBool,
    definitive: bool,
}

impl Drop for PendingPut<'_> {
    fn drop(&mut self) {
        if !self.definitive {
            self.fatal.store(true, Ordering::SeqCst);
        }
    }
}

pub struct CopyConfig {
    pub account: String,
    pub container: String,
    pub run: uuid::Uuid,
    pub claims_dir: std::path::PathBuf,
    pub claim_binding: Option<(u64, u64)>,
    pub max_bytes: u64,
}
impl AzureSyncCopyStore {
    pub fn new(
        inner: Arc<dyn ObjectStore>,
        client: HttpClient,
        config: CopyConfig,
        fatal: Arc<AtomicBool>,
    ) -> std::io::Result<Self> {
        let CopyConfig {
            account,
            container,
            run,
            claims_dir,
            claim_binding,
            max_bytes,
        } = config;
        let expected = format!("rockstream-g02-{run}");
        if run.get_version_num() != 4
            || !crate::azure_target::is_authorized(&account, &container)
            || max_bytes > MAX_SOURCE
        {
            return Err(std::io::Error::other("invalid copy capability"));
        }
        Ok(Self {
            inner,
            account,
            container,
            prefix: Path::from(expected),
            client,
            claims: CopyClaims::open(&claims_dir, run, claim_binding)?,
            left: Mutex::new(max_bytes),
            fatal,
            metrics: None,
        })
    }

    pub(crate) fn with_metrics(mut self, metrics: Arc<crate::http_metrics::HttpMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }
    fn failed(&self) -> os::Error {
        self.fatal.store(true, Ordering::SeqCst);
        failure()
    }
    fn url(&self, path: &Path) -> Option<String> {
        let valid = path
            .prefix_match(&self.prefix)
            .is_some_and(|mut p| p.next().is_some())
            && path.parts().all(|part| {
                let s = part.as_ref();
                !s.is_empty()
                    && s != "."
                    && s != ".."
                    && s.bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            });
        if !valid {
            return None;
        }
        let raw = format!(
            "https://{}.blob.core.windows.net/{}/{path}",
            self.account, self.container
        );
        let parsed = Url::parse(&raw).ok()?;
        if parsed.as_str() != raw
            || parsed.path() != format!("/{}/{path}", self.container)
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return None;
        }
        Some(raw)
    }
    async fn attempt(&self, from: &Path, to: &Path, mode: os::CopyMode) -> os::Result<()> {
        // Keep the next copy from dispatching until this one has a definitive result.
        let mut left = self.left.lock().await;
        if self.fatal.load(Ordering::SeqCst) {
            return Err(failure());
        }
        let (Some(source), Some(target)) = (self.url(from), self.url(to)) else {
            return Err(self.failed());
        };
        if from == to {
            return Err(self.failed());
        }
        self.claims
            .claim(&self.account, &self.container, to.as_ref())
            .map_err(|_| self.failed())?;
        let credential = AzureCredential::SASToken(Vec::new());
        let mut head = HttpRequest::new(Vec::<u8>::new().into());
        *head.method_mut() = "HEAD".parse().unwrap();
        *head.uri_mut() = source.parse().map_err(|_| self.failed())?;
        AzureAuthorizer::new(&credential, &self.account)
            .try_authorize(&mut head)
            .map_err(|_| self.failed())?;
        let response = tokio::time::timeout(Duration::from_secs(30), self.client.execute(head))
            .await
            .map_err(|_| self.failed())?
            .map_err(|_| self.failed())?;
        if response.status().as_u16() != 200
            || ["content-length", "etag", "x-ms-blob-type"]
                .iter()
                .any(|h| response.headers().get_all(*h).iter().count() != 1)
            || response
                .headers()
                .get("x-ms-blob-type")
                .is_none_or(|h| h != "BlockBlob")
        {
            return Err(self.failed());
        }
        let size = response
            .headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty() && v.bytes().all(|c| c.is_ascii_digit()))
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v <= MAX_SOURCE)
            .ok_or_else(|| self.failed())?;
        let version = response
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .filter(|v| etag(v))
            .ok_or_else(|| self.failed())?
            .to_owned();
        *left = left.checked_sub(size).ok_or_else(|| self.failed())?;
        let mut put = HttpRequest::new(Vec::<u8>::new().into());
        *put.method_mut() = "PUT".parse().unwrap();
        *put.uri_mut() = target.parse().map_err(|_| self.failed())?;
        put.headers_mut()
            .insert("content-length", "0".parse().unwrap());
        put.headers_mut()
            .insert("x-ms-blob-type", "BlockBlob".parse().unwrap());
        put.headers_mut().insert(
            "x-ms-copy-source",
            source.parse().map_err(|_| self.failed())?,
        );
        put.headers_mut().insert(
            "x-ms-source-if-match",
            version.parse().map_err(|_| self.failed())?,
        );
        put.headers_mut()
            .insert("x-g02-internal-sync-copy", "put-from-url".parse().unwrap());
        if matches!(mode, os::CopyMode::Create) {
            put.headers_mut()
                .insert("if-none-match", "*".parse().unwrap());
        }
        AzureAuthorizer::new(&credential, &self.account)
            .try_authorize(&mut put)
            .map_err(|_| self.failed())?;
        // A dropped future can leave a dispatched PUT committed at the provider.
        let mut pending = PendingPut {
            fatal: &self.fatal,
            definitive: false,
        };
        let response = tokio::time::timeout(Duration::from_secs(30), self.client.execute(put))
            .await
            .map_err(|_| self.failed())?
            .map_err(|_| self.failed())?;
        if response.status().as_u16() == 201 {
            if let Some(metrics) = &self.metrics {
                metrics.record_copy_bytes(to.as_ref(), size);
            }
            pending.definitive = true;
            return Ok(());
        }
        // Do not misclassify a source precondition as a destination conflict.
        if matches!(mode, os::CopyMode::Create)
            && response.status().as_u16() == 412
            && response.headers().get_all("x-ms-error-code").iter().count() == 1
            && response
                .headers()
                .get("x-ms-error-code")
                .is_some_and(|v| v == "TargetConditionNotMet")
        {
            pending.definitive = true;
            return Err(os::Error::AlreadyExists {
                path: "[redacted]".into(),
                source: Box::new(std::io::Error::other("copy destination condition failed")),
            });
        }
        Err(self.failed())
    }
}
#[async_trait]
impl ObjectStore for AzureSyncCopyStore {
    async fn put_opts(
        &self,
        p: &Path,
        v: os::PutPayload,
        o: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        self.inner.put_opts(p, v, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: os::GetOptions) -> os::Result<os::GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        p: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        self.inner.delete_stream(p)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list(p)
    }
    fn list_with_offset(
        &self,
        p: Option<&Path>,
        o: &Path,
    ) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list_with_offset(p, o)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> os::Result<os::ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, o: os::CopyOptions) -> os::Result<()> {
        self.attempt(from, to, o.mode).await
    }
}

fn copy_control_settings() -> slatedb::config::Settings {
    slatedb::config::Settings {
        compactor_options: None,
        garbage_collector_options: None,
        ..slatedb::config::Settings::default()
    }
}

pub(crate) async fn prepare_copy_control(
    store: Arc<dyn ObjectStore>,
) -> Result<uuid::Uuid, Box<dyn std::error::Error>> {
    use slatedb::{
        config::{CheckpointOptions, CheckpointScope, CloseOptions},
        Db, WriteBatch,
    };
    let source = Db::builder("source", store.clone())
        .with_settings(copy_control_settings())
        .build()
        .await?;
    let mut batch = WriteBatch::new();
    batch.put("value", "checkpoint value");
    batch.put("_meta/applied_cut", "1");
    source.write(batch).await?.await_durable().await?;
    let checkpoint = source
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await?;
    let mut batch = WriteBatch::new();
    batch.put("value", "newer value");
    batch.put("_meta/applied_cut", "2");
    source.write(batch).await?.await_durable().await?;
    assert_eq!(
        source.get("value").await?.as_deref(),
        Some(b"newer value".as_slice())
    );
    assert_eq!(
        source.get("_meta/applied_cut").await?.as_deref(),
        Some(b"2".as_slice())
    );
    source
        .close_with_options(CloseOptions::default().with_flush_type(None))
        .await?;

    Ok(checkpoint.id)
}

pub(crate) async fn verify_copy_control(
    store: Arc<dyn ObjectStore>,
    checkpoint: uuid::Uuid,
) -> Result<(), Box<dyn std::error::Error>> {
    use slatedb::{
        admin::{AdminBuilder, CloneSourceSpec},
        config::CloseOptions,
        Db,
    };
    let admin = AdminBuilder::new("clone", store.clone()).build();
    admin
        .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint("source", checkpoint))
        .build()
        .await?;
    let clone = Db::builder("clone", store.clone())
        .with_settings(copy_control_settings())
        .build()
        .await?;
    assert_eq!(
        clone.get("value").await?.as_deref(),
        Some(b"checkpoint value".as_slice())
    );
    assert_eq!(
        clone.get("_meta/applied_cut").await?.as_deref(),
        Some(b"1".as_slice())
    );
    clone
        .close_with_options(CloseOptions::default().with_flush_type(None))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        http_metrics::{CountingConnector, HttpMetrics},
        mutation_journal::dispatch_cap::{CappedConnector, DispatchBudget},
        mutation_journal::{JournalConnector, MutationJournal},
        sas_auth::{SasConnector, SasToken},
    };
    use slatedb::object_store::{
        client::{ClientOptions, HttpConnector, HttpError, HttpResponse, HttpService},
        memory::InMemory,
        prefix::PrefixStore,
        ObjectStoreExt,
    };
    use std::{
        os::unix::fs::DirBuilderExt,
        sync::{atomic::AtomicUsize, Mutex},
    };
    use time::{format_description::well_known::Rfc3339, Duration as TimeDuration, OffsetDateTime};
    type Observed = Arc<Mutex<Vec<(String, bool, bool, bool)>>>;
    const RUN: &str = "05ee9f39-ef2b-4a88-b75c-942a5c8a84f6";
    const ACCOUNT: &str = crate::azure_target::ACCOUNT;
    const SIG: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    #[derive(Debug)]
    struct FakeConnector {
        calls: Arc<AtomicUsize>,
        observed: Observed,
        status: u16,
        code: Option<&'static str>,
        size: u64,
        variant: Option<&'static str>,
    }
    impl HttpConnector for FakeConnector {
        fn connect(&self, _: &ClientOptions) -> os::Result<HttpClient> {
            Ok(HttpClient::new(Fake {
                calls: self.calls.clone(),
                observed: self.observed.clone(),
                status: self.status,
                code: self.code,
                size: self.size,
                variant: self.variant,
            }))
        }
    }
    #[derive(Debug)]
    struct Fake {
        calls: Arc<AtomicUsize>,
        observed: Observed,
        status: u16,
        code: Option<&'static str>,
        size: u64,
        variant: Option<&'static str>,
    }
    #[async_trait]
    impl HttpService for Fake {
        async fn call(&self, r: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let method = r.method().as_str().to_owned();
            let sas = r.uri().query().is_some_and(|q| q.contains("sig="));
            let src = r.headers().get("x-ms-copy-source");
            let secret =
                src.is_some_and(|v| v.is_sensitive() && v.to_str().unwrap().contains("sig="));
            let create = r.headers().get("if-none-match").is_some_and(|v| v == "*");
            let exact = r
                .headers()
                .get("x-ms-source-if-match")
                .is_some_and(|v| v == "\"source\"");
            assert!(!r.headers().contains_key("x-g02-internal-sync-copy"));
            self.observed
                .lock()
                .unwrap()
                .push((method.clone(), sas, secret, create));
            let mut response = HttpResponse::new(Vec::<u8>::new().into());
            if method == "HEAD" {
                *response.status_mut() = 200.try_into().unwrap();
                response.headers_mut().insert(
                    "content-length",
                    if self.variant == Some("plus") {
                        "+3".parse().unwrap()
                    } else {
                        self.size.to_string().parse().unwrap()
                    },
                );
                response
                    .headers_mut()
                    .insert("etag", "\"source\"".parse().unwrap());
                response.headers_mut().insert(
                    "x-ms-blob-type",
                    if self.variant == Some("append") {
                        "AppendBlob".parse().unwrap()
                    } else {
                        "BlockBlob".parse().unwrap()
                    },
                );
                if self.variant == Some("duplicate-etag") {
                    response
                        .headers_mut()
                        .append("etag", "\"other\"".parse().unwrap());
                }
                if self.variant == Some("weak-etag") {
                    response
                        .headers_mut()
                        .insert("etag", "W/\"weak\"".parse().unwrap());
                }
            } else {
                assert!(exact);
                assert!(r
                    .headers()
                    .get("x-ms-blob-type")
                    .is_some_and(|v| v == "BlockBlob"));
                assert_eq!(r.body().content_length(), 0);
                if self.variant == Some("yield-before-copy-result") {
                    tokio::task::yield_now().await;
                }
                if self.variant == Some("pending-first-put") && r.uri().path().ends_with("/dest-a")
                {
                    std::future::pending::<()>().await;
                }
                *response.status_mut() = self.status.try_into().unwrap();
                if let Some(code) = self.code {
                    response
                        .headers_mut()
                        .insert("x-ms-error-code", code.parse().unwrap());
                    if self.variant == Some("duplicate-error") {
                        response
                            .headers_mut()
                            .append("x-ms-error-code", "SourceConditionNotMet".parse().unwrap());
                    }
                }
                if self.variant == Some("pending-copy-status") {
                    response
                        .headers_mut()
                        .insert("x-ms-copy-status", "pending".parse().unwrap());
                }
                if self.variant == Some("failed-copy-status") {
                    response
                        .headers_mut()
                        .insert("x-ms-copy-status", "failed".parse().unwrap());
                }
            }
            Ok(response)
        }
    }
    mod checkpoint_clone;

    fn raw_token(now: OffsetDateTime) -> String {
        let fmt = |v: OffsetDateTime| v.format(&Rfc3339).unwrap();
        let start = fmt(now - TimeDuration::minutes(1));
        let end = fmt(now + TimeDuration::hours(1));
        format!("sp=rcwdl&st={start}&se={end}&spr=https&sv=2023-11-03&sr=c&sig={SIG}%3D&skoid=4fb2d0b1-1f54-4848-8335-f3e1e0cbfa11&sktid=11812061-9aa7-4ef9-850c-1fa5c8e41983&skt={start}&ske={end}&sks=b&skv=2023-11-03")
    }
    fn token() -> SasToken {
        let now = OffsetDateTime::now_utc();
        SasToken::parse(&raw_token(now), now).unwrap()
    }
    struct Fixture {
        root: std::path::PathBuf,
        store: Arc<dyn ObjectStore>,
        base: Arc<InMemory>,
        calls: Arc<AtomicUsize>,
        observed: Observed,
        fatal: Arc<AtomicBool>,
        metrics: Arc<HttpMetrics>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
    fn fixture(status: u16, code: Option<&'static str>, size: u64, limit: u64) -> Fixture {
        fixture_variant(status, code, size, limit, None)
    }
    fn fixture_variant(
        status: u16,
        code: Option<&'static str>,
        size: u64,
        limit: u64,
        variant: Option<&'static str>,
    ) -> Fixture {
        let run = uuid::Uuid::parse_str(RUN).unwrap();
        let name = format!("rockstream-g02-{RUN}");
        let root = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("g02-sync-copy-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        for n in [RUN, "journal"] {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(root.join(n))
                .unwrap();
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let inner = Arc::new(FakeConnector {
            calls: calls.clone(),
            observed: observed.clone(),
            status,
            code,
            size,
            variant,
        });
        let token = Arc::new(token());
        let sas = SasConnector {
            inner,
            token,
            account: ACCOUNT.into(),
            container: crate::azure_target::CONTAINER.into(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        };
        let metrics = Arc::new(HttpMetrics::default());
        let counted = CountingConnector {
            inner: Arc::new(sas),
            metrics: metrics.clone(),
        };
        let capped = CappedConnector {
            inner: Arc::new(counted),
            budget: Arc::new(DispatchBudget::new(
                if variant == Some("cap-one") { 1 } else { 10 },
                1024,
                1024,
            )),
        };
        let journal = Arc::new(MutationJournal::create(&root.join("journal"), run).unwrap());
        let guarded = JournalConnector {
            inner: Arc::new(capped),
            journal,
            force_ambiguous: true,
        };
        let client = guarded.connect(&ClientOptions::default()).unwrap();
        let base = Arc::new(InMemory::new());
        let fatal = Arc::new(AtomicBool::new(false));
        let copy = AzureSyncCopyStore::new(
            base.clone(),
            client,
            CopyConfig {
                account: ACCOUNT.into(),
                container: crate::azure_target::CONTAINER.into(),
                run,
                claims_dir: root.join(RUN),
                claim_binding: None,
                max_bytes: limit,
            },
            fatal.clone(),
        )
        .unwrap();
        let store = Arc::new(PrefixStore::new(Arc::new(copy), Path::from(name)));
        Fixture {
            root,
            store,
            base,
            calls,
            observed,
            fatal,
            metrics,
        }
    }
    #[tokio::test]
    async fn exact_source_and_destination_conditions_pass_through_real_sas_stack() {
        for mode in [os::CopyMode::Overwrite, os::CopyMode::Create] {
            let f = fixture(201, None, 3, 6);
            f.store
                .copy_opts(
                    &Path::from("source"),
                    &Path::from("dest"),
                    os::CopyOptions {
                        mode,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            {
                let observed = f.observed.lock().unwrap();
                assert_eq!(
                    observed.as_slice(),
                    [
                        ("HEAD".into(), true, false, false),
                        (
                            "PUT".into(),
                            true,
                            true,
                            matches!(mode, os::CopyMode::Create)
                        )
                    ]
                );
            }
            assert!(!f.fatal.load(Ordering::SeqCst));
            let counts = f.metrics.class_snapshot();
            assert_eq!(counts[1].attempts, 1);
            assert_eq!(counts[5].attempts, 1);
            assert_eq!(counts[5].request_bytes, 0);
            assert!(f
                .store
                .copy_opts(
                    &Path::from("source"),
                    &Path::from("dest"),
                    os::CopyOptions {
                        mode,
                        ..Default::default()
                    }
                )
                .await
                .is_err());
            assert_eq!(f.calls.load(Ordering::SeqCst), 2);
            let entries = std::fs::read_dir(f.root.join("journal"))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let text = std::fs::read_to_string(entries[0].path()).unwrap();
            assert!(
                !text.contains(SIG) && !text.contains("sig=") && !text.contains("x-ms-copy-source")
            );
            assert!(text.contains("\"state\":\"ambiguous\""));
        }
    }
    #[tokio::test]
    async fn ambiguous_source_and_budget_failures_do_not_redispatch_or_delete_source() {
        for (status, code, size, limit, variant) in [
            (202, None, 3, 3, None),
            (202, None, 3, 3, Some("pending-copy-status")),
            (202, None, 3, 3, Some("failed-copy-status")),
            (412, Some("SourceConditionNotMet"), 3, 3, None),
            (201, None, 4, 3, None),
            (500, None, 3, 3, None),
        ] {
            let f = match variant {
                Some(variant) => fixture_variant(status, code, size, limit, Some(variant)),
                None => fixture(status, code, size, limit),
            };
            let src = Path::from("source");
            let dst = Path::from("dest");
            f.base
                .put(
                    &Path::from(format!("rockstream-g02-{RUN}/source")),
                    "existing".into(),
                )
                .await
                .unwrap();
            assert!(f.store.rename_if_not_exists(&src, &dst).await.is_err());
            assert!(f.fatal.load(Ordering::SeqCst));
            assert_eq!(f.metrics.copied_logical_bytes(), 0);
            let count = f.calls.load(Ordering::SeqCst);
            assert_eq!(count, if size > limit { 1 } else { 2 });
            assert!(f.store.rename_if_not_exists(&src, &dst).await.is_err());
            assert_eq!(f.calls.load(Ordering::SeqCst), count);
            assert_eq!(
                f.base
                    .get(&Path::from(format!("rockstream-g02-{RUN}/source")))
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap(),
                "existing"
            );
        }
    }
    #[tokio::test]
    async fn malformed_source_metadata_and_target_conflict_are_distinguished() {
        for variant in ["plus", "duplicate-etag", "weak-etag", "append"] {
            let f = fixture_variant(201, None, 3, 3, Some(variant));
            assert!(f
                .store
                .copy(&Path::from("source"), &Path::from("dest"))
                .await
                .is_err());
            assert_eq!(f.calls.load(Ordering::SeqCst), 1);
            assert!(f.fatal.load(Ordering::SeqCst));
        }
        let f = fixture(412, Some("TargetConditionNotMet"), 3, 3);
        let result = f
            .store
            .copy_if_not_exists(&Path::from("source"), &Path::from("dest"))
            .await;
        assert!(matches!(result, Err(os::Error::AlreadyExists { .. })));
        assert!(!f.fatal.load(Ordering::SeqCst));
        let f = fixture(412, Some("SourceConditionNotMet"), 3, 3);
        let result = f
            .store
            .copy_if_not_exists(&Path::from("source"), &Path::from("dest"))
            .await;
        assert!(matches!(result, Err(os::Error::Generic { .. })));
        assert!(f.fatal.load(Ordering::SeqCst));
        let f = fixture_variant(
            412,
            Some("TargetConditionNotMet"),
            3,
            3,
            Some("duplicate-error"),
        );
        let result = f
            .store
            .copy_if_not_exists(&Path::from("source"), &Path::from("dest"))
            .await;
        assert!(matches!(result, Err(os::Error::Generic { .. })));
        assert!(f.fatal.load(Ordering::SeqCst));
    }
    #[tokio::test]
    async fn sas_transport_rejects_forged_or_unscoped_copy_before_wire() {
        let name = format!("rockstream-g02-{RUN}");
        let container = crate::azure_target::CONTAINER;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let connector = SasConnector {
            inner: Arc::new(FakeConnector {
                calls: calls.clone(),
                observed,
                status: 201,
                code: None,
                size: 0,
                variant: None,
            }),
            token: Arc::new(token()),
            account: ACCOUNT.into(),
            container: container.into(),
            run_prefix: format!("rockstream-g02-{RUN}"),
        };
        let client = connector.connect(&ClientOptions::default()).unwrap();
        for variant in [
            "foreign-host",
            "sibling",
            "encoded",
            "existing-query",
            "bad-etag",
            "missing-marker",
            "copy-auth",
            "duplicate-blob-type",
        ] {
            let mut request = HttpRequest::new(Vec::<u8>::new().into());
            *request.method_mut() = "PUT".parse().unwrap();
            *request.uri_mut() =
                format!("https://{ACCOUNT}.blob.core.windows.net/{container}/{name}/destination")
                    .parse()
                    .unwrap();
            request
                .headers_mut()
                .insert("content-length", "0".parse().unwrap());
            request
                .headers_mut()
                .insert("x-ms-blob-type", "BlockBlob".parse().unwrap());
            request
                .headers_mut()
                .insert("x-ms-source-if-match", "\"source\"".parse().unwrap());
            if variant != "missing-marker" {
                request
                    .headers_mut()
                    .insert("x-g02-internal-sync-copy", "put-from-url".parse().unwrap());
            }
            let mut source =
                format!("https://{ACCOUNT}.blob.core.windows.net/{container}/{name}/source");
            match variant {
                "foreign-host" => source = source.replace(ACCOUNT, "otheraccount"),
                "sibling" => {
                    source =
                        source.replace(&format!("/{container}/"), &format!("/{container}-sibling/"))
                }
                "encoded" => source = source.replace("/source", "/%2e%2e/source"),
                "existing-query" => source.push_str("?sig=untrusted"),
                "bad-etag" => {
                    request
                        .headers_mut()
                        .insert("x-ms-source-if-match", "*".parse().unwrap());
                }
                "copy-auth" => {
                    request.headers_mut().insert(
                        "x-ms-copy-source-authorization",
                        "Bearer untrusted".parse().unwrap(),
                    );
                }
                "duplicate-blob-type" => {
                    request
                        .headers_mut()
                        .append("x-ms-blob-type", "BlockBlob".parse().unwrap());
                }
                _ => {}
            }
            request
                .headers_mut()
                .insert("x-ms-copy-source", source.parse().unwrap());
            assert!(client.execute(request).await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn real_admin_clone_aborts_on_ambiguous_copy_without_redispatch() {
        let f = fixture(202, None, 3, 3);
        let db = slatedb::Db::open("source", f.store.clone()).await.unwrap();
        let mut batch = slatedb::WriteBatch::new();
        batch.put("key", "value");
        db.write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        let checkpoint = db
            .create_checkpoint(
                slatedb::config::CheckpointScope::Durable,
                &slatedb::config::CheckpointOptions::default(),
            )
            .await
            .unwrap();
        db.close().await.unwrap();
        let admin = slatedb::admin::AdminBuilder::new("clone", f.store.clone()).build();
        let clone = admin
            .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
                "source",
                checkpoint.id,
            ))
            .build();
        let operation = async {
            clone
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
        };
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            crate::abort_on_sync_copy_fault(operation, f.fatal.clone(), true),
        )
        .await
        .expect("must abort instead of retrying forever");
        assert!(result.is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(f.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            f.observed.lock().unwrap().as_slice(),
            [
                ("HEAD".into(), true, false, false),
                ("PUT".into(), true, true, false)
            ]
        );
    }
    #[tokio::test]
    async fn ambiguous_copy_stops_other_destinations_without_wire_attempts() {
        let f = fixture_variant(202, None, 3, 9, Some("yield-before-copy-result"));
        let source = Path::from("source");
        let first = Path::from("dest-a");
        let second = Path::from("dest-b");
        let (failed, waiting) = tokio::join!(
            f.store.copy(&source, &first),
            f.store.copy(&source, &second)
        );
        assert!(failed.is_err() && waiting.is_err());
        assert!(f.store.copy(&source, &Path::from("dest-c")).await.is_err());
        assert!(f.fatal.load(Ordering::SeqCst));
        assert_eq!(f.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancelled_put_stops_other_destinations_without_wire_attempts() {
        let f = fixture_variant(201, None, 3, 9, Some("pending-first-put"));
        let store = f.store.clone();
        let first = tokio::spawn(async move {
            store
                .copy(&Path::from("source"), &Path::from("dest-a"))
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while f.calls.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first PUT must reach fake transport");
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(f
            .store
            .copy(&Path::from("source"), &Path::from("dest-b"))
            .await
            .is_err());
        assert!(f.fatal.load(Ordering::SeqCst));
        assert_eq!(f.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn request_budget_prevents_copy_after_source_head() {
        let f = fixture_variant(201, None, 3, 3, Some("cap-one"));
        assert!(f
            .store
            .copy(&Path::from("source"), &Path::from("dest"))
            .await
            .is_err());
        assert_eq!(f.calls.load(Ordering::SeqCst), 1);
        assert!(f.fatal.load(Ordering::SeqCst));
        assert_eq!(f.metrics.class_snapshot()[5].attempts, 0);
    }
    #[tokio::test]
    async fn zero_byte_wal_fence_is_a_valid_bounded_source() {
        let f = fixture(201, None, 0, 0);
        f.store
            .copy(&Path::from("source"), &Path::from("dest"))
            .await
            .unwrap();
        assert_eq!(f.calls.load(Ordering::SeqCst), 2);
        assert!(!f.fatal.load(Ordering::SeqCst));
    }
}
