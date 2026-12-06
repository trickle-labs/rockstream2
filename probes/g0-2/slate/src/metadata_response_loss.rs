//! Bounded loss of one conditional Azure response at the client transport boundary.

use async_trait::async_trait;
use http_body_util::BodyExt;
use slatedb::object_store::{
    self as os,
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpService,
    },
    path::Path,
    ObjectStore, ObjectStoreExt, PutMode,
};
use std::{
    error::Error,
    io,
    sync::{Arc, Mutex},
};

use crate::http_metrics::HttpMetrics;

const A: &str = "1:1:0";
const INITIAL: &str = "0:0:0";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    DropResponse,
    DropRequest,
}

impl Case {
    fn label(self) -> &'static str {
        match self {
            Self::DropResponse => "accepted-then-dropped",
            Self::DropRequest => "never-dispatched",
        }
    }

    fn key(self) -> Path {
        Path::from(format!("metadata-response-loss/{}", self.label()))
    }

    fn acceptance(self) -> bool {
        self == Self::DropResponse
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Withheld,
    Suppressed(u16),
}

struct Armed {
    case: Case,
    path: String,
    etag: String,
}

#[derive(Default)]
enum State {
    #[default]
    Idle,
    Armed(Armed),
    Delivering,
    Delivered(Delivery),
}

pub(crate) struct MetadataFault {
    host: String,
    prefix: String,
    state: Mutex<State>,
}

impl std::fmt::Debug for MetadataFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MetadataFault([redacted])")
    }
}

fn fault_error() -> HttpError {
    // The pinned SDK does not automatically retry an outcome with unknown delivery.
    HttpError::new(
        HttpErrorKind::Unknown,
        io::Error::other("metadata response not observed"),
    )
}

impl MetadataFault {
    pub(crate) fn new(run: &str) -> Result<Self, Box<dyn Error>> {
        let id = uuid::Uuid::parse_str(run)?;
        if id.get_version_num() != 4 || run != id.to_string() {
            return Err("metadata fault requires a canonical run ID".into());
        }
        let name = format!("rockstream-g02-{id}");
        Ok(Self {
            host: format!("{}.blob.core.windows.net", crate::azure_target::ACCOUNT),
            prefix: format!("/{}/{name}", crate::azure_target::CONTAINER),
            state: Mutex::new(State::Idle),
        })
    }

    fn arm(&self, case: Case, etag: &str) -> Result<(), Box<dyn Error>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "metadata fault state unavailable")?;
        if !matches!(*state, State::Idle) || etag.is_empty() || etag.len() > 512 {
            return Err("cannot arm metadata fault".into());
        }
        let path = format!("{}/{}", self.prefix, case.key());
        *state = State::Armed(Armed {
            case,
            path,
            etag: etag.to_owned(),
        });
        Ok(())
    }

    fn claim(&self, request: &HttpRequest) -> Result<Option<Case>, HttpError> {
        let mut guard = self.state.lock().map_err(|_| fault_error())?;
        let armed = match &*guard {
            State::Idle => return Ok(None),
            State::Armed(armed) => armed,
            State::Delivering | State::Delivered(_) => return Err(fault_error()),
        };
        let headers = request.headers();
        if request.method().as_str() != "PUT"
            || request.uri().path() != armed.path
            || request.uri().scheme_str() != Some("https")
            || request.uri().authority().map(|host| host.as_str()) != Some(self.host.as_str())
            || !crate::sas_auth::is_user_delegation_sas_query(request.uri())
            || headers.get_all("if-match").iter().count() != 1
            || headers
                .get("if-match")
                .and_then(|value| value.to_str().ok())
                != Some(armed.etag.as_str())
            || headers.get_all("x-ms-blob-type").iter().count() != 1
            || headers
                .get("x-ms-blob-type")
                .is_none_or(|value| value != "BlockBlob")
            || headers.contains_key("if-none-match")
            || headers.contains_key("x-ms-copy-source")
            || request.body().content_length() != A.len()
        {
            return Err(fault_error());
        }
        let case = armed.case;
        *guard = State::Delivering;
        Ok(Some(case))
    }

    fn record(&self, delivery: Delivery) -> Result<(), HttpError> {
        let mut state = self.state.lock().map_err(|_| fault_error())?;
        if !matches!(*state, State::Delivering) {
            return Err(fault_error());
        }
        *state = State::Delivered(delivery);
        Ok(())
    }

    fn finish(&self, case: Case) -> Result<Delivery, Box<dyn Error>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "metadata fault state unavailable")?;
        let expected = if case.acceptance() {
            Delivery::Suppressed(201)
        } else {
            Delivery::Withheld
        };
        match *state {
            State::Delivered(delivery) if delivery == expected => {
                *state = State::Idle;
                Ok(delivery)
            }
            _ => Err("metadata fault was not delivered as planned".into()),
        }
    }
}

#[derive(Debug)]
pub(crate) struct FaultConnector {
    pub(crate) inner: Arc<dyn HttpConnector>,
    pub(crate) fault: Arc<MetadataFault>,
}

impl HttpConnector for FaultConnector {
    fn connect(&self, options: &ClientOptions) -> os::Result<HttpClient> {
        Ok(HttpClient::new(FaultService {
            inner: self.inner.connect(options)?,
            fault: self.fault.clone(),
        }))
    }
}

#[derive(Debug)]
struct FaultService {
    inner: HttpClient,
    fault: Arc<MetadataFault>,
}

#[async_trait]
impl HttpService for FaultService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let Some(case) = self.fault.claim(&request)? else {
            return self.inner.execute(request).await;
        };
        let payload = request.body().clone().collect().await?.to_bytes();
        if payload.as_ref() != A.as_bytes() {
            return Err(fault_error());
        }
        if case.acceptance() {
            let response = self.inner.execute(request).await?;
            self.fault
                .record(Delivery::Suppressed(response.status().as_u16()))?;
        } else {
            self.fault.record(Delivery::Withheld)?;
        }
        Err(fault_error())
    }
}

async fn exercise_case(
    store: &dyn ObjectStore,
    fault: &MetadataFault,
    metrics: &HttpMetrics,
    case: Case,
) -> Result<Delivery, Box<dyn Error>> {
    let path = case.key();
    let initial = store
        .put_opts(&path, INITIAL.into(), PutMode::Create.into())
        .await?;
    let etag = initial
        .e_tag
        .as_deref()
        .ok_or("missing initial metadata ETag")?;
    fault.arm(case, etag)?;
    let before = metrics.class_snapshot();
    if !matches!(
        store
            .put_opts(
                &path,
                A.into(),
                PutMode::Update(initial.clone().into()).into()
            )
            .await,
        Err(os::Error::Generic { .. })
    ) {
        return Err("conditional metadata call did not report an unknown transport outcome".into());
    }
    let delivery = fault.finish(case)?;
    // Only the transport below the injector can count a wire attempt.
    let after = metrics.class_snapshot();
    let put = after[3]
        .checked_difference(before[3])
        .ok_or("metadata HTTP counters regressed")?;
    if put.attempts != u64::from(case.acceptance()) || put.responses_2xx != put.attempts {
        return Err("metadata fault had unexpected transport attempts".into());
    }

    let observed = store.get(&path).await?.bytes().await?;
    let expected = if case.acceptance() { A } else { INITIAL };
    if observed.as_ref() != expected.as_bytes() {
        return Err("metadata root did not match the injected outcome".into());
    }

    crate::group::advance_b(store, &path).await?;
    if !matches!(
        store
            .put_opts(&path, A.into(), PutMode::Update(initial.into()).into())
            .await,
        Err(os::Error::Precondition { .. })
    ) {
        return Err("stale metadata retry did not return a precondition failure".into());
    }
    let current = store.get(&path).await?.bytes().await?;
    let (root, a, b) = if case.acceptance() {
        ("2:1:2", Some(1), 2)
    } else {
        ("1:0:1", None, 1)
    };
    if current.as_ref() != root.as_bytes()
        || crate::group::outcome(&current, "a")? != a
        || crate::group::outcome(&current, "b")? != Some(b)
    {
        return Err("durable operation outcomes did not survive a later advance".into());
    }
    Ok(delivery)
}

pub(crate) async fn run(
    store: Arc<dyn ObjectStore>,
    fault: &MetadataFault,
    metrics: &HttpMetrics,
) -> Result<(), Box<dyn Error>> {
    let before = metrics.class_snapshot();
    for case in [Case::DropResponse, Case::DropRequest] {
        let delivery = exercise_case(store.as_ref(), fault, metrics, case).await?;
        println!(
            "AZURE-METADATA-LOSS case={} delivered={} transport_attempts={} sdk_error=unknown stale_retry=precondition outcome_a={}",
            case.label(),
            match delivery { Delivery::Withheld => 0, Delivery::Suppressed(status) => status },
            u8::from(case.acceptance()),
            if case.acceptance() { "present" } else { "absent" },
        );
    }
    let after = metrics.class_snapshot();
    if after[2]
        .checked_difference(before[2])
        .is_none_or(|delta| delta.attempts != 0)
    {
        return Err("metadata reconciliation unexpectedly listed objects".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::BTreeMap,
        os::unix::fs::{DirBuilderExt, PermissionsExt},
        sync::atomic::AtomicBool,
    };
    use time::{format_description::well_known::Rfc3339, Duration, OffsetDateTime};

    const RUN: &str = "05ee9f39-ef2b-4a88-b75c-942a5c8a84f6";
    const ACCOUNT: &str = crate::azure_target::ACCOUNT;
    const TOKEN_SIG: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    #[derive(Default)]
    struct FakeAzure {
        objects: BTreeMap<String, (u8, Vec<u8>)>,
        requests: Vec<(String, String, u16)>,
        accept_without_writing: bool,
        ignore_create_condition: bool,
    }

    #[derive(Clone)]
    struct FakeConnector(Arc<Mutex<FakeAzure>>);

    impl std::fmt::Debug for FakeConnector {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("FakeAzure([redacted])")
        }
    }

    impl HttpConnector for FakeConnector {
        fn connect(&self, _: &ClientOptions) -> os::Result<HttpClient> {
            Ok(HttpClient::new(self.clone()))
        }
    }

    fn etag(generation: u8) -> String {
        format!("\"version-{generation}\"")
    }

    #[async_trait]
    impl HttpService for FakeConnector {
        async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
            let name = format!("rockstream-g02-{RUN}");
            let prefix = format!("/{}/{name}/", crate::azure_target::CONTAINER);
            let uri = request.uri();
            assert_eq!(uri.host(), Some("grovetest3.blob.core.windows.net"));
            assert_eq!(uri.scheme_str(), Some("https"));
            let key = uri.path().strip_prefix(&prefix).unwrap();
            let key = key
                .strip_prefix("metadata-response-loss/")
                .unwrap_or(key)
                .to_owned();
            assert!(
                [
                    "accepted-then-dropped",
                    "never-dispatched",
                    "conditional-create/root",
                    "serialized/owner-a/root",
                    "freshness/root"
                ]
                .contains(&key.as_str())
                    || (1..=8).any(|round| key == format!("freshness/delta-{round}"))
            );
            let query = uri.query().unwrap();
            assert!(query.contains("sr=c") && query.contains("sig="));
            let (parts, body) = request.into_parts();
            let data = body.collect().await?.to_bytes();

            let mut backend = self.0.lock().unwrap();
            let mut version = None;
            let mut response_body = Vec::new();
            let status = match parts.method.as_str() {
                "GET" => {
                    assert!(data.is_empty());
                    let (generation, value) = backend.objects.get(&key).unwrap();
                    version = Some(*generation);
                    response_body.clone_from(value);
                    200
                }
                "PUT" => {
                    assert_eq!(parts.headers.get("x-ms-blob-type").unwrap(), "BlockBlob");
                    let current = backend.objects.get(&key);
                    let condition_matches = match (
                        parts.headers.get("if-none-match"),
                        parts.headers.get("if-match"),
                        current,
                    ) {
                        (Some(value), None, None) => value == "*",
                        (None, Some(value), Some((generation, _))) => {
                            value == etag(*generation).as_str()
                        }
                        _ => false,
                    };
                    if condition_matches
                        || (backend.ignore_create_condition && key == "conditional-create/root")
                    {
                        let next = current.map_or(1, |entry| entry.0 + 1);
                        version = Some(next);
                        let phantom_acceptance = backend.accept_without_writing
                            && next == 2
                            && data.as_ref() == A.as_bytes();
                        if !phantom_acceptance {
                            backend.objects.insert(key.clone(), (next, data.to_vec()));
                        }
                        201
                    } else {
                        412
                    }
                }
                _ => panic!("unexpected provider method"),
            };
            backend
                .requests
                .push((key, parts.method.to_string(), status));

            let length = response_body.len();
            let mut response = HttpResponse::new(response_body.into());
            *response.status_mut() = status.try_into().unwrap();
            let headers = response.headers_mut();
            if let Some(generation) = version {
                headers.insert("etag", etag(generation).parse().unwrap());
            }
            headers.insert("content-length", length.to_string().parse().unwrap());
            headers.insert(
                "last-modified",
                "Tue, 29 Sep 2026 10:00:00 GMT".parse().unwrap(),
            );
            Ok(response)
        }
    }

    fn token() -> String {
        let now = OffsetDateTime::now_utc();
        let start = (now - Duration::minutes(1)).format(&Rfc3339).unwrap();
        let end = (now + Duration::hours(1)).format(&Rfc3339).unwrap();
        format!("sp=rcwdl&st={start}&se={end}&spr=https&sv=2023-11-03&sr=c&sig={TOKEN_SIG}%3D&skoid=4fb2d0b1-1f54-4848-8335-f3e1e0cbfa11&sktid=11812061-9aa7-4ef9-850c-1fa5c8e41983&skt={start}&ske={end}&sks=b&skv=2023-11-03")
    }

    #[test]
    fn azure_metadata_response_loss_rejects_wrong_scope_or_conditions_before_dispatch() {
        let fault = MetadataFault::new(RUN).unwrap();
        fault.arm(Case::DropRequest, &etag(1)).unwrap();
        let endpoint = format!(
            "https://{}{}/{}",
            fault.host,
            fault.prefix,
            Case::DropRequest.key()
        );
        let mut request = HttpRequest::new(A.to_owned().into());
        *request.method_mut() = "PUT".parse().unwrap();
        *request.uri_mut() = format!("{endpoint}?unexpected=1").parse().unwrap();
        request
            .headers_mut()
            .insert("x-ms-blob-type", "BlockBlob".parse().unwrap());
        request
            .headers_mut()
            .insert("if-match", etag(1).parse().unwrap());
        assert!(fault.claim(&request).is_err());
        *request.uri_mut() = format!("{endpoint}?{}", token()).parse().unwrap();
        request
            .headers_mut()
            .append("if-match", etag(2).parse().unwrap());
        assert!(fault.claim(&request).is_err());
        request
            .headers_mut()
            .insert("if-match", etag(1).parse().unwrap());
        assert_eq!(fault.claim(&request).unwrap(), Some(Case::DropRequest));
        assert!(fault.claim(&request).is_err());
    }

    #[test]
    fn azure_metadata_response_loss_uses_the_configured_sdk_stack() {
        const CHILD: &str = "ROCKSTREAM_G02_METADATA_LOSS_TEST_CHILD";
        if let Ok(kind) = std::env::var(CHILD) {
            let mutant = kind == "phantom-acceptance";
            let upstream = Arc::new(Mutex::new(FakeAzure {
                accept_without_writing: mutant,
                ignore_create_condition: kind == "ignored-create",
                ..Default::default()
            }));
            let metrics = Arc::new(HttpMetrics::default());
            let fault = Arc::new(MetadataFault::new(RUN).unwrap());
            let store = crate::store_from_env(
                metrics.clone(),
                Arc::new(AtomicBool::new(false)),
                Some(fault.clone()),
                None,
                Some(Arc::new(FakeConnector(upstream.clone()))),
            )
            .unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let result = if kind == "suite" || kind == "ignored-create" {
                runtime.block_on(crate::azure_metadata_suite::run(store, &fault, &metrics))
            } else {
                runtime.block_on(run(store, &fault, &metrics))
            };
            let upstream = upstream.lock().unwrap();
            if mutant {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "metadata root did not match the injected outcome"
                );
                assert_eq!(upstream.requests.len(), 3);
                return;
            }
            if kind == "ignored-create" {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "duplicate create did not return AlreadyExists"
                );
                assert_eq!(upstream.requests.len(), 2);
                return;
            }
            result.unwrap();
            if kind == "suite" {
                assert_eq!(upstream.objects["conditional-create/root"].1, b"first");
                assert_eq!(upstream.objects["freshness/root"].1, b"8");
                assert_eq!(upstream.objects["accepted-then-dropped"].1, b"2:1:2");
                assert_eq!(upstream.objects["never-dispatched"].1, b"1:0:1");
                assert_eq!(
                    upstream
                        .requests
                        .iter()
                        .filter(|(_, method, _)| method == "PUT")
                        .count(),
                    42
                );
                return;
            }
            assert_eq!(upstream.objects["accepted-then-dropped"].1, b"2:1:2");
            assert_eq!(upstream.objects["never-dispatched"].1, b"1:0:1");
            let actual: Vec<_> = upstream
                .requests
                .iter()
                .map(|(key, method, status)| (key.as_str(), method.as_str(), *status))
                .collect();
            assert_eq!(
                actual,
                [
                    ("accepted-then-dropped", "PUT", 201),
                    ("accepted-then-dropped", "PUT", 201),
                    ("accepted-then-dropped", "GET", 200),
                    ("accepted-then-dropped", "GET", 200),
                    ("accepted-then-dropped", "PUT", 201),
                    ("accepted-then-dropped", "PUT", 412),
                    ("accepted-then-dropped", "GET", 200),
                    ("never-dispatched", "PUT", 201),
                    ("never-dispatched", "GET", 200),
                    ("never-dispatched", "GET", 200),
                    ("never-dispatched", "PUT", 201),
                    ("never-dispatched", "PUT", 412),
                    ("never-dispatched", "GET", 200),
                ]
            );
            let classes = metrics.class_snapshot();
            assert_eq!(classes.iter().map(|entry| entry.attempts).sum::<u64>(), 13);
            assert_eq!(classes[3].request_bytes, 35);
            assert_eq!(classes[3].responses_2xx, 5);
            assert_eq!(classes[3].responses_4xx, 2);
            return;
        }

        for kind in ["positive", "phantom-acceptance", "suite", "ignored-create"] {
            let parent = std::fs::canonicalize(std::env::temp_dir()).unwrap();
            let root = parent.join(format!("g02-response-loss-{}", uuid::Uuid::new_v4()));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&root)
                .unwrap();
            let journal = root.join("journal");
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&journal)
                .unwrap();
            let secret = root.join("sas");
            std::fs::write(&secret, token()).unwrap();
            std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600)).unwrap();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .env_clear()
                .args(["--exact", "metadata_response_loss::tests::azure_metadata_response_loss_uses_the_configured_sdk_stack", "--nocapture"])
                .env(CHILD, kind)
                .env("ROCKSTREAM_G02_BACKEND", "azure")
                .env("ROCKSTREAM_G02_AZURE_AUTH", "delegation-sas")
                .env("ROCKSTREAM_G02_RUN_ID", RUN)
                .env("AZURE_STORAGE_ACCOUNT", ACCOUNT)
                .env("AZURE_STORAGE_CONTAINER", crate::azure_target::CONTAINER)
                .env("ROCKSTREAM_G02_AZURE_SAS_FILE", secret)
                .env("ROCKSTREAM_G02_JOURNAL_DIR", &journal)
                .env("ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS", if kind == "suite" { "75" } else { "14" })
                .env("ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES", if kind == "suite" { "1024" } else { "40" })
                .env("ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT", "512")
                .output()
                .unwrap();
            let record = std::fs::read_dir(journal)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let evidence = std::fs::read_to_string(record).unwrap();
            std::fs::remove_dir_all(root).unwrap();
            let stdout = String::from_utf8(child.stdout).unwrap();
            let stderr = String::from_utf8(child.stderr).unwrap();
            assert!(child.status.success(), "{stdout} {stderr}");
            for value in [&evidence, &stdout, &stderr] {
                for forbidden in [
                    RUN,
                    "sig=",
                    TOKEN_SIG,
                    "version-1",
                    "metadata-response-loss/",
                ] {
                    // The journal's run header contains its nonsecret run UUID.
                    if std::ptr::eq(value, &evidence) && forbidden == RUN {
                        continue;
                    }
                    assert!(!value.contains(forbidden));
                }
            }
            if kind == "positive" {
                assert_eq!(stdout.matches("AZURE-METADATA-LOSS case=").count(), 2);
                assert_eq!(evidence.matches("\"status\":null").count(), 2);
                assert_eq!(evidence.matches("\"event\":\"dispatch\"").count(), 8);
            } else if kind == "ignored-create" {
                assert!(stdout.contains("HTTP_SYNTHETIC_AGGREGATE outcome=fail attempts=2"));
                assert_eq!(stdout.matches("HTTP_CLASS class=").count(), 9);
            } else if kind == "suite" {
                assert_eq!(stdout.matches("FRESHNESS_SAMPLE round=").count(), 8);
                assert_eq!(stdout.matches("AZURE-METADATA-LOSS case=").count(), 2);
                assert!(stdout.contains("AZURE-METADATA-SUITE get_attempts=32 get_successes=32"));
                assert!(stdout.contains("put_attempts=42 put_successes=32 put_rejections=10"));
                assert_eq!(evidence.matches("\"status\":null").count(), 2);
                assert_eq!(evidence.matches("\"event\":\"dispatch\"").count(), 43);
            }
        }
    }
}
