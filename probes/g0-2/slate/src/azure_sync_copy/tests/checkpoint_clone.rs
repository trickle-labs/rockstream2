//! Exercise the fixed layout worker against a fixture-scoped fake Blob transport.
use crate::{
    abort_on_sync_copy_fault, azure_metadata_worker::tests::Fixture, http_metrics::HttpMetrics,
    run_azure_layout, store_from_env,
};
use http_body_util::BodyExt;
use slatedb::object_store::{
    self as os,
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
    },
    signer::Url,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[path = "pure_crash.rs"]
mod pure_crash;

// Model newly created objects so SlateDB does not run its aged-blob removal path.
fn http_date() -> String {
    let format = time::format_description::parse_borrowed::<2>(
        "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT",
    )
    .unwrap();
    time::OffsetDateTime::now_utc().format(&format).unwrap()
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
struct Blob {
    version: usize,
    body: Vec<u8>,
}
impl Blob {
    fn etag(&self) -> String {
        format!("\"fake-{}\"", self.version)
    }
}

#[derive(Default)]
struct Backend {
    blobs: BTreeMap<String, Blob>,
    copy_heads: BTreeMap<String, String>,
    copies: Vec<(String, String)>,
    destination_reads: Vec<(String, bool)>,
    layout_requests: usize,
    control_rejected_cas: BTreeMap<String, usize>,
    pending_copy: bool,
}
#[derive(Clone)]
struct Connector {
    provider: Arc<Mutex<Backend>>,
    account: String,
    container: String,
    run_prefix: String,
    last_modified: String,
    crash_state: Option<PathBuf>,
    crash_namespace: Option<&'static str>,
    synthetic_layout: Option<&'static str>,
    cold_layout: Option<&'static str>,
}
fn persist_blobs(path: &Path, blobs: &BTreeMap<String, Blob>) -> std::io::Result<()> {
    let directory = path.parent().unwrap();
    let pending = directory.join(format!("blobs-{}.next", uuid::Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pending)?;
    serde_json::to_writer(&mut file, blobs)?;
    file.flush()?;
    file.sync_all()?;
    fs::rename(pending, path)?;
    File::open(directory)?.sync_all()
}

impl std::fmt::Debug for Connector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CheckpointCloneFake")
    }
}
impl HttpConnector for Connector {
    fn connect(&self, _: &ClientOptions) -> os::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

#[async_trait::async_trait]
impl HttpService for Connector {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let (parts, body) = request.into_parts();
        let body = body.collect().await?.to_bytes();
        let container = &self.container;
        let last_modified = &self.last_modified;
        let url = Url::parse(&parts.uri.to_string()).unwrap();
        assert_eq!(url.scheme(), "https");
        assert_eq!(
            url.host_str().unwrap(),
            format!("{}.blob.core.windows.net", self.account)
        );
        assert!(url.query_pairs().any(|(k, _)| k == "sig"));
        let key = url
            .path()
            .strip_prefix(&format!("/{container}"))
            .unwrap()
            .trim_start_matches('/');
        let run_prefix = format!("{}/", self.run_prefix);
        let scope = |key: &str| {
            let key = key
                .strip_prefix(&run_prefix)
                .expect("run-scoped object key");
            if let Some(layout) = self.synthetic_layout {
                let matches_delta = layout != "history" && key.starts_with("synthetic-delta/");
                let matches_history = layout != "delta" && key.starts_with("synthetic-history/");
                assert!(matches_delta || matches_history);
                return false;
            }
            if let Some(layout) = self.cold_layout {
                let branch = match layout {
                    "pure" => "layout-comparison/pure-history/",
                    "hybrid" => "layout-comparison/hybrid/",
                    _ => panic!("unknown cold layout"),
                };
                assert!(
                    key.starts_with(branch),
                    "cold reader escaped its candidate namespace"
                );
                return true;
            }
            if let Some(namespace) = self.crash_namespace {
                let child = key
                    .strip_prefix(namespace)
                    .unwrap()
                    .strip_prefix('/')
                    .unwrap();
                if namespace == "synthetic-replay-crash" {
                    assert!(child.starts_with("synthetic-delta/"));
                    return false;
                }
                if namespace == "pure-w1g-post-crash" {
                    assert!(child.starts_with("pure-history/"));
                } else {
                    assert!(
                        child == "root"
                            || [
                                "deltas/",
                                "delta-index/",
                                "pure-history/",
                                "takeover-index/"
                            ]
                            .iter()
                            .any(|prefix| child.starts_with(prefix))
                    );
                }
                return false;
            }
            assert!(
                key.starts_with("copy-control/")
                    || key.starts_with("layout-comparison/")
                    || key.starts_with("exact-parent/")
                    || key.starts_with("overlay-probe/")
            );
            key.starts_with("layout-comparison/")
        };
        let mut provider = self.provider.lock().unwrap();
        if !key.is_empty() && scope(key) {
            provider.layout_requests += 1;
        }
        let mut response = HttpResponse::new(Vec::<u8>::new().into());
        let header = |name| {
            parts
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
        };
        let mut bytes = Vec::new();
        let mut metadata = None;
        let status = match parts.method.as_str() {
            "GET" if url.query_pairs().any(|(k, v)| k == "comp" && v == "list") => {
                let prefix = url.query_pairs().find(|(k, _)| k == "prefix").unwrap().1;
                if scope(prefix.as_ref()) {
                    provider.layout_requests += 1;
                }
                let mut xml = String::from("<EnumerationResults><Blobs>");
                for (name, blob) in provider
                    .blobs
                    .iter()
                    .filter(|(name, _)| name.starts_with(prefix.as_ref()))
                {
                    use std::fmt::Write;
                    assert!(name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"/._-".contains(&byte)));
                    write!(xml, "<Blob><Name>{name}</Name><Properties><Last-Modified>{last_modified}</Last-Modified><Content-Length>{}</Content-Length><Content-Type>application/octet-stream</Content-Type><Etag>{}</Etag></Properties></Blob>", blob.body.len(), blob.etag()).unwrap();
                }
                xml.push_str("</Blobs><NextMarker/></EnumerationResults>");
                bytes = xml.into_bytes();
                200
            }
            "HEAD" | "GET" => {
                if key.starts_with(&format!("{run_prefix}copy-control/clone/wal/")) {
                    let read_body = parts.method == "GET" && provider.blobs.contains_key(key);
                    provider.destination_reads.push((key.into(), read_body));
                }
                match provider.blobs.get(key).cloned() {
                    None => 404,
                    Some(blob) => {
                        if parts.method == "HEAD" {
                            provider.copy_heads.insert(key.into(), blob.etag());
                            metadata = Some((blob.etag(), blob.body.len()));
                            200
                        } else {
                            if let Some(range) = header("range").or_else(|| header("x-ms-range")) {
                                let (start, end) = range
                                    .strip_prefix("bytes=")
                                    .unwrap()
                                    .split_once('-')
                                    .unwrap();
                                let start = start.parse::<usize>().unwrap();
                                let end = end.parse::<usize>().unwrap_or(blob.body.len() - 1);
                                bytes.extend_from_slice(&blob.body[start..=end]);
                                metadata = Some((blob.etag(), bytes.len()));
                                let value = format!("bytes {start}-{end}/{}", blob.body.len());
                                response
                                    .headers_mut()
                                    .insert("content-range", value.parse().unwrap());
                                206
                            } else {
                                metadata = Some((blob.etag(), blob.body.len()));
                                bytes = blob.body;
                                200
                            }
                        }
                    }
                }
            }
            "PUT" => {
                assert_eq!(header("x-ms-blob-type"), Some("BlockBlob"));
                let current = provider.blobs.get(key);
                if header("if-none-match") == Some("*") && current.is_some()
                    || header("if-match")
                        .is_some_and(|expected| current.is_none_or(|blob| blob.etag() != expected))
                {
                    for namespace in ["exact-parent/", "overlay-probe/"] {
                        if key.starts_with(&format!("{run_prefix}{namespace}")) {
                            *provider
                                .control_rejected_cas
                                .entry(namespace.into())
                                .or_default() += 1;
                        }
                    }
                    response
                        .headers_mut()
                        .insert("x-ms-error-code", "ConditionNotMet".parse().unwrap());
                    *response.status_mut() = 412.try_into().unwrap();
                    return Ok(response);
                }
                let version = current.map_or(1, |blob| blob.version + 1);
                let value = if let Some(source) = header("x-ms-copy-source") {
                    assert!(body.is_empty());
                    assert!(!parts.headers.contains_key("x-g02-internal-sync-copy"));
                    let source = Url::parse(source).unwrap();
                    assert_eq!(source.host_str(), url.host_str());
                    assert_eq!(source.query(), url.query());
                    let source = source
                        .path()
                        .strip_prefix(&format!("/{container}/"))
                        .unwrap();
                    let allowed = [
                        ("copy-control/source/wal/", "copy-control/clone/wal/"),
                        (
                            "layout-comparison/hybrid/index/wal/",
                            "layout-comparison/hybrid/recovered/wal/",
                        ),
                        (
                            "layout-comparison/hybrid/index/wal/",
                            "layout-comparison/hybrid/cold-recovered/wal/",
                        ),
                        ("exact-parent/index/wal/", "exact-parent/recovered/wal/"),
                        (
                            "exact-parent/index/wal/",
                            "exact-parent/wrong-checkpoint/wal/",
                        ),
                        ("exact-parent/index/wal/", "exact-parent/wrong-delta/wal/"),
                        (
                            "overlay-probe/index/wal/",
                            "overlay-probe/registered-checkpoint/wal/",
                        ),
                        (
                            "synthetic-replay-crash/synthetic-delta/index/wal/",
                            "synthetic-replay-crash/synthetic-delta/replay-interrupted/wal/",
                        ),
                    ];
                    assert!(allowed.iter().any(|(from, to)| {
                        source
                            .strip_prefix(&format!("{run_prefix}{from}"))
                            .is_some_and(|suffix| {
                                key.strip_prefix(&format!("{run_prefix}{to}")) == Some(suffix)
                            })
                    }));
                    let blob = provider.blobs.get(source).unwrap().clone();
                    assert_eq!(header("x-ms-source-if-match"), Some(blob.etag().as_str()));
                    assert_eq!(provider.copy_heads.remove(source).unwrap(), blob.etag());
                    provider.copies.push((source.into(), key.into()));
                    if provider.pending_copy {
                        response
                            .headers_mut()
                            .insert("x-ms-copy-status", "pending".parse().unwrap());
                        *response.status_mut() = 202.try_into().unwrap();
                        return Ok(response);
                    }
                    blob.body
                } else {
                    body.to_vec()
                };
                let blob = Blob {
                    version,
                    body: value,
                };
                metadata = Some((blob.etag(), 0));
                provider.blobs.insert(key.into(), blob);
                if let Some(path) = &self.crash_state {
                    persist_blobs(path, &provider.blobs)
                        .expect("fake Blob mutation must be durable before acknowledgement");
                }
                201
            }
            other => panic!("unexpected checkpoint request method {other}"),
        };
        let len = bytes.len();
        *response.body_mut() = bytes.into();
        *response.status_mut() = status.try_into().unwrap();
        let headers = response.headers_mut();
        let length = if let Some((etag, length)) = metadata {
            headers.insert("etag", etag.parse().unwrap());
            headers.insert("last-modified", last_modified.parse().unwrap());
            headers.insert("x-ms-blob-type", "BlockBlob".parse().unwrap());
            length
        } else {
            len
        };
        headers.insert("content-length", length.to_string().parse().unwrap());
        Ok(response)
    }
}

async fn exercise(pending_copy: bool) -> Result<(), Box<dyn Error>> {
    let provider = Arc::new(Mutex::new(Backend {
        pending_copy,
        ..Backend::default()
    }));
    let fatal = Arc::new(AtomicBool::new(false));
    let fixture = Fixture::new();
    let grant = fixture.install_layout();
    let worker = fixture.consume_as(&grant, true)?;
    let namespace = format!("rockstream-g02-{}", worker.run_id);
    let metrics = Arc::new(HttpMetrics::for_azure_layout(
        worker.container.clone(),
        namespace.clone(),
    ));
    let backend = Connector {
        provider: provider.clone(),
        account: worker.account.clone(),
        container: worker.container.clone(),
        run_prefix: namespace.clone(),
        last_modified: http_date(),
        crash_state: None,
        crash_namespace: None,
        synthetic_layout: None,
        cold_layout: None,
    };
    let run_prefix = format!("{namespace}/");
    let run_id = worker.run_id.clone();
    let journal = worker.journal_directory.clone();
    let store = store_from_env(
        metrics.clone(),
        fatal.clone(),
        None,
        Some(worker),
        Some(Arc::new(backend)),
    )?;
    let result =
        abort_on_sync_copy_fault(run_azure_layout(store, &metrics), fatal.clone(), true).await;
    let files = fs::read_dir(journal)?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(files.len(), 1);
    let name = files[0].file_name();
    let name = name.to_str().unwrap();
    assert!(name.starts_with(&format!("{run_id}-")) && name.ends_with(".jsonl"));
    let records: Vec<serde_json::Value> = fs::read_to_string(files[0].path())?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(records[0]["event"], "run");
    assert_eq!(records[0]["run_id"], run_id);
    let mut dispatches = BTreeSet::new();
    let mut unresolved = BTreeSet::new();
    let mut pending_statuses = 0;
    for record in &records[1..] {
        let id = record["id"].as_str().unwrap();
        match record["event"].as_str().unwrap() {
            "dispatch" => assert!(dispatches.insert(id)),
            "outcome" => {
                assert!(matches!(
                    record["state"].as_str(),
                    Some("terminal" | "ambiguous")
                ));
                assert!(unresolved.insert(id));
                pending_statuses += usize::from(record["status"] == 202);
            }
            event => panic!("unexpected journal event {event}"),
        }
    }
    assert_eq!(dispatches, unresolved);
    let class_counts = metrics.class_snapshot();
    let mutation_attempts: u64 = ["put", "delete", "copy", "block", "blocklist"]
        .into_iter()
        .map(|kind| {
            let index = crate::http_metrics::CLASS_NAMES
                .iter()
                .position(|name| *name == kind)
                .unwrap();
            class_counts[index].attempts
        })
        .sum();
    assert!(dispatches.len() as u64 >= mutation_attempts);
    let provider = provider.lock().unwrap();
    if pending_copy {
        assert_eq!(pending_statuses, 1);
        assert_eq!(metrics.copied_logical_bytes(), 0);
        assert_eq!(
            result.unwrap_err().to_string(),
            "synchronous copy outcome inconclusive; stopping run"
        );
        assert!(fatal.load(Ordering::SeqCst));
        assert_eq!(
            provider.copies.len(),
            1,
            "a pending result must prevent redispatch"
        );
        assert!(!provider.blobs.contains_key(&provider.copies[0].1));
        assert!(provider
            .destination_reads
            .iter()
            .all(|(key, _)| key != &provider.copies[0].1));
        assert_eq!(provider.layout_requests, 0);
    } else {
        let receipt = result?;
        assert_eq!(pending_statuses, 0);
        assert!(!fatal.load(Ordering::SeqCst));
        assert!(provider.layout_requests > 0);
        assert_eq!(
            provider.blobs[&format!("{run_prefix}layout-comparison/pure-history/root")].body,
            b"4:attempt-1,attempt-2,attempt-3,attempt-4"
        );
        assert!(
            provider.blobs[&format!("{run_prefix}layout-comparison/hybrid/root")]
                .body
                .starts_with(b"4:")
        );
        for cut in 1..=4 {
            assert!(provider
                .blobs
                .contains_key(&format!("{run_prefix}layout-comparison/hybrid/delta/{cut}")));
        }
        assert!(
            !provider.copies.is_empty(),
            "a nonempty checkpoint must exercise the copy adapter"
        );
        assert!(
            provider.copies.iter().any(|(_, dest)| provider
                .destination_reads
                .iter()
                .any(|(key, read_body)| key == dest && *read_body)),
            "clone must read at least one copied WAL blob"
        );
        let bytes = provider
            .copies
            .iter()
            .map(|(source, dest)| {
                assert_eq!(provider.blobs[source].body, provider.blobs[dest].body);
                provider.blobs[source].body.len() as u64
            })
            .sum::<u64>();
        assert!(bytes > 0);
        assert_eq!(metrics.copied_logical_bytes(), bytes);
        let mut lines = receipt.lines();
        let scopes = metrics.layout_class_snapshot().unwrap();
        for scope in &scopes[..2] {
            assert!(scope[0].responses_2xx > 0);
            assert!(scope[2].responses_2xx > 0);
            assert!(scope[3].responses_2xx > 0);
        }
        let mut expected_scoped_bytes = [0; 4];
        for (scope, namespace) in [(1, "layout-comparison/hybrid/"), (2, "copy-control/")] {
            let prefix = format!("{run_prefix}{namespace}");
            let destinations = provider
                .copies
                .iter()
                .map(|(_, dest)| dest)
                .filter(|dest| dest.starts_with(&prefix))
                .collect::<Vec<_>>();
            assert!(!destinations.is_empty());
            assert_eq!(scopes[scope][5].responses_2xx, destinations.len() as u64);
            expected_scoped_bytes[scope] = destinations
                .iter()
                .map(|dest| provider.blobs[*dest].body.len() as u64)
                .sum();
        }
        assert_eq!(metrics.layout_copy_bytes(), Some(expected_scoped_bytes));
        assert!(scopes[3].iter().all(|row| row.attempts == 0));
        for (class, total) in class_counts.iter().enumerate() {
            assert_eq!(
                scopes
                    .iter()
                    .map(|scope| scope[class].attempts)
                    .sum::<u64>(),
                total.attempts
            );
            assert_eq!(
                scopes
                    .iter()
                    .map(|scope| scope[class].response_consumed_bytes)
                    .sum::<u64>(),
                total.response_consumed_bytes
            );
        }
        for scope in crate::http_metrics::LAYOUT_SCOPES {
            for class in crate::http_metrics::CLASS_NAMES {
                assert!(lines
                    .next()
                    .unwrap()
                    .starts_with(&format!("LAYOUT {scope} HTTP_CLASS class={class} ")));
            }
        }
        assert_eq!(
            lines.next(),
            Some(
                format!(
                    "AZURE-LAYOUT-COMPARED copies={} logical_bytes={bytes} pure_history_bytes=0 hybrid_bytes={} copy_control_bytes={} unattributed_bytes=0",
                    provider.copies.len(), expected_scoped_bytes[1], expected_scoped_bytes[2]
                )
                .as_str()
            )
        );
        assert_eq!(lines.next(), None);
        print!("{receipt}");
        println!("FAKE-LAYOUT-JOURNAL unresolved={}", unresolved.len());
    }
    Ok(())
}

#[tokio::test]
async fn guarded_synthetic_writer_uses_only_the_fixed_namespaces_and_journal(
) -> Result<(), Box<dyn Error>> {
    let provider = Arc::new(Mutex::new(Backend::default()));
    let fixture = Fixture::new();
    let grant = fixture.install_synthetic();
    let worker = fixture.consume_synthetic(&grant)?;
    let prefix = format!("rockstream-g02-{}", worker.run_id);
    let fake = Connector {
        provider: provider.clone(),
        account: worker.account.clone(),
        container: worker.container.clone(),
        run_prefix: prefix.clone(),
        last_modified: http_date(),
        crash_state: None,
        crash_namespace: None,
        synthetic_layout: Some("write"),
        cold_layout: None,
    };
    let journal = worker.journal_directory.clone();
    let deadline = tokio::time::Instant::from_std(worker.deadline);
    let metrics = Arc::new(HttpMetrics::default());
    let store = store_from_env(
        metrics.clone(),
        Arc::new(AtomicBool::new(false)),
        None,
        Some(worker),
        Some(Arc::new(fake)),
    )?;
    let receipt = tokio::time::timeout_at(
        deadline,
        crate::synthetic::guarded_paired_write(store, &metrics),
    )
    .await??;
    let provider = provider.lock().unwrap();
    assert!(provider.copies.is_empty());
    assert_eq!(
        provider.blobs[&format!("{prefix}/synthetic-history/root")].body,
        b"32"
    );
    assert!(provider.blobs[&format!("{prefix}/synthetic-delta/root")]
        .body
        .starts_with(b"32:"));
    for cut in 1..=32 {
        assert_eq!(
            provider.blobs[&format!("{prefix}/synthetic-delta/delta/{cut}")].body,
            b"1"
        );
    }
    let files = fs::read_dir(journal)?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(files.len(), 1);
    let mutations = fs::read_to_string(files[0].path())?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<Vec<serde_json::Value>, _>>()?;
    let attempts = mutations
        .iter()
        .filter(|record| record["event"] == "dispatch")
        .count();
    assert!(attempts >= 99);
    assert_eq!(
        attempts,
        mutations
            .iter()
            .filter(|record| record["event"] == "outcome")
            .count()
    );
    assert_eq!(receipt.lines().count(), 38);
    print!("{receipt}");
    println!("FAKE-SYNTHETIC-JOURNAL unresolved={attempts}");
    Ok(())
}

#[tokio::test]
async fn nonempty_checkpoint_clone_uses_guarded_synchronous_wal_copies() {
    for pending_copy in [false, true] {
        tokio::time::timeout(Duration::from_secs(15), exercise(pending_copy))
            .await
            .expect("local layout harness timed out")
            .unwrap();
    }
}

#[tokio::test]
async fn guarded_layout_controls_use_scoped_fake_sdk_and_journal() -> Result<(), Box<dyn Error>> {
    let provider = Arc::new(Mutex::new(Backend::default()));
    let fixture = Fixture::new();
    let grant = fixture.install_layout_with_attempts(2048);
    let worker = fixture.consume_as(&grant, true)?;
    let namespace = format!("rockstream-g02-{}", worker.run_id);
    let metrics = Arc::new(HttpMetrics::for_azure_layout(
        worker.container.clone(),
        namespace.clone(),
    ));
    let fatal = Arc::new(AtomicBool::new(false));
    let journal = worker.journal_directory.clone();
    let prefix = format!("{namespace}/");
    let fake = Connector {
        provider: provider.clone(),
        account: worker.account.clone(),
        container: worker.container.clone(),
        run_prefix: namespace,
        last_modified: http_date(),
        crash_state: None,
        crash_namespace: None,
        synthetic_layout: None,
        cold_layout: None,
    };
    let deadline = tokio::time::Instant::from_std(worker.deadline);
    let store = store_from_env(
        metrics.clone(),
        fatal.clone(),
        None,
        Some(worker),
        Some(Arc::new(fake)),
    )?;
    let receipt = tokio::time::timeout_at(
        deadline,
        abort_on_sync_copy_fault(
            crate::run_azure_layout_with_controls(store, &metrics),
            fatal.clone(),
            true,
        ),
    )
    .await??;
    assert!(!fatal.load(Ordering::SeqCst));
    assert!(receipt.contains("AZURE-LAYOUT-CONTROLS exact_parent=15 orphan_parent=105 stale_delta=13 denied_count=1 denied_bytes=1 registered_cut=1 published_cut=3 copied_logical_bytes="));
    let provider = provider.lock().unwrap();
    assert!(
        provider
            .control_rejected_cas
            .get("exact-parent/")
            .copied()
            .unwrap_or(0)
            >= 2
    );
    assert!(
        provider
            .control_rejected_cas
            .get("overlay-probe/")
            .copied()
            .unwrap_or(0)
            >= 1
    );
    assert_eq!(
        provider.blobs[&format!("{prefix}exact-parent/owner-1/delta-2")].body,
        b"3"
    );
    assert_eq!(
        provider.blobs[&format!("{prefix}exact-parent/owner-2/delta-2")].body,
        b"5"
    );
    assert!(provider.blobs[&format!("{prefix}exact-parent/root")]
        .body
        .starts_with(b"2:2:"));
    assert_eq!(
        provider.blobs[&format!("{prefix}overlay-probe/delta/3")].body,
        b"c=C"
    );
    assert!(provider.blobs[&format!("{prefix}overlay-probe/root")]
        .body
        .starts_with(b"3:"));
    drop(provider);
    let files = fs::read_dir(journal)?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(files.len(), 1);
    let journal_text = fs::read_to_string(files[0].path())?;
    assert!(!journal_text.contains("sig="));
    assert!(!receipt.contains("sig="));
    let records: Vec<serde_json::Value> = journal_text
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let dispatched: BTreeSet<_> = records
        .iter()
        .filter(|r| r["event"] == "dispatch")
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    let outcomes: BTreeSet<_> = records
        .iter()
        .filter(|r| r["event"] == "outcome")
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert!(!dispatched.is_empty());
    assert_eq!(dispatched, outcomes);
    assert_eq!(
        records.iter().filter(|r| r["event"] == "dispatch").count(),
        dispatched.len()
    );
    assert_eq!(
        records.iter().filter(|r| r["event"] == "outcome").count(),
        outcomes.len()
    );
    let classes = metrics.class_snapshot();
    let mutation_attempts: u64 = ["put", "delete", "copy", "block", "blocklist"]
        .into_iter()
        .map(|kind| {
            classes[crate::http_metrics::CLASS_NAMES
                .iter()
                .position(|name| *name == kind)
                .unwrap()]
            .attempts
        })
        .sum();
    assert!(dispatched.len() as u64 >= mutation_attempts);
    print!("{receipt}");
    println!("FAKE-CONTROL-JOURNAL unresolved={}", dispatched.len());
    Ok(())
}
