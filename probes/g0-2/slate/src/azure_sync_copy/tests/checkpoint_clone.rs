//! Exercise only the Blob requests issued by this nonempty checkpoint clone.
use super::{raw_token, ACCOUNT, RUN};
use crate::{abort_on_sync_copy_fault, http_metrics::HttpMetrics, store_from_env};
use http_body_util::BodyExt;
use slatedb::{
    admin::{AdminBuilder, CloneSourceSpec},
    config::{CheckpointOptions, CheckpointScope, CloseOptions, Settings},
    object_store::{
        self as os,
        client::{
            ClientOptions, HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse,
            HttpService,
        },
        signer::Url,
    },
    Db, WriteBatch,
};
use std::{
    collections::BTreeMap,
    error::Error,
    fs::{self, DirBuilder, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    process::Command,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use time::OffsetDateTime;

const LAST_MODIFIED: &str = "Tue, 29 Sep 2026 10:00:00 GMT";
const CHILD: &str = "ROCKSTREAM_G02_CHECKPOINT_CLONE_CHILD";

#[derive(Clone)]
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
    clone_reads: Vec<String>,
    pending_copy: bool,
}
#[derive(Clone)]
struct Connector(Arc<Mutex<Backend>>);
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
        let container = format!("rockstream-g02-{RUN}");
        let url = Url::parse(&parts.uri.to_string()).unwrap();
        assert_eq!(url.scheme(), "https");
        assert_eq!(
            url.host_str().unwrap(),
            format!("{ACCOUNT}.blob.core.windows.net")
        );
        assert!(url.query_pairs().any(|(k, _)| k == "sig"));
        let key = url
            .path()
            .strip_prefix(&format!("/{container}"))
            .unwrap()
            .trim_start_matches('/');
        let run_prefix = format!("{container}/");
        assert!(key.is_empty() || key.starts_with(&run_prefix));
        let mut provider = self.0.lock().unwrap();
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
                assert!(prefix.starts_with(&run_prefix));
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
                    write!(xml, "<Blob><Name>{name}</Name><Properties><Last-Modified>{LAST_MODIFIED}</Last-Modified><Content-Length>{}</Content-Length><Content-Type>application/octet-stream</Content-Type><Etag>{}</Etag></Properties></Blob>", blob.body.len(), blob.etag()).unwrap();
                }
                xml.push_str("</Blobs><NextMarker/></EnumerationResults>");
                bytes = xml.into_bytes();
                200
            }
            "HEAD" | "GET" => match provider.blobs.get(key).cloned() {
                None => 404,
                Some(blob) => {
                    if parts.method == "HEAD" {
                        provider.copy_heads.insert(key.into(), blob.etag());
                        metadata = Some((blob.etag(), blob.body.len()));
                        200
                    } else {
                        if key.starts_with(&format!("{run_prefix}clone/")) {
                            provider.clone_reads.push(key.into());
                        }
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
            },
            "PUT" => {
                assert_eq!(header("x-ms-blob-type"), Some("BlockBlob"));
                let current = provider.blobs.get(key);
                if header("if-none-match") == Some("*") && current.is_some()
                    || header("if-match")
                        .is_some_and(|expected| current.is_none_or(|blob| blob.etag() != expected))
                {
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
                    assert!(source.starts_with(&format!("{run_prefix}source/wal/")));
                    assert!(key.starts_with(&format!("{run_prefix}clone/wal/")));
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
            headers.insert("last-modified", LAST_MODIFIED.parse().unwrap());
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
    let store = store_from_env(
        Arc::new(HttpMetrics::default()),
        fatal.clone(),
        None,
        None,
        Some(Arc::new(Connector(provider.clone()))),
    )?;
    // The fixture copies a durable WAL without unrelated housekeeping or a final memtable flush.
    let settings = Settings {
        compactor_options: None,
        garbage_collector_options: None,
        ..Settings::default()
    };
    let source = Db::builder("source", store.clone())
        .with_settings(settings.clone())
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

    provider.lock().unwrap().copy_heads.clear();
    let admin = AdminBuilder::new("clone", store.clone()).build();
    let result = abort_on_sync_copy_fault(
        async {
            admin
                .create_clone_builder_from_source(CloneSourceSpec::with_checkpoint(
                    "source",
                    checkpoint.id,
                ))
                .build()
                .await?;
            let clone = Db::builder("clone", store.clone())
                .with_settings(settings)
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
        },
        fatal.clone(),
        true,
    )
    .await;
    let provider = provider.lock().unwrap();
    if pending_copy {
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
        assert!(provider.clone_reads.is_empty());
    } else {
        result?;
        assert!(!fatal.load(Ordering::SeqCst));
        assert!(
            !provider.copies.is_empty(),
            "a nonempty checkpoint must exercise the copy adapter"
        );
        assert!(
            provider
                .copies
                .iter()
                .any(|(_, dest)| provider.clone_reads.contains(dest)),
            "clone must read at least one copied WAL blob"
        );
        for (source, dest) in &provider.copies {
            assert_eq!(provider.blobs[source].body, provider.blobs[dest].body);
        }
    }
    Ok(())
}

#[test]
fn nonempty_checkpoint_clone_uses_guarded_synchronous_wal_copies() {
    if let Ok(outcome) = std::env::var(CHILD) {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            tokio::time::timeout(Duration::from_secs(8), exercise(outcome == "pending"))
                .await
                .expect("local clone harness timed out")
                .unwrap();
        });
        return;
    }
    for outcome in ["committed", "pending"] {
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("g02-checkpoint-clone-{}", uuid::Uuid::new_v4()));
        for folder in [&root, &root.join("journal"), &root.join(RUN)] {
            DirBuilder::new().mode(0o700).create(folder).unwrap();
        }
        let token = root.join("token");
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&token)
            .unwrap()
            .write_all(raw_token(OffsetDateTime::now_utc()).as_bytes())
            .unwrap();
        let result = Command::new(std::env::current_exe().unwrap()).env_clear()
            .args(["--exact", "azure_sync_copy::tests::checkpoint_clone::nonempty_checkpoint_clone_uses_guarded_synchronous_wal_copies"])
            .env(CHILD, outcome)
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env("ROCKSTREAM_G02_AZURE_AUTH", "delegation-sas")
            .env("ROCKSTREAM_G02_RUN_ID", RUN)
            .env("AZURE_STORAGE_ACCOUNT", ACCOUNT)
            .env("AZURE_STORAGE_CONTAINER", format!("rockstream-g02-{RUN}"))
            .env("ROCKSTREAM_G02_JOURNAL_DIR", root.join("journal"))
            .env("ROCKSTREAM_G02_AZURE_SAS_FILE", token)
            .env("ROCKSTREAM_G02_SYNC_COPY", "1")
            .env("ROCKSTREAM_G02_COPY_CLAIMS_DIR", root.join(RUN))
            .env("ROCKSTREAM_G02_COPY_MAX_BYTES", "10000000")
            .env("ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS", "256")
            .env("ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES", "10000000")
            .env("ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT", "2000000")
            .output();
        fs::remove_dir_all(&root).unwrap();
        let output = result.unwrap();
        assert!(
            output.status.success(),
            "{outcome}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
