//! Explicit user-delegation SAS transport; query is attached below instrumentation.
use async_trait::async_trait;
use slatedb::object_store::{
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpService,
    },
    signer::Url,
    Result,
};
use std::{
    collections::BTreeMap,
    fmt,
    io::{self, Read},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
    sync::Arc,
};
use time::{format_description::well_known::Rfc3339, Duration, OffsetDateTime};

fn denied() -> HttpError {
    HttpError::new(
        HttpErrorKind::Unknown,
        io::Error::other("SAS transport rejected request"),
    )
}
fn invalid() -> io::Error {
    io::Error::other("invalid or unavailable delegation SAS")
}

fn parse_sas_time(value: &str) -> io::Result<OffsetDateTime> {
    if let Ok(parsed) = OffsetDateTime::parse(value, &Rfc3339) {
        return Ok(parsed);
    }
    // Azure CLI emits SAS start/expiry at minute precision; delegation-key times retain seconds.
    if value.is_ascii()
        && value.len() == 17
        && value.as_bytes()[10] == b'T'
        && value.as_bytes()[13] == b':'
        && value.ends_with('Z')
    {
        return OffsetDateTime::parse(&format!("{}:00Z", &value[..16]), &Rfc3339)
            .map_err(|_| invalid());
    }
    Err(invalid())
}

pub struct SasToken {
    raw: String,
    expires: OffsetDateTime,
    signature: String,
    encoded_signature: String,
}
impl fmt::Debug for SasToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SasToken([redacted])")
    }
}
impl SasToken {
    pub fn from_file(path: &Path, now: OffsetDateTime) -> io::Result<Self> {
        use rustix::fs::{openat, Mode, OFlags};
        let parent = path.parent().ok_or_else(invalid)?;
        let name = path.file_name().ok_or_else(invalid)?;
        let directory =
            crate::mutation_journal::trusted_directory(parent).map_err(|_| invalid())?;
        let fd = openat(
            &directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| invalid())?;
        let file = std::fs::File::from(fd);
        let info = file.metadata().map_err(|_| invalid())?;
        if !info.is_file()
            || info.nlink() != 1
            || info.uid() != rustix::process::geteuid().as_raw()
            || info.permissions().mode() & 0o077 != 0
            || info.len() > 4096
        {
            return Err(invalid());
        }
        let mut token = String::new();
        file.take(4097)
            .read_to_string(&mut token)
            .map_err(|_| invalid())?;
        if token.len() > 4096 {
            return Err(invalid());
        }
        if token.ends_with('\n') {
            token.pop();
        }
        Self::parse(&token, now)
    }
    pub(crate) fn matches_handoff(&self, sha256: &str, deadline: OffsetDateTime) -> bool {
        use sha2::{Digest, Sha256};
        deadline <= self.expires && format!("{:x}", Sha256::digest(self.raw.as_bytes())) == sha256
    }

    pub(crate) fn parse(raw: &str, now: OffsetDateTime) -> io::Result<Self> {
        if raw.is_empty()
            || raw.len() > 4096
            || !raw.is_ascii()
            || raw
                .bytes()
                .any(|b| b.is_ascii_control() || b == b' ' || b == b'#' || b == b'?')
        {
            return Err(invalid());
        }
        let encoded = raw.as_bytes();
        let mut i = 0;
        while i < encoded.len() {
            if encoded[i] == b'%' {
                if i + 2 >= encoded.len()
                    || !encoded[i + 1].is_ascii_hexdigit()
                    || !encoded[i + 2].is_ascii_hexdigit()
                {
                    return Err(invalid());
                }
                i += 3;
            } else {
                i += 1;
            }
        }
        let url = Url::parse(&format!("https://example.invalid/?{raw}")).map_err(|_| invalid())?;
        let mut fields = BTreeMap::new();
        for (key, value) in url.query_pairs() {
            if !matches!(
                key.as_ref(),
                "sp" | "st"
                    | "se"
                    | "spr"
                    | "sv"
                    | "sr"
                    | "sig"
                    | "skoid"
                    | "sktid"
                    | "skt"
                    | "ske"
                    | "sks"
                    | "skv"
            ) || value.is_empty()
                || fields
                    .insert(key.into_owned(), value.into_owned())
                    .is_some()
            {
                return Err(invalid());
            }
        }
        let get = |key: &str| fields.get(key).map(String::as_str).ok_or_else(invalid);
        if get("sp")? != "rcwdl"
            || get("sr")? != "c"
            || get("spr")? != "https"
            || get("sks")? != "b"
        {
            return Err(invalid());
        }
        for name in ["skoid", "sktid"] {
            uuid::Uuid::parse_str(get(name)?).map_err(|_| invalid())?;
        }
        for name in ["sv", "skv"] {
            let v = get(name)?.as_bytes();
            if v.len() != 10
                || v[4] != b'-'
                || v[7] != b'-'
                || v.iter()
                    .enumerate()
                    .any(|(i, c)| i != 4 && i != 7 && !c.is_ascii_digit())
            {
                return Err(invalid());
            }
        }
        let parse = |key| parse_sas_time(get(key)?);
        let (start, end, delegation_start, delegation_end) =
            (parse("st")?, parse("se")?, parse("skt")?, parse("ske")?);
        if start > now
            || end <= now
            || end > now + Duration::hours(24)
            || delegation_start > start
            || delegation_end < end
            || delegation_end - delegation_start > Duration::days(7)
        {
            return Err(invalid());
        }
        let signature = get("sig")?;
        if signature.len() != 44
            || !signature.ends_with('=')
            || !signature.as_bytes()[..43]
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'+' | b'/'))
        {
            return Err(invalid());
        }
        let encoded_signature = raw
            .split('&')
            .find_map(|pair| pair.strip_prefix("sig="))
            .ok_or_else(invalid)?;
        Ok(Self {
            raw: raw.to_owned(),
            expires: end,
            signature: signature.to_owned(),
            encoded_signature: encoded_signature.to_owned(),
        })
    }
}

pub struct SasConnector {
    pub inner: Arc<dyn HttpConnector>,
    pub token: Arc<SasToken>,
    pub account: String,
    pub container: String,
}
impl fmt::Debug for SasConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SasConnector([redacted])")
    }
}
impl HttpConnector for SasConnector {
    fn connect(&self, opts: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(SasService {
            inner: self.inner.connect(opts)?,
            token: self.token.clone(),
            account: self.account.clone(),
            container: self.container.clone(),
        }))
    }
}
struct SasService {
    inner: HttpClient,
    token: Arc<SasToken>,
    account: String,
    container: String,
}
impl fmt::Debug for SasService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SasService([redacted])")
    }
}
#[async_trait]
impl HttpService for SasService {
    async fn call(&self, mut request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        const COPY_MARKER: &str = "x-g02-internal-sync-copy";
        let source = request.headers().get("x-ms-copy-source");
        let marked = request.headers().get_all(COPY_MARKER).iter().count() == 1
            && request
                .headers()
                .get(COPY_MARKER)
                .is_some_and(|h| h == "put-from-url");
        if source.is_some() != marked || request.headers().contains_key(COPY_MARKER) != marked {
            return Err(denied());
        }
        if marked {
            let source = source.and_then(|v| v.to_str().ok()).ok_or_else(denied)?;
            let parsed = Url::parse(source).map_err(|_| denied())?;
            let expected_host = format!("{}.blob.core.windows.net", self.account);
            let expected_prefix = format!("/{}/", self.container);
            let safe_path = parsed.path().starts_with(&expected_prefix)
                && parsed.path().len() > expected_prefix.len()
                && parsed
                    .path()
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
                && !parsed.path().split('/').any(|p| p == "." || p == "..");
            let source_etag = request
                .headers()
                .get("x-ms-source-if-match")
                .and_then(|v| v.to_str().ok());
            let safe_etag = source_etag.is_some_and(|v| {
                let b = v.as_bytes();
                (3..=512).contains(&b.len())
                    && b.first() == Some(&b'"')
                    && b.last() == Some(&b'"')
                    && b[1..b.len() - 1]
                        .iter()
                        .all(|x| *x == 0x21 || (0x23..=0x7e).contains(x))
            });
            if request.method().as_str() != "PUT"
                || request.body().content_length() != 0
                || request.headers().get_all("content-length").iter().count() != 1
                || request
                    .headers()
                    .get("content-length")
                    .is_none_or(|h| h != "0")
                || request.headers().get_all("x-ms-blob-type").iter().count() != 1
                || !safe_etag
                || request
                    .headers()
                    .contains_key("x-ms-copy-source-authorization")
                || request.headers().contains_key("if-match")
                || request.headers().get_all("if-none-match").iter().count() > 1
                || request
                    .headers()
                    .get("if-none-match")
                    .is_some_and(|h| h != "*")
                || request.headers().get_all("x-ms-copy-source").iter().count() != 1
                || request
                    .headers()
                    .get_all("x-ms-source-if-match")
                    .iter()
                    .count()
                    != 1
                || request
                    .headers()
                    .get("x-ms-blob-type")
                    .is_none_or(|h| h != "BlockBlob")
                || request.headers().contains_key("x-ms-requires-sync")
                || parsed.scheme() != "https"
                || parsed.host_str() != Some(expected_host.as_str())
                || parsed.port().is_some()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.query().is_some()
                || parsed.fragment().is_some()
                || !safe_path
                || source.len() + 1 + self.token.raw.len() > 2048
                || parsed.as_str() != source
            {
                return Err(denied());
            }
            let secret_source = format!("{source}?{}", self.token.raw);
            let mut value = secret_source
                .parse::<reqwest::header::HeaderValue>()
                .map_err(|_| denied())?;
            value.set_sensitive(true);
            request.headers_mut().insert("x-ms-copy-source", value);
            request.headers_mut().remove(COPY_MARKER);
        }
        let uri = request.uri();
        let host = format!("{}.blob.core.windows.net", self.account);
        let prefix = format!("/{}/", self.container);
        let path = uri.path();
        let container_path = format!("/{}", self.container);
        let in_scope = (path == container_path && request.method().as_str() == "GET")
            || (path.starts_with(&prefix) && path.len() > prefix.len());
        if OffsetDateTime::now_utc() >= self.token.expires
            || uri.scheme_str() != Some("https")
            || uri.authority().map(|a| a.as_str()) != Some(host.as_str())
            || !in_scope
            || !path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
            || path.split('/').any(|s| s == "." || s == "..")
        {
            return Err(denied());
        }
        let original = uri.query().unwrap_or("");
        if original.split('&').any(|pair| {
            let key = pair.split('=').next().unwrap_or("");
            key.contains('%')
                || matches!(
                    key,
                    "sig"
                        | "sp"
                        | "se"
                        | "st"
                        | "sr"
                        | "sv"
                        | "spr"
                        | "skoid"
                        | "sktid"
                        | "skt"
                        | "ske"
                        | "sks"
                        | "skv"
                )
        }) {
            return Err(denied());
        }
        let sep = if original.is_empty() { "?" } else { "&" };
        let base = uri.to_string();
        let base = if original.is_empty() {
            base.trim_end_matches('?')
        } else {
            base.as_str()
        };
        *request.uri_mut() = format!("{base}{sep}{}", self.token.raw)
            .parse()
            .map_err(|_| denied())?;
        let mut response = self.inner.execute(request).await.map_err(|_| denied())?;
        // Never expose provider error bodies or reflected secret-bearing headers.
        if response.headers().values().any(|h| {
            h.to_str().is_ok_and(|v| {
                v.contains(&self.token.signature)
                    || v.contains(&self.token.encoded_signature)
                    || v.contains(&self.token.raw)
            })
        }) {
            return Err(denied());
        }
        if !response.status().is_success() {
            *response.body_mut() = Vec::<u8>::new().into();
            response.headers_mut().remove("content-length");
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::{
        self as os,
        azure::MicrosoftAzureBuilder,
        client::{HttpResponse, HttpService},
        path::Path,
        ObjectStore, PutMode, PutOptions, RetryConfig,
    };
    use std::{
        os::unix::fs::DirBuilderExt,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Mutex,
        },
    };
    const RUN: &str = "05ee9f39-ef2b-4a88-b75c-942a5c8a84f6";
    const MARKER: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    fn token(now: OffsetDateTime) -> String {
        let fmt = |v: OffsetDateTime| v.format(&Rfc3339).unwrap();
        let start = fmt(now - Duration::minutes(1));
        let end = fmt(now + Duration::hours(1));
        format!("sp=rcwdl&st={start}&se={end}&spr=https&sv=2023-11-03&sr=c&sig=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA%3D&skoid=4fb2d0b1-1f54-4848-8335-f3e1e0cbfa11&sktid=11812061-9aa7-4ef9-850c-1fa5c8e41983&skt={start}&ske={end}&sks=b&skv=2023-11-03")
    }
    #[test]
    fn token_validation_rejects_wrong_scope_expiry_and_ambiguity() {
        let now = OffsetDateTime::now_utc();
        let good = token(now);
        assert!(SasToken::parse(&good, now).is_ok());
        let start = (now - Duration::minutes(2))
            .replace_second(0)
            .unwrap()
            .replace_nanosecond(0)
            .unwrap();
        let end = (now + Duration::hours(1))
            .replace_second(0)
            .unwrap()
            .replace_nanosecond(0)
            .unwrap();
        let rfc3339 = |value: OffsetDateTime| value.format(&Rfc3339).unwrap();
        let minute = |value: OffsetDateTime| format!("{}Z", &rfc3339(value)[..16]);
        let minute_precision = format!(
            "sp=rcwdl&st={}&se={}&spr=https&sv=2023-11-03&sr=c&sig=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA%3D&skoid=4fb2d0b1-1f54-4848-8335-f3e1e0cbfa11&sktid=11812061-9aa7-4ef9-850c-1fa5c8e41983&skt={}&ske={}&sks=b&skv=2023-11-03",
            minute(start),
            minute(end),
            rfc3339(start),
            rfc3339(end)
        );
        assert!(SasToken::parse(&minute_precision, now).is_ok());
        for bad in [
            good.replace("sr=c", "sr=b"),
            good.replace("spr=https", "spr=https%2Chttp"),
            good.replace("sp=rcwdl", "sp=rcwdlx"),
            format!("{good}&sr=c"),
            good.replace("sks=b", "sks=f"),
            good.replace("%3D", "%XX"),
            good.replace("sktid=", "other="),
            token(now - Duration::hours(2)),
            token(now + Duration::hours(2)),
        ] {
            let err = SasToken::parse(&bad, now).err().unwrap();
            assert!(!format!("{err:?}").contains(MARKER));
        }
    }
    #[derive(Debug)]
    struct FakeConnector {
        calls: Arc<AtomicUsize>,
        uris: Arc<Mutex<Vec<String>>>,
        status: u16,
        reflected: String,
    }
    impl HttpConnector for FakeConnector {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(Fake {
                calls: self.calls.clone(),
                uris: self.uris.clone(),
                status: self.status,
                reflected: self.reflected.clone(),
            }))
        }
    }
    #[derive(Debug)]
    struct Fake {
        calls: Arc<AtomicUsize>,
        uris: Arc<Mutex<Vec<String>>>,
        status: u16,
        reflected: String,
    }
    #[async_trait]
    impl HttpService for Fake {
        async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.uris.lock().unwrap().push(request.uri().to_string());
            assert!(request.headers().contains_key("x-ms-version"));
            let mut response = HttpResponse::new(self.reflected.as_bytes().to_vec().into());
            *response.status_mut() = self.status.try_into().unwrap();
            response
                .headers_mut()
                .insert("etag", "\"v1\"".parse().unwrap());
            Ok(response)
        }
    }
    fn directory() -> std::path::PathBuf {
        let root = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("g02-sas-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        root
    }
    #[test]
    fn configured_sas_store_caps_before_metrics_and_transport() {
        const CHILD: &str = "ROCKSTREAM_G02_SAS_BUDGET_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok("1") {
            let calls = Arc::new(AtomicUsize::new(0));
            let metrics = Arc::new(crate::http_metrics::HttpMetrics::default());
            let store = crate::store_from_env(
                metrics.clone(),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                None,
                None,
                Some(Arc::new(FakeConnector {
                    calls: calls.clone(),
                    uris: Arc::default(),
                    status: 412,
                    reflected: String::new(),
                })),
            )
            .unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let path = Path::from("probe");
                for (value, expected_calls) in [("xx", 0), ("x", 1), ("x", 1)] {
                    let result = store
                        .put_opts(&path, value.into(), PutMode::Create.into())
                        .await;
                    assert!(result.is_err());
                    assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
                    assert_eq!(
                        metrics
                            .class_snapshot()
                            .iter()
                            .map(|row| row.attempts)
                            .sum::<u64>(),
                        expected_calls as u64,
                    );
                }
            });
            return;
        }

        use std::os::unix::fs::PermissionsExt;
        let root = directory();
        let credential = root.join("token");
        std::fs::write(&credential, token(OffsetDateTime::now_utc())).unwrap();
        std::fs::set_permissions(&credential, std::fs::Permissions::from_mode(0o600)).unwrap();
        let journal = root.join("journal");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&journal)
            .unwrap();
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .args([
                "--exact",
                "sas_auth::tests::configured_sas_store_caps_before_metrics_and_transport",
            ])
            .env(CHILD, "1")
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env("ROCKSTREAM_G02_AZURE_AUTH", "delegation-sas")
            .env("ROCKSTREAM_G02_AZURE_SAS_FILE", credential)
            .env("ROCKSTREAM_G02_JOURNAL_DIR", journal)
            .env("ROCKSTREAM_G02_RUN_ID", RUN)
            .env("ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS", "1")
            .env("ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES", "1")
            .env(
                "ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT",
                "1024",
            )
            .env("AZURE_STORAGE_ACCOUNT", crate::azure_target::ACCOUNT)
            .env("AZURE_STORAGE_CONTAINER", crate::azure_target::CONTAINER)
            .output();
        std::fs::remove_dir_all(root).unwrap();
        let result = result.unwrap();
        assert!(
            result.status.success(),
            "{} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }
    #[tokio::test]
    async fn sdk_attaches_sas_below_journal_and_redacts_status_errors() {
        let root = directory();
        let now = OffsetDateTime::now_utc();
        let raw = token(now);
        let sas = Arc::new(SasToken::parse(&raw, now).unwrap());
        let run = uuid::Uuid::parse_str(RUN).unwrap();
        let container = format!("rockstream-g02-{RUN}");
        let calls = Arc::new(AtomicUsize::new(0));
        let uris = Arc::new(Mutex::new(Vec::new()));
        let transport = SasConnector {
            inner: Arc::new(FakeConnector {
                calls: calls.clone(),
                uris: uris.clone(),
                status: 412,
                reflected: raw.clone(),
            }),
            token: sas,
            account: "testaccount".into(),
            container: container.clone(),
        };
        let journal =
            Arc::new(crate::mutation_journal::MutationJournal::create(&root, run).unwrap());
        let metrics = Arc::new(crate::http_metrics::HttpMetrics::default());
        let connection = crate::mutation_journal::JournalConnector {
            inner: Arc::new(crate::http_metrics::CountingConnector {
                inner: Arc::new(transport),
                metrics: metrics.clone(),
            }),
            journal: journal.clone(),
            force_ambiguous: true,
        };
        let store = MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name(container)
            .with_sas_authorization(Vec::<(String, String)>::new())
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_http_connector(connection)
            .build()
            .unwrap();
        let store = crate::sas_redact::RedactedStore(Arc::new(store));
        let result = store
            .put_opts(
                &Path::from(format!("rockstream-g02-{RUN}/x")),
                "x".into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, Err(os::Error::AlreadyExists { .. })));
        let err = result.unwrap_err();
        let display = format!("{err:?} {err}");
        assert!(!display.contains(MARKER) && !display.contains(&raw));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let wire = uris.lock().unwrap();
        assert!(wire[0].contains("sr=c") && wire[0].contains("sig="));
        drop(wire);
        drop(store);
        drop(journal);
        let file = std::fs::read_dir(&root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let text = std::fs::read_to_string(file).unwrap();
        assert!(text.contains("\"state\":\"ambiguous\""));
        assert!(!text.contains(MARKER) && !text.contains(&raw) && !text.contains("sig="));
        assert!(
            metrics
                .class_snapshot()
                .iter()
                .map(|x| x.attempts)
                .sum::<u64>()
                == 1
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn token_file_requires_private_regular_nonsymlink() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let root = directory();
        let file = root.join("token");
        std::fs::write(&file, token(OffsetDateTime::now_utc())).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(SasToken::from_file(&file, OffsetDateTime::now_utc()).is_ok());
        let link = root.join("link");
        symlink(&file, &link).unwrap();
        assert!(SasToken::from_file(&link, OffsetDateTime::now_utc()).is_err());
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(SasToken::from_file(&file, OffsetDateTime::now_utc()).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn scope_and_existing_auth_query_are_rejected_before_dispatch() {
        let now = OffsetDateTime::now_utc();
        let calls = Arc::new(AtomicUsize::new(0));
        let uris = Arc::new(Mutex::new(Vec::new()));
        let connector = SasConnector {
            inner: Arc::new(FakeConnector {
                calls: calls.clone(),
                uris,
                status: 200,
                reflected: String::new(),
            }),
            token: Arc::new(SasToken::parse(&token(now), now).unwrap()),
            account: "testaccount".into(),
            container: format!("rockstream-g02-{RUN}"),
        };
        let client = connector.connect(&ClientOptions::default()).unwrap();
        for url in [
            format!("https://testaccount.blob.core.windows.net/rockstream-g02-{RUN}-sibling/x"),
            format!("https://other.blob.core.windows.net/rockstream-g02-{RUN}/x"),
            format!("http://testaccount.blob.core.windows.net/rockstream-g02-{RUN}/x"),
            format!("https://testaccount.blob.core.windows.net/rockstream-g02-{RUN}/%2e%2e/x"),
            format!("https://testaccount.blob.core.windows.net/rockstream-g02-{RUN}/x?sig=foo"),
        ] {
            let mut request = HttpRequest::new(Vec::<u8>::new().into());
            *request.uri_mut() = url.parse().unwrap();
            assert!(client.execute(request).await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
