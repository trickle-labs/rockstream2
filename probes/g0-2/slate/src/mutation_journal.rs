//! Per-HTTP-attempt evidence only; not a cleanup or quiescence barrier.

#[allow(dead_code)]
#[path = "dispatch_cap.rs"]
pub mod dispatch_cap;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use slatedb::object_store::{
    client::{
        ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
        HttpResponse, HttpService,
    },
    Result,
};
use std::{
    fs::File,
    io::{self, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex},
};

const JOURNAL_BYTES_LIMIT: usize = 8 * 1024 * 1024;

#[derive(Debug)]
pub struct OneShotConnector(reqwest::Client);

impl OneShotConnector {
    pub fn new(allow_http: bool) -> std::result::Result<Self, reqwest::Error> {
        Ok(Self(
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .no_proxy()
                .http1_only()
                .pool_max_idle_per_host(0)
                .https_only(!allow_http)
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
        ))
    }
}

impl HttpConnector for OneShotConnector {
    fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(self.0.clone()))
    }
}

#[derive(Debug)]
struct State {
    file: File,
    failed: bool,
    bytes_written: usize,
}

#[derive(Debug)]
pub struct MutationJournal {
    state: Mutex<State>,
    directory: File,
    directory_path: PathBuf,
    file_name: String,
}

pub(crate) fn trusted_directory(path: &Path) -> io::Result<File> {
    use rustix::fs::{open, openat, Mode, OFlags};
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut parts = path.components();
    if parts.next() != Some(Component::RootDir) {
        return Err(io::Error::other("journal directory path must be absolute"));
    }
    let mut current = File::from(open("/", flags, Mode::empty())?);
    for part in parts {
        let Component::Normal(name) = part else {
            return Err(io::Error::other("invalid journal directory path"));
        };
        let metadata = current.metadata()?;
        let uid = rustix::process::geteuid().as_raw();
        if (metadata.uid() != 0 && metadata.uid() != uid)
            || (metadata.mode() & 0o022 != 0 && metadata.mode() & 0o1000 == 0)
        {
            return Err(io::Error::other("journal parent directory is not trusted"));
        }
        current = File::from(openat(&current, name, flags, Mode::empty())?);
    }
    let metadata = current.metadata()?;
    if metadata.uid() != rustix::process::geteuid().as_raw() || metadata.mode() & 0o077 != 0 {
        return Err(io::Error::other(
            "journal directory must be private and owned by the writer",
        ));
    }
    Ok(current)
}

impl MutationJournal {
    pub fn create(directory: &Path, run: uuid::Uuid) -> io::Result<Self> {
        use rustix::fs::{openat, Mode, OFlags};
        let directory_handle = trusted_directory(directory)?;
        let name = format!("{run}-{}.jsonl", uuid::Uuid::new_v4());
        let file = File::from(openat(
            &directory_handle,
            name.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        file.sync_all()?;
        directory_handle.sync_all()?;
        let journal = Self {
            state: Mutex::new(State {
                file,
                failed: false,
                bytes_written: 0,
            }),
            directory: directory_handle,
            directory_path: directory.to_owned(),
            file_name: name,
        };
        journal.record(&format!(
            "{{\"version\":1,\"event\":\"run\",\"run_id\":\"{run}\"}}\n"
        ))?;
        Ok(journal)
    }

    fn record(&self, line: &str) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("journal lock poisoned"))?;
        if state.failed {
            return Err(io::Error::other("journal unavailable"));
        }
        if self.verify_binding(&state.file).is_err() {
            state.failed = true;
            return Err(io::Error::other("journal binding changed"));
        }
        let Some(next) = state
            .bytes_written
            .checked_add(line.len())
            .filter(|size| *size <= JOURNAL_BYTES_LIMIT)
        else {
            state.failed = true;
            return Err(io::Error::other("journal capacity exhausted"));
        };
        let result = state
            .file
            .write_all(line.as_bytes())
            .and_then(|()| state.file.sync_all());
        if result.is_err() {
            state.failed = true;
        } else {
            state.bytes_written = next;
        }
        result
    }

    fn verify_binding(&self, file: &File) -> io::Result<()> {
        use rustix::fs::{openat, Mode, OFlags};
        let current = trusted_directory(&self.directory_path)?;
        let anchored = self.directory.metadata()?;
        let resolved = current.metadata()?;
        if (anchored.dev(), anchored.ino()) != (resolved.dev(), resolved.ino()) {
            return Err(io::Error::other("journal directory changed"));
        }
        let at_path = File::from(openat(
            &self.directory,
            self.file_name.as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let actual = file.metadata()?;
        let resolved = at_path.metadata()?;
        if !actual.is_file()
            || actual.nlink() != 1
            || actual.uid() != rustix::process::geteuid().as_raw()
            || actual.permissions().mode() & 0o077 != 0
            || (actual.dev(), actual.ino()) != (resolved.dev(), resolved.ino())
        {
            return Err(io::Error::other("journal file changed"));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct JournalConnector {
    pub inner: Arc<dyn HttpConnector>,
    pub journal: Arc<MutationJournal>,
    pub force_ambiguous: bool,
}

impl HttpConnector for JournalConnector {
    fn connect(&self, options: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(JournalService {
            inner: self.inner.connect(options)?,
            journal: self.journal.clone(),
            force_ambiguous: self.force_ambiguous,
        }))
    }
}

#[derive(Debug)]
struct JournalService {
    inner: HttpClient,
    journal: Arc<MutationJournal>,
    force_ambiguous: bool,
}

fn journal_error() -> HttpError {
    HttpError::new(
        HttpErrorKind::Unknown,
        io::Error::other("mutation journal unavailable"),
    )
}

fn sanitize_transport_error(error: HttpError) -> HttpError {
    HttpError::new(error.kind(), io::Error::other("Azure transport error"))
}

#[async_trait]
impl HttpService for JournalService {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let method = request.method().as_str();
        if method == "GET" || method == "HEAD" {
            return self
                .inner
                .execute(request)
                .await
                .map_err(sanitize_transport_error);
        }
        if !matches!(method, "PUT" | "POST" | "PATCH" | "DELETE") {
            return Err(journal_error());
        }
        let id = uuid::Uuid::new_v4();
        let is_copy = request.headers().contains_key("x-ms-copy-source");
        // Query-bearing mutations may be multipart or other multi-step operations.
        let has_query = request.uri().query().is_some();
        // The query and all headers may contain credentials; neither is persisted.
        let path_hash = format!("{:x}", Sha256::digest(request.uri().path().as_bytes()));
        let size = request.body().content_length();
        self.journal.record(&format!("{{\"version\":1,\"event\":\"dispatch\",\"id\":\"{id}\",\"method\":\"{method}\",\"path_sha256\":\"{path_hash}\",\"body_bytes\":{size}}}\n")).map_err(|_| journal_error())?;
        let result = self.inner.execute(request).await;
        let (state, status) = match &result {
            Ok(response) => {
                let status = response.status().as_u16();
                let copy_pending = response
                    .headers()
                    .get("x-ms-copy-status")
                    .is_some_and(|v| v != "success");
                let terminal = !self.force_ambiguous
                    && !is_copy
                    && !copy_pending
                    && !has_query
                    && matches!(
                        status,
                        200 | 201 | 204 | 400 | 401 | 403 | 404 | 409 | 412 | 413 | 415 | 422
                    );
                (
                    if terminal { "terminal" } else { "ambiguous" },
                    status.to_string(),
                )
            }
            Err(_) => ("ambiguous", "null".to_owned()),
        };
        self.journal.record(&format!("{{\"version\":1,\"event\":\"outcome\",\"id\":\"{id}\",\"state\":\"{state}\",\"status\":{status}}}\n")).map_err(|_| journal_error())?;
        result.map_err(sanitize_transport_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Read,
        net::{SocketAddr, TcpListener},
        os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
        path::PathBuf,
        process::{Command, Stdio},
        sync::atomic::{AtomicUsize, Ordering},
        time::{Duration, Instant},
    };

    #[derive(Debug)]
    struct FakeService {
        calls: Arc<AtomicUsize>,
        status: u16,
        error: bool,
        marker: Option<PathBuf>,
        fail_journal: Option<Arc<MutationJournal>>,
    }

    #[derive(Debug)]
    struct FakeConnector(Arc<AtomicUsize>);
    impl HttpConnector for FakeConnector {
        fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
            Ok(HttpClient::new(fake(self.0.clone(), 201, false)))
        }
    }

    #[async_trait]
    impl HttpService for FakeService {
        async fn call(&self, _: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if let Some(marker) = &self.marker {
                std::fs::write(marker, "entered").unwrap();
                std::future::pending::<()>().await;
            }
            if let Some(journal) = &self.fail_journal {
                journal.state.lock().unwrap().file = File::open("/dev/null").unwrap();
            }
            if self.error {
                return Err(HttpError::new(
                    HttpErrorKind::Unknown,
                    io::Error::other("secret-from-transport"),
                ));
            }
            let mut response = HttpResponse::new(Vec::<u8>::new().into());
            *response.status_mut() = self.status.try_into().unwrap();
            response
                .headers_mut()
                .insert("etag", "\"v1\"".parse().unwrap());
            Ok(response)
        }
    }

    fn directory() -> PathBuf {
        let path = std::fs::canonicalize(std::env::temp_dir())
            .unwrap()
            .join(format!("g02-journal-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        path
    }

    fn contents(dir: &Path) -> String {
        let files: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
            .collect();
        assert_eq!(files.len(), 1);
        std::fs::read_to_string(&files[0]).unwrap()
    }

    fn request(method: &str) -> HttpRequest {
        let mut request = HttpRequest::new("body-secret".to_owned().into());
        *request.method_mut() = method.parse().unwrap();
        *request.uri_mut() = "https://example.invalid/container/run/key".parse().unwrap();
        request
            .headers_mut()
            .insert("authorization", "header-secret".parse().unwrap());
        request
    }

    fn service(journal: Arc<MutationJournal>, fake: FakeService) -> JournalService {
        JournalService {
            inner: HttpClient::new(fake),
            journal,
            force_ambiguous: false,
        }
    }

    #[tokio::test]
    async fn sas_force_ambiguous_even_without_query() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let guarded = JournalService {
            inner: HttpClient::new(fake(Arc::new(AtomicUsize::new(0)), 201, false)),
            journal,
            force_ambiguous: true,
        };
        assert_eq!(
            guarded
                .call(request("PUT"))
                .await
                .unwrap()
                .status()
                .as_u16(),
            201
        );
        assert!(contents(&dir).contains("\"state\":\"ambiguous\""));
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn fake(calls: Arc<AtomicUsize>, status: u16, error: bool) -> FakeService {
        FakeService {
            calls,
            status,
            error,
            marker: None,
            fail_journal: None,
        }
    }

    fn redirect_server() -> (SocketAddr, std::thread::JoinHandle<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let thread = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut count = 0;
            while Instant::now() < deadline && count < 2 {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(1)))
                            .unwrap();
                        let mut buf = [0; 4096];
                        let len = stream.read(&mut buf).unwrap();
                        let request = std::str::from_utf8(&buf[..len]).unwrap();
                        count += 1;
                        let response = if request.starts_with("PUT /start ") {
                            format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{addr}/target\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        } else {
                            assert!(request.starts_with("PUT /target "));
                            "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
                        };
                        stream.write_all(response.as_bytes()).unwrap();
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("loopback accept failed: {error}"),
                }
            }
            count
        });
        (addr, thread)
    }

    #[tokio::test]
    async fn transport_does_not_follow_redirect_and_control_detects_follow() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let connector = OneShotConnector::new(true).unwrap();
        let guarded = JournalService {
            inner: HttpClient::new(connector.0),
            journal,
            force_ambiguous: false,
        };
        let (addr, server) = redirect_server();
        let mut req = request("PUT");
        *req.uri_mut() = format!("http://{addr}/start").parse().unwrap();
        let response = guarded.call(req).await.unwrap();
        assert_eq!(response.status().as_u16(), 307);
        assert_eq!(server.join().unwrap(), 1);
        let log = contents(&dir);
        assert_eq!(log.matches("\"event\":\"dispatch\"").count(), 1);
        assert!(log.contains("\"state\":\"ambiguous\""));
        assert!(log.contains("\"status\":307"));
        std::fs::remove_dir_all(dir).unwrap();

        // A default redirect-following client must reach the second endpoint.
        let (addr, server) = redirect_server();
        let client = HttpClient::new(reqwest::Client::builder().no_proxy().build().unwrap());
        let mut req = request("PUT");
        *req.uri_mut() = format!("http://{addr}/start").parse().unwrap();
        assert_eq!(client.execute(req).await.unwrap().status().as_u16(), 204);
        assert_eq!(server.join().unwrap(), 2);
    }

    #[tokio::test]
    async fn moved_directory_and_replaced_file_block_dispatch() {
        for replacement in ["directory", "symlink", "file"] {
            let dir = directory();
            let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
            let moved = dir.with_extension("moved");
            if replacement != "directory" {
                let path = dir.join(&journal.file_name);
                std::fs::rename(&path, dir.join("moved-file")).unwrap();
                if replacement == "symlink" {
                    std::os::unix::fs::symlink(dir.join("moved-file"), path).unwrap();
                } else {
                    std::fs::write(path, "replacement").unwrap();
                }
            } else {
                std::fs::rename(&dir, &moved).unwrap();
                std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
            }
            let calls = Arc::new(AtomicUsize::new(0));
            let guarded = service(journal, fake(calls.clone(), 201, false));
            assert!(guarded.call(request("PUT")).await.is_err());
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            std::fs::remove_dir_all(&dir).unwrap();
            if replacement == "directory" {
                std::fs::remove_dir_all(moved).unwrap();
            }
        }
    }

    #[test]
    fn journal_requires_private_directory_and_creates_private_file() {
        let dir = directory();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(MutationJournal::create(&dir, uuid::Uuid::new_v4()).is_err());
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let _journal = MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap();
        let path = std::fs::read_dir(&dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o077,
            0
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_symlink_and_untrusted_ancestor() {
        let dir = directory();
        let link = dir.with_extension("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        assert!(MutationJournal::create(&link, uuid::Uuid::new_v4()).is_err());
        std::fs::remove_file(&link).unwrap();
        let child = dir.join("child");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&child)
            .unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert!(MutationJournal::create(&child, uuid::Uuid::new_v4()).is_err());
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn unknown_method_is_not_dispatched() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let guarded = service(journal, fake(calls.clone(), 200, false));
        assert!(guarded.call(request("OPTIONS")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(!contents(&dir).contains("\"event\":\"dispatch\""));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn terminal_and_ambiguous_attempts_are_durable_and_redacted() {
        for (status, error, expected) in [
            (201, false, "terminal"),
            (412, false, "terminal"),
            (202, false, "ambiguous"),
            (408, false, "ambiguous"),
            (429, false, "ambiguous"),
            (503, false, "ambiguous"),
            (0, true, "ambiguous"),
        ] {
            let dir = directory();
            let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
            let calls = Arc::new(AtomicUsize::new(0));
            let result = service(journal, fake(calls.clone(), status, error))
                .call(request("PUT"))
                .await;
            assert_eq!(result.is_err(), error);
            if let Err(error) = result {
                assert!(!error.to_string().contains("secret-from-transport"));
            }
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            let log = contents(&dir);
            assert_eq!(log.lines().count(), 3);
            assert!(log.contains("\"event\":\"dispatch\""));
            assert!(log.contains(&format!("\"state\":\"{expected}\"")));
            let ids: Vec<_> = log
                .lines()
                .filter_map(|line| {
                    line.split_once("\"id\":\"")
                        .map(|(_, tail)| tail.split('"').next().unwrap())
                })
                .collect();
            assert_eq!(ids.len(), 2);
            assert_eq!(ids[0], ids[1]);
            let expected_path = format!("{:x}", Sha256::digest(b"/container/run/key"));
            assert!(log.contains(&expected_path));
            for secret in [
                "query-secret",
                "header-secret",
                "body-secret",
                "secret-from-transport",
                "/container/run/key",
            ] {
                assert!(!log.contains(secret));
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[tokio::test]
    async fn copy_is_ambiguous_even_on_success_response() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let guarded = service(journal, fake(calls.clone(), 201, false));
        let mut copy = request("PUT");
        copy.headers_mut().insert(
            "x-ms-copy-source",
            "https://example.invalid/other?sig=copy-secret"
                .parse()
                .unwrap(),
        );
        guarded.call(copy).await.unwrap();
        let log = contents(&dir);
        assert!(log.contains("\"state\":\"ambiguous\""));
        assert!(!log.contains("copy-secret"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn query_bearing_mutation_is_ambiguous_and_never_logs_query() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let guarded = service(journal, fake(calls, 201, false));
        let mut multipart = request("PUT");
        *multipart.uri_mut() =
            "https://example.invalid/container/run/key?comp=block&sig=query-secret"
                .parse()
                .unwrap();
        guarded.call(multipart).await.unwrap();
        let log = contents(&dir);
        assert!(log.contains("\"state\":\"ambiguous\""));
        assert!(!log.contains("query-secret"));
        assert!(!log.contains("comp=block"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn azure_adapter_mutation_uses_journal_connector() {
        use slatedb::object_store::{azure::MicrosoftAzureBuilder, path::Path, ObjectStoreExt};
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let store = MicrosoftAzureBuilder::new()
            .with_account("testaccount")
            .with_container_name("test-container")
            .with_access_key("MDEyMzQ1Njc4OWFiY2RlZg==")
            .with_http_connector(JournalConnector {
                inner: Arc::new(FakeConnector(calls.clone())),
                journal,
                force_ambiguous: false,
            })
            .build()
            .unwrap();
        store
            .put(&Path::from("run/object"), "test".into())
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let log = contents(&dir);
        assert!(log.contains("\"event\":\"dispatch\""));
        assert!(log.contains("\"state\":\"terminal\""));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn journal_failure_stops_dispatch_and_outcome_failure_stops_later_writes() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        journal.state.lock().unwrap().file = File::open("/dev/null").unwrap();
        let guarded = service(journal, fake(calls.clone(), 201, false));
        assert!(guarded.call(request("PUT")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        std::fs::remove_dir_all(dir).unwrap();

        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut transport = fake(calls.clone(), 201, false);
        transport.fail_journal = Some(journal.clone());
        let guarded = service(journal, transport);
        assert!(guarded.call(request("PUT")).await.is_err());
        assert!(guarded.call(request("PUT")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let log = contents(&dir);
        assert!(log.contains("\"event\":\"dispatch\""));
        assert!(!log.contains("\"event\":\"outcome\""));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn journal_capacity_exhaustion_stops_dispatch() {
        let dir = directory();
        let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
        journal.state.lock().unwrap().bytes_written = JOURNAL_BYTES_LIMIT;
        let calls = Arc::new(AtomicUsize::new(0));
        let guarded = service(journal, fake(calls.clone(), 201, false));
        assert!(guarded.call(request("PUT")).await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn writer_sigkill_leaves_dispatch_unresolved() {
        const CHILD: &str = "ROCKSTREAM_G02_JOURNAL_TEST_CHILD";
        if let Ok(value) = std::env::var(CHILD) {
            let dir = PathBuf::from(value);
            let journal = Arc::new(MutationJournal::create(&dir, uuid::Uuid::new_v4()).unwrap());
            let calls = Arc::new(AtomicUsize::new(0));
            let mut transport = fake(calls, 201, false);
            transport.marker = Some(dir.join("entered"));
            tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(service(journal, transport).call(request("PUT")))
                .unwrap();
            panic!("pending transport unexpectedly returned");
        }
        let dir = directory();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "mutation_journal::tests::writer_sigkill_leaves_dispatch_unresolved",
            ])
            .env(CHILD, &dir)
            .env_remove("AZURE_STORAGE_ACCESS_KEY")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dir.join("entered").exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let entered = dir.join("entered").exists();
        child.kill().unwrap();
        let status = child.wait().unwrap();
        assert!(entered, "child did not reach transport");
        assert_eq!(status.signal(), Some(9));
        let log = contents(&dir);
        assert!(log.contains("\"event\":\"dispatch\""));
        assert!(!log.contains("\"event\":\"outcome\""));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn supervisor_records_sigkill_and_delayed_response() {
        const CHILD: &str = "ROCKSTREAM_G02_SUPERVISOR_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok("1") {
            let dir = PathBuf::from(std::env::var("ROCKSTREAM_G02_JOURNAL_DIR").unwrap());
            let run =
                uuid::Uuid::parse_str(&std::env::var("ROCKSTREAM_G02_RUN_ID").unwrap()).unwrap();
            let journal = Arc::new(MutationJournal::create(&dir, run).unwrap());
            let guarded = JournalService {
                inner: HttpClient::new(OneShotConnector::new(true).unwrap().0),
                journal,
                force_ambiguous: false,
            };
            let mut req = request("PUT");
            *req.uri_mut() = format!(
                "http://{}/write",
                std::env::var("ROCKSTREAM_G02_TEST_SERVER").unwrap()
            )
            .parse()
            .unwrap();
            let _ = tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(guarded.call(req));
            panic!("delayed server should not respond before SIGKILL");
        }

        let dir = directory();
        let run = uuid::Uuid::new_v4();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let (release, released) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(3)))
                            .unwrap();
                        let mut headers = Vec::new();
                        while !headers.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                            let mut buf = [0; 1024];
                            let size = stream.read(&mut buf).unwrap();
                            assert!(size > 0 && headers.len() + size <= 16384);
                            headers.extend_from_slice(&buf[..size]);
                        }
                        assert!(std::str::from_utf8(&headers)
                            .unwrap()
                            .starts_with("PUT /write "));
                        released.recv_timeout(Duration::from_secs(10)).unwrap();
                        // Model a server completing after the writer was reaped.
                        let _ = stream.write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        return true;
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10))
                    }
                    Err(error) => panic!("loopback accept failed: {error}"),
                }
            }
            false
        });
        let script = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join("journal_supervisor.py");
        let output = Command::new("python3")
            .arg(script)
            .arg(&dir)
            .arg(run.to_string())
            .arg("4")
            .arg("/usr/bin/env")
            .arg(format!("{CHILD}=1"))
            .arg(format!("ROCKSTREAM_G02_TEST_SERVER={address}"))
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "mutation_journal::tests::supervisor_records_sigkill_and_delayed_response",
            ])
            .env_remove("AZURE_STORAGE_ACCESS_KEY")
            .output()
            .unwrap();
        let _ = release.send(());
        let received = server.join().unwrap();
        assert!(received, "writer never dispatched to the loopback server");
        assert_eq!(output.status.code(), Some(2));
        let report = std::str::from_utf8(&output.stdout).unwrap();
        assert!(
            report.contains("\"state\": \"killed_after_timeout\""),
            "{report}"
        );
        assert!(report.contains("\"returncode\": -9"), "{report}");
        assert!(report.contains("\"state\": \"unresolved\""), "{report}");
        assert!(report.contains("\"unresolved\": 1"), "{report}");
        assert!(report.contains("\"cleanup\": \"disabled\""), "{report}");
        assert!(
            report.contains("\"quiescence\": \"unverified\""),
            "{report}"
        );
        let log = contents(&dir);
        assert!(log.contains("\"event\":\"dispatch\""));
        assert!(!log.contains("\"event\":\"outcome\""));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
