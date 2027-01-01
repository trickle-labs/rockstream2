#[cfg(all(unix, feature = "test-publication-gate"))]
use std::ffi::OsStr;
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    io::{BufRead, BufReader, Read},
    path::{Path as FsPath, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_postgres::{
    NoTls, SimpleQueryMessage,
    types::{ToSql, Type},
};

const PASSWORD: &str = "rockstream-local-quickstart-password";
const READER_PASSWORD: &str = "rockstream-query-reader-password";
const POSTGRES_TEST_PASSWORD: &str = "rockstream-postgres-source-test-only";
const POSTGRES_CGROUP_PASSWORD: &str = "rockstream-postgres-cgroup-test-only";
static NEXT_LOCAL_DATA_ID: AtomicU64 = AtomicU64::new(0);

struct LocalData(PathBuf);

impl LocalData {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos();
        let sequence = NEXT_LOCAL_DATA_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "rockstream-local-quickstart-{}-{nonce}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&path).expect("create isolated durable root");
        Self(path)
    }

    #[cfg(all(unix, feature = "test-publication-gate"))]
    fn docker() -> Self {
        let parent = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
        fs::create_dir_all(&parent).expect("create workspace target directory");
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos();
        let path = parent.join(format!(
            "rockstream-p25-docker-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).expect("create isolated Docker test directory");
        Self(path)
    }
}

impl Drop for LocalData {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(all(unix, feature = "test-publication-gate"))]
struct DockerResources {
    containers: Vec<String>,
    images: Vec<String>,
    failure_evidence: Option<PathBuf>,
}

#[cfg(all(unix, feature = "test-publication-gate"))]
impl DockerResources {
    fn new() -> Self {
        Self {
            containers: Vec::new(),
            images: Vec::new(),
            failure_evidence: None,
        }
    }

    fn preserve_failure_evidence(&mut self, directory: PathBuf) {
        self.failure_evidence = Some(directory);
    }
}

#[cfg(all(unix, feature = "test-publication-gate"))]
impl Drop for DockerResources {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Some(directory) = &self.failure_evidence {
                let _ = fs::create_dir_all(directory);
                for name in &self.containers {
                    if let Ok(output) = Command::new("docker").args(["logs", name]).output() {
                        let mut bytes = output.stdout;
                        bytes.extend_from_slice(&output.stderr);
                        let _ = fs::write(directory.join(format!("{name}.log")), bytes);
                    }
                    if let Ok(output) = Command::new("docker")
                        .args([
                            "inspect",
                            "--format",
                            "status={{.State.Status}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}} memory={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}}",
                            name,
                        ])
                        .output()
                    {
                        let mut bytes = output.stdout;
                        bytes.extend_from_slice(&output.stderr);
                        let _ = fs::write(directory.join(format!("{name}.state")), bytes);
                    }
                }
            }
            for name in &self.containers {
                if let Ok(output) = Command::new("docker").args(["logs", name]).output() {
                    eprintln!(
                        "P25 Docker logs for {name}:\n{}{}",
                        String::from_utf8_lossy(&output.stdout),
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
            }
        }
        for name in self.containers.iter().rev() {
            let _ = Command::new("docker")
                .args(["container", "rm", "--force", "--volumes", name])
                .output();
        }
        for tag in &self.images {
            let _ = Command::new("docker")
                .args(["image", "rm", "--force", tag])
                .output();
        }
    }
}

#[cfg(all(unix, feature = "test-publication-gate"))]
fn docker_output<S: AsRef<OsStr>>(args: &[S]) -> std::process::Output {
    Command::new("docker")
        .args(args)
        .output()
        .expect("Docker CLI is installed and reachable")
}

#[cfg(all(unix, feature = "test-publication-gate"))]
fn docker_text<S: AsRef<OsStr>>(args: &[S]) -> String {
    let output = docker_output(args);
    assert!(
        output.status.success(),
        "Docker command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

#[cfg(all(unix, feature = "test-publication-gate"))]
fn docker_local_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve a local test port");
    listener.local_addr().unwrap().port()
}

#[cfg(all(unix, feature = "test-publication-gate"))]
fn docker_cgroup_value(container: &str, name: &str) -> u64 {
    let path = format!("/sys/fs/cgroup/{name}");
    docker_text(&["exec", container, "cat", &path])
        .parse()
        .expect("read numeric cgroup value")
}

#[cfg(all(unix, feature = "test-publication-gate"))]
fn docker_logs(container: &str) -> String {
    let output = docker_output(&["logs", container]);
    format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[cfg(all(unix, feature = "test-publication-gate"))]
fn docker_diagnostics(container: &str) -> String {
    let state = docker_output(&[
        "inspect",
        "--format",
        "status={{.State.Status}} running={{.State.Running}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}} memory={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}} network={{.HostConfig.NetworkMode}}",
        container,
    ]);
    let cgroup = docker_output(&[
        "exec",
        container,
        "sh",
        "-c",
        "for name in memory.max memory.current memory.peak memory.events; do echo \"$name\"; cat \"/sys/fs/cgroup/$name\"; done",
    ]);
    format!(
        "state:\n{}{}\ncgroup:\n{}{}\n{}",
        String::from_utf8_lossy(&state.stdout),
        String::from_utf8_lossy(&state.stderr),
        String::from_utf8_lossy(&cgroup.stdout),
        String::from_utf8_lossy(&cgroup.stderr),
        docker_logs(container)
    )
}

#[cfg(all(unix, feature = "test-publication-gate"))]
async fn wait_for_docker_ready(container: &str) -> String {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let logs = docker_logs(container);
        if let Some(ready) = logs.lines().find(|line| line.starts_with("READY ")) {
            return ready.to_owned();
        }
        let state = docker_output(&["inspect", "--format", "{{.State.Running}}", container]);
        if !state.status.success() || String::from_utf8_lossy(&state.stdout).trim() != "true" {
            panic!(
                "Rockstream exited before READY: {}",
                docker_diagnostics(container)
            );
        }
        if std::time::Instant::now() >= deadline {
            panic!(
                "Rockstream did not emit READY within 30 seconds: {}",
                docker_diagnostics(container)
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[cfg(all(unix, feature = "test-publication-gate"))]
async fn connect_docker(
    address: &str,
    container: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let port = address
        .strip_prefix("127.0.0.1:")
        .expect("Docker pgwire test uses the loopback-published port");
    let connection_string = format!(
        "host=127.0.0.1 port={port} user=rockstream_local password={PASSWORD} dbname=rockstream sslmode=disable"
    );
    let mut last_error = None;
    let (client, connection) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match tokio_postgres::connect(&connection_string, NoTls).await {
                Ok(connection) => break connection,
                Err(error) => {
                    last_error = Some(error.to_string());
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "connect to Docker Rockstream timed out; last error: {last_error:?}; {}",
            docker_diagnostics(container)
        )
    });
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, connection)
}

fn assert_metadata_excludes_configured_passwords(metadata_root: &FsPath) {
    let mut directories = vec![metadata_root.to_path_buf()];
    let mut files = 0usize;
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).expect("read local metadata directory") {
            let entry = entry.expect("read local metadata entry");
            let file_type = entry.file_type().expect("inspect local metadata entry");
            if file_type.is_dir() {
                directories.push(entry.path());
            } else if file_type.is_file() {
                files += 1;
                let bytes = fs::read(entry.path()).expect("read local metadata file");
                for secret in [PASSWORD.as_bytes(), READER_PASSWORD.as_bytes()] {
                    assert!(
                        !bytes.windows(secret.len()).any(|window| window == secret),
                        "durable metadata contains a configured password"
                    );
                }
            }
        }
    }
    assert!(files > 0, "server wrote no durable metadata to inspect");
}

struct RunningServer {
    child: Option<Child>,
    ready: Option<Receiver<Option<String>>>,
    stderr: Receiver<String>,
}

impl RunningServer {
    fn start(data: &LocalData) -> Self {
        Self::start_with_options(data, false, false)
    }

    fn start_with_options(
        data: &LocalData,
        allow_view_drop: bool,
        pause_after_accept: bool,
    ) -> Self {
        Self::start_with_query_options(data, allow_view_drop, pause_after_accept, false)
    }

    fn start_with_query_role(data: &LocalData, grant_select: bool) -> Self {
        Self::start_with_query_options(data, false, false, grant_select)
    }

    fn start_with_query_options(
        data: &LocalData,
        allow_view_drop: bool,
        pause_after_accept: bool,
        grant_select: bool,
    ) -> Self {
        Self::start_with_store(
            data,
            allow_view_drop,
            pause_after_accept,
            grant_select,
            None,
        )
    }

    fn command(
        data: &LocalData,
        allow_view_drop: bool,
        pause_after_accept: bool,
        grant_select: bool,
        silo: Option<(&str, &str, &str)>,
    ) -> Command {
        Self::command_with_binary(
            data,
            allow_view_drop,
            pause_after_accept,
            grant_select,
            silo,
            FsPath::new(env!("CARGO_BIN_EXE_rockstream")),
        )
    }

    fn command_with_binary(
        data: &LocalData,
        allow_view_drop: bool,
        pause_after_accept: bool,
        grant_select: bool,
        silo: Option<(&str, &str, &str)>,
        binary: &FsPath,
    ) -> Command {
        let password_file = data.0.join("local-password");
        fs::write(&password_file, PASSWORD.as_bytes()).expect("write mounted password fixture");
        let reader_password_file = data.0.join("reader-password");
        if grant_select {
            fs::write(&reader_password_file, READER_PASSWORD.as_bytes())
                .expect("write reader password fixture");
        }
        let mut command = Command::new(binary);
        command.args([
            "--data-dir",
            data.0.to_str().expect("temporary path is utf-8"),
            "--port",
            "0",
            "--max-connections",
            "4",
        ]);
        if let Some((port, bucket, proxy)) = silo {
            command.args([
                "--backend",
                "silo",
                "--silo-port",
                port,
                "--silo-bucket",
                bucket,
            ]);
            command
                .env("HTTP_PROXY", proxy)
                .env("ALL_PROXY", proxy)
                .env("NO_PROXY", "");
        }
        if allow_view_drop {
            command.arg("--allow-view-drop");
        }
        if grant_select {
            let identity = format!(
                "reports_reader=file:{}",
                reader_password_file
                    .to_str()
                    .expect("temporary path is utf-8")
            );
            command.args([
                "--query-identity",
                &identity,
                "--grant-select",
                "reports_reader",
            ]);
        }
        command
            .env_remove("ROCKSTREAM_LOCAL_PASSWORD")
            .env_remove("ROCKSTREAM_POSTGRES_SOURCE_URL")
            .env_remove("ROCKSTREAM_POSTGRES_PUBLICATION")
            .env_remove("ROCKSTREAM_TEST_PUBLICATION_GATE_DIR")
            .env_remove("ROCKSTREAM_TEST_SNAPSHOT_GATE_DIR")
            .env_remove("ROCKSTREAM_TEST_SOURCE_GATE_DIR")
            .env("ROCKSTREAM_LOCAL_PASSWORD_FILE", &password_file);
        #[cfg(feature = "test-publication-gate")]
        if pause_after_accept {
            command.env("ROCKSTREAM_TEST_PUBLICATION_GATE_DIR", &data.0);
        }
        #[cfg(not(feature = "test-publication-gate"))]
        assert!(
            !pause_after_accept,
            "publication gate requires its test feature"
        );
        command
    }

    fn start_with_store(
        data: &LocalData,
        allow_view_drop: bool,
        pause_after_accept: bool,
        grant_select: bool,
        silo: Option<(&str, &str, &str)>,
    ) -> Self {
        Self::start_command(Self::command(
            data,
            allow_view_drop,
            pause_after_accept,
            grant_select,
            silo,
        ))
    }

    #[cfg(feature = "test-publication-gate")]
    fn start_with_store_binary(
        data: &LocalData,
        allow_view_drop: bool,
        pause_after_accept: bool,
        grant_select: bool,
        silo: Option<(&str, &str, &str)>,
        binary: &FsPath,
    ) -> Self {
        Self::start_command(Self::command_with_binary(
            data,
            allow_view_drop,
            pause_after_accept,
            grant_select,
            silo,
            binary,
        ))
    }

    #[cfg(feature = "test-publication-gate")]
    fn start_postgres_source(data: &LocalData, silo: (&str, &str, &str), source_url: &str) -> Self {
        let mut command = Self::command(data, false, false, false, Some(silo));
        command
            .env("ROCKSTREAM_POSTGRES_SOURCE_URL", source_url)
            .env("ROCKSTREAM_POSTGRES_PUBLICATION", "rockstream_w1g")
            .env("ROCKSTREAM_TEST_SNAPSHOT_GATE_DIR", &data.0)
            .env("ROCKSTREAM_TEST_SOURCE_GATE_DIR", &data.0);
        Self::start_command(command)
    }

    fn start_command(mut command: Command) -> Self {
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start local Rockstream executable");
        let stdout = child.stdout.take().expect("capture readiness output");
        let mut stderr_capture = child.stderr.take().expect("capture startup diagnostics");
        let (stderr_sender, stderr) = mpsc::channel();
        thread::spawn(move || {
            let mut captured = Vec::with_capacity(4096);
            let mut buffer = [0; 512];
            let mut truncated = false;
            loop {
                let read = match stderr_capture.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => read,
                };
                let remaining = 4096usize.saturating_sub(captured.len());
                let keep = read.min(remaining);
                captured.extend_from_slice(&buffer[..keep]);
                truncated |= keep < read;
            }
            let mut captured = String::from_utf8_lossy(&captured).into_owned();
            if truncated {
                captured.push_str("\n<startup diagnostics truncated at 4096 bytes>");
            }
            let _ = stderr_sender.send(captured);
        });
        let (sender, ready) = mpsc::channel();
        thread::spawn(move || {
            let line = BufReader::new(stdout).lines().next().and_then(Result::ok);
            let _ = sender.send(line);
        });
        Self {
            child: Some(child),
            ready: Some(ready),
            stderr,
        }
    }

    async fn address(&mut self) -> String {
        let ready = self.ready.take().expect("readiness checked once");
        let result =
            tokio::task::spawn_blocking(move || ready.recv_timeout(Duration::from_secs(30)))
                .await
                .expect("readiness reader did not panic");
        let line = match result {
            Ok(Some(line)) => line,
            Ok(None) => self.fail_start("exited before readiness"),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                self.fail_start("did not become ready within 30 seconds")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                self.fail_start("readiness reader disconnected")
            }
        };
        assert!(line.starts_with("READY "), "unexpected readiness: {line}");
        for secret in [
            PASSWORD,
            READER_PASSWORD,
            POSTGRES_TEST_PASSWORD,
            POSTGRES_CGROUP_PASSWORD,
        ] {
            assert!(
                !line.contains(secret),
                "CLI readiness output leaked a configured secret"
            );
        }
        for expected in [
            "tokio_worker_threads=1",
            "tokio_max_blocking_threads=1",
            "max_connections=4",
            "max_statement_bytes=16384",
            "max_transaction_changes=32",
            "max_transaction_bytes=65536",
            "max_result_rows=128",
            "max_result_bytes=65536",
            "max_engine_input_rows=128",
            "max_engine_state_rows=1000",
            "max_engine_output_rows=128",
            "max_engine_bytes=16000000",
            "max_engine_work=150000000",
            "max_snapshot_bytes=65536",
            "max_plan_descriptor_bytes=131072",
            "max_input_segments=4",
            "max_attempts=4",
            "max_read_pins=16",
            "max_quarantine_retained_segments=4",
        ] {
            assert!(
                line.split_whitespace().any(|part| part == expected),
                "{line}"
            );
        }
        line.split_whitespace()
            .find_map(|part| part.strip_prefix("address="))
            .expect("readiness includes bound address")
            .to_owned()
    }

    fn fail_start(&mut self, reason: &str) -> ! {
        let mut child = self.child.take().expect("server process exists");
        let status = match child.try_wait().expect("inspect failed startup process") {
            Some(status) => status,
            None => {
                child.kill().expect("terminate failed startup process");
                child.wait().expect("reap failed startup process")
            }
        };
        let diagnostic = self
            .stderr
            .recv_timeout(Duration::from_secs(1))
            .unwrap_or_else(|error| format!("<startup diagnostics unavailable: {error}>"));
        for secret in [
            PASSWORD,
            READER_PASSWORD,
            POSTGRES_TEST_PASSWORD,
            POSTGRES_CGROUP_PASSWORD,
        ] {
            assert!(
                !diagnostic.contains(secret),
                "startup diagnostics leaked a configured secret"
            );
        }
        panic!("executable {reason}: {status}; stderr: {diagnostic}");
    }

    async fn stop(mut self) {
        let mut child = self.child.take().expect("server process exists");
        let pid = child.id().to_string();
        let signal = Command::new("/bin/sh")
            .args(["-c", "kill -TERM \"$1\"", "rockstream-test-signal", &pid])
            .output()
            .expect("send SIGTERM to the server");
        if !signal.status.success() {
            let child_status = child.try_wait();
            let cleanup = if matches!(&child_status, Ok(None)) || child_status.is_err() {
                match child.kill() {
                    Ok(()) => format!("reaped after forced cleanup: {:?}", child.wait()),
                    Err(error) => format!(
                        "forced cleanup failed: {error}; child_status_after_cleanup={:?}",
                        child.try_wait()
                    ),
                }
            } else {
                "not needed".to_owned()
            };
            let server_stderr = self
                .stderr
                .recv_timeout(Duration::from_secs(1))
                .unwrap_or_else(|error| format!("<diagnostics unavailable: {error}>"));
            let mut diagnostic = format!(
                "pid={pid} kill_status={} kill_stdout={} kill_stderr={} child_status={child_status:?} cleanup={cleanup} server_stderr={server_stderr}",
                signal.status,
                String::from_utf8_lossy(&signal.stdout),
                String::from_utf8_lossy(&signal.stderr),
            );
            for secret in [
                PASSWORD,
                READER_PASSWORD,
                POSTGRES_TEST_PASSWORD,
                POSTGRES_CGROUP_PASSWORD,
            ] {
                diagnostic = diagnostic.replace(secret, "<redacted>");
            }
            panic!("could not signal the local server: {diagnostic}");
        }
        let status = tokio::task::spawn_blocking(move || child.wait())
            .await
            .expect("wait task did not panic")
            .expect("wait for local server");
        assert!(status.success(), "server did not handle SIGTERM: {status}");
        let diagnostic = self
            .stderr
            .recv_timeout(Duration::from_secs(1))
            .unwrap_or_else(|error| format!("<startup diagnostics unavailable: {error}>"));
        for secret in [
            PASSWORD,
            READER_PASSWORD,
            POSTGRES_TEST_PASSWORD,
            POSTGRES_CGROUP_PASSWORD,
        ] {
            assert!(
                !diagnostic.contains(secret),
                "CLI diagnostics leaked a configured secret"
            );
        }
    }

    #[cfg(any(unix, feature = "test-publication-gate"))]
    async fn kill(mut self) -> String {
        let mut child = self.child.take().expect("server process exists");
        child.kill().expect("kill the local server process");
        let status = tokio::task::spawn_blocking(move || child.wait())
            .await
            .expect("wait task did not panic")
            .expect("confirm the local server process exited");
        assert!(
            !status.success(),
            "SIGKILL unexpectedly exited successfully"
        );
        let diagnostic = self
            .stderr
            .recv_timeout(Duration::from_secs(1))
            .expect("capture killed process diagnostics");
        for secret in [
            PASSWORD,
            READER_PASSWORD,
            POSTGRES_TEST_PASSWORD,
            POSTGRES_CGROUP_PASSWORD,
        ] {
            assert!(
                !diagnostic.contains(secret),
                "killed process diagnostics leaked a configured secret"
            );
        }
        diagnostic
    }

    #[cfg(feature = "test-publication-gate")]
    async fn wait_failure(mut self) -> String {
        let mut child = self.child.take().expect("server process exists");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().expect("inspect source failure exit") {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                child
                    .kill()
                    .expect("stop source process after test timeout");
                let _ = child.wait();
                panic!("source process did not fail within 30 seconds");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(
            !status.success(),
            "source failure unexpectedly exited cleanly"
        );
        let diagnostic = self
            .stderr
            .recv_timeout(Duration::from_secs(1))
            .expect("capture source failure diagnostic");
        for secret in [
            PASSWORD,
            READER_PASSWORD,
            POSTGRES_TEST_PASSWORD,
            POSTGRES_CGROUP_PASSWORD,
        ] {
            assert!(
                !diagnostic.contains(secret),
                "source failure leaked a password"
            );
        }
        diagnostic
    }

    #[cfg(feature = "test-publication-gate")]
    async fn wait_start_failure(mut self) -> String {
        let mut child = self.child.take().expect("server process exists");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().expect("inspect source startup exit") {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                child
                    .kill()
                    .expect("stop source startup after test timeout");
                let _ = child.wait();
                panic!("source process did not reject the missing slot within 30 seconds");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(
            !status.success(),
            "missing source slot unexpectedly started"
        );
        let ready = self.ready.take().expect("readiness checked once");
        let output =
            tokio::task::spawn_blocking(move || ready.recv_timeout(Duration::from_secs(1)))
                .await
                .expect("readiness reader did not panic")
                .expect("capture source startup stdout closure");
        assert!(
            output.is_none(),
            "source emitted READY despite its missing slot"
        );
        let diagnostic = self
            .stderr
            .recv_timeout(Duration::from_secs(1))
            .expect("capture missing-slot diagnostic");
        for secret in [
            PASSWORD,
            READER_PASSWORD,
            POSTGRES_TEST_PASSWORD,
            POSTGRES_CGROUP_PASSWORD,
        ] {
            assert!(
                !diagnostic.contains(secret),
                "startup failure leaked a password"
            );
        }
        diagnostic
    }
}

fn expect_silo_owner_lock(data: &LocalData, port: &str, bucket: &str, proxy: &str) {
    let mut child = RunningServer::command(data, false, false, false, Some((port, bucket, proxy)))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start competing Silo CLI process");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if child
            .try_wait()
            .expect("inspect competing Silo process")
            .is_some()
        {
            let output = child
                .wait_with_output()
                .expect("collect competing Silo diagnostics");
            let diagnostic = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "competing Silo owner started");
            assert!(
                diagnostic.contains("another Silo owner already holds the per-user lock"),
                "unexpected competing-owner failure: {diagnostic}"
            );
            return;
        }
        if std::time::Instant::now() >= deadline {
            child.kill().expect("stop unexpected competing Silo owner");
            let status = child.wait().expect("reap competing Silo process");
            panic!("competing Silo owner remained active: {status}");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires an explicitly prepared disposable local Silo bucket"]
async fn silo_w1g_accepts_publishes_and_recovers() {
    assert_eq!(
        std::env::var("ROCKSTREAM_SILO_ISOLATED").as_deref(),
        Ok("1")
    );
    let port = std::env::var("ROCKSTREAM_SILO_PORT").expect("Silo port");
    let bucket = std::env::var("ROCKSTREAM_SILO_BUCKET").expect("isolated Silo bucket");
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").expect("bind proxy trap");
    proxy.set_nonblocking(true).expect("nonblocking proxy trap");
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    tokio::time::timeout(Duration::from_secs(420), async {
        let data = LocalData::new();
        for phase in ["write", "recover", "winner"] {
            let mut server = RunningServer::start_with_store(
                &data,
                false,
                false,
                false,
                Some((&port, &bucket, &proxy_url)),
            );
            let address = server.address().await;
            let output = run_chart_driver(&data, &address, phase, "1");
            assert!(
                output.contains("1 passed; 0 failed"),
                "Silo {phase} failed: {output}"
            );
            if phase == "write" {
                let competing_data = LocalData::new();
                expect_silo_owner_lock(&competing_data, &port, &bucket, &proxy_url);
                let (client, connection) = connect(&address).await;
                assert_eq!(
                    read_rows(&client).await,
                    expected_w1g_cut(2),
                    "the active owner still serves the exact cut after two writes and a rejected competitor"
                );
                drop(client);
                connection.abort();
                server.kill().await;
            } else {
                server.stop().await;
            }
        }
        assert_eq!(
            proxy.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "Silo requests reached the ambient proxy"
        );
    })
    .await
    .expect("Silo driver exceeded timeout");
}

#[cfg(all(unix, feature = "test-publication-gate"))]
#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL 18 database and local Silo bucket"]
async fn silo_postgres_w1g_replays_accepted_transaction_before_feedback()
-> Result<(), Box<dyn Error>> {
    fn field<'a>(line: &'a str, name: &str) -> &'a str {
        line.split_whitespace()
            .find_map(|part| part.strip_prefix(name)?.strip_prefix('='))
            .unwrap_or_else(|| panic!("missing {name} in source diagnostic: {line}"))
    }

    assert_eq!(
        std::env::var("ROCKSTREAM_SILO_ISOLATED").as_deref(),
        Ok("1")
    );
    let source_url = std::env::var("ROCKSTREAM_TEST_POSTGRES_SOURCE_URL")?;
    let port = std::env::var("ROCKSTREAM_SILO_PORT")?;
    let bucket = std::env::var("ROCKSTREAM_SILO_BUCKET")?;
    let proxy = "http://127.0.0.1:9";
    let (mut source, source_connection) = tokio_postgres::connect(&source_url, NoTls).await?;
    let source_connection = tokio::spawn(async move {
        let _ = source_connection.await;
    });
    let user_tables: i64 = source
        .query_one(
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename NOT LIKE 'pg_%'",
            &[],
        )
        .await?
        .get(0);
    let slots: i64 = source
        .query_one(
            "SELECT count(*) FROM pg_replication_slots WHERE database = current_database()",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(user_tables, 0, "the PostgreSQL test database must be empty");
    assert_eq!(slots, 0, "the PostgreSQL test database must have no slots");
    source
        .batch_execute(
            "CREATE TABLE public.customers (customer_id bigint PRIMARY KEY, region text COLLATE \"C\" NOT NULL); \
             ALTER TABLE public.customers REPLICA IDENTITY FULL; \
             CREATE TABLE public.orders (order_id bigint PRIMARY KEY, customer_id bigint NOT NULL, amount numeric(18,2) NOT NULL); \
             ALTER TABLE public.orders REPLICA IDENTITY FULL; \
             CREATE PUBLICATION rockstream_w1g FOR TABLE public.customers, public.orders WITH (publish = 'insert'); \
             INSERT INTO public.customers VALUES (1, 'North'), (2, 'South'); \
             INSERT INTO public.orders VALUES (101, 1, 10.00), (102, 1, 20.00), (103, 2, 7.00);",
        )
        .await?;
    let data = LocalData::new();
    let incomplete_publication =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        incomplete_publication.contains("must publish INSERT, UPDATE, DELETE, and TRUNCATE"),
        "publication missing operations must fail before READY: {incomplete_publication}"
    );
    source
        .batch_execute(
            "DROP PUBLICATION rockstream_w1g; \
             CREATE PUBLICATION rockstream_w1g FOR TABLE public.customers WHERE (customer_id > 0), public.orders;",
        )
        .await?;
    let filtered_publication =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        filtered_publication.contains("cannot filter rows or columns"),
        "row-filtered publication must fail before READY: {filtered_publication}"
    );
    source
        .batch_execute(
            "DROP PUBLICATION rockstream_w1g; \
             CREATE PUBLICATION rockstream_w1g FOR TABLE public.customers (customer_id, region), public.orders (order_id, customer_id, amount);",
        )
        .await?;
    let column_listed_publication =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        column_listed_publication.contains("cannot filter rows or columns"),
        "column-listed publication must fail before READY: {column_listed_publication}"
    );
    source
        .batch_execute(
            "DROP PUBLICATION rockstream_w1g; \
             CREATE PUBLICATION rockstream_w1g FOR TABLE public.customers, public.orders; \
             CREATE COLLATION rockstream_test_ci (provider = icu, locale = 'und-u-ks-level1', deterministic = false); \
             ALTER TABLE public.customers ALTER COLUMN region TYPE text COLLATE rockstream_test_ci;",
        )
        .await?;
    let incompatible_collation =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        incompatible_collation.contains("do not match the certified W1-G schema"),
        "non-binary source collation must fail before READY: {incompatible_collation}"
    );
    source
        .batch_execute(
            "ALTER TABLE public.customers ALTER COLUMN region TYPE text COLLATE \"C\"; \
             DROP COLLATION rockstream_test_ci; \
             ALTER TABLE public.customers REPLICA IDENTITY DEFAULT;",
        )
        .await?;
    let missing_before_image =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        missing_before_image.contains("must use REPLICA IDENTITY FULL"),
        "a source without full before-images must fail before READY: {missing_before_image}"
    );
    let slots: i64 = source
        .query_one(
            "SELECT count(*) FROM pg_replication_slots WHERE database = current_database()",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(slots, 0, "rejected preflights must not create a slot");
    source
        .batch_execute("ALTER TABLE public.customers REPLICA IDENTITY FULL")
        .await?;
    source
        .batch_execute(
            "UPDATE public.customers SET region = repeat('x', 4097) WHERE customer_id = 1",
        )
        .await?;
    fs::write(data.0.join("snapshot-resume"), b"allow bounded rejection")?;
    let oversized_snapshot =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        oversized_snapshot.contains("customer region above 4096 bytes"),
        "oversized snapshot values must fail before admission: {oversized_snapshot}"
    );
    let slot_name: String = source
        .query_one(
            "SELECT slot_name FROM pg_replication_slots WHERE database = current_database()",
            &[],
        )
        .await?
        .get(0);
    source
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot_name])
        .await?;
    source
        .batch_execute("UPDATE public.customers SET region = 'North' WHERE customer_id = 1")
        .await?;
    fs::remove_file(data.0.join("snapshot-resume"))?;
    fs::remove_file(data.0.join("snapshot-exported"))?;
    let mut empty_store =
        RunningServer::start_with_store(&data, false, false, false, Some((&port, &bucket, proxy)));
    let empty_address = empty_store.address().await;
    let (empty_reader, empty_connection) = connect(&empty_address).await;
    let empty_progress = empty_reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(empty_progress.get::<_, i64>(0), 0);
    assert_eq!(empty_progress.get::<_, i64>(2), 0);
    drop(empty_reader);
    empty_connection.abort();
    empty_store.stop().await;
    let baseline = postgres_w1g_rows(&source).await;
    assert_eq!(baseline, expected_w1g_cut(1));

    fs::write(data.0.join("source-stream-gate"), b"pause WAL consumption")?;
    let mut server =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url);
    wait_for_file(data.0.join("snapshot-exported"), Duration::from_secs(30)).await;
    let transaction = source.transaction().await?;
    transaction
        .execute(
            "UPDATE public.customers SET region = 'South' WHERE customer_id = 1",
            &[],
        )
        .await?;
    transaction
        .execute(
            "UPDATE public.orders SET amount = 25.00 WHERE order_id = 102",
            &[],
        )
        .await?;
    transaction
        .execute("INSERT INTO public.orders VALUES (104, 2, 8.00)", &[])
        .await?;
    transaction.commit().await?;
    let after_a = postgres_w1g_rows(&source).await;
    assert_eq!(
        after_a,
        vec![("South".to_owned(), "4".to_owned(), "50.00".to_owned())]
    );
    fs::write(data.0.join("snapshot-resume"), b"read exported snapshot")?;

    let address = server.address().await;
    wait_for_file(data.0.join("source-stream-ready"), Duration::from_secs(30)).await;
    let (reader, reader_connection) = connect(&address).await;
    reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(read_rows(&reader).await, baseline);
    let base_progress = reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    let base_accepted: i64 = base_progress.get(0);
    let base_published: i64 = base_progress.get(2);
    assert_eq!(base_accepted, base_published);
    fs::write(data.0.join("source-stream-resume"), b"consume WAL")?;
    fs::remove_file(data.0.join("source-stream-gate"))?;
    wait_for_rows(&reader, &after_a).await;
    let after_snapshot_progress = reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(after_snapshot_progress.get::<_, i64>(0), base_accepted + 1);
    assert_eq!(after_snapshot_progress.get::<_, i64>(2), base_published + 1);
    let slot_before = source
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name LIKE 'rockstream_w1g_%' AND database = current_database()",
            &[],
        )
        .await?
        .get::<_, Option<String>>(0);

    fs::write(
        data.0.join("source-publication-gate"),
        b"pause next source commit",
    )?;
    let transaction = source.transaction().await?;
    transaction
        .execute(
            "UPDATE public.customers SET region = 'North' WHERE customer_id = 1",
            &[],
        )
        .await?;
    transaction
        .execute(
            "UPDATE public.orders SET amount = 20.00 WHERE order_id = 102",
            &[],
        )
        .await?;
    transaction
        .execute("DELETE FROM public.orders WHERE order_id = 104", &[])
        .await?;
    assert_eq!(
        read_rows(&reader).await,
        after_a,
        "uncommitted source rows leaked"
    );
    transaction.commit().await?;
    assert_eq!(postgres_w1g_rows(&source).await, baseline);
    wait_for_file(data.0.join("publication-pending"), Duration::from_secs(30)).await;
    let held_progress = reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert!(held_progress.get::<_, i64>(0) > held_progress.get::<_, i64>(2));
    assert_eq!(
        read_rows(&reader).await,
        after_a,
        "unpublished input became visible"
    );
    let held_slot = source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name LIKE 'rockstream_w1g_%' AND database = current_database()",
            &[],
        )
        .await?;
    assert!(held_slot.get::<_, bool>(0));
    assert_eq!(held_slot.get::<_, Option<String>>(1), slot_before);
    drop(reader);
    reader_connection.abort();
    let pre_restart_diagnostics = server.kill().await;
    fs::remove_file(data.0.join("source-publication-gate"))?;
    let admitted_before_restart: Vec<_> = pre_restart_diagnostics
        .lines()
        .filter(|line| line.contains(" source admitted "))
        .collect();
    assert_eq!(
        admitted_before_restart.len(),
        2,
        "snapshot and A are admitted"
    );
    let source_id = field(admitted_before_restart[0], "source");
    let snapshot_lsn = pre_restart_diagnostics
        .lines()
        .find(|line| line.starts_with("PostgreSQL source exported snapshot "))
        .map(|line| field(line, "lsn"))
        .expect("capture exported snapshot fence");
    assert_eq!(field(admitted_before_restart[0], "lsn"), snapshot_lsn);
    assert!(
        admitted_before_restart
            .iter()
            .all(|line| field(line, "source") == source_id)
    );
    let ready = pre_restart_diagnostics
        .lines()
        .find(|line| line.starts_with("PostgreSQL source ready "))
        .expect("capture source startup state");
    assert_eq!(field(ready, "source"), source_id);
    assert!(field(ready, "slot").starts_with("rockstream_w1g_"));
    assert_eq!(field(ready, "durable_lsn"), snapshot_lsn);
    assert_eq!(field(ready, "feedback_lsn"), snapshot_lsn);
    let accepted_a_lsn = field(admitted_before_restart[1], "lsn");
    let published_before_restart: Vec<_> = pre_restart_diagnostics
        .lines()
        .filter(|line| line.starts_with("PostgreSQL source published "))
        .collect();
    assert_eq!(
        published_before_restart.len(),
        1,
        "only transaction A publishes before the crash"
    );
    assert_eq!(field(published_before_restart[0], "source"), source_id);
    assert_eq!(field(published_before_restart[0], "lsn"), accepted_a_lsn);
    assert_eq!(
        field(published_before_restart[0], "feedback"),
        accepted_a_lsn
    );

    let mut restarted =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url);
    let restart_address = restarted.address().await;
    let (reader, reader_connection) = connect(&restart_address).await;
    wait_for_rows(&reader, &baseline).await;
    let replayed = reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(replayed.get::<_, i64>(0), base_accepted + 2);
    assert_eq!(replayed.get::<_, i64>(2), base_published + 2);
    let replay_slot = source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name LIKE 'rockstream_w1g_%' AND database = current_database()",
            &[],
        )
        .await?;
    assert!(replay_slot.get::<_, bool>(0));
    let replay_feedback = replay_slot
        .get::<_, Option<String>>(1)
        .expect("replayed source transaction advances slot feedback");
    let lsn_value = |lsn: &str| -> u64 {
        let (high, low) = lsn.split_once('/').expect("valid PostgreSQL LSN");
        (u64::from(u32::from_str_radix(high, 16).expect("valid LSN high word")) << 32)
            | u64::from(u32::from_str_radix(low, 16).expect("valid LSN low word"))
    };
    assert!(
        slot_before.as_deref().map(lsn_value).unwrap_or_default() < lsn_value(&replay_feedback)
    );

    let transaction = source.transaction().await?;
    transaction
        .execute(
            "UPDATE public.customers SET region = 'South' WHERE customer_id = 1",
            &[],
        )
        .await?;
    transaction
        .execute(
            "UPDATE public.orders SET amount = 25.00 WHERE order_id = 102",
            &[],
        )
        .await?;
    transaction
        .execute("INSERT INTO public.orders VALUES (104, 2, 8.00)", &[])
        .await?;
    transaction.commit().await?;
    assert_eq!(postgres_w1g_rows(&source).await, after_a);
    wait_for_rows(&reader, &after_a).await;
    let final_progress = reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(final_progress.get::<_, i64>(0), base_accepted + 3);
    assert_eq!(final_progress.get::<_, i64>(2), base_published + 3);
    let feedback_before_cap = source
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name LIKE 'rockstream_w1g_%' AND database = current_database()",
            &[],
        )
        .await?
        .get::<_, Option<String>>(0);
    let transaction = source.transaction().await?;
    transaction
        .execute(
            "UPDATE public.orders SET amount = 9.00 WHERE order_id = 104",
            &[],
        )
        .await?;
    transaction.commit().await?;
    assert_ne!(postgres_w1g_rows(&source).await, after_a);
    let diagnostic = restarted.wait_failure().await;
    assert!(
        diagnostic.contains("ResourceLimit"),
        "the fifth source input must fail at the retained-input cap: {diagnostic}"
    );
    let admitted_after_restart: Vec<_> = diagnostic
        .lines()
        .filter(|line| line.contains(" source admitted "))
        .collect();
    assert_eq!(
        admitted_after_restart.len(),
        2,
        "B replays before C is admitted"
    );
    assert!(
        admitted_after_restart
            .iter()
            .all(|line| field(line, "source") == source_id)
    );
    let accepted_b_lsn = field(admitted_after_restart[0], "lsn");
    let accepted_c_lsn = field(admitted_after_restart[1], "lsn");
    assert_eq!(
        lsn_value(&replay_feedback),
        u64::from_str_radix(accepted_b_lsn, 16)?,
        "publication after restart advances feedback exactly through B"
    );
    assert_eq!(
        slot_before.as_deref().map(lsn_value),
        Some(u64::from_str_radix(accepted_a_lsn, 16)?),
        "A's feedback remains at its exact source cut before the crash"
    );
    let rejected_d = diagnostic
        .lines()
        .find(|line| line.starts_with("PostgreSQL source admission failed "))
        .expect("capture cap-rejected transaction D");
    assert_eq!(field(rejected_d, "source"), source_id);
    let rejected_d_lsn = field(rejected_d, "lsn");
    assert!(field(rejected_d, "outcome").contains("ResourceLimit"));
    let published_after_restart: Vec<_> = diagnostic
        .lines()
        .filter(|line| line.starts_with("PostgreSQL source published "))
        .collect();
    assert_eq!(
        published_after_restart.len(),
        2,
        "B and C publish after restart"
    );
    assert_eq!(field(published_after_restart[0], "source"), source_id);
    assert_eq!(field(published_after_restart[0], "lsn"), accepted_b_lsn);
    assert_eq!(field(published_after_restart[1], "source"), source_id);
    assert_eq!(field(published_after_restart[1], "lsn"), accepted_c_lsn);
    assert_eq!(
        field(published_after_restart[1], "feedback"),
        accepted_c_lsn
    );
    let stopped_slot = source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name LIKE 'rockstream_w1g_%' AND database = current_database()",
            &[],
        )
        .await?;
    assert!(!stopped_slot.get::<_, bool>(0));
    assert_eq!(
        stopped_slot.get::<_, Option<String>>(1),
        feedback_before_cap
    );
    assert_eq!(
        feedback_before_cap.as_deref().map(lsn_value),
        Some(u64::from_str_radix(accepted_c_lsn, 16)?),
        "feedback after C matches its admitted source cut"
    );
    assert_eq!(
        stopped_slot
            .get::<_, Option<String>>(1)
            .as_deref()
            .map(lsn_value),
        Some(u64::from_str_radix(accepted_c_lsn, 16)?),
        "the cap rejection does not acknowledge D"
    );

    drop(reader);
    reader_connection.abort();
    let mut cold_recovery =
        RunningServer::start_with_store(&data, false, false, false, Some((&port, &bucket, proxy)));
    let recovery_address = cold_recovery.address().await;
    let (recovered_reader, recovered_connection) = connect(&recovery_address).await;
    assert_eq!(read_rows(&recovered_reader).await, after_a);
    let recovered_progress = recovered_reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(recovered_progress.get::<_, i64>(0), base_accepted + 3);
    assert_eq!(recovered_progress.get::<_, i64>(2), base_published + 3);
    println!(
        "MS100_SOURCE_EVIDENCE source={source_id} slot={} snapshot_lsn={snapshot_lsn} accepted_a_lsn={accepted_a_lsn} published_a_lsn={} feedback_a_lsn={} accepted_b_lsn={accepted_b_lsn} replay_published_b_lsn={} replay_feedback_b_lsn={} accepted_c_lsn={accepted_c_lsn} published_c_lsn={} feedback_c_lsn={} rejected_d_lsn={rejected_d_lsn} feedback_after_d_lsn={} accepted_cut={} published_cut={}",
        field(ready, "slot"),
        field(published_before_restart[0], "lsn"),
        field(published_before_restart[0], "feedback"),
        field(published_after_restart[0], "lsn"),
        replay_feedback,
        field(published_after_restart[1], "lsn"),
        field(published_after_restart[1], "feedback"),
        stopped_slot
            .get::<_, Option<String>>(1)
            .as_deref()
            .unwrap_or("none"),
        recovered_progress.get::<_, i64>(0),
        recovered_progress.get::<_, i64>(2),
    );
    drop(recovered_reader);
    recovered_connection.abort();
    cold_recovery.stop().await;

    source
        .batch_execute("CREATE DATABASE rockstream_identity")
        .await?;
    let identity_url = source_url.replace("/postgres?", "/rockstream_identity?");
    assert_ne!(
        identity_url, source_url,
        "test source URL must change database"
    );
    let (identity_source, identity_connection) =
        tokio_postgres::connect(&identity_url, NoTls).await?;
    let identity_connection = tokio::spawn(async move {
        let _ = identity_connection.await;
    });
    identity_source
        .batch_execute(
            "CREATE TABLE public.customers (customer_id bigint PRIMARY KEY, region text COLLATE \"C\" NOT NULL); \
             ALTER TABLE public.customers REPLICA IDENTITY FULL; \
             CREATE TABLE public.orders (order_id bigint PRIMARY KEY, customer_id bigint NOT NULL, amount numeric(18,2) NOT NULL); \
             ALTER TABLE public.orders REPLICA IDENTITY FULL; \
             CREATE PUBLICATION rockstream_w1g FOR TABLE public.customers, public.orders;",
        )
        .await?;
    let system_identifier: String = identity_source
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )
        .await?
        .get(0);
    let database_oid: u32 = identity_source
        .query_one(
            "SELECT oid FROM pg_database WHERE datname = current_database()",
            &[],
        )
        .await?
        .get(0);
    let identity_slot = format!(
        "rockstream_w1g_{:016x}_{database_oid:08x}",
        system_identifier.parse::<u64>()?
    );
    identity_source
        .query_one(
            "SELECT slot_name, lsn::text FROM pg_create_logical_replication_slot($1::name, 'pgoutput')",
            &[&identity_slot],
        )
        .await?;
    let slot_before_switch = identity_source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&identity_slot],
        )
        .await?;
    assert!(!slot_before_switch.get::<_, bool>(0));
    let confirmed_before_switch = slot_before_switch.get::<_, Option<String>>(1);
    let changed_source =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &identity_url)
            .wait_start_failure()
            .await;
    assert!(
        changed_source.contains("SourceIdentityMismatch"),
        "a different source must not resume a compatible inactive slot: {changed_source}"
    );
    let slot_after_switch = identity_source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&identity_slot],
        )
        .await?
        ;
    assert!(!slot_after_switch.get::<_, bool>(0));
    assert_eq!(
        slot_after_switch.get::<_, Option<String>>(1),
        confirmed_before_switch,
        "a rejected source switch must not acknowledge the competing slot"
    );
    identity_connection.abort();

    let slot_name: String = source
        .query_one(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'rockstream_w1g_%' AND database = current_database()",
            &[],
        )
        .await?
        .get(0);
    let slot_before_missing_images = source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await?;
    assert!(!slot_before_missing_images.get::<_, bool>(0));
    let certified_feedback = slot_before_missing_images.get::<_, Option<String>>(1);
    source
        .batch_execute("ALTER TABLE public.customers REPLICA IDENTITY DEFAULT")
        .await?;
    let missing_before_images =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        missing_before_images.contains("must use REPLICA IDENTITY FULL"),
        "missing before-images after a certified cut must fail startup: {missing_before_images}"
    );
    let slot_after_missing_images = source
        .query_one(
            "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        )
        .await?;
    assert!(!slot_after_missing_images.get::<_, bool>(0));
    assert_eq!(
        slot_after_missing_images.get::<_, Option<String>>(1),
        certified_feedback,
        "the rejected before-image source must not advance feedback"
    );
    source
        .batch_execute("ALTER TABLE public.customers REPLICA IDENTITY FULL")
        .await?;
    let mut before_image_recovery =
        RunningServer::start_with_store(&data, false, false, false, Some((&port, &bucket, proxy)));
    let before_image_address = before_image_recovery.address().await;
    let (before_image_reader, before_image_connection) = connect(&before_image_address).await;
    assert_eq!(read_rows(&before_image_reader).await, after_a);
    let before_image_progress = before_image_reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(before_image_progress.get::<_, i64>(0), base_accepted + 3);
    assert_eq!(before_image_progress.get::<_, i64>(2), base_published + 3);
    drop(before_image_reader);
    before_image_connection.abort();
    before_image_recovery.stop().await;

    source
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot_name])
        .await?;
    let missing_slot =
        RunningServer::start_postgres_source(&data, (&port, &bucket, proxy), &source_url)
            .wait_start_failure()
            .await;
    assert!(
        missing_slot.contains("slot is missing; source WAL cannot be certified"),
        "missing source history must fail closed: {missing_slot}"
    );

    let mut final_recovery =
        RunningServer::start_with_store(&data, false, false, false, Some((&port, &bucket, proxy)));
    let final_address = final_recovery.address().await;
    let (final_reader, final_connection) = connect(&final_address).await;
    assert_eq!(read_rows(&final_reader).await, after_a);
    let final_progress = final_reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(final_progress.get::<_, i64>(0), base_accepted + 3);
    assert_eq!(final_progress.get::<_, i64>(2), base_published + 3);
    drop(final_reader);
    final_connection.abort();
    final_recovery.stop().await;

    drop(source);
    source_connection.abort();
    Ok(())
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = Command::new("/bin/kill")
                .args(["-INT", &child.id().to_string()])
                .status();
            let _ = child.wait();
        }
    }
}

async fn connect(address: &str) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    connect_as(address, "rockstream_local", PASSWORD).await
}

async fn connect_as(
    address: &str,
    user: &str,
    password: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let port = address
        .strip_prefix("127.0.0.1:")
        .expect("local readiness address is loopback");
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user={user} password={password} dbname=rockstream sslmode=disable"
        ),
        NoTls,
    )
    .await
    .expect("connect with the supported PostgreSQL driver");
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, connection)
}

async fn reject_unauthorized_credentials(address: &str, user: &str, password: &str) {
    let port = address
        .strip_prefix("127.0.0.1:")
        .expect("local readiness address is loopback");
    let connection = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user={user} password={password} dbname=rockstream sslmode=disable"
        ),
        NoTls,
    )
    .await;
    let error = connection
        .err()
        .expect("unauthorized credentials must be rejected");
    assert_eq!(
        error.as_db_error().map(|db_error| db_error.code().code()),
        Some("28P01"),
        "unauthorized credentials must produce PostgreSQL's invalid-password response"
    );
    assert!(
        !error.to_string().contains(password),
        "authentication error must not echo the submitted password"
    );
    assert!(
        !format!("{error:?}").contains(password),
        "authentication error debug output must not echo the submitted password"
    );
}

fn assert_sql_error_excludes_configured_passwords(error: &tokio_postgres::Error) {
    let rendered = format!("{error}\n{error:?}");
    for secret in [PASSWORD, READER_PASSWORD] {
        assert!(
            !rendered.contains(secret),
            "SQL error output leaked a configured password"
        );
    }
}

#[derive(Default)]
struct RowChange<T> {
    before: Option<T>,
    after: Option<T>,
}

#[derive(Default)]
struct FixtureEpoch {
    customers: BTreeMap<i64, RowChange<String>>,
    orders: BTreeMap<i64, RowChange<(i64, i64)>>,
}

fn w1g_transactions() -> Vec<FixtureEpoch> {
    let mut epochs = (0..4).map(|_| FixtureEpoch::default()).collect::<Vec<_>>();
    for line in include_str!("../../../fixtures/w1g/transactions.csv")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let fields = line.split(',').collect::<Vec<_>>();
        assert_eq!(fields.len(), 6, "invalid W1-G fixture row: {line}");
        let epoch = fields[0]
            .parse::<usize>()
            .expect("fixture epoch is numeric");
        let weight = fields[2].parse::<i64>().expect("fixture weight is numeric");
        assert!(
            weight == -1 || weight == 1,
            "invalid fixture weight: {line}"
        );
        let id = fields[3].parse::<i64>().expect("fixture key is numeric");
        let changes = epochs.get_mut(epoch).expect("fixture epoch is in range");
        match fields[1] {
            "customer" => {
                let value = fields[4].to_owned();
                let change = changes.customers.entry(id).or_default();
                let slot = if weight == -1 {
                    &mut change.before
                } else {
                    &mut change.after
                };
                assert!(
                    slot.replace(value).is_none(),
                    "duplicate customer image: {line}"
                );
            }
            "order" => {
                let value = (
                    fields[4].parse().expect("fixture customer key is numeric"),
                    fields[5].parse().expect("fixture amount is integer cents"),
                );
                let change = changes.orders.entry(id).or_default();
                let slot = if weight == -1 {
                    &mut change.before
                } else {
                    &mut change.after
                };
                assert!(
                    slot.replace(value).is_none(),
                    "duplicate order image: {line}"
                );
            }
            _ => panic!("invalid W1-G fixture relation: {line}"),
        }
    }
    assert!(
        epochs
            .iter()
            .all(|epoch| !epoch.customers.is_empty() || !epoch.orders.is_empty())
    );
    epochs
}

async fn expect_one(
    client: &tokio_postgres::Client,
    sql: &str,
    types: &[Type],
    params: &[&(dyn ToSql + Sync)],
) {
    let statement = client
        .prepare_typed(sql, types)
        .await
        .expect("prepare keyed W1-G mutation");
    let changed = client
        .execute(&statement, params)
        .await
        .expect("execute keyed W1-G mutation");
    assert_eq!(changed, 1, "expected one keyed W1-G row to change");
}

async fn apply_w1g_epoch(
    client: &tokio_postgres::Client,
    sequence: i64,
    epoch: &FixtureEpoch,
    customers: &mut BTreeMap<i64, String>,
    orders: &mut BTreeMap<i64, (i64, i64)>,
) -> String {
    stage_w1g_epoch(client, sequence, epoch, customers, orders).await;
    client
        .simple_query("COMMIT")
        .await
        .expect("durably accept fixture transaction");
    write_status(client, sequence).await
}

async fn stage_w1g_epoch(
    client: &tokio_postgres::Client,
    sequence: i64,
    epoch: &FixtureEpoch,
    customers: &mut BTreeMap<i64, String>,
    orders: &mut BTreeMap<i64, (i64, i64)>,
) {
    client
        .simple_query(&format!("SET rockstream.sequence = {sequence}; BEGIN"))
        .await
        .expect("begin fixture transaction");
    for (&id, change) in &epoch.customers {
        match (&change.before, &change.after) {
            (None, Some(region)) => {
                assert!(
                    !customers.contains_key(&id),
                    "fixture inserts existing customer"
                );
                expect_one(
                    client,
                    "INSERT INTO customers (customer_id, region) VALUES ($1, $2)",
                    &[Type::INT8, Type::TEXT],
                    &[&id, region],
                )
                .await;
            }
            (Some(before), Some(region)) => {
                assert_eq!(
                    customers.get(&id),
                    Some(before),
                    "customer preimage mismatch"
                );
                expect_one(
                    client,
                    "UPDATE customers SET region = $1 WHERE customer_id = $2",
                    &[Type::TEXT, Type::INT8],
                    &[region, &id],
                )
                .await;
            }
            (Some(before), None) => {
                assert_eq!(
                    customers.get(&id),
                    Some(before),
                    "customer preimage mismatch"
                );
                expect_one(
                    client,
                    "DELETE FROM customers WHERE customer_id = $1",
                    &[Type::INT8],
                    &[&id],
                )
                .await;
            }
            (None, None) => panic!("empty customer change"),
        }
        if let Some(region) = &change.after {
            customers.insert(id, region.clone());
        } else {
            customers.remove(&id);
        }
    }
    for (&id, change) in &epoch.orders {
        match (&change.before, &change.after) {
            (None, Some((customer_id, cents))) => {
                assert!(!orders.contains_key(&id), "fixture inserts existing order");
                let amount = format_cents(*cents);
                let sql = format!(
                    "INSERT INTO orders (order_id, customer_id, amount) VALUES ($1, $2, {amount})"
                );
                expect_one(client, &sql, &[Type::INT8, Type::INT8], &[&id, customer_id]).await;
            }
            (Some(before), Some((customer_id, cents))) => {
                assert_eq!(orders.get(&id), Some(before), "order preimage mismatch");
                let amount = format_cents(*cents);
                let sql = format!(
                    "UPDATE orders SET customer_id = $2, amount = {amount} WHERE order_id = $1"
                );
                expect_one(client, &sql, &[Type::INT8, Type::INT8], &[&id, customer_id]).await;
            }
            (Some(before), None) => {
                assert_eq!(orders.get(&id), Some(before), "order preimage mismatch");
                expect_one(
                    client,
                    "DELETE FROM orders WHERE order_id = $1",
                    &[Type::INT8],
                    &[&id],
                )
                .await;
            }
            (None, None) => panic!("empty order change"),
        }
        if let Some(order) = &change.after {
            orders.insert(id, *order);
        } else {
            orders.remove(&id);
        }
    }
}

async fn write_status(client: &tokio_postgres::Client, sequence: i64) -> String {
    let statement = client
        .prepare_typed("SELECT rockstream_write_status($1)", &[Type::INT8])
        .await
        .expect("prepare durable write status query");
    let status = client
        .query_one(&statement, &[&sequence])
        .await
        .expect("query durable write status")
        .get::<_, String>(0);
    status
        .strip_prefix("accepted:")
        .expect("durable acceptance is reported separately")
        .to_owned()
}

async fn read_rows(client: &tokio_postgres::Client) -> Vec<(String, String, String)> {
    client
        .simple_query("BEGIN READ ONLY")
        .await
        .expect("begin pinned result read");
    let messages = client
        .simple_query("SELECT * FROM analytics.sales_by_region")
        .await
        .expect("read named durable result");
    let mut rows = messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some((
                row.get(0).expect("region is non-null").to_owned(),
                row.get(1).expect("order count is non-null").to_owned(),
                row.get(2).expect("revenue is non-null").to_owned(),
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    rows.sort();
    client
        .simple_query("COMMIT")
        .await
        .expect("release pinned result read");
    rows
}

#[cfg(feature = "test-publication-gate")]
async fn postgres_w1g_rows(client: &tokio_postgres::Client) -> Vec<(String, String, String)> {
    let rows = client
        .query(
            "SELECT c.region, count(*)::text, sum(o.amount)::text FROM public.customers c JOIN public.orders o ON c.customer_id = o.customer_id GROUP BY c.region ORDER BY c.region COLLATE \"C\"",
            &[],
        )
        .await
        .expect("query independent PostgreSQL W1-G oracle");
    rows.into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

#[cfg(feature = "test-publication-gate")]
async fn wait_for_rows(client: &tokio_postgres::Client, expected: &[(String, String, String)]) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if read_rows(client).await == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Rockstream did not publish the exact PostgreSQL W1-G cut");
}

async fn wait_and_read(
    client: &tokio_postgres::Client,
    token: &str,
    expected: &[(String, String, String)],
) {
    assert!(
        client
            .simple_query(&format!(
                "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.sales_by_region"
            ))
            .await
            .is_ok(),
        "wait for the exact accepted token to publish"
    );
    let mut expected = expected.to_vec();
    expected.sort();
    assert_eq!(read_rows(client).await, expected);
}

#[cfg(feature = "test-publication-gate")]
async fn wait_for_file(path: PathBuf, timeout: Duration) {
    tokio::time::timeout(timeout, async {
        while !path.is_file() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("executable did not reach the gated publication boundary");
}

fn oracle_rows(
    customers: &BTreeMap<i64, String>,
    orders: &BTreeMap<i64, (i64, i64)>,
) -> Vec<(String, String, String)> {
    w1g_oracle::evaluate(customers, orders)
        .into_iter()
        .map(|(region, (count, cents))| (region, count.to_string(), format_cents(cents)))
        .collect()
}

fn format_cents(cents: i64) -> String {
    let absolute = cents.unsigned_abs();
    format!(
        "{}{}.{:02}",
        if cents < 0 { "-" } else { "" },
        absolute / 100,
        absolute % 100
    )
}

fn expected_w1g_cut(cut: i64) -> Vec<(String, String, String)> {
    include_str!("../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| {
            let [row_cut, region, count, cents]: [&str; 4] = line
                .split(',')
                .collect::<Vec<_>>()
                .try_into()
                .expect("expected fixture row has four columns");
            (row_cut.parse::<i64>().expect("fixture cut is numeric") == cut).then(|| {
                let cents = cents.parse::<i64>().expect("fixture cents are numeric");
                (region.to_owned(), count.to_owned(), format_cents(cents))
            })
        })
        .collect()
}

#[cfg(unix)]
fn checked_smoke_token(token: &str) {
    assert!(
        rock_runtime::WriteToken::from_hex(token).is_ok(),
        "malformed accepted token"
    );
}

#[cfg(unix)]
async fn chart_w1g_write(client: &tokio_postgres::Client, tokens: &FsPath) {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tokens)
        .expect("create new task token file");
    assert_eq!(read_rows(client).await, Vec::new());
    let status_query = client
        .prepare_typed("SELECT rockstream_write_status($1)", &[Type::INT8])
        .await
        .expect("prepare initial write status");
    for sequence in 1..=2_i64 {
        let status = client
            .query_one(&status_query, &[&sequence])
            .await
            .expect("read initial write status")
            .get::<_, String>(0);
        assert!(status == "not_found", "task sequence already exists");
    }
    let (mut customers, mut orders) = (BTreeMap::new(), BTreeMap::new());
    for (index, epoch) in w1g_transactions().iter().take(2).enumerate() {
        let sequence = i64::try_from(index + 1).unwrap();
        let token = apply_w1g_epoch(client, sequence, epoch, &mut customers, &mut orders).await;
        checked_smoke_token(&token);
        writeln!(file, "{token}").expect("write task token");
        file.sync_all().expect("persist task token");
        let expected = oracle_rows(&customers, &orders);
        assert_eq!(expected, expected_w1g_cut(sequence));
        wait_and_read(client, &token, &expected).await;
    }
}

#[cfg(unix)]
fn chart_read_tokens(
    file: &mut fs::File,
    expected: std::ops::RangeInclusive<usize>,
) -> Vec<String> {
    let mut saved = String::new();
    file.take(16_389)
        .read_to_string(&mut saved)
        .expect("read task tokens");
    assert!(saved.len() <= 16_388, "task token record exceeds its bound");
    let saved = saved.lines().map(str::to_owned).collect::<Vec<_>>();
    assert!(
        expected.contains(&saved.len()),
        "unexpected task token count"
    );
    for token in &saved {
        checked_smoke_token(token);
    }
    saved
}

#[cfg(unix)]
async fn chart_verify_tokens(client: &tokio_postgres::Client, saved: &[String]) {
    for (index, token) in saved.iter().enumerate() {
        assert!(
            write_status(client, i64::try_from(index + 1).unwrap()).await == *token,
            "accepted token changed after recovery"
        );
    }
}

#[cfg(unix)]
fn chart_fixture_state(
    history: &[FixtureEpoch],
) -> (BTreeMap<i64, String>, BTreeMap<i64, (i64, i64)>) {
    let (mut customers, mut orders) = (BTreeMap::new(), BTreeMap::new());
    for epoch in history {
        for (&id, change) in &epoch.customers {
            assert_eq!(customers.get(&id), change.before.as_ref());
            if let Some(region) = &change.after {
                customers.insert(id, region.clone());
            } else {
                customers.remove(&id);
            }
        }
        for (&id, change) in &epoch.orders {
            assert_eq!(orders.get(&id), change.before.as_ref());
            if let Some(order) = change.after {
                orders.insert(id, order);
            } else {
                orders.remove(&id);
            }
        }
    }
    (customers, orders)
}

#[cfg(unix)]
async fn chart_w1g_recover(client: &tokio_postgres::Client, tokens: &FsPath) {
    use std::io::Write;
    let mut file = fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open(tokens)
        .expect("open task tokens");
    let saved = chart_read_tokens(&mut file, 2..=3);
    chart_verify_tokens(client, &saved).await;
    let history = w1g_transactions();
    let (mut customers, mut orders) = chart_fixture_state(&history[..saved.len()]);
    let recovered = oracle_rows(&customers, &orders);
    assert!(
        !recovered.is_empty(),
        "recovery control must be distinguishable from empty state"
    );
    assert_eq!(
        recovered,
        expected_w1g_cut(i64::try_from(saved.len()).unwrap())
    );
    wait_and_read(client, saved.last().unwrap(), &recovered).await;
    for (index, epoch) in history.iter().enumerate().skip(saved.len()) {
        let sequence = i64::try_from(index + 1).unwrap();
        let token = apply_w1g_epoch(client, sequence, epoch, &mut customers, &mut orders).await;
        checked_smoke_token(&token);
        writeln!(file, "{token}").expect("write task token");
        file.sync_all().expect("persist task token");
        let expected = oracle_rows(&customers, &orders);
        assert_eq!(expected, expected_w1g_cut(sequence));
        wait_and_read(client, &token, &expected).await;
    }
}

#[cfg(unix)]
async fn chart_w1g_winner(client: &tokio_postgres::Client, tokens: &FsPath) {
    let mut file = fs::File::open(tokens).expect("open task tokens");
    let saved = chart_read_tokens(&mut file, 4..=4);
    chart_verify_tokens(client, &saved).await;
    let (customers, orders) = chart_fixture_state(&w1g_transactions());
    let expected = oracle_rows(&customers, &orders);
    assert_eq!(expected, expected_w1g_cut(4));
    wait_and_read(client, &saved[3], &expected).await;
}

#[cfg(unix)]
fn run_chart_driver(data: &LocalData, address: &str, phase: &str, isolated: &str) -> String {
    let port = address
        .strip_prefix("127.0.0.1:")
        .expect("loopback address");
    let mut child = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "chart_w1g_task_driver",
            "--ignored",
            "--exact",
            "--nocapture",
        ])
        .env("ROCKSTREAM_G2_ISOLATED", isolated)
        .env("ROCKSTREAM_G2_PORT", port)
        .env("ROCKSTREAM_G2_PASSWORD_FILE", data.0.join("local-password"))
        .env("ROCKSTREAM_G2_TOKENS_FILE", data.0.join("chart-tokens"))
        .env("ROCKSTREAM_G2_PHASE", phase)
        .env("RUST_BACKTRACE", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start chart driver subprocess");
    let deadline = std::time::Instant::now() + Duration::from_secs(125);
    loop {
        if child.try_wait().expect("inspect chart driver").is_some() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            child.kill().expect("terminate chart driver");
            child.wait().expect("reap chart driver");
            panic!("chart driver subprocess exceeded its timeout");
        }
        thread::sleep(Duration::from_millis(50));
    }
    let output = child
        .wait_with_output()
        .expect("collect chart driver output");
    assert_eq!(
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),
        "driver exit status disagrees with test result"
    );
    let output = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.contains(PASSWORD), "driver exposed the password");
    output
}

#[cfg(unix)]
#[tokio::test]
async fn chart_w1g_driver_checks_nonempty_recovery_and_continuation() {
    tokio::time::timeout(Duration::from_secs(420), async {
        let data = LocalData::new();
        let tokens = data.0.join("chart-tokens");
        let mut server = RunningServer::start(&data);
        let address = server.address().await;
        let output = run_chart_driver(&data, &address, "write", "0");
        assert!(
            output.contains("0 passed; 1 failed"),
            "missing opt-in must fail"
        );
        assert!(output.contains("assertion `left == right` failed"));
        assert!(!tokens.exists());
        let output = run_chart_driver(&data, &address, "invalid", "1");
        assert!(
            output.contains("0 passed; 1 failed"),
            "invalid phase must fail"
        );
        assert!(output.contains("phase == \"write\""));
        assert!(!tokens.exists());
        fs::write(data.0.join("local-password"), b"incorrect-task-password").unwrap();
        let output = run_chart_driver(&data, &address, "write", "1");
        assert!(
            output.contains("0 passed; 1 failed"),
            "incorrect password must fail"
        );
        assert!(output.contains("connect to task deployment"));
        assert!(!output.contains("incorrect-task-password"));
        assert!(!tokens.exists());
        fs::write(data.0.join("local-password"), PASSWORD).unwrap();
        let write_output = run_chart_driver(&data, &address, "write", "1");
        assert!(
            write_output.contains("1 passed; 0 failed"),
            "write phase failed"
        );
        let saved = fs::read_to_string(&tokens).unwrap();
        assert!(saved.lines().all(|token| token.len() == 314));
        assert!(
            rock_runtime::WriteToken::from_hex("00000000-0000-0000-0000-000000000000").is_err()
        );
        let output = run_chart_driver(&data, &address, "write", "1");
        assert!(
            output.contains("0 passed; 1 failed"),
            "existing tokens must fail"
        );
        assert!(output.contains("create new task token file"));
        assert_eq!(fs::read_to_string(&tokens).unwrap(), saved);
        for token in saved.lines() {
            assert!(!write_output.contains(token));
            assert!(!output.contains(token));
        }
        use std::io::Write;
        let (client, connection) = connect(&address).await;
        let history = w1g_transactions();
        let (mut customers, mut orders) = chart_fixture_state(&history[..2]);
        let third = apply_w1g_epoch(&client, 3, &history[2], &mut customers, &mut orders).await;
        let third_expected = oracle_rows(&customers, &orders);
        assert_eq!(third_expected, expected_w1g_cut(3));
        wait_and_read(&client, &third, &third_expected).await;
        let mut token_file = fs::OpenOptions::new().append(true).open(&tokens).unwrap();
        writeln!(token_file, "{third}").unwrap();
        token_file.sync_all().unwrap();
        drop(client);
        connection.abort();
        server.stop().await;
        let mut server = RunningServer::start(&data);
        let output = run_chart_driver(&data, &server.address().await, "recover", "1");
        assert!(
            output.contains("1 passed; 0 failed"),
            "recover phase failed"
        );
        let saved = fs::read_to_string(&tokens).unwrap();
        for token in saved.lines() {
            assert!(!output.contains(token));
        }
        server.stop().await;
        let mut server = RunningServer::start(&data);
        let output = run_chart_driver(&data, &server.address().await, "winner", "1");
        assert!(output.contains("1 passed; 0 failed"), "winner phase failed");
        for token in saved.lines() {
            assert!(!output.contains(token));
        }
        server.stop().await;
    })
    .await
    .expect("local chart driver regression exceeded its timeout");
}

// Explicit task-only port-forward; never runs during the ordinary test suite.
#[cfg(unix)]
#[tokio::test]
#[ignore = "requires an explicitly prepared isolated local chart deployment"]
async fn chart_w1g_task_driver() {
    assert_eq!(std::env::var("ROCKSTREAM_G2_ISOLATED").as_deref(), Ok("1"));
    let port: u16 = std::env::var("ROCKSTREAM_G2_PORT")
        .unwrap()
        .parse()
        .unwrap();
    assert_ne!(port, 0);
    let mut password = String::new();
    fs::File::open(std::env::var_os("ROCKSTREAM_G2_PASSWORD_FILE").unwrap())
        .unwrap()
        .take(4097)
        .read_to_string(&mut password)
        .unwrap();
    assert!(password.len() <= 4096, "task password exceeds its bound");
    let password = password.trim_end_matches(['\r', '\n']);
    assert!(!password.is_empty());
    let tokens = PathBuf::from(std::env::var_os("ROCKSTREAM_G2_TOKENS_FILE").unwrap());
    let phase = std::env::var("ROCKSTREAM_G2_PHASE").unwrap();
    assert!(phase == "write" || phase == "recover" || phase == "winner");
    let mut config = tokio_postgres::Config::new();
    config
        .host("127.0.0.1")
        .port(port)
        .user("rockstream_local")
        .password(password)
        .dbname("rockstream");
    tokio::time::timeout(Duration::from_secs(120), async {
        if phase == "write" {
            assert_ne!(password, "g2-invalid-password-control");
            let error = config
                .clone()
                .password("g2-invalid-password-control")
                .connect(NoTls)
                .await
                .err()
                .expect("bad password must be rejected");
            assert_eq!(
                error.as_db_error().map(|error| error.code().code()),
                Some("28P01")
            );
            let rendered = format!("{error}\n{error:?}");
            assert!(
                !rendered.contains(password) && !rendered.contains("g2-invalid-password-control"),
                "authentication error exposed a password"
            );
        }
        let (client, connection) = config
            .connect(NoTls)
            .await
            .unwrap_or_else(|_| panic!("connect to task deployment"));
        let connection = tokio::spawn(async move {
            let _ = connection.await;
        });
        if phase == "write" {
            chart_w1g_write(&client, &tokens).await;
        } else if phase == "recover" {
            chart_w1g_recover(&client, &tokens).await;
        } else {
            chart_w1g_winner(&client, &tokens).await;
        }
        drop(client);
        connection.abort();
    })
    .await
    .expect("task driver exceeded its timeout");
}

#[tokio::test]
async fn local_w1g_quickstart_accepts_publishes_reads_and_recovers_after_restart()
-> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = RunningServer::start(&data);
    let address = server.address().await;
    assert!(address.starts_with("127.0.0.1:"));

    let contention = Command::new(env!("CARGO_BIN_EXE_rockstream"))
        .args([
            "--data-dir",
            data.0.to_str().expect("temporary path is utf-8"),
            "--port",
            "0",
        ])
        .env("ROCKSTREAM_LOCAL_PASSWORD", PASSWORD)
        .env_remove("ROCKSTREAM_LOCAL_PASSWORD_FILE")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("attempt concurrent local owner");
    assert!(!contention.status.success());
    let contention_stdout = String::from_utf8_lossy(&contention.stdout);
    let contention_stderr = String::from_utf8_lossy(&contention.stderr);
    assert!(contention_stderr.contains("another local owner"));
    assert!(!contention_stdout.contains(PASSWORD));
    assert!(!contention_stderr.contains(PASSWORD));
    reject_unauthorized_credentials(&address, "rockstream_local", "incorrect-local-password").await;
    reject_unauthorized_credentials(&address, "other", PASSWORD).await;

    let history = w1g_transactions();
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let (client, connection) = connect(&address).await;
    let empty = oracle_rows(&customers, &orders);
    assert_eq!(empty, expected_w1g_cut(0));
    assert_eq!(read_rows(&client).await, empty);
    let first = apply_w1g_epoch(&client, 1, &history[0], &mut customers, &mut orders).await;
    let first_expected = oracle_rows(&customers, &orders);
    assert_eq!(first_expected, expected_w1g_cut(1));
    wait_and_read(&client, &first, &first_expected).await;
    let progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert!(
        progress
            .get::<_, Option<i64>>(12)
            .is_some_and(|micros| micros >= 0)
    );

    let second = apply_w1g_epoch(&client, 2, &history[1], &mut customers, &mut orders).await;
    let second_expected = oracle_rows(&customers, &orders);
    assert_eq!(second_expected, expected_w1g_cut(2));
    drop(client);
    connection.abort();
    server.stop().await;

    let mut restarted = RunningServer::start(&data);
    let restart_address = restarted.address().await;
    let (client, connection) = connect(&restart_address).await;
    let recovered_token = write_status(&client, 2).await;
    assert_eq!(recovered_token, second, "accepted token survives restart");
    wait_and_read(&client, &recovered_token, &second_expected).await;
    let progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(progress.get::<_, Option<i64>>(12), None);
    for (index, epoch) in history.iter().enumerate().skip(2) {
        let sequence = index as i64 + 1;
        let token = apply_w1g_epoch(&client, sequence, epoch, &mut customers, &mut orders).await;
        let expected = oracle_rows(&customers, &orders);
        assert_eq!(expected, expected_w1g_cut(sequence));
        wait_and_read(&client, &token, &expected).await;
    }
    drop(client);
    connection.abort();
    restarted.stop().await;
    Ok(())
}

#[tokio::test]
async fn local_connection_limit_releases_after_disconnect_and_canceled_waiter()
-> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = RunningServer::start(&data);
    let address = server.address().await;
    let mut connections = Vec::new();
    for _ in 0..4 {
        connections.push(connect(&address).await);
    }
    let port = address.strip_prefix("127.0.0.1:").unwrap();
    let params = format!(
        "host=127.0.0.1 port={port} user=rockstream_local password={PASSWORD} dbname=rockstream sslmode=disable"
    );
    let config: tokio_postgres::Config = params.parse()?;
    let socket = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect(&address),
    )
    .await??;
    let mut waiting = Box::pin(config.connect_raw(socket, NoTls));
    assert!(
        tokio::time::timeout(Duration::from_millis(250), waiting.as_mut())
            .await
            .is_err()
    );
    let (client, connection) = connections.pop().unwrap();
    drop(client);
    connection.abort();
    let (client, connection) = tokio::time::timeout(Duration::from_secs(10), waiting).await??;
    connections.push((
        client,
        tokio::spawn(async move {
            let _ = connection.await;
        }),
    ));

    let socket = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect(&address),
    )
    .await??;
    let mut canceled = Box::pin(config.connect_raw(socket, NoTls));
    assert!(
        tokio::time::timeout(Duration::from_millis(250), canceled.as_mut())
            .await
            .is_err()
    );
    drop(canceled);
    let (client, connection) = connections.pop().unwrap();
    drop(client);
    connection.abort();
    let (client, connection) =
        tokio::time::timeout(Duration::from_secs(10), connect(&address)).await?;

    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let accepted = apply_w1g_epoch(
        &client,
        1,
        &w1g_transactions()[0],
        &mut customers,
        &mut orders,
    )
    .await;
    let expected = expected_w1g_cut(1);
    assert_eq!(oracle_rows(&customers, &orders), expected);
    wait_and_read(&client, &accepted, &expected).await;
    drop(client);
    connection.abort();
    for (client, connection) in connections {
        drop(client);
        connection.abort();
    }
    server.stop().await;

    let mut restarted = RunningServer::start(&data);
    let address = restarted.address().await;
    let (client, connection) = connect(&address).await;
    assert_eq!(write_status(&client, 1).await, accepted);
    wait_and_read(&client, &accepted, &expected).await;
    drop(client);
    connection.abort();
    restarted.stop().await;
    Ok(())
}

#[tokio::test]
async fn local_transaction_limit_rejects_without_acceptance_retries_and_recovers()
-> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = RunningServer::start(&data);
    let address = server.address().await;
    reject_unauthorized_credentials(&address, "rockstream_local", "wrong-password").await;
    let (client, connection) = connect(&address).await;

    client
        .simple_query("SET rockstream.sequence = 1; BEGIN")
        .await?;
    for id in 1..=31 {
        client
            .simple_query(&format!(
                "INSERT INTO customers (customer_id, region) VALUES ({id}, 'north')"
            ))
            .await?;
    }
    client
        .simple_query("INSERT INTO orders (order_id, customer_id, amount) VALUES (1, 1, 7.00)")
        .await?;
    let error = client
        .simple_query("INSERT INTO customers (customer_id, region) VALUES (32, 'north')")
        .await
        .expect_err("the thirty-third distinct change exceeds the configured limit");
    assert_eq!(error.code().map(|code| code.code()), Some("54000"));
    let error = client
        .simple_query("COMMIT")
        .await
        .expect_err("a rejected transaction cannot commit");
    assert_eq!(error.code().map(|code| code.code()), Some("25P02"));
    client.simple_query("ROLLBACK").await?;
    let status = client
        .query_one("SELECT rockstream_write_status(1)", &[])
        .await?
        .get::<_, String>(0);
    assert_eq!(
        status, "not_found",
        "rejected input was not durably accepted"
    );
    assert_eq!(read_rows(&client).await, Vec::new());

    client
        .simple_query("SET rockstream.sequence = 1; BEGIN")
        .await?;
    for id in 1..=31 {
        client
            .simple_query(&format!(
                "INSERT INTO customers (customer_id, region) VALUES ({id}, 'north')"
            ))
            .await?;
    }
    client
        .simple_query("INSERT INTO orders (order_id, customer_id, amount) VALUES (1, 1, 7.00)")
        .await?;
    client.simple_query("COMMIT").await?;
    let accepted = write_status(&client, 1).await;
    let expected = vec![("north".to_owned(), "1".to_owned(), "7.00".to_owned())];
    wait_and_read(&client, &accepted, &expected).await;
    drop(client);
    connection.abort();
    server.stop().await;

    let mut restarted = RunningServer::start(&data);
    let address = restarted.address().await;
    let (client, connection) = connect(&address).await;
    assert_eq!(write_status(&client, 1).await, accepted);
    wait_and_read(&client, &accepted, &expected).await;
    drop(client);
    connection.abort();
    restarted.stop().await;
    Ok(())
}

#[tokio::test]
async fn local_query_grant_is_durable_and_removed_when_bootstrap_policy_changes()
-> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = RunningServer::start_with_query_role(&data, true);
    let address = server.address().await;
    assert_metadata_excludes_configured_passwords(&data.0.join("metadata"));
    reject_unauthorized_credentials(&address, "reports_reader", "wrong-reader-password").await;
    let (owner, owner_connection) = connect(&address).await;
    let history = w1g_transactions();
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let token = apply_w1g_epoch(&owner, 1, &history[0], &mut customers, &mut orders).await;
    let expected = oracle_rows(&customers, &orders);
    wait_and_read(&owner, &token, &expected).await;

    let (reader, reader_connection) = connect_as(&address, "reports_reader", READER_PASSWORD).await;
    assert_eq!(read_rows(&reader).await, expected);
    let progress = reader
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    let metric_row = format!("{progress:?}");
    for secret in [PASSWORD, READER_PASSWORD] {
        assert!(
            !metric_row.contains(secret),
            "progress diagnostics leaked a configured secret"
        );
    }
    let catalog = reader
        .query("SELECT * FROM rockstream_catalog()", &[])
        .await?;
    assert_eq!(catalog.len(), 2);
    assert_eq!(
        catalog[1].get::<_, Option<String>>(2).as_deref(),
        Some("sales_by_region")
    );
    let status_error = reader
        .query("SELECT rockstream_write_status(1)", &[])
        .await
        .unwrap_err();
    assert_eq!(status_error.code().map(|code| code.code()), Some("42501"));
    assert_sql_error_excludes_configured_passwords(&status_error);
    let denied_wait = reader
        .simple_query(&format!(
            "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.sales_by_region"
        ))
        .await
        .expect_err("query principal cannot wait on an owner token");
    assert_eq!(denied_wait.code().map(|code| code.code()), Some("42501"));
    assert_sql_error_excludes_configured_passwords(&denied_wait);
    let write_error = reader
        .simple_query("INSERT INTO orders (order_id, customer_id, amount) VALUES (99, 1, 1.00)")
        .await
        .unwrap_err();
    assert_eq!(write_error.code().map(|code| code.code()), Some("42501"));
    assert_sql_error_excludes_configured_passwords(&write_error);
    drop(reader);
    reader_connection.abort();
    drop(owner);
    owner_connection.abort();
    server.stop().await;

    let mut restarted = RunningServer::start_with_query_role(&data, true);
    let restart_address = restarted.address().await;
    let (reader, reader_connection) =
        connect_as(&restart_address, "reports_reader", READER_PASSWORD).await;
    assert_eq!(read_rows(&reader).await, expected);
    drop(reader);
    reader_connection.abort();
    restarted.stop().await;

    let mut owner_only = RunningServer::start(&data);
    let owner_only_address = owner_only.address().await;
    reject_unauthorized_credentials(&owner_only_address, "reports_reader", READER_PASSWORD).await;
    owner_only.stop().await;
    Ok(())
}

#[cfg(feature = "test-publication-gate")]
#[tokio::test]
async fn local_w1g_recovers_accepted_input_after_sigkill_before_publication()
-> Result<(), Box<dyn Error>> {
    w1g_recovers_accepted_input_after_sigkill_before_publication(None, None, None).await
}

#[cfg(all(unix, feature = "test-publication-gate"))]
#[tokio::test]
#[ignore = "requires an explicitly prepared disposable local Silo bucket"]
async fn silo_w1g_recovers_accepted_input_after_sigkill_before_publication()
-> Result<(), Box<dyn Error>> {
    assert_eq!(
        std::env::var("ROCKSTREAM_SILO_ISOLATED").as_deref(),
        Ok("1")
    );
    let port = std::env::var("ROCKSTREAM_SILO_PORT")?;
    let bucket = std::env::var("ROCKSTREAM_SILO_BUCKET")?;
    let trap = std::net::TcpListener::bind("127.0.0.1:0")?;
    trap.set_nonblocking(true)?;
    let proxy = format!("http://{}", trap.local_addr()?);
    w1g_recovers_accepted_input_after_sigkill_before_publication(
        Some((&port, &bucket, &proxy)),
        None,
        None,
    )
    .await?;
    assert_eq!(
        trap.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    Ok(())
}

#[cfg(all(unix, feature = "test-publication-gate"))]
#[tokio::test]
#[ignore = "requires an explicitly prepared disposable local Silo bucket and SlateDB binaries"]
async fn silo_w1g_recovers_accepted_input_across_slatedb_versions() -> Result<(), Box<dyn Error>> {
    assert_eq!(
        std::env::var("ROCKSTREAM_SILO_ISOLATED").as_deref(),
        Ok("1")
    );
    let writer_binary = std::env::var("ROCKSTREAM_SLATE_WRITER_BINARY")?;
    let recovery_binary = std::env::var("ROCKSTREAM_SLATE_RECOVERY_BINARY")?;
    let port = std::env::var("ROCKSTREAM_SILO_PORT")?;
    let bucket = std::env::var("ROCKSTREAM_SILO_BUCKET")?;
    let trap = std::net::TcpListener::bind("127.0.0.1:0")?;
    trap.set_nonblocking(true)?;
    let proxy = format!("http://{}", trap.local_addr()?);
    w1g_recovers_accepted_input_after_sigkill_before_publication(
        Some((&port, &bucket, &proxy)),
        Some(FsPath::new(&writer_binary)),
        Some(FsPath::new(&recovery_binary)),
    )
    .await?;
    assert_eq!(
        trap.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "Silo requests reached the ambient proxy"
    );
    Ok(())
}

#[cfg(all(unix, feature = "test-publication-gate"))]
#[tokio::test]
#[ignore = "requires Docker Desktop cgroup v2 and the pinned local images"]
async fn docker_cgroup_oom_recovers_durable_w1g() {
    let source_only = std::env::var("ROCKSTREAM_MS100_CDC_ONLY").as_deref() == Ok("1");
    docker_cgroup_w1g_workload(source_only).await;
}

#[cfg(all(unix, feature = "test-publication-gate"))]
async fn docker_cgroup_w1g_workload(source_only: bool) {
    use std::os::unix::fs::PermissionsExt;

    const RUST_IMAGE: &str = "rust:1.100.1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc";
    const RUST_DIGEST: &str = "e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc";
    const DEBIAN_IMAGE: &str = "debian:bookworm-slim";
    const DEBIAN_DIGEST: &str = "e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e";
    const POSTGRES_IMAGE: &str =
        "postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328";
    const POSTGRES_DIGEST: &str =
        "64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328";
    const SILO_IMAGE: &str =
        "pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329";
    const SILO_USER: &str = "rockstream-local";
    const SILO_PASSWORD: &str = "rockstream-local-test-only";
    const MEMORY_LIMIT: u64 = 512 * 1024 * 1024;
    const RECOVERY_HEADROOM: u64 = 128 * 1024 * 1024;

    let suffix = format!(
        "{}-{:x}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos()
    );
    let builder_tag = format!("rockstream:p25-builder-{suffix}");
    let runtime_tag = format!("rockstream:p25-runtime-{suffix}");
    let silo_name = format!("rockstream-p25-silo-{suffix}");
    let oom_name = format!("rockstream-p25-oom-{suffix}");
    let recovery_name = format!("rockstream-p25-recovery-{suffix}");
    let postgres_name = format!("rockstream-p25-postgres-{suffix}");
    let source_name = format!("rockstream-p25-source-{suffix}");
    let silo_port = docker_local_port();
    let pg_port = loop {
        let port = docker_local_port();
        if port != silo_port {
            break port;
        }
    };
    let bucket = format!("g2-oom-{}", suffix.replace('-', ""));
    let source_bucket = format!("g2-source-cgroup-{}", suffix.replace('-', ""));
    let root = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let data = LocalData::docker();
    let gate = data.0.join("gate");
    fs::create_dir(&gate).expect("create test-only OOM gate");
    fs::set_permissions(&gate, fs::Permissions::from_mode(0o777))
        .expect("allow the unprivileged container to write test markers");
    fs::write(data.0.join("local-password"), PASSWORD).expect("write test-only password fixture");
    let evidence = std::env::temp_dir().join(format!("rockstream-ms100-cgroup-evidence-{suffix}"));
    fs::create_dir(&evidence).expect("create retained cgroup evidence directory");
    let revision = Command::new("git")
        .args([
            "-C",
            root.to_str().expect("workspace path is UTF-8"),
            "rev-parse",
            "HEAD",
        ])
        .output()
        .expect("read the exact candidate revision");
    assert!(revision.status.success(), "git rev-parse failed");
    fs::write(
        evidence.join("candidate.txt"),
        String::from_utf8_lossy(&revision.stdout).trim(),
    )
    .expect("preserve exact candidate revision");
    let diff = Command::new("git")
        .args([
            "-C",
            root.to_str().expect("workspace path is UTF-8"),
            "diff",
            "--binary",
            "HEAD",
        ])
        .output()
        .expect("capture the exact uncommitted test diff");
    assert!(diff.status.success(), "git diff failed");
    fs::write(evidence.join("candidate.diff"), diff.stdout)
        .expect("preserve the exact tested diff");
    let mut resources = DockerResources::new();
    resources.preserve_failure_evidence(evidence.clone());
    for name in [
        &silo_name,
        &oom_name,
        &recovery_name,
        &postgres_name,
        &source_name,
    ] {
        assert!(
            !docker_output(&["container", "inspect", name])
                .status
                .success(),
            "generated Docker container name already exists"
        );
    }
    for tag in [&builder_tag, &runtime_tag] {
        assert!(
            !docker_output(&["image", "inspect", tag]).status.success(),
            "generated Docker image tag already exists"
        );
    }
    if !source_only {
        resources
            .images
            .extend([builder_tag.clone(), runtime_tag.clone()]);
    }

    let info = docker_text(&["info", "--format", "{{.CgroupVersion}} {{.MemTotal}}"]);
    let mut fields = info.split_whitespace();
    assert_eq!(fields.next(), Some("2"), "Docker must expose cgroup v2");
    let docker_memory = fields
        .next()
        .expect("Docker reports memory capacity")
        .parse::<u64>()
        .expect("Docker memory capacity is numeric");
    assert!(
        docker_memory >= 8 * 1024 * 1024 * 1024,
        "Docker has less than 8 GiB total memory"
    );
    let docker_meminfo = docker_text(&[
        "run",
        "--pull=never",
        "--rm",
        "--network",
        "none",
        "--entrypoint",
        "cat",
        DEBIAN_IMAGE,
        "/proc/meminfo",
    ]);
    let docker_available_memory_kib = docker_meminfo
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next() == Some("MemAvailable:"))
                .then(|| fields.next()?.parse::<u64>().ok())
                .flatten()
        })
        .expect("Docker reports available memory");
    assert!(
        docker_available_memory_kib >= 8 * 1024 * 1024,
        "Docker has less than 8 GiB of available memory"
    );

    let mut images = vec![(RUST_IMAGE, RUST_DIGEST), (DEBIAN_IMAGE, DEBIAN_DIGEST)];
    if source_only {
        images.push((POSTGRES_IMAGE, POSTGRES_DIGEST));
    }
    for (image, digest) in images {
        let repositories = docker_text(&[
            "image",
            "inspect",
            "--format",
            "{{join .RepoDigests \" \"}}",
            image,
        ]);
        assert!(
            repositories.contains(digest),
            "{image} is not the pinned local image"
        );
    }
    let silo_repositories = docker_text(&[
        "image",
        "ls",
        "--digests",
        "--format",
        "{{.Repository}}@{{.Digest}}",
        "pgsty/silo",
    ]);
    assert!(
        silo_repositories.lines().any(|image| image == SILO_IMAGE),
        "the pinned Silo image is not present locally"
    );

    let host_disk = Command::new("df")
        .args(["-Pk", root.to_str().expect("workspace path is UTF-8")])
        .output()
        .expect("df is available for the host disk check");
    assert!(host_disk.status.success(), "host disk check failed");
    let host_available = String::from_utf8_lossy(&host_disk.stdout)
        .lines()
        .last()
        .and_then(|line| line.split_whitespace().nth(3))
        .expect("df reports host available space")
        .parse::<u64>()
        .expect("host available space is numeric");
    assert!(
        host_available >= 10 * 1024 * 1024,
        "host disk headroom is below 10 GiB"
    );
    let docker_disk = docker_text(&[
        "run",
        "--pull=never",
        "--rm",
        "--network",
        "none",
        "--entrypoint",
        "df",
        DEBIAN_IMAGE,
        "-Pk",
        "/",
    ]);
    let docker_available_disk_kib = docker_disk
        .lines()
        .last()
        .and_then(|line| line.split_whitespace().nth(3))
        .expect("Docker df reports available space")
        .parse::<u64>()
        .expect("Docker available space is numeric");
    assert!(
        docker_available_disk_kib >= 10 * 1024 * 1024,
        "Docker disk headroom is below 10 GiB"
    );
    println!(
        "P25_DOCKER_PREFLIGHT cgroup_v2=true docker_memory_bytes={docker_memory} docker_available_memory_kib={docker_available_memory_kib} host_disk_available_kib={host_available} docker_disk_available_kib={docker_available_disk_kib}"
    );
    let curl = Command::new("curl")
        .arg("--version")
        .output()
        .expect("curl is available for local Silo setup");
    assert!(curl.status.success(), "curl preflight failed");
    let cargo_home = std::env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cargo")))
        .expect("Cargo home is configured");
    let registry = cargo_home.join("registry");
    assert!(
        registry.is_dir(),
        "the host Cargo registry cache is required"
    );
    assert!(
        registry
            .join("src/index.crates.io-1949cf8c6b5b557f/tokio-1.54.2")
            .is_dir(),
        "the pinned tokio source must be available for the offline Linux build"
    );
    let registry_mount = format!(
        "type=bind,source={},target=/usr/local/cargo/registry,readonly",
        registry.display()
    );
    let build_command = if source_only {
        r#"export CARGO_TARGET_DIR=/test/target
cargo build --locked --offline --features test-publication-gate --package rock-cli --bin rockstream
cargo test --locked --offline --features test-publication-gate --package rock-cli --test local_quickstart --no-run
found=0
for candidate in /test/target/debug/build/rock-cli/*/out/local_quickstart-* /test/target/debug/deps/local_quickstart-*; do
    printf 'test-gated artifact candidate: %s\n' "$candidate"
    case "$candidate" in *.d) continue ;; esac
    if [ -f "$candidate" ] && [ -x "$candidate" ]; then
        install -m 755 "$candidate" /test/local_quickstart
        found=$((found + 1))
    fi
done
printf 'test-gated executable count: %s\n' "$found"
test "$found" -eq 1
"#
    } else {
        "cargo build --locked --offline --features test-publication-gate --package rock-cli --bin rockstream && install -m 755 target/debug/rockstream /out/rockstream"
    };

    let builder_image = if source_only {
        RUST_IMAGE
    } else {
        let builder = Command::new("docker")
            .args([
                "build",
                "--progress=plain",
                "--resource",
                "memory=6g",
                "--resource",
                "cpu-quota=400000",
                "--target",
                "build",
                "--tag",
                &builder_tag,
            ])
            .arg(&root)
            .output()
            .expect("start the pinned Linux build image");
        fs::write(
            evidence.join("builder-image.log"),
            [builder.stdout.as_slice(), builder.stderr.as_slice()].concat(),
        )
        .expect("preserve build-image diagnostics");
        assert!(
            builder.status.success(),
            "pinned Linux image build failed:\n{}\n{}",
            String::from_utf8_lossy(&builder.stdout),
            String::from_utf8_lossy(&builder.stderr)
        );
        builder_tag.as_str()
    };

    let mut build_cli = Command::new("docker");
    build_cli.args(["run", "--rm"]);
    // Rustup may need the repository-pinned toolchain; Cargo dependency resolution stays offline.
    if !source_only {
        build_cli.args(["--network", "none"]);
    }
    build_cli.args(["--memory=4g", "--memory-swap=4g", "--cpus=4"]);
    if source_only {
        build_cli
            .args(["--workdir", "/src", "--mount"])
            .arg(format!(
                "type=bind,source={},target=/src,readonly",
                root.display()
            ))
            .args(["--mount"])
            .arg(format!(
                "type=bind,source={},target=/test",
                data.0.display()
            ));
    } else {
        build_cli
            .args(["--mount"])
            .arg(format!("type=bind,source={},target=/out", data.0.display()));
    }
    let build_cli = build_cli
        .args([
            "--mount",
            &registry_mount,
            "--entrypoint",
            "/bin/sh",
            builder_image,
            "-ec",
            build_command,
        ])
        .output()
        .expect("build the test-gated Rockstream executable");
    fs::write(
        evidence.join("linux-build.log"),
        [build_cli.stdout.as_slice(), build_cli.stderr.as_slice()].concat(),
    )
    .expect("preserve offline Linux build output");
    assert!(
        build_cli.status.success(),
        "test-gated executable build failed:\n{}\n{}",
        String::from_utf8_lossy(&build_cli.stdout),
        String::from_utf8_lossy(&build_cli.stderr)
    );
    if !source_only {
        let runtime = Command::new("docker")
            .args([
                "build",
                "--progress=plain",
                "--resource",
                "memory=6g",
                "--resource",
                "cpu-quota=400000",
                "--tag",
                &runtime_tag,
            ])
            .arg(&root)
            .output()
            .expect("build the pinned runtime image");
        fs::write(
            evidence.join("runtime-image.log"),
            [runtime.stdout.as_slice(), runtime.stderr.as_slice()].concat(),
        )
        .expect("preserve runtime-image diagnostics");
        assert!(
            runtime.status.success(),
            "pinned runtime image build failed:\n{}\n{}",
            String::from_utf8_lossy(&runtime.stdout),
            String::from_utf8_lossy(&runtime.stderr)
        );
    }

    let silo_start = vec![
        "run".to_owned(),
        "--detach".to_owned(),
        "--name".to_owned(),
        silo_name.clone(),
        "--memory=512m".to_owned(),
        "--memory-swap=512m".to_owned(),
        "--cpus=1".to_owned(),
        "--publish".to_owned(),
        format!("127.0.0.1:{silo_port}:9000"),
        "--publish".to_owned(),
        format!("127.0.0.1:{pg_port}:55432"),
        "--env".to_owned(),
        format!("MINIO_ROOT_USER={SILO_USER}"),
        "--env".to_owned(),
        format!("MINIO_ROOT_PASSWORD={SILO_PASSWORD}"),
        SILO_IMAGE.to_owned(),
        "server".to_owned(),
        "/data".to_owned(),
    ];
    resources.containers.push(silo_name.clone());
    docker_text(&silo_start);
    let silo_bindings = docker_text(&[
        "inspect",
        "--format",
        "{{json .HostConfig.PortBindings}}",
        &silo_name,
    ]);
    assert_eq!(
        silo_bindings.matches("127.0.0.1").count(),
        2,
        "Silo and pgwire ports are published only on loopback"
    );

    let health_url = format!("http://127.0.0.1:{silo_port}/minio/health/cluster");
    let mut silo_ready = false;
    for _ in 0..60 {
        let response = Command::new("curl")
            .args([
                "--noproxy",
                "*",
                "--silent",
                "--show-error",
                "--max-time",
                "1",
                "--output",
                "/dev/null",
                "--write-out",
                "%{http_code}",
                &health_url,
            ])
            .output()
            .expect("curl Silo health check");
        if response.status.success() && response.stdout == b"200" {
            silo_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        silo_ready,
        "Silo did not become ready: {}",
        docker_logs(&silo_name)
    );

    let bucket_url = format!("http://127.0.0.1:{silo_port}/{bucket}");
    let bucket_create = Command::new("curl")
        .args([
            "--noproxy",
            "*",
            "--silent",
            "--show-error",
            "--max-time",
            "10",
            "--http1.1",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "--user",
            &format!("{SILO_USER}:{SILO_PASSWORD}"),
            "--request",
            "PUT",
            "--output",
            "/dev/null",
            "--write-out",
            "%{http_code}",
            &bucket_url,
        ])
        .output()
        .expect("create the unique Silo bucket");
    assert!(
        bucket_create.status.success() && bucket_create.stdout == b"200",
        "create isolated Silo bucket failed: {} {}",
        String::from_utf8_lossy(&bucket_create.stdout),
        String::from_utf8_lossy(&bucket_create.stderr)
    );

    if source_only {
        let source_bucket_url = format!("http://127.0.0.1:{silo_port}/{source_bucket}");
        let source_bucket_create = Command::new("curl")
            .args([
                "--noproxy",
                "*",
                "--silent",
                "--show-error",
                "--max-time",
                "10",
                "--http1.1",
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--user",
                &format!("{SILO_USER}:{SILO_PASSWORD}"),
                "--request",
                "PUT",
                "--output",
                "/dev/null",
                "--write-out",
                "%{http_code}",
                &source_bucket_url,
            ])
            .output()
            .expect("create the source workload's unique Silo bucket");
        assert!(
            source_bucket_create.status.success() && source_bucket_create.stdout == b"200",
            "create the source workload bucket failed"
        );
        let source_bucket_listing = Command::new("curl")
            .args([
                "--noproxy",
                "*",
                "--silent",
                "--show-error",
                "--max-time",
                "10",
                "--http1.1",
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--user",
                &format!("{SILO_USER}:{SILO_PASSWORD}"),
                "--output",
                "-",
                "--write-out",
                "\n%{http_code}",
                &source_bucket_url,
            ])
            .output()
            .expect("verify the new source bucket is empty");
        assert!(source_bucket_listing.status.success());
        let source_listing = String::from_utf8_lossy(&source_bucket_listing.stdout);
        assert!(source_listing.ends_with("\n200"));
        assert!(!source_listing.contains("<Contents>"));

        let postgres_start = vec![
            "run".to_owned(),
            "--detach".to_owned(),
            "--name".to_owned(),
            postgres_name.clone(),
            "--network".to_owned(),
            format!("container:{silo_name}"),
            "--memory=1g".to_owned(),
            "--memory-swap=1g".to_owned(),
            "--cpus=2".to_owned(),
            "--env".to_owned(),
            format!("POSTGRES_PASSWORD={POSTGRES_CGROUP_PASSWORD}"),
            POSTGRES_IMAGE.to_owned(),
            "-c".to_owned(),
            "wal_level=logical".to_owned(),
            "-c".to_owned(),
            "max_wal_senders=4".to_owned(),
            "-c".to_owned(),
            "max_replication_slots=4".to_owned(),
        ];
        resources.containers.push(postgres_name.clone());
        docker_text(&postgres_start);
        let mut postgres_ready = false;
        for _ in 0..120 {
            if docker_output(&[
                "exec",
                &postgres_name,
                "pg_isready",
                "-h",
                "127.0.0.1",
                "-U",
                "postgres",
                "-d",
                "postgres",
            ])
            .status
            .success()
            {
                postgres_ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(
            postgres_ready,
            "pinned PostgreSQL did not become ready: {}",
            docker_logs(&postgres_name)
        );

        let test_runner_script = r#"
set -eu
test -x /test/target/debug/rockstream
set +e
RUST_BACKTRACE=1 /test/local_quickstart --ignored --exact silo_postgres_w1g_replays_accepted_transaction_before_feedback --nocapture > /test/source-test.log 2>&1
test_status=$?
set -e
cat /test/source-test.log
memory_max=$(cat /sys/fs/cgroup/memory.max)
memory_peak=$(cat /sys/fs/cgroup/memory.peak)
memory_events=$(tr '\n' ',' < /sys/fs/cgroup/memory.events)
printf 'MS100_SOURCE_CGROUP test_status=%s memory_max=%s memory_peak=%s recovery_headroom=%s memory_events=%s\n' "$test_status" "$memory_max" "$memory_peak" "$((memory_max - memory_peak))" "$memory_events" | tee /test/source-cgroup.txt
test "$test_status" -eq 0
test "$memory_max" -eq 536870912
test "$memory_peak" -le 402653184
"#;
        let test_runner = Command::new("docker")
        .args([
            "run",
            "--detach",
            "--name",
            &source_name,
            "--network",
            &format!("container:{silo_name}"),
            "--memory=512m",
            "--memory-swap=512m",
            "--cpus=2",
            "--mount",
        ])
        .arg(format!("type=bind,source={},target=/test", data.0.display()))
        .args([
            "--env",
            "ROCKSTREAM_SILO_ISOLATED=1",
            "--env",
            "ROCKSTREAM_SILO_PORT=9000",
            "--env",
            &format!("ROCKSTREAM_SILO_BUCKET={source_bucket}"),
            "--env",
            &format!("ROCKSTREAM_TEST_POSTGRES_SOURCE_URL=postgresql://postgres:{POSTGRES_CGROUP_PASSWORD}@127.0.0.1:5432/postgres?sslmode=disable"),
            "--entrypoint",
            "/bin/sh",
            builder_image,
            "-ec",
            test_runner_script,
        ])
        .output()
        .expect("start the PostgreSQL source test under the Rockstream cgroup limit");
        fs::write(
            evidence.join("source-runner-create.log"),
            [test_runner.stdout.as_slice(), test_runner.stderr.as_slice()].concat(),
        )
        .expect("preserve source-runner startup output");
        assert!(
            test_runner.status.success(),
            "the source cgroup test runner did not start: {}",
            evidence.display()
        );
        resources.containers.push(source_name.clone());
        let runner_memory = docker_text(&[
            "inspect",
            "--format",
            "{{.HostConfig.Memory}} {{.HostConfig.MemorySwap}} {{.HostConfig.NetworkMode}}",
            &source_name,
        ]);
        assert_eq!(
            runner_memory,
            format!(
                "{MEMORY_LIMIT} {MEMORY_LIMIT} container:{}",
                docker_text(&["inspect", "--format", "{{.Id}}", &silo_name])
            )
        );
        let (wait_sender, wait_receiver) = mpsc::channel();
        let wait_name = source_name.clone();
        thread::spawn(move || {
            let _ = wait_sender.send(Command::new("docker").args(["wait", &wait_name]).output());
        });
        let source_wait = match wait_receiver.recv_timeout(Duration::from_secs(900)) {
            Ok(Ok(output)) => {
                assert!(output.status.success(), "docker wait failed");
                String::from_utf8_lossy(&output.stdout).trim().to_owned()
            }
            Ok(Err(error)) => panic!("docker wait failed: {error}"),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let logs = docker_output(&["logs", &source_name]);
                fs::write(
                    evidence.join("source-runner-timeout.log"),
                    [logs.stdout.as_slice(), logs.stderr.as_slice()].concat(),
                )
                .expect("preserve source-runner output before timeout cleanup");
                let state = docker_text(&[
                    "inspect",
                    "--format",
                    "status={{.State.Status}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}} memory={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}}",
                    &source_name,
                ]);
                fs::write(evidence.join("source-runner-timeout.state"), &state)
                    .expect("preserve source-runner state before timeout cleanup");
                panic!(
                    "source cgroup workload exceeded its 15-minute bound; evidence: {}",
                    evidence.display()
                );
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => panic!("docker wait process disconnected"),
        };
        fs::write(evidence.join("source-runner-wait.txt"), &source_wait)
            .expect("preserve source-runner exit status");
        let source_logs = docker_output(&["logs", &source_name]);
        let source_log = [source_logs.stdout.as_slice(), source_logs.stderr.as_slice()].concat();
        fs::write(evidence.join("source-runner.log"), &source_log)
            .expect("preserve source workload diagnostics before cleanup");
        let source_state = docker_text(&[
            "inspect",
            "--format",
            "status={{.State.Status}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}} memory={{.HostConfig.Memory}} swap={{.HostConfig.MemorySwap}}",
            &source_name,
        ]);
        fs::write(evidence.join("source-runner.state"), &source_state)
            .expect("preserve source-runner resource diagnostics");
        for (name, label) in [(&silo_name, "silo"), (&postgres_name, "postgres")] {
            let output = docker_output(&["logs", name]);
            let mut log = output.stdout;
            log.extend_from_slice(&output.stderr);
            fs::write(evidence.join(format!("{label}.log")), log)
                .expect("preserve dependency startup diagnostics before cleanup");
        }
        assert_eq!(
            source_wait, "0",
            "source cgroup runner failed: {source_state}"
        );
        assert!(
            source_state.contains("status=exited oom=false exit=0"),
            "source cgroup runner failed: {source_state}"
        );
        let source_log = String::from_utf8_lossy(&source_log);
        assert!(
            source_log.contains(
                "test silo_postgres_w1g_replays_accepted_transaction_before_feedback ... ok"
            ) && source_log.contains("test result: ok. 1 passed; 0 failed;"),
            "the actual PostgreSQL/Silo source integration did not pass; evidence: {}",
            evidence.display()
        );
        let cgroup = fs::read_to_string(data.0.join("source-cgroup.txt"))
            .expect("source runner preserved its cgroup measurement");
        fs::write(evidence.join("source-cgroup.txt"), &cgroup)
            .expect("retain source cgroup measurement");
        assert!(cgroup.contains(&format!("memory_max={MEMORY_LIMIT}")));
        let source_peak = cgroup
            .split_whitespace()
            .find_map(|part| part.strip_prefix("memory_peak="))
            .expect("cgroup output includes the aggregate memory peak")
            .parse::<u64>()
            .expect("cgroup memory peak is numeric");
        assert!(
            source_peak <= MEMORY_LIMIT - RECOVERY_HEADROOM,
            "source integration peak {source_peak} leaves less than 128 MiB"
        );
        println!(
            "MS100_SOURCE_CGROUP_EVIDENCE exact_test=passed measurement=runner_plus_rockstream memory_max={MEMORY_LIMIT} memory_peak={source_peak} recovery_headroom={}",
            MEMORY_LIMIT - source_peak
        );
        return;
    }

    let gate_dir = "/test/gate";
    let mut start_server = |name: &str, inject_oom: bool| {
        let mut command = Command::new("docker");
        command.args([
            "run",
            "--detach",
            "--name",
            name,
            "--network",
            &format!("container:{silo_name}"),
            "--memory=512m",
            "--memory-swap=512m",
            "--cpus=2",
            "--mount",
        ]);
        command
            .arg(format!(
                "type=bind,source={},target=/test",
                data.0.display()
            ))
            .args([
                "--env",
                "HOME=/tmp",
                "--env",
                "ROCKSTREAM_LOCAL_PASSWORD_FILE=/test/local-password",
                "--env",
                "ROCKSTREAM_TEST_LISTEN_ADDRESS=0.0.0.0:55432",
            ]);
        if inject_oom {
            command.args([
                "--env",
                &format!("ROCKSTREAM_TEST_CGROUP_OOM_AFTER_ACCEPT_DIR={gate_dir}"),
            ]);
        }
        command.args([
            "--entrypoint",
            "/test/rockstream",
            &runtime_tag,
            "--data-dir",
            "/tmp/rockstream",
            "--backend",
            "silo",
            "--silo-port",
            "9000",
            "--silo-bucket",
            &bucket,
            "--port",
            "55432",
        ]);
        resources.containers.push(name.to_owned());
        let output = command.output().expect("start the Rockstream cgroup");
        assert!(
            output.status.success(),
            "Rockstream container failed to start: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    };

    start_server(&oom_name, true);
    let silo_id = docker_text(&["inspect", "--format", "{{.Id}}", &silo_name]);
    assert_eq!(
        docker_text(&[
            "inspect",
            "--format",
            "{{.HostConfig.NetworkMode}}",
            &oom_name,
        ]),
        format!("container:{silo_id}"),
        "Rockstream shares only the task-owned Silo network namespace"
    );
    docker_text(&[
        "exec",
        "--user",
        "10001:10001",
        &oom_name,
        "sh",
        "-c",
        "test -w /test/gate && test -r /test/local-password && test -x /test/rockstream",
    ]);
    let ready = wait_for_docker_ready(&oom_name).await;
    assert!(
        !ready.contains(PASSWORD),
        "Rockstream READY exposed the password"
    );
    assert!(
        ready.starts_with("READY backend=silo-local address=0.0.0.0:55432 "),
        "unexpected Rockstream READY line: {ready}; {}",
        docker_diagnostics(&oom_name)
    );

    assert_eq!(docker_cgroup_value(&oom_name, "memory.max"), MEMORY_LIMIT);
    let initial_memory = docker_cgroup_value(&oom_name, "memory.current");
    assert!(
        initial_memory < MEMORY_LIMIT,
        "Rockstream reached its process memory limit before the workload"
    );
    println!("P25_DOCKER_READY {ready} memory_max={MEMORY_LIMIT} initial_memory={initial_memory}");
    let host_address = format!("127.0.0.1:{pg_port}");
    let (client, connection) = connect_docker(&host_address, &oom_name).await;
    let status = tokio::time::timeout(
        Duration::from_secs(10),
        client.query_one("SELECT rockstream_write_status(1)", &[]),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "authenticated startup SQL timed out: {}",
            docker_diagnostics(&oom_name)
        )
    })
    .unwrap_or_else(|error| {
        panic!(
            "authenticated startup SQL failed: {error}; {}",
            docker_diagnostics(&oom_name)
        )
    });
    assert_eq!(
        status.get::<_, String>(0),
        "not_found",
        "the isolated bucket starts without accepted input"
    );
    println!("P25_DOCKER_STARTUP_READY authenticated_status=not_found");
    let initial_progress = tokio::time::timeout(
        Duration::from_secs(10),
        client.query_one("SELECT * FROM rockstream_progress()", &[]),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "pre-workload progress SQL timed out: {}",
            docker_diagnostics(&oom_name)
        )
    })
    .unwrap_or_else(|error| {
        panic!(
            "pre-workload progress SQL failed: {error}; {}",
            docker_diagnostics(&oom_name)
        )
    });
    let initial_generation = initial_progress.get::<_, i64>(3);

    let history = w1g_transactions();
    let (mut customers, mut orders) = (BTreeMap::new(), BTreeMap::new());
    stage_w1g_epoch(&client, 1, &history[0], &mut customers, &mut orders).await;
    let first_expected = oracle_rows(&customers, &orders);
    assert_eq!(first_expected, expected_w1g_cut(1));
    let lost_response = {
        let commit = client.simple_query("COMMIT");
        tokio::pin!(commit);
        let marker = gate.join("accepted-before-response");
        tokio::select! {
            result = &mut commit => panic!("COMMIT unexpectedly returned before cgroup OOM: {result:?}"),
            _ = wait_for_file(marker.clone(), Duration::from_secs(60)) => {}
        }
        let before_oom = docker_cgroup_value(&oom_name, "memory.current");
        assert!(
            before_oom < MEMORY_LIMIT,
            "normal accepted write reached the cgroup limit"
        );
        fs::write(gate.join("exhaust-memory"), b"start")
            .expect("trigger test-only cgroup memory pressure");
        tokio::time::timeout(Duration::from_secs(30), &mut commit)
            .await
            .expect("the client did not observe the OOM disconnect")
            .expect_err("the OOM process must not acknowledge the accepted transaction")
            .to_string()
    };
    assert!(
        !lost_response.is_empty(),
        "the client reports the unacknowledged COMMIT outcome"
    );
    drop(client);
    connection.abort();

    let oom_exit = docker_text(&["wait", &oom_name]);
    let oom_state = docker_text(&[
        "inspect",
        "--format",
        "{{.State.Status}} {{.State.OOMKilled}} {{.State.ExitCode}}",
        &oom_name,
    ]);
    assert_eq!(
        oom_state,
        "exited true 137",
        "Rockstream was not terminated by the bounded cgroup OOM: {oom_exit}; {}",
        docker_diagnostics(&oom_name)
    );

    start_server(&recovery_name, false);
    let recovery_ready = wait_for_docker_ready(&recovery_name).await;
    assert!(
        !recovery_ready.contains(PASSWORD),
        "recovery READY exposed the password"
    );
    assert!(
        recovery_ready.starts_with("READY backend=silo-local address=0.0.0.0:55432 "),
        "unexpected recovery READY line: {recovery_ready}; {}",
        docker_diagnostics(&recovery_name)
    );
    let (client, connection) = connect_docker(&host_address, &recovery_name).await;
    tokio::time::timeout(
        Duration::from_secs(10),
        client.query_one("SELECT rockstream_write_status(1)", &[]),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "authenticated recovery SQL timed out: {}",
            docker_diagnostics(&recovery_name)
        )
    })
    .unwrap_or_else(|error| {
        panic!(
            "authenticated recovery SQL failed: {error}; {}",
            docker_diagnostics(&recovery_name)
        )
    });
    println!("P25_DOCKER_RECOVERY_READY {recovery_ready} authenticated_status_sql=true");
    let accepted = write_status(&client, 1).await;
    checked_smoke_token(&accepted);
    wait_and_read(&client, &accepted, &first_expected).await;
    let recovered_progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await
        .expect("read recovered owner progress");
    assert_eq!(
        (
            recovered_progress.get::<_, i64>(0),
            recovered_progress.get::<_, i64>(1),
            recovered_progress.get::<_, i64>(2),
        ),
        (1, 1, 1),
        "the durable input is recovered and published once"
    );
    assert!(
        recovered_progress.get::<_, i64>(3) > initial_generation,
        "the replacement owner has a newer durable fence"
    );
    client
        .simple_query("SET rockstream.sequence = 1; BEGIN; COMMIT")
        .await
        .expect("retry the same accepted identity after losing its response");
    assert_eq!(write_status(&client, 1).await, accepted);

    for (index, epoch) in history.iter().enumerate().skip(1) {
        let sequence = i64::try_from(index + 1).expect("fixture sequence fits i64");
        let token = apply_w1g_epoch(&client, sequence, epoch, &mut customers, &mut orders).await;
        let expected = oracle_rows(&customers, &orders);
        assert_eq!(expected, expected_w1g_cut(sequence));
        wait_and_read(&client, &token, &expected).await;
    }
    let progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await
        .expect("read completed W1-G progress");
    assert_eq!(
        (
            progress.get::<_, i64>(0),
            progress.get::<_, i64>(1),
            progress.get::<_, i64>(2),
        ),
        (4, 4, 4),
        "incremental maintenance publishes the complete history"
    );
    assert_eq!(
        docker_text(&[
            "inspect",
            "--format",
            "{{.State.Status}} {{.State.OOMKilled}}",
            &recovery_name,
        ]),
        "running false",
        "the successful recovery workload is the non-OOM control"
    );
    let final_expected = oracle_rows(&customers, &orders);
    assert_eq!(final_expected, expected_w1g_cut(4));
    assert_eq!(read_rows(&client).await, final_expected);

    let recovery_peak = docker_cgroup_value(&recovery_name, "memory.peak");
    assert_eq!(
        docker_cgroup_value(&recovery_name, "memory.max"),
        MEMORY_LIMIT
    );
    assert!(
        recovery_peak <= MEMORY_LIMIT - RECOVERY_HEADROOM,
        "recovery peak {recovery_peak} leaves less than the required 128 MiB"
    );
    println!(
        "P25_CGROUP_RECOVERY oom_killed=true accepted_lost_response=true recovered_and_retried=true owner_generation={initial_generation}->{} accepted/computed/published=4/4/4 memory_max={MEMORY_LIMIT} recovery_peak={recovery_peak} recovery_headroom={}",
        progress.get::<_, i64>(3),
        MEMORY_LIMIT - recovery_peak
    );
    drop(client);
    connection.abort();
    docker_text(&["stop", &recovery_name]);
}

#[cfg(feature = "test-publication-gate")]
async fn w1g_recovers_accepted_input_after_sigkill_before_publication(
    silo: Option<(&str, &str, &str)>,
    writer_binary: Option<&FsPath>,
    recovery_binary: Option<&FsPath>,
) -> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = match writer_binary {
        Some(binary) => {
            RunningServer::start_with_store_binary(&data, false, true, false, silo, binary)
        }
        None => RunningServer::start_with_store(&data, false, true, false, silo),
    };
    let address = server.address().await;
    let (client, connection) = connect(&address).await;
    let history = w1g_transactions();
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();

    let accepted = apply_w1g_epoch(&client, 1, &history[0], &mut customers, &mut orders).await;
    let expected = oracle_rows(&customers, &orders);
    assert_eq!(expected, expected_w1g_cut(1));
    wait_for_file(data.0.join("publication-pending"), Duration::from_secs(10)).await;

    let (wait_client, wait_connection) = connect(&address).await;
    let wait_token = accepted.clone();
    let mut waiting = tokio::spawn(async move {
        wait_client
            .simple_query(&format!(
                "WAIT FOR PUBLICATION '{wait_token}' IN VIEW analytics.sales_by_region"
            ))
            .await
    });
    wait_for_file(
        data.0.join("publication-wait-pending"),
        Duration::from_secs(10),
    )
    .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut waiting)
            .await
            .is_err(),
        "an external publication waiter must not bypass the closed test gate"
    );

    let progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await?;
    assert_eq!(
        (
            progress.get::<_, i64>(0),
            progress.get::<_, i64>(1),
            progress.get::<_, i64>(2),
        ),
        (1, 1, 0),
        "the executable exposes accepted and computed input before publication"
    );
    assert_eq!(read_rows(&client).await, expected_w1g_cut(0));

    drop(client);
    connection.abort();
    server.kill().await;
    assert!(
        waiting.await?.is_err(),
        "the planned SIGKILL interrupts the waiting client"
    );
    wait_connection.abort();

    if silo.is_some() {
        fs::remove_dir_all(&data.0).expect("remove local state after confirmed Silo owner exit");
        fs::create_dir(&data.0).expect("recreate empty local directory for restart credentials");
        assert!(
            fs::read_dir(&data.0)
                .expect("inspect the recreated local directory")
                .next()
                .is_none(),
            "the Silo owner restarts without prior local files"
        );
    }

    let mut restarted = match recovery_binary {
        Some(binary) => {
            RunningServer::start_with_store_binary(&data, false, false, false, silo, binary)
        }
        None => RunningServer::start_with_store(&data, false, false, false, silo),
    };
    let restart_address = restarted.address().await;
    let (client, connection) = connect(&restart_address).await;
    let recovered = write_status(&client, 1).await;
    assert_eq!(recovered, accepted, "accepted token survives process loss");
    client
        .simple_query("SET rockstream.sequence = 1; BEGIN; COMMIT")
        .await
        .expect("retry the same accepted input after process loss");
    assert_eq!(write_status(&client, 1).await, recovered);
    wait_and_read(&client, &recovered, &expected).await;
    let next = apply_w1g_epoch(
        &client,
        2,
        &w1g_transactions()[1],
        &mut customers,
        &mut orders,
    )
    .await;
    assert_ne!(next, recovered, "the next transaction has a distinct token");
    assert_eq!(write_status(&client, 2).await, next);
    let next_expected = oracle_rows(&customers, &orders);
    assert_eq!(next_expected, expected_w1g_cut(2));
    wait_and_read(&client, &next, &next_expected).await;
    drop(client);
    connection.abort();
    restarted.stop().await;
    Ok(())
}

#[tokio::test]
async fn local_w1g_dropped_view_catalog_and_restart() -> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = RunningServer::start(&data);
    let address = server.address().await;
    let (client, connection) = connect(&address).await;
    let rows_before_denied_drop = read_rows(&client).await;

    let denied = client
        .simple_query("DROP VIEW analytics.sales_by_region")
        .await
        .expect_err("view drop is denied by default");
    assert_eq!(denied.code().map(|code| code.code()), Some("42501"));
    let catalog = client
        .query("SELECT * FROM rockstream_catalog()", &[])
        .await
        .expect("read the active catalog after denied drop");
    let active_view = catalog
        .iter()
        .find(|row| row.get::<_, String>(0) == "view")
        .expect("catalog contains the view");
    assert!(!active_view.get::<_, bool>(6));
    let rows = read_rows(&client).await;
    assert_eq!(rows, rows_before_denied_drop);
    drop(client);
    connection.abort();
    server.stop().await;

    let mut server = RunningServer::start_with_options(&data, true, false);
    let address = server.address().await;
    let (client, connection) = connect(&address).await;

    client.simple_query("BEGIN").await?;
    let error = client
        .simple_query("DROP VIEW analytics.sales_by_region")
        .await
        .expect_err("view drop is not allowed inside a transaction");
    assert_eq!(error.code().map(|code| code.code()), Some("25001"));
    client.simple_query("ROLLBACK").await?;
    client
        .simple_query("DROP VIEW analytics.sales_by_region")
        .await
        .expect("drop the configured view durably");
    let error = client
        .simple_query("DROP VIEW analytics.sales_by_region")
        .await
        .expect_err("dropping an absent view fails");
    assert_eq!(error.code().map(|code| code.code()), Some("42P01"));
    let catalog = client
        .query("SELECT * FROM rockstream_catalog()", &[])
        .await
        .expect("read the durable catalog tombstone");
    let view = catalog
        .iter()
        .find(|row| row.get::<_, String>(0) == "view")
        .expect("catalog retains the dropped view");
    assert_eq!(view.get::<_, String>(1), "analytics");
    assert_eq!(
        view.get::<_, Option<String>>(2).as_deref(),
        Some("sales_by_region")
    );
    assert!(view.get::<_, bool>(6));
    let progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await
        .expect("read dropped-view progress");
    assert!(progress.get::<_, bool>(7));
    let initial_owner_generation = progress.get::<_, i64>(3);
    let initial_snapshot_bytes = progress.get::<_, Option<i64>>(11);
    assert!(initial_snapshot_bytes.is_some_and(|bytes| bytes > 0));
    let error = client
        .query("SELECT * FROM analytics.sales_by_region", &[])
        .await
        .expect_err("dropped view cannot be read");
    assert_eq!(error.code().map(|code| code.code()), Some("42P01"));
    drop(client);
    connection.abort();
    server.stop().await;

    let mut restarted = RunningServer::start(&data);
    let address = restarted.address().await;
    let (client, connection) = connect(&address).await;
    let catalog = client
        .query("SELECT * FROM rockstream_catalog()", &[])
        .await
        .expect("recover the durable catalog tombstone without an active view");
    let view = catalog
        .iter()
        .find(|row| row.get::<_, String>(0) == "view")
        .expect("restarted catalog retains the dropped view");
    assert_eq!(view.get::<_, String>(1), "analytics");
    assert_eq!(
        view.get::<_, Option<String>>(2).as_deref(),
        Some("sales_by_region")
    );
    assert!(view.get::<_, bool>(6));
    let progress = client
        .query_one("SELECT * FROM rockstream_progress()", &[])
        .await
        .expect("recover dropped-view progress");
    assert!(progress.get::<_, bool>(7));
    assert_eq!(
        progress.get::<_, i64>(3),
        initial_owner_generation
            .checked_add(1)
            .expect("owner generation remains in BIGINT range")
    );
    assert_eq!(
        progress.get::<_, Option<i64>>(11),
        initial_snapshot_bytes,
        "the latest durable snapshot size survives restart"
    );
    let error = client
        .query("SELECT * FROM analytics.sales_by_region", &[])
        .await
        .expect_err("restarted dropped view remains unavailable");
    assert_eq!(error.code().map(|code| code.code()), Some("42P01"));
    drop(client);
    connection.abort();
    restarted.stop().await;
    Ok(())
}
