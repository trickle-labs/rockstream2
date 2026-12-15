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
}

impl Drop for LocalData {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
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
        let password_file = data.0.join("local-password");
        fs::write(&password_file, PASSWORD.as_bytes()).expect("write mounted password fixture");
        let reader_password_file = data.0.join("reader-password");
        if grant_select {
            fs::write(&reader_password_file, READER_PASSWORD.as_bytes())
                .expect("write reader password fixture");
        }
        let mut command = Command::new(env!("CARGO_BIN_EXE_rockstream"));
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
            .env_remove("ROCKSTREAM_TEST_PUBLICATION_GATE_DIR")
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
        let mut child = Self::command(
            data,
            allow_view_drop,
            pause_after_accept,
            grant_select,
            silo,
        )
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
        for secret in [PASSWORD, READER_PASSWORD] {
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
        for secret in [PASSWORD, READER_PASSWORD] {
            assert!(
                !diagnostic.contains(secret),
                "startup diagnostics leaked a configured secret"
            );
        }
        panic!("executable {reason}: {status}; stderr: {diagnostic}");
    }

    async fn stop(mut self) {
        let mut child = self.child.take().expect("server process exists");
        let signal = Command::new("/bin/kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .expect("send SIGTERM to the server");
        assert!(signal.success(), "could not signal the local server");
        let status = tokio::task::spawn_blocking(move || child.wait())
            .await
            .expect("wait task did not panic")
            .expect("wait for local server");
        assert!(status.success(), "server did not handle SIGTERM: {status}");
        let diagnostic = self
            .stderr
            .recv_timeout(Duration::from_secs(1))
            .unwrap_or_else(|error| format!("<startup diagnostics unavailable: {error}>"));
        for secret in [PASSWORD, READER_PASSWORD] {
            assert!(
                !diagnostic.contains(secret),
                "CLI diagnostics leaked a configured secret"
            );
        }
    }

    #[cfg(any(unix, feature = "test-publication-gate"))]
    async fn kill(mut self) {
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
    client
        .simple_query("COMMIT")
        .await
        .expect("durably accept fixture transaction");
    write_status(client, sequence).await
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
async fn wait_for_file(path: PathBuf) {
    tokio::time::timeout(Duration::from_secs(10), async {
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
fn chart_read_tokens(file: &mut fs::File, expected: usize) -> Vec<String> {
    let mut saved = String::new();
    file.take(16_389)
        .read_to_string(&mut saved)
        .expect("read task tokens");
    assert!(saved.len() <= 16_388, "task token record exceeds its bound");
    let saved = saved.lines().map(str::to_owned).collect::<Vec<_>>();
    assert_eq!(saved.len(), expected, "unexpected task token count");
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
    let saved = chart_read_tokens(&mut file, 2);
    chart_verify_tokens(client, &saved).await;
    let history = w1g_transactions();
    let (mut customers, mut orders) = chart_fixture_state(&history[..2]);
    let recovered = oracle_rows(&customers, &orders);
    assert!(
        !recovered.is_empty(),
        "recovery control must be distinguishable from empty state"
    );
    assert_eq!(recovered, expected_w1g_cut(2));
    wait_and_read(client, &saved[1], &recovered).await;
    for (index, epoch) in history.iter().enumerate().skip(2) {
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
    let saved = chart_read_tokens(&mut file, 4);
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
    w1g_recovers_accepted_input_after_sigkill_before_publication(None).await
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
    w1g_recovers_accepted_input_after_sigkill_before_publication(Some((&port, &bucket, &proxy)))
        .await?;
    assert_eq!(
        trap.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    Ok(())
}

#[cfg(feature = "test-publication-gate")]
async fn w1g_recovers_accepted_input_after_sigkill_before_publication(
    silo: Option<(&str, &str, &str)>,
) -> Result<(), Box<dyn Error>> {
    let data = LocalData::new();
    let mut server = RunningServer::start_with_store(&data, false, true, false, silo);
    let address = server.address().await;
    let (client, connection) = connect(&address).await;
    let history = w1g_transactions();
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();

    let accepted = apply_w1g_epoch(&client, 1, &history[0], &mut customers, &mut orders).await;
    let expected = oracle_rows(&customers, &orders);
    assert_eq!(expected, expected_w1g_cut(1));
    wait_for_file(data.0.join("publication-pending")).await;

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

    let mut restarted = RunningServer::start_with_store(&data, false, false, false, silo);
    let restart_address = restarted.address().await;
    let (client, connection) = connect(&restart_address).await;
    let recovered = write_status(&client, 1).await;
    assert_eq!(recovered, accepted, "accepted token survives process loss");
    wait_and_read(&client, &recovered, &expected).await;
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
