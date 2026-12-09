use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    io::{BufRead, BufReader},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_postgres::{NoTls, SimpleQueryMessage, types::Type};

const PASSWORD: &str = "rockstream-local-quickstart-password";

struct LocalData(PathBuf);

impl LocalData {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is after unix epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "rockstream-local-quickstart-{}-{nonce}",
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

struct RunningServer {
    child: Option<Child>,
    ready: Option<Receiver<Option<String>>>,
}

impl RunningServer {
    fn start(data: &LocalData) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rockstream"))
            .args([
                "--data-dir",
                data.0.to_str().expect("temporary path is utf-8"),
                "--port",
                "0",
                "--max-connections",
                "4",
            ])
            .env("ROCKSTREAM_LOCAL_PASSWORD", PASSWORD)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("start local Rockstream executable");
        let stdout = child.stdout.take().expect("capture readiness output");
        let (sender, ready) = mpsc::channel();
        thread::spawn(move || {
            let line = BufReader::new(stdout).lines().next().and_then(Result::ok);
            let _ = sender.send(line);
        });
        Self {
            child: Some(child),
            ready: Some(ready),
        }
    }

    async fn address(&mut self) -> String {
        let ready = self.ready.take().expect("readiness checked once");
        let line = tokio::task::spawn_blocking(move || ready.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("readiness reader did not panic")
            .expect("executable did not become ready")
            .expect("executable exited before readiness");
        assert!(line.starts_with("READY "), "unexpected readiness: {line}");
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

    async fn stop(mut self) {
        let mut child = self.child.take().expect("server process exists");
        let signal = Command::new("/bin/kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .expect("send clean-stop signal");
        assert!(signal.success(), "could not signal the local server");
        let status = tokio::task::spawn_blocking(move || child.wait())
            .await
            .expect("wait task did not panic")
            .expect("wait for local server");
        assert!(status.success(), "server exited unsuccessfully: {status}");
    }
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
    let port = address
        .strip_prefix("127.0.0.1:")
        .expect("local readiness address is loopback");
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user=rockstream_local password={PASSWORD} dbname=rockstream sslmode=disable"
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

async fn reject_wrong_password(address: &str) {
    let port = address
        .strip_prefix("127.0.0.1:")
        .expect("local readiness address is loopback");
    let connection = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user=rockstream_local password=incorrect-local-password dbname=rockstream sslmode=disable"
        ),
        NoTls,
    )
    .await;
    assert!(connection.is_err(), "incorrect password must be rejected");
}

async fn submit_sequence_one(client: &tokio_postgres::Client) -> String {
    client
        .simple_query("SET rockstream.sequence = 1; BEGIN")
        .await
        .expect("begin keyed transaction");
    let customer = client
        .prepare_typed(
            "INSERT INTO customers (customer_id, region) VALUES ($1, $2)",
            &[Type::INT8, Type::TEXT],
        )
        .await
        .expect("prepare keyed customer insert");
    client
        .execute(&customer, &[&7_i64, &"north"])
        .await
        .expect("insert keyed customer");
    let order = client
        .prepare_typed(
            "INSERT INTO orders (order_id, customer_id, amount) VALUES ($1, $2, 1.25)",
            &[Type::INT8, Type::INT8],
        )
        .await
        .expect("prepare keyed order insert");
    client
        .execute(&order, &[&70_i64, &7_i64])
        .await
        .expect("insert keyed order");
    client
        .simple_query("COMMIT")
        .await
        .expect("durably accept input");
    write_status(client, 1).await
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
    let token = status
        .strip_prefix("accepted:")
        .expect("durable acceptance is reported separately")
        .to_owned();
    assert_eq!(token.len(), 314, "write token remains opaque and exact");
    token
}

async fn wait_and_read(
    client: &tokio_postgres::Client,
    token: &str,
    expected: &[(String, String, String)],
) {
    client
        .simple_query(&format!(
            "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.sales_by_region"
        ))
        .await
        .expect("wait for the exact accepted token to publish");
    client
        .simple_query("BEGIN READ ONLY")
        .await
        .expect("begin pinned result read");
    let messages = client
        .simple_query("SELECT * FROM analytics.sales_by_region")
        .await
        .expect("read named durable result");
    let rows = messages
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
    assert_eq!(rows, expected);
    client
        .simple_query("COMMIT")
        .await
        .expect("release pinned result read");
}

fn oracle_rows(
    customers: &BTreeMap<i64, String>,
    orders: &BTreeMap<i64, (i64, i64)>,
) -> Vec<(String, String, String)> {
    w1g_oracle::evaluate(customers, orders)
        .into_iter()
        .map(|(region, (count, cents))| {
            let whole = cents / 100;
            let fraction = cents.abs() % 100;
            (region, count.to_string(), format!("{whole}.{fraction:02}"))
        })
        .collect()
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
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("attempt concurrent local owner");
    assert!(!contention.status.success());
    assert!(String::from_utf8_lossy(&contention.stderr).contains("another local owner"));
    reject_wrong_password(&address).await;

    let (client, connection) = connect(&address).await;
    let first = submit_sequence_one(&client).await;
    let mut customers = BTreeMap::from([(7, "north".to_owned())]);
    let orders = BTreeMap::from([(70, (7, 125))]);
    let first_expected = oracle_rows(&customers, &orders);
    wait_and_read(&client, &first, &first_expected).await;

    client
        .simple_query("SET rockstream.sequence = 2; BEGIN")
        .await
        .expect("begin second keyed transaction");
    let update = client
        .prepare_typed(
            "UPDATE customers SET region = $1 WHERE customer_id = $2",
            &[Type::TEXT, Type::INT8],
        )
        .await
        .expect("prepare primary-key update");
    assert_eq!(
        client
            .execute(&update, &[&"west", &7_i64])
            .await
            .expect("update customer by primary key"),
        1
    );
    client
        .simple_query("COMMIT")
        .await
        .expect("accept second input");
    customers.insert(7, "west".to_owned());
    let second_expected = oracle_rows(&customers, &orders);

    drop(client);
    connection.abort();
    server.stop().await;

    let mut restarted = RunningServer::start(&data);
    let restart_address = restarted.address().await;
    let (client, connection) = connect(&restart_address).await;
    let second = write_status(&client, 2).await;
    wait_and_read(&client, &second, &second_expected).await;
    drop(client);
    connection.abort();
    restarted.stop().await;
    Ok(())
}
