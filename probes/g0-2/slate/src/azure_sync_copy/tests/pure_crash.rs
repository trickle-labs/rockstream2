//! Two real worker processes share a persisted test-only Blob service.
use super::{http_date, Backend, Blob, Connector, Fixture};
use crate::{
    azure_metadata_worker::{Worker, Workload},
    http_metrics::HttpMetrics,
    run_pure_crash_worker, store_from_env,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{atomic::AtomicBool, mpsc, Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

const PHASE: &str = "ROCKSTREAM_G02_FAKE_CRASH_PHASE";
const STATE: &str = "ROCKSTREAM_G02_FAKE_CRASH_STATE";
const CHILD: &str = "azure_sync_copy::tests::checkpoint_clone::pure_crash::fake_crash_worker_child";
const MAX_STDOUT: u64 = 8192;
const READY: &[u8] = b"READY\n";
const RECOVERED: &[u8] = b"PURE-W1G-RECOVERED visible=3 progressed=4 retained=4\n";

#[test]
fn fake_crash_worker_child() {
    let Ok(role) = std::env::var(PHASE) else {
        return;
    };
    let phase = match role.as_str() {
        "publish" => Workload::CrashPublish,
        "recover" => Workload::CrashRecover,
        _ => panic!("unknown test worker phase"),
    };
    let worker = Worker::consume(io::stdin().lock(), time::OffsetDateTime::now_utc, phase).unwrap();
    let state = std::path::PathBuf::from(std::env::var_os(STATE).unwrap());
    let blobs = if phase == Workload::CrashRecover {
        serde_json::from_slice(&fs::read(&state).unwrap()).unwrap()
    } else {
        assert!(!state.exists());
        BTreeMap::new()
    };
    let fake = Connector {
        provider: Arc::new(Mutex::new(Backend {
            blobs,
            ..Backend::default()
        })),
        account: worker.account.clone(),
        container: worker.container.clone(),
        last_modified: http_date(),
        crash_state: Some(state),
    };
    let deadline = worker.deadline;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = store_from_env(
            Arc::new(HttpMetrics::default()),
            Arc::new(AtomicBool::new(false)),
            None,
            Some(worker),
            Some(Arc::new(fake)),
        )
        .unwrap();
        tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            run_pure_crash_worker(store, phase),
        )
        .await
        .expect("test crash worker deadline elapsed")
        .unwrap();
    });
}

fn spawn(role: &str, packet: &[u8], state: &Path) -> Child {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .args(["--exact", CHILD, "--nocapture"])
        .env(PHASE, role)
        .env(STATE, state)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap().write_all(packet);
    if let Err(error) = input {
        let _ = child.kill();
        let _ = child.wait();
        panic!("test worker handoff failed: {error}");
    }
    child
}

fn kill_at_ready(mut child: Child) -> i32 {
    let (tx, rx) = mpsc::channel();
    let pipe = child.stdout.take().unwrap();
    let reader = thread::spawn(move || -> io::Result<()> {
        let mut stdout = BufReader::new(pipe.take(MAX_STDOUT));
        loop {
            let mut line = Vec::new();
            if stdout.read_until(b'\n', &mut line)? == 0 || tx.send(line).is_err() {
                return Ok(());
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(15);
    let ready = loop {
        match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) if line == READY => break true,
            Ok(line) if line == b"\n" || line == b"running 1 test\n" => continue,
            _ => break false,
        }
    };
    let still_running = child.try_wait().unwrap().is_none();
    let kill = child.kill();
    let exited = child.wait().unwrap();
    reader.join().unwrap().unwrap();
    assert!(
        ready && still_running && kill.is_ok(),
        "publisher did not reach the armed stage"
    );
    assert!(
        rx.try_recv().is_err(),
        "publisher emitted output after READY"
    );
    let signal = exited.signal().unwrap();
    assert_eq!(signal, 9, "publisher must be reaped after SIGKILL");
    -signal
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn journal_digest(directory: &Path, run: &str, expected_publications: usize) -> String {
    let mut entries = fs::read_dir(directory).unwrap();
    let journal = entries.next().unwrap().unwrap();
    assert!(entries.next().is_none());
    let name = journal.file_name();
    let name = name.to_str().unwrap();
    assert!(name.starts_with(&format!("{run}-")) && name.ends_with(".jsonl"));
    let bytes = fs::read(journal.path()).unwrap();
    let records: Vec<Value> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records[0], json!({"version":1,"event":"run","run_id":run}));
    let root_hash = digest(
        format!("/rockstream-g02-{run}/rockstream-g02-{run}/pure-w1g-post-crash/pure-history/root")
            .as_bytes(),
    );
    let mut confirmed = 0;
    for attempt in records
        .iter()
        .filter(|row| row["event"] == "dispatch" && row["path_sha256"] == root_hash)
    {
        let count = records
            .iter()
            .filter(|row| {
                row["event"] == "outcome"
                    && row["id"] == attempt["id"]
                    && row["state"] == "ambiguous"
                    && row["status"] == 201
            })
            .count();
        assert_eq!(count, 1);
        confirmed += 1;
    }
    assert_eq!(confirmed, expected_publications);
    digest(&bytes)
}

#[test]
fn admitted_pure_w1g_crash_reopens_after_real_sigkill() {
    let fixture = Fixture::new();
    let grant = fixture.install_crash_workload();
    let run = grant["run_id"].as_str().unwrap();
    let state = fixture.directory().join("fake-blobs.json");
    let original = fixture.place_crash(&grant, Workload::CrashPublish);
    let exit = kill_at_ready(spawn("publish", &original, &state));
    let writer_journal = Path::new(grant["journal_directory"].as_str().unwrap());
    let writer_sha256 = journal_digest(writer_journal, run, 3);
    let root = format!("rockstream-g02-{run}/pure-w1g-post-crash/pure-history/root");
    let blobs: BTreeMap<String, Blob> = serde_json::from_slice(&fs::read(&state).unwrap()).unwrap();
    assert_eq!(blobs[&root].body, b"3:attempt-1,attempt-2,attempt-3");
    let recovery = fixture.seal_observed_crash(&grant, exit, &writer_sha256);
    let packet = fixture.place_crash(&recovery, Workload::CrashRecover);
    let journal = &grant["crash"]["recover_journal"];
    let output = spawn("recover", &packet, &state)
        .wait_with_output()
        .unwrap();
    assert!(
        output.status.success(),
        "recovery failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(output.stdout.len() as u64 <= MAX_STDOUT);
    let test_success = format!("test {CHILD} ... ok\n");
    let records: Vec<_> = output
        .stdout
        .split_inclusive(|byte| *byte == b'\n')
        .filter(|line| {
            !matches!(*line, b"\n" | b"running 1 test\n")
                && *line != test_success.as_bytes()
                && !line.starts_with(b"test result: ok. 1 passed;")
        })
        .collect();
    assert_eq!(records, [RECOVERED]);
    let recovered_journal = Path::new(journal["directory"].as_str().unwrap());
    journal_digest(recovered_journal, run, 1);
    assert_eq!(journal_digest(writer_journal, run, 3), writer_sha256);
    let blobs: BTreeMap<String, Blob> = serde_json::from_slice(&fs::read(state).unwrap()).unwrap();
    assert_eq!(
        blobs[&root].body,
        b"4:attempt-1,attempt-2,attempt-3,attempt-4"
    );
    println!("FAKE-CRASH-PROOF publisher={exit} recovery=0 visible=3 progressed=4 retained=4");
}
