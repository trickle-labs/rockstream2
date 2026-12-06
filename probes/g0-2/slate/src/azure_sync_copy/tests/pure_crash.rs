//! Real worker processes share a persisted test-only Blob service.
use super::{http_date, Backend, Blob, Connector, Fixture};
use crate::{
    abort_on_sync_copy_fault,
    azure_metadata_worker::{CrashCase, HybridPoint, Worker, Workload},
    http_metrics::{self, HttpMetrics},
    run_azure_cold, run_azure_layout, run_crash_worker, run_synthetic_worker,
    store_from_env_with_journal,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use slatedb::{
    object_store::{memory::InMemory, path::Path as ObjectPath, ObjectStoreExt},
    Db,
};
use std::{
    collections::{BTreeMap, BTreeSet},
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
const MAX_STDOUT: u64 = 32768;
const READY: &[u8] = b"READY\n";
const SNAPSHOT_END: &[u8] = b"CRASH-PUBLISH-SNAPSHOT-END\n";
const PURE_ROOT: &str = "pure-w1g-post-crash/pure-history/root";
const HYBRID_ROOT: &str = "hybrid-w1g-crash/root";
const PURE_RECOVERED: &[u8] = b"PURE-W1G-RECOVERED visible=3 progressed=4 retained=4\n";
const HYBRID_RECOVERED: &[u8] = b"HYBRID-W1G-RECOVERED visible=3 progressed=4 retained=4\n";
const CRASH_COUNTERS: [&str; 17] = [
    "attempts",
    "request_body_declared_bytes",
    "status_2xx",
    "status_4xx",
    "status_5xx",
    "status_other",
    "transport_errors",
    "response_content_length_advertised_bytes",
    "response_body_consumed_bytes",
    "response_body_errors",
    "response_body_incomplete",
    "response_length_unknown",
    "blob_batch_requests",
    "blob_batch_delete_parts",
    "blob_batch_response_parts_validated",
    "blob_batch_response_2xx_parts_validated",
    "blob_batch_response_validation_errors",
];

fn point_name(point: HybridPoint) -> &'static str {
    match point {
        HybridPoint::AfterCas => "after-cas",
        HybridPoint::MidApply => "mid-apply",
    }
}

#[test]
fn fake_crash_worker_child() {
    let Ok(role) = std::env::var(PHASE) else {
        return;
    };
    let phase = match role.as_str() {
        "publish" => Workload::CrashPublish,
        "recover" => Workload::CrashRecover,
        "synthetic-write" => Workload::SyntheticWrite,
        "synthetic-delta" => Workload::SyntheticDelta,
        "synthetic-history" => Workload::SyntheticHistory,
        "cold-prepare" => Workload::ColdPrepare,
        "cold-pure" => Workload::ColdPure,
        "cold-hybrid" => Workload::ColdHybrid,
        _ => panic!("unknown test worker phase"),
    };
    let worker = Worker::consume(io::stdin().lock(), time::OffsetDateTime::now_utc, phase).unwrap();
    let case = worker.crash_case;
    let run_prefix = format!("rockstream-g02-{}", worker.run_id);
    let namespace = case.map(|case| match case {
        CrashCase::Pure => "pure-w1g-post-crash",
        CrashCase::Hybrid(_) => "hybrid-w1g-crash",
        CrashCase::SyntheticReplay => "synthetic-replay-crash",
    });
    let state = std::path::PathBuf::from(std::env::var_os(STATE).unwrap());
    let blobs = if matches!(
        phase,
        Workload::CrashRecover
            | Workload::SyntheticDelta
            | Workload::SyntheticHistory
            | Workload::ColdPure
            | Workload::ColdHybrid
    ) {
        serde_json::from_slice(&fs::read(&state).unwrap()).unwrap()
    } else {
        assert!(!state.exists());
        BTreeMap::new()
    };
    let provider = Arc::new(Mutex::new(Backend {
        blobs,
        ..Backend::default()
    }));
    let fake = Connector {
        provider: provider.clone(),
        account: worker.account.clone(),
        container: worker.container.clone(),
        run_prefix: run_prefix.clone(),
        last_modified: http_date(),
        crash_state: Some(state),
        crash_namespace: namespace,
        synthetic_layout: match phase {
            Workload::SyntheticWrite => Some("write"),
            Workload::SyntheticDelta => Some("delta"),
            Workload::SyntheticHistory => Some("history"),
            _ => None,
        },
        cold_layout: match phase {
            Workload::ColdPure => Some("pure"),
            Workload::ColdHybrid => Some("hybrid"),
            _ => None,
        },
    };
    let deadline = worker.deadline;
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let fatal = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(if phase == Workload::ColdPrepare {
            HttpMetrics::for_azure_layout(worker.container.clone(), run_prefix.clone())
        } else {
            HttpMetrics::default()
        });
        let (store, journal) = store_from_env_with_journal(
            metrics.clone(),
            fatal.clone(),
            None,
            Some(worker),
            Some(Arc::new(fake)),
        )
        .unwrap();
        tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), async {
            let report = match phase {
                Workload::CrashPublish | Workload::CrashRecover => {
                    return run_crash_worker(
                        store,
                        phase,
                        case.unwrap(),
                        fatal,
                        &metrics,
                        journal.as_deref().unwrap(),
                    )
                    .await;
                }
                Workload::ColdPrepare => {
                    abort_on_sync_copy_fault(run_azure_layout(store, &metrics), fatal, true).await?
                }
                Workload::ColdPure | Workload::ColdHybrid => {
                    let hybrid = phase == Workload::ColdHybrid;
                    let kind = if hybrid { "hybrid" } else { "pure" };
                    abort_on_sync_copy_fault(run_azure_cold(store, kind, &metrics), fatal, hybrid)
                        .await?
                }
                _ => return run_synthetic_worker(store, phase, &metrics, None, "").await,
            };
            io::stdout().lock().write_all(report.as_bytes())?;
            Ok(())
        })
        .await
        .expect("test crash worker deadline elapsed")
        .unwrap();
        if matches!(case, Some(CrashCase::Hybrid(_))) {
            let classes = metrics.class_snapshot();
            assert!(classes[0].attempts > 0 && classes[3].attempts > 0);
            // The cut-2 All checkpoint for this fixture has no WAL blobs to copy.
            assert!(provider.lock().unwrap().copies.is_empty());
            assert_eq!(classes[5].attempts, 0);
            assert_eq!(metrics.copied_logical_bytes(), 0);
        }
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

fn kill_at_ready(
    mut child: Child,
    ready_timeout: Duration,
    context: &str,
    max_batch_delete_parts: u64,
) -> i32 {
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
    let deadline = Instant::now() + ready_timeout;
    let mut snapshot = Vec::new();
    let ready = loop {
        match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) if line == READY => break Ok(()),
            Ok(line) if line == b"\n" || line == b"running 1 test\n" => continue,
            Ok(line)
                if line.starts_with(b"CRASH-PUBLISH-SNAPSHOT")
                    || line.starts_with(b"HTTP_CLASS ") =>
            {
                snapshot.push(line);
            }
            Ok(line) => {
                break Err(format!(
                    "unexpected stdout {:?}",
                    String::from_utf8_lossy(&line)
                ))
            }
            Err(error) => break Err(format!("stdout receive: {error}")),
        }
    };
    let status_before_kill = child.try_wait().unwrap();
    let kill = child.kill();
    let exited = child.wait().unwrap();
    reader.join().unwrap().unwrap();
    assert!(
        ready.is_ok() && status_before_kill.is_none() && kill.is_ok(),
        "publisher {context}: readiness={ready:?}, snapshot={snapshot:?}, status_before_kill={status_before_kill:?}, kill={kill:?}, final_status={exited:?}, deadline={ready_timeout:?}"
    );
    assert_crash_publish_snapshot(&snapshot, context, max_batch_delete_parts);
    assert!(
        rx.try_recv().is_err(),
        "publisher emitted output after READY"
    );
    let signal = exited.signal().unwrap();
    assert_eq!(signal, 9, "publisher must be reaped after SIGKILL");
    -signal
}

fn assert_crash_publish_snapshot(lines: &[Vec<u8>], context: &str, max_batch_delete_parts: u64) {
    assert_eq!(
        lines.len(),
        http_metrics::CLASS_NAMES.len() + 2,
        "publisher {context}: incomplete connector snapshot: {:?}",
        lines
    );
    let header = std::str::from_utf8(&lines[0]).expect("snapshot header must be UTF-8");
    let fields = header.split_ascii_whitespace().collect::<Vec<_>>();
    assert_eq!(fields.len(), 7, "publisher {context}: {header:?}");
    assert_eq!(fields[0], "CRASH-PUBLISH-SNAPSHOT", "publisher {context}");
    assert_eq!(fields[1], "outcome=complete", "publisher {context}");
    assert_eq!(fields[2], "scope=connector_dispatch", "publisher {context}");
    assert_eq!(fields[3], "sealed=true", "publisher {context}");
    assert_eq!(fields[4], "in_flight=0", "publisher {context}");
    assert_eq!(fields[5], "quiescence=pass", "publisher {context}");
    assert_eq!(fields[6], "classes=9", "publisher {context}");
    assert_eq!(lines[lines.len() - 1], SNAPSHOT_END, "publisher {context}");

    let mut totals = BTreeMap::<String, u64>::new();
    for (line, expected_class) in lines[1..lines.len() - 1]
        .iter()
        .zip(http_metrics::CLASS_NAMES)
    {
        let line = std::str::from_utf8(line).expect("snapshot line must be UTF-8");
        let mut words = line.split_ascii_whitespace();
        assert_eq!(words.next(), Some("HTTP_CLASS"), "publisher {context}");
        assert_eq!(
            words.next(),
            Some(format!("class={expected_class}").as_str()),
            "publisher {context}"
        );
        let mut fields = BTreeMap::new();
        for word in words {
            let (name, value) = word
                .split_once('=')
                .unwrap_or_else(|| panic!("publisher {context}: malformed counter {word:?}"));
            let value = value
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("publisher {context}: nonnumeric counter {word:?}"));
            assert!(fields.insert(name.to_owned(), value).is_none());
        }
        assert_eq!(fields.len(), CRASH_COUNTERS.len(), "publisher {context}");
        for counter in CRASH_COUNTERS {
            assert!(
                fields.contains_key(counter),
                "publisher {context}: {counter}"
            );
            let total = totals.entry(counter.to_owned()).or_default();
            *total = total
                .checked_add(fields[counter])
                .expect("counter sum overflow");
        }
        let requests = fields["blob_batch_requests"];
        let parts = fields["blob_batch_delete_parts"];
        let validated = fields["blob_batch_response_parts_validated"];
        let successful = fields["blob_batch_response_2xx_parts_validated"];
        assert!(
            requests <= fields["attempts"],
            "publisher {context}: Blob Batch requests exceed class attempts"
        );
        assert!(
            parts <= requests.checked_mul(256).expect("part limit overflow"),
            "publisher {context}: Blob Batch exceeds the service's 256-part limit"
        );
        assert!(
            successful <= validated && validated <= parts,
            "publisher {context}: Blob Batch response counters are inconsistent"
        );
        assert_eq!(
            fields["blob_batch_response_validation_errors"], 0,
            "publisher {context}: Blob Batch response validation failed"
        );
        if expected_class != "other" {
            assert!(
                CRASH_COUNTERS[12..]
                    .iter()
                    .all(|counter| fields[*counter] == 0),
                "publisher {context}: Blob Batch counters reported outside class=other"
            );
        }
    }
    assert!(totals["attempts"] > 0, "publisher {context}: no attempts");
    assert!(
        totals["blob_batch_requests"] <= totals["attempts"],
        "publisher {context}: Blob Batch requests exceed HTTP attempts"
    );
    assert!(
        totals["blob_batch_delete_parts"] <= totals["blob_batch_requests"] * 256,
        "publisher {context}: Blob Batch exceeds the service's 256-part limit"
    );
    assert!(
        totals["blob_batch_delete_parts"] <= max_batch_delete_parts,
        "publisher {context}: Blob Batch part allotment exceeded"
    );
    assert!(
        totals["status_2xx"] > 0,
        "publisher {context}: no HTTP status"
    );
    assert!(
        totals["request_body_declared_bytes"] > 0,
        "publisher {context}: no request body bytes"
    );
    assert!(
        totals["response_body_consumed_bytes"] > 0,
        "publisher {context}: no consumed response bytes"
    );
    assert_eq!(
        totals["response_body_errors"], 0,
        "publisher {context}: response body did not settle"
    );
    assert_eq!(
        totals["response_body_incomplete"], 0,
        "publisher {context}: response body was dropped early"
    );
    assert!(
        totals["attempts"] <= 512,
        "publisher {context}: attempt cap"
    );
    assert!(
        totals["request_body_declared_bytes"] <= 512 * 1024,
        "publisher {context}: request body cap"
    );
    assert!(
        totals["response_body_consumed_bytes"] <= 512 * 64 * 1024,
        "publisher {context}: response body cap"
    );
}

#[test]
fn crash_snapshot_requires_coherent_blob_batch_response_counters() {
    fn fixture() -> Vec<Vec<u8>> {
        let mut lines = vec![b"CRASH-PUBLISH-SNAPSHOT outcome=complete scope=connector_dispatch sealed=true in_flight=0 quiescence=pass classes=9\n".to_vec()];
        for class in http_metrics::CLASS_NAMES {
            let mut fields = CRASH_COUNTERS
                .iter()
                .map(|counter| ((*counter).to_owned(), 0))
                .collect::<BTreeMap<_, _>>();
            if class == "other" {
                fields.insert("attempts".to_owned(), 1);
                fields.insert("request_body_declared_bytes".to_owned(), 2);
                fields.insert("status_2xx".to_owned(), 1);
                fields.insert("response_body_consumed_bytes".to_owned(), 2);
                fields.insert("blob_batch_requests".to_owned(), 1);
                fields.insert("blob_batch_delete_parts".to_owned(), 2);
                fields.insert("blob_batch_response_parts_validated".to_owned(), 2);
                fields.insert("blob_batch_response_2xx_parts_validated".to_owned(), 2);
            }
            let counters = CRASH_COUNTERS
                .iter()
                .map(|counter| format!("{counter}={}", fields[*counter]))
                .collect::<Vec<_>>()
                .join(" ");
            lines.push(format!("HTTP_CLASS class={class} {counters}\n").into_bytes());
        }
        lines.push(SNAPSHOT_END.to_vec());
        lines
    }

    let valid = fixture();
    assert_crash_publish_snapshot(&valid, "valid batch fixture", 512);
    for (field, value) in [
        (
            "blob_batch_response_2xx_parts_validated=2",
            "blob_batch_response_2xx_parts_validated=3",
        ),
        (
            "blob_batch_response_parts_validated=2",
            "blob_batch_response_parts_validated=3",
        ),
        (
            "blob_batch_response_validation_errors=0",
            "blob_batch_response_validation_errors=1",
        ),
        ("blob_batch_requests=1", "blob_batch_requests=2"),
        ("blob_batch_delete_parts=2", "blob_batch_delete_parts=257"),
    ] {
        let mut invalid = valid.clone();
        invalid[9] = String::from_utf8(invalid[9].clone())
            .unwrap()
            .replace(field, value)
            .into_bytes();
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert_crash_publish_snapshot(&invalid, "invalid batch fixture", 512)
        }))
        .is_err());
    }

    let mut misattributed = valid;
    let mut put = String::from_utf8(misattributed[4].clone()).unwrap();
    put = put.replace("attempts=0", "attempts=1");
    put = put.replace(
        "request_body_declared_bytes=0",
        "request_body_declared_bytes=1",
    );
    put = put.replace("status_2xx=0", "status_2xx=1");
    put = put.replace(
        "response_body_consumed_bytes=0",
        "response_body_consumed_bytes=1",
    );
    put = put.replace("blob_batch_requests=0", "blob_batch_requests=1");
    put = put.replace("blob_batch_delete_parts=0", "blob_batch_delete_parts=1");
    put = put.replace(
        "blob_batch_response_parts_validated=0",
        "blob_batch_response_parts_validated=1",
    );
    put = put.replace(
        "blob_batch_response_2xx_parts_validated=0",
        "blob_batch_response_2xx_parts_validated=1",
    );
    misattributed[4] = put.into_bytes();
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        assert_crash_publish_snapshot(&misattributed, "misattributed batch fixture", 512)
    }))
    .is_err());
}

#[test]
fn readiness_failure_reports_unexpected_child_output() {
    let child = Command::new("sh")
        .args(["-c", "printf 'UNEXPECTED\\n'"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let panic =
        std::panic::catch_unwind(|| kill_at_ready(child, Duration::from_secs(2), "test", 1_024))
            .expect_err("unexpected output must fail readiness");
    let message = panic
        .downcast_ref::<String>()
        .expect("readiness diagnostic");
    assert!(
        message.contains("publisher test")
            && message.contains("unexpected stdout")
            && message.contains("UNEXPECTED"),
        "{message}"
    );
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn journal_digest(
    directory: &Path,
    run: &str,
    root: &str,
    expected_publications: usize,
    publisher_snapshot: bool,
) -> String {
    verified_journal(
        directory,
        run,
        root,
        expected_publications,
        publisher_snapshot,
    )
    .0
}

fn verified_journal(
    directory: &Path,
    run: &str,
    root: &str,
    expected_publications: usize,
    publisher_snapshot: bool,
) -> (String, usize) {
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
    assert_eq!(records[0]["version"], 1);
    assert_eq!(records[0]["event"], "run");
    assert_eq!(records[0]["run_id"], run);
    assert!(records[0]["started_unix_ms"].as_u64().is_some());
    let root_hash = digest(
        format!(
            "/{}/rockstream-g02-{run}/{root}",
            crate::azure_target::CONTAINER
        )
        .as_bytes(),
    );
    assert_eq!(
        records
            .iter()
            .filter(|row| row["event"] == "outcome" && row["status"] == 202)
            .count(),
        0,
    );
    let mut confirmed = 0;
    for attempt in records
        .iter()
        .filter(|row| row["event"] == "dispatch" && row["path_sha256"] == root_hash)
    {
        assert_eq!(attempt["method"], "PUT");
        let count = records
            .iter()
            .filter(|row| {
                row["event"] == "outcome"
                    && row["id"] == attempt["id"]
                    && row["state"] == "terminal"
                    && row["status"] == 201
            })
            .count();
        assert_eq!(count, 1);
        confirmed += 1;
    }
    assert_eq!(confirmed, expected_publications);
    let mut dispatches = BTreeSet::new();
    let mut outcomes = BTreeSet::new();
    let mut publisher_snapshots = 0;
    for record in &records[1..] {
        match record["event"].as_str().unwrap() {
            "dispatch" => assert!(dispatches.insert(record["id"].as_str().unwrap())),
            "outcome" => {
                assert!(matches!(
                    record["state"].as_str(),
                    Some("terminal" | "ambiguous")
                ));
                assert!(outcomes.insert(record["id"].as_str().unwrap()));
            }
            "publisher_http_snapshot" => {
                let report = record["report"].as_str().unwrap();
                assert!(report.starts_with("CRASH-PUBLISH-SNAPSHOT outcome=complete "));
                assert!(report.ends_with("CRASH-PUBLISH-SNAPSHOT-END\n"));
                assert!(!report.contains("sig="));
                publisher_snapshots += 1;
            }
            event => panic!("unexpected journal event {event}"),
        }
    }
    assert_eq!(dispatches, outcomes);
    assert_eq!(publisher_snapshots, usize::from(publisher_snapshot));
    if expected_publications == 1 {
        println!("FAKE-RECOVERY-JOURNAL attempts={}", dispatches.len());
    }
    (digest(&bytes), dispatches.len())
}

fn assert_recovery_records(output: &[u8], expected: &[u8]) {
    let records = recovery_records(output);
    let width = 1 + crate::http_metrics::CLASS_NAMES.len();
    assert_eq!(records.len(), 2 + 3 * width);
    assert_eq!(records[0], expected);
    let summary = std::str::from_utf8(records[1]).unwrap();
    let elapsed_us = summary
        .strip_prefix("W1G-RECOVERY-MEASUREMENT elapsed_us=")
        .and_then(|row| row.strip_suffix(" copied_logical_bytes=0\n"))
        .unwrap()
        .parse::<u128>()
        .unwrap();
    assert!(elapsed_us > 0);
    let mut total = 0;
    for (phase, rows) in ["restore", "advance", "verify"]
        .into_iter()
        .zip(records[2..].chunks_exact(width))
    {
        let phase_elapsed = std::str::from_utf8(rows[0])
            .unwrap()
            .strip_prefix(&format!("RECOVERY-PHASE phase={phase} elapsed_us="))
            .unwrap()
            .trim_end()
            .parse::<u128>()
            .unwrap();
        assert!(phase_elapsed > 0);
        total += phase_elapsed;
        for (row, class) in rows[1..].iter().zip(crate::http_metrics::CLASS_NAMES) {
            assert!(
                row.starts_with(format!("RECOVERY {phase} HTTP_CLASS class={class} ").as_bytes())
            );
        }
    }
    assert_eq!(total, elapsed_us);
    for row in records {
        print!("{}", std::str::from_utf8(row).unwrap());
    }
}

fn recovery_records(output: &[u8]) -> Vec<&[u8]> {
    assert!(output.len() as u64 <= MAX_STDOUT);
    let test_success = format!("test {CHILD} ... ok\n");
    output
        .split_inclusive(|byte| *byte == b'\n')
        .filter(|line| {
            !matches!(*line, b"\n" | b"running 1 test\n")
                && *line != test_success.as_bytes()
                && !line.starts_with(b"test result: ok. 1 passed;")
        })
        .collect()
}

#[test]
fn admitted_pure_w1g_crash_reopens_after_real_sigkill() {
    let fixture = Fixture::new();
    let grant = fixture.install_crash_workload();
    let run = grant["run_id"].as_str().unwrap();
    let state = fixture.directory().join("fake-blobs.json");
    let original = fixture.place_crash(&grant, Workload::CrashPublish);
    let exit = kill_at_ready(
        spawn("publish", &original, &state),
        Duration::from_secs(15),
        "pure",
        grant["crash"]["publish"]["attempts"].as_u64().unwrap(),
    );
    let writer_journal = Path::new(grant["journal_directory"].as_str().unwrap());
    let writer_sha256 = journal_digest(writer_journal, run, PURE_ROOT, 3, true);
    let root = format!("rockstream-g02-{run}/{PURE_ROOT}");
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
    assert_recovery_records(&output.stdout, PURE_RECOVERED);
    let recovered_journal = Path::new(journal["directory"].as_str().unwrap());
    journal_digest(recovered_journal, run, PURE_ROOT, 1, false);
    assert_eq!(
        journal_digest(writer_journal, run, PURE_ROOT, 3, true),
        writer_sha256
    );
    let blobs: BTreeMap<String, Blob> = serde_json::from_slice(&fs::read(state).unwrap()).unwrap();
    assert_eq!(
        blobs[&root].body,
        b"4:attempt-1,attempt-2,attempt-3,attempt-4"
    );
    println!("FAKE-CRASH-PROOF publisher={exit} recovery=0 visible=3 progressed=4 retained=4");
}

fn hybrid_root(state: &Path, run: &str, cut: usize) -> String {
    let expected_deltas: [&[u8]; 4] = [
        b"North=2,3000\nSouth=1,700\n",
        b"North=-\nSouth=3,3900\n",
        b"North=1,600\nSouth=1,2500\n",
        b"North=-\nSouth=-\n",
    ];
    let blobs: BTreeMap<String, Blob> = serde_json::from_slice(&fs::read(state).unwrap()).unwrap();
    let namespace = format!("rockstream-g02-{run}/hybrid-w1g-crash");
    let blob = &blobs[&format!("rockstream-g02-{run}/{HYBRID_ROOT}")];
    assert_eq!(blob.version, cut + 1);
    let root = std::str::from_utf8(&blob.body).unwrap();
    let checkpoint = root.split(':').nth(1).unwrap();
    assert_eq!(
        uuid::Uuid::parse_str(checkpoint).unwrap().to_string(),
        checkpoint
    );
    let mut digests = Vec::new();
    for (position, expected) in expected_deltas[..cut].iter().enumerate() {
        let delta = &blobs[&format!("{namespace}/deltas/{}", position + 1)];
        assert_eq!(delta.version, 1);
        assert_eq!(delta.body, *expected);
        digests.push(digest(expected));
    }
    assert_eq!(root, format!("{cut}:{checkpoint}:{}", digests.join(",")));
    assert_eq!(
        blobs
            .keys()
            .any(|key| key.starts_with(&format!("{namespace}/takeover-index/"))),
        cut == 4,
    );
    if cut == 3 {
        assert!(!blobs.contains_key(&format!("{namespace}/deltas/4")));
    }
    checkpoint.to_owned()
}

fn exercise_hybrid(point: HybridPoint) {
    let fixture = Fixture::new();
    let grant = fixture.install_hybrid_crash_workload(point_name(point));
    let run = grant["run_id"].as_str().unwrap();
    let state = fixture.directory().join("hybrid-fake-blobs.json");
    let publish = fixture.place_crash(&grant, Workload::CrashPublish);
    let exit = kill_at_ready(
        spawn("publish", &publish, &state),
        Duration::from_secs(15),
        point_name(point),
        grant["crash"]["publish"]["attempts"].as_u64().unwrap(),
    );
    let writer_journal = Path::new(grant["journal_directory"].as_str().unwrap());
    let writer_sha256 = journal_digest(writer_journal, run, HYBRID_ROOT, 4, true);
    let checkpoint = hybrid_root(&state, run, 3);

    let recovery = fixture.seal_observed_crash(&grant, exit, &writer_sha256);
    let packet = fixture.place_crash(&recovery, Workload::CrashRecover);
    let output = spawn("recover", &packet, &state)
        .wait_with_output()
        .unwrap();
    assert!(
        output.status.success(),
        "hybrid {} recovery failed: {}",
        point_name(point),
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(
        journal_digest(writer_journal, run, HYBRID_ROOT, 4, true),
        writer_sha256
    );
    let recovery_journal = Path::new(recovery["journal_directory"].as_str().unwrap());
    assert_ne!(writer_journal, recovery_journal);
    assert_recovery_records(&output.stdout, HYBRID_RECOVERED);
    journal_digest(recovery_journal, run, HYBRID_ROOT, 1, false);
    assert_eq!(hybrid_root(&state, run, 4), checkpoint);
}

#[test]
fn admitted_hybrid_w1g_crashes_reopen_after_real_sigkill() {
    for point in [HybridPoint::AfterCas, HybridPoint::MidApply] {
        exercise_hybrid(point);
    }
}

#[test]
fn admitted_synthetic_replay_resumes_after_real_sigkill() {
    const NAMESPACE: &str = "synthetic-replay-crash/synthetic-delta";
    const ROOT: &str = "synthetic-replay-crash/synthetic-delta/root";
    const RECOVERED: &[u8] = b"SYNTHETIC-REPLAY-RECOVERED resumed=27 completed=32 writable=37\n";

    let fixture = Fixture::new();
    let grant = fixture.install_synthetic_crash_workload();
    let run = grant["run_id"].as_str().unwrap();
    let state = fixture.directory().join("synthetic-replay-fake-blobs.json");
    let original = fixture.place_crash(&grant, Workload::CrashPublish);
    // This publisher builds all 32 increments and fsyncs each fake
    // mutation. Allow for parallel disk contention within the 60-second grant.
    let exit = kill_at_ready(
        spawn("publish", &original, &state),
        Duration::from_secs(40),
        "synthetic",
        grant["crash"]["publish"]["attempts"].as_u64().unwrap(),
    );
    let writer_journal = Path::new(grant["journal_directory"].as_str().unwrap());
    let (writer_sha256, writer_attempts) = verified_journal(writer_journal, run, ROOT, 35, true);
    assert!(writer_attempts >= 67);

    let before: BTreeMap<String, Blob> =
        serde_json::from_slice(&fs::read(&state).unwrap()).unwrap();
    let namespace = format!("rockstream-g02-{run}/{NAMESPACE}");
    let root_key = format!("rockstream-g02-{run}/{ROOT}");
    let root = &before[&root_key];
    assert_eq!(root.version, 35);
    let checkpoint = std::str::from_utf8(&root.body)
        .unwrap()
        .strip_prefix("32:")
        .unwrap();
    assert_eq!(
        uuid::Uuid::parse_str(checkpoint).unwrap().to_string(),
        checkpoint
    );
    assert_synthetic_snapshot(&before, &namespace, b"27", b"27");

    let recovery = fixture.seal_observed_crash(&grant, exit, &writer_sha256);
    let packet = fixture.place_crash(&recovery, Workload::CrashRecover);
    let output = spawn("recover", &packet, &state)
        .wait_with_output()
        .unwrap();
    assert!(
        output.status.success(),
        "synthetic recovery failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_recovery_records(&output.stdout, RECOVERED);
    let recovery_journal = Path::new(recovery["journal_directory"].as_str().unwrap());
    assert_ne!(writer_journal, recovery_journal);
    assert_eq!(
        verified_journal(writer_journal, run, ROOT, 35, true),
        (writer_sha256, writer_attempts)
    );
    let (_, recovery_attempts) = verified_journal(recovery_journal, run, ROOT, 0, false);
    let records = recovery_records(&output.stdout);
    let mut reported_mutations = 0;
    let mut successful_gets = 0;
    for line in records[2..]
        .iter()
        .map(|line| std::str::from_utf8(line).unwrap())
    {
        let mut fields = line.split_ascii_whitespace().skip(3);
        let Some(class) = fields.next().and_then(|field| field.strip_prefix("class=")) else {
            continue;
        };
        let attempts = fields
            .next()
            .unwrap()
            .strip_prefix("attempts=")
            .unwrap()
            .parse::<usize>()
            .unwrap();
        match class {
            "put" | "delete" | "block" | "blocklist" => reported_mutations += attempts,
            "copy" => assert_eq!(attempts, 0),
            "get" => {
                successful_gets += fields
                    .nth(1)
                    .unwrap()
                    .strip_prefix("status_2xx=")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
            }
            _ => {}
        }
    }
    assert!(successful_gets >= 5);
    assert_eq!(recovery_attempts, reported_mutations);
    assert!(recovery_attempts >= 6);

    let after: BTreeMap<String, Blob> = serde_json::from_slice(&fs::read(state).unwrap()).unwrap();
    assert_eq!(after[&root_key].version, root.version);
    assert_eq!(after[&root_key].body, root.body);
    for cut in 1..=32 {
        let key = format!("{namespace}/delta/{cut}");
        assert_eq!(before[&key].body, b"1");
        assert_eq!(before[&key].version, 1);
        assert_eq!(after[&key].body, b"1");
        assert_eq!(after[&key].version, 1);
    }
    assert_synthetic_snapshot(&after, &namespace, b"32", b"37");
    println!("FAKE-SYNTHETIC-CRASH publisher={exit} recovery=0 writer_dispatches={writer_attempts} recovery_dispatches={recovery_attempts}");
}

fn assert_synthetic_snapshot(
    blobs: &BTreeMap<String, Blob>,
    namespace: &str,
    applied_cut: &[u8],
    value: &[u8],
) {
    // Load the persisted fake provider snapshot into a separate store. Opening the
    // clone to inspect its WAL cannot change the evidence handed to recovery.
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let store = Arc::new(InMemory::new());
        for (key, blob) in blobs {
            store
                .put(&ObjectPath::from(key.as_str()), blob.body.clone().into())
                .await
                .unwrap();
        }
        for (directory, expected_cut, expected_value) in [
            ("index", b"24".as_slice(), b"24".as_slice()),
            ("replay-interrupted", applied_cut, value),
        ] {
            let db = Db::open(format!("{namespace}/{directory}"), store.clone())
                .await
                .unwrap();
            assert_eq!(
                db.get("_meta/applied_cut").await.unwrap().as_deref(),
                Some(expected_cut)
            );
            assert_eq!(
                db.get("value").await.unwrap().as_deref(),
                Some(expected_value)
            );
            db.close().await.unwrap();
        }
    });
}

fn run_staged_child(
    fixture: &Fixture,
    state: &Path,
    role: &str,
    grant: &Value,
    workload: Workload,
    marker: &str,
) -> (Vec<u8>, String) {
    let packet = fixture.place_synthetic_pair(grant, workload);
    let output = spawn(role, &packet, state).wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{role} failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stdout = recovery_records(&output.stdout).concat();
    let path = Path::new(grant["journal_directory"].as_str().unwrap());
    let journals = fs::read_dir(path)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(journals.len(), 1);
    let journal = fs::read(journals[0].path()).unwrap();
    let attempts = journal
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice::<Value>(line).unwrap())
        .filter(|row| row["event"] == "dispatch")
        .count();
    print!("{}", std::str::from_utf8(&stdout).unwrap());
    println!("{marker} role={role} journal_attempts={attempts}");
    (stdout, digest(&journal))
}

#[test]
fn admitted_synthetic_pair_uses_two_fresh_reader_processes() {
    let fixture = Fixture::new();
    let grant = fixture.install_synthetic_pair();
    let state = fixture.directory().join("synthetic-fake-blobs.json");
    let run_phase = |role: &str, grant: &Value, workload| {
        run_staged_child(
            &fixture,
            &state,
            role,
            grant,
            workload,
            "FAKE-SYNTHETIC-PAIR",
        )
    };

    let (stdout, writer_journal) = run_phase("synthetic-write", &grant, Workload::SyntheticWrite);
    assert_eq!(stdout.split(|byte| *byte == b'\n').count(), 39);
    let [delta, history] = fixture.seal_synthetic_pair(&grant, &writer_journal, &digest(&stdout));
    for (role, layout, reader, workload) in [
        ("synthetic-delta", "delta", delta, Workload::SyntheticDelta),
        (
            "synthetic-history",
            "history",
            history,
            Workload::SyntheticHistory,
        ),
    ] {
        let (stdout, _) = run_phase(role, &reader, workload);
        assert_eq!(stdout.split(|byte| *byte == b'\n').count(), 20);
        assert!(stdout.starts_with(
            format!("PAIRED-READ layout={layout} root=32 retained=32 queries=4 ").as_bytes()
        ));
    }
}

#[test]
fn admitted_cold_pair_reopens_one_prepared_cut_in_two_fresh_processes() {
    let fixture = Fixture::new();
    let grant = fixture.install_cold();
    let state = fixture.directory().join("cold-fake-blobs.json");
    let run_phase = |role: &str, grant: &Value, workload| {
        run_staged_child(&fixture, &state, role, grant, workload, "FAKE-COLD-PAIR")
    };

    let (stdout, writer_journal) = run_phase("cold-prepare", &grant, Workload::ColdPrepare);
    let last_line = |output: &[u8]| {
        std::str::from_utf8(output)
            .unwrap()
            .lines()
            .last()
            .unwrap()
            .to_owned()
    };
    assert!(last_line(&stdout).starts_with("AZURE-LAYOUT-COMPARED copies="));
    let run = grant["run_id"].as_str().unwrap();
    let namespace = format!("rockstream-g02-{run}/layout-comparison");
    let pure_root = format!("{namespace}/pure-history/root");
    let hybrid_root = format!("{namespace}/hybrid/root");
    let cold_prefix = format!("{namespace}/hybrid/cold-recovered/");
    let read_state =
        || serde_json::from_slice::<BTreeMap<String, Blob>>(&fs::read(&state).unwrap()).unwrap();
    let prepared = read_state();
    assert_eq!(
        prepared[&pure_root].body.as_slice(),
        b"4:attempt-1,attempt-2,attempt-3,attempt-4"
    );
    assert!(prepared[&hybrid_root].body.starts_with(b"4:"));
    assert!(!prepared.keys().any(|name| name.starts_with(&cold_prefix)));

    let [pure, hybrid] = fixture.seal_cold(&grant, &writer_journal, &digest(&stdout));
    for (role, layout, reader, workload) in [
        ("cold-pure", "pure", pure, Workload::ColdPure),
        ("cold-hybrid", "hybrid", hybrid, Workload::ColdHybrid),
    ] {
        let (stdout, _) = run_phase(role, &reader, workload);
        assert_eq!(stdout.split(|byte| *byte == b'\n').count(), 52);
        assert!(last_line(&stdout).starts_with(&format!(
            "AZURE-COLD-COMPARED layout={layout} published=4 recovered=3 deferred_deltas={} ",
            u8::from(layout == "hybrid"),
        )));
        let reopened = read_state();
        assert_eq!(reopened[&pure_root].body, prepared[&pure_root].body);
        assert_eq!(reopened[&hybrid_root].body, prepared[&hybrid_root].body);
        for cut in 1..=4 {
            let delta = format!("{namespace}/hybrid/delta/{cut}");
            assert_eq!(reopened[&delta].body, prepared[&delta].body);
        }
        assert_eq!(
            reopened.keys().any(|name| name.starts_with(&cold_prefix)),
            layout == "hybrid"
        );
    }
}
