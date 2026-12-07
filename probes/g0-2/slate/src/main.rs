use sha2::{Digest, Sha256};
use slatedb::config::{CheckpointOptions, CheckpointScope};
use slatedb::object_store::{
    aws::AmazonS3Builder,
    azure::MicrosoftAzureBuilder,
    client::{HttpConnector, ReqwestConnector},
    path::Path,
    prefix::PrefixStore,
    ObjectStore, ObjectStoreExt,
};
use slatedb::Db;
use slatedb::WriteBatch;
use std::{
    error::Error,
    io::{self, Write},
    sync::Arc,
};

fn cold_byte_difference(
    before: [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()],
    after: [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()],
) -> Option<(u64, u64)> {
    before.into_iter().zip(after).try_fold(
        (0u64, 0u64),
        |(requests, responses), (before, after)| {
            let delta = after.checked_difference(before)?;
            Some((
                requests.checked_add(delta.request_bytes)?,
                responses.checked_add(delta.response_consumed_bytes)?,
            ))
        },
    )
}

fn format_crash_publish_snapshot(
    complete: bool,
    quiescence_passed: bool,
    in_flight: u64,
    snapshots: [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()],
) -> String {
    use std::fmt::Write as _;
    let mut report = String::new();
    writeln!(
        report,
        "CRASH-PUBLISH-SNAPSHOT outcome={} scope=connector_dispatch sealed=true in_flight={} quiescence={} classes={}",
        if complete { "complete" } else { "incomplete" },
        in_flight,
        if quiescence_passed { "pass" } else { "fail" },
        http_metrics::CLASS_NAMES.len()
    )
    .unwrap();
    for (name, snapshot) in http_metrics::CLASS_NAMES.into_iter().zip(snapshots) {
        writeln!(report, "{}", http_metrics::format_class(name, snapshot)).unwrap();
    }
    writeln!(report, "CRASH-PUBLISH-SNAPSHOT-END").unwrap();
    report
}

fn crash_snapshot_complete(
    quiescence_passed: bool,
    in_flight: u64,
    snapshots: &[http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()],
) -> bool {
    quiescence_passed
        && in_flight == 0
        && snapshots.iter().all(|row| {
            let classified_attempts = row
                .responses_2xx
                .checked_add(row.responses_4xx)
                .and_then(|count| count.checked_add(row.responses_5xx))
                .and_then(|count| count.checked_add(row.responses_other))
                .and_then(|count| count.checked_add(row.transport_errors));
            classified_attempts == Some(row.attempts)
                && row.response_body_errors == 0
                && row.response_body_incomplete == 0
                && row.blob_batch_response_validation_errors == 0
        })
}

async fn write_crash_publish_snapshot(
    metrics: &http_metrics::HttpMetrics,
    journal: &mutation_journal::MutationJournal,
) -> io::Result<()> {
    let quiescence = metrics
        .seal_and_wait_for_quiescence(std::time::Duration::from_secs(3))
        .await;
    let snapshots = metrics.class_snapshot();
    let in_flight = metrics.in_flight();
    let complete = crash_snapshot_complete(quiescence.is_ok(), in_flight, &snapshots);
    let report = format_crash_publish_snapshot(complete, quiescence.is_ok(), in_flight, snapshots);
    journal.record_publisher_http_snapshot(&report)?;
    let mut output = io::stdout().lock();
    output.write_all(report.as_bytes())?;
    output.flush()?;
    if !complete {
        return Err(io::Error::other("publisher HTTP snapshot is incomplete"));
    }
    output.flush()
}

struct Overlay {
    deltas: Vec<Vec<u8>>,
    byte_cap: usize,
    count_cap: usize,
}

fn azure_run_prefix(run_id: &str) -> Result<Path, Box<dyn Error>> {
    let id = uuid::Uuid::parse_str(run_id)?;
    if id.get_version_num() != 4 {
        return Err("Azure run ID must be a version 4 UUID".into());
    }
    Ok(Path::from(format!("rockstream-g02-{id}")))
}

fn valid_sas_target(run_id: &str, account: &str, container: &str) -> bool {
    let Ok(id) = uuid::Uuid::parse_str(run_id) else {
        return false;
    };
    id.get_version_num() == 4
        && run_id == id.to_string()
        && azure_target::is_authorized(account, container)
}

fn isolate_store(store: Arc<dyn ObjectStore>, prefix: Path) -> Arc<dyn ObjectStore> {
    Arc::new(PrefixStore::new(store, prefix))
}

fn store_from_env(
    metrics: Arc<http_metrics::HttpMetrics>,
    copy_fatal: Arc<std::sync::atomic::AtomicBool>,
    metadata_fault: Option<Arc<metadata_response_loss::MetadataFault>>,
    worker: Option<azure_metadata_worker::Worker>,
    #[cfg(test)] azure_transport: Option<Arc<dyn HttpConnector>>,
) -> Result<Arc<dyn ObjectStore>, Box<dyn Error>> {
    Ok(store_from_env_with_journal(
        metrics,
        copy_fatal,
        metadata_fault,
        worker,
        #[cfg(test)]
        azure_transport,
    )?
    .0)
}

fn store_from_env_with_journal(
    metrics: Arc<http_metrics::HttpMetrics>,
    copy_fatal: Arc<std::sync::atomic::AtomicBool>,
    metadata_fault: Option<Arc<metadata_response_loss::MetadataFault>>,
    worker: Option<azure_metadata_worker::Worker>,
    #[cfg(test)] azure_transport: Option<Arc<dyn HttpConnector>>,
) -> Result<
    (
        Arc<dyn ObjectStore>,
        Option<Arc<mutation_journal::MutationJournal>>,
    ),
    Box<dyn Error>,
> {
    let mut mutation_journal = None;
    let connector = || http_metrics::CountingConnector {
        inner: Arc::new(ReqwestConnector::default()),
        metrics: metrics.clone(),
    };
    let delegated_worker = worker.is_some();
    let deadline = worker
        .as_ref()
        .map(|worker| (worker.deadline, worker.expires));
    let control_path = worker
        .as_ref()
        .and_then(|worker| worker.reserved_control_path.clone());
    let backend = if delegated_worker {
        "azure".to_owned()
    } else {
        std::env::var("ROCKSTREAM_G02_BACKEND").unwrap_or_else(|_| "silo".into())
    };
    let (store, prefix): (Arc<dyn ObjectStore>, Path) = match backend.as_str() {
        "silo" => (
            Arc::new(
                AmazonS3Builder::new()
                    .with_bucket_name("g0-probe")
                    .with_region("us-east-1")
                    .with_endpoint("http://127.0.0.1:19020")
                    .with_access_key_id("rockstream-local")
                    .with_secret_access_key("rockstream-local-test-only")
                    .with_allow_http(true)
                    .with_http_connector(connector())
                    .build()?,
            ),
            Path::from("rockstream-g02-local"),
        ),
        "azure" => {
            let auth = if delegated_worker {
                "delegation-sas".to_owned()
            } else {
                std::env::var("ROCKSTREAM_G02_AZURE_AUTH").unwrap_or_else(|_| "shared-key".into())
            };
            #[cfg(not(test))]
            if auth == "delegation-sas" && !delegated_worker {
                return Err("SAS mode is disabled until disposable preflight and independent watchdog are wired".into());
            }
            let (run_id, account, container, journal_directory, delegation, admitted_copy) =
                match worker {
                    Some(worker) => (
                        worker.run_id,
                        worker.account,
                        worker.container,
                        worker.journal_directory,
                        Some((worker.token, worker.limits)),
                        worker.copy,
                    ),
                    None => (
                        std::env::var("ROCKSTREAM_G02_RUN_ID")?,
                        std::env::var("AZURE_STORAGE_ACCOUNT")?,
                        std::env::var("AZURE_STORAGE_CONTAINER")?,
                        std::env::var("ROCKSTREAM_G02_JOURNAL_DIR")?.into(),
                        None,
                        None,
                    ),
                };
            let prefix = azure_run_prefix(&run_id)?;
            let journal = Arc::new(mutation_journal::MutationJournal::create(
                &journal_directory,
                uuid::Uuid::parse_str(&run_id)?,
            )?);
            mutation_journal = Some(journal.clone());
            let (token, limits) = delegation.unzip();
            let transport: Arc<dyn HttpConnector> =
                Arc::new(mutation_journal::OneShotConnector::new(false)?);
            #[cfg(test)]
            let transport = azure_transport.unwrap_or(transport);
            let mut sas_query_pairs = None;
            let transport: Arc<dyn HttpConnector> = match auth.as_str() {
                "shared-key" => transport,
                "delegation-sas" => {
                    if !valid_sas_target(&run_id, &account, &container) {
                        return Err("invalid SAS account, container, or run ID".into());
                    }
                    let token = match token {
                        Some(token) => token,
                        None => sas_auth::SasToken::from_file(
                            std::path::Path::new(&std::env::var("ROCKSTREAM_G02_AZURE_SAS_FILE")?),
                            time::OffsetDateTime::now_utc(),
                        )?,
                    };
                    sas_query_pairs = Some(token.query_pairs());
                    Arc::new(sas_auth::SasConnector {
                        inner: transport,
                        token: Arc::new(token),
                        account: account.clone(),
                        container: container.clone(),
                        run_prefix: format!("{prefix}"),
                    })
                }
                _ => return Err("unknown Azure authentication mode".into()),
            };
            let counted: Arc<dyn HttpConnector> = Arc::new(http_metrics::CountingConnector {
                inner: transport,
                metrics: metrics.clone(),
            });
            let counted: Arc<dyn HttpConnector> = match metadata_fault {
                Some(fault) if auth == "delegation-sas" => {
                    Arc::new(metadata_response_loss::FaultConnector {
                        inner: counted,
                        fault,
                    })
                }
                Some(_) => {
                    return Err("metadata response loss requires Azure delegation SAS".into())
                }
                None => counted,
            };
            let dispatch: Arc<dyn HttpConnector> = if auth == "delegation-sas" {
                use mutation_journal::dispatch_cap::{CappedConnector, DispatchBudget};
                let (attempts, bytes, response_per_attempt) = match limits {
                    Some(limits) => (
                        limits.attempts,
                        limits.body_bytes,
                        limits.response_bytes_per_attempt,
                    ),
                    None => (
                        std::env::var("ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS")?.parse::<u64>()?,
                        std::env::var("ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES")?.parse::<u64>()?,
                        std::env::var("ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT")?
                            .parse::<u64>()?,
                    ),
                };
                attempts
                    .checked_mul(response_per_attempt)
                    .ok_or("SAS writer response allotment overflow")?;
                if attempts == 0 {
                    return Err("SAS writer requires a positive attempt allotment".into());
                }
                let mut budget =
                    DispatchBudget::new(attempts, bytes, usize::try_from(response_per_attempt)?)
                        .with_deadline(deadline);
                if let Some(path) = control_path {
                    budget = budget.with_control_attempt_reserve(
                        path,
                        azure_metadata_worker::CAPACITY_CONTROL_ATTEMPT_RESERVE,
                    );
                }
                Arc::new(CappedConnector {
                    inner: counted,
                    budget: Arc::new(budget),
                })
            } else {
                counted
            };
            let guarded = http_metrics::BatchResponseValidationConnector {
                inner: Arc::new(mutation_journal::JournalConnector {
                    inner: dispatch,
                    journal,
                    // The journal ignores SAS authentication keys but keeps operation queries ambiguous.
                    force_ambiguous: false,
                }),
                metrics: metrics.clone(),
            };
            let copy_config = match admitted_copy {
                Some(copy) => Some((
                    copy.directory,
                    Some((copy.device, copy.inode)),
                    copy.max_bytes,
                )),
                None if !delegated_worker
                    && auth == "delegation-sas"
                    && std::env::var("ROCKSTREAM_G02_SYNC_COPY").as_deref() == Ok("1") =>
                {
                    Some((
                        std::env::var("ROCKSTREAM_G02_COPY_CLAIMS_DIR")?.into(),
                        None,
                        std::env::var("ROCKSTREAM_G02_COPY_MAX_BYTES")?.parse::<u64>()?,
                    ))
                }
                None => None,
            };
            let sync_client = copy_config
                .map(|config| {
                    guarded
                        .connect(&slatedb::object_store::client::ClientOptions::default())
                        .map(|client| (client, config))
                })
                .transpose()?;
            let builder = MicrosoftAzureBuilder::new()
                .with_account(account.clone())
                .with_container_name(container.clone())
                .with_http_connector(guarded);
            let store = match auth.as_str() {
                "shared-key" => builder
                    .with_access_key(std::env::var("AZURE_STORAGE_ACCESS_KEY")?)
                    .build()?,
                "delegation-sas" => builder
                    .with_sas_authorization(sas_query_pairs.ok_or("missing SAS query pairs")?)
                    .build()
                    .map_err(|_| "Azure SAS store construction failed")?,
                _ => unreachable!(),
            };
            let store: Arc<dyn ObjectStore> = if auth == "delegation-sas" {
                Arc::new(sas_redact::RedactedStore(Arc::new(store)))
            } else {
                Arc::new(store)
            };
            let guarded: Arc<dyn ObjectStore> =
                if let Some((client, (claims_dir, claim_binding, max_bytes))) = sync_client {
                    Arc::new(
                        azure_sync_copy::AzureSyncCopyStore::new(
                            store,
                            client,
                            azure_sync_copy::CopyConfig {
                                account,
                                container,
                                run: uuid::Uuid::parse_str(&run_id)?,
                                claims_dir,
                                claim_binding,
                                max_bytes,
                            },
                            copy_fatal.clone(),
                        )?
                        .with_metrics(metrics),
                    )
                } else {
                    Arc::new(azure_no_copy::AzureNoCopyStore::new(store))
                };
            (guarded, prefix)
        }
        _ => return Err("unknown ROCKSTREAM_G02_BACKEND".into()),
    };
    Ok((isolate_store(store, prefix), mutation_journal))
}

impl Overlay {
    fn admit(&mut self, delta: &[u8]) -> Result<(), &'static str> {
        let used = self
            .deltas
            .iter()
            .try_fold(0usize, |total, item| total.checked_add(item.len()))
            .ok_or("overlay overflow")?;
        if self.deltas.len() >= self.count_cap
            || used.checked_add(delta.len()).ok_or("overlay overflow")? > self.byte_cap
        {
            return Err("overlay cap");
        }
        self.deltas.push(delta.to_vec());
        Ok(())
    }
}

async fn abort_on_sync_copy_fault<T>(
    future: impl std::future::Future<Output = Result<T, Box<dyn Error>>>,
    fatal: Arc<std::sync::atomic::AtomicBool>,
    enabled: bool,
) -> Result<T, Box<dyn Error>> {
    if !enabled {
        return future.await;
    }
    let watch = async {
        loop {
            if fatal.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        biased;
        _ = watch => Err("synchronous copy outcome inconclusive; stopping run".into()),
        result = future => {
            if fatal.load(std::sync::atomic::Ordering::SeqCst) {
                Err("synchronous copy outcome inconclusive; stopping run".into())
            } else { result }
        },
    }
}

type ColdSnapshot = [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()];

struct ColdPhase {
    name: &'static str,
    applicable: u8,
    elapsed_us: u128,
    before: ColdSnapshot,
    after: ColdSnapshot,
}

async fn measure_cold_layout(
    store: &Arc<dyn ObjectStore>,
    kind: &str,
    metrics: &http_metrics::HttpMetrics,
    guarded: bool,
) -> Result<(Vec<ColdPhase>, u8), Box<dyn Error>> {
    if !matches!(kind, "pure" | "hybrid") {
        return Err("invalid layout".into());
    }
    let mut phases = Vec::with_capacity(if guarded { 5 } else { 4 });
    let mut previous = metrics.class_snapshot();
    let mut record = |name, applicable, elapsed_us| {
        let after = if applicable == 0 {
            previous
        } else {
            metrics.class_snapshot()
        };
        phases.push(ColdPhase {
            name,
            applicable,
            elapsed_us,
            before: previous,
            after,
        });
        previous = after;
    };

    let start = std::time::Instant::now();
    let db = layout_compare::cold_open(store, kind).await?;
    record("open", 1, start.elapsed().as_micros());
    if kind == "hybrid" {
        let start = std::time::Instant::now();
        layout_compare::cold_replay(&db, store, kind).await?;
        record("replay", 1, start.elapsed().as_micros());
    } else {
        record("replay", 0, 0);
    }
    let start = std::time::Instant::now();
    let deferred_deltas = if guarded {
        layout_compare::validate_cold_cut(&db, store, kind).await?
    } else {
        layout_compare::validate_idle_cut(&db, store, kind).await?;
        0
    };
    record("read", 1, start.elapsed().as_micros());
    if guarded {
        let start = std::time::Instant::now();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        record("idle", 1, start.elapsed().as_micros());
    }
    let start = std::time::Instant::now();
    db.close().await?;
    record("close", 1, start.elapsed().as_micros());
    Ok((phases, deferred_deltas))
}

async fn run_azure_cold(
    store: Arc<dyn ObjectStore>,
    kind: &str,
    metrics: &http_metrics::HttpMetrics,
) -> Result<String, Box<dyn Error>> {
    use std::fmt::Write;
    let store = isolate_store(store, Path::from("layout-comparison"));
    let copied_before = metrics.copied_logical_bytes();
    let (phases, deferred_deltas) = measure_cold_layout(&store, kind, metrics, true).await?;
    let copied = metrics
        .copied_logical_bytes()
        .checked_sub(copied_before)
        .ok_or("cold logical copy counter regressed")?;
    if kind == "pure" && copied != 0 {
        return Err("unexpected logical copy in pure cold reader".into());
    }
    let mut report = String::new();
    for ColdPhase {
        name,
        applicable,
        elapsed_us,
        before,
        after,
    } in phases
    {
        writeln!(
            report,
            "COLD-PHASE layout={kind} phase={name} applicable={applicable} elapsed_us={elapsed_us}"
        )?;
        for (class, (before, after)) in http_metrics::CLASS_NAMES
            .into_iter()
            .zip(before.into_iter().zip(after))
        {
            let delta = after
                .checked_difference(before)
                .ok_or("cold HTTP counter regressed")?;
            writeln!(
                report,
                "COLD {kind} {name} {}",
                http_metrics::format_class(class, delta)
            )?;
        }
    }
    writeln!(
        report,
        "AZURE-COLD-COMPARED layout={kind} published=4 recovered=3 deferred_deltas={deferred_deltas} copied_logical_bytes={copied}"
    )?;
    Ok(report)
}

async fn run_azure_layout(
    store: Arc<dyn ObjectStore>,
    metrics: &http_metrics::HttpMetrics,
) -> Result<String, Box<dyn Error>> {
    use std::fmt::Write;
    let control = isolate_store(store.clone(), Path::from("copy-control"));
    let checkpoint = azure_sync_copy::prepare_copy_control(control.clone()).await?;
    let before_copy = metrics.class_snapshot()[5].responses_2xx;
    let before_bytes = metrics.copied_logical_bytes();
    azure_sync_copy::verify_copy_control(control, checkpoint).await?;
    if metrics.class_snapshot()[5].responses_2xx <= before_copy
        || metrics.copied_logical_bytes() <= before_bytes
    {
        return Err("nonempty checkpoint copy was not observed".into());
    }

    layout_compare::prepare_idle(isolate_store(store, Path::from("layout-comparison"))).await?;
    let classes = metrics
        .layout_class_snapshot()
        .ok_or("missing Azure layout request counters")?;
    let copies = metrics.class_snapshot()[5].responses_2xx;
    let logical_bytes = metrics.copied_logical_bytes();
    let [pure, hybrid, control, unattributed] = metrics
        .layout_copy_bytes()
        .ok_or("missing Azure layout copy counters")?;
    let mut report = String::new();
    for (scope, scoped_classes) in http_metrics::LAYOUT_SCOPES.into_iter().zip(classes) {
        for (name, snapshot) in http_metrics::CLASS_NAMES.into_iter().zip(scoped_classes) {
            writeln!(
                report,
                "LAYOUT {scope} {}",
                http_metrics::format_class(name, snapshot)
            )?;
        }
    }
    writeln!(
        report,
        "AZURE-LAYOUT-COMPARED copies={copies} logical_bytes={logical_bytes} pure_history_bytes={pure} hybrid_bytes={hybrid} copy_control_bytes={control} unattributed_bytes={unattributed}"
    )?;
    Ok(report)
}

async fn run_azure_layout_with_controls(
    store: Arc<dyn ObjectStore>,
    metrics: &http_metrics::HttpMetrics,
) -> Result<String, Box<dyn Error>> {
    use std::fmt::Write;
    let mut report = run_azure_layout(store.clone(), metrics).await?;
    let before = metrics.class_snapshot();
    let copy_before = metrics.copied_logical_bytes();
    exact_parent::verify(store.clone()).await?;
    overlay_probe::verify(store).await?;
    for (class, (after, before)) in http_metrics::CLASS_NAMES
        .into_iter()
        .zip(metrics.class_snapshot().into_iter().zip(before))
    {
        let delta = after
            .checked_difference(before)
            .ok_or("layout control HTTP counter regressed")?;
        writeln!(
            report,
            "LAYOUT-CONTROL {}",
            http_metrics::format_class(class, delta)
        )?;
    }
    let copied = metrics
        .copied_logical_bytes()
        .checked_sub(copy_before)
        .ok_or("layout control logical copy counter regressed")?;
    writeln!(report, "AZURE-LAYOUT-CONTROLS exact_parent=15 orphan_parent=105 stale_delta=13 denied_count=1 denied_bytes=1 registered_cut=1 published_cut=3 copied_logical_bytes={copied}")?;
    Ok(report)
}

async fn run_crash_worker(
    store: Arc<dyn ObjectStore>,
    workload: azure_metadata_worker::Workload,
    case: azure_metadata_worker::CrashCase,
    copy_fatal: Arc<std::sync::atomic::AtomicBool>,
    metrics: &http_metrics::HttpMetrics,
    journal: &mutation_journal::MutationJournal,
) -> Result<(), Box<dyn Error>> {
    use azure_metadata_worker::{CrashCase, HybridPoint, Workload};
    let started = std::time::Instant::now();
    let initial = metrics.class_snapshot();
    let mut phases = Vec::with_capacity(3);
    let mut observe = |phase| {
        phases.push((
            phase,
            started.elapsed().as_micros(),
            metrics.class_snapshot(),
        ));
    };
    match (case, workload) {
        (CrashCase::Pure, Workload::CrashPublish) => {
            let store = isolate_store(store, Path::from("pure-w1g-post-crash"));
            layout_compare::crash_pure_w1g_with_ready_hook(store, true, || async {
                write_crash_publish_snapshot(metrics, journal).await
            })
            .await
        }
        (CrashCase::Pure, Workload::CrashRecover) => {
            let store = isolate_store(store, Path::from("pure-w1g-post-crash"));
            layout_compare::recover_pure_w1g_observed(store, 3, false, &mut observe).await
        }
        (CrashCase::Hybrid(point), Workload::CrashPublish) => {
            let stage = match point {
                HybridPoint::AfterCas => "root",
                HybridPoint::MidApply => "mid",
            };
            w1g::run_with_ready_hook(store, "hybrid-w1g-crash", stage, || async {
                write_crash_publish_snapshot(metrics, journal).await
            })
            .await
        }
        (CrashCase::Hybrid(point), Workload::CrashRecover) => {
            let crash = match point {
                HybridPoint::AfterCas => w1g::CrashPoint::AfterCas,
                HybridPoint::MidApply => w1g::CrashPoint::MidApply,
            };
            abort_on_sync_copy_fault(
                w1g::recover_hybrid_observed(store, "hybrid-w1g-crash", crash, &mut observe),
                copy_fatal,
                true,
            )
            .await
        }
        (CrashCase::SyntheticReplay, Workload::CrashPublish) => {
            let store = isolate_store(store, Path::from("synthetic-replay-crash"));
            abort_on_sync_copy_fault(
                synthetic::guarded_replay_crash_with_ready_hook(store, || async {
                    write_crash_publish_snapshot(metrics, journal).await
                }),
                copy_fatal,
                true,
            )
            .await
        }
        (CrashCase::SyntheticReplay, Workload::CrashRecover) => {
            let store = isolate_store(store, Path::from("synthetic-replay-crash"));
            synthetic::guarded_resume_replay(store, &mut observe).await
        }
        _ => Err("invalid W1-G worker phase".into()),
    }?;
    if workload == Workload::CrashRecover {
        if !phases
            .iter()
            .map(|(name, _, _)| *name)
            .eq(["restore", "advance", "verify"])
        {
            return Err("missing or unordered W1-G recovery phases".into());
        }
        let elapsed_us = phases.last().ok_or("missing final recovery phase")?.1;
        let copied = metrics.copied_logical_bytes();
        let mut output = io::stdout().lock();
        writeln!(
            output,
            "W1G-RECOVERY-MEASUREMENT elapsed_us={elapsed_us} copied_logical_bytes={copied}"
        )?;
        let mut previous = (0, initial);
        for (phase, elapsed, snapshot) in phases {
            let elapsed_us = elapsed
                .checked_sub(previous.0)
                .ok_or("recovery clock regressed")?;
            writeln!(
                output,
                "RECOVERY-PHASE phase={phase} elapsed_us={elapsed_us}"
            )?;
            for ((name, after), before) in http_metrics::CLASS_NAMES
                .into_iter()
                .zip(snapshot)
                .zip(previous.1)
            {
                let difference = after
                    .checked_difference(before)
                    .ok_or("recovery HTTP counter regressed")?;
                writeln!(
                    output,
                    "RECOVERY {phase} {}",
                    http_metrics::format_class(name, difference)
                )?;
            }
            previous = (elapsed, snapshot);
        }
        output.flush()?;
    }
    Ok(())
}

fn bounded_retention_layout(
    workload: azure_metadata_worker::Workload,
) -> Option<(&'static str, &'static str)> {
    use azure_metadata_worker::Workload;
    match workload {
        Workload::SyntheticDelta => Some(("hybrid", "synthetic-delta")),
        Workload::SyntheticHistory => Some(("history", "synthetic-history")),
        _ => None,
    }
}

async fn run_synthetic_worker(
    store: Arc<dyn ObjectStore>,
    workload: azure_metadata_worker::Workload,
    metrics: &http_metrics::HttpMetrics,
    profile: Option<azure_metadata_worker::SyntheticProfile>,
    run_prefix: &str,
) -> Result<(), Box<dyn Error>> {
    use azure_metadata_worker::Workload;
    use std::fmt::Write as _;
    if profile == Some(azure_metadata_worker::SyntheticProfile::BoundedRetentionV1) {
        if workload == Workload::SyntheticWrite {
            for (kind, name) in [
                ("history", "synthetic-history"),
                ("hybrid", "synthetic-delta"),
            ] {
                let mut report = String::new();
                let before = metrics.class_snapshot();
                let started = std::time::Instant::now();
                match kind {
                    "history" => synthetic::write_bounded_history(store.clone(), name).await?,
                    "hybrid" => synthetic::write_bounded_hybrid(store.clone(), name).await?,
                    _ => unreachable!(),
                }
                let (current_objects, current_bytes) =
                    synthetic::measure_bounded_retained_bytes(store.clone(), name).await?;
                let elapsed_us = started.elapsed().as_micros();
                let after = metrics.class_snapshot();
                writeln!(report, "RETENTION-WRITE layout={kind} latest=32 pinned=24 recent=29,30,31,32 current_objects={current_objects} current_object_bytes={current_bytes} elapsed_us={elapsed_us}")?;
                report_retention_http(&mut report, kind, "write", before, after)?;
                io::stdout().lock().write_all(report.as_bytes())?;
            }
            println!("AZURE-RETENTION-WRITER profile=bounded-retention-v1");
            return Ok(());
        }
        let (layout, name) =
            bounded_retention_layout(workload).ok_or("invalid bounded-retention worker role")?;
        let hybrid = workload == Workload::SyntheticDelta;
        let mut report = String::new();
        let before_reopen = metrics.class_snapshot();
        let (
            reopen_open_us,
            reopen_write_us,
            reopen_second_open_us,
            current_objects,
            current_bytes,
        ) = synthetic::reopen_bounded_layout(store.clone(), name, hybrid, metrics).await?;
        let after_reopen = metrics.class_snapshot();
        writeln!(report, "RETENTION-REOPEN layout={layout} outcome=pass open_us={reopen_open_us} durable_write_us={reopen_write_us} second_open_us={reopen_second_open_us} current_objects={current_objects} current_object_bytes={current_bytes}")?;
        report_retention_http(
            &mut report,
            layout,
            "writable-reopen",
            before_reopen,
            after_reopen,
        )?;
        let before_writer_open = metrics.class_snapshot();
        let writer_stage_layout = format!("writer-{layout}");
        let writer_stage_started = std::time::Instant::now();
        let writer = synthetic::open_bounded_writable_layout(
            store.clone(),
            name,
            hybrid,
            metrics,
            writer_stage_started,
        )
        .await?;
        let after_writer_open = metrics.class_snapshot();
        let (current_objects_before_idle, current_bytes_before_idle) =
            synthetic::retention_reopen_stage(
                metrics,
                writer_stage_started,
                &writer_stage_layout,
                "pre-idle-inventory",
                async {
                    Ok::<_, Box<dyn Error>>(
                        synthetic::measure_bounded_retained_bytes(store.clone(), name).await?,
                    )
                },
            )
            .await?;
        let after_before_idle_inventory = metrics.class_snapshot();
        let before_writer_idle = after_before_idle_inventory;
        let writer_idle_start = std::time::Instant::now();
        synthetic::retention_reopen_stage(
            metrics,
            writer_stage_started,
            &writer_stage_layout,
            "writable-idle",
            async {
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                Ok::<_, Box<dyn Error>>(())
            },
        )
        .await?;
        let writer_idle_us = writer_idle_start.elapsed().as_micros();
        let after_writer_idle = metrics.class_snapshot();
        let (current_objects_after_idle, current_bytes_after_idle) =
            synthetic::retention_reopen_stage(
                metrics,
                writer_stage_started,
                &writer_stage_layout,
                "post-idle-inventory",
                async {
                    Ok::<_, Box<dyn Error>>(
                        synthetic::measure_bounded_retained_bytes(store.clone(), name).await?,
                    )
                },
            )
            .await?;
        let after_after_idle_inventory = metrics.class_snapshot();
        synthetic::retention_reopen_stage(
            metrics,
            writer_stage_started,
            &writer_stage_layout,
            "writable-close",
            async {
                writer.close().await?;
                Ok::<_, Box<dyn Error>>(())
            },
        )
        .await?;
        let after_writer_close = metrics.class_snapshot();
        writeln!(report, "RETENTION-WRITER-IDLE layout={layout} outcome=pass manifest_poll_interval_ms=1000 elapsed_us={writer_idle_us} current_objects_before={current_objects_before_idle} current_objects_after={current_objects_after_idle} current_object_bytes_before={current_bytes_before_idle} current_object_bytes_after={current_bytes_after_idle}")?;
        report_retention_http(
            &mut report,
            layout,
            "writable-open",
            before_writer_open,
            after_writer_open,
        )?;
        report_retention_http(
            &mut report,
            layout,
            "writable-idle-inventory-before",
            after_writer_open,
            after_before_idle_inventory,
        )?;
        report_retention_http(
            &mut report,
            layout,
            "writable-idle",
            before_writer_idle,
            after_writer_idle,
        )?;
        report_retention_http(
            &mut report,
            layout,
            "writable-idle-inventory-after",
            after_writer_idle,
            after_after_idle_inventory,
        )?;
        report_retention_http(
            &mut report,
            layout,
            "writable-close",
            after_after_idle_inventory,
            after_writer_close,
        )?;
        let before_open = metrics.class_snapshot();
        let started = std::time::Instant::now();
        if hybrid {
            let reader = synthetic::open_bounded_hybrid_reader(store.clone(), name).await?;
            let opened_us = started.elapsed().as_micros();
            let before_read = metrics.class_snapshot();
            let read_started = std::time::Instant::now();
            for cut in [24, 29, 30, 31, 32] {
                let value = reader.read_cut(cut).await?;
                if value != cut {
                    return Err(format!("hybrid retained cut {cut} returned {value}").into());
                }
            }
            let read_us = read_started.elapsed().as_micros();
            match reader.read_cut(28).await {
                Err(error) if error.to_string() == "requested hybrid cut is not retained" => {}
                Err(error) => {
                    return Err(
                        format!("unretained hybrid cut failed unexpectedly: {error}").into(),
                    )
                }
                Ok(_) => return Err("unretained hybrid cut 28 was available".into()),
            }
            let after_read = metrics.class_snapshot();
            let before_scan = metrics.class_snapshot();
            let scan_started = std::time::Instant::now();
            let scanned = reader.scan_retained_cuts().await?;
            let scan_us = scan_started.elapsed().as_micros();
            if scanned != [24, 29, 30, 31, 32] {
                return Err("hybrid retained scan returned the wrong cuts".into());
            }
            let after_scan = metrics.class_snapshot();
            let before_control = metrics.class_snapshot();
            let fault = synthetic::assert_bounded_hybrid_missing_delta_fails_closed(
                store.clone(),
                "synthetic-delta",
                run_prefix,
            )
            .await?;
            let after_control = metrics.class_snapshot();
            println!("RETENTION-READ layout={layout} cuts=24,29,30,31,32 unretained=28 outcome=pass open_us={opened_us} read_us={read_us}");
            println!("RETENTION-SCAN layout={layout} cuts=24,29,30,31,32 outcome=pass elapsed_us={scan_us}");
            println!(
                "RETENTION-FAULT layout={layout} delete_response={} restore_response={} outcome=pass",
                fault.delete_response, fault.restore_response
            );
            let before_idle = metrics.class_snapshot();
            let idle_start = std::time::Instant::now();
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            let idle_us = idle_start.elapsed().as_micros();
            let after_idle = metrics.class_snapshot();
            println!("RETENTION-IDLE layout={layout} elapsed_us={idle_us}");
            report_retention_http(&mut report, layout, "open", before_open, before_read)?;
            report_retention_http(&mut report, layout, "read", before_read, after_read)?;
            report_retention_http(&mut report, layout, "scan", before_scan, after_scan)?;
            report_retention_http(
                &mut report,
                layout,
                "missing-delta-control",
                before_control,
                after_control,
            )?;
            report_retention_http(&mut report, layout, "idle", before_idle, after_idle)?;
            io::stdout().lock().write_all(report.as_bytes())?;
            reader.close().await?;
        } else {
            let reader = synthetic::open_bounded_history_reader(store.clone(), name).await?;
            let opened_us = started.elapsed().as_micros();
            let before_read = metrics.class_snapshot();
            let read_started = std::time::Instant::now();
            for cut in [24, 29, 30, 31, 32] {
                let value = reader.read_cut(cut).await?;
                if value != cut {
                    return Err(format!("history retained cut {cut} returned {value}").into());
                }
            }
            let read_us = read_started.elapsed().as_micros();
            match reader.read_cut(28).await {
                Err(error) if error.to_string() == "requested history cut is not retained" => {}
                Err(error) => {
                    return Err(
                        format!("unretained history cut failed unexpectedly: {error}").into(),
                    )
                }
                Ok(_) => return Err("unretained history cut 28 was available".into()),
            }
            let after_read = metrics.class_snapshot();
            let before_scan = metrics.class_snapshot();
            let scan_started = std::time::Instant::now();
            let scanned = reader.scan_retained_cuts().await?;
            let scan_us = scan_started.elapsed().as_micros();
            if scanned != [24, 29, 30, 31, 32] {
                return Err("history retained scan returned the wrong cuts".into());
            }
            let after_scan = metrics.class_snapshot();
            println!("RETENTION-READ layout={layout} cuts=24,29,30,31,32 unretained=28 outcome=pass open_us={opened_us} read_us={read_us}");
            println!("RETENTION-SCAN layout={layout} cuts=24,29,30,31,32 outcome=pass elapsed_us={scan_us}");
            let before_idle = metrics.class_snapshot();
            let idle_start = std::time::Instant::now();
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            let idle_us = idle_start.elapsed().as_micros();
            let after_idle = metrics.class_snapshot();
            println!("RETENTION-IDLE layout={layout} elapsed_us={idle_us}");
            report_retention_http(&mut report, layout, "open", before_open, before_read)?;
            report_retention_http(&mut report, layout, "read", before_read, after_read)?;
            report_retention_http(&mut report, layout, "scan", before_scan, after_scan)?;
            report_retention_http(&mut report, layout, "idle", before_idle, after_idle)?;
            io::stdout().lock().write_all(report.as_bytes())?;
            reader.close().await?;
        }
        return Ok(());
    }
    match workload {
        Workload::SyntheticWrite => {
            let report = synthetic::guarded_paired_write(store, metrics).await?;
            io::stdout().lock().write_all(report.as_bytes())?;
            Ok(())
        }
        Workload::SyntheticDelta => synthetic::paired_read(store, "delta", metrics).await,
        Workload::SyntheticHistory => synthetic::paired_read(store, "history", metrics).await,
        _ => Err("invalid synthetic worker phase".into()),
    }
}

fn report_retention_http(
    output: &mut String,
    layout: &str,
    phase: &str,
    before: [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()],
    after: [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()],
) -> Result<(), Box<dyn Error>> {
    use std::fmt::Write;
    for (class, (before, after)) in http_metrics::CLASS_NAMES
        .into_iter()
        .zip(before.into_iter().zip(after))
    {
        let difference = after
            .checked_difference(before)
            .ok_or("retention HTTP counter regressed")?;
        writeln!(
            output,
            "RETENTION-HTTP layout={layout} phase={phase} {}",
            http_metrics::format_class(class, difference)
        )?;
    }
    let batch_response = after[8]
        .checked_difference(before[8])
        .ok_or("retention batch-response counter regressed")?;
    writeln!(output, "RETENTION-BATCH-RESPONSE layout={layout} phase={phase} response_parts_validated={} response_2xx_parts_validated={} validation_errors={}", batch_response.blob_batch_response_parts_validated, batch_response.blob_batch_response_2xx_parts_validated, batch_response.blob_batch_response_validation_errors)?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().collect();
    let mode = args.get(1).ok_or("missing mode")?;
    let capacity_diagnostic = mode == "azure-metadata-capacity-diagnostic-worker";
    let http_metrics = Arc::new(http_metrics::HttpMetrics::default());
    let copy_fatal = Arc::new(std::sync::atomic::AtomicBool::new(false));
    use azure_metadata_worker::{Worker, Workload};
    let workload = match mode.as_str() {
        "azure-serialized-worker" => Some(Workload::Metadata),
        "azure-metadata-capacity-worker" => Some(Workload::MetadataCapacity),
        "azure-metadata-capacity-diagnostic-worker" => Some(Workload::MetadataCapacity),
        "azure-layout-worker" => Some(Workload::Layout),
        "azure-cold-prepare-worker" => Some(Workload::ColdPrepare),
        "azure-cold-pure-reader" => Some(Workload::ColdPure),
        "azure-cold-hybrid-reader" => Some(Workload::ColdHybrid),
        "azure-synthetic-write-worker" | "azure-synthetic-retention-write-worker" => {
            Some(Workload::SyntheticWrite)
        }
        "azure-synthetic-delta-reader" | "azure-synthetic-retention-delta-reader" => {
            Some(Workload::SyntheticDelta)
        }
        "azure-synthetic-history-reader" | "azure-synthetic-retention-history-reader" => {
            Some(Workload::SyntheticHistory)
        }
        "azure-crash-publish-worker" => Some(Workload::CrashPublish),
        "azure-crash-recover-worker" => Some(Workload::CrashRecover),
        _ => None,
    };
    if let Some(workload) = workload {
        if args.len() != 2 {
            return Err("invalid Azure worker invocation".into());
        }
        let worker = Worker::consume(io::stdin().lock(), time::OffsetDateTime::now_utc, workload)?;
        let retention_mode = mode.starts_with("azure-synthetic-retention-");
        let synthetic_profile = worker.synthetic_profile;
        if retention_mode
            != (synthetic_profile
                == Some(azure_metadata_worker::SyntheticProfile::BoundedRetentionV1))
        {
            return Err("synthetic qualification profile mismatch".into());
        }
        let deadline = tokio::time::Instant::from_std(worker.deadline);
        let crash_case = worker.crash_case;
        let run_prefix = azure_run_prefix(&worker.run_id)?.to_string();
        let fault = if workload == Workload::Metadata {
            Some(Arc::new(metadata_response_loss::MetadataFault::new(
                &worker.run_id,
            )?))
        } else {
            None
        };
        let http_metrics = if matches!(workload, Workload::Layout | Workload::ColdPrepare)
            || worker.synthetic_profile
                == Some(azure_metadata_worker::SyntheticProfile::BoundedRetentionV1)
        {
            Arc::new(http_metrics::HttpMetrics::for_azure_layout(
                worker.container.clone(),
                run_prefix.clone(),
            ))
        } else {
            http_metrics
        };
        let (store, mutation_journal) = store_from_env_with_journal(
            http_metrics.clone(),
            copy_fatal.clone(),
            fault.clone(),
            Some(worker),
            #[cfg(test)]
            None,
        )?;
        let run = async {
            match workload {
                Workload::Metadata => {
                    let fault = fault.ok_or("metadata fault configuration is missing")?;
                    azure_metadata_suite::run(store, &fault, &http_metrics).await
                }
                Workload::MetadataCapacity => {
                    if capacity_diagnostic {
                        serialized::run_capacity_diagnostic(store, &http_metrics).await
                    } else {
                        serialized::run_capacity(store, &http_metrics).await
                    }
                }
                Workload::Layout | Workload::ColdPrepare => {
                    let layout = async {
                        if workload == Workload::Layout {
                            run_azure_layout_with_controls(store, &http_metrics).await
                        } else {
                            run_azure_layout(store, &http_metrics).await
                        }
                    };
                    let report = abort_on_sync_copy_fault(layout, copy_fatal, true).await?;
                    io::stdout().lock().write_all(report.as_bytes())?;
                    Ok(())
                }
                Workload::ColdPure | Workload::ColdHybrid => {
                    let hybrid = workload == Workload::ColdHybrid;
                    let kind = if hybrid { "hybrid" } else { "pure" };
                    let report = abort_on_sync_copy_fault(
                        run_azure_cold(store, kind, &http_metrics),
                        copy_fatal,
                        hybrid,
                    )
                    .await?;
                    io::stdout().lock().write_all(report.as_bytes())?;
                    Ok(())
                }
                Workload::SyntheticWrite
                | Workload::SyntheticDelta
                | Workload::SyntheticHistory => {
                    let result = run_synthetic_worker(
                        store,
                        workload,
                        &http_metrics,
                        synthetic_profile,
                        &run_prefix,
                    )
                    .await;
                    if synthetic_profile
                        == Some(azure_metadata_worker::SyntheticProfile::BoundedRetentionV1)
                    {
                        http_metrics.report(result.is_ok());
                    }
                    result
                }
                Workload::CrashPublish | Workload::CrashRecover => {
                    run_crash_worker(
                        store,
                        workload,
                        crash_case.ok_or("crash case missing from grant")?,
                        copy_fatal,
                        &http_metrics,
                        mutation_journal
                            .as_deref()
                            .ok_or("crash worker mutation journal missing")?,
                    )
                    .await
                }
            }
        };
        let result = tokio::time::timeout_at(deadline, run).await;
        if result.is_err()
            && synthetic_profile
                == Some(azure_metadata_worker::SyntheticProfile::BoundedRetentionV1)
        {
            http_metrics.report(false);
        }
        return result.map_err(|_| "Azure worker deadline elapsed")?;
    }
    let prefix = args.get(2).ok_or("missing prefix")?;
    #[cfg(not(test))]
    let copy_watch_enabled = std::env::var("ROCKSTREAM_G02_BACKEND").as_deref() == Ok("azure")
        && std::env::var("ROCKSTREAM_G02_AZURE_AUTH").as_deref() == Ok("delegation-sas")
        && std::env::var("ROCKSTREAM_G02_SYNC_COPY").as_deref() == Ok("1");
    if matches!(
        mode.as_str(),
        "synthetic-paired-read" | "synthetic-paired-write"
    ) && std::env::var("ROCKSTREAM_G02_BACKEND").as_deref() == Ok("azure")
    {
        return Err("paired synthetic diagnostic is local-only".into());
    }
    if mode.starts_with("pure-crash")
        && std::env::var("ROCKSTREAM_G02_BACKEND").as_deref() == Ok("azure")
    {
        return Err("pure crash diagnostic is local-only".into());
    }
    if mode.starts_with("w1g-hybrid-")
        && std::env::var("ROCKSTREAM_G02_BACKEND").as_deref() == Ok("azure")
    {
        return Err("hybrid W1-G crash diagnostic is local-only".into());
    }
    #[cfg(not(test))]
    if mode.starts_with("layout-")
        && std::env::var("ROCKSTREAM_G02_BACKEND").as_deref() == Ok("azure")
    {
        return Err("layout comparison is disabled on Azure until copy completion is safe".into());
    }
    let metadata_fault = if mode == "azure-metadata-loss" {
        if std::env::var("ROCKSTREAM_G02_BACKEND").as_deref() != Ok("azure")
            || std::env::var("ROCKSTREAM_G02_AZURE_AUTH").as_deref() != Ok("delegation-sas")
        {
            return Err("metadata response loss requires Azure delegation SAS".into());
        }
        Some(Arc::new(metadata_response_loss::MetadataFault::new(
            &std::env::var("ROCKSTREAM_G02_RUN_ID")?,
        )?))
    } else {
        None
    };
    let store = store_from_env(
        http_metrics.clone(),
        copy_fatal.clone(),
        metadata_fault.clone(),
        None,
        #[cfg(test)]
        None,
    )?;
    if let Some(fault) = metadata_fault {
        return metadata_response_loss::run(store, &fault, &http_metrics).await;
    }
    if mode == "durable-input-check" {
        durable_input::run_fault_checks(store, prefix).await?;
        println!("DURABLE-INPUT-FAULTS delivered=4 lost-response-root-advance=pass");
        return Ok(());
    }
    if mode == "durable-input-crash" {
        return durable_input::run_crash_writer(store, prefix).await;
    }
    if mode == "durable-input-recover" {
        return durable_input::run_crash_recovery(store, prefix).await;
    }
    if mode.starts_with("pure-crash") {
        let isolated = isolate_store(store, Path::from(prefix.as_str()));
        return match mode.as_str() {
            "pure-crash-pre" => synthetic::history_crash(isolated, false).await,
            "pure-crash-post" => synthetic::history_crash(isolated, true).await,
            "pure-crash-pre-recover" => synthetic::history_crash_recover(isolated, 26, false).await,
            "pure-crash-post-recover" => {
                synthetic::history_crash_recover(isolated, 27, false).await
            }
            "pure-crash-pre-bad" => synthetic::history_crash_recover(isolated, 26, true).await,
            _ => Err("invalid pure crash mode".into()),
        };
    }
    #[cfg(not(test))]
    if mode.starts_with("layout-pure-w1g-") {
        let isolated = isolate_store(store, Path::from(prefix.as_str()));
        return match mode.as_str() {
            "layout-pure-w1g-pre" => layout_compare::crash_pure_w1g(isolated, false).await,
            "layout-pure-w1g-post" => layout_compare::crash_pure_w1g(isolated, true).await,
            "layout-pure-w1g-pre-recover" => {
                layout_compare::recover_pure_w1g(isolated, 2, false).await
            }
            "layout-pure-w1g-post-recover" => {
                layout_compare::recover_pure_w1g(isolated, 3, false).await
            }
            "layout-pure-w1g-pre-bad" => layout_compare::recover_pure_w1g(isolated, 2, true).await,
            _ => Err("invalid pure W1-G crash mode".into()),
        };
    }
    #[cfg(not(test))]
    if mode == "layout-compare" || mode == "layout-prepare" {
        let store = isolate_store(store, Path::from(prefix.as_str()));
        if mode == "layout-prepare" {
            abort_on_sync_copy_fault(
                layout_compare::prepare_idle(store),
                copy_fatal.clone(),
                copy_watch_enabled,
            )
            .await?;
            println!("LAYOUT-PREPARED");
        } else {
            abort_on_sync_copy_fault(
                layout_compare::run(store),
                copy_fatal.clone(),
                copy_watch_enabled,
            )
            .await?;
            println!("LAYOUT-COMPARED");
        }
        return Ok(());
    }
    #[cfg(not(test))]
    if mode == "layout-idle" {
        let store = isolate_store(store, Path::from(prefix.as_str()));
        let kind = args.get(3).ok_or("missing layout")?;
        let path = match kind.as_str() {
            "pure" => "pure-history/index",
            "hybrid" => "hybrid/recovered",
            _ => return Err("invalid layout".into()),
        };
        let db = Db::open(path, store.clone()).await?;
        layout_compare::validate_idle_cut(&db, &store, kind).await?;
        let before = http_metrics.idle_counts();
        let start = std::time::Instant::now();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let elapsed = start.elapsed().as_millis();
        let after = http_metrics.idle_counts();
        let mut delta = [0; 4];
        for index in 0..delta.len() {
            delta[index] = after[index]
                .checked_sub(before[index])
                .ok_or("idle counter regressed")?;
        }
        db.close().await?;
        println!("LAYOUT-IDLE layout={kind} elapsed_ms={elapsed} http_attempts={} status_4xx={} status_5xx={} transport_errors={}", delta[0], delta[1], delta[2], delta[3]);
        return Ok(());
    }
    #[cfg(not(test))]
    if mode == "layout-cold" {
        let store = isolate_store(store, Path::from(prefix.as_str()));
        let kind = args.get(3).ok_or("missing layout")?;
        let (phases, _) = abort_on_sync_copy_fault(
            measure_cold_layout(&store, kind, &http_metrics, false),
            copy_fatal,
            copy_watch_enabled,
        )
        .await?;
        for ColdPhase {
            name,
            applicable,
            elapsed_us,
            before,
            after,
        } in phases
        {
            let counts = before
                .into_iter()
                .zip(after)
                .try_fold([0_u64; 4], |total, (before, after)| {
                    let delta = after.checked_difference(before)?;
                    Some([
                        total[0].checked_add(delta.attempts)?,
                        total[1].checked_add(delta.responses_4xx)?,
                        total[2].checked_add(delta.responses_5xx)?,
                        total[3].checked_add(delta.transport_errors)?,
                    ])
                })
                .ok_or("cold HTTP counter regressed or overflowed")?;
            let (request_bytes, response_bytes) = cold_byte_difference(before, after)
                .ok_or("cold HTTP byte counter regressed or overflowed")?;
            println!("LAYOUT-COLD layout={kind} cut=3 phase={name} applicable={applicable} elapsed_us={elapsed_us} http_attempts={} status_4xx={} status_5xx={} transport_errors={} request_body_declared_bytes={request_bytes} response_body_consumed_bytes={response_bytes}", counts[0], counts[1], counts[2], counts[3]);
        }
        return Ok(());
    }
    #[cfg(not(test))]
    if mode == "synthetic-paired-read" {
        let kind = args.get(3).ok_or("missing paired layout")?;
        synthetic::paired_read(store, kind, &http_metrics).await?;
        return Ok(());
    }
    if mode.starts_with("w1g-hybrid-") {
        use w1g::CrashPoint;
        return match mode.as_str() {
            "w1g-hybrid-pre-crash" => w1g::run(store, prefix, "pre-root").await,
            "w1g-hybrid-post-crash" => w1g::run(store, prefix, "root").await,
            "w1g-hybrid-mid-crash" => w1g::run(store, prefix, "mid").await,
            "w1g-hybrid-pre-recover" => {
                w1g::recover_hybrid(store, prefix, CrashPoint::BeforeCas).await
            }
            "w1g-hybrid-post-recover" => {
                w1g::recover_hybrid(store, prefix, CrashPoint::AfterCas).await
            }
            "w1g-hybrid-mid-recover" => {
                w1g::recover_hybrid(store, prefix, CrashPoint::MidApply).await
            }
            _ => Err("invalid hybrid W1-G crash mode".into()),
        };
    }
    if mode == "w1g" {
        return w1g::run(store, prefix, "none").await;
    }
    if mode == "w1g-crash" {
        return w1g::run(store, prefix, "mid").await;
    }
    if mode == "w1g-root-crash" {
        return w1g::run(store, prefix, "root").await;
    }
    if mode == "w1g-recover" {
        return w1g::recover(store, prefix, false).await;
    }
    if mode == "w1g-recover-bad" {
        return w1g::recover(store, prefix, true).await;
    }
    if mode == "w1g-history-recover" || mode == "w1g-history-bad" {
        return w1g::recover_history(store, prefix, mode == "w1g-history-bad").await;
    }
    if mode == "freshness" {
        return freshness::run(store.as_ref()).await;
    }
    if mode == "group" {
        return group::run(store).await;
    }
    if mode == "serialized" {
        return serialized::run(store, &http_metrics).await;
    }
    if mode == "overlay" {
        return overlay_probe::run(store).await;
    }
    if mode == "exact-parent" {
        return exact_parent::run(store).await;
    }
    if mode == "synthetic-paired-write" {
        let kind = args.get(3).ok_or("missing paired layout")?;
        let result = synthetic::paired_write(store, kind, &http_metrics).await;
        http_metrics.report(result.is_ok());
        return result;
    }
    if mode == "synthetic" {
        let result = synthetic::run(store).await;
        http_metrics.report(result.is_ok());
        return result;
    }
    if mode == "replay-crash" {
        return synthetic::crash_replay(store, prefix).await;
    }
    if mode == "replay-resume" || mode == "replay-resume-bad" {
        return synthetic::resume_replay(store, prefix, mode == "replay-resume-bad").await;
    }
    let root = Path::from(format!("{prefix}/root"));
    if mode == "publish" || mode == "publish-corrupt" {
        store
            .put(&Path::from(format!("{prefix}/delta-orphan")), "9".into())
            .await?;
        let delta = Path::from(format!("{prefix}/delta-1"));
        let actual = if mode == "publish-corrupt" { "2" } else { "1" };
        store.put(&delta, actual.into()).await?;
        let root_value = format!("1:delta-1:{:x}", Sha256::digest(b"1"));
        store
            .put_opts(
                &root,
                root_value.into(),
                slatedb::object_store::PutMode::Create.into(),
            )
            .await?;
        println!("READY");
        io::stdout().flush()?;
        std::future::pending::<()>().await;
    } else {
        let root_read = store.get(&root).await?;
        let root_version = slatedb::object_store::UpdateVersion {
            e_tag: root_read.meta.e_tag.clone(),
            version: root_read.meta.version.clone(),
        };
        let committed = root_read.bytes().await?;
        let root_text = std::str::from_utf8(&committed)?;
        let parts: Vec<_> = root_text.split(':').collect();
        if parts.len() != 3 || parts[0] != "1" || parts[1] != "delta-1" {
            return Err("invalid committed root".into());
        }
        let delta = Path::from(format!("{prefix}/{}", parts[1]));
        let update = store.get(&delta).await?.bytes().await?;
        if format!("{:x}", Sha256::digest(&update)) != parts[2] {
            return Err("delta digest mismatch".into());
        }
        let mut db = Db::open(format!("{prefix}/index"), store.clone()).await?;
        if mode == "split-apply" {
            let mut partial = WriteBatch::new();
            partial.put(b"count", b"1");
            partial.put(b"_meta/dirty", b"1");
            db.write(partial).await?.await_durable().await?;
            println!("READY");
            io::stdout().flush()?;
            std::future::pending::<()>().await;
        }
        if mode == "takeover" || mode == "takeover-bad" {
            assert_eq!(
                db.get(b"_meta/dirty").await?.as_deref(),
                Some(b"1".as_slice())
            );
            if mode == "takeover" {
                db.close().await?;
                db = Db::open(format!("{prefix}/takeover-index"), store.clone()).await?;
            }
        }
        let applied = db.get(b"_meta/applied_cut").await?;
        let count = db.get(b"count").await?;
        if applied.is_none() || mode == "recover-reapply" {
            let previous = match count.as_deref() {
                None => 0,
                Some(value) => std::str::from_utf8(value)?.parse::<u64>()?,
            };
            let increment = std::str::from_utf8(&update)?.parse::<u64>()?;
            let next = previous
                .checked_add(increment)
                .ok_or("count overflow")?
                .to_string();
            let mut batch = WriteBatch::new();
            batch.put(b"count", next.as_bytes());
            batch.put(b"_meta/applied_cut", b"1");
            db.write(batch).await?.await_durable().await?;
        } else if applied.as_deref() != Some(b"1".as_slice()) {
            return Err(format!("invalid applied cut: {applied:?}").into());
        }
        let actual_count = db.get(b"count").await?;
        if actual_count.as_deref() == Some(b"2".as_slice()) {
            match mode.as_str() {
                "recover-reapply" => {
                    return Err("negative-control: double-apply count mismatch".into())
                }
                "takeover-bad" => {
                    return Err("negative-control: dirty takeover count mismatch".into())
                }
                _ => {}
            }
        }
        assert_eq!(actual_count.as_deref(), Some(b"1".as_slice()));
        if mode == "checkpoint" {
            let mut overlay = Overlay {
                deltas: Vec::new(),
                byte_cap: update.len(),
                count_cap: 1,
            };
            assert_eq!(overlay.admit(b"12"), Err("overlay cap"));
            overlay.admit(&update)?;
            assert_eq!(overlay.admit(&update), Err("overlay cap"));
            assert_eq!(overlay.admit(b""), Err("overlay cap"));
            let checkpoint = db
                .create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
                .await?;
            let registered = format!("{root_text}:{}", checkpoint.id);
            let options: slatedb::object_store::PutOptions =
                slatedb::object_store::PutMode::Update(root_version).into();
            let stale =
                slatedb::object_store::PutMode::Update(slatedb::object_store::UpdateVersion {
                    e_tag: Some("\"not-the-root-version\"".to_owned()),
                    version: None,
                })
                .into();
            assert!(matches!(
                store
                    .put_opts(&root, registered.clone().into(), stale)
                    .await,
                Err(slatedb::object_store::Error::Precondition { .. })
            ));
            assert_eq!(overlay.admit(&update), Err("overlay cap"));
            store
                .put_opts(&root, registered.clone().into(), options.clone())
                .await?;
            assert!(matches!(
                store.put_opts(&root, "invalid".into(), options).await,
                Err(slatedb::object_store::Error::Precondition { .. })
            ));
            assert_eq!(
                store.get(&root).await?.bytes().await?.as_ref(),
                registered.as_bytes()
            );
            overlay.deltas.clear();
            overlay.admit(&update)?;
            db.close().await?;
            println!("CHECKPOINTED");
        } else if mode == "apply-and-wait" {
            println!("READY");
            io::stdout().flush()?;
            std::future::pending::<()>().await;
        } else if mode == "recover"
            || mode == "recover-reapply"
            || mode == "takeover"
            || mode == "takeover-bad"
        {
            db.close().await?;
            println!("RECOVERED");
        } else {
            return Err("unknown mode".into());
        }
    }
    Ok(())
}
mod azure_metadata_suite;
mod azure_metadata_worker;
mod azure_no_copy;
mod azure_sync_copy;
mod azure_target;
mod blob_batch;
mod copy_claims;
mod count;
mod durable_input;
mod exact_parent;
mod freshness;
mod group;
mod http_metrics;
#[path = "../tests/pure_history.rs"]
mod layout_compare;
mod metadata_response_loss;
mod mutation_journal;
mod overlay_probe;
mod sas_auth;
mod sas_redact;
mod serialized;
mod synthetic;
mod w1g;

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn bounded_retention_worker_maps_layout_labels_to_store_namespaces() {
        use slatedb::object_store::{memory::InMemory, ObjectStore};
        use std::sync::Arc;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (workload, layout, namespace, hybrid) in [
            (
                super::azure_metadata_worker::Workload::SyntheticHistory,
                "history",
                "synthetic-history",
                false,
            ),
            (
                super::azure_metadata_worker::Workload::SyntheticDelta,
                "hybrid",
                "synthetic-delta",
                true,
            ),
        ] {
            assert_eq!(
                super::bounded_retention_layout(workload),
                Some((layout, namespace))
            );
            match workload {
                super::azure_metadata_worker::Workload::SyntheticHistory => {
                    super::synthetic::write_bounded_history(store.clone(), namespace)
                        .await
                        .unwrap();
                }
                super::azure_metadata_worker::Workload::SyntheticDelta => {
                    super::synthetic::write_bounded_hybrid(store.clone(), namespace)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            super::synthetic::reopen_bounded_layout(
                store.clone(),
                namespace,
                hybrid,
                &super::http_metrics::HttpMetrics::default(),
            )
            .await
            .unwrap();
        }
    }

    #[test]
    fn crash_snapshot_rejects_unclassified_attempts() {
        let mut snapshots =
            [super::http_metrics::ClassSnapshot::default(); super::http_metrics::CLASS_NAMES.len()];
        assert!(super::crash_snapshot_complete(true, 0, &snapshots));
        let report = super::format_crash_publish_snapshot(true, true, 0, snapshots);
        assert!(report.starts_with(
            "CRASH-PUBLISH-SNAPSHOT outcome=complete scope=connector_dispatch sealed=true in_flight=0 quiescence=pass classes=9\n"
        ));
        snapshots[0].attempts = 1;
        assert!(!super::crash_snapshot_complete(true, 0, &snapshots));
        let report = super::format_crash_publish_snapshot(false, true, 0, snapshots);
        assert!(report.starts_with(
            "CRASH-PUBLISH-SNAPSHOT outcome=incomplete scope=connector_dispatch sealed=true in_flight=0 quiescence=pass classes=9\n"
        ));
        assert!(report.contains("HTTP_CLASS class=get attempts=1"));
        assert!(report.contains("status_2xx=0"));
        snapshots[0].responses_2xx = 1;
        assert!(super::crash_snapshot_complete(true, 0, &snapshots));
        snapshots[0].transport_errors = 1;
        assert!(!super::crash_snapshot_complete(true, 0, &snapshots));
        snapshots[0].transport_errors = 0;
        snapshots[0].responses_2xx = 0;
        snapshots[0].transport_errors = 1;
        assert!(super::crash_snapshot_complete(true, 0, &snapshots));
        snapshots[0].transport_errors = 0;
        snapshots[0].responses_2xx = 1;
        snapshots[0].response_body_errors = 1;
        assert!(!super::crash_snapshot_complete(true, 0, &snapshots));
        snapshots[0].response_body_errors = 0;
        snapshots[0].response_body_incomplete = 1;
        assert!(!super::crash_snapshot_complete(true, 0, &snapshots));
        snapshots[0].response_body_incomplete = 0;
        snapshots[8].blob_batch_response_validation_errors = 1;
        assert!(!super::crash_snapshot_complete(true, 0, &snapshots));
        assert!(!super::crash_snapshot_complete(false, 0, &snapshots));
        snapshots[8].blob_batch_response_validation_errors = 0;
        snapshots[0].responses_2xx = u64::MAX;
        snapshots[0].responses_4xx = 1;
        snapshots[0].attempts = u64::MAX;
        assert!(!super::crash_snapshot_complete(true, 0, &snapshots));
    }

    #[test]
    fn incomplete_crash_snapshot_keeps_all_class_counters_without_ready() {
        let mut snapshots =
            [super::http_metrics::ClassSnapshot::default(); super::http_metrics::CLASS_NAMES.len()];
        snapshots[0].attempts = 1;
        let report = super::format_crash_publish_snapshot(false, false, 1, snapshots);
        assert!(report.starts_with(
            "CRASH-PUBLISH-SNAPSHOT outcome=incomplete scope=connector_dispatch sealed=true in_flight=1 quiescence=fail classes=9\n"
        ));
        assert!(report.contains("HTTP_CLASS class=get attempts=1"));
        assert!(report.ends_with("CRASH-PUBLISH-SNAPSHOT-END\n"));
        assert!(!report.contains("READY\n"));
    }

    #[tokio::test]
    async fn cold_worker_reports_verified_phases_with_bounded_idle() {
        use slatedb::object_store::{memory::InMemory, path::Path, ObjectStore};
        use std::sync::Arc;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        super::layout_compare::prepare_idle(super::isolate_store(
            store.clone(),
            Path::from("layout-comparison"),
        ))
        .await
        .unwrap();
        let pure = super::http_metrics::HttpMetrics::default();
        let hybrid = super::http_metrics::HttpMetrics::default();
        let (pure_report, hybrid_report) = tokio::join!(
            super::run_azure_cold(store.clone(), "pure", &pure),
            super::run_azure_cold(store, "hybrid", &hybrid),
        );
        for (kind, report) in [("pure", pure_report), ("hybrid", hybrid_report)] {
            let report = report.unwrap();
            let mut lines = report.lines();
            for phase in ["open", "replay", "read", "idle", "close"] {
                let applicable = kind != "pure" || phase != "replay";
                let elapsed = lines
                    .next()
                    .unwrap()
                    .strip_prefix(&format!(
                        "COLD-PHASE layout={kind} phase={phase} applicable={} elapsed_us=",
                        u8::from(applicable),
                    ))
                    .unwrap()
                    .parse::<u128>()
                    .unwrap();
                if !applicable {
                    assert_eq!(elapsed, 0);
                }
                if phase == "idle" {
                    assert!(elapsed >= 2_000_000);
                }
                for class in super::http_metrics::CLASS_NAMES {
                    let row = lines.next().unwrap();
                    assert!(
                        row.starts_with(&format!("COLD {kind} {phase} HTTP_CLASS class={class} "))
                    );
                    if !applicable {
                        assert_eq!(
                            row,
                            format!(
                                "COLD {kind} {phase} {}",
                                super::http_metrics::format_class(
                                    class,
                                    super::http_metrics::ClassSnapshot::default(),
                                )
                            )
                        );
                    }
                }
            }
            assert_eq!(
                lines.next(),
                Some(
                    format!("AZURE-COLD-COMPARED layout={kind} published=4 recovered=3 deferred_deltas={} copied_logical_bytes=0", u8::from(kind == "hybrid"))
                        .as_str()
                )
            );
            assert_eq!(lines.next(), None);
        }
    }

    #[test]
    fn cold_byte_differences_sum_classes_and_reject_regression_or_overflow() {
        use crate::http_metrics::{ClassSnapshot, CLASS_NAMES};
        let mut before = [ClassSnapshot::default(); CLASS_NAMES.len()];
        let mut after = before;
        before[0].request_bytes = 2;
        after[0].request_bytes = 5;
        after[1].request_bytes = 7;
        after[0].response_consumed_bytes = 11;
        after[1].response_consumed_bytes = 13;
        assert_eq!(super::cold_byte_difference(before, after), Some((10, 24)));
        assert_eq!(super::cold_byte_difference(after, before), None);
        after[0].request_bytes = u64::MAX;
        assert_eq!(
            super::cold_byte_difference([ClassSnapshot::default(); CLASS_NAMES.len()], after),
            None
        );
        assert_eq!(super::cold_byte_difference(after, after), Some((0, 0)));
    }

    use super::*;
    use futures_util::TryStreamExt;
    use slatedb::object_store::memory::InMemory;

    #[test]
    fn sas_target_requires_canonical_run_id_and_authorized_account_and_container() {
        let id = "05ee9f39-ef2b-4a88-b75c-942a5c8a84f6";
        assert!(valid_sas_target(
            id,
            azure_target::ACCOUNT,
            azure_target::CONTAINER
        ));
        assert!(!valid_sas_target(
            id,
            "otheraccount",
            azure_target::CONTAINER
        ));
        assert!(!valid_sas_target(
            id,
            azure_target::ACCOUNT,
            "other-container"
        ));
        assert!(!valid_sas_target(
            &id.to_ascii_uppercase(),
            azure_target::ACCOUNT,
            azure_target::CONTAINER
        ));
        assert!(!valid_sas_target(
            "00000000-0000-0000-0000-000000000000",
            azure_target::ACCOUNT,
            azure_target::CONTAINER
        ));
    }

    #[tokio::test]
    async fn ambiguous_copy_cancels_retrying_layout_future() {
        let fatal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal = fatal.clone();
        let trigger = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            signal.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            abort_on_sync_copy_fault(
                std::future::pending::<Result<(), Box<dyn Error>>>(),
                fatal,
                true,
            ),
        )
        .await
        .expect("abort must not wait for retry loop");
        assert!(result.is_err());
        trigger.await.unwrap();
    }

    #[derive(Debug)]
    struct FakeConnector(Arc<std::sync::atomic::AtomicUsize>);
    impl HttpConnector for FakeConnector {
        fn connect(
            &self,
            _: &slatedb::object_store::client::ClientOptions,
        ) -> slatedb::object_store::Result<slatedb::object_store::client::HttpClient> {
            Ok(slatedb::object_store::client::HttpClient::new(FakeService(
                self.0.clone(),
            )))
        }
    }
    #[derive(Debug)]
    struct FakeService(Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait::async_trait]
    impl slatedb::object_store::client::HttpService for FakeService {
        async fn call(
            &self,
            _: slatedb::object_store::client::HttpRequest,
        ) -> Result<
            slatedb::object_store::client::HttpResponse,
            slatedb::object_store::client::HttpError,
        > {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut response =
                slatedb::object_store::client::HttpResponse::new(Vec::<u8>::new().into());
            *response.status_mut() = 202.try_into().unwrap();
            response
                .headers_mut()
                .insert("x-ms-copy-status", "pending".parse().unwrap());
            Ok(response)
        }
    }

    #[test]
    fn azure_constructor_rejects_copy_before_http_dispatch() {
        const CHILD: &str = "ROCKSTREAM_G02_GUARD_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok("1") {
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let store = store_from_env(
                Arc::new(http_metrics::HttpMetrics::default()),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                None,
                None,
                Some(Arc::new(FakeConnector(calls.clone()))),
            )
            .unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let result = runtime.block_on(store.copy(&Path::from("source"), &Path::from("dest")));
            assert!(matches!(
                result,
                Err(slatedb::object_store::Error::NotSupported { .. })
            ));
            assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 0);
            return;
        }
        use std::os::unix::fs::DirBuilderExt;
        let journal_dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("g02-journal-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&journal_dir)
            .unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("ROCKSTREAM_G02_JOURNAL_DIR", &journal_dir)
            .args([
                "--exact",
                "tests::azure_constructor_rejects_copy_before_http_dispatch",
            ])
            .env(CHILD, "1")
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env(
                "ROCKSTREAM_G02_RUN_ID",
                "36a4a6ed-0ce8-478c-a831-655d9b187bdd",
            )
            .env("AZURE_STORAGE_ACCOUNT", "testaccount")
            .env("AZURE_STORAGE_CONTAINER", "test-container")
            .env("AZURE_STORAGE_ACCESS_KEY", "MDEyMzQ1Njc4OWFiY2RlZg==")
            .output();
        std::fs::remove_dir_all(&journal_dir).unwrap();
        let child = child.unwrap();
        assert!(
            child.status.success(),
            "child failed: {} {}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
    }

    #[test]
    fn azure_requires_journal_before_store_construction() {
        const CHILD: &str = "ROCKSTREAM_G02_JOURNAL_REQUIRED_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok("1") {
            assert!(store_from_env(
                Arc::new(http_metrics::HttpMetrics::default()),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                None,
                None,
                None,
            )
            .is_err());
            return;
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::azure_requires_journal_before_store_construction",
            ])
            .env(CHILD, "1")
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env(
                "ROCKSTREAM_G02_RUN_ID",
                "36a4a6ed-0ce8-478c-a831-655d9b187bdd",
            )
            .env("AZURE_STORAGE_ACCOUNT", "testaccount")
            .env("AZURE_STORAGE_CONTAINER", "test-container")
            .env("AZURE_STORAGE_ACCESS_KEY", "MDEyMzQ1Njc4OWFiY2RlZg==")
            .env_remove("ROCKSTREAM_G02_JOURNAL_DIR")
            .output()
            .unwrap();
        assert!(child.status.success());
    }

    #[test]
    fn azure_namespace_requires_a_v4_uuid() {
        let id = "36a4a6ed-0ce8-478c-a831-655d9b187bdd";
        assert_eq!(
            azure_run_prefix(id).unwrap().as_ref(),
            format!("rockstream-g02-{id}")
        );
        for invalid in ["", "../unrelated", "00000000-0000-0000-0000-000000000000"] {
            assert!(azure_run_prefix(invalid).is_err());
        }
    }

    #[tokio::test]
    async fn prefixes_confine_hard_coded_paths_and_deletes() {
        let base = Arc::new(InMemory::new());
        let store = isolate_store(
            base.clone(),
            azure_run_prefix("36a4a6ed-0ce8-478c-a831-655d9b187bdd").unwrap(),
        );
        let unrelated = Path::from("group/root");
        base.put(&unrelated, "untouched".into()).await.unwrap();
        store.put(&unrelated, "run data".into()).await.unwrap();
        assert_eq!(
            base.get(&unrelated)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"untouched"
        );
        let qualified =
            Path::from("rockstream-g02-36a4a6ed-0ce8-478c-a831-655d9b187bdd/group/root");
        assert_eq!(
            base.get(&qualified)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"run data"
        );
        let sibling =
            Path::from("rockstream-g02-36a4a6ed-0ce8-478c-a831-655d9b187bdd-sibling/group/root");
        base.put(&sibling, "sibling".into()).await.unwrap();
        let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].location, unrelated);
        let offset_listed: Vec<_> = store
            .list_with_offset(None, &Path::from("a"))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(offset_listed.len(), 1);
        assert_eq!(offset_listed[0].location, unrelated);
        let delimited = store.list_with_delimiter(None).await.unwrap();
        assert!(delimited.objects.is_empty());
        assert_eq!(delimited.common_prefixes, vec![Path::from("group")]);
        let unwrapped: Vec<_> = base.list(None).try_collect().await.unwrap();
        assert_ne!(
            unwrapped.len(),
            listed.len(),
            "negative control: an unwrapped store exposes siblings"
        );
        store.delete(&unrelated).await.unwrap();
        assert!(base.get(&qualified).await.is_err());
        assert_eq!(
            base.get(&unrelated)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"untouched"
        );
        assert_eq!(
            base.get(&sibling)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"sibling"
        );
    }
}
