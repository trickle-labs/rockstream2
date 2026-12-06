use crate::{
    count::{CountingStore, Counts},
    http_metrics::{format_class, ClassSnapshot, HttpMetrics, CLASS_NAMES},
};
use futures_util::future::join_all;
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use std::{
    error::Error,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

const OPERATIONS: u16 = 8;
const CAPACITY_OPERATIONS: u16 = 80;
const CAPACITY_SUBMITTERS: usize = 8;
const CAPACITY_SCHEDULE_UNIT: Duration = Duration::from_secs(1);
const CAPACITY_CONTROL_INTERVAL: Duration = Duration::from_millis(500);
const CAPACITY_MIN_CONTROLS: usize = 10;
const CAPACITY_MAX_CONTROL_LATENCY: Duration = Duration::from_secs(2);
const CAPACITY_DIAGNOSTIC_CELLS: [(usize, u64); 1] = [(1, 8)];
const MAX_ATTEMPTS: usize = 64;

fn decode(bytes: &[u8], limit: u16) -> Result<Vec<u16>, Box<dyn Error>> {
    let text = std::str::from_utf8(bytes)?;
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for field in text.split(',') {
        let id: u16 = field.parse()?;
        if id >= limit || ids.contains(&id) {
            return Err("invalid or duplicate operation ID".into());
        }
        ids.push(id);
    }
    Ok(ids)
}

fn class_difference(
    after: [ClassSnapshot; CLASS_NAMES.len()],
    before: [ClassSnapshot; CLASS_NAMES.len()],
) -> Result<[ClassSnapshot; CLASS_NAMES.len()], Box<dyn Error>> {
    let mut difference = [ClassSnapshot::default(); CLASS_NAMES.len()];
    for ((sample, after), before) in difference.iter_mut().zip(after).zip(before) {
        *sample = after
            .checked_difference(before)
            .ok_or("serialized HTTP counter regressed")?;
    }
    Ok(difference)
}

fn http_totals(classes: &[ClassSnapshot; CLASS_NAMES.len()]) -> (u64, u64, u64) {
    classes
        .iter()
        .fold((0, 0, 0), |(attempts, body, response), sample| {
            (
                attempts + sample.attempts,
                body + sample.request_bytes,
                response + sample.response_consumed_bytes,
            )
        })
}

async fn read(
    store: &dyn ObjectStore,
    path: &Path,
    limit: u16,
) -> Result<(Vec<u16>, UpdateVersion), Box<dyn Error>> {
    let result = store.get(path).await?;
    let version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    Ok((decode(&result.bytes().await?, limit)?, version))
}

async fn submit(
    store: &dyn ObjectStore,
    path: &Path,
    id: u16,
    limit: u16,
    mut root: Vec<u16>,
    mut version: UpdateVersion,
) -> Result<usize, Box<dyn Error>> {
    for _ in 0..MAX_ATTEMPTS {
        if let Some(index) = root.iter().position(|existing| *existing == id) {
            return Ok(index + 1);
        }
        root.push(id);
        let value = root
            .iter()
            .map(u16::to_string)
            .collect::<Vec<_>>()
            .join(",");
        match store
            .put_opts(path, value.into(), PutMode::Update(version).into())
            .await
        {
            Ok(_) => return Ok(root.len()),
            Err(slatedb::object_store::Error::Precondition { .. }) => {
                (root, version) = read(store, path, limit).await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err("serialized CAS retry bound exhausted".into())
}

#[derive(Debug)]
struct Submission {
    id: u16,
    elapsed_us: u128,
    position: Option<usize>,
}

struct Measurement {
    elapsed_us: u128,
    attempts: u64,
    lists: u64,
    submissions: [Submission; OPERATIONS as usize],
    http: [ClassSnapshot; CLASS_NAMES.len()],
}

async fn exercise(
    inner: Arc<dyn ObjectStore>,
    http: &HttpMetrics,
    mut observe: impl FnMut(&Measurement, bool),
) -> Result<(), Box<dyn Error>> {
    let counts = Arc::new(Counts::default());
    let store = CountingStore {
        inner,
        counts: counts.clone(),
    };
    let path = Path::from("serialized/owner-a/root");
    let initial = store
        .put_opts(&path, "".into(), PutMode::Create.into())
        .await?;
    let initial: UpdateVersion = initial.into();
    let before = http.class_snapshot();
    let started = Instant::now();
    let results = join_all((0..OPERATIONS).map(|id| {
        let store = &store;
        let path = &path;
        let version = initial.clone();
        async move {
            let submitted = Instant::now();
            let result = submit(store, path, id, OPERATIONS, Vec::new(), version).await;
            let sample = Submission {
                id,
                elapsed_us: submitted.elapsed().as_micros(),
                position: result.as_ref().ok().copied(),
            };
            (sample, result)
        }
    }))
    .await;
    let elapsed_us = started.elapsed().as_micros();
    let after = http.class_snapshot();
    let mut http = [ClassSnapshot::default(); CLASS_NAMES.len()];
    for ((sample, after), before) in http.iter_mut().zip(after).zip(before) {
        *sample = after
            .checked_difference(before)
            .ok_or("serialized HTTP counter regressed")?;
    }
    let (submissions, results): (Vec<_>, Vec<_>) = results.into_iter().unzip();
    let attempts = counts
        .puts
        .load(Ordering::Relaxed)
        .checked_sub(1)
        .ok_or("missing serialized setup write")?;
    let measurement = Measurement {
        elapsed_us,
        attempts,
        lists: counts.lists.load(Ordering::Relaxed),
        submissions: submissions
            .try_into()
            .map_err(|_| "missing serialized submission sample")?,
        http,
    };
    let check = async {
        let positions = results.into_iter().collect::<Result<Vec<_>, _>>()?;
        let (root, version) = read(&store, &path, OPERATIONS).await?;
        assert_eq!(root.len(), usize::from(OPERATIONS));
        for id in 0..OPERATIONS {
            assert_eq!(root[positions[usize::from(id)] - 1], id);
        }
        assert_eq!(
            counts.put_ok.load(Ordering::Relaxed),
            u64::from(OPERATIONS) + 1
        );
        assert!(counts.puts.load(Ordering::Relaxed) > counts.put_ok.load(Ordering::Relaxed));
        assert_eq!(counts.lists.load(Ordering::Relaxed), 0);
        let puts_before = counts.puts.load(Ordering::Relaxed);
        assert_eq!(
            submit(&store, &path, 0, OPERATIONS, root.clone(), version).await?,
            positions[0]
        );
        assert_eq!(counts.puts.load(Ordering::Relaxed), puts_before);
        assert_eq!(read(&store, &path, OPERATIONS).await?.0, root);
        assert_eq!(counts.lists.load(Ordering::Relaxed), 0);
        Ok(())
    }
    .await;
    observe(&measurement, check.is_ok());
    check
}

pub async fn run(store: Arc<dyn ObjectStore>, http: &HttpMetrics) -> Result<(), Box<dyn Error>> {
    exercise(store, http, |measured, success| {
        let observed = measured
            .submissions
            .iter()
            .filter(|sample| sample.position.is_some())
            .count();
        let marker = if success {
            "SERIALIZED-CAS"
        } else {
            "SERIALIZED-CAS-FAILED"
        };
        println!(
            "{marker} operations={OPERATIONS} attempts={} list_calls={} observed={} elapsed_us={}",
            measured.attempts, measured.lists, observed, measured.elapsed_us
        );
        for sample in &measured.submissions {
            let position = sample
                .position
                .map_or("none".to_owned(), |value| value.to_string());
            println!(
                "SERIALIZED-CAS-SAMPLE id={} position={} execution_us={}",
                sample.id, position, sample.elapsed_us
            );
        }
        for (name, sample) in CLASS_NAMES.into_iter().zip(measured.http) {
            println!("SERIALIZED {}", format_class(name, sample));
        }
    })
    .await
}

#[derive(Clone, Debug)]
struct CapacitySample {
    id: u16,
    owner: usize,
    position: Option<usize>,
    queue_us: u128,
    execution_us: u128,
    object_get_calls: u64,
    object_get_result_ok: u64,
    object_put_calls: u64,
    object_put_result_ok: u64,
}

#[derive(Clone, Copy, Debug)]
struct ControlSample {
    latency_us: u128,
    success: bool,
}

fn operation_failure_record(sample: &CapacitySample) -> String {
    format!(
        "CAPACITY-OP-FAIL id={} owner={} object_get_calls={} object_get_result_ok={} object_put_calls={} object_put_result_ok={}",
        sample.id,
        sample.owner,
        sample.object_get_calls,
        sample.object_get_result_ok,
        sample.object_put_calls,
        sample.object_put_result_ok,
    )
}

fn control_failure_record(index: usize, sample: &ControlSample) -> Option<String> {
    (!sample.success).then(|| {
        format!(
            "CAPACITY-CONTROL-FAIL index={} latency_us={}",
            index, sample.latency_us
        )
    })
}

struct CapacityMeasurement {
    groups: usize,
    rate_per_second: u64,
    elapsed_us: u128,
    setup_http: [ClassSnapshot; CLASS_NAMES.len()],
    http: [ClassSnapshot; CLASS_NAMES.len()],
    verification_http: [ClassSnapshot; CLASS_NAMES.len()],
    samples: Vec<CapacitySample>,
    controls: Vec<ControlSample>,
    control_gets: u64,
    control_get_successes: u64,
    roots: Vec<Vec<u16>>,
}

fn verify_capacity(
    groups: usize,
    samples: &[CapacitySample],
    roots: &[Vec<u16>],
    controls: &[ControlSample],
) -> Result<(), Box<dyn Error>> {
    if !matches!(groups, 1 | 10)
        || roots.len() != groups
        || samples.len() != usize::from(CAPACITY_OPERATIONS)
    {
        return Err("serialized capacity workload omitted a required operation".into());
    }
    let per_group = CAPACITY_OPERATIONS / groups as u16;
    let mut seen = vec![false; usize::from(CAPACITY_OPERATIONS)];
    for sample in samples {
        let expected_owner = usize::from(sample.id) % groups;
        if sample.id >= CAPACITY_OPERATIONS
            || seen[usize::from(sample.id)]
            || sample.owner != expected_owner
        {
            return Err("serialized capacity operation identity mismatch".into());
        }
        seen[usize::from(sample.id)] = true;
        let local_id = sample.id / groups as u16;
        let position = sample.position.ok_or_else(|| {
            format!(
                "serialized capacity operation did not complete id={} owner={}",
                sample.id, sample.owner
            )
        })?;
        if roots[sample.owner].get(
            position
                .checked_sub(1)
                .ok_or("serialized capacity returned an invalid position")?,
        ) != Some(&local_id)
        {
            return Err(format!(
                "serialized capacity outcome missing from its root id={} owner={}",
                sample.id, sample.owner
            )
            .into());
        }
    }
    if seen.iter().any(|found| !found)
        || roots.iter().any(|root| {
            root.len() != usize::from(per_group)
                || root
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    != (0..per_group).collect()
        })
    {
        return Err("serialized capacity root outcome was incomplete".into());
    }
    if controls.len() < CAPACITY_MIN_CONTROLS
        || controls.iter().any(|sample| {
            !sample.success || sample.latency_us > CAPACITY_MAX_CONTROL_LATENCY.as_micros()
        })
    {
        return Err("serialized capacity control probe was starved or exceeded its bound".into());
    }
    Ok(())
}

async fn exercise_capacity(
    inner: Arc<dyn ObjectStore>,
    http: &HttpMetrics,
    groups: usize,
    rate_per_second: u64,
    schedule_unit: Duration,
) -> Result<CapacityMeasurement, Box<dyn Error>> {
    if !matches!(groups, 1 | 10) || !matches!(rate_per_second, 8 | 16) {
        return Err("unsupported serialized capacity group count".into());
    }
    let counts = Arc::new(Counts::default());
    let store = Arc::new(CountingStore { inner, counts });
    let control_counts = Arc::new(Counts::default());
    let control_store = Arc::new(CountingStore {
        inner: store.inner.clone(),
        counts: control_counts.clone(),
    });
    let control_path = Path::from("serialized/capacity/control/probe");
    let setup_before = http.class_snapshot();
    let limit = CAPACITY_OPERATIONS / groups as u16;
    let paths: Vec<_> = (0..groups)
        .map(|owner| {
            Path::from(format!(
                "serialized/capacity/groups-{groups}-rate-{rate_per_second}/owner-{owner:02}/root"
            ))
        })
        .collect();
    let mut versions: Vec<UpdateVersion> = Vec::with_capacity(groups);
    for path in &paths {
        versions.push(
            store
                .put_opts(path, "".into(), PutMode::Create.into())
                .await?
                .into(),
        );
    }
    let setup_http = class_difference(http.class_snapshot(), setup_before)?;

    let before = http.class_snapshot();
    let started = Instant::now();
    let scheduled_start = tokio::time::Instant::now();
    let permits = Arc::new(tokio::sync::Semaphore::new(CAPACITY_SUBMITTERS));
    let stop_controls = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let control_samples = Arc::new(std::sync::Mutex::new(Vec::new()));
    let work = async {
        let results = join_all((0..CAPACITY_OPERATIONS).map(|id| {
            let store = store.clone();
            let permit_pool = permits.clone();
            let path = paths[usize::from(id) % groups].clone();
            let owner = usize::from(id) % groups;
            async move {
                let offset = if id == 0 {
                    Duration::ZERO
                } else if id <= 8 {
                    schedule_unit * 2
                } else {
                    schedule_unit * 3
                        + Duration::from_nanos(
                            u64::try_from(schedule_unit.as_nanos()).unwrap() * u64::from(id - 9)
                                / rate_per_second,
                        )
                };
                let due = scheduled_start + offset;
                tokio::time::sleep_until(due).await;
                let permit = permit_pool.acquire_owned().await?;
                let queue_us = tokio::time::Instant::now()
                    .saturating_duration_since(due)
                    .as_micros();
                let submitted = Instant::now();
                let operation_counts = Arc::new(Counts::default());
                let operation_store = CountingStore {
                    inner: store,
                    counts: operation_counts.clone(),
                };
                let result = match read(&operation_store, &path, limit).await {
                    Ok((root, version)) => {
                        submit(
                            &operation_store,
                            &path,
                            id / groups as u16,
                            limit,
                            root,
                            version,
                        )
                        .await
                    }
                    Err(error) => Err(error),
                };
                drop(permit);
                Ok::<_, Box<dyn Error>>((
                    CapacitySample {
                        id,
                        owner,
                        position: result.as_ref().ok().copied(),
                        queue_us,
                        execution_us: submitted.elapsed().as_micros(),
                        object_get_calls: operation_counts.gets.load(Ordering::Relaxed),
                        object_get_result_ok: operation_counts.get_ok.load(Ordering::Relaxed),
                        object_put_calls: operation_counts.puts.load(Ordering::Relaxed),
                        object_put_result_ok: operation_counts.put_ok.load(Ordering::Relaxed),
                    },
                    result,
                ))
            }
        }))
        .await;
        tokio::time::sleep(schedule_unit).await;
        stop_controls.store(true, std::sync::atomic::Ordering::Relaxed);
        results
    };
    let stop = stop_controls.clone();
    let control_values = control_samples.clone();
    let control_path = control_path.clone();
    let controls = async {
        let control_interval = if schedule_unit == CAPACITY_SCHEDULE_UNIT {
            CAPACITY_CONTROL_INTERVAL
        } else {
            schedule_unit / 2
        };
        let mut interval =
            tokio::time::interval_at(scheduled_start + control_interval, control_interval);
        let mut previous_len = 0;
        loop {
            interval.tick().await;
            if stop.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            let began = Instant::now();
            let success = match read(control_store.as_ref(), &control_path, limit).await {
                Ok((root, _)) if root.len() <= usize::from(limit) && root.len() >= previous_len => {
                    previous_len = root.len();
                    true
                }
                _ => false,
            };
            control_values.lock().unwrap().push(ControlSample {
                latency_us: began.elapsed().as_micros(),
                success,
            });
        }
    };
    let (results, ()) = tokio::join!(work, controls);
    let controls = std::mem::take(&mut *control_samples.lock().unwrap());
    let elapsed_us = started.elapsed().as_micros();
    let after = http.class_snapshot();
    let measured_http = class_difference(after, before)?;
    let mut samples = Vec::with_capacity(results.len());
    for result in results {
        let (sample, _) = result?;
        samples.push(sample);
    }
    println!(
        "CAPACITY-OP-SUMMARY operations={} completed={}",
        samples.len(),
        samples
            .iter()
            .filter(|sample| sample.position.is_some())
            .count()
    );
    for sample in samples.iter().filter(|sample| sample.position.is_none()) {
        println!("{}", operation_failure_record(sample));
    }
    println!(
        "CAPACITY-CONTROL-SUMMARY reads={} successes={} max_latency_us={}",
        controls.len(),
        controls.iter().filter(|sample| sample.success).count(),
        controls
            .iter()
            .map(|sample| sample.latency_us)
            .max()
            .unwrap_or_default()
    );
    for (index, sample) in controls.iter().enumerate() {
        if let Some(record) = control_failure_record(index, sample) {
            println!("{record}");
        }
    }
    let verification_before = http.class_snapshot();
    let roots = match futures_util::future::try_join_all(paths.iter().map(|path| async {
        read(store.as_ref(), path, limit)
            .await
            .map(|(root, _)| root)
    }))
    .await
    {
        Ok(roots) => roots,
        Err(_) => {
            println!("CAPACITY-ROOT-VERIFY-FAIL kind=read-or-decode");
            return Err("serialized capacity root verification read failed".into());
        }
    };
    let verification_http = class_difference(http.class_snapshot(), verification_before)?;
    if let Err(error) = verify_capacity(groups, &samples, &roots, &controls) {
        println!("CAPACITY-VALIDATION-FAIL error={error}");
        return Err(error);
    }
    let control_gets = control_counts.gets.load(Ordering::Relaxed);
    let control_get_successes = control_counts.get_ok.load(Ordering::Relaxed);
    Ok(CapacityMeasurement {
        groups,
        rate_per_second,
        elapsed_us,
        setup_http,
        http: measured_http,
        verification_http,
        samples,
        controls,
        control_gets,
        control_get_successes,
        roots,
    })
}

fn percentile(values: &mut [u128], numerator: usize) -> u128 {
    if values.is_empty() {
        return 0;
    }
    values.sort_unstable();
    values[((values.len() - 1) * numerator).div_ceil(100)]
}

pub async fn run_capacity(
    store: Arc<dyn ObjectStore>,
    http: &HttpMetrics,
) -> Result<(), Box<dyn Error>> {
    run_capacity_profile(
        store,
        http,
        "qualification-comparison",
        &[(1, 8), (10, 8), (10, 16)],
    )
    .await
}

pub async fn run_capacity_diagnostic(
    store: Arc<dyn ObjectStore>,
    http: &HttpMetrics,
) -> Result<(), Box<dyn Error>> {
    run_capacity_profile(store, http, "diagnostic-only", &CAPACITY_DIAGNOSTIC_CELLS).await
}

async fn run_capacity_profile(
    store: Arc<dyn ObjectStore>,
    http: &HttpMetrics,
    profile: &str,
    cells: &[(usize, u64)],
) -> Result<(), Box<dyn Error>> {
    let result = run_capacity_inner(store, http, profile, cells).await;
    http.report(result.is_ok());
    result
}

async fn run_capacity_inner(
    store: Arc<dyn ObjectStore>,
    http: &HttpMetrics,
    profile: &str,
    cells: &[(usize, u64)],
) -> Result<(), Box<dyn Error>> {
    store
        .put_opts(
            &Path::from("serialized/capacity/control/probe"),
            "0".into(),
            PutMode::Create.into(),
        )
        .await?;
    for &(groups, rate) in cells {
        let result =
            exercise_capacity(store.clone(), http, groups, rate, CAPACITY_SCHEDULE_UNIT).await;
        match result {
            Ok(measured) => {
                let mut queue: Vec<_> = measured.samples.iter().map(|s| s.queue_us).collect();
                let mut execution: Vec<_> =
                    measured.samples.iter().map(|s| s.execution_us).collect();
                let (setup_attempts, setup_request_bytes, setup_response_bytes) =
                    http_totals(&measured.setup_http);
                let (work_attempts, work_request_bytes, work_response_bytes) =
                    http_totals(&measured.http);
                let (verify_attempts, verify_request_bytes, verify_response_bytes) =
                    http_totals(&measured.verification_http);
                let attempts = setup_attempts + work_attempts + verify_attempts;
                let request_bytes = setup_request_bytes + work_request_bytes + verify_request_bytes;
                let response_bytes =
                    setup_response_bytes + work_response_bytes + verify_response_bytes;
                let mut control_latency: Vec<_> = measured
                    .controls
                    .iter()
                    .map(|sample| sample.latency_us)
                    .collect();
                let control_latency_max = control_latency.iter().copied().max().unwrap_or_default();
                let manifest_bytes_max = measured
                    .roots
                    .iter()
                    .map(|root| {
                        root.iter()
                            .map(u16::to_string)
                            .collect::<Vec<_>>()
                            .join(",")
                            .len()
                    })
                    .max()
                    .unwrap_or_default();
                println!(
                    "AZURE-METADATA-CAPACITY groups={} operations={} offered_per_second={} submitters={} schedule=singleton-burst-idle-steady-finish-idle serialized_root_bytes_max={} elapsed_us={} queue_p50_us={} queue_p95_us={} execution_p50_us={} execution_p95_us={} http_attempts={} request_body_bytes={} response_body_consumed_bytes={} setup_attempts={} setup_request_body_bytes={} setup_response_body_consumed_bytes={} workload_attempts={} workload_request_body_bytes={} workload_response_body_consumed_bytes={} verification_attempts={} verification_request_body_bytes={} verification_response_body_consumed_bytes={} control_gets={} control_get_successes={} control_p95_us={} control_max_us={} outcome=pass profile={}",
                    measured.groups,
                    measured.samples.len(),
                    measured.rate_per_second,
                    CAPACITY_SUBMITTERS,
                    manifest_bytes_max,
                    measured.elapsed_us,
                    percentile(&mut queue, 50),
                    percentile(&mut queue, 95),
                    percentile(&mut execution, 50),
                    percentile(&mut execution, 95),
                    attempts,
                    request_bytes,
                    response_bytes,
                    setup_attempts,
                    setup_request_bytes,
                    setup_response_bytes,
                    work_attempts,
                    work_request_bytes,
                    work_response_bytes,
                    verify_attempts,
                    verify_request_bytes,
                    verify_response_bytes,
                    measured.control_gets,
                    measured.control_get_successes,
                    percentile(&mut control_latency, 95),
                    control_latency_max,
                    profile,
                );
                for (name, sample) in CLASS_NAMES.into_iter().zip(measured.http) {
                    println!("CAPACITY {}", format_class(name, sample));
                }
            }
            Err(error) => {
                println!("AZURE-METADATA-CAPACITY groups={groups} rate={rate} outcome=fail error=capacity-workload-failed profile={profile}");
                return Err(error);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        control_failure_record, decode, exercise, exercise_capacity, operation_failure_record,
        verify_capacity, CapacitySample, ClassSnapshot, ControlSample, HttpMetrics,
        CAPACITY_DIAGNOSTIC_CELLS, CAPACITY_OPERATIONS, OPERATIONS,
    };
    use slatedb::object_store::{memory::InMemory, ObjectStore};
    use std::sync::Arc;

    #[test]
    fn rejects_malformed_and_duplicate_operation_ids() {
        assert_eq!(decode(b"2,0,1", OPERATIONS).unwrap(), [2, 0, 1]);
        for bad in ["0,0", "8", "1,", "x"] {
            assert!(decode(bad.as_bytes(), OPERATIONS).is_err());
        }
        assert_eq!(
            decode(b"79,0,78", CAPACITY_OPERATIONS).unwrap(),
            [79, 0, 78]
        );
    }

    #[tokio::test]
    async fn concurrent_cas_operations_have_one_ordered_outcome_each() {
        let mut observed = false;
        exercise(
            Arc::new(InMemory::new()),
            &HttpMetrics::default(),
            |measured, success| {
                assert!(success);
                observed = true;
                assert!(measured.attempts > u64::from(OPERATIONS));
                assert_eq!(measured.lists, 0);
                assert!(measured
                    .http
                    .iter()
                    .all(|sample| *sample == ClassSnapshot::default()));
                let mut positions = Vec::new();
                for (id, sample) in measured.submissions.iter().enumerate() {
                    assert_eq!(usize::from(sample.id), id);
                    assert!(sample.elapsed_us <= measured.elapsed_us);
                    positions.push(sample.position.unwrap());
                }
                positions.sort_unstable();
                assert_eq!(positions, (1..=usize::from(OPERATIONS)).collect::<Vec<_>>());
            },
        )
        .await
        .unwrap();
        assert!(observed);
    }

    #[test]
    fn capacity_checker_rejects_incomplete_or_malformed_operations() {
        for groups in [1, 10] {
            let per_group = CAPACITY_OPERATIONS / groups as u16;
            let roots: Vec<Vec<_>> = (0..groups).map(|_| (0..per_group).collect()).collect();
            let samples: Vec<_> = (0..CAPACITY_OPERATIONS)
                .map(|id| {
                    let owner = usize::from(id) % groups;
                    CapacitySample {
                        id,
                        owner,
                        position: Some(usize::from(id / groups as u16) + 1),
                        queue_us: 0,
                        execution_us: 1,
                        object_get_calls: 0,
                        object_get_result_ok: 0,
                        object_put_calls: 0,
                        object_put_result_ok: 0,
                    }
                })
                .collect();
            let controls: Vec<_> = (0..super::CAPACITY_MIN_CONTROLS)
                .map(|_| ControlSample {
                    latency_us: 1,
                    success: true,
                })
                .collect();
            verify_capacity(groups, &samples, &roots, &controls).unwrap();
            let mut failed = samples.clone();
            failed[14].position = None;
            let owner = 14 % groups;
            let error = verify_capacity(groups, &failed, &roots, &controls)
                .unwrap_err()
                .to_string();
            assert!(error.contains(&format!("id=14 owner={owner}")));
            assert!(
                verify_capacity(groups, &failed[..failed.len() - 1], &roots, &controls).is_err()
            );
            assert!(
                verify_capacity(groups, &failed, &roots, &controls[..controls.len() - 1]).is_err()
            );
            let mut duplicate = samples.clone();
            duplicate[14].id = 13;
            duplicate[14].owner = 13 % groups;
            assert!(verify_capacity(groups, &duplicate, &roots, &controls).is_err());
            let mut out_of_range = samples.clone();
            out_of_range[14].id = CAPACITY_OPERATIONS;
            assert!(verify_capacity(groups, &out_of_range, &roots, &controls).is_err());
            if groups > 1 {
                let mut wrong_owner = samples.clone();
                wrong_owner[14].owner = (wrong_owner[14].owner + 1) % groups;
                assert!(verify_capacity(groups, &wrong_owner, &roots, &controls).is_err());
            }
        }
    }

    #[test]
    fn capacity_diagnostic_profile_contains_only_the_failed_first_cell() {
        assert_eq!(CAPACITY_DIAGNOSTIC_CELLS, [(1, 8)]);
    }

    #[test]
    fn capacity_failure_records_separate_workload_from_control_without_claiming_cause() {
        let workload = CapacitySample {
            id: 14,
            owner: 0,
            position: None,
            queue_us: 0,
            execution_us: 1,
            object_get_calls: 1,
            object_get_result_ok: 0,
            object_put_calls: 0,
            object_put_result_ok: 0,
        };
        assert_eq!(
            operation_failure_record(&workload),
            "CAPACITY-OP-FAIL id=14 owner=0 object_get_calls=1 object_get_result_ok=0 object_put_calls=0 object_put_result_ok=0"
        );
        assert_eq!(
            control_failure_record(
                3,
                &ControlSample {
                    latency_us: 99,
                    success: false,
                }
            )
            .as_deref(),
            Some("CAPACITY-CONTROL-FAIL index=3 latency_us=99")
        );
        assert_eq!(
            control_failure_record(
                4,
                &ControlSample {
                    latency_us: 17,
                    success: true,
                }
            ),
            None
        );
    }

    #[tokio::test]
    async fn bounded_capacity_schedule_completes_one_and_ten_group_cases() {
        let store = Arc::new(InMemory::new());
        let metrics = HttpMetrics::default();
        store
            .put_opts(
                &super::Path::from("serialized/capacity/control/probe"),
                "0".into(),
                super::PutMode::Create.into(),
            )
            .await
            .unwrap();
        for (groups, rate) in [(1, 8), (10, 8), (10, 16)] {
            let measured = exercise_capacity(
                store.clone(),
                &metrics,
                groups,
                rate,
                std::time::Duration::from_millis(10),
            )
            .await
            .unwrap();
            assert_eq!(measured.samples.len(), usize::from(CAPACITY_OPERATIONS));
            assert!(measured.controls.len() >= super::CAPACITY_MIN_CONTROLS);
            assert_eq!(measured.groups, groups);
            assert_eq!(measured.rate_per_second, rate);
        }
    }
}
