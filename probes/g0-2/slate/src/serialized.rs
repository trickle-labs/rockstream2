use crate::{
    count::{CountingStore, Counts},
    http_metrics::{format_class, ClassSnapshot, HttpMetrics, CLASS_NAMES},
};
use futures_util::future::join_all;
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use std::{
    error::Error,
    sync::{atomic::Ordering, Arc},
    time::Instant,
};

const OPERATIONS: u8 = 8;
const MAX_ATTEMPTS: usize = 64;

fn decode(bytes: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
    let text = std::str::from_utf8(bytes)?;
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for field in text.split(',') {
        let id: u8 = field.parse()?;
        if id >= OPERATIONS || ids.contains(&id) {
            return Err("invalid or duplicate operation ID".into());
        }
        ids.push(id);
    }
    Ok(ids)
}

async fn read(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<(Vec<u8>, UpdateVersion), Box<dyn Error>> {
    let result = store.get(path).await?;
    let version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    Ok((decode(&result.bytes().await?)?, version))
}

async fn submit(
    store: &dyn ObjectStore,
    path: &Path,
    id: u8,
    mut root: Vec<u8>,
    mut version: UpdateVersion,
) -> Result<usize, Box<dyn Error>> {
    for _ in 0..MAX_ATTEMPTS {
        if let Some(index) = root.iter().position(|existing| *existing == id) {
            return Ok(index + 1);
        }
        root.push(id);
        let value = root.iter().map(u8::to_string).collect::<Vec<_>>().join(",");
        match store
            .put_opts(path, value.into(), PutMode::Update(version).into())
            .await
        {
            Ok(_) => return Ok(root.len()),
            Err(slatedb::object_store::Error::Precondition { .. }) => {
                (root, version) = read(store, path).await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err("serialized CAS retry bound exhausted".into())
}

#[derive(Debug)]
struct Submission {
    id: u8,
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
            let result = submit(store, path, id, Vec::new(), version).await;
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
        let (root, version) = read(&store, &path).await?;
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
            submit(&store, &path, 0, root.clone(), version).await?,
            positions[0]
        );
        assert_eq!(counts.puts.load(Ordering::Relaxed), puts_before);
        assert_eq!(read(&store, &path).await?.0, root);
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

#[cfg(test)]
mod tests {
    use super::{decode, exercise, ClassSnapshot, HttpMetrics, OPERATIONS};
    use slatedb::object_store::memory::InMemory;
    use std::sync::Arc;

    #[test]
    fn rejects_malformed_and_duplicate_operation_ids() {
        assert_eq!(decode(b"2,0,1").unwrap(), [2, 0, 1]);
        for bad in ["0,0", "8", "1,", "x"] {
            assert!(decode(bad.as_bytes()).is_err());
        }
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
}
