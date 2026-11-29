//! Bounded sequential local diagnostic; timings are not provider qualification.
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use std::{
    error::Error,
    io::{self, Write},
    time::{Duration, Instant},
};

const ROUNDS: u8 = 8;
const ROUND_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct Sample {
    round: u8,
    result: &'static str,
    elapsed_us: u128,
    published_us: Option<u128>,
}

fn check_observed(root: &[u8], delta: &[u8], round: u8) -> Result<(), Box<dyn Error>> {
    if root != round.to_string().as_bytes() || delta != format!("value-{round}").as_bytes() {
        return Err("freshness observation mismatch".into());
    }
    Ok(())
}

async fn measure(
    store: &dyn ObjectStore,
    timeout: Duration,
    mut emit: impl FnMut(Sample) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    let root = Path::from("freshness/root");
    let initial = tokio::time::timeout(
        timeout,
        store.put_opts(&root, "0".into(), PutMode::Create.into()),
    )
    .await
    .map_err(|_| "freshness initialization timed out")??;
    let mut parent: UpdateVersion = initial.into();
    for round in 1..=ROUNDS {
        let started = Instant::now();
        let mut published = None;
        let attempt = async {
            let delta = Path::from(format!("freshness/delta-{round}"));
            store
                .put_opts(
                    &delta,
                    format!("value-{round}").into(),
                    PutMode::Create.into(),
                )
                .await?;
            let next = store
                .put_opts(
                    &root,
                    round.to_string().into(),
                    PutMode::Update(parent.clone()).into(),
                )
                .await?;
            published = Some(started.elapsed().as_micros());
            let root_bytes = store.get(&root).await?.bytes().await?;
            let delta_bytes = store.get(&delta).await?.bytes().await?;
            check_observed(&root_bytes, &delta_bytes, round)?;
            Ok::<_, Box<dyn Error>>(next)
        };
        let outcome = tokio::time::timeout(timeout, attempt).await;
        let elapsed_us = started.elapsed().as_micros();
        let (result, next) = match outcome {
            Ok(Ok(next)) => ("ok", Ok(next)),
            Ok(Err(error)) => ("error", Err(error)),
            Err(_) => ("timeout", Err("freshness round timed out".into())),
        };
        emit(Sample {
            round,
            result,
            elapsed_us,
            published_us: published,
        })?;
        parent = next?.into();
    }
    Ok(())
}

pub async fn run(store: &dyn ObjectStore) -> Result<(), Box<dyn Error>> {
    measure(store, ROUND_TIMEOUT, |sample| {
        let published = sample
            .published_us
            .map_or("none".to_owned(), |value| value.to_string());
        println!(
            "FRESHNESS_SAMPLE round={} result={} published_us={} elapsed_us={}",
            sample.round, sample.result, published, sample.elapsed_us
        );
        io::stdout().flush()?;
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn emits_one_ordered_sample_for_each_verified_round() {
        let store = InMemory::new();
        let mut samples = Vec::new();
        measure(&store, ROUND_TIMEOUT, |sample| {
            samples.push(sample);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(samples.len(), usize::from(ROUNDS));
        for (index, sample) in samples.iter().enumerate() {
            assert_eq!(usize::from(sample.round), index + 1);
            assert_eq!(sample.result, "ok");
            assert!(sample.published_us.unwrap() <= sample.elapsed_us);
        }
        assert_eq!(
            store
                .get(&Path::from("freshness/root"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"8"
        );
    }

    #[tokio::test]
    async fn records_failed_attempt_before_stopping() {
        let store = InMemory::new();
        store
            .put_opts(
                &Path::from("freshness/delta-1"),
                "occupied".into(),
                PutMode::Create.into(),
            )
            .await
            .unwrap();
        let mut samples = Vec::new();
        assert!(measure(&store, ROUND_TIMEOUT, |sample| {
            samples.push(sample);
            Ok(())
        })
        .await
        .is_err());
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].round, 1);
        assert_eq!(samples[0].result, "error");
        assert!(samples[0].published_us.is_none());
    }

    #[tokio::test]
    async fn timeout_after_publication_emits_censored_sample() {
        use slatedb::object_store::throttle::{ThrottleConfig, ThrottledStore};
        let store = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(100),
                ..Default::default()
            },
        );
        let mut samples = Vec::new();
        let result = measure(&store, Duration::from_millis(10), |sample| {
            samples.push(sample);
            Ok(())
        })
        .await;
        assert!(result.is_err());
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].result, "timeout");
        assert!(samples[0].published_us.is_some());
    }

    #[tokio::test]
    async fn initialization_timeout_does_not_fabricate_round_sample() {
        use slatedb::object_store::throttle::{ThrottleConfig, ThrottledStore};
        let store = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: Duration::from_millis(100),
                ..Default::default()
            },
        );
        let mut samples = Vec::new();
        let result = measure(&store, Duration::from_millis(10), |sample| {
            samples.push(sample);
            Ok(())
        })
        .await;
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("initialization timed out"));
        assert!(samples.is_empty());
    }

    #[test]
    fn rejects_stale_or_wrong_observations() {
        assert!(check_observed(b"1", b"value-1", 1).is_ok());
        assert!(check_observed(b"0", b"value-1", 1).is_err());
        assert!(check_observed(b"1", b"value-0", 1).is_err());
    }
}
