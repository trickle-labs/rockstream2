//! Run the fixed metadata diagnostics inside one admitted Azure worker.
use crate::{
    freshness,
    http_metrics::{ClassSnapshot, HttpMetrics},
    metadata_response_loss::{self, MetadataFault},
    serialized,
};
use slatedb::object_store::{path::Path, Error, ObjectStore, ObjectStoreExt, PutMode};
use std::{error::Error as StdError, sync::Arc, time::Instant};

async fn duplicate_create(store: &dyn ObjectStore) -> Result<(), Box<dyn StdError>> {
    let key = Path::from("conditional-create/root");
    let started = Instant::now();
    let created = store
        .put_opts(&key, "first".into(), PutMode::Create.into())
        .await?;
    let create_us = started.elapsed().as_micros();
    let expected = created.e_tag.ok_or("initial create has no ETag")?;
    let started = Instant::now();
    if !matches!(
        store
            .put_opts(&key, "other".into(), PutMode::Create.into())
            .await,
        Err(Error::AlreadyExists { .. })
    ) {
        return Err("duplicate create did not return AlreadyExists".into());
    }
    let duplicate_us = started.elapsed().as_micros();
    let started = Instant::now();
    let observed = store.get(&key).await?;
    if observed.meta.e_tag.as_deref() != Some(expected.as_str())
        || observed.bytes().await?.as_ref() != b"first"
    {
        return Err("duplicate create changed the current root".into());
    }
    println!(
        "AZURE-CONDITIONAL-CREATE result=preserved create_us={create_us} duplicate_us={duplicate_us} read_us={}",
        started.elapsed().as_micros()
    );
    Ok(())
}

pub(crate) async fn run(
    store: Arc<dyn ObjectStore>,
    fault: &MetadataFault,
    metrics: &HttpMetrics,
) -> Result<(), Box<dyn StdError>> {
    let result = run_inner(store, fault, metrics).await;
    metrics.report(result.is_ok());
    result
}

async fn run_inner(
    store: Arc<dyn ObjectStore>,
    fault: &MetadataFault,
    metrics: &HttpMetrics,
) -> Result<(), Box<dyn StdError>> {
    duplicate_create(store.as_ref()).await?;
    serialized::run(store.clone(), metrics).await?;
    // Run the isolated response-loss controls before freshness can stop the suite.
    metadata_response_loss::run(store.clone(), fault, metrics).await?;
    freshness::run(store.as_ref()).await?;

    let [get, head, list, put, delete, copy, block, blocklist, other] = metrics.class_snapshot();
    if [head, list, delete, copy, block, blocklist, other]
        .into_iter()
        .any(|class| class != ClassSnapshot::default())
    {
        return Err("metadata suite used an unexpected HTTP operation".into());
    }
    println!(
        "AZURE-METADATA-SUITE get_attempts={} get_successes={} get_consumed_bytes={} put_attempts={} put_successes={} put_rejections={} put_declared_bytes={}",
        get.attempts,
        get.responses_2xx,
        get.response_consumed_bytes,
        put.attempts,
        put.responses_2xx,
        put.responses_4xx,
        put.request_bytes
    );
    Ok(())
}
