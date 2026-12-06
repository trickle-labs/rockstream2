//! A deliberately small, opt-in Azure restart probe.
#[path = "../azure_target.rs"]
mod azure_target;
#[path = "../blob_batch.rs"]
mod blob_batch;
#[allow(dead_code)] // The single-phase smoke does not use worker deadlines or control reserves.
#[path = "../dispatch_cap.rs"]
mod dispatch_cap;
#[allow(dead_code)] // This smoke uses only the shared HTTP request counters.
#[path = "../http_metrics.rs"]
mod http_metrics;
#[cfg(test)]
#[path = "../mutation_journal.rs"]
mod mutation_journal;
#[cfg(test)]
pub use mutation_journal::{JournalConnector, MutationJournal};

use futures_util::TryStreamExt;
use slatedb::object_store::{
    azure::MicrosoftAzureBuilder,
    client::{HttpConnector, ReqwestConnector},
    path::Path,
    ObjectStore, ObjectStoreExt,
};
use slatedb::Db;
use std::{error::Error, sync::Arc};

const KEY: &[u8] = b"recovery-key";
const VALUE: &[u8] = b"rockstream-g02-durable-value";
const MAX_OBJECTS: usize = 1000;
const MAX_ATTEMPTS: u64 = 256;
const MAX_REQUEST_BODY_BYTES: u64 = 262_144;
const MAX_RESPONSE_BYTES_PER_ATTEMPT: usize = 65_536;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

async fn verify_empty(store: &dyn ObjectStore, root: &str) -> Result<()> {
    if store
        .list(Some(&Path::from(format!("{root}/"))))
        .try_next()
        .await?
        .is_some()
    {
        return Err("objects remain under the test prefix".into());
    }
    Ok(())
}

async fn phase(store: Arc<dyn ObjectStore>, root: &str, operation: &str) -> Result<()> {
    match operation {
        "write" => {
            verify_empty(store.as_ref(), root).await?;
            let db = Db::open(root, store).await?;
            db.put(KEY, VALUE).await?;
            db.flush().await?;
            db.close().await?;
        }
        "read" => {
            let db = Db::open(root, store).await?;
            if db.get(KEY).await?.as_deref() != Some(VALUE) {
                return Err("recovered value differs".into());
            }
            db.close().await?;
        }
        "cleanup" => {
            let prefix = Path::from(format!("{root}/"));
            let mut objects = store.list(Some(&prefix));
            let mut paths = Vec::new();
            while let Some(object) = objects.try_next().await? {
                if paths.len() == MAX_OBJECTS {
                    return Err("cleanup object limit exceeded".into());
                }
                if !object.location.as_ref().starts_with(&format!("{root}/")) {
                    return Err("cleanup returned a path outside the test prefix".into());
                }
                paths.push(object.location);
            }
            for path in paths {
                store.delete(&path).await?;
            }
            verify_empty(store.as_ref(), root).await?;
        }
        _ => return Err("invalid phase".into()),
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    if run().await.is_err() {
        eprintln!("Azure recovery phase failed; inspect the dedicated test prefix before cleanup");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let operation = args.next().ok_or("missing phase")?;
    let id = args.next().ok_or("missing run UUID")?;
    if args.next().is_some() {
        return Err("unexpected arguments".into());
    }
    let uuid = uuid::Uuid::parse_str(&id)?;
    if uuid.get_version_num() != 4 || uuid.to_string() != id {
        return Err("invalid run UUID".into());
    }
    let account = std::env::var("AZURE_STORAGE_ACCOUNT")?;
    let container = std::env::var("AZURE_STORAGE_CONTAINER")?;
    if !azure_target::is_authorized(&account, &container) {
        return Err("Azure recovery smoke is restricted to the authorized test target".into());
    }
    let metrics = Arc::new(http_metrics::HttpMetrics::default());
    let transport: Arc<dyn HttpConnector> = Arc::new(ReqwestConnector::default());
    let counted: Arc<dyn HttpConnector> = Arc::new(http_metrics::CountingConnector {
        inner: transport,
        metrics: metrics.clone(),
    });
    let capped: Arc<dyn HttpConnector> = Arc::new(dispatch_cap::CappedConnector {
        inner: counted,
        budget: Arc::new(dispatch_cap::DispatchBudget::new(
            MAX_ATTEMPTS,
            MAX_REQUEST_BODY_BYTES,
            MAX_RESPONSE_BYTES_PER_ATTEMPT,
        )),
    });
    let connector = http_metrics::BatchResponseValidationConnector {
        inner: capped,
        metrics: metrics.clone(),
    };
    let builder = MicrosoftAzureBuilder::new()
        .with_account(account)
        .with_container_name(container)
        .with_http_connector(connector)
        .with_bearer_token_authorization(std::env::var("AZURE_STORAGE_BEARER_TOKEN")?);
    let store = builder.build()?;
    let root = format!("rockstream-g02-smoke-{id}");
    let result = phase(Arc::new(store), &root, &operation).await;
    metrics.report(result.is_ok());
    result?;
    println!("{operation}: passed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;
    #[tokio::test]
    async fn durable_value_is_reopened_and_only_its_prefix_is_removed() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = "rockstream-g02-smoke-a";
        store
            .put(&Path::from("other/keep"), "keep".into())
            .await
            .unwrap();
        store
            .put(
                &Path::from("rockstream-g02-smoke-a-other/keep"),
                "keep".into(),
            )
            .await
            .unwrap();
        phase(store.clone(), root, "write").await.unwrap();
        phase(store.clone(), root, "read").await.unwrap();
        assert!(verify_empty(store.as_ref(), root).await.is_err());
        phase(store.clone(), root, "cleanup").await.unwrap();
        verify_empty(store.as_ref(), root).await.unwrap();
        assert!(store
            .list(Some(&Path::from(root)))
            .try_next()
            .await
            .unwrap()
            .is_none());
        assert!(store.get(&Path::from("other/keep")).await.is_ok());
        assert!(store
            .get(&Path::from("rockstream-g02-smoke-a-other/keep"))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn write_refuses_a_nonempty_run_prefix_without_changing_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = "rockstream-g02-smoke-existing";
        let existing = Path::from(format!("{root}/keep"));
        store.put(&existing, "keep".into()).await.unwrap();

        assert!(phase(store.clone(), root, "write").await.is_err());
        assert_eq!(
            store
                .get(&existing)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"keep"
        );
    }
}
