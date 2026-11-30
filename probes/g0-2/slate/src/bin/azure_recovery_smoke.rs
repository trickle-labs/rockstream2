//! A deliberately small, opt-in Azure restart probe.
use futures_util::TryStreamExt;
use slatedb::object_store::{
    azure::MicrosoftAzureBuilder, path::Path, ObjectStore, ObjectStoreExt,
};
use slatedb::Db;
use std::{error::Error, sync::Arc};

const KEY: &[u8] = b"recovery-key";
const VALUE: &[u8] = b"rockstream-g02-durable-value";
const MAX_OBJECTS: usize = 1000;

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
    let builder = MicrosoftAzureBuilder::new()
        .with_account(account)
        .with_container_name(container);
    let builder = match std::env::var("AZURE_STORAGE_ACCESS_KEY_FILE") {
        Ok(path) => builder.with_access_key(std::fs::read_to_string(path)?.trim().to_owned()),
        Err(_) => {
            builder.with_bearer_token_authorization(std::env::var("AZURE_STORAGE_BEARER_TOKEN")?)
        }
    };
    let store = builder.build()?;
    let root = format!("rockstream-g02-smoke-{id}");
    phase(Arc::new(store), &root, &operation).await?;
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
}
