use crate::count::{CountingStore, Counts};
use futures_util::future::join_all;
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use std::{
    error::Error,
    sync::{atomic::Ordering, Arc},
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

async fn exercise(inner: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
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
    let results =
        join_all((0..OPERATIONS).map(|id| submit(&store, &path, id, Vec::new(), initial.clone())))
            .await;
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
    println!(
        "SERIALIZED-CAS operations={OPERATIONS} attempts={} list_calls=0",
        puts_before - 1
    );
    Ok(())
}

pub async fn run(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    exercise(store).await
}

#[cfg(test)]
mod tests {
    use super::{decode, exercise};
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
        exercise(Arc::new(InMemory::new())).await.unwrap();
    }
}
