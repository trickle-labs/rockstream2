use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode};
use slatedb::{Db, WriteBatch};
use std::{error::Error, sync::Arc};

async fn clone_value(
    store: Arc<dyn ObjectStore>,
    checkpoint: uuid::Uuid,
    target: &str,
    increment: u32,
) -> Result<u32, Box<dyn Error>> {
    slatedb::admin::AdminBuilder::new(target, store.clone())
        .build()
        .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
            "exact-parent/index",
            checkpoint,
        ))
        .build()
        .await?;
    let recovered = Db::open(target, store.clone()).await?;
    assert_eq!(
        recovered.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"1".as_slice())
    );
    let base = recovered
        .get(b"value")
        .await?
        .ok_or("missing checkpoint value")?;
    let base: u32 = std::str::from_utf8(&base)?.parse()?;
    let value = base.checked_add(increment).ok_or("recovery sum overflow")?;
    let mut batch = WriteBatch::new();
    batch.put(b"value", value.to_string());
    batch.put(b"_meta/applied_cut", b"2");
    recovered.write(batch).await?.await_durable().await?;
    recovered.close().await?;
    let reopened = Db::open(target, store).await?;
    assert_eq!(
        reopened.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"2".as_slice())
    );
    assert_eq!(
        reopened.get(b"value").await?.as_deref(),
        Some(value.to_string().as_bytes())
    );
    reopened.close().await?;
    Ok(value)
}

pub(crate) async fn verify(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    let index = Db::open("exact-parent/index", store.clone()).await?;
    let mut first = WriteBatch::new();
    first.put(b"value", b"10");
    first.put(b"_meta/applied_cut", b"1");
    index.write(first).await?.await_durable().await?;
    let checkpoint = index
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await?;
    let mut orphaned = WriteBatch::new();
    orphaned.put(b"value", b"100");
    orphaned.put(b"_meta/applied_cut", b"1");
    index.write(orphaned).await?.await_durable().await?;
    let orphan = index
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await?;
    index.close().await?;

    let root = Path::from("exact-parent/root");
    let old = store
        .put_opts(
            &root,
            format!("1:1:{}:none", checkpoint.id).into(),
            PutMode::Create.into(),
        )
        .await?;
    store
        .put_opts(
            &Path::from("exact-parent/owner-1/delta-2"),
            "3".into(),
            PutMode::Create.into(),
        )
        .await?;
    let owner2 = store
        .put_opts(
            &root,
            format!("2:1:{}:none", checkpoint.id).into(),
            PutMode::Update(old.clone().into()).into(),
        )
        .await?;
    store
        .put_opts(
            &Path::from("exact-parent/owner-2/delta-2"),
            "5".into(),
            PutMode::Create.into(),
        )
        .await?;
    assert!(matches!(
        store
            .put_opts(
                &root,
                format!("1:2:{}:owner-1/delta-2", checkpoint.id).into(),
                PutMode::Update(old.clone().into()).into()
            )
            .await,
        Err(slatedb::object_store::Error::Precondition { .. })
    ));
    let current = store
        .put_opts(
            &root,
            format!("2:2:{}:owner-2/delta-2", checkpoint.id).into(),
            PutMode::Update(owner2.into()).into(),
        )
        .await?;
    assert!(matches!(
        store
            .put_opts(
                &root,
                format!("1:2:{}:owner-1/delta-2", checkpoint.id).into(),
                PutMode::Update(old.into()).into()
            )
            .await,
        Err(slatedb::object_store::Error::Precondition { .. })
    ));
    let observed = store.get(&root).await?;
    assert_eq!(observed.meta.e_tag, current.e_tag);
    assert_eq!(observed.meta.version, current.version);
    let bytes = observed.bytes().await?;
    let fields: Vec<_> = std::str::from_utf8(&bytes)?.split(':').collect();
    if fields.len() != 4 || fields[0] != "2" || fields[1] != "2" || fields[3] != "owner-2/delta-2" {
        return Err("unexpected recovered root".into());
    }
    let registered = uuid::Uuid::parse_str(fields[2])?;
    let data = store
        .get(&Path::from(format!("exact-parent/{}", fields[3])))
        .await?
        .bytes()
        .await?;
    let increment: u32 = std::str::from_utf8(&data)?.parse()?;
    assert_eq!(
        clone_value(
            store.clone(),
            registered,
            "exact-parent/recovered",
            increment
        )
        .await?,
        15
    );

    // These clones demonstrate that choosing an unregistered parent or stale delta changes the answer.
    assert_eq!(
        clone_value(
            store.clone(),
            orphan.id,
            "exact-parent/wrong-checkpoint",
            increment
        )
        .await?,
        105
    );
    let stale = store
        .get(&Path::from("exact-parent/owner-1/delta-2"))
        .await?
        .bytes()
        .await?;
    let stale: u32 = std::str::from_utf8(&stale)?.parse()?;
    assert_eq!(
        clone_value(store, registered, "exact-parent/wrong-delta", stale).await?,
        13
    );
    Ok(())
}

pub async fn run(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    verify(store).await?;
    println!("EXACT-PARENT");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn recovers_only_current_owner_parent_and_delta() {
        verify(Arc::new(InMemory::new())).await.unwrap();
    }
}
