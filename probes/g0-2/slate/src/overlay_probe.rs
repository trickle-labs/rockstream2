use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode};
use slatedb::{Db, WriteBatch};
use std::{collections::BTreeMap, error::Error, sync::Arc};

#[derive(Clone)]
struct Delta {
    cut: u8,
    key: &'static str,
    value: &'static str,
}

fn check_admission(
    overlay: &[Delta],
    delta: &Delta,
    count_cap: usize,
    byte_cap: usize,
) -> Result<(), &'static str> {
    let bytes = overlay
        .iter()
        .try_fold(0usize, |sum, entry| {
            sum.checked_add(entry.key.len())?
                .checked_add(entry.value.len())
        })
        .ok_or("overlay overflow")?;
    let bytes = bytes
        .checked_add(delta.key.len())
        .and_then(|v| v.checked_add(delta.value.len()))
        .ok_or("overlay overflow")?;
    if overlay.len() >= count_cap || bytes > byte_cap {
        return Err("overlay cap");
    }
    Ok(())
}

fn admit(
    overlay: &mut Vec<Delta>,
    delta: Delta,
    count_cap: usize,
    byte_cap: usize,
) -> Result<(), &'static str> {
    check_admission(overlay, &delta, count_cap, byte_cap)?;
    overlay.push(delta);
    Ok(())
}

const COUNT_CAP: usize = 2;
const BYTE_CAP: usize = 6;

async fn stage_delta(
    store: &dyn ObjectStore,
    overlay: &[Delta],
    delta: &Delta,
) -> Result<(), Box<dyn Error>> {
    check_admission(overlay, delta, COUNT_CAP, BYTE_CAP)?;
    store
        .put_opts(
            &Path::from(format!("overlay-probe/delta/{}", delta.cut)),
            format!("{}={}", delta.key, delta.value).into(),
            PutMode::Create.into(),
        )
        .await?;
    Ok(())
}

async fn view(
    checkpoint: Option<&Db>,
    overlay: &[Delta],
) -> Result<BTreeMap<String, String>, Box<dyn Error>> {
    let mut result = BTreeMap::new();
    if let Some(db) = checkpoint {
        for key in ["a", "b", "c"] {
            if let Some(value) = db.get(key).await? {
                result.insert(key.to_owned(), std::str::from_utf8(&value)?.to_owned());
            }
        }
    }
    for entry in overlay {
        result.insert(entry.key.to_owned(), entry.value.to_owned());
    }
    Ok(result)
}

fn expected(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| ((*key).into(), (*value).into()))
        .collect()
}

pub(crate) async fn verify(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    let root = Path::from("overlay-probe/root");
    let mut overlay = Vec::new();
    let a = Delta {
        cut: 1,
        key: "a",
        value: "A",
    };
    let b = Delta {
        cut: 2,
        key: "b",
        value: "B",
    };
    let c = Delta {
        cut: 3,
        key: "c",
        value: "C",
    };
    let initial = store
        .put_opts(&root, "0:none".into(), PutMode::Create.into())
        .await?;
    stage_delta(store.as_ref(), &overlay, &a).await?;
    let first = store
        .put_opts(
            &root,
            "1:none".into(),
            PutMode::Update(initial.into()).into(),
        )
        .await?;
    admit(&mut overlay, a, COUNT_CAP, BYTE_CAP)?;

    // One slot is free, but the new entry would exceed the byte cap.
    let wide = Delta {
        value: "12345",
        ..c.clone()
    };
    assert_eq!(
        stage_delta(store.as_ref(), &overlay, &wide)
            .await
            .unwrap_err()
            .to_string(),
        "overlay cap"
    );
    let observed = store.get(&root).await?;
    assert_eq!(observed.meta.e_tag, first.e_tag);
    assert_eq!(observed.meta.version, first.version);
    assert_eq!(observed.bytes().await?.as_ref(), b"1:none");
    assert_eq!(view(None, &overlay).await?, expected(&[("a", "A")]));
    assert!(matches!(
        store.get(&Path::from("overlay-probe/delta/3")).await,
        Err(slatedb::object_store::Error::NotFound { .. })
    ));

    let index = Db::open("overlay-probe/index", store.clone()).await?;
    let mut batch = WriteBatch::new();
    batch.put(b"a", b"A");
    batch.put(b"_meta/applied_cut", b"1");
    index.write(batch).await?.await_durable().await?;
    let checkpoint = index
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await?;
    stage_delta(store.as_ref(), &overlay, &b).await?;
    let second = store
        .put_opts(
            &root,
            "2:none".into(),
            PutMode::Update(first.clone().into()).into(),
        )
        .await?;
    admit(&mut overlay, b, COUNT_CAP, BYTE_CAP)?;
    let published = expected(&[("a", "A"), ("b", "B")]);
    assert_eq!(view(None, &overlay).await?, published);

    // The stale registration must neither free capacity nor change the published root.
    assert!(matches!(
        store
            .put_opts(
                &root,
                format!("2:{}:1", checkpoint.id).into(),
                PutMode::Update(first.into()).into()
            )
            .await,
        Err(slatedb::object_store::Error::Precondition { .. })
    ));
    assert_eq!(store.get(&root).await?.bytes().await?.as_ref(), b"2:none");
    // The third entry fits the remaining bytes, but the count cap is full.
    assert_eq!(
        stage_delta(store.as_ref(), &overlay, &c)
            .await
            .unwrap_err()
            .to_string(),
        "overlay cap"
    );
    let observed = store.get(&root).await?;
    assert_eq!(observed.meta.e_tag, second.e_tag);
    assert_eq!(observed.meta.version, second.version);
    assert_eq!(observed.bytes().await?.as_ref(), b"2:none");
    assert_eq!(view(None, &overlay).await?, published);
    let mut premature = overlay.clone();
    premature.retain(|entry| entry.cut > 1);
    assert_ne!(
        view(None, &premature).await?,
        published,
        "negative control: premature trim loses a committed key"
    );
    assert!(matches!(
        store.get(&Path::from("overlay-probe/delta/3")).await,
        Err(slatedb::object_store::Error::NotFound { .. })
    ));

    let registered_version = store
        .put_opts(
            &root,
            format!("2:{}:1", checkpoint.id).into(),
            PutMode::Update(second.into()).into(),
        )
        .await?;
    let metadata = store.get(&root).await?.bytes().await?;
    let fields: Vec<_> = std::str::from_utf8(&metadata)?.split(':').collect();
    if fields.len() != 3 || fields[0] != "2" || fields[2] != "1" {
        return Err("invalid registered checkpoint metadata".into());
    }
    let registered_checkpoint = uuid::Uuid::parse_str(fields[1])?;
    assert_eq!(registered_checkpoint, checkpoint.id);
    let target = "overlay-probe/registered-checkpoint";
    slatedb::admin::AdminBuilder::new(target, store.clone())
        .build()
        .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
            "overlay-probe/index",
            registered_checkpoint,
        ))
        .build()
        .await?;
    let registered = Db::open(target, store.clone()).await?;
    assert_eq!(
        registered.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"1".as_slice())
    );
    overlay.retain(|entry| entry.cut > 1);
    assert_eq!(view(Some(&registered), &overlay).await?, published);
    assert_ne!(
        view(Some(&registered), &[]).await?,
        published,
        "negative control: over-trimming loses a trailing key"
    );
    stage_delta(store.as_ref(), &overlay, &c).await?;
    store
        .put_opts(
            &root,
            format!("3:{}:1", checkpoint.id).into(),
            PutMode::Update(registered_version.into()).into(),
        )
        .await?;
    admit(&mut overlay, c, COUNT_CAP, BYTE_CAP)?;
    assert_eq!(
        view(Some(&registered), &overlay).await?,
        expected(&[("a", "A"), ("b", "B"), ("c", "C")])
    );
    registered.close().await?;
    index.close().await?;
    Ok(())
}

pub async fn run(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    verify(store).await?;
    println!("OVERLAY-CHECKPOINT");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[test]
    fn count_and_byte_caps_independently_reject_without_mutation() {
        let delta = Delta {
            cut: 1,
            key: "a",
            value: "A",
        };
        let mut by_count = Vec::new();
        assert_eq!(
            admit(&mut by_count, delta.clone(), 0, 100),
            Err("overlay cap")
        );
        assert!(by_count.is_empty());
        let mut by_bytes = Vec::new();
        assert_eq!(
            admit(&mut by_bytes, delta.clone(), 10, 1),
            Err("overlay cap")
        );
        assert!(by_bytes.is_empty());
        admit(&mut by_bytes, delta, 1, 2).unwrap();
        assert_eq!(by_bytes.len(), 1);
    }

    #[tokio::test]
    async fn checkpoint_registration_preserves_overlay_until_cas() {
        verify(Arc::new(InMemory::new())).await.unwrap();
    }
}
