use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode};
use std::{
    error::Error,
    sync::{mpsc, Arc},
    thread,
};

fn decode(root: &[u8]) -> Result<(u8, u8, u8), Box<dyn Error>> {
    let text = std::str::from_utf8(root)?;
    let fields: Vec<_> = text.split(':').collect();
    if fields.len() != 3 {
        return Err("invalid outcome root".into());
    }
    let head = fields[0].parse::<u8>()?;
    let a = fields[1].parse::<u8>()?;
    let b = fields[2].parse::<u8>()?;
    if a > head || b > head || (a != 0 && a == b) {
        return Err("invalid outcomes".into());
    }
    Ok((head, a, b))
}

pub(crate) fn outcome(root: &[u8], operation: &str) -> Result<Option<u8>, Box<dyn Error>> {
    let (_, a, b) = decode(root)?;
    Ok(match operation {
        "a" if a != 0 => Some(a),
        "b" if b != 0 => Some(b),
        _ => None,
    })
}

pub(crate) async fn advance_b(store: &dyn ObjectStore, path: &Path) -> Result<(), Box<dyn Error>> {
    let observed = store.get(path).await?;
    let update = slatedb::object_store::UpdateVersion {
        e_tag: observed.meta.e_tag.clone(),
        version: observed.meta.version.clone(),
    };
    let (head, a, b) = decode(&observed.bytes().await?)?;
    if b != 0 {
        return Err("operation b already recorded".into());
    }
    let next = head.checked_add(1).ok_or("head overflow")?;
    store
        .put_opts(
            path,
            format!("{next}:{a}:{next}").into(),
            PutMode::Update(update).into(),
        )
        .await?;
    Ok(())
}

async fn lost_response(store: &dyn ObjectStore) -> Result<(), Box<dyn Error>> {
    let path = Path::from("group/lost-response-root");
    let initial = store
        .put_opts(&path, "0:0:0".into(), PutMode::Create.into())
        .await?;

    // Discard the successful result as if its response were lost in transit.
    store
        .put_opts(
            &path,
            "1:1:0".into(),
            PutMode::Update(initial.clone().into()).into(),
        )
        .await?;
    advance_b(store, &path).await?;

    let retry = store
        .put_opts(
            &path,
            "1:1:0".into(),
            PutMode::Update(initial.into()).into(),
        )
        .await;
    assert!(matches!(
        retry,
        Err(slatedb::object_store::Error::Precondition { .. })
    ));
    let latest = store.get(&path).await?.bytes().await?;
    assert_eq!(outcome(&latest, "a")?, Some(1));
    assert_eq!(outcome(&latest, "b")?, Some(2));
    assert_eq!(outcome(&latest, "unknown")?, None);
    // A competing advance can also cause a conflict without a recorded outcome.
    let missing = Path::from("group/missing-response-root");
    let initial = store
        .put_opts(&missing, "0:0:0".into(), PutMode::Create.into())
        .await?;
    advance_b(store, &missing).await?;
    assert!(matches!(
        store
            .put_opts(
                &missing,
                "1:1:0".into(),
                PutMode::Update(initial.into()).into()
            )
            .await,
        Err(slatedb::object_store::Error::Precondition { .. })
    ));
    let latest = store.get(&missing).await?.bytes().await?;
    assert_eq!(outcome(&latest, "a")?, None);
    assert_eq!(outcome(&latest, "b")?, Some(1));
    Ok(())
}

pub async fn run(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    let path = Path::from("group/root");
    let initial = store
        .put_opts(&path, "0:0:0".into(), PutMode::Create.into())
        .await?;
    let (tx, rx) = mpsc::sync_channel(2);
    let workers: Vec<_> = ["a", "b"]
        .into_iter()
        .map(|id| {
            let tx = tx.clone();
            thread::spawn(move || tx.send(id).expect("queue receiver lost"))
        })
        .collect();
    drop(tx);
    for worker in workers {
        worker.join().map_err(|_| "queue worker panicked")?;
    }
    let pending: Vec<_> = rx.into_iter().collect();
    assert_eq!(pending.len(), 2);
    let mut head = 0u8;
    let mut outcomes = [0u8; 2];
    for id in pending {
        let slot = match id {
            "a" => 0,
            "b" => 1,
            _ => return Err("unknown operation".into()),
        };
        assert_eq!(outcomes[slot], 0);
        head = head.checked_add(1).ok_or("head overflow")?;
        outcomes[slot] = head;
    }
    let version = store
        .put_opts(
            &path,
            format!("{head}:{}:{}", outcomes[0], outcomes[1]).into(),
            PutMode::Update(initial.clone().into()).into(),
        )
        .await?;
    let batched = store.get(&path).await?.bytes().await?;
    assert_eq!(
        std::str::from_utf8(&batched)?,
        format!("2:{}:{}", outcomes[0], outcomes[1])
    );
    assert!(matches!(
        store
            .put_opts(
                &path,
                "invalid".into(),
                PutMode::Update(initial.into()).into()
            )
            .await,
        Err(slatedb::object_store::Error::Precondition { .. })
    ));
    store
        .put_opts(
            &path,
            format!("3:{}:{}", outcomes[0], outcomes[1]).into(),
            PutMode::Update(version.into()).into(),
        )
        .await?;
    let later = store.get(&path).await?.bytes().await?;
    let later = std::str::from_utf8(&later)?;
    let fields: Vec<_> = later.split(':').collect();
    assert_eq!(fields[0], "3");
    assert_eq!(fields[1].parse::<u8>()?, outcomes[0]);
    assert_eq!(fields[2].parse::<u8>()?, outcomes[1]);
    assert_ne!(outcomes[0], outcomes[1]);
    assert!([1, 2].contains(&outcomes[0]) && [1, 2].contains(&outcomes[1]));
    lost_response(store.as_ref()).await?;
    println!("GROUP-COMMIT");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{advance_b, lost_response, outcome};
    use slatedb::object_store::{
        memory::InMemory, path::Path, ObjectStore, ObjectStoreExt, PutMode,
    };

    #[test]
    fn reconciles_only_valid_recorded_outcomes() {
        assert_eq!(outcome(b"2:1:2", "a").unwrap(), Some(1));
        assert_eq!(outcome(b"2:1:2", "b").unwrap(), Some(2));
        assert_eq!(outcome(b"2:0:2", "a").unwrap(), None);
        assert_eq!(outcome(b"2:1:2", "unknown").unwrap(), None);
        for malformed in ["2:1", "2:1:2:3", "2:3:0", "2:1:1", "x:1:2"] {
            assert!(outcome(malformed.as_bytes(), "a").is_err());
        }
    }

    #[tokio::test]
    async fn reconciles_after_discarded_response_and_later_root() {
        lost_response(&InMemory::new()).await.unwrap();
    }

    #[tokio::test]
    async fn advance_preserves_observed_outcome() {
        let store = InMemory::new();
        let path = Path::from("root");
        store
            .put_opts(&path, "7:3:0".into(), PutMode::Create.into())
            .await
            .unwrap();
        advance_b(&store, &path).await.unwrap();
        let root = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(root.as_ref(), b"8:3:8");
    }
}
