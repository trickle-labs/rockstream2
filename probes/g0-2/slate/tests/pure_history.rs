//! Independent pure-SlateDB history diagnostic. Not a layout qualification.

use slatedb::{
    object_store::{
        memory::InMemory, path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion,
    },
    Db, WriteBatch,
};
use std::{collections::BTreeMap, error::Error, sync::Arc};

type Rows = BTreeMap<String, String>;

fn fixture() -> Result<BTreeMap<u8, Rows>, Box<dyn Error>> {
    let mut cuts = BTreeMap::<u8, Rows>::new();
    for line in include_str!("../../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let parts: Vec<_> = line.split(',').collect();
        let cut = parts[0].parse()?;
        cuts.entry(cut)
            .or_default()
            .insert(parts[1].to_owned(), format!("{},{}", parts[2], parts[3]));
    }
    // W1-G's fourth cut is Q(empty), which has no rows in the fixture.
    cuts.insert(4, Rows::new());
    Ok(cuts)
}

async fn stage(db: &Db, attempt: &str, rows: &Rows) -> Result<(), Box<dyn Error>> {
    let mut batch = WriteBatch::new();
    for region in ["North", "South"] {
        batch.put(
            format!("attempt/{attempt}/{region}"),
            rows.get(region).map(String::as_str).unwrap_or("-"),
        );
    }
    db.write(batch).await?.await_durable().await?;
    Ok(())
}

fn root_body(attempts: &[&str]) -> String {
    format!("{}:{}", attempts.len(), attempts.join(","))
}

async fn read_cut(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    cut: usize,
) -> Result<Rows, Box<dyn Error>> {
    let body = store
        .get(&Path::from("pure-history/root"))
        .await?
        .bytes()
        .await?;
    let (upper, attempts) = std::str::from_utf8(&body)?
        .split_once(':')
        .ok_or("invalid history root")?;
    let upper: usize = upper.parse()?;
    let attempts: Vec<_> = attempts.split(',').collect();
    if upper == 0 || upper > 4 || attempts.len() != upper || cut == 0 || cut > upper {
        return Err("invalid or unretained history cut".into());
    }
    let mut rows = Rows::new();
    for region in ["North", "South"] {
        let value = db
            .get(format!("attempt/{}/{region}", attempts[cut - 1]))
            .await?
            .ok_or("missing published history row")?;
        if value.as_ref() != b"-" {
            rows.insert(region.to_owned(), std::str::from_utf8(&value)?.to_owned());
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn pure_history_has_its_own_root_and_retained_cuts_after_reopen() -> Result<(), Box<dyn Error>>
{
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut db = Db::open("pure-history/index", store.clone()).await?;
    let expected = fixture()?;
    let mut attempts = Vec::new();
    let mut root_version: Option<UpdateVersion> = None;
    let mut stale_version = None;
    let root = Path::from("pure-history/root");
    for cut in 1_u8..=4 {
        if cut == 3 {
            let poison = Rows::from([("South".to_owned(), "999,999".to_owned())]);
            stage(&db, "stale-attempt", &poison).await?;
            let stale_root = root_body(&["attempt-1", "attempt-2", "stale-attempt"]);
            let stale = store
                .put_opts(
                    &root,
                    stale_root.into(),
                    PutMode::Update(stale_version.take().ok_or("missing stale version")?).into(),
                )
                .await;
            assert!(matches!(
                stale,
                Err(slatedb::object_store::Error::Precondition { .. })
            ));
            db.close().await?;
            db = Db::open("pure-history/index", store.clone()).await?;
            assert_eq!(read_cut(&db, &store, 2).await?, expected[&2]);
            assert!(read_cut(&db, &store, 3).await.is_err());
        }
        let attempt = match cut {
            1 => "attempt-1",
            2 => "attempt-2",
            3 => "attempt-3",
            4 => "attempt-4",
            _ => unreachable!(),
        };
        stage(
            &db,
            attempt,
            expected.get(&cut).ok_or("missing fixture cut")?,
        )
        .await?;
        if cut == 3 {
            assert!(read_cut(&db, &store, 3).await.is_err());
        }
        attempts.push(attempt);
        let mode = root_version.take().map_or(PutMode::Create, PutMode::Update);
        let version = store
            .put_opts(&root, root_body(&attempts).into(), mode.into())
            .await?;
        root_version = Some(version.into());
        if cut == 1 {
            stale_version = root_version.clone();
        }
        assert_eq!(read_cut(&db, &store, cut.into()).await?, expected[&cut]);
    }
    db.close().await?;

    let db = Db::open("pure-history/index", store.clone()).await?;
    for cut in 1_u8..=4 {
        assert_eq!(read_cut(&db, &store, cut.into()).await?, expected[&cut]);
    }
    assert_eq!(
        read_cut(&db, &store, 2)
            .await?
            .get("South")
            .map(String::as_str),
        Some("3,3900")
    );
    assert!(read_cut(&db, &store, 4).await?.is_empty());
    assert!(read_cut(&db, &store, 5).await.is_err());
    let mut corrupt = WriteBatch::new();
    corrupt.delete("attempt/attempt-2/South");
    db.write(corrupt).await?.await_durable().await?;
    assert!(read_cut(&db, &store, 2)
        .await
        .unwrap_err()
        .to_string()
        .contains("missing published history row"));
    db.close().await?;
    Ok(())
}
