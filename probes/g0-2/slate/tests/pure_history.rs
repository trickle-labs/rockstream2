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

fn transaction_results(input: &str) -> Result<BTreeMap<u8, Rows>, Box<dyn Error>> {
    let mut epochs = BTreeMap::<u8, Vec<&str>>::new();
    for line in input
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let epoch = line.split(',').next().ok_or("missing epoch")?.parse()?;
        epochs.entry(epoch).or_default().push(line);
    }
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let mut cuts = BTreeMap::new();
    for (epoch, lines) in epochs {
        if usize::from(epoch) != cuts.len() || epoch >= 4 {
            return Err("invalid W1-G epoch sequence".into());
        }
        for line in lines {
            let fields: Vec<_> = line.split(',').collect();
            if fields.len() != 6 {
                return Err("invalid W1-G transaction".into());
            }
            let id = fields[3].parse::<i64>()?;
            match (fields[1], fields[2]) {
                ("customer", "1") => {
                    if customers.insert(id, fields[4].to_owned()).is_some() {
                        return Err("duplicate customer".into());
                    }
                }
                ("customer", "-1") => {
                    if customers.remove(&id).as_deref() != Some(fields[4]) {
                        return Err("customer preimage mismatch".into());
                    }
                }
                ("order", "1") => {
                    if orders
                        .insert(id, (fields[4].parse()?, fields[5].parse()?))
                        .is_some()
                    {
                        return Err("duplicate order".into());
                    }
                }
                ("order", "-1") => {
                    if orders.remove(&id) != Some((fields[4].parse()?, fields[5].parse()?)) {
                        return Err("order preimage mismatch".into());
                    }
                }
                _ => return Err("invalid W1-G relation or weight".into()),
            }
        }
        let rows = w1g_oracle::evaluate(&customers, &orders)
            .into_iter()
            .map(|(region, (count, sum))| (region, format!("{count},{sum}")))
            .collect();
        cuts.insert(epoch + 1, rows);
    }
    if cuts.len() != 4 {
        return Err("missing W1-G epoch".into());
    }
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
    exercise_pure_history(include_str!("../../../../fixtures/w1g/transactions.csv")).await
}

async fn exercise_pure_history(transactions: &str) -> Result<(), Box<dyn Error>> {
    let expected = fixture()?;
    let generated = transaction_results(transactions)?;
    if generated != expected {
        return Err("complete generated W1-G rows differ from frozen results".into());
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut db = Db::open("pure-history/index", store.clone()).await?;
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
            generated.get(&cut).ok_or("missing generated cut")?,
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

#[tokio::test]
async fn unexpected_generated_region_is_rejected_before_staging() -> Result<(), Box<dyn Error>> {
    let original = include_str!("../../../../fixtures/w1g/transactions.csv");
    let anchor = "0,customer,1,2,South,\n";
    if original.matches(anchor).count() != 1 {
        return Err("W1-G extra-region mutation target not found exactly once".into());
    }
    let changed = original.replacen(
        anchor,
        "0,customer,1,2,South,\n0,customer,1,3,East,\n0,order,1,105,3,42\n",
        1,
    );
    let generated = transaction_results(&changed)?;
    assert_eq!(generated[&1].get("East").map(String::as_str), Some("1,42"));
    assert!(exercise_pure_history(&changed)
        .await
        .unwrap_err()
        .to_string()
        .contains("complete generated W1-G rows differ from frozen results"));
    Ok(())
}

#[test]
fn changed_valid_transaction_changes_generated_rows_against_frozen_oracle(
) -> Result<(), Box<dyn Error>> {
    let transactions = include_str!("../../../../fixtures/w1g/transactions.csv");
    if transactions.matches("0,order,1,101,1,1000").count() != 1
        || transactions.matches("2,order,-1,101,1,1000").count() != 1
    {
        return Err("W1-G mutation target not found exactly once".into());
    }
    let changed = transactions
        .replace("0,order,1,101,1,1000", "0,order,1,101,1,1001")
        .replace("2,order,-1,101,1,1000", "2,order,-1,101,1,1001");
    let generated = transaction_results(&changed)?;
    let expected = fixture()?;
    assert_eq!(
        generated[&1].get("North").map(String::as_str),
        Some("2,3001")
    );
    assert_ne!(generated[&1], expected[&1]);
    assert_eq!(generated[&3], expected[&3]);
    Ok(())
}

#[test]
fn invalid_or_incomplete_transactions_are_rejected() {
    let transactions = include_str!("../../../../fixtures/w1g/transactions.csv");
    let bad_preimage = transactions.replacen("2,order,-1,101,1,1000", "2,order,-1,101,1,999", 1);
    assert!(transaction_results(&bad_preimage)
        .unwrap_err()
        .to_string()
        .contains("preimage mismatch"));
    let missing_last_epoch = transactions
        .lines()
        .filter(|line| !line.starts_with("3,"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(transaction_results(&missing_last_epoch)
        .unwrap_err()
        .to_string()
        .contains("missing W1-G epoch"));
}
