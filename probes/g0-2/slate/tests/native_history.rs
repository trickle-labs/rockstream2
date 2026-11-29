//! Native in-process snapshots only; this does not prove crash or cold recovery.

use slatedb::{object_store::memory::InMemory, Db, WriteBatch};
use std::{collections::BTreeMap, error::Error, sync::Arc};

#[tokio::test]
async fn w1g_native_snapshots_retain_published_cuts() -> Result<(), Box<dyn Error>> {
    let db = Db::open("w1g-native-history", Arc::new(InMemory::new())).await?;
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let mut cuts = Vec::new();
    let fixture = include_str!("../../../../fixtures/w1g/transactions.csv");
    let mut epochs = BTreeMap::<u8, Vec<&str>>::new();
    for line in fixture
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let epoch = line.split(',').next().ok_or("missing epoch")?.parse()?;
        epochs.entry(epoch).or_default().push(line);
    }
    for (epoch, lines) in epochs {
        for line in lines {
            let f: Vec<_> = line.split(',').collect();
            let id = f[3].parse::<i64>()?;
            match (f[1], f[2]) {
                ("customer", "1") => assert!(customers.insert(id, f[4].to_owned()).is_none()),
                ("customer", "-1") => assert_eq!(customers.remove(&id).as_deref(), Some(f[4])),
                ("order", "1") => {
                    assert!(orders.insert(id, (f[4].parse()?, f[5].parse()?)).is_none())
                }
                ("order", "-1") => {
                    assert_eq!(orders.remove(&id), Some((f[4].parse()?, f[5].parse()?)))
                }
                _ => return Err("invalid W1-G transaction".into()),
            }
        }
        let rows = w1g_oracle::evaluate(&customers, &orders);
        let mut batch = WriteBatch::new();
        for region in ["North", "South"] {
            if let Some((count, sum)) = rows.get(region) {
                batch.put(region, format!("{count},{sum}"));
            } else {
                batch.delete(region);
            }
        }
        db.write(batch).await?.await_durable().await?;
        cuts.push((epoch + 1, db.snapshot().await?));
    }
    assert_eq!(cuts.len(), 4);
    let expected = include_str!("../../../../fixtures/w1g/expected.csv");
    for (cut, snapshot) in &cuts {
        for region in ["North", "South"] {
            let expected_row = expected
                .lines()
                .filter(|line| !line.is_empty() && !line.starts_with('#'))
                .map(|line| line.split(',').collect::<Vec<_>>())
                .find(|f| f[0] == cut.to_string() && f[1] == region)
                .map(|f| format!("{},{}", f[2], f[3]));
            let actual = snapshot.get(region).await?;
            assert_eq!(
                actual.as_deref(),
                expected_row.as_deref().map(str::as_bytes),
                "cut {cut} {region}"
            );
        }
    }
    // Live cut 4 is empty, so substituting a current read for retained cut 2 fails.
    assert!(db.get("South").await?.is_none());
    assert_eq!(
        cuts[1].1.get("South").await?.as_deref(),
        Some(b"3,3900".as_slice())
    );
    drop(cuts);
    db.close().await?;
    Ok(())
}
