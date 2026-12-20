//! WF-10's paired order projections and single commit boundary, using the
//! bound W1-G engine for sales. Only the current indexed images survive.
use super::{Change, Row, Tx};
use rock_core::{
    Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::JoinCountEngine;
use rock_meta::RelationSchema;
use rusqlite::{Connection, params};
use std::{collections::BTreeSet, error::Error};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
pub(super) const MAX_ROWS: usize = 256;
pub(super) const SCHEMA: &str = "
CREATE TABLE head(id INTEGER PRIMARY KEY CHECK(id=1), source TEXT NOT NULL,
  cut INTEGER NOT NULL, sequence INTEGER NOT NULL, receipt TEXT NOT NULL,
  orders_cut INTEGER NOT NULL, failed INTEGER) STRICT;
CREATE TABLE customers(id INTEGER PRIMARY KEY, region TEXT NOT NULL) STRICT;
CREATE TABLE orders(id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, cents INTEGER NOT NULL) STRICT;
CREATE TABLE sales(region TEXT PRIMARY KEY, n INTEGER NOT NULL, cents TEXT NOT NULL) STRICT;
CREATE TABLE paired(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL, narrow INTEGER NOT NULL) STRICT;
";

pub(super) struct Engine<'a> {
    pub sales: JoinCountEngine<'a>,
    pub schemas: [RelationSchema; 2],
}

fn amount(cents: i64) -> Result<Decimal> {
    let ty = DecimalType::new(18, 2).map_err(|_| "amount type")?;
    Ok(Decimal::new(ty, cents.into()).map_err(|_| "amount overflow")?)
}

// Relation frames affect wire byte counts across reconnects, never identity.
fn receipt(tx: &Tx) -> Result<String> {
    Ok(serde_json::to_string(&(tx.lsn, tx.xid, &tx.changes))?)
}

pub(super) fn boundary(db: &Connection) -> Result<(String, u64)> {
    let (id,cut,seq,body):(String,u64,u64,String)=db.query_row(
        "SELECT source,cut,sequence,receipt FROM head WHERE id=1 AND cut>0 AND sequence>0 AND length(CAST(receipt AS BLOB)) BETWEEN 1 AND 32768",
        [], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    let (pos, xid, changes): (u64, u32, Vec<Change>) = serde_json::from_str(&body)?;
    if pos != cut
        || changes.len() > 32
        || (seq > 1 && (xid == 0 || changes.is_empty()))
        || changes.iter().any(|c| c.old.is_none() && c.new.is_none())
    {
        return Err("invalid boundary receipt".into());
    }
    Ok((id, cut))
}

type Sale = (String, i64, String);
fn sale(row: &rock_core::Row) -> Result<Sale> {
    let [Value::Text(region), Value::BigInt(n), Value::Numeric(sum)] = row.values() else {
        return Err("unexpected sales shape".into());
    };
    if sum.scale() != 2 || *n <= 0 {
        return Err("invalid sales result".into());
    }
    let cents = sum
        .try_coefficient()
        .and_then(|v| v.to_i128())
        .ok_or("sales sum range")?;
    Ok((region.clone(), *n, cents.to_string()))
}

pub(super) fn sales(db: &Connection) -> Result<Vec<Sale>> {
    Ok(db
        .prepare("SELECT region,n,cents FROM sales ORDER BY region LIMIT 257")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

impl Engine<'_> {
    fn advance(&mut self, changes: &[Change]) -> Result<&[(rock_core::Row, i64)]> {
        let mut customers = vec![];
        let mut orders = vec![];
        for c in changes {
            for (row, weight) in [(&c.old, -1), (&c.new, 1)] {
                let Some(row) = row else { continue };
                let (i, out, values) = match row {
                    Row::C(id, region) if region.len() <= 32 => (
                        0,
                        &mut customers,
                        vec![Value::BigInt(*id), Value::Text(region.clone())],
                    ),
                    Row::O(id, c, n) => (
                        1,
                        &mut orders,
                        vec![
                            Value::BigInt(*id),
                            Value::BigInt(*c),
                            Value::Decimal(amount(*n)?),
                        ],
                    ),
                    _ => return Err("invalid source image".into()),
                };
                out.push((
                    rock_core::Row::new(&self.schemas[i].image, values)
                        .map_err(|_| "source type")?,
                    weight,
                ));
            }
        }
        Ok(self
            .sales
            .apply(self.sales.epoch(), &customers, &orders)
            .map_err(|e| format!("W1-G admission: {e:?}"))?)
    }

    // Cold activation hydrates at most MAX_ROWS current images. No history scan.
    pub fn restore(&mut self, db: &Connection) -> Result<()> {
        // Customers first. Each subsequent order matches at most one customer,
        // so recovery never combines distinct groups into a costlier live batch.
        let mut count = 0;
        for sql in [
            "SELECT id,region FROM customers LIMIT 257",
            "SELECT id,customer,cents FROM orders LIMIT 257",
        ] {
            let mut st = db.prepare(sql)?;
            let mut rows = st.query([])?;
            while let Some(r) = rows.next()? {
                if count >= MAX_ROWS {
                    return Err("source capacity".into());
                }
                let row = if r.as_ref().column_count() == 2 {
                    Row::C(r.get(0)?, r.get(1)?)
                } else {
                    Row::O(r.get(0)?, r.get(1)?, r.get(2)?)
                };
                self.advance(&[Change {
                    old: None,
                    new: Some(row),
                }])?;
                count += 1;
            }
        }
        let mut actual = self
            .sales
            .current_results()
            .map_err(|_| "restoring sales")?
            .iter()
            .map(|(r, w)| {
                if *w != 1 {
                    return Err("invalid sales support".into());
                }
                sale(r)
            })
            .collect::<Result<Vec<_>>>()?;
        actual.sort();
        if actual != sales(db)? {
            return Err("inconsistent sales cut".into());
        }
        let invalid:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM paired WHERE cents<>narrow OR narrow NOT BETWEEN -9999 AND 9999)
            OR (SELECT count(*) FROM paired)>256
            OR (SELECT CASE WHEN failed IS NULL THEN orders_cut<>cut
              OR EXISTS(SELECT id,cents FROM orders EXCEPT SELECT id,cents FROM paired)
              OR EXISTS(SELECT id,cents FROM paired EXCEPT SELECT id,cents FROM orders)
              ELSE NOT(orders_cut>0 AND orders_cut<failed AND failed<=cut) END FROM head WHERE id=1)", [],|r|r.get(0))?;
        if invalid {
            return Err("inconsistent order group".into());
        }
        Ok(())
    }

    // A failure after engine advancement is terminal. Reopen from SQLite
    // before processing any more commands, even on ambiguous COMMIT.
    pub fn publish(
        &mut self,
        db: &mut Connection,
        source: &str,
        parent: u64,
        tx: &Tx,
    ) -> Result<()> {
        let t = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let body = receipt(tx)?;
        let (cut, prior, failed): (u64, String, bool) = t.query_row(
            "SELECT cut,receipt,failed IS NOT NULL FROM head WHERE id=1 AND source=?1",
            [source],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if parent != cut {
            return Err("unexpected publication parent".into());
        }
        if tx.lsn < cut {
            return Err("expired receipt".into());
        }
        if tx.lsn == cut {
            return if prior == body {
                Ok(())
            } else {
                Err("conflicting replay".into())
            };
        }
        let mut touched = BTreeSet::new();
        for change in &tx.changes {
            if let Some(old) = &change.old {
                let deleted = match old {
                    Row::C(id, s) => t.execute(
                        "DELETE FROM customers WHERE id=? AND region=?",
                        params![id, s],
                    )?,
                    Row::O(id, c, n) => {
                        touched.insert(*id);
                        t.execute(
                            "DELETE FROM orders WHERE id=? AND customer=? AND cents=?",
                            params![id, c, n],
                        )?
                    }
                };
                if deleted != 1 {
                    return Err("wrong old image".into());
                }
            }
            if let Some(new) = &change.new {
                match new {
                    Row::C(id, s) => {
                        t.execute("INSERT INTO customers VALUES(?,?)", params![id, s])?;
                    }
                    Row::O(id, c, n) => {
                        touched.insert(*id);
                        t.execute("INSERT INTO orders VALUES(?,?,?)", params![id, c, n])?;
                    }
                }
            }
        }
        let count: usize = t.query_row(
            "SELECT (SELECT count(*) FROM customers)+(SELECT count(*) FROM orders)",
            [],
            |r| r.get(0),
        )?;
        if count > MAX_ROWS {
            return Err("source capacity".into());
        }
        let delta = self.advance(&tx.changes)?;
        // A W1-G region has at most one result on each side of a cut.
        if delta.iter().any(|(_, w)| !matches!(*w, -1 | 1)) {
            return Err("invalid sales delta support".into());
        }
        for sign in [-1, 1] {
            for (r, w) in delta {
                if *w != sign {
                    continue;
                }
                let (region, n, cents) = sale(r)?;
                let sql = if sign < 0 {
                    "DELETE FROM sales WHERE region=? AND n=? AND cents=?"
                } else {
                    "INSERT INTO sales VALUES(?,?,?)"
                };
                if t.execute(sql, params![region, n, cents])? != 1 {
                    return Err("wrong previous result".into());
                }
            }
        }
        if !failed {
            project(&t, touched, tx.lsn, parent)?
        }
        if t.execute(
            "UPDATE head SET cut=?,sequence=sequence+1,receipt=? WHERE id=1 AND cut=? AND source=?",
            params![tx.lsn, body, parent, source],
        )? != 1
        {
            return Err("stale writer".into());
        }
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if parent > 0 {
            super::hit("before")?
        }
        t.commit()?;
        Ok(())
    }
}

// The two order views share a group. Evaluate their final transaction
// images, then either replace both or retain both at the prior cut.
fn project(t: &Connection, ids: BTreeSet<i64>, cut: u64, parent: u64) -> Result<()> {
    use rusqlite::OptionalExtension;
    let ty = DecimalType::new(4, 2).map_err(|_| "projection type")?;
    let mut staged = vec![];
    for id in ids {
        let cents: Option<i64> = t
            .query_row("SELECT cents FROM orders WHERE id=?", [id], |r| r.get(0))
            .optional()?;
        if let Some(n) = cents {
            let Ok(v) = amount(n)?.cast(ty) else {
                if parent == 0 {
                    return Err("invalid initial order projection".into());
                }
                t.execute("UPDATE head SET failed=? WHERE id=1", [cut])?;
                return Ok(());
            };
            staged.push((id, Some((n, i64::try_from(v.coefficient())?))));
        } else {
            staged.push((id, None))
        }
    }
    for (id, value) in staged {
        t.execute("DELETE FROM paired WHERE id=?", [id])?;
        if let Some((n, v)) = value {
            t.execute("INSERT INTO paired VALUES(?,?,?)", params![id, n, v])?;
        }
    }
    t.execute("UPDATE head SET orders_cut=? WHERE id=1", [cut])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{embedded::LIMITS, w1g_profile};

    fn transaction(lsn: u64, changes: Vec<Change>) -> Tx {
        Tx {
            xid: lsn.try_into().unwrap(),
            lsn,
            bytes: 0,
            changes,
        }
    }
    fn insert(row: Row) -> Change {
        Change {
            old: None,
            new: Some(row),
        }
    }

    fn setup() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute("INSERT INTO head VALUES(1,'a',0,0,'',0,NULL)", [])
            .unwrap();
        db
    }

    #[test]
    fn equal_boundary_precedes_preimages_and_rejected_updates_preserve_state() {
        let mut db = setup();
        let (plan, schemas) = w1g_profile().unwrap();
        let fresh = || Engine {
            sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
            schemas: schemas.clone(),
        };
        let mut engine = fresh();
        let order = |n| Row::O(1, 2, n);
        let update = |a, b| Change {
            old: Some(order(a)),
            new: Some(order(b)),
        };
        let seed = transaction(
            1,
            vec![insert(Row::C(2, "North".into())), insert(order(100))],
        );
        engine.publish(&mut db, "a", 0, &seed).unwrap();
        // A value outside NUMERIC(4,2) is transient inside this *one* transaction.
        let mut tx = transaction(2, vec![update(100, 10000), update(10000, 200)]);
        engine.publish(&mut db, "a", 1, &tx).unwrap();
        let mut cold = fresh();
        cold.restore(&db).unwrap();
        tx.bytes = 999;
        cold.publish(&mut db, "a", 2, &tx).unwrap();
        tx.changes[0] = update(0, 10000);
        let wrong = transaction(3, vec![update(200, 300), update(200, 400)]);
        for (id, parent, attempt, expected) in [
            ("a", 2, &tx, "conflicting replay"),
            ("a", 2, &seed, "expired receipt"),
            ("a", 1, &wrong, "unexpected publication parent"),
            ("a", 2, &wrong, "wrong old image"),
        ] {
            assert_eq!(
                cold.publish(&mut db, id, parent, attempt)
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
        assert!(cold.publish(&mut db, "b", 2, &wrong).is_err());
        assert_eq!(
            db.query_row(
                "SELECT sequence FROM head WHERE cut=2 AND orders_cut=2 AND failed IS NULL",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            2
        );
        assert_eq!(
            sales(&db).unwrap(),
            [("North".to_owned(), 1, "200".to_owned())]
        );
        fresh().restore(&db).unwrap();
        assert_eq!(boundary(&db).unwrap(), ("a".to_owned(), 2));
        db.execute("UPDATE head SET receipt=?", [receipt(&seed).unwrap()])
            .unwrap();
        assert_eq!(
            boundary(&db).unwrap_err().to_string(),
            "invalid boundary receipt"
        );
    }

    #[test]
    fn distinct_regions_reopen_at_work_limit_counterexample_and_capacity() {
        let mut db = setup();
        let (plan, schemas) = w1g_profile().unwrap();
        let fresh = || Engine {
            sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
            schemas: schemas.clone(),
        };
        let mut engine = fresh();
        let mut expected = Vec::new();
        for cut in 1..=128 {
            let id = i64::try_from(cut).unwrap();
            let region = format!("{id:032}");
            let changes = vec![
                insert(Row::C(id, region.clone())),
                insert(Row::O(id, id, -9999)),
            ];
            engine
                .publish(&mut db, "a", cut - 1, &transaction(cut, changes))
                .unwrap();
            expected.push((region, 1, "-9999".to_owned()));
            if matches!(cut, 14 | 128) {
                assert_eq!(sales(&db).unwrap(), expected);
                engine = fresh();
                engine.restore(&db).unwrap();
            }
        }
        let delete = Change {
            old: Some(Row::O(128, 128, -9999)),
            new: None,
        };
        engine
            .publish(&mut db, "a", 128, &transaction(129, vec![delete]))
            .unwrap();
        expected.pop();
        assert_eq!(sales(&db).unwrap(), expected);
    }

    #[test]
    fn full_current_state_reopens_then_retracts_with_a_simultaneous_replacement() {
        // Adapt WF-12's matching pair and replacement control to the local ceiling.
        let mut db = setup();
        let (plan, schemas) = w1g_profile().unwrap();
        let fresh = || Engine {
            sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
            schemas: schemas.clone(),
        };
        let mut engine = fresh();
        for parent in 0..8 {
            let batch = i64::try_from(parent).unwrap();
            let mut changes = vec![];
            for id in batch * 16..(batch + 1) * 16 {
                changes.push(insert(Row::C(id, "N".into())));
                changes.push(insert(Row::O(id, id, 50)));
            }
            engine
                .publish(&mut db, "a", parent, &transaction(parent + 1, changes))
                .unwrap();
        }
        assert_eq!(
            sales(&db).unwrap(),
            [("N".to_owned(), 128, "6400".to_owned())]
        );
        let extra = transaction(9, vec![insert(Row::C(128, "N".into()))]);
        assert_eq!(
            engine
                .publish(&mut db, "a", 8, &extra)
                .unwrap_err()
                .to_string(),
            "source capacity"
        );
        let mut cold = fresh();
        cold.restore(&db).unwrap();
        let change = transaction(
            9,
            vec![
                Change {
                    old: Some(Row::C(1, "N".into())),
                    new: Some(Row::C(1, "S".into())),
                },
                Change {
                    old: Some(Row::O(1, 1, 50)),
                    new: Some(Row::O(1, 1, -75)),
                },
            ],
        );
        cold.publish(&mut db, "a", 8, &change).unwrap();
        assert_eq!(
            sales(&db).unwrap(),
            [
                ("N".to_owned(), 127, "6350".to_owned()),
                ("S".to_owned(), 1, "-75".to_owned())
            ]
        );
    }
}
