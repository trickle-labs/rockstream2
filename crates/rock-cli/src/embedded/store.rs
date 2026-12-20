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
use serde_json::json;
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

fn receipt(tx: &Tx) -> String {
    let image = |row: &Row| match row {
        Row::C(id, region) => json!([id, region]),
        Row::O(id, customer, cents) => json!([id, customer, cents]),
    };
    let changes: Vec<_> = tx
        .changes
        .iter()
        .map(|c| [c.old.as_ref().map(image), c.new.as_ref().map(image)])
        .collect();
    json!([tx.lsn, tx.xid, changes]).to_string()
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
        let mut changes = vec![];
        for sql in [
            "SELECT id,region FROM customers LIMIT 257",
            "SELECT id,customer,cents FROM orders LIMIT 257",
        ] {
            let mut st = db.prepare(sql)?;
            let mut rows = st.query([])?;
            while let Some(r) = rows.next()? {
                if changes.len() >= MAX_ROWS {
                    return Err("source capacity".into());
                }
                let row = if r.as_ref().column_count() == 2 {
                    Row::C(r.get(0)?, r.get(1)?)
                } else {
                    Row::O(r.get(0)?, r.get(1)?, r.get(2)?)
                };
                changes.push(Change {
                    old: None,
                    new: Some(row),
                });
            }
        }
        let mut actual = self
            .advance(&changes)?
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
        let body = receipt(tx);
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
