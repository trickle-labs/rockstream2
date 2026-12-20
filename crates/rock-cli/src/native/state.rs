//! One SlateDB batch for a complete input cut and both group outcomes.
//! Only the latest receipt and current indexed images survive.
use super::{Change, Outcome, Row, SourceEnd, Tx};
use rock_core::{
    Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::JoinCountEngine;
use rock_meta::RelationSchema;
use serde_json::{from_slice, json, to_vec};
use slatedb::{Db, WriteBatch};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const MAX_ROWS: usize = 256;
const CATALOG: &str = "ms105-1/w1g-1/sales-1/orders-1:amount,cast(amount as numeric(4,2))";
const MAX_HEAD: usize = 32 * 1024;
const MAX_RECORD: usize = 1024;

pub(super) struct Engine<'a> {
    pub sales: JoinCountEngine<'a>,
    pub schemas: [RelationSchema; 2],
}

fn amount(cents: i64) -> Outcome<Decimal> {
    let ty = DecimalType::new(18, 2).map_err(|_| "amount type")?;
    Ok(Decimal::new(ty, cents.into()).map_err(|_| "amount overflow")?)
}

type Sale = (String, i64, String);
fn sale(row: &rock_core::Row) -> Outcome<Sale> {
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

impl Engine<'_> {
    fn advance(&mut self, changes: &[Change]) -> Outcome<&[(rock_core::Row, i64)]> {
        let mut customers = vec![];
        let mut orders = vec![];
        for c in changes {
            for (row, weight) in [(&c.old, -1), (&c.new, 1)] {
                let Some(row) = row else { continue };
                let (i, out, values) = match row {
                    Row::C(id, region) if region.len() <= 32 && !region.contains('\0') => (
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
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Sequence(pub u64);

// The receipt includes ordered mutations, never transport framing bytes.
#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct State {
    pub cut: SourceEnd,
    pub sequence: Sequence,
    receipt: (SourceEnd, u32, Vec<Change>),
    orders_cut: SourceEnd,
    // The only deterministic failure in this definition is 22003. Rebuild required.
    pub failed: Option<SourceEnd>,
    #[serde(skip)]
    pub source: String,
    #[serde(skip)]
    images: BTreeMap<[u8; 9], Row>,
    #[serde(skip)]
    sales: BTreeMap<String, (i64, String)>,
    #[serde(skip)]
    paired: BTreeMap<i64, (i64, i64)>,
}

fn key(table: u8, id: i64) -> [u8; 9] {
    let mut out = [table; 9];
    out[1..].copy_from_slice(&id.to_be_bytes());
    out
}

impl Row {
    fn key(&self) -> [u8; 9] {
        match self {
            Self::C(id, _) => key(b'C', *id),
            Self::O(id, _, _) => key(b'O', *id),
        }
    }
}

impl State {
    pub fn new(source: String) -> Self {
        Self {
            source,
            ..Default::default()
        }
    }

    fn counts(&self) -> [usize; 3] {
        [self.images.len(), self.sales.len(), self.paired.len()]
    }

    fn validate_boundary(&self) -> Outcome<()> {
        let (lsn, xid, changes) = &self.receipt;
        let snapshot: u64 = self
            .source
            .rsplit_once(':')
            .ok_or("source identity")?
            .1
            .parse()?;
        let initial = self.sequence.0 == 1;
        if self.source.len() > 300
            || !self.source.is_ascii()
            || snapshot == 0
            || snapshot > self.cut.0
            || self.failed.is_some() && self.orders_cut.0 < snapshot
            || self.sequence.0 == 0
            || self.cut != *lsn
            || (self.cut.0 == snapshot) != initial
            || (*xid == 0) != initial
            || (!initial && changes.is_empty())
            || changes.len() > 32
        {
            return Err("invalid boundary receipt".into());
        }
        for change in changes {
            match (&change.old, &change.new) {
                (None, None) => return Err("empty mutation".into()),
                (Some(_), _) if initial => return Err("snapshot preimage".into()),
                (Some(a), Some(b)) if a.key() != b.key() => {
                    return Err("changed primary key".into());
                }
                _ => {}
            }
            for row in change.old.iter().chain(&change.new) {
                match row {
                    Row::C(_, s) if s.len() <= 32 && !s.contains('\0') => {}
                    Row::O(_, _, n) => {
                        amount(*n)?;
                    }
                    _ => return Err("invalid source image".into()),
                }
            }
        }
        Ok(())
    }

    // Any error here or while writing the batch is terminal. The owner
    // discards both maps and engine before selecting another read or input.
    pub fn apply(&mut self, engine: &mut Engine<'_>, tx: &Tx) -> Outcome<WriteBatch> {
        let mut batch = WriteBatch::new();
        if tx.lsn < self.cut {
            return Err("expired receipt".into());
        }
        if self.sequence.0 != 0 && tx.lsn == self.cut {
            return if tx.xid == self.receipt.1 && tx.changes == self.receipt.2 {
                Ok(batch)
            } else {
                Err("conflicting replay".into())
            };
        }
        let parent = self.cut;
        self.cut = tx.lsn;
        self.sequence.0 = self.sequence.0.checked_add(1).ok_or("sequence overflow")?;
        self.receipt = (tx.lsn, tx.xid, tx.changes.clone());
        self.validate_boundary()?;
        if parent.0 == 0 {
            let catalog = to_vec(&(CATALOG, crate::VIEW_SQL, &self.source))?;
            if catalog.len() > MAX_RECORD {
                return Err("catalog capacity".into());
            }
            batch.put(b"catalog", catalog);
        }
        let mut touched = BTreeSet::new();
        for change in &tx.changes {
            if let Some(old) = &change.old {
                if self.images.remove(&old.key()).as_ref() != Some(old) {
                    return Err("wrong old image".into());
                }
                batch.delete(old.key());
            }
            if let Some(new) = &change.new {
                if self.images.insert(new.key(), new.clone()).is_some() {
                    return Err("duplicate key".into());
                }
                batch.put(new.key(), to_vec(new)?);
            }
            if let Some(Row::O(id, _, _)) = change.old.as_ref().or(change.new.as_ref()) {
                touched.insert(*id);
            }
        }
        if self.images.len() > MAX_ROWS {
            return Err("source capacity".into());
        }
        let delta = engine.advance(&tx.changes)?;
        if delta.iter().any(|(_, w)| !matches!(*w, -1 | 1)) {
            return Err("invalid sales delta support".into());
        }
        for sign in [-1, 1] {
            for (r, w) in delta {
                if *w != sign {
                    continue;
                }
                let (region, n, cents) = sale(r)?;
                let k = format!("S{region}");
                if sign < 0 {
                    if self.sales.remove(&region) != Some((n, cents)) {
                        return Err("wrong previous result".into());
                    }
                    batch.delete(k);
                } else {
                    batch.put(k, to_vec(&(n, &cents))?);
                    if self.sales.insert(region, (n, cents)).is_some() {
                        return Err("duplicate sales result".into());
                    }
                }
            }
        }
        if self.failed.is_none() {
            self.project(&mut batch, touched)?;
        }
        let head = to_vec(&(&*self, self.counts()))?;
        if head.len() > MAX_HEAD {
            return Err("head capacity".into());
        }
        batch.put(b"0head", head);
        Ok(batch)
    }

    // Cast only final images. Freeze both projections at the preceding
    // complete cut if any touched order overflows.
    fn project(&mut self, batch: &mut WriteBatch, ids: BTreeSet<i64>) -> Outcome<()> {
        let ty = DecimalType::new(4, 2).map_err(|_| "projection type")?;
        let mut staged = vec![];
        for id in ids {
            let value = if let Some(Row::O(_, _, n)) = self.images.get(&key(b'O', id)) {
                let Ok(v) = amount(*n)?.cast(ty) else {
                    if self.orders_cut.0 == 0 {
                        return Err("invalid initial order projection".into());
                    }
                    self.failed = Some(self.cut);
                    return Ok(());
                };
                Some((*n, i64::try_from(v.coefficient())?))
            } else {
                None
            };
            staged.push((id, value));
        }
        for (id, value) in staged {
            let k = key(b'P', id);
            if let Some(pair) = value {
                self.paired.insert(id, pair);
                batch.put(k, to_vec(&pair)?);
            } else {
                self.paired.remove(&id);
                batch.delete(k);
            }
        }
        self.orders_cut = self.cut;
        Ok(())
    }

    pub fn read(&self, cmd: &str) -> serde_json::Value {
        match cmd {
            "sales" => {
                let rows: Vec<_> = self.sales.iter().map(|(r, (n, c))| (r, n, c)).collect();
                json!({"cut":self.cut,"definition":1,"status":"active","rows":rows})
            }
            "orders" if self.failed.is_some() => json!({"error":"quarantined"}),
            "orders" | "orders stale" => {
                let rows: Vec<_> = self.paired.iter().map(|(id, (n, v))| (id, n, v)).collect();
                json!({"cut":self.orders_cut,"definition":1,"failed":self.failed,"rows":rows,
                    "status":if self.failed.is_some() {"quarantined"} else {"active"},
                    "error_code":self.failed.map(|_|"22003")})
            }
            _ => json!({"error":"unsupported command"}),
        }
    }

    pub async fn restore(db: &Db, engine: &mut Engine<'_>) -> Outcome<Self> {
        // The head sorts first. Admit only a complete bounded image of this format.
        let mut scan = db.scan(..).await?;
        let head = scan.next().await?.ok_or("missing head")?;
        if head.key.as_ref() != b"0head" || head.value.len() > MAX_HEAD {
            return Err("invalid head".into());
        }
        let (mut state, counts): (Self, [usize; 3]) = from_slice(&head.value)?;
        if to_vec(&(&state, counts))?.as_slice() != head.value.as_ref()
            || counts.iter().any(|&n| n > MAX_ROWS)
        {
            return Err("invalid head encoding or counts".into());
        }
        while let Some(entry) = scan.next().await? {
            let k = entry.key.as_ref();
            let v = entry.value.as_ref();
            if k == b"owner" {
                continue;
            }
            if v.len() > MAX_RECORD {
                return Err("record capacity".into());
            }
            match k {
                b"catalog" => {
                    let (catalog, sql, source): (String, String, String) = from_slice(v)?;
                    if catalog != CATALOG || sql != crate::VIEW_SQL {
                        return Err("incompatible catalog".into());
                    }
                    state.source = source;
                }
                [b'C' | b'O', ..] if state.images.len() < counts[0] => {
                    let row: Row = from_slice(v)?;
                    if k != row.key() {
                        return Err("image identity".into());
                    }
                    state.images.insert(row.key(), row);
                }
                [b'S', region @ ..] if region.len() <= 32 && state.sales.len() < counts[1] => {
                    state
                        .sales
                        .insert(std::str::from_utf8(region)?.into(), from_slice(v)?);
                }
                [b'P', id @ ..] if state.paired.len() < counts[2] => {
                    state
                        .paired
                        .insert(i64::from_be_bytes(id.try_into()?), from_slice(v)?);
                }
                _ => return Err("unknown or excess record".into()),
            }
        }
        if state.counts() != counts {
            return Err("missing state".into());
        }
        state.validate_boundary()?;
        state.verify(engine)?;
        Ok(state)
    }

    fn verify(&self, engine: &mut Engine<'_>) -> Outcome<()> {
        // Check the receipt against the final image, including repeated updates.
        let mut prior = self.images.clone();
        for change in self.receipt.2.iter().rev() {
            if let Some(row) = &change.new
                && prior.remove(&row.key()).as_ref() != Some(row)
            {
                return Err("receipt postimage".into());
            }
            if let Some(row) = &change.old
                && prior.insert(row.key(), row.clone()).is_some()
            {
                return Err("receipt preimage".into());
            }
        }
        if prior.len() > MAX_ROWS || (self.sequence.0 == 1 && !prior.is_empty()) {
            return Err("receipt parent".into());
        }
        // Customers sort before orders. Each hydration step has at most
        // one match and one group so the full live ceiling can reopen.
        let mut orders = 0;
        for row in self.images.values() {
            engine.advance(&[Change {
                old: None,
                new: Some(row.clone()),
            }])?;
            if let Row::O(id, _, n) = row {
                orders += 1;
                if self.failed.is_none() && self.paired.get(id) != Some(&(*n, *n)) {
                    return Err("inconsistent order projection".into());
                }
            }
        }
        let valid = match self.failed {
            None => self.orders_cut == self.cut && orders == self.paired.len(),
            Some(lsn) => self.orders_cut.0 > 0 && self.orders_cut < lsn && lsn <= self.cut,
        };
        if !valid
            || self
                .paired
                .values()
                .any(|(n, v)| n != v || !(-9999..=9999).contains(v))
        {
            return Err("inconsistent order group".into());
        }
        let actual = engine
            .sales
            .current_results()
            .map_err(|_| "restoring sales")?;
        if actual.len() != self.sales.len() {
            return Err("sales count".into());
        }
        for (row, w) in actual {
            let (region, n, cents) = sale(&row)?;
            if w != 1 || self.sales.get(&region) != Some(&(n, cents)) {
                return Err("inconsistent sales cut".into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{native::LIMITS, w1g_profile};
    use slatedb::object_store::memory::InMemory;
    use std::sync::Arc;

    fn transaction(lsn: u64, changes: Vec<Change>) -> Tx {
        Tx {
            xid: (lsn - 1).try_into().unwrap(),
            lsn: SourceEnd(lsn),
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

    fn update(old: Row, new: Row) -> Change {
        Change {
            old: Some(old),
            new: Some(new),
        }
    }

    fn fresh<'a>(plan: &'a rock_algebra::Plan, schemas: &[RelationSchema; 2]) -> Engine<'a> {
        Engine {
            sales: JoinCountEngine::new(plan, LIMITS).unwrap(),
            schemas: schemas.clone(),
        }
    }

    #[tokio::test]
    async fn replay_before_preimages_and_group_freeze_through_reversal() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = Db::open("test", store.clone()).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        let order = |n| Row::O(1, 2, n);
        let change = |a, b| update(order(a), order(b));
        let seed = transaction(
            1,
            vec![insert(Row::C(2, "North".into())), insert(order(100))],
        );
        // Overflow is transient inside a single transaction.
        let mut tx = transaction(2, vec![change(100, 10000), change(10000, 200)]);
        for input in [&seed, &tx] {
            db.write(state.apply(&mut engine, input)?)
                .await?
                .await_durable()
                .await?;
        }
        tx.bytes = 999;
        let mut cold = fresh(&plan, &schemas);
        let mut state = State::restore(&db, &mut cold).await?;
        assert!(state.apply(&mut cold, &tx)?.is_empty());
        assert_eq!(state.sequence.0, 2);
        assert_eq!(state.read("sales")["rows"], json!([["North", 1, "200"]]));
        assert_eq!(state.read("orders")["rows"], json!([[1, 200, 200]]));
        tx.changes[0] = change(0, 10000);
        let wrong = transaction(3, vec![change(200, 300), change(200, 400)]);
        for (attempt, expected) in [
            (&tx, "conflicting replay"),
            (&seed, "expired receipt"),
            (&wrong, "wrong old image"),
        ] {
            let mut cold = fresh(&plan, &schemas);
            let mut state = State::restore(&db, &mut cold).await?;
            assert_eq!(
                state.apply(&mut cold, attempt).err().unwrap().to_string(),
                expected
            );
        }
        for input in [
            transaction(3, vec![change(200, 300), insert(Row::O(2, 2, 10000))]),
            transaction(4, vec![update(Row::O(2, 2, 10000), Row::O(2, 2, 100))]),
        ] {
            db.write(state.apply(&mut cold, &input)?)
                .await?
                .await_durable()
                .await?;
        }
        db.close().await?;
        let db = Db::open("test", store).await?;
        let mut state = State::restore(&db, &mut fresh(&plan, &schemas)).await?;
        assert_eq!(state.read("sales")["rows"], json!([["North", 2, "400"]]));
        assert_eq!(state.read("orders"), json!({"error":"quarantined"}));
        assert_eq!(
            state.read("orders stale"),
            json!({"cut":2,"failed":3,"status":"quarantined",
            "definition":1,"error_code":"22003","rows":[[1,200,200]]})
        );
        state.receipt.0 = SourceEnd(1);
        db.put(b"0head", to_vec(&(&state, state.counts()))?).await?;
        assert!(
            State::restore(&db, &mut fresh(&plan, &schemas))
                .await
                .is_err()
        );
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn invalid_source_rejects_before_projection_and_foreign_records_fail_closed()
    -> Outcome<()> {
        let db = Db::open("test", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        let seed = transaction(
            1,
            vec![
                insert(Row::C(i64::MIN, "N".into())),
                insert(Row::O(i64::MAX, i64::MIN, 9999)),
            ],
        );
        db.write(state.apply(&mut engine, &seed)?)
            .await?
            .await_durable()
            .await?;
        let change = |n| {
            transaction(
                2,
                vec![update(
                    Row::O(i64::MAX, i64::MIN, 9999),
                    Row::O(i64::MAX, i64::MIN, n),
                )],
            )
        };
        assert_eq!(
            state
                .apply(&mut engine, &change(1_000_000_000_000_000_000))
                .err()
                .unwrap()
                .to_string(),
            "amount overflow"
        );
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::restore(&db, &mut engine).await?;
        assert_eq!((state.cut.0, state.failed), (1, None));
        db.write(state.apply(&mut engine, &change(-999_999_999_999_999_999))?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(
            state.read("sales")["rows"],
            json!([["N", 1, "-999999999999999999"]])
        );
        assert_eq!(state.failed, Some(SourceEnd(2)));
        db.put(b"unknown", b"data").await?;
        assert!(
            State::restore(&db, &mut fresh(&plan, &schemas))
                .await
                .is_err()
        );
        db.delete(b"unknown").await?;
        db.put(b"catalog", to_vec(&(CATALOG, "SELECT 1", "a:1"))?)
            .await?;
        assert_eq!(
            State::restore(&db, &mut fresh(&plan, &schemas))
                .await
                .err()
                .unwrap()
                .to_string(),
            "incompatible catalog"
        );
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn work_exhaustion_leaves_the_empty_snapshot_durable() -> Outcome<()> {
        let db = Db::open("test", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        db.write(state.apply(&mut engine, &transaction(1, vec![]))?)
            .await?
            .await_durable()
            .await?;
        let mut changes = vec![];
        for id in 0..16 {
            changes.push(insert(Row::C(id, format!("{id:032}"))));
            changes.push(insert(Row::O(id, id, 50)));
        }
        assert_eq!(
            state
                .apply(&mut engine, &transaction(2, changes))
                .err()
                .unwrap()
                .to_string(),
            "W1-G admission: WorkLimit"
        );
        let state = State::restore(&db, &mut fresh(&plan, &schemas)).await?;
        assert_eq!(
            (state.cut.0, state.failed, state.counts()),
            (1, None, [0, 0, 0])
        );
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn distinct_regions_reopen_at_work_limit_counterexample_and_capacity() -> Outcome<()> {
        let db = Db::open("test", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        let mut expected = Vec::new();
        for cut in 1..=128 {
            let id = i64::try_from(cut)?;
            let region = format!("{id:032}");
            let tx = transaction(
                cut,
                vec![
                    insert(Row::C(id, region.clone())),
                    insert(Row::O(id, id, -9999)),
                ],
            );
            let handle = db.write(state.apply(&mut engine, &tx)?).await?;
            expected.push((region, 1, "-9999"));
            if matches!(cut, 14 | 128) {
                handle.await_durable().await?;
                engine = fresh(&plan, &schemas);
                state = State::restore(&db, &mut engine).await?;
                assert_eq!(state.read("sales")["rows"], json!(expected));
            }
        }
        let delete = Change {
            old: Some(Row::O(128, 128, -9999)),
            new: None,
        };
        db.write(state.apply(&mut engine, &transaction(129, vec![delete]))?)
            .await?
            .await_durable()
            .await?;
        expected.pop();
        assert_eq!(
            State::restore(&db, &mut fresh(&plan, &schemas))
                .await?
                .read("sales")["rows"],
            json!(expected)
        );
        db.delete(key(b'C', 128)).await?;
        assert!(
            State::restore(&db, &mut fresh(&plan, &schemas))
                .await
                .is_err()
        );
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn full_current_state_reopens_then_retracts_with_a_simultaneous_replacement()
    -> Outcome<()> {
        let db = Db::open("test", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        for parent in 0..8 {
            let batch = i64::try_from(parent)?;
            let mut changes = vec![];
            for id in batch * 16..(batch + 1) * 16 {
                changes.push(insert(Row::C(id, "N".into())));
                changes.push(insert(Row::O(id, id, 50)));
            }
            db.write(state.apply(&mut engine, &transaction(parent + 1, changes))?)
                .await?
                .await_durable()
                .await?;
        }
        assert_eq!(state.read("sales")["rows"], json!([["N", 128, "6400"]]));
        let extra = transaction(9, vec![insert(Row::C(128, "N".into()))]);
        assert_eq!(
            state.apply(&mut engine, &extra).err().unwrap().to_string(),
            "source capacity"
        );
        let mut cold = fresh(&plan, &schemas);
        let mut state = State::restore(&db, &mut cold).await?;
        let change = transaction(
            9,
            vec![
                update(Row::C(1, "N".into()), Row::C(1, "S".into())),
                update(Row::O(1, 1, 50), Row::O(1, 1, -75)),
            ],
        );
        db.write(state.apply(&mut cold, &change)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(
            state.read("sales")["rows"],
            json!([["N", 127, "6350"], ["S", 1, "-75"]])
        );
        db.close().await?;
        Ok(())
    }
}
