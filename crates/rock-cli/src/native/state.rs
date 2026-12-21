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

mod replacement;
use replacement::Binding;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub installation: String,
    pub parent: String,
    pub cut: SourceEnd,
    pub epoch: u64,
    pub operation: String,
}

pub(super) const MAX_ROWS: usize = 256;
const CATALOG: &str = "ms105-1/w1g-1/sales-1/orders-1:amount,cast(amount as numeric(4,2))";
const OVERLAP_CATALOG: &str =
    "ms106-1/w1g-1/count-1/cast-sum-1/positive-count-1/positive-sum-1/orders-1";
const OVERLAP_SQL: &str = concat!(
    "SELECT c.region, COUNT(*), SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.region;",
    "SELECT c.region, COUNT(*) FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.region;",
    "SELECT c.region, CAST(SUM(o.amount) AS numeric(4,2)) FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.region;",
    "SELECT c.region, COUNT(*) FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE o.amount > 0 GROUP BY c.region;",
    "SELECT c.region, SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE o.amount > 0 GROUP BY c.region;"
);
const MAX_HEAD: usize = 32 * 1024;
const MAX_OVERLAP_HEAD: usize = 512 * 1024;
const MAX_RECORD: usize = 1024;

pub(super) struct Engine<'a> {
    pub sales: JoinCountEngine<'a>,
    pub filtered: Option<JoinCountEngine<'a>>,
    pub schemas: [RelationSchema; 2],
    pub counters: super::counters::Counters,
}

pub(super) fn amount(cents: i64) -> Outcome<Decimal> {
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
        self.advance_kind(changes, false)
    }

    fn advance_kind(
        &mut self,
        changes: &[Change],
        filtered: bool,
    ) -> Outcome<&[(rock_core::Row, i64)]> {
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
        super::counters::Counters::start();
        self.sales
            .apply(self.sales.epoch(), &customers, &orders)
            .map_err(|e| format!("W1-G admission: {e:?}"))?;
        self.counters.finish(filtered)?;
        self.counters.kernel(&self.sales, filtered)?;
        Ok(self.sales.output())
    }

    fn advance_filtered(&mut self, changes: &[Change]) -> Outcome<Vec<(rock_core::Row, i64)>> {
        let filtered: Vec<_> = changes
            .iter()
            .filter_map(|c| {
                let keep = |row: &Row| match row {
                    Row::C(..) => true,
                    Row::O(_, _, n) => *n > 0,
                };
                let old = c.old.clone().filter(keep);
                let new = c.new.clone().filter(keep);
                (old.is_some() || new.is_some()).then_some(Change {
                    old,
                    new,
                    note: None,
                })
            })
            .collect();
        let mut other = self.filtered.take().ok_or("missing filtered engine")?;
        std::mem::swap(&mut self.sales, &mut other);
        let result = self.advance_kind(&filtered, true).map(|rows| rows.to_vec());
        std::mem::swap(&mut self.sales, &mut other);
        self.filtered = Some(other);
        result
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    overlap: Option<Overlap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<Binding>,
    #[serde(skip)]
    pub source: String,
    #[serde(skip)]
    images: BTreeMap<[u8; 9], Row>,
    #[serde(skip)]
    sales: BTreeMap<String, (i64, String)>,
    #[serde(skip)]
    paired: BTreeMap<i64, (i64, i64)>,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Overlap {
    mode: u8,
    r3_cut: SourceEnd,
    r3_failed: Option<SourceEnd>,
    r2: BTreeMap<String, i64>,
    r3: BTreeMap<String, String>,
    r4: BTreeMap<String, i64>,
    r5: BTreeMap<String, String>,
}

fn key(table: u8, id: i64) -> [u8; 9] {
    let mut out = [table; 9];
    out[1..].copy_from_slice(&id.to_be_bytes());
    out
}

impl Row {
    pub(super) fn key(&self) -> [u8; 9] {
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

    pub fn new_overlap(source: String, mode: u8) -> Self {
        let mut state = Self::new(source);
        state.overlap = Some(Overlap {
            mode,
            ..Overlap::default()
        });
        state
    }

    pub fn r3_failed(&self) -> bool {
        self.overlap.as_ref().is_some_and(|o| o.r3_failed.is_some())
    }

    fn counts(&self) -> [usize; 3] {
        [self.images.len(), self.sales.len(), self.paired.len()]
    }

    fn validate_notes(changes: &[Change], mapped: bool) -> Outcome<()> {
        let mut remaining = 16 * 1024usize;
        for change in changes {
            let order = matches!(
                change.old.as_ref().or(change.new.as_ref()),
                Some(Row::O(..))
            );
            if change.note.is_some() != (mapped && order) {
                return Err("invalid note mapping".into());
            }
            if let Some((old, new)) = &change.note {
                for (note, image) in [(old, &change.old), (new, &change.new)] {
                    if let Some(text) = note {
                        remaining = remaining
                            .checked_sub(text.len())
                            .ok_or("note receipt limit")?;
                        if !matches!(image, Some(Row::O(..))) || text.contains('\0') {
                            return Err("invalid note image".into());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn receipt_changes(&self) -> &[Change] {
        &self.receipt.2
    }

    pub(super) fn validate_boundary(&self) -> Outcome<()> {
        let (lsn, xid, changes) = &self.receipt;
        // Before hydration only the binding inside a native head is available.
        let source = self.binding_source().unwrap_or(&self.source);
        let snapshot: u64 = source
            .rsplit_once(':')
            .ok_or("source identity")?
            .1
            .parse()?;
        let initial = self.sequence.0 == 1;
        if source.len() > 300
            || !source.is_ascii()
            || snapshot == 0
            || snapshot > self.cut.0
            || self.binding.is_none() && self.failed.is_some() && self.orders_cut.0 < snapshot
            || self.sequence.0 == 0
            || self.cut != *lsn
            || (self.cut.0 == snapshot) != initial
            || (*xid == 0) != initial
            || (!initial && changes.is_empty())
            || changes.len() > 32
        {
            return Err("invalid boundary receipt".into());
        }
        Self::validate_notes(changes, !initial && self.mapping_version() == 2)?;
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
        if self.source.starts_with("ms110:") {
            if self.sequence.0 != 0 || tx.bytes > 16 * 1024 || tx.changes.len() > 32 {
                return Err("invalid initial binding or snapshot".into());
            }
            self.binding = Some(Binding::initial(&self.source)?);
        }
        self.apply_inner(engine, tx, None)
    }

    fn apply_inner(
        &mut self,
        engine: &mut Engine<'_>,
        tx: &Tx,
        prior: Option<&Self>,
    ) -> Outcome<WriteBatch> {
        let mut batch = WriteBatch::new();
        if tx.lsn < self.cut {
            return Err("expired receipt".into());
        }
        Self::validate_notes(
            &tx.changes,
            self.sequence.0 != 0 && self.mapping_version() == 2,
        )?;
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
        if parent.0 == 0 && prior.is_none() {
            let (catalog, sql) = if self.overlap.is_some() {
                (OVERLAP_CATALOG, OVERLAP_SQL)
            } else {
                (CATALOG, crate::VIEW_SQL)
            };
            let catalog = to_vec(&(catalog, sql, &self.source))?;
            if catalog.len() > MAX_RECORD {
                return Err("catalog capacity".into());
            }
            batch.put(b"catalog", catalog);
        }
        let mut touched = BTreeSet::new();
        for change in &tx.changes {
            if let Some(old) = &change.old {
                engine.counters.source(1)?;
                if self.images.remove(&old.key()).as_ref() != Some(old) {
                    return Err("wrong old image".into());
                }
                batch.delete(old.key());
            }
            if let Some(new) = &change.new {
                engine.counters.source(1)?;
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
        let delta = engine.advance(&tx.changes)?.to_vec();
        if delta.iter().any(|(_, w)| !matches!(*w, -1 | 1)) {
            return Err("invalid sales delta support".into());
        }
        for sign in [-1, 1] {
            for (r, w) in &delta {
                if *w != sign {
                    continue;
                }
                let (region, n, cents) = sale(r)?;
                engine.counters.result(0, 1)?;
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
        if self.overlap.is_some() {
            self.update_overlap(engine, tx, &delta)?;
        }
        if self.failed.is_none() {
            self.project(&mut batch, touched, &mut engine.counters)?;
        }
        if let Some(prior) = prior {
            self.finish_replacement(prior, &mut batch, &mut engine.counters)?;
        }
        if let Some(o) = &self.overlap {
            let visited =
                o.r2.len()
                    .checked_add(o.r3.len())
                    .and_then(|n| n.checked_add(o.r4.len()))
                    .and_then(|n| n.checked_add(o.r5.len()))
                    .ok_or("counter overflow")?;
            engine.counters.result(6, visited)?;
        }
        if self.binding.is_some() {
            self.check_maps()?;
        }
        let head = to_vec(&(&*self, self.counts()))?;
        engine.counters.head_bytes(head.len())?;
        let head_limit = if self.overlap.is_some() {
            MAX_OVERLAP_HEAD
        } else {
            MAX_HEAD
        };
        if head.len() > head_limit {
            return Err("head capacity".into());
        }
        batch.put(b"0head", head);
        Ok(batch)
    }

    fn update_overlap(
        &mut self,
        engine: &mut Engine<'_>,
        tx: &Tx,
        delta: &[(rock_core::Row, i64)],
    ) -> Outcome<()> {
        let o = self.overlap.as_mut().ok_or("missing overlap")?;
        if o.mode >= 2 {
            for sign in [-1, 1] {
                for (row, weight) in delta.iter().filter(|(_, weight)| *weight == sign) {
                    engine.counters.result(1, 1)?;
                    let (region, count, _) = sale(row)?;
                    if *weight == -1 {
                        if o.r2.remove(&region) != Some(count) {
                            return Err("wrong r2".into());
                        }
                    } else if o.r2.insert(region, count).is_some() {
                        return Err("duplicate r2".into());
                    }
                }
            }
        }
        if o.mode == 5 {
            if o.r3_failed.is_none() {
                let mut changes = Vec::new();
                let mut overflow = false;
                for (row, weight) in delta {
                    let (region, _, value) = sale(row)?;
                    let cents = value.parse::<i128>()?;
                    if *weight == 1 && !(-9999..=9999).contains(&cents) {
                        overflow = true;
                    }
                    changes.push((region, value, *weight));
                }
                if overflow {
                    o.r3_failed = Some(tx.lsn);
                } else {
                    for sign in [-1, 1] {
                        for (region, value, weight) in
                            changes.iter().filter(|(_, _, weight)| *weight == sign)
                        {
                            engine.counters.result(2, 1)?;
                            if *weight == -1 {
                                if o.r3.remove(region) != Some(value.clone()) {
                                    return Err("wrong r3".into());
                                }
                            } else if o.r3.insert(region.clone(), value.clone()).is_some() {
                                return Err("duplicate r3".into());
                            }
                        }
                    }
                    o.r3_cut = tx.lsn;
                }
            }
            let filtered = engine.advance_filtered(&tx.changes)?;
            if filtered
                .iter()
                .any(|(_, weight)| !matches!(*weight, -1 | 1))
            {
                return Err("invalid filtered delta support".into());
            }
            for sign in [-1, 1] {
                for (row, weight) in filtered.iter().filter(|(_, weight)| *weight == sign) {
                    engine.counters.result(3, 1)?;
                    engine.counters.result(4, 1)?;
                    let (region, count, cents) = sale(row)?;
                    if *weight == -1 {
                        if o.r4.remove(&region) != Some(count)
                            || o.r5.remove(&region) != Some(cents)
                        {
                            return Err("wrong filtered result".into());
                        }
                    } else if o.r4.insert(region.clone(), count).is_some()
                        || o.r5.insert(region, cents).is_some()
                    {
                        return Err("duplicate filtered result".into());
                    }
                }
            }
        }
        Ok(())
    }

    // Cast only final images. Freeze both projections at the preceding
    // complete cut if any touched order overflows.
    fn project(
        &mut self,
        batch: &mut WriteBatch,
        ids: BTreeSet<i64>,
        counters: &mut super::counters::Counters,
    ) -> Outcome<()> {
        let ty = DecimalType::new(4, 2).map_err(|_| "projection type")?;
        let mut staged = vec![];
        for id in ids {
            counters.source(1)?;
            let value = if let Some(Row::O(_, _, n)) = self.images.get(&key(b'O', id)) {
                let Ok(v) = amount(*n)?.cast(ty) else {
                    if self.orders_cut.0 == 0 && !self.replacement_seed() {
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
            counters.result(5, 1)?;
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

    fn result(&self, cmd: &str) -> serde_json::Value {
        if let Some(o) = &self.overlap {
            let active = |rows: serde_json::Value| json!({"cut":self.cut,"definition":1,"status":"active","rows":rows});
            match cmd {
                "r2" if o.mode >= 2 => return active(json!(o.r2.iter().collect::<Vec<_>>())),
                "r3" if o.mode == 5 && o.r3_failed.is_some() => {
                    return json!({"error":"quarantined"});
                }
                "r3 stale" if o.mode == 5 && o.r3_cut.0 == 0 => {
                    return json!({"error":"no prior result","failed":o.r3_failed,"error_code":"22003"});
                }
                "r3" | "r3 stale" if o.mode == 5 => {
                    return json!({
                        "cut":o.r3_cut,"definition":1,"failed":o.r3_failed,
                        "status":if o.r3_failed.is_some() {"quarantined"} else {"active"},
                        "error_code":o.r3_failed.map(|_|"22003"),
                        "rows":o.r3.iter().collect::<Vec<_>>()
                    });
                }
                "r4" if o.mode == 5 => return active(json!(o.r4.iter().collect::<Vec<_>>())),
                "r5" if o.mode == 5 => return active(json!(o.r5.iter().collect::<Vec<_>>())),
                _ => {}
            }
        }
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
        Self::restore_mode(db, engine, None).await
    }

    pub async fn restore_mode(db: &Db, engine: &mut Engine<'_>, mode: Option<u8>) -> Outcome<Self> {
        // The head sorts first. Admit only a complete bounded image of this format.
        let mut scan = db.scan(..).await?;
        let head = scan.next().await?.ok_or("missing head")?;
        if head.key.as_ref() != b"0head" || head.value.len() > MAX_OVERLAP_HEAD {
            return Err("invalid head".into());
        }
        let (mut state, counts): (Self, [usize; 3]) = from_slice(&head.value)?;
        if state.overlap.as_ref().map(|o| o.mode) != mode {
            return Err("incompatible result mode".into());
        }
        if let Some(o) = &state.overlap {
            let result_rows =
                o.r2.len()
                    .checked_add(o.r3.len())
                    .and_then(|n| n.checked_add(o.r4.len()))
                    .and_then(|n| n.checked_add(o.r5.len()))
                    .ok_or("counter overflow")?;
            // Decode and canonical re-encoding each traverse the stored maps.
            engine
                .counters
                .recovery(0, result_rows.checked_mul(2).ok_or("counter overflow")?)?;
        }
        if state.overlap.is_none() && head.value.len() > MAX_HEAD {
            return Err("invalid head capacity".into());
        }
        if to_vec(&(&state, counts))?.as_slice() != head.value.as_ref()
            || counts.iter().any(|&n| n > MAX_ROWS)
        {
            return Err("invalid head encoding or counts".into());
        }
        let mut owner = None;
        while let Some(entry) = scan.next().await? {
            let k = entry.key.as_ref();
            let v = entry.value.as_ref();
            if k == b"owner" {
                if state.binding.is_some() {
                    if v.len() > MAX_RECORD {
                        return Err("invalid owner capacity".into());
                    }
                    owner = Some(entry.value);
                }
                continue;
            }
            if v.len() > MAX_RECORD {
                return Err("record capacity".into());
            }
            match k {
                b"catalog" => {
                    let (catalog, sql, source): (String, String, String) = from_slice(v)?;
                    let expected = if state.overlap.is_some() {
                        (OVERLAP_CATALOG, OVERLAP_SQL)
                    } else {
                        (CATALOG, crate::VIEW_SQL)
                    };
                    if (catalog.as_str(), sql.as_str()) != expected {
                        return Err("incompatible catalog".into());
                    }
                    state.source = source;
                }
                [b'C' | b'O', ..] if state.images.len() < counts[0] => {
                    engine.counters.recovery(1, 0)?;
                    let row: Row = from_slice(v)?;
                    if k != row.key() {
                        return Err("image identity".into());
                    }
                    state.images.insert(row.key(), row);
                }
                [b'S', region @ ..] if region.len() <= 32 && state.sales.len() < counts[1] => {
                    engine.counters.recovery(0, 1)?;
                    state
                        .sales
                        .insert(std::str::from_utf8(region)?.into(), from_slice(v)?);
                }
                [b'P', id @ ..] if state.paired.len() < counts[2] => {
                    engine.counters.recovery(0, 1)?;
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
        state.restore_binding(owner.as_deref())?;
        state.validate_boundary()?;
        state.verify(engine)?;
        Ok(state)
    }

    pub async fn restore_overlap(db: &Db, engine: &mut Engine<'_>, mode: u8) -> Outcome<Self> {
        Self::restore_mode(db, engine, Some(mode)).await
    }

    fn verify(&self, engine: &mut Engine<'_>) -> Outcome<()> {
        // Check the receipt against the final image, including repeated updates.
        engine.counters.recovery(self.images.len(), 0)?;
        let mut prior = self.images.clone();
        for change in self.receipt.2.iter().rev() {
            if let Some(row) = &change.new
                && {
                    engine.counters.recovery(1, 0)?;
                    prior.remove(&row.key()).as_ref() != Some(row)
                }
            {
                return Err("receipt postimage".into());
            }
            if let Some(row) = &change.old
                && {
                    engine.counters.recovery(1, 0)?;
                    prior.insert(row.key(), row.clone()).is_some()
                }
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
            engine.counters.recovery(1, 0)?;
            let change = Change {
                note: None,
                old: None,
                new: Some(row.clone()),
            };
            engine.advance(std::slice::from_ref(&change))?;
            if self.overlap.as_ref().is_some_and(|o| o.mode == 5) {
                engine.advance_filtered(std::slice::from_ref(&change))?;
            }
            if let Row::O(id, _, n) = row {
                orders += 1;
                if self.failed.is_none() {
                    engine.counters.recovery(0, 1)?;
                }
                if self.failed.is_none() && self.paired.get(id) != Some(&(*n, *n)) {
                    return Err("inconsistent order projection".into());
                }
            }
        }
        let valid = match self.failed {
            None => self.orders_cut == self.cut && orders == self.paired.len(),
            Some(lsn) => self.orders_cut.0 > 0 && self.valid_failure(false, self.orders_cut, lsn),
        };
        if !valid {
            return Err("inconsistent order group".into());
        }
        for (n, v) in self.paired.values() {
            engine.counters.recovery(0, 1)?;
            if n != v || !(-9999..=9999).contains(v) {
                return Err("inconsistent order group".into());
            }
        }
        super::counters::Counters::start();
        let actual = engine
            .sales
            .current_results()
            .map_err(|_| "restoring sales")?;
        engine.counters.finish(false)?;
        if actual.len() != self.sales.len() {
            return Err("sales count".into());
        }
        for (row, w) in actual {
            engine.counters.recovery(0, 1)?;
            let (region, n, cents) = sale(&row)?;
            if w != 1 || self.sales.get(&region) != Some(&(n, cents)) {
                return Err("inconsistent sales cut".into());
            }
        }
        if let Some(o) = &self.overlap {
            if !matches!(o.mode, 1 | 2 | 5) {
                return Err("invalid result mode".into());
            }
            if o.mode >= 2 {
                if o.r2.len() != self.sales.len() {
                    return Err("inconsistent r2".into());
                }
                for (region, (count, _)) in &self.sales {
                    engine.counters.recovery(0, 2)?;
                    if o.r2.get(region) != Some(count) {
                        return Err("inconsistent r2".into());
                    }
                }
            }
            if o.mode == 5 {
                let valid = match o.r3_failed {
                    None => {
                        if o.r3_cut != self.cut || o.r3.len() != self.sales.len() {
                            false
                        } else {
                            let mut same = true;
                            for (region, (_, value)) in &self.sales {
                                engine.counters.recovery(0, 2)?;
                                if o.r3.get(region) != Some(value) {
                                    same = false;
                                    break;
                                }
                            }
                            same
                        }
                    }
                    Some(failed) => {
                        (o.r3_cut.0 != 0 || o.r3.is_empty())
                            && self.valid_failure(true, o.r3_cut, failed)
                    }
                };
                if !valid {
                    return Err("inconsistent r3".into());
                }
                for n in o.r3.values() {
                    engine.counters.recovery(0, 1)?;
                    if n.parse::<i128>()
                        .map_or(true, |v| !(-9999..=9999).contains(&v))
                    {
                        return Err("inconsistent r3".into());
                    }
                }
                super::counters::Counters::start();
                let rows = engine
                    .filtered
                    .as_ref()
                    .ok_or("missing filtered engine")?
                    .current_results()
                    .map_err(|_| "restoring filtered")?;
                engine.counters.finish(true)?;
                let mut r4 = BTreeMap::new();
                let mut r5 = BTreeMap::new();
                for (row, w) in rows {
                    engine.counters.recovery(0, 2)?;
                    let (region, count, cents) = sale(&row)?;
                    if w != 1
                        || r4.insert(region.clone(), count).is_some()
                        || r5.insert(region, cents).is_some()
                    {
                        return Err("invalid filtered recovery".into());
                    }
                }
                if o.r4.len() != r4.len() || o.r5.len() != r5.len() {
                    return Err("inconsistent filtered results".into());
                }
                for (region, value) in &r4 {
                    engine.counters.recovery(0, 2)?;
                    if o.r4.get(region) != Some(value) {
                        return Err("inconsistent filtered results".into());
                    }
                }
                for (region, value) in &r5 {
                    engine.counters.recovery(0, 2)?;
                    if o.r5.get(region) != Some(value) {
                        return Err("inconsistent filtered results".into());
                    }
                }
            } else if !o.r3.is_empty()
                || !o.r4.is_empty()
                || !o.r5.is_empty()
                || o.r3_failed.is_some()
                || o.r3_cut.0 != 0
            {
                return Err("unexpected result state".into());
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

    mod replacement_tests;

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
            note: None,
            old: None,
            new: Some(row),
        }
    }

    fn update(old: Row, new: Row) -> Change {
        Change {
            note: None,
            old: Some(old),
            new: Some(new),
        }
    }

    #[test]
    fn replacement_counters_separate_hydration_seed_and_live_input() -> Outcome<()> {
        use crate::native::MS110_LIMITS;
        let (plan, schemas) = w1g_profile()?;
        let pair = || Engine {
            sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
            filtered: Some(JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
            schemas: schemas.clone(),
            counters: Default::default(),
        };
        let mut engine = pair();
        let mut prior =
            State::new_overlap("ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1".into(), 5);
        let old = transaction(
            1,
            vec![insert(Row::C(1, "N".into())), insert(Row::O(7, 1, 25))],
        );
        prior.apply(&mut engine, &old)?;
        assert!(engine.counters.json().get("replacement").is_none());
        drop(engine);
        let mut engine = pair();
        engine.counters.begin_hydration();
        prior.verify(&mut engine)?;
        let kernels = |e: &Engine<'_>| {
            let filtered = e.filtered.as_ref().unwrap();
            let a = e.sales.accounted_state().unwrap();
            let b = filtered.accounted_state().unwrap();
            (
                e.sales.last_work() + filtered.last_work(),
                a.0 + b.0,
                a.1 + b.1,
            )
        };
        let recovered = kernels(&engine);
        let counters = std::mem::take(&mut engine.counters);
        drop(engine);
        let mut engine = pair();
        engine.counters = counters;
        let request = Request {
            installation: "fixture".into(),
            parent: prior.source.clone(),
            cut: prior.cut,
            epoch: 1,
            operation: format!("{:016x}{:032x}", 1, 5),
        };
        let id = format!(
            "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot_{}:2",
            request.operation
        );
        let seed = Tx {
            xid: 0,
            ..transaction(2, vec![insert(Row::O(8, 2, -25))])
        };
        let (mut next, _) =
            prior.replacement(&mut engine, request, "missing", id.clone(), &seed)?;
        assert!(engine.counters.json().get("replacement").is_none());
        engine.counters.finish_activation();
        let report = engine.counters.json();
        // The two images are copied, rewound against the receipt and hydrated.
        assert_eq!(report["recovery_source_rows"], 6);
        let usage = &report["replacement"];
        let hydration = &usage["hydration"];
        assert_eq!(hydration["applies"], 4);
        assert!(hydration["work"].as_u64().unwrap() > recovered.0 as u64);
        assert_eq!(hydration["state_rows"], recovered.1);
        assert_eq!(hydration["state_bytes"], recovered.2);
        let selected = kernels(&engine);
        assert_eq!(
            usage["seed"],
            json!({"applies":2,"work":selected.0,
            "state_rows":selected.1,"state_bytes":selected.2,"output_rows":0})
        );
        // 2 old images, 6 old outputs, 1 new image and 1 projected order.
        assert_eq!(
            usage["maps"],
            json!({"state_rows":10,"output_rows":7,
            "bytes":2_138_112,"work":2_158_672})
        );
        let live = transaction(3, vec![insert(Row::C(2, "S".into()))]);
        next.apply_bound(&mut engine, &live, &id, 1)?;
        assert_eq!(&engine.counters.json()["replacement"], usage);
        Ok(())
    }

    #[tokio::test]
    async fn overlap_freezes_only_r3_and_restores_filtered_state() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = Db::open("overlap-test", store.clone()).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        engine.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        let mut state = State::new_overlap("a:1".into(), 5);
        let seed = transaction(
            1,
            vec![
                insert(Row::C(1, "North".into())),
                insert(Row::O(1, 1, 4000)),
                insert(Row::O(2, 1, 4000)),
                insert(Row::O(3, 9, -100)),
            ],
        );
        db.write(state.apply(&mut engine, &seed)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(state.read("r2")["rows"], json!([["North", 2]]));
        assert_eq!(state.read("r3")["rows"], json!([["North", "8000"]]));
        assert_eq!(state.read("r4")["rows"], json!([["North", 2]]));
        let overflow = transaction(2, vec![update(Row::O(1, 1, 4000), Row::O(1, 1, 7000))]);
        db.write(state.apply(&mut engine, &overflow)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(state.read("r3"), json!({"error":"quarantined"}));
        assert_eq!(state.read("r3 stale")["rows"], json!([["North", "8000"]]));
        assert_eq!(state.read("sales")["rows"], json!([["North", 2, "11000"]]));
        let reversal = transaction(
            3,
            vec![
                update(Row::O(1, 1, 7000), Row::O(1, 1, -500)),
                insert(Row::C(9, "West".into())),
            ],
        );
        db.write(state.apply(&mut engine, &reversal)?)
            .await?
            .await_durable()
            .await?;
        db.close().await?;
        let db = Db::open("overlap-test", store).await?;
        let mut cold = fresh(&plan, &schemas);
        cold.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        let mut restored = State::restore_overlap(&db, &mut cold, 5).await?;
        assert_eq!(
            restored.read("r3 stale")["rows"],
            json!([["North", "8000"]])
        );
        assert_eq!(restored.read("r4")["rows"], json!([["North", 1]]));
        assert_eq!(
            restored.read("sales")["rows"],
            json!([["North", 2, "3500"], ["West", 1, "-100"]])
        );
        let next = transaction(4, vec![update(Row::O(3, 9, -100), Row::O(3, 9, 100))]);
        db.write(restored.apply(&mut cold, &next)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(
            restored.read("r4")["rows"],
            json!([["North", 1], ["West", 1]])
        );
        assert_eq!(
            restored.read("r5")["rows"],
            json!([["North", "4000"], ["West", "100"]])
        );
        assert_eq!(restored.read("r3 stale")["cut"], json!(1));
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn overlap_full_capacity_with_escaped_region_keys_reopens() -> Outcome<()> {
        let db = Db::open("overlap-escaped", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        engine.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        let mut state = State::new_overlap("a:1".into(), 5);
        db.write(state.apply(&mut engine, &transaction(1, vec![]))?)
            .await?
            .await_durable()
            .await?;
        for id in 1..=128 {
            let region = format!("{id:03}{}", "\u{1}".repeat(29));
            let tx = transaction(
                id + 1,
                vec![
                    insert(Row::C(id as i64, region)),
                    insert(Row::O(id as i64, id as i64, 1)),
                ],
            );
            db.write(state.apply(&mut engine, &tx)?)
                .await?
                .await_durable()
                .await?;
        }
        let mut cold = fresh(&plan, &schemas);
        cold.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        let restored = State::restore_overlap(&db, &mut cold, 5).await?;
        assert_eq!(cold.counters.json()["recovery_source_rows"], 770);
        assert_eq!(cold.counters.json()["recovery_result_rows"], 3072);
        assert_eq!(restored.read("r5")["rows"].as_array().unwrap().len(), 128);
        let mut pin = super::super::Pin::None;
        assert_eq!(pin.read(&restored, "begin"), json!({"ok":true}));
        assert_eq!(
            pin.read(&restored, "r5")["rows"].as_array().unwrap().len(),
            128
        );
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn overlap_initial_failure_keeps_healthy_results_and_rejects_wrong_definition()
    -> Outcome<()> {
        let db = Db::open("overlap-initial", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        engine.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        let mut state = State::new_overlap("a:1".into(), 5);
        let seed = transaction(
            1,
            vec![
                insert(Row::C(1, "North".into())),
                insert(Row::O(1, 1, 6000)),
                insert(Row::O(2, 1, 6000)),
            ],
        );
        db.write(state.apply(&mut engine, &seed)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(state.read("sales")["rows"], json!([["North", 2, "12000"]]));
        assert_eq!(state.read("r3"), json!({"error":"quarantined"}));
        assert_eq!(state.read("r3 stale")["error"], "no prior result");
        let mut cold = fresh(&plan, &schemas);
        cold.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        let mut restored = State::restore_overlap(&db, &mut cold, 5).await?;
        let next = transaction(2, vec![update(Row::O(1, 1, 6000), Row::O(1, 1, 1000))]);
        db.write(restored.apply(&mut cold, &next)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(
            restored.read("sales")["rows"],
            json!([["North", 2, "7000"]])
        );
        assert_eq!(restored.read("r3 stale")["error"], "no prior result");
        db.put(
            b"catalog",
            to_vec(&(OVERLAP_CATALOG, "wrong definition", "a:1"))?,
        )
        .await?;
        let mut cold = fresh(&plan, &schemas);
        cold.filtered = Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "filtered plan")?);
        assert!(State::restore_overlap(&db, &mut cold, 5).await.is_err());
        db.close().await?;
        Ok(())
    }

    fn fresh<'a>(plan: &'a rock_algebra::Plan, schemas: &[RelationSchema; 2]) -> Engine<'a> {
        Engine {
            sales: JoinCountEngine::new(plan, LIMITS).unwrap(),
            filtered: None,
            schemas: schemas.clone(),
            counters: super::super::counters::Counters::default(),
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
            note: None,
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
