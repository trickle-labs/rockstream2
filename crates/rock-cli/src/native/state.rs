//! One SlateDB batch for a complete input cut and both group outcomes.
//! Only the latest receipt and current indexed images survive.
use super::{Change, Outcome, Row, SourceEnd, Tx};
use ring::digest;
use rock_core::{
    Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::JoinCountEngine;
use rock_meta::RelationSchema;
use serde_json::{from_slice, json, to_vec};
use slatedb::{Db, WriteBatch};
use std::collections::{BTreeMap, BTreeSet};

mod delivery;
pub(super) use delivery::Target;
pub(super) mod direct;
pub(super) mod lifecycle;
mod replacement;
mod seal;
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
pub(super) const MAX_TX_CHANGES: usize = 32;
pub(super) const MS147_SOURCE_ROWS: usize = 1_024;
pub(super) const MS147_MAX_ORDERS: usize = lifecycle::ROWS;
pub(super) const SALES128_MAX_ORDERS: usize = 128;
// A valid transaction can add each changed key before removing its old rows.
const MAX_TRANSIENT_ROWS: usize = MAX_ROWS + MAX_TX_CHANGES;
const MS147_TRANSIENT_ROWS: usize = MS147_SOURCE_ROWS + MAX_TX_CHANGES;
const HYDRATION_BATCH: usize = 8;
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
pub(super) const MAX_OVERLAP_HEAD: usize = 512 * 1024;
const MAX_RECORD: usize = 1024;
const MAX_COMMIT_ROWS: usize = super::recovery_tail::MAX_BATCH_ROWS;
pub(super) const MS147_SOURCE_BYTES: usize = 64 << 10;
const MS147_SEED_DOMAIN: &[u8] = b"rockstream/ms147/seed/v1\0";

pub(super) fn count_batch_row(rows: &mut usize) -> Outcome<()> {
    count_batch_row_with_limit(rows, MAX_COMMIT_ROWS)
}

pub(super) fn count_batch_row_with_limit(rows: &mut usize, limit: usize) -> Outcome<()> {
    let next = rows.checked_add(1).ok_or("batch row count")?;
    if next > limit {
        return Err("batch row bound".into());
    }
    *rows = next;
    Ok(())
}
// 288 transient map entries admit at most 9 binary-tree levels with 11 keys per node.
const MAX_BTREE_COMPARE_STEPS: usize =
    11 * (usize::BITS - MAX_TRANSIENT_ROWS.leading_zeros()) as usize;
const MS147_BTREE_COMPARE_STEPS: usize =
    11 * (usize::BITS - MS147_TRANSIENT_ROWS.leading_zeros()) as usize;
// Four duplicate checks, four map inserts, and eight restore comparisons per row.
const MAX_RESTORE_MAP_LOOKUPS_PER_ROW: usize = 16;
const MAX_RESTORE_KEY_BYTES: usize = 32;
const MAX_HEAD_VALIDATE_WORK: usize = MAX_TRANSIENT_ROWS
    * MAX_RESTORE_MAP_LOOKUPS_PER_ROW
    * MAX_BTREE_COMPARE_STEPS
    * MAX_RESTORE_KEY_BYTES
    + MAX_TRANSIENT_ROWS * MAX_BTREE_COMPARE_STEPS * 48
    + 64 * MAX_BTREE_COMPARE_STEPS * 9;

struct RejectExtra(&'static str);

impl<'de> serde::de::DeserializeSeed<'de> for RejectExtra {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, _: D) -> std::result::Result<(), D::Error> {
        Err(serde::de::Error::custom(self.0))
    }
}

pub(super) fn head_restore_work(bytes: usize) -> Outcome<usize> {
    bytes
        .checked_mul(3)
        .and_then(|n| n.checked_add(MAX_HEAD_VALIDATE_WORK))
        .ok_or_else(|| "head work overflow".into())
}

pub(super) fn record_restore_work_for_format(
    key_bytes: usize,
    value_bytes: usize,
    format: super::NativeFormat,
) -> Outcome<usize> {
    let steps = if format == super::NativeFormat::Ms147 {
        MS147_BTREE_COMPARE_STEPS
    } else {
        MAX_BTREE_COMPARE_STEPS
    };
    record_restore_work_with_steps(key_bytes, value_bytes, steps)
}

fn record_restore_work_with_steps(
    key_bytes: usize,
    value_bytes: usize,
    steps: usize,
) -> Outcome<usize> {
    key_bytes
        .checked_add(value_bytes)
        .and_then(|n| n.checked_mul(5))
        .and_then(|n| {
            key_bytes
                .checked_add(32)
                .and_then(|k| k.checked_mul(steps))
                .and_then(|m| n.checked_add(m))
        })
        .ok_or_else(|| "record work overflow".into())
}

pub(super) fn bounded_sequence<'de, D, T, const N: usize>(
    deserializer: D,
) -> std::result::Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    struct Visitor<T, const N: usize>(std::marker::PhantomData<T>);
    impl<'de, T: serde::Deserialize<'de>, const N: usize> serde::de::Visitor<'de> for Visitor<T, N> {
        type Value = Vec<T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("bounded sequence")
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut result = Vec::new();
            loop {
                if result.len() == N {
                    seq.next_element_seed(RejectExtra("sequence capacity"))?;
                    return Ok(result);
                }
                let Some(value) = seq.next_element()? else {
                    return Ok(result);
                };
                result.push(value);
            }
        }
    }
    deserializer.deserialize_seq(Visitor::<T, N>(std::marker::PhantomData))
}

pub(super) fn bounded_optional_sequence<'de, D, T, const N: usize>(
    deserializer: D,
) -> std::result::Result<Option<Vec<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    bounded_sequence::<D, T, N>(deserializer).map(Some)
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn restore_receipt_preimage(prior: &mut BTreeMap<[u8; 9], Row>, row: &Row) -> Outcome<()> {
    let len = prior.len();
    match prior.entry(row.key()) {
        std::collections::btree_map::Entry::Occupied(_) => Err("receipt preimage".into()),
        std::collections::btree_map::Entry::Vacant(_) if len >= MAX_TRANSIENT_ROWS => {
            Err("receipt parent".into())
        }
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(row.clone());
            Ok(())
        }
    }
}

fn insert_source_image(
    images: &mut BTreeMap<[u8; 9], Row>,
    row: Row,
    transient_limit: usize,
) -> Outcome<()> {
    let len = images.len();
    match images.entry(row.key()) {
        std::collections::btree_map::Entry::Occupied(_) => Err("duplicate key".into()),
        std::collections::btree_map::Entry::Vacant(_) if len >= transient_limit => {
            Err("source capacity".into())
        }
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(row);
            Ok(())
        }
    }
}

fn bounded_receipt<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<(SourceEnd, u32, Vec<Change>), D::Error> {
    #[derive(serde::Deserialize)]
    struct Changes(
        #[serde(deserialize_with = "bounded_sequence::<_, _, MAX_TX_CHANGES>")] Vec<Change>,
    );
    let (end, xid, changes) =
        <(SourceEnd, u32, Changes) as serde::Deserialize>::deserialize(deserializer)?;
    Ok((end, xid, changes.0))
}

fn bounded_result_map<'de, D, V>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: serde::Deserialize<'de>,
{
    bounded_region_map::<D, V, MAX_ROWS>(deserializer)
}

pub(super) fn bounded_region_map<'de, D, V, const N: usize>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: serde::Deserialize<'de>,
{
    struct Visitor<V, const N: usize>(std::marker::PhantomData<V>);
    impl<'de, V: serde::Deserialize<'de>, const N: usize> serde::de::Visitor<'de> for Visitor<V, N> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("bounded result map")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut result = BTreeMap::new();
            while result.len() < N {
                let Some(key) = map.next_key::<String>()? else {
                    return Ok(result);
                };
                if key.len() > 32 || key.contains('\0') {
                    return Err(serde::de::Error::custom("invalid result map"));
                }
                match result.entry(key) {
                    std::collections::btree_map::Entry::Occupied(_) => {
                        return Err(serde::de::Error::custom("invalid result map"));
                    }
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(map.next_value()?);
                    }
                }
            }
            map.next_key_seed(RejectExtra("invalid result map"))?;
            Ok(result)
        }
    }
    deserializer.deserialize_map(Visitor::<V, N>(std::marker::PhantomData))
}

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

type Sale = (String, i64, i128);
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
    Ok((region.clone(), *n, cents))
}

impl Engine<'_> {
    pub(super) fn init_work(&self) -> Outcome<usize> {
        self.filtered
            .as_ref()
            .map_or(Ok(self.sales.init_work()), |other| {
                self.sales
                    .init_work()
                    .checked_add(other.init_work())
                    .ok_or_else(|| "engine init work overflow".into())
            })
    }

    pub(super) fn take_init_work(&mut self) -> Outcome<usize> {
        let sales = self.sales.take_init_work();
        match &mut self.filtered {
            Some(other) => sales
                .checked_add(other.take_init_work())
                .ok_or_else(|| "engine init work overflow".into()),
            None => Ok(sales),
        }
    }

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
        let result = self
            .sales
            .apply_bounded_work(
                self.sales.epoch(),
                &customers,
                &orders,
                self.counters.work_limit(),
            )
            .map(|_| ());
        self.counters.charge_work(self.sales.last_work())?;
        result.map_err(|e| format!("W1-G admission: {e:?}"))?;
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
    #[serde(default, skip_serializing_if = "is_false")]
    ms146: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    ms147: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    sales128: bool,
    pub cut: SourceEnd,
    pub sequence: Sequence,
    #[serde(deserialize_with = "bounded_receipt")]
    receipt: (SourceEnd, u32, Vec<Change>),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed: Option<SeedReceipt>,
    orders_cut: SourceEnd,
    // The only deterministic failure in this definition is 22003. Rebuild required.
    pub failed: Option<SourceEnd>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    overlap: Option<Overlap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<Binding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lifecycle: Option<lifecycle::Lifecycle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery: Option<delivery::Delivery>,
    #[serde(skip)]
    pub(in crate::native) subscription_grants: super::subscription::Grants,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    direct: Option<direct::Direct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seal: Option<[u8; 32]>,
    #[serde(skip)]
    wal_sizes: [usize; 3],
    #[serde(skip)]
    pub source: String,
    #[serde(skip)]
    images: BTreeMap<[u8; 9], Row>,
    #[serde(skip)]
    live_source_bytes: usize,
    #[serde(skip)]
    live_order_count: usize,
    #[serde(skip)]
    batch_rows: usize,
    #[serde(skip)]
    wal_rows: usize,
    #[serde(skip)]
    sales: BTreeMap<String, (i64, String)>,
    #[serde(skip)]
    paired: BTreeMap<i64, (i64, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SeedReceipt {
    pub(super) count: usize,
    pub(super) encoded_bytes: usize,
    pub(super) digest: [u8; 32],
}

#[derive(Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Overlap {
    mode: u8,
    r3_cut: SourceEnd,
    r3_failed: Option<SourceEnd>,
    #[serde(deserialize_with = "bounded_result_map")]
    r2: BTreeMap<String, i64>,
    #[serde(deserialize_with = "bounded_result_map")]
    r3: BTreeMap<String, String>,
    #[serde(deserialize_with = "bounded_result_map")]
    r4: BTreeMap<String, i64>,
    #[serde(deserialize_with = "bounded_result_map")]
    r5: BTreeMap<String, String>,
}

fn key(table: u8, id: i64) -> [u8; 9] {
    let mut out = [table; 9];
    out[1..].copy_from_slice(&id.to_be_bytes());
    out
}

impl Row {
    pub(super) fn validate(&self) -> Outcome<()> {
        match self {
            Self::C(_, s) if s.len() <= 32 && !s.contains('\0') => {}
            Self::O(_, _, n) => {
                amount(*n)?;
            }
            _ => return Err("invalid source image".into()),
        }
        Ok(())
    }

    pub(super) fn key(&self) -> [u8; 9] {
        match self {
            Self::C(id, _) => key(b'C', *id),
            Self::O(id, _, _) => key(b'O', *id),
        }
    }
}

#[cfg(test)]
pub(super) fn seed_receipt_from_rows<'a>(
    rows: impl IntoIterator<Item = &'a Row>,
) -> Outcome<SeedReceipt> {
    seed_receipt_from_rows_with_order_limit(rows, MS147_MAX_ORDERS)
}

pub(super) fn seed_receipt_from_rows_with_order_limit<'a>(
    rows: impl IntoIterator<Item = &'a Row>,
    max_orders: usize,
) -> Outcome<SeedReceipt> {
    let mut images: Vec<_> = rows.into_iter().collect();
    images.sort_unstable_by_key(|row| row.key());
    if images.len() > MS147_SOURCE_ROWS
        || images.windows(2).any(|pair| pair[0].key() >= pair[1].key())
    {
        return Err("MS-147 seed row capacity".into());
    }
    let count = images.len();
    let mut orders = 0usize;
    let mut context = digest::Context::new(&digest::SHA256);
    context.update(MS147_SEED_DOMAIN);
    context.update(&u64::try_from(images.len())?.to_be_bytes());
    let mut encoded_bytes = 0usize;
    let mut values = Vec::with_capacity(images.len());
    for image in images {
        image.validate()?;
        if matches!(image, Row::O(..)) {
            orders = orders.checked_add(1).ok_or("MS-147 order count overflow")?;
            if orders > max_orders {
                return Err("MS-147 order capacity".into());
            }
        }
        let key = image.key();
        let value = to_vec(image)?;
        encoded_bytes = encoded_bytes
            .checked_add(key.len())
            .and_then(|n| n.checked_add(value.len()))
            .filter(|&bytes| bytes <= MS147_SOURCE_BYTES)
            .ok_or("MS-147 seed byte capacity")?;
        values.push((key, value));
    }
    context.update(&u64::try_from(encoded_bytes)?.to_be_bytes());
    for (key, value) in values {
        context.update(&u32::try_from(key.len())?.to_be_bytes());
        context.update(&key);
        context.update(&u32::try_from(value.len())?.to_be_bytes());
        context.update(&value);
    }
    Ok(SeedReceipt {
        count,
        encoded_bytes,
        digest: context.finish().as_ref().try_into()?,
    })
}

fn seed_receipt(changes: &[Change], max_orders: usize) -> Outcome<SeedReceipt> {
    let rows = changes
        .iter()
        .map(|change| {
            if change.old.is_some() || change.note.is_some() {
                return Err("MS-147 initial preimage".into());
            }
            change.new.as_ref().ok_or("MS-147 empty mutation".into())
        })
        .collect::<Outcome<Vec<_>>>()?;
    seed_receipt_from_rows_with_order_limit(rows, max_orders)
}

impl State {
    pub(in crate::native) fn ms146(&self) -> bool {
        self.ms146 || self.ms147
    }

    pub(in crate::native) fn format(&self) -> Outcome<super::NativeFormat> {
        match (self.ms146, self.ms147) {
            (false, false) => Ok(super::NativeFormat::Legacy),
            (true, false) => Ok(super::NativeFormat::Ms146),
            (false, true) => Ok(super::NativeFormat::Ms147),
            (true, true) => Err("invalid keyed state format".into()),
        }
    }

    pub(in crate::native) fn ms147(&self) -> bool {
        self.ms147
    }

    pub(in crate::native) fn sales128(&self) -> bool {
        self.sales128
    }

    pub(super) fn order_limit(&self) -> usize {
        if self.sales128 {
            SALES128_MAX_ORDERS
        } else {
            MS147_MAX_ORDERS
        }
    }

    pub(super) fn orders_cut_zero(&self) -> bool {
        self.orders_cut == SourceEnd(0)
    }

    pub(in crate::native) fn init_sales128(&mut self) -> Outcome<()> {
        if !self.ms147
            || self.sequence.0 != 0
            || !self.delivering()
            || self.direct.is_some()
            || crate::native::subscription::target() != Target::Sales
            || matches!(
                self.application_query(),
                None | Some(rock_sql::ApplicationQuery::Anti | rock_sql::ApplicationQuery::NotIn)
            )
        {
            return Err("invalid sales128 initialization".into());
        }
        self.sales128 = true;
        Ok(())
    }

    pub(in crate::native) fn init_ms146(&mut self) -> Outcome<()> {
        if self.sequence.0 != 0
            || !self.delivering()
            || self.application_query().is_none()
            || self.direct.is_some()
            || self.ms147
        {
            return Err("invalid ms146 initialization".into());
        }
        self.ms146 = true;
        self.init_ms146_lifecycle()?;
        Ok(())
    }

    pub(in crate::native) fn init_ms147(&mut self) -> Outcome<()> {
        if self.sequence.0 != 0
            || !self.delivering()
            || self.application_query().is_none()
            || self.direct.is_some()
            || self.ms146
        {
            return Err("invalid ms147 initialization".into());
        }
        self.ms147 = true;
        self.init_ms146_lifecycle()?;
        Ok(())
    }

    pub(super) fn source_limit(&self) -> usize {
        if self.ms147 {
            MS147_SOURCE_ROWS
        } else if self.online() || self.delivering() {
            lifecycle::ROWS
        } else {
            MAX_ROWS
        }
    }

    pub(super) fn transient_limit(&self) -> usize {
        if self.ms147 {
            MS147_TRANSIENT_ROWS
        } else {
            MAX_TRANSIENT_ROWS
        }
    }

    pub(super) fn batch_row_limit(&self) -> usize {
        if self.ms147 {
            super::recovery_tail::MS147_MAX_BATCH_ROWS
        } else {
            MAX_COMMIT_ROWS
        }
    }

    pub(in crate::native) fn source_rows(&self) -> usize {
        self.images.len()
    }

    pub(super) fn seed_receipt(&self) -> Option<&SeedReceipt> {
        self.seed.as_ref()
    }

    pub(super) fn order_images(&self) -> impl Iterator<Item = (i64, i64, i64)> + '_ {
        let start = [b'O', 0, 0, 0, 0, 0, 0, 0, 0];
        let end = [b'O', 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
        self.images
            .range(start..=end)
            .filter_map(|(_, row)| match row {
                Row::O(id, customer, cents) => Some((*id, *customer, *cents)),
                Row::C(..) => None,
            })
    }

    fn catalog_name(&self, name: &str) -> String {
        if self.sales128 {
            format!(
                "{name}/ms147-v1/{}/{:?}/agg128-v1",
                self.application_query().map_or(0, |q| q.id()),
                crate::native::subscription::target()
            )
        } else if self.ms147 {
            format!(
                "{name}/ms147-v1/{}/{:?}",
                self.application_query().map_or(0, |q| q.id()),
                crate::native::subscription::target()
            )
        } else if self.ms146 {
            format!(
                "{name}/ms146-v1/{}/{:?}",
                self.application_query().map_or(0, |q| q.id()),
                crate::native::subscription::target()
            )
        } else if self.delivering() {
            format!(
                "{name}/ms140-v2/{}/{:?}",
                self.application_query().map_or(0, |q| q.id()),
                crate::native::subscription::target()
            )
        } else if let Some(q) = self.application_query() {
            format!("{name}/application-v1/{}", q.id())
        } else if self.online() {
            format!("{name}/region-count-v1")
        } else {
            name.to_owned()
        }
    }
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

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn ms148_receipt(&self) -> serde_json::Value {
        serde_json::json!({
            "receipt": self.receipt, "rows": self.images.len(), "bytes": self.live_source_bytes,
            "wal_rows": self.wal_rows, "batch_rows": self.batch_rows,
        })
    }

    pub(super) fn batch_rows(&self) -> usize {
        self.batch_rows
    }

    pub(super) fn wal_rows(&self) -> usize {
        self.wal_rows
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

    pub(super) fn validate_boundary(&self) -> Outcome<SourceEnd> {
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
            || (!self.ms147 && changes.len() > MAX_TX_CHANGES)
            || self.ms147 && (!initial && changes.len() > MAX_TX_CHANGES)
            || self.ms147 && self.seed.is_some() != initial
            || !self.ms147 && self.seed.is_some()
        {
            return Err("invalid boundary receipt".into());
        }
        if self.ms147 && initial && !changes.is_empty() {
            return Err("unexpected MS-147 seed receipt changes".into());
        }
        if self.ms147 && initial {
            let seed = self.seed.as_ref().ok_or("missing MS-147 seed receipt")?;
            if seed.count > MS147_SOURCE_ROWS
                || seed.encoded_bytes > MS147_SOURCE_BYTES
                || (seed.count == 0) != (seed.encoded_bytes == 0)
            {
                return Err("MS-147 seed receipt capacity".into());
            }
        }
        if self.delivering() {
            Self::check_delivery_notes(changes)?;
        }
        Self::validate_mutations(changes, initial, !initial && self.mapping_version() == 2)?;
        Ok(SourceEnd(snapshot))
    }

    fn check_delivery_notes(changes: &[Change]) -> Outcome<()> {
        if changes.iter().any(|change| {
            change
                .note
                .as_ref()
                .is_some_and(|(old, new)| old.iter().chain(new.iter()).any(|s| s.len() > 32))
        }) {
            return Err("delivery note limit".into());
        }
        Ok(())
    }

    fn validate_mutations(changes: &[Change], initial: bool, mapped: bool) -> Outcome<()> {
        Self::validate_notes(changes, mapped)?;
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
                row.validate()?;
            }
        }
        Ok(())
    }

    // Any error here or while writing the batch is terminal. The owner
    // discards both maps and engine before selecting another read or input.
    pub fn apply(&mut self, engine: &mut Engine<'_>, tx: &Tx) -> Outcome<WriteBatch> {
        if self.source.starts_with("ms110:") {
            let initial_bytes = if self.ms147 {
                MS147_SOURCE_BYTES
            } else {
                16 * 1024
            };
            let initial_rows = if self.ms147 {
                MS147_SOURCE_ROWS
            } else {
                MAX_TX_CHANGES
            };
            if self.sequence.0 != 0 || tx.bytes > initial_bytes || tx.changes.len() > initial_rows {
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
        let mut batch_rows = 0usize;
        let mut wal_rows = 0usize;
        let mut put_bytes = 0usize;
        let batch_limit = self.batch_row_limit();
        let transient_limit = self.transient_limit();
        let add_put = |put_bytes: &mut usize, len: usize| -> Outcome<()> {
            *put_bytes = put_bytes.checked_add(len).ok_or("counter overflow")?;
            Ok(())
        };
        let add_wal = |wal_rows: &mut usize, count: usize| -> Outcome<()> {
            *wal_rows = wal_rows.checked_add(count).ok_or("batch row count")?;
            Ok(())
        };
        self.batch_rows = 0;
        self.wal_rows = 0;
        if tx.lsn < self.cut {
            return Err("expired receipt".into());
        }
        Self::validate_notes(
            &tx.changes,
            self.sequence.0 != 0 && self.mapping_version() == 2,
        )?;
        if self.sequence.0 != 0 && tx.lsn == self.cut {
            let same = if self.ms147 && self.sequence.0 == 1 {
                seed_receipt(&tx.changes, self.order_limit())
                    .is_ok_and(|seed| Some(seed) == self.seed)
            } else {
                tx.changes == self.receipt.2
            };
            return if tx.xid == self.receipt.1 && same {
                Ok(batch)
            } else {
                Err("conflicting replay".into())
            };
        }
        if self.delivering() {
            Self::check_delivery_notes(&tx.changes)?;
        }
        let parent = self.cut;
        self.cut = tx.lsn;
        self.sequence.0 = self.sequence.0.checked_add(1).ok_or("sequence overflow")?;
        self.receipt = (
            tx.lsn,
            tx.xid,
            if self.ms147 && self.sequence.0 == 1 {
                self.seed = Some(seed_receipt(&tx.changes, self.order_limit())?);
                Vec::new()
            } else {
                if self.ms147 {
                    self.seed = None;
                }
                tx.changes.clone()
            },
        );
        self.validate_boundary()?;
        if parent.0 == 0 && prior.is_none() {
            let (catalog, sql) = if self.overlap.is_some() {
                (OVERLAP_CATALOG, OVERLAP_SQL)
            } else {
                (CATALOG, crate::VIEW_SQL)
            };
            let name = self.catalog_name(catalog);
            let catalog = to_vec(&(name, sql, &self.source))?;
            if catalog.len() > MAX_RECORD {
                return Err("catalog capacity".into());
            }
            count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
            add_wal(&mut wal_rows, 1)?;
            add_put(&mut put_bytes, catalog.len())?;
            batch.put(b"catalog", catalog);
        }
        let mut touched = BTreeSet::new();
        let mut touched_source = BTreeSet::new();
        for change in &tx.changes {
            if let Some(old) = &change.old {
                engine.counters.source(1)?;
                let old_key = old.key();
                if self.images.remove(&old_key).as_ref() != Some(old) {
                    return Err("wrong old image".into());
                }
                if matches!(old, Row::O(..)) {
                    self.live_order_count = self
                        .live_order_count
                        .checked_sub(1)
                        .ok_or("order count underflow")?;
                }
                let old_bytes = old_key
                    .len()
                    .checked_add(to_vec(old)?.len())
                    .ok_or("source byte overflow")?;
                self.live_source_bytes = self
                    .live_source_bytes
                    .checked_sub(old_bytes)
                    .ok_or("source byte underflow")?;
                count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
                if touched_source.insert(old_key) {
                    add_wal(&mut wal_rows, 1)?;
                }
                batch.delete(old_key);
            }
            if let Some(new) = &change.new {
                engine.counters.source(1)?;
                let new_key = new.key();
                insert_source_image(&mut self.images, new.clone(), transient_limit)?;
                if matches!(new, Row::O(..)) {
                    self.live_order_count = self
                        .live_order_count
                        .checked_add(1)
                        .ok_or("order count overflow")?;
                }
                let encoded = to_vec(new)?;
                let new_bytes = new_key
                    .len()
                    .checked_add(encoded.len())
                    .ok_or("source byte overflow")?;
                self.live_source_bytes = self
                    .live_source_bytes
                    .checked_add(new_bytes)
                    .ok_or("source byte overflow")?;
                count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
                if touched_source.insert(new_key) {
                    add_wal(&mut wal_rows, 1)?;
                }
                add_put(&mut put_bytes, encoded.len())?;
                batch.put(new_key, encoded);
            }
            if let Some(Row::O(id, _, _)) = change.old.as_ref().or(change.new.as_ref()) {
                touched.insert(*id);
            }
        }
        if self.images.len() > self.source_limit() {
            return Err("source capacity".into());
        }
        if self.ms147 {
            if self.live_order_count > self.order_limit() {
                return Err("MS-147 order capacity".into());
            }
            if self.live_source_bytes > MS147_SOURCE_BYTES {
                return Err("MS-147 source byte capacity".into());
            }
        }
        let delta = engine.advance(&tx.changes)?.to_vec();
        if delta.iter().any(|(_, w)| !matches!(*w, -1 | 1)) {
            return Err("invalid sales delta support".into());
        }
        let mut touched_sales = BTreeSet::new();
        for sign in [-1, 1] {
            for (r, w) in &delta {
                if *w != sign {
                    continue;
                }
                let (region, n, cents) = sale(r)?;
                let cents = cents.to_string();
                engine.counters.result(0, 1)?;
                let k = format!("S{region}");
                if sign < 0 {
                    if self.sales.remove(&region) != Some((n, cents)) {
                        return Err("wrong previous result".into());
                    }
                    count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
                    if touched_sales.insert(k.clone()) {
                        add_wal(&mut wal_rows, 1)?;
                    }
                    batch.delete(k);
                } else {
                    let encoded = to_vec(&(n, &cents))?;
                    count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
                    if touched_sales.insert(k.clone()) {
                        add_wal(&mut wal_rows, 1)?;
                    }
                    add_put(&mut put_bytes, encoded.len())?;
                    batch.put(k, encoded);
                    if self.sales.insert(region, (n, cents)).is_some() {
                        return Err("duplicate sales result".into());
                    }
                }
            }
        }
        if self.overlap.is_some() {
            self.update_overlap(engine, tx, &delta)?;
        }
        if !self.sales128 && self.failed.is_none() {
            let paired_written = self.project(
                &mut batch,
                &mut batch_rows,
                batch_limit,
                &mut put_bytes,
                touched,
                &mut engine.counters,
            )?;
            add_wal(&mut wal_rows, paired_written)?;
        }
        if let Some(prior) = prior {
            let before_rows = batch_rows;
            self.finish_replacement(prior, &mut batch, &mut engine.counters, &mut batch_rows)?;
            add_wal(
                &mut wal_rows,
                batch_rows
                    .checked_sub(before_rows)
                    .ok_or("batch row count")?,
            )?;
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
        self.advance_view(parent)?;
        if self.delivering() {
            self.advance_delivery(super::subscription::now()?)?;
        }
        self.validate_lifecycle(self.counts())?;
        let head = if self.pending() {
            match self.try_encode_head()? {
                Some(head) if head.len() <= self.head_limit() => head,
                _ => {
                    self.cancel_in_source_batch()?;
                    self.validate_lifecycle(self.counts())?;
                    self.encode_head()?
                }
            }
        } else {
            self.encode_head()?
        };
        // Emit b'B' snapshot tombstones after any inline capacity cancellation
        // (advance_view !b.fits, plus defense-in-depth after cancel_in_source_batch).
        let tombstones = self.emit_snapshot_tombstones(&mut batch, &mut batch_rows)?;
        add_wal(&mut wal_rows, tombstones)?;
        engine.counters.head_bytes(head.len())?;
        add_put(&mut put_bytes, head.len())?;
        engine.counters.data_commit(put_bytes)?;
        let head_limit = self.head_limit();
        if head.len() > head_limit {
            return Err("head capacity".into());
        }
        count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
        add_wal(&mut wal_rows, 1)?;
        batch.put(b"0head", head);
        self.batch_rows = batch_rows;
        self.wal_rows = wal_rows;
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
                    let (region, _, cents) = sale(row)?;
                    if *weight == 1 && !(-9999..=9999).contains(&cents) {
                        overflow = true;
                    }
                    changes.push((region, cents.to_string(), *weight));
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
                    let cents = cents.to_string();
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
        batch_rows: &mut usize,
        batch_limit: usize,
        put_bytes: &mut usize,
        ids: BTreeSet<i64>,
        counters: &mut super::counters::Counters,
    ) -> Outcome<usize> {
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
                    return Ok(0);
                };
                Some((*n, i64::try_from(v.coefficient())?))
            } else {
                None
            };
            staged.push((id, value));
        }
        let written = staged.len();
        for (id, value) in staged {
            counters.result(5, 1)?;
            let k = key(b'P', id);
            if let Some(pair) = value {
                self.paired.insert(id, pair);
                let encoded = to_vec(&pair)?;
                count_batch_row_with_limit(batch_rows, batch_limit)?;
                *put_bytes = put_bytes
                    .checked_add(encoded.len())
                    .ok_or("counter overflow")?;
                batch.put(k, encoded);
            } else {
                self.paired.remove(&id);
                count_batch_row_with_limit(batch_rows, batch_limit)?;
                batch.delete(k);
            }
        }
        self.orders_cut = self.cut;
        Ok(written)
    }

    #[cfg(test)]
    pub(in crate::native) fn result_for_test(&self, cmd: &str) -> serde_json::Value {
        self.result(cmd)
    }

    #[cfg(test)]
    pub(in crate::native) fn counts_for_test(&self) -> [usize; 3] {
        self.counts()
    }

    #[cfg(test)]
    pub(in crate::native) fn live_source_bytes_for_test(&self) -> usize {
        self.live_source_bytes
    }

    #[cfg(test)]
    pub(in crate::native) fn verify_for_test(&self, engine: &mut Engine<'_>) -> Outcome<()> {
        self.verify(engine)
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
            "orders" | "orders stale" if self.sales128 => json!({"error":"unsupported command"}),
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

    pub(super) async fn restore_overlap_ms146_with_capture(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: Option<u8>,
        format: super::NativeFormat,
        raw_capture: Option<&mut super::recovery_tail::RawRestoreCapture>,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request_inner(db, engine, mode, None, false, format, raw_capture)
            .await
    }

    pub async fn restore(db: &Db, engine: &mut Engine<'_>) -> Outcome<Self> {
        Self::restore_mode_for_request_inner(
            db,
            engine,
            None,
            None,
            false,
            super::NativeFormat::Legacy,
            None,
        )
        .await
    }

    #[cfg(test)]
    pub async fn restore_mode(db: &Db, engine: &mut Engine<'_>, mode: Option<u8>) -> Outcome<Self> {
        Self::restore_mode_for_request_inner(
            db,
            engine,
            mode,
            None,
            false,
            super::NativeFormat::Legacy,
            None,
        )
        .await
    }

    pub async fn restore_mode_ms146(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: Option<u8>,
        format: super::NativeFormat,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request_inner(db, engine, mode, None, false, format, None).await
    }

    #[cfg(test)]
    pub async fn restore_mode_for_request(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: Option<u8>,
        request: Option<&Request>,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request_inner(
            db,
            engine,
            mode,
            request,
            false,
            super::NativeFormat::Legacy,
            None,
        )
        .await
    }

    pub(super) async fn restore_mode_for_request_precharged(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: Option<u8>,
        request: &Request,
        format: super::NativeFormat,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request_inner(db, engine, mode, Some(request), true, format, None)
            .await
    }

    #[cfg(test)]
    pub(in crate::native) async fn restore_sales128_for_test(
        db: &Db,
        engine: &mut Engine<'_>,
        sales128: bool,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request_with_sales128(
            db,
            engine,
            Some(5),
            None,
            false,
            super::NativeFormat::Ms147,
            None,
            sales128,
        )
        .await
    }

    async fn restore_mode_for_request_inner(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: Option<u8>,
        request: Option<&Request>,
        init_precharged: bool,
        format: super::NativeFormat,
        raw_capture: Option<&mut super::recovery_tail::RawRestoreCapture>,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request_with_sales128(
            db,
            engine,
            mode,
            request,
            init_precharged,
            format,
            raw_capture,
            super::sales128_profile(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn restore_mode_for_request_with_sales128(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: Option<u8>,
        request: Option<&Request>,
        init_precharged: bool,
        format: super::NativeFormat,
        mut raw_capture: Option<&mut super::recovery_tail::RawRestoreCapture>,
        expected_sales128: bool,
    ) -> Outcome<Self> {
        let precharged_work = if request.is_some() {
            if !init_precharged {
                engine.counters.begin_work();
                let init_work = engine.init_work()?;
                engine.counters.charge_read_work(init_work)?;
            }
            let head_work = head_restore_work(MAX_OVERLAP_HEAD)?;
            engine.counters.charge_read_work(head_work)?;
            Some(engine.counters.work_spent())
        } else {
            None
        };
        // The head sorts first. Admit only a complete bounded image of this format.
        let mut scan = db.scan(..).await?;
        let head = scan.next().await?.ok_or("missing head")?;
        if head.key.as_ref() != b"0head" || head.value.len() > MAX_OVERLAP_HEAD {
            return Err("invalid head".into());
        }
        if let Some(cap) = raw_capture.as_deref_mut() {
            let cost = head
                .key
                .len()
                .checked_add(head.value.len())
                .ok_or("raw capture charge overflow")?;
            engine.counters.charge_read_work(cost)?;
            cap.record(head.key.as_ref(), head.value.as_ref())?;
        }
        let (mut state, counts): (Self, [usize; 3]) = from_slice(&head.value)?;
        if state.format()? != format {
            return Err("incompatible store format".into());
        }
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
            || counts[0] > state.source_limit()
            || counts[1..].iter().any(|&n| n > MAX_ROWS)
            || state.sales128 != expected_sales128
            || (state.sales128 && counts[2] != 0)
        {
            return Err("invalid head encoding or counts".into());
        }
        state.verify_seal(counts)?;
        state.validate_lifecycle(counts)?;
        let selected_request = request
            .map(|request| state.selected(request))
            .transpose()?
            .unwrap_or(false);
        if request.is_some() && !selected_request {
            engine.counters.begin_hydration();
            engine
                .counters
                .hydration_work(precharged_work.ok_or("missing restore precharge")?)?;
        }
        let mut owner = None;
        let keyed = format.keyed();
        let expected_snapshot = if keyed {
            state
                .pending_snapshot_count()
                .map(|count| (state.lifecycle_operation_id(), count))
        } else {
            None
        };
        let mut actual_snapshot: Vec<Row> = Vec::new();
        while let Some(entry) = scan.next().await? {
            let k = entry.key.as_ref();
            let v = entry.value.as_ref();
            if request.is_some() || state.online() {
                engine
                    .counters
                    .charge_read_work(record_restore_work_for_format(k.len(), v.len(), format)?)?;
            }
            if k == b"owner" {
                if state.binding.is_some() {
                    if v.len() > MAX_RECORD {
                        return Err("invalid owner capacity".into());
                    }
                    owner = Some(entry.value);
                }
                continue;
            }
            if let Some(cap) = raw_capture.as_deref_mut() {
                let cost = k
                    .len()
                    .checked_add(v.len())
                    .ok_or("raw capture charge overflow")?;
                engine.counters.charge_read_work(cost)?;
                cap.record(k, v)?;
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
                    if catalog != state.catalog_name(expected.0) || sql != expected.1 {
                        return Err("incompatible catalog".into());
                    }
                    state.source = source;
                }
                [b'B', ..] if keyed => {
                    let Some((expected_op, expected_count)) = expected_snapshot else {
                        return Err("unexpected build snapshot record".into());
                    };
                    let Some((op_id, row_key)) = lifecycle::decode_snapshot_key(k) else {
                        return Err("invalid build snapshot key".into());
                    };
                    if op_id == 0 || op_id != expected_op || actual_snapshot.len() >= expected_count
                    {
                        return Err("invalid build snapshot record".into());
                    }
                    engine.counters.recovery(1, 0)?;
                    let row: Row = from_slice(v)?;
                    row.validate()?;
                    if row_key != row.key() {
                        return Err("build snapshot identity".into());
                    }
                    if actual_snapshot
                        .last()
                        .is_some_and(|prev| prev.key() >= row.key())
                    {
                        return Err("duplicate build snapshot record".into());
                    }
                    actual_snapshot.push(row);
                }
                [b'C' | b'O', ..] if state.images.len() < counts[0] => {
                    engine.counters.recovery(1, 0)?;
                    let row: Row = from_slice(v)?;
                    row.validate()?;
                    if k != row.key() || to_vec(&row)?.as_slice() != v {
                        return Err("image identity".into());
                    }
                    let row_bytes = k.len().checked_add(v.len()).ok_or("source byte overflow")?;
                    state.live_source_bytes = state
                        .live_source_bytes
                        .checked_add(row_bytes)
                        .ok_or("source byte overflow")?;
                    if state.ms147 && state.live_source_bytes > MS147_SOURCE_BYTES {
                        return Err("MS-147 source byte capacity".into());
                    }
                    if matches!(row, Row::O(..)) {
                        state.live_order_count = state
                            .live_order_count
                            .checked_add(1)
                            .ok_or("order count overflow")?;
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
        if keyed {
            state.restore_ms146_snapshot(actual_snapshot)?;
        }
        if state.direct_mode() {
            engine.counters.charge_read_work(direct::RECEIPT_WORK)?;
        }
        state.restore_binding(owner.as_deref())?;
        let seed = state.validate_boundary()?;
        if state.binding.is_none() && !state.unbound_cuts_fit(seed) {
            return Err("inconsistent frozen cuts".into());
        }
        state.verify(engine)?;
        state.restore_view()?;
        if state.delivering() {
            state.verify_delivery_output()?;
        }
        if selected_request {
            // Keep the work cap active through the complete selected-state
            // scan and verification; subsequent ordinary work starts after it.
            engine.counters.finish_activation();
        }
        Ok(state)
    }

    #[cfg(test)]
    pub async fn restore_overlap(db: &Db, engine: &mut Engine<'_>, mode: u8) -> Outcome<Self> {
        Self::restore_mode(db, engine, Some(mode)).await
    }

    #[cfg(test)]
    pub async fn restore_overlap_ms146(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: u8,
        format: super::NativeFormat,
    ) -> Outcome<Self> {
        Self::restore_mode_ms146(db, engine, Some(mode), format).await
    }

    #[cfg(test)]
    pub async fn restore_overlap_for_request(
        db: &Db,
        engine: &mut Engine<'_>,
        mode: u8,
        request: &Request,
    ) -> Outcome<Self> {
        Self::restore_mode_for_request(db, engine, Some(mode), Some(request)).await
    }

    // Reverse the complete receipt over touched keys without cloning self.images.
    fn verify_receipt_overlay(&self) -> Outcome<()> {
        if self.ms147 && self.sequence.0 == 1 {
            let actual =
                seed_receipt_from_rows_with_order_limit(self.images.values(), self.order_limit())?;
            if self.seed.as_ref() != Some(&actual) || !self.receipt.2.is_empty() {
                return Err("MS-147 seed receipt".into());
            }
            return Ok(());
        }
        let transient_limit = self.transient_limit();
        let mut overlay: BTreeMap<[u8; 9], Option<&Row>> = BTreeMap::new();
        let mut prior_len = self.images.len();
        for change in self.receipt.2.iter().rev() {
            if let Some(row) = &change.new {
                let k = row.key();
                let current = match overlay.get(&k) {
                    Some(slot) => *slot,
                    None => self.images.get(&k),
                };
                if current != Some(row) {
                    return Err("receipt postimage".into());
                }
                overlay.insert(k, None);
                prior_len = prior_len.checked_sub(1).ok_or("receipt postimage")?;
            }
            if let Some(row) = &change.old {
                let k = row.key();
                let current = match overlay.get(&k) {
                    Some(slot) => *slot,
                    None => self.images.get(&k),
                };
                if current.is_some() {
                    return Err("receipt preimage".into());
                }
                if prior_len >= transient_limit {
                    return Err("receipt parent".into());
                }
                overlay.insert(k, Some(row));
                prior_len = prior_len.checked_add(1).ok_or("receipt parent")?;
            }
        }
        if prior_len > self.source_limit() || (self.sequence.0 == 1 && prior_len != 0) {
            return Err("receipt parent".into());
        }
        Ok(())
    }

    // Legacy coverage-only check used by validate_recovered_head on non-keyed heads.
    fn verify_receipt(&self, mut prior: BTreeMap<[u8; 9], Row>) -> Outcome<()> {
        for change in self.receipt.2.iter().rev() {
            if let Some(row) = &change.new
                && prior.remove(&row.key()).as_ref() != Some(row)
            {
                return Err("receipt postimage".into());
            }
            if let Some(row) = &change.old {
                restore_receipt_preimage(&mut prior, row)?;
            }
        }
        let limit = self.source_limit();
        if prior.len() > limit || (self.sequence.0 == 1 && !prior.is_empty()) {
            return Err("receipt parent".into());
        }
        Ok(())
    }

    fn verify(&self, engine: &mut Engine<'_>) -> Outcome<()> {
        engine.counters.recovery(self.images.len(), 0)?;
        // INV-07: a first failure requires a healthy parent. Count net
        // changes so repeated edits to one order cancel within the receipt.
        let check_orders = self.binding.is_none() && self.failed == Some(self.cut);
        let check_r3 = self.binding.is_none()
            && self
                .overlap
                .as_ref()
                .is_some_and(|o| o.r3_failed == Some(self.cut));
        let invalid_order = |row: &Option<Row>| {
            i64::from(matches!(row, Some(Row::O(_, _, n)) if !(-9999..=9999).contains(n)))
        };
        let mut added_overflows = 0i64;
        let mut changed = false;
        for change in &self.receipt.2 {
            if check_orders {
                added_overflows = added_overflows
                    .checked_add(invalid_order(&change.new))
                    .and_then(|n| n.checked_sub(invalid_order(&change.old)))
                    .ok_or("order overflow count")?;
            }
            changed |= check_r3 && change.old != change.new;
            engine.counters.recovery(
                usize::from(change.new.is_some()) + usize::from(change.old.is_some()),
                0,
            )?;
        }
        self.verify_receipt_overlay()?;
        // Rebuild in bounded chunks. On MS-147/sales128 online recovery, flush
        // at the C->O table boundary so each reusable HYDRATION_BATCH=8 chunk
        // stays single-table (avoiding per-row kernel overhead, full-images
        // cloning, and cross-input |C|x|O| join work). Non-MS-147 online
        // profiles (e.g. DELIVERY_LIMITS.work = 40M) stay at batch size 1;
        // non-online recovery retains its existing HYDRATION_BATCH=8 chunks.
        engine.counters.recovery(self.images.len(), 0)?;
        let same_table = self.online() && self.ms147;
        let batch_size = if !self.online() || self.ms147 {
            HYDRATION_BATCH
        } else {
            1
        };
        let filtered_mode = self.overlap.as_ref().is_some_and(|o| o.mode == 5);
        let mut chunk = Vec::with_capacity(batch_size);
        let mut prev_is_order = false;
        let flush = |engine: &mut Engine<'_>, chunk: &mut Vec<Change>| -> Outcome<()> {
            if chunk.is_empty() {
                return Ok(());
            }
            engine.advance(chunk)?;
            if filtered_mode {
                engine.advance_filtered(chunk)?;
            }
            chunk.clear();
            Ok(())
        };
        for row in self.images.values() {
            let is_order = matches!(row, Row::O(..));
            if same_table && !chunk.is_empty() && is_order != prev_is_order {
                flush(engine, &mut chunk)?;
            }
            prev_is_order = is_order;
            chunk.push(Change {
                note: None,
                old: None,
                new: Some(row.clone()),
            });
            if chunk.len() == batch_size {
                flush(engine, &mut chunk)?;
            }
        }
        flush(engine, &mut chunk)?;
        let mut orders = 0usize;
        let mut order_overflows = 0i64;
        for (id, _, n) in self.order_images() {
            if check_orders && !(-9999..=9999).contains(&n) {
                order_overflows = order_overflows
                    .checked_add(1)
                    .ok_or("order overflow count")?;
            }
            orders = orders.checked_add(1).ok_or("order count overflow")?;
            if self.ms147 && orders > self.order_limit() {
                return Err("MS-147 order capacity".into());
            }
            if !self.sales128 && self.failed.is_none() {
                engine.counters.recovery(0, 1)?;
            }
            if !self.sales128 && self.failed.is_none() && self.paired.get(&id) != Some(&(n, n)) {
                return Err("inconsistent order projection".into());
            }
        }
        if self.ms147 && orders != self.live_order_count {
            return Err("inconsistent live order count".into());
        }
        let valid = if self.sales128 {
            self.orders_cut == SourceEnd(0) && self.failed.is_none() && self.paired.is_empty()
        } else {
            match self.failed {
                None => self.orders_cut == self.cut && orders == self.paired.len(),
                Some(lsn) => {
                    self.orders_cut.0 > 0
                        && self.valid_failure(false, self.orders_cut, lsn)
                        && (!check_orders
                            || (order_overflows > 0 && order_overflows == added_overflows))
                }
            }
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
        let (actual, work) = engine
            .sales
            .current_results_bounded(engine.counters.work_limit());
        engine.counters.charge_read_work(work)?;
        let actual = actual.map_err(|_| "restoring sales")?;
        engine.counters.finish(false)?;
        if actual.len() != self.sales.len() {
            return Err("sales count".into());
        }
        let mut sales_overflow = false;
        for (row, w) in actual {
            engine.counters.recovery(0, 1)?;
            let (region, n, cents) = sale(&row)?;
            sales_overflow |= check_r3 && !(-9999..=9999).contains(&cents);
            if w != 1 || self.sales.get(&region) != Some(&(n, cents.to_string())) {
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
                            // An identity receipt cannot cause a new regional overflow.
                            && (!check_r3 || (changed && sales_overflow))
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
                let (rows, work) = engine
                    .filtered
                    .as_ref()
                    .ok_or("missing filtered engine")?
                    .current_results_bounded(engine.counters.work_limit());
                engine.counters.charge_read_work(work)?;
                let rows = rows.map_err(|_| "restoring filtered")?;
                engine.counters.finish(true)?;
                let mut r4 = BTreeMap::new();
                let mut r5 = BTreeMap::new();
                for (row, w) in rows {
                    engine.counters.recovery(0, 2)?;
                    let (region, count, cents) = sale(&row)?;
                    if w != 1
                        || r4.insert(region.clone(), count).is_some()
                        || r5.insert(region, cents.to_string()).is_some()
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

    static SEQUENCE_ITEMS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    struct Counted;

    impl<'de> serde::Deserialize<'de> for Counted {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            SEQUENCE_ITEMS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _: serde::de::IgnoredAny = serde::Deserialize::deserialize(deserializer)?;
            Ok(Self)
        }
    }

    #[derive(serde::Deserialize)]
    struct BoundedSequence(#[serde(deserialize_with = "bounded_sequence::<_, _, 1>")] Vec<Counted>);

    #[test]
    fn bounded_sequence_rejects_an_excess_item_before_deserializing_it() -> Outcome<()> {
        use std::sync::atomic::Ordering;

        SEQUENCE_ITEMS.store(0, Ordering::Relaxed);
        let accepted: BoundedSequence = serde_json::from_str("[null]")?;
        assert_eq!(accepted.0.len(), 1);
        assert_eq!(SEQUENCE_ITEMS.load(Ordering::Relaxed), 1);

        SEQUENCE_ITEMS.store(0, Ordering::Relaxed);
        let excess = format!(
            "[null,{{\"payload\":\"{}\"}}]",
            "x".repeat(MAX_OVERLAP_HEAD)
        );
        assert!(serde_json::from_str::<BoundedSequence>(&excess).is_err());
        assert_eq!(SEQUENCE_ITEMS.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn durable_head_sequences_and_result_maps_are_bounded_while_decoding() -> Outcome<()> {
        let mut head = serde_json::to_value(State::default())?;
        let change = json!({"old": null, "new": null});
        head["receipt"] = json!([1, 2, vec![change.clone(); 32]]);
        assert!(serde_json::from_value::<State>(head.clone()).is_ok());
        head["receipt"] = json!([1, 2, vec![change; 33]]);
        assert!(serde_json::from_value::<State>(head.clone()).is_err());

        let binding = json!({"source":"a:1","mapping":1,"gaps":[],
            "orders":null,"r3":null,"future_required":true});
        let error = match serde_json::from_value::<Binding>(binding) {
            Ok(_) => return Err("unsupported binding field accepted".into()),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("future_required"), "{error}");

        let gap = json!({"request":{"installation":"x","parent":"x","cut":1,
            "epoch":1,"operation":"x"},"sequence":1,"mapping":1,
            "reason":"missing","seed":1});
        head["receipt"] = json!([0, 0, []]);
        head["binding"] = json!({"source":"x","mapping":1,
            "gaps":vec![gap.clone(); MAX_HEAD / 128],"orders":null,"r3":null});
        assert!(serde_json::from_value::<State>(head.clone()).is_ok());
        head["binding"]["gaps"] = json!(vec![gap; MAX_HEAD / 128 + 1]);
        assert!(serde_json::from_value::<State>(head).is_err());

        let map = |n| {
            (0..n)
                .map(|i| format!("\"r{i}\":1"))
                .collect::<Vec<_>>()
                .join(",")
        };
        let overlap = |value: &str| {
            format!(
                r#"{{"mode":2,"r3_cut":0,"r3_failed":null,"r2":{{{value}}},"r3":{{}},"r4":{{}},"r5":{{}}}}"#
            )
        };
        assert!(serde_json::from_str::<Overlap>(&overlap(&map(MAX_ROWS))).is_ok());
        assert!(serde_json::from_str::<Overlap>(&overlap(&map(MAX_ROWS + 1))).is_err());
        assert!(serde_json::from_str::<Overlap>(&overlap("\"same\":1,\"same\":2")).is_err());
        assert!(
            serde_json::from_str::<Overlap>(&overlap(&format!("\"{}\":1", "x".repeat(33))))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn transaction_and_receipt_rewind_allow_only_bounded_transient_growth() -> Outcome<()> {
        let mut images = BTreeMap::new();
        for id in 0..MAX_ROWS {
            let row = Row::C(id as i64, "North".into());
            insert_source_image(&mut images, row, MAX_TRANSIENT_ROWS)?;
        }
        let old = images.values().next().unwrap().clone();
        let new = Row::C(MAX_ROWS as i64, "South".into());
        let mut current = images.clone();
        insert_source_image(&mut current, new.clone(), MAX_TRANSIENT_ROWS)?;
        assert_eq!(current.len(), MAX_ROWS + 1);
        current.remove(&old.key());
        assert_eq!(current.len(), MAX_ROWS);

        let mut parent = current.clone();
        restore_receipt_preimage(&mut parent, &old)?;
        assert_eq!(parent.len(), MAX_ROWS + 1);
        parent.remove(&new.key());
        assert_eq!(parent, images);

        let existing = images.values().next().unwrap().clone();
        let mut transient = images;
        for id in MAX_ROWS..MAX_TRANSIENT_ROWS {
            insert_source_image(
                &mut transient,
                Row::C(id as i64, "South".into()),
                MAX_TRANSIENT_ROWS,
            )?;
        }
        assert_eq!(transient.len(), MAX_TRANSIENT_ROWS);
        let extra = Row::C(MAX_TRANSIENT_ROWS as i64, "South".into());
        assert_eq!(
            insert_source_image(&mut transient, extra.clone(), MAX_TRANSIENT_ROWS)
                .unwrap_err()
                .to_string(),
            "source capacity"
        );
        assert_eq!(
            insert_source_image(&mut transient, existing.clone(), MAX_TRANSIENT_ROWS)
                .unwrap_err()
                .to_string(),
            "duplicate key"
        );
        assert_eq!(
            restore_receipt_preimage(&mut transient, &extra)
                .unwrap_err()
                .to_string(),
            "receipt parent"
        );
        Ok(())
    }

    #[tokio::test]
    async fn restore_rejects_unknown_receipt_fields_without_rewriting_head() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = Db::open("future-receipt", store).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        let seed = transaction(
            1,
            vec![
                insert(Row::C(1, "N".into())),
                insert(Row::O(1, 1, 5_000)),
                insert(Row::O(2, 9, 1_000)),
            ],
        );
        db.write(state.apply(&mut engine, &seed)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(state.read("sales")["rows"], json!([["N", 1, "5000"]]));

        let mut recovered_engine = fresh(&plan, &schemas);
        let mut resumed = State::restore(&db, &mut recovered_engine).await?;
        let distinguish = transaction(2, vec![update(Row::O(2, 9, 1_000), Row::O(2, 1, 1_000))]);
        db.write(resumed.apply(&mut recovered_engine, &distinguish)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(resumed.read("sales")["rows"], json!([["N", 2, "6000"]]));

        let current = db.get(b"0head").await?.ok_or("missing head")?;
        let mut verify_engine = fresh(&plan, &schemas);
        let verified = State::restore(&db, &mut verify_engine).await?;
        assert_eq!(verified.read("sales")["rows"], json!([["N", 2, "6000"]]));

        let marker = b"\"old\":{\"O\":[2,9,1000]},\"new\":{\"O\":[2,1,1000]}}";
        let start = current
            .windows(marker.len())
            .position(|window| window == marker)
            .ok_or("receipt marker")?;
        let end = start + marker.len() - 1;
        let field = b",\"future_required\":true";
        let mut future = Vec::with_capacity(current.len() + field.len());
        future.extend_from_slice(&current[..end]);
        future.extend_from_slice(field);
        future.extend_from_slice(&current[end..]);
        assert_eq!(&future[..end], &current[..end]);
        assert_eq!(&future[end + field.len()..], &current[end..]);
        db.put(b"0head", future.clone()).await?;
        let mut scan = db.scan(..).await?;
        let mut before = Vec::new();
        while let Some(entry) = scan.next().await? {
            before.push((entry.key.to_vec(), entry.value.to_vec()));
        }

        let result = State::restore(&db, &mut fresh(&plan, &schemas)).await;
        assert!(result.is_err());
        assert_eq!(db.get(b"0head").await?.as_deref(), Some(future.as_slice()));
        let mut scan = db.scan(..).await?;
        let mut after = Vec::new();
        while let Some(entry) = scan.next().await? {
            after.push((entry.key.to_vec(), entry.value.to_vec()));
        }
        assert_eq!(before, after);
        db.close().await?;

        let empty = Db::open("empty-receipt", Arc::new(InMemory::new())).await?;
        let result = State::restore(&empty, &mut fresh(&plan, &schemas)).await;
        assert_eq!(
            result.err().ok_or("empty store restored")?.to_string(),
            "missing head"
        );
        assert!(empty.get(b"0head").await?.is_none());
        empty.close().await?;
        Ok(())
    }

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
        assert_eq!(hydration["applies"], 2);
        assert!(hydration["work"].as_u64().unwrap() > recovered.0 as u64);
        assert_eq!(hydration["state_rows"], recovered.1);
        assert_eq!(hydration["state_bytes"], recovered.2);
        let selected = kernels(&engine);
        let seed_work = selected
            .0
            .checked_add(engine.init_work()?)
            .ok_or("seed work overflow")?;
        assert_eq!(
            usage["seed"],
            json!({"applies":2,"work":seed_work,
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

    fn fresh_overlap<'a>(
        plan: &'a rock_algebra::Plan,
        schemas: &[RelationSchema; 2],
    ) -> Engine<'a> {
        let mut engine = fresh(plan, schemas);
        engine.filtered = Some(JoinCountEngine::new(plan, LIMITS).unwrap());
        engine
    }

    #[tokio::test]
    async fn frozen_cuts_must_fit_one_source_history() -> Outcome<()> {
        let (plan, schemas) = w1g_profile()?;
        let order = |n| Row::O(1, 1, n);
        let change = |end, old, new| transaction(end, vec![update(order(old), order(new))]);
        let mut seed = transaction(
            10,
            vec![
                insert(Row::C(1, "N".into())),
                insert(order(4000)),
                insert(Row::O(2, 1, 4000)),
            ],
        );
        seed.xid = 0;
        for (amount, good, failed) in [(10000, 10, 20), (7000, 20, 30)] {
            let store = Arc::new(InMemory::new());
            let db = Db::open("frozen-cuts", store.clone()).await?;
            let mut state = State::new_overlap("a:10".into(), 5);
            let mut engine = fresh_overlap(&plan, &schemas);
            for tx in [
                &seed,
                &change(20, 4000, amount),
                &change(30, amount, 10000),
                &change(40, 10000, -100),
            ] {
                db.write(state.apply(&mut engine, tx)?)
                    .await?
                    .await_durable()
                    .await?;
            }
            db.close().await?;
            let db = Db::open("frozen-cuts", store).await?;
            let mut cold = fresh_overlap(&plan, &schemas);
            let mut recovered = State::restore_overlap(&db, &mut cold, 5).await?;
            assert_eq!(recovered.read("sales")["rows"], json!([["N", 2, "3900"]]));
            assert_eq!(recovered.read("r5")["rows"], json!([["N", "4000"]]));
            let prior = if good == 10 { 4000 } else { 7000 };
            let assert_frozen = |s: &State| {
                assert_eq!(
                    s.read("r3 stale"),
                    json!({"cut":10,"failed":20,"status":"quarantined","definition":1,
                           "error_code":"22003","rows":[["N","8000"]]})
                );
                assert_eq!(
                    s.read("orders stale"),
                    json!({"cut":good,"failed":failed,"status":"quarantined","definition":1,
                           "error_code":"22003","rows":[[1,prior,prior],[2,4000,4000]]})
                );
            };
            assert_frozen(&recovered);
            db.write(recovered.apply(&mut cold, &change(50, -100, 200))?)
                .await?
                .await_durable()
                .await?;
            let mut recovered =
                State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5).await?;
            assert_eq!(recovered.read("sales")["rows"], json!([["N", 2, "4200"]]));
            assert_eq!(recovered.read("r5")["rows"], json!([["N", "4200"]]));
            assert_frozen(&recovered);

            if good == 20 {
                // Two pre-seed results, a pair spanning the orders cut, then six
                // distinct required ends (10/20/30/31/40/50) in five commits.
                let mut errors = Vec::new();
                for (cut, failure) in [(9, 10), (9, 20), (10, 25), (31, 40)] {
                    let overlap = recovered.overlap.as_mut().unwrap();
                    overlap.r3_cut = SourceEnd(cut);
                    overlap.r3_failed = Some(SourceEnd(failure));
                    db.put(b"0head", recovered.encode_head()?).await?;
                    let result =
                        State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5).await;
                    errors.push(match result {
                        Ok(state) => state.read("r3 stale").to_string(),
                        Err(e) => e.to_string(),
                    });
                }
                assert_eq!(errors, ["inconsistent frozen cuts"; 4]);
            }
            db.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn current_cut_overflow_must_be_new_to_the_receipt() -> Outcome<()> {
        let (plan, schemas) = w1g_profile()?;
        let order = |n| Row::O(1, 1, n);
        let mut errors = Vec::new();
        for sales in [false, true] {
            // Unmatched order for the orders-only failure. Two in-range orders
            // for the R3-only failure. Only the failure date will be changed.
            let db = Db::open("continued-overflow", Arc::new(InMemory::new())).await?;
            let mut state = State::new_overlap("a:1".into(), 5);
            let mut engine = fresh_overlap(&plan, &schemas);
            let mut seed = vec![insert(order(0))];
            if sales {
                seed.extend([insert(Row::C(1, "N".into())), insert(Row::O(2, 1, 5000))]);
            }
            let limit = if sales { 4999 } else { 9999 };
            let bad = limit + 1;
            let change = |a, b| update(order(a), order(b));
            for tx in [
                transaction(1, seed),
                transaction(10, vec![change(0, limit)]),
                transaction(
                    20,
                    vec![change(limit, bad), change(bad, limit), change(limit, bad)],
                ),
                transaction(30, vec![change(bad, if sales { bad } else { 11000 })]),
            ] {
                db.write(state.apply(&mut engine, &tx)?)
                    .await?
                    .await_durable()
                    .await?;
                let mut cold =
                    State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5).await?;
                if tx.lsn.0 < 20 {
                    continue;
                }
                let failure = if sales {
                    &mut cold.overlap.as_mut().unwrap().r3_failed
                } else {
                    &mut cold.failed
                };
                assert_eq!(*failure, Some(SourceEnd(20)));
                if tx.lsn.0 == 30 {
                    *failure = Some(tx.lsn);
                    db.put(b"0head", cold.encode_head()?).await?;
                    let result =
                        State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5).await;
                    errors.push(match result {
                        Ok(s) => s
                            .read(if sales { "r3 stale" } else { "orders stale" })
                            .to_string(),
                        Err(e) => e.to_string(),
                    });
                }
            }
            db.close().await?;
        }
        assert_eq!(errors, ["inconsistent order group", "inconsistent r3"]);
        Ok(())
    }

    #[tokio::test]
    async fn current_cut_overflow_requires_an_out_of_range_final_amount() -> Outcome<()> {
        let (plan, schemas) = w1g_profile()?;
        let db = Db::open("current-overflow", Arc::new(InMemory::new())).await?;
        let mut engine = fresh_overlap(&plan, &schemas);
        let mut state = State::new_overlap("a:1".into(), 5);
        let mut errors = Vec::new();
        for tx in [
            transaction(1, vec![]),
            transaction(
                2,
                vec![
                    insert(Row::C(1, "E".into())),
                    insert(Row::C(2, "W".into())),
                    insert(Row::O(1, 1, 9999)),
                    insert(Row::O(2, 2, -9999)),
                ],
            ),
            transaction(
                3,
                vec![
                    update(Row::O(1, 1, 9999), Row::O(1, 1, 10000)),
                    update(Row::O(1, 1, 10000), Row::O(1, 1, 9999)),
                ],
            ),
        ] {
            db.write(state.apply(&mut engine, &tx)?)
                .await?
                .await_durable()
                .await?;
            let mut recovered =
                State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5).await?;
            if tx.lsn == SourceEnd(2) {
                continue;
            }
            if tx.lsn == SourceEnd(3) {
                // The transient 100.00 is gone. Both casts fit at the only
                // visible boundary, and the prior result rows are identical.
                assert_eq!(
                    recovered.read("orders")["rows"],
                    json!([[1, 9999, 9999], [2, -9999, -9999]])
                );
                assert_eq!(
                    recovered.read("r3")["rows"],
                    json!([["E", "9999"], ["W", "-9999"]])
                );
                recovered.orders_cut = SourceEnd(2);
                recovered.failed = Some(tx.lsn);
                db.put(b"0head", recovered.encode_head()?).await?;
                errors.push(
                    State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5)
                        .await
                        .err()
                        .map(|e| e.to_string()),
                );
                recovered.orders_cut = tx.lsn;
                recovered.failed = None;
            } else {
                assert_eq!(recovered.read("r3")["rows"], json!([]));
            }
            let overlap = recovered.overlap.as_mut().unwrap();
            overlap.r3_cut = SourceEnd(tx.lsn.0 - 1);
            overlap.r3_failed = Some(tx.lsn);
            db.put(b"0head", recovered.encode_head()?).await?;
            errors.push(
                State::restore_overlap(&db, &mut fresh_overlap(&plan, &schemas), 5)
                    .await
                    .err()
                    .map(|e| e.to_string()),
            );
            db.put(b"0head", state.encode_head()?).await?;
        }
        db.close().await?;
        assert_eq!(
            errors,
            [
                "inconsistent r3",
                "inconsistent order group",
                "inconsistent r3"
            ]
            .map(|s| Some(s.to_owned()))
        );
        Ok(())
    }

    #[tokio::test]
    async fn final_order_delete_and_key_reuse_survive_cold_restore() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = Db::open("final-delete-reuse", store.clone()).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = fresh(&plan, &schemas);
        let mut state = State::new("a:1".into());
        let seed = transaction(
            1,
            vec![
                insert(Row::C(1, "North".into())),
                insert(Row::C(2, "South".into())),
                insert(Row::O(7, 1, 100)),
            ],
        );
        db.write(state.apply(&mut engine, &seed)?)
            .await?
            .await_durable()
            .await?;

        let wrong_intermediate = transaction(
            2,
            vec![
                update(Row::O(7, 1, 100), Row::O(7, 2, 200)),
                Change {
                    note: None,
                    old: Some(Row::O(7, 2, 201)),
                    new: None,
                },
            ],
        );
        let durable_head = db.get(b"0head").await?.ok_or("missing durable head")?;
        let mut cold = fresh(&plan, &schemas);
        let mut rejected = State::restore(&db, &mut cold).await?;
        assert_eq!(
            rejected
                .apply(&mut cold, &wrong_intermediate)
                .err()
                .ok_or("wrong intermediate preimage accepted")?
                .to_string(),
            "wrong old image"
        );
        assert_eq!(
            db.get(b"0head").await?.as_deref(),
            Some(durable_head.as_ref())
        );

        let update_then_delete = transaction(
            2,
            vec![
                update(Row::O(7, 1, 100), Row::O(7, 2, 200)),
                Change {
                    note: None,
                    old: Some(Row::O(7, 2, 200)),
                    new: None,
                },
            ],
        );
        let mut cold = fresh(&plan, &schemas);
        let mut state = State::restore(&db, &mut cold).await?;
        assert_eq!(state.read("orders")["rows"], json!([[7, 100, 100]]));
        assert_eq!(state.read("sales")["rows"], json!([["North", 1, "100"]]));
        db.write(state.apply(&mut cold, &update_then_delete)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(state.read("orders")["rows"], json!([]));
        assert_eq!(state.read("sales")["rows"], json!([]));
        db.close().await?;

        let db = Db::open("final-delete-reuse", store.clone()).await?;
        let mut cold = fresh(&plan, &schemas);
        let mut state = State::restore(&db, &mut cold).await?;
        assert_eq!(state.read("orders")["rows"], json!([]));
        assert_eq!(state.read("sales")["rows"], json!([]));
        let reuse = transaction(3, vec![insert(Row::O(7, 3, 300))]);
        db.write(state.apply(&mut cold, &reuse)?)
            .await?
            .await_durable()
            .await?;
        assert_eq!(state.read("orders")["rows"], json!([[7, 300, 300]]));
        assert_eq!(state.read("sales")["rows"], json!([]));
        db.close().await?;

        let db = Db::open("final-delete-reuse", store.clone()).await?;
        let mut cold = fresh(&plan, &schemas);
        let mut state = State::restore(&db, &mut cold).await?;
        assert_eq!(state.read("orders")["rows"], json!([[7, 300, 300]]));
        assert_eq!(state.read("sales")["rows"], json!([]));
        let move_into_group = transaction(4, vec![update(Row::O(7, 3, 300), Row::O(7, 2, 300))]);
        db.write(state.apply(&mut cold, &move_into_group)?)
            .await?
            .await_durable()
            .await?;
        db.close().await?;

        let db = Db::open("final-delete-reuse", store).await?;
        let state = State::restore(&db, &mut fresh(&plan, &schemas)).await?;
        assert_eq!(state.read("orders")["rows"], json!([[7, 300, 300]]));
        assert_eq!(state.read("sales")["rows"], json!([["South", 1, "300"]]));
        db.close().await?;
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
        use crate::native::MS110_LIMITS;
        let db = Db::open("test", Arc::new(InMemory::new())).await?;
        let (plan, schemas) = w1g_profile()?;
        let mut engine = Engine {
            sales: JoinCountEngine::new(&plan, MS110_LIMITS).map_err(|_| "W1-G plan")?,
            filtered: None,
            schemas: schemas.clone(),
            counters: Default::default(),
        };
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
