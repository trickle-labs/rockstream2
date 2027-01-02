//! MS-110 pre-open evidence under exclusive, drained custody. A zero-byte
//! fence has no embedded identity. Only that custody establishes provenance.
use super::{
    Outcome, Row, State,
    counters::Counters,
    recovery_budget::{Cost, MS147_STOP},
    state::{MAX_OVERLAP_HEAD, MAX_ROWS, MAX_TX_CHANGES, amount},
};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use serde::Deserialize;
use slatedb::{PathResolver, RowEntry, SstReader, ValueDeletable, VersionedManifest, WalReader};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

const ORDINARY: usize = 64;
const MAX_IN_FLIGHT: usize = ORDINARY + 4;
const VERIFY_BYTES: u64 = 48 << 20;
const LEGACY_INVENTORY: Cost = Cost {
    objects: 768,
    bytes: 48 << 20,
};

const MAX_WAL_BYTES: u64 = 1 << 20;
// Three external indexed maps, the head, catalog and owner.
pub(super) const MAX_BATCH_ROWS: usize = 3 * MAX_ROWS + 3;
pub(super) const MS147_MAX_BATCH_ROWS: usize = 1_185;
pub(super) const MS147_MAX_CAPTURE_ROWS: usize = 2_114;
pub(super) const MS147_MAX_SURVIVING_HEADS: usize = 128;
pub(super) const MS147_MAX_ORDINARY_DATA_VERSIONS: usize = 129;
pub(super) const SALES128_MAX_ORDINARY_DATA_VERSIONS: usize = 97;
const _: () = assert!(SALES128_MAX_ORDINARY_DATA_VERSIONS == 2 * MAX_TX_CHANGES + 2 * 16 + 1);
pub(super) const MS147_ACKS: usize = 3 * 2;

// Sequence debits count both sides of replacements, even for one distinct WAL key.
pub(super) fn ms147_data_rows() -> usize {
    let groups = if super::subscription::target() == super::state::Target::Sales {
        16
    } else {
        32
    };
    2 * MAX_TX_CHANGES + 2 * groups + super::state::MS147_MAX_ORDERS + 1
}

// Aggregate-only `sales128` omits per-order `b'P'` rows (enforced in State/decode_head/classify).
pub(super) const fn sales128_data_rows() -> usize {
    SALES128_MAX_ORDINARY_DATA_VERSIONS
}

pub(super) fn sales128_pending_rows(current: usize, snapshot: Option<usize>) -> Outcome<usize> {
    let terminal = snapshot
        .unwrap_or(current)
        .checked_add(1)
        .ok_or("snapshot rows")?;
    let data = sales128_data_rows();
    let proposed = if snapshot.is_some() { data } else { terminal };
    proposed
        .checked_add(terminal)
        .and_then(|n| n.checked_add(MS147_ACKS + data))
        .ok_or_else(|| "pending sequence reserve".into())
}

pub(super) fn ms147_pending_rows(current: usize, snapshot: Option<usize>) -> Outcome<usize> {
    let terminal = snapshot
        .unwrap_or(current)
        .checked_add(1)
        .ok_or("snapshot rows")?;
    let data = ms147_data_rows();
    // An extension can leave the original B keys pending. Inline cancellation costs less.
    let proposed = if snapshot.is_some() { data } else { terminal };
    proposed
        .checked_add(terminal)
        .and_then(|n| n.checked_add(MS147_ACKS + data))
        .ok_or_else(|| "pending sequence reserve".into())
}

// Historical scans include the ceiling. MS-147 must stop strictly below it.
pub(super) fn inventory_limit(path: &str) -> Cost {
    if installation_suffix(path, "ms147-v1/") {
        Cost {
            objects: MS147_STOP.objects - 1,
            bytes: MS147_STOP.bytes - 1,
        }
    } else {
        LEGACY_INVENTORY
    }
}

pub(super) fn prefix_max_batch_rows(prefix: &str) -> usize {
    if prefix.starts_with("ms147-v1/") {
        MS147_MAX_BATCH_ROWS
    } else {
        MAX_BATCH_ROWS
    }
}
// Rust 1.100.1 B-trees have at most three levels and eleven comparisons per level here.
const MAX_HEAD_COMPARE_STEPS: usize = 33;
const MAX_LEGACY_HEAD_MAP_ITEMS: usize = 4 * MAX_ROWS;
const MAX_HEAD_MAP_ITEMS: usize = 5 * MAX_ROWS;
const MAX_HEAD_MAP_COUNT: usize = MAX_HEAD_MAP_ITEMS + 1;
// Pinned Rust B=6: 33 comparisons, 3 split levels, 12 key/value moves per level,
// two internal levels of 12 edge moves and 11 link updates, and at most 3 allocations.
const MAX_HEAD_ENTRY_WORK: usize =
    MAX_HEAD_COMPARE_STEPS * 32 + 3 * 12 * 48 + 2 * 12 * 8 + 2 * 11 * 16 + 3;
// Receipt image checks search every selected row and mutate at most 32 keys twice.
const MAX_HEAD_MISC_WORK: usize = MAX_BATCH_ROWS * MAX_HEAD_COMPARE_STEPS * 9
    + 2 * MAX_TX_CHANGES * MAX_HEAD_COMPARE_STEPS * (9 + 16)
    + MAX_TX_CHANGES * 512
    + 10_000;
const MS147_HEAD_COMPARE_STEPS: usize = 44;
const MS147_HEAD_MISC_WORK: usize = MS147_MAX_BATCH_ROWS * MS147_HEAD_COMPARE_STEPS * 9
    + 2 * MAX_TX_CHANGES * MS147_HEAD_COMPARE_STEPS * (9 + 16)
    + MAX_TX_CHANGES * 512
    + 10_000;
// Sequence-1 SeedReceipt verification sorts, canonical-encodes and SHA-256 hashes up to 1,024 rows / 64 KiB.
const MS147_SEED_CHECK_WORK: usize = super::state::MS147_SOURCE_ROWS * MS147_HEAD_COMPARE_STEPS * 9
    + 16 * super::state::MS147_SOURCE_BYTES;
const MAX_BATCH_COMPARE_STEPS: usize =
    11 * (usize::BITS - (MAX_BATCH_ROWS - 1).leading_zeros()) as usize;
const MS147_MAX_BATCH_COMPARE_STEPS: usize =
    11 * (usize::BITS - (MS147_MAX_BATCH_ROWS - 1).leading_zeros()) as usize;
const MAX_BINDING_COMPARE_STEPS: usize = 11 * (usize::BITS - 256usize.leading_zeros()) as usize;
const MAX_BINDING_VALIDATE_WORK: usize = 256 * MAX_BINDING_COMPARE_STEPS * 48 + 20_000;
// Rust 1.100.1 B=6 nodes split at most once per level; 48 bytes bounds one
// moved (Vec<u8>, u64, bool) slot, and one allocation is charged per node.

// A drain may retain obsolete keys and multiple versions of each live key.
// Bound their aggregate independently of the current image.
const MAX_VERSIONS: usize = MAX_BATCH_ROWS * LEGACY_INVENTORY.objects;
// A (key, sequence, flag) entry including its key and B-tree slack
// fits 256 bytes. Reserve 2 MiB inside online recovery workspace.
pub(super) const ONLINE_VERSIONS: usize = 8192;
pub(super) type Images = BTreeMap<Vec<u8>, Vec<u8>>;

struct HeadMapItems(usize);

impl<'de> serde::Deserialize<'de> for HeadMapItems {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Maps;
        impl<'de> serde::de::Visitor<'de> for Maps {
            type Value = usize;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bounded result map")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries = 0usize;
                while map.next_key::<serde::de::IgnoredAny>()?.is_some() {
                    entries = entries.saturating_add(1);
                    map.next_value::<serde::de::IgnoredAny>()?;
                }
                Ok(entries.min(MAX_ROWS))
            }
        }
        deserializer.deserialize_map(Maps).map(Self)
    }
}

struct OverlapMapItems(usize);

impl<'de> serde::Deserialize<'de> for OverlapMapItems {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Maps;
        impl<'de> serde::de::Visitor<'de> for Maps {
            type Value = usize;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("overlap state")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries = 0usize;
                while let Some(key) = map.next_key::<String>()? {
                    let count = if matches!(key.as_str(), "r2" | "r3" | "r4" | "r5") {
                        map.next_value::<HeadMapItems>()?.0
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                        0
                    };
                    entries = entries.saturating_add(count).min(MAX_HEAD_MAP_COUNT);
                }
                Ok(entries)
            }
        }
        deserializer.deserialize_map(Maps).map(Self)
    }
}

struct LifecycleMapItems(usize);

impl<'de> serde::Deserialize<'de> for LifecycleMapItems {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Lifecycle;
        impl<'de> serde::de::Visitor<'de> for Lifecycle {
            type Value = usize;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bounded lifecycle state")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries = 0usize;
                while let Some(key) = map.next_key::<String>()? {
                    let count = if key == "rows" {
                        map.next_value::<HeadMapItems>()?.0
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                        0
                    };
                    entries = entries.saturating_add(count).min(MAX_ROWS);
                }
                Ok(entries)
            }
        }
        deserializer.deserialize_map(Lifecycle).map(Self)
    }
}

struct StateMapItems(usize);

impl<'de> serde::Deserialize<'de> for StateMapItems {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct State;
        impl<'de> serde::de::Visitor<'de> for State {
            type Value = usize;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("WAL head state")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut entries = 0usize;
                while let Some(key) = map.next_key::<String>()? {
                    let count = match key.as_str() {
                        "overlap" => map.next_value::<OverlapMapItems>()?.0,
                        "lifecycle" => map.next_value::<LifecycleMapItems>()?.0,
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                            0
                        }
                    };
                    entries = entries.saturating_add(count).min(MAX_HEAD_MAP_COUNT);
                }
                Ok(entries)
            }
        }
        deserializer.deserialize_map(State).map(Self)
    }
}

struct HeadMapCount(usize);

impl<'de> serde::Deserialize<'de> for HeadMapCount {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Head;
        impl<'de> serde::de::Visitor<'de> for Head {
            type Value = usize;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("WAL head tuple")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let state = seq
                    .next_element::<StateMapItems>()?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                seq.next_element::<serde::de::IgnoredAny>()?
                    .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
                if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::invalid_length(3, &self));
                }
                Ok(state.0)
            }
        }
        deserializer.deserialize_tuple(2, Head).map(Self)
    }
}

fn head_preflight_work(bytes: usize) -> Outcome<usize> {
    // Reserve raw traversal and the maximum decoded-key copy before serde scans input.
    bytes
        .checked_mul(4)
        .ok_or_else(|| "head work overflow".into())
}

fn count_head_maps(bytes: &[u8]) -> Outcome<usize> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let count = HeadMapCount::deserialize(&mut deserializer)?.0;
    deserializer.end()?;
    Ok(count)
}

#[cfg(test)]
fn head_recovery_work(bytes: usize, entries: usize) -> Outcome<usize> {
    head_recovery_work_for_format(bytes, entries, super::NativeFormat::Legacy)
}

fn head_recovery_work_for_format(
    bytes: usize,
    entries: usize,
    format: super::NativeFormat,
) -> Outcome<usize> {
    if bytes > MAX_OVERLAP_HEAD || entries > MAX_HEAD_MAP_ITEMS {
        return Err("oversized WAL head".into());
    }
    let misc = if format == super::NativeFormat::Ms147 {
        MS147_HEAD_MISC_WORK
    } else {
        MAX_HEAD_MISC_WORK
    };
    // At most 12 byte units cover the post-count phases: parse plus UTF-8 and
    // escaped scratch, owned string copies, canonical output and its growth,
    // output comparison, and source/boundary validation or error positioning.
    // The earlier 4x reservation pays the separate raw map-count parser pass;
    // per-entry and fixed terms cover B-tree movement, receipts and notes.
    bytes
        .checked_mul(12)
        .and_then(|n| {
            entries
                .checked_mul(MAX_HEAD_ENTRY_WORK)
                .and_then(|m| n.checked_add(m))
        })
        .and_then(|n| n.checked_add(misc))
        .ok_or_else(|| "head work overflow".into())
}

// Per position: <=120 moves of 32 bytes, 32 searches of <=5 i64
// comparisons, 32 checked sums and <=16 conversions to canonical cents.
// Fund all five copies before preflight, typed decode and verification.
const GROUP_WORK: usize = 3 * 5 * 8192;

fn delivery_recovery_work(path: &str, bytes: usize) -> Outcome<usize> {
    let work = if path.starts_with("ms140-v2/direct-")
        || path.starts_with("ms146-v1/direct-")
        || path.starts_with("ms147-v1/direct-")
    {
        GROUP_WORK + super::state::direct::RECEIPT_WORK
    } else {
        GROUP_WORK
    };
    if installation_suffix(path, "ms140-v2/")
        || installation_suffix(path, "ms146-v1/")
        || installation_suffix(path, "ms147-v1/")
    {
        work.checked_add(
            bytes
                .checked_mul(5)
                .and_then(|n| n.checked_add(16_384))
                .ok_or("head work overflow")?,
        )
        .ok_or_else(|| "head work overflow".into())
    } else {
        Ok(0)
    }
}

fn head_match_work(previous: usize, current: usize, seed: bool) -> Outcome<usize> {
    previous
        .checked_add(current)
        .and_then(|n| n.checked_mul(2))
        .and_then(|n| n.checked_add(if seed { MAX_BINDING_VALIDATE_WORK } else { 0 }))
        .ok_or_else(|| "head comparison work overflow".into())
}

#[cfg(test)]
fn record_recovery_work(
    key_bytes: usize,
    value_bytes: usize,
    versions_seen: usize,
) -> Outcome<usize> {
    record_recovery_work_for_format(
        key_bytes,
        value_bytes,
        versions_seen,
        super::NativeFormat::Legacy,
    )
}

fn record_recovery_work_for_format(
    key_bytes: usize,
    value_bytes: usize,
    versions_seen: usize,
    format: super::NativeFormat,
) -> Outcome<usize> {
    let tree_work = version_entry_work_for_format(key_bytes, versions_seen, format)?;
    key_bytes
        .checked_add(value_bytes)
        .and_then(|n| n.checked_mul(5))
        .and_then(|n| n.checked_add(key_bytes.checked_mul(3)?))
        .and_then(|n| n.checked_add(tree_work))
        .ok_or_else(|| "record work overflow".into())
}

#[cfg(test)]
fn version_entry_work(key_bytes: usize, versions_seen: usize) -> Outcome<usize> {
    version_entry_work_for_format(key_bytes, versions_seen, super::NativeFormat::Legacy)
}

fn version_entry_work_for_format(
    key_bytes: usize,
    versions_seen: usize,
    format: super::NativeFormat,
) -> Outcome<usize> {
    let tree_work = version_tree_work(versions_seen)?;
    let compare_steps = u32::BITS
        .checked_sub(u32::try_from(versions_seen)?.leading_zeros())
        .and_then(|depth| usize::try_from(depth).ok())
        .unwrap_or(0)
        .max(1)
        .checked_mul(11)
        .ok_or("record work overflow")?;
    let batch_steps = if format == super::NativeFormat::Ms147 {
        MS147_MAX_BATCH_COMPARE_STEPS
    } else {
        MAX_BATCH_COMPARE_STEPS
    };
    key_bytes
        .checked_add(8)
        .and_then(|k| k.checked_mul(compare_steps))
        .and_then(|n| {
            key_bytes
                .checked_mul(batch_steps)
                .and_then(|m| n.checked_add(m))
        })
        .and_then(|n| n.checked_add(tree_work))
        .ok_or_else(|| "record work overflow".into())
}

fn version_tree_work(versions_seen: usize) -> Outcome<usize> {
    let population = versions_seen.checked_add(1).ok_or("record work overflow")?;
    // MAX_VERSIONS is below the B=6 minimum of 3,359,231 keys for nine levels.
    let mut levels = 1usize;
    let mut minimum = 1usize;
    loop {
        // With B=6, a full-height tree needs 1 + 2*5*(1+6+...) keys.
        let next = minimum
            .checked_mul(6)
            .and_then(|n| n.checked_add(5))
            .ok_or("record work overflow")?;
        if next > population {
            break;
        }
        levels = levels.checked_add(1).ok_or("record work overflow")?;
        minimum = next;
    }
    let internal = levels - 1;
    levels
        .checked_mul(12 * 48)
        .and_then(|n| {
            levels
                .checked_add(1)
                .and_then(|allocations| n.checked_add(allocations))
        })
        .and_then(|n| {
            internal
                .checked_mul(12 * (8 + 16))
                .and_then(|m| n.checked_add(m))
        })
        .ok_or_else(|| "record work overflow".into())
}

fn check_record(key: &[u8], bytes: usize, ms146: bool) -> Outcome<()> {
    match key {
        b"0head" if bytes <= 512 << 10 => Ok(()),
        b"catalog" if bytes <= 1024 => Ok(()),
        [b'B', ..] if ms146 && key.len() == 18 && bytes <= 1024 => Ok(()),
        [b'C' | b'O' | b'P', ..] if key.len() == 9 && bytes <= 1024 => Ok(()),
        [b'S', region @ ..] if region.len() <= 32 && bytes <= 1024 => Ok(()),
        _ => Err("unsupported recovery record".into()),
    }
}

// After State::restore_mode and before advancing the owner, under exclusion.
pub(super) async fn capture(db: &slatedb::Db, format: super::NativeFormat) -> Outcome<Images> {
    let mut scan = db.scan(..).await?;
    let mut expected = Images::new();
    let max_rows = format.max_capture_rows();
    let keyed = format.keyed();
    while let Some(row) = scan.next().await? {
        if row.key == b"owner"[..] {
            continue;
        }
        check_record(&row.key, row.value.len(), keyed)?;
        if expected.len() >= max_rows
            || row.expire_ts.is_some()
            || expected
                .insert(row.key.to_vec(), row.value.to_vec())
                .is_some()
        {
            return Err("invalid recovery image".into());
        }
    }
    Ok(expected)
}

// Store only comparison results. Retaining a Bytes slice can pin a whole SST.
#[derive(Default)]
struct Versions(BTreeMap<(Vec<u8>, u64), bool>);

impl Versions {
    fn observe(
        &mut self,
        row: &RowEntry,
        expected: Option<&Images>,
        limit: usize,
        ms146: bool,
    ) -> Outcome<()> {
        check_record(&row.key, row.value.len(), ms146)?;
        if self.0.len() >= limit || row.expire_ts.is_some() {
            return Err("unsupported recovery history".into());
        }
        let saved = expected.and_then(|images| images.get(row.key.as_ref()));
        let matches = match &row.value {
            ValueDeletable::Value(value) => saved.is_some_and(|v| v.as_slice() == value.as_ref()),
            ValueDeletable::Tombstone => saved.is_none(),
            ValueDeletable::Merge(_) => return Err("unsupported recovery merge".into()),
        };
        if self
            .0
            .insert((row.key.to_vec(), row.seq), matches)
            .is_some()
        {
            return Err("duplicate recovery version".into());
        }
        Ok(())
    }

    fn compare(&self, expected: &Images) -> Outcome<()> {
        let mut prior = None;
        let mut found = 0;
        for ((key, _), matches) in self.0.iter().rev() {
            if prior == Some(key) {
                continue;
            }
            if !matches {
                return Err("changed drain image".into());
            }
            found += usize::from(expected.contains_key(key));
            prior = Some(key);
        }
        if found != expected.len() {
            return Err("missing drain image".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Epoch(u64);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum Continuation {
    #[default]
    Normal,
    High,
    Low,
}

pub(super) fn owner_value(
    path: &str,
    epoch: u64,
    continuation: Continuation,
    ready_tail: u64,
) -> String {
    let suffix = match continuation {
        Continuation::Normal => ":n",
        Continuation::High => ":h",
        Continuation::Low => ":l",
    };
    format!("{path}:{epoch}{suffix}:{ready_tail}")
}

pub(super) fn decode_owner(bytes: &[u8]) -> Outcome<(String, u64, Continuation, u64)> {
    let value = std::str::from_utf8(bytes)?;
    let mut parts = value.split(':');
    let installation = parts.next().ok_or("invalid owner")?;
    let epoch = parts.next().ok_or("invalid owner")?;
    let continuation = match parts.next() {
        Some("n") => Continuation::Normal,
        Some("h") => Continuation::High,
        Some("l") => Continuation::Low,
        Some(_) => return Err("invalid owner continuation".into()),
        None => return Err("missing owner continuation".into()),
    };
    let ready_tail = parts.next().ok_or("missing owner tail")?;
    if parts.next().is_some() {
        return Err("invalid owner".into());
    }
    let parsed = epoch.parse::<u64>()?;
    let tail = ready_tail.parse::<u64>()?;
    if installation.is_empty()
        || epoch != parsed.to_string()
        || parsed == 0
        || ready_tail != tail.to_string()
    {
        return Err("invalid owner identity".into());
    }
    Ok((installation.to_owned(), parsed, continuation, tail))
}

fn owner(path: &str, row: &RowEntry) -> Outcome<(Epoch, Continuation, u64)> {
    let ValueDeletable::Value(bytes) = &row.value else {
        return Err("invalid owner operation".into());
    };
    let (installation, epoch, continuation, ready_tail) = decode_owner(bytes)?;
    if installation != path || row.create_ts.is_none() || row.expire_ts.is_some() {
        return Err("invalid owner identity".into());
    }
    Ok((Epoch(epoch), continuation, ready_tail))
}

// One GET per selected file. Otherwise SstReader refetches its index and
// block on every read, exhausting the request reserve on a single large SST.
async fn fetch(
    store: &dyn ObjectStore,
    key: &Path,
    expected: Option<u64>,
    remaining: &mut u64,
    work: &mut Option<&mut Counters>,
) -> Outcome<Arc<InMemory>> {
    let object = store.get(key).await?;
    let size = object.meta.size;
    if &object.meta.location != key
        || object.range != (0..size)
        || size > 2 << 20
        || expected.is_some_and(|n| n != size)
    {
        return Err("wrong recovery object".into());
    }
    if let Some(counters) = work.as_deref_mut() {
        counters.charge_read_work(usize::try_from(size)?)?;
    }
    *remaining = remaining.checked_sub(size).ok_or("recovery bytes")?;
    let buffer = Arc::new(InMemory::new());
    buffer.put(key, object.bytes().await?.into()).await?;
    Ok(buffer)
}

struct Selected {
    epoch: Epoch,
    continuation: Continuation,
    ready_tail: u64,
    batch: Vec<RowEntry>,
    versions_left: usize,
    previous: Option<Box<State>>,
    previous_bytes: usize,
    expected_head_matches: Option<bool>,
}

fn charge_record(
    path: &str,
    work: &mut Option<&mut Counters>,
    row: &RowEntry,
    versions_seen: usize,
) -> Outcome<()> {
    let format = path_format(path)?;
    if row.key == b"0head"[..] {
        match &row.value {
            ValueDeletable::Value(value) => {
                if value.len() > MAX_OVERLAP_HEAD {
                    return Err("oversized WAL head".into());
                }
                if let Some(counters) = work.as_deref_mut() {
                    counters.charge_read_work(head_preflight_work(value.len())?)?;
                }
                if online_path(path)? {
                    let ms146 = format.keyed();
                    if let Some(counters) = work.as_deref_mut() {
                        counters.charge_read_work(head_preflight_work(value.len())?)?;
                        counters.charge_read_work(delivery_recovery_work(path, value.len())?)?;
                    }
                    super::state::lifecycle::preflight::preflight(value, format)?;
                    if let Some(counters) = work.as_deref_mut() {
                        // Reverse up to 32 changes on 32 images and reconstruct up to 32 counts.
                        counters.charge_read_work(128 * MAX_HEAD_ENTRY_WORK + 32 * 32 * 32)?;
                        if path.starts_with("ms130-v1/") || path.starts_with("ms140-v2/") || ms146 {
                            // Verification also deduplicates up to 32 projected keys.
                            counters.charge_read_work(32 * MAX_HEAD_ENTRY_WORK)?;
                        }
                        if format == super::NativeFormat::Ms147 && row.seq == 1 {
                            counters.charge_read_work(MS147_SEED_CHECK_WORK)?;
                        }
                    }
                }
                let entries = count_head_maps(value)?;
                check_head_map_count(path, entries)?;
                if let Some(counters) = work.as_deref_mut() {
                    counters.charge_read_work(head_recovery_work_for_format(
                        value.len(),
                        entries,
                        format,
                    )?)?;
                    counters.charge_read_work(version_entry_work_for_format(
                        row.key.len(),
                        versions_seen,
                        format,
                    )?)?;
                }
            }
            _ => {
                if let Some(counters) = work.as_deref_mut() {
                    counters.charge_read_work(record_recovery_work_for_format(
                        row.key.len(),
                        row.value.len(),
                        versions_seen,
                        format,
                    )?)?;
                }
            }
        }
    } else if let Some(counters) = work.as_deref_mut() {
        counters.charge_read_work(record_recovery_work_for_format(
            row.key.len(),
            row.value.len(),
            versions_seen,
            format,
        )?)?;
    }
    Ok(())
}

// INV-02/04. Only manifest-selected tables can witness the prior owner and
// the complete batch that SlateDB would skip at last_l0_seq.
async fn selected(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    remaining: &mut u64,
    tables_left: usize,
    expected: Option<&Images>,
    work: &mut Option<&mut Counters>,
) -> Outcome<Selected> {
    selected_with_head(
        store,
        path,
        manifest,
        remaining,
        tables_left,
        expected,
        None,
        work,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn selected_with_head(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    remaining: &mut u64,
    tables_left: usize,
    expected: Option<&Images>,
    expected_head: Option<&[u8]>,
    work: &mut Option<&mut Counters>,
) -> Outcome<Selected> {
    let mut versions = Versions::default();
    let online = online_path(path)?;
    let format = path_format(path)?;
    let ms146 = format.keyed();
    let max_batch_rows = format.max_batch_rows();
    let max_snapshot_rows = format.online_source_rows();
    let limit = if online {
        ONLINE_VERSIONS
    } else {
        MAX_VERSIONS
    };
    let paths = PathResolver::new(path, manifest);
    let mut tables = BTreeSet::new();
    let mut views = BTreeSet::new();
    let mut newest = (0, Epoch(0), Continuation::Normal, 0);
    let mut head_seq = 0;
    let mut heads = BTreeMap::new();
    let mut head_space = 1usize << 20;
    let mut latest_data = 0u64;
    let mut snapshot_meta: BTreeMap<u64, SnapshotOp> = BTreeMap::new();
    // One additional u64 per owner version, at most 64 KiB of recovery scratch.
    let mut owners = Vec::new();
    let mut previous = None;
    let mut previous_bytes = 0;
    let mut batch = Vec::new();
    for view in manifest.all_sst_views() {
        if tables.len() >= tables_left
            || !tables.insert(view.sst.id.value())
            || !views.insert(view.id)
            || view.visible_range().is_some()
            || view.sst.info.compression_codec.is_some()
        {
            return Err("unsupported SST view".into());
        }
        let key = paths.sst_path(&view.sst.id);
        let buffer = fetch(store, &key, None, remaining, work).await?;
        let reader = SstReader::new(path, buffer, None, None);
        let file = reader.open(view.sst.id.value()).await?;
        if file.info() != &view.sst.info {
            return Err("wrong selected SST".into());
        }
        for block in 0..file.index().await?.len() {
            for row in file.read_block(block).await? {
                charge_record(path, work, &row, versions.0.len())?;
                if row.seq == 0 || row.seq > manifest.last_l0_seq() {
                    return Err("invalid selected sequence".into());
                }
                if row.key == b"owner"[..] {
                    if online {
                        if owners.len() == ONLINE_VERSIONS {
                            return Err("online owner capacity".into());
                        }
                        owners.push(row.seq);
                    }
                    let (epoch, continuation, ready_tail) = owner(path, &row)?;
                    if row.seq == newest.0 || row.seq.cmp(&newest.0) != epoch.cmp(&newest.1) {
                        return Err("conflicting selected owner".into());
                    }
                    if row.seq > newest.0 {
                        newest = (row.seq, epoch, continuation, ready_tail);
                    }
                } else {
                    versions.observe(&row, expected, limit, ms146)?;
                    // An owner-only flush leaves the logical head at an older sequence.
                    if row.key == b"0head"[..] {
                        // Validate every selected head version, including
                        // superseded records that remain in an overlapping
                        // SST. A later compatible head cannot mask a mixed
                        // MS-110/MS-120 store history.
                        if online_path(path)? {
                            if format == super::NativeFormat::Ms147
                                && !heads.contains_key(&row.seq)
                                && heads.len() >= MS147_MAX_SURVIVING_HEADS
                            {
                                return Err("selected head capacity".into());
                            }
                            head_space = head_space
                                .checked_sub(row.value.len())
                                .ok_or("selected head space")?;
                            let ValueDeletable::Value(value) = &row.value else {
                                return Err("missing selected head".into());
                            };
                            // Copy only the head. A slice could retain an entire block.
                            heads.insert(
                                row.seq,
                                RowEntry {
                                    key: b"0head".as_slice().into(),
                                    value: ValueDeletable::Value(value.to_vec().into()),
                                    ..row.clone()
                                },
                            );
                        } else {
                            let (_, head) = decode_head(path, &row)?;
                            if row.seq > head_seq {
                                previous = Some(head);
                                previous_bytes = row.value.len();
                                head_seq = row.seq;
                            }
                        }
                    } else if ms146 && row.key.first() == Some(&b'B') {
                        if data_column(&row, true)? != 3 {
                            return Err("invalid selected build snapshot".into());
                        }
                        if !snapshot_meta.contains_key(&row.seq) && snapshot_meta.len() >= limit {
                            return Err("selected snapshot history capacity".into());
                        }
                        let mut slot = snapshot_meta.get(&row.seq).copied();
                        record_snapshot_op(&mut slot, &row, max_snapshot_rows)?;
                        if let Some(op) = slot {
                            snapshot_meta.insert(row.seq, op);
                        }
                    } else {
                        latest_data = latest_data.max(row.seq);
                    }
                }
                if row.seq == manifest.last_l0_seq() {
                    if batch.len() == max_batch_rows {
                        return Err("selected batch capacity".into());
                    }
                    batch.push(row);
                }
            }
        }
    }
    let mut newest_head_seq = head_seq;
    let mut expected_head_matches: Option<bool> = expected_head.map(|_| false);
    for row in heads.into_values() {
        let (_, head) = decode_head(path, &row)?;
        let source = head.source_revision().ok_or("missing online revision")?;
        // The latest data alone cannot rule out a write hidden by a later flush.
        if let Some(counters) = work.as_deref_mut() {
            let comparison = owners
                .len()
                .checked_add(versions.0.len())
                .and_then(|n| n.checked_mul(32))
                .ok_or("selected comparison work")?;
            counters.charge_read_work(comparison)?;
        }
        if row.seq != 1 && owners.contains(&row.seq)
            || source < row.seq
                && versions.0.keys().any(|(key, seq)| {
                    *seq > source
                        && *seq <= row.seq
                        && key != b"0head"
                        && !(ms146 && key.first() == Some(&b'B'))
                })
        {
            return Err("mixed selected control".into());
        }
        if ms146 {
            check_surviving_head_snapshot(
                &head,
                row.seq,
                source,
                snapshot_meta.get(&row.seq),
                max_snapshot_rows,
            )?;
        }
        if let Some(prior) = previous.as_ref() {
            if let Some(counters) = work.as_deref_mut() {
                counters.charge_read_work(head_match_work(
                    previous_bytes,
                    row.value.len(),
                    false,
                )?)?;
            }
            head.check_selected_parent(prior, installation(path)?, newest.1.0)?;
        }
        if let Some(expected_bytes) = expected_head {
            if let Some(counters) = work.as_deref_mut() {
                counters.charge_read_work(row.value.len())?;
            }
            // `heads` is a BTreeMap keyed by seq, so the last iteration is the newest head.
            expected_head_matches = Some(matches!(
                &row.value,
                ValueDeletable::Value(bytes) if bytes.as_ref() == expected_bytes
            ));
        }
        newest_head_seq = row.seq;
        previous = Some(head);
        previous_bytes = row.value.len();
    }
    if ms146 && !snapshot_meta.is_empty() {
        let max_op = previous
            .as_ref()
            .ok_or("missing selected head for snapshot")?
            .lifecycle_operation_id();
        for (&seq, op) in &snapshot_meta {
            if seq > newest_head_seq || op.op_id == 0 || op.op_id > max_op || owners.contains(&seq)
            {
                return Err("unbounded selected snapshot record".into());
            }
        }
    }
    if previous
        .as_ref()
        .and_then(|s| s.source_revision())
        .is_some_and(|seq| seq < latest_data)
    {
        return Err("data newer than selected source".into());
    }
    if manifest.last_l0_seq() != 0 && (newest.0 == 0 || batch.is_empty() || previous.is_none()) {
        return Err("missing selected owner, head or batch".into());
    }
    if let Some(expected) = expected {
        versions.compare(expected)?;
    }
    batch.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    Ok(Selected {
        epoch: newest.1,
        continuation: newest.2,
        ready_tail: newest.3,
        batch,
        versions_left: limit - versions.0.len(),
        previous,
        previous_bytes,
        expected_head_matches,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SnapshotOp {
    op_id: u64,
    puts: usize,
    tombstones: usize,
}

fn record_snapshot_op(
    slot: &mut Option<SnapshotOp>,
    row: &RowEntry,
    max_rows: usize,
) -> Outcome<()> {
    let (op_id, _) = super::state::lifecycle::decode_snapshot_key(row.key.as_ref())
        .ok_or("invalid WAL snapshot key")?;
    if op_id == 0 {
        return Err("invalid WAL snapshot generation".into());
    }
    let is_tombstone = row.value.is_tombstone();
    let entry = slot.get_or_insert(SnapshotOp {
        op_id,
        puts: 0,
        tombstones: 0,
    });
    if entry.op_id != op_id {
        return Err("mixed snapshot generations".into());
    }
    if is_tombstone {
        if entry.puts != 0 {
            return Err("mixed snapshot puts and tombstones".into());
        }
        entry.tombstones = entry
            .tombstones
            .checked_add(1)
            .ok_or("snapshot tombstone overflow")?;
        if entry.tombstones > max_rows {
            return Err("snapshot tombstone capacity".into());
        }
    } else {
        if entry.tombstones != 0 {
            return Err("mixed snapshot puts and tombstones".into());
        }
        entry.puts = entry.puts.checked_add(1).ok_or("snapshot put overflow")?;
        if entry.puts > max_rows {
            return Err("snapshot put capacity".into());
        }
    }
    Ok(())
}

// Exhaustive 4-way check over (before_pending, now_pending) for a surviving
// keyed 0head@seq inside selected().
fn check_surviving_head_snapshot(
    head: &State,
    seq: u64,
    source: u64,
    meta: Option<&SnapshotOp>,
    max_rows: usize,
) -> Outcome<()> {
    let Some((before_pending, now_pending, op_id, snapshot_count, tail_empty, inline_cancel)) =
        head.lifecycle_transition_state()
    else {
        return Err("missing ms146 lifecycle".into());
    };
    match (before_pending, now_pending) {
        (false, true) => {
            let expected = snapshot_count.ok_or("missing snapshot count")?;
            if source >= seq || !tail_empty || op_id == 0 {
                return Err("invalid selected build start".into());
            }
            if expected == 0 {
                if meta.is_some() {
                    return Err("unexpected empty-build snapshot records".into());
                }
            } else {
                let Some(op) = meta else {
                    return Err("missing selected build snapshot records".into());
                };
                if op.op_id != op_id || op.puts != expected || op.tombstones != 0 {
                    return Err("mismatched selected build snapshot records".into());
                }
            }
        }
        (true, false) => {
            let valid_phase = source < seq || (source == seq && inline_cancel);
            if !valid_phase || op_id == 0 {
                return Err("invalid selected snapshot retirement".into());
            }
            // None is valid for both empty-table builds and bottommost
            // SortedRun(0) compaction dropping tombstones while 0head survives.
            if let Some(op) = meta
                && (op.op_id != op_id
                    || op.puts != 0
                    || op.tombstones == 0
                    || op.tombstones > max_rows)
            {
                return Err("mismatched selected snapshot tombstones".into());
            }
        }
        (false, false) | (true, true) => {
            if meta.is_some() {
                return Err("unexpected selected snapshot records".into());
            }
        }
    }
    Ok(())
}

enum Body {
    Fence,
    Seed(Box<State>, usize),
    Owner(Epoch, Continuation, u64),
    Control(Box<State>, usize, Option<SnapshotOp>),
    Data(Box<State>, usize, Option<SnapshotOp>),
}

fn canonical<T: serde::de::DeserializeOwned + serde::Serialize>(bytes: &[u8]) -> Outcome<T> {
    let value = serde_json::from_slice(bytes).map_err(|_| "invalid WAL encoding")?;
    if serde_json::to_vec(&value)? != bytes {
        return Err("noncanonical WAL encoding".into());
    }
    Ok(value)
}

fn installation_suffix(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|installation| !installation.is_empty() && !installation.contains('/'))
}

fn installation(path: &str) -> Outcome<&str> {
    let value = path
        .strip_prefix("ms110-v3/")
        .or_else(|| path.strip_prefix("ms120-v1/"))
        .or_else(|| path.strip_prefix("ms130-v1/"))
        .or_else(|| path.strip_prefix("ms140-v2/"))
        .or_else(|| path.strip_prefix("ms146-v1/"))
        .or_else(|| path.strip_prefix("ms147-v1/"))
        .filter(|installation| !installation.is_empty() && !installation.contains('/'))
        .ok_or("wrong store identity")?;
    if path.starts_with("ms140-v2/direct-")
        || path.starts_with("ms146-v1/direct-")
        || path.starts_with("ms147-v1/direct-")
    {
        return value
            .strip_prefix("direct-")
            .filter(|installation| !installation.is_empty())
            .ok_or_else(|| "wrong direct store identity".into());
    }
    Ok(value)
}

pub(super) fn path_format(path: &str) -> Outcome<super::NativeFormat> {
    if installation_suffix(path, "ms147-v1/") {
        Ok(super::NativeFormat::Ms147)
    } else if installation_suffix(path, "ms146-v1/") {
        Ok(super::NativeFormat::Ms146)
    } else {
        let _ = online_path(path)?;
        Ok(super::NativeFormat::Legacy)
    }
}

fn online_path(path: &str) -> Outcome<bool> {
    if installation_suffix(path, "ms110-v3/") {
        Ok(false)
    } else if installation_suffix(path, "ms120-v1/")
        || installation_suffix(path, "ms130-v1/")
        || installation_suffix(path, "ms140-v2/")
        || installation_suffix(path, "ms146-v1/")
        || installation_suffix(path, "ms147-v1/")
    {
        Ok(true)
    } else {
        Err("wrong store identity".into())
    }
}

fn head_map_limit(path: &str) -> Outcome<usize> {
    Ok(if online_path(path)? {
        MAX_HEAD_MAP_ITEMS
    } else {
        MAX_LEGACY_HEAD_MAP_ITEMS
    })
}

fn check_head_map_count(path: &str, entries: usize) -> Outcome<()> {
    if entries > head_map_limit(path)? {
        return Err("oversized WAL head".into());
    }
    Ok(())
}

fn decode_head(path: &str, row: &RowEntry) -> Outcome<([usize; 3], Box<State>)> {
    decode_head_for_mode(path, row, super::sales128_profile())
}

#[cfg(test)]
pub(super) fn decode_head_for_test(
    path: &str,
    row: &RowEntry,
    sales128: bool,
) -> Outcome<([usize; 3], Box<State>)> {
    decode_head_for_mode(path, row, sales128)
}

fn decode_head_for_mode(
    path: &str,
    row: &RowEntry,
    sales128: bool,
) -> Outcome<([usize; 3], Box<State>)> {
    let ValueDeletable::Value(value) = &row.value else {
        return Err("missing WAL head".into());
    };
    if value.len() > 512 << 10 {
        return Err("oversized WAL head".into());
    }
    let (mut state, sizes): (State, [usize; 3]) = canonical(value)?;
    state.verify_seal(sizes)?;
    let online_path = online_path(path)?;
    let format = path_format(path)?;
    let ms146 = format.keyed();
    let application_path = path.starts_with("ms130-v1/") || path.starts_with("ms140-v2/") || ms146;
    let delivering_path = path.starts_with("ms140-v2/") || ms146;
    let direct_path = path.starts_with("ms140-v2/direct-")
        || path.starts_with("ms146-v1/direct-")
        || path.starts_with("ms147-v1/direct-");
    if state.online() != online_path
        || state.format()? != format
        || state.sales128() != sales128
        || (state.sales128()
            && (sizes[2] != 0
                || !state.orders_cut_zero()
                || state.failed.is_some()
                || super::subscription::target() != super::state::Target::Sales
                || state.direct_mode()
                || matches!(
                    state.application_query(),
                    None | Some(
                        rock_sql::ApplicationQuery::Anti | rock_sql::ApplicationQuery::NotIn
                    )
                )))
        || state.application_query().is_some() != application_path
        || state.delivering() != delivering_path
        || path.starts_with("ms130-v1/")
            && state
                .application_query()
                .is_some_and(|q| rock_sql::ApplicationQuery::from_id(q.id()).is_none())
        || state.direct_mode() != direct_path
    {
        return Err("store/head format mismatch".into());
    }
    if value.len() > state.head_limit() {
        return Err("oversized WAL head".into());
    }
    let source = state.binding_source().ok_or("source format mismatch")?;
    let version = if state.direct_mode() {
        state.validate_direct(installation(path)?)?;
        1
    } else {
        super::cdc::binding(source)?.0
    };
    state.validate_boundary()?;
    state.check_revision(row.seq)?;
    state.validate_recovered_head(sizes)?;
    if state.delivering() {
        state.validate_delivery(installation(path)?, super::subscription::target())?;
    }
    if state.sequence.0 == 1 {
        let expected_count = if format == super::NativeFormat::Ms147 {
            state
                .seed_receipt()
                .ok_or("missing MS-147 seed receipt")?
                .count
        } else {
            state.receipt_changes().len()
        };
        if expected_count != sizes[0] {
            return Err("WAL snapshot count".into());
        }
    }
    if !(version..=2).contains(&state.mapping_version())
        || (state.sequence.0 == 1 && state.mapping_version() != version)
        || sizes[0] > format.max_state_rows(online_path)
        || sizes[1..].iter().any(|&n| n > MAX_ROWS)
        || state.sequence.0 > row.seq
        || (state.sequence.0 == 1)
            != (row.seq == 1
                || state.replacement_seed()
                || (state.sequence.0 == 1
                    && state.online()
                    && (!state.pristine() || state.delivery_revision() != 0)))
        || (row.seq == 1 && state.replacement_seed())
    {
        return Err("invalid WAL head".into());
    }
    state.remember_sizes(sizes);
    Ok((sizes, Box::new(state)))
}

// Validate even versions that a later WAL will replace before State::restore.
fn data_column(row: &RowEntry, ms146: bool) -> Outcome<usize> {
    let key = row.key.as_ref();
    check_record(key, row.value.len(), ms146)?;
    let value = row.value.as_bytes();
    match key {
        [b'B', ..] if ms146 => {
            let (op_id, row_key) = super::state::lifecycle::decode_snapshot_key(key)
                .ok_or("invalid WAL snapshot key")?;
            if op_id == 0 {
                return Err("invalid WAL snapshot generation".into());
            }
            if let Some(bytes) = value {
                let image: Row = canonical(&bytes)?;
                if row_key != image.key() {
                    return Err("wrong WAL snapshot key".into());
                }
                image.validate()?;
            }
            Ok(3)
        }
        [b'C' | b'O', ..] => {
            if let Some(bytes) = value {
                let image: Row = canonical(&bytes)?;
                if key != image.key() {
                    return Err("wrong WAL image key".into());
                }
                match image {
                    Row::C(_, s) if s.len() <= 32 && !s.contains('\0') => {}
                    Row::O(_, _, n) => {
                        amount(n)?;
                    }
                    _ => return Err("invalid WAL customer".into()),
                }
            }
            Ok(0)
        }
        [b'S', region @ ..] => {
            if std::str::from_utf8(region)?.contains('\0') {
                return Err("invalid WAL region".into());
            }
            if let Some(bytes) = value {
                let (count, cents): (usize, String) = canonical(&bytes)?;
                let sum = cents.parse::<i128>()?;
                // Each contributing NUMERIC(18,2) has at most 18 coefficient digits.
                if !(1..=MAX_ROWS).contains(&count)
                    || sum.to_string() != cents
                    || sum.unsigned_abs() > u128::try_from(count)? * 999_999_999_999_999_999
                {
                    return Err("invalid WAL sale".into());
                }
            }
            Ok(1)
        }
        [b'P', ..] => {
            if let Some(bytes) = value {
                let (a, b): (i64, i64) = canonical(&bytes)?;
                if a != b || !(-9999..=9999).contains(&b) {
                    return Err("invalid WAL projection".into());
                }
            }
            Ok(2)
        }
        _ => Err("unknown WAL record".into()),
    }
}

// Reconstruct the final operation for each touched source key. A replacement
// also deletes obsolete keys that have no image in the new snapshot.
fn check_receipt_images(head: &State, rows: &[RowEntry]) -> Outcome<()> {
    if head.ms147() && head.sequence.0 == 1 {
        let mut images = Vec::new();
        for row in rows {
            if !matches!(row.key.first(), Some(b'C' | b'O')) {
                continue;
            }
            let Some(bytes) = row.value.as_bytes() else {
                return Err("WAL receipt images".into());
            };
            let image: Row = canonical(&bytes)?;
            if row.key.as_ref() != image.key() {
                return Err("WAL receipt images".into());
            }
            images.push(image);
        }
        let actual =
            super::state::seed_receipt_from_rows_with_order_limit(&images, head.order_limit())?;
        if head.seed_receipt() != Some(&actual) || !head.receipt_changes().is_empty() {
            return Err("WAL receipt images".into());
        }
        return Ok(());
    }
    let mut expected = BTreeMap::new();
    for change in head.receipt_changes() {
        let image = change
            .old
            .as_ref()
            .or(change.new.as_ref())
            .ok_or("empty mutation")?;
        if let Some(previous) = expected.insert(image.key(), change.new.as_ref())
            && previous != change.old.as_ref()
        {
            return Err("discontinuous WAL images".into());
        }
    }
    for row in rows {
        if !matches!(row.key.first(), Some(b'C' | b'O')) {
            continue;
        }
        match expected.remove(row.key.as_ref()) {
            Some(Some(image))
                if row.value.as_bytes().as_deref()
                    == Some(serde_json::to_vec(image)?.as_slice()) => {}
            Some(None) if row.value.is_tombstone() => {}
            None if head.replacement_seed() && row.value.is_tombstone() => {}
            _ => return Err("WAL receipt images".into()),
        }
    }
    if !expected.is_empty() {
        return Err("WAL receipt images".into());
    }
    Ok(())
}

// WriteBatch emits one sorted, deduplicated sequence. Only the seed may
// contain owner, catalog and source data together; an online control is a
// single canonical head record. State::restore owns data semantics.
fn classify(path: &str, rows: &[RowEntry]) -> Outcome<Body> {
    classify_for_mode(path, rows, super::sales128_profile())
}

#[cfg(test)]
pub(super) fn classify_for_test(path: &str, rows: &[RowEntry], sales128: bool) -> Outcome<()> {
    classify_for_mode(path, rows, sales128).map(|_| ())
}

fn classify_for_mode(path: &str, rows: &[RowEntry], sales128: bool) -> Outcome<Body> {
    let is_online = online_path(path)?;
    let format = path_format(path)?;
    let ms146 = format.keyed();
    let max_snapshot_rows = format.online_source_rows();
    let Some(first) = rows.first() else {
        return Ok(Body::Fence);
    };
    if first.create_ts.is_none() || rows.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err("invalid WAL batch".into());
    }
    let mut catalog = false;
    let mut epoch = None;
    let mut counts = [0usize; 4];
    let mut snap_op = None;
    let mut head = None;
    let mut head_bytes = 0;
    for row in rows {
        if row.seq != first.seq
            || row.create_ts != first.create_ts
            || row.expire_ts.is_some()
            || matches!(row.value, ValueDeletable::Merge(_))
            || (row.key != b"0head"[..] && row.value.len() > 1024)
        {
            return Err("mixed WAL batch".into());
        }
        match row.key.as_ref() {
            b"owner" => epoch = Some(owner(path, row)?),
            b"0head" => {
                head_bytes = row.value.len();
                head = Some(decode_head_for_mode(path, row, sales128)?);
            }
            b"catalog" => {
                let ValueDeletable::Value(value) = &row.value else {
                    return Err("missing WAL catalog".into());
                };
                let _: (String, String, String) = canonical(value)?;
                catalog = true;
            }
            _ => {
                let col = data_column(row, ms146)?;
                if col == 2 && sales128 {
                    return Err("unexpected paired record in sales128".into());
                }
                if col == 3 {
                    record_snapshot_op(&mut snap_op, row, max_snapshot_rows)?;
                }
                counts[col] += 1;
            }
        }
    }
    let online_control = is_online
        && first.key == b"0head"[..]
        && counts[0] == 0
        && counts[1] == 0
        && counts[2] == 0
        && !catalog
        && epoch.is_none()
        && (rows.len() == 1 || (ms146 && counts[3] > 0 && rows.len() == 1 + counts[3]))
        && head.as_ref().is_some_and(|(_, state)| {
            state.online() && (!state.pristine() || state.delivery_revision() != 0) && first.seq > 1
        });
    if let Some((_, state)) = &head
        && !online_control
    {
        check_receipt_images(state, rows)?;
    }
    match (epoch, head) {
        (Some((Epoch(1), Continuation::Normal, _)), Some((sizes, head)))
            if first.seq == 1
                && sizes == [counts[0], counts[1], counts[2]]
                && counts[3] == 0
                && catalog
                && head.pristine()
                && !rows.iter().any(|r| r.value.is_tombstone()) =>
        {
            Ok(Body::Seed(head, head_bytes))
        }
        (Some((e, continuation, ready_tail)), None) if rows.len() == 1 && first.seq > 1 => {
            Ok(Body::Owner(e, continuation, ready_tail))
        }
        (None, Some((_, head))) if online_control => {
            if ms146 {
                let source = head.source_revision().ok_or("missing online revision")?;
                check_surviving_head_snapshot(
                    &head,
                    first.seq,
                    source,
                    snap_op.as_ref(),
                    max_snapshot_rows,
                )?;
            }
            Ok(Body::Control(head, head_bytes, snap_op))
        }
        (None, Some((_, head)))
            if is_online
                && counts[0] > 0
                && !head.replacement_seed()
                && !catalog
                && first.seq > 1 =>
        {
            if !ms146 && counts[3] != 0 {
                return Err("unexpected snapshot rows".into());
            }
            if ms146 {
                if snap_op.is_some_and(|op| op.puts != 0) {
                    return Err("snapshot puts forbidden in data batch".into());
                }
                let source = head.source_revision().ok_or("missing online revision")?;
                check_surviving_head_snapshot(
                    &head,
                    first.seq,
                    source,
                    snap_op.as_ref(),
                    max_snapshot_rows,
                )?;
            }
            Ok(Body::Data(head, head_bytes, snap_op))
        }
        (None, Some((_, head)))
            if !is_online
                && (counts[0] > 0 || head.replacement_seed())
                && counts[3] == 0
                && !catalog
                && first.seq > 1 =>
        {
            Ok(Body::Data(head, head_bytes, None))
        }
        _ => Err("invalid WAL contents".into()),
    }
}

fn identity(path: &str, manifest: &VersionedManifest) -> Outcome<()> {
    online_path(path)?;
    if !manifest.initialized()
        || !manifest.external_dbs().is_empty()
        || manifest.wal_object_store_uri().is_some()
        || !manifest.segments().is_empty()
        || manifest.segment_extractor_name().is_some()
    {
        return Err("wrong store identity".into());
    }
    Ok(())
}

// The maintenance flush must have selected exactly its own owner marker.
#[cfg(test)]
async fn verify_drain(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    expected: &Images,
    continuation: Continuation,
) -> Outcome<()> {
    verify_drain_with_work(store, path, manifest, expected, continuation, None).await
}

pub(super) async fn verify_drain_with_work(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    expected: &Images,
    continuation: Continuation,
    mut work: Option<&mut Counters>,
) -> Outcome<()> {
    identity(path, manifest)?;
    let mut remaining = VERIFY_BYTES;
    let Selected { epoch, batch, .. } = selected(
        store,
        path,
        manifest,
        &mut remaining,
        inventory_limit(path).objects,
        Some(expected),
        &mut work,
    )
    .await?;
    if epoch.0 != manifest.writer_epoch()
        || !matches!(
            classify(path, &batch)?,
            Body::Owner(_, found, _) if found == continuation
        )
    {
        return Err("missing maintenance owner".into());
    }
    Ok(())
}

/// Bounded owned raw non-owner image captured during the single restore scan (MS-153A.1 v8 §2).
/// Never retains slices pinning SSTs. Enforces `MS147_MAX_CAPTURE_ROWS = 2,114`, uniqueness,
/// and excludes `b"owner"`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct RawRestoreCapture {
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl RawRestoreCapture {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn record(&mut self, key: &[u8], value: &[u8]) -> Outcome<()> {
        if key == b"owner" {
            return Ok(());
        }
        if key.is_empty() || key.len() > 128 || value.len() > 96 * 1024 {
            return Err("raw capture record size bound".into());
        }
        if self.rows.contains_key(key) {
            return Err("duplicate key in raw restore capture".into());
        }
        if self.rows.len() >= MS147_MAX_CAPTURE_ROWS {
            return Err("raw restore capture row limit".into());
        }
        self.rows.insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn rows(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.rows
    }

    pub(super) fn work_cost(&self) -> Outcome<usize> {
        self.rows.iter().try_fold(0usize, |acc, (k, v)| {
            acc.checked_add(k.len())
                .and_then(|n| n.checked_add(v.len()))
                .and_then(|n| n.checked_add(64))
                .ok_or_else(|| "raw capture work overflow".into())
        })
    }

    pub(super) fn to_images(&self) -> Outcome<Images> {
        Ok(self.rows.clone())
    }
}

/// Specialized metered C4b verification after owner activation and idle wait,
/// before startup GC, pending recovery, expiry, admission, or READY (MS-153A.1 v8 §2).
#[allow(clippy::too_many_arguments)]
pub(in crate::native) async fn verify_reconciled_activation(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    expected_image: &RawRestoreCapture,
    req: &super::db::C4bRequirement,
    activated_epoch: u64,
    expected_continuation: Continuation,
    expected_ready_tail: u64,
    current_ledger_remaining: usize,
    mut work: Option<&mut Counters>,
) -> Outcome<()> {
    identity(path, manifest)?;
    let expected_epoch = req
        .writer_epoch
        .checked_add(1)
        .ok_or("C4b epoch overflow")?;
    let expected_seq = req
        .verified_storage_seq
        .checked_add(1)
        .ok_or("C4b sequence overflow")?;
    let expected_replay_after = req
        .verified_wal_highwater
        .checked_add(2)
        .ok_or("C4b replay watermark overflow")?;
    let expected_next_wal = req
        .verified_wal_highwater
        .checked_add(3)
        .ok_or("C4b next WAL ID overflow")?;
    if activated_epoch != expected_epoch || manifest.writer_epoch() != expected_epoch {
        return Err("C4b writer epoch mismatch".into());
    }
    if manifest.last_l0_seq() != expected_seq {
        return Err("C4b selected sequence mismatch".into());
    }
    if manifest.replay_after_wal_id() != expected_replay_after {
        return Err("C4b replay watermark mismatch".into());
    }
    if manifest.next_wal_sst_id() != expected_next_wal {
        return Err("C4b next WAL SST ID mismatch".into());
    }
    if manifest.id() <= req.preopen_manifest_id {
        return Err("C4b post-activation manifest did not advance".into());
    }
    // Require empty active WAL suffix by complete metered canonical WAL listing.
    let wal_limit = inventory_limit(path).objects;
    let mut wal_seen: usize = 0;
    let wal_prefix = object_store::path::Path::from(format!("{path}/wal/"));
    let mut wal_list = store.list(Some(&wal_prefix));
    while let Some(meta) = wal_list.try_next().await? {
        wal_seen = wal_seen
            .checked_add(1)
            .filter(|&n| n <= wal_limit)
            .ok_or("C4b WAL suffix listing bound exceeded")?;
        if let Some(counters) = work.as_deref_mut() {
            counters.charge_read_work(1_024)?;
        }
        let name = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{path}/wal/"))
            .ok_or("C4b invalid WAL path")?;
        let id = name
            .strip_suffix(".sst")
            .ok_or("C4b malformed WAL filename")?
            .parse::<u64>()?;
        if id == 0 || name != format!("{id:020}.sst") {
            return Err("C4b non-canonical WAL filename".into());
        }
        if id > expected_replay_after {
            return Err("C4b unexpected active WAL suffix".into());
        }
    }
    // Metered selected verification against the captured raw non-owner image.
    if let Some(counters) = work.as_deref_mut() {
        counters.charge_read_work(expected_image.work_cost()?)?;
    }
    let expected = expected_image.to_images()?;
    let mut remaining = VERIFY_BYTES;
    let Selected {
        epoch,
        continuation,
        ready_tail,
        batch,
        versions_left,
        ..
    } = selected(
        store,
        path,
        manifest,
        &mut remaining,
        inventory_limit(path).objects,
        Some(&expected),
        &mut work,
    )
    .await?;
    if epoch.0 != expected_epoch
        || continuation != expected_continuation
        || ready_tail != expected_ready_tail
        || !matches!(
            classify(path, &batch)?,
            Body::Owner(_, found_cont, found_tail)
                if found_cont == expected_continuation && found_tail == expected_ready_tail
        )
    {
        return Err("C4b activated owner boundary mismatch".into());
    }
    if versions_left < req.preopen_versions_left {
        return Err("C4b selected capacity regressed".into());
    }
    if current_ledger_remaining != req.preopen_versions_left {
        return Err("C4b ledger changed during reconciliation".into());
    }
    Ok(())
}

// Evidence only. Above 66, only maintenance may consume the verified suffix.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Verified {
    pub query: Option<rock_sql::ApplicationQuery>,
    pub sales128: bool,
    pub files: usize,
    pub seq: u64,
    pub epoch: u64,
    pub ownerless_fences: u64,
    pub continuation: Continuation,
    pub ready_tail: u64,
}

impl Verified {
    pub(super) fn check_definition(
        &self,
        requested: Option<rock_sql::ApplicationQuery>,
    ) -> Outcome<()> {
        if self.query != requested {
            return Err("incompatible application definition".into());
        }
        Ok(())
    }
}

pub(in crate::native) struct ProfileVersionLedger {
    remaining: usize,
    generation: u64,
    data_rows: usize,
}

impl ProfileVersionLedger {
    #[cfg(test)]
    pub(in crate::native) fn from_verified(remaining: usize) -> Outcome<Self> {
        Self::from_verified_profile(remaining, false)
    }

    pub(in crate::native) fn from_verified_profile(
        remaining: usize,
        sales128: bool,
    ) -> Outcome<Self> {
        if remaining > ONLINE_VERSIONS {
            return Err("MS-147 verified version reserve".into());
        }
        Ok(Self {
            remaining,
            generation: 0,
            data_rows: if sales128 {
                SALES128_MAX_ORDINARY_DATA_VERSIONS
            } else {
                MS147_MAX_ORDINARY_DATA_VERSIONS
            },
        })
    }

    pub(in crate::native) fn remaining(&self) -> usize {
        self.remaining
    }

    /// Read-only snapshot of `(generation, remaining)` for MS-153A.2 observation binding.
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn snapshot(&self) -> (u64, usize) {
        (self.generation, self.remaining)
    }

    pub(in crate::native) fn reserve(&mut self, rows: usize) -> Outcome<()> {
        let next_gen = self
            .generation
            .checked_add(1)
            .ok_or("MS-147 version ledger generation exhausted")?;
        let next_remaining = self
            .remaining
            .checked_sub(rows)
            .ok_or("MS-147 recovery version reserve")?;
        self.remaining = next_remaining;
        self.generation = next_gen;
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::native) fn build_cycle_versions(source_rows: usize) -> Outcome<usize> {
        Self::build_cycle_versions_for_data(source_rows, MS147_MAX_ORDINARY_DATA_VERSIONS)
    }

    pub(in crate::native) fn build_cycle_versions_for_data(
        source_rows: usize,
        data_rows: usize,
    ) -> Outcome<usize> {
        let b_puts = source_rows
            .checked_add(1)
            .ok_or("MS-147 build version overflow")?;
        b_puts
            .checked_add(Self::pending_extension_versions_for_data(
                0,
                source_rows,
                data_rows,
            )?)
            .ok_or_else(|| "MS-147 build version overflow".into())
    }

    #[cfg(test)]
    pub(in crate::native) fn pending_extension_versions(
        tail_len: usize,
        snapshot_rows: usize,
    ) -> Outcome<usize> {
        Self::pending_extension_versions_for_data(
            tail_len,
            snapshot_rows,
            MS147_MAX_ORDINARY_DATA_VERSIONS,
        )
    }

    pub(in crate::native) fn pending_extension_versions_for_data(
        tail_len: usize,
        snapshot_rows: usize,
        data_rows: usize,
    ) -> Outcome<usize> {
        let remaining_tails = 4usize.checked_sub(tail_len).ok_or("MS-147 pending tail")?;
        let tail_versions = remaining_tails
            .checked_mul(data_rows)
            .ok_or("MS-147 pending version overflow")?;
        let inline_cancel = snapshot_rows
            .checked_add(data_rows)
            .ok_or("MS-147 pending version overflow")?;
        // INV-07: even an inline cancellation must leave six changed Acks and the first data grant.
        tail_versions
            .checked_add(inline_cancel)
            .and_then(|n| n.checked_add(MS147_ACKS + data_rows))
            .ok_or_else(|| "MS-147 pending version overflow".into())
    }

    pub(in crate::native) fn admits_build(&self, source_rows: usize) -> Outcome<bool> {
        Ok(self.remaining >= Self::build_cycle_versions_for_data(source_rows, self.data_rows)?)
    }

    pub(in crate::native) fn admits_pending_extension(
        &self,
        tail_len: usize,
        snapshot_rows: usize,
    ) -> Outcome<bool> {
        Ok(self.remaining
            >= Self::pending_extension_versions_for_data(tail_len, snapshot_rows, self.data_rows)?)
    }

    pub(in crate::native) fn admits_ordinary_data(&self) -> bool {
        self.remaining >= self.data_rows
    }

    pub(in crate::native) fn admits_control(&self) -> bool {
        self.remaining >= 1
    }
}

#[cfg(test)]
pub(super) async fn verify(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
) -> Outcome<Verified> {
    verify_inner(store, path, manifest, None)
        .await
        .map(|(verified, _)| verified)
}

#[cfg(test)]
pub(super) async fn verify_with_work(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
    work: &mut Counters,
) -> Outcome<Verified> {
    verify_inner(store, path, manifest, Some(work))
        .await
        .map(|(verified, _)| verified)
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
const MS147_HEAD_MAP_ITEMS: usize = 5 * 32; // 160: matches preflight::preflight and line 2251.

/// Independently derived worst-case MS-153A.2 observation work bound (empty replay suffix).
/// Covers: `fetch` (48 MiB), `ONLINE_VERSIONS` non-owner rows, `ONLINE_VERSIONS` owner rows (<=1024 B),
/// `MS147_MAX_SURVIVING_HEADS` `0head` rows (fixed with `MS147_HEAD_MAP_ITEMS = 160` + 25x per byte
/// for <=1 MiB head space), `MS147_SEED_CHECK_WORK`, selected head loop comparisons, `head_match_work`,
/// expected-head byte equality (<=1 MiB across heads), plus ancillary `CLASSIFY_WORK` (pre + optional
/// post-flush + final), WAL listings (3x `MS147_STOP.objects` * 1024), remote manifest/compactions reads
/// (3x 2 * 2 MiB), and final metadata equality check.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(in crate::native) fn ms153a2_observe_work_bound() -> Outcome<usize> {
    let format = super::NativeFormat::Ms147;
    let fetch_work = usize::try_from(VERIFY_BYTES)?;
    let non_owner_row = record_recovery_work_for_format(33, 1024, ONLINE_VERSIONS - 1, format)?;
    let owner_row = record_recovery_work_for_format(5, 1024, ONLINE_VERSIONS - 1, format)?;
    let head_fixed_per_row = (GROUP_WORK + 16_384)
        .checked_add((128 + 32) * MAX_HEAD_ENTRY_WORK + 32 * 32 * 32)
        .and_then(|n| {
            n.checked_add(MS147_HEAD_MAP_ITEMS * MAX_HEAD_ENTRY_WORK + MS147_HEAD_MISC_WORK)
        })
        .and_then(|n| {
            n.checked_add(version_entry_work_for_format(5, ONLINE_VERSIONS - 1, format).ok()?)
        })
        .ok_or("A.2 head fixed work overflow")?;
    let head_space: usize = 1 << 20;
    let selected_total = fetch_work
        .checked_add(
            ONLINE_VERSIONS
                .checked_mul(non_owner_row)
                .ok_or("A.2 non-owner overflow")?,
        )
        .and_then(|n| n.checked_add(ONLINE_VERSIONS.checked_mul(owner_row)?))
        .and_then(|n| n.checked_add(MS147_MAX_SURVIVING_HEADS.checked_mul(head_fixed_per_row)?))
        .and_then(|n| n.checked_add(25usize.checked_mul(head_space)?))
        .and_then(|n| n.checked_add(MS147_SEED_CHECK_WORK))
        .and_then(|n| {
            n.checked_add(MS147_MAX_SURVIVING_HEADS.checked_mul(2 * ONLINE_VERSIONS * 32)?)
        })
        .and_then(|n| n.checked_add(4usize.checked_mul(head_space)?))
        .and_then(|n| n.checked_add(head_space)) // expected_head byte equality (worst case across all heads)
        .ok_or("A.2 selected total overflow")?;
    let max_wal_list = MS147_STOP.objects;
    let ancillary = 3usize
        .checked_mul(super::db::inherited::CLASSIFY_WORK)
        // Cover all 4 WAL listings (pre, optional post-flush, verify_with_versions_and_head, final).
        .and_then(|n| n.checked_add(4 * max_wal_list * 1024))
        // Pre + optional post-flush + final manifest/compactions reads + boundary reads.
        .and_then(|n| n.checked_add(6 * (2 << 20)))
        .and_then(|n| n.checked_add(2 * 40)) // gc/manifest.boundary + gc/compactions.boundary
        .and_then(|n| n.checked_add(2 << 20)) // final metadata equality / canonical head copy
        .ok_or("A.2 ancillary overflow")?;
    selected_total
        .checked_add(ancillary)
        .ok_or_else(|| "A.2 observe work overflow".into())
}

pub(super) async fn verify_with_versions(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
    work: Option<&mut Counters>,
) -> Outcome<(Verified, usize)> {
    verify_inner_with_head(store, path, manifest, work, None)
        .await
        .map(|(verified, left, _)| (verified, left))
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) async fn verify_with_versions_and_head(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
    work: Option<&mut Counters>,
    expected_head: Option<&[u8]>,
) -> Outcome<(Verified, usize, Option<bool>)> {
    verify_inner_with_head(store, path, manifest, work, expected_head).await
}

#[cfg(test)]
async fn verify_inner(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
    work: Option<&mut Counters>,
) -> Outcome<(Verified, usize)> {
    verify_inner_with_head(store, path, manifest, work, None)
        .await
        .map(|(verified, left, _)| (verified, left))
}

#[cfg(test)]
pub(super) async fn verify_profile_versions_left(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
    work: &mut Counters,
) -> Outcome<(Verified, usize)> {
    verify_inner(store, path, manifest, Some(work)).await
}

async fn verify_inner_with_head(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
    mut work: Option<&mut Counters>,
    expected_head: Option<&[u8]>,
) -> Outcome<(Verified, usize, Option<bool>)> {
    identity(path, manifest)?;
    // WalReader::list ignores unexpected names. Check every key directly.
    let prefix = Path::from(format!("{path}/wal"));
    let mut list = store.list(Some(&prefix));
    let mut files = Vec::new();
    let mut tables_left = inventory_limit(path).objects;
    let mut boundary_fence = false;
    while let Some(item) = list.try_next().await? {
        tables_left = tables_left.checked_sub(1).ok_or("recovery object count")?;
        let id = item
            .location
            .filename()
            .and_then(|s| s.strip_suffix(".sst"))
            .ok_or("invalid WAL name")?
            .parse::<u64>()?;
        if id == 0 || item.location.as_ref() != format!("{prefix}/{id:020}.sst") {
            return Err("invalid WAL path".into());
        }
        if id == manifest.replay_after_wal_id() {
            boundary_fence = item.size == 0;
        }
        if id > manifest.replay_after_wal_id() {
            if files.len() == MAX_IN_FLIGHT || item.size > MAX_WAL_BYTES {
                return Err("replay reserve".into());
            }
            files.push((id, item.size));
        }
    }
    files.sort_unstable();
    let mut last = manifest.replay_after_wal_id();
    for &(id, _) in &files {
        if last.checked_add(1) != Some(id) {
            return Err("missing WAL".into());
        }
        last = id;
    }
    // Retain the conservative WAL ID headroom: 0.19.0 probes powers of two
    // up through 128 in its initial round, including for an empty suffix.
    last.checked_add(2 + 128).ok_or("WAL id exhausted")?;
    if manifest.next_wal_sst_id() > last + 1 {
        return Err("missing WAL".into());
    }
    let writer = Epoch(manifest.writer_epoch());
    writer.0.checked_add(1).ok_or("writer epoch exhausted")?;
    let mut remaining = VERIFY_BYTES;
    let Selected {
        mut epoch,
        mut continuation,
        mut ready_tail,
        batch,
        mut versions_left,
        mut previous,
        mut previous_bytes,
        expected_head_matches,
    } = selected_with_head(
        store.as_ref(),
        path,
        manifest,
        &mut remaining,
        tables_left,
        None,
        expected_head,
        &mut work,
    )
    .await?;
    let mut seq = manifest.last_l0_seq();
    let mut fence = false;
    let mut recovering = false;
    let mut ownerless_fences = 0u64;
    let format = path_format(path)?;
    let max_batch_rows = format.max_batch_rows();
    for (index, &(id, size)) in files.iter().enumerate() {
        let key = prefix.clone().join(format!("{id:020}.sst"));
        let buffer = fetch(store.as_ref(), &key, Some(size), &mut remaining, &mut work).await?;
        let mut iter = WalReader::new(path, buffer).get(id).iterator().await?;
        let mut rows = Vec::new();
        while let Some(row) = iter.next().await? {
            if rows.len() == max_batch_rows {
                return Err("WAL batch capacity".into());
            }
            charge_record(path, &mut work, &row, 0)?;
            rows.push(row);
        }
        if (size == 0) != rows.is_empty() {
            return Err("invalid WAL size".into());
        }
        let body = classify(path, &rows)?;
        if index == 0 && rows.first().is_some_and(|r| r.seq == seq) {
            if rows != batch {
                return Err("unmatched WAL overlap".into());
            }
            continue;
        }
        // A flush can retain every replayed version. Reserve only once for
        // the first overlapping batch and exclude owner-only maintenance.
        let added = rows.iter().filter(|r| r.key != b"owner"[..]).count();
        versions_left = versions_left
            .checked_sub(added)
            .ok_or("recovery history reserve")?;
        if let Some(row) = rows.first() {
            seq = seq.checked_add(1).ok_or("WAL sequence exhausted")?;
            if row.seq != seq {
                return Err("noncontiguous WAL sequence".into());
            }
        }
        match body {
            // The last writable open starts with at most 66 active files.
            Body::Fence if index <= MAX_IN_FLIGHT - 2 => {
                recovering = true;
                epoch = Epoch(epoch.0.checked_add(1).ok_or("fence epoch exhausted")?);
                ownerless_fences = ownerless_fences
                    .checked_add(1)
                    .ok_or("fence count exhausted")?;
            }
            Body::Seed(head, head_bytes) if index == 1 && fence && epoch == Epoch(1) => {
                previous = Some(head);
                previous_bytes = head_bytes;
                recovering = false;
                ownerless_fences = 0;
            }
            // A size-triggered freeze may place the preceding fence exactly
            // at the replay watermark. Require its canonical object and EOF.
            Body::Owner(e, next, tail) if index == 0 && boundary_fence && e > epoch => {
                let id = manifest.replay_after_wal_id();
                let key = prefix.clone().join(format!("{id:020}.sst"));
                fetch(store.as_ref(), &key, Some(0), &mut remaining, &mut work).await?;
                epoch = e;
                continuation = next;
                ready_tail = tail;
                recovering = true;
                ownerless_fences = 0;
            }
            // Under exclusive custody a manifest-only interruption advances
            // writer_epoch with no WAL. Every actual fence consumes an epoch.
            Body::Owner(e, next, tail) if fence && e >= epoch => {
                epoch = e;
                continuation = next;
                ready_tail = tail;
                ownerless_fences = 0;
            }
            Body::Control(head, head_bytes, snap_op) if index < ORDINARY && !recovering => {
                ownerless_fences = 0;
                let prior = previous.as_ref().ok_or("missing selected head")?;
                if let Some(counters) = work.as_deref_mut() {
                    counters.charge_read_work(head_match_work(
                        previous_bytes,
                        head_bytes,
                        false,
                    )?)?;
                }
                let is_lifecycle = head.matches_control(prior);
                let is_delivery = head.matches_delivery_control(prior);
                if !head.online() || !prior.online() || !(is_lifecycle || is_delivery) {
                    return Err("discontinuous lifecycle control".into());
                }
                if head.ms146() {
                    if is_delivery {
                        if snap_op.is_some() {
                            return Err("unexpected snapshot rows on delivery control".into());
                        }
                    } else if let Some(prior_count) = prior.pending_snapshot_count() {
                        let expected = (prior_count > 0).then_some(SnapshotOp {
                            op_id: head.lifecycle_operation_id(),
                            puts: 0,
                            tombstones: prior_count,
                        });
                        if snap_op != expected {
                            return Err("mismatched control snapshot tombstones".into());
                        }
                    }
                }
                previous = Some(head);
                previous_bytes = head_bytes;
            }
            // A recovered owner flushes before any new ordinary work.
            Body::Data(head, head_bytes, snap_op) if index < ORDINARY && !recovering => {
                ownerless_fences = 0;
                let prior = previous.as_ref().ok_or("missing selected head")?;
                if let Some(counters) = work.as_deref_mut() {
                    counters.charge_read_work(head_match_work(
                        previous_bytes,
                        head_bytes,
                        head.replacement_seed(),
                    )?)?;
                }
                // Selection is the first input after the owner-only activation
                // flush. A quarantined orders group never mutates its P keys.
                let installation = installation(path)?;
                if head.replacement_seed()
                    && let Some(previous_head) = batch.iter().find(|row| row.key == b"0head"[..])
                {
                    charge_record(path, &mut work, previous_head, 0)?;
                }
                if head.replacement_seed()
                    && (manifest.last_l0_seq().checked_add(1) != Some(seq)
                        || !matches!(classify(path, &batch)?, Body::Owner(_, _, _)))
                    || head.failed.is_some() && rows.iter().any(|r| r.key.starts_with(b"P"))
                    || !head.matches_parent(prior, installation, epoch.0)
                {
                    return Err(if head.replacement_seed() {
                        "wrong replacement parent"
                    } else {
                        "discontinuous WAL receipt"
                    }
                    .into());
                }
                if head.ms146() {
                    let expected = match (prior.pending_snapshot_count(), head.pending()) {
                        (Some(prior_count), false) if prior_count > 0 => Some(SnapshotOp {
                            op_id: head.lifecycle_operation_id(),
                            puts: 0,
                            tombstones: prior_count,
                        }),
                        _ => None,
                    };
                    if snap_op != expected {
                        return Err("mismatched inline-cancel snapshot tombstones".into());
                    }
                }
                previous = Some(head);
                previous_bytes = head_bytes;
            }
            _ => return Err("unverified recovery WAL".into()),
        }
        fence = rows.is_empty();
    }
    if seq == 0 || epoch > writer {
        return Err("missing seed or inconsistent writer epoch".into());
    }
    seq.checked_add(1).ok_or("WAL sequence exhausted")?;
    Ok((
        Verified {
            query: previous.as_ref().and_then(|head| head.application_query()),
            sales128: previous.as_ref().is_some_and(|head| head.sales128()),
            files: files.len(),
            seq,
            epoch: epoch.0,
            ownerless_fences,
            continuation,
            ready_tail,
        },
        versions_left,
        expected_head_matches,
    ))
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::{Change, Engine, LIMITS, MS110_LIMITS, Row, SourceEnd, Tx};
    use super::*;
    use rock_algebra::Plan;
    use rock_engine::JoinCountEngine;
    use rock_meta::RelationSchema;
    use slatedb::{
        Db, Settings, WriteBatch,
        config::{CloseOptions, FlushOptions, FlushType},
    };

    const PATH: &str = "ms110-v3/test";

    #[tokio::test]
    async fn ms148_selected_and_wal_share_one_fetch_allowance() -> Outcome<()> {
        let store = InMemory::new();
        let key = Path::from("ms147-v1/test/compacted/00000000000000000000000001.sst");
        store.put(&key, vec![0; 2 << 20].into()).await?;
        let mut left = VERIFY_BYTES;
        for _ in 0..24 {
            fetch(&store, &key, None, &mut left, &mut None).await?;
        }
        assert_eq!(left, 0);
        let wal = Path::from("ms147-v1/test/wal/00000000000000000001.sst");
        store.put(&wal, vec![0].into()).await?;
        let result = fetch(&store, &wal, Some(1), &mut left, &mut None).await;
        assert!(matches!(result, Err(e) if e.to_string() == "recovery bytes"));
        Ok(())
    }

    fn charge_ms147_selected_pass(counters: &mut Counters) -> Outcome<usize> {
        let format = super::super::NativeFormat::Ms147;
        for versions_seen in 1..=ONLINE_VERSIONS {
            counters.charge_read_work(record_recovery_work_for_format(
                18,
                1_024,
                versions_seen,
                format,
            )?)?;
        }
        let mut worst_head_pass = 0usize;
        for (bytes, count) in [
            (8 << 10, 128usize),
            (16 << 10, 64),
            (32 << 10, 32),
            (64 << 10, 16),
            (96 << 10, 10),
        ] {
            let per_head = head_preflight_work(bytes)?
                .checked_mul(2)
                .and_then(|n| {
                    n.checked_add(delivery_recovery_work("ms147-v1/direct-test", bytes).ok()?)
                })
                .and_then(|n| n.checked_add(128 * MAX_HEAD_ENTRY_WORK + 32 * 32 * 32))
                .and_then(|n| n.checked_add(32 * MAX_HEAD_ENTRY_WORK))
                .and_then(|n| {
                    n.checked_add(head_recovery_work_for_format(bytes, 160, format).ok()?)
                })
                .and_then(|n| {
                    n.checked_add(
                        version_entry_work_for_format(5, ONLINE_VERSIONS - 1, format).ok()?,
                    )
                })
                .and_then(|n| n.checked_add((ONLINE_VERSIONS * 2).checked_mul(32)?))
                .and_then(|n| n.checked_add(head_match_work(bytes, bytes, false).ok()?))
                .ok_or("head recovery work overflow")?;
            worst_head_pass = worst_head_pass.max(
                per_head
                    .checked_mul(count)
                    .ok_or("selected head work overflow")?,
            );
        }
        counters.charge_read_work(worst_head_pass)?;
        for versions_seen in 1..=ONLINE_VERSIONS {
            counters.charge_read_work(record_recovery_work_for_format(
                5,
                80,
                versions_seen,
                format,
            )?)?;
        }
        counters.charge_read_work(48 << 20)?;
        Ok(worst_head_pass)
    }

    fn charge_ms147_recovery(counters: &mut Counters) -> Outcome<(usize, usize, usize)> {
        let format = super::super::NativeFormat::Ms147;
        let first = charge_ms147_selected_pass(counters)?;
        let second = charge_ms147_selected_pass(counters)?;
        assert_eq!(first, second);
        counters.charge_read_work(MS147_SEED_CHECK_WORK)?;
        counters.charge_read_work(2 * 197_751_198)?;
        let restore_records = 2_115usize
            .checked_mul(super::super::state::record_restore_work_for_format(
                18, 1_024, format,
            )?)
            .ok_or("restore record work overflow")?;
        counters.charge_read_work(super::super::state::head_restore_work(96 << 10)?)?;
        counters.charge_read_work(restore_records)?;
        let lifecycle = super::super::state::lifecycle::ms147_progress_work(1_024, 4_000_000_000)?;
        let cleanup = super::super::state::lifecycle::ms147_cleanup_work()?;
        // Production MS-147 activation_work_for_format(false, Ms147) funds lifecycle
        // progress, 1,056-row depth-44 map work, 7 * ONLINE_HEAD, and 1,024-tombstone cleanup.
        counters.charge_work(super::super::state::lifecycle::activation_work_for_format(
            false, format,
        )?)?;
        counters.charge_work(super::super::subscription::TURN_WORK)?;
        Ok((first, lifecycle, cleanup))
    }

    #[test]
    fn ms148_recovery_distinguishes_gate_two_estimate_from_implemented_charges() -> Outcome<()> {
        // #769 measured the format-specific construction. Gate 2 predates those charges.
        let mut exact = Counters::default();
        exact.begin_profile_work(1_897_335_548);
        assert_eq!(
            charge_ms147_recovery(&mut exact)?,
            (337_649_920, 286_531_584, 22_610_918)
        );
        assert_eq!(exact.work_limit(), 0);

        for budget in [1_789_226_154, 1_897_335_547] {
            let mut short = Counters::default();
            short.begin_profile_work(budget);
            assert_eq!(
                charge_ms147_recovery(&mut short).unwrap_err().to_string(),
                "replacement work limit"
            );
        }
        let mut shared = Counters::default();
        shared.begin_profile_work(super::super::MS147_RECOVERY_WORK);
        charge_ms147_recovery(&mut shared)?;
        assert_eq!(shared.work_limit(), 102_664_452);
        assert_eq!(
            shared.charge_work(210_773_846),
            Err("replacement work limit")
        );
        assert_eq!(shared.work_limit(), 102_664_452);
        Ok(())
    }

    #[test]
    fn ms147_gate2_worst_recovery_work_probe() -> Outcome<()> {
        let mut counters = Counters::default();
        counters.begin_profile_work(2_000_000_000);
        let (worst_head_pass, lifecycle, cleanup) = charge_ms147_recovery(&mut counters)?;
        let total = counters.work_spent();
        let cleanup_reserve = counters.work_limit();
        eprintln!(
            "worst_head_pass={worst_head_pass} lifecycle_work={lifecycle} cleanup_work={cleanup} \
             recovery_work={total} cleanup_reserve={cleanup_reserve}"
        );
        assert!(total < 2_000_000_000);
        assert!(counters.charge_work(cleanup_reserve + 1).is_err());
        counters.charge_work(cleanup_reserve)?;
        let mut exact = Counters::default();
        exact.begin_profile_work(total);
        charge_ms147_recovery(&mut exact)?;
        let mut one_over = Counters::default();
        one_over.begin_profile_work(total + 1);
        charge_ms147_recovery(&mut one_over)?;
        let remaining = one_over.work_limit();
        assert_eq!(
            one_over.charge_work(remaining + 1).unwrap_err(),
            "replacement work limit"
        );
        one_over.charge_work(remaining)?;
        Ok(())
    }

    async fn open(store: Arc<dyn ObjectStore>) -> Outcome<Db> {
        Ok(Db::builder(PATH, store)
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: None,
                ..Default::default()
            })
            .build()
            .await?)
    }

    async fn append(db: &Db, batch: WriteBatch) -> Outcome<()> {
        let handle = db.write(batch).await?;
        db.flush().await?;
        handle.await_durable().await?;
        Ok(())
    }

    fn wal(id: u64) -> Path {
        format!("{PATH}/wal/{id:020}.sst").into()
    }

    fn fixture_sha(bytes: &[u8]) -> String {
        ring::digest::digest(&ring::digest::SHA256, bytes)
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    const BOOT: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";

    pub(in crate::native) fn batches(n: u64, region: &str) -> Outcome<Vec<WriteBatch>> {
        Ok(fixture(n, region, 1)?.1)
    }

    fn fixture(n: u64, region: &str, mapping: u8) -> Outcome<(State, Vec<WriteBatch>)> {
        let (plan, schemas) = crate::w1g_profile()?;
        let mut engine = Engine {
            sales: rock_engine::JoinCountEngine::new(&plan, LIMITS).unwrap(),
            filtered: None,
            schemas,
            counters: Default::default(),
        };
        let mut state = State::new(BOOT.into());
        let mut batches = (1..=n)
            .map(|lsn| {
                let tx = Tx {
                    lsn: SourceEnd(lsn),
                    xid: u32::try_from(lsn - 1)?,
                    bytes: 0,
                    changes: vec![Change {
                        note: None,
                        old: None,
                        new: Some(Row::C(i64::try_from(lsn)?, region.into())),
                    }],
                };
                if lsn == 1 {
                    state.apply(&mut engine, &tx)
                } else {
                    state.apply_bound(&mut engine, &tx, BOOT, mapping)
                }
            })
            .collect::<Outcome<Vec<_>>>()?;
        batches[0].put(b"owner", owner_value(PATH, 1, Continuation::Normal, 0));
        Ok((state, batches))
    }

    fn repeated_fixture(n: u64, mode: u8) -> Outcome<Vec<WriteBatch>> {
        let (plan, schemas) = crate::w1g_profile()?;
        let mut engine = Engine {
            sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
            filtered: (mode == 5).then(|| JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
            schemas,
            counters: Default::default(),
        };
        let mut state = State::new_overlap(BOOT.into(), mode);
        let mut region = "North";
        let mut batches = Vec::with_capacity(usize::try_from(n)?);
        for lsn in 1..=n {
            let next = if region == "North" { "South" } else { "North" };
            let tx = Tx {
                lsn: SourceEnd(lsn),
                xid: u32::try_from(lsn - 1)?,
                bytes: 0,
                changes: vec![Change {
                    note: None,
                    old: (lsn > 1).then(|| Row::C(1, region.into())),
                    new: Some(Row::C(1, next.into())),
                }],
            };
            batches.push(if lsn == 1 {
                state.apply(&mut engine, &tx)?
            } else {
                state.apply_bound(&mut engine, &tx, BOOT, 1)?
            });
            region = next;
        }
        batches[0].put(b"owner", owner_value(PATH, 1, Continuation::Normal, 0));
        Ok(batches)
    }

    fn long_receipt_fixture(n: u64) -> Outcome<Vec<WriteBatch>> {
        let (plan, schemas) = crate::w1g_profile()?;
        let mut engine = Engine {
            sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
            filtered: None,
            schemas,
            counters: Default::default(),
        };
        let mut state = State::new(BOOT.into());
        let initial = Tx {
            lsn: SourceEnd(1),
            xid: 0,
            bytes: 0,
            changes: vec![
                Change {
                    note: None,
                    old: None,
                    new: Some(Row::C(1, "North".into())),
                },
                Change {
                    note: None,
                    old: None,
                    new: Some(Row::O(102, 1, 20)),
                },
            ],
        };
        let mut batches = vec![state.apply(&mut engine, &initial)?];
        let mut old_note = None;
        for lsn in 2..=n {
            let new_note = Some(if lsn % 2 == 0 { "a" } else { "b" }.repeat(8 << 10));
            let bytes = old_note.as_ref().map_or(0, String::len) + new_note.as_ref().unwrap().len();
            let old_amount = if lsn % 2 == 0 { 20 } else { 21 };
            let tx = Tx {
                lsn: SourceEnd(lsn),
                xid: u32::try_from(lsn - 1)?,
                bytes,
                changes: vec![Change {
                    note: Some((old_note.clone(), new_note.clone())),
                    old: Some(Row::O(102, 1, old_amount)),
                    new: Some(Row::O(102, 1, if old_amount == 20 { 21 } else { 20 })),
                }],
            };
            batches.push(state.apply_bound(&mut engine, &tx, BOOT, 2)?);
            old_note = new_note;
        }
        batches[0].put(b"owner", owner_value(PATH, 1, Continuation::Normal, 0));
        Ok(batches)
    }

    #[allow(clippy::too_many_arguments)]
    async fn composed_replacement_work(
        store: Arc<dyn ObjectStore>,
        db: &Db,
        manifest: &VersionedManifest,
        plan: &Plan,
        schemas: &[RelationSchema; 2],
        mode: Option<u8>,
        cut: u64,
        padding: usize,
    ) -> Outcome<usize> {
        let mut counters = Counters::default();
        counters.begin_work();
        counters.charge_read_work(padding)?;
        verify_with_work(store, PATH, manifest, &mut counters).await?;

        let mut engine = Engine {
            sales: JoinCountEngine::new(plan, MS110_LIMITS).map_err(|_| "W1-G plan")?,
            filtered: (mode == Some(5))
                .then(|| JoinCountEngine::new(plan, MS110_LIMITS).map_err(|_| "W1-G plan"))
                .transpose()?,
            schemas: schemas.clone(),
            counters,
        };
        let operation = format!("{:016x}{:032x}", 1, 1);
        let request = super::super::Request {
            installation: "test".into(),
            parent: BOOT.into(),
            cut: SourceEnd(cut),
            epoch: 1,
            operation: operation.clone(),
        };
        let state = State::restore_mode_for_request(db, &mut engine, mode, Some(&request)).await?;
        let init_work = engine.init_work()?;
        let mut counters = std::mem::take(&mut engine.counters);
        drop(engine);
        let mut candidate_engine =
            super::super::construct_after_seed(&mut counters, init_work, || {
                Ok(Engine {
                    sales: JoinCountEngine::new(plan, MS110_LIMITS).map_err(|_| "W1-G plan")?,
                    filtered: (mode == Some(5))
                        .then(|| JoinCountEngine::new(plan, MS110_LIMITS).map_err(|_| "W1-G plan"))
                        .transpose()?,
                    schemas: schemas.clone(),
                    counters: Counters::default(),
                })
            })?;
        if candidate_engine.take_init_work()? != init_work {
            return Err("engine initialization work changed".into());
        }
        candidate_engine.counters = counters;
        let seed = Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: vec![Change {
                note: None,
                old: None,
                new: Some(Row::C(99, "East".into())),
            }],
        };
        let id = format!("ms110:2:13:1:postgres:2:wfpub:3:4:5:wfslot_{operation}:1");
        state.replacement(&mut candidate_engine, request, "missing", id, &seed)?;
        Ok(candidate_engine.counters.work_spent())
    }

    #[test]
    fn recovery_work_covers_the_largest_version_map_and_charges_heads_below_restore() -> Outcome<()>
    {
        assert!(version_tree_work(9)? < version_tree_work(10)?);
        assert!(version_tree_work(69)? < version_tree_work(70)?);
        assert!(version_tree_work(70)? < version_tree_work(MAX_VERSIONS - 1)?);
        assert_eq!(head_map_limit(PATH)?, 4 * MAX_ROWS);
        assert_eq!(head_map_limit("ms120-v1/test")?, 5 * MAX_ROWS);
        check_head_map_count(PATH, 4 * MAX_ROWS)?;
        assert!(check_head_map_count(PATH, 4 * MAX_ROWS + 1).is_err());
        check_head_map_count("ms120-v1/test", 5 * MAX_ROWS)?;
        assert!(check_head_map_count("ms120-v1/test", 5 * MAX_ROWS + 1).is_err());
        assert_eq!(
            version_tree_work(MAX_VERSIONS - 1)?,
            8 * 12 * 48 + 9 + 7 * 12 * (8 + 16)
        );
        let small = record_recovery_work(9, 128, MAX_BATCH_ROWS)?;
        let large = record_recovery_work(9, 128, MAX_VERSIONS - 1)?;
        assert!(large > small);
        let tuple = |state: String| format!("[{state},[0,0,0]]");
        let empty = tuple(r#"{"overlap":{"r2":{},"r3":{},"r4":{},"r5":{}}}"#.into());
        let one = tuple(r#"{"overlap":{"r2":{"North":1},"r3":{},"r4":{},"r5":{}}}"#.into());
        let lifecycle = tuple(
            r#"{"lifecycle":{"rows":{"North":1}},"overlap":{"r2":{},"r3":{},"r4":{},"r5":{}}}"#
                .into(),
        );
        let empty_maps = count_head_maps(empty.as_bytes())?;
        let one_maps = count_head_maps(one.as_bytes())?;
        let lifecycle_maps = count_head_maps(lifecycle.as_bytes())?;
        assert_eq!(empty_maps, 0);
        assert_eq!(one_maps, 1);
        assert_eq!(lifecycle_maps, 1);
        assert!(
            head_recovery_work(one.len(), one_maps)? > head_recovery_work(empty.len(), empty_maps)?
        );
        let entries = (0..MAX_ROWS)
            .map(|i| format!("\"k{i}\":0"))
            .collect::<Vec<_>>()
            .join(",");
        let escaped_full = tuple(format!(
            r#"{{"lifecycle":{{"rows":{{{entries}}}}},"\u006fverlap":{{"r2":{{{entries}}},"r3":{{{entries}}},"r4":{{{entries}}},"r5":{{{entries}}}}}}}"#
        ));
        let maps = count_head_maps(escaped_full.as_bytes())?;
        assert_eq!(maps, MAX_HEAD_MAP_ITEMS);
        assert_eq!(
            head_recovery_work(escaped_full.len(), maps)?,
            escaped_full.len() * 12 + MAX_HEAD_MAP_ITEMS * MAX_HEAD_ENTRY_WORK + MAX_HEAD_MISC_WORK
        );
        let long_receipt = tuple(format!(
            r#"{{"overlap":{{"r2":{{}},"r3":{{}},"r4":{{}},"r5":{{}}}},"receipt":"{}"}}"#,
            "x".repeat(16 << 10)
        ));
        let long_maps = count_head_maps(long_receipt.as_bytes())?;
        assert_eq!(long_maps, 0);
        assert!(
            head_recovery_work(long_receipt.len(), long_maps)?
                < long_receipt.len() * 12
                    + MAX_HEAD_MAP_ITEMS * MAX_HEAD_ENTRY_WORK
                    + MAX_HEAD_MISC_WORK
        );
        assert!(head_recovery_work(MAX_OVERLAP_HEAD + 1, 0).is_err());
        Ok(())
    }

    #[test]
    fn ms140_head_recovery_charges_each_actual_head_for_seal_and_history() -> Outcome<()> {
        let bytes = 20_000;

        assert_eq!(
            delivery_recovery_work("ms140-v2/test", bytes)?,
            GROUP_WORK + bytes * 5 + 16_384
        );
        assert_eq!(
            delivery_recovery_work("ms140-v2/direct-test", bytes)?,
            GROUP_WORK + bytes * 5 + 16_384 + 65_536
        );
        assert_eq!(delivery_recovery_work("ms130-v1/test", bytes)?, 0);
        assert!(online_path("ms140-v2/test")?);
        assert_eq!(installation("ms140-v2/test")?, "test");
        assert!(online_path("ms140-v2/direct-test")?);
        assert_eq!(installation("ms140-v2/direct-test")?, "test");
        assert!(installation("ms140-v2/direct-").is_err());
        Ok(())
    }

    #[test]
    fn recovery_head_work_is_reserved_before_decode() -> Outcome<()> {
        let row = RowEntry {
            key: b"0head".to_vec().into(),
            value: ValueDeletable::Value(br#"not-json"#.to_vec().into()),
            seq: 1,
            create_ts: None,
            expire_ts: None,
        };
        let mut counters = Counters::default();
        counters.begin_work();
        counters.charge_read_work(super::super::LIMITS.work - 1)?;
        assert_eq!(
            charge_record(PATH, &mut Some(&mut counters), &row, 0)
                .unwrap_err()
                .to_string(),
            "replacement work limit"
        );

        let head_bytes = br#"[{},[0,0,0]]"#;
        let head = RowEntry {
            value: ValueDeletable::Value(head_bytes.to_vec().into()),
            ..row.clone()
        };
        let bytes = head_bytes.len();
        let preliminary =
            head_preflight_work(bytes)? + head_recovery_work(bytes, count_head_maps(head_bytes)?)?;
        let insertion = version_entry_work(head.key.len(), MAX_VERSIONS - 1)?;
        let mut head_counters = Counters::default();
        head_counters.begin_work();
        head_counters
            .charge_read_work(super::super::LIMITS.work - (preliminary + insertion - 1))?;
        assert_eq!(
            charge_record(PATH, &mut Some(&mut head_counters), &head, MAX_VERSIONS - 1,)
                .unwrap_err()
                .to_string(),
            "replacement work limit"
        );

        let tombstone = RowEntry {
            value: ValueDeletable::Tombstone,
            ..row
        };
        assert_eq!(
            charge_record(PATH, &mut Some(&mut counters), &tombstone, MAX_VERSIONS - 1,)
                .unwrap_err()
                .to_string(),
            "replacement work limit"
        );
        Ok(())
    }

    #[test]
    fn online_reconstruction_work_is_reserved_before_decode() -> Outcome<()> {
        let bytes = br#"[{"lifecycle":{"rows":{"N":1}}},[2,1,1]]"#;
        let row = RowEntry {
            key: b"0head".to_vec().into(),
            value: ValueDeletable::Value(bytes.to_vec().into()),
            seq: 3,
            create_ts: None,
            expire_ts: None,
        };
        let required = 2 * head_preflight_work(bytes.len())?
            + head_recovery_work(bytes.len(), count_head_maps(bytes)?)?
            + version_entry_work(row.key.len(), 0)?
            + 459_136;
        for short in [0, 1] {
            let mut counters = Counters::default();
            counters.begin_work();
            counters.charge_read_work(super::super::LIMITS.work - (required - short))?;
            let result = charge_record("ms120-v1/test", &mut Some(&mut counters), &row, 0);
            if short == 0 {
                result?;
                assert_eq!(counters.work_limit(), 0);
            } else {
                assert_eq!(result.unwrap_err().to_string(), "replacement work limit");
            }
        }
        Ok(())
    }

    #[test]
    fn escaped_binding_source_is_charged_before_decode() -> Outcome<()> {
        let source = serde_json::to_string(&format!("{}:1", "x\n".repeat(100_000)))?;
        let head = format!(
            r#"[{{"cut":1,"sequence":1,"receipt":[1,0,[]],"orders_cut":1,"failed":null,"overlap":{{"mode":5,"r3_cut":0,"r3_failed":null,"r2":{{}},"r3":{{}},"r4":{{}},"r5":{{}}}},"binding":{{"source":{source},"mapping":1,"gaps":[],"orders":null,"r3":null}}}},[0,0,0]]"#
        )
        .into_bytes();
        assert!(head.len() <= MAX_OVERLAP_HEAD);
        let row = RowEntry {
            key: b"0head".to_vec().into(),
            value: ValueDeletable::Value(head.clone().into()),
            seq: 1,
            create_ts: None,
            expire_ts: None,
        };
        let entries = count_head_maps(&head)?;
        let required = head_preflight_work(head.len())?
            .checked_add(head_recovery_work(head.len(), entries)?)
            .and_then(|n| n.checked_add(version_entry_work(row.key.len(), 0).ok()?))
            .ok_or("head work overflow")?;

        let mut short = Counters::default();
        short.begin_work();
        short.charge_read_work(super::super::LIMITS.work - (required - 1))?;
        assert_eq!(
            charge_record(PATH, &mut Some(&mut short), &row, 0)
                .unwrap_err()
                .to_string(),
            "replacement work limit"
        );

        let mut exact = Counters::default();
        exact.begin_work();
        exact.charge_read_work(super::super::LIMITS.work - required)?;
        charge_record(PATH, &mut Some(&mut exact), &row, 0)?;
        assert_eq!(exact.work_spent(), super::super::LIMITS.work);
        let decoded = decode_head(PATH, &row);
        match decoded {
            Err(error) => assert_eq!(error.to_string(), "source identity size"),
            Ok(_) => return Err("oversized escaped source was accepted".into()),
        }
        Ok(())
    }

    #[tokio::test]
    async fn recovery_head_scan_with_multiple_versions_fits_the_replacement_budget() -> Outcome<()>
    {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        for batch in repeated_fixture(63, 1)? {
            append(&db, batch).await?;
        }
        let manifest = db.manifest().clone();
        let mut counters = Counters::default();
        counters.begin_work();
        let verified = verify_with_work(store, PATH, &manifest, &mut counters).await?;
        let work = counters.work_spent();
        assert_eq!(verified.files, 64);
        assert!(work >= 63 * MAX_HEAD_MISC_WORK);
        assert!(work < super::super::LIMITS.work);
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn long_receipts_at_the_64_file_boundary_fit_the_replacement_budget() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        for batch in long_receipt_fixture(63)? {
            append(&db, batch).await?;
        }
        let manifest = db.manifest().clone();
        let mut counters = Counters::default();
        counters.begin_work();
        let verified = verify_with_work(store.clone(), PATH, &manifest, &mut counters).await?;
        assert_eq!(verified.files, 64);
        assert!(counters.work_spent() < super::super::LIMITS.work);
        let (plan, schemas) = crate::w1g_profile()?;
        let measured =
            composed_replacement_work(store, &db, &manifest, &plan, &schemas, None, 63, 0).await?;
        assert!(measured < super::super::LIMITS.work);
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn replacement_work_ledger_covers_full_recovery_and_seed_in_all_modes() -> Outcome<()> {
        for mode in [1, 2, 5] {
            let store = Arc::new(InMemory::new());
            let db = open(store.clone()).await?;
            for batch in repeated_fixture(63, mode)? {
                append(&db, batch).await?;
            }
            let manifest = db.manifest().clone();
            let writer_epoch = db.manifest().writer_epoch();
            let (plan, schemas) = crate::w1g_profile()?;
            let measured = composed_replacement_work(
                store.clone(),
                &db,
                &manifest,
                &plan,
                &schemas,
                Some(mode),
                63,
                0,
            )
            .await?;
            assert!(
                measured > 0 && measured < super::super::LIMITS.work,
                "mode {mode}"
            );
            assert_eq!(
                composed_replacement_work(
                    store.clone(),
                    &db,
                    &manifest,
                    &plan,
                    &schemas,
                    Some(mode),
                    63,
                    super::super::LIMITS.work - measured,
                )
                .await?,
                super::super::LIMITS.work,
                "mode {mode} exact boundary"
            );
            let over = composed_replacement_work(
                store,
                &db,
                &manifest,
                &plan,
                &schemas,
                Some(mode),
                63,
                super::super::LIMITS.work - measured + 1,
            )
            .await;
            assert_eq!(
                over.unwrap_err().to_string(),
                "W1-G admission: WorkLimit",
                "mode {mode} one over"
            );
            assert_eq!(
                db.manifest().writer_epoch(),
                writer_epoch,
                "mode {mode} refusal"
            );
            db.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn replacement_wal_requires_exact_selected_writer_and_mapping() -> Outcome<()> {
        for (epoch, mapping, fault) in [
            (3, 1, "mapping"),
            (1, 2, "epoch"),
            (3, 2, "preimage"),
            (3, 2, "insert"),
            (3, 2, "count"),
            (3, 2, "ordinary"),
            (3, 2, "repeated"),
            (3, 2, "nonempty"),
            (3, 2, "valid"),
        ] {
            let store = Arc::new(InMemory::new());
            let mut db = open(store.clone()).await?;
            for batch in fixture(2, "N", 2)?.1 {
                append(&db, batch).await?;
            }
            for writer in 2..=4 {
                db.close().await?;
                db = open(store.clone()).await?;
                let mut marker = WriteBatch::new();
                marker.put(b"owner", owner_value(PATH, writer, Continuation::Normal, 0));
                append(&db, marker).await?;
            }
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            assert_eq!(db.manifest().writer_epoch(), 4);
            let (prior, _) = fixture(2, "N", mapping)?;
            let (plan, schemas) = crate::w1g_profile()?;
            let mut engine = Engine {
                sales: rock_engine::JoinCountEngine::new(&plan, LIMITS).unwrap(),
                filtered: None,
                schemas,
                counters: Default::default(),
            };
            let operation = format!("{epoch:016x}{epoch:032x}");
            let id = format!("ms110:2:13:1:postgres:2:wfpub:3:4:5:wfslot_{operation}:3");
            let request = super::super::Request {
                parent: BOOT.into(),
                installation: "test".into(),
                cut: prior.cut,
                epoch,
                operation,
            };
            let seed = Tx {
                lsn: SourceEnd(3),
                xid: 0,
                bytes: 0,
                changes: if fault == "nonempty" {
                    vec![Change {
                        old: None,
                        new: Some(Row::O(7, 4, 1)),
                        note: None,
                    }]
                } else {
                    vec![]
                },
            };
            let (mut state, mut batch) =
                prior.replacement(&mut engine, request, "missing", id.clone(), &seed)?;
            let rewrite = |state: &State, batch: &mut WriteBatch, count: usize| -> Outcome<()> {
                let mut head = serde_json::to_value(state)?;
                let forged = Row::C(99, "forged".into());
                match fault {
                    "preimage" => {
                        head["receipt"][2] = serde_json::json!([{"old":forged,"new":null}])
                    }
                    "repeated" => {
                        head["receipt"][2][1]["old"] = serde_json::json!(Row::C(4, "forged".into()))
                    }
                    _ => head["receipt"][2] = serde_json::json!([{"old":null,"new":forged}]),
                }
                let changed: State = serde_json::from_value(head)?;
                batch.put(b"0head", serde_json::to_vec(&(changed, [count, 0, 0]))?);
                Ok(())
            };
            if matches!(fault, "preimage" | "insert" | "count") {
                rewrite(&state, &mut batch, usize::from(fault == "insert"))?;
            }
            append(&db, batch).await?;
            // D masks C and C masks S. Final-state restore alone cannot
            // witness what was selected by the earlier WAL files.
            for n in [4, 5] {
                let mut tx = Tx {
                    lsn: SourceEnd(n),
                    xid: u32::try_from(n)?,
                    bytes: 0,
                    changes: vec![Change {
                        old: None,
                        new: Some(Row::C(i64::try_from(n)?, "N".into())),
                        note: None,
                    }],
                };
                if n == 4 {
                    tx.changes.push(Change {
                        old: Some(Row::C(4, "N".into())),
                        new: Some(Row::C(4, "W".into())),
                        note: None,
                    });
                }
                let mut batch = state.apply_bound(&mut engine, &tx, &id, 2)?;
                if matches!(fault, "ordinary" | "repeated") && n == 4 {
                    rewrite(&state, &mut batch, 1)?;
                }
                append(&db, batch).await?;
            }
            let result = verify(store.clone(), PATH, &db.manifest()).await;
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            if matches!(fault, "valid" | "nonempty") {
                assert_eq!(result?.files, 3);
                // A subsequent interruption advances the manifest. Its
                // writer must not replace the selecting owner's witness.
                let interrupted = open(store.clone()).await?;
                assert_eq!(interrupted.manifest().writer_epoch(), 5);
                assert_eq!(verify(store, PATH, &interrupted.manifest()).await?.files, 4);
                interrupted.close().await?;
            } else {
                let expected = match fault {
                    "epoch" | "mapping" => "wrong replacement parent",
                    "preimage" => "snapshot preimage",
                    "count" => "WAL snapshot count",
                    "repeated" => "discontinuous WAL images",
                    _ => "WAL receipt images",
                };
                assert_eq!(result.unwrap_err().to_string(), expected, "{fault}");
            }
        }
        Ok(())
    }

    #[test]
    fn compare_the_latest_version_including_deletes() -> Outcome<()> {
        let put = |value: &'static str| ValueDeletable::Value(value.into());
        let row = |key: &'static str, seq, value| RowEntry {
            key: key.into(),
            value,
            seq,
            create_ts: Some(1),
            expire_ts: None,
        };
        let expected = Images::from([(b"SN".to_vec(), b"now".to_vec())]);
        let mut versions = Versions::default();
        for record in [
            row("SN", 6, put("now")),
            row("SW", 4, ValueDeletable::Tombstone),
            row("SN", 2, put("before")),
            row("SW", 3, put("obsolete")),
            row("SN", 5, ValueDeletable::Tombstone),
        ] {
            versions.observe(&record, Some(&expected), 5, false)?;
        }
        versions.compare(&expected)?;
        let deleted = row("SN", 7, ValueDeletable::Tombstone);
        assert!(
            versions
                .observe(&deleted, Some(&expected), 5, false)
                .is_err()
        );
        versions.observe(&deleted, Some(&expected), 6, false)?;
        assert!(versions.compare(&expected).is_err());
        let duplicate = row("SW", 3, put("different"));
        assert_eq!(
            versions
                .observe(&duplicate, Some(&expected), 7, false)
                .unwrap_err()
                .to_string(),
            "duplicate recovery version"
        );
        Ok(())
    }

    #[test]
    fn owner_is_exactly_one_canonical_put() {
        let owner = RowEntry {
            key: "owner".into(),
            value: ValueDeletable::Value(owner_value(PATH, 2, Continuation::Normal, 0).into()),
            seq: 2,
            create_ts: Some(1),
            expire_ts: None,
        };
        let one = std::slice::from_ref(&owner);
        assert!(matches!(
            classify(PATH, one),
            Ok(Body::Owner(Epoch(2), Continuation::Normal, 0))
        ));
        assert!(classify("ms110-v3/foreign", one).is_err());
        assert!(classify(PATH, &[owner.clone(), owner.clone()]).is_err());
        let mut bad = owner.clone();
        bad.expire_ts = Some(2);
        assert!(classify(PATH, &[bad]).is_err());
        for value in [
            ValueDeletable::Value("ms110-v3/test:2".into()),
            ValueDeletable::Value("ms110-v3/test:02:n".into()),
            ValueDeletable::Value("ms110-v3/test:0:n".into()),
            ValueDeletable::Merge("ms110-v3/test:2:n".into()),
            ValueDeletable::Tombstone,
        ] {
            let bad = RowEntry {
                value,
                ..owner.clone()
            };
            assert!(classify(PATH, &[bad]).is_err());
        }
        for continuation in [Continuation::High, Continuation::Low] {
            let mut staged = owner.clone();
            staged.value = ValueDeletable::Value(owner_value(PATH, 2, continuation, 0).into());
            assert!(matches!(
                classify(PATH, &[staged]),
                Ok(Body::Owner(Epoch(2), found, _)) if found == continuation
            ));
        }
    }

    #[test]
    fn typed_wal_values_match_keys_and_ranges() {
        let check = |key: &[u8], value: serde_json::Value| {
            data_column(
                &RowEntry {
                    key: key.to_vec().into(),
                    value: ValueDeletable::Value(serde_json::to_vec(&value).unwrap().into()),
                    seq: 2,
                    create_ts: Some(1),
                    expire_ts: None,
                },
                false,
            )
        };
        use serde_json::json;
        let order = Row::O(1, 2, -3);
        assert!(check(&order.key(), json!(order)).is_ok());
        assert!(check(&order.key(), json!(Row::O(1, 2, i64::MAX))).is_err());
        assert!(check(&order.key(), json!(Row::O(2, 2, -3))).is_err());
        assert!(check(b"SN", json!([2, "-6"])).is_ok());
        assert!(check(b"SN", json!([1, "1000000000000000000"])).is_err());
        assert!(check(b"SN", json!([0, "0"])).is_err());
        assert!(check(b"P12345678", json!([9999, 9999])).is_ok());
        assert!(check(b"P12345678", json!([9999, 1])).is_err());
    }

    #[tokio::test]
    async fn first_replayed_receipt_must_follow_the_selected_head() -> Outcome<()> {
        for owner in [false, true] {
            for duplicate in [true, false] {
                let store = Arc::new(InMemory::new());
                let mut db = open(store.clone()).await?;
                let mut tx = batches(3, "N")?.into_iter();
                append(&db, tx.next().unwrap()).await?;
                let second = tx.next().unwrap();
                append(&db, second.clone()).await?;
                db.flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await?;
                if owner {
                    db.close().await?;
                    db = open(store.clone()).await?;
                    let mut marker = WriteBatch::new();
                    marker.put(b"owner", owner_value(PATH, 2, Continuation::Normal, 0));
                    append(&db, marker).await?;
                    db.flush_with_options(FlushOptions {
                        flush_type: FlushType::MemTable,
                    })
                    .await?;
                }
                let physical = if owner { 4 } else { 3 };
                assert_eq!(db.manifest().last_l0_seq(), physical - 1);
                append(
                    &db,
                    if duplicate {
                        second
                    } else {
                        tx.next().unwrap()
                    },
                )
                .await?;
                let result = verify(store, PATH, &db.manifest()).await;
                db.close().await?;
                if duplicate {
                    assert_eq!(result.unwrap_err().to_string(), "discontinuous WAL receipt");
                } else {
                    assert_eq!(
                        result?,
                        Verified {
                            query: None,
                            sales128: false,
                            files: 1,
                            seq: physical,
                            epoch: if owner { 2 } else { 1 },
                            ownerless_fences: 0,
                            continuation: Continuation::Normal,
                            ready_tail: 0,
                        }
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn reject_overwritten_data_and_discontinuous_receipts() -> Outcome<()> {
        for fault in ["malformed", "sequence", "cut"] {
            let store = Arc::new(InMemory::new());
            let db = open(store.clone()).await?;
            let mut tx = batches(3, "N")?.into_iter();
            append(&db, tx.next().unwrap()).await?;
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            let mut first = tx.next().unwrap();
            let mut last = tx.next().unwrap();
            let customer = Row::C(2, "N".into());
            if fault == "malformed" {
                first.put(customer.key(), b"bad");
            }
            append(&db, first).await?;
            if matches!(fault, "sequence" | "cut") {
                last = batches(2, "N")?.pop().unwrap();
            }
            if fault == "cut" {
                let mut iter = WalReader::new(PATH, store.clone())
                    .get(3)
                    .iterator()
                    .await?;
                let head = iter.next().await?.unwrap().value.as_bytes().unwrap();
                let (mut state, counts): (State, [usize; 3]) = serde_json::from_slice(&head)?;
                state.sequence.0 = 3;
                last.put(b"0head", serde_json::to_vec(&(state, counts))?);
            }
            last.put(customer.key(), serde_json::to_vec(&customer)?);
            append(&db, last).await?;
            let error = verify(store.clone(), PATH, &db.manifest())
                .await
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                if fault == "malformed" {
                    "invalid WAL encoding"
                } else {
                    "discontinuous WAL receipt"
                },
                "{fault}"
            );
            db.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn candidate_replay_layout_preserves_recovery_negative_controls() -> Outcome<()> {
        for ordinary in [63, 64, 65] {
            let store = Arc::new(InMemory::new());
            let db = open(store.clone()).await?;
            assert!(verify(store.clone(), PATH, &db.manifest()).await.is_err());
            let mut transactions = batches(ordinary + 1, "N")?.into_iter();
            let seed = transactions.next().unwrap();
            append(&db, seed).await?;
            assert_eq!(verify(store.clone(), PATH, &db.manifest()).await?.files, 2);
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            assert_eq!(verify(store.clone(), PATH, &db.manifest()).await?.files, 0);
            for batch in transactions {
                append(&db, batch).await?;
            }
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            let initial = slatedb::admin::Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .unwrap();
            if ordinary == 65 {
                assert!(verify(store, PATH, &initial).await.is_err());
                continue;
            }
            let verified = verify(store.clone(), PATH, &initial).await?;
            // The clean producer cut retains the full suffix; later open settles it.
            let candidate_files = ordinary as usize;
            assert_eq!(verified.files, candidate_files);
            let db = open(store.clone()).await?;
            let manifest = db.manifest();
            // A manifest-only interruption has no new WAL to replay.
            let barrier = wal(ordinary + 3);
            store.delete(&barrier).await?;
            assert_eq!(
                verify(store.clone(), PATH, &manifest).await?.files,
                ordinary as usize
            );
            store.put(&barrier, vec![].into()).await?;
            assert_eq!(
                verify(store.clone(), PATH, &manifest).await?.files,
                ordinary as usize + 1
            );
            let mut marker = WriteBatch::new();
            marker.put(b"owner", owner_value(PATH, 2, Continuation::Normal, 0));
            append(&db, marker).await?;
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            assert_eq!(
                verify(store.clone(), PATH, &manifest).await?.files,
                ordinary as usize + 2
            );
            let last = wal(ordinary + 4);
            let original = store.get(&last).await?.bytes().await?;
            store.put(&last, vec![0; (1 << 20) + 1].into()).await?;
            assert_eq!(
                verify(store.clone(), PATH, &manifest)
                    .await
                    .unwrap_err()
                    .to_string(),
                "replay reserve"
            );
            store.put(&last, vec![1, 2, 3].into()).await?;
            assert!(verify(store.clone(), PATH, &manifest).await.is_err());
            store.put(&last, original.into()).await?;
            let interrupted = open(store.clone()).await?;
            let bumped = interrupted.manifest();
            let second_fence = wal(ordinary + 5);
            let second_owner = wal(ordinary + 6);
            assert_eq!(
                verify(store.clone(), PATH, &bumped).await?,
                Verified {
                    query: None,
                    sales128: false,
                    files: 2,
                    seq: ordinary + 2,
                    epoch: bumped.writer_epoch(),
                    ownerless_fences: 1,
                    continuation: Continuation::Normal,
                    ready_tail: 0,
                }
            );
            let mut marker = WriteBatch::new();
            marker.put(b"owner", owner_value(PATH, 3, Continuation::Normal, 0));
            append(&interrupted, marker).await?;
            interrupted
                .close_with_options(CloseOptions { flush_type: None })
                .await?;
            assert_eq!(
                verify(store.clone(), PATH, &bumped).await?,
                Verified {
                    query: None,
                    sales128: false,
                    files: 3,
                    seq: ordinary + 3,
                    epoch: bumped.writer_epoch(),
                    ownerless_fences: 0,
                    continuation: Continuation::Normal,
                    ready_tail: 0,
                }
            );
            // A prior manifest cannot explain the next epoch.
            assert!(verify(store.clone(), PATH, &manifest).await.is_err());
            store.put(&wal(ordinary + 7), vec![].into()).await?;
            assert!(verify(store.clone(), PATH, &bumped).await.is_err());
            store.delete(&wal(ordinary + 7)).await?;
            store.put(&second_owner, vec![].into()).await?;
            assert!(verify(store.clone(), PATH, &bumped).await.is_err());
            store.delete(&second_owner).await?;
            store.delete(&second_fence).await?;
            // A manifest-only interruption leaves epoch 2's intact owner.
            assert_eq!(verify(store.clone(), PATH, &bumped).await?.files, 1);
            // The two consecutive fences each require an epoch.
            store.put(&last, vec![].into()).await?;
            assert_eq!(verify(store.clone(), PATH, &bumped).await?.files, 1);
            assert!(verify(store.clone(), PATH, &manifest).await.is_err());
            store.delete(&wal(5)).await?;
            assert!(verify(store, PATH, &manifest).await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn captured_0181_wal_boundary_fixtures() -> Outcome<()> {
        for (fixture, raw_wals, expected_files, refusal, expected_objects, expected_bytes, sha) in [
            (
                include_bytes!("../../../../fixtures/slatedb-0181/ordinary-63.json").as_slice(),
                65,
                Some(63),
                None,
                70,
                32_525,
                "28b6be56db85ca5591f6092fd8e6c8d7b0c215a824b9ad79ecb17b4438615f02",
            ),
            (
                include_bytes!("../../../../fixtures/slatedb-0181/ordinary-64.json").as_slice(),
                66,
                Some(64),
                None,
                71,
                32_997,
                "e182af334b84f201083f655d8fcec2ad237c5ebd45fb1484abfc494efee9861e",
            ),
            (
                include_bytes!("../../../../fixtures/slatedb-0181/ordinary-65-refusal.json")
                    .as_slice(),
                67,
                None,
                Some("unverified recovery WAL"),
                72,
                33_469,
                "7a31832800a376a9714763a181f1dfcd8967a52eca6b796b2be5867e0f76d93f",
            ),
            (
                include_bytes!("../../../../fixtures/slatedb-0181/ordinary-66-two-fences.json")
                    .as_slice(),
                68,
                Some(66),
                None,
                77,
                34_733,
                "8c18f3891cc70c100d1c25f5855ab7fca9aa5cafc240eda5f91e67b0ddfc1d18",
            ),
            (
                include_bytes!("../../../../fixtures/slatedb-0181/mixed-69-refusal.json")
                    .as_slice(),
                71,
                None,
                Some("replay reserve"),
                82,
                36_029,
                "d1c53a5cefe0696b46b26e52221b3d4f4cd9a5cbfb97190c7956714082d3e391",
            ),
        ] {
            assert_eq!(fixture_sha(fixture), sha);
            let objects: Vec<(String, Vec<u8>)> = serde_json::from_slice(fixture)?;
            let baseline = Arc::new(InMemory::new());
            for (key, value) in &objects {
                baseline
                    .put(&key.clone().into(), value.clone().into())
                    .await?;
            }
            let listed = baseline.list(None).try_collect::<Vec<_>>().await?;
            assert_eq!(listed.len(), expected_objects);
            assert_eq!(
                listed
                    .iter()
                    .filter(|object| object.location.to_string().contains("/wal/"))
                    .count(),
                raw_wals
            );
            assert_eq!(
                listed.iter().map(|object| object.size).sum::<u64>(),
                expected_bytes
            );
            for (key, expected) in &objects {
                assert_eq!(
                    baseline
                        .get(&key.clone().into())
                        .await?
                        .bytes()
                        .await?
                        .as_ref(),
                    expected
                );
            }
            let store = Arc::new(baseline.fork());
            if let Some(expected_files) = expected_files {
                let prior = slatedb::admin::Admin::builder(PATH, store.clone())
                    .build()
                    .read_manifest(None)
                    .await?
                    .ok_or("missing historical manifest")?;
                assert_eq!(
                    verify(store.clone(), PATH, &prior).await?.files,
                    expected_files
                );
                let db = open(store.clone()).await?;
                let active = db.manifest().clone();
                let settled = verify(store, PATH, &active).await?;
                assert_eq!(settled.epoch, active.writer_epoch());
                assert_eq!(db.snapshot()?.seq(), settled.seq);
                eprintln!(
                    "FIXTURE ordinary={expected_files} objects={expected_objects} bytes={expected_bytes} opened_epoch={} l0={} suffix={} ownerless={}",
                    active.writer_epoch(),
                    active.l0().len(),
                    settled.files,
                    settled.ownerless_fences
                );
                db.close_with_options(CloseOptions { flush_type: None })
                    .await?;
            } else {
                let manifest = slatedb::admin::Admin::builder(PATH, store.clone())
                    .build()
                    .read_manifest(None)
                    .await?
                    .ok_or("missing refusal manifest")?;
                assert_eq!(
                    verify(store.clone(), PATH, &manifest)
                        .await
                        .unwrap_err()
                        .to_string(),
                    refusal.ok_or("missing expected refusal")?
                );
                assert_eq!(
                    baseline.list(None).try_collect::<Vec<_>>().await?.len(),
                    expected_objects
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn first_owner_needs_the_exact_fence_at_the_watermark() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        let mut transactions = batches(2, "N")?.into_iter();
        append(&db, transactions.next().unwrap()).await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        append(&db, transactions.next().unwrap()).await?;
        db.close_with_options(CloseOptions { flush_type: None })
            .await?;
        let db = open(store.clone()).await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        let manifest = db.manifest();
        assert_eq!(manifest.replay_after_wal_id(), 4);
        let expected = capture(&db, crate::native::NativeFormat::Legacy).await?;
        assert!(
            verify_drain(
                store.as_ref(),
                PATH,
                &manifest,
                &expected,
                Continuation::Low
            )
            .await
            .is_err()
        );
        let mut marker = WriteBatch::new();
        marker.put(b"owner", owner_value(PATH, 2, Continuation::Low, 0));
        append(&db, marker).await?;
        assert_eq!(
            verify(store.clone(), PATH, &manifest).await?,
            Verified {
                query: None,
                sales128: false,
                files: 1,
                seq: 3,
                epoch: manifest.writer_epoch(),
                ownerless_fences: 0,
                continuation: Continuation::Low,
                ready_tail: 0,
            }
        );
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        let drained = db.manifest();
        verify_drain(store.as_ref(), PATH, &drained, &expected, Continuation::Low).await?;
        let mut wrong = expected.clone();
        wrong.remove(b"catalog".as_slice());
        assert!(
            verify_drain(store.as_ref(), PATH, &drained, &wrong, Continuation::Low)
                .await
                .is_err()
        );
        wrong.insert(b"catalog".to_vec(), vec![1]);
        assert!(
            verify_drain(store.as_ref(), PATH, &drained, &wrong, Continuation::Low)
                .await
                .is_err()
        );
        let mut extra = expected;
        extra.insert(b"Sabsent".to_vec(), vec![1]);
        assert!(
            verify_drain(store.as_ref(), PATH, &drained, &extra, Continuation::Low)
                .await
                .is_err()
        );
        db.close().await?;
        store.put(&wal(4), vec![1].into()).await?;
        assert!(verify(store.clone(), PATH, &manifest).await.is_err());
        store.delete(&wal(4)).await?;
        assert!(verify(store, PATH, &manifest).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn only_an_exact_first_overlap_is_covered() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        for batch in batches(2, "N")? {
            append(&db, batch).await?;
        }
        db.close().await?;
        let manifest = slatedb::admin::Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .unwrap();
        let selected = store.get(&wal(3)).await?.bytes().await?;
        store.put(&wal(4), selected.clone().into()).await?;
        assert_eq!(verify(store.clone(), PATH, &manifest).await?.files, 1);
        store.put(&wal(5), selected.into()).await?;
        assert!(verify(store.clone(), PATH, &manifest).await.is_err());
        store.delete(&wal(5)).await?;
        let other = Arc::new(InMemory::new());
        let db = open(other.clone()).await?;
        for batch in batches(2, "W")? {
            append(&db, batch).await?;
        }
        db.close().await?;
        let wrong = other.get(&wal(3)).await?.bytes().await?;
        store.put(&wal(4), wrong.into()).await?;
        assert_eq!(
            verify(store, PATH, &manifest)
                .await
                .unwrap_err()
                .to_string(),
            "unmatched WAL overlap"
        );
        Ok(())
    }

    #[tokio::test]
    async fn sorted_run_must_remain_readable_after_compaction() -> Outcome<()> {
        use std::time::Duration;
        let tick = Duration::from_millis(20);
        let store = Arc::new(InMemory::new());
        let mut settings = Settings {
            garbage_collector_options: None,
            flush_interval: None,
            manifest_poll_interval: tick,
            ..Default::default()
        };
        let compactor = settings.compactor_options.as_mut().unwrap();
        compactor.poll_interval = tick;
        compactor.commit_compacted_interval = tick;
        compactor.worker.as_mut().unwrap().compactions_poll_interval = tick;
        let db = Db::builder(PATH, store.clone())
            .with_settings(settings)
            .build()
            .await?;
        for batch in batches(4, "N")? {
            append(&db, batch).await?;
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
        }
        let manifest = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let m = db.manifest();
                if !m.compacted().is_empty() && m.l0().is_empty() {
                    break m;
                }
                tokio::time::sleep(tick).await;
            }
        })
        .await?;
        db.close().await?;
        assert_eq!(verify(store.clone(), PATH, &manifest).await?.files, 0);
        let selected = &manifest.compacted()[0].sst_views()[0].sst.id;
        store
            .delete(&PathResolver::new(PATH, &manifest).sst_path(selected))
            .await?;
        assert!(verify(store, PATH, &manifest).await.is_err());
        Ok(())
    }
}
