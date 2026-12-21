//! MS-110 pre-open evidence under exclusive, drained custody. A zero-byte
//! fence has no embedded identity. Only that custody establishes provenance.
use super::{
    Outcome, Row, State,
    state::{MAX_ROWS, amount},
};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use slatedb::{PathResolver, RowEntry, SstReader, ValueDeletable, VersionedManifest, WalReader};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

const ORDINARY: usize = 64;
const MAX_IN_FLIGHT: usize = ORDINARY + 4;
const MAX_OBJECTS: usize = 768;
const MAX_BYTES: u64 = 48 << 20;
const MAX_WAL_BYTES: u64 = 1 << 20;
// Three indexed maps, the head, catalog and owner.
const MAX_BATCH_ROWS: usize = 3 * MAX_ROWS + 3;

// A drain may retain obsolete keys and multiple versions of each live key.
// Bound their aggregate independently of the current image.
const MAX_VERSIONS: usize = MAX_BATCH_ROWS * MAX_OBJECTS;
pub(super) type Images = BTreeMap<Vec<u8>, Vec<u8>>;

fn check_record(key: &[u8], bytes: usize) -> Outcome<()> {
    match key {
        b"0head" if bytes <= 512 << 10 => Ok(()),
        b"catalog" if bytes <= 1024 => Ok(()),
        [b'C' | b'O' | b'P', ..] if key.len() == 9 && bytes <= 1024 => Ok(()),
        [b'S', region @ ..] if region.len() <= 32 && bytes <= 1024 => Ok(()),
        _ => Err("unsupported recovery record".into()),
    }
}

// After State::restore_mode and before advancing the owner, under exclusion.
pub(super) async fn capture(db: &slatedb::Db) -> Outcome<Images> {
    let mut scan = db.scan(..).await?;
    let mut expected = Images::new();
    while let Some(row) = scan.next().await? {
        if row.key == b"owner"[..] {
            continue;
        }
        check_record(&row.key, row.value.len())?;
        if expected.len() >= MAX_BATCH_ROWS - 1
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
    fn observe(&mut self, row: &RowEntry, expected: Option<&Images>, limit: usize) -> Outcome<()> {
        check_record(&row.key, row.value.len())?;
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

fn owner(path: &str, row: &RowEntry) -> Outcome<Epoch> {
    let ValueDeletable::Value(bytes) = &row.value else {
        return Err("invalid owner operation".into());
    };
    let (installation, value) = std::str::from_utf8(bytes)?
        .rsplit_once(':')
        .ok_or("invalid owner")?;
    let epoch = value.parse::<u64>()?;
    if installation != path
        || value != epoch.to_string()
        || epoch == 0
        || row.create_ts.is_none()
        || row.expire_ts.is_some()
    {
        return Err("invalid owner identity".into());
    }
    Ok(Epoch(epoch))
}

// One GET per selected file. Otherwise SstReader refetches its index and
// block on every read, exhausting the request reserve on a single large SST.
async fn fetch(
    store: &dyn ObjectStore,
    key: &Path,
    expected: Option<u64>,
    remaining: &mut u64,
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
    *remaining = remaining.checked_sub(size).ok_or("recovery bytes")?;
    let buffer = Arc::new(InMemory::new());
    buffer.put(key, object.bytes().await?.into()).await?;
    Ok(buffer)
}

struct Selected {
    epoch: Epoch,
    batch: Vec<RowEntry>,
    versions_left: usize,
    previous: Option<Box<State>>,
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
) -> Outcome<Selected> {
    let mut versions = Versions::default();
    let paths = PathResolver::new(path, manifest);
    let mut tables = BTreeSet::new();
    let mut views = BTreeSet::new();
    let mut newest = (0, Epoch(0));
    let mut head_seq = 0;
    let mut previous = None;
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
        let buffer = fetch(store, &key, None, remaining).await?;
        let reader = SstReader::new(path, buffer, None, None);
        let file = reader.open(view.sst.id.value()).await?;
        if file.info() != &view.sst.info {
            return Err("wrong selected SST".into());
        }
        for block in 0..file.index().await?.len() {
            for row in file.read_block(block).await? {
                if row.seq == 0 || row.seq > manifest.last_l0_seq() {
                    return Err("invalid selected sequence".into());
                }
                if row.key == b"owner"[..] {
                    let epoch = owner(path, &row)?;
                    if row.seq == newest.0 || row.seq.cmp(&newest.0) != epoch.cmp(&newest.1) {
                        return Err("conflicting selected owner".into());
                    }
                    if row.seq > newest.0 {
                        newest = (row.seq, epoch);
                    }
                } else {
                    versions.observe(&row, expected, MAX_VERSIONS)?;
                    // An owner-only flush leaves the logical head at an older sequence.
                    if row.key == b"0head"[..] && row.seq > head_seq {
                        let (_, head) = decode_head(&row)?;
                        previous = Some(head);
                        head_seq = row.seq;
                    }
                }
                if row.seq == manifest.last_l0_seq() {
                    if batch.len() == MAX_BATCH_ROWS {
                        return Err("selected batch capacity".into());
                    }
                    batch.push(row);
                }
            }
        }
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
        batch,
        versions_left: MAX_VERSIONS - versions.0.len(),
        previous,
    })
}

enum Body {
    Fence,
    Seed,
    Owner(Epoch),
    Data(Box<State>),
}

fn canonical<T: serde::de::DeserializeOwned + serde::Serialize>(bytes: &[u8]) -> Outcome<T> {
    let value = serde_json::from_slice(bytes).map_err(|_| "invalid WAL encoding")?;
    if serde_json::to_vec(&value)? != bytes {
        return Err("noncanonical WAL encoding".into());
    }
    Ok(value)
}

fn decode_head(row: &RowEntry) -> Outcome<([usize; 3], Box<State>)> {
    let ValueDeletable::Value(value) = &row.value else {
        return Err("missing WAL head".into());
    };
    if value.len() > 512 << 10 {
        return Err("oversized WAL head".into());
    }
    let (state, sizes): (State, [usize; 3]) = canonical(value)?;
    let source = state.binding_source().ok_or("source format mismatch")?;
    let (version, _, _, _) = super::cdc::binding(source)?;
    state.validate_boundary()?;
    if state.sequence.0 == 1 && state.receipt_changes().len() != sizes[0] {
        return Err("WAL snapshot count".into());
    }
    if !(version..=2).contains(&state.mapping_version())
        || (state.sequence.0 == 1 && state.mapping_version() != version)
        || sizes.iter().any(|&n| n > MAX_ROWS)
        || state.sequence.0 > row.seq
        || (state.sequence.0 == 1) != (row.seq == 1 || state.replacement_seed())
        || (row.seq == 1 && state.replacement_seed())
    {
        return Err("invalid WAL head".into());
    }
    Ok((sizes, Box::new(state)))
}

// Validate even versions that a later WAL will replace before State::restore.
fn data_column(row: &RowEntry) -> Outcome<usize> {
    let key = row.key.as_ref();
    check_record(key, row.value.len())?;
    let value = row.value.as_bytes();
    match key {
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
// contain both owner and data. State::restore owns semantic validation.
fn classify(path: &str, rows: &[RowEntry]) -> Outcome<Body> {
    let Some(first) = rows.first() else {
        return Ok(Body::Fence);
    };
    if first.create_ts.is_none() || rows.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err("invalid WAL batch".into());
    }
    let mut catalog = false;
    let mut epoch = None;
    let mut counts = [0usize; 3];
    let mut head = None;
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
            b"0head" => head = Some(decode_head(row)?),
            b"catalog" => {
                let ValueDeletable::Value(value) = &row.value else {
                    return Err("missing WAL catalog".into());
                };
                let _: (String, String, String) = canonical(value)?;
                catalog = true;
            }
            _ => counts[data_column(row)?] += 1,
        }
    }
    if let Some((_, state)) = &head {
        check_receipt_images(state, rows)?;
    }
    match (epoch, head) {
        (Some(Epoch(1)), Some((sizes, _)))
            if first.seq == 1
                && sizes == counts
                && catalog
                && !rows.iter().any(|r| r.value.is_tombstone()) =>
        {
            Ok(Body::Seed)
        }
        (Some(e), None) if rows.len() == 1 && first.seq > 1 => Ok(Body::Owner(e)),
        (None, Some((_, head)))
            if (counts[0] > 0 || head.replacement_seed()) && !catalog && first.seq > 1 =>
        {
            Ok(Body::Data(head))
        }
        _ => Err("invalid WAL contents".into()),
    }
}

fn identity(path: &str, manifest: &VersionedManifest) -> Outcome<()> {
    if !path
        .strip_prefix("ms110-v2/")
        .is_some_and(|s| !s.is_empty() && !s.contains('/'))
        || !manifest.initialized()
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
pub(super) async fn verify_drain(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    expected: &Images,
) -> Outcome<()> {
    identity(path, manifest)?;
    let mut remaining = MAX_BYTES;
    let Selected { epoch, batch, .. } = selected(
        store,
        path,
        manifest,
        &mut remaining,
        MAX_OBJECTS,
        Some(expected),
    )
    .await?;
    if epoch.0 != manifest.writer_epoch() || !matches!(classify(path, &batch)?, Body::Owner(_)) {
        return Err("missing maintenance owner".into());
    }
    Ok(())
}

// Evidence only. Above 66, only maintenance may consume the verified suffix.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Verified {
    pub files: usize,
    pub seq: u64,
}

pub(super) async fn verify(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
) -> Outcome<Verified> {
    identity(path, manifest)?;
    // WalReader::list ignores unexpected names. Check every key directly.
    let prefix = Path::from(format!("{path}/wal"));
    let mut list = store.list(Some(&prefix));
    let mut files = Vec::new();
    let mut tables_left = MAX_OBJECTS;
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
    // 0.18.1 probes offsets 1 through 128 in parallel, even for an empty suffix.
    last.checked_add(2 + 128).ok_or("WAL id exhausted")?;
    if manifest.next_wal_sst_id() > last + 1 {
        return Err("missing WAL".into());
    }
    let writer = Epoch(manifest.writer_epoch());
    writer.0.checked_add(1).ok_or("writer epoch exhausted")?;
    let mut remaining = MAX_BYTES;
    let Selected {
        mut epoch,
        batch,
        mut versions_left,
        mut previous,
    } = selected(
        store.as_ref(),
        path,
        manifest,
        &mut remaining,
        tables_left,
        None,
    )
    .await?;
    let mut seq = manifest.last_l0_seq();
    let mut fence = false;
    let mut recovering = false;
    for (index, &(id, size)) in files.iter().enumerate() {
        let key = prefix.clone().join(format!("{id:020}.sst"));
        let buffer = fetch(store.as_ref(), &key, Some(size), &mut remaining).await?;
        let mut iter = WalReader::new(path, buffer).get(id).iterator().await?;
        let mut rows = Vec::new();
        while let Some(row) = iter.next().await? {
            if rows.len() == MAX_BATCH_ROWS {
                return Err("WAL batch capacity".into());
            }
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
            }
            Body::Seed if index == 1 && fence && epoch == Epoch(1) => {}
            // A size-triggered freeze may place the preceding fence exactly
            // at the replay watermark. Require its canonical object and EOF.
            Body::Owner(e) if index == 0 && boundary_fence && e > epoch => {
                let id = manifest.replay_after_wal_id();
                let key = prefix.clone().join(format!("{id:020}.sst"));
                fetch(store.as_ref(), &key, Some(0), &mut remaining).await?;
                epoch = e;
                recovering = true;
            }
            // Under exclusive custody a manifest-only interruption advances
            // writer_epoch with no WAL. Every actual fence consumes an epoch.
            Body::Owner(e) if fence && e >= epoch => epoch = e,
            // A recovered owner flushes before any new ordinary work.
            Body::Data(head) if index < ORDINARY && !recovering && manifest.last_l0_seq() != 0 => {
                let prior = previous.as_ref().ok_or("missing selected head")?;
                // Selection is the first input after the owner-only activation
                // flush. A quarantined orders group never mutates its P keys.
                let installation = path
                    .strip_prefix("ms110-v2/")
                    .ok_or("invalid installation")?;
                if head.replacement_seed()
                    && (manifest.last_l0_seq().checked_add(1) != Some(seq)
                        || !matches!(classify(path, &batch)?, Body::Owner(_)))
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
                previous = Some(head);
            }
            _ => return Err("unverified recovery WAL".into()),
        }
        fence = rows.is_empty();
    }
    if seq == 0 || epoch > writer {
        return Err("missing seed or inconsistent writer epoch".into());
    }
    seq.checked_add(1).ok_or("WAL sequence exhausted")?;
    Ok(Verified {
        files: files.len(),
        seq,
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::{Change, Engine, LIMITS, Row, SourceEnd, Tx};
    use super::*;
    use slatedb::{
        Db, Settings, WriteBatch,
        config::{CloseOptions, FlushOptions, FlushType},
    };

    const PATH: &str = "ms110-v2/test";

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
        batches[0].put(b"owner", format!("{PATH}:1"));
        Ok((state, batches))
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
                marker.put(b"owner", format!("{PATH}:{writer}"));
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
            versions.observe(&record, Some(&expected), 5)?;
        }
        versions.compare(&expected)?;
        let deleted = row("SN", 7, ValueDeletable::Tombstone);
        assert!(versions.observe(&deleted, Some(&expected), 5).is_err());
        versions.observe(&deleted, Some(&expected), 6)?;
        assert!(versions.compare(&expected).is_err());
        let duplicate = row("SW", 3, put("different"));
        assert_eq!(
            versions
                .observe(&duplicate, Some(&expected), 7)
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
            value: ValueDeletable::Value("ms110-v2/test:2".into()),
            seq: 2,
            create_ts: Some(1),
            expire_ts: None,
        };
        let one = std::slice::from_ref(&owner);
        assert!(matches!(classify(PATH, one), Ok(Body::Owner(Epoch(2)))));
        assert!(classify("ms110-v2/foreign", one).is_err());
        assert!(classify(PATH, &[owner.clone(), owner.clone()]).is_err());
        let mut bad = owner.clone();
        bad.expire_ts = Some(2);
        assert!(classify(PATH, &[bad]).is_err());
        for value in [
            ValueDeletable::Value("ms110-v2/test:02".into()),
            ValueDeletable::Value("ms110-v2/test:0".into()),
            ValueDeletable::Merge("ms110-v2/test:2".into()),
            ValueDeletable::Tombstone,
        ] {
            let bad = RowEntry {
                value,
                ..owner.clone()
            };
            assert!(classify(PATH, &[bad]).is_err());
        }
    }

    #[test]
    fn typed_wal_values_match_keys_and_ranges() {
        let check = |key: &[u8], value: serde_json::Value| {
            data_column(&RowEntry {
                key: key.to_vec().into(),
                value: ValueDeletable::Value(serde_json::to_vec(&value).unwrap().into()),
                seq: 2,
                create_ts: Some(1),
                expire_ts: None,
            })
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
                    marker.put(b"owner", format!("{PATH}:2"));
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
                            files: 1,
                            seq: physical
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
    async fn only_verified_recovery_files_fit_above_64() -> Outcome<()> {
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
            assert_eq!(
                verify(store.clone(), PATH, &initial).await?.files,
                ordinary as usize
            );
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
            marker.put(b"owner", format!("{PATH}:2"));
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
            let n = usize::try_from(ordinary)?;
            assert_eq!(
                verify(store.clone(), PATH, &bumped).await?,
                Verified {
                    files: n + 3,
                    seq: ordinary + 2
                }
            );
            let mut marker = WriteBatch::new();
            marker.put(b"owner", format!("{PATH}:3"));
            append(&interrupted, marker).await?;
            interrupted
                .close_with_options(CloseOptions { flush_type: None })
                .await?;
            assert_eq!(
                verify(store.clone(), PATH, &bumped).await?,
                Verified {
                    files: n + 4,
                    seq: ordinary + 3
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
            assert_eq!(verify(store.clone(), PATH, &bumped).await?.files, n + 2);
            // The two consecutive fences each require an epoch.
            store.put(&last, vec![].into()).await?;
            assert_eq!(verify(store.clone(), PATH, &bumped).await?.files, n + 2);
            assert!(verify(store.clone(), PATH, &manifest).await.is_err());
            store.delete(&wal(5)).await?;
            assert!(verify(store, PATH, &manifest).await.is_err());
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
        let expected = capture(&db).await?;
        assert!(
            verify_drain(store.as_ref(), PATH, &manifest, &expected)
                .await
                .is_err()
        );
        let mut marker = WriteBatch::new();
        marker.put(b"owner", format!("{PATH}:2"));
        append(&db, marker).await?;
        assert_eq!(
            verify(store.clone(), PATH, &manifest).await?,
            Verified { files: 1, seq: 3 }
        );
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        let drained = db.manifest();
        verify_drain(store.as_ref(), PATH, &drained, &expected).await?;
        let mut wrong = expected.clone();
        wrong.remove(b"catalog".as_slice());
        assert!(
            verify_drain(store.as_ref(), PATH, &drained, &wrong)
                .await
                .is_err()
        );
        wrong.insert(b"catalog".to_vec(), vec![1]);
        assert!(
            verify_drain(store.as_ref(), PATH, &drained, &wrong)
                .await
                .is_err()
        );
        let mut extra = expected;
        extra.insert(b"Sabsent".to_vec(), vec![1]);
        assert!(
            verify_drain(store.as_ref(), PATH, &drained, &extra)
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
