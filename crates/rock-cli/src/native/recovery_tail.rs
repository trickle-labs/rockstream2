//! MS-110 pre-open evidence under exclusive, drained custody. A zero-byte
//! fence has no embedded identity. Only that custody establishes provenance.
use super::{Outcome, State, state::MAX_ROWS};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use slatedb::{PathResolver, RowEntry, SstReader, ValueDeletable, VersionedManifest, WalReader};
use std::{collections::BTreeSet, sync::Arc};

const ORDINARY: usize = 64;
const MAX_WAL_BYTES: u64 = 1 << 20;
// Three indexed maps, the head, catalog and owner.
const MAX_BATCH_ROWS: usize = 3 * MAX_ROWS + 3;

#[derive(Clone, Copy, PartialEq, PartialOrd)]
struct Epoch(u64);

fn owner(path: &str, row: &RowEntry) -> Outcome<Epoch> {
    let ValueDeletable::Value(bytes) = &row.value else {
        return Err("invalid owner operation".into());
    };
    let (installation, value) = std::str::from_utf8(bytes)?
        .rsplit_once(':')
        .ok_or("invalid owner")?;
    let epoch = value.parse::<u64>()?;
    if installation != path || value != epoch.to_string() || epoch == 0 || row.expire_ts.is_some() {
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

// INV-02/04. Only manifest-selected tables can witness the prior owner and
// the complete batch that SlateDB would skip at last_l0_seq.
async fn selected(
    store: &dyn ObjectStore,
    path: &str,
    manifest: &VersionedManifest,
    remaining: &mut u64,
) -> Outcome<(Epoch, Vec<RowEntry>)> {
    let paths = PathResolver::new(path, manifest);
    let mut seen = BTreeSet::new();
    let mut newest = (0, Epoch(0));
    let mut batch = Vec::new();
    for view in manifest.all_sst_views() {
        if seen.len() >= 768
            || !seen.insert(view.sst.id.value())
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
                    if (row.seq > newest.0) != (epoch > newest.1)
                        || row.seq == newest.0
                        || epoch == newest.1
                    {
                        return Err("conflicting selected owner".into());
                    }
                    if row.seq > newest.0 {
                        newest = (row.seq, epoch);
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
    if manifest.last_l0_seq() != 0 && (newest.0 == 0 || batch.is_empty()) {
        return Err("missing selected owner or batch".into());
    }
    batch.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    Ok((newest.1, batch))
}

enum Body {
    Fence,
    Seed(Epoch),
    Owner(Epoch),
    Data,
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
        {
            return Err("mixed WAL batch".into());
        }
        match row.key.as_ref() {
            b"owner" => epoch = Some(owner(path, row)?),
            b"0head" => {
                let ValueDeletable::Value(value) = &row.value else {
                    return Err("missing WAL head".into());
                };
                let (state, sizes): (State, [usize; 3]) = serde_json::from_slice(value)?;
                if sizes.iter().any(|&n| n > MAX_ROWS)
                    || state.sequence.0 == 0
                    || (state.sequence.0 == 1) != (first.seq == 1)
                {
                    return Err("invalid WAL head".into());
                }
                head = Some(sizes);
            }
            b"catalog" if !row.value.is_tombstone() => catalog = true,
            [b'C' | b'O', ..] if row.key.len() == 9 => counts[0] += 1,
            [b'S', region @ ..] if region.len() <= 32 => counts[1] += 1,
            [b'P', ..] if row.key.len() == 9 => counts[2] += 1,
            _ => return Err("unknown WAL record".into()),
        }
    }
    match epoch {
        Some(Epoch(1))
            if first.seq == 1
                && head == Some(counts)
                && catalog
                && !rows.iter().any(|r| r.value.is_tombstone()) =>
        {
            Ok(Body::Seed(Epoch(1)))
        }
        Some(e) if rows.len() == 1 && first.seq > 1 => Ok(Body::Owner(e)),
        None if head.is_some() && !catalog && first.seq > 1 => Ok(Body::Data),
        _ => Err("invalid WAL contents".into()),
    }
}

pub(super) async fn verify(
    store: Arc<dyn ObjectStore>,
    path: &str,
    manifest: &VersionedManifest,
) -> Outcome<usize> {
    if !path
        .strip_prefix("ms110-v1/")
        .is_some_and(|s| !s.is_empty() && !s.contains('/'))
        || !manifest.initialized()
        || !manifest.external_dbs().is_empty()
        || manifest.wal_object_store_uri().is_some()
        || !manifest.segments().is_empty()
        || manifest.segment_extractor_name().is_some()
    {
        return Err("wrong store identity".into());
    }
    // WalReader::list ignores unexpected names. Check every key directly.
    let prefix = Path::from(format!("{path}/wal"));
    let mut list = store.list(Some(&prefix));
    let mut files = Vec::new();
    while let Some(item) = list.try_next().await? {
        let id = item
            .location
            .filename()
            .and_then(|s| s.strip_suffix(".sst"))
            .ok_or("invalid WAL name")?
            .parse::<u64>()?;
        if id == 0 || item.location.as_ref() != format!("{prefix}/{id:020}.sst") {
            return Err("invalid WAL path".into());
        }
        if id > manifest.replay_after_wal_id() {
            if files.len() == ORDINARY + 2 || item.size > MAX_WAL_BYTES {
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
    let mut remaining = 48 << 20;
    let (mut epoch, selected) = selected(store.as_ref(), path, manifest, &mut remaining).await?;
    let mut seq = manifest.last_l0_seq();
    let mut fence = false;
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
            if rows != selected {
                return Err("unmatched WAL overlap".into());
            }
            continue;
        }
        if let Some(row) = rows.first() {
            seq = seq.checked_add(1).ok_or("WAL sequence exhausted")?;
            if row.seq != seq {
                return Err("noncontiguous WAL sequence".into());
            }
        }
        match body {
            Body::Fence if index <= ORDINARY => {
                epoch = Epoch(epoch.0.checked_add(1).ok_or("fence epoch exhausted")?);
            }
            Body::Seed(e) if index == 1 && fence && epoch == e => {}
            Body::Owner(e) if fence && e >= epoch && (index < ORDINARY || e == writer) => {
                epoch = e;
            }
            Body::Data if index < ORDINARY && !fence && manifest.last_l0_seq() != 0 => {}
            _ => return Err("unverified recovery WAL".into()),
        }
        fence = rows.is_empty();
    }
    if seq == 0 || epoch > writer {
        return Err("missing seed or inconsistent writer epoch".into());
    }
    seq.checked_add(1).ok_or("WAL sequence exhausted")?;
    Ok(files.len())
}

#[cfg(test)]
mod tests {
    use super::super::{Change, Engine, LIMITS, Row, SourceEnd, Tx};
    use super::*;
    use slatedb::{
        Db, Settings, WriteBatch,
        config::{CloseOptions, FlushOptions, FlushType},
    };

    const PATH: &str = "ms110-v1/test";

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

    fn batches(n: u64, region: &str) -> Outcome<Vec<WriteBatch>> {
        let (plan, schemas) = crate::w1g_profile()?;
        let mut engine = Engine {
            sales: rock_engine::JoinCountEngine::new(&plan, LIMITS).unwrap(),
            filtered: None,
            schemas,
            counters: Default::default(),
        };
        let mut state = State::new("test:1".into());
        let mut batches = (1..=n)
            .map(|lsn| {
                state.apply(
                    &mut engine,
                    &Tx {
                        lsn: SourceEnd(lsn),
                        xid: u32::try_from(lsn - 1)?,
                        bytes: 0,
                        changes: vec![Change {
                            old: None,
                            new: Some(Row::C(i64::try_from(lsn)?, region.into())),
                        }],
                    },
                )
            })
            .collect::<Outcome<Vec<_>>>()?;
        batches[0].put(b"owner", format!("{PATH}:1"));
        Ok(batches)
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
            assert_eq!(verify(store.clone(), PATH, &db.manifest()).await?, 2);
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            assert_eq!(verify(store.clone(), PATH, &db.manifest()).await?, 0);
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
                verify(store.clone(), PATH, &initial).await?,
                ordinary as usize
            );
            let db = open(store.clone()).await?;
            let manifest = db.manifest();
            assert_eq!(
                verify(store.clone(), PATH, &manifest).await?,
                ordinary as usize + 1
            );
            let mut marker = WriteBatch::new();
            marker.put(b"owner", format!("{PATH}:2"));
            append(&db, marker).await?;
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            assert_eq!(
                verify(store.clone(), PATH, &manifest).await?,
                ordinary as usize + 2
            );
            let last = wal(ordinary + 4);
            let original = store.get(&last).await?.bytes().await?;
            store.put(&last, vec![1, 2, 3].into()).await?;
            assert!(verify(store.clone(), PATH, &manifest).await.is_err());
            store.put(&last, original.into()).await?;
            store.put(&wal(ordinary + 5), vec![].into()).await?;
            assert!(verify(store.clone(), PATH, &manifest).await.is_err());
            store.delete(&wal(ordinary + 5)).await?;
            store.delete(&wal(5)).await?;
            assert!(verify(store, PATH, &manifest).await.is_err());
        }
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
        assert_eq!(verify(store.clone(), PATH, &manifest).await?, 1);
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
        assert_eq!(verify(store.clone(), PATH, &manifest).await?, 0);
        let selected = &manifest.compacted()[0].sst_views()[0].sst.id;
        store
            .delete(&PathResolver::new(PATH, &manifest).sst_path(selected))
            .await?;
        assert!(verify(store, PATH, &manifest).await.is_err());
        Ok(())
    }
}
