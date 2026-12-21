//! Offline MS-110 maintenance only. The caller must exclude old writers and
//! endpoint I/O through shutdown, verify the entire suffix and deny WAL PUTs.
use super::{Engine, Outcome, State, recovery_tail};
use async_trait::async_trait;
use object_store::ObjectStore;
use slatedb::{
    Db, RowEntry, Settings, VersionedManifest,
    admin::Admin,
    config::{CloseOptions, FlushOptions, FlushType},
    wal::{
        SlateDbWalReader, SlateDbWalReaderBuilder, SlateDbWalReaderOptions, WalError, WalFileRange,
        WalFlushResult, WalObserver, WalReader, WalStatus, WalStatusListener, WalWriter,
        WriterInit, WriterInitResult, WriterManifest,
    },
};
use std::{ops::Bound, sync::Arc};

struct Replay {
    reader: SlateDbWalReader,
    after: u64,
    through: u64,
    epoch: u64,
}

#[async_trait]
impl WriterInit for Replay {
    async fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult, WalError> {
        // INV-04. SlateDB has fenced the manifest. External exclusion fences
        // the WAL because the ordinary empty fence would exceed the cap.
        if manifest.epoch() != self.epoch || manifest.replay_after_wal_id() != self.after {
            return Err(WalError::Fenced);
        }
        let range = WalFileRange(Bound::Excluded(self.after), Bound::Included(self.through));
        Ok(WriterInitResult {
            replay_iterator: self.reader.iterator(range).await?,
            wal_writer: Box::new(Closed(self.through)),
        })
    }
}

// With wal_enabled=false SlateDB 0.18.1 closes this writer before replay
// and stamps the final memtable with its last durable WAL file ID.
#[derive(Clone, Copy)]
struct Closed(u64);

impl WalObserver for Closed {
    fn status(&self) -> Result<WalStatus, WalStatus> {
        Err(WalStatus {
            closed_reason: Some(WalError::Closed),
            last_flushed_wal_id: self.0,
            last_flushed_seq: None,
            estimated_bytes: 0,
            buffered_wal_entries_count: 0,
        })
    }

    fn subscribe(&self, _: WalStatusListener) -> Result<(), WalError> {
        Err(WalError::Closed)
    }
}

#[async_trait]
impl WalWriter for Closed {
    async fn append(&mut self, _: &[RowEntry]) -> Result<(), WalError> {
        Err(WalError::Closed)
    }

    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        Err(WalError::Closed)
    }

    fn observer(&self) -> Box<dyn WalObserver> {
        Box::new(*self)
    }

    fn status(&self) -> Result<WalStatus, WalStatus> {
        WalObserver::status(self)
    }

    async fn close(&mut self) -> Result<(), WalError> {
        Ok(())
    }
}

pub(super) async fn drain(
    store: Arc<dyn ObjectStore>,
    path: &str,
    mut settings: Settings,
    prior: &VersionedManifest,
    verified: &recovery_tail::Verified,
    engine: &mut Engine<'_>,
    mode: Option<u8>,
) -> Outcome<()> {
    let after = prior.replay_after_wal_id();
    let expected = prior.writer_epoch();
    let epoch = expected.checked_add(1).ok_or("writer epoch exhausted")?;
    let through = after
        .checked_add(u64::try_from(verified.files)?)
        .ok_or("WAL overflow")?;
    let seq = verified.seq.checked_add(1).ok_or("sequence exhausted")?;
    if !matches!(verified.files, 67 | 68)
        || through.checked_add(128).is_none()
        || prior.last_l0_seq() > verified.seq
    {
        return Err("invalid drain range".into());
    }
    let reader = SlateDbWalReaderBuilder::new()
        .with_path(path.into())
        .with_object_store(store.clone())
        .with_options(SlateDbWalReaderOptions {
            max_buffered_bytes: 1 << 20,
            max_fetch_tasks: 1,
            read_ahead_bytes: 1 << 20,
        })
        .build()?;
    if reader.last_wal_file_id(after).await? != through {
        return Err("changed WAL end".into());
    }
    settings.wal_enabled = false;
    settings.garbage_collector_options = None;
    let db = Db::builder(path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .with_expected_epoch(expected)
        .with_wal_writer(Box::new(Replay {
            reader,
            after,
            through,
            epoch,
        }))
        .build()
        .await?;
    let result = flush_owner(&db, path, epoch, verified.seq, engine, mode).await;
    db.close_with_options(CloseOptions { flush_type: None })
        .await?;
    let images = result?;
    let manifest = Admin::builder(path, store.clone())
        .build()
        .read_manifest(None)
        .await?
        .ok_or("missing drain manifest")?;
    if manifest.writer_epoch() != epoch
        || manifest.last_l0_seq() != seq
        || manifest.replay_after_wal_id() != through
        || manifest.next_wal_sst_id() != through + 1
    {
        return Err("unconfirmed drain".into());
    }
    recovery_tail::verify_drain(store.as_ref(), path, &manifest, &images).await
}

async fn flush_owner(
    db: &Db,
    path: &str,
    epoch: u64,
    replayed: u64,
    engine: &mut Engine<'_>,
    mode: Option<u8>,
) -> Outcome<recovery_tail::Images> {
    if db.snapshot()?.seq() != replayed {
        return Err("incomplete WAL replay".into());
    }
    let state = State::restore_mode(db, engine, mode).await?;
    if state.binding_source().is_none() {
        return Err("source format mismatch".into());
    }
    drop(state);
    let images = recovery_tail::capture(db).await?;
    // A run of empty fences alone cannot freeze a memtable. Advance just
    // the owner, leaving every input and publication key unchanged.
    let owner = db.get(b"owner").await?.ok_or("missing prior owner")?;
    let previous = std::str::from_utf8(&owner)?
        .strip_prefix(&format!("{path}:"))
        .ok_or("wrong store identity")?
        .parse::<u64>()?;
    if previous == 0 || previous >= epoch || db.manifest().writer_epoch() != epoch {
        return Err("invalid prior epoch".into());
    }
    let handle = db.put(b"owner", format!("{path}:{epoch}")).await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    handle.await_durable().await?;
    Ok(images)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::LIMITS;
    use futures_util::TryStreamExt;
    use object_store::{ObjectStoreExt, memory::InMemory};
    use rock_engine::JoinCountEngine;
    use std::collections::BTreeMap;

    const PATH: &str = "ms110-v2/test";

    fn settings() -> Settings {
        Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        }
    }

    async fn open(store: Arc<dyn ObjectStore>) -> Outcome<Db> {
        Ok(Db::builder(PATH, store)
            .with_db_cache_disabled()
            .with_settings(settings())
            .build()
            .await?)
    }

    async fn wal(store: &dyn ObjectStore) -> Outcome<BTreeMap<String, bytes::Bytes>> {
        let mut list = store.list(Some(&format!("{PATH}/wal").into()));
        let mut files = BTreeMap::new();
        while let Some(item) = list.try_next().await? {
            files.insert(
                item.location.to_string(),
                store.get(&item.location).await?.bytes().await?,
            );
        }
        Ok(files)
    }

    async fn input(db: &Db) -> Outcome<Vec<(bytes::Bytes, bytes::Bytes)>> {
        let mut scan = db.scan(..).await?;
        let mut records = Vec::new();
        while let Some(entry) = scan.next().await? {
            if entry.key != b"owner"[..] {
                records.push((entry.key, entry.value));
            }
        }
        Ok(records)
    }

    #[tokio::test]
    async fn legacy_head_cannot_authorize_native_maintenance() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        let (plan, schemas) = crate::w1g_profile()?;
        let kernel = || Engine {
            sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
            filtered: None,
            schemas: schemas.clone(),
            counters: Default::default(),
        };
        let mut legacy = State::new("test:1".into());
        let mut seed = legacy.apply(
            &mut kernel(),
            &crate::native::Tx {
                lsn: crate::native::SourceEnd(1),
                xid: 0,
                changes: vec![],
                bytes: 0,
            },
        )?;
        seed.put(b"owner", format!("{PATH}:1"));
        let handle = db.write(seed).await?;
        db.flush().await?;
        handle.await_durable().await?;
        for selected in [false, true] {
            if selected {
                db.flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await?;
            }
            assert_eq!(
                recovery_tail::verify(store.clone(), PATH, &db.manifest())
                    .await
                    .unwrap_err()
                    .to_string(),
                "source format mismatch"
            );
        }
        db.close().await?;
        let db = open(store).await?;
        let err = flush_owner(&db, PATH, 2, 1, &mut kernel(), None)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "source format mismatch");
        assert_eq!(
            db.get(b"owner").await?.unwrap().as_ref(),
            format!("{PATH}:1").as_bytes()
        );
        db.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn append_and_flush_are_refused() {
        let mut closed = Closed(68);
        assert!(matches!(closed.append(&[]).await, Err(WalError::Closed)));
        assert!(matches!(closed.flush().await, Err(WalError::Closed)));
    }

    #[tokio::test]
    async fn empty_fences_and_interrupted_owner_drain_without_another_wal() -> Outcome<()> {
        for (updates, fences, owner, count) in [(0, 67, false, 67), (64, 2, true, 68)] {
            let store = Arc::new(InMemory::new());
            let db = open(store.clone()).await?;
            for (i, batch) in recovery_tail::tests::batches(1 + updates, "N")?
                .into_iter()
                .enumerate()
            {
                let handle = db.write(batch).await?;
                db.flush().await?;
                handle.await_durable().await?;
                if i == 0 {
                    db.flush_with_options(FlushOptions {
                        flush_type: FlushType::MemTable,
                    })
                    .await?;
                }
            }
            let records = input(&db).await?;
            let no_flush = CloseOptions { flush_type: None };
            db.close_with_options(no_flush.clone()).await?;
            for i in 1..=fences {
                let db = open(store.clone()).await?;
                if owner {
                    let handle = db.put(b"owner", format!("{PATH}:{}", i + 1)).await?;
                    db.flush().await?;
                    handle.await_durable().await?;
                }
                db.close_with_options(no_flush.clone()).await?;
            }
            let admin = Admin::builder(PATH, store.clone()).build();
            let prior = admin.read_manifest(None).await?.unwrap();
            let verified = recovery_tail::verify(store.clone(), PATH, &prior).await?;
            assert_eq!(verified.files, count);
            let files = wal(store.as_ref()).await?;
            let attempt = async |manifest: &VersionedManifest,
                                 tail: &recovery_tail::Verified,
                                 mode|
                   -> Outcome<()> {
                let (plan, schemas) = crate::w1g_profile()?;
                let mut engine = Engine {
                    sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
                    filtered: None,
                    schemas,
                    counters: Default::default(),
                };
                drain(
                    store.clone(),
                    PATH,
                    settings(),
                    manifest,
                    tail,
                    &mut engine,
                    mode,
                )
                .await
            };
            for n in [66, 69] {
                let wrong = recovery_tail::Verified {
                    files: n,
                    seq: verified.seq,
                };
                let error = attempt(&prior, &wrong, None).await.unwrap_err();
                assert_eq!(error.to_string(), "invalid drain range");
            }
            let wrong = recovery_tail::Verified {
                files: if count == 67 { 68 } else { 67 },
                seq: verified.seq,
            };
            let error = attempt(&prior, &wrong, None).await.unwrap_err();
            assert_eq!(error.to_string(), "changed WAL end");
            let error = attempt(&prior, &verified, Some(5)).await.unwrap_err();
            assert_eq!(error.to_string(), "incompatible result mode");
            let current = admin.read_manifest(None).await?.unwrap();
            assert_eq!(current.writer_epoch(), prior.writer_epoch() + 1);
            assert_eq!(current.replay_after_wal_id(), prior.replay_after_wal_id());
            assert_eq!(current.last_l0_seq(), prior.last_l0_seq());
            assert!(attempt(&prior, &verified, None).await.is_err());
            let verified = recovery_tail::verify(store.clone(), PATH, &current).await?;
            attempt(&current, &verified, None).await?;
            let saved = admin.read_manifest(None).await?.unwrap();
            assert_eq!(saved.writer_epoch(), current.writer_epoch() + 1);
            assert_eq!(saved.last_l0_seq(), verified.seq + 1);
            assert_eq!(
                saved.replay_after_wal_id(),
                prior.replay_after_wal_id() + count as u64
            );
            assert_eq!(wal(store.as_ref()).await?, files);
            assert_eq!(
                recovery_tail::verify(store.clone(), PATH, &saved)
                    .await?
                    .files,
                0
            );
            let db = open(store.clone()).await?;
            assert_eq!(input(&db).await?, records);
            assert_eq!(
                db.get(b"owner").await?.unwrap().as_ref(),
                format!("{PATH}:{}", saved.writer_epoch()).as_bytes()
            );
            assert_eq!(wal(store.as_ref()).await?.len(), files.len() + 1);
            db.close().await?;
        }
        Ok(())
    }
}
