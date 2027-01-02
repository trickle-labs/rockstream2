//! Offline MS-110 maintenance only. The caller must exclude old writers and
//! endpoint I/O through shutdown, verify the entire suffix and deny WAL PUTs.
use super::{Engine, Outcome, State, recovery_budget::Budget, recovery_tail};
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

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
fn checkpoint_state(manifest: &VersionedManifest) -> String {
    let mut checkpoints: Vec<_> = manifest
        .checkpoints()
        .iter()
        .map(|checkpoint| {
            format!(
                "{}:{}:{}",
                checkpoint.id,
                checkpoint.manifest_id,
                checkpoint.expire_time.as_ref().map_or_else(
                    || "-".to_owned(),
                    |time| time.timestamp_millis().to_string()
                )
            )
        })
        .collect();
    checkpoints.sort_unstable();
    if checkpoints.is_empty() {
        "-".to_owned()
    } else {
        checkpoints.join(",")
    }
}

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
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        super::hit("drain-before-replay").map_err(|_| WalError::Closed)?;
        let range = WalFileRange(Bound::Excluded(self.after), Bound::Included(self.through));
        Ok(WriterInitResult {
            replay_iterator: self.reader.iterator(range).await?,
            wal_writer: Box::new(Closed(self.through)),
        })
    }
}

// With wal_enabled=false SlateDB 0.19.0 closes this writer before replay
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn drain(
    store: Arc<dyn ObjectStore>,
    path: &str,
    mut settings: Settings,
    prior: &VersionedManifest,
    verified: &recovery_tail::Verified,
    ready_tail: u64,
    budget: Budget,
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
    if verified.files > 68
        || through.checked_add(128).is_none()
        || prior.last_l0_seq() > verified.seq
    {
        return Err("invalid drain range".into());
    }
    let reader = wal_reader(store.clone(), path)?;
    check_wal_end(&reader, after, through).await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    eprintln!(
        "DRAIN VERIFIED files={} after={} through={} seq={} manifest_epoch={} verified_epoch={} continuation={:?} ready_tail={} checkpoints={}",
        verified.files,
        after,
        through,
        verified.seq,
        prior.writer_epoch(),
        verified.epoch,
        verified.continuation,
        verified.ready_tail,
        checkpoint_state(prior)
    );
    settings.wal_enabled = false;
    settings.garbage_collector_options = None;
    settings.compactor_options = None;
    budget.reserve_builder()?;
    let db = Db::builder(path, store.clone())
        .with_settings(settings)
        .with_db_cache_disabled()
        .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(expected))
        .with_wal_writer(Box::new(Replay {
            reader,
            after,
            through,
            epoch,
        }))
        .build()
        .await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    eprintln!(
        "DRAIN OPENED prior_epoch={} writer_epoch={} files={} continuation={:?} checkpoints={}",
        expected,
        db.manifest().writer_epoch(),
        verified.files,
        verified.continuation,
        checkpoint_state(&db.manifest())
    );
    let continuation = if verified.files > 66 {
        recovery_tail::Continuation::High
    } else {
        recovery_tail::Continuation::Low
    };
    let result = flush_owner(
        &db,
        path,
        epoch,
        verified.seq,
        continuation,
        ready_tail,
        &budget,
        engine,
        mode,
    )
    .await;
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
    let work = super::online_prefix(path).then_some(&mut engine.counters);
    recovery_tail::verify_drain_with_work(
        store.as_ref(),
        path,
        &manifest,
        &images,
        continuation,
        work,
    )
    .await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    eprintln!(
        "DRAIN COMPLETE files={} epoch={} replay_after={} last_l0_seq={} next_wal={} continuation={:?} ready_tail={} checkpoints={}",
        verified.files,
        manifest.writer_epoch(),
        manifest.replay_after_wal_id(),
        manifest.last_l0_seq(),
        manifest.next_wal_sst_id(),
        continuation,
        ready_tail,
        checkpoint_state(&manifest)
    );
    Ok(())
}

pub(super) fn wal_reader(store: Arc<dyn ObjectStore>, path: &str) -> Outcome<SlateDbWalReader> {
    Ok(SlateDbWalReaderBuilder::new()
        .with_path(path.into())
        .with_object_store(store)
        .with_options(SlateDbWalReaderOptions {
            max_buffered_bytes: 1 << 20,
            max_fetch_tasks: 1,
            read_ahead_bytes: 1 << 20,
        })
        .build()?)
}

pub(super) async fn check_wal_end(
    reader: &SlateDbWalReader,
    after: u64,
    through: u64,
) -> Outcome<()> {
    if reader.last_wal_file_id(after).await? != through {
        return Err("changed WAL end".into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn flush_owner(
    db: &Db,
    path: &str,
    epoch: u64,
    replayed: u64,
    continuation: recovery_tail::Continuation,
    ready_tail: u64,
    budget: &Budget,
    engine: &mut Engine<'_>,
    mode: Option<u8>,
) -> Outcome<recovery_tail::Images> {
    if db.snapshot()?.seq() != replayed {
        return Err("incomplete WAL replay".into());
    }
    let format = recovery_tail::path_format(path)?;
    let state = State::restore_mode_ms146(db, engine, mode, format).await?;
    if state.binding_source().is_none()
        || state.online() != super::online_prefix(path)
        || state.format()? != format
        || state.application_query() != super::application_query(&engine.schemas)?
    {
        return Err("source format mismatch".into());
    }
    drop(state);
    let images = recovery_tail::capture(db, format).await?;
    // A run of empty fences alone cannot freeze a memtable. Advance just
    // the owner, leaving every input and publication key unchanged.
    let owner = db.get(b"owner").await?.ok_or("missing prior owner")?;
    let (installation, previous, _, _) = recovery_tail::decode_owner(&owner)?;
    if previous == 0 || previous >= epoch || db.manifest().writer_epoch() != epoch {
        return Err("invalid prior epoch".into());
    }
    if installation != path {
        return Err("wrong store identity".into());
    }
    budget.reserve_sequence_rows(1)?;
    let handle = db
        .put(
            b"owner",
            recovery_tail::owner_value(path, epoch, continuation, ready_tail),
        )
        .await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    super::hit("drain-owner-before-flush")?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    handle.await_durable().await?;
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    super::hit("drain-owner-after-flush")?;
    Ok(images)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::native::LIMITS;
    use futures_util::TryStreamExt;
    use object_store::{ObjectStoreExt, memory::InMemory};
    use rock_engine::JoinCountEngine;
    use std::collections::BTreeMap;

    const PATH: &str = "ms110-v3/test";

    fn drain_budget(files: usize, continuation: recovery_tail::Continuation) -> Outcome<Budget> {
        let writer = Budget::new(PATH).activate_stage(
            super::super::recovery_budget::Cost::default(),
            0,
            true,
            u64::MAX,
            files,
            false,
            continuation,
        )?;
        writer.attach_ids(
            super::super::recovery_budget::IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            super::super::recovery_budget::IdDemand::terminal_drain(),
        )?;
        Ok(writer)
    }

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

    async fn inventory(store: &dyn ObjectStore) -> Outcome<super::super::recovery_budget::Cost> {
        let mut list = store.list(Some(&format!("{PATH}/").into()));
        let mut total = super::super::recovery_budget::Cost::default();
        while let Some(item) = list.try_next().await? {
            total.objects += 1;
            total.bytes += item.size;
        }
        Ok(total)
    }

    fn fixture_sha(bytes: &[u8]) -> String {
        ring::digest::digest(&ring::digest::SHA256, bytes)
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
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

    pub(in crate::native) struct InterruptedAfterManifest;

    #[async_trait]
    impl WriterInit for InterruptedAfterManifest {
        async fn fence_and_init(
            &self,
            _: &mut WriterManifest,
        ) -> Result<WriterInitResult, WalError> {
            Err(WalError::Closed)
        }
    }

    #[tokio::test]
    async fn manifest_only_high_open_interruption_drains_to_low_continuation() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        let mut batch = recovery_tail::tests::batches(1, "H")?.remove(0);
        batch.put(
            b"owner",
            recovery_tail::owner_value(
                PATH,
                db.manifest().writer_epoch(),
                recovery_tail::Continuation::High,
                0,
            ),
        );
        let handle = db.write(batch).await?;
        db.flush().await?;
        handle.await_durable().await?;
        db.close().await?;
        let prior = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing prior manifest")?;
        assert_eq!(
            recovery_tail::verify(store.clone(), PATH, &prior)
                .await?
                .files,
            0
        );

        assert!(
            Db::builder(PATH, store.clone())
                .with_settings(settings())
                .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                    prior.writer_epoch()
                ))
                .with_wal_writer(Box::new(InterruptedAfterManifest))
                .build()
                .await
                .is_err()
        );
        let interrupted = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing interrupted manifest")?;
        let verified = recovery_tail::verify(store.clone(), PATH, &interrupted).await?;
        assert_eq!(verified.files, 0);
        assert_eq!(verified.continuation, recovery_tail::Continuation::High);
        assert_eq!(interrupted.writer_epoch() - verified.epoch, 1);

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
            &interrupted,
            &verified,
            super::super::recovery_budget::LOW_AFTER_DRAIN_TAIL,
            drain_budget(verified.files, verified.continuation)?,
            &mut engine,
            None,
        )
        .await?;
        let recovered = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing recovered manifest")?;
        let tail = recovery_tail::verify(store.clone(), PATH, &recovered).await?;
        assert_eq!(tail.files, 0);
        assert_eq!(tail.continuation, recovery_tail::Continuation::Low);
        assert_eq!(
            tail.ready_tail,
            super::super::recovery_budget::LOW_AFTER_DRAIN_TAIL
        );
        Ok(())
    }

    #[tokio::test]
    async fn low_owner_recovers_after_repeated_manifest_only_open_interruptions() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        let mut batch = recovery_tail::tests::batches(1, "H")?.remove(0);
        batch.put(
            b"owner",
            recovery_tail::owner_value(
                PATH,
                db.manifest().writer_epoch(),
                recovery_tail::Continuation::Low,
                super::super::recovery_budget::LOW_READY_TAIL,
            ),
        );
        let handle = db.write(batch).await?;
        db.flush().await?;
        handle.await_durable().await?;
        db.close().await?;

        let prior = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing prior manifest")?;
        let verified = recovery_tail::verify(store.clone(), PATH, &prior).await?;
        assert_eq!(verified.files, 0);
        assert_eq!(verified.continuation, recovery_tail::Continuation::Low);
        assert_eq!(
            verified.ready_tail,
            super::super::recovery_budget::LOW_READY_TAIL
        );
        assert!(
            Db::builder(PATH, store.clone())
                .with_settings(settings())
                .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                    prior.writer_epoch()
                ))
                .with_wal_writer(Box::new(InterruptedAfterManifest))
                .build()
                .await
                .is_err()
        );

        let once = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing first interrupted manifest")?;
        let verified = recovery_tail::verify(store.clone(), PATH, &once).await?;
        assert_eq!(verified.files, 0);
        assert_eq!(verified.continuation, recovery_tail::Continuation::Low);
        assert_eq!(
            verified.ready_tail,
            super::super::recovery_budget::LOW_READY_TAIL
        );
        assert_eq!(once.writer_epoch() - verified.epoch, 1);
        assert_eq!(once.id(), prior.id() + 1);
        assert!(
            Db::builder(PATH, store.clone())
                .with_settings(settings())
                .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                    once.writer_epoch()
                ))
                .with_wal_writer(Box::new(InterruptedAfterManifest))
                .build()
                .await
                .is_err()
        );

        let interrupted = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing second interrupted manifest")?;
        let verified = recovery_tail::verify(store.clone(), PATH, &interrupted).await?;
        assert_eq!(verified.files, 0);
        assert_eq!(verified.continuation, recovery_tail::Continuation::Low);
        assert_eq!(
            verified.ready_tail,
            super::super::recovery_budget::LOW_READY_TAIL
        );
        assert_eq!(interrupted.writer_epoch() - verified.epoch, 2);
        assert_eq!(interrupted.id(), prior.id() + 2);

        assert!(super::super::recovery_budget::Budget::low_manifest_retry(
            verified.files,
            0,
            2,
            verified.continuation,
            verified.ready_tail,
        ));
        let budget = super::super::recovery_budget::Budget::new(PATH)
            .activate_transition(
                inventory(store.as_ref()).await?,
                0,
                false,
                super::super::recovery_budget::LOW_READY_TAIL - 2,
                verified.files,
                false,
                recovery_tail::Continuation::Low,
                recovery_tail::Continuation::Low,
                0,
            )
            .map_err(|_| "current inventory did not fund a Low retry")?;
        let ready_tail = budget.ready_tail()?;
        let retry = Db::builder(PATH, store.clone())
            .with_settings(settings())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                interrupted.writer_epoch(),
            ))
            .build()
            .await?;
        let mut batch = recovery_tail::tests::batches(2, "S")?.remove(1);
        batch.put(
            b"owner",
            recovery_tail::owner_value(
                PATH,
                retry.manifest().writer_epoch(),
                recovery_tail::Continuation::Low,
                ready_tail,
            ),
        );
        let handle = retry.write(batch).await?;
        retry.flush().await?;
        handle.await_durable().await?;
        retry.close().await?;

        let recovered = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing recovered manifest")?;
        let after = recovery_tail::verify(store.clone(), PATH, &recovered).await?;
        assert_eq!(after.files, 0);
        assert_eq!(after.continuation, recovery_tail::Continuation::Low);
        assert_eq!(after.ready_tail, ready_tail);

        let cold_budget = super::super::recovery_budget::Budget::new(PATH)
            .activate_transition(
                inventory(store.as_ref()).await?,
                0,
                false,
                super::super::recovery_budget::LOW_READY_TAIL - 2 - 64 - 1,
                0,
                false,
                recovery_tail::Continuation::Low,
                recovery_tail::Continuation::Low,
                0,
            )
            .map_err(|_| "completed retry did not fund its cold reopen")?;
        let next_tail = cold_budget.ready_tail()?;
        let reopened = Db::builder(PATH, store.clone())
            .with_settings(settings())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                recovered.writer_epoch(),
            ))
            .build()
            .await?;
        let mut update = slatedb::WriteBatch::new();
        update.put(b"after-recovery", b"durable update");
        update.put(
            b"owner",
            recovery_tail::owner_value(
                PATH,
                reopened.manifest().writer_epoch(),
                recovery_tail::Continuation::Low,
                next_tail,
            ),
        );
        let handle = reopened.write(update).await?;
        reopened.flush().await?;
        handle.await_durable().await?;
        assert_eq!(
            reopened.get(b"after-recovery").await?.unwrap(),
            &b"durable update"[..]
        );
        reopened.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn low_unflushed_owner_recovers_after_two_manifest_only_interruptions() -> Outcome<()> {
        use super::super::recovery_budget::Budget;
        use recovery_tail::Continuation::Low;

        let store = Arc::new(InMemory::new());
        let seed = open(store.clone()).await?;
        let mut initial = recovery_tail::tests::batches(1, "U")?.remove(0);
        initial.put(
            b"owner",
            recovery_tail::owner_value(
                PATH,
                seed.manifest().writer_epoch(),
                recovery_tail::Continuation::Normal,
                0,
            ),
        );
        let handle = seed.write(initial).await?;
        seed.flush().await?;
        handle.await_durable().await?;
        let seed_epoch = seed.manifest().writer_epoch();
        seed.close().await?;

        let db = Db::builder(PATH, store.clone())
            .with_db_cache_disabled()
            .with_settings(settings())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(seed_epoch))
            .build()
            .await?;
        let owner_epoch = db.manifest().writer_epoch();
        let mut batch = slatedb::WriteBatch::new();
        batch.put(
            b"owner",
            recovery_tail::owner_value(PATH, owner_epoch, Low, 393),
        );
        let handle = db.write(batch).await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::Wal,
        })
        .await?;
        handle.await_durable().await?;
        drop(db);

        let mut manifest = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing unflushed-owner manifest")?;
        let original = recovery_tail::verify(store.clone(), PATH, &manifest).await?;
        assert_eq!(original.files, 2);
        assert_eq!(original.continuation, Low);
        assert_eq!(original.ready_tail, 393);
        for gap in 1..=2 {
            assert!(
                Db::builder(PATH, store.clone())
                    .with_settings(settings())
                    .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                        manifest.writer_epoch()
                    ))
                    .with_wal_writer(Box::new(InterruptedAfterManifest))
                    .build()
                    .await
                    .is_err()
            );
            manifest = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing unflushed-owner interruption manifest")?;
            let verified = recovery_tail::verify(store.clone(), PATH, &manifest).await?;
            assert_eq!(verified.files, 2);
            assert_eq!(verified.continuation, Low);
            assert_eq!(verified.ready_tail, 393);
            assert_eq!(manifest.writer_epoch() - verified.epoch, gap);
        }

        assert!(Budget::low_manifest_retry(
            2,
            0,
            2,
            Low,
            original.ready_tail
        ));
        let budget = Budget::new(PATH)
            .activate_transition(
                inventory(store.as_ref()).await?,
                2,
                false,
                super::super::recovery_budget::LOW_READY_TAIL - 2,
                2,
                false,
                Low,
                Low,
                0,
            )
            .map_err(|_| "Low two-file retry was refused")?;
        let ready_tail = budget.ready_tail()?;
        let retry = Db::builder(PATH, store.clone())
            .with_settings(settings())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                manifest.writer_epoch(),
            ))
            .build()
            .await?;
        let mut batch = recovery_tail::tests::batches(2, "R")?.remove(1);
        batch.put(
            b"owner",
            recovery_tail::owner_value(PATH, retry.manifest().writer_epoch(), Low, ready_tail),
        );
        let handle = retry.write(batch).await?;
        retry.flush().await?;
        handle.await_durable().await?;
        retry.close().await?;
        let recovered = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing unflushed-owner recovery manifest")?;
        let after = recovery_tail::verify(store.clone(), PATH, &recovered).await?;
        assert_eq!(after.files, 0);
        assert_eq!(after.continuation, Low);
        assert_eq!(after.ready_tail, ready_tail);

        let cold_budget = Budget::new(PATH)
            .activate_transition(
                inventory(store.as_ref()).await?,
                2,
                false,
                super::super::recovery_budget::LOW_READY_TAIL - 2 - 64 - 1,
                0,
                false,
                Low,
                Low,
                0,
            )
            .map_err(|_| "two-file retry did not fund the cold reopen")?;
        let next_tail = cold_budget.ready_tail()?;
        let reopened = Db::builder(PATH, store.clone())
            .with_settings(settings())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                recovered.writer_epoch(),
            ))
            .build()
            .await?;
        let mut update = slatedb::WriteBatch::new();
        update.put(b"after-recovery", b"durable update");
        update.put(
            b"owner",
            recovery_tail::owner_value(PATH, reopened.manifest().writer_epoch(), Low, next_tail),
        );
        let handle = reopened.write(update).await?;
        reopened.flush().await?;
        handle.await_durable().await?;
        assert_eq!(
            reopened.get(b"after-recovery").await?.unwrap(),
            &b"durable update"[..]
        );
        reopened.close().await?;
        Ok(())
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
        let err = flush_owner(
            &db,
            PATH,
            2,
            1,
            recovery_tail::Continuation::Low,
            0,
            &Budget::new(PATH),
            &mut kernel(),
            None,
        )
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
        for (fixture, count, sha) in [
            (
                include_bytes!("../../../../fixtures/slatedb-0181/empty-67.json").as_slice(),
                67,
                "df754511a7b711ac4d33212cd3c1060ae4fb31fff3a399323419fc5cc82c1404",
            ),
            (
                include_bytes!("../../../../fixtures/slatedb-0181/mixed-68.json").as_slice(),
                68,
                "f3b6e03de5bc381b13e8fde2510bf45795d504eaf925edc0c14cca331156e932",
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
            let starting = inventory(baseline.as_ref()).await?;
            assert_eq!(starting.objects as usize, objects.len());
            assert_eq!(
                starting.bytes,
                objects
                    .iter()
                    .map(|(_, value)| value.len() as u64)
                    .sum::<u64>()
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
            assert_eq!(inventory(store.as_ref()).await?, starting);
            let oracle = Arc::new(baseline.fork());
            let oracle_db = open(oracle).await?;
            let records = input(&oracle_db).await?;
            oracle_db
                .close_with_options(CloseOptions { flush_type: None })
                .await?;
            let admin = Admin::builder(PATH, store.clone()).build();
            let prior = admin.read_manifest(None).await?.unwrap();
            let verified = recovery_tail::verify(store.clone(), PATH, &prior).await?;
            assert_eq!(verified.files, count);
            let files = wal(store.as_ref()).await?;
            let attempt = async |target: Arc<InMemory>,
                                 manifest: &VersionedManifest,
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
                    target,
                    PATH,
                    settings(),
                    manifest,
                    tail,
                    0,
                    drain_budget(tail.files.min(68), tail.continuation)?,
                    &mut engine,
                    mode,
                )
                .await
            };
            for n in [69, 70] {
                let wrong = recovery_tail::Verified {
                    query: None,
                    sales128: false,
                    files: n,
                    seq: verified.seq,
                    epoch: verified.epoch,
                    ownerless_fences: verified.ownerless_fences,
                    continuation: verified.continuation,
                    ready_tail: verified.ready_tail,
                };
                let error = attempt(store.clone(), &prior, &wrong, None)
                    .await
                    .unwrap_err();
                assert_eq!(error.to_string(), "invalid drain range");
            }
            let wrong = recovery_tail::Verified {
                query: None,
                sales128: false,
                files: if count == 67 { 68 } else { 67 },
                seq: verified.seq,
                epoch: verified.epoch,
                ownerless_fences: verified.ownerless_fences,
                continuation: verified.continuation,
                ready_tail: verified.ready_tail,
            };
            let error = attempt(store.clone(), &prior, &wrong, None)
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "changed WAL end");
            let interrupted = Arc::new(store.fork());
            let error = attempt(interrupted.clone(), &prior, &verified, Some(5))
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "incompatible result mode");
            let interrupted_admin = Admin::builder(PATH, interrupted.clone()).build();
            let current = interrupted_admin.read_manifest(None).await?.unwrap();
            assert_eq!(current.writer_epoch(), prior.writer_epoch() + 1);
            assert!(
                attempt(interrupted.clone(), &prior, &verified, None)
                    .await
                    .is_err()
            );

            let verified = recovery_tail::verify(store.clone(), PATH, &prior).await?;
            attempt(store.clone(), &prior, &verified, None).await?;
            let saved = admin.read_manifest(None).await?.unwrap();
            assert_eq!(saved.writer_epoch(), prior.writer_epoch() + 1);
            assert_eq!(saved.last_l0_seq(), verified.seq + 1);
            assert_eq!(
                saved.replay_after_wal_id(),
                prior.replay_after_wal_id() + count as u64
            );
            assert_eq!(wal(store.as_ref()).await?, files);
            let saved_tail = recovery_tail::verify(store.clone(), PATH, &saved).await?;
            assert_eq!(saved_tail.files, 0);
            assert_eq!(saved_tail.epoch, saved.writer_epoch());
            assert_eq!(saved_tail.continuation, recovery_tail::Continuation::High);
            let db = open(store.clone()).await?;
            assert_eq!(input(&db).await?, records);
            assert_eq!(
                db.get(b"owner").await?.unwrap().as_ref(),
                recovery_tail::owner_value(
                    PATH,
                    saved.writer_epoch(),
                    recovery_tail::Continuation::High,
                    0,
                )
                .as_bytes()
            );
            let active = db.manifest().clone();
            assert_eq!(active.writer_epoch(), saved.writer_epoch() + 1);
            let active_tail = recovery_tail::verify(store.clone(), PATH, &active).await?;
            assert_eq!(active_tail.files, 1);
            assert_eq!(active_tail.epoch, active.writer_epoch());
            assert_eq!(active_tail.ownerless_fences, 1);
            assert_eq!(active_tail.continuation, recovery_tail::Continuation::High);
            eprintln!(
                "DRAIN COMPLETE boundary={count} prior={} saved={} active={} l0={}->{} suffix={} continuation={:?} ownerless_fences={} bytes={}",
                prior.writer_epoch(),
                saved.writer_epoch(),
                active.writer_epoch(),
                prior.l0().len(),
                active.l0().len(),
                active_tail.files,
                active_tail.continuation,
                active_tail.ownerless_fences,
                inventory(store.as_ref()).await?.bytes
            );
            assert_eq!(wal(store.as_ref()).await?.len(), files.len() + 1);
            db.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn flushed_normal_1821_and_1637_normalize_to_1080_after_durable_restart() -> Outcome<()> {
        use super::super::recovery_budget::{
            Budget, HIGH_DRAIN_ENTRY_TAIL, LOW_DRAIN_TAIL, NORMAL_64_READY_TAIL,
            NORMAL_FRESH_READY_TAIL,
        };
        use super::super::recovery_tail::Continuation::Normal;

        for tail in [NORMAL_64_READY_TAIL, HIGH_DRAIN_ENTRY_TAIL] {
            let store = Arc::new(InMemory::new());
            let db = open(store.clone()).await?;
            let mut batch = recovery_tail::tests::batches(2, "S")?.remove(0);
            batch.put(b"owner", recovery_tail::owner_value(PATH, 1, Normal, tail));
            let handle = db.write(batch).await?;
            db.flush().await?;
            handle.await_durable().await?;
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            let manifest = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .unwrap();
            let verified = recovery_tail::verify(store.clone(), PATH, &manifest).await?;
            assert_eq!(verified.files, 0);
            assert_eq!(verified.continuation, Normal);
            assert_eq!(verified.ready_tail, tail);
            assert_eq!(verified.ownerless_fences, 0);
            let normalized = Budget::normalize_normal_tail(
                verified.continuation,
                verified.files,
                verified.ready_tail,
            );
            assert_eq!(normalized, NORMAL_FRESH_READY_TAIL);
            let writer = Budget::new(PATH).activate_transition_with_cleanup(
                inventory(store.as_ref()).await?,
                manifest.replay_after_wal_id(),
                false,
                u64::MAX,
                verified.files,
                false,
                verified.continuation,
                Normal,
                normalized,
                false,
            )?;
            assert_eq!(writer.ready_tail()?, LOW_DRAIN_TAIL);
        }
        Ok(())
    }

    #[tokio::test]
    async fn low_136_durable_restart_distinguishes_ownerless_fences_and_manifest_gaps()
    -> Outcome<()> {
        use super::super::recovery_budget::Budget;
        use super::super::recovery_tail::Continuation::Low;

        // Seed durable Low/136 owner, then exercise (k=1, g=0), (k=2, g=0), (k=1, g=1), (k=0, g=2).
        for (fences, gaps) in [(1usize, 0u64), (2, 0), (1, 1), (0, 2)] {
            let store = Arc::new(InMemory::new());
            let db = open(store.clone()).await?;
            let mut batch = recovery_tail::tests::batches(2, "S")?.remove(0);
            batch.put(b"owner", recovery_tail::owner_value(PATH, 1, Low, 136));
            let handle = db.write(batch).await?;
            db.flush().await?;
            handle.await_durable().await?;
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            let base = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .unwrap();
            let mut expected_epoch = base.writer_epoch();
            for _ in 0..fences {
                let fenced = Db::builder(PATH, store.clone())
                    .with_settings(settings())
                    .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(expected_epoch))
                    .build()
                    .await?;
                expected_epoch = fenced.manifest().writer_epoch();
                fenced
                    .close_with_options(CloseOptions { flush_type: None })
                    .await?;
            }
            for _ in 0..gaps {
                let interrupted = Db::builder(PATH, store.clone())
                    .with_settings(settings())
                    .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(expected_epoch))
                    .with_wal_writer(Box::new(InterruptedAfterManifest))
                    .build()
                    .await;
                assert!(interrupted.is_err());
                let cur = Admin::builder(PATH, store.clone())
                    .build()
                    .read_manifest(None)
                    .await?
                    .unwrap();
                expected_epoch = cur.writer_epoch();
            }
            let manifest = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .unwrap();
            let verified = recovery_tail::verify(store.clone(), PATH, &manifest).await?;
            let g = manifest.writer_epoch() - verified.epoch;
            assert_eq!(verified.continuation, Low);
            assert_eq!(verified.ready_tail, 136);
            assert_eq!(verified.ownerless_fences, fences as u64);
            assert_eq!(g, gaps);
            assert!(Budget::low_manifest_retry(
                verified.files,
                verified.ownerless_fences,
                g,
                verified.continuation,
                verified.ready_tail,
            ));
        }
        Ok(())
    }

    mod ms120_l0_reservation {
        use super::*;
        use crate::native::state::lifecycle::{Control, Decision};
        use std::time::Duration;

        const NEGATIVE_PATH: &str = "ms120-v1/l0-eight-negative";
        const POSITIVE_PATH: &str = "ms120-v1/l0-four-positive";
        const BOOT: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";

        fn no_compactor(mut settings: Settings) -> Settings {
            settings.compactor_options = None;
            settings.garbage_collector_options = None;
            settings.flush_interval = None;
            settings
        }

        fn engine<'a>(
            plan: &'a rock_algebra::Plan,
            schemas: &[rock_meta::RelationSchema; 2],
        ) -> Engine<'a> {
            Engine {
                sales: JoinCountEngine::new(plan, LIMITS).unwrap(),
                filtered: None,
                schemas: schemas.clone(),
                counters: Default::default(),
            }
        }

        async fn inventory_at(
            store: &dyn ObjectStore,
            path: &str,
        ) -> Outcome<super::super::super::recovery_budget::Cost> {
            let mut list = store.list(Some(&format!("{path}/").into()));
            let mut total = super::super::super::recovery_budget::Cost::default();
            while let Some(item) = list.try_next().await? {
                total.objects += 1;
                total.bytes = total
                    .bytes
                    .checked_add(item.size)
                    .ok_or("inventory overflow")?;
            }
            Ok(total)
        }

        async fn flush_durable(db: &Db, batch: slatedb::WriteBatch) -> Outcome<()> {
            let handle = db.write(batch).await?;
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
            handle.await_durable().await?;
            Ok(())
        }

        async fn seed_pending(
            store: Arc<dyn ObjectStore>,
            path: &str,
            table_limit: usize,
            stock_settings: Settings,
        ) -> Outcome<(VersionedManifest, recovery_tail::Verified)> {
            let (plan, schemas) = crate::w1g_profile()?;
            let mut kernel = engine(&plan, &schemas);
            let db = Db::builder(path, store.clone())
                .with_db_cache_disabled()
                .with_settings(stock_settings.clone())
                .build()
                .await?;
            let mut state = State::new(BOOT.into());
            state.init_lifecycle();
            let mut seed = state.apply(
                &mut kernel,
                &crate::native::Tx {
                    lsn: crate::native::SourceEnd(1),
                    xid: 0,
                    bytes: 0,
                    changes: vec![
                        crate::native::Change {
                            old: None,
                            new: Some(crate::native::Row::C(1, "North".into())),
                            note: None,
                        },
                        crate::native::Change {
                            old: None,
                            new: Some(crate::native::Row::O(7, 1, 50)),
                            note: None,
                        },
                    ],
                },
            )?;
            let first_epoch = db.manifest().writer_epoch();
            seed.put(
                b"owner",
                recovery_tail::owner_value(
                    path,
                    first_epoch,
                    recovery_tail::Continuation::Normal,
                    super::super::super::recovery_budget::NORMAL_FRESH_READY_TAIL,
                ),
            );
            flush_durable(&db, seed).await?;
            assert_eq!(db.manifest().l0().len(), 1);

            let build = Control::Build(1, 0, state.cut);
            assert!(matches!(state.decide(build, first_epoch), Decision::Start));
            state.select(build, first_epoch)?;
            let (head, _) = state.control_batch()?;
            flush_durable(&db, head).await?;
            assert_eq!(db.manifest().l0().len(), 2);
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;

            let mut last_epoch = first_epoch;
            for expected in 3..=table_limit {
                let owner = Db::builder(path, store.clone())
                    .with_db_cache_disabled()
                    .with_settings(stock_settings.clone())
                    .build()
                    .await?;
                let epoch = owner.manifest().writer_epoch();
                assert!(epoch > last_epoch);
                let mut update = slatedb::WriteBatch::new();
                update.put(
                    b"owner",
                    recovery_tail::owner_value(
                        path,
                        epoch,
                        recovery_tail::Continuation::Low,
                        super::super::super::recovery_budget::LOW_DRAIN_TAIL,
                    ),
                );
                flush_durable(&owner, update).await?;
                assert_eq!(owner.manifest().l0().len(), expected);
                last_epoch = epoch;
                owner
                    .close_with_options(CloseOptions { flush_type: None })
                    .await?;
            }
            let manifest = Admin::builder(path, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing pending manifest")?;
            assert_eq!(manifest.l0().len(), table_limit);
            let verified = recovery_tail::verify(store, path, &manifest).await?;
            assert_eq!(verified.continuation, recovery_tail::Continuation::Low);
            assert_eq!(
                verified.ready_tail,
                super::super::super::recovery_budget::LOW_DRAIN_TAIL
            );
            assert!(verified.files <= 68);
            Ok((manifest, verified))
        }

        fn drain_budget(
            path: &str,
            files: usize,
            prior_drains: u64,
            inventory: super::super::super::recovery_budget::Cost,
        ) -> Outcome<(Budget, u64)> {
            use super::super::super::recovery_budget::{
                Budget, IdDemand, IdHighwater, LOW_DRAIN_TAIL,
            };
            use recovery_tail::Continuation::Low;

            let remaining = LOW_DRAIN_TAIL
                .checked_sub(prior_drains.checked_mul(62).ok_or("drain tail")?)
                .ok_or("drain tail")?;
            let writer = Budget::new(path).activate_drain_retry_stage(
                inventory,
                0,
                remaining,
                files,
                prior_drains,
                false,
                Low,
                Low,
                LOW_DRAIN_TAIL,
            )?;
            let attempts = 3u64.checked_sub(prior_drains).ok_or("drain attempts")?;
            writer.attach_ids(
                IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
                IdDemand::low_for_tail_with_drains_and_cleanup(
                    recovery_tail::MAX_BATCH_ROWS,
                    LOW_DRAIN_TAIL,
                    attempts,
                    false,
                )?,
            )?;
            let ready_tail = writer.ready_tail()?;
            Ok((writer, ready_tail))
        }

        async fn drain_once(
            store: Arc<dyn ObjectStore>,
            path: &str,
            manifest: &VersionedManifest,
            verified: &recovery_tail::Verified,
            writer: Budget,
            ready_tail: u64,
        ) -> Outcome<()> {
            let (plan, schemas) = crate::w1g_profile()?;
            let mut kernel = engine(&plan, &schemas);
            drain(
                store,
                path,
                no_compactor(crate::native::db::settings(true)),
                manifest,
                verified,
                ready_tail,
                writer,
                &mut kernel,
                None,
            )
            .await
        }

        async fn post_replay_interruption(
            store: Arc<dyn ObjectStore>,
            path: &str,
        ) -> Outcome<(VersionedManifest, recovery_tail::Verified)> {
            let db = Db::builder(path, store.clone())
                .with_db_cache_disabled()
                .with_settings(no_compactor(crate::native::db::settings(true)))
                .build()
                .await?;
            let epoch = db.manifest().writer_epoch();
            let mut owner = slatedb::WriteBatch::new();
            owner.put(
                b"owner",
                recovery_tail::owner_value(
                    path,
                    epoch,
                    recovery_tail::Continuation::Low,
                    super::super::super::recovery_budget::LOW_DRAIN_TAIL,
                ),
            );
            let handle = db.write(owner).await?;
            db.flush_with_options(FlushOptions {
                flush_type: FlushType::Wal,
            })
            .await?;
            handle.await_durable().await?;
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
            let manifest = Admin::builder(path, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing post-replay interrupted manifest")?;
            let verified = recovery_tail::verify(store, path, &manifest).await?;
            Ok((manifest, verified))
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn eight_l0_is_blocked_but_four_stock_slots_allow_interrupted_pending_drain()
        -> Outcome<()> {
            use super::super::super::recovery_budget::LOW_DRAIN_TAIL;

            // Reproduce the old, unreserved online writer: eight overlapping
            // L0s plus no compactor leave the mandatory owner flush blocked.
            let negative_store = Arc::new(InMemory::new());
            let legacy = no_compactor(crate::native::db::settings(true));
            assert_eq!(legacy.l0_max_ssts, 8);
            let (negative_manifest, negative_verified) =
                seed_pending(negative_store.clone(), NEGATIVE_PATH, 8, legacy).await?;
            let (negative_budget, negative_ready) = drain_budget(
                NEGATIVE_PATH,
                negative_verified.files,
                0,
                inventory_at(negative_store.as_ref(), NEGATIVE_PATH).await?,
            )?;
            let blocked = tokio::time::timeout(
                Duration::from_millis(300),
                drain_once(
                    negative_store,
                    NEGATIVE_PATH,
                    &negative_manifest,
                    &negative_verified,
                    negative_budget,
                    negative_ready,
                ),
            )
            .await;
            assert!(
                blocked.is_err(),
                "legacy eight-L0 owner flush unexpectedly completed"
            );

            // Online stock writers reserve four of the eight L0 slots. Keep
            // compaction disabled so this proves room for the mandatory drain.
            let positive_store = Arc::new(InMemory::new());
            let stock = no_compactor(crate::native::db::writer_settings(true, POSITIVE_PATH));
            assert_eq!((stock.l0_max_ssts, stock.l0_max_ssts_per_key), (4, 4));
            assert!(stock.compactor_options.is_none());
            let (prior, seed_verified) =
                seed_pending(positive_store.clone(), POSITIVE_PATH, 4, stock.clone()).await?;
            assert_eq!(prior.l0().len(), 4);
            assert_eq!(seed_verified.continuation, recovery_tail::Continuation::Low);
            assert_eq!(seed_verified.ready_tail, LOW_DRAIN_TAIL);
            let (interrupted_manifest, retry_verified) =
                post_replay_interruption(positive_store.clone(), POSITIVE_PATH).await?;
            assert_eq!(interrupted_manifest.l0().len(), 4);
            assert_eq!(
                retry_verified.continuation,
                recovery_tail::Continuation::Low
            );
            assert_eq!(retry_verified.ready_tail, LOW_DRAIN_TAIL);

            let (retry_budget, ready_tail) = drain_budget(
                POSITIVE_PATH,
                retry_verified.files,
                1,
                inventory_at(positive_store.as_ref(), POSITIVE_PATH).await?,
            )?;
            tokio::time::timeout(
                Duration::from_secs(3),
                drain_once(
                    positive_store.clone(),
                    POSITIVE_PATH,
                    &interrupted_manifest,
                    &retry_verified,
                    retry_budget,
                    ready_tail,
                ),
            )
            .await??;

            let recovered_manifest = Admin::builder(POSITIVE_PATH, positive_store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing recovered manifest")?;
            let recovered =
                recovery_tail::verify(positive_store.clone(), POSITIVE_PATH, &recovered_manifest)
                    .await?;
            assert_eq!(recovered.continuation, recovery_tail::Continuation::Low);
            assert_eq!(recovered.ready_tail, ready_tail);
            assert_eq!(recovered.epoch, recovered_manifest.writer_epoch());

            let recovered_db = Db::builder(POSITIVE_PATH, positive_store)
                .with_db_cache_disabled()
                .with_settings(no_compactor(crate::native::db::settings(true)))
                .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(
                    recovered_manifest.writer_epoch(),
                ))
                .build()
                .await?;
            let owner = recovered_db
                .get(b"owner")
                .await?
                .ok_or("missing drained owner")?;
            let (path, epoch, continuation, tail) = recovery_tail::decode_owner(&owner)?;
            assert_eq!(path, POSITIVE_PATH);
            assert_eq!(epoch, recovered_manifest.writer_epoch());
            assert_eq!(continuation, recovery_tail::Continuation::Low);
            assert_eq!(tail, ready_tail);

            let (plan, schemas) = crate::w1g_profile()?;
            let mut hydrated_engine = engine(&plan, &schemas);
            let hydrated = State::restore_mode(&recovered_db, &mut hydrated_engine, None).await?;
            assert_eq!(hydrated.status()["status"], "pending");
            assert_eq!(hydrated.status()["operation"], 1);
            assert_eq!(hydrated.cut, crate::native::SourceEnd(1));
            recovered_db.close().await?;
            Ok(())
        }
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    async fn finish_fixture_cut(store: Arc<dyn ObjectStore>, label: &str) -> Outcome<()> {
        let current = Admin::builder(PATH, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing cut manifest")?;
        let mut verified = recovery_tail::verify(store.clone(), PATH, &current).await?;
        if verified.files > 0 || verified.epoch < current.writer_epoch() {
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
                &current,
                &verified,
                0,
                drain_budget(verified.files, verified.continuation)?,
                &mut engine,
                None,
            )
            .await?;
            let recovered = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing subsequent recovery manifest")?;
            verified = recovery_tail::verify(store.clone(), PATH, &recovered).await?;
            assert_eq!(verified.files, 0);
            assert_eq!(verified.epoch, recovered.writer_epoch());
        }
        let db = open(store.clone()).await?;
        let before = input(&db).await?;
        let seq = db.snapshot()?.seq();
        let next = recovery_tail::tests::batches(66, "N")?
            .pop()
            .ok_or("missing next source transaction")?;
        let handle = db.write(next).await?;
        db.flush().await?;
        handle.await_durable().await?;
        let after = input(&db).await?;
        assert!(db.snapshot()?.seq() > seq);
        assert_ne!(before, after);
        db.close_with_options(CloseOptions { flush_type: None })
            .await?;
        let cold = open(store.clone()).await?;
        assert_eq!(input(&cold).await?, after);
        cold.close_with_options(CloseOptions { flush_type: None })
            .await?;
        eprintln!(
            "FIXTURE {label} subsequent seq={seq}->{} records={}->{} verified_files={} owner_epoch={}",
            seq + 1,
            before.len(),
            after.len(),
            verified.files,
            verified.epoch
        );
        Ok(())
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn captured_0181_mixed_68_process_loss_matrix() -> Outcome<()> {
        use std::{
            io::{BufRead, BufReader},
            process::{Command, Stdio},
            sync::mpsc,
            time::{Duration, SystemTime, UNIX_EPOCH},
        };

        if let Ok(root) = std::env::var("ROCKSTREAM_0181_CUT_ROOT") {
            let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(root)?);
            let prior = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing child fixture manifest")?;
            let verified = recovery_tail::verify(store.clone(), PATH, &prior).await?;
            let (plan, schemas) = crate::w1g_profile()?;
            let mut engine = Engine {
                sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
                filtered: None,
                schemas,
                counters: Default::default(),
            };
            drain(
                store,
                PATH,
                settings(),
                &prior,
                &verified,
                0,
                drain_budget(verified.files, verified.continuation)?,
                &mut engine,
                None,
            )
            .await?;
            return Err("child missed requested fault site".into());
        }

        const FIXTURE: &[u8] = include_bytes!("../../../../fixtures/slatedb-0181/mixed-68.json");
        assert_eq!(
            fixture_sha(FIXTURE),
            "f3b6e03de5bc381b13e8fde2510bf45795d504eaf925edc0c14cca331156e932"
        );
        let objects: Vec<(String, Vec<u8>)> = serde_json::from_slice(FIXTURE)?;
        for site in [
            "drain-before-replay",
            "drain-owner-before-flush",
            "drain-owner-after-flush",
        ] {
            let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let root = std::env::temp_dir().join(format!(
                "rockstream-issue887-{site}-{}-{suffix}",
                std::process::id()
            ));
            std::fs::create_dir_all(&root)?;
            let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
                &root,
            )?);
            for (key, bytes) in &objects {
                store.put(&key.clone().into(), bytes.clone().into()).await?;
            }
            let starting = store.list(None).try_collect::<Vec<_>>().await?;
            assert_eq!(starting.len(), objects.len());
            assert_eq!(
                starting.iter().map(|meta| meta.size).sum::<u64>(),
                objects
                    .iter()
                    .map(|(_, bytes)| bytes.len() as u64)
                    .sum::<u64>()
            );
            for (key, expected) in &objects {
                assert_eq!(
                    store
                        .get(&key.clone().into())
                        .await?
                        .bytes()
                        .await?
                        .as_ref(),
                    expected
                );
            }

            let mut child = Command::new(std::env::current_exe()?)
                .arg("--exact")
                .arg("native::recovery_drain::tests::captured_0181_mixed_68_process_loss_matrix")
                .arg("--nocapture")
                .env("ROCKSTREAM_0181_CUT_ROOT", &root)
                .env("ROCKSTREAM_NATIVE_FAULT", site)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()?;
            let stderr = child.stderr.take().ok_or("missing child stderr")?;
            let (sender, receiver) = mpsc::channel();
            let expected_marker = format!("HIT {site}");
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 {
                    if line.contains(&expected_marker) {
                        let _ = sender.send(line);
                        return;
                    }
                    line.clear();
                }
            });
            let marker = receiver.recv_timeout(Duration::from_secs(20));
            if marker.is_err() {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("child missed durable cut {site}").into());
            }
            child.kill()?;
            let status = child.wait()?;
            #[cfg(unix)]
            assert_eq!(
                std::os::unix::process::ExitStatusExt::signal(&status),
                Some(9),
                "cut did not use SIGKILL"
            );
            let manifest = Admin::builder(PATH, store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing post-loss manifest")?;
            let verified = recovery_tail::verify(store.clone(), PATH, &manifest).await?;
            let inventory = inventory(store.as_ref()).await?;
            eprintln!(
                "FIXTURE {site} manifest={} epoch={} l0={} suffix={} owner_epoch={} ownerless_fences={} objects={} bytes={} marker={}",
                manifest.id(),
                manifest.writer_epoch(),
                manifest.l0().len(),
                verified.files,
                verified.epoch,
                verified.ownerless_fences,
                inventory.objects,
                inventory.bytes,
                marker.unwrap().trim()
            );
            if site == "drain-owner-after-flush" {
                assert_eq!(verified.epoch, manifest.writer_epoch());
                assert_eq!(verified.continuation, recovery_tail::Continuation::High);
                assert_eq!(verified.ready_tail, 0);
            } else {
                assert!(verified.epoch < manifest.writer_epoch());
            }
            finish_fixture_cut(store, site).await?;
            std::fs::remove_dir_all(root)?;
        }
        Ok(())
    }
}
