//! INV-01/07. Under supervisor exclusion a full L0 can still be owned by a
//! dead worker. Let its heartbeat expire before claiming a writer epoch.
use super::{ONLINE_L0, ObjectStore, Outcome, writer_settings};
use crate::native::{NativeFormat, counters::Counters, recovery_budget::MS147_STOP, subscription};
use futures_util::TryStreamExt;
use object_store::ObjectMeta;
use slatedb::compactor::CompactionStatus;
use slatedb_common::clock::{DefaultSystemClock, SystemClock};
use std::{sync::Arc, time::Duration};

const MAX_OBJECTS: usize = MS147_STOP.objects;
pub(super) const CAPTURE_WORK: usize = MAX_OBJECTS * 1024;
const RECHECK_WORK: usize = (64 << 20) - CAPTURE_WORK;
const IDENTITY_BYTES: usize = 4 << 20;

// Retain the initial LIST only on stock MS147 recovery. Keys have already
// passed inventory's path checks. Limit variable-length identity data to
// one aggregate allowance across all pages.
pub(super) struct Snapshot {
    entries: Vec<ObjectMeta>,
    remaining: Option<usize>,
}

impl Snapshot {
    pub(super) fn for_open(format: NativeFormat, fresh: bool, drain: bool) -> Option<Self> {
        (format == NativeFormat::Ms147 && !fresh && !drain).then(|| Self {
            entries: Vec::with_capacity(MAX_OBJECTS),
            remaining: Some(IDENTITY_BYTES),
        })
    }

    pub(super) fn record(&mut self, entry: ObjectMeta) {
        // A short snapshot matters only if this command actually sleeps.
        // Preserve the original refusal, cleanup and immediate-open paths.
        let key = entry.location.as_ref().len();
        self.remaining = self
            .remaining
            .filter(|_| key <= 128)
            .and_then(|n| n.checked_sub(key))
            .and_then(|n| n.checked_sub(entry.e_tag.as_ref().map_or(0, String::capacity)))
            .and_then(|n| n.checked_sub(entry.version.as_ref().map_or(0, String::capacity)));
        if self.remaining.is_some() {
            self.entries.push(entry);
        }
    }

    pub(super) fn running(
        self,
        l0: usize,
        status: CompactionStatus,
        heartbeat_ms: Option<u64>,
    ) -> Option<Worker> {
        if l0 < ONLINE_L0 || status != CompactionStatus::Running {
            return None;
        }
        Some(Worker {
            snapshot: self,
            heartbeat_ms: heartbeat_ms?,
        })
    }

    async fn recheck(self, store: &dyn ObjectStore) -> Outcome<()> {
        // Bound comparison and movement independently of sort internals.
        let mut index: Vec<&ObjectMeta> = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            match index.binary_search_by(|e| e.location.cmp(&entry.location)) {
                Ok(_) => return Err("duplicate recovery inventory".into()),
                Err(i) => index.insert(i, entry),
            }
        }
        let mut seen = [false; MAX_OBJECTS];
        let mut list = store.list(None);
        while let Some(entry) = list.try_next().await? {
            let i = index
                .binary_search_by(|e| e.location.cmp(&entry.location))
                .map_err(|_| "changed recovery inventory")?;
            if std::mem::replace(&mut seen[i], true) || *index[i] != entry {
                return Err("changed recovery inventory".into());
            }
        }
        if seen[..self.entries.len()].contains(&false) {
            return Err("incomplete recovery inventory".into());
        }
        Ok(())
    }
}

// SlateDB 0.18.1 reclaims only at age > timeout. A small forward offset
// of the prior writer's clock adds to the wait. Never sleep unboundedly
// on a corrupt future timestamp or treat a missing worker as recent.
fn residual(now_ms: u64, heartbeat_ms: u64, timeout: Duration) -> Outcome<Duration> {
    let deadline = heartbeat_ms
        .checked_add(u64::try_from(timeout.as_millis())?)
        .and_then(|n| n.checked_add(1))
        .ok_or("heartbeat deadline overflow")?;
    Ok(Duration::from_millis(deadline.saturating_sub(now_ms)))
}

pub(super) struct Worker {
    heartbeat_ms: u64,
    snapshot: Snapshot,
}

// The identity comparison is additional to verification. The physical
// control ledger separately charges every LIST page and transport attempt.
// See docs/planning/ms148.md for the 2,560-object computation.
fn fund_recheck(counters: &mut Counters) -> Outcome<()> {
    counters.charge_read_work(RECHECK_WORK)?;
    counters.check_ms147_continuation(false)?;
    Ok(())
}

impl Worker {
    pub(super) async fn wait(
        self,
        path: &str,
        store: &dyn ObjectStore,
        counters: &mut Counters,
        opened: tokio::time::Instant,
    ) -> Outcome<Arc<DefaultSystemClock>> {
        let timeout = writer_settings(true, path)
            .compactor_options
            .ok_or("missing online compactor")?
            .worker_heartbeat_timeout;
        // The DB builder propagates this clock to the embedded compactor.
        // Subscription time independently checks the supervisor's time basis.
        subscription::now()?;
        let clock = Arc::new(DefaultSystemClock::new());
        let remaining = || {
            residual(
                u64::try_from(clock.now().timestamp_millis())?,
                self.heartbeat_ms,
                timeout,
            )
        };
        let delay = remaining()?;
        if !delay.is_zero() {
            self.snapshot
                .remaining
                .ok_or("inventory identity reserve")?;
            if delay >= crate::native::STAGE_TIMEOUT.saturating_sub(opened.elapsed()) {
                return Err("heartbeat outside open deadline".into());
            }
            fund_recheck(counters)?;
            clock.sleep(delay).await;
            self.snapshot.recheck(store).await?;
            subscription::now()?;
            if !remaining()?.is_zero() {
                return Err("heartbeat not expired".into());
            }
        }
        // Tokio can poll the inner future after a late wake. Avoid entering
        // the writer builder if the open stage is already over.
        if opened.elapsed() >= crate::native::STAGE_TIMEOUT {
            return Err("Authority::open deadline".into());
        }
        Ok(clock)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CompactionStatus::{Running, Scheduled};
    use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
    const PATH: &str = "ms147-v1/test";

    fn snapshot() -> Snapshot {
        Snapshot::for_open(NativeFormat::Ms147, false, false).unwrap()
    }

    fn metered() -> Outcome<Counters> {
        let mut c = Counters::with_work_budget(2_000_000_000);
        c.begin_work();
        c.charge_work(339_269_010)?;
        c.protect_ms147_recovery()?;
        assert_eq!(CAPTURE_WORK, 2_560 * 1024);
        c.charge_read_work(CAPTURE_WORK)?;
        Ok(c)
    }

    #[test]
    fn inherited_comparison_holds_restore_once() -> Outcome<()> {
        let restore = 425_588_092;
        for short in [0, 1] {
            let mut counters = metered()?;
            counters.charge_work(1_449_957_144 - (64 << 20) - restore + short)?;
            assert_eq!(fund_recheck(&mut counters).is_ok(), short == 0);
            assert_eq!(counters.work_limit(), restore - short);
            assert_eq!(counters.charge_work(restore).is_ok(), short == 0);
        }
        Ok(())
    }

    #[test]
    fn inherited_scope_and_strict_heartbeat() -> Outcome<()> {
        for format in [NativeFormat::Legacy, NativeFormat::Ms146] {
            assert!(Snapshot::for_open(format, false, false).is_none());
        }
        assert!(Snapshot::for_open(NativeFormat::Ms147, true, false).is_none());
        assert!(Snapshot::for_open(NativeFormat::Ms147, false, true).is_none());
        assert!(snapshot().running(3, Running, Some(1)).is_none());
        assert!(snapshot().running(4, Scheduled, Some(1)).is_none());
        assert!(snapshot().running(4, Running, None).is_none());
        assert!(snapshot().running(4, Running, Some(1)).is_some());
        let timeout = writer_settings(true, PATH)
            .compactor_options
            .unwrap()
            .worker_heartbeat_timeout;
        for (now, wait) in [
            (900, 8101),
            (1000, 8001),
            (8999, 2),
            (9000, 1),
            (9001, 0),
            (9500, 0),
        ] {
            assert_eq!(residual(now, 1000, timeout)?, Duration::from_millis(wait));
        }
        assert!(residual(0, u64::MAX, timeout).is_err());
        assert!(residual(0, 0, Duration::MAX).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn inherited_metadata_bound_and_identity() -> Outcome<()> {
        let store = InMemory::new();
        let key = Path::from("ms147-v1/test/gc/manifest.boundary");
        store.put(&key, vec![1u8].into()).await?;
        let meta = store.list(None).try_next().await?.unwrap();
        for field in 0..5 {
            let mut prior = meta.clone();
            match field {
                0 => prior.location = Path::from("ms147-v1/test/gc/compactions.boundary"),
                1 => prior.last_modified = std::time::UNIX_EPOCH.into(),
                2 => prior.size += 1,
                3 => prior.e_tag = Some("other".into()),
                _ => prior.version = Some("version".into()),
            }
            let mut observed = snapshot();
            observed.record(prior);
            assert!(observed.recheck(&store).await.is_err());
        }
        let mut observed = snapshot();
        observed.record(meta.clone());
        observed.record(meta.clone());
        assert!(observed.recheck(&store).await.is_err());
        let mut observed = snapshot();
        observed.record(meta.clone());
        observed.recheck(&store).await?;
        for extra in [0, 1] {
            let mut observed = snapshot();
            for id in 1..=4 {
                let mut entry = meta.clone();
                entry.location = Path::from(format!("{PATH}/wal/{id:020}.sst"));
                let key = entry.location.as_ref().len();
                entry.e_tag = Some(String::with_capacity((1 << 20) - key));
                entry.version = Some(String::with_capacity(if id == 4 { extra } else { 0 }));
                observed.record(entry);
            }
            assert_eq!(observed.remaining, (extra == 0).then_some(0));
            assert_eq!(observed.entries.len(), 4 - extra);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn inherited_aged_skips_uncapturable_inventory() -> Outcome<()> {
        let store = InMemory::new();
        let mut counters = metered()?;
        let before = counters.work_limit();
        let mut captured = snapshot();
        captured.remaining = None;
        let start = tokio::time::Instant::now();
        captured
            .running(4, Running, Some(0))
            .unwrap()
            .wait(PATH, &store, &mut counters, start)
            .await?;
        assert!(start.elapsed().is_zero());
        assert_eq!(counters.work_limit(), before);
        let now = u64::try_from(DefaultSystemClock::new().now().timestamp_millis())?;
        for heartbeat in [now + 5000, u64::MAX] {
            assert!(
                snapshot()
                    .running(4, Running, Some(heartbeat))
                    .unwrap()
                    .wait(PATH, &store, &mut counters, start)
                    .await
                    .is_err()
            );
        }
        assert!(start.elapsed().is_zero());
        assert_eq!(counters.work_limit(), before);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn inherited_stage_includes_preparation_and_recheck() -> Outcome<()> {
        let store = InMemory::new();
        let opened = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_millis(11_999)).await;
        for late in [false, true] {
            let result = snapshot()
                .running(4, Running, Some(0))
                .unwrap()
                .wait(PATH, &store, &mut metered()?, opened)
                .await;
            assert_eq!(result.is_err(), late);
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        Ok(())
    }

    #[tokio::test]
    async fn inherited_full_inventory_in_reverse_order() -> Outcome<()> {
        let store = InMemory::new();
        let path = format!("ms147-v1/{}", "a".repeat(63));
        let key = |id| Path::from(format!("{path}/compactions/{id:020}.compactions"));
        let mut observed = snapshot();
        for id in (1..=2_559).rev() {
            let key = key(id);
            assert_eq!(key.as_ref().len(), 117);
            store.put(&key, vec![1u8].into()).await?;
            let entry = store.head(&key).await?;
            observed.record(entry);
        }
        assert_eq!(observed.entries.len(), 2_559);
        assert!(observed.remaining.is_some());
        observed.recheck(&store).await?;
        store.put(&key(2_560), vec![1u8].into()).await?;
        let mut captured = snapshot();
        let result =
            super::super::inventory_with_snapshot(&store, &path, Some(&mut captured)).await;
        assert!(matches!(result, Err(e) if e.to_string() == "recovery reserve"));
        assert_eq!(captured.entries.len(), 2_559);
        Ok(())
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    #[tokio::test(start_paused = true)]
    async fn inherited_recheck_cannot_renew_or_bypass_control() -> Outcome<()> {
        use crate::native::{
            recovery_budget::Budget,
            recovery_dispatch::{self, Charge, MEMORY},
        };
        MEMORY
            .scope(Arc::new(InMemory::new()), async {
                for calls in [4095, 4096] {
                    let budget = Budget::new(PATH);
                    for _ in 0..calls {
                        assert!(budget.charge(None));
                    }
                    let store = recovery_dispatch::store(0, "test", Arc::new(budget.clone()))?;
                    let now = u64::try_from(DefaultSystemClock::new().now().timestamp_millis())?;
                    let result = snapshot()
                        .running(4, Running, Some(now))
                        .unwrap()
                        .wait(
                            PATH,
                            store.as_ref(),
                            &mut metered()?,
                            tokio::time::Instant::now(),
                        )
                        .await;
                    assert_eq!(result.is_ok(), calls == 4095);
                    assert_eq!(budget.check().is_ok(), calls == 4095);
                    assert!(!budget.charge(None));
                }
                Ok(())
            })
            .await
    }
}
