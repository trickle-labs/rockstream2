//! MS-110. Every request, including compaction and close, passes through one ledger.
use super::{Outcome, recovery_dispatch::Charge};
use std::sync::{Arc, Mutex};

const MIB: u64 = 1 << 20;
const RECOVERY: Cost = Cost {
    objects: 96,
    bytes: 6 * MIB,
};
const ORDINARY: Cost = Cost {
    objects: 128,
    bytes: 6 * MIB,
};
const PRESSURE: Cost = Cost {
    objects: 256,
    bytes: 16 * MIB,
};
const STOP: Cost = Cost {
    objects: 768,
    bytes: 48 * MIB,
};

// INV-07. Strictly below pressure leaves the whole ordinary grant and four recoveries.
const HEADROOM: Cost = Cost {
    objects: ORDINARY.objects + 4 * RECOVERY.objects,
    bytes: ORDINARY.bytes + 4 * RECOVERY.bytes,
};
const _: () = assert!(
    PRESSURE.objects + HEADROOM.objects <= STOP.objects
        && PRESSURE.bytes + HEADROOM.bytes <= STOP.bytes
);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Cost {
    pub objects: usize,
    pub bytes: u64,
}

impl Cost {
    fn add(self, other: Self) -> Option<Self> {
        Some(Self {
            objects: self.objects.checked_add(other.objects)?,
            bytes: self.bytes.checked_add(other.bytes)?,
        })
    }

    fn sub(self, other: Self) -> Option<Self> {
        Some(Self {
            objects: self.objects.checked_sub(other.objects)?,
            bytes: self.bytes.checked_sub(other.bytes)?,
        })
    }

    pub fn pressure(self) -> bool {
        self.objects >= PRESSURE.objects || self.bytes >= PRESSURE.bytes
    }
}

#[derive(Debug)]
struct Pool {
    calls: usize,
    puts: Cost,
}

impl Pool {
    fn new(objects: usize, bytes: u64) -> Self {
        Self {
            calls: 1024,
            puts: Cost { objects, bytes },
        }
    }

    fn take(&mut self, cost: Cost) -> Option<()> {
        self.calls = self.calls.checked_sub(1)?;
        self.puts = self.puts.sub(cost)?;
        Some(())
    }
}

#[derive(Debug)]
enum Append {
    Closed,
    Fence(u64),
    Batch(u64),
}

#[derive(Debug)]
enum Phase {
    Preflight,
    Maintenance,
    Writer { remaining: u64 },
}

#[derive(Debug)]
struct Ledger {
    prefix: String,
    work: Pool,
    control: Pool,
    append: Append,
    attempts: u64,
    phase: Phase,
    dispatched: Cost,
    confirmed: Cost,
    work_denied: bool,
    control_denied: bool,
}

impl Ledger {
    fn deny(&mut self, control: bool) {
        self.work_denied = true;
        self.control_denied |= control;
    }

    fn charge(&mut self, control: bool, put: Option<(&str, u64)>) -> Option<()> {
        self.attempts = self.attempts.checked_add(1)?;
        let pool = if control {
            &mut self.control
        } else {
            &mut self.work
        };
        let Some((key, bytes)) = put else {
            return pool.take(Cost::default());
        };
        let key = key.strip_prefix(&self.prefix)?;
        let cost = Cost { objects: 1, bytes };
        match key.split_once('/')? {
            ("wal", name) if !control && bytes <= MIB => {
                // The two WAL attempts cannot be spent on concurrent metadata or retries.
                self.append = match self.append {
                    Append::Fence(id) if bytes == 0 && name == format!("{id:020}.sst") => {
                        Append::Batch(id.checked_add(1)?)
                    }
                    Append::Batch(id) if bytes != 0 && name == format!("{id:020}.sst") => {
                        Append::Closed
                    }
                    _ => return None,
                };
            }
            ("gc", "manifest.boundary" | "compactions.boundary") if control => pool.take(cost)?,
            ("manifest", _) if control => pool.take(cost)?,
            ("manifest" | "compactions" | "compacted", _) if !control => pool.take(cost)?,
            _ => return None,
        }
        self.dispatched = self.dispatched.add(cost)?;
        Some(())
    }
}

#[derive(Debug, Clone)]
pub(super) struct Budget {
    ledger: Arc<Mutex<Ledger>>,
    control: bool,
}

impl Budget {
    pub fn new(path: &str) -> Self {
        Self {
            ledger: Arc::new(Mutex::new(Ledger {
                prefix: format!("{path}/"),
                work: Pool::new(0, 0),
                control: Pool::new(0, 0),
                append: Append::Closed,
                attempts: 0,
                phase: Phase::Preflight,
                dispatched: Cost::default(),
                confirmed: Cost::default(),
                work_denied: false,
                control_denied: false,
            })),
            control: true,
        }
    }

    pub fn check(&self) -> Outcome<()> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        if ledger.work_denied {
            return Err("storage reserve exhausted".into());
        }
        Ok(())
    }

    pub fn activate(
        self,
        inventory: Cost,
        last: u64,
        maintenance: bool,
        remaining: u64,
    ) -> Outcome<Self> {
        // A maintenance-only drain must leave room for the subsequent writer.
        let reserve = if maintenance {
            RECOVERY.add(RECOVERY).ok_or("recovery reserve")?
        } else {
            RECOVERY
        };
        let bound = inventory.add(reserve).ok_or("recovery reserve")?;
        if bound.objects >= STOP.objects
            || bound.bytes >= STOP.bytes
            || remaining < u64::try_from(reserve.objects)?
        {
            return Err("recovery reserve".into());
        }
        {
            let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
            if ledger.work_denied || !self.control || !matches!(ledger.phase, Phase::Preflight) {
                return Err("invalid activation".into());
            }
            ledger.phase = if maintenance {
                Phase::Maintenance
            } else {
                ledger.append = Append::Fence(last.checked_add(1).ok_or("WAL overflow")?);
                Phase::Writer { remaining }
            };
            ledger.work = Pool::new(86, 4 * MIB);
            ledger.control = Pool::new(8, MIB);
        }
        Ok(Self {
            control: false,
            ..self
        })
    }

    // Snapshot BEFORE starting LIST. Concurrent PUTs can appear in both terms,
    // but can never fall between them. Aborted and ambiguous PUTs stay charged.
    pub fn before_list(&self) -> Outcome<Cost> {
        Ok(self
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .confirmed)
    }

    pub fn refresh(&self, before: Cost, inventory: Cost, next: Option<u64>) -> Outcome<()> {
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let effective = ledger
            .dispatched
            .sub(before)
            .and_then(|debt| inventory.add(debt))
            .ok_or("storage accounting")?;
        let Phase::Writer { remaining } = ledger.phase else {
            return Err("invalid refresh".into());
        };
        // Confirmation and GC release bytes, but never replenish successor IDs.
        let needed = ledger
            .dispatched
            .objects
            .checked_add(HEADROOM.objects)
            .ok_or("successor reserve")?;
        if self.control
            || ledger.work_denied
            || effective.pressure()
            || remaining < u64::try_from(needed)?
        {
            return Err("storage pressure".into());
        }
        // Replace the remaining grant atomically; no task owns a private copy.
        ledger.work = Pool::new(119, 4 * MIB);
        ledger.control = Pool::new(8, MIB);
        ledger.append = next.map_or(Append::Closed, Append::Batch);
        Ok(())
    }
}

impl Charge for Budget {
    fn charge(&self, put: Option<(&str, u64)>) -> bool {
        let Ok(mut ledger) = self.ledger.lock() else {
            return false;
        };
        if ledger.control_denied || (!self.control && ledger.work_denied) {
            return false;
        }
        if ledger.charge(self.control, put).is_none() {
            ledger.deny(self.control);
            return false;
        }
        true
    }

    fn deny(&self) {
        if let Ok(mut ledger) = self.ledger.lock() {
            ledger.deny(self.control);
        }
    }

    fn confirmed(&self, bytes: u64) {
        if let Ok(mut ledger) = self.ledger.lock() {
            if let Some(total) = ledger.confirmed.add(Cost { objects: 1, bytes }) {
                ledger.confirmed = total;
            } else {
                ledger.deny(self.control);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "ms110-v1/bucket";
    const META: &str = "ms110-v1/bucket/manifest/00000000000000000001.manifest";
    const FENCE: &str = "ms110-v1/bucket/wal/00000000000000000065.sst";
    const OWNER: &str = "ms110-v1/bucket/wal/00000000000000000066.sst";

    #[test]
    fn pressure_is_not_recovery_exhaustion() {
        for (objects, bytes, ok) in [
            (256, 16 * MIB, true),
            (511, 32 * MIB - 1, true),
            (671, 42 * MIB - 1, true),
            (672, 0, false),
            (0, 42 * MIB, false),
            (usize::MAX, 0, false),
            (0, u64::MAX, false),
        ] {
            let b = Budget::new(PATH);
            let cost = Cost { objects, bytes };
            assert!(cost.pressure());
            assert_eq!(b.clone().activate(cost, 64, false, 96).is_ok(), ok);
            assert!(b.refresh(Cost::default(), cost, Some(1)).is_err());
        }
    }

    #[test]
    fn shutdown_and_gc_cannot_spend_the_wal_reserve() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX)
            .unwrap();
        assert!(
            control
                .clone()
                .activate(Cost::default(), 64, false, u64::MAX)
                .is_err()
        );
        for _ in 0..86 {
            assert!(writer.charge(Some((META, 1))));
        }
        for _ in 0..8 {
            assert!(control.charge(Some((META, 1))));
        }
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB))));
        assert!(!writer.charge(Some((OWNER, 1))));
        assert!(writer.check().is_err());
        assert!(control.charge(None));
    }

    #[test]
    fn debt_is_held_across_list_and_failed_delete() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX)
            .unwrap();
        let before = writer.before_list().unwrap();
        assert!(writer.charge(Some((META, 100))));
        writer.confirmed(100);
        let almost = Cost {
            objects: 255,
            bytes: 0,
        };
        assert!(writer.refresh(before, almost, None).is_err());
        let before = writer.before_list().unwrap();
        assert!(writer.refresh(before, almost, None).is_ok());
        assert!(writer.charge(Some((META, 100))));
        assert!(control.charge(None));
        assert!(
            writer
                .refresh(writer.before_list().unwrap(), almost, None)
                .is_err()
        );
        assert!(
            writer
                .refresh(
                    before,
                    Cost {
                        objects: 1,
                        bytes: 16 * MIB - 100
                    },
                    None
                )
                .is_err()
        );
    }

    #[test]
    fn maintenance_leaves_a_writer_grant_and_cannot_append_or_refresh() {
        let activate = |objects, bytes, remaining| {
            Budget::new(PATH).activate(Cost { objects, bytes }, 64, true, remaining)
        };
        assert!(activate(576, 0, 192).is_err());
        assert!(activate(0, 36 * MIB, 192).is_err());
        assert!(activate(0, 0, 191).is_err());
        assert!(activate(575, 36 * MIB - 1, 192).is_ok());
        let maintenance = activate(0, 0, u64::MAX).unwrap();
        assert!(maintenance.charge(Some((META, 1))));
        for next in [None, Some(65)] {
            assert!(
                maintenance
                    .refresh(Cost::default(), Cost::default(), next)
                    .is_err()
            );
        }
        assert!(!maintenance.charge(Some((FENCE, 0))));
        assert!(maintenance.check().is_err());
    }

    #[test]
    fn confirmed_writes_never_restore_id_headroom() {
        let empty = Cost::default();
        let activate = |remaining| Budget::new(PATH).activate(empty, 64, false, remaining);
        assert!(activate(95).is_err());
        for remaining in [512, 513] {
            let writer = activate(remaining).unwrap();
            assert!(writer.charge(Some((META, 1))));
            writer.confirmed(1);
            let before = writer.before_list().unwrap();
            assert_eq!(
                writer.refresh(before, empty, None).is_ok(),
                remaining == 513
            );
        }
    }

    #[test]
    fn work_denial_preserves_the_control_reserve_but_both_latches_stop_authority() {
        let empty = Cost::default();
        for ordinary in [false, true] {
            let control = Budget::new(PATH);
            let work = control.clone().activate(empty, 64, false, 512).unwrap();
            if ordinary {
                work.refresh(empty, empty, None).unwrap();
            }
            for _ in 0..1024 {
                assert!(work.charge(None));
            }
            assert!(!work.charge(None));
            assert!(control.check().is_err());
            assert!(work.refresh(empty, empty, Some(65)).is_err());
            for _ in 0..8 {
                assert!(control.charge(Some((META, MIB / 8))));
            }
            assert!(!control.charge(Some((META, 1))));
            assert!(!control.charge(None));
        }
        let control = Budget::new(PATH);
        let work = control.clone().activate(empty, 64, false, 512).unwrap();
        control.deny();
        assert!(work.check().is_err());
        assert!(!work.charge(None));
    }

    #[test]
    fn one_byte_or_object_over_stops_only_the_exhausted_work_grant() {
        let empty = Cost::default();
        for (ordinary, objects) in [(false, 86), (true, 119)] {
            for (count, size) in [(objects, 1), (4, MIB)] {
                let control = Budget::new(PATH);
                let work = control.clone().activate(empty, 64, false, 512).unwrap();
                if ordinary {
                    work.refresh(empty, empty, None).unwrap();
                }
                for _ in 0..count {
                    assert!(work.charge(Some((META, size))));
                }
                assert!(!work.charge(Some((META, 1))));
                assert!(control.charge(Some((META, MIB))));
                assert!(!control.charge(Some((META, 1))));
            }
        }
    }

    #[test]
    fn ordinary_then_four_interrupted_recoveries_fit_without_deletes() {
        let mut inventory = Cost {
            objects: 255,
            bytes: 16 * MIB - 1,
        };
        let mut remaining = 512;
        let mut last = 52;
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        for episode in 0..=4 {
            let control = Budget::new(PATH);
            let writer = control
                .clone()
                .activate(inventory, last, false, remaining)
                .unwrap();
            let (count, work) = if episode == 0 {
                writer
                    .refresh(Cost::default(), inventory, Some(last + 1))
                    .unwrap();
                (128, 119)
            } else {
                last += 1;
                assert!(writer.charge(Some((&wal(last), 0))));
                (96, 86)
            };
            for i in 0..work {
                let bytes = match i {
                    0..=2 => MIB,
                    3 => MIB - (work - 4),
                    _ => 1,
                };
                assert!(writer.charge(Some((META, bytes))));
            }
            for _ in 0..8 {
                assert!(control.charge(Some((META, MIB / 8))));
            }
            last += 1;
            assert!(writer.charge(Some((&wal(last), MIB))));
            writer.check().unwrap();
            let spent = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(
                spent,
                Cost {
                    objects: count,
                    bytes: 6 * MIB
                }
            );
            inventory = inventory.add(spent).unwrap();
            remaining -= u64::try_from(count).unwrap();
            assert!(!writer.charge(Some((META, 1))));
        }
        assert_eq!(
            inventory,
            Cost {
                objects: 767,
                bytes: 46 * MIB - 1
            }
        );
        assert_eq!(remaining, 0);
        assert!(
            Budget::new(PATH)
                .activate(inventory, last, false, u64::MAX)
                .is_err()
        );
    }

    #[test]
    fn exactly_one_fence_can_win() {
        let writer = Budget::new(PATH)
            .activate(Cost::default(), 64, false, u64::MAX)
            .unwrap();
        std::thread::scope(|scope| {
            let calls: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| writer.charge(Some((FENCE, 0)))))
                .collect();
            assert_eq!(
                calls
                    .into_iter()
                    .map(|t| t.join().unwrap())
                    .filter(|&v| v)
                    .count(),
                1
            );
        });
        assert!(writer.check().is_err());
    }
}
