//! MS-110. Every request, including compaction and close, passes through one ledger.
use super::{Outcome, recovery_dispatch::Charge};
use std::sync::{Arc, Mutex, MutexGuard};

const MIB: u64 = 1 << 20;
const RECOVERY: Cost = Cost {
    objects: 64,
    bytes: 4 * MIB,
};
const ORDINARY: Cost = Cost {
    objects: 120,
    bytes: 5 * MIB,
};
const CLEANUP: Cost = Cost {
    objects: 4,
    bytes: MIB / 2,
};
const CLEANUP_RESERVE: Cost = Cost {
    objects: 2 * CLEANUP.objects,
    bytes: 2 * CLEANUP.bytes,
};
const PRESSURE: Cost = Cost {
    objects: 256,
    bytes: 16 * MIB,
};
const STOP: Cost = Cost {
    objects: 768,
    bytes: 48 * MIB,
};

// INV-07. Strictly below pressure leaves the ordinary work, six recoveries and two cleanup attempts.
const HEADROOM: Cost = Cost {
    objects: ORDINARY.objects + 6 * RECOVERY.objects + CLEANUP_RESERVE.objects,
    bytes: ORDINARY.bytes + 6 * RECOVERY.bytes + CLEANUP_RESERVE.bytes,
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

    fn fits(self, reserve: Cost, remaining: u64) -> bool {
        u64::try_from(reserve.objects).is_ok_and(|n| n <= remaining)
            && self
                .add(reserve)
                .is_some_and(|bound| bound.objects < STOP.objects && bound.bytes < STOP.bytes)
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
    Batch { id: u64, max_bytes: u64 },
}

#[derive(Debug)]
enum Phase {
    Preflight,
    Cleanup,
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
                        Append::Batch {
                            id: id.checked_add(1)?,
                            max_bytes: MIB / 2,
                        }
                    }
                    Append::Batch { id, max_bytes }
                        if bytes != 0 && bytes <= max_bytes && name == format!("{id:020}.sst") =>
                    {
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

    pub fn credits(inventory: Cost, remaining: u64) -> usize {
        let mut reserve = CLEANUP_RESERVE;
        for count in 0..6 {
            let Some(next) = reserve.add(RECOVERY) else {
                return count;
            };
            if !inventory.fits(next, remaining) {
                return count;
            }
            reserve = next;
        }
        6
    }

    fn preflight(&self) -> Outcome<MutexGuard<'_, Ledger>> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        if ledger.work_denied || !self.control || !matches!(ledger.phase, Phase::Preflight) {
            return Err("invalid activation".into());
        }
        Ok(ledger)
    }

    pub fn cleanup(&self, inventory: Cost, remaining: u64) -> Outcome<()> {
        if !inventory.fits(CLEANUP, remaining) {
            return Err("recovery reserve".into());
        }
        let mut ledger = self.preflight()?;
        ledger.phase = Phase::Cleanup;
        ledger.control = Pool::new(CLEANUP.objects, CLEANUP.bytes);
        Ok(())
    }

    pub fn activate(
        self,
        inventory: Cost,
        last: u64,
        maintenance: bool,
        remaining: u64,
        files: usize,
        terminal: bool,
    ) -> Outcome<Self> {
        // A stock open above 64 can cross the drain threshold even on its last attempt.
        let required = match (files, maintenance, terminal) {
            (0..=66, false, false) => 4,
            (0..=64, false, true) => 1,
            (65..=66, false, true) | (67..=68, true, false) => 3,
            (67..=68, true, true) => 2,
            _ => return Err("invalid recovery suffix".into()),
        };
        if Self::credits(inventory, remaining) < required {
            return Err("recovery reserve".into());
        }
        {
            let mut ledger = self.preflight()?;
            ledger.phase = if maintenance {
                Phase::Maintenance
            } else {
                ledger.append = Append::Fence(last.checked_add(1).ok_or("WAL overflow")?);
                Phase::Writer { remaining }
            };
            ledger.work = Pool::new(54, 3 * MIB);
            ledger.control = Pool::new(8, MIB / 2);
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
        ledger.work = Pool::new(111, 3 * MIB);
        ledger.control = Pool::new(8, MIB);
        ledger.append = next.map_or(Append::Closed, |id| Append::Batch { id, max_bytes: MIB });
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
    fn reject_66_files_without_room_to_repeat_drain() {
        let inventory = Cost {
            objects: 575,
            bytes: 0,
        };
        assert_eq!(Budget::credits(inventory, u64::MAX), 2);
        for terminal in [false, true] {
            assert!(
                Budget::new(PATH)
                    .activate(inventory, 66, false, u64::MAX, 66, terminal)
                    .is_err()
            );
        }
    }

    #[test]
    fn exact_credits_use_the_tightest_resource() {
        for k in 1..=6 {
            let ids = 8 + 64 * u64::try_from(k).unwrap();
            let exact = Cost {
                objects: 767 - (8 + 64 * k),
                bytes: (47 - 4 * u64::try_from(k).unwrap()) * MIB - 1,
            };
            assert_eq!(Budget::credits(exact, ids), k);
            assert_eq!(Budget::credits(exact, ids - 1), k - 1);
            assert_eq!(
                Budget::credits(
                    Cost {
                        objects: exact.objects + 1,
                        ..exact
                    },
                    ids
                ),
                k - 1
            );
            assert_eq!(
                Budget::credits(
                    Cost {
                        bytes: exact.bytes + 1,
                        ..exact
                    },
                    ids
                ),
                k - 1
            );
        }
        assert_eq!(Budget::credits(Cost::default(), u64::MAX), 6);
        assert_eq!(
            Budget::credits(
                Cost {
                    objects: usize::MAX,
                    bytes: 0
                },
                u64::MAX
            ),
            0
        );
        assert_eq!(
            Budget::credits(
                Cost {
                    objects: 0,
                    bytes: u64::MAX
                },
                u64::MAX
            ),
            0
        );
    }

    #[test]
    fn suffix_and_supervision_select_minimum_credits() {
        for files in (0..=69).chain([usize::MAX]) {
            for terminal in [false, true] {
                for maintenance in [false, true] {
                    let activate = |remaining| {
                        Budget::new(PATH).activate(
                            Cost::default(),
                            68,
                            maintenance,
                            remaining,
                            files,
                            terminal,
                        )
                    };
                    if files > 68 || maintenance != (files > 66) {
                        assert!(activate(u64::MAX).is_err());
                        continue;
                    }
                    let minimum = if maintenance {
                        if terminal { 136 } else { 200 }
                    } else if !terminal {
                        264
                    } else if files <= 64 {
                        72
                    } else {
                        200
                    };
                    assert!(activate(minimum).is_ok());
                    assert!(activate(minimum - 1).is_err());
                }
            }
        }
    }

    #[test]
    fn shutdown_and_gc_cannot_spend_the_wal_reserve() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
            .unwrap();
        assert!(
            control
                .clone()
                .activate(Cost::default(), 64, false, u64::MAX, 64, false)
                .is_err()
        );
        for _ in 0..54 {
            assert!(writer.charge(Some((META, 1))));
        }
        for _ in 0..8 {
            assert!(control.charge(Some((META, 1))));
        }
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        assert!(!writer.charge(Some((OWNER, 1))));
        assert!(writer.check().is_err());
        assert!(control.charge(None));
    }

    #[test]
    fn debt_is_held_across_list_and_failed_delete() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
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
        let maintenance = Budget::new(PATH)
            .activate(Cost::default(), 68, true, u64::MAX, 68, false)
            .unwrap();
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
        let activate =
            |remaining| Budget::new(PATH).activate(empty, 64, false, remaining, 64, false);
        assert!(activate(263).is_err());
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
        for (ordinary, limit) in [(false, MIB / 2), (true, MIB)] {
            let control = Budget::new(PATH);
            let work = control
                .clone()
                .activate(empty, 64, false, 512, 64, false)
                .unwrap();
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
                assert!(control.charge(Some((META, limit / 8))));
            }
            assert!(!control.charge(Some((META, 1))));
            assert!(!control.charge(None));
        }
        let control = Budget::new(PATH);
        let work = control
            .clone()
            .activate(empty, 64, false, 512, 64, false)
            .unwrap();
        control.deny();
        assert!(work.check().is_err());
        assert!(!work.charge(None));
    }

    #[test]
    fn one_byte_or_object_over_stops_only_the_exhausted_work_grant() {
        let empty = Cost::default();
        for (ordinary, objects, work_mib, limit) in [(false, 54, 3, MIB / 2), (true, 111, 3, MIB)] {
            for (count, size) in [(objects, 1), (work_mib, MIB)] {
                let control = Budget::new(PATH);
                let work = control
                    .clone()
                    .activate(empty, 64, false, 512, 64, false)
                    .unwrap();
                if ordinary {
                    work.refresh(empty, empty, None).unwrap();
                }
                for _ in 0..count {
                    assert!(work.charge(Some((META, size))));
                }
                assert!(!work.charge(Some((META, 1))));
                assert!(control.charge(Some((META, limit))));
                assert!(!control.charge(Some((META, 1))));
            }
        }
    }

    #[test]
    fn owner_wal_cannot_spend_the_ordinary_allowance() {
        let writer = Budget::new(PATH)
            .activate(Cost::default(), 64, false, 392, 64, false)
            .unwrap();
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(!writer.charge(Some((OWNER, MIB / 2 + 1))));
    }

    // Fill both metadata pools, leaving only the separately reserved WAL slots.
    fn spend_metadata(writer: &Budget, control: &Budget, ordinary: bool) {
        let (work, bytes, reserved) = if ordinary {
            (111, 3 * MIB, MIB)
        } else {
            (54, 3 * MIB, MIB / 2)
        };
        for i in 0..work {
            let n = if i == 0 {
                bytes - (work - 1) * 24576
            } else {
                24576
            };
            assert!(writer.charge(Some((META, n))));
        }
        for _ in 0..8 {
            assert!(control.charge(Some((META, reserved / 8))));
        }
    }

    #[test]
    fn interrupted_stock_spends_at_most_one_credit_even_if_the_watermark_moves() {
        let inventory = Cost {
            objects: 503,
            bytes: 31 * MIB - 1,
        };
        for start in 0..=64 {
            for appended in 0..=2 {
                let control = Budget::new(PATH);
                let writer = control
                    .clone()
                    .activate(inventory, 64, false, 264, start, false)
                    .unwrap();
                spend_metadata(&writer, &control, false);
                if appended >= 1 {
                    assert!(writer.charge(Some((FENCE, 0))));
                }
                if appended == 2 {
                    assert!(writer.charge(Some((OWNER, MIB / 2))));
                }
                let spent = writer.ledger.lock().unwrap().dispatched;
                assert_eq!(spent.objects, 62 + appended);
                let after = inventory.add(spent).unwrap();
                let ids = 264 - u64::try_from(spent.objects).unwrap();
                assert_eq!(Budget::credits(after, ids), 3);
                for files in [start + appended, start / 2] {
                    let retry = |terminal| {
                        Budget::new(PATH).activate(
                            after,
                            64 + u64::try_from(appended).unwrap(),
                            false,
                            ids,
                            files,
                            terminal,
                        )
                    };
                    assert!(retry(false).is_err());
                    assert!(retry(true).is_ok());
                }
            }
        }
    }

    #[test]
    fn terminal_stock_requires_a_full_refresh_before_ordinary_work() {
        let empty = Cost::default();
        let high = Cost {
            objects: 695,
            bytes: 0,
        };
        for ids in [72, 511, 512] {
            let writer = Budget::new(PATH)
                .activate(high, 64, false, ids, 64, true)
                .unwrap();
            assert!(writer.refresh(empty, high, Some(65)).is_err());
            assert_eq!(writer.refresh(empty, empty, Some(65)).is_ok(), ids == 512);
        }
    }

    #[test]
    fn interrupted_fences_and_drain_leave_room_to_reopen_without_deletes() {
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        for schedule in [
            &[64, 65, 67, 67, 0, 2][..],
            &[64, 66, 67, 67, 0, 2],
            &[64, 66, 68, 68, 0, 2],
            &[64, 65, 66, 67, 67, 0, 2],
            &[64, 65, 66, 68, 68, 0, 2],
            // Two manifest-only interruptions leave exactly three credits at 65 or 66.
            &[64, 64, 64, 65, 67, 0, 2],
            &[64, 64, 64, 66, 68, 0, 2],
        ] {
            let almost = Cost {
                objects: 255,
                bytes: 16 * MIB - 1,
            };
            let control = Budget::new(PATH);
            let writer = control
                .clone()
                .activate(almost, 63, false, 512, 63, false)
                .unwrap();
            writer.refresh(Cost::default(), almost, Some(64)).unwrap();
            spend_metadata(&writer, &control, true);
            assert!(writer.charge(Some((&wal(64), MIB))));
            let spent = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(
                spent,
                Cost {
                    objects: 120,
                    bytes: 5 * MIB
                }
            );
            let mut inventory = almost.add(spent).unwrap();
            let mut remaining = 392;
            let mut last = 64;
            for (step, pair) in schedule.windows(2).enumerate() {
                let credits = 6 - step;
                assert_eq!(Budget::credits(inventory, remaining), credits);
                let (files, next) = (pair[0], pair[1]);
                let maintenance = files > 66;
                let control = Budget::new(PATH);
                let work = control
                    .clone()
                    .activate(
                        inventory,
                        last,
                        maintenance,
                        remaining,
                        files,
                        credits < if maintenance { 3 } else { 4 },
                    )
                    .unwrap();
                spend_metadata(&work, &control, false);
                let mut expected = Cost {
                    objects: 62,
                    bytes: 3 * MIB + MIB / 2,
                };
                if !maintenance && next != files {
                    last += 1;
                    assert!(work.charge(Some((&wal(last), 0))));
                    expected.objects += 1;
                    if next == files + 2 {
                        last += 1;
                        assert!(work.charge(Some((&wal(last), MIB / 2))));
                        expected.objects += 1;
                        expected.bytes += MIB / 2;
                    }
                }
                work.check().unwrap();
                assert_eq!(work.ledger.lock().unwrap().dispatched, expected);
                inventory = inventory.add(expected).unwrap();
                remaining -= u64::try_from(expected.objects).unwrap();
                assert_eq!(Budget::credits(inventory, remaining), credits - 1);
                assert!(inventory.objects < 768 && inventory.bytes < 48 * MIB);
                assert!(!work.charge(Some((META, 1))));
            }
            assert!(
                Budget::new(PATH)
                    .activate(inventory, last, false, u64::MAX, 2, false)
                    .is_err()
            );
            for _ in 0..2 {
                let cleaner = Budget::new(PATH);
                cleaner.cleanup(inventory, remaining).unwrap();
                for _ in 0..4 {
                    assert!(cleaner.charge(Some((META, MIB / 8))));
                }
                let spent = cleaner.ledger.lock().unwrap().dispatched;
                inventory = inventory.add(spent).unwrap();
                remaining -= u64::try_from(spent.objects).unwrap();
            }
            assert!(inventory.objects < 768 && inventory.bytes < 48 * MIB);
        }
    }

    #[test]
    fn cleanup_is_one_shot_and_independent_of_writer_admission() {
        let inventory = Cost {
            objects: 763,
            bytes: 48 * MIB - MIB / 2 - 1,
        };
        let b = Budget::new(PATH);
        assert!(
            b.clone()
                .activate(inventory, 66, false, 4, 66, false)
                .is_err()
        );
        assert!(
            b.cleanup(
                Cost {
                    objects: 764,
                    ..inventory
                },
                4
            )
            .is_err()
        );
        assert!(
            b.cleanup(
                Cost {
                    bytes: inventory.bytes + 1,
                    ..inventory
                },
                4
            )
            .is_err()
        );
        assert!(b.cleanup(inventory, 3).is_err());
        b.cleanup(inventory, 4).unwrap();
        assert!(b.cleanup(inventory, 4).is_err());
        assert!(
            b.clone()
                .activate(Cost::default(), 64, false, 512, 64, false)
                .is_err()
        );
        assert!(b.refresh(Cost::default(), Cost::default(), None).is_err());
        for _ in 0..4 {
            assert!(b.charge(Some((META, MIB / 8))));
        }
        for _ in 4..1024 {
            assert!(b.charge(None));
        }
        assert!(!b.charge(None));
        assert!(b.check().is_err());

        let b = Budget::new(PATH);
        let writer = b
            .clone()
            .activate(Cost::default(), 64, false, 512, 64, false)
            .unwrap();
        assert!(writer.cleanup(inventory, 4).is_err());
        assert!(b.cleanup(inventory, 4).is_err());
        for (count, bytes) in [(4, 1), (1, MIB / 2)] {
            let b = Budget::new(PATH);
            b.cleanup(inventory, 4).unwrap();
            for _ in 0..count {
                assert!(b.charge(Some((META, bytes))));
            }
            assert!(!b.charge(Some((META, 1))));
        }
    }

    #[test]
    fn exactly_one_fence_can_win() {
        let writer = Budget::new(PATH)
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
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
