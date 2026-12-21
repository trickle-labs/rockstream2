//! MS-110. Every request, including compaction and close, passes through one ledger.
use super::{Outcome, recovery_dispatch::Charge};
use std::sync::{Arc, Mutex};

const MIB: u64 = 1 << 20;
const RECOVERY: Cost = Cost {
    objects: 128,
    bytes: 8 * MIB,
};
const ORDINARY: Cost = Cost {
    objects: 256,
    bytes: 16 * MIB,
};
const STOP: Cost = Cost {
    objects: 768,
    bytes: 48 * MIB,
};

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
        self.objects >= ORDINARY.objects || self.bytes >= ORDINARY.bytes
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
struct Ledger {
    prefix: String,
    work: Pool,
    control: Pool,
    append: Append,
    attempts: u64,
    activated: bool,
    dispatched: Cost,
    confirmed: Cost,
    denied: bool,
}

impl Ledger {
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
                activated: false,
                dispatched: Cost::default(),
                confirmed: Cost::default(),
                denied: false,
            })),
            control: true,
        }
    }

    pub fn check(&self) -> Outcome<()> {
        if self.ledger.lock().map_err(|_| "storage accounting")?.denied {
            return Err("storage reserve exhausted".into());
        }
        Ok(())
    }

    pub fn activate(self, inventory: Cost, last: u64) -> Outcome<Self> {
        let bound = inventory.add(RECOVERY).ok_or("recovery reserve")?;
        if bound.objects >= STOP.objects || bound.bytes >= STOP.bytes {
            return Err("recovery reserve".into());
        }
        {
            let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
            if ledger.denied || !self.control || ledger.activated {
                return Err("invalid activation".into());
            }
            ledger.activated = true;
            ledger.append = Append::Fence(last.checked_add(1).ok_or("WAL overflow")?);
            ledger.work = Pool::new(118, 6 * MIB);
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
        if self.control || !ledger.activated || ledger.denied || effective.pressure() {
            return Err("storage pressure".into());
        }
        // At most 255 + 256 + 2*128 objects, <16 + 8 + 2*8 MiB.
        // Replace the remaining grant atomically; no task owns a private copy.
        ledger.work = Pool::new(247, 6 * MIB);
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
        if ledger.denied || ledger.charge(self.control, put).is_none() {
            ledger.denied = true;
            return false;
        }
        true
    }

    fn deny(&self) {
        if let Ok(mut ledger) = self.ledger.lock() {
            ledger.denied = true;
        }
    }

    fn confirmed(&self, bytes: u64) {
        if let Ok(mut ledger) = self.ledger.lock() {
            if let Some(total) = ledger.confirmed.add(Cost { objects: 1, bytes }) {
                ledger.confirmed = total;
            } else {
                ledger.denied = true;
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
            (639, 40 * MIB - 1, true),
            (640, 0, false),
            (0, 40 * MIB, false),
            (usize::MAX, 0, false),
            (0, u64::MAX, false),
        ] {
            let b = Budget::new(PATH);
            let cost = Cost { objects, bytes };
            assert!(cost.pressure());
            assert_eq!(b.clone().activate(cost, 64).is_ok(), ok);
            assert!(b.refresh(Cost::default(), cost, Some(1)).is_err());
        }
    }

    #[test]
    fn shutdown_and_gc_cannot_spend_the_wal_reserve() {
        let control = Budget::new(PATH);
        let writer = control.clone().activate(Cost::default(), 64).unwrap();
        assert!(control.clone().activate(Cost::default(), 64).is_err());
        for _ in 0..118 {
            assert!(writer.charge(Some((META, 1))));
        }
        for _ in 0..8 {
            assert!(control.charge(Some((META, 1))));
        }
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB))));
        assert!(!writer.charge(Some((OWNER, 1))));
        assert!(writer.check().is_err());
        assert!(!control.charge(None));
    }

    #[test]
    fn debt_is_held_across_list_and_failed_delete() {
        let control = Budget::new(PATH);
        let writer = control.clone().activate(Cost::default(), 64).unwrap();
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
    fn exactly_one_fence_can_win() {
        let writer = Budget::new(PATH).activate(Cost::default(), 64).unwrap();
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
