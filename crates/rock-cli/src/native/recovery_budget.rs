//! MS-110. Every request, including compaction and close, passes through one ledger.
use super::{Outcome, recovery_dispatch::Charge};
use std::sync::{Arc, Mutex, MutexGuard};

const MIB: u64 = 1 << 20;
const BUILD_WORK: Cost = Cost {
    objects: 21,
    bytes: MIB,
};
// A cold writer may need compaction to free a stock L0 slot before
// flushing its owner. Fund that work by admitting fewer pending objects.
const OPEN_WORK: Cost = Cost {
    objects: 25,
    bytes: 3 * MIB / 4,
};
const ONLINE_GC: Cost = Cost {
    objects: 4,
    bytes: MIB / 4,
};
const DRAIN_WORK: Cost = Cost {
    objects: 6,
    bytes: MIB / 4,
};
const ONLINE_WAL: u64 = MIB / 2;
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
const GC_BOUNDARY_MAX_BYTES: u64 = 40;
pub(super) const MAX_MANIFEST_BYTES: u64 = CLEANUP.bytes - GC_BOUNDARY_MAX_BYTES;
const CLEANUP_MANIFEST_IDS: u64 = 1;
const CLEANUP_RESERVE: Cost = Cost {
    objects: 2 * CLEANUP.objects,
    bytes: 2 * CLEANUP.bytes,
};
const DRAIN: Cost = Cost {
    objects: DRAIN_PUTS as usize,
    bytes: 3 * MIB + MIB / 2,
};
const MIN_CONTINUATION_GRANTS: usize = 2;
const RECOVERY_WORK_PUTS: usize = 54;
const CONTROL_PUTS: usize = 8;
const ORDINARY_WORK_PUTS: usize = 111;
const DRAIN_PUTS: u64 = (RECOVERY_WORK_PUTS + CONTROL_PUTS) as u64;
const STOCK_PUTS: u64 = DRAIN_PUTS + 2;
const GENERIC_DRAIN_ATTEMPTS: u64 = 5;
const CONTINUATION_DRAINS: u64 = 3;
const HIGH_LOW_DRAIN_GRANTS: u64 = 3;
const HIGH_STOCK_ROUNDS: u64 = 4;
const HIGH_ORDINARY_GRANTS: u64 = 2;
#[cfg(test)]
const GC_MANIFEST: &str = "ms110-v3/bucket/gc/manifest.boundary";
#[cfg(test)]
const GC_COMPACTIONS: &str = "ms110-v3/bucket/gc/compactions.boundary";
const PRESSURE: Cost = Cost {
    objects: 256,
    bytes: 16 * MIB,
};
const STOP: Cost = Cost {
    objects: 768,
    bytes: 48 * MIB,
};

pub(super) const MS147_STOP: Cost = Cost {
    objects: 2560,
    bytes: 256 * MIB,
};

// MS-148 preventive maintenance constants for ordinary ms147-v1/ CDC.
pub(super) const PREVENTIVE_TRIGGER: Cost = Cost {
    objects: 384,
    bytes: 80 * MIB,
};
pub(super) const SETTLEMENT_LIMIT: Cost = Cost {
    objects: 64,
    bytes: 8 * MIB,
};
pub(super) const PREVENTIVE_EPISODE_MAX_POLLS: usize = 48;
pub(super) const PREVENTIVE_POLL_CALLS: usize = 8;
pub(super) const PREVENTIVE_GC_OVERHEAD_CALLS: usize = 128;
pub(super) const PREVENTIVE_INVENTORY_CALLS: usize = 128;

// Prospective control-call bound for one bounded preventive maintenance episode:
// - `max_polls * PREVENTIVE_POLL_CALLS`: manifest/compactions reads and retries per poll
// - `effective_objects + PREVENTIVE_GC_OVERHEAD_CALLS`: worst-case 1 DELETE per live object
//   plus GC directory LIST paging, metadata reads, and up to 4 PUTs (prunes/boundaries)
// - `PREVENTIVE_INVENTORY_CALLS`: final inventory LIST paging and verification overhead
pub(super) const fn preventive_required_calls(
    max_polls: usize,
    effective_objects: usize,
) -> Option<usize> {
    let Some(poll_calls) = max_polls.checked_mul(PREVENTIVE_POLL_CALLS) else {
        return None;
    };
    let Some(gc_calls) = effective_objects.checked_add(PREVENTIVE_GC_OVERHEAD_CALLS) else {
        return None;
    };
    let Some(with_gc) = poll_calls.checked_add(gc_calls) else {
        return None;
    };
    with_gc.checked_add(PREVENTIVE_INVENTORY_CALLS)
}

pub(super) const fn preventive_due(effective: Cost) -> bool {
    effective.objects >= PREVENTIVE_TRIGGER.objects || effective.bytes >= PREVENTIVE_TRIGGER.bytes
}

pub(super) const fn is_settled(effective: Cost) -> bool {
    effective.objects <= SETTLEMENT_LIMIT.objects && effective.bytes <= SETTLEMENT_LIMIT.bytes
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PreventiveHeadroom {
    pub effective: Cost,
    pub control_calls: usize,
    pub control_puts: Cost,
    pub work_calls: usize,
    pub work_puts: Cost,
    pub work_denied: bool,
    pub control_denied: bool,
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ObservePoolHeadroom {
    pub work_calls: usize,
    pub control_calls: usize,
    pub work_put_objects: usize,
    pub work_put_bytes: u64,
    pub control_put_objects: usize,
    pub control_put_bytes: u64,
    pub exposure_objects: usize,
    pub exposure_bytes: u64,
    pub work_denied: bool,
    pub control_denied: bool,
}

#[derive(Debug)]
struct Limits {
    stop: Cost,
    pressure: Cost,
    recovery: Cost,
    ordinary: Cost,
    open: Cost,
    build: Cost,
    drain: Cost,
    gc: Cost,
    calls: usize,
}

const LEGACY: Limits = Limits {
    stop: STOP,
    pressure: PRESSURE,
    recovery: RECOVERY,
    ordinary: ORDINARY,
    open: OPEN_WORK,
    build: BUILD_WORK,
    drain: DRAIN_WORK,
    gc: ONLINE_GC,
    calls: 1024,
};

// INV-07. The ordinary and recovery object counts define persisted tail stages.
const MS147_WORK: Cost = Cost {
    objects: RECOVERY_WORK_PUTS,
    bytes: 6 * MIB,
};
const MS147: Limits = Limits {
    stop: MS147_STOP,
    pressure: Cost {
        objects: 1536,
        bytes: 160 * MIB,
    },
    recovery: Cost {
        bytes: 8 * MIB,
        ..RECOVERY
    },
    ordinary: Cost {
        bytes: 8 * MIB,
        ..ORDINARY
    },
    open: MS147_WORK,
    build: MS147_WORK,
    drain: Cost {
        objects: 12,
        bytes: DRAIN.bytes,
    },
    gc: Cost {
        objects: 4,
        bytes: MIB,
    },
    calls: 4096,
};

const LOW_MANIFEST_ONLY_GAPS: u64 = 2;
const LOW_REBASE_TAIL: u64 = (3 * RECOVERY.objects) as u64;
const LOW_STOCK_ADMISSION_TAIL: u64 = STOCK_PUTS
    + ORDINARY.objects as u64
    + CLEANUP_RESERVE.objects as u64
    + (GENERIC_DRAIN_ATTEMPTS + 1) * RECOVERY.objects as u64
    + CLEANUP_MANIFEST_IDS;
// Keep two gap IDs, two full startup/update rounds, and the next Low admission.
pub(super) const LOW_READY_TAIL: u64 =
    LOW_MANIFEST_ONLY_GAPS + 2 * (STOCK_PUTS + 1) + LOW_STOCK_ADMISSION_TAIL;
const LOW_REOPEN_TAIL: u64 = STOCK_PUTS + LOW_DRAIN_TAIL + ORDINARY.objects as u64;
pub(super) const LOW_AFTER_DRAIN_TAIL: u64 = STOCK_PUTS + ORDINARY.objects as u64 + LOW_REOPEN_TAIL;
const HIGH_AFTER_DRAIN_TAIL: u64 = 3 * DRAIN_PUTS + LOW_AFTER_DRAIN_TAIL + CLEANUP_MANIFEST_IDS;
pub(super) const HIGH_DRAIN_ENTRY_TAIL: u64 = 3 * DRAIN_PUTS + HIGH_AFTER_DRAIN_TAIL;
// Keep one ID for expiry cleanup before the three-pass sentinel drain.
pub(super) const LOW_DRAIN_TAIL: u64 = 3 * DRAIN_PUTS + LOW_READY_TAIL + CLEANUP_MANIFEST_IDS;
const NORMAL_FRESH_TAIL: u64 = LOW_AFTER_DRAIN_TAIL - ORDINARY.objects as u64;
pub(super) const NORMAL_FRESH_READY_TAIL: u64 = NORMAL_FRESH_TAIL - RECOVERY.objects as u64;
const NORMAL_OPEN_TAIL: u64 = LOW_REOPEN_TAIL - ORDINARY.objects as u64;
const NORMAL_66_TAIL: u64 = STOCK_PUTS + HIGH_DRAIN_ENTRY_TAIL;
const NORMAL_64_TAIL: u64 = STOCK_PUTS + NORMAL_66_TAIL + ORDINARY.objects as u64;
pub(super) const NORMAL_64_READY_TAIL: u64 = NORMAL_64_TAIL - RECOVERY.objects as u64;
impl Limits {
    const fn headroom(&self) -> Cost {
        Cost {
            objects: self.ordinary.objects + 6 * self.recovery.objects + CLEANUP_RESERVE.objects,
            bytes: self.ordinary.bytes + 6 * self.recovery.bytes + CLEANUP_RESERVE.bytes,
        }
    }

    const fn high_drain(&self) -> Cost {
        Cost {
            objects: DRAIN.objects
                + 5 * self.recovery.objects
                + self.ordinary.objects
                + CLEANUP_RESERVE.objects,
            bytes: DRAIN.bytes
                + 5 * self.recovery.bytes
                + self.ordinary.bytes
                + CLEANUP_RESERVE.bytes,
        }
    }

    fn pool(&self, puts: Cost) -> Pool {
        Pool {
            calls: self.calls,
            puts,
        }
    }
}

const _: () = {
    assert!(STOCK_PUTS as usize == RECOVERY.objects);
    assert!(ORDINARY_WORK_PUTS + CONTROL_PUTS + 1 == ORDINARY.objects);
    assert!(PRESSURE.objects + LEGACY.headroom().objects <= STOP.objects);
    assert!(PRESSURE.bytes + LEGACY.headroom().bytes <= STOP.bytes);
    assert!(
        MS147.pressure.objects + ORDINARY.objects + MS147.headroom().objects + 3 * RECOVERY.objects
            <= MS147_STOP.objects
    );
    assert!(
        MS147.pressure.bytes
            + MS147.ordinary.bytes
            + MS147.headroom().bytes
            + 3 * MS147.recovery.bytes
            <= MS147_STOP.bytes
    );
    assert!(SETTLEMENT_LIMIT.objects == 64 && SETTLEMENT_LIMIT.bytes == 8 * MIB);
    assert!(PREVENTIVE_TRIGGER.objects == 384 && PREVENTIVE_TRIGGER.bytes == 80 * MIB);
    assert!(PREVENTIVE_TRIGGER.objects < MS147.pressure.objects);
    assert!(PREVENTIVE_TRIGGER.bytes < MS147.pressure.bytes);
    assert!(MS147.gc.objects == 4 && MS147.gc.bytes == MIB);
    assert!(match preventive_required_calls(
        PREVENTIVE_EPISODE_MAX_POLLS,
        MS147.pressure.objects - 1
    ) {
        Some(calls) => calls <= MS147.calls,
        None => false,
    });
    assert!(
        match preventive_required_calls(PREVENTIVE_EPISODE_MAX_POLLS, MS147_STOP.objects - 1) {
            Some(calls) => calls <= MS147.calls,
            None => false,
        }
    );
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Cost {
    pub objects: usize,
    pub bytes: u64,
}

macro_rules! counter_id {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        struct $name(u64);
    };
}

counter_id!(ManifestRevision);
counter_id!(CompactionsRevision);
counter_id!(WriterEpoch);
counter_id!(CompactorEpoch);
counter_id!(SequenceRow);
counter_id!(WalId);
counter_id!(SortedRunId);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct IdHighwater {
    manifest: ManifestRevision,
    compactions: CompactionsRevision,
    writer_epoch: WriterEpoch,
    compactor_epoch: CompactorEpoch,
    sequence: SequenceRow,
    wal: WalId,
    sorted_run: SortedRunId,
}

impl IdHighwater {
    pub(super) fn new(
        manifest: u64,
        compactions: u64,
        writer_epoch: u64,
        compactor_epoch: u64,
        sequence: u64,
        wal: u64,
        sorted_run: u64,
    ) -> Self {
        Self {
            manifest: ManifestRevision(manifest),
            compactions: CompactionsRevision(compactions),
            writer_epoch: WriterEpoch(writer_epoch),
            compactor_epoch: CompactorEpoch(compactor_epoch),
            sequence: SequenceRow(sequence),
            wal: WalId(wal),
            sorted_run: SortedRunId(sorted_run),
        }
    }

    fn headroom(self) -> Option<IdHeadroom> {
        Some(IdHeadroom {
            manifest: u64::MAX.checked_sub(self.manifest.0)?,
            compactions: u64::MAX.checked_sub(self.compactions.0)?,
            writer_epoch: u64::MAX.checked_sub(self.writer_epoch.0)?,
            compactor_epoch: u64::MAX.checked_sub(self.compactor_epoch.0)?,
            sequence: u64::MAX.checked_sub(self.sequence.0)?,
            wal: u64::MAX.checked_sub(self.wal.0)?,
            sorted_run: u64::from(u32::MAX).checked_sub(self.sorted_run.0)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct IdHeadroom {
    manifest: u64,
    compactions: u64,
    writer_epoch: u64,
    compactor_epoch: u64,
    sequence: u64,
    wal: u64,
    sorted_run: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct IdDemand {
    pub manifest_revisions: u64,
    pub compactions_revisions: u64,
    pub writer_epochs: u64,
    pub compactor_epochs: u64,
    pub sequence_rows: u64,
    pub wal_ids: u64,
    pub wal_lookup_guard: u64,
    pub sorted_run_ids: u64,
}

impl IdDemand {
    fn plus(self, other: Self) -> Outcome<Self> {
        Ok(Self {
            manifest_revisions: self
                .manifest_revisions
                .checked_add(other.manifest_revisions)
                .ok_or("manifest reserve")?,
            compactions_revisions: self
                .compactions_revisions
                .checked_add(other.compactions_revisions)
                .ok_or("compactions reserve")?,
            writer_epochs: self
                .writer_epochs
                .checked_add(other.writer_epochs)
                .ok_or("writer epoch reserve")?,
            compactor_epochs: self
                .compactor_epochs
                .checked_add(other.compactor_epochs)
                .ok_or("compactor epoch reserve")?,
            sequence_rows: self
                .sequence_rows
                .checked_add(other.sequence_rows)
                .ok_or("sequence reserve")?,
            wal_ids: self
                .wal_ids
                .checked_add(other.wal_ids)
                .ok_or("WAL reserve")?,
            wal_lookup_guard: self.wal_lookup_guard.max(other.wal_lookup_guard),
            sorted_run_ids: self
                .sorted_run_ids
                .checked_add(other.sorted_run_ids)
                .ok_or("run reserve")?,
        })
    }

    fn max(self, other: Self) -> Self {
        Self {
            manifest_revisions: self.manifest_revisions.max(other.manifest_revisions),
            compactions_revisions: self.compactions_revisions.max(other.compactions_revisions),
            writer_epochs: self.writer_epochs.max(other.writer_epochs),
            compactor_epochs: self.compactor_epochs.max(other.compactor_epochs),
            sequence_rows: self.sequence_rows.max(other.sequence_rows),
            wal_ids: self.wal_ids.max(other.wal_ids),
            wal_lookup_guard: self.wal_lookup_guard.max(other.wal_lookup_guard),
            sorted_run_ids: self.sorted_run_ids.max(other.sorted_run_ids),
        }
    }

    fn mul(self, factor: u64) -> Outcome<Self> {
        Ok(Self {
            manifest_revisions: self
                .manifest_revisions
                .checked_mul(factor)
                .ok_or("manifest reserve")?,
            compactions_revisions: self
                .compactions_revisions
                .checked_mul(factor)
                .ok_or("compactions reserve")?,
            writer_epochs: self
                .writer_epochs
                .checked_mul(factor)
                .ok_or("writer epoch reserve")?,
            compactor_epochs: self
                .compactor_epochs
                .checked_mul(factor)
                .ok_or("compactor epoch reserve")?,
            sequence_rows: self
                .sequence_rows
                .checked_mul(factor)
                .ok_or("sequence reserve")?,
            wal_ids: self.wal_ids.checked_mul(factor).ok_or("WAL reserve")?,
            wal_lookup_guard: self.wal_lookup_guard,
            sorted_run_ids: self
                .sorted_run_ids
                .checked_mul(factor)
                .ok_or("run reserve")?,
        })
    }

    fn checked_sub_cost(self, other: Self) -> Outcome<Self> {
        Ok(Self {
            manifest_revisions: self
                .manifest_revisions
                .checked_sub(other.manifest_revisions)
                .ok_or("manifest reserve")?,
            compactions_revisions: self
                .compactions_revisions
                .checked_sub(other.compactions_revisions)
                .ok_or("compactions reserve")?,
            writer_epochs: self
                .writer_epochs
                .checked_sub(other.writer_epochs)
                .ok_or("writer epoch reserve")?,
            compactor_epochs: self
                .compactor_epochs
                .checked_sub(other.compactor_epochs)
                .ok_or("compactor epoch reserve")?,
            sequence_rows: self
                .sequence_rows
                .checked_sub(other.sequence_rows)
                .ok_or("sequence reserve")?,
            wal_ids: self
                .wal_ids
                .checked_sub(other.wal_ids)
                .ok_or("WAL reserve")?,
            wal_lookup_guard: self.wal_lookup_guard,
            sorted_run_ids: self
                .sorted_run_ids
                .checked_sub(other.sorted_run_ids)
                .ok_or("run reserve")?,
        })
    }

    /// D = (62, 54, 1, 1, 1, 1, 56) per drain attempt, with 128-ID WAL guard.
    fn drain_step() -> Self {
        Self::terminal_drain()
    }

    /// F = (62, 54, 1, 1, 0, 1, 56) per ownerless durable WAL fence.
    fn ownerless_fence() -> Self {
        Self {
            manifest_revisions: 62,
            compactions_revisions: 54,
            writer_epochs: 1,
            compactor_epochs: 1,
            sequence_rows: 0,
            wal_ids: 1,
            wal_lookup_guard: 0,
            sorted_run_ids: 56,
        }
    }

    /// M = (1, 0, 1, 0, 0, 0, 0) per manifest-only writer epoch gap.
    fn manifest_gap() -> Self {
        Self {
            manifest_revisions: 1,
            writer_epochs: 1,
            ..Self::default()
        }
    }

    fn low_stage(max_batch_rows: usize, rounds: u64, gaps: u64) -> Outcome<Self> {
        let missed = rounds
            .checked_mul(2)
            .and_then(|n| n.checked_sub(gaps))
            .ok_or("manifest gap reserve")?;
        let rows = u64::try_from(max_batch_rows)?;
        Ok(Self {
            manifest_revisions: rounds
                .checked_mul(182)
                .and_then(|n| n.checked_add(missed))
                .ok_or("manifest reserve")?,
            compactions_revisions: rounds.checked_mul(165).ok_or("compactions reserve")?,
            writer_epochs: rounds.checked_add(missed).ok_or("writer epoch reserve")?,
            compactor_epochs: rounds,
            sequence_rows: rounds
                .checked_mul(rows.checked_add(1).ok_or("sequence reserve")?)
                .ok_or("sequence reserve")?,
            wal_ids: rounds.checked_mul(3).ok_or("WAL reserve")?,
            wal_lookup_guard: 128,
            sorted_run_ids: rounds.checked_mul(167).ok_or("run reserve")?,
        })
    }

    pub(super) fn low(max_batch_rows: usize) -> Outcome<Self> {
        Self::low_stage(max_batch_rows, 7, 0)
    }

    /// Derive the Low identifier suffix from the verified owner tail.
    ///
    /// Propagates the reachable cold-recovery obligation Low/896 -> Low/709 -> Low/392:
    /// - Low/709 successor = 7L + 27L = 34L
    /// - Low/896 = 34L + 3D (+ cleanup manifest ID when present)
    /// - Low/1080 = 35L + 3D (+ cleanup manifest ID when present)
    /// - Low/1264 = 36L + 3D (+ cleanup manifest ID when present)
    pub(super) fn low_for_tail(max_batch_rows: usize, tail: u64) -> Outcome<Self> {
        if let Some(demand) = match tail {
            LOW_DRAIN_TAIL => Some(
                Self::low_stage(max_batch_rows, 34, 0)?
                    .plus(Self::drain_step().mul(CONTINUATION_DRAINS)?)?
                    .with_cleanup_manifest(true)?,
            ),
            LOW_REOPEN_TAIL => Some(
                Self::low_stage(max_batch_rows, 35, 0)?
                    .plus(Self::drain_step().mul(CONTINUATION_DRAINS)?)?
                    .with_cleanup_manifest(true)?,
            ),
            LOW_AFTER_DRAIN_TAIL => Some(
                Self::low_stage(max_batch_rows, 36, 0)?
                    .plus(Self::drain_step().mul(CONTINUATION_DRAINS)?)?
                    .with_cleanup_manifest(true)?,
            ),
            _ => None,
        } {
            return Ok(demand);
        }
        let rounds = match tail {
            0 | LOW_STOCK_ADMISSION_TAIL | LOW_READY_TAIL => 7,
            1..=576 => {
                let rounds = (tail / RECOVERY.objects as u64).min(7);
                if tail >= RECOVERY.objects as u64 && tail < LOW_REBASE_TAIL {
                    rounds.checked_add(7).ok_or("Low rebase reserve")?
                } else {
                    rounds
                }
            }
            578..=LOW_READY_TAIL => 7,
            _ => return Err("invalid Low identifier stage".into()),
        };
        Self::low_stage(max_batch_rows, rounds, 0)
    }

    #[cfg(test)]
    pub(super) fn low_for_tail_after_manifest_gaps(
        max_batch_rows: usize,
        tail: u64,
        gaps: u64,
    ) -> Outcome<Self> {
        Self::low_for_tail_after_failures_and_cleanup(
            max_batch_rows,
            tail,
            0,
            gaps,
            tail >= LOW_DRAIN_TAIL,
        )
    }

    /// Account separately for prior ownerless durable WAL fences (k) and
    /// manifest-only writer-epoch gaps (g) under the finite bound k + g <= 2.
    pub(super) fn low_for_tail_after_failures_and_cleanup(
        max_batch_rows: usize,
        tail: u64,
        ownerless_fences: u64,
        manifest_gaps: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        let total = ownerless_fences
            .checked_add(manifest_gaps)
            .ok_or("Low retry counter overflow")?;
        if total > LOW_MANIFEST_ONLY_GAPS {
            return Err("manifest-only retry exhausted".into());
        }
        Self::low_for_tail_with_cleanup(max_batch_rows, tail, cleanup_manifest)?
            .checked_sub_cost(Self::ownerless_fence().mul(ownerless_fences)?)?
            .checked_sub_cost(Self::manifest_gap().mul(manifest_gaps)?)
    }

    pub(super) fn low_for_tail_with_cleanup(
        max_batch_rows: usize,
        tail: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        let mut demand = Self::low_for_tail(max_batch_rows, tail)?;
        if cleanup_manifest && tail < LOW_DRAIN_TAIL {
            demand.manifest_revisions = demand
                .manifest_revisions
                .checked_add(CLEANUP_MANIFEST_IDS)
                .ok_or("manifest reserve")?;
        } else if !cleanup_manifest && tail >= LOW_DRAIN_TAIL {
            demand.manifest_revisions = demand
                .manifest_revisions
                .checked_sub(CLEANUP_MANIFEST_IDS)
                .ok_or("manifest reserve")?;
        }
        Ok(demand)
    }

    fn low_successor_for_tail(
        max_batch_rows: usize,
        tail: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        let mut demand = Self::low_for_tail_with_cleanup(max_batch_rows, tail, cleanup_manifest)?;
        if tail == 72 || tail == LOW_READY_TAIL || tail == LOW_STOCK_ADMISSION_TAIL {
            // Low/72 funds one cold rebase to 392 and stops at 136 to avoid a cyclic reserve.
            // Low/709 (and Low/577) recompute to post_owner_tail = 392, so their successor
            // floor includes Low/392's 27L (total 7L + 27L = 34L).
            return demand.plus(Self::low_successor_for_tail(max_batch_rows, 392, false)?);
        }
        let mut cursor = tail;
        while (LOW_REBASE_TAIL..=576).contains(&cursor) {
            cursor = cursor
                .checked_sub(RECOVERY.objects as u64)
                .ok_or("Low successor reserve")?;
            demand = demand.plus(Self::low_for_tail(max_batch_rows, cursor)?)?;
        }
        Ok(demand)
    }

    /// The Normal 63/64-file owner carries two stock opens into the High drain.
    /// Each later stock owner leaves one fewer ordinary stage before High/1637.
    /// Flushed Normal/1821 and Normal/1637 (<= 62 files) normalize to Normal/1080
    /// and fund the Low/1080 -> Low/896 transition.
    pub(super) fn normal_for_tail_with_cleanup(
        max_batch_rows: usize,
        tail: u64,
        files: usize,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        let normalized =
            Budget::normalize_normal_tail(super::recovery_tail::Continuation::Normal, files, tail);
        let rounds = match (normalized, files) {
            (0, 63..=64) => 2,
            (0, 65..=66) | (NORMAL_64_READY_TAIL, 63..=66) => 1,
            (HIGH_DRAIN_ENTRY_TAIL, 63..=66) => 0,
            (NORMAL_FRESH_READY_TAIL, 63..=64) => 2,
            (NORMAL_FRESH_READY_TAIL, 65..=66) => 1,
            (NORMAL_FRESH_READY_TAIL, 0..=62) => {
                return Self::low_for_tail_with_cleanup(
                    max_batch_rows,
                    LOW_REOPEN_TAIL,
                    cleanup_manifest,
                );
            }
            _ => {
                return Self::low_for_tail_with_cleanup(
                    max_batch_rows,
                    normalized,
                    cleanup_manifest,
                );
            }
        };
        let mut demand = Self::high(max_batch_rows, HIGH_DRAIN_ENTRY_TAIL, 0)?;
        let stage = Self::low_stage(max_batch_rows, 1, 0)?;
        for _ in 0..rounds {
            demand = demand.plus(stage)?;
        }
        demand.with_cleanup_manifest(cleanup_manifest)
    }

    pub(super) fn normal_drain_with_cleanup(
        max_batch_rows: usize,
        tail: u64,
        attempts: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        let normalized = match tail {
            NORMAL_64_READY_TAIL | HIGH_DRAIN_ENTRY_TAIL | NORMAL_FRESH_READY_TAIL => {
                LOW_READY_TAIL
            }
            _ => tail,
        };
        Self::low_for_tail_with_drains_and_cleanup(
            max_batch_rows,
            normalized,
            attempts,
            cleanup_manifest,
        )
    }

    pub(super) fn with_cleanup_manifest(mut self, cleanup_manifest: bool) -> Outcome<Self> {
        if cleanup_manifest {
            self.manifest_revisions = self
                .manifest_revisions
                .checked_add(CLEANUP_MANIFEST_IDS)
                .ok_or("manifest reserve")?;
        }
        Ok(self)
    }

    pub(super) fn fresh(max_batch_rows: usize) -> Outcome<Self> {
        let mut demand = Self::low(max_batch_rows)?.plus(Self::normal_for_tail_with_cleanup(
            max_batch_rows,
            NORMAL_FRESH_READY_TAIL,
            64,
            false,
        )?)?;
        demand.sequence_rows = demand
            .sequence_rows
            .checked_add(u64::try_from(max_batch_rows)?)
            .ok_or("sequence reserve")?;
        Ok(demand)
    }

    pub(super) fn terminal_drain() -> Self {
        Self {
            manifest_revisions: 62,
            compactions_revisions: 54,
            writer_epochs: 1,
            compactor_epochs: 1,
            sequence_rows: 1,
            wal_ids: 1,
            sorted_run_ids: 56,
            wal_lookup_guard: 128,
        }
    }

    #[cfg(test)]
    pub(super) fn low_for_tail_with_drains(
        max_batch_rows: usize,
        tail: u64,
        attempts: u64,
    ) -> Outcome<Self> {
        Self::low_for_tail_with_drains_and_cleanup(
            max_batch_rows,
            tail,
            attempts,
            tail >= LOW_DRAIN_TAIL,
        )
    }

    pub(super) fn low_for_tail_with_drains_and_cleanup(
        max_batch_rows: usize,
        tail: u64,
        attempts: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        if tail == LOW_DRAIN_TAIL {
            if !(1..=CONTINUATION_DRAINS).contains(&attempts) {
                return Err("invalid Low drain suffix".into());
            }
            return Self::low_successor_for_tail(max_batch_rows, LOW_READY_TAIL, false)?
                .plus(Self::drain_step().mul(attempts)?)?
                .with_cleanup_manifest(cleanup_manifest);
        }
        if tail == LOW_READY_TAIL {
            return Self::low_successor_for_tail(max_batch_rows, LOW_READY_TAIL, false)?
                .plus(Self::drain_step().mul(attempts)?)?
                .with_cleanup_manifest(cleanup_manifest);
        }
        Self::low_for_tail_with_cleanup(max_batch_rows, tail, cleanup_manifest)?
            .plus(Self::drain_step().mul(attempts)?)
    }

    pub(super) fn low_drain_attempts(
        tail: u64,
        required: usize,
        prior_drains: u64,
    ) -> Outcome<u64> {
        let maximum = if tail == LOW_DRAIN_TAIL {
            CONTINUATION_DRAINS
        } else {
            u64::try_from(required)?
        };
        maximum
            .checked_sub(prior_drains)
            .filter(|attempts| *attempts > 0)
            .ok_or_else(|| "recovery reserve".into())
    }

    pub(super) fn high(max_batch_rows: usize, prior_tail: u64, prior_drains: u64) -> Outcome<Self> {
        // High tails are a typed suffix: Low/577 plus three Low drain grants,
        // four 64-PUT stock rounds, two 120-PUT ordinary grants, and a
        // manifest-only remainder. High adds up to six more 62-PUT grants.
        let starting_tail = if prior_tail == 0 {
            HIGH_DRAIN_ENTRY_TAIL
        } else {
            prior_tail
        };
        let tail = starting_tail
            .checked_sub(
                prior_drains
                    .checked_mul(DRAIN_PUTS)
                    .ok_or("drain reserve")?,
            )
            .ok_or("drain reserve")?;
        let high_drains = if tail > LOW_AFTER_DRAIN_TAIL {
            tail.checked_sub(LOW_AFTER_DRAIN_TAIL + CLEANUP_MANIFEST_IDS)
                .filter(|extra| extra % DRAIN_PUTS == 0)
                .map(|extra| extra / DRAIN_PUTS)
                .ok_or("invalid High tail")?
        } else if tail == LOW_AFTER_DRAIN_TAIL {
            0
        } else {
            return Err("invalid High tail".into());
        };
        if high_drains > 6 {
            return Err("invalid High tail".into());
        }
        let drains = HIGH_LOW_DRAIN_GRANTS
            .checked_add(high_drains)
            .ok_or("drain reserve")?;
        let manifest_only = tail
            .checked_sub(LOW_STOCK_ADMISSION_TAIL)
            .and_then(|n| n.checked_sub(drains.checked_mul(DRAIN_PUTS)?))
            .and_then(|n| n.checked_sub(HIGH_STOCK_ROUNDS.checked_mul(STOCK_PUTS)?))
            .and_then(|n| n.checked_sub(HIGH_ORDINARY_GRANTS.checked_mul(ORDINARY.objects as u64)?))
            .ok_or("invalid High tail")?;
        if manifest_only != if high_drains == 0 { 5 } else { 6 } {
            return Err("invalid High tail".into());
        }
        let rows = u64::try_from(max_batch_rows)?;
        let mut demand = Self::low(max_batch_rows)?;
        // One stock round has at most 62 manifest revisions. Every physical
        // ordinary PUT slot can carry a manifest revision, including control.
        demand.manifest_revisions = demand
            .manifest_revisions
            .checked_add(drains.checked_mul(62).ok_or("manifest reserve")?)
            .and_then(|n| n.checked_add(HIGH_STOCK_ROUNDS.checked_mul(62)?))
            .and_then(|n| n.checked_add(HIGH_ORDINARY_GRANTS.checked_mul(ORDINARY.objects as u64)?))
            .and_then(|n| n.checked_add(manifest_only))
            .ok_or("manifest reserve")?;
        demand.compactions_revisions = demand
            .compactions_revisions
            .checked_add(drains.checked_mul(54).ok_or("compactions reserve")?)
            .and_then(|n| n.checked_add(HIGH_STOCK_ROUNDS.checked_mul(54)?))
            .and_then(|n| {
                n.checked_add(HIGH_ORDINARY_GRANTS.checked_mul(ORDINARY_WORK_PUTS as u64)?)
            })
            .ok_or("compactions reserve")?;
        demand.sorted_run_ids = demand
            .sorted_run_ids
            .checked_add(drains.checked_mul(56).ok_or("run reserve")?)
            .and_then(|n| n.checked_add(HIGH_STOCK_ROUNDS.checked_mul(56)?))
            .and_then(|n| {
                n.checked_add(HIGH_ORDINARY_GRANTS.checked_mul(ORDINARY_WORK_PUTS as u64)?)
            })
            .ok_or("run reserve")?;
        demand.writer_epochs = demand
            .writer_epochs
            .checked_add(drains)
            .and_then(|n| n.checked_add(HIGH_STOCK_ROUNDS))
            .ok_or("writer epoch reserve")?;
        demand.compactor_epochs = demand
            .compactor_epochs
            .checked_add(drains)
            .and_then(|n| n.checked_add(HIGH_STOCK_ROUNDS))
            .ok_or("compactor epoch reserve")?;
        demand.sequence_rows = demand
            .sequence_rows
            .checked_add(drains)
            .and_then(|n| n.checked_add(HIGH_STOCK_ROUNDS))
            .and_then(|n| n.checked_add(HIGH_ORDINARY_GRANTS.checked_mul(120)?.checked_mul(rows)?))
            .ok_or("sequence reserve")?;
        demand.wal_ids = demand
            .wal_ids
            .checked_add(drains)
            .and_then(|n| n.checked_add(2 * HIGH_STOCK_ROUNDS))
            .and_then(|n| n.checked_add(HIGH_ORDINARY_GRANTS * 120))
            .ok_or("WAL reserve")?;
        // Propagate the Low/1264 successor floor (36L + 3D) through High/1451 (36L + 6D)
        // and High/1637 (36L + 9D). This strictly dominates 14L + (d - 3)D in every component.
        let floor = Self::low_for_tail_with_cleanup(max_batch_rows, LOW_AFTER_DRAIN_TAIL, false)?
            .plus(Self::drain_step().mul(high_drains)?)?;
        Ok(demand.max(floor))
    }

    fn fits(self, headroom: IdHeadroom) -> bool {
        self.manifest_revisions <= headroom.manifest
            && self.compactions_revisions <= headroom.compactions
            && self.writer_epochs <= headroom.writer_epoch
            && self.compactor_epochs <= headroom.compactor_epoch
            && self.sequence_rows <= headroom.sequence
            && self
                .wal_ids
                .checked_add(self.wal_lookup_guard)
                .is_some_and(|need| need <= headroom.wal)
            && self.sorted_run_ids <= headroom.sorted_run
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdCounter {
    ManifestRevision,
    CompactionsRevision,
    WriterEpoch,
    CompactorEpoch,
    SequenceRows,
    WalId,
    SortedRunId,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(
    all(debug_assertions, feature = "test-publication-gate"),
    derive(serde::Serialize)
)]
struct IdSpend {
    manifest: u64,
    compactions: u64,
    writer_epoch: u64,
    compactor_epoch: u64,
    sequence: u64,
    wal: u64,
    sorted_run: u64,
}

#[derive(Clone, Copy, Debug)]
struct IdLedger {
    remaining: IdSpend,
    spendable: IdSpend,
    successor: Option<IdSpend>,
}

impl IdLedger {
    fn admitted(highwater: IdHighwater, demand: IdDemand) -> Outcome<Self> {
        let headroom = highwater.headroom().ok_or("identifier exhausted")?;
        if !demand.fits(headroom) {
            return Err("identifier reserve".into());
        }
        Ok(Self {
            // Preserve durable headroom for a larger successor; cap this stage separately.
            remaining: IdSpend {
                manifest: headroom.manifest,
                compactions: headroom.compactions,
                writer_epoch: headroom.writer_epoch,
                compactor_epoch: headroom.compactor_epoch,
                sequence: headroom.sequence,
                wal: headroom
                    .wal
                    .checked_sub(demand.wal_lookup_guard)
                    .ok_or("WAL identifier reserve")?,
                sorted_run: headroom.sorted_run,
            },
            spendable: IdSpend {
                manifest: demand.manifest_revisions,
                compactions: demand.compactions_revisions,
                writer_epoch: demand.writer_epochs,
                compactor_epoch: demand.compactor_epochs,
                sequence: demand.sequence_rows,
                wal: demand.wal_ids,
                sorted_run: demand.sorted_run_ids,
            },
            successor: None,
        })
    }

    // INV-07. A stage allowance and surplus overlap. Neither is an additive credit.
    fn fund_service(&mut self, fresh: IdDemand) {
        let next = self.successor.unwrap_or_default();
        let fund = |active: &mut u64, left: u64, floor: u64| {
            *active = (*active).max(left.saturating_sub(floor));
        };
        fund(
            &mut self.spendable.manifest,
            self.remaining.manifest,
            fresh.manifest_revisions.max(next.manifest),
        );
        fund(
            &mut self.spendable.compactions,
            self.remaining.compactions,
            fresh.compactions_revisions.max(next.compactions),
        );
        fund(
            &mut self.spendable.sorted_run,
            self.remaining.sorted_run,
            fresh.sorted_run_ids.max(next.sorted_run),
        );
        fund(
            &mut self.spendable.wal,
            self.remaining.wal,
            fresh.wal_ids.max(next.wal),
        );
        fund(
            &mut self.spendable.sequence,
            self.remaining.sequence,
            fresh.sequence_rows.max(next.sequence),
        );
    }

    // INV-07. Only unused headroom above both horizons can fund the pending grant.
    fn fund_pending_rows(&mut self, rows: usize, max: usize) -> Outcome<bool> {
        let rows = u64::try_from(rows)?;
        let floor = IdDemand::fresh(max)?
            .mul(2)?
            .sequence_rows
            .max(self.successor.map_or(0, |s| s.sequence));
        if self
            .remaining
            .sequence
            .checked_sub(floor)
            .is_none_or(|free| free < rows)
        {
            return Ok(false);
        }
        // Never add credit across renewals. Actual rows are debited once at commit.
        self.spendable.sequence = self.spendable.sequence.max(rows);
        Ok(true)
    }

    fn reserve_successor(&mut self, demand: IdDemand) -> Option<()> {
        let successor = IdSpend {
            manifest: demand.manifest_revisions,
            compactions: demand.compactions_revisions,
            writer_epoch: demand.writer_epochs,
            compactor_epoch: demand.compactor_epochs,
            sequence: demand.sequence_rows,
            wal: demand.wal_ids,
            sorted_run: demand.sorted_run_ids,
        };
        let required = |current: u64, next: u64| {
            if next > current {
                current.checked_add(next)
            } else {
                Some(current)
            }
        };
        if required(self.spendable.manifest, successor.manifest)? > self.remaining.manifest
            || required(self.spendable.compactions, successor.compactions)?
                > self.remaining.compactions
            || required(self.spendable.writer_epoch, successor.writer_epoch)?
                > self.remaining.writer_epoch
            || required(self.spendable.compactor_epoch, successor.compactor_epoch)?
                > self.remaining.compactor_epoch
            || required(self.spendable.sequence, successor.sequence)? > self.remaining.sequence
            || required(self.spendable.wal, successor.wal)? > self.remaining.wal
            || required(self.spendable.sorted_run, successor.sorted_run)?
                > self.remaining.sorted_run
        {
            return None;
        }
        self.successor = Some(successor);
        Some(())
    }

    fn take(&mut self, counter: IdCounter, amount: u64) -> Option<()> {
        let (remaining, spendable, floor) = match counter {
            IdCounter::ManifestRevision => (
                &mut self.remaining.manifest,
                &mut self.spendable.manifest,
                self.successor.map_or(0, |reserve| reserve.manifest),
            ),
            IdCounter::CompactionsRevision => (
                &mut self.remaining.compactions,
                &mut self.spendable.compactions,
                self.successor.map_or(0, |reserve| reserve.compactions),
            ),
            IdCounter::WriterEpoch => (
                &mut self.remaining.writer_epoch,
                &mut self.spendable.writer_epoch,
                self.successor.map_or(0, |reserve| reserve.writer_epoch),
            ),
            IdCounter::CompactorEpoch => (
                &mut self.remaining.compactor_epoch,
                &mut self.spendable.compactor_epoch,
                self.successor.map_or(0, |reserve| reserve.compactor_epoch),
            ),
            IdCounter::SequenceRows => (
                &mut self.remaining.sequence,
                &mut self.spendable.sequence,
                self.successor.map_or(0, |reserve| reserve.sequence),
            ),
            IdCounter::WalId => (
                &mut self.remaining.wal,
                &mut self.spendable.wal,
                self.successor.map_or(0, |reserve| reserve.wal),
            ),
            IdCounter::SortedRunId => (
                &mut self.remaining.sorted_run,
                &mut self.spendable.sorted_run,
                self.successor.map_or(0, |reserve| reserve.sorted_run),
            ),
        };
        let next = remaining.checked_sub(amount)?;
        let next_spendable = spendable.checked_sub(amount)?;
        if next < floor {
            return None;
        }
        *remaining = next;
        *spendable = next_spendable;
        Some(())
    }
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

    fn fits(self, reserve: Cost, remaining: u64, stop: Cost) -> bool {
        u64::try_from(reserve.objects).is_ok_and(|n| n <= remaining)
            && self
                .add(reserve)
                .is_some_and(|bound| bound.objects < stop.objects && bound.bytes < stop.bytes)
    }

    fn below(self, limit: Cost) -> bool {
        self.objects < limit.objects && self.bytes < limit.bytes
    }

    pub fn pressure(self) -> bool {
        !self.below(PRESSURE)
    }
}

#[derive(Debug)]
struct Pool {
    calls: usize,
    puts: Cost,
}

impl Pool {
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
    terminal_wal: Option<u64>,
    attempts: u64,
    phase: Phase,
    dispatched: Cost,
    remaining_ids: u64,
    ids: Option<IdLedger>,
    startup_tail: u64,
    ready_tail: u64,
    ordinary_ids: u64,
    ordinary_spent: u64,
    startup_complete: bool,
    successor_puts: u64,
    cleanup_manifest_allowed: bool,
    cleanup_manifest_puts: u8,
    cleanup_gc_manifest_puts: u8,
    cleanup_gc_compactions_puts: u8,
    ready_recovery: usize,
    confirmed: Cost,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pending_denial: Option<(usize, u64, u64, bool)>,
    work_denied: bool,
    control_denied: bool,
}

impl Ledger {
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    fn pool_obs(&self, budget_id: usize, control: bool) -> super::recovery_dispatch::BudgetPoolObs {
        let pool = if control { &self.control } else { &self.work };
        let append_state = match self.append {
            Append::Closed => "Closed".to_owned(),
            Append::Fence(id) => format!("Fence({id})"),
            Append::Batch { id, max_bytes } => format!("Batch({id},{max_bytes})"),
        };
        super::recovery_dispatch::BudgetPoolObs {
            budget_id,
            control,
            calls: pool.calls,
            put_objects: u64::try_from(pool.puts.objects).unwrap(),
            put_bytes: pool.puts.bytes,
            attempts: self.attempts,
            dispatched_objects: u64::try_from(self.dispatched.objects).unwrap(),
            dispatched_bytes: self.dispatched.bytes,
            confirmed_objects: u64::try_from(self.confirmed.objects).unwrap(),
            confirmed_bytes: self.confirmed.bytes,
            append_state,
            cleanup_manifest_allowed: self.cleanup_manifest_allowed,
            cleanup_manifest_puts: self.cleanup_manifest_puts,
            cleanup_gc_manifest_puts: self.cleanup_gc_manifest_puts,
            cleanup_gc_compactions_puts: self.cleanup_gc_compactions_puts,
            ordinary_spent: self.ordinary_spent,
            ordinary_ids: self.ordinary_ids,
            successor_puts: self.successor_puts,
            remaining_ids: self.remaining_ids,
            startup_complete: self.startup_complete,
            work_denied: self.work_denied,
            control_denied: self.control_denied,
        }
    }

    fn take_id(ids: &mut Option<IdLedger>, counter: IdCounter, amount: u64) -> Option<()> {
        if let Some(ids) = ids {
            ids.take(counter, amount)?;
        }
        Some(())
    }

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
        let mut ids = self.ids;
        if key.starts_with("manifest/") && bytes > MAX_MANIFEST_BYTES {
            return None;
        }
        let fixed_gc_boundary = matches!(
            key.split_once('/'),
            Some(("gc", "manifest.boundary" | "compactions.boundary"))
        );
        let cleanup = matches!(self.phase, Phase::Cleanup);
        match key.split_once('/')? {
            ("wal", name) if !control && bytes <= MIB => {
                Self::take_id(&mut ids, IdCounter::WalId, 1)?;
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
            ("gc", "manifest.boundary")
                if control
                    && (!cleanup
                        || (bytes <= GC_BOUNDARY_MAX_BYTES / 2
                            && self.cleanup_gc_manifest_puts == 0)) =>
            {
                pool.take(cost)?;
                if cleanup {
                    self.cleanup_gc_manifest_puts = 1;
                }
            }
            ("gc", "compactions.boundary")
                if control
                    && (!cleanup
                        || (bytes <= GC_BOUNDARY_MAX_BYTES / 2
                            && self.cleanup_gc_compactions_puts == 0)) =>
            {
                pool.take(cost)?;
                if cleanup {
                    self.cleanup_gc_compactions_puts = 1;
                }
            }
            ("manifest", _)
                if control
                    && (!cleanup
                        || (self.cleanup_manifest_allowed && self.cleanup_manifest_puts == 0)) =>
            {
                Self::take_id(&mut ids, IdCounter::ManifestRevision, 1)?;
                pool.take(cost)?;
                if cleanup {
                    self.cleanup_manifest_puts = 1;
                }
            }
            ("manifest", _) if !control => {
                Self::take_id(&mut ids, IdCounter::ManifestRevision, 1)?;
                pool.take(cost)?;
            }
            ("compactions", _) if !control => {
                Self::take_id(&mut ids, IdCounter::CompactionsRevision, 1)?;
                // With one concurrent compaction, a metadata revision can
                // announce at most one new destination run. Reserve before
                // dispatch because the worker can allocate it immediately.
                Self::take_id(&mut ids, IdCounter::SortedRunId, 1)?;
                pool.take(cost)?;
            }
            ("compacted", _) if !control => {
                pool.take(cost)?;
            }
            _ => return None,
        }
        let dispatched = self.dispatched.add(cost)?;
        let successor_puts = if fixed_gc_boundary {
            self.successor_puts
        } else {
            self.successor_puts.checked_add(1)?
        };
        let ordinary_spent = if self.startup_complete && !fixed_gc_boundary {
            self.ordinary_spent.checked_add(1)?
        } else {
            self.ordinary_spent
        };
        let tail = if self.startup_complete {
            self.ready_tail
        } else {
            self.startup_tail
        };
        if !fixed_gc_boundary
            && matches!(self.phase, Phase::Writer { .. })
            && ((self.startup_complete && ordinary_spent > self.ordinary_ids)
                || self.remaining_ids.checked_sub(successor_puts)? < tail)
        {
            return None;
        }
        self.dispatched = dispatched;
        self.ids = ids;
        self.successor_puts = successor_puts;
        self.ordinary_spent = ordinary_spent;
        Some(())
    }
}

#[derive(Debug, Clone)]
pub(super) struct Budget {
    limits: &'static Limits,
    ledger: Arc<Mutex<Ledger>>,
    control: bool,
}

#[derive(Clone, Copy)]
struct Activation {
    inventory: Cost,
    last: u64,
    maintenance: bool,
    remaining: u64,
    files: usize,
    terminal: bool,
    fresh: bool,
    prior_drains: Option<u64>,
    prior_continuation: super::recovery_tail::Continuation,
    continuation: super::recovery_tail::Continuation,
    successor_floor: Option<u64>,
    cleanup_manifest: bool,
}

impl Budget {
    pub fn transition_continuation(
        continuation: super::recovery_tail::Continuation,
        maintenance: bool,
        files: usize,
    ) -> super::recovery_tail::Continuation {
        use super::recovery_tail::Continuation::{High, Low};
        if maintenance {
            if files > 66 { High } else { Low }
        } else {
            continuation
        }
    }

    pub fn continuation_requires_drain(
        continuation: super::recovery_tail::Continuation,
        ready_tail: u64,
    ) -> bool {
        continuation == super::recovery_tail::Continuation::High || ready_tail == LOW_DRAIN_TAIL
    }

    pub fn normalize_normal_tail(
        continuation: super::recovery_tail::Continuation,
        files: usize,
        ready_tail: u64,
    ) -> u64 {
        if continuation == super::recovery_tail::Continuation::Normal
            && files <= 62
            && matches!(ready_tail, NORMAL_64_READY_TAIL | HIGH_DRAIN_ENTRY_TAIL)
        {
            NORMAL_FRESH_READY_TAIL
        } else {
            ready_tail
        }
    }

    pub fn low_manifest_retry(
        files: usize,
        ownerless_fences: u64,
        manifest_gaps: u64,
        continuation: super::recovery_tail::Continuation,
        ready_tail: u64,
    ) -> bool {
        let Some(total) = ownerless_fences.checked_add(manifest_gaps) else {
            return false;
        };
        // The 63–68 file recovery schedules have separate stock/drain rules.
        files <= 62
            && (1..=LOW_MANIFEST_ONLY_GAPS).contains(&total)
            && continuation == super::recovery_tail::Continuation::Low
            && (1..=LOW_READY_TAIL).contains(&ready_tail)
    }

    pub fn low_recomputes_tail(
        continuation: super::recovery_tail::Continuation,
        ready_tail: u64,
    ) -> bool {
        continuation == super::recovery_tail::Continuation::Low
            && (ready_tail < 2 * RECOVERY.objects as u64
                || (LOW_STOCK_ADMISSION_TAIL..=LOW_READY_TAIL).contains(&ready_tail))
    }

    pub fn normal_recomputes_tail(
        continuation: super::recovery_tail::Continuation,
        files: usize,
        ready_tail: u64,
    ) -> bool {
        continuation == super::recovery_tail::Continuation::Normal
            && (63..=66).contains(&files)
            && ready_tail == NORMAL_FRESH_READY_TAIL
    }

    pub fn normal_fence_only_gap(
        continuation: super::recovery_tail::Continuation,
        files: usize,
        ready_tail: u64,
    ) -> bool {
        continuation == super::recovery_tail::Continuation::Normal
            && files == 67
            && matches!(ready_tail, NORMAL_FRESH_READY_TAIL | NORMAL_64_READY_TAIL)
    }

    pub fn reserve_continuation(
        prior: super::recovery_tail::Continuation,
        target: super::recovery_tail::Continuation,
        maintenance: bool,
    ) -> super::recovery_tail::Continuation {
        if maintenance && prior == super::recovery_tail::Continuation::High {
            prior
        } else {
            target
        }
    }

    pub(super) fn attach_ids(&self, highwater: IdHighwater, demand: IdDemand) -> Outcome<()> {
        let ids = IdLedger::admitted(highwater, demand)?;
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        if ledger.ids.is_some() || ledger.work_denied {
            return Err("invalid identifier admission".into());
        }
        ledger.ids = Some(ids);
        Ok(())
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn ms148_ledger(&self) -> Outcome<serde_json::Value> {
        // A no-flush shutdown can log a worker error without returning it.
        self.check()?;
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let ids = ledger.ids.ok_or("missing identifier admission")?;
        Ok(serde_json::json!({
            "remaining": ids.remaining, "spendable": ids.spendable, "successor": ids.successor,
            "pending_denial": ledger.pending_denial,
            "dispatched": [ledger.dispatched.objects, ledger.dispatched.bytes],
            "confirmed": [ledger.confirmed.objects, ledger.confirmed.bytes],
            "attempts": ledger.attempts, "successor_puts": ledger.successor_puts,
            "work": [ledger.work.calls, ledger.work.puts.objects, ledger.work.puts.bytes],
            "control": [ledger.control.calls, ledger.control.puts.objects, ledger.control.puts.bytes],
            "terminal_wal": ledger.terminal_wal, "ready_tail": ledger.ready_tail,
        }))
    }

    /// Detailed read-only pool headroom and in-flight exposure snapshot for MS-153A.2.
    /// Exposure is `dispatched - confirmed` (checked, fails closed on underflow).
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn observe_pool_headroom(&self) -> Outcome<ObservePoolHeadroom> {
        self.check()?;
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let exposure_objects = ledger
            .dispatched
            .objects
            .checked_sub(ledger.confirmed.objects)
            .ok_or("exposure objects underflow")?;
        let exposure_bytes = ledger
            .dispatched
            .bytes
            .checked_sub(ledger.confirmed.bytes)
            .ok_or("exposure bytes underflow")?;
        Ok(ObservePoolHeadroom {
            work_calls: ledger.work.calls,
            control_calls: ledger.control.calls,
            work_put_objects: ledger.work.puts.objects,
            work_put_bytes: ledger.work.puts.bytes,
            control_put_objects: ledger.control.puts.objects,
            control_put_bytes: ledger.control.puts.bytes,
            exposure_objects,
            exposure_bytes,
            work_denied: ledger.work_denied,
            control_denied: ledger.control_denied,
        })
    }

    /// Test-only helper to inject raw dispatched/confirmed counters for underflow controls.
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn set_test_exposure_raw(
        &self,
        dispatched_objects: usize,
        dispatched_bytes: u64,
        confirmed_objects: usize,
        confirmed_bytes: u64,
    ) -> Outcome<()> {
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        ledger.dispatched.objects = dispatched_objects;
        ledger.dispatched.bytes = dispatched_bytes;
        ledger.confirmed.objects = confirmed_objects;
        ledger.confirmed.bytes = confirmed_bytes;
        Ok(())
    }

    /// Test-only helper to set pool headroom for exact and one-short boundary verification.
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn set_test_observe_headroom(
        &self,
        work_calls: usize,
        control_calls: usize,
        work_put_objects: usize,
        work_put_bytes: u64,
    ) -> Outcome<()> {
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        ledger.work.calls = work_calls;
        ledger.control.calls = control_calls;
        ledger.work.puts.objects = work_put_objects;
        ledger.work.puts.bytes = work_put_bytes;
        Ok(())
    }

    pub(super) fn reserve_builder(&self) -> Outcome<()> {
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let ids = ledger.ids.as_mut().ok_or("missing identifier admission")?;
        ids.take(IdCounter::WriterEpoch, 1)
            .and_then(|()| ids.take(IdCounter::CompactorEpoch, 1))
            .ok_or_else(|| "identifier reserve".into())
    }

    pub(super) fn check_sequence_rows(&self, rows: usize) -> Outcome<()> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let mut ids = ledger.ids.ok_or("missing identifier admission")?;
        ids.take(IdCounter::SequenceRows, u64::try_from(rows)?)
            .ok_or_else(|| "MS-147 sequence identifier reserve".into())
    }

    pub(super) fn reserve_sequence_rows(&self, rows: usize) -> Outcome<()> {
        let rows = u64::try_from(rows)?;
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let ids = ledger.ids.as_mut().ok_or("missing identifier admission")?;
        ids.take(IdCounter::SequenceRows, rows)
            .ok_or_else(|| "identifier reserve".into())
    }

    pub fn new(path: &str) -> Self {
        let limits = if path.starts_with("ms147-v1/") {
            &MS147
        } else {
            &LEGACY
        };
        Self {
            limits,
            ledger: Arc::new(Mutex::new(Ledger {
                prefix: format!("{path}/"),
                work: limits.pool(Cost::default()),
                control: limits.pool(Cost::default()),
                append: Append::Closed,
                terminal_wal: None,
                attempts: 0,
                phase: Phase::Preflight,
                dispatched: Cost::default(),
                remaining_ids: 0,
                ids: None,
                startup_tail: 0,
                ready_tail: 0,
                ordinary_ids: 0,
                ordinary_spent: 0,
                startup_complete: false,
                successor_puts: 0,
                cleanup_manifest_allowed: false,
                cleanup_manifest_puts: 0,
                cleanup_gc_manifest_puts: 0,
                cleanup_gc_compactions_puts: 0,
                ready_recovery: 0,
                confirmed: Cost::default(),
                #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
                pending_denial: None,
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

    pub fn credits(&self, inventory: Cost, remaining: u64) -> usize {
        self.recovery_credits(inventory, remaining, false)
    }

    fn recovery_credits(&self, inventory: Cost, remaining: u64, terminal: bool) -> usize {
        let mut reserve = CLEANUP_RESERVE;
        if !terminal {
            let Some(ordinary) = reserve.add(self.limits.ordinary) else {
                return 0;
            };
            reserve = ordinary;
        }
        for count in 0..6 {
            let Some(next) = reserve.add(self.limits.recovery) else {
                return count;
            };
            if !inventory.fits(next, remaining, self.limits.stop) {
                return count;
            }
            reserve = next;
        }
        6
    }

    pub fn minimum(files: usize, maintenance: bool, terminal: bool) -> Option<usize> {
        match (files, maintenance, terminal) {
            (0..=64, false, false) => Some(7),
            (65..=66, false, false) => Some(6),
            (0..=64, true, false) => Some(6),
            (65..=66, true, false) => Some(6),
            (67..=68, true, false) => Some(5),
            (0, false, true) => Some(2),
            (1..=64, false, true) => Some(6),
            (65..=66, false, true) => Some(5),
            (0..=64, true, true) => Some(7),
            (65..=66, true, true) => Some(6),
            (67..=68, true, true) => Some(5),
            _ => None,
        }
    }

    fn drain_retry_minimum(files: usize, prior_drains: u64, terminal: bool) -> Option<usize> {
        if files > 66 && !terminal && prior_drains > 2 {
            return None;
        }
        let minimum = Self::minimum(files, true, terminal)?;
        minimum.checked_sub(usize::try_from(prior_drains).ok()?)
    }

    #[cfg(test)]
    fn successor_tail(
        files: usize,
        maintenance: bool,
        prior_drains: u64,
        terminal: bool,
    ) -> Option<u64> {
        Self::successor_tail_for(files, maintenance, prior_drains, terminal, false)
    }

    #[cfg(test)]
    fn successor_tail_for(
        files: usize,
        maintenance: bool,
        prior_drains: u64,
        terminal: bool,
        fresh: bool,
    ) -> Option<u64> {
        let continuation = Self::transition_continuation(
            super::recovery_tail::Continuation::Normal,
            maintenance,
            files,
        );
        Self::successor_tail_stage(
            files,
            maintenance,
            prior_drains,
            terminal,
            fresh,
            continuation,
            if continuation == super::recovery_tail::Continuation::High
                || (continuation == super::recovery_tail::Continuation::Low && files == 0)
            {
                CONTINUATION_DRAINS
            } else {
                GENERIC_DRAIN_ATTEMPTS
            },
        )
    }

    fn successor_tail_stage(
        files: usize,
        maintenance: bool,
        prior_drains: u64,
        terminal: bool,
        fresh: bool,
        continuation: super::recovery_tail::Continuation,
        max_attempts: u64,
    ) -> Option<u64> {
        if terminal && !maintenance {
            return Some(0);
        }
        if continuation == super::recovery_tail::Continuation::High && !maintenance {
            return None;
        }
        if maintenance {
            if prior_drains >= max_attempts {
                return None;
            }
            let attempts = max_attempts.saturating_sub(prior_drains).max(1);
            let after_drain = match continuation {
                super::recovery_tail::Continuation::High if files > 66 => HIGH_AFTER_DRAIN_TAIL,
                super::recovery_tail::Continuation::High => LOW_AFTER_DRAIN_TAIL,
                super::recovery_tail::Continuation::Normal
                | super::recovery_tail::Continuation::Low => LOW_READY_TAIL,
            };
            return attempts.checked_mul(DRAIN_PUTS)?.checked_add(after_drain);
        }
        if continuation == super::recovery_tail::Continuation::Low {
            return Some(LOW_READY_TAIL);
        }
        match files {
            0..=62 if fresh => Some(NORMAL_FRESH_TAIL),
            0..=62 => Some(NORMAL_OPEN_TAIL),
            63..=64 => Some(NORMAL_64_TAIL),
            65..=66 => Some(NORMAL_66_TAIL),
            _ => None,
        }
    }

    fn low_successor_tail(
        &self,
        inventory: Cost,
        remaining: u64,
        files: usize,
        terminal: bool,
    ) -> Option<u64> {
        if terminal {
            return Some(0);
        }
        let planned = Self::minimum(files, false, false)?.checked_sub(1)?;
        let update_id = remaining.checked_sub(1)?;
        let grants = self.credits(inventory, update_id);
        if grants < planned {
            return None;
        }
        if planned < MIN_CONTINUATION_GRANTS {
            return None;
        }
        u64::try_from(ORDINARY.objects + CLEANUP_RESERVE.objects)
            .ok()?
            .checked_add(
                u64::try_from(RECOVERY.objects)
                    .ok()?
                    .checked_mul(u64::try_from(grants).ok()?)?,
            )
    }

    fn preflight(&self) -> Outcome<MutexGuard<'_, Ledger>> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        if ledger.work_denied || !self.control || !matches!(ledger.phase, Phase::Preflight) {
            return Err("invalid activation".into());
        }
        Ok(ledger)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn cleanup(
        &self,
        inventory: Cost,
        remaining: u64,
        files: usize,
        maintenance: bool,
        prior_drains: u64,
        terminal: bool,
        manifest_prune: bool,
    ) -> Outcome<()> {
        self.cleanup_for(
            inventory,
            remaining,
            files,
            maintenance,
            prior_drains,
            terminal,
            manifest_prune,
            false,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn cleanup_for(
        &self,
        inventory: Cost,
        remaining: u64,
        files: usize,
        maintenance: bool,
        prior_drains: u64,
        terminal: bool,
        manifest_prune: bool,
        fresh: bool,
    ) -> Outcome<()> {
        self.cleanup_stage(
            inventory,
            remaining,
            files,
            maintenance,
            prior_drains,
            terminal,
            manifest_prune,
            fresh,
            Self::transition_continuation(
                super::recovery_tail::Continuation::Normal,
                maintenance,
                files,
            ),
            0,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn cleanup_stage(
        &self,
        inventory: Cost,
        remaining: u64,
        files: usize,
        maintenance: bool,
        prior_drains: u64,
        terminal: bool,
        manifest_prune: bool,
        fresh: bool,
        continuation: super::recovery_tail::Continuation,
        ready_tail: u64,
    ) -> Outcome<()> {
        let successor = if ready_tail > 0 && !maintenance && !terminal {
            Some(ready_tail)
        } else {
            let low_sentinel = maintenance
                && continuation == super::recovery_tail::Continuation::Low
                && ready_tail == LOW_DRAIN_TAIL;
            Self::successor_tail_stage(
                files,
                maintenance,
                prior_drains,
                terminal,
                fresh,
                continuation,
                if continuation == super::recovery_tail::Continuation::High || low_sentinel {
                    CONTINUATION_DRAINS
                } else {
                    GENERIC_DRAIN_ATTEMPTS
                },
            )
        }
        .ok_or("successor reserve")?;
        let required = successor
            .checked_add(if !maintenance && !terminal && ready_tail == 0 {
                u64::try_from(ORDINARY.objects)?
            } else {
                0
            })
            .and_then(|tail| {
                tail.checked_add(if manifest_prune {
                    CLEANUP_MANIFEST_IDS
                } else {
                    0
                })
            })
            .ok_or("successor reserve")?;
        if remaining < required {
            return Err("successor reserve".into());
        }
        let Some(peak) = inventory.add(CLEANUP) else {
            return Err("recovery reserve".into());
        };
        if peak.objects >= self.limits.stop.objects || peak.bytes >= self.limits.stop.bytes {
            return Err("recovery reserve".into());
        }
        let mut ledger = self.preflight()?;
        ledger.phase = Phase::Cleanup;
        ledger.cleanup_manifest_allowed = manifest_prune;
        ledger.control = self.limits.pool(CLEANUP);
        Ok(())
    }

    #[cfg(test)]
    pub fn activate(
        self,
        inventory: Cost,
        last: u64,
        maintenance: bool,
        remaining: u64,
        files: usize,
        terminal: bool,
    ) -> Outcome<Self> {
        let continuation = Self::transition_continuation(
            super::recovery_tail::Continuation::Normal,
            maintenance,
            files,
        );
        self.activate_inner(Activation {
            inventory,
            last,
            maintenance,
            remaining,
            files,
            terminal,
            fresh: false,
            prior_drains: None,
            prior_continuation: super::recovery_tail::Continuation::Normal,
            continuation,
            successor_floor: None,
            cleanup_manifest: false,
        })
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn activate_stage(
        self,
        inventory: Cost,
        last: u64,
        maintenance: bool,
        remaining: u64,
        files: usize,
        terminal: bool,
        continuation: super::recovery_tail::Continuation,
    ) -> Outcome<Self> {
        self.activate_inner(Activation {
            inventory,
            last,
            maintenance,
            remaining,
            files,
            terminal,
            fresh: false,
            prior_drains: None,
            prior_continuation: continuation,
            continuation,
            successor_floor: None,
            cleanup_manifest: false,
        })
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn activate_transition(
        self,
        inventory: Cost,
        last: u64,
        maintenance: bool,
        remaining: u64,
        files: usize,
        terminal: bool,
        continuation: super::recovery_tail::Continuation,
        activation_continuation: super::recovery_tail::Continuation,
        prior_tail: u64,
    ) -> Outcome<Self> {
        self.activate_transition_with_cleanup(
            inventory,
            last,
            maintenance,
            remaining,
            files,
            terminal,
            continuation,
            activation_continuation,
            prior_tail,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn activate_transition_with_cleanup(
        self,
        inventory: Cost,
        last: u64,
        maintenance: bool,
        remaining: u64,
        files: usize,
        terminal: bool,
        continuation: super::recovery_tail::Continuation,
        activation_continuation: super::recovery_tail::Continuation,
        prior_tail: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        if Self::transition_continuation(continuation, maintenance, files)
            != activation_continuation
        {
            return Err("invalid recovery continuation".into());
        }
        let successor_floor = if !terminal && prior_tail > 0 {
            Some(Self::normalize_normal_tail(continuation, files, prior_tail))
        } else {
            None
        };
        self.activate_inner(Activation {
            inventory,
            last,
            maintenance,
            remaining,
            files,
            terminal,
            fresh: false,
            prior_drains: None,
            prior_continuation: continuation,
            continuation: activation_continuation,
            successor_floor,
            cleanup_manifest,
        })
    }

    pub fn activate_fresh(
        self,
        inventory: Cost,
        last: u64,
        remaining: u64,
        files: usize,
    ) -> Outcome<Self> {
        self.activate_inner(Activation {
            inventory,
            last,
            maintenance: false,
            remaining,
            files,
            terminal: false,
            fresh: true,
            prior_drains: None,
            prior_continuation: super::recovery_tail::Continuation::Normal,
            continuation: super::recovery_tail::Continuation::Normal,
            successor_floor: None,
            cleanup_manifest: false,
        })
    }

    #[cfg(test)]
    pub fn activate_drain_retry(
        self,
        inventory: Cost,
        last: u64,
        remaining: u64,
        files: usize,
        prior_drains: u64,
        terminal: bool,
    ) -> Outcome<Self> {
        self.activate_drain_retry_stage(
            inventory,
            last,
            remaining,
            files,
            prior_drains,
            terminal,
            super::recovery_tail::Continuation::Normal,
            Self::transition_continuation(super::recovery_tail::Continuation::Normal, true, files),
            0,
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn activate_drain_retry_stage(
        self,
        inventory: Cost,
        last: u64,
        remaining: u64,
        files: usize,
        prior_drains: u64,
        terminal: bool,
        continuation: super::recovery_tail::Continuation,
        activation_continuation: super::recovery_tail::Continuation,
        prior_tail: u64,
    ) -> Outcome<Self> {
        self.activate_drain_retry_stage_with_cleanup(
            inventory,
            last,
            remaining,
            files,
            prior_drains,
            terminal,
            continuation,
            activation_continuation,
            prior_tail,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn activate_drain_retry_stage_with_cleanup(
        self,
        inventory: Cost,
        last: u64,
        remaining: u64,
        files: usize,
        prior_drains: u64,
        terminal: bool,
        continuation: super::recovery_tail::Continuation,
        activation_continuation: super::recovery_tail::Continuation,
        prior_tail: u64,
        cleanup_manifest: bool,
    ) -> Outcome<Self> {
        if Self::transition_continuation(continuation, true, files) != activation_continuation {
            return Err("invalid recovery continuation".into());
        }
        self.activate_inner(Activation {
            inventory,
            last,
            maintenance: true,
            remaining,
            files,
            terminal,
            fresh: false,
            prior_drains: Some(prior_drains),
            prior_continuation: continuation,
            continuation: activation_continuation,
            successor_floor: (prior_tail > 0).then_some(prior_tail),
            cleanup_manifest,
        })
    }

    fn activate_inner(self, admission: Activation) -> Outcome<Self> {
        let Activation {
            inventory,
            last,
            maintenance,
            remaining,
            files,
            terminal,
            fresh,
            prior_drains,
            prior_continuation,
            continuation,
            successor_floor,
            cleanup_manifest,
        } = admission;
        // High's persisted tail explicitly funds three Low-transition drains;
        // do not charge the generic six-grant horizon a second time.
        let high_to_low = maintenance
            && !terminal
            && prior_continuation == super::recovery_tail::Continuation::High
            && files <= 1;
        let low_sentinel = maintenance
            && !terminal
            && prior_continuation == super::recovery_tail::Continuation::Low
            && successor_floor == Some(LOW_DRAIN_TAIL);
        let bounded_drain = high_to_low || low_sentinel;
        let required = if bounded_drain {
            usize::try_from(
                3u64.checked_sub(prior_drains.unwrap_or(0))
                    .ok_or("recovery reserve")?,
            )?
        } else if let Some(prior_drains) = prior_drains {
            Self::drain_retry_minimum(files, prior_drains, terminal)
                .ok_or("invalid recovery suffix")?
        } else {
            Self::minimum(files, maintenance, terminal).ok_or("invalid recovery suffix")?
        };
        let limits = self.limits;
        let current = if maintenance { DRAIN } else { limits.recovery };
        let low = continuation == super::recovery_tail::Continuation::Low && !terminal;
        let low_stock = low && !maintenance;
        let carried_tail = !maintenance && !terminal && successor_floor.is_some();
        let low_terminal = low_stock && !carried_tail;
        let reserve_continuation =
            Self::reserve_continuation(prior_continuation, continuation, maintenance);
        // Keep Low's minimum current-inclusive: its ID tail funds the active
        // grant plus six future recovery grants.
        let after_current = inventory.add(current).ok_or("recovery reserve")?;
        let remaining_after_current = remaining
            .checked_sub(u64::try_from(current.objects)?)
            .ok_or("successor reserve")?;
        let available = if terminal && maintenance {
            self.recovery_credits(after_current, remaining_after_current, true)
                .saturating_add(1)
        } else if terminal {
            self.credits(inventory, remaining)
        } else {
            self.credits(after_current, remaining_after_current)
                .saturating_add(1)
        };
        let successor_tail = if carried_tail {
            successor_floor
        } else if low_stock {
            self.low_successor_tail(inventory, remaining, files, terminal)
        } else {
            Self::successor_tail_stage(
                files,
                maintenance,
                prior_drains.unwrap_or(0),
                terminal,
                fresh,
                reserve_continuation,
                if reserve_continuation == super::recovery_tail::Continuation::High || low_sentinel
                {
                    CONTINUATION_DRAINS
                } else {
                    GENERIC_DRAIN_ATTEMPTS
                },
            )
        }
        .ok_or("successor reserve")?;
        let successor_tail = if carried_tail || maintenance || terminal || low_terminal {
            successor_tail
        } else {
            let interrupted_tail = Self::successor_tail_stage(
                files.checked_add(2).ok_or("successor reserve")?,
                true,
                0,
                false,
                false,
                Self::transition_continuation(
                    continuation,
                    true,
                    files.checked_add(2).ok_or("successor reserve")?,
                ),
                if Self::transition_continuation(
                    continuation,
                    true,
                    files.checked_add(2).ok_or("successor reserve")?,
                ) == super::recovery_tail::Continuation::High
                {
                    CONTINUATION_DRAINS
                } else {
                    GENERIC_DRAIN_ATTEMPTS
                },
            )
            .ok_or("successor reserve")?;
            successor_tail.max(
                u64::try_from(current.objects)?
                    .checked_add(interrupted_tail)
                    .ok_or("successor reserve")?,
            )
        };
        let post_owner_tail = if terminal {
            0
        } else if carried_tail
            && continuation == super::recovery_tail::Continuation::Normal
            && (63..=66).contains(&files)
            && successor_tail == HIGH_DRAIN_ENTRY_TAIL
        {
            HIGH_DRAIN_ENTRY_TAIL
        } else if carried_tail {
            successor_tail
                .checked_sub(
                    u64::try_from(current.objects)?
                        + if successor_tail >= LOW_STOCK_ADMISSION_TAIL {
                            u64::try_from(ORDINARY.objects)?
                        } else {
                            0
                        },
                )
                .ok_or("successor reserve")?
        } else if low_stock {
            successor_tail
                .checked_sub(u64::try_from(ORDINARY.objects)?)
                .ok_or("successor reserve")?
        } else if maintenance {
            if files > 66 {
                HIGH_AFTER_DRAIN_TAIL
            } else if prior_continuation == super::recovery_tail::Continuation::High {
                LOW_AFTER_DRAIN_TAIL
            } else {
                LOW_READY_TAIL
            }
        } else {
            Self::successor_tail_stage(
                files,
                maintenance,
                prior_drains.unwrap_or(0),
                terminal,
                fresh,
                continuation,
                GENERIC_DRAIN_ATTEMPTS,
            )
            .ok_or("successor reserve")?
        };
        let ready_tail = if terminal {
            0
        } else if maintenance || low_stock || carried_tail {
            post_owner_tail
        } else {
            post_owner_tail.saturating_sub(u64::try_from(current.objects)?)
        };
        let max_batch_rows = {
            let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
            super::recovery_tail::prefix_max_batch_rows(&ledger.prefix)
        };
        let successor_ids = if terminal {
            None
        } else if low_stock {
            Some(IdDemand::low_successor_for_tail(
                max_batch_rows,
                post_owner_tail,
                cleanup_manifest,
            )?)
        } else if maintenance {
            if files > 66 {
                Some(IdDemand::high(max_batch_rows, post_owner_tail, 0)?)
            } else if prior_continuation == super::recovery_tail::Continuation::High {
                Some(IdDemand::low_for_tail_with_cleanup(
                    max_batch_rows,
                    post_owner_tail,
                    false,
                )?)
            } else {
                Some(IdDemand::low_successor_for_tail(
                    max_batch_rows,
                    post_owner_tail,
                    false,
                )?)
            }
        } else if fresh {
            Some(IdDemand::normal_for_tail_with_cleanup(
                max_batch_rows,
                ready_tail,
                64,
                cleanup_manifest,
            )?)
        } else if (63..=66).contains(&files) {
            Some(IdDemand::normal_for_tail_with_cleanup(
                max_batch_rows,
                ready_tail,
                files,
                cleanup_manifest,
            )?)
        } else if matches!(
            ready_tail,
            LOW_DRAIN_TAIL | LOW_REOPEN_TAIL | LOW_AFTER_DRAIN_TAIL
        ) {
            Some(IdDemand::low_for_tail_with_cleanup(
                max_batch_rows,
                ready_tail,
                false,
            )?)
        } else {
            None
        };
        let ordinary_ids = if maintenance {
            0
        } else {
            u64::try_from(ORDINARY.objects)?
        };
        let ordinary_reserve = if low_terminal || terminal || carried_tail {
            0
        } else {
            ordinary_ids
        };
        let admission_tail = if low_terminal {
            u64::try_from(current.objects)?
                .checked_add(successor_tail)
                .ok_or("successor reserve")?
        } else {
            successor_tail
        };
        let cleanup_slack = if !maintenance && !terminal && !fresh && !carried_tail {
            CLEANUP_MANIFEST_IDS
        } else {
            0
        };
        if remaining
            < admission_tail
                .checked_add(ordinary_reserve)
                .and_then(|tail| tail.checked_add(cleanup_slack))
                .ok_or("successor reserve")?
        {
            return Err("successor reserve".into());
        }
        let minimum_grants = if bounded_drain {
            1
        } else {
            MIN_CONTINUATION_GRANTS
        };
        if required < minimum_grants && !terminal {
            return Err("recovery reserve".into());
        }
        // The first grant is this activation. Keep only the remaining grants
        // in the live ledger so a retry cannot spend the same slot twice.
        let future_attempts = required.checked_sub(1).ok_or("recovery reserve")?;
        let ready_recovery = future_attempts;
        let attempts = limits
            .recovery
            .objects
            .checked_mul(future_attempts)
            .ok_or("recovery reserve")?;
        let bytes = limits
            .recovery
            .bytes
            .checked_mul(u64::try_from(future_attempts)?)
            .ok_or("recovery reserve")?;
        let mut reserve = Cost {
            objects: current
                .objects
                .checked_add(attempts)
                .and_then(|n| n.checked_add(ORDINARY.objects))
                .and_then(|n| n.checked_add(CLEANUP_RESERVE.objects))
                .ok_or("recovery reserve")?,
            bytes: current
                .bytes
                .checked_add(bytes)
                .and_then(|n| n.checked_add(limits.ordinary.bytes))
                .and_then(|n| n.checked_add(CLEANUP_RESERVE.bytes))
                .ok_or("recovery reserve")?,
        };
        if !maintenance && !terminal && continuation != super::recovery_tail::Continuation::High {
            let downstream = match files {
                63..=64 => Some(Cost {
                    objects: limits.high_drain().objects + 2 * limits.recovery.objects,
                    bytes: limits.high_drain().bytes + 2 * limits.recovery.bytes,
                }),
                65..=66 => Some(Cost {
                    objects: limits.high_drain().objects + limits.recovery.objects,
                    bytes: limits.high_drain().bytes + limits.recovery.bytes,
                }),
                _ => None,
            };
            if let Some(downstream) = downstream {
                reserve.objects = reserve.objects.max(downstream.objects);
                reserve.bytes = reserve.bytes.max(downstream.bytes);
            }
        }
        let admitted = available >= required && inventory.fits(reserve, remaining, limits.stop);
        let recovery_only = terminal
            && (if maintenance {
                available
            } else {
                self.recovery_credits(inventory, remaining, true)
            }) >= required
            && inventory.fits(
                Cost {
                    objects: current
                        .objects
                        .checked_add(attempts)
                        .and_then(|n| n.checked_add(CLEANUP_RESERVE.objects))
                        .ok_or("recovery reserve")?,
                    bytes: current
                        .bytes
                        .checked_add(bytes)
                        .and_then(|n| n.checked_add(CLEANUP_RESERVE.bytes))
                        .ok_or("recovery reserve")?,
                },
                remaining,
                limits.stop,
            );
        if !admitted && !recovery_only {
            return Err("recovery reserve".into());
        }
        {
            let mut ledger = self.preflight()?;
            if let (Some(ids), Some(successor)) = (&mut ledger.ids, successor_ids) {
                ids.reserve_successor(successor)
                    .ok_or("identifier successor reserve")?;
            }
            ledger.phase = if maintenance {
                Phase::Maintenance
            } else {
                ledger.append = Append::Fence(last.checked_add(1).ok_or("WAL overflow")?);
                Phase::Writer { remaining }
            };
            ledger.ready_recovery = ready_recovery;
            ledger.remaining_ids = remaining;
            ledger.startup_tail = if terminal {
                0
            } else if low_terminal {
                successor_tail
            } else {
                successor_tail.saturating_sub(u64::try_from(current.objects)?)
            };
            ledger.ready_tail = ready_tail;
            ledger.ordinary_ids = ordinary_ids;
            ledger.startup_complete = false;
            ledger.work = if super::online_prefix(&ledger.prefix) {
                // Budget each partial startup even before the head is readable.
                let cost = if maintenance {
                    limits.drain
                } else {
                    limits.open
                };
                limits.pool(cost)
            } else {
                limits.pool(Cost {
                    objects: RECOVERY_WORK_PUTS,
                    bytes: 3 * MIB,
                })
            };
            ledger.control = if super::online_prefix(&ledger.prefix) {
                if maintenance {
                    limits.pool(Cost::default())
                } else {
                    limits.pool(limits.gc)
                }
            } else {
                limits.pool(Cost {
                    objects: CONTROL_PUTS,
                    bytes: MIB / 2,
                })
            };
        }
        Ok(Self {
            control: false,
            ..self
        })
    }

    // INV-07. An automatic launch must leave a paid interruption and the selected successor.
    pub(super) fn check_automatic(
        &self,
        inventory: Cost,
        files: usize,
        drain: bool,
        gap: u64,
        versions_left: usize,
    ) -> Outcome<()> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let mut ids = ledger.ids.ok_or("missing online identifiers")?;
        let required = if drain {
            if files > 66 {
                // First High owes six grants even where the older standalone guard checks five.
                let reserve = match gap {
                    0 => self.limits.high_drain(),
                    1 => self
                        .limits
                        .high_drain()
                        .sub(self.limits.recovery)
                        .ok_or("High reserve")?,
                    _ => return Err("explicit recovery required".into()),
                };
                if !inventory.fits(reserve, u64::MAX, self.limits.stop) {
                    return Err("explicit recovery required".into());
                }
            }
            IdDemand::drain_step().mul(2)?
        } else {
            // An ownerless stock fence and a complete stock round, including cancellation,
            // six possible Snapshot/Tail acknowledgements and the first data WAL.
            let reserve = self
                .limits
                .headroom()
                .add(self.limits.recovery)
                .and_then(|c| c.add(self.limits.recovery))
                .ok_or("stock reserve")?;
            use super::recovery_tail::MS147_ACKS as ACKS;
            use super::recovery_tail::{MS147_MAX_BATCH_ROWS, MS147_MAX_ORDINARY_DATA_VERSIONS};
            const VERSIONS: usize =
                super::state::MS147_SOURCE_ROWS + 1 + ACKS + MS147_MAX_ORDINARY_DATA_VERSIONS;
            // Low stage adds one more sequence row for the owner.
            const _: () = assert!(VERSIONS <= MS147_MAX_BATCH_ROWS);
            if files > 62
                || versions_left < VERSIONS
                || !inventory.fits(reserve, u64::MAX, self.limits.stop)
            {
                return Err("explicit recovery required".into());
            }
            let stock = IdDemand::low_stage(MS147_MAX_BATCH_ROWS, 1, 0)?;
            stock.plus(IdDemand::ownerless_fence())?.plus(IdDemand {
                wal_ids: 1 + u64::try_from(ACKS)?,
                ..IdDemand::default()
            })?
        };
        for (counter, amount) in [
            (IdCounter::ManifestRevision, required.manifest_revisions),
            (
                IdCounter::CompactionsRevision,
                required.compactions_revisions,
            ),
            (IdCounter::WriterEpoch, required.writer_epochs),
            (IdCounter::CompactorEpoch, required.compactor_epochs),
            (IdCounter::SequenceRows, required.sequence_rows),
            (IdCounter::WalId, required.wal_ids),
            (IdCounter::SortedRunId, required.sorted_run_ids),
        ] {
            ids.take(counter, amount)
                .ok_or("explicit recovery required")?;
        }
        Ok(())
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

    pub(super) fn effective_exposure(&self, before: Cost, inventory: Cost) -> Outcome<Cost> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        ledger
            .dispatched
            .sub(before)
            .and_then(|debt| inventory.add(debt))
            .ok_or_else(|| "storage accounting".into())
    }

    pub(super) fn pool_snapshot(&self) -> Outcome<(usize, Cost, usize, Cost)> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        Ok((
            ledger.control.calls,
            ledger.control.puts,
            ledger.work.calls,
            ledger.work.puts,
        ))
    }

    // Prospectively verify that the active ordinary grant can fund one bounded
    // preventive maintenance episode without extra grant cycling or pool borrowing.
    pub(super) fn check_preventive_funding(
        &self,
        before: Cost,
        inventory: Cost,
        max_polls: usize,
    ) -> Outcome<PreventiveHeadroom> {
        let ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        if !matches!(ledger.phase, Phase::Writer { .. }) {
            return Err("preventive maintenance unfunded: invalid phase".into());
        }
        if ledger.work_denied || ledger.control_denied {
            return Err("preventive maintenance unfunded: budget denied".into());
        }
        let effective = ledger
            .dispatched
            .sub(before)
            .and_then(|debt| inventory.add(debt))
            .ok_or("storage accounting")?;
        if !effective.below(self.limits.pressure) || !effective.below(self.limits.stop) {
            return Err("storage pressure".into());
        }
        let required_calls = preventive_required_calls(max_polls, effective.objects)
            .ok_or("preventive maintenance unfunded: call count overflow")?;
        if ledger.control.calls < required_calls {
            return Err("preventive maintenance unfunded: control calls".into());
        }
        if ledger.control.puts.objects < self.limits.gc.objects
            || ledger.control.puts.bytes < self.limits.gc.bytes
        {
            return Err("preventive maintenance unfunded: GC grant".into());
        }
        if ledger.prefix.starts_with("ms147-v1/") {
            let mut probe = ledger.ids.ok_or("missing online identifiers")?;
            // Reserve up to two manifest revisions for checkpoint prunes inside the 4-PUT GC ceiling.
            probe
                .take(IdCounter::ManifestRevision, 2)
                .ok_or("preventive maintenance unfunded: manifest reserve")?;
        }
        Ok(PreventiveHeadroom {
            effective,
            control_calls: ledger.control.calls,
            control_puts: ledger.control.puts,
            work_calls: ledger.work.calls,
            work_puts: ledger.work.puts,
            work_denied: ledger.work_denied,
            control_denied: ledger.control_denied,
        })
    }

    pub fn ready_tail(&self) -> Outcome<u64> {
        Ok(self
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ready_tail)
    }

    pub fn refresh(&self, before: Cost, inventory: Cost, next: Option<u64>) -> Outcome<()> {
        self.refresh_inner(before, inventory, next, None)
            .map(|_| ())
    }

    // Terminal commands spend a pre-funded WAL slot. Do not replenish
    // background or GC pools until the old intent is durably resolved.
    pub fn terminal_wal(&self) -> Outcome<()> {
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let reserved = ledger.terminal_wal.take().ok_or("missing terminal grant")?;
        let id = match ledger.append {
            Append::Closed => reserved,
            // Reconstituted grant with no pending append in this worker.
            Append::Batch { id, .. } if id.checked_add(1) == Some(reserved) => id,
            _ => return Err("invalid terminal slot".into()),
        };
        ledger.append = Append::Batch {
            id,
            max_bytes: MIB / 2,
        };
        Ok(())
    }

    pub fn refresh_pending(
        &self,
        before: Cost,
        inventory: Cost,
        next: u64,
        replay: u64,
        rows: usize,
    ) -> Outcome<bool> {
        self.refresh_inner(before, inventory, Some(next), Some((replay, rows)))
    }

    fn refresh_inner(
        &self,
        before: Cost,
        inventory: Cost,
        next: Option<u64>,
        pending: Option<(u64, usize)>,
    ) -> Outcome<bool> {
        let mut ledger = self.ledger.lock().map_err(|_| "storage accounting")?;
        let limits = self.limits;
        let effective = ledger
            .dispatched
            .sub(before)
            .and_then(|debt| inventory.add(debt))
            .ok_or("storage accounting")?;
        let Phase::Writer { remaining } = ledger.phase else {
            return Err("invalid refresh".into());
        };
        // GC boundary overwrites release storage but never spend successor IDs.
        let remaining = remaining
            .checked_sub(ledger.successor_puts)
            .ok_or("successor reserve")?;
        let writable_ids = ledger
            .ready_tail
            .checked_add(ledger.ordinary_ids)
            .ok_or("successor reserve")?;
        let future = self.credits(effective, remaining);
        let required = ledger.ready_recovery;
        let reserve = Cost {
            objects: ORDINARY
                .objects
                .checked_add(
                    limits
                        .recovery
                        .objects
                        .checked_mul(future)
                        .ok_or("successor reserve")?,
                )
                .and_then(|n| n.checked_add(CLEANUP_RESERVE.objects))
                .ok_or("successor reserve")?,
            bytes: limits
                .ordinary
                .bytes
                .checked_add(
                    limits
                        .recovery
                        .bytes
                        .checked_mul(u64::try_from(future)?)
                        .ok_or("successor reserve")?,
                )
                .and_then(|n| n.checked_add(CLEANUP_RESERVE.bytes))
                .ok_or("successor reserve")?,
        };
        if self.control
            || ledger.work_denied
            || future < required
            || remaining < ledger.ready_tail
            || remaining < writable_ids
            || remaining < u64::try_from(reserve.objects)?
            || !effective.fits(reserve, u64::MAX, limits.stop)
        {
            return Err("storage pressure".into());
        }
        let online = super::online_prefix(&ledger.prefix);
        if online && !effective.below(limits.pressure) && pending.is_none() {
            return Err("storage pressure".into());
        }
        let max_batch_rows = super::recovery_tail::prefix_max_batch_rows(&ledger.prefix);
        let mut proposed = ledger.ids;
        if ledger.prefix.starts_with("ms147-v1/") {
            let ids = proposed.as_mut().ok_or("missing online identifiers")?;
            ids.fund_service(IdDemand::fresh(max_batch_rows)?.mul(2)?);
            // Probe the entire grant under the lock. Only dispatch consumes IDs.
            let mut probe = *ids;
            if next.is_some() {
                probe
                    .take(IdCounter::WalId, 1)
                    .ok_or("MS-147 WAL identifier reserve")?;
            }
            if pending.is_none() {
                let work = ORDINARY_WORK_PUTS as u64;
                probe
                    .take(IdCounter::ManifestRevision, work + CONTROL_PUTS as u64)
                    .and_then(|()| probe.take(IdCounter::CompactionsRevision, work))
                    .and_then(|()| probe.take(IdCounter::SortedRunId, work))
                    .ok_or("MS-147 metadata identifier reserve")?;
            }
        }
        if let Some((replay, rows)) = pending {
            if !online {
                return Err("wrong budget profile".into());
            }
            let id = next.ok_or("missing pending slot")?;
            let mut ids = proposed.ok_or("missing online identifiers")?;
            let sequence_funded = rows == 0 || ids.fund_pending_rows(rows, max_batch_rows)?;
            if !sequence_funded || !pending_fits(effective, replay, Some(ids), max_batch_rows)? {
                #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
                {
                    ledger.pending_denial =
                        Some((effective.objects, effective.bytes, replay, sequence_funded));
                }
                // Cancellation only. No budget replenishment.
                ledger.append = Append::Batch {
                    id,
                    max_bytes: MIB / 2,
                };
                ledger.terminal_wal = None;
                ledger.startup_complete = true;
                return Ok(false);
            }
            ledger.ids = Some(ids);
            ledger.work = limits.pool(limits.build);
            ledger.control = limits.pool(limits.gc);
            ledger.append = Append::Batch {
                id,
                max_bytes: MIB / 2,
            };
            ledger.terminal_wal = Some(id.checked_add(1).ok_or("terminal WAL overflow")?);
        } else {
            ledger.ids = proposed;
            ledger.work = limits.pool(Cost {
                objects: ORDINARY_WORK_PUTS,
                bytes: limits.ordinary.bytes - 2 * MIB,
            });
            ledger.control = limits.pool(Cost {
                objects: CONTROL_PUTS,
                bytes: MIB,
            });
            ledger.append = next.map_or(Append::Closed, |id| Append::Batch { id, max_bytes: MIB });
            ledger.terminal_wal = None;
        }
        ledger.ordinary_spent = 0;
        ledger.startup_complete = true;
        Ok(pending.is_some())
    }
}

// INV-07. Count interrupted opens, all six drains, terminal and cleanup
// before dispatch, without assuming deletion or a successful checkpoint.
fn pending_fits(
    effective: Cost,
    replay: u64,
    ids: Option<IdLedger>,
    max_batch_rows: usize,
) -> Outcome<bool> {
    let ms147 = max_batch_rows == super::recovery_tail::MS147_MAX_BATCH_ROWS;
    let limits = if ms147 { &MS147 } else { &LEGACY };
    let open = Cost {
        objects: limits.open.objects + limits.gc.objects + 2,
        bytes: limits.open.bytes + limits.gc.bytes + ONLINE_WAL,
    };
    let growth = Cost {
        objects: limits.build.objects
            + limits.gc.objects
            + 2
            + 3 * open.objects
            + 6 * limits.drain.objects
            + CLEANUP_RESERVE.objects
            + 1,
        bytes: limits.build.bytes
            + limits.gc.bytes
            + 2 * ONLINE_WAL
            + 3 * open.bytes
            + 6 * limits.drain.bytes
            + CLEANUP_RESERVE.bytes
            + ONLINE_WAL,
    };
    let projected = effective.add(growth).ok_or("pending storage overflow")?;
    let stock = limits
        .headroom()
        .add(limits.recovery)
        .ok_or("stock reserve")?;
    let terminal = projected
        .add(Cost {
            objects: 2 * open.objects,
            bytes: 2 * open.bytes,
        })
        .ok_or("terminal reserve")?;
    // Six changed Acks, one checkpoint and LIST overlap before ordinary data.
    let turns = if ms147 { 8 } else { 0 };
    let service = terminal
        .add(Cost {
            objects: turns * limits.ordinary.objects,
            bytes: u64::try_from(turns)? * limits.ordinary.bytes,
        })
        .ok_or("service reserve")?;
    if replay > if ms147 { 51 } else { 56 }
        || !projected.fits(stock, u64::MAX, limits.stop)
        || !service.below(limits.pressure)
        || !terminal.fits(limits.headroom(), u64::MAX, limits.stop)
    {
        return Ok(false);
    }
    let mut ids = ids.ok_or("missing online identifiers")?;
    // Require a full fresh horizon beyond these attempts, independently
    // for every physical counter. Preserve the accepted Low successor.
    let max = max_batch_rows;
    let successor = IdDemand::fresh(max)?.mul(2)?;
    let mut installed = ids;
    if ids.reserve_successor(successor).is_none() {
        return Ok(false);
    }
    for (counter, amount) in [
        (IdCounter::WalId, if ms147 { 9 } else { 2 }),
        (
            IdCounter::SequenceRows,
            u64::try_from(max)?.checked_add(1).ok_or("row reserve")?,
        ),
        (
            IdCounter::ManifestRevision,
            if ms147 { 58 + 8 * 119 } else { 32 + 119 },
        ),
        (
            IdCounter::CompactionsRevision,
            if ms147 { 54 + 8 * 111 } else { 23 + 111 },
        ),
        (
            IdCounter::SortedRunId,
            if ms147 { 54 + 8 * 111 } else { 23 + 111 },
        ),
    ] {
        if ids.take(counter, amount).is_none()
            || (ms147 && installed.take(counter, amount).is_none())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Charge for Budget {
    fn charge(&self, put: Option<(&str, u64)>) -> bool {
        let Ok(mut ledger) = self.ledger.lock() else {
            return false;
        };
        if ledger.control_denied || (!self.control && ledger.work_denied) {
            return false;
        }
        let accepted = ledger.charge(self.control, put).is_some();
        #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
        if let Some((key, n)) = put
            && std::env::var_os("MS148_SEVEN_TRACE").is_some()
        {
            let pool = if self.control {
                "control"
            } else if key.contains("/wal/") {
                "wal"
            } else {
                "work"
            };
            eprintln!("PUT {pool} {n} {accepted} {key}");
        }
        if !accepted {
            ledger.deny(self.control);
            return false;
        }
        true
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    fn charge_witnessed(
        &self,
        put: Option<(&str, u64)>,
        attempt_id: u64,
        witness: &dyn super::recovery_dispatch::Witness,
    ) -> bool {
        let Ok(mut ledger) = self.ledger.lock() else {
            return false;
        };
        let budget_id = Arc::as_ptr(&self.ledger) as usize;
        let before = ledger.pool_obs(budget_id, self.control);
        let already_denied = ledger.control_denied || (!self.control && ledger.work_denied);
        let accepted = if already_denied {
            false
        } else {
            let ok = ledger.charge(self.control, put).is_some();
            if !ok {
                ledger.deny(self.control);
            }
            ok
        };
        let after = ledger.pool_obs(budget_id, self.control);
        if let Some((key, n)) = put {
            witness.record_put_charge_decision(
                attempt_id,
                self.control,
                key,
                n,
                accepted,
                already_denied,
                before,
                after,
            );
        }
        accepted
    }

    fn deny(&self) {
        if let Ok(mut ledger) = self.ledger.lock() {
            // Invalid dispatch or response evidence invalidates both pools sharing this ledger.
            ledger.deny(true);
        }
    }

    fn confirmed(&self, bytes: u64) {
        if let Ok(mut ledger) = self.ledger.lock() {
            if let Some(total) = ledger.confirmed.add(Cost { objects: 1, bytes }) {
                ledger.confirmed = total;
                #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                if std::env::var_os("MS148_SEVEN_TRACE").is_some() {
                    eprintln!("CONFIRMED {bytes} {} {}", total.objects, total.bytes);
                }
            } else {
                ledger.deny(self.control);
            }
        }
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    fn confirmed_witnessed(
        &self,
        bytes: u64,
        attempt_id: u64,
        witness: &dyn super::recovery_dispatch::Witness,
    ) {
        if let Ok(mut ledger) = self.ledger.lock() {
            let budget_id = Arc::as_ptr(&self.ledger) as usize;
            let before = ledger.confirmed;
            let denied = if let Some(total) = ledger.confirmed.add(Cost { objects: 1, bytes }) {
                ledger.confirmed = total;
                false
            } else {
                ledger.deny(self.control);
                true
            };
            let after = ledger.confirmed;
            witness.record_put_confirm(
                attempt_id,
                budget_id,
                self.control,
                bytes,
                u64::try_from(before.objects).unwrap(),
                before.bytes,
                u64::try_from(after.objects).unwrap(),
                after.bytes,
                denied,
            );
        }
    }
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
impl Budget {
    pub(super) fn ms153_pool_obs(
        &self,
    ) -> (
        super::recovery_dispatch::BudgetPoolObs,
        super::recovery_dispatch::BudgetPoolObs,
    ) {
        let ledger = self.ledger.lock().unwrap();
        let budget_id = Arc::as_ptr(&self.ledger) as usize;
        (
            ledger.pool_obs(budget_id, false),
            ledger.pool_obs(budget_id, true),
        )
    }

    pub(super) fn ms153_budget_id(&self) -> usize {
        Arc::as_ptr(&self.ledger) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "ms110-v3/bucket";
    const META: &str = "ms110-v3/bucket/manifest/00000000000000000001.manifest";
    const COMPACTION: &str = "ms110-v3/bucket/compactions/00000000000000000001.compactions";
    const COMPACTED: &str = "ms110-v3/bucket/compacted/00000000000000000000000000.sst";
    const COMPACTED_SECOND: &str = "ms110-v3/bucket/compacted/00000000000000000000000000-0001.sst";
    const FENCE: &str = "ms110-v3/bucket/wal/00000000000000000065.sst";
    const OWNER: &str = "ms110-v3/bucket/wal/00000000000000000066.sst";
    const FENCE_NEXT: &str = "ms110-v3/bucket/wal/00000000000000000067.sst";
    const OWNER_NEXT: &str = "ms110-v3/bucket/wal/00000000000000000068.sst";
    const FENCE_THIRD: &str = "ms110-v3/bucket/wal/00000000000000000069.sst";
    const OWNER_THIRD: &str = "ms110-v3/bucket/wal/00000000000000000070.sst";

    fn id_highwater_with_headroom(demand: IdDemand) -> IdHighwater {
        IdHighwater::new(
            u64::MAX - demand.manifest_revisions,
            u64::MAX - demand.compactions_revisions,
            u64::MAX - demand.writer_epochs,
            u64::MAX - demand.compactor_epochs,
            u64::MAX - demand.sequence_rows,
            u64::MAX - demand.wal_ids - demand.wal_lookup_guard,
            u64::from(u32::MAX) - demand.sorted_run_ids,
        )
    }

    fn id_highwater_from_remaining(remaining: IdSpend, wal_guard: u64) -> IdHighwater {
        IdHighwater::new(
            u64::MAX - remaining.manifest,
            u64::MAX - remaining.compactions,
            u64::MAX - remaining.writer_epoch,
            u64::MAX - remaining.compactor_epoch,
            u64::MAX - remaining.sequence,
            u64::MAX - remaining.wal - wal_guard,
            u64::from(u32::MAX) - remaining.sorted_run,
        )
    }

    #[test]
    fn high_suffix_demands_track_each_reviewed_drain_boundary() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let low = IdDemand::low(rows)?;
        let low_1264 = IdDemand::low_for_tail_with_cleanup(rows, LOW_AFTER_DRAIN_TAIL, false)?;
        for (tail, drains, metadata) in [
            (1_637, 9, 6),
            (1_575, 8, 6),
            (1_513, 7, 6),
            (1_451, 6, 6),
            (1_389, 5, 6),
            (1_327, 4, 6),
            (1_264, 3, 5),
        ] {
            let demand = IdDemand::high(rows, tail, 0)?;
            let raw = IdDemand {
                manifest_revisions: low.manifest_revisions
                    + drains * 62
                    + 4 * 62
                    + 2 * 120
                    + metadata,
                compactions_revisions: low.compactions_revisions + drains * 54 + 4 * 54 + 2 * 111,
                writer_epochs: low.writer_epochs + drains + 4,
                compactor_epochs: low.compactor_epochs + drains + 4,
                sequence_rows: low.sequence_rows + drains + 4 + 2 * 120 * rows as u64,
                wal_ids: low.wal_ids + drains + 8 + 240,
                wal_lookup_guard: 128,
                sorted_run_ids: low.sorted_run_ids + drains * 56 + 4 * 56 + 2 * 111,
            };
            let propagated_floor = low_1264.plus(IdDemand::drain_step().mul(drains - 3)?)?;
            let reviewed_floor =
                IdDemand::low_stage(rows, 14, 0)?.plus(IdDemand::drain_step().mul(drains - 3)?)?;
            let expected = raw.max(propagated_floor);
            assert_eq!(demand, expected);
            assert_eq!(demand, demand.max(raw.max(reviewed_floor)));
        }
        let at_1637 = IdDemand::high(rows, 1_637, 0)?;
        assert_eq!(at_1637.manifest_revisions, 7_182);
        assert_eq!(at_1637.compactions_revisions, 6_426);
        assert_eq!(at_1637.writer_epochs, 117);
        assert_eq!(at_1637.compactor_epochs, 45);
        assert_eq!(at_1637.sequence_rows, 190_457);
        assert_eq!(at_1637.wal_ids, 278);
        assert_eq!(at_1637.wal_ids + at_1637.wal_lookup_guard, 406);
        assert_eq!(at_1637.sorted_run_ids, 6_516);
        let at_1451 = IdDemand::high(rows, 1_451, 0)?;
        assert_eq!(at_1451.manifest_revisions, 6_996);
        assert_eq!(at_1451.compactions_revisions, 6_264);
        assert_eq!(at_1451.writer_epochs, 114);
        assert_eq!(at_1451.compactor_epochs, 42);
        assert_eq!(at_1451.sequence_rows, 190_454);
        assert_eq!(at_1451.wal_ids, 275);
        assert_eq!(at_1451.sorted_run_ids, 6_348);
        let at_1264 = IdDemand::high(rows, 1_264, 0)?;
        assert_eq!(at_1264.manifest_revisions, 6_810);
        assert_eq!(at_1264.wal_ids + at_1264.wal_lookup_guard, 400);
        assert!(IdDemand::high(rows, 1_265, 0).is_err());
        assert_eq!(
            IdDemand::high(rows, 1_637, 1)?,
            IdDemand::high(rows, 1_575, 0)?
        );
        assert_eq!(
            IdDemand::high(rows, 1_637, 2)?,
            IdDemand::high(rows, 1_513, 0)?
        );
        assert_eq!(
            IdDemand::high(rows, 1_637, 3)?,
            IdDemand::high(rows, 1_451, 0)?
        );
        Ok(())
    }

    #[test]
    fn low_drain_demands_one_wal_id_per_durable_owner_flush() -> Outcome<()> {
        let low = IdDemand::low(super::super::recovery_tail::MAX_BATCH_ROWS)?;
        for attempts in [1, 3, 6] {
            let demand = IdDemand::low_for_tail_with_drains(
                super::super::recovery_tail::MAX_BATCH_ROWS,
                0,
                attempts,
            )?;
            assert_eq!(demand.wal_ids, low.wal_ids + attempts);
            assert_eq!(demand.sequence_rows, low.sequence_rows + attempts);
        }
        let tail = IdDemand::low_for_tail(super::super::recovery_tail::MAX_BATCH_ROWS, 392)?;
        let tail_with_drain = IdDemand::low_for_tail_with_drains(
            super::super::recovery_tail::MAX_BATCH_ROWS,
            392,
            1,
        )?;
        assert_eq!(
            tail_with_drain.manifest_revisions,
            tail.manifest_revisions + 62
        );
        assert_eq!(
            tail_with_drain.compactions_revisions,
            tail.compactions_revisions + 54
        );
        assert_eq!(tail_with_drain.sorted_run_ids, tail.sorted_run_ids + 56);
        assert_eq!(tail_with_drain.wal_ids, tail.wal_ids + 1);
        let sentinel =
            IdDemand::low_for_tail(super::super::recovery_tail::MAX_BATCH_ROWS, LOW_DRAIN_TAIL)?;
        assert_eq!(sentinel.wal_ids, 105);
        for (prior, remaining) in [(0, 3), (1, 2), (2, 1)] {
            assert_eq!(
                IdDemand::low_drain_attempts(LOW_DRAIN_TAIL, 6, prior)?,
                remaining
            );
        }
        assert!(IdDemand::low_drain_attempts(LOW_DRAIN_TAIL, 6, 3).is_err());
        assert_eq!(IdDemand::low_drain_attempts(392, 6, 2)?, 4);
        let low_709 = IdDemand::low_successor_for_tail(
            super::super::recovery_tail::MAX_BATCH_ROWS,
            LOW_READY_TAIL,
            false,
        )?;
        for attempts in [1, 2, 3] {
            let expected = low_709
                .plus(IdDemand::drain_step().mul(attempts)?)?
                .with_cleanup_manifest(true)?;
            assert_eq!(
                IdDemand::low_for_tail_with_drains(
                    super::super::recovery_tail::MAX_BATCH_ROWS,
                    LOW_DRAIN_TAIL,
                    attempts,
                )?,
                expected
            );
        }
        assert!(
            IdDemand::low_for_tail_with_drains(
                super::super::recovery_tail::MAX_BATCH_ROWS,
                LOW_DRAIN_TAIL,
                4,
            )
            .is_err()
        );
        assert_eq!(IdDemand::terminal_drain().wal_ids, 1);
        Ok(())
    }

    #[test]
    fn low_sentinel_reopen_does_not_reserve_a_prune_id_twice() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let before_prune =
            IdDemand::low_for_tail_with_drains_and_cleanup(rows, LOW_DRAIN_TAIL, 3, true)?;
        let after_prune =
            IdDemand::low_for_tail_with_drains_and_cleanup(rows, LOW_DRAIN_TAIL, 3, false)?;
        assert_eq!(
            before_prune.manifest_revisions,
            after_prune.manifest_revisions + 1
        );
        assert!(IdLedger::admitted(id_highwater_with_headroom(before_prune), before_prune).is_ok());

        let mut ledger =
            IdLedger::admitted(id_highwater_with_headroom(before_prune), before_prune)?;
        ledger
            .take(IdCounter::ManifestRevision, CLEANUP_MANIFEST_IDS)
            .ok_or("checkpoint prune ID")?;
        let remaining = ledger.remaining;
        let retry_highwater = IdHighwater::new(
            u64::MAX - remaining.manifest,
            u64::MAX - remaining.compactions,
            u64::MAX - remaining.writer_epoch,
            u64::MAX - remaining.compactor_epoch,
            u64::MAX - remaining.sequence,
            u64::MAX - remaining.wal - after_prune.wal_lookup_guard,
            u64::from(u32::MAX) - remaining.sorted_run,
        );
        assert!(IdLedger::admitted(retry_highwater, after_prune).is_ok());
        let mut one_manifest_short = retry_highwater;
        one_manifest_short.manifest.0 += 1;
        assert!(IdLedger::admitted(one_manifest_short, after_prune).is_err());

        for tail in [392, LOW_READY_TAIL, LOW_DRAIN_TAIL, LOW_REOPEN_TAIL] {
            let with_prune = IdDemand::low_for_tail_with_cleanup(rows, tail, true)?;
            let without_prune = IdDemand::low_for_tail_with_cleanup(rows, tail, false)?;
            assert_eq!(
                with_prune.manifest_revisions,
                without_prune.manifest_revisions + CLEANUP_MANIFEST_IDS
            );
        }

        let current = IdDemand::low_for_tail_with_cleanup(rows, LOW_STOCK_ADMISSION_TAIL, true)?;
        let next = IdDemand::low_successor_for_tail(rows, 392, true)?;
        let full = current.plus(next)?;
        let control = Budget::new(PATH);
        control.attach_ids(id_highwater_with_headroom(full), current)?;
        control.clone().activate_transition_with_cleanup(
            Cost::default(),
            64,
            false,
            u64::MAX,
            0,
            false,
            super::super::recovery_tail::Continuation::Low,
            super::super::recovery_tail::Continuation::Low,
            0,
            true,
        )?;
        assert_eq!(
            control
                .ledger
                .lock()
                .map_err(|_| "storage accounting")?
                .ids
                .ok_or("missing cleanup successor")?
                .successor
                .ok_or("missing cleanup successor floor")?
                .manifest,
            next.manifest_revisions
        );
        Ok(())
    }

    #[test]
    fn typed_id_admission_checks_each_domain_at_its_exact_boundary() -> Outcome<()> {
        let demand = IdDemand::low(super::super::recovery_tail::MAX_BATCH_ROWS)?;
        let exact = id_highwater_with_headroom(demand);
        assert!(IdLedger::admitted(exact, demand).is_ok());

        for insufficient in [
            IdDemand {
                manifest_revisions: demand.manifest_revisions + 1,
                ..demand
            },
            IdDemand {
                compactions_revisions: demand.compactions_revisions + 1,
                ..demand
            },
            IdDemand {
                writer_epochs: demand.writer_epochs + 1,
                ..demand
            },
            IdDemand {
                compactor_epochs: demand.compactor_epochs + 1,
                ..demand
            },
            IdDemand {
                sequence_rows: demand.sequence_rows + 1,
                ..demand
            },
            IdDemand {
                wal_ids: demand.wal_ids + 1,
                ..demand
            },
            IdDemand {
                sorted_run_ids: demand.sorted_run_ids + 1,
                ..demand
            },
        ] {
            assert!(IdLedger::admitted(exact, insufficient).is_err());
        }
        let without_lookup_guard = IdDemand {
            wal_lookup_guard: 0,
            ..demand
        };
        let wal_capacity = IdHighwater::new(
            u64::MAX - demand.manifest_revisions,
            u64::MAX - demand.compactions_revisions,
            u64::MAX - demand.writer_epochs,
            u64::MAX - demand.compactor_epochs,
            u64::MAX - demand.sequence_rows,
            u64::MAX - demand.wal_ids - demand.wal_lookup_guard + 127,
            u64::from(u32::MAX) - demand.sorted_run_ids,
        );
        assert!(IdLedger::admitted(wal_capacity, without_lookup_guard).is_ok());
        assert!(IdLedger::admitted(wal_capacity, demand).is_err());
        Ok(())
    }

    #[test]
    fn low_manifest_demand_survives_two_manifest_only_gaps() -> Outcome<()> {
        let demand = IdDemand::low(super::super::recovery_tail::MAX_BATCH_ROWS)?;
        assert_eq!(demand.manifest_revisions, 1_288);
        let headroom_exact = IdHighwater::new(
            u64::MAX - demand.manifest_revisions,
            u64::MAX - demand.compactions_revisions,
            u64::MAX - demand.writer_epochs,
            u64::MAX - demand.compactor_epochs,
            u64::MAX - demand.sequence_rows,
            u64::MAX - demand.wal_ids - demand.wal_lookup_guard,
            u64::from(u32::MAX) - demand.sorted_run_ids,
        );
        assert!(IdLedger::admitted(headroom_exact, demand).is_ok());
        let headroom_short = IdHighwater::new(
            u64::MAX - (demand.manifest_revisions - 1),
            u64::MAX - demand.compactions_revisions,
            u64::MAX - demand.writer_epochs,
            u64::MAX - demand.compactor_epochs,
            u64::MAX - demand.sequence_rows,
            u64::MAX - demand.wal_ids - demand.wal_lookup_guard,
            u64::from(u32::MAX) - demand.sorted_run_ids,
        );
        assert!(IdLedger::admitted(headroom_short, demand).is_err());
        let retry = IdDemand::low_for_tail_after_manifest_gaps(
            super::super::recovery_tail::MAX_BATCH_ROWS,
            LOW_STOCK_ADMISSION_TAIL,
            LOW_MANIFEST_ONLY_GAPS,
        )?;
        assert_eq!(retry.manifest_revisions, demand.manifest_revisions - 2);
        assert_eq!(retry.writer_epochs, demand.writer_epochs - 2);
        assert!(IdLedger::admitted(id_highwater_with_headroom(retry), retry).is_ok());
        let mut one_short = id_highwater_with_headroom(retry);
        one_short.writer_epoch.0 += 1;
        assert!(IdLedger::admitted(one_short, retry).is_err());
        Ok(())
    }

    #[test]
    fn low_stage_demand_spends_current_round_and_funds_cold_reopen() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Low;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let current = IdDemand::low_for_tail(rows, LOW_STOCK_ADMISSION_TAIL)?;
        let successor = IdDemand::low_successor_for_tail(rows, 392, false)?;
        let full = current.plus(successor)?;
        assert_eq!(current.manifest_revisions, 1_288);
        assert_eq!(successor.manifest_revisions, 4_968);
        assert_eq!(successor.compactions_revisions, 4_455);
        assert_eq!(successor.writer_epochs, 81);
        assert_eq!(successor.compactor_epochs, 27);
        assert_eq!(successor.sequence_rows, 27 * (rows as u64 + 1));
        assert_eq!(successor.wal_ids, 81);
        assert_eq!(successor.sorted_run_ids, 4_509);

        let budget = Budget::new(PATH);
        budget.attach_ids(id_highwater_with_headroom(full), current)?;
        let writer = budget.clone().activate_transition(
            Cost::default(),
            64,
            false,
            577,
            0,
            false,
            Low,
            Low,
            0,
        )?;
        writer.reserve_builder()?;
        spend_metadata(&writer, &budget, false);
        writer.reserve_sequence_rows(1)?;
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        let spent = writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched;
        assert_eq!(spent.objects, STOCK_PUTS as usize);
        writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .confirmed = spent;
        writer.refresh(writer.before_list()?, spent, Some(67))?;
        assert_eq!(writer.ready_tail()?, 392);
        assert!(writer.charge(Some((COMPACTION, 1))));

        let remaining = budget
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing ID ledger")?
            .remaining;
        assert!(remaining.manifest >= successor.manifest_revisions);
        assert!(remaining.compactions >= successor.compactions_revisions);
        assert!(remaining.writer_epoch >= successor.writer_epochs);
        assert!(remaining.compactor_epoch >= successor.compactor_epochs);
        assert!(remaining.sequence >= successor.sequence_rows);
        assert!(remaining.wal >= successor.wal_ids);
        assert!(remaining.sorted_run >= successor.sorted_run_ids);
        let cold_highwater = IdHighwater::new(
            u64::MAX - remaining.manifest,
            u64::MAX - remaining.compactions,
            u64::MAX - remaining.writer_epoch,
            u64::MAX - remaining.compactor_epoch,
            u64::MAX - remaining.sequence,
            u64::MAX - remaining.wal - successor.wal_lookup_guard,
            u64::from(u32::MAX) - remaining.sorted_run,
        );
        let cold = Budget::new(PATH);
        cold.attach_ids(cold_highwater, successor)?;
        let reopened = cold.clone().activate_transition(
            spent,
            66,
            false,
            u64::MAX,
            0,
            false,
            Low,
            Low,
            392,
        )?;
        reopened.reserve_builder()?;
        spend_metadata(&reopened, &cold, false);
        reopened.reserve_sequence_rows(1)?;
        assert!(reopened.charge(Some((FENCE_NEXT, 0))));
        assert!(reopened.charge(Some((OWNER_NEXT, MIB / 2))));
        let reopened_spent = reopened
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched;
        reopened
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .confirmed = reopened_spent;
        reopened.refresh(reopened.before_list()?, reopened_spent, Some(69))?;
        assert_eq!(reopened.ready_tail()?, 328);

        let reopened_ids = cold
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing reopened IDs")?
            .remaining;
        let third_demand = IdDemand::low_for_tail(rows, 328)?;
        assert_eq!(third_demand.manifest_revisions, 920);
        let third_highwater = IdHighwater::new(
            u64::MAX - reopened_ids.manifest,
            u64::MAX - reopened_ids.compactions,
            u64::MAX - reopened_ids.writer_epoch,
            u64::MAX - reopened_ids.compactor_epoch,
            u64::MAX - reopened_ids.sequence,
            u64::MAX - reopened_ids.wal - third_demand.wal_lookup_guard,
            u64::from(u32::MAX) - reopened_ids.sorted_run,
        );
        let third = Budget::new(PATH);
        third.attach_ids(third_highwater, third_demand)?;
        let third_inventory = spent.add(reopened_spent).ok_or("test inventory")?;
        let third_writer = third.clone().activate_transition(
            third_inventory,
            68,
            false,
            u64::MAX,
            0,
            false,
            Low,
            Low,
            328,
        )?;
        third_writer.reserve_builder()?;
        spend_metadata(&third_writer, &third, false);
        third_writer.reserve_sequence_rows(1)?;
        assert!(third_writer.charge(Some((FENCE_THIRD, 0))));
        assert!(third_writer.charge(Some((OWNER_THIRD, MIB / 2))));
        assert_eq!(third_writer.ready_tail()?, 264);

        let short = |counter| {
            let mut highwater = id_highwater_with_headroom(current);
            match counter {
                IdCounter::ManifestRevision => highwater.manifest.0 += 1,
                IdCounter::CompactionsRevision => highwater.compactions.0 += 1,
                IdCounter::WriterEpoch => highwater.writer_epoch.0 += 1,
                IdCounter::CompactorEpoch => highwater.compactor_epoch.0 += 1,
                IdCounter::SequenceRows => highwater.sequence.0 += 1,
                IdCounter::WalId => highwater.wal.0 += 1,
                IdCounter::SortedRunId => highwater.sorted_run.0 += 1,
            }
            highwater
        };
        for counter in [
            IdCounter::ManifestRevision,
            IdCounter::CompactionsRevision,
            IdCounter::WriterEpoch,
            IdCounter::CompactorEpoch,
            IdCounter::SequenceRows,
            IdCounter::WalId,
            IdCounter::SortedRunId,
        ] {
            let refused = Budget::new(PATH);
            assert!(refused.attach_ids(short(counter), current).is_err());
            let ledger = refused.ledger.lock().map_err(|_| "storage accounting")?;
            assert!(ledger.ids.is_none());
            assert_eq!(ledger.dispatched, Cost::default());
        }
        // This is the actual High -> Low owner handoff. The physical planner
        // resets its tail, but ID admission must still use verified 1264.
        let from_high = IdDemand::low_for_tail(rows, LOW_AFTER_DRAIN_TAIL)?;
        assert_eq!(from_high.manifest_revisions, 6_811);
        assert!(!Budget::low_recomputes_tail(Low, LOW_AFTER_DRAIN_TAIL));
        assert_eq!(
            IdDemand::low_for_tail(rows, LOW_AFTER_DRAIN_TAIL)?,
            from_high
        );
        Ok(())
    }

    #[test]
    fn ms148_automatic_grant_protects_every_counter_and_successor() -> Outcome<()> {
        use IdCounter::*;
        let budget = Budget::new("ms147-v1/test");
        let stock = IdSpend {
            manifest: 246,
            compactions: 219,
            writer_epoch: 4,
            compactor_epoch: 2,
            sequence: 1_186,
            wal: 11,
            sorted_run: 223,
        };
        let drains = IdSpend {
            manifest: 124,
            compactions: 108,
            writer_epoch: 2,
            compactor_epoch: 2,
            sequence: 2,
            wal: 2,
            sorted_run: 112,
        };
        for (spendable, drain, files) in [(stock, false, 62), (drains, true, 68)] {
            let exact = IdLedger {
                remaining: spendable,
                spendable,
                successor: None,
            };
            let check = |candidate| {
                budget.ledger.lock().unwrap().ids = Some(candidate);
                budget.check_automatic(Cost::default(), files, drain, 0, 1_160)
            };
            check(exact)?;
            assert_eq!(
                budget.ledger.lock().unwrap().ids.unwrap().spendable,
                spendable
            );
            for axis in [
                ManifestRevision,
                CompactionsRevision,
                WriterEpoch,
                CompactorEpoch,
                SequenceRows,
                WalId,
                SortedRunId,
            ] {
                let mut short = exact;
                short.take(axis, 1).unwrap();
                assert!(
                    check(IdLedger {
                        spendable: short.spendable,
                        ..exact
                    })
                    .is_err()
                );
                // Full local grant, but one required durable ID belongs to the successor.
                let mut protected = IdSpend::default();
                *match axis {
                    ManifestRevision => &mut protected.manifest,
                    CompactionsRevision => &mut protected.compactions,
                    WriterEpoch => &mut protected.writer_epoch,
                    CompactorEpoch => &mut protected.compactor_epoch,
                    SequenceRows => &mut protected.sequence,
                    WalId => &mut protected.wal,
                    SortedRunId => &mut protected.sorted_run,
                } = 1;
                assert!(
                    check(IdLedger {
                        successor: Some(protected),
                        ..exact
                    })
                    .is_err()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn ms148_automatic_grant_preserves_physical_retry() -> Outcome<()> {
        let budget = Budget::new("ms147-v1/test");
        budget.attach_ids(
            IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            IdDemand::fresh(1_185)?,
        )?;
        let stock = Cost {
            objects: 1919,
            bytes: 183 * MIB - 1,
        };
        budget.check_automatic(stock, 62, false, 0, 1_160)?;
        assert!(budget.check_automatic(stock, 62, false, 0, 1_159).is_err());
        assert!(budget.check_automatic(stock, 63, false, 0, 1_160).is_err());
        assert!(
            budget
                .check_automatic(
                    Cost {
                        objects: 1920,
                        ..stock
                    },
                    62,
                    false,
                    0,
                    1160
                )
                .is_err()
        );
        assert!(
            budget
                .check_automatic(
                    Cost {
                        bytes: 183 * MIB,
                        ..stock
                    },
                    62,
                    false,
                    0,
                    1160
                )
                .is_err()
        );
        for (files, gap, objects, bytes) in [
            (67, 0, 2049, 407 * MIB / 2 - 1),
            (68, 1, 2113, 423 * MIB / 2 - 1),
        ] {
            let check = |objects, bytes| {
                budget.check_automatic(Cost { objects, bytes }, files, true, gap, 0)
            };
            check(objects, bytes)?;
            assert!(check(objects + 1, bytes).is_err());
            assert!(check(objects, bytes + 1).is_err());
        }
        assert!(
            budget
                .check_automatic(Cost::default(), 67, true, 2, 0)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn ms148_pending_service_preserves_all_ordinary_grants() -> Outcome<()> {
        use super::super::recovery_tail::MS147_MAX_BATCH_ROWS as MAX;
        let prior = IdDemand::fresh(MAX)?.mul(2)?;
        let mut ids = IdLedger::admitted(
            IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            IdDemand::low_for_tail(MAX, 200)?,
        )?;
        let effective = Cost {
            objects: 134,
            bytes: 28 * MIB - 1,
        };
        let fits = |cost, replay, ids| pending_fits(cost, replay, Some(ids), MAX);
        // Low/200 with three remaining WALs used to admit Build, Cancel and just one Ack.
        ids.take(IdCounter::WalId, 6).unwrap();
        assert_eq!(ids.spendable.wal, 3);
        ids.remaining.manifest = prior.manifest_revisions + 1010;
        ids.remaining.compactions = prior.compactions_revisions + 942;
        ids.remaining.sorted_run = prior.sorted_run_ids + 942;
        ids.remaining.wal = 613;
        ids.fund_service(prior);
        assert!(!fits(effective, 51, ids)?);
        ids.remaining.wal = 619;
        ids.fund_service(prior);
        let mut stronger = ids;
        stronger.successor = Some(IdSpend {
            manifest: prior.manifest_revisions + 1,
            ..IdSpend::default()
        });
        assert!(!fits(effective, 51, stronger)?);
        let active = ids.spendable;
        ids.fund_service(prior);
        assert_eq!(ids.spendable, active);
        assert!(fits(effective, 51, ids)?);
        assert!(!fits(effective, 52, ids)?);
        assert!(!fits(
            Cost {
                objects: 135,
                ..effective
            },
            51,
            ids
        )?);
        assert!(!fits(
            Cost {
                bytes: 28 * MIB,
                ..effective
            },
            51,
            ids
        )?);
        for (axis, n) in [
            (IdCounter::WalId, 9),
            (IdCounter::ManifestRevision, 1010),
            (IdCounter::CompactionsRevision, 942),
            (IdCounter::SortedRunId, 942),
        ] {
            let mut short = ids;
            short.take(axis, 1).unwrap();
            assert!(!fits(effective, 51, short)?);
            let mut exact = ids;
            exact.take(axis, n).unwrap();
            exact.fund_service(prior);
            assert!(exact.take(axis, 1).is_none());
        }
        Ok(())
    }

    fn ms148_boundary_writer() -> Outcome<Budget> {
        use super::super::recovery_tail::Continuation::Low;
        let demand = IdDemand::low_for_tail_with_cleanup(1185, 1264, false)?;
        let control = Budget::new("ms147-v1/test");
        let mut high = id_highwater_with_headroom(demand);
        high.wal = WalId(64);
        control.attach_ids(high, demand)?;
        let b = control.activate_transition(
            Cost::default(),
            64,
            false,
            u64::MAX,
            0,
            false,
            Low,
            Low,
            1264,
        )?;
        assert!(b.charge(Some(("ms147-v1/test/wal/00000000000000000065.sst", 0))));
        assert!(b.charge(Some(("ms147-v1/test/wal/00000000000000000066.sst", 128))));
        Ok(b)
    }

    #[test]
    fn ms148_grant_probes_each_metadata_domain_before_append_or_monitor() -> Outcome<()> {
        let zero = Cost::default();
        for (axis, spent) in [
            (IdCounter::ManifestRevision, 65),
            (IdCounter::CompactionsRevision, 54),
            (IdCounter::SortedRunId, 56),
        ] {
            let b = ms148_boundary_writer()?;
            let debit = |n| {
                b.ledger
                    .lock()
                    .unwrap()
                    .ids
                    .as_mut()
                    .unwrap()
                    .take(axis, n)
                    .unwrap()
            };
            debit(spent);
            b.refresh(zero, zero, None)?;
            b.refresh(zero, zero, Some(67))?;
            assert!(b.charge(Some(("ms147-v1/test/wal/00000000000000000067.sst", 128))));
            debit(1);
            let before = b.ledger.lock().unwrap().ids.unwrap();
            for next in [Some(68), None, Some(68)] {
                assert!(b.refresh(zero, zero, next).is_err(), "{axis:?}");
                let after = b.ledger.lock().unwrap().ids.unwrap();
                assert_eq!(after.remaining, before.remaining);
                assert_eq!(after.spendable, before.spendable);
            }
        }
        Ok(())
    }

    #[test]
    fn ms148_grant_refusal_preserves_only_existing_allowances() -> Outcome<()> {
        let b = ms148_boundary_writer()?;
        let before = b.ledger.lock().unwrap().ids.unwrap();
        assert!(!b.refresh_pending(
            Cost::default(),
            Cost {
                objects: 133,
                bytes: 0
            },
            67,
            0,
            2185
        )?);
        let after = b.ledger.lock().unwrap().ids.unwrap();
        assert_eq!(after.remaining, before.remaining);
        assert_eq!(after.spendable, before.spendable);
        assert!(b.charge(Some(("ms147-v1/test/wal/00000000000000000067.sst", 128))));
        assert!(!b.charge(Some(("ms147-v1/test/wal/00000000000000000068.sst", 128))));
        Ok(())
    }

    #[test]
    fn ms148_fresh_service_uses_surplus_once() -> Outcome<()> {
        let control = Budget::new("ms147-v1/test");
        let zero = Cost::default();
        let demand = IdDemand::fresh(1185)?;
        assert_eq!(demand.wal_ids, 305);
        let last = u64::MAX - 128 - 610 - 306;
        control.attach_ids(IdHighwater::new(0, 0, 0, 0, 0, last, 0), demand)?;
        let b = control.activate_fresh(zero, last, u64::MAX, 0)?;
        let key = |n: u64| format!("ms147-v1/test/wal/{:020}.sst", last + n);
        assert!(b.charge(Some((&key(1), 0))));
        assert!(b.charge(Some((&key(2), 128))));
        // Each confirmed object remains visible. Neither refresh nor an extra LIST refunds IDs.
        b.confirmed(0);
        b.confirmed(128);
        for n in 3..=306 {
            let inventory = Cost {
                objects: n - 1,
                bytes: (n as u64 - 2) * 128,
            };
            b.refresh(b.before_list()?, inventory, Some(last + n as u64))?;
            assert!(b.charge(Some((&key(n as u64), 128))));
            b.confirmed(128);
        }
        let visible = Cost {
            objects: 306,
            bytes: 305 * 128,
        };
        b.refresh(b.before_list()?, visible, None)?;
        assert_eq!(
            b.refresh(b.before_list()?, visible, Some(last + 307))
                .unwrap_err()
                .to_string(),
            "MS-147 WAL identifier reserve"
        );
        assert_eq!(b.ledger.lock().unwrap().ids.unwrap().remaining.wal, 610);
        Ok(())
    }

    #[test]
    fn ms148_pending_sequence_protects_both_successors_and_debits_once() -> Outcome<()> {
        use super::super::recovery_tail::{MS147_MAX_BATCH_ROWS as MAX, ms147_pending_rows};
        let fresh = IdDemand::fresh(MAX)?.mul(2)?.sequence_rows;
        for (current, snapshot, demand) in [
            (888, None, 1913),
            (889, None, 1915),
            (1024, None, 2185),
            (992, Some(1024), 1289),
        ] {
            let rows = ms147_pending_rows(current, snapshot)?;
            assert_eq!(rows, demand);
            for installed in [0, fresh + 1] {
                let floor = fresh.max(installed);
                let mut ids = IdLedger::admitted(
                    IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
                    IdDemand::low_stage(MAX, 3, 0)?,
                )?;
                ids.successor = Some(IdSpend {
                    sequence: installed,
                    ..IdSpend::default()
                });
                ids.spendable.sequence = 1186;
                ids.remaining.sequence = floor + rows as u64 - 1;
                assert!(!ids.fund_pending_rows(rows, MAX)?);
                assert_eq!(ids.spendable.sequence, 1186);
                ids.remaining.sequence += 1;
                for _ in 0..2 {
                    assert!(ids.fund_pending_rows(rows, MAX)?);
                    ids.fund_service(IdDemand::fresh(MAX)?.mul(2)?);
                    assert!(pending_fits(Cost::default(), 51, Some(ids), MAX)?);
                    assert_eq!(ids.spendable.sequence, rows as u64);
                    assert_eq!(ids.remaining.sequence, floor + rows as u64);
                }
                let terminal = snapshot.unwrap_or(current) as u64 + 1;
                for debit in [
                    if snapshot.is_some() { 129 } else { terminal },
                    terminal,
                    6,
                    129,
                ] {
                    ids.take(IdCounter::SequenceRows, debit).unwrap();
                }
                assert_eq!(ids.remaining.sequence, floor);
                assert!(ids.take(IdCounter::SequenceRows, 1).is_none());
            }
        }
        Ok(())
    }

    #[test]
    fn ms148_pending_cancellation_cannot_spend_the_next_wal_twice() -> Outcome<()> {
        use super::super::recovery_tail::{Continuation::Low, MS147_MAX_BATCH_ROWS};
        // Low/1264 has 111 WAL IDs, of which 108 must survive for Low/1080.
        let current = IdDemand::low_for_tail_with_cleanup(MS147_MAX_BATCH_ROWS, 1264, false)?;
        assert_eq!(current.wal_ids, 111);
        for extra in 0..=1 {
            let control = Budget::new("ms147-v1/test");
            let last = u64::MAX - 128 - 111 - extra;
            control.attach_ids(IdHighwater::new(0, 0, 0, 0, 0, last, 0), current)?;
            let empty = Cost::default();
            let writer = control.activate_transition(
                empty,
                last,
                false,
                u64::MAX,
                0,
                false,
                Low,
                Low,
                1264,
            )?;
            assert_eq!(writer.ready_tail()?, 1080);
            let wal = |n: u64| format!("ms147-v1/test/wal/{:020}.sst", last + n);
            writer.reserve_builder()?;
            assert!(writer.charge(Some((&wal(1), 0))));
            writer.reserve_sequence_rows(1)?;
            assert!(writer.charge(Some((&wal(2), 216))));
            assert!(!writer.refresh_pending(empty, empty, last + 3, 2, 1289)?);
            writer.reserve_sequence_rows(1025)?;
            assert!(writer.charge(Some((&wal(3), 84_736))));
            let next = writer.refresh(empty, empty, Some(last + 4));
            if extra == 0 {
                assert_eq!(
                    next.unwrap_err().to_string(),
                    "MS-147 WAL identifier reserve"
                );
                // No append was granted. Monitoring and normal close are still possible.
                writer.refresh(empty, empty, None)?;
            } else {
                next?;
                assert!(writer.charge(Some((&wal(4), 100))));
            }
            writer.check()?;
        }
        Ok(())
    }

    #[test]
    fn low_709_only_funds_twenty_one_wal_dispatches() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let current = IdDemand::low_for_tail(rows, 709)?;
        let successor = IdDemand::low_successor_for_tail(rows, 392, false)?;
        let mut ledger = IdLedger::admitted(
            id_highwater_with_headroom(current.plus(successor)?),
            current,
        )?;
        ledger
            .reserve_successor(successor)
            .ok_or("successor reserve")?;
        for _ in 0..21 {
            ledger.take(IdCounter::WalId, 1).ok_or("Low/709 WAL")?;
        }
        let before = ledger.remaining;
        assert!(ledger.take(IdCounter::WalId, 1).is_none());
        assert_eq!(ledger.remaining, before);
        Ok(())
    }

    #[test]
    fn low_successor_reserve_is_enforced_in_every_identifier_domain() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let current = IdDemand::low_for_tail(rows, LOW_STOCK_ADMISSION_TAIL)?;
        let successor = IdDemand::low_for_tail(rows, 392)?;
        let mut ledger = IdLedger::admitted(id_highwater_with_headroom(current), current)?;
        ledger
            .reserve_successor(successor)
            .ok_or("successor reserve")?;

        for (counter, amount) in [
            (
                IdCounter::ManifestRevision,
                current.manifest_revisions - successor.manifest_revisions,
            ),
            (
                IdCounter::CompactionsRevision,
                current.compactions_revisions - successor.compactions_revisions,
            ),
            (
                IdCounter::WriterEpoch,
                current.writer_epochs - successor.writer_epochs,
            ),
            (
                IdCounter::CompactorEpoch,
                current.compactor_epochs - successor.compactor_epochs,
            ),
            (
                IdCounter::SequenceRows,
                current.sequence_rows - successor.sequence_rows,
            ),
            (IdCounter::WalId, current.wal_ids - successor.wal_ids),
            (
                IdCounter::SortedRunId,
                current.sorted_run_ids - successor.sorted_run_ids,
            ),
        ] {
            ledger
                .take(counter, amount)
                .ok_or("exact Low stage spend")?;
            let before = ledger.remaining;
            assert!(ledger.take(counter, 1).is_none());
            assert_eq!(ledger.remaining, before);
        }
        Ok(())
    }

    #[test]
    fn low_200_to_136_refuses_an_unfunded_small_rebase() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let current = IdDemand::low_for_tail(rows, 200)?;
        let successor = IdDemand::low_for_tail(rows, 136)?;
        assert_eq!(current.writer_epochs, 9);
        assert_eq!(successor.writer_epochs, 27);

        let full = current.plus(successor)?;
        let exact = id_highwater_with_headroom(full);
        for counter in [
            IdCounter::ManifestRevision,
            IdCounter::CompactionsRevision,
            IdCounter::WriterEpoch,
            IdCounter::CompactorEpoch,
            IdCounter::SequenceRows,
            IdCounter::WalId,
            IdCounter::SortedRunId,
        ] {
            let mut one_short = exact;
            match counter {
                IdCounter::ManifestRevision => one_short.manifest.0 += 1,
                IdCounter::CompactionsRevision => one_short.compactions.0 += 1,
                IdCounter::WriterEpoch => one_short.writer_epoch.0 += 1,
                IdCounter::CompactorEpoch => one_short.compactor_epoch.0 += 1,
                IdCounter::SequenceRows => one_short.sequence.0 += 1,
                IdCounter::WalId => one_short.wal.0 += 1,
                IdCounter::SortedRunId => one_short.sorted_run.0 += 1,
            }
            let refused = Budget::new(PATH);
            refused.attach_ids(one_short, current)?;
            assert!(
                refused
                    .clone()
                    .activate_transition(
                        Cost::default(),
                        64,
                        false,
                        10_000,
                        0,
                        false,
                        super::super::recovery_tail::Continuation::Low,
                        super::super::recovery_tail::Continuation::Low,
                        200,
                    )
                    .is_err()
            );
            let ledger = refused.ledger.lock().map_err(|_| "refused Low ledger")?;
            assert!(matches!(ledger.phase, Phase::Preflight));
            assert_eq!(ledger.dispatched, Cost::default());
        }

        let control = Budget::new(PATH);
        control.attach_ids(exact, current)?;
        let writer = control.clone().activate_transition(
            Cost::default(),
            64,
            false,
            10_000,
            0,
            false,
            super::super::recovery_tail::Continuation::Low,
            super::super::recovery_tail::Continuation::Low,
            200,
        )?;
        assert_eq!(writer.ready_tail()?, 136);
        let spent = finish_low_startup(&writer, &control, FENCE, OWNER, 66)?;
        let remaining = control
            .ledger
            .lock()
            .map_err(|_| "Low successor ledger")?
            .ids
            .ok_or("missing Low successor ledger")?
            .remaining;
        assert!(remaining.manifest >= successor.manifest_revisions);
        assert!(remaining.compactions >= successor.compactions_revisions);
        assert!(remaining.writer_epoch >= successor.writer_epochs);
        assert!(remaining.compactor_epoch >= successor.compactor_epochs);
        assert!(remaining.sequence >= successor.sequence_rows);
        assert!(remaining.wal >= successor.wal_ids);
        assert!(remaining.sorted_run >= successor.sorted_run_ids);

        let reopened = Budget::new(PATH);
        let current = IdDemand::low_for_tail(rows, 136)?;
        reopened.attach_ids(
            id_highwater_from_remaining(remaining, current.wal_lookup_guard),
            current,
        )?;
        assert!(
            reopened
                .clone()
                .activate_transition(
                    spent,
                    66,
                    false,
                    10_000,
                    0,
                    false,
                    super::super::recovery_tail::Continuation::Low,
                    super::super::recovery_tail::Continuation::Low,
                    136,
                )
                .is_err()
        );
        let ledger = reopened.ledger.lock().map_err(|_| "tail136 refusal")?;
        assert!(matches!(ledger.phase, Phase::Preflight));
        assert_eq!(ledger.dispatched, Cost::default());
        Ok(())
    }

    #[test]
    fn low_264_to_200_preserves_the_exact_200_to_136_cold_reopen() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Low;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let current = IdDemand::low_for_tail(rows, 264)?;
        let successor = IdDemand::low_successor_for_tail(rows, 200, false)?;
        assert_eq!(current.writer_epochs, 12);
        assert_eq!(successor.writer_epochs, 36);
        let full = current.plus(successor)?;

        let refused = Budget::new(PATH);
        refused.attach_ids(id_highwater_with_headroom(current), current)?;
        assert!(
            refused
                .clone()
                .activate_transition(Cost::default(), 64, false, 10_000, 0, false, Low, Low, 264,)
                .is_err()
        );
        let ledger = refused
            .ledger
            .lock()
            .map_err(|_| "refused tail264 ledger")?;
        assert!(matches!(ledger.phase, Phase::Preflight));
        assert_eq!(ledger.dispatched, Cost::default());
        drop(ledger);

        for counter in [
            IdCounter::ManifestRevision,
            IdCounter::CompactionsRevision,
            IdCounter::WriterEpoch,
            IdCounter::CompactorEpoch,
            IdCounter::SequenceRows,
            IdCounter::WalId,
            IdCounter::SortedRunId,
        ] {
            let mut one_short = id_highwater_with_headroom(full);
            match counter {
                IdCounter::ManifestRevision => one_short.manifest.0 += 1,
                IdCounter::CompactionsRevision => one_short.compactions.0 += 1,
                IdCounter::WriterEpoch => one_short.writer_epoch.0 += 1,
                IdCounter::CompactorEpoch => one_short.compactor_epoch.0 += 1,
                IdCounter::SequenceRows => one_short.sequence.0 += 1,
                IdCounter::WalId => one_short.wal.0 += 1,
                IdCounter::SortedRunId => one_short.sorted_run.0 += 1,
            }
            let refused = Budget::new(PATH);
            refused.attach_ids(one_short, current)?;
            assert!(
                refused
                    .clone()
                    .activate_transition(
                        Cost::default(),
                        64,
                        false,
                        10_000,
                        0,
                        false,
                        Low,
                        Low,
                        264,
                    )
                    .is_err()
            );
            let ledger = refused
                .ledger
                .lock()
                .map_err(|_| "one-short tail264 ledger")?;
            assert!(matches!(ledger.phase, Phase::Preflight));
            assert_eq!(ledger.dispatched, Cost::default());
        }

        let first_control = Budget::new(PATH);
        first_control.attach_ids(id_highwater_with_headroom(full), current)?;
        let first = first_control.clone().activate_transition(
            Cost::default(),
            64,
            false,
            10_000,
            0,
            false,
            Low,
            Low,
            264,
        )?;
        assert_eq!(first.ready_tail()?, 200);
        let inventory = finish_low_startup(&first, &first_control, FENCE, OWNER, 66)?;
        let remaining = first_control
            .ledger
            .lock()
            .map_err(|_| "tail264 successor ledger")?
            .ids
            .ok_or("missing tail200 successor ledger")?
            .remaining;

        let tail200 = IdDemand::low_for_tail(rows, 200)?;
        let second_control = Budget::new(PATH);
        second_control.attach_ids(
            id_highwater_from_remaining(remaining, tail200.wal_lookup_guard),
            tail200,
        )?;
        let second = second_control
            .clone()
            .activate_transition(inventory, 66, false, 10_000, 0, false, Low, Low, 200)?;
        assert_eq!(second.ready_tail()?, 136);
        Ok(())
    }

    #[test]
    fn low_demand_tracks_709_and_high_to_low_1264_tails() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let low = IdDemand::low(rows)?;
        let at_709 = IdDemand::low_for_tail(rows, LOW_READY_TAIL)?;
        assert_eq!(at_709, low);

        let at_896 = IdDemand::low_for_tail(rows, LOW_DRAIN_TAIL)?;
        assert_eq!(at_896.manifest_revisions, 6_443);
        assert_eq!(at_896.compactions_revisions, 5_772);
        assert_eq!(at_896.sorted_run_ids, 5_846);
        assert_eq!(at_896.writer_epochs, 105);
        assert_eq!(at_896.compactor_epochs, 37);
        assert_eq!(at_896.sequence_rows, 34 * (rows as u64 + 1) + 3);
        assert_eq!(at_896.wal_ids, 105);

        let at_1080 = IdDemand::low_for_tail(rows, LOW_REOPEN_TAIL)?;
        assert_eq!(at_1080.manifest_revisions, 6_627);
        assert_eq!(at_1080.compactions_revisions, 5_937);
        assert_eq!(at_1080.sorted_run_ids, 6_013);
        assert_eq!(at_1080.writer_epochs, 108);
        assert_eq!(at_1080.compactor_epochs, 38);
        assert_eq!(at_1080.sequence_rows, 35 * (rows as u64 + 1) + 3);
        assert_eq!(at_1080.wal_ids, 108);

        let at_1264 = IdDemand::low_for_tail(rows, LOW_AFTER_DRAIN_TAIL)?;
        assert_eq!(at_1264.manifest_revisions, 6_811);
        assert_eq!(at_1264.compactions_revisions, 6_102);
        assert_eq!(at_1264.sorted_run_ids, 6_180);
        assert_eq!(at_1264.writer_epochs, 111);
        assert_eq!(at_1264.compactor_epochs, 39);
        assert_eq!(at_1264.sequence_rows, 36 * (rows as u64 + 1) + 3);
        assert_eq!(at_1264.wal_ids + at_1264.wal_lookup_guard, 239);
        assert!(IdDemand::low_for_tail(rows, 1_265).is_err());
        let exact = id_highwater_with_headroom(at_1264);
        assert!(IdLedger::admitted(exact, at_1264).is_ok());
        let mut one_manifest_short = exact;
        one_manifest_short.manifest.0 += 1;
        let refused = Budget::new(PATH);
        assert!(refused.attach_ids(one_manifest_short, at_1264).is_err());
        let refused_ledger = refused.ledger.lock().map_err(|_| "storage accounting")?;
        assert!(refused_ledger.ids.is_none());
        assert_eq!(refused_ledger.dispatched, Cost::default());
        Ok(())
    }

    #[test]
    fn low_small_tail_funds_one_rebase_and_refuses_renewal() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Low;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let first_demand = IdDemand::low_for_tail(rows, 136)?;
        let second_demand = IdDemand::low_successor_for_tail(rows, 72, false)?;
        assert_eq!(first_demand.writer_epochs, 27);
        assert_eq!(second_demand.manifest_revisions, 6_440);
        assert_eq!(second_demand.compactions_revisions, 5_775);
        assert_eq!(second_demand.writer_epochs, 105);
        assert_eq!(second_demand.compactor_epochs, 35);
        assert_eq!(second_demand.sequence_rows, 35 * (rows as u64 + 1));
        assert_eq!(second_demand.wal_ids, 105);
        assert_eq!(second_demand.wal_lookup_guard, 128);
        assert_eq!(second_demand.sorted_run_ids, 5_845);
        assert!(Budget::low_recomputes_tail(Low, 72));
        assert!(Budget::low_recomputes_tail(Low, 8));

        let full = first_demand.plus(second_demand)?;
        assert_eq!(full.manifest_revisions, 8_096);
        assert_eq!(full.compactions_revisions, 7_260);
        assert_eq!(full.writer_epochs, 132);
        assert_eq!(full.compactor_epochs, 44);
        assert_eq!(full.sequence_rows, 44 * (rows as u64 + 1));
        assert_eq!(full.wal_ids, 132);
        assert_eq!(full.wal_lookup_guard, 128);
        assert_eq!(full.sorted_run_ids, 7_348);
        let exact = id_highwater_with_headroom(full);
        for counter in [
            IdCounter::ManifestRevision,
            IdCounter::CompactionsRevision,
            IdCounter::WriterEpoch,
            IdCounter::CompactorEpoch,
            IdCounter::SequenceRows,
            IdCounter::WalId,
            IdCounter::SortedRunId,
        ] {
            let mut short = exact;
            match counter {
                IdCounter::ManifestRevision => short.manifest.0 += 1,
                IdCounter::CompactionsRevision => short.compactions.0 += 1,
                IdCounter::WriterEpoch => short.writer_epoch.0 += 1,
                IdCounter::CompactorEpoch => short.compactor_epoch.0 += 1,
                IdCounter::SequenceRows => short.sequence.0 += 1,
                IdCounter::WalId => short.wal.0 += 1,
                IdCounter::SortedRunId => short.sorted_run.0 += 1,
            }
            let refused = Budget::new(PATH);
            refused.attach_ids(short, first_demand)?;
            let error = refused
                .clone()
                .activate_transition(
                    Cost::default(),
                    64,
                    false,
                    u64::MAX,
                    0,
                    false,
                    Low,
                    Low,
                    136,
                )
                .err()
                .map(|error| error.to_string());
            assert_eq!(error.as_deref(), Some("identifier successor reserve"));
            let ledger = refused
                .ledger
                .lock()
                .map_err(|_| "one-short tail136 ledger")?;
            assert!(matches!(ledger.phase, Phase::Preflight));
            assert_eq!(ledger.dispatched, Cost::default());
        }
        let first_control = Budget::new(PATH);
        first_control.attach_ids(exact, first_demand)?;
        let first = first_control
            .clone()
            .activate_transition(
                Cost::default(),
                64,
                false,
                u64::MAX,
                0,
                false,
                Low,
                Low,
                136,
            )
            .map_err(|error| format!("tail136 activation: {error}"))?;
        assert_eq!(first.ready_tail()?, 72);
        let first_inventory = finish_low_startup(&first, &first_control, FENCE, OWNER, 67)?;
        let remaining = first_control
            .ledger
            .lock()
            .map_err(|_| "tail136 successor ledger")?
            .ids
            .ok_or("missing tail72 successor ledger")?
            .remaining;
        let second_control = Budget::new(PATH);
        let second_current = IdDemand::low_for_tail(rows, 72)?;
        second_control.attach_ids(
            id_highwater_from_remaining(remaining, second_current.wal_lookup_guard),
            second_current,
        )?;
        let second = second_control
            .clone()
            .activate_transition(first_inventory, 66, false, u64::MAX, 0, false, Low, Low, 0)
            .map_err(|error| format!("tail72 activation: {error}"))?;
        assert_eq!(second.ready_tail()?, 392);
        let suffix = IdDemand::low_successor_for_tail(rows, 392, false)?;
        let carried = second_control
            .ledger
            .lock()
            .map_err(|_| "tail72 successor ledger")?
            .ids
            .ok_or("missing 392 successor ledger")?
            .successor
            .ok_or("missing 392 successor floor")?;
        assert_eq!(carried.manifest, suffix.manifest_revisions);
        assert_eq!(carried.compactions, suffix.compactions_revisions);
        assert_eq!(carried.writer_epoch, 81);
        assert_eq!(carried.compactor_epoch, suffix.compactor_epochs);
        assert_eq!(carried.sequence, suffix.sequence_rows);
        assert_eq!(carried.wal, suffix.wal_ids);
        assert_eq!(carried.sorted_run, suffix.sorted_run_ids);
        let second_inventory =
            finish_low_startup(&second, &second_control, FENCE_NEXT, OWNER_NEXT, 69)?;
        let mut inventory = second_inventory;
        let mut last = 68;
        let mut remaining = second_control
            .ledger
            .lock()
            .map_err(|_| "tail72 ledger")?
            .ids
            .ok_or("missing tail72 IDs")?
            .remaining;

        // ID-ledger replay assumes prior objects were reclaimed; process tests must prove that separately.
        for tail in [392, 328, 264, 200] {
            let current = IdDemand::low_for_tail(rows, tail)?;
            let control = Budget::new(PATH);
            control.attach_ids(
                id_highwater_from_remaining(remaining, current.wal_lookup_guard),
                current,
            )?;
            let writer = control
                .clone()
                .activate_transition(inventory, last, false, u64::MAX, 0, false, Low, Low, tail)
                .map_err(|error| format!("tail{tail} activation: {error}"))?;
            assert_eq!(writer.ready_tail()?, tail - 64);
            let fence = format!("{PATH}/wal/{:020}.sst", last + 1);
            let owner = format!("{PATH}/wal/{:020}.sst", last + 2);
            let spent = finish_low_startup(&writer, &control, &fence, &owner, last + 3)?;
            inventory = spent;
            last += 2;
            remaining = control
                .ledger
                .lock()
                .map_err(|_| "Low suffix ledger")?
                .ids
                .ok_or("missing Low suffix IDs")?
                .remaining;
            if tail == 200 {
                let next = Budget::new(PATH);
                let next_current = IdDemand::low_for_tail(rows, 136)?;
                next.attach_ids(
                    id_highwater_from_remaining(remaining, next_current.wal_lookup_guard),
                    next_current,
                )?;
                let error = next
                    .clone()
                    .activate_transition(inventory, last, false, u64::MAX, 0, false, Low, Low, 136)
                    .err()
                    .map(|error| error.to_string());
                assert_eq!(error.as_deref(), Some("identifier successor reserve"));
                let ledger = next.ledger.lock().map_err(|_| "final tail136 ledger")?;
                assert!(matches!(ledger.phase, Phase::Preflight));
                assert_eq!(ledger.dispatched, Cost::default());
                return Ok(());
            }
        }
        Err("Low suffix ended before final tail136".into())
    }

    #[test]
    fn low_tail_chain_spends_each_domain_to_the_exact_successor() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let tails = [
            LOW_AFTER_DRAIN_TAIL,
            LOW_REOPEN_TAIL,
            LOW_DRAIN_TAIL,
            LOW_READY_TAIL,
            LOW_STOCK_ADMISSION_TAIL,
            392,
        ];
        let demands = tails
            .into_iter()
            .map(|tail| IdDemand::low_for_tail(rows, tail))
            .collect::<Outcome<Vec<_>>>()?;
        let mut ledger = IdLedger::admitted(id_highwater_with_headroom(demands[0]), demands[0])?;

        for pair in demands.windows(2) {
            let current = pair[0];
            let next = pair[1];
            for (counter, amount) in [
                (
                    IdCounter::ManifestRevision,
                    current.manifest_revisions - next.manifest_revisions,
                ),
                (
                    IdCounter::CompactionsRevision,
                    current.compactions_revisions - next.compactions_revisions,
                ),
                (
                    IdCounter::WriterEpoch,
                    current.writer_epochs - next.writer_epochs,
                ),
                (
                    IdCounter::CompactorEpoch,
                    current.compactor_epochs - next.compactor_epochs,
                ),
                (
                    IdCounter::SequenceRows,
                    current.sequence_rows - next.sequence_rows,
                ),
                (IdCounter::WalId, current.wal_ids - next.wal_ids),
                (
                    IdCounter::SortedRunId,
                    current.sorted_run_ids - next.sorted_run_ids,
                ),
            ] {
                ledger.take(counter, amount).ok_or("Low stage debit")?;
            }
            let remaining = ledger.remaining;
            assert_eq!(remaining.manifest, next.manifest_revisions);
            assert_eq!(remaining.compactions, next.compactions_revisions);
            assert_eq!(remaining.writer_epoch, next.writer_epochs);
            assert_eq!(remaining.compactor_epoch, next.compactor_epochs);
            assert_eq!(remaining.sequence, next.sequence_rows);
            assert_eq!(remaining.wal, next.wal_ids);
            assert_eq!(remaining.sorted_run, next.sorted_run_ids);
            let successor_highwater = IdHighwater::new(
                u64::MAX - remaining.manifest,
                u64::MAX - remaining.compactions,
                u64::MAX - remaining.writer_epoch,
                u64::MAX - remaining.compactor_epoch,
                u64::MAX - remaining.sequence,
                u64::MAX - remaining.wal - next.wal_lookup_guard,
                u64::from(u32::MAX) - remaining.sorted_run,
            );
            assert!(IdLedger::admitted(successor_highwater, next).is_ok());
        }
        Ok(())
    }

    #[test]
    fn normal_64_file_suffix_reopens_through_66_and_preserves_high_drain() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Normal;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let high = IdDemand::high(rows, HIGH_DRAIN_ENTRY_TAIL, 0)?;
        let stage = IdDemand::low_stage(rows, 1, 0)?;
        let first_demand = IdDemand::normal_for_tail_with_cleanup(rows, 0, 64, false)?;
        let second_demand =
            IdDemand::normal_for_tail_with_cleanup(rows, NORMAL_64_READY_TAIL, 66, false)?;
        assert_eq!(first_demand, high.plus(stage)?.plus(stage)?);
        assert_eq!(
            IdDemand::normal_for_tail_with_cleanup(rows, NORMAL_FRESH_READY_TAIL, 64, false,)?,
            first_demand
        );
        assert_eq!(second_demand, high.plus(stage)?);
        assert!(Budget::normal_recomputes_tail(
            Normal,
            64,
            NORMAL_FRESH_READY_TAIL
        ));
        assert_eq!(
            IdDemand::normal_for_tail_with_cleanup(rows, HIGH_DRAIN_ENTRY_TAIL, 66, false)?,
            high
        );
        assert_eq!(
            IdDemand::normal_for_tail_with_cleanup(rows, 0, 65, true)?,
            IdDemand::normal_for_tail_with_cleanup(rows, 0, 65, false)?
                .with_cleanup_manifest(true)?
        );
        assert_eq!(
            IdDemand::normal_drain_with_cleanup(rows, NORMAL_64_READY_TAIL, 6, false)?,
            IdDemand::low_for_tail_with_drains_and_cleanup(rows, LOW_READY_TAIL, 6, false)?
        );

        let exact = id_highwater_with_headroom(first_demand);
        assert!(IdLedger::admitted(exact, first_demand).is_ok());
        for counter in [
            IdCounter::ManifestRevision,
            IdCounter::CompactionsRevision,
            IdCounter::WriterEpoch,
            IdCounter::CompactorEpoch,
            IdCounter::SequenceRows,
            IdCounter::WalId,
            IdCounter::SortedRunId,
        ] {
            let mut short = exact;
            match counter {
                IdCounter::ManifestRevision => short.manifest.0 += 1,
                IdCounter::CompactionsRevision => short.compactions.0 += 1,
                IdCounter::WriterEpoch => short.writer_epoch.0 += 1,
                IdCounter::CompactorEpoch => short.compactor_epoch.0 += 1,
                IdCounter::SequenceRows => short.sequence.0 += 1,
                IdCounter::WalId => short.wal.0 += 1,
                IdCounter::SortedRunId => short.sorted_run.0 += 1,
            }
            assert!(IdLedger::admitted(short, first_demand).is_err());
        }

        let first_control = Budget::new(PATH);
        first_control.attach_ids(exact, first_demand)?;
        let first = first_control.clone().activate_transition_with_cleanup(
            Cost::default(),
            64,
            false,
            u64::MAX,
            64,
            false,
            Normal,
            Normal,
            0,
            false,
        )?;
        assert_eq!(first.ready_tail()?, NORMAL_64_READY_TAIL);
        finish_low_startup(&first, &first_control, FENCE, OWNER, 67)?;
        let first_remaining = first_control
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing Normal successor IDs")?
            .remaining;
        let second_highwater =
            id_highwater_from_remaining(first_remaining, first_demand.wal_lookup_guard);

        let second_control = Budget::new(PATH);
        second_control.attach_ids(second_highwater, second_demand)?;
        let second = second_control.clone().activate_transition_with_cleanup(
            Cost::default(),
            66,
            false,
            u64::MAX,
            66,
            false,
            Normal,
            Normal,
            NORMAL_64_READY_TAIL,
            false,
        )?;
        assert_eq!(second.ready_tail()?, HIGH_DRAIN_ENTRY_TAIL);
        finish_low_startup(&second, &second_control, FENCE_NEXT, OWNER_NEXT, 69)?;
        let second_remaining = second_control
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing High successor IDs")?
            .remaining;
        assert!(
            IdLedger::admitted(
                id_highwater_from_remaining(second_remaining, second_demand.wal_lookup_guard),
                high,
            )
            .is_ok()
        );
        Ok(())
    }

    #[test]
    fn normal_fence_only_67_file_suffix_admits_high_recovery_after_prior_drain_gaps() -> Outcome<()>
    {
        use super::super::recovery_tail::Continuation::{High, Normal};

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        for files in [67, 68] {
            for prior_drains in 0..=2 {
                let demand = IdDemand::high(rows, HIGH_DRAIN_ENTRY_TAIL, prior_drains)?;
                let control = Budget::new(PATH);
                control.attach_ids(id_highwater_with_headroom(demand), demand)?;
                let tail = HIGH_DRAIN_ENTRY_TAIL - prior_drains * DRAIN_PUTS;
                let physical = Cost {
                    objects: 257,
                    bytes: 0,
                };
                let drain = if prior_drains == 0 {
                    control.clone().activate_transition_with_cleanup(
                        physical, 64, true, tail, files, false, Normal, High, 0, false,
                    )?
                } else {
                    control.clone().activate_drain_retry_stage_with_cleanup(
                        physical,
                        64,
                        tail,
                        files,
                        prior_drains,
                        false,
                        Normal,
                        High,
                        tail,
                        false,
                    )?
                };
                assert_eq!(drain.ready_tail()?, HIGH_AFTER_DRAIN_TAIL);
                assert!(matches!(
                    drain.ledger.lock().map_err(|_| "storage accounting")?.phase,
                    Phase::Maintenance
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn fresh_ready_reserves_the_normal_64_file_recovery_suffix() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::{High, Normal};

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let demand = IdDemand::fresh(rows)?;
        let high = IdDemand::high(rows, HIGH_DRAIN_ENTRY_TAIL, 0)?;
        let boundary =
            IdDemand::normal_for_tail_with_cleanup(rows, NORMAL_FRESH_READY_TAIL, 64, false)?;
        assert_eq!(
            boundary,
            IdDemand::normal_for_tail_with_cleanup(rows, 0, 64, false)?
        );

        let control = Budget::new(PATH);
        control.attach_ids(id_highwater_with_headroom(demand), demand)?;
        let writer = control
            .clone()
            .activate_fresh(Cost::default(), 64, u64::MAX, 0)?;
        assert_eq!(writer.ready_tail()?, NORMAL_FRESH_READY_TAIL);
        let fresh_cost = finish_low_startup(&writer, &control, FENCE, OWNER, 67)?;

        let remaining = control
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing fresh recovery suffix")?
            .remaining;
        assert!(
            IdLedger::admitted(
                id_highwater_from_remaining(remaining, demand.wal_lookup_guard),
                boundary,
            )
            .is_ok()
        );

        let first_demand = IdDemand::normal_for_tail_with_cleanup(rows, 0, 64, false)?;
        let first_control = Budget::new(PATH);
        first_control.attach_ids(
            id_highwater_from_remaining(remaining, demand.wal_lookup_guard),
            first_demand,
        )?;
        let first = first_control.clone().activate_transition_with_cleanup(
            fresh_cost,
            66,
            false,
            u64::MAX,
            64,
            false,
            Normal,
            Normal,
            0,
            false,
        )?;
        assert_eq!(first.ready_tail()?, NORMAL_64_READY_TAIL);
        let first_cost = finish_low_startup(&first, &first_control, FENCE_NEXT, OWNER_NEXT, 69)?;

        let second_demand =
            IdDemand::normal_for_tail_with_cleanup(rows, NORMAL_64_READY_TAIL, 66, false)?;
        let first_remaining = first_control
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing Normal successor IDs")?
            .remaining;
        let second_control = Budget::new(PATH);
        second_control.attach_ids(
            id_highwater_from_remaining(first_remaining, first_demand.wal_lookup_guard),
            second_demand,
        )?;
        let second = second_control.clone().activate_transition_with_cleanup(
            fresh_cost.add(first_cost).ok_or("test inventory")?,
            68,
            false,
            u64::MAX,
            66,
            false,
            Normal,
            Normal,
            NORMAL_64_READY_TAIL,
            false,
        )?;
        assert_eq!(second.ready_tail()?, HIGH_DRAIN_ENTRY_TAIL);
        let second_cost =
            finish_low_startup(&second, &second_control, FENCE_THIRD, OWNER_THIRD, 71)?;
        let second_remaining = second_control
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .ids
            .ok_or("missing High successor IDs")?
            .remaining;
        let highwater =
            id_highwater_from_remaining(second_remaining, second_demand.wal_lookup_guard);
        assert!(IdLedger::admitted(highwater, high).is_ok());
        let inventory = fresh_cost
            .add(first_cost)
            .and_then(|cost| cost.add(second_cost))
            .ok_or("test inventory")?;
        for files in 67..=68 {
            let drain_control = Budget::new(PATH);
            drain_control.attach_ids(highwater, high)?;
            let drain = drain_control.clone().activate_transition_with_cleanup(
                inventory,
                70,
                true,
                u64::MAX,
                files,
                false,
                Normal,
                High,
                HIGH_DRAIN_ENTRY_TAIL,
                false,
            )?;
            assert_eq!(drain.ready_tail()?, HIGH_AFTER_DRAIN_TAIL);
            assert!(matches!(
                drain.ledger.lock().map_err(|_| "storage accounting")?.phase,
                Phase::Maintenance
            ));
        }
        Ok(())
    }

    #[test]
    fn identifier_shortfall_does_not_enter_physically_admissible_cleanup() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Low;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let demand = IdDemand::low_for_tail(rows, LOW_STOCK_ADMISSION_TAIL)?;
        let physical = Cost {
            objects: PRESSURE.objects,
            bytes: 15 * MIB,
        };
        let cleanup = Budget::new(PATH);
        cleanup.cleanup_stage(
            physical,
            LOW_STOCK_ADMISSION_TAIL,
            0,
            false,
            0,
            false,
            true,
            false,
            Low,
            392,
        )?;

        let mut one_manifest_short = id_highwater_with_headroom(demand);
        one_manifest_short.manifest.0 += 1;
        let refused = Budget::new(PATH);
        assert!(refused.attach_ids(one_manifest_short, demand).is_err());
        refused.cleanup_stage(
            physical,
            LOW_STOCK_ADMISSION_TAIL,
            0,
            false,
            0,
            false,
            false,
            false,
            Low,
            392,
        )?;
        assert!(refused.charge(Some((GC_MANIFEST, 20))));
        assert!(refused.charge(Some((GC_COMPACTIONS, 20))));
        assert!(!refused.charge(Some((META, 1))));
        let ledger = refused.ledger.lock().map_err(|_| "storage accounting")?;
        assert!(matches!(ledger.phase, Phase::Cleanup));
        assert!(ledger.ids.is_none());
        assert_eq!(ledger.dispatched.objects, 2);
        assert_eq!(ledger.dispatched.bytes, 40);
        assert!(!ledger.cleanup_manifest_allowed);
        Ok(())
    }

    #[test]
    fn zero_headroom_is_allowed_for_an_unused_identifier_domain() {
        let highwater = IdHighwater::new(
            u64::MAX - 1,
            u64::MAX,
            u64::MAX,
            u64::MAX,
            u64::MAX,
            u64::MAX,
            u64::from(u32::MAX),
        );
        let demand = IdDemand {
            manifest_revisions: 1,
            ..IdDemand::default()
        };
        assert!(IdLedger::admitted(highwater, demand).is_ok());
    }

    #[test]
    fn compaction_revision_charges_one_run_before_multiple_sst_writes() -> Outcome<()> {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate_fresh(Cost::default(), 64, u64::MAX, 0)?;
        let demand = IdDemand {
            manifest_revisions: 1,
            compactions_revisions: 1,
            writer_epochs: 1,
            compactor_epochs: 1,
            sequence_rows: 2,
            wal_ids: 2,
            sorted_run_ids: 1,
            ..IdDemand::default()
        };
        let mut highwater = id_highwater_with_headroom(demand);
        highwater.wal = WalId(64);
        writer.attach_ids(highwater, demand)?;
        assert!(writer.charge(Some((META, 64))));
        assert!(writer.charge(Some((COMPACTION, 64))));
        assert!(writer.charge(Some((COMPACTED, 64))));
        assert!(writer.charge(Some((COMPACTED_SECOND, 64))));
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        // The metadata revision is charged before dispatch. A lost response
        // cannot refund its run-ID reservation; multiple SSTs under that one
        // destination do not each consume a new sorted-run ID.
        assert!(!writer.charge(Some((COMPACTION, 64))));
        {
            let ledger = writer.ledger.lock().unwrap();
            let ids = ledger.ids.unwrap();
            assert_eq!(ids.remaining.manifest, 0);
            assert_eq!(ids.remaining.compactions, 0);
            assert_eq!(ids.remaining.sorted_run, 0);
            assert_eq!(ids.spendable.wal, 0);
            assert_eq!(ids.remaining.wal, u64::MAX - 66);
        }
        Ok(())
    }

    #[test]
    fn epoch_and_sequence_reservations_are_owned_before_writes() -> Outcome<()> {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate_fresh(Cost::default(), 0, u64::MAX, 0)?;
        let demand = IdDemand {
            writer_epochs: 1,
            compactor_epochs: 1,
            sequence_rows: 3,
            ..IdDemand::default()
        };
        writer.attach_ids(id_highwater_with_headroom(demand), demand)?;
        writer.reserve_builder()?;
        assert!(writer.reserve_builder().is_err());
        writer.reserve_sequence_rows(2)?;
        writer.reserve_sequence_rows(1)?;
        assert!(writer.reserve_sequence_rows(1).is_err());
        Ok(())
    }

    #[test]
    fn reject_66_files_without_room_to_repeat_drain() {
        let inventory = Cost {
            objects: 575,
            bytes: 0,
        };
        assert_eq!(Budget::new(PATH).credits(inventory, u64::MAX), 1);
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
            let ids = 128 + 64 * u64::try_from(k).unwrap();
            let exact = Cost {
                objects: 767 - (128 + 64 * k),
                bytes: 48 * MIB - 6 * MIB - 4 * u64::try_from(k).unwrap() * MIB - 1,
            };
            assert_eq!(Budget::new(PATH).credits(exact, ids), k);
            assert_eq!(Budget::new(PATH).credits(exact, ids - 1), k - 1);
            assert_eq!(
                Budget::new(PATH).credits(
                    Cost {
                        objects: exact.objects + 1,
                        ..exact
                    },
                    ids
                ),
                k - 1
            );
            assert_eq!(
                Budget::new(PATH).credits(
                    Cost {
                        bytes: exact.bytes + 1,
                        ..exact
                    },
                    ids
                ),
                k - 1
            );
        }
        assert_eq!(Budget::new(PATH).credits(Cost::default(), u64::MAX), 6);
        assert_eq!(
            Budget::new(PATH).credits(
                Cost {
                    objects: usize::MAX,
                    bytes: 0
                },
                u64::MAX
            ),
            0
        );
        assert_eq!(
            Budget::new(PATH).credits(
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
    fn fresh_admission_preserves_exact_physical_reserve() {
        let admit = |inventory| Budget::new(PATH).activate_fresh(inventory, 64, 1_264, 0);
        assert!(
            admit(Cost {
                objects: 191,
                bytes: 0
            })
            .is_ok()
        );
        assert!(
            admit(Cost {
                objects: 192,
                bytes: 0
            })
            .is_err()
        );
        assert!(
            admit(Cost {
                objects: 0,
                bytes: 14 * MIB - 1,
            })
            .is_ok()
        );
        assert!(
            admit(Cost {
                objects: 0,
                bytes: 14 * MIB,
            })
            .is_err()
        );

        let inventory = Cost {
            objects: 0,
            bytes: 14 * MIB - 1,
        };
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate_fresh(inventory, 64, 1_264, 0)
            .unwrap();
        spend_metadata(&writer, &control, false);
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        let spent = writer.ledger.lock().unwrap().dispatched;
        writer.ledger.lock().unwrap().confirmed = spent;
        assert!(
            writer
                .refresh(
                    writer.before_list().unwrap(),
                    inventory.add(spent).unwrap(),
                    Some(67)
                )
                .is_ok()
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
                    if files > 68 || (!maintenance && files > 66) {
                        assert!(activate(u64::MAX).is_err());
                        continue;
                    }
                    let attempts = Budget::minimum(files, maintenance, terminal).unwrap();
                    let current = if maintenance { DRAIN_PUTS } else { STOCK_PUTS };
                    let future = attempts.saturating_sub(1);
                    let reserve = current
                        + u64::try_from(future).unwrap() * u64::try_from(RECOVERY.objects).unwrap()
                        + if terminal { 8 } else { 128 };
                    let continuation = Budget::transition_continuation(
                        super::super::recovery_tail::Continuation::Normal,
                        maintenance,
                        files,
                    );
                    let tail = Budget::successor_tail_stage(
                        files,
                        maintenance,
                        0,
                        terminal,
                        false,
                        continuation,
                        if continuation == super::super::recovery_tail::Continuation::High {
                            CONTINUATION_DRAINS
                        } else {
                            GENERIC_DRAIN_ATTEMPTS
                        },
                    )
                    .unwrap();
                    let tail = if maintenance || terminal {
                        tail
                    } else {
                        let interrupted =
                            Budget::successor_tail(files + 2, true, 0, false).unwrap();
                        tail.max(64 + interrupted) + 120 + CLEANUP_MANIFEST_IDS
                    };
                    let minimum = reserve.max(tail);
                    assert!(
                        activate(minimum).is_ok(),
                        "files={files}, maintenance={maintenance}, terminal={terminal}, reserve={reserve}, tail={tail}, minimum={minimum}"
                    );
                    assert!(activate(minimum - 1).is_err());
                }
            }
        }
    }

    #[test]
    fn retry_credits_decrease_with_paid_interruptions_at_67_and_68() {
        use super::super::recovery_tail::Continuation::High;

        for files in [67, 68] {
            assert_eq!(Budget::minimum(files, true, false), Some(5));
            assert_eq!(Budget::drain_retry_minimum(files, 0, false), Some(5));
            assert_eq!(Budget::drain_retry_minimum(files, 1, false), Some(4));
            assert_eq!(Budget::drain_retry_minimum(files, 2, false), Some(3));
            assert_eq!(Budget::drain_retry_minimum(files, 3, false), None);

            let retained = Cost {
                objects: 256 + 2 * DRAIN.objects,
                bytes: 16 * MIB + 2 * DRAIN.bytes,
            };
            let remaining = HIGH_DRAIN_ENTRY_TAIL - 2 * DRAIN_PUTS;
            let control = Budget::new(PATH);
            let admitted = control
                .clone()
                .activate_drain_retry_stage(
                    retained, 320, remaining, files, 2, false, High, High, remaining,
                )
                .expect("a drain after two interruptions remains recoverable");
            spend_metadata(&admitted, &control, false);
            assert_eq!(
                admitted.ledger.lock().unwrap().dispatched.objects,
                DRAIN_PUTS as usize
            );

            let refused = Budget::new(PATH);
            assert!(
                refused
                    .clone()
                    .activate_drain_retry_stage(
                        retained,
                        320,
                        remaining,
                        files,
                        3,
                        false,
                        High,
                        High,
                        remaining - DRAIN_PUTS,
                    )
                    .is_err()
            );
            assert_eq!(refused.ledger.lock().unwrap().dispatched, Cost::default());
        }
        assert_eq!(Budget::drain_retry_minimum(66, 3, false), Some(3));
        assert_eq!(Budget::drain_retry_minimum(66, 1, false), Some(5));
        assert_eq!(Budget::drain_retry_minimum(66, 2, false), Some(4));

        let retry = Budget::new(PATH)
            .activate_drain_retry(
                Cost {
                    objects: 193,
                    bytes: 0,
                },
                320,
                958,
                66,
                1,
                false,
            )
            .expect("three physical retry credits fit the verified high-tail boundary");
        assert!(matches!(
            retry.ledger.lock().unwrap().phase,
            Phase::Maintenance
        ));
    }

    #[test]
    fn early_drain_retry_charges_the_gap_and_keeps_exact_physical_edges() {
        use super::super::recovery_tail::Continuation::{Low, Normal};

        let admit = |objects, bytes| {
            Budget::new(PATH)
                .activate_drain_retry_stage(
                    Cost { objects, bytes },
                    320,
                    10_000,
                    66,
                    1,
                    false,
                    Normal,
                    Low,
                    0,
                )
                .is_ok()
        };

        assert!(admit(319, 22 * MIB));
        assert!(admit(321, 22 * MIB + MIB / 2 - 1));
        assert!(!admit(322, 0));
        assert!(!admit(0, 22 * MIB + MIB / 2));
    }

    #[test]
    fn high_drain_reserve_has_exact_object_and_byte_boundaries() {
        use super::super::recovery_tail::Continuation::{High, Normal};

        for (objects, admitted) in [(321, true), (322, false)] {
            let control = Budget::new(PATH);
            let result = control.clone().activate_transition(
                Cost { objects, bytes: 0 },
                64,
                true,
                HIGH_DRAIN_ENTRY_TAIL,
                68,
                false,
                Normal,
                High,
                0,
            );
            assert_eq!(result.is_ok(), admitted, "objects={objects}");
            if !admitted {
                assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
            }
        }
        Budget::new(PATH)
            .cleanup_stage(
                Cost {
                    objects: 322,
                    bytes: 0,
                },
                HIGH_DRAIN_ENTRY_TAIL + CLEANUP_MANIFEST_IDS,
                68,
                true,
                0,
                false,
                true,
                false,
                High,
                0,
            )
            .expect("cleanup remains available when the full recovery horizon does not fit");
        for (bytes, admitted) in [(22 * MIB + MIB / 2 - 1, true), (22 * MIB + MIB / 2, false)] {
            let result = Budget::new(PATH).activate_transition(
                Cost { objects: 0, bytes },
                64,
                true,
                HIGH_DRAIN_ENTRY_TAIL,
                68,
                false,
                Normal,
                High,
                0,
            );
            assert_eq!(result.is_ok(), admitted, "bytes={bytes}");
        }
    }

    #[test]
    fn stock_reopens_preserve_the_composed_64_to_66_to_68_drain_reserve() {
        use super::super::recovery_tail::Continuation::{High, Normal};

        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 129,
                        bytes: 10 * MIB + MIB / 2 - 1,
                    },
                    64,
                    false,
                    10_000,
                    64,
                    false,
                    Normal,
                    Normal,
                    0,
                )
                .is_ok()
        );
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 130,
                        bytes: 10 * MIB,
                    },
                    64,
                    false,
                    10_000,
                    64,
                    false,
                    Normal,
                    Normal,
                    0,
                )
                .is_err()
        );
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 129,
                        bytes: 10 * MIB + MIB / 2,
                    },
                    64,
                    false,
                    10_000,
                    64,
                    false,
                    Normal,
                    Normal,
                    0,
                )
                .is_err()
        );

        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 193,
                        bytes: 14 * MIB + MIB / 2 - 1,
                    },
                    64,
                    false,
                    10_000 - STOCK_PUTS,
                    66,
                    false,
                    Normal,
                    Normal,
                    0,
                )
                .is_ok()
        );
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 194,
                        bytes: 14 * MIB,
                    },
                    64,
                    false,
                    10_000 - STOCK_PUTS,
                    66,
                    false,
                    Normal,
                    Normal,
                    0,
                )
                .is_err()
        );
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 193,
                        bytes: 14 * MIB + MIB / 2,
                    },
                    64,
                    false,
                    10_000 - STOCK_PUTS,
                    66,
                    false,
                    Normal,
                    Normal,
                    0,
                )
                .is_err()
        );

        assert_eq!(129 + STOCK_PUTS as usize, 193);
        assert_eq!(193 + STOCK_PUTS as usize, 257);
        let high = Budget::new(PATH)
            .activate_transition(
                Cost {
                    objects: 321,
                    bytes: 22 * MIB + MIB / 2 - 1,
                },
                64,
                true,
                HIGH_DRAIN_ENTRY_TAIL,
                68,
                false,
                Normal,
                High,
                0,
            )
            .expect("two retained startup grants leave the exact High drain reserve");
        assert!(matches!(
            high.ledger.lock().unwrap().phase,
            Phase::Maintenance
        ));
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 322,
                        bytes: 22 * MIB,
                    },
                    64,
                    true,
                    HIGH_DRAIN_ENTRY_TAIL,
                    68,
                    false,
                    Normal,
                    High,
                    0,
                )
                .is_err()
        );
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost {
                        objects: 321,
                        bytes: 22 * MIB + MIB / 2,
                    },
                    64,
                    true,
                    HIGH_DRAIN_ENTRY_TAIL,
                    68,
                    false,
                    Normal,
                    High,
                    0,
                )
                .is_err()
        );
    }

    #[test]
    fn low_stock_reopens_preserve_the_same_64_to_66_to_68_horizon() {
        use super::super::recovery_tail::Continuation::Low;

        for (files, objects, bytes) in [
            (64, 129, 10 * MIB + MIB / 2 - 1),
            (66, 193, 14 * MIB + MIB / 2 - 1),
        ] {
            assert!(
                Budget::new(PATH)
                    .activate_transition(
                        Cost { objects, bytes },
                        64,
                        false,
                        10_000,
                        files,
                        false,
                        Low,
                        Low,
                        0,
                    )
                    .is_ok(),
                "files={files}"
            );
            assert!(
                Budget::new(PATH)
                    .activate_transition(
                        Cost {
                            objects: objects + 1,
                            bytes
                        },
                        64,
                        false,
                        10_000,
                        files,
                        false,
                        Low,
                        Low,
                        0,
                    )
                    .is_err(),
                "files={files}"
            );
        }
    }

    #[test]
    fn retained_high_drain_grants_leave_room_for_high_zero_recovery() {
        use super::super::recovery_tail::Continuation::{High, Low, Normal};

        let mut inventory = Cost {
            objects: 256,
            bytes: 16 * MIB,
        };
        let starting_inventory = inventory;
        for (prior, required, cumulative_objects, cumulative_bytes) in [
            (0u64, 6u64, 510usize, 29 * MIB + MIB / 2),
            (1, 5, 508, 29 * MIB),
            (2, 4, 506, 28 * MIB + MIB / 2),
        ] {
            let retained = Cost {
                objects: prior as usize * DRAIN.objects,
                bytes: prior * DRAIN.bytes,
            };
            let future = Cost {
                objects: DRAIN.objects
                    + (required as usize - 1) * RECOVERY.objects
                    + ORDINARY.objects
                    + CLEANUP_RESERVE.objects,
                bytes: DRAIN.bytes
                    + (required - 1) * RECOVERY.bytes
                    + ORDINARY.bytes
                    + CLEANUP_RESERVE.bytes,
            };
            let cumulative = retained.add(future).unwrap();
            assert_eq!(cumulative.objects, cumulative_objects);
            assert_eq!(cumulative.bytes, cumulative_bytes);
            assert!(starting_inventory.fits(cumulative, u64::MAX, STOP));
        }
        let high_to_low = Cost {
            objects: DRAIN.objects
                + 2 * RECOVERY.objects
                + ORDINARY.objects
                + CLEANUP_RESERVE.objects,
            bytes: DRAIN.bytes + 2 * RECOVERY.bytes + ORDINARY.bytes + CLEANUP_RESERVE.bytes,
        };
        let retained = Cost {
            objects: 3 * DRAIN.objects,
            bytes: 3 * DRAIN.bytes,
        };
        let cumulative = retained.add(high_to_low).unwrap();
        assert_eq!(cumulative.objects, 504);
        assert_eq!(cumulative.bytes, 28 * MIB);
        assert!(starting_inventory.fits(cumulative, u64::MAX, STOP));

        let mut remaining = HIGH_DRAIN_ENTRY_TAIL;
        // Cleanup is a separate refusal-only invocation. The admitted High
        // path starts from inventory captured before any GC keys exist.
        for prior in 0..3 {
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control
                    .clone()
                    .activate_transition(inventory, 64, true, remaining, 68, false, Normal, High, 0)
            } else {
                control.clone().activate_drain_retry_stage(
                    inventory,
                    64,
                    remaining,
                    68,
                    prior,
                    false,
                    High,
                    High,
                    HIGH_DRAIN_ENTRY_TAIL - prior * DRAIN_PUTS,
                )
            }
            .expect("retained High drains preserve each retry reserve");
            spend_metadata(&drain, &control, false);
            let spent = drain.ledger.lock().unwrap().dispatched;
            assert_eq!(spent.objects, DRAIN_PUTS as usize);
            assert_eq!(spent.bytes, 3 * MIB + MIB / 2);
            inventory = inventory.add(spent).unwrap();
            remaining -= DRAIN_PUTS;
        }
        assert_eq!(inventory.objects, 442);
        assert_eq!(inventory.bytes, 16 * MIB + 3 * (3 * MIB + MIB / 2));

        assert_eq!(remaining, HIGH_AFTER_DRAIN_TAIL);
        for prior in 0..3 {
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control.clone().activate_transition(
                    inventory,
                    64,
                    true,
                    remaining,
                    0,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    inventory,
                    64,
                    remaining,
                    0,
                    prior,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            }
            .expect("retained High-to-Low drains preserve each retry reserve");
            spend_metadata(&drain, &control, false);
            let spent = drain.ledger.lock().unwrap().dispatched;
            assert_eq!(spent.objects, DRAIN_PUTS as usize);
            inventory = inventory.add(spent).unwrap();
            remaining -= DRAIN_PUTS;
        }
        assert_eq!(inventory.objects, 628);
        assert_eq!(remaining, LOW_AFTER_DRAIN_TAIL + CLEANUP_MANIFEST_IDS);
        assert!(inventory.objects < STOP.objects && inventory.bytes < STOP.bytes);

        let control = Budget::new(PATH);
        assert!(
            control
                .clone()
                .activate_transition(
                    inventory,
                    64,
                    false,
                    remaining,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_AFTER_DRAIN_TAIL,
                )
                .is_err()
        );
        assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
        Budget::new(PATH)
            .cleanup_stage(
                inventory,
                remaining,
                0,
                false,
                0,
                false,
                true,
                false,
                Low,
                LOW_AFTER_DRAIN_TAIL,
            )
            .expect("cleanup-only remains admitted while collected debt is retained");
    }

    #[test]
    fn failed_collection_charges_physical_puts_without_spending_wal_ids() {
        let cleanup = Budget::new(PATH);
        assert_eq!(Budget::successor_tail(68, true, 1, false), Some(1_575));
        assert!(
            cleanup
                .cleanup(Cost::default(), 1_575, 68, true, 1, false, true)
                .is_err()
        );
        cleanup
            .cleanup(Cost::default(), 1_576, 68, true, 1, false, true)
            .unwrap();
        assert_eq!(Budget::successor_tail(68, true, 2, false), Some(1_513));
    }

    #[test]
    fn cleanup_bounds_expiry_manifest_and_reserves_its_id() {
        use super::super::recovery_tail::Continuation::Low;

        assert_eq!(MAX_MANIFEST_BYTES, CLEANUP.bytes - 40);
        let setup = |budget: &Budget, remaining, manifest_prune| {
            budget.cleanup_stage(
                Cost::default(),
                remaining,
                66,
                true,
                0,
                false,
                manifest_prune,
                false,
                Low,
                LOW_DRAIN_TAIL,
            )
        };
        let cleanup = Budget::new(PATH);
        assert!(setup(&cleanup, LOW_DRAIN_TAIL - 1, true).is_err());
        setup(&cleanup, LOW_DRAIN_TAIL, true).unwrap();
        assert!(cleanup.charge(Some((META, MAX_MANIFEST_BYTES))));
        assert!(cleanup.charge(Some((GC_MANIFEST, 20))));
        assert!(cleanup.charge(Some((GC_COMPACTIONS, 20))));
        let ledger = cleanup.ledger.lock().unwrap();
        assert_eq!(
            ledger.dispatched,
            Cost {
                objects: 3,
                bytes: CLEANUP.bytes
            }
        );
        assert_eq!(ledger.successor_puts, 1);
        drop(ledger);

        let no_prune = Budget::new(PATH);
        setup(&no_prune, LOW_DRAIN_TAIL - 1, false).unwrap();
        assert!(!no_prune.charge(Some((META, 1))));
        let no_prune_boundaries = Budget::new(PATH);
        setup(&no_prune_boundaries, LOW_DRAIN_TAIL - 1, false).unwrap();
        assert!(no_prune_boundaries.charge(Some((GC_MANIFEST, 20))));
        assert!(no_prune_boundaries.charge(Some((GC_COMPACTIONS, 20))));

        let too_many_manifests = Budget::new(PATH);
        setup(&too_many_manifests, LOW_DRAIN_TAIL, true).unwrap();
        assert!(too_many_manifests.charge(Some((META, 1))));
        assert!(!too_many_manifests.charge(Some((META, 1))));

        let too_large_boundary = Budget::new(PATH);
        setup(&too_large_boundary, LOW_DRAIN_TAIL, true).unwrap();
        assert!(!too_large_boundary.charge(Some((GC_MANIFEST, 21))));

        let repeated_boundary = Budget::new(PATH);
        setup(&repeated_boundary, LOW_DRAIN_TAIL, true).unwrap();
        assert!(repeated_boundary.charge(Some((GC_MANIFEST, 20))));
        assert!(!repeated_boundary.charge(Some((GC_MANIFEST, 0))));

        let oversized = Budget::new(PATH);
        setup(&oversized, LOW_DRAIN_TAIL, true).unwrap();
        assert!(!oversized.charge(Some((META, MAX_MANIFEST_BYTES + 1))));
        assert!(oversized.check().is_err());
        assert_eq!(oversized.ledger.lock().unwrap().dispatched, Cost::default());
    }

    #[test]
    fn low_sentinel_reserves_expiry_prune_before_its_three_pass_drain() {
        use super::super::recovery_tail::Continuation::Low;

        for (remaining, admitted) in [(LOW_DRAIN_TAIL - 1, false), (LOW_DRAIN_TAIL, true)] {
            let cleanup = Budget::new(PATH);
            let result = cleanup.cleanup_stage(
                Cost {
                    objects: 449,
                    bytes: 30 * MIB,
                },
                remaining,
                0,
                true,
                0,
                false,
                true,
                false,
                Low,
                LOW_DRAIN_TAIL,
            );
            assert_eq!(result.is_ok(), admitted);
            if !admitted {
                assert_eq!(cleanup.ledger.lock().unwrap().dispatched, Cost::default());
            }
        }
    }

    #[test]
    fn low_manifest_only_gaps_recompute_the_horizon_from_inventory() {
        use super::super::recovery_tail::Continuation::{Low, Normal};

        for files in 0..=2 {
            for gap in 1..=2 {
                assert!(Budget::low_manifest_retry(files, 0, gap, Low, 393));
                assert!(Budget::low_manifest_retry(files, gap, 0, Low, 393));
            }
            assert!(Budget::low_manifest_retry(files, 1, 1, Low, 393));
            assert!(!Budget::low_manifest_retry(files, 1, 2, Low, 393));
            assert!(!Budget::low_manifest_retry(files, 2, 1, Low, 393));
        }
        assert!(!Budget::low_manifest_retry(0, 0, 3, Low, LOW_READY_TAIL));
        assert!(!Budget::low_manifest_retry(0, 0, 1, Normal, LOW_READY_TAIL));
        assert!(!Budget::low_manifest_retry(0, 0, 1, Low, 0));
        assert!(!Budget::low_manifest_retry(0, 0, 1, Low, LOW_DRAIN_TAIL));
        assert!(!Budget::low_manifest_retry(66, 0, 1, Low, LOW_READY_TAIL));
        assert!(!Budget::low_manifest_retry(68, 0, 2, Low, LOW_READY_TAIL));
        assert!(Budget::low_recomputes_tail(Low, LOW_READY_TAIL));
        assert!(!Budget::low_recomputes_tail(Low, 392));
        assert!(Budget::low_recomputes_tail(Low, 72));
        assert!(Budget::low_recomputes_tail(Low, 8));
        assert!(!Budget::low_recomputes_tail(Low, LOW_REOPEN_TAIL));
        assert!(!Budget::low_recomputes_tail(Low, LOW_DRAIN_TAIL));

        assert_eq!(LOW_STOCK_ADMISSION_TAIL, 577);
        assert_eq!(LOW_READY_TAIL, 709);
        let retry = Budget::new(PATH)
            .activate_transition(Cost::default(), 0, false, 707, 0, false, Low, Low, 0)
            .expect("the verified store inventory funds a fresh Low horizon");
        assert_eq!(retry.ready_tail().unwrap(), 392);
        assert!(
            Budget::new(PATH)
                .activate_transition(Cost::default(), 0, false, 576, 0, false, Low, Low, 0)
                .is_err()
        );

        let cold_reopen = Budget::new(PATH)
            .activate_transition(Cost::default(), 0, false, 642, 0, false, Low, Low, 0)
            .expect("the recomputed Low horizon admits a cold writable reopen");
        assert_eq!(cold_reopen.ready_tail().unwrap(), 392);
        assert!(
            Budget::new(PATH)
                .activate_transition(Cost::default(), 0, false, 577, 0, false, Low, Low, 0)
                .is_ok()
        );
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
                        bytes: 18 * MIB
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
        let activate = |remaining| Budget::new(PATH).activate_fresh(empty, 64, remaining, 0);
        assert!(activate(1_262).is_err());
        let writer = activate(1_264).unwrap();
        let credits = Budget::new(PATH).credits(empty, 1_264);
        assert!(writer.charge(Some((META, 1))));
        writer.confirmed(1);
        let before = writer.before_list().unwrap();
        assert!(writer.refresh(before, empty, None).is_ok());
        assert!(Budget::new(PATH).credits(empty, 1_263) <= credits);
    }

    #[test]
    fn writable_ready_preflight_requires_the_first_ordinary_wal_grant() {
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        for (remaining, can_write) in [(1_263, false), (1_264, true)] {
            let control = Budget::new(PATH);
            let writer = match control
                .clone()
                .activate_fresh(Cost::default(), 64, remaining, 0)
            {
                Ok(writer) if can_write => writer,
                Err(_) if !can_write => {
                    assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
                    continue;
                }
                Ok(_) => panic!("underfunded open was admitted"),
                Err(error) => panic!("funded open was refused: {error}"),
            };
            spend_metadata(&writer, &control, false);
            assert!(writer.charge(Some((FENCE, 0))));
            assert!(writer.charge(Some((OWNER, MIB / 2))));

            let spent = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(
                spent,
                Cost {
                    objects: 64,
                    bytes: 4 * MIB
                }
            );
            assert_eq!(writer.ledger.lock().unwrap().successor_puts, 64);
            writer.ledger.lock().unwrap().confirmed = spent;
            let before = writer.before_list().unwrap();
            let admitted = writer.refresh(before, spent, Some(67)).is_ok();
            assert_eq!(admitted, can_write);
            if admitted {
                assert!(writer.charge(Some((&wal(67), MIB / 2))));
            } else {
                assert_eq!(writer.ledger.lock().unwrap().dispatched, spent);
            }
        }
    }

    #[test]
    fn fresh_ready_keeps_the_exact_first_cold_reopen_tail() {
        use super::super::recovery_tail::Continuation::Normal;
        let fresh = Budget::new(PATH);
        let writer = fresh
            .clone()
            .activate_fresh(Cost::default(), 64, 1_264, 0)
            .unwrap();
        spend_metadata(&writer, &fresh, false);
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        let spent = writer.ledger.lock().unwrap().dispatched;
        assert_eq!(spent.objects, STOCK_PUTS as usize);
        writer.ledger.lock().unwrap().confirmed = spent;
        writer
            .refresh(writer.before_list().unwrap(), spent, Some(67))
            .unwrap();
        assert!(writer.charge(Some((COMPACTION, 1))));
        let ready_tail = writer.ready_tail().unwrap();
        assert_eq!(ready_tail, LOW_REOPEN_TAIL);

        for files in [0, 2] {
            assert!(
                Budget::new(PATH)
                    .activate_transition(
                        spent, 66, false, ready_tail, files, false, Normal, Normal, ready_tail,
                    )
                    .is_ok()
            );
            let control = Budget::new(PATH);
            assert!(
                control
                    .clone()
                    .activate_transition(
                        spent,
                        66,
                        false,
                        ready_tail - 1,
                        files,
                        false,
                        Normal,
                        Normal,
                        ready_tail,
                    )
                    .is_err()
            );
            assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
        }
    }

    #[test]
    fn ready_dispatch_keeps_the_next_open_id_tail_before_each_put() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate_fresh(Cost::default(), 64, 1_264, 0)
            .unwrap();
        spend_metadata(&writer, &control, false);
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        let current = writer.ledger.lock().unwrap().dispatched;
        writer.ledger.lock().unwrap().confirmed = current;
        writer
            .refresh(writer.before_list().unwrap(), current, Some(67))
            .unwrap();

        for _ in 0..ORDINARY_WORK_PUTS {
            assert!(writer.charge(Some((META, 1))));
        }
        for _ in 0..CONTROL_PUTS {
            assert!(control.charge(Some((META, 1))));
        }
        {
            let ledger = writer.ledger.lock().unwrap();
            assert_eq!(ledger.ordinary_spent, 119);
            assert_eq!(
                ledger.remaining_ids - ledger.successor_puts,
                ledger.ready_tail + 1
            );
        }
        assert!(!writer.charge(Some((COMPACTION, 1))));
        assert!(writer.check().is_err());
    }

    #[test]
    fn current_grant_is_consumed_once_across_ready_and_reopen() {
        let inventory = Cost {
            objects: 127,
            bytes: 0,
        };
        let control = Budget::new(PATH);
        let first = control
            .clone()
            .activate(inventory, 64, false, 1_268, 0, false)
            .unwrap();
        spend_metadata(&first, &control, false);
        assert!(first.charge(Some((FENCE, 0))));
        assert!(first.charge(Some((OWNER, MIB / 2))));
        let first_spent = first.ledger.lock().unwrap().dispatched;
        assert_eq!(
            first_spent,
            Cost {
                objects: 64,
                bytes: 4 * MIB,
            }
        );
        let first_ready = inventory.add(first_spent).unwrap();
        first.ledger.lock().unwrap().confirmed = first_spent;
        assert!(
            first
                .refresh(first.before_list().unwrap(), first_ready, Some(67))
                .is_ok()
        );
        assert_eq!(Budget::new(PATH).credits(first_ready, 512), 6);

        let control = Budget::new(PATH);
        let second = control
            .clone()
            .activate(first_ready, 66, false, 1_204, 0, false)
            .unwrap();
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        spend_metadata(&second, &control, false);
        assert!(second.charge(Some((&wal(67), 0))));
        assert!(second.charge(Some((&wal(68), MIB / 2))));
        let second_spent = second.ledger.lock().unwrap().dispatched;
        assert_eq!(
            second_spent,
            Cost {
                objects: 64,
                bytes: 4 * MIB,
            }
        );
        let second_ready = first_ready.add(second_spent).unwrap();
        second.ledger.lock().unwrap().confirmed = second_spent;
        assert!(
            second
                .refresh(second.before_list().unwrap(), second_ready, Some(69))
                .is_ok()
        );
        assert_eq!(Budget::new(PATH).credits(second_ready, 448), 5);
    }

    #[test]
    fn repeated_fixed_gc_boundary_overwrites_do_not_spend_successor_ids() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate_fresh(Cost::default(), 64, 1_264, 0)
            .unwrap();
        for _ in 0..RECOVERY_WORK_PUTS {
            assert!(writer.charge(Some((META, 1))));
        }
        for _ in 0..6 {
            assert!(control.charge(Some((META, 1))));
        }
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        assert!(control.charge(Some((GC_MANIFEST, 1))));
        assert!(control.charge(Some((GC_COMPACTIONS, 1))));
        let initial = writer.ledger.lock().unwrap().dispatched;
        assert_eq!(initial.objects, STOCK_PUTS as usize);
        writer.ledger.lock().unwrap().confirmed = initial;
        let before = writer.before_list().unwrap();
        assert!(writer.refresh(before, initial, Some(67)).is_ok());

        let control = Budget {
            limits: writer.limits,
            ledger: writer.ledger.clone(),
            control: true,
        };
        for _ in 0..33 {
            assert!(control.charge(Some((GC_MANIFEST, 1))));
            control.confirmed(1);
            assert!(control.charge(Some((GC_COMPACTIONS, 1))));
            control.confirmed(1);
            let before = writer.before_list().unwrap();
            assert!(writer.refresh(before, initial, None,).is_ok());
            let before = writer.before_list().unwrap();
            assert!(writer.refresh(before, initial, Some(67),).is_ok());
        }
        let ledger = writer.ledger.lock().unwrap();
        assert_eq!(ledger.dispatched.objects, STOCK_PUTS as usize + 66);
        assert_eq!(ledger.successor_puts, STOCK_PUTS - 2);
    }

    #[test]
    fn work_denial_preserves_the_control_reserve_but_both_latches_stop_authority() {
        let empty = Cost::default();
        for (ordinary, limit) in [(false, MIB / 2), (true, MIB)] {
            let control = Budget::new(PATH);
            let work = control
                .clone()
                .activate(empty, 64, false, u64::MAX, 64, false)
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
            .activate(empty, 64, false, u64::MAX, 64, false)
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
                    .activate(empty, 64, false, u64::MAX, 64, false)
                    .unwrap();
                if ordinary {
                    work.refresh(empty, empty, None).unwrap();
                }
                for _ in 0..count {
                    assert!(work.charge(Some((COMPACTION, size))));
                }
                assert!(!work.charge(Some((META, 1))));
                let mut remaining = limit;
                while remaining != 0 {
                    let bytes = remaining.min(MAX_MANIFEST_BYTES);
                    assert!(control.charge(Some((META, bytes))));
                    remaining -= bytes;
                }
                assert!(!control.charge(Some((META, 1))));
            }
        }
    }

    #[test]
    fn owner_wal_cannot_spend_the_ordinary_allowance() {
        let writer = Budget::new(PATH)
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
            .unwrap();
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(!writer.charge(Some((OWNER, MIB / 2 + 1))));
    }

    // Fill both metadata pools, leaving only the separately reserved WAL slots.
    fn spend_metadata(writer: &Budget, control: &Budget, ordinary: bool) {
        let (work, bytes, reserved) = if ordinary {
            (ORDINARY_WORK_PUTS, 3 * MIB, MIB)
        } else {
            (RECOVERY_WORK_PUTS, 3 * MIB, MIB / 2)
        };
        for i in 0..work {
            let n = if i == 0 {
                bytes - u64::try_from(work - 1).unwrap() * 24576
            } else {
                24576
            };
            assert!(writer.charge(Some((COMPACTION, n))));
        }
        for _ in 0..8 {
            assert!(control.charge(Some((META, reserved / 8))));
        }
    }

    fn spend_low_update(writer: &Budget, control: &Budget, wal_id: u64) -> Outcome<()> {
        writer.reserve_sequence_rows(super::super::recovery_tail::MAX_BATCH_ROWS)?;
        for _ in 0..ORDINARY_WORK_PUTS {
            assert!(writer.charge(Some((COMPACTION, 1))));
        }
        for _ in 0..CONTROL_PUTS {
            assert!(control.charge(Some((META, 1))));
        }
        let wal = format!("{PATH}/wal/{wal_id:020}.sst");
        assert!(writer.charge(Some((&wal, MIB / 2))));
        Ok(())
    }

    fn finish_low_startup(
        writer: &Budget,
        control: &Budget,
        fence: &str,
        owner: &str,
        next_wal: u64,
    ) -> Outcome<Cost> {
        writer.reserve_builder()?;
        spend_metadata(writer, control, false);
        writer.reserve_sequence_rows(1)?;
        assert!(writer.charge(Some((fence, 0))));
        assert!(writer.charge(Some((owner, MIB / 2))));
        let spent = writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched;
        writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .confirmed = spent;
        writer.refresh(writer.before_list()?, spent, Some(next_wal))?;
        Ok(spent)
    }

    #[test]
    fn low_stage_keeps_the_cold_reopen_reserve_after_a_full_ordinary_update() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Low;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let current = IdDemand::low_for_tail(rows, LOW_STOCK_ADMISSION_TAIL)?;
        let successor = IdDemand::low_successor_for_tail(rows, 392, false)?;
        let full = current.plus(successor)?;
        let control = Budget::new(PATH);
        control.attach_ids(id_highwater_with_headroom(full), current)?;
        let writer = control.clone().activate_transition(
            Cost::default(),
            64,
            false,
            LOW_STOCK_ADMISSION_TAIL,
            0,
            false,
            Low,
            Low,
            0,
        )?;
        writer.reserve_builder()?;
        spend_metadata(&writer, &control, false);
        writer.reserve_sequence_rows(1)?;
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        let startup = writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched;
        writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .confirmed = startup;
        writer.refresh(writer.before_list()?, startup, Some(67))?;
        spend_low_update(&writer, &control, 67)?;

        let ledger = control.ledger.lock().map_err(|_| "storage accounting")?;
        assert_eq!(ledger.ordinary_spent, ORDINARY.objects as u64);
        assert_eq!(ledger.successor_puts, STOCK_PUTS + ORDINARY.objects as u64);
        let remaining = ledger.ids.ok_or("missing ID ledger")?.remaining;
        assert!(remaining.manifest >= successor.manifest_revisions);
        assert!(remaining.compactions >= successor.compactions_revisions);
        assert!(remaining.writer_epoch >= successor.writer_epochs);
        assert!(remaining.compactor_epoch >= successor.compactor_epochs);
        assert!(remaining.sequence >= successor.sequence_rows);
        assert!(remaining.wal >= successor.wal_ids);
        assert!(remaining.sorted_run >= successor.sorted_run_ids);
        let cold_highwater = IdHighwater::new(
            u64::MAX - remaining.manifest,
            u64::MAX - remaining.compactions,
            u64::MAX - remaining.writer_epoch,
            u64::MAX - remaining.compactor_epoch,
            u64::MAX - remaining.sequence,
            u64::MAX - remaining.wal - successor.wal_lookup_guard,
            u64::from(u32::MAX) - remaining.sorted_run,
        );
        assert!(IdLedger::admitted(cold_highwater, successor).is_ok());
        Ok(())
    }

    #[test]
    fn nonfresh_reopen_consumes_one_reserved_credit_at_each_low_suffix() {
        let inventory = Cost {
            objects: 0,
            bytes: 0,
        };
        for start in 0..=64 {
            for appended in 0..=2 {
                let control = Budget::new(PATH);
                let writer = control
                    .clone()
                    .activate(inventory, 64, false, 10_000, start, false)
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
                let ids = 10_000 - u64::try_from(spent.objects).unwrap();
                assert_eq!(Budget::new(PATH).credits(after, ids), 6);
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
                    assert!(retry(false).is_ok());
                }
            }
        }
    }

    #[test]
    fn terminal_stock_requires_reclaimed_successor_room_for_ordinary_work() {
        let empty = Cost::default();
        let high = Cost {
            objects: 567,
            bytes: 0,
        };
        assert_eq!(Budget::new(PATH).credits(high, u64::MAX), 1);
        assert!(
            Budget::new(PATH)
                .activate(high, 0, false, u64::MAX, 0, true)
                .is_ok()
        );
        for ids in [135, 136, 191, 192, 255, 256, 257, 511, 512, 513] {
            let admission = Budget::new(PATH).activate(empty, 0, false, ids, 0, true);
            if ids < 136 {
                assert!(admission.is_err());
                continue;
            }
            let writer = admission.unwrap();
            assert_eq!(
                writer.refresh(empty, high, Some(1)).is_ok(),
                ids >= 192,
                "ids={ids}"
            );
            assert_eq!(
                writer.refresh(empty, empty, Some(1)).is_ok(),
                ids >= 192,
                "ids={ids}"
            );
        }
        let physical_edge = Cost {
            objects: 0,
            bytes: 38 * MIB,
        };
        for (bytes, fits) in [(38 * MIB - 1, true), (38 * MIB, false)] {
            let writer = Budget::new(PATH)
                .activate(Cost::default(), 0, false, 192, 0, true)
                .unwrap();
            assert_eq!(
                writer
                    .refresh(
                        empty,
                        Cost {
                            bytes,
                            ..physical_edge
                        },
                        Some(1)
                    )
                    .is_ok(),
                fits
            );
        }
    }

    #[test]
    fn terminal_empty_reopen_keeps_one_recovery_and_cleanup_reserve() {
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate(Cost::default(), 64, false, 512, 0, true)
            .unwrap();
        assert!(writer.charge(Some((FENCE, 0))));
        writer.confirmed(0);
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        writer.confirmed(MIB / 2);

        let before = writer.before_list().unwrap();
        let inventory = Cost {
            objects: 2,
            bytes: MIB / 2,
        };
        writer.refresh(before, inventory, None).unwrap();
        for _ in 0..111 {
            assert!(writer.charge(Some((META, 1))));
            writer.confirmed(1);
        }
        for _ in 0..8 {
            assert!(control.charge(Some((META, 1))));
            control.confirmed(1);
        }
        let inventory = Cost {
            objects: 121,
            bytes: MIB / 2 + 119,
        };
        let remaining = 512 - 121;
        assert!(Budget::new(PATH).credits(inventory, remaining) >= 1);
        assert!(
            writer
                .refresh(writer.before_list().unwrap(), inventory, None)
                .is_ok()
        );
        assert!(
            Budget::new(PATH)
                .activate(inventory, 66, false, remaining, 2, true)
                .is_err()
        );
    }

    #[test]
    fn terminal_open_refuses_without_the_full_successor_tail() {
        let control = Budget::new(PATH);
        assert!(
            control
                .clone()
                .activate(Cost::default(), 64, false, 130, 1, true)
                .is_err()
        );
        assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
    }

    #[test]
    fn post_low_drain_current_inclusive_tail_is_exact() {
        use super::super::recovery_tail::Continuation::Low;
        assert_eq!(
            Budget::new(PATH).low_successor_tail(Cost::default(), 513, 0, false),
            Some(512)
        );
        assert_eq!(
            Budget::new(PATH).low_successor_tail(Cost::default(), 512, 0, false),
            None
        );
        assert_eq!(
            Budget::new(PATH).low_successor_tail(Cost::default(), 256, 0, false),
            None
        );
        assert_eq!(
            Budget::new(PATH).low_successor_tail(Cost::default(), 257, 0, false),
            None
        );
        assert!(
            Budget::new(PATH)
                .activate_stage(Cost::default(), 68, false, 256, 0, false, Low)
                .is_err()
        );
        for (remaining, admitted) in [(575, false), (576, false), (577, true)] {
            let control = Budget::new(PATH);
            let writer = control.clone().activate_stage(
                Cost::default(),
                64,
                false,
                remaining,
                0,
                false,
                Low,
            );
            assert_eq!(writer.is_ok(), admitted, "remaining={remaining}");
            if !admitted {
                assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
                continue;
            }
            let writer = writer.unwrap();
            spend_metadata(&writer, &control, false);
            assert!(writer.charge(Some((FENCE, 0))));
            assert!(writer.charge(Some((OWNER, MIB / 2))));
            let current = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(current.objects, STOCK_PUTS as usize);
            writer.ledger.lock().unwrap().confirmed = current;
            assert!(
                writer
                    .refresh(writer.before_list().unwrap(), current, Some(67))
                    .is_ok()
            );
            assert_eq!(writer.ready_tail().unwrap(), 392);
            assert!(writer.charge(Some((META, 1))));
        }
    }

    #[test]
    fn high_continuation_never_admits_a_stock_open() {
        use super::super::recovery_tail::Continuation::High;
        for remaining in [513, 577, 827, 947, 948, 1_134] {
            let control = Budget::new(PATH);
            assert!(
                control
                    .clone()
                    .activate_transition(
                        Cost::default(),
                        64,
                        false,
                        remaining,
                        0,
                        false,
                        High,
                        High,
                        0,
                    )
                    .is_err()
            );
            assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
        }
    }

    #[test]
    fn high_empty_interruption_keeps_three_low_drain_attempts_and_successor_grants() {
        use super::super::recovery_tail::Continuation::{High, Low};
        let mut inventory = Cost {
            objects: 441,
            bytes: 18 * MIB + MIB / 2,
        };
        // The Low continuation has three drain attempts, so preserve that
        // grant horizon even when old SST deletion fails at this boundary.
        for (remaining, prior) in [(1_451, 0), (1_389, 1), (1_327, 2)] {
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control.clone().activate_transition(
                    inventory,
                    64,
                    true,
                    remaining,
                    0,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    inventory,
                    64,
                    remaining,
                    0,
                    prior,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            }
            .unwrap();
            spend_metadata(&drain, &control, false);
            assert_eq!(
                drain.ledger.lock().unwrap().ready_recovery,
                2 - prior as usize
            );
            assert_eq!(drain.ready_tail().unwrap(), LOW_AFTER_DRAIN_TAIL);
            inventory = inventory
                .add(drain.ledger.lock().unwrap().dispatched)
                .unwrap();
        }
        assert_eq!(inventory.objects, 627);
        assert_eq!(inventory.bytes, 29 * MIB);
        let blocked = Budget::new(PATH);
        assert!(
            blocked
                .clone()
                .activate_transition(
                    inventory,
                    64,
                    false,
                    LOW_AFTER_DRAIN_TAIL,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_AFTER_DRAIN_TAIL,
                )
                .is_err()
        );
        assert_eq!(blocked.ledger.lock().unwrap().dispatched, Cost::default());
        blocked
            .cleanup_stage(
                inventory,
                LOW_AFTER_DRAIN_TAIL,
                0,
                false,
                0,
                false,
                false,
                false,
                Low,
                LOW_AFTER_DRAIN_TAIL,
            )
            .expect("offline collection remains available before the Low stock reopen");
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    inventory,
                    64,
                    false,
                    LOW_AFTER_DRAIN_TAIL,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_AFTER_DRAIN_TAIL,
                )
                .is_err(),
            "failed low-stage collection must not credit any physical objects"
        );
        // A failed delete cannot release the next writer reserve. A later
        // successful collection is measured at its exact physical boundary.
        inventory = Cost {
            objects: 191,
            bytes: 14 * MIB - 1,
        };
        let writer = Budget::new(PATH)
            .activate_transition(
                inventory,
                64,
                false,
                LOW_AFTER_DRAIN_TAIL,
                0,
                false,
                Low,
                Low,
                LOW_AFTER_DRAIN_TAIL,
            )
            .expect("Low owner can open after eligible debt is actually reclaimed");
        assert_eq!(writer.ready_tail().unwrap(), LOW_REOPEN_TAIL);
        assert!(
            Budget::new(PATH)
                .activate_drain_retry_stage(
                    Cost::default(),
                    64,
                    1_193,
                    0,
                    2,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
                .is_err()
        );
        assert!(
            Budget::new(PATH)
                .activate_drain_retry_stage(
                    Cost::default(),
                    64,
                    1_326,
                    0,
                    3,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
                .is_err()
        );
    }

    #[test]
    fn high_to_low_drain_reserve_keeps_strict_object_and_byte_ceilings() {
        use super::super::recovery_tail::Continuation::{High, Low};
        let admit = |inventory| {
            Budget::new(PATH).activate_transition(
                inventory,
                64,
                true,
                HIGH_AFTER_DRAIN_TAIL,
                0,
                false,
                High,
                Low,
                HIGH_AFTER_DRAIN_TAIL,
            )
        };
        assert!(
            admit(Cost {
                objects: 449,
                bytes: 30 * MIB + MIB / 2 - 1,
            })
            .is_ok()
        );
        assert!(
            admit(Cost {
                objects: 450,
                bytes: 0,
            })
            .is_err()
        );
        assert!(
            admit(Cost {
                objects: 0,
                bytes: 30 * MIB + MIB / 2,
            })
            .is_err()
        );
    }

    #[test]
    fn low_sentinel_drain_reserve_keeps_three_passes_under_retained_debt() {
        use super::super::recovery_tail::Continuation::Low;
        let mut inventory = Cost {
            objects: 439,
            bytes: 26 * MIB,
        };
        for (remaining, prior) in [(895, 0), (833, 1), (771, 2)] {
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control.clone().activate_transition(
                    inventory,
                    64,
                    true,
                    remaining,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_DRAIN_TAIL,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    inventory,
                    64,
                    remaining,
                    0,
                    prior,
                    false,
                    Low,
                    Low,
                    LOW_DRAIN_TAIL,
                )
            }
            .unwrap();
            spend_metadata(&drain, &control, false);
            assert_eq!(
                drain.ledger.lock().unwrap().ready_recovery,
                2 - prior as usize
            );
            assert_eq!(drain.ready_tail().unwrap(), LOW_READY_TAIL);
            inventory = inventory
                .add(drain.ledger.lock().unwrap().dispatched)
                .unwrap();
        }
        assert_eq!(inventory.objects, 625);
        assert_eq!(inventory.bytes, 36 * MIB + MIB / 2);

        let admit = |inventory| {
            Budget::new(PATH).activate_transition(
                inventory,
                64,
                true,
                LOW_DRAIN_TAIL,
                0,
                false,
                Low,
                Low,
                LOW_DRAIN_TAIL,
            )
        };
        assert!(
            admit(Cost {
                objects: 449,
                bytes: 30 * MIB + MIB / 2 - 1,
            })
            .is_ok()
        );
        assert!(
            admit(Cost {
                objects: 450,
                bytes: 0,
            })
            .is_err()
        );
        assert!(
            admit(Cost {
                objects: 0,
                bytes: 30 * MIB + MIB / 2,
            })
            .is_err()
        );
    }

    #[test]
    fn high_recovery_stage_carries_exact_low_owner_tail_through_cold_reopens() {
        use super::super::recovery_tail::Continuation::{High, Low, Normal};
        assert_eq!(LOW_READY_TAIL, 709);
        assert_eq!(LOW_REOPEN_TAIL, 1_080);
        assert_eq!(LOW_AFTER_DRAIN_TAIL, 1_264);
        assert_eq!(LOW_DRAIN_TAIL, 896);
        assert_eq!(HIGH_AFTER_DRAIN_TAIL, 1_451);

        for (prior, floor) in [(0, 1_637), (1, 1_575), (2, 1_513)] {
            assert_eq!(Budget::successor_tail(68, true, prior, false), Some(floor));
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control.clone().activate_transition(
                    Cost::default(),
                    64,
                    true,
                    floor,
                    68,
                    false,
                    Normal,
                    High,
                    0,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    Cost::default(),
                    64,
                    floor,
                    68,
                    prior,
                    false,
                    Normal,
                    High,
                    0,
                )
            }
            .unwrap();
            spend_metadata(&drain, &control, false);
            assert_eq!(drain.ready_tail().unwrap(), HIGH_AFTER_DRAIN_TAIL);
        }

        assert!(Budget::continuation_requires_drain(
            High,
            HIGH_AFTER_DRAIN_TAIL
        ));
        for (prior, floor) in [(0, 1_450), (1, 1_388), (2, 1_326)] {
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control.clone().activate_transition(
                    Cost::default(),
                    64,
                    true,
                    floor,
                    0,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    Cost::default(),
                    64,
                    floor,
                    0,
                    prior,
                    false,
                    High,
                    Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            }
            .unwrap();
            spend_metadata(&drain, &control, false);
            assert_eq!(drain.ready_tail().unwrap(), LOW_AFTER_DRAIN_TAIL);
        }

        let first = Budget::new(PATH)
            .activate_transition(
                Cost::default(),
                64,
                false,
                LOW_AFTER_DRAIN_TAIL,
                0,
                false,
                Low,
                Low,
                LOW_AFTER_DRAIN_TAIL,
            )
            .unwrap();
        assert_eq!(first.ready_tail().unwrap(), LOW_REOPEN_TAIL);
        let second = Budget::new(PATH)
            .activate_transition(
                Cost::default(),
                64,
                false,
                LOW_REOPEN_TAIL,
                0,
                false,
                Low,
                Low,
                LOW_REOPEN_TAIL,
            )
            .unwrap();
        assert_eq!(second.ready_tail().unwrap(), LOW_DRAIN_TAIL);
        let refused = Budget::new(PATH);
        assert!(
            refused
                .clone()
                .activate_transition(
                    Cost::default(),
                    64,
                    false,
                    LOW_REOPEN_TAIL - 1,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_REOPEN_TAIL,
                )
                .is_err()
        );
        assert_eq!(refused.ledger.lock().unwrap().dispatched, Cost::default());
        assert!(Budget::continuation_requires_drain(Low, LOW_DRAIN_TAIL));

        for (prior, floor) in [(0, 895), (1, 833), (2, 771)] {
            assert_eq!(Budget::successor_tail(0, true, prior, false), Some(floor));
            let control = Budget::new(PATH);
            let drain = if prior == 0 {
                control.clone().activate_transition(
                    Cost::default(),
                    64,
                    true,
                    floor,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_DRAIN_TAIL,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    Cost::default(),
                    64,
                    floor,
                    0,
                    prior,
                    false,
                    Low,
                    Low,
                    LOW_DRAIN_TAIL,
                )
            }
            .unwrap();
            spend_metadata(&drain, &control, false);
            assert_eq!(drain.ready_tail().unwrap(), LOW_READY_TAIL);
        }
    }

    #[test]
    fn retained_objects_cover_two_stock_opens_and_a_68_file_drain() {
        use super::super::recovery_tail::Continuation::{High, Normal};
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        let mut inventory = Cost {
            objects: 127,
            bytes: 0,
        };
        let mut remaining = 2_006;
        let mut last = 64;
        let mut prior_tail = 0;
        for files in [64, 66] {
            if prior_tail > 0 {
                assert_eq!(remaining, prior_tail + CLEANUP_MANIFEST_IDS);
                Budget::new(PATH)
                    .cleanup_stage(
                        inventory, remaining, files, false, 0, false, true, false, Normal,
                        prior_tail,
                    )
                    .expect("carried owner preserves its expiry-prune ID");
                remaining -= CLEANUP_MANIFEST_IDS;
            }
            let control = Budget::new(PATH);
            let writer = control
                .clone()
                .activate_transition(
                    inventory, last, false, remaining, files, false, Normal, Normal, prior_tail,
                )
                .unwrap();
            spend_metadata(&writer, &control, false);
            assert!(writer.charge(Some((&wal(last + 1), 0))));
            assert!(writer.charge(Some((&wal(last + 2), MIB / 2))));
            let spent = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(spent.objects, 64);
            assert_eq!(spent.bytes, 4 * MIB);
            inventory = inventory.add(spent).unwrap();
            writer.ledger.lock().unwrap().confirmed = spent;
            let before = writer.before_list().unwrap();
            writer.refresh(before, inventory, Some(last + 3)).unwrap();
            prior_tail = writer.ready_tail().unwrap();
            remaining -= 64 + ORDINARY.objects as u64;
            last += 2;
        }
        assert_eq!(inventory.objects, 255);
        assert_eq!(prior_tail, HIGH_DRAIN_ENTRY_TAIL);
        assert_eq!(remaining, HIGH_DRAIN_ENTRY_TAIL);
        Budget::new(PATH)
            .cleanup_stage(
                inventory, remaining, 68, true, 0, false, false, false, High, prior_tail,
            )
            .unwrap();
        assert_eq!(remaining, HIGH_DRAIN_ENTRY_TAIL);
        let control = Budget::new(PATH);
        let drain = control
            .clone()
            .activate_transition(inventory, last, true, remaining, 68, false, Normal, High, 0)
            .unwrap();
        spend_metadata(&drain, &control, false);
        let spent = drain.ledger.lock().unwrap().dispatched;
        assert_eq!(spent.objects, 62);
        assert_eq!(inventory.add(spent).unwrap().objects, 317);
    }

    #[test]
    fn nonfresh_ready_opens_consume_the_finite_physical_horizon() {
        use super::super::recovery_tail::Continuation::Normal;
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        let mut inventory = Cost {
            objects: 127,
            bytes: 0,
        };
        let mut remaining = 10_000;
        let mut last = 64;

        for files in [0, 2] {
            let control = Budget::new(PATH);
            let writer = control
                .clone()
                .activate_transition(
                    inventory, last, false, remaining, files, false, Normal, Normal, 0,
                )
                .unwrap();
            assert_eq!(writer.ledger.lock().unwrap().ready_recovery, 6);
            spend_metadata(&writer, &control, false);
            assert!(writer.charge(Some((&wal(last + 1), 0))));
            assert!(writer.charge(Some((&wal(last + 2), MIB / 2))));
            let spent = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(spent.objects, STOCK_PUTS as usize);
            inventory = inventory.add(spent).unwrap();
            writer.ledger.lock().unwrap().confirmed = spent;
            let before = writer.before_list().unwrap();
            writer.refresh(before, inventory, Some(last + 3)).unwrap();
            remaining -= STOCK_PUTS;
            last += 2;
        }
        assert_eq!(inventory.objects, 255);
        let control = Budget::new(PATH);
        assert!(
            control
                .clone()
                .activate_transition(
                    inventory, last, false, remaining, 4, false, Normal, Normal, 0
                )
                .is_err()
        );
        assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
        let high_retained = Cost {
            objects: 511,
            bytes: 0,
        };
        let control = Budget::new(PATH);
        assert!(
            control
                .clone()
                .activate_transition(
                    high_retained,
                    last,
                    false,
                    1_821,
                    66,
                    false,
                    Normal,
                    Normal,
                    0
                )
                .is_err()
        );
        assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
        Budget::new(PATH)
            .cleanup_stage(
                high_retained,
                1_822,
                66,
                false,
                0,
                false,
                false,
                false,
                Normal,
                0,
            )
            .unwrap();
    }

    #[test]
    fn failed_deletes_do_not_credit_high_continuation_maintenance() {
        use super::super::recovery_tail::Continuation::{High, Low};
        let inventory = Cost {
            objects: 441,
            bytes: 18 * MIB + MIB / 2,
        };
        let admit = |inventory| {
            Budget::new(PATH)
                .activate_transition(inventory, 64, true, 1_451, 0, false, High, Low, 0)
        };
        let first =
            admit(inventory).expect("three-pass Low maintenance fits without delete credit");
        assert_eq!(first.ledger.lock().unwrap().ready_recovery, 2);

        let cleanup = Budget::new(PATH);
        cleanup
            .cleanup_stage(inventory, 1_451, 0, true, 0, false, false, false, High, 0)
            .unwrap();
        assert!(cleanup.charge(Some((GC_MANIFEST, 20))));
        assert!(cleanup.charge(Some((GC_COMPACTIONS, 20))));
        assert!(cleanup.check().is_ok());
        assert_eq!(
            inventory.objects, 441,
            "failed deletes earn no physical credit"
        );
        // Both fixed GC boundary keys are new, so the next invocation's
        // inventory includes their physical objects and bytes.
        let after_first_gc_keys = inventory
            .add(Cost {
                objects: 2,
                bytes: GC_BOUNDARY_MAX_BYTES,
            })
            .unwrap();
        assert_eq!(after_first_gc_keys.objects, 443);
        assert_eq!(
            after_first_gc_keys.bytes,
            inventory.bytes + GC_BOUNDARY_MAX_BYTES
        );
        assert!(
            admit(after_first_gc_keys).is_ok(),
            "a new invocation re-inventories first-time GC keys before High-to-Low admission"
        );
    }

    #[test]
    fn low_continuation_spends_the_current_grant_and_keeps_a_smaller_retry_horizon() {
        use super::super::recovery_tail::Continuation::Low;
        let control = Budget::new(PATH);
        let writer = control
            .clone()
            .activate_stage(Cost::default(), 64, false, 577, 0, false, Low)
            .unwrap();
        spend_metadata(&writer, &control, false);
        assert!(writer.charge(Some((FENCE, 0))));
        assert!(writer.charge(Some((OWNER, MIB / 2))));
        let current = writer.ledger.lock().unwrap().dispatched;
        assert_eq!(current.objects, STOCK_PUTS as usize);
        writer.ledger.lock().unwrap().confirmed = current;
        let ready = current;
        writer
            .refresh(writer.before_list().unwrap(), ready, Some(67))
            .unwrap();
        assert_eq!(writer.ledger.lock().unwrap().ready_recovery, 6);
        assert!(writer.charge(Some((META, 1))));
        writer.confirmed(1);
        let after = Cost {
            objects: current.objects + 1,
            bytes: current.bytes + 1,
        };
        writer
            .refresh(writer.before_list().unwrap(), after, Some(68))
            .unwrap();
        assert_eq!(Budget::new(PATH).credits(after, 511), 5);
        assert_eq!(Budget::new(PATH).credits(after, 512), 6);
        assert!(
            Budget::new(PATH)
                .activate_stage(after, 68, false, 511, 1, false, Low)
                .is_err()
        );
    }

    #[test]
    fn normal_suffix_recovers_after_stock_gap_and_two_interrupted_drains() {
        assert_eq!(Budget::successor_tail(66, true, 0, false), Some(1_019));
        assert_eq!(Budget::successor_tail(66, true, 1, false), Some(957));
        assert_eq!(Budget::successor_tail(66, true, 2, false), Some(895));
        assert_eq!(Budget::successor_tail(66, true, 3, false), Some(833));
        assert_eq!(Budget::successor_tail(66, true, 4, false), Some(771));
        assert_eq!(Budget::successor_tail(66, true, 5, false), None);
        let mut inventory = Cost {
            objects: 64,
            bytes: 4 * MIB,
        };
        let mut remaining = 957;

        // One stock-open epoch gap and two interrupted drains still leave a final drain.
        for prior_drains in 1..=2 {
            let control = Budget::new(PATH);
            let drain = control
                .clone()
                .activate_drain_retry(inventory, 66, remaining, 66, prior_drains, false)
                .unwrap();
            spend_metadata(&drain, &control, false);
            let spent = drain.ledger.lock().unwrap().dispatched;
            assert_eq!(spent.objects, DRAIN_PUTS as usize);
            inventory = inventory.add(spent).unwrap();
            remaining -= u64::try_from(spent.objects).unwrap();
            assert_eq!(remaining, if prior_drains == 1 { 895 } else { 833 });
        }
        let control = Budget::new(PATH);
        let final_drain = control
            .clone()
            .activate_drain_retry(inventory, 66, remaining, 66, 3, false)
            .expect("third gap still admits the final drain");
        spend_metadata(&final_drain, &control, false);
        assert_eq!(final_drain.ready_tail().unwrap(), LOW_READY_TAIL);
        let final_spend = final_drain.ledger.lock().unwrap().dispatched;
        let settled = inventory.add(final_spend).unwrap();
        let settled_ids = remaining - DRAIN_PUTS;
        assert_eq!(settled_ids, 771);
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    settled,
                    66,
                    false,
                    settled_ids,
                    0,
                    false,
                    super::super::recovery_tail::Continuation::Low,
                    super::super::recovery_tail::Continuation::Low,
                    LOW_READY_TAIL,
                )
                .is_err(),
            "retained drain debt must not cross the Low physical reserve"
        );
        Budget::new(PATH)
            .activate_transition(
                Cost {
                    objects: 191,
                    bytes: 14 * MIB - 1,
                },
                66,
                false,
                settled_ids,
                0,
                false,
                super::super::recovery_tail::Continuation::Low,
                super::super::recovery_tail::Continuation::Low,
                LOW_READY_TAIL,
            )
            .expect("a reclaimed Low store admits at the strict physical boundary");
    }

    #[test]
    // This test covers identifier arithmetic; the cumulative object/byte path
    // is covered separately and physical enforcement still needs Silo evidence.
    fn exact_identifier_tail_survives_repeated_open_and_drain_interruptions() {
        use super::super::recovery_tail::Continuation::Normal;
        let wal = |id: u64| format!("{PATH}/wal/{id:020}.sst");
        let inventory = Cost::default();
        let mut remaining = 2_006;
        let mut last = 64;
        let mut prior_tail = 0;

        for (files, next, tail) in [(64, 66, 1_885), (66, 68, 1_701)] {
            assert_eq!(Budget::successor_tail(files, false, 0, false), Some(tail));
            let control = Budget::new(PATH);
            let writer = control
                .clone()
                .activate_transition(
                    inventory, last, false, remaining, files, false, Normal, Normal, prior_tail,
                )
                .unwrap();
            spend_metadata(&writer, &control, false);
            for _ in 0..2 {
                last += 1;
                let size = if last % 2 == 0 { MIB / 2 } else { 0 };
                assert!(writer.charge(Some((&wal(last), size))));
            }
            let spent = writer.ledger.lock().unwrap().dispatched;
            assert_eq!(spent.objects, 64);
            assert_eq!(spent.bytes, 4 * MIB);
            remaining -= u64::try_from(spent.objects).unwrap();
            prior_tail = writer.ready_tail().unwrap();
            assert_eq!(last, u64::try_from(next).unwrap());
        }
        remaining -= 2 * u64::try_from(ORDINARY.objects).unwrap();
        assert_eq!(remaining, 1_638);
        assert_eq!(prior_tail, HIGH_DRAIN_ENTRY_TAIL);
        Budget::new(PATH)
            .cleanup_stage(
                inventory,
                remaining,
                68,
                true,
                0,
                false,
                true,
                false,
                super::super::recovery_tail::Continuation::High,
                prior_tail,
            )
            .unwrap();
        remaining -= CLEANUP_MANIFEST_IDS;

        for prior_drains in 0..=2 {
            let tail = [1_637, 1_575, 1_513][prior_drains as usize];
            assert_eq!(
                Budget::successor_tail(68, true, prior_drains, false),
                Some(tail)
            );
            if prior_drains == 0 {
                let control = Budget::new(PATH);
                let drain = control
                    .clone()
                    .activate_transition(
                        inventory,
                        last,
                        true,
                        remaining,
                        68,
                        false,
                        super::super::recovery_tail::Continuation::Normal,
                        super::super::recovery_tail::Continuation::High,
                        0,
                    )
                    .unwrap_or_else(|error| panic!("drain {prior_drains}: {error}"));
                spend_metadata(&drain, &control, false);
                assert_eq!(drain.ledger.lock().unwrap().dispatched.objects, 62);
                assert_eq!(drain.ready_tail().unwrap(), HIGH_AFTER_DRAIN_TAIL);
                remaining -= 62;
            } else {
                let control = Budget::new(PATH);
                let drain = control
                    .clone()
                    .activate_drain_retry_stage(
                        inventory,
                        last,
                        remaining,
                        68,
                        prior_drains,
                        false,
                        super::super::recovery_tail::Continuation::Normal,
                        super::super::recovery_tail::Continuation::High,
                        0,
                    )
                    .unwrap();
                spend_metadata(&drain, &control, false);
                assert_eq!(drain.ledger.lock().unwrap().dispatched.objects, 62);
                assert_eq!(drain.ready_tail().unwrap(), HIGH_AFTER_DRAIN_TAIL);
                remaining -= 62;
            }
        }
        assert_eq!(remaining, HIGH_AFTER_DRAIN_TAIL);

        for prior_drains in 0..=2 {
            let tail = [1_450, 1_388, 1_326][prior_drains as usize];
            assert_eq!(
                Budget::successor_tail_stage(
                    0,
                    true,
                    prior_drains,
                    false,
                    false,
                    super::super::recovery_tail::Continuation::High,
                    CONTINUATION_DRAINS,
                ),
                Some(tail)
            );
            let control = Budget::new(PATH);
            let drain = if prior_drains == 0 {
                control.clone().activate_transition(
                    inventory,
                    last,
                    true,
                    remaining,
                    0,
                    false,
                    super::super::recovery_tail::Continuation::High,
                    super::super::recovery_tail::Continuation::Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            } else {
                control.clone().activate_drain_retry_stage(
                    inventory,
                    last,
                    remaining,
                    0,
                    prior_drains,
                    false,
                    super::super::recovery_tail::Continuation::High,
                    super::super::recovery_tail::Continuation::Low,
                    HIGH_AFTER_DRAIN_TAIL,
                )
            }
            .unwrap();
            spend_metadata(&drain, &control, false);
            assert_eq!(drain.ledger.lock().unwrap().dispatched.objects, 62);
            assert_eq!(drain.ready_tail().unwrap(), LOW_AFTER_DRAIN_TAIL);
            remaining -= 62;
        }
        assert_eq!(remaining, LOW_AFTER_DRAIN_TAIL + CLEANUP_MANIFEST_IDS);
    }

    #[test]
    fn cleanup_before_high_drain_preserves_the_full_high_retry_horizon() {
        use super::super::recovery_tail::Continuation::{High, Normal};
        assert_eq!(Budget::reserve_continuation(Normal, High, true), High);
        for (remaining, prune, accepted) in [
            (1_636, false, false),
            (1_637, false, true),
            (1_637, true, false),
            (1_638, true, true),
        ] {
            let result = Budget::new(PATH).cleanup_stage(
                Cost::default(),
                remaining,
                68,
                true,
                0,
                false,
                prune,
                false,
                High,
                0,
            );
            assert_eq!(
                result.is_ok(),
                accepted,
                "remaining={remaining}, prune={prune}"
            );
        }
    }

    #[test]
    fn cleanup_before_low_transition_keeps_the_high_retry_horizon() {
        use super::super::recovery_tail::Continuation::{High, Low};
        assert_eq!(Budget::reserve_continuation(High, Low, true), High);
        assert_eq!(Budget::reserve_continuation(Low, Low, true), Low);
        for (prior_drains, remaining, prune, accepted) in [
            (0, 1_449, false, false),
            (0, 1_450, false, true),
            (0, 1_450, true, false),
            (0, 1_451, true, true),
            (1, 1_387, false, false),
            (1, 1_388, false, true),
            (1, 1_388, true, false),
            (1, 1_389, true, true),
            (2, 1_325, false, false),
            (2, 1_326, false, true),
            (2, 1_326, true, false),
            (2, 1_327, true, true),
        ] {
            let result = Budget::new(PATH).cleanup_stage(
                Cost::default(),
                remaining,
                0,
                true,
                prior_drains,
                false,
                prune,
                false,
                Budget::reserve_continuation(High, Low, true),
                0,
            );
            assert_eq!(
                result.is_ok(),
                accepted,
                "prior={prior_drains}, remaining={remaining}, prune={prune}"
            );
        }
    }

    #[test]
    fn retained_interruption_debt_recomputes_the_finite_current_inclusive_horizon() {
        use super::super::recovery_tail::Continuation::Normal;
        // Two stock interruptions and three drain grants remain physically charged.
        let inventory = Cost {
            objects: 2 * STOCK_PUTS as usize + 3 * DRAIN_PUTS as usize,
            bytes: 8 * MIB + 3 * (3 * MIB + MIB / 2),
        };
        let control = Budget::new(PATH);
        assert!(
            control
                .clone()
                .activate_transition(inventory, 68, false, 1_080, 0, false, Normal, Normal, 1_080)
                .is_err()
        );
        assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
        assert!(
            Budget::new(PATH)
                .activate_transition(
                    Cost::default(),
                    68,
                    false,
                    1_080,
                    0,
                    false,
                    Normal,
                    Normal,
                    1_080,
                )
                .is_ok()
        );
        Budget::new(PATH)
            .cleanup_stage(
                inventory,
                1_080,
                0,
                false,
                0,
                false,
                false,
                false,
                super::super::recovery_tail::Continuation::Normal,
                0,
            )
            .unwrap();
    }

    #[test]
    fn a_third_interrupted_stock_open_is_refused_before_more_storage_work() {
        let control = Budget::new(PATH);
        let before = Cost {
            objects: 439,
            bytes: 0,
        };
        let writer = control
            .clone()
            .activate(before, 66, false, 320, 66, true)
            .unwrap_err();
        assert_eq!(writer.to_string(), "recovery reserve");
        assert_eq!(control.ledger.lock().unwrap().dispatched, Cost::default());
    }

    #[test]
    fn cleanup_is_one_shot_and_independent_of_writer_admission() {
        let inventory = Cost {
            objects: 763,
            bytes: 48 * MIB - MIB / 2 - 1,
        };
        let cleanup_floor =
            Budget::successor_tail(66, false, 0, false).unwrap() + ORDINARY.objects as u64 + 1;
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
                cleanup_floor,
                66,
                false,
                0,
                false,
                true,
            )
            .is_err()
        );
        assert!(
            b.cleanup(
                Cost {
                    bytes: inventory.bytes + 1,
                    ..inventory
                },
                cleanup_floor,
                66,
                false,
                0,
                false,
                true,
            )
            .is_err()
        );
        assert!(
            b.cleanup(inventory, cleanup_floor - 1, 66, false, 0, false, true)
                .is_err()
        );
        b.cleanup(inventory, cleanup_floor, 66, false, 0, false, true)
            .unwrap();
        assert!(
            b.cleanup(inventory, cleanup_floor, 66, false, 0, false, true)
                .is_err()
        );
        assert!(
            b.clone()
                .activate(Cost::default(), 64, false, u64::MAX, 64, false)
                .is_err()
        );
        assert!(b.refresh(Cost::default(), Cost::default(), None).is_err());
        assert!(b.charge(Some((META, MIB / 8))));
        assert!(!b.charge(Some((META, 1))));
        assert!(!b.charge(None));
        assert!(b.check().is_err());

        let b = Budget::new(PATH);
        let writer = b
            .clone()
            .activate(Cost::default(), 64, false, u64::MAX, 64, false)
            .unwrap();
        assert!(
            writer
                .cleanup(inventory, cleanup_floor, 66, false, 0, false, true)
                .is_err()
        );
        assert!(
            b.cleanup(inventory, cleanup_floor, 66, false, 0, false, true)
                .is_err()
        );
        let b = Budget::new(PATH);
        b.cleanup(inventory, cleanup_floor, 66, false, 0, false, true)
            .unwrap();
        assert!(b.charge(Some((META, MAX_MANIFEST_BYTES))));
        assert!(b.charge(Some((GC_MANIFEST, 20))));
        assert!(b.charge(Some((GC_COMPACTIONS, 20))));
        assert!(!b.charge(Some((META, 1))));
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

    fn check_exact_and_one_short(demand: IdDemand) -> Outcome<()> {
        let exact = id_highwater_with_headroom(demand);
        assert!(IdLedger::admitted(exact, demand).is_ok());
        for counter in [
            IdCounter::ManifestRevision,
            IdCounter::CompactionsRevision,
            IdCounter::WriterEpoch,
            IdCounter::CompactorEpoch,
            IdCounter::SequenceRows,
            IdCounter::WalId,
            IdCounter::SortedRunId,
        ] {
            let mut short = exact;
            match counter {
                IdCounter::ManifestRevision => short.manifest.0 += 1,
                IdCounter::CompactionsRevision => short.compactions.0 += 1,
                IdCounter::WriterEpoch => short.writer_epoch.0 += 1,
                IdCounter::CompactorEpoch => short.compactor_epoch.0 += 1,
                IdCounter::SequenceRows => short.sequence.0 += 1,
                IdCounter::WalId => short.wal.0 += 1,
                IdCounter::SortedRunId => short.sorted_run.0 += 1,
            }
            assert!(IdLedger::admitted(short, demand).is_err(), "{counter:?}");
        }
        Ok(())
    }

    #[test]
    fn composed_normal_flushed_and_unflushed_classification_and_floors() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Normal;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let low_896 = IdDemand::low_for_tail_with_cleanup(rows, LOW_DRAIN_TAIL, false)?;
        let low_1080 = IdDemand::low_for_tail_with_cleanup(rows, LOW_REOPEN_TAIL, false)?;
        let low_709 = IdDemand::low_successor_for_tail(rows, LOW_READY_TAIL, false)?;
        let high_1637 = IdDemand::high(rows, HIGH_DRAIN_ENTRY_TAIL, 0)?;
        let round = IdDemand::low_stage(rows, 1, 0)?;

        // Flushed Normal/1821 and Normal/1637 with 0 or 1 files normalize to Normal/1080 -> Low/896.
        for tail in [
            NORMAL_FRESH_READY_TAIL,
            NORMAL_64_READY_TAIL,
            HIGH_DRAIN_ENTRY_TAIL,
        ] {
            for files in [0, 1, 62] {
                assert_eq!(
                    Budget::normalize_normal_tail(Normal, files, tail),
                    NORMAL_FRESH_READY_TAIL
                );
                let demand = IdDemand::normal_for_tail_with_cleanup(rows, tail, files, false)?;
                assert_eq!(demand, low_1080);
                check_exact_and_one_short(demand)?;

                let control = Budget::new(PATH);
                control.attach_ids(id_highwater_with_headroom(demand), demand)?;
                let writer = control.clone().activate_transition_with_cleanup(
                    Cost::default(),
                    64,
                    false,
                    u64::MAX,
                    files,
                    false,
                    Normal,
                    Normal,
                    tail,
                    false,
                )?;
                assert_eq!(writer.ready_tail()?, LOW_DRAIN_TAIL);
                let floor = control
                    .ledger
                    .lock()
                    .map_err(|_| "storage accounting")?
                    .ids
                    .ok_or("missing IDs")?
                    .successor
                    .ok_or("missing successor floor")?;
                assert_eq!(floor.manifest, low_896.manifest_revisions);
                assert_eq!(floor.compactions, low_896.compactions_revisions);
                assert_eq!(floor.writer_epoch, low_896.writer_epochs);
                assert_eq!(floor.compactor_epoch, low_896.compactor_epochs);
                assert_eq!(floor.sequence, low_896.sequence_rows);
                assert_eq!(floor.wal, low_896.wal_ids);
                assert_eq!(floor.sorted_run, low_896.sorted_run_ids);
            }
            // Interrupted drain normalization for both 1821 and 1637 (and 1080).
            for attempts in 1..=3 {
                let drain = IdDemand::normal_drain_with_cleanup(rows, tail, attempts, false)?;
                let expected = low_709.plus(IdDemand::drain_step().mul(attempts)?)?;
                assert_eq!(drain, expected);
                check_exact_and_one_short(drain)?;
            }
        }

        // Unflushed Normal 63..=64 -> High(9) + 2L (floor High(9) + L), 65..=66 -> High(9) + L (floor High(9)).
        for files in 63..=64 {
            let demand = IdDemand::normal_for_tail_with_cleanup(rows, 0, files, false)?;
            assert_eq!(demand, high_1637.plus(round.mul(2)?)?);
            check_exact_and_one_short(demand)?;
        }
        for files in 65..=66 {
            let demand = IdDemand::normal_for_tail_with_cleanup(rows, 0, files, false)?;
            assert_eq!(demand, high_1637.plus(round)?);
            check_exact_and_one_short(demand)?;
        }
        // Normal/1637 at 63..=66 keeps ready_tail=1637 and protects High/1637 instead of 1453.
        for files in 63..=66 {
            let demand =
                IdDemand::normal_for_tail_with_cleanup(rows, HIGH_DRAIN_ENTRY_TAIL, files, false)?;
            assert_eq!(demand, high_1637);
            check_exact_and_one_short(demand)?;
            let control = Budget::new(PATH);
            control.attach_ids(id_highwater_with_headroom(demand), demand)?;
            let writer = control.clone().activate_transition_with_cleanup(
                Cost::default(),
                64,
                false,
                u64::MAX,
                files,
                false,
                Normal,
                Normal,
                HIGH_DRAIN_ENTRY_TAIL,
                false,
            )?;
            assert_eq!(writer.ready_tail()?, HIGH_DRAIN_ENTRY_TAIL);
            let floor = control
                .ledger
                .lock()
                .map_err(|_| "storage accounting")?
                .ids
                .ok_or("missing IDs")?
                .successor
                .ok_or("missing High/1637 successor floor")?;
            assert_eq!(floor.manifest, high_1637.manifest_revisions);
            assert_eq!(floor.sorted_run, high_1637.sorted_run_ids);
        }
        Ok(())
    }

    #[test]
    fn low_136_tracks_ownerless_fences_and_manifest_gaps_separately() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::Low;

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let base = IdDemand::low_for_tail_with_cleanup(rows, 136, false)?;
        let successor = IdDemand::low_successor_for_tail(rows, 72, false)?;
        let fence = IdDemand::ownerless_fence();
        let gap = IdDemand::manifest_gap();
        // Combined current + successor WAL headroom before failures = 27 + 105 = 132 (plus 128 guard).
        assert_eq!(base.wal_ids + successor.wal_ids, 132);
        assert_eq!(base.wal_lookup_guard, 128);

        for (k, g) in [(0, 0), (1, 0), (2, 0), (0, 1), (1, 1), (0, 2)] {
            let expected = base
                .checked_sub_cost(fence.mul(k)?)?
                .checked_sub_cost(gap.mul(g)?)?;
            let actual = IdDemand::low_for_tail_after_failures_and_cleanup(rows, 136, k, g, false)?;
            assert_eq!(actual, expected, "k={k} g={g}");
            check_exact_and_one_short(actual)?;

            // Combined demand with protected 35L successor.
            let full = actual.plus(successor)?;
            check_exact_and_one_short(full)?;

            // Verify cleanup manifest ID is accounted separately (+1 manifest only).
            let with_prune =
                IdDemand::low_for_tail_after_failures_and_cleanup(rows, 136, k, g, true)?;
            assert_eq!(with_prune.manifest_revisions, actual.manifest_revisions + 1);
            assert_eq!(with_prune.writer_epochs, actual.writer_epochs);
            assert_eq!(with_prune.wal_ids, actual.wal_ids);

            // Attach and activate with exact (current + 35L) headroom, verifying floor is 35L.
            let control = Budget::new(PATH);
            control.attach_ids(id_highwater_with_headroom(full), actual)?;
            let writer = control.clone().activate_transition_with_cleanup(
                Cost::default(),
                64,
                false,
                10_000,
                usize::try_from(k)?,
                false,
                Low,
                Low,
                136,
                false,
            )?;
            assert_eq!(writer.ready_tail()?, 72);
            let floor = control
                .ledger
                .lock()
                .map_err(|_| "storage accounting")?
                .ids
                .ok_or("missing IDs")?
                .successor
                .ok_or("missing 35L successor floor")?;
            assert_eq!(floor.manifest, successor.manifest_revisions);
            assert_eq!(floor.wal, successor.wal_ids);
            assert_eq!(floor.sorted_run, successor.sorted_run_ids);

            // Spending 1 ID from actual leaves 35L intact; consuming below 35L is refused.
            if k + g > 0 {
                assert!(Budget::low_manifest_retry(
                    usize::try_from(k)?,
                    k,
                    g,
                    Low,
                    136
                ));
            }
        }
        for (k, g) in [(3, 0), (2, 1), (1, 2), (0, 3)] {
            assert!(
                IdDemand::low_for_tail_after_failures_and_cleanup(rows, 136, k, g, false).is_err()
            );
            assert!(!Budget::low_manifest_retry(0, k, g, Low, 136));
        }
        // Manifest gaps must not be used as a proxy for ownerless WAL fences.
        let one_fence = IdDemand::low_for_tail_after_failures_and_cleanup(rows, 136, 1, 0, false)?;
        let one_gap = IdDemand::low_for_tail_after_failures_and_cleanup(rows, 136, 0, 1, false)?;
        assert_ne!(one_fence, one_gap);
        assert_eq!(one_gap.wal_ids - one_fence.wal_ids, 1);
        assert_eq!(
            one_gap.manifest_revisions - one_fence.manifest_revisions,
            61
        );
        Ok(())
    }

    #[test]
    fn high_to_low_to_cold_recovery_chain_preserves_every_successor_floor() -> Outcome<()> {
        use super::super::recovery_tail::Continuation::{High, Low};

        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let low_392 = IdDemand::low_successor_for_tail(rows, 392, false)?;
        let low_709 = IdDemand::low_successor_for_tail(rows, LOW_READY_TAIL, false)?;
        let low_896 = IdDemand::low_for_tail_with_cleanup(rows, LOW_DRAIN_TAIL, false)?;
        let low_1080 = IdDemand::low_for_tail_with_cleanup(rows, LOW_REOPEN_TAIL, false)?;
        let low_1264 = IdDemand::low_for_tail_with_cleanup(rows, LOW_AFTER_DRAIN_TAIL, false)?;
        let high_1451 = IdDemand::high(rows, HIGH_AFTER_DRAIN_TAIL, 0)?;
        let high_1637 = IdDemand::high(rows, HIGH_DRAIN_ENTRY_TAIL, 0)?;
        let drain_step = IdDemand::drain_step();

        // Check every stage with exact and one-short headroom across all 7 counters.
        for d in [
            low_392, low_709, low_896, low_1080, low_1264, high_1451, high_1637,
        ] {
            check_exact_and_one_short(d)?;
        }

        // High/1637 (0..=2 prior drains) preserves High/1451 successor floor.
        for prior_drains in 0..=2 {
            let demand = IdDemand::high(rows, HIGH_DRAIN_ENTRY_TAIL, prior_drains)?;
            let tail = HIGH_DRAIN_ENTRY_TAIL - prior_drains * DRAIN_PUTS;
            let control = Budget::new(PATH);
            control.attach_ids(id_highwater_with_headroom(demand), demand)?;
            let drain = if prior_drains == 0 {
                control.clone().activate_transition_with_cleanup(
                    Cost::default(),
                    64,
                    true,
                    tail,
                    68,
                    false,
                    High,
                    High,
                    tail,
                    false,
                )?
            } else {
                control.clone().activate_drain_retry_stage_with_cleanup(
                    Cost::default(),
                    64,
                    tail,
                    68,
                    prior_drains,
                    false,
                    High,
                    High,
                    tail,
                    false,
                )?
            };
            assert_eq!(drain.ready_tail()?, HIGH_AFTER_DRAIN_TAIL);
            let floor = control
                .ledger
                .lock()
                .map_err(|_| "storage accounting")?
                .ids
                .ok_or("missing IDs")?
                .successor
                .ok_or("missing High/1451 successor floor")?;
            assert_eq!(floor.manifest, high_1451.manifest_revisions);
            assert_eq!(floor.compactions, high_1451.compactions_revisions);
            assert_eq!(floor.writer_epoch, high_1451.writer_epochs);
            assert_eq!(floor.sorted_run, high_1451.sorted_run_ids);
        }

        // High/1451 (0..=2 prior drains) preserves Low/1264 successor floor (36L + 3D).
        for prior_drains in 0..=2 {
            let demand = IdDemand::high(rows, HIGH_AFTER_DRAIN_TAIL, prior_drains)?;
            let tail = HIGH_AFTER_DRAIN_TAIL - prior_drains * DRAIN_PUTS;
            let control = Budget::new(PATH);
            control.attach_ids(id_highwater_with_headroom(demand), demand)?;
            let drain = if prior_drains == 0 {
                control.clone().activate_transition_with_cleanup(
                    Cost::default(),
                    64,
                    true,
                    tail,
                    0,
                    false,
                    High,
                    Low,
                    tail,
                    false,
                )?
            } else {
                control.clone().activate_drain_retry_stage_with_cleanup(
                    Cost::default(),
                    64,
                    tail,
                    0,
                    prior_drains,
                    false,
                    High,
                    Low,
                    tail,
                    false,
                )?
            };
            assert_eq!(drain.ready_tail()?, LOW_AFTER_DRAIN_TAIL);
            let floor = control
                .ledger
                .lock()
                .map_err(|_| "storage accounting")?
                .ids
                .ok_or("missing IDs")?
                .successor
                .ok_or("missing Low/1264 successor floor")?;
            assert_eq!(floor.manifest, low_1264.manifest_revisions);
            assert_eq!(floor.sorted_run, low_1264.sorted_run_ids);
        }

        // Low/896 (0..=2 prior drains) preserves Low/709 successor floor (34L).
        for prior_drains in 0..=2 {
            let attempts = 3 - prior_drains;
            let demand = IdDemand::low_for_tail_with_drains_and_cleanup(
                rows,
                LOW_DRAIN_TAIL,
                attempts,
                false,
            )?;
            assert_eq!(demand, low_709.plus(drain_step.mul(attempts)?)?);
            let control = Budget::new(PATH);
            control.attach_ids(id_highwater_with_headroom(demand), demand)?;
            let drain = if prior_drains == 0 {
                control.clone().activate_transition_with_cleanup(
                    Cost::default(),
                    64,
                    true,
                    LOW_DRAIN_TAIL,
                    0,
                    false,
                    Low,
                    Low,
                    LOW_DRAIN_TAIL,
                    false,
                )?
            } else {
                control.clone().activate_drain_retry_stage_with_cleanup(
                    Cost::default(),
                    64,
                    LOW_DRAIN_TAIL,
                    0,
                    prior_drains,
                    false,
                    Low,
                    Low,
                    LOW_DRAIN_TAIL,
                    false,
                )?
            };
            assert_eq!(drain.ready_tail()?, LOW_READY_TAIL);
            let floor = control
                .ledger
                .lock()
                .map_err(|_| "storage accounting")?
                .ids
                .ok_or("missing IDs")?
                .successor
                .ok_or("missing Low/709 successor floor")?;
            assert_eq!(floor.manifest, low_709.manifest_revisions);
            assert_eq!(floor.compactions, low_709.compactions_revisions);
            assert_eq!(floor.writer_epoch, low_709.writer_epochs);
            assert_eq!(floor.sorted_run, low_709.sorted_run_ids);
            assert_eq!(low_709.manifest_revisions, 34 * 184);
            assert_eq!(low_392.manifest_revisions, 27 * 184);
        }
        Ok(())
    }
}

#[cfg(test)]
mod online_tests {
    use super::*;

    const PATH: &str = "ms120-v1/online";

    fn ids() -> Outcome<IdLedger> {
        IdLedger::admitted(
            IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            IdDemand::fresh(super::super::recovery_tail::MAX_BATCH_ROWS)?,
        )
    }

    fn stock_puts(writer: &Budget, control: &Budget, first_wal: u64) -> Outcome<Cost> {
        let count = if first_wal == 1 { 18 } else { 25 };
        for i in 0..count {
            let bytes = if i == 0 { 3 * MIB / 4 - (count - 1) } else { 1 };
            let key = match i {
                1 => "ms120-v1/online/manifest/new.manifest",
                2 => "ms120-v1/online/compactions/new.compactions",
                _ => "ms120-v1/online/compacted/run.sst",
            };
            assert!(writer.charge(Some((key, bytes))));
            writer.confirmed(bytes);
        }
        for _ in 0..4 {
            assert!(control.charge(Some(("ms120-v1/online/gc/manifest.boundary", MIB / 16))));
            control.confirmed(MIB / 16);
        }
        for (id, bytes) in [(first_wal, 0), (first_wal + 1, MIB / 2)] {
            let wal = format!("{PATH}/wal/{id:020}.sst");
            assert!(writer.charge(Some((&wal, bytes))));
            writer.confirmed(bytes);
        }
        Ok(writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched)
    }

    fn drain_puts(writer: &Budget, count: usize, total_bytes: u64) -> Outcome<Cost> {
        for i in 0..count {
            let bytes = if i == 0 {
                total_bytes - u64::try_from(count - 1)?
            } else {
                1
            };
            let key = if i < 3 {
                "ms120-v1/online/manifest/drain.manifest"
            } else {
                "ms120-v1/online/compacted/drain.sst"
            };
            assert!(writer.charge(Some((key, bytes))));
            writer.confirmed(bytes);
        }
        Ok(writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched)
    }

    fn pending_puts(writer: &Budget, control: &Budget, wal: u64) -> Outcome<Cost> {
        for i in 0..21 {
            let bytes = if i == 0 { MIB - 20 } else { 1 };
            assert!(writer.charge(Some(("ms120-v1/online/compacted/build.sst", bytes))));
            writer.confirmed(bytes);
        }
        for _ in 0..4 {
            assert!(control.charge(Some(("ms120-v1/online/gc/manifest.boundary", MIB / 16))));
            control.confirmed(MIB / 16);
        }
        let key = format!("{PATH}/wal/{wal:020}.sst");
        assert!(writer.charge(Some((&key, MIB / 2))));
        writer.confirmed(MIB / 2);
        Ok(writer
            .ledger
            .lock()
            .map_err(|_| "storage accounting")?
            .dispatched)
    }

    #[test]
    fn cannot_spend_control_or_work_pools_twice_to_cancel() -> Outcome<()> {
        let control = Budget::new("ms120-v1/test");
        control.attach_ids(IdHighwater::new(0, 0, 0, 0, 0, 0, 0), IdDemand::fresh(771)?)?;
        let b = control
            .clone()
            .activate_fresh(Cost::default(), 0, u64::MAX, 0)?;
        let zero = Cost::default();
        assert!(b.refresh_pending(zero, zero, 57, 56, 0)?);
        assert!(b.charge(Some((
            "ms120-v1/test/wal/00000000000000000057.sst",
            MIB / 2
        ))));
        for _ in 0..21 {
            assert!(b.charge(Some(("ms120-v1/test/compacted/test.sst", 1))));
        }
        for _ in 0..4 {
            assert!(control.charge(Some(("ms120-v1/test/gc/manifest.boundary", 1))));
        }
        for _ in 4..1024 {
            assert!(control.charge(None));
        }
        b.terminal_wal()?;
        assert!(b.terminal_wal().is_err());
        b.reserve_sequence_rows(1)?;
        assert!(b.charge(Some((
            "ms120-v1/test/wal/00000000000000000058.sst",
            MIB / 2
        ))));
        let l = b.ledger.lock().unwrap();
        assert_eq!(
            (l.work.puts.objects, l.control.puts.objects, l.control.calls),
            (0, 0, 0)
        );
        Ok(())
    }

    #[test]
    fn ordinary_refusal_includes_unconfirmed_writes() -> Outcome<()> {
        let b = Budget::new("ms120-v1/test").activate_fresh(Cost::default(), 0, u64::MAX, 0)?;
        assert!(b.charge(Some(("ms120-v1/test/compacted/test.sst", 1))));
        for cost in [
            Cost {
                objects: 255,
                bytes: 0,
            },
            Cost {
                objects: 1,
                bytes: 16 * MIB - 1,
            },
        ] {
            assert!(b.refresh(Cost::default(), cost, Some(3)).is_err());
        }
        Ok(())
    }

    #[test]
    fn projection_includes_pending_append_close_recovery_and_failed_deletes() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let limit = Cost {
            objects: 26,
            bytes: 13 * MIB / 4 - 1,
        };
        assert!(pending_fits(limit, 56, Some(ids()?), rows)?);
        for cost in [
            Cost {
                objects: 27,
                ..limit
            },
            Cost {
                bytes: 13 * MIB / 4,
                ..limit
            },
            Cost {
                objects: 255,
                bytes: 0,
            },
        ] {
            assert!(!pending_fits(cost, 56, Some(ids()?), rows)?);
        }
        assert!(!pending_fits(limit, 57, Some(ids()?), rows)?);
        assert!(
            pending_fits(
                Cost {
                    objects: usize::MAX,
                    bytes: 0
                },
                0,
                Some(ids()?),
                rows,
            )
            .is_err()
        );
        assert!(pending_fits(limit, 0, None, rows).is_err());
        Ok(())
    }

    #[test]
    fn pending_needs_two_wal_ids_and_successor_per_counter() -> Outcome<()> {
        let rows = super::super::recovery_tail::MAX_BATCH_ROWS;
        let mut ledger = ids()?;
        ledger.spendable.wal = 2;
        assert!(pending_fits(Cost::default(), 0, Some(ledger), rows)?);
        ledger.spendable.wal = 1;
        assert!(!pending_fits(Cost::default(), 0, Some(ledger), rows)?);
        // Component-wise independent values from the stage counts at
        // MAX_BATCH_ROWS=771. Headroom excludes the 128 WAL lookup guard.
        let mut exact = ids()?;
        exact.remaining = IdSpend {
            manifest: 3 * 8838,
            compactions: 3 * 7911,
            writer_epoch: 3 * 144,
            compactor_epoch: 3 * 54,
            sequence: 3 * 198176,
            wal: 3 * 305,
            sorted_run: 3 * 8019,
        };
        assert!(pending_fits(Cost::default(), 0, Some(exact), rows)?);
        for i in 0..7 {
            let mut short = exact;
            let r = &mut short.remaining;
            *[
                &mut r.manifest,
                &mut r.compactions,
                &mut r.writer_epoch,
                &mut r.compactor_epoch,
                &mut r.sequence,
                &mut r.wal,
                &mut r.sorted_run,
            ][i] -= 1;
            assert!(!pending_fits(Cost::default(), 0, Some(short), rows)?);
        }
        let mut current = ids()?;
        current.spendable = IdSpend {
            manifest: 151,
            compactions: 134,
            sequence: 772,
            wal: 2,
            sorted_run: 134,
            ..Default::default()
        };
        assert!(pending_fits(Cost::default(), 0, Some(current), rows)?);
        for i in 0..5 {
            let mut short = current;
            let r = &mut short.spendable;
            *[
                &mut r.manifest,
                &mut r.compactions,
                &mut r.sequence,
                &mut r.wal,
                &mut r.sorted_run,
            ][i] -= 1;
            assert!(!pending_fits(Cost::default(), 0, Some(short), rows)?);
        }
        Ok(())
    }

    #[test]
    fn pending_and_terminal_wal_can_both_dispatch_without_reclaim() -> Outcome<()> {
        let b = Budget::new("ms120-v1/test");
        b.attach_ids(
            IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            IdDemand::fresh(super::super::recovery_tail::MAX_BATCH_ROWS)?,
        )?;
        let b = b.activate_fresh(Cost::default(), 0, u64::MAX, 0)?;
        let inventory = Cost {
            objects: 26,
            bytes: 13 * MIB / 4 - 1,
        };
        assert!(b.refresh_pending(Cost::default(), inventory, 57, 56, 0)?);
        b.reserve_sequence_rows(1)?;
        assert!(b.charge(Some((
            "ms120-v1/test/wal/00000000000000000057.sst",
            MIB / 2
        ))));
        // Ambiguous WAL is still charged. Refuse extension, keep a terminal slot.
        assert!(!b.refresh_pending(Cost::default(), inventory, 58, 57, 0)?);
        b.reserve_sequence_rows(1)?;
        assert!(b.charge(Some((
            "ms120-v1/test/wal/00000000000000000058.sst",
            MIB / 2
        ))));
        assert!(!b.charge(Some(("ms120-v1/test/wal/00000000000000000059.sst", 1))));
        Ok(())
    }

    #[test]
    fn startup_collection_and_terminal_wal_share_one_grant() -> Outcome<()> {
        use super::super::recovery_tail::{Continuation::Normal, MAX_BATCH_ROWS};
        for race in [true, false] {
            let control = Budget::new(PATH);
            control.attach_ids(
                IdHighwater::new(0, 0, 1, 1, 4, 3, 0),
                IdDemand::normal_for_tail_with_cleanup(MAX_BATCH_ROWS, 1080, 1, true)?,
            )?;
            let prior = Cost {
                objects: 12,
                bytes: MIB,
            };
            let writer = control.clone().activate_transition_with_cleanup(
                prior,
                3,
                false,
                u64::MAX,
                1,
                false,
                Normal,
                Normal,
                1080,
                true,
            )?;
            writer.reserve_builder()?;
            writer.reserve_sequence_rows(1)?;
            for (id, bytes) in [(4, 0), (5, MIB / 2)] {
                let key = format!("{PATH}/wal/{id:020}.sst");
                assert!(writer.charge(Some((&key, bytes))));
                writer.confirmed(bytes);
            }
            // The checkpoint and merge can each defeat a simultaneous
            // expiry prune. Both lost attempts stay charged.
            for rev in 1..=2 {
                let key = format!("{PATH}/manifest/{rev:020}.manifest");
                assert!(writer.charge(Some((&key, 1024))));
                writer.confirmed(1024);
                if race {
                    assert!(control.charge(Some((&key, 1024))));
                }
            }
            for _ in 2..OPEN_WORK.objects {
                assert!(writer.charge(Some(("ms120-v1/online/compacted/run.sst", 1))));
                writer.confirmed(1);
            }
            for rev in 3..=if race { 3 } else { 4 } {
                let key = format!("{PATH}/manifest/{rev:020}.manifest");
                assert!(control.charge(Some((&key, 1024))));
                control.confirmed(1024);
            }
            assert!(control.charge(Some(("ms120-v1/online/gc/manifest.boundary", 20))));
            control.confirmed(20);
            assert_eq!(
                control.charge(Some(("ms120-v1/online/gc/compactions.boundary", 20))),
                !race
            );
            if race {
                assert!(writer.check().is_err());
                continue;
            }
            control.confirmed(20);
            let (total, _) = carry(&writer, prior)?;
            assert!(!writer.refresh_pending(writer.before_list()?, total, 6, 0, 0)?);
            writer.reserve_sequence_rows(1)?;
            assert!(writer.charge(Some((
                "ms120-v1/online/wal/00000000000000000006.sst",
                MIB / 2
            ))));
            writer.check()?;
        }
        Ok(())
    }

    fn carry(writer: &Budget, inventory: Cost) -> Outcome<(Cost, IdHighwater)> {
        let ledger = writer.ledger.lock().map_err(|_| "storage accounting")?;
        let ids = ledger.ids.ok_or("missing identifiers")?.remaining;
        Ok((
            inventory.add(ledger.dispatched).ok_or("inventory")?,
            IdHighwater::new(
                u64::MAX - ids.manifest,
                u64::MAX - ids.compactions,
                u64::MAX - ids.writer_epoch,
                u64::MAX - ids.compactor_epoch,
                u64::MAX - ids.sequence,
                u64::MAX - ids.wal - 128,
                u64::from(u32::MAX) - ids.sorted_run,
            ),
        ))
    }

    #[test]
    fn pending_interrupted_open_low_drain_and_cancellation_without_delete_credit() -> Outcome<()> {
        use super::super::recovery_tail::{
            Continuation::{Low, Normal},
            MAX_BATCH_ROWS as ROWS,
        };
        let empty = Cost::default();
        let control = Budget::new(PATH);
        control.attach_ids(
            IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            IdDemand::fresh(ROWS)?,
        )?;
        let writer = control.clone().activate_fresh(empty, 0, u64::MAX, 0)?;
        writer.reserve_builder()?;
        writer.reserve_sequence_rows(4)?;
        let seed = stock_puts(&writer, &control, 1)?;
        assert_eq!(writer.ready_tail()?, 1080);
        assert!(writer.refresh_pending(writer.before_list()?, seed, 3, 0, 0)?);
        writer.reserve_sequence_rows(1)?;
        pending_puts(&writer, &control, 3)?;
        {
            let ledger = writer.ledger.lock().unwrap();
            assert_eq!(ledger.work.puts, empty);
            assert_eq!(ledger.control.puts, empty);
        }
        let (pending, ids) = carry(&writer, empty)?;
        assert_eq!((pending.objects, ids.wal.0), (50, 3));

        // Stock owner becomes durable but is interrupted before MemTable flush.
        let control = Budget::new(PATH);
        control.attach_ids(
            ids,
            IdDemand::normal_for_tail_with_cleanup(ROWS, 1080, 1, false)?,
        )?;
        let opener = control.clone().activate_transition_with_cleanup(
            pending,
            3,
            false,
            u64::MAX,
            1,
            false,
            Normal,
            Normal,
            1080,
            false,
        )?;
        opener.reserve_builder()?;
        opener.reserve_sequence_rows(1)?;
        stock_puts(&opener, &control, 4)?;
        assert_eq!(opener.ready_tail()?, 896);
        assert!(Budget::continuation_requires_drain(Low, 896));
        let (lost, ids) = carry(&opener, pending)?;
        assert_eq!((lost.objects, ids.wal.0, ids.writer_epoch.0), (81, 5, 2));

        let control = Budget::new(PATH);
        let attempts =
            IdDemand::low_drain_attempts(896, Budget::minimum(3, true, false).unwrap(), 0)?;
        control.attach_ids(
            ids,
            IdDemand::low_for_tail_with_drains_and_cleanup(ROWS, 896, attempts, false)?,
        )?;
        let drain = control.activate_transition_with_cleanup(
            lost,
            5,
            true,
            u64::MAX,
            3,
            false,
            Low,
            Low,
            896,
            false,
        )?;
        drain.reserve_builder()?;
        drain.reserve_sequence_rows(1)?;
        drain_puts(&drain, 6, MIB / 4)?;
        assert_eq!(drain.ready_tail()?, 709);
        let (drained, ids) = carry(&drain, lost)?;
        assert_eq!((drained.objects, ids.wal.0, ids.writer_epoch.0), (87, 5, 3));
        assert_eq!(ids.manifest.0, 5);

        let control = Budget::new(PATH);
        assert!(Budget::low_recomputes_tail(Low, 709));
        control.attach_ids(ids, IdDemand::low_for_tail_with_cleanup(ROWS, 709, false)?)?;
        let resumed = control.clone().activate_transition_with_cleanup(
            drained,
            5,
            false,
            u64::MAX,
            0,
            false,
            Low,
            Low,
            0,
            false,
        )?;
        resumed.reserve_builder()?;
        resumed.reserve_sequence_rows(1)?;
        stock_puts(&resumed, &control, 6)?;
        let (current, ids) = carry(&resumed, drained)?;
        assert_eq!(
            (current.objects, ids.wal.0, ids.writer_epoch.0),
            (118, 7, 4)
        );
        assert!(!resumed.refresh_pending(resumed.before_list()?, current, 8, 0, 0)?);
        resumed.reserve_sequence_rows(1)?;
        assert!(resumed.charge(Some((
            "ms120-v1/online/wal/00000000000000000008.sst",
            MIB / 2
        ))));
        let (cancelled, ids) = carry(&resumed, drained)?;
        assert_eq!((cancelled.objects, ids.wal.0, ids.sequence.0), (119, 8, 9));
        assert!(!resumed.charge(Some(("ms120-v1/online/compacted/late.sst", 1))));
        Ok(())
    }
}
