use std::alloc::{Layout, System};
use std::hint::spin_loop;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};

use crate::scope::{Lifetime, Owner, Scope, current_scope};

const EMPTY: u8 = 0;
const LIVE: u8 = 1;
const TOMBSTONE: u8 = 2;

/// A fixed-capacity process allocator ledger.
///
/// Use it only in dedicated test/qualification binaries. The backing allocator
/// is `System`; the hooks never call Rust collections, formatting, callbacks,
/// or another global allocator. A slot holds one live pointer identity and its
/// original owner/lifetime scope until that identity is freed or reallocated.
/// It retains high-water counts for the lifetime of the ledger, including
/// allocations that are freed between snapshots. The capacity also limits the
/// number of distinct owner labels retained for high-water reporting.
/// Allocator callbacks and snapshots serialize through a fixed atomic spinlock;
/// this prototype has no latency or contention qualification.
pub struct AllocationLedger<const N: usize> {
    backing: System,
    slots: [Slot; N],
    owners: [OwnerStats; N],
    totals: Totals,
    writer: AtomicBool,
    failure: AtomicU8,
    allocation_events: AtomicU64,
    reallocation_events: AtomicU64,
    deallocation_events: AtomicU64,
    allocated_bytes: AtomicU64,
    deallocated_bytes: AtomicU64,
    reallocated_from_bytes: AtomicU64,
    reallocated_to_bytes: AtomicU64,
}

struct Slot {
    state: AtomicU8,
    address: AtomicUsize,
    requested_size: AtomicUsize,
    alignment: AtomicUsize,
    scope: AtomicU64,
}

impl Slot {
    const fn new() -> Self {
        Self {
            state: AtomicU8::new(EMPTY),
            address: AtomicUsize::new(0),
            requested_size: AtomicUsize::new(0),
            alignment: AtomicUsize::new(1),
            scope: AtomicU64::new(0),
        }
    }
}

struct HighWater {
    current: AtomicU64,
    peak: AtomicU64,
}

impl HighWater {
    const fn new() -> Self {
        Self {
            current: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        }
    }

    fn add(&self, value: u64) -> bool {
        let Some(current) = self.current.load(Ordering::Relaxed).checked_add(value) else {
            return false;
        };
        self.current.store(current, Ordering::Relaxed);
        if current > self.peak.load(Ordering::Relaxed) {
            self.peak.store(current, Ordering::Relaxed);
        }
        true
    }

    fn subtract(&self, value: u64) -> bool {
        let Some(current) = self.current.load(Ordering::Relaxed).checked_sub(value) else {
            return false;
        };
        self.current.store(current, Ordering::Relaxed);
        true
    }

    fn current(&self) -> u64 {
        self.current.load(Ordering::Relaxed)
    }

    fn peak(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }
}

struct Totals {
    live_allocations: HighWater,
    live_requested_bytes: HighWater,
    runtime_bytes: HighWater,
    dependency_bytes: HighWater,
    temporary_bytes: HighWater,
    retained_bytes: HighWater,
    unspecified_lifetime_bytes: HighWater,
    shared_bytes: HighWater,
}

impl Totals {
    const fn new() -> Self {
        Self {
            live_allocations: HighWater::new(),
            live_requested_bytes: HighWater::new(),
            runtime_bytes: HighWater::new(),
            dependency_bytes: HighWater::new(),
            temporary_bytes: HighWater::new(),
            retained_bytes: HighWater::new(),
            unspecified_lifetime_bytes: HighWater::new(),
            shared_bytes: HighWater::new(),
        }
    }
}

struct OwnerStats {
    state: AtomicU8,
    owner: AtomicU64,
    live_allocations: HighWater,
    live_requested_bytes: HighWater,
    temporary_bytes: HighWater,
    retained_bytes: HighWater,
    unspecified_lifetime_bytes: HighWater,
    shared_bytes: HighWater,
}

impl OwnerStats {
    const fn new() -> Self {
        Self {
            state: AtomicU8::new(EMPTY),
            owner: AtomicU64::new(0),
            live_allocations: HighWater::new(),
            live_requested_bytes: HighWater::new(),
            temporary_bytes: HighWater::new(),
            retained_bytes: HighWater::new(),
            unspecified_lifetime_bytes: HighWater::new(),
            shared_bytes: HighWater::new(),
        }
    }
}

impl<const N: usize> AllocationLedger<N> {
    /// Create a ledger with `N` preinitialized live-allocation slots.
    ///
    /// `N` must be nonzero. Construction must happen before the measured
    /// workload; it performs no heap allocation.
    pub const fn new() -> Self {
        assert!(N > 0, "allocation ledger capacity must be nonzero");
        Self {
            backing: System,
            slots: [const { Slot::new() }; N],
            owners: [const { OwnerStats::new() }; N],
            totals: Totals::new(),
            writer: AtomicBool::new(false),
            failure: AtomicU8::new(0),
            allocation_events: AtomicU64::new(0),
            reallocation_events: AtomicU64::new(0),
            deallocation_events: AtomicU64::new(0),
            allocated_bytes: AtomicU64::new(0),
            deallocated_bytes: AtomicU64::new(0),
            reallocated_from_bytes: AtomicU64::new(0),
            reallocated_to_bytes: AtomicU64::new(0),
        }
    }

    /// Fixed number of live pointer identities this ledger can hold.
    pub const fn capacity(&self) -> usize {
        N
    }

    /// Return current and historical logical requested-size totals, or failure.
    ///
    /// These dimensions overlap: shared bytes are included once in live bytes
    /// and also reported as a shared subset. High-water values are sampled at
    /// successful allocator events and represent logical requested sizes. A
    /// moving `realloc` is treated as replacement of the old request; any
    /// temporary old-plus-new backing overlap inside `System` is not measured.
    /// Requested sizes do not include allocator metadata, rounding,
    /// fragmentation, non-`GlobalAlloc` memory (including native allocations),
    /// mappings, or physical process/cgroup residency.
    ///
    /// Current runtime/dependency and lifetime fields partition the same
    /// point-in-time logical live-byte total; `shared_bytes` is an overlapping
    /// subset. Each historical high-water field is an independent maximum and
    /// may have occurred at a different time. Summing owner or category peaks
    /// therefore does not produce a coincident logical envelope. This snapshot
    /// does not retain the category vector at the event of peak total bytes and
    /// cannot compose a physical-memory envelope at the physical peak.
    pub fn snapshot(&self) -> Result<LedgerSnapshot, LedgerError> {
        let _guard = self.lock();
        if let Some(error) = self.failure() {
            return Err(error);
        }

        let mut snapshot = LedgerSnapshot {
            allocation_events: self.allocation_events.load(Ordering::Relaxed),
            reallocation_events: self.reallocation_events.load(Ordering::Relaxed),
            deallocation_events: self.deallocation_events.load(Ordering::Relaxed),
            allocated_bytes: self.allocated_bytes.load(Ordering::Relaxed),
            deallocated_bytes: self.deallocated_bytes.load(Ordering::Relaxed),
            reallocated_from_bytes: self.reallocated_from_bytes.load(Ordering::Relaxed),
            reallocated_to_bytes: self.reallocated_to_bytes.load(Ordering::Relaxed),
            ..LedgerSnapshot::default()
        };

        for slot in &self.slots {
            if slot.state.load(Ordering::Relaxed) != LIVE {
                continue;
            }
            let Some(size) = u64::try_from(slot.requested_size.load(Ordering::Relaxed)).ok() else {
                self.poison(LedgerError::AccountingOverflow);
                return Err(LedgerError::AccountingOverflow);
            };
            let scope = Scope::decode(slot.scope.load(Ordering::Relaxed));
            if !snapshot.add_live(size, scope) {
                self.poison(LedgerError::AccountingOverflow);
                return Err(LedgerError::AccountingOverflow);
            }
        }

        if !self.matches_totals(&snapshot) {
            self.poison(LedgerError::InconsistentIdentity);
            return Err(LedgerError::InconsistentIdentity);
        }
        self.copy_peaks(&mut snapshot);
        Ok(snapshot)
    }

    /// Return current and high-water requested bytes attributed to one owner.
    pub fn snapshot_for_owner(&self, owner: Owner) -> Result<OwnerSnapshot, LedgerError> {
        let _guard = self.lock();
        if let Some(error) = self.failure() {
            return Err(error);
        }

        let mut snapshot = OwnerSnapshot {
            owner,
            ..OwnerSnapshot::default()
        };
        for slot in &self.slots {
            if slot.state.load(Ordering::Relaxed) != LIVE {
                continue;
            }
            let scope = Scope::decode(slot.scope.load(Ordering::Relaxed));
            if scope.owner() != owner {
                continue;
            }
            let Some(size) = u64::try_from(slot.requested_size.load(Ordering::Relaxed)).ok() else {
                self.poison(LedgerError::AccountingOverflow);
                return Err(LedgerError::AccountingOverflow);
            };
            if !snapshot.add_live(size, scope) {
                self.poison(LedgerError::AccountingOverflow);
                return Err(LedgerError::AccountingOverflow);
            }
        }

        if let Some(index) = self.find_owner(owner) {
            let stats = &self.owners[index];
            if snapshot.live_allocations != stats.live_allocations.current()
                || snapshot.live_requested_bytes != stats.live_requested_bytes.current()
                || snapshot.temporary_bytes != stats.temporary_bytes.current()
                || snapshot.retained_bytes != stats.retained_bytes.current()
                || snapshot.unspecified_lifetime_bytes != stats.unspecified_lifetime_bytes.current()
                || snapshot.shared_bytes != stats.shared_bytes.current()
            {
                self.poison(LedgerError::InconsistentIdentity);
                return Err(LedgerError::InconsistentIdentity);
            }
            snapshot.peak_live_allocations = stats.live_allocations.peak();
            snapshot.peak_live_requested_bytes = stats.live_requested_bytes.peak();
            snapshot.peak_temporary_bytes = stats.temporary_bytes.peak();
            snapshot.peak_retained_bytes = stats.retained_bytes.peak();
            snapshot.peak_unspecified_lifetime_bytes = stats.unspecified_lifetime_bytes.peak();
            snapshot.peak_shared_bytes = stats.shared_bytes.peak();
        } else if snapshot.live_allocations != 0 {
            self.poison(LedgerError::InconsistentIdentity);
            return Err(LedgerError::InconsistentIdentity);
        }
        Ok(snapshot)
    }

    /// Reclassify a currently live pointer without changing its size or identity.
    ///
    /// Unknown pointers poison the ledger permanently. The new owner consumes
    /// one of the fixed owner-stat slots if it has not appeared before.
    pub fn reclassify(&self, pointer: NonNull<u8>, new_scope: Scope) -> Result<(), LedgerError> {
        let _guard = self.lock();
        self.reclassify_locked(pointer.as_ptr() as usize, new_scope)
    }

    /// Transfer a live pointer to a new owner/lifetime while preserving its
    /// shared-backing marker.
    pub fn transfer(
        &self,
        pointer: NonNull<u8>,
        new_owner: Owner,
        new_lifetime: Lifetime,
    ) -> Result<(), LedgerError> {
        let _guard = self.lock();
        let address = pointer.as_ptr() as usize;
        let Some(index) = self.find(address) else {
            self.poison(LedgerError::InconsistentIdentity);
            return Err(LedgerError::InconsistentIdentity);
        };
        let old_scope = Scope::decode(self.slots[index].scope.load(Ordering::Relaxed));
        self.reclassify_locked(
            address,
            Scope::new(new_owner, new_lifetime, old_scope.is_shared()),
        )
    }

    /// Mark one currently live backing allocation as shared.
    ///
    /// This marks the pointer-identified allocation once; it does not inspect
    /// aliases or maintain a reference count.
    pub fn mark_shared(&self, pointer: NonNull<u8>) -> Result<(), LedgerError> {
        let _guard = self.lock();
        let address = pointer.as_ptr() as usize;
        let Some(index) = self.find(address) else {
            self.poison(LedgerError::InconsistentIdentity);
            return Err(LedgerError::InconsistentIdentity);
        };
        let old_scope = Scope::decode(self.slots[index].scope.load(Ordering::Relaxed));
        self.reclassify_locked(address, old_scope.with_shared())
    }

    /// Validate a caller-supplied layout against a tracked pointer identity.
    ///
    /// A size or alignment mismatch permanently poisons the ledger. This safe
    /// check does not dereference or free the pointer.
    pub fn validate_layout(&self, pointer: NonNull<u8>, layout: Layout) -> Result<(), LedgerError> {
        let _guard = self.lock();
        if let Some(error) = self.failure() {
            return Err(error);
        }
        let Some(index) = self.find(pointer.as_ptr() as usize) else {
            self.poison(LedgerError::InconsistentIdentity);
            return Err(LedgerError::InconsistentIdentity);
        };
        if !self.layout_matches(index, layout) {
            self.poison(LedgerError::LayoutMismatch);
            return Err(LedgerError::LayoutMismatch);
        }
        Ok(())
    }

    fn layout_matches(&self, index: usize, layout: Layout) -> bool {
        self.slots[index].requested_size.load(Ordering::Relaxed) == layout.size()
            && self.slots[index].alignment.load(Ordering::Relaxed) == layout.align()
    }

    fn matches_totals(&self, snapshot: &LedgerSnapshot) -> bool {
        snapshot.live_allocations == self.totals.live_allocations.current()
            && snapshot.live_requested_bytes == self.totals.live_requested_bytes.current()
            && snapshot.runtime_bytes == self.totals.runtime_bytes.current()
            && snapshot.dependency_bytes == self.totals.dependency_bytes.current()
            && snapshot.temporary_bytes == self.totals.temporary_bytes.current()
            && snapshot.retained_bytes == self.totals.retained_bytes.current()
            && snapshot.unspecified_lifetime_bytes
                == self.totals.unspecified_lifetime_bytes.current()
            && snapshot.shared_bytes == self.totals.shared_bytes.current()
    }

    fn copy_peaks(&self, snapshot: &mut LedgerSnapshot) {
        snapshot.peak_live_allocations = self.totals.live_allocations.peak();
        snapshot.peak_live_requested_bytes = self.totals.live_requested_bytes.peak();
        snapshot.peak_runtime_bytes = self.totals.runtime_bytes.peak();
        snapshot.peak_dependency_bytes = self.totals.dependency_bytes.peak();
        snapshot.peak_temporary_bytes = self.totals.temporary_bytes.peak();
        snapshot.peak_retained_bytes = self.totals.retained_bytes.peak();
        snapshot.peak_unspecified_lifetime_bytes = self.totals.unspecified_lifetime_bytes.peak();
        snapshot.peak_shared_bytes = self.totals.shared_bytes.peak();
    }

    fn lock(&self) -> WriterGuard<'_, N> {
        while self
            .writer
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            spin_loop();
        }
        WriterGuard { ledger: self }
    }

    fn failure(&self) -> Option<LedgerError> {
        LedgerError::from_tag(self.failure.load(Ordering::Relaxed))
    }

    fn poison(&self, error: LedgerError) {
        let _ = self
            .failure
            .compare_exchange(0, error as u8, Ordering::Relaxed, Ordering::Relaxed);
    }

    fn start_index(address: usize) -> usize {
        address.wrapping_mul(0x9E37_79B9usize) % N
    }

    fn find(&self, address: usize) -> Option<usize> {
        let start = Self::start_index(address);
        for distance in 0..N {
            let index = start.wrapping_add(distance) % N;
            match self.slots[index].state.load(Ordering::Relaxed) {
                EMPTY => return None,
                LIVE if self.slots[index].address.load(Ordering::Relaxed) == address => {
                    return Some(index);
                }
                LIVE | TOMBSTONE => {}
                _ => return None,
            }
        }
        None
    }

    fn insert(
        &self,
        address: usize,
        size: usize,
        alignment: usize,
        scope: Scope,
    ) -> Result<usize, LedgerError> {
        let start = Self::start_index(address);
        let mut first_tombstone = None;
        for distance in 0..N {
            let index = start.wrapping_add(distance) % N;
            match self.slots[index].state.load(Ordering::Relaxed) {
                LIVE => {
                    if self.slots[index].address.load(Ordering::Relaxed) == address {
                        return Err(LedgerError::DuplicateIdentity);
                    }
                }
                TOMBSTONE => {
                    if first_tombstone.is_none() {
                        first_tombstone = Some(index);
                    }
                }
                EMPTY => {
                    let target = first_tombstone.unwrap_or(index);
                    self.write_slot(target, address, size, alignment, scope);
                    return Ok(target);
                }
                _ => return Err(LedgerError::InconsistentIdentity),
            }
        }
        if let Some(index) = first_tombstone {
            self.write_slot(index, address, size, alignment, scope);
            Ok(index)
        } else {
            Err(LedgerError::CapacityExceeded)
        }
    }

    fn write_slot(
        &self,
        index: usize,
        address: usize,
        size: usize,
        alignment: usize,
        scope: Scope,
    ) {
        let slot = &self.slots[index];
        slot.address.store(address, Ordering::Relaxed);
        slot.requested_size.store(size, Ordering::Relaxed);
        slot.alignment.store(alignment, Ordering::Relaxed);
        slot.scope.store(scope.encode(), Ordering::Relaxed);
        slot.state.store(LIVE, Ordering::Relaxed);
    }

    fn remove_slot(&self, index: usize) -> (usize, usize, usize, Scope) {
        let slot = &self.slots[index];
        let address = slot.address.load(Ordering::Relaxed);
        let size = slot.requested_size.load(Ordering::Relaxed);
        let alignment = slot.alignment.load(Ordering::Relaxed);
        let scope = Scope::decode(slot.scope.load(Ordering::Relaxed));
        slot.state.store(TOMBSTONE, Ordering::Relaxed);
        slot.address.store(0, Ordering::Relaxed);
        slot.requested_size.store(0, Ordering::Relaxed);
        slot.alignment.store(1, Ordering::Relaxed);
        slot.scope.store(0, Ordering::Relaxed);
        (address, size, alignment, scope)
    }

    fn find_owner(&self, owner: Owner) -> Option<usize> {
        self.owners.iter().position(|entry| {
            entry.state.load(Ordering::Relaxed) == LIVE
                && entry.owner.load(Ordering::Relaxed) == owner.encode()
        })
    }

    fn ensure_owner(&self, owner: Owner) -> Result<usize, LedgerError> {
        if let Some(index) = self.find_owner(owner) {
            return Ok(index);
        }
        let Some(index) = self
            .owners
            .iter()
            .position(|entry| entry.state.load(Ordering::Relaxed) == EMPTY)
        else {
            return Err(LedgerError::CapacityExceeded);
        };
        let entry = &self.owners[index];
        entry.owner.store(owner.encode(), Ordering::Relaxed);
        entry.state.store(LIVE, Ordering::Relaxed);
        Ok(index)
    }

    fn update_live(&self, scope: Scope, size: usize, adding: bool) -> bool {
        let Some(size) = u64::try_from(size).ok() else {
            self.poison(LedgerError::AccountingOverflow);
            return false;
        };
        let owner_index = if adding {
            match self.ensure_owner(scope.owner()) {
                Ok(index) => index,
                Err(error) => {
                    self.poison(error);
                    return false;
                }
            }
        } else if let Some(index) = self.find_owner(scope.owner()) {
            index
        } else {
            self.poison(LedgerError::InconsistentIdentity);
            return false;
        };
        let owner = &self.owners[owner_index];
        let adjust = |counter: &HighWater, amount| {
            if adding {
                counter.add(amount)
            } else {
                counter.subtract(amount)
            }
        };
        let lifetime_ok = match scope.lifetime() {
            Lifetime::Unspecified => {
                adjust(&self.totals.unspecified_lifetime_bytes, size)
                    && adjust(&owner.unspecified_lifetime_bytes, size)
            }
            Lifetime::Temporary => {
                adjust(&self.totals.temporary_bytes, size) && adjust(&owner.temporary_bytes, size)
            }
            Lifetime::Retained => {
                adjust(&self.totals.retained_bytes, size) && adjust(&owner.retained_bytes, size)
            }
        };
        let owner_class_ok = if scope.owner().is_dependency() {
            adjust(&self.totals.dependency_bytes, size)
        } else {
            adjust(&self.totals.runtime_bytes, size)
        };
        let shared_ok = !scope.is_shared()
            || adjust(&self.totals.shared_bytes, size) && adjust(&owner.shared_bytes, size);
        let totals_ok = adjust(&self.totals.live_allocations, 1)
            && adjust(&self.totals.live_requested_bytes, size)
            && adjust(&owner.live_allocations, 1)
            && adjust(&owner.live_requested_bytes, size)
            && lifetime_ok
            && owner_class_ok
            && shared_ok;
        if !totals_ok {
            self.poison(LedgerError::AccountingOverflow);
        }
        totals_ok
    }

    fn reclassify_locked(&self, address: usize, new_scope: Scope) -> Result<(), LedgerError> {
        if let Some(error) = self.failure() {
            return Err(error);
        }
        let Some(index) = self.find(address) else {
            self.poison(LedgerError::InconsistentIdentity);
            return Err(LedgerError::InconsistentIdentity);
        };
        let slot = &self.slots[index];
        let size = slot.requested_size.load(Ordering::Relaxed);
        let old_scope = Scope::decode(slot.scope.load(Ordering::Relaxed));
        if old_scope == new_scope {
            return Ok(());
        }
        if let Err(error) = self.ensure_owner(new_scope.owner()) {
            self.poison(error);
            return Err(error);
        }
        if !self.update_live(old_scope, size, false) || !self.update_live(new_scope, size, true) {
            return Err(self.failure().unwrap_or(LedgerError::AccountingOverflow));
        }
        slot.scope.store(new_scope.encode(), Ordering::Relaxed);
        Ok(())
    }

    fn record_allocation(&self, size: usize) -> bool {
        let Some(size) = u64::try_from(size).ok() else {
            self.poison(LedgerError::AccountingOverflow);
            return false;
        };
        self.add_event(&self.allocation_events, 1) && self.add_event(&self.allocated_bytes, size)
    }

    fn record_deallocation(&self, size: usize) -> bool {
        let Some(size) = u64::try_from(size).ok() else {
            self.poison(LedgerError::AccountingOverflow);
            return false;
        };
        self.add_event(&self.deallocation_events, 1)
            && self.add_event(&self.deallocated_bytes, size)
    }

    fn record_reallocation(&self, old_size: usize, new_size: usize) -> bool {
        let (Ok(old_size), Ok(new_size)) = (u64::try_from(old_size), u64::try_from(new_size))
        else {
            self.poison(LedgerError::AccountingOverflow);
            return false;
        };
        self.add_event(&self.reallocation_events, 1)
            && self.add_event(&self.reallocated_from_bytes, old_size)
            && self.add_event(&self.reallocated_to_bytes, new_size)
    }

    fn add_event(&self, counter: &AtomicU64, value: u64) -> bool {
        if counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current: u64| {
                current.checked_add(value)
            })
            .is_err()
        {
            self.poison(LedgerError::AccountingOverflow);
            false
        } else {
            true
        }
    }
}

impl<const N: usize> Default for AllocationLedger<N> {
    fn default() -> Self {
        Self::new()
    }
}

struct WriterGuard<'a, const N: usize> {
    ledger: &'a AllocationLedger<N>,
}

impl<const N: usize> Drop for WriterGuard<'_, N> {
    fn drop(&mut self) {
        self.ledger.writer.store(false, Ordering::Release);
    }
}

/// Permanent reason a ledger snapshot is unavailable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum LedgerError {
    CapacityExceeded = 1,
    DuplicateIdentity = 2,
    InconsistentIdentity = 3,
    LayoutMismatch = 4,
    AccountingOverflow = 5,
}

impl LedgerError {
    fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Self::CapacityExceeded),
            2 => Some(Self::DuplicateIdentity),
            3 => Some(Self::InconsistentIdentity),
            4 => Some(Self::LayoutMismatch),
            5 => Some(Self::AccountingOverflow),
            _ => None,
        }
    }
}

/// A consistent point-in-time view of live requested allocation sizes.
///
/// Current category totals describe one event-consistent logical state and can
/// be composed across disjoint categories. Historical `peak_*` fields are
/// separate maxima and may describe different events; they cannot be summed to
/// recover the vector at a total-byte peak or a physical-memory peak. Physical
/// composition also requires evidence for allocator overhead, native and
/// mapped memory, realloc overlap, and process/cgroup residency, which this
/// snapshot does not provide.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LedgerSnapshot {
    pub allocation_events: u64,
    pub reallocation_events: u64,
    pub deallocation_events: u64,
    pub allocated_bytes: u64,
    pub deallocated_bytes: u64,
    pub reallocated_from_bytes: u64,
    pub reallocated_to_bytes: u64,
    pub live_allocations: u64,
    pub live_requested_bytes: u64,
    pub runtime_bytes: u64,
    pub dependency_bytes: u64,
    pub temporary_bytes: u64,
    pub retained_bytes: u64,
    pub unspecified_lifetime_bytes: u64,
    pub shared_bytes: u64,
    pub peak_live_allocations: u64,
    pub peak_live_requested_bytes: u64,
    pub peak_runtime_bytes: u64,
    pub peak_dependency_bytes: u64,
    pub peak_temporary_bytes: u64,
    pub peak_retained_bytes: u64,
    pub peak_unspecified_lifetime_bytes: u64,
    pub peak_shared_bytes: u64,
}

impl LedgerSnapshot {
    fn add_live(&mut self, size: u64, scope: Scope) -> bool {
        let Some(next_count) = self.live_allocations.checked_add(1) else {
            return false;
        };
        let Some(next_total) = self.live_requested_bytes.checked_add(size) else {
            return false;
        };
        self.live_allocations = next_count;
        self.live_requested_bytes = next_total;
        if scope.owner().is_dependency() {
            let Some(next) = self.dependency_bytes.checked_add(size) else {
                return false;
            };
            self.dependency_bytes = next;
        } else {
            let Some(next) = self.runtime_bytes.checked_add(size) else {
                return false;
            };
            self.runtime_bytes = next;
        }
        if !add_lifetime(self, size, scope.lifetime()) {
            return false;
        }
        if scope.is_shared() {
            let Some(next) = self.shared_bytes.checked_add(size) else {
                return false;
            };
            self.shared_bytes = next;
        }
        true
    }
}

/// A live requested-size view for one owner ID.
///
/// Current fields are a consistent point-in-time view. Historical high-water
/// fields are independent maxima, may have occurred at different times, and
/// cannot be summed across owners to construct a coincident logical or
/// physical peak.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OwnerSnapshot {
    pub owner: Owner,
    pub live_allocations: u64,
    pub live_requested_bytes: u64,
    pub temporary_bytes: u64,
    pub retained_bytes: u64,
    pub unspecified_lifetime_bytes: u64,
    pub shared_bytes: u64,
    pub peak_live_allocations: u64,
    pub peak_live_requested_bytes: u64,
    pub peak_temporary_bytes: u64,
    pub peak_retained_bytes: u64,
    pub peak_unspecified_lifetime_bytes: u64,
    pub peak_shared_bytes: u64,
}

impl OwnerSnapshot {
    fn add_live(&mut self, size: u64, scope: Scope) -> bool {
        let Some(next_count) = self.live_allocations.checked_add(1) else {
            return false;
        };
        let Some(next_total) = self.live_requested_bytes.checked_add(size) else {
            return false;
        };
        self.live_allocations = next_count;
        self.live_requested_bytes = next_total;
        if !add_owner_lifetime(self, size, scope.lifetime()) {
            return false;
        }
        if scope.is_shared() {
            let Some(next) = self.shared_bytes.checked_add(size) else {
                return false;
            };
            self.shared_bytes = next;
        }
        true
    }
}

fn add_lifetime(snapshot: &mut LedgerSnapshot, size: u64, lifetime: Lifetime) -> bool {
    let target = match lifetime {
        Lifetime::Unspecified => &mut snapshot.unspecified_lifetime_bytes,
        Lifetime::Temporary => &mut snapshot.temporary_bytes,
        Lifetime::Retained => &mut snapshot.retained_bytes,
    };
    let Some(next) = target.checked_add(size) else {
        return false;
    };
    *target = next;
    true
}

fn add_owner_lifetime(snapshot: &mut OwnerSnapshot, size: u64, lifetime: Lifetime) -> bool {
    let target = match lifetime {
        Lifetime::Unspecified => &mut snapshot.unspecified_lifetime_bytes,
        Lifetime::Temporary => &mut snapshot.temporary_bytes,
        Lifetime::Retained => &mut snapshot.retained_bytes,
    };
    let Some(next) = target.checked_add(size) else {
        return false;
    };
    *target = next;
    true
}

#[allow(unsafe_code)]
mod global_alloc {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout};

    #[cfg(test)]
    use std::ptr::NonNull;

    // Safety invariants for this GlobalAlloc implementation:
    // - `System` is the sole backing allocator and does not call this ledger
    //   recursively; the hooks make no heap allocations or user callbacks.
    // - The fixed table and writer lock preserve one live record per returned
    //   nonzero pointer, including the original scope through realloc and free.
    // - Table/counter failure poisons snapshots permanently. New allocations
    //   fail closed; failed realloc leaves its original allocation intact.
    // - A successful backing realloc keeps returning the valid new pointer even
    //   if an impossible table inconsistency is detected; snapshots then fail.
    unsafe impl<const N: usize> GlobalAlloc for AllocationLedger<N> {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            if layout.size() == 0 {
                // SAFETY: the valid zero-sized Layout is delegated unchanged.
                return unsafe { GlobalAlloc::alloc(&self.backing, layout) };
            }
            if self.failure.load(Ordering::Relaxed) != 0 {
                return std::ptr::null_mut();
            }

            // SAFETY: the valid Layout is delegated unchanged to the nonrecursive
            // System backing allocator.
            let pointer = unsafe { GlobalAlloc::alloc(&self.backing, layout) };
            if pointer.is_null() {
                return pointer;
            }
            let scope = current_scope();
            let address = pointer as usize;
            let mut free_untracked = false;
            let mut duplicate_identity = false;
            {
                let _guard = self.lock();
                if self.failure.load(Ordering::Relaxed) != 0 {
                    free_untracked = true;
                } else {
                    match self.insert(address, layout.size(), layout.align(), scope) {
                        Ok(_) => {
                            if !self.record_allocation(layout.size())
                                || !self.update_live(scope, layout.size(), true)
                            {
                                if let Some(index) = self.find(address) {
                                    self.remove_slot(index);
                                }
                                free_untracked = true;
                            }
                        }
                        Err(error) => {
                            self.poison(error);
                            duplicate_identity = error == LedgerError::DuplicateIdentity;
                            free_untracked = !duplicate_identity;
                        }
                    }
                }
            }
            if free_untracked {
                // SAFETY: this pointer was just allocated by the same System
                // allocator and was never returned to the caller.
                unsafe { GlobalAlloc::dealloc(&self.backing, pointer, layout) };
                return std::ptr::null_mut();
            }
            if duplicate_identity {
                return std::ptr::null_mut();
            }
            pointer
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            if layout.size() == 0 {
                // SAFETY: the valid zero-sized Layout is delegated unchanged.
                return unsafe { GlobalAlloc::alloc_zeroed(&self.backing, layout) };
            }
            if self.failure.load(Ordering::Relaxed) != 0 {
                return std::ptr::null_mut();
            }

            // SAFETY: the valid Layout is delegated unchanged to the nonrecursive
            // System backing allocator.
            let pointer = unsafe { GlobalAlloc::alloc_zeroed(&self.backing, layout) };
            if pointer.is_null() {
                return pointer;
            }
            let scope = current_scope();
            let address = pointer as usize;
            let mut free_untracked = false;
            let mut duplicate_identity = false;
            {
                let _guard = self.lock();
                if self.failure.load(Ordering::Relaxed) != 0 {
                    free_untracked = true;
                } else {
                    match self.insert(address, layout.size(), layout.align(), scope) {
                        Ok(_) => {
                            if !self.record_allocation(layout.size())
                                || !self.update_live(scope, layout.size(), true)
                            {
                                if let Some(index) = self.find(address) {
                                    self.remove_slot(index);
                                }
                                free_untracked = true;
                            }
                        }
                        Err(error) => {
                            self.poison(error);
                            duplicate_identity = error == LedgerError::DuplicateIdentity;
                            free_untracked = !duplicate_identity;
                        }
                    }
                }
            }
            if free_untracked {
                // SAFETY: this pointer was just allocated by the same System
                // allocator and was never returned to the caller.
                unsafe { GlobalAlloc::dealloc(&self.backing, pointer, layout) };
                return std::ptr::null_mut();
            }
            if duplicate_identity {
                return std::ptr::null_mut();
            }
            pointer
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            let address = pointer as usize;
            let _guard = self.lock();
            let Some(index) = self.find(address) else {
                if layout.size() == 0 {
                    // SAFETY: zero-sized allocations are passed through without
                    // ledger records and are freed with their matching Layout.
                    unsafe { GlobalAlloc::dealloc(&self.backing, pointer, layout) };
                    return;
                }
                self.poison(LedgerError::InconsistentIdentity);
                // SAFETY: callers of GlobalAlloc::dealloc must provide a live block
                // and the matching Layout; the wrapper preserves that contract.
                unsafe { GlobalAlloc::dealloc(&self.backing, pointer, layout) };
                return;
            };
            // SAFETY: the lookup found this pointer in a live ledger slot, and
            // the lock remains held while that recorded allocation is removed.
            unsafe { self.deallocate_known_locked(pointer, index, layout) };
        }

        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            if new_size == 0 {
                return std::ptr::null_mut();
            }
            let address = pointer as usize;
            let _guard = self.lock();
            if self.failure.load(Ordering::Relaxed) != 0 {
                return std::ptr::null_mut();
            }
            let Some(index) = self.find(address) else {
                self.poison(LedgerError::InconsistentIdentity);
                return std::ptr::null_mut();
            };
            let old_size = self.slots[index].requested_size.load(Ordering::Relaxed);
            let old_alignment = self.slots[index].alignment.load(Ordering::Relaxed);
            let scope = Scope::decode(self.slots[index].scope.load(Ordering::Relaxed));
            if old_size != layout.size() || old_alignment != layout.align() {
                self.poison(LedgerError::LayoutMismatch);
                return std::ptr::null_mut();
            }
            if Layout::from_size_align(new_size, old_alignment).is_err() {
                return std::ptr::null_mut();
            }

            // SAFETY: the pointer was allocated by the same System backing
            // allocator, and the caller supplied its original Layout.
            let new_pointer =
                unsafe { GlobalAlloc::realloc(&self.backing, pointer, layout, new_size) };
            if new_pointer.is_null() {
                return new_pointer;
            }
            let new_address = new_pointer as usize;
            if new_address == address {
                self.slots[index]
                    .requested_size
                    .store(new_size, Ordering::Relaxed);
            } else {
                self.remove_slot(index);
                if let Err(error) = self.insert(new_address, new_size, old_alignment, scope) {
                    self.poison(error);
                    // A successful backing realloc invalidated the old pointer.
                    // Preserve the valid new pointer while making all ledger
                    // observations fail closed.
                }
            }
            if !self.update_live(scope, old_size, false) || !self.update_live(scope, new_size, true)
            {
                self.poison(LedgerError::AccountingOverflow);
            }
            if !self.record_reallocation(old_size, new_size) {
                self.poison(LedgerError::AccountingOverflow);
            }
            new_pointer
        }
    }

    impl<const N: usize> AllocationLedger<N> {
        /// # Safety
        /// The writer lock must be held, and `pointer` must be the live
        /// allocation stored in `index`. `reported_layout` may disagree; this
        /// method checks it and always frees with the recorded original layout.
        unsafe fn deallocate_known_locked(
            &self,
            pointer: *mut u8,
            index: usize,
            reported_layout: Layout,
        ) {
            let (_, tracked_size, tracked_alignment, scope) = self.remove_slot(index);
            if tracked_size != reported_layout.size()
                || tracked_alignment != reported_layout.align()
            {
                self.poison(LedgerError::LayoutMismatch);
            }
            if !self.update_live(scope, tracked_size, false) {
                self.poison(LedgerError::AccountingOverflow);
            }
            if !self.record_deallocation(tracked_size) {
                self.poison(LedgerError::AccountingOverflow);
            }
            let Ok(backing_layout) = Layout::from_size_align(tracked_size, tracked_alignment)
            else {
                self.poison(LedgerError::LayoutMismatch);
                return;
            };
            // SAFETY: the pointer and its original valid Layout came from the
            // System backing allocator and the live ledger record.
            unsafe { GlobalAlloc::dealloc(&self.backing, pointer, backing_layout) };
        }
    }
    #[cfg(test)]
    impl<const N: usize> AllocationLedger<N> {
        pub(crate) fn allocate_for_test(&self, layout: std::alloc::Layout) -> Option<NonNull<u8>> {
            // SAFETY: this delegates a valid Layout to the System allocator. The
            // returned allocation is tracked before it is exposed to the test.
            NonNull::new(unsafe { GlobalAlloc::alloc(self, layout) })
        }

        pub(crate) fn allocate_zeroed_for_test(
            &self,
            layout: std::alloc::Layout,
        ) -> Option<NonNull<u8>> {
            // SAFETY: this delegates a valid Layout to the System allocator. The
            // returned allocation is tracked before it is exposed to the test.
            NonNull::new(unsafe { GlobalAlloc::alloc_zeroed(self, layout) })
        }

        pub(crate) fn reallocate_for_test(
            &self,
            pointer: NonNull<u8>,
            layout: std::alloc::Layout,
            new_size: usize,
        ) -> Option<NonNull<u8>> {
            // SAFETY: `pointer` came from this ledger and `layout` matches its
            // original request in the focused unit tests.
            NonNull::new(unsafe { GlobalAlloc::realloc(self, pointer.as_ptr(), layout, new_size) })
        }

        pub(crate) fn deallocate_for_test(&self, pointer: NonNull<u8>, layout: std::alloc::Layout) {
            // SAFETY: `pointer` came from this ledger and `layout` is its
            // matching Layout.
            unsafe { GlobalAlloc::dealloc(self, pointer.as_ptr(), layout) };
        }

        pub(crate) fn allocate_untracked_for_test(
            &self,
            layout: std::alloc::Layout,
        ) -> Option<NonNull<u8>> {
            // SAFETY: this test-only helper delegates a valid Layout to System and
            // deliberately bypasses the ledger to exercise identity failure.
            NonNull::new(unsafe { GlobalAlloc::alloc(&self.backing, layout) })
        }

        pub(crate) fn deallocate_untracked_for_test(
            &self,
            pointer: NonNull<u8>,
            layout: std::alloc::Layout,
        ) {
            // SAFETY: callers only pass pointers returned directly by System
            // through `allocate_untracked_for_test` with the original Layout.
            unsafe { GlobalAlloc::dealloc(&self.backing, pointer.as_ptr(), layout) };
        }

        pub(crate) fn forget_identity_for_test(&self, pointer: NonNull<u8>) -> bool {
            let _guard = self.lock();
            let Some(index) = self.find(pointer.as_ptr() as usize) else {
                return false;
            };
            // Deliberately remove only the identity record. This test control
            // leaves counters inconsistent so the following ledger dealloc
            // must fail closed while still receiving a ledger-owned pointer.
            self.remove_slot(index);
            true
        }

        pub(crate) fn validate_layout_for_test(
            &self,
            pointer: NonNull<u8>,
            layout: Layout,
        ) -> Result<(), LedgerError> {
            self.validate_layout(pointer, layout)
        }

        pub(crate) fn deallocate_with_layout_for_test(
            &self,
            pointer: NonNull<u8>,
            reported_layout: Layout,
        ) {
            let _guard = self.lock();
            let address = pointer.as_ptr() as usize;
            let Some(index) = self.find(address) else {
                self.poison(LedgerError::InconsistentIdentity);
                return;
            };
            // SAFETY: this helper verifies that the test pointer is live and
            // uses its recorded original Layout even for a mismatch control.
            unsafe { self.deallocate_known_locked(pointer.as_ptr(), index, reported_layout) };
        }
    }
}
