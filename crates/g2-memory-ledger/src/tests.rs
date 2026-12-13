use std::alloc::Layout;
use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;

use crate::{
    AllocationLedger, LedgerError, Lifetime, Owner, OwnerFuture, Scope, current_scope, with_scope,
};

fn layout(size: usize) -> Layout {
    Layout::from_size_align(size, 8).expect("test layout is valid")
}

#[test]
fn allocation_reallocation_and_free_preserve_pointer_record_and_size() {
    let ledger = AllocationLedger::<8>::new();
    let owner = Owner::runtime(11);
    let allocation_scope = Scope::new(owner, Lifetime::Temporary, false);
    let initial_layout = layout(32);
    let pointer = with_scope(allocation_scope, || {
        ledger.allocate_for_test(initial_layout)
    })
    .expect("initial allocation should be tracked");

    let initial = ledger.snapshot().expect("initial snapshot should be valid");
    assert_eq!(initial.live_allocations, 1);
    assert_eq!(initial.live_requested_bytes, 32);
    assert_eq!(initial.runtime_bytes, 32);
    assert_eq!(initial.temporary_bytes, 32);
    assert_eq!(initial.allocation_events, 1);
    assert_eq!(initial.allocated_bytes, 32);
    let owner_view = ledger
        .snapshot_for_owner(owner)
        .expect("owner snapshot should be valid");
    assert_eq!(owner_view.live_allocations, 1);
    assert_eq!(owner_view.live_requested_bytes, 32);

    // The reallocation runs under a different TLS owner. The pointer record,
    // including its original scope, moves with the allocation identity.
    let other_scope = Scope::new(Owner::dependency(73), Lifetime::Retained, false);
    let grown_layout = layout(96);
    let pointer = with_scope(other_scope, || {
        ledger.reallocate_for_test(pointer, initial_layout, grown_layout.size())
    })
    .expect("reallocation should preserve the allocation");
    let grown = ledger.snapshot().expect("grown snapshot should be valid");
    assert_eq!(grown.live_allocations, 1);
    assert_eq!(grown.live_requested_bytes, 96);
    assert_eq!(grown.runtime_bytes, 96);
    assert_eq!(grown.dependency_bytes, 0);
    assert_eq!(grown.temporary_bytes, 96);
    assert_eq!(grown.retained_bytes, 0);
    assert_eq!(grown.reallocation_events, 1);
    assert_eq!(grown.reallocated_from_bytes, 32);
    assert_eq!(grown.reallocated_to_bytes, 96);

    ledger.deallocate_for_test(pointer, grown_layout);
    let freed = ledger.snapshot().expect("freed snapshot should be valid");
    assert_eq!(freed.live_allocations, 0);
    assert_eq!(freed.live_requested_bytes, 0);
    assert_eq!(freed.deallocation_events, 1);
    assert_eq!(freed.deallocated_bytes, 96);
    assert_eq!(freed.peak_live_requested_bytes, 96);
    assert_eq!(freed.peak_temporary_bytes, 96);
    assert_eq!(
        ledger
            .snapshot_for_owner(owner)
            .unwrap()
            .peak_live_requested_bytes,
        96
    );
}

#[test]
fn short_lived_allocation_contributes_to_global_and_owner_high_water() {
    let ledger = AllocationLedger::<8>::new();
    let owner = Owner::runtime(42);
    let scope = Scope::new(owner, Lifetime::Temporary, false);
    let allocation_layout = layout(52);
    let pointer = with_scope(scope, || ledger.allocate_for_test(allocation_layout)).unwrap();
    ledger.deallocate_for_test(pointer, allocation_layout);

    let snapshot = ledger
        .snapshot()
        .expect("transient allocation should remain measurable");
    assert_eq!(snapshot.live_allocations, 0);
    assert_eq!(snapshot.live_requested_bytes, 0);
    assert_eq!(snapshot.peak_live_allocations, 1);
    assert_eq!(snapshot.peak_live_requested_bytes, 52);
    assert_eq!(snapshot.peak_runtime_bytes, 52);
    assert_eq!(snapshot.peak_temporary_bytes, 52);

    let owner_snapshot = ledger.snapshot_for_owner(owner).unwrap();
    assert_eq!(owner_snapshot.live_requested_bytes, 0);
    assert_eq!(owner_snapshot.peak_live_allocations, 1);
    assert_eq!(owner_snapshot.peak_live_requested_bytes, 52);
    assert_eq!(owner_snapshot.peak_temporary_bytes, 52);
}

#[test]
fn cross_thread_free_uses_original_pointer_identity_and_releases_original_scope() {
    let ledger = Arc::new(AllocationLedger::<8>::new());
    let owner = Owner::runtime(23);
    let retained_scope = Scope::new(owner, Lifetime::Retained, false);
    let allocation_layout = layout(48);

    let worker_ledger = Arc::clone(&ledger);
    let address = thread::spawn(move || {
        let pointer = with_scope(retained_scope, || {
            worker_ledger.allocate_for_test(allocation_layout)
        })
        .expect("worker allocation should be tracked");
        pointer.as_ptr() as usize
    })
    .join()
    .expect("allocation worker should finish");

    let before_free = ledger.snapshot().expect("snapshot should be valid");
    assert_eq!(before_free.live_allocations, 1);
    assert_eq!(before_free.live_requested_bytes, 48);
    assert_eq!(before_free.retained_bytes, 48);
    assert_eq!(
        ledger
            .snapshot_for_owner(owner)
            .unwrap()
            .live_requested_bytes,
        48
    );

    let worker_ledger = Arc::clone(&ledger);
    thread::spawn(move || {
        let pointer = std::ptr::NonNull::new(address as *mut u8)
            .expect("allocated pointer address is non-null");
        let free_scope = Scope::new(Owner::dependency(99), Lifetime::Temporary, false);
        with_scope(free_scope, || {
            worker_ledger.deallocate_for_test(pointer, allocation_layout);
        });
    })
    .join()
    .expect("free worker should finish");

    let after_free = ledger.snapshot().expect("snapshot should remain valid");
    assert_eq!(after_free.live_allocations, 0);
    assert_eq!(after_free.live_requested_bytes, 0);
    assert_eq!(after_free.deallocation_events, 1);
    assert_eq!(after_free.deallocated_bytes, 48);
}

#[test]
fn scoped_and_unscoped_allocations_keep_owner_and_lifetime_attribution() {
    let ledger = AllocationLedger::<8>::new();
    let runtime_owner = Owner::runtime(5);
    let dependency_owner = Owner::dependency(17);
    let runtime_layout = layout(21);
    let dependency_layout = layout(13);

    let runtime_pointer = with_scope(Scope::new(runtime_owner, Lifetime::Retained, false), || {
        ledger.allocate_for_test(runtime_layout)
    })
    .unwrap();
    let dependency_pointer = with_scope(
        Scope::new(dependency_owner, Lifetime::Temporary, false),
        || ledger.allocate_zeroed_for_test(dependency_layout),
    )
    .unwrap();
    let unscoped_pointer = ledger
        .allocate_for_test(layout(7))
        .expect("unscoped allocation must still be recorded");

    let snapshot = ledger.snapshot().expect("snapshot should be valid");
    assert_eq!(snapshot.live_allocations, 3);
    assert_eq!(snapshot.live_requested_bytes, 41);
    assert_eq!(snapshot.runtime_bytes, 21);
    assert_eq!(snapshot.dependency_bytes, 20);
    assert_eq!(snapshot.retained_bytes, 21);
    assert_eq!(snapshot.temporary_bytes, 13);
    assert_eq!(snapshot.unspecified_lifetime_bytes, 7);

    let unknown = ledger
        .snapshot_for_owner(Owner::UNKNOWN_DEPENDENCY)
        .unwrap();
    assert_eq!(unknown.live_allocations, 1);
    assert_eq!(unknown.live_requested_bytes, 7);
    assert_eq!(unknown.unspecified_lifetime_bytes, 7);
    assert_eq!(
        ledger
            .snapshot_for_owner(dependency_owner)
            .unwrap()
            .temporary_bytes,
        13
    );

    ledger.deallocate_for_test(runtime_pointer, runtime_layout);
    ledger.deallocate_for_test(dependency_pointer, dependency_layout);
    ledger.deallocate_for_test(unscoped_pointer, layout(7));
    assert_eq!(
        ledger
            .snapshot()
            .expect("all test allocations should be released")
            .live_requested_bytes,
        0
    );
}

#[test]
fn shared_backing_is_counted_once_by_pointer_identity() {
    let ledger = AllocationLedger::<8>::new();
    let owner = Owner::runtime(31);
    let allocation_layout = layout(64);
    let scope = Scope::new(owner, Lifetime::Retained, true);
    let pointer = with_scope(scope, || ledger.allocate_for_test(allocation_layout)).unwrap();
    // Two logical handles alias the same pointer identity. The ledger does not
    // infer or count alias references; shared bytes are a marker on one record.
    let alias = pointer;
    assert_eq!(pointer, alias);

    let snapshot = ledger.snapshot().unwrap();
    assert_eq!(snapshot.live_allocations, 1);
    assert_eq!(snapshot.live_requested_bytes, 64);
    assert_eq!(snapshot.shared_bytes, 64);
    assert_eq!(ledger.snapshot_for_owner(owner).unwrap().shared_bytes, 64);

    ledger.deallocate_for_test(pointer, allocation_layout);
    assert_eq!(ledger.snapshot().unwrap().live_requested_bytes, 0);
}

#[test]
fn transfer_reclassification_and_shared_marking_update_live_and_peak_totals() {
    let ledger = AllocationLedger::<8>::new();
    let initial_owner = Owner::runtime(10);
    let dependency_owner = Owner::dependency(20);
    let final_owner = Owner::runtime(30);
    let allocation_layout = Layout::from_size_align(80, 16).unwrap();
    let pointer = with_scope(
        Scope::new(initial_owner, Lifetime::Temporary, false),
        || ledger.allocate_for_test(allocation_layout),
    )
    .unwrap();

    ledger
        .transfer(pointer, dependency_owner, Lifetime::Retained)
        .unwrap();
    let transferred = ledger.snapshot().unwrap();
    assert_eq!(transferred.runtime_bytes, 0);
    assert_eq!(transferred.dependency_bytes, 80);
    assert_eq!(transferred.temporary_bytes, 0);
    assert_eq!(transferred.retained_bytes, 80);

    ledger.mark_shared(pointer).unwrap();
    assert_eq!(ledger.snapshot().unwrap().shared_bytes, 80);
    ledger
        .reclassify(pointer, Scope::new(final_owner, Lifetime::Temporary, true))
        .unwrap();

    let reclassified = ledger.snapshot().unwrap();
    assert_eq!(reclassified.live_allocations, 1);
    assert_eq!(reclassified.live_requested_bytes, 80);
    assert_eq!(reclassified.runtime_bytes, 80);
    assert_eq!(reclassified.dependency_bytes, 0);
    assert_eq!(reclassified.temporary_bytes, 80);
    assert_eq!(reclassified.retained_bytes, 0);
    assert_eq!(reclassified.shared_bytes, 80);
    assert_eq!(reclassified.peak_runtime_bytes, 80);
    assert_eq!(reclassified.peak_dependency_bytes, 80);
    assert_eq!(reclassified.peak_retained_bytes, 80);
    assert_eq!(reclassified.peak_temporary_bytes, 80);
    assert_eq!(reclassified.peak_shared_bytes, 80);
    assert_eq!(
        ledger
            .snapshot_for_owner(dependency_owner)
            .unwrap()
            .peak_retained_bytes,
        80
    );
    assert_eq!(
        ledger
            .snapshot_for_owner(final_owner)
            .unwrap()
            .peak_shared_bytes,
        80
    );

    ledger.deallocate_for_test(pointer, allocation_layout);
    let freed = ledger.snapshot().unwrap();
    assert_eq!(freed.live_requested_bytes, 0);
    assert_eq!(freed.peak_shared_bytes, 80);
}

#[test]
fn capacity_overflow_permanently_poison_snapshots_and_future_allocations() {
    let ledger = AllocationLedger::<1>::new();
    let first_layout = layout(16);
    let first = ledger
        .allocate_for_test(first_layout)
        .expect("first live identity fits");
    let second = ledger.allocate_for_test(layout(24));
    assert!(second.is_none(), "overflow allocation must fail closed");
    assert_eq!(ledger.snapshot(), Err(LedgerError::CapacityExceeded));
    assert!(ledger.allocate_for_test(layout(8)).is_none());

    ledger.deallocate_for_test(first, first_layout);
    assert_eq!(ledger.snapshot(), Err(LedgerError::CapacityExceeded));
}

#[test]
fn missing_allocation_identity_permanently_poison_snapshots() {
    let ledger = AllocationLedger::<4>::new();
    let allocation_layout = layout(12);
    let tracked = ledger
        .allocate_for_test(allocation_layout)
        .expect("ledger should allocate the control block");
    assert!(ledger.forget_identity_for_test(tracked));
    // The pointer originated from this GlobalAlloc; only its test ledger record
    // was removed, so this exercises the missing-identity dealloc path without
    // violating GlobalAlloc's allocation/deallocation pairing contract.
    ledger.deallocate_for_test(tracked, allocation_layout);

    assert_eq!(ledger.snapshot(), Err(LedgerError::InconsistentIdentity));
    assert!(ledger.allocate_for_test(layout(8)).is_none());
    assert_eq!(ledger.snapshot(), Err(LedgerError::InconsistentIdentity));
}

#[test]
fn reclassifying_or_marking_an_unknown_pointer_poisons_the_ledger() {
    let reclassify_ledger = AllocationLedger::<4>::new();
    let allocation_layout = layout(16);
    let untracked = reclassify_ledger
        .allocate_untracked_for_test(allocation_layout)
        .expect("System should allocate the control block");
    assert_eq!(
        reclassify_ledger.reclassify(
            untracked,
            Scope::new(Owner::runtime(1), Lifetime::Retained, false),
        ),
        Err(LedgerError::InconsistentIdentity)
    );
    assert_eq!(
        reclassify_ledger.snapshot(),
        Err(LedgerError::InconsistentIdentity)
    );
    reclassify_ledger.deallocate_untracked_for_test(untracked, allocation_layout);

    let shared_ledger = AllocationLedger::<4>::new();
    let untracked = shared_ledger
        .allocate_untracked_for_test(allocation_layout)
        .expect("System should allocate the control block");
    assert_eq!(
        shared_ledger.mark_shared(untracked),
        Err(LedgerError::InconsistentIdentity)
    );
    assert_eq!(
        shared_ledger.snapshot(),
        Err(LedgerError::InconsistentIdentity)
    );
    shared_ledger.deallocate_untracked_for_test(untracked, allocation_layout);
}

#[test]
fn alignment_mismatch_is_detected_before_system_deallocation() {
    let ledger = AllocationLedger::<4>::new();
    let allocation_layout = Layout::from_size_align(64, 16).unwrap();
    let wrong_alignment = Layout::from_size_align(64, 8).unwrap();
    let pointer = ledger.allocate_for_test(allocation_layout).unwrap();

    assert_eq!(
        ledger.validate_layout_for_test(pointer, wrong_alignment),
        Err(LedgerError::LayoutMismatch)
    );
    assert_eq!(ledger.snapshot(), Err(LedgerError::LayoutMismatch));
    // The mismatch path frees by the stored original Layout instead of
    // forwarding this incorrect alignment to System.
    ledger.deallocate_with_layout_for_test(pointer, wrong_alignment);

    let size_ledger = AllocationLedger::<4>::new();
    let size_allocation_layout = Layout::from_size_align(64, 16).unwrap();
    let wrong_size = Layout::from_size_align(32, 16).unwrap();
    let pointer = size_ledger
        .allocate_for_test(size_allocation_layout)
        .unwrap();
    size_ledger.deallocate_with_layout_for_test(pointer, wrong_size);
    assert_eq!(size_ledger.snapshot(), Err(LedgerError::LayoutMismatch));
}

#[test]
fn concurrent_allocators_preserve_live_totals_and_event_counts() {
    const THREADS: usize = 8;
    const ITERATIONS: usize = 500;
    let ledger = Arc::new(AllocationLedger::<64>::new());
    let mut workers = Vec::with_capacity(THREADS);

    for worker_id in 0..THREADS {
        let ledger = Arc::clone(&ledger);
        workers.push(thread::spawn(move || {
            let scope = Scope::new(
                Owner::runtime(worker_id as u32 + 1),
                Lifetime::Temporary,
                false,
            );
            let allocation_layout = layout(17 + worker_id);
            for _ in 0..ITERATIONS {
                let pointer = with_scope(scope, || ledger.allocate_for_test(allocation_layout))
                    .expect("concurrent live set is within fixed capacity");
                ledger.deallocate_for_test(pointer, allocation_layout);
            }
        }));
    }

    for worker in workers {
        worker.join().expect("allocator worker should finish");
    }

    let snapshot = ledger
        .snapshot()
        .expect("concurrent writes stay consistent");
    assert_eq!(snapshot.live_allocations, 0);
    assert_eq!(snapshot.live_requested_bytes, 0);
    assert_eq!(snapshot.allocation_events, (THREADS * ITERATIONS) as u64);
    assert_eq!(snapshot.deallocation_events, (THREADS * ITERATIONS) as u64);
}

struct PollRecorder {
    observed: Arc<Mutex<Vec<Scope>>>,
    dropped: Arc<Mutex<Vec<Scope>>>,
    remaining_polls: u8,
}

impl Future for PollRecorder {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.observed
            .lock()
            .expect("test observation lock is healthy")
            .push(current_scope());
        if this.remaining_polls == 0 {
            Poll::Ready(())
        } else {
            this.remaining_polls -= 1;
            Poll::Pending
        }
    }
}

impl Drop for PollRecorder {
    fn drop(&mut self) {
        self.dropped
            .lock()
            .expect("test drop observation lock is healthy")
            .push(current_scope());
    }
}

#[test]
fn owner_future_reapplies_scope_after_task_migrates_threads() {
    let scope = Scope::new(Owner::runtime(77), Lifetime::Retained, false);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let dropped = Arc::new(Mutex::new(Vec::new()));
    let future = OwnerFuture::from_factory(scope, || {
        assert_eq!(current_scope(), scope);
        PollRecorder {
            observed: Arc::clone(&observed),
            dropped: Arc::clone(&dropped),
            remaining_polls: 1,
        }
    });
    let (send, receive) = mpsc::channel();
    let first_thread = thread::spawn(move || {
        let mut future = Box::pin(future);
        let mut context = Context::from_waker(Waker::noop());
        assert_eq!(future.as_mut().poll(&mut context), Poll::Pending);
        assert_eq!(current_scope(), Scope::unknown_dependency());
        send.send(future)
            .expect("future should move to another worker");
    });
    first_thread
        .join()
        .expect("first poll thread should finish");

    let mut migrated_future = receive.recv().expect("migrated future should arrive");
    let mut context = Context::from_waker(Waker::noop());
    assert_eq!(migrated_future.as_mut().poll(&mut context), Poll::Ready(()));
    assert_eq!(current_scope(), Scope::unknown_dependency());
    assert_eq!(
        *dropped
            .lock()
            .expect("test drop observation lock is healthy"),
        vec![scope]
    );
    let poll_after_ready = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        migrated_future.as_mut().poll(&mut context)
    }));
    assert!(poll_after_ready.is_err());
    assert_eq!(current_scope(), Scope::unknown_dependency());
    drop(migrated_future);

    assert_eq!(
        *observed.lock().expect("test observation lock is healthy"),
        vec![scope, scope]
    );
}
