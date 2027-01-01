//! Bounded, fixture-local event recorder, payload store, fork witness, and export writer.
//!
//! Lock discipline:
//! - Charge ledger mutex may precede the recorder lock; never the reverse.
//! - Version ledger mutex may precede the recorder lock; never the reverse.
//! - Charge and version ledger mutexes are never held together.
//! - Gates never hold the recorder, budget, or version-ledger lock.
//! - `InMemory::put_opts` and single-key delete are polled synchronously **exactly once**
//!   under the recorder lock; unexpected `Pending` is recorded as `Unknown` and halts work.
use super::meter::StoreRecorder;
use crate::native::recovery_dispatch::{BudgetPoolObs, Witness};
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, PutResult, Result as StoreResult,
    memory::InMemory, path::Path,
};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    future::Future,
    path::Path as FsPath,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(super) const ARCHIVE_SCHEMA_VERSION: u32 = 1;
pub(super) const MAX_EVENTS: usize = 100_000;
pub(super) const MAX_TRACE_BYTES: usize = 64 << 20;

/// Conservative per-event byte reservation before emitting a line.
const RESERVE_EVENT_BYTES: usize = 2_048;
/// Cleanup events reserved so bounded teardown can always be recorded.
const RESERVE_CLEANUP_EVENTS: usize = 64;
const RESERVE_CLEANUP_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum PutModeRecord {
    Overwrite,
    Create,
    Update {
        e_tag: Option<String>,
        version: Option<String>,
    },
}

impl PutModeRecord {
    pub(super) fn from_mode(mode: &PutMode) -> Self {
        match mode {
            PutMode::Overwrite => Self::Overwrite,
            PutMode::Create => Self::Create,
            PutMode::Update(v) => Self::Update {
                e_tag: v.e_tag.clone(),
                version: v.version.clone(),
            },
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct ObjectEntry {
    pub size: u64,
    pub payload_hash: String,
    pub e_tag: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(in crate::native) enum EventKind {
    PutAttempt {
        attempt_id: u64,
        path: String,
        bytes: u64,
        mode: PutModeRecord,
        payload_hash: String,
    },
    PutPrecheckRefusal {
        attempt_id: u64,
        path: String,
        bytes: u64,
        reason: String,
    },
    PutChargeDecision {
        attempt_id: u64,
        control: bool,
        path: String,
        bytes: u64,
        accepted: bool,
        already_denied: bool,
        before: BudgetPoolObs,
        after: BudgetPoolObs,
    },
    PutForward {
        attempt_id: u64,
        path: String,
        bytes: u64,
    },
    GateArrival {
        gate: String,
        attempt_id: u64,
        path: String,
        payload_hash: String,
    },
    GateRelease {
        gate: String,
        attempt_id: u64,
        path: String,
        released: bool,
        waited_us: u64,
        timed_out: bool,
    },
    PutEffect {
        attempt_id: Option<u64>,
        path: String,
        bytes: u64,
        mode: PutModeRecord,
        payload_hash: String,
        ok: bool,
        error_class: Option<String>,
        returned_e_tag: Option<String>,
        previous_size: Option<u64>,
        branch_mutation_gen: u64,
        wall_ms_before: u64,
        wall_ms_after: u64,
    },
    PutConfirm {
        attempt_id: u64,
        budget_id: usize,
        control: bool,
        bytes: u64,
        before_objects: u64,
        before_bytes: u64,
        after_objects: u64,
        after_bytes: u64,
        denied: bool,
    },
    PutTerminal {
        attempt_id: u64,
        ok: bool,
        error_class: Option<String>,
    },
    PutSuppressed {
        attempt_id: u64,
        path: String,
        reason: String,
    },
    ReadListDenial {
        op: String,
        path: Option<String>,
        reason: String,
    },
    DeleteAdmission {
        path: String,
        allowed: bool,
        reason: Option<String>,
    },
    DeleteEffect {
        path: String,
        ok: bool,
        removed_size: Option<u64>,
        error_class: Option<String>,
        branch_mutation_gen: u64,
    },
    VersionReserved {
        before: usize,
        delta: usize,
        after: usize,
        accepted: bool,
        error: Option<String>,
    },
    VersionSubmitted {
        expected_seq: Option<u64>,
    },
    VersionHandle {
        expected_seq: Option<u64>,
        handle_seq: Option<u64>,
        error: Option<String>,
    },
    VersionDurable {
        seq: u64,
        error: Option<String>,
    },
    VersionCallerOutcome {
        seq: u64,
        ok: bool,
        error: Option<String>,
    },
    Fork {
        parent_branch: u64,
        child_branch: u64,
        prefix_ordinal: u64,
        object_count: usize,
        total_bytes: u64,
        inventory_hash: String,
    },
    ColdReset {
        predecessor_epoch: u64,
        new_epoch: u64,
        baseline_e0: usize,
        r0: usize,
        retired_from_a: usize,
        closed_unbound_b: usize,
        cut: u64,
    },
    MeasuredEnd {
        label: String,
        revision: Option<u64>,
        cut: Option<u64>,
        job_id: Option<String>,
        remaining_balance: Option<usize>,
        branch_mutation_gen: u64,
        object_count: usize,
        total_bytes: u64,
        inventory_hash: String,
    },
    BudgetSnapshot {
        phase: String,
        work: BudgetPoolObs,
        control: BudgetPoolObs,
    },
    CleanupNote {
        step: String,
        ok: bool,
        detail: Option<String>,
    },
    Sealed {
        outcome: String,
        final_ordinal: u64,
        remaining_balance: Option<usize>,
        inventory_hash: String,
        object_count: usize,
        total_bytes: u64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::native) struct TraceEvent {
    pub ordinal: u64,
    pub history: String,
    pub branch: u64,
    pub turn: Option<u64>,
    pub elapsed_us: u64,
    pub wall_ms: u64,
    pub event: EventKind,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::native) struct BranchState {
    pub inventory: BTreeMap<String, ObjectEntry>,
    pub total_bytes: u64,
    pub mutation_gen: u64,
    pub peak_objects: usize,
    pub peak_bytes: u64,
    pub open_attempts: Vec<u64>,
}

type GatePredicate = dyn Fn(&str, &[u8], &PutMode) -> bool + Send + Sync;

/// One-shot deadline-bound async gate matching candidate PUTs outside the recorder lock.
struct OneShotGate {
    name: String,
    predicate: Arc<GatePredicate>,
    state: Mutex<GateState>,
    arrived_notify: tokio::sync::Notify,
    released_notify: tokio::sync::Notify,
}

impl std::fmt::Debug for OneShotGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneShotGate")
            .field("name", &self.name)
            .field("state", &self.state)
            .finish()
    }
}

#[derive(Debug, Default)]
struct GateState {
    armed: bool,
    arrived: bool,
    released: bool,
    attempt_id: Option<u64>,
    path: Option<String>,
    payload_hash: Option<String>,
}

#[derive(Clone, Debug)]
pub(in crate::native) struct GateHandle {
    gate: Arc<OneShotGate>,
}

impl GateHandle {
    pub(in crate::native) async fn wait_arrival(
        &self,
        timeout: Duration,
    ) -> Option<(u64, String, String)> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.gate.arrived_notify.notified();
            {
                let st = self.gate.state.lock().unwrap();
                if st.arrived {
                    return Some((
                        st.attempt_id.unwrap(),
                        st.path.clone().unwrap(),
                        st.payload_hash.clone().unwrap(),
                    ));
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return None;
            }
        }
    }

    pub(in crate::native) fn release(&self) {
        let mut st = self.gate.state.lock().unwrap();
        st.released = true;
        drop(st);
        self.gate.released_notify.notify_waiters();
    }
}

#[derive(Debug)]
struct Inner {
    history: String,
    start: Instant,
    next_ordinal: u64,
    next_attempt_id: u64,
    current_turn: Option<u64>,
    events: Vec<TraceEvent>,
    trace_bytes: usize,
    payloads: BTreeMap<String, Vec<u8>>,
    payload_bytes: usize,
    branches: BTreeMap<u64, BranchState>,
    gates: Vec<Arc<OneShotGate>>,
    after_gates: Vec<Arc<OneShotGate>>,
    after_debit_abort: Option<usize>,
    peak_events: usize,
    peak_trace_bytes: usize,
    halted: Option<String>,
    in_cleanup: bool,
}

#[derive(Clone, Debug)]
pub(in crate::native) struct Recorder {
    inner: Arc<Mutex<Inner>>,
    /// Active branch for witness callbacks (H0/H1 have only branch 0; H2b forks to branch 1).
    witness_branch: u64,
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    let d = digest(&SHA256, bytes);
    let mut out = String::with_capacity(64);
    for b in d.as_ref() {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub(super) fn inventory_hash(inv: &BTreeMap<String, ObjectEntry>) -> String {
    let mut buf = Vec::new();
    for (k, v) in inv {
        buf.extend_from_slice(k.as_bytes());
        buf.push(0);
        buf.extend_from_slice(&v.size.to_le_bytes());
        buf.extend_from_slice(v.payload_hash.as_bytes());
        if let Some(et) = &v.e_tag {
            buf.push(1);
            buf.extend_from_slice(et.as_bytes());
        }
        buf.push(b'\n');
    }
    sha256_hex(&buf)
}

pub(super) fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn poll_once_sync<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    fut.poll(&mut cx)
}

fn error_class(err: &object_store::Error) -> &'static str {
    match err {
        object_store::Error::AlreadyExists { .. } => "AlreadyExists",
        object_store::Error::Precondition { .. } => "Precondition",
        object_store::Error::NotFound { .. } => "NotFound",
        object_store::Error::NotSupported { .. } => "NotSupported",
        _ => "Other",
    }
}

impl Inner {
    fn can_reserve(&self, extra_events: usize, extra_bytes: usize) -> bool {
        let (max_e, max_b) = if self.in_cleanup {
            (MAX_EVENTS, MAX_TRACE_BYTES)
        } else {
            (
                MAX_EVENTS.saturating_sub(RESERVE_CLEANUP_EVENTS),
                MAX_TRACE_BYTES.saturating_sub(RESERVE_CLEANUP_BYTES),
            )
        };
        self.events.len().saturating_add(extra_events) <= max_e
            && self
                .trace_bytes
                .saturating_add(self.payload_bytes)
                .saturating_add(extra_bytes)
                <= max_b
    }

    fn store_payload(&mut self, bytes: &[u8]) -> Option<String> {
        let hash = sha256_hex(bytes);
        if !self.payloads.contains_key(&hash) {
            if !self.can_reserve(1, bytes.len() + RESERVE_EVENT_BYTES) {
                self.halted = Some("recorder payload capacity exhausted".to_owned());
                return None;
            }
            self.payload_bytes += bytes.len();
            self.payloads.insert(hash.clone(), bytes.to_vec());
        }
        Some(hash)
    }

    fn push_event(&mut self, branch: u64, event: EventKind) -> Option<u64> {
        let ordinal = self.next_ordinal;
        let rec = TraceEvent {
            ordinal,
            history: self.history.clone(),
            branch,
            turn: self.current_turn,
            elapsed_us: u64::try_from(self.start.elapsed().as_micros()).unwrap_or(u64::MAX),
            wall_ms: wall_ms(),
            event,
        };
        let encoded_len = serde_json::to_string(&rec)
            .map(|s| s.len() + 1)
            .unwrap_or(usize::MAX);
        if !self.can_reserve(1, encoded_len) {
            self.halted = Some("recorder event/byte capacity exhausted".to_owned());
            return None;
        }
        self.next_ordinal = self.next_ordinal.checked_add(1)?;
        self.trace_bytes += encoded_len;
        self.events.push(rec);
        self.peak_events = self.peak_events.max(self.events.len());
        self.peak_trace_bytes = self
            .peak_trace_bytes
            .max(self.trace_bytes + self.payload_bytes);
        Some(ordinal)
    }

    fn branch_mut(&mut self, branch_id: u64) -> &mut BranchState {
        self.branches.entry(branch_id).or_default()
    }
}

impl Recorder {
    pub(in crate::native) fn new(history: impl Into<String>) -> Self {
        let mut branches = BTreeMap::new();
        branches.insert(0, BranchState::default());
        Self {
            inner: Arc::new(Mutex::new(Inner {
                history: history.into(),
                start: Instant::now(),
                next_ordinal: 1,
                next_attempt_id: 1,
                current_turn: None,
                events: Vec::new(),
                trace_bytes: 0,
                payloads: BTreeMap::new(),
                payload_bytes: 0,
                branches,
                gates: Vec::new(),
                after_gates: Vec::new(),
                after_debit_abort: None,
                peak_events: 0,
                peak_trace_bytes: 0,
                halted: None,
                in_cleanup: false,
            })),
            witness_branch: 0,
        }
    }

    pub(in crate::native) fn for_branch(&self, branch: u64) -> Self {
        Self {
            inner: self.inner.clone(),
            witness_branch: branch,
        }
    }

    pub(super) fn set_turn(&self, turn: Option<u64>) {
        self.inner.lock().unwrap().current_turn = turn;
    }

    pub(super) fn enter_cleanup(&self) {
        self.inner.lock().unwrap().in_cleanup = true;
    }

    pub(super) fn halted(&self) -> Option<String> {
        self.inner.lock().unwrap().halted.clone()
    }

    pub(in crate::native) fn arm_gate(
        &self,
        name: impl Into<String>,
        predicate: impl Fn(&str, &[u8], &PutMode) -> bool + Send + Sync + 'static,
    ) -> GateHandle {
        let gate = Arc::new(OneShotGate {
            name: name.into(),
            predicate: Arc::new(predicate),
            state: Mutex::new(GateState {
                armed: true,
                ..Default::default()
            }),
            arrived_notify: tokio::sync::Notify::new(),
            released_notify: tokio::sync::Notify::new(),
        });
        self.inner.lock().unwrap().gates.push(gate.clone());
        GateHandle { gate }
    }

    pub(in crate::native) fn arm_after_put_gate(
        &self,
        name: impl Into<String>,
        predicate: impl Fn(&str, &[u8], &PutMode) -> bool + Send + Sync + 'static,
    ) -> GateHandle {
        let gate = Arc::new(OneShotGate {
            name: name.into(),
            predicate: Arc::new(predicate),
            state: Mutex::new(GateState {
                armed: true,
                ..Default::default()
            }),
            arrived_notify: tokio::sync::Notify::new(),
            released_notify: tokio::sync::Notify::new(),
        });
        self.inner.lock().unwrap().after_gates.push(gate.clone());
        GateHandle { gate }
    }

    pub(in crate::native) fn arm_after_debit_abort(&self, expected_delta: usize) {
        self.inner.lock().unwrap().after_debit_abort = Some(expected_delta);
    }

    pub(in crate::native) fn release_all_gates(&self) {
        let (gates, after_gates) = {
            let inner = self.inner.lock().unwrap();
            (inner.gates.clone(), inner.after_gates.clone())
        };
        for g in gates.into_iter().chain(after_gates) {
            let mut st = g.state.lock().unwrap();
            st.released = true;
            drop(st);
            g.released_notify.notify_waiters();
        }
    }

    pub(super) fn record_budget_snapshot(
        &self,
        phase: &str,
        work: BudgetPoolObs,
        control: BudgetPoolObs,
    ) -> Option<u64> {
        self.inner.lock().unwrap().push_event(
            self.witness_branch,
            EventKind::BudgetSnapshot {
                phase: phase.to_owned(),
                work,
                control,
            },
        )
    }

    pub(super) fn record_measured_end(
        &self,
        branch: u64,
        label: &str,
        revision: Option<u64>,
        cut: Option<u64>,
        job_id: Option<String>,
        remaining_balance: Option<usize>,
    ) -> Option<u64> {
        let mut inner = self.inner.lock().unwrap();
        let b = inner.branches.get(&branch)?.clone();
        let hash = inventory_hash(&b.inventory);
        inner.push_event(
            branch,
            EventKind::MeasuredEnd {
                label: label.to_owned(),
                revision,
                cut,
                job_id,
                remaining_balance,
                branch_mutation_gen: b.mutation_gen,
                object_count: b.inventory.len(),
                total_bytes: b.total_bytes,
                inventory_hash: hash,
            },
        )
    }

    pub(super) fn record_cleanup_note(&self, step: &str, ok: bool, detail: Option<String>) {
        let mut inner = self.inner.lock().unwrap();
        inner.in_cleanup = true;
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::CleanupNote {
                step: step.to_owned(),
                ok,
                detail,
            },
        );
    }

    pub(in crate::native) fn record_put_suppressed(
        &self,
        branch: u64,
        attempt_id: u64,
        path: &str,
        reason: &str,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let b = inner.branch_mut(branch);
        b.open_attempts.retain(|id| *id != attempt_id);
        let _ = inner.push_event(
            branch,
            EventKind::PutSuppressed {
                attempt_id,
                path: path.to_owned(),
                reason: reason.to_owned(),
            },
        );
    }

    pub(in crate::native) fn record_cold_reset(
        &self,
        branch: u64,
        predecessor_epoch: u64,
        new_epoch: u64,
        baseline_e0: usize,
        r0: usize,
        retired_from_a: usize,
        closed_unbound_b: usize,
        cut: u64,
    ) -> Option<u64> {
        self.inner.lock().unwrap().push_event(
            branch,
            EventKind::ColdReset {
                predecessor_epoch,
                new_epoch,
                baseline_e0,
                r0,
                retired_from_a,
                closed_unbound_b,
                cut,
            },
        )
    }

    /// Atomic `InMemory::fork()` under the recorder lock for interrupted cuts (L1-L3, C4a/C4b)
    /// where the parent branch may have a held/suppressed/unconfirmed attempt at the fork point.
    ///
    /// Copies the parent's `InMemory` storage and initializes a distinct child `BranchState`
    /// with no inherited open attempts and no shared mutable maps.
    pub(in crate::native) fn fork_branch_at_cut(
        &self,
        parent: &InMemory,
        parent_branch: u64,
        child_branch: u64,
    ) -> Result<(Arc<InMemory>, u64), String> {
        let mut inner = self.inner.lock().unwrap();
        if inner.branches.contains_key(&child_branch) {
            return Err(format!("child branch {child_branch} already exists"));
        }
        let parent_state = inner
            .branches
            .get(&parent_branch)
            .ok_or_else(|| format!("missing parent branch {parent_branch}"))?
            .clone();
        let child_store = Arc::new(parent.fork());
        let inv_hash = inventory_hash(&parent_state.inventory);
        let child_state = BranchState {
            inventory: parent_state.inventory.clone(),
            total_bytes: parent_state.total_bytes,
            mutation_gen: 0,
            peak_objects: parent_state.inventory.len(),
            peak_bytes: parent_state.total_bytes,
            open_attempts: Vec::new(),
        };
        inner.branches.insert(child_branch, child_state);
        let prefix_ordinal = inner.next_ordinal.saturating_sub(1);
        let prefix_ordinal = inner
            .push_event(
                parent_branch,
                EventKind::Fork {
                    parent_branch,
                    child_branch,
                    prefix_ordinal,
                    object_count: parent_state.inventory.len(),
                    total_bytes: parent_state.total_bytes,
                    inventory_hash: inv_hash,
                },
            )
            .ok_or_else(|| "failed recording interrupted Fork event".to_owned())?;
        Ok((child_store, prefix_ordinal))
    }

    pub(in crate::native) fn seal(
        &self,
        branch: u64,
        outcome: &str,
        remaining_balance: Option<usize>,
    ) -> Option<u64> {
        let mut inner = self.inner.lock().unwrap();
        inner.in_cleanup = true;
        let b = inner.branches.get(&branch)?.clone();
        let final_ordinal = inner.next_ordinal;
        let hash = inventory_hash(&b.inventory);
        inner.push_event(
            branch,
            EventKind::Sealed {
                outcome: outcome.to_owned(),
                final_ordinal,
                remaining_balance,
                inventory_hash: hash,
                object_count: b.inventory.len(),
                total_bytes: b.total_bytes,
            },
        )
    }

    /// Atomic `InMemory::fork()` under the recorder lock.
    ///
    /// Copies the parent's `InMemory` storage and initializes a distinct child `BranchState`
    /// with no inherited open attempts and no shared mutable maps.
    pub(super) fn fork_branch(
        &self,
        parent: &InMemory,
        parent_branch: u64,
        child_branch: u64,
    ) -> Result<(Arc<InMemory>, u64), String> {
        let mut inner = self.inner.lock().unwrap();
        if inner.branches.contains_key(&child_branch) {
            return Err(format!("child branch {child_branch} already exists"));
        }
        let parent_state = inner
            .branches
            .get(&parent_branch)
            .ok_or_else(|| format!("missing parent branch {parent_branch}"))?
            .clone();
        if !parent_state.open_attempts.is_empty() {
            return Err(format!(
                "cannot fork parent branch {parent_branch} with open attempts: {:?}",
                parent_state.open_attempts
            ));
        }
        let child_store = Arc::new(parent.fork());
        let inv_hash = inventory_hash(&parent_state.inventory);
        let child_state = BranchState {
            inventory: parent_state.inventory.clone(),
            total_bytes: parent_state.total_bytes,
            mutation_gen: 0,
            peak_objects: parent_state.inventory.len(),
            peak_bytes: parent_state.total_bytes,
            open_attempts: Vec::new(),
        };
        inner.branches.insert(child_branch, child_state);
        let prefix_ordinal = inner.next_ordinal.saturating_sub(1);
        let prefix_ordinal = inner
            .push_event(
                parent_branch,
                EventKind::Fork {
                    parent_branch,
                    child_branch,
                    prefix_ordinal,
                    object_count: parent_state.inventory.len(),
                    total_bytes: parent_state.total_bytes,
                    inventory_hash: inv_hash,
                },
            )
            .ok_or_else(|| "recorder capacity exhausted at fork".to_owned())?;
        Ok((child_store, prefix_ordinal))
    }

    pub(in crate::native) fn snapshot_events(&self) -> Vec<TraceEvent> {
        self.inner.lock().unwrap().events.clone()
    }

    pub(super) fn snapshot_payloads(&self) -> BTreeMap<String, Vec<u8>> {
        self.inner.lock().unwrap().payloads.clone()
    }

    pub(in crate::native) fn branch_snapshot(&self, branch: u64) -> Option<BranchState> {
        self.inner.lock().unwrap().branches.get(&branch).cloned()
    }

    pub(super) fn peaks(&self) -> (usize, usize, BTreeMap<u64, (usize, u64)>) {
        let inner = self.inner.lock().unwrap();
        let branch_peaks = inner
            .branches
            .iter()
            .map(|(k, v)| (*k, (v.peak_objects, v.peak_bytes)))
            .collect();
        (inner.peak_events, inner.peak_trace_bytes, branch_peaks)
    }

    /// Export a versioned, checksummed archive for this history to `dir`.
    pub(in crate::native) fn export_archive(
        &self,
        dir: &FsPath,
        extra_meta: serde_json::Value,
    ) -> Result<ArchiveManifest, String> {
        std::fs::create_dir_all(dir.join("payloads")).map_err(|e| e.to_string())?;
        let inner = self.inner.lock().unwrap();
        let mut events_buf = Vec::new();
        for ev in &inner.events {
            let line = serde_json::to_string(ev).map_err(|e| e.to_string())?;
            events_buf.extend_from_slice(line.as_bytes());
            events_buf.push(b'\n');
        }
        let events_sha256 = sha256_hex(&events_buf);
        std::fs::write(dir.join("events.jsonl"), &events_buf).map_err(|e| e.to_string())?;

        let mut payload_hashes = BTreeMap::new();
        for (hash, bytes) in &inner.payloads {
            let check = sha256_hex(bytes);
            if &check != hash {
                return Err(format!("payload hash mismatch for {hash}"));
            }
            std::fs::write(dir.join("payloads").join(format!("{hash}.bin")), bytes)
                .map_err(|e| e.to_string())?;
            payload_hashes.insert(hash.clone(), bytes.len());
        }

        let manifest = ArchiveManifest {
            schema_version: ARCHIVE_SCHEMA_VERSION,
            history: inner.history.clone(),
            event_count: inner.events.len(),
            events_sha256,
            payload_count: payload_hashes.len(),
            payload_sizes: payload_hashes,
            peak_events: inner.peak_events,
            peak_trace_bytes: inner.peak_trace_bytes,
            branch_peaks: inner
                .branches
                .iter()
                .map(|(k, v)| (*k, (v.peak_objects, v.peak_bytes)))
                .collect(),
            halted: inner.halted.clone(),
            meta: extra_meta,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|e| e.to_string())?;
        std::fs::write(dir.join("manifest.json"), &manifest_bytes).map_err(|e| e.to_string())?;
        Ok(manifest)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::native) struct ArchiveManifest {
    pub schema_version: u32,
    pub history: String,
    pub event_count: usize,
    pub events_sha256: String,
    pub payload_count: usize,
    pub payload_sizes: BTreeMap<String, usize>,
    pub peak_events: usize,
    pub peak_trace_bytes: usize,
    pub branch_peaks: BTreeMap<u64, (usize, u64)>,
    pub halted: Option<String>,
    pub meta: serde_json::Value,
}

impl Witness for Recorder {
    fn begin_put_attempt(
        &self,
        path: &str,
        bytes: u64,
        opts: &PutOptions,
        payload: &PutPayload,
    ) -> Option<u64> {
        let raw: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
        let mut inner = self.inner.lock().unwrap();
        let payload_hash = inner.store_payload(&raw)?;
        let attempt_id = inner.next_attempt_id;
        inner.next_attempt_id = inner.next_attempt_id.checked_add(1)?;
        let ord = inner.push_event(
            self.witness_branch,
            EventKind::PutAttempt {
                attempt_id,
                path: path.to_owned(),
                bytes,
                mode: PutModeRecord::from_mode(&opts.mode),
                payload_hash,
            },
        )?;
        let _ = ord;
        inner
            .branch_mut(self.witness_branch)
            .open_attempts
            .push(attempt_id);
        Some(attempt_id)
    }

    fn record_put_precheck_refusal(&self, attempt_id: u64, path: &str, bytes: u64, reason: &str) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::PutPrecheckRefusal {
                attempt_id,
                path: path.to_owned(),
                bytes,
                reason: reason.to_owned(),
            },
        );
    }

    fn record_put_charge_decision(
        &self,
        attempt_id: u64,
        control: bool,
        path: &str,
        bytes: u64,
        accepted: bool,
        already_denied: bool,
        before: BudgetPoolObs,
        after: BudgetPoolObs,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::PutChargeDecision {
                attempt_id,
                control,
                path: path.to_owned(),
                bytes,
                accepted,
                already_denied,
                before,
                after,
            },
        );
    }

    fn record_put_forward(&self, attempt_id: u64, path: &str, bytes: u64) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::PutForward {
                attempt_id,
                path: path.to_owned(),
                bytes,
            },
        );
    }

    fn record_put_confirm(
        &self,
        attempt_id: u64,
        budget_id: usize,
        control: bool,
        bytes: u64,
        before_objects: u64,
        before_bytes: u64,
        after_objects: u64,
        after_bytes: u64,
        denied: bool,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::PutConfirm {
                attempt_id,
                budget_id,
                control,
                bytes,
                before_objects,
                before_bytes,
                after_objects,
                after_bytes,
                denied,
            },
        );
    }

    fn record_put_terminal(&self, attempt_id: u64, ok: bool, error_class: Option<&str>) {
        let mut inner = self.inner.lock().unwrap();
        inner
            .branch_mut(self.witness_branch)
            .open_attempts
            .retain(|id| *id != attempt_id);
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::PutTerminal {
                attempt_id,
                ok,
                error_class: error_class.map(ToOwned::to_owned),
            },
        );
    }

    fn record_read_list_denial(&self, op: &str, path: Option<&str>, reason: &str) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::ReadListDenial {
                op: op.to_owned(),
                path: path.map(ToOwned::to_owned),
                reason: reason.to_owned(),
            },
        );
    }

    fn record_delete_admission(&self, path: &str, allowed: bool, reason: Option<&str>) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::DeleteAdmission {
                path: path.to_owned(),
                allowed,
                reason: reason.map(ToOwned::to_owned),
            },
        );
    }

    fn record_version_reserved(
        &self,
        before: usize,
        delta: usize,
        after: usize,
        accepted: bool,
        error: Option<&str>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::VersionReserved {
                before,
                delta,
                after,
                accepted,
                error: error.map(ToOwned::to_owned),
            },
        );
    }

    fn after_version_reserved_abort(&self, _before: usize, delta: usize, _after: usize) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if inner.after_debit_abort == Some(delta) {
            inner.after_debit_abort = None;
            return true;
        }
        false
    }

    fn record_version_submitted(&self, expected_seq: Option<u64>) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::VersionSubmitted { expected_seq },
        );
    }

    fn record_version_handle(
        &self,
        expected_seq: Option<u64>,
        handle_seq: Option<u64>,
        error: Option<&str>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::VersionHandle {
                expected_seq,
                handle_seq,
                error: error.map(ToOwned::to_owned),
            },
        );
    }

    fn record_version_durable(&self, seq: u64, error: Option<&str>) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::VersionDurable {
                seq,
                error: error.map(ToOwned::to_owned),
            },
        );
    }

    fn record_version_caller_outcome(&self, seq: u64, ok: bool, error: Option<&str>) {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.push_event(
            self.witness_branch,
            EventKind::VersionCallerOutcome {
                seq,
                ok,
                error: error.map(ToOwned::to_owned),
            },
        );
    }
}

#[async_trait::async_trait]
impl StoreRecorder for Recorder {
    async fn before_put_gate(
        &self,
        branch_id: u64,
        attempt_id: u64,
        path: &Path,
        payload: &PutPayload,
        opts: &PutOptions,
    ) {
        let raw: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
        let gates = self.inner.lock().unwrap().gates.clone();
        for gate in gates {
            let should_hold = {
                let mut st = gate.state.lock().unwrap();
                if st.armed && (gate.predicate)(path.as_ref(), &raw, &opts.mode) {
                    st.armed = false;
                    st.arrived = true;
                    st.attempt_id = Some(attempt_id);
                    st.path = Some(path.to_string());
                    st.payload_hash = Some(sha256_hex(&raw));
                    drop(st);
                    gate.arrived_notify.notify_waiters();
                    true
                } else {
                    false
                }
            };
            if should_hold {
                let hash = sha256_hex(&raw);
                {
                    let mut inner = self.inner.lock().unwrap();
                    let _ = inner.push_event(
                        branch_id,
                        EventKind::GateArrival {
                            gate: gate.name.clone(),
                            attempt_id,
                            path: path.to_string(),
                            payload_hash: hash,
                        },
                    );
                }
                let start = Instant::now();
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                let mut timed_out = false;
                let released = loop {
                    let notified = gate.released_notify.notified();
                    {
                        let st = gate.state.lock().unwrap();
                        if st.released {
                            break true;
                        }
                    }
                    if tokio::time::timeout_at(deadline, notified).await.is_err() {
                        timed_out = true;
                        break false;
                    }
                };
                let mut inner = self.inner.lock().unwrap();
                let _ = inner.push_event(
                    branch_id,
                    EventKind::GateRelease {
                        gate: gate.name.clone(),
                        attempt_id,
                        path: path.to_string(),
                        released,
                        waited_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                        timed_out,
                    },
                );
            }
        }
    }

    async fn after_put_gate(
        &self,
        branch_id: u64,
        attempt_id: u64,
        path: &Path,
        payload: &PutPayload,
        opts: &PutOptions,
        ok: bool,
    ) {
        if !ok {
            return;
        }
        let raw: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
        let gates = self.inner.lock().unwrap().after_gates.clone();
        for gate in gates {
            let should_hold = {
                let mut st = gate.state.lock().unwrap();
                if st.armed && (gate.predicate)(path.as_ref(), &raw, &opts.mode) {
                    st.armed = false;
                    st.arrived = true;
                    st.attempt_id = Some(attempt_id);
                    st.path = Some(path.to_string());
                    st.payload_hash = Some(sha256_hex(&raw));
                    drop(st);
                    gate.arrived_notify.notify_waiters();
                    true
                } else {
                    false
                }
            };
            if should_hold {
                let hash = sha256_hex(&raw);
                {
                    let mut inner = self.inner.lock().unwrap();
                    let _ = inner.push_event(
                        branch_id,
                        EventKind::GateArrival {
                            gate: gate.name.clone(),
                            attempt_id,
                            path: path.to_string(),
                            payload_hash: hash,
                        },
                    );
                }
                let start = Instant::now();
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                let mut timed_out = false;
                let released = loop {
                    let notified = gate.released_notify.notified();
                    {
                        let st = gate.state.lock().unwrap();
                        if st.released {
                            break true;
                        }
                    }
                    if tokio::time::timeout_at(deadline, notified).await.is_err() {
                        timed_out = true;
                        break false;
                    }
                };
                let mut inner = self.inner.lock().unwrap();
                let _ = inner.push_event(
                    branch_id,
                    EventKind::GateRelease {
                        gate: gate.name.clone(),
                        attempt_id,
                        path: path.to_string(),
                        released,
                        waited_us: u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                        timed_out,
                    },
                );
            }
        }
    }

    fn record_put_sync(
        &self,
        branch_id: u64,
        attempt_id: Option<u64>,
        inner_store: &InMemory,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let bytes = u64::try_from(payload.content_length()).unwrap();
        let raw: Vec<u8> = payload.iter().flat_map(|b| b.iter().copied()).collect();
        let mode_rec = PutModeRecord::from_mode(&opts.mode);

        let mut inner = self.inner.lock().unwrap();
        let needed_events = if attempt_id.is_none() { 4 } else { 1 };
        let candidate_hash = sha256_hex(&raw);
        let new_payload_bytes = if inner.payloads.contains_key(&candidate_hash) {
            0
        } else {
            raw.len()
        };
        if !inner.can_reserve(
            needed_events,
            needed_events
                .saturating_mul(RESERVE_EVENT_BYTES)
                .saturating_add(new_payload_bytes),
        ) {
            inner.halted = Some("recorder capacity exhausted before put dispatch".to_owned());
            return Err(object_store::Error::NotSupported {
                source: "ms153a0 recorder capacity exhausted before put".into(),
            });
        }
        let Some(payload_hash) = inner.store_payload(&raw) else {
            return Err(object_store::Error::NotSupported {
                source: "ms153a0 recorder payload capacity exhausted".into(),
            });
        };
        let synthesized_id = if attempt_id.is_none() {
            let id = inner.next_attempt_id;
            inner.next_attempt_id = inner.next_attempt_id.checked_add(1).unwrap();
            let _ = inner.push_event(
                branch_id,
                EventKind::PutAttempt {
                    attempt_id: id,
                    path: path.to_string(),
                    bytes,
                    mode: mode_rec.clone(),
                    payload_hash: payload_hash.clone(),
                },
            );
            let _ = inner.push_event(
                branch_id,
                EventKind::PutForward {
                    attempt_id: id,
                    path: path.to_string(),
                    bytes,
                },
            );
            Some(id)
        } else {
            None
        };
        let effective_attempt_id = attempt_id.or(synthesized_id);
        let wall_before = wall_ms();
        let fut = inner_store.put_opts(path, payload, opts);
        tokio::pin!(fut);
        let result = match poll_once_sync(fut) {
            Poll::Ready(res) => res,
            Poll::Pending => {
                inner.halted = Some("unexpected Pending on InMemory::put_opts".to_owned());
                return Err(object_store::Error::NotSupported {
                    source: "ms153a0 unexpected Pending".into(),
                });
            }
        };
        let wall_after = wall_ms();
        let b = inner.branch_mut(branch_id);
        let (ok, err_cls, returned_e_tag, previous_size) = match &result {
            Ok(put_res) => {
                let prev = b
                    .inventory
                    .insert(
                        path.to_string(),
                        ObjectEntry {
                            size: bytes,
                            payload_hash: payload_hash.clone(),
                            e_tag: put_res.e_tag.clone(),
                        },
                    )
                    .map(|e| e.size);
                b.total_bytes = b
                    .total_bytes
                    .saturating_sub(prev.unwrap_or(0))
                    .saturating_add(bytes);
                b.mutation_gen = b.mutation_gen.checked_add(1).unwrap();
                b.peak_objects = b.peak_objects.max(b.inventory.len());
                b.peak_bytes = b.peak_bytes.max(b.total_bytes);
                (true, None, put_res.e_tag.clone(), prev)
            }
            Err(err) => (false, Some(error_class(err).to_owned()), None, None),
        };
        let mutation_gen = b.mutation_gen;
        let _ = inner.push_event(
            branch_id,
            EventKind::PutEffect {
                attempt_id: effective_attempt_id,
                path: path.to_string(),
                bytes,
                mode: mode_rec,
                payload_hash,
                ok,
                error_class: err_cls.clone(),
                returned_e_tag,
                previous_size,
                branch_mutation_gen: mutation_gen,
                wall_ms_before: wall_before,
                wall_ms_after: wall_after,
            },
        );
        if let Some(id) = synthesized_id {
            let _ = inner.push_event(
                branch_id,
                EventKind::PutTerminal {
                    attempt_id: id,
                    ok,
                    error_class: err_cls,
                },
            );
        }
        result
    }

    fn record_delete_sync(
        &self,
        branch_id: u64,
        inner_store: &InMemory,
        path: Path,
    ) -> StoreResult<Path> {
        let mut inner = self.inner.lock().unwrap();
        if !inner.can_reserve(1, RESERVE_EVENT_BYTES) {
            inner.halted =
                Some("recorder event capacity exhausted before delete dispatch".to_owned());
            return Err(object_store::Error::NotSupported {
                source: "ms153a0 recorder event capacity exhausted before delete".into(),
            });
        }
        let p = path.clone();
        let fut = inner_store.delete(&p);
        tokio::pin!(fut);
        let result = match poll_once_sync(fut) {
            Poll::Ready(res) => res,
            Poll::Pending => {
                inner.halted = Some("unexpected Pending on InMemory::delete".to_owned());
                return Err(object_store::Error::NotSupported {
                    source: "ms153a0 unexpected Pending on delete".into(),
                });
            }
        };
        let b = inner.branch_mut(branch_id);
        let (ok, removed_size, err_cls) = match &result {
            Ok(()) => {
                let removed = b.inventory.remove(path.as_ref()).map(|e| e.size);
                if let Some(sz) = removed {
                    b.total_bytes = b.total_bytes.saturating_sub(sz);
                    b.mutation_gen = b.mutation_gen.checked_add(1).unwrap();
                }
                (true, removed, None)
            }
            Err(err) => (false, None, Some(error_class(err).to_owned())),
        };
        let mutation_gen = b.mutation_gen;
        let _ = inner.push_event(
            branch_id,
            EventKind::DeleteEffect {
                path: path.to_string(),
                ok,
                removed_size,
                error_class: err_cls,
                branch_mutation_gen: mutation_gen,
            },
        );
        result.map(|()| path)
    }
}
