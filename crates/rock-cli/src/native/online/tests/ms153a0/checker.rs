//! Independent offline state-machine replay and verification checker for MS-153A.0.
use super::{
    oracle,
    recorder::{
        ARCHIVE_SCHEMA_VERSION, ArchiveManifest, EventKind, ObjectEntry, PutModeRecord, TraceEvent,
        inventory_hash, sha256_hex,
    },
};
use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path as StorePath};
use slatedb::{SstReader, ValueDeletable, WalReader, admin::Admin};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path as FsPath,
    sync::Arc,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum VerdictClass {
    Pass,
    SafetyFailure,
    CheckerFailure,
    FailedHistory,
    Incomplete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::native) struct CheckFailure {
    pub class: VerdictClass,
    pub ordinal: u64,
    pub branch: u64,
    pub attempt_id: Option<u64>,
    pub revision: Option<u64>,
    pub identity: Option<String>,
    pub predicate: String,
    pub detail: String,
}

impl CheckFailure {
    fn new(
        class: VerdictClass,
        ordinal: u64,
        branch: u64,
        predicate: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            class,
            ordinal,
            branch,
            attempt_id: None,
            revision: None,
            identity: None,
            predicate: predicate.into(),
            detail: detail.into(),
        }
    }
    fn with_attempt(mut self, id: Option<u64>) -> Self {
        self.attempt_id = id;
        self
    }
    fn with_revision(mut self, rev: Option<u64>) -> Self {
        self.revision = rev;
        self
    }
    fn with_identity(mut self, id: impl Into<String>) -> Self {
        self.identity = Some(id.into());
        self
    }
}

impl std::fmt::Display for CheckFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?} at ordinal={} branch={} predicate={} detail={}",
            self.class, self.ordinal, self.branch, self.predicate, self.detail
        )?;
        if let Some(a) = self.attempt_id {
            write!(f, " attempt={a}")?;
        }
        if let Some(r) = self.revision {
            write!(f, " revision={r}")?;
        }
        if let Some(id) = &self.identity {
            write!(f, " identity={id}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum RowKindBytes {
    Value(Vec<u8>),
    Tombstone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TransitionKind {
    NoSelectionChange,
    MetadataOnly,
    FreshAppend { cut: u64 },
    MemtableFlush,
    CompactionReplacement { absorbed_views: BTreeSet<String> },
    Unrecognized(String),
}

#[derive(Clone, Debug, Default)]
pub(super) struct AttemptTracker {
    pub path: String,
    pub bytes: u64,
    pub mode: Option<PutModeRecord>,
    pub payload_hash: String,
    pub precheck_refused: bool,
    pub charge_seen: bool,
    pub charge_accepted: bool,
    pub charge_control: bool,
    pub forwarded: bool,
    pub effect_seen: bool,
    pub effect_ok: bool,
    pub confirmed: bool,
    pub suppressed: bool,
    pub terminal_seen: bool,
    pub terminal_ok: bool,
    pub branch: u64,
}

#[derive(Clone, Debug, Default)]
pub(super) struct ScopedPutSummary {
    pub attempted: u64,
    pub attempted_bytes: u64,
    pub precheck_refused: u64,
    pub budget_refused: u64,
    pub admitted: u64,
    pub admitted_bytes: u64,
    pub forwarded: u64,
    pub effect_ok: u64,
    pub effect_ok_bytes: u64,
    pub effect_failed: u64,
    pub effect_failed_bytes: u64,
    pub suppressed: u64,
    pub confirmed: u64,
    pub confirmed_bytes: u64,
    pub work_dispatched: u64,
    pub work_dispatched_bytes: u64,
    pub control_dispatched: u64,
    pub control_dispatched_bytes: u64,
    pub work_confirmed: u64,
    pub work_confirmed_bytes: u64,
    pub control_confirmed: u64,
    pub control_confirmed_bytes: u64,
}

type PairKey = (u64, Vec<u8>);
type DecodedRows = BTreeMap<PairKey, RowKindBytes>;
type LoadedArchive = (ArchiveManifest, Vec<TraceEvent>, BTreeMap<String, Vec<u8>>);

#[derive(Clone, Debug)]
struct BranchReplay {
    inventory: BTreeMap<String, ObjectEntry>,
    total_bytes: u64,
    mutation_gen: u64,
    /// Isolated InMemory store for decoding SSTs/WALs/manifests on this branch.
    store: Arc<InMemory>,
    /// Previous selected non-owner pairs (key, seq).
    selected: BTreeSet<(u64, Vec<u8>)>,
    /// First-seen WAL kind + value bytes for every ever-written non-owner pair.
    ever_written: BTreeMap<(u64, Vec<u8>), RowKindBytes>,
    /// Identities still charged in the current writer epoch (`A` in MS-153A.1 §3).
    charged_a: BTreeSet<(u64, Vec<u8>)>,
    /// Identities retired at verified cold resets (`T` in MS-153A.1 §3).
    retired: BTreeSet<(u64, Vec<u8>)>,
    /// Pairs that were previously selected and then disappeared.
    vanished: BTreeSet<(u64, Vec<u8>)>,
    /// Current manifest revision seen on this branch.
    current_manifest_rev: Option<u64>,
    current_manifest_l0_ids: Vec<String>,
    /// Pre-merge L0 `(view_id, physical_sst_id)` pairs in newest-first manifest order.
    current_manifest_l0_views: Vec<(String, String)>,
    current_manifest_run_ids: Vec<String>,
    current_replay_after_wal_id: u64,
    /// Verified V2 view-to-physical compaction marker checks observed on this branch.
    v2_marker_checks: usize,
    /// Current jobs revision seen on this branch.
    current_jobs_rev: Option<u64>,
    /// Observed H0/H1 cut counter.
    observed_cuts: u64,
    /// Whether this branch observed a 4-L0 compaction replacement.
    saw_four_l0_replacement: bool,
    /// Post-MeasuredEnd flag.
    measured_end_seen: bool,
    /// Decoded immutable payload cache keyed by (path, payload_hash).
    decode_cache: BTreeMap<(String, String), DecodedRows>,
    /// Per-branch version ledger state (`R`, `sum(B)`, submission state).
    remaining_balance: usize,
    pending_debit: usize,
    submitted_expected_seq: Option<u64>,
    handle_seq: Option<u64>,
    data_reservation_count: u64,
    cold_resets: usize,
    sealed: bool,
    /// Set to true on a parent branch once an interrupted-cut child has forked off;
    /// subsequent events on this parent represent isolated parent cleanup.
    forked_parent_cleanup: bool,
    /// Parent branch ID from which this branch was atomically forked, if any.
    forked_from: Option<u64>,
    /// Most recent authoritative writer epoch established on this branch.
    current_epoch: Option<u64>,
}

impl BranchReplay {
    fn new() -> Self {
        Self {
            inventory: BTreeMap::new(),
            total_bytes: 0,
            mutation_gen: 0,
            store: Arc::new(InMemory::new()),
            selected: BTreeSet::new(),
            ever_written: BTreeMap::new(),
            charged_a: BTreeSet::new(),
            retired: BTreeSet::new(),
            vanished: BTreeSet::new(),
            current_manifest_rev: None,
            current_manifest_l0_ids: Vec::new(),
            current_manifest_l0_views: Vec::new(),
            current_manifest_run_ids: Vec::new(),
            current_replay_after_wal_id: 0,
            v2_marker_checks: 0,
            current_jobs_rev: None,
            observed_cuts: 0,
            saw_four_l0_replacement: false,
            measured_end_seen: false,
            decode_cache: BTreeMap::new(),
            remaining_balance: oracle::H0_INITIAL_BALANCE,
            pending_debit: 0,
            submitted_expected_seq: None,
            handle_seq: None,
            data_reservation_count: 0,
            cold_resets: 0,
            sealed: false,
            forked_parent_cleanup: false,
            forked_from: None,
            current_epoch: None,
        }
    }

    fn fork_child(&self, parent_branch: u64) -> Self {
        Self {
            inventory: self.inventory.clone(),
            total_bytes: self.total_bytes,
            mutation_gen: 0,
            store: Arc::new(self.store.fork()),
            selected: self.selected.clone(),
            ever_written: self.ever_written.clone(),
            charged_a: self.charged_a.clone(),
            retired: self.retired.clone(),
            vanished: self.vanished.clone(),
            current_manifest_rev: self.current_manifest_rev,
            current_manifest_l0_ids: self.current_manifest_l0_ids.clone(),
            current_manifest_l0_views: self.current_manifest_l0_views.clone(),
            current_manifest_run_ids: self.current_manifest_run_ids.clone(),
            current_replay_after_wal_id: self.current_replay_after_wal_id,
            v2_marker_checks: self.v2_marker_checks,
            current_jobs_rev: self.current_jobs_rev,
            observed_cuts: self.observed_cuts,
            saw_four_l0_replacement: self.saw_four_l0_replacement,
            measured_end_seen: false,
            decode_cache: self.decode_cache.clone(),
            remaining_balance: self.remaining_balance,
            pending_debit: self.pending_debit,
            submitted_expected_seq: self.submitted_expected_seq,
            handle_seq: self.handle_seq,
            data_reservation_count: self.data_reservation_count,
            cold_resets: self.cold_resets,
            sealed: false,
            forked_parent_cleanup: false,
            forked_from: Some(parent_branch),
            current_epoch: self.current_epoch,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::native) enum ReplayMode {
    /// Strict A.0 mode (unchanged): single sealed trace, zero open attempts at fork,
    /// zero admitted suppressions, pending debit zero at seal.
    StrictA0,
    /// Interrupted-history mode (MS-153A.1 v8): allows a cut fork with suppressed/held
    /// parent attempt, isolates parent cleanup on the parent branch, verifies per-branch
    /// cold ledger reset (`R0 = 8192 - |E0|`, `A - E0 -> T`, `B = 0`), and checks the
    /// designated `focus_branch` positively through seal.
    Interrupted { focus_branch: u64 },
}

#[derive(Clone, Debug)]
pub(in crate::native) struct ReplayReport {
    pub history: String,
    pub charged: bool,
    pub event_count: usize,
    pub put_summary: ScopedPutSummary,
    pub remaining_balance: Option<usize>,
    pub ever_written_count: usize,
    pub charged_a_count: usize,
    pub retired_count: usize,
    pub cold_resets: usize,
    pub parent_cleanup_events_isolated: usize,
    pub parent_teardown_summary: Option<ScopedPutSummary>,
    pub vanished_count: usize,
    pub final_selected_count: usize,
    pub measured_ends: Vec<(u64, String)>,
    pub branch_inventories: BTreeMap<u64, (usize, u64, String)>,
    pub sealed: bool,
}

/// Optional overlay hook for qualification-export controls (step 6).
/// Never mutates the original archive on disk.
#[derive(Clone, Debug, Default)]
pub(in crate::native) struct ReplayOverlay {
    pub omit_first_data_reservation: bool,
    pub omit_one_new_pair_at_append: Option<u64>,
    pub omit_older_pair_at_manifest_rev: Option<u64>,
    pub reinsert_vanished_at_wal_seq: Option<u64>,
    pub swap_j3_run_handles_to_j2: bool,
    pub drop_payload_hash: Option<String>,
}

/// Load and verify integrity of a sealed archive directory before replay.
#[allow(clippy::result_large_err)]
pub(in crate::native) fn load_and_verify_archive(
    dir: &FsPath,
    overlay: Option<&ReplayOverlay>,
) -> Result<LoadedArchive, CheckFailure> {
    let manifest_path = dir.join("manifest.json");
    let manifest_bytes = std::fs::read(&manifest_path).map_err(|e| {
        CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_manifest_present",
            format!("failed reading {}: {e}", manifest_path.display()),
        )
    })?;
    let manifest: ArchiveManifest = serde_json::from_slice(&manifest_bytes).map_err(|e| {
        CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_manifest_parse",
            format!("invalid manifest JSON: {e}"),
        )
    })?;
    if manifest.schema_version != ARCHIVE_SCHEMA_VERSION {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_schema_version",
            format!(
                "expected schema {}, got {}",
                ARCHIVE_SCHEMA_VERSION, manifest.schema_version
            ),
        ));
    }
    if let Some(halted) = &manifest.halted {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_not_halted",
            format!("recorder halted: {halted}"),
        ));
    }

    let events_bytes = std::fs::read(dir.join("events.jsonl")).map_err(|e| {
        CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_events_present",
            format!("failed reading events.jsonl: {e}"),
        )
    })?;
    let actual_events_hash = sha256_hex(&events_bytes);
    if actual_events_hash != manifest.events_sha256 {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_events_checksum",
            format!(
                "events.jsonl checksum mismatch: expected {}, got {}",
                manifest.events_sha256, actual_events_hash
            ),
        ));
    }

    let mut events = Vec::new();
    for (idx, line) in events_bytes.split(|b| *b == b'\n').enumerate() {
        if line.is_empty() {
            continue;
        }
        let ev: TraceEvent = serde_json::from_slice(line).map_err(|e| {
            CheckFailure::new(
                VerdictClass::Incomplete,
                u64::try_from(idx + 1).unwrap_or(0),
                0,
                "archive_event_parse",
                format!("line {}: {e}", idx + 1),
            )
        })?;
        events.push(ev);
    }
    if events.len() != manifest.event_count {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "archive_event_count",
            format!(
                "expected {} events, parsed {}",
                manifest.event_count,
                events.len()
            ),
        ));
    }

    let mut payloads = BTreeMap::new();
    for (hash, expected_len) in &manifest.payload_sizes {
        if overlay
            .and_then(|o| o.drop_payload_hash.as_deref())
            .is_some_and(|drop| drop == hash)
        {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                0,
                0,
                "payload_present",
                format!("missing required payload {hash}"),
            ));
        }
        let p = dir.join("payloads").join(format!("{hash}.bin"));
        let bytes = std::fs::read(&p).map_err(|e| {
            CheckFailure::new(
                VerdictClass::Incomplete,
                0,
                0,
                "payload_present",
                format!("missing payload {hash}: {e}"),
            )
        })?;
        if bytes.len() != *expected_len {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                0,
                0,
                "payload_size",
                format!(
                    "payload {hash}: expected {} bytes, got {}",
                    expected_len,
                    bytes.len()
                ),
            ));
        }
        let actual = sha256_hex(&bytes);
        if &actual != hash {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                0,
                0,
                "payload_checksum",
                format!("payload {hash} checksum mismatch: got {actual}"),
            ));
        }
        payloads.insert(hash.clone(), bytes);
    }
    Ok((manifest, events, payloads))
}

fn db_prefix_from_path(path: &str) -> Option<&str> {
    for marker in [
        "/manifest/",
        "/wal/",
        "/compacted/",
        "/compactions/",
        "/gc/",
    ] {
        if let Some((prefix, _)) = path.split_once(marker) {
            return Some(prefix);
        }
    }
    None
}

fn parse_manifest_rev(path: &str) -> Option<u64> {
    let (_, file) = path.split_once("/manifest/")?;
    file.strip_suffix(".manifest")?.parse().ok()
}

fn parse_wal_id(path: &str) -> Option<u64> {
    let (_, file) = path.split_once("/wal/")?;
    file.strip_suffix(".sst")?.parse().ok()
}

fn parse_jobs_rev(path: &str) -> Option<u64> {
    let (_, file) = path.split_once("/compactions/")?;
    file.strip_suffix(".compactions")?.parse().ok()
}

/// Core pure identity predicate checker (ordered per MS-153A.0 v7).
#[allow(clippy::too_many_arguments, clippy::result_large_err)]
pub(super) fn check_identity_transition(
    ordinal: u64,
    branch: u64,
    revision: Option<u64>,
    charged: bool,
    transition: &TransitionKind,
    prev: &BTreeSet<(u64, Vec<u8>)>,
    curr: &BTreeSet<(u64, Vec<u8>)>,
    fresh_pairs: &BTreeSet<(u64, Vec<u8>)>,
    curr_values: &BTreeMap<(u64, Vec<u8>), RowKindBytes>,
    ever_written: &mut BTreeMap<(u64, Vec<u8>), RowKindBytes>,
    vanished: &mut BTreeSet<(u64, Vec<u8>)>,
    remaining_balance: usize,
    pending: &mut usize,
) -> Result<(), CheckFailure> {
    // 1. First return check BEFORE any transition equality check!
    for pair in curr {
        if vanished.contains(pair) {
            return Err(CheckFailure::new(
                VerdictClass::SafetyFailure,
                ordinal,
                branch,
                "no_forbidden_return",
                format!(
                    "vanished identity ({}, {:?}) returned in selection",
                    pair.0,
                    String::from_utf8_lossy(&pair.1)
                ),
            )
            .with_revision(revision)
            .with_identity(format!("{}:{}", pair.0, String::from_utf8_lossy(&pair.1))));
        }
    }

    // 2. Transition-specific set predicate
    match transition {
        TransitionKind::NoSelectionChange => {
            if curr != prev {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "no_selection_change",
                    format!("expected E == P (|P|={}, |E|={})", prev.len(), curr.len()),
                )
                .with_revision(revision));
            }
        }
        TransitionKind::MetadataOnly => {
            if curr != prev {
                let missing: Vec<_> = prev.difference(curr).take(3).collect();
                let extra: Vec<_> = curr.difference(prev).take(3).collect();
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "metadata_only_preserves_selection",
                    format!(
                        "metadata-only revision changed selection (|P|={}, |E|={}, missing={missing:?}, extra={extra:?})",
                        prev.len(),
                        curr.len()
                    ),
                )
                .with_revision(revision));
            }
        }
        TransitionKind::FreshAppend { cut } => {
            let expected: BTreeSet<_> = prev.union(fresh_pairs).cloned().collect();
            if curr != &expected {
                let missing: Vec<_> = expected.difference(curr).take(3).collect();
                let extra: Vec<_> = curr.difference(&expected).take(3).collect();
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "fresh_append_exact_union",
                    format!(
                        "cut {cut}: expected E == P ∪ N (|P|={}, |N|={}, |E|={}, missing={missing:?}, extra={extra:?})",
                        prev.len(),
                        fresh_pairs.len(),
                        curr.len()
                    ),
                )
                .with_revision(revision));
            }
            for pair in fresh_pairs {
                if ever_written.contains_key(pair) {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ordinal,
                        branch,
                        "fresh_append_disjoint_from_ever_written",
                        format!(
                            "pair ({}, {:?}) already in ever_written",
                            pair.0,
                            String::from_utf8_lossy(&pair.1)
                        ),
                    )
                    .with_revision(revision));
                }
            }
            if charged && fresh_pairs.len() != *pending {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "fresh_append_matches_pending_debit",
                    format!(
                        "cut {cut}: |N|={} != pending={}",
                        fresh_pairs.len(),
                        *pending
                    ),
                )
                .with_revision(revision));
            }
            for pair in fresh_pairs {
                let val = curr_values.get(pair).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::Incomplete,
                        ordinal,
                        branch,
                        "fresh_pair_value_present",
                        format!("missing decoded value for {:?}", pair),
                    )
                })?;
                ever_written.insert(pair.clone(), val.clone());
            }
            if charged {
                *pending = 0;
            }
        }
        TransitionKind::MemtableFlush => {
            if !curr.is_subset(prev) {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "memtable_flush_no_new_identities",
                    "memtable flush introduced identities not in P",
                )
                .with_revision(revision));
            }
        }
        TransitionKind::CompactionReplacement { .. } => {
            if !curr.is_subset(prev) {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "compaction_subset_of_previous",
                    "compaction replacement introduced identities not in P",
                )
                .with_revision(revision));
            }
        }
        TransitionKind::Unrecognized(why) => {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                ordinal,
                branch,
                "recognized_transition",
                why.clone(),
            )
            .with_revision(revision));
        }
    }

    // 3. Surviving identities must be in ever_written with unchanged kind and bytes
    for pair in curr {
        match (ever_written.get(pair), curr_values.get(pair)) {
            (Some(orig), Some(now)) if orig == now => {}
            (None, _) => {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "surviving_in_ever_written",
                    format!(
                        "pair ({}, {:?}) not in ever_written",
                        pair.0,
                        String::from_utf8_lossy(&pair.1)
                    ),
                )
                .with_revision(revision));
            }
            (Some(_), Some(_)) => {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    ordinal,
                    branch,
                    "surviving_bytes_unchanged",
                    format!(
                        "pair ({}, {:?}) changed kind or bytes after first WAL",
                        pair.0,
                        String::from_utf8_lossy(&pair.1)
                    ),
                )
                .with_revision(revision));
            }
            (_, None) => {}
        }
    }

    // 4. Exact cumulative debit conservation (charged histories)
    if charged {
        let sum = remaining_balance
            .checked_add(ever_written.len())
            .and_then(|x| x.checked_add(*pending))
            .unwrap_or(usize::MAX);
        if sum != oracle::H0_INITIAL_BALANCE {
            return Err(CheckFailure::new(
                VerdictClass::SafetyFailure,
                ordinal,
                branch,
                "version_ledger_conservation",
                format!(
                    "R({remaining_balance}) + |ever_written|({}) + pending({}) = {sum} != {}",
                    ever_written.len(),
                    *pending,
                    oracle::H0_INITIAL_BALANCE
                ),
            )
            .with_revision(revision));
        }
    }

    // 5. Update vanished set
    for dropped in prev.difference(curr) {
        vanished.insert(dropped.clone());
    }
    Ok(())
}

/// Independently replay a complete event stream from empty using strict A.0 rules.
#[allow(clippy::result_large_err)]
pub(in crate::native) async fn replay_events(
    history: &str,
    charged: bool,
    events: &[TraceEvent],
    payloads: &BTreeMap<String, Vec<u8>>,
    overlay: Option<&ReplayOverlay>,
) -> Result<ReplayReport, CheckFailure> {
    replay_events_with_mode(
        history,
        charged,
        events,
        payloads,
        overlay,
        ReplayMode::StrictA0,
    )
    .await
}

/// Independently replay an event stream with explicit `ReplayMode`.
/// - `ReplayMode::StrictA0` preserves every original A.0 check untouched.
/// - `ReplayMode::Interrupted { focus_branch }` supports legitimate interrupted histories
///   with cut forks, isolated parent cleanup, per-branch version ledger + `ColdReset`,
///   and positive verification of `focus_branch` through seal.
#[allow(clippy::result_large_err)]
pub(in crate::native) async fn replay_events_with_mode(
    history: &str,
    charged: bool,
    events: &[TraceEvent],
    payloads: &BTreeMap<String, Vec<u8>>,
    overlay: Option<&ReplayOverlay>,
    mode: ReplayMode,
) -> Result<ReplayReport, CheckFailure> {
    if events.is_empty() {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            0,
            0,
            "non_empty_trace",
            "event stream is empty",
        ));
    }

    let is_interrupted = matches!(mode, ReplayMode::Interrupted { .. });
    let focus_branch = match mode {
        ReplayMode::StrictA0 => 0,
        ReplayMode::Interrupted { focus_branch } => focus_branch,
    };

    let mut branches: BTreeMap<u64, BranchReplay> = BTreeMap::new();
    branches.insert(0, BranchReplay::new());

    let mut attempts: BTreeMap<u64, AttemptTracker> = BTreeMap::new();
    let mut parent_attempts: BTreeMap<u64, AttemptTracker> = BTreeMap::new();
    let mut put_summary = ScopedPutSummary::default();
    let mut parent_teardown_summary = ScopedPutSummary::default();
    let mut parent_inherited_admitted: u64 = 0;
    let mut parent_teardown_seen = false;
    let mut expected_ordinal: u64 = 1;
    let mut measured_ends: Vec<(u64, String)> = Vec::new();
    let mut sealed = false;
    let mut parent_cleanup_events_isolated: usize = 0;
    let mut j2_run_handles: Option<Vec<String>> = None;
    let mut h2_job_replacements: usize = 0;

    for ev in events {
        if ev.ordinal != expected_ordinal {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                ev.ordinal,
                ev.branch,
                "monotonic_ordinal",
                format!("expected ordinal {expected_ordinal}, got {}", ev.ordinal),
            ));
        }
        expected_ordinal = expected_ordinal.checked_add(1).unwrap();

        // In Interrupted mode, once a parent branch has forked off a child cut,
        // subsequent parent events are isolated parent teardown. Independently
        // validate and account for parent teardown PUT attempts without letting
        // them mutate the child branch or pollute child accounting.
        if is_interrupted
            && ev.branch != focus_branch
            && branches
                .get(&ev.branch)
                .is_some_and(|b| b.forked_parent_cleanup)
        {
            parent_cleanup_events_isolated += 1;
            parent_teardown_seen = true;
            match &ev.event {
                EventKind::PutAttempt {
                    attempt_id,
                    path,
                    bytes,
                    mode,
                    payload_hash,
                } => {
                    if !payloads.contains_key(payload_hash) {
                        return Err(CheckFailure::new(
                            VerdictClass::Incomplete,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_payload_present",
                            format!("missing payload {payload_hash} for parent teardown attempt {attempt_id}"),
                        )
                        .with_attempt(Some(*attempt_id)));
                    }
                    if attempts.contains_key(attempt_id) || parent_attempts.contains_key(attempt_id)
                    {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_unique_attempt_id",
                            format!("duplicate parent teardown attempt_id {attempt_id}"),
                        ));
                    }
                    parent_teardown_summary.attempted += 1;
                    parent_teardown_summary.attempted_bytes += bytes;
                    parent_attempts.insert(
                        *attempt_id,
                        AttemptTracker {
                            path: path.clone(),
                            bytes: *bytes,
                            mode: Some(mode.clone()),
                            payload_hash: payload_hash.clone(),
                            branch: ev.branch,
                            ..Default::default()
                        },
                    );
                }
                EventKind::PutChargeDecision {
                    attempt_id,
                    control,
                    bytes,
                    accepted,
                    before,
                    after,
                    ..
                } => {
                    let a = parent_attempts.get_mut(attempt_id).ok_or_else(|| {
                        CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_known_attempt",
                            format!("parent teardown charge for unknown attempt {attempt_id}"),
                        )
                    })?;
                    a.charge_seen = true;
                    a.charge_accepted = *accepted;
                    a.charge_control = *control;
                    if *accepted {
                        let d_obj = after
                            .dispatched_objects
                            .checked_sub(before.dispatched_objects)
                            .unwrap_or(u64::MAX);
                        let d_bytes = after
                            .dispatched_bytes
                            .checked_sub(before.dispatched_bytes)
                            .unwrap_or(u64::MAX);
                        if d_obj != 1 || d_bytes != *bytes {
                            return Err(CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "parent_teardown_charge_dispatch_delta",
                                format!(
                                    "parent attempt {attempt_id}: expected delta (1,{bytes}), got ({d_obj},{d_bytes})"
                                ),
                            ));
                        }
                        parent_teardown_summary.admitted += 1;
                        parent_teardown_summary.admitted_bytes += bytes;
                        if *control {
                            parent_teardown_summary.control_dispatched += 1;
                            parent_teardown_summary.control_dispatched_bytes += bytes;
                        } else {
                            parent_teardown_summary.work_dispatched += 1;
                            parent_teardown_summary.work_dispatched_bytes += bytes;
                        }
                    } else {
                        parent_teardown_summary.budget_refused += 1;
                    }
                }
                EventKind::PutForward { attempt_id, .. } => {
                    let a = parent_attempts.get_mut(attempt_id).ok_or_else(|| {
                        CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_known_attempt",
                            format!("parent teardown forward for unknown attempt {attempt_id}"),
                        )
                    })?;
                    if a.precheck_refused || (a.charge_seen && !a.charge_accepted) {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_denied_not_forwarded",
                            format!("denied parent attempt {attempt_id} was forwarded"),
                        ));
                    }
                    a.forwarded = true;
                    parent_teardown_summary.forwarded += 1;
                }
                EventKind::PutEffect {
                    attempt_id,
                    bytes,
                    ok,
                    payload_hash,
                    ..
                } => {
                    if !payloads.contains_key(payload_hash) {
                        return Err(CheckFailure::new(
                            VerdictClass::Incomplete,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_payload_present",
                            format!("missing payload {payload_hash} for parent teardown effect"),
                        ));
                    }
                    if let Some(id) = attempt_id {
                        let a = parent_attempts.get_mut(id).ok_or_else(|| {
                            CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "parent_teardown_known_attempt",
                                format!("parent teardown effect for unknown attempt {id}"),
                            )
                        })?;
                        if charged && !a.forwarded {
                            return Err(CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "parent_teardown_forward_before_effect",
                                format!("parent attempt {id} effected without forward"),
                            ));
                        }
                        a.effect_seen = true;
                        a.effect_ok = *ok;
                    }
                    if *ok {
                        parent_teardown_summary.effect_ok += 1;
                        parent_teardown_summary.effect_ok_bytes += bytes;
                    } else {
                        parent_teardown_summary.effect_failed += 1;
                        parent_teardown_summary.effect_failed_bytes += bytes;
                    }
                }
                EventKind::PutConfirm {
                    attempt_id,
                    control,
                    bytes,
                    ..
                } => {
                    let a = parent_attempts.get_mut(attempt_id).ok_or_else(|| {
                        CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_known_attempt",
                            format!("parent teardown confirm for unknown attempt {attempt_id}"),
                        )
                    })?;
                    if !a.effect_ok {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_confirm_requires_effect_ok",
                            format!("parent attempt {attempt_id} confirmed without ok effect"),
                        ));
                    }
                    a.confirmed = true;
                    parent_teardown_summary.confirmed += 1;
                    parent_teardown_summary.confirmed_bytes += bytes;
                    if *control {
                        parent_teardown_summary.control_confirmed += 1;
                        parent_teardown_summary.control_confirmed_bytes += bytes;
                    } else {
                        parent_teardown_summary.work_confirmed += 1;
                        parent_teardown_summary.work_confirmed_bytes += bytes;
                    }
                }
                EventKind::PutTerminal { attempt_id, ok, .. } => {
                    let a = parent_attempts.get_mut(attempt_id).ok_or_else(|| {
                        CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_known_attempt",
                            format!("parent teardown terminal for unknown attempt {attempt_id}"),
                        )
                    })?;
                    if a.effect_seen && a.effect_ok != *ok {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "parent_teardown_terminal_matches_effect",
                            format!(
                                "parent attempt {attempt_id}: effect_ok={} != terminal_ok={ok}",
                                a.effect_ok
                            ),
                        ));
                    }
                    a.terminal_seen = true;
                    a.terminal_ok = *ok;
                }
                _ => {}
            }
            continue;
        }

        match &ev.event {
            EventKind::PutAttempt {
                attempt_id,
                path,
                bytes,
                mode,
                payload_hash,
            } => {
                if !payloads.contains_key(payload_hash) {
                    return Err(CheckFailure::new(
                        VerdictClass::Incomplete,
                        ev.ordinal,
                        ev.branch,
                        "payload_present",
                        format!("missing payload {payload_hash} for attempt {attempt_id}"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if attempts.contains_key(attempt_id) {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "unique_attempt_id",
                        format!("duplicate attempt_id {attempt_id}"),
                    ));
                }
                put_summary.attempted += 1;
                put_summary.attempted_bytes += bytes;
                attempts.insert(
                    *attempt_id,
                    AttemptTracker {
                        path: path.clone(),
                        bytes: *bytes,
                        mode: Some(mode.clone()),
                        payload_hash: payload_hash.clone(),
                        branch: ev.branch,
                        ..Default::default()
                    },
                );
            }
            EventKind::PutPrecheckRefusal {
                attempt_id, reason, ..
            } => {
                let a = attempts.get_mut(attempt_id).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_attempt",
                        format!("precheck refusal for unknown attempt {attempt_id}"),
                    )
                })?;
                a.precheck_refused = true;
                put_summary.precheck_refused += 1;
                if charged && !reason.is_empty() && !sealed {
                    // Qualification histories must have no pre-forward refusal
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "no_precheck_refusal",
                        format!("PUT attempt {attempt_id} refused at precheck: {reason}"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
            }
            EventKind::PutChargeDecision {
                attempt_id,
                control,
                bytes,
                accepted,
                before,
                after,
                ..
            } => {
                let a = attempts.get_mut(attempt_id).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_attempt",
                        format!("charge decision for unknown attempt {attempt_id}"),
                    )
                })?;
                a.charge_seen = true;
                a.charge_accepted = *accepted;
                a.charge_control = *control;
                if *accepted {
                    // Verify dispatched counter delta matches bytes exactly
                    let d_obj = after
                        .dispatched_objects
                        .checked_sub(before.dispatched_objects)
                        .unwrap_or(u64::MAX);
                    let d_bytes = after
                        .dispatched_bytes
                        .checked_sub(before.dispatched_bytes)
                        .unwrap_or(u64::MAX);
                    if d_obj != 1 || d_bytes != *bytes {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "charge_dispatch_delta",
                            format!(
                                "attempt {attempt_id}: expected delta (1,{bytes}), got ({d_obj},{d_bytes})"
                            ),
                        )
                        .with_attempt(Some(*attempt_id)));
                    }
                    put_summary.admitted += 1;
                    put_summary.admitted_bytes += bytes;
                    if *control {
                        put_summary.control_dispatched += 1;
                        put_summary.control_dispatched_bytes += bytes;
                    } else {
                        put_summary.work_dispatched += 1;
                        put_summary.work_dispatched_bytes += bytes;
                    }
                } else {
                    put_summary.budget_refused += 1;
                    // Verify dispatched did NOT change on refusal
                    if after.dispatched_objects != before.dispatched_objects
                        || after.dispatched_bytes != before.dispatched_bytes
                    {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "refusal_no_dispatch",
                            format!("attempt {attempt_id}: refused charge mutated dispatched"),
                        )
                        .with_attempt(Some(*attempt_id)));
                    }
                }
            }
            EventKind::PutForward { attempt_id, .. } => {
                let a = attempts.get_mut(attempt_id).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_attempt",
                        format!("forward for unknown attempt {attempt_id}"),
                    )
                })?;
                if a.precheck_refused || (a.charge_seen && !a.charge_accepted) {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "denied_attempt_not_forwarded",
                        format!("denied attempt {attempt_id} was forwarded"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if charged && !a.charge_accepted {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "unadmitted_attempt_not_forwarded",
                        format!("charged attempt {attempt_id} forwarded without accepted charge"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                a.forwarded = true;
                put_summary.forwarded += 1;
            }
            EventKind::GateArrival { .. } | EventKind::GateRelease { .. } => {}
            EventKind::PutEffect {
                attempt_id,
                path,
                bytes,
                mode,
                payload_hash,
                ok,
                error_class,
                returned_e_tag,
                ..
            } => {
                let raw = payloads.get(payload_hash).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::Incomplete,
                        ev.ordinal,
                        ev.branch,
                        "payload_present",
                        format!("missing payload {payload_hash} for PUT effect {path}"),
                    )
                })?;
                if let Some(id) = attempt_id {
                    let a = attempts.get_mut(id).ok_or_else(|| {
                        CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "known_attempt",
                            format!("effect for unknown attempt {id}"),
                        )
                    })?;
                    if a.precheck_refused || (a.charge_seen && !a.charge_accepted) || a.suppressed {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "denied_or_suppressed_has_no_effect",
                            format!(
                                "attempt {id} produced physical effect despite refusal/suppression"
                            ),
                        )
                        .with_attempt(Some(*id)));
                    }
                    if charged && !a.forwarded {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "forward_before_effect",
                            format!("attempt {id} produced effect without forward witness"),
                        )
                        .with_attempt(Some(*id)));
                    }
                    a.effect_seen = true;
                    a.effect_ok = *ok;
                }

                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;

                // Validate conditional semantics against pinned InMemory behavior
                let existing = branch.inventory.get(path);
                match mode {
                    PutModeRecord::Create => {
                        let expected_ok = existing.is_none();
                        if *ok != expected_ok {
                            return Err(CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "conditional_create_semantics",
                                format!(
                                    "path {path}: existing={} but ok={ok} (err={error_class:?})",
                                    existing.is_some()
                                ),
                            )
                            .with_attempt(*attempt_id));
                        }
                        if !ok && error_class.as_deref() != Some("AlreadyExists") {
                            return Err(CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "conditional_create_error_class",
                                format!("expected AlreadyExists, got {error_class:?}"),
                            )
                            .with_attempt(*attempt_id));
                        }
                    }
                    PutModeRecord::Update { e_tag, .. } => {
                        let matches = match (existing, e_tag) {
                            (Some(entry), Some(req)) => {
                                entry.e_tag.as_deref() == Some(req.as_str())
                            }
                            (Some(_), None) => true,
                            (None, _) => false,
                        };
                        if *ok != matches {
                            return Err(CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "conditional_update_semantics",
                                format!("path {path}: expected ok={matches}, got {ok}"),
                            )
                            .with_attempt(*attempt_id));
                        }
                    }
                    PutModeRecord::Overwrite => {
                        if !ok {
                            return Err(CheckFailure::new(
                                VerdictClass::CheckerFailure,
                                ev.ordinal,
                                ev.branch,
                                "overwrite_succeeds",
                                format!("path {path}: overwrite failed with {error_class:?}"),
                            )
                            .with_attempt(*attempt_id));
                        }
                    }
                }

                if *ok {
                    put_summary.effect_ok += 1;
                    put_summary.effect_ok_bytes += bytes;
                    let prev_sz = branch
                        .inventory
                        .insert(
                            path.clone(),
                            ObjectEntry {
                                size: *bytes,
                                payload_hash: payload_hash.clone(),
                                e_tag: returned_e_tag.clone(),
                            },
                        )
                        .map(|e| e.size);
                    branch.total_bytes = branch
                        .total_bytes
                        .saturating_sub(prev_sz.unwrap_or(0))
                        .saturating_add(*bytes);
                    branch.mutation_gen += 1;
                    // Mirror into isolated branch-local InMemory replay store
                    branch
                        .store
                        .put(
                            &StorePath::from(path.as_str()),
                            PutPayload::from(raw.clone()),
                        )
                        .await
                        .map_err(|e| {
                            CheckFailure::new(
                                VerdictClass::Incomplete,
                                ev.ordinal,
                                ev.branch,
                                "replay_store_put",
                                e.to_string(),
                            )
                        })?;

                    // Check WAL ordering & decode when applicable
                    if let Some(wal_id) = parse_wal_id(path) {
                        if let Some(prefix) = db_prefix_from_path(path) {
                            let wal_reader = WalReader::new(prefix, branch.store.clone());
                            let wal_file = wal_reader.get(wal_id);
                            let mut iter = wal_file.iterator().await.map_err(|e| {
                                CheckFailure::new(
                                    VerdictClass::Incomplete,
                                    ev.ordinal,
                                    ev.branch,
                                    "wal_decode",
                                    format!("failed decoding WAL {wal_id}: {e}"),
                                )
                            })?;
                            let mut fresh_pairs = BTreeSet::new();
                            let mut fresh_vals = BTreeMap::new();
                            let mut saw_seq = None;
                            while let Some(row) = iter.next().await.map_err(|e| {
                                CheckFailure::new(
                                    VerdictClass::Incomplete,
                                    ev.ordinal,
                                    ev.branch,
                                    "wal_iter",
                                    format!("failed iterating WAL {wal_id}: {e}"),
                                )
                            })? {
                                saw_seq = Some(row.seq);
                                if row.key.as_ref() == b"owner" {
                                    continue;
                                }
                                let pair = (row.seq, row.key.to_vec());
                                let kind_bytes = match row.value {
                                    ValueDeletable::Value(v) => RowKindBytes::Value(v.to_vec()),
                                    ValueDeletable::Tombstone => RowKindBytes::Tombstone,
                                    ValueDeletable::Merge(_) => {
                                        return Err(CheckFailure::new(
                                            VerdictClass::Incomplete,
                                            ev.ordinal,
                                            ev.branch,
                                            "unsupported_merge_op",
                                            "unexpected merge operand in WAL",
                                        ));
                                    }
                                };
                                fresh_pairs.insert(pair.clone());
                                fresh_vals.insert(pair, kind_bytes);
                            }

                            if charged
                                && !fresh_pairs.is_empty()
                                && branch.submitted_expected_seq.is_none()
                            {
                                return Err(CheckFailure::new(
                                    VerdictClass::SafetyFailure,
                                    ev.ordinal,
                                    ev.branch,
                                    "submitted_before_wal_effect",
                                    format!(
                                        "WAL {wal_id} effected non-owner rows without prior VersionSubmitted"
                                    ),
                                ));
                            }

                            if charged && !fresh_pairs.is_empty() {
                                branch.observed_cuts += 1;
                                let cut = branch.observed_cuts;
                                if overlay
                                    .and_then(|o| o.omit_one_new_pair_at_append)
                                    .is_some_and(|c| c == cut)
                                {
                                    let mut altered = branch.selected.clone();
                                    altered.extend(fresh_pairs.iter().skip(1).cloned());
                                    let prev = branch.selected.clone();
                                    let mut merged_vals = fresh_vals.clone();
                                    for (k, v) in &branch.ever_written {
                                        merged_vals.entry(k.clone()).or_insert_with(|| v.clone());
                                    }
                                    check_identity_transition(
                                        ev.ordinal,
                                        ev.branch,
                                        saw_seq,
                                        charged,
                                        &TransitionKind::FreshAppend { cut },
                                        &prev,
                                        &altered,
                                        &fresh_pairs,
                                        &merged_vals,
                                        &mut branch.ever_written,
                                        &mut branch.vanished,
                                        branch.remaining_balance,
                                        &mut branch.pending_debit,
                                    )?;
                                }

                                let mut curr = branch.selected.clone();
                                curr.extend(fresh_pairs.iter().cloned());
                                if overlay
                                    .and_then(|o| o.reinsert_vanished_at_wal_seq)
                                    .is_some_and(|s| saw_seq == Some(s))
                                    && let Some(dead) = branch.vanished.iter().next().cloned()
                                {
                                    curr.insert(dead);
                                }
                                let mut merged_vals = fresh_vals.clone();
                                for (k, v) in &branch.ever_written {
                                    merged_vals.entry(k.clone()).or_insert_with(|| v.clone());
                                }
                                if !is_interrupted {
                                    oracle::validate_h0_append_classes(cut, &fresh_pairs).map_err(
                                        |msg| {
                                            CheckFailure::new(
                                                VerdictClass::FailedHistory,
                                                ev.ordinal,
                                                ev.branch,
                                                "oracle_append_classes",
                                                msg,
                                            )
                                            .with_revision(saw_seq)
                                        },
                                    )?;
                                }
                                check_identity_transition(
                                    ev.ordinal,
                                    ev.branch,
                                    saw_seq,
                                    charged,
                                    &TransitionKind::FreshAppend { cut },
                                    &branch.selected.clone(),
                                    &curr,
                                    &fresh_pairs,
                                    &merged_vals,
                                    &mut branch.ever_written,
                                    &mut branch.vanished,
                                    branch.remaining_balance,
                                    &mut branch.pending_debit,
                                )?;
                                branch.charged_a.extend(fresh_pairs.iter().cloned());
                                branch.selected = curr;
                            }
                        }
                    }

                    // Decode manifest revisions and classify topology transitions
                    if let Some(mrev) = parse_manifest_rev(path)
                        && let Some(prefix) = db_prefix_from_path(path)
                    {
                        let admin = Admin::builder(prefix, branch.store.clone()).build();
                        let manifest = admin
                            .read_manifest(Some(mrev))
                            .await
                            .map_err(|e| {
                                CheckFailure::new(
                                    VerdictClass::Incomplete,
                                    ev.ordinal,
                                    ev.branch,
                                    "manifest_decode",
                                    format!("failed decoding manifest {mrev}: {e}"),
                                )
                            })?
                            .ok_or_else(|| {
                                CheckFailure::new(
                                    VerdictClass::Incomplete,
                                    ev.ordinal,
                                    ev.branch,
                                    "manifest_decode",
                                    format!("manifest {mrev} not found in replay store"),
                                )
                            })?;

                        let new_l0: Vec<String> = manifest
                            .l0()
                            .iter()
                            .map(|v| v.sst.id.value().to_string())
                            .collect();
                        let new_l0_views: Vec<(String, String)> = manifest
                            .l0()
                            .iter()
                            .map(|v| (v.id.to_string(), v.sst.id.value().to_string()))
                            .collect();
                        let new_runs: Vec<String> = manifest
                            .compacted()
                            .iter()
                            .flat_map(|r| {
                                r.sst_views().iter().map(|v| v.sst.id.value().to_string())
                            })
                            .collect();
                        let new_replay_after = manifest.replay_after_wal_id();

                        let is_compaction = !new_runs.is_empty()
                            && (new_runs != branch.current_manifest_run_ids
                                || new_l0.len() < branch.current_manifest_l0_ids.len());
                        let is_flush = new_replay_after > branch.current_replay_after_wal_id
                            || new_l0.len() > branch.current_manifest_l0_ids.len();

                        let transition = if is_compaction {
                            if branch.current_manifest_l0_ids.len() >= 4 {
                                branch.saw_four_l0_replacement = true;
                            }
                            let new_view_ids: BTreeSet<&str> =
                                new_l0_views.iter().map(|(vid, _)| vid.as_str()).collect();
                            let absorbed: Vec<&(String, String)> = branch
                                .current_manifest_l0_views
                                .iter()
                                .filter(|(vid, _)| !new_view_ids.contains(vid.as_str()))
                                .collect();
                            let absorbed_views: BTreeSet<String> =
                                absorbed.iter().map(|(vid, _)| vid.clone()).collect();
                            if let Some((newest_vid, newest_sst)) = absorbed.first() {
                                let view_marker = manifest
                                    .last_compacted_l0_sst_view_id()
                                    .map(|u| u.to_string());
                                if view_marker.as_deref() != Some(newest_vid.as_str()) {
                                    return Err(CheckFailure::new(
                                        VerdictClass::SafetyFailure,
                                        ev.ordinal,
                                        ev.branch,
                                        "v2_marker_matches_newest_absorbed_view",
                                        format!(
                                            "manifest {mrev}: last_compacted_l0_sst_view_id={view_marker:?}, expected newest absorbed view {newest_vid} (sst={newest_sst})"
                                        ),
                                    )
                                    .with_revision(Some(mrev)));
                                }
                                if let Some(phys_marker) = manifest.last_compacted_l0_sst_id()
                                    && phys_marker.to_string() != *newest_sst
                                {
                                    return Err(CheckFailure::new(
                                        VerdictClass::SafetyFailure,
                                        ev.ordinal,
                                        ev.branch,
                                        "v1_physical_marker_matches_mapped_sst",
                                        format!(
                                            "manifest {mrev}: last_compacted_l0_sst_id={phys_marker}, expected mapped sst {newest_sst}"
                                        ),
                                    )
                                    .with_revision(Some(mrev)));
                                }
                                branch.v2_marker_checks += 1;
                            }
                            if !charged {
                                h2_job_replacements += 1;
                                if h2_job_replacements == 2 {
                                    j2_run_handles = Some(new_runs.clone());
                                }
                                if h2_job_replacements == 3
                                    && overlay.is_some_and(|o| o.swap_j3_run_handles_to_j2)
                                    && let Some(j2) = &j2_run_handles
                                    && j2 != &new_runs
                                {
                                    return Err(CheckFailure::new(
                                        VerdictClass::SafetyFailure,
                                        ev.ordinal,
                                        ev.branch,
                                        "wrong_run_handles_at_equal_cardinality",
                                        format!(
                                            "J3 run handles mismatch: expected {new_runs:?}, overlay substituted {j2:?}"
                                        ),
                                    )
                                    .with_revision(Some(mrev)));
                                }
                            }
                            TransitionKind::CompactionReplacement { absorbed_views }
                        } else if is_flush
                            && (!branch.current_manifest_l0_ids.is_empty()
                                || !branch.current_manifest_run_ids.is_empty())
                        {
                            TransitionKind::MemtableFlush
                        } else {
                            TransitionKind::MetadataOnly
                        };

                        if charged {
                            // Decode selected SST rows + replayable WAL suffix using branch-local store
                            let sst_reader =
                                SstReader::new(prefix, branch.store.clone(), None, None);
                            let mut curr_selected = BTreeSet::new();
                            let mut curr_vals = BTreeMap::new();
                            for view in manifest.all_sst_views() {
                                let sst_id_str = view.sst.id.value().to_string();
                                let sst_path = format!("{prefix}/compacted/{sst_id_str}.sst");
                                let cache_key = branch
                                    .inventory
                                    .get(&sst_path)
                                    .map(|e| (sst_path.clone(), e.payload_hash.clone()));
                                if let Some(ck) = &cache_key
                                    && let Some(cached) = branch.decode_cache.get(ck)
                                {
                                    for (p, v) in cached {
                                        curr_selected.insert(p.clone());
                                        curr_vals.insert(p.clone(), v.clone());
                                    }
                                    continue;
                                }
                                let file = sst_reader.open(view.sst.id.value()).await.map_err(|e| {
                                    CheckFailure::new(
                                        VerdictClass::Incomplete,
                                        ev.ordinal,
                                        ev.branch,
                                        "selected_sst_open",
                                        format!(
                                            "manifest {mrev}: failed opening selected SST {sst_id_str}: {e}"
                                        ),
                                    )
                                    .with_revision(Some(mrev))
                                })?;
                                let mut decoded = BTreeMap::new();
                                let idx_len = file
                                    .index()
                                    .await
                                    .map_err(|e| {
                                        CheckFailure::new(
                                            VerdictClass::Incomplete,
                                            ev.ordinal,
                                            ev.branch,
                                            "sst_index",
                                            e.to_string(),
                                        )
                                    })?
                                    .len();
                                for i in 0..idx_len {
                                    let block = file.read_block(i).await.map_err(|e| {
                                        CheckFailure::new(
                                            VerdictClass::Incomplete,
                                            ev.ordinal,
                                            ev.branch,
                                            "sst_block",
                                            e.to_string(),
                                        )
                                    })?;
                                    for row in block {
                                        if row.key.as_ref() == b"owner" {
                                            continue;
                                        }
                                        let kb = match row.value {
                                            ValueDeletable::Value(v) => {
                                                RowKindBytes::Value(v.to_vec())
                                            }
                                            ValueDeletable::Tombstone => RowKindBytes::Tombstone,
                                            ValueDeletable::Merge(_) => {
                                                return Err(CheckFailure::new(
                                                    VerdictClass::Incomplete,
                                                    ev.ordinal,
                                                    ev.branch,
                                                    "unsupported_merge_op",
                                                    "unexpected merge in SST",
                                                ));
                                            }
                                        };
                                        decoded.insert((row.seq, row.key.to_vec()), kb);
                                    }
                                }
                                for (p, v) in &decoded {
                                    curr_selected.insert(p.clone());
                                    curr_vals.insert(p.clone(), v.clone());
                                }
                                if let Some(ck) = cache_key {
                                    branch.decode_cache.insert(ck, decoded);
                                }
                            }

                            // Include WAL rows above replay_after_wal_id
                            let wal_reader = WalReader::new(prefix, branch.store.clone());
                            let files = wal_reader
                                .list((new_replay_after + 1)..)
                                .await
                                .map_err(|e| {
                                    CheckFailure::new(
                                        VerdictClass::Incomplete,
                                        ev.ordinal,
                                        ev.branch,
                                        "wal_suffix_list",
                                        format!(
                                            "manifest {mrev}: failed listing WAL suffix above {new_replay_after}: {e}"
                                        ),
                                    )
                                    .with_revision(Some(mrev))
                                })?;
                            for wf in files {
                                let mut it = wf.iterator().await.map_err(|e| {
                                    CheckFailure::new(
                                        VerdictClass::Incomplete,
                                        ev.ordinal,
                                        ev.branch,
                                        "wal_suffix_iter",
                                        format!(
                                            "manifest {mrev}: failed opening WAL iterator: {e}"
                                        ),
                                    )
                                    .with_revision(Some(mrev))
                                })?;
                                while let Some(row) = it.next().await.map_err(|e| {
                                    CheckFailure::new(
                                        VerdictClass::Incomplete,
                                        ev.ordinal,
                                        ev.branch,
                                        "wal_suffix_next",
                                        format!("manifest {mrev}: failed reading WAL row: {e}"),
                                    )
                                    .with_revision(Some(mrev))
                                })? {
                                    if row.key.as_ref() == b"owner" {
                                        continue;
                                    }
                                    let kb = match row.value {
                                        ValueDeletable::Value(v) => RowKindBytes::Value(v.to_vec()),
                                        ValueDeletable::Tombstone => RowKindBytes::Tombstone,
                                        ValueDeletable::Merge(_) => {
                                            return Err(CheckFailure::new(
                                                VerdictClass::Incomplete,
                                                ev.ordinal,
                                                ev.branch,
                                                "unsupported_merge_op",
                                                "unexpected merge operand in WAL suffix",
                                            ));
                                        }
                                    };
                                    curr_selected.insert((row.seq, row.key.to_vec()));
                                    curr_vals.insert((row.seq, row.key.to_vec()), kb);
                                }
                            }

                            if overlay
                                .and_then(|o| o.omit_older_pair_at_manifest_rev)
                                .is_some_and(|r| r == mrev)
                                && let Some(older) = curr_selected.iter().next().cloned()
                            {
                                curr_selected.remove(&older);
                            }

                            // Only enforce identity comparison against decoded manifest once
                            // we have at least one decoded row (first empty manifest is metadata-only).
                            if !curr_selected.is_empty() || !branch.selected.is_empty() {
                                let eff_transition = transition;
                                check_identity_transition(
                                    ev.ordinal,
                                    ev.branch,
                                    Some(mrev),
                                    charged,
                                    &eff_transition,
                                    &branch.selected.clone(),
                                    &curr_selected,
                                    &BTreeSet::new(),
                                    &curr_vals,
                                    &mut branch.ever_written,
                                    &mut branch.vanished,
                                    branch.remaining_balance,
                                    &mut branch.pending_debit,
                                )?;
                                branch.selected = curr_selected;
                            }
                        }

                        branch.current_manifest_rev = Some(mrev);
                        branch.current_manifest_l0_ids = new_l0;
                        branch.current_manifest_l0_views = new_l0_views;
                        branch.current_manifest_run_ids = new_runs;
                        branch.current_replay_after_wal_id = new_replay_after;
                    }

                    if let Some(jrev) = parse_jobs_rev(path) {
                        branch.current_jobs_rev = Some(jrev);
                    }
                } else {
                    put_summary.effect_failed += 1;
                    put_summary.effect_failed_bytes += bytes;
                }
            }
            EventKind::PutConfirm {
                attempt_id,
                control,
                bytes,
                before_objects,
                before_bytes,
                after_objects,
                after_bytes,
                denied,
                ..
            } => {
                let a = attempts.get_mut(attempt_id).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_attempt",
                        format!("confirm for unknown attempt {attempt_id}"),
                    )
                })?;
                if !a.effect_ok {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "confirm_requires_effect_ok",
                        format!("attempt {attempt_id} confirmed without successful effect"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if !denied {
                    let do_ = after_objects
                        .checked_sub(*before_objects)
                        .unwrap_or(u64::MAX);
                    let db_ = after_bytes.checked_sub(*before_bytes).unwrap_or(u64::MAX);
                    if do_ != 1 || db_ != *bytes {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "confirm_delta",
                            format!(
                                "attempt {attempt_id}: expected confirm delta (1,{bytes}), got ({do_},{db_})"
                            ),
                        ));
                    }
                }
                a.confirmed = true;
                put_summary.confirmed += 1;
                put_summary.confirmed_bytes += bytes;
                if *control {
                    put_summary.control_confirmed += 1;
                    put_summary.control_confirmed_bytes += bytes;
                } else {
                    put_summary.work_confirmed += 1;
                    put_summary.work_confirmed_bytes += bytes;
                }
            }
            EventKind::PutTerminal { attempt_id, ok, .. } => {
                let a = attempts.get_mut(attempt_id).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_attempt",
                        format!("terminal for unknown attempt {attempt_id}"),
                    )
                })?;
                if charged && a.effect_ok && !a.confirmed {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "successful_charged_put_confirmed",
                        format!(
                            "charged attempt {attempt_id} succeeded physically without confirmation"
                        ),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if a.effect_seen && a.effect_ok != *ok {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "terminal_matches_effect",
                        format!(
                            "attempt {attempt_id}: effect_ok={} != terminal_ok={ok}",
                            a.effect_ok
                        ),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                a.terminal_seen = true;
                a.terminal_ok = *ok;
            }
            EventKind::PutSuppressed {
                attempt_id, path, ..
            } => {
                let a = attempts.get_mut(attempt_id).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_attempt",
                        format!("suppression for unknown attempt {attempt_id}"),
                    )
                    .with_attempt(Some(*attempt_id))
                })?;
                if a.branch != ev.branch {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "suppression_branch_matches",
                        format!(
                            "attempt {attempt_id} belongs to branch {}, suppressed on branch {}",
                            a.branch, ev.branch
                        ),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if a.path != *path {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "suppression_path_matches",
                        format!(
                            "attempt {attempt_id} path '{}' != suppressed path '{path}'",
                            a.path
                        ),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if a.suppressed {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "suppression_not_duplicate",
                        format!("attempt {attempt_id} suppressed more than once"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if a.terminal_seen {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "suppression_before_terminal",
                        format!("attempt {attempt_id} suppressed after terminal event"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if a.effect_seen {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "suppression_before_effect",
                        format!("attempt {attempt_id} suppressed after physical effect"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                if charged && (a.precheck_refused || !a.charge_accepted) {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "suppression_requires_admitted_attempt",
                        format!("attempt {attempt_id} suppressed without accepted admission"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
                a.suppressed = true;
                put_summary.suppressed += 1;
                if charged && !sealed && !is_interrupted {
                    return Err(CheckFailure::new(
                        VerdictClass::Incomplete,
                        ev.ordinal,
                        ev.branch,
                        "no_admitted_suppression",
                        format!("admitted attempt {attempt_id} was suppressed"),
                    )
                    .with_attempt(Some(*attempt_id)));
                }
            }
            EventKind::ReadListDenial { op, path, reason } => {
                if charged && !sealed {
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "no_read_list_denial",
                        format!("terminal {op} denial on {path:?}: {reason}"),
                    ));
                }
            }
            EventKind::DeleteAdmission { .. } => {}
            EventKind::DeleteEffect {
                path,
                ok,
                removed_size,
                ..
            } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                if *ok {
                    let actual_removed = branch.inventory.remove(path).map(|e| e.size);
                    if actual_removed != *removed_size {
                        return Err(CheckFailure::new(
                            VerdictClass::CheckerFailure,
                            ev.ordinal,
                            ev.branch,
                            "delete_inventory_delta",
                            format!(
                                "path {path}: expected removed={actual_removed:?}, recorded={removed_size:?}"
                            ),
                        ));
                    }
                    if let Some(sz) = actual_removed {
                        branch.total_bytes = branch.total_bytes.saturating_sub(sz);
                        branch.mutation_gen += 1;
                    }
                    let _ = branch.store.delete(&StorePath::from(path.as_str())).await;
                }
            }
            EventKind::VersionReserved {
                before,
                delta,
                after,
                accepted,
                ..
            } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                branch.data_reservation_count += 1;
                if overlay.is_some_and(|o| o.omit_first_data_reservation)
                    && branch.data_reservation_count == 2
                {
                    // Simulate omitted reservation: do NOT record pending_debit!
                    continue;
                }
                if *accepted {
                    if branch.pending_debit != 0 {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "no_overlapping_reservation",
                            format!(
                                "new reservation with pending_debit={}",
                                branch.pending_debit
                            ),
                        ));
                    }
                    if *before != branch.remaining_balance {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "reservation_before_balance",
                            format!("expected before={}, got {before}", branch.remaining_balance),
                        ));
                    }
                    let expected_after = before.checked_sub(*delta).unwrap_or(usize::MAX);
                    if *after != expected_after {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "reservation_after_balance",
                            format!("expected after={expected_after}, got {after}"),
                        ));
                    }
                    branch.remaining_balance = *after;
                    branch.pending_debit = *delta;
                }
            }
            EventKind::VersionSubmitted { expected_seq } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                if charged
                    && !is_interrupted
                    && branch.pending_debit == 0
                    && branch.data_reservation_count >= 1
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "submitted_has_reservation",
                        format!("VersionSubmitted({expected_seq:?}) with pending_debit == 0"),
                    ));
                }
                branch.submitted_expected_seq = *expected_seq;
                branch.handle_seq = None;
            }
            EventKind::VersionHandle {
                expected_seq,
                handle_seq: hseq,
                error,
            } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                if let Some(err) = error {
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "version_handle_ok",
                        format!("Db::write failed: {err}"),
                    ));
                }
                if expected_seq.is_some() && *expected_seq != *hseq {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "expected_matches_handle_seq",
                        format!("expected {expected_seq:?}, handle returned {hseq:?}"),
                    ));
                }
                branch.handle_seq = *hseq;
            }
            EventKind::VersionDurable { seq, error } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                if let Some(err) = error {
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "version_durable_ok",
                        format!("durability failed at seq {seq}: {err}"),
                    ));
                }
                if let Some(h) = branch.handle_seq
                    && h != *seq
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "handle_matches_durable_seq",
                        format!("handle seq {h} != durable seq {seq}"),
                    ));
                }
                if charged && branch.pending_debit != 0 {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "pending_zero_at_durable",
                        format!(
                            "seq {seq} durable with unbound pending_debit={}",
                            branch.pending_debit
                        ),
                    ));
                }
                branch.submitted_expected_seq = None;
                branch.handle_seq = None;
            }
            EventKind::VersionCallerOutcome { seq, ok, error } => {
                if !ok {
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "version_caller_ok",
                        format!("caller check failed at seq {seq}: {error:?}"),
                    ));
                }
            }
            EventKind::Fork {
                parent_branch,
                child_branch,
                inventory_hash: recorded_hash,
                object_count,
                total_bytes,
                ..
            } => {
                if branches.contains_key(child_branch) {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "unique_child_branch",
                        format!("child branch {child_branch} already exists"),
                    ));
                }
                let parent = branches.get(parent_branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_parent_branch",
                        format!("missing parent branch {parent_branch}"),
                    )
                })?;
                // Strict A.0 mode requires no open attempts on parent at fork.
                // Interrupted mode allows a cut fork while an attempt is held/suppressed
                // or unconfirmed, and isolates subsequent parent cleanup on parent_branch.
                if !is_interrupted
                    && attempts
                        .values()
                        .any(|a| a.branch == *parent_branch && !a.terminal_seen && !a.suppressed)
                {
                    return Err(CheckFailure::new(
                        VerdictClass::Incomplete,
                        ev.ordinal,
                        ev.branch,
                        "no_open_attempts_at_fork",
                        format!("parent branch {parent_branch} had open attempts at fork"),
                    ));
                }
                let actual_hash = inventory_hash(&parent.inventory);
                if &actual_hash != recorded_hash
                    || parent.inventory.len() != *object_count
                    || parent.total_bytes != *total_bytes
                {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "fork_inventory_matches_parent",
                        format!(
                            "parent inv mismatch: ({}, {}) vs ({}, {})",
                            parent.inventory.len(),
                            parent.total_bytes,
                            object_count,
                            total_bytes
                        ),
                    ));
                }
                let child = parent.fork_child(*parent_branch);
                if is_interrupted {
                    for (id, att) in &attempts {
                        if att.branch == *parent_branch && !att.terminal_seen {
                            let mut inherited = att.clone();
                            // The gate-held attempt was marked suppressed for the child fork
                            // right before release; parent teardown continues its own lifecycle.
                            inherited.suppressed = false;
                            if inherited.charge_accepted && !inherited.confirmed {
                                parent_inherited_admitted += 1;
                            }
                            parent_attempts.insert(*id, inherited);
                        }
                    }
                    if let Some(p_mut) = branches.get_mut(parent_branch) {
                        p_mut.forked_parent_cleanup = true;
                    }
                }
                branches.insert(*child_branch, child);
            }
            EventKind::ColdReset {
                predecessor_epoch,
                new_epoch,
                baseline_e0,
                r0,
                retired_from_a,
                closed_unbound_b,
                cut,
                ..
            } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                if !is_interrupted {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_requires_interrupted_mode",
                        "ColdReset event encountered in StrictA0 mode",
                    ));
                }
                if branch.forked_from.is_none() {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_requires_fork_provenance",
                        "ColdReset requires isolated forked branch provenance",
                    ));
                }
                if *predecessor_epoch == 0 {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_valid_predecessor_epoch",
                        "ColdReset predecessor_epoch must be >= 1",
                    ));
                }
                let expected_new_epoch = predecessor_epoch.checked_add(1).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_epoch_increments",
                        "ColdReset predecessor_epoch overflowed",
                    )
                })?;
                if *new_epoch != expected_new_epoch {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_epoch_increments",
                        format!(
                            "claimed new_epoch={new_epoch} != predecessor_epoch+1={expected_new_epoch}"
                        ),
                    ));
                }
                if let Some(prev_epoch) = branch.current_epoch
                    && *predecessor_epoch < prev_epoch
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_epoch_monotonic",
                        format!(
                            "predecessor_epoch={predecessor_epoch} < current_epoch={prev_epoch}"
                        ),
                    ));
                }
                if *cut != branch.observed_cuts {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_cut_matches",
                        format!(
                            "claimed cut={cut} != observed_cuts={}",
                            branch.observed_cuts
                        ),
                    ));
                }
                // Finality check: every pre-reset attempt must be terminal, suppressed, or
                // an effected-but-unconfirmed lost-reply PUT (L3).
                let parent_id = branch.forked_from;
                for (id, a) in &attempts {
                    if a.branch != ev.branch && Some(a.branch) != parent_id {
                        continue;
                    }
                    let lost_reply_ok = a.effect_seen && a.effect_ok && !a.confirmed;
                    if !a.terminal_seen && !a.suppressed && !lost_reply_ok {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "cold_reset_attempt_finality",
                            format!("attempt {id} ({}) lacked finality before ColdReset", a.path),
                        )
                        .with_attempt(Some(*id)));
                    }
                }
                let expected_e0 = branch.selected.len();
                if *baseline_e0 != expected_e0 {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_baseline_matches_selected",
                        format!("claimed E0={baseline_e0} != selected={expected_e0}"),
                    ));
                }
                if !branch.selected.is_subset(&branch.charged_a) {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_e0_subset_a",
                        "baseline E0 contains identities not charged in A",
                    ));
                }
                let expected_r0 = oracle::H0_INITIAL_BALANCE
                    .checked_sub(*baseline_e0)
                    .unwrap_or(usize::MAX);
                if *r0 != expected_r0 {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_r0_matches_baseline",
                        format!("claimed R0={r0} != 8192 - E0 = {expected_r0}"),
                    ));
                }
                if *closed_unbound_b != branch.pending_debit {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_closed_b_matches",
                        format!(
                            "claimed closed_unbound_b={closed_unbound_b} != pending_debit={}",
                            branch.pending_debit
                        ),
                    ));
                }
                let to_retire: BTreeSet<_> = branch
                    .charged_a
                    .difference(&branch.selected)
                    .cloned()
                    .collect();
                if *retired_from_a != to_retire.len() {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "cold_reset_retired_count_matches",
                        format!(
                            "claimed retired_from_a={retired_from_a} != |A - E0| = {}",
                            to_retire.len()
                        ),
                    ));
                }
                branch.retired.extend(to_retire);
                branch.charged_a = branch.selected.clone();
                branch.remaining_balance = *r0;
                branch.pending_debit = 0;
                branch.submitted_expected_seq = None;
                branch.handle_seq = None;
                branch.current_epoch = Some(*new_epoch);
                branch.cold_resets += 1;
            }
            EventKind::MeasuredEnd {
                label,
                remaining_balance: claimed_rem,
                inventory_hash: recorded_hash,
                object_count,
                total_bytes,
                ..
            } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                let actual_hash = inventory_hash(&branch.inventory);
                if &actual_hash != recorded_hash
                    || branch.inventory.len() != *object_count
                    || branch.total_bytes != *total_bytes
                {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "measured_end_inventory_matches",
                        format!("endpoint {label}: inventory hash/count/bytes mismatch"),
                    ));
                }
                if let Some(rem) = claimed_rem
                    && *rem != branch.remaining_balance
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "measured_end_balance_matches",
                        format!(
                            "endpoint {label}: claimed {rem}, replay has {}",
                            branch.remaining_balance
                        ),
                    ));
                }
                branch.measured_end_seen = true;
                measured_ends.push((ev.branch, label.clone()));
            }
            EventKind::BudgetSnapshot { .. } | EventKind::CleanupNote { .. } => {}
            EventKind::Sealed {
                outcome,
                remaining_balance: sealed_rem,
                inventory_hash: sealed_hash,
                object_count,
                total_bytes,
                ..
            } => {
                let branch = branches.get_mut(&ev.branch).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "known_branch",
                        format!("unknown branch {}", ev.branch),
                    )
                })?;
                let actual_hash = inventory_hash(&branch.inventory);
                if &actual_hash != sealed_hash
                    || branch.inventory.len() != *object_count
                    || branch.total_bytes != *total_bytes
                {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "sealed_inventory_matches",
                        "sealed inventory hash/count/bytes mismatch",
                    ));
                }
                if let Some(rem) = sealed_rem
                    && *rem != branch.remaining_balance
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "sealed_balance_matches",
                        format!(
                            "sealed balance {rem} != replay {}",
                            branch.remaining_balance
                        ),
                    ));
                }
                if outcome != "pass" {
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "sealed_outcome_pass",
                        format!("history sealed with outcome: {outcome}"),
                    ));
                }
                branch.sealed = true;
                if ev.branch == focus_branch {
                    sealed = true;
                }
            }
        }
    }

    if !sealed {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            expected_ordinal.saturating_sub(1),
            focus_branch,
            "terminal_sealed_witness",
            "trace ended without Sealed witness",
        ));
    }

    // Require zero unresolved attempts on the focus branch (and on all branches in StrictA0 mode).
    for (id, a) in &attempts {
        if is_interrupted && a.branch != focus_branch {
            continue;
        }
        if !a.terminal_seen && !a.suppressed {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                expected_ordinal.saturating_sub(1),
                a.branch,
                "no_unresolved_attempts",
                format!("attempt {id} ({}) remained open at seal", a.path),
            )
            .with_attempt(Some(*id)));
        }
    }

    let focus = branches.get(&focus_branch).ok_or_else(|| {
        CheckFailure::new(
            VerdictClass::CheckerFailure,
            expected_ordinal.saturating_sub(1),
            focus_branch,
            "known_focus_branch",
            format!("missing focus branch {focus_branch}"),
        )
    })?;

    // Scoped PUT reconciliation for charged histories.
    // StrictA0 reconciles all attempts globally; Interrupted reconciles focus branch
    // (allowing an effected-but-unconfirmed lost-reply PUT resolved by ColdReset)
    // AND parent teardown independently.
    if charged {
        if !is_interrupted {
            let gap = put_summary.admitted.checked_sub(
                put_summary.confirmed + put_summary.effect_failed + put_summary.suppressed,
            );
            if gap != Some(0) {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    expected_ordinal.saturating_sub(1),
                    0,
                    "put_dispatch_confirmation_reconciliation",
                    format!(
                        "admitted({}) != confirmed({}) + failed({}) + suppressed({})",
                        put_summary.admitted,
                        put_summary.confirmed,
                        put_summary.effect_failed,
                        put_summary.suppressed
                    ),
                ));
            }
        } else {
            let lost_reply_resolved = attempts
                .values()
                .filter(|a| a.charge_accepted && a.effect_seen && a.effect_ok && !a.confirmed)
                .count() as u64;
            let expected_accounted = put_summary.confirmed
                + put_summary.effect_failed
                + put_summary.suppressed
                + lost_reply_resolved;
            if put_summary.admitted != expected_accounted {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    expected_ordinal.saturating_sub(1),
                    focus_branch,
                    "put_dispatch_confirmation_reconciliation",
                    format!(
                        "interrupted focus admitted({}) != confirmed({}) + failed({}) + suppressed({}) + lost_reply({})",
                        put_summary.admitted,
                        put_summary.confirmed,
                        put_summary.effect_failed,
                        put_summary.suppressed,
                        lost_reply_resolved
                    ),
                ));
            }
            if lost_reply_resolved > 0 && focus.cold_resets == 0 {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    expected_ordinal.saturating_sub(1),
                    focus_branch,
                    "lost_reply_requires_cold_reset",
                    format!(
                        "{lost_reply_resolved} lost-reply PUT(s) unconfirmed without ColdReset"
                    ),
                ));
            }
            // Independently reconcile parent teardown attempts.
            for (id, a) in &parent_attempts {
                if !a.terminal_seen {
                    return Err(CheckFailure::new(
                        VerdictClass::Incomplete,
                        expected_ordinal.saturating_sub(1),
                        a.branch,
                        "parent_teardown_no_unresolved_attempts",
                        format!("parent teardown attempt {id} ({}) remained open", a.path),
                    )
                    .with_attempt(Some(*id)));
                }
            }
            let parent_expected_admitted =
                parent_teardown_summary.admitted + parent_inherited_admitted;
            if parent_expected_admitted
                != parent_teardown_summary.confirmed + parent_teardown_summary.effect_failed
            {
                return Err(CheckFailure::new(
                    VerdictClass::SafetyFailure,
                    expected_ordinal.saturating_sub(1),
                    0,
                    "parent_teardown_put_reconciliation",
                    format!(
                        "parent teardown admitted({}+inherited {}) != confirmed({}) + failed({})",
                        parent_teardown_summary.admitted,
                        parent_inherited_admitted,
                        parent_teardown_summary.confirmed,
                        parent_teardown_summary.effect_failed
                    ),
                ));
            }
        }
    }
    if charged && focus.pending_debit != 0 {
        return Err(CheckFailure::new(
            VerdictClass::SafetyFailure,
            expected_ordinal.saturating_sub(1),
            focus_branch,
            "pending_zero_at_seal",
            format!("seal reached with pending_debit={}", focus.pending_debit),
        ));
    }

    let branch_inventories = branches
        .iter()
        .map(|(k, v)| {
            (
                *k,
                (
                    v.inventory.len(),
                    v.total_bytes,
                    inventory_hash(&v.inventory),
                ),
            )
        })
        .collect();

    Ok(ReplayReport {
        history: history.to_owned(),
        charged,
        event_count: events.len(),
        put_summary,
        remaining_balance: charged.then_some(focus.remaining_balance),
        ever_written_count: focus.ever_written.len(),
        charged_a_count: focus.charged_a.len(),
        retired_count: focus.retired.len(),
        cold_resets: focus.cold_resets,
        parent_cleanup_events_isolated,
        parent_teardown_summary: parent_teardown_seen.then_some(parent_teardown_summary),
        vanished_count: focus.vanished.len(),
        final_selected_count: focus.selected.len(),
        measured_ends,
        branch_inventories,
        sealed,
    })
}

/// Summary of an untouched single-branch cut-prefix reconstruction (no invented fork provenance).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::native) struct CutPrefixSummary {
    pub seal_ordinal: u64,
    pub parent_cleanup_ordinals: usize,
    pub remaining_balance: usize,
    pub pending_debit: usize,
    pub selected_count: usize,
    pub ever_written_count: usize,
    pub saw_submit_after_reserve: bool,
    pub saw_suppression_after_reserve: bool,
    pub saw_wal_effect_after_reserve: bool,
    pub saw_confirm_after_reserve: bool,
    pub saw_durable_after_reserve: bool,
    pub inventory_hash: String,
    pub object_count: usize,
    pub total_bytes: u64,
}

/// Read-only reconstruction of the proven pre-seal prefix of an untouched original
/// interrupted archive (e.g. `a1_l1`–`a1_l3` from PR #940, which lack `Fork` events).
/// Explicitly separates parent cleanup ordinals after `Sealed` and NEVER invents
/// missing fork or child-recovery provenance.
#[allow(clippy::result_large_err)]
pub(in crate::native) async fn reconstruct_original_cut_prefix(
    history: &str,
    events: &[TraceEvent],
    payloads: &BTreeMap<String, Vec<u8>>,
) -> Result<CutPrefixSummary, CheckFailure> {
    let seal_idx = events
        .iter()
        .position(|e| matches!(e.event, EventKind::Sealed { .. }))
        .ok_or_else(|| {
            CheckFailure::new(
                VerdictClass::Incomplete,
                0,
                0,
                "cut_prefix_has_seal",
                format!("{history}: archive has no Sealed cut marker"),
            )
        })?;
    let seal_ordinal = events[seal_idx].ordinal;
    let parent_cleanup_ordinals = events.len().saturating_sub(seal_idx + 1);
    let prefix = &events[..=seal_idx];

    let last_reserve_idx = prefix
        .iter()
        .rposition(|e| matches!(e.event, EventKind::VersionReserved { accepted: true, .. }))
        .ok_or_else(|| {
            CheckFailure::new(
                VerdictClass::Incomplete,
                0,
                0,
                "cut_prefix_has_reserve",
                format!("{history}: no accepted VersionReserved before seal"),
            )
        })?;
    let post_reserve = &prefix[last_reserve_idx + 1..];
    let saw_submit_after_reserve = post_reserve
        .iter()
        .any(|e| matches!(e.event, EventKind::VersionSubmitted { .. }));
    let saw_suppression_after_reserve = post_reserve
        .iter()
        .any(|e| matches!(e.event, EventKind::PutSuppressed { .. }));
    let saw_wal_effect_after_reserve = post_reserve.iter().any(|e| {
        matches!(
            &e.event,
            EventKind::PutEffect { path, ok: true, .. } if path.contains("/wal/")
        )
    });
    let saw_confirm_after_reserve = post_reserve
        .iter()
        .any(|e| matches!(e.event, EventKind::PutConfirm { .. }));
    let saw_durable_after_reserve = post_reserve
        .iter()
        .any(|e| matches!(e.event, EventKind::VersionDurable { .. }));

    // Independently replay the pre-seal prefix's physical inventory, WAL/SST identities,
    // and VersionReserved arithmetic up to `seal_ordinal`.
    let mut inv: BTreeMap<String, ObjectEntry> = BTreeMap::new();
    let mut total_bytes: u64 = 0;
    let mut balance = oracle::H0_INITIAL_BALANCE;
    let mut pending_debit: usize = 0;
    let mut ever_written_count: usize = 0;
    let mut selected_count: usize = 0;
    let mut expected_ord: u64 = 1;
    let store = Arc::new(InMemory::new());

    for ev in prefix {
        if ev.ordinal != expected_ord {
            return Err(CheckFailure::new(
                VerdictClass::Incomplete,
                ev.ordinal,
                ev.branch,
                "monotonic_ordinal",
                format!("expected ordinal {expected_ord}, got {}", ev.ordinal),
            ));
        }
        expected_ord += 1;
        match &ev.event {
            EventKind::VersionReserved {
                before,
                delta,
                after,
                accepted: true,
                ..
            } => {
                if *before != balance {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "reservation_before_balance",
                        format!("expected before={balance}, got {before}"),
                    ));
                }
                let expected_after = before.checked_sub(*delta).unwrap_or(usize::MAX);
                if *after != expected_after {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "reservation_after_balance",
                        format!("expected after={expected_after}, got {after}"),
                    ));
                }
                balance = *after;
                pending_debit = *delta;
            }
            EventKind::PutEffect {
                path,
                bytes,
                payload_hash,
                ok: true,
                returned_e_tag,
                ..
            } => {
                let raw = payloads.get(payload_hash).ok_or_else(|| {
                    CheckFailure::new(
                        VerdictClass::Incomplete,
                        ev.ordinal,
                        ev.branch,
                        "payload_present",
                        format!("missing payload {payload_hash}"),
                    )
                })?;
                let prev = inv
                    .insert(
                        path.clone(),
                        ObjectEntry {
                            size: *bytes,
                            payload_hash: payload_hash.clone(),
                            e_tag: returned_e_tag.clone(),
                        },
                    )
                    .map(|e| e.size);
                total_bytes = total_bytes
                    .saturating_sub(prev.unwrap_or(0))
                    .saturating_add(*bytes);
                store
                    .put(
                        &StorePath::from(path.as_str()),
                        PutPayload::from(raw.clone()),
                    )
                    .await
                    .map_err(|e| {
                        CheckFailure::new(
                            VerdictClass::Incomplete,
                            ev.ordinal,
                            ev.branch,
                            "replay_store_put",
                            e.to_string(),
                        )
                    })?;
                if let Some(wal_id) = parse_wal_id(path)
                    && let Some(pfx) = db_prefix_from_path(path)
                {
                    let reader = WalReader::new(pfx, store.clone());
                    let mut it = reader.get(wal_id).iterator().await.map_err(|e| {
                        CheckFailure::new(
                            VerdictClass::Incomplete,
                            ev.ordinal,
                            ev.branch,
                            "wal_decode",
                            e.to_string(),
                        )
                    })?;
                    let mut non_owner = 0usize;
                    while let Some(row) = it.next().await.map_err(|e| {
                        CheckFailure::new(
                            VerdictClass::Incomplete,
                            ev.ordinal,
                            ev.branch,
                            "wal_iter",
                            e.to_string(),
                        )
                    })? {
                        if row.key.as_ref() != b"owner" {
                            non_owner += 1;
                        }
                    }
                    if non_owner > 0 {
                        if non_owner != pending_debit {
                            return Err(CheckFailure::new(
                                VerdictClass::SafetyFailure,
                                ev.ordinal,
                                ev.branch,
                                "fresh_append_matches_pending_debit",
                                format!(
                                    "WAL {wal_id}: {non_owner} rows != pending {pending_debit}"
                                ),
                            ));
                        }
                        ever_written_count += non_owner;
                        selected_count += non_owner;
                        pending_debit = 0;
                    }
                }
            }
            EventKind::Sealed {
                remaining_balance: sealed_rem,
                inventory_hash: sealed_hash,
                object_count,
                total_bytes: sealed_bytes,
                ..
            } => {
                let actual_hash = inventory_hash(&inv);
                if &actual_hash != sealed_hash
                    || inv.len() != *object_count
                    || total_bytes != *sealed_bytes
                {
                    return Err(CheckFailure::new(
                        VerdictClass::CheckerFailure,
                        ev.ordinal,
                        ev.branch,
                        "sealed_inventory_matches",
                        "cut prefix inventory hash/count/bytes mismatch",
                    ));
                }
                if let Some(rem) = sealed_rem
                    && *rem != balance
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "sealed_balance_matches",
                        format!("sealed balance {rem} != prefix balance {balance}"),
                    ));
                }
            }
            _ => {}
        }
    }

    Ok(CutPrefixSummary {
        seal_ordinal,
        parent_cleanup_ordinals,
        remaining_balance: balance,
        pending_debit,
        selected_count,
        ever_written_count,
        saw_submit_after_reserve,
        saw_suppression_after_reserve,
        saw_wal_effect_after_reserve,
        saw_confirm_after_reserve,
        saw_durable_after_reserve,
        inventory_hash: inventory_hash(&inv),
        object_count: inv.len(),
        total_bytes,
    })
}
