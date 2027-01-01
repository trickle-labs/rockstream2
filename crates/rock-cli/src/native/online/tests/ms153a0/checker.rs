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
        }
    }

    fn fork_child(&self) -> Self {
        Self {
            inventory: self.inventory.clone(),
            total_bytes: self.total_bytes,
            mutation_gen: 0,
            store: Arc::new(self.store.fork()),
            selected: self.selected.clone(),
            ever_written: self.ever_written.clone(),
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
        }
    }
}

#[derive(Clone, Debug)]
pub(in crate::native) struct ReplayReport {
    pub history: String,
    pub charged: bool,
    pub event_count: usize,
    pub put_summary: ScopedPutSummary,
    pub remaining_balance: Option<usize>,
    pub ever_written_count: usize,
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

/// Independently replay a complete event stream from empty.
#[allow(clippy::result_large_err)]
pub(in crate::native) async fn replay_events(
    history: &str,
    charged: bool,
    events: &[TraceEvent],
    payloads: &BTreeMap<String, Vec<u8>>,
    overlay: Option<&ReplayOverlay>,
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

    let mut branches: BTreeMap<u64, BranchReplay> = BTreeMap::new();
    branches.insert(0, BranchReplay::new());

    let mut attempts: BTreeMap<u64, AttemptTracker> = BTreeMap::new();
    let mut put_summary = ScopedPutSummary::default();
    let mut expected_ordinal: u64 = 1;
    let mut measured_ends: Vec<(u64, String)> = Vec::new();
    let mut sealed = false;

    // Version ledger tracking (H0/H1)
    let mut remaining_balance = oracle::H0_INITIAL_BALANCE;
    let mut pending_debit: usize = 0;
    let mut submitted_expected_seq: Option<u64> = None;
    let mut handle_seq: Option<u64> = None;
    let mut data_reservation_count: u64 = 0;
    let mut wal_effect_count: u64 = 0;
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
                        wal_effect_count += 1;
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
                                && submitted_expected_seq.is_none()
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
                                        remaining_balance,
                                        &mut pending_debit,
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
                                    remaining_balance,
                                    &mut pending_debit,
                                )?;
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
                        } else if is_flush && !branch.current_manifest_l0_ids.is_empty() {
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
                                    remaining_balance,
                                    &mut pending_debit,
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
            EventKind::PutSuppressed { attempt_id, .. } => {
                if let Some(a) = attempts.get_mut(attempt_id) {
                    a.suppressed = true;
                }
                put_summary.suppressed += 1;
                if charged && !sealed {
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
                data_reservation_count += 1;
                if overlay.is_some_and(|o| o.omit_first_data_reservation)
                    && data_reservation_count == 2
                {
                    // Simulate omitted reservation: do NOT record pending_debit!
                    continue;
                }
                if *accepted {
                    if pending_debit != 0 {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "no_overlapping_reservation",
                            format!("new reservation with pending_debit={pending_debit}"),
                        ));
                    }
                    if *before != remaining_balance {
                        return Err(CheckFailure::new(
                            VerdictClass::SafetyFailure,
                            ev.ordinal,
                            ev.branch,
                            "reservation_before_balance",
                            format!("expected before={remaining_balance}, got {before}"),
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
                    remaining_balance = *after;
                    pending_debit = *delta;
                }
            }
            EventKind::VersionSubmitted { expected_seq } => {
                if charged && pending_debit == 0 && data_reservation_count >= 1 {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "submitted_has_reservation",
                        format!("VersionSubmitted({expected_seq:?}) with pending_debit == 0"),
                    ));
                }
                submitted_expected_seq = *expected_seq;
                handle_seq = None;
            }
            EventKind::VersionHandle {
                expected_seq,
                handle_seq: hseq,
                error,
            } => {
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
                handle_seq = *hseq;
            }
            EventKind::VersionDurable { seq, error } => {
                if let Some(err) = error {
                    return Err(CheckFailure::new(
                        VerdictClass::FailedHistory,
                        ev.ordinal,
                        ev.branch,
                        "version_durable_ok",
                        format!("durability failed at seq {seq}: {err}"),
                    ));
                }
                if let Some(h) = handle_seq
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
                if charged && pending_debit != 0 {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "pending_zero_at_durable",
                        format!("seq {seq} durable with unbound pending_debit={pending_debit}"),
                    ));
                }
                submitted_expected_seq = None;
                handle_seq = None;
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
                // Require no open attempts on parent at fork
                if attempts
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
                let child = parent.fork_child();
                branches.insert(*child_branch, child);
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
                    && *rem != remaining_balance
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "measured_end_balance_matches",
                        format!("endpoint {label}: claimed {rem}, replay has {remaining_balance}"),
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
                let branch = branches.get(&ev.branch).ok_or_else(|| {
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
                    && *rem != remaining_balance
                {
                    return Err(CheckFailure::new(
                        VerdictClass::SafetyFailure,
                        ev.ordinal,
                        ev.branch,
                        "sealed_balance_matches",
                        format!("sealed balance {rem} != replay {remaining_balance}"),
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
                sealed = true;
            }
        }
    }

    if !sealed {
        return Err(CheckFailure::new(
            VerdictClass::Incomplete,
            expected_ordinal.saturating_sub(1),
            0,
            "terminal_sealed_witness",
            "trace ended without Sealed witness",
        ));
    }

    // Require zero unresolved attempts
    for (id, a) in &attempts {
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

    // Scoped PUT reconciliation for charged histories
    if charged {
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
        if pending_debit != 0 {
            return Err(CheckFailure::new(
                VerdictClass::SafetyFailure,
                expected_ordinal.saturating_sub(1),
                0,
                "pending_zero_at_seal",
                format!("seal reached with pending_debit={pending_debit}"),
            ));
        }
    }

    let _ = wal_effect_count;
    let b0 = &branches[&0];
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
        remaining_balance: charged.then_some(remaining_balance),
        ever_written_count: b0.ever_written.len(),
        vanished_count: b0.vanished.len(),
        final_selected_count: b0.selected.len(),
        measured_ends,
        branch_inventories,
        sealed,
    })
}
