//! INV-01/07. Under supervisor exclusion a full L0 can still be owned by a
//! dead worker. Let its heartbeat expire before claiming a writer epoch.
use super::{ONLINE_L0, ObjectStore, Outcome, writer_settings};
use crate::native::{NativeFormat, counters::Counters, recovery_budget::MS147_STOP, subscription};
use futures_util::TryStreamExt;
use object_store::ObjectMeta;
use slatedb::VersionedCompactions;
use slatedb::compactor::CompactionStatus;
use slatedb_common::clock::{DefaultSystemClock, SystemClock};
use std::{
    fmt,
    io::{self, Write},
    ops::Bound,
    sync::Arc,
    time::Duration,
};

const MAX_OBJECTS: usize = MS147_STOP.objects;
const MAX_CONTEXT_JSON_BYTES: usize = 64 << 10;
pub(super) const CAPTURE_WORK: usize = MAX_OBJECTS * 1024;
pub(in crate::native) const CLASSIFY_WORK: usize = MAX_OBJECTS * 1024 + MAX_CONTEXT_JSON_BYTES;
const RECHECK_WORK: usize = (64 << 20) - CAPTURE_WORK;
const IDENTITY_BYTES: usize = 4 << 20;

/// Fixed-width canonical 26-byte ULID representation (zero extra dependency).
pub(super) type UlidKey = [u8; 26];

pub(in crate::native) fn parse_ulid_key(s: &str) -> Outcome<UlidKey> {
    let bytes = s.as_bytes();
    if bytes.len() != 26
        || !bytes
            .iter()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return Err("invalid ULID format".into());
    }
    let mut key = [0u8; 26];
    key.copy_from_slice(bytes);
    Ok(key)
}

fn ulid_key_from_display(val: impl fmt::Display) -> UlidKey {
    let s = val.to_string();
    let mut key = [0u8; 26];
    let bytes = s.as_bytes();
    assert_eq!(bytes.len(), 26, "canonical ULID must be 26 bytes");
    key.copy_from_slice(bytes);
    key
}

/// Bounded projection of compacted SST ULIDs gathered during the single LIST traversal.
#[derive(Clone, Debug, Default)]
pub(in crate::native) struct CompactedIds {
    ids: Vec<UlidKey>,
}

impl CompactedIds {
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn new() -> Self {
        Self {
            ids: Vec::with_capacity(MAX_OBJECTS),
        }
    }

    pub(in crate::native) fn record_compacted(&mut self, id: UlidKey) -> Outcome<()> {
        if self.ids.len() >= MAX_OBJECTS {
            return Err("compacted inventory capacity".into());
        }
        match self.ids.binary_search(&id) {
            Ok(_) => Err("duplicate compacted sst object".into()),
            Err(i) => {
                self.ids.insert(i, id);
                Ok(())
            }
        }
    }

    pub(in crate::native) fn contains(&self, id: UlidKey) -> bool {
        self.ids.binary_search(&id).is_ok()
    }
}

/// Pure pre-mutation disposition for nonfresh MS-147 inherited compactions (MS-153A.1 v8 §2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::native) enum InheritedDisposition {
    Idle,
    SourcesPresent,
    OutputAlreadySelected { job_id: UlidKey },
}

/// Exact first failed predicate returned by [`classify_inherited`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::native) struct InheritedRefusal {
    pub(in crate::native) predicate: &'static str,
    pub(in crate::native) detail: String,
}

impl InheritedRefusal {
    fn new(predicate: &'static str, detail: impl Into<String>) -> Self {
        Self {
            predicate,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for InheritedRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "inherited refusal ({}): {}", self.predicate, self.detail)
    }
}

impl std::error::Error for InheritedRefusal {}

struct BoundedWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl BoundedWriter {
    fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            limit,
        }
    }
}

impl Write for BoundedWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let next = self
            .buf
            .len()
            .checked_add(data.len())
            .filter(|&n| n <= self.limit)
            .ok_or_else(|| io::Error::other("bounded context projection exceeded"))?;
        self.buf.reserve(next - self.buf.len());
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn decode_bound(v: &serde_json::Value) -> Result<Bound<Vec<u8>>, InheritedRefusal> {
    if v.as_str() == Some("Unbounded") {
        return Ok(Bound::Unbounded);
    }
    let obj = v.as_object().ok_or_else(|| {
        InheritedRefusal::new("invalid_subcompaction_context", "malformed range bound")
    })?;
    let (kind, raw) = if let Some(b) = obj.get("Included") {
        ("Included", b)
    } else if let Some(b) = obj.get("Excluded") {
        ("Excluded", b)
    } else {
        return Err(InheritedRefusal::new(
            "invalid_subcompaction_context",
            "unknown range bound variant",
        ));
    };
    let arr = raw.as_array().ok_or_else(|| {
        InheritedRefusal::new("invalid_subcompaction_context", "bound bytes not array")
    })?;
    let mut bytes = Vec::with_capacity(arr.len());
    for item in arr {
        let n = item
            .as_u64()
            .and_then(|x| u8::try_from(x).ok())
            .ok_or_else(|| {
                InheritedRefusal::new("invalid_subcompaction_context", "invalid byte in bound")
            })?;
        bytes.push(n);
    }
    Ok(if kind == "Included" {
        Bound::Included(bytes)
    } else {
        Bound::Excluded(bytes)
    })
}

/// Validate subcompaction range coverage without gaps or overlaps using a bounded
/// `serde::Serialize` projection (no debug parsing, no unbounded JSON, no private APIs)
/// AND validate every resumable subcompaction output SST handle through stock public
/// accessors (`ctx.subcompactions()` and `sub.output_ssts()`) against `compacted_ids`.
fn validate_subcompaction_context(
    job: &slatedb::compactor::Compaction,
    compacted_ids: &CompactedIds,
) -> Result<(), InheritedRefusal> {
    let Some(ctx) = job.ctx() else {
        return Ok(());
    };
    let mut writer = BoundedWriter::new(MAX_CONTEXT_JSON_BYTES);
    serde_json::to_writer(&mut writer, ctx).map_err(|e| {
        InheritedRefusal::new(
            "invalid_subcompaction_context",
            format!("context projection failed: {e}"),
        )
    })?;
    let public_subs = ctx.subcompactions();
    if public_subs.len() > MAX_OBJECTS {
        return Err(InheritedRefusal::new(
            "invalid_subcompaction_context",
            format!(
                "subcompaction count {} exceeds bound {MAX_OBJECTS}",
                public_subs.len()
            ),
        ));
    }
    let mut seen_sub_outputs: Vec<UlidKey> = Vec::with_capacity(public_subs.len());
    for (sub_idx, sub) in public_subs.iter().enumerate() {
        for handle in sub.output_ssts() {
            if seen_sub_outputs.len() >= MAX_OBJECTS {
                return Err(InheritedRefusal::new(
                    "invalid_subcompaction_context",
                    format!("resumable output SST count exceeds bound {MAX_OBJECTS}"),
                ));
            }
            let phys = parse_ulid_key(&handle.id.value().to_string()).map_err(|_| {
                InheritedRefusal::new(
                    "invalid_subcompaction_context",
                    format!(
                        "non-canonical resumable output SST ID {} in subcompaction {sub_idx}",
                        handle.id.value()
                    ),
                )
            })?;
            match seen_sub_outputs.binary_search(&phys) {
                Ok(_) => {
                    return Err(InheritedRefusal::new(
                        "invalid_subcompaction_context",
                        format!(
                            "duplicate resumable output SST {} in subcompaction {sub_idx}",
                            handle.id.value()
                        ),
                    ));
                }
                Err(i) => seen_sub_outputs.insert(i, phys),
            }
            if !compacted_ids.contains(phys) {
                return Err(InheritedRefusal::new(
                    "missing_input_or_output_object",
                    format!(
                        "missing resumable output SST {} in subcompaction {sub_idx}",
                        handle.id.value()
                    ),
                ));
            }
        }
    }
    let val: serde_json::Value = serde_json::from_slice(&writer.buf).map_err(|e| {
        InheritedRefusal::new(
            "invalid_subcompaction_context",
            format!("context JSON parse failed: {e}"),
        )
    })?;
    let subs = val
        .get("subcompactions")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            InheritedRefusal::new(
                "invalid_subcompaction_context",
                "missing subcompactions array",
            )
        })?;
    if subs.len() != public_subs.len() {
        return Err(InheritedRefusal::new(
            "invalid_subcompaction_context",
            format!(
                "projected subcompaction count {} != public count {}",
                subs.len(),
                public_subs.len()
            ),
        ));
    }
    if subs.is_empty() {
        return Ok(());
    }
    let mut expected_start = Bound::Unbounded;
    for (idx, sub) in subs.iter().enumerate() {
        let range = sub.get("range").ok_or_else(|| {
            InheritedRefusal::new(
                "invalid_subcompaction_context",
                "missing subcompaction range",
            )
        })?;
        let start = decode_bound(range.get("start").ok_or_else(|| {
            InheritedRefusal::new("invalid_subcompaction_context", "missing range start")
        })?)?;
        let end = decode_bound(range.get("end").ok_or_else(|| {
            InheritedRefusal::new("invalid_subcompaction_context", "missing range end")
        })?)?;
        let status = sub.get("status").and_then(|v| v.as_str()).ok_or_else(|| {
            InheritedRefusal::new(
                "invalid_subcompaction_context",
                "missing subcompaction status",
            )
        })?;
        if status != "InProgress" && status != "Completed" {
            return Err(InheritedRefusal::new(
                "invalid_subcompaction_context",
                format!("unknown subcompaction status {status}"),
            ));
        }
        // Check contiguous coverage without gaps or overlap.
        let contiguous = match (idx, &expected_start, &start) {
            (0, Bound::Unbounded, Bound::Unbounded) => true,
            (_, Bound::Excluded(prev), Bound::Included(curr))
            | (_, Bound::Included(prev), Bound::Excluded(curr)) => prev == curr,
            _ => false,
        };
        if !contiguous {
            return Err(InheritedRefusal::new(
                "invalid_subcompaction_context",
                format!("range gap or overlap at subcompaction {idx}"),
            ));
        }
        // Non-empty range ordering check.
        let invalid_range = match (&start, &end) {
            (Bound::Included(s), Bound::Included(e)) => s > e,
            (Bound::Included(s), Bound::Excluded(e))
            | (Bound::Excluded(s), Bound::Included(e))
            | (Bound::Excluded(s), Bound::Excluded(e)) => s >= e,
            _ => false,
        };
        if invalid_range {
            return Err(InheritedRefusal::new(
                "invalid_subcompaction_context",
                format!("inverted or empty range at subcompaction {idx}"),
            ));
        }
        expected_start = end;
    }
    if expected_start != Bound::Unbounded {
        return Err(InheritedRefusal::new(
            "invalid_subcompaction_context",
            "subcompactions do not cover upper unbounded range",
        ));
    }
    Ok(())
}

/// Pure, bounded pre-mutation classifier for inherited MS-147 compactions (MS-153A.1 v8 §2).
/// Never performs I/O or mutates state. Checks multiplicity before any set conversion.
pub(in crate::native) fn classify_inherited(
    manifest: &slatedb::VersionedManifest,
    jobs: &VersionedCompactions,
    compacted_ids: &CompactedIds,
) -> Result<InheritedDisposition, InheritedRefusal> {
    if !manifest.initialized() {
        return Err(InheritedRefusal::new(
            "manifest_not_initialized",
            "manifest is not initialized",
        ));
    }
    if !manifest.external_dbs().is_empty() {
        return Err(InheritedRefusal::new(
            "external_dbs_present",
            "manifest references external DBs",
        ));
    }
    if jobs.compactor_epoch() > manifest.compactor_epoch() {
        return Err(InheritedRefusal::new(
            "invalid_compactor_epoch",
            format!(
                "jobs epoch {} > manifest epoch {}",
                jobs.compactor_epoch(),
                manifest.compactor_epoch()
            ),
        ));
    }
    if manifest.compacted().len() > 1 || manifest.compacted().iter().any(|r| r.id != 0) {
        return Err(InheritedRefusal::new(
            "invalid_compacted_runs",
            "manifest must contain at most one sorted run numbered 0",
        ));
    }

    // Validate whole unique view IDs and unique physical SST IDs across L0 and run 0.
    let mut seen_views: Vec<UlidKey> = Vec::with_capacity(manifest.l0().len() + 8);
    let mut seen_ssts: Vec<UlidKey> = Vec::with_capacity(manifest.l0().len() + 8);
    for view in manifest.all_sst_views() {
        if view.visible_range().is_some() {
            return Err(InheritedRefusal::new(
                "projected_view",
                format!("view {} has visible_range projection", view.id),
            ));
        }
        let vid = ulid_key_from_display(view.id);
        match seen_views.binary_search(&vid) {
            Ok(_) => {
                return Err(InheritedRefusal::new(
                    "duplicate_view_id",
                    format!("duplicate view ID {}", view.id),
                ));
            }
            Err(i) => seen_views.insert(i, vid),
        }
        let phys = ulid_key_from_display(view.sst.id.value());
        match seen_ssts.binary_search(&phys) {
            Ok(_) => {
                return Err(InheritedRefusal::new(
                    "duplicate_physical_sst_id",
                    format!("duplicate physical SST ID {}", view.sst.id.value()),
                ));
            }
            Err(i) => seen_ssts.insert(i, phys),
        }
    }

    let mut active = jobs.recent_compactions().filter(|job| job.active());
    let Some(job) = active.next() else {
        return Ok(InheritedDisposition::Idle);
    };
    if active.next().is_some() {
        return Err(InheritedRefusal::new(
            "multiple_active_jobs",
            "more than one active compaction job present",
        ));
    }

    let spec = job.spec();
    let sources = spec.sources();
    if !spec.segment().is_empty() || spec.destination() != Some(0) || sources.len() > 8 {
        return Err(InheritedRefusal::new(
            "invalid_job_spec",
            "must have empty segment, destination 0, and <= 8 sources",
        ));
    }
    let mut l0_sources: Vec<UlidKey> = Vec::with_capacity(sources.len());
    let mut has_run_zero = false;
    for (idx, src) in sources.iter().enumerate() {
        match src {
            slatedb::compactor::SourceId::SstView(vid) if !has_run_zero => {
                let key = ulid_key_from_display(vid);
                if l0_sources.contains(&key) {
                    return Err(InheritedRefusal::new(
                        "invalid_job_spec",
                        format!("duplicate source view ID {vid}"),
                    ));
                }
                l0_sources.push(key);
            }
            slatedb::compactor::SourceId::SortedRun(0)
                if !has_run_zero && idx == sources.len() - 1 =>
            {
                has_run_zero = true;
            }
            _ => {
                return Err(InheritedRefusal::new(
                    "invalid_job_spec",
                    format!("invalid source ordering or ID at index {idx}"),
                ));
            }
        }
    }
    if !(ONLINE_L0..=8).contains(&l0_sources.len()) {
        return Err(InheritedRefusal::new(
            "invalid_job_spec",
            format!(
                "L0 source count {} not in {ONLINE_L0}..=8",
                l0_sources.len()
            ),
        ));
    }

    // Reject contradictory worker/status combinations.
    if job.status() == CompactionStatus::Running && job.worker().is_none() {
        return Err(InheritedRefusal::new(
            "invalid_worker_status",
            "Running job must have a worker record",
        ));
    }
    if job.status() == CompactionStatus::Compacted && job.ctx().is_some() {
        return Err(InheritedRefusal::new(
            "invalid_worker_status",
            "Compacted job must have cleared context",
        ));
    }

    // Bounded serde::Serialize check on subcompaction context + stock public output validation.
    validate_subcompaction_context(job, compacted_ids)?;

    // Check presence of J in current manifest L0 list.
    let present_count = l0_sources
        .iter()
        .filter(|vid| {
            manifest
                .l0()
                .iter()
                .any(|v| ulid_key_from_display(v.id) == **vid)
        })
        .count();

    if present_count == l0_sources.len() {
        // All J present: must match the exact oldest suffix of manifest L0.
        let l0 = manifest.l0();
        let start = l0.len().checked_sub(l0_sources.len()).ok_or_else(|| {
            InheritedRefusal::new("wrong_l0_suffix", "job has more L0 sources than manifest")
        })?;
        for (expected, actual) in l0_sources.iter().zip(l0.iter().skip(start)) {
            if *expected != ulid_key_from_display(actual.id) {
                return Err(InheritedRefusal::new(
                    "wrong_l0_suffix",
                    format!(
                        "expected L0 suffix {}, got {}",
                        std::str::from_utf8(expected).unwrap_or("?"),
                        actual.id
                    ),
                ));
            }
        }
        // Existing run 0 must match spec iff present.
        let manifest_has_run = !manifest.compacted().is_empty();
        if has_run_zero != manifest_has_run {
            return Err(InheritedRefusal::new(
                "run_presence_mismatch",
                format!("spec has_run_zero={has_run_zero} != manifest has_run={manifest_has_run}"),
            ));
        }
        // Verify all input SSTs and referenced outputs exist in bounded inventory projection.
        for view in l0.iter().skip(start) {
            if !compacted_ids.contains(ulid_key_from_display(view.sst.id.value())) {
                return Err(InheritedRefusal::new(
                    "missing_input_or_output_object",
                    format!("missing input L0 SST {}", view.sst.id.value()),
                ));
            }
        }
        if manifest_has_run {
            for view in manifest.compacted()[0].sst_views() {
                if !compacted_ids.contains(ulid_key_from_display(view.sst.id.value())) {
                    return Err(InheritedRefusal::new(
                        "missing_input_or_output_object",
                        format!("missing input run 0 SST {}", view.sst.id.value()),
                    ));
                }
            }
        }
        for handle in job.output_ssts() {
            if !compacted_ids.contains(ulid_key_from_display(handle.id.value())) {
                return Err(InheritedRefusal::new(
                    "missing_input_or_output_object",
                    format!("missing referenced output SST {}", handle.id.value()),
                ));
            }
        }
        Ok(InheritedDisposition::SourcesPresent)
    } else if present_count == 0 {
        // All J absent: only Compacted with exact marker and exact ordered identity output views allowed.
        if job.status() != CompactionStatus::Compacted {
            return Err(InheritedRefusal::new(
                "all_absent_non_compacted_status",
                format!("all J absent but status is {:?}", job.status()),
            ));
        }
        if manifest
            .last_compacted_l0_sst_view_id()
            .map(ulid_key_from_display)
            != Some(l0_sources[0])
        {
            return Err(InheritedRefusal::new(
                "invalid_compacted_marker",
                format!(
                    "marker {:?} != J[0] {}",
                    manifest.last_compacted_l0_sst_view_id(),
                    std::str::from_utf8(&l0_sources[0]).unwrap_or("?")
                ),
            ));
        }
        let Some(run) = manifest.compacted().first() else {
            return Err(InheritedRefusal::new(
                "output_mismatch",
                "all J absent and Compacted but manifest has no run 0",
            ));
        };
        let outputs = job.output_ssts();
        if run.sst_views().len() != outputs.len() || outputs.is_empty() {
            return Err(InheritedRefusal::new(
                "output_mismatch",
                format!(
                    "run 0 view count {} != job output count {}",
                    run.sst_views().len(),
                    outputs.len()
                ),
            ));
        }
        for (view, handle) in run.sst_views().iter().zip(outputs.iter()) {
            if view.id != handle.id.value() || view.visible_range().is_some() || view.sst != *handle
            {
                return Err(InheritedRefusal::new(
                    "output_mismatch",
                    format!(
                        "run 0 view {} does not match job output handle {}",
                        view.id,
                        handle.id.value()
                    ),
                ));
            }
            if !compacted_ids.contains(ulid_key_from_display(handle.id.value())) {
                return Err(InheritedRefusal::new(
                    "missing_input_or_output_object",
                    format!("missing selected output SST {}", handle.id.value()),
                ));
            }
        }
        Ok(InheritedDisposition::OutputAlreadySelected {
            job_id: ulid_key_from_display(job.id()),
        })
    } else {
        Err(InheritedRefusal::new(
            "mixed_source_presence",
            format!("{present_count} of {} L0 sources present", l0_sources.len()),
        ))
    }
}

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

// SlateDB 0.19.0 reclaims only at age > timeout. A small forward offset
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
                    let store = recovery_dispatch::store(
                        0,
                        "test",
                        PATH,
                        Arc::new(budget.clone()),
                        Arc::default(),
                    )?;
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
