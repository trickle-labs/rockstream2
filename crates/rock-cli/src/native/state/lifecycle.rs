//! MS-120. The writer discards scratch on any uncertain outcome.
use super::*;
pub(in crate::native) mod preflight;
use crate::native::view::{Application, Plan, View};
use rock_sql::ApplicationQuery;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::time::{SystemTime, UNIX_EPOCH};

pub(in crate::native) const ROWS: usize = 32;
const MS147_SOURCE_ROWS: usize = 1_024;
const MS147_TURN: usize = 32;
const _: () = assert!(MS147_TURN >= super::MS147_MAX_ORDERS);

const TAIL: usize = 4;
const TURN: usize = 4;
const WINDOW_MS: u64 = 20_000;

// Only private initial construction may traverse canonical C,O images backwards.
// All suppressing orders then fit in turn one, so each prefix is a subbag of the result.
fn orders_first(ms147: bool, plan: Plan, query: Option<ApplicationQuery>) -> bool {
    ms147
        && plan == Plan::Indexed
        && matches!(
            query,
            Some(ApplicationQuery::Anti | ApplicationQuery::NotIn)
        )
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Operation(u64);
#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Generation(u64);
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selected {
    generation: Generation,
    plan: Plan,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(in crate::native) enum Reason {
    Operator,
    Timeout,
    Capacity,
    // Preserve terminal provenance across subsequent delivery controls.
    InputCapacity,
    Evaluation,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Boundary {
    sequence: u64,
    end: SourceEnd,
    xid: u32,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    parent: SourceEnd,
    next: Boundary,
    #[serde(deserialize_with = "bounded_sequence::<_, _, ROWS>")]
    changes: Vec<Change>,
}

pub(in crate::native) fn snapshot_key(op_id: u64, row_key: [u8; 9]) -> [u8; 18] {
    let mut out = [0u8; 18];
    out[0] = b'B';
    out[1..9].copy_from_slice(&op_id.to_be_bytes());
    out[9..18].copy_from_slice(&row_key);
    out
}

pub(in crate::native) fn decode_snapshot_key(key: &[u8]) -> Option<(u64, [u8; 9])> {
    if key.len() != 18 || key[0] != b'B' {
        return None;
    }
    let op_id = u64::from_be_bytes(key[1..9].try_into().ok()?);
    let row_key: [u8; 9] = key[9..18].try_into().ok()?;
    Some((op_id, row_key))
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Build {
    started_ms: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "bounded_optional_sequence::<_, _, ROWS>"
    )]
    snapshot: Option<Vec<Row>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_count: Option<usize>,
    #[serde(deserialize_with = "bounded_sequence::<_, _, TAIL>")]
    tail: Vec<Delta>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Pending(Build),
    Active(Boundary),
    Cancelled(Boundary, Reason),
    Dropped,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    id: Operation,
    parent: Option<Selected>,
    start: Boundary,
    phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile_plan: Option<Plan>,
}
impl Intent {
    fn target(&self) -> Selected {
        let ms147 = self.profile_plan.is_some();
        self.target_with_profile(ms147)
    }
    fn target_with_profile(&self, ms147: bool) -> Selected {
        let plan = self
            .profile_plan
            .unwrap_or_else(|| Self::target_plan(self.parent.map(|p| p.plan), ms147));
        Selected {
            generation: Generation(self.id.0),
            plan,
        }
    }
    fn active(&self) -> Option<Selected> {
        match self.phase {
            Phase::Pending(_) | Phase::Cancelled(..) => self.parent,
            Phase::Active(_) => Some(self.target()),
            Phase::Dropped => None,
        }
    }

    fn target_plan(parent: Option<Plan>, ms147: bool) -> Plan {
        if ms147 {
            Plan::Indexed
        } else {
            match parent {
                Some(Plan::Scan) => Plan::Indexed,
                _ => Plan::Scan,
            }
        }
    }
}

#[cfg(test)]
pub(in crate::native) fn ms147_target_plan(parent: Option<Plan>) -> Plan {
    Intent::target_plan(parent, true)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Lifecycle {
    revision: u64,
    source_revision: u64,
    // A replacement can change the active plan without publishing a new envelope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replaced_plan: Option<(u64, Generation)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery_revision: Option<u64>,
    before: Parent,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "bounded_optional_sequence::<_, _, ROWS>"
    )]
    coverage: Option<Vec<Row>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    coverage_count: Option<usize>,
    #[serde(skip)]
    owner: u64,
    last: Option<Intent>,
    #[serde(deserialize_with = "bounded_result_map")]
    rows: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    app: Option<Application>,
    #[serde(skip)]
    live: Option<View>,
    #[serde(skip)]
    work: usize,
    #[serde(skip)]
    scratch: Option<Scratch>,
    #[serde(skip)]
    snapshot: Vec<Row>,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self {
            revision: 0,
            source_revision: 0,
            replaced_plan: None,
            delivery_revision: None,
            before: Parent::default(),
            coverage: Some(Vec::new()),
            coverage_count: None,
            owner: 0,
            last: None,
            rows: BTreeMap::new(),
            app: None,
            live: None,
            work: 0,
            scratch: None,
            snapshot: Vec::new(),
        }
    }
}

// A MemTable flush may collapse successive versions. Keep only the
// predecessor facts needed to validate the retained transition.
#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Parent {
    revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery_revision: Option<u64>,
    operation: Operation,
    active: Option<Selected>,
    pending: bool,
}

impl Lifecycle {
    fn query(&self) -> Option<ApplicationQuery> {
        self.app.as_ref().map(|a| a.query)
    }
    fn same_result(&self, other: &Self) -> bool {
        self.rows == other.rows && self.app == other.app
    }
    fn empty_result(&self) -> bool {
        self.rows.is_empty() && self.app.as_ref().is_none_or(Application::is_empty)
    }

    fn parent(&self) -> Parent {
        Parent {
            revision: self.revision,
            delivery_revision: self.delivery_revision,
            operation: self.id(),
            active: self.active(),
            pending: self.pending().is_some(),
        }
    }
    fn begin(&mut self, data: bool) -> Outcome<()> {
        self.before = self.parent();
        if !self.before.pending {
            self.snapshot.clear();
        }
        self.revision = self
            .revision
            .max(self.owner)
            .checked_add(1)
            .ok_or("native revision exhausted")?;
        if data {
            self.source_revision = self.revision;
        }
        Ok(())
    }
    // Count only revisions after the surviving predecessor. Capacity cancellation can
    // share an input revision only if that input was consumed during this build.
    fn separate_finish(&self, since: u64) -> bool {
        self.last.as_ref().is_some_and(|r| match r.phase {
            Phase::Active(_) => true,
            Phase::Cancelled(at, why) => {
                (why != Reason::InputCapacity
                    && (why != Reason::Capacity || self.source_revision != self.revision))
                    || at.sequence <= since.max(r.start.sequence)
            }
            _ => false,
        })
    }
    fn legal(&self, point: Boundary) -> bool {
        let p = self.before;
        if self.revision <= p.revision
            || self.source_revision == 0
            || self.source_revision > self.revision
        {
            return false;
        }
        if self.delivery_revision != p.delivery_revision {
            let Some(slots) = self.revision.checked_sub(point.sequence) else {
                return false;
            };
            let delivery_count = self.delivery_revision.unwrap_or(0);
            let Some(controls) = delivery_count
                .checked_add(self.id().0)
                .and_then(|n| n.checked_add(u64::from(self.separate_finish(0))))
            else {
                return false;
            };
            return p.delivery_revision.unwrap_or(0).checked_add(1) == self.delivery_revision
                && self.source_revision <= p.revision
                && self.source_revision >= point.sequence
                && (point.sequence == 1) == (self.source_revision == 1)
                && controls <= slots
                && self.id() == p.operation
                && self.active() == p.active
                && !p.pending
                && self.pending().is_none();
        }
        if self.revision == 1 {
            return p == Parent::default() && self.last.is_none() && point.sequence == 1;
        }
        if p.revision == 0 {
            return false;
        }
        if (point.sequence == 1) != (self.source_revision == 1)
            || self.source_revision < point.sequence
            || self
                .revision
                .checked_sub(point.sequence)
                .and_then(|n| n.checked_sub(u64::from(self.separate_finish(0))))
                .is_none_or(|slots| self.id().0 > slots)
        {
            return false;
        }
        if self.revision == self.source_revision {
            if self.id() != p.operation || self.active() != p.active {
                return false;
            }
            let Some(r) = &self.last else {
                return !p.pending;
            };
            // Source commits can extend, cancel for capacity, or carry an older outcome.
            return r.start.sequence < point.sequence
                && match &r.phase {
                    Phase::Pending(b) => p.pending && !b.tail.is_empty(),
                    Phase::Cancelled(at, Reason::Capacity | Reason::InputCapacity) if p.pending => {
                        *at == point
                    }
                    Phase::Cancelled(at, _) | Phase::Active(at) => {
                        !p.pending && at.sequence < point.sequence
                    }
                    Phase::Dropped => !p.pending,
                };
        }
        let Some(r) = &self.last else { return false };
        r.parent == p.active
            && self.source_revision <= p.revision
            && match &r.phase {
                Phase::Pending(_) | Phase::Dropped => {
                    !p.pending && p.operation.0.checked_add(1) == Some(r.id.0) && r.start == point
                }
                Phase::Cancelled(at, _) | Phase::Active(at) => {
                    // Without updates the preceding logical head was admission itself.
                    p.pending
                        && r.id == p.operation
                        && *at == point
                        && (r.start == point) == (p.revision > self.source_revision)
                }
            }
    }
}

impl Lifecycle {
    // Compaction can skip states but cannot revise a request or revive an old binding.
    fn follows(&self, prev: &Self, upper: Boundary, ms146: bool) -> bool {
        if self.before.operation.0 < prev.id().0 {
            return false;
        }
        if self.id() == prev.id() {
            let Some(before) = prev.pending() else {
                return self.last == prev.last;
            };
            let (Some(old), Some(new)) = (&prev.last, &self.last) else {
                return false;
            };
            return new.start == old.start
                && new.parent == old.parent
                && match &new.phase {
                    Phase::Pending(after) => after.extends(before, ms146),
                    Phase::Active(at) | Phase::Cancelled(at, _) => upper.precedes(*at),
                    Phase::Dropped => false,
                };
        }
        let Some(new) = &self.last else { return false };
        upper.precedes(new.start)
            && (upper != new.start
                || self.pending().is_none_or(|build| {
                    if ms146 {
                        build.snapshot.is_none()
                            && prev.coverage.is_none()
                            && build.snapshot_count.is_some()
                            && build.snapshot_count == prev.coverage_count
                    } else {
                        build.snapshot_count.is_none()
                            && prev.coverage_count.is_none()
                            && build.snapshot.is_some()
                            && build.snapshot == prev.coverage
                    }
                }))
            && (new.parent == prev.active()
                || prev.last.as_ref().is_some_and(|old| {
                    matches!(old.phase, Phase::Pending(_)) && new.parent == Some(old.target())
                })
                || (prev.id().0.checked_add(1) != Some(new.id.0)
                    && new.parent.is_none_or(|p| p.generation.0 > prev.id().0)))
    }
}

impl Build {
    fn extends(&self, prior: &Self, ms146: bool) -> bool {
        let same_snapshot = if ms146 {
            self.snapshot.is_none()
                && prior.snapshot.is_none()
                && self.snapshot_count.is_some()
                && self.snapshot_count == prior.snapshot_count
        } else {
            self.snapshot_count.is_none()
                && prior.snapshot_count.is_none()
                && self.snapshot.is_some()
                && self.snapshot == prior.snapshot
        };
        self.started_ms == prior.started_ms && same_snapshot && self.tail.starts_with(&prior.tail)
    }

    fn snapshot_len(&self, ms146: bool) -> Option<usize> {
        if ms146 {
            self.snapshot.is_none().then_some(self.snapshot_count)?
        } else {
            self.snapshot_count
                .is_none()
                .then_some(self.snapshot.as_ref().map(Vec::len))?
        }
    }
}

fn checked_apply_delta(prev: usize, changes: &[Change], next: usize, row_limit: usize) -> bool {
    let Ok(mut acc) = i64::try_from(prev) else {
        return false;
    };
    for change in changes {
        if change.old.is_none() && change.new.is_none() {
            return false;
        }
        let delta = i64::from(change.new.is_some()) - i64::from(change.old.is_some());
        let Some(updated) = acc.checked_add(delta) else {
            return false;
        };
        if updated < 0 {
            return false;
        }
        acc = updated;
    }
    usize::try_from(acc) == Ok(next) && next <= row_limit
}

// Validate all old images, including unmatched orders, against retained coverage.
fn replay<'a>(
    rows: &'a [Row],
    transactions: impl Iterator<Item = &'a [Change]>,
    expected: &[Row],
) -> bool {
    replay_with_limit(rows, transactions, expected.iter(), ROWS)
}

fn replay_with_limit<'a, 'b>(
    rows: &'a [Row],
    transactions: impl Iterator<Item = &'a [Change]>,
    expected: impl Iterator<Item = &'b Row>,
    row_limit: usize,
) -> bool {
    let mut images: BTreeMap<_, _> = rows.iter().map(|r| (r.key(), r)).collect();
    if images.len() != rows.len() || images.len() > row_limit {
        return false;
    }
    for changes in transactions {
        for change in changes {
            if let Some(old) = &change.old
                && images.remove(&old.key()) != Some(old)
            {
                return false;
            }
            if let Some(new) = &change.new
                && images.insert(new.key(), new).is_some()
            {
                return false;
            }
        }
        if images.len() > row_limit {
            return false;
        }
    }
    images.into_values().eq(expected)
}

impl State {
    pub(in crate::native) fn set_owner_sequence(&mut self, seq: u64) {
        if let Some(l) = &mut self.lifecycle {
            l.owner = seq;
        }
    }
    pub(in crate::native) fn check_revision(&self, seq: u64) -> Outcome<()> {
        if self.lifecycle.as_ref().is_some_and(|l| l.revision != seq) {
            return Err("wrong native head revision".into());
        }
        Ok(())
    }
    pub(in crate::native) fn check_selected_parent(
        &self,
        prior: &Self,
        installation: &str,
        epoch: u64,
    ) -> Outcome<()> {
        let l = self.lifecycle.as_ref().ok_or("missing lifecycle")?;
        let prev = prior
            .lifecycle
            .as_ref()
            .ok_or("missing previous lifecycle")?;
        if (self.ms146, self.ms147, self.sales128) != (prior.ms146, prior.ms147, prior.sales128)
            || l.query() != prev.query()
            || l.before.revision < prev.revision
            || l.source_revision < prev.source_revision
        {
            return Err("regressing selected head".into());
        }
        let valid = if l.before.revision == prev.revision {
            if l.source_revision == l.revision {
                self.matches_parent(prior, installation, epoch)
            } else if self.delivery_revision() != prior.delivery_revision() {
                self.matches_delivery_control(prior)
            } else {
                self.matches_control(prior)
            }
        } else {
            self.delivery_follows(prior, "gap")
                && self.follows_source(prior, prev, l)
                && l.follows(prev, prior.boundary(), self.ms146())
        };
        if !valid {
            return Err("discontinuous selected head".into());
        }
        Ok(())
    }
    pub(in crate::native) fn source_revision(&self) -> Option<u64> {
        self.lifecycle.as_ref().map(|l| l.source_revision)
    }

    pub(in crate::native) fn lifecycle_operation_id(&self) -> u64 {
        self.lifecycle.as_ref().map_or(0, |l| l.id().0)
    }

    pub(in crate::native) fn pending_snapshot_count(&self) -> Option<usize> {
        let l = self.lifecycle.as_ref()?;
        l.pending()?.snapshot_len(self.ms146())
    }

    pub(in crate::native) fn pending_tail_len(&self) -> Option<usize> {
        let l = self.lifecycle.as_ref()?;
        Some(l.pending()?.tail.len())
    }

    pub(in crate::native) fn lifecycle_transition_state(
        &self,
    ) -> Option<(bool, bool, u64, Option<usize>, bool, bool)> {
        let l = self.lifecycle.as_ref()?;
        let pending = l.pending();
        let inline_cancel = l.last.as_ref().is_some_and(|r| {
            matches!(
                r.phase,
                Phase::Cancelled(at, Reason::Capacity | Reason::InputCapacity)
                    if at == self.boundary()
            )
        });
        Some((
            l.before.pending,
            pending.is_some(),
            l.id().0,
            pending.and_then(|b| b.snapshot_len(self.ms146())),
            pending.is_some_and(|b| b.tail.is_empty()),
            inline_cancel,
        ))
    }

    fn check_live(&self) -> Outcome<()> {
        let Some(l) = &self.lifecycle else {
            return Ok(());
        };
        let coverage_ok = if self.ms146() {
            l.coverage.is_none() && l.coverage_count == Some(self.images.len())
        } else {
            l.coverage_count.is_none()
                && l.coverage
                    .as_ref()
                    .is_some_and(|c| self.images.values().eq(c))
        };
        if !coverage_ok || l.active().map(|a| a.plan) != l.live.as_ref().map(View::plan) {
            return Err("wrong live continuation".into());
        }
        if self.ms146()
            && let Some(b) = l.pending()
            && (Some(l.snapshot.len()) != b.snapshot_count
                || l.snapshot.windows(2).any(|w| w[0].key() >= w[1].key())
                || !replay_with_limit(
                    &l.snapshot,
                    b.tail.iter().map(|d| d.changes.as_slice()),
                    self.images.values(),
                    self.source_limit(),
                ))
        {
            return Err("wrong live build snapshot".into());
        }
        if let Some(live) = &l.live {
            live.verify(&self.images)?;
            if live.counts() != &l.rows || live.app != l.app {
                return Err("wrong live rows".into());
            }
        }
        Ok(())
    }
}
struct Scratch {
    view: View,
    copied: usize,
    applied: usize,
    verified: Option<(u64, Operation, Boundary)>,
}

fn profile_view(plan: Plan, query: Option<ApplicationQuery>, rows: usize) -> Outcome<View> {
    Ok(match query {
        Some(query) => View::profile_application(plan, query, rows),
        None => View::new_profile(plan, rows),
    })
}

fn clock() -> Option<u64> {
    if crate::native::subscription::enabled() {
        return crate::native::subscription::now().ok();
    }
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_millis(),
    )
    .ok()
}

fn inserts(rows: impl Iterator<Item = Row>) -> Vec<Change> {
    rows.map(|r| Change {
        old: None,
        new: Some(r),
        note: None,
    })
    .collect()
}

impl Lifecycle {
    fn active(&self) -> Option<Selected> {
        self.last.as_ref().and_then(Intent::active)
    }
    fn pending(&self) -> Option<&Build> {
        match &self.last.as_ref()?.phase {
            Phase::Pending(b) => Some(b),
            _ => None,
        }
    }
    fn id(&self) -> Operation {
        self.last.as_ref().map_or(Operation(0), |r| r.id)
    }
    fn cancel(&mut self, at: Boundary, reason: Reason) -> Outcome<()> {
        let r = self.last.as_mut().ok_or("no build")?;
        if !matches!(r.phase, Phase::Pending(_)) {
            return Err("stale cancellation".into());
        }
        r.phase = Phase::Cancelled(at, reason);
        self.scratch = None;
        Ok(())
    }
}

impl Build {
    fn expired(&self, now: Option<u64>) -> bool {
        now.and_then(|t| t.checked_sub(self.started_ms))
            .is_none_or(|age| age >= WINDOW_MS)
    }
    fn fits(&self, changes: usize) -> bool {
        self.tail.len() < TAIL
            && self
                .tail
                .iter()
                .try_fold(changes, |n, d| n.checked_add(d.changes.len()))
                .is_some_and(|n| n <= ROWS)
    }
}
impl Build {
    fn validate_with_rows(
        &self,
        mut point: Boundary,
        state: &State,
        row_limit: usize,
    ) -> Outcome<()> {
        if self.started_ms.checked_add(WINDOW_MS).is_none() {
            return Err("invalid build snapshot".into());
        }
        if state.ms146() {
            if self.snapshot.is_some() || self.snapshot_count.is_none_or(|n| n > row_limit) {
                return Err("invalid build snapshot".into());
            }
        } else {
            let Some(snapshot) = &self.snapshot else {
                return Err("invalid build snapshot".into());
            };
            if self.snapshot_count.is_some()
                || snapshot.windows(2).any(|w| w[0].key() >= w[1].key())
            {
                return Err("invalid build snapshot".into());
            }
            for row in snapshot {
                row.validate()?;
            }
        }
        let mut remaining = ROWS;
        let mut mapped = false;
        for d in &self.tail {
            remaining = remaining
                .checked_sub(d.changes.len())
                .ok_or("tail capacity")?;
            if d.parent != point.end
                || d.next.end <= point.end
                || d.next.xid == 0
                || point.sequence.checked_add(1) != Some(d.next.sequence)
                || d.changes.is_empty()
            {
                return Err("discontinuous build".into());
            }
            if !state.group_cuts_fit(point, d.next) {
                return Err("frozen group contradicts retained input".into());
            }
            // A retained build may straddle the first pgoutput relation with an unused note.
            if state.delivering() && state.mapping_version() == 2 {
                mapped |= d.changes.iter().any(|change| change.note.is_some());
                State::check_delivery_notes(&d.changes)?;
            }
            State::validate_mutations(&d.changes, false, mapped)?;
            point = d.next;
        }
        if point != state.boundary()
            || self
                .tail
                .last()
                .is_some_and(|d| d.changes != state.receipt.2)
        {
            return Err("missing build input".into());
        }
        Ok(())
    }
}
impl State {
    fn boundary(&self) -> Boundary {
        Boundary {
            sequence: self.sequence.0,
            end: self.cut,
            xid: self.receipt.1,
        }
    }
    pub(in crate::native) fn init_lifecycle(&mut self) {
        self.lifecycle = Some(Lifecycle::default());
    }
    pub(in crate::native) fn init_application(&mut self, query: ApplicationQuery) {
        self.lifecycle = Some(Lifecycle {
            app: Some(Application::absent(query)),
            ..Default::default()
        });
    }
    pub(super) fn init_ms146_lifecycle(&mut self) -> Outcome<()> {
        let l = self.lifecycle.as_mut().ok_or("missing ms146 lifecycle")?;
        l.coverage = None;
        l.coverage_count = Some(0);
        l.snapshot.clear();
        Ok(())
    }
    pub(in crate::native) fn restore_ms146_snapshot(&mut self, actual: Vec<Row>) -> Outcome<()> {
        let source_limit = self.source_limit();
        let ms147 = self.ms147;
        let order_limit = self.order_limit();
        if ms147
            && actual
                .iter()
                .filter(|row| matches!(row, Row::O(..)))
                .count()
                > order_limit
        {
            return Err("MS-147 order capacity".into());
        }
        let l = self.lifecycle.as_mut().ok_or("missing ms146 lifecycle")?;
        if let Some(b) = l.pending() {
            if Some(actual.len()) != b.snapshot_count
                || actual.windows(2).any(|w| w[0].key() >= w[1].key())
                || !replay_with_limit(
                    &actual,
                    b.tail.iter().map(|d| d.changes.as_slice()),
                    self.images.values(),
                    source_limit,
                )
            {
                return Err("wrong build snapshot coverage".into());
            }
            l.snapshot = actual;
        } else if !actual.is_empty() {
            return Err("unexpected build snapshot record".into());
        } else {
            l.snapshot.clear();
        }
        Ok(())
    }
    pub(super) fn active_application(&self) -> Option<&Application> {
        let l = self.lifecycle.as_ref()?;
        l.active()?;
        l.app.as_ref()
    }
    pub(super) fn publication_matches_plan(&self, sequence: u64, physical: u64) -> bool {
        let Some(l) = &self.lifecycle else {
            return false;
        };
        let (Some(active), Some(intent)) = (l.active(), &l.last) else {
            return false;
        };
        let current = active.generation.0;
        let Some((switch, old)) = l.replaced_plan else {
            return physical == current
                && !(matches!(intent.phase, Phase::Active(_)) && intent.parent.is_some());
        };
        let valid = match intent.phase {
            Phase::Active(at) => {
                switch == at.sequence && intent.parent.is_some_and(|p| old.0 <= p.generation.0)
            }
            Phase::Pending(_) | Phase::Cancelled(..) => switch <= intent.start.sequence,
            Phase::Dropped => false,
        };
        valid
            && switch != 0
            && old.0 > 0
            && old.0 < current
            && match sequence.cmp(&switch) {
                std::cmp::Ordering::Less => physical <= old.0,
                std::cmp::Ordering::Equal => physical == old.0,
                std::cmp::Ordering::Greater => physical == current,
            }
    }
    pub(super) fn physical_generation(&self) -> Option<u64> {
        self.lifecycle.as_ref()?.active().map(|a| a.generation.0)
    }
    pub(in crate::native) fn application_query(&self) -> Option<ApplicationQuery> {
        self.lifecycle.as_ref().and_then(Lifecycle::query)
    }
    pub(in crate::native) fn online(&self) -> bool {
        self.lifecycle.is_some()
    }
    pub(in crate::native) fn pristine(&self) -> bool {
        self.lifecycle
            .as_ref()
            .is_none_or(|l| l.last.is_none() && l.delivery_revision.unwrap_or(0) == 0)
    }
    pub(in crate::native) fn remember_sizes(&mut self, sizes: [usize; 3]) {
        self.wal_sizes = sizes;
    }
    pub(in crate::native) fn pending(&self) -> bool {
        self.lifecycle
            .as_ref()
            .is_some_and(|l| l.pending().is_some())
    }
    pub(in crate::native) fn needs_step(&self) -> bool {
        self.pending()
            && self
                .lifecycle
                .as_ref()
                .and_then(|l| l.scratch.as_ref())
                .is_none_or(|s| s.verified.is_none())
    }
    #[cfg(test)]
    pub(in crate::native) fn age_pending_build(&mut self) {
        let last = self.lifecycle.as_mut().unwrap().last.as_mut().unwrap();
        let Phase::Pending(build) = &mut last.phase else {
            panic!("pending build required")
        };
        build.started_ms = 0;
    }

    pub(in crate::native) fn expired(&self) -> bool {
        self.lifecycle
            .as_ref()
            .and_then(Lifecycle::pending)
            .is_some_and(|b| b.expired(clock()))
    }

    pub(super) fn view(&self) -> Json {
        let Some(l) = &self.lifecycle else {
            return json!({"error":"unsupported command"});
        };
        let Some(a) = l.active() else {
            return json!({"error":"absent"});
        };
        if let Some(app) = &l.app {
            return json!({"generation":a.generation, "plan":a.plan, "cut":self.cut,
                "sequence":self.sequence, "query":app.query.id(), "types":app.query.output_types(),
                "scale":2, "rows":app.cells()});
        }
        json!({"generation":a.generation,"plan":a.plan,"cut":self.cut,"sequence":self.sequence,"rows":l.rows})
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(in crate::native) fn activation_charge(&self) -> Option<usize> {
        self.lifecycle.as_ref().map(|l| l.work)
    }

    pub(in crate::native) fn record_activation_work(&mut self, work: usize) -> Outcome<()> {
        self.lifecycle.as_mut().ok_or("missing online head")?.work = work;
        Ok(())
    }

    pub(in crate::native) fn status(&self) -> Json {
        let Some(l) = &self.lifecycle else {
            return json!({"status":"rejected"});
        };
        let Some(r) = &l.last else {
            return json!({"status":"absent"});
        };
        let (status, at, reason) = match &r.phase {
            Phase::Dropped => ("dropped", r.start, None),
            Phase::Cancelled(at, Reason::InputCapacity) => {
                ("cancelled", *at, Some(&Reason::Capacity))
            }
            Phase::Cancelled(at, why) => ("cancelled", *at, Some(why)),
            Phase::Active(at) => ("active", *at, None),
            Phase::Pending(_) if l.scratch.as_ref().is_some_and(|s| s.verified.is_some()) => {
                ("verified", self.boundary(), None)
            }
            Phase::Pending(_) => ("pending", self.boundary(), None),
        };
        let s = l.scratch.as_ref();
        let b = l.pending();
        let mut value = json!({"activation_work":l.work,"status":status,"operation":r.id,"parent":r.parent,"active":l.active(),
            "start":r.start,"at":at,"reason":reason,"copied":s.map_or(0,|s|s.copied),
            "applied":s.map_or(0,|s|s.applied),"retained":b.map_or(0,|b|b.tail.len()),
            "started_ms":b.map(|b|b.started_ms)});
        if let Some(app) = &l.app {
            value["query"] = json!(app.query.id());
            value["access"] = json!(l.live.as_ref().map(|v| v.access));
        }
        value
    }
    pub(super) fn advance_view(&mut self, parent: SourceEnd) -> Outcome<()> {
        let next = self.boundary();
        let source_limit = self.source_limit();
        let keyed = self.ms146();
        let Some(l) = &mut self.lifecycle else {
            return Ok(());
        };
        if self.images.len() > source_limit || self.receipt.2.len() > ROWS {
            return Err("online source capacity".into());
        }
        l.begin(true)?;
        if keyed {
            l.coverage = None;
            l.coverage_count = Some(self.images.len());
        } else {
            l.coverage = Some(self.images.values().cloned().collect());
            l.coverage_count = None;
        }
        if let Some(live) = &mut l.live {
            live.apply(&self.receipt.2)?;
            l.rows.clone_from(live.counts());
            l.app.clone_from(&live.app);
        }
        if let Some(Intent {
            phase: Phase::Pending(b),
            ..
        }) = &mut l.last
        {
            if let Some(s) = &mut l.scratch {
                s.verified = None;
            }
            if !b.fits(self.receipt.2.len()) {
                l.cancel(
                    next,
                    if self.delivery.is_some() {
                        Reason::InputCapacity
                    } else {
                        Reason::Capacity
                    },
                )?;
            } else {
                b.tail.push(Delta {
                    parent,
                    next,
                    changes: self.receipt.2.clone(),
                });
            }
        }
        Ok(())
    }

    pub(super) fn restore_view(&mut self) -> Outcome<()> {
        self.validate_lifecycle(self.counts())?;
        let source_limit = self.source_limit();
        let ms147 = self.ms147;
        let Some(l) = &mut self.lifecycle else {
            return Ok(());
        };
        if let Some(active) = l.active() {
            let mut view = if ms147 {
                match l.query() {
                    Some(query) => View::profile_application(active.plan, query, source_limit),
                    None => View::new_profile(active.plan, source_limit),
                }
            } else {
                View::bound(active.plan, l.query())
            };
            let mut chunk = Vec::with_capacity(MS147_TURN);
            let reverse = orders_first(ms147, active.plan, l.query());
            let mut rows = self.images.values();
            while let Some(row) = if reverse {
                rows.next_back()
            } else {
                rows.next()
            } {
                chunk.push(Change {
                    old: None,
                    new: Some(row.clone()),
                    note: None,
                });
                if chunk.len() == MS147_TURN {
                    view.apply(&chunk)?;
                    chunk.clear();
                }
            }
            if !chunk.is_empty() {
                view.apply(&chunk)?;
            }
            l.live = Some(view);
        }
        self.check_live()
    }

    // An obsolete active head can be followed by a drop and never hydrated.
    // On ms146-v1/, full-row receipt/view verification collapses into
    // State::restore_mode (which holds the scanned live keyspace), while
    // validate_lifecycle and seal checks remain mandatory on every head.
    pub(in crate::native) fn validate_recovered_head(&self, sizes: [usize; 3]) -> Outcome<()> {
        self.validate_lifecycle(sizes)?;
        if !self.ms146()
            && let Some(l) = &self.lifecycle
        {
            let coverage = l.coverage.as_deref().ok_or("missing legacy coverage")?;
            self.verify_receipt(
                coverage
                    .iter()
                    .map(|row| (row.key(), row.clone()))
                    .collect(),
            )?;
            if l.active().is_some() {
                if let Some(app) = &l.app {
                    app.verify(coverage.iter())?;
                } else {
                    View::verify_counts(coverage.iter(), &l.rows)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn unbound_cuts_fit(&self, seed: SourceEnd) -> bool {
        // Orders already require a published seed. R3 can fail at the seed itself.
        if self
            .overlap
            .as_ref()
            .is_some_and(|o| o.r3_failed.is_some() && o.r3_cut.0 != 0 && o.r3_cut < seed)
        {
            return false;
        }
        self.group_cuts_fit(
            Boundary {
                sequence: 1,
                end: seed,
                xid: 0,
            },
            self.boundary(),
        )
    }

    // A group's last good cut and first failure are consecutive transactions.
    // Check every known interval, including individual retained changes.
    fn group_cuts_fit(&self, from: Boundary, to: Boundary) -> bool {
        let Some(n) = to.sequence.checked_sub(from.sequence) else {
            return false;
        };
        let Some(mut max_steps) = to.end.0.checked_sub(from.end.0) else {
            return false;
        };
        let mut pairs = [
            self.failed.map(|f| (self.orders_cut, f)),
            self.overlap
                .as_ref()
                .and_then(|o| o.r3_failed.map(|f| (o.r3_cut, f))),
        ];
        pairs.sort_unstable();
        if pairs[0] == pairs[1] {
            pairs[0] = None;
        }
        // At most two frozen pairs and three open gaps. Only gaps can absorb extra inputs.
        let mut last = from.end;
        let mut min_steps = 0;
        for (good, failed) in pairs.into_iter().flatten() {
            if failed <= from.end || good >= to.end {
                continue;
            }
            if good < last || good >= failed || failed > to.end {
                return false;
            }
            min_steps += 1 + u64::from(last < good);
            // The disjoint open interiors cannot contain any other transaction end.
            max_steps -= failed.0 - good.0 - 1;
            last = failed;
        }
        min_steps += u64::from(last < to.end);
        (min_steps..=max_steps).contains(&n)
    }

    pub(in crate::native) fn validate_lifecycle(&self, sizes: [usize; 3]) -> Outcome<()> {
        self.validate_lifecycle_with_rows(sizes, self.source_limit(), self.ms147)
    }
    fn validate_lifecycle_with_rows(
        &self,
        sizes: [usize; 3],
        row_limit: usize,
        ms147: bool,
    ) -> Outcome<()> {
        if self.ms146() && (!self.delivering() || self.application_query().is_none()) {
            return Err("ms146 requires delivery application profile".into());
        }
        if !self.delivering()
            && self
                .application_query()
                .is_some_and(|q| ApplicationQuery::from_id(q.id()).is_none())
        {
            return Err("query requires MS-140 delivery profile".into());
        }
        let Some(l) = &self.lifecycle else {
            return Ok(());
        };
        let seed = Boundary {
            sequence: 1,
            end: self.online_seed()?,
            xid: 0,
        };
        let coverage_valid = if self.ms146() {
            l.coverage.is_none() && l.coverage_count == Some(sizes[0])
        } else {
            l.coverage_count.is_none()
                && l.coverage.as_ref().is_some_and(|c| {
                    c.len() == sizes[0] && !c.windows(2).any(|w| w[0].key() >= w[1].key())
                })
        };
        if l.replaced_plan.is_some() && (!self.delivers_view() || l.active().is_none())
            || !l.legal(self.boundary())
            || l.delivery_revision
                != (self
                    .delivering()
                    .then_some(self.delivery_revision())
                    .filter(|r| *r > 0))
            || (if self.sales128 {
                self.failed.is_some() || self.orders_cut.0 != 0 || sizes[2] != 0
            } else {
                self.failed.is_none() && self.orders_cut != self.cut
            })
            || self
                .overlap
                .as_ref()
                .is_some_and(|o| o.r3_failed.is_none() && o.r3_cut != self.cut)
            || !self.group_cuts_fit(seed, self.boundary())
            || self
                .failed
                .is_some_and(|f| !self.valid_failure(false, self.orders_cut, f))
            || self.overlap.as_ref().is_some_and(|o| {
                o.r3_failed
                    .is_some_and(|f| !self.valid_failure(true, o.r3_cut, f))
            })
            || !coverage_valid
            || sizes[0] > row_limit
            || sizes[1..].iter().any(|&n| n > ROWS)
            || l.rows.len() > ROWS
            || (l.active().is_none() && !l.empty_result())
            || (l.app.is_some() && (!l.rows.is_empty() || self.overlap.is_none()))
            || self.overlap.as_ref().is_some_and(|o| {
                o.mode != 5
                    || [o.r2.len(), o.r3.len(), o.r4.len(), o.r5.len()]
                        .into_iter()
                        .any(|n| n > ROWS)
            })
            || l.last.as_ref().is_some_and(|intent| {
                if ms147 {
                    intent.profile_plan != Some(Plan::Indexed)
                } else {
                    intent.profile_plan.is_some()
                }
            })
        {
            return Err("invalid online binding".into());
        }
        if let Some(coverage) = &l.coverage {
            for row in coverage {
                row.validate()?;
            }
        }
        if let Some(r) = &l.last {
            let at = match &r.phase {
                Phase::Pending(b) => {
                    b.validate_with_rows(r.start, self, row_limit)?;
                    if !self.ms146() {
                        let snap = b.snapshot.as_deref().ok_or("missing build snapshot")?;
                        let cov = l.coverage.as_deref().ok_or("missing legacy coverage")?;
                        if !replay_with_limit(
                            snap,
                            b.tail.iter().map(|d| d.changes.as_slice()),
                            cov.iter(),
                            row_limit,
                        ) {
                            return Err("wrong build coverage".into());
                        }
                    }
                    self.boundary()
                }
                Phase::Cancelled(at, _) | Phase::Active(at) => *at,
                Phase::Dropped if r.parent.is_some() => r.start,
                Phase::Dropped => return Err("drop without generation".into()),
            };
            // Capacity cancellation can consume the first transaction that did not fit.
            let inline = matches!(r.phase, Phase::Cancelled(_, Reason::InputCapacity));
            if inline
                && (!self.delivering()
                    || at.sequence <= r.start.sequence
                    || (l.before.pending && l.revision != l.source_revision))
            {
                return Err("invalid inline cancellation".into());
            }
            let limit = if inline
                || !self.delivering()
                    && l.source_revision == l.revision
                    && matches!(r.phase, Phase::Cancelled(_, Reason::Capacity))
            {
                TAIL + 1
            } else {
                TAIL
            };
            if r.id.0 == 0
                || r.parent
                    .is_some_and(|p| p.generation.0 == 0 || p.generation.0 >= r.id.0)
                || !seed.precedes(r.start)
                || at
                    .sequence
                    .checked_sub(r.start.sequence)
                    .is_none_or(|n| n > limit as u64)
                || !self.group_cuts_fit(seed, r.start)
                || !self.group_cuts_fit(r.start, at)
                || !self.group_cuts_fit(at, self.boundary())
                || !r.start.precedes(at)
                || !at.precedes(self.boundary())
            {
                return Err("invalid lifecycle outcome".into());
            }
        }
        Ok(())
    }
}

impl Boundary {
    fn precedes(self, other: Self) -> bool {
        (self.sequence == 1) == (self.xid == 0)
            && (self == other || self.sequence < other.sequence && self.end < other.end)
    }
}
impl State {
    fn same_source(&self, prior: &Self, a: &Lifecycle, b: &Lifecycle) -> bool {
        let same_coverage = if self.ms146() {
            b.coverage.is_none()
                && a.coverage.is_none()
                && b.coverage_count.is_some()
                && b.coverage_count == a.coverage_count
        } else {
            b.coverage_count.is_none()
                && a.coverage_count.is_none()
                && b.coverage.is_some()
                && b.coverage == a.coverage
        };
        (self.ms146, self.ms147, self.sales128) == (prior.ms146, prior.ms147, prior.sales128)
            && a.query() == b.query()
            && b.source_revision == a.source_revision
            && same_coverage
            && self.boundary() == prior.boundary()
            && self.receipt == prior.receipt
            && self.seed == prior.seed
            && self.orders_cut == prior.orders_cut
            && self.failed == prior.failed
            && self.binding == prior.binding
            && self.direct == prior.direct
            && self.overlap == prior.overlap
            && self.wal_sizes == prior.wal_sizes
    }

    fn follows_source(&self, prior: &Self, a: &Lifecycle, b: &Lifecycle) -> bool {
        if (self.ms146, self.ms147, self.sales128) != (prior.ms146, prior.ms147, prior.sales128) {
            return false;
        }
        let Some(advance) = self.sequence.0.checked_sub(prior.sequence.0) else {
            return false;
        };
        let Some(operations) = b.id().0.checked_sub(a.id().0) else {
            return false;
        };
        let Some(deliveries) = self
            .delivery_revision()
            .checked_sub(prior.delivery_revision())
        else {
            return false;
        };
        let finish =
            (operations != 0 || a.pending().is_some()) && b.separate_finish(prior.sequence.0);
        if b.revision
            .checked_sub(a.revision)
            .and_then(|n| n.checked_sub(u64::from(finish)))
            .and_then(|n| n.checked_sub(advance))
            .and_then(|n| n.checked_sub(deliveries))
            .is_none_or(|n| n < operations)
        {
            return false;
        }
        if b.source_revision == a.source_revision {
            // A compacted interval can contain only delivery operations.
            return (operations > 0 || deliveries > 0) && self.same_source(prior, a, b);
        }
        // Validate the shortest surviving interval crossing this compaction gap.
        let next = b.last.as_ref().map_or(self.boundary(), |r| {
            if r.start.sequence > prior.sequence.0 {
                return r.start;
            }
            match r.phase {
                Phase::Active(at) | Phase::Cancelled(at, _) if at.sequence > prior.sequence.0 => at,
                _ => self.boundary(),
            }
        });
        if advance == 0
            || self.cut <= prior.cut
            || self.binding != prior.binding
                && !(self.delivering()
                    && self.binding_source() == prior.binding_source()
                    && prior.mapping_version() == 1
                    && self.mapping_version() == 2)
            || b.source_revision
                .checked_sub(a.revision)
                .is_none_or(|n| n < advance)
            || !self.group_cuts_fit(prior.boundary(), next)
            || !self.preserves_groups(prior, advance > 1)
        {
            return false;
        }
        if advance != 1 {
            return true;
        }
        if self.ms146() {
            matches!(
                (a.coverage_count, b.coverage_count),
                (Some(prev), Some(next))
                    if checked_apply_delta(prev, &self.receipt.2, next, self.source_limit())
            )
        } else {
            matches!(
                (&a.coverage, &b.coverage),
                (Some(prev), Some(next))
                    if replay(prev, std::iter::once(self.receipt.2.as_slice()), next)
            )
        }
    }

    // A control batch changes only the lifecycle field. The size tuple
    // describes the three external maps and must also remain unchanged.
    pub(in crate::native) fn matches_control(&self, prior: &Self) -> bool {
        let (Some(a), Some(b)) = (&prior.lifecycle, &self.lifecycle) else {
            return false;
        };
        if (self.ms146, self.ms147, self.sales128) != (prior.ms146, prior.ms147, prior.sales128)
            || b.before != a.parent()
            || b.delivery_revision != a.delivery_revision
            || a.active() == b.active() && a.replaced_plan != b.replaced_plan
            || !self.same_source(prior, a, b)
            || !self.delivery_follows(prior, "lifecycle")
        {
            return false;
        }
        let Some(new) = &b.last else { return false };
        if let Some(old) = &a.last
            && matches!(old.phase, Phase::Pending(_))
        {
            return new.id == old.id
                && new.parent == old.parent
                && new.start == old.start
                && match new.phase {
                    Phase::Cancelled(at, why) => {
                        why != Reason::InputCapacity && at == self.boundary() && a.same_result(b)
                    }
                    Phase::Active(at) => {
                        at == self.boundary() && (old.parent.is_none() || a.same_result(b))
                    }
                    _ => false,
                };
        }
        a.id().0.checked_add(1) == Some(new.id.0)
            && new.parent == a.active()
            && new.start == self.boundary()
            && match &new.phase {
                Phase::Pending(build) => {
                    build.tail.is_empty()
                        && build.snapshot_len(self.ms146()) == Some(self.wal_sizes[0])
                        && a.same_result(b)
                }
                Phase::Dropped => new.parent.is_some() && b.empty_result(),
                _ => false,
            }
    }

    pub(in crate::native) fn matches_delivery_control(&self, prior: &Self) -> bool {
        let (Some(a), Some(b)) = (&prior.lifecycle, &self.lifecycle) else {
            return false;
        };
        (self.ms146, self.ms147, self.sales128) == (prior.ms146, prior.ms147, prior.sales128)
            && b.before == a.parent()
            && b.revision > a.revision
            && b.source_revision == a.source_revision
            && b.delivery_revision == Some(self.delivery_revision())
            && prior.delivery_revision().checked_add(1) == Some(self.delivery_revision())
            && a.pending().is_none()
            && b.pending().is_none()
            && a.last == b.last
            && a.replaced_plan == b.replaced_plan
            && a.same_result(b)
            && self.same_source(prior, a, b)
            && self.delivery_follows(prior, "delivery")
    }

    pub(super) fn matches_extension(&self, prior: &Self) -> bool {
        let (Some(a), Some(b)) = (&prior.lifecycle, &self.lifecycle) else {
            return self.online() == prior.online()
                && (self.ms146, self.ms147, self.sales128)
                    == (prior.ms146, prior.ms147, prior.sales128);
        };
        let coverage_step = if self.ms146() {
            matches!(
                (a.coverage_count, b.coverage_count),
                (Some(prev), Some(next))
                    if checked_apply_delta(prev, &self.receipt.2, next, self.source_limit())
            )
        } else {
            matches!(
                (&a.coverage, &b.coverage),
                (Some(prev), Some(next))
                    if replay(prev, std::iter::once(self.receipt.2.as_slice()), next)
            )
        };
        if (self.ms146, self.ms147, self.sales128) != (prior.ms146, prior.ms147, prior.sales128)
            || a.query() != b.query()
            || a.replaced_plan != b.replaced_plan
            || b.before != a.parent()
            || b.source_revision != b.revision
            || b.delivery_revision != a.delivery_revision
            || !self.delivery_follows(prior, "data")
            || !coverage_step
        {
            return false;
        }
        let Some(before) = a.pending() else {
            return a.last == b.last;
        };
        let (Some(old), Some(new)) = (&a.last, &b.last) else {
            return false;
        };
        if old.id != new.id || old.parent != new.parent || old.start != new.start {
            return false;
        }
        match &new.phase {
            Phase::Cancelled(at, why) => {
                *why == (if self.delivering() {
                    Reason::InputCapacity
                } else {
                    Reason::Capacity
                }) && *at == self.boundary()
            }
            Phase::Pending(after) => {
                after.extends(before, self.ms146())
                    && after.tail.split_last().is_some_and(|(last, prefix)| {
                        prefix.len() == before.tail.len()
                            && last.parent == prior.cut
                            && last.next == self.boundary()
                            && last.changes == self.receipt.2
                    })
            }
            _ => false,
        }
    }
}
#[derive(Clone, Copy)]
pub(in crate::native) enum Control {
    Build(u64, u64, SourceEnd),
    Drop(u64, u64, SourceEnd),
    Step(u64),
    Verify(u64),
    Activate(u64, SourceEnd),
    Cancel(u64),
    Status,
}

impl Control {
    pub(in crate::native) fn needs_idle_delivery(&self) -> bool {
        matches!(self, Self::Build(..) | Self::Drop(..) | Self::Activate(..))
    }

    pub(in crate::native) fn parse(cmd: &str) -> Option<Self> {
        let args: Vec<_> = cmd.split_ascii_whitespace().collect();
        let num = |s: &str| s.parse::<u64>().ok();
        Some(match args.as_slice() {
            ["build", id, parent, cut] => Self::Build(num(id)?, num(parent)?, SourceEnd(num(cut)?)),
            ["drop", id, parent, cut] => Self::Drop(num(id)?, num(parent)?, SourceEnd(num(cut)?)),
            ["step", id] => Self::Step(num(id)?),
            ["verify", id] => Self::Verify(num(id)?),
            ["activate", id, cut] => Self::Activate(num(id)?, SourceEnd(num(cut)?)),
            ["cancel", id] => Self::Cancel(num(id)?),
            ["status"] => Self::Status,
            _ => return None,
        })
    }
}

pub(in crate::native) enum Decision {
    Reject,
    Report,
    Start,
    Finish,
    Progress(bool),
}

impl State {
    pub(in crate::native) fn decide(&self, cmd: Control, epoch: u64) -> Decision {
        use Decision::*;
        let Some(l) = &self.lifecycle else {
            return Reject;
        };
        match cmd {
            Control::Status => Report,
            Control::Build(id, parent, at) | Control::Drop(id, parent, at) => {
                let drop = matches!(cmd, Control::Drop(..));
                if let Some(r) = &l.last
                    && r.id == Operation(id)
                {
                    return if r.parent.map_or(0, |p| p.generation.0) == parent
                        && at == r.start.end
                        && matches!(r.phase, Phase::Dropped) == drop
                    {
                        Report
                    } else {
                        Reject
                    };
                }
                if l.pending().is_some()
                    || l.id().0.checked_add(1) != Some(id)
                    || self.cut != at
                    || l.active().map_or(0, |p| p.generation.0) != parent
                {
                    return Reject;
                }
                if !drop {
                    Start
                } else if parent != 0 {
                    Finish
                } else {
                    Reject
                }
            }
            Control::Activate(id, cut) => {
                let Some(r) = &l.last else { return Reject };
                if Operation(id) != r.id {
                    return Reject;
                }
                if matches!(r.phase,Phase::Active(at) if at.end==cut) {
                    return Report;
                }
                if cut == self.cut
                    && l.pending().is_some()
                    && l.scratch.as_ref().and_then(|s| s.verified)
                        == Some((epoch, r.id, self.boundary()))
                {
                    Finish
                } else {
                    Reject
                }
            }
            Control::Cancel(id) if Operation(id) == l.id() && l.pending().is_some() => Finish,
            Control::Cancel(id)
                if Operation(id) == l.id()
                    && l.last
                        .as_ref()
                        .is_some_and(|r| matches!(r.phase, Phase::Cancelled(..))) =>
            {
                Report
            }
            Control::Step(id) | Control::Verify(id)
                if Operation(id) == l.id() && l.pending().is_some() =>
            {
                Progress(matches!(cmd, Control::Verify(_)))
            }
            _ => Reject,
        }
    }

    fn progress_with_profile(
        &mut self,
        epoch: u64,
        drain: bool,
        profile: Option<(usize, usize)>,
    ) -> Outcome<()> {
        let point = self.boundary();
        let ms146 = self.ms146();
        let l = self.lifecycle.as_mut().ok_or("no lifecycle")?;
        let r = l.last.as_ref().ok_or("no operation")?;
        let Phase::Pending(b) = &r.phase else {
            return Err("no pending intent".into());
        };
        let snapshot: &[Row] = if ms146 {
            if Some(l.snapshot.len()) != b.snapshot_count {
                return Err("missing build snapshot".into());
            }
            &l.snapshot
        } else {
            b.snapshot.as_deref().ok_or("missing build snapshot")?
        };

        let query = l.query();
        let target = r.target_with_profile(profile.is_some());
        let turn = profile.map_or(TURN, |(_, turn)| turn);
        let steps = profile.map_or(ROWS.div_ceil(TURN) + TAIL, |(rows, turn)| {
            rows.div_ceil(turn) + TAIL
        });
        let profile_view = match profile {
            Some((rows, _)) => Some(profile_view(target.plan, query, rows)?),
            None => None,
        };
        let s = l.scratch.get_or_insert_with(|| Scratch {
            view: profile_view.unwrap_or_else(|| View::bound(target.plan, query)),
            copied: 0,
            applied: 0,
            verified: None,
        });
        for _ in 0..=steps {
            if s.copied < snapshot.len() {
                let to = s
                    .copied
                    .checked_add(turn)
                    .ok_or("snapshot offset")?
                    .min(snapshot.len());
                let changes = if orders_first(self.ms147, target.plan, query) {
                    if turn < super::MS147_MAX_ORDERS {
                        return Err("short order turn".into());
                    }
                    let start = snapshot.len().checked_sub(to).ok_or("snapshot offset")?;
                    let end = snapshot
                        .len()
                        .checked_sub(s.copied)
                        .ok_or("snapshot offset")?;
                    inserts(snapshot[start..end].iter().rev().cloned())
                } else {
                    inserts(snapshot[s.copied..to].iter().cloned())
                };
                s.view.apply(&changes)?;
                s.copied = to;
                #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
                crate::native::hit("backfill")?;
            } else if let Some(d) = b.tail.get(s.applied) {
                s.view.apply(&d.changes)?;
                s.applied = s.applied.checked_add(1).ok_or("catchup offset")?;
                #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
                crate::native::hit("catchup")?;
            } else {
                s.view.verify(&self.images)?;
                if let Some(live) = &l.live
                    && (live.counts() != s.view.counts() || live.app != s.view.app)
                {
                    return Err("unequal views".into());
                }
                if s.view.query() != query
                    || s.view.plan() != target.plan
                    || s.applied != b.tail.len()
                    || s.copied != snapshot.len()
                {
                    return Err("wrong candidate".into());
                }
                s.verified = Some((epoch, r.id, point));
                return Ok(());
            }
            if !drain {
                return Ok(());
            }
        }
        Err("catchup limit".into())
    }
    pub(in crate::native) fn run_step(&mut self, epoch: u64, drain: bool) -> Outcome<bool> {
        let profile = self.ms147.then_some((MS147_SOURCE_ROWS, MS147_TURN));
        self.run_step_with_profile(epoch, drain, profile)
    }
    fn run_step_with_profile(
        &mut self,
        epoch: u64,
        drain: bool,
        profile: Option<(usize, usize)>,
    ) -> Outcome<bool> {
        self.validate_lifecycle_with_rows(
            self.counts(),
            profile.map_or(ROWS, |(rows, _)| rows),
            profile.is_some() || self.ms147,
        )?;
        self.check_live()?;
        if self.progress_with_profile(epoch, drain, profile).is_err() {
            self.abort_view(Reason::Evaluation)?;
            return Ok(false);
        }
        Ok(true)
    }

    pub(super) fn cancel_in_source_batch(&mut self) -> Outcome<()> {
        let at = self.boundary();
        self.lifecycle.as_mut().ok_or("missing intent")?.cancel(
            at,
            if self.delivery.is_some() {
                Reason::InputCapacity
            } else {
                Reason::Capacity
            },
        )
    }

    pub(in crate::native) fn abort_view(&mut self, why: Reason) -> Outcome<()> {
        let at = self.boundary();
        let l = self.lifecycle.as_mut().ok_or("no lifecycle")?;
        l.begin(false)?;
        l.cancel(at, why)?;
        self.trim_delivery()
    }

    pub(in crate::native) fn begin_delivery(&mut self) -> Outcome<()> {
        if !self.delivering() || self.pending() {
            return Err("delivery control during pending build".into());
        }
        let revision = self.delivery_revision();
        let l = self.lifecycle.as_mut().ok_or("missing online head")?;
        if l.delivery_revision.unwrap_or(0).checked_add(1) != Some(revision) {
            return Err("wrong delivery revision".into());
        }
        l.begin(false)?;
        l.delivery_revision = Some(revision);
        Ok(())
    }

    pub(in crate::native) fn select(&mut self, cmd: Control, epoch: u64) -> Outcome<()> {
        self.select_with_profile(cmd, epoch, self.ms147)
    }
    fn select_with_profile(&mut self, cmd: Control, epoch: u64, ms147: bool) -> Outcome<()> {
        if !matches!(self.decide(cmd, epoch), Decision::Start | Decision::Finish) {
            return Err("stale lifecycle control".into());
        }
        let view_delivery = self.delivers_view();
        let creating = self.target_sealed() && matches!(cmd, Control::Activate(..));
        let at = self.boundary();
        let keyed = self.ms146();
        let l = self.lifecycle.as_mut().ok_or("no lifecycle")?;
        l.begin(false)?;
        match cmd {
            Control::Build(id, ..) | Control::Drop(id, ..) => {
                let parent = l.active();
                let phase = if matches!(cmd, Control::Drop(..)) {
                    l.replaced_plan = None;
                    l.live = None;
                    l.rows.clear();
                    if let Some(app) = &mut l.app {
                        app.clear();
                    }
                    Phase::Dropped
                } else if keyed {
                    l.snapshot = self.images.values().cloned().collect();
                    Phase::Pending(Build {
                        started_ms: clock().ok_or("clock unavailable")?,
                        snapshot: None,
                        snapshot_count: Some(l.snapshot.len()),
                        tail: vec![],
                    })
                } else {
                    Phase::Pending(Build {
                        started_ms: clock().ok_or("clock unavailable")?,
                        snapshot: Some(self.images.values().cloned().collect()),
                        snapshot_count: None,
                        tail: vec![],
                    })
                };
                l.last = Some(Intent {
                    id: Operation(id),
                    parent,
                    start: at,
                    phase,
                    profile_plan: ms147.then_some(Plan::Indexed),
                });
            }
            Control::Activate(..) => {
                let query = l.query();
                let r = l.last.as_mut().ok_or("missing intent")?;
                let candidate = l.scratch.take().ok_or("missing candidate")?.view;
                candidate.verify(&self.images)?;
                if candidate.query() != query
                    || candidate.plan() != r.target_with_profile(ms147).plan
                    || l.live.as_ref().is_some_and(|live| {
                        live.verify(&self.images).is_err()
                            || live.counts() != candidate.counts()
                            || live.app != candidate.app
                            || live.counts() != &l.rows
                            || live.app != l.app
                    })
                {
                    return Err("invalid candidate".into());
                }
                l.rows.clone_from(candidate.counts());
                l.app.clone_from(&candidate.app);
                l.live = Some(candidate);
                // Multiple switches at one cut keep the original envelope's plan.
                if view_delivery
                    && let Some(old) = r.parent
                    && l.replaced_plan.is_none_or(|(cut, _)| cut != at.sequence)
                {
                    l.replaced_plan = Some((at.sequence, old.generation));
                }
                r.phase = Phase::Active(at);
            }
            Control::Cancel(_) => l.cancel(at, Reason::Operator)?,
            _ => return Err("not a selection".into()),
        }
        if creating {
            self.activate_delivery(crate::native::subscription::now()?)?;
        } else {
            self.trim_delivery()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::native) fn ms147_lifecycle_progress_probe(
        rows: Vec<Row>,
    ) -> Outcome<(Plan, usize, i64)> {
        const SOURCE: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";
        const SOURCE_ROWS: usize = 1_024;
        const PROFILE_TURN: usize = 32;
        if rows.len() > SOURCE_ROWS || rows.windows(2).any(|w| w[0].key() >= w[1].key()) {
            return Err("MS-147 lifecycle source".into());
        }
        let (plan, schemas) = crate::w1g_profile()?;
        let mut engine = Engine {
            sales: rock_engine::JoinCountEngine::new(&plan, crate::native::LIMITS)
                .map_err(|e| format!("MS-147 lifecycle kernel: {e:?}"))?,
            filtered: None,
            schemas,
            counters: Default::default(),
        };
        let mut state = State::new(SOURCE.into());
        state.init_lifecycle();
        state.apply(
            &mut engine,
            &Tx {
                xid: 0,
                lsn: SourceEnd(1),
                bytes: 0,
                changes: vec![
                    Change {
                        old: None,
                        new: Some(Row::C(1_001, "seed".into())),
                        note: None,
                    },
                    Change {
                        old: None,
                        new: Some(Row::O(9_001, 1_001, 1)),
                        note: None,
                    },
                ],
            },
        )?;
        state.images = rows.iter().cloned().map(|row| (row.key(), row)).collect();
        state.remember_sizes(state.counts());
        let lifecycle = state.lifecycle.as_mut().ok_or("missing lifecycle")?;
        lifecycle.coverage = Some(rows);
        lifecycle.coverage_count = None;
        state
            .check_live()
            .map_err(|e| format!("MS-147 pre-build live: {e}"))?;

        state.select_with_profile(Control::Build(1, 0, state.cut), 1, true)?;
        if !state.run_step_with_profile(1, true, Some((SOURCE_ROWS, PROFILE_TURN)))? {
            return Err("MS-147 lifecycle progression failed".into());
        }
        state
            .check_live()
            .map_err(|e| format!("MS-147 pending live: {e}"))?;
        state.select_with_profile(Control::Activate(1, state.cut), 1, true)?;
        state
            .check_live()
            .map_err(|e| format!("MS-147 active live: {e}"))?;
        state.validate_lifecycle_with_rows(state.counts(), SOURCE_ROWS, true)?;
        let lifecycle = state.lifecycle.as_ref().ok_or("missing lifecycle")?;
        let live = lifecycle
            .live
            .as_ref()
            .ok_or("missing active profile view")?;
        if !lifecycle
            .last
            .as_ref()
            .is_some_and(|intent| matches!(intent.phase, Phase::Active(_)))
            || live.plan() != Plan::Indexed
            || live.counts() != &lifecycle.rows
        {
            return Err("MS-147 Indexed activation".into());
        }
        Ok((
            live.plan(),
            state.images.len(),
            lifecycle.rows.values().try_fold(0i64, |n, value| {
                n.checked_add(*value).ok_or("MS-147 output sum")
            })?,
        ))
    }

    pub(super) fn emit_snapshot_tombstones(
        &self,
        batch: &mut WriteBatch,
        batch_rows: &mut usize,
    ) -> Outcome<usize> {
        if !self.ms146() {
            return Ok(0);
        }
        let Some(l) = &self.lifecycle else {
            return Ok(0);
        };
        if !l.before.pending || l.pending().is_some() {
            return Ok(0);
        }
        let op_id = l.id().0;
        let batch_limit = self.batch_row_limit();
        if op_id == 0
            || l.before.operation != l.id()
            || l.snapshot.len() > self.source_limit()
            || l.snapshot.windows(2).any(|w| w[0].key() >= w[1].key())
        {
            return Err("invalid snapshot tombstone handoff".into());
        }
        for row in &l.snapshot {
            count_batch_row_with_limit(batch_rows, batch_limit)?;
            batch.delete(snapshot_key(op_id, row.key()));
        }
        Ok(l.snapshot.len())
    }

    pub(in crate::native) fn control_batch_measured(
        &self,
    ) -> Outcome<(WriteBatch, usize, usize, usize)> {
        self.validate_lifecycle(self.counts())?;
        let batch_limit = self.batch_row_limit();
        let mut batch = WriteBatch::new();
        let mut batch_rows = 0usize;
        let bytes = self.encode_head()?;
        let head_bytes = bytes.len();
        if head_bytes > self.head_limit() {
            return Err("control head capacity".into());
        }
        let mut put_bytes = head_bytes;
        count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
        batch.put(b"0head", bytes);
        if self.ms146()
            && let Some(l) = &self.lifecycle
        {
            if !l.before.pending
                && let Some(b) = l.pending()
            {
                let op_id = l.id().0;
                if op_id == 0
                    || !b.tail.is_empty()
                    || Some(l.snapshot.len()) != b.snapshot_count
                    || l.snapshot.len() > self.source_limit()
                    || l.snapshot.windows(2).any(|w| w[0].key() >= w[1].key())
                {
                    return Err("invalid build snapshot batch".into());
                }
                for row in &l.snapshot {
                    let encoded = to_vec(row)?;
                    count_batch_row_with_limit(&mut batch_rows, batch_limit)?;
                    put_bytes = put_bytes
                        .checked_add(encoded.len())
                        .ok_or("counter overflow")?;
                    batch.put(snapshot_key(op_id, row.key()), encoded);
                }
            } else if l.before.pending && l.pending().is_none() {
                self.emit_snapshot_tombstones(&mut batch, &mut batch_rows)?;
            }
        }
        Ok((batch, batch_rows, head_bytes, put_bytes))
    }

    #[cfg(test)]
    pub(in crate::native) fn control_batch(&self) -> Outcome<(WriteBatch, usize)> {
        let (batch, rows, _, _) = self.control_batch_measured()?;
        Ok((batch, rows))
    }

    pub(in crate::native) fn head_limit(&self) -> usize {
        if self.online() && self.overlap.is_some() {
            ONLINE_HEAD
        } else if self.overlap.is_some() {
            MAX_OVERLAP_HEAD
        } else {
            MAX_HEAD
        }
    }
}

// Five maps, two source images, two 32-change receipts and the
// bounded binding all fit below this narrower online overlap cap.
pub(in crate::native) const ONLINE_HEAD: usize = 96 << 10;
// Fixed reservation in units of 32 logical rows. Current + coverage + snapshot,
// receipt + suffix old/new, two queued old/new, seven selected maps
// and reader copies, two three-map views and one index directory.
// Transient keys and staging are charged separately as workspace.
const STATE_ROWS: usize = (3 + 4 + 4 + 14 + 6 + 1) * ROWS;
const RESULT_ROWS: usize = (14 + 2) * ROWS;
// Four records per row for tree nodes, payloads, batch and staging,
// one session, four heads and temporary maps, queue and codecs.
const MAP_BYTES: usize =
    4 * MAX_RECORD * STATE_ROWS + crate::native::MAX_PIN_BYTES + 4 * MAX_OVERLAP_HEAD + (4 << 20);
const MS147_KERNEL_ROWS: usize = 1_184;
const MS147_NATIVE_ROWS: usize = 4 * 1_024;
const MS147_FIXED_ROWS: usize = (4 + 4 + 14 + 6 + 1) * ROWS;
const MS147_STATE_ROWS: usize = 2 * MS147_KERNEL_ROWS + MS147_NATIVE_ROWS + MS147_FIXED_ROWS;
const MS147_STATE_BYTES: usize = 2 * (8 << 20)
    + MS147_NATIVE_ROWS * 512
    + MS147_FIXED_ROWS * 4 * MAX_RECORD
    + crate::native::MAX_PIN_BYTES
    + 4 * (512 << 10)
    + (4 << 20);
const _: () = assert!(MS147_STATE_ROWS == 7_392);
const _: () = assert!(MS147_STATE_BYTES == 237 * (1 << 17));
const _: () = assert!(MS147_STATE_BYTES < 32 << 20);
#[cfg(test)]
pub(in crate::native) fn ms147_state_reservation(rows: usize) -> Outcome<(usize, usize)> {
    if rows > MS147_STATE_ROWS {
        return Err("MS-147 aggregate state rows".into());
    }
    Ok((MS147_STATE_ROWS, MS147_STATE_BYTES))
}

// At most 3 levels of 11 comparisons plus per-split moves (view.rs).
const APPLY_WORK: usize = 2048 * (33 * 32 + 3 * 12 * 64 + 512);
const VERIFY_WORK: usize = 128 * (33 * 32 + 3 * 12 * 64 + 512) + 1024 * 32;
// 1,056 transient rows fit four B=6 levels (44 comparison steps).
const MS147_TREE_STEPS: usize = 44;
const MS147_MAPS_WORK: usize = super::MS147_TRANSIENT_ROWS
    * MAX_RESTORE_MAP_LOOKUPS_PER_ROW
    * MS147_TREE_STEPS
    * MAX_RESTORE_KEY_BYTES
    + super::MS147_TRANSIENT_ROWS * MS147_TREE_STEPS * 48
    + super::MS147_TRANSIENT_ROWS * MS147_TREE_STEPS * 9;
const MS147_FRESH_NON_KERNEL_WORK: usize =
    8_000_000 + MS147_MAPS_WORK + 16 * super::MS147_SOURCE_BYTES + 7 * ONLINE_HEAD;

pub(in crate::native) fn ms147_progress_work(rows: usize, limit: usize) -> Outcome<usize> {
    const PROFILE_TURN: usize = 32;
    let work = rows
        .div_ceil(PROFILE_TURN)
        .checked_add(TAIL)
        .and_then(|turns| turns.checked_mul(APPLY_WORK))
        .and_then(|work| {
            VERIFY_WORK
                .checked_mul(2)
                .and_then(|verify| work.checked_add(verify))
        })
        .ok_or("MS-147 lifecycle work overflow")?;
    if work > limit {
        return Err("MS-147 lifecycle work limit".into());
    }
    Ok(work)
}

pub(in crate::native) fn ms147_cleanup_work() -> Outcome<usize> {
    super::MS147_SOURCE_ROWS
        .checked_mul(super::record_restore_work_for_format(
            18,
            0,
            crate::native::NativeFormat::Ms147,
        )?)
        .and_then(|work| work.checked_add(super::head_restore_work(ONLINE_HEAD).ok()?))
        .and_then(|work| {
            work.checked_add(
                super::record_restore_work_for_format(5, 80, crate::native::NativeFormat::Ms147)
                    .ok()?,
            )
        })
        .ok_or_else(|| "MS-147 cleanup work overflow".into())
}

const _: () = {
    use crate::native::{
        LIMITS, MS110_LIMITS, MS147_AGGREGATE_LIMITS, MS147_LIMITS, subscription::TURN_WORK,
    };
    // MS-130 replaces one map per copy. A vector edit moves up to 32
    // 64-byte slots and compares up to six 48-byte keys. Stage at most
    // 64 changes to the key set, 64 image and 192 index edits, 320 probes,
    // 64 contributions, and 128 image/index copies. Charge scans separately.
    let edit = 32 * 64 + 6 * 48 + 512;
    let tree = 33 * 32 + 3 * 12 * 64 + 512;
    assert!((64 + 64 + 192 + 320 + 128) * tree + 64 * edit + 2 * 64 * 32 * 32 <= APPLY_WORK);
    assert!((64 + 32) * tree + 32 * edit + 32 * 32 * 32 <= VERIFY_WORK);
    assert!(STATE_ROWS + 2 * MS110_LIMITS.state_rows <= LIMITS.state_rows);
    assert!(RESULT_ROWS + 2 * MS110_LIMITS.output_rows <= LIMITS.output_rows);
    assert!(MAP_BYTES + 2 * MS110_LIMITS.bytes <= LIMITS.bytes);
    assert!((ROWS.div_ceil(TURN) + TAIL) * APPLY_WORK + 2 * VERIFY_WORK <= LIMITS.work);
    assert!(APPLY_WORK + 2 * MS110_LIMITS.work + 8_000_000 <= LIMITS.work);
    // MS-147 fresh operation contract: 2 * 1.5B kernels + <= 1B non-kernel <= 4B aggregate.
    assert!(MS147_FRESH_NON_KERNEL_WORK + TURN_WORK <= 1_000_000_000);
    assert!(
        2 * MS147_LIMITS.work + MS147_FRESH_NON_KERNEL_WORK + TURN_WORK
            <= MS147_AGGREGATE_LIMITS.work
    );
};

#[cfg(test)]
pub(in crate::native) fn activation_work(fresh: bool) -> Outcome<usize> {
    activation_work_for_format(fresh, crate::native::NativeFormat::Legacy)
}

pub(in crate::native) fn activation_work_for_format(
    fresh: bool,
    format: crate::native::NativeFormat,
) -> Outcome<usize> {
    if format == crate::native::NativeFormat::Ms147 {
        if fresh {
            return Ok(MS147_FRESH_NON_KERNEL_WORK);
        }
        let lifecycle = ms147_progress_work(
            super::MS147_SOURCE_ROWS,
            crate::native::MS147_AGGREGATE_LIMITS.work,
        )?;
        let cleanup = ms147_cleanup_work()?;
        return lifecycle
            .checked_add(MS147_MAPS_WORK)
            .and_then(|work| work.checked_add(7 * ONLINE_HEAD))
            .and_then(|work| work.checked_add(cleanup))
            .ok_or_else(|| "MS-147 activation work overflow".into());
    }
    if fresh {
        return Ok(8_000_000);
    }
    // 32 selected plus 32 transient rows, at most three B-tree levels.
    let maps = 64 * MAX_RESTORE_MAP_LOOKUPS_PER_ROW * 33 * MAX_RESTORE_KEY_BYTES
        + 64 * 33 * 48
        + 64 * 33 * 9;
    (APPLY_WORK + 2 * VERIFY_WORK)
        .checked_add(maps + 7 * ONLINE_HEAD)
        .ok_or_else(|| "view work overflow".into())
}

#[cfg(test)]
mod tests;
