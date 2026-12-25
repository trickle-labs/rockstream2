//! Keyed inner joins over complete physical-source epochs.

use crate::{
    Budget, Change, CountEngine, Error, Limits, MAX_DEPTH, clone_value, consolidate, expression,
    inspect_expr, sort_changes, transform,
};
use arrow_buffer::i256;
use rock_algebra::{Expr, Node, Plan};
use rock_core::{Epoch, FieldId, RelationId, Row, Schema, Value};
use std::{collections::BTreeMap, mem::size_of};

pub(super) type Key = Vec<Value>;
pub(super) struct Stored {
    pub(super) count: i64,
    pub(super) charge: usize,
}
impl Stored {
    pub(super) fn multiplicity(&self) -> i64 {
        observe!(visits, 1);
        self.count
    }
}

pub(super) type Arrangement = BTreeMap<Key, BTreeMap<Row, Stored>>;

pub(super) struct Store {
    pub(super) rows: usize,
    pub(super) bytes: usize,
    pub(super) entries: Arrangement,
}
pub(super) struct Pending {
    pub(super) items: Vec<Prepared>,
    pub(super) rows: usize,
    pub(super) peak: usize,
    pub(super) bytes: usize,
}
impl Store {
    pub(super) fn new() -> Self {
        Self {
            rows: 0,
            bytes: 0,
            entries: Arrangement::new(),
        }
    }
    pub(super) fn prepare(
        &self,
        batch: &[(Row, i64)],
        schema: &Schema,
        keys: &[usize],
        role: Option<&Plan>,
        budget: &mut Budget,
    ) -> Result<Pending, Error> {
        let mut deferred = false;
        let items = prepare_impl(
            batch,
            schema,
            keys,
            role,
            &self.entries,
            self.rows,
            budget,
            role.map(|_| &mut deferred),
        )?;
        if deferred {
            return Err(Error::Overflow);
        }
        let (mut rows, mut peak, mut bytes) = (self.rows, self.rows, self.bytes);
        account_prepared(items.iter(), &mut rows, &mut peak, &mut bytes, budget)?;
        Ok(Pending {
            items,
            rows,
            peak,
            bytes,
        })
    }
    pub(super) fn commit(&mut self, pending: Pending) {
        commit(&mut self.entries, pending.items);
        self.rows = pending.rows;
        self.bytes = pending.bytes;
    }
}

// Charge the same prepared-entry transitions for both physical and role stores.
fn account_prepared<'a>(
    items: impl Iterator<Item = &'a Prepared>,
    rows: &mut usize,
    peak: &mut usize,
    bytes: &mut usize,
    budget: &mut Budget,
) -> Result<(), Error> {
    for p in items {
        let max_rows = (*rows)
            .checked_add(usize::from(p.old == 0 && p.new != 0))
            .ok_or(Error::StateLimit)?;
        charge_probe(budget, &p.key, &p.row, max_rows)?;
        if p.old == 0 && p.new != 0 {
            *rows = rows.checked_add(1).ok_or(Error::StateLimit)?;
            *peak = peak.checked_add(1).ok_or(Error::StateLimit)?;
            *bytes = bytes.checked_add(p.charge).ok_or(Error::ByteLimit)?;
            budget.bytes(p.charge)?;
        } else if p.old != 0 && p.new == 0 {
            *rows = rows.checked_sub(1).ok_or(Error::StateLimit)?;
            *bytes = bytes.checked_sub(p.charge).ok_or(Error::ByteLimit)?;
            budget.work(p.charge)?;
        }
    }
    Ok(())
}

// Prepare one role from already-validated physical changes. The weights are
// differences of two valid raw counts, so each fits i64.
pub(super) fn eligible_changes(
    pending: &Pending,
    plan: &Plan,
    budget: &mut Budget,
) -> Result<Vec<(Row, i64)>, Error> {
    let mut eligible = Vec::new();
    budget.reserve(&mut eligible, pending.items.len())?;
    for item in &pending.items {
        if transform(plan, &item.row, budget)?.is_some() {
            let weight = i128::from(item.new) - i128::from(item.old);
            eligible.push((
                budget.copy_row(&item.row)?,
                i64::try_from(weight).map_err(|_| Error::Overflow)?,
            ));
        }
    }
    Ok(eligible)
}

// Rust 1.100.1 BTreeMap nodes contain at most 11 entries and 12 child
// pointers. Each nonempty tree has at most one node per entry. Charge two
// maximal internal nodes for each of the two map levels, covering transient
// split/root growth as well as the retained tree. Revalidate this layout bound
// when the pinned toolchain changes; physical allocator qualification is P2.5.
const NODE_FIXED: usize = 15 * size_of::<usize>();
const OUTER_NODE: usize = NODE_FIXED + 11 * size_of::<(Key, BTreeMap<Row, Stored>)>();
const INNER_NODE: usize = NODE_FIXED + 11 * size_of::<(Row, Stored)>();
const ENTRY_BYTES: usize = 2 * (OUTER_NODE + INNER_NODE);
// Each arrangement lookup visits two B-tree levels with at most 11 keys per
// node. A nonempty internal node has at least two children, so `rows` entries
// bound each map's search depth by ceil(log2(rows + 1)).
fn probe_steps(rows: usize) -> usize {
    (usize::BITS - rows.leading_zeros()) as usize * 22
}
#[cfg(test)]
pub(super) fn probe_work_ceiling(work_at_one_row: usize, max_rows: usize) -> usize {
    work_at_one_row
        .saturating_mul(probe_steps(max_rows))
        .div_ceil(probe_steps(1))
}
pub(super) const RESULT_NODE: usize = 2 * (NODE_FIXED + 11 * size_of::<(Row, Stored)>());

pub(super) struct Prepared {
    pub(super) key: Key,
    pub(super) row: Row,
    pub(super) old: i64,
    pub(super) new: i64,
    pub(super) charge: usize,
}

pub(super) struct PreparedResult {
    pub(super) row: Row,
    pub(super) old: i64,
    pub(super) new: i64,
    pub(super) charge: usize,
}

pub(super) fn commit_results(result: &mut BTreeMap<Row, Stored>, changes: Vec<PreparedResult>) {
    for item in changes {
        if item.new == 0 {
            result.remove(&item.row).expect("prepared result");
        } else if item.old == 0 {
            result.insert(
                item.row,
                Stored {
                    count: item.new,
                    charge: item.charge,
                },
            );
        } else {
            result.get_mut(&item.row).expect("prepared result").count = item.new;
        }
    }
    if result.is_empty() {
        *result = BTreeMap::new();
    }
}

pub(super) enum EpochInputs {
    Direct {
        left: Vec<Prepared>,
        right: Vec<Prepared>,
        physical_left: Option<Pending>,
        physical_right: Option<Pending>,
    },
    Roles {
        physical: Vec<Pending>,
        roles: Vec<Pending>,
        result_bytes: usize,
    },
}
pub(super) struct JoinEpoch {
    pub(super) inputs: EpochInputs,
    pub(super) upstream: Option<crate::count::CountEpoch>,
    pub(super) result: Vec<PreparedResult>,
    pub(super) state_rows: usize,
    pub(super) peak_rows: usize,
    pub(super) state_bytes: usize,
    pub(super) output: Vec<(Row, i64)>,
    pub(super) reducer_delta: Vec<Change>,
    pub(super) output_bytes: usize,
    pub(super) next: Epoch,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputMode {
    Direct,
    SelfJoin,
    Derived,
}

/// A keyed join with optional outer transforms and a grouped COUNT child.
/// Both physical inputs and the returned delta belong to one cut.
pub struct JoinEngine<'a> {
    pub(super) upstream: Option<(CountEngine<'a>, bool)>,
    pub(super) role_state: Vec<crate::union_join::RoleState<'a>>,
    pub(super) result_bytes: usize,
    pub(super) plan: &'a Plan,
    pub(super) join: &'a Plan,
    pub(super) result: BTreeMap<Row, Stored>,
    pub(super) left_id: RelationId,
    pub(super) right_id: RelationId,
    pub(super) left_schema: &'a Schema,
    pub(super) right_schema: &'a Schema,
    pub(super) left_keys: Vec<usize>,
    pub(super) right_keys: Vec<usize>,
    pub(super) left_derived: bool,
    pub(super) right_derived: bool,
    pub(super) left_chain: bool,
    pub(super) right_chain: bool,
    pub(super) lossy: bool,
    pub(super) physical_left: Store,
    pub(super) physical_right: Store,
    pub(super) limits: Limits,
    pub(super) epoch: Epoch,
    pub(super) left: Arrangement,
    pub(super) right: Arrangement,
    pub(super) state_rows: usize,
    pub(super) state_bytes: usize,
    pub(super) plan_bytes: usize,
    pub(super) plan_work: usize,
    pub(super) has_computed_key: bool,
    pub(super) count_computed_unsupported: bool,
    pub(super) output: Vec<(Row, i64)>,
    pub(super) output_bytes: usize,
    #[cfg(test)]
    pub(super) last_work: usize,
    #[cfg(test)]
    pub(super) last_bytes: usize,
}

fn grouped_count_source_alias(count: &Plan, peer: &Plan) -> bool {
    let Node::Count { input, .. } = count.node() else {
        return false;
    };
    let Node::Source(source_id) = input.node() else {
        return false;
    };
    let Node::Project {
        input: peer_input,
        expressions,
    } = peer.node()
    else {
        return false;
    };
    let Node::Source(peer_id) = peer_input.node() else {
        return false;
    };
    *source_id == *peer_id
        && input.schema() == peer_input.schema()
        && expressions.len() == input.schema().fields().len()
        && expressions
            .iter()
            .zip(input.schema().fields())
            .all(|(projection, field)| projection.expr == Expr::Column(field.id))
}

fn grouped_count_child(input: &Plan) -> Result<Option<(&Plan, bool)>, Error> {
    let Node::InnerJoin { left, right, .. } = input.node() else {
        return Ok(None);
    };
    let supported_count = |plan: &Plan| {
        let Node::Count { input, groups, .. } = plan.node() else {
            return false;
        };
        !groups.is_empty()
            && match input.node() {
                Node::Source(_) => true,
                Node::Filter { input, .. } => matches!(input.node(), Node::Source(_)),
                _ => false,
            }
    };
    let left_count = supported_count(left);
    let right_count = supported_count(right);
    match (left_count, right_count) {
        (true, false)
            if matches!(right.node(), Node::Source(_))
                || grouped_count_source_alias(left, right) =>
        {
            Ok(Some((left, true)))
        }
        (false, true)
            if matches!(left.node(), Node::Source(_))
                || grouped_count_source_alias(right, left) =>
        {
            Ok(Some((right, false)))
        }
        (false, false) => {
            if matches!(left.node(), Node::Count { .. })
                || matches!(right.node(), Node::Count { .. })
            {
                Err(Error::UnsupportedPlan)
            } else {
                Ok(None)
            }
        }
        (true, false) | (false, true) | (true, true) => Err(Error::UnsupportedPlan),
    }
}

impl<'a> JoinEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Self::new_inner(plan, limits, false)
    }
    pub(super) fn new_for_count(
        plan: &'a Plan,
        limits: Limits,
        allow_roles: bool,
    ) -> Result<Self, Error> {
        Self::new_inner(plan, limits, allow_roles)
    }
    fn new_inner(plan: &'a Plan, limits: Limits, allow_roles: bool) -> Result<Self, Error> {
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let mut join = plan;
        let mut depth = 0usize;
        loop {
            if depth >= MAX_DEPTH {
                return Err(Error::WorkLimit);
            }
            match join.node() {
                Node::Filter { input, predicate } => {
                    inspect_composed_plan(join, &mut budget)?;
                    inspect_expr(predicate, &mut budget, 0)?;
                    #[cfg(test)]
                    if allow_roles {
                        crate::join_count::observe_constructor_follow();
                    }
                    join = input;
                }
                Node::Project { input, expressions } => {
                    inspect_composed_plan(join, &mut budget)?;
                    budget.work(expressions.len())?;
                    budget.bytes(
                        expressions
                            .capacity()
                            .checked_mul(size_of::<rock_algebra::Projection>())
                            .ok_or(Error::ByteLimit)?,
                    )?;
                    for projection in expressions {
                        budget.bytes(projection.name.capacity())?;
                        inspect_expr(&projection.expr, &mut budget, 0)?;
                    }
                    join = input;
                }
                Node::InnerJoin { .. } => break,
                _ => return Err(Error::UnsupportedPlan),
            }
            depth += 1;
        }
        let Node::InnerJoin { left, right, keys } = join.node() else {
            unreachable!()
        };
        if allow_roles && matches!(left.node(), Node::UnionAll { .. }) {
            return Self::new_roles_prepared(plan, join, limits, budget);
        }
        let grouped_child = grouped_count_child(join)?;
        let left_aggregate = grouped_child.is_some_and(|(_, is_left)| is_left);
        let right_aggregate = grouped_child.is_some_and(|(_, is_left)| !is_left);
        let left_source = source_for_join(left, &mut budget, left_aggregate)?;
        let right_source = source_for_join(right, &mut budget, right_aggregate)?;
        let (left_id, left_schema) = (left_source.id, left_source.schema);
        let (right_id, right_schema) = (right_source.id, right_source.schema);
        let lossy = left_source.lossy || right_source.lossy;
        let left_chain = left_source.filters > 1 || left_source.projects > 1 || left_source.lossy;
        let right_chain =
            right_source.filters > 1 || right_source.projects > 1 || right_source.lossy;
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        let mut computed_key = false;
        let mut left_derived = false;
        let mut right_derived = false;
        let mut left_computed = false;
        let mut right_computed = false;
        let mut lossy_keys_are_columns = true;
        budget.reserve(&mut left_keys, keys.len())?;
        budget.reserve(&mut right_keys, keys.len())?;
        for &(l, r) in keys {
            budget.work(
                left.schema()
                    .fields()
                    .len()
                    .checked_add(right.schema().fields().len())
                    .ok_or(Error::WorkLimit)?,
            )?;
            let left_key = field_index(left.schema(), l);
            let right_key = field_index(right.schema(), r);
            if lossy {
                lossy_keys_are_columns &= column_key(left, left_key, &mut budget, 0)?
                    && column_key(right, right_key, &mut budget, 0)?;
            }
            // A chained derived key needs the complete ordered transform. Its
            // transitive totality is not yet established for JoinCount.
            let left_total = if left_aggregate {
                true
            } else if left_source.lossy || (left_chain && left_key >= left_schema.fields().len()) {
                false
            } else {
                key_is_total(left, left_key, left_schema, &mut budget)?
            };
            let right_total = if right_aggregate {
                true
            } else if right_source.lossy
                || (right_chain && right_key >= right_schema.fields().len())
            {
                false
            } else {
                key_is_total(right, right_key, right_schema, &mut budget)?
            };
            let lc = left_source.lossy || left_key >= left_schema.fields().len();
            let rc = right_source.lossy || right_key >= right_schema.fields().len();
            left_derived |= lc && !left_total;
            right_derived |= rc && !right_total;
            left_computed |= lc;
            right_computed |= rc;
            computed_key |= lc || rc;
            left_keys.push(left_key);
            right_keys.push(right_key);
        }
        let mut count_computed_unsupported = false;
        if computed_key {
            budget.work(2)?;
            let left_filtered = input_filter(left).is_some();
            let right_filtered = input_filter(right).is_some();
            count_computed_unsupported = left_derived
                || right_derived
                || left_filtered
                || right_filtered
                || left_chain
                || right_chain;
            left_derived |= left_computed && left_filtered;
            right_derived |= right_computed && right_filtered;
            budget.work(
                left.schema()
                    .fields()
                    .len()
                    .checked_add(right.schema().fields().len())
                    .ok_or(Error::WorkLimit)?,
            )?;
            if left
                .schema()
                .fields()
                .iter()
                .chain(right.schema().fields())
                .any(|field| field.data_type == rock_core::LogicalType::Numeric)
            {
                return Err(Error::UnsupportedPlan);
            }
        }
        // Both aliases must observe the same source schema. Different key
        // positions use two independently bounded arrangements.
        let grouped_count_self_alias = grouped_child.is_some_and(|(child, is_left)| {
            grouped_count_source_alias(child, if is_left { right } else { left })
        });
        if left_id == right_id && left_schema != right_schema && !grouped_count_self_alias {
            return Err(Error::UnsupportedPlan);
        }
        if left_id == right_id
            && (lossy
                || left_source.projects > 1
                || right_source.projects > 1
                || left.schema().fields().len() != left_schema.fields().len()
                || right.schema().fields().len() != right_schema.fields().len())
        {
            return Err(Error::UnsupportedPlan);
        }
        inspect_composed_plan(join, &mut budget)?;
        budget.bytes(
            keys.capacity()
                .checked_mul(size_of::<(FieldId, FieldId)>())
                .ok_or(Error::ByteLimit)?,
        )?;
        let plan_bytes = limits.bytes - budget.remaining_bytes;
        let plan_work = limits.work - budget.remaining_work;
        let upstream = if let Some((child, is_left)) = grouped_child {
            let mut child_limits = limits;
            child_limits.bytes = budget.remaining_bytes;
            child_limits.work = budget.remaining_work;
            // A changed group contributes at most its old and new COUNT rows.
            child_limits.output_rows = limits.input_rows.saturating_mul(2);
            let engine = CountEngine::new_inner(child, child_limits, false)?;
            budget.bytes(engine.plan_bytes)?;
            budget.work(engine.plan_work)?;
            Some((engine, is_left))
        } else {
            None
        };
        Ok(Self {
            upstream,
            role_state: Vec::new(),
            result_bytes: 0,
            plan,
            join,
            result: BTreeMap::new(),
            left_id,
            right_id,
            left_schema,
            right_schema,
            left_keys,
            right_keys,
            left_derived,
            right_derived,
            left_chain,
            right_chain,
            lossy,
            physical_left: Store::new(),
            physical_right: Store::new(),
            limits,
            epoch: Epoch(0),
            left: Arrangement::new(),
            right: Arrangement::new(),
            state_rows: 0,
            state_bytes: 0,
            plan_bytes,
            plan_work,
            has_computed_key: computed_key,
            count_computed_unsupported: if lossy {
                !lossy_keys_are_columns
            } else {
                count_computed_unsupported
            },
            output: Vec::new(),
            output_bytes: 0,
            #[cfg(test)]
            last_work: 0,
            #[cfg(test)]
            last_bytes: 0,
        })
    }
    #[cfg(any(test, rockstream_w1_ladder))]
    pub(super) fn scan_rows(&self, copy: bool) {
        for state in &self.role_state {
            state.scan_rows(copy);
        }
        // Use the ordinary multiplicity access on the scan-only control. The second
        // control deliberately bypasses our copy counters to exercise the allocator.
        for bucket in self
            .left
            .values()
            .chain(self.right.values())
            .chain(self.physical_left.entries.values())
            .chain(self.physical_right.entries.values())
        {
            for (row, stored) in bucket {
                if copy {
                    std::hint::black_box(row.clone());
                } else {
                    std::hint::black_box(stored.multiplicity());
                }
            }
        }
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }
    /// The initial empty result, then the most recently committed epoch delta.
    pub fn output(&self) -> &[(Row, i64)] {
        &self.output
    }

    /// Both batches form a complete epoch. Failure leaves the prior cut intact.
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        if self.upstream.is_some() {
            return Err(Error::UnsupportedPlan);
        }
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let prepared = self.prepare_epoch(epoch, left, right, &mut budget)?;
        #[cfg(test)]
        {
            self.last_work = self.limits.work - budget.remaining_work;
        }
        self.commit_epoch(prepared);
        #[cfg(any(test, rockstream_w1_ladder))]
        crate::w1_observe::scan_if_enabled(self);
        Ok(&self.output)
    }

    /// Apply one source transaction to both aliases of a self-join.
    #[allow(clippy::ptr_arg)]
    pub fn apply_self(
        &mut self,
        epoch: Epoch,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        if self.upstream.is_some() && self.left_id != self.right_id {
            return Err(Error::UnsupportedPlan);
        }
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let prepared = if self.upstream.is_some() {
            self.prepare_count_sources(epoch, &[(self.left_id, changes)], &mut budget, false)?
        } else {
            self.prepare_self_epoch(epoch, changes, &mut budget)?
        };
        self.commit_epoch(prepared);
        Ok(&self.output)
    }

    /// Apply one complete epoch with one batch per physical source.
    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<&[(Row, i64)], Error> {
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let prepared = self.prepare_count_sources(epoch, batches, &mut budget, false)?;
        #[cfg(test)]
        {
            self.last_work = self.limits.work - budget.remaining_work;
            self.last_bytes = self.limits.bytes - budget.remaining_bytes;
        }
        self.commit_epoch(prepared);
        Ok(&self.output)
    }

    // Check an ordinary source batch before an upstream aggregate can fail.
    #[allow(clippy::ptr_arg)]
    pub(super) fn validate_source_batch(
        &self,
        epoch: Epoch,
        is_left: bool,
        batch: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<(), Error> {
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let Node::InnerJoin { left, right, .. } = self.join.node() else {
            unreachable!()
        };
        let (plan, schema, keys, state) = if is_left {
            (left, self.left_schema, &self.left_keys, &self.left)
        } else {
            (right, self.right_schema, &self.right_keys, &self.right)
        };
        if !matches!(plan.node(), Node::Source(_)) {
            return Err(Error::UnsupportedPlan);
        }
        if self.left_id == self.right_id {
            return Err(Error::UnsupportedPlan);
        }
        if batch.len() > self.limits.input_rows {
            return Err(Error::InputLimit);
        }
        budget.bytes(
            batch
                .capacity()
                .checked_mul(size_of::<(Row, i64)>())
                .ok_or(Error::ByteLimit)?,
        )?;
        for (row, _) in batch {
            budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
            budget.bytes(row.allocated_bytes().ok_or(Error::ByteLimit)?)?;
        }
        let _ = prepare_impl(
            batch,
            schema,
            keys,
            None,
            state,
            self.state_rows,
            budget,
            None,
        )?;
        Ok(())
    }

    pub(super) fn prepare_self_epoch(
        &self,
        epoch: Epoch,
        changes: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<JoinEpoch, Error> {
        self.prepare_self_epoch_mode(epoch, changes, budget, false)
    }
    pub(super) fn prepare_self_for_reducer(
        &self,
        epoch: Epoch,
        changes: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<JoinEpoch, Error> {
        if !self.role_state.is_empty() {
            return Err(Error::UnsupportedPlan);
        }
        self.prepare_self_epoch_mode(epoch, changes, budget, true)
    }
    fn prepare_self_epoch_mode(
        &self,
        epoch: Epoch,
        changes: &Vec<(Row, i64)>,
        budget: &mut Budget,
        for_reducer: bool,
    ) -> Result<JoinEpoch, Error> {
        if self.left_id != self.right_id {
            return Err(Error::UnsupportedPlan);
        }
        if self.left_keys == self.right_keys {
            self.prepare_epoch_inner(
                epoch,
                changes,
                &Vec::new(),
                budget,
                InputMode::SelfJoin,
                for_reducer,
            )
        } else {
            self.prepare_epoch_inner(
                epoch,
                changes,
                changes,
                budget,
                InputMode::Direct,
                for_reducer,
            )
        }
    }
    pub(super) fn prepare_epoch(
        &self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<JoinEpoch, Error> {
        if self.left_id == self.right_id {
            return Err(Error::UnsupportedPlan);
        }
        self.prepare_epoch_inner(epoch, left, right, budget, InputMode::Direct, false)
    }
    pub(super) fn prepare_for_reducer(
        &self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<JoinEpoch, Error> {
        if self.positional_reducer_sources().is_none() {
            return Err(Error::UnsupportedPlan);
        }
        self.prepare_epoch_inner(epoch, left, right, budget, InputMode::Direct, true)
    }

    #[cfg(test)]
    pub(super) fn prepare_bulk_primary_key_image_probe(
        &self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<JoinEpoch, Error> {
        if self.positional_reducer_sources().is_none()
            || self.lossy
            || self.left_derived
            || self.right_derived
            || self.state_rows != 0
            || self.epoch != epoch
            || !self.left.is_empty()
            || !self.right.is_empty()
        {
            return Err(Error::UnsupportedPlan);
        }
        let Node::InnerJoin {
            left: left_plan,
            right: right_plan,
            ..
        } = self.join.node()
        else {
            unreachable!()
        };
        if !matches!(left_plan.node(), Node::Source(_))
            || !matches!(right_plan.node(), Node::Source(_))
        {
            return Err(Error::UnsupportedPlan);
        }
        let input_rows = left
            .len()
            .checked_add(right.len())
            .ok_or(Error::InputLimit)?;
        if input_rows > self.limits.input_rows {
            return Err(Error::InputLimit);
        }
        budget.bytes(
            left.capacity()
                .checked_mul(size_of::<(Row, i64)>())
                .and_then(|n| {
                    right
                        .capacity()
                        .checked_mul(size_of::<(Row, i64)>())
                        .and_then(|m| n.checked_add(m))
                })
                .ok_or(Error::ByteLimit)?,
        )?;
        let prepared_left = bulk_primary_prepared(left, self.left_schema, &self.left_keys, budget)?;
        let prepared_right =
            bulk_primary_prepared(right, self.right_schema, &self.right_keys, budget)?;
        let mut state_bytes = 0usize;
        for item in prepared_left.iter().chain(&prepared_right) {
            state_bytes = state_bytes
                .checked_add(item.charge)
                .ok_or(Error::ByteLimit)?;
        }
        if input_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let mut delta = Vec::new();
        let mut left_index = 0usize;
        let mut right_index = 0usize;
        while left_index < prepared_left.len() && right_index < prepared_right.len() {
            match prepared_left[left_index]
                .key
                .cmp(&prepared_right[right_index].key)
            {
                std::cmp::Ordering::Less => left_index += 1,
                std::cmp::Ordering::Greater => right_index += 1,
                std::cmp::Ordering::Equal => {
                    let left_end = prepared_left[left_index..]
                        .iter()
                        .position(|item| item.key != prepared_left[left_index].key)
                        .map_or(prepared_left.len(), |n| left_index + n);
                    let right_end = prepared_right[right_index..]
                        .iter()
                        .position(|item| item.key != prepared_right[right_index].key)
                        .map_or(prepared_right.len(), |n| right_index + n);
                    for left_item in &prepared_left[left_index..left_end] {
                        for right_item in &prepared_right[right_index..right_end] {
                            emit(
                                self.join,
                                left_item,
                                &right_item.row,
                                (right_item.old, right_item.new),
                                true,
                                &mut delta,
                                budget,
                                true,
                                (self.left_chain, self.right_chain),
                                None,
                            )?;
                            emit(
                                self.join,
                                right_item,
                                &left_item.row,
                                (left_item.old, left_item.new),
                                false,
                                &mut delta,
                                budget,
                                true,
                                (self.left_chain, self.right_chain),
                                None,
                            )?;
                        }
                    }
                    left_index = left_end;
                    right_index = right_end;
                }
            }
        }
        consolidate(&mut delta, budget)?;
        budget.work(
            delta
                .capacity()
                .checked_mul(size_of::<Change>())
                .ok_or(Error::WorkLimit)?,
        )?;
        for item in &delta {
            budget.work(
                item.row
                    .values()
                    .len()
                    .checked_add(1)
                    .ok_or(Error::WorkLimit)?,
            )?;
        }
        let next = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        Ok(JoinEpoch {
            inputs: EpochInputs::Direct {
                left: prepared_left,
                right: prepared_right,
                physical_left: None,
                physical_right: None,
            },
            upstream: None,
            result: Vec::new(),
            state_rows: input_rows,
            peak_rows: input_rows,
            state_bytes,
            output: Vec::new(),
            reducer_delta: delta,
            output_bytes: 0,
            next,
        })
    }

    pub(super) fn positional_reducer_sources(&self) -> Option<(RelationId, RelationId)> {
        (self.upstream.is_none() && self.role_state.is_empty() && self.left_id != self.right_id)
            .then_some(self.sources())
    }

    pub(super) fn has_upstream(&self) -> bool {
        self.upstream.is_some()
    }

    pub(super) fn total_plan_bytes(&self) -> Result<usize, Error> {
        self.plan_bytes
            .checked_add(
                self.upstream
                    .as_ref()
                    .map_or(0, |(count, _)| count.plan_bytes),
            )
            .ok_or(Error::ByteLimit)
    }

    pub(super) fn total_plan_work(&self) -> Result<usize, Error> {
        self.plan_work
            .checked_add(
                self.upstream
                    .as_ref()
                    .map_or(0, |(count, _)| count.plan_work),
            )
            .ok_or(Error::WorkLimit)
    }

    pub(super) fn prepare_count_sources(
        &self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
        budget: &mut Budget,
        for_reducer: bool,
    ) -> Result<JoinEpoch, Error> {
        let Some((upstream, is_left)) = &self.upstream else {
            return Err(Error::UnsupportedPlan);
        };
        let (left_id, right_id) = self.sources();
        let same_source = left_id == right_id;
        let (left_batch, right_batch) = if same_source {
            let [(source, batch)] = batches else {
                return Err(Error::WrongSource);
            };
            if *source != left_id {
                return Err(Error::WrongSource);
            }
            (*batch, *batch)
        } else {
            let mut left_batch = None;
            let mut right_batch = None;
            for (source, batch) in batches {
                let slot = if *source == left_id {
                    &mut left_batch
                } else if *source == right_id {
                    &mut right_batch
                } else {
                    return Err(Error::WrongSource);
                };
                if slot.replace(*batch).is_some() {
                    return Err(Error::WrongSource);
                }
            }
            let (Some(left_batch), Some(right_batch)) = (left_batch, right_batch) else {
                return Err(Error::WrongSource);
            };
            (left_batch, right_batch)
        };
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        epoch.checked_next().ok_or(Error::EpochOverflow)?;
        let input_rows = if same_source {
            left_batch.len()
        } else {
            left_batch
                .len()
                .checked_add(right_batch.len())
                .ok_or(Error::InputLimit)?
        };
        if input_rows > self.limits.input_rows {
            return Err(Error::InputLimit);
        }
        let (upstream_source, upstream_batch, peer_batch) = if *is_left {
            (left_id, left_batch, right_batch)
        } else {
            (right_id, right_batch, left_batch)
        };
        if !same_source {
            self.validate_source_batch(epoch, !*is_left, peer_batch, budget)?;
        }
        let prepared = upstream.prepare_epoch(epoch, upstream_source, upstream_batch, budget)?;
        let (left_delta, right_delta) = if *is_left {
            (&prepared.output, peer_batch)
        } else {
            (peer_batch, &prepared.output)
        };
        let mut joined = self.prepare_epoch_inner(
            epoch,
            left_delta,
            right_delta,
            budget,
            InputMode::Derived,
            for_reducer,
        )?;
        joined.peak_rows = joined
            .peak_rows
            .checked_add(prepared.peak_rows)
            .ok_or(Error::StateLimit)?;
        if joined.peak_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        joined.upstream = Some(prepared);
        Ok(joined)
    }

    fn prepare_epoch_inner(
        &self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
        budget: &mut Budget,
        mode: InputMode,
        for_reducer: bool,
    ) -> Result<JoinEpoch, Error> {
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let next_epoch = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        let same_source = self.left_id == self.right_id;
        if mode != InputMode::Derived
            && left
                .len()
                .checked_add(if same_source { 0 } else { right.len() })
                .is_none_or(|n| n > self.limits.input_rows)
        {
            return Err(Error::InputLimit);
        }
        let self_join = mode == InputMode::SelfJoin;
        budget.bytes(self.plan_bytes)?;
        budget.bytes(self.state_bytes)?;
        budget.bytes(self.output_bytes)?;
        let output_capacity = self
            .output
            .capacity()
            .checked_mul(size_of::<(Row, i64)>())
            .ok_or(Error::ByteLimit)?;
        budget.bytes(output_capacity)?;
        budget.work(
            output_capacity
                .checked_add(self.output_bytes)
                .ok_or(Error::WorkLimit)?,
        )?;
        for batch in [left, right]
            .into_iter()
            .take(if same_source { 1 } else { 2 })
        {
            budget.bytes(
                batch
                    .capacity()
                    .checked_mul(size_of::<(Row, i64)>())
                    .ok_or(Error::ByteLimit)?,
            )?;
            for (row, _) in batch {
                budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                budget.bytes(row.allocated_bytes().ok_or(Error::ByteLimit)?)?;
            }
        }
        let Node::InnerJoin {
            left: left_plan,
            right: right_plan,
            ..
        } = self.join.node()
        else {
            unreachable!()
        };
        let mut physical_left = None;
        let mut physical_right = None;
        let mut left_eligible = Vec::new();
        let mut right_eligible = Vec::new();
        if self.lossy {
            // Validate both physical sources before evaluating either role.
            let lp = self
                .physical_left
                .prepare(left, self.left_schema, &[], None, budget)?;
            let rp = self
                .physical_right
                .prepare(right, self.right_schema, &[], None, budget)?;
            left_eligible = eligible_changes(&lp, left_plan, budget)?;
            right_eligible = eligible_changes(&rp, right_plan, budget)?;
            physical_left = Some(lp);
            physical_right = Some(rp);
        }
        let mut deferred_overflow = false;
        let l = prepare_impl(
            if self.lossy { &left_eligible } else { left },
            self.left_schema,
            &self.left_keys,
            Some(left_plan),
            &self.left,
            self.state_rows,
            budget,
            self.left_derived.then_some(&mut deferred_overflow),
        )?;
        let prepared_right = if self_join {
            Vec::new()
        } else {
            prepare_impl(
                if self.lossy { &right_eligible } else { right },
                self.right_schema,
                &self.right_keys,
                Some(right_plan),
                &self.right,
                self.state_rows,
                budget,
                self.right_derived.then_some(&mut deferred_overflow),
            )?
        };
        if deferred_overflow {
            return Err(Error::Overflow);
        }
        let r = if self_join { &l } else { &prepared_right };
        let Node::InnerJoin {
            left: left_plan,
            right: right_plan,
            ..
        } = self.join.node()
        else {
            unreachable!()
        };
        // Validate predicates even when a row has no matching opposite key.
        for (prepared, plan, chain) in [
            (&l, left_plan.as_ref(), self.left_chain),
            (r, right_plan.as_ref(), self.right_chain),
        ] {
            if chain || input_has_appended(plan) {
                for item in prepared {
                    transform(plan, &item.row, budget)?;
                }
            } else if input_filter(plan).is_some() {
                for item in prepared {
                    input_passes(plan, &item.row, budget)?;
                }
            }
        }
        let right_state = if self_join { &self.left } else { &self.right };
        let mut state_rows = self.state_rows;
        let mut peak_rows = self.state_rows;
        let mut state_bytes = self.state_bytes;
        for (pending, store) in [
            (&physical_left, &self.physical_left),
            (&physical_right, &self.physical_right),
        ] {
            if let Some(pending) = pending {
                peak_rows = peak_rows
                    .checked_add(pending.peak - store.rows)
                    .ok_or(Error::StateLimit)?;
                state_rows = state_rows
                    .checked_sub(store.rows)
                    .and_then(|n| n.checked_add(pending.rows))
                    .ok_or(Error::StateLimit)?;
                state_bytes = state_bytes
                    .checked_sub(store.bytes)
                    .and_then(|n| n.checked_add(pending.bytes))
                    .ok_or(Error::ByteLimit)?;
            }
        }
        account_prepared(
            l.iter().chain(&prepared_right),
            &mut state_rows,
            &mut peak_rows,
            &mut state_bytes,
            budget,
        )?;
        // Commit applies left and right separately. Charge the union of old
        // and newly inserted entries before either side changes.
        if peak_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let composed_candidate = !for_reducer && !self.lossy && !std::ptr::eq(self.plan, self.join);
        let mut wide_composed = false;
        let mut delta = Vec::new();
        visit_changed_pairs(
            &l,
            r,
            &self.left,
            right_state,
            self.state_rows,
            budget,
            |p, row, counts, left_change, budget| {
                emit(
                    self.join,
                    p,
                    row,
                    counts,
                    left_change,
                    &mut delta,
                    budget,
                    for_reducer || self.lossy,
                    (self.left_chain, self.right_chain),
                    composed_candidate.then_some(&mut wide_composed),
                )
            },
        )?;
        if !self.lossy && !wide_composed {
            consolidate(&mut delta, budget)?;
        }
        if for_reducer {
            if self.lossy {
                // Suppress exact zero joined rows before COUNT filters/arguments.
                // Nonzero groups retain original bounded i128 terms for i256 reduction.
                delta = transform_wide_groups(self.join, delta, budget)?;
            }
            budget.work(
                delta
                    .capacity()
                    .checked_mul(size_of::<Change>())
                    .ok_or(Error::WorkLimit)?,
            )?;
            for item in &delta {
                budget.work(
                    item.row
                        .values()
                        .len()
                        .checked_add(1)
                        .ok_or(Error::WorkLimit)?,
                )?;
            }
            return Ok(JoinEpoch {
                inputs: EpochInputs::Direct {
                    left: l,
                    right: prepared_right,
                    physical_left,
                    physical_right,
                },
                upstream: None,
                result: Vec::new(),
                state_rows,
                peak_rows,
                state_bytes,
                output: Vec::new(),
                reducer_delta: delta,
                output_bytes: 0,
                next: next_epoch,
            });
        }
        let outer_composed = !std::ptr::eq(self.plan, self.join);
        let composed = outer_composed || self.lossy;
        if wide_composed {
            #[cfg(test)]
            composed_wide_controls::REACHED.with(|reached| reached.set(true));
            budget.work(1)?;
            delta = crate::ordered_stages::apply(self.plan, delta, budget)?;
            consolidate_wide(&mut delta, budget)?;
        } else if outer_composed && self.lossy {
            delta = transform_wide_groups(self.plan, delta, budget)?;
        } else if outer_composed {
            let mut transformed = Vec::new();
            budget.reserve(&mut transformed, delta.len())?;
            for change in delta {
                if let Some(row) = transform(self.plan, &change.row, budget)? {
                    transformed.push(Change {
                        row,
                        weight: change.weight,
                    });
                }
            }
            if !self.lossy {
                consolidate(&mut transformed, budget)?;
            }
            delta = transformed;
        }
        if self.lossy {
            consolidate_wide(&mut delta, budget)?;
        }
        if delta.len() > self.limits.output_rows {
            return Err(Error::OutputLimit);
        }
        let mut prepared_result = Vec::new();
        if composed {
            budget.reserve(&mut prepared_result, delta.len())?;
        }
        let mut output = Vec::new();
        budget.reserve(&mut output, delta.len())?;
        let mut output_bytes = 0usize;
        for c in delta {
            let weight = i64::try_from(c.weight).map_err(|_| Error::Overflow)?;
            if composed {
                charge_result_probe(budget, &c.row)?;
                let stored = self.result.get(&c.row);
                let old = stored.map_or(0, |item| item.count);
                let new = i128::from(old)
                    .checked_add(c.weight)
                    .ok_or(Error::Overflow)?;
                if new < 0 {
                    return Err(Error::InvalidMultiplicity);
                }
                let new = i64::try_from(new).map_err(|_| Error::Overflow)?;
                let charge = if old == 0 && new != 0 {
                    let charge = RESULT_NODE
                        .checked_add(c.row.allocated_bytes().ok_or(Error::ByteLimit)?)
                        .ok_or(Error::ByteLimit)?;
                    budget.bytes(charge)?;
                    state_bytes = state_bytes.checked_add(charge).ok_or(Error::ByteLimit)?;
                    state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                    peak_rows = peak_rows.checked_add(1).ok_or(Error::StateLimit)?;
                    charge
                } else {
                    let charge = stored.expect("existing result").charge;
                    if new == 0 {
                        state_bytes = state_bytes.checked_sub(charge).ok_or(Error::ByteLimit)?;
                        state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                        budget.work(charge)?;
                    }
                    charge
                };
                charge_result_probe(budget, &c.row)?;
                let output_row = budget.copy_row(&c.row)?;
                output_bytes = output_bytes
                    .checked_add(output_row.allocated_bytes().ok_or(Error::ByteLimit)?)
                    .ok_or(Error::ByteLimit)?;
                output.push((output_row, weight));
                prepared_result.push(PreparedResult {
                    row: c.row,
                    old,
                    new,
                    charge,
                });
            } else {
                output_bytes = output_bytes
                    .checked_add(c.row.allocated_bytes().ok_or(Error::ByteLimit)?)
                    .ok_or(Error::ByteLimit)?;
                output.push((c.row, weight));
            }
        }
        // Source and result commits can insert before their old entries are removed.
        if peak_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        Ok(JoinEpoch {
            inputs: EpochInputs::Direct {
                left: l,
                right: prepared_right,
                physical_left,
                physical_right,
            },
            upstream: None,
            result: prepared_result,
            state_rows,
            peak_rows,
            state_bytes,
            output,
            reducer_delta: Vec::new(),
            output_bytes,
            next: next_epoch,
        })
    }
    pub(super) fn commit_epoch(&mut self, prepared: JoinEpoch) {
        let JoinEpoch {
            inputs,
            upstream,
            result: prepared_result,
            state_rows,
            state_bytes,
            output,
            output_bytes,
            next: next_epoch,
            ..
        } = prepared;
        match (self.upstream.as_mut(), upstream) {
            (Some((engine, _)), Some(prepared)) => engine.commit_epoch(prepared),
            (None, None) => (),
            _ => unreachable!("prepared grouped count child matches its join plan"),
        }
        match inputs {
            EpochInputs::Direct {
                left,
                right,
                physical_left,
                physical_right,
            } => {
                if let Some(pending) = physical_left {
                    self.physical_left.commit(pending);
                }
                if let Some(pending) = physical_right {
                    self.physical_right.commit(pending);
                }
                commit(&mut self.left, left);
                commit(&mut self.right, right);
            }
            EpochInputs::Roles {
                physical,
                roles,
                result_bytes,
            } => {
                self.role_state
                    .first_mut()
                    .expect("role state")
                    .commit(physical, roles);
                self.result_bytes = result_bytes;
            }
        }
        commit_results(&mut self.result, prepared_result);
        self.state_rows = state_rows;
        self.state_bytes = state_bytes;
        self.output = output;
        self.output_bytes = output_bytes;
        self.epoch = next_epoch;
    }
    pub fn sources(&self) -> (RelationId, RelationId) {
        (self.left_id, self.right_id)
    }
}

// Consolidate each exact joined row before evaluating its parent. Keep the
// original bounded i128 terms so a wide invisible weight is never narrowed.
pub(super) fn transform_wide_groups(
    plan: &Plan,
    mut changes: Vec<Change>,
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    sort_changes(&mut changes, budget, false)?;
    let mut output = Vec::new();
    budget.reserve(&mut output, changes.len())?;
    let mut start = 0;
    while start < changes.len() {
        let mut end = start + 1;
        let mut weight = i256::from(changes[start].weight);
        while end < changes.len() {
            charge_result_probe(budget, &changes[start].row)?;
            if changes[start].row != changes[end].row {
                break;
            }
            budget.work(32)?;
            weight = weight
                .checked_add(i256::from(changes[end].weight))
                .ok_or(Error::Overflow)?;
            end += 1;
        }
        if weight != i256::ZERO
            && let Some(row) = transform(plan, &changes[start].row, budget)?
        {
            for item in &changes[start..end] {
                output.push(Change {
                    row: budget.copy_row(&row)?,
                    weight: item.weight,
                });
            }
            budget.work(row.allocated_bytes().ok_or(Error::WorkLimit)?)?;
        }
        start = end;
    }
    Ok(output)
}

// Each term is at most M²; a checked Vec on <=64-bit targets bounds
// the absolute sum of its terms by usize::MAX * M² < 2^190.
fn consolidate_wide(changes: &mut Vec<Change>, budget: &mut Budget) -> Result<(), Error> {
    sort_changes(changes, budget, false)?;
    let mut result = Vec::new();
    budget.reserve(&mut result, changes.len())?;
    let mut iter = std::mem::take(changes).into_iter().peekable();
    while let Some((row, weight)) = next_wide_group(&mut iter, budget)? {
        result.push(Change {
            row,
            weight: weight.to_i128().ok_or(Error::Overflow)?,
        });
    }
    *changes = result;
    Ok(())
}

// The iterator is sorted by row. Keep i256 until the caller's visible boundary.
pub(super) fn next_wide_group(
    iter: &mut std::iter::Peekable<std::vec::IntoIter<Change>>,
    budget: &mut Budget,
) -> Result<Option<(Row, i256)>, Error> {
    while let Some(first) = iter.next() {
        let row = first.row;
        let mut weight = i256::from(first.weight);
        while let Some(next) = iter.peek() {
            charge_result_probe(budget, &row)?;
            if next.row != row {
                break;
            }
            budget.work(32)?;
            weight = weight
                .checked_add(i256::from(iter.next().expect("peeked").weight))
                .ok_or(Error::Overflow)?;
        }
        if weight != i256::ZERO {
            return Ok(Some((row, weight)));
        }
    }
    Ok(None)
}

pub(super) fn inspect_composed_plan(plan: &Plan, budget: &mut Budget) -> Result<(), Error> {
    budget.work(
        plan.schema()
            .fields()
            .len()
            .checked_add(1)
            .ok_or(Error::WorkLimit)?,
    )?;
    budget.bytes(size_of::<Plan>())?;
    budget.bytes(plan.schema().allocated_bytes().ok_or(Error::ByteLimit)?)
}

// Track whether every projection preserves the physical source prefix.
struct RoleSource<'a> {
    id: RelationId,
    schema: &'a Schema,
    filters: usize,
    projects: usize,
    lossy: bool,
}

fn source<'a>(plan: &'a Plan, budget: &mut Budget) -> Result<RoleSource<'a>, Error> {
    source_at(plan, budget, 0)
}

fn source_for_join<'a>(
    plan: &'a Plan,
    budget: &mut Budget,
    aggregate: bool,
) -> Result<RoleSource<'a>, Error> {
    if let Node::Count { input, .. } = plan.node() {
        if !aggregate {
            return Err(Error::UnsupportedPlan);
        }
        let source = source(input, budget)?;
        return Ok(RoleSource {
            id: source.id,
            schema: plan.schema(),
            filters: 0,
            projects: 0,
            lossy: false,
        });
    }
    source(plan, budget)
}

fn source_at<'a>(
    plan: &'a Plan,
    budget: &mut Budget,
    depth: usize,
) -> Result<RoleSource<'a>, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    inspect_composed_plan(plan, budget)?;
    match plan.node() {
        Node::Source(id) => {
            // Indexed source rows have no scale-sensitive NUMERIC witness.
            budget.work(plan.schema().fields().len())?;
            if plan
                .schema()
                .fields()
                .iter()
                .any(|field| field.data_type == rock_core::LogicalType::Numeric)
            {
                return Err(Error::UnsupportedPlan);
            }
            Ok(RoleSource {
                id: *id,
                schema: plan.schema(),
                filters: 0,
                projects: 0,
                lossy: false,
            })
        }
        Node::Filter { input, predicate } => {
            inspect_expr(predicate, budget, 0)?;
            let mut result = source_at(input, budget, depth + 1)?;
            result.filters += 1;
            Ok(result)
        }
        Node::Project { input, expressions } => {
            budget.bytes(
                expressions
                    .capacity()
                    .checked_mul(size_of::<rock_algebra::Projection>())
                    .ok_or(Error::ByteLimit)?,
            )?;
            budget.work(expressions.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
            // A broken source prefix requires separate raw-preimage state.
            let mut prefix = 0usize;
            for (index, projection) in expressions.iter().enumerate() {
                budget.bytes(projection.name.capacity())?;
                if index == prefix
                    && input.schema().fields().get(index).is_some_and(
                        |field| matches!(&projection.expr, Expr::Column(id) if *id == field.id),
                    )
                {
                    prefix += 1;
                } else {
                    inspect_expr(&projection.expr, budget, 0)?;
                }
            }
            let mut result = source_at(input, budget, depth + 1)?;
            result.lossy |= prefix < result.schema.fields().len();
            result.projects += 1;
            Ok(result)
        }
        _ => Err(Error::UnsupportedPlan),
    }
}

pub(super) fn input_has_appended(plan: &Plan) -> bool {
    let plan = match plan.node() {
        Node::Filter { input, .. } => input.as_ref(),
        _ => plan,
    };
    if let Node::Project { input, expressions } = plan.node() {
        expressions.len() > input.schema().fields().len()
    } else {
        false
    }
}

pub(super) fn input_filter(plan: &Plan) -> Option<(&Plan, &Expr)> {
    let plan = match plan.node() {
        Node::Project { input, .. } => input.as_ref(),
        _ => plan,
    };
    if let Node::Filter { input, predicate } = plan.node() {
        Some((input, predicate))
    } else {
        None
    }
}

fn input_passes(plan: &Plan, row: &Row, budget: &mut Budget) -> Result<bool, Error> {
    if let Some((input, predicate)) = input_filter(plan) {
        budget.work(1)?;
        Ok(expression(predicate, input.schema(), row, budget, 0)? == Value::Boolean(true))
    } else {
        Ok(true)
    }
}

pub(super) fn charge_result_probe(budget: &mut Budget, row: &Row) -> Result<(), Error> {
    charge_result_probe_at_rows(budget, row, usize::MAX)
}

pub(super) fn charge_result_probe_at_rows(
    budget: &mut Budget,
    row: &Row,
    rows: usize,
) -> Result<(), Error> {
    budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
    let (allocated, numeric_count) = row
        .allocated_bytes_and_numeric_count()
        .ok_or(Error::ByteLimit)?;
    let bytes = allocated
        .checked_add(size_of::<(Row, Stored)>() + size_of::<usize>())
        .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(numeric_count)?))
        .ok_or(Error::WorkLimit)?;
    let steps = (usize::BITS - rows.leading_zeros()) as usize * 11;
    budget.work(bytes.checked_mul(steps).ok_or(Error::WorkLimit)?)
}

fn field_index(schema: &Schema, id: FieldId) -> usize {
    schema
        .fields()
        .iter()
        .position(|f| f.id == id)
        .expect("validated key")
}

// Checked addition and decimal casts can fail for validated inputs.
// All other validated computed expressions use source-identity preparation.
// Follow only positional column provenance for lossy JoinCount keys.
// Fallible or computed key expressions retain the existing admission fence.
fn column_key(plan: &Plan, index: usize, budget: &mut Budget, depth: usize) -> Result<bool, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    budget.work(1)?;
    match plan.node() {
        Node::Source(_) => Ok(index < plan.schema().fields().len()),
        Node::Filter { input, .. } => column_key(input, index, budget, depth + 1),
        Node::Project { input, expressions } => {
            let Some(projection) = expressions.get(index) else {
                return Ok(false);
            };
            let Expr::Column(id) = &projection.expr else {
                return Ok(false);
            };
            budget.work(input.schema().fields().len())?;
            let Some(next) = input.schema().fields().iter().position(|f| f.id == *id) else {
                return Ok(false);
            };
            column_key(input, next, budget, depth + 1)
        }
        _ => Ok(false),
    }
}

fn key_is_total(
    plan: &Plan,
    index: usize,
    source: &Schema,
    budget: &mut Budget,
) -> Result<bool, Error> {
    if index < source.fields().len() {
        return Ok(true);
    }
    let projection = match plan.node() {
        Node::Filter { input, .. } => input.as_ref(),
        _ => plan,
    };
    let Node::Project { expressions, .. } = projection.node() else {
        unreachable!("validated appended key")
    };
    match expressions.get(index) {
        Some(projection) => total_key(&projection.expr, budget, 0),
        None => unreachable!("validated key index"),
    }
}

fn total_key(expr: &Expr, budget: &mut Budget, depth: usize) -> Result<bool, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    budget.work(1)?;
    match expr {
        Expr::Column(_) | Expr::Literal { .. } => Ok(true),
        Expr::Equal(left, right) | Expr::Greater(left, right) => {
            Ok(total_key(left, budget, depth + 1)? && total_key(right, budget, depth + 1)?)
        }
        Expr::Add(..) | Expr::CastDecimal { .. } => Ok(false),
    }
}
fn has_null(key: &Key) -> bool {
    key.contains(&Value::Null)
}
pub(super) fn key_bytes(key: &Key) -> Result<usize, Error> {
    key.iter().try_fold(
        key.capacity()
            .checked_mul(size_of::<Value>())
            .ok_or(Error::ByteLimit)?,
        |sum, v| {
            sum.checked_add(v.allocated_bytes().ok_or(Error::ByteLimit)?)
                .ok_or(Error::ByteLimit)
        },
    )
}
// Measure value backing and numeric comparisons in the same charged slice visit.
pub(super) fn key_accounting(key: &Key) -> Result<(usize, usize), Error> {
    let capacity = key
        .capacity()
        .checked_mul(size_of::<Value>())
        .ok_or(Error::ByteLimit)?;
    let (backing, count) =
        rock_core::values_allocated_bytes_and_numeric_count(key).ok_or(Error::ByteLimit)?;
    Ok((
        capacity.checked_add(backing).ok_or(Error::ByteLimit)?,
        count,
    ))
}

#[cfg(test)]
fn bulk_primary_prepared(
    batch: &[(Row, i64)],
    schema: &Schema,
    keys: &[usize],
    budget: &mut Budget,
) -> Result<Vec<Prepared>, Error> {
    let mut prepared = Vec::new();
    budget.reserve(&mut prepared, batch.len())?;
    let mut max_key_bytes = 0usize;
    for (row, weight) in batch {
        budget.work(
            schema
                .fields()
                .len()
                .checked_add(1)
                .ok_or(Error::WorkLimit)?,
        )?;
        row.validate(schema).map_err(Error::InvalidRow)?;
        if *weight != 1 {
            return Err(Error::InvalidMultiplicity);
        }
        let row = budget.copy_row(row)?;
        let mut key = Vec::new();
        budget.reserve(&mut key, keys.len())?;
        for &index in keys {
            let Some(value) = row.values().get(index) else {
                return Err(Error::UnsupportedPlan);
            };
            key.push(clone_value(value, budget)?);
        }
        let key_bytes = key_bytes(&key)?;
        max_key_bytes = max_key_bytes.max(key_bytes);
        let charge = ENTRY_BYTES
            .checked_add(key_bytes)
            .and_then(|n| n.checked_add(row.allocated_bytes()?))
            .ok_or(Error::ByteLimit)?;
        budget.bytes(charge)?;
        prepared.push(Prepared {
            key,
            row,
            old: 0,
            new: 1,
            charge,
        });
    }
    if prepared
        .windows(2)
        .any(|pair| pair[0].key == pair[1].key && pair[0].row == pair[1].row)
    {
        return Err(Error::InvalidMultiplicity);
    }
    let sort_and_commit = prepared
        .len()
        .checked_mul(probe_steps(prepared.len()))
        .and_then(|n| n.checked_mul(max_key_bytes.max(1)))
        .and_then(|n| n.checked_mul(2))
        .ok_or(Error::WorkLimit)?;
    budget.work(sort_and_commit)?;
    prepared.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    if prepared
        .windows(2)
        .any(|pair| pair[0].key == pair[1].key && pair[0].row == pair[1].row)
    {
        return Err(Error::InvalidMultiplicity);
    }
    Ok(prepared)
}

pub(super) fn charge_compare(budget: &mut Budget, key: &Key, row: &Row) -> Result<(), Error> {
    budget.work(
        key.len()
            .checked_add(row.values().len())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::WorkLimit)?,
    )?;
    let (key_bytes, key_numeric) = key_accounting(key)?;
    let (row_bytes, row_numeric) = row
        .allocated_bytes_and_numeric_count()
        .ok_or(Error::ByteLimit)?;
    budget.work(
        key_bytes
            .checked_add(row_bytes)
            .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(key_numeric)?))
            .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(row_numeric)?))
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::WorkLimit)?,
    )
}

pub(super) fn charge_probe(
    budget: &mut Budget,
    key: &Key,
    row: &Row,
    rows: usize,
) -> Result<(), Error> {
    budget.work(
        key.len()
            .checked_add(row.values().len())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::WorkLimit)?,
    )?;
    let (key_bytes, key_numeric) = key_accounting(key)?;
    let (row_bytes, row_numeric) = row
        .allocated_bytes_and_numeric_count()
        .ok_or(Error::ByteLimit)?;
    let bytes = key_bytes
        .checked_add(row_bytes)
        .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(key_numeric)?))
        .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(row_numeric)?))
        .and_then(|n| {
            n.checked_add(
                size_of::<(Key, BTreeMap<Row, Stored>)>()
                    + size_of::<(Row, Stored)>()
                    + size_of::<usize>(),
            )
        })
        .ok_or(Error::WorkLimit)?;
    budget.work(
        bytes
            .checked_mul(probe_steps(rows))
            .ok_or(Error::WorkLimit)?,
    )
}
pub(super) fn prepare(
    batch: &[(Row, i64)],
    schema: &Schema,
    indices: &[usize],
    key_plan: Option<&Plan>,
    state: &Arrangement,
    row_limit: usize,
    budget: &mut Budget,
) -> Result<Vec<Prepared>, Error> {
    prepare_impl(
        batch, schema, indices, key_plan, state, row_limit, budget, None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_impl(
    batch: &[(Row, i64)],
    schema: &Schema,
    indices: &[usize],
    key_plan: Option<&Plan>,
    state: &Arrangement,
    state_rows: usize,
    budget: &mut Budget,
    mut deferred: Option<&mut bool>,
) -> Result<Vec<Prepared>, Error> {
    let mut changes = Vec::new();
    budget.reserve(&mut changes, batch.len())?;
    for (row, weight) in batch {
        budget.work(
            schema
                .fields()
                .len()
                .checked_add(1)
                .ok_or(Error::WorkLimit)?,
        )?;
        row.validate(schema).map_err(Error::InvalidRow)?;
        if *weight != 0 {
            changes.push(Change {
                row: budget.copy_row(row)?,
                weight: i128::from(*weight),
            });
        }
    }
    consolidate(&mut changes, budget)?;
    let mut prepared = Vec::new();
    budget.reserve(&mut prepared, changes.len())?;
    for c in changes {
        let mut key = Vec::new();
        if let Some(flag) = deferred.as_deref_mut() {
            match transform(key_plan.expect("derived input plan"), &c.row, budget) {
                Ok(Some(row)) => {
                    budget.reserve(&mut key, indices.len())?;
                    for &index in indices {
                        key.push(clone_value(&row.values()[index], budget)?);
                    }
                }
                // NULL keys never match. A filtered raw row can share this
                // bucket with genuine NULL-key rows because full rows identify entries.
                Ok(None) => {
                    budget.reserve(&mut key, 1)?;
                    key.push(Value::Null);
                }
                // A deterministic transform that overflows cannot have admitted this
                // raw row: filter-masked rows return None and use the NULL key.
                // Resource failures do not imply absence and propagate immediately.
                Err(Error::Overflow) => {
                    if c.weight < 0 {
                        return Err(Error::InvalidMultiplicity);
                    }
                    i64::try_from(c.weight).map_err(|_| Error::Overflow)?;
                    *flag = true;
                    continue;
                }
                Err(error) => return Err(error),
            }
        } else {
            budget.reserve(&mut key, indices.len())?;
            for &index in indices {
                if let Some(value) = c.row.values().get(index) {
                    key.push(clone_value(value, budget)?);
                } else {
                    let plan = key_plan.expect("validated key plan");
                    let Node::Project { input, expressions } = plan.node() else {
                        unreachable!("validated computed key")
                    };
                    key.push(expression(
                        &expressions[index].expr,
                        input.schema(),
                        &c.row,
                        budget,
                        0,
                    )?);
                }
            }
        }
        budget.work(1)?;
        let stored = if state.is_empty() {
            None
        } else {
            charge_probe(budget, &key, &c.row, state_rows)?;
            observe!(probes, 1);
            state.get(&key).and_then(|b| b.get(&c.row))
        };
        let old = stored.map_or(0, Stored::multiplicity);
        let charge = stored.map_or(0, |entry| entry.charge);
        let value = i128::from(old)
            .checked_add(c.weight)
            .ok_or(Error::Overflow)?;
        if value < 0 {
            return Err(Error::InvalidMultiplicity);
        }
        let new = i64::try_from(value).map_err(|_| Error::Overflow)?;
        prepared.push(Prepared {
            key,
            row: c.row,
            old,
            new,
            charge,
        });
    }
    // Any new entry may become the bucket's owning key after deletions in
    // this same epoch. Charge each for the largest possible backing key.
    for i in 0..prepared.len() {
        if prepared[i].old != 0 || prepared[i].new == 0 {
            continue;
        }
        budget.work(
            prepared[i]
                .key
                .len()
                .checked_add(1)
                .ok_or(Error::WorkLimit)?,
        )?;
        let mut key_size = key_bytes(&prepared[i].key)?;
        budget.work(1)?;
        if !state.is_empty() {
            charge_probe(budget, &prepared[i].key, &prepared[i].row, state_rows)?;
            observe!(probes, 1);
            if let Some((existing, _)) = state.get_key_value(&prepared[i].key) {
                budget.work(existing.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                key_size = key_size.max(key_bytes(existing)?);
            }
        }
        for p in &prepared {
            charge_compare(budget, &p.key, &p.row)?;
            if p.key == prepared[i].key {
                key_size = key_size.max(key_bytes(&p.key)?);
            }
        }
        prepared[i].charge = ENTRY_BYTES
            .checked_add(key_size)
            .and_then(|n| n.checked_add(prepared[i].row.allocated_bytes()?))
            .ok_or(Error::ByteLimit)?;
    }
    Ok(prepared)
}
// Traverse only changed rows and matching opposite-key buckets; retain the
// old/new cross term for rows inserted on both sides of the same epoch.
pub(super) fn visit_changed_pairs(
    l: &[Prepared],
    r: &[Prepared],
    left_state: &Arrangement,
    right_state: &Arrangement,
    state_rows: usize,
    budget: &mut Budget,
    mut visit: impl FnMut(&Prepared, &Row, (i64, i64), bool, &mut Budget) -> Result<(), Error>,
) -> Result<(), Error> {
    for p in l {
        if has_null(&p.key) {
            continue;
        }
        budget.work(1)?;
        if !right_state.is_empty() {
            charge_probe(budget, &p.key, &p.row, state_rows)?;
            observe!(probes, 1);
            if let Some(bucket) = right_state.get(&p.key) {
                for (row, stored) in bucket {
                    let old = stored.multiplicity();
                    let new = prepared_count(r, &p.key, row, old, budget)?;
                    visit(p, row, (old, new), true, budget)?;
                }
            }
        }
    }
    for p in r {
        if has_null(&p.key) {
            continue;
        }
        budget.work(1)?;
        if !left_state.is_empty() {
            charge_probe(budget, &p.key, &p.row, state_rows)?;
            observe!(probes, 1);
            if let Some(bucket) = left_state.get(&p.key) {
                for (row, stored) in bucket {
                    let old = stored.multiplicity();
                    let new = prepared_count(l, &p.key, row, old, budget)?;
                    visit(p, row, (old, new), false, budget)?;
                }
            }
        }
        for left in l {
            charge_compare(budget, &left.key, &left.row)?;
            if left.old == 0 && left.new != 0 && left.key == p.key {
                visit(p, &left.row, (0, left.new), false, budget)?;
            }
        }
    }
    Ok(())
}

fn prepared_count(
    items: &[Prepared],
    key: &Key,
    row: &Row,
    old: i64,
    budget: &mut Budget,
) -> Result<i64, Error> {
    for p in items {
        charge_compare(budget, &p.key, &p.row)?;
        if &p.key == key && &p.row == row {
            return Ok(p.new);
        }
    }
    Ok(old)
}
pub(super) fn pair_term(
    change: &Prepared,
    (other_old, other_new): (i64, i64),
    left_change: bool,
    check_visible_pair: bool,
    wide_composed: Option<&mut bool>,
) -> Result<i128, Error> {
    let (left_old, left_new, right_old, right_new) = if left_change {
        (change.old, change.new, other_old, other_new)
    } else {
        (other_old, other_new, change.old, change.new)
    };
    observe!(matches, 1);
    let old_product = i128::from(left_old) * i128::from(right_old);
    let new_product = i128::from(left_new) * i128::from(right_new);
    if check_visible_pair
        && (i64::try_from(old_product).is_err() || i64::try_from(new_product).is_err())
    {
        if let Some(wide) = wide_composed {
            *wide = true;
        } else {
            return Err(Error::Overflow);
        }
    }
    Ok(if left_change {
        (i128::from(change.new) - i128::from(change.old)) * i128::from(other_old)
    } else {
        i128::from(other_new) * (i128::from(change.new) - i128::from(change.old))
    })
}

#[allow(clippy::too_many_arguments)]
fn emit(
    join: &Plan,
    change: &Prepared,
    other: &Row,
    (other_old, other_new): (i64, i64),
    left_change: bool,
    output: &mut Vec<Change>,
    budget: &mut Budget,
    for_reducer: bool,
    chains: (bool, bool),
    wide_composed: Option<&mut bool>,
) -> Result<(), Error> {
    let Node::InnerJoin { left, right, .. } = join.node() else {
        unreachable!()
    };
    emit_role_pair::<false>(
        join,
        left,
        right,
        change,
        other,
        (other_old, other_new),
        left_change,
        output,
        budget,
        for_reducer,
        chains,
        wide_composed,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn emit_role_pair<const ELIGIBLE: bool>(
    join: &Plan,
    left_plan: &Plan,
    right_plan: &Plan,
    change: &Prepared,
    other: &Row,
    (other_old, other_new): (i64, i64),
    left_change: bool,
    output: &mut Vec<Change>,
    budget: &mut Budget,
    for_reducer: bool,
    chains: (bool, bool),
    wide_composed: Option<&mut bool>,
) -> Result<(), Error> {
    charge_compare(budget, &change.key, other)?;
    let (left, right) = if left_change {
        (&change.row, other)
    } else {
        (other, &change.row)
    };
    let left_projected = if chains.0 || input_has_appended(left_plan) {
        let Some(row) = transform(left_plan, left, budget)? else {
            assert!(!ELIGIBLE, "prepared eligible left role");
            return Ok(());
        };
        Some(row)
    } else {
        if !input_passes(left_plan, left, budget)? {
            return Ok(());
        }
        None
    };
    let right_projected = if chains.1 || input_has_appended(right_plan) {
        let Some(row) = transform(right_plan, right, budget)? else {
            assert!(!ELIGIBLE, "prepared eligible right role");
            return Ok(());
        };
        Some(row)
    } else {
        if !input_passes(right_plan, right, budget)? {
            return Ok(());
        }
        None
    };
    let term = pair_term(
        change,
        (other_old, other_new),
        left_change,
        !for_reducer,
        wide_composed,
    )?;
    if term == 0 {
        return Ok(());
    }
    let left = left_projected.as_ref().unwrap_or(left);
    let right = right_projected.as_ref().unwrap_or(right);
    let n = left
        .values()
        .len()
        .checked_add(right.values().len())
        .ok_or(Error::ByteLimit)?;
    let mut values = Vec::new();
    budget.reserve(&mut values, n)?;
    for v in left.values().iter().chain(right.values()) {
        values.push(clone_value(v, budget)?);
    }
    let row = Row::new(join.schema(), values).expect("validated join output");
    if output.len() == output.capacity() {
        budget.reserve(output, output.len().checked_add(1).ok_or(Error::ByteLimit)?)?;
    }
    output.push(Change { row, weight: term });
    Ok(())
}
pub(super) fn commit(state: &mut Arrangement, prepared: Vec<Prepared>) {
    for p in prepared {
        observe!(probes, 1);
        observe!(visits, usize::from(p.old != 0));
        if p.new == 0 {
            let bucket = state.get_mut(&p.key).expect("prepared old key");
            bucket.remove(&p.row);
            if bucket.is_empty() {
                state.remove(&p.key);
            }
        } else if p.old != 0 {
            state
                .get_mut(&p.key)
                .expect("prepared key")
                .get_mut(&p.row)
                .expect("prepared row")
                .count = p.new;
        } else {
            state.entry(p.key).or_default().insert(
                p.row,
                Stored {
                    count: p.new,
                    charge: p.charge,
                },
            );
        }
    }
    // BTreeMap may retain an empty leaf root after removing its last entry.
    // Drop that backing before state_bytes is allowed to reach zero.
    if state.is_empty() {
        *state = Arrangement::new();
    }
}

#[cfg(test)]
mod self_join_locality_tests {
    use super::*;
    use rock_core::{Field, LogicalType};

    #[test]
    fn arrangement_probe_bound_tracks_the_maximum_tree_depth() {
        assert_eq!(probe_steps(0), 0);
        assert_eq!(probe_steps(1), 22);
        assert_eq!(probe_steps(256), 198);
        assert_eq!(probe_steps(2048), 264);
        assert_eq!(probe_steps(usize::MAX), usize::BITS as usize * 22);
    }

    #[test]
    fn different_key_self_join_charged_work_is_independent_of_unrelated_rows() {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "a".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "b".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
        ])
        .unwrap();
        let source = Plan::source(RelationId(1), schema.clone());
        let alias = Plan::project(
            source.clone(),
            vec![
                rock_algebra::Projection {
                    id: FieldId(3),
                    name: "a".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                rock_algebra::Projection {
                    id: FieldId(4),
                    name: "b".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap();
        let plan = Plan::inner_join(source, alias, vec![(FieldId(1), FieldId(4))]).unwrap();
        let limits = Limits {
            input_rows: 256,
            state_rows: 1024,
            output_rows: 256,
            bytes: 20_000_000,
            work: 100_000_000,
        };
        let row = |a, b| Row::new(&schema, vec![Value::BigInt(a), Value::BigInt(b)]).unwrap();
        let mut used = Vec::new();
        for unrelated in [0, 1, 128] {
            let mut e = JoinEngine::new(&plan, limits).unwrap();
            for i in 0..unrelated {
                e.apply_self(Epoch(i as u64), &vec![(row(10_000 + i, 20_000 + i), 1)])
                    .unwrap();
            }
            let delta = vec![(row(1, 2), 1), (row(2, 1), 1)];
            let mut budget = Budget {
                remaining_bytes: limits.bytes,
                remaining_work: limits.work,
            };
            let prepared = e
                .prepare_self_epoch(Epoch(unrelated as u64), &delta, &mut budget)
                .unwrap();
            assert_eq!(prepared.output.len(), 2);
            used.push(limits.work - budget.remaining_work);
        }
        assert!(used[0] < used[1], "empty arrangements skip actual lookups");
        assert!(
            used[2] <= probe_work_ceiling(used[1], 128),
            "work must remain within the maximum B-tree probe-depth growth"
        );
    }
}

#[cfg(test)]
mod numeric_source_admission_tests {
    use super::*;
    use rock_core::{Field, LogicalType};

    #[test]
    fn source_schema_scan_is_precharged_before_numeric_rejection() {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: LogicalType::Numeric,
                nullable: true,
            },
        ])
        .unwrap();
        let p = Plan::source(RelationId(1), schema);
        let mut too_little = Budget {
            remaining_work: 3,
            remaining_bytes: 1_000_000,
        };
        assert!(matches!(source(&p, &mut too_little), Err(Error::WorkLimit)));
        let mut enough = Budget {
            remaining_work: 5,
            remaining_bytes: 1_000_000,
        };
        assert!(matches!(
            source(&p, &mut enough),
            Err(Error::UnsupportedPlan)
        ));
    }
}

#[cfg(test)]
#[path = "noninjective_work.rs"]
pub(crate) mod noninjective_work;

#[cfg(test)]
#[path = "composed_wide_controls.rs"]
mod composed_wide_controls;
