//! Bounded in-memory incremental evaluation for the current linear plan slice.

// The W1 regression observes existing operations without instrumenting production builds.
macro_rules! observe {
    ($counter:ident, $n:expr) => {
        #[cfg(any(test, rockstream_w1_ladder))]
        crate::w1_observe::record(|counts| counts.$counter += $n);
    };
}

#[cfg(test)]
thread_local! { static LINEAR_MOVED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(any(test, rockstream_w1_ladder))]
#[doc(hidden)]
pub mod w1_observe;

mod avg;
mod avg_decimal;
mod count;
mod join;
mod join_count;
mod ordered_stages;
mod sum;
mod union_count;
mod union_join;
mod wide_sum;
pub use avg::{AvgChanges, AvgEngine, AvgRow, AvgRowRef, JoinAvgEngine, OrderedAvgEngine};
pub use count::CountEngine;
pub use join::JoinEngine;
pub use join_count::JoinCountEngine;
pub use sum::SumEngine;
pub use union_count::UnionCountEngine;
pub use union_join::UnionJoinEngine;

use rock_algebra::{Expr, Node, Plan};
use rock_core::{Epoch, FieldId, LogicalType, RelationId, Row, RowError, Schema, Value};
use std::mem::size_of;

const MAX_DEPTH: usize = 128;
const _: () = assert!(usize::BITS <= 64);

/// Per-epoch limits include retained capacities and preparation allocations.
/// Work conservatively bounds row and byte visits, comparisons, moves, and
/// expression steps. Requested growth is charged before allocation, and any
/// extra capacity is checked immediately. Transient allocator over-allocation
/// before capacity is observable remains a physical-allocation qualification gap.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub input_rows: usize,
    pub state_rows: usize,
    pub output_rows: usize,
    pub bytes: usize,
    pub work: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    WrongSource,
    UnsupportedPlan,
    WrongEpoch,
    EpochOverflow,
    InvalidRow(RowError),
    InvalidMultiplicity,
    RepresentationCollision,
    Overflow,
    InputLimit,
    StateLimit,
    OutputLimit,
    ByteLimit,
    WorkLimit,
    Allocation,
}

#[derive(Clone, Debug)]
struct Change {
    row: Row,
    weight: i128,
}

#[derive(Clone, Debug)]
struct Entry {
    row: Row,
    count: i64,
}

struct UnionSource<'a> {
    id: RelationId,
    schema: &'a Schema,
    has_numeric: bool,
    input: Vec<Entry>,
    input_bytes: usize,
}

struct SourceCommit {
    peak_rows: usize,
    first_bytes: usize,
    second_bytes: Option<usize>,
    result_bytes: usize,
}

struct SourceEpoch {
    first: Vec<Change>,
    second: Option<Vec<Change>>,
    delta: Vec<Change>,
    next: Epoch,
}

struct UnionInputs<'a> {
    roles: [&'a Plan; 2],
    second: Option<UnionSource<'a>>,
}

/// The output borrows the executor. A caller clone owns its own backing.
pub struct Engine<'a> {
    plan: &'a Plan,
    source: RelationId,
    source_schema: &'a Schema,
    source_has_numeric: bool,
    result_has_numeric: bool,
    union: Option<UnionInputs<'a>>,
    union_staged: bool,
    plan_bytes: usize,
    plan_work: usize,
    limits: Limits,
    epoch: Epoch,
    input: Vec<Entry>,
    input_bytes: usize,
    result: Vec<Entry>,
    result_bytes: usize,
    output: Vec<(Row, i64)>,
    output_bytes: usize,
    #[cfg(test)]
    last_work: usize,
    #[cfg(test)]
    last_bytes: usize,
}

impl<'a> Engine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Self::new_inner(plan, limits, true)
    }

    fn new_inner(plan: &'a Plan, limits: Limits, visible: bool) -> Result<Self, Error> {
        let mut plan_budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let mut union_staged = false;
        let union_plan = match plan.node() {
            Node::Project { input, expressions }
                if matches!(input.node(), Node::UnionAll { .. }) =>
            {
                plan_budget.work(expressions.len())?;
                plan_budget.bytes(size_of::<Plan>())?;
                plan_budget.bytes(plan.schema().allocated_bytes().ok_or(Error::ByteLimit)?)?;
                plan_budget.bytes(
                    expressions
                        .capacity()
                        .checked_mul(size_of::<rock_algebra::Projection>())
                        .ok_or(Error::ByteLimit)?,
                )?;
                for item in expressions {
                    plan_budget.bytes(item.name.capacity())?;
                    if !matches!(item.expr, Expr::Column(_)) {
                        union_staged = true;
                    }
                    inspect_expr(&item.expr, &mut plan_budget, 0)?;
                }
                input.as_ref()
            }
            _ => plan,
        };
        let mut union_roles = match union_plan.node() {
            Node::UnionAll { left, right } => {
                plan_budget.work(
                    union_plan
                        .schema()
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(Error::WorkLimit)?,
                )?;
                plan_budget.bytes(size_of::<Plan>())?;
                plan_budget.bytes(
                    union_plan
                        .schema()
                        .allocated_bytes()
                        .ok_or(Error::ByteLimit)?,
                )?;
                Some([left.as_ref(), right.as_ref()])
            }
            _ => None,
        };
        let first_plan = union_roles.map_or(plan, |roles| roles[0]);
        let first = inspect_linear_root(first_plan, &mut plan_budget, union_roles.is_none())?;
        let (source, source_schema, source_has_numeric) = match first {
            LinearInspection::Source(id, schema, numeric) => (id, schema, numeric),
            LinearInspection::Union(anchor) => {
                let Node::UnionAll { left, right } = anchor.node() else {
                    unreachable!()
                };
                union_staged = true;
                union_roles = Some([left.as_ref(), right.as_ref()]);
                match inspect_linear_root(left, &mut plan_budget, false)? {
                    LinearInspection::Source(id, schema, numeric) => (id, schema, numeric),
                    LinearInspection::Union(_) => unreachable!(),
                }
            }
        };
        let second_info = match union_roles {
            Some(roles) => match inspect_linear_root(roles[1], &mut plan_budget, false)? {
                LinearInspection::Source(id, schema, numeric) => Some((id, schema, numeric)),
                LinearInspection::Union(_) => unreachable!(),
            },
            None => None,
        };
        if union_staged {
            inspect_union_numeric_schemas(plan, &mut plan_budget, 0)?;
        }
        plan_budget.work(plan.schema().fields().len())?;
        let result_has_numeric = plan
            .schema()
            .fields()
            .iter()
            .any(|field| field.data_type == LogicalType::Numeric);
        let slots = limits
            .state_rows
            .checked_add(limits.input_rows)
            .ok_or(Error::ByteLimit)?;
        let role_count = if union_roles.is_some() { 2 } else { 1 };
        let result_slots = if visible {
            limits
                .input_rows
                .checked_mul(role_count)
                .and_then(|n| n.checked_add(limits.state_rows))
                .ok_or(Error::ByteLimit)?
        } else {
            0
        };
        let has_second = second_info.is_some_and(|(id, _, _)| id != source);
        let input_count = if has_second { 2usize } else { 1 };
        let container_bytes = slots
            .checked_mul(input_count)
            .and_then(|n| n.checked_add(result_slots))
            .and_then(|n| n.checked_mul(size_of::<Entry>()))
            .ok_or(Error::ByteLimit)?;
        let plan_bytes = limits.bytes - plan_budget.remaining_bytes;
        let plan_work = limits.work - plan_budget.remaining_work;
        if container_bytes > plan_budget.remaining_bytes {
            return Err(Error::ByteLimit);
        }
        let mut input = Vec::new();
        let mut result = Vec::new();
        input
            .try_reserve_exact(slots)
            .map_err(|_| Error::Allocation)?;
        result
            .try_reserve_exact(result_slots)
            .map_err(|_| Error::Allocation)?;
        let mut second_input = Vec::new();
        if has_second {
            second_input
                .try_reserve_exact(slots)
                .map_err(|_| Error::Allocation)?;
        }
        let allocated = input
            .capacity()
            .checked_add(result.capacity())
            .and_then(|n| n.checked_add(second_input.capacity()))
            .and_then(|n| n.checked_mul(size_of::<Entry>()))
            .ok_or(Error::ByteLimit)?;
        if allocated > plan_budget.remaining_bytes {
            return Err(Error::ByteLimit);
        }
        let second = match second_info {
            Some((id, schema, has_numeric)) if has_second => Some(UnionSource {
                id,
                schema,
                has_numeric,
                input: second_input,
                input_bytes: 0,
            }),
            _ => None,
        };
        let union = union_roles.map(|roles| UnionInputs { roles, second });
        Ok(Self {
            plan,
            source,
            source_schema,
            source_has_numeric,
            result_has_numeric,
            union,
            union_staged,
            plan_bytes,
            plan_work,
            limits,
            epoch: Epoch(0),
            input,
            input_bytes: 0,
            result,
            result_bytes: 0,
            output: Vec::new(),
            output_bytes: 0,
            #[cfg(test)]
            last_work: 0,
            #[cfg(test)]
            last_bytes: 0,
        })
    }

    fn prepare_sources(
        &self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
        retained_bytes: usize,
    ) -> Result<(SourceEpoch, Budget), Error> {
        let second = self.union.as_ref().and_then(|union| union.second.as_ref());
        let expected = if second.is_some() { 2 } else { 1 };
        if batches.len() != expected {
            return Err(Error::WrongSource);
        }
        let first_batch = batches
            .iter()
            .find(|(id, _)| *id == self.source)
            .map(|(_, rows)| *rows)
            .ok_or(Error::WrongSource)?;
        let second_batch = match second {
            Some(source) => Some(
                batches
                    .iter()
                    .find(|(id, _)| *id == source.id)
                    .map(|(_, rows)| *rows)
                    .ok_or(Error::WrongSource)?,
            ),
            None => None,
        };
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let next = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        let input_len = first_batch
            .len()
            .checked_add(second_batch.map_or(0, Vec::len))
            .ok_or(Error::InputLimit)?;
        if input_len > self.limits.input_rows {
            return Err(Error::InputLimit);
        }
        let mut budget = Budget::new(self, first_batch, second_batch)?;
        budget.bytes(retained_bytes)?;
        let mut first_changes =
            collect_source_changes(self.source_schema, first_batch, &mut budget)?;
        validate_source_changes(
            &mut first_changes,
            &self.input,
            self.source_has_numeric,
            &mut budget,
        )?;
        let mut second_changes = match (second, second_batch) {
            (Some(source), Some(batch)) => {
                let mut changes = collect_source_changes(source.schema, batch, &mut budget)?;
                validate_source_changes(
                    &mut changes,
                    &source.input,
                    source.has_numeric,
                    &mut budget,
                )?;
                Some(changes)
            }
            (None, None) => None,
            _ => unreachable!("validated physical sources"),
        };
        // UNION output types exclude Numeric. Its expression language cannot
        // inspect NUMERIC representation, so scale-equivalent source rows
        // have identical observations in both UNION roles.
        let observers: &[&Plan] = if self.union.is_some() {
            &[]
        } else {
            std::slice::from_ref(&self.plan)
        };
        let first_changes = finish_source_changes(
            first_changes,
            &self.input,
            self.source_has_numeric,
            observers,
            &mut budget,
        )?;
        if let (Some(source), Some(changes)) = (second, second_changes.take()) {
            second_changes = Some(finish_source_changes(
                changes,
                &source.input,
                source.has_numeric,
                &[],
                &mut budget,
            )?);
        }
        let mut result_changes = Vec::new();
        let capacity = match (&self.union, &second_changes) {
            (Some(_), Some(changes)) => first_changes
                .len()
                .checked_add(changes.len())
                .ok_or(Error::ByteLimit)?,
            (Some(_), None) => first_changes.len().checked_mul(2).ok_or(Error::ByteLimit)?,
            (None, _) => first_changes.len(),
        };
        budget.reserve(&mut result_changes, capacity)?;
        let roles = self
            .union
            .as_ref()
            .map_or([self.plan, self.plan], |union| union.roles);
        let role_count = if self.union.is_some() { 2 } else { 1 };
        for (index, role) in roles.iter().take(role_count).enumerate() {
            let changes = if index == 1 {
                second_changes.as_ref().unwrap_or(&first_changes)
            } else {
                &first_changes
            };
            for change in changes {
                // Each contribution is admitted after source weight validation.
                // At most usize::MAX charged contributions of magnitude M are
                // collected, so their absolute sum fits i128 on <=64-bit targets.
                budget.work(1)?;
                if let Some(row) = transform(role, &change.row, &mut budget)? {
                    result_changes.push(Change {
                        row,
                        weight: change.weight,
                    });
                }
            }
        }
        if self.union_staged {
            result_changes =
                crate::ordered_stages::apply_union(self.plan, result_changes, &mut budget)?;
        } else if let Node::Project { input, expressions } = self.plan.node()
            && matches!(input.node(), Node::UnionAll { .. })
        {
            for change in &mut result_changes {
                let mut values = Vec::new();
                budget.reserve(&mut values, expressions.len())?;
                for item in expressions {
                    values.push(expression(
                        &item.expr,
                        input.schema(),
                        &change.row,
                        &mut budget,
                        0,
                    )?);
                }
                budget.work(values.len())?;
                change.row = Row::new(self.plan.schema(), values).expect("validated projection");
            }
        }
        Ok((
            SourceEpoch {
                first: first_changes,
                second: second_changes,
                delta: result_changes,
                next,
            },
            budget,
        ))
    }

    fn prepare_source_commit(
        &self,
        prepared: &SourceEpoch,
        result_changes: Option<&[Change]>,
        budget: &mut Budget,
    ) -> Result<SourceCommit, Error> {
        let second = self.union.as_ref().and_then(|union| union.second.as_ref());
        let input_size = resulting_size(&self.input, &prepared.first, false);
        let second_size = match (second, &prepared.second) {
            (Some(source), Some(changes)) => resulting_size(&source.input, changes, false),
            _ => 0,
        };
        let result_size = result_changes.map_or(0, |changes| {
            resulting_size(&self.result, changes, self.result_has_numeric)
        });
        if input_size > self.limits.state_rows
            || second_size > self.limits.state_rows
            || result_size > self.limits.state_rows
        {
            return Err(Error::StateLimit);
        }
        let mut source_peak = 0;
        if self.union.is_some() {
            let mut peak = peak_size(&self.input, &prepared.first, false, budget)?;
            if let (Some(source), Some(changes)) = (second, &prepared.second) {
                peak = peak
                    .checked_add(peak_size(&source.input, changes, false, budget)?)
                    .ok_or(Error::StateLimit)?;
            }
            source_peak = peak;
            peak = peak
                .checked_add(match result_changes {
                    Some(changes) => {
                        peak_size(&self.result, changes, self.result_has_numeric, budget)?
                    }
                    None => 0,
                })
                .ok_or(Error::StateLimit)?;
            if peak > self.limits.state_rows {
                return Err(Error::StateLimit);
            }
        }
        let input_bytes = resulting_bytes(
            &self.input,
            self.input_bytes,
            &prepared.first,
            false,
            budget,
        )?;
        let second_bytes = match (second, &prepared.second) {
            (Some(source), Some(changes)) => Some(resulting_bytes(
                &source.input,
                source.input_bytes,
                changes,
                false,
                budget,
            )?),
            _ => None,
        };
        let result_bytes = match result_changes {
            Some(changes) => resulting_bytes(
                &self.result,
                self.result_bytes,
                changes,
                self.result_has_numeric,
                budget,
            )?,
            None => 0,
        };
        Ok(SourceCommit {
            peak_rows: source_peak,
            first_bytes: input_bytes,
            second_bytes,
            result_bytes,
        })
    }

    fn commit_sources(
        &mut self,
        first: Vec<Change>,
        second: Option<Vec<Change>>,
        first_bytes: usize,
        second_bytes: Option<usize>,
        next: Epoch,
    ) {
        commit(&mut self.input, first, false);
        if let (Some(source), Some(changes), Some(bytes)) = (
            self.union.as_mut().and_then(|union| union.second.as_mut()),
            second,
            second_bytes,
        ) {
            commit(&mut source.input, changes, false);
            source.input_bytes = bytes;
        }
        self.input_bytes = first_bytes;
        self.epoch = next;
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// The initial Q(empty) delta, then the most recently completed epoch delta.
    pub fn output(&self) -> &[(Row, i64)] {
        &self.output
    }

    /// Complete one physical-source epoch. The full input Vec capacity is charged.
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        self.apply_sources(epoch, &[(source, changes)])
    }

    /// Complete one atomic epoch with exactly one batch per physical source.
    /// Repeated references to the same relation use the same batch and state.
    #[allow(clippy::ptr_arg)]
    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<&[(Row, i64)], Error> {
        let (mut prepared, mut budget) = self.prepare_sources(epoch, batches, 0)?;
        let (result_changes, output) = prepare_visible_results(
            std::mem::take(&mut prepared.delta),
            &self.result,
            self.result_has_numeric,
            self.limits.output_rows,
            &mut budget,
        )?;
        let source_commit =
            self.prepare_source_commit(&prepared, Some(&result_changes), &mut budget)?;
        let SourceEpoch {
            first: first_changes,
            second: second_changes,
            next,
            ..
        } = prepared;
        let SourceCommit {
            first_bytes: input_bytes,
            second_bytes,
            result_bytes,
            ..
        } = source_commit;
        let output_bytes = output.iter().try_fold(0usize, |bytes, (row, _)| {
            budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
            bytes
                .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
                .ok_or(Error::ByteLimit)
        })?;
        #[cfg(test)]
        {
            self.last_work = self.limits.work - budget.remaining_work;
            self.last_bytes = self.limits.bytes - budget.remaining_bytes;
        }
        self.commit_sources(
            first_changes,
            second_changes,
            input_bytes,
            second_bytes,
            next,
        );
        commit(&mut self.result, result_changes, self.result_has_numeric);
        self.result_bytes = result_bytes;
        self.output_bytes = output_bytes;
        self.output = output;
        Ok(&self.output)
    }
}

enum LinearInspection<'a> {
    Source(RelationId, &'a Schema, bool),
    Union(&'a Plan),
}
fn inspect_linear_root<'a>(
    mut plan: &'a Plan,
    budget: &mut Budget,
    allow_union: bool,
) -> Result<LinearInspection<'a>, Error> {
    let mut depth = 0usize;
    loop {
        if depth >= MAX_DEPTH {
            return Err(Error::WorkLimit);
        }
        depth += 1;
        budget.work(
            plan.schema()
                .fields()
                .len()
                .checked_add(1)
                .ok_or(Error::WorkLimit)?,
        )?;
        budget.bytes(size_of::<Plan>())?;
        budget.bytes(plan.schema().allocated_bytes().ok_or(Error::ByteLimit)?)?;
        match plan.node() {
            Node::Source(source) => {
                budget.work(plan.schema().fields().len())?;
                let numeric = plan
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.data_type == LogicalType::Numeric);
                return Ok(LinearInspection::Source(*source, plan.schema(), numeric));
            }
            Node::Filter { input, predicate } => {
                inspect_expr(predicate, budget, 0)?;
                plan = input;
            }
            Node::Project { input, expressions } => {
                budget.work(expressions.len())?;
                budget.bytes(
                    expressions
                        .capacity()
                        .checked_mul(size_of::<rock_algebra::Projection>())
                        .ok_or(Error::ByteLimit)?,
                )?;
                for projection in expressions {
                    budget.bytes(projection.name.capacity())?;
                    inspect_expr(&projection.expr, budget, 0)?;
                }
                plan = input;
            }
            Node::UnionAll { .. } if allow_union => return Ok(LinearInspection::Union(plan)),
            _ => return Err(Error::UnsupportedPlan),
        }
    }
}
fn inspect_linear_source<'a>(
    plan: &'a Plan,
    budget: &mut Budget,
) -> Result<(RelationId, &'a Schema, bool), Error> {
    match inspect_linear_root(plan, budget, false)? {
        LinearInspection::Source(id, schema, numeric) => Ok((id, schema, numeric)),
        LinearInspection::Union(_) => unreachable!(),
    }
}
fn inspect_union_numeric_schemas(
    plan: &Plan,
    budget: &mut Budget,
    depth: usize,
) -> Result<(), Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    budget.work(
        plan.schema()
            .fields()
            .len()
            .checked_add(1)
            .ok_or(Error::WorkLimit)?,
    )?;
    if plan
        .schema()
        .fields()
        .iter()
        .any(|f| f.data_type == LogicalType::Numeric)
    {
        return Err(Error::UnsupportedPlan);
    }
    match plan.node() {
        Node::Source(_) => Ok(()),
        Node::Filter { input, .. } | Node::Project { input, .. } => {
            inspect_union_numeric_schemas(input, budget, depth + 1)
        }
        Node::UnionAll { left, right } => {
            inspect_union_numeric_schemas(left, budget, depth + 1)?;
            inspect_union_numeric_schemas(right, budget, depth + 1)
        }
        _ => Err(Error::UnsupportedPlan),
    }
}

// This is the public result boundary; private changes must remain wide until
// their actual consumer has completed its own consolidation.
type VisiblePreparation = (Vec<Change>, Vec<(Row, i64)>);

fn prepare_visible_results(
    mut changes: Vec<Change>,
    result: &[Entry],
    numeric: bool,
    output_limit: usize,
    budget: &mut Budget,
) -> Result<VisiblePreparation, Error> {
    consolidate_with_representation(&mut changes, budget, numeric)?;
    budget.access(result, &changes)?;
    if numeric {
        validate_visible_result_counts(&changes, result, budget)?;
    }
    if changes.len() > output_limit {
        return Err(Error::OutputLimit);
    }
    let mut output = Vec::new();
    budget.reserve(&mut output, changes.len())?;
    for change in &changes {
        budget.work(1)?;
        if !numeric {
            let count = i128::from(lookup(result, &change.row)) + change.weight;
            if count < 0 {
                return Err(Error::InvalidMultiplicity);
            }
            i64::try_from(count).map_err(|_| Error::Overflow)?;
        }
        let weight = i64::try_from(change.weight).map_err(|_| Error::Overflow)?;
        output.push((budget.copy_row(&change.row)?, weight));
    }
    Ok((changes, output))
}

fn validate_visible_result_counts(
    changes: &[Change],
    result: &[Entry],
    budget: &mut Budget,
) -> Result<(), Error> {
    for change in changes {
        budget.work(1)?;
        let count =
            i128::from(lookup_with_representation(result, &change.row, true)) + change.weight;
        if count < 0 {
            return Err(Error::InvalidMultiplicity);
        }
        i64::try_from(count).map_err(|_| Error::Overflow)?;
    }
    Ok(())
}

fn collect_source_changes(
    schema: &Schema,
    changes: &[(Row, i64)],
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    let mut collected = Vec::new();
    budget.reserve(&mut collected, changes.len())?;
    for (row, weight) in changes {
        budget.work(schema.fields().len().saturating_add(1))?;
        row.validate(schema).map_err(Error::InvalidRow)?;
        if *weight != 0 {
            collected.push(Change {
                row: budget.copy_row(row)?,
                weight: i128::from(*weight),
            });
        }
    }
    Ok(collected)
}

fn validate_source_changes(
    changes: &mut Vec<Change>,
    entries: &[Entry],
    numeric: bool,
    budget: &mut Budget,
) -> Result<(), Error> {
    if numeric {
        return validate_numeric_changes(changes, entries, budget);
    }
    consolidate(changes, budget)?;
    budget.access(entries, changes)?;
    for change in changes {
        budget.work(1)?;
        let count = i128::from(lookup(entries, &change.row)) + change.weight;
        if count < 0 {
            return Err(Error::InvalidMultiplicity);
        }
        i64::try_from(count).map_err(|_| Error::Overflow)?;
    }
    Ok(())
}

fn finish_source_changes(
    changes: Vec<Change>,
    entries: &[Entry],
    numeric: bool,
    observers: &[&Plan],
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    if !numeric {
        return Ok(changes);
    }
    let changes = finish_numeric_changes(changes, entries, observers, budget)?;
    budget.access(entries, &changes)?;
    Ok(changes)
}

fn inspect_expr(expr: &Expr, budget: &mut Budget, depth: usize) -> Result<(), Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    budget.work(1)?;
    match expr {
        Expr::Literal {
            value: Value::Text(text),
            ..
        } => budget.bytes(text.capacity())?,
        Expr::Add(left, right) | Expr::Equal(left, right) | Expr::Greater(left, right) => {
            budget.bytes(size_of::<Expr>().checked_mul(2).ok_or(Error::ByteLimit)?)?;
            inspect_expr(left, budget, depth + 1)?;
            inspect_expr(right, budget, depth + 1)?;
        }
        _ => {}
    }
    Ok(())
}

fn lookup_entry<'a>(entries: &'a [Entry], row: &Row) -> Option<&'a Entry> {
    lookup_entry_with_representation(entries, row, false)
}

fn lookup_entry_with_representation<'a>(
    entries: &'a [Entry],
    row: &Row,
    representation: bool,
) -> Option<&'a Entry> {
    entries
        .binary_search_by(|entry| compare_rows(&entry.row, row, representation))
        .ok()
        .map(|index| &entries[index])
}

fn lookup(entries: &[Entry], row: &Row) -> i64 {
    lookup_entry(entries, row).map_or(0, |entry| entry.count)
}

fn lookup_with_representation(entries: &[Entry], row: &Row, representation: bool) -> i64 {
    lookup_entry_with_representation(entries, row, representation).map_or(0, |entry| entry.count)
}

fn compare_rows(left: &Row, right: &Row, representation: bool) -> std::cmp::Ordering {
    if representation {
        avg::representation_cmp(left, right)
    } else {
        left.cmp(right)
    }
}

struct NumericClass<'a> {
    end: usize,
    old: i64,
    total: i128,
    representative: Option<&'a Row>,
    mixed: bool,
}

fn numeric_class<'a>(
    changes: &'a [Change],
    entries: &'a [Entry],
    first: usize,
) -> Result<NumericClass<'a>, Error> {
    let old = lookup_entry(entries, &changes[first].row);
    let mut representative = old.map(|entry| &entry.row);
    let old_count = old.map_or(0, |entry| entry.count);
    let mut total = i128::from(old_count);
    let mut mixed = false;
    let mut end = first;
    while end < changes.len() && changes[first].row == changes[end].row {
        let change = &changes[end];
        total = total.checked_add(change.weight).ok_or(Error::Overflow)?;
        if change.weight > 0 {
            if let Some(row) = representative {
                mixed |= !avg::representation_cmp(row, &change.row).is_eq();
            } else {
                representative = Some(&change.row);
            }
        }
        end += 1;
    }
    Ok(NumericClass {
        end,
        old: old_count,
        total,
        representative,
        mixed,
    })
}

// Split validation from observation so a multi-source epoch can validate every
// physical source before evaluating any role expression.
fn validate_numeric_changes(
    changes: &mut [Change],
    entries: &[Entry],
    budget: &mut Budget,
) -> Result<(), Error> {
    sort_changes(changes, budget, false)?;
    budget.work(changes.len())?;
    let max_fields = changes
        .iter()
        .map(|c| c.row.values().len())
        .max()
        .unwrap_or(0);
    budget.work(
        changes
            .len()
            .checked_mul(max_fields)
            .and_then(|n| n.checked_mul(4 * size_of::<Value>()))
            .ok_or(Error::WorkLimit)?,
    )?;
    budget.access(entries, changes)?;
    budget.access(entries, changes)?;
    let mut first = 0;
    while first < changes.len() {
        let class = numeric_class(changes, entries, first)?;
        if class.total < 0 {
            return Err(Error::InvalidMultiplicity);
        }
        i64::try_from(class.total).map_err(|_| Error::Overflow)?;
        first = class.end;
    }
    Ok(())
}

fn finish_numeric_changes(
    changes: Vec<Change>,
    entries: &[Entry],
    observers: &[&Plan],
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    let mut prepared = Vec::new();
    budget.reserve(&mut prepared, changes.len())?;
    let mut first = 0;
    while first < changes.len() {
        let class = numeric_class(&changes, entries, first)?;
        if class.total > 0 && class.mixed {
            let representative = class
                .representative
                .expect("mixed class has a representative");
            for plan in observers {
                let expected = transform(plan, representative, budget)?;
                budget.work(class.end.checked_sub(first).ok_or(Error::WorkLimit)?)?;
                for change in &changes[first..class.end] {
                    if change.weight <= 0 {
                        continue;
                    }
                    let actual = transform(plan, &change.row, budget)?;
                    if !same_observation(expected.as_ref(), actual.as_ref(), budget)? {
                        return Err(Error::RepresentationCollision);
                    }
                }
            }
        }
        let weight = class.total - i128::from(class.old);
        if weight != 0 {
            let row = class
                .representative
                .expect("nonzero class has a representative");
            prepared.push(Change {
                row: budget.copy_row(row)?,
                weight,
            });
        }
        first = class.end;
    }
    Ok(prepared)
}

fn same_observation(
    left: Option<&Row>,
    right: Option<&Row>,
    budget: &mut Budget,
) -> Result<bool, Error> {
    let (left, right) = match (left, right) {
        (None, None) => return Ok(true),
        (Some(left), Some(right)) => (left, right),
        _ => return Ok(false),
    };
    budget.work(
        left.values()
            .len()
            .checked_add(right.values().len())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::WorkLimit)?,
    )?;
    let (left_bytes, left_numeric) = left
        .allocated_bytes_and_numeric_count()
        .ok_or(Error::ByteLimit)?;
    let (right_bytes, right_numeric) = right
        .allocated_bytes_and_numeric_count()
        .ok_or(Error::ByteLimit)?;
    let numeric = left_numeric
        .checked_add(right_numeric)
        .ok_or(Error::WorkLimit)?;
    budget.work(
        left_bytes
            .checked_add(right_bytes)
            .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(numeric)?))
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::WorkLimit)?,
    )?;
    Ok(avg::representation_cmp(left, right).is_eq())
}

fn resulting_size(entries: &[Entry], changes: &[Change], representation: bool) -> usize {
    let mut size = entries.len();
    for change in changes {
        let old = lookup_with_representation(entries, &change.row, representation);
        let new = i128::from(old) + change.weight;
        if old == 0 && new != 0 {
            size += 1;
        } else if old != 0 && new == 0 {
            size -= 1;
        }
    }
    size
}

fn peak_size(
    entries: &[Entry],
    changes: &[Change],
    representation: bool,
    budget: &mut Budget,
) -> Result<usize, Error> {
    budget.access(entries, changes)?;
    let mut peak = entries.len();
    for change in changes {
        budget.work(1)?;
        if lookup_with_representation(entries, &change.row, representation) == 0
            && change.weight > 0
        {
            peak = peak.checked_add(1).ok_or(Error::StateLimit)?;
        }
    }
    Ok(peak)
}

fn resulting_bytes(
    entries: &[Entry],
    bytes: usize,
    changes: &[Change],
    representation: bool,
    budget: &mut Budget,
) -> Result<usize, Error> {
    let mut total = bytes;
    for change in changes {
        match entries
            .binary_search_by(|entry| compare_rows(&entry.row, &change.row, representation))
        {
            Ok(index) if i128::from(entries[index].count) + change.weight == 0 => {
                let row = &entries[index].row;
                budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                let removed_bytes = row.allocated_bytes().ok_or(Error::ByteLimit)?;
                budget.work(
                    removed_bytes
                        .checked_add(size_of::<Entry>())
                        .ok_or(Error::WorkLimit)?,
                )?;
                total = total.checked_sub(removed_bytes).ok_or(Error::ByteLimit)?;
            }
            Err(_) => {
                total = total
                    .checked_add(change.row.allocated_bytes().ok_or(Error::ByteLimit)?)
                    .ok_or(Error::ByteLimit)?;
            }
            _ => {}
        }
    }
    Ok(total)
}

fn commit(entries: &mut Vec<Entry>, changes: Vec<Change>, representation: bool) {
    // All arithmetic, capacity and row validation has completed.
    for change in changes {
        match entries
            .binary_search_by(|entry| compare_rows(&entry.row, &change.row, representation))
        {
            Ok(index) => {
                let count = i128::from(entries[index].count) + change.weight;
                if count == 0 {
                    #[cfg(test)]
                    LINEAR_MOVED_BYTES.with(|n| {
                        n.set(n.get() + (entries.len() - index - 1) * size_of::<Entry>())
                    });
                    entries.remove(index);
                } else {
                    entries[index].count = i64::try_from(count).expect("prepared count");
                }
            }
            Err(index) => {
                #[cfg(test)]
                LINEAR_MOVED_BYTES
                    .with(|n| n.set(n.get() + (entries.len() - index) * size_of::<Entry>()));
                entries.insert(
                    index,
                    Entry {
                        row: change.row,
                        count: i64::try_from(change.weight).expect("prepared count"),
                    },
                );
            }
        }
    }
}

fn consolidate(changes: &mut Vec<Change>, budget: &mut Budget) -> Result<(), Error> {
    consolidate_with_representation(changes, budget, false)
}

fn consolidate_with_representation(
    changes: &mut Vec<Change>,
    budget: &mut Budget,
    representation: bool,
) -> Result<(), Error> {
    sort_changes(changes, budget, representation)?;
    let compare = |a: &Row, b: &Row| {
        if representation {
            avg::representation_cmp(a, b)
        } else {
            a.cmp(b)
        }
    };
    let mut index = 0;
    while index + 1 < changes.len() {
        if compare(&changes[index].row, &changes[index + 1].row).is_eq() {
            let other = changes.remove(index + 1);
            changes[index].weight = changes[index]
                .weight
                .checked_add(other.weight)
                .ok_or(Error::Overflow)?;
        } else {
            index += 1;
        }
    }
    changes.retain(|change| change.weight != 0);
    Ok(())
}

fn sort_changes(
    changes: &mut [Change],
    budget: &mut Budget,
    representation: bool,
) -> Result<(), Error> {
    // Sort work is charged independently of values and unrelated retained state.
    let n = changes.len();
    let comparisons_and_shifts = n.checked_mul(n).ok_or(Error::WorkLimit)?;
    for change in changes.iter() {
        budget.work(
            change
                .row
                .values()
                .len()
                .checked_add(1)
                .ok_or(Error::WorkLimit)?,
        )?;
    }
    let max_row = changes
        .iter()
        .try_fold(size_of::<Change>(), |max, change| {
            let (allocated, numeric_count) = change
                .row
                .allocated_bytes_and_numeric_count()
                .ok_or(Error::ByteLimit)?;
            let bytes = allocated
                .checked_add(size_of::<Change>())
                .and_then(|n| {
                    n.checked_add(rock_core::numeric_comparison_work_for_count(numeric_count)?)
                })
                .ok_or(Error::WorkLimit)?;
            Ok::<_, Error>(max.max(bytes))
        })?;
    budget.work(
        comparisons_and_shifts
            .checked_mul(max_row)
            .and_then(|work| work.checked_mul(4))
            .ok_or(Error::WorkLimit)?,
    )?;
    if representation {
        let max_fields = changes
            .iter()
            .map(|c| c.row.values().len())
            .max()
            .unwrap_or(0);
        let extra = max_fields
            .checked_mul(2 * size_of::<Value>())
            .and_then(|v| v.checked_add(1))
            .ok_or(Error::WorkLimit)?;
        budget.work(
            comparisons_and_shifts
                .checked_mul(extra)
                .and_then(|v| v.checked_mul(4))
                .ok_or(Error::WorkLimit)?,
        )?;
    }
    let compare = |a: &Row, b: &Row| {
        if representation {
            avg::representation_cmp(a, b)
        } else {
            a.cmp(b)
        }
    };
    for index in 1..changes.len() {
        let mut position = index;
        while position > 0 && compare(&changes[position].row, &changes[position - 1].row).is_lt() {
            changes.swap(position, position - 1);
            position -= 1;
        }
    }
    Ok(())
}

fn transform(plan: &Plan, source: &Row, budget: &mut Budget) -> Result<Option<Row>, Error> {
    budget.work(1)?;
    match plan.node() {
        Node::Source(_) | Node::InnerJoin { .. } => Ok(Some(budget.copy_row(source)?)),
        Node::UnionAll { .. }
        | Node::Count { .. }
        | Node::SumBigInt { .. }
        | Node::SumDecimal { .. }
        | Node::CountSumDecimal { .. }
        | Node::OrderedAggregates { .. }
        | Node::AvgBigInt { .. }
        | Node::AvgDecimal { .. } => {
            unreachable!("aggregate and UNION ALL plans are rejected during construction")
        }
        Node::Filter { input, predicate } => {
            let Some(row) = transform(input, source, budget)? else {
                return Ok(None);
            };
            if expression(predicate, input.schema(), &row, budget, 0)? == Value::Boolean(true) {
                Ok(Some(row))
            } else {
                Ok(None)
            }
        }
        Node::Project { input, expressions } => {
            let Some(row) = transform(input, source, budget)? else {
                return Ok(None);
            };
            let mut values = Vec::new();
            budget.reserve(&mut values, expressions.len())?;
            for item in expressions {
                values.push(expression(&item.expr, input.schema(), &row, budget, 0)?);
            }
            budget.work(values.len())?;
            Ok(Some(
                Row::new(plan.schema(), values).expect("validated projection"),
            ))
        }
    }
}

fn expression(
    expr: &Expr,
    schema: &Schema,
    row: &Row,
    budget: &mut Budget,
    depth: usize,
) -> Result<Value, Error> {
    if depth >= MAX_DEPTH {
        return Err(Error::WorkLimit);
    }
    budget.work(1)?;
    match expr {
        Expr::Column(id) => value(schema, row, *id, budget),
        Expr::Literal { value, .. } => clone_value(value, budget),
        Expr::CastDecimal { field, target } => {
            budget.work(rock_core::decimal::CAST_WORK)?;
            match value(schema, row, *field, budget)? {
                Value::Null => Ok(Value::Null),
                Value::Decimal(value) => value
                    .cast(*target)
                    .map(Value::Decimal)
                    .map_err(|_| Error::Overflow),
                _ => unreachable!("validated decimal cast input"),
            }
        }
        Expr::Add(left, right) | Expr::Equal(left, right) | Expr::Greater(left, right) => {
            let left = expression(left, schema, row, budget, depth + 1)?;
            let right = expression(right, schema, row, budget, depth + 1)?;
            if left == Value::Null || right == Value::Null {
                return Ok(Value::Null);
            }
            match (expr, left, right) {
                (Expr::Add(..), Value::BigInt(a), Value::BigInt(b)) => {
                    a.checked_add(b).map(Value::BigInt).ok_or(Error::Overflow)
                }
                (Expr::Greater(..), Value::BigInt(a), Value::BigInt(b)) => {
                    Ok(Value::Boolean(a > b))
                }
                (Expr::Greater(..), Value::Decimal(a), Value::Decimal(b)) => {
                    Ok(Value::Boolean(a.coefficient() > b.coefficient()))
                }
                (Expr::Equal(..), a, b) => Ok(Value::Boolean(a == b)),
                _ => unreachable!("validated expression types"),
            }
        }
    }
}

fn value(schema: &Schema, row: &Row, id: FieldId, budget: &mut Budget) -> Result<Value, Error> {
    budget.work(schema.fields().len())?;
    let index = schema
        .fields()
        .iter()
        .position(|field| field.id == id)
        .expect("validated field");
    clone_value(&row.values()[index], budget)
}

fn clone_value(value: &Value, budget: &mut Budget) -> Result<Value, Error> {
    let bytes = value.allocated_bytes().ok_or(Error::ByteLimit)?;
    budget.bytes(bytes)?;
    budget.work(bytes.checked_mul(2).ok_or(Error::WorkLimit)?)?;
    let copied = value.try_clone().map_err(|_| Error::Allocation)?;
    observe!(copied_bytes, size_of::<Value>() + bytes);
    let extra = copied
        .allocated_bytes()
        .ok_or(Error::ByteLimit)?
        .saturating_sub(bytes);
    budget.work(extra.checked_mul(2).ok_or(Error::WorkLimit)?)?;
    budget.bytes(extra)?;
    Ok(copied)
}

struct Budget {
    remaining_bytes: usize,
    remaining_work: usize,
}

impl Budget {
    #[allow(clippy::ptr_arg)]
    fn new(
        engine: &Engine<'_>,
        changes: &Vec<(Row, i64)>,
        second: Option<&Vec<(Row, i64)>>,
    ) -> Result<Self, Error> {
        let mut budget = Self {
            remaining_bytes: engine.limits.bytes,
            remaining_work: engine.limits.work,
        };
        budget.bytes(
            engine
                .input
                .capacity()
                .checked_mul(size_of::<Entry>())
                .ok_or(Error::ByteLimit)?,
        )?;
        budget.bytes(
            engine
                .result
                .capacity()
                .checked_mul(size_of::<Entry>())
                .ok_or(Error::ByteLimit)?,
        )?;
        if let Some(source) = engine
            .union
            .as_ref()
            .and_then(|union| union.second.as_ref())
        {
            budget.bytes(
                source
                    .input
                    .capacity()
                    .checked_mul(size_of::<Entry>())
                    .ok_or(Error::ByteLimit)?,
            )?;
            budget.bytes(source.input_bytes)?;
        }
        budget.bytes(
            engine
                .output
                .capacity()
                .checked_mul(size_of::<(Row, i64)>())
                .ok_or(Error::ByteLimit)?,
        )?;
        budget.bytes(
            changes
                .capacity()
                .checked_mul(size_of::<(Row, i64)>())
                .ok_or(Error::ByteLimit)?,
        )?;
        if let Some(changes) = second {
            budget.bytes(
                changes
                    .capacity()
                    .checked_mul(size_of::<(Row, i64)>())
                    .ok_or(Error::ByteLimit)?,
            )?;
        }
        budget.bytes(engine.plan_bytes)?;
        budget.bytes(engine.input_bytes)?;
        budget.bytes(engine.result_bytes)?;
        budget.bytes(engine.output_bytes)?;
        let output_drop_work = engine
            .output
            .capacity()
            .checked_mul(size_of::<(Row, i64)>())
            .and_then(|bytes| bytes.checked_add(engine.output_bytes))
            .and_then(|bytes| bytes.checked_add(engine.output.len()))
            .ok_or(Error::WorkLimit)?;
        budget.work(output_drop_work)?;
        for batch in [Some(changes), second].into_iter().flatten() {
            for (row, _) in batch {
                budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                budget.bytes(row.allocated_bytes().ok_or(Error::ByteLimit)?)?;
            }
        }
        Ok(budget)
    }

    fn bytes(&mut self, bytes: usize) -> Result<(), Error> {
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(bytes)
            .ok_or(Error::ByteLimit)?;
        Ok(())
    }

    fn work(&mut self, work: usize) -> Result<(), Error> {
        self.remaining_work = self
            .remaining_work
            .checked_sub(work)
            .ok_or(Error::WorkLimit)?;
        Ok(())
    }

    #[allow(clippy::ptr_arg)]
    fn input_batch(&mut self, batch: &Vec<(Row, i64)>) -> Result<(), Error> {
        self.bytes(
            batch
                .capacity()
                .checked_mul(size_of::<(Row, i64)>())
                .ok_or(Error::ByteLimit)?,
        )?;
        for (row, _) in batch {
            self.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
            self.bytes(row.allocated_bytes().ok_or(Error::ByteLimit)?)?;
        }
        Ok(())
    }

    fn copy_row(&mut self, row: &Row) -> Result<Row, Error> {
        self.work(row.values().len())?;
        let bytes = row.allocated_bytes().ok_or(Error::ByteLimit)?;
        self.work(bytes.checked_mul(2).ok_or(Error::WorkLimit)?)?;
        self.bytes(bytes)?;
        let copied = row.try_clone().map_err(|_| Error::Allocation)?;
        let actual = copied.allocated_bytes().ok_or(Error::ByteLimit)?;
        observe!(copied_bytes, actual);
        let extra = actual.saturating_sub(bytes);
        self.work(extra.checked_mul(2).ok_or(Error::WorkLimit)?)?;
        self.bytes(extra)?;
        Ok(copied)
    }

    fn access(&mut self, entries: &[Entry], changes: &[Change]) -> Result<(), Error> {
        for change in changes {
            self.work(
                change
                    .row
                    .values()
                    .len()
                    .checked_add(1)
                    .ok_or(Error::WorkLimit)?,
            )?;
        }
        let max_row = changes.iter().try_fold(size_of::<Entry>(), |max, change| {
            let (allocated, numeric_count) = change
                .row
                .allocated_bytes_and_numeric_count()
                .ok_or(Error::ByteLimit)?;
            let bytes = allocated
                .checked_add(size_of::<Entry>())
                .and_then(|n| {
                    n.checked_add(rock_core::numeric_comparison_work_for_count(numeric_count)?)
                })
                .ok_or(Error::WorkLimit)?;
            Ok::<_, Error>(max.max(bytes))
        })?;
        let visits = entries
            .len()
            .checked_add(changes.len())
            .and_then(|n| n.checked_mul(changes.len()))
            .and_then(|n| n.checked_mul(max_row))
            .and_then(|n| n.checked_mul(8))
            .ok_or(Error::WorkLimit)?;
        self.work(visits)
    }

    fn reserve<T>(&mut self, vector: &mut Vec<T>, additional: usize) -> Result<(), Error> {
        let target = vector
            .len()
            .checked_add(additional)
            .ok_or(Error::ByteLimit)?;
        if target <= vector.capacity() {
            return Ok(());
        }
        // The previous backing is already charged. A reallocation may retain it
        // while allocating the entire new backing, not just the added elements.
        let requested = target.checked_mul(size_of::<T>()).ok_or(Error::ByteLimit)?;
        self.work(requested.checked_mul(2).ok_or(Error::WorkLimit)?)?;
        self.bytes(requested)?;
        observe!(possible_move_bytes, vector.len() * size_of::<T>());
        vector
            .try_reserve_exact(additional)
            .map_err(|_| Error::Allocation)?;
        let extra = vector
            .capacity()
            .saturating_sub(target)
            .checked_mul(size_of::<T>())
            .ok_or(Error::ByteLimit)?;
        self.work(extra.checked_mul(2).ok_or(Error::WorkLimit)?)?;
        self.bytes(extra)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_key(id: u64) -> Schema {
        Schema::new(vec![rock_core::Field {
            id: FieldId(id),
            name: "key".into(),
            data_type: rock_core::LogicalType::BinaryUtf8V1,
            nullable: false,
        }])
        .unwrap()
    }

    fn text_input(n: usize, weight: i64) -> Vec<(Row, i64)> {
        vec![(
            Row::new(&text_key(1), vec![Value::Text("a".repeat(n))]).unwrap(),
            weight,
        )]
    }

    #[test]
    fn child_and_peer_are_admitted_before_source_validation_copies() {
        let child = Plan::count(
            Plan::source(RelationId(1), text_key(1)),
            vec![FieldId(1)],
            None,
            FieldId(3),
            "n".repeat(64 * 1024),
        )
        .unwrap();
        let plan = Plan::inner_join(
            child,
            Plan::source(RelationId(2), text_key(2)),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap();
        let mut engine = JoinEngine::new(
            &plan,
            Limits {
                input_rows: 2,
                state_rows: 16,
                output_rows: 4,
                bytes: 224 * 1024,
                work: 100_000_000,
            },
        )
        .unwrap();
        let large = text_input(40 * 1024, 1);
        let peer = text_input(40 * 1024, 1);
        w1_observe::reset();
        assert_eq!(
            engine.apply_sources(Epoch(0), &[(RelationId(1), &large), (RelationId(2), &peer)]),
            Err(Error::ByteLimit)
        );
        assert_eq!(w1_observe::snapshot().copied_bytes, 0);
        assert_eq!(engine.epoch(), Epoch(0));
        assert!(engine.output().is_empty());
        let expected = Row::new(
            plan.schema(),
            vec![
                Value::Text("a".into()),
                Value::BigInt(1),
                Value::Text("a".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            engine
                .apply_sources(
                    Epoch(0),
                    &[
                        (RelationId(1), &text_input(1, 1)),
                        (RelationId(2), &text_input(1, 1))
                    ]
                )
                .unwrap(),
            &[(expected, 1)]
        );
    }

    fn check_reducer_reservation(join: bool) {
        let left = Plan::source(RelationId(1), text_key(1));
        let input = if join {
            Plan::inner_join(
                left,
                Plan::source(RelationId(2), text_key(2)),
                vec![(FieldId(1), FieldId(2))],
            )
            .unwrap()
        } else {
            Plan::union_all(left.clone(), left).unwrap()
        };
        let plan = Plan::count(input, vec![], None, FieldId(3), "n".repeat(256 * 1024)).unwrap();
        let limits = Limits {
            input_rows: 4,
            state_rows: 16,
            output_rows: 4,
            bytes: 384 * 1024,
            work: 100_000_000,
        };
        let seed = text_input(1, 1);
        let large = text_input(80 * 1024, 1);
        let drain = text_input(1, -1);
        let count = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
        // The reducer plan and input fit, but the first owned copy would exceed 384 KiB.
        if join {
            let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
            engine.apply(Epoch(0), &seed, &seed).unwrap();
            let before = engine.output().to_vec();
            w1_observe::reset();
            assert_eq!(
                engine.apply(Epoch(1), &large, &vec![]),
                Err(Error::ByteLimit)
            );
            assert_eq!(w1_observe::snapshot().copied_bytes, 0);
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), before);
            assert_eq!(
                engine.apply(Epoch(1), &drain, &drain).unwrap(),
                &[(count(1), -1), (count(0), 1)]
            );
        } else {
            let mut engine = UnionCountEngine::new(&plan, limits).unwrap();
            engine
                .apply_sources(Epoch(0), &[(RelationId(1), &seed)])
                .unwrap();
            let before = engine.output().to_vec();
            w1_observe::reset();
            assert_eq!(
                engine.apply_sources(Epoch(1), &[(RelationId(1), &large)]),
                Err(Error::ByteLimit)
            );
            assert_eq!(w1_observe::snapshot().copied_bytes, 0);
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), before);
            assert_eq!(
                engine
                    .apply_sources(Epoch(1), &[(RelationId(1), &drain)])
                    .unwrap(),
                &[(count(2), -1), (count(0), 1)]
            );
        }
    }

    #[test]
    fn union_retained_reducer_before_copy() {
        check_reducer_reservation(false);
    }

    #[test]
    fn join_retained_reducer_before_copy() {
        check_reducer_reservation(true);
    }

    #[test]
    fn numeric_observation_comparison_is_precharged() {
        use rock_core::{Field, LogicalType, NumericInteger, scaled_numeric::ScaledNumeric};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let row = |n, scale| {
            Row::new(
                &schema,
                vec![Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(n), scale).unwrap(),
                )],
            )
            .unwrap()
        };
        let (a, b) = (row(10, 1), row(100, 2));
        assert_eq!(a, b);
        let mut short = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: 3,
        };
        assert_eq!(
            same_observation(Some(&a), Some(&b), &mut short),
            Err(Error::WorkLimit)
        );
        let mut enough = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };
        assert_eq!(same_observation(Some(&a), Some(&b), &mut enough), Ok(false));
    }

    #[test]
    fn numeric_result_bytes_count_scale_distinct_rows_separately() {
        use rock_core::{Field, LogicalType, NumericInteger, scaled_numeric::ScaledNumeric};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let row = |coefficient, scale| {
            Row::new(
                &schema,
                vec![Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
                )],
            )
            .unwrap()
        };
        let first = row(10, 1);
        let second = row(100, 2);
        assert_eq!(first, second);
        let entries = vec![Entry {
            row: first.clone(),
            count: 1,
        }];
        let changes = [Change {
            row: second.clone(),
            weight: 1,
        }];
        let current_bytes = first.allocated_bytes().unwrap();
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };

        assert_eq!(
            resulting_bytes(&entries, current_bytes, &changes, true, &mut budget).unwrap(),
            current_bytes + second.allocated_bytes().unwrap()
        );
        assert_eq!(
            resulting_bytes(&entries, current_bytes, &changes, false, &mut budget).unwrap(),
            current_bytes
        );
    }

    #[test]
    fn wide_value_and_row_copy_admit_backing_before_clone() {
        use rock_core::{Field, LogicalType, scaled_numeric::ScaledNumeric};
        let mut limbs = vec![0; 112];
        limbs[0] = 1;
        limbs[111] = 1;
        let value = Value::Numeric(ScaledNumeric::try_from_limbs(&limbs, false, 999).unwrap());
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let row = Row::new(&schema, vec![value.try_clone().unwrap()]).unwrap();
        let value_bytes = value.allocated_bytes().unwrap();
        let row_bytes = row.allocated_bytes().unwrap();
        let mut limited = Budget {
            remaining_bytes: value_bytes - 1,
            remaining_work: usize::MAX,
        };
        assert_eq!(clone_value(&value, &mut limited), Err(Error::ByteLimit));
        let mut limited = Budget {
            remaining_bytes: row_bytes - 1,
            remaining_work: usize::MAX,
        };
        assert_eq!(limited.copy_row(&row), Err(Error::ByteLimit));
        let mut sufficient = Budget {
            remaining_bytes: value_bytes + row_bytes + 8192,
            remaining_work: usize::MAX,
        };
        assert_eq!(clone_value(&value, &mut sufficient).unwrap(), value);
        assert_eq!(sufficient.copy_row(&row).unwrap(), row);
    }

    #[test]
    fn representation_consolidation_requires_tie_break_work() {
        use rock_core::{Field, LogicalType, NumericInteger, scaled_numeric::ScaledNumeric};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "a".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let row = Row::new(
            &schema,
            vec![Value::Numeric(
                ScaledNumeric::new(NumericInteger::from(1), 0).unwrap(),
            )],
        )
        .unwrap();
        let changes = vec![Change { row, weight: 1 }];
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };
        consolidate(&mut changes.clone(), &mut budget).unwrap();
        let ordinary = usize::MAX - budget.remaining_work;
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: ordinary,
        };
        assert_eq!(
            consolidate_with_representation(&mut changes.clone(), &mut budget, true),
            Err(Error::WorkLimit)
        );
    }

    #[test]
    fn vector_growth_is_admitted_before_allocation() {
        for byte_limited in [true, false] {
            let mut data = Vec::with_capacity(4);
            let original_capacity = data.capacity();
            data.resize(original_capacity, 0u8);
            let target = original_capacity + 5;
            let mut budget = Budget {
                remaining_bytes: if byte_limited { target - 1 } else { target },
                remaining_work: if byte_limited {
                    usize::MAX
                } else {
                    2 * target - 1
                },
            };
            let error = if byte_limited {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(budget.reserve(&mut data, 5), Err(error));
            assert_eq!(data.capacity(), original_capacity);
            assert_eq!(data.len(), original_capacity);
        }
        let mut data = Vec::with_capacity(4);
        let original_capacity = data.capacity();
        data.resize(original_capacity, 0u8);
        let target = original_capacity + 5;
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };
        assert_eq!(budget.reserve(&mut data, 5), Ok(()));
        assert!(data.capacity() >= target);
        assert_eq!(data.len(), original_capacity);
    }

    #[test]
    fn existing_vector_capacity_is_not_charged_twice() {
        let mut data = Vec::with_capacity(4);
        data.push(7u8);
        let available = data.capacity() - data.len();
        let mut budget = Budget {
            remaining_bytes: 0,
            remaining_work: 0,
        };
        assert_eq!(budget.reserve(&mut data, available), Ok(()));
        assert_eq!(budget.reserve(&mut data, usize::MAX), Err(Error::ByteLimit));
        assert_eq!(data, [7]);
    }

    #[test]
    fn dropping_previous_output_is_precharged_and_retryable() {
        use rock_core::{Field, LogicalType};

        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let plan = Plan::source(RelationId(1), schema.clone());
        let limits = Limits {
            input_rows: 4,
            state_rows: 4,
            output_rows: 4,
            bytes: 10_000,
            work: 100_000,
        };
        let row = Row::new(&schema, vec![Value::BigInt(2)]).unwrap();
        let mut engine = Engine::new(&plan, limits).unwrap();
        assert_eq!(
            engine
                .apply(Epoch(0), RelationId(1), &vec![(row, 1)])
                .unwrap()
                .len(),
            1
        );
        engine.limits.work = 1;
        assert_eq!(
            engine.apply(Epoch(1), RelationId(1), &vec![]),
            Err(Error::WorkLimit)
        );
        assert_eq!(engine.epoch(), Epoch(1));
        assert_eq!(engine.output.len(), 1);
        engine.limits.work = limits.work;
        assert!(
            engine
                .apply(Epoch(1), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn zero_column_changes_charge_entry_shifts() {
        let schema = Schema::new(vec![]).unwrap();
        let row = Row::new(&schema, vec![]).unwrap();
        let entries = vec![Entry {
            row: row.clone(),
            count: 1,
        }];
        let changes = vec![Change { row, weight: -1 }];
        let work = 16 * size_of::<Entry>() + 1;
        let mut short = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: work - 1,
        };
        assert_eq!(short.access(&entries, &changes), Err(Error::WorkLimit));
        let mut exact = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: work,
        };
        assert_eq!(exact.access(&entries, &changes), Ok(()));
    }
}

#[cfg(test)]
mod union_work_tests {
    use super::*;
    use rock_core::Field;
    #[test]
    #[ignore = "known stronger locality experiment; sorted-vector admission charges unrelated rows"]
    fn fixed_delta_work_with_unrelated_and_excluded_source_rows() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let row = |v| Row::new(&schema, vec![Value::BigInt(v)]).unwrap();
        let limits = Limits {
            input_rows: 4,
            state_rows: 256,
            output_rows: 4,
            bytes: 16_000_000,
            work: 100_000_000,
        };
        let mut measurements = Vec::new();
        for excluded in [true, false] {
            let source = Plan::source(RelationId(1), schema.clone());
            let left = if excluded {
                Plan::filter(
                    source,
                    Expr::Literal {
                        value: Value::Boolean(false),
                        data_type: LogicalType::Boolean,
                    },
                )
                .unwrap()
            } else {
                source
            };
            let plan = Plan::union_all(left, Plan::source(RelationId(2), schema.clone())).unwrap();
            let mut costs = Vec::new();
            for n in [1, 10, 100] {
                let mut e = Engine::new(&plan, limits).unwrap();
                let empty = vec![];
                for i in 0..n {
                    let r = vec![(row(i), 1)];
                    e.apply_sources(
                        Epoch(i as u64),
                        &[(RelationId(1), &r), (RelationId(2), &empty)],
                    )
                    .unwrap();
                }
                let target = row(1000);
                let one = vec![(target.clone(), 1)];
                assert_eq!(
                    e.apply_sources(
                        Epoch(n as u64),
                        &[(RelationId(1), &empty), (RelationId(2), &one)]
                    )
                    .unwrap(),
                    &[(target.clone(), 1)]
                );
                let mut cycles = Vec::new();
                for i in 0..6 {
                    let weight = if i % 2 == 0 { 1 } else { -1 };
                    let delta = vec![(target.clone(), weight)];
                    assert_eq!(
                        e.apply_sources(
                            Epoch((n + i + 1) as u64),
                            &[(RelationId(1), &empty), (RelationId(2), &delta)]
                        )
                        .unwrap(),
                        &[(target.clone(), weight)]
                    );
                    cycles.push(e.last_work);
                }
                costs.push(cycles);
            }
            measurements.push(costs);
        }
        assert_eq!(measurements[0][0], measurements[0][1], "excluded 1 vs 10");
        assert_eq!(measurements[0][0], measurements[0][2], "excluded 1 vs 100");
        assert_eq!(
            measurements[1][0], measurements[1][1],
            "unrelated 1 vs 10: {:?}",
            measurements[1]
        );
        assert_eq!(measurements[1][0], measurements[1][2], "unrelated 1 vs 100");
    }

    #[test]
    fn sorted_vector_union_work_and_actual_shift_scope() {
        use std::collections::BTreeMap;
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let row = |v| Row::new(&schema, vec![Value::BigInt(v)]).unwrap();
        let plan = Plan::union_all(
            Plan::source(RelationId(1), schema.clone()),
            Plan::source(RelationId(2), schema.clone()),
        )
        .unwrap();
        let limits = Limits {
            input_rows: 4,
            state_rows: 256,
            output_rows: 4,
            bytes: 16_000_000,
            work: 100_000_000,
        };
        let empty = vec![];
        let mut charged = Vec::new();
        let mut moved = Vec::new();
        for n in [1, 10, 100] {
            let mut e = Engine::new(&plan, limits).unwrap();
            assert!(e.output.is_empty());
            let mut actual = BTreeMap::<Row, i64>::new();
            let mut expected = BTreeMap::new();
            for i in 0..n {
                let changes = vec![(row(i), 1)];
                for (r, w) in e
                    .apply_sources(
                        Epoch(i as u64),
                        &[(RelationId(1), &changes), (RelationId(2), &empty)],
                    )
                    .unwrap()
                {
                    *actual.entry(r.clone()).or_default() += w;
                }
                expected.insert(row(i), 1);
            }
            let target = row(1000);
            let one = vec![(target.clone(), 1)];
            for (r, w) in e
                .apply_sources(
                    Epoch(n as u64),
                    &[(RelationId(1), &empty), (RelationId(2), &one)],
                )
                .unwrap()
            {
                *actual.entry(r.clone()).or_default() += w;
            }
            expected.insert(target.clone(), 1);
            assert_eq!(actual, expected);
            LINEAR_MOVED_BYTES.with(|v| v.set(0));
            let delta = e
                .apply_sources(
                    Epoch((n + 1) as u64),
                    &[(RelationId(1), &empty), (RelationId(2), &one)],
                )
                .unwrap();
            assert_eq!(delta, &[(target.clone(), 1)]);
            for (r, w) in delta {
                *actual.entry(r.clone()).or_default() += w;
            }
            *expected.get_mut(&target).unwrap() += 1;
            assert_eq!(actual, expected);
            charged.push(e.last_work);
            assert_eq!(LINEAR_MOVED_BYTES.with(|v| v.get()), 0);
            let front = row(-1);
            let insert = vec![(front.clone(), 1)];
            LINEAR_MOVED_BYTES.with(|v| v.set(0));
            assert_eq!(
                e.apply_sources(
                    Epoch((n + 2) as u64),
                    &[(RelationId(1), &empty), (RelationId(2), &insert)]
                )
                .unwrap(),
                &[(front.clone(), 1)]
            );
            let insertion = LINEAR_MOVED_BYTES.with(|v| v.get());
            assert_eq!(insertion, (n as usize + 2) * size_of::<Entry>());
            let delete = vec![(front.clone(), -1)];
            LINEAR_MOVED_BYTES.with(|v| v.set(0));
            assert_eq!(
                e.apply_sources(
                    Epoch((n + 3) as u64),
                    &[(RelationId(1), &empty), (RelationId(2), &delete)]
                )
                .unwrap(),
                &[(front, -1)]
            );
            let deletion = LINEAR_MOVED_BYTES.with(|v| v.get());
            assert_eq!(deletion, insertion);
            moved.push(insertion);
        }
        eprintln!(
            "fixed-update charged work={charged:?}; front insertion/deletion moved Entry bytes={moved:?}"
        );
        assert!(charged[0] < charged[1] && charged[1] < charged[2]);
        assert!(moved[0] < moved[1] && moved[1] < moved[2]);
    }

    type Snapshot = [Vec<(Row, i64)>; 4];

    fn snapshot(e: &Engine<'_>) -> Snapshot {
        let rows = |v: &[Entry]| v.iter().map(|e| (e.row.clone(), e.count)).collect();
        [
            rows(&e.input),
            e.union
                .as_ref()
                .and_then(|u| u.second.as_ref())
                .map_or_else(Vec::new, |s| rows(&s.input)),
            rows(&e.result),
            e.output.clone(),
        ]
    }
    #[test]
    fn late_byte_and_work_rejection_preserve_complete_union_epoch() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let row = |v| Row::new(&schema, vec![Value::BigInt(v)]).unwrap();
        let plan = Plan::union_all(
            Plan::source(RelationId(1), schema.clone()),
            Plan::source(RelationId(2), schema.clone()),
        )
        .unwrap();
        let limits = Limits {
            input_rows: 4,
            state_rows: 32,
            output_rows: 4,
            bytes: 4_000_000,
            work: 100_000_000,
        };
        let a = row(1);
        let b = row(2);
        let left = vec![(a.clone(), 1)];
        let right = vec![(b.clone(), 1)];
        let seed = |e: &mut Engine<'_>| {
            e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &right)])
                .unwrap();
        };
        let mut calibration = Engine::new(&plan, limits).unwrap();
        seed(&mut calibration);
        calibration
            .apply_sources(Epoch(1), &[(RelationId(1), &left), (RelationId(2), &right)])
            .unwrap();
        let required = (calibration.last_bytes, calibration.last_work);
        for bytes in [true, false] {
            let mut e = Engine::new(&plan, limits).unwrap();
            seed(&mut e);
            let before = snapshot(&e);
            if bytes {
                e.limits.bytes = required.0 - 1;
            } else {
                e.limits.work = required.1 - 1;
            }
            LINEAR_MOVED_BYTES.with(|n| n.set(0));
            let err = if bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(
                e.apply_sources(Epoch(1), &[(RelationId(1), &left), (RelationId(2), &right)]),
                Err(err)
            );
            assert_eq!(e.epoch, Epoch(1));
            assert_eq!(snapshot(&e), before);
            assert_eq!(LINEAR_MOVED_BYTES.with(|n| n.get()), 0);
            e.limits = limits;
            assert_eq!(
                e.apply_sources(Epoch(1), &[(RelationId(1), &left), (RelationId(2), &right)])
                    .unwrap(),
                &[(a.clone(), 1), (b.clone(), 1)]
            );
        }
    }

    #[test]
    fn late_state_and_output_rejections_preserve_complete_union_epoch() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let row = |v| Row::new(&schema, vec![Value::BigInt(v)]).unwrap();
        let plan = Plan::union_all(
            Plan::source(RelationId(1), schema.clone()),
            Plan::source(RelationId(2), schema.clone()),
        )
        .unwrap();
        for state in [true, false] {
            let mut limits = Limits {
                input_rows: 4,
                state_rows: 32,
                output_rows: 4,
                bytes: 4_000_000,
                work: 100_000_000,
            };
            if state {
                limits.state_rows = 3
            } else {
                limits.output_rows = 1
            }
            let mut e = Engine::new(&plan, limits).unwrap();
            let a = row(1);
            let b = row(2);
            let one = vec![(a.clone(), 1)];
            let empty = vec![];
            if state {
                e.apply_sources(Epoch(0), &[(RelationId(1), &one), (RelationId(2), &one)])
                    .unwrap();
            } else {
                e.apply_sources(Epoch(0), &[(RelationId(1), &one), (RelationId(2), &empty)])
                    .unwrap();
            }
            let before = snapshot(&e);
            let replace = vec![(a.clone(), -1), (b.clone(), 1)];
            let second = if state { &empty } else { &vec![(b, 1)] };
            let first = if state {
                &replace
            } else {
                &vec![(a.clone(), -1)]
            };
            assert_eq!(
                e.apply_sources(Epoch(1), &[(RelationId(1), first), (RelationId(2), second)]),
                Err(if state {
                    Error::StateLimit
                } else {
                    Error::OutputLimit
                })
            );
            assert_eq!(e.epoch, Epoch(1));
            assert_eq!(snapshot(&e), before);
            let remove = vec![(a.clone(), -1)];
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &remove), (RelationId(2), &empty)]
                )
                .unwrap(),
                &[(a, -1)]
            );
        }
    }
}
