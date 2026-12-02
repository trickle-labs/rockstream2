//! Bounded in-memory incremental evaluation for the current linear plan slice.

// The W1 regression observes existing operations without instrumenting production builds.
macro_rules! observe {
    ($counter:ident, $n:expr) => {
        #[cfg(any(test, rockstream_w1_ladder))]
        crate::w1_observe::record(|counts| counts.$counter += $n);
    };
}

#[cfg(any(test, rockstream_w1_ladder))]
#[doc(hidden)]
pub mod w1_observe;

mod avg;
mod avg_decimal;
mod count;
mod join;
mod join_count;
mod sum;
pub use avg::{AvgChanges, AvgEngine, AvgRow, AvgRowRef};
pub use count::CountEngine;
pub use join::JoinEngine;
pub use join_count::JoinCountEngine;
pub use sum::SumEngine;

use rock_algebra::{Expr, Node, Plan};
use rock_core::{Epoch, FieldId, LogicalType, RelationId, Row, RowError, Schema, Value};
use std::mem::size_of;

const MAX_DEPTH: usize = 128;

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

/// The output borrows the executor. A caller clone owns its own backing.
pub struct Engine<'a> {
    plan: &'a Plan,
    source: RelationId,
    source_schema: &'a Schema,
    source_has_numeric: bool,
    result_has_numeric: bool,
    plan_bytes: usize,
    limits: Limits,
    epoch: Epoch,
    input: Vec<Entry>,
    input_bytes: usize,
    result: Vec<Entry>,
    result_bytes: usize,
    output: Vec<(Row, i64)>,
    output_bytes: usize,
}

impl<'a> Engine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        let mut source_plan = plan;
        let mut plan_budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let mut depth = 0usize;
        loop {
            if depth >= MAX_DEPTH {
                return Err(Error::WorkLimit);
            }
            depth += 1;
            plan_budget.work(
                source_plan
                    .schema()
                    .fields()
                    .len()
                    .checked_add(1)
                    .ok_or(Error::WorkLimit)?,
            )?;
            plan_budget.bytes(size_of::<Plan>())?;
            plan_budget.bytes(
                source_plan
                    .schema()
                    .allocated_bytes()
                    .ok_or(Error::ByteLimit)?,
            )?;
            match source_plan.node() {
                Node::Source(source) => {
                    plan_budget.work(source_plan.schema().fields().len())?;
                    let source_has_numeric = source_plan
                        .schema()
                        .fields()
                        .iter()
                        .any(|field| field.data_type == LogicalType::Numeric);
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
                    let container_bytes = slots
                        .checked_mul(size_of::<Entry>())
                        .and_then(|bytes| bytes.checked_mul(2))
                        .ok_or(Error::ByteLimit)?;
                    let plan_bytes = limits.bytes - plan_budget.remaining_bytes;
                    if container_bytes > plan_budget.remaining_bytes {
                        return Err(Error::ByteLimit);
                    }
                    let mut input = Vec::new();
                    let mut result = Vec::new();
                    input
                        .try_reserve_exact(slots)
                        .map_err(|_| Error::Allocation)?;
                    result
                        .try_reserve_exact(slots)
                        .map_err(|_| Error::Allocation)?;
                    let allocated = input
                        .capacity()
                        .checked_add(result.capacity())
                        .and_then(|count| count.checked_mul(size_of::<Entry>()))
                        .ok_or(Error::ByteLimit)?;
                    if allocated > plan_budget.remaining_bytes {
                        return Err(Error::ByteLimit);
                    }
                    return Ok(Self {
                        plan,
                        source: *source,
                        source_schema: source_plan.schema(),
                        source_has_numeric,
                        result_has_numeric,
                        plan_bytes,
                        limits,
                        epoch: Epoch(0),
                        input,
                        input_bytes: 0,
                        result,
                        result_bytes: 0,
                        output: Vec::new(),
                        output_bytes: 0,
                    });
                }
                Node::InnerJoin { .. }
                | Node::UnionAll { .. }
                | Node::Count { .. }
                | Node::SumBigInt { .. }
                | Node::SumDecimal { .. }
                | Node::CountSumDecimal { .. }
                | Node::AvgBigInt { .. }
                | Node::AvgDecimal { .. } => {
                    return Err(Error::UnsupportedPlan);
                }
                Node::Filter { input, predicate } => {
                    inspect_expr(predicate, &mut plan_budget, 0)?;
                    source_plan = input;
                }
                Node::Project { input, expressions } => {
                    plan_budget.work(expressions.len())?;
                    plan_budget.bytes(
                        expressions
                            .capacity()
                            .checked_mul(size_of::<rock_algebra::Projection>())
                            .ok_or(Error::ByteLimit)?,
                    )?;
                    for projection in expressions {
                        plan_budget.bytes(projection.name.capacity())?;
                        inspect_expr(&projection.expr, &mut plan_budget, 0)?;
                    }
                    source_plan = input;
                }
            }
        }
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// Complete one source epoch. Rejection leaves input, result and epoch unchanged.
    /// The full input Vec capacity is admitted, and the engine retains no input borrow.
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        if source != self.source {
            return Err(Error::WrongSource);
        }
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let next = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        if changes.len() > self.limits.input_rows {
            return Err(Error::InputLimit);
        }

        let mut budget = Budget::new(self, changes)?;
        let mut input_changes = Vec::new();
        budget.reserve(&mut input_changes, changes.len())?;
        for (row, weight) in changes {
            budget.work(self.source_schema.fields().len().saturating_add(1))?;
            row.validate(self.source_schema)
                .map_err(Error::InvalidRow)?;
            if *weight != 0 {
                input_changes.push(Change {
                    row: budget.copy_row(row)?,
                    weight: i128::from(*weight),
                });
            }
        }
        if self.source_has_numeric {
            input_changes =
                prepare_numeric_changes(input_changes, &self.input, Some(self.plan), &mut budget)?;
        } else {
            consolidate(&mut input_changes, &mut budget)?;
        }

        budget.access(&self.input, &input_changes)?;
        if !self.source_has_numeric {
            for change in &input_changes {
                budget.work(1)?;
                let existing = lookup(&self.input, &change.row);
                let count = i128::from(existing) + change.weight;
                if count < 0 {
                    return Err(Error::InvalidMultiplicity);
                }
                i64::try_from(count).map_err(|_| Error::Overflow)?;
            }
        }
        let mut result_changes = Vec::new();
        budget.reserve(&mut result_changes, input_changes.len())?;
        for change in &input_changes {
            budget.work(1)?;
            if let Some(row) = transform(self.plan, &change.row, &mut budget)? {
                result_changes.push(Change {
                    row,
                    weight: change.weight,
                });
            }
        }
        if self.result_has_numeric {
            result_changes =
                prepare_numeric_changes(result_changes, &self.result, None, &mut budget)?;
        } else {
            consolidate(&mut result_changes, &mut budget)?;
        }

        budget.access(&self.result, &result_changes)?;
        let mut output = Vec::new();
        if result_changes.len() > self.limits.output_rows {
            return Err(Error::OutputLimit);
        }
        budget.reserve(&mut output, result_changes.len())?;
        for change in &result_changes {
            budget.work(1)?;
            if !self.result_has_numeric {
                let count = i128::from(lookup(&self.result, &change.row)) + change.weight;
                if count < 0 {
                    return Err(Error::InvalidMultiplicity);
                }
                i64::try_from(count).map_err(|_| Error::Overflow)?;
            }
            let weight = i64::try_from(change.weight).map_err(|_| Error::Overflow)?;
            output.push((budget.copy_row(&change.row)?, weight));
        }

        let input_size = resulting_size(&self.input, &input_changes);
        let result_size = resulting_size(&self.result, &result_changes);
        if input_size > self.limits.state_rows || result_size > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let input_bytes =
            resulting_bytes(&self.input, self.input_bytes, &input_changes, &mut budget)?;
        let result_bytes = resulting_bytes(
            &self.result,
            self.result_bytes,
            &result_changes,
            &mut budget,
        )?;
        let output_bytes = output.iter().try_fold(0usize, |bytes, (row, _)| {
            budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
            bytes
                .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
                .ok_or(Error::ByteLimit)
        })?;

        commit(&mut self.input, input_changes);
        commit(&mut self.result, result_changes);
        self.input_bytes = input_bytes;
        self.result_bytes = result_bytes;
        self.output_bytes = output_bytes;
        self.output = output;
        self.epoch = next;
        Ok(&self.output)
    }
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
    entries
        .binary_search_by(|entry| entry.row.cmp(row))
        .ok()
        .map(|index| &entries[index])
}

fn lookup(entries: &[Entry], row: &Row) -> i64 {
    lookup_entry(entries, row).map_or(0, |entry| entry.count)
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

fn prepare_numeric_changes(
    mut changes: Vec<Change>,
    entries: &[Entry],
    source_plan: Option<&Plan>,
    budget: &mut Budget,
) -> Result<Vec<Change>, Error> {
    sort_changes(&mut changes, budget, false)?;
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
    budget.access(entries, &changes)?;
    budget.access(entries, &changes)?;
    let mut first = 0;
    let mut collision = false;
    while first < changes.len() {
        let class = numeric_class(&changes, entries, first)?;
        if class.total < 0 {
            return Err(Error::InvalidMultiplicity);
        }
        i64::try_from(class.total).map_err(|_| Error::Overflow)?;
        collision |= class.total > 0 && class.mixed && source_plan.is_none();
        first = class.end;
    }
    if collision {
        return Err(Error::RepresentationCollision);
    }

    let mut prepared = Vec::new();
    budget.reserve(&mut prepared, changes.len())?;
    let mut first = 0;
    while first < changes.len() {
        let class = numeric_class(&changes, entries, first)?;
        if class.total > 0
            && class.mixed
            && let Some(plan) = source_plan
        {
            let representative = class
                .representative
                .expect("mixed class has a representative");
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

fn resulting_size(entries: &[Entry], changes: &[Change]) -> usize {
    let mut size = entries.len();
    for change in changes {
        let old = lookup(entries, &change.row);
        let new = i128::from(old) + change.weight;
        if old == 0 && new != 0 {
            size += 1;
        } else if old != 0 && new == 0 {
            size -= 1;
        }
    }
    size
}

fn resulting_bytes(
    entries: &[Entry],
    bytes: usize,
    changes: &[Change],
    budget: &mut Budget,
) -> Result<usize, Error> {
    let mut total = bytes;
    for change in changes {
        match entries.binary_search_by(|entry| entry.row.cmp(&change.row)) {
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

fn commit(entries: &mut Vec<Entry>, changes: Vec<Change>) {
    // All arithmetic, capacity and row validation has completed.
    for change in changes {
        match entries.binary_search_by(|entry| entry.row.cmp(&change.row)) {
            Ok(index) => {
                let count = i128::from(entries[index].count) + change.weight;
                if count == 0 {
                    entries.remove(index);
                } else {
                    entries[index].count = i64::try_from(count).expect("prepared count");
                }
            }
            Err(index) => {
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
    fn new(engine: &Engine<'_>, changes: &Vec<(Row, i64)>) -> Result<Self, Error> {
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
        for (row, _) in changes {
            budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
            budget.bytes(row.allocated_bytes().ok_or(Error::ByteLimit)?)?;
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
