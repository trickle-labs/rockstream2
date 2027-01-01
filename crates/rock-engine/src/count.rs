//! Direct-source COUNT over complete single-source epochs.
use crate::join::{
    Arrangement, Key, Prepared, RESULT_NODE, Stored, charge_probe, charge_result_probe_at_rows,
    commit, key_accounting, key_bytes, prepare,
};
use crate::wide_sum::Wide;
use crate::{
    AvgRow, Budget, Change, Error, Limits, clone_value, consolidate_with_representation,
    expression, inspect_expr,
};
use arrow_buffer::i256;
use rock_algebra::{AggregateSlot, Expr, Node, Plan};
use rock_core::numeric::checked_weighted_sum;
use rock_core::scaled_numeric::ScaledNumeric;
use rock_core::{Epoch, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::{collections::BTreeMap, mem::size_of};

// Same pinned Rust BTreeMap layout accounting as the direct join arrangement.
const NODE_FIXED: usize = 15 * size_of::<usize>();
const GROUP_NODE: usize = 2 * (NODE_FIXED + 11 * size_of::<(Key, Group)>());
const PROBE_STEPS: usize = 32 * usize::BITS as usize;
// The checked i128 support proof below assumes at most 64-bit row counts.
const _: () = assert!(usize::BITS <= 64);

type AggregateOutput = (Option<i64>, Value);

#[derive(Clone, Copy)]
struct WideGroup {
    support: i256,
    sum: Wide,
    charge: usize,
}
struct WideChange {
    key: Key,
    old: bool,
    support: i256,
    sum: Wide,
    charge: usize,
}

struct SlotGroup {
    total: i256,
    counts: [i256; 3],
    sums: [Wide; 3],
    extra: Vec<(i256, Wide)>,
    charge: usize,
}
struct SlotChange {
    key: Key,
    old: SlotGroup,
    new: SlotGroup,
    old_extra_bytes: usize,
}

struct CompactSlotGroup {
    total: i128,
    counts: [i128; 3],
    sums: [i256; 3],
    extra: Vec<(i128, i256)>,
    charge: usize,
}
struct CompactSlotChange {
    key: Key,
    old_present: bool,
    new: CompactSlotGroup,
}

struct Group {
    total: i256,
    count: i128,
    sum: i256,
    charge: usize,
}
struct GroupChange {
    key: Key,
    old_total: i256,
    old_count: i128,
    old_sum: i256,
    sum: i256,
    total: i256,
    count: i128,
    charge: usize,
}

pub(super) struct CountEpoch {
    input: Option<Vec<Prepared>>,
    groups: Vec<GroupChange>,
    slot_groups: Vec<SlotChange>,
    compact_slot_groups: Vec<CompactSlotChange>,
    wide_groups: Vec<WideChange>,
    results: Vec<ResultChange>,
    state_rows: usize,
    pub(super) peak_rows: usize,
    state_bytes: usize,
    pub(super) output: Vec<(Row, i64)>,
    output_bytes: usize,
    next: Epoch,
}

struct PreparedOutput {
    output: Vec<(Row, i64)>,
    output_bytes: usize,
    results: Vec<ResultChange>,
    state_rows: usize,
    peak_rows: usize,
    state_bytes: usize,
}

struct ResultChange {
    row: Row,
    old: i64,
    new: i64,
    charge: usize,
}

/// A direct-source COUNT. Initial output is Q(empty); later output is one epoch's delta.
pub struct CountEngine<'a> {
    plan: &'a Plan,
    output_plan: Option<&'a Plan>,
    projection: Vec<usize>,
    collapsing: bool,
    source: RelationId,
    schema: &'a Schema,
    predicate: Option<&'a Expr>,
    indices: Vec<usize>,
    counted: Option<usize>,
    count_expr: Option<&'a Expr>,
    sum_mode: bool,
    avg_mode: bool,
    joined: bool,
    sum_scale: i16,
    limits: Limits,
    epoch: Epoch,
    input: Arrangement,
    groups: BTreeMap<Key, Group>,
    slot_groups: BTreeMap<Key, SlotGroup>,
    compact_slot_groups: BTreeMap<Key, CompactSlotGroup>,
    compact_slots: bool,
    wide_groups: BTreeMap<Key, WideGroup>,
    results: BTreeMap<Row, Stored>,
    avg_results: BTreeMap<AvgRow, Stored>,
    state_rows: usize,
    state_bytes: usize,
    pub(super) plan_bytes: usize,
    pub(super) plan_work: usize,
    output: Vec<(Row, i64)>,
    output_bytes: usize,
}

impl<'a> CountEngine<'a> {
    fn retained_output_bytes(&self) -> Result<usize, Error> {
        self.output
            .capacity()
            .checked_mul(size_of::<(Row, i64)>())
            .and_then(|n| n.checked_add(self.output_bytes))
            .ok_or(Error::ByteLimit)
    }

    // INV-07: the reducer remains live while its producer prepares the epoch.
    pub(super) fn retained_bytes(&self) -> Result<usize, Error> {
        self.retained_state_and_output_bytes()?
            .checked_add(self.plan_bytes)
            .ok_or(Error::ByteLimit)
    }

    pub(super) fn retained_state_and_output_bytes(&self) -> Result<usize, Error> {
        self.retained_output_bytes()?
            .checked_add(self.state_bytes)
            .ok_or(Error::ByteLimit)
    }

    pub(super) fn accounted_state(&self) -> (usize, usize) {
        (self.state_rows, self.state_bytes)
    }

    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        if contains_slot_avg(plan) {
            return Err(Error::UnsupportedPlan);
        }
        match plan.node() {
            Node::Count { .. } | Node::OrderedAggregates { .. } => (),
            Node::Project { input, .. }
                if matches!(
                    input.node(),
                    Node::Count { .. } | Node::OrderedAggregates { .. }
                ) => {}
            _ => return Err(Error::UnsupportedPlan),
        }
        Self::new_inner(plan, limits, false)
    }
    pub(super) fn new_inner(
        plan: &'a Plan,
        limits: Limits,
        allow_join: bool,
    ) -> Result<Self, Error> {
        let (count_plan, output_plan) = match plan.node() {
            Node::Project { input, .. } => (input.as_ref(), Some(plan)),
            _ => (plan, None),
        };
        let (input, groups, expr, sum_field) = match count_plan.node() {
            Node::Count {
                input,
                groups,
                expr,
            } => (input, groups, expr.as_ref(), None),
            Node::OrderedAggregates { input, groups, .. } => (input, groups, None, None),
            Node::CountSumDecimal {
                input,
                groups,
                field,
            } if allow_join => (input, groups, None, Some(*field)),
            Node::SumBigInt {
                input,
                groups,
                expr,
            } => (input, groups, Some(expr), None),
            Node::SumDecimal {
                input,
                groups,
                field,
            } => (input, groups, None, Some(*field)),
            Node::AvgBigInt {
                input,
                groups,
                expr,
            } if !allow_join => (input, groups, Some(expr), None),
            Node::AvgDecimal {
                input,
                groups,
                field,
            } => (input, groups, None, Some(*field)),
            _ => return Err(Error::UnsupportedPlan),
        };
        let sum_mode = sum_field.is_some()
            || matches!(
                count_plan.node(),
                Node::SumBigInt { .. } | Node::AvgBigInt { .. }
            );
        let avg_mode = matches!(
            count_plan.node(),
            Node::AvgBigInt { .. } | Node::AvgDecimal { .. }
        ) || contains_slot_avg(count_plan);
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let (source, predicate) = match input.node() {
            Node::Source(source) => (*source, None),
            Node::InnerJoin { .. }
            | Node::Filter { .. }
            | Node::Project { .. }
            | Node::UnionAll { .. }
                if allow_join =>
            {
                (RelationId(0), None)
            }
            Node::Filter {
                input: source,
                predicate,
            } if !allow_join => {
                let Node::Source(id) = source.node() else {
                    return Err(Error::UnsupportedPlan);
                };
                budget.bytes(size_of::<Plan>())?;
                budget.work(
                    source
                        .schema()
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(Error::WorkLimit)?,
                )?;
                budget.bytes(source.schema().allocated_bytes().ok_or(Error::ByteLimit)?)?;
                inspect_expr(predicate, &mut budget, 0)?;
                (*id, Some(predicate))
            }
            _ => return Err(Error::UnsupportedPlan),
        };
        let mut projection = Vec::new();
        let mut collapsing = false;
        if let Some(outer) = output_plan {
            let Node::Project { expressions, .. } = outer.node() else {
                unreachable!()
            };
            budget.bytes(size_of::<Plan>())?;
            budget.work(
                outer
                    .schema()
                    .fields()
                    .len()
                    .checked_add(1)
                    .ok_or(Error::WorkLimit)?,
            )?;
            budget.bytes(outer.schema().allocated_bytes().ok_or(Error::ByteLimit)?)?;
            budget.bytes(
                expressions
                    .capacity()
                    .checked_mul(size_of::<rock_algebra::Projection>())
                    .ok_or(Error::ByteLimit)?,
            )?;
            budget.reserve(&mut projection, expressions.len())?;
            for item in expressions {
                budget.bytes(item.name.capacity())?;
                budget.work(
                    count_plan
                        .schema()
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(Error::WorkLimit)?,
                )?;
                let Expr::Column(id) = item.expr else {
                    return Err(Error::UnsupportedPlan);
                };
                projection.push(field_index(count_plan.schema(), id));
            }
            // Retaining every aggregate output field makes the projection injective.
            for index in 0..count_plan.schema().fields().len() {
                budget.work(projection.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                if !projection.contains(&index) {
                    collapsing = true;
                }
            }
        }
        // Collapsing paired join aggregates remain outside the admitted path.
        if sum_mode
            && !avg_mode
            && collapsing
            && !matches!(
                count_plan.node(),
                Node::SumBigInt { .. } | Node::SumDecimal { .. }
            )
        {
            return Err(Error::UnsupportedPlan);
        }
        let plan = count_plan;
        let compact_slots = if let Node::OrderedAggregates { slots, .. } = plan.node() {
            budget.work(slots.len())?;
            slots
                .iter()
                .any(|slot| matches!(slot, AggregateSlot::CountStar { .. }))
        } else {
            false
        };
        let (counted, count_expr) = match (sum_field, expr) {
            (Some(id), _) => {
                budget.work(input.schema().fields().len())?;
                (Some(field_index(input.schema(), id)), None)
            }
            (None, None) => (None, None),
            (None, Some(Expr::Column(id))) => {
                budget.work(input.schema().fields().len())?;
                (Some(field_index(input.schema(), *id)), None)
            }
            (None, Some(expr)) => {
                inspect_expr(expr, &mut budget, 0)?;
                (None, Some(expr))
            }
        };
        let sum_scale = if let (true, Some(index)) = (sum_mode, counted) {
            match input.schema().fields()[index].data_type {
                rock_core::LogicalType::SmallInt
                | rock_core::LogicalType::Integer
                | rock_core::LogicalType::BigInt => 0,
                rock_core::LogicalType::Decimal(ty) => ty.scale(),
                _ => unreachable!("validated SUM type"),
            }
        } else {
            0
        };
        let mut indices = Vec::new();
        budget.reserve(&mut indices, groups.len())?;
        for id in groups {
            budget.work(input.schema().fields().len())?;
            indices.push(field_index(input.schema(), *id));
        }
        for schema in [plan.schema(), input.schema()] {
            budget.work(
                schema
                    .fields()
                    .len()
                    .checked_add(1)
                    .ok_or(Error::WorkLimit)?,
            )?;
            budget.bytes(schema.allocated_bytes().ok_or(Error::ByteLimit)?)?;
        }
        budget.bytes(size_of::<Plan>().checked_mul(2).ok_or(Error::ByteLimit)?)?;
        budget.bytes(
            groups
                .capacity()
                .checked_mul(size_of::<FieldId>())
                .ok_or(Error::ByteLimit)?,
        )?;
        if let Node::OrderedAggregates { slots, .. } = plan.node() {
            budget.bytes(
                slots
                    .capacity()
                    .checked_mul(size_of::<AggregateSlot>())
                    .ok_or(Error::ByteLimit)?,
            )?;
            budget.work(slots.len())?;
            for slot in slots {
                let name = match slot {
                    AggregateSlot::CountStar { name, .. }
                    | AggregateSlot::Count { name, .. }
                    | AggregateSlot::CountExpr { name, .. }
                    | AggregateSlot::SumInteger { name, .. }
                    | AggregateSlot::SumDecimal { name, .. }
                    | AggregateSlot::AvgDecimal { name, .. }
                    | AggregateSlot::AvgInteger { name, .. } => name,
                };
                budget.bytes(name.capacity())?;
                if let AggregateSlot::CountExpr { expr, .. } = slot {
                    budget.bytes(size_of::<Expr>())?;
                    inspect_expr(expr, &mut budget, 0)?;
                }
                budget.work(
                    input
                        .schema()
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(Error::WorkLimit)?,
                )?;
            }
        }
        let plan_bytes = limits.bytes - budget.remaining_bytes;
        let mut output = Vec::new();
        let mut output_bytes = 0;
        if groups.is_empty() {
            if limits.output_rows == 0 {
                return Err(Error::OutputLimit);
            }
            budget.reserve(&mut output, 1)?;
            let mut values = Vec::new();
            let paired = matches!(plan.node(), Node::CountSumDecimal { .. });
            budget.reserve(&mut values, 1 + usize::from(paired))?;
            if paired {
                values.push(Value::BigInt(0));
            }
            if let Node::OrderedAggregates { slots, .. } = plan.node() {
                // Slot construction, row validation and allocated-byte scanning.
                budget.work(
                    slots
                        .len()
                        .checked_mul(3)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error::WorkLimit)?,
                )?;
                budget.reserve(&mut values, slots.len())?;
                for slot in slots {
                    values.push(match slot {
                        AggregateSlot::CountStar { .. }
                        | AggregateSlot::Count { .. }
                        | AggregateSlot::CountExpr { .. } => Value::BigInt(0),
                        AggregateSlot::SumDecimal { .. }
                        | AggregateSlot::AvgDecimal { .. }
                        | AggregateSlot::AvgInteger { .. }
                        | AggregateSlot::SumInteger { .. } => Value::Null,
                    });
                }
            } else {
                values.push(if sum_mode {
                    Value::Null
                } else {
                    Value::BigInt(0)
                });
            }
            let row = Row::new(plan.schema(), values).expect("validated COUNT schema");
            output_bytes = row.allocated_bytes().ok_or(Error::ByteLimit)?;
            output.push((row, 1));
        }
        if let Some(outer) = output_plan {
            if matches!(plan.node(), Node::OrderedAggregates { .. }) {
                charge_slot_projection_scans(&mut budget, output.len(), projection.len())?;
            }
            (output, output_bytes) = project_output(outer, &projection, output, &mut budget)?;
        }
        let mut results = BTreeMap::new();
        let mut avg_results = BTreeMap::new();
        let mut state_rows = 0;
        let mut state_bytes = 0;
        if collapsing && !output.is_empty() {
            if limits.state_rows == 0 {
                return Err(Error::StateLimit);
            }
            let row = &output[0].0;
            if matches!(plan.node(), Node::OrderedAggregates { .. }) {
                // Result backing scan and copied-row validation/metadata are
                // separate from the charged map probe.
                budget.work(
                    row.values()
                        .len()
                        .checked_mul(3)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error::WorkLimit)?,
                )?;
            }
            charge_projected_result_probe(&mut budget, row, avg_mode, limits.state_rows)?;
            let charge = RESULT_NODE
                .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
                .ok_or(Error::ByteLimit)?;
            budget.bytes(charge)?;
            let key = budget.copy_row(row)?;
            if avg_mode {
                avg_results.insert(AvgRow(key), Stored { count: 1, charge });
            } else {
                results.insert(key, Stored { count: 1, charge });
            }
            state_rows = 1;
            state_bytes = charge;
        }
        let plan_work = limits
            .work
            .checked_sub(budget.remaining_work)
            .ok_or(Error::WorkLimit)?;
        Ok(Self {
            plan,
            output_plan,
            projection,
            collapsing,
            source,
            schema: input.schema(),
            predicate,
            indices,
            counted,
            count_expr,
            sum_mode,
            avg_mode,
            joined: allow_join,
            sum_scale,
            limits,
            epoch: Epoch(0),
            input: Arrangement::new(),
            groups: BTreeMap::new(),
            slot_groups: BTreeMap::new(),
            compact_slot_groups: BTreeMap::new(),
            compact_slots,
            wide_groups: BTreeMap::new(),
            results,
            avg_results,
            state_rows,
            state_bytes,
            plan_bytes,
            plan_work,
            output,
            output_bytes,
        })
    }

    #[cfg(any(test, rockstream_w1_ladder))]
    pub(super) fn test_scan_groups(&self) {
        use crate::w1_observe::{Control, control};
        match control() {
            Control::Indexed | Control::Scan | Control::Copy => (),
            Control::AggregateScan => {
                for key in self
                    .groups
                    .keys()
                    .chain(self.wide_groups.keys())
                    .chain(self.slot_groups.keys())
                    .chain(self.compact_slot_groups.keys())
                {
                    observe!(visits, 1);
                    std::hint::black_box(key);
                }
            }
            Control::AggregateCopy => {
                // Copy every retained W1 group payload so the allocation bound detects a full-map clone.
                let groups: Vec<_> = self
                    .groups
                    .iter()
                    .map(|(key, group)| {
                        (
                            key.clone(),
                            group.total,
                            group.count,
                            group.sum,
                            group.charge,
                        )
                    })
                    .collect();
                let wide: Vec<_> = self.wide_groups.keys().cloned().collect();
                let slots: Vec<_> = self
                    .slot_groups
                    .keys()
                    .chain(self.compact_slot_groups.keys())
                    .cloned()
                    .collect();
                std::hint::black_box((groups, wide, slots));
            }
        }
    }
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }
    /// The initial Q(empty) delta, then the most recently completed epoch delta.
    pub fn output(&self) -> &[(Row, i64)] {
        &self.output
    }

    pub(super) fn result_row_count(&self) -> usize {
        if self.indices.is_empty() {
            1 // Scalar aggregates include Q(empty).
        } else if self.collapsing {
            if self.avg_mode {
                self.avg_results.len()
            } else {
                self.results.len()
            }
        } else if self.compact_slots {
            self.compact_slot_groups.len()
        } else if matches!(self.plan.node(), Node::OrderedAggregates { .. }) {
            self.slot_groups.len()
        } else {
            self.groups.len()
        }
    }

    pub(super) fn result_indexed(&self) -> bool {
        const { assert!(RESULT_NODE >= size_of::<(Row, i64)>()) };
        self.collapsing
    }

    /// Complete current COUNT/SUM result state, independent of the last delta.
    /// AVG uses a distinct representation and has no row view here.
    pub fn current_results(&self) -> Result<Vec<(Row, i64)>, Error> {
        self.current_results_with_budget(&mut self.read_budget(usize::MAX))
    }

    pub(super) fn read_budget(&self, remaining_work: usize) -> Budget {
        Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work.min(remaining_work),
        }
    }

    pub(super) fn current_results_with_budget(
        &self,
        budget: &mut Budget,
    ) -> Result<Vec<(Row, i64)>, Error> {
        if self.avg_mode || matches!(self.plan.node(), Node::OrderedAggregates { .. }) {
            return Err(Error::UnsupportedPlan);
        }
        budget.bytes(self.retained_bytes()?)?;
        let row_count = self.result_row_count();
        if row_count > self.limits.output_rows {
            return Err(Error::OutputLimit);
        }
        let mut rows = Vec::new();
        budget.reserve(&mut rows, row_count)?;
        if self.collapsing {
            for (row, stored) in &self.results {
                observe!(visits, 1);
                charge_result_probe_at_rows(budget, row, self.results.len())?;
                rows.push((budget.copy_row(row)?, stored.count));
            }
            return Ok(rows);
        }

        // INV-01: an empty scalar aggregate has one visible row but no retained group.
        let empty_scalar = self.indices.is_empty() && self.groups.is_empty();
        let mut bytes = 0usize;
        if empty_scalar {
            push_output(
                self.plan.schema(),
                &Key::new(),
                self.output_values(i256::ZERO, 0, i256::ZERO)?,
                1,
                &mut rows,
                &mut bytes,
                budget,
            )?;
        }
        for (key, group) in &self.groups {
            observe!(visits, 1);
            // Current results walk retained groups directly; only map probes need charging.
            charge_group_at_rows(budget, key, self.groups.len())?;
            if !self.indices.is_empty() && group.total == i256::ZERO {
                continue;
            }
            observe!(probes, 1);
            let (count, value) = if let Some(wide) = self.wide_groups.get(key) {
                (None, self.wide_group_value(wide.support, wide.sum, budget)?)
            } else {
                self.output_values(group.total, group.count, group.sum)?
            };
            push_output(
                self.plan.schema(),
                key,
                (count, value),
                1,
                &mut rows,
                &mut bytes,
                budget,
            )?;
            if rows.len() > self.limits.output_rows {
                return Err(Error::OutputLimit);
            }
        }
        if let Some(outer) = self.output_plan {
            rows = project_output(outer, &self.projection, rows, budget)?.0;
            if rows.len() > self.limits.output_rows {
                return Err(Error::OutputLimit);
            }
        }
        Ok(rows)
    }

    /// Rejecting an epoch leaves both arrangements, the output and cut unchanged.
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let next = self.admit_epoch(epoch, source, changes, &mut budget)?;
        let prepared = self.prepare_admitted_epoch(next, changes, &mut budget)?;
        self.commit_epoch(prepared);
        Ok(&self.output)
    }
    pub(super) fn admit_epoch(
        &self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
        budget: &mut Budget,
    ) -> Result<Epoch, Error> {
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
        budget.bytes(self.retained_bytes()?)?;
        budget.input_batch(changes)?;
        Ok(next)
    }

    pub(super) fn prepare_admitted_epoch(
        &self,
        next: Epoch,
        changes: &[(Row, i64)],
        budget: &mut Budget,
    ) -> Result<CountEpoch, Error> {
        budget.work(self.retained_output_bytes()?)?;
        let prepared = prepare(
            changes,
            self.schema,
            &self.indices,
            None,
            &self.input,
            self.state_rows,
            budget,
        )?;
        let mut state_rows = self.state_rows;
        let mut peak_rows = self.state_rows;
        let mut state_bytes = self.state_bytes;
        for item in &prepared {
            let max_rows = state_rows
                .checked_add(usize::from(item.old == 0 && item.new != 0))
                .ok_or(Error::StateLimit)?;
            charge_probe(budget, &item.key, &item.row, max_rows)?;
            if item.old == 0 && item.new != 0 {
                state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                peak_rows = peak_rows.checked_add(1).ok_or(Error::StateLimit)?;
                state_bytes = state_bytes
                    .checked_add(item.charge)
                    .ok_or(Error::ByteLimit)?;
                budget.bytes(item.charge)?;
            } else if item.old != 0 && item.new == 0 {
                state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                state_bytes = state_bytes
                    .checked_sub(item.charge)
                    .ok_or(Error::ByteLimit)?;
                budget.work(item.charge)?;
            }
        }
        if peak_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        // The peak check includes every old input row and every newly introduced
        // row, before any group accumulation. Each row is consolidated once and
        // its old/new multiplicities are in 0..=i64::MAX. Every prefix therefore
        // represents at most peak_rows old/new row counts, even when additions
        // precede removals. On <=64-bit usize, peak_rows * i64::MAX is less than
        // i128::MAX. Non-NULL support is a subset of total support.
        if matches!(self.plan.node(), Node::OrderedAggregates { .. }) {
            return self.prepare_slot_groups(
                prepared,
                (state_rows, peak_rows, state_bytes),
                next,
                budget,
            );
        }
        let mut groups: Vec<GroupChange> = Vec::new();
        budget.reserve(&mut groups, prepared.len())?;
        for item in &prepared {
            if let Some(predicate) = self.predicate
                && expression(predicate, self.schema, &item.row, budget, 0)? != Value::Boolean(true)
            {
                continue;
            }
            let mut index = None;
            for (i, group) in groups.iter().enumerate() {
                charge_group(budget, &item.key)?;
                if group.key == item.key {
                    index = Some(i);
                    break;
                }
            }
            let i = if let Some(i) = index {
                i
            } else {
                charge_group(budget, &item.key)?;
                let prior = self.groups.get(&item.key);
                let mut key = Vec::new();
                budget.reserve(&mut key, item.key.len())?;
                for value in &item.key {
                    key.push(clone_value(value, budget)?);
                }
                let total = prior.map_or(i256::ZERO, |g| g.total);
                let count = prior.map_or(0, |g| g.count);
                let sum = prior.map_or(i256::ZERO, |g| g.sum);
                groups.push(GroupChange {
                    key,
                    old_total: total,
                    old_count: count,
                    old_sum: sum,
                    sum,
                    total,
                    count,
                    charge: prior.map_or(0, |g| g.charge),
                });
                groups.len() - 1
            };
            let delta = i128::from(item.new) - i128::from(item.old);
            groups[i].total = groups[i]
                .total
                .checked_add(i256::from(delta))
                .ok_or(Error::Overflow)?;
            let evaluated = self
                .count_expr
                .map(|expr| expression(expr, self.schema, &item.row, budget, 0))
                .transpose()?;
            let value = evaluated
                .as_ref()
                .or_else(|| self.counted.map(|column| &item.row.values()[column]));
            if value != Some(&Value::Null) {
                if self.sum_mode {
                    let coefficient = match *value.expect("SUM argument") {
                        Value::SmallInt(value) => i128::from(value),
                        Value::Integer(value) => i128::from(value),
                        Value::BigInt(value) => i128::from(value),
                        Value::Decimal(value) => value.coefficient(),
                        _ => unreachable!("validated SUM argument"),
                    };
                    let previous_count =
                        u128::try_from(groups[i].count).map_err(|_| Error::InvalidMultiplicity)?;
                    let weight = i64::try_from(delta).map_err(|_| Error::Overflow)?;
                    groups[i].sum = checked_weighted_sum(
                        groups[i].sum,
                        previous_count,
                        &[(coefficient, weight)],
                        1,
                    )
                    .map_err(|_| Error::Overflow)?;
                }
                groups[i].count = groups[i].count.checked_add(delta).ok_or(Error::Overflow)?;
            }
        }
        self.finish_groups(
            Some(prepared),
            groups,
            Vec::new(),
            (state_rows, peak_rows, state_bytes),
            next,
            budget,
        )
    }
    fn prepare_slot_groups(
        &self,
        prepared: Vec<Prepared>,
        state: (usize, usize, usize),
        next: Epoch,
        budget: &mut Budget,
    ) -> Result<CountEpoch, Error> {
        let mut groups = Vec::new();
        budget.reserve(&mut groups, prepared.len())?;
        budget.work(prepared.len())?;
        for item in &prepared {
            if let Some(predicate) = self.predicate
                && expression(predicate, self.schema, &item.row, budget, 0)? != Value::Boolean(true)
            {
                continue;
            }
            let delta = i128::from(item.new) - i128::from(item.old);
            self.update_slot_group(&mut groups, &item.key, &item.row, delta, budget)?;
        }
        self.finish_slot_groups(Some(prepared), groups, state, next, budget)
    }

    fn update_slot_group(
        &self,
        groups: &mut Vec<SlotChange>,
        key: &Key,
        row: &Row,
        delta: i128,
        budget: &mut Budget,
    ) -> Result<(), Error> {
        let Node::OrderedAggregates { slots, .. } = self.plan.node() else {
            unreachable!()
        };
        let extra_len = slots.len().saturating_sub(3);
        let mut index = None;
        for (i, group) in groups.iter().enumerate() {
            charge_slot_group(budget, key, self.compact_slots)?;
            if group.key == *key {
                index = Some(i);
                break;
            }
        }
        let i = if let Some(i) = index {
            i
        } else {
            charge_slot_group(budget, key, self.compact_slots)?;
            let mut old_extra_bytes = 0usize;
            let old = if self.compact_slots {
                if let Some(value) = self.compact_slot_groups.get(key) {
                    old_extra_bytes = value
                        .extra
                        .capacity()
                        .checked_mul(size_of::<(i128, i256)>())
                        .ok_or(Error::ByteLimit)?;
                    budget.work(
                        value
                            .extra
                            .len()
                            .checked_add(3)
                            .and_then(|n| n.checked_mul(256))
                            .ok_or(Error::WorkLimit)?,
                    )?;
                    let mut extra = Vec::new();
                    budget.reserve(&mut extra, value.extra.len())?;
                    for (count, sum) in &value.extra {
                        extra.push((
                            i256::from(*count),
                            Wide::from_i256(*sum).ok_or(Error::Overflow)?,
                        ));
                    }
                    let mut sums = [Wide::ZERO; 3];
                    let mut counts = [i256::ZERO; 3];
                    for i in 0..3 {
                        counts[i] = i256::from(value.counts[i]);
                        sums[i] = Wide::from_i256(value.sums[i]).ok_or(Error::Overflow)?;
                    }
                    SlotGroup {
                        total: i256::from(value.total),
                        counts,
                        sums,
                        extra,
                        charge: value.charge,
                    }
                } else {
                    empty_slot_group(extra_len, budget)?
                }
            } else if let Some(value) = self.slot_groups.get(key) {
                old_extra_bytes = value
                    .extra
                    .capacity()
                    .checked_mul(size_of::<(i256, Wide)>())
                    .ok_or(Error::ByteLimit)?;
                clone_slot_group(value, budget)?
            } else {
                empty_slot_group(extra_len, budget)?
            };
            let new = clone_slot_group(&old, budget)?;
            let mut owned = Vec::new();
            budget.reserve(&mut owned, key.len())?;
            for value in key {
                owned.push(clone_value(value, budget)?);
            }
            groups.push(SlotChange {
                key: owned,
                old,
                new,
                old_extra_bytes,
            });
            groups.len() - 1
        };
        let group = &mut groups[i].new;
        group.total = group
            .total
            .checked_add(i256::from(delta))
            .ok_or(Error::Overflow)?;
        budget.work(slots.len())?;
        for (j, slot) in slots.iter().enumerate() {
            if matches!(slot, AggregateSlot::CountStar { .. }) {
                budget.work(1)?;
                continue;
            }
            let evaluated;
            let value = if let AggregateSlot::CountExpr { expr, .. } = slot {
                evaluated = expression(expr, self.schema, row, budget, 0)?;
                &evaluated
            } else {
                let field = match slot {
                    AggregateSlot::Count { field, .. }
                    | AggregateSlot::SumInteger { field, .. }
                    | AggregateSlot::SumDecimal { field, .. }
                    | AggregateSlot::AvgDecimal { field, .. }
                    | AggregateSlot::AvgInteger { field, .. } => *field,
                    _ => unreachable!(),
                };
                budget.work(
                    self.schema
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(Error::WorkLimit)?,
                )?;
                &row.values()[field_index(self.schema, field)]
            };
            if *value == Value::Null {
                continue;
            }
            if matches!(
                slot,
                AggregateSlot::SumDecimal { .. }
                    | AggregateSlot::AvgDecimal { .. }
                    | AggregateSlot::AvgInteger { .. }
                    | AggregateSlot::SumInteger { .. }
            ) {
                // For a direct integer input on <=64-bit targets, each old/new
                // physical multiplicity is <= i64::MAX, at most usize::MAX rows
                // are retained or changed, and each coefficient magnitude is
                // <= 2^63. Old state plus any signed epoch prefix is below 2^191.
                // For distinct positional join roles, snapshot support is below
                // (U*M)^2, and a checked epoch vector contributes at most U*M^2,
                // so the coefficient sum and all prefixes fit 384 bits.
                // Accumulate in Wide and narrow only the completed visible SUM.
                let coefficient = match value {
                    Value::Decimal(v) => v.coefficient(),
                    Value::SmallInt(v) => i128::from(*v),
                    Value::Integer(v) => i128::from(*v),
                    Value::BigInt(v) => i128::from(*v),
                    _ => unreachable!("validated sum slot"),
                };
                budget.work(256)?;
                if j < 3 {
                    group.sums[j] = group.sums[j]
                        .add(Wide::product(coefficient, delta))
                        .ok_or(Error::Overflow)?;
                } else {
                    let entry = &mut group.extra[j - 3];
                    entry.1 = entry
                        .1
                        .add(Wide::product(coefficient, delta))
                        .ok_or(Error::Overflow)?;
                }
            }
            let count = if j < 3 {
                &mut group.counts[j]
            } else {
                &mut group.extra[j - 3].0
            };
            *count = count
                .checked_add(i256::from(delta))
                .ok_or(Error::Overflow)?;
        }
        Ok(())
    }

    fn finish_slot_groups(
        &self,
        input: Option<Vec<Prepared>>,
        mut groups: Vec<SlotChange>,
        (mut state_rows, mut peak_rows, mut state_bytes): (usize, usize, usize),
        next: Epoch,
        budget: &mut Budget,
    ) -> Result<CountEpoch, Error> {
        let Node::OrderedAggregates { slots, .. } = self.plan.node() else {
            unreachable!()
        };
        let mut output = Vec::new();
        budget.reserve(
            &mut output,
            groups.len().checked_mul(2).ok_or(Error::ByteLimit)?,
        )?;
        let mut output_bytes = 0usize;
        budget.work(groups.len())?;
        for group in &mut groups {
            budget.work(4)?;
            budget.work(group.new.extra.len())?;
            if group.new.total < i256::ZERO
                || group
                    .new
                    .counts
                    .iter()
                    .any(|n| *n < i256::ZERO || *n > group.new.total)
                || group
                    .new
                    .extra
                    .iter()
                    .any(|(n, _)| *n < i256::ZERO || *n > group.new.total)
            {
                return Err(Error::InvalidMultiplicity);
            }
            charge_slot_group(budget, &group.key, self.compact_slots)?;
            if group.old.total == i256::ZERO && group.new.total != i256::ZERO {
                budget.work(group.key.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                let size = if self.compact_slots {
                    size_of::<(Key, CompactSlotGroup)>()
                } else {
                    size_of::<(Key, SlotGroup)>()
                };
                let charge = (2 * (NODE_FIXED + 11 * size))
                    .checked_add(key_bytes(&group.key)?)
                    .ok_or(Error::ByteLimit)?;
                group.new.charge = charge;
                budget.bytes(charge)?;
                state_bytes = state_bytes.checked_add(charge).ok_or(Error::ByteLimit)?;
                state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                peak_rows = peak_rows.checked_add(1).ok_or(Error::StateLimit)?;
            } else if group.old.total != i256::ZERO && group.new.total == i256::ZERO {
                state_bytes = state_bytes
                    .checked_sub(group.old.charge)
                    .ok_or(Error::ByteLimit)?;
                state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                budget.work(group.old.charge)?;
            }
            let old_visible = self.indices.is_empty() || group.old.total != i256::ZERO;
            let new_visible = self.indices.is_empty() || group.new.total != i256::ZERO;
            let old = if old_visible {
                Some(self.slot_row(&group.key, &group.old, slots, budget)?)
            } else {
                None
            };
            let new = if new_visible {
                Some(self.slot_row(&group.key, &group.new, slots, budget)?)
            } else {
                None
            };
            if let Some(row) = &old {
                budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                budget.work(
                    rock_core::numeric_comparison_work(row.values()).ok_or(Error::WorkLimit)?,
                )?;
            }
            if let Some(row) = &new {
                budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                budget.work(
                    rock_core::numeric_comparison_work(row.values()).ok_or(Error::WorkLimit)?,
                )?;
            }
            let changed = if self.avg_mode {
                match (&old, &new) {
                    (Some(a), Some(b)) => {
                        crate::avg::representation_cmp(a, b) != std::cmp::Ordering::Equal
                    }
                    (None, None) => false,
                    _ => true,
                }
            } else {
                old != new
            };
            if changed {
                for (row, weight) in [(old, -1), (new, 1)] {
                    if let Some(row) = row {
                        budget.work(row.values().len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                        output_bytes = output_bytes
                            .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
                            .ok_or(Error::ByteLimit)?;
                        output.push((row, weight));
                    }
                }
            }
        }
        if !self.collapsing && output.len() > self.limits.output_rows {
            return Err(Error::OutputLimit);
        }
        if peak_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let PreparedOutput {
            output,
            output_bytes,
            results,
            state_rows,
            peak_rows,
            mut state_bytes,
        } = self.prepare_result_output(
            output,
            output_bytes,
            (state_rows, peak_rows, state_bytes),
            budget,
        )?;
        // COUNT(*) bounds every committed group by M. Its non-NULL supports
        // are subsets, and |SUM| <= M*(10^38-1) < 2^190. Prior committed
        // compact sums therefore cannot be i256::MIN. Pair terms remain wide
        // until the completed group and visible COUNT(*) have been validated.
        let (slot_groups, compact_slot_groups) = if self.compact_slots {
            let mut compact = Vec::new();
            budget.reserve(&mut compact, groups.len())?;
            budget.work(groups.len().checked_mul(3 * 256).ok_or(Error::WorkLimit)?)?;
            for mut group in groups {
                let mut extra = Vec::new();
                budget.reserve(&mut extra, group.new.extra.len())?;
                budget.work(
                    group
                        .new
                        .extra
                        .len()
                        .checked_mul(256)
                        .ok_or(Error::WorkLimit)?,
                )?;
                for (count, sum) in &group.new.extra {
                    extra.push((
                        count.to_i128().ok_or(Error::Overflow)?,
                        sum.to_i256().ok_or(Error::Overflow)?,
                    ));
                }
                let extra_bytes = extra
                    .capacity()
                    .checked_mul(size_of::<(i128, i256)>())
                    .ok_or(Error::ByteLimit)?;
                adjust_slot_extra_charge(&mut group, extra_bytes, &mut state_bytes)?;
                let mut value = CompactSlotGroup {
                    total: group.new.total.to_i128().ok_or(Error::Overflow)?,
                    counts: [0; 3],
                    sums: [i256::ZERO; 3],
                    extra,
                    charge: group.new.charge,
                };
                for i in 0..3 {
                    value.counts[i] = group.new.counts[i].to_i128().ok_or(Error::Overflow)?;
                    value.sums[i] = group.new.sums[i].to_i256().ok_or(Error::Overflow)?;
                }
                compact.push(CompactSlotChange {
                    key: group.key,
                    old_present: group.old.total != i256::ZERO,
                    new: value,
                });
            }
            (Vec::new(), compact)
        } else {
            for group in &mut groups {
                let extra_bytes = group
                    .new
                    .extra
                    .capacity()
                    .checked_mul(size_of::<(i256, Wide)>())
                    .ok_or(Error::ByteLimit)?;
                adjust_slot_extra_charge(group, extra_bytes, &mut state_bytes)?;
            }
            (groups, Vec::new())
        };
        Ok(CountEpoch {
            input,
            groups: Vec::new(),
            slot_groups,
            compact_slot_groups,
            wide_groups: Vec::new(),
            results,
            state_rows,
            peak_rows,
            state_bytes,
            output,
            output_bytes,
            next,
        })
    }

    fn slot_row(
        &self,
        key: &Key,
        state: &SlotGroup,
        slots: &[AggregateSlot],
        budget: &mut Budget,
    ) -> Result<Row, Error> {
        let count = key.len().checked_add(slots.len()).ok_or(Error::WorkLimit)?;
        // Charge cloning, descriptor iteration and Row::new validation before traversal.
        budget.work(
            count
                .checked_mul(3)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error::WorkLimit)?,
        )?;
        let mut values = Vec::new();
        budget.reserve(&mut values, count)?;
        for value in key {
            values.push(clone_value(value, budget)?);
        }
        for (i, slot) in slots.iter().enumerate() {
            match slot {
                AggregateSlot::CountStar { .. } => values.push(Value::BigInt(
                    state
                        .total
                        .to_i128()
                        .and_then(|n| i64::try_from(n).ok())
                        .ok_or(Error::Overflow)?,
                )),
                AggregateSlot::Count { .. } | AggregateSlot::CountExpr { .. } => {
                    values.push(Value::BigInt(
                        (if i < 3 {
                            state.counts[i]
                        } else {
                            state.extra[i - 3].0
                        })
                        .to_i128()
                        .and_then(|n| i64::try_from(n).ok())
                        .ok_or(Error::Overflow)?,
                    ))
                }
                AggregateSlot::AvgInteger { .. } => {
                    let (count, sum) = if i < 3 {
                        (state.counts[i], state.sums[i])
                    } else {
                        state.extra[i - 3]
                    };
                    values.push(if count == i256::ZERO {
                        Value::Null
                    } else if self.joined {
                        crate::avg_decimal::joined_avg_finalizer::finalize_joined(
                            sum, count, 0, budget,
                        )
                        .map(Value::Numeric)?
                    } else {
                        budget.work(crate::avg::FINALIZE_WORK)?;
                        crate::avg::finalize(
                            sum.to_i256().ok_or(Error::Overflow)?,
                            count.to_i128().ok_or(Error::Overflow)?,
                        )
                        .map(Value::Numeric)?
                    });
                }
                AggregateSlot::SumInteger { field, .. } => {
                    budget.work(
                        self.schema
                            .fields()
                            .len()
                            .checked_add(1)
                            .ok_or(Error::WorkLimit)?,
                    )?;
                    let ty = self.schema.fields()[field_index(self.schema, *field)].data_type;
                    let (count, sum) = if i < 3 {
                        (state.counts[i], state.sums[i])
                    } else {
                        state.extra[i - 3]
                    };
                    values.push(
                        if matches!(ty, LogicalType::SmallInt | LogicalType::Integer) {
                            narrow_wide_value(count, sum, budget)?
                        } else {
                            wide_value(0, count, sum, budget)?
                        },
                    );
                }
                AggregateSlot::SumDecimal { field, .. }
                | AggregateSlot::AvgDecimal { field, .. } => {
                    budget.work(self.schema.fields().len())?;
                    let LogicalType::Decimal(ty) =
                        self.schema.fields()[field_index(self.schema, *field)].data_type
                    else {
                        unreachable!()
                    };
                    let (count, sum) = if i < 3 {
                        (state.counts[i], state.sums[i])
                    } else {
                        state.extra[i - 3]
                    };
                    values.push(if matches!(slot, AggregateSlot::AvgDecimal { .. }) {
                        // Direct distinct-source join snapshots have support < 2^254
                        // and absolute DECIMAL sum < 2^381. For the admitted binary
                        // UNION roles and identity-preserving right alias, snapshot
                        // support is < 2*U^2*M^2, and any checked contribution
                        // prefix adds at most U*M^2, with U=usize::MAX and
                        // M=i64::MAX on <=64-bit targets. Thus old state plus a
                        // prefix has support < 2^255 and absolute sum < 2^382.
                        // Checked i256 support and the 384-bit accumulator suffice;
                        // finalize only after complete-group validation.
                        // Charge fixed-width conversions before finalization.
                        budget.work(256)?;
                        if self.joined {
                            if count == i256::ZERO {
                                Value::Null
                            } else {
                                crate::avg_decimal::joined_avg_finalizer::finalize_joined(
                                    sum,
                                    count,
                                    ty.scale(),
                                    budget,
                                )
                                .map(Value::Numeric)?
                            }
                        } else {
                            decimal_value(
                                ty.scale(),
                                count.to_i128().ok_or(Error::Overflow)?,
                                sum.to_i256().ok_or(Error::Overflow)?,
                                budget,
                            )?
                        }
                    } else {
                        wide_value(ty.scale(), count, sum, budget)?
                    });
                }
            }
        }
        Ok(Row::new(self.plan.schema(), values).expect("validated aggregate output"))
    }

    pub(super) fn prepare_contribution_epoch(
        &self,
        epoch: Epoch,
        changes: &[Change],
        input_plan: &Plan,
        budget: &mut Budget,
    ) -> Result<CountEpoch, Error> {
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let next = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        budget.work(self.retained_output_bytes()?)?;
        if matches!(self.plan.node(), Node::OrderedAggregates { .. }) {
            let mut groups = Vec::new();
            budget.reserve(&mut groups, changes.len())?;
            budget.work(changes.len())?;
            for change in changes {
                let mut key = Vec::new();
                budget.reserve(&mut key, self.indices.len())?;
                budget.work(self.indices.len())?;
                for &index in &self.indices {
                    key.push(clone_value(&change.row.values()[index], budget)?);
                }
                self.update_slot_group(&mut groups, &key, &change.row, change.weight, budget)?;
            }
            return self.finish_slot_groups(
                None,
                groups,
                (self.state_rows, self.state_rows, self.state_bytes),
                next,
                budget,
            );
        }
        let wide_mode = matches!(
            self.plan.node(),
            Node::SumDecimal { .. } | Node::SumBigInt { .. } | Node::AvgDecimal { .. }
        );
        let mut wide_changes: Vec<WideChange> = Vec::new();
        if wide_mode {
            budget.reserve(&mut wide_changes, changes.len())?;
        }
        // The producer owns and already charged this delta. Consolidate group
        // deltas separately from prior support to avoid order-only overflow.
        let mut groups: Vec<GroupChange> = Vec::new();
        budget.reserve(&mut groups, changes.len())?;
        let mut count_deltas = Vec::new();
        budget.reserve(&mut count_deltas, changes.len())?;
        let mut sum_terms = Vec::new();
        if self.sum_mode {
            budget.reserve(&mut sum_terms, changes.len())?;
        }
        for change in changes {
            let row = &change.row;
            if !input_filters_pass(input_plan, row, budget)? {
                continue;
            }
            let weight = change.weight;
            let fields = || self.indices.iter().map(|&index| &row.values()[index]);
            let mut found = None;
            for (i, group) in groups.iter().enumerate() {
                // Charge the incoming projection, independent of the width of
                // unrelated pending keys. Plan::count excludes NUMERIC keys.
                budget.work(self.indices.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
                let allocated = fields().try_fold(0usize, |bytes, value| {
                    let text = match value {
                        Value::Text(s) => s.len(),
                        Value::Numeric(_) => unreachable!("validated group key"),
                        _ => 0,
                    };
                    bytes
                        .checked_add(size_of::<Value>())
                        .and_then(|n| n.checked_add(text))
                        .ok_or(Error::ByteLimit)
                })?;
                charge_group_probe(budget, allocated, 0, PROBE_STEPS)?;
                if fields().eq(group.key.iter()) {
                    found = Some(i);
                    break;
                }
            }
            let i = if let Some(i) = found {
                i
            } else {
                let mut key = Vec::new();
                budget.reserve(&mut key, self.indices.len())?;
                for value in fields() {
                    key.push(clone_value(value, budget)?);
                }
                charge_group(budget, &key)?;
                observe!(probes, 1);
                let prior = self.groups.get(&key);
                observe!(visits, usize::from(prior.is_some()));
                groups.push(GroupChange {
                    key,
                    old_total: prior.map_or(i256::ZERO, |g| g.total),
                    old_count: prior.map_or(0, |g| g.count),
                    old_sum: prior.map_or(i256::ZERO, |g| g.sum),
                    sum: i256::ZERO,
                    total: i256::ZERO,
                    count: 0,
                    charge: prior.map_or(0, |g| g.charge),
                });
                count_deltas.push(i256::ZERO);
                if wide_mode {
                    charge_wide_group(budget, &groups.last().expect("new group").key)?;
                    let old = self.wide_groups.get(&groups.last().expect("new group").key);
                    assert_eq!(old.is_some(), prior.is_some(), "group stores diverged");
                    let mut key = Vec::new();
                    budget.reserve(&mut key, groups.last().expect("new group").key.len())?;
                    for value in &groups.last().expect("new group").key {
                        key.push(clone_value(value, budget)?);
                    }
                    wide_changes.push(WideChange {
                        key,
                        old: old.is_some(),
                        support: old.map_or(i256::ZERO, |g| g.support),
                        sum: old.map_or(Wide::ZERO, |g| g.sum),
                        charge: old.map_or(0, |g| g.charge),
                    });
                }
                groups.len() - 1
            };
            groups[i].total = groups[i]
                .total
                .checked_add(i256::from(weight))
                .ok_or(Error::Overflow)?;
            let evaluated = self
                .count_expr
                .map(|expr| expression(expr, self.schema, row, budget, 0))
                .transpose()?;
            let value = evaluated
                .as_ref()
                .or_else(|| self.counted.map(|column| &row.values()[column]));
            if value != Some(&Value::Null) {
                count_deltas[i] = count_deltas[i]
                    .checked_add(i256::from(weight))
                    .ok_or(Error::Overflow)?;
                if self.sum_mode {
                    let coefficient = match value.expect("SUM argument") {
                        Value::SmallInt(value) => i128::from(*value),
                        Value::Integer(value) => i128::from(*value),
                        Value::BigInt(value) => i128::from(*value),
                        Value::Decimal(value) => value.coefficient(),
                        _ => unreachable!("validated SUM argument"),
                    };
                    sum_terms.push((i, coefficient, weight));
                }
            }
        }
        for (index, (group, delta)) in groups.iter_mut().zip(count_deltas).enumerate() {
            group.total = group
                .old_total
                .checked_add(group.total)
                .ok_or(Error::Overflow)?;
            let old_count = if wide_mode {
                wide_changes[index].support
            } else {
                i256::from(group.old_count)
            };
            let count = old_count.checked_add(delta).ok_or(Error::Overflow)?;
            if group.total < i256::ZERO || count < i256::ZERO || count > group.total {
                return Err(Error::InvalidMultiplicity);
            }
            if self.sum_mode && !wide_mode && group.total > i256::from(i64::MAX) {
                return Err(Error::Overflow);
            }
            if wide_mode {
                wide_changes[index].support = count;
                group.count = i128::from(count != i256::ZERO);
            } else {
                group.count = count.to_i128().ok_or(Error::Overflow)?;
            }
            group.sum = group.old_sum;
        }
        for (index, coefficient, weight) in sum_terms {
            if wide_mode {
                budget.work(256)?;
                wide_changes[index].sum = wide_changes[index]
                    .sum
                    .add(Wide::product(coefficient, weight))
                    .ok_or(Error::Overflow)?;
                continue;
            }
            let weight = i64::try_from(weight).map_err(|_| Error::Overflow)?;
            budget.work(32)?;
            let term = i256::from(coefficient)
                .checked_mul(i256::from(weight))
                .ok_or(Error::Overflow)?;
            groups[index].sum = groups[index].sum.checked_add(term).ok_or(Error::Overflow)?;
        }
        budget.work(wide_changes.len())?;
        for wide in &wide_changes {
            if wide.support == i256::ZERO && wide.sum != Wide::ZERO {
                return Err(Error::InvalidMultiplicity);
            }
        }
        self.finish_groups(
            None,
            groups,
            wide_changes,
            (self.state_rows, self.state_rows, self.state_bytes),
            next,
            budget,
        )
    }
    fn narrow_sum(&self) -> bool {
        self.sum_mode
            && !self.avg_mode
            && self
                .plan
                .schema()
                .fields()
                .last()
                .expect("aggregate field")
                .data_type
                == LogicalType::BigInt
    }

    fn wide_group_value(
        &self,
        support: i256,
        sum: Wide,
        budget: &mut Budget,
    ) -> Result<Value, Error> {
        if self.avg_mode {
            if support == i256::ZERO {
                return Ok(Value::Null);
            }
            crate::avg_decimal::joined_avg_finalizer::finalize_joined(
                sum,
                support,
                self.sum_scale,
                budget,
            )
            .map(Value::Numeric)
        } else if self.narrow_sum() {
            narrow_wide_value(support, sum, budget)
        } else {
            wide_value(self.sum_scale, support, sum, budget)
        }
    }

    fn output_values(
        &self,
        total: i256,
        count: i128,
        sum: i256,
    ) -> Result<(Option<i64>, Value), Error> {
        let paired_count = if matches!(self.plan.node(), Node::CountSumDecimal { .. }) {
            Some(
                total
                    .to_i128()
                    .and_then(|n| i64::try_from(n).ok())
                    .ok_or(Error::Overflow)?,
            )
        } else {
            None
        };
        let value = if self.narrow_sum() {
            if count == 0 {
                Value::Null
            } else {
                Value::BigInt(
                    sum.to_i128()
                        .and_then(|n| i64::try_from(n).ok())
                        .ok_or(Error::Overflow)?,
                )
            }
        } else {
            aggregate_value(self.sum_mode, self.avg_mode, self.sum_scale, count, sum)?
        };
        Ok((paired_count, value))
    }

    fn finish_groups(
        &self,
        input: Option<Vec<Prepared>>,
        mut groups: Vec<GroupChange>,
        mut wide_groups: Vec<WideChange>,
        (mut state_rows, mut peak_rows, mut state_bytes): (usize, usize, usize),
        next: Epoch,
        budget: &mut Budget,
    ) -> Result<CountEpoch, Error> {
        let decimal_mode = matches!(self.plan.node(), Node::AvgDecimal { .. });
        let wide_mode = !wide_groups.is_empty();
        let mut decimal_values: Vec<(AggregateOutput, AggregateOutput)> = Vec::new();
        if decimal_mode || wide_mode {
            budget.reserve(&mut decimal_values, groups.len())?;
        }
        let mut output_len = 0usize;
        for (index, group) in groups.iter_mut().enumerate() {
            if group.total < i256::ZERO || group.count < 0 || i256::from(group.count) > group.total
            {
                return Err(Error::InvalidMultiplicity);
            }
            if self.avg_mode && !decimal_mode {
                // Two passes each finalize the old and new value. Charge all four
                // bounded finalizations before doing any of them.
                budget.work(4 * crate::avg::FINALIZE_WORK)?;
            }
            let (old_value, value) = if wide_mode {
                let w = &wide_groups[index];
                charge_wide_group(budget, &w.key)?;
                let old = self.wide_groups.get(&w.key);
                (
                    (
                        None,
                        self.wide_group_value(
                            old.map_or(i256::ZERO, |v| v.support),
                            old.map_or(Wide::ZERO, |v| v.sum),
                            budget,
                        )?,
                    ),
                    (None, self.wide_group_value(w.support, w.sum, budget)?),
                )
            } else if decimal_mode {
                (
                    (
                        None,
                        decimal_value(self.sum_scale, group.old_count, group.old_sum, budget)?,
                    ),
                    (
                        None,
                        decimal_value(self.sum_scale, group.count, group.sum, budget)?,
                    ),
                )
            } else {
                (
                    self.output_values(group.old_total, group.old_count, group.old_sum)?,
                    self.output_values(group.total, group.count, group.sum)?,
                )
            };
            if let (Value::Numeric(old), Value::Numeric(new)) = (&old_value.1, &value.1)
                && (old.wide_coefficient().is_some() || new.wide_coefficient().is_some())
            {
                // Both passes may compare these old and new NUMERIC values.
                budget.work(2 * rock_core::scaled_numeric::COMPARISON_WORK)?;
            }
            let old_visible = self.indices.is_empty() || group.old_total != i256::ZERO;
            let new_visible = self.indices.is_empty() || group.total != i256::ZERO;
            if old_visible != new_visible || output_changed(self.avg_mode, &old_value, &value) {
                output_len = output_len
                    .checked_add(usize::from(old_visible))
                    .and_then(|n| n.checked_add(usize::from(new_visible)))
                    .ok_or(Error::OutputLimit)?;
            }
            if decimal_mode || wide_mode {
                decimal_values.push((old_value, value));
            }
            charge_group(budget, &group.key)?;
            if group.old_total == i256::ZERO && group.total != i256::ZERO {
                group.charge = GROUP_NODE
                    .checked_add(key_bytes(&group.key)?)
                    .ok_or(Error::ByteLimit)?;
                budget.bytes(group.charge)?;
                state_bytes = state_bytes
                    .checked_add(group.charge)
                    .ok_or(Error::ByteLimit)?;
                state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                peak_rows = peak_rows.checked_add(1).ok_or(Error::StateLimit)?;
            } else if group.old_total != i256::ZERO && group.total == i256::ZERO {
                state_bytes = state_bytes
                    .checked_sub(group.charge)
                    .ok_or(Error::ByteLimit)?;
                state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                budget.work(group.charge)?;
            }
        }
        for (group, wide) in groups.iter().zip(&mut wide_groups) {
            charge_wide_group(budget, &wide.key)?;
            if !wide.old && group.total != i256::ZERO {
                wide.charge = (2 * (NODE_FIXED + 11 * size_of::<(Key, WideGroup)>()))
                    .checked_add(key_bytes(&wide.key)?)
                    .ok_or(Error::ByteLimit)?;
                budget.bytes(wide.charge)?;
                state_bytes = state_bytes
                    .checked_add(wide.charge)
                    .ok_or(Error::ByteLimit)?;
                state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                peak_rows = peak_rows.checked_add(1).ok_or(Error::StateLimit)?;
            } else if wide.old && group.total == i256::ZERO {
                state_bytes = state_bytes
                    .checked_sub(wide.charge)
                    .ok_or(Error::ByteLimit)?;
                state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                budget.work(wide.charge)?;
            }
        }
        if !self.collapsing && output_len > self.limits.output_rows {
            return Err(Error::OutputLimit);
        }
        if peak_rows > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let mut output = Vec::new();
        budget.reserve(&mut output, output_len)?;
        budget.work(groups.len())?;
        let mut output_bytes = 0usize;
        let mut prepared_decimal = decimal_values.into_iter();
        for group in &groups {
            let (old_value, value) = if decimal_mode || wide_mode {
                prepared_decimal.next().expect("prepared decimal aggregate")
            } else {
                (
                    self.output_values(group.old_total, group.old_count, group.old_sum)
                        .expect("prepared old aggregate"),
                    self.output_values(group.total, group.count, group.sum)
                        .expect("prepared aggregate"),
                )
            };
            let old_visible = self.indices.is_empty() || group.old_total != i256::ZERO;
            let new_visible = self.indices.is_empty() || group.total != i256::ZERO;
            if old_visible != new_visible || output_changed(self.avg_mode, &old_value, &value) {
                if old_visible {
                    push_output(
                        self.plan.schema(),
                        &group.key,
                        old_value,
                        -1,
                        &mut output,
                        &mut output_bytes,
                        budget,
                    )?;
                }
                if new_visible {
                    push_output(
                        self.plan.schema(),
                        &group.key,
                        value,
                        1,
                        &mut output,
                        &mut output_bytes,
                        budget,
                    )?;
                }
            }
        }
        let PreparedOutput {
            output,
            output_bytes,
            results,
            state_rows,
            peak_rows,
            state_bytes,
        } = self.prepare_result_output(
            output,
            output_bytes,
            (state_rows, peak_rows, state_bytes),
            budget,
        )?;
        Ok(CountEpoch {
            input,
            groups,
            slot_groups: Vec::new(),
            compact_slot_groups: Vec::new(),
            wide_groups,
            results,
            state_rows,
            peak_rows,
            state_bytes,
            output,
            output_bytes,
            next,
        })
    }
    fn prepare_result_output(
        &self,
        mut output: Vec<(Row, i64)>,
        mut output_bytes: usize,
        (mut state_rows, mut peak_rows, mut state_bytes): (usize, usize, usize),
        budget: &mut Budget,
    ) -> Result<PreparedOutput, Error> {
        let slot_mode = matches!(self.plan.node(), Node::OrderedAggregates { .. });
        if let Some(outer) = self.output_plan {
            if slot_mode {
                charge_slot_projection_scans(budget, output.len(), self.projection.len())?;
            }
            (output, output_bytes) = project_output(outer, &self.projection, output, budget)?;
        }
        let mut results = Vec::new();
        if self.collapsing {
            let mut changes = Vec::new();
            budget.reserve(&mut changes, output.len())?;
            for (row, weight) in output {
                changes.push(Change {
                    row,
                    weight: i128::from(weight),
                });
            }
            consolidate_with_representation(&mut changes, budget, self.avg_mode)?;
            if changes.len() > self.limits.output_rows {
                return Err(Error::OutputLimit);
            }
            if slot_mode {
                let width = self
                    .output_plan
                    .expect("collapsing projection")
                    .schema()
                    .fields()
                    .len();
                let per_row = width
                    .checked_mul(3)
                    .and_then(|n| n.checked_add(1))
                    .ok_or(Error::WorkLimit)?;
                budget.work(changes.len().checked_mul(per_row).ok_or(Error::WorkLimit)?)?;
            }
            let result_rows = self
                .results
                .len()
                .max(self.avg_results.len())
                .checked_add(changes.len())
                .ok_or(Error::StateLimit)?;
            budget.reserve(&mut results, changes.len())?;
            output = Vec::new();
            budget.reserve(&mut output, changes.len())?;
            output_bytes = 0;
            for change in changes {
                charge_projected_result_probe(budget, &change.row, self.avg_mode, result_rows)?;
                let avg_key = if self.avg_mode {
                    Some(AvgRow(budget.copy_row(&change.row)?))
                } else {
                    None
                };
                let stored = if let Some(key) = &avg_key {
                    self.avg_results.get(key)
                } else {
                    self.results.get(&change.row)
                };
                let old = stored.map_or(0, |entry| entry.count);
                let new = i128::from(old)
                    .checked_add(change.weight)
                    .ok_or(Error::Overflow)?;
                if new < 0 {
                    return Err(Error::InvalidMultiplicity);
                }
                let new = i64::try_from(new).map_err(|_| Error::Overflow)?;
                let weight = i64::try_from(change.weight).map_err(|_| Error::Overflow)?;
                let charge = if old == 0 {
                    let charge = RESULT_NODE
                        .checked_add(change.row.allocated_bytes().ok_or(Error::ByteLimit)?)
                        .ok_or(Error::ByteLimit)?;
                    budget.bytes(charge)?;
                    state_bytes = state_bytes.checked_add(charge).ok_or(Error::ByteLimit)?;
                    state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                    peak_rows = peak_rows.checked_add(1).ok_or(Error::StateLimit)?;
                    charge
                } else {
                    let charge = stored.expect("existing projected result").charge;
                    if new == 0 {
                        state_bytes = state_bytes.checked_sub(charge).ok_or(Error::ByteLimit)?;
                        state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                        budget.work(charge)?;
                    }
                    charge
                };
                charge_projected_result_probe(budget, &change.row, self.avg_mode, result_rows)?;
                let row = budget.copy_row(&change.row)?;
                output_bytes = output_bytes
                    .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
                    .ok_or(Error::ByteLimit)?;
                output.push((row, weight));
                results.push(ResultChange {
                    row: change.row,
                    old,
                    new,
                    charge,
                });
            }
            if peak_rows > self.limits.state_rows {
                return Err(Error::StateLimit);
            }
        }
        Ok(PreparedOutput {
            output,
            output_bytes,
            results,
            state_rows,
            peak_rows,
            state_bytes,
        })
    }
    pub(super) fn commit_epoch(&mut self, prepared: CountEpoch) {
        let CountEpoch {
            input: prepared,
            groups,
            slot_groups,
            compact_slot_groups,
            wide_groups,
            results,
            state_rows,
            state_bytes,
            output,
            output_bytes,
            next,
            ..
        } = prepared;
        if let Some(prepared) = prepared {
            commit(&mut self.input, prepared);
        }
        for group in compact_slot_groups {
            if group.new.total == 0 {
                if group.old_present {
                    self.compact_slot_groups
                        .remove(&group.key)
                        .expect("prepared compact group");
                }
            } else if group.old_present {
                *self
                    .compact_slot_groups
                    .get_mut(&group.key)
                    .expect("prepared compact group") = group.new;
            } else {
                self.compact_slot_groups.insert(group.key, group.new);
            }
        }
        if self.compact_slot_groups.is_empty() {
            self.compact_slot_groups = BTreeMap::new();
        }
        for group in slot_groups {
            if group.new.total == i256::ZERO {
                self.slot_groups.remove(&group.key);
            } else {
                self.slot_groups.insert(group.key, group.new);
            }
        }
        if self.slot_groups.is_empty() {
            self.slot_groups = BTreeMap::new();
        }
        for (group, wide) in groups.iter().zip(wide_groups) {
            let survives = group.total != i256::ZERO;
            if survives {
                self.wide_groups.insert(
                    wide.key,
                    WideGroup {
                        support: wide.support,
                        sum: wide.sum,
                        charge: wide.charge,
                    },
                );
            } else if wide.old {
                self.wide_groups
                    .remove(&wide.key)
                    .expect("prepared wide group");
            }
        }
        if self.wide_groups.is_empty() {
            self.wide_groups = BTreeMap::new();
        }
        for group in groups {
            observe!(probes, 1);
            observe!(visits, usize::from(group.old_total != i256::ZERO));
            if group.total == i256::ZERO {
                self.groups.remove(&group.key);
            } else if group.old_total == i256::ZERO {
                self.groups.insert(
                    group.key,
                    Group {
                        total: group.total,
                        count: group.count,
                        sum: group.sum,
                        charge: group.charge,
                    },
                );
            } else {
                let old = self.groups.get_mut(&group.key).expect("prepared group");
                old.total = group.total;
                old.count = group.count;
                old.sum = group.sum;
            }
        }
        if self.groups.is_empty() {
            self.groups = BTreeMap::new();
        }
        for item in results {
            if self.avg_mode {
                let key = AvgRow(item.row);
                if item.new == 0 {
                    self.avg_results.remove(&key).expect("prepared AVG result");
                } else if item.old == 0 {
                    self.avg_results.insert(
                        key,
                        Stored {
                            count: item.new,
                            charge: item.charge,
                        },
                    );
                } else {
                    self.avg_results
                        .get_mut(&key)
                        .expect("prepared AVG result")
                        .count = item.new;
                }
                continue;
            }
            if item.new == 0 {
                self.results.remove(&item.row).expect("prepared result");
            } else if item.old == 0 {
                self.results.insert(
                    item.row,
                    Stored {
                        count: item.new,
                        charge: item.charge,
                    },
                );
            } else {
                self.results
                    .get_mut(&item.row)
                    .expect("prepared result")
                    .count = item.new;
            }
        }
        if self.results.is_empty() {
            self.results = BTreeMap::new();
        }
        if self.avg_results.is_empty() {
            self.avg_results = BTreeMap::new();
        }
        self.state_rows = state_rows;
        self.state_bytes = state_bytes;
        self.output = output;
        self.output_bytes = output_bytes;
        self.epoch = next;
    }
}

// New slot mode explicitly covers Row::new validation and allocated-byte scans.
fn charge_slot_projection_scans(
    budget: &mut Budget,
    rows: usize,
    fields: usize,
) -> Result<(), Error> {
    let per_row = fields
        .checked_mul(2)
        .and_then(|n| n.checked_add(1))
        .ok_or(Error::WorkLimit)?;
    budget.work(rows.checked_mul(per_row).ok_or(Error::WorkLimit)?)
}

fn project_output(
    plan: &Plan,
    indices: &[usize],
    input: Vec<(Row, i64)>,
    budget: &mut Budget,
) -> Result<(Vec<(Row, i64)>, usize), Error> {
    let mut output = Vec::new();
    budget.reserve(&mut output, input.len())?;
    let mut bytes = 0usize;
    for (row, weight) in input {
        let mut values = Vec::new();
        budget.reserve(&mut values, indices.len())?;
        budget.work(indices.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
        for &index in indices {
            values.push(clone_value(&row.values()[index], budget)?);
        }
        let projected = Row::new(plan.schema(), values).expect("validated column projection");
        bytes = bytes
            .checked_add(projected.allocated_bytes().ok_or(Error::ByteLimit)?)
            .ok_or(Error::ByteLimit)?;
        output.push((projected, weight));
    }
    Ok((output, bytes))
}

fn field_index(schema: &Schema, id: FieldId) -> usize {
    schema
        .fields()
        .iter()
        .position(|field| field.id == id)
        .expect("validated field")
}
fn input_filters_pass(plan: &Plan, row: &Row, budget: &mut Budget) -> Result<bool, Error> {
    match plan.node() {
        Node::InnerJoin { .. } | Node::UnionAll { .. } => Ok(true),
        Node::Filter { input, predicate } => {
            budget.work(1)?;
            if !input_filters_pass(input, row, budget)? {
                return Ok(false);
            }
            Ok(expression(predicate, input.schema(), row, budget, 0)? == Value::Boolean(true))
        }
        _ => unreachable!("validated producer input"),
    }
}

fn empty_slot_group(extra_len: usize, budget: &mut Budget) -> Result<SlotGroup, Error> {
    let mut extra = Vec::new();
    budget.reserve(&mut extra, extra_len)?;
    budget.work(extra_len)?;
    extra.resize(extra_len, (i256::ZERO, Wide::ZERO));
    Ok(SlotGroup {
        total: i256::ZERO,
        counts: [i256::ZERO; 3],
        sums: [Wide::ZERO; 3],
        extra,
        charge: 0,
    })
}
fn clone_slot_group(value: &SlotGroup, budget: &mut Budget) -> Result<SlotGroup, Error> {
    let mut extra = Vec::new();
    budget.reserve(&mut extra, value.extra.len())?;
    budget.work(value.extra.len())?;
    extra.extend_from_slice(&value.extra);
    Ok(SlotGroup {
        total: value.total,
        counts: value.counts,
        sums: value.sums,
        extra,
        charge: value.charge,
    })
}
fn adjust_slot_extra_charge(
    group: &mut SlotChange,
    extra_bytes: usize,
    state_bytes: &mut usize,
) -> Result<(), Error> {
    if group.new.total == i256::ZERO {
        return Ok(());
    }
    if group.old.total != i256::ZERO {
        *state_bytes = state_bytes
            .checked_sub(group.old_extra_bytes)
            .ok_or(Error::ByteLimit)?;
        group.new.charge = group
            .old
            .charge
            .checked_sub(group.old_extra_bytes)
            .ok_or(Error::ByteLimit)?;
    }
    *state_bytes = state_bytes
        .checked_add(extra_bytes)
        .ok_or(Error::ByteLimit)?;
    group.new.charge = group
        .new
        .charge
        .checked_add(extra_bytes)
        .ok_or(Error::ByteLimit)?;
    Ok(())
}

fn charge_slot_group(budget: &mut Budget, key: &Key, compact: bool) -> Result<(), Error> {
    budget.work(key.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
    let (allocated, numeric_count) = key_accounting(key)?;
    let bytes = allocated
        .checked_add(
            if compact {
                size_of::<(Key, CompactSlotGroup)>()
            } else {
                size_of::<(Key, SlotGroup)>()
            } + size_of::<usize>(),
        )
        .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(numeric_count)?))
        .ok_or(Error::WorkLimit)?;
    budget.work(bytes.checked_mul(PROBE_STEPS).ok_or(Error::WorkLimit)?)
}
fn charge_group(budget: &mut Budget, key: &Key) -> Result<(), Error> {
    charge_group_with_steps(budget, key, PROBE_STEPS)
}
fn charge_group_at_rows(budget: &mut Budget, key: &Key, rows: usize) -> Result<(), Error> {
    let steps = (usize::BITS - rows.leading_zeros()) as usize * 22;
    charge_group_with_steps(budget, key, steps)
}
fn charge_group_with_steps(budget: &mut Budget, key: &Key, steps: usize) -> Result<(), Error> {
    budget.work(key.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
    let (allocated, numeric_count) = key_accounting(key)?;
    charge_group_probe(budget, allocated, numeric_count, steps)
}
fn charge_group_probe(
    budget: &mut Budget,
    allocated: usize,
    numeric_count: usize,
    steps: usize,
) -> Result<(), Error> {
    let bytes = allocated
        .checked_add(size_of::<(Key, Group)>() + size_of::<usize>())
        .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(numeric_count)?))
        .ok_or(Error::WorkLimit)?;
    budget.work(bytes.checked_mul(steps).ok_or(Error::WorkLimit)?)
}
fn charge_wide_group(budget: &mut Budget, key: &Key) -> Result<(), Error> {
    budget.work(key.len().checked_add(1).ok_or(Error::WorkLimit)?)?;
    let (allocated, numeric_count) = key_accounting(key)?;
    let bytes = allocated
        .checked_add(size_of::<(Key, WideGroup)>() + size_of::<usize>())
        .and_then(|n| n.checked_add(rock_core::numeric_comparison_work_for_count(numeric_count)?))
        .ok_or(Error::WorkLimit)?;
    budget.work(bytes.checked_mul(PROBE_STEPS).ok_or(Error::WorkLimit)?)
}
fn narrow_wide_value(support: i256, sum: Wide, budget: &mut Budget) -> Result<Value, Error> {
    if support == i256::ZERO {
        return Ok(Value::Null);
    }
    budget.work(48)?;
    Ok(Value::BigInt(sum.to_i64().ok_or(Error::Overflow)?))
}
fn wide_value(scale: i16, support: i256, sum: Wide, budget: &mut Budget) -> Result<Value, Error> {
    if support == i256::ZERO {
        return Ok(Value::Null);
    }
    budget.work(8192)?;
    let bytes = 13 * size_of::<u32>();
    budget.bytes(bytes)?;
    let (limbs, len) = sum.decimal();
    let value =
        ScaledNumeric::try_from_limbs(&limbs[..len], sum.negative, scale).map_err(|e| match e {
            rock_core::scaled_numeric::NumericError::Allocation => Error::Allocation,
            _ => unreachable!("bounded coefficient and validated scale"),
        })?;
    budget.bytes(
        value
            .allocated_bytes()
            .ok_or(Error::ByteLimit)?
            .saturating_sub(bytes),
    )?;
    Ok(Value::Numeric(value))
}
fn decimal_value(scale: i16, count: i128, sum: i256, budget: &mut Budget) -> Result<Value, Error> {
    if count == 0 {
        Ok(Value::Null)
    } else {
        Ok(Value::Numeric(crate::avg_decimal::finalize(
            sum, count, scale, budget,
        )?))
    }
}
fn aggregate_value(
    sum_mode: bool,
    avg_mode: bool,
    scale: i16,
    count: i128,
    sum: i256,
) -> Result<Value, Error> {
    if sum_mode {
        Ok(if count == 0 {
            Value::Null
        } else if avg_mode {
            Value::Numeric(crate::avg::finalize(sum, count)?)
        } else {
            Value::Numeric(ScaledNumeric::new(sum, scale).expect("validated SUM scale"))
        })
    } else {
        Ok(Value::BigInt(
            i64::try_from(count).map_err(|_| Error::Overflow)?,
        ))
    }
}
// AVG display scale is observable even when two numeric values compare equal.
fn charge_projected_result_probe(
    budget: &mut Budget,
    row: &Row,
    avg: bool,
    rows: usize,
) -> Result<(), Error> {
    charge_result_probe_at_rows(budget, row, rows)?;
    if avg {
        // A value-equal AVG key performs a second bounded scan of both rows,
        // including each projected coefficient and scale.
        let extra = row
            .values()
            .len()
            .checked_mul(2 * size_of::<Value>())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error::WorkLimit)?;
        let steps = (usize::BITS - rows.leading_zeros()) as usize * 11;
        budget.work(extra.checked_mul(steps).ok_or(Error::WorkLimit)?)?;
    }
    Ok(())
}

fn output_changed(avg_mode: bool, old: &(Option<i64>, Value), new: &(Option<i64>, Value)) -> bool {
    if old.0 != new.0 {
        return true;
    }
    let (old, new) = (&old.1, &new.1);
    if let (true, Value::Numeric(a), Value::Numeric(b)) = (avg_mode, old, new) {
        a.scale() != b.scale() || a != b
    } else {
        old != new
    }
}
fn push_output(
    schema: &Schema,
    key: &Key,
    (paired_count, value): (Option<i64>, Value),
    weight: i64,
    output: &mut Vec<(Row, i64)>,
    output_bytes: &mut usize,
    budget: &mut Budget,
) -> Result<(), Error> {
    let mut values = Vec::new();
    budget.reserve(
        &mut values,
        key.len()
            .checked_add(1 + usize::from(paired_count.is_some()))
            .ok_or(Error::ByteLimit)?,
    )?;
    for value in key {
        values.push(clone_value(value, budget)?);
    }
    if let Some(count) = paired_count {
        values.push(Value::BigInt(count));
    }
    values.push(value);
    let row = Row::new(schema, values).expect("validated COUNT output");
    *output_bytes = output_bytes
        .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
        .ok_or(Error::ByteLimit)?;
    output.push((row, weight));
    Ok(())
}

fn contains_slot_avg(plan: &Plan) -> bool {
    match plan.node() {
        Node::OrderedAggregates { has_avg, .. } => *has_avg,
        Node::Project { input, .. } => contains_slot_avg(input),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn initial_scalar_read_reserves_a_second_row() {
        use super::*;
        use rock_core::{Field, LogicalType};
        let input = Schema::new(vec![Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let plan = Plan::count(
            Plan::source(RelationId(1), input),
            vec![],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let new = |bytes| {
            CountEngine::new(
                &plan,
                Limits {
                    input_rows: 1,
                    state_rows: 1,
                    output_rows: 1,
                    bytes,
                    work: 1_000_000,
                },
            )
            .unwrap()
        };
        let exact = new(1_000_000).plan_bytes + 2 * (size_of::<(Row, i64)>() + size_of::<Value>());
        let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
        let short = new(exact - 1);
        assert_eq!(short.current_results(), Err(Error::ByteLimit));
        assert_eq!(short.epoch(), Epoch(0));
        assert_eq!(short.output(), &[(zero.clone(), 1)]);
        assert_eq!(new(exact).current_results(), Ok(vec![(zero, 1)]));
    }

    #[test]
    fn read_accounts_for_the_retained_delta() {
        use super::*;
        use rock_core::{Field, LogicalType};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let plan = Plan::count(
            Plan::source(RelationId(1), schema.clone()),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let populate = |bytes| {
            let mut e = CountEngine::new(
                &plan,
                Limits {
                    input_rows: 1,
                    state_rows: 512,
                    output_rows: 128,
                    bytes,
                    work: 100_000_000,
                },
            )
            .unwrap();
            for i in 0..128 {
                let row = Row::new(&schema, vec![Value::BigInt(i)]).unwrap();
                e.apply(e.epoch(), RelationId(1), &vec![(row, 1)]).unwrap();
            }
            e
        };
        let probe = populate(4_000_000);
        let retained = probe.plan_bytes
            + probe.state_bytes
            + probe.output.capacity() * size_of::<(Row, i64)>()
            + probe
                .output
                .iter()
                .map(|(row, _)| row.allocated_bytes().unwrap())
                .sum::<usize>();
        assert!(probe.state_bytes > 0 && !probe.output.is_empty());
        assert_eq!(probe.retained_bytes(), Ok(retained));
        let batch = vec![(Row::new(&schema, vec![Value::BigInt(1)]).unwrap(), -1)];
        let input =
            batch.capacity() * size_of::<(Row, i64)>() + batch[0].0.allocated_bytes().unwrap();
        let admit = |bytes| {
            let mut budget = Budget {
                remaining_bytes: bytes,
                remaining_work: probe.limits.work,
            };
            probe.admit_epoch(Epoch(128), RelationId(1), &batch, &mut budget)?;
            Ok(budget.remaining_bytes)
        };
        assert_eq!(admit(retained + input), Ok(0));
        assert_eq!(admit(retained + input - 1), Err(Error::ByteLimit));
        let exact = retained + 128 * (size_of::<(Row, i64)>() + 2 * size_of::<Value>());
        let mut short = populate(exact - 1);
        let before = short.output().to_vec();
        assert!(matches!(short.current_results(), Err(Error::ByteLimit)));
        assert_eq!(short.epoch(), Epoch(128));
        assert_eq!(short.output(), before);
        let rows = populate(exact).current_results().unwrap();
        assert_eq!(rows.len(), 128);
        short.apply(Epoch(128), RelationId(1), &vec![]).unwrap();
        assert_eq!(short.current_results(), Ok(rows));
    }

    #[test]
    fn current_results_counts_visited_groups() {
        use super::*;
        use rock_core::{Field, LogicalType};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let plan = Plan::count(
            Plan::source(RelationId(1), schema.clone()),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 1_000_000,
            work: 10_000_000,
        };
        let mut engine = CountEngine::new(&plan, limits).unwrap();
        for (epoch, expected) in [(0, 0), (1, 1), (2, 2)] {
            crate::w1_observe::reset();
            assert_eq!(engine.current_results().unwrap().len(), expected);
            assert_eq!(crate::w1_observe::snapshot().visits, expected);
            if epoch < 2 {
                let row = Row::new(&schema, vec![Value::BigInt(epoch)]).unwrap();
                engine
                    .apply(Epoch(epoch as u64), RelationId(1), &vec![(row, 1)])
                    .unwrap();
            }
        }
    }

    #[test]
    fn projected_result_probes_use_retained_cardinality_past_output_limit() {
        use super::*;
        use rock_algebra::Projection;
        use rock_core::{Field, LogicalType};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let grouped = Plan::count(
            Plan::source(RelationId(1), schema.clone()),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let plan = Plan::project(
            grouped,
            vec![Projection {
                id: FieldId(1),
                name: "g".into(),
                expr: Expr::Column(FieldId(1)),
            }],
        )
        .unwrap();
        let limits = Limits {
            input_rows: 1,
            state_rows: 64,
            output_rows: 2,
            bytes: 1_000_000,
            work: 10_000_000,
        };
        let populate = |count| {
            let mut engine = CountEngine::new(&plan, limits).unwrap();
            for value in 0..count {
                let row = Row::new(&schema, vec![Value::BigInt(value)]).unwrap();
                engine
                    .apply(Epoch(value as u64), RelationId(1), &vec![(row, 1)])
                    .unwrap();
                assert_eq!(engine.output().len(), 1);
            }
            engine
        };
        let output = |engine: &CountEngine<'_>| {
            Row::new(
                engine.plan.schema(),
                vec![Value::BigInt(99), Value::BigInt(1)],
            )
            .unwrap()
        };
        let used = |engine: &CountEngine<'_>| {
            let row = output(engine);
            let bytes = row.allocated_bytes().unwrap();
            let mut budget = Budget {
                remaining_bytes: usize::MAX,
                remaining_work: usize::MAX,
            };
            engine
                .prepare_result_output(
                    vec![(row, 1)],
                    bytes,
                    (engine.state_rows, engine.state_rows, engine.state_bytes),
                    &mut budget,
                )
                .unwrap();
            usize::MAX - budget.remaining_work
        };
        let small = populate(1);
        let large = populate(16);
        assert_eq!(small.results.len(), 1);
        assert_eq!(large.results.len(), 16);
        assert!(large.results.len() > limits.output_rows);
        let small_work = used(&small);
        let large_work = used(&large);
        assert!(large_work > small_work);

        let row = output(&large);
        let bytes = row.allocated_bytes().unwrap();
        let state = (large.state_rows, large.state_rows, large.state_bytes);
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: large_work - 1,
        };
        assert!(matches!(
            large.prepare_result_output(vec![(row.clone(), 1)], bytes, state, &mut budget),
            Err(Error::WorkLimit)
        ));
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: large_work,
        };
        assert!(
            large
                .prepare_result_output(vec![(row, 1)], bytes, state, &mut budget)
                .is_ok()
        );
    }

    #[test]
    fn avg_representation_probe_requires_additional_work() {
        use super::*;
        use rock_core::{Field, LogicalType, NumericInteger};
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "a".into(),
                data_type: LogicalType::Numeric,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "b".into(),
                data_type: LogicalType::Numeric,
                nullable: false,
            },
        ])
        .unwrap();
        let value = Value::Numeric(ScaledNumeric::new(NumericInteger::from(123), 2).unwrap());
        let row = Row::new(&schema, vec![value.clone(), value]).unwrap();
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };
        charge_result_probe_at_rows(&mut budget, &row, 1).unwrap();
        let ordinary = usize::MAX - budget.remaining_work;
        let mut budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: ordinary,
        };
        assert_eq!(
            charge_projected_result_probe(&mut budget, &row, true, 1),
            Err(Error::WorkLimit)
        );
    }

    #[test]
    fn numeric_work_rejection_leaves_source_unchanged() {
        use super::*;
        use rock_algebra::Projection;
        use rock_core::{Field, LogicalType, NumericInteger, scaled_numeric::ScaledNumeric};
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "g".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "n".into(),
                data_type: LogicalType::Numeric,
                nullable: false,
            },
        ])
        .unwrap();
        let count = Plan::count(
            Plan::source(RelationId(1), schema.clone()),
            vec![FieldId(1)],
            Some(Expr::Column(FieldId(2))),
            FieldId(3),
            "n".into(),
        )
        .unwrap();
        let plan = Plan::project(
            count,
            vec![Projection {
                id: FieldId(4),
                name: "n".into(),
                expr: Expr::Column(FieldId(3)),
            }],
        )
        .unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 1_000_000,
            work: 1_000_000,
        };
        let mut engine = CountEngine::new(&plan, limits).unwrap();
        engine.limits.work = 1;
        let row = Row::new(
            &schema,
            vec![
                Value::BigInt(1),
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(1), 0).unwrap()),
            ],
        )
        .unwrap();
        assert_eq!(
            engine.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)]),
            Err(Error::WorkLimit)
        );
        assert_eq!(engine.epoch(), Epoch(0));
        engine.limits.work = usize::MAX / 4;
        assert!(
            engine
                .apply(Epoch(0), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            engine.apply(Epoch(1), RelationId(1), &vec![(row, -1)]),
            Err(Error::InvalidMultiplicity)
        );
    }

    #[test]
    fn excluded_numeric_source_row_still_charges_comparison_work() {
        use super::*;
        use rock_core::{Field, LogicalType, NumericInteger, scaled_numeric::ScaledNumeric};
        let numeric_schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let integer_schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let plan = |schema: Schema| {
            Plan::count(
                Plan::filter(
                    Plan::source(RelationId(1), schema),
                    Expr::Literal {
                        value: Value::Boolean(false),
                        data_type: LogicalType::Boolean,
                    },
                )
                .unwrap(),
                vec![],
                None,
                FieldId(2),
                "n".into(),
            )
            .unwrap()
        };
        let numeric_plan = plan(numeric_schema.clone());
        let integer_plan = plan(integer_schema.clone());
        let numeric_row = |coefficient, scale| {
            Row::new(
                &numeric_schema,
                vec![Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
                )],
            )
            .unwrap()
        };
        let integer_row = |value| Row::new(&integer_schema, vec![Value::BigInt(value)]).unwrap();
        let numeric_before: Vec<_> = (1..=8).map(|n| numeric_row(n, 0)).collect();
        let integer_before: Vec<_> = (1..=8).map(integer_row).collect();
        let numeric_target = numeric_row(100, 2);
        let integer_target = integer_row(1);
        let limits = Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 1_000_000,
            work: 10_000_000,
        };
        let minimum_work = |plan: &Plan, before: &[Row], target: &Row| {
            let mut low = 0;
            let mut high = limits.work;
            while low < high {
                let work = low + (high - low) / 2;
                let mut engine = CountEngine::new(plan, limits).unwrap();
                engine
                    .apply(
                        Epoch(0),
                        RelationId(1),
                        &before.iter().cloned().map(|row| (row, 1)).collect(),
                    )
                    .unwrap();
                engine.limits.work = work;
                if engine
                    .apply(Epoch(1), RelationId(1), &vec![(target.clone(), 1)])
                    .is_ok()
                {
                    high = work;
                } else {
                    low = work + 1;
                }
            }
            low
        };
        let numeric_work = minimum_work(&numeric_plan, &numeric_before, &numeric_target);
        let integer_work = minimum_work(&integer_plan, &integer_before, &integer_target);
        assert!(numeric_work > integer_work);

        let mut numeric = CountEngine::new(&numeric_plan, limits).unwrap();
        numeric
            .apply(
                Epoch(0),
                RelationId(1),
                &numeric_before.iter().cloned().map(|row| (row, 1)).collect(),
            )
            .unwrap();
        numeric.limits.work = numeric_work - 1;
        assert_eq!(
            numeric.apply(Epoch(1), RelationId(1), &vec![(numeric_target.clone(), 1)]),
            Err(Error::WorkLimit)
        );
        assert_eq!(numeric.epoch(), Epoch(1));
        numeric.limits.work = limits.work;
        assert!(
            numeric
                .apply(Epoch(1), RelationId(1), &vec![(numeric_target, 1)])
                .unwrap()
                .is_empty()
        );
        let mut integer = CountEngine::new(&integer_plan, limits).unwrap();
        integer
            .apply(
                Epoch(0),
                RelationId(1),
                &integer_before.iter().cloned().map(|row| (row, 1)).collect(),
            )
            .unwrap();
        integer.limits.work = numeric_work - 1;
        assert!(
            integer
                .apply(Epoch(1), RelationId(1), &vec![(integer_target, 1)])
                .is_ok()
        );

        let mut numeric_budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };
        charge_probe(&mut numeric_budget, &Vec::new(), &numeric_row(100, 2), 8).unwrap();
        let numeric_charge = usize::MAX - numeric_budget.remaining_work;
        let mut integer_budget = Budget {
            remaining_bytes: usize::MAX,
            remaining_work: usize::MAX,
        };
        charge_probe(&mut integer_budget, &Vec::new(), &integer_row(1), 8).unwrap();
        let integer_charge = usize::MAX - integer_budget.remaining_work;
        let bytes_delta = numeric_row(100, 2).allocated_bytes().unwrap()
            - integer_row(1).allocated_bytes().unwrap();
        let comparison = rock_core::numeric_comparison_work_for_count(1).unwrap();
        let steps = (usize::BITS - 8usize.leading_zeros()) as usize * 22;
        assert_eq!(
            numeric_charge - integer_charge,
            (bytes_delta + comparison) * steps
        );
    }
    #[test]
    fn projected_multiplicity_overflow_does_not_commit() {
        use super::*;
        use rock_algebra::Projection;
        use rock_core::{Field, LogicalType};
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let count = Plan::count(
            Plan::source(RelationId(1), schema.clone()),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let plan = Plan::project(
            count,
            vec![Projection {
                id: FieldId(3),
                name: "n".into(),
                expr: Expr::Column(FieldId(2)),
            }],
        )
        .unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 1_000_000,
            work: 10_000_000,
        };
        let mut engine = CountEngine::new(&plan, limits).unwrap();
        let result = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
        let charge = RESULT_NODE + result.allocated_bytes().unwrap();
        engine.results.insert(
            result.clone(),
            Stored {
                count: i64::MAX,
                charge,
            },
        );
        engine.state_rows = 1;
        engine.state_bytes = charge;
        let input = Row::new(&schema, vec![Value::BigInt(9)]).unwrap();
        assert_eq!(
            engine.apply(Epoch(0), RelationId(1), &vec![(input, 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(engine.epoch(), Epoch(0));
        assert_eq!(engine.results[&result].count, i64::MAX);
        assert!(
            engine
                .apply(Epoch(0), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn projection_schema_scan_is_admitted_before_visiting_fields() {
        use super::*;
        let schema = Schema::new(vec![rock_core::Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: rock_core::LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let count = Plan::count(
            Plan::source(RelationId(1), schema),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let projections = (0..64)
            .map(|i| rock_algebra::Projection {
                id: FieldId(i),
                name: "wide".into(),
                expr: Expr::Column(if i % 2 == 0 { FieldId(1) } else { FieldId(2) }),
            })
            .collect();
        let plan = Plan::project(count, projections).unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 8,
            output_rows: 8,
            bytes: size_of::<Plan>(),
            work: 0,
        };
        assert!(matches!(
            CountEngine::new(&plan, limits),
            Err(Error::WorkLimit)
        ));
    }
    #[test]
    fn join_group_support_above_i128_retains_null_group() {
        use super::*;
        let left = Schema::new(vec![rock_core::Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: rock_core::LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let right = Schema::new(vec![
            rock_core::Field {
                id: FieldId(2),
                name: "k".into(),
                data_type: rock_core::LogicalType::BigInt,
                nullable: false,
            },
            rock_core::Field {
                id: FieldId(3),
                name: "v".into(),
                data_type: rock_core::LogicalType::BigInt,
                nullable: true,
            },
        ])
        .unwrap();
        let join = Plan::inner_join(
            Plan::source(RelationId(1), left),
            Plan::source(RelationId(2), right),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap();
        let plan = Plan::count(
            join,
            vec![FieldId(1)],
            Some(Expr::Column(FieldId(3))),
            FieldId(4),
            "n".into(),
        )
        .unwrap();
        let limits = Limits {
            input_rows: 10,
            state_rows: 10,
            output_rows: 10,
            bytes: 1_000_000,
            work: 1_000_000,
        };
        let mut engine = CountEngine::new_inner(&plan, limits, true).unwrap();
        let key = vec![Value::BigInt(1)];
        let support: i256 = "170141183460469231731687303715884105728".parse().unwrap();
        let charge = GROUP_NODE + key_bytes(&key).unwrap();
        engine.groups.insert(
            key.clone(),
            Group {
                total: support,
                count: 0,
                sum: i256::ZERO,
                charge,
            },
        );
        engine.state_rows = 1;
        engine.state_bytes = charge;
        let Node::Count { input, .. } = plan.node() else {
            panic!()
        };
        let joined = Row::new(
            input.schema(),
            vec![Value::BigInt(1), Value::BigInt(1), Value::Null],
        )
        .unwrap();
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        budget.bytes(engine.retained_bytes().unwrap()).unwrap();
        let prepared = engine
            .prepare_contribution_epoch(
                Epoch(0),
                &[Change {
                    row: joined,
                    weight: -1,
                }],
                input,
                &mut budget,
            )
            .unwrap();
        engine.commit_epoch(prepared);
        assert!(engine.output().is_empty());
        assert_eq!(
            engine.groups[&key].total,
            "170141183460469231731687303715884105727"
                .parse::<i256>()
                .unwrap()
        );
        assert_eq!(engine.epoch(), Epoch(1));
    }
    #[test]
    fn maximum_supported_row_union_fits_widened_support() {
        let max_support = u128::from(u64::MAX) * u128::from(i64::MAX as u64);
        assert!(max_support < i128::MAX as u128);
    }
}
