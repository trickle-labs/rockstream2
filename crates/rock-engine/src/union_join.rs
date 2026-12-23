//! Indexed physical preimages and role indexes for a UNION feeding a join.
use crate::join::{self, EpochInputs, JoinEpoch, PreparedResult, RESULT_NODE, Store};
use crate::{Budget, Change, Error, Limits, inspect_linear_source, sort_changes};
use arrow_buffer::i256;
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, FieldId, LogicalType, RelationId, Row, Schema};
use std::{collections::BTreeMap, mem::size_of};

struct Source<'a> {
    id: RelationId,
    schema: &'a Schema,
    store: Store,
}
struct Role<'a> {
    plan: &'a Plan,
    source: usize,
    keys: Vec<usize>,
    store: Store,
}
pub(super) struct RoleState<'a> {
    sources: Vec<Source<'a>>,
    roles: [Role<'a>; 3],
}

impl RoleState<'_> {
    // COUNT is qualified only when each join key traces through column-only
    // projections to the physical source. Other computed keys remain fenced.
    pub(super) fn count_keys_are_columns(&self, budget: &mut Budget) -> Result<bool, Error> {
        for role in &self.roles {
            for &index in &role.keys {
                let mut field = role.plan.schema().fields()[index].id;
                let mut plan = role.plan;
                let mut depth = 0;
                loop {
                    if depth >= crate::MAX_DEPTH {
                        return Err(Error::WorkLimit);
                    }
                    budget.work(1)?;
                    match plan.node() {
                        Node::Source(_) => {
                            budget.work(plan.schema().fields().len())?;
                            if !plan.schema().fields().iter().any(|f| f.id == field) {
                                return Ok(false);
                            }
                            break;
                        }
                        Node::Filter { input, .. } => plan = input,
                        Node::Project { input, expressions } => {
                            budget.work(expressions.len())?;
                            let Some(projection) = expressions.iter().find(|p| p.id == field)
                            else {
                                return Ok(false);
                            };
                            let rock_algebra::Expr::Column(id) = projection.expr else {
                                return Ok(false);
                            };
                            field = id;
                            plan = input;
                        }
                        _ => return Ok(false),
                    }
                    depth += 1;
                }
            }
        }
        Ok(true)
    }
}

impl<'a> RoleState<'a> {
    pub(super) fn new(plan: &'a Plan, limits: Limits) -> Result<(Self, usize, usize), Error> {
        let Node::InnerJoin { left, right, keys } = plan.node() else {
            return Err(Error::UnsupportedPlan);
        };
        let Node::UnionAll {
            left: first,
            right: second,
        } = left.node()
        else {
            return Err(Error::UnsupportedPlan);
        };
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        join::inspect_composed_plan(plan, &mut budget)?;
        join::inspect_composed_plan(left, &mut budget)?;
        budget.bytes(
            keys.capacity()
                .checked_mul(size_of::<(FieldId, FieldId)>())
                .ok_or(Error::ByteLimit)?,
        )?;
        let plans = [first.as_ref(), second.as_ref(), right.as_ref()];
        let mut sources: Vec<Source<'a>> = Vec::new();
        budget.reserve(&mut sources, 2)?;
        let mut sources_for_roles = [0; 3];
        for (i, role) in plans.iter().enumerate() {
            let (id, schema, _) = inspect_linear_source(role, &mut budget)?;
            // Current indexed preimage state has no representation witness.
            budget.work(schema.fields().len())?;
            if schema
                .fields()
                .iter()
                .any(|f| f.data_type == LogicalType::Numeric)
            {
                return Err(Error::UnsupportedPlan);
            }
            if let Some((index, existing)) = sources.iter().enumerate().find(|(_, s)| s.id == id) {
                // Charge field traversal before measuring backing; its capacity
                // bounds the bytes examined by structural schema equality.
                budget.work(schema.fields().len())?;
                budget.work(schema.allocated_bytes().ok_or(Error::WorkLimit)?)?;
                if existing.schema != schema {
                    return Err(Error::UnsupportedPlan);
                }
                sources_for_roles[i] = index;
            } else {
                if sources.len() == 2 {
                    return Err(Error::UnsupportedPlan);
                }
                sources_for_roles[i] = sources.len();
                sources.push(Source {
                    id,
                    schema,
                    store: Store::new(),
                });
            }
        }
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        budget.reserve(&mut left_keys, keys.len())?;
        budget.reserve(&mut right_keys, keys.len())?;
        for (l, r) in keys {
            budget.work(
                left.schema()
                    .fields()
                    .len()
                    .checked_add(right.schema().fields().len())
                    .ok_or(Error::WorkLimit)?,
            )?;
            left_keys.push(
                left.schema()
                    .fields()
                    .iter()
                    .position(|f| f.id == *l)
                    .expect("validated join key"),
            );
            right_keys.push(
                right
                    .schema()
                    .fields()
                    .iter()
                    .position(|f| f.id == *r)
                    .expect("validated join key"),
            );
        }
        let mut second_keys = Vec::new();
        budget.reserve(&mut second_keys, left_keys.len())?;
        second_keys.extend_from_slice(&left_keys);
        let roles = [
            Role {
                plan: plans[0],
                source: sources_for_roles[0],
                keys: left_keys,
                store: Store::new(),
            },
            Role {
                plan: plans[1],
                source: sources_for_roles[1],
                keys: second_keys,
                store: Store::new(),
            },
            Role {
                plan: plans[2],
                source: sources_for_roles[2],
                keys: right_keys,
                store: Store::new(),
            },
        ];
        Ok((
            RoleState { sources, roles },
            limits.bytes - budget.remaining_bytes,
            limits.work - budget.remaining_work,
        ))
    }
}

/// A UNION ALL feeding one inner join. NUMERIC sources remain fenced.
pub struct UnionJoinEngine<'a>(pub(super) join::JoinEngine<'a>);
impl<'a> UnionJoinEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        if matches!(plan.node(), Node::InnerJoin { left, .. } if matches!(left.node(), Node::UnionAll { .. }))
        {
            return join::JoinEngine::new_roles(plan, limits).map(Self);
        }
        let Node::Project { input, expressions } = plan.node() else {
            return Err(Error::UnsupportedPlan);
        };
        if !matches!(input.node(), Node::InnerJoin { left, .. } if matches!(left.node(), Node::UnionAll { .. }))
        {
            return Err(Error::UnsupportedPlan);
        }
        let mut engine = join::JoinEngine::new_for_count(plan, limits, true)?;
        let work = engine
            .plan_work
            .checked_add(expressions.len())
            .ok_or(Error::WorkLimit)?;
        if work > limits.work {
            return Err(Error::WorkLimit);
        }
        if !expressions
            .iter()
            .all(|item| matches!(item.expr, rock_algebra::Expr::Column(_)))
        {
            return Err(Error::UnsupportedPlan);
        }
        engine.plan_work = work;
        Ok(Self(engine))
    }
    pub fn epoch(&self) -> Epoch {
        self.0.epoch()
    }
    pub fn output(&self) -> &[(Row, i64)] {
        &self.0.output
    }
    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<&[(Row, i64)], Error> {
        let mut budget = Budget {
            remaining_bytes: self.0.limits.bytes,
            remaining_work: self.0.limits.work,
        };
        let prepared = self
            .0
            .prepare_role_sources(epoch, batches, &mut budget, false)?;
        #[cfg(test)]
        {
            self.0.last_work = self.0.limits.work - budget.remaining_work;
            self.0.last_bytes = self.0.limits.bytes - budget.remaining_bytes;
        }
        self.0.commit_epoch(prepared);
        Ok(&self.0.output)
    }
}
#[cfg(test)]
impl<'a> std::ops::Deref for UnionJoinEngine<'a> {
    type Target = join::JoinEngine<'a>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
#[cfg(test)]
impl std::ops::DerefMut for UnionJoinEngine<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
impl RoleState<'_> {
    #[cfg(any(test, rockstream_w1_ladder))]
    pub(super) fn scan_rows(&self, copy: bool) {
        for store in self
            .sources
            .iter()
            .map(|s| &s.store)
            .chain(self.roles.iter().map(|r| &r.store))
        {
            for bucket in store.entries.values() {
                for (row, stored) in bucket {
                    if copy {
                        std::hint::black_box(row.clone());
                    } else {
                        std::hint::black_box(stored.multiplicity());
                    }
                }
            }
        }
    }
    pub(super) fn commit(&mut self, physical: Vec<join::Pending>, roles: Vec<join::Pending>) {
        for (source, pending) in self.sources.iter_mut().zip(physical) {
            source.store.commit(pending);
        }
        for (role, pending) in self.roles.iter_mut().zip(roles) {
            role.store.commit(pending);
        }
    }
}
impl<'a> join::JoinEngine<'a> {
    pub(super) fn new_roles(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        let budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        Self::new_roles_prepared(plan, plan, limits, budget)
    }
    pub(super) fn new_roles_prepared(
        plan: &'a Plan,
        join: &'a Plan,
        limits: Limits,
        mut budget: Budget,
    ) -> Result<Self, Error> {
        let role_limits = Limits {
            bytes: budget.remaining_bytes,
            work: budget.remaining_work,
            ..limits
        };
        let (role_state, role_bytes, role_work) = RoleState::new(join, role_limits)?;
        budget.bytes(role_bytes)?;
        budget.work(role_work)?;
        let first = &role_state.sources[0];
        let second = role_state.sources.get(1).unwrap_or(first);
        let (left_id, right_id, left_schema, right_schema) =
            (first.id, second.id, first.schema, second.schema);
        // Admit the sole role-state backing before allocating it.
        let mut role_states = Vec::new();
        budget.reserve(&mut role_states, 1)?;
        role_states.push(role_state);
        let plan_bytes = limits.bytes - budget.remaining_bytes;
        let plan_work = limits.work - budget.remaining_work;
        Ok(Self {
            upstream: None,
            role_state: role_states,
            result_bytes: 0,
            plan,
            join,
            result: BTreeMap::new(),
            left_id,
            right_id,
            left_schema,
            right_schema,
            left_keys: Vec::new(),
            right_keys: Vec::new(),
            left_derived: false,
            right_derived: false,
            left_chain: false,
            right_chain: false,
            lossy: true,
            physical_left: Store::new(),
            physical_right: Store::new(),
            limits,
            epoch: Epoch(0),
            left: BTreeMap::new(),
            right: BTreeMap::new(),
            state_rows: 0,
            state_bytes: 0,
            plan_bytes,
            plan_work,
            has_computed_key: false,
            count_computed_unsupported: false,
            output: Vec::new(),
            output_bytes: 0,
            #[cfg(test)]
            last_work: 0,
            #[cfg(test)]
            last_bytes: 0,
        })
    }
    pub(super) fn prepare_role_sources(
        &self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
        budget: &mut Budget,
        for_reducer: bool,
    ) -> Result<JoinEpoch, Error> {
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let next = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        if batches.len() != self.role_state.first().expect("role state").sources.len() {
            return Err(Error::WrongSource);
        }
        let mut input_len = 0usize;
        for source in &self.role_state.first().expect("role state").sources {
            let batch = batches
                .iter()
                .find(|(id, _)| *id == source.id)
                .map(|(_, rows)| *rows)
                .ok_or(Error::WrongSource)?;
            input_len = input_len
                .checked_add(batch.len())
                .ok_or(Error::InputLimit)?;
        }
        if input_len > self.limits.input_rows {
            return Err(Error::InputLimit);
        }
        let mut ordered: Vec<&Vec<(Row, i64)>> = Vec::new();
        // At most two caller-owned batch references; backing is admitted below.
        budget.bytes(self.plan_bytes)?;
        budget.bytes(self.result_bytes)?;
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
        budget.reserve(
            &mut ordered,
            self.role_state.first().expect("role state").sources.len(),
        )?;
        for source in &self.role_state.first().expect("role state").sources {
            let batch = batches
                .iter()
                .find(|(id, _)| *id == source.id)
                .map(|(_, rows)| *rows)
                .ok_or(Error::WrongSource)?;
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
            budget.bytes(source.store.bytes)?;
            ordered.push(batch);
        }
        for role in &self.role_state.first().expect("role state").roles {
            budget.bytes(role.store.bytes)?;
        }
        let mut physical = Vec::new();
        budget.reserve(
            &mut physical,
            self.role_state.first().expect("role state").sources.len(),
        )?;
        // Every physical source is fully validated before any role expression.
        for (source, batch) in self
            .role_state
            .first()
            .expect("role state")
            .sources
            .iter()
            .zip(ordered)
        {
            physical.push(
                source
                    .store
                    .prepare(batch, source.schema, &[], None, budget)?,
            );
        }
        let mut role_pending = Vec::new();
        budget.reserve(
            &mut role_pending,
            self.role_state.first().expect("role state").roles.len(),
        )?;
        for role in &self.role_state.first().expect("role state").roles {
            let source = &self.role_state.first().expect("role state").sources[role.source];
            let source_pending = &physical[role.source];
            // Evaluate unmatched changes before preparing this role.
            let eligible = join::eligible_changes(source_pending, role.plan, budget)?;
            role_pending.push(role.store.prepare(
                &eligible,
                source.schema,
                &role.keys,
                Some(role.plan),
                budget,
            )?);
        }
        let mut peak = self.result.len();
        let mut state_rows = self.result.len();
        let mut state_bytes = 0usize;
        budget.work(
            physical
                .len()
                .checked_add(role_pending.len())
                .ok_or(Error::WorkLimit)?,
        )?;
        for pending in physical.iter().chain(&role_pending) {
            peak = peak.checked_add(pending.peak).ok_or(Error::StateLimit)?;
            state_rows = state_rows
                .checked_add(pending.rows)
                .ok_or(Error::StateLimit)?;
            state_bytes = state_bytes
                .checked_add(pending.bytes)
                .ok_or(Error::ByteLimit)?;
        }
        if peak > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let mut changes: Vec<Change> = Vec::new();
        let projected = !std::ptr::eq(self.plan, self.join);
        for branch in 0..2 {
            let left_role = &self.role_state.first().expect("role state").roles[branch];
            let right_role = &self.role_state.first().expect("role state").roles[2];
            join::visit_changed_pairs(
                &role_pending[branch].items,
                &role_pending[2].items,
                &left_role.store.entries,
                &right_role.store.entries,
                self.limits.state_rows,
                budget,
                |p, other, counts, left_change, budget| {
                    join::emit_role_pair::<true>(
                        if for_reducer || projected {
                            self.join
                        } else {
                            self.plan
                        },
                        left_role.plan,
                        right_role.plan,
                        p,
                        other,
                        counts,
                        left_change,
                        &mut changes,
                        budget,
                        true,
                        (true, true),
                        None,
                    )
                },
            )?;
        }
        if for_reducer {
            // Cancel exact joined rows before any fallible COUNT argument/filter.
            // Keep the original i128 terms: grouped support may exceed i128.
            let delta = join::transform_wide_groups(self.join, changes, budget)?;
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
                inputs: EpochInputs::Roles {
                    physical,
                    roles: role_pending,
                    result_bytes: self.result_bytes,
                },
                upstream: None,
                result: Vec::new(),
                state_rows,
                peak_rows: peak,
                state_bytes: state_bytes
                    .checked_add(self.result_bytes)
                    .ok_or(Error::ByteLimit)?,
                output: Vec::new(),
                reducer_delta: delta,
                output_bytes: 0,
                next,
            });
        }
        if projected {
            changes = crate::ordered_stages::apply(self.plan, changes, budget)?;
        }
        // Each raw pair term is at most M². A checked Vec can hold at most
        // usize::MAX terms, so signed prefixes fit i256 (<2^190 on <=64-bit).
        sort_changes(&mut changes, budget, false)?;
        let mut result_changes = Vec::new();
        budget.reserve(&mut result_changes, changes.len())?;
        let mut output = Vec::new();
        budget.reserve(&mut output, changes.len())?;
        let mut output_bytes = 0usize;
        let mut result_bytes = self.result_bytes;
        let mut iter = changes.into_iter().peekable();
        while let Some((row, weight)) = join::next_wide_group(&mut iter, budget)? {
            join::charge_result_probe(budget, &row)?;
            let stored = self.result.get(&row);
            let old = stored.map_or(0, |s| s.count);
            let new = i256::from(old).checked_add(weight).ok_or(Error::Overflow)?;
            if new < i256::ZERO {
                return Err(Error::InvalidMultiplicity);
            }
            let new = new
                .to_i128()
                .and_then(|n| i64::try_from(n).ok())
                .ok_or(Error::Overflow)?;
            let delta = weight
                .to_i128()
                .and_then(|n| i64::try_from(n).ok())
                .ok_or(Error::Overflow)?;
            let charge = if old == 0 {
                let charge = RESULT_NODE
                    .checked_add(row.allocated_bytes().ok_or(Error::ByteLimit)?)
                    .ok_or(Error::ByteLimit)?;
                budget.bytes(charge)?;
                result_bytes = result_bytes.checked_add(charge).ok_or(Error::ByteLimit)?;
                peak = peak.checked_add(1).ok_or(Error::StateLimit)?;
                state_rows = state_rows.checked_add(1).ok_or(Error::StateLimit)?;
                charge
            } else {
                let charge = stored.expect("existing result").charge;
                if new == 0 {
                    result_bytes = result_bytes.checked_sub(charge).ok_or(Error::ByteLimit)?;
                    state_rows = state_rows.checked_sub(1).ok_or(Error::StateLimit)?;
                    budget.work(charge)?;
                }
                charge
            };
            join::charge_result_probe(budget, &row)?;
            let output_row = budget.copy_row(&row)?;
            output_bytes = output_bytes
                .checked_add(output_row.allocated_bytes().ok_or(Error::ByteLimit)?)
                .ok_or(Error::ByteLimit)?;
            output.push((output_row, delta));
            result_changes.push(PreparedResult {
                row,
                old,
                new,
                charge,
            });
        }
        if output.len() > self.limits.output_rows {
            return Err(Error::OutputLimit);
        }
        if peak > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        Ok(JoinEpoch {
            inputs: EpochInputs::Roles {
                physical,
                roles: role_pending,
                result_bytes,
            },
            upstream: None,
            result: result_changes,
            state_rows,
            peak_rows: peak,
            state_bytes: state_bytes
                .checked_add(result_bytes)
                .ok_or(Error::ByteLimit)?,
            output,
            reducer_delta: Vec::new(),
            output_bytes,
            next,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rock_algebra::{Expr, Projection};
    use rock_core::{Field, Value};
    fn field(id: u64, ty: LogicalType) -> Field {
        Field {
            id: FieldId(id),
            name: format!("f{id}"),
            data_type: ty,
            nullable: false,
        }
    }
    #[test]
    fn repeated_source_schema_comparison_charges_long_names() {
        let plan = |length: usize| {
            let schema = Schema::new(vec![Field {
                id: FieldId(1),
                name: format!("{}z", "a".repeat(length)),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap();
            let source = Plan::source(RelationId(1), schema);
            let union = Plan::union_all(source.clone(), source.clone()).unwrap();
            let right = Plan::project(
                source,
                vec![Projection {
                    id: FieldId(2),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                }],
            )
            .unwrap();
            Plan::inner_join(union, right, vec![(FieldId(1), FieldId(2))]).unwrap()
        };
        let limits = Limits {
            input_rows: 8,
            state_rows: 64,
            output_rows: 8,
            bytes: 4_000_000,
            work: 1_000_000,
        };
        let minimum = |p: &Plan| {
            let (mut lo, mut hi) = (0, limits.work);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if UnionJoinEngine::new(
                    p,
                    Limits {
                        work: mid,
                        ..limits
                    },
                )
                .is_ok()
                {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            lo
        };
        let short = plan(0);
        let long = plan(4096);
        let short_work = minimum(&short);
        let long_work = minimum(&long);
        assert!(
            long_work >= short_work + 8192,
            "short={short_work}, long={long_work}"
        );
        assert!(
            UnionJoinEngine::new(
                &short,
                Limits {
                    work: short_work + 4096,
                    ..limits
                }
            )
            .is_ok()
        );
        assert!(matches!(
            UnionJoinEngine::new(
                &long,
                Limits {
                    work: short_work + 4096,
                    ..limits
                }
            ),
            Err(Error::WorkLimit)
        ));
    }
    #[test]
    fn complete_epoch_ignores_excluded_same_key_rows_for_work() {
        let left = Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::Boolean),
            field(3, LogicalType::BigInt),
        ])
        .unwrap();
        let right = Schema::new(vec![
            field(4, LogicalType::BigInt),
            field(5, LogicalType::Boolean),
            field(6, LogicalType::BigInt),
        ])
        .unwrap();
        let lsource = Plan::source(RelationId(1), left.clone());
        let rsource = Plan::source(RelationId(2), right.clone());
        let active = Plan::filter(lsource, Expr::Column(FieldId(2))).unwrap();
        let union = Plan::union_all(active, rsource.clone()).unwrap();
        let project = Plan::project(
            rsource,
            vec![
                Projection {
                    id: FieldId(10),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(4)),
                },
                Projection {
                    id: FieldId(11),
                    name: "p".into(),
                    expr: Expr::Column(FieldId(5)),
                },
                Projection {
                    id: FieldId(12),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(6)),
                },
            ],
        )
        .unwrap();
        let plan = Plan::inner_join(union, project, vec![(FieldId(1), FieldId(10))]).unwrap();
        let bounds = Limits {
            input_rows: 256,
            state_rows: 2048,
            output_rows: 64,
            bytes: 50_000_000,
            work: 500_000_000,
        };
        let lr = |active, v| {
            Row::new(
                &left,
                vec![Value::BigInt(7), Value::Boolean(active), Value::BigInt(v)],
            )
            .unwrap()
        };
        let rr = Row::new(
            &right,
            vec![Value::BigInt(7), Value::Boolean(true), Value::BigInt(10)],
        )
        .unwrap();
        let first = Row::new(
            plan.schema(),
            vec![
                Value::BigInt(7),
                Value::Boolean(true),
                Value::BigInt(10),
                Value::BigInt(7),
                Value::Boolean(true),
                Value::BigInt(10),
            ],
        )
        .unwrap();
        let second = Row::new(
            plan.schema(),
            vec![
                Value::BigInt(7),
                Value::Boolean(true),
                Value::BigInt(20),
                Value::BigInt(7),
                Value::Boolean(true),
                Value::BigInt(10),
            ],
        )
        .unwrap();
        let mut measured = Vec::new();
        for n in [1, 10, 100] {
            let mut e = UnionJoinEngine::new(&plan, bounds).unwrap();
            let excluded: Vec<_> = (0..n).map(|i| (lr(false, i), 1)).collect();
            let seed = vec![(rr.clone(), 1)];
            assert_eq!(
                e.apply_sources(
                    Epoch(0),
                    &[(RelationId(1), &excluded), (RelationId(2), &seed)]
                )
                .unwrap(),
                &[(first.clone(), 1)]
            );
            let change_l = vec![(lr(true, 20), 2)];
            let change_r = vec![(rr.clone(), 1)];
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &change_l), (RelationId(2), &change_r)]
                )
                .unwrap(),
                &[(first.clone(), 3), (second.clone(), 4)]
            );
            measured.push(e.last_work);
            // Full raw expected output bag: the unchanged seed plus its emitted delta.
            let mut bag = BTreeMap::from([(first.clone(), 1i64)]);
            for (row, weight) in e.output() {
                *bag.entry(row.clone()).or_default() += weight;
            }
            assert_eq!(
                bag,
                BTreeMap::from([(first.clone(), 4), (second.clone(), 4)])
            );
            if n == 10 {
                for case in 0..4 {
                    let mut retry = UnionJoinEngine::new(&plan, bounds).unwrap();
                    retry
                        .apply_sources(
                            Epoch(0),
                            &[(RelationId(1), &excluded), (RelationId(2), &seed)],
                        )
                        .unwrap();
                    let prior = retry.output().to_vec();
                    let expected = match case {
                        0 => {
                            retry.limits.work = e.last_work - 1;
                            Error::WorkLimit
                        }
                        1 => {
                            retry.limits.bytes = e.last_bytes - 1;
                            Error::ByteLimit
                        }
                        2 => {
                            retry.limits.state_rows = retry.role_state.first().unwrap().sources.iter().map(|s| s.store.rows).sum::<usize>()
                                    + retry.role_state.first().unwrap().roles.iter().map(|r| r.store.rows).sum::<usize>()
                                    + retry.result.len()
                                    // The changed R row adds one physical and one eligible
                                    // role entry; reject only when its new result is prepared.
                                    + 2;
                            Error::StateLimit
                        }
                        _ => {
                            retry.limits.output_rows = 1;
                            Error::OutputLimit
                        }
                    };
                    assert_eq!(
                        retry.apply_sources(
                            Epoch(1),
                            &[(RelationId(1), &change_l), (RelationId(2), &change_r)]
                        ),
                        Err(expected)
                    );
                    assert_eq!(retry.epoch(), Epoch(1));
                    assert_eq!(retry.output(), prior);
                    retry.limits = bounds;
                    assert_eq!(
                        retry
                            .apply_sources(
                                Epoch(1),
                                &[(RelationId(1), &change_l), (RelationId(2), &change_r)]
                            )
                            .unwrap(),
                        &[(first.clone(), 3), (second.clone(), 4)]
                    );
                }
            }
        }
        eprintln!("complete epoch work with 1/10/100 excluded same-key rows: {measured:?}");
        assert!(measured[1] <= crate::join::probe_work_ceiling(measured[0], 10));
        assert!(measured[2] <= crate::join::probe_work_ceiling(measured[0], 100));
    }
}

#[cfg(test)]
mod eligible_invariant_tests {
    use super::*;
    use rock_core::{Field, Value};
    #[test]
    fn role_epoch_totals_cover_physical_roles_and_result() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let source = Plan::source(RelationId(1), schema.clone());
        let union = Plan::union_all(source.clone(), source.clone()).unwrap();
        let right = Plan::project(
            source,
            vec![rock_algebra::Projection {
                id: FieldId(2),
                name: "k".into(),
                expr: rock_algebra::Expr::Column(FieldId(1)),
            }],
        )
        .unwrap();
        let plan = Plan::inner_join(union, right, vec![(FieldId(1), FieldId(2))]).unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 64,
            output_rows: 8,
            bytes: 10_000_000,
            work: 100_000_000,
        };
        let mut engine = UnionJoinEngine::new(&plan, limits).unwrap();
        let row = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
        let batch = vec![(row.clone(), 1)];
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let prepared = engine
            .prepare_role_sources(Epoch(0), &[(RelationId(1), &batch)], &mut budget, false)
            .unwrap();
        let EpochInputs::Roles {
            physical,
            roles,
            result_bytes,
        } = &prepared.inputs
        else {
            panic!("role epoch")
        };
        assert_eq!(prepared.state_rows, 5);
        assert_eq!(prepared.peak_rows, 5);
        assert_eq!(
            prepared.state_bytes,
            *result_bytes + physical.iter().chain(roles).map(|p| p.bytes).sum::<usize>()
        );
        let expected_bytes = prepared.state_bytes;
        engine.commit_epoch(prepared);
        assert_eq!(
            expected_bytes,
            engine.result_bytes
                + engine
                    .role_state
                    .first()
                    .unwrap()
                    .sources
                    .iter()
                    .map(|s| s.store.bytes)
                    .sum::<usize>()
                + engine
                    .role_state
                    .first()
                    .unwrap()
                    .roles
                    .iter()
                    .map(|r| r.store.bytes)
                    .sum::<usize>()
        );
        let remove = vec![(row, -1)];
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let prepared = engine
            .prepare_role_sources(Epoch(1), &[(RelationId(1), &remove)], &mut budget, false)
            .unwrap();
        assert_eq!(
            (
                prepared.state_rows,
                prepared.state_bytes,
                prepared.peak_rows
            ),
            (0, 0, 5)
        );
        engine.commit_epoch(prepared);
    }
    #[test]
    fn distinct_source_role_totals_cover_mixed_replacement_peak() {
        let schema = |id| {
            Schema::new(vec![Field {
                id: FieldId(id),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap()
        };
        let (r, s) = (schema(1), schema(2));
        let project = |source: Plan, source_id, output_id| {
            Plan::project(
                source,
                vec![rock_algebra::Projection {
                    id: FieldId(output_id),
                    name: "k".into(),
                    expr: rock_algebra::Expr::Column(FieldId(source_id)),
                }],
            )
            .unwrap()
        };
        let first = project(Plan::source(RelationId(1), r.clone()), 1, 11);
        let second = project(Plan::source(RelationId(2), s.clone()), 2, 21);
        let right = project(Plan::source(RelationId(2), s.clone()), 2, 31);
        let plan = Plan::inner_join(
            Plan::union_all(first, second).unwrap(),
            right,
            vec![(FieldId(11), FieldId(31))],
        )
        .unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 64,
            output_rows: 8,
            bytes: 10_000_000,
            work: 100_000_000,
        };
        let mut engine = UnionJoinEngine::new(&plan, limits).unwrap();
        let row = |schema: &Schema, value| Row::new(schema, vec![Value::BigInt(value)]).unwrap();
        let (r1, r2, s1) = (row(&r, 1), row(&r, 2), row(&s, 1));
        let (first, second) = (vec![(r1.clone(), 1)], vec![(s1, 1)]);
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let prepared = engine
            .prepare_role_sources(
                Epoch(0),
                &[(RelationId(1), &first), (RelationId(2), &second)],
                &mut budget,
                false,
            )
            .unwrap();
        assert_eq!((prepared.state_rows, prepared.peak_rows), (6, 6));
        engine.commit_epoch(prepared);
        let (replace, empty) = (vec![(r1, -1), (r2, 1)], vec![]);
        let mut budget = Budget {
            remaining_bytes: limits.bytes,
            remaining_work: limits.work,
        };
        let prepared = engine
            .prepare_role_sources(
                Epoch(1),
                &[(RelationId(1), &replace), (RelationId(2), &empty)],
                &mut budget,
                false,
            )
            .unwrap();
        assert_eq!((prepared.state_rows, prepared.peak_rows), (6, 8));
        let EpochInputs::Roles {
            physical,
            roles,
            result_bytes,
        } = &prepared.inputs
        else {
            panic!("role epoch")
        };
        assert_eq!(
            prepared.state_bytes,
            *result_bytes + physical.iter().chain(roles).map(|p| p.bytes).sum::<usize>()
        );
        let expected_bytes = prepared.state_bytes;
        engine.commit_epoch(prepared);
        assert_eq!(
            expected_bytes,
            engine.result_bytes
                + engine
                    .role_state
                    .first()
                    .unwrap()
                    .sources
                    .iter()
                    .map(|s| s.store.bytes)
                    .sum::<usize>()
                + engine
                    .role_state
                    .first()
                    .unwrap()
                    .roles
                    .iter()
                    .map(|r| r.store.bytes)
                    .sum::<usize>()
        );
    }
    #[test]
    #[should_panic(expected = "prepared eligible left role")]
    fn corrupted_eligible_role_does_not_silently_disappear() {
        let schema = |id| {
            Schema::new(vec![Field {
                id: FieldId(id),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap()
        };
        let (l, r) = (schema(1), schema(2));
        let left = Plan::filter(
            Plan::source(RelationId(1), l.clone()),
            rock_algebra::Expr::Literal {
                value: Value::Boolean(false),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let right = Plan::source(RelationId(2), r.clone());
        let plan =
            Plan::inner_join(left.clone(), right.clone(), vec![(FieldId(1), FieldId(2))]).unwrap();
        let row = |s: &Schema| Row::new(s, vec![Value::BigInt(1)]).unwrap();
        let prepared = join::Prepared {
            key: vec![Value::BigInt(1)],
            row: row(&l),
            old: 0,
            new: 1,
            charge: 0,
        };
        let mut exhausted = Budget {
            remaining_bytes: 1_000_000,
            remaining_work: 0,
        };
        assert_eq!(
            join::emit_role_pair::<true>(
                &plan,
                &left,
                &right,
                &prepared,
                &row(&r),
                (1, 1),
                true,
                &mut Vec::new(),
                &mut exhausted,
                true,
                (true, true),
                None
            ),
            Err(Error::WorkLimit)
        );
        let mut budget = Budget {
            remaining_bytes: 1_000_000,
            remaining_work: 100_000_000,
        };
        join::emit_role_pair::<true>(
            &plan,
            &left,
            &right,
            &prepared,
            &row(&r),
            (1, 1),
            true,
            &mut Vec::new(),
            &mut budget,
            true,
            (true, true),
            None,
        )
        .unwrap();
    }
}
