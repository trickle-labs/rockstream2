//! Indexed physical preimages and role indexes for a UNION feeding a join.
use crate::join::{self, Arrangement, Prepared, RESULT_NODE, Stored};
use crate::{
    Budget, Change, Error, Limits, clone_value, inspect_linear_source, sort_changes, transform,
};
use arrow_buffer::i256;
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, FieldId, LogicalType, RelationId, Row, Schema};
use std::{collections::BTreeMap, mem::size_of};

struct Store {
    rows: usize,
    bytes: usize,
    entries: Arrangement,
}
struct Pending {
    items: Vec<Prepared>,
    rows: usize,
    peak: usize,
    bytes: usize,
}
impl Store {
    fn new() -> Self {
        Self {
            rows: 0,
            bytes: 0,
            entries: Arrangement::new(),
        }
    }
    fn prepare(
        &self,
        batch: &[(Row, i64)],
        schema: &Schema,
        keys: &[usize],
        role: Option<&Plan>,
        budget: &mut Budget,
    ) -> Result<Pending, Error> {
        let mut deferred = false;
        let items = join::prepare_impl(
            batch,
            schema,
            keys,
            role,
            &self.entries,
            budget,
            role.map(|_| &mut deferred),
        )?;
        if deferred {
            return Err(Error::Overflow);
        }
        let (mut rows, mut peak, mut bytes) = (self.rows, self.rows, self.bytes);
        for p in &items {
            join::charge_probe(budget, &p.key, &p.row)?;
            if p.old == 0 && p.new != 0 {
                rows = rows.checked_add(1).ok_or(Error::StateLimit)?;
                peak = peak.checked_add(1).ok_or(Error::StateLimit)?;
                bytes = bytes.checked_add(p.charge).ok_or(Error::ByteLimit)?;
                budget.bytes(p.charge)?;
            } else if p.old != 0 && p.new == 0 {
                rows = rows.checked_sub(1).ok_or(Error::StateLimit)?;
                bytes = bytes.checked_sub(p.charge).ok_or(Error::ByteLimit)?;
                budget.work(p.charge)?;
            }
        }
        Ok(Pending {
            items,
            rows,
            peak,
            bytes,
        })
    }
    fn commit(&mut self, pending: Pending) {
        join::commit(&mut self.entries, pending.items);
        self.rows = pending.rows;
        self.bytes = pending.bytes;
    }
}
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
struct ResultChange {
    row: Row,
    old: i64,
    new: i64,
    charge: usize,
}

/// A UNION ALL feeding one inner join. NUMERIC source representation is not admitted.
pub struct UnionJoinEngine<'a> {
    plan: &'a Plan,
    sources: Vec<Source<'a>>,
    roles: [Role<'a>; 3],
    result: BTreeMap<Row, Stored>,
    result_bytes: usize,
    output: Vec<(Row, i64)>,
    output_bytes: usize,
    plan_bytes: usize,
    limits: Limits,
    epoch: Epoch,
    #[cfg(test)]
    last_work: usize,
    #[cfg(test)]
    last_bytes: usize,
}
impl<'a> UnionJoinEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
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
        Ok(Self {
            plan,
            sources,
            roles,
            result: BTreeMap::new(),
            result_bytes: 0,
            output: Vec::new(),
            output_bytes: 0,
            plan_bytes: limits.bytes - budget.remaining_bytes,
            limits,
            epoch: Epoch(0),
            #[cfg(test)]
            last_work: 0,
            #[cfg(test)]
            last_bytes: 0,
        })
    }
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }
    pub fn output(&self) -> &[(Row, i64)] {
        &self.output
    }
    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<&[(Row, i64)], Error> {
        if epoch != self.epoch {
            return Err(Error::WrongEpoch);
        }
        let next = epoch.checked_next().ok_or(Error::EpochOverflow)?;
        if batches.len() != self.sources.len() {
            return Err(Error::WrongSource);
        }
        let mut input_len = 0usize;
        for source in &self.sources {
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
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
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
        budget.reserve(&mut ordered, self.sources.len())?;
        for source in &self.sources {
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
        for role in &self.roles {
            budget.bytes(role.store.bytes)?;
        }
        let mut physical = Vec::new();
        budget.reserve(&mut physical, self.sources.len())?;
        // Every physical source is fully validated before any role expression.
        for (source, batch) in self.sources.iter().zip(ordered) {
            physical.push(
                source
                    .store
                    .prepare(batch, source.schema, &[], None, &mut budget)?,
            );
        }
        let mut role_pending = Vec::new();
        budget.reserve(&mut role_pending, self.roles.len())?;
        for role in &self.roles {
            let source = &self.sources[role.source];
            let source_pending = &physical[role.source];
            let mut eligible = Vec::new();
            budget.reserve(&mut eligible, source_pending.items.len())?;
            for item in &source_pending.items {
                // Evaluate even unmatched changes, preserving filter/error order.
                if transform(role.plan, &item.row, &mut budget)?.is_some() {
                    let weight = i128::from(item.new) - i128::from(item.old);
                    eligible.push((
                        budget.copy_row(&item.row)?,
                        i64::try_from(weight).map_err(|_| Error::Overflow)?,
                    ));
                }
            }
            role_pending.push(role.store.prepare(
                &eligible,
                source.schema,
                &role.keys,
                Some(role.plan),
                &mut budget,
            )?);
        }
        let mut peak = self.result.len();
        for pending in physical.iter().chain(&role_pending) {
            peak = peak.checked_add(pending.peak).ok_or(Error::StateLimit)?;
        }
        if peak > self.limits.state_rows {
            return Err(Error::StateLimit);
        }
        let mut changes: Vec<Change> = Vec::new();
        for branch in 0..2 {
            let left_role = &self.roles[branch];
            let right_role = &self.roles[2];
            join::visit_changed_pairs(
                &role_pending[branch].items,
                &role_pending[2].items,
                &left_role.store.entries,
                &right_role.store.entries,
                &mut budget,
                |p, other, counts, left_change, budget| {
                    join::charge_compare(budget, &p.key, other)?;
                    let (lraw, rraw) = if left_change {
                        (&p.row, other)
                    } else {
                        (other, &p.row)
                    };
                    let left = transform(left_role.plan, lraw, budget)?
                        .expect("prepared eligible left role");
                    let right = transform(right_role.plan, rraw, budget)?
                        .expect("prepared eligible right role");
                    let term = join::pair_term(p, counts, left_change, false)?;
                    if term == 0 {
                        return Ok(());
                    }
                    let n = left
                        .values()
                        .len()
                        .checked_add(right.values().len())
                        .ok_or(Error::ByteLimit)?;
                    let mut values = Vec::new();
                    budget.reserve(&mut values, n)?;
                    for value in left.values().iter().chain(right.values()) {
                        values.push(clone_value(value, budget)?);
                    }
                    // The UNION output schema, not either physical schema, determines nullability.
                    let row =
                        Row::new(self.plan.schema(), values).expect("validated join output schema");
                    if changes.len() == changes.capacity() {
                        let next = changes.len().checked_add(1).ok_or(Error::ByteLimit)?;
                        budget.reserve(&mut changes, next)?;
                    }
                    changes.push(Change { row, weight: term });
                    Ok(())
                },
            )?;
        }
        // Each raw pair term is at most M². A checked Vec can hold at most
        // usize::MAX terms, so signed prefixes fit i256 (<2^190 on <=64-bit).
        sort_changes(&mut changes, &mut budget, false)?;
        let mut result_changes = Vec::new();
        budget.reserve(&mut result_changes, changes.len())?;
        let mut output = Vec::new();
        budget.reserve(&mut output, changes.len())?;
        let mut output_bytes = 0usize;
        let mut result_bytes = self.result_bytes;
        let mut iter = changes.into_iter().peekable();
        while let Some(first) = iter.next() {
            let row = first.row;
            let mut weight = i256::from(first.weight);
            while let Some(other) = iter.peek() {
                join::charge_result_probe(&mut budget, &row)?;
                if other.row != row {
                    break;
                }
                let item = iter.next().expect("peeked change");
                budget.work(32)?;
                weight = weight
                    .checked_add(i256::from(item.weight))
                    .ok_or(Error::Overflow)?;
            }
            if weight == i256::ZERO {
                continue;
            }
            join::charge_result_probe(&mut budget, &row)?;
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
                charge
            } else {
                let charge = stored.expect("existing result").charge;
                if new == 0 {
                    result_bytes = result_bytes.checked_sub(charge).ok_or(Error::ByteLimit)?;
                    budget.work(charge)?;
                }
                charge
            };
            join::charge_result_probe(&mut budget, &row)?;
            let output_row = budget.copy_row(&row)?;
            output_bytes = output_bytes
                .checked_add(output_row.allocated_bytes().ok_or(Error::ByteLimit)?)
                .ok_or(Error::ByteLimit)?;
            output.push((output_row, delta));
            result_changes.push(ResultChange {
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
        #[cfg(test)]
        {
            self.last_work = self.limits.work - budget.remaining_work;
            self.last_bytes = self.limits.bytes - budget.remaining_bytes;
        }
        // All fallible preparation and peak admission completes before publication.
        for (source, pending) in self.sources.iter_mut().zip(physical) {
            source.store.commit(pending);
        }
        for (role, pending) in self.roles.iter_mut().zip(role_pending) {
            role.store.commit(pending);
        }
        for change in result_changes {
            if change.new == 0 {
                self.result.remove(&change.row).expect("prepared result");
            } else if change.old == 0 {
                self.result.insert(
                    change.row,
                    Stored {
                        count: change.new,
                        charge: change.charge,
                    },
                );
            } else {
                self.result
                    .get_mut(&change.row)
                    .expect("prepared result")
                    .count = change.new;
            }
        }
        if self.result.is_empty() {
            self.result = BTreeMap::new();
        }
        self.result_bytes = result_bytes;
        self.output = output;
        self.output_bytes = output_bytes;
        self.epoch = next;
        Ok(&self.output)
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
                            retry.limits.state_rows = retry.sources.iter().map(|s| s.store.rows).sum::<usize>()
                                    + retry.roles.iter().map(|r| r.store.rows).sum::<usize>()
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
        assert_eq!(measured[0], measured[1]);
        assert_eq!(measured[1], measured[2]);
    }
}
