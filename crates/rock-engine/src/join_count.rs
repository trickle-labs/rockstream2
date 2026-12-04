//! Atomic COUNT and optional decimal SUM over a direct inner join.
#[cfg(test)]
#[path = "joined_sum_work.rs"]
mod joined_sum_work;
#[cfg(test)]
#[path = "ordered_stage_work.rs"]
mod ordered_stage_work;
#[cfg(test)]
#[path = "union_join_count_work.rs"]
mod union_join_count_work;
#[cfg(test)]
#[path = "union_ordered_work.rs"]
mod union_ordered_work;
#[cfg(test)]
#[path = "w1_work.rs"]
pub(crate) mod w1_work;

#[cfg(test)]
thread_local! { static CONSTRUCTOR_FOLLOWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
pub(super) fn observe_constructor_follow() {
    CONSTRUCTOR_FOLLOWS.with(|n| n.set(n.get() + 1));
}

use crate::{Budget, CountEngine, Error, JoinEngine, Limits};
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row};

/// Both source batches and the count output are committed as one epoch.
pub struct JoinCountEngine<'a> {
    join: JoinEngine<'a>,
    upstream: Option<(CountEngine<'a>, bool)>,
    count: CountEngine<'a>,
    input: &'a Plan,
    staged: bool,
    limits: Limits,
    #[cfg(test)]
    last_work: usize,
}

// shortcut: grouped COUNT feeds one join input only over Source or Filter(Source).
fn aggregate_count_child(input: &Plan) -> Result<Option<(&Plan, bool)>, Error> {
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
        (true, false) if matches!(right.node(), Node::Source(_)) => Ok(Some((left, true))),
        (false, true) if matches!(left.node(), Node::Source(_)) => Ok(Some((right, false))),
        (false, false) => {
            if matches!(left.node(), Node::Count { .. })
                || matches!(right.node(), Node::Count { .. })
            {
                Err(Error::UnsupportedPlan)
            } else {
                Ok(None)
            }
        }
        (true, false) | (false, true) => Err(Error::UnsupportedPlan),
        (true, true) => Err(Error::UnsupportedPlan),
    }
}

fn validate_epoch(epoch: Epoch, current: Epoch) -> Result<Epoch, Error> {
    if epoch != current {
        return Err(Error::WrongEpoch);
    }
    epoch.checked_next().ok_or(Error::EpochOverflow)
}

impl<'a> JoinCountEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Self::new_inner(plan, limits, false)
    }
    pub(super) fn new_for_avg(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Self::new_inner(plan, limits, true)
    }
    fn new_inner(plan: &'a Plan, limits: Limits, allow_avg: bool) -> Result<Self, Error> {
        let count_plan = match plan.node() {
            Node::Project { input, .. } => input.as_ref(),
            _ => plan,
        };
        if matches!(
            count_plan.node(),
            Node::OrderedAggregates { has_avg: true, .. }
        ) && !allow_avg
        {
            return Err(Error::UnsupportedPlan);
        }
        let input = match count_plan.node() {
            Node::Count { input, .. }
            | Node::OrderedAggregates { input, .. }
            | Node::CountSumDecimal { input, .. }
            | Node::SumDecimal { input, .. }
            | Node::SumBigInt { input, .. } => input,
            Node::AvgDecimal { input, .. } if allow_avg => input,
            _ => return Err(Error::UnsupportedPlan),
        };
        let composed_ordered = matches!(count_plan.node(), Node::OrderedAggregates { .. })
            && (matches!(input.node(), Node::Project { .. })
                || matches!(input.node(), Node::Filter { input, .. } if !matches!(input.node(), Node::InnerJoin { .. })));
        if matches!(
            count_plan.node(),
            Node::CountSumDecimal { .. }
                | Node::OrderedAggregates { .. }
                | Node::SumDecimal { .. }
                | Node::SumBigInt { .. }
                | Node::AvgDecimal { .. }
        ) && !composed_ordered
            && !matches!(input.node(), Node::InnerJoin { .. })
            && !(matches!(
                count_plan.node(),
                Node::SumDecimal { .. } | Node::OrderedAggregates { .. }
            ) && matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. })))
        {
            return Err(Error::UnsupportedPlan);
        }
        if matches!(
            count_plan.node(),
            Node::OrderedAggregates { has_avg: true, .. }
        ) && !composed_ordered
            && !matches!(input.node(), Node::InnerJoin { .. })
            && !matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. }))
        {
            return Err(Error::UnsupportedPlan);
        }
        let upstream_child = aggregate_count_child(input)?;
        let join = if upstream_child.is_some() {
            JoinEngine::new_for_aggregate_count(input, limits)?
        } else {
            JoinEngine::new_for_count(input, limits, true)?
        };
        let role_join = !join.role_state.is_empty();
        if role_join
            && !matches!(
                count_plan.node(),
                Node::Count { .. } | Node::SumDecimal { .. } | Node::OrderedAggregates { .. }
            )
        {
            return Err(Error::UnsupportedPlan);
        }
        if join.count_computed_unsupported
            || (matches!(
                count_plan.node(),
                Node::CountSumDecimal { .. }
                    | Node::OrderedAggregates { .. }
                    | Node::SumDecimal { .. }
                    | Node::SumBigInt { .. }
                    | Node::AvgDecimal { .. }
            ) && !role_join
                && (join.lossy || join.has_computed_key || join.sources().0 == join.sources().1))
        {
            return Err(Error::UnsupportedPlan);
        }
        // Charge the shape scan; projects require separate intermediate state.
        let mut remaining_work = limits
            .work
            .checked_sub(join.plan_work)
            .ok_or(Error::WorkLimit)?;
        if role_join {
            let mut validation = Budget {
                remaining_bytes: usize::MAX,
                remaining_work,
            };
            if !join
                .role_state
                .first()
                .expect("role state")
                .count_keys_are_columns(&mut validation)?
            {
                return Err(Error::UnsupportedPlan);
            }
            remaining_work = validation.remaining_work;
        }
        let mut underlying = input.as_ref();
        let mut staged = matches!(
            count_plan.node(),
            Node::SumDecimal { .. } | Node::OrderedAggregates { .. }
        ) && matches!(input.node(), Node::Filter { .. });
        loop {
            remaining_work = remaining_work.checked_sub(1).ok_or(Error::WorkLimit)?;
            match underlying.node() {
                Node::Filter { input, .. } => underlying = input,
                Node::Project { input, .. } => {
                    staged = true;
                    underlying = input;
                }
                Node::InnerJoin { .. } => break,
                _ => return Err(Error::UnsupportedPlan),
            }
        }
        if staged {
            let mut node = input.as_ref();
            loop {
                remaining_work = remaining_work
                    .checked_sub(
                        node.schema()
                            .fields()
                            .len()
                            .checked_add(1)
                            .ok_or(Error::WorkLimit)?,
                    )
                    .ok_or(Error::WorkLimit)?;
                if node
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.data_type == rock_core::LogicalType::Numeric)
                {
                    return Err(Error::UnsupportedPlan);
                }
                match node.node() {
                    Node::Filter { input, .. } | Node::Project { input, .. } => node = input,
                    Node::InnerJoin { .. } => break,
                    _ => unreachable!("admitted ordered stages"),
                }
            }
            let Node::InnerJoin { left, right, .. } = node.node() else {
                unreachable!("admitted join")
            };
            fn check_role(node: &Plan, remaining_work: &mut usize) -> Result<(), Error> {
                *remaining_work = remaining_work
                    .checked_sub(
                        node.schema()
                            .fields()
                            .len()
                            .checked_add(1)
                            .ok_or(Error::WorkLimit)?,
                    )
                    .ok_or(Error::WorkLimit)?;
                if node
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.data_type == rock_core::LogicalType::Numeric)
                {
                    return Err(Error::UnsupportedPlan);
                }
                match node.node() {
                    Node::Filter { input, .. } | Node::Project { input, .. } => {
                        check_role(input, remaining_work)
                    }
                    Node::UnionAll { left, right } => {
                        check_role(left, remaining_work)?;
                        check_role(right, remaining_work)
                    }
                    Node::Source(_) => Ok(()),
                    _ => Err(Error::UnsupportedPlan),
                }
            }
            for role in [left.as_ref(), right.as_ref()] {
                check_role(role, &mut remaining_work)?;
            }
        }
        let mut count_limits = Limits {
            bytes: limits
                .bytes
                .checked_sub(join.plan_bytes)
                .ok_or(Error::ByteLimit)?,
            work: remaining_work,
            ..limits
        };
        let upstream = if let Some((child, is_left)) = upstream_child {
            let engine = CountEngine::new_inner(child, count_limits, false)?;
            count_limits.bytes = count_limits
                .bytes
                .checked_sub(engine.plan_bytes)
                .ok_or(Error::ByteLimit)?;
            count_limits.work = count_limits
                .work
                .checked_sub(engine.plan_work)
                .ok_or(Error::WorkLimit)?;
            Some((engine, is_left))
        } else {
            None
        };
        let count = CountEngine::new_inner(plan, count_limits, true)?;
        Ok(Self {
            join,
            upstream,
            count,
            input,
            staged,
            limits,
            #[cfg(test)]
            last_work: 0,
        })
    }
    #[cfg(test)]
    pub(super) fn test_last_work(&self) -> usize {
        self.last_work
    }
    pub fn epoch(&self) -> Epoch {
        self.count.epoch()
    }
    pub fn output(&self) -> &[(Row, i64)] {
        self.count.output()
    }
    pub fn sources(&self) -> (RelationId, RelationId) {
        self.join.sources()
    }
    /// Apply a single transaction to both aliases of a self-join.
    #[allow(clippy::ptr_arg)]
    pub fn apply_self(
        &mut self,
        epoch: Epoch,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        if self.upstream.is_some() {
            return Err(Error::UnsupportedPlan);
        }
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let joined = self
            .join
            .prepare_self_for_reducer(epoch, changes, &mut budget)?;
        self.finish_epoch(epoch, joined, &mut budget, None)
    }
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
        let joined = self
            .join
            .prepare_for_reducer(epoch, left, right, &mut budget)?;
        self.finish_epoch(epoch, joined, &mut budget, None)
    }
    /// Apply one complete epoch, keyed by distinct physical source identity.
    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<&[(Row, i64)], Error> {
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        if let Some((upstream, is_left)) = &mut self.upstream {
            let (left_id, right_id) = self.join.sources();
            if left_id == right_id {
                return Err(Error::UnsupportedPlan);
            }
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
            let (upstream_source, upstream_batch, other_batch) = if *is_left {
                (left_id, left_batch, right_batch)
            } else {
                (right_id, right_batch, left_batch)
            };
            let _ = validate_epoch(epoch, self.count.epoch())?;
            if left_batch
                .len()
                .checked_add(right_batch.len())
                .is_none_or(|n| n > self.limits.input_rows)
            {
                return Err(Error::InputLimit);
            }
            self.join
                .validate_source_batch(epoch, !*is_left, other_batch, &mut budget)?;
            let prepared =
                upstream.prepare_epoch(epoch, upstream_source, upstream_batch, &mut budget)?;
            let (left_delta, right_delta) = if *is_left {
                (&prepared.output, other_batch)
            } else {
                (other_batch, &prepared.output)
            };
            let joined =
                self.join
                    .prepare_for_reducer(epoch, left_delta, right_delta, &mut budget)?;
            return self.finish_epoch(epoch, joined, &mut budget, Some(prepared));
        }
        if self.join.role_state.is_empty() {
            return Err(Error::UnsupportedPlan);
        }
        let joined = self
            .join
            .prepare_role_sources(epoch, batches, &mut budget, true)?;
        self.finish_epoch(epoch, joined, &mut budget, None)
    }
    fn finish_epoch(
        &mut self,
        epoch: Epoch,
        mut joined: crate::join::JoinEpoch,
        budget: &mut Budget,
        upstream: Option<crate::count::CountEpoch>,
    ) -> Result<&[(Row, i64)], Error> {
        if self.staged {
            joined.reducer_delta = crate::ordered_stages::apply(
                self.input,
                std::mem::take(&mut joined.reducer_delta),
                budget,
            )?;
        }
        let reducer_input = if self.staged {
            self.join.join
        } else {
            self.input
        };
        let counted = self.count.prepare_contribution_epoch(
            epoch,
            &joined.reducer_delta,
            reducer_input,
            budget,
        )?;
        if joined
            .peak_rows
            .checked_add(counted.peak_rows)
            .and_then(|rows| {
                rows.checked_add(upstream.as_ref().map_or(0, |prepared| prepared.peak_rows))
            })
            .is_none_or(|n| n > self.limits.state_rows)
        {
            return Err(Error::StateLimit);
        }
        #[cfg(test)]
        {
            self.last_work = self.limits.work - budget.remaining_work;
        }
        if let (Some((engine, _)), Some(prepared)) = (&mut self.upstream, upstream) {
            engine.commit_epoch(prepared);
        }
        self.join.commit_epoch(joined);
        self.count.commit_epoch(counted);
        #[cfg(any(test, rockstream_w1_ladder))]
        crate::w1_observe::scan_if_enabled(&self.join);
        #[cfg(any(test, rockstream_w1_ladder))]
        self.count.test_scan_groups();
        Ok(self.count.output())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rock_core::{Field, FieldId, LogicalType, Schema};
    #[test]
    fn aggregate_child_epoch_overflow_precedes_source_preflight() {
        assert_eq!(
            validate_epoch(Epoch(u64::MAX), Epoch(u64::MAX)),
            Err(Error::EpochOverflow)
        );
    }
    #[test]
    fn zero_work_does_not_follow_outer_filter_before_admission() {
        use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, Value};
        let field = |id| Field {
            id: FieldId(id),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        };
        let left = Plan::source(RelationId(1), Schema::new(vec![field(1)]).unwrap());
        let right = Plan::source(RelationId(2), Schema::new(vec![field(2)]).unwrap());
        let union = Plan::union_all(left.clone(), left).unwrap();
        let join = Plan::inner_join(union, right, vec![(FieldId(1), FieldId(2))]).unwrap();
        let filtered = Plan::filter(
            join,
            rock_algebra::Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let plan = Plan::count(filtered, vec![], None, FieldId(3), "n".into()).unwrap();
        let limits = Limits {
            input_rows: 8,
            state_rows: 8,
            output_rows: 8,
            bytes: 1_000_000,
            work: 0,
        };
        CONSTRUCTOR_FOLLOWS.with(|n| n.set(0));
        assert!(matches!(
            JoinCountEngine::new(&plan, limits),
            Err(Error::WorkLimit)
        ));
        assert_eq!(CONSTRUCTOR_FOLLOWS.with(|n| n.get()), 0);
    }
    #[test]
    fn construction_shares_the_work_limit() {
        let schema = |id| {
            Schema::new(vec![Field {
                id: FieldId(id),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap()
        };
        let join = Plan::inner_join(
            Plan::source(RelationId(1), schema(1)),
            Plan::source(RelationId(2), schema(2)),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap();
        let p = Plan::count(join, vec![FieldId(1)], None, FieldId(3), "n".into()).unwrap();
        let Node::Count { input, .. } = p.node() else {
            panic!()
        };
        let mut limits = Limits {
            input_rows: 8,
            state_rows: 8,
            output_rows: 8,
            bytes: 1_000_000,
            work: 1_000_000,
        };
        let join = JoinEngine::new(input, limits).unwrap();
        limits.work = join.plan_work;
        assert!(JoinEngine::new(input, limits).is_ok());
        assert!(matches!(
            JoinCountEngine::new(&p, limits),
            Err(Error::WorkLimit)
        ));
    }
    #[test]
    fn aggregate_join_construction_charges_both_count_plans() {
        let schema = |id| {
            Schema::new(vec![Field {
                id: FieldId(id),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap()
        };
        let child = Plan::count(
            Plan::source(RelationId(1), schema(1)),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let join = Plan::inner_join(
            child,
            Plan::source(RelationId(2), schema(3)),
            vec![(FieldId(2), FieldId(3))],
        )
        .unwrap();
        let plan = Plan::count(join, vec![], None, FieldId(4), "total".into()).unwrap();
        let high = Limits {
            input_rows: 8,
            state_rows: 32,
            output_rows: 8,
            bytes: 4_000_000,
            work: 1_000_000,
        };
        let Node::Count { input, .. } = plan.node() else {
            unreachable!()
        };
        let Node::InnerJoin { left, .. } = input.node() else {
            unreachable!()
        };
        let join_engine = JoinEngine::new_for_aggregate_count(input, high).unwrap();
        let after_join = high.work - join_engine.plan_work - 1;
        let upstream = CountEngine::new_inner(
            left,
            Limits {
                work: after_join,
                ..high
            },
            false,
        )
        .unwrap();
        let after_upstream = after_join - upstream.plan_work;
        let downstream = CountEngine::new_inner(
            &plan,
            Limits {
                work: after_upstream,
                ..high
            },
            true,
        )
        .unwrap();
        let required = join_engine.plan_work + 1 + upstream.plan_work + downstream.plan_work;

        assert!(
            JoinCountEngine::new(
                &plan,
                Limits {
                    work: required,
                    ..high
                }
            )
            .is_ok()
        );
        assert!(matches!(
            JoinCountEngine::new(
                &plan,
                Limits {
                    work: required - 1,
                    ..high
                }
            ),
            Err(Error::WorkLimit)
        ));
    }
    #[test]
    fn private_fanout_resource_exhaustion_retries_atomically() {
        use rock_core::Value;
        let schema = |id| {
            Schema::new(vec![
                Field {
                    id: FieldId(id),
                    name: "key".into(),
                    data_type: LogicalType::BigInt,
                    nullable: false,
                },
                Field {
                    id: FieldId(id + 1),
                    name: "value".into(),
                    data_type: LogicalType::BigInt,
                    nullable: false,
                },
            ])
            .unwrap()
        };
        let left_schema = schema(1);
        let right_schema = schema(3);
        let join = Plan::inner_join(
            Plan::source(RelationId(1), left_schema.clone()),
            Plan::source(RelationId(2), right_schema.clone()),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap();
        let plan = Plan::count(join, vec![], None, FieldId(5), "n".into()).unwrap();
        let high = Limits {
            input_rows: 32,
            state_rows: 64,
            output_rows: 2,
            bytes: 100_000_000,
            work: 1_000_000_000,
        };
        let rows = |schema: &Schema| {
            (0..8)
                .map(|n| {
                    (
                        Row::new(schema, vec![Value::BigInt(1), Value::BigInt(n)]).unwrap(),
                        1,
                    )
                })
                .collect::<Vec<_>>()
        };
        let (left, right) = (rows(&left_schema), rows(&right_schema));
        let unmatched_right = (0..8)
            .map(|n| {
                (
                    Row::new(&right_schema, vec![Value::BigInt(2), Value::BigInt(n)]).unwrap(),
                    1,
                )
            })
            .collect::<Vec<_>>();
        let (small_left, small_right) = (vec![left[0].clone()], vec![right[0].clone()]);
        let probe = JoinCountEngine::new(&plan, high).unwrap();
        let mut budget = Budget {
            remaining_bytes: high.bytes,
            remaining_work: high.work,
        };
        let joined = probe
            .join
            .prepare_for_reducer(Epoch(0), &small_left, &small_right, &mut budget)
            .unwrap();
        probe
            .count
            .prepare_contribution_epoch(Epoch(0), &joined.reducer_delta, probe.input, &mut budget)
            .unwrap();
        let (small_bytes, small_work) = (
            high.bytes - budget.remaining_bytes,
            high.work - budget.remaining_work,
        );
        let mut sparse_budget = Budget {
            remaining_bytes: high.bytes,
            remaining_work: high.work,
        };
        let sparse = probe
            .join
            .prepare_for_reducer(Epoch(0), &left, &unmatched_right, &mut sparse_budget)
            .unwrap();
        assert!(sparse.reducer_delta.is_empty());
        let sparse_bytes = high.bytes - sparse_budget.remaining_bytes;
        let sparse_work = high.work - sparse_budget.remaining_work;
        for byte_limit in [true, false] {
            let mut bounded = high;
            if byte_limit {
                bounded.bytes = small_bytes.max(sparse_bytes);
            } else {
                bounded.work = small_work.max(sparse_work);
            }
            let mut engine = JoinCountEngine::new(&plan, bounded).unwrap();
            let mut replay = JoinCountEngine::new(&plan, bounded).unwrap();
            let expected_error = if byte_limit {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            let mut private_budget = Budget {
                remaining_bytes: bounded.bytes,
                remaining_work: bounded.work,
            };
            assert!(
                engine
                    .join
                    .prepare_for_reducer(Epoch(0), &left, &unmatched_right, &mut private_budget)
                    .is_ok()
            );
            let mut private_budget = Budget {
                remaining_bytes: bounded.bytes,
                remaining_work: bounded.work,
            };
            assert!(
                matches!(engine.join.prepare_for_reducer(Epoch(0), &left, &right, &mut private_budget), Err(e) if e == expected_error)
            );
            let initial = engine.output().to_vec();
            assert_eq!(engine.apply(Epoch(0), &left, &right), Err(expected_error));
            assert_eq!(engine.epoch(), Epoch(0));
            assert_eq!(engine.output(), initial);
            let retried = engine
                .apply(Epoch(0), &small_left, &small_right)
                .unwrap()
                .to_vec();
            let clean = replay
                .apply(Epoch(0), &small_left, &small_right)
                .unwrap()
                .to_vec();
            let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
            let one = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
            assert_eq!(retried, vec![(zero.clone(), -1), (one.clone(), 1)]);
            assert_eq!(retried, clean);
            let negative = vec![(small_left[0].0.clone(), -1)];
            let retracted = engine.apply(Epoch(1), &negative, &vec![]).unwrap().to_vec();
            let clean_retracted = replay.apply(Epoch(1), &negative, &vec![]).unwrap().to_vec();
            assert_eq!(retracted, vec![(one, -1), (zero, 1)]);
            assert_eq!(retracted, clean_retracted);
            assert_eq!(engine.epoch(), Epoch(2));
        }
    }
}

#[cfg(test)]
#[path = "lossy_count_work.rs"]
mod lossy_count_work;

#[cfg(test)]
#[path = "union_sum_locality_independent.rs"]
mod union_sum_locality_independent;
