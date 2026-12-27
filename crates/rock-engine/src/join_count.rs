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
    count: CountEngine<'a>,
    input: &'a Plan,
    staged: bool,
    limits: Limits,
    init_work: usize,
    last_work: usize,
}

impl<'a> JoinCountEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Self::new_inner(plan, limits, false)
    }

    /// Start at cut 1 from a complete primary-key image captured at the snapshot fence.
    /// The caller must bind that fence to the source cursor and supply one row per key;
    /// durable admission establishes key uniqueness.
    pub fn from_primary_key_image(
        plan: &'a Plan,
        limits: Limits,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<Self, Error> {
        let mut engine = Self::new(plan, limits)?;
        let (left_id, right_id) = engine.positional_sources().ok_or(Error::UnsupportedPlan)?;
        let mut left = None;
        let mut right = None;
        for (source, rows) in batches {
            let slot = if *source == left_id {
                &mut left
            } else if *source == right_id {
                &mut right
            } else {
                return Err(Error::WrongSource);
            };
            if slot.replace(*rows).is_some() {
                return Err(Error::WrongSource);
            }
        }
        let (Some(left), Some(right)) = (left, right) else {
            return Err(Error::WrongSource);
        };
        let input_rows = left
            .len()
            .checked_add(right.len())
            .ok_or(Error::InputLimit)?;
        if input_rows > limits.input_rows {
            return Err(Error::InputLimit);
        }
        if input_rows > limits.work {
            return Err(Error::WorkLimit);
        }
        if left.iter().chain(right).any(|(_, weight)| *weight != 1) {
            return Err(Error::InvalidMultiplicity);
        }
        engine.apply_with_precharged_work(Epoch(0), left, right, input_rows, limits.work)?;
        Ok(engine)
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
        let join = JoinEngine::new_for_count(input, limits, true)?;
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
            .checked_sub(join.total_plan_work()?)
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
        let count_limits = Limits {
            bytes: limits
                .bytes
                .checked_sub(join.total_plan_bytes()?)
                .ok_or(Error::ByteLimit)?,
            work: remaining_work,
            ..limits
        };
        let count = CountEngine::new_inner(plan, count_limits, true)?;
        let init_work = limits
            .work
            .checked_sub(remaining_work)
            .and_then(|n| n.checked_add(count.plan_work))
            .ok_or(Error::WorkLimit)?;
        Ok(Self {
            join,
            count,
            input,
            staged,
            limits,
            init_work,
            last_work: 0,
        })
    }
    /// Logical work charged by the latest positional epoch application.
    pub fn last_work(&self) -> usize {
        self.last_work
    }
    /// Logical work used to validate and construct this plan's empty state.
    pub fn init_work(&self) -> usize {
        self.init_work
    }
    pub fn take_init_work(&mut self) -> usize {
        std::mem::take(&mut self.init_work)
    }
    /// Current engine-owned logical state charge as `(rows, bytes)`.
    /// Excludes plan descriptors and allocator/container overhead.
    pub fn accounted_state(&self) -> Option<(usize, usize)> {
        let (count_rows, count_bytes) = self.count.accounted_state();
        let (child_rows, child_bytes) = self
            .join
            .upstream
            .as_ref()
            .map_or((0, 0), |(child, _)| child.accounted_state());
        Some((
            self.join
                .state_rows
                .checked_add(count_rows)?
                .checked_add(child_rows)?,
            self.join
                .state_bytes
                .checked_add(count_bytes)?
                .checked_add(child_bytes)?,
        ))
    }
    pub fn epoch(&self) -> Epoch {
        self.count.epoch()
    }
    pub fn output(&self) -> &[(Row, i64)] {
        self.count.output()
    }
    /// Distinct rows in the complete result, independent of the last delta.
    pub fn result_row_count(&self) -> usize {
        self.count.result_row_count()
    }
    /// Each distinct result row is charged to retained state when projection
    /// can collapse groups. Otherwise output changes have unit weights.
    pub fn result_indexed(&self) -> bool {
        self.count.result_indexed()
    }
    pub fn current_results(&self) -> Result<Vec<(Row, i64)>, Error> {
        self.current_results_bounded(usize::MAX).0
    }
    /// Read current results while reporting work charged even on failure.
    pub fn current_results_bounded(
        &self,
        remaining_work: usize,
    ) -> (Result<Vec<(Row, i64)>, Error>, usize) {
        let mut budget = self.count.read_budget(remaining_work);
        let work_limit = budget.remaining_work;
        let result = (|| {
            // The reducer limit already excludes both plans. The private join has no output delta.
            budget.bytes(self.join.state_bytes)?;
            if let Some((child, _)) = &self.join.upstream {
                budget.bytes(child.retained_state_and_output_bytes()?)?;
            }
            self.count.current_results_with_budget(&mut budget)
        })();
        (result, work_limit - budget.remaining_work)
    }
    pub fn sources(&self) -> (RelationId, RelationId) {
        self.join.sources()
    }
    /// Physical inputs in `apply` order, only when two positional batches suffice.
    pub fn positional_sources(&self) -> Option<(RelationId, RelationId)> {
        self.join.positional_reducer_sources()
    }
    pub fn source_schemas(
        &self,
    ) -> (
        (RelationId, &rock_core::Schema),
        (RelationId, &rock_core::Schema),
    ) {
        (
            (self.join.left_id, self.join.left_schema),
            (self.join.right_id, self.join.right_schema),
        )
    }
    /// Apply a single transaction to both aliases of a self-join.
    #[allow(clippy::ptr_arg)]
    pub fn apply_self(
        &mut self,
        epoch: Epoch,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        if self.join.has_upstream() && self.join.sources().0 != self.join.sources().1 {
            return Err(Error::UnsupportedPlan);
        }
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        budget.bytes(self.count.retained_bytes()?)?;
        let joined = if self.join.has_upstream() {
            let source = self.join.sources().0;
            self.join
                .prepare_count_sources(epoch, &[(source, changes)], &mut budget, true)?
        } else {
            self.join
                .prepare_self_for_reducer(epoch, changes, &mut budget)?
        };
        self.finish_epoch(epoch, joined, &mut budget, self.limits.work)
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        self.apply_with_precharged_work(epoch, left, right, 0, self.limits.work)
    }
    /// Apply within both the configured work limit and a caller's remaining work.
    #[allow(clippy::ptr_arg)]
    pub fn apply_bounded_work(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
        remaining_work: usize,
    ) -> Result<&[(Row, i64)], Error> {
        self.apply_with_precharged_work(epoch, left, right, 0, self.limits.work.min(remaining_work))
    }
    fn apply_with_precharged_work(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
        precharged_work: usize,
        work_limit: usize,
    ) -> Result<&[(Row, i64)], Error> {
        self.last_work = 0;
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: work_limit
                .checked_sub(precharged_work)
                .ok_or(Error::WorkLimit)?,
        };
        let result = (|| {
            budget.bytes(self.count.retained_bytes()?)?;
            let joined = self
                .join
                .prepare_for_reducer(epoch, left, right, &mut budget)?;
            self.finish_epoch(epoch, joined, &mut budget, work_limit)
                .map(|_| ())
        })();
        self.last_work = work_limit - budget.remaining_work;
        result?;
        Ok(self.count.output())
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
        budget.bytes(self.count.retained_bytes()?)?;
        if self.join.has_upstream() {
            let joined = self
                .join
                .prepare_count_sources(epoch, batches, &mut budget, true)?;
            return self.finish_epoch(epoch, joined, &mut budget, self.limits.work);
        }
        if self.join.role_state.is_empty() {
            return Err(Error::UnsupportedPlan);
        }
        let joined = self
            .join
            .prepare_role_sources(epoch, batches, &mut budget, true)?;
        self.finish_epoch(epoch, joined, &mut budget, self.limits.work)
    }
    fn finish_epoch(
        &mut self,
        epoch: Epoch,
        mut joined: crate::join::JoinEpoch,
        budget: &mut Budget,
        work_limit: usize,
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
            .is_none_or(|n| n > self.limits.state_rows)
        {
            return Err(Error::StateLimit);
        }
        self.last_work = work_limit - budget.remaining_work;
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
    use rock_core::{Field, FieldId, LogicalType, Schema, Value};

    #[test]
    fn read_accounts_for_the_join_and_grouped_child() {
        let source = |id| {
            Plan::source(
                RelationId(id),
                Schema::new(vec![Field {
                    id: FieldId(id),
                    name: "k".into(),
                    data_type: LogicalType::BigInt,
                    nullable: false,
                }])
                .unwrap(),
            )
        };
        let child = Plan::count(source(1), vec![FieldId(1)], None, FieldId(3), "a".into()).unwrap();
        let plan = Plan::count(
            Plan::inner_join(child, source(2), vec![(FieldId(1), FieldId(2))]).unwrap(),
            vec![FieldId(1)],
            None,
            FieldId(4),
            "n".into(),
        )
        .unwrap();
        let populate = |bytes| {
            let mut e = JoinCountEngine::new(
                &plan,
                Limits {
                    input_rows: 2,
                    state_rows: 1024,
                    output_rows: 128,
                    bytes,
                    work: 100_000_000,
                },
            )
            .unwrap();
            for i in 0..128 {
                let rows = vec![(
                    Row::new(source(1).schema(), vec![Value::BigInt(i)]).unwrap(),
                    1,
                )];
                e.apply_sources(e.epoch(), &[(RelationId(1), &rows), (RelationId(2), &rows)])
                    .unwrap();
            }
            e
        };
        let probe = populate(8_000_000);
        let child = &probe.join.upstream.as_ref().unwrap().0;
        // Child inputs and groups, both join inputs and final groups.
        let state = Some((
            5 * 128,
            child.accounted_state().1 + probe.join.state_bytes + probe.count.accounted_state().1,
        ));
        assert_eq!(probe.accounted_state(), state);
        let exact = probe.join.plan_bytes
            + probe.join.state_bytes
            + child.retained_bytes().unwrap()
            + probe.count.retained_bytes().unwrap()
            + 128 * (size_of::<(Row, i64)>() + 2 * size_of::<Value>());
        let mut short = populate(exact - 1);
        let before = short.output().to_vec();
        assert!(matches!(short.current_results(), Err(Error::ByteLimit)));
        assert!(matches!(
            short.current_results_bounded(usize::MAX).0,
            Err(Error::ByteLimit)
        ));
        assert_eq!(short.epoch(), Epoch(128));
        assert_eq!(short.output(), before);
        let rows = populate(exact).current_results().unwrap();
        assert_eq!(rows.len(), 128);
        short
            .apply_sources(
                Epoch(128),
                &[(RelationId(1), &vec![]), (RelationId(2), &vec![])],
            )
            .unwrap();
        assert_eq!(short.current_results(), Ok(rows));
        assert_eq!(short.accounted_state(), state);
    }

    #[test]
    fn ms147_gate1_seed_work_probe() {
        assert_eq!(crate::join::entry_bytes_probe(), 2_416);
        let left_schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "customer_id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "region".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
        ])
        .unwrap();
        let right_schema = Schema::new(vec![
            Field {
                id: FieldId(3),
                name: "order_id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(4),
                name: "customer_id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
        ])
        .unwrap();
        let join = Plan::inner_join(
            Plan::source(RelationId(1), left_schema.clone()),
            Plan::source(RelationId(2), right_schema.clone()),
            vec![(FieldId(1), FieldId(4))],
        )
        .unwrap();
        let plan = Plan::count(join, vec![], None, FieldId(5), "matched".into()).unwrap();
        let left: Vec<_> = (0..992)
            .map(|id| {
                (
                    Row::new(&left_schema, vec![Value::BigInt(id), Value::BigInt(id % 4)]).unwrap(),
                    1,
                )
            })
            .collect();
        let right: Vec<_> = (0..32)
            .map(|id| {
                (
                    Row::new(
                        &right_schema,
                        vec![Value::BigInt(id + 10_000), Value::BigInt(id)],
                    )
                    .unwrap(),
                    1,
                )
            })
            .collect();
        let limits = Limits {
            input_rows: 1_024,
            state_rows: 1_184,
            output_rows: 64,
            bytes: 8 << 20,
            work: 40_000_000,
        };
        let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
        let result = engine.apply_with_precharged_work(
            Epoch(0),
            &left,
            &right,
            left.len() + right.len(),
            limits.work,
        );
        assert!(matches!(result, Err(Error::WorkLimit)));
        let measured_limits = Limits {
            work: 1_000_000_000,
            ..limits
        };
        let mut measured = JoinCountEngine::new(&plan, measured_limits).unwrap();
        measured
            .apply_with_precharged_work(
                Epoch(0),
                &left,
                &right,
                left.len() + right.len(),
                measured_limits.work,
            )
            .unwrap();
        eprintln!("current_seed_work={}", measured.last_work());
        assert!(measured.last_work() > limits.work);
        let output = measured.output();
        assert_eq!(output.len(), 2);
        assert_eq!(
            output[0],
            (Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap(), -1)
        );
        assert_eq!(
            output[1],
            (Row::new(plan.schema(), vec![Value::BigInt(32)]).unwrap(), 1)
        );
        assert_eq!(measured.accounted_state().unwrap().0, 1_025);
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
        let join_engine = JoinEngine::new_for_count(input, high, true).unwrap();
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
        budget.bytes(probe.count.retained_bytes().unwrap()).unwrap();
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
        let negative = vec![(small_left[0].0.clone(), -1)];
        let mut retry_probe = JoinCountEngine::new(&plan, high).unwrap();
        retry_probe
            .apply(Epoch(0), &small_left, &small_right)
            .unwrap();
        let retry_work = retry_probe.last_work();
        retry_probe.apply(Epoch(1), &negative, &vec![]).unwrap();
        let retry_retraction_work = retry_probe.last_work();
        let retry_ceiling = small_work
            .max(sparse_work)
            .max(retry_work)
            .max(retry_retraction_work);
        let dense_limits = Limits {
            state_rows: 256,
            ..high
        };
        let mut dense_probe = JoinCountEngine::new(&plan, dense_limits).unwrap();
        dense_probe.apply(Epoch(0), &left, &right).unwrap();
        assert!(retry_ceiling < dense_probe.last_work());
        for byte_limit in [true, false] {
            let mut bounded = high;
            if byte_limit {
                bounded.bytes = small_bytes.max(sparse_bytes);
            } else {
                bounded.work = retry_ceiling;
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
