//! Atomic COUNT and optional decimal SUM over a direct inner join.
#[cfg(test)]
#[path = "w1_work.rs"]
pub(crate) mod w1_work;

use crate::{Budget, CountEngine, Error, JoinEngine, Limits};
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row};

/// Both source batches and the count output are committed as one epoch.
pub struct JoinCountEngine<'a> {
    join: JoinEngine<'a>,
    count: CountEngine<'a>,
    input: &'a Plan,
    limits: Limits,
}

impl<'a> JoinCountEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        let count_plan = match plan.node() {
            Node::Project { input, .. } => input.as_ref(),
            _ => plan,
        };
        let input = match count_plan.node() {
            Node::Count { input, .. } | Node::CountSumDecimal { input, .. } => input,
            _ => return Err(Error::UnsupportedPlan),
        };
        if matches!(count_plan.node(), Node::CountSumDecimal { .. })
            && !matches!(input.node(), Node::InnerJoin { .. })
        {
            return Err(Error::UnsupportedPlan);
        }
        let join = JoinEngine::new(input, limits)?;
        if join.has_computed_key
            || (matches!(count_plan.node(), Node::CountSumDecimal { .. })
                && join.sources().0 == join.sources().1)
        {
            return Err(Error::UnsupportedPlan);
        }
        // Charge the shape scan; projects require separate intermediate state.
        let mut remaining_work = limits
            .work
            .checked_sub(join.plan_work)
            .ok_or(Error::WorkLimit)?;
        let mut underlying = input.as_ref();
        loop {
            remaining_work = remaining_work.checked_sub(1).ok_or(Error::WorkLimit)?;
            match underlying.node() {
                Node::Filter { input, .. } => underlying = input,
                Node::InnerJoin { .. } => break,
                _ => return Err(Error::UnsupportedPlan),
            }
        }
        let count_limits = Limits {
            bytes: limits
                .bytes
                .checked_sub(join.plan_bytes)
                .ok_or(Error::ByteLimit)?,
            work: remaining_work,
            ..limits
        };
        let count = CountEngine::new_inner(plan, count_limits, true)?;
        Ok(Self {
            join,
            count,
            input,
            limits,
        })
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
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let joined = self
            .join
            .prepare_self_for_reducer(epoch, changes, &mut budget)?;
        self.finish_epoch(epoch, joined, &mut budget)
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        let mut budget = Budget {
            remaining_bytes: self.limits.bytes,
            remaining_work: self.limits.work,
        };
        let joined = self
            .join
            .prepare_for_reducer(epoch, left, right, &mut budget)?;
        self.finish_epoch(epoch, joined, &mut budget)
    }
    fn finish_epoch(
        &mut self,
        epoch: Epoch,
        joined: crate::join::JoinEpoch,
        budget: &mut Budget,
    ) -> Result<&[(Row, i64)], Error> {
        let counted =
            self.count
                .prepare_join_epoch(epoch, &joined.reducer_delta, self.input, budget)?;
        if joined
            .peak_rows
            .checked_add(counted.peak_rows)
            .is_none_or(|n| n > self.limits.state_rows)
        {
            return Err(Error::StateLimit);
        }
        self.join.commit_epoch(joined);
        self.count.commit_epoch(counted);
        #[cfg(test)]
        w1_work::scan_if_enabled(&self.join);
        Ok(self.count.output())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rock_core::{Field, FieldId, LogicalType, Schema};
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
}
