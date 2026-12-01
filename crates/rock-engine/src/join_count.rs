//! Atomic COUNT over a direct inner join.
use crate::{Budget, CountEngine, Error, JoinEngine, Limits};
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row};

/// Both source batches and the count output are committed as one epoch.
pub struct JoinCountEngine<'a> {
    join: JoinEngine<'a>,
    count: CountEngine<'a>,
    limits: Limits,
}

impl<'a> JoinCountEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Self::new_inner(plan, limits, false)
    }
    fn new_inner(plan: &'a Plan, limits: Limits, paired: bool) -> Result<Self, Error> {
        if paired && matches!(plan.node(), Node::Project { .. }) {
            return Err(Error::UnsupportedPlan);
        }
        let count_plan = match plan.node() {
            Node::Project { input, .. } => input.as_ref(),
            _ => plan,
        };
        let input = match count_plan.node() {
            Node::Count { input, .. } if !paired => input,
            Node::CountSumDecimal { input, .. } if paired => input,
            _ => return Err(Error::UnsupportedPlan),
        };
        if !matches!(input.node(), Node::InnerJoin { .. }) {
            return Err(Error::UnsupportedPlan);
        }
        let join = JoinEngine::new(input, limits)?;
        if paired && join.sources().0 == join.sources().1 {
            return Err(Error::UnsupportedPlan);
        }
        // Join plan backing remains resident while COUNT is constructed.
        let count_limits = Limits {
            bytes: limits
                .bytes
                .checked_sub(join.plan_bytes)
                .ok_or(Error::ByteLimit)?,
            work: limits
                .work
                .checked_sub(join.plan_work)
                .ok_or(Error::WorkLimit)?,
            ..limits
        };
        let count = CountEngine::new_inner(plan, count_limits, true)?;
        Ok(Self {
            join,
            count,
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
        let joined = self.join.prepare_self_epoch(epoch, changes, &mut budget)?;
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
        let joined = self.join.prepare_epoch(epoch, left, right, &mut budget)?;
        self.finish_epoch(epoch, joined, &mut budget)
    }
    fn finish_epoch(
        &mut self,
        epoch: Epoch,
        joined: crate::join::JoinEpoch,
        budget: &mut Budget,
    ) -> Result<&[(Row, i64)], Error> {
        let counted = self
            .count
            .prepare_join_epoch(epoch, &joined.output, budget)?;
        if joined
            .peak_rows
            .checked_add(counted.peak_rows)
            .is_none_or(|n| n > self.limits.state_rows)
        {
            return Err(Error::StateLimit);
        }
        self.join.commit_epoch(joined);
        self.count.commit_epoch(counted);
        Ok(self.count.output())
    }
}

/// COUNT(*) and DECIMAL SUM over a direct join of distinct sources.
pub struct JoinCountSumEngine<'a>(JoinCountEngine<'a>);
impl<'a> JoinCountSumEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        Ok(Self(JoinCountEngine::new_inner(plan, limits, true)?))
    }
    pub fn epoch(&self) -> Epoch {
        self.0.epoch()
    }
    pub fn output(&self) -> &[(Row, i64)] {
        self.0.output()
    }
    pub fn sources(&self) -> (RelationId, RelationId) {
        self.0.sources()
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        self.0.apply(epoch, left, right)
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
