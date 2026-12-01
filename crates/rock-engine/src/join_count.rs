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
        let Node::Count { input, .. } = plan.node() else {
            return Err(Error::UnsupportedPlan);
        };
        if !matches!(input.node(), Node::InnerJoin { .. }) {
            return Err(Error::UnsupportedPlan);
        }
        let join = JoinEngine::new(input, limits)?;
        // Join plan backing remains resident while COUNT is constructed.
        let count_limits = Limits {
            bytes: limits
                .bytes
                .checked_sub(join.plan_bytes)
                .ok_or(Error::ByteLimit)?,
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
        let counted = self
            .count
            .prepare_join_epoch(epoch, &joined.output, &mut budget)?;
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
