//! COUNT over a prepared, non-materialized typed UNION.
use crate::{Budget, CountEngine, Engine, Error, Limits, SourceEpoch, consolidate};
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row};
use std::mem::size_of;

pub struct UnionCountEngine<'a> {
    source: Engine<'a>,
    count: CountEngine<'a>,
    input: &'a Plan,
    limits: Limits,
}

impl<'a> UnionCountEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        let count_plan = match plan.node() {
            Node::Project { input, .. } => input.as_ref(),
            _ => plan,
        };
        let Node::Count { input, .. } = count_plan.node() else {
            return Err(Error::UnsupportedPlan);
        };
        if !matches!(input.node(), Node::UnionAll { .. }) {
            return Err(Error::UnsupportedPlan);
        }
        let source = Engine::new_inner(input, limits, false)?;
        let empty = Vec::new();
        let budget = Budget::new(&source, &empty, None)?;
        let count_limits = Limits {
            bytes: budget.remaining_bytes,
            work: budget.remaining_work,
            ..limits
        };
        let count = CountEngine::new_inner(plan, count_limits, true)?;
        Ok(Self {
            source,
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

    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<&[(Row, i64)], Error> {
        let (mut produced, mut budget) = self.source.prepare_sources(epoch, batches)?;
        // Each physical row changes by at most i64::MAX after validation.
        // There are exactly two roles, so one consolidated row changes by at
        // most 2 * i64::MAX. Across at most usize::MAX admitted input rows,
        // either old or new group support is below 2^128 on <=64-bit targets;
        // the reducer's i256 group total has room for intermediate prefixes.
        // A non-NULL count is narrowed only when producing the COUNT result.
        consolidate(&mut produced.delta, &mut budget)?;
        // Match the join handoff: charge destruction of the owned delta before commit.
        budget.work(
            produced
                .delta
                .capacity()
                .checked_mul(size_of::<crate::Change>())
                .ok_or(Error::WorkLimit)?,
        )?;
        for item in &produced.delta {
            budget.work(
                item.row
                    .values()
                    .len()
                    .checked_add(1)
                    .ok_or(Error::WorkLimit)?,
            )?;
        }
        let counted = self.count.prepare_contribution_epoch(
            epoch,
            &produced.delta,
            self.input,
            &mut budget,
        )?;
        let source_commit = self
            .source
            .prepare_source_commit(&produced, None, &mut budget)?;
        if source_commit
            .peak_rows
            .checked_add(counted.peak_rows)
            .is_none_or(|n| n > self.limits.state_rows)
        {
            return Err(Error::StateLimit);
        }
        let SourceEpoch {
            first,
            second,
            next,
            ..
        } = produced;
        self.source.commit_sources(
            first,
            second,
            source_commit.first_bytes,
            source_commit.second_bytes,
            next,
        );
        self.count.commit_epoch(counted);
        Ok(self.count.output())
    }
}
