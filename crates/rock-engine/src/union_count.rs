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
        if !matches!(
            input.node(),
            Node::UnionAll { .. } | Node::Filter { .. } | Node::Project { .. }
        ) {
            return Err(Error::UnsupportedPlan);
        }
        let source = Engine::new_inner(input, limits, false)?;
        if source.union.is_none() {
            return Err(Error::UnsupportedPlan);
        }
        let empty = Vec::new();
        let mut budget = Budget::new(&source, &empty, None)?;
        budget.work(source.plan_work)?;
        let mut anchor = input.as_ref();
        if !matches!(anchor.node(), Node::UnionAll { .. }) {
            if !source.union_staged {
                crate::inspect_union_numeric_schemas(input, &mut budget, 0)?;
            }
            loop {
                budget.work(1)?;
                anchor = match anchor.node() {
                    Node::UnionAll { .. } => break,
                    Node::Filter { input, .. } | Node::Project { input, .. } => input,
                    _ => return Err(Error::UnsupportedPlan),
                };
            }
        }
        let count_limits = Limits {
            bytes: budget.remaining_bytes,
            work: budget.remaining_work,
            ..limits
        };
        let count = CountEngine::new_inner(plan, count_limits, true)?;
        Ok(Self {
            source,
            count,
            input: anchor,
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
        let (mut produced, mut budget) =
            self.source
                .prepare_sources(epoch, batches, self.count.retained_bytes()?)?;
        // A validated physical-row old-to-new delta has magnitude at most M =
        // i64::MAX. The checked, allocated contributions Vec contains at most
        // usize::MAX entries, including both roles and projection collisions.
        // Thus every consolidation prefix is < 2^127 on <=64-bit targets, even
        // if many distinct source rows map to the same output row. Each source
        // arrangement has at most usize::MAX rows; the two roles together have
        // old and new group support < 2^128, so i256 also holds group prefixes.
        // The non-NULL count is narrowed only at the COUNT result boundary.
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

#[cfg(test)]
mod tests {
    use super::*;
    use rock_core::{Field, FieldId, LogicalType, Schema};

    #[test]
    fn constructor_charges_producer_and_reducer_work_together() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        }])
        .unwrap();
        let source = Plan::source(RelationId(1), schema);
        let union = Plan::union_all(source.clone(), source).unwrap();
        let count = Plan::count(union.clone(), vec![], None, FieldId(2), "n".into()).unwrap();
        let mut limits = Limits {
            input_rows: 2,
            state_rows: 4,
            output_rows: 4,
            bytes: 4_000_000,
            work: 1_000_000,
        };
        let minimum = |mut works: Box<dyn FnMut(usize) -> bool>| {
            let (mut low, mut high) = (0, 1_000_000);
            while low < high {
                let mid = low + (high - low) / 2;
                if works(mid) {
                    high = mid;
                } else {
                    low = mid + 1;
                }
            }
            low
        };
        let producer = minimum(Box::new(|work| {
            Engine::new_inner(&union, Limits { work, ..limits }, false).is_ok()
        }));
        let reducer = minimum(Box::new(|work| {
            CountEngine::new_inner(&count, Limits { work, ..limits }, true).is_ok()
        }));
        limits.work = producer.max(reducer);
        assert!(producer > 0 && reducer > 0);
        assert!(matches!(
            UnionCountEngine::new(&count, limits),
            Err(Error::WorkLimit)
        ));
    }
    #[test]
    fn reducer_budget_failures_after_source_preparation_are_atomic() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let source = Plan::source(RelationId(1), schema.clone());
        let union = Plan::union_all(source.clone(), source).unwrap();
        let plan = Plan::count(union, vec![FieldId(1)], None, FieldId(2), "n".into()).unwrap();
        let bounds = Limits {
            input_rows: 4,
            state_rows: 8,
            output_rows: 4,
            bytes: 4_000_000,
            work: 100_000_000,
        };
        let row = |v| Row::new(&schema, vec![rock_core::Value::BigInt(v)]).unwrap();
        for byte_limit in [false, true] {
            let mut e = UnionCountEngine::new(&plan, bounds).unwrap();
            let a = row(1);
            let b = row(2);
            e.apply_sources(Epoch(0), &[(RelationId(1), &vec![(a.clone(), 1)])])
                .unwrap();
            let old_output = e.output().to_vec();
            let changes = vec![(b.clone(), 1)];
            let batches = [(RelationId(1), &changes)];
            let prepare = |e: &UnionCountEngine<'_>| -> Result<(SourceEpoch, Budget), Error> {
                let (mut produced, mut budget) =
                    e.source
                        .prepare_sources(Epoch(1), &batches, e.count.retained_bytes()?)?;
                consolidate(&mut produced.delta, &mut budget)?;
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
                Ok((produced, budget))
            };
            let (produced, mut budget) = prepare(&e).unwrap();
            let consumed_work = bounds.work - budget.remaining_work;
            let consumed_bytes = bounds.bytes - budget.remaining_bytes;
            assert!(
                e.count
                    .prepare_contribution_epoch(Epoch(1), &produced.delta, e.input, &mut budget)
                    .is_ok()
            );
            if byte_limit {
                e.source.limits.bytes = consumed_bytes;
            } else {
                e.source.limits.work = consumed_work;
            }
            let (produced, mut budget) = prepare(&e).unwrap();
            let expected = if byte_limit {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert!(
                matches!(e.count.prepare_contribution_epoch(Epoch(1), &produced.delta, e.input, &mut budget), Err(ref err) if *err == expected)
            );
            assert_eq!(e.apply_sources(Epoch(1), &batches), Err(expected));
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), old_output);
            e.source.limits = bounds;
            let delta = e.apply_sources(Epoch(1), &batches).unwrap();
            let expected = Row::new(
                plan.schema(),
                vec![rock_core::Value::BigInt(2), rock_core::Value::BigInt(2)],
            )
            .unwrap();
            assert_eq!(delta, &[(expected, 1)]);
        }
    }
}
