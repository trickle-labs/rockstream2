//! Direct-source BIGINT and DECIMAL SUM over complete epochs.
use crate::{CountEngine, Error, Limits};
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row};

/// Incremental direct-source BIGINT or DECIMAL SUM. The initial output is Q(empty).
pub struct SumEngine<'a>(CountEngine<'a>);

impl<'a> SumEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        match plan.node() {
            Node::SumBigInt { .. } | Node::SumDecimal { .. } => (),
            Node::Project { input, .. }
                if matches!(
                    input.node(),
                    Node::SumBigInt { .. } | Node::SumDecimal { .. }
                ) =>
            {
                ()
            }
            _ => return Err(Error::UnsupportedPlan),
        }
        Ok(Self(CountEngine::new_inner(plan, limits, false)?))
    }
    pub fn epoch(&self) -> Epoch {
        self.0.epoch()
    }
    pub fn output(&self) -> &[(Row, i64)] {
        self.0.output()
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
    ) -> Result<&[(Row, i64)], Error> {
        self.0.apply(epoch, source, changes)
    }
}
