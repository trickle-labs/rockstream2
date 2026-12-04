//! Direct-source BIGINT AVG over complete epochs.
use crate::{CountEngine, Error, JoinCountEngine, Limits};
use arrow_buffer::i256;
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row, Value, scaled_numeric::ScaledNumeric};
use std::cmp::Ordering;
#[cfg(test)]
#[path = "joined_avg_work.rs"]
mod joined_avg_work;

// For admitted BIGINT state, numerator has at most 15 base-10000 digits and
// denominator at most 10. The threshold scans use at most 23 multiplies;
// scale <= 56 needs at most 11 exponentiation multiplies. Finalization makes
// six i256 divisions, each using Arrow's fixed four-limb arithmetic, plus a
// bounded number of fixed-width operations. Charge all four calls per group
// before finalization; physical CPU and allocator qualification remain P2.5.
pub(super) const FINALIZE_WORK: usize = 8192;

/// An AVG output key whose identity preserves observable numeric representation.
#[repr(transparent)]
#[derive(Clone, Debug)]
pub struct AvgRow(pub(super) Row);
impl AvgRow {
    pub fn values(&self) -> &[Value] {
        self.0.values()
    }
}
impl PartialEq for AvgRow {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for AvgRow {}
impl PartialOrd for AvgRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for AvgRow {
    fn cmp(&self, other: &Self) -> Ordering {
        representation_cmp(&self.0, &other.0)
    }
}
pub(super) fn representation_cmp(a: &Row, b: &Row) -> Ordering {
    a.cmp(b).then_with(|| {
        a.values()
            .iter()
            .zip(b.values())
            .find_map(|(a, b)| match (a, b) {
                (Value::Numeric(a), Value::Numeric(b)) => {
                    // Numerically equal canonical coefficients at the same scale
                    // are identical; scale distinguishes their representations.
                    let order = a.scale().cmp(&b.scale());
                    (order != Ordering::Equal).then_some(order)
                }
                _ => None,
            })
            .unwrap_or(Ordering::Equal)
    })
}
/// A borrowed AVG output row; copying into a materialized bag retains its identity.
#[derive(Clone, Copy, Debug)]
pub struct AvgRowRef<'a>(&'a Row);
impl AvgRowRef<'_> {
    pub fn values(&self) -> &[Value] {
        self.0.values()
    }
    /// The copy is caller-owned and outside the engine budget.
    pub fn to_owned(self) -> AvgRow {
        AvgRow(self.0.clone())
    }
    /// Fallibly copy this caller-owned result.
    pub fn try_to_owned(self) -> Result<AvgRow, std::collections::TryReserveError> {
        self.0.try_clone().map(AvgRow)
    }
}
/// Complete-epoch AVG deltas with representation-aware row keys.
#[derive(Clone, Copy, Debug)]
pub struct AvgChanges<'a>(pub(super) &'a [(Row, i64)]);
impl PartialEq for AvgChanges<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(other.0)
                .all(|((a, aw), (b, bw))| aw == bw && representation_cmp(a, b) == Ordering::Equal)
    }
}
impl Eq for AvgChanges<'_> {}
impl<'a> AvgChanges<'a> {
    pub fn len(self) -> usize {
        self.0.len()
    }
    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }
    pub fn iter(self) -> impl Iterator<Item = (AvgRowRef<'a>, i64)> + 'a {
        self.0.iter().map(|(row, weight)| (AvgRowRef(row), *weight))
    }
}

/// Direct-source BIGINT or DECIMAL AVG; the initial output is Q(empty).
pub struct AvgEngine<'a>(CountEngine<'a>);
impl<'a> AvgEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        match plan.node() {
            Node::AvgBigInt { .. } | Node::AvgDecimal { .. } => (),
            Node::Project { input, .. }
                if matches!(
                    input.node(),
                    Node::AvgBigInt { .. } | Node::AvgDecimal { .. }
                ) => {}
            _ => return Err(Error::UnsupportedPlan),
        }
        Ok(Self(CountEngine::new_inner(plan, limits, false)?))
    }
    pub fn epoch(&self) -> Epoch {
        self.0.epoch()
    }
    pub fn output(&self) -> AvgChanges<'_> {
        AvgChanges(self.0.output())
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
    ) -> Result<AvgChanges<'_>, Error> {
        self.0.apply(epoch, source, changes).map(AvgChanges)
    }
}

/// DECIMAL AVG over an admitted join, with representation-aware deltas.
pub struct JoinAvgEngine<'a>(JoinCountEngine<'a>);
impl<'a> JoinAvgEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        let input = match plan.node() {
            Node::Project { input, .. } => input.as_ref(),
            _ => plan,
        };
        if !matches!(
            input.node(),
            Node::AvgDecimal { .. } | Node::OrderedAggregates { has_avg: true, .. }
        ) {
            return Err(Error::UnsupportedPlan);
        }
        Ok(Self(JoinCountEngine::new_for_avg(plan, limits)?))
    }
    pub fn epoch(&self) -> Epoch {
        self.0.epoch()
    }
    pub fn output(&self) -> AvgChanges<'_> {
        AvgChanges(self.0.output())
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        left: &Vec<(Row, i64)>,
        right: &Vec<(Row, i64)>,
    ) -> Result<AvgChanges<'_>, Error> {
        self.0.apply(epoch, left, right).map(AvgChanges)
    }
    /// Apply one complete epoch per distinct physical source.
    pub fn apply_sources(
        &mut self,
        epoch: Epoch,
        batches: &[(RelationId, &Vec<(Row, i64)>)],
    ) -> Result<AvgChanges<'_>, Error> {
        self.0.apply_sources(epoch, batches).map(AvgChanges)
    }
}

// Compute the leading base-10000 group by finding a power threshold, then
// dividing once. This is independent of the reference's repeated division.
pub(super) fn leading(value: i256) -> Result<(i32, i256), Error> {
    let base = i256::from(10_000);
    let mut power = i256::ONE;
    let mut weight = 0;
    let limit = value.checked_div(base).ok_or(Error::Overflow)?;
    while power <= limit {
        power = power.checked_mul(base).ok_or(Error::Overflow)?;
        weight += 1;
    }
    Ok((weight, value.checked_div(power).ok_or(Error::Overflow)?))
}

pub(super) fn finalize(sum: i256, count: i128) -> Result<ScaledNumeric, Error> {
    if count <= 0 {
        return Err(Error::InvalidMultiplicity);
    }
    let negative = sum < i256::ZERO;
    let magnitude = sum.checked_abs().ok_or(Error::Overflow)?;
    let denominator = i256::from(count);
    let (numerator_weight, numerator_first) = leading(magnitude)?;
    let (denominator_weight, denominator_first) = leading(denominator)?;
    let quotient_weight =
        numerator_weight - denominator_weight - i32::from(numerator_first <= denominator_first);
    let scale = (16 - 4 * quotient_weight).clamp(0, 1000);
    let factor = i256::from(10)
        .checked_pow(scale as u32)
        .ok_or(Error::Overflow)?;
    let scaled = magnitude.checked_mul(factor).ok_or(Error::Overflow)?;
    let (mut quotient, remainder) = scaled.checked_div_rem(denominator).ok_or(Error::Overflow)?;
    // Round ties away from zero using ceil(denominator / 2), avoiding 2*remainder.
    let (half, odd) = denominator
        .checked_div_rem(i256::from(2))
        .ok_or(Error::Overflow)?;
    let threshold = half.checked_add(odd).ok_or(Error::Overflow)?;
    if remainder >= threshold {
        quotient = quotient.checked_add(i256::ONE).ok_or(Error::Overflow)?;
    }
    if negative {
        quotient = quotient.checked_neg().ok_or(Error::Overflow)?;
    }
    ScaledNumeric::new(quotient, scale as i16).ok_or(Error::Overflow)
}

/// Direct ordered slots including DECIMAL AVG, with representation-aware deltas.
pub struct OrderedAvgEngine<'a>(CountEngine<'a>);
impl<'a> OrderedAvgEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        let aggregate = match plan.node() {
            Node::Project { input, .. } => input.as_ref(),
            _ => plan,
        };
        if !matches!(aggregate.node(), Node::OrderedAggregates { input, has_avg: true, .. }
            if matches!(input.node(), Node::Source(_))
                || matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_))))
        {
            return Err(Error::UnsupportedPlan);
        }
        Ok(Self(CountEngine::new_inner(plan, limits, false)?))
    }
    pub fn output(&self) -> AvgChanges<'_> {
        AvgChanges(self.0.output())
    }
    pub fn epoch(&self) -> Epoch {
        self.0.epoch()
    }
    #[allow(clippy::ptr_arg)]
    pub fn apply(
        &mut self,
        epoch: Epoch,
        source: RelationId,
        changes: &Vec<(Row, i64)>,
    ) -> Result<AvgChanges<'_>, Error> {
        self.0.apply(epoch, source, changes).map(AvgChanges)
    }
}

#[cfg(test)]
mod wide_representation_tests {
    use super::*;
    use rock_core::{Field, FieldId, LogicalType, NumericInteger, Schema};
    #[test]
    fn equal_wide_and_inline_values_keep_observable_scale_identity() {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let mut limbs = vec![0; 9];
        limbs[8] = 100_000_000;
        let wide = Row::new(
            &schema,
            vec![Value::Numeric(
                ScaledNumeric::try_from_limbs(&limbs, false, 80).unwrap(),
            )],
        )
        .unwrap();
        let small = Row::new(
            &schema,
            vec![Value::Numeric(
                ScaledNumeric::new(NumericInteger::from(1), 0).unwrap(),
            )],
        )
        .unwrap();
        assert_eq!(wide, small);
        let wide_key = AvgRowRef(&wide).try_to_owned().unwrap();
        let small_key = AvgRowRef(&small).try_to_owned().unwrap();
        assert_ne!(wide_key, small_key);
        assert_eq!(
            std::collections::BTreeMap::from([(wide_key, 1), (small_key, 1)]).len(),
            2
        );
    }
}
