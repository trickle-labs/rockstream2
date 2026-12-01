//! Direct-source BIGINT AVG over complete epochs.
use crate::{CountEngine, Error, Limits};
use arrow_buffer::i256;
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, RelationId, Row, scaled_numeric::ScaledNumeric};

// For admitted BIGINT state, numerator has at most 15 base-10000 digits and
// denominator at most 10. The threshold scans use at most 23 multiplies;
// scale <= 56 needs at most 11 exponentiation multiplies. Finalization makes
// six i256 divisions, each using Arrow's fixed four-limb arithmetic, plus a
// bounded number of fixed-width operations. Charge all four calls per group
// before finalization; physical CPU and allocator qualification remain P2.5.
pub(super) const FINALIZE_WORK: usize = 8192;

/// Direct-source BIGINT AVG; the initial output is Q(empty).
pub struct AvgEngine<'a>(CountEngine<'a>);
impl<'a> AvgEngine<'a> {
    pub fn new(plan: &'a Plan, limits: Limits) -> Result<Self, Error> {
        if !matches!(plan.node(), Node::AvgBigInt { .. }) {
            return Err(Error::UnsupportedPlan);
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

// Compute the leading base-10000 group by finding a power threshold, then
// dividing once. This is independent of the reference's repeated division.
fn leading(value: i256) -> Result<(i32, i256), Error> {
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
