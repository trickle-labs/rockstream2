//! Checked exact weighted sums for signed integers and decimal coefficients.

use arrow_buffer::i256;

/// Largest magnitude of an admitted precision-38 decimal coefficient.
pub const MAX_COEFFICIENT: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
const _: () = assert!(usize::BITS <= 64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SumError {
    WorkLimit,
    InvalidPreviousCount,
    InvalidPreviousSum,
    InvalidCoefficient,
    Overflow,
}

/// Apply a complete set of weighted coefficients to an existing group sum.
///
/// All coefficients must have the same declared scale. The caller validates the
/// narrower logical precision, maintains counts and admits the final group.
/// Previous support is bounded by at most `usize::MAX` distinct aggregate input
/// rows. Streamed join results need a separate fanout bound and cannot assume
/// this limit. The result is an exact unscaled coefficient, not an output cast.
pub fn checked_weighted_sum(
    previous_sum: i256,
    previous_count: u128,
    changes: &[(i128, i64)],
    max_terms: usize,
) -> Result<i256, SumError> {
    if changes.len() > max_terms {
        return Err(SumError::WorkLimit);
    }
    if previous_count > (usize::MAX as u128) * (i64::MAX as u128) {
        return Err(SumError::InvalidPreviousCount);
    }
    let previous_bound = i256::from(MAX_COEFFICIENT)
        .checked_mul(i256::from(previous_count as i128))
        .ok_or(SumError::Overflow)?;
    if previous_sum < -previous_bound || previous_sum > previous_bound {
        return Err(SumError::InvalidPreviousSum);
    }
    let mut sum = previous_sum;
    for &(coefficient, weight) in changes {
        if !(-MAX_COEFFICIENT..=MAX_COEFFICIENT).contains(&coefficient) {
            return Err(SumError::InvalidCoefficient);
        }
        let product = i256::from(coefficient)
            .checked_mul(i256::from(weight))
            .ok_or(SumError::Overflow)?;
        sum = sum.checked_add(product).ok_or(SumError::Overflow)?;
    }
    Ok(sum)
}
