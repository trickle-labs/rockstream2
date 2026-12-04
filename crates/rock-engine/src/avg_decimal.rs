//! Independent bounded binary finalizer for direct homogeneous DECIMAL AVG.
use crate::{Budget, Error, avg};
use arrow_buffer::i256;
use rock_core::scaled_numeric::{NumericError, ScaledNumeric};

// Logical units, not CPU instructions: scale selection uses at most 76
// four-word multiplies for decimal weight and nine for denominator weight;
// exponentiation needs at most 22 fixed-width multiplies, and at most six
// four-word divisions. Allow 512 per multiply, 4096 per division and the
// remainder for scans and fixed steps, within 131,072.
const INLINE_WORK: usize = 131_072;
// The wide path does at most 223*216 multiply visits, 6912 binary division
// steps, and 231*216 conversion visits. 64 logical units per visit leaves
// over one million units for rounding, scans and construction. A fixed-width
// u128 operation is one logical operation also on 32-bit targets; physical
// CPU and allocator behavior remain P2.5 qualification work.
const WIDE_WORK: usize = 8_000_000;
const WORDS: usize = 216;
const LIMBS: usize = 231;

pub(super) fn finalize(
    sum: i256,
    count: i128,
    input_scale: i16,
    budget: &mut Budget,
) -> Result<ScaledNumeric, Error> {
    budget.work(INLINE_WORK)?;
    if count <= 0 {
        return Err(Error::InvalidMultiplicity);
    }
    let negative = sum < i256::ZERO;
    let magnitude = sum.checked_abs().ok_or(Error::Overflow)?;
    let (weight, first) = if magnitude == i256::ZERO {
        (0, i256::ZERO)
    } else {
        let ten = i256::from(10);
        let limit = magnitude.checked_div(ten).ok_or(Error::Overflow)?;
        let mut power = i256::ONE;
        let mut digits = 1i32;
        while power <= limit {
            power = power.checked_mul(ten).ok_or(Error::Overflow)?;
            digits += 1;
        }
        let exponent = digits - 1 - i32::from(input_scale);
        let leading = exponent.rem_euclid(4) + 1;
        let first = if digits >= leading {
            let factor = ten
                .checked_pow((digits - leading) as u32)
                .ok_or(Error::Overflow)?;
            magnitude.checked_div(factor).ok_or(Error::Overflow)?
        } else {
            magnitude
                .checked_mul(
                    ten.checked_pow((leading - digits) as u32)
                        .ok_or(Error::Overflow)?,
                )
                .ok_or(Error::Overflow)?
        };
        (exponent.div_euclid(4), first)
    };
    let denominator = i256::from(count);
    let (den_weight, den_first) = avg::leading(denominator)?;
    let quotient_weight = weight - den_weight - i32::from(first <= den_first);
    let scale = (16 - 4 * quotient_weight)
        .max(i32::from(input_scale))
        .clamp(0, 1000);
    let shift = u32::try_from(scale - i32::from(input_scale)).map_err(|_| Error::Overflow)?;
    if magnitude == i256::ZERO {
        return ScaledNumeric::new(i256::ZERO, scale as i16).ok_or(Error::Overflow);
    }
    if shift <= 76
        && let Some(factor) = i256::from(10).checked_pow(shift)
        && let Some(scaled) = magnitude.checked_mul(factor)
    {
        let (mut q, r) = scaled.checked_div_rem(denominator).ok_or(Error::Overflow)?;
        let (half, odd) = denominator
            .checked_div_rem(i256::from(2))
            .ok_or(Error::Overflow)?;
        if r >= half.checked_add(odd).ok_or(Error::Overflow)? {
            q = q.checked_add(i256::ONE).ok_or(Error::Overflow)?;
        }
        if negative {
            q = q.checked_neg().ok_or(Error::Overflow)?;
        }
        return ScaledNumeric::new(q, scale as i16).ok_or(Error::Overflow);
    }
    budget.work(WIDE_WORK)?;
    // Arrays are fixed stack scratch; charge before initialization.
    budget.bytes(16 * 1024)?;
    let mut words = [0u32; WORDS];
    let bytes = magnitude.to_le_bytes();
    for (word, chunk) in words.iter_mut().zip(bytes.as_chunks::<4>().0) {
        *word = u32::from_le_bytes(*chunk);
    }
    let mut remaining = shift;
    while remaining != 0 {
        let digits = remaining.min(9);
        let factor = 10u64.pow(digits);
        let mut carry = 0u64;
        for word in &mut words {
            let product = u64::from(*word) * factor + carry;
            *word = product as u32;
            carry = product >> 32;
        }
        if carry != 0 {
            return Err(Error::Overflow);
        }
        remaining -= digits;
    }
    let divisor = count as u128;
    let mut rem = 0u128;
    for index in (0..WORDS * 32).rev() {
        let mask = 1u32 << (index % 32);
        let bit = u128::from((words[index / 32] & mask) != 0);
        // rem < divisor <= i128::MAX, so this shift cannot overflow u128.
        rem = (rem << 1) | bit;
        if rem >= divisor {
            rem -= divisor;
            words[index / 32] |= mask;
        } else {
            words[index / 32] &= !mask;
        }
    }
    if rem >= divisor.div_ceil(2) {
        let mut carry = true;
        for word in &mut words {
            if !carry {
                break;
            }
            let (next, overflow) = word.overflowing_add(1);
            *word = next;
            carry = overflow;
        }
        if carry {
            return Err(Error::Overflow);
        }
    }
    let mut limbs = [0u32; LIMBS];
    let mut len = 0usize;
    let mut active = WORDS;
    while active != 0 && words[active - 1] == 0 {
        active -= 1;
    }
    while active != 0 {
        if len == LIMBS {
            return Err(Error::Overflow);
        }
        let mut remainder = 0u64;
        for word in words[..active].iter_mut().rev() {
            let current = (remainder << 32) | u64::from(*word);
            *word = (current / 1_000_000_000) as u32;
            remainder = current % 1_000_000_000;
        }
        limbs[len] = remainder as u32;
        len += 1;
        while active != 0 && words[active - 1] == 0 {
            active -= 1;
        }
    }
    let requested = len
        .checked_mul(std::mem::size_of::<u32>())
        .ok_or(Error::ByteLimit)?;
    budget.bytes(requested)?;
    let output = ScaledNumeric::try_from_limbs(&limbs[..len], negative, scale as i16).map_err(
        |e| match e {
            NumericError::Allocation => Error::Allocation,
            _ => Error::Overflow,
        },
    )?;
    let actual = output.allocated_bytes().ok_or(Error::ByteLimit)?;
    let extra = actual.saturating_sub(requested);
    budget.work(extra.checked_mul(2).ok_or(Error::WorkLimit)?)?;
    budget.bytes(extra)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wide_output_backing_is_admitted_before_construction() {
        let bound = |bytes| Budget {
            remaining_bytes: bytes,
            remaining_work: 100_000_000,
        };
        assert_eq!(
            finalize(i256::ONE, 3, -1000, &mut bound(16 * 1024)),
            Err(Error::ByteLimit)
        );
        let value = finalize(i256::ONE, 3, -1000, &mut bound(16 * 1024 + 4096)).unwrap();
        assert!(value.wide_coefficient().is_some());
        assert_eq!(value.to_string(), "3".repeat(1000));
    }
}

#[path = "joined_avg_finalizer.rs"]
pub(super) mod joined_avg_finalizer;
