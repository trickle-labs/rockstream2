//! Direct distinct-source joined AVG finalizer.
//!
//! A future caller must prove a completed nonnegative source snapshot with
//! 0 < count < 2^255 and |sum| <= count * (10^38 - 1), at a validated DECIMAL
//! scale in -1000..=1000. The latter bounds the rounded output below 10^2039
//! and is not checked by this private function for arbitrary Wide inputs.
//! 220 words hold any 384-bit magnitude multiplied by at most 10^2000.
use super::*;
use crate::wide_sum::Wide;
use std::mem::size_of;

const JOIN_WORDS: usize = 220;
const JOIN_LIMBS: usize = 231;
// Word/decimal arrays, Wide::decimal's word copy, and bounded scalar/operation
// temporaries are admitted before initialization; output backing is separate.
// The 12 i256 slots cover count, remainder, bit, gap, extended value,
// leading-digit values and checked-operation copies. This is logical stack
// accounting, not a physical stack-usage measurement.
const SCRATCH: usize = size_of::<[u32; JOIN_WORDS]>()
    + size_of::<[u32; JOIN_LIMBS]>()
    + size_of::<[u32; 13]>()
    + size_of::<[u64; 6]>()
    + size_of::<[Wide; 2]>()
    + size_of::<[i256; 12]>()
    + size_of::<[u128; 4]>()
    + size_of::<[usize; 16]>()
    + size_of::<[u64; 8]>()
    + size_of::<[u32; 16]>();
// At most 223*220 scale-word and 231*220 conversion visits, charged 64
// per visit. Each of 7040 bit-division steps uses at most four checked i256
// additions/subtractions, one comparison and fixed bit work. Arrow 60.2.0
// implements each checked operation on two u128 halves; allowing 64 units
// per checked operation and 256 for copies, comparison and bit work fits 512. Wide::decimal
// uses at most 13*6 bounded u128 divisions charged 4096. Denominator leading
// uses at most two i256 divisions and 20 multiplies. One million extra units
// cover scale/rounding, remaining scans, copies and NUMERIC validation.
// Existing direct AVG's 131072/8000000 charges are unchanged.
const WORK: usize = 223 * JOIN_WORDS * 64
    + JOIN_LIMBS * JOIN_WORDS * 64
    + JOIN_WORDS * 32 * 512
    + 13 * 6 * 4096
    + 2 * 4096
    + 20 * 512
    + 1_000_000;

pub(crate) fn finalize_joined(
    sum: Wide,
    count: i256,
    input_scale: i16,
    budget: &mut Budget,
) -> Result<ScaledNumeric, Error> {
    if count <= i256::ZERO {
        return Err(Error::InvalidMultiplicity);
    }
    if !(-1000..=1000).contains(&input_scale) {
        return Err(Error::Overflow);
    }
    budget.work(WORK)?;
    budget.bytes(SCRATCH)?;
    let (digits, len) = sum.decimal();
    let (weight, first) = if len == 0 {
        (0i32, i256::ZERO)
    } else {
        let top = digits[len - 1];
        let top_digits = top.ilog10() as usize + 1;
        let decimal_digits = (len - 1) * 9 + top_digits;
        let exponent = decimal_digits as i32 - 1 - i32::from(input_scale);
        let leading = exponent.rem_euclid(4) as usize + 1;
        let mut first = u64::from(top);
        let mut available = top_digits;
        if available < leading && len > 1 {
            first = first * 1_000_000_000 + u64::from(digits[len - 2]);
            available += 9;
        }
        if available >= leading {
            first /= 10u64.pow((available - leading) as u32);
        } else {
            first *= 10u64.pow((leading - available) as u32);
        }
        (exponent.div_euclid(4), i256::from(first as i64))
    };
    let (den_weight, den_first) = avg::leading(count)?;
    let quotient_weight = weight - den_weight - i32::from(first <= den_first);
    let scale = (16 - 4 * quotient_weight)
        .max(i32::from(input_scale))
        .clamp(0, 1000);
    let shift = u32::try_from(scale - i32::from(input_scale)).map_err(|_| Error::Overflow)?;
    let mut words = [0u32; JOIN_WORDS];
    for (i, word) in sum.words().into_iter().enumerate() {
        words[i * 2] = word as u32;
        words[i * 2 + 1] = (word >> 32) as u32;
    }
    let mut remaining = shift;
    while remaining != 0 {
        let n = remaining.min(9);
        let factor = 10u64.pow(n);
        let mut carry = 0u64;
        for word in &mut words {
            let n = u64::from(*word) * factor + carry;
            *word = n as u32;
            carry = n >> 32;
        }
        if carry != 0 {
            return Err(Error::Overflow);
        }
        remaining -= n;
    }
    let mut rem = i256::ZERO;
    for index in (0..JOIN_WORDS * 32).rev() {
        let mask = 1u32 << (index % 32);
        let bit = i256::from(i64::from((words[index / 32] & mask) != 0));
        // rem < count. Compare rem + bit with count - rem before doubling.
        let gap = count.checked_sub(rem).ok_or(Error::Overflow)?;
        let extended = rem.checked_add(bit).ok_or(Error::Overflow)?;
        if extended >= gap {
            rem = rem
                .checked_sub(gap)
                .and_then(|n| n.checked_add(bit))
                .ok_or(Error::Overflow)?;
            words[index / 32] |= mask;
        } else {
            rem = rem
                .checked_add(rem)
                .and_then(|n| n.checked_add(bit))
                .ok_or(Error::Overflow)?;
            words[index / 32] &= !mask;
        }
    }
    let (half, odd) = count
        .checked_div_rem(i256::from(2))
        .ok_or(Error::Overflow)?;
    if rem >= half.checked_add(odd).ok_or(Error::Overflow)? {
        let mut carry = true;
        for word in &mut words {
            if !carry {
                break;
            }
            let (n, c) = word.overflowing_add(1);
            *word = n;
            carry = c;
        }
        if carry {
            return Err(Error::Overflow);
        }
    }
    let mut limbs = [0u32; JOIN_LIMBS];
    let mut len = 0;
    let mut active = JOIN_WORDS;
    while active != 0 && words[active - 1] == 0 {
        active -= 1;
    }
    while active != 0 {
        if len == JOIN_LIMBS {
            return Err(Error::Overflow);
        }
        let mut rem = 0u64;
        for word in words[..active].iter_mut().rev() {
            let n = (rem << 32) | u64::from(*word);
            *word = (n / 1_000_000_000) as u32;
            rem = n % 1_000_000_000;
        }
        limbs[len] = rem as u32;
        len += 1;
        while active != 0 && words[active - 1] == 0 {
            active -= 1;
        }
    }
    let requested = len.checked_mul(size_of::<u32>()).ok_or(Error::ByteLimit)?;
    budget.bytes(requested)?;
    let output =
        ScaledNumeric::try_from_limbs(&limbs[..len], sum.negative, scale as i16).map_err(|e| {
            match e {
                NumericError::Allocation => Error::Allocation,
                _ => Error::Overflow,
            }
        })?;
    let extra = output
        .allocated_bytes()
        .ok_or(Error::ByteLimit)?
        .saturating_sub(requested);
    budget.work(extra.checked_mul(2).ok_or(Error::WorkLimit)?)?;
    budget.bytes(extra)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn budget() -> Budget {
        Budget {
            remaining_work: WORK + 10_000,
            remaining_bytes: 100_000,
        }
    }
    fn m2() -> i128 {
        let m = i64::MAX as i128;
        m * m
    }
    fn count(n: i64) -> i256 {
        i256::from(m2()).checked_mul(i256::from(n)).unwrap()
    }
    fn magnitude(n: usize, coefficient: i128) -> Wide {
        let mut x = Wide::ZERO;
        for _ in 0..n {
            x = x.add(Wide::product(m2(), coefficient)).unwrap();
        }
        x
    }
    #[test]
    fn raw_python_wide_cancellation_and_extreme_scales() {
        let d = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
        for (sign, expected) in [
            (1, "99999999999999999999999999999999999999"),
            (-1, "-99999999999999999999999999999999999999"),
        ] {
            let value =
                finalize_joined(magnitude(10, sign * d), count(10), 0, &mut budget()).unwrap();
            assert_eq!(value.scale(), 0);
            assert_eq!(value.to_string(), expected);
        }
        let value = finalize_joined(Wide::ZERO, count(20), 0, &mut budget()).unwrap();
        assert_eq!(value.scale(), 56);
        assert_eq!(value.to_string(), format!("0.{}", "0".repeat(56)));
        for sign in [1, -1] {
            let value = finalize_joined(magnitude(2, sign), count(4), 1000, &mut budget()).unwrap();
            assert_eq!(value.scale(), 1000);
            assert_eq!(value.try_coefficient().unwrap(), i256::from(sign));
        }
        let value = finalize_joined(magnitude(1, 1), count(3), -1000, &mut budget()).unwrap();
        assert_eq!(value.scale(), 0);
        assert_eq!(value.to_string(), "3".repeat(1000));
        let value = finalize_joined(magnitude(1, 1), count(3), 1000, &mut budget()).unwrap();
        assert_eq!(value.scale(), 1000);
        assert_eq!(value.try_coefficient().unwrap(), i256::ZERO);
    }
    #[test]
    fn equal_values_keep_independent_display_scale() {
        let make = |n: i128, c: i128| {
            finalize_joined(Wide::product(n, 1), i256::from(c), 0, &mut budget()).unwrap()
        };
        let first = make(15353, 12500);
        let second = make(15353 * 59_971_451, 12500 * 59_971_451);
        assert_eq!(first, second);
        assert_eq!((first.scale(), second.scale()), (20, 16));
        assert_eq!(first.to_string(), "1.22824000000000000000");
        assert_eq!(second.to_string(), "1.2282400000000000");
    }
    #[test]
    fn denominator_and_base_10000_boundaries() {
        let maximum = (i256::ONE << 254) - i256::ONE;
        let zero = finalize_joined(Wide::ZERO, maximum, 0, &mut budget()).unwrap();
        assert_eq!(zero.scale(), 96);
        assert_eq!(zero.try_coefficient().unwrap(), i256::ZERO);
        for invalid in [i256::from(-1), i256::ZERO] {
            assert_eq!(
                finalize_joined(Wide::ZERO, invalid, 0, &mut budget()),
                Err(Error::InvalidMultiplicity)
            );
        }
        for invalid_scale in [-1001, 1001] {
            assert_eq!(
                finalize_joined(Wide::ZERO, i256::ONE, invalid_scale, &mut budget()),
                Err(Error::Overflow)
            );
        }
        for sign in [1i128, -1] {
            let sum = Wide::product(sign * (1i128 << 126), 1i128 << 126);
            let avg = finalize_joined(sum, i256::ONE << 253, 1000, &mut budget()).unwrap();
            assert_eq!(avg.scale(), 1000);
            assert_eq!(avg.try_coefficient().unwrap(), i256::from(sign));
        }
        for (num, den, scale, coefficient) in [
            (9999, 1, 16, "99990000000000000000"),
            (10000, 1, 16, "100000000000000000000"),
            (10001, 1, 16, "100010000000000000000"),
            (1, 9999, 20, "10001000100010001"),
            (1, 10000, 24, "100000000000000000000"),
            (1, 10001, 24, "99990000999900009999"),
        ] {
            let avg =
                finalize_joined(Wide::product(num, 1), i256::from(den), 0, &mut budget()).unwrap();
            assert_eq!(avg.scale(), scale);
            assert_eq!(
                avg.try_coefficient().unwrap(),
                coefficient.parse::<i256>().unwrap()
            );
        }
    }
    #[test]
    fn q2_wide_denominator_rounding_regression() {
        for count in [
            (i256::ONE << 254) + i256::ONE,
            (i256::ONE << 254) + i256::from(2),
            i256::MAX,
        ] {
            for sign in [1i64, -1] {
                let n = if sign == 1 {
                    count
                } else {
                    count.checked_neg().unwrap()
                };
                let value =
                    finalize_joined(Wide::from_i256(n).unwrap(), count, 0, &mut budget()).unwrap();
                assert_eq!(value.scale(), 20);
                assert_eq!(
                    value.try_coefficient().unwrap(),
                    i256::from(sign) * i256::from(10i64.pow(10)) * i256::from(10i64.pow(10))
                );
                let floor = count.checked_div(i256::from(2)).unwrap();
                let odd = count
                    .checked_sub(floor.checked_add(floor).unwrap())
                    .unwrap();
                for (numerator, expected) in
                    [(floor, i64::from(odd == i256::ZERO)), (floor + odd, 1)]
                {
                    let n = if sign == 1 {
                        numerator
                    } else {
                        numerator.checked_neg().unwrap()
                    };
                    let value =
                        finalize_joined(Wide::from_i256(n).unwrap(), count, 1000, &mut budget())
                            .unwrap();
                    assert_eq!(value.scale(), 1000);
                    assert_eq!(
                        value.try_coefficient().unwrap(),
                        i256::from(sign * expected)
                    );
                }
            }
        }
        for count in [(i256::ONE << 254) + i256::ONE, i256::MAX] {
            for sign in [1i64, -1] {
                let magnitude = Wide::from_i256(count).unwrap();
                let magnitude = if sign == 1 {
                    magnitude
                } else {
                    Wide::from_i256(count.checked_neg().unwrap()).unwrap()
                };
                let twice = magnitude.add(magnitude).unwrap();
                let value = finalize_joined(twice, count, 0, &mut budget()).unwrap();
                assert_eq!(value.scale(), 16);
                assert_eq!(
                    value.try_coefficient().unwrap(),
                    i256::from(sign) * i256::from(20_000_000_000_000_000i64)
                );
                let third = count.checked_div(i256::from(3)).unwrap();
                let signed = if sign == 1 {
                    third
                } else {
                    third.checked_neg().unwrap()
                };
                let value =
                    finalize_joined(Wide::from_i256(signed).unwrap(), count, 0, &mut budget())
                        .unwrap();
                assert_eq!(value.scale(), 20);
                assert_eq!(
                    value.try_coefficient().unwrap(),
                    i256::from(sign) * i256::from(33_333_333_333_333_333_333i128)
                );
            }
        }
        let mut exact = Budget {
            remaining_work: WORK,
            remaining_bytes: SCRATCH,
        };
        assert!(finalize_joined(Wide::ZERO, i256::MAX, 0, &mut exact).is_ok());
        let mut short_work = Budget {
            remaining_work: WORK - 1,
            remaining_bytes: SCRATCH,
        };
        assert_eq!(
            finalize_joined(Wide::ZERO, i256::MAX, 0, &mut short_work),
            Err(Error::WorkLimit)
        );
        let mut short_bytes = Budget {
            remaining_work: WORK,
            remaining_bytes: SCRATCH - 1,
        };
        assert_eq!(
            finalize_joined(Wide::ZERO, i256::MAX, 0, &mut short_bytes),
            Err(Error::ByteLimit)
        );
        let max = i256::MAX;
        let high_scale =
            finalize_joined(Wide::from_i256(max).unwrap(), max, -1000, &mut budget()).unwrap();
        assert_eq!(high_scale.scale(), 0);
        assert_eq!(high_scale.to_string(), format!("1{}", "0".repeat(1000)));
    }
    #[test]
    fn independent_fraction_oracle_wide_cases() {
        for line in include_str!("../../../fixtures/g1-q2-avg/expected.tsv").lines() {
            let fields: Vec<_> = line.split('|').collect();
            let [
                case,
                raw_sum,
                raw_count,
                raw_input_scale,
                raw_scale,
                expected,
                _,
                _,
            ] = fields.as_slice()
            else {
                panic!("invalid oracle row")
            };
            let negative = raw_sum.starts_with('-');
            let mut sum = Wide::ZERO;
            for digit in raw_sum.trim_start_matches('-').bytes() {
                let old = sum;
                for _ in 0..9 {
                    sum = sum.add(old).unwrap();
                }
                sum = sum.add(Wide::product(i128::from(digit - b'0'), 1)).unwrap();
            }
            if negative {
                sum.negative = true;
            }
            let count = raw_count.parse::<i256>().unwrap();
            let input_scale = raw_input_scale.parse::<i16>().unwrap();
            let value = finalize_joined(sum, count, input_scale, &mut budget())
                .unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_eq!(value.scale(), raw_scale.parse::<i16>().unwrap(), "{case}");
            let display = value.to_string();
            let digits: String = display.chars().filter(char::is_ascii_digit).collect();
            let digits = digits.trim_start_matches('0');
            let coefficient = if digits.is_empty() {
                "0".into()
            } else if display.starts_with('-') {
                format!("-{digits}")
            } else {
                digits.to_owned()
            };
            assert_eq!(coefficient, *expected, "{case}");
        }
    }
    #[test]
    fn scratch_and_work_admitted_before_use() {
        let mut no_work = Budget {
            remaining_work: WORK - 1,
            remaining_bytes: SCRATCH,
        };
        assert_eq!(
            finalize_joined(Wide::ZERO, i256::ONE, 0, &mut no_work),
            Err(Error::WorkLimit)
        );
        let mut no_bytes = Budget {
            remaining_work: WORK,
            remaining_bytes: SCRATCH - 1,
        };
        assert_eq!(
            finalize_joined(Wide::ZERO, i256::ONE, 0, &mut no_bytes),
            Err(Error::ByteLimit)
        );
        let mut exact = Budget {
            remaining_work: WORK,
            remaining_bytes: SCRATCH,
        };
        assert!(finalize_joined(Wide::ZERO, i256::ONE, 0, &mut exact).is_ok());
        let mut no_output = Budget {
            remaining_work: WORK,
            remaining_bytes: SCRATCH,
        };
        assert_eq!(
            finalize_joined(magnitude(1, 1), count(3), -1000, &mut no_output),
            Err(Error::ByteLimit)
        );
        // 1000 output decimal digits occupy 112 base-10^9 limbs.
        let requested = 112 * size_of::<u32>();
        let mut below = Budget {
            remaining_work: WORK,
            remaining_bytes: SCRATCH + requested - 1,
        };
        assert_eq!(
            finalize_joined(magnitude(1, 1), count(3), -1000, &mut below),
            Err(Error::ByteLimit)
        );
        // A generous success case allows allocator capacity beyond the request;
        // that excess remains charged after allocation (P2.5 physical gap).
        let mut sufficient = Budget {
            remaining_work: WORK + 100_000,
            remaining_bytes: SCRATCH + requested + 100_000,
        };
        assert_eq!(
            finalize_joined(magnitude(1, 1), count(3), -1000, &mut sufficient)
                .unwrap()
                .to_string(),
            "3".repeat(1000)
        );
    }
}
