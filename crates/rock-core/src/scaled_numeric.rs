//! Bounded derived NUMERIC values with compact inline coefficients.
use arrow_buffer::i256;
use std::{
    cmp::Ordering,
    collections::TryReserveError,
    fmt::{self, Write},
};

/// Covers both operands, even when a narrow probe meets a wide retained value.
/// Wide/wide comparisons align one operand to a limb boundary after at most
/// nine leading digits, so at most 231 blocks cost 24+4 units each; leading
/// digits and fixed handling add at most 512: 231*28+512 = 6980. A mixed
/// wide/inline comparison costs at most 231*4 + 9*64 + 512 + 512 = 2524;
/// two inline operands cost at most 2*9*64 + 2*512 + 512 = 2688. Arrow's
/// i256 formatting uses fixed four-limb arithmetic on both 32- and 64-bit
/// targets. Division/remainder counts as a logical operation; physical CPU
/// qualification remains P2.5.
pub const COMPARISON_WORK: usize = 8192;
const BASE: u32 = 1_000_000_000;
const MAX_LIMBS: usize = 231;
#[cfg(test)]
thread_local! {
    static WIDE_BLOCK_COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}
const POW10: [u32; 10] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    BASE,
];

#[derive(Clone, Debug)]
enum Repr {
    Small {
        coefficient: [u8; 32],
        scale: i16,
    },
    Wide {
        limbs: Vec<u32>,
        negative: bool,
        scale: i16,
    },
}
/// One derived NUMERIC identity; wide limbs are base 10^9, least significant first.
#[derive(Clone, Debug)]
pub struct ScaledNumeric(Repr);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericError {
    Scale,
    Digit,
    TooWide,
    Allocation,
}

impl ScaledNumeric {
    pub fn new(coefficient: i256, scale: i16) -> Option<Self> {
        (-1000..=1000).contains(&scale).then_some(Self(Repr::Small {
            coefficient: coefficient.to_le_bytes(),
            scale,
        }))
    }
    /// Construct from nonnegative base-10^9 limbs, with a separate sign.
    pub fn try_from_limbs(limbs: &[u32], negative: bool, scale: i16) -> Result<Self, NumericError> {
        if !(-1000..=1000).contains(&scale) {
            return Err(NumericError::Scale);
        }
        if limbs.len() > MAX_LIMBS {
            return Err(NumericError::TooWide);
        }
        if limbs.iter().any(|limb| *limb >= BASE) {
            return Err(NumericError::Digit);
        }
        let len = limbs.iter().rposition(|v| *v != 0).map_or(0, |i| i + 1);
        if len > MAX_LIMBS || (len == MAX_LIMBS && limbs[len - 1] >= 100_000_000) {
            return Err(NumericError::TooWide);
        }
        let mut small = Some(i256::ZERO);
        for limb in limbs[..len].iter().rev() {
            small = small
                .and_then(|n| n.checked_mul(i256::from(i64::from(BASE))))
                .and_then(|n| {
                    if negative {
                        n.checked_sub(i256::from(i64::from(*limb)))
                    } else {
                        n.checked_add(i256::from(i64::from(*limb)))
                    }
                });
        }
        if let Some(n) = small {
            return Ok(Self::new(n, scale).expect("validated scale"));
        }
        let mut out = Vec::new();
        out.try_reserve_exact(len)
            .map_err(|_| NumericError::Allocation)?;
        out.extend_from_slice(&limbs[..len]);
        Ok(Self(Repr::Wide {
            limbs: out,
            negative,
            scale,
        }))
    }
    pub fn try_coefficient(&self) -> Option<i256> {
        match &self.0 {
            Repr::Small { coefficient, .. } => Some(i256::from_le_bytes(*coefficient)),
            Repr::Wide { .. } => None,
        }
    }
    /// Wide coefficient as (negative, little-endian base-10^9 limbs).
    pub fn wide_coefficient(&self) -> Option<(bool, &[u32])> {
        match &self.0 {
            Repr::Small { .. } => None,
            Repr::Wide {
                limbs, negative, ..
            } => Some((*negative, limbs)),
        }
    }
    pub fn scale(&self) -> i16 {
        match &self.0 {
            Repr::Small { scale, .. } | Repr::Wide { scale, .. } => *scale,
        }
    }
    pub fn display_scale(&self) -> u16 {
        self.scale().max(0) as u16
    }
    pub fn allocated_bytes(&self) -> Option<usize> {
        match &self.0 {
            Repr::Small { .. } => Some(0),
            Repr::Wide { limbs, .. } => limbs.capacity().checked_mul(std::mem::size_of::<u32>()),
        }
    }
    pub fn try_clone(&self) -> Result<Self, TryReserveError> {
        match &self.0 {
            Repr::Small { coefficient, scale } => Ok(Self(Repr::Small {
                coefficient: *coefficient,
                scale: *scale,
            })),
            Repr::Wide {
                limbs,
                negative,
                scale,
            } => {
                let mut copy = Vec::new();
                copy.try_reserve_exact(limbs.len())?;
                copy.extend_from_slice(limbs);
                Ok(Self(Repr::Wide {
                    limbs: copy,
                    negative: *negative,
                    scale: *scale,
                }))
            }
        }
    }
    fn negative(&self) -> bool {
        match &self.0 {
            Repr::Small { coefficient, .. } => i256::from_le_bytes(*coefficient) < i256::ZERO,
            Repr::Wide { negative, .. } => *negative,
        }
    }
    fn zero(&self) -> bool {
        matches!(&self.0, Repr::Small { coefficient, .. } if i256::from_le_bytes(*coefficient) == i256::ZERO)
    }
}
impl From<i256> for ScaledNumeric {
    fn from(coefficient: i256) -> Self {
        Self::new(coefficient, 0).expect("zero scale")
    }
}
impl PartialEq for ScaledNumeric {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for ScaledNumeric {}
impl PartialOrd for ScaledNumeric {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ScaledNumeric {
    fn cmp(&self, other: &Self) -> Ordering {
        if let (Some(a), Some(b)) = (self.try_coefficient(), other.try_coefficient())
            && self.scale() == other.scale()
        {
            return a.cmp(&b);
        }
        if self.zero() {
            return if other.zero() {
                Ordering::Equal
            } else if other.negative() {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        if other.zero() {
            return if self.negative() {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let negative = self.negative();
        if negative != other.negative() {
            return if negative {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let a = Digits::new(self);
        let b = Digits::new(other);
        let mut order = (a.len() as i32 - i32::from(self.scale()))
            .cmp(&(b.len() as i32 - i32::from(other.scale())));
        if order == Ordering::Equal {
            let leading = match (&a, &b) {
                (Digits::Wide { top: a, .. }, Digits::Wide { top: b, .. }) => (*a).min(*b),
                (Digits::Wide { top, .. }, _) | (_, Digits::Wide { top, .. }) => *top,
                _ => 0,
            };
            for i in 0..leading {
                order = a.at(i).cmp(&b.at(i));
                if order != Ordering::Equal {
                    break;
                }
            }
            if order == Ordering::Equal {
                for start in (leading..a.len().max(b.len())).step_by(9) {
                    order = a.chunk(start).cmp(&b.chunk(start));
                    if order != Ordering::Equal {
                        break;
                    }
                }
            }
        }
        if negative { order.reverse() } else { order }
    }
}
impl fmt::Display for ScaledNumeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let digits = Digits::new(self);
        if self.negative() {
            f.write_char('-')?;
        }
        let scale = self.scale();
        if scale <= 0 {
            for i in 0..digits.len() {
                f.write_char(char::from(digits.at(i)))?;
            }
            if !self.zero() {
                for _ in 0..scale.unsigned_abs() {
                    f.write_char('0')?;
                }
            }
        } else {
            let scale = scale as usize;
            if scale >= digits.len() {
                f.write_str("0.")?;
                for _ in 0..scale - digits.len() {
                    f.write_char('0')?;
                }
                for i in 0..digits.len() {
                    f.write_char(char::from(digits.at(i)))?;
                }
            } else {
                for i in 0..digits.len() {
                    if i == digits.len() - scale {
                        f.write_char('.')?;
                    }
                    f.write_char(char::from(digits.at(i)))?;
                }
            }
        }
        Ok(())
    }
}
enum Digits<'a> {
    Small(SmallDigits),
    Wide { limbs: &'a [u32], top: usize },
}
impl<'a> Digits<'a> {
    fn new(value: &'a ScaledNumeric) -> Self {
        match &value.0 {
            Repr::Small { coefficient, .. } => {
                Self::Small(SmallDigits::from(i256::from_le_bytes(*coefficient)))
            }
            Repr::Wide { limbs, .. } => Self::Wide {
                limbs,
                top: limbs.last().expect("nonempty wide").ilog10() as usize + 1,
            },
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Small(d) => d.len,
            Self::Wide { limbs, top } => (limbs.len() - 1) * 9 + top,
        }
    }
    fn at(&self, i: usize) -> u8 {
        if i >= self.len() {
            return b'0';
        }
        match self {
            Self::Small(d) => d.bytes[d.start + i],
            Self::Wide { limbs, top } => {
                let (limb, digit) = if i < *top {
                    (limbs.len() - 1, *top - 1 - i)
                } else {
                    let j = i - top;
                    (limbs.len() - 2 - j / 9, 8 - j % 9)
                };
                b'0' + ((limbs[limb] / POW10[digit]) % 10) as u8
            }
        }
    }

    // Nine leading decimal digits at a time; missing trailing digits are zero.
    fn chunk(&self, start: usize) -> u32 {
        if start >= self.len() {
            return 0;
        }
        match self {
            Self::Small(_) => (0..9).fold(0, |n, i| n * 10 + u32::from(self.at(start + i) - b'0')),
            Self::Wide { limbs, top } => {
                if start < *top {
                    #[cfg(test)]
                    WIDE_BLOCK_COUNTS.with(|counts| {
                        let (aligned, shifted) = counts.get();
                        counts.set((aligned, shifted + 1));
                    });
                    let remaining = top - start;
                    let first = (limbs[limbs.len() - 1] % POW10[remaining]) * POW10[9 - remaining];
                    let next = limbs.get(limbs.len() - 2).copied().unwrap_or(0) / POW10[remaining];
                    first + next
                } else {
                    let position = start - top;
                    let group = position / 9;
                    if group >= limbs.len() - 1 {
                        return 0;
                    }
                    let shift = position % 9;
                    let index = limbs.len() - 2 - group;
                    if shift == 0 {
                        #[cfg(test)]
                        WIDE_BLOCK_COUNTS.with(|counts| {
                            let (aligned, shifted) = counts.get();
                            counts.set((aligned + 1, shifted));
                        });
                        return limbs[index];
                    }
                    #[cfg(test)]
                    WIDE_BLOCK_COUNTS.with(|counts| {
                        let (aligned, shifted) = counts.get();
                        counts.set((aligned, shifted + 1));
                    });
                    let first =
                        (u64::from(limbs[index]) * u64::from(POW10[shift])) % u64::from(BASE);
                    let next = index
                        .checked_sub(1)
                        .map_or(0, |i| limbs[i] / POW10[9 - shift]);
                    first as u32 + next
                }
            }
        }
    }
}
struct SmallDigits {
    bytes: [u8; 78],
    start: usize,
    len: usize,
}
impl SmallDigits {
    fn from(value: i256) -> Self {
        let mut result = Self {
            bytes: [0; 78],
            start: 0,
            len: 0,
        };
        write!(&mut result, "{value}").expect("i256 decimal fits 78 bytes");
        if result.bytes[0] == b'-' {
            result.start = 1;
            result.len -= 1;
        }
        result
    }
}
impl Write for SmallDigits {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let end = self.len.checked_add(text.len()).ok_or(fmt::Error)?;
        self.bytes
            .get_mut(self.len..end)
            .ok_or(fmt::Error)?
            .copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}

#[cfg(test)]
mod comparison_work_tests {
    use super::*;

    fn from_digits(digits: &str, scale: i16) -> ScaledNumeric {
        let limbs = digits
            .as_bytes()
            .rchunks(9)
            .map(|part| std::str::from_utf8(part).unwrap().parse::<u32>().unwrap())
            .collect::<Vec<_>>();
        ScaledNumeric::try_from_limbs(&limbs, false, scale).unwrap()
    }

    #[test]
    fn long_equal_wide_values_use_one_aligned_limb_per_block() {
        let digits = "9".repeat(2077);
        let a = from_digits(&digits, 0);
        let b = from_digits(&format!("{digits}0"), 1);
        WIDE_BLOCK_COUNTS.with(|counts| counts.set((0, 0)));
        assert_eq!(a, b);
        let (aligned, shifted) = WIDE_BLOCK_COUNTS.with(std::cell::Cell::get);
        assert!(aligned >= 230, "aligned={aligned}, shifted={shifted}");
        assert!(shifted <= 231, "aligned={aligned}, shifted={shifted}");
        assert!(
            aligned + shifted <= 462,
            "aligned={aligned}, shifted={shifted}"
        );
    }
}
