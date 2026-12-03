//! Bounded signed coefficient for distinct-direct-source joined integer/DECIMAL SUM.
//!
//! Each source has at most usize::MAX rows of weight at most i64::MAX.
//! SMALLINT and INTEGER retained sums are below 2^269 and 2^285; their
//! old-plus-prefix bounds are below 2^270 and 2^286.
//! A DECIMAL retained absolute coefficient is below 2^381. Each epoch has at most
//! usize::MAX pair terms, each below 2^126 times a coefficient below 2^127,
//! so any old-plus-prefix is below 2^382. This proof excludes lossy roles,
//! UNION, nested joins, and coefficients outside DECIMAL's bound.
use std::cmp::Ordering;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Wide {
    pub(crate) negative: bool,
    words: [u64; 6],
}
impl Wide {
    pub(crate) const ZERO: Self = Self {
        negative: false,
        words: [0; 6],
    };
    pub(crate) fn from_i256(value: arrow_buffer::i256) -> Option<Self> {
        let negative = value < arrow_buffer::i256::ZERO;
        let magnitude = if negative {
            value.checked_neg()?
        } else {
            value
        };
        let bytes = magnitude.to_le_bytes();
        let mut words = [0u64; 6];
        for (word, chunk) in words.iter_mut().zip(bytes.as_chunks::<8>().0) {
            *word = u64::from_le_bytes(*chunk);
        }
        Some(Self { negative, words })
    }
    pub(crate) fn to_i256(self) -> Option<arrow_buffer::i256> {
        if self.words[4..].iter().any(|w| *w != 0) {
            return None;
        }
        let mut bytes = [0u8; 32];
        for (chunk, word) in bytes.as_chunks_mut::<8>().0.iter_mut().zip(self.words) {
            chunk.copy_from_slice(&word.to_le_bytes());
        }
        let magnitude = arrow_buffer::i256::from_le_bytes(bytes);
        if magnitude < arrow_buffer::i256::ZERO {
            return None;
        }
        if self.negative {
            magnitude.checked_neg()
        } else {
            Some(magnitude)
        }
    }
    pub(crate) fn product(a: i128, b: i128) -> Self {
        let neg = (a < 0) ^ (b < 0);
        let (a, b) = (a.unsigned_abs(), b.unsigned_abs());
        let left = [a as u64, (a >> 64) as u64];
        let right = [b as u64, (b >> 64) as u64];
        let mut words = [0u64; 6];
        for i in 0..2 {
            let mut carry = 0u128;
            for j in 0..2 {
                let n = (left[i] as u128) * (right[j] as u128) + (words[i + j] as u128) + carry;
                words[i + j] = n as u64;
                carry = n >> 64;
            }
            words[i + 2] = carry as u64;
        }
        Self {
            negative: neg && words != [0; 6],
            words,
        }
    }
    pub(crate) fn add(self, other: Self) -> Option<Self> {
        let cmp = self.words.iter().rev().cmp(other.words.iter().rev());
        if self.negative == other.negative {
            let mut words = [0; 6];
            let mut carry = 0u128;
            for (i, word) in words.iter_mut().enumerate() {
                let n = self.words[i] as u128 + other.words[i] as u128 + carry;
                *word = n as u64;
                carry = n >> 64;
            }
            (carry == 0).then_some(Self {
                negative: self.negative,
                words,
            })
        } else {
            let (big, small, negative) = if cmp == Ordering::Less {
                (other.words, self.words, other.negative)
            } else {
                (self.words, other.words, self.negative)
            };
            let mut words = [0; 6];
            let mut borrow = false;
            for (i, word) in words.iter_mut().enumerate() {
                let (n, b1) = big[i].overflowing_sub(small[i]);
                let (n, b2) = n.overflowing_sub(u64::from(borrow));
                *word = n;
                borrow = b1 || b2;
            }
            debug_assert!(!borrow);
            Some(Self {
                negative: negative && words != [0; 6],
                words,
            })
        }
    }
    pub(crate) fn to_i64(self) -> Option<i64> {
        if self.words[1..].iter().any(|word| *word != 0) {
            return None;
        }
        let magnitude = self.words[0];
        if self.negative {
            if magnitude == 1u64 << 63 {
                Some(i64::MIN)
            } else {
                i64::try_from(magnitude).ok().map(|n| -n)
            }
        } else {
            i64::try_from(magnitude).ok()
        }
    }
    pub(super) fn words(self) -> [u64; 6] {
        self.words
    }
    pub(crate) fn decimal(self) -> ([u32; 13], usize) {
        let mut words = self.words;
        let mut digits = [0; 13];
        let mut len = 0;
        while words != [0; 6] {
            let mut rem = 0u128;
            for w in words.iter_mut().rev() {
                let n = (rem << 64) | u128::from(*w);
                *w = (n / 1_000_000_000) as u64;
                rem = n % 1_000_000_000;
            }
            digits[len] = rem as u32;
            len += 1;
        }
        (digits, len)
    }
}

#[cfg(test)]
mod tests {
    use super::Wide;
    #[test]
    fn checked_compact_roundtrip_and_overflow() {
        use arrow_buffer::i256;
        for value in [i256::ZERO, i256::ONE, -i256::ONE, i256::MAX, -i256::MAX] {
            assert_eq!(Wide::from_i256(value).unwrap().to_i256(), Some(value));
        }
        assert_eq!(Wide::from_i256(i256::MIN), None);
        let term = Wide::product(i128::MAX, i128::MAX);
        let overflow = term.add(term).unwrap().add(term).unwrap();
        assert_eq!(overflow.to_i256(), None);
    }

    #[test]
    fn checked_i64_boundaries() {
        assert_eq!(Wide::ZERO.to_i64(), Some(0));
        assert_eq!(Wide::product(i64::MAX as i128, 1).to_i64(), Some(i64::MAX));
        assert_eq!(Wide::product(i64::MIN as i128, 1).to_i64(), Some(i64::MIN));
        assert_eq!(Wide::product(i64::MAX as i128 + 1, 1).to_i64(), None);
        assert_eq!(Wide::product(i64::MIN as i128 - 1, 1).to_i64(), None);
        assert_eq!(Wide::product(i128::MAX, 1).to_i64(), None);
    }
    #[test]
    fn extreme_terms_cancel_and_decimal_limbs_are_exact() {
        let m = i64::MAX as i128;
        let d = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
        let mut value = Wide::ZERO;
        for _ in 0..10 {
            value = value.add(Wide::product(m * m, d)).unwrap();
        }
        let (limbs, len) = value.decimal();
        let mut text = limbs[len - 1].to_string();
        for limb in limbs[..len - 1].iter().rev() {
            text.push_str(&format!("{limb:09}"));
        }
        assert_eq!(
            text,
            "85070591730234615847396907784232501248149294082697653841526030922157674987510"
        );
        for _ in 0..10 {
            value = value.add(Wide::product(m * m, -d)).unwrap();
        }
        assert_eq!(value, Wide::ZERO);
        assert_eq!(Wide::product(i128::MIN, 0), Wide::ZERO);
        assert!(Wide::product(i128::MIN, 1).negative);
        assert!(!Wide::product(i128::MIN, -1).negative);
    }
}
