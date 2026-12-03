//! Fixed-width sign-magnitude integer for bounded joined SUM coefficients.
use core::{cmp::Ordering, fmt};
use crypto_bigint::{CheckedAdd, CheckedSub, Limb, NonZero, U128, U256, U384};
use rock_core::NumericInteger as i256;

/// Exact signed magnitude with 384 magnitude bits; zero has one encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WideInteger {
    negative: bool,
    magnitude: U384,
}
impl WideInteger {
    pub const ZERO: Self = Self {
        negative: false,
        magnitude: U384::ZERO,
    };
    pub fn from_i128(n: i128) -> Self {
        Self {
            negative: n < 0,
            magnitude: U384::from(n.unsigned_abs()),
        }
    }
    pub fn checked_add(self, other: Self) -> Option<Self> {
        let (negative, magnitude) = if self.negative == other.negative {
            (
                self.negative,
                Option::<U384>::from(self.magnitude.checked_add(&other.magnitude))?,
            )
        } else if self.magnitude >= other.magnitude {
            (
                self.negative,
                Option::<U384>::from(self.magnitude.checked_sub(&other.magnitude))?,
            )
        } else {
            (
                other.negative,
                Option::<U384>::from(other.magnitude.checked_sub(&self.magnitude))?,
            )
        };
        Some(Self {
            negative: negative && magnitude != U384::ZERO,
            magnitude,
        })
    }
    pub fn checked_mul_i128(self, factor: i128) -> Option<Self> {
        let magnitude = Option::<U384>::from(
            self.magnitude
                .checked_mul(&U128::from(factor.unsigned_abs())),
        )?;
        Some(Self {
            negative: magnitude != U384::ZERO && (self.negative ^ (factor < 0)),
            magnitude,
        })
    }
    pub fn checked_mul_nonnegative_i256(self, factor: i256) -> Option<Self> {
        if factor < i256::ZERO {
            return None;
        }
        let magnitude = Option::<U384>::from(
            self.magnitude
                .checked_mul(&U256::from_le_slice(&factor.to_le_bytes())),
        )?;
        Some(Self {
            negative: self.negative && magnitude != U384::ZERO,
            magnitude,
        })
    }
    pub fn to_i256(self) -> Option<i256> {
        let bytes = self.magnitude.to_le_bytes();
        if bytes[32..].iter().any(|b| *b != 0) {
            return None;
        }
        let mut out: [u8; 32] = bytes[..32].try_into().ok()?;
        if self.negative {
            if out[31] > 0x80 || (out[31] == 0x80 && out[..31].iter().any(|b| *b != 0)) {
                return None;
            }
            let mut carry = true;
            for byte in &mut out {
                let (n, next) = (!*byte).overflowing_add(u8::from(carry));
                *byte = n;
                carry = next;
            }
        } else if out[31] & 0x80 != 0 {
            return None;
        }
        Some(i256::from_le_bytes(out))
    }
    pub fn decimal_limbs(self) -> ([u32; 13], usize) {
        let mut limbs = [0; 13];
        let mut len = 0;
        let mut magnitude = self.magnitude;
        let base = NonZero::new(Limb::from(1_000_000_000u32)).unwrap();
        while magnitude != U384::ZERO {
            let (next, remainder) = magnitude.div_rem_limb(base);
            limbs[len] = remainder.0 as u32;
            len += 1;
            magnitude = next;
        }
        (limbs, len)
    }
    pub fn is_negative(self) -> bool {
        self.negative
    }
    pub(crate) fn magnitude_bytes(self) -> [u8; 48] {
        self.magnitude.to_le_bytes().into()
    }
}
impl From<i256> for WideInteger {
    fn from(n: i256) -> Self {
        let negative = n < i256::ZERO;
        let mut bytes = n.to_le_bytes();
        if negative {
            let mut carry = true;
            for byte in &mut bytes {
                let (value, next) = (!*byte).overflowing_add(u8::from(carry));
                *byte = value;
                carry = next;
            }
        }
        let mut wide = [0u8; 48];
        wide[..32].copy_from_slice(&bytes);
        Self {
            negative,
            magnitude: U384::from_le_slice(&wide),
        }
    }
}
impl PartialEq<i256> for WideInteger {
    fn eq(&self, other: &i256) -> bool {
        *self == Self::from(*other)
    }
}
impl Ord for WideInteger {
    fn cmp(&self, rhs: &Self) -> Ordering {
        match (self.negative, rhs.negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (true, true) => rhs.magnitude.cmp(&self.magnitude),
            (false, false) => self.magnitude.cmp(&rhs.magnitude),
        }
    }
}
impl PartialOrd for WideInteger {
    fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
        Some(self.cmp(rhs))
    }
}
impl fmt::Display for WideInteger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut bytes = [0u8; 116];
        let mut at = bytes.len();
        let mut n = self.magnitude;
        let base = NonZero::new(Limb::from(1_000_000_000u32)).unwrap();
        loop {
            let (next, remainder) = n.div_rem_limb(base);
            let mut part = remainder.0 as u32;
            let digits = if next == U384::ZERO {
                let mut x = part;
                let mut count = 1;
                while x >= 10 {
                    x /= 10;
                    count += 1;
                }
                count
            } else {
                9
            };
            for _ in 0..digits {
                at -= 1;
                bytes[at] = b'0' + (part % 10) as u8;
                part /= 10;
            }
            n = next;
            if n == U384::ZERO {
                break;
            }
        }
        if self.negative {
            f.write_str("-")?;
        }
        f.write_str(core::str::from_utf8(&bytes[at..]).map_err(|_| fmt::Error)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn wide(limbs: [u64; 6]) -> WideInteger {
        let mut bytes = [0; 48];
        for (chunk, limb) in bytes.as_chunks_mut::<8>().0.iter_mut().zip(limbs) {
            chunk.copy_from_slice(&limb.to_le_bytes());
        }
        WideInteger {
            negative: false,
            magnitude: U384::from_le_slice(&bytes),
        }
    }

    #[test]
    fn signed_boundaries_cancellation_and_conversion() {
        let min = WideInteger::from(i256::MIN);
        let max = WideInteger::from(i256::MAX);
        assert_eq!(min.to_i256(), Some(i256::MIN));
        assert_eq!(max.to_i256(), Some(i256::MAX));
        let one = WideInteger::from_i128(1);
        assert_eq!(max.checked_add(one).unwrap().to_i256(), None);
        assert_eq!(
            min.checked_add(WideInteger::from_i128(-1))
                .unwrap()
                .to_i256(),
            None
        );
        assert_eq!(min.checked_add(max).unwrap(), WideInteger::from_i128(-1));
        assert_eq!(
            min.checked_add(max).unwrap().checked_add(one).unwrap(),
            WideInteger::ZERO
        );
        let largest = WideInteger {
            negative: false,
            magnitude: U384::MAX,
        };
        assert!(largest.checked_add(one).is_none());
        assert!(largest.checked_mul_i128(2).is_none());
        assert_eq!(
            WideInteger::from_i128(i128::MIN).to_string(),
            i128::MIN.to_string()
        );
    }
    #[test]
    fn limb_carries_match_independently_calculated_products() {
        assert_eq!(
            wide([
                16653068502039449290,
                4596850793224241148,
                4309404618751586772,
                3045435184413602882,
                0,
                0
            ])
            .checked_mul_i128(i128::MAX)
            .unwrap()
            .to_string(),
            "3252505036322430900348329494364044316252560023213995052788960276665866036036393895844951858882086095646354010353974"
        );
        assert_eq!(
            wide([
                16355166236694531120,
                15267744194887271194,
                15523865517579331171,
                11525655596968301396,
                0,
                0
            ])
            .checked_mul_i128(422354293769353264870784953879768986i128)
            .unwrap()
            .to_string(),
            "30556367124015951411400335146656708335945469373865064756212989844528116426523854531507530853179921746320884606176"
        );
        assert_eq!(
            wide([
                15516553937477525667,
                13259376306290194625,
                7291409814490613680,
                8616049663563683720,
                0,
                0
            ])
            .checked_mul_i128(-766216939342294019070599161603888944i128)
            .unwrap()
            .to_string(),
            "-41439939254629021892240851295671093022696535548384497352188771988092802147072493855968763230110066128470079554448"
        );
        assert_eq!(
            wide([
                10155477729467967667,
                507878544612454091,
                13480793436228126786,
                5746711013928530059,
                0,
                0
            ])
            .checked_mul_i128(i128::MIN)
            .unwrap()
            .to_string(),
            "-6137450112467624368765027824958056619544193100897079592266538147780851704197461881578801583735403304889881076957184"
        );
    }
}
