//! Compact derived NUMERIC values for exact homogeneous decimal SUM.
//!
//! This holds an i256 coefficient and signed decimal scale without expanding
//! zeroes. It covers direct DECIMAL SUM, not general AVG result magnitudes.
use arrow_buffer::i256;
use std::cmp::Ordering;
use std::fmt::{self, Write};

/// Conservative logical work units for one scaled comparison. Arrow's two
/// fixed-width divisions per operand use at most four u64 limbs; two 78-byte
/// renderings and their digit comparisons remain below this fixed charge.
pub const COMPARISON_WORK: usize = 8192;

#[derive(Clone, Copy, Debug)]
pub struct ScaledNumeric {
    coefficient: [u8; 32],
    scale: i16,
}

impl ScaledNumeric {
    pub fn new(coefficient: i256, scale: i16) -> Option<Self> {
        (-1000..=1000).contains(&scale).then_some(Self {
            coefficient: coefficient.to_le_bytes(),
            scale,
        })
    }
    pub fn coefficient(self) -> i256 {
        i256::from_le_bytes(self.coefficient)
    }
    pub fn scale(self) -> i16 {
        self.scale
    }
    pub fn display_scale(self) -> u16 {
        self.scale.max(0) as u16
    }
    pub(crate) fn compare(a: i256, sa: i16, b: i256, sb: i16) -> Ordering {
        // The overwhelmingly common homogeneous-scale path stays a single
        // fixed-width integer comparison, including direct SUM epoch output.
        if sa == sb {
            return a.cmp(&b);
        }
        if a == i256::ZERO {
            return i256::ZERO.cmp(&b);
        }
        if b == i256::ZERO {
            return a.cmp(&i256::ZERO);
        }
        let an = a < i256::ZERO;
        let bn = b < i256::ZERO;
        if an != bn {
            return if an {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let a = Digits::from(a);
        let b = Digits::from(b);
        let ae = a.len as i32 - i32::from(sa);
        let be = b.len as i32 - i32::from(sb);
        let mut order = ae.cmp(&be);
        if order == Ordering::Equal {
            for i in 0..a.len.max(b.len) {
                order = a.at(i).cmp(&b.at(i));
                if order != Ordering::Equal {
                    break;
                }
            }
        }
        if an { order.reverse() } else { order }
    }
}
impl From<i256> for ScaledNumeric {
    fn from(coefficient: i256) -> Self {
        Self {
            coefficient: coefficient.to_le_bytes(),
            scale: 0,
        }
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
        Self::compare(
            self.coefficient(),
            self.scale,
            other.coefficient(),
            other.scale,
        )
    }
}

impl fmt::Display for ScaledNumeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let coefficient = self.coefficient();
        let digits = Digits::from(coefficient);
        if coefficient < i256::ZERO {
            f.write_char('-')?;
        }
        let scale = self.scale;
        if scale <= 0 {
            for i in 0..digits.len {
                f.write_char(char::from(digits.at(i)))?;
            }
            if coefficient != i256::ZERO {
                for _ in 0..scale.unsigned_abs() {
                    f.write_char('0')?;
                }
            }
        } else {
            let scale = scale as usize;
            if scale >= digits.len {
                f.write_str("0.")?;
                for _ in 0..scale - digits.len {
                    f.write_char('0')?;
                }
                for i in 0..digits.len {
                    f.write_char(char::from(digits.at(i)))?;
                }
            } else {
                for i in 0..digits.len {
                    if i == digits.len - scale {
                        f.write_char('.')?;
                    }
                    f.write_char(char::from(digits.at(i)))?;
                }
            }
        }
        Ok(())
    }
}

// Arrow 60 i256 Display uses fixed [u64;4] division and writes at most
// sign + 77 decimal digits. No heap allocation occurs in this stack sink.
struct Digits {
    bytes: [u8; 78],
    start: usize,
    len: usize,
}
impl Digits {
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
    fn at(&self, i: usize) -> u8 {
        if i < self.len {
            self.bytes[self.start + i]
        } else {
            b'0'
        }
    }
}
impl Write for Digits {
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
