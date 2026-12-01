//! Validated logical decimal descriptors and unscaled values.

/// Conservative work charge for one bounded decimal cast, including powers,
/// fixed-width arithmetic and validation over the full declared scale range.
/// At most 38 powers are needed; reference division operands fit in 128 bits.
pub const CAST_WORK: usize = 8192;

/// A declared decimal precision and scale.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DecimalType {
    precision: u8,
    scale: i16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecimalTypeError {
    Precision,
    Scale,
}

impl DecimalType {
    /// The candidate scale range includes PostgreSQL's declared scale range.
    pub fn new(precision: u8, scale: i16) -> Result<Self, DecimalTypeError> {
        if !(1..=38).contains(&precision) {
            return Err(DecimalTypeError::Precision);
        }
        if !(-1000..=1000).contains(&scale) {
            return Err(DecimalTypeError::Scale);
        }
        Ok(Self { precision, scale })
    }

    pub fn precision(self) -> u8 {
        self.precision
    }

    pub fn scale(self) -> i16 {
        self.scale
    }
}

/// A finite value represented as coefficient × 10^(-scale).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Decimal {
    data_type: DecimalType,
    coefficient: i128,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecimalOverflow;

impl Decimal {
    /// The coefficient is already scaled. Rounding and casts are separate.
    pub fn new(data_type: DecimalType, coefficient: i128) -> Result<Self, DecimalOverflow> {
        if coefficient.unsigned_abs() >= 10_u128.pow(u32::from(data_type.precision)) {
            return Err(DecimalOverflow);
        }
        Ok(Self {
            data_type,
            coefficient,
        })
    }

    pub fn data_type(self) -> DecimalType {
        self.data_type
    }

    pub fn coefficient(self) -> i128 {
        self.coefficient
    }

    /// Cast to a declared type, rounding halfway cases away from zero.
    pub fn cast(self, target: DecimalType) -> Result<Self, DecimalOverflow> {
        let shift = i32::from(target.scale) - i32::from(self.data_type.scale);
        let coefficient = if self.coefficient == 0 {
            0
        } else if shift > 0 {
            if shift >= i32::from(target.precision) {
                return Err(DecimalOverflow);
            }
            self.coefficient
                .checked_mul(10_i128.pow(shift as u32))
                .ok_or(DecimalOverflow)?
        } else if shift < -38 {
            0
        } else if shift < 0 {
            let divisor = 10_i128.pow((-shift) as u32);
            let quotient = self.coefficient / divisor;
            let remainder = self.coefficient % divisor;
            if remainder.unsigned_abs() >= (divisor / 2) as u128 {
                quotient + self.coefficient.signum()
            } else {
                quotient
            }
        } else {
            self.coefficient
        };
        Self::new(target, coefficient)
    }
}
