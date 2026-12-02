//! Shared logical values and identities for the in-memory semantic kernel.

pub mod decimal;
pub mod numeric;
pub mod scaled_numeric;

/// Exact scale-zero coefficient for derived NUMERIC results.
pub use arrow_buffer::i256 as NumericInteger;
use decimal::{Decimal, DecimalType};
use scaled_numeric::ScaledNumeric;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RelationId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FieldId(pub u64);

/// An epoch within one transaction domain. An exclusive upper includes epochs
/// strictly below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Epoch(pub u64);

impl Epoch {
    pub fn checked_next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogicalType {
    Boolean,
    SmallInt,
    Integer,
    BigInt,
    /// Derived NUMERIC for bounded direct integer/decimal SUM; general inputs are unsupported.
    Numeric,
    Decimal(DecimalType),
    BinaryUtf8V1,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub id: FieldId,
    pub name: String,
    pub data_type: LogicalType,
    pub nullable: bool,
}

/// Ordered fields with unique stable identities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema(Vec<Field>);

impl Schema {
    pub fn new(fields: Vec<Field>) -> Result<Self, FieldId> {
        let mut ids = std::collections::BTreeSet::new();
        for field in &fields {
            if !ids.insert(field.id) {
                return Err(field.id);
            }
        }
        Ok(Self(fields))
    }

    /// Heap capacity owned by this schema, excluding the Schema value itself.
    pub fn allocated_bytes(&self) -> Option<usize> {
        let fields = self
            .0
            .capacity()
            .checked_mul(std::mem::size_of::<Field>())?;
        self.0.iter().try_fold(fields, |bytes, field| {
            bytes.checked_add(field.name.capacity())
        })
    }

    pub fn fields(&self) -> &[Field] {
        &self.0
    }
}

/// NULL takes its logical type from its field. UTF-8 compares by encoded bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Null,
    Boolean(bool),
    SmallInt(i16),
    Integer(i32),
    BigInt(i64),
    Numeric(ScaledNumeric),
    Decimal(Decimal),
    Text(String),
}

impl Value {
    /// Fallible copying for caller- or budget-owned row construction.
    pub fn try_clone(&self) -> Result<Self, std::collections::TryReserveError> {
        Ok(match self {
            Self::Null => Self::Null,
            Self::Boolean(v) => Self::Boolean(*v),
            Self::SmallInt(v) => Self::SmallInt(*v),
            Self::Integer(v) => Self::Integer(*v),
            Self::BigInt(v) => Self::BigInt(*v),
            Self::Numeric(v) => Self::Numeric(v.try_clone()?),
            Self::Decimal(v) => Self::Decimal(*v),
            Self::Text(v) => {
                let mut text = String::new();
                text.try_reserve_exact(v.len())?;
                text.push_str(v);
                Self::Text(text)
            }
        })
    }

    /// Heap capacity owned by a value, excluding its inline storage.
    pub fn allocated_bytes(&self) -> Option<usize> {
        #[cfg(test)]
        VALUE_METADATA_VISITS.with(|visits| visits.set(visits.get() + 1));
        match self {
            Self::Text(text) => Some(text.capacity()),
            Self::Numeric(value) => value.allocated_bytes(),
            _ => Some(0),
        }
    }
}

#[cfg(test)]
std::thread_local! {
    static VALUE_METADATA_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Owned value backing bytes and NUMERIC count, obtained in one slice visit.
/// The caller accounts separately for the slice's own allocation capacity.
pub fn values_allocated_bytes_and_numeric_count(values: &[Value]) -> Option<(usize, usize)> {
    values
        .iter()
        .try_fold((0usize, 0usize), |(bytes, count), value| {
            Some((
                bytes.checked_add(value.allocated_bytes()?)?,
                count.checked_add(usize::from(matches!(value, Value::Numeric(_))))?,
            ))
        })
}

/// Extra bounded work for comparing a value slice, beyond byte scanning.
/// Callers must separately precharge visiting the slice itself.
pub fn numeric_comparison_work(values: &[Value]) -> Option<usize> {
    numeric_comparison_work_for_count(
        values
            .iter()
            .filter(|v| {
                #[cfg(test)]
                VALUE_METADATA_VISITS.with(|visits| visits.set(visits.get() + 1));
                matches!(v, Value::Numeric(_))
            })
            .count(),
    )
}

/// Comparison work for a NUMERIC count obtained during a separately charged visit.
pub fn numeric_comparison_work_for_count(count: usize) -> Option<usize> {
    count.checked_mul(scaled_numeric::COMPARISON_WORK)
}

/// Equality and ordering apply within one schema. Validate against the target
/// schema when admitting an existing row to a typed relation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Row(Vec<Value>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowError {
    Arity { expected: usize, actual: usize },
    UnexpectedNull(FieldId),
    WrongType(FieldId),
}

impl Row {
    pub fn new(schema: &Schema, values: Vec<Value>) -> Result<Self, RowError> {
        let row = Self(values);
        row.validate(schema)?;
        Ok(row)
    }

    pub fn validate(&self, schema: &Schema) -> Result<(), RowError> {
        let fields = schema.fields();
        let values = self.values();
        if fields.len() != values.len() {
            return Err(RowError::Arity {
                expected: fields.len(),
                actual: values.len(),
            });
        }
        for (field, value) in fields.iter().zip(values) {
            let actual = match value {
                Value::Null if field.nullable => continue,
                Value::Null => return Err(RowError::UnexpectedNull(field.id)),
                Value::Boolean(_) => LogicalType::Boolean,
                Value::SmallInt(_) => LogicalType::SmallInt,
                Value::Integer(_) => LogicalType::Integer,
                Value::BigInt(_) => LogicalType::BigInt,
                Value::Numeric(_) => LogicalType::Numeric,
                Value::Decimal(value) => LogicalType::Decimal(value.data_type()),
                Value::Text(_) => LogicalType::BinaryUtf8V1,
            };
            if field.data_type != actual {
                return Err(RowError::WrongType(field.id));
            }
        }
        Ok(())
    }

    /// Heap capacity owned by this row, excluding the Row value itself.
    pub fn allocated_bytes(&self) -> Option<usize> {
        self.allocated_bytes_and_numeric().map(|(bytes, _)| bytes)
    }

    /// Return owned heap capacity and whether the row contains a NUMERIC value.
    pub fn allocated_bytes_and_numeric(&self) -> Option<(usize, bool)> {
        let values = self
            .0
            .capacity()
            .checked_mul(std::mem::size_of::<Value>())?;
        self.0
            .iter()
            .try_fold((values, false), |(bytes, numeric), value| {
                Some((
                    bytes.checked_add(value.allocated_bytes()?)?,
                    numeric || matches!(value, Value::Numeric(_)),
                ))
            })
    }

    /// Return row backing bytes and NUMERIC count in one value-slice visit.
    pub fn allocated_bytes_and_numeric_count(&self) -> Option<(usize, usize)> {
        let capacity = self
            .0
            .capacity()
            .checked_mul(std::mem::size_of::<Value>())?;
        let (bytes, count) = values_allocated_bytes_and_numeric_count(&self.0)?;
        Some((capacity.checked_add(bytes)?, count))
    }

    pub fn values(&self) -> &[Value] {
        &self.0
    }

    pub fn try_clone(&self) -> Result<Self, std::collections::TryReserveError> {
        let mut values = Vec::new();
        values.try_reserve_exact(self.0.len())?;
        for value in &self.0 {
            values.push(value.try_clone()?);
        }
        Ok(Self(values))
    }
}

/// A signed delta multiplicity. Snapshot admission checks nonnegativity after
/// consolidating an entire epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Weight(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WeightOverflow;

impl Weight {
    pub fn checked_add(self, rhs: Self) -> Result<Self, WeightOverflow> {
        self.0.checked_add(rhs.0).map(Self).ok_or(WeightOverflow)
    }

    pub fn checked_mul(self, rhs: Self) -> Result<Self, WeightOverflow> {
        self.0.checked_mul(rhs.0).map(Self).ok_or(WeightOverflow)
    }

    pub fn consolidate(weights: &[Self]) -> Result<Self, WeightOverflow> {
        // A slice on supported targets has fewer than 2^64 elements. Every
        // partial sum of that many signed i64 terms fits in i128.
        let total: i128 = weights.iter().map(|weight| i128::from(weight.0)).sum();
        i64::try_from(total).map(Self).map_err(|_| WeightOverflow)
    }
}

#[cfg(test)]
mod metadata_visit_tests {
    use super::*;

    fn sample() -> Row {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "a".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "b".into(),
                data_type: LogicalType::BinaryUtf8V1,
                nullable: false,
            },
        ])
        .unwrap();
        Row::new(
            &schema,
            vec![Value::BigInt(1), Value::Text("example".into())],
        )
        .unwrap()
    }

    #[test]
    fn value_metadata_visits_each_value_once() {
        let row = sample();
        VALUE_METADATA_VISITS.with(|visits| visits.set(0));
        values_allocated_bytes_and_numeric_count(row.values()).unwrap();
        VALUE_METADATA_VISITS.with(|visits| assert_eq!(visits.get(), row.values().len()));
    }

    #[test]
    fn row_metadata_visits_each_value_once() {
        let row = sample();
        VALUE_METADATA_VISITS.with(|visits| visits.set(0));
        row.allocated_bytes_and_numeric_count().unwrap();
        VALUE_METADATA_VISITS.with(|visits| assert_eq!(visits.get(), row.values().len()));
    }
}
