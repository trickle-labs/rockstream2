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

/// Extra bounded work for comparing a value slice, beyond byte scanning.
/// Callers must separately precharge visiting the slice itself.
pub fn numeric_comparison_work(values: &[Value]) -> Option<usize> {
    values
        .iter()
        .filter(|v| matches!(v, Value::Numeric(_)))
        .count()
        .checked_mul(scaled_numeric::COMPARISON_WORK)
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
        let values = self
            .0
            .capacity()
            .checked_mul(std::mem::size_of::<Value>())?;
        self.0.iter().try_fold(values, |bytes, value| {
            let text = match value {
                Value::Text(text) => text.capacity(),
                _ => 0,
            };
            bytes.checked_add(text)
        })
    }

    pub fn values(&self) -> &[Value] {
        &self.0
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
