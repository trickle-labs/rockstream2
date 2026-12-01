//! Typed relational meaning for complete, in-memory snapshots.

use rock_core::{Field, FieldId, LogicalType, RelationId, Row, RowError, Schema, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Column(FieldId),
    Literal {
        value: Value,
        data_type: LogicalType,
    },
    Add(Box<Expr>, Box<Expr>),
    Equal(Box<Expr>, Box<Expr>),
    Greater(Box<Expr>, Box<Expr>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanError {
    UnknownField(FieldId),
    WrongExpressionType,
    InvalidLiteral,
    UnsupportedDecimalOperation,
    DuplicateOutput(FieldId),
}

impl Expr {
    fn descriptor(&self, schema: &Schema) -> Result<(LogicalType, bool), PlanError> {
        match self {
            Self::Column(id) => schema
                .fields()
                .iter()
                .find(|field| field.id == *id)
                .map(|field| (field.data_type, field.nullable))
                .ok_or(PlanError::UnknownField(*id)),
            Self::Literal { value, data_type } => {
                let valid = matches!(
                    (value, data_type),
                    (Value::Null, _)
                        | (Value::Boolean(_), LogicalType::Boolean)
                        | (Value::BigInt(_), LogicalType::BigInt)
                        | (Value::Text(_), LogicalType::BinaryUtf8V1)
                ) || matches!((value, data_type),
                    (Value::Decimal(value), LogicalType::Decimal(data_type))
                        if value.data_type() == *data_type);
                if valid {
                    Ok((*data_type, *value == Value::Null))
                } else {
                    Err(PlanError::InvalidLiteral)
                }
            }
            Self::Add(left, right) | Self::Greater(left, right) => {
                let (left_type, left_null) = left.descriptor(schema)?;
                let (right_type, right_null) = right.descriptor(schema)?;
                if left_type != LogicalType::BigInt || right_type != LogicalType::BigInt {
                    return Err(PlanError::WrongExpressionType);
                }
                let result_type = if matches!(self, Self::Add(..)) {
                    LogicalType::BigInt
                } else {
                    LogicalType::Boolean
                };
                Ok((result_type, left_null || right_null))
            }
            Self::Equal(left, right) => {
                let (left_type, left_null) = left.descriptor(schema)?;
                let (right_type, right_null) = right.descriptor(schema)?;
                if left_type != right_type {
                    return Err(PlanError::WrongExpressionType);
                }
                if matches!(left_type, LogicalType::Decimal(_)) {
                    return Err(PlanError::UnsupportedDecimalOperation);
                }
                Ok((LogicalType::Boolean, left_null || right_null))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    pub id: FieldId,
    pub name: String,
    pub expr: Expr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    schema: Schema,
    node: Node,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Source(RelationId),
    Filter {
        input: Box<Plan>,
        predicate: Expr,
    },
    Project {
        input: Box<Plan>,
        expressions: Vec<Projection>,
    },
}

impl Plan {
    pub fn source(id: RelationId, schema: Schema) -> Self {
        Self {
            schema,
            node: Node::Source(id),
        }
    }

    pub fn filter(input: Self, predicate: Expr) -> Result<Self, PlanError> {
        if predicate.descriptor(&input.schema)?.0 != LogicalType::Boolean {
            return Err(PlanError::WrongExpressionType);
        }
        Ok(Self {
            schema: input.schema.clone(),
            node: Node::Filter {
                input: Box::new(input),
                predicate,
            },
        })
    }

    pub fn project(input: Self, expressions: Vec<Projection>) -> Result<Self, PlanError> {
        let fields = expressions
            .iter()
            .map(|projection| {
                let (data_type, nullable) = projection.expr.descriptor(&input.schema)?;
                Ok(Field {
                    id: projection.id,
                    name: projection.name.clone(),
                    data_type,
                    nullable,
                })
            })
            .collect::<Result<Vec<_>, PlanError>>()?;
        let schema = Schema::new(fields).map_err(PlanError::DuplicateOutput)?;
        Ok(Self {
            schema,
            node: Node::Project {
                input: Box::new(input),
                expressions,
            },
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }
    pub fn node(&self) -> &Node {
        &self.node
    }
}

/// Each source is a complete SQL bag at one caller-selected complete cut.
pub type Sources = BTreeMap<RelationId, Vec<(Row, i64)>>;
pub type Bag = BTreeMap<Row, i64>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvaluationError {
    MissingSource(RelationId),
    InvalidRow(RowError),
    InvalidMultiplicity,
    Overflow,
}

fn expression(expr: &Expr, schema: &Schema, row: &Row) -> Result<Value, EvaluationError> {
    match expr {
        Expr::Column(id) => {
            let index = schema
                .fields()
                .iter()
                .position(|field| field.id == *id)
                .expect("validated expression field must exist");
            Ok(row.values()[index].clone())
        }
        Expr::Literal { value, .. } => Ok(value.clone()),
        Expr::Add(left, right) | Expr::Equal(left, right) | Expr::Greater(left, right) => {
            let a = expression(left, schema, row)?;
            let b = expression(right, schema, row)?;
            if a == Value::Null || b == Value::Null {
                return Ok(Value::Null);
            }
            match (expr, a, b) {
                (Expr::Add(..), Value::BigInt(a), Value::BigInt(b)) => {
                    let sum = i128::from(a) + i128::from(b);
                    Ok(Value::BigInt(
                        i64::try_from(sum).map_err(|_| EvaluationError::Overflow)?,
                    ))
                }
                (Expr::Greater(..), Value::BigInt(a), Value::BigInt(b)) => {
                    Ok(Value::Boolean(a > b))
                }
                (Expr::Equal(..), a, b) => Ok(Value::Boolean(a == b)),
                _ => unreachable!("validated expression types must match"),
            }
        }
    }
}

fn consolidate(entries: impl IntoIterator<Item = (Row, i64)>) -> Result<Bag, EvaluationError> {
    let mut wide: BTreeMap<Row, i128> = BTreeMap::new();
    for (row, weight) in entries {
        let count = wide.entry(row).or_default();
        *count = count
            .checked_add(i128::from(weight))
            .ok_or(EvaluationError::Overflow)?;
    }
    wide.into_iter()
        .filter(|(_, count)| *count != 0)
        .map(|(row, count)| {
            Ok((
                row,
                i64::try_from(count).map_err(|_| EvaluationError::Overflow)?,
            ))
        })
        .collect()
}

/// Evaluates validated relational meaning independently of incremental execution.
pub fn evaluate(plan: &Plan, sources: &Sources) -> Result<Bag, EvaluationError> {
    match &plan.node {
        Node::Source(id) => {
            let rows = sources.get(id).ok_or(EvaluationError::MissingSource(*id))?;
            for (row, count) in rows {
                row.validate(&plan.schema)
                    .map_err(EvaluationError::InvalidRow)?;
                if *count < 0 {
                    return Err(EvaluationError::InvalidMultiplicity);
                }
            }
            consolidate(rows.iter().cloned())
        }
        Node::Filter { input, predicate } => {
            let mut result = Vec::new();
            for (row, count) in evaluate(input, sources)? {
                if expression(predicate, &input.schema, &row)? == Value::Boolean(true) {
                    result.push((row, count));
                }
            }
            consolidate(result)
        }
        Node::Project { input, expressions } => {
            let mut result = Vec::new();
            for (row, count) in evaluate(input, sources)? {
                let values = expressions
                    .iter()
                    .map(|projection| expression(&projection.expr, &input.schema, &row))
                    .collect::<Result<Vec<_>, _>>()?;
                let row = Row::new(&plan.schema, values)
                    .expect("validated projection must match its schema");
                result.push((row, count));
            }
            consolidate(result)
        }
    }
}
