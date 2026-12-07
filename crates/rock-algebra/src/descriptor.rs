use crate::{AggregateSlot, Expr, Plan, PlanError, Projection};
use rock_core::decimal::{Decimal, DecimalType};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, Value};

const MAGIC: &[u8; 4] = b"RPLN";
const VERSION: u16 = 1;
const MAX_ITEMS: usize = 4096;

impl Plan {
    /// Encode a bounded, versioned recipe that can rebuild this validated plan.
    pub fn encode_descriptor(&self, limit: usize) -> Result<Vec<u8>, PlanError> {
        let mut encoder = Encoder {
            bytes: Vec::new(),
            limit,
        };
        encoder.raw(MAGIC)?;
        encoder.u16(VERSION)?;
        let mut nodes = 0;
        let mut expressions = 0;
        encode_plan(self, &mut encoder, 0, &mut nodes, &mut expressions)?;
        Ok(encoder.bytes)
    }

    /// Decode a versioned plan recipe and revalidate it through the plan constructors.
    pub fn decode_descriptor(bytes: &[u8], limit: usize) -> Result<Self, PlanError> {
        if bytes.len() > limit {
            return Err(PlanError::ResourceLimit);
        }
        let mut decoder = Decoder { bytes, position: 0 };
        if decoder.raw(MAGIC.len())? != MAGIC || decoder.u16()? != VERSION {
            return Err(PlanError::WrongExpressionType);
        }
        let mut nodes = 0;
        let mut expressions = 0;
        let plan = decode_plan(&mut decoder, 0, &mut nodes, &mut expressions)?;
        decoder.finish()?;
        Ok(plan)
    }
}

struct Encoder {
    bytes: Vec<u8>,
    limit: usize,
}

impl Encoder {
    fn raw(&mut self, value: &[u8]) -> Result<(), PlanError> {
        let length = self
            .bytes
            .len()
            .checked_add(value.len())
            .filter(|length| *length <= self.limit)
            .ok_or(PlanError::ResourceLimit)?;
        if length > self.bytes.capacity() {
            let target = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(length)
                .min(self.limit);
            self.bytes
                .try_reserve_exact(target - self.bytes.len())
                .map_err(|_| PlanError::ResourceLimit)?;
        }
        self.bytes.extend_from_slice(value);
        Ok(())
    }
    fn u8(&mut self, value: u8) -> Result<(), PlanError> {
        self.raw(&[value])
    }
    fn u16(&mut self, value: u16) -> Result<(), PlanError> {
        self.raw(&value.to_le_bytes())
    }
    fn u32(&mut self, value: u32) -> Result<(), PlanError> {
        self.raw(&value.to_le_bytes())
    }
    fn u64(&mut self, value: u64) -> Result<(), PlanError> {
        self.raw(&value.to_le_bytes())
    }
    fn i64(&mut self, value: i64) -> Result<(), PlanError> {
        self.raw(&value.to_le_bytes())
    }
    fn i16(&mut self, value: i16) -> Result<(), PlanError> {
        self.raw(&value.to_le_bytes())
    }
    fn i128(&mut self, value: i128) -> Result<(), PlanError> {
        self.raw(&value.to_le_bytes())
    }
    fn count(&mut self, value: usize) -> Result<(), PlanError> {
        if value > MAX_ITEMS {
            return Err(PlanError::ResourceLimit);
        }
        self.u32(u32::try_from(value).map_err(|_| PlanError::ResourceLimit)?)
    }
    fn string(&mut self, value: &str) -> Result<(), PlanError> {
        self.u32(u32::try_from(value.len()).map_err(|_| PlanError::ResourceLimit)?)?;
        self.raw(value.as_bytes())
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Decoder<'a> {
    fn raw(&mut self, length: usize) -> Result<&'a [u8], PlanError> {
        let end = self
            .position
            .checked_add(length)
            .ok_or(PlanError::WrongExpressionType)?;
        let bytes = self
            .bytes
            .get(self.position..end)
            .ok_or(PlanError::WrongExpressionType)?;
        self.position = end;
        Ok(bytes)
    }
    fn u8(&mut self) -> Result<u8, PlanError> {
        Ok(self.raw(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, PlanError> {
        Ok(u16::from_le_bytes(
            self.raw(2)?.try_into().expect("fixed length"),
        ))
    }
    fn u32(&mut self) -> Result<u32, PlanError> {
        Ok(u32::from_le_bytes(
            self.raw(4)?.try_into().expect("fixed length"),
        ))
    }
    fn u64(&mut self) -> Result<u64, PlanError> {
        Ok(u64::from_le_bytes(
            self.raw(8)?.try_into().expect("fixed length"),
        ))
    }
    fn i64(&mut self) -> Result<i64, PlanError> {
        Ok(i64::from_le_bytes(
            self.raw(8)?.try_into().expect("fixed length"),
        ))
    }
    fn i16(&mut self) -> Result<i16, PlanError> {
        Ok(i16::from_le_bytes(
            self.raw(2)?.try_into().expect("fixed length"),
        ))
    }
    fn i128(&mut self) -> Result<i128, PlanError> {
        Ok(i128::from_le_bytes(
            self.raw(16)?.try_into().expect("fixed length"),
        ))
    }
    fn count(&mut self) -> Result<usize, PlanError> {
        let count = usize::try_from(self.u32()?).map_err(|_| PlanError::ResourceLimit)?;
        if count > MAX_ITEMS {
            return Err(PlanError::ResourceLimit);
        }
        Ok(count)
    }
    fn string(&mut self) -> Result<String, PlanError> {
        let length = usize::try_from(self.u32()?).map_err(|_| PlanError::ResourceLimit)?;
        let text =
            std::str::from_utf8(self.raw(length)?).map_err(|_| PlanError::WrongExpressionType)?;
        let mut value = String::new();
        value
            .try_reserve_exact(text.len())
            .map_err(|_| PlanError::ResourceLimit)?;
        value.push_str(text);
        Ok(value)
    }
    fn finish(&self) -> Result<(), PlanError> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(PlanError::WrongExpressionType)
        }
    }
}

fn encode_plan(
    plan: &Plan,
    out: &mut Encoder,
    depth: usize,
    nodes: &mut usize,
    expressions: &mut usize,
) -> Result<(), PlanError> {
    *nodes = nodes.checked_add(1).ok_or(PlanError::ResourceLimit)?;
    if depth >= 128 || *nodes > MAX_ITEMS {
        return Err(PlanError::ResourceLimit);
    }
    use crate::Node;
    match plan.node() {
        Node::Source(id) => {
            out.u8(0)?;
            out.u64(id.0)?;
            encode_schema(plan.schema(), out)?;
        }
        Node::Filter { input, predicate } => {
            out.u8(1)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_expr(predicate, out, 0, expressions)?;
        }
        Node::Project {
            input,
            expressions: projections,
        } => {
            out.u8(2)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            out.count(projections.len())?;
            for projection in projections {
                out.u64(projection.id.0)?;
                out.string(&projection.name)?;
                encode_expr(&projection.expr, out, 0, expressions)?;
            }
        }
        Node::Count {
            input,
            groups,
            expr,
        } => {
            out.u8(3)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            encode_optional_expr(expr.as_ref(), out, expressions)?;
            let result = last_field(plan)?;
            out.u64(result.id.0)?;
            out.string(&result.name)?;
        }
        Node::SumBigInt {
            input,
            groups,
            expr,
        } => {
            out.u8(4)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            encode_expr(expr, out, 0, expressions)?;
            encode_result_field(plan, out)?;
        }
        Node::AvgBigInt {
            input,
            groups,
            expr,
        } => {
            out.u8(5)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            encode_expr(expr, out, 0, expressions)?;
            encode_result_field(plan, out)?;
        }
        Node::AvgDecimal {
            input,
            groups,
            field,
        } => {
            out.u8(6)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            out.u64(field.0)?;
            encode_result_field(plan, out)?;
        }
        Node::SumDecimal {
            input,
            groups,
            field,
        } => {
            out.u8(7)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            out.u64(field.0)?;
            encode_result_field(plan, out)?;
        }
        Node::CountSumDecimal {
            input,
            groups,
            field,
        } => {
            out.u8(8)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            out.u64(field.0)?;
            let count = plan
                .schema()
                .fields()
                .get(groups.len())
                .ok_or(PlanError::WrongExpressionType)?;
            out.u64(count.id.0)?;
            out.string(&count.name)?;
            encode_result_field(plan, out)?;
        }
        Node::OrderedAggregates {
            input,
            groups,
            slots,
            has_avg,
        } => {
            out.u8(9)?;
            encode_plan(input, out, depth + 1, nodes, expressions)?;
            encode_groups(groups, out)?;
            out.count(slots.len())?;
            for slot in slots {
                encode_slot(slot, out, expressions)?;
            }
            out.u8(u8::from(*has_avg))?;
        }
        Node::InnerJoin { left, right, keys } => {
            out.u8(10)?;
            encode_plan(left, out, depth + 1, nodes, expressions)?;
            encode_plan(right, out, depth + 1, nodes, expressions)?;
            out.count(keys.len())?;
            for (left, right) in keys {
                out.u64(left.0)?;
                out.u64(right.0)?;
            }
        }
        Node::UnionAll { left, right } => {
            out.u8(11)?;
            encode_plan(left, out, depth + 1, nodes, expressions)?;
            encode_plan(right, out, depth + 1, nodes, expressions)?;
        }
    }
    Ok(())
}

fn decode_plan(
    input: &mut Decoder<'_>,
    depth: usize,
    nodes: &mut usize,
    expressions: &mut usize,
) -> Result<Plan, PlanError> {
    *nodes = nodes.checked_add(1).ok_or(PlanError::ResourceLimit)?;
    if depth >= 128 || *nodes > MAX_ITEMS {
        return Err(PlanError::ResourceLimit);
    }
    let plan = match input.u8()? {
        0 => Plan::source(RelationId(input.u64()?), decode_schema(input)?),
        1 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            Plan::filter(plan, decode_expr(input, 0, expressions)?)?
        }
        2 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let count = input.count()?;
            let mut projections = Vec::new();
            projections
                .try_reserve_exact(count)
                .map_err(|_| PlanError::ResourceLimit)?;
            for _ in 0..count {
                projections.push(Projection {
                    id: FieldId(input.u64()?),
                    name: input.string()?,
                    expr: decode_expr(input, 0, expressions)?,
                });
            }
            Plan::project(plan, projections)?
        }
        3 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let expr = decode_optional_expr(input, expressions)?;
            let id = FieldId(input.u64()?);
            let name = input.string()?;
            Plan::count(plan, groups, expr, id, name)?
        }
        4 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let expr = decode_expr(input, 0, expressions)?;
            let (id, name) = decode_result_field(input)?;
            Plan::sum_bigint_expr(plan, groups, expr, id, name)?
        }
        5 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let expr = decode_expr(input, 0, expressions)?;
            let (id, name) = decode_result_field(input)?;
            Plan::avg_bigint_expr(plan, groups, expr, id, name)?
        }
        6 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let field = FieldId(input.u64()?);
            let (id, name) = decode_result_field(input)?;
            Plan::avg_decimal(plan, groups, field, id, name)?
        }
        7 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let field = FieldId(input.u64()?);
            let (id, name) = decode_result_field(input)?;
            Plan::sum_decimal(plan, groups, field, id, name)?
        }
        8 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let field = FieldId(input.u64()?);
            let count_id = FieldId(input.u64()?);
            let count_name = input.string()?;
            let sum_id = FieldId(input.u64()?);
            let sum_name = input.string()?;
            Plan::count_sum_decimal(plan, groups, field, count_id, count_name, sum_id, sum_name)?
        }
        9 => {
            let plan = decode_plan(input, depth + 1, nodes, expressions)?;
            let groups = decode_groups(input)?;
            let count = input.count()?;
            let mut slots = Vec::new();
            slots
                .try_reserve_exact(count)
                .map_err(|_| PlanError::ResourceLimit)?;
            for _ in 0..count {
                slots.push(decode_slot(input, expressions)?);
            }
            let has_avg = input.bool()?;
            let plan = Plan::ordered_aggregates(plan, groups, slots)?;
            if !matches!(plan.node(), crate::Node::OrderedAggregates { has_avg: actual, .. } if *actual == has_avg)
            {
                return Err(PlanError::WrongExpressionType);
            }
            plan
        }
        10 => {
            let left = decode_plan(input, depth + 1, nodes, expressions)?;
            let right = decode_plan(input, depth + 1, nodes, expressions)?;
            let count = input.count()?;
            let mut keys = Vec::new();
            keys.try_reserve_exact(count)
                .map_err(|_| PlanError::ResourceLimit)?;
            for _ in 0..count {
                keys.push((FieldId(input.u64()?), FieldId(input.u64()?)));
            }
            Plan::inner_join(left, right, keys)?
        }
        11 => {
            let left = decode_plan(input, depth + 1, nodes, expressions)?;
            let right = decode_plan(input, depth + 1, nodes, expressions)?;
            Plan::union_all(left, right)?
        }
        _ => return Err(PlanError::WrongExpressionType),
    };
    Ok(plan)
}

fn encode_schema(schema: &Schema, out: &mut Encoder) -> Result<(), PlanError> {
    out.count(schema.fields().len())?;
    for field in schema.fields() {
        out.u64(field.id.0)?;
        out.string(&field.name)?;
        encode_type(field.data_type, out)?;
        out.u8(u8::from(field.nullable))?;
    }
    Ok(())
}

fn decode_schema(input: &mut Decoder<'_>) -> Result<Schema, PlanError> {
    let count = input.count()?;
    let mut fields = Vec::new();
    fields
        .try_reserve_exact(count)
        .map_err(|_| PlanError::ResourceLimit)?;
    for _ in 0..count {
        fields.push(Field {
            id: FieldId(input.u64()?),
            name: input.string()?,
            data_type: decode_type(input)?,
            nullable: input.bool()?,
        });
    }
    Schema::new(fields).map_err(|_| PlanError::WrongExpressionType)
}

fn encode_type(value: LogicalType, out: &mut Encoder) -> Result<(), PlanError> {
    match value {
        LogicalType::Boolean => out.u8(0),
        LogicalType::SmallInt => out.u8(1),
        LogicalType::Integer => out.u8(2),
        LogicalType::BigInt => out.u8(3),
        LogicalType::Numeric => out.u8(4),
        LogicalType::Decimal(value) => {
            out.u8(5)?;
            out.u8(value.precision())?;
            out.i16(value.scale())
        }
        LogicalType::BinaryUtf8V1 => out.u8(6),
    }
}

fn decode_type(input: &mut Decoder<'_>) -> Result<LogicalType, PlanError> {
    Ok(match input.u8()? {
        0 => LogicalType::Boolean,
        1 => LogicalType::SmallInt,
        2 => LogicalType::Integer,
        3 => LogicalType::BigInt,
        4 => LogicalType::Numeric,
        5 => LogicalType::Decimal(
            DecimalType::new(input.u8()?, input.i16()?)
                .map_err(|_| PlanError::WrongExpressionType)?,
        ),
        6 => LogicalType::BinaryUtf8V1,
        _ => return Err(PlanError::WrongExpressionType),
    })
}

fn encode_expr(
    expr: &Expr,
    out: &mut Encoder,
    depth: usize,
    nodes: &mut usize,
) -> Result<(), PlanError> {
    *nodes = nodes.checked_add(1).ok_or(PlanError::ResourceLimit)?;
    if depth >= 256 || *nodes > MAX_ITEMS {
        return Err(PlanError::ResourceLimit);
    }
    match expr {
        Expr::Column(id) => {
            out.u8(0)?;
            out.u64(id.0)
        }
        Expr::Literal { value, data_type } => {
            out.u8(1)?;
            encode_value(value, out)?;
            encode_type(*data_type, out)
        }
        Expr::CastDecimal { field, target } => {
            out.u8(2)?;
            out.u64(field.0)?;
            out.u8(target.precision())?;
            out.i16(target.scale())
        }
        Expr::Add(left, right) => encode_binary(3, left, right, out, depth, nodes),
        Expr::Equal(left, right) => encode_binary(4, left, right, out, depth, nodes),
        Expr::Greater(left, right) => encode_binary(5, left, right, out, depth, nodes),
    }
}

fn encode_binary(
    tag: u8,
    left: &Expr,
    right: &Expr,
    out: &mut Encoder,
    depth: usize,
    nodes: &mut usize,
) -> Result<(), PlanError> {
    out.u8(tag)?;
    encode_expr(left, out, depth + 1, nodes)?;
    encode_expr(right, out, depth + 1, nodes)
}

fn decode_expr(
    input: &mut Decoder<'_>,
    depth: usize,
    nodes: &mut usize,
) -> Result<Expr, PlanError> {
    *nodes = nodes.checked_add(1).ok_or(PlanError::ResourceLimit)?;
    if depth >= 256 || *nodes > MAX_ITEMS {
        return Err(PlanError::ResourceLimit);
    }
    Ok(match input.u8()? {
        0 => Expr::Column(FieldId(input.u64()?)),
        1 => Expr::Literal {
            value: decode_value(input)?,
            data_type: decode_type(input)?,
        },
        2 => Expr::CastDecimal {
            field: FieldId(input.u64()?),
            target: DecimalType::new(input.u8()?, input.i16()?)
                .map_err(|_| PlanError::WrongExpressionType)?,
        },
        3 => Expr::Add(
            Box::new(decode_expr(input, depth + 1, nodes)?),
            Box::new(decode_expr(input, depth + 1, nodes)?),
        ),
        4 => Expr::Equal(
            Box::new(decode_expr(input, depth + 1, nodes)?),
            Box::new(decode_expr(input, depth + 1, nodes)?),
        ),
        5 => Expr::Greater(
            Box::new(decode_expr(input, depth + 1, nodes)?),
            Box::new(decode_expr(input, depth + 1, nodes)?),
        ),
        _ => return Err(PlanError::WrongExpressionType),
    })
}

fn encode_value(value: &Value, out: &mut Encoder) -> Result<(), PlanError> {
    match value {
        Value::Null => out.u8(0),
        Value::Boolean(value) => {
            out.u8(1)?;
            out.u8(u8::from(*value))
        }
        Value::BigInt(value) => {
            out.u8(2)?;
            out.i64(*value)
        }
        Value::Text(value) => {
            out.u8(3)?;
            out.string(value)
        }
        Value::Decimal(value) => {
            out.u8(4)?;
            out.u8(value.data_type().precision())?;
            out.i16(value.data_type().scale())?;
            out.i128(value.coefficient())
        }
        Value::SmallInt(_) | Value::Integer(_) | Value::Numeric(_) => {
            Err(PlanError::WrongExpressionType)
        }
    }
}

fn decode_value(input: &mut Decoder<'_>) -> Result<Value, PlanError> {
    Ok(match input.u8()? {
        0 => Value::Null,
        1 => Value::Boolean(input.bool()?),
        2 => Value::BigInt(input.i64()?),
        3 => Value::Text(input.string()?),
        4 => {
            let data_type = DecimalType::new(input.u8()?, input.i16()?)
                .map_err(|_| PlanError::WrongExpressionType)?;
            Value::Decimal(
                Decimal::new(data_type, input.i128()?)
                    .map_err(|_| PlanError::WrongExpressionType)?,
            )
        }
        _ => return Err(PlanError::WrongExpressionType),
    })
}

fn encode_groups(groups: &[FieldId], out: &mut Encoder) -> Result<(), PlanError> {
    out.count(groups.len())?;
    for id in groups {
        out.u64(id.0)?;
    }
    Ok(())
}

fn decode_groups(input: &mut Decoder<'_>) -> Result<Vec<FieldId>, PlanError> {
    let count = input.count()?;
    let mut groups = Vec::new();
    groups
        .try_reserve_exact(count)
        .map_err(|_| PlanError::ResourceLimit)?;
    for _ in 0..count {
        groups.push(FieldId(input.u64()?));
    }
    Ok(groups)
}

fn encode_optional_expr(
    expr: Option<&Expr>,
    out: &mut Encoder,
    nodes: &mut usize,
) -> Result<(), PlanError> {
    match expr {
        Some(expr) => {
            out.u8(1)?;
            encode_expr(expr, out, 0, nodes)
        }
        None => out.u8(0),
    }
}

fn decode_optional_expr(
    input: &mut Decoder<'_>,
    nodes: &mut usize,
) -> Result<Option<Expr>, PlanError> {
    match input.u8()? {
        0 => Ok(None),
        1 => Ok(Some(decode_expr(input, 0, nodes)?)),
        _ => Err(PlanError::WrongExpressionType),
    }
}

fn encode_slot(
    slot: &AggregateSlot,
    out: &mut Encoder,
    expressions: &mut usize,
) -> Result<(), PlanError> {
    if let AggregateSlot::CountExpr { expr, id, name } = slot {
        out.u8(2)?;
        encode_expr(expr, out, 0, expressions)?;
        out.u64(id.0)?;
        return out.string(name);
    }
    let (tag, field, id, name) = match slot {
        AggregateSlot::CountStar { id, name } => (0, None, *id, name),
        AggregateSlot::Count { field, id, name } => (1, Some(*field), *id, name),
        AggregateSlot::CountExpr { .. } => unreachable!("handled above"),
        AggregateSlot::SumInteger { field, id, name } => (3, Some(*field), *id, name),
        AggregateSlot::SumDecimal { field, id, name } => (4, Some(*field), *id, name),
        AggregateSlot::AvgDecimal { field, id, name } => (5, Some(*field), *id, name),
        AggregateSlot::AvgInteger { field, id, name } => (6, Some(*field), *id, name),
    };
    out.u8(tag)?;
    if let Some(field) = field {
        out.u64(field.0)?;
    }
    out.u64(id.0)?;
    out.string(name)
}

fn decode_slot(
    input: &mut Decoder<'_>,
    expressions: &mut usize,
) -> Result<AggregateSlot, PlanError> {
    let tag = input.u8()?;
    if tag == 2 {
        let expr = Box::new(decode_expr(input, 0, expressions)?);
        return Ok(AggregateSlot::CountExpr {
            expr,
            id: FieldId(input.u64()?),
            name: input.string()?,
        });
    }
    let slot = match tag {
        0 => AggregateSlot::CountStar {
            id: FieldId(input.u64()?),
            name: input.string()?,
        },
        1 => AggregateSlot::Count {
            field: FieldId(input.u64()?),
            id: FieldId(input.u64()?),
            name: input.string()?,
        },
        3 => AggregateSlot::SumInteger {
            field: FieldId(input.u64()?),
            id: FieldId(input.u64()?),
            name: input.string()?,
        },
        4 => AggregateSlot::SumDecimal {
            field: FieldId(input.u64()?),
            id: FieldId(input.u64()?),
            name: input.string()?,
        },
        5 => AggregateSlot::AvgDecimal {
            field: FieldId(input.u64()?),
            id: FieldId(input.u64()?),
            name: input.string()?,
        },
        6 => AggregateSlot::AvgInteger {
            field: FieldId(input.u64()?),
            id: FieldId(input.u64()?),
            name: input.string()?,
        },
        _ => return Err(PlanError::WrongExpressionType),
    };
    Ok(slot)
}

fn encode_result_field(plan: &Plan, out: &mut Encoder) -> Result<(), PlanError> {
    let field = last_field(plan)?;
    out.u64(field.id.0)?;
    out.string(&field.name)
}

fn decode_result_field(input: &mut Decoder<'_>) -> Result<(FieldId, String), PlanError> {
    Ok((FieldId(input.u64()?), input.string()?))
}

fn last_field(plan: &Plan) -> Result<&Field, PlanError> {
    plan.schema()
        .fields()
        .last()
        .ok_or(PlanError::WrongExpressionType)
}

impl Decoder<'_> {
    fn bool(&mut self) -> Result<bool, PlanError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(PlanError::WrongExpressionType),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rock_core::{Field, LogicalType};

    fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
        Field {
            id: FieldId(id),
            name: name.into(),
            data_type,
            nullable: false,
        }
    }

    fn assert_round_trip(plan: &Plan) {
        let encoded = plan.encode_descriptor(32_768).unwrap();
        assert_eq!(Plan::decode_descriptor(&encoded, 32_768).unwrap(), *plan);
    }

    #[test]
    fn descriptor_round_trips_a_validated_plan_and_fails_closed_on_version_or_size() {
        let left_schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let right_schema = Schema::new(vec![Field {
            id: FieldId(2),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let plan = Plan::count(
            Plan::inner_join(
                Plan::source(RelationId(1), left_schema),
                Plan::source(RelationId(2), right_schema),
                vec![(FieldId(1), FieldId(2))],
            )
            .unwrap(),
            vec![FieldId(1)],
            None,
            FieldId(3),
            "rows".into(),
        )
        .unwrap();
        let encoded = plan.encode_descriptor(4096).unwrap();
        assert_eq!(Plan::decode_descriptor(&encoded, 4096).unwrap(), plan);
        assert!(matches!(
            plan.encode_descriptor(encoded.len() - 1),
            Err(PlanError::ResourceLimit)
        ));
        let mut unsupported = encoded;
        unsupported[4..6].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(matches!(
            Plan::decode_descriptor(&unsupported, 4096),
            Err(PlanError::WrongExpressionType)
        ));
    }

    #[test]
    fn descriptor_round_trips_union_join_ordered_stages_and_all_aggregate_slots() {
        let decimal_type = DecimalType::new(18, 2).unwrap();
        let source_schema = Schema::new(vec![
            field(1, "key", LogicalType::BigInt),
            field(2, "region", LogicalType::BinaryUtf8V1),
            field(3, "small", LogicalType::SmallInt),
            field(4, "decimal", LogicalType::Decimal(decimal_type)),
            field(5, "amount", LogicalType::BigInt),
        ])
        .unwrap();
        let right_schema = Schema::new(vec![field(21, "key", LogicalType::BigInt)]).unwrap();
        let predicate = Expr::Equal(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::Text("north".into()),
                data_type: LogicalType::BinaryUtf8V1,
            }),
        );
        let role = || {
            let filtered = Plan::filter(
                Plan::source(RelationId(1), source_schema.clone()),
                predicate.clone(),
            )
            .unwrap();
            Plan::project(
                filtered,
                vec![
                    Projection {
                        id: FieldId(11),
                        name: "key".into(),
                        expr: Expr::Column(FieldId(1)),
                    },
                    Projection {
                        id: FieldId(12),
                        name: "region".into(),
                        expr: Expr::Column(FieldId(2)),
                    },
                    Projection {
                        id: FieldId(13),
                        name: "small".into(),
                        expr: Expr::Column(FieldId(3)),
                    },
                    Projection {
                        id: FieldId(14),
                        name: "decimal".into(),
                        expr: Expr::CastDecimal {
                            field: FieldId(4),
                            target: decimal_type,
                        },
                    },
                    Projection {
                        id: FieldId(15),
                        name: "amount".into(),
                        expr: Expr::Column(FieldId(5)),
                    },
                    Projection {
                        id: FieldId(16),
                        name: "decimal_literal".into(),
                        expr: Expr::Literal {
                            value: Value::Decimal(Decimal::new(decimal_type, 123).unwrap()),
                            data_type: LogicalType::Decimal(decimal_type),
                        },
                    },
                    Projection {
                        id: FieldId(17),
                        name: "boolean_literal".into(),
                        expr: Expr::Literal {
                            value: Value::Boolean(true),
                            data_type: LogicalType::Boolean,
                        },
                    },
                    Projection {
                        id: FieldId(18),
                        name: "null_literal".into(),
                        expr: Expr::Literal {
                            value: Value::Null,
                            data_type: LogicalType::BigInt,
                        },
                    },
                ],
            )
            .unwrap()
        };
        let union = Plan::union_all(role(), role()).unwrap();
        let join = Plan::inner_join(
            union,
            Plan::source(RelationId(2), right_schema),
            vec![(FieldId(11), FieldId(21))],
        )
        .unwrap();
        let count_expr = Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(15))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(5),
                    data_type: LogicalType::BigInt,
                }),
            )),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        );
        let plan = Plan::ordered_aggregates(
            join,
            vec![FieldId(12)],
            vec![
                AggregateSlot::CountStar {
                    id: FieldId(30),
                    name: "rows".into(),
                },
                AggregateSlot::Count {
                    field: FieldId(12),
                    id: FieldId(31),
                    name: "regions".into(),
                },
                AggregateSlot::CountExpr {
                    expr: Box::new(count_expr),
                    id: FieldId(32),
                    name: "positive".into(),
                },
                AggregateSlot::SumInteger {
                    field: FieldId(13),
                    id: FieldId(33),
                    name: "small_sum".into(),
                },
                AggregateSlot::SumDecimal {
                    field: FieldId(14),
                    id: FieldId(34),
                    name: "decimal_sum".into(),
                },
                AggregateSlot::AvgDecimal {
                    field: FieldId(14),
                    id: FieldId(35),
                    name: "decimal_avg".into(),
                },
                AggregateSlot::AvgInteger {
                    field: FieldId(15),
                    id: FieldId(36),
                    name: "amount_avg".into(),
                },
            ],
        )
        .unwrap();
        assert_round_trip(&plan);
    }

    #[test]
    fn descriptor_round_trips_remaining_plan_variants_and_logical_types() {
        let decimal_type = DecimalType::new(10, 2).unwrap();
        let source_schema = Schema::new(vec![
            field(1, "integer", LogicalType::Integer),
            field(2, "bigint", LogicalType::BigInt),
            field(3, "decimal", LogicalType::Decimal(decimal_type)),
            field(4, "boolean", LogicalType::Boolean),
            field(5, "text", LogicalType::BinaryUtf8V1),
        ])
        .unwrap();
        let source = || Plan::source(RelationId(3), source_schema.clone());
        let plans = [
            Plan::count(
                source(),
                vec![],
                Some(Expr::Column(FieldId(2))),
                FieldId(19),
                "count_expr".into(),
            )
            .unwrap(),
            Plan::sum_bigint(source(), vec![], FieldId(2), FieldId(20), "sum".into()).unwrap(),
            Plan::avg_bigint(source(), vec![], FieldId(2), FieldId(21), "avg".into()).unwrap(),
            Plan::sum_decimal(source(), vec![], FieldId(3), FieldId(22), "sum".into()).unwrap(),
            Plan::avg_decimal(source(), vec![], FieldId(3), FieldId(23), "avg".into()).unwrap(),
            Plan::union_all(source(), Plan::source(RelationId(4), source_schema.clone())).unwrap(),
            Plan::filter(
                source(),
                Expr::Equal(
                    Box::new(Expr::Column(FieldId(4))),
                    Box::new(Expr::Literal {
                        value: Value::Boolean(true),
                        data_type: LogicalType::Boolean,
                    }),
                ),
            )
            .unwrap(),
            Plan::source(
                RelationId(5),
                Schema::new(vec![field(50, "numeric", LogicalType::Numeric)]).unwrap(),
            ),
        ];
        for plan in &plans {
            assert_round_trip(plan);
        }

        let left = Schema::new(vec![field(60, "left_key", LogicalType::BigInt)]).unwrap();
        let right = Schema::new(vec![
            field(61, "right_key", LogicalType::BigInt),
            field(62, "decimal", LogicalType::Decimal(decimal_type)),
        ])
        .unwrap();
        let count_sum = Plan::count_sum_decimal(
            Plan::inner_join(
                Plan::source(RelationId(6), left),
                Plan::source(RelationId(7), right),
                vec![(FieldId(60), FieldId(61))],
            )
            .unwrap(),
            vec![FieldId(60)],
            FieldId(62),
            FieldId(63),
            "count".into(),
            FieldId(64),
            "sum".into(),
        )
        .unwrap();
        assert_round_trip(&count_sum);
    }
}
