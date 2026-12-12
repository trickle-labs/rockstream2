//! Typed relational meaning for complete, in-memory snapshots.

mod descriptor;
mod snapshot_weight;
mod wide_integer;

use crate::snapshot_weight::Weight;
use crate::wide_integer::WideInteger;
use rock_core::scaled_numeric::{NumericError, ScaledNumeric};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, RowError, Schema, Value,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Column(FieldId),
    Literal {
        value: Value,
        data_type: LogicalType,
    },
    CastDecimal {
        field: FieldId,
        target: rock_core::decimal::DecimalType,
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
    ResourceLimit,
    EmptyJoinKeys,
    IncompatibleUnion,
    ConflictingSource(RelationId),
}

impl Expr {
    /// Return the checked result type and nullability of an expression.
    pub fn descriptor(&self, schema: &Schema) -> Result<(LogicalType, bool), PlanError> {
        self.descriptor_at(schema, 0, &mut 0)
    }

    fn descriptor_at(
        &self,
        schema: &Schema,
        depth: usize,
        nodes: &mut usize,
    ) -> Result<(LogicalType, bool), PlanError> {
        *nodes += 1;
        if depth >= 256 || *nodes > 4096 {
            return Err(PlanError::ResourceLimit);
        }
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
            Self::CastDecimal { field, target } => {
                let source = schema
                    .fields()
                    .iter()
                    .find(|f| f.id == *field)
                    .ok_or(PlanError::UnknownField(*field))?;
                if !matches!(source.data_type, LogicalType::Decimal(_)) {
                    return Err(PlanError::WrongExpressionType);
                }
                Ok((LogicalType::Decimal(*target), source.nullable))
            }
            Self::Add(left, right) | Self::Greater(left, right) => {
                let (left_type, left_null) = left.descriptor_at(schema, depth + 1, nodes)?;
                let (right_type, right_null) = right.descriptor_at(schema, depth + 1, nodes)?;
                let supported = match self {
                    Self::Add(..) => {
                        left_type == LogicalType::BigInt && right_type == LogicalType::BigInt
                    }
                    Self::Greater(..) => {
                        left_type == right_type
                            && matches!(left_type, LogicalType::BigInt | LogicalType::Decimal(_))
                    }
                    _ => unreachable!(),
                };
                if !supported {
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
                let (left_type, left_null) = left.descriptor_at(schema, depth + 1, nodes)?;
                let (right_type, right_null) = right.descriptor_at(schema, depth + 1, nodes)?;
                if left_type != right_type || left_type == LogicalType::Numeric {
                    return Err(PlanError::WrongExpressionType);
                }
                Ok((LogicalType::Boolean, left_null || right_null))
            }
        }
    }
}

impl Drop for Expr {
    fn drop(&mut self) {
        // Rotate the tree in place, reusing its boxes. Each iteration either
        // moves a left branch to the root or destroys a node with a leaf left
        // child. No recursion or allocation depends on caller-supplied depth.
        fn children(expr: &mut Expr) -> Option<(&mut Box<Expr>, &mut Box<Expr>)> {
            match expr {
                Expr::Add(left, right) | Expr::Equal(left, right) | Expr::Greater(left, right) => {
                    Some((left, right))
                }
                _ => None,
            }
        }
        fn branch(expr: &Expr) -> bool {
            matches!(expr, Expr::Add(..) | Expr::Equal(..) | Expr::Greater(..))
        }
        loop {
            let Some((left, right)) = children(self) else {
                return;
            };
            let left_branch = branch(left);
            if !left_branch && !branch(right) {
                return;
            }
            let mut scratch = Expr::Column(FieldId(0));
            if left_branch {
                std::mem::swap(left.as_mut(), &mut scratch);
                std::mem::swap(self, &mut scratch);
                let (_, root_right) = children(self).expect("rotated branch");
                let (old_left, _) = children(&mut scratch).expect("old branch");
                std::mem::swap(root_right, old_left);
                std::mem::swap(root_right.as_mut(), &mut scratch);
            } else {
                std::mem::swap(self, &mut scratch);
                let (_, old_right) = children(&mut scratch).expect("old branch");
                std::mem::swap(self, old_right.as_mut());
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

/// A bounded direct-source aggregate slot. Slots retain their declared order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggregateSlot {
    CountStar {
        id: FieldId,
        name: String,
    },
    Count {
        field: FieldId,
        id: FieldId,
        name: String,
    },
    CountExpr {
        expr: Box<Expr>,
        id: FieldId,
        name: String,
    },
    SumInteger {
        field: FieldId,
        id: FieldId,
        name: String,
    },
    SumDecimal {
        field: FieldId,
        id: FieldId,
        name: String,
    },
    AvgDecimal {
        field: FieldId,
        id: FieldId,
        name: String,
    },
    AvgInteger {
        field: FieldId,
        id: FieldId,
        name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    schema: Schema,
    node: Node,
    depth: usize,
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
    Count {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        expr: Option<Expr>,
    },
    /// SUM of a BIGINT expression, producing scale-zero NUMERIC.
    SumBigInt {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        expr: Expr,
    },
    /// Direct-source AVG of a BIGINT expression.
    AvgBigInt {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        expr: Expr,
    },
    /// Direct-source AVG of a homogeneous declared DECIMAL column.
    AvgDecimal {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        field: FieldId,
    },
    /// Direct-source SUM of a homogeneous declared DECIMAL column.
    SumDecimal {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        field: FieldId,
    },
    /// COUNT(*) and DECIMAL SUM over the same direct-source join and groups.
    CountSumDecimal {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        field: FieldId,
    },
    OrderedAggregates {
        input: Box<Plan>,
        groups: Vec<FieldId>,
        slots: Vec<AggregateSlot>,
        has_avg: bool,
    },
    InnerJoin {
        left: Box<Plan>,
        right: Box<Plan>,
        keys: Vec<(FieldId, FieldId)>,
    },
    UnionAll {
        left: Box<Plan>,
        right: Box<Plan>,
    },
}

impl Plan {
    pub fn source(id: RelationId, schema: Schema) -> Self {
        Self {
            schema,
            node: Node::Source(id),
            depth: 1,
        }
    }

    pub fn filter(input: Self, predicate: Expr) -> Result<Self, PlanError> {
        if matches!(input.node(), Node::OrderedAggregates { has_avg: true, .. }) {
            return Err(PlanError::WrongExpressionType);
        }
        if input.depth >= 128 {
            return Err(PlanError::ResourceLimit);
        }
        if predicate.descriptor(&input.schema)?.0 != LogicalType::Boolean {
            return Err(PlanError::WrongExpressionType);
        }
        Ok(Self {
            schema: input.schema.clone(),
            depth: input.depth + 1,
            node: Node::Filter {
                input: Box::new(input),
                predicate,
            },
        })
    }

    pub fn project(input: Self, expressions: Vec<Projection>) -> Result<Self, PlanError> {
        if input.depth >= 128 {
            return Err(PlanError::ResourceLimit);
        }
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
            depth: input.depth + 1,
            node: Node::Project {
                input: Box::new(input),
                expressions,
            },
        })
    }

    /// Group by input fields and count rows or non-NULL expression values.
    /// Empty groups means the ungrouped aggregate, which returns zero on empty input.
    pub fn count(
        input: Self,
        groups: Vec<FieldId>,
        expr: Option<Expr>,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        const MAX_ITEMS: usize = 4096;
        const MAX_BYTES: usize = 16 * 1024 * 1024;
        if input.depth >= 128
            || groups.len() > MAX_ITEMS
            || input.schema.fields().len() > MAX_ITEMS
            || groups
                .capacity()
                .checked_mul(std::mem::size_of::<FieldId>())
                .and_then(|n| n.checked_add(name.capacity()))
                .and_then(|n| n.checked_add(input.schema.allocated_bytes()?))
                .is_none_or(|n| n > MAX_BYTES)
        {
            return Err(PlanError::ResourceLimit);
        }
        if let Some(expr) = &expr {
            expr.descriptor(&input.schema)?;
        }
        // Reject duplicate group IDs before cloning field names, so repeated
        // keys cannot amplify a large caller-owned schema allocation.
        for (index, group) in groups.iter().enumerate() {
            if groups[..index].contains(group) || *group == id {
                return Err(PlanError::DuplicateOutput(*group));
            }
        }
        let mut fields = Vec::with_capacity(groups.len() + 1);
        for group in &groups {
            let field = input
                .schema
                .fields()
                .iter()
                .find(|field| field.id == *group)
                .ok_or(PlanError::UnknownField(*group))?;
            if field.data_type == LogicalType::Numeric {
                return Err(PlanError::WrongExpressionType);
            }
            fields.push(field.clone());
        }
        fields.push(Field {
            id,
            name,
            data_type: LogicalType::BigInt,
            nullable: false,
        });
        let schema = Schema::new(fields).map_err(PlanError::DuplicateOutput)?;
        Ok(Self {
            schema,
            depth: input.depth + 1,
            node: Node::Count {
                input: Box::new(input),
                groups,
                expr,
            },
        })
    }

    /// Experimental bounded ordered aggregates over a source or one source filter.
    pub fn ordered_aggregates(
        input: Self,
        groups: Vec<FieldId>,
        slots: Vec<AggregateSlot>,
    ) -> Result<Self, PlanError> {
        const MAX_ITEMS: usize = 4096;
        const MAX_BYTES: usize = 16 * 1024 * 1024;
        let aggregate_input = match input.node() {
            Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. }) => {
                input.as_ref()
            }
            _ => &input,
        };
        let union_join = matches!(aggregate_input.node(), Node::InnerJoin { left, right, .. }
            if matches!(left.node(), Node::UnionAll { .. }) && positional_source(right));
        if union_join {
            let Node::InnerJoin { left, right, .. } = aggregate_input.node() else {
                unreachable!()
            };
            let Node::UnionAll {
                left: first,
                right: second,
            } = left.node()
            else {
                unreachable!()
            };
            fn role_source(mut role: &Plan) -> Option<RelationId> {
                for _ in 0..128 {
                    match role.node() {
                        Node::Source(id) => return Some(*id),
                        Node::Filter { input, .. } | Node::Project { input, .. } => role = input,
                        _ => return None,
                    }
                }
                None
            }
            let [Some(a), Some(b), Some(c)] =
                [role_source(first), role_source(second), role_source(right)]
            else {
                return Err(PlanError::WrongExpressionType);
            };
            if a != b && a != c && b != c {
                return Err(PlanError::WrongExpressionType);
            }
        }
        // The additional staged path has a distinct-source positional join
        // beneath ordered scalar stages. Existing immediate paths
        // retain their original admission and error ordering.
        let staged_join = if matches!(input.node(), Node::Project { .. })
            || matches!(input.node(), Node::Filter { input, .. } if !matches!(input.node(), Node::InnerJoin { .. } | Node::Source(_)))
        {
            let mut node = &input;
            let mut plain = input.depth < 128;
            for _ in 0..128 {
                if node.schema.fields().len() > MAX_ITEMS {
                    plain = false;
                    break;
                }
                plain &= node
                    .schema
                    .fields()
                    .iter()
                    .all(|f| f.data_type != LogicalType::Numeric);
                match node.node() {
                    Node::Filter { input, .. } | Node::Project { input, .. } => node = input,
                    _ => break,
                }
            }
            plain
                && matches!(node.node(), Node::InnerJoin { left, right, .. }
                if matches!((positional_source_id(left), positional_source_id(right)), (Some(a), Some(b)) if a != b))
        } else {
            false
        };
        let source_input = union_join
            || staged_join
            || matches!(input.node(), Node::Source(_))
            || matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_)))
            || matches!(aggregate_input.node(), Node::InnerJoin { left, right, .. }
                if matches!((positional_source_id(left), positional_source_id(right)), (Some(a), Some(b)) if a != b));
        if !source_input || slots.is_empty() {
            return Err(PlanError::WrongExpressionType);
        }
        if slots.len() > MAX_ITEMS {
            return Err(PlanError::ResourceLimit);
        }
        if input.depth >= 128 || groups.len() > MAX_ITEMS || input.schema.fields().len() > MAX_ITEMS
        {
            return Err(PlanError::ResourceLimit);
        }
        let output_count = groups
            .len()
            .checked_add(slots.len())
            .ok_or(PlanError::ResourceLimit)?;
        if output_count > MAX_ITEMS {
            return Err(PlanError::ResourceLimit);
        }
        // With g+s <= 4096, duplicate-ID comparisons are below (g+s)^2/2;
        // source-field lookups are at most 4096*(g+s). These bounded loops
        // avoid allocating an extra caller-sized indexing structure.
        fn predicate_backing(expr: &Expr, depth: usize, nodes: &mut usize) -> Option<usize> {
            *nodes = nodes.checked_add(1)?;
            if depth >= 256 || *nodes > 4096 {
                return None;
            }
            match expr {
                Expr::Literal { value, .. } => value.allocated_bytes(),
                Expr::Column(_) | Expr::CastDecimal { .. } => Some(0),
                Expr::Add(left, right) | Expr::Equal(left, right) | Expr::Greater(left, right) => {
                    let left = predicate_backing(left, depth + 1, nodes)?;
                    let right = predicate_backing(right, depth + 1, nodes)?;
                    (2usize.checked_mul(std::mem::size_of::<Expr>())?)
                        .checked_add(left)?
                        .checked_add(right)
                }
            }
        }
        fn retained_input(
            plan: &Plan,
            depth: usize,
            forest: &mut usize,
            sources: &mut [Option<RelationId>; 2],
        ) -> Option<usize> {
            if depth >= 128 {
                return None;
            }
            let mut bytes =
                std::mem::size_of::<Plan>().checked_add(plan.schema.allocated_bytes()?)?;
            match plan.node() {
                Node::Source(id) => {
                    if !sources.contains(&Some(*id)) {
                        let empty = sources.iter_mut().find(|item| item.is_none())?;
                        *empty = Some(*id);
                    }
                }
                Node::Filter { input, predicate } => {
                    bytes = bytes.checked_add(predicate_backing(predicate, 0, forest)?)?;
                    bytes =
                        bytes.checked_add(retained_input(input, depth + 1, forest, sources)?)?;
                }
                Node::Project { input, expressions } => {
                    bytes = bytes.checked_add(
                        expressions
                            .capacity()
                            .checked_mul(std::mem::size_of::<Projection>())?,
                    )?;
                    for expression in expressions {
                        bytes = bytes.checked_add(expression.name.capacity())?;
                        if !matches!(expression.expr, Expr::Column(_)) {
                            bytes = bytes.checked_add(predicate_backing(
                                &expression.expr,
                                0,
                                forest,
                            )?)?;
                        }
                    }
                    bytes =
                        bytes.checked_add(retained_input(input, depth + 1, forest, sources)?)?;
                }
                Node::InnerJoin { left, right, keys } => {
                    bytes = bytes.checked_add(
                        keys.capacity()
                            .checked_mul(std::mem::size_of::<(FieldId, FieldId)>())?,
                    )?;
                    bytes = bytes.checked_add(retained_input(left, depth + 1, forest, sources)?)?;
                    bytes =
                        bytes.checked_add(retained_input(right, depth + 1, forest, sources)?)?;
                }
                Node::UnionAll { left, right } => {
                    bytes = bytes.checked_add(retained_input(left, depth + 1, forest, sources)?)?;
                    bytes =
                        bytes.checked_add(retained_input(right, depth + 1, forest, sources)?)?;
                }
                _ => return None,
            }
            Some(bytes)
        }
        let mut forest_nodes = 0usize;
        let mut retained = retained_input(&input, 0, &mut forest_nodes, &mut [None; 2])
            .ok_or(PlanError::ResourceLimit)?;
        let mut output_names = 0usize;
        retained = retained
            .checked_add(
                groups
                    .capacity()
                    .checked_mul(std::mem::size_of::<FieldId>())
                    .ok_or(PlanError::ResourceLimit)?,
            )
            .ok_or(PlanError::ResourceLimit)?;
        retained = retained
            .checked_add(
                slots
                    .capacity()
                    .checked_mul(std::mem::size_of::<AggregateSlot>())
                    .ok_or(PlanError::ResourceLimit)?,
            )
            .ok_or(PlanError::ResourceLimit)?;
        for (i, id) in groups.iter().enumerate() {
            if groups[..i].contains(id) {
                return Err(PlanError::DuplicateOutput(*id));
            }
            let field = input
                .schema
                .fields()
                .iter()
                .find(|f| f.id == *id)
                .ok_or(PlanError::UnknownField(*id))?;
            if field.data_type == LogicalType::Numeric {
                return Err(PlanError::WrongExpressionType);
            }
            output_names = output_names
                .checked_add(field.name.len())
                .ok_or(PlanError::ResourceLimit)?;
        }
        let mut has_avg = false;
        for (i, slot) in slots.iter().enumerate() {
            if let AggregateSlot::CountExpr { expr, .. } = slot {
                if !staged_join
                    && !matches!(input.node(), Node::Source(_) | Node::InnerJoin { .. })
                    && !matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_) | Node::InnerJoin { .. }))
                {
                    return Err(PlanError::WrongExpressionType);
                }
                let backing = predicate_backing(expr, 0, &mut forest_nodes)
                    .ok_or(PlanError::ResourceLimit)?;
                retained = retained
                    .checked_add(std::mem::size_of::<Expr>())
                    .and_then(|n| n.checked_add(backing))
                    .ok_or(PlanError::ResourceLimit)?;
                if expr.descriptor(input.schema())?.0 == LogicalType::Numeric {
                    return Err(PlanError::WrongExpressionType);
                }
            }
            if matches!(
                slot,
                AggregateSlot::AvgDecimal { .. } | AggregateSlot::AvgInteger { .. }
            ) {
                if !staged_join
                    && !matches!(input.node(), Node::Source(_) | Node::InnerJoin { .. })
                    && !matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_) | Node::InnerJoin { .. }))
                {
                    return Err(PlanError::WrongExpressionType);
                }
                has_avg = true;
            }
            let (field, id, name, sum) = match slot {
                AggregateSlot::CountStar { id, name } => (None, *id, name, false),
                AggregateSlot::Count { field, id, name } => (Some(*field), *id, name, false),
                AggregateSlot::CountExpr { id, name, .. } => (None, *id, name, false),
                AggregateSlot::SumDecimal { field, id, name }
                | AggregateSlot::AvgDecimal { field, id, name } => (Some(*field), *id, name, true),
                AggregateSlot::SumInteger { field, id, name }
                | AggregateSlot::AvgInteger { field, id, name } => (Some(*field), *id, name, false),
            };
            retained = retained
                .checked_add(name.capacity())
                .ok_or(PlanError::ResourceLimit)?;
            output_names = output_names
                .checked_add(name.len())
                .ok_or(PlanError::ResourceLimit)?;
            let duplicate = groups.contains(&id)
                || slots[..i].iter().any(|slot| match slot {
                    AggregateSlot::CountStar { id: prior, .. }
                    | AggregateSlot::Count { id: prior, .. }
                    | AggregateSlot::CountExpr { id: prior, .. }
                    | AggregateSlot::SumInteger { id: prior, .. }
                    | AggregateSlot::SumDecimal { id: prior, .. }
                    | AggregateSlot::AvgDecimal { id: prior, .. }
                    | AggregateSlot::AvgInteger { id: prior, .. } => *prior == id,
                });
            if duplicate {
                return Err(PlanError::DuplicateOutput(id));
            }
            if let Some(field) = field {
                let descriptor = Expr::Column(field).descriptor(input.schema())?.0;
                if descriptor == LogicalType::Numeric
                    || (matches!(
                        slot,
                        AggregateSlot::SumInteger { .. } | AggregateSlot::AvgInteger { .. }
                    ) && !matches!(
                        descriptor,
                        LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt
                    ))
                    || (sum && !matches!(descriptor, LogicalType::Decimal(_)))
                {
                    return Err(PlanError::WrongExpressionType);
                }
            }
        }
        let preflight = retained
            .checked_add(output_names)
            .and_then(|n| n.checked_add(output_count.checked_mul(std::mem::size_of::<Field>())?))
            .ok_or(PlanError::ResourceLimit)?;
        if preflight > MAX_BYTES {
            return Err(PlanError::ResourceLimit);
        }
        let mut fields = Vec::new();
        fields
            .try_reserve_exact(output_count)
            .map_err(|_| PlanError::ResourceLimit)?;
        let mut actual = retained
            .checked_add(
                fields
                    .capacity()
                    .checked_mul(std::mem::size_of::<Field>())
                    .ok_or(PlanError::ResourceLimit)?,
            )
            .ok_or(PlanError::ResourceLimit)?;
        if actual > MAX_BYTES {
            return Err(PlanError::ResourceLimit);
        }
        let mut copy_name = |name: &str| -> Result<String, PlanError> {
            let mut copy = String::new();
            copy.try_reserve_exact(name.len())
                .map_err(|_| PlanError::ResourceLimit)?;
            actual = actual
                .checked_add(copy.capacity())
                .ok_or(PlanError::ResourceLimit)?;
            if actual > MAX_BYTES {
                return Err(PlanError::ResourceLimit);
            }
            copy.push_str(name);
            Ok(copy)
        };
        for id in &groups {
            let field = input
                .schema
                .fields()
                .iter()
                .find(|f| f.id == *id)
                .expect("validated group");
            fields.push(Field {
                id: *id,
                name: copy_name(&field.name)?,
                data_type: field.data_type,
                nullable: field.nullable,
            });
        }
        for slot in &slots {
            let (id, name, sum) = match slot {
                AggregateSlot::CountStar { id, name }
                | AggregateSlot::Count { id, name, .. }
                | AggregateSlot::CountExpr { id, name, .. } => (*id, name, false),
                AggregateSlot::SumDecimal { id, name, .. }
                | AggregateSlot::AvgDecimal { id, name, .. }
                | AggregateSlot::AvgInteger { id, name, .. } => (*id, name, true),
                AggregateSlot::SumInteger { field, id, name } => (
                    *id,
                    name,
                    matches!(
                        input
                            .schema()
                            .fields()
                            .iter()
                            .find(|f| f.id == *field)
                            .expect("validated field")
                            .data_type,
                        LogicalType::BigInt
                    ),
                ),
            };
            fields.push(Field {
                id,
                name: copy_name(name)?,
                data_type: if sum {
                    LogicalType::Numeric
                } else {
                    LogicalType::BigInt
                },
                nullable: sum || matches!(slot, AggregateSlot::SumInteger { .. }),
            });
        }
        let schema = Schema::new(fields).map_err(PlanError::DuplicateOutput)?;
        Ok(Self {
            schema,
            depth: input.depth + 1,
            node: Node::OrderedAggregates {
                input: Box::new(input),
                groups,
                slots,
                has_avg,
            },
        })
    }

    /// COUNT(*) and DECIMAL SUM over the same direct-source join and groups.
    pub fn count_sum_decimal(
        input: Self,
        groups: Vec<FieldId>,
        field: FieldId,
        count_id: FieldId,
        count_name: String,
        sum_id: FieldId,
        sum_name: String,
    ) -> Result<Self, PlanError> {
        let Node::InnerJoin { left, right, .. } = input.node() else {
            return Err(PlanError::WrongExpressionType);
        };
        // SQL joins give every source column a fresh ID while preserving its position.
        if !positional_source(left) || !positional_source(right) {
            return Err(PlanError::WrongExpressionType);
        }
        if !matches!(
            Expr::Column(field).descriptor(&input.schema)?.0,
            LogicalType::Decimal(_)
        ) {
            return Err(PlanError::WrongExpressionType);
        }
        let count = Self::count(input, groups, None, count_id, count_name)?;
        const MAX_BYTES: usize = 16 * 1024 * 1024;
        let field_count = count
            .schema
            .fields()
            .len()
            .checked_add(1)
            .ok_or(PlanError::ResourceLimit)?;
        let name_bytes = count
            .schema
            .fields()
            .iter()
            .try_fold(sum_name.capacity(), |bytes, field| {
                bytes.checked_add(field.name.capacity())
            })
            .ok_or(PlanError::ResourceLimit)?;
        let within_limit = |capacity: usize| {
            capacity
                .checked_mul(std::mem::size_of::<Field>())
                .and_then(|bytes| bytes.checked_add(name_bytes))
                .is_some_and(|bytes| bytes <= MAX_BYTES)
        };
        if !within_limit(field_count) {
            return Err(PlanError::ResourceLimit);
        }
        let mut fields = Vec::new();
        fields
            .try_reserve_exact(field_count)
            .map_err(|_| PlanError::ResourceLimit)?;
        if !within_limit(fields.capacity()) {
            return Err(PlanError::ResourceLimit);
        }
        fields.extend(count.schema.fields().iter().cloned());
        fields.push(Field {
            id: sum_id,
            name: sum_name,
            data_type: LogicalType::Numeric,
            nullable: true,
        });
        let schema = Schema::new(fields).map_err(PlanError::DuplicateOutput)?;
        if schema
            .allocated_bytes()
            .is_none_or(|bytes| bytes > MAX_BYTES)
        {
            return Err(PlanError::ResourceLimit);
        }
        let Node::Count { input, groups, .. } = count.node else {
            unreachable!()
        };
        Ok(Self {
            schema,
            depth: count.depth,
            node: Node::CountSumDecimal {
                input,
                groups,
                field,
            },
        })
    }

    /// BIGINT SUM over a source, filtered source, or direct-source join.
    pub fn sum_bigint(
        input: Self,
        groups: Vec<FieldId>,
        field: FieldId,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        Self::sum_bigint_expr(input, groups, Expr::Column(field), id, name)
    }

    /// BIGINT expression SUM over a source or filtered source.
    pub fn sum_bigint_expr(
        input: Self,
        groups: Vec<FieldId>,
        expr: Expr,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        if input.schema.fields().len() > 4096 {
            return Err(PlanError::ResourceLimit);
        }
        let positional_join = matches!(input.node(), Node::InnerJoin { left, right, .. } if positional_source(left) && positional_source(right));
        if !sum_input(&input) && !positional_join {
            return Err(PlanError::WrongExpressionType);
        }
        let argument_type = expr.descriptor(&input.schema)?.0;
        let narrow = matches!(argument_type, LogicalType::SmallInt | LogicalType::Integer);
        if argument_type != LogicalType::BigInt && !(narrow && matches!(expr, Expr::Column(_))) {
            return Err(PlanError::WrongExpressionType);
        }
        let count = Self::count(input, groups, None, id, name)?;
        let mut fields = count.schema.fields().to_vec();
        let result = fields.last_mut().expect("aggregate result field");
        result.data_type = if narrow {
            LogicalType::BigInt
        } else {
            LogicalType::Numeric
        };
        result.nullable = true;
        let schema = Schema::new(fields).expect("count schema has unique fields");
        let Node::Count { input, groups, .. } = count.node else {
            unreachable!()
        };
        Ok(Self {
            schema,
            node: Node::SumBigInt {
                input,
                groups,
                expr,
            },
            depth: count.depth,
        })
    }

    /// Direct-source BIGINT AVG, with PostgreSQL division scale and rounding.
    pub fn avg_bigint(
        input: Self,
        groups: Vec<FieldId>,
        field: FieldId,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        Self::avg_bigint_expr(input, groups, Expr::Column(field), id, name)
    }

    /// BIGINT expression AVG over a source or filtered source.
    pub fn avg_bigint_expr(
        input: Self,
        groups: Vec<FieldId>,
        expr: Expr,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        if input.schema.fields().len() > 4096 {
            return Err(PlanError::ResourceLimit);
        }
        let supported = match input.node() {
            Node::Source(_) => true,
            Node::Filter { input, .. } => matches!(input.node(), Node::Source(_)),
            _ => false,
        };
        if !supported {
            return Err(PlanError::WrongExpressionType);
        }
        let sum = Self::sum_bigint_expr(input, groups, expr, id, name)?;
        let Node::SumBigInt {
            input,
            groups,
            expr,
        } = sum.node
        else {
            unreachable!()
        };
        let schema = if sum
            .schema
            .fields()
            .last()
            .expect("aggregate result field")
            .data_type
            == LogicalType::BigInt
        {
            let mut fields = sum.schema.fields().to_vec();
            fields.last_mut().expect("aggregate result field").data_type = LogicalType::Numeric;
            Schema::new(fields).expect("validated aggregate schema")
        } else {
            sum.schema
        };
        Ok(Self {
            schema,
            depth: sum.depth,
            node: Node::AvgBigInt {
                input,
                groups,
                expr,
            },
        })
    }

    /// Homogeneous DECIMAL SUM over a source, filtered source, or direct-source join.
    pub fn sum_decimal(
        input: Self,
        groups: Vec<FieldId>,
        field: FieldId,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        if input.schema.fields().len() > 4096 {
            return Err(PlanError::ResourceLimit);
        }
        let positional_join = matches!(input.node(), Node::InnerJoin { left, right, .. } if positional_source(left) && positional_source(right));
        let union_join = matches!(input.node(), Node::InnerJoin { left, right, .. }
            if matches!(left.node(), Node::UnionAll { left: a, right: b }
                if matches!((positional_source_id(a), positional_source_id(b), positional_source_id(right)),
                    (Some(a), Some(b), Some(c)) if a == b || a == c || b == c)));
        if !sum_input(&input)
            && !positional_join
            && !union_join
            && !matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { left, right, .. } if matches!((source_prefix(left, 0), source_prefix(right, 0)), (Some((a, _)), Some((b, _))) if a != b)))
            && !matches!(input.node(), Node::InnerJoin { left, right, .. } if matches!((source_prefix(left, 0), source_prefix(right, 0)), (Some((a, _)), Some((b, _))) if a != b))
        {
            return Err(PlanError::WrongExpressionType);
        }
        if !matches!(
            Expr::Column(field).descriptor(&input.schema)?.0,
            LogicalType::Decimal(_)
        ) {
            return Err(PlanError::WrongExpressionType);
        }
        let count = Self::count(input, groups, None, id, name)?;
        let mut fields = count.schema.fields().to_vec();
        let result = fields.last_mut().expect("aggregate result field");
        result.data_type = LogicalType::Numeric;
        result.nullable = true;
        let schema = Schema::new(fields).expect("count schema has unique fields");
        let Node::Count { input, groups, .. } = count.node else {
            unreachable!()
        };
        Ok(Self {
            schema,
            node: Node::SumDecimal {
                input,
                groups,
                field,
            },
            depth: count.depth,
        })
    }

    /// Homogeneous DECIMAL AVG over a source, filtered source, or direct distinct-source join.
    pub fn avg_decimal(
        input: Self,
        groups: Vec<FieldId>,
        field: FieldId,
        id: FieldId,
        name: String,
    ) -> Result<Self, PlanError> {
        let supported = match input.node() {
            Node::Source(_) => true,
            Node::Filter { input, .. } => matches!(input.node(), Node::Source(_)),
            Node::InnerJoin { left, right, .. } => matches!(
                (positional_source_id(left), positional_source_id(right)),
                (Some(a), Some(b)) if a != b
            ),
            _ => false,
        };
        if !supported {
            return Err(PlanError::WrongExpressionType);
        }
        let sum = Self::sum_decimal(input, groups, field, id, name)?;
        let Node::SumDecimal {
            input,
            groups,
            field,
        } = sum.node
        else {
            unreachable!()
        };
        Ok(Self {
            schema: sum.schema,
            depth: sum.depth,
            node: Node::AvgDecimal {
                input,
                groups,
                field,
            },
        })
    }

    /// Equi-join fields belong to their respective inputs and have identical
    /// logical types. Output preserves left then right field identity and order.
    pub fn inner_join(
        left: Self,
        right: Self,
        keys: Vec<(FieldId, FieldId)>,
    ) -> Result<Self, PlanError> {
        if left.depth >= 128 || right.depth >= 128 {
            return Err(PlanError::ResourceLimit);
        }
        if keys.is_empty() {
            return Err(PlanError::EmptyJoinKeys);
        }
        // Bound the join constructor's traversal, keys and cloned schema.
        const MAX_NODES: usize = 4096;
        const MAX_BYTES: usize = 16 * 1024 * 1024;
        let key_bytes = keys
            .capacity()
            .checked_mul(std::mem::size_of::<(FieldId, FieldId)>())
            .ok_or(PlanError::ResourceLimit)?;
        if keys.len() > MAX_NODES || key_bytes > MAX_BYTES {
            return Err(PlanError::ResourceLimit);
        }
        validate_binary_inputs(&left, &right, key_bytes)?;
        if left
            .schema
            .fields()
            .len()
            .checked_add(right.schema.fields().len())
            .is_none_or(|n| n > MAX_NODES)
        {
            return Err(PlanError::ResourceLimit);
        }
        for (left_id, right_id) in &keys {
            let left_type = Expr::Column(*left_id).descriptor(&left.schema)?.0;
            let right_type = Expr::Column(*right_id).descriptor(&right.schema)?.0;
            if left_type != right_type || left_type == LogicalType::Numeric {
                return Err(PlanError::WrongExpressionType);
            }
            if matches!(left_type, LogicalType::Decimal(_)) {
                return Err(PlanError::UnsupportedDecimalOperation);
            }
        }
        let fields = left
            .schema
            .fields()
            .iter()
            .chain(right.schema.fields())
            .cloned()
            .collect();
        let schema = Schema::new(fields).map_err(PlanError::DuplicateOutput)?;
        Ok(Self {
            schema,
            depth: 1 + left.depth.max(right.depth),
            node: Node::InnerJoin {
                left: Box::new(left),
                right: Box::new(right),
                keys,
            },
        })
    }

    /// Positional bag union. Names and IDs come from the left input; the
    /// output permits NULL when either corresponding input does.
    pub fn union_all(left: Self, right: Self) -> Result<Self, PlanError> {
        if left.depth >= 128 || right.depth >= 128 {
            return Err(PlanError::ResourceLimit);
        }
        validate_binary_inputs(&left, &right, 0)?;
        if left.schema.fields().len() != right.schema.fields().len()
            || left
                .schema
                .fields()
                .iter()
                .zip(right.schema.fields())
                .any(|(a, b)| a.data_type != b.data_type || a.data_type == LogicalType::Numeric)
        {
            return Err(PlanError::IncompatibleUnion);
        }
        let fields = left
            .schema
            .fields()
            .iter()
            .zip(right.schema.fields())
            .map(|(a, b)| {
                let mut field = a.clone();
                field.nullable |= b.nullable;
                field
            })
            .collect();
        let schema = Schema::new(fields).expect("left schema already validated");
        Ok(Self {
            schema,
            depth: 1 + left.depth.max(right.depth),
            node: Node::UnionAll {
                left: Box::new(left),
                right: Box::new(right),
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

// Bound binary plan inspection and require one schema per source identity.
fn validate_binary_inputs(
    left: &Plan,
    right: &Plan,
    initial_bytes: usize,
) -> Result<(), PlanError> {
    const MAX_NODES: usize = 4096;
    const MAX_BYTES: usize = 16 * 1024 * 1024;
    let mut schemas = BTreeMap::new();
    let mut pending = vec![(left, 0usize), (right, 0usize)];
    let mut nodes = 0usize;
    let mut schema_bytes = initial_bytes;
    while let Some((plan, depth)) = pending.pop() {
        nodes = nodes.checked_add(1).ok_or(PlanError::ResourceLimit)?;
        if nodes > MAX_NODES || depth >= 128 || plan.schema.fields().len() > MAX_NODES {
            return Err(PlanError::ResourceLimit);
        }
        schema_bytes = schema_bytes
            .checked_add(
                plan.schema
                    .allocated_bytes()
                    .ok_or(PlanError::ResourceLimit)?,
            )
            .ok_or(PlanError::ResourceLimit)?;
        if schema_bytes > MAX_BYTES {
            return Err(PlanError::ResourceLimit);
        }
        match &plan.node {
            Node::Source(id) => {
                if let Some(existing) = schemas.insert(*id, &plan.schema)
                    && existing != &plan.schema
                {
                    return Err(PlanError::ConflictingSource(*id));
                }
            }
            Node::Filter { input, .. }
            | Node::Project { input, .. }
            | Node::Count { input, .. }
            | Node::SumBigInt { input, .. }
            | Node::SumDecimal { input, .. }
            | Node::CountSumDecimal { input, .. }
            | Node::OrderedAggregates { input, .. }
            | Node::AvgBigInt { input, .. }
            | Node::AvgDecimal { input, .. } => pending.push((input, depth + 1)),
            Node::InnerJoin { left, right, .. } | Node::UnionAll { left, right } => {
                pending.push((left, depth + 1));
                pending.push((right, depth + 1));
            }
        }
    }
    Ok(())
}

// A positional rename preserves each physical source-row identity and weight.
fn positional_source(side: &Plan) -> bool {
    match side.node() {
        Node::Source(_) => true,
        Node::Project { input, expressions } => {
            matches!(input.node(), Node::Source(_))
                && expressions.len() == input.schema.fields().len()
                && expressions
                    .iter()
                    .zip(input.schema.fields())
                    .all(|(item, field)| matches!(item.expr, Expr::Column(id) if id == field.id))
        }
        _ => false,
    }
}

fn positional_source_id(side: &Plan) -> Option<RelationId> {
    if !positional_source(side) {
        return None;
    }
    match side.node() {
        Node::Source(id) => Some(*id),
        Node::Project { input, .. } => match input.node() {
            Node::Source(id) => Some(*id),
            _ => None,
        },
        _ => None,
    }
}

// The old joined SUM cases are bare sources or full-width positional aliases.
// On a validated SUM plan, any other role shape is newly admitted and needs
// physical-source preflight before fallible role evaluation.
fn simple_sum_source(plan: &Plan) -> bool {
    match plan.node() {
        Node::Source(_) => true,
        Node::Project { input, expressions } => {
            matches!(input.node(), Node::Source(_))
                && expressions.len() == input.schema().fields().len()
        }
        _ => false,
    }
}

// Filters and projections that retain the complete physical prefix preserve
// each source row's identity, even when later fields are appended or dropped.
fn source_prefix(plan: &Plan, depth: usize) -> Option<(RelationId, usize)> {
    if depth >= 128 {
        return None;
    }
    match plan.node() {
        Node::Source(id) => Some((*id, plan.schema().fields().len())),
        Node::Filter { input, .. } => source_prefix(input, depth + 1),
        Node::Project { input, expressions } => {
            let (id, width) = source_prefix(input, depth + 1)?;
            if expressions.len() < width {
                return None;
            }
            for (item, field) in expressions.iter().zip(input.schema().fields()).take(width) {
                if !matches!(item.expr, Expr::Column(id) if id == field.id) {
                    return None;
                }
            }
            Some((id, width))
        }
        _ => None,
    }
}

fn sum_input(input: &Plan) -> bool {
    match input.node() {
        Node::Source(_) => true,
        Node::Filter { input, .. } => matches!(input.node(), Node::Source(_)),
        Node::InnerJoin { left, right, .. } => {
            matches!(left.node(), Node::Source(_)) && matches!(right.node(), Node::Source(_))
        }
        _ => false,
    }
}

/// Each source is a complete SQL bag at one caller-selected complete cut.
pub type Sources = BTreeMap<RelationId, Vec<(Row, i64)>>;
pub type Bag = BTreeMap<Row, i64>;
type SnapshotBag = BTreeMap<Row, Weight>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvaluationError {
    MissingSource(RelationId),
    InvalidRow(RowError),
    InvalidMultiplicity,
    UnsupportedPlan,
    Overflow,
    WorkLimit,
    RowLimit,
    ByteLimit,
    Allocation,
    RepresentationCollision,
    UnsupportedRepresentationPlan,
}

/// Cumulative evaluation budgets for reference-owned work and allocations.
/// Caller-owned plans and source buffers remain the caller's responsibility.
/// Bytes are conservative logical charges, not a process allocator guarantee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReferenceLimits {
    pub work: usize,
    pub rows: usize,
    pub bytes: usize,
}

struct Budget {
    remaining: ReferenceLimits,
}

impl Budget {
    fn snapshot_entry(
        &mut self,
        existing: usize,
        row_bytes: usize,
        row: &Row,
    ) -> Result<(), EvaluationError> {
        self.entry(existing, row_bytes, row)?;
        self.bytes(
            16 * std::mem::size_of::<(Row, Weight)>()
                .saturating_sub(std::mem::size_of::<(Row, i128)>()),
        )
    }
    fn work(&mut self, amount: usize) -> Result<(), EvaluationError> {
        self.remaining.work = self
            .remaining
            .work
            .checked_sub(amount)
            .ok_or(EvaluationError::WorkLimit)?;
        Ok(())
    }

    fn bytes(&mut self, amount: usize) -> Result<(), EvaluationError> {
        self.remaining.bytes = self
            .remaining
            .bytes
            .checked_sub(amount)
            .ok_or(EvaluationError::ByteLimit)?;
        Ok(())
    }

    fn entry(
        &mut self,
        existing: usize,
        row_bytes: usize,
        row: &Row,
    ) -> Result<(), EvaluationError> {
        self.remaining.rows = self
            .remaining
            .rows
            .checked_sub(1)
            .ok_or(EvaluationError::RowLimit)?;
        // Charge a whole tree node for every inserted row, even when nodes are shared.
        let node = std::mem::size_of::<(Row, i128)>()
            .checked_mul(16)
            .and_then(|n| n.checked_add(16 * std::mem::size_of::<usize>() + 256))
            .ok_or(EvaluationError::ByteLimit)?;
        self.bytes(node)?;
        // Base byte-scan charge also covers inspecting the row for Numeric
        // fields before admitting their additional fixed comparison cost.
        let probes = existing.checked_add(2).ok_or(EvaluationError::WorkLimit)?;
        self.work(
            probes
                .checked_mul(row_bytes.checked_add(1).ok_or(EvaluationError::WorkLimit)?)
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        let numeric =
            rock_core::numeric_comparison_work(row.values()).ok_or(EvaluationError::WorkLimit)?;
        self.work(
            probes
                .checked_mul(numeric)
                .ok_or(EvaluationError::WorkLimit)?,
        )
    }

    fn clone_value(&mut self, value: &Value) -> Result<Value, EvaluationError> {
        self.work(2)?;
        let bytes = value.allocated_bytes().ok_or(EvaluationError::ByteLimit)?;
        self.bytes(bytes)?;
        self.work(bytes.checked_mul(2).ok_or(EvaluationError::WorkLimit)?)?;
        let copy = value.try_clone().map_err(|_| EvaluationError::Allocation)?;
        let extra = copy
            .allocated_bytes()
            .ok_or(EvaluationError::ByteLimit)?
            .saturating_sub(bytes);
        self.work(extra.checked_mul(2).ok_or(EvaluationError::WorkLimit)?)?;
        self.bytes(extra)?;
        Ok(copy)
    }

    fn row_bytes(&mut self, row: &Row) -> Result<usize, EvaluationError> {
        Ok(self.row_metadata(row)?.0)
    }

    fn row_metadata(&mut self, row: &Row) -> Result<(usize, bool), EvaluationError> {
        self.work(
            row.values()
                .len()
                .checked_add(1)
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        row.allocated_bytes_and_numeric()
            .ok_or(EvaluationError::ByteLimit)
    }

    fn clone_row(&mut self, row: &Row) -> Result<Row, EvaluationError> {
        let bytes = self.row_bytes(row)?;
        self.bytes(bytes)?;
        self.work(
            bytes
                .checked_add(1)
                .and_then(|n| n.checked_mul(2))
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        let copy = row.try_clone().map_err(|_| EvaluationError::Allocation)?;
        let actual = self.row_bytes(&copy)?;
        let extra = actual.saturating_sub(bytes);
        self.work(extra.checked_mul(2).ok_or(EvaluationError::WorkLimit)?)?;
        self.bytes(extra)?;
        Ok(copy)
    }

    fn values(&mut self, count: usize) -> Result<Vec<Value>, EvaluationError> {
        let bytes = count
            .checked_mul(std::mem::size_of::<Value>())
            .ok_or(EvaluationError::ByteLimit)?;
        self.bytes(bytes)?;
        self.work(count.checked_add(1).ok_or(EvaluationError::WorkLimit)?)?;
        let mut values = Vec::new();
        values
            .try_reserve_exact(count)
            .map_err(|_| EvaluationError::Allocation)?;
        self.bytes(
            values
                .capacity()
                .saturating_sub(count)
                .checked_mul(std::mem::size_of::<Value>())
                .ok_or(EvaluationError::ByteLimit)?,
        )?;
        Ok(values)
    }
}

fn expression(
    expr: &Expr,
    schema: &Schema,
    row: &Row,
    budget: &mut Budget,
    depth: usize,
) -> Result<Value, EvaluationError> {
    if depth >= 128 {
        return Err(EvaluationError::WorkLimit);
    }
    budget.work(1)?;
    match expr {
        Expr::Column(id) => {
            budget.work(schema.fields().len())?;
            let index = schema
                .fields()
                .iter()
                .position(|field| field.id == *id)
                .expect("validated expression field must exist");
            budget.clone_value(&row.values()[index])
        }
        Expr::Literal { value, .. } => budget.clone_value(value),
        Expr::CastDecimal { field, target } => {
            budget.work(rock_core::decimal::CAST_WORK)?;
            budget.work(schema.fields().len())?;
            let index = schema
                .fields()
                .iter()
                .position(|f| f.id == *field)
                .expect("validated decimal cast field");
            match row.values()[index] {
                Value::Null => Ok(Value::Null),
                Value::Decimal(value) => reference_decimal_cast(value, *target).map(Value::Decimal),
                _ => unreachable!("validated decimal cast input"),
            }
        }
        Expr::Add(left, right) | Expr::Equal(left, right) | Expr::Greater(left, right) => {
            let a = expression(left, schema, row, budget, depth + 1)?;
            let b = expression(right, schema, row, budget, depth + 1)?;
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
                (Expr::Greater(..), Value::Decimal(a), Value::Decimal(b)) => {
                    Ok(Value::Boolean(a.coefficient() > b.coefficient()))
                }
                (Expr::Equal(..), a, b) => Ok(Value::Boolean(a == b)),
                _ => unreachable!("validated expression types must match"),
            }
        }
    }
}

fn reference_decimal_cast(
    value: rock_core::decimal::Decimal,
    target: rock_core::decimal::DecimalType,
) -> Result<rock_core::decimal::Decimal, EvaluationError> {
    let coefficient = NumericInteger::from(value.coefficient());
    let shift = i32::from(target.scale()) - i32::from(value.data_type().scale());
    let result = if coefficient == NumericInteger::ZERO {
        coefficient
    } else if shift > 0 {
        if shift >= i32::from(target.precision()) {
            return Err(EvaluationError::Overflow);
        }
        let factor = NumericInteger::from(10)
            .checked_pow(shift as u32)
            .ok_or(EvaluationError::Overflow)?;
        coefficient
            .checked_mul(factor)
            .ok_or(EvaluationError::Overflow)?
    } else if shift < -38 {
        NumericInteger::ZERO
    } else if shift < 0 {
        let divisor = NumericInteger::from(10)
            .checked_pow((-shift) as u32)
            .ok_or(EvaluationError::Overflow)?;
        let (mut quotient, remainder) = coefficient
            .checked_div_rem(divisor)
            .ok_or(EvaluationError::Overflow)?;
        if remainder
            .checked_abs()
            .ok_or(EvaluationError::Overflow)?
            .checked_mul(NumericInteger::from(2))
            .ok_or(EvaluationError::Overflow)?
            >= divisor
        {
            let adjustment = if coefficient < NumericInteger::ZERO {
                NumericInteger::MINUS_ONE
            } else {
                NumericInteger::ONE
            };
            quotient = quotient
                .checked_add(adjustment)
                .ok_or(EvaluationError::Overflow)?;
        }
        quotient
    } else {
        coefficient
    };
    let result = result.to_i128().ok_or(EvaluationError::Overflow)?;
    rock_core::decimal::Decimal::new(target, result).map_err(|_| EvaluationError::Overflow)
}

#[cfg(test)]
fn add(
    wide: &mut BTreeMap<Row, i128>,
    row: Row,
    count: i128,
    budget: &mut Budget,
) -> Result<(), EvaluationError> {
    let row_bytes = budget.row_bytes(&row)?;
    budget.entry(wide.len(), row_bytes, &row)?;
    let value = wide.entry(row).or_default();
    *value = value.checked_add(count).ok_or(EvaluationError::Overflow)?;
    Ok(())
}

fn representation_cmp(a: &Row, b: &Row) -> std::cmp::Ordering {
    a.cmp(b).then_with(|| {
        a.values()
            .iter()
            .zip(b.values())
            .find_map(|(a, b)| match (a, b) {
                (Value::Numeric(a), Value::Numeric(b)) => {
                    let cmp = a.scale().cmp(&b.scale());
                    (cmp != std::cmp::Ordering::Equal).then_some(cmp)
                }
                _ => None,
            })
            .unwrap_or(std::cmp::Ordering::Equal)
    })
}

/// A reference row whose ordering preserves NUMERIC display-scale identity.
#[derive(Clone, Debug)]
pub struct RepresentationRow(Row);
impl RepresentationRow {
    pub fn values(&self) -> &[Value] {
        self.0.values()
    }
}
impl PartialEq for RepresentationRow {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}
impl Eq for RepresentationRow {}
impl PartialOrd for RepresentationRow {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for RepresentationRow {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        representation_cmp(&self.0, &other.0)
    }
}

fn representation_probe(
    budget: &mut Budget,
    existing: usize,
    row: &Row,
    bytes: usize,
) -> Result<(), EvaluationError> {
    budget.work(row.values().len())?;
    let numeric =
        rock_core::numeric_comparison_work(row.values()).ok_or(EvaluationError::WorkLimit)?;
    let per_probe = bytes
        .checked_add(numeric)
        .and_then(|v| v.checked_add(row.values().len()))
        .and_then(|v| v.checked_add(2))
        .ok_or(EvaluationError::WorkLimit)?;
    budget.work(
        existing
            .checked_add(2)
            .and_then(|n| n.checked_mul(per_probe))
            .ok_or(EvaluationError::WorkLimit)?,
    )
}

#[cfg(test)]
fn add_checked(
    wide: &mut BTreeMap<Row, i128>,
    row: Row,
    count: i128,
    budget: &mut Budget,
) -> Result<(), EvaluationError> {
    let (bytes, numeric) = budget.row_metadata(&row)?;
    if numeric {
        representation_probe(budget, wide.len(), &row, bytes)?;
        if let Some((old, _)) = wide.get_key_value(&row)
            && representation_cmp(old, &row) != std::cmp::Ordering::Equal
        {
            return Err(EvaluationError::RepresentationCollision);
        }
    }
    budget.entry(wide.len(), bytes, &row)?;
    let value = wide.entry(row).or_default();
    *value = value.checked_add(count).ok_or(EvaluationError::Overflow)?;
    Ok(())
}

fn add_weight(
    rows: &mut SnapshotBag,
    row: Row,
    weight: Weight,
    budget: &mut Budget,
    representation: bool,
) -> Result<(), EvaluationError> {
    let (bytes, numeric) = budget.row_metadata(&row)?;
    if representation && numeric {
        representation_probe(budget, rows.len(), &row, bytes)?;
        if let Some((old, _)) = rows.get_key_value(&row)
            && representation_cmp(old, &row) != std::cmp::Ordering::Equal
        {
            return Err(EvaluationError::RepresentationCollision);
        }
    }
    budget.snapshot_entry(rows.len(), bytes, &row)?;
    match rows.entry(row) {
        std::collections::btree_map::Entry::Occupied(mut entry) => {
            *entry.get_mut() = entry.get().add(&weight, budget)?;
        }
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(weight);
        }
    }
    Ok(())
}

fn representation_entry(
    budget: &mut Budget,
    existing: usize,
    bytes: usize,
    row: &Row,
) -> Result<(), EvaluationError> {
    budget.entry(existing, bytes, row)?;
    budget.work(
        existing
            .checked_add(2)
            .and_then(|n| n.checked_mul(row.values().len().checked_add(1)?))
            .ok_or(EvaluationError::WorkLimit)?,
    )
}

fn add_representation(
    wide: &mut BTreeMap<RepresentationRow, i128>,
    row: Row,
    count: i128,
    budget: &mut Budget,
) -> Result<(), EvaluationError> {
    let bytes = budget.row_bytes(&row)?;
    representation_entry(budget, wide.len(), bytes, &row)?;
    let result = wide.entry(RepresentationRow(row)).or_default();
    *result = result.checked_add(count).ok_or(EvaluationError::Overflow)?;
    Ok(())
}

fn finish_representations(
    wide: BTreeMap<RepresentationRow, i128>,
    budget: &mut Budget,
) -> Result<BTreeMap<RepresentationRow, i64>, EvaluationError> {
    let mut output = BTreeMap::new();
    for (row, count) in wide {
        if count != 0 {
            let count = i64::try_from(count).map_err(|_| EvaluationError::Overflow)?;
            let bytes = budget.row_bytes(&row.0)?;
            representation_entry(budget, output.len(), bytes, &row.0)?;
            output.insert(row, count);
        }
    }
    Ok(output)
}

// PostgreSQL's base-10000 normalized leading digit and weight for nonnegative
// scale-zero integers. A zero has weight and first digit zero.
fn avg_leading(mut value: NumericInteger) -> Result<(i32, i128), EvaluationError> {
    let base = NumericInteger::from(10_000);
    let mut weight = 0i32;
    while value >= base {
        value = value.checked_div(base).ok_or(EvaluationError::Overflow)?;
        weight += 1;
    }
    Ok((weight, value.as_i128()))
}

fn avg_bigint_value(sum: NumericInteger, count: i128) -> Result<ScaledNumeric, EvaluationError> {
    if count <= 0 {
        return Err(EvaluationError::InvalidMultiplicity);
    }
    let negative = sum < NumericInteger::ZERO;
    let magnitude = sum.checked_abs().ok_or(EvaluationError::Overflow)?;
    let denominator = NumericInteger::from(count);
    let (w1, d1) = avg_leading(magnitude)?;
    let (w2, d2) = avg_leading(denominator)?;
    let quotient_weight = w1 - w2 - i32::from(d1 <= d2);
    let scale = (16 - 4 * quotient_weight).clamp(0, 1000);
    let factor = NumericInteger::from(10)
        .checked_pow(scale as u32)
        .ok_or(EvaluationError::Overflow)?;
    let numerator = magnitude
        .checked_mul(factor)
        .ok_or(EvaluationError::Overflow)?;
    let (mut quotient, remainder) = numerator
        .checked_div_rem(denominator)
        .ok_or(EvaluationError::Overflow)?;
    // Divide a nonnegative numerator by positive count, ties away from zero.
    if remainder
        .checked_mul(NumericInteger::from(2))
        .ok_or(EvaluationError::Overflow)?
        >= denominator
    {
        quotient = quotient
            .checked_add(NumericInteger::from(1))
            .ok_or(EvaluationError::Overflow)?;
    }
    if negative {
        quotient = quotient.checked_neg().ok_or(EvaluationError::Overflow)?;
    }
    ScaledNumeric::new(quotient, scale as i16).ok_or(EvaluationError::Overflow)
}

// The fixed arrays hold at most 2078 decimal digits. The exact sum has at most
// 77 digits and the output shift is at most 2000. Long division uses fixed
// four-word i256 operations, with at most 231 iterations. This is a logical
// work bound, not a physical CPU qualification (including on 32-bit targets).
fn avg_decimal_value(
    sum: NumericInteger,
    count: i128,
    input_scale: i16,
    budget: &mut Budget,
) -> Result<ScaledNumeric, EvaluationError> {
    const LIMBS: usize = 231;
    const BASE: u64 = 1_000_000_000;
    // Cover digit/limb buffers and the fixed-width division temporaries before use.
    budget.bytes(16 * 1024)?;
    // At most 231 long divisions, nine coefficient conversions and ten
    // denominator leading-digit divisions. Pinned Arrow 60.2.0 divides four
    // u64 words using at most four quotient positions and two estimate
    // corrections per position. At 4096 logical units per division, 250
    // divisions cost 1,024,000; the remaining 976,000 cover fixed scans,
    // shifts, carries, construction and copies, each bounded by 231 limbs.
    budget.work(2_000_000)?;
    if count <= 0 {
        return Err(EvaluationError::InvalidMultiplicity);
    }
    let negative = sum < NumericInteger::ZERO;
    let mut magnitude = sum.checked_abs().ok_or(EvaluationError::Overflow)?;
    let denominator = NumericInteger::from(count);
    let base = NumericInteger::from(BASE as i64);
    let mut limbs = [0u32; LIMBS];
    let mut len = 0usize;
    while magnitude != NumericInteger::ZERO {
        let (quotient, remainder) = magnitude
            .checked_div_rem(base)
            .ok_or(EvaluationError::Overflow)?;
        limbs[len] = u32::try_from(remainder.as_i128()).map_err(|_| EvaluationError::Overflow)?;
        len += 1;
        magnitude = quotient;
    }
    let (w1, d1) = if len == 0 {
        (0, 0)
    } else {
        let top = limbs[len - 1];
        let top_digits = top.ilog10() as usize + 1;
        let digits = (len - 1) * 9 + top_digits;
        let exponent = i32::try_from(digits - 1).map_err(|_| EvaluationError::Overflow)?
            - i32::from(input_scale);
        let leading = (exponent.rem_euclid(4) + 1) as usize;
        // Extract the leading one to four decimal digits, adding zeros when
        // the declared negative scale extends beyond the coefficient.
        let mut first = top as u64;
        let mut available = top_digits;
        if available < leading && len > 1 {
            first = first * BASE + u64::from(limbs[len - 2]);
            available += 9;
        }
        if available >= leading {
            first /= 10u64.pow((available - leading) as u32);
        } else {
            first *= 10u64.pow((leading - available) as u32);
        }
        (exponent.div_euclid(4), first as i128)
    };
    let (w2, d2) = avg_leading(denominator)?;
    let quotient_weight = w1 - w2 - i32::from(d1 <= d2);
    let result_scale = (16 - 4 * quotient_weight)
        .max(i32::from(input_scale))
        .clamp(0, 1000);
    let shift = usize::try_from(result_scale - i32::from(input_scale))
        .map_err(|_| EvaluationError::Overflow)?;
    if len != 0 {
        let words = shift / 9;
        if len + words > LIMBS {
            return Err(EvaluationError::Overflow);
        }
        limbs.copy_within(..len, words);
        limbs[..words].fill(0);
        len += words;
        let multiplier = 10u64.pow((shift % 9) as u32);
        let mut carry = 0u64;
        for limb in &mut limbs[..len] {
            let product = u64::from(*limb) * multiplier + carry;
            *limb = (product % BASE) as u32;
            carry = product / BASE;
        }
        if carry != 0 {
            if len == LIMBS {
                return Err(EvaluationError::Overflow);
            }
            limbs[len] = carry as u32;
            len += 1;
        }
    }
    let mut remainder = NumericInteger::ZERO;
    for limb in limbs[..len].iter_mut().rev() {
        let partial = remainder
            .checked_mul(base)
            .and_then(|n| n.checked_add(NumericInteger::from(i64::from(*limb))))
            .ok_or(EvaluationError::Overflow)?;
        let (digit, rem) = partial
            .checked_div_rem(denominator)
            .ok_or(EvaluationError::Overflow)?;
        *limb = u32::try_from(digit.as_i128()).map_err(|_| EvaluationError::Overflow)?;
        remainder = rem;
    }
    if remainder
        .checked_mul(NumericInteger::from(2))
        .ok_or(EvaluationError::Overflow)?
        >= denominator
    {
        let mut index = 0;
        loop {
            if index == LIMBS {
                return Err(EvaluationError::Overflow);
            }
            if index == len {
                len += 1;
            }
            if limbs[index] + 1 < BASE as u32 {
                limbs[index] += 1;
                break;
            }
            limbs[index] = 0;
            index += 1;
        }
    }
    while len != 0 && limbs[len - 1] == 0 {
        len -= 1;
    }
    let requested = len
        .checked_mul(std::mem::size_of::<u32>())
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(requested)?;
    let numeric = ScaledNumeric::try_from_limbs(&limbs[..len], negative, result_scale as i16)
        .map_err(|e| match e {
            NumericError::Allocation => EvaluationError::Allocation,
            _ => EvaluationError::Overflow,
        })?;
    let actual = numeric
        .allocated_bytes()
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(actual.saturating_sub(requested))?;
    budget.work(
        actual
            .saturating_sub(requested)
            .checked_mul(2)
            .ok_or(EvaluationError::WorkLimit)?,
    )?;
    Ok(numeric)
}

// Valid completed groups satisfy 0 < count < 2^255 and
// |sum| <= count * (10^38 - 1). This bounds the rounded result below
// 10^2039; arbitrary sum/count pairs are outside this reference contract.
// At most 235 base-10^9 limbs encode 2115 numerator decimal digits.
const JOIN_AVG_SCRATCH: usize = 235 * 4 + 13 * 4 + 2 * 48 + 32 * 48 + 16 * 32 + 128 * 16;
const JOIN_AVG_WORK: usize = 2115 * 30 * 1024 + 8_000_000;

fn avg_join_decimal_value(
    sum: WideInteger,
    count: NumericInteger,
    input_scale: i16,
    budget: &mut Budget,
) -> Result<ScaledNumeric, EvaluationError> {
    const LIMBS: usize = 235;
    const BASE: u64 = 1_000_000_000;
    // Logical scratch: 235 and 13 u32 limbs; magnitude and denominator byte
    // arrays; 32 U384, 16 i256, and 128 u128-sized scalar/copy slots. Output
    // backing is charged separately before allocation; this is not a physical
    // stack or allocator peak claim.
    // At most 2115 digit steps; each uses at most 10 additions, 9
    // subtractions and 11 comparisons on at most 12 32-bit limbs. Charge
    // 1024 per fixed operation, including copies. The 8M reserve covers
    // 384*13 conversion visits at 128, 2115 decimal digit operations at
    // 512, four 235-limb scans at 1024, 20 denominator-leading divisions at
    // 8192 and 231 NUMERIC construction steps at 8192, plus fixed setup.
    // On 64-bit targets each U384 has only six limbs.
    budget.bytes(JOIN_AVG_SCRATCH)?;
    budget.work(JOIN_AVG_WORK)?;
    if count <= NumericInteger::ZERO {
        return Err(EvaluationError::InvalidMultiplicity);
    }
    use crypto_bigint::{CheckedAdd, CheckedSub, U384};
    let negative = sum.is_negative();
    let magnitude = sum.magnitude_bytes();
    let mut initial = [0u32; 13];
    for bit in (0..384).rev() {
        let mut carry = u64::from((magnitude[bit / 8] >> (bit % 8)) & 1);
        for limb in &mut initial {
            let value = u64::from(*limb) * 2 + carry;
            *limb = (value % BASE) as u32;
            carry = value / BASE;
        }
        if carry != 0 {
            return Err(EvaluationError::Overflow);
        }
    }
    let mut len = initial.len();
    while len != 0 && initial[len - 1] == 0 {
        len -= 1;
    }
    let mut limbs = [0u32; LIMBS];
    limbs[..len].copy_from_slice(&initial[..len]);
    let denominator = count;
    let (w1, d1) = if len == 0 {
        (0, 0)
    } else {
        let top = limbs[len - 1];
        let top_digits = top.ilog10() as usize + 1;
        let digits = (len - 1) * 9 + top_digits;
        let exponent = i32::try_from(digits - 1).map_err(|_| EvaluationError::Overflow)?
            - i32::from(input_scale);
        let leading = (exponent.rem_euclid(4) + 1) as usize;
        // Extract the leading one to four decimal digits, adding zeros when
        // the declared negative scale extends beyond the coefficient.
        let mut first = top as u64;
        let mut available = top_digits;
        if available < leading && len > 1 {
            first = first * BASE + u64::from(limbs[len - 2]);
            available += 9;
        }
        if available >= leading {
            first /= 10u64.pow((available - leading) as u32);
        } else {
            first *= 10u64.pow((leading - available) as u32);
        }
        (exponent.div_euclid(4), first as i128)
    };
    let (w2, d2) = avg_leading(denominator)?;
    let quotient_weight = w1 - w2 - i32::from(d1 <= d2);
    let result_scale = (16 - 4 * quotient_weight)
        .max(i32::from(input_scale))
        .clamp(0, 1000);
    let shift = usize::try_from(result_scale - i32::from(input_scale))
        .map_err(|_| EvaluationError::Overflow)?;
    if len != 0 {
        let words = shift / 9;
        if len + words > LIMBS {
            return Err(EvaluationError::Overflow);
        }
        limbs.copy_within(..len, words);
        limbs[..words].fill(0);
        len += words;
        let multiplier = 10u64.pow((shift % 9) as u32);
        let mut carry = 0u64;
        for limb in &mut limbs[..len] {
            let product = u64::from(*limb) * multiplier + carry;
            *limb = (product % BASE) as u32;
            carry = product / BASE;
        }
        if carry != 0 {
            if len == LIMBS {
                return Err(EvaluationError::Overflow);
            }
            limbs[len] = carry as u32;
            len += 1;
        }
    }
    // For each decimal digit, remainder < denominator; 10*remainder
    // plus the digit is < 2^259 and needs at most nine subtractions.
    let mut den_bytes = [0u8; 48];
    den_bytes[..32].copy_from_slice(&denominator.to_le_bytes());
    let den = U384::from_le_slice(&den_bytes);
    let mut remainder = U384::ZERO;
    for limb in limbs[..len].iter_mut().rev() {
        let source = *limb;
        let mut quotient = 0u32;
        for power in (0..9).rev() {
            let mut partial = remainder;
            for _ in 0..9 {
                partial = Option::<U384>::from(partial.checked_add(&remainder))
                    .ok_or(EvaluationError::Overflow)?;
            }
            let digit = (source / 10u32.pow(power)) % 10;
            partial = Option::<U384>::from(partial.checked_add(&U384::from(digit)))
                .ok_or(EvaluationError::Overflow)?;
            let mut q = 0u32;
            while partial >= den && q < 9 {
                partial = Option::<U384>::from(partial.checked_sub(&den))
                    .ok_or(EvaluationError::Overflow)?;
                q += 1;
            }
            if partial >= den {
                return Err(EvaluationError::Overflow);
            }
            quotient = quotient * 10 + q;
            remainder = partial;
        }
        *limb = quotient;
    }
    if Option::<U384>::from(remainder.checked_add(&remainder)).ok_or(EvaluationError::Overflow)?
        >= den
    {
        let mut index = 0;
        loop {
            if index == LIMBS {
                return Err(EvaluationError::Overflow);
            }
            if index == len {
                len += 1;
            }
            if limbs[index] + 1 < BASE as u32 {
                limbs[index] += 1;
                break;
            }
            limbs[index] = 0;
            index += 1;
        }
    }
    while len != 0 && limbs[len - 1] == 0 {
        len -= 1;
    }
    let requested = len
        .checked_mul(std::mem::size_of::<u32>())
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(requested)?;
    let numeric = ScaledNumeric::try_from_limbs(&limbs[..len], negative, result_scale as i16)
        .map_err(|e| match e {
            NumericError::Allocation => EvaluationError::Allocation,
            _ => EvaluationError::Overflow,
        })?;
    let actual = numeric
        .allocated_bytes()
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(actual.saturating_sub(requested))?;
    budget.work(
        actual
            .saturating_sub(requested)
            .checked_mul(2)
            .ok_or(EvaluationError::WorkLimit)?,
    )?;
    Ok(numeric)
}

#[cfg(test)]
mod joined_average_bound_tests {
    use super::*;

    #[test]
    fn q2_wide_denominator_reference_regression() {
        let limit = ReferenceLimits {
            rows: 100,
            bytes: 20_000_000,
            work: 100_000_000,
        };
        for count in [
            (NumericInteger::ONE << 254) + NumericInteger::ONE,
            (NumericInteger::ONE << 254) + NumericInteger::from(2),
            NumericInteger::MAX,
        ] {
            for sign in [1i64, -1] {
                let n = if sign == 1 {
                    count
                } else {
                    count.checked_neg().unwrap()
                };
                let value = avg_join_decimal_value(
                    WideInteger::from(n),
                    count,
                    0,
                    &mut Budget { remaining: limit },
                )
                .unwrap();
                assert_eq!(value.scale(), 20);
                assert_eq!(
                    value.try_coefficient().unwrap(),
                    NumericInteger::from(sign)
                        * NumericInteger::from(10i64.pow(10))
                        * NumericInteger::from(10i64.pow(10))
                );
                let floor = count.checked_div(NumericInteger::from(2)).unwrap();
                let odd = count
                    .checked_sub(floor.checked_add(floor).unwrap())
                    .unwrap();
                for (numerator, expected) in [
                    (floor, i64::from(odd == NumericInteger::ZERO)),
                    (floor + odd, 1),
                ] {
                    let n = if sign == 1 {
                        numerator
                    } else {
                        numerator.checked_neg().unwrap()
                    };
                    let value = avg_join_decimal_value(
                        WideInteger::from(n),
                        count,
                        1000,
                        &mut Budget { remaining: limit },
                    )
                    .unwrap();
                    assert_eq!(value.scale(), 1000);
                    assert_eq!(
                        value.try_coefficient().unwrap(),
                        NumericInteger::from(sign * expected)
                    );
                }
            }
        }
        for count in [
            (NumericInteger::ONE << 254) + NumericInteger::ONE,
            NumericInteger::MAX,
        ] {
            for sign in [1i64, -1] {
                let n = if sign == 1 {
                    count
                } else {
                    count.checked_neg().unwrap()
                };
                let magnitude = WideInteger::from(n);
                let twice = magnitude.checked_add(magnitude).unwrap();
                let value =
                    avg_join_decimal_value(twice, count, 0, &mut Budget { remaining: limit })
                        .unwrap();
                assert_eq!(value.scale(), 16);
                assert_eq!(
                    value.try_coefficient().unwrap(),
                    NumericInteger::from(sign) * NumericInteger::from(20_000_000_000_000_000i64)
                );
                let third = count.checked_div(NumericInteger::from(3)).unwrap();
                let signed = if sign == 1 {
                    third
                } else {
                    third.checked_neg().unwrap()
                };
                let value = avg_join_decimal_value(
                    WideInteger::from(signed),
                    count,
                    0,
                    &mut Budget { remaining: limit },
                )
                .unwrap();
                assert_eq!(value.scale(), 20);
                assert_eq!(
                    value.try_coefficient().unwrap(),
                    NumericInteger::from(sign)
                        * NumericInteger::from(33_333_333_333_333_333_333i128)
                );
            }
        }
        let exact = ReferenceLimits {
            rows: 100,
            bytes: JOIN_AVG_SCRATCH,
            work: JOIN_AVG_WORK,
        };
        assert!(
            avg_join_decimal_value(
                WideInteger::ZERO,
                NumericInteger::MAX,
                0,
                &mut Budget { remaining: exact }
            )
            .is_ok()
        );
        let mut no_work = exact;
        no_work.work -= 1;
        assert_eq!(
            avg_join_decimal_value(
                WideInteger::ZERO,
                NumericInteger::MAX,
                0,
                &mut Budget { remaining: no_work }
            ),
            Err(EvaluationError::WorkLimit)
        );
        let mut no_bytes = exact;
        no_bytes.bytes -= 1;
        assert_eq!(
            avg_join_decimal_value(
                WideInteger::ZERO,
                NumericInteger::MAX,
                0,
                &mut Budget {
                    remaining: no_bytes
                }
            ),
            Err(EvaluationError::ByteLimit)
        );
        let max = NumericInteger::MAX;
        let high_scale = avg_join_decimal_value(
            WideInteger::from(max),
            max,
            -1000,
            &mut Budget { remaining: limit },
        )
        .unwrap();
        assert_eq!(high_scale.scale(), 0);
        assert_eq!(high_scale.to_string(), format!("1{}", "0".repeat(1000)));
    }
    #[test]
    fn independent_fraction_oracle_wide_cases() {
        let limit = ReferenceLimits {
            rows: 100,
            bytes: 20_000_000,
            work: 100_000_000,
        };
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
            let sign = if raw_sum.starts_with('-') { -1 } else { 1 };
            let mut sum = WideInteger::ZERO;
            for digit in raw_sum.trim_start_matches('-').bytes() {
                sum = sum
                    .checked_mul_i128(10)
                    .unwrap()
                    .checked_add(WideInteger::from_i128(sign * i128::from(digit - b'0')))
                    .unwrap();
            }
            let count = raw_count.parse::<NumericInteger>().unwrap();
            let input_scale = raw_input_scale.parse::<i16>().unwrap();
            let value =
                avg_join_decimal_value(sum, count, input_scale, &mut Budget { remaining: limit })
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
    fn widened_division_and_admission() {
        let magnitude = WideInteger::from_i128(10_i128.pow(38) - 1)
            .checked_mul_i128(1_i128 << 126)
            .unwrap()
            .checked_mul_i128(1_i128 << 126)
            .unwrap();
        let count = NumericInteger::ONE << 253;
        let limit = ReferenceLimits {
            rows: 100,
            bytes: 20_000_000,
            work: 100_000_000,
        };
        let value =
            avg_join_decimal_value(magnitude, count, 0, &mut Budget { remaining: limit }).unwrap();
        assert_eq!(value.scale(), 0);
        assert_eq!(value.to_string(), format!("5{}", "0".repeat(37)));
        let max_count = (NumericInteger::ONE << 254) - NumericInteger::ONE;
        let zero = avg_join_decimal_value(
            WideInteger::ZERO,
            max_count,
            0,
            &mut Budget { remaining: limit },
        )
        .unwrap();
        assert_eq!(zero.scale(), 96);
        assert_eq!(zero.try_coefficient().unwrap(), NumericInteger::ZERO);
        for invalid in [NumericInteger::ZERO, NumericInteger::from(-1)] {
            assert_eq!(
                avg_join_decimal_value(
                    WideInteger::ZERO,
                    invalid,
                    0,
                    &mut Budget { remaining: limit }
                ),
                Err(EvaluationError::InvalidMultiplicity)
            );
        }
        let mut short = limit;
        short.work = JOIN_AVG_WORK - 1;
        assert_eq!(
            avg_join_decimal_value(magnitude, count, 0, &mut Budget { remaining: short }),
            Err(EvaluationError::WorkLimit)
        );
        let mut short = limit;
        short.bytes = JOIN_AVG_SCRATCH - 1;
        assert_eq!(
            avg_join_decimal_value(magnitude, count, 0, &mut Budget { remaining: short }),
            Err(EvaluationError::ByteLimit)
        );
        let mut short = limit;
        short.bytes = JOIN_AVG_SCRATCH + 112 * std::mem::size_of::<u32>() - 1;
        assert_eq!(
            avg_join_decimal_value(
                WideInteger::from_i128(1),
                NumericInteger::from(3),
                -1000,
                &mut Budget { remaining: short }
            ),
            Err(EvaluationError::ByteLimit)
        );
    }
}

/// Evaluate a complete snapshot with cumulative work, row, and byte budgets.
pub fn evaluate(
    plan: &Plan,
    sources: &Sources,
    limits: ReferenceLimits,
) -> Result<Bag, EvaluationError> {
    let mut budget = Budget { remaining: limits };
    let result = evaluate_node(plan, sources, &mut budget, 0)?;
    let mut output = Bag::new();
    budget.work(result.len())?;
    for (row, weight) in result {
        let count = weight.to_i64().ok_or(EvaluationError::Overflow)?;
        let bytes = budget.row_bytes(&row)?;
        budget.entry(output.len(), bytes, &row)?;
        output.insert(row, count);
    }
    Ok(output)
}

// The final field of each group key is NULL until the SUM is materialized.
type WideJoinSum = (
    BTreeMap<Row, (WideInteger, bool)>,
    BTreeMap<Row, NumericInteger>,
    i16,
);

fn materialize_wide_sum(
    sum: WideInteger,
    scale: i16,
    budget: &mut Budget,
) -> Result<ScaledNumeric, EvaluationError> {
    if let Some(value) = sum.to_i256() {
        return Ok(ScaledNumeric::new(value, scale).expect("validated scale"));
    }
    // At most 13 divisions of 12 32-bit limbs, then 13 fixed-width i256
    // multiply/add checks. 8192 logical units cover both and fixed handling.
    // Admit the largest possible 13-limb backing before allocation.
    budget.work(8192)?;
    let bytes = 13 * std::mem::size_of::<u32>();
    budget.bytes(bytes)?;
    let (limbs, len) = sum.decimal_limbs();
    let value = ScaledNumeric::try_from_limbs(&limbs[..len], sum.is_negative(), scale).map_err(
        |error| match error {
            rock_core::scaled_numeric::NumericError::Allocation => EvaluationError::Allocation,
            _ => unreachable!("384-bit sum and validated scale fit NUMERIC"),
        },
    )?;
    budget.bytes(
        value
            .allocated_bytes()
            .ok_or(EvaluationError::ByteLimit)?
            .saturating_sub(bytes),
    )?;
    Ok(value)
}

#[cfg(test)]
mod wide_sum_materialization_tests {
    use super::*;

    #[test]
    fn wide_allocation_and_conversion_require_admission() {
        let sum = WideInteger::from_i128(i128::MAX)
            .checked_mul_i128(i128::MAX)
            .unwrap()
            .checked_mul_i128(4)
            .unwrap();
        let mut budget = Budget {
            remaining: ReferenceLimits {
                work: 8191,
                rows: 1,
                bytes: 52,
            },
        };
        assert_eq!(
            materialize_wide_sum(sum, 0, &mut budget),
            Err(EvaluationError::WorkLimit)
        );
        let mut budget = Budget {
            remaining: ReferenceLimits {
                work: 8192,
                rows: 1,
                bytes: 51,
            },
        };
        assert_eq!(
            materialize_wide_sum(sum, 0, &mut budget),
            Err(EvaluationError::ByteLimit)
        );
        let mut budget = Budget {
            remaining: ReferenceLimits {
                work: 8192,
                rows: 1,
                bytes: 1024,
            },
        };
        let value = materialize_wide_sum(sum, -2, &mut budget).unwrap();
        assert!(value.try_coefficient().is_none());
        assert_eq!(value.scale(), -2);
    }
}

fn reference_extra<T: Copy>(
    budget: &mut Budget,
    count: usize,
    zero: T,
) -> Result<Vec<T>, EvaluationError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let bytes = count
        .checked_mul(std::mem::size_of::<T>())
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(bytes)?;
    budget.work(
        count
            .checked_mul(2)
            .and_then(|n| n.checked_add(1))
            .ok_or(EvaluationError::WorkLimit)?,
    )?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| EvaluationError::Allocation)?;
    let extra = values
        .capacity()
        .saturating_sub(count)
        .checked_mul(std::mem::size_of::<T>())
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(extra)?;
    budget.work(extra)?;
    values.resize(count, zero);
    Ok(values)
}

// Independent snapshot Cartesian evaluation; never materialize a narrowed join bag.
type JoinedOrderedState = (
    [NumericInteger; 3],
    [WideInteger; 3],
    Vec<(NumericInteger, WideInteger)>,
);

// Shared snapshot reduction for raw Cartesian pairs and staged rows.
fn update_joined_ordered(
    shape: (&Plan, &Schema),
    groups: &[FieldId],
    slots: &[AggregateSlot],
    rows: (&Row, Option<&Row>),
    weights: (NumericInteger, Option<i128>),
    grouped: &mut BTreeMap<Row, JoinedOrderedState>,
    budget: &mut Budget,
) -> Result<(), EvaluationError> {
    let (plan, schema) = shape;
    let (first, second) = rows;
    let (weight, small_weight) = weights;
    let extra_len = slots.len().saturating_sub(3);
    let value_at = |index: usize| {
        if index < first.values().len() {
            &first.values()[index]
        } else {
            &second.expect("pair row").values()[index - first.values().len()]
        }
    };
    let width = groups
        .len()
        .checked_add(slots.len())
        .ok_or(EvaluationError::WorkLimit)?;
    budget.work(
        width
            .checked_mul(3)
            .and_then(|n| n.checked_add(1))
            .ok_or(EvaluationError::WorkLimit)?,
    )?;
    let mut values = budget.values(width)?;
    for id in groups {
        budget.work(schema.fields().len())?;
        let index = schema
            .fields()
            .iter()
            .position(|f| f.id == *id)
            .expect("validated group");
        values.push(budget.clone_value(value_at(index))?);
    }
    for slot in slots {
        values.push(match slot {
            AggregateSlot::CountStar { .. }
            | AggregateSlot::Count { .. }
            | AggregateSlot::CountExpr { .. } => Value::BigInt(0),
            AggregateSlot::SumDecimal { .. }
            | AggregateSlot::AvgDecimal { .. }
            | AggregateSlot::AvgInteger { .. }
            | AggregateSlot::SumInteger { .. } => Value::Null,
        });
    }
    let key = Row::new(plan.schema(), values).expect("validated output");
    let bytes = budget.row_bytes(&key)?;
    budget.entry(grouped.len(), bytes, &key)?;
    budget.bytes(16 * std::mem::size_of::<JoinedOrderedState>())?;
    let state = match grouped.entry(key) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => {
            let extra =
                reference_extra(budget, extra_len, (NumericInteger::ZERO, WideInteger::ZERO))?;
            entry.insert(([NumericInteger::ZERO; 3], [WideInteger::ZERO; 3], extra))
        }
    };
    for (i, slot) in slots.iter().enumerate() {
        // Pinned crypto-bigint 0.7.11 uses schoolbook multiplication
        // below 16 limbs. The 384x128-bit case has at most 12x4
        // multiply-adds and 12 carry/overflow iterations on 32-bit;
        // 64-bit has half as many limbs. Allow 16 primitive operations
        // per multiply-add (768), 32 per carry/overflow (384), four
        // 12-limb compare/add/sub/copy passes at 16 each (768), eight
        // count limbs at 16 (128), and 512 scalar/selection operations:
        // 2560 total, below 4096. Final conversion is charged separately.
        budget.work(
            schema
                .fields()
                .len()
                .checked_add(4096)
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        let evaluated;
        let value = match slot {
            AggregateSlot::CountStar { .. } => None,
            AggregateSlot::CountExpr { expr, .. } => {
                let count = first
                    .values()
                    .len()
                    .checked_add(second.map_or(0, |r| r.values().len()))
                    .ok_or(EvaluationError::ByteLimit)?;
                let mut values = budget.values(count)?;
                for value in first
                    .values()
                    .iter()
                    .chain(second.into_iter().flat_map(|r| r.values().iter()))
                {
                    values.push(budget.clone_value(value)?);
                }
                budget.work(count)?;
                let row = Row::new(schema, values).expect("validated aggregate input schema");
                evaluated = expression(expr, schema, &row, budget, 0)?;
                Some(&evaluated)
            }
            AggregateSlot::Count { field, .. }
            | AggregateSlot::SumInteger { field, .. }
            | AggregateSlot::SumDecimal { field, .. }
            | AggregateSlot::AvgDecimal { field, .. }
            | AggregateSlot::AvgInteger { field, .. } => {
                let index = schema
                    .fields()
                    .iter()
                    .position(|f| f.id == *field)
                    .expect("validated slot");
                Some(value_at(index))
            }
        };
        if value == Some(&Value::Null) {
            continue;
        }
        let count = if i < 3 {
            &mut state.0[i]
        } else {
            &mut state.2[i - 3].0
        };
        *count = count.checked_add(weight).ok_or(EvaluationError::Overflow)?;
        if matches!(
            slot,
            AggregateSlot::SumDecimal { .. }
                | AggregateSlot::AvgDecimal { .. }
                | AggregateSlot::AvgInteger { .. }
                | AggregateSlot::SumInteger { .. }
        ) {
            let coefficient = match value {
                Some(Value::Decimal(v)) => v.coefficient(),
                Some(Value::SmallInt(v)) => i128::from(*v),
                Some(Value::Integer(v)) => i128::from(*v),
                Some(Value::BigInt(v)) => i128::from(*v),
                _ => unreachable!("validated sum argument"),
            };
            let term = match small_weight {
                Some(weight) => WideInteger::from_i128(coefficient).checked_mul_i128(weight),
                None => WideInteger::from(weight).checked_mul_i128(coefficient),
            }
            .ok_or(EvaluationError::Overflow)?;
            let sum = if i < 3 {
                &mut state.1[i]
            } else {
                &mut state.2[i - 3].1
            };
            *sum = sum.checked_add(term).ok_or(EvaluationError::Overflow)?;
        }
    }
    Ok(())
}

fn evaluate_joined_ordered(
    plan: &Plan,
    join: &Plan,
    groups: &[FieldId],
    slots: &[AggregateSlot],
    sources: &Sources,
    budget: &mut Budget,
    depth: usize,
) -> Result<SnapshotBag, EvaluationError> {
    if depth >= 128 {
        return Err(EvaluationError::WorkLimit);
    }
    let input = join;
    let (join, predicate, staged) = match input.node() {
        Node::Filter { input, predicate } if matches!(input.node(), Node::InnerJoin { .. }) => {
            (input.as_ref(), Some(predicate), false)
        }
        Node::InnerJoin { .. } => (input, None, false),
        Node::Filter { .. } | Node::Project { .. } => {
            let mut node = input;
            for _ in 0..128 {
                budget.work(1)?;
                match node.node() {
                    Node::Filter { input, .. } | Node::Project { input, .. } => node = input,
                    _ => break,
                }
            }
            if !matches!(node.node(), Node::InnerJoin { .. }) {
                return Err(EvaluationError::UnsupportedPlan);
            }
            (node, None, true)
        }
        _ => return Err(EvaluationError::UnsupportedPlan),
    };
    let Node::InnerJoin { left, right, keys } = join.node() else {
        return Err(EvaluationError::UnsupportedPlan);
    };
    for role in [left.as_ref(), right.as_ref()] {
        if let Node::Project { expressions, .. } = role.node() {
            budget.work(
                expressions
                    .len()
                    .checked_add(1)
                    .ok_or(EvaluationError::WorkLimit)?,
            )?;
        }
    }
    if let Node::UnionAll {
        left: first,
        right: second,
    } = left.node()
    {
        let mut seen = [None; 2];
        let mut len = 0;
        for role in [first.as_ref(), second.as_ref(), right.as_ref()] {
            let source = linear_source(role, budget)?.ok_or(EvaluationError::UnsupportedPlan)?;
            let Node::Source(id) = source.node() else {
                unreachable!()
            };
            budget.work(
                source
                    .schema()
                    .fields()
                    .len()
                    .checked_add(1)
                    .ok_or(EvaluationError::WorkLimit)?,
            )?;
            if source
                .schema()
                .fields()
                .iter()
                .any(|f| f.data_type == LogicalType::Numeric)
            {
                return Err(EvaluationError::UnsupportedPlan);
            }
            if !seen[..len].contains(&Some(*id)) {
                if len == seen.len() {
                    return Err(EvaluationError::UnsupportedPlan);
                }
                drop(evaluate_node(source, sources, budget, depth + 1)?);
                seen[len] = Some(*id);
                len += 1;
            }
        }
    } else {
        if !matches!((positional_source_id(left), positional_source_id(right)), (Some(a), Some(b)) if a != b)
        {
            return Err(EvaluationError::UnsupportedPlan);
        }
        // Validate both physical inputs before evaluating either positional role.
        if matches!(left.node(), Node::Project { .. })
            || matches!(right.node(), Node::Project { .. })
        {
            for role in [left.as_ref(), right.as_ref()] {
                let source = match role.node() {
                    Node::Source(_) => role,
                    Node::Project { input, .. } => input.as_ref(),
                    _ => unreachable!("validated positional role"),
                };
                budget.work(
                    source
                        .schema()
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                if source
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| field.data_type == LogicalType::Numeric)
                {
                    return Err(EvaluationError::UnsupportedPlan);
                }
                drop(evaluate_node(source, sources, budget, depth + 1)?);
            }
        }
    }
    let (left_rows, right_rows, staged_rows) = if staged {
        (
            BTreeMap::new(),
            BTreeMap::new(),
            Some(evaluate_node(input, sources, budget, depth + 1)?),
        )
    } else {
        (
            evaluate_node(left, sources, budget, depth + 1)?,
            evaluate_node(right, sources, budget, depth + 1)?,
            None,
        )
    };

    // Logical payload allowance: four whole State values cover `empty`, the
    // entry argument, an entry/output copy and return-value overlap; eight
    // WideInteger values cover operands, product, accumulator and checked
    // arithmetic temporaries. Tree nodes and row buffers are charged separately.
    // This is not a bound on compiler-generated stack or allocator overhead.
    budget.bytes(
        4 * std::mem::size_of::<JoinedOrderedState>() + 8 * std::mem::size_of::<WideInteger>(),
    )?;
    let extra_len = slots.len().saturating_sub(3);
    let mut grouped = BTreeMap::<Row, JoinedOrderedState>::new();
    if groups.is_empty() {
        budget.work(
            slots
                .len()
                .checked_add(1)
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        let mut values = budget.values(slots.len())?;
        for slot in slots {
            values.push(match slot {
                AggregateSlot::CountStar { .. }
                | AggregateSlot::Count { .. }
                | AggregateSlot::CountExpr { .. } => Value::BigInt(0),
                AggregateSlot::SumDecimal { .. }
                | AggregateSlot::AvgDecimal { .. }
                | AggregateSlot::AvgInteger { .. }
                | AggregateSlot::SumInteger { .. } => Value::Null,
            });
        }
        let row = Row::new(plan.schema(), values).expect("validated output");
        let bytes = budget.row_bytes(&row)?;
        budget.entry(0, bytes, &row)?;
        budget.bytes(16 * std::mem::size_of::<JoinedOrderedState>())?;
        let extra = reference_extra(budget, extra_len, (NumericInteger::ZERO, WideInteger::ZERO))?;
        grouped.insert(
            row,
            ([NumericInteger::ZERO; 3], [WideInteger::ZERO; 3], extra),
        );
    }
    if let Some(rows) = staged_rows {
        budget.work(rows.len())?;
        for (row, count) in rows {
            let small_weight = count.to_i64().map(i128::from);
            let weight = match small_weight {
                Some(weight) => NumericInteger::from(weight),
                None => count.to_i256(budget)?,
            };
            update_joined_ordered(
                (plan, input.schema()),
                groups,
                slots,
                (&row, None),
                (weight, small_weight),
                &mut grouped,
                budget,
            )?;
        }
    }
    budget.work(left_rows.len())?;
    for (l, lw) in &left_rows {
        for (r, rw) in &right_rows {
            let left_bytes = budget.row_bytes(l)?;
            let right_bytes = budget.row_bytes(r)?;
            let work = left_bytes
                .checked_add(right_bytes)
                .and_then(|n| n.checked_add(left.schema().fields().len()))
                .and_then(|n| n.checked_add(right.schema().fields().len()))
                .and_then(|n| n.checked_add(1))
                .and_then(|n| n.checked_mul(keys.len().checked_add(1)?))
                .ok_or(EvaluationError::WorkLimit)?;
            budget.work(work)?;
            let matches = keys.iter().all(|(a, b)| {
                let li = left
                    .schema()
                    .fields()
                    .iter()
                    .position(|f| f.id == *a)
                    .expect("validated key");
                let ri = right
                    .schema()
                    .fields()
                    .iter()
                    .position(|f| f.id == *b)
                    .expect("validated key");
                let x = &l.values()[li];
                let y = &r.values()[ri];
                *x != Value::Null && *y != Value::Null && x == y
            });
            if !matches {
                continue;
            }
            if let Some(predicate) = predicate {
                let count = l
                    .values()
                    .len()
                    .checked_add(r.values().len())
                    .ok_or(EvaluationError::ByteLimit)?;
                let mut values = budget.values(count)?;
                for value in l.values().iter().chain(r.values()) {
                    values.push(budget.clone_value(value)?);
                }
                budget.work(count)?;
                let row = Row::new(join.schema(), values).expect("validated joined schema");
                if expression(predicate, join.schema(), &row, budget, 0)? != Value::Boolean(true) {
                    continue;
                }
            }
            let small_weight = lw
                .to_i64()
                .zip(rw.to_i64())
                .map(|(l, r)| i128::from(l) * i128::from(r));
            let weight = match small_weight {
                Some(weight) => NumericInteger::from(weight),
                None => lw.mul(rw, budget)?.to_i256(budget)?,
            };
            update_joined_ordered(
                (plan, join.schema()),
                groups,
                slots,
                (l, Some(r)),
                (weight, small_weight),
                &mut grouped,
                budget,
            )?;
        }
    }
    let mut output = BTreeMap::new();
    budget.work(grouped.len())?;
    for (key, (counts, sums, extra)) in grouped {
        let width = groups
            .len()
            .checked_add(slots.len())
            .ok_or(EvaluationError::WorkLimit)?;
        budget.work(
            width
                .checked_mul(2)
                .and_then(|n| n.checked_add(1))
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        let mut values = budget.values(width)?;
        for value in &key.values()[..groups.len()] {
            values.push(budget.clone_value(value)?);
        }
        for (i, slot) in slots.iter().enumerate() {
            values.push(match slot {
                AggregateSlot::CountStar { .. }
                | AggregateSlot::Count { .. }
                | AggregateSlot::CountExpr { .. } => Value::BigInt(
                    (if i < 3 { counts[i] } else { extra[i - 3].0 })
                        .to_i128()
                        .and_then(|n| i64::try_from(n).ok())
                        .ok_or(EvaluationError::Overflow)?,
                ),
                AggregateSlot::AvgInteger { .. } => {
                    let count = if i < 3 { counts[i] } else { extra[i - 3].0 };
                    if count == NumericInteger::ZERO {
                        Value::Null
                    } else {
                        let sum = if i < 3 { sums[i] } else { extra[i - 3].1 };
                        Value::Numeric(avg_join_decimal_value(sum, count, 0, budget)?)
                    }
                }
                AggregateSlot::SumInteger { field, .. } => {
                    let count = if i < 3 { counts[i] } else { extra[i - 3].0 };
                    if count == NumericInteger::ZERO {
                        Value::Null
                    } else {
                        budget.work(
                            input
                                .schema()
                                .fields()
                                .len()
                                .checked_add(96)
                                .ok_or(EvaluationError::WorkLimit)?,
                        )?;
                        let ty = input
                            .schema()
                            .fields()
                            .iter()
                            .find(|f| f.id == *field)
                            .expect("validated field")
                            .data_type;
                        let sum = if i < 3 { sums[i] } else { extra[i - 3].1 };
                        if matches!(ty, LogicalType::SmallInt | LogicalType::Integer) {
                            Value::BigInt(
                                sum.to_i256()
                                    .and_then(|v| v.to_i128())
                                    .and_then(|v| i64::try_from(v).ok())
                                    .ok_or(EvaluationError::Overflow)?,
                            )
                        } else {
                            Value::Numeric(materialize_wide_sum(sum, 0, budget)?)
                        }
                    }
                }
                AggregateSlot::SumDecimal { field, .. }
                | AggregateSlot::AvgDecimal { field, .. } => {
                    if (if i < 3 { counts[i] } else { extra[i - 3].0 }) == NumericInteger::ZERO {
                        Value::Null
                    } else {
                        budget.work(input.schema().fields().len())?;
                        let index = input
                            .schema()
                            .fields()
                            .iter()
                            .position(|f| f.id == *field)
                            .expect("validated slot");
                        let LogicalType::Decimal(ty) = input.schema().fields()[index].data_type
                        else {
                            unreachable!("validated decimal")
                        };
                        let sum = if i < 3 { sums[i] } else { extra[i - 3].1 };
                        if matches!(slot, AggregateSlot::AvgDecimal { .. }) {
                            Value::Numeric(avg_join_decimal_value(
                                sum,
                                if i < 3 { counts[i] } else { extra[i - 3].0 },
                                ty.scale(),
                                budget,
                            )?)
                        } else {
                            Value::Numeric(materialize_wide_sum(sum, ty.scale(), budget)?)
                        }
                    }
                }
            });
        }
        let row = Row::new(plan.schema(), values).expect("validated output");
        let bytes = budget.row_bytes(&row)?;
        budget.snapshot_entry(output.len(), bytes, &row)?;
        output.insert(row, Weight::from_u64(1, budget)?);
    }
    Ok(output)
}

// A joined SUM consumes complete source bags directly: intermediate join row
// multiplicity may exceed i64 even when the final aggregate is representable.
fn evaluate_join_sum(
    plan: &Plan,
    input: &Plan,
    groups: &[FieldId],
    argument: Option<&Expr>,
    sources: &Sources,
    budget: &mut Budget,
    depth: usize,
) -> Result<WideJoinSum, EvaluationError> {
    let field = match plan.node() {
        Node::SumDecimal { field, .. } | Node::AvgDecimal { field, .. } => Some(*field),
        _ => match argument {
            Some(Expr::Column(field)) => Some(*field),
            _ => None,
        },
    };
    const _: () = assert!(usize::BITS <= 64);
    if depth >= 128 {
        return Err(EvaluationError::WorkLimit);
    }
    budget.work(1)?;
    let (join, predicate) = match input.node() {
        Node::Filter { input, predicate } => (input.as_ref(), Some(predicate)),
        Node::InnerJoin { .. } => (input, None),
        _ => return Err(EvaluationError::UnsupportedPlan),
    };
    let Node::InnerJoin { left, right, keys } = join.node() else {
        return Err(EvaluationError::UnsupportedPlan);
    };
    let (first, second) = match left.node() {
        Node::UnionAll { left: a, right: b } if matches!(plan.node(), Node::SumDecimal { .. }) => {
            (a.as_ref(), Some(b.as_ref()))
        }
        _ => (left.as_ref(), None),
    };
    // Validate distinct physical inputs before any fallible role evaluation.
    // Separate branches preserve each source weight without narrowing UNION.
    if second.is_some() {
        let mut seen = [None; 3];
        let mut seen_len = 0;
        for role in [Some(first), second, Some(right.as_ref())]
            .into_iter()
            .flatten()
        {
            let source = linear_source(role, budget)?.ok_or(EvaluationError::UnsupportedPlan)?;
            let Node::Source(id) = source.node() else {
                return Err(EvaluationError::UnsupportedPlan);
            };
            budget.work(seen_len + 1)?;
            if !seen[..seen_len].contains(&Some(*id)) {
                drop(evaluate_node(source, sources, budget, depth + 1)?);
                seen[seen_len] = Some(*id);
                seen_len += 1;
            }
        }
    } else if matches!(plan.node(), Node::SumDecimal { .. })
        && (predicate.is_some() || !simple_sum_source(left) || !simple_sum_source(right))
    {
        let left_source = linear_source(left, budget)?.ok_or(EvaluationError::UnsupportedPlan)?;
        let right_source = linear_source(right, budget)?.ok_or(EvaluationError::UnsupportedPlan)?;
        drop(evaluate_node(left_source, sources, budget, depth + 1)?);
        drop(evaluate_node(right_source, sources, budget, depth + 1)?);
    }
    let left_rows = evaluate_node(first, sources, budget, depth + 1)?;
    let second_rows = match second {
        Some(role) => Some(evaluate_node(role, sources, budget, depth + 1)?),
        None => None,
    };
    let right_rows = evaluate_node(right, sources, budget, depth + 1)?;
    let mut grouped: BTreeMap<Row, (WideInteger, bool)> = BTreeMap::new();
    let mut supports: BTreeMap<Row, NumericInteger> = BTreeMap::new();
    let is_avg = matches!(plan.node(), Node::AvgDecimal { .. });
    if groups.is_empty() {
        let mut values = budget.values(1)?;
        values.push(Value::Null);
        let key = Row::new(&plan.schema, values).expect("validated sum schema");
        let bytes = budget.row_bytes(&key)?;
        budget.entry(grouped.len(), bytes, &key)?;
        budget.bytes(16 * std::mem::size_of::<(WideInteger, bool)>())?;
        grouped.insert(key, (WideInteger::ZERO, false));
    }
    budget.work(
        input
            .schema
            .fields()
            .len()
            .checked_add(1)
            .ok_or(EvaluationError::WorkLimit)?,
    )?;
    let field_index = field.map(|field| {
        input
            .schema
            .fields()
            .iter()
            .position(|f| f.id == field)
            .expect("validated sum field")
    });
    let scale = match field_index.map(|i| input.schema.fields()[i].data_type) {
        None | Some(LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt) => 0,
        Some(LogicalType::Decimal(ty)) => ty.scale(),
        _ => unreachable!("validated sum type"),
    };
    for left_rows in [Some(left_rows), second_rows].into_iter().flatten() {
        for (left_row, left_weight) in &left_rows {
            for (right_row, right_weight) in &right_rows {
                let left_bytes = budget.row_bytes(left_row)?;
                let right_bytes = budget.row_bytes(right_row)?;
                let pair_work = left_bytes
                    .checked_add(right_bytes)
                    .and_then(|n| n.checked_add(left.schema.fields().len()))
                    .and_then(|n| n.checked_add(right.schema.fields().len()))
                    .and_then(|n| n.checked_mul(keys.len().checked_add(1)?))
                    .and_then(|n| n.checked_add(1))
                    .ok_or(EvaluationError::WorkLimit)?;
                budget.work(pair_work)?;
                let matches = keys.iter().all(|(left_id, right_id)| {
                    let li = left
                        .schema
                        .fields()
                        .iter()
                        .position(|f| f.id == *left_id)
                        .expect("validated join field");
                    let ri = right
                        .schema
                        .fields()
                        .iter()
                        .position(|f| f.id == *right_id)
                        .expect("validated join field");
                    let a = &left_row.values()[li];
                    let b = &right_row.values()[ri];
                    *a != Value::Null && *b != Value::Null && a == b
                });
                if !matches {
                    continue;
                }
                if let Some(predicate) = predicate {
                    let count = left_row
                        .values()
                        .len()
                        .checked_add(right_row.values().len())
                        .ok_or(EvaluationError::ByteLimit)?;
                    let mut values = budget.values(count)?;
                    for value in left_row.values().iter().chain(right_row.values()) {
                        values.push(budget.clone_value(value)?);
                    }
                    budget.work(count)?;
                    let row = Row::new(join.schema(), values).expect("validated joined schema");
                    if expression(predicate, join.schema(), &row, budget, 0)?
                        != Value::Boolean(true)
                    {
                        continue;
                    }
                }
                let joined_value = |index: usize| {
                    if index < left_row.values().len() {
                        &left_row.values()[index]
                    } else {
                        &right_row.values()[index - left_row.values().len()]
                    }
                };
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(1)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for id in groups {
                    budget.work(input.schema.fields().len())?;
                    let i = input
                        .schema
                        .fields()
                        .iter()
                        .position(|f| f.id == *id)
                        .expect("validated group field");
                    values.push(budget.clone_value(joined_value(i))?);
                }
                values.push(Value::Null);
                let key = Row::new(&plan.schema, values).expect("validated sum group");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(grouped.len(), bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<(WideInteger, bool)>())?;
                let evaluated;
                let value = if let Some(index) = field_index {
                    joined_value(index)
                } else {
                    let count = left_row
                        .values()
                        .len()
                        .checked_add(right_row.values().len())
                        .ok_or(EvaluationError::ByteLimit)?;
                    let mut values = budget.values(count)?;
                    for value in left_row.values().iter().chain(right_row.values()) {
                        values.push(budget.clone_value(value)?);
                    }
                    budget.work(count)?;
                    let row = Row::new(join.schema(), values).expect("validated joined schema");
                    evaluated = expression(
                        argument.expect("validated sum expression"),
                        join.schema(),
                        &row,
                        budget,
                        0,
                    )?;
                    &evaluated
                };
                let support_key = if is_avg && *value != Value::Null {
                    Some(budget.clone_row(&key)?)
                } else {
                    None
                };
                let state = grouped.entry(key).or_insert((WideInteger::ZERO, false));
                let coefficient = match value {
                    Value::Null => continue,
                    Value::SmallInt(v) => i128::from(*v),
                    Value::Integer(v) => i128::from(*v),
                    Value::BigInt(v) => i128::from(*v),
                    Value::Decimal(v) => v.coefficient(),
                    _ => unreachable!("validated sum argument"),
                };
                // Fixed-width multiplication and signed sum; AVG support is charged below.
                budget.work(2048)?;
                let weight = i128::from(left_weight.to_i64().expect("direct source weight"))
                    .checked_mul(i128::from(
                        right_weight.to_i64().expect("direct source weight"),
                    ))
                    .ok_or(EvaluationError::Overflow)?;
                let term = WideInteger::from_i128(coefficient)
                    .checked_mul_i128(weight)
                    .ok_or(EvaluationError::Overflow)?;
                state.0 = state.0.checked_add(term).ok_or(EvaluationError::Overflow)?;
                state.1 = true;
                if let Some(key) = support_key {
                    let bytes = budget.row_bytes(&key)?;
                    budget.entry(supports.len(), bytes, &key)?;
                    budget.bytes(16 * std::mem::size_of::<NumericInteger>())?;
                    budget.work(64)?;
                    let count = supports.entry(key).or_insert(NumericInteger::ZERO);
                    *count = count
                        .checked_add(NumericInteger::from(weight))
                        .ok_or(EvaluationError::Overflow)?;
                }
            }
        }
    }
    Ok((grouped, supports, scale))
}

/// Evaluate direct BIGINT/DECIMAL AVG, direct ordered AVG slots, and admitted
/// column-only projections without losing distinct NUMERIC display scales.
pub fn evaluate_avg_representations(
    plan: &Plan,
    sources: &Sources,
    limits: ReferenceLimits,
) -> Result<BTreeMap<RepresentationRow, i64>, EvaluationError> {
    evaluate_representations_inner(plan, sources, limits, false)
}

/// Evaluate source, filter, column-only projection and direct BIGINT/DECIMAL AVG plans
/// without discarding distinct NUMERIC representations.
pub fn evaluate_representations(
    plan: &Plan,
    sources: &Sources,
    limits: ReferenceLimits,
) -> Result<BTreeMap<RepresentationRow, i64>, EvaluationError> {
    evaluate_representations_inner(plan, sources, limits, true)
}

fn evaluate_representations_inner(
    plan: &Plan,
    sources: &Sources,
    limits: ReferenceLimits,
    allow_sources: bool,
) -> Result<BTreeMap<RepresentationRow, i64>, EvaluationError> {
    fn eval(
        plan: &Plan,
        sources: &Sources,
        budget: &mut Budget,
        depth: usize,
        allow_sources: bool,
    ) -> Result<BTreeMap<RepresentationRow, i64>, EvaluationError> {
        if depth >= 128 {
            return Err(EvaluationError::WorkLimit);
        }
        budget.work(1)?;
        match plan.node() {
            Node::Source(id) if allow_sources => {
                let rows = sources.get(id).ok_or(EvaluationError::MissingSource(*id))?;
                for (row, count) in rows {
                    budget.work(
                        plan.schema
                            .fields()
                            .len()
                            .checked_add(1)
                            .ok_or(EvaluationError::WorkLimit)?,
                    )?;
                    row.validate(&plan.schema)
                        .map_err(EvaluationError::InvalidRow)?;
                    if *count < 0 {
                        return Err(EvaluationError::InvalidMultiplicity);
                    }
                }
                let mut wide = BTreeMap::new();
                for (row, count) in rows {
                    if *count == 0 {
                        continue;
                    }
                    let copy = budget.clone_row(row)?;
                    add_representation(&mut wide, copy, i128::from(*count), budget)?;
                }
                finish_representations(wide, budget)
            }
            Node::Filter { input, predicate } if allow_sources => {
                let rows = eval(input, sources, budget, depth + 1, allow_sources)?;
                let mut output = BTreeMap::new();
                for (row, count) in rows {
                    if expression(predicate, &plan.schema, &row.0, budget, 0)?
                        == Value::Boolean(true)
                    {
                        let bytes = budget.row_bytes(&row.0)?;
                        representation_entry(budget, output.len(), bytes, &row.0)?;
                        output.insert(row, count);
                    }
                }
                Ok(output)
            }
            Node::AvgBigInt { .. } | Node::AvgDecimal { .. } => {
                // The aggregate output still includes its group keys here, so
                // scale-distinct values have not been collapsed by projection.
                let rows = evaluate_node_boundary(plan, sources, budget, depth + 1, true)?;
                let mut output = BTreeMap::new();
                for (row, count) in rows {
                    let bytes = budget.row_bytes(&row)?;
                    representation_entry(budget, output.len(), bytes, &row)?;
                    output.insert(
                        RepresentationRow(row),
                        count.to_i64().expect("aggregate row weight"),
                    );
                }
                Ok(output)
            }
            Node::OrderedAggregates { has_avg: true, .. } => {
                let rows = evaluate_node_boundary(plan, sources, budget, depth + 1, true)?;
                let mut output = BTreeMap::new();
                for (row, count) in rows {
                    let bytes = budget.row_bytes(&row)?;
                    representation_entry(budget, output.len(), bytes, &row)?;
                    output.insert(
                        RepresentationRow(row),
                        count.to_i64().expect("aggregate row weight"),
                    );
                }
                Ok(output)
            }
            Node::Project { input, expressions } => {
                budget.work(expressions.len())?;
                if expressions
                    .iter()
                    .any(|p| !matches!(p.expr, Expr::Column(_)))
                {
                    return Err(EvaluationError::UnsupportedRepresentationPlan);
                }
                let rows = eval(input, sources, budget, depth + 1, allow_sources)?;
                let mut wide: BTreeMap<RepresentationRow, i128> = BTreeMap::new();
                for (row, count) in rows {
                    let mut values = budget.values(expressions.len())?;
                    for projection in expressions {
                        values.push(expression(
                            &projection.expr,
                            &input.schema,
                            &row.0,
                            budget,
                            0,
                        )?);
                    }
                    let row = Row::new(&plan.schema, values).expect("validated projection");
                    add_representation(&mut wide, row, i128::from(count), budget)?;
                }
                finish_representations(wide, budget)
            }
            _ => Err(EvaluationError::UnsupportedRepresentationPlan),
        }
    }
    eval(
        plan,
        sources,
        &mut Budget { remaining: limits },
        0,
        allow_sources,
    )
}

fn linear_source<'a>(
    mut plan: &'a Plan,
    budget: &mut Budget,
) -> Result<Option<&'a Plan>, EvaluationError> {
    for _ in 0..128 {
        budget.work(1)?;
        match plan.node() {
            Node::Source(_) => return Ok(Some(plan)),
            Node::Filter { input, .. } | Node::Project { input, .. } => plan = input,
            _ => return Ok(None),
        }
    }
    Err(EvaluationError::WorkLimit)
}

fn evaluate_node(
    plan: &Plan,
    sources: &Sources,
    budget: &mut Budget,
    depth: usize,
) -> Result<SnapshotBag, EvaluationError> {
    evaluate_node_boundary(plan, sources, budget, depth, false)
}

fn evaluate_node_boundary(
    plan: &Plan,
    sources: &Sources,
    budget: &mut Budget,
    depth: usize,
    representation_boundary: bool,
) -> Result<SnapshotBag, EvaluationError> {
    if depth >= 128 {
        return Err(EvaluationError::WorkLimit);
    }
    budget.work(1)?;
    // A Bag compares NUMERIC by value, so an outer operation can collapse
    // equal AVG values whose display scales differ.
    if depth != 0
        && !representation_boundary
        && (matches!(plan.node, Node::AvgDecimal { .. })
            || matches!(plan.node(), Node::OrderedAggregates { has_avg: true, .. }))
    {
        return Err(EvaluationError::UnsupportedPlan);
    }
    match &plan.node {
        Node::OrderedAggregates {
            input,
            groups,
            slots,
            ..
        } => {
            let immediate_join = matches!(input.node(), Node::InnerJoin { .. })
                || matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. }));
            let staged_join = if immediate_join
                || matches!(input.node(), Node::Source(_))
                || matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_)))
            {
                false
            } else {
                let mut joined = input.as_ref();
                for _ in 0..128 {
                    budget.work(1)?;
                    match joined.node() {
                        Node::Filter { input, .. } | Node::Project { input, .. } => joined = input,
                        _ => break,
                    }
                }
                matches!(joined.node(), Node::InnerJoin { .. })
            };
            if immediate_join || staged_join {
                return evaluate_joined_ordered(
                    plan,
                    input,
                    groups,
                    slots,
                    sources,
                    budget,
                    depth + 1,
                );
            }
            // Snapshot reference enumerates physical rows independently of the
            // incremental prepared-group kernel.
            let rows = evaluate_node(input, sources, budget, depth + 1)?;
            type State = ([i128; 3], [NumericInteger; 3], Vec<(i128, NumericInteger)>);
            let extra_len = slots.len().saturating_sub(3);
            let mut grouped: BTreeMap<Row, State> = BTreeMap::new();
            if groups.is_empty() {
                budget.work(
                    slots
                        .len()
                        .checked_mul(2)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                let mut values = budget.values(slots.len())?;
                for slot in slots {
                    values.push(match slot {
                        AggregateSlot::CountStar { .. }
                        | AggregateSlot::Count { .. }
                        | AggregateSlot::CountExpr { .. } => Value::BigInt(0),
                        AggregateSlot::SumDecimal { .. }
                        | AggregateSlot::AvgDecimal { .. }
                        | AggregateSlot::AvgInteger { .. }
                        | AggregateSlot::SumInteger { .. } => Value::Null,
                    });
                }
                let key = Row::new(&plan.schema, values).expect("validated aggregate schema");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(0, bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<State>())?;
                let extra = reference_extra(budget, extra_len, (0i128, NumericInteger::ZERO))?;
                grouped.insert(key, ([0; 3], [NumericInteger::ZERO; 3], extra));
            }
            budget.work(rows.len())?;
            for (row, weight) in rows {
                let width = groups
                    .len()
                    .checked_add(slots.len())
                    .ok_or(EvaluationError::WorkLimit)?;
                budget.work(
                    width
                        .checked_mul(2)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                let weight = weight.to_i64().ok_or(EvaluationError::Overflow)?;
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(slots.len())
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for id in groups {
                    budget.work(input.schema.fields().len())?;
                    let i = input
                        .schema
                        .fields()
                        .iter()
                        .position(|f| f.id == *id)
                        .expect("validated group");
                    values.push(budget.clone_value(&row.values()[i])?);
                }
                for slot in slots {
                    values.push(match slot {
                        AggregateSlot::CountStar { .. }
                        | AggregateSlot::Count { .. }
                        | AggregateSlot::CountExpr { .. } => Value::BigInt(0),
                        AggregateSlot::SumDecimal { .. }
                        | AggregateSlot::AvgDecimal { .. }
                        | AggregateSlot::AvgInteger { .. }
                        | AggregateSlot::SumInteger { .. } => Value::Null,
                    });
                }
                let key = Row::new(&plan.schema, values).expect("validated aggregate key");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(grouped.len(), bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<State>())?;
                let state = match grouped.entry(key) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let extra =
                            reference_extra(budget, extra_len, (0i128, NumericInteger::ZERO))?;
                        entry.insert(([0; 3], [NumericInteger::ZERO; 3], extra))
                    }
                };
                budget.work(slots.len())?;
                for (i, slot) in slots.iter().enumerate() {
                    if matches!(slot, AggregateSlot::CountStar { .. }) {
                        budget.work(1)?;
                        let count = if i < 3 {
                            &mut state.0[i]
                        } else {
                            &mut state.2[i - 3].0
                        };
                        *count = count
                            .checked_add(i128::from(weight))
                            .ok_or(EvaluationError::Overflow)?;
                        continue;
                    }
                    let evaluated;
                    let value = if let AggregateSlot::CountExpr { expr, .. } = slot {
                        evaluated = expression(expr, input.schema(), &row, budget, 0)?;
                        &evaluated
                    } else {
                        let field = match slot {
                            AggregateSlot::Count { field, .. }
                            | AggregateSlot::SumInteger { field, .. }
                            | AggregateSlot::SumDecimal { field, .. }
                            | AggregateSlot::AvgDecimal { field, .. }
                            | AggregateSlot::AvgInteger { field, .. } => field,
                            _ => unreachable!(),
                        };
                        budget.work(
                            input
                                .schema
                                .fields()
                                .len()
                                .checked_add(256)
                                .ok_or(EvaluationError::WorkLimit)?,
                        )?;
                        let index = input
                            .schema
                            .fields()
                            .iter()
                            .position(|f| f.id == *field)
                            .expect("validated slot");
                        &row.values()[index]
                    };

                    if *value == Value::Null {
                        continue;
                    }
                    let count = if i < 3 {
                        &mut state.0[i]
                    } else {
                        &mut state.2[i - 3].0
                    };
                    *count = count
                        .checked_add(i128::from(weight))
                        .ok_or(EvaluationError::Overflow)?;
                    if matches!(
                        slot,
                        AggregateSlot::SumDecimal { .. }
                            | AggregateSlot::AvgDecimal { .. }
                            | AggregateSlot::AvgInteger { .. }
                            | AggregateSlot::SumInteger { .. }
                    ) {
                        let coefficient = match value {
                            Value::Decimal(v) => v.coefficient(),
                            Value::SmallInt(v) => i128::from(*v),
                            Value::Integer(v) => i128::from(*v),
                            Value::BigInt(v) => i128::from(*v),
                            _ => unreachable!("validated sum slot"),
                        };
                        let term = NumericInteger::from(coefficient)
                            .checked_mul(NumericInteger::from(weight))
                            .ok_or(EvaluationError::Overflow)?;
                        let sum = if i < 3 {
                            &mut state.1[i]
                        } else {
                            &mut state.2[i - 3].1
                        };
                        *sum = sum.checked_add(term).ok_or(EvaluationError::Overflow)?;
                    }
                }
            }
            let mut output = BTreeMap::new();
            budget.work(grouped.len())?;
            for (key, (counts, sums, extra)) in grouped {
                let width = groups
                    .len()
                    .checked_add(slots.len())
                    .ok_or(EvaluationError::WorkLimit)?;
                budget.work(
                    width
                        .checked_mul(2)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(slots.len())
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for value in &key.values()[..groups.len()] {
                    values.push(budget.clone_value(value)?);
                }
                for (i, slot) in slots.iter().enumerate() {
                    values.push(match slot {
                        AggregateSlot::CountStar { .. }
                        | AggregateSlot::Count { .. }
                        | AggregateSlot::CountExpr { .. } => Value::BigInt(
                            i64::try_from(if i < 3 { counts[i] } else { extra[i - 3].0 })
                                .map_err(|_| EvaluationError::Overflow)?,
                        ),
                        AggregateSlot::AvgInteger { .. } => {
                            let count = if i < 3 { counts[i] } else { extra[i - 3].0 };
                            if count == 0 {
                                Value::Null
                            } else {
                                budget.work(8192)?;
                                Value::Numeric(avg_bigint_value(
                                    if i < 3 { sums[i] } else { extra[i - 3].1 },
                                    count,
                                )?)
                            }
                        }
                        AggregateSlot::SumInteger { field, .. } => {
                            if (if i < 3 { counts[i] } else { extra[i - 3].0 }) == 0 {
                                Value::Null
                            } else {
                                budget.work(
                                    input
                                        .schema
                                        .fields()
                                        .len()
                                        .checked_add(96)
                                        .ok_or(EvaluationError::WorkLimit)?,
                                )?;
                                let ty = input
                                    .schema
                                    .fields()
                                    .iter()
                                    .find(|f| f.id == *field)
                                    .expect("validated field")
                                    .data_type;
                                let sum = if i < 3 { sums[i] } else { extra[i - 3].1 };
                                if matches!(ty, LogicalType::SmallInt | LogicalType::Integer) {
                                    Value::BigInt(
                                        sum.to_i128()
                                            .and_then(|v| i64::try_from(v).ok())
                                            .ok_or(EvaluationError::Overflow)?,
                                    )
                                } else {
                                    Value::Numeric(
                                        ScaledNumeric::new(sum, 0).expect("valid integer scale"),
                                    )
                                }
                            }
                        }
                        AggregateSlot::SumDecimal { field, .. }
                        | AggregateSlot::AvgDecimal { field, .. } => {
                            if (if i < 3 { counts[i] } else { extra[i - 3].0 }) == 0 {
                                Value::Null
                            } else {
                                budget.work(input.schema.fields().len())?;
                                let index = input
                                    .schema
                                    .fields()
                                    .iter()
                                    .position(|f| f.id == *field)
                                    .expect("validated slot");
                                let LogicalType::Decimal(ty) =
                                    input.schema.fields()[index].data_type
                                else {
                                    unreachable!()
                                };
                                if matches!(slot, AggregateSlot::AvgDecimal { .. }) {
                                    Value::Numeric(avg_decimal_value(
                                        if i < 3 { sums[i] } else { extra[i - 3].1 },
                                        if i < 3 { counts[i] } else { extra[i - 3].0 },
                                        ty.scale(),
                                        budget,
                                    )?)
                                } else {
                                    Value::Numeric(
                                        ScaledNumeric::new(
                                            if i < 3 { sums[i] } else { extra[i - 3].1 },
                                            ty.scale(),
                                        )
                                        .expect("validated decimal scale"),
                                    )
                                }
                            }
                        }
                    });
                }
                let row = Row::new(&plan.schema, values).expect("validated aggregate output");
                let bytes = budget.row_bytes(&row)?;
                budget.snapshot_entry(output.len(), bytes, &row)?;
                output.insert(row, Weight::from_u64(1, budget)?);
            }
            Ok(output)
        }
        Node::Source(id) => {
            let rows = sources.get(id).ok_or(EvaluationError::MissingSource(*id))?;
            for (row, count) in rows {
                budget.work(
                    plan.schema
                        .fields()
                        .len()
                        .checked_add(1)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                row.validate(&plan.schema)
                    .map_err(EvaluationError::InvalidRow)?;
                if *count < 0 {
                    return Err(EvaluationError::InvalidMultiplicity);
                }
            }
            let mut wide = BTreeMap::new();
            for (row, count) in rows {
                if *count != 0 {
                    let copy = budget.clone_row(row)?;
                    let weight = Weight::from_u64(*count as u64, budget)?;
                    add_weight(&mut wide, copy, weight, budget, true)?;
                }
            }
            budget.work(wide.len())?;
            for weight in wide.values() {
                if weight.to_i64().is_none() {
                    return Err(EvaluationError::Overflow);
                }
            }
            Ok(wide)
        }
        Node::Filter { input, predicate } => {
            let input = evaluate_node(input, sources, budget, depth + 1)?;
            let mut output = BTreeMap::new();
            for (row, count) in input {
                if expression(predicate, &plan.schema, &row, budget, 0)? == Value::Boolean(true) {
                    let row_bytes = budget.row_bytes(&row)?;
                    budget.snapshot_entry(output.len(), row_bytes, &row)?;
                    output.insert(row, count);
                }
            }
            Ok(output)
        }
        Node::Project { input, expressions } => {
            let rows = evaluate_node(input, sources, budget, depth + 1)?;
            let mut wide = BTreeMap::new();
            for (row, count) in rows {
                let mut values = budget.values(expressions.len())?;
                for projection in expressions {
                    values.push(expression(
                        &projection.expr,
                        &input.schema,
                        &row,
                        budget,
                        0,
                    )?);
                }
                let row = Row::new(&plan.schema, values)
                    .expect("validated projection must match its schema");
                add_weight(&mut wide, row, count, budget, true)?;
            }
            Ok(wide)
        }
        Node::UnionAll { left, right } => {
            // For the admitted linear UNION, validate all physical snapshots
            // before evaluating either role's fallible expressions.
            if let (Some(l), Some(r)) =
                (linear_source(left, budget)?, linear_source(right, budget)?)
            {
                let _ = evaluate_node(l, sources, budget, depth + 1)?;
                if l.node() != r.node() {
                    let _ = evaluate_node(r, sources, budget, depth + 1)?;
                }
            }
            let left_rows = evaluate_node(left, sources, budget, depth + 1)?;
            let right_rows = evaluate_node(right, sources, budget, depth + 1)?;
            let mut output = BTreeMap::new();
            for (row, count) in left_rows.into_iter().chain(right_rows) {
                add_weight(&mut output, row, count, budget, false)?;
            }
            Ok(output)
        }
        Node::Count {
            input,
            groups,
            expr,
        } => {
            let rows = evaluate_node(input, sources, budget, depth + 1)?;
            let mut grouped = BTreeMap::new();
            if groups.is_empty() {
                let mut values = budget.values(1)?;
                values.push(Value::BigInt(0));
                let key = Row::new(&plan.schema, values).expect("validated count schema");
                let zero = Weight::zero();
                add_weight(&mut grouped, key, zero, budget, false)?;
            }
            for (row, count) in rows {
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(1)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for id in groups {
                    budget.work(input.schema.fields().len())?;
                    let index = input
                        .schema
                        .fields()
                        .iter()
                        .position(|field| field.id == *id)
                        .expect("validated group field");
                    values.push(budget.clone_value(&row.values()[index])?);
                }
                values.push(Value::BigInt(0));
                let key = Row::new(&plan.schema, values).expect("validated count group");
                let contribution = match expr {
                    Some(expr)
                        if expression(expr, &input.schema, &row, budget, 0)? == Value::Null =>
                    {
                        Weight::zero()
                    }
                    _ => count,
                };
                add_weight(&mut grouped, key, contribution, budget, false)?;
            }
            let mut output = BTreeMap::new();
            budget.work(grouped.len())?;
            for (key, count) in grouped {
                let count = count.to_i64().ok_or(EvaluationError::Overflow)?;
                let mut values = budget.values(key.values().len())?;
                for value in &key.values()[..groups.len()] {
                    values.push(budget.clone_value(value)?);
                }
                values.push(Value::BigInt(count));
                let row = Row::new(&plan.schema, values).expect("validated count result");
                let bytes = budget.row_bytes(&row)?;
                budget.snapshot_entry(output.len(), bytes, &row)?;
                output.insert(row, Weight::from_u64(1, budget)?);
            }
            Ok(output)
        }
        Node::CountSumDecimal {
            input,
            groups,
            field,
        } => {
            // A successful COUNT(*) bounds every group's nonnegative support by
            // i64::MAX, so its DECIMAL coefficient sum is strictly below 2^190.
            // Join evaluation validates both sources before multiplying rows.
            let rows = evaluate_node(input, sources, budget, depth + 1)?;
            budget.work(input.schema.fields().len())?;
            let index = input
                .schema
                .fields()
                .iter()
                .position(|f| f.id == *field)
                .expect("validated decimal field");
            let LogicalType::Decimal(ty) = input.schema.fields()[index].data_type else {
                unreachable!("validated decimal type")
            };
            let mut grouped: BTreeMap<Row, (i64, NumericInteger, bool)> = BTreeMap::new();
            if groups.is_empty() {
                let mut values = budget.values(2)?;
                values.push(Value::BigInt(0));
                values.push(Value::Null);
                let key = Row::new(&plan.schema, values).expect("validated aggregate schema");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(0, bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<(i64, NumericInteger, bool)>())?;
                grouped.insert(key, (0, NumericInteger::ZERO, false));
            }
            budget.work(rows.len())?;
            for (row, weight) in rows {
                let weight = weight.to_i64().ok_or(EvaluationError::Overflow)?;
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(2)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for id in groups {
                    budget.work(input.schema.fields().len())?;
                    let i = input
                        .schema
                        .fields()
                        .iter()
                        .position(|f| f.id == *id)
                        .expect("validated group field");
                    values.push(budget.clone_value(&row.values()[i])?);
                }
                values.push(Value::BigInt(0));
                values.push(Value::Null);
                let key = Row::new(&plan.schema, values).expect("validated aggregate schema");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(grouped.len(), bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<(i64, NumericInteger, bool)>())?;
                let group = grouped
                    .entry(key)
                    .or_insert((0, NumericInteger::ZERO, false));
                group.0 = group
                    .0
                    .checked_add(weight)
                    .ok_or(EvaluationError::Overflow)?;
                if let Value::Decimal(value) = row.values()[index] {
                    let term = NumericInteger::from(value.coefficient())
                        .checked_mul(NumericInteger::from(weight))
                        .ok_or(EvaluationError::Overflow)?;
                    group.1 = group.1.checked_add(term).ok_or(EvaluationError::Overflow)?;
                    group.2 = true;
                }
            }
            let mut output = BTreeMap::new();
            for (key, (count, sum, nonnull)) in grouped {
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(2)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for value in &key.values()[..groups.len()] {
                    values.push(budget.clone_value(value)?);
                }
                values.push(Value::BigInt(count));
                values.push(if nonnull {
                    Value::Numeric(
                        ScaledNumeric::new(sum, ty.scale()).expect("validated decimal scale"),
                    )
                } else {
                    Value::Null
                });
                let row = Row::new(&plan.schema, values).expect("validated aggregate output");
                let bytes = budget.row_bytes(&row)?;
                budget.snapshot_entry(output.len(), bytes, &row)?;
                output.insert(row, Weight::from_u64(1, budget)?);
            }
            Ok(output)
        }
        Node::SumBigInt { .. }
        | Node::SumDecimal { .. }
        | Node::AvgBigInt { .. }
        | Node::AvgDecimal { .. } => {
            let (input, groups, field, expr) = match plan.node() {
                Node::SumBigInt {
                    input,
                    groups,
                    expr,
                }
                | Node::AvgBigInt {
                    input,
                    groups,
                    expr,
                } => (input, groups, None, Some(expr)),
                Node::SumDecimal {
                    input,
                    groups,
                    field,
                }
                | Node::AvgDecimal {
                    input,
                    groups,
                    field,
                } => (input, groups, Some(*field), None),
                _ => unreachable!(),
            };
            let field = match (field, expr) {
                (Some(field), _) => Some(field),
                (None, Some(Expr::Column(field))) => Some(*field),
                _ => None,
            };
            if matches!(
                plan.node(),
                Node::SumBigInt { .. } | Node::SumDecimal { .. } | Node::AvgDecimal { .. }
            ) && (matches!(input.node(), Node::InnerJoin { .. })
                || (matches!(plan.node(), Node::SumDecimal { .. })
                    && matches!(input.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. }))))
            {
                let (groups_out, supports, scale) =
                    evaluate_join_sum(plan, input, groups, expr, sources, budget, depth + 1)?;
                let mut output = BTreeMap::new();
                for (key, (sum, seen)) in groups_out {
                    let mut values = budget.values(key.values().len())?;
                    for value in &key.values()[..groups.len()] {
                        values.push(budget.clone_value(value)?);
                    }
                    values.push(if seen {
                        if matches!(plan.node(), Node::AvgDecimal { .. }) {
                            let bytes = budget.row_bytes(&key)?;
                            budget.entry(supports.len(), bytes, &key)?;
                            let count = supports
                                .get(&key)
                                .copied()
                                .ok_or(EvaluationError::InvalidMultiplicity)?;
                            Value::Numeric(avg_join_decimal_value(sum, count, scale, budget)?)
                        } else if plan
                            .schema
                            .fields()
                            .last()
                            .expect("aggregate field")
                            .data_type
                            == LogicalType::BigInt
                        {
                            budget.work(96)?;
                            Value::BigInt(
                                sum.to_i256()
                                    .and_then(|n| n.to_i128())
                                    .and_then(|n| i64::try_from(n).ok())
                                    .ok_or(EvaluationError::Overflow)?,
                            )
                        } else {
                            Value::Numeric(materialize_wide_sum(sum, scale, budget)?)
                        }
                    } else {
                        Value::Null
                    });
                    let row = Row::new(&plan.schema, values).expect("validated sum result");
                    let bytes = budget.row_bytes(&row)?;
                    budget.snapshot_entry(output.len(), bytes, &row)?;
                    output.insert(row, Weight::from_u64(1, budget)?);
                }
                return Ok(output);
            }
            // With at most U distinct rows, each multiplicity <= i64::MAX,
            // every prefix has magnitude <= U * i64::MAX * (10^38-1)
            // < 2^254 on <=64-bit targets, even before cancellation.
            const _: () = assert!(usize::BITS <= 64);
            let rows = evaluate_node(input, sources, budget, depth + 1)?;
            let mut grouped: BTreeMap<Row, (NumericInteger, i128)> = BTreeMap::new();
            if groups.is_empty() {
                let mut values = budget.values(1)?;
                values.push(Value::Null);
                let key = Row::new(&plan.schema, values).expect("validated sum schema");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(grouped.len(), bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<(NumericInteger, i128)>())?;
                grouped.insert(key, (NumericInteger::ZERO, 0));
            }
            budget.work(input.schema.fields().len())?;
            let index = field.map(|field| {
                input
                    .schema
                    .fields()
                    .iter()
                    .position(|f| f.id == field)
                    .expect("validated sum field")
            });
            let scale = match index.map(|index| input.schema.fields()[index].data_type) {
                None | Some(LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt) => {
                    0
                }
                Some(LogicalType::Decimal(ty)) => ty.scale(),
                _ => unreachable!("validated sum type"),
            };
            budget.work(rows.len())?;
            for (row, count) in rows {
                // These aggregate constructors admit only direct sources here;
                // source validation has already checked each row's support.
                let count = count.to_i64().expect("validated direct-source weight");
                let mut values = budget.values(
                    groups
                        .len()
                        .checked_add(1)
                        .ok_or(EvaluationError::WorkLimit)?,
                )?;
                for id in groups {
                    budget.work(input.schema.fields().len())?;
                    let i = input
                        .schema
                        .fields()
                        .iter()
                        .position(|f| f.id == *id)
                        .expect("validated group field");
                    values.push(budget.clone_value(&row.values()[i])?);
                }
                values.push(Value::Null);
                let key = Row::new(&plan.schema, values).expect("validated sum group");
                let bytes = budget.row_bytes(&key)?;
                budget.entry(grouped.len(), bytes, &key)?;
                budget.bytes(16 * std::mem::size_of::<(NumericInteger, i128)>())?;
                let state = grouped.entry(key).or_insert((NumericInteger::ZERO, 0));
                let evaluated = if index.is_none() {
                    Some(expression(
                        expr.expect("validated SUM expression"),
                        &input.schema,
                        &row,
                        budget,
                        0,
                    )?)
                } else {
                    None
                };
                let argument = match (index, evaluated.as_ref()) {
                    (Some(index), _) => &row.values()[index],
                    (None, Some(value)) => value,
                    _ => unreachable!(),
                };
                match *argument {
                    Value::Null => (),
                    Value::SmallInt(_) | Value::Integer(_) | Value::BigInt(_) => {
                        let coefficient = match *argument {
                            Value::SmallInt(value) => i64::from(value),
                            Value::Integer(value) => i64::from(value),
                            Value::BigInt(value) => value,
                            _ => unreachable!(),
                        };
                        let term = NumericInteger::from(coefficient)
                            .checked_mul(NumericInteger::from(count))
                            .ok_or(EvaluationError::Overflow)?;
                        state.0 = state.0.checked_add(term).ok_or(EvaluationError::Overflow)?;
                        state.1 = state
                            .1
                            .checked_add(i128::from(count))
                            .ok_or(EvaluationError::Overflow)?;
                    }
                    Value::Decimal(value) => {
                        let term = NumericInteger::from(value.coefficient())
                            .checked_mul(NumericInteger::from(count))
                            .ok_or(EvaluationError::Overflow)?;
                        state.0 = state.0.checked_add(term).ok_or(EvaluationError::Overflow)?;
                        state.1 = state
                            .1
                            .checked_add(i128::from(count))
                            .ok_or(EvaluationError::Overflow)?;
                    }
                    _ => unreachable!("validated sum argument"),
                }
            }
            let mut output = BTreeMap::new();
            for (key, (sum, count)) in grouped {
                let mut values = budget.values(key.values().len())?;
                for value in &key.values()[..groups.len()] {
                    values.push(budget.clone_value(value)?);
                }
                values.push(if count != 0 {
                    if matches!(plan.node, Node::AvgBigInt { .. }) {
                        // Fixed-width operations and base-10000 digit scans are
                        // charged before finalization, even for zero sums.
                        budget.work(4096)?;
                        Value::Numeric(avg_bigint_value(sum, count)?)
                    } else if matches!(plan.node, Node::AvgDecimal { .. }) {
                        Value::Numeric(avg_decimal_value(sum, count, scale, budget)?)
                    } else if plan
                        .schema
                        .fields()
                        .last()
                        .expect("aggregate field")
                        .data_type
                        == LogicalType::BigInt
                    {
                        Value::BigInt(
                            sum.to_i128()
                                .and_then(|n| i64::try_from(n).ok())
                                .ok_or(EvaluationError::Overflow)?,
                        )
                    } else {
                        Value::Numeric(ScaledNumeric::new(sum, scale).expect("validated scale"))
                    }
                } else {
                    Value::Null
                });
                let row = Row::new(&plan.schema, values).expect("validated sum result");
                let bytes = budget.row_bytes(&row)?;
                budget.snapshot_entry(output.len(), bytes, &row)?;
                output.insert(row, Weight::from_u64(1, budget)?);
            }
            Ok(output)
        }
        Node::InnerJoin { left, right, keys } => {
            let left_rows = evaluate_node(left, sources, budget, depth + 1)?;
            let right_rows = evaluate_node(right, sources, budget, depth + 1)?;
            let mut indexes = Vec::new();
            let index_bytes = keys
                .len()
                .checked_mul(std::mem::size_of::<(usize, usize)>())
                .ok_or(EvaluationError::ByteLimit)?;
            budget.bytes(index_bytes)?;
            budget.work(
                keys.len()
                    .checked_mul(
                        left.schema
                            .fields()
                            .len()
                            .checked_add(right.schema.fields().len())
                            .ok_or(EvaluationError::WorkLimit)?,
                    )
                    .ok_or(EvaluationError::WorkLimit)?,
            )?;
            indexes
                .try_reserve_exact(keys.len())
                .map_err(|_| EvaluationError::Allocation)?;
            budget.bytes(
                indexes
                    .capacity()
                    .saturating_sub(keys.len())
                    .checked_mul(std::mem::size_of::<(usize, usize)>())
                    .ok_or(EvaluationError::ByteLimit)?,
            )?;
            for (left_id, right_id) in keys {
                let left_index = left
                    .schema
                    .fields()
                    .iter()
                    .position(|field| field.id == *left_id)
                    .expect("validated left join field");
                let right_index = right
                    .schema
                    .fields()
                    .iter()
                    .position(|field| field.id == *right_id)
                    .expect("validated right join field");
                indexes.push((left_index, right_index));
            }
            let mut output = BTreeMap::new();
            for (left_row, left_count) in &left_rows {
                for (right_row, right_count) in &right_rows {
                    let left_bytes = budget.row_bytes(left_row)?;
                    let right_bytes = budget.row_bytes(right_row)?;
                    let pair_work = left_bytes
                        .checked_add(right_bytes)
                        .and_then(|n| n.checked_mul(keys.len().checked_add(1)?))
                        .and_then(|n| n.checked_add(1))
                        .ok_or(EvaluationError::WorkLimit)?;
                    budget.work(pair_work)?;
                    let matches = indexes.iter().all(|(l, r)| {
                        let a = &left_row.values()[*l];
                        let b = &right_row.values()[*r];
                        *a != Value::Null && *b != Value::Null && a == b
                    });
                    if !matches {
                        continue;
                    }
                    let count = left_count.mul(right_count, budget)?;
                    let count_values = left_row
                        .values()
                        .len()
                        .checked_add(right_row.values().len())
                        .ok_or(EvaluationError::ByteLimit)?;
                    let mut values = budget.values(count_values)?;
                    for value in left_row.values().iter().chain(right_row.values()) {
                        values.push(budget.clone_value(value)?);
                    }
                    let row = Row::new(&plan.schema, values)
                        .expect("validated join output must match its schema");
                    let row_bytes = budget.row_bytes(&row)?;
                    budget.snapshot_entry(output.len(), row_bytes, &row)?;
                    assert!(
                        output.insert(row, count).is_none(),
                        "distinct input pairs yield distinct concatenated rows"
                    );
                }
            }
            Ok(output)
        }
    }
}

#[cfg(test)]
mod avg_bound_tests {
    use super::*;
    #[test]
    fn decimal_wide_result_admits_its_backing_before_construction() {
        let bound = |bytes| Budget {
            remaining: ReferenceLimits {
                work: usize::MAX,
                rows: usize::MAX,
                bytes,
            },
        };
        assert_eq!(
            avg_decimal_value(NumericInteger::from(1), 3, -1000, &mut bound(16 * 1024)),
            Err(EvaluationError::ByteLimit)
        );
        let value = avg_decimal_value(
            NumericInteger::from(1),
            3,
            -1000,
            &mut bound(16 * 1024 + 4096),
        )
        .unwrap();
        assert!(value.wide_coefficient().is_some());
        assert_eq!(value.to_string(), "3".repeat(1000));
    }
    #[test]
    fn maximum_admitted_count_uses_scale_56_without_narrowing() {
        let count = (u64::MAX as u128) * (i64::MAX as u128);
        let count = i128::try_from(count).unwrap();
        let value = avg_bigint_value(NumericInteger::from(1), count).unwrap();
        assert_eq!(value.scale(), 56);
        assert_eq!(
            value.to_string(),
            "0.00000000000000000000000000000000000000587747175411143754"
        );
        let zero = avg_bigint_value(NumericInteger::ZERO, count).unwrap();
        assert_eq!(zero.scale(), 56);
        assert_eq!(zero.to_string(), format!("0.{}", "0".repeat(56)));
    }
}

#[cfg(test)]
mod owned_numeric_tests {
    use super::*;
    use rock_core::{Field, LogicalType};
    #[test]
    fn collision_probe_is_precharged_for_narrow_against_wide() {
        let mut limbs = vec![0; 10];
        limbs[9] = 1;
        let wide = Value::Numeric(ScaledNumeric::try_from_limbs(&limbs, false, 81).unwrap());
        let narrow = Value::Numeric(ScaledNumeric::new(NumericInteger::from(1), 0).unwrap());
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let wide = Row::new(&schema, vec![wide]).unwrap();
        let narrow = Row::new(&schema, vec![narrow]).unwrap();
        let mut limits = ReferenceLimits {
            work: 1_000_000,
            rows: 100,
            bytes: 1_000_000,
        };
        let mut unchecked = BTreeMap::from([(wide.clone(), 1)]);
        let mut baseline = Budget { remaining: limits };
        add(&mut unchecked, narrow.clone(), 1, &mut baseline).unwrap();
        limits.work -= baseline.remaining.work;
        let mut checked = BTreeMap::from([(wide, 1)]);
        assert_eq!(
            add_checked(&mut checked, narrow, 1, &mut Budget { remaining: limits }),
            Err(EvaluationError::WorkLimit)
        );
    }
    #[test]
    fn wide_value_and_row_clone_admit_backing_before_copy() {
        let mut limbs = vec![0; 112];
        limbs[0] = 1;
        limbs[111] = 1;
        let value = Value::Numeric(ScaledNumeric::try_from_limbs(&limbs, false, 999).unwrap());
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        }])
        .unwrap();
        let row = Row::new(&schema, vec![value.try_clone().unwrap()]).unwrap();
        let value_bytes = value.allocated_bytes().unwrap();
        let row_bytes = row.allocated_bytes().unwrap();
        let bound = |bytes| Budget {
            remaining: ReferenceLimits {
                work: usize::MAX,
                rows: usize::MAX,
                bytes,
            },
        };
        assert_eq!(
            bound(value_bytes - 1).clone_value(&value),
            Err(EvaluationError::ByteLimit)
        );
        assert_eq!(
            bound(row_bytes - 1).clone_row(&row),
            Err(EvaluationError::ByteLimit)
        );
        let mut sufficient = bound(value_bytes + row_bytes + 8192);
        assert_eq!(sufficient.clone_value(&value).unwrap(), value);
        assert_eq!(sufficient.clone_row(&row).unwrap(), row);
    }
}
