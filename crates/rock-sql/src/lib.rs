//! Explicit-schema SQL binding into the typed relational algebra.

use rock_algebra::{AggregateSlot, Expr, Node, Plan, PlanError, Projection};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, Value};
use sqlparser::ast::{
    BinaryOperator, CastKind, DataType, ExactNumberInfo, Expr as SqlExpr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator,
    ObjectNamePart, Query, Select, SelectFlavor, SelectItem, SetExpr, SetOperator, SetQuantifier,
    Statement, TableFactor, UnaryOperator, Value as SqlValue,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

#[derive(Debug, PartialEq, Eq)]
pub enum BindError {
    InvalidSql,
    ConstantOverflow,
    ResourceLimit,
    Unsupported,
    UnknownRelation,
    UnknownField(String),
    AmbiguousField(String),
    InvalidPlan(PlanError),
}

/// One of the fixed MS-130 or MS-140 application queries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplicationQuery {
    Left,
    NullableLeft,
    Distinct,
    Semi,
    Anti,
    Grouped,
    Scalar,
    RegionalSales,
    RegionalAvg,
    NotIn,
}

impl ApplicationQuery {
    pub const fn sql(self) -> &'static str {
        match self {
            Self::Left => {
                "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id;"
            }
            Self::NullableLeft => {
                "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON NULLIF(c.customer_id, 0) = NULLIF(o.customer_id, 0);"
            }
            Self::Distinct => "SELECT DISTINCT NULLIF(o.customer_id, 0) FROM orders o;",
            Self::Semi => {
                "SELECT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0));"
            }
            Self::Anti => {
                "SELECT c.region FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0));"
            }
            Self::Grouped => {
                "SELECT NULLIF(o.customer_id, 0), MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o GROUP BY NULLIF(o.customer_id, 0);"
            }
            Self::Scalar => {
                "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o;"
            }
            Self::RegionalSales => {
                "SELECT c.region, COUNT(*) AS order_count, SUM(o.amount) AS revenue\nFROM customers c JOIN orders o ON c.customer_id = o.customer_id\nGROUP BY c.region;\n"
            }
            Self::RegionalAvg => {
                "SELECT c.region, AVG(o.amount) FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region;"
            }
            Self::NotIn => {
                "SELECT c.region FROM customers c WHERE NULLIF(c.customer_id,0) NOT IN (SELECT NULLIF(o.customer_id,0) FROM orders o)"
            }
        }
    }

    pub const fn id(self) -> u8 {
        match self {
            Self::Left => 1,
            Self::NullableLeft => 2,
            Self::Distinct => 3,
            Self::Semi => 4,
            Self::Anti => 5,
            Self::Grouped => 6,
            Self::Scalar => 7,
            Self::RegionalSales => 8,
            Self::RegionalAvg => 9,
            Self::NotIn => 10,
        }
    }

    pub const fn from_id(id: u8) -> Option<Self> {
        match id {
            1 => Some(Self::Left),
            2 => Some(Self::NullableLeft),
            3 => Some(Self::Distinct),
            4 => Some(Self::Semi),
            5 => Some(Self::Anti),
            6 => Some(Self::Grouped),
            7 => Some(Self::Scalar),
            _ => None,
        }
    }

    pub const fn from_ms140_id(id: u8) -> Option<Self> {
        match id {
            8 => Some(Self::RegionalSales),
            9 => Some(Self::RegionalAvg),
            10 => Some(Self::NotIn),
            _ => Self::from_id(id),
        }
    }

    pub const fn output_types(self) -> &'static [&'static str] {
        match self {
            Self::Left | Self::NullableLeft => &["bigint", "text", "numeric"],
            Self::Distinct => &["bigint"],
            Self::Semi | Self::Anti | Self::NotIn => &["text"],
            Self::Grouped => &["bigint", "numeric", "numeric"],
            Self::Scalar => &["numeric", "numeric"],
            Self::RegionalSales => &["text", "bigint", "numeric"],
            Self::RegionalAvg => &["text", "numeric"],
        }
    }
}

const APPLICATION_QUERIES: [ApplicationQuery; 7] = [
    ApplicationQuery::Left,
    ApplicationQuery::NullableLeft,
    ApplicationQuery::Distinct,
    ApplicationQuery::Semi,
    ApplicationQuery::Anti,
    ApplicationQuery::Grouped,
    ApplicationQuery::Scalar,
];

const MS140_APPLICATION_QUERIES: [ApplicationQuery; 10] = [
    ApplicationQuery::Left,
    ApplicationQuery::NullableLeft,
    ApplicationQuery::Distinct,
    ApplicationQuery::Semi,
    ApplicationQuery::Anti,
    ApplicationQuery::Grouped,
    ApplicationQuery::Scalar,
    ApplicationQuery::RegionalSales,
    ApplicationQuery::RegionalAvg,
    ApplicationQuery::NotIn,
];

/// Admit only the seven fixed MS-130 SQL forms against the ordered W1-G catalog.
pub fn bind_application(
    sql: &str,
    relations: &[Relation<'_>],
) -> Result<ApplicationQuery, BindError> {
    bind_fixed_application(sql, relations, &APPLICATION_QUERIES)
}

/// Admit fixed MS-130 and MS-140 SQL forms against the ordered W1-G catalog.
pub fn bind_ms140_application(
    sql: &str,
    relations: &[Relation<'_>],
) -> Result<ApplicationQuery, BindError> {
    bind_fixed_application(sql, relations, &MS140_APPLICATION_QUERIES)
}

fn bind_fixed_application(
    sql: &str,
    relations: &[Relation<'_>],
    admitted: &[ApplicationQuery],
) -> Result<ApplicationQuery, BindError> {
    let tokens = query_tokens(sql)?;
    // sqlparser erases LIMIT ALL, including inside EXISTS, before AST comparison.
    if tokens
        .iter()
        .any(|t| matches!(&t.token, Token::Word(w) if w.keyword == Keyword::ALL))
    {
        return Err(BindError::Unsupported);
    }
    let body = parse_tokens(tokens)?;
    if !application_catalog_matches(relations) {
        return Err(BindError::Unsupported);
    }
    for query in admitted {
        if body == parse_query(query.sql())? {
            return Ok(*query);
        }
    }
    Err(BindError::Unsupported)
}

fn application_catalog_matches(relations: &[Relation<'_>]) -> bool {
    if relations.len() != 2
        || relations[0].name != "customers"
        || relations[1].name != "orders"
        || relations[0].id != RelationId(1)
        || relations[1].id != RelationId(2)
    {
        return false;
    }
    let [customer_id, region] = relations[0].schema.fields() else {
        return false;
    };
    if !application_field_matches(customer_id, 1, "customer_id", LogicalType::BigInt)
        || !application_field_matches(region, 2, "region", LogicalType::BinaryUtf8V1)
    {
        return false;
    }
    let [order_id, order_customer_id, amount] = relations[1].schema.fields() else {
        return false;
    };
    application_field_matches(order_id, 1, "order_id", LogicalType::BigInt)
        && application_field_matches(order_customer_id, 2, "customer_id", LogicalType::BigInt)
        && amount.id == FieldId(3)
        && amount.name == "amount"
        && matches!(amount.data_type, LogicalType::Decimal(decimal) if decimal.precision() == 18 && decimal.scale() == 2)
        && !amount.nullable
}

fn application_field_matches(field: &Field, id: u64, name: &str, data_type: LogicalType) -> bool {
    field.id == FieldId(id) && field.name == name && field.data_type == data_type && !field.nullable
}

/// Bind one query against a named input relation at a caller-supplied schema.
pub fn bind(
    sql: &str,
    relation_name: &str,
    id: RelationId,
    schema: Schema,
) -> Result<Plan, BindError> {
    bind_relations(
        sql,
        &[Relation {
            name: relation_name,
            id,
            schema: &schema,
        }],
    )
}

// At most two ordinary or three UNION-join source occurrences can each
// clone a 65,536-byte schema, even when every occurrence uses the same table.
fn check_catalog(relations: &[Relation<'_>]) -> Result<(), BindError> {
    if relations.is_empty() || relations.len() > 2 {
        return Err(BindError::Unsupported);
    }
    if relations.len() == 2
        && (relations[0].name == relations[1].name || relations[0].id == relations[1].id)
    {
        return Err(BindError::Unsupported);
    }
    for relation in relations {
        if relation.schema.fields().len() > 4096
            || relation
                .schema
                .allocated_bytes()
                .is_none_or(|bytes| bytes > 65_536)
        {
            return Err(BindError::ResourceLimit);
        }
    }
    Ok(())
}

/// Bind an admitted single-relation or two-branch UNION query against a bounded catalog.
pub fn bind_relations(sql: &str, relations: &[Relation<'_>]) -> Result<Plan, BindError> {
    let body = parse_query(sql)?;
    check_catalog(relations)?;
    for relation in relations {
        if relation
            .schema
            .fields()
            .iter()
            .any(|field| field.data_type == LogicalType::Numeric)
        {
            return Err(BindError::Unsupported);
        }
    }
    let plan = match body {
        SetExpr::Select(select) => bind_select(select_parts(*select)?, relations, true),
        set => bind_union(set, relations),
    }?;
    check_constants(&plan, true)?;
    Ok(plan)
}

fn bind_union(body: SetExpr, relations: &[Relation<'_>]) -> Result<Plan, BindError> {
    let SetExpr::SetOperation {
        left,
        op: SetOperator::Union,
        set_quantifier: SetQuantifier::All,
        right,
    } = body
    else {
        return Err(BindError::Unsupported);
    };
    let (SetExpr::Select(left), SetExpr::Select(right)) = (*left, *right) else {
        return Err(BindError::Unsupported);
    };
    let bind_branch = |select: Select| {
        let parts = select_parts(select)?;
        if has_function(&parts.1) || !parts.3.is_empty() {
            return Err(BindError::Unsupported);
        }
        bind_select(parts, relations, false)
    };
    Plan::union_all(bind_branch(*left)?, bind_branch(*right)?).map_err(BindError::InvalidPlan)
}

fn bind_select(
    parts: ParsedSelect,
    relations: &[Relation<'_>],
    allow_derived: bool,
) -> Result<Plan, BindError> {
    let (from, projection, selection, groups) = parts;
    let table = from.into_iter().next().expect("validated single FROM");
    if !table.joins.is_empty() {
        return Err(BindError::Unsupported);
    }
    let (mut plan, qualifier, derived, staged_join) = match table.relation {
        TableFactor::Derived {
            lateral: false,
            subquery,
            alias: Some(alias),
            sample: None,
        } if allow_derived => {
            if !alias.columns.is_empty() || alias.at.is_some() {
                return Err(BindError::Unsupported);
            }
            let qualifier = ident(&alias.name)?;
            let filtered_count = selection.is_some()
                && has_function(&projection)
                && projection.iter().all(|item| {
                    let expr = match item {
                        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                            expr
                        }
                        _ => return false,
                    };
                    match unnest(expr) {
                        SqlExpr::Function(function) => is_count_name(function).unwrap_or(false),
                        _ => true,
                    }
                });
            let body = query_body(*subquery)?;
            let (plan, staged_join) = match body {
                SetExpr::Select(select) => {
                    if !has_function(&projection) {
                        return Err(BindError::Unsupported);
                    }
                    let inner = select_parts(*select)?;
                    if has_function(&inner.1) || !inner.3.is_empty() {
                        return Err(BindError::Unsupported);
                    }
                    (bind_join_parts(inner, relations, true)?, true)
                }
                union
                    if (selection.is_none() || !has_function(&projection) || filtered_count)
                        && (has_function(&projection) || groups.is_empty()) =>
                {
                    (bind_union(union, relations)?, false)
                }
                _ => return Err(BindError::Unsupported),
            };
            (plan, qualifier, true, staged_join)
        }
        relation => {
            let (name, qualifier) = table_reference(&relation)?;
            let source = relations
                .iter()
                .find(|source| source.name == name)
                .ok_or(BindError::UnknownRelation)?;
            (
                Plan::source(source.id, source.schema.clone()),
                qualifier,
                false,
                false,
            )
        }
    };
    if let Some(predicate) = selection {
        let (expr, _) = expression(&predicate, plan.schema(), &qualifier)?;
        plan = Plan::filter(plan, expr).map_err(BindError::InvalidPlan)?;
    }
    if has_function(&projection) || !groups.is_empty() {
        let aggregate = bind_aggregate(
            plan,
            &projection,
            &groups,
            &|expr, schema| expression(expr, schema, &qualifier),
            AggregateContext {
                direct_source: true,
                union_roles: false,
                simple_distinct_join: false,
                staged_join,
            },
        )?;
        if derived
            && !matches!(aggregate.node(), Node::Project { input, .. } if matches!(input.node(), Node::Count { .. }) || (staged_join && matches!(input.node(), Node::OrderedAggregates { .. })))
        {
            return Err(BindError::Unsupported);
        }
        return Ok(aggregate);
    }
    let mut expressions = Vec::with_capacity(projection.len());
    for (index, item) in projection.iter().enumerate() {
        let (expr, name) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, output_name(expr)?),
            SelectItem::ExprWithAlias { expr, alias } => (expr, ident(alias)?),
            _ => return Err(BindError::Unsupported),
        };
        let (bound, result_type) = expression(expr, plan.schema(), &qualifier)?;
        if result_type.is_none() {
            return Err(BindError::Unsupported);
        }
        expressions.push(Projection {
            id: FieldId(u64::try_from(index).map_err(|_| BindError::Unsupported)?),
            name,
            expr: bound,
        });
    }
    if derived
        && !matches!(plan.node(), Node::UnionAll { .. })
        && !matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::UnionAll { .. }))
    {
        return Err(BindError::Unsupported);
    }
    Plan::project(plan, expressions).map_err(BindError::InvalidPlan)
}

type ParsedSelect = (
    Vec<sqlparser::ast::TableWithJoins>,
    Vec<SelectItem>,
    Option<SqlExpr>,
    Vec<SqlExpr>,
);

fn parse_select(sql: &str) -> Result<ParsedSelect, BindError> {
    let SetExpr::Select(select) = parse_query(sql)? else {
        return Err(BindError::Unsupported);
    };
    select_parts(*select)
}

fn parse_query(sql: &str) -> Result<SetExpr, BindError> {
    parse_tokens(query_tokens(sql)?)
}

fn query_tokens(sql: &str) -> Result<Vec<TokenWithSpan>, BindError> {
    if sql.len() > 65_536 {
        return Err(BindError::ResourceLimit);
    }
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|_| BindError::InvalidSql)?;
    if tokens.len() > 128 {
        return Err(BindError::ResourceLimit);
    }
    // sqlparser drops the L suffix when parsing DECIMAL precision and scale.
    if tokens
        .iter()
        .any(|token| matches!(token.token, Token::DoubleEq | Token::Number(_, true)))
    {
        return Err(BindError::Unsupported);
    }
    Ok(tokens)
}

fn parse_tokens(tokens: Vec<TokenWithSpan>) -> Result<SetExpr, BindError> {
    let dialect = PostgreSqlDialect {};
    let mut statements = Parser::new(&dialect)
        .with_recursion_limit(64)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|_| BindError::InvalidSql)?;
    if statements.len() != 1 {
        return Err(BindError::Unsupported);
    }
    let Statement::Query(query) = statements.remove(0) else {
        return Err(BindError::Unsupported);
    };
    query_body(*query)
}

fn query_body(query: Query) -> Result<SetExpr, BindError> {
    let Query {
        with,
        body,
        order_by,
        limit_clause,
        fetch,
        locks,
        for_clause,
        settings,
        format_clause,
        pipe_operators,
    } = query;
    if with.is_some()
        || order_by.is_some()
        || limit_clause.is_some()
        || fetch.is_some()
        || !locks.is_empty()
        || for_clause.is_some()
        || settings.is_some()
        || format_clause.is_some()
        || !pipe_operators.is_empty()
    {
        return Err(BindError::Unsupported);
    }
    Ok(*body)
}

fn select_parts(select: Select) -> Result<ParsedSelect, BindError> {
    let Select {
        select_token: _,
        optimizer_hints,
        distinct,
        select_modifiers,
        top,
        top_before_distinct,
        projection,
        exclude,
        into,
        from,
        lateral_views,
        prewhere,
        selection,
        connect_by,
        group_by,
        cluster_by,
        distribute_by,
        sort_by,
        having,
        named_window,
        qualify,
        window_before_qualify,
        value_table_mode,
        flavor,
    } = select;
    if !optimizer_hints.is_empty()
        || distinct.is_some()
        || select_modifiers.is_some()
        || top.is_some()
        || top_before_distinct
        || exclude.is_some()
        || into.is_some()
        || from.len() != 1
        || !lateral_views.is_empty()
        || prewhere.is_some()
        || !connect_by.is_empty()
        || !matches!(group_by, GroupByExpr::Expressions(_, ref m) if m.is_empty())
        || !cluster_by.is_empty()
        || !distribute_by.is_empty()
        || !sort_by.is_empty()
        || having.is_some()
        || !named_window.is_empty()
        || qualify.is_some()
        || window_before_qualify
        || value_table_mode.is_some()
        || flavor != SelectFlavor::Standard
    {
        return Err(BindError::Unsupported);
    }
    let GroupByExpr::Expressions(groups, _) = group_by else {
        return Err(BindError::Unsupported);
    };
    Ok((from, projection, selection, groups))
}

fn output_name(expr: &SqlExpr) -> Result<String, BindError> {
    match expr {
        SqlExpr::Identifier(name) => ident(name),
        SqlExpr::CompoundIdentifier(names) if names.len() == 2 => ident(&names[1]),
        SqlExpr::Nested(inner) => output_name(inner),
        SqlExpr::Cast { expr, .. } => output_name(expr),
        SqlExpr::Function(function) if is_count_name(function)? => Ok("count".into()),
        SqlExpr::Function(function) if is_sum_name(function)? => Ok("sum".into()),
        SqlExpr::Function(function) if is_avg_name(function)? => Ok("avg".into()),
        _ => Ok("?column?".to_owned()),
    }
}

fn unnest(mut expr: &SqlExpr) -> &SqlExpr {
    while let SqlExpr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

fn is_count_name(function: &Function) -> Result<bool, BindError> {
    match function.name.0.as_slice() {
        [ObjectNamePart::Identifier(name)] => Ok(ident(name)? == "count"),
        _ => Ok(false),
    }
}

fn is_sum_name(function: &Function) -> Result<bool, BindError> {
    match function.name.0.as_slice() {
        [ObjectNamePart::Identifier(name)] => Ok(ident(name)? == "sum"),
        _ => Ok(false),
    }
}

fn is_avg_name(function: &Function) -> Result<bool, BindError> {
    match function.name.0.as_slice() {
        [ObjectNamePart::Identifier(name)] => Ok(ident(name)? == "avg"),
        _ => Ok(false),
    }
}

fn has_function(projection: &[SelectItem]) -> bool {
    projection.iter().any(|item| {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return false,
        };
        matches!(unnest(expr), SqlExpr::Function(_))
    })
}

struct AggregateContext {
    direct_source: bool,
    union_roles: bool,
    simple_distinct_join: bool,
    staged_join: bool,
}

fn bind_aggregate(
    mut plan: Plan,
    projection: &[SelectItem],
    groups: &[SqlExpr],
    resolve: &impl Fn(&SqlExpr, &Schema) -> Result<(Expr, Option<LogicalType>), BindError>,
    context: AggregateContext,
) -> Result<Plan, BindError> {
    let AggregateContext {
        direct_source,
        union_roles,
        simple_distinct_join,
        staged_join,
    } = context;
    let mut group_ids = Vec::new();
    for group in groups {
        let (expr, _) = resolve(group, plan.schema())?;
        let Expr::Column(id) = expr else {
            return Err(BindError::Unsupported);
        };
        if group_ids.contains(&id) {
            return Err(BindError::Unsupported);
        }
        group_ids.push(id);
    }
    let functions = projection
        .iter()
        .filter(|item| match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                matches!(unnest(expr), SqlExpr::Function(_))
            }
            _ => false,
        })
        .count();
    // Keep the established paired join lowering and its exact field IDs.
    let legacy_pair = if !direct_source
        && functions == 2
        && matches!(plan.node(), Node::InnerJoin { .. })
    {
        let mut count_star = false;
        let mut sum = false;
        for item in projection {
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => continue,
            };
            let SqlExpr::Function(function) = unnest(expr) else {
                continue;
            };
            if is_count_name(function).unwrap_or(false)
                && matches!(&function.args, FunctionArguments::List(args) if matches!(args.args.as_slice(), [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]))
            {
                count_star = true;
            }
            if is_sum_name(function).unwrap_or(false) {
                // Selection is speculative: the normal projection pass must
                // report any error in SQL order, including errors before SUM.
                let argument = aggregate_argument(function, plan.schema(), resolve, false)
                    .ok()
                    .flatten();
                sum |= matches!(argument, Some(Expr::Column(field)) if plan.schema().fields().iter().any(|f| f.id == field && matches!(f.data_type, LogicalType::Decimal(_))));
            }
        }
        count_star && sum
    } else {
        false
    };
    if (direct_source
        && functions >= 2
        && (staged_join
            || matches!(plan.node(), Node::Source(_))
            || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_)))))
        || (!direct_source
            && functions >= 2
            && !legacy_pair
            && (matches!(plan.node(), Node::InnerJoin { .. })
                || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. }))))
    {
        let upper = group_ids
            .len()
            .checked_add(functions)
            .ok_or(BindError::ResourceLimit)?;
        if upper > 4096 {
            return Err(BindError::ResourceLimit);
        }
        let mut ids = (0..=upper)
            .map(|n| FieldId(n as u64))
            .filter(|id| !group_ids.contains(id));
        let mut slots = Vec::new();
        let mut selected = Vec::new();
        for (index, item) in projection.iter().enumerate() {
            let (expr, name) = match item {
                SelectItem::UnnamedExpr(expr) => (expr, output_name(expr)?),
                SelectItem::ExprWithAlias { expr, alias } => (expr, ident(alias)?),
                _ => return Err(BindError::Unsupported),
            };
            let bound = match unnest(expr) {
                SqlExpr::Function(function) => {
                    let id = ids.next().ok_or(BindError::ResourceLimit)?;
                    let arg = aggregate_argument(
                        function,
                        plan.schema(),
                        resolve,
                        is_count_name(function)?,
                    )?;
                    let slot = if is_count_name(function)? {
                        match arg {
                            None => AggregateSlot::CountStar {
                                id,
                                name: name.clone(),
                            },
                            Some(Expr::Column(field)) => AggregateSlot::Count {
                                field,
                                id,
                                name: name.clone(),
                            },
                            Some(expr)
                                if (direct_source
                                    && (staged_join
                                        || matches!(plan.node(), Node::Source(_))
                                        || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_)))))
                                    || (!direct_source
                                        && (matches!(plan.node(), Node::InnerJoin { .. })
                                            || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. })))) =>
                            {
                                AggregateSlot::CountExpr {
                                    expr: Box::new(expr),
                                    id,
                                    name: name.clone(),
                                }
                            }
                            _ => return Err(BindError::Unsupported),
                        }
                    } else if is_sum_name(function)? {
                        match arg {
                            Some(Expr::Column(field))
                                if plan.schema().fields().iter().any(|f| {
                                    f.id == field && matches!(f.data_type, LogicalType::Decimal(_))
                                }) =>
                            {
                                AggregateSlot::SumDecimal {
                                    field,
                                    id,
                                    name: name.clone(),
                                }
                            }
                            Some(Expr::Column(field))
                                if plan.schema().fields().iter().any(|f| {
                                    f.id == field
                                        && matches!(
                                            f.data_type,
                                            LogicalType::SmallInt
                                                | LogicalType::Integer
                                                | LogicalType::BigInt
                                        )
                                }) =>
                            {
                                AggregateSlot::SumInteger {
                                    field,
                                    id,
                                    name: name.clone(),
                                }
                            }
                            _ => return Err(BindError::Unsupported),
                        }
                    } else if is_avg_name(function)? {
                        match arg {
                            Some(Expr::Column(field))
                                if ((direct_source
                                    && (staged_join
                                        || matches!(plan.node(), Node::Source(_))
                                        || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::Source(_)))))
                                    || (!direct_source
                                        && (matches!(plan.node(), Node::InnerJoin { .. })
                                            || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. })))))
                                    && plan.schema().fields().iter().any(|f| {
                                        f.id == field
                                            && matches!(
                                                f.data_type,
                                                LogicalType::Decimal(_)
                                                    | LogicalType::SmallInt
                                                    | LogicalType::Integer
                                                    | LogicalType::BigInt
                                            )
                                    }) =>
                            {
                                if plan.schema().fields().iter().any(|f| {
                                    f.id == field && matches!(f.data_type, LogicalType::Decimal(_))
                                }) {
                                    AggregateSlot::AvgDecimal {
                                        field,
                                        id,
                                        name: name.clone(),
                                    }
                                } else {
                                    AggregateSlot::AvgInteger {
                                        field,
                                        id,
                                        name: name.clone(),
                                    }
                                }
                            }
                            _ => return Err(BindError::Unsupported),
                        }
                    } else {
                        return Err(BindError::Unsupported);
                    };
                    slots.push(slot);
                    Expr::Column(id)
                }
                _ => {
                    let (expr, _) = resolve(expr, plan.schema())?;
                    match expr {
                        Expr::Column(id) if group_ids.contains(&id) => Expr::Column(id),
                        _ => return Err(BindError::Unsupported),
                    }
                }
            };
            selected.push(Projection {
                id: FieldId(index as u64),
                name,
                expr: bound,
            });
        }
        let aggregate = Plan::ordered_aggregates(plan, group_ids, slots).map_err(|error| {
            if (!direct_source || staged_join) && error == PlanError::WrongExpressionType {
                BindError::Unsupported
            } else {
                BindError::InvalidPlan(error)
            }
        })?;
        return Plan::project(aggregate, selected).map_err(BindError::InvalidPlan);
    }
    let mut available_ids = (0..=group_ids.len() + 1)
        .map(|n| FieldId(n as u64))
        .filter(|id| !group_ids.contains(id));
    let count_id = available_ids.next().ok_or(BindError::ResourceLimit)?;
    let sum_id = if direct_source {
        count_id
    } else {
        available_ids.next().ok_or(BindError::ResourceLimit)?
    };
    let mut count_arg = None;
    let mut sum_field = None;
    let mut avg_field = None;
    let mut selected = Vec::new();
    for (index, item) in projection.iter().enumerate() {
        let (expr, name) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, output_name(expr)?),
            SelectItem::ExprWithAlias { expr, alias } => (expr, ident(alias)?),
            _ => return Err(BindError::Unsupported),
        };
        let bound = match unnest(expr) {
            SqlExpr::Function(function) => {
                if direct_source
                    && (count_arg.is_some() || sum_field.is_some() || avg_field.is_some())
                {
                    return Err(BindError::Unsupported);
                }
                if is_count_name(function)? && count_arg.is_none() {
                    count_arg = Some(aggregate_argument(function, plan.schema(), resolve, true)?);
                    Expr::Column(count_id)
                } else if is_sum_name(function)? && sum_field.is_none() {
                    let Some(expr) = aggregate_argument(function, plan.schema(), resolve, true)?
                    else {
                        return Err(BindError::Unsupported);
                    };
                    if !direct_source
                        && !matches!(expr, Expr::Column(_))
                        && (!simple_distinct_join
                            || !matches!(plan.node(), Node::InnerJoin { .. })
                            || !matches!(
                                expr.descriptor(plan.schema()),
                                Ok((LogicalType::BigInt, _))
                            ))
                    {
                        return Err(BindError::Unsupported);
                    }
                    sum_field = Some(expr);
                    Expr::Column(sum_id)
                } else if is_avg_name(function)? && avg_field.is_none() {
                    let Some(expr) =
                        aggregate_argument(function, plan.schema(), resolve, direct_source)?
                    else {
                        return Err(BindError::Unsupported);
                    };
                    avg_field = Some(expr);
                    Expr::Column(count_id)
                } else {
                    return Err(BindError::Unsupported);
                }
            }
            _ => {
                let (expr, _) = resolve(expr, plan.schema())?;
                match expr {
                    Expr::Column(id) if group_ids.contains(&id) => Expr::Column(id),
                    _ => return Err(BindError::Unsupported),
                }
            }
        };
        selected.push(Projection {
            id: FieldId(index as u64),
            name,
            expr: bound,
        });
    }
    let sum_type = sum_field.as_ref().and_then(|expr| match expr {
        Expr::Column(id) => plan
            .schema()
            .fields()
            .iter()
            .find(|f| f.id == *id)
            .map(|f| f.data_type),
        _ => Some(LogicalType::BigInt),
    });
    plan = match (count_arg, sum_field, avg_field, sum_type) {
        (Some(arg), None, None, _) => Plan::count(plan, group_ids, arg, count_id, "count".into()),
        (None, None, Some(expr), _)
            if direct_source && matches!(plan.node(), Node::Source(_) | Node::Filter { .. }) =>
        {
            match &expr {
                Expr::Column(id) => match plan
                    .schema()
                    .fields()
                    .iter()
                    .find(|field| field.id == *id)
                    .map(|field| field.data_type)
                {
                    Some(LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt) => {
                        Plan::avg_bigint_expr(plan, group_ids, expr, count_id, "avg".into())
                    }
                    Some(LogicalType::Decimal(_)) => {
                        Plan::avg_decimal(plan, group_ids, *id, count_id, "avg".into())
                    }
                    _ => return Err(BindError::Unsupported),
                },
                Expr::Add(..)
                | Expr::Literal {
                    data_type: LogicalType::BigInt,
                    ..
                } => Plan::avg_bigint_expr(plan, group_ids, expr, count_id, "avg".into()),
                _ => return Err(BindError::Unsupported),
            }
        }
        (None, None, Some(Expr::Column(id)), _)
            if union_roles
                && plan.schema().fields().iter().any(|f| f.id == id && matches!(f.data_type, LogicalType::Decimal(_) | LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt)) =>
        {
            let slot = if plan.schema().fields().iter().any(|f| f.id == id && matches!(f.data_type, LogicalType::Decimal(_))) {
                AggregateSlot::AvgDecimal { field: id, id: count_id, name: "avg".into() }
            } else {
                AggregateSlot::AvgInteger { field: id, id: count_id, name: "avg".into() }
            };
            Plan::ordered_aggregates(plan, group_ids, vec![slot])
        }
        (None, None, Some(Expr::Column(id)), _)
            if !direct_source && simple_distinct_join
                && (matches!(plan.node(), Node::InnerJoin { .. }) || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. })))
                && plan.schema().fields().iter().any(|f| f.id == id && matches!(f.data_type, LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt)) =>
        {
            Plan::ordered_aggregates(plan, group_ids, vec![AggregateSlot::AvgInteger { field: id, id: count_id, name: "avg".into() }])
        }
        (None, None, Some(Expr::Column(id)), _)
            if !direct_source && matches!(plan.node(), Node::InnerJoin { .. })
                && plan.schema().fields().iter().any(|f| f.id == id && matches!(f.data_type, LogicalType::Decimal(_))) =>
        {
            Plan::avg_decimal(plan, group_ids, id, count_id, "avg".into())
        }
        (None, Some(Expr::Column(id)), None, Some(LogicalType::Decimal(_)))
            if direct_source || matches!(plan.node(), Node::InnerJoin { .. })
                || matches!(plan.node(), Node::Filter { input, .. } if matches!(input.node(), Node::InnerJoin { .. })) =>
        {
            Plan::sum_decimal(plan, group_ids, id, sum_id, "sum".into())
        }
        (None, Some(expr @ Expr::Column(_)), None, Some(LogicalType::SmallInt | LogicalType::Integer))
            if direct_source || matches!(plan.node(), Node::InnerJoin { left, .. } if !matches!(left.node(), Node::UnionAll { .. })) =>
        {
            Plan::sum_bigint_expr(plan, group_ids, expr, sum_id, "sum".into())
        }
        (None, Some(expr), None, Some(LogicalType::BigInt))
            if matches!(plan.node(), Node::InnerJoin { left, .. } if !matches!(left.node(), Node::UnionAll { .. })) =>
        {
            Plan::sum_bigint_expr(plan, group_ids, expr, sum_id, "sum".into())
        }
        (None, Some(expr), None, _) if direct_source => {
            Plan::sum_bigint_expr(plan, group_ids, expr, sum_id, "sum".into())
        }
        (Some(None), Some(Expr::Column(id)), None, Some(LogicalType::Decimal(_)))
            if matches!(plan.node(), Node::InnerJoin { .. }) =>
        {
            if group_ids.iter().any(|group| {
                !selected
                    .iter()
                    .any(|item| matches!(&item.expr, Expr::Column(field) if field == group))
            }) {
                return Err(BindError::Unsupported);
            }
            Plan::count_sum_decimal(
                plan,
                group_ids,
                id,
                count_id,
                "count".into(),
                sum_id,
                "sum".into(),
            )
        }
        _ => return Err(BindError::Unsupported),
    }
    .map_err(BindError::InvalidPlan)?;
    Plan::project(plan, selected).map_err(BindError::InvalidPlan)
}

fn aggregate_argument(
    function: &Function,
    schema: &Schema,
    resolve: &impl Fn(&SqlExpr, &Schema) -> Result<(Expr, Option<LogicalType>), BindError>,
    allow_expression: bool,
) -> Result<Option<Expr>, BindError> {
    if function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || !function.within_group.is_empty()
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || function.over.is_some()
    {
        return Err(BindError::Unsupported);
    }
    let FunctionArguments::List(args) = &function.args else {
        return Err(BindError::Unsupported);
    };
    if args.duplicate_treatment.is_some() || !args.clauses.is_empty() {
        return Err(BindError::Unsupported);
    }
    match args.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] => Ok(None),
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))] => {
            let (expr, ty) = resolve(expr, schema)?;
            // COUNT only tests for NULL. SUM and AVG require a resolved input type.
            if ty.is_none() && !is_count_name(function)? {
                return Err(BindError::Unsupported);
            }
            if allow_expression || matches!(expr, Expr::Column(_)) {
                Ok(Some(expr))
            } else {
                Err(BindError::Unsupported)
            }
        }
        _ => Err(BindError::Unsupported),
    }
}

fn ident(name: &Ident) -> Result<String, BindError> {
    if name.value.len() > 63 || !matches!(name.quote_style, None | Some('"')) {
        return Err(BindError::Unsupported);
    }
    Ok(if name.quote_style.is_some() {
        name.value.clone()
    } else {
        name.value.to_ascii_lowercase()
    })
}

fn unqualified_column_name(name: &Ident) -> Result<String, BindError> {
    let folded = ident(name)?;
    // sqlparser 0.64 leaves these PostgreSQL session expressions as identifiers.
    if name.quote_style.is_none()
        && matches!(
            folded.as_str(),
            "current_role" | "current_schema" | "system_user"
        )
    {
        return Err(BindError::Unsupported);
    }
    Ok(folded)
}

// Finish name, type and capability checks before reporting arithmetic errors.
// Only the statement and UNION branch targets are unconditional here. A
// derived join target can be unused (#803). Always check its input predicates.
fn check_constants(plan: &Plan, check_targets: bool) -> Result<(), BindError> {
    let input = match plan.node() {
        Node::Source(_) => return Ok(()),
        Node::InnerJoin { left, right, .. } | Node::UnionAll { left, right } => {
            check_constants(left, true)?;
            return check_constants(right, true);
        }
        Node::Project { input, expressions } => {
            if check_targets {
                for projection in expressions {
                    constant_bigint(&projection.expr, input)?;
                }
            }
            input
        }
        Node::Filter {
            input,
            predicate: expr,
        } => {
            constant_bigint(expr, input)?;
            input
        }
        Node::Count {
            input,
            groups,
            expr,
            ..
        } => {
            constant_groups(groups, input)?;
            if let Some(expr) = expr {
                constant_bigint(expr, input)?;
            }
            input
        }
        Node::SumBigInt {
            input,
            groups,
            expr,
        }
        | Node::AvgBigInt {
            input,
            groups,
            expr,
        } => {
            constant_groups(groups, input)?;
            constant_bigint(expr, input)?;
            input
        }
        Node::OrderedAggregates {
            input,
            groups,
            slots,
            ..
        } => {
            constant_groups(groups, input)?;
            for slot in slots {
                match slot {
                    AggregateSlot::Count { field, .. }
                    | AggregateSlot::SumInteger { field, .. }
                    | AggregateSlot::SumDecimal { field, .. }
                    | AggregateSlot::AvgDecimal { field, .. }
                    | AggregateSlot::AvgInteger { field, .. } => {
                        constant_bigint(&Expr::Column(*field), input)?;
                    }
                    AggregateSlot::CountExpr { expr, .. } => {
                        constant_bigint(expr, input)?;
                    }
                    AggregateSlot::CountStar { .. } => {}
                }
            }
            input
        }
        Node::CountSumDecimal { input, groups, .. }
        | Node::SumDecimal { input, groups, .. }
        | Node::AvgDecimal { input, groups, .. } => {
            constant_groups(groups, input)?;
            input
        }
    };
    check_constants(input, false)
}

// PostgreSQL can fail on constant arithmetic even at Q(empty). Check both
// operands for overflowing subtrees without reassociating additions across
// columns or changing the plan.
fn constant_bigint(expr: &Expr, input: &Plan) -> Result<Option<i64>, BindError> {
    match expr {
        Expr::Literal {
            value: Value::BigInt(n),
            ..
        } => Ok(Some(*n)),
        Expr::Add(left, right) => match (
            constant_bigint(left, input)?,
            constant_bigint(right, input)?,
        ) {
            (Some(a), Some(b)) => a
                .checked_add(b)
                .map(Some)
                .ok_or(BindError::ConstantOverflow),
            _ => Ok(None),
        },
        Expr::Equal(left, right) | Expr::Greater(left, right) => {
            constant_bigint(left, input)?;
            constant_bigint(right, input)?;
            Ok(None)
        }
        Expr::Column(id) => constant_column(*id, input),
        Expr::CastDecimal { .. } | Expr::Literal { .. } => Ok(None),
    }
}

fn constant_column(id: FieldId, plan: &Plan) -> Result<Option<i64>, BindError> {
    match plan.node() {
        Node::Project { input, expressions } => expressions
            .iter()
            .find(|projection| projection.id == id)
            .map_or(Ok(None), |projection| {
                constant_bigint(&projection.expr, input)
            }),
        Node::Filter { input, .. } => constant_column(id, input),
        Node::Source(_)
        | Node::InnerJoin { .. }
        | Node::UnionAll { .. }
        | Node::Count { .. }
        | Node::SumBigInt { .. }
        | Node::AvgBigInt { .. }
        | Node::AvgDecimal { .. }
        | Node::SumDecimal { .. }
        | Node::CountSumDecimal { .. }
        | Node::OrderedAggregates { .. } => Ok(None),
    }
}

fn constant_groups(groups: &[FieldId], input: &Plan) -> Result<(), BindError> {
    for group in groups {
        constant_bigint(&Expr::Column(*group), input)?;
    }
    Ok(())
}

fn expression(
    expr: &SqlExpr,
    schema: &Schema,
    qualifier: &str,
) -> Result<(Expr, Option<LogicalType>), BindError> {
    match expr {
        SqlExpr::Identifier(name) => column(unqualified_column_name(name)?, schema),
        SqlExpr::CompoundIdentifier(names) if names.len() == 2 => {
            if ident(&names[0])? != qualifier {
                return Err(BindError::UnknownRelation);
            }
            column(ident(&names[1])?, schema)
        }
        SqlExpr::Value(value) => match &value.value {
            SqlValue::Number(number, false) => {
                let number = number.parse::<i64>().map_err(|_| BindError::Unsupported)?;
                let result_type = (number > i64::from(i32::MAX)).then_some(LogicalType::BigInt);
                Ok((
                    Expr::Literal {
                        value: Value::BigInt(number),
                        data_type: LogicalType::BigInt,
                    },
                    result_type,
                ))
            }
            SqlValue::Boolean(value) => Ok((
                Expr::Literal {
                    value: Value::Boolean(*value),
                    data_type: LogicalType::Boolean,
                },
                Some(LogicalType::Boolean),
            )),
            _ => Err(BindError::Unsupported),
        },
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let SqlExpr::Value(value) = unnest(expr) else {
                return Err(BindError::Unsupported);
            };
            let SqlValue::Number(number, false) = &value.value else {
                return Err(BindError::Unsupported);
            };
            let magnitude = number.parse::<i128>().map_err(|_| BindError::Unsupported)?;
            let number = magnitude
                .checked_neg()
                .and_then(|n| i64::try_from(n).ok())
                .ok_or(BindError::Unsupported)?;
            let result_type = (number < i64::from(i32::MIN)).then_some(LogicalType::BigInt);
            Ok((
                Expr::Literal {
                    value: Value::BigInt(number),
                    data_type: LogicalType::BigInt,
                },
                result_type,
            ))
        }
        SqlExpr::Nested(inner) => expression(inner, schema, qualifier),
        SqlExpr::Cast {
            kind,
            expr,
            data_type,
            format,
        } => {
            if !matches!(kind, CastKind::Cast | CastKind::DoubleColon) || format.is_some() {
                return Err(BindError::Unsupported);
            }
            let info = match data_type {
                DataType::Decimal(info) | DataType::Numeric(info) => info,
                _ => return Err(BindError::Unsupported),
            };
            let ExactNumberInfo::PrecisionAndScale(precision, scale) = info else {
                return Err(BindError::Unsupported);
            };
            if *scale < 0 {
                return Err(BindError::Unsupported);
            }
            let target = rock_core::decimal::DecimalType::new(
                u8::try_from(*precision).map_err(|_| BindError::Unsupported)?,
                i16::try_from(*scale).map_err(|_| BindError::Unsupported)?,
            )
            .map_err(|_| BindError::Unsupported)?;
            let (source, source_type) = expression(expr, schema, qualifier)?;
            let Expr::Column(field) = source else {
                return Err(BindError::Unsupported);
            };
            if !matches!(source_type, Some(LogicalType::Decimal(_))) {
                return Err(BindError::Unsupported);
            }
            Ok((
                Expr::CastDecimal { field, target },
                Some(LogicalType::Decimal(target)),
            ))
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let (left, left_type) = expression(left, schema, qualifier)?;
            let (right, right_type) = expression(right, schema, qualifier)?;
            if (left_type.is_none() && right_type != Some(LogicalType::BigInt))
                || (right_type.is_none() && left_type != Some(LogicalType::BigInt))
            {
                return Err(BindError::Unsupported);
            }
            let left = Box::new(left);
            let right = Box::new(right);
            match op {
                BinaryOperator::Plus => Ok((Expr::Add(left, right), Some(LogicalType::BigInt))),
                BinaryOperator::Eq => Ok((Expr::Equal(left, right), Some(LogicalType::Boolean))),
                BinaryOperator::Gt => Ok((Expr::Greater(left, right), Some(LogicalType::Boolean))),
                _ => Err(BindError::Unsupported),
            }
        }
        _ => Err(BindError::Unsupported),
    }
}

fn column(name: String, schema: &Schema) -> Result<(Expr, Option<LogicalType>), BindError> {
    let mut fields = schema.fields().iter().filter(|field| field.name == name);
    let field = fields
        .next()
        .ok_or_else(|| BindError::UnknownField(name.clone()))?;
    if fields.next().is_some() {
        return Err(BindError::AmbiguousField(name));
    }
    Ok((Expr::Column(field.id), Some(field.data_type)))
}

/// A caller-supplied catalog entry for bounded SQL binders.
pub struct Relation<'a> {
    pub name: &'a str,
    pub id: RelationId,
    pub schema: &'a Schema,
}

struct JoinColumn {
    side: usize,
    qualifier: String,
    name: String,
    id: FieldId,
    source_id: FieldId,
    data_type: LogicalType,
}

fn table_reference(factor: &TableFactor) -> Result<(String, String), BindError> {
    let TableFactor::Table {
        name,
        alias,
        args,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = factor
    else {
        return Err(BindError::Unsupported);
    };
    if args.is_some()
        || !with_hints.is_empty()
        || version.is_some()
        || *with_ordinality
        || !partitions.is_empty()
        || json_path.is_some()
        || sample.is_some()
        || !index_directives.is_empty()
        || inheritance.is_some()
    {
        return Err(BindError::Unsupported);
    }
    let [ObjectNamePart::Identifier(table_name)] = name.0.as_slice() else {
        return Err(BindError::Unsupported);
    };
    let name = ident(table_name)?;
    let qualifier = if let Some(alias) = alias {
        if !alias.columns.is_empty() || alias.at.is_some() {
            return Err(BindError::Unsupported);
        }
        ident(&alias.name)?
    } else {
        name.clone()
    };
    Ok((name, qualifier))
}

fn join_column<'a>(expr: &SqlExpr, columns: &'a [JoinColumn]) -> Result<&'a JoinColumn, BindError> {
    let (qualifier, name) = match expr {
        SqlExpr::Identifier(name) => (None, unqualified_column_name(name)?),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
            (Some(ident(&parts[0])?), ident(&parts[1])?)
        }
        SqlExpr::Nested(inner) => return join_column(inner, columns),
        _ => return Err(BindError::Unsupported),
    };
    if qualifier
        .as_ref()
        .is_some_and(|q| !columns.iter().any(|column| &column.qualifier == q))
    {
        return Err(BindError::UnknownRelation);
    }
    let mut matches = columns.iter().filter(|column| {
        column.name == name && qualifier.as_ref().is_none_or(|q| &column.qualifier == q)
    });
    let result = matches
        .next()
        .ok_or_else(|| BindError::UnknownField(name.clone()))?;
    if matches.next().is_some() {
        return Err(BindError::AmbiguousField(name));
    }
    Ok(result)
}

fn join_expression(
    expr: &SqlExpr,
    columns: &[JoinColumn],
    schema: &Schema,
) -> Result<(Expr, Option<LogicalType>), BindError> {
    let (expr, ty, _) = join_expression_scoped(expr, columns, schema, false)?;
    Ok((expr, ty))
}

// One resolver handles output expressions and source-local join keys. The
// provenance mask is computed during the same bounded AST traversal.
fn join_expression_scoped(
    expr: &SqlExpr,
    columns: &[JoinColumn],
    schema: &Schema,
    source_keys: bool,
) -> Result<(Expr, Option<LogicalType>, u8), BindError> {
    match expr {
        SqlExpr::Cast { .. } => Err(BindError::Unsupported),
        SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_) => {
            let column = join_column(expr, columns)?;
            Ok((
                Expr::Column(if source_keys {
                    column.source_id
                } else {
                    column.id
                }),
                Some(column.data_type),
                1 << column.side,
            ))
        }
        SqlExpr::Nested(inner) => join_expression_scoped(inner, columns, schema, source_keys),
        SqlExpr::BinaryOp { left, op, right } => {
            let (left, left_type, left_side) =
                join_expression_scoped(left, columns, schema, source_keys)?;
            let (right, right_type, right_side) =
                join_expression_scoped(right, columns, schema, source_keys)?;
            if (left_type.is_none() && right_type != Some(LogicalType::BigInt))
                || (right_type.is_none() && left_type != Some(LogicalType::BigInt))
            {
                return Err(BindError::Unsupported);
            }
            let (left, right) = (Box::new(left), Box::new(right));
            let (result, ty) = match op {
                BinaryOperator::Plus if !source_keys => {
                    (Expr::Add(left, right), Some(LogicalType::BigInt))
                }
                BinaryOperator::Eq | BinaryOperator::Gt
                    if matches!(left_type, Some(LogicalType::Decimal(_)))
                        || matches!(right_type, Some(LogicalType::Decimal(_))) =>
                {
                    return Err(BindError::Unsupported);
                }
                BinaryOperator::Eq => (Expr::Equal(left, right), Some(LogicalType::Boolean)),
                BinaryOperator::Gt => (Expr::Greater(left, right), Some(LogicalType::Boolean)),
                _ => return Err(BindError::Unsupported),
            };
            Ok((result, ty, left_side | right_side))
        }
        _ => {
            let (result, ty) = expression(expr, schema, "")?;
            Ok((result, ty, 0))
        }
    }
}

fn join_keys(
    condition: &SqlExpr,
    columns: &[JoinColumn],
    schema: &Schema,
    projections: &mut [Vec<Projection>],
) -> Result<(Vec<(FieldId, FieldId)>, bool), BindError> {
    let mut pending = vec![condition];
    let mut keys = Vec::new();
    let mut next_id = columns.len();
    let mut computed = false;
    while let Some(term) = pending.pop() {
        match unnest(term) {
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                pending.push(right);
                pending.push(left);
            }
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                let mut bound = Vec::new();
                for operand in [left.as_ref(), right.as_ref()] {
                    let (expr, _, sides) = join_expression_scoped(operand, columns, schema, true)?;
                    let side = match sides {
                        1 => 0,
                        2 => 1,
                        _ => return Err(BindError::Unsupported),
                    };
                    let id = match unnest(operand) {
                        SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_) => {
                            join_column(operand, columns)?.id
                        }
                        _ => {
                            computed = true;
                            let id = FieldId(
                                u64::try_from(next_id).map_err(|_| BindError::ResourceLimit)?,
                            );
                            next_id = next_id.checked_add(1).ok_or(BindError::ResourceLimit)?;
                            projections[side].push(Projection {
                                id,
                                name: "__join_key".into(),
                                expr,
                            });
                            id
                        }
                    };
                    bound.push((side, id));
                }
                keys.push(match (bound[0], bound[1]) {
                    ((0, a), (1, b)) | ((1, b), (0, a)) => (a, b),
                    _ => return Err(BindError::Unsupported),
                });
            }
            _ => return Err(BindError::Unsupported),
        }
    }
    Ok((keys, computed))
}

/// Bind exactly one inner equi-join, without claiming incremental execution.
pub fn bind_join(sql: &str, relations: &[Relation<'_>]) -> Result<Plan, BindError> {
    let parts = parse_select(sql)?;
    check_catalog(relations)?;
    let plan = if let TableFactor::Derived { subquery, .. } = &parts.0[0].relation
        && parts.0[0].joins.is_empty()
    {
        if !matches!(subquery.body.as_ref(), SetExpr::Select(_)) {
            return Err(BindError::Unsupported);
        }
        bind_select(parts, relations, true)?
    } else {
        bind_join_parts(parts, relations, false)?
    };
    check_constants(&plan, true)?;
    Ok(plan)
}

fn check_join_schema(schema: &Schema) -> Result<(), BindError> {
    if schema.fields().len() > 128 {
        return Err(BindError::ResourceLimit);
    }
    if schema
        .fields()
        .iter()
        .any(|field| field.data_type == LogicalType::Numeric)
    {
        return Err(BindError::Unsupported);
    }
    Ok(())
}

fn bind_join_parts(
    parts: ParsedSelect,
    relations: &[Relation<'_>],
    derived_projection: bool,
) -> Result<Plan, BindError> {
    let (from, projection, selection, groups) = parts;
    if matches!(&from[0].relation, TableFactor::Derived { .. }) {
        return bind_union_join(
            from,
            projection,
            selection,
            groups,
            relations,
            derived_projection,
        );
    }
    let table = &from[0];
    let [join] = table.joins.as_slice() else {
        return Err(BindError::Unsupported);
    };
    if join.global {
        return Err(BindError::Unsupported);
    }
    let condition = match &join.join_operator {
        JoinOperator::Join(JoinConstraint::On(expr))
        | JoinOperator::Inner(JoinConstraint::On(expr)) => expr,
        _ => return Err(BindError::Unsupported),
    };
    let mut columns = Vec::new();
    let mut sources = Vec::new();
    let mut source_ids = Vec::new();
    let mut projections = Vec::new();
    let mut qualifiers = Vec::new();
    for (side, factor) in [&table.relation, &join.relation].into_iter().enumerate() {
        let (name, qualifier) = table_reference(factor)?;
        if qualifiers.contains(&qualifier) {
            return Err(BindError::Unsupported);
        }
        qualifiers.push(qualifier.clone());
        let relation = relations
            .iter()
            .find(|item| item.name == name)
            .ok_or(BindError::UnknownRelation)?;
        check_join_schema(relation.schema)?;
        let projection = relation
            .schema
            .fields()
            .iter()
            .map(|field| {
                let id = FieldId(columns.len() as u64);
                columns.push(JoinColumn {
                    side,
                    qualifier: qualifier.clone(),
                    name: field.name.clone(),
                    id,
                    source_id: field.id,
                    data_type: field.data_type,
                });
                Projection {
                    id,
                    name: field.name.clone(),
                    expr: Expr::Column(field.id),
                }
            })
            .collect();
        source_ids.push(relation.id);
        sources.push(Plan::source(relation.id, relation.schema.clone()));
        projections.push(projection);
    }
    let (keys, computed) = join_keys(condition, &columns, sources[0].schema(), &mut projections)?;
    if computed && source_ids[0] == source_ids[1] {
        return Err(BindError::Unsupported);
    }
    let right = Plan::project(
        sources.pop().expect("two inputs"),
        projections.pop().expect("two projections"),
    )
    .map_err(BindError::InvalidPlan)?;
    let left = Plan::project(
        sources.pop().expect("two inputs"),
        projections.pop().expect("two projections"),
    )
    .map_err(BindError::InvalidPlan)?;
    let mut plan = Plan::inner_join(left, right, keys).map_err(BindError::InvalidPlan)?;
    if let Some(predicate) = selection {
        let (expr, _) = join_expression(&predicate, &columns, plan.schema())?;
        plan = Plan::filter(plan, expr).map_err(BindError::InvalidPlan)?;
    }
    if has_function(&projection) || !groups.is_empty() {
        let simple_distinct_join = source_ids[0] != source_ids[1] && !computed;
        let aggregate = bind_aggregate(
            plan,
            &projection,
            &groups,
            &|expr, schema| join_expression(expr, &columns, schema),
            AggregateContext {
                direct_source: false,
                union_roles: false,
                simple_distinct_join,
                staged_join: false,
            },
        )?;
        if !simple_distinct_join
            && matches!(aggregate.node(), Node::Project { input, .. } if matches!(input.node(), Node::SumDecimal { .. } | Node::SumBigInt { .. }))
        {
            return Err(BindError::Unsupported);
        }
        return Ok(aggregate);
    }
    project_join(plan, &projection, &columns)
}

fn project_join(
    plan: Plan,
    projection: &[SelectItem],
    columns: &[JoinColumn],
) -> Result<Plan, BindError> {
    let mut output = Vec::with_capacity(projection.len());
    for (index, item) in projection.iter().enumerate() {
        let (expr, name) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, output_name(expr)?),
            SelectItem::ExprWithAlias { expr, alias } => (expr, ident(alias)?),
            _ => return Err(BindError::Unsupported),
        };
        let (expr, data_type) = join_expression(expr, columns, plan.schema())?;
        if data_type.is_none() {
            return Err(BindError::Unsupported);
        }
        output.push(Projection {
            id: FieldId(index as u64),
            name,
            expr,
        });
    }
    Plan::project(plan, output).map_err(BindError::InvalidPlan)
}

// The left UNION stays directly under the join: the incremental role owner
// needs its two branches and must not see a materializing wrapper projection.
fn bind_union_join(
    from: Vec<sqlparser::ast::TableWithJoins>,
    projection: Vec<SelectItem>,
    selection: Option<SqlExpr>,
    groups: Vec<SqlExpr>,
    relations: &[Relation<'_>],
    derived_projection: bool,
) -> Result<Plan, BindError> {
    for relation in relations {
        check_join_schema(relation.schema)?;
    }
    let table = from.into_iter().next().expect("validated single FROM");
    let [join] = <[_; 1]>::try_from(table.joins).map_err(|_| BindError::Unsupported)?;
    if join.global {
        return Err(BindError::Unsupported);
    }
    let condition = match &join.join_operator {
        JoinOperator::Join(JoinConstraint::On(expr))
        | JoinOperator::Inner(JoinConstraint::On(expr)) => expr,
        _ => return Err(BindError::Unsupported),
    };
    let TableFactor::Derived {
        lateral: false,
        subquery,
        alias: Some(alias),
        sample: None,
    } = table.relation
    else {
        return Err(BindError::Unsupported);
    };
    if !alias.columns.is_empty() || alias.at.is_some() {
        return Err(BindError::Unsupported);
    }
    let qualifier = ident(&alias.name)?;
    let (right_name, right_qualifier) = table_reference(&join.relation)?;
    if qualifier == right_qualifier {
        return Err(BindError::Unsupported);
    }
    let relation = relations
        .iter()
        .find(|r| r.name == right_name)
        .ok_or(BindError::UnknownRelation)?;
    let left = bind_union(query_body(*subquery)?, relations)?;
    let mut columns = Vec::new();
    for field in left.schema().fields() {
        columns.push(JoinColumn {
            side: 0,
            qualifier: qualifier.clone(),
            name: field.name.clone(),
            id: field.id,
            source_id: field.id,
            data_type: field.data_type,
        });
    }
    let mut next_id = left
        .schema()
        .fields()
        .iter()
        .map(|f| f.id.0)
        .max()
        .map_or(Some(0), |id| id.checked_add(1))
        .ok_or(BindError::ResourceLimit)?;
    let mut right_projection = Vec::with_capacity(relation.schema.fields().len());
    for field in relation.schema.fields() {
        let id = FieldId(next_id);
        next_id = next_id.checked_add(1).ok_or(BindError::ResourceLimit)?;
        columns.push(JoinColumn {
            side: 1,
            qualifier: right_qualifier.clone(),
            name: field.name.clone(),
            id,
            source_id: field.id,
            data_type: field.data_type,
        });
        right_projection.push(Projection {
            id,
            name: field.name.clone(),
            expr: Expr::Column(field.id),
        });
    }
    let mut projections = [Vec::new(), right_projection];
    let (keys, computed) = join_keys(condition, &columns, left.schema(), &mut projections)?;
    if computed {
        return Err(BindError::Unsupported);
    }
    let Node::UnionAll {
        left: first,
        right: second,
    } = left.node()
    else {
        unreachable!("validated UNION")
    };
    for (key, _) in &keys {
        let position = left
            .schema()
            .fields()
            .iter()
            .position(|field| field.id == *key)
            .ok_or(BindError::Unsupported)?;
        if !union_key_is_column(first, position, 0)? || !union_key_is_column(second, position, 0)? {
            return Err(BindError::Unsupported);
        }
    }
    let right = Plan::project(
        Plan::source(relation.id, relation.schema.clone()),
        std::mem::take(&mut projections[1]),
    )
    .map_err(BindError::InvalidPlan)?;
    let mut joined = Plan::inner_join(left, right, keys).map_err(BindError::InvalidPlan)?;
    if let Some(predicate) = selection {
        let (expr, _) = join_expression(&predicate, &columns, joined.schema())?;
        joined = Plan::filter(joined, expr).map_err(BindError::InvalidPlan)?;
    }
    if !has_function(&projection) {
        if !groups.is_empty() {
            return Err(BindError::Unsupported);
        }
        if derived_projection {
            return project_join(joined, &projection, &columns);
        }
        let Node::InnerJoin { left, .. } = joined.node() else {
            return Err(BindError::Unsupported);
        };
        let Node::UnionAll {
            left: first,
            right: second,
        } = left.node()
        else {
            return Err(BindError::Unsupported);
        };
        let plain_branch = |branch: &Plan| {
            matches!(branch.node(), Node::Project { input, expressions }
            if matches!(input.node(), Node::Source(_)) && expressions.iter().all(|p| matches!(p.expr, Expr::Column(_))))
        };
        if !plain_branch(first) || !plain_branch(second) {
            return Err(BindError::Unsupported);
        }
        let output = project_join(joined, &projection, &columns)?;
        if !matches!(output.node(), Node::Project { expressions, .. } if expressions.iter().all(|p| matches!(p.expr, Expr::Column(_))))
        {
            return Err(BindError::Unsupported);
        }
        return Ok(output);
    }
    let aggregate = bind_aggregate(
        joined,
        &projection,
        &groups,
        &|expr, schema| join_expression(expr, &columns, schema),
        AggregateContext {
            direct_source: false,
            union_roles: true,
            simple_distinct_join: false,
            staged_join: false,
        },
    )?;
    if !matches!(aggregate.node(), Node::Project { input, .. } if matches!(input.node(), Node::Count { .. } | Node::SumDecimal { .. } | Node::OrderedAggregates { .. }))
    {
        return Err(BindError::Unsupported);
    }
    Ok(aggregate)
}

// Trace an output position through the admitted linear UNION branch without
// inventing an intermediate key expression the incremental path rejects.
fn union_key_is_column(plan: &Plan, index: usize, depth: usize) -> Result<bool, BindError> {
    if depth >= 128 {
        return Err(BindError::ResourceLimit);
    }
    match plan.node() {
        Node::Source(_) => Ok(index < plan.schema().fields().len()),
        Node::Filter { input, .. } => union_key_is_column(input, index, depth + 1),
        Node::Project { input, expressions } => {
            let Some(Projection {
                expr: Expr::Column(id),
                ..
            }) = expressions.get(index)
            else {
                return Ok(false);
            };
            let Some(source) = input.schema().fields().iter().position(|f| f.id == *id) else {
                return Ok(false);
            };
            union_key_is_column(input, source, depth + 1)
        }
        _ => Ok(false),
    }
}
