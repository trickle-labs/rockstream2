//! Temporary fail-closed guard for physical NUMERIC source representations.
use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};

fn field(id: u64, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable,
    }
}
fn source_schema(numeric: bool) -> Schema {
    let mut fields = vec![field(1, LogicalType::BigInt, false)];
    if numeric {
        fields.push(field(2, LogicalType::Numeric, true));
    }
    Schema::new(fields).unwrap()
}
fn right_schema() -> Schema {
    Schema::new(vec![field(3, LogicalType::BigInt, false)]).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn direct(left: Schema, right: Schema) -> Plan {
    Plan::inner_join(
        Plan::source(RelationId(1), left),
        Plan::source(RelationId(2), right),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}

#[test]
fn scale_only_replacement_source_is_rejected_before_join_construction() {
    let p = direct(source_schema(true), right_schema());
    assert!(matches!(
        JoinEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}
#[test]
fn cross_scale_retraction_source_is_rejected_before_join_construction() {
    let p = direct(source_schema(true), right_schema());
    assert!(matches!(
        JoinEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn numeric_physical_sources_fail_closed_through_sides_aliases_self_and_consumers() {
    let l = source_schema(true);
    let r = right_schema();
    let direct_left = direct(l.clone(), r.clone());
    let right_numeric = Schema::new(vec![
        field(3, LogicalType::BigInt, false),
        field(4, LogicalType::Numeric, true),
    ])
    .unwrap();
    let direct_right = direct(source_schema(false), right_numeric);
    let projected = Plan::project(
        direct_left.clone(),
        vec![Projection {
            id: FieldId(9),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let left_aliased = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let filtered = Plan::filter(
        left_aliased,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let aliases = Plan::inner_join(
        filtered,
        Plan::source(RelationId(2), r),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let self_right = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![
            Projection {
                id: FieldId(21),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(22),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let self_join = Plan::inner_join(
        Plan::source(RelationId(1), l),
        self_right,
        vec![(FieldId(1), FieldId(21))],
    )
    .unwrap();
    for p in [
        &direct_left,
        &direct_right,
        &projected,
        &aliases,
        &self_join,
    ] {
        assert!(matches!(
            JoinEngine::new(p, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
    let count = Plan::count(direct_left, vec![], None, FieldId(20), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&count, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn nonnumeric_source_and_null_numeric_literal_remain_admitted() {
    let left = source_schema(false);
    let right = right_schema();
    let joined = direct(left.clone(), right.clone());
    let p = Plan::project(
        joined,
        vec![Projection {
            id: FieldId(9),
            name: "n".into(),
            expr: Expr::Literal {
                value: Value::Null,
                data_type: LogicalType::Numeric,
            },
        }],
    )
    .unwrap();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
    let r = Row::new(&right, vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)]).unwrap(),
        &[(Row::new(p.schema(), vec![Value::Null]).unwrap(), 1)]
    );
}

#[test]
fn constructor_work_and_byte_limits_still_apply() {
    let p = direct(source_schema(true), right_schema());
    let mut b = limits();
    b.work = 0;
    assert!(matches!(JoinEngine::new(&p, b), Err(Error::WorkLimit)));
    let mut b = limits();
    b.bytes = 0;
    assert!(matches!(JoinEngine::new(&p, b), Err(Error::ByteLimit)));
}

#[test]
fn nullable_declared_decimal_physical_source_still_executes() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(8, 2).unwrap();
    let left = Schema::new(vec![
        field(1, LogicalType::BigInt, false),
        field(2, LogicalType::Decimal(ty), true),
    ])
    .unwrap();
    let right = right_schema();
    let p = direct(left.clone(), right.clone());
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let r = Row::new(&right, vec![Value::BigInt(1)]).unwrap();
    let with_decimal = Row::new(
        &left,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(ty, 125).unwrap()),
        ],
    )
    .unwrap();
    let with_null = Row::new(&left, vec![Value::BigInt(1), Value::Null]).unwrap();
    let changes = e
        .apply(
            Epoch(0),
            &vec![(with_decimal, 1), (with_null, 1)],
            &vec![(r, 1)],
        )
        .unwrap();
    assert_eq!(changes.len(), 2);
    assert!(
        changes
            .iter()
            .any(|(r, n)| *n == 1 && matches!(r.values()[1], Value::Null))
    );
    assert!(changes.iter().any(
        |(r, n)| *n == 1 && matches!(r.values()[1], Value::Decimal(d) if d.coefficient()==125)
    ));
}
