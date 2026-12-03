//! Independent complete-cut expectations for direct BIGINT SUM.
use rock_algebra::{
    EvaluationError, Expr, Plan, PlanError, Projection, ReferenceLimits, Sources, evaluate,
};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, RowError, Schema, Value,
};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(g: Option<&str>, v: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, |s| Value::Text(s.into())),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool) -> Plan {
    Plan::sum_bigint(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "sum".into(),
    )
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 1_000_000,
        rows: 10_000,
        bytes: 10_000_000,
    }
}
fn result(p: &Plan, v: Vec<Value>) -> Row {
    Row::new(p.schema(), v).unwrap()
}
fn n(v: i64) -> Value {
    Value::Numeric(NumericInteger::from(v).into())
}

#[test]
fn sum_narrow_integer_inputs_return_bigint() {
    for data_type in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type,
            nullable: true,
        }])
        .unwrap();
        let p = Plan::sum_bigint(
            Plan::source(RelationId(1), schema.clone()),
            vec![],
            FieldId(1),
            FieldId(2),
            "sum".into(),
        )
        .unwrap();
        assert_eq!(p.schema().fields()[0].data_type, LogicalType::BigInt);
        let v = if data_type == LogicalType::SmallInt {
            Value::SmallInt(-3)
        } else {
            Value::Integer(-3)
        };
        let row = Row::new(&schema, vec![v]).unwrap();
        assert_eq!(
            evaluate(
                &p,
                &Sources::from([(RelationId(1), vec![(row, 2)])]),
                limits()
            ),
            Ok(BTreeMap::from([(result(&p, vec![Value::BigInt(-6)]), 1)]))
        );
    }
}

#[test]
fn empty_null_and_weighted_cuts() {
    let empty = Sources::from([(RelationId(1), vec![])]);
    let plain = plan(false);
    let grouped = plan(true);
    assert_eq!(
        evaluate(&plain, &empty, limits()),
        Ok(BTreeMap::from([(result(&plain, vec![Value::Null]), 1)]))
    );
    assert_eq!(evaluate(&grouped, &empty, limits()), Ok(BTreeMap::new()));
    let first = Sources::from([(
        RelationId(1),
        vec![
            (row(Some("a"), Some(7)), 3),
            (row(Some("a"), Some(-2)), 2),
            (row(Some("a"), None), 4),
            (row(None, None), 2),
            (row(Some("z"), Some(0)), 1),
        ],
    )]);
    assert_eq!(
        evaluate(&grouped, &first, limits()),
        Ok(BTreeMap::from([
            (result(&grouped, vec![Value::Text("a".into()), n(17)]), 1),
            (result(&grouped, vec![Value::Null, Value::Null]), 1),
            (result(&grouped, vec![Value::Text("z".into()), n(0)]), 1),
        ]))
    );
    // The next complete cut represents retracting all non-NULL values in a.
    let after = Sources::from([(
        RelationId(1),
        vec![(row(Some("a"), None), 4), (row(None, None), 2)],
    )]);
    assert_eq!(
        evaluate(&grouped, &after, limits()),
        Ok(BTreeMap::from([
            (
                result(&grouped, vec![Value::Text("a".into()), Value::Null]),
                1
            ),
            (result(&grouped, vec![Value::Null, Value::Null]), 1),
        ]))
    );
    assert_eq!(
        evaluate(&plain, &after, limits()),
        Ok(BTreeMap::from([(result(&plain, vec![Value::Null]), 1)]))
    );
}

#[test]
fn exact_wide_finalization_and_cancellation() {
    let p = plan(false);
    let inputs = Sources::from([(
        RelationId(1),
        vec![
            (row(Some("a"), Some(i64::MIN)), i64::MAX),
            (row(Some("b"), Some(i64::MIN)), i64::MAX),
            (row(Some("c"), Some(i64::MIN)), i64::MAX),
        ],
    )]);
    let exact: NumericInteger = "-255211775190703847569860839463261831168".parse().unwrap();
    assert_eq!(
        evaluate(&p, &inputs, limits()),
        Ok(BTreeMap::from([(
            result(&p, vec![Value::Numeric(exact.into())]),
            1
        )]))
    );
    let cancellation = Sources::from([(
        RelationId(1),
        vec![
            (row(Some("a"), Some(i64::MAX)), i64::MAX),
            (row(Some("b"), Some(-i64::MAX)), i64::MAX),
        ],
    )]);
    assert_eq!(
        evaluate(&p, &cancellation, limits()),
        Ok(BTreeMap::from([(result(&p, vec![n(0)]), 1)]))
    );
}

#[test]
fn admission_types_and_limits() {
    let p = plan(false);
    assert_eq!(p.schema().fields()[0].data_type, LogicalType::Numeric);
    assert!(p.schema().fields()[0].nullable);
    assert_eq!(
        Row::new(p.schema(), vec![Value::BigInt(0)]),
        Err(RowError::WrongType(FieldId(3)))
    );
    assert!(result(&p, vec![n(-1)]) < result(&p, vec![n(0)]));
    assert_ne!(n(0), Value::BigInt(0));
    let bad_compare = Expr::Equal(
        Box::new(Expr::Column(FieldId(3))),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    assert_eq!(
        Plan::filter(p.clone(), bad_compare),
        Err(PlanError::WrongExpressionType)
    );

    assert_eq!(
        Plan::count(p.clone(), vec![FieldId(3)], None, FieldId(5), "c".into()),
        Err(PlanError::WrongExpressionType)
    );
    let projected = Plan::project(
        p.clone(),
        vec![Projection {
            id: FieldId(6),
            name: "s".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    assert_eq!(
        projected.schema().fields()[0].data_type,
        LogicalType::Numeric
    );
    let projected_input = Sources::from([(RelationId(1), vec![(row(Some("x"), Some(7)), 2)])]);
    assert_eq!(
        evaluate(&projected, &projected_input, limits()),
        Ok(BTreeMap::from([(result(&projected, vec![n(14)]), 1)]))
    );
    let numeric_group_source = Plan::source(
        RelationId(3),
        Schema::new(vec![
            Field {
                id: FieldId(4),
                name: "n".into(),
                data_type: LogicalType::Numeric,
                nullable: true,
            },
            Field {
                id: FieldId(5),
                name: "v".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
        ])
        .unwrap(),
    );
    assert_eq!(
        Plan::sum_bigint(
            numeric_group_source,
            vec![FieldId(4)],
            FieldId(5),
            FieldId(6),
            "s".into()
        ),
        Err(PlanError::WrongExpressionType)
    );
    let numeric_eq = Expr::Equal(
        Box::new(Expr::Column(FieldId(3))),
        Box::new(Expr::Column(FieldId(3))),
    );
    assert_eq!(
        Plan::filter(p.clone(), numeric_eq),
        Err(PlanError::WrongExpressionType)
    );
    let numeric_schema = Schema::new(vec![Field {
        id: FieldId(4),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: true,
    }])
    .unwrap();
    assert_eq!(
        Plan::inner_join(
            p.clone(),
            Plan::source(RelationId(2), numeric_schema),
            vec![(FieldId(3), FieldId(4))]
        ),
        Err(PlanError::WrongExpressionType)
    );
    let source = || Plan::source(RelationId(1), schema());
    assert_eq!(
        Plan::sum_bigint(source(), vec![], FieldId(1), FieldId(3), "s".into()),
        Err(PlanError::WrongExpressionType)
    );
    assert_eq!(
        Plan::sum_bigint(source(), vec![], FieldId(99), FieldId(3), "s".into()),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    let filtered = Plan::filter(
        source(),
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let filtered = Plan::filter(
        filtered,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert_eq!(
        Plan::sum_bigint(filtered, vec![], FieldId(2), FieldId(3), "s".into()),
        Err(PlanError::WrongExpressionType)
    );
    let invalid = Sources::from([(RelationId(1), vec![(row(None, Some(1)), -1)])]);
    assert_eq!(
        evaluate(&p, &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let empty = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(
        evaluate(
            &p,
            &empty,
            ReferenceLimits {
                work: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::WorkLimit)
    );
    assert_eq!(
        evaluate(
            &p,
            &empty,
            ReferenceLimits {
                rows: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::RowLimit)
    );
    assert_eq!(
        evaluate(
            &p,
            &empty,
            ReferenceLimits {
                bytes: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::ByteLimit)
    );
}

#[test]
fn decimal_group_keys_and_derived_numeric_results_remain_distinct() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(6, 2).unwrap();
    let decimal = |n| Value::Decimal(Decimal::new(ty, n).unwrap());
    let schema = Schema::new(vec![
        Field {
            id: FieldId(10),
            name: "g".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
        Field {
            id: FieldId(11),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let src = Plan::source(RelationId(2), schema.clone());
    assert_eq!(
        Plan::sum_bigint(src.clone(), vec![], FieldId(10), FieldId(12), "sum".into()),
        Err(PlanError::WrongExpressionType)
    );
    let plan = Plan::sum_bigint(
        src,
        vec![FieldId(10)],
        FieldId(11),
        FieldId(12),
        "sum".into(),
    )
    .unwrap();
    let inputs = Sources::from([(
        RelationId(2),
        vec![
            (
                Row::new(&schema, vec![decimal(125), Value::BigInt(3)]).unwrap(),
                2,
            ),
            (
                Row::new(&schema, vec![decimal(125), Value::Null]).unwrap(),
                1,
            ),
            (
                Row::new(&schema, vec![Value::Null, Value::BigInt(-2)]).unwrap(),
                3,
            ),
        ],
    )]);
    assert_eq!(
        evaluate(&plan, &inputs, limits()),
        Ok(BTreeMap::from([
            (result(&plan, vec![decimal(125), n(6)]), 1),
            (result(&plan, vec![Value::Null, n(-6)]), 1),
        ]))
    );
    assert_eq!(
        Row::new(plan.schema(), vec![decimal(125), decimal(600)]),
        Err(RowError::WrongType(FieldId(12)))
    );
    assert_eq!(
        Row::new(plan.schema(), vec![n(1), n(6)]),
        Err(RowError::WrongType(FieldId(10)))
    );
}
