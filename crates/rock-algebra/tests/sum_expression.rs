//! Raw SUM(expression) snapshots, independent of the reference aggregation.
use rock_algebra::{
    EvaluationError, Expr, Plan, PlanError, Projection, ReferenceLimits, Sources, evaluate,
};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(g: Option<i64>, v: Option<i64>, tag: i64) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
            Value::BigInt(tag),
        ],
    )
    .unwrap()
}
fn add_one() -> Expr {
    Expr::Add(
        Box::new(Expr::Column(FieldId(2))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    )
}
fn source() -> Plan {
    Plan::source(RelationId(1), schema())
}
fn plan(grouped: bool) -> Plan {
    Plan::sum_bigint_expr(
        source(),
        if grouped { vec![FieldId(1)] } else { vec![] },
        add_one(),
        FieldId(4),
        "sum".into(),
    )
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        rows: 10000,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn get_number(row: &Row) -> Option<i128> {
    match row.values().last().unwrap() {
        Value::Numeric(n) => Some(n.try_coefficient().unwrap().as_i128()),
        Value::Null => None,
        _ => panic!(),
    }
}
#[test]
fn raw_grouped_null_retraction_and_empty() {
    let p = plan(true);
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(Some(1), Some(2), 1), 2),
            (row(Some(1), Some(-1), 2), 3),
            (row(Some(2), None, 3), 1),
        ],
    )]);
    let got = evaluate(&p, &src, limits()).unwrap();
    assert_eq!(got.len(), 2);
    let a = got
        .keys()
        .find(|r| r.values()[0] == Value::BigInt(1))
        .unwrap();
    assert_eq!(get_number(a), Some(6));
    let b = got
        .keys()
        .find(|r| r.values()[0] == Value::BigInt(2))
        .unwrap();
    assert_eq!(get_number(b), None);
    let after = Sources::from([(RelationId(1), vec![(row(Some(1), Some(-1), 2), 3)])]);
    let got = evaluate(&p, &after, limits()).unwrap();
    assert_eq!(get_number(got.keys().next().unwrap()), Some(0));
    assert!(
        evaluate(&p, &Sources::from([(RelationId(1), vec![])]), limits())
            .unwrap()
            .is_empty()
    );
    let empty = evaluate(
        &plan(false),
        &Sources::from([(RelationId(1), vec![])]),
        limits(),
    )
    .unwrap();
    assert_eq!(get_number(empty.keys().next().unwrap()), None);
}
#[test]
fn direct_expression_keeps_distinct_source_rows_before_aggregation() {
    let input = Sources::from([(
        RelationId(1),
        vec![
            (row(Some(1), Some(0), 1), i64::MAX),
            (row(Some(1), Some(0), 2), i64::MAX),
        ],
    )]);
    let got = evaluate(&plan(false), &input, limits()).unwrap();
    assert_eq!(
        get_number(got.keys().next().unwrap()),
        Some(i128::from(i64::MAX) * 2)
    );
    // Negative control: an intermediate projection merges the rows and exceeds the Bag's i64 weight.
    let projected = Plan::project(
        source(),
        vec![Projection {
            id: FieldId(8),
            name: "x".into(),
            expr: add_one(),
        }],
    )
    .unwrap();
    assert_eq!(
        evaluate(&projected, &input, limits()),
        Err(EvaluationError::Overflow)
    );
    // Existing source bags also require each identical source row's combined
    // multiplicity to fit i64; the expression slice does not change that rule.
    let duplicate = row(Some(1), Some(0), 1);
    let duplicate_input = Sources::from([(
        RelationId(1),
        vec![(duplicate.clone(), i64::MAX), (duplicate, 1)],
    )]);
    assert_eq!(
        evaluate(&plan(false), &duplicate_input, limits()),
        Err(EvaluationError::Overflow)
    );
}
#[test]
fn evaluates_errors_and_validates_all_source_rows() {
    let overflow = Sources::from([(RelationId(1), vec![(row(Some(1), Some(i64::MAX), 1), 1)])]);
    assert_eq!(
        evaluate(&plan(false), &overflow, limits()),
        Err(EvaluationError::Overflow)
    );
    let expr = Expr::Add(
        Box::new(Expr::Literal {
            value: Value::Null,
            data_type: LogicalType::BigInt,
        }),
        Box::new(Expr::Add(
            Box::new(Expr::Literal {
                value: Value::BigInt(i64::MAX),
                data_type: LogicalType::BigInt,
            }),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
    );
    let p = Plan::sum_bigint_expr(source(), vec![], expr, FieldId(4), "s".into()).unwrap();
    let src = Sources::from([(RelationId(1), vec![(row(Some(1), Some(1), 1), 1)])]);
    assert_eq!(evaluate(&p, &src, limits()), Err(EvaluationError::Overflow));
    let invalid = Sources::from([(
        RelationId(1),
        vec![
            (row(Some(1), Some(i64::MAX), 1), 1),
            (row(Some(2), Some(1), 2), -1),
        ],
    )]);
    assert_eq!(
        evaluate(&plan(false), &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
}
#[test]
fn filter_and_rejection_are_explicit() {
    let pred = Expr::Greater(
        Box::new(Expr::Column(FieldId(1))),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let filtered = Plan::filter(source(), pred).unwrap();
    let p = Plan::sum_bigint_expr(filtered, vec![], add_one(), FieldId(4), "s".into()).unwrap();
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(Some(1), Some(2), 1), 1),
            (row(Some(-1), Some(i64::MAX), 2), 1),
        ],
    )]);
    assert_eq!(
        get_number(evaluate(&p, &src, limits()).unwrap().keys().next().unwrap()),
        Some(3)
    );
    let wrong = Expr::Equal(
        Box::new(Expr::Column(FieldId(1))),
        Box::new(Expr::Column(FieldId(2))),
    );
    assert_eq!(
        Plan::sum_bigint_expr(source(), vec![], wrong, FieldId(4), "s".into()),
        Err(PlanError::WrongExpressionType)
    );
    let proj = Plan::project(
        source(),
        vec![Projection {
            id: FieldId(8),
            name: "x".into(),
            expr: add_one(),
        }],
    )
    .unwrap();
    assert_eq!(
        Plan::sum_bigint_expr(
            proj,
            vec![],
            Expr::Column(FieldId(8)),
            FieldId(4),
            "s".into()
        ),
        Err(PlanError::WrongExpressionType)
    );
    let mut low = limits();
    low.work = 10;
    assert_eq!(evaluate(&p, &src, low), Err(EvaluationError::WorkLimit));
    assert!(evaluate(&p, &src, limits()).is_ok());
}

#[test]
fn projected_batch_agrees_when_its_multiplicities_fit() {
    let input = Sources::from([(
        RelationId(1),
        vec![
            (row(Some(1), Some(2), 1), 2),
            (row(Some(1), Some(-1), 2), 1),
            (row(Some(2), None, 3), 3),
        ],
    )]);
    let direct = evaluate(&plan(false), &input, limits()).unwrap();
    let projected = Plan::project(
        source(),
        vec![Projection {
            id: FieldId(8),
            name: "x".into(),
            expr: add_one(),
        }],
    )
    .unwrap();
    let intermediate = evaluate(&projected, &input, limits()).unwrap();
    let batch_input = Sources::from([(RelationId(9), intermediate.into_iter().collect())]);
    let batch = Plan::sum_bigint(
        Plan::source(RelationId(9), projected.schema().clone()),
        vec![],
        FieldId(8),
        FieldId(9),
        "s".into(),
    )
    .unwrap();
    let batch_result = evaluate(&batch, &batch_input, limits()).unwrap();
    assert_eq!(get_number(direct.keys().next().unwrap()), Some(6));
    assert_eq!(get_number(batch_result.keys().next().unwrap()), Some(6));
}

#[test]
fn bounded_expression_work_rejects_and_retries() {
    let input = Sources::from([(RelationId(1), vec![(row(Some(1), Some(2), 1), 1)])]);
    let p = plan(false);
    let mut bound = limits();
    bound.work = 17_800;
    assert_eq!(evaluate(&p, &input, bound), Err(EvaluationError::WorkLimit));
    assert_eq!(
        get_number(
            evaluate(&p, &input, limits())
                .unwrap()
                .keys()
                .next()
                .unwrap()
        ),
        Some(3)
    );
}

#[test]
fn numeric_source_collision_is_rejected_before_sum_expression() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
    ])
    .unwrap();
    let plan = Plan::sum_bigint_expr(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        Expr::Column(FieldId(1)),
        FieldId(3),
        "sum".into(),
    )
    .unwrap();
    let row = |coefficient, scale| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(2),
                Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
                ),
            ],
        )
        .unwrap()
    };
    let input = Sources::from([(RelationId(1), vec![(row(10, 1), 1), (row(100, 2), 1)])]);
    assert_eq!(
        evaluate(&plan, &input, limits()),
        Err(EvaluationError::RepresentationCollision)
    );
}
