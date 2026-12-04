//! Raw wide join-SUM expectations without materializing i64 join weights.
use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

#[test]
fn joined_decimal_sum_exceeds_i256_and_cancels_exactly() {
    let ty = DecimalType::new(38, 0).unwrap();
    let left = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "lid".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let right = Schema::new(vec![
        Field {
            id: FieldId(3),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "rid".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(5),
            name: "value".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::sum_decimal(join, vec![], FieldId(5), FieldId(6), "sum".into()).unwrap();
    let max = 10_i128.pow(38) - 1;
    let l = (0..5)
        .map(|i| {
            (
                Row::new(&left, vec![Value::BigInt(1), Value::BigInt(i)]).unwrap(),
                i64::MAX,
            )
        })
        .collect::<Vec<_>>();
    let make_r = |i, value| {
        (
            Row::new(
                &right,
                vec![
                    Value::BigInt(1),
                    Value::BigInt(i),
                    Value::Decimal(Decimal::new(ty, value).unwrap()),
                ],
            )
            .unwrap(),
            i64::MAX,
        )
    };
    let mut r = (0..5).map(|i| make_r(i, max)).collect::<Vec<_>>();
    let limits = ReferenceLimits {
        work: 100_000_000,
        rows: 10_000,
        bytes: 100_000_000,
    };
    let eval = |r: &Vec<(Row, i64)>, limits| {
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), l.clone()), (RelationId(2), r.clone())]),
            limits,
        )
    };
    // Source evaluation stores rows in canonical order, not input order.
    let source = Plan::source(RelationId(2), right.clone());
    let canonical = |rows: &Vec<(Row, i64)>| {
        evaluate(
            &source,
            &Sources::from([(RelationId(2), rows.clone())]),
            limits,
        )
        .unwrap()
        .into_keys()
        .map(|row| match row.values() {
            [_, Value::BigInt(id), Value::Decimal(value)] => (*id, value.coefficient()),
            _ => panic!("unexpected source row"),
        })
        .collect::<Vec<_>>()
    };
    let mut negative_first = (0..10).map(|i| make_r(i, -max)).collect::<Vec<_>>();
    negative_first.extend((10..20).map(|i| make_r(i, max)));
    negative_first.reverse();
    assert_eq!(
        canonical(&negative_first),
        (0..20)
            .map(|i| (i, if i < 10 { -max } else { max }))
            .collect::<Vec<_>>()
    );
    let expected = Row::new(
        plan.schema(),
        vec![Value::Numeric(
            rock_core::scaled_numeric::ScaledNumeric::new(rock_core::NumericInteger::ZERO, 0)
                .unwrap(),
        )],
    )
    .unwrap();
    let alternating = (0..20)
        .map(|i| make_r(i, if i % 2 == 0 { -max } else { max }))
        .collect::<Vec<_>>();
    assert_eq!(
        canonical(&alternating),
        (0..20)
            .map(|i| (i, if i % 2 == 0 { -max } else { max }))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        eval(&alternating, limits),
        Ok(std::collections::BTreeMap::from([(expected.clone(), 1)]))
    );
    assert_eq!(
        eval(&negative_first, limits),
        Ok(std::collections::BTreeMap::from([(expected.clone(), 1)]))
    );
    let prefix = (0..10).map(|i| make_r(i, -max)).collect();
    let prefix_output = evaluate(
        &plan,
        &Sources::from([(RelationId(1), vec![l[0].clone()]), (RelationId(2), prefix)]),
        limits,
    )
    .unwrap();
    let [Value::Numeric(prefix_value)] = prefix_output.keys().next().unwrap().values() else {
        panic!("expected wide numeric prefix");
    };
    assert_eq!(
        prefix_value.to_string(),
        "-85070591730234615847396907784232501248149294082697653841526030922157674987510"
    );
    assert!(prefix_value.try_coefficient().is_none());
    let output = eval(&r, limits).unwrap();
    let [Value::Numeric(value)] = output.keys().next().unwrap().values() else {
        panic!("expected wide numeric result");
    };
    assert_eq!(output.len(), 1);
    assert_eq!(value.scale(), 0);
    assert_eq!(
        value.to_string(),
        "212676479325586539618492269460581253120373235206744134603815077305394187468775"
    );
    let projected = Plan::project(
        plan.clone(),
        vec![Projection {
            id: FieldId(7),
            name: "result".into(),
            expr: Expr::Column(FieldId(6)),
        }],
    )
    .unwrap();
    let projected = evaluate(
        &projected,
        &Sources::from([(RelationId(1), l.clone()), (RelationId(2), r.clone())]),
        limits,
    )
    .unwrap();
    let [Value::Numeric(projected_value)] = projected.keys().next().unwrap().values() else {
        panic!("expected projected wide numeric result");
    };
    assert_eq!(projected_value.to_string(), value.to_string());
    assert_eq!(projected_value.scale(), 0);
    let negative = (0..5).map(|i| make_r(i, -max)).collect();
    let negative_output = eval(&negative, limits).unwrap();
    let [Value::Numeric(negative_value)] = negative_output.keys().next().unwrap().values() else {
        panic!("expected negative wide numeric result");
    };
    assert_eq!(negative_value.to_string(), format!("-{value}"));
    r.extend((5..10).map(|i| make_r(i, -max)));
    assert_eq!(
        canonical(&r),
        (0..10)
            .map(|i| (i, if i < 5 { max } else { -max }))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), l.clone()), (RelationId(2), r.clone())]),
            limits
        ),
        Ok(std::collections::BTreeMap::from([(expected, 1)]))
    );
    // Both inputs are validated even when the other side is empty.
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![]),
                (RelationId(2), vec![(r[0].0.clone(), -1)])
            ]),
            limits
        ),
        Err(EvaluationError::InvalidMultiplicity)
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(l[0].0.clone(), -1)]),
                (RelationId(2), vec![])
            ]),
            limits
        ),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let mut short = limits;
    short.work = 1;
    assert_eq!(eval(&r, short), Err(EvaluationError::WorkLimit));
    let mut short = limits;
    short.bytes = 1;
    assert_eq!(eval(&r, short), Err(EvaluationError::ByteLimit));
}

#[test]
fn joined_sum_preserves_extreme_scale_and_null_sum() {
    for scale in [-1000, 1000] {
        let ty = DecimalType::new(38, scale).unwrap();
        let left = Schema::new(vec![Field {
            id: FieldId(11),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let right = Schema::new(vec![
            Field {
                id: FieldId(12),
                name: "key".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(13),
                name: "amount".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
        ])
        .unwrap();
        let join = Plan::inner_join(
            Plan::source(RelationId(11), left.clone()),
            Plan::source(RelationId(12), right.clone()),
            vec![(FieldId(11), FieldId(12))],
        )
        .unwrap();
        let plan = Plan::sum_decimal(join, vec![], FieldId(13), FieldId(14), "sum".into()).unwrap();
        let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
        let limits = ReferenceLimits {
            work: 10_000_000,
            rows: 100,
            bytes: 10_000_000,
        };
        for (value, seen) in [
            (Value::Decimal(Decimal::new(ty, -7).unwrap()), true),
            (Value::Null, false),
        ] {
            let r = Row::new(&right, vec![Value::BigInt(1), value]).unwrap();
            let sources = Sources::from([
                (RelationId(11), vec![(l.clone(), 2)]),
                (RelationId(12), vec![(r, 1)]),
            ]);
            let generic = evaluate(&plan, &sources, limits).unwrap();
            let [actual] = generic.keys().next().unwrap().values() else {
                panic!("expected one aggregate");
            };
            if seen {
                let Value::Numeric(actual) = actual else {
                    panic!("expected numeric sum");
                };
                assert_eq!(actual.scale(), scale);
                let text = if scale < 0 {
                    format!("-14{}", "0".repeat(1000))
                } else {
                    format!("-0.{}14", "0".repeat(998))
                };
                assert_eq!(actual.to_string(), text);
            } else {
                assert_eq!(actual, &Value::Null);
            }
        }
    }
}

#[test]
fn joined_sum_rejects_ambiguous_numeric_source_rows() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    let left = Schema::new(vec![
        Field {
            id: FieldId(21),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(22),
            name: "payload".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
    ])
    .unwrap();
    let ty = DecimalType::new(10, 2).unwrap();
    let right = Schema::new(vec![
        Field {
            id: FieldId(23),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(24),
            name: "amount".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: false,
        },
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(21), left.clone()),
        Plan::source(RelationId(22), right.clone()),
        vec![(FieldId(21), FieldId(23))],
    )
    .unwrap();
    let plan = Plan::sum_decimal(join, vec![], FieldId(24), FieldId(25), "sum".into()).unwrap();
    let numeric = |coefficient, scale| {
        Value::Numeric(ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap())
    };
    let row = |value| Row::new(&left, vec![Value::BigInt(1), value]).unwrap();
    let right_row = Row::new(
        &right,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(ty, 100).unwrap()),
        ],
    )
    .unwrap();
    let sources = Sources::from([
        (
            RelationId(21),
            vec![(row(numeric(10, 1)), 1), (row(numeric(100, 2)), 1)],
        ),
        (RelationId(22), vec![(right_row, 1)]),
    ]);
    assert_eq!(
        evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                work: 100_000_000,
                rows: 1000,
                bytes: 10_000_000
            }
        ),
        Err(EvaluationError::RepresentationCollision)
    );
}
