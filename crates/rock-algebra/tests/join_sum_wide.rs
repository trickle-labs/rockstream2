//! Raw wide join-SUM expectations without materializing i64 join weights.
use rock_algebra::{
    EvaluationError, Plan, ReferenceLimits, Sources, evaluate, evaluate_wide_join_sum,
};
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
        evaluate_wide_join_sum(
            &plan,
            &Sources::from([(RelationId(1), l.clone()), (RelationId(2), r.clone())]),
            limits,
        )
    };
    assert_eq!(
        evaluate_wide_join_sum(
            &Plan::source(RelationId(1), left.clone()),
            &Sources::new(),
            limits
        ),
        Err(EvaluationError::UnsupportedWidePlan)
    );
    let output = eval(&r, limits).unwrap();
    let (rows, scale) = output;
    assert_eq!(scale, 0);
    let (value, seen) = rows.values().next().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(*seen);
    assert_eq!(
        value.to_string(),
        "212676479325586539618492269460581253120373235206744134603815077305394187468775"
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), l.clone()), (RelationId(2), r.clone())]),
            limits
        ),
        Err(EvaluationError::Overflow)
    );
    r.extend((5..10).map(|i| make_r(i, -max)));
    let output = eval(&r, limits).unwrap();
    let (value, seen) = output.0.values().next().unwrap();
    assert!(*seen);
    assert_eq!(value.to_string(), "0");
    let expected = Row::new(
        plan.schema(),
        vec![Value::Numeric(
            rock_core::scaled_numeric::ScaledNumeric::new(rock_core::NumericInteger::ZERO, 0)
                .unwrap(),
        )],
    )
    .unwrap();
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
fn wide_api_preserves_extreme_scale_and_null_sum() {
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
        for (value, expected, seen) in [
            (Value::Decimal(Decimal::new(ty, -7).unwrap()), "-14", true),
            (Value::Null, "0", false),
        ] {
            let r = Row::new(&right, vec![Value::BigInt(1), value]).unwrap();
            let sources = Sources::from([
                (RelationId(11), vec![(l.clone(), 2)]),
                (RelationId(12), vec![(r, 1)]),
            ]);
            let (result, actual_scale) = evaluate_wide_join_sum(&plan, &sources, limits).unwrap();
            assert_eq!(actual_scale, scale);
            let (coefficient, actual_seen) = result.values().next().unwrap();
            assert_eq!(coefficient.to_string(), expected);
            assert_eq!(*actual_seen, seen);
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
