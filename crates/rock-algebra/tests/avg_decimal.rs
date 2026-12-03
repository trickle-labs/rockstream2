//! Independent PostgreSQL 18.7 results, with scale checked separately from equality.
use rock_algebra::{EvaluationError, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn schema(ty: DecimalType) -> Schema {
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
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap()
}
fn plan(ty: DecimalType, grouped: bool) -> Plan {
    Plan::avg_decimal(
        Plan::source(RelationId(1), schema(ty)),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap()
}
fn row(ty: DecimalType, group: i64, coeff: Option<i128>) -> Row {
    Row::new(
        &schema(ty),
        vec![
            Value::BigInt(group),
            coeff.map_or(Value::Null, |c| {
                Value::Decimal(Decimal::new(ty, c).unwrap())
            }),
        ],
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
fn result(ty: DecimalType, entries: Vec<(Option<i128>, i64)>) -> String {
    let p = plan(ty, false);
    let src = Sources::from([(
        RelationId(1),
        entries
            .into_iter()
            .enumerate()
            .map(|(i, (v, w))| (row(ty, i as i64, v), w))
            .collect(),
    )]);
    let output = evaluate(&p, &src, limits()).unwrap();
    match &output.keys().next().unwrap().values()[0] {
        Value::Null => "NULL".into(),
        Value::Numeric(n) => n.to_string(),
        other => panic!("{other:?}"),
    }
}
#[test]
fn postgresql_boundaries_and_weighted_values() {
    assert_eq!(result(DecimalType::new(3, 2).unwrap(), vec![]), "NULL");
    assert_eq!(
        result(DecimalType::new(3, 2).unwrap(), vec![(None, 3)]),
        "NULL"
    );
    let ty = DecimalType::new(22, 20).unwrap();
    assert_eq!(
        result(
            ty,
            vec![(Some(100_000_000_000_000_000_001), 1), (Some(0), 1)]
        ),
        "0.50000000000000000001"
    );
    assert_eq!(
        result(
            ty,
            vec![(Some(-100_000_000_000_000_000_001), 1), (Some(0), 1)]
        ),
        "-0.50000000000000000001"
    );
    let ty = DecimalType::new(19, 17).unwrap();
    assert_eq!(
        result(
            ty,
            vec![
                (Some(999_999_999_999_999_999), 1),
                (Some(1_000_000_000_000_000_000), 1)
            ]
        ),
        "10.00000000000000000"
    );
    assert_eq!(
        result(
            ty,
            vec![
                (Some(-999_999_999_999_999_999), 1),
                (Some(-1_000_000_000_000_000_000), 1)
            ]
        ),
        "-10.00000000000000000"
    );
    assert_eq!(
        result(
            DecimalType::new(1, -1000).unwrap(),
            vec![(Some(1), 1), (Some(0), 2)]
        ),
        "3".repeat(1000)
    );
    assert_eq!(
        result(
            DecimalType::new(1, 1000).unwrap(),
            vec![(Some(1), 1), (Some(0), 2)]
        ),
        format!("0.{}", "0".repeat(1000))
    );
    assert_eq!(
        result(
            DecimalType::new(3, 2).unwrap(),
            vec![(Some(125), 3), (Some(-200), 2), (None, 5)]
        ),
        "-0.05000000000000000000"
    );
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    assert_eq!(
        result(
            DecimalType::new(38, 2).unwrap(),
            vec![(Some(max), 2), (Some(-max), 1), (Some(0), 1)]
        ),
        "250000000000000000000000000000000000.00"
    );
    // The count exceeds PostgreSQL AVG's i64 count; PG NUMERIC division supplies this expectation.
    assert_eq!(
        result(
            DecimalType::new(3, 2).unwrap(),
            vec![(Some(100), i64::MAX), (Some(0), 2)]
        ),
        "0.99999999999999999978"
    );
}
#[test]
fn groups_retractions_and_resource_rejection() {
    let ty = DecimalType::new(3, 2).unwrap();
    let p = plan(ty, true);
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(ty, 1, Some(100)), 1),
            (row(ty, 1, Some(300)), 1),
            (row(ty, 2, None), 3),
        ],
    )]);
    let got = evaluate(&p, &src, limits()).unwrap();
    let values: Vec<_> = got.keys().map(|r| format!("{:?}", r.values())).collect();
    assert_eq!(got.len(), 2);
    assert!(values.iter().any(|v| v.contains("Null")));
    let numeric = got
        .keys()
        .find_map(|r| match r.values() {
            [Value::BigInt(1), Value::Numeric(n)] => Some(n),
            _ => None,
        })
        .unwrap();
    assert_eq!(numeric.to_string(), "2.0000000000000000");
    assert_eq!(numeric.scale(), 16);
    let after = Sources::from([(RelationId(1), vec![(row(ty, 1, Some(300)), 1)])]);
    let r = evaluate(&p, &after, limits()).unwrap();
    let [_, Value::Numeric(n)] = r.keys().next().unwrap().values() else {
        panic!()
    };
    assert_eq!(n.to_string(), "3.0000000000000000");
    let mut small = limits();
    small.work = 100_000;
    assert_eq!(evaluate(&p, &src, small), Err(EvaluationError::WorkLimit));
    let mut small = limits();
    small.bytes = 10_000;
    assert_eq!(evaluate(&p, &src, small), Err(EvaluationError::ByteLimit));
    assert_eq!(evaluate(&p, &src, limits()).unwrap(), got);
}
#[test]
fn rejects_wrong_type_and_nested_filter() {
    let ty = DecimalType::new(3, 2).unwrap();
    let src = Plan::source(RelationId(1), schema(ty));
    assert_eq!(
        Plan::avg_decimal(src.clone(), vec![], FieldId(1), FieldId(3), "a".into()),
        Err(PlanError::WrongExpressionType)
    );
    let pred = || rock_algebra::Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let nested = Plan::filter(Plan::filter(src, pred()).unwrap(), pred()).unwrap();
    assert_eq!(
        Plan::avg_decimal(nested, vec![], FieldId(2), FieldId(3), "a".into()),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn direct_join_is_admitted_for_sum_but_rejected_for_decimal_avg() {
    let ty = DecimalType::new(3, 2).unwrap();
    let left = Plan::source(RelationId(1), schema(ty));
    let right = Plan::source(
        RelationId(2),
        Schema::new(vec![Field {
            id: FieldId(4),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        }])
        .unwrap(),
    );
    let joined = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(4))]).unwrap();
    assert!(Plan::sum_decimal(joined.clone(), vec![], FieldId(2), FieldId(5), "s".into()).is_ok());
    assert_eq!(
        Plan::avg_decimal(joined, vec![], FieldId(2), FieldId(5), "a".into()),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn finalization_admission_and_filter() {
    use rock_algebra::Expr;
    let ty = DecimalType::new(3, 2).unwrap();
    let source = Plan::source(RelationId(1), schema(ty));
    let predicate = Expr::Greater(
        Box::new(Expr::Column(FieldId(1))),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let filtered = Plan::filter(source.clone(), predicate).unwrap();
    let avg = Plan::avg_decimal(filtered, vec![], FieldId(2), FieldId(3), "avg".into()).unwrap();
    let plain =
        Plan::sum_decimal(source.clone(), vec![], FieldId(2), FieldId(3), "sum".into()).unwrap();
    let unfiltered =
        Plan::avg_decimal(source, vec![], FieldId(2), FieldId(3), "avg".into()).unwrap();
    let src = Sources::from([(
        RelationId(1),
        vec![(row(ty, 1, Some(200)), 1), (row(ty, -1, Some(900)), 1)],
    )]);
    let got = evaluate(&avg, &src, limits()).unwrap();
    let [Value::Numeric(n)] = got.keys().next().unwrap().values() else {
        panic!()
    };
    assert_eq!(n.to_string(), "2.0000000000000000");
    let mut work = limits();
    work.work = 100_000;
    assert!(evaluate(&plain, &src, work).is_ok());
    assert_eq!(
        evaluate(&unfiltered, &src, work),
        Err(EvaluationError::WorkLimit)
    );
    let mut bytes = limits();
    bytes.bytes = 20_000;
    assert!(evaluate(&plain, &src, bytes).is_ok());
    assert_eq!(
        evaluate(&unfiltered, &src, bytes),
        Err(EvaluationError::ByteLimit)
    );
    assert!(evaluate(&unfiltered, &src, limits()).is_ok());
}

#[test]
fn equal_averages_with_different_scales_cannot_be_projected_into_a_bag() {
    use rock_algebra::{Expr, Projection};
    let ty = DecimalType::new(1, 0).unwrap();
    let aggregate = plan(ty, true);
    let k = 99_999_999;
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(ty, 1, Some(1)), 9999),
            (row(ty, 1, Some(2)), 1),
            (row(ty, 2, Some(1)), 9999 * k),
            (row(ty, 2, Some(2)), k),
        ],
    )]);
    let got = evaluate(&aggregate, &src, limits()).unwrap();
    let actual: Vec<_> = got
        .keys()
        .map(|r| match r.values() {
            [Value::BigInt(_), Value::Numeric(n)] => n.to_string(),
            _ => panic!(),
        })
        .collect();
    assert_eq!(actual, ["1.00010000000000000000", "1.0001000000000000"]);
    assert_eq!(
        rock_algebra::evaluate_avg_representations(&aggregate, &src, limits())
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        rock_algebra::evaluate_representations(&aggregate, &src, limits())
            .unwrap()
            .len(),
        2
    );
    let projected = Plan::project(
        aggregate,
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    assert_eq!(
        evaluate(&projected, &src, limits()),
        Err(EvaluationError::UnsupportedPlan)
    );
    assert_eq!(
        rock_algebra::evaluate_avg_representations(&projected, &src, limits())
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        rock_algebra::evaluate_representations(&projected, &src, limits())
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn representation_aware_decimal_avg_preserves_projected_scales_and_empty_groups() {
    use rock_algebra::{Expr, Projection, evaluate_avg_representations, evaluate_representations};
    let ty = DecimalType::new(1, 0).unwrap();
    let avg = plan(ty, true);
    let projected = Plan::project(
        avg,
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let k = 99_999_999;
    let sources = Sources::from([(
        RelationId(1),
        vec![
            (row(ty, 1, Some(1)), 9999),
            (row(ty, 1, Some(2)), 1),
            (row(ty, 2, Some(1)), 9999 * k),
            (row(ty, 2, Some(2)), k),
        ],
    )]);
    let observed = |rows: std::collections::BTreeMap<rock_algebra::RepresentationRow, i64>| {
        rows.iter()
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!("numeric AVG")
                };
                ((n.to_string(), n.scale()), *w)
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let expected = std::collections::BTreeMap::from([
        (("1.0001000000000000".into(), 16), 1),
        (("1.00010000000000000000".into(), 20), 1),
    ]);
    assert_eq!(
        observed(evaluate_avg_representations(&projected, &sources, limits()).unwrap()),
        expected
    );
    assert_eq!(
        observed(evaluate_representations(&projected, &sources, limits()).unwrap()),
        expected
    );
    let collapsed = Plan::project(projected.clone(), vec![]).unwrap();
    let empty_columns = evaluate_avg_representations(&collapsed, &sources, limits()).unwrap();
    assert_eq!(empty_columns.len(), 1);
    assert_eq!(*empty_columns.values().next().unwrap(), 2);
    assert!(
        evaluate_avg_representations(
            &projected,
            &Sources::from([(RelationId(1), vec![])]),
            limits()
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn projected_decimal_avg_empty_extreme_and_resource_retries() {
    use rock_algebra::{Expr, Projection, evaluate_avg_representations};
    let ty = DecimalType::new(1, -1000).unwrap();
    let aggregate = plan(ty, false);
    let projected = Plan::project(
        aggregate,
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let empty = Sources::from([(RelationId(1), vec![])]);
    let result = evaluate_avg_representations(&projected, &empty, limits()).unwrap();
    assert_eq!(result.len(), 1);
    let (initial, weight) = result.iter().next().unwrap();
    assert_eq!(initial.values(), &[Value::Null]);
    assert_eq!(*weight, 1);
    let sources = Sources::from([(
        RelationId(1),
        vec![(row(ty, 1, Some(1)), 1), (row(ty, 2, Some(0)), 2)],
    )]);
    let result = evaluate_avg_representations(&projected, &sources, limits()).unwrap();
    let (r, w) = result.iter().next().unwrap();
    let [Value::Numeric(n)] = r.values() else {
        panic!("numeric AVG")
    };
    assert_eq!(*w, 1);
    assert_eq!(n.scale(), 0);
    assert_eq!(n.to_string(), "3".repeat(1000));
    let invalid = Sources::from([(RelationId(1), vec![(row(ty, 1, Some(1)), -1)])]);
    assert_eq!(
        evaluate_avg_representations(&projected, &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    for (rows, bytes, work, expected) in [
        (0, 10_000_000, 2_000_000_000, EvaluationError::RowLimit),
        (10_000, 0, 2_000_000_000, EvaluationError::ByteLimit),
        (10_000, 10_000_000, 0, EvaluationError::WorkLimit),
    ] {
        assert_eq!(
            evaluate_avg_representations(
                &projected,
                &sources,
                ReferenceLimits { rows, bytes, work }
            ),
            Err(expected)
        );
        assert_eq!(
            evaluate_avg_representations(&projected, &sources, limits()).unwrap(),
            result
        );
    }
}
