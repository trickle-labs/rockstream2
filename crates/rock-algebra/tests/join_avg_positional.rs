//! Reference admission and raw expectations for identity-preserving join aliases.
use rock_algebra::{
    EvaluationError, Expr, Plan, PlanError, Projection, ReferenceLimits, Sources, evaluate,
    evaluate_avg_representations,
};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn rename(p: Plan, ids: &[u64]) -> Plan {
    let projections = p
        .schema()
        .fields()
        .iter()
        .zip(ids)
        .map(|(f, id)| Projection {
            id: FieldId(*id),
            name: format!("alias{id}"),
            expr: Expr::Column(f.id),
        })
        .collect();
    Plan::project(p, projections).unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        rows: 10_000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn full_ordered_aliases_preserve_exact_weighted_avg_and_binding() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(ty)),
        field(6, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let left_direct = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21, 22, 23]),
        vec![(FieldId(1), FieldId(20))],
    )
    .unwrap();
    assert!(Plan::avg_decimal(left_direct, vec![], FieldId(22), FieldId(30), "avg".into()).is_ok());
    let right_direct = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(10), FieldId(3))],
    )
    .unwrap();
    assert!(Plan::avg_decimal(right_direct, vec![], FieldId(5), FieldId(30), "avg".into()).is_ok());
    let join = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21, 22, 23]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let grouped = Plan::avg_decimal(
        join.clone(),
        vec![FieldId(11)],
        FieldId(22),
        FieldId(30),
        "avg".into(),
    )
    .unwrap();
    let wrong = Plan::avg_decimal(
        join,
        vec![FieldId(11)],
        FieldId(23),
        FieldId(30),
        "avg".into(),
    )
    .unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let rr = |id, a, b| {
        Row::new(
            &r,
            vec![
                Value::BigInt(1),
                Value::BigInt(id),
                Value::Decimal(Decimal::new(ty, a).unwrap()),
                Value::Decimal(Decimal::new(ty, b).unwrap()),
            ],
        )
        .unwrap()
    };
    let src = Sources::from([
        (RelationId(1), vec![(left, i64::MAX)]),
        (
            RelationId(2),
            vec![(rr(1, 200, 1000), i64::MAX), (rr(2, 600, 1800), i64::MAX)],
        ),
    ]);
    let plain_join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plain = Plan::avg_decimal(
        plain_join,
        vec![FieldId(2)],
        FieldId(5),
        FieldId(30),
        "avg".into(),
    )
    .unwrap();
    for is_work in [true, false] {
        let minimum = |plan: &Plan| {
            let (mut low, mut high) = (0, if is_work { 1_000_000_000 } else { 100_000_000 });
            assert!(evaluate(plan, &src, limits()).is_ok());
            while low + 1 < high {
                let mid = low + (high - low) / 2;
                let mut cap = limits();
                if is_work {
                    cap.work = mid;
                } else {
                    cap.bytes = mid;
                }
                if evaluate(plan, &src, cap).is_ok() {
                    high = mid;
                } else {
                    low = mid;
                }
            }
            high
        };
        let (direct, aliased) = (minimum(&plain), minimum(&grouped));
        assert!(aliased > direct, "aliases must be charged");
        eprintln!(
            "joined AVG {} direct={direct} aliased={aliased}",
            if is_work { "work" } else { "bytes" }
        );
    }
    for (plan, expected) in [
        (&grouped, "4.0000000000000000"),
        (&wrong, "14.0000000000000000"),
    ] {
        let bag = evaluate(plan, &src, limits()).unwrap();
        assert_eq!(bag.len(), 1);
        let (row, weight) = bag.first_key_value().unwrap();
        assert_eq!(*weight, 1);
        let [Value::BigInt(9), Value::Numeric(n)] = row.values() else {
            panic!("grouped AVG")
        };
        assert_eq!(n.scale(), 16);
        assert_eq!(n.to_string(), expected);
    }
    // Remove one whole weighted source row, retaining the physical aliases.
    let remaining = Sources::from([
        (RelationId(1), src[&RelationId(1)].clone()),
        (RelationId(2), vec![(rr(2, 600, 1800), i64::MAX)]),
    ]);
    let after = evaluate(&grouped, &remaining, limits()).unwrap();
    let [Value::BigInt(9), Value::Numeric(n)] = after.keys().next().unwrap().values() else {
        panic!("remaining group")
    };
    assert_eq!(n.scale(), 16);
    assert_eq!(n.to_string(), "6.0000000000000000");
    let null = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::BigInt(3),
            Value::Null,
            Value::Decimal(Decimal::new(ty, 1800).unwrap()),
        ],
    )
    .unwrap();
    let all_null = Sources::from([
        (RelationId(1), src[&RelationId(1)].clone()),
        (RelationId(2), vec![(null, 1)]),
    ]);
    let bag = evaluate(&grouped, &all_null, limits()).unwrap();
    assert!(matches!(
        bag.keys().next().unwrap().values(),
        [Value::BigInt(9), Value::Null]
    ));
    let empty = Sources::from([
        (RelationId(1), src[&RelationId(1)].clone()),
        (RelationId(2), vec![]),
    ]);
    assert!(evaluate(&grouped, &empty, limits()).unwrap().is_empty());
    let invalid_left = Sources::from([
        (RelationId(1), vec![(src[&RelationId(1)][0].0.clone(), -1)]),
        (RelationId(2), vec![]),
    ]);
    let invalid_right = Sources::from([
        (RelationId(1), vec![]),
        (RelationId(2), vec![(rr(2, 600, 1800), -1)]),
    ]);
    assert_eq!(
        evaluate(&grouped, &invalid_left, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    assert_eq!(
        evaluate(&grouped, &invalid_right, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let projected = Plan::project(
        grouped,
        vec![Projection {
            id: FieldId(31),
            name: "only_avg".into(),
            expr: Expr::Column(FieldId(30)),
        }],
    )
    .unwrap();
    assert_eq!(
        evaluate(&projected, &src, limits()),
        Err(EvaluationError::UnsupportedPlan)
    );
    let got = evaluate_avg_representations(&projected, &src, limits()).unwrap();
    let [Value::Numeric(value)] = got.keys().next().unwrap().values() else {
        panic!("projected AVG")
    };
    assert_eq!(value.scale(), 16);
    assert_eq!(value.to_string(), "4.0000000000000000");
    let mut short = limits();
    short.work = 0;
    assert_eq!(
        evaluate_avg_representations(&projected, &src, short),
        Err(EvaluationError::WorkLimit)
    );
    let mut short = limits();
    short.bytes = 0;
    assert_eq!(
        evaluate_avg_representations(&projected, &src, short),
        Err(EvaluationError::ByteLimit)
    );
}
#[test]
fn aliases_must_preserve_all_columns_in_order_and_distinct_sources() {
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let source = || Plan::source(RelationId(1), schema.clone());
    let left = rename(source(), &[10, 11]);
    let right = rename(source(), &[20, 21]);
    let self_join = Plan::inner_join(left, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    assert_eq!(
        Plan::avg_decimal(self_join, vec![], FieldId(21), FieldId(30), "a".into()),
        Err(PlanError::WrongExpressionType)
    );
    let mixed_self = Plan::inner_join(
        source(),
        rename(source(), &[20, 21]),
        vec![(FieldId(1), FieldId(20))],
    )
    .unwrap();
    assert_eq!(
        Plan::avg_decimal(mixed_self, vec![], FieldId(21), FieldId(30), "a".into()),
        Err(PlanError::WrongExpressionType)
    );
    let other = || Plan::source(RelationId(2), schema.clone());
    for (expressions, key) in [
        (
            vec![Projection {
                id: FieldId(10),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            }],
            FieldId(10),
        ),
        (
            vec![
                Projection {
                    id: FieldId(10),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
            ],
            FieldId(11),
        ),
        (
            vec![
                Projection {
                    id: FieldId(10),
                    name: "computed".into(),
                    expr: Expr::Add(
                        Box::new(Expr::Column(FieldId(1))),
                        Box::new(Expr::Literal {
                            value: Value::BigInt(0),
                            data_type: LogicalType::BigInt,
                        }),
                    ),
                },
                Projection {
                    id: FieldId(11),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
            FieldId(10),
        ),
    ] {
        let bad = Plan::project(source(), expressions).unwrap();
        let join =
            Plan::inner_join(bad, rename(other(), &[20, 21]), vec![(key, FieldId(20))]).unwrap();
        assert_eq!(
            Plan::avg_decimal(join, vec![], FieldId(21), FieldId(30), "a".into()),
            Err(PlanError::WrongExpressionType)
        );
    }
    let nested = rename(rename(source(), &[10, 11]), &[40, 41]);
    let join = Plan::inner_join(
        nested,
        rename(other(), &[20, 21]),
        vec![(FieldId(40), FieldId(20))],
    )
    .unwrap();
    assert_eq!(
        Plan::avg_decimal(join, vec![], FieldId(21), FieldId(30), "a".into()),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn positional_alias_keeps_numeric_source_collision_fence() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Numeric),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let plan = Plan::avg_decimal(join, vec![], FieldId(21), FieldId(30), "avg".into()).unwrap();
    let row = |coefficient, scale| {
        Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
                ),
            ],
        )
        .unwrap()
    };
    let rhs = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(ty, 100).unwrap()),
        ],
    )
    .unwrap();
    let src = Sources::from([
        (RelationId(1), vec![(row(10, 1), 1), (row(100, 2), 1)]),
        (RelationId(2), vec![(rhs, 1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &src, limits()),
        Err(EvaluationError::RepresentationCollision)
    );
}

#[test]
fn positional_alias_projection_retains_equal_values_with_different_scales() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21, 22]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let avg = Plan::avg_decimal(
        join,
        vec![FieldId(11)],
        FieldId(22),
        FieldId(30),
        "avg".into(),
    )
    .unwrap();
    let projected = Plan::project(
        avg,
        vec![Projection {
            id: FieldId(31),
            name: "avg".into(),
            expr: Expr::Column(FieldId(30)),
        }],
    )
    .unwrap();
    let left = |key| Row::new(&l, vec![Value::BigInt(key), Value::BigInt(key)]).unwrap();
    let right = |key, id, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(key),
                Value::BigInt(id),
                Value::Decimal(Decimal::new(ty, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let src = Sources::from([
        (RelationId(1), vec![(left(1), 1), (left(2), 59_971_451)]),
        (
            RelationId(2),
            vec![
                (right(1, 0, 100), 9647),
                (right(1, 1, 200), 2853),
                (right(2, 0, 100), 9647),
                (right(2, 1, 200), 2853),
            ],
        ),
    ]);
    let bag = evaluate_avg_representations(&projected, &src, limits()).unwrap();
    let rendered: Vec<_> = bag
        .iter()
        .map(|(r, weight)| match r.values() {
            [Value::Numeric(n)] => (n.to_string(), n.scale(), *weight),
            _ => panic!("AVG"),
        })
        .collect();
    assert_eq!(
        rendered,
        [
            ("1.2282400000000000".into(), 16, 1),
            ("1.22824000000000000000".into(), 20, 1)
        ]
    );
    assert_eq!(
        evaluate(&projected, &src, limits()),
        Err(EvaluationError::UnsupportedPlan)
    );
}
