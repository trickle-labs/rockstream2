use rock_algebra::{Expr, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 32,
        output_rows: 32,
        bytes: 1_000_000,
        work: 1_000_000,
    }
}

#[test]
fn sql_cast_equality_matches_raw_bag_and_retries_atomically() {
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(target),
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |x: Option<i128>, y: Option<i128>, enabled| {
        Row::new(
            &schema,
            vec![
                x.map_or(Value::Null, |v| {
                    Value::Decimal(Decimal::new(source, v).unwrap())
                }),
                y.map_or(Value::Null, |v| {
                    Value::Decimal(Decimal::new(target, v).unwrap())
                }),
                Value::Boolean(enabled),
            ],
        )
        .unwrap()
    };
    let a = row(Some(125), Some(13), true);
    let b = row(Some(-125), Some(-13), true);
    let wrong = row(Some(124), Some(13), true);
    let null = row(None, Some(13), true);
    let bad = row(Some(9995), None, true);
    let zero = row(Some(0), Some(0), true);
    let plan = bind(
        "SELECT x, y, enabled FROM t WHERE y = CAST(x AS DECIMAL(3,1))",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let input = vec![(a.clone(), 2), (b.clone(), 1), (wrong, 1), (null, 1)];
    let expected = BTreeMap::from([(a.clone(), 2), (b.clone(), 1)]);
    let actual = engine.apply(Epoch(0), RelationId(1), &input).unwrap();
    assert_eq!(actual.len(), expected.len());
    assert_eq!(actual.iter().cloned().collect::<BTreeMap<_, _>>(), expected);
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(bad.clone(), 1), (a.clone(), -3)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    let delta = engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), -1), (zero.clone(), 1)],
        )
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(a, -1), (zero, 1)])
    );
}

#[test]
fn mismatched_decimal_and_numeric_equality_remain_fenced() {
    let a = DecimalType::new(4, 2).unwrap();
    let b = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "a".into(),
            data_type: LogicalType::Decimal(a),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "b".into(),
            data_type: LogicalType::Decimal(b),
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let p = Plan::source(RelationId(1), schema);
    for (l, r) in [(1, 2), (3, 3)] {
        assert_eq!(
            Plan::filter(
                p.clone(),
                Expr::Equal(
                    Box::new(Expr::Column(FieldId(l))),
                    Box::new(Expr::Column(FieldId(r)))
                )
            ),
            Err(PlanError::WrongExpressionType)
        );
    }
}

#[test]
fn typed_null_does_not_mask_cast_errors_but_earlier_filter_does() {
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap();
    let row = |enabled| {
        Row::new(
            &schema,
            vec![Value::Decimal(Decimal::new(source, 9995).unwrap()), enabled],
        )
        .unwrap()
    };
    let cast = Expr::CastDecimal {
        field: FieldId(1),
        target,
    };
    let null = Expr::Literal {
        value: Value::Null,
        data_type: LogicalType::Decimal(target),
    };
    for (left, right) in [(cast.clone(), null.clone()), (null.clone(), cast.clone())] {
        let source_plan = Plan::source(RelationId(1), schema.clone());
        let filtered = Plan::filter(source_plan, Expr::Column(FieldId(2))).unwrap();
        let plan = Plan::filter(filtered, Expr::Equal(Box::new(left), Box::new(right))).unwrap();
        let mut engine = Engine::new(&plan, limits()).unwrap();
        assert!(
            engine
                .apply(
                    Epoch(0),
                    RelationId(1),
                    &vec![(row(Value::Boolean(false)), 1), (row(Value::Null), 1)]
                )
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            engine.apply(
                Epoch(1),
                RelationId(1),
                &vec![(row(Value::Boolean(true)), 1)]
            ),
            Err(Error::Overflow)
        );
        assert!(
            engine
                .apply(
                    Epoch(1),
                    RelationId(1),
                    &vec![(row(Value::Boolean(false)), -1)]
                )
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn typed_equalities_return_exact_boolean_and_null_values() {
    use rock_algebra::Projection;
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "a".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "b".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        },
    ])
    .unwrap();
    let cast = |id| Expr::CastDecimal {
        field: FieldId(id),
        target,
    };
    let literal = Expr::Literal {
        value: Value::Decimal(Decimal::new(target, 13).unwrap()),
        data_type: LogicalType::Decimal(target),
    };
    let null = Expr::Literal {
        value: Value::Null,
        data_type: LogicalType::Decimal(target),
    };
    let equal = |a, b| Expr::Equal(Box::new(a), Box::new(b));
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![
            Projection {
                id: FieldId(11),
                name: "same".into(),
                expr: equal(cast(1), cast(2)),
            },
            Projection {
                id: FieldId(12),
                name: "literal".into(),
                expr: equal(cast(1), literal),
            },
            Projection {
                id: FieldId(13),
                name: "null".into(),
                expr: equal(cast(1), null),
            },
        ],
    )
    .unwrap();
    let input = Row::new(
        &schema,
        vec![
            Value::Decimal(Decimal::new(source, 125).unwrap()),
            Value::Decimal(Decimal::new(source, 124).unwrap()),
        ],
    )
    .unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![Value::Boolean(false), Value::Boolean(true), Value::Null],
    )
    .unwrap();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)])
            .unwrap(),
        &vec![(expected.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(input, 1)])]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected, 1)])
    );
}

#[test]
fn output_limit_rejection_keeps_state_for_same_epoch_retry() {
    use rock_algebra::Projection;
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::Decimal(source),
        nullable: false,
    }])
    .unwrap();
    let input = |n| {
        Row::new(
            &schema,
            vec![Value::Decimal(Decimal::new(source, n).unwrap())],
        )
        .unwrap()
    };
    let yes = input(125);
    let no = input(124);
    let plan = Plan::project(
        Plan::source(RelationId(1), schema),
        vec![Projection {
            id: FieldId(2),
            name: "equal".into(),
            expr: Expr::Equal(
                Box::new(Expr::CastDecimal {
                    field: FieldId(1),
                    target,
                }),
                Box::new(Expr::Literal {
                    value: Value::Decimal(Decimal::new(target, 13).unwrap()),
                    data_type: LogicalType::Decimal(target),
                }),
            ),
        }],
    )
    .unwrap();
    let mut lim = limits();
    lim.output_rows = 1;
    let mut engine = Engine::new(&plan, lim).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(yes.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(yes.clone(), -1), (no.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(no, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let expected = Row::new(plan.schema(), vec![Value::Boolean(true)]).unwrap();
    let mut clean = Engine::new(&plan, lim).unwrap();
    assert_eq!(
        clean
            .apply(Epoch(0), RelationId(1), &vec![(yes.clone(), 1)])
            .unwrap(),
        &vec![(expected.clone(), 1)]
    );
    let clean_delta = clean
        .apply(Epoch(1), RelationId(1), &vec![(yes.clone(), -1)])
        .unwrap()
        .to_vec();
    assert_eq!(clean_delta, vec![(expected, -1)]);
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(yes, -1)])
            .unwrap(),
        &clean_delta
    );
}

#[test]
fn equality_cast_work_limit_rejects_without_commit() {
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::Decimal(source),
        nullable: false,
    }])
    .unwrap();
    let row = Row::new(
        &schema,
        vec![Value::Decimal(Decimal::new(source, 125).unwrap())],
    )
    .unwrap();
    let plan = Plan::filter(
        Plan::source(RelationId(1), schema),
        Expr::Equal(
            Box::new(Expr::CastDecimal {
                field: FieldId(1),
                target,
            }),
            Box::new(Expr::Literal {
                value: Value::Decimal(Decimal::new(target, 13).unwrap()),
                data_type: LogicalType::Decimal(target),
            }),
        ),
    )
    .unwrap();
    let mut lim = limits();
    lim.work = rock_core::decimal::CAST_WORK - 1;
    let mut engine = Engine::new(&plan, lim).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row, 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn cast_equality_on_repeated_union_stages_matches_results_and_retries() {
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::Decimal(source),
        nullable: true,
    }])
    .unwrap();
    let row = |v| {
        Row::new(
            &schema,
            vec![Value::Decimal(Decimal::new(source, v).unwrap())],
        )
        .unwrap()
    };
    let branch = Plan::source(RelationId(1), schema.clone());
    let plan = Plan::filter(
        Plan::union_all(branch.clone(), branch).unwrap(),
        Expr::Equal(
            Box::new(Expr::CastDecimal {
                field: FieldId(1),
                target,
            }),
            Box::new(Expr::Literal {
                value: Value::Decimal(Decimal::new(target, 13).unwrap()),
                data_type: LogicalType::Decimal(target),
            }),
        ),
    )
    .unwrap();
    let yes = row(125);
    let no = row(124);
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let changes = vec![(yes.clone(), 1), (no, 1)];
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &changes).unwrap(),
        &vec![(yes.clone(), 2)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), changes)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(yes.clone(), 2)])
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(9995), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(yes.clone(), -1)])
            .unwrap(),
        &vec![(yes, -2)]
    );
}

#[test]
fn cast_equality_filters_decimal_sum_with_raw_expected_total() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    use rock_engine::SumEngine;
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(target),
            nullable: true,
        },
    ])
    .unwrap();
    let row = |x, y| {
        Row::new(
            &schema,
            vec![
                Value::Decimal(Decimal::new(source, x).unwrap()),
                Value::Decimal(Decimal::new(target, y).unwrap()),
            ],
        )
        .unwrap()
    };
    let yes = row(125, 13);
    let no = row(124, 13);
    let plan = bind(
        "SELECT SUM(x) FROM t WHERE y = CAST(x AS DECIMAL(3,1))",
        "t",
        RelationId(1),
        schema,
    )
    .unwrap();
    let mut sum_limits = limits();
    sum_limits.work = 50_000_000;
    let mut engine = SumEngine::new(&plan, sum_limits).unwrap();
    let input = vec![(yes.clone(), 2), (no, 1)];
    let expected = Row::new(
        plan.schema(),
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(250), 2).unwrap(),
        )],
    )
    .unwrap();
    let old = Row::new(plan.schema(), vec![Value::Null]).unwrap();
    let out = engine.apply(Epoch(0), RelationId(1), &input).unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(
        out.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(old, -1), (expected.clone(), 1)])
    );
    let observed = out.iter().find(|(_, weight)| *weight == 1).unwrap();
    let [Value::Numeric(value)] = observed.0.values() else {
        panic!("expected numeric SUM");
    };
    assert_eq!(value.scale(), 2);

    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected, 1)])
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(yes, -3)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn join_input_cast_equality_preserves_source_validation_and_retry() {
    use rock_engine::JoinEngine;
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let left_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "x".into(),
            data_type: LogicalType::Decimal(source),
            nullable: false,
        },
    ])
    .unwrap();
    let right_schema = Schema::new(vec![Field {
        id: FieldId(3),
        name: "k2".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let left = |n| {
        Row::new(
            &left_schema,
            vec![
                Value::BigInt(1),
                Value::Decimal(Decimal::new(source, n).unwrap()),
            ],
        )
        .unwrap()
    };
    let right = Row::new(&right_schema, vec![Value::BigInt(1)]).unwrap();
    let filter = Expr::Equal(
        Box::new(Expr::CastDecimal {
            field: FieldId(2),
            target,
        }),
        Box::new(Expr::Literal {
            value: Value::Decimal(Decimal::new(target, 13).unwrap()),
            data_type: LogicalType::Decimal(target),
        }),
    );
    let p = Plan::inner_join(
        Plan::filter(Plan::source(RelationId(1), left_schema.clone()), filter).unwrap(),
        Plan::source(RelationId(2), right_schema),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let yes = left(125);
    let no = left(124);
    let bad = left(9995);
    let joined = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(source, 125).unwrap()),
            Value::BigInt(1),
        ],
    )
    .unwrap();
    let mut lim = limits();
    lim.work = 100_000_000;
    lim.bytes = 10_000_000;
    let mut engine = JoinEngine::new(&p, lim).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(yes.clone(), 1), (no.clone(), 1)],
                &vec![(right.clone(), 2)]
            )
            .unwrap(),
        &vec![(joined.clone(), 2)]
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            &vec![(bad.clone(), 1)],
            &vec![(right.clone(), -3)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(bad, 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(yes, -1), (no, -1)], &vec![(right, -1)])
            .unwrap(),
        &vec![(joined, -2)]
    );
}

#[test]
fn equality_byte_limit_keeps_seeded_state_for_retry() {
    let source = DecimalType::new(4, 2).unwrap();
    let target = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::Decimal(source),
        nullable: false,
    }])
    .unwrap();
    let row = |n| {
        Row::new(
            &schema,
            vec![Value::Decimal(Decimal::new(source, n).unwrap())],
        )
        .unwrap()
    };
    let yes = row(125);
    let plan = Plan::filter(
        Plan::source(RelationId(1), schema.clone()),
        Expr::Equal(
            Box::new(Expr::CastDecimal {
                field: FieldId(1),
                target,
            }),
            Box::new(Expr::Literal {
                value: Value::Decimal(Decimal::new(target, 13).unwrap()),
                data_type: LogicalType::Decimal(target),
            }),
        ),
    )
    .unwrap();
    let seed_fits = |bytes| {
        let mut l = limits();
        l.bytes = bytes;
        Engine::new(&plan, l).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(yes.clone(), 1)])
                .is_ok()
                && e.apply(Epoch(1), RelationId(1), &vec![(yes.clone(), -1)])
                    .is_ok()
        })
    };
    let mut lo = 0;
    let mut hi = limits().bytes;
    assert!(seed_fits(hi));
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if seed_fits(mid) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut lim = limits();
    lim.bytes = lo;
    let mut e = Engine::new(&plan, lim).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(yes.clone(), 1)])
            .unwrap(),
        &vec![(yes.clone(), 1)]
    );
    let extra: Vec<_> = (200..215).map(|n| (row(n), 1)).collect();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &extra),
        Err(Error::ByteLimit)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row(200), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(yes.clone(), -1)])
            .unwrap(),
        &vec![(yes, -1)]
    );
}
