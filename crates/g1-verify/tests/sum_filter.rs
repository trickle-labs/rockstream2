//! SQL-bound direct SUM with a single source filter.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 2_000_000,
        work: 50_000_000,
    }
}
#[test]
fn filtered_sum_keeps_excluded_source_rows_and_matches_raw_reference() {
    for decimal in [false, true] {
        let ty = DecimalType::new(8, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "g".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "flag".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(3),
                name: "v".into(),
                data_type: if decimal {
                    LogicalType::Decimal(ty)
                } else {
                    LogicalType::BigInt
                },
                nullable: true,
            },
        ])
        .unwrap();
        let row = |g: Option<i64>, flag: Option<i64>, v: Option<i64>| {
            Row::new(
                &schema,
                vec![
                    g.map_or(Value::Null, Value::BigInt),
                    flag.map_or(Value::Null, Value::BigInt),
                    v.map_or(Value::Null, |v| {
                        if decimal {
                            Value::Decimal(Decimal::new(ty, i128::from(v)).unwrap())
                        } else {
                            Value::BigInt(v)
                        }
                    }),
                ],
            )
            .unwrap()
        };
        for grouped in [false, true] {
            let sql = if grouped {
                "SELECT g, SUM(v) FROM t WHERE flag > 0 GROUP BY g"
            } else {
                "SELECT SUM(v) FROM t WHERE flag > 0"
            };
            let plan = bind(sql, "t", RelationId(1), schema.clone()).unwrap();
            let out = |value| {
                let mut values = if grouped {
                    vec![Value::BigInt(1)]
                } else {
                    vec![]
                };
                values.push(value);
                Row::new(plan.schema(), values).unwrap()
            };
            let n = |value| {
                Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(value), if decimal { 2 } else { 0 })
                        .unwrap(),
                )
            };
            let a = row(Some(1), Some(1), Some(123));
            let all_null = row(Some(1), Some(2), None);
            let no = row(Some(1), Some(0), Some(99));
            let unknown = row(Some(1), None, Some(88));
            let mut engine = SumEngine::new(&plan, limits()).unwrap();
            let mut bag = BTreeMap::<Row, i64>::new();
            for (r, w) in engine.output() {
                *bag.entry(r.clone()).or_default() += w;
            }
            assert_eq!(
                bag,
                if grouped {
                    BTreeMap::new()
                } else {
                    BTreeMap::from([(out(Value::Null), 1)])
                }
            );
            let first = vec![
                (a.clone(), 2),
                (all_null.clone(), 1),
                (no.clone(), 1),
                (unknown.clone(), 1),
            ];
            for (r, w) in engine.apply(Epoch(0), RelationId(1), &first).unwrap() {
                *bag.entry(r.clone()).or_default() += w;
            }
            bag.retain(|_, w| *w != 0);
            let expected = BTreeMap::from([(out(n(246)), 1)]);
            assert_eq!(bag, expected);
            assert_eq!(
                evaluate(
                    &plan,
                    &Sources::from([(RelationId(1), first)]),
                    ReferenceLimits {
                        work: 10_000_000,
                        rows: 1000,
                        bytes: 10_000_000
                    }
                )
                .unwrap(),
                expected
            );
            let previous = engine.output().to_vec();
            assert_eq!(
                engine.apply(Epoch(1), RelationId(1), &vec![(no.clone(), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), previous);
            for (r, w) in engine
                .apply(
                    Epoch(1),
                    RelationId(1),
                    &vec![(a, -2), (no, -1), (unknown, -1)],
                )
                .unwrap()
            {
                *bag.entry(r.clone()).or_default() += w;
            }
            bag.retain(|_, w| *w != 0);
            assert_eq!(bag, BTreeMap::from([(out(Value::Null), 1)]));
            assert_eq!(
                evaluate(
                    &plan,
                    &Sources::from([(RelationId(1), vec![(all_null, 1)])]),
                    ReferenceLimits {
                        work: 10_000_000,
                        rows: 1000,
                        bytes: 10_000_000
                    }
                )
                .unwrap(),
                bag
            );
        }
    }
}

#[test]
fn filtered_sum_predicate_overflow_and_work_failures_are_atomic() {
    for decimal in [false, true] {
        let ty = DecimalType::new(8, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "flag".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: if decimal {
                    LogicalType::Decimal(ty)
                } else {
                    LogicalType::BigInt
                },
                nullable: true,
            },
        ])
        .unwrap();
        let make = |flag| {
            Row::new(
                &schema,
                vec![
                    Value::BigInt(flag),
                    if decimal {
                        Value::Decimal(Decimal::new(ty, 1).unwrap())
                    } else {
                        Value::BigInt(1)
                    },
                ],
            )
            .unwrap()
        };
        let plan = bind(
            "SELECT SUM(v) FROM t WHERE flag + 1 > 0",
            "t",
            RelationId(1),
            schema.clone(),
        )
        .unwrap();
        let bad = make(i64::MAX);
        let mut e = SumEngine::new(&plan, limits()).unwrap();
        let initial = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(0), RelationId(1), &vec![(bad.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert_eq!(e.output(), initial);
        assert_eq!(
            e.apply(Epoch(0), RelationId(1), &vec![(bad, -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert!(
            e.apply(Epoch(0), RelationId(1), &vec![(make(1), 1)])
                .is_ok()
        );
        let mut found = false;
        for work in (1000..5_000_000).step_by(1024) {
            let mut bound = limits();
            bound.work = work;
            let Ok(mut e) = SumEngine::new(&plan, bound) else {
                continue;
            };
            let initial = e.output().to_vec();
            if e.apply(Epoch(0), RelationId(1), &vec![(make(1), 1)]) == Err(Error::WorkLimit) {
                assert_eq!(e.epoch(), Epoch(0));
                assert_eq!(e.output(), initial);
                if e.apply(Epoch(0), RelationId(1), &vec![]).is_ok() {
                    found = true;
                    break;
                }
            }
        }
        assert!(
            found,
            "expected an admitted plan with retryable epoch work exhaustion"
        );
    }
}

#[test]
fn filtered_sum_fixed_delta_logical_work_admission() {
    for decimal in [false, true] {
        let ty = DecimalType::new(8, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "g".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "flag".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(3),
                name: "v".into(),
                data_type: if decimal {
                    LogicalType::Decimal(ty)
                } else {
                    LogicalType::BigInt
                },
                nullable: false,
            },
        ])
        .unwrap();
        let row = |g, flag| {
            Row::new(
                &schema,
                vec![
                    Value::BigInt(g),
                    Value::BigInt(flag),
                    if decimal {
                        Value::Decimal(Decimal::new(ty, 1).unwrap())
                    } else {
                        Value::BigInt(1)
                    },
                ],
            )
            .unwrap()
        };
        let plan = bind(
            "SELECT g, SUM(v) FROM t WHERE flag > 0 GROUP BY g",
            "t",
            RelationId(1),
            schema.clone(),
        )
        .unwrap();
        for background in [1, 10, 100] {
            let mut bound = limits();
            bound.state_rows = 512;
            bound.work = 5_000_000;
            let mut engine = SumEngine::new(&plan, bound).unwrap();
            for i in 0..background {
                assert!(
                    engine
                        .apply(Epoch(i), RelationId(1), &vec![(row(i as i64, 0), 1)])
                        .unwrap()
                        .is_empty()
                );
            }
            assert_eq!(
                engine
                    .apply(Epoch(background), RelationId(1), &vec![(row(1000, 1), 1)])
                    .unwrap()
                    .len(),
                1
            );
        }
    }
}

#[test]
fn decimal_equality_filters_decimal_sum_and_validates_excluded_rows() {
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "a".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "b".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let row = |a: Option<i128>, b: Option<i128>, v: i128| {
        Row::new(
            &schema,
            vec![
                a.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(ty, n).unwrap())
                }),
                b.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(ty, n).unwrap())
                }),
                Value::Decimal(Decimal::new(ty, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let plan = bind(
        "SELECT SUM(v) FROM t WHERE a = b",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let yes = row(Some(100), Some(100), 123);
    let no = row(Some(100), Some(101), 999);
    let null = row(None, Some(100), 555);
    let mut engine = SumEngine::new(&plan, limits()).unwrap();
    let mut bag = BTreeMap::new();
    for (r, w) in engine.output() {
        *bag.entry(r.clone()).or_insert(0i64) += w;
    }
    let input = vec![(yes.clone(), 2), (no.clone(), 1), (null.clone(), 1)];
    for (r, w) in engine.apply(Epoch(0), RelationId(1), &input).unwrap() {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, n| *n != 0);
    let expected = Row::new(
        plan.schema(),
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(246), 2).unwrap(),
        )],
    )
    .unwrap();
    assert_eq!(bag, BTreeMap::from([(expected, 1)]));
    let (row, _) = bag.first_key_value().unwrap();
    let [Value::Numeric(value)] = row.values() else {
        panic!("expected numeric SUM");
    };
    assert_eq!(value.scale(), 2);
    assert_eq!(value.to_string(), "2.46");
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        bag
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(no.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    for (r, w) in engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(yes, -2), (no, -1), (null, -1)],
        )
        .unwrap()
    {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, n| *n != 0);
    assert_eq!(
        bag,
        BTreeMap::from([(Row::new(plan.schema(), vec![Value::Null]).unwrap(), 1)])
    );
}
#[test]
fn filtered_bigint_sum_preserves_narrow_group_in_sql() {
    use rock_algebra::{Expr, Plan};
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::SmallInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "narrow".into(),
            data_type: LogicalType::Integer,
            nullable: false,
        },
    ])
    .unwrap();
    let predicate = || {
        Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        )
    };
    let filtered =
        || Plan::filter(Plan::source(RelationId(1), schema.clone()), predicate()).unwrap();

    assert!(
        bind(
            "SELECT g, SUM(v) FROM t WHERE flag > 0 GROUP BY g",
            "t",
            RelationId(1),
            schema.clone()
        )
        .is_ok()
    );
    let plan = Plan::sum_bigint(
        filtered(),
        vec![FieldId(1)],
        FieldId(3),
        FieldId(5),
        "sum".into(),
    )
    .unwrap();
    let row = |flag| {
        Row::new(
            &schema,
            vec![
                Value::SmallInt(-2),
                Value::BigInt(flag),
                Value::BigInt(7),
                Value::Integer(i32::MIN),
            ],
        )
        .unwrap()
    };
    let narrow_sum =
        Plan::sum_bigint(filtered(), vec![], FieldId(4), FieldId(5), "sum".into()).unwrap();
    let narrow_avg =
        Plan::avg_bigint(filtered(), vec![], FieldId(4), FieldId(5), "avg".into()).unwrap();
    let mut sum_engine = SumEngine::new(&narrow_sum, limits()).unwrap();
    let delta = sum_engine
        .apply(Epoch(0), RelationId(1), &vec![(row(1), 2), (row(0), 1)])
        .unwrap();
    assert!(
        delta
            .iter()
            .any(|(r, w)| r.values() == [Value::BigInt(i64::from(i32::MIN) * 2)] && *w == 1)
    );
    let mut avg_engine = rock_engine::AvgEngine::new(&narrow_avg, limits()).unwrap();
    let delta = avg_engine
        .apply(Epoch(0), RelationId(1), &vec![(row(1), 2), (row(0), 1)])
        .unwrap();
    assert!(delta.iter().any(|(r,w)| matches!(&r.values()[0], Value::Numeric(n) if *n == ScaledNumeric::new(NumericInteger::from(i32::MIN), 0).unwrap()) && w == 1));
    let mut engine = SumEngine::new(&plan, limits()).unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::SmallInt(-2),
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(14), 0).unwrap()),
        ],
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(1), 2), (row(0), 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(0), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), &[(expected.clone(), 1)]);
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row(0), -1), (row(1), -2)])
            .unwrap(),
        &[(expected, -1)]
    );
}
