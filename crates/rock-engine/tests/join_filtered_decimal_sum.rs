use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn schemas() -> (Schema, Schema, DecimalType) {
    let d = DecimalType::new(8, 2).unwrap();
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::Boolean),
        ])
        .unwrap(),
        Schema::new(vec![
            field(3, LogicalType::BigInt),
            field(4, LogicalType::Decimal(d)),
        ])
        .unwrap(),
        d,
    )
}
fn plan(l: &Schema, r: &Schema) -> Plan {
    let left = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Column(FieldId(2)),
    )
    .unwrap();
    let j = Plan::inner_join(
        left,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    Plan::sum_decimal(j, vec![], FieldId(4), FieldId(5), "sum".into()).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn raw(p: &Plan, n: Option<i128>) -> Row {
    Row::new(
        p.schema(),
        vec![n.map_or(Value::Null, |v| {
            Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap())
        })],
    )
    .unwrap()
}
fn scalar_deltas(rows: &[(Row, i64)]) -> BTreeMap<String, i64> {
    rows.iter()
        .map(|(row, weight)| {
            let value = match row.values() {
                [Value::Null] => "NULL".into(),
                [Value::Numeric(value)] => value.to_string(),
                _ => panic!("expected scalar SUM"),
            };
            (value, *weight)
        })
        .collect()
}

#[test]
fn source_filter_retains_physical_rows_and_atomic_retry() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let a = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(true)]).unwrap();
    let x = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(false)]).unwrap();
    let nul = Row::new(&l, vec![Value::BigInt(7), Value::Null]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(raw(&p, None), 1)]);
    let src = Sources::from([
        (
            RelationId(1),
            vec![(a.clone(), 2), (x.clone(), 1), (nul.clone(), 1)],
        ),
        (RelationId(2), vec![(b.clone(), 3)]),
    ]);
    let want = BTreeMap::from([(raw(&p, Some(1200)), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &src,
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        want
    );
    let delta = e
        .apply(
            Epoch(0),
            &vec![(a.clone(), 2), (x.clone(), 1), (nul.clone(), 1)],
            &vec![(b.clone(), 3)],
        )
        .unwrap();
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(raw(&p, None), -1), (raw(&p, Some(1200)), 1)])
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(x.clone(), -2)], &vec![(b.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let delta = e
        .apply(
            Epoch(1),
            &vec![(x.clone(), -1), (nul, -1)],
            &vec![(b.clone(), -1)],
        )
        .unwrap();
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(raw(&p, Some(1200)), -1), (raw(&p, Some(800)), 1)])
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(x, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn excluded_maximum_weight_pair_never_contributes_and_remains_retractable() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let excluded = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(false)]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    assert!(
        e.apply(
            Epoch(0),
            &vec![(excluded.clone(), m)],
            &vec![(right.clone(), m)]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(excluded.clone(), -m)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(2), &vec![], &vec![(right, -m)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn source_predicates_preflight_unmatched_rows_and_validate_both_sources() {
    for filtered_left in [true, false] {
        let l = Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
        ])
        .unwrap();
        let d = DecimalType::new(8, 2).unwrap();
        let r = Schema::new(vec![
            field(3, LogicalType::BigInt),
            field(4, LogicalType::BigInt),
            field(5, LogicalType::Decimal(d)),
        ])
        .unwrap();
        let zero = || Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        };
        let one = || Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        };
        let predicate = || {
            Expr::Greater(
                Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(if filtered_left { 2 } else { 4 }))),
                    Box::new(one()),
                )),
                Box::new(zero()),
            )
        };
        let left = Plan::source(RelationId(1), l.clone());
        let right = Plan::source(RelationId(2), r.clone());
        let left = if filtered_left {
            Plan::filter(left, predicate()).unwrap()
        } else {
            left
        };
        let right = if filtered_left {
            right
        } else {
            Plan::filter(right, predicate()).unwrap()
        };
        let j = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(3))]).unwrap();
        let p = Plan::sum_decimal(j, vec![], FieldId(5), FieldId(6), "sum".into()).unwrap();
        let lv = Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(if filtered_left { i64::MAX } else { 1 }),
            ],
        )
        .unwrap();
        let rv = Row::new(
            &r,
            vec![
                Value::BigInt(2),
                Value::BigInt(if filtered_left { 1 } else { i64::MAX }),
                Value::Decimal(Decimal::new(d, 100).unwrap()),
            ],
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        assert_eq!(
            e.apply(Epoch(0), &vec![(lv.clone(), 1)], &vec![(rv.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
        let (left_delta, right_delta) = if filtered_left {
            (vec![(lv.clone(), 1)], vec![(rv.clone(), -1)])
        } else {
            (vec![(lv.clone(), -1)], vec![(rv.clone(), 1)])
        };
        assert_eq!(
            e.apply(Epoch(0), &left_delta, &right_delta),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(0));
        let reference_sources =
            Sources::from([(RelationId(1), left_delta), (RelationId(2), right_delta)]);
        assert_eq!(
            evaluate(
                &p,
                &reference_sources,
                ReferenceLimits {
                    rows: 1000,
                    bytes: 100_000_000,
                    work: 1_000_000_000
                }
            ),
            Err(rock_algebra::EvaluationError::InvalidMultiplicity)
        );
    }
}

#[test]
fn included_maximum_weight_pair_uses_wide_sum_and_retracts() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let a = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(true)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    let delta = e
        .apply(Epoch(0), &vec![(a.clone(), m)], &vec![(b.clone(), m)])
        .unwrap();
    let exact = "170141183460469231694793815568465002498.00";
    assert_eq!(
        scalar_deltas(delta),
        BTreeMap::from([("NULL".into(), -1), (exact.into(), 1)])
    );
    let delta = e.apply(Epoch(1), &vec![(a, -m)], &vec![(b, -m)]).unwrap();
    assert_eq!(
        scalar_deltas(delta),
        BTreeMap::from([("NULL".into(), 1), (exact.into(), -1)])
    );
}

#[test]
fn prefix_preserving_filter_and_projection_chain_reuses_raw_identity() {
    use rock_algebra::Projection;
    let (l, r, d) = schemas();
    let src = Plan::source(RelationId(1), l.clone());
    let f = Plan::filter(src, Expr::Column(FieldId(2))).unwrap();
    let rename = Plan::project(
        f,
        vec![
            Projection {
                id: FieldId(10),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(11),
                name: "active".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(12),
                name: "extra".into(),
                expr: Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean,
                },
            },
        ],
    )
    .unwrap();
    let f = Plan::filter(rename, Expr::Column(FieldId(12))).unwrap();
    let p = Plan::project(
        f,
        vec![
            Projection {
                id: FieldId(20),
                name: "k".into(),
                expr: Expr::Column(FieldId(10)),
            },
            Projection {
                id: FieldId(21),
                name: "active".into(),
                expr: Expr::Column(FieldId(11)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(
        p,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(20), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![], FieldId(4), FieldId(30), "sum".into()).unwrap();
    let a = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(true)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let delta = e
        .apply(Epoch(0), &vec![(a.clone(), 2)], &vec![(b.clone(), 3)])
        .unwrap();
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(raw(&p, None), -1), (raw(&p, Some(1200)), 1)])
    );
    let want = BTreeMap::from([(raw(&p, Some(1200)), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 2)]),
                (RelationId(2), vec![(b, 3)])
            ]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        want
    );
    let delta = e.apply(Epoch(1), &vec![(a, -2)], &vec![]).unwrap();
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(raw(&p, None), 1), (raw(&p, Some(1200)), -1)])
    );
}

#[test]
fn grouped_filtered_history_matches_independent_raw_cuts() {
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(d)),
        field(6, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let zero = Expr::Literal {
        value: Value::BigInt(0),
        data_type: LogicalType::BigInt,
    };
    let f = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(zero)),
    )
    .unwrap();
    let j = Plan::inner_join(
        f,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let wrong = Plan::sum_decimal(
        j.clone(),
        vec![FieldId(2)],
        FieldId(6),
        FieldId(7),
        "sum".into(),
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![FieldId(2)], FieldId(5), FieldId(7), "sum".into()).unwrap();
    let no_filter = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let no_filter = Plan::sum_decimal(
        no_filter,
        vec![FieldId(2)],
        FieldId(5),
        FieldId(7),
        "sum".into(),
    )
    .unwrap();
    let left = |k, g, flag: Option<i64>| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(g),
                flag.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let right = |k, v: Option<i128>, other: i128| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                v.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                Value::Decimal(Decimal::new(d, other).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, x, u, b, c) = (
        left(1, 10, Some(1)),
        left(1, 20, Some(0)),
        left(2, 30, None),
        left(2, 40, Some(1)),
        left(1, 30, Some(1)),
    );
    let (q, n, t, v) = (
        right(1, Some(250), 900),
        right(1, None, 800),
        right(2, Some(-125), 700),
        right(1, Some(-100), 900),
    );
    let expected = |values: Vec<(i64, Option<i128>)>| -> BTreeMap<Row, i64> {
        values
            .into_iter()
            .map(|(g, sum)| {
                (
                    Row::new(
                        p.schema(),
                        vec![
                            Value::BigInt(g),
                            sum.map_or(Value::Null, |v| {
                                Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap())
                            }),
                        ],
                    )
                    .unwrap(),
                    1,
                )
            })
            .collect()
    };
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::<Row, i64>::new();
    let apply = |bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]| {
        for (row, w) in delta {
            *bag.entry(row.clone()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
    };
    assert!(e.output().is_empty());
    let delta = e
        .apply(
            Epoch(0),
            &vec![
                (a.clone(), 2),
                (x.clone(), 1),
                (u.clone(), 1),
                (b.clone(), 1),
            ],
            &vec![(q.clone(), 1), (n.clone(), 1), (t.clone(), 1)],
        )
        .unwrap();
    apply(&mut bag, delta);
    assert_eq!(bag, expected(vec![(10, Some(500)), (40, Some(-125))]));
    let ls = vec![
        (a.clone(), 2),
        (x.clone(), 1),
        (u.clone(), 1),
        (b.clone(), 1),
    ];
    let rs = vec![(q.clone(), 1), (n.clone(), 1), (t.clone(), 1)];
    let mut no_filter_engine = JoinCountEngine::new(&no_filter, limits()).unwrap();
    let mut no_filter_bag = BTreeMap::new();
    apply(
        &mut no_filter_bag,
        no_filter_engine.apply(Epoch(0), &ls, &rs).unwrap(),
    );
    assert_eq!(
        no_filter_bag,
        expected(vec![
            (10, Some(500)),
            (20, Some(250)),
            (30, Some(-125)),
            (40, Some(-125))
        ])
    );
    let mut wrong_engine = JoinCountEngine::new(&wrong, limits()).unwrap();
    let mut wrong_bag = BTreeMap::new();
    apply(
        &mut wrong_bag,
        wrong_engine.apply(Epoch(0), &ls, &rs).unwrap(),
    );
    assert_eq!(wrong_bag, expected(vec![(10, Some(3400)), (40, Some(700))]));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(x.clone(), -2)], &vec![(q.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let delta = e
        .apply(
            Epoch(1),
            &vec![(a, -2), (c.clone(), 1), (x, -1), (u, -1)],
            &vec![(q, -1), (v.clone(), 1)],
        )
        .unwrap();
    apply(&mut bag, delta);
    assert_eq!(bag, expected(vec![(30, Some(-100)), (40, Some(-125))]));
    let delta = e
        .apply(Epoch(2), &vec![(b, -1)], &vec![(v, -1), (t, -1)])
        .unwrap();
    apply(&mut bag, delta);
    assert_eq!(bag, expected(vec![(30, None)]));
    let delta = e.apply(Epoch(3), &vec![(c, -1)], &vec![(n, -1)]).unwrap();
    apply(&mut bag, delta);
    assert!(bag.is_empty());
}

#[test]
fn filtered_sum_still_fences_lossy_roles() {
    use rock_algebra::{PlanError, Projection};
    let (l, r, _) = schemas();
    let dropped = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![Projection {
            id: FieldId(10),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let filtered = Plan::filter(
        dropped,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let j = Plan::inner_join(
        filtered,
        Plan::source(RelationId(2), r),
        vec![(FieldId(10), FieldId(3))],
    )
    .unwrap();
    assert!(matches!(
        Plan::sum_decimal(j, vec![], FieldId(4), FieldId(7), "sum".into()),
        Err(PlanError::WrongExpressionType)
    ));
}

#[test]
fn fixed_resource_rejection_keeps_filtered_join_sources_retryable() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::Boolean(true)]).unwrap();
    let right = |k| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, 200).unwrap()),
            ],
        )
        .unwrap()
    };
    let (seed_l, seed_r) = (left(0), right(0));
    let delta_l: Vec<_> = (1..=10).map(|k| (left(k), 1)).collect();
    let delta_r: Vec<_> = (1..=10).map(|k| (right(k), 1)).collect();
    for is_work in [true, false] {
        let high = if is_work { 1_000_000_000 } else { 100_000_000 };
        let trial = |bound| {
            let mut lim = limits();
            if is_work {
                lim.work = bound
            } else {
                lim.bytes = bound
            };
            let Ok(mut e) = JoinCountEngine::new(&p, lim) else {
                return false;
            };
            if e.apply(
                Epoch(0),
                &vec![(seed_l.clone(), 1)],
                &vec![(seed_r.clone(), 1)],
            )
            .is_err()
            {
                return false;
            }
            e.apply(Epoch(1), &delta_l, &delta_r).is_ok()
        };
        assert!(trial(high));
        let (mut low, mut hi) = (0, high);
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) { hi = mid } else { low = mid }
        }
        let mut lim = limits();
        if is_work {
            lim.work = low
        } else {
            lim.bytes = low
        };
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        e.apply(
            Epoch(0),
            &vec![(seed_l.clone(), 1)],
            &vec![(seed_r.clone(), 1)],
        )
        .unwrap();
        let before = e.output().to_vec();
        let expected = if is_work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(e.apply(Epoch(1), &delta_l, &delta_r), Err(expected));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![(delta_l[0].0.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(delta_r[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let delta = e
            .apply(
                Epoch(1),
                &vec![(seed_l.clone(), -1)],
                &vec![(seed_r.clone(), -1)],
            )
            .unwrap();
        assert_eq!(
            delta.iter().cloned().collect::<BTreeMap<_, _>>(),
            BTreeMap::from([(raw(&p, None), 1), (raw(&p, Some(200)), -1)])
        );
        assert_eq!(
            e.apply(Epoch(2), &vec![(seed_l.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        eprintln!(
            "filtered SUM {} failure={low} success={hi}",
            if is_work { "work" } else { "bytes" }
        );
    }
}

#[test]
fn filtered_join_sum_carries_coefficient_beyond_i256() {
    let d = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Boolean),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(d)),
        field(6, LogicalType::BigInt),
    ])
    .unwrap();
    let filtered = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Column(FieldId(2)),
    )
    .unwrap();
    let j = Plan::inner_join(
        filtered,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![], FieldId(5), FieldId(7), "sum".into()).unwrap();
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let m = i64::MAX;
    let left: Vec<_> = (0..10)
        .map(|id| {
            (
                Row::new(
                    &l,
                    vec![Value::BigInt(1), Value::Boolean(true), Value::BigInt(id)],
                )
                .unwrap(),
                m,
            )
        })
        .collect();
    let right: Vec<_> = (0..10)
        .map(|id| {
            (
                Row::new(
                    &r,
                    vec![
                        Value::BigInt(1),
                        Value::Decimal(Decimal::new(d, max).unwrap()),
                        Value::BigInt(id),
                    ],
                )
                .unwrap(),
                m,
            )
        })
        .collect();
    let render = |rows: &[(Row, i64)]| -> BTreeMap<String, i64> {
        rows.iter()
            .map(|(row, w)| {
                (
                    match row.values() {
                        [Value::Null] => "NULL".into(),
                        [Value::Numeric(v)] => v.to_string(),
                        _ => panic!("SUM"),
                    },
                    *w,
                )
            })
            .collect()
    };
    let expected = "850705917302346158473969077842325012481492940826976538415260309221576749875100";
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let delta = e.apply(Epoch(0), &left, &right).unwrap();
    assert_eq!(
        render(delta),
        BTreeMap::from([("NULL".into(), -1), (expected.into(), 1)])
    );
    let reference = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), left.clone()),
            (RelationId(2), right.clone()),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        render(&reference.into_iter().collect::<Vec<_>>()),
        BTreeMap::from([(expected.into(), 1)])
    );
    let remove_l: Vec<_> = left.into_iter().map(|(r, w)| (r, -w)).collect();
    let remove_r: Vec<_> = right.into_iter().map(|(r, w)| (r, -w)).collect();
    assert_eq!(
        render(e.apply(Epoch(1), &remove_l, &remove_r).unwrap()),
        BTreeMap::from([("NULL".into(), 1), (expected.into(), -1)])
    );
}

#[test]
fn appended_sum_group_and_filter_respect_expression_order() {
    use rock_algebra::Projection;
    let d = DecimalType::new(6, 2).unwrap();
    let narrow = DecimalType::new(4, 2).unwrap();
    let l = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Boolean),
    ])
    .unwrap();
    let left = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![
            Projection {
                id: FieldId(10),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(11),
                name: "g".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            },
        ],
    )
    .unwrap();
    let project = |p| {
        Plan::project(
            p,
            vec![
                Projection {
                    id: FieldId(20),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(21),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(3)),
                },
                Projection {
                    id: FieldId(22),
                    name: "active".into(),
                    expr: Expr::Column(FieldId(4)),
                },
                Projection {
                    id: FieldId(23),
                    name: "amount".into(),
                    expr: Expr::CastDecimal {
                        field: FieldId(3),
                        target: narrow,
                    },
                },
            ],
        )
        .unwrap()
    };
    let src = Plan::source(RelationId(2), r.clone());
    let before = project(Plan::filter(src.clone(), Expr::Column(FieldId(4))).unwrap());
    let after = Plan::filter(project(src), Expr::Column(FieldId(22))).unwrap();
    let make = |right| {
        let j = Plan::inner_join(left.clone(), right, vec![(FieldId(10), FieldId(20))]).unwrap();
        Plan::sum_decimal(j, vec![FieldId(11)], FieldId(23), FieldId(30), "sum".into()).unwrap()
    };
    let (masked, unmasked) = (make(before), make(after));
    let a = Row::new(&l, vec![Value::BigInt(7)]).unwrap();
    let right = |n, enabled| {
        Row::new(
            &r,
            vec![
                Value::BigInt(7),
                Value::Decimal(Decimal::new(d, n).unwrap()),
                Value::Boolean(enabled),
            ],
        )
        .unwrap()
    };
    let good = right(200, true);
    let bad = right(99_999, false);
    let out = Row::new(
        masked.schema(),
        vec![
            Value::BigInt(8),
            Value::Numeric(ScaledNumeric::new(1200.into(), 2).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&masked, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 2)],
            &vec![(good.clone(), 3), (bad.clone(), 1)]
        )
        .unwrap(),
        &[(out.clone(), 1)]
    );
    let sources = Sources::from([
        (RelationId(1), vec![(a.clone(), 2)]),
        (RelationId(2), vec![(good, 3), (bad.clone(), 1)]),
    ]);
    assert_eq!(
        evaluate(
            &masked,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(out, 1)])
    );
    let mut failing = JoinCountEngine::new(&unmasked, limits()).unwrap();
    assert_eq!(
        failing.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(bad.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(failing.epoch(), Epoch(0));
    assert_eq!(
        failing.apply(Epoch(0), &vec![(a, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        failing.apply(Epoch(0), &vec![], &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}
