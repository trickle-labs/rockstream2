use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
fn f(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: false,
    }
}
fn setup(predicate: Expr) -> (Plan, Schema, Schema, DecimalType) {
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(j, predicate).unwrap();
    let p = Plan::sum_decimal(filtered, vec![], FieldId(4), FieldId(5), "sum".into()).unwrap();
    (p, l, r, d)
}
fn lim() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn lit(v: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(v),
        data_type: LogicalType::BigInt,
    }
}
#[test]
fn unmatched_fallible_predicate_is_masked_then_matched_error_retries() {
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(1)),
        )),
        Box::new(lit(0)),
    );
    let (p, l, r, d) = setup(pred);
    let left = |flag| Row::new(&l, vec![Value::BigInt(7), Value::BigInt(flag)]).unwrap();
    let right = |key| {
        Row::new(
            &r,
            vec![
                Value::BigInt(key),
                Value::Decimal(Decimal::new(d, 300).unwrap()),
            ],
        )
        .unwrap()
    };
    let bad = left(i64::MAX);
    let good = left(1);
    let other = right(8);
    let matching = right(7);
    let fresh = Row::new(&l, vec![Value::BigInt(9), Value::BigInt(2)]).unwrap();
    let mut e = JoinCountEngine::new(&p, lim()).unwrap();
    assert!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(other.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(matching.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(matching.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), &vec![(bad, -1), (good, 1)], &vec![(matching, 1)])
        .unwrap();
    let expected = Row::new(
        p.schema(),
        vec![Value::Numeric(ScaledNumeric::new(300.into(), 2).unwrap())],
    )
    .unwrap();
    let null = Row::new(p.schema(), vec![Value::Null]).unwrap();
    assert_eq!(delta.len(), 2, "duplicate or missing output rows");
    assert_eq!(
        delta
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>(),
        std::collections::BTreeMap::from([(null, -1), (expected, 1)])
    );
}
#[test]
fn wide_pair_false_or_null_is_masked_and_true_is_summed() {
    for pass in [Some(false), None, Some(true)] {
        let (p, l, r, d) = setup(Expr::Literal {
            value: pass.map_or(Value::Null, Value::Boolean),
            data_type: LogicalType::Boolean,
        });
        let a = Row::new(&l, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
        let b = Row::new(
            &r,
            vec![
                Value::BigInt(7),
                Value::Decimal(Decimal::new(d, 200).unwrap()),
            ],
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, lim()).unwrap();
        let null = Row::new(p.schema(), vec![Value::Null]).unwrap();
        assert_eq!(e.output(), &[(null.clone(), 1)]);
        assert_eq!(e.current_results().unwrap(), [(null.clone(), 1)]);
        let render = |delta: &[(Row, i64)]| -> std::collections::BTreeMap<String, i64> {
            let bag: std::collections::BTreeMap<_, _> = delta
                .iter()
                .map(|(row, w)| {
                    (
                        match row.values() {
                            [Value::Null] => "NULL".to_owned(),
                            [Value::Numeric(n)] => n.to_string(),
                            _ => panic!("SUM"),
                        },
                        *w,
                    )
                })
                .collect();
            assert_eq!(bag.len(), delta.len());
            bag
        };
        let delta = e
            .apply(
                Epoch(0),
                &vec![(a.clone(), i64::MAX)],
                &vec![(b.clone(), i64::MAX)],
            )
            .unwrap();
        let exact = "170141183460469231694793815568465002498.00";
        if pass == Some(true) {
            assert_eq!(
                render(delta),
                std::collections::BTreeMap::from([("NULL".into(), -1), (exact.into(), 1)])
            );
        } else {
            assert!(delta.is_empty());
        }
        assert_eq!(
            render(&e.current_results().unwrap()),
            std::collections::BTreeMap::from([(
                if pass == Some(true) { exact } else { "NULL" }.into(),
                1
            )])
        );
        let delta = e
            .apply(Epoch(1), &vec![(a, -i64::MAX)], &vec![(b, -i64::MAX)])
            .unwrap();
        if pass == Some(true) {
            assert_eq!(
                render(delta),
                std::collections::BTreeMap::from([("NULL".into(), 1), (exact.into(), -1)])
            );
        } else {
            assert!(delta.is_empty());
        }
        assert_eq!(e.current_results().unwrap(), [(null, 1)]);
    }
}

#[test]
fn reference_filters_wide_pairs_without_narrowing() {
    for pass in [Some(false), None, Some(true)] {
        let (p, l, r, d) = setup(Expr::Literal {
            value: pass.map_or(Value::Null, Value::Boolean),
            data_type: LogicalType::Boolean,
        });
        let a = Row::new(&l, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
        let b = Row::new(
            &r,
            vec![
                Value::BigInt(7),
                Value::Decimal(Decimal::new(d, 200).unwrap()),
            ],
        )
        .unwrap();
        let values = evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a, i64::MAX)]),
                (RelationId(2), vec![(b, i64::MAX)]),
            ]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000,
            },
        )
        .unwrap();
        let rendered: Vec<_> = values
            .iter()
            .map(|(r, w)| {
                (
                    match r.values() {
                        [Value::Null] => "NULL".into(),
                        [Value::Numeric(n)] => n.to_string(),
                        _ => panic!("SUM"),
                    },
                    *w,
                )
            })
            .collect();
        assert_eq!(
            rendered,
            vec![(
                if pass == Some(true) {
                    "170141183460469231694793815568465002498.00"
                } else {
                    "NULL"
                }
                .into(),
                1
            )]
        );
    }
}

// Expected complete cuts were independently calculated from physical bags in
// integer cents, without invoking the engine or reference evaluator.
#[test]
fn mixed_side_predicate_complete_history_matches_independent_raw_cuts() {
    use std::collections::BTreeMap;
    let d = DecimalType::new(8, 2).unwrap();
    let mut a = f(3, LogicalType::BigInt);
    a.nullable = true;
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        a,
    ])
    .unwrap();
    let mut amount = f(5, LogicalType::Decimal(d));
    amount.nullable = true;
    let r = Schema::new(vec![
        f(4, LogicalType::BigInt),
        amount,
        f(6, LogicalType::BigInt),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(3))),
            Box::new(lit(1)),
        )),
        Box::new(Expr::Column(FieldId(6))),
    );
    let filtered = Plan::filter(j, pred).unwrap();
    let grouped = Plan::sum_decimal(
        filtered.clone(),
        vec![FieldId(2)],
        FieldId(5),
        FieldId(7),
        "sum".into(),
    )
    .unwrap();
    let scalar = Plan::sum_decimal(filtered, vec![], FieldId(5), FieldId(7), "sum".into()).unwrap();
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
    let right = |k, amount: Option<i128>, threshold| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                amount.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
                Value::BigInt(threshold),
            ],
        )
        .unwrap()
    };
    let (a, b, c, bad, z) = (
        left(1, 10, Some(2)),
        left(2, 20, None),
        left(3, 30, Some(0)),
        left(9, 90, Some(i64::MAX)),
        left(5, 50, Some(2)),
    );
    let (p, n, t, u, match_bad, znull) = (
        right(1, Some(250), 1),
        right(1, None, 0),
        right(2, Some(300), 0),
        right(3, Some(400), 1),
        right(9, Some(100), 0),
        right(5, None, 0),
    );
    let ref_limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let check_reference = |ls: Vec<(Row, i64)>,
                           rs: Vec<(Row, i64)>,
                           want_g: BTreeMap<String, i64>,
                           want_s: BTreeMap<String, i64>| {
        let source = Sources::from([(RelationId(1), ls), (RelationId(2), rs)]);
        let render_bag = |bag: BTreeMap<Row, i64>| -> BTreeMap<String, i64> {
            bag.into_iter()
                .map(|(row, w)| {
                    let k = match row.values() {
                        [Value::BigInt(g), Value::Numeric(n)] => format!("{g}:{}", n),
                        [Value::BigInt(g), Value::Null] => format!("{g}:NULL"),
                        [Value::Numeric(n)] => n.to_string(),
                        [Value::Null] => "NULL".into(),
                        _ => panic!("SUM"),
                    };
                    (k, w)
                })
                .collect()
        };
        assert_eq!(
            render_bag(evaluate(&grouped, &source, ref_limits).unwrap()),
            want_g
        );
        assert_eq!(
            render_bag(evaluate(&scalar, &source, ref_limits).unwrap()),
            want_s
        );
    };
    check_reference(
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (c.clone(), 1),
            (z.clone(), 1),
        ],
        vec![
            (p.clone(), 1),
            (n.clone(), 1),
            (t.clone(), 1),
            (u.clone(), 1),
            (match_bad.clone(), 1),
        ],
        BTreeMap::from([("10:5.00".into(), 1)]),
        BTreeMap::from([("5.00".into(), 1)]),
    );
    check_reference(
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (c.clone(), 1),
            (z.clone(), 1),
        ],
        vec![
            (p.clone(), 1),
            (n.clone(), 1),
            (t.clone(), 1),
            (u.clone(), 1),
            (match_bad.clone(), 1),
            (znull.clone(), 1),
        ],
        BTreeMap::from([("10:5.00".into(), 1), ("50:NULL".into(), 1)]),
        BTreeMap::from([("5.00".into(), 1)]),
    );
    check_reference(
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (c.clone(), 1),
            (z.clone(), 1),
        ],
        vec![
            (n.clone(), 1),
            (t.clone(), 1),
            (u.clone(), 1),
            (match_bad.clone(), 1),
            (znull.clone(), 1),
        ],
        BTreeMap::from([("10:NULL".into(), 1), ("50:NULL".into(), 1)]),
        BTreeMap::from([("NULL".into(), 1)]),
    );
    check_reference(
        vec![],
        vec![],
        BTreeMap::new(),
        BTreeMap::from([("NULL".into(), 1)]),
    );
    let mut eg = JoinCountEngine::new(&grouped, lim()).unwrap();
    let mut es = JoinCountEngine::new(&scalar, lim()).unwrap();
    let render = |delta: &[(Row, i64)]| -> BTreeMap<String, i64> {
        let mut out = BTreeMap::new();
        for (r, w) in delta {
            let k = match r.values() {
                [Value::BigInt(g), Value::Numeric(n)] => format!("{g}:{}", n),
                [Value::BigInt(g), Value::Null] => format!("{g}:NULL"),
                [Value::Numeric(n)] => n.to_string(),
                [Value::Null] => "NULL".into(),
                _ => panic!("SUM"),
            };
            assert!(out.insert(k, *w).is_none());
        }
        out
    };
    let initial_l = vec![
        (a.clone(), 2),
        (b.clone(), 1),
        (c.clone(), 1),
        (bad.clone(), 1),
    ];
    let initial_r = vec![
        (p.clone(), 1),
        (n.clone(), 1),
        (t.clone(), 1),
        (u.clone(), 1),
    ];
    assert_eq!(
        render(eg.apply(Epoch(0), &initial_l, &initial_r).unwrap()),
        BTreeMap::from([("10:5.00".into(), 1)])
    );
    assert_eq!(
        render(es.apply(Epoch(0), &initial_l, &initial_r).unwrap()),
        BTreeMap::from([("NULL".into(), -1), ("5.00".into(), 1)])
    );
    let ref_limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let source = Sources::from([(RelationId(1), initial_l), (RelationId(2), initial_r)]);
    let gb = evaluate(&grouped, &source, ref_limits)
        .unwrap()
        .into_iter()
        .collect::<Vec<_>>();
    assert_eq!(render(&gb), BTreeMap::from([("10:5.00".into(), 1)]));
    let sb = evaluate(&scalar, &source, ref_limits)
        .unwrap()
        .into_iter()
        .collect::<Vec<_>>();
    assert_eq!(render(&sb), BTreeMap::from([("5.00".into(), 1)]));
    for engine in [&mut eg, &mut es] {
        let before = engine.output().to_vec();
        assert_eq!(
            engine.apply(
                Epoch(1),
                &vec![(z.clone(), 1)],
                &vec![(match_bad.clone(), 1)]
            ),
            Err(Error::Overflow)
        );
        assert_eq!(engine.epoch(), Epoch(1));
        assert_eq!(engine.output(), before);
        assert_eq!(
            engine.apply(Epoch(1), &vec![(z.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            engine.apply(Epoch(1), &vec![], &vec![(match_bad.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert!(
            engine
                .apply(
                    Epoch(1),
                    &vec![(bad.clone(), -1), (z.clone(), 1)],
                    &vec![(match_bad.clone(), 1)]
                )
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(
        render(
            eg.apply(Epoch(2), &vec![], &vec![(znull.clone(), 1)])
                .unwrap()
        ),
        BTreeMap::from([("50:NULL".into(), 1)])
    );
    assert!(
        es.apply(Epoch(2), &vec![], &vec![(znull.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        render(eg.apply(Epoch(3), &vec![], &vec![(p.clone(), -1)]).unwrap()),
        BTreeMap::from([("10:5.00".into(), -1), ("10:NULL".into(), 1)])
    );
    assert_eq!(
        render(es.apply(Epoch(3), &vec![], &vec![(p, -1)]).unwrap()),
        BTreeMap::from([("5.00".into(), -1), ("NULL".into(), 1)])
    );
    let dl = vec![(a, -2), (b, -1), (c, -1), (z, -1)];
    let dr = vec![(n, -1), (t, -1), (u, -1), (match_bad, -1), (znull, -1)];
    assert_eq!(
        render(eg.apply(Epoch(4), &dl, &dr).unwrap()),
        BTreeMap::from([("10:NULL".into(), -1), ("50:NULL".into(), -1)])
    );
    assert!(es.apply(Epoch(4), &dl, &dr).unwrap().is_empty());
}

fn scalar_deltas(rows: &[(Row, i64)]) -> std::collections::BTreeMap<String, i64> {
    let mut result = std::collections::BTreeMap::new();
    for (row, w) in rows {
        let value = match row.values() {
            [Value::Null] => "NULL".to_owned(),
            [Value::Numeric(n)] => n.to_string(),
            _ => panic!("SUM"),
        };
        assert!(result.insert(value, *w).is_none());
    }
    result
}
#[test]
fn postjoin_filter_carries_coefficient_beyond_i256() {
    let d = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Boolean),
        f(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(4, LogicalType::BigInt),
        f(5, LogicalType::Decimal(d)),
        f(6, LogicalType::BigInt),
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
    let j = Plan::filter(
        j,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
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
    let expected = "850705917302346158473969077842325012481492940826976538415260309221576749875100";
    let mut limits = lim();
    limits.input_rows = 32;
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    let delta = e.apply(Epoch(0), &left, &right).unwrap();
    assert_eq!(
        scalar_deltas(delta),
        std::collections::BTreeMap::from([("NULL".into(), -1), (expected.into(), 1)])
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
        scalar_deltas(&reference.into_iter().collect::<Vec<_>>()),
        std::collections::BTreeMap::from([(expected.into(), 1)])
    );
    let remove_l: Vec<_> = left.into_iter().map(|(r, w)| (r, -w)).collect();
    let remove_r: Vec<_> = right.into_iter().map(|(r, w)| (r, -w)).collect();
    assert_eq!(
        scalar_deltas(e.apply(Epoch(1), &remove_l, &remove_r).unwrap()),
        std::collections::BTreeMap::from([("NULL".into(), 1), (expected.into(), -1)])
    );
}

#[test]
fn matched_pair_cross_terms_cancel_without_intermediate_narrowing() {
    let (p, l, r, d) = setup(Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    });
    let a = Row::new(&l, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let m = i64::MAX;
    let mut e = JoinCountEngine::new(&p, lim()).unwrap();
    let initial = e
        .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), m)])
        .unwrap();
    assert_eq!(
        scalar_deltas(initial),
        std::collections::BTreeMap::from([
            ("NULL".into(), -1),
            ("18446744073709551614.00".into(), 1)
        ])
    );
    assert!(
        e.apply(
            Epoch(1),
            &vec![(a.clone(), m - 1)],
            &vec![(b.clone(), 1 - m)]
        )
        .unwrap()
        .is_empty()
    );
    let snapshot = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a.clone(), m)]),
            (RelationId(2), vec![(b.clone(), 1)]),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        scalar_deltas(&snapshot.into_iter().collect::<Vec<_>>()),
        std::collections::BTreeMap::from([("18446744073709551614.00".into(), 1)])
    );
    assert_eq!(
        scalar_deltas(e.apply(Epoch(2), &vec![(a, -m)], &vec![(b, -1)]).unwrap()),
        std::collections::BTreeMap::from([
            ("NULL".into(), 1),
            ("18446744073709551614.00".into(), -1)
        ])
    );
}

#[test]
fn reference_checks_both_physical_sources_before_predicate_error() {
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(1)),
        )),
        Box::new(lit(0)),
    );
    let (p, l, r, d) = setup(pred);
    let left = Row::new(&l, vec![Value::BigInt(7), Value::BigInt(i64::MAX)]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    for (lw, rw) in [(1, -1), (-1, 1)] {
        assert_eq!(
            evaluate(
                &p,
                &Sources::from([
                    (RelationId(1), vec![(left.clone(), lw)]),
                    (RelationId(2), vec![(right.clone(), rw)])
                ]),
                limits
            ),
            Err(rock_algebra::EvaluationError::InvalidMultiplicity)
        );
    }
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(left, 1)]),
                (RelationId(2), vec![(right, 1)])
            ]),
            limits
        ),
        Err(rock_algebra::EvaluationError::Overflow)
    );
}

#[test]
fn postjoin_reference_enforces_work_and_byte_limits() {
    let (p, l, r, d) = setup(Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    });
    let a = Row::new(&l, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let src = Sources::from([(RelationId(1), vec![(a, 1)]), (RelationId(2), vec![(b, 1)])]);
    for work in [true, false] {
        let trial = |bound| {
            let mut limits = ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000,
            };
            if work {
                limits.work = bound
            } else {
                limits.bytes = bound
            };
            evaluate(&p, &src, limits)
        };
        let (mut low, mut high) = (0, 100_000_000);
        assert!(trial(high).is_ok());
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if trial(mid).is_ok() {
                high = mid
            } else {
                low = mid
            }
        }
        assert_eq!(
            trial(low),
            Err(if work {
                rock_algebra::EvaluationError::WorkLimit
            } else {
                rock_algebra::EvaluationError::ByteLimit
            })
        );
        assert!(trial(high).is_ok());
        eprintln!(
            "postjoin reference {} rejection={low}, success={high}",
            if work { "work" } else { "bytes" }
        );
    }
}

#[test]
fn postjoin_output_limit_rolls_back_both_sources_and_retries() {
    use rock_algebra::Node;
    let (base, l, r, d) = setup(Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    });
    let Node::SumDecimal { input, field, .. } = base.node() else {
        panic!("SUM")
    };
    let p = Plan::sum_decimal(
        (**input).clone(),
        vec![FieldId(2)],
        *field,
        FieldId(5),
        "sum".into(),
    )
    .unwrap();
    let left = |key, group| Row::new(&l, vec![Value::BigInt(key), Value::BigInt(group)]).unwrap();
    let right = |key, n| {
        Row::new(
            &r,
            vec![
                Value::BigInt(key),
                Value::Decimal(Decimal::new(d, n).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, fresh, old, new) = (left(7, 9), left(8, 10), right(7, 200), right(7, 400));
    let mut limits = lim();
    limits.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(old.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(old.clone(), -1), (new.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(new, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(old.clone(), -1)])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].0, before[0].0);
    assert_eq!(delta[0].1, -1);
    assert_eq!(
        e.apply(Epoch(2), &vec![(a.clone(), 1)], &vec![(old.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        e.apply(Epoch(3), &vec![(a, -1)], &vec![(old, -1)])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn postjoin_work_and_byte_limits_roll_back_both_sources() {
    let (p, l, r, d) = setup(Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    });
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(1)]).unwrap();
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
    let dl: Vec<_> = (1..=6).map(|k| (left(k), 1)).collect();
    let dr: Vec<_> = (1..=6).map(|k| (right(k), 1)).collect();
    for work in [true, false] {
        let high = if work { 1_000_000_000 } else { 100_000_000 };
        let trial = |n| {
            let mut limits = lim();
            if work {
                limits.work = n
            } else {
                limits.bytes = n
            };
            let Ok(mut e) = JoinCountEngine::new(&p, limits) else {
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
            e.apply(Epoch(1), &dl, &dr).is_ok()
        };
        assert!(trial(high));
        let (mut low, mut hi) = (0, high);
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) { hi = mid } else { low = mid }
        }
        let mut limits = lim();
        if work {
            limits.work = low
        } else {
            limits.bytes = low
        };
        let mut e = JoinCountEngine::new(&p, limits).unwrap();
        e.apply(
            Epoch(0),
            &vec![(seed_l.clone(), 1)],
            &vec![(seed_r.clone(), 1)],
        )
        .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), &dl, &dr),
            Err(if work {
                Error::WorkLimit
            } else {
                Error::ByteLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![(dl[0].0.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(dr[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let retry = e
            .apply(
                Epoch(1),
                &vec![(seed_l.clone(), -1)],
                &vec![(seed_r.clone(), -1)],
            )
            .unwrap()
            .to_vec();
        assert_eq!(
            scalar_deltas(&retry),
            std::collections::BTreeMap::from([("NULL".into(), 1), ("2.00".into(), -1)])
        );
        let mut clean = JoinCountEngine::new(&p, limits).unwrap();
        clean
            .apply(
                Epoch(0),
                &vec![(seed_l.clone(), 1)],
                &vec![(seed_r.clone(), 1)],
            )
            .unwrap();
        let replay = clean
            .apply(
                Epoch(1),
                &vec![(seed_l.clone(), -1)],
                &vec![(seed_r.clone(), -1)],
            )
            .unwrap();
        assert_eq!(scalar_deltas(replay), scalar_deltas(&retry));
        assert_eq!(
            e.apply(Epoch(2), &vec![(seed_l.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        eprintln!(
            "postjoin runtime {} rejection={low}, success={hi}",
            if work { "work" } else { "bytes" }
        );
    }
}
