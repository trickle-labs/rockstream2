use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinAvgEngine, JoinCountEngine, Limits};
fn f(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 2_000_000_000,
    }
}
#[test]
fn wide_support_and_sum_are_averaged_without_narrowing() {
    let d = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(4, LogicalType::BigInt),
        f(5, LogicalType::Decimal(d)),
        f(6, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let slot = |star| {
        vec![
            if star {
                AggregateSlot::CountStar {
                    id: FieldId(7),
                    name: "n".into(),
                }
            } else {
                AggregateSlot::Count {
                    field: FieldId(3),
                    id: FieldId(7),
                    name: "n".into(),
                }
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(5),
                id: FieldId(8),
                name: "a".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(6),
                id: FieldId(9),
                name: "b".into(),
            },
        ]
    };
    let p = Plan::ordered_aggregates(join.clone(), vec![], slot(false)).unwrap();
    let star = Plan::ordered_aggregates(join, vec![], slot(true)).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let left: Vec<_> = (0..10)
        .map(|id| {
            (
                Row::new(&l, vec![Value::BigInt(7), Value::BigInt(id), Value::Null]).unwrap(),
                i64::MAX,
            )
        })
        .collect();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(
                Decimal::new(d, 99_999_999_999_999_999_999_999_999_999_999_999_999).unwrap(),
            ),
            Value::Null,
        ],
    )
    .unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let initial = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(
        matches!(initial.as_slice(),[(r,1)] if matches!(r.values(),[Value::BigInt(0),Value::Null,Value::Null]))
    );
    let out = e
        .apply(Epoch(0), &left, &vec![(right.clone(), i64::MAX)])
        .unwrap();
    assert_eq!(out.len(), 2);
    let (row, w) = out.iter().find(|(_, w)| *w == 1).unwrap();
    assert_eq!(w, 1);
    let [Value::BigInt(0), Value::Numeric(v), Value::Null] = row.values() else {
        panic!("raw AVG")
    };
    assert_eq!(v.scale(), 0);
    assert_eq!(v.to_string(), "99999999999999999999999999999999999999");
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), left.clone()),
            (RelationId(2), vec![(right.clone(), i64::MAX)]),
        ]),
        refs(),
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    let (r, w) = reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    let [Value::BigInt(0), Value::Numeric(v), Value::Null] = r.values() else {
        panic!("reference AVG")
    };
    assert_eq!(v.scale(), 0);
    assert_eq!(v.to_string(), "99999999999999999999999999999999999999");
    let drain = left.iter().map(|(r, _)| (r.clone(), -i64::MAX)).collect();
    let out = e
        .apply(Epoch(1), &drain, &vec![(right.clone(), -i64::MAX)])
        .unwrap();
    assert_eq!(out.len(), 2);
    assert!(
        out.iter()
            .any(|(r, w)| w == 1
                && matches!(r.values(), [Value::BigInt(0), Value::Null, Value::Null]))
    );
    let mut se = JoinAvgEngine::new(&star, limits()).unwrap();
    assert_eq!(
        se.apply(Epoch(0), &left, &vec![(right.clone(), i64::MAX)]),
        Err(Error::Overflow)
    );
    assert_eq!(se.epoch(), Epoch(0));
    assert_eq!(
        se.apply(Epoch(0), &vec![(left[0].0.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let unmatched = Row::new(&l, vec![Value::BigInt(99), Value::BigInt(55), Value::Null]).unwrap();
    assert!(
        se.apply(Epoch(0), &vec![(unmatched, 1)], &vec![(right, 1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn projected_scale_collisions_keep_representation() {
    use rock_algebra::{Expr, Projection};
    use rock_engine::AvgRow;
    use std::collections::BTreeMap;
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let agg = Plan::ordered_aggregates(
        join,
        vec![FieldId(2)],
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(4),
            id: FieldId(5),
            name: "a".into(),
        }],
    )
    .unwrap();
    let p = Plan::project(
        agg,
        vec![Projection {
            id: FieldId(6),
            name: "a".into(),
            expr: Expr::Column(FieldId(5)),
        }],
    )
    .unwrap();
    let left = |g| Row::new(&l, vec![Value::BigInt(g), Value::BigInt(g)]).unwrap();
    let right = |g, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(g),
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let k = 99_999_999;
    let a = left(1);
    let b = left(2);
    let rights = vec![
        (right(1, 1), 9999),
        (right(1, 2), 1),
        (right(2, 1), 9999),
        (right(2, 2), 1),
    ];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    for (r, w) in e
        .apply(Epoch(0), &vec![(a.clone(), 1), (b.clone(), k)], &rights)
        .unwrap()
        .iter()
    {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    let render = |b: &BTreeMap<AvgRow, i64>| {
        b.iter()
            .filter(|(_, w)| **w != 0)
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!()
                };
                (n.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        render(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a.clone(), 1), (b.clone(), k)]),
            (RelationId(2), rights.clone()),
        ]),
        refs(),
    )
    .unwrap();
    let render_reference =
        |reference: &std::collections::BTreeMap<rock_algebra::RepresentationRow, i64>| {
            reference
                .iter()
                .map(|(r, w)| {
                    let [Value::Numeric(v)] = r.values() else {
                        panic!()
                    };
                    ((v.to_string(), v.scale()), *w)
                })
                .collect::<BTreeMap<_, _>>()
        };
    assert_eq!(
        render_reference(&reference),
        BTreeMap::from([
            (("1.00010000000000000000".into(), 20), 1),
            (("1.0001000000000000".into(), 16), 1)
        ])
    );
    for (r, w) in e
        .apply(Epoch(1), &vec![(a.clone(), k - 1)], &vec![])
        .unwrap()
        .iter()
    {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    assert_eq!(
        render(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2)])
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a, k), (b, k)]),
            (RelationId(2), rights),
        ]),
        refs(),
    )
    .unwrap();
    assert_eq!(
        render_reference(&reference),
        BTreeMap::from([(("1.0001000000000000".into(), 16), 2)])
    );
}

#[test]
fn distinct_null_supports_and_signed_cancellation() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(4, LogicalType::BigInt),
        f(5, LogicalType::Decimal(d)),
        f(6, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![FieldId(2)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(7),
                name: "x".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(5),
                id: FieldId(8),
                name: "a".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(6),
                id: FieldId(9),
                name: "b".into(),
            },
        ],
    )
    .unwrap();
    let left = |key, x| Row::new(&l, vec![Value::BigInt(key), Value::BigInt(key), x]).unwrap();
    let right = |key, a: Option<i128>, b: Option<i128>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(key),
                a.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
                b.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
            ],
        )
        .unwrap()
    };
    let ls = vec![(left(1, Value::Null), 1), (left(2, Value::BigInt(8)), 1)];
    let rs = vec![
        (right(1, Some(5), None), 1),
        (right(1, Some(-5), Some(9)), 1),
        (right(2, None, None), 1),
    ];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let out = e.apply(Epoch(0), &ls, &rs).unwrap();
    assert_eq!(out.len(), 2);
    let raw = out
        .iter()
        .map(|(r, w)| {
            let [Value::BigInt(g), Value::BigInt(c), a, b] = r.values() else {
                panic!()
            };
            let text = |v: &Value| match v {
                Value::Null => "NULL".into(),
                Value::Numeric(n) => n.to_string(),
                _ => panic!(),
            };
            (*g, (*c, text(a), text(b), w))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        raw,
        std::collections::BTreeMap::from([
            (
                1,
                (
                    0,
                    "0.00000000000000000000".into(),
                    "9.0000000000000000".into(),
                    1
                )
            ),
            (2, (1, "NULL".into(), "NULL".into(), 1))
        ])
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), ls.clone()), (RelationId(2), rs.clone())]),
        refs(),
    )
    .unwrap();
    let reference_raw = reference
        .iter()
        .map(|(r, w)| {
            let [Value::BigInt(g), Value::BigInt(c), a, b] = r.values() else {
                panic!()
            };
            let text = |v: &Value| match v {
                Value::Null => "NULL".to_owned(),
                Value::Numeric(n) => n.to_string(),
                _ => panic!(),
            };
            (*g, (*c, text(a), text(b), *w))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(reference_raw, raw);
    let drain_l = ls.iter().map(|(r, _)| (r.clone(), -1)).collect();
    let drain_r = rs.iter().map(|(r, _)| (r.clone(), -1)).collect();
    let out = e.apply(Epoch(1), &drain_l, &drain_r).unwrap();
    assert_eq!(out.len(), 2);
    assert!(out.iter().all(|(_, w)| w == -1));
}

#[test]
fn simultaneous_wide_cross_terms_cancel_and_invalid_sources_retry() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(5),
                name: "n".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(4),
                id: FieldId(6),
                name: "a".into(),
            },
        ],
    )
    .unwrap();
    let a = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 1).unwrap()),
        ],
    )
    .unwrap();
    let phantom_l = Row::new(&l, vec![Value::BigInt(2), Value::Null]).unwrap();
    let phantom_r = Row::new(&r, vec![Value::BigInt(2), Value::Null]).unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let out = e
        .apply(
            Epoch(0),
            &vec![(a.clone(), 1)],
            &vec![(b.clone(), i64::MAX)],
        )
        .unwrap();
    assert_eq!(out.len(), 2);
    assert!(out.iter().any(|(r,w)| w == 1 && matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.scale()==20 && v.to_string()=="1.00000000000000000000")));
    assert!(
        out.iter()
            .any(|(r, w)| w == -1 && matches!(r.values(), [Value::BigInt(0), Value::Null]))
    );
    let initial_reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a.clone(), 1)]),
            (RelationId(2), vec![(b.clone(), i64::MAX)]),
        ]),
        refs(),
    )
    .unwrap();
    assert_eq!(initial_reference.len(), 1);
    let (r, w) = initial_reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert!(
        matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.scale()==20 && v.to_string()=="1.00000000000000000000")
    );
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(phantom_l.clone(), -1)],
            &vec![(b.clone(), -(i64::MAX - 1))]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(a.clone(), i64::MAX - 1)],
            &vec![(phantom_r.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert!(
        e.apply(
            Epoch(1),
            &vec![(a.clone(), i64::MAX - 1)],
            &vec![(b.clone(), -(i64::MAX - 1))]
        )
        .unwrap()
        .is_empty()
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a.clone(), i64::MAX)]),
            (RelationId(2), vec![(b.clone(), 1)]),
        ]),
        refs(),
    )
    .unwrap();
    let (r, w) = reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert_eq!(reference.len(), 1);
    assert!(
        matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.scale()==20 && v.to_string()=="1.00000000000000000000")
    );
    let out = e
        .apply(Epoch(2), &vec![(a, -i64::MAX)], &vec![(b, -1)])
        .unwrap();
    assert_eq!(out.len(), 2);
    assert!(out.iter().any(|(r,w)| w == -1 && matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.scale()==20 && v.to_string()=="1.00000000000000000000")));
    assert!(
        out.iter()
            .any(|(r, w)| w == 1 && matches!(r.values(), [Value::BigInt(0), Value::Null]))
    );
}

#[test]
fn joined_avg_slot_limits_preserve_both_sources() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![FieldId(2)],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(5),
                name: "n".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(4),
                id: FieldId(6),
                name: "a".into(),
            },
        ],
    )
    .unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let right = |k| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, 1).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b) = (left(0), right(0));
    let dl: Vec<_> = (1..=6).map(|k| (left(k), 1)).collect();
    let dr: Vec<_> = (1..=6).map(|k| (right(k), 1)).collect();
    for byte_mode in [false, true] {
        let mut hi = if byte_mode {
            limits().bytes
        } else {
            limits().work
        };
        let fits = |n| {
            let mut lim = limits();
            if byte_mode {
                lim.bytes = n
            } else {
                lim.work = n
            };
            let Ok(mut e) = JoinAvgEngine::new(&p, lim) else {
                return false;
            };
            e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                .is_ok()
                && e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
                    .is_ok()
        };
        assert!(fits(hi));
        let mut lo = 0;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut lim = limits();
        if byte_mode {
            lim.bytes = lo
        } else {
            lim.work = lo
        };
        let mut e = JoinAvgEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        let before = e
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(
            e.apply(Epoch(1), &dl, &dr),
            Err(if byte_mode {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(
            e.output()
                .iter()
                .map(|(r, w)| (r.to_owned(), w))
                .collect::<Vec<_>>(),
            before
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![(dl[0].0.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(dr[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let retry = e
            .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        let expected = clean
            .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(retry, expected);
        assert_eq!(retry.len(), 1);
    }
    let min_state = (1..=limits().state_rows)
        .find(|n| {
            let mut lim = limits();
            lim.state_rows = *n;
            JoinAvgEngine::new(&p, lim).is_ok_and(|mut e| {
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .is_ok()
            })
        })
        .unwrap();
    let mut lim = limits();
    lim.state_rows = min_state;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
        .unwrap();
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(e.apply(Epoch(1), &dl, &dr), Err(Error::StateLimit));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(dl[0].0.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(dr[0].0.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let retry = e
        .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
    clean
        .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
        .unwrap();
    assert_eq!(
        retry,
        clean
            .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>()
    );
    assert_eq!(retry.len(), 1);
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
        .unwrap();
    let replacement = Row::new(
        &r,
        vec![
            Value::BigInt(0),
            Value::Decimal(Decimal::new(d, 2).unwrap()),
        ],
    )
    .unwrap();
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(dl[0].0.clone(), 1)],
            &vec![(b.clone(), -1), (replacement.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(dl[0].0.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(replacement, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let retry = e
        .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
    clean
        .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
        .unwrap();
    assert_eq!(
        retry,
        clean
            .apply(Epoch(1), &vec![(a, -1)], &vec![(b, -1)])
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>()
    );
    assert_eq!(retry.len(), 1);
}

#[test]
fn joined_avg_slots_keep_shape_and_numeric_fences() {
    use rock_algebra::{Expr, Projection};
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(2, LogicalType::BigInt),
        f(3, LogicalType::Decimal(d)),
        f(4, LogicalType::Numeric),
    ])
    .unwrap();
    let make = |right_id| {
        Plan::inner_join(
            Plan::source(RelationId(1), l.clone()),
            Plan::source(right_id, r.clone()),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap()
    };
    let slots = || {
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(3),
            id: FieldId(5),
            name: "a".into(),
        }]
    };
    let src = Plan::source(RelationId(9), r.clone());
    let alias = |start| {
        Plan::project(
            src.clone(),
            (0..3)
                .map(|i| Projection {
                    id: FieldId(start + i),
                    name: format!("f{}", start + i),
                    expr: Expr::Column(FieldId(2 + i)),
                })
                .collect(),
        )
        .unwrap()
    };
    let self_join =
        Plan::inner_join(alias(10), alias(20), vec![(FieldId(10), FieldId(20))]).unwrap();
    assert!(
        Plan::ordered_aggregates(
            self_join,
            vec![],
            vec![AggregateSlot::AvgDecimal {
                field: FieldId(21),
                id: FieldId(30),
                name: "a".into()
            }]
        )
        .is_err()
    );
    let join = make(RelationId(2));
    let p = Plan::ordered_aggregates(join.clone(), vec![], slots()).unwrap();
    assert!(matches!(
        JoinAvgEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let filtered = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let nested = Plan::filter(
        filtered.clone(),
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert!(Plan::ordered_aggregates(nested, vec![], slots()).is_err());
    let filtered_plan = Plan::ordered_aggregates(filtered, vec![], slots()).unwrap();
    assert!(matches!(
        JoinAvgEngine::new(&filtered_plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn lossy_computed_and_union_roles_remain_fenced() {
    use rock_algebra::{Expr, Projection};
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let source = || Plan::source(RelationId(1), l.clone());
    let right = || Plan::source(RelationId(3), r.clone());
    let col = |id, field| Projection {
        id: FieldId(id),
        name: format!("p{id}"),
        expr: Expr::Column(FieldId(field)),
    };
    let slots = || {
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(4),
            id: FieldId(9),
            name: "a".into(),
        }]
    };
    let lossy = Plan::project(source(), vec![col(5, 1)]).unwrap();
    let join = Plan::inner_join(lossy, right(), vec![(FieldId(5), FieldId(3))]).unwrap();
    assert!(Plan::ordered_aggregates(join, vec![], slots()).is_err());
    let computed = Plan::project(
        source(),
        vec![
            col(1, 1),
            col(2, 2),
            Projection {
                id: FieldId(5),
                name: "computed".into(),
                expr: Expr::Greater(
                    Box::new(Expr::Column(FieldId(2))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(0),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            },
        ],
    )
    .unwrap();
    let bool_schema = Schema::new(vec![
        f(6, LogicalType::Boolean),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let computed_join = Plan::inner_join(
        computed,
        Plan::source(RelationId(3), bool_schema),
        vec![(FieldId(5), FieldId(6))],
    )
    .unwrap();
    assert!(Plan::ordered_aggregates(computed_join, vec![], slots()).is_err());
    let union = Plan::union_all(source(), Plan::source(RelationId(2), l)).unwrap();
    let join = Plan::inner_join(union, right(), vec![(FieldId(1), FieldId(3))]).unwrap();
    assert!(Plan::ordered_aggregates(join, vec![], slots()).is_err());
}
