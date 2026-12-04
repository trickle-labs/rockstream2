use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 256,
        output_rows: 64,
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
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0)
}
#[test]
fn wide_filter_true_false_null_and_drain() {
    let d = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = (0..10)
        .map(|i| {
            (
                Row::new(&l, vec![Value::BigInt(7), Value::BigInt(i), Value::Null]).unwrap(),
                i64::MAX,
            )
        })
        .collect::<Vec<_>>();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(
                Decimal::new(d, 99_999_999_999_999_999_999_999_999_999_999_999_999).unwrap(),
            ),
        ],
    )
    .unwrap();
    for pred in [Value::Boolean(true), Value::Boolean(false), Value::Null] {
        let j = Plan::inner_join(
            Plan::source(RelationId(1), l.clone()),
            Plan::source(RelationId(2), r.clone()),
            vec![(FieldId(1), FieldId(4))],
        )
        .unwrap();
        let filtered = Plan::filter(
            j,
            Expr::Literal {
                value: pred.clone(),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let p = Plan::ordered_aggregates(
            filtered,
            vec![],
            vec![
                AggregateSlot::Count {
                    field: FieldId(3),
                    id: FieldId(6),
                    name: "count".into(),
                },
                AggregateSlot::AvgDecimal {
                    field: FieldId(5),
                    id: FieldId(7),
                    name: "avg".into(),
                },
            ],
        )
        .unwrap();
        assert!(matches!(
            JoinCountEngine::new(&p, limits()),
            Err(Error::UnsupportedPlan)
        ));
        let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert!(matches!(
            bag.first_key_value().unwrap().0.values(),
            [Value::BigInt(0), Value::Null]
        ));
        add(
            &mut bag,
            e.apply(Epoch(0), &left, &vec![(right.clone(), i64::MAX)])
                .unwrap(),
        );
        let (actual, w) = bag.first_key_value().unwrap();
        assert_eq!(*w, 1);
        assert_eq!(bag.len(), 1);
        if pred == Value::Boolean(true) {
            assert!(
                matches!(actual.values(),[Value::BigInt(0),Value::Numeric(v)] if v.scale()==0 && v.to_string()=="99999999999999999999999999999999999999")
            );
        } else {
            assert!(matches!(actual.values(), [Value::BigInt(0), Value::Null]));
        }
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
        let (rr, rw) = reference.first_key_value().unwrap();
        assert_eq!(*rw, 1);
        if pred == Value::Boolean(true) {
            assert!(
                matches!(rr.values(), [Value::BigInt(0), Value::Numeric(v)] if v.scale() == 0 && v.display_scale() == 0 && v.to_string() == "99999999999999999999999999999999999999")
            );
        } else {
            assert!(matches!(rr.values(), [Value::BigInt(0), Value::Null]));
        }
        let drain = left.iter().map(|(r, _)| (r.clone(), -i64::MAX)).collect();
        add(
            &mut bag,
            e.apply(Epoch(1), &drain, &vec![(right.clone(), -i64::MAX)])
                .unwrap(),
        );
        assert!(matches!(
            bag.first_key_value().unwrap().0.values(),
            [Value::BigInt(0), Value::Null]
        ));
    }
}

#[test]
fn mixed_filter_masks_errors_preserves_scales_and_retries() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::BigInt),
        field(6, LogicalType::Decimal(d)),
        field(7, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = |g, flag| Row::new(&l, vec![Value::BigInt(g), Value::BigInt(g), flag]).unwrap();
    let right = |g, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(g),
                Value::BigInt(1),
                Value::Decimal(Decimal::new(d, v).unwrap()),
                if v == 1 {
                    Value::Null
                } else {
                    Value::Decimal(Decimal::new(d, 5).unwrap())
                },
            ],
        )
        .unwrap()
    };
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
        Box::new(Expr::Column(FieldId(5))),
    );
    let filtered = Plan::filter(j, pred).unwrap();
    let agg = Plan::ordered_aggregates(
        filtered,
        vec![FieldId(2)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(8),
                name: "count".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(6),
                id: FieldId(9),
                name: "avg".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(7),
                id: FieldId(10),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let p = Plan::project(
        agg,
        vec![Projection {
            id: FieldId(11),
            name: "avg".into(),
            expr: Expr::Column(FieldId(9)),
        }],
    )
    .unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let a = left(1, Value::BigInt(1));
    let b = left(2, Value::BigInt(1));
    let null = left(3, Value::Null);
    let no = left(3, Value::BigInt(-1));
    let bad = left(9, Value::BigInt(i64::MAX));
    let phantom = left(8, Value::Null);
    let bad_right = right(9, 1);
    let phantom_right = right(8, 1);
    let k = 99_999_999i64;
    let ls = vec![
        (a.clone(), 1),
        (b.clone(), k),
        (null, 1),
        (no, 1),
        (bad.clone(), 1),
    ];
    let rs = vec![
        (right(1, 1), 9999),
        (right(1, 2), 1),
        (right(2, 1), 9999),
        (right(2, 2), 1),
        (right(3, 1), 1),
    ];
    add(&mut bag, e.apply(Epoch(0), &ls, &rs).unwrap());
    let raw = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!()
                };
                (n.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        raw(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
    // Value-only equality would collapse the two distinct output representations.
    let mut value_only = BTreeMap::<Value, i64>::new();
    for (row, weight) in &bag {
        *value_only.entry(row.values()[0].clone()).or_default() += weight;
    }
    assert_eq!(value_only.len(), 1);
    assert_eq!(*value_only.values().next().unwrap(), 2);
    assert_ne!(value_only.len(), bag.len());
    let check = |bag: &BTreeMap<AvgRow, i64>, ls: Vec<(Row, i64)>, rs: Vec<(Row, i64)>| {
        let refbag = evaluate_avg_representations(
            &p,
            &Sources::from([(RelationId(1), ls), (RelationId(2), rs)]),
            refs(),
        )
        .unwrap();
        let rendered = refbag
            .iter()
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!()
                };
                (n.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(rendered, raw(bag))
    };
    check(&bag, ls.clone(), rs.clone());
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(phantom, -1)],
            &vec![(bad_right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![],
            &vec![(phantom_right, -1), (bad_right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(bad_right.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let delta = e
        .apply(Epoch(1), &vec![(a.clone(), k - 1)], &vec![])
        .unwrap();
    let scales = delta
        .iter()
        .map(|(r, w)| {
            let [Value::Numeric(v)] = r.values() else {
                panic!()
            };
            (w, v.scale())
        })
        .collect::<Vec<_>>();
    assert_eq!(scales, vec![(1, 16), (-1, 20)]);
    add(&mut bag, delta);
    assert_eq!(
        raw(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2)])
    );
    let mut now = ls.clone();
    now[0].1 = k;
    check(&bag, now, rs);
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(bad_right, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn filtered_joined_avg_limits_preserve_both_sources() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        filtered,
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
