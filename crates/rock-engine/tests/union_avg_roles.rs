use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn plan(project: bool) -> (Plan, Schema, Schema) {
    let d = DecimalType::new(8, 0).unwrap();
    let s = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, LogicalType::BigInt)]).unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), s.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let j = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(11)],
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(12),
            id: FieldId(20),
            name: "avg".into(),
        }],
    )
    .unwrap();
    let p = if project {
        Plan::project(
            p,
            vec![Projection {
                id: FieldId(30),
                name: "avg".into(),
                expr: Expr::Column(FieldId(20)),
            }],
        )
        .unwrap()
    } else {
        p
    };
    (p, s, r)
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 1_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 1_000_000_000,
    }
}
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn projected_scale_collisions_and_scale_only_replacement() {
    let (p, s, r) = plan(true);
    let d = DecimalType::new(8, 0).unwrap();
    let row = |k, v| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let right = |k| Row::new(&r, vec![Value::BigInt(k)]).unwrap();
    let (a, b, c, e) = (row(1, 1), row(1, 2), row(2, 1), row(2, 2));
    let (r1, r2) = (right(1), right(2));
    let k = 99_999_999i64;
    let left = vec![
        (a.clone(), 9999),
        (b.clone(), 1),
        (c.clone(), 9999 * k),
        (e.clone(), k),
    ];
    let rr = vec![(r1.clone(), 1), (r2.clone(), 1)];
    let mut engine = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, engine.output());
    assert!(bag.is_empty());
    add(
        &mut bag,
        engine
            .apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &rr)])
            .unwrap(),
    );
    let render = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::Numeric(v)] = r.values() else {
                    panic!()
                };
                ((v.to_string(), v.scale()), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    let expected = BTreeMap::from([
        (("1.00010000000000000000".into(), 20), 1),
        (("1.0001000000000000".into(), 16), 1),
    ]);
    assert_eq!(render(&bag), expected);
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), left.clone()), (RelationId(2), rr.clone())]),
        refs(),
    )
    .unwrap()
    .iter()
    .map(|(r, w)| {
        let [Value::Numeric(v)] = r.values() else {
            panic!()
        };
        ((v.to_string(), v.scale()), *w)
    })
    .collect::<BTreeMap<_, _>>();
    assert_eq!(reference, expected);
    let changes = vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)];
    let empty = vec![];
    let delta = engine
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &changes), (RelationId(2), &empty)],
        )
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
        render(&bag),
        BTreeMap::from([(("1.0001000000000000".into(), 16), 2)])
    );
    let updated = vec![(a, 9999 * k), (b, k), (c, 9999 * k), (e, k)];
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), updated), (RelationId(2), rr)]),
        refs(),
    )
    .unwrap()
    .iter()
    .map(|(r, w)| {
        let [Value::Numeric(v)] = r.values() else {
            panic!()
        };
        ((v.to_string(), v.scale()), *w)
    })
    .collect::<BTreeMap<_, _>>();
    assert_eq!(render(&bag), reference);
}
#[test]
fn late_output_limit_rejects_both_sources_and_retries() {
    let (p, s, r) = plan(false);
    let d = DecimalType::new(8, 0).unwrap();
    let left = |k| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, 1).unwrap()),
            ],
        )
        .unwrap()
    };
    let right = |k| Row::new(&r, vec![Value::BigInt(k)]).unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = JoinAvgEngine::new(&p, bound).unwrap();
    let mut clean = JoinAvgEngine::new(&p, bound).unwrap();
    let sl = vec![(left(1), 1)];
    let sr = vec![(right(1), 1)];
    let seed = e
        .apply_sources(Epoch(0), &[(RelationId(1), &sl), (RelationId(2), &sr)])
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(seed.len(), 1);
    clean
        .apply_sources(Epoch(0), &[(RelationId(1), &sl), (RelationId(2), &sr)])
        .unwrap();
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let bl = vec![(left(2), 1), (left(3), 1)];
    let br = vec![(right(2), 1), (right(3), 1)];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &bl), (RelationId(2), &br)])
            .err(),
        Some(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let empty = vec![];
    for key in [2, 3] {
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(left(key), -1)]),
                    (RelationId(2), &empty)
                ]
            )
            .err(),
            Some(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &empty),
                    (RelationId(2), &vec![(right(key), -1)])
                ]
            )
            .err(),
            Some(Error::InvalidMultiplicity)
        );
    }
    let retry_l = vec![(left(4), 1)];
    let retry_r = vec![(right(4), 1)];
    let a = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &retry_l), (RelationId(2), &retry_r)],
        )
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let b = clean
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &retry_l), (RelationId(2), &retry_r)],
        )
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(a, b);
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].1, 1);
    assert!(
        matches!(a[0].0.values(), [Value::BigInt(4), Value::Numeric(v)] if v.to_string() == "1.00000000000000000000" && v.scale() == 20)
    );
}

#[test]
fn scalar_empty_and_all_null_do_not_reinitialize() {
    let (grouped, s, r) = plan(false);
    let rock_algebra::Node::OrderedAggregates { input, .. } = grouped.node() else {
        panic!()
    };
    let p = Plan::ordered_aggregates(
        input.as_ref().clone(),
        vec![],
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(12),
            id: FieldId(20),
            name: "avg".into(),
        }],
    )
    .unwrap();
    let row = Row::new(&s, vec![Value::BigInt(1), Value::Null]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let initial = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].1, 1);
    assert_eq!(initial[0].0.values(), &[Value::Null]);
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let ref_empty = evaluate_avg_representations(&p, &empty, refs()).unwrap();
    assert_eq!(ref_empty.len(), 1);
    assert_eq!(
        ref_empty.first_key_value().unwrap().0.values(),
        &[Value::Null]
    );
    let l = vec![(row.clone(), 2)];
    let rr = vec![(right.clone(), 1)];
    assert!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &l), (RelationId(2), &rr)])
            .unwrap()
            .is_empty()
    );
    let ref_nonempty = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), l), (RelationId(2), rr)]),
        refs(),
    )
    .unwrap();
    assert_eq!(ref_nonempty.len(), 1);
    assert_eq!(
        ref_nonempty.first_key_value().unwrap().0.values(),
        &[Value::Null]
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(row, -2)]),
                (RelationId(2), &vec![(right, -1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn wide_lossy_support_and_sums_finalize_without_intermediate_narrowing() {
    let d = DecimalType::new(38, 0).unwrap();
    let s = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
        field(4, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, LogicalType::BigInt)]).unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), s.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let j = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(11)],
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(12),
            id: FieldId(20),
            name: "avg".into(),
        }],
    )
    .unwrap();
    let row = |k, v, tag| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, v).unwrap()),
                Value::BigInt(tag),
            ],
        )
        .unwrap()
    };
    let right = |k| Row::new(&r, vec![Value::BigInt(k)]).unwrap();
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let left = vec![
        (row(1, 1, 1), i64::MAX),
        (row(1, 1, 2), i64::MAX),
        (row(1, -1, 3), i64::MAX),
        (row(1, -1, 4), i64::MAX),
        (row(2, max, 5), i64::MAX),
        (row(2, max, 6), i64::MAX),
    ];
    let rr = vec![(right(1), i64::MAX), (right(2), i64::MAX)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let delta = e
        .apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &rr)])
        .unwrap();
    let render = |values: &[Value]| {
        let [Value::BigInt(k), Value::Numeric(v)] = values else {
            panic!()
        };
        (*k, v.to_string(), v.scale())
    };
    let actual = delta
        .iter()
        .map(|(r, w)| {
            assert_eq!(w, 1);
            render(r.values())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            (1, format!("0.{}", "0".repeat(56)), 56),
            (2, max.to_string(), 0)
        ]
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), left), (RelationId(2), rr)]),
        refs(),
    )
    .unwrap()
    .iter()
    .map(|(r, w)| {
        assert_eq!(*w, 1);
        render(r.values())
    })
    .collect::<Vec<_>>();
    assert_eq!(actual, reference);
}

#[test]
fn compact_count_sum_and_avg_slots_preserve_distinct_null_supports() {
    let (grouped, s, r) = plan(false);
    let rock_algebra::Node::OrderedAggregates { input, .. } = grouped.node() else {
        panic!()
    };
    let p = Plan::ordered_aggregates(
        input.as_ref().clone(),
        vec![FieldId(11)],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(20),
                name: "all".into(),
            },
            AggregateSlot::Count {
                field: FieldId(12),
                id: FieldId(21),
                name: "nonnull".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(12),
                id: FieldId(22),
                name: "sum".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(12),
                id: FieldId(23),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let d = DecimalType::new(8, 0).unwrap();
    let row = |v| Row::new(&s, vec![Value::BigInt(1), v]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let one = row(Value::Decimal(Decimal::new(d, 1).unwrap()));
    let null = row(Value::Null);
    let l = vec![(one.clone(), 2), (null.clone(), 1)];
    let rr = vec![(right.clone(), 1)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let got = e
        .apply_sources(Epoch(0), &[(RelationId(1), &l), (RelationId(2), &rr)])
        .unwrap();
    assert_eq!(got.len(), 1);
    let (out, w) = got.iter().next().unwrap();
    assert_eq!(w, 1);
    assert!(
        matches!(out.values(),[Value::BigInt(1),Value::BigInt(6),Value::BigInt(4),Value::Numeric(sum),Value::Numeric(avg)] if sum.to_string()=="4" && sum.scale()==0 && avg.to_string()=="1.00000000000000000000" && avg.scale()==20)
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), l), (RelationId(2), rr)]),
        refs(),
    )
    .unwrap();
    let (row, w) = reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert!(
        matches!(row.values(),[Value::BigInt(1),Value::BigInt(6),Value::BigInt(4),Value::Numeric(sum),Value::Numeric(avg)] if sum.to_string()=="4" && sum.scale()==0 && avg.to_string()=="1.00000000000000000000" && avg.scale()==20)
    );
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(one, -2), (null, -1)]),
                (RelationId(2), &vec![(right, -1)])
            ]
        )
        .unwrap()
        .len(),
        1
    );
}

#[test]
fn union_role_shares_right_physical_source() {
    let d = DecimalType::new(8, 0).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), schema.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let alias = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![
            Projection {
                id: FieldId(21),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(22),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        alias,
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![FieldId(11)],
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(12),
            id: FieldId(30),
            name: "avg".into(),
        }],
    )
    .unwrap();
    let row = |v| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(1),
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b) = (row(1), row(3));
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    add(
        &mut bag,
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &vec![(a.clone(), 1), (b.clone(), 1)])],
        )
        .unwrap(),
    );
    assert_eq!(bag.len(), 1);
    assert!(
        matches!(bag.first_key_value().unwrap().0.values(), [Value::BigInt(1), Value::Numeric(v)] if v.to_string() == "2.0000000000000000" && v.scale() == 16)
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(a.clone(), 1), (b.clone(), 1)])]),
        refs(),
    )
    .unwrap();
    let mut rendered = BTreeMap::new();
    for (r, w) in reference {
        rendered.insert(format!("{:?}", r.values()), w);
    }
    assert_eq!(
        bag.iter()
            .map(|(r, w)| (format!("{:?}", r.values()), *w))
            .collect::<BTreeMap<_, _>>(),
        rendered
    );
    add(
        &mut bag,
        e.apply_sources(Epoch(1), &[(RelationId(1), &vec![(b.clone(), -1)])])
            .unwrap(),
    );
    assert_eq!(bag.len(), 1);
    assert!(
        matches!(bag.first_key_value().unwrap().0.values(), [Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000" && v.scale()==20)
    );
    let reference =
        evaluate_avg_representations(&p, &Sources::from([(RelationId(1), vec![(a, 1)])]), refs())
            .unwrap();
    let mut rendered = BTreeMap::new();
    for (r, w) in reference {
        rendered.insert(format!("{:?}", r.values()), w);
    }
    assert_eq!(
        bag.iter()
            .map(|(r, w)| (format!("{:?}", r.values()), *w))
            .collect::<BTreeMap<_, _>>(),
        rendered
    );
}

#[test]
fn calibrated_union_avg_limits_retry_both_sources() {
    let (p, s, r) = plan(false);
    let d = DecimalType::new(8, 0).unwrap();
    let left = |k| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, 1).unwrap()),
            ],
        )
        .unwrap()
    };
    let right = |k| Row::new(&r, vec![Value::BigInt(k)]).unwrap();
    let sl = vec![(left(1), 1)];
    let sr = vec![(right(1), 1)];
    let big_l: Vec<_> = (2..12).map(|k| (left(k), 1)).collect();
    let big_r: Vec<_> = (2..12).map(|k| (right(k), 1)).collect();
    for work in [true, false] {
        let trial = |n| {
            let mut lim = limits();
            if work {
                lim.work = n
            } else {
                lim.bytes = n
            }
            let Ok(mut e) = JoinAvgEngine::new(&p, lim) else {
                return false;
            };
            e.apply_sources(Epoch(0), &[(RelationId(1), &sl), (RelationId(2), &sr)])
                .is_ok()
                && e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &big_l), (RelationId(2), &big_r)],
                )
                .is_ok()
        };
        let (mut low, mut high) = (0, if work { 1_000_000_000 } else { 200_000_000 });
        assert!(trial(high));
        while low + 1 < high {
            let m = low + (high - low) / 2;
            if trial(m) { high = m } else { low = m }
        }
        let mut lim = limits();
        if work {
            lim.work = low
        } else {
            lim.bytes = low
        }
        let mut e = JoinAvgEngine::new(&p, lim).unwrap();
        let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
        for engine in [&mut e, &mut clean] {
            engine
                .apply_sources(Epoch(0), &[(RelationId(1), &sl), (RelationId(2), &sr)])
                .unwrap();
        }
        let before = e
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &big_l), (RelationId(2), &big_r)]
            )
            .err(),
            Some(if work {
                Error::WorkLimit
            } else {
                Error::ByteLimit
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
        let empty = vec![];
        for key in [2, 11] {
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[
                        (RelationId(1), &vec![(left(key), -1)]),
                        (RelationId(2), &empty)
                    ]
                )
                .err(),
                Some(Error::InvalidMultiplicity)
            );
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[
                        (RelationId(1), &empty),
                        (RelationId(2), &vec![(right(key), -1)])
                    ]
                )
                .err(),
                Some(Error::InvalidMultiplicity)
            );
        }
        let rl = vec![(left(1), -1)];
        let rr = vec![(right(1), -1)];
        let actual = e
            .apply_sources(Epoch(1), &[(RelationId(1), &rl), (RelationId(2), &rr)])
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        let expected = clean
            .apply_sources(Epoch(1), &[(RelationId(1), &rl), (RelationId(2), &rr)])
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].1, -1);
        eprintln!(
            "{} failure bound={low}, success bound={high}; failure stage not determined",
            if work { "work" } else { "byte" }
        );
    }
}
