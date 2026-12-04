use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinAvgEngine, Limits};
fn f(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn lit(v: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(v),
        data_type: LogicalType::BigInt,
    }
}
fn plan() -> (Plan, Schema, Schema) {
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::Boolean),
        f(4, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(5, LogicalType::BigInt),
        f(6, LogicalType::BigInt),
        f(7, LogicalType::BigInt),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(5))],
    )
    .unwrap();
    let a = Plan::filter(j, Expr::Column(FieldId(3))).unwrap();
    let p = Plan::project(
        a,
        vec![
            Projection {
                id: FieldId(10),
                name: "region".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(11),
                name: "v".into(),
                expr: Expr::Column(FieldId(6)),
            },
            Projection {
                id: FieldId(12),
                name: "n".into(),
                expr: Expr::Column(FieldId(7)),
            },
        ],
    )
    .unwrap();
    let b = Plan::filter(
        p,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(11))),
                Box::new(lit(1)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap();
    let agg = Plan::ordered_aggregates(
        b,
        vec![FieldId(10)],
        vec![
            AggregateSlot::Count {
                field: FieldId(12),
                id: FieldId(13),
                name: "count".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(11),
                id: FieldId(14),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    (agg, l, r)
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    }
}
#[test]
fn wide_lossy_and_atomic_retry() {
    let (p, l, r) = plan();
    let left = |id| {
        Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(10),
                Value::Boolean(true),
                Value::BigInt(id),
            ],
        )
        .unwrap()
    };
    let right = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v), Value::Null]).unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let lv = vec![(left(1), i64::MAX), (left(2), 1)];
    let rv = vec![(right(1), i64::MAX)];
    let out = e.apply(Epoch(0), &lv, &rv).unwrap();
    assert!(out.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(10),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000" && v.scale()==20)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), lv.clone()), (RelationId(2), rv.clone())]),
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(10),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000" && v.scale()==20)
    );
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let bad = right(i64::MAX);
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(bad.clone(), 1)]).err(),
        Some(Error::Overflow)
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
        e.apply(Epoch(1), &vec![], &vec![(bad, -1)]).err(),
        Some(Error::InvalidMultiplicity)
    );
    let good = right(2);
    let out = e.apply(Epoch(1), &vec![], &vec![(good, 1)]).unwrap();
    assert!(!out.is_empty());
}
#[test]
fn simultaneous_new_key_contributes_cross_term_and_reference() {
    use rock_engine::AvgRow;
    use std::collections::BTreeMap;
    let (p, l, r) = plan();
    let left = |k, region, id| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(region),
                Value::Boolean(true),
                Value::BigInt(id),
            ],
        )
        .unwrap()
    };
    let right = |k, v| Row::new(&r, vec![Value::BigInt(k), Value::BigInt(v), Value::Null]).unwrap();
    let (a, b, x, y) = (left(1, 10, 1), left(2, 20, 2), right(1, 1), right(2, 5));
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    for (row, w) in e
        .apply(
            Epoch(0),
            &vec![(a.clone(), i64::MAX)],
            &vec![(x.clone(), i64::MAX)],
        )
        .unwrap()
        .iter()
    {
        *bag.entry(row.to_owned()).or_default() += w;
    }
    for (row, w) in e
        .apply(Epoch(1), &vec![(b.clone(), 1)], &vec![(y.clone(), 1)])
        .unwrap()
        .iter()
    {
        *bag.entry(row.to_owned()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
    let raw = bag
        .iter()
        .map(|(r, w)| {
            let [Value::BigInt(g), Value::BigInt(n), Value::Numeric(v)] = r.values() else {
                panic!()
            };
            (*g, *n, v.to_string(), v.scale(), *w)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        raw,
        vec![
            (10, 0, "1.00000000000000000000".into(), 20, 1),
            (20, 0, "5.0000000000000000".into(), 16, 1)
        ]
    );
    let sources = Sources::from([
        (RelationId(1), vec![(a, i64::MAX), (b, 1)]),
        (RelationId(2), vec![(x, i64::MAX), (y, 1)]),
    ]);
    let refbag = evaluate_avg_representations(
        &p,
        &sources,
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let expected = refbag
        .iter()
        .map(|(r, w)| {
            let [Value::BigInt(g), Value::BigInt(n), Value::Numeric(v)] = r.values() else {
                panic!()
            };
            (*g, *n, v.to_string(), v.scale(), *w)
        })
        .collect::<Vec<_>>();
    assert_eq!(raw, expected);
}
#[test]
fn first_filter_masks_late_overflow_and_retry_keeps_sources() {
    let (p, l, r) = plan();
    let left = |on| {
        Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(10),
                Value::Boolean(on),
                Value::BigInt(1),
            ],
        )
        .unwrap()
    };
    let right = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v), Value::Null]).unwrap();
    let (mut e, disabled, bad) = (
        JoinAvgEngine::new(&p, limits()).unwrap(),
        left(false),
        right(i64::MAX),
    );
    let enabled = left(true);
    assert!(
        e.apply(
            Epoch(0),
            &vec![(disabled.clone(), 1)],
            &vec![(bad.clone(), 1)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(disabled.clone(), -1), (enabled.clone(), 1)],
            &vec![]
        )
        .err(),
        Some(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(1), &vec![(enabled.clone(), -1)], &vec![])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    let good = right(1);
    let out = e
        .apply(
            Epoch(1),
            &vec![(disabled, -1), (enabled.clone(), 1)],
            &vec![(bad, -1), (good.clone(), 1)],
        )
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(10),Value::BigInt(0),Value::Numeric(v)]if v.to_string()=="1.00000000000000000000"&&v.scale()==20)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(enabled, 1)]),
            (RelationId(2), vec![(good, 1)]),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(10),Value::BigInt(0),Value::Numeric(v)]if v.to_string()=="1.00000000000000000000"&&v.scale()==20)
    );
}
#[test]
fn stage_output_limit_failure_retains_both_source_preimages() {
    let (p, l, r) = plan();
    let left = |k| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(k),
                Value::Boolean(true),
                Value::BigInt(k),
            ],
        )
        .unwrap()
    };
    let right = |k| Row::new(&r, vec![Value::BigInt(k), Value::BigInt(1), Value::Null]).unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let (mut e, mut clean) = (
        JoinAvgEngine::new(&p, bound).unwrap(),
        JoinAvgEngine::new(&p, bound).unwrap(),
    );
    let sl = vec![(left(1), 1)];
    let sr = vec![(right(1), 1)];
    for x in [&mut e, &mut clean] {
        x.apply(Epoch(0), &sl, &sr).unwrap();
    }
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let bl = vec![(left(2), 1), (left(3), 1)];
    let br = vec![(right(2), 1), (right(3), 1)];
    assert_eq!(e.apply(Epoch(1), &bl, &br).err(), Some(Error::OutputLimit));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    for k in [2, 3] {
        assert_eq!(
            e.apply(Epoch(1), &vec![(left(k), -1)], &vec![]).err(),
            Some(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(right(k), -1)]).err(),
            Some(Error::InvalidMultiplicity)
        );
    }
    let dl = vec![(left(4), 1)];
    let dr = vec![(right(4), 1)];
    let actual = e
        .apply(Epoch(1), &dl, &dr)
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let expected = clean
        .apply(Epoch(1), &dl, &dr)
        .unwrap()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 1);
    assert!(
        matches!(actual[0].0.values(),[Value::BigInt(4),Value::BigInt(0),Value::Numeric(v)]if v.to_string()=="1.00000000000000000000"&&v.scale()==20)
    );
}
#[test]
fn malformed_right_is_rejected_before_fallible_stages() {
    let (p, l, r) = plan();
    let left = Row::new(
        &l,
        vec![
            Value::BigInt(1),
            Value::BigInt(10),
            Value::Boolean(true),
            Value::BigInt(1),
        ],
    )
    .unwrap();
    let right = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v), Value::Null]).unwrap();
    let wrong = Schema::new(vec![
        f(5, LogicalType::BigInt),
        f(6, LogicalType::Boolean),
        f(7, LogicalType::BigInt),
    ])
    .unwrap();
    let malformed = Row::new(
        &wrong,
        vec![Value::BigInt(1), Value::Boolean(true), Value::Null],
    )
    .unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(matches!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), 1)],
            &vec![(right(i64::MAX), 1), (malformed, 1)]
        )
        .err(),
        Some(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), 1)],
            &vec![(right(i64::MAX), 1)]
        )
        .err(),
        Some(Error::Overflow)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![(left.clone(), -1)], &vec![]).err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![], &vec![(right(i64::MAX), -1)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(0), &vec![(left, 1)], &vec![(right(1), 1)])
            .unwrap()
            .iter()
            .any(|(_, w)| w == 1)
    );
}
#[test]
fn calibrated_stage_work_and_bytes_reject_and_retry() {
    let (p, l, r) = plan();
    let left = |k| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(k),
                Value::Boolean(true),
                Value::BigInt(k),
            ],
        )
        .unwrap()
    };
    let right = |k| Row::new(&r, vec![Value::BigInt(k), Value::BigInt(1), Value::Null]).unwrap();
    let sl = vec![(left(1), 1)];
    let sr = vec![(right(1), 1)];
    let bl = (2..12).map(|k| (left(k), 1)).collect::<Vec<_>>();
    let br = (2..12).map(|k| (right(k), 1)).collect::<Vec<_>>();
    for work in [true, false] {
        let trial = |n| {
            let mut bound = limits();
            if work {
                bound.work = n
            } else {
                bound.bytes = n
            }
            let Ok(mut e) = JoinAvgEngine::new(&p, bound) else {
                return false;
            };
            e.apply(Epoch(0), &sl, &sr).is_ok() && e.apply(Epoch(1), &bl, &br).is_ok()
        };
        let (mut low, mut high) = (0, if work { 2_000_000_000 } else { 200_000_000 });
        assert!(trial(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if trial(mid) { high = mid } else { low = mid }
        }
        let mut bound = limits();
        if work {
            bound.work = low
        } else {
            bound.bytes = low
        };
        let (mut e, mut clean) = (
            JoinAvgEngine::new(&p, bound).unwrap(),
            JoinAvgEngine::new(&p, bound).unwrap(),
        );
        for x in [&mut e, &mut clean] {
            x.apply(Epoch(0), &sl, &sr).unwrap();
        }
        let before = e
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(
            e.apply(Epoch(1), &bl, &br).err(),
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
        for k in [2, 11] {
            assert_eq!(
                e.apply(Epoch(1), &vec![(left(k), -1)], &vec![]).err(),
                Some(Error::InvalidMultiplicity)
            );
            assert_eq!(
                e.apply(Epoch(1), &vec![], &vec![(right(k), -1)]).err(),
                Some(Error::InvalidMultiplicity)
            );
        }
        let dl = vec![(left(1), -1)];
        let dr = vec![(right(1), -1)];
        let got = e
            .apply(Epoch(1), &dl, &dr)
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        let want = clean
            .apply(Epoch(1), &dl, &dr)
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(got, want);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1, -1);
        eprintln!(
            "{} failure {low} success {high}; stage undetermined",
            if work { "work" } else { "bytes" }
        );
    }
}
#[test]
fn staged_mixed_integer_and_decimal_slots_share_one_group() {
    use rock_core::decimal::{Decimal, DecimalType};
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::Boolean)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::BigInt),
        f(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(j, Expr::Column(FieldId(2))).unwrap();
    let project = Plan::project(
        filtered,
        vec![
            Projection {
                id: FieldId(11),
                name: "d".into(),
                expr: Expr::Column(FieldId(5)),
            },
            Projection {
                id: FieldId(10),
                name: "i".into(),
                expr: Expr::Column(FieldId(4)),
            },
        ],
    )
    .unwrap();
    let filtered = Plan::filter(
        project,
        Expr::Greater(Box::new(Expr::Column(FieldId(10))), Box::new(lit(0))),
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        filtered,
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(19),
                name: "star".into(),
            },
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(10))),
                    Box::new(lit(1)),
                )),
                id: FieldId(20),
                name: "c".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(10),
                id: FieldId(21),
                name: "si".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(11),
                id: FieldId(22),
                name: "sd".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(10),
                id: FieldId(23),
                name: "ai".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(11),
                id: FieldId(24),
                name: "ad".into(),
            },
        ],
    )
    .unwrap();
    let lv = vec![(
        Row::new(&l, vec![Value::BigInt(1), Value::Boolean(true)]).unwrap(),
        2,
    )];
    let row = |value, decimal| {
        Row::new(&r, vec![Value::BigInt(1), Value::BigInt(value), decimal]).unwrap()
    };
    let rv = vec![
        (row(3, Value::Decimal(Decimal::new(d, 400).unwrap())), 1),
        (row(3, Value::Null), 1),
    ];
    use rock_engine::{AvgChanges, AvgRow};
    use std::collections::BTreeMap;
    let add = |bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>| {
        for (row, weight) in changes.iter() {
            *bag.entry(row.to_owned()).or_default() += weight;
        }
        bag.retain(|_, w| *w != 0);
    };
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut observed = BTreeMap::new();
    add(&mut observed, e.output());
    assert_eq!(observed.len(), 1);
    assert!(
        matches!(observed.first_key_value().unwrap(),(r,1) if matches!(r.values(),[Value::BigInt(0),Value::BigInt(0),Value::Null,Value::Null,Value::Null,Value::Null]))
    );
    let initial_reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(initial_reference.len(), 1);
    assert!(
        matches!(initial_reference.first_key_value().unwrap(),(r,1) if matches!(r.values(),[Value::BigInt(0),Value::BigInt(0),Value::Null,Value::Null,Value::Null,Value::Null]))
    );
    let out = e.apply(Epoch(0), &lv, &rv).unwrap();
    assert_eq!(out.len(), 2);
    add(&mut observed, out);
    assert_eq!(observed.len(), 1);
    let check = |row: &[Value]| matches!(row,[Value::BigInt(4),Value::BigInt(4),Value::Numeric(si),Value::Numeric(sd),Value::Numeric(ai),Value::Numeric(ad)] if si.to_string()=="12" && sd.to_string()=="8.00" && sd.scale()==2 && ai.to_string()=="3.0000000000000000" && ai.scale()==16 && ad.to_string()=="4.0000000000000000" && ad.scale()==16);
    assert_eq!(*observed.first_key_value().unwrap().1, 1);
    assert!(check(observed.first_key_value().unwrap().0.values()));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), lv.clone()), (RelationId(2), rv.clone())]),
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    assert_eq!(*reference.first_key_value().unwrap().1, 1);
    assert!(check(reference.first_key_value().unwrap().0.values()));
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let overflow = row(i64::MAX, Value::Null);
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(overflow.clone(), 1)])
            .err(),
        Some(Error::Overflow)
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
        e.apply(Epoch(1), &vec![], &vec![(overflow, -1)]).err(),
        Some(Error::InvalidMultiplicity)
    );
    let replacement = row(2, Value::Null);
    let out = e
        .apply(Epoch(1), &vec![], &vec![(replacement.clone(), 1)])
        .unwrap();
    assert_eq!(out.len(), 2);
    add(&mut observed, out);
    assert_eq!(observed.len(), 1);
    let check_retry = |row: &[Value]| matches!(row,[Value::BigInt(6),Value::BigInt(6),Value::Numeric(si),Value::Numeric(sd),Value::Numeric(ai),Value::Numeric(ad)] if si.to_string()=="16" && sd.to_string()=="8.00" && sd.scale()==2 && ai.to_string()=="2.6666666666666667" && ai.scale()==16 && ad.to_string()=="4.0000000000000000" && ad.scale()==16);
    assert_eq!(*observed.first_key_value().unwrap().1, 1);
    assert!(check_retry(observed.first_key_value().unwrap().0.values()));
    let mut current = rv;
    current.push((replacement, 1));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), lv), (RelationId(2), current)]),
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    assert_eq!(*reference.first_key_value().unwrap().1, 1);
    assert!(check_retry(reference.first_key_value().unwrap().0.values()));
}

#[test]
fn false_filter_masks_overflowing_projection_until_exposed_and_retried() {
    let (base, l, r) = plan();
    let rock_algebra::Node::OrderedAggregates {
        input,
        groups,
        slots,
        ..
    } = base.node()
    else {
        panic!()
    };
    let rock_algebra::Node::Filter {
        input: project,
        predicate,
    } = input.node()
    else {
        panic!()
    };
    let rock_algebra::Node::Project {
        input: first,
        expressions,
    } = project.node()
    else {
        panic!()
    };
    let mut exprs = expressions.clone();
    exprs[1].expr = Expr::Add(Box::new(Expr::Column(FieldId(6))), Box::new(lit(1)));
    let computed = Plan::project(first.as_ref().clone(), exprs).unwrap();
    let filtered = Plan::filter(computed, predicate.clone()).unwrap();
    let p = Plan::ordered_aggregates(filtered, groups.clone(), slots.clone()).unwrap();
    let left = |enabled| {
        Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(10),
                Value::Boolean(enabled),
                Value::BigInt(1),
            ],
        )
        .unwrap()
    };
    let right = |value| {
        Row::new(
            &r,
            vec![Value::BigInt(1), Value::BigInt(value), Value::Null],
        )
        .unwrap()
    };
    let (disabled, enabled, bad) = (left(false), left(true), right(i64::MAX));
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    assert!(
        e.apply(
            Epoch(0),
            &vec![(disabled.clone(), 1)],
            &vec![(bad.clone(), 1)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(disabled.clone(), -1), (enabled.clone(), 1)],
            &vec![]
        )
        .err(),
        Some(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(1), &vec![(enabled.clone(), -1)], &vec![])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    let good = right(1);
    let out = e
        .apply(
            Epoch(1),
            &vec![(disabled, -1), (enabled.clone(), 1)],
            &vec![(bad, -1), (good.clone(), 1)],
        )
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(10),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="2.0000000000000000" && v.scale()==16)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(enabled, 1)]),
            (RelationId(2), vec![(good, 1)]),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 200_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(10),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="2.0000000000000000"&&v.scale()==16)
    );
}
#[test]
fn staged_count_star_overflow_is_atomic_and_retryable() {
    let (base, l, r) = plan();
    let rock_algebra::Node::OrderedAggregates { input, groups, .. } = base.node() else {
        panic!()
    };
    let p = Plan::ordered_aggregates(
        input.as_ref().clone(),
        groups.clone(),
        vec![
            AggregateSlot::CountStar {
                id: FieldId(13),
                name: "count".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(11),
                id: FieldId(14),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let left = Row::new(
        &l,
        vec![
            Value::BigInt(1),
            Value::BigInt(10),
            Value::Boolean(true),
            Value::BigInt(1),
        ],
    )
    .unwrap();
    let right = Row::new(&r, vec![Value::BigInt(1), Value::BigInt(1), Value::Null]).unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), i64::MAX)],
            &vec![(right.clone(), i64::MAX)]
        )
        .err(),
        Some(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), &vec![(left.clone(), -1)], &vec![]).err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![], &vec![(right.clone(), -1)]).err(),
        Some(Error::InvalidMultiplicity)
    );
    let out = e
        .apply(Epoch(0), &vec![(left, 1)], &vec![(right, 1)])
        .unwrap();
    assert_eq!(out.len(), 1);
    assert!(out.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(10),Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000"&&v.scale()==20)));
}
