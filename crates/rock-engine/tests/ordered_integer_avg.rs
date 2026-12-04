use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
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
fn wide_nullable_count_and_avg_are_independent_and_retryable() {
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![f(3, LogicalType::BigInt), f(4, LogicalType::BigInt)]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let slots = |field| {
        vec![
            AggregateSlot::Count {
                field: FieldId(field),
                id: FieldId(5),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(4),
                id: FieldId(6),
                name: "avg".into(),
            },
        ]
    };
    let good = Plan::ordered_aggregates(join.clone(), vec![], slots(2)).unwrap();
    let overflow = Plan::ordered_aggregates(join, vec![], slots(4)).unwrap();
    let a = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let b = Row::new(&r, vec![Value::BigInt(1), Value::BigInt(i64::MIN)]).unwrap();
    let left = vec![(a.clone(), i64::MAX)];
    let right = vec![(b.clone(), i64::MAX)];
    let mut e = JoinAvgEngine::new(&good, limits()).unwrap();
    let initial = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(
        matches!(initial.as_slice(),[(r,1)] if matches!(r.values(),[Value::BigInt(0),Value::Null]))
    );
    let out = e.apply(Epoch(0), &left, &right).unwrap();
    let plus = out.iter().find(|(_, w)| *w == 1).unwrap().0;
    assert!(
        matches!(plus.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string() && v.scale()==0)
    );
    let expected = evaluate_avg_representations(
        &good,
        &Sources::from([
            (RelationId(1), left.clone()),
            (RelationId(2), right.clone()),
        ]),
        refs(),
    )
    .unwrap();
    assert_eq!(expected.len(), 1);
    assert!(
        matches!(expected.first_key_value().unwrap().0.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string() && v.scale()==0)
    );
    let mut failed = JoinAvgEngine::new(&overflow, limits()).unwrap();
    assert_eq!(
        failed.apply(Epoch(0), &left, &right).err(),
        Some(Error::Overflow)
    );
    assert_eq!(failed.epoch(), Epoch(0));
    assert!(
        matches!(failed.output().iter().collect::<Vec<_>>().as_slice(),[(r,1)] if matches!(r.values(),[Value::BigInt(0),Value::Null]))
    );
    assert_eq!(
        failed
            .apply(Epoch(0), &vec![(a.clone(), -1)], &vec![])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(
        failed
            .apply(Epoch(0), &vec![], &vec![(b.clone(), -1)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    let out = failed
        .apply(Epoch(0), &vec![(a, 1)], &vec![(b, 1)])
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string())));
}

#[test]
fn ordered_direct_integer_widths_keep_numeric_avg_and_null_support() {
    use rock_engine::OrderedAvgEngine;
    for (ty, one, zero) in [
        (
            LogicalType::SmallInt,
            Value::SmallInt(1),
            Value::SmallInt(0),
        ),
        (LogicalType::Integer, Value::Integer(1), Value::Integer(0)),
        (LogicalType::BigInt, Value::BigInt(1), Value::BigInt(0)),
    ] {
        let s = Schema::new(vec![f(1, ty)]).unwrap();
        let plan = Plan::ordered_aggregates(
            Plan::source(RelationId(1), s.clone()),
            vec![],
            vec![
                AggregateSlot::Count {
                    field: FieldId(1),
                    id: FieldId(2),
                    name: "n".into(),
                },
                AggregateSlot::AvgInteger {
                    field: FieldId(1),
                    id: FieldId(3),
                    name: "avg".into(),
                },
            ],
        )
        .unwrap();
        assert_eq!(plan.schema().fields()[1].data_type, LogicalType::Numeric);
        let row = |v| Row::new(&s, vec![v]).unwrap();
        let mut e = OrderedAvgEngine::new(&plan, limits()).unwrap();
        assert!(
            matches!(e.output().iter().collect::<Vec<_>>().as_slice(),[(r,1)] if matches!(r.values(),[Value::BigInt(0),Value::Null]))
        );
        let batch = vec![(row(one), 1), (row(zero), 2), (row(Value::Null), 5)];
        let out = e.apply(Epoch(0), RelationId(1), &batch).unwrap();
        assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(3),Value::Numeric(v)] if v.to_string()=="0.33333333333333333333" && v.scale()==20)));
        let reference =
            evaluate_avg_representations(&plan, &Sources::from([(RelationId(1), batch)]), refs())
                .unwrap();
        assert!(
            matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(3),Value::Numeric(v)] if v.to_string()=="0.33333333333333333333" && v.scale()==20)
        );
    }
}

#[test]
fn big_join_cancellation_finalizes_before_narrowing() {
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![f(3, LogicalType::BigInt), f(4, LogicalType::BigInt)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(5),
                name: "nulls".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(4),
                id: FieldId(6),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let a = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let row = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v)]).unwrap();
    let left = vec![(a, i64::MAX)];
    let right = vec![(row(i64::MIN), i64::MAX), (row(i64::MAX), i64::MAX)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let out = e.apply(Epoch(0), &left, &right).unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="-0.50000000000000000000" && v.scale()==20)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), left), (RelationId(2), right)]),
        refs(),
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="-0.50000000000000000000" && v.scale()==20)
    );
}

#[test]
fn ordered_integer_avg_emits_scale_only_replacement() {
    use rock_algebra::{Expr, Projection};
    use rock_engine::OrderedAvgEngine;
    let s = Schema::new(vec![f(1, LogicalType::BigInt)]).unwrap();
    let a = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s.clone()),
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(1),
                id: FieldId(2),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(1),
                id: FieldId(3),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let p = Plan::project(
        a,
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let row = |v| Row::new(&s, vec![Value::BigInt(v)]).unwrap();
    let (one, two) = (row(1), row(2));
    let mut e = OrderedAvgEngine::new(&p, limits()).unwrap();
    e.apply(
        Epoch(0),
        RelationId(1),
        &vec![(one.clone(), 9999), (two.clone(), 1)],
    )
    .unwrap();
    let k = 99_999_999;
    let out = e
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(one, 9999 * (k - 1)), (two, k - 1)],
        )
        .unwrap();
    let mut seen = out
        .iter()
        .map(|(r, w)| {
            let [Value::Numeric(v)] = r.values() else {
                panic!()
            };
            (w, v.to_string(), v.scale())
        })
        .collect::<Vec<_>>();
    seen.sort();
    assert_eq!(
        seen,
        vec![
            (-1, "1.00010000000000000000".into(), 20),
            (1, "1.0001000000000000".into(), 16)
        ]
    );
}

#[test]
fn late_output_rejection_and_retry_preserve_both_inputs() {
    let l = Schema::new(vec![f(1, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![f(2, LogicalType::BigInt), f(3, LogicalType::Integer)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(4),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(3),
                id: FieldId(5),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k)]).unwrap();
    let right = |k| Row::new(&r, vec![Value::BigInt(k), Value::Integer(1)]).unwrap();
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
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
    for key in [2, 3] {
        assert_eq!(
            e.apply(Epoch(1), &vec![(left(key), -1)], &vec![]).err(),
            Some(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(right(key), -1)]).err(),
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
        matches!(actual[0].0.values(),[Value::BigInt(4),Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000" && v.scale()==20)
    );
    assert_eq!(actual[0].1, 1);
}

#[test]
fn malformed_source_precedes_matched_predicate_and_unmatched_errors_are_masked() {
    use rock_algebra::Expr;
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![f(3, LogicalType::BigInt), f(4, LogicalType::Integer)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let lit = |v| Expr::Literal {
        value: Value::BigInt(v),
        data_type: LogicalType::BigInt,
    };
    let filter = Plan::filter(
        j,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(2))),
                Box::new(lit(1)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        filter,
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(4),
                id: FieldId(5),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(4),
                id: FieldId(6),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let left = |k, v| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(v)]).unwrap();
    let right = |k| Row::new(&r, vec![Value::BigInt(k), Value::Integer(9)]).unwrap();
    let wrong = Schema::new(vec![f(3, LogicalType::BigInt), f(4, LogicalType::Boolean)]).unwrap();
    let malformed = Row::new(&wrong, vec![Value::BigInt(3), Value::Boolean(true)]).unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let seed = vec![(right(1), 1)];
    assert!(e.apply(Epoch(0), &vec![], &seed).unwrap().is_empty());
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let matched = left(1, i64::MAX);
    assert!(matches!(
        e.apply(Epoch(1), &vec![(matched.clone(), 1)], &vec![(malformed, 1)])
            .err(),
        Some(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(matched.clone(), 1)], &vec![])
            .err(),
        Some(Error::Overflow)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(matched, -1)], &vec![]).err(),
        Some(Error::InvalidMultiplicity)
    );
    let masked = left(2, i64::MAX);
    assert!(
        e.apply(Epoch(1), &vec![(masked.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(right(2), 1)]).err(),
        Some(Error::Overflow)
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(right(2), -1)]).err(),
        Some(Error::InvalidMultiplicity)
    );
    let good = left(2, 4);
    let out = e
        .apply(
            Epoch(2),
            &vec![(masked, -1), (good.clone(), 1)],
            &vec![(right(2), 1)],
        )
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="9.0000000000000000" && v.scale()==16)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(good, 1)]),
            (RelationId(2), vec![(right(1), 1), (right(2), 1)]),
        ]),
        refs(),
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="9.0000000000000000" && v.scale()==16)
    );
}

#[test]
fn calibrated_work_and_byte_exhaustion_preserve_both_inputs() {
    let l = Schema::new(vec![f(1, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![f(2, LogicalType::BigInt), f(3, LogicalType::Integer)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(4),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(3),
                id: FieldId(5),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k)]).unwrap();
    let right = |k| Row::new(&r, vec![Value::BigInt(k), Value::Integer(1)]).unwrap();
    let seed_l = vec![(left(1), 1)];
    let seed_r = vec![(right(1), 1)];
    let many_l = (2..12).map(|k| (left(k), 1)).collect::<Vec<_>>();
    let many_r = (2..12).map(|k| (right(k), 1)).collect::<Vec<_>>();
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
            e.apply(Epoch(0), &seed_l, &seed_r).is_ok()
                && e.apply(Epoch(1), &many_l, &many_r).is_ok()
        };
        let (mut low, mut high) = (0, if work { 2_000_000_000 } else { 200_000_000 });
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
        };
        let mut e = JoinAvgEngine::new(&p, lim).unwrap();
        let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
        for x in [&mut e, &mut clean] {
            x.apply(Epoch(0), &seed_l, &seed_r).unwrap();
        }
        let before = e
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(
            e.apply(Epoch(1), &many_l, &many_r).err(),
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
        assert_eq!(actual[0].1, -1);
        assert!(
            matches!(actual[0].0.values(),[Value::BigInt(1),Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000" && v.scale()==20)
        );
        eprintln!(
            "{} fail={low}, success={high}; stage not determined",
            if work { "work" } else { "bytes" }
        );
    }
}

#[test]
fn direct_mixed_integer_min_max_cancellation_and_retry() {
    use rock_engine::OrderedAvgEngine;
    let schema = Schema::new(vec![f(1, LogicalType::BigInt)]).unwrap();
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(2),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(1),
                id: FieldId(3),
                name: "avg".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(1),
                id: FieldId(4),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let row = |value| Row::new(&schema, vec![value]).unwrap();
    let min = row(Value::BigInt(i64::MIN));
    let max = row(Value::BigInt(i64::MAX));
    let null = row(Value::Null);
    let expected = |r: &[Value], count| {
        matches!(r,
        [Value::BigInt(n),Value::Numeric(avg),Value::Numeric(sum)]
        if *n == count && avg.to_string() == "-0.50000000000000000000"
            && avg.scale() == 20 && sum.to_string() == "-1" && sum.scale() == 0)
    };
    let mut e = OrderedAvgEngine::new(&plan, limits()).unwrap();
    assert!(matches!(e.output().iter().collect::<Vec<_>>().as_slice(),
        [(r, 1)] if matches!(r.values(), [Value::BigInt(0),Value::Null,Value::Null])));
    let first = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(min.clone(), 1), (max.clone(), 1)],
        )
        .unwrap();
    assert_eq!(first.len(), 2);
    assert!(first.iter().any(
        |(r, w)| w == -1 && matches!(r.values(), [Value::BigInt(0), Value::Null, Value::Null])
    ));
    assert!(first.iter().any(|(r, w)| w == 1 && expected(r.values(), 2)));
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(min.clone(), i64::MAX - 1)])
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
        e.apply(Epoch(1), RelationId(1), &vec![(min.clone(), -2)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    let next = e
        .apply(Epoch(1), RelationId(1), &vec![(null.clone(), 1)])
        .unwrap();
    assert_eq!(next.len(), 2);
    assert!(next.iter().any(|(r, w)| w == -1 && expected(r.values(), 2)));
    assert!(next.iter().any(|(r, w)| w == 1 && expected(r.values(), 3)));
    let reference = evaluate_avg_representations(
        &plan,
        &Sources::from([(
            RelationId(1),
            vec![(min.clone(), 1), (max.clone(), 1), (null.clone(), 1)],
        )]),
        refs(),
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    assert!(matches!(reference.first_key_value(), Some((r,1)) if expected(r.values(),3)));
    let drained = e
        .apply(
            Epoch(2),
            RelationId(1),
            &vec![(min, -1), (max, -1), (null, -1)],
        )
        .unwrap();
    assert_eq!(drained.len(), 2);
    assert!(
        drained
            .iter()
            .any(|(r, w)| w == -1 && expected(r.values(), 3))
    );
    assert!(
        drained
            .iter()
            .any(|(r, w)| w == 1
                && matches!(r.values(), [Value::BigInt(0), Value::Null, Value::Null]))
    );
}
