use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use std::collections::BTreeMap;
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
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn narrow_sum_only_retains_null_zero_and_boundaries() {
    let s = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::Integer)]).unwrap();
    let row = |g, v| Row::new(&s, vec![Value::BigInt(g), v]).unwrap();
    let a = row(1, Value::Integer(1));
    let b = row(1, Value::Integer(-1));
    let null = row(2, Value::Null);
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s.clone()),
        vec![FieldId(1)],
        vec![AggregateSlot::SumInteger {
            field: FieldId(2),
            id: FieldId(3),
            name: "sum".into(),
        }],
    )
    .unwrap();
    let out = |g, v| Row::new(p.schema(), vec![Value::BigInt(g), v]).unwrap();
    let zero = out(1, Value::BigInt(0));
    let only_null = out(2, Value::Null);
    let batch = vec![(a.clone(), 1), (b.clone(), 1), (null.clone(), 1)];
    let mut e = CountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let delta = e.apply(Epoch(0), RelationId(1), &batch).unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(zero.clone(), 1)));
    assert!(delta.contains(&(only_null.clone(), 1)));
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), batch)]), refs()).unwrap(),
        BTreeMap::from([(zero.clone(), 1), (only_null.clone(), 1)])
    );
    let before = e.output().to_vec();
    let extra = row(1, Value::Integer(2));
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), i64::MAX - 1), (extra, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    let delta = e
        .apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, -1), (null, -1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(zero, -1)));
    assert!(delta.contains(&(only_null, -1)));
    let low = row(3, Value::Integer(i32::MIN));
    let boundary = 4_294_967_296i64;
    let expected = out(3, Value::BigInt(i64::MIN));
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(low.clone(), boundary)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(low.clone(), boundary)])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(3), RelationId(1), &vec![(low.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(
        e.apply(Epoch(3), RelationId(1), &vec![(low, -boundary)])
            .unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn mixed_avg_and_repeated_integer_sums_preserve_output_types() {
    use rock_algebra::evaluate_avg_representations;
    use rock_core::decimal::{Decimal, DecimalType};
    use rock_engine::OrderedAvgEngine;
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Decimal(d)),
        f(3, LogicalType::SmallInt),
    ])
    .unwrap();
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s.clone()),
        vec![],
        vec![
            AggregateSlot::SumInteger {
                field: FieldId(1),
                id: FieldId(4),
                name: "big".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(2),
                id: FieldId(5),
                name: "avg".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(3),
                id: FieldId(6),
                name: "small".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(1),
                id: FieldId(7),
                name: "again".into(),
            },
        ],
    )
    .unwrap();
    let row = Row::new(
        &s,
        vec![
            Value::BigInt(i64::MIN),
            Value::Decimal(Decimal::new(d, 250).unwrap()),
            Value::SmallInt(i16::MIN),
        ],
    )
    .unwrap();
    let mut e = OrderedAvgEngine::new(&p, limits()).unwrap();
    let delta = e
        .apply(Epoch(0), RelationId(1), &vec![(row.clone(), 2)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    let (r, w) = delta.iter().find(|(_, w)| *w == 1).unwrap();
    assert_eq!(w, 1);
    let [
        Value::Numeric(a),
        Value::Numeric(avg),
        Value::BigInt(small),
        Value::Numeric(b),
    ] = r.values()
    else {
        panic!()
    };
    assert_eq!((*small, a.scale(), b.scale()), (-65536, 0, 0));
    assert_eq!(a.to_string(), "-18446744073709551616");
    assert_eq!(b.to_string(), a.to_string());
    assert_eq!(avg.to_string(), "2.5000000000000000");
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(row, 2)])]),
        refs(),
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    let (rr, w) = reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    let [
        Value::Numeric(a),
        Value::Numeric(avg),
        Value::BigInt(small),
        Value::Numeric(b),
    ] = rr.values()
    else {
        panic!()
    };
    assert_eq!((*small, a.scale(), b.scale()), (-65536, 0, 0));
    assert_eq!(a.to_string(), "-18446744073709551616");
    assert_eq!(b.to_string(), a.to_string());
    assert_eq!(avg.to_string(), "2.5000000000000000");
}

#[test]
fn integer_slot_budget_rejections_preserve_state_and_retry() {
    let s = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::Integer)]).unwrap();
    let row = |n| Row::new(&s, vec![Value::BigInt(n), Value::Integer(1)]).unwrap();
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s.clone()),
        vec![FieldId(1)],
        vec![AggregateSlot::SumInteger {
            field: FieldId(2),
            id: FieldId(3),
            name: "sum".into(),
        }],
    )
    .unwrap();
    let seed = row(0);
    let batch = (1..=8).map(|n| (row(n), 1)).collect::<Vec<_>>();
    for bytes in [false, true] {
        let fits = |n| {
            let mut l = limits();
            if bytes {
                l.bytes = n
            } else {
                l.work = n
            };
            CountEngine::new(&p, l).is_ok_and(|mut e| {
                e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
                    .is_ok()
                    && e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                        .is_ok()
            })
        };
        let (mut lo, mut hi) = (0, if bytes { limits().bytes } else { limits().work });
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut lim = limits();
        if bytes {
            lim.bytes = lo
        } else {
            lim.work = lo
        };
        let mut e = CountEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &batch),
            Err(if bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(batch[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let retry = e
            .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
            .unwrap()
            .to_vec();
        let mut clean = CountEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        assert_eq!(
            retry,
            clean
                .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                .unwrap()
        );
        assert_eq!(retry.len(), 1);
    }
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = CountEngine::new(&p, lim).unwrap();
    e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
        .unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(seed.clone(), 1), (batch[0].0.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(batch[0].0.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let retry = e
        .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
        .unwrap()
        .to_vec();
    let mut clean = CountEngine::new(&p, lim).unwrap();
    clean
        .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
        .unwrap();
    assert_eq!(
        retry,
        clean
            .apply(Epoch(1), RelationId(1), &vec![(seed, -1)])
            .unwrap()
    );
}

#[test]
fn smallint_sum_only_cancels_and_rejects_overflow() {
    let s = Schema::new(vec![f(1, LogicalType::SmallInt)]).unwrap();
    let row = |v| Row::new(&s, vec![Value::SmallInt(v)]).unwrap();
    let pos = row(i16::MAX);
    let neg = row(-i16::MAX);
    let extra = row(2);
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s),
        vec![],
        vec![AggregateSlot::SumInteger {
            field: FieldId(1),
            id: FieldId(2),
            name: "sum".into(),
        }],
    )
    .unwrap();
    let zero = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
    let null = Row::new(p.schema(), vec![Value::Null]).unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let initial = vec![(pos.clone(), i64::MAX), (neg.clone(), i64::MAX)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        &[(null.clone(), -1), (zero.clone(), 1)]
    );
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), initial)]), refs()).unwrap(),
        BTreeMap::from([(zero.clone(), 1)])
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(neg.clone(), -i64::MAX), (extra.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(extra, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(pos, -i64::MAX), (neg, -i64::MAX)]
        )
        .unwrap(),
        &[(zero, -1), (null, 1)]
    );
}

#[test]
fn integer_sum_slot_rejects_wrong_types_and_join_roles() {
    use rock_algebra::PlanError;
    use rock_core::decimal::DecimalType;
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let source = || Plan::source(RelationId(1), s.clone());
    assert!(matches!(
        Plan::ordered_aggregates(
            source(),
            vec![],
            vec![AggregateSlot::SumInteger {
                field: FieldId(2),
                id: FieldId(3),
                name: "bad".into()
            }]
        ),
        Err(PlanError::WrongExpressionType)
    ));
    let r = Schema::new(vec![f(4, LogicalType::BigInt)]).unwrap();
    let join = Plan::inner_join(
        source(),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    assert!(matches!(
        Plan::ordered_aggregates(
            join,
            vec![],
            vec![AggregateSlot::SumInteger {
                field: FieldId(4),
                id: FieldId(5),
                name: "fenced".into()
            }]
        ),
        Err(PlanError::WrongExpressionType)
    ));
}

#[test]
fn count_star_compact_integer_slots_validate_before_narrowing() {
    let s = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::SmallInt),
        f(3, LogicalType::Integer),
        f(4, LogicalType::BigInt),
    ])
    .unwrap();
    let row = |id| {
        Row::new(
            &s,
            vec![
                Value::BigInt(id),
                Value::SmallInt(1),
                Value::Integer(1),
                Value::BigInt(1),
            ],
        )
        .unwrap()
    };
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s.clone()),
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(5),
                name: "n".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(2),
                id: FieldId(6),
                name: "s".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(3),
                id: FieldId(7),
                name: "i".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(4),
                id: FieldId(8),
                name: "b".into(),
            },
        ],
    )
    .unwrap();
    let a = row(1);
    let b = row(2);
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let out = e
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), i64::MAX)])
        .unwrap();
    assert_eq!(out.len(), 2);
    let (r, w) = out.iter().find(|(_, w)| *w == 1).unwrap();
    assert_eq!(*w, 1);
    assert!(
        matches!(r.values(),[Value::BigInt(n),Value::BigInt(s),Value::BigInt(i),Value::Numeric(b)] if *n==i64::MAX && *s==i64::MAX && *i==i64::MAX && b.scale()==0 && b.to_string()==i64::MAX.to_string())
    );
    let expected = r.clone();
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a.clone(), i64::MAX)])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(expected, 1)])
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let out = e
        .apply(Epoch(1), RelationId(1), &vec![(a, -i64::MAX)])
        .unwrap();
    assert_eq!(out.len(), 2);
    assert!(out.iter().any(|(r, w)| *w == 1
        && matches!(
            r.values(),
            [Value::BigInt(0), Value::Null, Value::Null, Value::Null]
        )));
}
