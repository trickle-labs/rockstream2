use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, t: LogicalType) -> Field {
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
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn fourth_count_star_checks_complete_group_and_retries() {
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id| {
        Row::new(
            &s,
            vec![Value::BigInt(id), Value::Null, Value::Null, Value::Null],
        )
        .unwrap()
    };
    let a = row(1);
    let b = row(2);
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s),
        vec![],
        vec![
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "y".into(),
            },
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "z".into(),
            },
            AggregateSlot::CountStar {
                id: FieldId(8),
                name: "all".into(),
            },
        ],
    )
    .unwrap();
    let out = |n| {
        Row::new(
            p.schema(),
            vec![Value::Null, Value::BigInt(0), Value::Null, Value::BigInt(n)],
        )
        .unwrap()
    };
    let mut e = CountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &vec![(out(0), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), i64::MAX), (b.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), &vec![(out(0), 1)]);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(b.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), i64::MAX)])
            .unwrap(),
        &vec![(out(0), -1), (out(i64::MAX), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a.clone(), i64::MAX)])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out(i64::MAX), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -i64::MAX)])
            .unwrap(),
        &vec![(out(i64::MAX), -1), (out(0), 1)]
    );
}
#[test]
fn fourth_sum_slot_preserves_wide_join_support_and_reference() {
    let d = DecimalType::new(38, 2).unwrap();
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
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id), Value::Null]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(
                Decimal::new(d, 99_999_999_999_999_999_999_999_999_999_999_999_999).unwrap(),
            ),
            Value::Decimal(Decimal::new(d, 1).unwrap()),
        ],
    )
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(7),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(8),
                name: "y".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(6),
                id: FieldId(9),
                name: "z".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(10),
                name: "y2".into(),
            },
        ],
    )
    .unwrap();
    let wide = ScaledNumeric::try_from_limbs(
        &[
            139990008, 824737726, 123073220, 435266158, 998519, 526227386, 692677917, 473384187,
            68056,
        ],
        false,
        2,
    )
    .unwrap();
    assert!(wide.wide_coefficient().is_some());
    let small =
        NumericInteger::from(i64::MAX) * NumericInteger::from(i64::MAX) * NumericInteger::from(8);
    let out = Row::new(
        p.schema(),
        vec![
            Value::BigInt(0),
            Value::Numeric(wide.clone()),
            Value::Numeric(ScaledNumeric::new(small, 2).unwrap()),
            Value::Numeric(wide.clone()),
        ],
    )
    .unwrap();
    let empty = Row::new(
        p.schema(),
        vec![Value::BigInt(0), Value::Null, Value::Null, Value::Null],
    )
    .unwrap();
    let initial = (0..8).map(|i| (left(i), i64::MAX)).collect::<Vec<_>>();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &initial, &vec![(right.clone(), i64::MAX)])
            .unwrap(),
        &vec![(empty.clone(), -1), (out.clone(), 1)]
    );
    let [
        Value::BigInt(0),
        Value::Numeric(first),
        Value::Numeric(_),
        Value::Numeric(last),
    ] = e
        .output()
        .iter()
        .find(|(_, weight)| *weight == 1)
        .unwrap()
        .0
        .values()
    else {
        panic!("expected both wide SUM slots");
    };
    for actual in [first, last] {
        assert_eq!(actual.scale(), 2);
        assert_eq!(actual.display_scale(), 2);
        assert_eq!(actual.wide_coefficient(), wide.wide_coefficient());
        assert_eq!(actual.to_string(), wide.to_string());
    }
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), initial),
                (RelationId(2), vec![(right.clone(), i64::MAX)])
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out.clone(), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(left(0), -i64::MAX), (left(0), -1)],
            &vec![]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let drain = (0..8).map(|i| (left(i), -i64::MAX)).collect();
    assert_eq!(
        e.apply(Epoch(1), &drain, &vec![(right, -i64::MAX)])
            .unwrap(),
        &vec![(out, -1), (empty, 1)]
    );
}

#[test]
fn overflow_slot_projection_collisions_and_retry() {
    use rock_algebra::{Expr, Projection};
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |g| {
        Row::new(
            &s,
            vec![
                Value::BigInt(g),
                Value::BigInt(7),
                Value::Decimal(Decimal::new(d, 250).unwrap()),
                Value::Decimal(Decimal::new(d, 300).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1);
    let b = row(2);
    let agg = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s),
        vec![FieldId(1)],
        vec![
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(5),
                name: "z".into(),
            },
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(7),
                name: "y".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(8),
                name: "z2".into(),
            },
        ],
    )
    .unwrap();
    let p = Plan::project(
        agg,
        (5..=8)
            .map(|id| Projection {
                id: FieldId(id + 10),
                name: format!("p{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    let n = |v| Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap());
    let out = Row::new(p.schema(), vec![n(300), Value::BigInt(1), n(250), n(300)]).unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let input = vec![(a.clone(), 1), (b.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &input).unwrap(),
        &vec![(out.clone(), 2)]
    );
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), input)]), refs()).unwrap(),
        BTreeMap::from([(out.clone(), 2)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]).unwrap(),
        &vec![(out.clone(), -1)]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(b, -1)]).unwrap(),
        &vec![(out, -1)]
    );
}

#[test]
fn nonempty_overflow_backing_survives_budget_rejection_and_retry() {
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |g| {
        Row::new(
            &s,
            vec![
                Value::BigInt(g),
                Value::BigInt(g),
                Value::Decimal(Decimal::new(d, 250).unwrap()),
                Value::Decimal(Decimal::new(d, 300).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1);
    for compact in [false, true] {
        let mut slots = vec![
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "y".into(),
            },
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "z".into(),
            },
        ];
        if compact {
            slots[0] = AggregateSlot::CountStar {
                id: FieldId(5),
                name: "all".into(),
            };
        }
        slots.push(AggregateSlot::SumDecimal {
            field: FieldId(3),
            id: FieldId(8),
            name: "y2".into(),
        });
        let p = Plan::ordered_aggregates(
            Plan::source(RelationId(1), s.clone()),
            vec![FieldId(1)],
            slots,
        )
        .unwrap();
        for byte_mode in [false, true] {
            let fits = |n| {
                let mut l = limits();
                if byte_mode {
                    l.bytes = n
                } else {
                    l.work = n
                };
                CountEngine::new(&p, l).is_ok_and(|mut e| {
                    e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                        .is_ok()
                        && e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
                            .is_ok()
                })
            };
            let (mut lo, mut hi) = (
                0,
                if byte_mode {
                    limits().bytes
                } else {
                    limits().work
                },
            );
            assert!(fits(hi));
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if fits(mid) { hi = mid } else { lo = mid + 1 }
            }
            let mut l = limits();
            if byte_mode {
                l.bytes = lo
            } else {
                l.work = lo
            };
            let mut e = CountEngine::new(&p, l).unwrap();
            let prior = e
                .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .unwrap()
                .to_vec();
            let batch = (2..12).map(|id| (row(id), 1)).collect::<Vec<_>>();
            assert_eq!(
                e.apply(Epoch(1), RelationId(1), &batch),
                Err(if byte_mode {
                    Error::ByteLimit
                } else {
                    Error::WorkLimit
                })
            );
            assert_eq!(e.output(), prior);
            assert_eq!(
                e.apply(Epoch(1), RelationId(1), &vec![(row(2), -1)]),
                Err(Error::InvalidMultiplicity)
            );
            let mut clean = CountEngine::new(&p, l).unwrap();
            clean
                .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .unwrap();
            let expected = clean
                .apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
                .unwrap()
                .to_vec();
            assert_eq!(
                e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
                    .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn sixty_four_mixed_slots_share_complete_epochs() {
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let a = Row::new(
        &s,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 250).unwrap()),
            Value::Null,
        ],
    )
    .unwrap();
    let b = Row::new(
        &s,
        vec![
            Value::Null,
            Value::Decimal(Decimal::new(d, -100).unwrap()),
            Value::Decimal(Decimal::new(d, 300).unwrap()),
        ],
    )
    .unwrap();
    // Repeated, reordered arguments exercise every overflow entry, not a fixed pair.
    let slots = (0..64)
        .map(|i| {
            let id = FieldId(i + 10);
            let name = format!("slot{i}");
            match i % 4 {
                0 => AggregateSlot::SumDecimal {
                    field: FieldId(3),
                    id,
                    name,
                },
                1 => AggregateSlot::CountStar { id, name },
                2 => AggregateSlot::SumDecimal {
                    field: FieldId(2),
                    id,
                    name,
                },
                _ => AggregateSlot::Count {
                    field: FieldId(1),
                    id,
                    name,
                },
            }
        })
        .collect();
    let p = Plan::ordered_aggregates(Plan::source(RelationId(1), s), vec![], slots).unwrap();
    let raw = |count, xcount, y: Option<i64>, z: Option<i64>| {
        Row::new(
            p.schema(),
            (0..64)
                .map(|i| match i % 4 {
                    0 => z
                        .map(|n| {
                            Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap())
                        })
                        .unwrap_or(Value::Null),
                    1 => Value::BigInt(count),
                    2 => y
                        .map(|n| {
                            Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap())
                        })
                        .unwrap_or(Value::Null),
                    _ => Value::BigInt(xcount),
                })
                .collect(),
        )
        .unwrap()
    };
    let empty = raw(0, 0, None, None);
    let first = raw(3, 2, Some(400), Some(300));
    let second = raw(1, 1, Some(250), None);
    let mut e = CountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(empty.clone(), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 2), (b.clone(), 1)]
        )
        .unwrap(),
        &[(empty.clone(), -1), (first.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a.clone(), 2), (b.clone(), 1)])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(first.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1), (b, -1)])
            .unwrap(),
        &[(first, -1), (second.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a.clone(), 1)])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(second.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(a, -1)]).unwrap(),
        &[(second, -1), (empty.clone(), 1)]
    );
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), vec![])]), refs()).unwrap(),
        BTreeMap::from([(empty, 1)])
    );
}

#[test]
fn descriptor_limit_admits_4096_and_rejects_4097() {
    use rock_algebra::PlanError;
    let schema = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
    let source = || Plan::source(RelationId(1), schema.clone());
    let slots = |n| {
        (0..n)
            .map(|i| AggregateSlot::Count {
                field: FieldId(1),
                id: FieldId(i + 2),
                name: format!("c{i}"),
            })
            .collect()
    };
    assert_eq!(
        Plan::ordered_aggregates(source(), vec![], slots(4096))
            .unwrap()
            .schema()
            .fields()
            .len(),
        4096
    );
    assert!(matches!(
        Plan::ordered_aggregates(source(), vec![], slots(4097)),
        Err(PlanError::ResourceLimit)
    ));
}

#[test]
fn full_descriptor_ceiling_executes_and_drains() {
    let schema = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
    let input = Row::new(&schema, vec![Value::BigInt(7)]).unwrap();
    let slots = (0..4096)
        .map(|i| AggregateSlot::Count {
            field: FieldId(1),
            id: FieldId(i + 2),
            name: format!("c{i}"),
        })
        .collect();
    let plan =
        Plan::ordered_aggregates(Plan::source(RelationId(1), schema), vec![], slots).unwrap();
    let raw = |n| Row::new(plan.schema(), vec![Value::BigInt(n); 4096]).unwrap();
    let empty = raw(0);
    let one = raw(1);
    // Existing limits explicitly bound all 4096 slot backing, result rows and work.
    let mut engine = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(engine.output(), &[(empty.clone(), 1)]);
    assert_eq!(
        evaluate(&plan, &Sources::from([(RelationId(1), vec![])]), refs()).unwrap(),
        BTreeMap::from([(empty.clone(), 1)])
    );
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)])
            .unwrap(),
        &[(empty.clone(), -1), (one.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(input.clone(), 1)])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(one.clone(), 1)])
    );
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(input, -1)])
            .unwrap(),
        &[(one, -1), (empty, 1)]
    );
}
