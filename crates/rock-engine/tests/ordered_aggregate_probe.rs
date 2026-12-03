use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Error, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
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
fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (r, w) in delta {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
#[test]
fn ordered_three_arguments_raw_cuts_and_retry() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |g, id, x: Option<i64>, y: Option<i128>, z: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::BigInt(id),
                x.map_or(Value::Null, Value::BigInt),
                y.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                z.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let (a, b, c, dr, e, f) = (
        row(10, 1, Some(7), None, Some(100)),
        row(10, 2, None, Some(250), None),
        row(10, 3, Some(9), Some(-250), Some(300)),
        row(20, 4, None, None, Some(400)),
        row(30, 5, Some(0), None, None),
        row(10, 6, None, Some(500), Some(-100)),
    );
    for grouped in [false, true] {
        let plan = Plan::ordered_aggregates(
            Plan::source(RelationId(1), schema.clone()),
            if grouped { vec![FieldId(1)] } else { vec![] },
            vec![
                AggregateSlot::Count {
                    field: FieldId(3),
                    id: FieldId(6),
                    name: "count".into(),
                },
                AggregateSlot::SumDecimal {
                    field: FieldId(4),
                    id: FieldId(7),
                    name: "sum_y".into(),
                },
                AggregateSlot::SumDecimal {
                    field: FieldId(5),
                    id: FieldId(8),
                    name: "sum_z".into(),
                },
            ],
        )
        .unwrap();
        let out = |g: Option<i64>, count: i64, y: Option<i128>, z: Option<i128>| {
            let mut v = Vec::new();
            if let Some(g) = g {
                v.push(Value::BigInt(g));
            }
            v.push(Value::BigInt(count));
            for v0 in [y, z] {
                v.push(v0.map_or(Value::Null, |n| {
                    Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap())
                }));
            }
            Row::new(plan.schema(), v).unwrap()
        };
        let mut engine = CountEngine::new(&plan, limits()).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, engine.output());
        assert_eq!(
            bag,
            if grouped {
                BTreeMap::new()
            } else {
                BTreeMap::from([(out(None, 0, None, None), 1)])
            }
        );
        let mut source_bag = BTreeMap::new();
        let cuts = vec![
            vec![
                (a.clone(), 2),
                (b.clone(), 1),
                (c.clone(), 1),
                (dr.clone(), 1),
                (e.clone(), 1),
            ],
            vec![(a.clone(), -1), (b.clone(), -1), (f.clone(), 1)],
            vec![(c.clone(), -1), (f.clone(), -1)],
            vec![(a.clone(), -1), (dr.clone(), -1), (e.clone(), -1)],
        ];
        for (epoch, batch) in cuts.into_iter().enumerate() {
            if epoch == 1 {
                assert_eq!(
                    engine.apply(
                        Epoch(1),
                        RelationId(1),
                        &vec![(dr.clone(), -2), (f.clone(), 1)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
            }
            add(
                &mut bag,
                engine
                    .apply(Epoch(epoch as u64), RelationId(1), &batch)
                    .unwrap(),
            );
            let exp = if grouped {
                match epoch {
                    0 => vec![
                        (10, 3, Some(0), Some(500)),
                        (20, 0, None, Some(400)),
                        (30, 1, None, None),
                    ],
                    1 => vec![
                        (10, 2, Some(250), Some(300)),
                        (20, 0, None, Some(400)),
                        (30, 1, None, None),
                    ],
                    2 => vec![
                        (10, 1, None, Some(100)),
                        (20, 0, None, Some(400)),
                        (30, 1, None, None),
                    ],
                    _ => vec![],
                }
                .into_iter()
                .map(|(g, c, y, z)| (out(Some(g), c, y, z), 1))
                .collect()
            } else {
                let (c, y, z) = match epoch {
                    0 => (4, Some(0), Some(900)),
                    1 => (3, Some(250), Some(700)),
                    2 => (2, None, Some(500)),
                    _ => (0, None, None),
                };
                BTreeMap::from([(out(None, c, y, z), 1)])
            };
            add(&mut source_bag, &batch);
            let sources = Sources::from([(
                RelationId(1),
                source_bag.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            )]);
            let reference = evaluate(
                &plan,
                &sources,
                ReferenceLimits {
                    work: 1_000_000_000,
                    rows: 128,
                    bytes: 100_000_000,
                },
            )
            .unwrap();
            assert_eq!(bag, exp, "grouped={grouped} epoch={epoch}");
            assert_eq!(reference, exp, "reference grouped={grouped} epoch={epoch}");
        }
    }
}

#[test]
fn variable_pair_reordered_duplicate_and_wide_null_support() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id, x: Option<i64>, y: Option<i128>, z: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                x.map_or(Value::Null, Value::BigInt),
                y.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                z.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let c = || AggregateSlot::Count {
        field: FieldId(2),
        id: FieldId(5),
        name: "c".into(),
    };
    let sy = || AggregateSlot::SumDecimal {
        field: FieldId(3),
        id: FieldId(6),
        name: "y".into(),
    };
    let sz = |id| AggregateSlot::SumDecimal {
        field: FieldId(4),
        id: FieldId(id),
        name: format!("z{id}"),
    };
    for (slots, expected) in [
        (
            vec![c(), sy()],
            vec![
                Value::BigInt(2),
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(250), 2).unwrap()),
            ],
        ),
        (
            vec![sz(7), c(), sz(8)],
            vec![
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(500), 2).unwrap()),
                Value::BigInt(2),
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(500), 2).unwrap()),
            ],
        ),
    ] {
        let plan =
            Plan::ordered_aggregates(Plan::source(RelationId(1), schema.clone()), vec![], slots)
                .unwrap();
        let expected = Row::new(plan.schema(), expected).unwrap();
        let mut e = CountEngine::new(&plan, limits()).unwrap();
        let a = row(1, Some(7), None, Some(100));
        let b = row(2, None, Some(250), Some(300));
        let delta = e
            .apply(Epoch(0), RelationId(1), &vec![(a, 2), (b, 1)])
            .unwrap();
        assert_eq!(delta.len(), 2);
        assert_eq!(delta[1], (expected, 1));
    }
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        vec![c(), sy(), sz(7)],
    )
    .unwrap();
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    let a = row(1, None, None, None);
    let b = row(2, None, None, None);
    assert!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), i64::MAX), (b.clone(), 1)]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -i64::MAX), (b, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn grouped_presence_above_i64_keeps_null_slots_and_drains() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(99),
                Value::BigInt(id),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        )
        .unwrap()
    };
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "y".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(8),
                name: "z".into(),
            },
        ],
    )
    .unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(99),
            Value::BigInt(0),
            Value::Null,
            Value::Null,
        ],
    )
    .unwrap();
    let a = row(1);
    let b = row(2);
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    let input = vec![(a.clone(), i64::MAX), (b.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &input).unwrap(),
        &vec![(expected.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -i64::MAX), (b, -1)])
            .unwrap(),
        &vec![(expected, -1)]
    );
}

#[test]
fn decimal_sum_slot_preserves_declared_representation_and_display() {
    use rock_engine::SumEngine;
    for scale in [-1000, -1, 2, 1000] {
        let ty = DecimalType::new(1, scale).unwrap();
        let schema = Schema::new(vec![field(1, LogicalType::Decimal(ty))]).unwrap();
        let input = Row::new(&schema, vec![Value::Decimal(Decimal::new(ty, 1).unwrap())]).unwrap();
        let plan = Plan::ordered_aggregates(
            Plan::source(RelationId(1), schema.clone()),
            vec![],
            vec![
                AggregateSlot::Count {
                    field: FieldId(1),
                    id: FieldId(2),
                    name: "c".into(),
                },
                AggregateSlot::SumDecimal {
                    field: FieldId(1),
                    id: FieldId(3),
                    name: "sum".into(),
                },
            ],
        )
        .unwrap();
        let direct = Plan::sum_decimal(
            Plan::source(RelationId(1), schema.clone()),
            vec![],
            FieldId(1),
            FieldId(4),
            "sum".into(),
        )
        .unwrap();
        let mut e = CountEngine::new(&plan, limits()).unwrap();
        let mut single = SumEngine::new(&direct, limits()).unwrap();
        let changes = vec![(input.clone(), 1)];
        let out = e.apply(Epoch(0), RelationId(1), &changes).unwrap();
        let [Value::BigInt(1), Value::Numeric(actual)] =
            out.iter().find(|(_, w)| *w == 1).unwrap().0.values()
        else {
            panic!("expected count and numeric sum")
        };
        assert_eq!(actual.scale(), scale);
        assert_eq!(actual.display_scale(), scale.max(0) as u16);
        assert_eq!(actual.try_coefficient(), Some(NumericInteger::from(1)));
        let raw = if scale < 0 {
            format!("1{}", "0".repeat((-scale) as usize))
        } else if scale == 0 {
            "1".to_string()
        } else {
            format!("0.{}1", "0".repeat(scale as usize - 1))
        };
        assert_eq!(actual.to_string(), raw);
        let simple = single.apply(Epoch(0), RelationId(1), &changes).unwrap();
        let [Value::Numeric(simple)] = simple.iter().find(|(_, w)| *w == 1).unwrap().0.values()
        else {
            panic!("expected single numeric sum")
        };
        assert_eq!(actual.scale(), simple.scale());
        assert_eq!(actual.to_string(), simple.to_string());
        let ref_rows = evaluate(
            &plan,
            &Sources::from([(RelationId(1), changes)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000,
            },
        )
        .unwrap();
        let [Value::BigInt(1), Value::Numeric(reference)] =
            ref_rows.keys().next().unwrap().values()
        else {
            panic!("expected reference numeric sum")
        };
        assert_eq!(reference.scale(), scale);
        assert_eq!(reference.display_scale(), scale.max(0) as u16);
        assert_eq!(reference.to_string(), raw);
    }
}

#[test]
fn ordered_slots_seeded_limits_reject_atomically_and_retry() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                Value::BigInt(id),
                Value::Decimal(Decimal::new(d, i128::from(id)).unwrap()),
            ],
        )
        .unwrap()
    };
    let seed = row(1);
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(4),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    for byte_mode in [false, true] {
        let fits = |n| {
            let mut l = limits();
            if byte_mode {
                l.bytes = n;
            } else {
                l.work = n;
            }
            CountEngine::new(&plan, l).is_ok_and(|mut e| {
                e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
                    .is_ok()
                    && e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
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
            l.bytes = lo;
        } else {
            l.work = lo;
        }
        let mut e = CountEngine::new(&plan, l).unwrap();
        let first = e
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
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
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), first);
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(row(2), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let mut clean = CountEngine::new(&plan, l).unwrap();
        clean
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        let expected = clean
            .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
            .unwrap()
            .to_vec();
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                .unwrap(),
            expected
        );
    }
    for expected_error in [Error::StateLimit, Error::OutputLimit] {
        let mut l = limits();
        if expected_error == Error::StateLimit {
            l.state_rows = 2;
        } else {
            l.output_rows = 1;
        }
        let mut e = CountEngine::new(&plan, l).unwrap();
        let first = e
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap()
            .to_vec();
        let changes = if expected_error == Error::StateLimit {
            vec![(row(2), 1)]
        } else {
            vec![(seed.clone(), -1), (row(2), 1)]
        };
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &changes),
            Err(expected_error)
        );
        assert_eq!(e.output(), first);
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(row(2), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let mut clean = CountEngine::new(&plan, l).unwrap();
        clean
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        let expected = clean
            .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
            .unwrap()
            .to_vec();
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                .unwrap(),
            expected
        );
    }
}

#[test]
fn three_slots_output_rejection_rolls_back_each_argument() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id, x: Option<i64>, y, z| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(10),
                Value::BigInt(id),
                x.map_or(Value::Null, Value::BigInt),
                Value::Decimal(Decimal::new(d, y).unwrap()),
                Value::Decimal(Decimal::new(d, z).unwrap()),
            ],
        )
        .unwrap()
    };
    let seed = row(1, Some(7), 250, 500);
    let replacement = row(2, None, 100, 300);
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "y".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(8),
                name: "z".into(),
            },
        ],
    )
    .unwrap();
    let numeric = |n| Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap());
    let old = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(10),
            Value::BigInt(1),
            numeric(250),
            numeric(500),
        ],
    )
    .unwrap();
    let new = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(10),
            Value::BigInt(0),
            numeric(100),
            numeric(300),
        ],
    )
    .unwrap();
    let mut unrestricted = CountEngine::new(&plan, limits()).unwrap();
    unrestricted
        .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
        .unwrap();
    let all_slots = unrestricted
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(seed.clone(), -1), (replacement.clone(), 1)],
        )
        .unwrap();
    assert_eq!(all_slots, &vec![(old.clone(), -1), (new, 1)]);
    let mut l = limits();
    l.output_rows = 1;
    let mut e = CountEngine::new(&plan, l).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap(),
        &vec![(old.clone(), 1)]
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(seed.clone(), -1), (replacement.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.output(), &vec![(old.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(replacement, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let mut clean = CountEngine::new(&plan, l).unwrap();
    clean
        .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
        .unwrap();
    let expected = clean
        .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
        .unwrap()
        .to_vec();
    assert_eq!(expected, vec![(old, -1)]);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(seed, -1)]).unwrap(),
        expected
    );
}

#[test]
fn ordered_descriptor_bounds_and_field_fences() {
    use rock_algebra::PlanError;
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let source = || Plan::source(RelationId(1), schema.clone());
    let count = |field, id| AggregateSlot::Count {
        field: FieldId(field),
        id: FieldId(id),
        name: format!("c{id}"),
    };
    let sum = |field, id| AggregateSlot::SumDecimal {
        field: FieldId(field),
        id: FieldId(id),
        name: format!("s{id}"),
    };
    assert_eq!(
        Plan::ordered_aggregates(source(), vec![], vec![]),
        Err(PlanError::WrongExpressionType)
    );
    assert!(Plan::ordered_aggregates(source(), vec![], vec![count(1, 3)]).is_ok());
    assert!(
        Plan::ordered_aggregates(source(), vec![], vec![count(1, 3), sum(2, 4), sum(2, 5)]).is_ok()
    );
    assert!(
        Plan::ordered_aggregates(
            source(),
            vec![],
            vec![count(1, 3), sum(2, 4), sum(2, 5), sum(2, 6)]
        )
        .is_ok()
    );
    assert!(matches!(
        Plan::ordered_aggregates(
            source(),
            vec![],
            (0..4097).map(|i| count(1, i + 3)).collect()
        ),
        Err(PlanError::ResourceLimit)
    ));
    assert_eq!(
        Plan::ordered_aggregates(source(), vec![], vec![count(99, 3)]),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    assert_eq!(
        Plan::ordered_aggregates(source(), vec![], vec![sum(1, 3)]),
        Err(PlanError::WrongExpressionType)
    );
    assert_eq!(
        Plan::ordered_aggregates(source(), vec![], vec![count(1, 3), sum(2, 3)]),
        Err(PlanError::DuplicateOutput(FieldId(3)))
    );
    assert_eq!(
        Plan::ordered_aggregates(source(), vec![FieldId(1)], vec![count(1, 1)]),
        Err(PlanError::DuplicateOutput(FieldId(1)))
    );
}

#[test]
fn count_slot_overflow_is_atomic_and_same_epoch_retry_succeeds() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id| {
        Row::new(
            &schema,
            vec![Value::BigInt(id), Value::BigInt(7), Value::Null],
        )
        .unwrap()
    };
    let a = row(1);
    let b = row(2);
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(4),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let out = |count| Row::new(plan.schema(), vec![Value::BigInt(count), Value::Null]).unwrap();
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap()
            .len(),
        2
    );
    let prior = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), i64::MAX - 1), (b.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), prior);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), RelationId(1), &vec![(a.clone(), i64::MAX - 1)])
        .unwrap();
    assert_eq!(delta, &vec![(out(1), -1), (out(i64::MAX), 1)]);
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(a, -i64::MAX)])
            .unwrap(),
        &vec![(out(i64::MAX), -1), (out(0), 1)]
    );
}

#[test]
fn one_slot_uses_same_aggregate_kernel() {
    let schema = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
    let row = Row::new(&schema, vec![Value::BigInt(7)]).unwrap();
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![],
        vec![AggregateSlot::Count {
            field: FieldId(1),
            id: FieldId(2),
            name: "c".into(),
        }],
    )
    .unwrap();
    let out = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(e.output(), &vec![(out(0), 1)]);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 2)])
            .unwrap(),
        &vec![(out(0), -1), (out(2), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(row.clone(), 2)])]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(out(2), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row, -2)]).unwrap(),
        &vec![(out(2), -1), (out(0), 1)]
    );
}

#[test]
fn ordered_descriptor_constructor_bounds_combined_owned_capacities() {
    use rock_algebra::PlanError;
    const MIB: usize = 1024 * 1024;
    let make = |group_cap: usize, slot_cap: usize| {
        let mut group_name = String::with_capacity(group_cap);
        group_name.push('g');
        let mut slot_name = String::with_capacity(slot_cap);
        slot_name.push('s');
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: group_name,
            data_type: LogicalType::BigInt,
            nullable: true,
        }])
        .unwrap();
        Plan::ordered_aggregates(
            Plan::source(RelationId(1), schema),
            vec![FieldId(1)],
            vec![AggregateSlot::Count {
                field: FieldId(1),
                id: FieldId(2),
                name: slot_name,
            }],
        )
    };
    assert!(make(7 * MIB, 8 * MIB).is_ok());
    assert_eq!(make(9 * MIB, 8 * MIB), Err(PlanError::ResourceLimit));
    assert_eq!(make(1, 16 * MIB + 1), Err(PlanError::ResourceLimit));
}

#[test]
fn one_filtered_source_reuses_slot_kernel_and_validates_excluded_rows() {
    use rock_algebra::Expr;
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id, flag: Option<i64>, y, z| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(10),
                Value::BigInt(id),
                flag.map_or(Value::Null, Value::BigInt),
                Value::Decimal(Decimal::new(d, y).unwrap()),
                Value::Decimal(Decimal::new(d, z).unwrap()),
            ],
        )
        .unwrap()
    };
    let enabled = row(1, Some(0), 250, 500);
    let excluded = row(2, Some(-1), 900, 800);
    let unknown = row(3, None, 700, 600);
    let bad = row(4, Some(i64::MAX), 1, 2);
    let replacement = row(5, Some(1), 100, 300);
    let lit = |n| Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    };
    let predicate = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(3))),
            Box::new(lit(1)),
        )),
        Box::new(lit(0)),
    );
    let input = Plan::filter(Plan::source(RelationId(1), schema.clone()), predicate).unwrap();
    let plan = Plan::ordered_aggregates(
        input,
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "y".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(8),
                name: "z".into(),
            },
        ],
    )
    .unwrap();
    let numeric = |v| Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap());
    let output = |count, y, z| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(10),
                Value::BigInt(count),
                numeric(y),
                numeric(z),
            ],
        )
        .unwrap()
    };
    let old = output(1, 250, 500);
    let new = output(1, 100, 300);
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    let initial = vec![
        (enabled.clone(), 1),
        (excluded.clone(), 1),
        (unknown.clone(), 1),
    ];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        &vec![(old.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), initial)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(old.clone(), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(excluded.clone(), -2), (bad.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), &vec![(old.clone(), 1)]);
    let retry = vec![(enabled, -1), (excluded, -1), (replacement.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &retry).unwrap(),
        &vec![(old, -1), (new.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(unknown, 1), (replacement, 1)])]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(new, 1)])
    );
}

#[test]
fn filtered_slot_constructor_counts_both_schemas_and_predicate_backing() {
    use rock_algebra::{Expr, PlanError};
    const MIB: usize = 1024 * 1024;
    let count = || {
        vec![AggregateSlot::Count {
            field: FieldId(1),
            id: FieldId(3),
            name: "c".into(),
        }]
    };
    let bool_lit = || Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let schema_with_name = |len| {
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            Field {
                id: FieldId(2),
                name: "x".repeat(len),
                data_type: LogicalType::BinaryUtf8V1,
                nullable: true,
            },
        ])
        .unwrap()
    };
    let small = Plan::filter(
        Plan::source(RelationId(1), schema_with_name(MIB)),
        bool_lit(),
    )
    .unwrap();
    assert!(Plan::ordered_aggregates(small, vec![], count()).is_ok());
    let duplicated = Plan::filter(
        Plan::source(RelationId(1), schema_with_name(9 * MIB)),
        bool_lit(),
    )
    .unwrap();
    assert!(matches!(
        Plan::ordered_aggregates(duplicated, vec![], count()),
        Err(PlanError::ResourceLimit)
    ));
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let predicate = |capacity| {
        let mut text = String::with_capacity(capacity);
        text.push('x');
        Expr::Equal(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::Text(text),
                data_type: LogicalType::BinaryUtf8V1,
            }),
        )
    };
    let small = Plan::filter(Plan::source(RelationId(1), schema.clone()), predicate(MIB)).unwrap();
    assert!(Plan::ordered_aggregates(small, vec![], count()).is_ok());
    let large = Plan::filter(Plan::source(RelationId(1), schema), predicate(16 * MIB + 1)).unwrap();
    assert!(matches!(
        Plan::ordered_aggregates(large, vec![], count()),
        Err(PlanError::ResourceLimit)
    ));
}

#[test]
fn count_star_and_nullable_slots_keep_independent_support() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id, x: Option<i64>, n| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                x.map_or(Value::Null, Value::BigInt),
                Value::Decimal(Decimal::new(d, n).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1, None, 100);
    let b = row(2, Some(7), -100);
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(4),
                name: "all".into(),
            },
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(5),
                name: "nonnull".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(6),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let out = |all, c, sum: Option<i128>| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(all),
                Value::BigInt(c),
                sum.map_or(Value::Null, |n| {
                    Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(e.output(), &vec![(out(0, 0, None), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)]
        )
        .unwrap(),
        &vec![(out(0, 0, None), -1), (out(2, 1, Some(0)), 1)]
    );
    let prior = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), i64::MAX - 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), prior);
    assert_eq!(e.epoch(), Epoch(1));
    let sum = (i64::MAX as i128 - 2) * 100;
    let change = vec![(a.clone(), i64::MAX - 2)];
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &change).unwrap(),
        &vec![(out(2, 1, Some(0)), -1), (out(i64::MAX, 1, Some(sum)), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(
                RelationId(1),
                vec![(a.clone(), i64::MAX - 1), (b.clone(), 1)]
            )]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(out(i64::MAX, 1, Some(sum)), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(2),
            RelationId(1),
            &vec![(a, -(i64::MAX - 1)), (b, -1)]
        )
        .unwrap(),
        &vec![(out(i64::MAX, 1, Some(sum)), -1), (out(0, 0, None), 1)]
    );
}

#[test]
fn sum_nonnull_support_above_i64_survives_signed_replacement() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id, n| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                Value::Null,
                Value::Decimal(Decimal::new(d, n).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1, 3);
    let b = row(2, -3);
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(4),
                name: "null_count".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let magnitude = (i64::MAX as i128 - 1) * 3;
    let out = |n: Option<i128>| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(0),
                n.map_or(Value::Null, |v| {
                    Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    let initial = vec![(a.clone(), i64::MAX), (b.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        &vec![(out(None), -1), (out(Some(magnitude)), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), initial)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(out(Some(magnitude)), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), -(i64::MAX - 1)), (b.clone(), i64::MAX - 1)]
        )
        .unwrap(),
        &vec![(out(Some(magnitude)), -1), (out(Some(-magnitude)), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(a.clone(), 1), (b.clone(), i64::MAX)])]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(out(Some(-magnitude)), 1)])
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(a, -1), (b, -i64::MAX)])
            .unwrap(),
        &vec![(out(Some(-magnitude)), -1), (out(None), 1)]
    );
}

#[test]
fn four_real_slots_preserve_order_duplicate_and_null_support() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id, x: Option<i64>, y: Option<i128>, z: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                x.map_or(Value::Null, Value::BigInt),
                y.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                z.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let a = row(1, Some(7), None, Some(100));
    let b = row(2, None, Some(250), None);
    let c = row(3, Some(9), Some(-250), Some(300));
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![],
        vec![
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(5),
                name: "z1".into(),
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
    let numeric = |v| Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap());
    let empty = Row::new(
        plan.schema(),
        vec![Value::Null, Value::BigInt(0), Value::Null, Value::Null],
    )
    .unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![numeric(500), Value::BigInt(3), numeric(0), numeric(500)],
    )
    .unwrap();
    let input = vec![(a.clone(), 2), (b.clone(), 1), (c.clone(), 1)];
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(e.output(), &vec![(empty.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &input).unwrap(),
        &vec![(empty.clone(), -1), (expected.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -2), (b, -1), (c, -1)])
            .unwrap(),
        &vec![(expected, -1), (empty, 1)]
    );
}
