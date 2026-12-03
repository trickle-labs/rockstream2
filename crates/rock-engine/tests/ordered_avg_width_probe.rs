use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, CountEngine, Error, Limits, OrderedAvgEngine};
use std::collections::BTreeMap;
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn far_end_avg_64_and_4096_slots_keep_representation() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Decimal(d)),
        f(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |x: Option<i64>, a: Option<i128>, b: Option<i128>| {
        Row::new(
            &schema,
            vec![
                x.map_or(Value::Null, Value::BigInt),
                a.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                b.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let (a, b, c, invalid) = (
        row(None, Some(1), None),
        row(None, Some(2), None),
        row(Some(5), None, Some(9)),
        row(Some(9), None, None),
    );
    let make_slots = |len: usize| {
        (0..len)
            .map(|i| {
                if i == len - 1 || (len == 64 && i == 31) {
                    AggregateSlot::AvgDecimal {
                        field: FieldId(if i == 31 { 3 } else { 2 }),
                        id: FieldId(10 + i as u64),
                        name: format!("a{i}"),
                    }
                } else {
                    AggregateSlot::Count {
                        field: FieldId(1),
                        id: FieldId(10 + i as u64),
                        name: format!("n{i}"),
                    }
                }
            })
            .collect::<Vec<_>>()
    };
    assert!(
        Plan::ordered_aggregates(
            Plan::source(RelationId(1), schema.clone()),
            vec![],
            make_slots(4097)
        )
        .is_err()
    );
    for width in [64, 4096] {
        let p = Plan::ordered_aggregates(
            Plan::source(RelationId(1), schema.clone()),
            vec![],
            make_slots(width),
        )
        .unwrap();
        let limits = Limits {
            input_rows: 16,
            state_rows: 32,
            output_rows: 32,
            bytes: 200_000_000,
            work: 2_000_000_000,
        };
        assert!(matches!(
            CountEngine::new(&p, limits),
            Err(Error::UnsupportedPlan)
        ));
        let no_avg = Plan::ordered_aggregates(
            Plan::source(RelationId(1), schema.clone()),
            vec![],
            (0..width)
                .map(|i| AggregateSlot::Count {
                    field: FieldId(1),
                    id: FieldId(10 + i as u64),
                    name: format!("n{i}"),
                })
                .collect(),
        )
        .unwrap();
        assert!(CountEngine::new(&no_avg, limits).is_ok());
        assert!(matches!(
            OrderedAvgEngine::new(&no_avg, limits),
            Err(Error::UnsupportedPlan)
        ));

        assert!(
            Plan::project(
                p.clone(),
                vec![Projection {
                    id: FieldId(9999),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(9 + width as u64))
                }]
            )
            .is_err()
        );
        assert!(
            Plan::filter(
                p.clone(),
                Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean
                }
            )
            .is_err()
        );
        let mut e = OrderedAvgEngine::new(&p, limits).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert_eq!(bag.len(), 1);
        let check_empty = |bag: &BTreeMap<AvgRow, i64>| {
            let (row, weight) = bag.first_key_value().unwrap();
            assert_eq!(*weight, 1);
            assert_eq!(bag.len(), 1);
            for (i, value) in row.values().iter().enumerate() {
                if i == width - 1 || (width == 64 && i == 31) {
                    assert_eq!(*value, Value::Null);
                } else {
                    assert_eq!(*value, Value::BigInt(0));
                }
            }
            let reference = evaluate_avg_representations(
                &p,
                &Sources::from([(RelationId(1), vec![])]),
                ReferenceLimits {
                    rows: 100_000,
                    bytes: 200_000_000,
                    work: 2_000_000_000,
                },
            )
            .unwrap();
            assert_eq!(reference.len(), 1);
            let (reference, weight) = reference.first_key_value().unwrap();
            assert_eq!(*weight, 1);
            assert_eq!(reference.values(), row.values());
        };
        check_empty(&bag);
        let check = |bag: &BTreeMap<AvgRow, i64>, source: Vec<(Row, i64)>, expected: &str| {
            assert_eq!(bag.len(), 1);
            let (r, w) = bag.first_key_value().unwrap();
            assert_eq!(*w, 1);
            let values = r.values();
            assert_eq!(values.len(), width);
            for (i, v) in values.iter().enumerate() {
                if i == width - 1 {
                    let Value::Numeric(v) = v else { panic!() };
                    assert_eq!(v.to_string(), expected);
                    assert_eq!(
                        v.display_scale() as usize,
                        expected.split('.').nth(1).unwrap().len()
                    );
                } else if width == 64 && i == 31 {
                    let Value::Numeric(v) = v else { panic!() };
                    assert_eq!(v.to_string(), "9.0000000000000000");
                    assert_eq!(v.display_scale(), 16);
                } else {
                    assert_eq!(*v, Value::BigInt(1));
                }
            }
            let refbag = evaluate_avg_representations(
                &p,
                &Sources::from([(RelationId(1), source)]),
                ReferenceLimits {
                    rows: 100_000,
                    bytes: 200_000_000,
                    work: 2_000_000_000,
                },
            )
            .unwrap();
            let (reference, rw) = refbag.first_key_value().unwrap();
            assert_eq!(*rw, 1);
            assert_eq!(refbag.len(), 1);
            assert_eq!(reference.values().len(), r.values().len());
            for (actual, expected) in r.values().iter().zip(reference.values()) {
                assert_eq!(actual, expected);
                if let (Value::Numeric(actual), Value::Numeric(expected)) = (actual, expected) {
                    assert_eq!(actual.scale(), expected.scale());
                    assert_eq!(actual.display_scale(), expected.display_scale());
                }
            }
        };
        let initial = vec![(a.clone(), 9999), (b.clone(), 1), (c.clone(), 1)];
        add(
            &mut bag,
            e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        );
        check(&bag, initial, "1.00010000000000000000");
        let before = bag.clone();
        assert!(matches!(
            e.apply(Epoch(1), RelationId(1), &vec![(invalid.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        ));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(bag, before);
        let k = 99_999_999i64;
        let delta = e
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)],
            )
            .unwrap();
        let scales = delta
            .iter()
            .map(|(r, w)| {
                let Value::Numeric(n) = &r.values()[width - 1] else {
                    panic!()
                };
                (w, n.scale())
            })
            .collect::<Vec<_>>();
        assert_eq!(scales, vec![(-1, 20), (1, 16)]);
        add(&mut bag, delta);
        check(
            &bag,
            vec![(a.clone(), 9999 * k), (b.clone(), k), (c.clone(), 1)],
            "1.0001000000000000",
        );
        add(
            &mut bag,
            e.apply(
                Epoch(2),
                RelationId(1),
                &vec![(a.clone(), -9999 * k), (b.clone(), -k), (c.clone(), -1)],
            )
            .unwrap(),
        );
        check_empty(&bag);
    }
}

#[test]
fn compact_star_far_avg_output_rejection_and_clean_retry() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |g, v| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let slots = vec![
        AggregateSlot::CountStar {
            id: FieldId(3),
            name: "all".into(),
        },
        AggregateSlot::Count {
            field: FieldId(2),
            id: FieldId(4),
            name: "nonnull".into(),
        },
        AggregateSlot::CountStar {
            id: FieldId(5),
            name: "again".into(),
        },
        AggregateSlot::AvgDecimal {
            field: FieldId(2),
            id: FieldId(6),
            name: "avg".into(),
        },
    ];
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        slots,
    )
    .unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 1,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let (a, b, c) = (row(1, 1), row(1, 2), row(2, 9));
    let mut e = OrderedAvgEngine::new(&p, limits).unwrap();
    let mut clean = OrderedAvgEngine::new(&p, limits).unwrap();
    for engine in [&mut e, &mut clean] {
        let out = engine
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap();
        assert_eq!(out.len(), 1);
    }
    assert!(matches!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), -1), (b.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(b.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    let retry = e
        .apply(Epoch(1), RelationId(1), &vec![(c.clone(), 1)])
        .unwrap();
    let expected = clean
        .apply(Epoch(1), RelationId(1), &vec![(c.clone(), 1)])
        .unwrap();
    assert_eq!(retry, expected);
    let (r, w) = retry.iter().next().unwrap();
    assert_eq!(w, 1);
    assert!(
        matches!(r.values(),[Value::BigInt(2),Value::BigInt(1),Value::BigInt(1),Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="9.0000000000000000")
    );
    let d1 = e.apply(Epoch(2), RelationId(1), &vec![(a, -1)]).unwrap();
    assert_eq!(d1.len(), 1);
    let (r, w) = d1.iter().next().unwrap();
    assert_eq!(w, -1);
    assert!(
        matches!(r.values(),[Value::BigInt(1),Value::BigInt(1),Value::BigInt(1),Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000")
    );
}

#[test]
fn seeded_wide_avg_work_byte_failure_retries() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |id| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                Value::Decimal(Decimal::new(d, i128::from(id)).unwrap()),
            ],
        )
        .unwrap()
    };
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        (0..16)
            .map(|i| {
                if i == 15 {
                    AggregateSlot::AvgDecimal {
                        field: FieldId(2),
                        id: FieldId(10 + i),
                        name: format!("a{i}"),
                    }
                } else {
                    AggregateSlot::Count {
                        field: FieldId(2),
                        id: FieldId(10 + i),
                        name: format!("c{i}"),
                    }
                }
            })
            .collect(),
    )
    .unwrap();
    let limits = Limits {
        input_rows: 32,
        state_rows: 64,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let seed = row(1);
    let owned = |changes: AvgChanges<'_>| {
        changes
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>()
    };
    for byte_mode in [false, true] {
        let fits = |n| {
            let mut l = limits;
            if byte_mode {
                l.bytes = n
            } else {
                l.work = n
            };
            OrderedAvgEngine::new(&p, l).is_ok_and(|mut e| {
                e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
                    .is_ok()
                    && e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                        .is_ok()
            })
        };
        let (mut lo, mut hi) = (0, if byte_mode { limits.bytes } else { limits.work });
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut l = limits;
        if byte_mode {
            l.bytes = lo
        } else {
            l.work = lo
        };
        let mut e = OrderedAvgEngine::new(&p, l).unwrap();
        let first = owned(
            e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
                .unwrap(),
        );
        let batch = (2..12).map(|i| (row(i), 1)).collect::<Vec<_>>();
        assert!(
            matches!(e.apply(Epoch(1),RelationId(1),&batch),Err(error) if error==if byte_mode{Error::ByteLimit}else{Error::WorkLimit})
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(owned(e.output()), first);
        assert!(matches!(
            e.apply(Epoch(1), RelationId(1), &vec![(row(2), -1)]),
            Err(Error::InvalidMultiplicity)
        ));
        let mut clean = OrderedAvgEngine::new(&p, l).unwrap();
        clean
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        let expected = owned(
            clean
                .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                .unwrap(),
        );
        assert_eq!(
            owned(
                e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                    .unwrap()
            ),
            expected
        );
    }
}
