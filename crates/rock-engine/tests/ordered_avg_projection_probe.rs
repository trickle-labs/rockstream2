use rock_algebra::{
    AggregateSlot, EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate,
    evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, CountEngine, Error, Limits, OrderedAvgEngine};
use std::collections::BTreeMap;
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0)
}
#[test]
fn projection_preserves_scale_distinct_collisions_and_retry() {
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
    let r = |g, v| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b, c, e) = (r(1, 1), r(1, 2), r(2, 1), r(2, 2));
    let k = 99_999_999i64;
    let aggregate = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(3),
                name: "n".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(2),
                id: FieldId(4),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let col = |id, field| Projection {
        id: FieldId(id),
        name: format!("p{id}"),
        expr: Expr::Column(FieldId(field)),
    };
    let p = Plan::project(aggregate.clone(), vec![col(5, 4), col(6, 4)]).unwrap();
    let computed = Plan::project(
        aggregate.clone(),
        vec![Projection {
            id: FieldId(8),
            name: "computed".into(),
            expr: Expr::Add(
                Box::new(Expr::Column(FieldId(3))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                }),
            ),
        }],
    )
    .unwrap();
    let hidden = Plan::project(aggregate, vec![col(7, 3)]).unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert!(matches!(
        CountEngine::new(&p, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        OrderedAvgEngine::new(&computed, limits),
        Err(Error::UnsupportedPlan)
    ));
    let empty_sources = Sources::from([(RelationId(1), vec![])]);
    let reference_limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(
        evaluate_avg_representations(&computed, &empty_sources, reference_limits),
        Err(EvaluationError::UnsupportedRepresentationPlan)
    );
    assert_eq!(
        evaluate(&p, &empty_sources, reference_limits),
        Err(EvaluationError::UnsupportedPlan)
    );
    let mut engine = OrderedAvgEngine::new(&p, limits).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, engine.output());
    assert!(bag.is_empty());
    let input = vec![
        (a.clone(), 9999),
        (b.clone(), 1),
        (c.clone(), 9999 * k),
        (e.clone(), k),
    ];
    add(
        &mut bag,
        engine.apply(Epoch(0), RelationId(1), &input).unwrap(),
    );
    let check =
        |bag: &BTreeMap<AvgRow, i64>, snapshot: Vec<(Row, i64)>, expected: BTreeMap<&str, i64>| {
            let raw = bag
                .iter()
                .map(|(r, w)| {
                    let [Value::Numeric(a), Value::Numeric(b)] = r.values() else {
                        panic!()
                    };
                    assert_eq!(a.scale(), b.scale());
                    assert_eq!(a.to_string(), b.to_string());
                    (a.to_string(), *w)
                })
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                raw,
                expected.iter().map(|(s, n)| (s.to_string(), *n)).collect()
            );
            let reference = evaluate_avg_representations(
                &p,
                &Sources::from([(RelationId(1), snapshot)]),
                ReferenceLimits {
                    rows: 1000,
                    bytes: 100_000_000,
                    work: 1_000_000_000,
                },
            )
            .unwrap();
            let refraw = reference
                .iter()
                .map(|(r, w)| {
                    let [Value::Numeric(v), Value::Numeric(v2)] = r.values() else {
                        panic!()
                    };
                    assert_eq!(v.scale(), v2.scale());
                    (v.to_string(), *w)
                })
                .collect::<BTreeMap<_, _>>();
            assert_eq!(refraw, raw);
        };
    check(
        &bag,
        input.clone(),
        BTreeMap::from([("1.00010000000000000000", 1), ("1.0001000000000000", 1)]),
    );
    let delta = engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)],
        )
        .unwrap();
    let signs = delta
        .iter()
        .map(|(r, w)| {
            let Value::Numeric(v) = &r.values()[0] else {
                panic!()
            };
            (w, v.scale())
        })
        .collect::<Vec<_>>();
    assert_eq!(signs, vec![(1, 16), (-1, 20)]);
    add(&mut bag, delta);
    check(
        &bag,
        vec![
            (a.clone(), 9999 * k),
            (b.clone(), k),
            (c.clone(), 9999 * k),
            (e.clone(), k),
        ],
        BTreeMap::from([("1.0001000000000000", 2)]),
    );
    let mut hidden_engine = OrderedAvgEngine::new(&hidden, limits).unwrap();
    let out = hidden_engine
        .apply(Epoch(0), RelationId(1), &input)
        .unwrap();
    let got = out
        .iter()
        .map(|(r, w)| (r.values()[0].clone(), w))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        got,
        BTreeMap::from([(Value::BigInt(10000), 1), (Value::BigInt(10000 * k), 1)])
    );
    let hidden_delta = hidden_engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)],
        )
        .unwrap();
    let hidden_changes = hidden_delta
        .iter()
        .map(|(r, w)| (r.values()[0].clone(), w))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        hidden_changes,
        BTreeMap::from([(Value::BigInt(10000), -1), (Value::BigInt(10000 * k), 1)])
    );
    let hidden_reference = evaluate_avg_representations(
        &hidden,
        &Sources::from([(
            RelationId(1),
            vec![
                (a.clone(), 9999 * k),
                (b.clone(), k),
                (c.clone(), 9999 * k),
                (e.clone(), k),
            ],
        )]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let (hidden_row, hidden_weight) = hidden_reference.first_key_value().unwrap();
    assert_eq!(hidden_reference.len(), 1);
    assert_eq!(*hidden_weight, 2);
    assert_eq!(hidden_row.values(), &[Value::BigInt(10000 * k)]);
    let mut l = limits;
    l.output_rows = 1;
    let mut limited = OrderedAvgEngine::new(&p, l).unwrap();
    let mut clean = OrderedAvgEngine::new(&p, l).unwrap();
    for e0 in [&mut limited, &mut clean] {
        e0.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 9999), (b.clone(), 1)],
        )
        .unwrap();
        e0.apply(
            Epoch(1),
            RelationId(1),
            &vec![(c.clone(), 9999 * k), (e.clone(), k)],
        )
        .unwrap();
    }
    let previous_output = limited
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(matches!(
        limited.apply(
            Epoch(2),
            RelationId(1),
            &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)]
        ),
        Err(Error::OutputLimit)
    ));
    assert_eq!(limited.epoch(), Epoch(2));
    assert_eq!(
        limited
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        previous_output
    );
    assert!(matches!(
        limited.apply(Epoch(2), RelationId(1), &vec![(a.clone(), -10000)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(
        limited
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        previous_output
    );
    let retry = limited
        .apply(
            Epoch(2),
            RelationId(1),
            &vec![(a.clone(), -9999), (b.clone(), -1)],
        )
        .unwrap();
    let expected = clean
        .apply(Epoch(2), RelationId(1), &vec![(a, -9999), (b, -1)])
        .unwrap();
    assert_eq!(retry, expected);
}

#[test]
fn ungrouped_projected_avg_emits_empty_and_first_cut() {
    let d = DecimalType::new(8, 0).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(d),
        nullable: true,
    }])
    .unwrap();
    let aggregate = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(1),
            id: FieldId(2),
            name: "avg".into(),
        }],
    )
    .unwrap();
    let p = Plan::project(
        aggregate,
        vec![Projection {
            id: FieldId(3),
            name: "avg".into(),
            expr: Expr::Column(FieldId(2)),
        }],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = OrderedAvgEngine::new(&p, limits).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(bag.len(), 1);
    assert_eq!(bag.first_key_value().unwrap().0.values(), &[Value::Null]);
    let row = Row::new(&schema, vec![Value::Decimal(Decimal::new(d, 2).unwrap())]).unwrap();
    add(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
            .unwrap(),
    );
    let (actual, w) = bag.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert!(matches!(actual.values(),[Value::Numeric(v)] if v.to_string()=="2.0000000000000000"));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(row, 1)])]),
        ReferenceLimits {
            rows: 100,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let (expected, w) = reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert_eq!(
        format!("{:?}", actual.values()),
        format!("{:?}", expected.values())
    );
}

#[test]
fn projected_avg_work_byte_rejections_keep_state_and_retry() {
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
    let aggregate = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(3),
                name: "count".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(2),
                id: FieldId(4),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let p = Plan::project(
        aggregate,
        vec![Projection {
            id: FieldId(5),
            name: "avg".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    let bounds = Limits {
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
            let mut l = bounds;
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
        let (mut lo, mut hi) = (0, if byte_mode { bounds.bytes } else { bounds.work });
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut l = bounds;
        if byte_mode {
            l.bytes = lo
        } else {
            l.work = lo
        };
        let mut e = OrderedAvgEngine::new(&p, l).unwrap();
        let before = owned(
            e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
                .unwrap(),
        );
        let batch = (2..12).map(|i| (row(i), 1)).collect::<Vec<_>>();
        assert!(
            matches!(e.apply(Epoch(1),RelationId(1),&batch),Err(error) if error==if byte_mode{Error::ByteLimit}else{Error::WorkLimit})
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(owned(e.output()), before);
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
