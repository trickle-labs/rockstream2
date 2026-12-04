use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgRow, CountEngine, Error, Limits, OrderedAvgEngine};
use std::collections::BTreeMap;

#[test]
fn direct_ordered_avg_preserves_scale_and_rolls_back() {
    let d = DecimalType::new(8, 0).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
    ])
    .unwrap();
    let row = |x: Option<i64>, v: Option<i128>| {
        Row::new(
            &schema,
            vec![
                x.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let a = row(None, Some(1));
    let b = row(None, Some(2));
    let null = row(Some(7), None);
    let plan = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(1),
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
    let limits = Limits {
        input_rows: 16,
        state_rows: 16,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert!(matches!(
        CountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    let mut e = OrderedAvgEngine::new(&plan, limits).unwrap();
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    let apply = |bag: &mut BTreeMap<AvgRow, i64>, changes: rock_engine::AvgChanges<'_>| {
        for (row, w) in changes.iter() {
            *bag.entry(row.to_owned()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
    };
    let check = |bag: &BTreeMap<AvgRow, i64>,
                 snapshot: Vec<(Row, i64)>,
                 expected_count: i64,
                 expected_avg: Option<&str>| {
        assert_eq!(bag.len(), 1);
        let (key, w) = bag.first_key_value().unwrap();
        assert_eq!(*w, 1);
        match key.values() {
            [Value::BigInt(n), Value::Null] => {
                assert_eq!(*n, expected_count);
                assert!(expected_avg.is_none());
            }
            [Value::BigInt(n), Value::Numeric(v)] => {
                assert_eq!(*n, expected_count);
                assert_eq!(Some(v.to_string().as_str()), expected_avg);
            }
            _ => panic!("bad output"),
        }
        let reference = evaluate_avg_representations(
            &plan,
            &Sources::from([(RelationId(1), snapshot)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000,
            },
        )
        .unwrap();
        let (r, rw) = reference.first_key_value().unwrap();
        assert_eq!(*rw, 1);
        assert_eq!(reference.len(), 1);
        assert_eq!(r.values()[0], key.values()[0]);
        match (&r.values()[1], &key.values()[1]) {
            (Value::Null, Value::Null) => (),
            (Value::Numeric(a), Value::Numeric(b)) => {
                assert_eq!(a.to_string(), b.to_string());
                assert_eq!(a.scale(), b.scale());
            }
            _ => panic!("reference mismatch"),
        }
    };
    apply(&mut bag, e.output());
    check(&bag, vec![], 0, None);
    apply(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &vec![(null.clone(), 1)])
            .unwrap(),
    );
    check(&bag, vec![(null.clone(), 1)], 1, None);
    apply(
        &mut bag,
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(null.clone(), -1), (a.clone(), 9999), (b.clone(), 1)],
        )
        .unwrap(),
    );
    check(
        &bag,
        vec![(a.clone(), 9999), (b.clone(), 1)],
        0,
        Some("1.00010000000000000000"),
    );
    let before = bag.clone();
    assert!(matches!(
        e.apply(Epoch(2), RelationId(1), &vec![(null.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(bag, before);
    assert_eq!(e.epoch(), Epoch(2));
    let k = 99_999_999i64;
    let delta = e
        .apply(
            Epoch(2),
            RelationId(1),
            &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)],
        )
        .unwrap();
    let observed = delta
        .iter()
        .map(|(r, w)| {
            let [_, Value::Numeric(n)] = r.values() else {
                panic!()
            };
            (w, n.scale())
        })
        .collect::<Vec<_>>();
    assert_eq!(observed, vec![(-1, 20), (1, 16)]);
    apply(&mut bag, delta);
    check(
        &bag,
        vec![(a, 9999 * k), (b, k)],
        0,
        Some("1.0001000000000000"),
    );
}

#[test]
fn avg_slot_output_limit_retries_and_fences() {
    use rock_algebra::{Expr, Projection};
    let d = DecimalType::new(8, 0).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
    ])
    .unwrap();
    let slots = vec![
        AggregateSlot::Count {
            field: FieldId(1),
            id: FieldId(3),
            name: "n".into(),
        },
        AggregateSlot::AvgDecimal {
            field: FieldId(2),
            id: FieldId(4),
            name: "avg".into(),
        },
    ];
    let source = Plan::source(RelationId(1), schema.clone());
    let p = Plan::ordered_aggregates(source.clone(), vec![], slots.clone()).unwrap();
    assert!(
        Plan::project(
            p.clone(),
            vec![Projection {
                id: FieldId(5),
                name: "a".into(),
                expr: Expr::Column(FieldId(4))
            }]
        )
        .is_ok()
    );
    let pred = Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    assert!(Plan::filter(p.clone(), pred.clone()).is_err());
    let filtered =
        Plan::ordered_aggregates(Plan::filter(source, pred).unwrap(), vec![], slots).unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 16,
        output_rows: 1,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = OrderedAvgEngine::new(&p, limits).unwrap();
    let yes = Row::new(
        &schema,
        vec![Value::Null, Value::Decimal(Decimal::new(d, 1).unwrap())],
    )
    .unwrap();
    let null = Row::new(&schema, vec![Value::Null, Value::Null]).unwrap();
    let mut filtered_limits = limits;
    filtered_limits.output_rows = 2;
    let mut filtered_engine = OrderedAvgEngine::new(&filtered, filtered_limits).unwrap();
    let delta = filtered_engine
        .apply(Epoch(0), RelationId(1), &vec![(yes.clone(), 1)])
        .unwrap();
    assert!(delta.iter().any(|(r, w)| w == 1 && matches!(r.values(), [Value::BigInt(0), Value::Numeric(v)] if v.to_string() == "1.00000000000000000000")));
    assert!(matches!(
        e.apply(Epoch(0), RelationId(1), &vec![(yes.clone(), 1)]),
        Err(Error::OutputLimit)
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert!(matches!(
        e.apply(Epoch(0), RelationId(1), &vec![(yes, -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(null.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(null, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn grouped_avg_keeps_null_group_presence_and_reference() {
    let d = DecimalType::new(8, 0).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
    ])
    .unwrap();
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(1),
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
    let a = Row::new(&schema, vec![Value::Null, Value::Null]).unwrap();
    let b = Row::new(
        &schema,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 2).unwrap()),
        ],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 16,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = OrderedAvgEngine::new(&p, limits).unwrap();
    assert!(e.output().is_empty());
    let changes = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)],
        )
        .unwrap();
    assert!(
        changes.iter().any(|(row, w)| w == 1
            && matches!(row.values(), [Value::Null, Value::BigInt(0), Value::Null]))
    );
    assert!(changes.iter().any(|(row, w)| w == 1 && matches!(row.values(), [Value::BigInt(7), Value::BigInt(1), Value::Numeric(v)] if v.to_string() == "2.0000000000000000")));
    let observed = changes
        .iter()
        .map(|(row, w)| (format!("{:?}", row.values()), w))
        .collect::<BTreeMap<_, _>>();
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(a.clone(), 1), (b.clone(), 1)])]),
        ReferenceLimits {
            work: 1_000_000_000,
            rows: 128,
            bytes: 100_000_000,
        },
    )
    .unwrap();
    let expected = reference
        .iter()
        .map(|(row, w)| (format!("{:?}", row.values()), *w))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(observed, expected);
    assert_eq!(observed.len(), 2);
    let delta = e
        .apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, -1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.iter().all(|(_, w)| w == -1));
}

#[test]
fn sum_and_avg_slots_share_nullable_support_without_losing_scale() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(d),
        nullable: true,
    }])
    .unwrap();
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        vec![
            AggregateSlot::SumDecimal {
                field: FieldId(1),
                id: FieldId(2),
                name: "sum".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(1),
                id: FieldId(3),
                name: "avg".into(),
            },
        ],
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
    let null = Row::new(&schema, vec![Value::Null]).unwrap();
    let value = Row::new(&schema, vec![Value::Decimal(Decimal::new(d, 250).unwrap())]).unwrap();
    let delta = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(null.clone(), 1), (value.clone(), 2)],
        )
        .unwrap();
    assert!(delta.iter().any(|(r,w)| w == 1 && matches!(r.values(), [Value::Numeric(s),Value::Numeric(a)] if s.to_string()=="5.00" && a.to_string()=="2.5000000000000000")));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(null, 1), (value, 2)])]),
        ReferenceLimits {
            rows: 100,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert!(reference.keys().any(|r| matches!(r.values(), [Value::Numeric(s),Value::Numeric(a)] if s.to_string()=="5.00" && a.to_string()=="2.5000000000000000")));
}
