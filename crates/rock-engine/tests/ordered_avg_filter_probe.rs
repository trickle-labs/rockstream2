use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, CountEngine, Error, Limits, OrderedAvgEngine};
use std::collections::BTreeMap;
fn field(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn schema() -> Schema {
    let d = DecimalType::new(8, 0).unwrap();
    Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap()
}
fn row(s: &Schema, g: i64, flag: Option<i64>, x: Option<i64>, y: Option<i128>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(g),
            flag.map_or(Value::Null, Value::BigInt),
            x.map_or(Value::Null, Value::BigInt),
            y.map_or(Value::Null, |v| {
                Value::Decimal(Decimal::new(DecimalType::new(8, 0).unwrap(), v).unwrap())
            }),
        ],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn plan(s: &Schema, fallible: bool) -> Plan {
    let flag = Expr::Column(FieldId(2));
    let v = if fallible {
        Expr::Add(Box::new(flag), Box::new(lit(1)))
    } else {
        flag
    };
    let filter = Plan::filter(
        Plan::source(RelationId(1), s.clone()),
        Expr::Greater(Box::new(v), Box::new(lit(0))),
    )
    .unwrap();
    let a = Plan::ordered_aggregates(
        filter,
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(5),
                name: "n".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(4),
                id: FieldId(6),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    Plan::project(
        a,
        vec![Projection {
            id: FieldId(7),
            name: "avg".into(),
            expr: Expr::Column(FieldId(6)),
        }],
    )
    .unwrap()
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
fn own(c: AvgChanges<'_>) -> Vec<(AvgRow, i64)> {
    c.iter().map(|(r, w)| (r.to_owned(), w)).collect()
}
fn add(b: &mut BTreeMap<AvgRow, i64>, c: AvgChanges<'_>) {
    for (r, w) in c.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn filtered_groups_keep_representation_and_raw_retractions() {
    let s = schema();
    let p = plan(&s, false);
    assert!(matches!(
        CountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let (a, b, c, d) = (
        row(&s, 1, Some(1), None, Some(1)),
        row(&s, 1, Some(1), None, Some(2)),
        row(&s, 2, Some(1), None, Some(1)),
        row(&s, 2, Some(1), None, Some(2)),
    );
    let hidden = row(&s, 3, Some(0), Some(7), Some(9));
    let null_pred = row(&s, 4, None, Some(8), Some(8));
    let null_arg = row(&s, 5, Some(1), Some(1), None);
    let k = 99_999_999i64;
    let batch = vec![
        (a.clone(), 9999),
        (b.clone(), 1),
        (c.clone(), 9999 * k),
        (d.clone(), k),
        (hidden.clone(), 1),
        (null_pred.clone(), 1),
        (null_arg.clone(), 1),
    ];
    let mut e = OrderedAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let empty = Sources::from([(RelationId(1), vec![])]);
    assert!(
        evaluate_avg_representations(&p, &empty, refs())
            .unwrap()
            .is_empty()
    );
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &batch).unwrap());
    let inspect = |b: &BTreeMap<AvgRow, i64>| {
        b.iter()
            .map(|(r, w)| {
                let text = match r.values() {
                    [Value::Null] => "NULL".into(),
                    [Value::Numeric(v)] => v.to_string(),
                    _ => panic!(),
                };
                (text, *w)
            })
            .collect::<BTreeMap<String, i64>>()
    };
    assert_eq!(
        inspect(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1),
            ("NULL".into(), 1)
        ])
    );
    let check = |b: &BTreeMap<AvgRow, i64>, src: Vec<(Row, i64)>| {
        let reference =
            evaluate_avg_representations(&p, &Sources::from([(RelationId(1), src)]), refs())
                .unwrap();
        let raw = reference
            .iter()
            .map(|(r, w)| {
                let text = match r.values() {
                    [Value::Null] => "NULL".into(),
                    [Value::Numeric(v)] => v.to_string(),
                    _ => panic!(),
                };
                (text, *w)
            })
            .collect::<BTreeMap<String, i64>>();
        assert_eq!(raw, inspect(b));
    };
    check(&bag, batch);
    let before = own(e.output());
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(hidden.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(own(e.output()), before);
    let delta = e
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![
                (a.clone(), 9999 * (k - 1)),
                (b.clone(), k - 1),
                (hidden.clone(), -1),
            ],
        )
        .unwrap();
    assert_eq!(
        delta
            .iter()
            .map(|(r, w)| {
                let Value::Numeric(v) = &r.values()[0] else {
                    panic!()
                };
                (w, v.scale())
            })
            .collect::<Vec<_>>(),
        vec![(1, 16), (-1, 20)]
    );
    add(&mut bag, delta);
    assert_eq!(
        inspect(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2), ("NULL".into(), 1)])
    );
    check(
        &bag,
        vec![
            (a, 9999 * k),
            (b, k),
            (c, 9999 * k),
            (d, k),
            (null_pred, 1),
            (null_arg, 1),
        ],
    );
}
#[test]
fn raw_invalid_precedes_fallible_filter_and_retry() {
    let s = schema();
    let p = plan(&s, true);
    let good = row(&s, 1, Some(1), None, Some(2));
    let excluded = row(&s, 2, Some(-2), None, Some(9));
    let overflow = row(&s, 3, Some(i64::MAX), None, None);
    let missing = row(&s, 4, Some(-2), None, Some(1));
    let mut e = OrderedAvgEngine::new(&p, limits()).unwrap();
    e.apply(
        Epoch(0),
        RelationId(1),
        &vec![(good.clone(), 1), (excluded.clone(), 1)],
    )
    .unwrap();
    let before = own(e.output());
    assert!(matches!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(overflow.clone(), 1), (missing, -1)]
        ),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(overflow.clone(), 1)]),
        Err(Error::Overflow)
    ));
    assert_eq!(own(e.output()), before);
    assert_eq!(e.epoch(), Epoch(1));
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(overflow, -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(excluded, -1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.epoch(), Epoch(2));
}
#[test]
fn seeded_resource_rejections_retry_against_clean_state() {
    let s = schema();
    let p = plan(&s, false);
    let seed = row(&s, 1, Some(1), None, Some(1));
    let other = row(&s, 1, Some(1), None, Some(2));
    let mut bound = limits();
    bound.output_rows = 1;
    let mut limited = OrderedAvgEngine::new(&p, bound).unwrap();
    let mut clean = OrderedAvgEngine::new(&p, bound).unwrap();
    for e in [&mut limited, &mut clean] {
        e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
    }
    let before = own(limited.output());
    assert!(matches!(
        limited.apply(
            Epoch(1),
            RelationId(1),
            &vec![(seed.clone(), -1), (other.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    ));
    assert_eq!(limited.epoch(), Epoch(1));
    assert_eq!(own(limited.output()), before);
    assert!(matches!(
        limited.apply(Epoch(1), RelationId(1), &vec![(other, -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    let expect = own(clean
        .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
        .unwrap());
    assert_eq!(
        own(limited
            .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
            .unwrap()),
        expect
    );
    for byte_mode in [false, true] {
        let fits = |n| {
            let mut lim = limits();
            if byte_mode {
                lim.bytes = n
            } else {
                lim.work = n
            };
            OrderedAvgEngine::new(&p, lim).is_ok_and(|mut e| {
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
        let mut lim = limits();
        if byte_mode {
            lim.bytes = lo
        } else {
            lim.work = lo
        };
        let mut e = OrderedAvgEngine::new(&p, lim).unwrap();
        let before = own(e
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap());
        let batch = (2..12)
            .map(|g| (row(&s, g, Some(1), None, Some(i128::from(g))), 1))
            .collect::<Vec<_>>();
        assert!(
            matches!(e.apply(Epoch(1),RelationId(1),&batch),Err(err) if err==if byte_mode{Error::ByteLimit}else{Error::WorkLimit})
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(own(e.output()), before);
        assert!(matches!(
            e.apply(Epoch(1), RelationId(1), &vec![(batch[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        ));
        let mut clean = OrderedAvgEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        let expect = own(clean
            .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
            .unwrap());
        assert_eq!(
            own(e
                .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                .unwrap()),
            expect
        );
    }
}
#[test]
fn multiple_input_filters_remain_fenced() {
    let s = schema();
    let predicate = Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let source = Plan::source(RelationId(1), s);
    let twice = Plan::filter(Plan::filter(source, predicate.clone()).unwrap(), predicate).unwrap();
    assert!(
        Plan::ordered_aggregates(
            twice,
            vec![],
            vec![AggregateSlot::AvgDecimal {
                field: FieldId(4),
                id: FieldId(5),
                name: "avg".into()
            }]
        )
        .is_err()
    );
}
