use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 256,
        output_rows: 64,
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
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0)
}
#[test]
fn wide_filter_true_false_null_and_drain() {
    let d = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = (0..10)
        .map(|i| {
            (
                Row::new(&l, vec![Value::BigInt(7), Value::BigInt(i), Value::Null]).unwrap(),
                i64::MAX,
            )
        })
        .collect::<Vec<_>>();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(
                Decimal::new(d, 99_999_999_999_999_999_999_999_999_999_999_999_999).unwrap(),
            ),
        ],
    )
    .unwrap();
    for pred in [Value::Boolean(true), Value::Boolean(false), Value::Null] {
        let j = Plan::inner_join(
            Plan::source(RelationId(1), l.clone()),
            Plan::source(RelationId(2), r.clone()),
            vec![(FieldId(1), FieldId(4))],
        )
        .unwrap();
        let filtered = Plan::filter(
            j,
            Expr::Literal {
                value: pred.clone(),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let p = Plan::ordered_aggregates(
            filtered,
            vec![],
            vec![
                AggregateSlot::Count {
                    field: FieldId(3),
                    id: FieldId(6),
                    name: "count".into(),
                },
                AggregateSlot::AvgDecimal {
                    field: FieldId(5),
                    id: FieldId(7),
                    name: "avg".into(),
                },
            ],
        )
        .unwrap();
        assert!(matches!(
            JoinCountEngine::new(&p, limits()),
            Err(Error::UnsupportedPlan)
        ));
        let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert!(matches!(
            bag.first_key_value().unwrap().0.values(),
            [Value::BigInt(0), Value::Null]
        ));
        add(
            &mut bag,
            e.apply(Epoch(0), &left, &vec![(right.clone(), i64::MAX)])
                .unwrap(),
        );
        let (actual, w) = bag.first_key_value().unwrap();
        assert_eq!(*w, 1);
        assert_eq!(bag.len(), 1);
        if pred == Value::Boolean(true) {
            assert!(
                matches!(actual.values(),[Value::BigInt(0),Value::Numeric(v)] if v.scale()==0 && v.to_string()=="99999999999999999999999999999999999999")
            );
        } else {
            assert!(matches!(actual.values(), [Value::BigInt(0), Value::Null]));
        }
        let reference = evaluate_avg_representations(
            &p,
            &Sources::from([
                (RelationId(1), left.clone()),
                (RelationId(2), vec![(right.clone(), i64::MAX)]),
            ]),
            refs(),
        )
        .unwrap();
        let (rr, rw) = reference.first_key_value().unwrap();
        assert_eq!(*rw, 1);
        assert_eq!(
            format!("{:?}", rr.values()),
            format!("{:?}", actual.values())
        );
        let drain = left.iter().map(|(r, _)| (r.clone(), -i64::MAX)).collect();
        add(
            &mut bag,
            e.apply(Epoch(1), &drain, &vec![(right.clone(), -i64::MAX)])
                .unwrap(),
        );
        assert!(matches!(
            bag.first_key_value().unwrap().0.values(),
            [Value::BigInt(0), Value::Null]
        ));
    }
}

#[test]
fn mixed_filter_masks_errors_preserves_scales_and_retries() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::BigInt),
        field(6, LogicalType::Decimal(d)),
        field(7, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = |g, flag| Row::new(&l, vec![Value::BigInt(g), Value::BigInt(g), flag]).unwrap();
    let right = |g, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(g),
                Value::BigInt(1),
                Value::Decimal(Decimal::new(d, v).unwrap()),
                if v == 1 {
                    Value::Null
                } else {
                    Value::Decimal(Decimal::new(d, 5).unwrap())
                },
            ],
        )
        .unwrap()
    };
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(3))),
            Box::new(lit(1)),
        )),
        Box::new(Expr::Column(FieldId(5))),
    );
    let filtered = Plan::filter(j, pred).unwrap();
    let agg = Plan::ordered_aggregates(
        filtered,
        vec![FieldId(2)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(8),
                name: "count".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(6),
                id: FieldId(9),
                name: "avg".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(7),
                id: FieldId(10),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let p = Plan::project(
        agg,
        vec![Projection {
            id: FieldId(11),
            name: "avg".into(),
            expr: Expr::Column(FieldId(9)),
        }],
    )
    .unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let a = left(1, Value::BigInt(1));
    let b = left(2, Value::BigInt(1));
    let null = left(3, Value::Null);
    let no = left(3, Value::BigInt(-1));
    let bad = left(9, Value::BigInt(i64::MAX));
    let phantom = left(8, Value::Null);
    let bad_right = right(9, 1);
    let phantom_right = right(8, 1);
    let k = 99_999_999i64;
    let ls = vec![
        (a.clone(), 1),
        (b.clone(), k),
        (null, 1),
        (no, 1),
        (bad.clone(), 1),
    ];
    let rs = vec![
        (right(1, 1), 9999),
        (right(1, 2), 1),
        (right(2, 1), 9999),
        (right(2, 2), 1),
        (right(3, 1), 1),
    ];
    add(&mut bag, e.apply(Epoch(0), &ls, &rs).unwrap());
    let raw = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!()
                };
                (n.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        raw(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
    let check = |bag: &BTreeMap<AvgRow, i64>, ls: Vec<(Row, i64)>, rs: Vec<(Row, i64)>| {
        let refbag = evaluate_avg_representations(
            &p,
            &Sources::from([(RelationId(1), ls), (RelationId(2), rs)]),
            refs(),
        )
        .unwrap();
        let rendered = refbag
            .iter()
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!()
                };
                (n.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(rendered, raw(bag))
    };
    check(&bag, ls.clone(), rs.clone());
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(phantom, -1)],
            &vec![(bad_right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![],
            &vec![(phantom_right, -1), (bad_right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(bad_right.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let delta = e
        .apply(Epoch(1), &vec![(a.clone(), k - 1)], &vec![])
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
        raw(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2)])
    );
    let mut now = ls.clone();
    now[0].1 = k;
    check(&bag, now, rs);
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(bad_right, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}
