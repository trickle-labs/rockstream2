use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn schemas() -> (Schema, Schema, DecimalType) {
    let d = DecimalType::new(8, 2).unwrap();
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::Boolean),
        ])
        .unwrap(),
        Schema::new(vec![
            field(3, LogicalType::BigInt),
            field(4, LogicalType::Decimal(d)),
        ])
        .unwrap(),
        d,
    )
}
fn plan(l: &Schema, r: &Schema) -> Plan {
    let left = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Column(FieldId(2)),
    )
    .unwrap();
    let j = Plan::inner_join(
        left,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    Plan::sum_decimal(j, vec![], FieldId(4), FieldId(5), "sum".into()).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn raw(p: &Plan, n: Option<i128>) -> Row {
    Row::new(
        p.schema(),
        vec![n.map_or(Value::Null, |v| {
            Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap())
        })],
    )
    .unwrap()
}
#[test]
fn source_filter_retains_physical_rows_and_atomic_retry() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let a = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(true)]).unwrap();
    let x = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(false)]).unwrap();
    let nul = Row::new(&l, vec![Value::BigInt(7), Value::Null]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(raw(&p, None), 1)]);
    let src = Sources::from([
        (
            RelationId(1),
            vec![(a.clone(), 2), (x.clone(), 1), (nul.clone(), 1)],
        ),
        (RelationId(2), vec![(b.clone(), 3)]),
    ]);
    let want = BTreeMap::from([(raw(&p, Some(1200)), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &src,
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        want
    );
    let delta = e
        .apply(
            Epoch(0),
            &vec![(a.clone(), 2), (x.clone(), 1), (nul.clone(), 1)],
            &vec![(b.clone(), 3)],
        )
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(raw(&p, None), -1)));
    assert!(delta.contains(&(raw(&p, Some(1200)), 1)));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(x.clone(), -2)], &vec![(b.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let delta = e
        .apply(
            Epoch(1),
            &vec![(x.clone(), -1), (nul, -1)],
            &vec![(b.clone(), -1)],
        )
        .unwrap();
    assert!(delta.contains(&(raw(&p, Some(1200)), -1)));
    assert!(delta.contains(&(raw(&p, Some(800)), 1)));
    assert_eq!(
        e.apply(Epoch(2), &vec![(x, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn excluded_maximum_weight_pair_never_contributes_and_remains_retractable() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let excluded = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(false)]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    assert!(
        e.apply(
            Epoch(0),
            &vec![(excluded.clone(), m)],
            &vec![(right.clone(), m)]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(excluded.clone(), -m)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(2), &vec![], &vec![(right, -m)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn source_predicates_preflight_unmatched_rows_and_validate_both_sources() {
    for filtered_left in [true, false] {
        let l = Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
        ])
        .unwrap();
        let d = DecimalType::new(8, 2).unwrap();
        let r = Schema::new(vec![
            field(3, LogicalType::BigInt),
            field(4, LogicalType::BigInt),
            field(5, LogicalType::Decimal(d)),
        ])
        .unwrap();
        let zero = || Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        };
        let one = || Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        };
        let predicate = || {
            Expr::Greater(
                Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(if filtered_left { 2 } else { 4 }))),
                    Box::new(one()),
                )),
                Box::new(zero()),
            )
        };
        let left = Plan::source(RelationId(1), l.clone());
        let right = Plan::source(RelationId(2), r.clone());
        let left = if filtered_left {
            Plan::filter(left, predicate()).unwrap()
        } else {
            left
        };
        let right = if filtered_left {
            right
        } else {
            Plan::filter(right, predicate()).unwrap()
        };
        let j = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(3))]).unwrap();
        let p = Plan::sum_decimal(j, vec![], FieldId(5), FieldId(6), "sum".into()).unwrap();
        let lv = Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(if filtered_left { i64::MAX } else { 1 }),
            ],
        )
        .unwrap();
        let rv = Row::new(
            &r,
            vec![
                Value::BigInt(2),
                Value::BigInt(if filtered_left { 1 } else { i64::MAX }),
                Value::Decimal(Decimal::new(d, 100).unwrap()),
            ],
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        assert_eq!(
            e.apply(Epoch(0), &vec![(lv.clone(), 1)], &vec![(rv.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
        let (left_delta, right_delta) = if filtered_left {
            (vec![(lv.clone(), 1)], vec![(rv.clone(), -1)])
        } else {
            (vec![(lv.clone(), -1)], vec![(rv.clone(), 1)])
        };
        assert_eq!(
            e.apply(Epoch(0), &left_delta, &right_delta),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(0));
    }
}

#[test]
fn included_maximum_weight_pair_uses_wide_sum_and_retracts() {
    let (l, r, d) = schemas();
    let p = plan(&l, &r);
    let a = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(true)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    let delta = e
        .apply(Epoch(0), &vec![(a.clone(), m)], &vec![(b.clone(), m)])
        .unwrap();
    assert!(delta.iter().any(|(row,w)| *w==1 && matches!(row.values(),[Value::Numeric(n)] if n.to_string()=="170141183460469231694793815568465002498.00")));
    let delta = e.apply(Epoch(1), &vec![(a, -m)], &vec![(b, -m)]).unwrap();
    assert!(delta.contains(&(raw(&p, None), 1)));
}

#[test]
fn prefix_preserving_filter_and_projection_chain_reuses_raw_identity() {
    use rock_algebra::Projection;
    let (l, r, d) = schemas();
    let src = Plan::source(RelationId(1), l.clone());
    let f = Plan::filter(src, Expr::Column(FieldId(2))).unwrap();
    let rename = Plan::project(
        f,
        vec![
            Projection {
                id: FieldId(10),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(11),
                name: "active".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(12),
                name: "extra".into(),
                expr: Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean,
                },
            },
        ],
    )
    .unwrap();
    let f = Plan::filter(rename, Expr::Column(FieldId(12))).unwrap();
    let p = Plan::project(
        f,
        vec![
            Projection {
                id: FieldId(20),
                name: "k".into(),
                expr: Expr::Column(FieldId(10)),
            },
            Projection {
                id: FieldId(21),
                name: "active".into(),
                expr: Expr::Column(FieldId(11)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(
        p,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(20), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![], FieldId(4), FieldId(30), "sum".into()).unwrap();
    let a = Row::new(&l, vec![Value::BigInt(7), Value::Boolean(true)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let delta = e
        .apply(Epoch(0), &vec![(a.clone(), 2)], &vec![(b.clone(), 3)])
        .unwrap();
    assert!(delta.contains(&(raw(&p, Some(1200)), 1)));
    let want = BTreeMap::from([(raw(&p, Some(1200)), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 2)]),
                (RelationId(2), vec![(b, 3)])
            ]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        want
    );
    assert!(
        e.apply(Epoch(1), &vec![(a, -2)], &vec![])
            .unwrap()
            .contains(&(raw(&p, None), 1))
    );
}

#[test]
fn grouped_filtered_history_matches_independent_raw_cuts() {
    let d = DecimalType::new(8, 2).unwrap();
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
    let zero = Expr::Literal {
        value: Value::BigInt(0),
        data_type: LogicalType::BigInt,
    };
    let f = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(zero)),
    )
    .unwrap();
    let j = Plan::inner_join(
        f,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![FieldId(2)], FieldId(5), FieldId(7), "sum".into()).unwrap();
    let left = |k, g, flag: Option<i64>| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(g),
                flag.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let right = |k, v: Option<i128>, other: i128| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                v.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                Value::Decimal(Decimal::new(d, other).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, x, u, b, c) = (
        left(1, 10, Some(1)),
        left(1, 20, Some(0)),
        left(2, 30, None),
        left(2, 40, Some(1)),
        left(1, 30, Some(1)),
    );
    let (q, n, t, v) = (
        right(1, Some(250), 900),
        right(1, None, 800),
        right(2, Some(-125), 700),
        right(1, Some(-100), 900),
    );
    let expected = |values: Vec<(i64, Option<i128>)>| -> BTreeMap<Row, i64> {
        values
            .into_iter()
            .map(|(g, sum)| {
                (
                    Row::new(
                        p.schema(),
                        vec![
                            Value::BigInt(g),
                            sum.map_or(Value::Null, |v| {
                                Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap())
                            }),
                        ],
                    )
                    .unwrap(),
                    1,
                )
            })
            .collect()
    };
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::<Row, i64>::new();
    let apply = |bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]| {
        for (row, w) in delta {
            *bag.entry(row.clone()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
    };
    assert!(e.output().is_empty());
    let delta = e
        .apply(
            Epoch(0),
            &vec![
                (a.clone(), 2),
                (x.clone(), 1),
                (u.clone(), 1),
                (b.clone(), 1),
            ],
            &vec![(q.clone(), 1), (n.clone(), 1), (t.clone(), 1)],
        )
        .unwrap();
    apply(&mut bag, delta);
    assert_eq!(bag, expected(vec![(10, Some(500)), (40, Some(-125))]));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(x.clone(), -2)], &vec![(q.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let delta = e
        .apply(
            Epoch(1),
            &vec![(a, -2), (c.clone(), 1), (x, -1), (u, -1)],
            &vec![(q, -1), (v.clone(), 1)],
        )
        .unwrap();
    apply(&mut bag, delta);
    assert_eq!(bag, expected(vec![(30, Some(-100)), (40, Some(-125))]));
    let delta = e
        .apply(Epoch(2), &vec![(b, -1)], &vec![(v, -1), (t, -1)])
        .unwrap();
    apply(&mut bag, delta);
    assert_eq!(bag, expected(vec![(30, None)]));
    let delta = e.apply(Epoch(3), &vec![(c, -1)], &vec![(n, -1)]).unwrap();
    apply(&mut bag, delta);
    assert!(bag.is_empty());
}

#[test]
fn filtered_sum_still_fences_lossy_roles() {
    use rock_algebra::{PlanError, Projection};
    let (l, r, _) = schemas();
    let dropped = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![Projection {
            id: FieldId(10),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let filtered = Plan::filter(
        dropped,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let j = Plan::inner_join(
        filtered,
        Plan::source(RelationId(2), r),
        vec![(FieldId(10), FieldId(3))],
    )
    .unwrap();
    assert!(matches!(
        Plan::sum_decimal(j, vec![], FieldId(4), FieldId(7), "sum".into()),
        Err(PlanError::WrongExpressionType)
    ));
}
