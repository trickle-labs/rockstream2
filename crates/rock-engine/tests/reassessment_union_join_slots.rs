//! Independent fixture Q2: branch-filtered repeated source UNION joined to r.
use rock_algebra::{
    AggregateSlot, Expr, Plan, PlanError, Projection, ReferenceLimits, Sources, evaluate,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
#[test]
fn independently_specified_union_join_count_sum_cuts() {
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(ty)),
        field(4, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![field(5, "k", LogicalType::BigInt)]).unwrap();
    let source = || Plan::source(RelationId(1), s.clone());
    let role = |predicate| {
        let filtered = Plan::filter(source(), predicate).unwrap();
        Plan::project(
            filtered,
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "x".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(13),
                    name: "amount".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap()
    };
    let u = Plan::union_all(
        role(Expr::Column(FieldId(4))),
        role(Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(0)),
        )),
    )
    .unwrap();
    let j = Plan::inner_join(
        u,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(5))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(11)],
        vec![
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(12))),
                    Box::new(lit(1)),
                )),
                id: FieldId(20),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(13),
                id: FieldId(21),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    assert!(e.output().is_empty());
    let row = |k, x, cents, enabled| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                x,
                Value::Decimal(Decimal::new(ty, cents).unwrap()),
                enabled,
            ],
        )
        .unwrap()
    };
    let a = row(1, Value::BigInt(1), 200, Value::Boolean(true));
    let b = row(2, Value::BigInt(4), 500, Value::Boolean(true));
    let null = row(1, Value::Null, 300, Value::Boolean(true));
    let z = row(1, Value::BigInt(0), 400, Value::Boolean(true));
    let rr = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let batch1 = vec![(a.clone(), 1), (b.clone(), 1)];
    let right1 = vec![(rr.clone(), 1)];
    let expected = |count, cents: i64| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(1),
                Value::BigInt(count),
                Value::Numeric(ScaledNumeric::new(cents.into(), 2).unwrap()),
            ],
        )
        .unwrap()
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let check = |left, right, out| {
        assert_eq!(
            evaluate(
                &p,
                &Sources::from([(RelationId(1), left), (RelationId(2), right)]),
                refs
            )
            .unwrap(),
            BTreeMap::from([(out, 1)])
        )
    };
    assert!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
            refs
        )
        .unwrap()
        .is_empty()
    );
    let d = e
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &batch1), (RelationId(2), &right1)],
        )
        .unwrap();
    assert_eq!(d.len(), 1);
    let (out, w) = &d[0];
    assert_eq!(*w, 1);
    assert!(
        matches!(out.values(),[Value::BigInt(1),Value::BigInt(2),Value::Numeric(v)] if v.to_string()=="4.00")
    );
    check(batch1.clone(), right1.clone(), expected(2, 400i64));
    let left2 = vec![(a.clone(), -1), (null.clone(), 1)];
    let right2 = vec![(rr.clone(), 1)];
    let d = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &left2), (RelationId(2), &right2)],
        )
        .unwrap();
    assert_eq!(d.len(), 2);
    assert!(d.iter().any(|(out,w)|*w==1 && matches!(out.values(),[Value::BigInt(1),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="6.00")));
    check(
        vec![(b.clone(), 1), (null.clone(), 1)],
        vec![(rr.clone(), 2)],
        expected(0, 600i64),
    );
    let before = e.output().to_vec();
    let invalid = vec![(row(1, Value::BigInt(7), 100, Value::Boolean(true)), -1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[(RelationId(1), &invalid), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let bad = row(1, Value::BigInt(i64::MAX), 400, Value::Boolean(true));
    let bad_change = vec![(null.clone(), -1), (bad.clone(), 1)];
    let right_change = vec![(rr.clone(), 1)];
    let invalid_right = vec![(rr.clone(), -3)];
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[
                (RelationId(1), &bad_change),
                (RelationId(2), &invalid_right)
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[(RelationId(1), &bad_change), (RelationId(2), &right_change)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), before);
    let missing = vec![(bad, -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[(RelationId(1), &missing), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let left3 = vec![(null, -1), (z.clone(), 1)];
    let d = e
        .apply_sources(
            Epoch(2),
            &[(RelationId(1), &left3), (RelationId(2), &right_change)],
        )
        .unwrap();
    assert!(d.contains(&(expected(0, 600i64), -1)) && d.contains(&(expected(3, 1200i64), 1)));
    check(
        vec![(b.clone(), 1), (z.clone(), 1)],
        vec![(rr.clone(), 3)],
        expected(3, 1200i64),
    );
    let drain_l = vec![(b, -1), (z, -1)];
    let drain_r = vec![(rr, -3)];
    assert_eq!(
        e.apply_sources(
            Epoch(3),
            &[(RelationId(1), &drain_l), (RelationId(2), &drain_r)]
        )
        .unwrap(),
        &[(expected(3, 1200i64), -1)]
    );

    // Fixed output ceiling rejects only after the join producer has prepared
    // the two affected groups. Both physical inputs remain retryable.
    let limits = Limits {
        output_rows: 1,
        ..limits
    };
    let mut tested = JoinCountEngine::new(&p, limits).unwrap();
    let mut clean = JoinCountEngine::new(&p, limits).unwrap();
    let make_left = |k| row(k, Value::BigInt(1), 200, Value::Boolean(true));
    let make_right = |k| Row::new(&r, vec![Value::BigInt(k)]).unwrap();
    let output = |k| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(k),
                Value::BigInt(2),
                Value::Numeric(ScaledNumeric::new(400.into(), 2).unwrap()),
            ],
        )
        .unwrap()
    };
    let seed_left = vec![(make_left(10), 1)];
    let seed_right = vec![(make_right(10), 1)];
    assert_eq!(
        tested
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_left), (RelationId(2), &seed_right)]
            )
            .unwrap(),
        &[(output(10), 1)]
    );
    clean
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &seed_left), (RelationId(2), &seed_right)],
        )
        .unwrap();
    let before = tested.output().to_vec();
    let rejected_left = vec![(make_left(20), 1), (make_left(21), 1)];
    let rejected_right = vec![(make_right(20), 1), (make_right(21), 1)];
    assert_eq!(
        tested.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &rejected_left),
                (RelationId(2), &rejected_right)
            ]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(tested.epoch(), Epoch(1));
    assert_eq!(tested.output(), before);
    let empty = vec![];
    for key in [20, 21] {
        let absent_left = vec![(make_left(key), -1)];
        let absent_right = vec![(make_right(key), -1)];
        assert_eq!(
            tested.apply_sources(
                Epoch(1),
                &[(RelationId(1), &absent_left), (RelationId(2), &empty)]
            ),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            tested.apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &absent_right)]
            ),
            Err(Error::InvalidMultiplicity)
        );
    }
    let retry_left = vec![(make_left(30), 1)];
    let retry_right = vec![(make_right(30), 1)];
    let actual = tested
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &retry_left), (RelationId(2), &retry_right)],
        )
        .unwrap()
        .to_vec();
    assert_eq!(actual, vec![(output(30), 1)]);
    assert_eq!(
        actual,
        clean
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &retry_left), (RelationId(2), &retry_right)]
            )
            .unwrap()
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(make_left(10), 1), (make_left(30), 1)]),
                (
                    RelationId(2),
                    vec![(make_right(10), 1), (make_right(30), 1)]
                )
            ]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(output(10), 1), (output(30), 1)])
    );
    let remove_left = vec![(make_left(30), -1)];
    let remove_right = vec![(make_right(30), -1)];
    assert_eq!(
        tested
            .apply_sources(
                Epoch(2),
                &[
                    (RelationId(1), &remove_left),
                    (RelationId(2), &remove_right)
                ]
            )
            .unwrap(),
        &[(output(30), -1)]
    );
    assert_eq!(
        tested.output(),
        clean
            .apply_sources(
                Epoch(2),
                &[
                    (RelationId(1), &remove_left),
                    (RelationId(2), &remove_right)
                ]
            )
            .unwrap()
    );
}

#[test]
fn lossy_repeated_roles_keep_wide_null_count_and_zero_sum() {
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(ty)),
        field(4, "tag", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![field(5, "k", LogicalType::BigInt)]).unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), s.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "x".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(13),
                    name: "amount".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap()
    };
    let join = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::project(
            Plan::source(RelationId(2), r.clone()),
            vec![Projection {
                id: FieldId(15),
                name: "rk".into(),
                expr: Expr::Column(FieldId(5)),
            }],
        )
        .unwrap(),
        vec![(FieldId(11), FieldId(15))],
    )
    .unwrap();
    let over = vec![
        AggregateSlot::CountExpr {
            expr: Box::new(Expr::Column(FieldId(12))),
            id: FieldId(20),
            name: "c".into()
        };
        4097
    ];
    assert!(matches!(
        Plan::ordered_aggregates(join.clone(), vec![], over),
        Err(PlanError::ResourceLimit)
    ));
    assert!(matches!(
        Plan::ordered_aggregates(
            join.clone(),
            vec![],
            vec![AggregateSlot::AvgDecimal {
                field: FieldId(13),
                id: FieldId(20),
                name: "avg".into()
            }]
        ),
        Err(PlanError::WrongExpressionType)
    ));
    let plan = Plan::ordered_aggregates(
        join,
        vec![FieldId(11)],
        vec![
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(12))),
                    Box::new(lit(1)),
                )),
                id: FieldId(20),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(13),
                id: FieldId(21),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let physical = |tag, cents| {
        Row::new(
            &s,
            vec![
                Value::BigInt(1),
                Value::Null,
                Value::Decimal(Decimal::new(ty, cents).unwrap()),
                Value::BigInt(tag),
            ],
        )
        .unwrap()
    };
    let a = physical(1, 100);
    let b = physical(2, 100);
    let c = physical(3, -100);
    let d = physical(4, -100);
    let rr = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let l = vec![
        (a.clone(), i64::MAX),
        (b.clone(), i64::MAX),
        (c.clone(), i64::MAX),
        (d.clone(), i64::MAX),
    ];
    let right = vec![(rr.clone(), i64::MAX)];
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(0),
            Value::Numeric(ScaledNumeric::new(0.into(), 2).unwrap()),
        ],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&plan, limits).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &l), (RelationId(2), &right)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), l), (RelationId(2), right)]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    let drain_l = vec![
        (a, -i64::MAX),
        (b, -i64::MAX),
        (c, -i64::MAX),
        (d, -i64::MAX),
    ];
    let drain_r = vec![(rr, -i64::MAX)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &drain_l), (RelationId(2), &drain_r)]
        )
        .unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn shared_right_source_computed_roles_repeated_slots_and_filter() {
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let role = |source| {
        Plan::project(
            Plan::source(RelationId(source), s.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "x".into(),
                    expr: Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(lit(1))),
                },
                Projection {
                    id: FieldId(13),
                    name: "amount".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap()
    };
    let join = Plan::inner_join(
        Plan::union_all(role(1), role(2)).unwrap(),
        Plan::source(RelationId(1), s.clone()),
        vec![(FieldId(11), FieldId(1))],
    )
    .unwrap();
    let filtered = Plan::filter(
        join,
        Expr::Greater(Box::new(Expr::Column(FieldId(12))), Box::new(lit(2))),
    )
    .unwrap();
    let count = |id| AggregateSlot::CountExpr {
        expr: Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(12))),
            Box::new(lit(1)),
        )),
        id: FieldId(id),
        name: format!("c{id}"),
    };
    let plan = Plan::ordered_aggregates(
        filtered,
        vec![FieldId(11)],
        vec![
            AggregateSlot::SumDecimal {
                field: FieldId(13),
                id: FieldId(20),
                name: "s".into(),
            },
            count(21),
            count(22),
        ],
    )
    .unwrap();
    let row = |x, cents| {
        Row::new(
            &s,
            vec![
                Value::BigInt(1),
                Value::BigInt(x),
                Value::Decimal(Decimal::new(ty, cents).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1, 100);
    let b = row(2, 200);
    let c = row(3, 300);
    let out = |n, cents: i64| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(1),
                Value::Numeric(ScaledNumeric::new(cents.into(), 2).unwrap()),
                Value::BigInt(n),
                Value::BigInt(n),
            ],
        )
        .unwrap()
    };
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&plan, limits).unwrap();
    let first = vec![(a.clone(), 1)];
    let second = vec![(b.clone(), 1)];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &first), (RelationId(2), &second)]
        )
        .unwrap(),
        &[(out(1, 200), 1)]
    );
    let ca = vec![(a.clone(), 1)];
    let cb = vec![(b, -1), (c.clone(), 1)];
    let delta = e
        .apply_sources(Epoch(1), &[(RelationId(1), &ca), (RelationId(2), &cb)])
        .unwrap();
    assert!(delta.contains(&(out(1, 200), -1)) && delta.contains(&(out(2, 600), 1)));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(a, 2)]), (RelationId(2), vec![(c, 1)])]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(out(2, 600), 1)])
    );
}
