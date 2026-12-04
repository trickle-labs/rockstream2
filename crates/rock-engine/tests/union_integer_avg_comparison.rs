use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinAvgEngine, Limits};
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
        input_rows: 64,
        state_rows: 128,
        output_rows: 32,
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
fn setup(count_value: bool, grouped: bool) -> (Plan, Schema, Schema) {
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![f(4, LogicalType::BigInt), f(5, LogicalType::BigInt)]).unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), l.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "id".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(13),
                    name: "n".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap()
    };
    let j = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(4))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        if grouped { vec![FieldId(11)] } else { vec![] },
        vec![
            AggregateSlot::Count {
                field: FieldId(if count_value { 5 } else { 13 }),
                id: FieldId(14),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(5),
                id: FieldId(15),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    (p, l, r)
}
#[test]
fn union_wide_support_count_independence_and_retry() {
    let (p, l, r) = setup(false, false);
    let (bad, _, _) = setup(true, false);
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id), Value::Null]).unwrap();
    let right = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v)]).unwrap();
    let lv = vec![(left(1), i64::MAX), (left(2), i64::MAX)];
    let rv = vec![(right(i64::MIN), i64::MAX)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(
        matches!(e.output().iter().collect::<Vec<_>>().as_slice(),[(r,1)] if matches!(r.values(),[Value::BigInt(0),Value::Null]))
    );
    let out = e
        .apply_sources(Epoch(0), &[(RelationId(1), &lv), (RelationId(2), &rv)])
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string() && v.scale()==0)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), lv.clone()), (RelationId(2), rv.clone())]),
        refs(),
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string() && v.scale()==0)
    );
    let mut fail = JoinAvgEngine::new(&bad, limits()).unwrap();
    let before = fail
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        fail.apply_sources(Epoch(0), &[(RelationId(1), &lv), (RelationId(2), &rv)])
            .err(),
        Some(Error::Overflow)
    );
    assert_eq!(fail.epoch(), Epoch(0));
    assert_eq!(
        fail.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let empty = vec![];
    for id in [1, 2] {
        assert_eq!(
            fail.apply_sources(
                Epoch(0),
                &[
                    (RelationId(1), &vec![(left(id), -1)]),
                    (RelationId(2), &empty)
                ]
            )
            .err(),
            Some(Error::InvalidMultiplicity)
        );
    }
    assert_eq!(
        fail.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &empty),
                (RelationId(2), &vec![(right(i64::MIN), -1)])
            ]
        )
        .err(),
        Some(Error::InvalidMultiplicity)
    );
    let lsmall = vec![(left(1), 1)];
    let rsmall = vec![(right(i64::MIN), 1)];
    let out = fail
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &lsmall), (RelationId(2), &rsmall)],
        )
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(2),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string())));
}
#[test]
fn union_grouped_wide_integer_cancellation() {
    let (p, l, r) = setup(false, true);
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id), Value::Null]).unwrap();
    let right = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v)]).unwrap();
    let lv = vec![(left(1), i64::MAX), (left(2), i64::MAX)];
    let rv = vec![(right(i64::MIN), i64::MAX), (right(i64::MAX), i64::MAX)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let out = e
        .apply_sources(Epoch(0), &[(RelationId(1), &lv), (RelationId(2), &rv)])
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(1),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="-0.50000000000000000000" && v.scale()==20)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), lv), (RelationId(2), rv)]),
        refs(),
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(1),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="-0.50000000000000000000" && v.scale()==20)
    );
}
#[test]
fn union_integer_avg_scale_only_projected_replacement() {
    let s = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![f(3, LogicalType::BigInt)]).unwrap();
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
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let join = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let a = Plan::ordered_aggregates(
        join,
        vec![FieldId(11)],
        vec![AggregateSlot::AvgInteger {
            field: FieldId(12),
            id: FieldId(14),
            name: "a".into(),
        }],
    )
    .unwrap();
    let p = Plan::project(
        a,
        vec![Projection {
            id: FieldId(15),
            name: "a".into(),
            expr: Expr::Column(FieldId(14)),
        }],
    )
    .unwrap();
    let row = |v| Row::new(&s, vec![Value::BigInt(1), Value::BigInt(v)]).unwrap();
    let (one, two) = (row(1), row(2));
    let rr = vec![(Row::new(&r, vec![Value::BigInt(1)]).unwrap(), 1)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let initial = vec![(one.clone(), 9999), (two.clone(), 1)];
    e.apply_sources(Epoch(0), &[(RelationId(1), &initial), (RelationId(2), &rr)])
        .unwrap();
    let k = 99_999_999;
    let changes = vec![(one.clone(), 9999 * (k - 1)), (two.clone(), k - 1)];
    let empty = vec![];
    let out = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &changes), (RelationId(2), &empty)],
        )
        .unwrap();
    let mut seen = out
        .iter()
        .map(|(r, w)| {
            let [Value::Numeric(v)] = r.values() else {
                panic!()
            };
            (w, v.to_string(), v.scale())
        })
        .collect::<Vec<_>>();
    seen.sort();
    assert_eq!(
        seen,
        vec![
            (-1, "1.00010000000000000000".into(), 20),
            (1, "1.0001000000000000".into(), 16)
        ]
    );
    let src = Sources::from([
        (RelationId(1), vec![(one, 9999 * k), (two, k)]),
        (RelationId(2), rr),
    ]);
    let reference = evaluate_avg_representations(&p, &src, refs()).unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::Numeric(v)] if v.to_string()=="1.0001000000000000" && v.scale()==16)
    );
}
#[test]
fn lossy_union_roles_preserve_wide_contributions() {
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::BigInt),
        f(5, LogicalType::BigInt),
    ])
    .unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), l.clone()),
            vec![Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            }],
        )
        .unwrap()
    };
    let join = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(5),
                id: FieldId(12),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(4),
                id: FieldId(13),
                name: "a".into(),
            },
        ],
    )
    .unwrap();
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id)]).unwrap();
    let right = Row::new(
        &r,
        vec![Value::BigInt(1), Value::BigInt(i64::MIN), Value::Null],
    )
    .unwrap();
    let lv = vec![(left(1), i64::MAX), (left(2), i64::MAX)];
    let rv = vec![(right, i64::MAX)];
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let out = e
        .apply_sources(Epoch(0), &[(RelationId(1), &lv), (RelationId(2), &rv)])
        .unwrap();
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string() && v.scale()==0)));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), lv), (RelationId(2), rv)]),
        refs(),
    )
    .unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()==i64::MIN.to_string() && v.scale()==0)
    );
}
