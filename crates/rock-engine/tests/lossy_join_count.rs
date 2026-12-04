//! Independent batch/raw and incremental lossy join COUNT cuts.
use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt, false),
            field(2, LogicalType::BigInt, false),
            field(3, LogicalType::BigInt, true),
        ])
        .unwrap(),
        Schema::new(vec![field(21, LogicalType::BigInt, false)]).unwrap(),
    )
}
fn left(s: &Schema, id: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn join(l: &Schema, r: &Schema) -> Plan {
    let role = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    Plan::inner_join(
        role,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap()
}
fn count(l: &Schema, r: &Schema, grouped: bool, expr: Option<Expr>) -> Plan {
    Plan::count(
        join(l, r),
        if grouped { vec![FieldId(11)] } else { vec![] },
        expr,
        FieldId(30),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn result(p: &Plan, g: Option<i64>, n: i64) -> Row {
    let mut values = Vec::new();
    if let Some(g) = g {
        values.push(Value::BigInt(g));
    }
    values.push(Value::BigInt(n));
    Row::new(p.schema(), values).unwrap()
}
fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, n) in delta {
        *bag.entry(row.clone()).or_default() += n;
    }
    bag.retain(|_, n| *n != 0);
}
fn snapshot(
    p: &Plan,
    l: Vec<(Row, i64)>,
    r: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
        refs(),
    )
}
#[test]
fn grouped_and_scalar_raw_preimages_have_independent_complete_cuts() {
    let (l, r) = schemas();
    let a = left(&l, 10, Some(2));
    let b = left(&l, 11, Some(2));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    for grouped in [false, true] {
        let p = count(&l, &r, grouped, Some(Expr::Column(FieldId(12))));
        let group = grouped.then_some(7);
        for (ls, rs, n) in [
            (vec![], vec![], 0),
            (
                vec![(a.clone(), 1), (b.clone(), 1)],
                vec![(y.clone(), 2)],
                4,
            ),
            (vec![(b.clone(), 1)], vec![(y.clone(), 1)], 1),
            (vec![], vec![(y.clone(), 1)], 0),
        ] {
            let expected = if grouped && n == 0 {
                BTreeMap::new()
            } else {
                BTreeMap::from([(result(&p, group, n), 1)])
            };
            assert_eq!(snapshot(&p, ls, rs).unwrap(), expected);
        }
    }
}
#[test]
fn three_max_squared_null_support_is_present_but_count_star_overflows() {
    let (l, r) = schemas();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let ls = (1..=3)
        .map(|id| (left(&l, id, None), i64::MAX))
        .collect::<Vec<_>>();
    let rs = vec![(y, i64::MAX)];
    let expr = count(&l, &r, true, Some(Expr::Column(FieldId(12))));
    let star = count(&l, &r, true, None);
    assert_eq!(
        snapshot(&expr, ls.clone(), rs.clone()).unwrap(),
        BTreeMap::from([(result(&expr, Some(7), 0), 1)])
    );
    assert_eq!(snapshot(&star, ls, rs), Err(EvaluationError::Overflow));
}
#[test]
fn canceled_join_snapshot_masks_phantom_count_argument_but_surviving_row_errors() {
    let (l, r) = schemas();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = count(&l, &r, false, Some(plus));
    let a = left(&l, 10, Some(i64::MAX));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let zero = BTreeMap::from([(result(&p, None, 0), 1)]);
    assert_eq!(snapshot(&p, vec![], vec![(y.clone(), 1)]).unwrap(), zero);
    assert_eq!(snapshot(&p, vec![(a.clone(), 1)], vec![]).unwrap(), zero);
    assert_eq!(
        snapshot(&p, vec![(a, 1)], vec![(y, 1)]),
        Err(EvaluationError::Overflow)
    );
}

#[test]
fn actual_grouped_and_ungrouped_preimage_cuts_with_retry() {
    let (l, r) = schemas();
    let a = left(&l, 10, Some(2));
    let b = left(&l, 11, Some(2));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    for grouped in [false, true] {
        let p = count(&l, &r, grouped, Some(Expr::Column(FieldId(12))));
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let group = grouped.then_some(7);
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert_eq!(bag, snapshot(&p, vec![], vec![]).unwrap());
        add(
            &mut bag,
            e.apply(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 1)],
                &vec![(y.clone(), 2)],
            )
            .unwrap(),
        );
        assert_eq!(bag, BTreeMap::from([(result(&p, group, 4), 1)]));
        assert_eq!(
            bag,
            snapshot(
                &p,
                vec![(a.clone(), 1), (b.clone(), 1)],
                vec![(y.clone(), 2)]
            )
            .unwrap()
        );
        add(
            &mut bag,
            e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(y.clone(), -1)])
                .unwrap(),
        );
        assert_eq!(bag, BTreeMap::from([(result(&p, group, 1), 1)]));
        assert_eq!(
            bag,
            snapshot(&p, vec![(b.clone(), 1)], vec![(y.clone(), 1)]).unwrap()
        );
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(2), &vec![(a.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(e.output(), before);
        add(
            &mut bag,
            e.apply(Epoch(2), &vec![(b.clone(), -1)], &vec![]).unwrap(),
        );
        let expected = if grouped {
            BTreeMap::new()
        } else {
            BTreeMap::from([(result(&p, group, 0), 1)])
        };
        assert_eq!(bag, expected);
        assert_eq!(bag, snapshot(&p, vec![], vec![(y.clone(), 1)]).unwrap());
    }
}

#[test]
fn actual_three_max_squared_null_support_and_count_star_rollback() {
    let (l, r) = schemas();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let rows: Vec<_> = (1..=3).map(|i| (left(&l, i, None), i64::MAX)).collect();
    let p = count(&l, &r, true, Some(Expr::Column(FieldId(12))));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), &rows, &vec![(y.clone(), i64::MAX)])
            .unwrap(),
        &[(result(&p, Some(7), 0), 1)]
    );
    assert_eq!(
        snapshot(&p, rows.clone(), vec![(y.clone(), i64::MAX)]).unwrap(),
        BTreeMap::from([(result(&p, Some(7), 0), 1)])
    );
    let removed = rows.iter().map(|(row, n)| (row.clone(), -*n)).collect();
    assert_eq!(
        e.apply(Epoch(1), &removed, &vec![]).unwrap(),
        &[(result(&p, Some(7), 0), -1)]
    );
    let star = count(&l, &r, true, None);
    let mut e = JoinCountEngine::new(&star, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &rows, &vec![(y.clone(), i64::MAX)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), &vec![(rows[0].0.clone(), 1)], &vec![(y, 1)])
            .unwrap(),
        &[(result(&star, Some(7), 1), 1)]
    );
}

#[test]
fn actual_phantom_argument_is_skipped_but_surviving_row_errors() {
    let (l, r) = schemas();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = count(&l, &r, false, Some(plus));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let a = left(&l, 10, Some(i64::MAX));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    assert_eq!(e.output(), &[(result(&p, None, 0), 1)]);
    assert!(
        e.apply(Epoch(0), &vec![], &vec![(y.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(a.clone(), 1)], &vec![(y.clone(), -1)])
            .unwrap()
            .is_empty()
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(y.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), before);
    let good = left(&l, 11, Some(2));
    assert_eq!(
        e.apply(Epoch(2), &vec![(a, -1), (good, 1)], &vec![(y, 1)])
            .unwrap(),
        &[(result(&p, None, 0), -1), (result(&p, None, 1), 1)]
    );
}

#[test]
fn projected_groups_collide_and_retract_independently() {
    let (l, r) = schemas();
    let grouped = count(&l, &r, true, Some(Expr::Column(FieldId(12))));
    let p = Plan::project(
        grouped,
        vec![Projection {
            id: FieldId(40),
            name: "n".into(),
            expr: Expr::Column(FieldId(30)),
        }],
    )
    .unwrap();
    let a = left(&l, 1, Some(2));
    let b = Row::new(
        &l,
        vec![Value::BigInt(8), Value::BigInt(2), Value::BigInt(2)],
    )
    .unwrap();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let z = Row::new(&r, vec![Value::BigInt(8)]).unwrap();
    let out = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1), (b.clone(), 1)],
            &vec![(y.clone(), 1), (z.clone(), 1)]
        )
        .unwrap(),
        &[(out.clone(), 2)]
    );
    assert_eq!(
        snapshot(
            &p,
            vec![(a.clone(), 1), (b.clone(), 1)],
            vec![(y, 1), (z.clone(), 1)]
        )
        .unwrap(),
        BTreeMap::from([(out.clone(), 2)])
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![]).unwrap(),
        &[(out.clone(), -1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(a, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(
        e.apply(Epoch(2), &vec![(b, -1)], &vec![(z, -1)]).unwrap(),
        &[(out, -1)]
    );
}

#[test]
fn post_join_filter_masks_count_argument_and_phantom_rows() {
    let (l, r) = schemas();
    let j = join(&l, &r);
    let filtered = Plan::filter(
        j,
        Expr::Greater(
            Box::new(Expr::Column(FieldId(12))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(i64::MAX),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = Plan::count(filtered, vec![], Some(plus), FieldId(30), "n".into()).unwrap();
    let bad = left(&l, 1, Some(1));
    let masked = left(&l, 2, Some(-1));
    let unknown = left(&l, 3, None);
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(result(&p, None, 0), 1)]);
    assert!(
        e.apply(
            Epoch(0),
            &vec![(masked, 1), (unknown, 1)],
            &vec![(y.clone(), 1)]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(bad, 1)], &vec![(y.clone(), -1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(y, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn fixed_limits_preserve_established_group_and_retry() {
    let (l, r) = schemas();
    let p = Plan::count(
        join(&l, &r),
        vec![FieldId(12)],
        None,
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let a = left(&l, 1, Some(2));
    let b = left(&l, 2, Some(3));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let seed_l = vec![(a.clone(), 1)];
    let seed_r = vec![(y, 1)];
    let small = vec![(b.clone(), 1)];
    let empty = vec![];
    let big: Vec<_> = (0..16)
        .map(|i| (left(&l, 100 + i, Some(i + 10)), 1))
        .collect();
    for kind in 0..4 {
        let bound = |n| {
            let mut lim = limits();
            lim.work = 2_000_000_000;
            lim.bytes = 100_000_000;
            match kind {
                0 => lim.work = n,
                1 => lim.bytes = n,
                2 => lim.state_rows = n,
                _ => lim.output_rows = n,
            };
            lim
        };
        let fits = |n| {
            let Ok(mut e) = JoinCountEngine::new(&p, bound(n)) else {
                return false;
            };
            e.apply(Epoch(0), &seed_l, &seed_r).is_ok()
                && e.apply(Epoch(1), &small, &empty).is_ok()
                && e.apply(Epoch(2), &vec![(b.clone(), -1)], &empty).is_ok()
                && e.apply(Epoch(3), &vec![(a.clone(), -1)], &empty).is_ok()
        };
        let mut low = 0;
        let mut high = [
            2_000_000_000,
            100_000_000,
            limits().state_rows,
            limits().output_rows,
        ][kind];
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        let mut e = JoinCountEngine::new(&p, bound(high)).unwrap();
        let mut clean = JoinCountEngine::new(&p, bound(high)).unwrap();
        assert_eq!(
            e.apply(Epoch(0), &seed_l, &seed_r).unwrap(),
            clean.apply(Epoch(0), &seed_l, &seed_r).unwrap()
        );
        let before = e.output().to_vec();
        let err = [
            Error::WorkLimit,
            Error::ByteLimit,
            Error::StateLimit,
            Error::OutputLimit,
        ][kind]
            .clone();
        assert_eq!(e.apply(Epoch(1), &big, &empty), Err(err));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &small, &empty).unwrap(),
            clean.apply(Epoch(1), &small, &empty).unwrap()
        );
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(2), &vec![(big[15].0.clone(), -1)], &empty),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(2), &vec![(b.clone(), -1)], &empty).unwrap(),
            clean
                .apply(Epoch(2), &vec![(b.clone(), -1)], &empty)
                .unwrap()
        );
        assert_eq!(
            e.apply(Epoch(3), &vec![(a.clone(), -1)], &empty).unwrap(),
            clean
                .apply(Epoch(3), &vec![(a.clone(), -1)], &empty)
                .unwrap()
        );
    }
}

#[test]
fn source_validation_precedes_join_count_argument_errors() {
    let (l, r) = schemas();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = count(&l, &r, false, Some(plus));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let bad = left(&l, 1, Some(i64::MAX));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(y.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(matches!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(bad.clone(), 0)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad, 1)], &vec![(y.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(0), &vec![(left(&l, 2, Some(1)), 1)], &vec![(y, 1)])
            .unwrap(),
        &[(result(&p, None, 0), -1), (result(&p, None, 1), 1)]
    );
}

#[test]
fn computed_lossy_self_and_numeric_key_boundaries_remain_fenced() {
    let (l, r) = schemas();
    let j = join(&l, &r);
    let rock_algebra::Node::InnerJoin { left, right, .. } = j.node() else {
        panic!()
    };
    for computed_left in [false, true] {
        let append = |base: Plan, key: FieldId, id: u64| {
            let mut exprs: Vec<_> = base
                .schema()
                .fields()
                .iter()
                .map(|f| Projection {
                    id: f.id,
                    name: f.name.clone(),
                    expr: Expr::Column(f.id),
                })
                .collect();
            exprs.push(Projection {
                id: FieldId(id),
                name: "computed".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(key)),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            });
            Plan::project(base, exprs).unwrap()
        };
        let candidate = if computed_left {
            Plan::inner_join(
                append(left.as_ref().clone(), FieldId(11), 41),
                right.as_ref().clone(),
                vec![(FieldId(41), FieldId(21))],
            )
            .unwrap()
        } else {
            Plan::inner_join(
                left.as_ref().clone(),
                append(right.as_ref().clone(), FieldId(21), 41),
                vec![(FieldId(11), FieldId(41))],
            )
            .unwrap()
        };
        let p = Plan::count(candidate, vec![], None, FieldId(30), "n".into()).unwrap();
        assert!(matches!(
            JoinCountEngine::new(&p, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
    let alias = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![Projection {
            id: FieldId(21),
            name: "key".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let self_join = Plan::inner_join(
        left.as_ref().clone(),
        alias,
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    let p = Plan::count(self_join, vec![], None, FieldId(30), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let numeric = Schema::new(vec![
        field(1, LogicalType::BigInt, false),
        field(2, LogicalType::BigInt, false),
        field(3, LogicalType::BigInt, true),
        field(4, LogicalType::Numeric, true),
    ])
    .unwrap();
    let p = count(&numeric, &r, false, None);
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn both_lossy_roles_and_reordered_key_provenance() {
    let (l, _) = schemas();
    let r = Schema::new(vec![
        field(21, LogicalType::BigInt, false),
        field(22, LogicalType::BigInt, false),
    ])
    .unwrap();
    let original = join(&l, &schemas().1);
    let rock_algebra::Node::InnerJoin {
        left: role_left, ..
    } = original.node()
    else {
        panic!()
    };
    let lrole = Plan::project(
        role_left.as_ref().clone(),
        vec![
            Projection {
                id: FieldId(40),
                name: "v".into(),
                expr: Expr::Column(FieldId(12)),
            },
            Projection {
                id: FieldId(41),
                name: "k".into(),
                expr: Expr::Column(FieldId(11)),
            },
        ],
    )
    .unwrap();
    let rrole = Plan::project(
        Plan::source(RelationId(2), r.clone()),
        vec![Projection {
            id: FieldId(42),
            name: "k".into(),
            expr: Expr::Column(FieldId(21)),
        }],
    )
    .unwrap();
    let j = Plan::inner_join(lrole, rrole, vec![(FieldId(41), FieldId(42))]).unwrap();
    let p = Plan::count(
        j,
        vec![FieldId(41)],
        Some(Expr::Column(FieldId(40))),
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let a = left(&l, 1, Some(2));
    let b = left(&l, 2, Some(2));
    let y = Row::new(&r, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let z = Row::new(&r, vec![Value::BigInt(7), Value::BigInt(2)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(n)]).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1), (b.clone(), 1)],
            &vec![(y.clone(), 1), (z.clone(), 1)]
        )
        .unwrap(),
        &[(out(4), 1)]
    );
    assert_eq!(
        snapshot(
            &p,
            vec![(a.clone(), 1), (b.clone(), 1)],
            vec![(y.clone(), 1), (z.clone(), 1)]
        )
        .unwrap(),
        BTreeMap::from([(out(4), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(a, -1)], &vec![(y, -1)]).unwrap(),
        &[(out(4), -1), (out(1), 1)]
    );
    assert_eq!(
        snapshot(&p, vec![(b.clone(), 1)], vec![(z, 1)]).unwrap(),
        BTreeMap::from([(out(1), 1)])
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(b, -1)], &vec![]).unwrap(),
        &[(out(1), -1)]
    );
}

#[test]
fn paired_decimal_sum_constructor_rejects_lossy_input() {
    use rock_core::decimal::DecimalType;
    let (l, _) = schemas();
    let original = join(&l, &schemas().1);
    let rock_algebra::Node::InnerJoin { left, .. } = original.node() else {
        panic!()
    };
    let r = Schema::new(vec![
        field(21, LogicalType::BigInt, false),
        field(
            22,
            LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
            true,
        ),
    ])
    .unwrap();
    let j = Plan::inner_join(
        left.as_ref().clone(),
        Plan::source(RelationId(2), r),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    assert!(matches!(
        Plan::count_sum_decimal(
            j,
            vec![],
            FieldId(22),
            FieldId(30),
            "n".into(),
            FieldId(31),
            "s".into()
        ),
        Err(rock_algebra::PlanError::WrongExpressionType)
    ));
}

#[test]
fn wide_phantom_group_cancels_before_fallible_count_argument() {
    let (l, r) = schemas();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = count(&l, &r, false, Some(plus));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let rows: Vec<_> = (1..=3)
        .map(|i| (left(&l, i, Some(i64::MAX)), i64::MAX))
        .collect();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    assert_eq!(e.output(), &[(result(&p, None, 0), 1)]);
    assert!(
        e.apply(Epoch(0), &vec![], &vec![(y.clone(), i64::MAX)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &rows, &vec![(y.clone(), -i64::MAX)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(y, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    let remove = rows.into_iter().map(|(row, n)| (row, -n)).collect();
    assert!(e.apply(Epoch(2), &remove, &vec![]).unwrap().is_empty());
}
