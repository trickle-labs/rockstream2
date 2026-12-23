//! Ordered, identity-preserving transforms on join inputs.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
#[cfg(rockstream_w1_ladder)]
use rock_engine::w1_observe::{self, Control, Counts};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn f(id: u64, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable,
    }
}
fn left() -> Schema {
    Schema::new(vec![
        f(1, LogicalType::BigInt, false),
        f(2, LogicalType::BigInt, false),
        f(3, LogicalType::BigInt, true),
        f(4, LogicalType::Boolean, true),
    ])
    .unwrap()
}
fn right() -> Schema {
    Schema::new(vec![
        f(5, LogicalType::BigInt, false),
        f(6, LogicalType::BinaryUtf8V1, false),
    ])
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn lr(id: i64, key: i64, v: Option<i64>, flag: Option<bool>) -> Row {
    Row::new(
        &left(),
        vec![
            Value::BigInt(id),
            Value::BigInt(key),
            v.map_or(Value::Null, Value::BigInt),
            flag.map_or(Value::Null, Value::Boolean),
        ],
    )
    .unwrap()
}
fn rr(key: i64, region: &str) -> Row {
    Row::new(
        &right(),
        vec![Value::BigInt(key), Value::Text(region.into())],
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
fn plan() -> Plan {
    let filtered = Plan::filter(
        Plan::source(RelationId(1), left()),
        Expr::Column(FieldId(4)),
    )
    .unwrap();
    let project = Plan::project(
        filtered,
        vec![
            Projection {
                id: FieldId(11),
                name: "id".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "k".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(13),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(14),
                name: "flag".into(),
                expr: Expr::Column(FieldId(4)),
            },
            Projection {
                id: FieldId(15),
                name: "w".into(),
                expr: Expr::Add(Box::new(Expr::Column(FieldId(3))), Box::new(lit(1))),
            },
        ],
    )
    .unwrap();
    let filtered = Plan::filter(
        project,
        Expr::Greater(Box::new(Expr::Column(FieldId(15))), Box::new(lit(0))),
    )
    .unwrap();
    let joined = Plan::inner_join(
        filtered,
        Plan::source(RelationId(2), right()),
        vec![(FieldId(12), FieldId(5))],
    )
    .unwrap();
    Plan::count(
        joined,
        vec![FieldId(6)],
        Some(Expr::Column(FieldId(15))),
        FieldId(8),
        "n".into(),
    )
    .unwrap()
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, n) in d {
        *b.entry(r.clone()).or_default() += n;
    }
    b.retain(|_, n| *n != 0);
}
#[test]
fn ordered_filter_project_filter_join_count_raw_and_reference() {
    let p = plan();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let a = lr(1, 7, Some(0), Some(true));
    let hidden = lr(2, 7, Some(i64::MAX), Some(false));
    let zero = lr(3, 7, Some(-1), Some(true));
    let north = rr(7, "North");
    let left_rows = vec![(a.clone(), 2), (hidden.clone(), 1), (zero.clone(), 1)];
    let right_rows = vec![(north.clone(), 1)];
    add(
        &mut bag,
        e.apply(Epoch(0), &left_rows, &right_rows).unwrap(),
    );
    let out = |region: &str, n| {
        Row::new(
            p.schema(),
            vec![Value::Text(region.into()), Value::BigInt(n)],
        )
        .unwrap()
    };
    let expected = BTreeMap::from([(out("North", 2), 1)]);
    assert_eq!(bag, expected);
    let b = ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), left_rows), (RelationId(2), right_rows)]),
            b
        )
        .unwrap(),
        expected
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(hidden.clone(), -2)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let changed = lr(1, 7, Some(1), Some(true));
    let south = rr(7, "South");
    add(
        &mut bag,
        e.apply(
            Epoch(1),
            &vec![(a, -2), (changed.clone(), 2), (hidden, -1)],
            &vec![(north, -1), (south.clone(), 1)],
        )
        .unwrap(),
    );
    let expected = BTreeMap::from([(out("South", 2), 1)]);
    assert_eq!(bag, expected);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(changed, 2), (zero, 1)]),
                (RelationId(2), vec![(south, 1)])
            ]),
            b
        )
        .unwrap(),
        expected
    );
}

#[test]
fn ordered_chains_preflight_unmatched_errors_and_computed_keys() {
    use rock_algebra::Node;
    use rock_engine::JoinEngine;
    let count = plan();
    let Node::Count { input, .. } = count.node() else {
        panic!()
    };
    let Node::InnerJoin { left, right, .. } = input.node() else {
        panic!()
    };
    let computed = Plan::inner_join(
        left.as_ref().clone(),
        right.as_ref().clone(),
        vec![(FieldId(15), FieldId(5))],
    )
    .unwrap();
    let counted = Plan::count(computed.clone(), vec![], None, FieldId(30), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&counted, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let mut e = JoinEngine::new(&computed, limits()).unwrap();
    let hidden = lr(2, 7, Some(i64::MAX), Some(false));
    let bad = lr(3, 7, Some(i64::MAX), Some(true));
    let good = lr(1, 7, Some(0), Some(true));
    let other = rr(1, "North");
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(bad.clone(), 1)],
            &vec![(other.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad, 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let delta = e
        .apply(
            Epoch(0),
            &vec![(good.clone(), 1), (hidden.clone(), 1)],
            &vec![(other, 1)],
        )
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].1, 1);
    let before = delta[0].0.clone();
    assert_eq!(
        e.apply(Epoch(1), &vec![(hidden.clone(), -2)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply(Epoch(1), &vec![(hidden, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(good, -1)], &vec![]).unwrap(),
        &[(before, -1)]
    );
}

#[test]
fn multiple_renames_preserve_raw_preimages_and_reject_self() {
    use rock_algebra::Node;
    use rock_engine::JoinEngine;
    let count = plan();
    let Node::Count { input, .. } = count.node() else {
        panic!()
    };
    let Node::InnerJoin {
        left: role, right, ..
    } = input.node()
    else {
        panic!()
    };
    let projected = Plan::project(
        role.as_ref().clone(),
        vec![
            Projection {
                id: FieldId(21),
                name: "id2".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(22),
                name: "key2".into(),
                expr: Expr::Column(FieldId(12)),
            },
            Projection {
                id: FieldId(23),
                name: "v2".into(),
                expr: Expr::Column(FieldId(13)),
            },
            Projection {
                id: FieldId(24),
                name: "flag2".into(),
                expr: Expr::Column(FieldId(14)),
            },
            Projection {
                id: FieldId(25),
                name: "w2".into(),
                expr: Expr::Column(FieldId(15)),
            },
        ],
    )
    .unwrap();
    let chain = Plan::filter(
        projected,
        Expr::Greater(Box::new(Expr::Column(FieldId(25))), Box::new(lit(0))),
    )
    .unwrap();
    let joined = Plan::inner_join(
        chain.clone(),
        right.as_ref().clone(),
        vec![(FieldId(22), FieldId(5))],
    )
    .unwrap();
    let p = Plan::count(
        joined,
        vec![FieldId(6)],
        Some(Expr::Column(FieldId(25))),
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let out = Row::new(
        p.schema(),
        vec![Value::Text("North".into()), Value::BigInt(2)],
    )
    .unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(lr(1, 7, Some(0), Some(true)), 2)],
            &vec![(rr(7, "North"), 1)]
        )
        .unwrap(),
        &[(out, 1)]
    );
    let lossy = Plan::project(
        role.as_ref().clone(),
        vec![Projection {
            id: FieldId(22),
            name: "key".into(),
            expr: Expr::Column(FieldId(12)),
        }],
    )
    .unwrap();
    let p = Plan::inner_join(
        lossy,
        right.as_ref().clone(),
        vec![(FieldId(22), FieldId(5))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let raw = lr(1, 7, Some(0), Some(true));
    let right_row = rr(7, "North");
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(7),
            Value::Text("North".into()),
        ],
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(raw.clone(), 1)], &vec![(right_row, 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(raw, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
    let reordered = Plan::project(
        role.as_ref().clone(),
        vec![
            Projection {
                id: FieldId(41),
                name: "k".into(),
                expr: Expr::Column(FieldId(12)),
            },
            Projection {
                id: FieldId(42),
                name: "id".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(43),
                name: "v".into(),
                expr: Expr::Column(FieldId(13)),
            },
            Projection {
                id: FieldId(44),
                name: "flag".into(),
                expr: Expr::Column(FieldId(14)),
            },
        ],
    )
    .unwrap();
    let p = Plan::inner_join(
        reordered,
        right.as_ref().clone(),
        vec![(FieldId(41), FieldId(5))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let raw = lr(1, 7, Some(0), Some(true));
    let right_row = rr(7, "North");
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(1),
            Value::BigInt(0),
            Value::Boolean(true),
            Value::BigInt(7),
            Value::Text("North".into()),
        ],
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(raw.clone(), 1)], &vec![(right_row, 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(raw, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
    let self_join = Plan::inner_join(
        chain,
        Plan::project(
            Plan::source(RelationId(1), left()),
            vec![
                Projection {
                    id: FieldId(31),
                    name: "id".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(32),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(33),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(3)),
                },
                Projection {
                    id: FieldId(34),
                    name: "flag".into(),
                    expr: Expr::Column(FieldId(4)),
                },
            ],
        )
        .unwrap(),
        vec![(FieldId(22), FieldId(32))],
    )
    .unwrap();
    assert!(matches!(
        JoinEngine::new(&self_join, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn unmatched_errors_nulls_and_malformed_inputs_preserve_epoch() {
    let p = plan();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let bad = lr(1, 7, Some(i64::MAX), Some(true));
    let hidden = lr(2, 7, Some(i64::MAX), Some(false));
    let unknown = lr(3, 7, Some(i64::MAX), None);
    let absent = rr(7, "absent");
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(absent, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(0));
    assert!(matches!(
        e.apply(
            Epoch(0),
            &vec![(bad.clone(), 1)],
            &vec![(lr(99, 1, Some(0), Some(true)), 0)]
        ),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad, 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(
        e.apply(
            Epoch(0),
            &vec![(hidden.clone(), 1), (unknown.clone(), 1)],
            &vec![]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(unknown.clone(), -2)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply(Epoch(1), &vec![(hidden, -1), (unknown, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn filter_after_fallible_projection_cannot_hide_error() {
    use rock_algebra::Node;
    let original = plan();
    let Node::Count { input, .. } = original.node() else {
        panic!()
    };
    let Node::InnerJoin {
        left: role, right, ..
    } = input.node()
    else {
        panic!()
    };
    let Node::Filter { input: project, .. } = role.node() else {
        panic!()
    };
    let always_false = Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let filtered = Plan::filter(project.as_ref().clone(), always_false).unwrap();
    let joined = Plan::inner_join(
        filtered,
        right.as_ref().clone(),
        vec![(FieldId(12), FieldId(5))],
    )
    .unwrap();
    let p = Plan::count(joined, vec![], None, FieldId(30), "n".into()).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(lr(1, 7, Some(i64::MAX), Some(true)), 1)],
            &vec![]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(
        e.apply(
            Epoch(0),
            &vec![(lr(2, 7, Some(i64::MAX), Some(false)), 1)],
            &vec![]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn fixed_work_admits_equal_delta_across_unrelated_keys() {
    for background in [1usize, 10, 100] {
        let p = plan();
        let mut b = limits();
        b.state_rows = 512;
        b.work = 5_000_000;
        let mut e = JoinCountEngine::new(&p, b).unwrap();
        assert!(
            e.apply(Epoch(0), &vec![], &vec![(rr(7, "North"), 1)])
                .unwrap()
                .is_empty()
        );
        for i in 0..background {
            assert!(
                e.apply(
                    Epoch(i as u64 + 1),
                    &vec![(lr(1000 + i as i64, 1000 + i as i64, Some(0), Some(true)), 1)],
                    &vec![]
                )
                .unwrap()
                .is_empty()
            );
        }
        let out = Row::new(
            p.schema(),
            vec![Value::Text("North".into()), Value::BigInt(2)],
        )
        .unwrap();
        assert_eq!(
            e.apply(
                Epoch(background as u64 + 1),
                &vec![(lr(1, 7, Some(0), Some(true)), 2)],
                &vec![]
            )
            .unwrap(),
            &[(out, 1)]
        );
    }
}

#[test]
fn dropped_fallible_suffix_still_errors_before_later_false_filter() {
    use rock_algebra::Node;
    let p = plan();
    let Node::Count { input, .. } = p.node() else {
        panic!()
    };
    let Node::InnerJoin {
        left: role, right, ..
    } = input.node()
    else {
        panic!()
    };
    let Node::Filter { input: project, .. } = role.node() else {
        panic!()
    };
    let dropped = Plan::project(
        project.as_ref().clone(),
        vec![
            Projection {
                id: FieldId(21),
                name: "id".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(22),
                name: "k".into(),
                expr: Expr::Column(FieldId(12)),
            },
            Projection {
                id: FieldId(23),
                name: "v".into(),
                expr: Expr::Column(FieldId(13)),
            },
            Projection {
                id: FieldId(24),
                name: "flag".into(),
                expr: Expr::Column(FieldId(14)),
            },
        ],
    )
    .unwrap();
    let no = Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let role = Plan::filter(dropped, no).unwrap();
    let joined = Plan::inner_join(
        role,
        right.as_ref().clone(),
        vec![(FieldId(22), FieldId(5))],
    )
    .unwrap();
    let p = Plan::count(joined, vec![], None, FieldId(30), "n".into()).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(lr(1, 7, Some(i64::MAX), Some(true)), 1)],
            &vec![]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(
        e.apply(
            Epoch(0),
            &vec![(lr(2, 7, Some(i64::MAX), Some(false)), 1)],
            &vec![]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn reversed_role_source_validation_precedes_fallible_transform() {
    use rock_algebra::Node;
    let p = plan();
    let Node::Count { input, .. } = p.node() else {
        panic!()
    };
    let Node::InnerJoin {
        left: role, right, ..
    } = input.node()
    else {
        panic!()
    };
    let joined = Plan::inner_join(
        right.as_ref().clone(),
        role.as_ref().clone(),
        vec![(FieldId(5), FieldId(12))],
    )
    .unwrap();
    let p = Plan::count(joined, vec![], None, FieldId(30), "n".into()).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let before = e.output().to_vec();
    let bad = lr(1, 7, Some(i64::MAX), Some(true));
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(rr(7, "absent"), -1)],
            &vec![(bad.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(matches!(
        e.apply(Epoch(0), &vec![(bad.clone(), 0)], &vec![(bad.clone(), 1)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), &vec![], &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    assert!(
        e.apply(
            Epoch(0),
            &vec![],
            &vec![(lr(2, 7, Some(i64::MAX), Some(false)), 1)]
        )
        .is_ok()
    );
}

#[test]
fn ordered_source_depth_is_bounded() {
    use rock_engine::JoinEngine;
    let yes = Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let mut role = Plan::source(RelationId(1), left());
    for _ in 0..126 {
        role = Plan::filter(role, yes.clone()).unwrap();
    }
    let p = Plan::inner_join(
        role.clone(),
        Plan::source(RelationId(2), right()),
        vec![(FieldId(2), FieldId(5))],
    )
    .unwrap();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(lr(1, 7, Some(0), Some(true)), 1)],
            &vec![(rr(7, "North"), 1)]
        )
        .unwrap()
        .len(),
        1
    );
    let too_deep = Plan::filter(role, yes).unwrap();
    assert!(matches!(
        Plan::inner_join(
            too_deep,
            Plan::source(RelationId(2), right()),
            vec![(FieldId(2), FieldId(5))]
        ),
        Err(rock_algebra::PlanError::ResourceLimit)
    ));
}

#[test]
fn fixed_limits_reject_after_established_ordered_join_and_retry() {
    let p = plan();
    let a = lr(1, 7, Some(0), Some(true));
    let north = rr(7, "North");
    let south = rr(7, "South");
    let left = vec![(a.clone(), 1)];
    let first = vec![(north, 1)];
    let small = vec![(south.clone(), 1)];
    let remove_south = vec![(south, -1)];
    let remove_left = vec![(a, -1)];
    let large: Vec<_> = (0..16).map(|i| (rr(7, &format!("region{i}")), 1)).collect();
    for kind in 0..4 {
        let bound = |n| {
            let mut b = limits();
            match kind {
                0 => b.work = n,
                1 => b.bytes = n,
                2 => b.state_rows = n,
                _ => b.output_rows = n,
            };
            b
        };
        let fits = |n| {
            let Ok(mut e) = JoinCountEngine::new(&p, bound(n)) else {
                return false;
            };
            e.apply(Epoch(0), &left, &first).is_ok()
                && e.apply(Epoch(1), &vec![], &small).is_ok()
                && e.apply(Epoch(2), &vec![], &remove_south).is_ok()
                && e.apply(Epoch(3), &remove_left, &vec![]).is_ok()
        };
        let mut low = 0;
        let mut high = match kind {
            0 => limits().work,
            1 => limits().bytes,
            2 => limits().state_rows,
            _ => limits().output_rows,
        };
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        let mut e = JoinCountEngine::new(&p, bound(high)).unwrap();
        let mut clean = JoinCountEngine::new(&p, bound(high)).unwrap();
        let out = |name: &str| {
            Row::new(p.schema(), vec![Value::Text(name.into()), Value::BigInt(1)]).unwrap()
        };
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert_eq!(
            e.apply(Epoch(0), &left, &first).unwrap(),
            clean.apply(Epoch(0), &left, &first).unwrap()
        );
        add(&mut bag, e.output());
        assert_eq!(bag, BTreeMap::from([(out("North"), 1)]));
        let before = e.output().to_vec();
        let err = match kind {
            0 => Error::WorkLimit,
            1 => Error::ByteLimit,
            2 => Error::StateLimit,
            _ => Error::OutputLimit,
        };
        assert_eq!(e.apply(Epoch(1), &vec![], &large), Err(err));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![], &small).unwrap(),
            clean.apply(Epoch(1), &vec![], &small).unwrap()
        );
        add(&mut bag, e.output());
        assert_eq!(bag, BTreeMap::from([(out("North"), 1), (out("South"), 1)]));
        let rejected = large.last().unwrap().0.clone();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(2), &vec![], &vec![(rejected, -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(2), &vec![], &remove_south).unwrap(),
            clean.apply(Epoch(2), &vec![], &remove_south).unwrap()
        );
        add(&mut bag, e.output());
        assert_eq!(bag, BTreeMap::from([(out("North"), 1)]));
        assert_eq!(
            e.apply(Epoch(3), &remove_left, &vec![]).unwrap(),
            clean.apply(Epoch(3), &remove_left, &vec![]).unwrap()
        );
        add(&mut bag, e.output());
        assert!(bag.is_empty());
    }
}

#[test]
fn diagnostic_same_key_excluded_rows_report_fixed_work_admission() {
    let p = plan();
    let mut measures = Vec::new();
    for background in [1usize, 10, 100] {
        let fits = |work| {
            let mut b = limits();
            b.state_rows = 512;
            b.work = work;
            let Ok(mut e) = JoinCountEngine::new(&p, b) else {
                return false;
            };
            for i in 0..background {
                if e.apply(
                    Epoch(i as u64),
                    &vec![(lr(1000 + i as i64, 7, Some(i64::MAX), Some(false)), 1)],
                    &vec![],
                )
                .is_err()
                {
                    return false;
                }
            }
            if e.apply(
                Epoch(background as u64),
                &vec![(lr(1, 7, Some(0), Some(true)), 1)],
                &vec![],
            )
            .is_err()
            {
                return false;
            }
            let expected = Row::new(
                p.schema(),
                vec![Value::Text("North".into()), Value::BigInt(1)],
            )
            .unwrap();
            e.apply(
                Epoch(background as u64 + 1),
                &vec![],
                &vec![(rr(7, "North"), 1)],
            )
            .is_ok_and(|delta| delta == [(expected, 1)])
        };
        let mut low = 0;
        let mut high = limits().work;
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        measures.push((background, high));
    }
    eprintln!("same-key excluded rows, fixed work admission: {measures:?}");
}

#[test]
fn measured_unrelated_keys_keep_fixed_epoch_work_bound() {
    let p = plan();
    let mut measures = Vec::new();
    let probe_steps = |rows: usize| (usize::BITS - rows.leading_zeros()) as usize * 22;
    let work_ceiling = |work_at_one_row: usize, max_rows: usize| {
        work_at_one_row
            .saturating_mul(probe_steps(max_rows))
            .div_ceil(probe_steps(1))
    };
    for background in [1usize, 10, 100] {
        let fits = |work| {
            let mut b = limits();
            b.state_rows = 512;
            b.work = work;
            let Ok(mut e) = JoinCountEngine::new(&p, b) else {
                return false;
            };
            if e.apply(Epoch(0), &vec![], &vec![(rr(7, "North"), 1)])
                .is_err()
            {
                return false;
            }
            for i in 0..background {
                if e.apply(
                    Epoch(i as u64 + 1),
                    &vec![(lr(1000 + i as i64, 1000 + i as i64, Some(0), Some(true)), 1)],
                    &vec![],
                )
                .is_err()
                {
                    return false;
                }
            }
            let out = Row::new(
                p.schema(),
                vec![Value::Text("North".into()), Value::BigInt(2)],
            )
            .unwrap();
            e.apply(
                Epoch(background as u64 + 1),
                &vec![(lr(1, 7, Some(0), Some(true)), 2)],
                &vec![],
            )
            .is_ok_and(|delta| delta == [(out, 1)])
        };
        let mut low = 0;
        let mut high = limits().work;
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        measures.push((background, high));
    }
    eprintln!("unrelated keys, fixed work admission: {measures:?}");
    assert!(measures[1].1 <= work_ceiling(measures[0].1, 10));
    assert!(measures[2].1 <= work_ceiling(measures[0].1, 100));
    #[cfg(rockstream_w1_ladder)]
    {
        let measure = |background, control| {
            let mut b = limits();
            b.state_rows = 512;
            let mut engine = JoinCountEngine::new(&p, b).unwrap();
            w1_observe::set_control(Control::Indexed);
            engine
                .apply(Epoch(0), &vec![], &vec![(rr(7, "North"), 1)])
                .unwrap();
            for i in 0..background {
                engine
                    .apply(
                        Epoch(i as u64 + 1),
                        &vec![(lr(1000 + i as i64, 1000 + i as i64, Some(0), Some(true)), 1)],
                        &vec![],
                    )
                    .unwrap();
            }
            w1_observe::set_control(control);
            w1_observe::reset();
            let out = Row::new(
                p.schema(),
                vec![Value::Text("North".into()), Value::BigInt(2)],
            )
            .unwrap();
            let allocation = allocation_counter::measure(|| {
                assert_eq!(
                    engine
                        .apply(
                            Epoch(background as u64 + 1),
                            &vec![(lr(1, 7, Some(0), Some(true)), 2)],
                            &vec![],
                        )
                        .unwrap(),
                    &[(out, 1)]
                );
            });
            let work = engine.last_work();
            let counts = w1_observe::snapshot();
            w1_observe::set_control(Control::Indexed);
            (work, counts, allocation.bytes_total)
        };
        let indexed: Vec<_> = [1, 10, 100]
            .into_iter()
            .map(|n| measure(n, Control::Indexed))
            .collect();
        let within = |actual: (usize, Counts, u64), max_rows| {
            actual.0 <= work_ceiling(indexed[0].0, max_rows)
                && actual.1.visits <= indexed[0].1.visits + 50
                && actual.1.probes == indexed[0].1.probes
                && actual.1.matches == indexed[0].1.matches
                && actual.1.copied_bytes == indexed[0].1.copied_bytes
                && actual.2 <= indexed[0].2 + 8192
        };
        assert!(within(indexed[1], 10));
        assert!(within(indexed[2], 100));
        let scan = measure(100, Control::Scan);
        let copy = measure(100, Control::Copy);
        assert!(!within(scan, 100));
        assert!(!within(copy, 100));
        assert!(scan.1.visits > indexed[0].1.visits + 50);
        assert!(copy.2 > indexed[0].2 + 8192);
    }
}
