//! Ordered, identity-preserving transforms on join inputs.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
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
fn multiple_renames_preserve_source_prefix_and_reject_lossy_or_self() {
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
    assert!(matches!(
        JoinEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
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
