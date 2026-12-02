//! A distinct-source join with identity-preserving computed input columns.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use std::collections::BTreeMap;
fn schema(id: u64) -> Schema {
    Schema::new(
        [id, id + 1]
            .into_iter()
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(s: &Schema, key: i64, value: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(key), value.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn projected(relation: u64, original: u64, alias: u64) -> Plan {
    Plan::project(
        Plan::source(RelationId(relation), schema(original)),
        vec![
            Projection {
                id: FieldId(alias),
                name: "k".into(),
                expr: Expr::Column(FieldId(original)),
            },
            Projection {
                id: FieldId(alias + 1),
                name: "v".into(),
                expr: Expr::Column(FieldId(original + 1)),
            },
            Projection {
                id: FieldId(alias + 2),
                name: "plus".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(original + 1))),
                    Box::new(lit(1)),
                ),
            },
            Projection {
                id: FieldId(alias + 3),
                name: "positive".into(),
                expr: Expr::Greater(
                    Box::new(Expr::Column(FieldId(original + 1))),
                    Box::new(lit(0)),
                ),
            },
        ],
    )
    .unwrap()
}
fn plan() -> Plan {
    Plan::inner_join(
        projected(1, 1, 11),
        projected(2, 3, 21),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 64,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn add(b: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}

#[test]
fn computed_groups_and_count_column_match_raw_and_reference_cuts() {
    let p = Plan::count(
        plan(),
        vec![FieldId(13)],
        Some(Expr::Column(FieldId(23))),
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let (ls, rs) = (schema(1), schema(3));
    let (a, other, null, b, rn) = (
        row(&ls, 1, Some(2)),
        row(&ls, 1, Some(-1)),
        row(&ls, 1, None),
        row(&rs, 1, Some(3)),
        row(&rs, 1, None),
    );
    let out = |key: Option<i64>, n| {
        Row::new(
            p.schema(),
            vec![key.map_or(Value::Null, Value::BigInt), Value::BigInt(n)],
        )
        .unwrap()
    };
    let cuts = [
        (
            vec![(a.clone(), 2), (other.clone(), 1), (null.clone(), 1)],
            vec![(b.clone(), 3), (rn.clone(), 1)],
            vec![
                (out(Some(3), 6), 1),
                (out(Some(0), 3), 1),
                (out(None, 3), 1),
            ],
        ),
        (
            vec![(a.clone(), -1), (other.clone(), -1)],
            vec![(b.clone(), -1)],
            vec![(out(Some(3), 2), 1), (out(None, 2), 1)],
        ),
        (vec![(a, -1), (null, -1)], vec![(b, -2), (rn, -1)], vec![]),
    ];
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(engine.output().is_empty());
    let (mut left, mut right, mut actual) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for (epoch, (lc, rc, wanted)) in cuts.into_iter().enumerate() {
        add(
            &mut actual,
            engine.apply(Epoch(epoch as u64), &lc, &rc).unwrap(),
        );
        add(&mut left, &lc);
        add(&mut right, &rc);
        assert_eq!(actual, wanted.into_iter().collect());
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        assert_eq!(
            evaluate(
                &p,
                &sources,
                ReferenceLimits {
                    rows: 10_000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            actual
        );
    }
}

#[test]
fn unmatched_expression_error_and_late_count_overflow_retry_atomically() {
    let join = plan();
    let p = Plan::count(join.clone(), vec![], None, FieldId(30), "n".into()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(engine.output(), &[(out(0), 1)]);
    let (a, b, c, d) = (
        row(&schema(1), 1, Some(2)),
        row(&schema(3), 1, Some(3)),
        row(&schema(1), 2, Some(2)),
        row(&schema(3), 2, Some(3)),
    );
    let bad = row(&schema(1), 99, Some(i64::MAX));
    assert_eq!(
        engine.apply(Epoch(0), &vec![(bad, 1)], &vec![(b.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), &[(out(0), 1)]);
    let w = 3_037_000_499i64;
    let mut only_join = JoinEngine::new(&join, limits()).unwrap();
    assert_eq!(
        only_join
            .apply(
                Epoch(0),
                &vec![(a.clone(), w), (c.clone(), w)],
                &vec![(b.clone(), w), (d.clone(), w)]
            )
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        engine.apply(
            Epoch(0),
            &vec![(a.clone(), w), (c, w)],
            &vec![(b.clone(), w), (d, w)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), &[(out(0), 1)]);
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(a, 1)], &vec![(b, 1)])
            .unwrap(),
        &[(out(0), -1), (out(1), 1)]
    );
}

#[test]
fn surrounding_filter_and_self_join_remain_unsupported() {
    let src = Plan::source(RelationId(1), schema(1));
    let pred = || Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(lit(0)));
    let before = Plan::filter(src, pred()).unwrap();
    let appended = projected(1, 1, 11);
    let rock_algebra::Node::Project { expressions, .. } = appended.node() else {
        panic!()
    };
    let project_above = Plan::project(before, expressions.clone()).unwrap();
    let filter_above = Plan::filter(
        appended.clone(),
        Expr::Greater(Box::new(Expr::Column(FieldId(13))), Box::new(lit(0))),
    )
    .unwrap();
    for left in [project_above, filter_above] {
        let join =
            Plan::inner_join(left, projected(2, 3, 21), vec![(FieldId(11), FieldId(21))]).unwrap();
        let count = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
        assert!(matches!(
            JoinCountEngine::new(&count, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
    let right_appended = projected(2, 3, 21);
    let rock_algebra::Node::Project { expressions, .. } = right_appended.node() else {
        panic!()
    };
    let filtered_source = Plan::filter(
        Plan::source(RelationId(2), schema(3)),
        Expr::Greater(Box::new(Expr::Column(FieldId(4))), Box::new(lit(0))),
    )
    .unwrap();
    let project_above = Plan::project(filtered_source, expressions.clone()).unwrap();
    let filter_above = Plan::filter(
        right_appended,
        Expr::Greater(Box::new(Expr::Column(FieldId(23))), Box::new(lit(0))),
    )
    .unwrap();
    for right in [project_above, filter_above] {
        let join =
            Plan::inner_join(projected(1, 1, 11), right, vec![(FieldId(11), FieldId(21))]).unwrap();
        let count = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
        assert!(matches!(
            JoinCountEngine::new(&count, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
    let same = Plan::inner_join(
        appended,
        projected(1, 1, 21),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    let count = Plan::count(same, vec![], None, FieldId(30), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&count, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn either_input_can_append_and_count_star_starts_at_zero() {
    for left_appends in [false, true] {
        let (left, right, lk, rk) = if left_appends {
            (
                projected(1, 1, 11),
                Plan::source(RelationId(2), schema(3)),
                11,
                3,
            )
        } else {
            (
                Plan::source(RelationId(1), schema(1)),
                projected(2, 3, 21),
                1,
                21,
            )
        };
        let join = Plan::inner_join(left, right, vec![(FieldId(lk), FieldId(rk))]).unwrap();
        let p = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
        let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
        let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
        assert_eq!(engine.output(), &[(out(0), 1)]);
        let left = vec![(row(&schema(1), 1, None), 2)];
        let right = vec![(row(&schema(3), 1, None), 3)];
        assert_eq!(
            engine.apply(Epoch(0), &left, &right).unwrap(),
            &[(out(0), -1), (out(6), 1)]
        );
        let sources = Sources::from([(RelationId(1), left), (RelationId(2), right)]);
        assert_eq!(
            evaluate(
                &p,
                &sources,
                ReferenceLimits {
                    rows: 10_000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            BTreeMap::from([(out(6), 1)])
        );
    }
}

#[test]
fn combined_state_limit_rejects_after_join_and_retries() {
    let join = plan();
    let p = Plan::count(
        join.clone(),
        vec![FieldId(13)],
        None,
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let mut bound = limits();
    bound.state_rows = 2;
    let (left, right) = (row(&schema(1), 1, Some(2)), row(&schema(3), 1, Some(3)));
    let mut only_join = JoinEngine::new(&join, bound).unwrap();
    assert_eq!(
        only_join
            .apply(
                Epoch(0),
                &vec![(left.clone(), 1)],
                &vec![(right.clone(), 1)]
            )
            .unwrap()
            .len(),
        1
    );
    let mut engine = JoinCountEngine::new(&p, bound).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), &vec![(left.clone(), 1)], &vec![(right, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());
    assert!(
        engine
            .apply(Epoch(0), &vec![(left, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}
