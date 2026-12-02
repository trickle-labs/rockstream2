//! Total Boolean expressions used as join keys retain source-row identity.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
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
fn row(s: &Schema, key: i64, val: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(key), val.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn input(relation: u64, id: u64, alias: u64, threshold: i64) -> Plan {
    Plan::project(
        Plan::source(RelationId(relation), schema(id)),
        vec![
            Projection {
                id: FieldId(alias),
                name: "k".into(),
                expr: Expr::Column(FieldId(id)),
            },
            Projection {
                id: FieldId(alias + 1),
                name: "v".into(),
                expr: Expr::Column(FieldId(id + 1)),
            },
            Projection {
                id: FieldId(alias + 2),
                name: "flag".into(),
                expr: Expr::Greater(
                    Box::new(Expr::Column(FieldId(id + 1))),
                    Box::new(lit(threshold)),
                ),
            },
        ],
    )
    .unwrap()
}
fn plan() -> Plan {
    Plan::inner_join(
        input(1, 1, 11, 0),
        input(2, 3, 21, 1),
        vec![(FieldId(13), FieldId(23))],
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
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn total_key_count_matches_raw_and_reference_cuts() {
    let p = Plan::count(
        plan(),
        vec![FieldId(13)],
        Some(Expr::Column(FieldId(22))),
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let a = row(&schema(1), 1, Some(2));
    let b = row(&schema(1), 2, Some(3));
    let n = row(&schema(1), 3, None);
    let x = row(&schema(3), 9, Some(2));
    let y = row(&schema(3), 10, Some(4));
    let output = |v| Row::new(p.schema(), vec![Value::Boolean(true), Value::BigInt(v)]).unwrap();
    let cuts = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (n.clone(), 1)],
            vec![(x.clone(), 3)],
            BTreeMap::from([(output(9), 1)]),
        ),
        (
            vec![(a.clone(), -1)],
            vec![(x.clone(), -1), (y.clone(), 1)],
            BTreeMap::from([(output(6), 1)]),
        ),
        (
            vec![(a, -1), (b, -1), (n, -1)],
            vec![(x, -2), (y, -1)],
            BTreeMap::new(),
        ),
    ];
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let (mut l, mut r, mut out) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for (epoch, (lc, rc, wanted)) in cuts.into_iter().enumerate() {
        add(&mut out, e.apply(Epoch(epoch as u64), &lc, &rc).unwrap());
        add(&mut l, &lc);
        add(&mut r, &rc);
        assert_eq!(out, wanted);
        let sources = Sources::from([
            (
                RelationId(1),
                l.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                r.iter().map(|(r, w)| (r.clone(), *w)).collect(),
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
            wanted
        );
    }
}
#[test]
fn total_key_count_late_overflow_rejects_and_retries() {
    let p = Plan::count(plan(), vec![], None, FieldId(30), "n".into()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let a = row(&schema(1), 1, Some(2));
    let b = row(&schema(3), 2, Some(2));
    let c = row(&schema(1), 3, Some(2));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(out(0), 1)]);
    e.apply(Epoch(0), &vec![(a, i64::MAX)], &vec![(b, 1)])
        .unwrap();
    assert_eq!(
        e.apply(Epoch(1), &vec![(c.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out(0), -1), (out(i64::MAX), 1)]);
    assert!(e.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
}

#[test]
fn fallible_key_and_filtered_total_key_remain_unsupported_on_both_roles() {
    let base = plan();
    let rock_algebra::Node::InnerJoin { left, right, .. } = base.node() else {
        panic!()
    };
    for left_side in [false, true] {
        let input = if left_side { left } else { right };
        let rock_algebra::Node::Project {
            input: source,
            expressions,
        } = input.node()
        else {
            panic!()
        };
        let mut exprs = expressions.clone();
        exprs[2].expr = Expr::Add(
            Box::new(Expr::Column(FieldId(if left_side { 2 } else { 4 }))),
            Box::new(lit(1)),
        );
        let computed = Plan::project(source.as_ref().clone(), exprs).unwrap();
        let (l, r, key) = if left_side {
            (computed, right.as_ref().clone(), (FieldId(13), FieldId(21)))
        } else {
            (left.as_ref().clone(), computed, (FieldId(11), FieldId(23)))
        };
        let join = Plan::inner_join(l, r, vec![key]).unwrap();
        assert!(rock_engine::JoinEngine::new(&join, limits()).is_ok());
        let count = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
        assert!(matches!(
            JoinCountEngine::new(&count, limits()),
            Err(Error::UnsupportedPlan)
        ));

        for filter_above in [false, true] {
            let predicate = Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            };
            let filtered = if filter_above {
                Plan::filter(input.as_ref().clone(), predicate).unwrap()
            } else {
                Plan::project(
                    Plan::filter(source.as_ref().clone(), predicate).unwrap(),
                    expressions.clone(),
                )
                .unwrap()
            };
            let (l, r) = if left_side {
                (filtered, right.as_ref().clone())
            } else {
                (left.as_ref().clone(), filtered)
            };
            let join = Plan::inner_join(l, r, vec![(FieldId(13), FieldId(23))]).unwrap();
            assert!(rock_engine::JoinEngine::new(&join, limits()).is_ok());
            let count = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
            assert!(matches!(
                JoinCountEngine::new(&count, limits()),
                Err(Error::UnsupportedPlan)
            ));
        }
    }
}

#[test]
fn shared_state_exhaustion_rejects_and_retry_succeeds() {
    let p = Plan::count(plan(), vec![], None, FieldId(30), "n".into()).unwrap();
    let l = row(&schema(1), 1, Some(2));
    let r = row(&schema(3), 2, Some(2));
    let mut bound = limits();
    bound.state_rows = 1;
    let mut engine = JoinCountEngine::new(&p, bound).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn shared_work_and_bytes_reject_atomically() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = Plan::count(plan(), vec![], None, FieldId(30), "n".into()).unwrap();
        let l = row(&schema(1), 1, Some(2));
        let r = row(&schema(3), 2, Some(2));
        let initial = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
        for byte_limit in [false, true] {
            let mut bound = limits();
            if byte_limit {
                bound.bytes = 9_000;
            } else {
                bound.work = 3_000_000;
            }
            let mut engine = JoinCountEngine::new(&p, bound).unwrap();
            let error = if byte_limit {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(
                engine.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)]),
                Err(error)
            );
            assert_eq!(engine.epoch(), Epoch(0));
            assert_eq!(engine.output(), &[(initial.clone(), 1)]);
            assert!(
                engine
                    .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn count_column_skips_null_even_with_a_matching_computed_key() {
    let p = Plan::count(
        plan(),
        vec![],
        Some(Expr::Column(FieldId(11))),
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let null = Row::new(&schema(1), vec![Value::Null, Value::BigInt(2)]).unwrap();
    let value = row(&schema(1), 1, Some(2));
    let right = row(&schema(3), 2, Some(2));
    let result = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(null, 3), (value, 2)], &vec![(right, 2)])
            .unwrap(),
        &[(result(0), -1), (result(4), 1)]
    );
}
