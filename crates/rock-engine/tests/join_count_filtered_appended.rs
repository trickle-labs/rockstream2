//! Ordered filter and identity-preserving computed input projection.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use std::collections::BTreeMap;
fn schema(id: u64) -> Schema {
    Schema::new(
        (id..id + 3)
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
fn row(s: &Schema, key: i64, value: Option<i64>, gate: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(key),
            value.map_or(Value::Null, Value::BigInt),
            gate.map_or(Value::Null, Value::BigInt),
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
fn filter(input: Plan, field: u64) -> Plan {
    Plan::filter(
        input,
        Expr::Greater(Box::new(Expr::Column(FieldId(field))), Box::new(lit(0))),
    )
    .unwrap()
}
fn project(input: Plan, id: u64, alias: u64) -> Plan {
    let mut v: Vec<_> = (0..3)
        .map(|n| Projection {
            id: FieldId(alias + n),
            name: format!("p{n}"),
            expr: Expr::Column(FieldId(id + n)),
        })
        .collect();
    v.push(Projection {
        id: FieldId(alias + 3),
        name: "plus".into(),
        expr: Expr::Add(Box::new(Expr::Column(FieldId(id + 1))), Box::new(lit(1))),
    });
    Plan::project(input, v).unwrap()
}
fn input(id: u64, relation: u64, alias: u64, filter_above: bool) -> Plan {
    let src = Plan::source(RelationId(relation), schema(id));
    if filter_above {
        filter(project(src, id, alias), alias + 2)
    } else {
        project(filter(src, id + 2), id, alias)
    }
}
fn plan(left_above: bool, right_above: bool) -> Plan {
    Plan::inner_join(
        input(1, 1, 11, left_above),
        input(4, 2, 21, right_above),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 64,
        bytes: 20_000_000,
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
fn grouped_computed_count_matches_raw_and_reference_at_every_cut() {
    let (ls, rs) = (schema(1), schema(4));
    let (a, null, excluded, null_gate, b, rn) = (
        row(&ls, 1, Some(2), Some(1)),
        row(&ls, 1, None, Some(1)),
        row(&ls, 1, Some(3), Some(0)),
        row(&ls, 1, Some(3), None),
        row(&rs, 1, Some(4), Some(1)),
        row(&rs, 1, None, Some(1)),
    );
    for la in [false, true] {
        for ra in [false, true] {
            let p = Plan::count(
                plan(la, ra),
                vec![FieldId(14)],
                Some(Expr::Column(FieldId(24))),
                FieldId(30),
                "n".into(),
            )
            .unwrap();
            let output = |key: Option<i64>, n| {
                Row::new(
                    p.schema(),
                    vec![key.map_or(Value::Null, Value::BigInt), Value::BigInt(n)],
                )
                .unwrap()
            };
            let cuts = [
                (
                    vec![
                        (a.clone(), 2),
                        (null.clone(), 1),
                        (excluded.clone(), 1),
                        (null_gate.clone(), 1),
                    ],
                    vec![(b.clone(), 3), (rn.clone(), 1)],
                    vec![(output(Some(3), 6), 1), (output(None, 3), 1)],
                ),
                (
                    vec![(a.clone(), -1), (excluded.clone(), -1)],
                    vec![(b.clone(), -1)],
                    vec![(output(Some(3), 2), 1), (output(None, 2), 1)],
                ),
                (
                    vec![(a.clone(), -1), (null.clone(), -1), (null_gate.clone(), -1)],
                    vec![(b.clone(), -2), (rn.clone(), -1)],
                    vec![],
                ),
            ];
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            assert!(e.output().is_empty());
            let (mut l, mut r, mut actual) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
            for (epoch, (lc, rc, expected)) in cuts.into_iter().enumerate() {
                add(&mut actual, e.apply(Epoch(epoch as u64), &lc, &rc).unwrap());
                add(&mut l, &lc);
                add(&mut r, &rc);
                let raw = expected.into_iter().collect();
                assert_eq!(actual, raw, "la={la}, ra={ra}, epoch={epoch}");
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
                            bytes: 20_000_000,
                            work: 100_000_000
                        }
                    )
                    .unwrap(),
                    raw
                );
            }
            assert_eq!(
                e.apply(Epoch(3), &vec![(excluded.clone(), -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(3));
            assert!(e.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
        }
    }
}

#[test]
fn masking_and_unmatched_overflow_retry_on_both_roles() {
    let (ls, rs) = (schema(1), schema(4));
    for right in [false, true] {
        for above in [false, true] {
            let p = Plan::count(
                if right {
                    plan(false, above)
                } else {
                    plan(above, false)
                },
                vec![],
                None,
                FieldId(30),
                "n".into(),
            )
            .unwrap();
            let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            assert_eq!(e.output(), &[(out(0), 1)]);
            let bad = row(if right { &rs } else { &ls }, 99, Some(i64::MAX), Some(0));
            let l = row(&ls, 1, Some(2), Some(1));
            let r = row(&rs, 1, Some(4), Some(1));
            let (lc, rc) = if right {
                (vec![(l.clone(), 1)], vec![(bad.clone(), 1)])
            } else {
                (vec![(bad.clone(), 1)], vec![(r.clone(), 1)])
            };
            if above {
                assert_eq!(e.apply(Epoch(0), &lc, &rc), Err(Error::Overflow));
                assert_eq!(e.epoch(), Epoch(0));
                assert_eq!(e.output(), &[(out(0), 1)]);
                assert_eq!(
                    e.apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)]).unwrap(),
                    &[(out(0), -1), (out(1), 1)]
                );
            } else {
                assert!(e.apply(Epoch(0), &lc, &rc).unwrap().is_empty());
                let (lc, rc) = if right {
                    (vec![], vec![(bad, -1)])
                } else {
                    (vec![(bad, -1)], vec![])
                };
                assert!(e.apply(Epoch(1), &lc, &rc).unwrap().is_empty());
            }
        }
    }
}

#[test]
fn downstream_overflow_and_combined_state_reject_and_retry() {
    for la in [false, true] {
        for ra in [false, true] {
            let join = plan(la, ra);
            let p = Plan::count(join.clone(), vec![], None, FieldId(30), "n".into()).unwrap();
            let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
            let (a, b, c, d) = (
                row(&schema(1), 1, Some(2), Some(1)),
                row(&schema(4), 1, Some(4), Some(1)),
                row(&schema(1), 2, Some(2), Some(1)),
                row(&schema(4), 2, Some(4), Some(1)),
            );
            let w = 3_037_000_499i64;
            let (lc, rc) = (vec![(a.clone(), w), (c, w)], vec![(b.clone(), w), (d, w)]);
            let mut join_only = JoinEngine::new(&join, limits()).unwrap();
            assert_eq!(join_only.apply(Epoch(0), &lc, &rc).unwrap().len(), 2);
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            assert_eq!(e.apply(Epoch(0), &lc, &rc), Err(Error::Overflow));
            assert_eq!(e.epoch(), Epoch(0));
            assert_eq!(e.output(), &[(out(0), 1)]);
            assert_eq!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .unwrap(),
                &[(out(0), -1), (out(1), 1)]
            );
            let grouped = Plan::count(
                join.clone(),
                vec![FieldId(14)],
                None,
                FieldId(30),
                "n".into(),
            )
            .unwrap();
            let mut bound = limits();
            bound.state_rows = 2;
            let mut join_only = JoinEngine::new(&join, bound).unwrap();
            assert_eq!(
                join_only
                    .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .unwrap()
                    .len(),
                1
            );
            let mut e = JoinCountEngine::new(&grouped, bound).unwrap();
            assert_eq!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)]),
                Err(Error::StateLimit)
            );
            assert_eq!(e.epoch(), Epoch(0));
            assert!(e.output().is_empty());
            assert!(
                e.apply(Epoch(0), &vec![(a, 1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                e.apply(Epoch(1), &vec![], &vec![(b, -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert!(e.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
        }
    }
}

#[test]
fn excluded_huge_products_do_not_enter_count() {
    for right in [false, true] {
        for above in [false, true] {
            let p = Plan::count(
                if right {
                    plan(false, above)
                } else {
                    plan(above, false)
                },
                vec![],
                None,
                FieldId(30),
                "n".into(),
            )
            .unwrap();
            let out = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
            let (ls, rs) = (schema(1), schema(4));
            let excluded = row(if right { &rs } else { &ls }, 1, Some(2), Some(0));
            let passing = row(if right { &ls } else { &rs }, 1, Some(3), Some(1));
            let (lc, rc) = if right {
                (vec![(passing, i64::MAX)], vec![(excluded, i64::MAX)])
            } else {
                (vec![(excluded, i64::MAX)], vec![(passing, i64::MAX)])
            };
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            assert!(e.apply(Epoch(0), &lc, &rc).unwrap().is_empty());
            let sources = Sources::from([(RelationId(1), lc), (RelationId(2), rc)]);
            assert_eq!(
                evaluate(
                    &p,
                    &sources,
                    ReferenceLimits {
                        rows: 10_000,
                        bytes: 20_000_000,
                        work: 100_000_000
                    }
                )
                .unwrap(),
                BTreeMap::from([(out, 1)])
            );
        }
    }
}
