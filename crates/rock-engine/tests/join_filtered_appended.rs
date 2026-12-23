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
fn all_orders_match_raw_and_reference_cuts() {
    let (ls, rs) = (schema(1), schema(4));
    let (a, no, null, b) = (
        row(&ls, 1, Some(2), Some(1)),
        row(&ls, 1, Some(3), Some(0)),
        row(&ls, 1, None, None),
        row(&rs, 1, Some(4), Some(1)),
    );
    for la in [false, true] {
        for ra in [false, true] {
            let p = plan(la, ra);
            let expected = Row::new(
                p.schema(),
                vec![
                    Value::BigInt(1),
                    Value::BigInt(2),
                    Value::BigInt(1),
                    Value::BigInt(3),
                    Value::BigInt(1),
                    Value::BigInt(4),
                    Value::BigInt(1),
                    Value::BigInt(5),
                ],
            )
            .unwrap();
            let mut e = JoinEngine::new(&p, limits()).unwrap();
            let (mut l, mut r, mut out) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
            let cuts = [
                (
                    vec![(a.clone(), 2), (no.clone(), 1), (null.clone(), 1)],
                    vec![(b.clone(), 3)],
                    6,
                ),
                (
                    vec![(a.clone(), -1), (no.clone(), -1)],
                    vec![(b.clone(), -1)],
                    2,
                ),
                (
                    vec![(a.clone(), -1), (null.clone(), -1)],
                    vec![(b.clone(), -2)],
                    0,
                ),
            ];
            for (epoch, (lc, rc, w)) in cuts.into_iter().enumerate() {
                add(&mut out, e.apply(Epoch(epoch as u64), &lc, &rc).unwrap());
                add(&mut l, &lc);
                add(&mut r, &rc);
                let raw = if w == 0 {
                    BTreeMap::new()
                } else {
                    BTreeMap::from([(expected.clone(), w)])
                };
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
                assert_eq!(out, raw);
                assert_eq!(
                    evaluate(
                        &p,
                        &sources,
                        ReferenceLimits {
                            rows: 10000,
                            bytes: 20_000_000,
                            work: 100_000_000
                        }
                    )
                    .unwrap(),
                    raw
                );
            }
            assert_eq!(
                e.apply(Epoch(3), &vec![(no.clone(), -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(3));
            assert!(e.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
        }
    }
}
#[test]
fn filter_before_project_masks_overflow_but_filter_after_does_not() {
    let (ls, rs) = (schema(1), schema(4));
    for right_role in [false, true] {
        for above in [false, true] {
            let p = if right_role {
                plan(false, above)
            } else {
                plan(above, false)
            };
            let bad = if right_role {
                row(&rs, 99, Some(i64::MAX), Some(0))
            } else {
                row(&ls, 99, Some(i64::MAX), Some(0))
            };
            let good_l = row(&ls, 1, Some(2), Some(1));
            let good_r = row(&rs, 1, Some(4), Some(1));
            let (lc, rc) = if right_role {
                (vec![(good_l.clone(), 1)], vec![(bad.clone(), 1)])
            } else {
                (vec![(bad.clone(), 1)], vec![(good_r.clone(), 1)])
            };
            let mut e = JoinEngine::new(&p, limits()).unwrap();
            if above {
                assert_eq!(e.apply(Epoch(0), &lc, &rc), Err(Error::Overflow));
                assert_eq!(e.epoch(), Epoch(0));
                assert_eq!(
                    e.apply(Epoch(0), &vec![(good_l, 1)], &vec![(good_r, 1)])
                        .unwrap()
                        .len(),
                    1
                );
            } else {
                assert!(e.apply(Epoch(0), &lc, &rc).unwrap().is_empty());
                let (l, r) = if right_role {
                    (vec![], vec![(bad, -1)])
                } else {
                    (vec![(bad, -1)], vec![])
                };
                assert!(e.apply(Epoch(1), &l, &r).unwrap().is_empty());
            }
        }
    }
}
#[test]
fn appended_computed_keys_are_admitted_but_self_join_stays_rejected() {
    for above in [false, true] {
        let nested = input(1, 1, 11, above);
        let other = input(4, 2, 21, above);
        let count = Plan::count(
            Plan::inner_join(
                nested.clone(),
                other.clone(),
                vec![(FieldId(11), FieldId(21))],
            )
            .unwrap(),
            vec![],
            None,
            FieldId(30),
            "n".into(),
        )
        .unwrap();
        assert!(JoinCountEngine::new(&count, limits()).is_ok());
        let bad_key =
            Plan::inner_join(nested.clone(), other, vec![(FieldId(14), FieldId(24))]).unwrap();
        assert!(JoinEngine::new(&bad_key, limits()).is_ok());
        let alias = input(1, 1, 21, above);
        let self_join = Plan::inner_join(nested, alias, vec![(FieldId(11), FieldId(21))]).unwrap();
        assert!(matches!(
            JoinEngine::new(&self_join, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
}

#[test]
fn count_accepts_filtered_appended_input_on_either_role() {
    for left_role in [false, true] {
        for above in [false, true] {
            let (left, right, key) = if left_role {
                (
                    input(1, 1, 11, above),
                    Plan::source(RelationId(2), schema(4)),
                    (FieldId(11), FieldId(4)),
                )
            } else {
                (
                    Plan::source(RelationId(1), schema(1)),
                    input(4, 2, 21, above),
                    (FieldId(1), FieldId(21)),
                )
            };
            let join = Plan::inner_join(left, right, vec![key]).unwrap();
            assert!(JoinEngine::new(&join, limits()).is_ok());
            let count = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
            assert!(JoinCountEngine::new(&count, limits()).is_ok());
        }
    }
}

#[test]
fn filter_above_projection_uses_the_appended_field() {
    let (ls, rs) = (schema(1), schema(4));
    let src = Plan::source(RelationId(1), ls.clone());
    let left = filter(project(src, 1, 11), 14);
    let p = Plan::inner_join(
        left,
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(11), FieldId(4))],
    )
    .unwrap();
    let a = row(&ls, 1, Some(-1), Some(1));
    let b = row(&ls, 1, Some(2), Some(1));
    let r = row(&rs, 1, Some(4), Some(1));
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(2),
            Value::BigInt(1),
            Value::BigInt(3),
            Value::BigInt(1),
            Value::BigInt(4),
            Value::BigInt(1),
        ],
    )
    .unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a, 1), (b, 2)], &vec![(r, 3)])
            .unwrap(),
        &[(expected, 6)]
    );
}
#[test]
fn combined_state_limit_counts_excluded_rows_and_retries() {
    let p = plan(false, true);
    let a = row(&schema(1), 1, Some(2), Some(0));
    let b = row(&schema(4), 1, Some(4), Some(1));
    let mut bound = limits();
    bound.state_rows = 1;
    let mut e = JoinEngine::new(&p, bound).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(a, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn filter_and_projection_work_and_bytes_are_retryable() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan(false, true);
        let base = Plan::inner_join(
            project(Plan::source(RelationId(1), schema(1)), 1, 11),
            project(Plan::source(RelationId(2), schema(4)), 4, 21),
            vec![(FieldId(11), FieldId(21))],
        )
        .unwrap();
        let a = row(&schema(1), 1, Some(2), Some(1));
        let b = row(&schema(4), 1, Some(4), Some(1));
        for bytes in [false, true] {
            let mut bound = limits();
            if bytes {
                bound.bytes = 11_500;
            } else {
                let mut lo = 0;
                let mut hi = bound.work;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut probe = bound;
                    probe.work = mid;
                    let direct_ok = JoinEngine::new(&base, probe).is_ok_and(|mut e| {
                        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                            .is_ok()
                    });
                    let partial_ok = JoinEngine::new(&p, probe).is_ok_and(|mut e| {
                        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![]).is_ok()
                    });
                    if direct_ok && partial_ok {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                bound.work = lo;
            }
            let mut direct = JoinEngine::new(&base, bound).unwrap();
            assert_eq!(
                direct
                    .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .unwrap()
                    .len(),
                1
            );
            let mut e = JoinEngine::new(&p, bound).unwrap();
            let error = if bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)]),
                Err(error)
            );
            assert_eq!(e.epoch(), Epoch(0));
            assert!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn excluded_products_are_filtered_before_join_weight_overflow() {
    let (ls, rs) = (schema(1), schema(4));
    for right_role in [false, true] {
        for above in [false, true] {
            let p = if right_role {
                plan(false, above)
            } else {
                plan(above, false)
            };
            let excluded = if right_role {
                row(&rs, 1, Some(2), Some(0))
            } else {
                row(&ls, 1, Some(2), Some(0))
            };
            let passing = if right_role {
                row(&rs, 1, Some(2), Some(1))
            } else {
                row(&ls, 1, Some(2), Some(1))
            };
            let other = if right_role {
                row(&ls, 1, Some(3), Some(1))
            } else {
                row(&rs, 1, Some(3), Some(1))
            };
            let (lc, rc) = if right_role {
                (
                    vec![(other.clone(), i64::MAX)],
                    vec![(excluded.clone(), i64::MAX)],
                )
            } else {
                (
                    vec![(excluded.clone(), i64::MAX)],
                    vec![(other.clone(), i64::MAX)],
                )
            };
            let mut e = JoinEngine::new(&p, limits()).unwrap();
            assert!(e.apply(Epoch(0), &lc, &rc).unwrap().is_empty());
            let sources = Sources::from([(RelationId(1), lc), (RelationId(2), rc)]);
            assert!(
                evaluate(
                    &p,
                    &sources,
                    ReferenceLimits {
                        rows: 10_000,
                        bytes: 20_000_000,
                        work: 100_000_000
                    }
                )
                .unwrap()
                .is_empty()
            );
            let (lc, rc) = if right_role {
                (vec![], vec![(passing.clone(), 2)])
            } else {
                (vec![(passing.clone(), 2)], vec![])
            };
            assert_eq!(e.apply(Epoch(1), &lc, &rc), Err(Error::Overflow));
            assert_eq!(e.epoch(), Epoch(1));
            let (lc, rc) = if right_role {
                (vec![], vec![(passing, 1)])
            } else {
                (vec![(passing, 1)], vec![])
            };
            let output = e.apply(Epoch(1), &lc, &rc).unwrap();
            assert_eq!(output.len(), 1);
            assert_eq!(output[0].1, i64::MAX);
        }
    }
}
