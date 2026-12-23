//! Total Boolean expressions used as join keys retain source-row identity.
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
fn computed_keys_collide_without_losing_raw_identity() {
    let p = plan();
    let (ls, rs) = (schema(1), schema(3));
    let (a, b, n, x, y) = (
        row(&ls, 1, Some(2)),
        row(&ls, 2, Some(-1)),
        row(&ls, 3, None),
        row(&rs, 8, Some(2)),
        row(&rs, 9, Some(0)),
    );
    let joined = |l: &Row, lf: bool, r: &Row, rf: bool| {
        let mut v = l.values().to_vec();
        v.push(Value::Boolean(lf));
        v.extend_from_slice(r.values());
        v.push(Value::Boolean(rf));
        Row::new(p.schema(), v).unwrap()
    };
    let first = BTreeMap::from([
        (joined(&a, true, &x, true), 6),
        (joined(&b, false, &y, false), 2),
    ]);
    let second = BTreeMap::from([(joined(&a, true, &x, true), 2)]);
    let cuts = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (n.clone(), 1)],
            vec![(x.clone(), 3), (y.clone(), 2)],
            first,
        ),
        (
            vec![(a.clone(), -1), (b.clone(), -1)],
            vec![(x.clone(), -1), (y, -2)],
            second,
        ),
        (vec![(a, -1), (n, -1)], vec![(x, -2)], BTreeMap::new()),
    ];
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let (mut l, mut r, mut out) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for (epoch, (lc, rc, wanted)) in cuts.into_iter().enumerate() {
        add(&mut out, e.apply(Epoch(epoch as u64), &lc, &rc).unwrap());
        add(&mut l, &lc);
        add(&mut r, &rc);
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
        assert_eq!(out, wanted);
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
    assert_eq!(
        e.apply(Epoch(3), &vec![(b, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert!(e.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
}
#[test]
fn computed_key_shapes_fail_closed_and_zero_weight_is_validated() {
    let p = plan();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let good = row(&schema(3), 1, Some(2));
    let wrong_schema = Schema::new(vec![
        schema(1).fields()[0].clone(),
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap();
    let wrong = Row::new(&wrong_schema, vec![Value::BigInt(1), Value::Boolean(true)]).unwrap();
    assert!(matches!(
        e.apply(Epoch(0), &vec![(wrong, 0)], &vec![(good.clone(), 1)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![], &vec![(good, 1)])
            .unwrap()
            .is_empty()
    );
    let computed = input(1, 1, 11, 0);
    let other = input(1, 1, 21, 1);
    let self_join = Plan::inner_join(computed, other, vec![(FieldId(13), FieldId(23))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&self_join, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let count = Plan::count(p, vec![], None, FieldId(30), "n".into()).unwrap();
    let engine = JoinCountEngine::new(&count, limits()).unwrap();
    assert_eq!(
        engine.output(),
        &[(Row::new(count.schema(), vec![Value::BigInt(0)]).unwrap(), 1)]
    );
}

#[test]
fn absent_raw_row_with_same_computed_key_rejects_and_retries() {
    let p = plan();
    let a = row(&schema(1), 1, Some(2));
    let absent = row(&schema(1), 9, Some(3));
    let x = row(&schema(3), 1, Some(2));
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(x.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(absent.clone(), -1)], &vec![(x.clone(), 1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let changes = e
        .apply(Epoch(1), &vec![(a, -1), (absent, 1)], &vec![])
        .unwrap();
    assert_eq!(changes.len(), 2);
    assert!(changes.iter().any(|(_, w)| *w == -1));
    assert!(changes.iter().any(|(_, w)| *w == 1));
}

#[test]
fn computed_key_state_limit_rejects_and_retries() {
    let p = plan();
    let a = row(&schema(1), 1, Some(2));
    let b = row(&schema(3), 1, Some(2));
    let mut bound = limits();
    bound.state_rows = 1;
    let mut e = JoinEngine::new(&p, bound).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn derived_boolean_key_can_match_an_original_boolean_field() {
    let left = input(1, 1, 11, 0);
    let right_schema = Schema::new(vec![
        Field {
            id: FieldId(3),
            name: "flag".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
        Field {
            id: FieldId(4),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let p = Plan::inner_join(
        left,
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(13), FieldId(3))],
    )
    .unwrap();
    let a = row(&schema(1), 1, Some(2));
    let r = Row::new(&right_schema, vec![Value::Boolean(true), Value::BigInt(9)]).unwrap();
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(2),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::BigInt(9),
        ],
    )
    .unwrap();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 2)], &vec![(r.clone(), 3)])
            .unwrap(),
        &[(expected.clone(), 6)]
    );
    let sources = Sources::from([(RelationId(1), vec![(a, 2)]), (RelationId(2), vec![(r, 3)])]);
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
        BTreeMap::from([(expected, 6)])
    );
}

#[test]
fn computed_key_work_and_byte_exhaustion_retry() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan();
        let a = row(&schema(1), 1, Some(2));
        let b = row(&schema(3), 1, Some(2));
        for bytes in [false, true] {
            let mut bound = limits();
            if bytes {
                bound.bytes = 9_000;
            } else {
                // Calibrate to the exact single-input admission boundary.
                let mut lo = 0;
                let mut hi = bound.work;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut probe = bound;
                    probe.work = mid;
                    let admitted = JoinEngine::new(&p, probe).is_ok_and(|mut engine| {
                        engine
                            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
                            .is_ok()
                    });
                    if admitted {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                bound.work = lo;
            }
            let mut e = JoinEngine::new(&p, bound).unwrap();
            let err = if bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)]),
                Err(err)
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
fn computed_keys_with_filtered_inputs_are_admitted_but_count_is_rejected() {
    let yes = || Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    for computed_left in [false, true] {
        for kind in 0..3 {
            let (computed, bool_relation, bool_id, alias) = if computed_left {
                (input(1, 1, 11, 0), 2, 3, 21)
            } else {
                (input(2, 3, 21, 0), 1, 1, 11)
            };
            let s = Schema::new(vec![Field {
                id: FieldId(bool_id),
                name: "flag".into(),
                data_type: LogicalType::Boolean,
                nullable: true,
            }])
            .unwrap();
            let src = Plan::source(RelationId(bool_relation), s.clone());
            let project = |p| {
                Plan::project(
                    p,
                    vec![
                        Projection {
                            id: FieldId(alias),
                            name: "flag".into(),
                            expr: Expr::Column(FieldId(bool_id)),
                        },
                        Projection {
                            id: FieldId(alias + 1),
                            name: "extra".into(),
                            expr: lit(7),
                        },
                    ],
                )
                .unwrap()
            };
            let (other, other_key) = match kind {
                0 => (Plan::filter(src, yes()).unwrap(), FieldId(bool_id)),
                1 => (Plan::filter(project(src), yes()).unwrap(), FieldId(alias)),
                _ => (project(Plan::filter(src, yes()).unwrap()), FieldId(alias)),
            };
            let (left, right, key) = if computed_left {
                (computed, other, (FieldId(13), other_key))
            } else {
                (other, computed, (other_key, FieldId(23)))
            };
            let p = Plan::inner_join(left, right, vec![key]).unwrap();
            let computed_row = row(&schema(if computed_left { 1 } else { 3 }), 1, Some(2));
            let other_row = Row::new(&s, vec![Value::Boolean(true)]).unwrap();
            let computed_output = vec![Value::BigInt(1), Value::BigInt(2), Value::Boolean(true)];
            let mut other_output = vec![Value::Boolean(true)];
            if kind != 0 {
                other_output.push(Value::BigInt(7));
            }
            let mut values = if computed_left {
                computed_output.clone()
            } else {
                other_output.clone()
            };
            values.extend(if computed_left {
                other_output
            } else {
                computed_output
            });
            let expected = Row::new(p.schema(), values).unwrap();
            let (l, r) = if computed_left {
                (computed_row, other_row)
            } else {
                (other_row, computed_row)
            };
            let mut engine = JoinEngine::new(&p, limits()).unwrap();
            assert_eq!(
                engine
                    .apply(Epoch(0), &vec![(l, 2)], &vec![(r, 3)])
                    .unwrap(),
                &[(expected, 6)],
                "computed_left={computed_left} kind={kind}"
            );
            let count = Plan::count(p, vec![], None, FieldId(30), "n".into()).unwrap();
            assert!(matches!(
                JoinCountEngine::new(&count, limits()),
                Err(Error::UnsupportedPlan)
            ));
        }
    }
}

#[test]
fn computed_key_count_accepts_either_input() {
    for computed_left in [false, true] {
        let (computed, bool_relation, bool_id) = if computed_left {
            (input(1, 1, 11, 0), 2, 3)
        } else {
            (input(2, 3, 21, 0), 1, 1)
        };
        let s = Schema::new(vec![Field {
            id: FieldId(bool_id),
            name: "flag".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        }])
        .unwrap();
        let other = Plan::source(RelationId(bool_relation), s.clone());
        let (left, right, key) = if computed_left {
            (computed, other, (FieldId(13), FieldId(bool_id)))
        } else {
            (other, computed, (FieldId(bool_id), FieldId(23)))
        };
        let join = Plan::inner_join(left, right, vec![key]).unwrap();
        assert!(JoinEngine::new(&join, limits()).is_ok());
        let count = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
        let computed_row = row(&schema(if computed_left { 1 } else { 3 }), 1, Some(2));
        let other_row = Row::new(&s, vec![Value::Boolean(true)]).unwrap();
        let (l, r) = if computed_left {
            (computed_row, other_row)
        } else {
            (other_row, computed_row)
        };
        let result = |n| Row::new(count.schema(), vec![Value::BigInt(n)]).unwrap();
        let mut engine = JoinCountEngine::new(&count, limits()).unwrap();
        assert_eq!(engine.output(), &[(result(0), 1)]);
        assert_eq!(
            engine
                .apply(Epoch(0), &vec![(l, 2)], &vec![(r, 3)])
                .unwrap(),
            &[(result(0), -1), (result(6), 1)]
        );
    }
}
