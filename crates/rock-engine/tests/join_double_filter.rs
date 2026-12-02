use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use std::collections::BTreeMap;

fn schema(key: u64, value: u64) -> Schema {
    Schema::new(
        [key, value]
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
fn row(schema: &Schema, key: i64, value: Option<i64>) -> Row {
    Row::new(
        schema,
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
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn nested(s: Schema, rel: u64, key: u64, value: u64) -> Plan {
    let source = Plan::source(RelationId(rel), s);
    let inner = Plan::filter(
        source,
        Expr::Greater(Box::new(Expr::Column(FieldId(key))), Box::new(lit(0))),
    )
    .unwrap();
    Plan::filter(
        inner,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(value))),
                Box::new(lit(1)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap()
}
fn plan() -> Plan {
    Plan::inner_join(
        nested(schema(1, 2), 1, 1, 2),
        nested(schema(3, 4), 2, 3, 4),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
#[test]
fn nested_filters_mask_errors_and_preserve_retained_rows() {
    let p = plan();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let l = row(&schema(1, 2), 0, Some(i64::MAX));
    let r = row(&schema(3, 4), 0, Some(i64::MAX));
    assert!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)])
            .unwrap()
            .is_empty()
    );
    let good_l = row(&schema(1, 2), 1, Some(1));
    let good_r = row(&schema(3, 4), 1, Some(2));
    let bad = row(&schema(1, 2), 2, Some(i64::MAX));
    assert_eq!(
        e.apply(Epoch(2), &vec![(bad, 1)], &vec![(good_r.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(1),
            Value::BigInt(1),
            Value::BigInt(2),
        ],
    )
    .unwrap();
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(good_l.clone(), 2)],
            &vec![(good_r.clone(), 3)]
        )
        .unwrap(),
        &[(expected.clone(), 6)]
    );
    let sources = Sources::from([
        (RelationId(1), vec![(good_l, 2)]),
        (RelationId(2), vec![(good_r, 3)]),
    ]);
    assert_eq!(
        evaluate(
            &p,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected, 6)])
    );
}
#[test]
fn count_nested_filtered_inputs_keeps_empty_and_rolls_back() {
    let p = Plan::count(plan(), vec![], None, FieldId(10), "n".into()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(out(0), 1)]);
    let l = row(&schema(1, 2), 1, Some(1));
    let r = row(&schema(3, 4), 1, Some(2));
    let bad = row(&schema(3, 4), 2, Some(i64::MAX));
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), &[(out(0), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 2)], &vec![(r, 3)]).unwrap(),
        &[(out(0), -1), (out(6), 1)]
    );
}

#[test]
fn nested_self_join_roles_and_key_modes_match_raw_and_reference() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    for nested_left in [false, true] {
        for different_keys in [false, true] {
            let filtered = nested(s.clone(), 1, 1, 2);
            let renamed = Plan::project(
                Plan::source(RelationId(1), s.clone()),
                vec![
                    Projection {
                        id: FieldId(3),
                        name: "k".into(),
                        expr: Expr::Column(FieldId(1)),
                    },
                    Projection {
                        id: FieldId(4),
                        name: "v".into(),
                        expr: Expr::Column(FieldId(2)),
                    },
                ],
            )
            .unwrap();
            let (left, right, keys) = if nested_left {
                (
                    filtered,
                    renamed,
                    (FieldId(1), FieldId(if different_keys { 4 } else { 3 })),
                )
            } else {
                (
                    renamed,
                    filtered,
                    (FieldId(3), FieldId(if different_keys { 2 } else { 1 })),
                )
            };
            let p = Plan::inner_join(left, right, vec![keys]).unwrap();
            let pass = row(&s, 1, Some(1));
            let excluded = row(&s, 0, Some(i64::MAX));
            let wanted = Row::new(
                p.schema(),
                vec![
                    Value::BigInt(1),
                    Value::BigInt(1),
                    Value::BigInt(1),
                    Value::BigInt(1),
                ],
            )
            .unwrap();
            let mut e = JoinEngine::new(&p, limits()).unwrap();
            assert_eq!(
                e.apply_self(Epoch(0), &vec![(pass.clone(), 2), (excluded.clone(), 1)])
                    .unwrap(),
                &[(wanted.clone(), 4)]
            );
            assert_eq!(
                evaluate(
                    &p,
                    &Sources::from([(
                        RelationId(1),
                        vec![(pass.clone(), 2), (excluded.clone(), 1)]
                    )]),
                    ReferenceLimits {
                        rows: 1000,
                        bytes: 10_000_000,
                        work: 100_000_000
                    }
                )
                .unwrap(),
                BTreeMap::from([(wanted.clone(), 4)])
            );
            let counted = Plan::count(p.clone(), vec![], None, FieldId(10), "n".into()).unwrap();
            let out = |n| Row::new(counted.schema(), vec![Value::BigInt(n)]).unwrap();
            let mut count = JoinCountEngine::new(&counted, limits()).unwrap();
            assert_eq!(count.output(), &[(out(0), 1)]);
            assert_eq!(
                count
                    .apply_self(Epoch(0), &vec![(pass.clone(), 2), (excluded.clone(), 1)])
                    .unwrap(),
                &[(out(0), -1), (out(4), 1)]
            );
            let delta = count
                .apply_self(Epoch(1), &vec![(pass.clone(), -1), (excluded.clone(), -1)])
                .unwrap();
            assert_eq!(
                delta.iter().cloned().collect::<BTreeMap<_, _>>(),
                BTreeMap::from([(out(1), 1), (out(4), -1)])
            );
            assert_eq!(
                e.apply_self(Epoch(1), &vec![(pass, -1), (excluded, -1)])
                    .unwrap(),
                &[(wanted, -3)]
            );
        }
    }
}

#[test]
fn filtered_nested_join_count_late_overflow_and_retry() {
    let p = Plan::count(plan(), vec![], None, FieldId(10), "n".into()).unwrap();
    let value = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let l = row(&schema(1, 2), 1, Some(1));
    let r = row(&schema(3, 4), 1, Some(2));
    let other = row(&schema(1, 2), 1, Some(3));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    e.apply(Epoch(0), &vec![(l, i64::MAX)], &vec![(r, 1)])
        .unwrap();
    assert_eq!(
        e.apply(Epoch(1), &vec![(other, 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(value(0), -1), (value(i64::MAX), 1)]);
    assert!(e.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
}

#[test]
fn nested_filter_source_validation_and_resource_exhaustion_retry() {
    let p = plan();
    let l = row(&schema(1, 2), 1, Some(1));
    let r = row(&schema(3, 4), 1, Some(2));
    let wrong = Row::new(
        &Schema::new(vec![Field {
            id: FieldId(1),
            name: "wrong".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        }])
        .unwrap(),
        vec![Value::Boolean(true)],
    )
    .unwrap();
    for left_side in [false, true] {
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let (lc, rc) = if left_side {
            (vec![(wrong.clone(), 0)], vec![(r.clone(), 1)])
        } else {
            (vec![(l.clone(), 1)], vec![(wrong.clone(), 0)])
        };
        assert!(matches!(
            e.apply(Epoch(0), &lc, &rc),
            Err(Error::InvalidRow(_))
        ));
        assert_eq!(e.epoch(), Epoch(0));
        assert_eq!(
            e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
                .unwrap()
                .len(),
            1
        );
    }
    let mut bound = limits();
    bound.state_rows = 1;
    let mut e = JoinEngine::new(&p, bound).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn nested_filter_work_rejects_with_same_epoch_retry() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan();
        let l = row(&schema(1, 2), 1, Some(1));
        let r = row(&schema(3, 4), 1, Some(2));
        let mut bound = limits();
        bound.work = 3_000_000;
        let mut e = JoinEngine::new(&p, bound).unwrap();
        assert_eq!(
            e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)]),
            Err(Error::WorkLimit)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert!(
            e.apply(Epoch(0), &vec![(l, 1)], &vec![])
                .unwrap()
                .is_empty()
        );
    }
}

// A single matched pair fits in 9,000 bytes on the measured host; it is not a
// byte-exhaustion witness (see the retained exploratory log).
#[test]
fn nested_filter_single_pair_fits_measured_byte_limit() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan();
        let mut bound = limits();
        bound.bytes = 9_000;
        let mut e = JoinEngine::new(&p, bound).unwrap();
        let l = row(&schema(1, 2), 1, Some(1));
        let r = row(&schema(3, 4), 1, Some(2));
        assert_eq!(
            e.apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)])
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn deeper_filter_or_filter_projection_chains_stay_rejected() {
    use rock_algebra::Projection;
    let yes = || Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    for nested_left in [false, true] {
        let (schema_id, alias, relation) = if nested_left { (1, 11, 1) } else { (3, 21, 2) };
        let s = schema(schema_id, schema_id + 1);
        let source = Plan::source(RelationId(relation), s.clone());
        let triple =
            Plan::filter(nested(s.clone(), relation, schema_id, schema_id + 1), yes()).unwrap();
        let projections = vec![
            Projection {
                id: FieldId(alias),
                name: "k".into(),
                expr: Expr::Column(FieldId(schema_id)),
            },
            Projection {
                id: FieldId(alias + 1),
                name: "v".into(),
                expr: Expr::Column(FieldId(schema_id + 1)),
            },
        ];
        let nested_above_project = Plan::filter(
            Plan::filter(
                Plan::project(source.clone(), projections.clone()).unwrap(),
                yes(),
            )
            .unwrap(),
            yes(),
        )
        .unwrap();
        let project_above_nested =
            Plan::project(nested(s, relation, schema_id, schema_id + 1), projections).unwrap();
        for (input, key) in [
            (triple, FieldId(schema_id)),
            (nested_above_project, FieldId(alias)),
            (project_above_nested, FieldId(alias)),
        ] {
            let other = if nested_left {
                Plan::source(RelationId(2), schema(3, 4))
            } else {
                Plan::source(RelationId(1), schema(1, 2))
            };
            let (l, r, keys) = if nested_left {
                (input, other, (key, FieldId(3)))
            } else {
                (other, input, (FieldId(1), key))
            };
            let join = Plan::inner_join(l, r, vec![keys]).unwrap();
            assert!(matches!(
                JoinEngine::new(&join, limits()),
                Err(Error::UnsupportedPlan)
            ));
            let count = Plan::count(join, vec![], None, FieldId(40), "n".into()).unwrap();
            assert!(matches!(
                JoinCountEngine::new(&count, limits()),
                Err(Error::UnsupportedPlan)
            ));
        }
    }
}

#[test]
fn nested_filter_and_opposite_fallible_key_keep_masking_and_atomicity() {
    use rock_algebra::Projection;
    for nested_left in [false, true] {
        let (nested_id, other_id, alias, nested_rel, other_rel) = if nested_left {
            (1, 3, 21, 1, 2)
        } else {
            (3, 1, 11, 2, 1)
        };
        let nested_schema = schema(nested_id, nested_id + 1);
        let other_schema = schema(other_id, other_id + 1);
        let double = nested(nested_schema.clone(), nested_rel, nested_id, nested_id + 1);
        let projected = Plan::project(
            Plan::source(RelationId(other_rel), other_schema.clone()),
            vec![
                Projection {
                    id: FieldId(alias),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(other_id)),
                },
                Projection {
                    id: FieldId(alias + 1),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(other_id + 1)),
                },
                Projection {
                    id: FieldId(alias + 2),
                    name: "plus".into(),
                    expr: Expr::Add(
                        Box::new(Expr::Column(FieldId(other_id + 1))),
                        Box::new(lit(1)),
                    ),
                },
            ],
        )
        .unwrap();
        let (left, right, key) = if nested_left {
            (double, projected, (FieldId(nested_id), FieldId(alias + 2)))
        } else {
            (projected, double, (FieldId(alias + 2), FieldId(nested_id)))
        };
        let p = Plan::inner_join(left, right, vec![key]).unwrap();
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let excluded = row(&nested_schema, 0, Some(i64::MAX));
        let zero = row(&other_schema, 7, Some(-1));
        let (l, r) = if nested_left {
            (vec![(excluded.clone(), 1)], vec![(zero, 1)])
        } else {
            (vec![(zero, 1)], vec![(excluded.clone(), 1)])
        };
        assert!(e.apply(Epoch(0), &l, &r).unwrap().is_empty());
        let pass = row(&nested_schema, 1, Some(1));
        let bad = row(&other_schema, 8, Some(i64::MAX));
        let (l, r) = if nested_left {
            (vec![(pass.clone(), 1)], vec![(bad, 1)])
        } else {
            (vec![(bad, 1)], vec![(pass.clone(), 1)])
        };
        assert_eq!(e.apply(Epoch(1), &l, &r), Err(Error::Overflow));
        assert_eq!(e.epoch(), Epoch(1));
        let good = row(&other_schema, 8, Some(0));
        let (l, r) = if nested_left {
            (vec![(pass, 1)], vec![(good, 1)])
        } else {
            (vec![(good, 1)], vec![(pass, 1)])
        };
        let wanted = if nested_left {
            vec![
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(8),
                Value::BigInt(0),
                Value::BigInt(1),
            ]
        } else {
            vec![
                Value::BigInt(8),
                Value::BigInt(0),
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(1),
            ]
        };
        let expected = Row::new(p.schema(), wanted).unwrap();
        assert_eq!(e.apply(Epoch(1), &l, &r).unwrap(), &[(expected, 1)]);
        let (l, r) = if nested_left {
            (vec![(excluded, -1)], vec![])
        } else {
            (vec![], vec![(excluded, -1)])
        };
        assert!(e.apply(Epoch(2), &l, &r).unwrap().is_empty());
        let count = Plan::count(p, vec![], None, FieldId(40), "n".into()).unwrap();
        assert!(matches!(
            JoinCountEngine::new(&count, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
}
