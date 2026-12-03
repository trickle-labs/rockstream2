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
    let inner = Plan::filter(
        inner,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(value))),
                Box::new(lit(1)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap();
    Plan::filter(
        inner,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap()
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
            assert_eq!(
                e.apply_self(Epoch(1), &vec![(excluded.clone(), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(
                count.apply_self(Epoch(1), &vec![(excluded.clone(), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(count.epoch(), Epoch(1));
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
fn three_filters_around_positional_rename_preserve_order() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    for project_position in 0..3 {
        let source = Plan::source(RelationId(1), s.clone());
        let rename = |input| {
            Plan::project(
                input,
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
            .unwrap()
        };
        let base = if project_position == 0 {
            rename(source.clone())
        } else {
            source.clone()
        };
        let first_key = if project_position == 0 { 3 } else { 1 };
        let first = Plan::filter(
            base,
            Expr::Greater(Box::new(Expr::Column(FieldId(first_key))), Box::new(lit(0))),
        )
        .unwrap();
        let first = if project_position == 1 {
            rename(first)
        } else {
            first
        };
        let value_id = if project_position == 2 { 2 } else { 4 };
        let second = Plan::filter(
            first,
            Expr::Greater(
                Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(value_id))),
                    Box::new(lit(1)),
                )),
                Box::new(lit(0)),
            ),
        )
        .unwrap();
        let filtered = Plan::filter(
            second,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let filtered = if project_position == 2 {
            rename(filtered)
        } else {
            filtered
        };
        let p = Plan::inner_join(filtered, source, vec![(FieldId(3), FieldId(1))]).unwrap();
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let good = row(&s, 1, Some(1));
        let hidden = row(&s, 0, Some(i64::MAX));
        let expected = Row::new(
            p.schema(),
            vec![
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(1),
            ],
        )
        .unwrap();
        assert_eq!(
            e.apply_self(Epoch(0), &vec![(good.clone(), 2), (hidden.clone(), 1)])
                .unwrap(),
            &[(expected.clone(), 4)]
        );
        let overflow = row(&s, 2, Some(i64::MAX));
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(hidden.clone(), -2), (overflow.clone(), 1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(overflow, 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(good, -1), (hidden, -1)])
                .unwrap(),
            &[(expected, -3)]
        );
    }
}

#[test]
fn grouped_self_count_fixed_limits_preserve_seed_and_retry() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    let left = nested(s.clone(), 1, 1, 2);
    let right = Plan::project(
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
    let join = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = Plan::count(join, vec![FieldId(1)], None, FieldId(10), "n".into()).unwrap();
    let seed = vec![(row(&s, 1, Some(1)), 1)];
    let retry = vec![(row(&s, 2, Some(2)), 1)];
    let drain = vec![(row(&s, 2, Some(2)), -1)];
    let many: Vec<_> = (10..18).map(|k| (row(&s, k, Some(k)), 1)).collect();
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
            e.apply_self(Epoch(0), &seed).is_ok()
                && e.apply_self(Epoch(1), &retry).is_ok()
                && e.apply_self(Epoch(2), &drain).is_ok()
        };
        let (mut lo, mut hi) = (
            0,
            match kind {
                0 => limits().work,
                1 => limits().bytes,
                2 => limits().state_rows,
                _ => limits().output_rows,
            },
        );
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut e = JoinCountEngine::new(&p, bound(lo)).unwrap();
        let mut clean = JoinCountEngine::new(&p, bound(lo)).unwrap();
        assert_eq!(
            e.apply_self(Epoch(0), &seed).unwrap(),
            clean.apply_self(Epoch(0), &seed).unwrap()
        );
        let before = e.output().to_vec();
        assert!(!before.is_empty());
        let error = match kind {
            0 => Error::WorkLimit,
            1 => Error::ByteLimit,
            2 => Error::StateLimit,
            _ => Error::OutputLimit,
        };
        assert_eq!(e.apply_self(Epoch(1), &many), Err(error));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        let absent = vec![(many[0].0.clone(), -1)];
        assert_eq!(
            e.apply_self(Epoch(1), &absent),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply_self(Epoch(1), &retry).unwrap(),
            clean.apply_self(Epoch(1), &retry).unwrap()
        );
        assert_eq!(
            e.apply_self(Epoch(2), &drain).unwrap(),
            clean.apply_self(Epoch(2), &drain).unwrap()
        );
        eprintln!("fixed self-count limit {kind}: {lo}");
    }
}

#[test]
fn self_chain_still_rejects_lossy_appended_and_numeric_sources() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    let source = Plan::source(RelationId(1), s.clone());
    let wrap = |mut plan: Plan| {
        for _ in 0..3 {
            plan = Plan::filter(
                plan,
                Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean,
                },
            )
            .unwrap();
        }
        plan
    };
    let alias = || {
        Plan::project(
            source.clone(),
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
        .unwrap()
    };
    let lossy = Plan::project(
        source.clone(),
        vec![Projection {
            id: FieldId(5),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let p = Plan::inner_join(wrap(lossy), alias(), vec![(FieldId(5), FieldId(3))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let appended = Plan::project(
        source.clone(),
        vec![
            Projection {
                id: FieldId(5),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(6),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(7),
                name: "extra".into(),
                expr: Expr::Column(FieldId(1)),
            },
        ],
    )
    .unwrap();
    let p = Plan::inner_join(wrap(appended), alias(), vec![(FieldId(5), FieldId(3))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let ns = Schema::new(vec![
        Field {
            id: FieldId(11),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(12),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let nsource = Plan::source(RelationId(7), ns.clone());
    let nright = Plan::project(
        nsource.clone(),
        vec![
            Projection {
                id: FieldId(21),
                name: "k".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(22),
                name: "n".into(),
                expr: Expr::Column(FieldId(12)),
            },
        ],
    )
    .unwrap();
    let p = Plan::inner_join(wrap(nsource), nright, vec![(FieldId(11), FieldId(21))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn both_alias_filter_chains_keep_distinct_role_predicates() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    for different_keys in [false, true] {
        let left = nested(s.clone(), 1, 1, 2);
        let right = Plan::project(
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
        let right = Plan::filter(
            right,
            Expr::Greater(Box::new(Expr::Column(FieldId(4))), Box::new(lit(0))),
        )
        .unwrap();
        let right = Plan::filter(
            right,
            Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(lit(1))),
        )
        .unwrap();
        let right = Plan::filter(
            right,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let p = Plan::inner_join(
            left,
            right,
            vec![(FieldId(1), FieldId(if different_keys { 4 } else { 3 }))],
        )
        .unwrap();
        let (a, b, hidden) = (
            row(&s, 1, Some(1)),
            row(&s, 2, Some(2)),
            row(&s, 0, Some(i64::MAX)),
        );
        let expected = Row::new(
            p.schema(),
            vec![
                Value::BigInt(2),
                Value::BigInt(2),
                Value::BigInt(2),
                Value::BigInt(2),
            ],
        )
        .unwrap();
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        assert_eq!(
            e.apply_self(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 2), (hidden.clone(), 1)]
            )
            .unwrap(),
            &[(expected.clone(), 4)]
        );
        assert_eq!(
            evaluate(
                &p,
                &Sources::from([(
                    RelationId(1),
                    vec![(a.clone(), 1), (b.clone(), 2), (hidden.clone(), 1)]
                )]),
                ReferenceLimits {
                    rows: 1000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            BTreeMap::from([(expected.clone(), 4)])
        );
        let counted = Plan::count(p.clone(), vec![], None, FieldId(10), "n".into()).unwrap();
        let output = |n| Row::new(counted.schema(), vec![Value::BigInt(n)]).unwrap();
        let mut count = JoinCountEngine::new(&counted, limits()).unwrap();
        assert_eq!(
            count
                .apply_self(Epoch(0), &vec![(a, 1), (b.clone(), 2), (hidden.clone(), 1)])
                .unwrap(),
            &[(output(0), -1), (output(4), 1)]
        );
        assert_eq!(
            count.apply_self(Epoch(1), &vec![(hidden.clone(), -2)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(count.epoch(), Epoch(1));
        assert_eq!(
            count
                .apply_self(Epoch(1), &vec![(b.clone(), -1), (hidden.clone(), -1)])
                .unwrap(),
            &[(output(4), -1), (output(1), 1)]
        );
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(hidden.clone(), -2)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(b, -1), (hidden, -1)])
                .unwrap(),
            &[(expected, -3)]
        );
    }
}

#[test]
fn unmatched_unmasked_predicate_error_rejects_then_retries() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    let left = nested(s.clone(), 1, 1, 2);
    let right = Plan::project(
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
    let right = Plan::filter(
        right,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let right = Plan::filter(
        right,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let p = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(3))]).unwrap();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let bad = row(&s, 2, Some(i64::MAX));
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(bad.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let good = row(&s, 2, Some(1));
    assert!(
        e.apply_self(Epoch(0), &vec![(good.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply_self(Epoch(1), &vec![(good, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn distinct_key_modes_select_different_cross_value_pairs() {
    use rock_algebra::Projection;
    let s = schema(1, 2);
    let a = row(&s, 1, Some(2));
    let b = row(&s, 2, Some(1));
    for different_keys in [false, true] {
        let left = nested(s.clone(), 1, 1, 2);
        let right = Plan::project(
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
        let right = Plan::filter(
            right,
            Expr::Greater(Box::new(Expr::Column(FieldId(4))), Box::new(lit(0))),
        )
        .unwrap();
        let right = Plan::filter(
            right,
            Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(lit(1))),
        )
        .unwrap();
        let right = Plan::filter(
            right,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let p = Plan::inner_join(
            left,
            right,
            vec![(FieldId(1), FieldId(if different_keys { 4 } else { 3 }))],
        )
        .unwrap();
        let values = if different_keys {
            vec![1, 2, 2, 1]
        } else {
            vec![2, 1, 2, 1]
        };
        let expected =
            Row::new(p.schema(), values.into_iter().map(Value::BigInt).collect()).unwrap();
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let batch = vec![(a.clone(), 1), (b.clone(), 1)];
        assert_eq!(
            e.apply_self(Epoch(0), &batch).unwrap(),
            &[(expected.clone(), 1)]
        );
        assert_eq!(
            evaluate(
                &p,
                &Sources::from([(RelationId(1), batch)]),
                ReferenceLimits {
                    rows: 1000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            BTreeMap::from([(expected, 1)])
        );
    }
}
