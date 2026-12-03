use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, Limits, UnionCountEngine};
fn bounds() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn f(id: u64, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable,
    }
}
fn one() -> Expr {
    Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    }
}
#[test]
fn lossy_staged_count_keeps_wide_null_group_and_star_overflows() {
    let schema = Schema::new(vec![f(1, false), f(2, true)]).unwrap();
    let r = Plan::source(RelationId(1), schema.clone());
    let s = Plan::source(RelationId(2), schema.clone());
    let u = Plan::union_all(r, s).unwrap();
    let stage = Plan::project(
        u,
        vec![Projection {
            id: FieldId(3),
            name: "v".into(),
            expr: Expr::Column(FieldId(2)),
        }],
    )
    .unwrap();
    let count = Plan::count(
        stage.clone(),
        vec![FieldId(3)],
        Some(Expr::Add(
            Box::new(Expr::Column(FieldId(3))),
            Box::new(one()),
        )),
        FieldId(4),
        "count".into(),
    )
    .unwrap();
    let star = Plan::count(stage, vec![FieldId(3)], None, FieldId(4), "count".into()).unwrap();
    let a = Row::new(&schema, vec![Value::BigInt(1), Value::Null]).unwrap();
    let b = Row::new(&schema, vec![Value::BigInt(2), Value::Null]).unwrap();
    let batches = [
        (RelationId(1), vec![(a.clone(), i64::MAX)]),
        (RelationId(2), vec![(b.clone(), 1)]),
    ];
    let mut e = UnionCountEngine::new(&count, bounds()).unwrap();
    let out = Row::new(count.schema(), vec![Value::Null, Value::BigInt(0)]).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(batches[0].0, &batches[0].1), (batches[1].0, &batches[1].1)]
        )
        .unwrap(),
        &[(out, 1)]
    );
    let mut e = UnionCountEngine::new(&star, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(batches[0].0, &batches[0].1), (batches[1].0, &batches[1].1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let empty = vec![];
    for (r, s) in [
        (vec![(a.clone(), -1)], vec![]),
        (vec![], vec![(b.clone(), -1)]),
    ] {
        assert_eq!(
            e.apply_sources(Epoch(0), &[(RelationId(1), &r), (RelationId(2), &s)]),
            Err(Error::InvalidMultiplicity)
        );
    }
    let max = Row::new(star.schema(), vec![Value::Null, Value::BigInt(i64::MAX)]).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX)]),
                (RelationId(2), &empty)
            ]
        )
        .unwrap(),
        &[(max.clone(), 1)]
    );
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a, -i64::MAX)]),
                (RelationId(2), &empty)
            ]
        )
        .unwrap(),
        &[(max, -1)]
    );
}

#[test]
fn filtered_computed_stage_count_matches_raw_and_reference() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let schema = Schema::new(vec![
        f(1, false),
        f(2, true),
        Field {
            id: FieldId(3),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
        f(4, false),
    ])
    .unwrap();
    let row = |g, x: Option<i64>, enabled: Option<bool>, tag| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                x.map_or(Value::Null, Value::BigInt),
                enabled.map_or(Value::Null, Value::Boolean),
                Value::BigInt(tag),
            ],
        )
        .unwrap()
    };
    let (hidden, unknown, a, n, b) = (
        row(0, Some(i64::MAX), Some(false), 0),
        row(0, None, None, 0),
        row(1, Some(4), Some(true), 1),
        row(2, None, Some(true), 0),
        row(1, Some(4), Some(true), 2),
    );
    for grouped in [true, false] {
        let u = Plan::union_all(
            Plan::source(RelationId(1), schema.clone()),
            Plan::source(RelationId(2), schema.clone()),
        )
        .unwrap();
        let filtered = Plan::filter(u, Expr::Column(FieldId(3))).unwrap();
        let staged = Plan::project(
            filtered,
            vec![
                Projection {
                    id: FieldId(5),
                    name: "g".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(6),
                    name: "v".into(),
                    expr: Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(one())),
                },
            ],
        )
        .unwrap();
        let p = Plan::count(
            staged,
            if grouped { vec![FieldId(5)] } else { vec![] },
            Some(Expr::Add(
                Box::new(Expr::Column(FieldId(6))),
                Box::new(one()),
            )),
            FieldId(7),
            "count".into(),
        )
        .unwrap();
        let mut e = UnionCountEngine::new(&p, bounds()).unwrap();
        let initial = e.output().to_vec();
        assert_eq!(initial.len(), usize::from(!grouped));
        let rb = vec![
            (hidden.clone(), 1),
            (unknown.clone(), 1),
            (a.clone(), 2),
            (n.clone(), 1),
        ];
        let sb = vec![(b.clone(), 1)];
        let delta = e
            .apply_sources(Epoch(0), &[(RelationId(1), &rb), (RelationId(2), &sb)])
            .unwrap()
            .to_vec();
        let expected = if grouped {
            vec![
                (
                    Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(3)]).unwrap(),
                    1,
                ),
                (
                    Row::new(p.schema(), vec![Value::BigInt(2), Value::BigInt(0)]).unwrap(),
                    1,
                ),
            ]
        } else {
            vec![
                (Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap(), -1),
                (Row::new(p.schema(), vec![Value::BigInt(3)]).unwrap(), 1),
            ]
        };
        assert_eq!(delta, expected);
        let mut bag = BTreeMap::new();
        for (row, w) in initial.into_iter().chain(delta) {
            *bag.entry(row).or_insert(0) += w;
        }
        bag.retain(|_, v| *v != 0);
        let ref_limits = ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        };
        let source = Sources::from([(RelationId(1), rb.clone()), (RelationId(2), sb.clone())]);
        assert_eq!(bag, evaluate(&p, &source, ref_limits).unwrap());
        let before = e.output().to_vec();
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(a.clone(), 1)]),
                    (RelationId(2), &vec![(b.clone(), -2)])
                ]
            ),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(a.clone(), -1)]),
                    (RelationId(2), &vec![(a.clone(), 1)])
                ]
            )
            .unwrap(),
            &[]
        );
        let drain_r = vec![
            (hidden.clone(), -1),
            (unknown.clone(), -1),
            (a.clone(), -1),
            (n.clone(), -1),
        ];
        let drain_s = vec![(b.clone(), -1), (a.clone(), -1)];
        let delta = e
            .apply_sources(
                Epoch(2),
                &[(RelationId(1), &drain_r), (RelationId(2), &drain_s)],
            )
            .unwrap()
            .to_vec();
        let want = if grouped {
            vec![
                (
                    Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(3)]).unwrap(),
                    -1,
                ),
                (
                    Row::new(p.schema(), vec![Value::BigInt(2), Value::BigInt(0)]).unwrap(),
                    -1,
                ),
            ]
        } else {
            vec![
                (Row::new(p.schema(), vec![Value::BigInt(3)]).unwrap(), -1),
                (Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap(), 1),
            ]
        };
        assert_eq!(delta, want);
    }
}

#[test]
fn staged_order_masks_overflow_and_late_count_error_rolls_back() {
    let schema = Schema::new(vec![f(1, false)]).unwrap();
    let src = Plan::source(RelationId(1), schema.clone());
    let u = Plan::union_all(src.clone(), src).unwrap();
    let row = |v| Row::new(&schema, vec![Value::BigInt(v)]).unwrap();
    let project = |input: Plan| {
        Plan::project(
            input,
            vec![Projection {
                id: FieldId(3),
                name: "v".into(),
                expr: Expr::Add(Box::new(Expr::Column(FieldId(1))), Box::new(one())),
            }],
        )
        .unwrap()
    };
    let count = |input: Plan| {
        Plan::count(
            input,
            vec![],
            Some(Expr::Add(
                Box::new(Expr::Column(FieldId(3))),
                Box::new(one()),
            )),
            FieldId(4),
            "count".into(),
        )
        .unwrap()
    };
    for value in [Value::Boolean(false), Value::Null] {
        let predicate = || Expr::Literal {
            value: value.clone(),
            data_type: LogicalType::Boolean,
        };
        let masked = count(project(Plan::filter(u.clone(), predicate()).unwrap()));
        let eager = count(Plan::filter(project(u.clone()), predicate()).unwrap());
        let mut e = UnionCountEngine::new(&masked, bounds()).unwrap();
        assert!(
            e.apply_sources(Epoch(0), &[(RelationId(1), &vec![(row(i64::MAX), 1)])])
                .unwrap()
                .is_empty()
        );
        let mut e = UnionCountEngine::new(&eager, bounds()).unwrap();
        assert_eq!(
            e.apply_sources(Epoch(0), &[(RelationId(1), &vec![(row(i64::MAX), 1)])]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
    }
    let schema = Schema::new(vec![f(1, false)]).unwrap();
    let u = Plan::union_all(
        Plan::source(RelationId(1), schema.clone()),
        Plan::source(RelationId(2), schema.clone()),
    )
    .unwrap();
    let p = count(project(u));
    let mut e = UnionCountEngine::new(&p, bounds()).unwrap();
    let old = Row::new(&schema, vec![Value::BigInt(0)]).unwrap();
    let bad = Row::new(&schema, vec![Value::BigInt(i64::MAX - 1)]).unwrap();
    let fresh = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
    let empty = vec![];
    e.apply_sources(
        Epoch(0),
        &[
            (RelationId(1), &vec![(old.clone(), 1)]),
            (RelationId(2), &empty),
        ],
    )
    .unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(bad.clone(), 1)]),
                (RelationId(2), &vec![(fresh.clone(), 1)])
            ]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    for (r, s) in [
        (vec![(bad.clone(), -1)], vec![]),
        (vec![], vec![(fresh.clone(), -1)]),
    ] {
        assert_eq!(
            e.apply_sources(Epoch(1), &[(RelationId(1), &r), (RelationId(2), &s)]),
            Err(Error::InvalidMultiplicity)
        );
    }
    let delta = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &vec![(fresh, 1)])],
        )
        .unwrap();
    let from = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    let to = Row::new(p.schema(), vec![Value::BigInt(2)]).unwrap();
    assert_eq!(delta, &[(from, -1), (to, 1)]);
}

#[test]
fn repeated_physical_source_stages_feed_count_once_per_role() {
    let schema = Schema::new(vec![f(1, false)]).unwrap();
    let src = Plan::source(RelationId(1), schema.clone());
    let u = Plan::union_all(src.clone(), src).unwrap();
    let filtered = Plan::filter(
        u,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let p = Plan::count(filtered, vec![], None, FieldId(2), "n".into()).unwrap();
    let mut e = UnionCountEngine::new(&p, bounds()).unwrap();
    let row = Row::new(&schema, vec![Value::BigInt(4)]).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &vec![(row.clone(), 2)])])
            .unwrap(),
        &[(out(0), -1), (out(4), 1)]
    );
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &vec![(row.clone(), -3)])]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &vec![(row, -2)])])
            .unwrap(),
        &[(out(4), -1), (out(0), 1)]
    );
}

#[test]
fn staged_numeric_source_remains_fenced() {
    let schema = Schema::new(vec![
        f(1, false),
        Field {
            id: FieldId(2),
            name: "numeric".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let src = Plan::source(RelationId(1), schema);
    let role = Plan::project(
        src,
        vec![Projection {
            id: FieldId(10),
            name: "v".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let u = Plan::union_all(role.clone(), role).unwrap();
    let immediate = Plan::count(u.clone(), vec![], None, FieldId(12), "n".into()).unwrap();
    assert!(UnionCountEngine::new(&immediate, bounds()).is_ok());
    let stage = Plan::project(
        u,
        vec![Projection {
            id: FieldId(11),
            name: "v".into(),
            expr: Expr::Column(FieldId(10)),
        }],
    )
    .unwrap();
    let p = Plan::count(stage, vec![], None, FieldId(12), "n".into()).unwrap();
    assert!(matches!(
        UnionCountEngine::new(&p, bounds()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn nonunion_count_keeps_unsupported_precedence_under_zero_work() {
    let schema = Schema::new(vec![f(1, false)]).unwrap();
    let source = Plan::source(RelationId(1), schema);
    let p = Plan::count(source, vec![], None, FieldId(2), "n".into()).unwrap();
    let mut l = bounds();
    l.work = 0;
    assert!(matches!(
        UnionCountEngine::new(&p, l),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn staged_count_resource_failures_preserve_both_sources_and_retry() {
    let schema = Schema::new(vec![f(1, false)]).unwrap();
    let u = Plan::union_all(
        Plan::source(RelationId(1), schema.clone()),
        Plan::source(RelationId(2), schema.clone()),
    )
    .unwrap();
    let stage = Plan::filter(
        u,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let p = Plan::count(stage, vec![FieldId(1)], None, FieldId(2), "n".into()).unwrap();
    let row = |v| Row::new(&schema, vec![Value::BigInt(v)]).unwrap();
    let seed = row(1);
    let a = row(2);
    let b = row(3);
    let initial = vec![(seed.clone(), 1)];
    let empty = vec![];
    let replace_r = vec![(seed.clone(), -1), (a.clone(), 1)];
    let replace_s = vec![(b.clone(), 1)];
    let big_r: Vec<_> = (10..16).map(|v| (row(v), 1)).collect();
    let big_s: Vec<_> = (20..26).map(|v| (row(v), 1)).collect();
    for kind in 0..4 {
        let mut l = bounds();
        if kind == 0 {
            l.output_rows = 1
        } else {
            let trial = |n| {
                let mut l = bounds();
                match kind {
                    1 => l.work = n,
                    2 => l.bytes = n,
                    _ => l.state_rows = n,
                };
                let Ok(mut e) = UnionCountEngine::new(&p, l) else {
                    return false;
                };
                if e.apply_sources(
                    Epoch(0),
                    &[(RelationId(1), &initial), (RelationId(2), &empty)],
                )
                .is_err()
                {
                    return false;
                };
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &big_r), (RelationId(2), &big_s)],
                )
                .is_ok()
            };
            let mut high = match kind {
                1 => 1_000_000_000,
                2 => 100_000_000,
                _ => 128,
            };
            assert!(trial(high));
            let mut low = 0;
            while low + 1 < high {
                let mid = low + (high - low) / 2;
                if trial(mid) { high = mid } else { low = mid }
            }
            match kind {
                1 => l.work = low,
                2 => l.bytes = low,
                _ => l.state_rows = low,
            }
        }
        let mut e = UnionCountEngine::new(&p, l).unwrap();
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &initial), (RelationId(2), &empty)],
        )
        .unwrap();
        let before = e.output().to_vec();
        let (r, s) = if kind == 0 {
            (&replace_r, &replace_s)
        } else {
            (&big_r, &big_s)
        };
        assert_eq!(
            e.apply_sources(Epoch(1), &[(RelationId(1), r), (RelationId(2), s)]),
            Err(match kind {
                0 => Error::OutputLimit,
                1 => Error::WorkLimit,
                2 => Error::ByteLimit,
                _ => Error::StateLimit,
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        for (x, y) in [
            (vec![(r.last().unwrap().0.clone(), -1)], vec![]),
            (vec![], vec![(s[0].0.clone(), -1)]),
        ] {
            assert_eq!(
                e.apply_sources(Epoch(1), &[(RelationId(1), &x), (RelationId(2), &y)]),
                Err(Error::InvalidMultiplicity)
            );
        }
        let remove = vec![(seed.clone(), -1)];
        let delta = e
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &remove), (RelationId(2), &empty)],
            )
            .unwrap()
            .to_vec();
        let expected = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
        assert_eq!(delta, vec![(expected, -1)]);
        let mut clean = UnionCountEngine::new(&p, l).unwrap();
        clean
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &initial), (RelationId(2), &empty)],
            )
            .unwrap();
        assert_eq!(
            clean
                .apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &remove), (RelationId(2), &empty)]
                )
                .unwrap(),
            delta
        );
        assert_eq!(
            e.apply_sources(
                Epoch(2),
                &[(RelationId(1), &remove), (RelationId(2), &empty)]
            ),
            Err(Error::InvalidMultiplicity)
        );
    }
}

#[test]
fn unary_discovery_is_bounded_and_charged_before_following_plan() {
    let schema = Schema::new(vec![f(1, false)]).unwrap();
    let source = Plan::source(RelationId(1), schema);
    let pred = || Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let invalid = Plan::count(
        Plan::filter(source.clone(), pred()).unwrap(),
        vec![],
        None,
        FieldId(2),
        "n".into(),
    )
    .unwrap();
    let mut zero = bounds();
    zero.work = 0;
    assert!(matches!(
        UnionCountEngine::new(&invalid, zero),
        Err(Error::WorkLimit)
    ));
    assert!(matches!(
        UnionCountEngine::new(&invalid, bounds()),
        Err(Error::UnsupportedPlan)
    ));
    let valid = Plan::count(
        Plan::filter(Plan::union_all(source.clone(), source).unwrap(), pred()).unwrap(),
        vec![],
        None,
        FieldId(2),
        "n".into(),
    )
    .unwrap();
    assert!(matches!(
        UnionCountEngine::new(&valid, zero),
        Err(Error::WorkLimit)
    ));
    assert!(UnionCountEngine::new(&valid, bounds()).is_ok());
}
