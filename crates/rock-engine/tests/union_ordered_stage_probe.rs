use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
fn field(id: u64) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    }
}
fn bounds() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn pred(v: Value) -> Expr {
    Expr::Literal {
        value: v,
        data_type: LogicalType::Boolean,
    }
}
fn add(input: Plan) -> Plan {
    Plan::project(
        input,
        vec![Projection {
            id: FieldId(3),
            name: "n".into(),
            expr: Expr::Add(
                Box::new(Expr::Column(FieldId(1))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                }),
            ),
        }],
    )
    .unwrap()
}
#[test]
fn post_union_stage_order_masks_only_later_errors() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let source = Plan::source(RelationId(1), s.clone());
    let u = Plan::union_all(source.clone(), source).unwrap();
    let row = Row::new(&s, vec![Value::BigInt(i64::MAX)]).unwrap();
    for v in [Value::Boolean(false), Value::Null] {
        let masked = add(Plan::filter(u.clone(), pred(v.clone())).unwrap());
        let eager = Plan::filter(add(u.clone()), pred(v)).unwrap();
        let mut e = Engine::new(&masked, bounds()).unwrap();
        assert!(
            e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
                .unwrap()
                .is_empty()
        );
        let mut e = Engine::new(&eager, bounds()).unwrap();
        assert_eq!(
            e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
    }
}
#[test]
fn wide_invisible_and_visible_union_and_canceling_physical_swap() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let u = Plan::union_all(r, t).unwrap();
    let a = Row::new(&s, vec![Value::BigInt(1)]).unwrap();
    let hidden = Plan::filter(u.clone(), pred(Value::Boolean(false))).unwrap();
    let mut e = Engine::new(&hidden, bounds()).unwrap();
    assert!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -i64::MAX)]),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    let visible = Plan::filter(u.clone(), pred(Value::Boolean(true))).unwrap();
    let mut e = Engine::new(&visible, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    for (r, s) in [
        (vec![(a.clone(), -1)], vec![]),
        (vec![], vec![(a.clone(), -1)]),
    ] {
        assert_eq!(
            e.apply_sources(Epoch(0), &[(RelationId(1), &r), (RelationId(2), &s)]),
            Err(Error::InvalidMultiplicity)
        );
    }
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX - 1)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap(),
        &[(a.clone(), i64::MAX)]
    );
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -(i64::MAX - 1))]),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        )
        .unwrap(),
        &[(a.clone(), -i64::MAX)]
    );
    let mut e = Engine::new(&visible, bounds()).unwrap();
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), 1)]),
                (RelationId(2), &empty)
            ]
        )
        .unwrap(),
        &[(a.clone(), 1)]
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -1)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[
                (RelationId(1), &empty),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        )
        .unwrap(),
        &[(a, -1)]
    );
}

#[test]
fn valid_transfer_cancels_after_projection() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let p = add(Plan::filter(Plan::union_all(r, t).unwrap(), pred(Value::Boolean(true))).unwrap());
    let row = |v| Row::new(&s, vec![Value::BigInt(v)]).unwrap();
    let a = row(3);
    let phantom = row(9);
    let empty = vec![];
    let mut e = Engine::new(&p, bounds()).unwrap();
    let result = Row::new(p.schema(), vec![Value::BigInt(4)]).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), 1)]),
                (RelationId(2), &empty)
            ]
        )
        .unwrap(),
        &[(result.clone(), 1)]
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(phantom.clone(), 1)]),
                (RelationId(2), &vec![(a.clone(), -1)])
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
                (RelationId(1), &vec![(phantom, -1)]),
                (RelationId(2), &empty)
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -1)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[(RelationId(1), &empty), (RelationId(2), &vec![(a, -1)])]
        )
        .unwrap(),
        &[(result, -1)]
    );
}
#[test]
fn repeated_physical_role_uses_one_batch_and_validates_retractions() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let src = Plan::source(RelationId(1), s.clone());
    let p = Plan::filter(
        Plan::union_all(src.clone(), src).unwrap(),
        pred(Value::Boolean(true)),
    )
    .unwrap();
    let row = Row::new(&s, vec![Value::BigInt(2)]).unwrap();
    let mut e = Engine::new(&p, bounds()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 2)])
            .unwrap(),
        &[(row.clone(), 4)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row.clone(), -1)])
            .unwrap(),
        &[(row.clone(), -2)]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(row.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(row.clone(), -1)])
            .unwrap(),
        &[(row, -2)]
    );
}

#[test]
fn staged_union_fences_numeric_physical_input_and_union_count() {
    use rock_engine::UnionCountEngine;
    let s = Schema::new(vec![
        field(1),
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let src = Plan::source(RelationId(1), s);
    let role = Plan::project(
        src,
        vec![Projection {
            id: FieldId(10),
            name: "x".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let u = Plan::union_all(role.clone(), role).unwrap();
    let fast = Plan::project(
        u.clone(),
        vec![Projection {
            id: FieldId(11),
            name: "x".into(),
            expr: Expr::Column(FieldId(10)),
        }],
    )
    .unwrap();
    assert!(Engine::new(&fast, bounds()).is_ok());
    let staged = Plan::filter(u, pred(Value::Boolean(true))).unwrap();
    assert!(matches!(
        Engine::new(&staged, bounds()),
        Err(Error::UnsupportedPlan)
    ));
    let count = Plan::count(staged, vec![], None, FieldId(12), "n".into()).unwrap();
    assert!(matches!(
        UnionCountEngine::new(&count, bounds()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn nullable_text_reordered_stages_match_raw_reference_and_validate_both_sources() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "text".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
    ])
    .unwrap();
    let r = Plan::source(RelationId(1), schema.clone());
    let s = Plan::source(RelationId(2), schema.clone());
    let u = Plan::union_all(r, s).unwrap();
    let filter = Plan::filter(
        u,
        Expr::Greater(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let p = Plan::project(
        filter,
        vec![
            Projection {
                id: FieldId(3),
                name: "text".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(4),
                name: "plus".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            },
        ],
    )
    .unwrap();
    let row = |x: Option<i64>, v: Option<&str>| {
        Row::new(
            &schema,
            vec![
                x.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, |s| Value::Text(s.into())),
            ],
        )
        .unwrap()
    };
    let (a, n, b, c, phantom) = (
        row(Some(3), Some("A")),
        row(None, Some("N")),
        row(Some(-1), Some("B")),
        row(Some(2), Some("C")),
        row(Some(5), None),
    );
    let out =
        |v: &str, n| Row::new(p.schema(), vec![Value::Text(v.into()), Value::BigInt(n)]).unwrap();
    let mut engine = Engine::new(&p, bounds()).unwrap();
    assert!(engine.output().is_empty());
    let mut current = BTreeMap::<Row, i64>::new();
    let mut sources = Sources::from([
        (RelationId(1), vec![(a.clone(), 1), (n.clone(), 1)]),
        (RelationId(2), vec![(a.clone(), 1), (b.clone(), 1)]),
    ]);
    let first = engine
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), sources.get(&RelationId(1)).unwrap()),
                (RelationId(2), sources.get(&RelationId(2)).unwrap()),
            ],
        )
        .unwrap()
        .to_vec();
    assert_eq!(first, vec![(out("A", 4), 2)]);
    for (row, w) in first {
        *current.entry(row).or_default() += w;
    }
    let ref_limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(current, evaluate(&p, &sources, ref_limits).unwrap());
    let before = engine.output().to_vec();
    for (br, bs) in [
        (vec![(a.clone(), -2)], vec![(phantom.clone(), 1)]),
        (vec![(phantom.clone(), 1)], vec![(a.clone(), -2)]),
    ] {
        assert_eq!(
            engine.apply_sources(Epoch(1), &[(RelationId(1), &br), (RelationId(2), &bs)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(1));
        assert_eq!(engine.output(), before);
    }
    for (br, bs) in [
        (vec![(phantom.clone(), -1)], vec![]),
        (vec![], vec![(phantom.clone(), -1)]),
    ] {
        assert_eq!(
            engine.apply_sources(Epoch(1), &[(RelationId(1), &br), (RelationId(2), &bs)]),
            Err(Error::InvalidMultiplicity)
        );
    }
    let delta = engine
        .apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -1), (c.clone(), 1)]),
                (RelationId(2), &vec![]),
            ],
        )
        .unwrap()
        .to_vec();
    assert_eq!(delta.len(), 2);
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(out("A", 4), -1), (out("C", 3), 1)])
    );
    for (row, w) in delta {
        *current.entry(row).or_default() += w;
    }
    current.retain(|_, w| *w != 0);
    sources.insert(RelationId(1), vec![(n.clone(), 1), (c.clone(), 1)]);
    assert_eq!(
        current,
        BTreeMap::from([(out("A", 4), 1), (out("C", 3), 1)])
    );
    assert_eq!(current, evaluate(&p, &sources, ref_limits).unwrap());
    let delta = engine
        .apply_sources(
            Epoch(2),
            &[
                (RelationId(1), &vec![(n, -1), (c, -1)]),
                (RelationId(2), &vec![(a, -1), (b, -1)]),
            ],
        )
        .unwrap()
        .to_vec();
    assert_eq!(delta.len(), 2);
    assert_eq!(
        delta.into_iter().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(out("A", 4), -1), (out("C", 3), -1)])
    );
}

#[test]
fn invalid_source_precedes_derived_overflow_in_both_orientations() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let p = add(Plan::union_all(r, t).unwrap());
    let row = |v| Row::new(&s, vec![Value::BigInt(v)]).unwrap();
    let bad = row(i64::MAX);
    let missing = row(2);
    let safe = row(0);
    for reverse in [false, true] {
        let mut e = Engine::new(&p, bounds()).unwrap();
        let x = vec![(bad.clone(), 1)];
        let invalid = vec![(missing.clone(), -1)];
        let (r, s) = if reverse {
            (&invalid, &x)
        } else {
            (&x, &invalid)
        };
        assert_eq!(
            e.apply_sources(Epoch(0), &[(RelationId(1), r), (RelationId(2), s)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert!(e.output().is_empty());
        let empty = vec![];
        for (r, s) in [
            (vec![(bad.clone(), -1)], empty.clone()),
            (empty.clone(), vec![(bad.clone(), -1)]),
        ] {
            assert_eq!(
                e.apply_sources(Epoch(0), &[(RelationId(1), &r), (RelationId(2), &s)]),
                Err(Error::InvalidMultiplicity)
            );
        }
        let result = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
        let delta = e
            .apply_sources(
                Epoch(0),
                &[
                    (RelationId(1), &vec![(safe.clone(), 1)]),
                    (RelationId(2), &vec![(safe.clone(), 1)]),
                ],
            )
            .unwrap();
        assert_eq!(delta, &[(result, 2)]);
    }
}

#[test]
fn staged_output_limit_preserves_both_sources_and_allows_retry() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let p = Plan::filter(Plan::union_all(r, t).unwrap(), pred(Value::Boolean(true))).unwrap();
    let row = |v| Row::new(&s, vec![Value::BigInt(v)]).unwrap();
    let seed = row(1);
    let a = row(2);
    let b = row(3);
    let mut l = bounds();
    l.output_rows = 1;
    let empty = vec![];
    let initial = vec![(seed.clone(), 1)];
    let mut e = Engine::new(&p, l).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &initial), (RelationId(2), &empty)]
        )
        .unwrap(),
        &[(seed.clone(), 1)]
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(seed.clone(), -1), (a.clone(), 1)]),
                (RelationId(2), &vec![(b.clone(), 1)])
            ]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    for (r, s) in [(vec![(a, -1)], vec![]), (vec![], vec![(b, -1)])] {
        assert_eq!(
            e.apply_sources(Epoch(1), &[(RelationId(1), &r), (RelationId(2), &s)]),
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
    assert_eq!(delta, vec![(seed, -1)]);
    let mut clean = Engine::new(&p, l).unwrap();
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
}

#[test]
fn staged_calibrated_work_byte_state_failures_are_atomic() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let p = Plan::filter(Plan::union_all(r, t).unwrap(), pred(Value::Boolean(true))).unwrap();
    let row = |v| Row::new(&s, vec![Value::BigInt(v)]).unwrap();
    let seed = row(1);
    let initial = vec![(seed.clone(), 1)];
    let empty = vec![];
    let big_r: Vec<_> = (10..16).map(|i| (row(i), 1)).collect();
    let big_s: Vec<_> = (20..26).map(|i| (row(i), 1)).collect();
    for kind in 0..3 {
        let trial = |n| {
            let mut l = bounds();
            match kind {
                0 => l.work = n,
                1 => l.bytes = n,
                _ => l.state_rows = n,
            };
            let Ok(mut e) = Engine::new(&p, l) else {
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
            0 => 1_000_000_000,
            1 => 100_000_000,
            _ => 128,
        };
        assert!(trial(high));
        let mut low = 0;
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if trial(mid) { high = mid } else { low = mid }
        }
        let mut l = bounds();
        match kind {
            0 => l.work = low,
            1 => l.bytes = low,
            _ => l.state_rows = low,
        };
        let mut e = Engine::new(&p, l).unwrap();
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &initial), (RelationId(2), &empty)],
        )
        .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &big_r), (RelationId(2), &big_s)]
            ),
            Err(match kind {
                0 => Error::WorkLimit,
                1 => Error::ByteLimit,
                _ => Error::StateLimit,
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        for (r, s) in [
            (vec![(big_r[0].0.clone(), -1)], vec![]),
            (vec![], vec![(big_s[0].0.clone(), -1)]),
        ] {
            assert_eq!(
                e.apply_sources(Epoch(1), &[(RelationId(1), &r), (RelationId(2), &s)]),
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
        assert_eq!(delta, vec![(seed.clone(), -1)]);
        let mut clean = Engine::new(&p, l).unwrap();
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
