use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Limits, UnionJoinEngine};
fn f(id: u64) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    }
}
fn projection(input: Plan, id: u64, from: u64) -> Plan {
    Plan::project(
        input,
        vec![Projection {
            id: FieldId(id),
            name: format!("p{id}"),
            expr: Expr::Column(FieldId(from)),
        }],
    )
    .unwrap()
}
fn lim() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn projected_repeated_source_collides_and_retracts() {
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let src = Plan::source(RelationId(1), s.clone());
    let branch = projection(src.clone(), 10, 1);
    let union = Plan::union_all(branch.clone(), branch).unwrap();
    let right = projection(src, 20, 1);
    let j = Plan::inner_join(union, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = projection(j, 30, 10);
    let mut e = UnionJoinEngine::new(&p, lim()).unwrap();
    let a = Row::new(&s, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let b = Row::new(&s, vec![Value::BigInt(7), Value::BigInt(2)]).unwrap();
    let d = e
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &vec![(a.clone(), 1), (b.clone(), 1)])],
        )
        .unwrap();
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].0.values(), &[Value::BigInt(7)]);
    assert_eq!(d[0].1, 8);
    let d = e
        .apply_sources(Epoch(1), &[(RelationId(1), &vec![(a, -1), (b, -1)])])
        .unwrap();
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].0.values(), &[Value::BigInt(7)]);
    assert_eq!(d[0].1, -8);
}

#[test]
fn distinct_source_wide_collision_overflow_retry_and_cancellation() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_engine::Error;
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let cols = |p: Plan, a, b| {
        Plan::project(
            p,
            vec![
                Projection {
                    id: FieldId(a),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(b),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let r = Plan::source(RelationId(1), s.clone());
    let other = Plan::source(RelationId(2), s.clone());
    let u = Plan::union_all(cols(r.clone(), 10, 11), cols(other, 10, 11)).unwrap();
    let j = Plan::inner_join(u, cols(r, 20, 21), vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = projection(j, 30, 10);
    let row = |id| Row::new(&s, vec![Value::BigInt(7), Value::BigInt(id)]).unwrap();
    let base = row(1);
    let a = row(2);
    let b = row(3);
    let mut e = UnionJoinEngine::new(&p, lim()).unwrap();
    let empty = vec![];
    let first = e
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(base.clone(), 1)]),
                (RelationId(2), &empty),
            ],
        )
        .unwrap()
        .to_vec();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0.values(), &[Value::BigInt(7)]);
    assert_eq!(first[0].1, 1);
    let before = e.output().to_vec();
    let too_big = vec![(a.clone(), i64::MAX)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &too_big)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &empty),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let add = vec![(a.clone(), i64::MAX - 1)];
    let delta = e
        .apply_sources(Epoch(1), &[(RelationId(1), &empty), (RelationId(2), &add)])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].0.values(), &[Value::BigInt(7)]);
    assert_eq!(delta[0].1, i64::MAX - 1);
    let refs = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), vec![(base.clone(), 1)]),
            (RelationId(2), add),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(*refs.values().next().unwrap(), i64::MAX);
    let swap = vec![(a.clone(), -(i64::MAX - 1)), (b.clone(), i64::MAX - 1)];
    assert!(
        e.apply_sources(Epoch(2), &[(RelationId(1), &empty), (RelationId(2), &swap)])
            .unwrap()
            .is_empty()
    );
    let out = e
        .apply_sources(
            Epoch(3),
            &[
                (RelationId(1), &vec![(base, -1)]),
                (RelationId(2), &vec![(b, -(i64::MAX - 1))]),
            ],
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0.values(), &[Value::BigInt(7)]);
    assert_eq!(out[0].1, -i64::MAX);
}

#[test]
fn final_filter_computed_and_nested_projection_stay_fenced() {
    use rock_engine::Error;
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let src = Plan::source(RelationId(1), s);
    let left = projection(src.clone(), 10, 1);
    let union = Plan::union_all(left.clone(), left).unwrap();
    let right = projection(src, 20, 1);
    let j = Plan::inner_join(union, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    let computed = Plan::project(
        j.clone(),
        vec![Projection {
            id: FieldId(30),
            name: "n".into(),
            expr: Expr::Add(
                Box::new(Expr::Column(FieldId(10))),
                Box::new(Expr::Column(FieldId(20))),
            ),
        }],
    )
    .unwrap();
    assert!(matches!(
        UnionJoinEngine::new(&computed, lim()),
        Err(Error::UnsupportedPlan)
    ));
    let twice = projection(projection(j.clone(), 30, 10), 40, 30);
    assert!(matches!(
        UnionJoinEngine::new(&twice, lim()),
        Err(Error::UnsupportedPlan)
    ));
    let pred = Plan::filter(
        j,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert!(matches!(
        UnionJoinEngine::new(&pred, lim()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn projected_fixed_limits_preserve_both_sources_and_retry() {
    use rock_engine::Error;
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let other = Plan::source(RelationId(2), s.clone());
    let u = Plan::union_all(projection(r.clone(), 10, 1), projection(other, 10, 1)).unwrap();
    let j = Plan::inner_join(u, projection(r, 20, 1), vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = projection(j, 30, 10);
    let row = |key, id| Row::new(&s, vec![Value::BigInt(key), Value::BigInt(id)]).unwrap();
    let seed = row(1, 1);
    let nr = row(2, 2);
    let ns = row(2, 3);
    let seed_r = vec![(seed.clone(), 1)];
    let empty = vec![];
    let change_r = vec![(seed.clone(), -1), (nr.clone(), 1)];
    let change_s = vec![(ns.clone(), 1)];
    let big_r: Vec<_> = (10..16).map(|x| (row(x, x), 1)).collect();
    let big_s: Vec<_> = (10..16).map(|x| (row(x, x + 20), 1)).collect();
    for kind in 0..3 {
        let mut l = lim();
        if kind == 0 {
            l.output_rows = 1;
        } else {
            let trial = |n| {
                let mut l = lim();
                if kind == 1 {
                    l.work = n
                } else {
                    l.bytes = n
                };
                let Ok(mut e) = UnionJoinEngine::new(&p, l) else {
                    return false;
                };
                if e.apply_sources(
                    Epoch(0),
                    &[(RelationId(1), &seed_r), (RelationId(2), &empty)],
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
            let mut high = if kind == 1 {
                1_000_000_000
            } else {
                100_000_000
            };
            assert!(trial(high));
            let mut low = 0;
            while low + 1 < high {
                let mid = low + (high - low) / 2;
                if trial(mid) { high = mid } else { low = mid }
            }
            if kind == 1 {
                l.work = low
            } else {
                l.bytes = low
            };
        }
        let mut e = UnionJoinEngine::new(&p, l).unwrap();
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &seed_r), (RelationId(2), &empty)],
        )
        .unwrap();
        let before = e.output().to_vec();
        let (br, bs) = if kind == 0 {
            (&change_r, &change_s)
        } else {
            (&big_r, &big_s)
        };
        assert_eq!(
            e.apply_sources(Epoch(1), &[(RelationId(1), br), (RelationId(2), bs)]),
            Err(match kind {
                0 => Error::OutputLimit,
                1 => Error::WorkLimit,
                _ => Error::ByteLimit,
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(br.last().unwrap().0.clone(), -1)]),
                    (RelationId(2), &empty)
                ]
            ),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &empty),
                    (RelationId(2), &vec![(bs[0].0.clone(), -1)])
                ]
            ),
            Err(Error::InvalidMultiplicity)
        );
        let remove = vec![(seed.clone(), -1)];
        let delta = e
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &remove), (RelationId(2), &empty)],
            )
            .unwrap()
            .to_vec();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].0, before[0].0);
        assert_eq!(delta[0].1, -1);
        let mut clean = UnionJoinEngine::new(&p, l).unwrap();
        clean
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_r), (RelationId(2), &empty)],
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
fn projected_reordered_duplicate_nullable_columns_match_complete_reference_bag() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_engine::Error;
    use std::collections::BTreeMap;
    let schema = Schema::new(vec![
        f(1),
        Field {
            id: FieldId(2),
            name: "nullable".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let r = Plan::source(RelationId(1), schema.clone());
    let s = Plan::source(RelationId(2), schema.clone());
    let cols = |p: Plan, a, b| {
        Plan::project(
            p,
            vec![
                Projection {
                    id: FieldId(a),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(b),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let union = Plan::union_all(cols(r.clone(), 10, 11), cols(s, 10, 11)).unwrap();
    let join = Plan::inner_join(union, cols(r, 20, 21), vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = Plan::project(
        join,
        vec![
            Projection {
                id: FieldId(30),
                name: "left".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(31),
                name: "right".into(),
                expr: Expr::Column(FieldId(21)),
            },
            Projection {
                id: FieldId(32),
                name: "left_again".into(),
                expr: Expr::Column(FieldId(11)),
            },
        ],
    )
    .unwrap();
    let row = |v| Row::new(&schema, vec![Value::BigInt(7), v]).unwrap();
    let a = row(Value::Null);
    let b = row(Value::BigInt(4));
    let c = row(Value::BigInt(5));
    let expected = |v: Value| Row::new(p.schema(), vec![v.clone(), Value::Null, v]).unwrap();
    let zero = expected(Value::Null);
    let four = expected(Value::BigInt(4));
    let five = expected(Value::BigInt(5));
    let mut e = UnionJoinEngine::new(&p, lim()).unwrap();
    let init = e
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), 1)]),
                (RelationId(2), &vec![(b.clone(), 1)]),
            ],
        )
        .unwrap()
        .to_vec();
    assert_eq!(init.len(), 2);
    assert_eq!(
        init.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(zero.clone(), 1), (four.clone(), 1)])
    );
    let refs = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a.clone(), 1)]),
            (RelationId(2), vec![(b.clone(), 1)]),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(refs, BTreeMap::from([(zero.clone(), 1), (four.clone(), 1)]));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -2)]),
                (RelationId(2), &vec![(c.clone(), 1)])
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
                (RelationId(1), &vec![]),
                (RelationId(2), &vec![(c.clone(), -1)])
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![]),
                (RelationId(2), &vec![(b, -1), (c, 1)]),
            ],
        )
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(four, -1), (five.clone(), 1)])
    );
    let delta = e
        .apply_sources(
            Epoch(2),
            &[(RelationId(1), &vec![(a, -1)]), (RelationId(2), &vec![])],
        )
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert_eq!(
        delta.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(zero, -1), (five, -1)])
    );
}

#[test]
fn zero_column_projection_collapses_complete_join_bag() {
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let src = Plan::source(RelationId(1), s.clone());
    let left = projection(src.clone(), 10, 1);
    let union = Plan::union_all(left.clone(), left).unwrap();
    let right = projection(src, 20, 1);
    let j = Plan::inner_join(union, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = Plan::project(j, vec![]).unwrap();
    let a = Row::new(&s, vec![Value::BigInt(1), Value::BigInt(10)]).unwrap();
    let b = Row::new(&s, vec![Value::BigInt(2), Value::BigInt(20)]).unwrap();
    let mut e = UnionJoinEngine::new(&p, lim()).unwrap();
    let d = e
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &vec![(a.clone(), 1), (b.clone(), 1)])],
        )
        .unwrap();
    assert_eq!(d.len(), 1);
    assert!(d[0].0.values().is_empty());
    assert_eq!(d[0].1, 4);
    let d = e
        .apply_sources(Epoch(1), &[(RelationId(1), &vec![(a, -1), (b, -1)])])
        .unwrap();
    assert_eq!(d.len(), 1);
    assert!(d[0].0.values().is_empty());
    assert_eq!(d[0].1, -4);
}
