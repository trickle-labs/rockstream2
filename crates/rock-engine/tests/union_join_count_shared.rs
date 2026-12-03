//! Independent snapshots and complete public UNION -> JOIN -> COUNT epochs.
use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn schema(nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, id: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn role(rel: u64, s: &Schema, k: u64, v: u64) -> Plan {
    Plan::project(
        Plan::source(RelationId(rel), s.clone()),
        vec![
            Projection {
                id: FieldId(k),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(v),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap()
}
fn plan(
    r: &Schema,
    s: &Schema,
    second_r: bool,
    right_r: bool,
    expr: Option<Expr>,
    grouped: bool,
) -> Plan {
    let l = role(1, r, 11, 12);
    let b = if second_r {
        role(1, r, 21, 22)
    } else {
        role(2, s, 21, 22)
    };
    let union = Plan::union_all(l, b).unwrap();
    let right = if right_r {
        role(1, r, 31, 32)
    } else {
        role(2, s, 31, 32)
    };
    let j = Plan::inner_join(union, right, vec![(FieldId(11), FieldId(31))]).unwrap();
    Plan::count(
        j,
        if grouped { vec![FieldId(11)] } else { vec![] },
        expr,
        FieldId(40),
        "n".into(),
    )
    .unwrap()
}
fn snap(
    p: &Plan,
    r: Vec<(Row, i64)>,
    s: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), r), (RelationId(2), s)]),
        ReferenceLimits {
            rows: 10000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
}
fn out(p: &Plan, grouped: bool, n: i64) -> BTreeMap<Row, i64> {
    let mut v = Vec::new();
    if grouped {
        v.push(Value::BigInt(7));
    }
    v.push(Value::BigInt(n));
    BTreeMap::from([(Row::new(p.schema(), v).unwrap(), 1)])
}
fn admitted(p: &Plan) {
    assert!(JoinCountEngine::new(p, bounds()).is_ok());
}

#[test]
fn distinct_branch_and_repeated_source_snapshots() {
    let (r, s) = (schema(true), schema(true));
    let a = row(&r, 1, Some(1));
    let b = row(&s, 2, Some(1));
    for grouped in [false, true] {
        let p = plan(&r, &s, false, true, None, grouped);
        admitted(&p);
        let empty = if grouped {
            BTreeMap::new()
        } else {
            out(&p, false, 0)
        };
        assert_eq!(snap(&p, vec![], vec![]).unwrap(), empty);
        for (rr, ss, n) in [
            (vec![(a.clone(), 1)], vec![], 1),
            (vec![(a.clone(), 2)], vec![(b.clone(), 1)], 6),
            (vec![(a.clone(), 1)], vec![], 1),
        ] {
            assert_eq!(snap(&p, rr, ss).unwrap(), out(&p, grouped, n));
        }
        let p = plan(&r, &s, true, true, None, grouped);
        admitted(&p);
        let empty = if grouped {
            BTreeMap::new()
        } else {
            out(&p, false, 0)
        };
        assert_eq!(snap(&p, vec![], vec![]).unwrap(), empty);
        assert_eq!(
            snap(&p, vec![(a.clone(), 1)], vec![]).unwrap(),
            out(&p, grouped, 2)
        );
        assert_eq!(
            snap(&p, vec![(a.clone(), 2)], vec![]).unwrap(),
            out(&p, grouped, 8)
        );
    }
}
#[test]
fn positional_union_widens_nullable_and_count_expr_ignores_null() {
    let (r, s) = (schema(false), schema(true));
    let first = role(1, &r, 11, 12);
    let second = role(2, &s, 21, 22);
    let u = Plan::union_all(first, second).unwrap();
    assert_eq!(u.schema().fields()[1].id, FieldId(12));
    assert!(u.schema().fields()[1].nullable);
    let a = row(&r, 1, Some(3));
    let b = row(&s, 2, None);
    let p = plan(&r, &s, false, true, Some(Expr::Column(FieldId(12))), true);
    let star = plan(&r, &s, false, true, None, true);
    admitted(&p);
    admitted(&star);
    assert_eq!(
        snap(&p, vec![(a.clone(), 1)], vec![(b.clone(), 1)]).unwrap(),
        out(&p, true, 1)
    );
    assert_eq!(
        snap(&star, vec![(a, 1)], vec![(b, 1)]).unwrap(),
        out(&star, true, 2)
    );
}
#[test]
fn repeated_branch_wide_null_group_and_count_star() {
    let (r, s) = (schema(true), schema(true));
    let rr = (1..=3)
        .map(|i| (row(&r, i, None), i64::MAX))
        .collect::<Vec<_>>();
    let ss = vec![(row(&s, 1, Some(1)), i64::MAX)];
    let p = plan(&r, &s, true, false, Some(Expr::Column(FieldId(12))), true);
    let star = plan(&r, &s, true, false, None, true);
    admitted(&p);
    admitted(&star);
    assert_eq!(snap(&p, rr.clone(), ss.clone()).unwrap(), out(&p, true, 0));
    assert_eq!(snap(&star, rr, ss), Err(EvaluationError::Overflow));
}
#[test]
fn canceled_complete_snapshots_skip_phantom_argument() {
    let (r, s) = (schema(true), schema(true));
    let expr = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = plan(&r, &s, true, false, Some(expr), false);
    admitted(&p);
    let a = row(&r, 1, Some(i64::MAX));
    let y = row(&s, 1, Some(1));
    assert_eq!(
        snap(&p, vec![], vec![(y.clone(), 1)]).unwrap(),
        out(&p, false, 0)
    );
    assert_eq!(
        snap(&p, vec![(a.clone(), 1)], vec![]).unwrap(),
        out(&p, false, 0)
    );
    assert_eq!(
        snap(&p, vec![(a, 1)], vec![(y, 1)]),
        Err(EvaluationError::Overflow)
    );
}

fn bounds() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn add(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
#[test]
fn public_distinct_and_repeated_source_complete_epochs() {
    let (r, s) = (schema(true), schema(true));
    let a = row(&r, 1, Some(1));
    let b = row(&s, 2, Some(1));
    for grouped in [false, true] {
        let p = plan(&r, &s, false, true, None, grouped);
        let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert_eq!(
            bag,
            if grouped {
                BTreeMap::new()
            } else {
                out(&p, false, 0)
            }
        );
        for (epoch, rd, sd, count) in [(0, 1, 0, 1), (1, 1, 1, 6), (2, -1, -1, 1)] {
            let rb = vec![(a.clone(), rd)];
            let sb = if sd == 0 {
                vec![]
            } else {
                vec![(b.clone(), sd)]
            };
            add(
                &mut bag,
                e.apply_sources(
                    rock_core::Epoch(epoch),
                    &[(RelationId(1), &rb), (RelationId(2), &sb)],
                )
                .unwrap(),
            );
            assert_eq!(bag, out(&p, grouped, count));
        }
        let p = plan(&r, &s, true, true, None, grouped);
        let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        for (epoch, count) in [(0, 2), (1, 8)] {
            let batch = vec![(a.clone(), 1)];
            add(
                &mut bag,
                e.apply_sources(rock_core::Epoch(epoch), &[(RelationId(1), &batch)])
                    .unwrap(),
            );
            assert_eq!(bag, out(&p, grouped, count));
        }
    }
}
#[test]
fn public_wide_null_support_and_count_star_retry() {
    let (r, s) = (schema(true), schema(true));
    let rr = (1..=3)
        .map(|i| (row(&r, i, None), i64::MAX))
        .collect::<Vec<_>>();
    let ss = vec![(row(&s, 1, Some(1)), i64::MAX)];
    let p = plan(&r, &s, true, false, Some(Expr::Column(FieldId(12))), true);
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    add(
        &mut bag,
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &rr), (RelationId(2), &ss)],
        )
        .unwrap(),
    );
    assert_eq!(bag, out(&p, true, 0));
    let star = plan(&r, &s, true, false, None, true);
    let mut e = JoinCountEngine::new(&star, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &rr), (RelationId(2), &ss)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), rock_core::Epoch(0));
    assert!(e.output().is_empty());
    let one = vec![(row(&r, 9, None), 1)];
    let other = vec![(row(&s, 9, Some(1)), 1)];
    let got = e
        .apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &one), (RelationId(2), &other)],
        )
        .unwrap();
    assert_eq!(got, out(&star, true, 2).into_iter().collect::<Vec<_>>());
}
#[test]
fn public_canceled_join_rows_skip_fallible_count_argument() {
    let (r, s) = (schema(true), schema(true));
    let expr = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = plan(&r, &s, true, false, Some(expr), false);
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let y = row(&s, 1, Some(1));
    let a = row(&r, 1, Some(i64::MAX));
    let empty = vec![];
    let plus_y = vec![(y.clone(), 1)];
    assert!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &empty), (RelationId(2), &plus_y)]
        )
        .unwrap()
        .is_empty()
    );
    let plus_a = vec![(a, 1)];
    let minus_y = vec![(y, -1)];
    assert!(
        e.apply_sources(
            rock_core::Epoch(1),
            &[(RelationId(1), &plus_a), (RelationId(2), &minus_y)]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn public_zero_joined_rows_skip_fallible_post_join_filter() {
    use rock_algebra::Node;
    let (r, s) = (schema(true), schema(true));
    let original = plan(&r, &s, true, false, None, false);
    let Node::Count { input, .. } = original.node() else {
        panic!()
    };
    let predicate = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(12))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let filtered = Plan::filter(input.as_ref().clone(), predicate).unwrap();
    let p = Plan::count(filtered, vec![], None, FieldId(50), "n".into()).unwrap();
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let (a, y) = (row(&r, 1, Some(i64::MAX)), row(&s, 1, Some(1)));
    let (empty, plus_y) = (vec![], vec![(y.clone(), 1)]);
    assert!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &empty), (RelationId(2), &plus_y)]
        )
        .unwrap()
        .is_empty()
    );
    let (plus_a, minus_y) = (vec![(a, 1)], vec![(y.clone(), -1)]);
    assert!(
        e.apply_sources(
            rock_core::Epoch(1),
            &[(RelationId(1), &plus_a), (RelationId(2), &minus_y)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply_sources(
            rock_core::Epoch(2),
            &[(RelationId(1), &empty), (RelationId(2), &plus_y)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), rock_core::Epoch(2));
    assert!(
        e.apply_sources(
            rock_core::Epoch(2),
            &[(RelationId(1), &empty), (RelationId(2), &empty)]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn fixed_public_limits_reject_and_retry_after_seeded_state() {
    let (r, s) = (schema(true), schema(true));
    let p = plan(&r, &s, false, true, None, true);
    let keyed = |schema: &Schema, key, id| {
        Row::new(
            schema,
            vec![Value::BigInt(key), Value::BigInt(id), Value::BigInt(1)],
        )
        .unwrap()
    };
    let seed = vec![(keyed(&r, 7, 1), 1)];
    let retry_r = vec![(keyed(&r, 8, 2), 1)];
    let retry_s = vec![(keyed(&s, 8, 3), 1)];
    let remove_r = vec![(keyed(&r, 8, 2), -1)];
    let remove_s = vec![(keyed(&s, 8, 3), -1)];
    let many_r: Vec<_> = (20..28).map(|k| (keyed(&r, k, k), 1)).collect();
    let many_s: Vec<_> = (20..28).map(|k| (keyed(&s, k, k), 1)).collect();
    let empty = vec![];
    for kind in 0..4 {
        let limit = |n| {
            let mut b = bounds();
            match kind {
                0 => b.work = n,
                1 => b.bytes = n,
                2 => b.state_rows = n,
                _ => b.output_rows = n,
            };
            b
        };
        let fits = |n| {
            let Ok(mut e) = JoinCountEngine::new(&p, limit(n)) else {
                return false;
            };
            e.apply_sources(
                rock_core::Epoch(0),
                &[(RelationId(1), &seed), (RelationId(2), &empty)],
            )
            .is_ok()
                && e.apply_sources(
                    rock_core::Epoch(1),
                    &[(RelationId(1), &retry_r), (RelationId(2), &retry_s)],
                )
                .is_ok()
                && e.apply_sources(
                    rock_core::Epoch(2),
                    &[(RelationId(1), &remove_r), (RelationId(2), &remove_s)],
                )
                .is_ok()
        };
        let mut lo = 0;
        let mut hi = match kind {
            0 => bounds().work,
            1 => bounds().bytes,
            2 => bounds().state_rows,
            _ => bounds().output_rows,
        };
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut e = JoinCountEngine::new(&p, limit(lo)).unwrap();
        let mut clean = JoinCountEngine::new(&p, limit(lo)).unwrap();
        assert_eq!(
            e.apply_sources(
                rock_core::Epoch(0),
                &[(RelationId(1), &seed), (RelationId(2), &empty)]
            )
            .unwrap(),
            clean
                .apply_sources(
                    rock_core::Epoch(0),
                    &[(RelationId(1), &seed), (RelationId(2), &empty)]
                )
                .unwrap()
        );
        let before = e.output().to_vec();
        assert_eq!(before, out(&p, true, 1).into_iter().collect::<Vec<_>>());
        let expected = match kind {
            0 => Error::WorkLimit,
            1 => Error::ByteLimit,
            2 => Error::StateLimit,
            _ => Error::OutputLimit,
        };
        assert_eq!(
            e.apply_sources(
                rock_core::Epoch(1),
                &[(RelationId(1), &many_r), (RelationId(2), &many_s)]
            ),
            Err(expected)
        );
        assert_eq!(e.epoch(), rock_core::Epoch(1));
        assert_eq!(e.output(), before);
        let absent = vec![(many_r[0].0.clone(), -1)];
        assert_eq!(
            e.apply_sources(
                rock_core::Epoch(1),
                &[(RelationId(1), &absent), (RelationId(2), &empty)]
            ),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), rock_core::Epoch(1));
        assert_eq!(e.output(), before);
        let result = e
            .apply_sources(
                rock_core::Epoch(1),
                &[(RelationId(1), &retry_r), (RelationId(2), &retry_s)],
            )
            .unwrap();
        let expected = Row::new(p.schema(), vec![Value::BigInt(8), Value::BigInt(2)]).unwrap();
        assert_eq!(result, &[(expected, 1)]);
        assert_eq!(
            e.output(),
            clean
                .apply_sources(
                    rock_core::Epoch(1),
                    &[(RelationId(1), &retry_r), (RelationId(2), &retry_s)]
                )
                .unwrap()
        );
        assert_eq!(
            e.apply_sources(
                rock_core::Epoch(2),
                &[(RelationId(1), &remove_r), (RelationId(2), &remove_s)]
            )
            .unwrap(),
            clean
                .apply_sources(
                    rock_core::Epoch(2),
                    &[(RelationId(1), &remove_r), (RelationId(2), &remove_s)]
                )
                .unwrap()
        );
        eprintln!("fixed resource kind {kind}: {lo}");
    }
}

#[test]
fn named_source_validation_is_atomic_and_computed_keys_remain_fenced() {
    let (r, s) = (schema(true), schema(true));
    let p = plan(&r, &s, false, true, None, true);
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let (a, b) = (
        vec![(row(&r, 1, Some(1)), 1)],
        vec![(row(&s, 2, Some(1)), 1)],
    );
    assert_eq!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &a), (RelationId(1), &a)]
        ),
        Err(Error::WrongSource)
    );
    assert_eq!(e.epoch(), rock_core::Epoch(0));
    assert!(e.output().is_empty());
    let wrong_schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::Boolean,
        nullable: false,
    }])
    .unwrap();
    let malformed = vec![(
        Row::new(&wrong_schema, vec![Value::Boolean(true)]).unwrap(),
        0,
    )];
    assert!(matches!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &a), (RelationId(2), &malformed)]
        ),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), rock_core::Epoch(0));
    assert!(
        !e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &a), (RelationId(2), &b)]
        )
        .unwrap()
        .is_empty()
    );

    let computed = Plan::project(
        Plan::source(RelationId(1), r.clone()),
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let other = role(2, &s, 21, 22);
    let right = role(1, &r, 31, 32);
    let joined = Plan::inner_join(
        Plan::union_all(computed, other).unwrap(),
        right,
        vec![(FieldId(11), FieldId(31))],
    )
    .unwrap();
    let count = Plan::count(joined, vec![], None, FieldId(40), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&count, bounds()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn numeric_physical_source_remains_fenced_even_when_projected_out() {
    let numeric = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let plain = Schema::new(vec![Field {
        id: FieldId(3),
        name: "k".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let project_key = |source: Plan, from, to| {
        Plan::project(
            source,
            vec![Projection {
                id: FieldId(to),
                name: "k".into(),
                expr: Expr::Column(FieldId(from)),
            }],
        )
        .unwrap()
    };
    let left = project_key(Plan::source(RelationId(1), numeric), 1, 11);
    let other = project_key(Plan::source(RelationId(2), plain.clone()), 3, 21);
    let right = project_key(Plan::source(RelationId(2), plain), 3, 31);
    let joined = Plan::inner_join(
        Plan::union_all(left, other).unwrap(),
        right,
        vec![(FieldId(11), FieldId(31))],
    )
    .unwrap();
    let p = Plan::count(joined, vec![], None, FieldId(40), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&p, bounds()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn invalid_other_source_precedes_fallible_count_argument_and_retry() {
    let (r, s) = (schema(true), schema(true));
    let expr = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = plan(&r, &s, true, false, Some(expr), false);
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let bad = vec![(row(&r, 1, Some(i64::MAX)), 1)];
    let other = row(&s, 1, Some(1));
    let invalid = vec![(other.clone(), -1)];
    assert_eq!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &bad), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let wrong_schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "wrong".into(),
        data_type: LogicalType::Boolean,
        nullable: false,
    }])
    .unwrap();
    let malformed = vec![(
        Row::new(&wrong_schema, vec![Value::Boolean(true)]).unwrap(),
        0,
    )];
    assert!(matches!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &bad), (RelationId(2), &malformed)]
        ),
        Err(Error::InvalidRow(_))
    ));
    let valid = vec![(other, 1)];
    assert_eq!(
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &bad), (RelationId(2), &valid)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), rock_core::Epoch(0));
    assert_eq!(
        e.output(),
        out(&p, false, 0).into_iter().collect::<Vec<_>>()
    );
    let good = vec![(row(&r, 1, Some(1)), 1)];
    let mut bag = out(&p, false, 0);
    add(
        &mut bag,
        e.apply_sources(
            rock_core::Epoch(0),
            &[(RelationId(1), &good), (RelationId(2), &valid)],
        )
        .unwrap(),
    );
    assert_eq!(bag, out(&p, false, 2));
}
