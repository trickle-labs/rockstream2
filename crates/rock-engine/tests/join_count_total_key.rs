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
                let mut lo = 0;
                let mut hi = bound.work;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut probe = bound;
                    probe.work = mid;
                    let admitted = JoinCountEngine::new(&p, probe).is_ok_and(|mut e| {
                        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![]).is_ok()
                    });
                    if admitted {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                bound.work = lo;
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

#[test]
fn unmatched_non_key_errors_precede_outer_filter_and_retry() {
    use rock_core::decimal::{Decimal, DecimalType};
    let input_type = DecimalType::new(3, 1).unwrap();
    let target_type = DecimalType::new(2, 0).unwrap();
    let left_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(5),
            name: "d".into(),
            data_type: LogicalType::Decimal(input_type),
            nullable: false,
        },
    ])
    .unwrap();
    for cast in [false, true] {
        let projections = vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(15),
                name: "d".into(),
                expr: Expr::Column(FieldId(5)),
            },
            Projection {
                id: FieldId(13),
                name: "flag".into(),
                expr: Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(lit(0))),
            },
            Projection {
                id: FieldId(14),
                name: "danger".into(),
                expr: if cast {
                    Expr::CastDecimal {
                        field: FieldId(5),
                        target: target_type,
                    }
                } else {
                    Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(lit(1)))
                },
            },
        ];
        let left = Plan::project(
            Plan::source(RelationId(1), left_schema.clone()),
            projections,
        )
        .unwrap();
        let right = input(2, 3, 21, 1);
        let joined = Plan::inner_join(left, right, vec![(FieldId(13), FieldId(23))]).unwrap();
        let filtered = Plan::filter(
            joined,
            Expr::Literal {
                value: Value::Boolean(false),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        let count = Plan::count(filtered, vec![], None, FieldId(30), "n".into()).unwrap();
        let make_left = |v, d| {
            Row::new(
                &left_schema,
                vec![
                    Value::BigInt(1),
                    Value::BigInt(v),
                    Value::Decimal(Decimal::new(input_type, d).unwrap()),
                ],
            )
            .unwrap()
        };
        let bad = make_left(if cast { 2 } else { i64::MAX }, if cast { 999 } else { 10 });
        let good = make_left(2, 10);
        let absent = row(&schema(3), 9, Some(2));
        let mut e = JoinCountEngine::new(&count, limits()).unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(absent, -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.output(), before);
        assert!(matches!(
            e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(good.clone(), 0)]),
            Err(Error::InvalidRow(_))
        ));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(0), &vec![(bad, 1)], &vec![]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert_eq!(e.output(), before);
        assert!(
            e.apply(Epoch(0), &vec![(good, 1)], &vec![])
                .unwrap()
                .is_empty()
        );
        assert_eq!(e.epoch(), Epoch(1));
    }
}

#[test]
fn wide_total_key_null_count_is_exact_without_materializing_join() {
    let count = Plan::count(
        plan(),
        vec![],
        Some(Expr::Literal {
            value: Value::Null,
            data_type: LogicalType::BigInt,
        }),
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&count, limits()).unwrap();
    let out = Row::new(count.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(e.output(), &[(out.clone(), 1)]);
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    let l = row(&schema(1), 1, Some(2));
    let r = row(&schema(3), 2, Some(2));
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(l.clone(), i64::MAX)],
            &vec![(r.clone(), 2)],
        )
        .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(out.clone(), 1)]));
    let sources = Sources::from([
        (RelationId(1), vec![(l.clone(), i64::MAX)]),
        (RelationId(2), vec![(r.clone(), 2)]),
    ]);
    assert_eq!(
        evaluate(
            &count,
            &sources,
            ReferenceLimits {
                rows: 10_000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        ),
        Ok(BTreeMap::from([(out.clone(), 1)]))
    );
    add(
        &mut bag,
        e.apply(Epoch(1), &vec![(l, -i64::MAX)], &vec![(r, -2)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(out, 1)]));
}

#[test]
fn paired_count_sum_keeps_computed_key_fence() {
    use rock_core::decimal::DecimalType;
    let right_schema = Schema::new(vec![
        Field {
            id: FieldId(3),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(4),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(5),
            name: "amount".into(),
            data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
            nullable: true,
        },
    ])
    .unwrap();
    let right = Plan::project(
        Plan::source(RelationId(2), right_schema),
        vec![
            Projection {
                id: FieldId(21),
                name: "k".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(22),
                name: "v".into(),
                expr: Expr::Column(FieldId(4)),
            },
            Projection {
                id: FieldId(25),
                name: "amount".into(),
                expr: Expr::Column(FieldId(5)),
            },
            Projection {
                id: FieldId(23),
                name: "flag".into(),
                expr: Expr::Greater(Box::new(Expr::Column(FieldId(4))), Box::new(lit(1))),
            },
        ],
    )
    .unwrap();
    let joined =
        Plan::inner_join(input(1, 1, 11, 0), right, vec![(FieldId(13), FieldId(23))]).unwrap();
    assert!(matches!(
        Plan::count_sum_decimal(
            joined,
            vec![],
            FieldId(25),
            FieldId(30),
            "n".into(),
            FieldId(31),
            "s".into()
        ),
        Err(rock_algebra::PlanError::WrongExpressionType)
    ));
}

#[test]
fn calibrated_work_and_byte_rejection_preserves_nonempty_join_and_retries() {
    let p = Plan::count(plan(), vec![], None, FieldId(30), "n".into()).unwrap();
    let first = row(&schema(1), 1, Some(2));
    let next = row(&schema(1), 2, Some(2));
    let right = row(&schema(3), 1, Some(2));
    let seed_left = vec![(first.clone(), 1)];
    let seed_right = vec![(right.clone(), 1)];
    let small = vec![(next.clone(), 1)];
    let remove = vec![(first, -1), (next, -1)];
    let large: Vec<_> = (2..18).map(|i| (row(&schema(1), i, Some(2)), 1)).collect();

    for byte_limit in [false, true] {
        let make_limits = |n| {
            let mut bound = limits();
            if byte_limit {
                bound.bytes = n;
            } else {
                bound.work = n;
            }
            bound
        };
        let fits_small = |n| {
            let Ok(mut e) = JoinCountEngine::new(&p, make_limits(n)) else {
                return false;
            };
            e.apply(Epoch(0), &seed_left, &seed_right).is_ok()
                && e.apply(Epoch(1), &small, &vec![]).is_ok()
                && e.apply(Epoch(2), &remove, &vec![]).is_ok()
        };
        let mut low = 0;
        let mut high = if byte_limit {
            limits().bytes
        } else {
            limits().work
        };
        assert!(fits_small(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits_small(mid) {
                high = mid;
            } else {
                low = mid;
            }
        }
        let mut engine = JoinCountEngine::new(&p, make_limits(high)).unwrap();
        let mut clean = JoinCountEngine::new(&p, make_limits(high)).unwrap();
        let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, engine.output());
        assert_eq!(bag, BTreeMap::from([(out(0), 1)]));
        assert_eq!(
            engine.apply(Epoch(0), &seed_left, &seed_right).unwrap(),
            clean.apply(Epoch(0), &seed_left, &seed_right).unwrap()
        );
        let before = engine.output().to_vec();
        add(&mut bag, &before);
        assert_eq!(bag, BTreeMap::from([(out(1), 1)]));
        let expected = if byte_limit {
            Error::ByteLimit
        } else {
            Error::WorkLimit
        };
        assert_eq!(engine.apply(Epoch(1), &large, &vec![]), Err(expected));
        assert_eq!(engine.epoch(), Epoch(1));
        assert_eq!(engine.output(), before);
        assert_eq!(
            engine.apply(Epoch(1), &small, &vec![]).unwrap(),
            clean.apply(Epoch(1), &small, &vec![]).unwrap()
        );
        add(&mut bag, engine.output());
        assert_eq!(bag, BTreeMap::from([(out(2), 1)]));
        let after_retry = engine.output().to_vec();
        let rejected_only = large.last().unwrap().0.clone();
        assert_eq!(
            engine.apply(Epoch(2), &vec![(rejected_only, -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(2));
        assert_eq!(engine.output(), after_retry);
        assert_eq!(
            engine.apply(Epoch(2), &remove, &vec![]).unwrap(),
            clean.apply(Epoch(2), &remove, &vec![]).unwrap()
        );
        add(&mut bag, engine.output());
        assert_eq!(bag, BTreeMap::from([(out(0), 1)]));
        assert_eq!(engine.epoch(), Epoch(3));
    }
}
