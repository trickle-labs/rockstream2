//! Ordered filter and identity-preserving computed input projection.
use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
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
        vec![(FieldId(14), FieldId(24))],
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
#[test]
fn source_errors_precede_fallible_keys_and_retry() {
    for left_above in [false, true] {
        for right_above in [false, true] {
            let p = plan(left_above, right_above);
            for left_bad in [false, true] {
                let mut engine = JoinEngine::new(&p, limits()).unwrap();
                let l = row(
                    &schema(1),
                    1,
                    Some(if left_bad { i64::MAX } else { 4 }),
                    Some(1),
                );
                let r = row(
                    &schema(4),
                    2,
                    Some(if left_bad { 4 } else { i64::MAX }),
                    Some(1),
                );
                let (lc, rc) = if left_bad {
                    (vec![(l, 1)], vec![(r, -1)])
                } else {
                    (vec![(l, -1)], vec![(r, 1)])
                };
                assert_eq!(
                    engine.apply(Epoch(0), &lc, &rc),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), Epoch(0));
                let good_l = row(&schema(1), 1, Some(4), Some(1));
                let good_r = row(&schema(4), 2, Some(4), Some(1));
                assert_eq!(
                    engine
                        .apply(Epoch(0), &vec![(good_l, 1)], &vec![(good_r, 1)])
                        .unwrap()
                        .len(),
                    1
                );
            }
        }
    }
}
#[test]
fn excluded_overflow_is_retained_without_matching() {
    for left_side in [false, true] {
        let p = plan(false, false);
        let mut engine = JoinEngine::new(&p, limits()).unwrap();
        let l = row(
            &schema(1),
            1,
            Some(if left_side { i64::MAX } else { 4 }),
            Some(if left_side { 0 } else { 1 }),
        );
        let r = row(
            &schema(4),
            2,
            Some(if left_side { 4 } else { i64::MAX }),
            Some(if left_side { 1 } else { 0 }),
        );
        assert!(
            engine
                .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
                .unwrap()
                .is_empty()
        );
        assert!(
            engine
                .apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)])
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn filter_order_controls_overflow_and_rollback() {
    for left_side in [false, true] {
        let p = plan(left_side, !left_side);
        let mut engine = JoinEngine::new(&p, limits()).unwrap();
        let l = row(
            &schema(1),
            1,
            Some(if left_side { i64::MAX } else { 4 }),
            Some(0),
        );
        let r = row(
            &schema(4),
            2,
            Some(if left_side { 4 } else { i64::MAX }),
            Some(0),
        );
        assert_eq!(
            engine.apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(engine.epoch(), Epoch(0));
        let l = row(&schema(1), 1, Some(4), Some(1));
        let r = row(&schema(4), 2, Some(4), Some(1));
        assert_eq!(
            engine
                .apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)])
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn two_excluded_rows_never_match_and_are_retractable() {
    let p = plan(false, false);
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let l = row(&schema(1), 1, Some(i64::MAX), Some(0));
    let r = row(&schema(4), 2, Some(i64::MAX), Some(0));
    assert!(
        engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn cancelled_overflow_and_malformed_zero_weight() {
    let p = plan(false, false);
    for left_side in [false, true] {
        let mut engine = JoinEngine::new(&p, limits()).unwrap();
        let bad = row(
            &schema(if left_side { 1 } else { 4 }),
            1,
            Some(i64::MAX),
            Some(1),
        );
        let changes = vec![(bad.clone(), 1), (bad, -1)];
        let empty = vec![];
        let (l, r) = if left_side {
            (&changes, &empty)
        } else {
            (&empty, &changes)
        };
        assert!(engine.apply(Epoch(0), l, r).unwrap().is_empty());
        let wrong_schema = Schema::new(vec![Field {
            id: FieldId(99),
            name: "wrong".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        }])
        .unwrap();
        let wrong = Row::new(&wrong_schema, vec![Value::Boolean(true)]).unwrap();
        let changes = vec![(wrong, 0)];
        let (l, r) = if left_side {
            (&changes, &empty)
        } else {
            (&empty, &changes)
        };
        assert!(matches!(
            engine.apply(Epoch(1), l, r),
            Err(Error::InvalidRow(_))
        ));
        assert_eq!(engine.epoch(), Epoch(1));
        assert!(engine.apply(Epoch(1), &empty, &empty).unwrap().is_empty());
    }
}

#[test]
fn resource_rejection_leaves_the_epoch_retryable() {
    let p = plan(false, false);
    let l = row(&schema(1), 1, Some(4), Some(1));
    let r = row(&schema(4), 2, Some(4), Some(1));
    let mut bound = limits();
    bound.state_rows = 1;
    let mut engine = JoinEngine::new(&p, bound).unwrap();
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
fn collisions_match_independent_reference_and_keep_raw_identity() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let p = plan(false, false);
    let a = row(&schema(1), 1, Some(4), Some(1));
    let b = row(&schema(1), 2, Some(4), Some(1));
    let absent = row(&schema(1), 3, Some(4), Some(1));
    let x = row(&schema(4), 7, Some(4), Some(1));
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let emitted = engine
        .apply(
            Epoch(0),
            &vec![(a.clone(), 2), (b.clone(), 1)],
            &vec![(x.clone(), 3)],
        )
        .unwrap();
    let expected = |l: &Row| {
        let mut values = l.values().to_vec();
        values.push(Value::BigInt(5));
        values.extend_from_slice(x.values());
        values.push(Value::BigInt(5));
        Row::new(p.schema(), values).unwrap()
    };
    let raw = BTreeMap::from([(expected(&a), 6), (expected(&b), 3)]);
    assert_eq!(emitted.iter().cloned().collect::<BTreeMap<_, _>>(), raw);
    let sources = Sources::from([
        (RelationId(1), vec![(a, 2), (b, 1)]),
        (RelationId(2), vec![(x, 3)]),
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
        raw
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(absent, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(engine.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
}

#[test]
fn source_count_overflow_precedes_other_side_invalid_retraction() {
    let p = plan(false, false);
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let l = row(&schema(1), 1, Some(i64::MAX), Some(1));
    let r = row(&schema(4), 2, Some(4), Some(1));
    assert_eq!(
        engine.apply(
            Epoch(0),
            &vec![(l.clone(), i64::MAX), (l, 1)],
            &vec![(r, -1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.apply(Epoch(0), &vec![], &vec![]).unwrap().is_empty());
}

#[test]
fn work_and_byte_rejection_is_atomic() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan(false, false);
        let l = row(&schema(1), 1, Some(4), Some(1));
        let r = row(&schema(4), 2, Some(4), Some(1));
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
                    let admitted = JoinEngine::new(&p, probe).is_ok_and(|mut e| {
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
            let mut engine = JoinEngine::new(&p, bound).unwrap();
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
fn an_overflowing_absent_retraction_is_a_source_error() {
    for left_side in [false, true] {
        let p = plan(true, true);
        let mut engine = JoinEngine::new(&p, limits()).unwrap();
        let bad = row(
            &schema(if left_side { 1 } else { 4 }),
            1,
            Some(i64::MAX),
            Some(1),
        );
        let changes = vec![(bad, -1)];
        let empty = vec![];
        let (l, r) = if left_side {
            (&changes, &empty)
        } else {
            (&empty, &changes)
        };
        assert_eq!(
            engine.apply(Epoch(0), l, r),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(0));
        assert!(engine.apply(Epoch(0), &empty, &empty).unwrap().is_empty());
    }
}

#[test]
fn excluded_and_genuine_null_key_rows_share_nonmatching_bucket_safely() {
    let p = plan(false, false);
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let excluded = row(&schema(1), 1, Some(i64::MAX), Some(0));
    let null_key = row(&schema(1), 2, None, Some(1));
    let opposite = row(&schema(4), 3, None, Some(1));
    assert!(
        engine
            .apply(
                Epoch(0),
                &vec![(excluded.clone(), 1), (null_key.clone(), 2)],
                &vec![(opposite.clone(), 1)]
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(
                Epoch(1),
                &vec![(excluded, -1), (null_key, -2)],
                &vec![(opposite, -1)]
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn excluded_and_composite_null_keys_are_nonmatching_and_retractable() {
    let p = Plan::inner_join(
        input(1, 1, 11, false),
        input(4, 2, 21, false),
        vec![(FieldId(14), FieldId(24)), (FieldId(11), FieldId(21))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let excluded = row(&schema(1), 1, Some(i64::MAX), Some(0));
    let null_key = row(&schema(1), 1, None, Some(1));
    let opposite = row(&schema(4), 1, None, Some(1));
    assert!(
        engine
            .apply(
                Epoch(0),
                &vec![(excluded.clone(), 1), (null_key.clone(), 2)],
                &vec![(opposite.clone(), 1)]
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(
                Epoch(1),
                &vec![(excluded, -1), (null_key, -2)],
                &vec![(opposite, -1)]
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn resource_exhaustion_may_precede_invalid_source_and_is_atomic() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan(false, false);
        let mut bound = limits();
        // Keep enough work to construct the plan but not process the whole
        // invalid batch. Rejection must still leave the epoch reusable.
        let mut lo = 0;
        let mut hi = bound.work;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut probe = bound;
            probe.work = mid;
            let admitted = JoinEngine::new(&p, probe)
                .is_ok_and(|mut e| e.apply(Epoch(0), &vec![], &vec![]).is_ok());
            if admitted {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        bound.work = lo;
        let mut engine = JoinEngine::new(&p, bound).unwrap();
        let left = (0..12)
            .map(|i| (row(&schema(1), i, Some(4), Some(1)), 1))
            .collect();
        let absent = row(&schema(4), 1, Some(4), Some(1));
        assert_eq!(
            engine.apply(Epoch(0), &left, &vec![(absent, -1)]),
            Err(Error::WorkLimit)
        );
        assert_eq!(engine.epoch(), Epoch(0));
        assert!(engine.apply(Epoch(0), &vec![], &vec![]).unwrap().is_empty());
    }
}

#[test]
fn cast_greater_computed_key_is_fallible_and_obeys_filter_order() {
    use rock_core::decimal::{Decimal, DecimalType};
    let source_ty = DecimalType::new(8, 2).unwrap();
    let target_ty = DecimalType::new(4, 1).unwrap();
    let left_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::Decimal(source_ty),
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "threshold".into(),
            data_type: LogicalType::Decimal(target_ty),
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let right_schema = Schema::new(vec![Field {
        id: FieldId(10),
        name: "k".into(),
        data_type: LogicalType::Boolean,
        nullable: false,
    }])
    .unwrap();
    let left_row = |v, flag| {
        Row::new(
            &left_schema,
            vec![
                Value::Decimal(Decimal::new(source_ty, v).unwrap()),
                Value::Decimal(Decimal::new(target_ty, 12).unwrap()),
                Value::BigInt(flag),
            ],
        )
        .unwrap()
    };
    let right_row = Row::new(&right_schema, vec![Value::Boolean(true)]).unwrap();
    let predicate = || Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(lit(0)));
    let project = |input| {
        Plan::project(
            input,
            vec![
                Projection {
                    id: FieldId(1),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(2),
                    name: "threshold".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(3),
                    name: "flag".into(),
                    expr: Expr::Column(FieldId(3)),
                },
                Projection {
                    id: FieldId(4),
                    name: "k".into(),
                    expr: Expr::Greater(
                        Box::new(Expr::CastDecimal {
                            field: FieldId(1),
                            target: target_ty,
                        }),
                        Box::new(Expr::Column(FieldId(2))),
                    ),
                },
            ],
        )
        .unwrap()
    };
    for filter_first in [true, false] {
        let src = Plan::source(RelationId(1), left_schema.clone());
        let left = if filter_first {
            project(Plan::filter(src, predicate()).unwrap())
        } else {
            Plan::filter(project(src), predicate()).unwrap()
        };
        let plan = Plan::inner_join(
            left,
            Plan::source(RelationId(2), right_schema.clone()),
            vec![(FieldId(4), FieldId(10))],
        )
        .unwrap();
        let mut e = JoinEngine::new(&plan, limits()).unwrap();
        let bad = left_row(99995, 1);
        assert_eq!(
            e.apply(
                Epoch(0),
                &vec![(bad.clone(), 1)],
                &vec![(right_row.clone(), -1)]
            ),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert_eq!(
            e.apply(Epoch(0), &vec![(bad, 1)], &vec![]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
        let masked = left_row(99995, 0);
        if filter_first {
            assert!(
                e.apply(Epoch(0), &vec![(masked.clone(), 1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                e.apply(Epoch(1), &vec![(masked.clone(), -2)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert!(
                e.apply(Epoch(1), &vec![(masked, -1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
        } else {
            assert_eq!(
                e.apply(Epoch(0), &vec![(masked, 1)], &vec![]),
                Err(Error::Overflow)
            );
        }
        let epoch = e.epoch();
        assert_eq!(
            e.apply(
                epoch,
                &vec![(left_row(125, 1), 1)],
                &vec![(right_row.clone(), 1)]
            )
            .unwrap()
            .len(),
            1
        );
    }
}
