use rock_algebra::{AggregateSlot, Expr, Plan, PlanError};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, Value};
fn source() -> Plan {
    Plan::source(
        RelationId(1),
        Schema::new(vec![Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        }])
        .unwrap(),
    )
}
fn slot(i: u64) -> AggregateSlot {
    AggregateSlot::CountExpr {
        expr: Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        id: FieldId(i + 2),
        name: format!("c{i}"),
    }
}
#[test]
fn total_expression_forest_includes_filter_and_all_slots() {
    let pred = Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let filtered = || Plan::filter(source(), pred.clone()).unwrap();
    assert!(Plan::ordered_aggregates(filtered(), vec![], (0..1365).map(slot).collect()).is_ok());
    assert!(matches!(
        Plan::ordered_aggregates(filtered(), vec![], (0..1366).map(slot).collect()),
        Err(PlanError::ResourceLimit)
    ));
}
#[test]
fn expression_literal_capacity_counts_toward_plan_limit() {
    let text = String::with_capacity(16 * 1024 * 1024 + 1);
    let slot = AggregateSlot::CountExpr {
        expr: Box::new(Expr::Literal {
            value: Value::Text(text),
            data_type: LogicalType::BinaryUtf8V1,
        }),
        id: FieldId(2),
        name: "c".into(),
    };
    assert!(matches!(
        Plan::ordered_aggregates(source(), vec![], vec![slot]),
        Err(PlanError::ResourceLimit)
    ));
}

#[test]
fn joined_expression_slot_executes_and_nested_join_stays_fenced() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_core::{Epoch, Row};
    use rock_engine::{JoinCountEngine, Limits};
    use std::collections::BTreeMap;
    let left = source();
    let other = Plan::source(
        RelationId(2),
        Schema::new(vec![Field {
            id: FieldId(10),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        }])
        .unwrap(),
    );
    let lrow = Row::new(left.schema(), vec![Value::BigInt(1)]).unwrap();
    let rrow = Row::new(other.schema(), vec![Value::BigInt(1)]).unwrap();
    let join = Plan::inner_join(left, other, vec![(FieldId(1), FieldId(10))]).unwrap();
    let extra = Plan::source(
        RelationId(3),
        Schema::new(vec![Field {
            id: FieldId(11),
            name: "k2".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        }])
        .unwrap(),
    );
    let nested = Plan::inner_join(join.clone(), extra, vec![(FieldId(1), FieldId(11))]).unwrap();
    assert!(matches!(
        Plan::ordered_aggregates(nested, vec![], vec![slot(0)]),
        Err(PlanError::WrongExpressionType)
    ));
    let p = Plan::ordered_aggregates(join, vec![], vec![slot(0)]).unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let refs = ReferenceLimits {
        rows: 16,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let zero = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
    let two = Row::new(p.schema(), vec![Value::BigInt(2)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &vec![(lrow.clone(), 1)], &vec![(rrow.clone(), 2)])
            .unwrap(),
        &[(zero, -1), (two.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(lrow, 1)]),
                (RelationId(2), vec![(rrow, 2)])
            ]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(two, 1)])
    );
}

#[test]
fn multiple_count_expressions_keep_separate_null_support() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_core::{Epoch, Row};
    use rock_engine::{CountEngine, Limits};
    use std::collections::BTreeMap;
    let s = source();
    let schema = s.schema().clone();
    let p = Plan::ordered_aggregates(
        s,
        vec![],
        vec![
            slot(0),
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Literal {
                    value: Value::Null,
                    data_type: LogicalType::BigInt,
                }),
                id: FieldId(3),
                name: "nulls".into(),
            },
        ],
    )
    .unwrap();
    let row = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
    let null = Row::new(&schema, vec![Value::Null]).unwrap();
    let zero = Row::new(p.schema(), vec![Value::BigInt(0), Value::BigInt(0)]).unwrap();
    let one = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(0)]).unwrap();
    let mut e = CountEngine::new(
        &p,
        Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let changes = vec![(row.clone(), 1), (null, 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &changes).unwrap(),
        &[(zero, -1), (one.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), changes)]),
            ReferenceLimits {
                rows: 100,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(one, 1)])
    );
}

#[test]
fn expression_slot_work_and_byte_rejection_preserves_seed() {
    use rock_core::{Epoch, Row};
    use rock_engine::{CountEngine, Error, Limits};
    let s = source();
    let schema = s.schema().clone();
    let p = Plan::ordered_aggregates(s, vec![FieldId(1)], vec![slot(0)]).unwrap();
    let row = |n| Row::new(&schema, vec![Value::BigInt(n)]).unwrap();
    let seed = row(0);
    let batch = (1..=8).map(|n| (row(n), 1)).collect::<Vec<_>>();
    let base = Limits {
        input_rows: 32,
        state_rows: 64,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    for bytes in [false, true] {
        let fits = |n| {
            let mut lim = base;
            if bytes {
                lim.bytes = n
            } else {
                lim.work = n
            };
            CountEngine::new(&p, lim).is_ok_and(|mut e| {
                e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
                    .is_ok()
                    && e.apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                        .is_ok()
            })
        };
        let (mut lo, mut hi) = (0, if bytes { base.bytes } else { base.work });
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut lim = base;
        if bytes {
            lim.bytes = lo
        } else {
            lim.work = lo
        };
        let mut e = CountEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &batch),
            Err(if bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(batch[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let retry = e
            .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
            .unwrap()
            .to_vec();
        let mut clean = CountEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), RelationId(1), &vec![(seed.clone(), 1)])
            .unwrap();
        assert_eq!(
            retry,
            clean
                .apply(Epoch(1), RelationId(1), &vec![(seed.clone(), -1)])
                .unwrap()
        );
        assert_eq!(retry.len(), 1);
    }
}

#[test]
fn zero_net_suppresses_overflow_but_zero_weight_rows_are_validated() {
    use rock_core::{Epoch, Row};
    use rock_engine::{CountEngine, Error, Limits};
    let source = source();
    let schema = source.schema().clone();
    let p = Plan::ordered_aggregates(source, vec![], vec![slot(0)]).unwrap();
    let mut e = CountEngine::new(
        &p,
        Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let bad = Row::new(&schema, vec![Value::BigInt(i64::MAX)]).unwrap();
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(bad.clone(), 1), (bad, -1)])
            .unwrap()
            .is_empty()
    );
    let wrong = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::BinaryUtf8V1,
        nullable: true,
    }])
    .unwrap();
    let malformed = Row::new(&wrong, vec![Value::Text("bad".into())]).unwrap();
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(malformed, 0)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(1));
}

#[test]
fn avg_and_expression_slots_use_representation_aware_facade() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
    use rock_core::{
        Epoch, Row,
        decimal::{Decimal, DecimalType},
    };
    use rock_engine::{CountEngine, Error, Limits, OrderedAvgEngine};
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
    ])
    .unwrap();
    let p = Plan::ordered_aggregates(
        Plan::source(RelationId(1), s.clone()),
        vec![],
        vec![
            slot(0),
            AggregateSlot::AvgDecimal {
                field: FieldId(2),
                id: FieldId(3),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let lim = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert!(matches!(
        CountEngine::new(&p, lim),
        Err(Error::UnsupportedPlan)
    ));
    let row = Row::new(
        &s,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 250).unwrap()),
        ],
    )
    .unwrap();
    let mut e = OrderedAvgEngine::new(&p, lim).unwrap();
    let out = e
        .apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
        .unwrap();
    assert_eq!(out.len(), 2);
    assert!(out.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="2.5000000000000000")));
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(row, 1)])]),
        ReferenceLimits {
            rows: 16,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="2.5000000000000000")
    );
}

#[test]
fn expression_slots_evaluate_in_declared_order() {
    use rock_core::{Epoch, Row};
    use rock_engine::{CountEngine, Error, Limits};
    let s = source();
    let schema = s.schema().clone();
    let add = Expr::Add(
        Box::new(Expr::Column(FieldId(1))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let text = || Expr::Literal {
        value: Value::Text("x".repeat(100_000)),
        data_type: LogicalType::BinaryUtf8V1,
    };
    let equal = Expr::Equal(Box::new(text()), Box::new(text()));
    let make = |first: Expr, second: Expr| {
        Plan::ordered_aggregates(
            s.clone(),
            vec![],
            vec![
                AggregateSlot::CountExpr {
                    expr: Box::new(first),
                    id: FieldId(2),
                    name: "a".into(),
                },
                AggregateSlot::CountExpr {
                    expr: Box::new(second),
                    id: FieldId(3),
                    name: "b".into(),
                },
            ],
        )
        .unwrap()
    };
    let first = make(add.clone(), equal.clone());
    let reversed = make(equal, add);
    let row = Row::new(&schema, vec![Value::BigInt(i64::MAX)]).unwrap();
    let run = |p: &Plan, work| {
        let lim = Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 10_000_000,
            work,
        };
        match CountEngine::new(p, lim) {
            Ok(mut e) => e
                .apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
                .map(|_| ()),
            Err(e) => Err(e),
        }
    };
    let (mut lo, mut hi) = (0, 100_000_000);
    assert_eq!(run(&first, hi), Err(Error::Overflow));
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if run(&first, mid) == Err(Error::Overflow) {
            hi = mid
        } else {
            lo = mid + 1
        }
    }
    assert_eq!(run(&first, lo), Err(Error::Overflow));
    assert_eq!(run(&reversed, lo), Err(Error::WorkLimit));
}

#[test]
fn expression_slot_output_limit_preserves_seed_and_retry() {
    use rock_core::{Epoch, Row};
    use rock_engine::{CountEngine, Error, Limits};
    let s = source();
    let schema = s.schema().clone();
    let p = Plan::ordered_aggregates(s, vec![FieldId(1)], vec![slot(0)]).unwrap();
    let row = |n| Row::new(&schema, vec![Value::BigInt(n)]).unwrap();
    let a = row(1);
    let fresh = row(2);
    let lim = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 1,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let mut e = CountEngine::new(&p, lim).unwrap();
    e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), 1), (fresh.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(fresh, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let retry = e
        .apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
        .unwrap()
        .to_vec();
    let mut clean = CountEngine::new(&p, lim).unwrap();
    clean
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    assert_eq!(
        retry,
        clean
            .apply(Epoch(1), RelationId(1), &vec![(a, -1)])
            .unwrap()
    );
    assert_eq!(retry.len(), 1);
}
