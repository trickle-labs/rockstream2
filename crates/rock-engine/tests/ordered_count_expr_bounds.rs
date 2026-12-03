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
fn joined_expression_slot_is_fenced() {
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
    let join = Plan::inner_join(source(), other, vec![(FieldId(1), FieldId(10))]).unwrap();
    assert!(matches!(
        Plan::ordered_aggregates(join, vec![], vec![slot(0)]),
        Err(PlanError::WrongExpressionType)
    ));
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
