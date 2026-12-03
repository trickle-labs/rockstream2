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
