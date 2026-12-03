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
