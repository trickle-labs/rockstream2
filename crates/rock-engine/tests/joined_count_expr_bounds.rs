use rock_algebra::{AggregateSlot, Expr, Plan, PlanError};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, Value};
#[test]
fn joined_expression_forest_includes_filter_and_every_slot() {
    let field = |id| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable: true,
    };
    let l = Schema::new(vec![field(1)]).unwrap();
    let r = Schema::new(vec![field(2)]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let filtered = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let slot = |i: u64| AggregateSlot::CountExpr {
        expr: Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        id: FieldId(i + 3),
        name: format!("n{i}"),
    };
    assert!(
        Plan::ordered_aggregates(filtered.clone(), vec![], (0..1365).map(slot).collect()).is_ok()
    );
    assert!(matches!(
        Plan::ordered_aggregates(filtered, vec![], (0..1366).map(slot).collect()),
        Err(PlanError::ResourceLimit)
    ));
}
