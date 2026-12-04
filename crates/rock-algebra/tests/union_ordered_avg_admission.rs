use rock_algebra::{AggregateSlot, Expr, Plan, Projection};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
#[test]
fn union_role_ordered_avg_reaches_typed_plan() {
    let f = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    };
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let r = Schema::new(vec![f(3, LogicalType::BigInt)]).unwrap();
    let role = || {
        Plan::project(
            Plan::source(RelationId(1), s.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "amount".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let j = Plan::inner_join(
        Plan::union_all(role(), role()).unwrap(),
        Plan::source(RelationId(2), r),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(11)],
        vec![
            AggregateSlot::Count {
                field: FieldId(12),
                id: FieldId(20),
                name: "c".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(12),
                id: FieldId(21),
                name: "avg".into(),
            },
        ],
    );
    assert!(p.is_ok(), "{p:?}");
}
