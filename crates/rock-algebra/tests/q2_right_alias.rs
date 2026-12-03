use rock_algebra::{AggregateSlot, Expr, Plan, PlanError, Projection};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, Value, decimal::DecimalType};
fn f(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("x{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn proj(id: u64, expr: Expr, name: String) -> Projection {
    Projection {
        id: FieldId(id),
        name,
        expr,
    }
}
#[test]
fn union_join_accepts_only_full_positional_right_alias_and_counts_its_backing() {
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let r = Schema::new(vec![f(7, LogicalType::BigInt), f(8, LogicalType::BigInt)]).unwrap();
    let left = || {
        let role = || {
            Plan::project(
                Plan::source(RelationId(1), s.clone()),
                vec![
                    proj(11, Expr::Column(FieldId(1)), "k".into()),
                    proj(12, Expr::Column(FieldId(2)), "x".into()),
                    proj(13, Expr::Column(FieldId(3)), "v".into()),
                ],
            )
            .unwrap()
        };
        Plan::union_all(role(), role()).unwrap()
    };
    let join = |right| Plan::inner_join(left(), right, vec![(FieldId(11), FieldId(21))]).unwrap();
    let slots = || {
        vec![
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Column(FieldId(12))),
                id: FieldId(30),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(13),
                id: FieldId(31),
                name: "s".into(),
            },
        ]
    };
    let right = |a: Expr, b: Option<Expr>, name: String| {
        let mut fields = vec![proj(21, a, name)];
        if let Some(b) = b {
            fields.push(proj(22, b, "y".into()));
        }
        Plan::project(Plan::source(RelationId(2), r.clone()), fields).unwrap()
    };
    let col = |id| Expr::Column(FieldId(id));
    assert!(
        Plan::ordered_aggregates(
            join(right(col(7), Some(col(8)), "k".into())),
            vec![],
            slots()
        )
        .is_ok()
    );
    for plan in [
        right(col(7), None, "k".into()),
        right(col(8), Some(col(7)), "k".into()),
        right(
            Expr::Add(
                Box::new(col(7)),
                Box::new(Expr::Literal {
                    value: Value::BigInt(0),
                    data_type: LogicalType::BigInt,
                }),
            ),
            Some(col(8)),
            "k".into(),
        ),
    ] {
        assert_eq!(
            Plan::ordered_aggregates(join(plan), vec![], slots()),
            Err(PlanError::WrongExpressionType)
        );
    }
    let mut name = String::with_capacity(17 * 1024 * 1024);
    name.push('k');
    assert_eq!(
        Plan::ordered_aggregates(join(right(col(7), Some(col(8)), name)), vec![], slots()),
        Err(PlanError::ResourceLimit)
    );
    let conflicting = Plan::project(
        Plan::source(RelationId(1), r),
        vec![proj(21, col(7), "k".into()), proj(22, col(8), "y".into())],
    )
    .unwrap();
    assert!(matches!(
        Plan::inner_join(left(), conflicting, vec![(FieldId(11), FieldId(21))]),
        Err(PlanError::ConflictingSource(RelationId(1)))
    ));
}
