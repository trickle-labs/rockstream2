//! Independent fixture Q2: branch-filtered repeated source UNION joined to r.
use rock_algebra::{AggregateSlot, Expr, Plan, Projection};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
#[test]
fn independently_specified_union_join_count_sum_cuts() {
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(ty)),
        field(4, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![field(5, "k", LogicalType::BigInt)]).unwrap();
    let source = || Plan::source(RelationId(1), s.clone());
    let role = |predicate| {
        let filtered = Plan::filter(source(), predicate).unwrap();
        Plan::project(
            filtered,
            vec![
                Projection {
                    id: FieldId(11),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "x".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(13),
                    name: "amount".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap()
    };
    let u = Plan::union_all(
        role(Expr::Column(FieldId(4))),
        role(Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(0)),
        )),
    )
    .unwrap();
    let j = Plan::inner_join(
        u,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(5))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        j,
        vec![FieldId(11)],
        vec![
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(12))),
                    Box::new(lit(1)),
                )),
                id: FieldId(20),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(13),
                id: FieldId(21),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    assert!(e.output().is_empty());
    let row = |k, x, cents, enabled| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                x,
                Value::Decimal(Decimal::new(ty, cents).unwrap()),
                enabled,
            ],
        )
        .unwrap()
    };
    let a = row(1, Value::BigInt(1), 200, Value::Boolean(true));
    let b = row(2, Value::BigInt(4), 500, Value::Boolean(true));
    let null = row(1, Value::Null, 300, Value::Boolean(true));
    let z = row(1, Value::BigInt(0), 400, Value::Boolean(true));
    let rr = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let batch1 = vec![(a.clone(), 1), (b.clone(), 1)];
    let right1 = vec![(rr.clone(), 1)];
    let d = e
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &batch1), (RelationId(2), &right1)],
        )
        .unwrap();
    assert_eq!(d.len(), 1);
    let (out, w) = &d[0];
    assert_eq!(*w, 1);
    assert!(
        matches!(out.values(),[Value::BigInt(1),Value::BigInt(2),Value::Numeric(v)] if v.to_string()=="4.00")
    );
    let left2 = vec![(a, -1), (null.clone(), 1)];
    let right2 = vec![(rr, 1)];
    let d = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &left2), (RelationId(2), &right2)],
        )
        .unwrap();
    assert_eq!(d.len(), 2);
    assert!(d.iter().any(|(out,w)|*w==1 && matches!(out.values(),[Value::BigInt(1),Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="6.00")));
    let _ = z;
}
