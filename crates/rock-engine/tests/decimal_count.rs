//! Same-descriptor decimal grouping through direct and joined COUNT.
use rock_algebra::{Expr, Plan};
use rock_core::decimal::{Decimal, DecimalType};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, RowError, Schema, Value};
use rock_engine::{CountEngine, Error, JoinCountEngine, Limits};
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 32,
        bytes: 1_000_000,
        work: 10_000_000,
    }
}
fn decimal(ty: DecimalType, n: i128) -> Value {
    Value::Decimal(Decimal::new(ty, n).unwrap())
}
#[test]
fn direct_count_groups_decimal_values_and_counts_nulls() {
    let ty = DecimalType::new(3, -2).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let plan = Plan::count(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let x = Row::new(&schema, vec![decimal(ty, -2), decimal(ty, 1)]).unwrap();
    let null = Row::new(&schema, vec![decimal(ty, -2), Value::Null]).unwrap();
    let out = |n| Row::new(plan.schema(), vec![decimal(ty, -2), Value::BigInt(n)]).unwrap();
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(x.clone(), 2), (null, 1)])
            .unwrap(),
        &[(out(2), 1)]
    );
    let other = DecimalType::new(3, -1).unwrap();
    let mut wrong_fields = schema.fields().to_vec();
    wrong_fields[0].data_type = LogicalType::Decimal(other);
    let wrong_schema = Schema::new(wrong_fields).unwrap();
    let wrong = Row::new(&wrong_schema, vec![decimal(other, -2), Value::Null]).unwrap();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(wrong, 1)]),
        Err(Error::InvalidRow(RowError::WrongType(FieldId(1))))
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(x, -2)]).unwrap(),
        &[(out(2), -1), (out(0), 1)]
    );
}
#[test]
fn joined_count_groups_decimal_payload_without_decimal_join_keys() {
    let ty = DecimalType::new(3, 5).unwrap();
    let l = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "g".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let r = Schema::new(vec![Field {
        id: FieldId(3),
        name: "k".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::count(join, vec![FieldId(2)], None, FieldId(4), "n".into()).unwrap();
    let left = Row::new(&l, vec![Value::BigInt(7), decimal(ty, -123)]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let out = |n| Row::new(plan.schema(), vec![decimal(ty, -123), Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), 2)],
            &vec![(right.clone(), 3)]
        )
        .unwrap(),
        &[(out(6), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(left, -1)], &vec![(right, -1)])
            .unwrap(),
        &[(out(6), -1), (out(2), 1)]
    );
}
