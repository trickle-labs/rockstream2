use rock_algebra::PlanError;
use rock_core::decimal::{Decimal, DecimalType};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Limits};
use rock_sql::{BindError, bind};

#[test]
fn decimal_projection_preserves_identity_and_rejects_unqualified_operations() {
    let ty = DecimalType::new(3, 5).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "amount".into(),
        data_type: LogicalType::Decimal(ty),
        nullable: true,
    }])
    .unwrap();
    let source = RelationId(1);
    let plan = bind(
        "SELECT amount FROM orders",
        "orders",
        source,
        schema.clone(),
    )
    .unwrap();
    assert_eq!(
        plan.schema().fields()[0].data_type,
        LogicalType::Decimal(ty)
    );
    let limits = Limits {
        input_rows: 8,
        state_rows: 8,
        output_rows: 8,
        bytes: 100_000,
        work: 100_000,
    };
    let mut engine = Engine::new(&plan, limits).unwrap();
    let decimal = Value::Decimal(Decimal::new(ty, -123).unwrap());
    let row = Row::new(&schema, vec![decimal.clone()]).unwrap();
    let null = Row::new(&schema, vec![Value::Null]).unwrap();
    let expected = vec![
        (Row::new(plan.schema(), vec![Value::Null]).unwrap(), 1),
        (Row::new(plan.schema(), vec![decimal]).unwrap(), 2),
    ];
    assert_eq!(
        engine
            .apply(Epoch(0), source, &vec![(row.clone(), 2), (null, 1)])
            .unwrap(),
        &expected
    );
    assert_eq!(
        engine.apply(Epoch(1), source, &vec![(row, -1)]).unwrap(),
        &vec![(expected[1].0.clone(), -1)]
    );
    assert_eq!(
        bind(
            "SELECT amount FROM orders WHERE amount = amount",
            "orders",
            source,
            schema.clone()
        ),
        Err(BindError::InvalidPlan(
            PlanError::UnsupportedDecimalOperation
        ))
    );
    assert_eq!(
        bind(
            "SELECT amount + amount FROM orders",
            "orders",
            source,
            schema.clone()
        ),
        Err(BindError::InvalidPlan(PlanError::WrongExpressionType))
    );
    assert!(
        bind(
            "SELECT amount FROM orders WHERE amount > amount",
            "orders",
            source,
            schema
        )
        .is_ok()
    );
}
