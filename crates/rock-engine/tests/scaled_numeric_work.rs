use rock_algebra::Plan;
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Engine, Error, Limits};
#[test]
fn numeric_comparison_work_exhaustion_is_atomic() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let plan = Plan::source(RelationId(1), schema.clone());
    let row = Row::new(
        &schema,
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(1), 1).unwrap(),
        )],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 1_000_000,
        work: 20_000,
    };
    let mut engine = Engine::new(&plan, limits).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row, 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}
