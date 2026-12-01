use rock_algebra::{Expr, Plan};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Engine, Error, Limits};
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

#[test]
fn excluded_numeric_source_row_still_charges_comparison_work() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let filter = Plan::filter(
        Plan::source(RelationId(1), schema.clone()),
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let plan = Plan::count(filter, vec![], None, FieldId(2), "n".into()).unwrap();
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
        work: 10_000_000,
    };
    let mut engine = CountEngine::new(&plan, limits).unwrap();
    let initial = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), initial);
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    let mut generous = limits;
    generous.work = usize::MAX / 4;
    let mut engine = CountEngine::new(&plan, generous).unwrap();
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row, -1)])
            .unwrap()
            .is_empty()
    );
}
