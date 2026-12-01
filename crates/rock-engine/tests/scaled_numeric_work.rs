use rock_algebra::{Expr, Plan, PlanError, Projection};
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
fn collapsed_count_accepts_cross_scale_source_values_but_rejects_numeric_group_keys() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
    ])
    .unwrap();
    let source = || Plan::source(RelationId(1), schema.clone());
    assert_eq!(
        Plan::count(source(), vec![FieldId(2)], None, FieldId(3), "count".into()),
        Err(PlanError::WrongExpressionType)
    );
    let count = Plan::count(
        source(),
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let plan = Plan::project(
        count,
        vec![Projection {
            id: FieldId(4),
            name: "count".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let row = |g, coefficient, scale| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
                ),
            ],
        )
        .unwrap()
    };
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 1_000_000,
        work: usize::MAX / 4,
    };
    let mut bounded = limits;
    bounded.work = 10_000_000;
    let mut limited = CountEngine::new(&plan, bounded).unwrap();
    assert_eq!(
        limited.apply(Epoch(0), RelationId(1), &vec![(row(1, 1, 0), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(limited.epoch(), Epoch(0));
    assert!(
        limited
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    let mut no_state = limits;
    no_state.state_rows = 0;
    let mut limited = CountEngine::new(&plan, no_state).unwrap();
    assert_eq!(
        limited.apply(Epoch(0), RelationId(1), &vec![(row(1, 1, 0), 1)]),
        Err(Error::StateLimit)
    );
    assert!(
        limited
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        limited.apply(Epoch(1), RelationId(1), &vec![(row(1, 1, 0), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let mut engine = CountEngine::new(&plan, limits).unwrap();
    let out = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(row(1, 1, 0), 1), (row(2, 10, 1), 1)]
            )
            .unwrap(),
        &[(out.clone(), 2)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row(1, 100, 2), -1)])
            .unwrap(),
        &[(out.clone(), -1)]
    );
    assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(row(2, 1, 0), -1)])
            .unwrap(),
        &[(out, -1)]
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
