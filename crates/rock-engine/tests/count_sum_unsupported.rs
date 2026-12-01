use rock_algebra::Plan;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::{CountEngine, Engine, Error, JoinCountEngine, Limits, SumEngine};

#[test]
fn paired_reference_plan_is_not_an_incremental_engine() {
    let schema = |id, ty| {
        Schema::new(vec![Field {
            id: FieldId(id),
            name: "v".into(),
            data_type: ty,
            nullable: false,
        }])
        .unwrap()
    };
    let left = Plan::source(RelationId(1), schema(1, LogicalType::BigInt));
    let right = Plan::source(
        RelationId(2),
        Schema::new(vec![
            Field {
                id: FieldId(2),
                name: "id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(3),
                name: "v".into(),
                data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
                nullable: false,
            },
        ])
        .unwrap(),
    );
    let join = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(2))]).unwrap();
    let p = Plan::count_sum_decimal(
        join,
        vec![],
        FieldId(3),
        FieldId(4),
        "count".into(),
        FieldId(5),
        "sum".into(),
    )
    .unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 8,
        output_rows: 8,
        bytes: 1_000_000,
        work: 1_000_000,
    };
    assert!(matches!(
        Engine::new(&p, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        CountEngine::new(&p, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        SumEngine::new(&p, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        JoinCountEngine::new(&p, limits),
        Err(Error::UnsupportedPlan)
    ));
}
