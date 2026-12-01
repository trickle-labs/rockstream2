use rock_algebra::Plan;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_engine::{Engine, Error, Limits};

#[test]
fn reference_sum_is_not_admitted_by_incremental_engine() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let plan = Plan::sum_bigint(
        Plan::source(RelationId(1), schema),
        vec![],
        FieldId(1),
        FieldId(2),
        "sum".into(),
    )
    .unwrap();
    let limits = Limits {
        input_rows: 100,
        state_rows: 100,
        output_rows: 100,
        bytes: 1_000_000,
        work: 1_000_000,
    };
    assert!(matches!(
        Engine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn decimal_reference_sum_is_rejected_by_incremental_engines() {
    use rock_core::decimal::DecimalType;
    use rock_engine::{CountEngine, JoinCountEngine, SumEngine};
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(DecimalType::new(4, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    let plan = Plan::sum_decimal(
        Plan::source(RelationId(1), schema),
        vec![],
        FieldId(1),
        FieldId(2),
        "s".into(),
    )
    .unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 1_000_000,
        work: 10_000_000,
    };
    assert!(matches!(
        Engine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        CountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        JoinCountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        SumEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn bigint_avg_is_rejected_by_incremental_engines() {
    use rock_engine::{CountEngine, JoinCountEngine, SumEngine};
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let plan = Plan::avg_bigint(
        Plan::source(RelationId(1), schema),
        vec![],
        FieldId(1),
        FieldId(2),
        "avg".into(),
    )
    .unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 1_000_000,
        work: 10_000_000,
    };
    assert!(matches!(
        Engine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        CountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        JoinCountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        SumEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
}
