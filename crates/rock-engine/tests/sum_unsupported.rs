use rock_algebra::Plan;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_engine::{Engine, Error, Limits};

#[test]
fn join_sum_reference_is_not_admitted_by_incremental_sum_engine() {
    use rock_engine::SumEngine;
    let schema = |key, value, ty| {
        Schema::new(vec![
            Field {
                id: FieldId(key),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(value),
                name: "v".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap()
    };
    let limits = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 1_000_000,
        work: 1_000_000,
    };
    for ty in [
        LogicalType::BigInt,
        LogicalType::Decimal(rock_core::decimal::DecimalType::new(8, 2).unwrap()),
    ] {
        let join = Plan::inner_join(
            Plan::source(RelationId(1), schema(1, 2, LogicalType::BigInt)),
            Plan::source(RelationId(2), schema(3, 4, ty)),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap();
        let plan = if ty == LogicalType::BigInt {
            Plan::sum_bigint(join, vec![], FieldId(4), FieldId(5), "s".into())
        } else {
            Plan::sum_decimal(join, vec![], FieldId(4), FieldId(5), "s".into())
        }
        .unwrap();
        assert!(matches!(
            SumEngine::new(&plan, limits),
            Err(Error::UnsupportedPlan)
        ));
    }
}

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
fn decimal_reference_sum_is_admitted_only_by_sum_engine() {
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
    assert!(SumEngine::new(&plan, limits).is_ok());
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

#[test]
fn key_dropping_avg_projection_is_not_a_count_or_sum_plan() {
    use rock_algebra::{Expr, Projection};
    use rock_engine::{CountEngine, SumEngine};
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let aggregate = Plan::avg_bigint(
        Plan::source(RelationId(1), schema),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let plan = Plan::project(
        aggregate,
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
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
        CountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        SumEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn decimal_avg_runtime_rejects_other_engines_and_projection() {
    use rock_algebra::{Expr, Projection};
    use rock_core::decimal::DecimalType;
    use rock_engine::{AvgEngine, CountEngine, JoinCountEngine, JoinEngine, SumEngine};
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(DecimalType::new(4, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    let aggregate = Plan::avg_decimal(
        Plan::source(RelationId(1), schema),
        vec![],
        FieldId(1),
        FieldId(2),
        "avg".into(),
    )
    .unwrap();
    let projected = Plan::project(
        aggregate.clone(),
        vec![Projection {
            id: FieldId(3),
            name: "avg".into(),
            expr: Expr::Column(FieldId(2)),
        }],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 1_000_000,
        work: 10_000_000,
    };
    assert!(AvgEngine::new(&aggregate, limits).is_ok());
    assert!(matches!(
        AvgEngine::new(&projected, limits),
        Err(Error::UnsupportedPlan)
    ));
    for plan in [aggregate, projected] {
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
            JoinEngine::new(&plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            SumEngine::new(&plan, limits),
            Err(Error::UnsupportedPlan)
        ));
    }
}
