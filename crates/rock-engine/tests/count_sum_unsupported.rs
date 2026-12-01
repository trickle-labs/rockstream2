use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::{
    AvgEngine, CountEngine, Engine, Error, JoinCountEngine, JoinCountSumEngine, JoinEngine, Limits,
    SumEngine,
};

#[test]
fn only_paired_join_engine_admits_the_direct_plan() {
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
    let projected = Plan::project(
        p.clone(),
        vec![Projection {
            id: FieldId(6),
            name: "count".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    assert!(JoinCountSumEngine::new(&p, limits).is_ok());
    assert!(matches!(
        JoinCountSumEngine::new(&projected, limits),
        Err(Error::UnsupportedPlan)
    ));
    for plan in [&p, &projected] {
        assert!(matches!(
            Engine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            CountEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            SumEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            AvgEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            JoinEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            JoinCountEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
    }
}
