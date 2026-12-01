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
