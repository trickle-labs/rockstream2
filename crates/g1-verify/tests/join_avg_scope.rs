//! Joined DECIMAL AVG has a dedicated typed runtime; other paths remain fenced.
use rock_algebra::Plan;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::{AvgEngine, Engine, Error, JoinAvgEngine, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

#[test]
fn joined_decimal_avg_uses_dedicated_runtime_and_remains_sql_fenced() {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    };
    let ty = DecimalType::new(8, 2).unwrap();
    let left = Schema::new(vec![field(1, "k", LogicalType::BigInt)]).unwrap();
    let right = Schema::new(vec![
        field(2, "k", LogicalType::BigInt),
        field(3, "v", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let plan = Plan::avg_decimal(join, vec![], FieldId(3), FieldId(4), "avg".into()).unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    assert!(JoinAvgEngine::new(&plan, limits).is_ok());
    assert!(matches!(
        AvgEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        JoinCountEngine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        Engine::new(&plan, limits),
        Err(Error::UnsupportedPlan)
    ));
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &right,
        },
    ];
    assert!(bind_join("SELECT AVG(r.v) FROM l JOIN r ON l.k = r.k", &rel).is_err());
}
