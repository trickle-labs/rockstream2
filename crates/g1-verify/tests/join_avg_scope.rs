//! Joined DECIMAL AVG has a dedicated typed runtime; other paths remain fenced.
use rock_algebra::Plan;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::{AvgEngine, Engine, Error, JoinAvgEngine, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

#[test]
fn joined_decimal_avg_uses_dedicated_runtime_and_sql_binder() {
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
    let sql = bind_join("SELECT AVG(r.v) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    assert!(JoinAvgEngine::new(&sql, limits).is_ok());
    let paired = bind_join("SELECT AVG(r.v), COUNT(*) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    let mut paired_engine = JoinAvgEngine::new(&paired, limits).unwrap();
    let lrow = rock_core::Row::new(&left, vec![rock_core::Value::BigInt(1)]).unwrap();
    let rrow = rock_core::Row::new(
        &right,
        vec![
            rock_core::Value::BigInt(1),
            rock_core::Value::Decimal(rock_core::decimal::Decimal::new(ty, 250).unwrap()),
        ],
    )
    .unwrap();
    let changes = paired_engine
        .apply(
            rock_core::Epoch(0),
            &vec![(lrow.clone(), 1)],
            &vec![(rrow.clone(), 2)],
        )
        .unwrap();
    assert!(changes.iter().any(|(r, w)| w == 1 && matches!(r.values(), [rock_core::Value::Numeric(v),rock_core::Value::BigInt(2)] if v.to_string() == "2.5000000000000000")));
    let integer = bind_join("SELECT AVG(l.k) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    let mut integer_engine = JoinAvgEngine::new(&integer, limits).unwrap();
    let initial = integer_engine.output().iter().collect::<Vec<_>>();
    assert!(
        matches!(initial.as_slice(), [(r, 1)] if matches!(r.values(), [rock_core::Value::Null]))
    );
    let changes = integer_engine
        .apply(rock_core::Epoch(0), &vec![(lrow, 1)], &vec![(rrow, 2)])
        .unwrap();
    assert_eq!(changes.len(), 2);
    assert!(
        changes
            .iter()
            .any(|(r, w)| w == -1 && matches!(r.values(), [rock_core::Value::Null]))
    );
    assert!(changes.iter().any(|(r, w)| w == 1 && matches!(r.values(), [rock_core::Value::Numeric(v)] if v.to_string() == "1.00000000000000000000" && v.scale() == 20)));
    for unsupported in [
        "SELECT AVG(r.v) FROM l JOIN r ON l.k + 1 = r.k",
        "SELECT AVG(r.v) FROM l JOIN r ON l.k = r.k WHERE l.k > 0",
        "SELECT AVG(DISTINCT r.v) FROM l JOIN r ON l.k = r.k",
        "SELECT AVG(a.k) FROM l a JOIN l b ON a.k = b.k",
        "SELECT AVG(a.v) FROM r a JOIN r b ON a.k = b.k",
        "SELECT AVG(r.v + 1) FROM l JOIN r ON l.k = r.k",
    ] {
        assert!(bind_join(unsupported, &rel).is_err(), "{unsupported}");
    }
}
