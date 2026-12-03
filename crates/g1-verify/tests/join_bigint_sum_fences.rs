use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
#[test]
fn sql_joined_bigint_sum_remains_column_only_and_distinct_source() {
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let limits = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let plan = bind_join("SELECT SUM(b.v) FROM l a JOIN r b ON a.k = b.k", &rel).unwrap();
    assert!(JoinCountEngine::new(&plan, limits).is_ok());
    for sql in [
        "SELECT SUM(b.v) FROM l a JOIN l b ON a.k = b.k",
        "SELECT SUM(b.v + 1) FROM l a JOIN r b ON a.k = b.k",
        "SELECT SUM(b.v) FROM l a JOIN r b ON a.k = b.k WHERE a.k > 0",
        "SELECT SUM(b.v) FROM l a JOIN r b ON (a.k > 0) = (b.k > 0)",
    ] {
        match bind_join(sql, &rel) {
            Err(_) => (),
            Ok(plan) => assert!(
                matches!(
                    JoinCountEngine::new(&plan, limits),
                    Err(Error::UnsupportedPlan)
                ),
                "{sql}"
            ),
        }
    }
}
