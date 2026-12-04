use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::bind;
#[test]
fn narrow_sum_and_avg_bind_with_distinct_result_types() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        }])
        .unwrap();
        let sum = bind("SELECT SUM(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        assert_eq!(sum.schema().fields()[0].data_type, LogicalType::BigInt);
        let avg = bind("SELECT AVG(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        assert_eq!(avg.schema().fields()[0].data_type, LogicalType::Numeric);
    }
}

#[test]
fn narrow_computed_aggregates_stay_unsupported_and_join_avg_is_numeric() {
    use rock_sql::{Relation, bind_join};
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        }])
        .unwrap();
        for sql in ["SELECT SUM(v + 1) FROM t", "SELECT AVG(v + 1) FROM t"] {
            assert!(bind(sql, "t", RelationId(1), s.clone()).is_err(), "{sql}");
        }
        let relations = [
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
        let sum = bind_join("SELECT SUM(a.v) FROM l a JOIN r b ON a.v = b.v", &relations).unwrap();
        assert_eq!(sum.schema().fields()[0].data_type, LogicalType::BigInt);
        let avg = bind_join("SELECT AVG(a.v) FROM l a JOIN r b ON a.v = b.v", &relations).unwrap();
        assert_eq!(avg.schema().fields()[0].data_type, LogicalType::Numeric);
        assert!(
            bind_join(
                "SELECT AVG(a.v+1) FROM l a JOIN r b ON a.v = b.v",
                &relations
            )
            .is_err()
        );
    }
}
