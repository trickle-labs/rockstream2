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
