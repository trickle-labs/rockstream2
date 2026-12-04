use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_sql::{BindError, Relation, bind_join};
#[test]
fn preserves_error_order_and_unsupported_modifiers() {
    for value_type in [
        LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        LogicalType::SmallInt,
        LogicalType::Integer,
        LogicalType::BigInt,
    ] {
        let s = Schema::new(vec![
            Field {
                id: FieldId(10),
                name: "k".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(11),
                name: "v".into(),
                data_type: value_type,
                nullable: true,
            },
        ])
        .unwrap();
        let r = [
            Relation {
                name: "r",
                id: RelationId(1),
                schema: &s,
            },
            Relation {
                name: "s",
                id: RelationId(2),
                schema: &s,
            },
            Relation {
                name: "z",
                id: RelationId(3),
                schema: &s,
            },
        ];
        let prefix = " FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k";
        for select in [
            "SELECT missing, AVG(t.v)",
            "SELECT AVG(t.v), missing",
            "SELECT AVG(t.missing)",
        ] {
            assert_eq!(
                bind_join(&format!("{select}{prefix}"), &r[..2]).unwrap_err(),
                BindError::UnknownField("missing".into())
            );
        }
        for select in ["SELECT AVG(DISTINCT t.v)", "SELECT AVG(t.v + 1)"] {
            assert_eq!(
                bind_join(&format!("{select}{prefix}"), &r[..2]).unwrap_err(),
                BindError::Unsupported
            );
        }
        let filtered = format!("SELECT AVG(t.v){prefix} WHERE u.k>0");
        assert!(bind_join(&filtered, &r[..2]).is_ok());
        assert_eq!(
            bind_join(&filtered, &r).unwrap_err(),
            BindError::Unsupported
        );
    }
}
