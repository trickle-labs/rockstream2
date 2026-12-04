use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_sql::{Relation, bind_join};
#[test]
fn binding_order_and_unsupported_shapes() {
    let f = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    };
    let s = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
        f(
            3,
            "amount",
            LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        ),
        f(4, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "other", LogicalType::BigInt),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "s",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let q = "SELECT u.k, COUNT(u.x+1), SUM(u.amount) FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k GROUP BY u.k";
    let cases = [
        ("valid", q.to_owned()),
        ("legacy-pair", q.replace("COUNT(u.x+1)", "COUNT(*)")),
        (
            "missing-group",
            q.replace("GROUP BY u.k", "GROUP BY u.missing"),
        ),
        (
            "missing-arg",
            q.replace("COUNT(u.x+1)", "COUNT(u.missing+1)"),
        ),
        (
            "missing-after",
            q.replace("SUM(u.amount)", "SUM(u.amount), u.missing"),
        ),
        (
            "distinct",
            q.replace("COUNT(u.x+1)", "COUNT(DISTINCT u.x+1)"),
        ),
        ("unknown-alias", q.replace("COUNT(u.x+1)", "COUNT(z.x+1)")),
        ("bad-key", q.replace("u.k=t.k", "u.k+1=t.k")),
        (
            "duplicate-alias",
            q.replace("JOIN r t ON u.k=t.k", "JOIN r u ON u.k=u.k"),
        ),
        ("other-set", q.replace("UNION ALL", "UNION")),
    ];
    let expected = [
        "Ok",
        "InvalidPlan(WrongExpressionType)",
        "UnknownField(\"missing\")",
        "UnknownField(\"missing\")",
        "UnknownField(\"missing\")",
        "Unsupported",
        "UnknownRelation",
        "Unsupported",
        "Unsupported",
        "Unsupported",
    ];
    for ((name, sql), expected) in cases.into_iter().zip(expected) {
        let actual = match bind_join(&sql, &rel) {
            Ok(_) => "Ok".to_owned(),
            Err(error) => format!("{error:?}"),
        };
        assert_eq!(actual, expected, "{name}");
    }
}
