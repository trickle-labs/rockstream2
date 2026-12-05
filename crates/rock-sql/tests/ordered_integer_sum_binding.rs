use rock_algebra::Node;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_sql::{BindError, Relation, bind, bind_join};
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
#[test]
fn integer_pair_uses_ordered_slots_and_decimal_pair_keeps_legacy_path() {
    let left = Schema::new(vec![field(1, "k", LogicalType::BigInt)]).unwrap();
    let right = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "i", LogicalType::Integer),
        field(
            3,
            "d",
            LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        ),
    ])
    .unwrap();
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
    let integer = bind_join("SELECT COUNT(*), SUM(r.i) FROM l JOIN r ON l.k=r.k", &rel).unwrap();
    let Node::Project { input, .. } = integer.node() else {
        panic!("projection")
    };
    assert!(matches!(input.node(), Node::OrderedAggregates { .. }));
    assert_eq!(integer.schema().fields()[1].data_type, LogicalType::BigInt);
    let decimal = bind_join("SELECT COUNT(*), SUM(r.d) FROM l JOIN r ON l.k=r.k", &rel).unwrap();
    let Node::Project { input, .. } = decimal.node() else {
        panic!("projection")
    };
    assert!(matches!(input.node(), Node::CountSumDecimal { .. }));
    let grouped = bind_join(
        "SELECT l.k, COUNT(*), SUM(r.d) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        &rel,
    )
    .unwrap();
    assert!(
        matches!(grouped.node(), Node::Project { input, .. } if matches!(input.node(), Node::CountSumDecimal { .. }))
    );
    assert!(matches!(
        bind_join(
            "SELECT COUNT(*), SUM(r.d) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            &rel
        ),
        Err(BindError::Unsupported)
    ));
    assert!(
        bind_join(
            "SELECT COUNT(*), SUM(r.i) FROM l JOIN r ON l.k=r.k WHERE r.k>0",
            &rel
        )
        .is_ok()
    );
    assert!(bind_join("SELECT COUNT(*), SUM(r.i+1) FROM l JOIN r ON l.k=r.k", &rel).is_err());
}
#[test]
fn direct_integer_slots_keep_output_types_and_reject_noncolumns() {
    let schema = Schema::new(vec![
        field(1, "s", LogicalType::SmallInt),
        field(2, "i", LogicalType::Integer),
        field(3, "v", LogicalType::BigInt),
    ])
    .unwrap();
    let p = bind(
        "SELECT COUNT(*), SUM(s), SUM(i), SUM(v) FROM t",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.data_type)
            .collect::<Vec<_>>(),
        vec![
            LogicalType::BigInt,
            LogicalType::BigInt,
            LogicalType::BigInt,
            LogicalType::Numeric
        ]
    );
    assert!(
        bind(
            "SELECT COUNT(*), SUM(i+1) FROM t",
            "t",
            RelationId(1),
            schema
        )
        .is_err()
    );
}

#[test]
fn missing_aggregate_arguments_follow_select_order() {
    use rock_sql::BindError;
    let left = Schema::new(vec![field(1, "k", LogicalType::BigInt)]).unwrap();
    let right = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "i", LogicalType::Integer),
        field(
            3,
            "d",
            LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        ),
    ])
    .unwrap();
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
    for (q, expected) in [
        (
            "SELECT COUNT(r.first_missing), SUM(r.second_missing) FROM l JOIN r ON l.k=r.k",
            "first_missing",
        ),
        (
            "SELECT SUM(r.second_missing), COUNT(r.first_missing) FROM l JOIN r ON l.k=r.k",
            "second_missing",
        ),
        (
            "SELECT COUNT(*), SUM(r.second_missing) FROM l JOIN r ON l.k=r.k",
            "second_missing",
        ),
        (
            "SELECT r.first_missing, COUNT(*), SUM(r.second_missing) FROM l JOIN r ON l.k=r.k",
            "first_missing",
        ),
    ] {
        assert_eq!(
            bind_join(q, &rel),
            Err(BindError::UnknownField(expected.into())),
            "{q}"
        );
    }
    let overlong = "a".repeat(64);
    let sql =
        format!("SELECT COUNT(r.first_missing), \"{overlong}\"(r.k) FROM l JOIN r ON l.k=r.k");
    assert_eq!(
        bind_join(&sql, &rel),
        Err(BindError::UnknownField("first_missing".into()))
    );
    let sql =
        format!("SELECT \"{overlong}\"(r.k), COUNT(r.first_missing) FROM l JOIN r ON l.k=r.k");
    assert_eq!(bind_join(&sql, &rel), Err(BindError::Unsupported));
    assert_eq!(
        bind_join(
            "SELECT COUNT(DISTINCT r.i), SUM(r.second_missing) FROM l JOIN r ON l.k=r.k",
            &rel
        ),
        Err(BindError::Unsupported)
    );
}
