use rock_algebra::Node;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::{Relation, bind_join};

fn schema(nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(10),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(11),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
#[test]
fn left_union_alias_joins_without_intermediate_projection() {
    let (a, b) = (schema(false), schema(true));
    let relations = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &a,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &b,
        },
    ];
    let sql = "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k";
    let plan = bind_join(sql, &relations).unwrap();
    let Node::Project { input, .. } = plan.node() else {
        panic!("aggregate output")
    };
    let Node::Count { input, .. } = input.node() else {
        panic!("count")
    };
    let Node::InnerJoin { left, right, keys } = input.node() else {
        panic!("join")
    };
    assert!(matches!(left.node(), Node::UnionAll { .. }));
    assert!(left.schema().fields()[1].nullable);
    assert!(matches!(right.node(), Node::Project { .. }));
    assert!(
        left.schema()
            .fields()
            .iter()
            .all(|l| right.schema().fields().iter().all(|r| l.id != r.id))
    );
    assert_eq!(keys.len(), 1);
}

#[test]
fn aliases_ambiguity_and_unsupported_shapes_are_checked() {
    use rock_sql::BindError;
    let (a, b) = (schema(false), schema(true));
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &a,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &b,
        },
    ];
    let cases = [
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) JOIN r t ON u.k = t.k",
        "SELECT COUNT(u.v) FROM LATERAL (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION SELECT k, v FROM s) u JOIN r t ON u.k = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s UNION ALL SELECT k, v FROM r) u JOIN r t ON u.k = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u(x,y) JOIN r t ON u.x = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r u ON u.k = u.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k + 1 = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k + 1 AS k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k + 1 AS k, v FROM s) u JOIN r t ON u.k = t.k",
        "SELECT SUM(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k",
        "SELECT COUNT(u.v) FROM r t JOIN (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u ON u.k = t.k",
        "SELECT COUNT(u.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k JOIN s x ON t.k = x.k",
    ];
    for sql in cases {
        assert!(
            matches!(
                bind_join(sql, &rel),
                Err(BindError::Unsupported) | Err(BindError::InvalidSql)
            ),
            "{sql}"
        );
    }
    let projected =
        "SELECT u.k FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k";
    assert!(bind_join(projected, &rel).is_ok());
    for sql in [
        "SELECT u.k+1 FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k WHERE u.k>0",
        "SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k GROUP BY u.k",
        "SELECT u.k FROM (SELECT k,v FROM r WHERE k>0 UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT u.k FROM (SELECT k,v+1 AS v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k+1=t.k",
        "SELECT k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s UNION ALL SELECT k,v FROM r) u JOIN r t ON u.k=t.k",
    ] {
        assert!(bind_join(sql, &rel).is_err(), "unexpected admission {sql}");
    }
    let ambiguous = "SELECT COUNT(k) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k";
    assert_eq!(
        bind_join(ambiguous, &rel).unwrap_err(),
        BindError::AmbiguousField("k".into())
    );
    let duplicate = "SELECT COUNT(u.k) FROM (SELECT k AS k, v AS k FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k";
    assert_eq!(
        bind_join(duplicate, &rel).unwrap_err(),
        BindError::AmbiguousField("k".into())
    );
    let unknown = "SELECT COUNT(z.v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) u JOIN r t ON u.k = t.k";
    assert_eq!(
        bind_join(unknown, &rel).unwrap_err(),
        BindError::UnknownRelation
    );
    let quoted = "SELECT COUNT(\"U\".v) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM s) AS \"U\" JOIN r AS t ON \"U\".k = t.k";
    assert!(bind_join(quoted, &rel).is_ok());
    let join = |key: &str| {
        let sql = format!(
            "SELECT COUNT(u.current_schema) FROM (SELECT k AS current_schema FROM r UNION ALL SELECT k FROM s) u JOIN r t ON ({key}) = t.k"
        );
        bind_join(&sql, &rel)
    };
    assert_eq!(join("Current_Schema"), Err(BindError::Unsupported));
    assert!(join("\"current_schema\"").is_ok());
    assert!(join("u.current_schema").is_ok());
}

#[test]
fn three_occurrence_schema_backing_is_bounded_before_binding() {
    use rock_sql::BindError;
    let oversized = Schema::new(vec![
        Field {
            id: FieldId(10),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(11),
            name: "x".repeat(65_536),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let r = [Relation {
        name: "r",
        id: RelationId(1),
        schema: &oversized,
    }];
    let sql =
        "SELECT COUNT(*) FROM (SELECT k FROM r UNION ALL SELECT k FROM r) u JOIN r t ON u.k = t.k";
    assert_eq!(bind_join(sql, &r).unwrap_err(), BindError::ResourceLimit);
    let ordinary = schema(false);
    let with_unused_oversized = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &ordinary,
        },
        Relation {
            name: "unused",
            id: RelationId(2),
            schema: &oversized,
        },
    ];
    assert_eq!(
        bind_join(sql, &with_unused_oversized).unwrap_err(),
        BindError::ResourceLimit
    );
    let near_limit = Schema::new(vec![
        Field {
            id: FieldId(10),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(11),
            name: "x".repeat(64_000),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    assert!(near_limit.allocated_bytes().unwrap() <= 65_536);
    let repeated = [Relation {
        name: "r",
        id: RelationId(1),
        schema: &near_limit,
    }];
    assert!(bind_join(sql, &repeated).is_ok());
}

#[test]
fn numeric_physical_source_is_not_hidden_by_projection() {
    use rock_sql::BindError;
    let numeric = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let rel = [Relation {
        name: "r",
        id: RelationId(1),
        schema: &numeric,
    }];
    let sql =
        "SELECT COUNT(*) FROM (SELECT k FROM r UNION ALL SELECT k FROM r) u JOIN r t ON u.k = t.k";
    assert_eq!(bind_join(sql, &rel).unwrap_err(), BindError::Unsupported);
}

#[test]
fn union_decimal_sum_preserves_unsupported_shapes() {
    use rock_core::decimal::DecimalType;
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
            data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
            nullable: true,
        },
    ])
    .unwrap();
    let rel = [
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
    let supported = "SELECT SUM(t.v) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k";
    assert!(bind_join(supported, &rel[..2]).is_ok());
    assert!(bind_join("SELECT SUM(t.v) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN z t ON u.k=t.k", &rel).is_err());
    for sql in [
        "SELECT SUM(t.v) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k+1=t.k",
        "SELECT SUM(t.v) FROM (SELECT k,v FROM r WHERE k>0 UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT SUM(t.v) FROM (SELECT v,k FROM r UNION ALL SELECT v,k FROM s) u JOIN r t ON u.k=t.k",
        "SELECT SUM(t.v) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k WHERE u.k>0",
        "SELECT SUM(t.v), COUNT(*) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT AVG(t.v + 1) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k",
        "SELECT SUM(t.v) FROM r a JOIN r t ON a.k=t.k",
    ] {
        assert!(
            bind_join(sql, &rel[..2]).is_err(),
            "unexpected admission: {sql}"
        );
    }
}
