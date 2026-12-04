use rock_algebra::Node;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::{BindError, Relation, bind, bind_join};
fn f(id: u64, name: &str, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    }
}
#[test]
fn binding_widths_legacy_errors_and_union_fence() {
    let l = Schema::new(vec![f(1, "k", LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "s", LogicalType::SmallInt),
        f(3, "i", LogicalType::Integer),
        f(4, "v", LogicalType::BigInt),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*), AVG(r.s), AVG(r.i), AVG(r.v) FROM l JOIN r ON l.k=r.k",
        &rel,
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
            LogicalType::Numeric,
            LogicalType::Numeric,
            LogicalType::Numeric
        ]
    );
    let scalar = bind("SELECT AVG(v) FROM r", "r", RelationId(2), r.clone()).unwrap();
    assert!(
        matches!(scalar.node(),Node::Project{input,..} if matches!(input.node(),Node::AvgBigInt{..}))
    );
    for (sql, err) in [
        (
            "SELECT COUNT(r.missing), AVG(r.i) FROM l JOIN r ON l.k=r.k",
            BindError::UnknownField("missing".into()),
        ),
        (
            "SELECT AVG(r.i), COUNT(r.missing) FROM l JOIN r ON l.k=r.k",
            BindError::UnknownField("missing".into()),
        ),
        (
            "SELECT COUNT(*), AVG(DISTINCT r.i) FROM l JOIN r ON l.k=r.k",
            BindError::Unsupported,
        ),
        (
            "SELECT COUNT(*), AVG(r.v+1) FROM l JOIN r ON l.k=r.k",
            BindError::Unsupported,
        ),
        (
            "SELECT COUNT(*), AVG(u.i+1) FROM (SELECT k,i FROM r UNION ALL SELECT k,i FROM r) u JOIN l ON u.k=l.k",
            BindError::Unsupported,
        ),
    ] {
        assert_eq!(bind_join(sql, &rel).unwrap_err(), err, "{sql}");
    }
}
