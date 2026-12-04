use rock_algebra::{AggregateSlot, Node};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_sql::{BindError, Relation, bind_join};
fn f(id: u64, name: &str, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    }
}
#[test]
fn singleton_integer_uses_ordered_join_without_changing_legacy_paths() {
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "flag", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "s", LogicalType::SmallInt),
        f(3, "i", LogicalType::Integer),
        f(4, "v", LogicalType::BigInt),
        f(
            5,
            "d",
            LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        ),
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
    for name in ["s", "i", "v"] {
        for tail in ["", " WHERE l.flag+1>0"] {
            let sql = format!("SELECT AVG(r.{name}) FROM l JOIN r ON l.k=r.k{tail}");
            let p = bind_join(&sql, &rel).unwrap();
            assert_eq!(p.schema().fields()[0].data_type, LogicalType::Numeric);
            let Node::Project { input, .. } = p.node() else {
                panic!()
            };
            assert!(
                matches!(input.node(),Node::OrderedAggregates{slots,..}if matches!(slots.as_slice(),[AggregateSlot::AvgInteger{..}]))
            );
        }
    }
    let decimal = bind_join("SELECT AVG(r.d) FROM l JOIN r ON l.k=r.k", &rel).unwrap();
    assert!(
        matches!(decimal.node(),Node::Project{input,..}if matches!(input.node(),Node::AvgDecimal{..}))
    );
    assert_eq!(
        bind_join(
            "SELECT AVG(r.d) FROM l JOIN r ON l.k=r.k WHERE l.flag+1>0",
            &rel
        )
        .unwrap_err(),
        BindError::Unsupported
    );
    let union = bind_join(
        "SELECT AVG(u.v) FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM r) u JOIN l ON u.k=l.k",
        &rel,
    )
    .unwrap();
    assert!(
        matches!(union.node(),Node::Project{input,..}if matches!(input.node(),Node::OrderedAggregates{slots,..}if matches!(slots.as_slice(),[AggregateSlot::AvgInteger{..}])))
    );
    let count = bind_join("SELECT COUNT(*) FROM l JOIN r ON l.k=r.k", &rel).unwrap();
    assert!(
        matches!(count.node(),Node::Project{input,..}if matches!(input.node(),Node::Count{..}))
    );
    for (sql, err) in [
        (
            "SELECT AVG(r.missing) FROM l JOIN r ON l.k=r.k",
            BindError::UnknownField("missing".into()),
        ),
        (
            "SELECT AVG(DISTINCT r.v) FROM l JOIN r ON l.k=r.k",
            BindError::Unsupported,
        ),
        (
            "SELECT AVG(r.v+1) FROM l JOIN r ON l.k=r.k",
            BindError::Unsupported,
        ),
        (
            "SELECT AVG(x.v) FROM l JOIN r ON l.k=r.k",
            BindError::UnknownRelation,
        ),
        (
            "SELECT AVG(r.v) FROM l JOIN r ON l.k+1=r.k",
            BindError::Unsupported,
        ),
        (
            "SELECT AVG(a.v) FROM r a JOIN r b ON a.k=b.k",
            BindError::Unsupported,
        ),
    ] {
        assert_eq!(bind_join(sql, &rel).unwrap_err(), err, "{sql}");
    }
    let mut fields = r.fields().to_vec();
    fields.push(f(90, "extra", LogicalType::Numeric));
    let numeric = Schema::new(fields).unwrap();
    let nr = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &numeric,
        },
    ];
    assert_eq!(
        bind_join("SELECT AVG(r.v) FROM l JOIN r ON l.k=r.k", &nr).unwrap_err(),
        BindError::Unsupported
    );
}
