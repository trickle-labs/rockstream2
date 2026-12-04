use rock_algebra::{AggregateSlot, Node};
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::{BindError, Relation, bind_join};
fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, "id", LogicalType::BigInt),
            field(2, "k", LogicalType::BigInt),
            field(3, "alt", LogicalType::BigInt),
            field(4, "region", LogicalType::BigInt),
        ])
        .unwrap(),
        Schema::new(vec![
            field(5, "id", LogicalType::BigInt),
            field(6, "k", LogicalType::BigInt),
            field(7, "enabled", LogicalType::Boolean),
            field(8, "v", LogicalType::BigInt),
            field(9, "n", LogicalType::BigInt),
        ])
        .unwrap(),
    )
}
const SQL: &str = "SELECT p.region,COUNT(p.n) AS n,AVG(p.v) AS value FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled) p WHERE p.v+1>0 GROUP BY p.region";
#[test]
fn original_sql_reaches_ordered_staged_plan_with_source_identity() {
    let (l, r) = schemas();
    let relations = [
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
    let p = bind_join(SQL, &relations).unwrap();
    let Node::Project { input, .. } = p.node() else {
        panic!("final projection")
    };
    let Node::OrderedAggregates {
        input,
        groups,
        slots,
        ..
    } = input.node()
    else {
        panic!("ordered aggregate")
    };
    assert_eq!(groups, &vec![FieldId(0)]);
    assert!(matches!(
        slots.as_slice(),
        [
            AggregateSlot::Count {
                field: FieldId(2),
                ..
            },
            AggregateSlot::AvgInteger {
                field: FieldId(1),
                ..
            }
        ]
    ));
    let Node::Filter { input, .. } = input.node() else {
        panic!("outer filter")
    };
    let Node::Project { input, expressions } = input.node() else {
        panic!("derived projection")
    };
    assert_eq!(expressions.len(), 3);
    let Node::Filter { input, .. } = input.node() else {
        panic!("inner filter")
    };
    let Node::InnerJoin { left, right, keys } = input.node() else {
        panic!("join")
    };
    assert_eq!(keys.len(), 1);
    let Node::Project { input: left, .. } = left.node() else {
        panic!("left alias")
    };
    let Node::Project { input: right, .. } = right.node() else {
        panic!("right alias")
    };
    assert!(matches!(left.node(), Node::Source(RelationId(1))));
    assert!(matches!(right.node(), Node::Source(RelationId(2))));
}
#[test]
fn unsupported_shapes_and_diagnostics_remain_fenced() {
    let (l, r) = schemas();
    let relations = [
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
    for (sql, err) in [
        (
            SQL.replace("p.region,COUNT(p.n)", "missing,COUNT(p.n)"),
            BindError::UnknownField("missing".into()),
        ),
        (
            SQL.replace("AVG(p.v)", "AVG(p.missing)"),
            BindError::UnknownField("missing".into()),
        ),
        (
            SQL.replace("AVG(p.v)", "AVG(p.v+1)"),
            BindError::Unsupported,
        ),
        (
            SQL.replace("COUNT(p.n)", "COUNT(DISTINCT p.n)"),
            BindError::Unsupported,
        ),
        (
            SQL.replace("p.v+1>0", "x.v+1>0"),
            BindError::UnknownRelation,
        ),
    ] {
        assert_eq!(bind_join(&sql, &relations).unwrap_err(), err, "{sql}");
    }
    let union =
        "SELECT COUNT(p.v),AVG(p.v) FROM (SELECT v FROM r UNION ALL SELECT v FROM r) p WHERE p.v>0";
    assert_eq!(
        bind_join(union, &relations).unwrap_err(),
        BindError::Unsupported
    );
}
#[test]
fn singleton_count_self_join_and_numeric_source_keep_existing_fences() {
    let (l, r) = schemas();
    let relations = [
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
    let single = "SELECT COUNT(*) FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled) p WHERE p.v+1>0";
    let p = bind_join(single, &relations).unwrap();
    assert!(matches!(p.node(),Node::Project{input,..} if matches!(input.node(),Node::Count{..})));
    let self_join = "SELECT p.k,COUNT(p.id),AVG(p.id) FROM (SELECT l.k,l.id FROM l l JOIN l r ON l.k=r.k) p GROUP BY p.k";
    assert_eq!(
        bind_join(self_join, &relations).unwrap_err(),
        BindError::Unsupported
    );
    let computed = SQL.replace("l.k=r.k", "l.k+1=r.k");
    assert_eq!(
        bind_join(&computed, &relations).unwrap_err(),
        BindError::Unsupported
    );
    let mut fields = r.fields().to_vec();
    fields.push(field(20, "derived", LogicalType::Numeric));
    let numeric = Schema::new(fields).unwrap();
    let with_numeric = [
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
        bind_join(SQL, &with_numeric).unwrap_err(),
        BindError::Unsupported
    );
}
#[test]
fn derived_join_uses_shared_ordered_slots_and_select_order() {
    let (l, r) = schemas();
    let relations = [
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
    let sql = "SELECT p.region,COUNT(p.n+1),SUM(p.v),AVG(p.v) FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled) p WHERE p.v+1>0 GROUP BY p.region";
    let p = bind_join(sql, &relations).unwrap();
    let Node::Project { input, .. } = p.node() else {
        panic!()
    };
    let Node::OrderedAggregates { slots, .. } = input.node() else {
        panic!()
    };
    assert!(matches!(
        slots.as_slice(),
        [
            AggregateSlot::CountExpr { .. },
            AggregateSlot::SumInteger { .. },
            AggregateSlot::AvgInteger { .. }
        ]
    ));
}
#[test]
fn nested_union_alias_ambiguity_and_error_order_are_fenced() {
    let (l, r) = schemas();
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
    let nested_union = "SELECT COUNT(p.v),AVG(p.v) FROM (SELECT u.v FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM r) u JOIN l ON u.k=l.k) p WHERE p.v>0";
    assert_eq!(
        bind_join(nested_union, &rel).unwrap_err(),
        BindError::Unsupported
    );
    let ambiguous = "SELECT COUNT(p.v),AVG(p.v) FROM (SELECT r.v,r.v FROM l JOIN r ON l.k=r.k) p";
    assert_eq!(
        bind_join(ambiguous, &rel).unwrap_err(),
        BindError::AmbiguousField("v".into())
    );
    let inner =
        " FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled) p WHERE p.v+1>0";
    assert_eq!(
        bind_join(
            &format!("SELECT COUNT(DISTINCT p.n),AVG(p.missing){inner}"),
            &rel
        )
        .unwrap_err(),
        BindError::Unsupported
    );
    assert_eq!(
        bind_join(&format!("SELECT COUNT(p.missing),AVG(p.v+1){inner}"), &rel).unwrap_err(),
        BindError::UnknownField("missing".into())
    );
}
