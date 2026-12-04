use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::{Relation, bind_join};
#[test]
fn same_width_narrow_join_columns_bind() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "k".into(),
                data_type: ty,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap();
        let relations = [
            Relation {
                name: "l",
                id: RelationId(1),
                schema: &schema,
            },
            Relation {
                name: "r",
                id: RelationId(2),
                schema: &schema,
            },
        ];
        for sql in [
            "SELECT a.k, b.v FROM l a JOIN r b ON a.k = b.k",
            "SELECT a.k, COUNT(b.v) FROM l a JOIN r b ON a.k = b.k GROUP BY a.k",
        ] {
            assert!(bind_join(sql, &relations).is_ok(), "{sql}");
        }
    }
}

#[test]
fn narrow_join_expressions_keep_existing_type_fences() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "k".into(),
                data_type: ty,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap();
        let relations = [
            Relation {
                name: "l",
                id: RelationId(1),
                schema: &schema,
            },
            Relation {
                name: "r",
                id: RelationId(2),
                schema: &schema,
            },
        ];
        for sql in [
            "SELECT a.k, COUNT(b.v) FROM l a JOIN r b ON (a.k = a.v) = (b.k = b.v) GROUP BY a.k",
            "SELECT a.k, b.v FROM l a JOIN r b ON a.k = b.k WHERE a.k = a.v",
        ] {
            assert!(bind_join(sql, &relations).is_ok(), "{sql}");
        }
        let sum = bind_join("SELECT SUM(a.k) FROM l a JOIN r b ON a.k = b.k", &relations).unwrap();
        assert_eq!(sum.schema().fields()[0].data_type, LogicalType::BigInt);
        let avg = bind_join("SELECT AVG(a.k) FROM l a JOIN r b ON a.k = b.k", &relations).unwrap();
        assert_eq!(avg.schema().fields()[0].data_type, LogicalType::Numeric);
        for sql in [
            "SELECT a.k + 1 FROM l a JOIN r b ON a.k = b.k",
            "SELECT a.k FROM l a JOIN r b ON a.k = b.k WHERE a.k > a.v",
            "SELECT AVG(a.k + 1) FROM l a JOIN r b ON a.k = b.k",
            "SELECT CAST(a.k AS BIGINT) FROM l a JOIN r b ON a.k = b.k",
            "SELECT k FROM l a JOIN r b ON a.k = b.k",
        ] {
            assert!(bind_join(sql, &relations).is_err(), "{sql}");
        }
    }
}

#[test]
fn narrow_join_does_not_coerce_mixed_width_keys() {
    let make = |ty| {
        Schema::new(vec![Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: ty,
            nullable: true,
        }])
        .unwrap()
    };
    let left = make(LogicalType::SmallInt);
    let right = make(LogicalType::Integer);
    let relations = [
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
    assert!(bind_join("SELECT a.k FROM l a JOIN r b ON a.k = b.k", &relations).is_err());
}
