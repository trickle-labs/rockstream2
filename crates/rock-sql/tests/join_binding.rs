//! P1.4 binding-only join cases with independently specified complete bags.
use rock_algebra::{EvaluationError, Node, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_sql::{BindError, Relation, bind_join};
use std::collections::BTreeMap;

fn schema(id: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(id + 1),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(schema: &Schema, id: Option<i64>, value: i64) -> Row {
    Row::new(
        schema,
        vec![id.map_or(Value::Null, Value::BigInt), Value::BigInt(value)],
    )
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 1_000_000,
        rows: 10_000,
        bytes: 1_000_000,
    }
}

#[test]
fn qualified_join_and_where_match_independent_expected_bag() {
    let left = schema(1);
    let right = schema(1); // IDs intentionally collide across inputs.
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &right,
        },
    ];
    let sources = Sources::from([
        (
            RelationId(1),
            vec![(row(&left, Some(5), 11), 2), (row(&left, None, 77), 1)],
        ),
        (
            RelationId(2),
            vec![
                (row(&right, Some(5), 29), 3),
                (row(&right, None, 88), 1),
                (row(&right, Some(9), 39), 1),
            ],
        ),
    ]);
    for sql in [
        "SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id WHERE l.value > 0",
        "SELECT l.value, r.value FROM lefts l INNER JOIN rights r ON r.id = l.id WHERE l.value > 0",
    ] {
        let plan = bind_join(sql, &relations).unwrap();
        let expected = BTreeMap::from([(
            Row::new(plan.schema(), vec![Value::BigInt(11), Value::BigInt(29)]).unwrap(),
            6,
        )]);
        assert_eq!(evaluate(&plan, &sources, limits()), Ok(expected), "{sql}");
    }
}

#[test]
fn joined_filter_and_projection_accept_negative_literals() {
    let schema = schema(1);
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &schema,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &schema,
        },
    ];
    let plan = bind_join(
        "SELECT l.value + (-5) FROM lefts l JOIN rights r ON l.id = r.id WHERE r.value > -(5)",
        &relations,
    )
    .unwrap();
    let sources = Sources::from([
        (RelationId(1), vec![(row(&schema, Some(5), 3), 2)]),
        (
            RelationId(2),
            vec![
                (row(&schema, Some(5), -4), 3),
                (row(&schema, Some(5), -5), 1),
            ],
        ),
    ]);
    let expected = BTreeMap::from([(Row::new(plan.schema(), vec![Value::BigInt(-2)]).unwrap(), 6)]);
    assert_eq!(evaluate(&plan, &sources, limits()), Ok(expected));
    let composite = bind_join(
        "SELECT l.value + (-5) FROM lefts l JOIN rights r ON l.id = r.id AND l.value = r.value WHERE r.value > -(5)",
        &relations,
    ).unwrap();
    assert_eq!(
        evaluate(&composite, &sources, limits()),
        Ok(BTreeMap::new())
    );
    for predicate in ["r.value > -9223372036854775809", "r.value > -(-5)"] {
        let sql =
            format!("SELECT l.value FROM lefts l JOIN rights r ON l.id = r.id WHERE {predicate}");
        assert_eq!(bind_join(&sql, &relations), Err(BindError::Unsupported));
    }
}

#[test]
fn self_join_reuses_source_but_not_field_ids() {
    let s = schema(1);
    let relations = [Relation {
        name: "items",
        id: RelationId(7),
        schema: &s,
    }];
    let plan = bind_join(
        "SELECT a.value, b.value FROM items a JOIN items b ON a.id = b.id",
        &relations,
    )
    .unwrap();
    let sources = Sources::from([(
        RelationId(7),
        vec![
            (row(&s, Some(5), 11), 2),
            (row(&s, Some(5), 29), 1),
            (row(&s, None, 77), 1),
        ],
    )]);
    let expected = [((11, 11), 4), ((11, 29), 2), ((29, 11), 2), ((29, 29), 1)]
        .into_iter()
        .map(|((a, b), n)| {
            (
                Row::new(plan.schema(), vec![Value::BigInt(a), Value::BigInt(b)]).unwrap(),
                n,
            )
        })
        .collect();
    assert_eq!(evaluate(&plan, &sources, limits()), Ok(expected));
    assert_eq!(
        bind_join(
            "SELECT SUM(a.value) FROM items a JOIN items b ON a.id = b.id",
            &relations
        ),
        Err(BindError::Unsupported)
    );
    assert_eq!(
        bind_join(
            "SELECT SUM(a.value) FROM items a JOIN items b ON a.id = b.value",
            &relations
        ),
        Err(BindError::Unsupported)
    );
}

#[test]
fn names_and_unsupported_join_shapes_fail_closed() {
    let s = schema(1);
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let cases = [
        (
            "SELECT SUM(1) FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::Unsupported,
        ),
        (
            "SELECT id FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::AmbiguousField("id".into()),
        ),
        (
            "SELECT lefts.value FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::UnknownRelation,
        ),
        (
            "SELECT l.missing FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::UnknownField("missing".into()),
        ),
        (
            "SELECT x.value FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::UnknownRelation,
        ),
        (
            "SELECT l.value FROM lefts l JOIN rights l ON l.id = l.id",
            BindError::Unsupported,
        ),
        (
            "SELECT l.value FROM lefts l LEFT JOIN rights r ON l.id = r.id",
            BindError::Unsupported,
        ),
        (
            "SELECT l.value FROM lefts l JOIN rights r USING (id)",
            BindError::Unsupported,
        ),
        (
            "SELECT l.value FROM lefts l JOIN rights r ON l.id = r.id OR l.value = r.value",
            BindError::Unsupported,
        ),
        (
            "SELECT l.value FROM lefts l JOIN rights r ON l.id = l.value",
            BindError::Unsupported,
        ),
        (
            "SELECT * FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::Unsupported,
        ),
        (
            "SELECT l.value FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.value",
            BindError::Unsupported,
        ),
        (
            "SELECT COUNT(value) FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::AmbiguousField("value".into()),
        ),
        (
            "SELECT id, COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY id",
            BindError::AmbiguousField("id".into()),
        ),
        (
            "SELECT COUNT(DISTINCT r.value) FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::Unsupported,
        ),
        (
            "SELECT COUNT(r.value - 1) FROM lefts l JOIN rights r ON l.id = r.id",
            BindError::Unsupported,
        ),
        (
            "SELECT l.id, COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id, l.id",
            BindError::Unsupported,
        ),
        (
            "SELECT l.value, COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id",
            BindError::Unsupported,
        ),
    ];
    for (sql, error) in cases {
        assert_eq!(bind_join(sql, &relations), Err(error), "{sql}");
    }
    let typed = Schema::new(vec![Field {
        id: FieldId(1),
        name: "id".into(),
        data_type: LogicalType::BinaryUtf8V1,
        nullable: true,
    }])
    .unwrap();
    let bad = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &typed,
        },
    ];
    assert_eq!(
        bind_join(
            "SELECT l.id FROM lefts l JOIN rights r ON l.id = r.id",
            &bad
        ),
        Err(BindError::InvalidPlan(PlanError::WrongExpressionType))
    );
}

#[test]
fn composite_join_conjunction_binds_each_key_and_rejects_residuals() {
    let s = schema(1);
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let sql = "SELECT l.value, r.value FROM lefts l JOIN rights r ON (r.id = l.id) AND (l.value = r.value)";
    let plan = bind_join(sql, &relations).unwrap();
    let sources = Sources::from([
        (
            RelationId(1),
            vec![
                (row(&s, Some(5), 10), 2),
                (row(&s, Some(5), 20), 1),
                (row(&s, None, 10), 1),
            ],
        ),
        (
            RelationId(2),
            vec![
                (row(&s, Some(5), 10), 3),
                (row(&s, Some(5), 20), 1),
                (row(&s, None, 10), 1),
            ],
        ),
    ]);
    let expected = BTreeMap::from([
        (
            Row::new(plan.schema(), vec![Value::BigInt(10), Value::BigInt(10)]).unwrap(),
            6,
        ),
        (
            Row::new(plan.schema(), vec![Value::BigInt(20), Value::BigInt(20)]).unwrap(),
            1,
        ),
    ]);
    assert_eq!(evaluate(&plan, &sources, limits()), Ok(expected));
    for condition in [
        "l.id = r.id AND l.value > r.value",
        "l.id = r.id AND l.value = l.id",
        "l.id = r.id AND (l.value = r.value OR l.id = r.id)",
        "l.id = r.id AND l.value + 1 = r.value",
    ] {
        let sql = format!("SELECT l.value FROM lefts l JOIN rights r ON {condition}");
        assert_eq!(
            bind_join(&sql, &relations),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
}

#[test]
fn quoted_qualifiers_and_limits_are_preserved() {
    let s = schema(1);
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    assert!(
        bind_join(
            "SELECT \"L\".value FROM lefts AS \"L\" JOIN rights r ON \"L\".id = r.id",
            &relations
        )
        .is_ok()
    );
    assert_eq!(
        bind_join(
            "SELECT l.value FROM lefts AS \"L\" JOIN rights r ON \"L\".id = r.id",
            &relations
        ),
        Err(BindError::UnknownRelation)
    );
    let sql = format!(
        "SELECT l.value FROM lefts l JOIN rights r ON l.id = r.id {}",
        "+ 1".repeat(200)
    );
    assert_eq!(bind_join(&sql, &relations), Err(BindError::ResourceLimit));
}

#[test]
fn ungrouped_join_count_empty_returns_zero() {
    let s = schema(1);
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plan = bind_join(
        "SELECT COUNT(*) AS n FROM lefts l JOIN rights r ON l.id = r.id",
        &relations,
    )
    .unwrap();
    assert_eq!(plan.schema().fields()[0].name, "n");
    let sources = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(
        evaluate(&plan, &sources, limits()),
        Ok(BTreeMap::from([(
            Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap(),
            1
        )]))
    );
}

#[test]
fn joined_constants_are_checked_after_binding_and_before_reading_rows() {
    let s = schema(1);
    let relations = [("lefts", 1), ("rights", 2)].map(|(name, id)| Relation {
        name,
        id: RelationId(id),
        schema: &s,
    });
    let sources = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    for target in [
        "(9223372036854775807+1)+TRUE AS x",
        "COUNT((9223372036854775807+1)+TRUE)",
    ] {
        let sql = format!("SELECT {target} FROM lefts l JOIN rights r ON l.id=r.id");
        assert_eq!(
            bind_join(&sql, &relations),
            Err(BindError::InvalidPlan(PlanError::WrongExpressionType)),
            "{sql}"
        );
    }
    for sql in [
        "SELECT COUNT(*) FROM (SELECT l.value FROM lefts l JOIN rights r ON l.id=r.id WHERE 9223372036854775807+1>l.value) d",
        "SELECT COUNT(*) FROM (SELECT l.value FROM lefts l JOIN rights r ON l.id=r.id) d WHERE 9223372036854775807+1>d.value",
    ] {
        for binder in [bind_join, rock_sql::bind_relations] {
            assert_eq!(
                binder(sql, &relations),
                Err(BindError::ConstantOverflow),
                "{sql}"
            );
        }
    }
    for sql in [
        "SELECT COUNT(9223372036854775807 + 1) FROM lefts l JOIN rights r ON l.id=r.id",
        "SELECT l.value FROM lefts l JOIN rights r ON l.id=r.id WHERE r.value > (-9223372036854775808 + (-1))",
        "SELECT 9223372036854775807 + 1 FROM lefts l JOIN rights r ON l.id=r.id",
        "SELECT COUNT(*) FROM (SELECT id FROM lefts UNION ALL SELECT id FROM rights) u JOIN lefts l ON u.id=l.id WHERE l.value = (9223372036854775807 + 1)",
    ] {
        assert_eq!(
            bind_join(sql, &relations),
            Err(BindError::ConstantOverflow),
            "{sql}"
        );
    }
    for sql in [
        "SELECT COUNT(9223372036854775807 + 0) FROM lefts l JOIN rights r ON l.id=r.id",
        // A derived projection can be unused. Keep its existing evaluation rules (#803).
        "SELECT COUNT(*) FROM (SELECT 9223372036854775807+1 AS unused FROM lefts l JOIN rights r ON l.id=r.id) d",
    ] {
        let plan = bind_join(sql, &relations).unwrap();
        let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
        assert_eq!(
            evaluate(&plan, &sources, limits()),
            Ok(BTreeMap::from([(zero, 1)])),
            "{sql}"
        );
    }
}

#[test]
fn resolved_derived_join_uses_check_constants_without_pruning_targets() {
    let s = schema(1);
    let relations = [("lefts", 1), ("rights", 2)].map(|(name, id)| Relation {
        name,
        id: RelationId(id),
        schema: &s,
    });
    let overflowing = [
        "SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d",
        "SELECT COUNT(*), SUM(d.x) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d",
        "SELECT AVG(d.x), COUNT(*) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d",
        "SELECT COUNT(d.x), COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d",
        "SELECT COUNT(*) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d WHERE d.x>0",
        "SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d WHERE false",
        "SELECT COUNT(*) FROM (SELECT 9223372036854775807+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d GROUP BY d.x",
        "SELECT COUNT(d.x+1) FROM (SELECT 9223372036854775807 AS x FROM lefts l JOIN rights r ON l.id=r.id) d",
        "SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x FROM (SELECT id FROM lefts UNION ALL SELECT id FROM rights) l JOIN rights r ON l.id=r.id) d",
        "SELECT COUNT(d.x+1) FROM (SELECT 9223372036854775807 AS x FROM (SELECT id FROM lefts UNION ALL SELECT id FROM rights) l JOIN rights r ON l.id=r.id) d",
    ];
    for sql in overflowing {
        for binder in [bind_join, rock_sql::bind_relations] {
            assert_eq!(
                binder(sql, &relations),
                Err(BindError::ConstantOverflow),
                "{sql}"
            );
        }
    }

    let ambiguous = "SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x, value AS duplicate FROM lefts l JOIN rights r ON l.id=r.id) d";
    for binder in [bind_join, rock_sql::bind_relations] {
        assert_eq!(
            binder(ambiguous, &relations),
            Err(BindError::AmbiguousField("value".into()))
        );
    }
    let duplicate_output = "SELECT COUNT(d.x) FROM (SELECT 9223372036854775807+1 AS x, l.value AS x FROM lefts l JOIN rights r ON l.id=r.id) d";
    for binder in [bind_join, rock_sql::bind_relations] {
        assert_eq!(
            binder(duplicate_output, &relations),
            Err(BindError::AmbiguousField("x".into()))
        );
    }

    let row_dependent =
        "SELECT COUNT(d.x) FROM (SELECT l.value+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d";
    let plan = bind_join(row_dependent, &relations).unwrap();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(
        evaluate(&plan, &empty, limits()),
        Ok(BTreeMap::from([(zero.clone(), 1)]))
    );
    let matching = Sources::from([
        (RelationId(1), vec![(row(&s, Some(1), i64::MAX), 1)]),
        (RelationId(2), vec![(row(&s, Some(1), 1), 1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &matching, limits()),
        Err(EvaluationError::Overflow)
    );

    let unused_but_referenced_elsewhere = "SELECT COUNT(d.safe) FROM (SELECT 9223372036854775807+1 AS unused, l.value AS safe FROM lefts l JOIN rights r ON l.id=r.id) d";
    let plan = bind_join(unused_but_referenced_elsewhere, &relations).unwrap();
    let unused_zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(
        evaluate(&plan, &empty, limits()),
        Ok(BTreeMap::from([(unused_zero, 1)]))
    );
    assert_eq!(
        evaluate(&plan, &matching, limits()),
        Err(EvaluationError::Overflow)
    );

    let constant_subtree = "SELECT COUNT(d.x) FROM (SELECT l.value+(9223372036854775807+1) AS x FROM lefts l JOIN rights r ON l.id=r.id) d";
    assert_eq!(
        bind_join(constant_subtree, &relations),
        Err(BindError::ConstantOverflow)
    );
    let row_dependent_order = "SELECT COUNT(d.x) FROM (SELECT (l.value+9223372036854775807)+1 AS x FROM lefts l JOIN rights r ON l.id=r.id) d";
    assert!(bind_join(row_dependent_order, &relations).is_ok());

    let unused_overflow_before_safe_slot = "SELECT COUNT(d.safe), COUNT(*) FROM (SELECT 9223372036854775807+1 AS unused, l.value AS safe FROM lefts l JOIN rights r ON l.id=r.id) d";
    let plan = bind_join(unused_overflow_before_safe_slot, &relations).unwrap();
    assert!(matches!(
        plan.node(),
        Node::Project { input, .. }
            if matches!(input.node(), Node::OrderedAggregates { slots, .. } if slots.len() == 2)
    ));

    let unused_overflow_after_union = "SELECT COUNT(*) FROM (SELECT 9223372036854775807+1 AS unused FROM (SELECT id FROM lefts UNION ALL SELECT id FROM rights) l JOIN rights r ON l.id=r.id) d";
    assert!(bind_join(unused_overflow_after_union, &relations).is_ok());

    let safe_union_field_next_to_unused_overflow = "SELECT COUNT(d.x+1) FROM (SELECT l.id AS x, 9223372036854775807+1 AS unused FROM (SELECT id FROM lefts UNION ALL SELECT id FROM rights) l JOIN rights r ON l.id=r.id) d";
    assert!(bind_join(safe_union_field_next_to_unused_overflow, &relations).is_ok());
}

#[test]
fn grouped_count_self_join_multiplies_weights_and_excludes_null_keys() {
    let s = schema(1);
    let relations = [Relation {
        name: "items",
        id: RelationId(7),
        schema: &s,
    }];
    let plan = bind_join(
        "SELECT a.id, COUNT(*) FROM items a JOIN items b ON a.id = b.id GROUP BY a.id",
        &relations,
    )
    .unwrap();
    let sources = Sources::from([(
        RelationId(7),
        vec![
            (row(&s, Some(5), 11), 2),
            (row(&s, Some(5), 29), 3),
            (row(&s, None, 77), 4),
        ],
    )]);
    let expected = Row::new(plan.schema(), vec![Value::BigInt(5), Value::BigInt(25)]).unwrap();
    assert_eq!(
        evaluate(&plan, &sources, limits()),
        Ok(BTreeMap::from([(expected, 1)]))
    );
}

#[test]
fn join_count_accepts_decimal_payload_and_counts_only_nonnull_values() {
    use rock_core::decimal::{Decimal, DecimalType};
    let decimal = DecimalType::new(3, 2).unwrap();
    let left = Schema::new(vec![Field {
        id: FieldId(1),
        name: "id".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let right = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::Decimal(decimal),
            nullable: true,
        },
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &right,
        },
    ];
    let plan = bind_join(
        "SELECT l.id, COUNT(r.amount) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id",
        &relations,
    )
    .unwrap();
    let left_row = Row::new(&left, vec![Value::BigInt(7)]).unwrap();
    let value = Row::new(
        &right,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(decimal, 42).unwrap()),
        ],
    )
    .unwrap();
    let null = Row::new(&right, vec![Value::BigInt(7), Value::Null]).unwrap();
    let sources = Sources::from([
        (RelationId(1), vec![(left_row, 2)]),
        (RelationId(2), vec![(value, 3), (null, 4)]),
    ]);
    let expected = Row::new(plan.schema(), vec![Value::BigInt(7), Value::BigInt(6)]).unwrap();
    assert_eq!(
        evaluate(&plan, &sources, limits()),
        Ok(BTreeMap::from([(expected, 1)]))
    );
}

#[test]
fn narrow_integer_join_references_bind_without_coercion() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "n".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap();
        let relations = [Relation {
            name: "items",
            id: RelationId(7),
            schema: &s,
        }];
        for sql in [
            "SELECT a.id FROM items a JOIN items b ON a.n = b.n",
            "SELECT a.n FROM items a JOIN items b ON a.id = b.id",
            "SELECT COUNT(a.n) FROM items a JOIN items b ON a.id = b.id",
            "SELECT a.n, COUNT(*) FROM items a JOIN items b ON a.id = b.id GROUP BY a.n",
        ] {
            assert!(bind_join(sql, &relations).is_ok(), "{sql}");
        }
        assert!(
            bind_join(
                "SELECT COUNT(*) FROM items a JOIN items b ON a.id = b.id",
                &relations
            )
            .is_ok()
        );
    }
}

#[test]
fn paired_join_aggregates_preserve_projection_order_and_argument_restrictions() {
    use rock_core::decimal::{Decimal, DecimalType};

    let decimal = DecimalType::new(8, 2).unwrap();
    let mut fields = schema(1).fields().to_vec();
    fields[1].data_type = LogicalType::Decimal(decimal);
    fields[1].nullable = true;
    let s = Schema::new(fields).unwrap();
    let relations = [Relation {
        id: RelationId(7),
        name: "items",
        schema: &s,
    }];
    let bind = |columns: &str| {
        bind_join(
            &format!("SELECT {columns} FROM items a JOIN items b ON a.id = b.id GROUP BY a.id"),
            &relations,
        )
    };
    let plan = bind("SUM(b.value) AS total, a.id, COUNT(*) AS n").unwrap();
    let make_row = |v| Row::new(&s, vec![Value::BigInt(4), v]).unwrap();
    let sources = Sources::from([(
        RelationId(7),
        vec![
            (
                make_row(Value::Decimal(Decimal::new(decimal, 120).unwrap())),
                2,
            ),
            (make_row(Value::Null), 1),
        ],
    )]);
    let result = evaluate(&plan, &sources, limits()).unwrap();
    assert_eq!(result.len(), 1);
    let (row, weight) = result.first_key_value().unwrap();
    let [Value::Numeric(sum), Value::BigInt(4), Value::BigInt(9)] = row.values() else {
        panic!("unexpected aggregate projection: {row:?}")
    };
    assert_eq!(*weight, 1);
    assert_eq!(sum.scale(), 2);
    assert_eq!(sum.try_coefficient().unwrap().to_i128(), Some(720));
    for unsupported in [
        "COUNT(b.value), SUM(b.value)",
        "COUNT(*), SUM(b.id)",
        "COUNT(*), SUM(*)",
        "COUNT(*), SUM(DISTINCT b.value)",
        "COUNT(*), COUNT(*)",
        "SUM(b.value), SUM(b.value)",
        "COUNT(*), SUM(b.value), COUNT(*)",
    ] {
        assert_eq!(
            bind(unsupported),
            Err(BindError::Unsupported),
            "{unsupported}"
        );
    }
}

#[test]
fn decimal_comparisons_in_sql_join_predicates_remain_unsupported() {
    use rock_core::decimal::DecimalType;
    let mut fields = schema(1).fields().to_vec();
    fields[1].data_type = LogicalType::Decimal(DecimalType::new(8, 2).unwrap());
    let input = Schema::new(fields).unwrap();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &input,
    }];
    for op in ["=", ">"] {
        let sql = format!(
            "SELECT a.id FROM items a JOIN items b ON a.id = b.id WHERE a.value {op} b.value"
        );
        assert_eq!(
            bind_join(&sql, &relations),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    assert!(
        bind_join(
            "SELECT a.id FROM items a JOIN items b ON a.value = b.value",
            &relations
        )
        .is_err()
    );
}
