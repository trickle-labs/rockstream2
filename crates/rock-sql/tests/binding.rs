//! P1.4 first SQL binding slice. Expectations use raw SQL and raw typed rows.
//! SQL/engine integration and PostgreSQL parity remain follow-up evidence.

use rock_algebra::EvaluationError;
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_sql::{BindError, bind};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(10),
            name: "region".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: false,
        },
        Field {
            id: FieldId(11),
            name: "amount".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}

#[test]
fn sql_binds_to_expected_bag_with_nulls_and_duplicates() {
    let input = schema();
    let plan = bind(
        "SELECT region, amount + 1 AS result FROM orders WHERE amount > 0",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let source = [
        (vec![Value::Text("A".into()), Value::BigInt(2)], 2),
        (vec![Value::Text("A".into()), Value::BigInt(2)], 1),
        (vec![Value::Text("B".into()), Value::Null], 1),
        (vec![Value::Text("C".into()), Value::BigInt(-1)], 1),
    ]
    .into_iter()
    .map(|(values, n)| (Row::new(&input, values).unwrap(), n))
    .collect();
    let expected = BTreeMap::from([(
        Row::new(
            plan.schema(),
            vec![Value::Text("A".into()), Value::BigInt(3)],
        )
        .unwrap(),
        3,
    )]);
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), source)])),
        Ok(expected)
    );
    assert_eq!(plan.schema().fields()[1].name, "result");
}

#[test]
fn errors_and_unsupported_clauses_are_not_erased() {
    for sql in [
        "SELECT DISTINCT region FROM orders",
        "SELECT SUM(amount) FROM orders UNION ALL SELECT SUM(amount) FROM orders",
        "SELECT region FROM orders LIMIT 1",
        "SELECT region FROM orders FOR UPDATE",
        "SELECT region FROM orders TABLESAMPLE SYSTEM (50)",
        "SELECT region FROM orders; SELECT 1",
        "SELECT region FROM orders GROUP BY region",
        "SELECT * FROM orders",
        "SELECT region FROM ONLY orders",
        "SELECT region FROM orders *",
        "SELECT random() FROM orders",
        "SELECT amount FROM orders WHERE amount == 1",
        "SELECT 1 FROM orders",
        "SELECT 1 + 2 FROM orders",
        "SELECT amount FROM orders WHERE 1 = 1",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    assert_eq!(
        bind(
            "SELECT missing FROM orders",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::UnknownField("missing".into()))
    );
    assert_eq!(
        bind(
            "SELECT region FROM other",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::UnknownRelation)
    );
}

#[test]
fn postgres_string_literal_aliases_are_invalid_sql() {
    for sql in [
        "SELECT amount AS 'x' FROM orders",
        "SELECT o.amount FROM orders AS 'o'",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::InvalidSql),
            "{sql}"
        );
    }
}

#[test]
fn nested_position_calls_within_existing_parser_limits_remain_unsupported() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let sql = format!(
        "SELECT {}1{} FROM orders",
        "POSITION(".repeat(24),
        ")".repeat(24)
    );
    let (tx, rx) = mpsc::channel();
    thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let unsupported = matches!(
                bind(&sql, "orders", RelationId(7), schema()),
                Err(BindError::Unsupported)
            );
            tx.send(unsupported).unwrap();
        })
        .unwrap();

    assert!(
        rx.recv_timeout(Duration::from_secs(5))
            .expect("parser should finish quickly, not loop exponentially")
    );
}

#[test]
fn invalid_sql_precedes_constant_evaluation() {
    use rock_algebra::PlanError::{IncompatibleUnion, WrongExpressionType};
    let overflow = "(9223372036854775807+1)";
    let check = |sql: &str, expected| {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(expected),
            "{sql}"
        );
    };
    for target in [
        format!("COUNT({overflow}+TRUE)"),
        format!("{overflow}+TRUE AS x"),
    ] {
        check(
            &format!("SELECT {target} FROM orders"),
            BindError::InvalidPlan(WrongExpressionType),
        );
    }
    for sql in [
        format!("SELECT {overflow} AS x,missing FROM orders"),
        format!("SELECT COUNT({overflow}), SUM(missing) FROM orders"),
        format!("SELECT missing FROM orders WHERE {overflow}>amount"),
    ] {
        check(&sql, BindError::UnknownField("missing".into()));
    }
    check(
        &format!("SELECT {overflow} AS x FROM orders UNION ALL SELECT region FROM orders"),
        BindError::InvalidPlan(IncompatibleUnion),
    );
    check(
        &format!("SELECT COUNT({overflow}), AVG(amount+1) FROM orders"),
        BindError::Unsupported,
    );
}

#[test]
fn constant_overflow_is_visible_before_any_rows_are_read() {
    assert_eq!(
        bind(
            "SELECT amount FROM orders WHERE 9223372036854775807 + 1",
            "orders",
            RelationId(7),
            schema(),
        ),
        Err(BindError::InvalidPlan(
            rock_algebra::PlanError::WrongExpressionType
        ))
    );
    for sql in [
        "SELECT COUNT(9223372036854775807 + 1), SUM(amount) FROM orders WHERE amount > 0",
        "SELECT COUNT(-9223372036854775808 + (-1)) FROM orders",
        "SELECT amount + (9223372036854775807 + 1) FROM orders",
        "SELECT (9223372036854775807 + 1) + (-1) FROM orders",
        "SELECT COUNT(*) FROM orders WHERE (9223372036854775806 + 1) + 1 > amount",
        "SELECT SUM(9223372036854775807 + 1) FROM orders WHERE FALSE",
        "SELECT AVG(9223372036854775807 + 1) FROM orders",
        "SELECT COUNT(amount = (9223372036854775807 + 1)) FROM orders",
        "SELECT amount FROM orders UNION ALL SELECT 9223372036854775807 + 1 FROM orders",
        "SELECT COUNT(*) FROM (SELECT 9223372036854775807+1 AS x FROM orders UNION ALL SELECT amount FROM orders) d",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::ConstantOverflow),
            "{sql}"
        );
    }
    let input = schema();
    let safe = bind(
        "SELECT COUNT(9223372036854775807 + 0), SUM(amount) FROM orders WHERE amount > 0",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let empty = Row::new(safe.schema(), vec![Value::BigInt(0), Value::Null]).unwrap();
    assert_eq!(
        evaluate(&safe, &BTreeMap::from([(RelationId(7), vec![])])),
        Ok(BTreeMap::from([(empty, 1)]))
    );
    let plan = bind(
        "SELECT (amount + 9223372036854775807) + 1 FROM orders WHERE 0 > amount",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let rows = [-1, 0].map(|v| {
        (
            Row::new(&input, vec![Value::Text("A".into()), Value::BigInt(v)]).unwrap(),
            1,
        )
    });
    let expected = Row::new(plan.schema(), vec![Value::BigInt(i64::MAX)]).unwrap();
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), Vec::from(rows))])),
        Ok(BTreeMap::from([(expected, 1)]))
    );
}

#[test]
fn negative_integer_literals_keep_postgres_type_boundaries() {
    for sql in [
        "SELECT -1 FROM orders",
        "SELECT -2147483648 FROM orders",
        "SELECT amount FROM orders WHERE -1 = -1",
        "SELECT amount FROM orders WHERE amount > -9223372036854775809",
        "SELECT amount FROM orders WHERE amount > -(-1)",
        "SELECT amount FROM orders WHERE amount > -amount",
        "SELECT amount FROM orders WHERE amount > -1.5",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    let input = schema();
    for (sql, expected) in [
        ("SELECT -2147483649 FROM orders", -2_147_483_649),
        ("SELECT -(9223372036854775808) FROM orders", i64::MIN),
        ("SELECT amount + (-5) FROM orders", -3),
        ("SELECT 2147483648 + (-2147483648) + 1 FROM orders", 1),
    ] {
        let plan = bind(sql, "orders", RelationId(7), input.clone()).unwrap();
        let sources = BTreeMap::from([(
            RelationId(7),
            vec![(
                Row::new(&input, vec![Value::Text("A".into()), Value::BigInt(2)]).unwrap(),
                1,
            )],
        )]);
        let want = BTreeMap::from([(
            Row::new(plan.schema(), vec![Value::BigInt(expected)]).unwrap(),
            1,
        )]);
        assert_eq!(evaluate(&plan, &sources), Ok(want), "{sql}");
    }
}

#[test]
fn names_and_checked_numeric_expression_are_preserved() {
    let input = schema();
    let plan = bind(
        "SELECT AMOUNT + 1 FROM orders WHERE amount > 0",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let sources = BTreeMap::from([(
        RelationId(7),
        vec![(
            Row::new(
                &input,
                vec![Value::Text("A".into()), Value::BigInt(i64::MAX)],
            )
            .unwrap(),
            1,
        )],
    )]);
    assert_eq!(evaluate(&plan, &sources), Err(EvaluationError::Overflow));
    assert_eq!(
        bind(
            "SELECT \"AMOUNT\" FROM orders",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::UnknownField("AMOUNT".into()))
    );
}

#[test]
fn same_typed_fields_bind_by_name_not_position() {
    let input = Schema::new(vec![
        Field {
            id: FieldId(5),
            name: "first".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(6),
            name: "second".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let plan = bind(
        "SELECT second FROM orders",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let row = Row::new(&input, vec![Value::BigInt(11), Value::BigInt(29)]).unwrap();
    let sources = BTreeMap::from([(RelationId(7), vec![(row, 1)])]);
    let expected = BTreeMap::from([(Row::new(plan.schema(), vec![Value::BigInt(29)]).unwrap(), 1)]);
    assert_eq!(evaluate(&plan, &sources), Ok(expected));
}

#[test]
fn parenthesized_column_keeps_its_name() {
    let plan = bind(
        "SELECT ((region)) FROM orders",
        "orders",
        RelationId(7),
        schema(),
    )
    .unwrap();
    assert_eq!(plan.schema().fields()[0].name, "region");
}

#[test]
fn deeply_nested_input_is_rejected_before_parsing() {
    let sql = format!("SELECT amount{} FROM orders", " + 1".repeat(5000));
    let result = std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || bind(&sql, "orders", RelationId(7), schema()))
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(result, Err(BindError::ResourceLimit));
}

#[test]
fn overlength_identifiers_are_rejected() {
    let long = "a".repeat(64);
    for sql in [
        format!("SELECT {long} FROM orders"),
        format!("SELECT \"{long}\" FROM orders"),
        format!("SELECT amount AS {long} FROM orders"),
        format!("SELECT amount AS \"{long}\" FROM orders"),
        format!("SELECT amount FROM {long}"),
    ] {
        assert_eq!(
            bind(&sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
}

#[test]
fn qualified_names_resolve_only_to_the_visible_relation() {
    let input = schema();
    let input_rows = vec![
        (
            Row::new(&input, vec![Value::Text("A".into()), Value::BigInt(2)]).unwrap(),
            2,
        ),
        (
            Row::new(&input, vec![Value::Text("B".into()), Value::Null]).unwrap(),
            1,
        ),
    ];
    let cases = [
        "SELECT orders.region, (orders.amount) FROM orders WHERE orders.amount > 0",
        "SELECT o.region, (o.amount) FROM orders AS o WHERE o.amount > 0",
        "SELECT O.region, (O.amount) FROM orders o WHERE o.amount > 0",
        "SELECT \"O\".region, (\"O\".amount) FROM orders AS \"O\" WHERE \"O\".amount > 0",
    ];
    for sql in cases {
        let plan = bind(sql, "orders", RelationId(7), input.clone()).unwrap();
        assert_eq!(plan.schema().fields()[0].name, "region");
        assert_eq!(plan.schema().fields()[1].name, "amount");
        let expected = BTreeMap::from([(
            Row::new(
                plan.schema(),
                vec![Value::Text("A".into()), Value::BigInt(2)],
            )
            .unwrap(),
            2,
        )]);
        assert_eq!(
            evaluate(
                &plan,
                &BTreeMap::from([(RelationId(7), input_rows.clone())])
            ),
            Ok(expected),
            "{sql}"
        );
    }
    for sql in [
        "SELECT orders.amount FROM orders AS o",
        "SELECT x.amount FROM orders AS o",
        "SELECT o.amount FROM orders AS \"O\"",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), input.clone()),
            Err(BindError::UnknownRelation),
            "{sql}"
        );
    }
    for sql in [
        "SELECT orders.o.amount FROM orders AS o",
        "SELECT o.amount FROM orders AS o(x)",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), input.clone()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    assert_eq!(
        bind(
            "SELECT o.amount FROM orders AS 'o'",
            "orders",
            RelationId(7),
            input.clone()
        ),
        Err(BindError::InvalidSql)
    );
    assert_eq!(
        bind(
            "SELECT o.missing FROM orders AS o",
            "orders",
            RelationId(7),
            input
        ),
        Err(BindError::UnknownField("missing".into()))
    );
}

fn evaluate(
    plan: &rock_algebra::Plan,
    sources: &rock_algebra::Sources,
) -> Result<rock_algebra::Bag, rock_algebra::EvaluationError> {
    rock_algebra::evaluate(
        plan,
        sources,
        rock_algebra::ReferenceLimits {
            work: 10_000_000,
            rows: 100_000,
            bytes: 100_000_000,
        },
    )
}

#[test]
fn narrow_integer_columns_bind_without_implicit_arithmetic_or_coercion() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: ty,
            nullable: false,
        }])
        .unwrap();
        for sql in [
            "SELECT n FROM t",
            "SELECT n FROM t WHERE n = n",
            "SELECT COUNT(*) FROM t WHERE n = n",
            "SELECT n, COUNT(*) FROM t GROUP BY n",
        ] {
            assert!(
                bind(sql, "t", RelationId(1), schema.clone()).is_ok(),
                "{sql}"
            );
        }
        for sql in [
            "SELECT n + 1 FROM t",
            "SELECT n FROM t WHERE n = 1",
            "SELECT n FROM t WHERE n > n",
        ] {
            assert!(
                bind(sql, "t", RelationId(1), schema.clone()).is_err(),
                "{sql}"
            );
        }
        let with_bigint = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "n".into(),
                data_type: ty,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
        ])
        .unwrap();
        assert!(bind("SELECT SUM(v) FROM t", "t", RelationId(1), with_bigint).is_ok());
        let decimal_type = rock_core::decimal::DecimalType::new(8, 2).unwrap();
        let with_decimal = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "n".into(),
                data_type: ty,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: LogicalType::Decimal(decimal_type),
                nullable: true,
            },
        ])
        .unwrap();
        let plan = bind(
            "SELECT SUM(v) FROM t",
            "t",
            RelationId(1),
            with_decimal.clone(),
        )
        .unwrap();
        let value = rock_core::decimal::Decimal::new(decimal_type, 123).unwrap();
        let input = Row::new(&with_decimal, vec![Value::Null, Value::Decimal(value)]).unwrap();
        let bag = evaluate(&plan, &BTreeMap::from([(RelationId(1), vec![(input, 2)])])).unwrap();
        assert_eq!(bag.len(), 1);
        let (result, weight) = bag.iter().next().unwrap();
        assert_eq!(*weight, 1);
        let [Value::Numeric(value)] = result.values() else {
            panic!("expected NUMERIC")
        };
        assert_eq!(value.to_string(), "2.46");
        assert_eq!(value.scale(), 2);
    }
}

#[test]
fn count_queries_bind_grouping_nulls_and_projection_order() {
    let input = Schema::new(vec![
        Field {
            id: FieldId(0),
            name: "region".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(1),
            name: "amount".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "other".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let source = vec![
        (
            Row::new(
                &input,
                vec![Value::Text("A".into()), Value::BigInt(1), Value::Null],
            )
            .unwrap(),
            2,
        ),
        (
            Row::new(
                &input,
                vec![Value::Text("A".into()), Value::Null, Value::BigInt(9)],
            )
            .unwrap(),
            1,
        ),
        (
            Row::new(&input, vec![Value::Null, Value::Null, Value::BigInt(8)]).unwrap(),
            1,
        ),
    ];
    let cases = [
        (
            "SELECT COUNT(*) FROM orders",
            vec![(vec![Value::BigInt(4)], 1)],
        ),
        (
            "SELECT COUNT(o.amount) AS n, o.region FROM orders o GROUP BY o.region",
            vec![
                (vec![Value::BigInt(2), Value::Text("A".into())], 1),
                (vec![Value::BigInt(0), Value::Null], 1),
            ],
        ),
        (
            "SELECT COUNT(*) FROM orders GROUP BY region",
            vec![(vec![Value::BigInt(3)], 1), (vec![Value::BigInt(1)], 1)],
        ),
        (
            "SELECT COUNT(*) FROM orders WHERE amount > 0",
            vec![(vec![Value::BigInt(2)], 1)],
        ),
    ];
    for (sql, raw) in cases {
        let plan = bind(sql, "orders", RelationId(7), input.clone()).unwrap();
        let expected = raw
            .into_iter()
            .map(|(values, weight)| (Row::new(plan.schema(), values).unwrap(), weight))
            .collect();
        assert_eq!(
            evaluate(&plan, &BTreeMap::from([(RelationId(7), source.clone())])),
            Ok(expected),
            "{sql}"
        );
    }
    let plan = bind(
        "SELECT COUNT(*) FROM orders",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    assert_eq!(plan.schema().fields()[0].name, "count");
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), vec![])])),
        Ok(BTreeMap::from([(
            Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap(),
            1
        )]))
    );
    let plan = bind(
        "SELECT COUNT(*) FROM orders GROUP BY region",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), vec![])])),
        Ok(BTreeMap::new())
    );
    let ties = vec![(source[0].0.clone(), 1), (source[2].0.clone(), 1)];
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), ties)])),
        Ok(BTreeMap::from([(
            Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap(),
            2
        )]))
    );
}

#[test]
fn count_rejects_unsupported_forms_before_lowering() {
    for sql in [
        "SELECT COUNT(DISTINCT amount) FROM orders",
        "SELECT COUNT(ALL amount) FROM orders",
        "SELECT COUNT() FROM orders",
        "SELECT COUNT(region, amount) FROM orders",
        "SELECT COUNT(*) FILTER (WHERE amount > 0) FROM orders",
        "SELECT COUNT(*) OVER () FROM orders",
        "SELECT COUNT(*) FROM orders GROUP BY 1",
        "SELECT COUNT(*) FROM orders GROUP BY region, region",
        "SELECT COUNT(*) FROM orders GROUP BY ROLLUP(region)",
        "SELECT region FROM orders GROUP BY ()",
        "SELECT COUNT(*) FROM orders GROUP BY GROUPING SETS (())",
        "SELECT region, COUNT(*) FROM orders",
        "SELECT amount, COUNT(*) FROM orders GROUP BY region",
        "SELECT COUNT(*) FROM orders HAVING COUNT(*) > 0",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    assert_eq!(
        bind(
            "SELECT COUNT(orders.amount) FROM orders AS o",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::UnknownRelation)
    );
}

#[test]
fn derived_numeric_input_is_not_sql_bindable() {
    let numeric = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Numeric,
        nullable: true,
    }])
    .unwrap();
    assert_eq!(
        bind(
            "SELECT v FROM orders",
            "orders",
            RelationId(7),
            numeric.clone()
        ),
        Err(BindError::Unsupported)
    );
    let relations = [
        rock_sql::Relation {
            name: "orders",
            id: RelationId(7),
            schema: &numeric,
        },
        rock_sql::Relation {
            name: "other",
            id: RelationId(8),
            schema: &numeric,
        },
    ];
    assert_eq!(
        rock_sql::bind_join(
            "SELECT o.v FROM orders o JOIN other x ON o.v = x.v",
            &relations
        ),
        Err(BindError::Unsupported)
    );
}

#[test]
fn bigint_sum_binds_raw_grouped_and_empty_results() {
    use rock_core::NumericInteger;
    let s = schema();
    let plan = bind(
        "SELECT SUM(o.amount) AS total, o.region FROM orders AS o GROUP BY o.region",
        "orders",
        RelationId(7),
        s.clone(),
    )
    .unwrap();
    assert_eq!(plan.schema().fields()[0].name, "total");
    assert_eq!(plan.schema().fields()[0].data_type, LogicalType::Numeric);
    let a = Row::new(&s, vec![Value::Text("A".into()), Value::BigInt(7)]).unwrap();
    let a_null = Row::new(&s, vec![Value::Text("A".into()), Value::Null]).unwrap();
    let b = Row::new(&s, vec![Value::Text("B".into()), Value::Null]).unwrap();
    let sources = BTreeMap::from([(RelationId(7), vec![(a, 2), (a_null, 3), (b, 1)])]);
    let expected = BTreeMap::from([
        (
            Row::new(
                plan.schema(),
                vec![
                    Value::Numeric(NumericInteger::from(14).into()),
                    Value::Text("A".into()),
                ],
            )
            .unwrap(),
            1,
        ),
        (
            Row::new(plan.schema(), vec![Value::Null, Value::Text("B".into())]).unwrap(),
            1,
        ),
    ]);
    assert_eq!(evaluate(&plan, &sources), Ok(expected));
    let empty = bind("SELECT SUM(amount) FROM orders", "orders", RelationId(7), s).unwrap();
    assert_eq!(empty.schema().fields()[0].name, "sum");
    assert_eq!(
        evaluate(&empty, &BTreeMap::from([(RelationId(7), vec![])])),
        Ok(BTreeMap::from([(
            Row::new(empty.schema(), vec![Value::Null]).unwrap(),
            1
        )]))
    );
}

#[test]
fn sum_and_avg_require_bigint_context_for_small_literals() {
    for sql in [
        "SELECT SUM(1) FROM orders",
        "SELECT SUM((2147483647)) FROM orders",
        "SELECT SUM(-2147483648) FROM orders",
        "SELECT AVG(-(1)) FROM orders",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    for sql in [
        "SELECT SUM(2147483648) FROM orders",
        "SELECT SUM(-2147483649) FROM orders",
        "SELECT SUM(amount + 1) FROM orders",
        "SELECT AVG(1 + amount) FROM orders",
    ] {
        let plan = bind(sql, "orders", RelationId(7), schema()).unwrap();
        assert_eq!(
            plan.schema().fields()[0].data_type,
            LogicalType::Numeric,
            "{sql}"
        );
    }
}

#[test]
fn sum_rejects_unsupported_forms_and_non_bigint() {
    for sql in [
        "SELECT SUM(*) FROM orders",
        "SELECT SUM(DISTINCT amount) FROM orders",
        "SELECT SUM(ALL amount) FROM orders",
        "SELECT SUM(amount) FILTER (WHERE amount > 0) FROM orders",
        "SELECT SUM(amount) OVER () FROM orders",
        "SELECT region, SUM(amount) FROM orders",
        "SELECT SUM(amount) FROM orders GROUP BY region, region",
        "SELECT mystery(missing) FROM orders",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    let paired = bind(
        "SELECT SUM(amount), COUNT(*) FROM orders",
        "orders",
        RelationId(7),
        schema(),
    )
    .unwrap();
    assert_eq!(
        evaluate(&paired, &BTreeMap::from([(RelationId(7), vec![])])),
        Ok(BTreeMap::from([(
            Row::new(paired.schema(), vec![Value::Null, Value::BigInt(0)]).unwrap(),
            1
        )]))
    );
    assert_eq!(
        bind(
            "SELECT SUM(region) FROM orders",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::InvalidPlan(
            rock_algebra::PlanError::WrongExpressionType
        ))
    );
}

#[test]
fn sum_binds_declared_decimal_with_exact_display_scale() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(8, 2).unwrap();
    let input = Schema::new(vec![Field {
        id: FieldId(1),
        name: "amount".into(),
        data_type: LogicalType::Decimal(ty),
        nullable: true,
    }])
    .unwrap();
    let plan = bind(
        "SELECT SUM(amount) FROM orders",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let row = Row::new(&input, vec![Value::Decimal(Decimal::new(ty, 123).unwrap())]).unwrap();
    let result = evaluate(&plan, &BTreeMap::from([(RelationId(7), vec![(row, 2)])])).unwrap();
    let (row, weight) = result.iter().next().unwrap();
    assert_eq!(*weight, 1);
    let [Value::Numeric(value)] = row.values() else {
        panic!("NUMERIC result")
    };
    assert_eq!(value.scale(), 2);
    assert_eq!(value.to_string(), "2.46");
}

#[test]
fn decimal_sum_grouped_raw_results_and_unsupported_forms() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(8, 2).unwrap();
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let plan = bind(
        "SELECT SUM(o.v) AS total, o.g FROM orders o GROUP BY o.g",
        "orders",
        RelationId(7),
        input.clone(),
    )
    .unwrap();
    let row = |g: Option<&str>, v: Option<i128>| {
        Row::new(
            &input,
            vec![
                g.map_or(Value::Null, |g| Value::Text(g.into())),
                v.map_or(Value::Null, |v| {
                    Value::Decimal(Decimal::new(ty, v).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let bag = evaluate(
        &plan,
        &BTreeMap::from([(
            RelationId(7),
            vec![(row(Some("a"), Some(123)), 2), (row(None, None), 1)],
        )]),
    )
    .unwrap();
    assert_eq!(bag.len(), 2);
    for (row, weight) in bag {
        assert_eq!(weight, 1);
        match row.values() {
            [Value::Numeric(v), Value::Text(g)] => {
                assert_eq!(g, "a");
                assert_eq!(v.scale(), 2);
                assert_eq!(v.to_string(), "2.46");
            }
            [Value::Null, Value::Null] => (),
            _ => panic!("unexpected decimal SUM group"),
        }
    }
    assert!(
        bind(
            "SELECT SUM(v) FROM orders WHERE v = v",
            "orders",
            RelationId(7),
            input.clone()
        )
        .is_ok()
    );
    for sql in [
        "SELECT SUM(v + 1) FROM orders",
        "SELECT SUM(DISTINCT v) FROM orders",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), input.clone()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
}

#[test]
fn count_expressions_bind_but_unsupported_forms_remain_closed() {
    for sql in [
        "SELECT COUNT(amount + 1) FROM orders",
        "SELECT region, COUNT(amount > 0) FROM orders WHERE amount > 0 GROUP BY region",
        "SELECT COUNT(1) FROM orders",
    ] {
        assert!(
            bind(sql, "orders", RelationId(7), schema()).is_ok(),
            "{sql}"
        );
    }
    assert!(matches!(
        bind(
            "SELECT COUNT(missing + 1) FROM orders",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::UnknownField(_))
    ));
    assert_eq!(
        bind(
            "SELECT COUNT(orders.amount + 1) FROM orders AS o",
            "orders",
            RelationId(7),
            schema()
        ),
        Err(BindError::UnknownRelation)
    );
    for sql in [
        "SELECT COUNT(DISTINCT amount + 1) FROM orders",
        "SELECT COUNT(amount + 1) FILTER (WHERE amount > 0) FROM orders",
    ] {
        assert_eq!(
            bind(sql, "orders", RelationId(7), schema()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
}

#[test]
fn decimal_avg_sql_binding_preserves_projection_and_alias() {
    use rock_core::decimal::DecimalType;
    let input = Schema::new(vec![Field {
        id: FieldId(11),
        name: "amount".into(),
        data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    let p = bind(
        "SELECT AVG(amount) AS mean FROM orders",
        "orders",
        RelationId(7),
        input,
    )
    .unwrap();
    assert_eq!(p.schema().fields()[0].name, "mean");
    assert!(
        matches!(p.node(), rock_algebra::Node::Project { input, .. } if matches!(input.node(), rock_algebra::Node::AvgDecimal { .. }))
    );
}

#[test]
fn decimal_ordering_with_sql_literals_stays_unsupported() {
    use rock_core::decimal::DecimalType;
    let input = Schema::new(vec![Field {
        id: FieldId(1),
        name: "amount".into(),
        data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    for sql in [
        "SELECT amount FROM items WHERE amount > 1",
        "SELECT amount FROM items WHERE amount > 1.20",
    ] {
        assert!(
            bind(sql, "items", RelationId(1), input.clone()).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn decimal_cast_modifiers_reject_negative_scales_and_long_suffixes() {
    use rock_core::decimal::DecimalType;
    let input = Schema::new(vec![Field {
        id: FieldId(1),
        name: "amount".into(),
        data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    let positive = bind(
        "SELECT CAST(amount AS NUMERIC(4, 1)) FROM items",
        "items",
        RelationId(1),
        input.clone(),
    )
    .unwrap();
    assert_eq!(
        positive.schema().fields()[0].data_type,
        LogicalType::Decimal(DecimalType::new(4, 1).unwrap())
    );
    let postfix = bind(
        r#"SELECT amount::DECIMAL(4,1) AS "2L" FROM items"#,
        "items",
        RelationId(1),
        input.clone(),
    )
    .unwrap();
    assert_eq!(postfix.schema().fields()[0].name, "2L");
    assert_eq!(
        postfix.schema().fields()[0].data_type,
        positive.schema().fields()[0].data_type
    );
    for sql in [
        "SELECT CAST(amount AS NUMERIC(3L,2)) FROM items",
        "SELECT amount::DECIMAL(3,2L) FROM items",
        "SELECT COUNT(amount::numeric(3L,2)) FROM items",
        "SELECT CAST(amount AS NUMERIC(4, -1)) FROM items",
        "SELECT amount::NUMERIC(4, -1) FROM items",
    ] {
        assert_eq!(
            bind(sql, "items", RelationId(1), input.clone()),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
}

#[test]
fn union_all_and_derived_count_bind_with_positional_aliases() {
    use rock_algebra::Node;
    let p = bind(
        "SELECT region AS v FROM orders UNION ALL SELECT region AS ignored FROM orders",
        "orders",
        RelationId(7),
        schema(),
    )
    .unwrap();
    assert_eq!(p.schema().fields()[0].name, "v");
    assert!(matches!(p.node(), Node::UnionAll { .. }));
    let p = bind("SELECT COUNT(u.v) AS n FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount AS ignored FROM orders) AS u", "orders", RelationId(7), schema()).unwrap();
    assert_eq!(p.schema().fields()[0].name, "n");
    assert!(
        matches!(p.node(), Node::Project { input, .. } if matches!(input.node(), Node::Count { input, .. } if matches!(input.node(), Node::UnionAll { .. })))
    );
}

#[test]
fn bare_postgres_context_expressions_cannot_capture_column_aliases() {
    let input = schema();
    let row = Row::new(&input, vec![Value::Text("A".into()), Value::Null]).unwrap();
    let sources = BTreeMap::from([(RelationId(7), vec![(row, 1)])]);
    for name in [
        "current_role",
        "current_schema",
        "system_user",
        "current_user",
        "session_user",
        "user",
        "current_catalog",
        "current_date",
        "current_time",
        "current_timestamp",
        "localtime",
        "localtimestamp",
    ] {
        let count = |arg: &str| {
            let sql = format!(
                "SELECT COUNT({arg}) FROM (SELECT amount AS \"{name}\" FROM orders UNION ALL SELECT amount FROM orders) d"
            );
            bind(&sql, "orders", RelationId(7), input.clone())
        };
        assert_eq!(count(name), Err(BindError::Unsupported), "{name}");
        for column in [format!("\"{name}\""), format!("d.{name}")] {
            let plan = count(&column).unwrap();
            let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
            assert_eq!(
                evaluate(&plan, &sources),
                Ok(BTreeMap::from([(zero, 1)])),
                "{column}"
            );
        }
    }
}

#[test]
fn union_rejects_unsupported_sets_derived_forms_and_wrong_qualifiers() {
    for sql in [
        "SELECT region FROM orders UNION SELECT region FROM orders",
        "SELECT region FROM orders EXCEPT SELECT region FROM orders",
        "SELECT region FROM orders UNION ALL SELECT amount FROM orders",
        "SELECT region FROM orders UNION ALL SELECT region FROM orders UNION ALL SELECT region FROM orders",
        "SELECT region FROM orders UNION ALL SELECT region FROM other",
        "SELECT COUNT(w.v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u",
        "SELECT COUNT(v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders LIMIT 1) u",
    ] {
        assert!(
            bind(sql, "orders", RelationId(7), schema()).is_err(),
            "{sql}"
        );
    }
    for sql in [
        "SELECT u.v FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u GROUP BY u.v",
        "SELECT SUM(u.v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u",
        "SELECT SUM(u.v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE u.v>0",
        "SELECT AVG(u.v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE u.v>0",
        "SELECT COUNT(DISTINCT u.v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE u.v>0",
        "SELECT COUNT(*) FILTER (WHERE u.v>1) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE u.v>0",
        "SELECT COUNT(u.v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE u.v>0 GROUP BY u.v+1",
        "SELECT COUNT(t.x) FROM (SELECT u.v AS x FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u) t WHERE t.x>0",
        "SELECT u.v FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders UNION ALL SELECT amount FROM orders) u",
        "SELECT w.v FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u",
        "SELECT u.v FROM (SELECT amount AS v FROM orders) u",
    ] {
        assert!(
            bind(sql, "orders", RelationId(7), schema()).is_err(),
            "{sql}"
        );
    }
    let source = schema();
    let plan = bind(
        "SELECT v FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u",
        "orders",
        RelationId(7),
        source.clone(),
    )
    .unwrap();
    let row = Row::new(&source, vec![Value::Text("A".into()), Value::BigInt(4)]).unwrap();
    let result = Row::new(plan.schema(), vec![Value::BigInt(4)]).unwrap();
    assert_eq!(
        evaluate(
            &plan,
            &BTreeMap::from([(RelationId(7), vec![(row.clone(), 1)])])
        ),
        Ok(BTreeMap::from([(result, 2)]))
    );
    let count = bind("SELECT COUNT(v) FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE v > 0", "orders", RelationId(7), source.clone()).unwrap();
    let count_result = Row::new(count.schema(), vec![Value::BigInt(2)]).unwrap();
    assert_eq!(
        evaluate(
            &count,
            &BTreeMap::from([(RelationId(7), vec![(row.clone(), 1)])])
        ),
        Ok(BTreeMap::from([(count_result, 1)]))
    );
    for (sql, expected) in [
        (
            "SELECT u.v+1 FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u",
            5,
        ),
        (
            "SELECT u.v FROM (SELECT amount AS v FROM orders UNION ALL SELECT amount FROM orders) u WHERE u.v>0",
            4,
        ),
    ] {
        let plan = bind(sql, "orders", RelationId(7), source.clone()).unwrap();
        let result = Row::new(plan.schema(), vec![Value::BigInt(expected)]).unwrap();
        assert_eq!(
            evaluate(
                &plan,
                &BTreeMap::from([(RelationId(7), vec![(row.clone(), 1)])])
            ),
            Ok(BTreeMap::from([(result, 2)]))
        );
    }
}

#[test]
fn distinct_union_catalog_reuses_aliases_and_widens_nullability() {
    use rock_algebra::Node;
    use rock_sql::{Relation, bind_relations};
    let left = Schema::new(vec![Field {
        id: FieldId(1),
        name: "a".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let right = Schema::new(vec![Field {
        id: FieldId(1),
        name: "b".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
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
    let sql = "SELECT x.a AS v FROM l x UNION ALL SELECT y.b AS ignored FROM r y";
    let p = bind_relations(sql, &relations).unwrap();
    assert!(matches!(p.node(), Node::UnionAll { .. }));
    assert_eq!(p.schema().fields()[0].name, "v");
    assert!(p.schema().fields()[0].nullable);
    let count = "SELECT COUNT(u.v) FROM (SELECT x.a AS v FROM l x UNION ALL SELECT y.b FROM r y) u";
    assert!(bind_relations(count, &relations).is_ok());
    let duplicate_ids = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &right,
        },
    ];
    assert_eq!(
        bind_relations(sql, &duplicate_ids),
        Err(BindError::Unsupported)
    );
    let duplicate_names = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "l",
            id: RelationId(2),
            schema: &right,
        },
    ];
    assert_eq!(
        bind_relations(sql, &duplicate_names),
        Err(BindError::Unsupported)
    );
    assert!(
        bind_relations(
            "SELECT x.a FROM l x UNION ALL SELECT x.b FROM r y",
            &relations
        )
        .is_err()
    );
}

#[test]
fn two_relation_catalog_prechecks_schema_backing_before_cloning() {
    use rock_sql::{Relation, bind_relations};
    let mut oversized_name = String::with_capacity(70_000);
    oversized_name.push('b');
    let oversized = Schema::new(vec![Field {
        id: FieldId(1),
        name: oversized_name,
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    assert!(oversized.allocated_bytes().unwrap() > 65_536);
    let normal = Schema::new(vec![Field {
        id: FieldId(1),
        name: "a".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let catalog = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &normal,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &oversized,
        },
    ];
    // Admission checks the complete supplied catalog, even an unused schema.
    let self_join = "SELECT COUNT(*) FROM l x JOIN l y ON x.a = y.a";
    assert_eq!(
        rock_sql::bind_join(self_join, &catalog),
        Err(BindError::ResourceLimit)
    );
    assert_eq!(
        bind_relations("SELECT a FROM l", &catalog),
        Err(BindError::ResourceLimit)
    );
    assert_eq!(
        bind_relations("SELECT a FROM l UNION ALL SELECT b FROM r", &catalog),
        Err(BindError::ResourceLimit)
    );
    // Single-source binding also rejects oversized backing before its source clone.
    assert_eq!(
        bind("SELECT b FROM r", "r", RelationId(2), oversized),
        Err(BindError::ResourceLimit)
    );
    let mut bounded_name = String::with_capacity(64_000);
    bounded_name.push('b');
    let bounded = Schema::new(vec![Field {
        id: FieldId(1),
        name: bounded_name,
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    assert!(bounded.allocated_bytes().unwrap() <= 65_536);
    let bounded_catalog = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &normal,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &bounded,
        },
    ];
    assert!(rock_sql::bind_join(self_join, &bounded_catalog).is_ok());
    assert!(
        bind_relations(
            "SELECT a FROM l UNION ALL SELECT b FROM r",
            &bounded_catalog
        )
        .is_ok()
    );
}
