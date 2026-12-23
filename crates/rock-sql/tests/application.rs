use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_sql::{ApplicationQuery, BindError, Relation, bind_application, bind_ms140_application};

fn field(id: u64, name: &str, data_type: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    }
}

fn customer_schema() -> Schema {
    Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt, false),
        field(2, "region", LogicalType::BinaryUtf8V1, false),
    ])
    .unwrap()
}

fn order_schema() -> Schema {
    Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt, false),
        field(2, "customer_id", LogicalType::BigInt, false),
        field(
            3,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
            false,
        ),
    ])
    .unwrap()
}

fn relations<'a>(customers: &'a Schema, orders: &'a Schema) -> [Relation<'a>; 2] {
    [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: customers,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: orders,
        },
    ]
}

#[test]
fn admits_only_the_seven_fixed_application_queries() {
    let customers = customer_schema();
    let orders = order_schema();
    let relations = relations(&customers, &orders);
    let cases = [
        (
            ApplicationQuery::Left,
            "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id;",
            &["bigint", "text", "numeric"][..],
        ),
        (
            ApplicationQuery::NullableLeft,
            "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON NULLIF(c.customer_id, 0) = NULLIF(o.customer_id, 0);",
            &["bigint", "text", "numeric"][..],
        ),
        (
            ApplicationQuery::Distinct,
            "SELECT DISTINCT NULLIF(o.customer_id, 0) FROM orders o;",
            &["bigint"][..],
        ),
        (
            ApplicationQuery::Semi,
            "SELECT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0));",
            &["text"][..],
        ),
        (
            ApplicationQuery::Anti,
            "SELECT c.region FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0));",
            &["text"][..],
        ),
        (
            ApplicationQuery::Grouped,
            "SELECT NULLIF(o.customer_id, 0), MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o GROUP BY NULLIF(o.customer_id, 0);",
            &["bigint", "numeric", "numeric"][..],
        ),
        (
            ApplicationQuery::Scalar,
            "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o;",
            &["numeric", "numeric"][..],
        ),
    ];

    for (index, (query, sql, types)) in cases.into_iter().enumerate() {
        assert_eq!(query.id(), index as u8 + 1);
        assert_eq!(ApplicationQuery::from_id(query.id()), Some(query));
        assert_eq!(ApplicationQuery::from_ms140_id(query.id()), Some(query));
        assert_eq!(query.sql(), sql);
        assert_eq!(query.output_types(), types);
        assert_eq!(bind_application(sql, &relations), Ok(query));
        assert_eq!(bind_ms140_application(sql, &relations), Ok(query));
    }
    assert_eq!(ApplicationQuery::from_id(0), None);
    assert_eq!(ApplicationQuery::from_id(8), None);
    assert_eq!(ApplicationQuery::from_id(9), None);
    assert_eq!(ApplicationQuery::from_id(10), None);
    assert_eq!(ApplicationQuery::from_ms140_id(0), None);
    assert_eq!(ApplicationQuery::from_ms140_id(11), None);

    // Whitespace and a trailing terminator do not change the parsed fixed AST.
    assert_eq!(
        bind_application(
            " select c.region from customers c where exists ( select 1 from orders o where NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0) ) ",
            &relations,
        ),
        Ok(ApplicationQuery::Semi)
    );
}

#[test]
fn rejects_sql_that_changes_a_fixed_operator_or_adds_a_clause() {
    let customers = customer_schema();
    let orders = order_schema();
    let relations = relations(&customers, &orders);
    for sql in [
        "SELECT c.customer_id, c.region, o.amount FROM customers c JOIN orders o ON c.customer_id = o.customer_id",
        "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id AND o.order_id > 0",
        "SELECT DISTINCT ON (NULLIF(o.customer_id, 0)) NULLIF(o.customer_id, 0) FROM orders o",
        "SELECT DISTINCT NULLIF(o.customer_id, 1) FROM orders o",
        "SELECT c.region FROM customers c WHERE c.customer_id NOT IN (SELECT o.customer_id FROM orders o)",
        "SELECT c.region FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)",
        "SELECT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0)) AND c.customer_id > 0",
        "SELECT NULLIF(o.customer_id, 0), MIN(DISTINCT NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o GROUP BY NULLIF(o.customer_id, 0)",
        "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o WHERE o.order_id > 0",
        "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o ORDER BY 1",
        "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o LIMIT 1",
        "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o; SELECT 1",
    ] {
        assert_eq!(
            bind_application(sql, &relations),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
}

#[test]
fn rejects_all_even_when_the_parser_discards_it() {
    let customers = customer_schema();
    let orders = order_schema();
    let relations = relations(&customers, &orders);
    for sql in [
        "SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o LIMIT ALL;",
        "SELECT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0) LIMIT /* nested */ all)",
        "SELECT ALL MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o",
    ] {
        assert_eq!(
            bind_application(sql, &relations),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    let commented = format!("/* LIMIT ALL */ {}", ApplicationQuery::Scalar.sql());
    assert_eq!(
        bind_application(&commented, &relations),
        Ok(ApplicationQuery::Scalar)
    );
}

#[test]
fn rejects_a_catalog_that_is_not_the_ordered_w1g_schema() {
    let customers = customer_schema();
    let orders = order_schema();
    let sql = ApplicationQuery::Left.sql();
    let valid = relations(&customers, &orders);
    assert_eq!(bind_application(sql, &valid), Ok(ApplicationQuery::Left));

    let nullable_customer = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt, true),
        field(2, "region", LogicalType::BinaryUtf8V1, false),
    ])
    .unwrap();
    let wrong_region = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt, false),
        field(2, "region", LogicalType::BigInt, false),
    ])
    .unwrap();
    let wrong_amount = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt, false),
        field(2, "customer_id", LogicalType::BigInt, false),
        field(
            3,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 3).unwrap()),
            false,
        ),
    ])
    .unwrap();
    let reordered_orders = Schema::new(vec![
        field(2, "customer_id", LogicalType::BigInt, false),
        field(1, "order_id", LogicalType::BigInt, false),
        field(
            3,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
            false,
        ),
    ])
    .unwrap();

    assert!(bind_application(sql, &relations(&nullable_customer, &orders)).is_err());
    assert!(bind_application(sql, &relations(&wrong_region, &orders)).is_err());
    assert!(bind_application(sql, &relations(&customers, &wrong_amount)).is_err());
    assert!(bind_application(sql, &relations(&customers, &reordered_orders)).is_err());
    let reversed = [
        Relation {
            name: "orders",
            id: valid[1].id,
            schema: &orders,
        },
        Relation {
            name: "customers",
            id: valid[0].id,
            schema: &customers,
        },
    ];
    assert!(bind_application(sql, &reversed).is_err());

    let mut swapped = relations(&customers, &orders);
    swapped[0].id = RelationId(2);
    swapped[1].id = RelationId(1);
    assert!(bind_application(sql, &swapped).is_err());
    let same_id = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &customers,
        },
        Relation {
            name: "orders",
            id: RelationId(1),
            schema: &orders,
        },
    ];
    assert!(bind_application(sql, &same_id).is_err());
    assert!(bind_application(sql, &valid[..1]).is_err());
}

#[test]
fn admits_the_three_additional_ms140_application_queries() {
    let customers = customer_schema();
    let orders = order_schema();
    let relations = relations(&customers, &orders);
    let cases = [
        (
            ApplicationQuery::RegionalSales,
            include_str!("../../../fixtures/w1g/query.sql"),
            &["text", "bigint", "numeric"][..],
        ),
        (
            ApplicationQuery::RegionalAvg,
            "SELECT c.region, AVG(o.amount) FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region;",
            &["text", "numeric"][..],
        ),
        (
            ApplicationQuery::NotIn,
            "SELECT c.region FROM customers c WHERE NULLIF(c.customer_id,0) NOT IN (SELECT NULLIF(o.customer_id,0) FROM orders o)",
            &["text"][..],
        ),
    ];

    for (index, (query, sql, types)) in cases.into_iter().enumerate() {
        assert_eq!(query.id(), index as u8 + 8);
        assert_eq!(ApplicationQuery::from_ms140_id(query.id()), Some(query));
        assert_eq!(query.sql(), sql);
        assert_eq!(query.output_types(), types);
        assert_eq!(bind_ms140_application(sql, &relations), Ok(query));
        assert_eq!(
            bind_application(sql, &relations),
            Err(BindError::Unsupported)
        );
    }
}

#[test]
fn rejects_ms140_sql_changes_and_catalog_mismatches() {
    let customers = customer_schema();
    let orders = order_schema();
    let relations = relations(&customers, &orders);
    for sql in [
        "SELECT c.region, COUNT(*) AS order_count, MAX(o.amount) AS revenue FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region;",
        "SELECT c.region, AVG(o.amount) FROM customers c LEFT JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region;",
        "SELECT c.region FROM customers c WHERE NULLIF(c.customer_id,1) NOT IN (SELECT NULLIF(o.customer_id,0) FROM orders o)",
        "SELECT c.region FROM customers c WHERE NULLIF(c.customer_id,0) NOT IN (SELECT o.customer_id FROM orders o)",
    ] {
        assert_eq!(
            bind_ms140_application(sql, &relations),
            Err(BindError::Unsupported),
            "{sql}"
        );
    }
    assert_eq!(
        bind_ms140_application(ApplicationQuery::RegionalAvg.sql(), &relations[..1]),
        Err(BindError::Unsupported)
    );
}
