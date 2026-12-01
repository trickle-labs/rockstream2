//! P1.2 complete-snapshot COUNT reference; independent raw expectations.
use rock_algebra::{EvaluationError, Expr, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "group".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(group: Option<&str>, value: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            group.map_or(Value::Null, |s| Value::Text(s.into())),
            value.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn count(grouped: bool, expr: Option<Expr>) -> Plan {
    Plan::count(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        expr,
        FieldId(3),
        "n".into(),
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
fn expected(plan: &Plan, values: Vec<Value>) -> Row {
    Row::new(plan.schema(), values).unwrap()
}

#[test]
fn decimal_groups_and_counted_values_preserve_nulls_and_weights() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(3, 5).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "x".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let decimal = |coefficient| Value::Decimal(Decimal::new(ty, coefficient).unwrap());
    let row = |group, value| Row::new(&schema, vec![group, value]).unwrap();
    let plan = Plan::count(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let sources = Sources::from([(
        RelationId(1),
        vec![
            (row(decimal(12), decimal(-3)), 2),
            (row(decimal(12), Value::Null), 3),
            (row(Value::Null, Value::Null), 4),
            (row(Value::Null, decimal(7)), 1),
        ],
    )]);
    assert_eq!(
        evaluate(&plan, &sources, limits()),
        Ok(BTreeMap::from([
            (expected(&plan, vec![decimal(12), Value::BigInt(2)]), 1),
            (expected(&plan, vec![Value::Null, Value::BigInt(1)]), 1),
        ]))
    );
}

#[test]
fn empty_and_all_null_have_distinct_grouped_and_ungrouped_results() {
    let empty = Sources::from([(RelationId(1), vec![])]);
    for expr in [None, Some(Expr::Column(FieldId(2)))] {
        let ungrouped = count(false, expr.clone());
        assert_eq!(
            evaluate(&ungrouped, &empty, limits()),
            Ok(BTreeMap::from([(
                expected(&ungrouped, vec![Value::BigInt(0)]),
                1
            )]))
        );
        let grouped = count(true, expr);
        assert_eq!(evaluate(&grouped, &empty, limits()), Ok(BTreeMap::new()));
    }
    let input = Sources::from([(
        RelationId(1),
        vec![(row(Some("A"), None), 3), (row(None, None), 2)],
    )]);
    let plan = count(true, Some(Expr::Column(FieldId(2))));
    let result = BTreeMap::from([
        (
            expected(&plan, vec![Value::Text("A".into()), Value::BigInt(0)]),
            1,
        ),
        (expected(&plan, vec![Value::Null, Value::BigInt(0)]), 1),
    ]);
    assert_eq!(evaluate(&plan, &input, limits()), Ok(result));
}

#[test]
fn counts_weights_per_group_and_snapshot_after_retraction() {
    let star = count(true, None);
    let nonnull = count(true, Some(Expr::Column(FieldId(2))));
    let first = Sources::from([(
        RelationId(1),
        vec![
            (row(Some("A"), Some(7)), 2),
            (row(Some("A"), None), 3),
            (row(None, Some(9)), 1),
        ],
    )]);
    for (plan, a) in [(&star, 5), (&nonnull, 2)] {
        let result = BTreeMap::from([
            (
                expected(plan, vec![Value::Text("A".into()), Value::BigInt(a)]),
                1,
            ),
            (expected(plan, vec![Value::Null, Value::BigInt(1)]), 1),
        ]);
        assert_eq!(evaluate(plan, &first, limits()), Ok(result));
    }
    let after = Sources::from([(RelationId(1), vec![(row(Some("A"), None), 2)])]);
    assert_eq!(
        evaluate(&nonnull, &after, limits()),
        Ok(BTreeMap::from([(
            expected(&nonnull, vec![Value::Text("A".into()), Value::BigInt(0)]),
            1
        )]))
    );
    assert_eq!(
        evaluate(&star, &after, limits()),
        Ok(BTreeMap::from([(
            expected(&star, vec![Value::Text("A".into()), Value::BigInt(2)]),
            1
        )]))
    );
}

#[test]
fn validates_fields_count_overflow_and_resource_limits() {
    let input = || Plan::source(RelationId(1), schema());
    assert_eq!(
        Plan::count(input(), vec![FieldId(99)], None, FieldId(3), "n".into()),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    assert_eq!(
        Plan::count(input(), vec![FieldId(1)], None, FieldId(1), "n".into()),
        Err(PlanError::DuplicateOutput(FieldId(1)))
    );
    assert_eq!(
        Plan::count(
            input(),
            vec![],
            Some(Expr::Column(FieldId(99))),
            FieldId(3),
            "n".into()
        ),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    let plan = count(false, None);
    let maximum = Sources::from([(RelationId(1), vec![(row(Some("A"), Some(1)), i64::MAX)])]);
    assert_eq!(
        evaluate(&plan, &maximum, limits()),
        Ok(BTreeMap::from([(
            expected(&plan, vec![Value::BigInt(i64::MAX)]),
            1
        )]))
    );
    let overflow = Sources::from([(
        RelationId(1),
        vec![
            (row(Some("A"), Some(1)), i64::MAX),
            (row(Some("B"), Some(2)), 1),
        ],
    )]);
    assert_eq!(
        evaluate(&plan, &overflow, limits()),
        Err(EvaluationError::Overflow)
    );
    let empty = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(
        evaluate(
            &plan,
            &empty,
            ReferenceLimits {
                work: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::WorkLimit)
    );
    assert_eq!(
        evaluate(
            &plan,
            &empty,
            ReferenceLimits {
                rows: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::RowLimit)
    );
    assert_eq!(
        evaluate(
            &plan,
            &empty,
            ReferenceLimits {
                bytes: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::ByteLimit)
    );
}

#[test]
fn expression_errors_remain_observable() {
    let expr = Expr::Add(
        Box::new(Expr::Column(FieldId(2))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let plan = count(false, Some(expr));
    let source = Sources::from([(RelationId(1), vec![(row(Some("A"), Some(i64::MAX)), 1)])]);
    assert_eq!(
        evaluate(&plan, &source, limits()),
        Err(EvaluationError::Overflow)
    );
}

#[test]
fn count_over_join_preserves_bag_weights_and_checks_nested_sources() {
    let right_schema = Schema::new(vec![Field {
        id: FieldId(5),
        name: "group".into(),
        data_type: LogicalType::BinaryUtf8V1,
        nullable: true,
    }])
    .unwrap();
    let right_row = Row::new(&right_schema, vec![Value::Text("A".into())]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(5))],
    )
    .unwrap();
    let plan = Plan::count(
        join,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let sources = Sources::from([
        (
            RelationId(1),
            vec![(row(Some("A"), Some(7)), 2), (row(Some("A"), None), 1)],
        ),
        (RelationId(2), vec![(right_row, 3)]),
    ]);
    let expected = BTreeMap::from([(
        expected(&plan, vec![Value::Text("A".into()), Value::BigInt(6)]),
        1,
    )]);
    assert_eq!(evaluate(&plan, &sources, limits()), Ok(expected));

    let under_count = count(true, None);
    let conflicting = Plan::source(RelationId(1), right_schema);
    assert_eq!(
        Plan::inner_join(under_count, conflicting, vec![(FieldId(1), FieldId(5))]),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn narrow_integer_groups_keep_signed_values_and_null_distinct() {
    for (ty, min, max) in [
        (
            LogicalType::SmallInt,
            Value::SmallInt(i16::MIN),
            Value::SmallInt(i16::MAX),
        ),
        (
            LogicalType::Integer,
            Value::Integer(i32::MIN),
            Value::Integer(i32::MAX),
        ),
    ] {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: ty,
            nullable: true,
        }])
        .unwrap();
        let plan = Plan::count(
            Plan::source(RelationId(1), schema.clone()),
            vec![FieldId(1)],
            None,
            FieldId(2),
            "n".into(),
        )
        .unwrap();
        let input = [(&min, 2), (&max, 3), (&Value::Null, 4)]
            .map(|(v, weight)| (Row::new(&schema, vec![v.clone()]).unwrap(), weight));
        let result = BTreeMap::from([
            (expected(&plan, vec![min, Value::BigInt(2)]), 1),
            (expected(&plan, vec![max, Value::BigInt(3)]), 1),
            (expected(&plan, vec![Value::Null, Value::BigInt(4)]), 1),
        ]);
        assert_eq!(
            evaluate(
                &plan,
                &Sources::from([(RelationId(1), input.to_vec())]),
                limits()
            ),
            Ok(result)
        );
    }
}
