//! P1.2, #142. INV-01: independently specified complete-bag expectations for
//! typed source, filter and projection. The batch interpreter owns no engine
//! state. SQL binding, delta execution and full G1 operators remain uncovered.

use rock_algebra::{
    EvaluationError, Expr, Plan, PlanError, Projection, ReferenceLimits, Sources,
    evaluate_representations,
};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, RowError, Schema, Value};
use std::collections::BTreeMap;

#[test]
fn decimal_literals_require_matching_descriptor() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(3, 2).unwrap();
    let other = DecimalType::new(3, 1).unwrap();
    let input = Plan::source(RelationId(1), rock_core::Schema::new(vec![]).unwrap());
    let literal = |data_type| Expr::Literal {
        value: Value::Decimal(Decimal::new(ty, 12).unwrap()),
        data_type: LogicalType::Decimal(data_type),
    };
    let projection = |expr| {
        vec![Projection {
            id: FieldId(9),
            name: "d".into(),
            expr,
        }]
    };
    assert!(Plan::project(input.clone(), projection(literal(ty))).is_ok());
    assert_eq!(
        Plan::project(input.clone(), projection(literal(other))),
        Err(PlanError::InvalidLiteral)
    );
    assert!(
        Plan::filter(
            input,
            Expr::Equal(Box::new(literal(ty)), Box::new(literal(ty)))
        )
        .is_ok()
    );
}

fn source_schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "region".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}

fn source() -> Plan {
    Plan::source(RelationId(7), source_schema())
}

fn col(id: u64) -> Expr {
    Expr::Column(FieldId(id))
}

fn int(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}

fn plus(left: Expr, right: Expr) -> Expr {
    Expr::Add(Box::new(left), Box::new(right))
}

fn greater(left: Expr, right: Expr) -> Expr {
    Expr::Greater(Box::new(left), Box::new(right))
}

fn project(id: u64, expr: Expr) -> Projection {
    Projection {
        id: FieldId(id),
        name: format!("c{id}"),
        expr,
    }
}

fn row(schema: &Schema, values: Vec<Value>) -> Row {
    Row::new(schema, values).unwrap()
}

#[test]
fn typed_plan_rejects_unbound_mismatched_and_duplicate_fields() {
    assert_eq!(
        Plan::filter(source(), col(1)),
        Err(PlanError::WrongExpressionType)
    );
    assert_eq!(
        Plan::filter(source(), col(99)),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    assert_eq!(
        Plan::filter(source(), greater(col(1), int(2))),
        Err(PlanError::WrongExpressionType)
    );
    assert_eq!(
        Plan::project(source(), vec![project(4, col(1)), project(4, col(2))]),
        Err(PlanError::DuplicateOutput(FieldId(4)))
    );
    let bad = Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::BigInt,
    };
    assert_eq!(
        Plan::project(source(), vec![project(4, bad)]),
        Err(PlanError::InvalidLiteral)
    );
    let equal = Expr::Equal(Box::new(col(1)), Box::new(col(2)));
    assert_eq!(
        Plan::filter(source(), equal),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn filter_null_projection_and_duplicates_match_the_complete_bag() {
    let source_schema = source_schema();
    let plan = Plan::project(
        Plan::filter(source(), greater(col(2), int(0))).unwrap(),
        vec![project(11, col(1)), project(12, plus(col(2), int(1)))],
    )
    .unwrap();
    assert_eq!(
        plan.schema().fields()[0].data_type,
        LogicalType::BinaryUtf8V1
    );
    assert!(plan.schema().fields()[1].nullable);
    let inputs = [
        (vec![Value::Text("A".into()), Value::BigInt(2)], 2),
        (vec![Value::Text("A".into()), Value::BigInt(2)], 1),
        (vec![Value::Text("A".into()), Value::Null], 1),
        (vec![Value::Text("B".into()), Value::BigInt(-1)], 1),
    ];
    let sources = BTreeMap::from([(
        RelationId(7),
        inputs
            .into_iter()
            .map(|(values, count)| (row(&source_schema, values), count))
            .collect(),
    )]);
    let expected = BTreeMap::from([(
        row(
            plan.schema(),
            vec![Value::Text("A".into()), Value::BigInt(3)],
        ),
        3,
    )]);
    assert_eq!(evaluate(&plan, &sources), Ok(expected));
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), vec![])])),
        Ok(BTreeMap::new())
    );
}

#[test]
fn projection_consolidates_collisions_and_preserves_errors() {
    let input = source_schema();
    let plan = Plan::project(source(), vec![project(11, col(1))]).unwrap();
    let rows = vec![
        (
            row(&input, vec![Value::Text("A".into()), Value::BigInt(1)]),
            2,
        ),
        (
            row(&input, vec![Value::Text("A".into()), Value::BigInt(2)]),
            3,
        ),
    ];
    let expected = BTreeMap::from([(row(plan.schema(), vec![Value::Text("A".into())]), 5)]);
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), rows)])),
        Ok(expected)
    );
    let plan = Plan::project(source(), vec![project(11, plus(col(2), int(1)))]).unwrap();
    let values = vec![Value::Text("A".into()), Value::BigInt(i64::MAX)];
    let overflow = BTreeMap::from([(RelationId(7), vec![(row(&input, values), 1)])]);
    assert_eq!(evaluate(&plan, &overflow), Err(EvaluationError::Overflow));
    let null = BTreeMap::from([(
        RelationId(7),
        vec![(row(&input, vec![Value::Text("A".into()), Value::Null]), 1)],
    )]);
    let expected = BTreeMap::from([(row(plan.schema(), vec![Value::Null]), 1)]);
    assert_eq!(evaluate(&plan, &null), Ok(expected));
}

#[test]
fn invisible_projection_collision_followed_by_false_filter() {
    // Each source row is independently representable; only the invisible
    // projected row has weight M+1.
    let projected = Plan::project(source(), vec![project(11, col(1))]).unwrap();
    let plan = Plan::filter(
        projected.clone(),
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let input = source_schema();
    let sources = BTreeMap::from([(
        RelationId(7),
        vec![
            (
                row(&input, vec![Value::Text("A".into()), Value::BigInt(1)]),
                i64::MAX,
            ),
            (
                row(&input, vec![Value::Text("A".into()), Value::BigInt(2)]),
                1,
            ),
        ],
    )]);
    assert_eq!(evaluate(&plan, &sources), Ok(BTreeMap::new()));
    assert_eq!(
        evaluate_representations(&plan, &sources, limits()),
        Ok(BTreeMap::new())
    );
    assert_eq!(
        evaluate_representations(&projected, &sources, limits()),
        Err(EvaluationError::Overflow)
    );
    let duplicate = sources[&RelationId(7)][0].0.clone();
    let invalid = Sources::from([(
        RelationId(7),
        vec![(duplicate.clone(), i64::MAX), (duplicate, 1)],
    )]);
    assert_eq!(
        evaluate_representations(&plan, &invalid, limits()),
        Err(EvaluationError::Overflow)
    );
    assert_eq!(
        evaluate(&projected, &sources),
        Err(EvaluationError::Overflow)
    );
    let bad = BTreeMap::from([(
        RelationId(7),
        vec![(
            row(
                &input,
                vec![Value::Text("A".into()), Value::BigInt(i64::MAX)],
            ),
            1,
        )],
    )]);
    let false_expr = || Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let overflowing =
        |input| Plan::project(input, vec![project(12, plus(col(2), int(1)))]).unwrap();
    let before = Plan::filter(overflowing(source()), false_expr()).unwrap();
    let after = overflowing(Plan::filter(source(), false_expr()).unwrap());
    assert_eq!(evaluate(&before, &bad), Err(EvaluationError::Overflow));
    assert_eq!(evaluate(&after, &bad), Ok(BTreeMap::new()));
}

#[test]
fn only_visible_projection_collisions_must_fit() {
    let input = source_schema();
    let make = |region: &str, amount| row(&input, vec![Value::Text(region.into()), amount]);
    let projected = Plan::project(source(), vec![project(11, col(2))]).unwrap();
    let keep = Plan::filter(projected, greater(col(11), int(-2))).unwrap();
    let renamed = Plan::project(keep.clone(), vec![project(12, col(11))]).unwrap();
    let filtered = Plan::filter(renamed, greater(col(12), int(0))).unwrap();
    for discarded in [Value::Null, Value::BigInt(-1)] {
        let sources = Sources::from([(
            RelationId(7),
            vec![
                (make("A", discarded.clone()), i64::MAX),
                (make("B", discarded.clone()), 1),
                (make("C", Value::BigInt(2)), 3),
            ],
        )]);
        let actual = evaluate_representations(&filtered, &sources, limits()).unwrap();
        assert_eq!(actual.len(), 1);
        let (result, weight) = actual.first_key_value().unwrap();
        assert_eq!(result.values(), &[Value::BigInt(2)]);
        assert_eq!(*weight, 3);
        if discarded != Value::Null {
            assert_eq!(
                evaluate_representations(&keep, &sources, limits()),
                Err(EvaluationError::Overflow)
            );
        }
    }
}

#[test]
fn source_admission_rejects_wrong_schema_negative_and_overflow() {
    let source = source();
    assert_eq!(
        evaluate(&source, &Sources::new()),
        Err(EvaluationError::MissingSource(RelationId(7)))
    );
    let input = source_schema();
    let input_row = row(&input, vec![Value::Text("A".into()), Value::BigInt(1)]);
    assert_eq!(
        evaluate(
            &source,
            &BTreeMap::from([(RelationId(7), vec![(input_row.clone(), -1)])])
        ),
        Err(EvaluationError::InvalidMultiplicity)
    );
    assert_eq!(
        evaluate(
            &source,
            &BTreeMap::from([(
                RelationId(7),
                vec![(input_row.clone(), i64::MAX), (input_row, 1)]
            )])
        ),
        Err(EvaluationError::Overflow)
    );
    let other = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let wrong = row(&other, vec![Value::BigInt(1)]);
    let invalid_arity = EvaluationError::InvalidRow(RowError::Arity {
        expected: 2,
        actual: 1,
    });
    assert_eq!(
        evaluate(
            &source,
            &BTreeMap::from([(RelationId(7), vec![(wrong.clone(), 1)])])
        ),
        Err(invalid_arity.clone())
    );
    assert_eq!(
        evaluate(
            &source,
            &BTreeMap::from([(RelationId(7), vec![(wrong, 0)])])
        ),
        Err(invalid_arity)
    );
}

#[test]
fn filtered_rows_do_not_evaluate_failing_projection() {
    let input = source_schema();
    let plan = Plan::project(
        Plan::filter(source(), greater(int(0), col(2))).unwrap(),
        vec![project(11, plus(col(2), int(1)))],
    )
    .unwrap();
    let rows = vec![
        (
            row(
                &input,
                vec![Value::Text("A".into()), Value::BigInt(i64::MAX)],
            ),
            1,
        ),
        (
            row(&input, vec![Value::Text("B".into()), Value::BigInt(-2)]),
            1,
        ),
    ];
    let expected = BTreeMap::from([(row(plan.schema(), vec![Value::BigInt(-1)]), 1)]);
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), rows)])),
        Ok(expected)
    );
}

#[test]
fn equality_returns_unknown_for_null_and_projection_to_zero_columns_keeps_rows() {
    let input = source_schema();
    let predicate = Expr::Equal(Box::new(col(2)), Box::new(int(3)));
    let plan = Plan::project(Plan::filter(source(), predicate).unwrap(), vec![]).unwrap();
    let rows = vec![
        (
            row(&input, vec![Value::Text("A".into()), Value::BigInt(3)]),
            2,
        ),
        (
            row(&input, vec![Value::Text("B".into()), Value::BigInt(3)]),
            1,
        ),
        (row(&input, vec![Value::Text("C".into()), Value::Null]), 4),
        (
            row(&input, vec![Value::Text("D".into()), Value::BigInt(4)]),
            1,
        ),
    ];
    let expected = BTreeMap::from([(row(plan.schema(), vec![]), 3)]);
    assert_eq!(
        evaluate(&plan, &BTreeMap::from([(RelationId(7), rows)])),
        Ok(expected)
    );
}

fn evaluate(
    plan: &rock_algebra::Plan,
    sources: &rock_algebra::Sources,
) -> Result<rock_algebra::Bag, rock_algebra::EvaluationError> {
    rock_algebra::evaluate(plan, sources, limits())
}

fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 10_000_000,
        rows: 100_000,
        bytes: 100_000_000,
    }
}

#[test]
fn narrow_integer_arithmetic_is_rejected_by_plan_validation() {
    for data_type in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type,
            nullable: false,
        }])
        .unwrap();
        let source = Plan::source(RelationId(1), schema);
        assert_eq!(
            Plan::project(source, vec![project(2, plus(col(1), col(1)))]),
            Err(PlanError::WrongExpressionType)
        );
    }
}

#[test]
fn narrow_integer_equality_keeps_null_unknown() {
    for (ty, value) in [
        (LogicalType::SmallInt, Value::SmallInt(i16::MIN)),
        (LogicalType::Integer, Value::Integer(i32::MAX)),
    ] {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: ty,
            nullable: true,
        }])
        .unwrap();
        let plan = Plan::filter(
            Plan::source(RelationId(1), schema.clone()),
            Expr::Equal(Box::new(col(1)), Box::new(col(1))),
        )
        .unwrap();
        let present = Row::new(&schema, vec![value]).unwrap();
        let null = Row::new(&schema, vec![Value::Null]).unwrap();
        let sources = Sources::from([(RelationId(1), vec![(present.clone(), 2), (null, 1)])]);
        assert_eq!(
            rock_algebra::evaluate(
                &plan,
                &sources,
                rock_algebra::ReferenceLimits {
                    work: 100_000,
                    rows: 100,
                    bytes: 100_000
                }
            ),
            Ok(BTreeMap::from([(present, 2)]))
        );
    }
}

#[test]
fn decimal_equality_accepts_same_descriptor_expression_operands() {
    use rock_core::decimal::{Decimal, DecimalType};
    let source_type = DecimalType::new(4, 2).unwrap();
    let target_type = DecimalType::new(3, 1).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::Decimal(source_type),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(target_type),
            nullable: true,
        },
    ])
    .unwrap();
    let input = Plan::source(RelationId(1), schema);
    let cast = Expr::CastDecimal {
        field: FieldId(1),
        target: target_type,
    };
    let literal = Expr::Literal {
        value: Value::Decimal(Decimal::new(target_type, 13).unwrap()),
        data_type: LogicalType::Decimal(target_type),
    };
    for (left, right) in [
        (cast.clone(), Expr::Column(FieldId(2))),
        (Expr::Column(FieldId(2)), cast.clone()),
        (cast.clone(), cast.clone()),
        (cast.clone(), literal),
    ] {
        assert!(Plan::filter(input.clone(), Expr::Equal(Box::new(left), Box::new(right))).is_ok());
    }
}
