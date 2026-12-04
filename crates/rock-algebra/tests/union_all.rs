//! P1.2, #142: independent complete-bag UNION ALL cases; no execution or SQL.
use rock_algebra::{EvaluationError, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::collections::BTreeMap;

fn schema(id: u64, name: &str, nullable: bool, kind: LogicalType) -> Schema {
    Schema::new(vec![Field {
        id: FieldId(id),
        name: name.into(),
        data_type: kind,
        nullable,
    }])
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 1_000_000,
        rows: 10_000,
        bytes: 1_000_000,
    }
}
fn row(schema: &Schema, value: Value) -> Row {
    Row::new(schema, vec![value]).unwrap()
}

#[test]
fn positional_types_nullability_and_field_identity_are_checked() {
    let left = schema(1, "left", false, LogicalType::BigInt);
    let right = schema(7, "right", true, LogicalType::BigInt);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right),
    )
    .unwrap();
    let field = &plan.schema().fields()[0];
    assert_eq!(
        (field.id, field.name.as_str(), field.nullable),
        (FieldId(1), "left", true)
    );
    let text = schema(1, "left", false, LogicalType::BinaryUtf8V1);
    assert_eq!(
        Plan::union_all(
            Plan::source(RelationId(1), left.clone()),
            Plan::source(RelationId(2), text)
        ),
        Err(PlanError::IncompatibleUnion)
    );
    let empty = Schema::new(vec![]).unwrap();
    assert_eq!(
        Plan::union_all(
            Plan::source(RelationId(1), left.clone()),
            Plan::source(RelationId(2), empty)
        ),
        Err(PlanError::IncompatibleUnion)
    );
    let conflicting = schema(1, "other", false, LogicalType::BigInt);
    assert_eq!(
        Plan::union_all(
            Plan::source(RelationId(1), left),
            Plan::source(RelationId(1), conflicting)
        ),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn join_validation_traverses_decimal_sum_inputs() {
    use rock_core::decimal::DecimalType;
    let decimal = LogicalType::Decimal(DecimalType::new(8, 2).unwrap());
    let input = |name: &str| {
        Schema::new(vec![
            Field {
                id: FieldId(1),
                name: name.into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: decimal,
                nullable: true,
            },
        ])
        .unwrap()
    };
    let aggregate = |name: &str| {
        Plan::sum_decimal(
            Plan::source(RelationId(1), input(name)),
            vec![FieldId(1)],
            FieldId(2),
            FieldId(3),
            "s".into(),
        )
        .unwrap()
    };
    assert_eq!(
        Plan::inner_join(
            aggregate("a"),
            aggregate("b"),
            vec![(FieldId(1), FieldId(1))]
        ),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn independent_snapshots_preserve_duplicates_null_and_retractions() {
    let left = schema(1, "a", false, LogicalType::BigInt);
    let right = schema(2, "b", true, LogicalType::BigInt);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
    )
    .unwrap();
    let a = row(&left, Value::BigInt(3));
    let b = row(&right, Value::BigInt(3));
    let null = row(&right, Value::Null);
    let snapshots = [
        (
            vec![(a.clone(), 2)],
            vec![(b.clone(), 1), (null.clone(), 2)],
            vec![(Value::BigInt(3), 3), (Value::Null, 2)],
        ),
        (
            vec![(a, 1)],
            vec![(null, 1)],
            vec![(Value::BigInt(3), 1), (Value::Null, 1)],
        ),
        (vec![], vec![], vec![]),
    ];
    for (l, r, expected) in snapshots {
        let sources = Sources::from([(RelationId(1), l), (RelationId(2), r)]);
        let bag = expected
            .into_iter()
            .map(|(value, count)| (row(plan.schema(), value), count))
            .collect();
        assert_eq!(evaluate(&plan, &sources, limits()), Ok(bag));
    }
}

#[test]
fn self_union_doubles_and_zero_column_rows_are_counted() {
    let schema = Schema::new(vec![]).unwrap();
    let plan = Plan::union_all(
        Plan::source(RelationId(9), schema.clone()),
        Plan::source(RelationId(9), schema.clone()),
    )
    .unwrap();
    let row = Row::new(&schema, vec![]).unwrap();
    let sources = Sources::from([(RelationId(9), vec![(row.clone(), 3)])]);
    assert_eq!(
        evaluate(&plan, &sources, limits()),
        Ok(BTreeMap::from([(row, 6)]))
    );
}

#[test]
fn rejects_bad_sources_overflow_and_bounded_exhaustion() {
    let s = schema(1, "a", true, LogicalType::BigInt);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let a = row(&s, Value::BigInt(3));
    let missing = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(
        evaluate(&plan, &missing, limits()),
        Err(EvaluationError::MissingSource(RelationId(2)))
    );
    let invalid = Sources::from([
        (RelationId(1), vec![]),
        (RelationId(2), vec![(a.clone(), -1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let overflow = Sources::from([
        (RelationId(1), vec![(a.clone(), i64::MAX)]),
        (RelationId(2), vec![(a.clone(), 1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &overflow, limits()),
        Err(EvaluationError::Overflow)
    );
    let good = Sources::from([
        (RelationId(1), vec![(a.clone(), 1)]),
        (RelationId(2), vec![(a, 1)]),
    ]);
    assert_eq!(
        evaluate(
            &plan,
            &good,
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
            &good,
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
            &good,
            ReferenceLimits {
                bytes: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::ByteLimit)
    );
    assert_eq!(
        evaluate(&plan, &good, limits())
            .unwrap()
            .values()
            .copied()
            .collect::<Vec<_>>(),
        vec![2]
    );
}

#[test]
fn binary_plan_depth_and_nested_source_identity_are_checked() {
    let s = schema(1, "a", true, LogicalType::BigInt);
    let mut nested = Plan::source(RelationId(1), s.clone());
    for _ in 0..127 {
        nested = Plan::union_all(nested, Plan::source(RelationId(1), s.clone())).unwrap();
    }
    assert_eq!(
        Plan::union_all(nested, Plan::source(RelationId(1), s.clone())),
        Err(PlanError::ResourceLimit)
    );
    let inner = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let conflicting = schema(1, "other", true, LogicalType::BigInt);
    assert_eq!(
        Plan::union_all(inner, Plan::source(RelationId(2), conflicting)),
        Err(PlanError::ConflictingSource(RelationId(2)))
    );
}

#[test]
fn both_branches_share_one_cumulative_budget() {
    let s = schema(1, "a", true, LogicalType::BigInt);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let item = row(&s, Value::BigInt(4));
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let populated = Sources::from([
        (RelationId(1), vec![]),
        (RelationId(2), vec![(item.clone(), 1)]),
    ]);
    let low_rows = ReferenceLimits {
        rows: 0,
        ..limits()
    };
    assert_eq!(evaluate(&plan, &empty, low_rows), Ok(BTreeMap::new()));
    assert_eq!(
        evaluate(&plan, &populated, low_rows),
        Err(EvaluationError::RowLimit)
    );
    let both = Sources::from([
        (RelationId(1), vec![(item.clone(), 1)]),
        (RelationId(2), vec![(item, 1)]),
    ]);
    let two_rows = ReferenceLimits {
        rows: 2,
        ..limits()
    };
    assert_eq!(
        evaluate(&plan, &both, two_rows),
        Err(EvaluationError::RowLimit)
    );
}

#[test]
fn count_and_union_compose_and_check_nested_source_identity() {
    let a = schema(1, "a", false, LogicalType::BigInt);
    let b = schema(2, "b", false, LogicalType::BigInt);
    let union = Plan::union_all(
        Plan::source(RelationId(1), a.clone()),
        Plan::source(RelationId(2), b.clone()),
    )
    .unwrap();
    let count = Plan::count(union, vec![], None, FieldId(3), "n".into()).unwrap();
    let sources = Sources::from([
        (RelationId(1), vec![(row(&a, Value::BigInt(4)), 2)]),
        (RelationId(2), vec![(row(&b, Value::BigInt(4)), 1)]),
    ]);
    assert_eq!(
        evaluate(&count, &sources, limits()),
        Ok(BTreeMap::from([(row(count.schema(), Value::BigInt(3)), 1)]))
    );
    let count_a = Plan::count(
        Plan::source(RelationId(1), a.clone()),
        vec![],
        None,
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let count_b = Plan::count(
        Plan::source(RelationId(2), b.clone()),
        vec![],
        None,
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let both = Plan::union_all(count_a, count_b).unwrap();
    assert_eq!(
        evaluate(&both, &sources, limits()),
        Ok(BTreeMap::from([
            (row(both.schema(), Value::BigInt(2)), 1),
            (row(both.schema(), Value::BigInt(1)), 1)
        ]))
    );
    let left = Plan::count(
        Plan::source(RelationId(1), a),
        vec![],
        None,
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let right = Plan::count(
        Plan::source(RelationId(1), b),
        vec![],
        None,
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    assert_eq!(
        Plan::union_all(left, right),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn sum_descendants_keep_source_identity_and_numeric_union_fails_closed() {
    use rock_algebra::{Expr, Projection};
    let left = schema(1, "v", true, LogicalType::BigInt);
    let incompatible = schema(1, "different", true, LogicalType::BigInt);
    let sum = |s| {
        Plan::sum_bigint(
            Plan::source(RelationId(1), s),
            vec![],
            FieldId(1),
            FieldId(2),
            "sum".into(),
        )
        .unwrap()
    };
    let first = sum(left.clone());
    let second = sum(incompatible);
    // Derived NUMERIC equality/consolidation is not qualified for UNION yet.
    assert_eq!(
        Plan::union_all(first.clone(), first.clone()),
        Err(PlanError::IncompatibleUnion)
    );
    let decimal = schema(
        1,
        "v",
        true,
        LogicalType::Decimal(rock_core::decimal::DecimalType::new(8, 2).unwrap()),
    );
    let decimal_sum = Plan::sum_decimal(
        Plan::source(RelationId(2), decimal),
        vec![],
        FieldId(1),
        FieldId(2),
        "sum".into(),
    )
    .unwrap();
    assert_eq!(
        Plan::union_all(decimal_sum.clone(), decimal_sum),
        Err(PlanError::IncompatibleUnion)
    );
    let discard = |p| {
        Plan::project(
            p,
            vec![Projection {
                id: FieldId(3),
                name: "v".into(),
                expr: Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                },
            }],
        )
        .unwrap()
    };
    let compatible = Plan::union_all(discard(first.clone()), discard(first.clone())).unwrap();
    let input = Sources::from([(RelationId(1), vec![(row(&left, Value::BigInt(5)), 3)])]);
    assert_eq!(
        evaluate(&compatible, &input, limits()),
        Ok(BTreeMap::from([(
            row(compatible.schema(), Value::BigInt(1)),
            2
        )]))
    );
    assert_eq!(
        Plan::union_all(discard(first), discard(second)),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn binary_validation_traverses_avg_descendants() {
    use rock_algebra::{Expr, Projection};
    let a = schema(1, "v", true, LogicalType::BigInt);
    let conflicting = schema(1, "other", true, LogicalType::BigInt);
    let projected_avg = |s| {
        let avg = Plan::avg_bigint(
            Plan::source(RelationId(1), s),
            vec![],
            FieldId(1),
            FieldId(2),
            "avg".into(),
        )
        .unwrap();
        Plan::project(
            avg,
            vec![Projection {
                id: FieldId(3),
                name: "v".into(),
                expr: Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                },
            }],
        )
        .unwrap()
    };
    assert_eq!(
        Plan::union_all(projected_avg(a.clone()), projected_avg(conflicting.clone())),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
    assert_eq!(
        Plan::inner_join(
            projected_avg(a),
            projected_avg(conflicting),
            vec![(FieldId(3), FieldId(3))]
        ),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn binary_validation_traverses_decimal_avg_descendants() {
    use rock_algebra::{Expr, Projection};
    use rock_core::decimal::DecimalType;
    let ty = LogicalType::Decimal(DecimalType::new(3, 2).unwrap());
    let a = schema(1, "v", true, ty);
    let conflicting = schema(1, "other", true, ty);
    let projected_avg = |s| {
        let avg = Plan::avg_decimal(
            Plan::source(RelationId(1), s),
            vec![],
            FieldId(1),
            FieldId(2),
            "avg".into(),
        )
        .unwrap();
        Plan::project(
            avg,
            vec![Projection {
                id: FieldId(3),
                name: "v".into(),
                expr: Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                },
            }],
        )
        .unwrap()
    };
    assert!(Plan::union_all(projected_avg(a.clone()), projected_avg(a.clone())).is_ok());
    assert_eq!(
        Plan::union_all(projected_avg(a.clone()), projected_avg(conflicting.clone())),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
    assert_eq!(
        Plan::inner_join(
            projected_avg(a),
            projected_avg(conflicting),
            vec![(FieldId(3), FieldId(3))]
        ),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn union_traverses_paired_aggregate_and_checks_source_identity() {
    use rock_algebra::{Expr, Projection};
    use rock_core::decimal::DecimalType;
    let left = schema(1, "key", false, LogicalType::BigInt);
    let right = Schema::new(vec![
        Field {
            id: FieldId(2),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
            nullable: true,
        },
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left),
        Plan::source(RelationId(2), right),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let paired = Plan::count_sum_decimal(
        join,
        vec![],
        FieldId(3),
        FieldId(4),
        "n".into(),
        FieldId(5),
        "s".into(),
    )
    .unwrap();
    let projected = Plan::project(
        paired,
        vec![Projection {
            id: FieldId(6),
            name: "constant".into(),
            expr: Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            },
        }],
    )
    .unwrap();
    let union = Plan::union_all(projected.clone(), projected.clone()).unwrap();
    let sources = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let expected = Row::new(union.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        evaluate(&union, &sources, limits()).unwrap(),
        BTreeMap::from([(expected, 2)])
    );
    let incompatible = Plan::source(
        RelationId(1),
        schema(6, "different", false, LogicalType::BigInt),
    );
    assert_eq!(
        Plan::union_all(projected, incompatible),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn equal_paired_sums_with_distinct_scales_are_rejected_as_union_outputs() {
    use rock_algebra::{Expr, Projection};
    use rock_core::decimal::{Decimal, DecimalType};
    let branch = |base: u64, scale: i16, coefficient: i128| {
        let ty = DecimalType::new(8, scale).unwrap();
        let left = schema(base, "key", false, LogicalType::BigInt);
        let right = Schema::new(vec![
            Field {
                id: FieldId(base + 1),
                name: "key".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(base + 2),
                name: "amount".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: false,
            },
        ])
        .unwrap();
        let sources = Sources::from([
            (
                RelationId(base),
                vec![(Row::new(&left, vec![Value::BigInt(1)]).unwrap(), 1)],
            ),
            (
                RelationId(base + 1),
                vec![(
                    Row::new(
                        &right,
                        vec![
                            Value::BigInt(1),
                            Value::Decimal(Decimal::new(ty, coefficient).unwrap()),
                        ],
                    )
                    .unwrap(),
                    1,
                )],
            ),
        ]);
        let join = Plan::inner_join(
            Plan::source(RelationId(base), left),
            Plan::source(RelationId(base + 1), right),
            vec![(FieldId(base), FieldId(base + 1))],
        )
        .unwrap();
        let paired = Plan::count_sum_decimal(
            join,
            vec![],
            FieldId(base + 2),
            FieldId(base + 3),
            "count".into(),
            FieldId(base + 4),
            "sum".into(),
        )
        .unwrap();
        let result = evaluate(&paired, &sources, limits()).unwrap();
        let [_, Value::Numeric(sum)] = result.keys().next().unwrap().values() else {
            panic!("paired sum")
        };
        let value = sum.clone();
        let projected = Plan::project(
            paired,
            vec![Projection {
                id: FieldId(base + 5),
                name: "sum".into(),
                expr: Expr::Column(FieldId(base + 4)),
            }],
        )
        .unwrap();
        (projected, value)
    };
    let (left, a) = branch(1, 1, 10);
    let (right, b) = branch(10, 2, 100);
    assert_eq!(a, b);
    assert_eq!((a.scale(), b.scale()), (1, 2));
    assert_eq!(
        Plan::union_all(left, right),
        Err(PlanError::IncompatibleUnion)
    );
}

#[test]
fn representation_evaluator_fails_closed_for_union() {
    let left = schema(1, "left", false, LogicalType::BigInt);
    let right = schema(2, "right", false, LogicalType::BigInt);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
    )
    .unwrap();
    let sources = Sources::from([
        (RelationId(1), vec![(row(&left, Value::BigInt(1)), 2)]),
        (RelationId(2), vec![(row(&right, Value::BigInt(1)), 1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &sources, limits())
            .unwrap()
            .values()
            .copied()
            .collect::<Vec<_>>(),
        vec![3]
    );
    assert_eq!(
        rock_algebra::evaluate_representations(&plan, &sources, limits()),
        Err(EvaluationError::UnsupportedRepresentationPlan)
    );
}
