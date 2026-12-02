//! P1.2, #142, INV-01. Independent complete-bag expectations for inner joins.
//! The reference is pure; incremental deltas, SQL binding and G1 gate evidence
//! remain the responsibilities of their owning slices.

use std::collections::BTreeMap;

use rock_algebra::{EvaluationError, Expr, Plan, PlanError, Projection, Sources};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};

#[test]
fn decimal_join_keys_are_rejected_until_numeric_equality_is_qualified() {
    use rock_core::decimal::DecimalType;
    let ty = DecimalType::new(3, 2).unwrap();
    let source = |relation, id| {
        Plan::source(
            RelationId(relation),
            Schema::new(vec![field(id, "amount", LogicalType::Decimal(ty), true)]).unwrap(),
        )
    };
    assert_eq!(
        Plan::inner_join(source(1, 1), source(2, 2), vec![(FieldId(1), FieldId(2))]),
        Err(PlanError::UnsupportedDecimalOperation)
    );
}

fn field(id: u64, name: &str, data_type: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    }
}

fn left_schema() -> Schema {
    Schema::new(vec![
        field(1, "left_key", LogicalType::BigInt, true),
        field(2, "left_value", LogicalType::BigInt, false),
    ])
    .unwrap()
}

fn right_schema() -> Schema {
    Schema::new(vec![
        field(3, "right_key", LogicalType::BigInt, true),
        field(4, "right_value", LogicalType::BigInt, false),
    ])
    .unwrap()
}

fn left() -> Plan {
    Plan::source(RelationId(1), left_schema())
}

fn right() -> Plan {
    Plan::source(RelationId(2), right_schema())
}

fn join() -> Plan {
    Plan::inner_join(left(), right(), vec![(FieldId(1), FieldId(3))]).unwrap()
}

fn input(schema: &Schema, key: Option<i64>, value: i64) -> Row {
    Row::new(
        schema,
        vec![key.map_or(Value::Null, Value::BigInt), Value::BigInt(value)],
    )
    .unwrap()
}

fn output(plan: &Plan, key: i64, left_value: i64, right_value: i64) -> Row {
    Row::new(
        plan.schema(),
        vec![
            Value::BigInt(key),
            Value::BigInt(left_value),
            Value::BigInt(key),
            Value::BigInt(right_value),
        ],
    )
    .unwrap()
}

#[test]
fn validates_key_identity_types_and_output_schema() {
    assert_eq!(
        Plan::inner_join(left(), right(), vec![]),
        Err(PlanError::EmptyJoinKeys)
    );
    assert_eq!(
        Plan::inner_join(left(), right(), vec![(FieldId(99), FieldId(3))]),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    assert_eq!(
        Plan::inner_join(left(), right(), vec![(FieldId(1), FieldId(99))]),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    let text_schema = Schema::new(vec![field(5, "key", LogicalType::BinaryUtf8V1, false)]).unwrap();
    assert_eq!(
        Plan::inner_join(
            left(),
            Plan::source(RelationId(2), text_schema),
            vec![(FieldId(1), FieldId(5))]
        ),
        Err(PlanError::WrongExpressionType)
    );
    let duplicate_schema =
        Schema::new(vec![field(1, "other", LogicalType::BigInt, false)]).unwrap();
    assert_eq!(
        Plan::inner_join(
            left(),
            Plan::source(RelationId(2), duplicate_schema),
            vec![(FieldId(1), FieldId(1))]
        ),
        Err(PlanError::DuplicateOutput(FieldId(1)))
    );

    let plan = join();
    let fields = plan.schema().fields();
    assert_eq!(
        fields,
        &[left_schema().fields(), right_schema().fields()].concat()
    );
    assert_eq!(
        fields.iter().map(|f| f.id).collect::<Vec<_>>(),
        vec![FieldId(1), FieldId(2), FieldId(3), FieldId(4)]
    );
    assert!(fields[0].nullable && fields[2].nullable);
    assert!(!fields[1].nullable && !fields[3].nullable);
}

#[test]
fn null_keys_do_not_match_and_duplicates_multiply() {
    let plan = join();
    let left_rows = vec![
        (input(&left_schema(), Some(1), 10), 2),
        (input(&left_schema(), Some(1), 10), 1),
        (input(&left_schema(), Some(1), 11), 2),
        (input(&left_schema(), Some(2), 12), 1),
        (input(&left_schema(), None, 99), 8),
    ];
    let right_rows = vec![
        (input(&right_schema(), Some(1), 100), 2),
        (input(&right_schema(), Some(1), 101), 1),
        (input(&right_schema(), Some(3), 102), 1),
        (input(&right_schema(), None, 999), 9),
    ];
    let expected = BTreeMap::from([
        (output(&plan, 1, 10, 100), 6),
        (output(&plan, 1, 10, 101), 3),
        (output(&plan, 1, 11, 100), 4),
        (output(&plan, 1, 11, 101), 2),
    ]);
    let sources = Sources::from([(RelationId(1), left_rows), (RelationId(2), right_rows)]);
    assert_eq!(evaluate(&plan, &sources), Ok(expected));
    for sources in [
        Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
        Sources::from([
            (RelationId(1), vec![(input(&left_schema(), Some(1), 10), 1)]),
            (RelationId(2), vec![]),
        ]),
        Sources::from([
            (RelationId(1), vec![]),
            (
                RelationId(2),
                vec![(input(&right_schema(), Some(1), 100), 1)],
            ),
        ]),
    ] {
        assert_eq!(evaluate(&plan, &sources), Ok(BTreeMap::new()));
    }
}

#[test]
fn complete_snapshots_retain_the_pinned_weighted_donor_history() {
    // Independent expected complete cuts from donor JOIN-01; the interpreter
    // evaluates explicit snapshots and shares no donor execution logic.
    let plan = join();
    let cuts = [
        (2, 3, 6),
        (3, 3, 9),
        (3, 2, 6),
        (2, 1, 2),
        (0, 1, 0),
        (2, 2, 4),
    ];
    for (left_count, right_count, expected_count) in cuts {
        let sources = Sources::from([
            (
                RelationId(1),
                vec![(input(&left_schema(), Some(1), 10), left_count)],
            ),
            (
                RelationId(2),
                vec![(input(&right_schema(), Some(1), 100), right_count)],
            ),
        ]);
        let expected = if expected_count == 0 {
            BTreeMap::new()
        } else {
            BTreeMap::from([(output(&plan, 1, 10, 100), expected_count)])
        };
        assert_eq!(evaluate(&plan, &sources), Ok(expected));
    }
}

#[test]
fn join_product_and_downstream_projection_collisions_are_checked() {
    let plan = join();
    let max_sources = Sources::from([
        (
            RelationId(1),
            vec![(input(&left_schema(), Some(1), 10), i64::MAX)],
        ),
        (
            RelationId(2),
            vec![(input(&right_schema(), Some(1), 100), 2)],
        ),
    ]);
    assert_eq!(
        evaluate(&plan, &max_sources),
        Err(EvaluationError::Overflow)
    );

    let projected = Plan::project(
        plan.clone(),
        vec![Projection {
            id: FieldId(10),
            name: "key".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let collision = Sources::from([
        (
            RelationId(1),
            vec![
                (input(&left_schema(), Some(1), 10), i64::MAX),
                (input(&left_schema(), Some(1), 11), 1),
            ],
        ),
        (
            RelationId(2),
            vec![(input(&right_schema(), Some(1), 100), 1)],
        ),
    ]);
    assert_eq!(
        evaluate(&projected, &collision),
        Err(EvaluationError::Overflow)
    );
    let negative = Sources::from([
        (
            RelationId(1),
            vec![(input(&left_schema(), Some(1), 10), -1)],
        ),
        (RelationId(2), vec![]),
    ]);
    assert_eq!(
        evaluate(&plan, &negative),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let missing = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(
        evaluate(&plan, &missing),
        Err(EvaluationError::MissingSource(RelationId(2)))
    );
}

#[test]
fn composite_keys_use_all_components_and_sql_null_rules() {
    let left_schema = Schema::new(vec![
        field(1, "a", LogicalType::BigInt, true),
        field(2, "b", LogicalType::BinaryUtf8V1, true),
    ])
    .unwrap();
    let right_schema = Schema::new(vec![
        field(3, "c", LogicalType::BigInt, true),
        field(4, "d", LogicalType::BinaryUtf8V1, true),
    ])
    .unwrap();
    let plan = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(3)), (FieldId(2), FieldId(4))],
    )
    .unwrap();
    let row = |schema: &Schema, a: Value, b: Value| Row::new(schema, vec![a, b]).unwrap();
    let l = vec![
        (
            row(&left_schema, Value::BigInt(1), Value::Text("x".into())),
            2,
        ),
        (row(&left_schema, Value::BigInt(1), Value::Null), 1),
        (row(&left_schema, Value::Null, Value::Text("x".into())), 1),
    ];
    let r = vec![
        (
            row(&right_schema, Value::BigInt(1), Value::Text("x".into())),
            3,
        ),
        (
            row(&right_schema, Value::BigInt(1), Value::Text("X".into())),
            4,
        ),
        (row(&right_schema, Value::BigInt(1), Value::Null), 2),
        (row(&right_schema, Value::Null, Value::Text("x".into())), 2),
    ];
    let expected_row = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::Text("x".into()),
            Value::BigInt(1),
            Value::Text("x".into()),
        ],
    )
    .unwrap();
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), l), (RelationId(2), r)])
        ),
        Ok(BTreeMap::from([(expected_row, 6)]))
    );
}

#[test]
fn self_join_uses_one_source_schema_and_distinct_output_ids() {
    let alias = |key_id, value_id| {
        Plan::project(
            Plan::source(RelationId(1), left_schema()),
            vec![
                Projection {
                    id: FieldId(key_id),
                    name: "key".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(value_id),
                    name: "value".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let plan = Plan::inner_join(
        alias(11, 12),
        alias(21, 22),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    let sources = Sources::from([(
        RelationId(1),
        vec![
            (input(&left_schema(), Some(1), 10), 1),
            (input(&left_schema(), Some(1), 20), 2),
        ],
    )]);
    let make_output = |a, b| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(1),
                Value::BigInt(a),
                Value::BigInt(1),
                Value::BigInt(b),
            ],
        )
        .unwrap()
    };
    let expected = BTreeMap::from([
        (make_output(10, 10), 1),
        (make_output(10, 20), 2),
        (make_output(20, 10), 2),
        (make_output(20, 20), 4),
    ]);
    assert_eq!(evaluate(&plan, &sources), Ok(expected));

    let conflicting = Plan::source(RelationId(1), right_schema());
    assert_eq!(
        Plan::inner_join(left(), conflicting, vec![(FieldId(1), FieldId(3))]),
        Err(PlanError::ConflictingSource(RelationId(1)))
    );
}

#[test]
fn empty_input_does_not_hide_invalid_opposite_source() {
    let plan = join();
    let invalid = Sources::from([
        (RelationId(1), vec![]),
        (
            RelationId(2),
            vec![(input(&right_schema(), Some(1), 100), -1)],
        ),
    ]);
    assert_eq!(
        evaluate(&plan, &invalid),
        Err(EvaluationError::InvalidMultiplicity)
    );

    let one = Sources::from([
        (
            RelationId(1),
            vec![(input(&left_schema(), Some(1), 10), i64::MAX)],
        ),
        (
            RelationId(2),
            vec![(input(&right_schema(), Some(1), 100), 1)],
        ),
    ]);
    assert_eq!(
        evaluate(&plan, &one),
        Ok(BTreeMap::from([(output(&plan, 1, 10, 100), i64::MAX)]))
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
fn reference_limits_bound_the_complete_join_evaluation() {
    use rock_algebra::ReferenceLimits;
    use std::mem::size_of;

    let plan = join();
    let left_row = input(&left_schema(), Some(1), 10);
    let right_row = input(&right_schema(), Some(1), 100);
    let source = Sources::from([
        (RelationId(1), vec![(left_row.clone(), 1)]),
        (RelationId(2), vec![(right_row.clone(), 1)]),
    ]);
    let expected = BTreeMap::from([(output(&plan, 1, 10, 100), 1)]);
    let left_bytes = left_row.allocated_bytes().unwrap();
    let right_bytes = right_row.allocated_bytes().unwrap();
    let joined_bytes = 4 * size_of::<Value>();
    let node = 16 * size_of::<(Row, i128)>() + 16 * size_of::<usize>() + 256;
    let bytes = left_bytes + right_bytes + 5 * node + size_of::<(usize, usize)>() + joined_bytes;
    let work = 1
        + (16 + 6 * (left_bytes + 1))
        + (16 + 6 * (right_bytes + 1))
        + 4
        + 6
        + (left_bytes + right_bytes) * 2
        + 1
        + 5
        + 8
        + 5
        + 2 * (joined_bytes + 1);
    let legacy = ReferenceLimits {
        work,
        rows: 5,
        bytes,
    };
    assert_eq!(
        rock_algebra::evaluate(&plan, &source, legacy),
        Err(EvaluationError::WorkLimit)
    );
    // Two source finishes are replaced by one public finish. Two one-limb
    // weights and one two-limb product add 16 bytes and ten work units;
    // finish relocation nets minus three, and three weight checks add three.
    let limits = ReferenceLimits {
        work: work + 10,
        rows: 4,
        bytes: bytes - node + 16,
    };
    assert_eq!(rock_algebra::evaluate(&plan, &source, limits), Ok(expected));
    assert_eq!(
        rock_algebra::evaluate(
            &plan,
            &source,
            ReferenceLimits {
                work: limits.work - 1,
                ..limits
            }
        ),
        Err(EvaluationError::WorkLimit)
    );
    assert_eq!(
        rock_algebra::evaluate(&plan, &source, ReferenceLimits { rows: 3, ..limits }),
        Err(EvaluationError::RowLimit)
    );
    assert_eq!(
        rock_algebra::evaluate(
            &plan,
            &source,
            ReferenceLimits {
                bytes: limits.bytes - 1,
                ..limits
            }
        ),
        Err(EvaluationError::ByteLimit)
    );
}

#[test]
fn join_constructor_rejects_excessive_keys_and_plan_depth() {
    let keys = vec![(FieldId(1), FieldId(3)); 4097];
    assert_eq!(
        Plan::inner_join(left(), right(), keys),
        Err(PlanError::ResourceLimit)
    );

    let mut overallocated =
        Vec::with_capacity((16 * 1024 * 1024 / std::mem::size_of::<(FieldId, FieldId)>()) + 1);
    overallocated.push((FieldId(1), FieldId(3)));
    assert_eq!(
        Plan::inner_join(left(), right(), overallocated),
        Err(PlanError::ResourceLimit)
    );

    let fields = (0..4097)
        .map(|id| field(id + 10, "x", LogicalType::BigInt, false))
        .collect();
    let oversized = Plan::source(RelationId(3), Schema::new(fields).unwrap());
    assert_eq!(
        Plan::inner_join(oversized, right(), vec![(FieldId(10), FieldId(3))]),
        Err(PlanError::ResourceLimit)
    );

    let mut deep = left();
    for _ in 0..127 {
        deep = Plan::filter(
            deep,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
    }
    assert_eq!(
        Plan::inner_join(deep, right(), vec![(FieldId(1), FieldId(3))]),
        Err(PlanError::ResourceLimit)
    );
}

#[test]
fn deep_inputs_reject_without_stack_overflow() {
    const CHILD: &str = "ROCK_DEEP_INPUT_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let mut plan = left();
        for _ in 0..127 {
            plan = Plan::filter(
                plan,
                Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean,
                },
            )
            .unwrap();
        }
        assert_eq!(
            Plan::filter(
                plan,
                Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean
                }
            ),
            Err(PlanError::ResourceLimit)
        );
        let mut expr = Expr::Column(FieldId(1));
        for _ in 0..100_000 {
            expr = Expr::Add(Box::new(expr), Box::new(Expr::Column(FieldId(1))));
        }
        assert_eq!(
            Plan::project(
                left(),
                vec![Projection {
                    id: FieldId(9),
                    name: "deep".into(),
                    expr
                }]
            ),
            Err(PlanError::ResourceLimit)
        );
        let mut expr = Expr::Column(FieldId(1));
        for _ in 0..100_000 {
            expr = Expr::Add(Box::new(Expr::Column(FieldId(1))), Box::new(expr));
        }
        assert_eq!(Plan::filter(left(), expr), Err(PlanError::ResourceLimit));
        return;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "deep_inputs_reject_without_stack_overflow"])
        .env(CHILD, "1")
        .status()
        .unwrap();
    assert!(status.success(), "deep input subprocess failed: {status}");
}
