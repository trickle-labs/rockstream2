use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;

#[test]
fn integer_key_join_preserves_decimal_payload_and_retractions() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(3, 5).unwrap();
    let left_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: false,
        },
    ])
    .unwrap();
    let right_schema = Schema::new(vec![Field {
        id: FieldId(3),
        name: "key".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let plan = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let amount = Value::Decimal(Decimal::new(ty, -123).unwrap());
    let left = Row::new(&left_schema, vec![Value::BigInt(7), amount.clone()]).unwrap();
    let right = Row::new(&right_schema, vec![Value::BigInt(7)]).unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![Value::BigInt(7), amount, Value::BigInt(7)],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(left.clone(), 2)],
                &vec![(right.clone(), 3)]
            )
            .unwrap(),
        &[(expected.clone(), 6)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(left, -1)], &vec![(right, -1)])
            .unwrap(),
        &[(expected, -4)]
    );
}

fn schema(key: u64, payload: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(key),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(payload),
            name: "payload".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(schema: &Schema, key: Option<i64>, payload: i64) -> Row {
    Row::new(
        schema,
        vec![
            key.map_or(Value::Null, Value::BigInt),
            Value::BigInt(payload),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 32,
        bytes: 1_000_000,
        work: 20_000_000,
    }
}
fn plan() -> Plan {
    Plan::inner_join(
        Plan::source(RelationId(1), schema(1, 2)),
        Plan::source(RelationId(2), schema(3, 4)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
fn apply_output(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, v| *v != 0);
}

#[test]
fn zero_weight_wrong_type_is_rejected_on_either_input_before_commit() {
    let plan = plan();
    let left_schema = schema(1, 2);
    let right_schema = schema(3, 4);
    let left = row(&left_schema, Some(7), 10);
    let right = row(&right_schema, Some(7), 20);
    let result = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(10),
            Value::BigInt(7),
            Value::BigInt(20),
        ],
    )
    .unwrap();
    for invalid_left in [true, false] {
        let source_schema = if invalid_left {
            &left_schema
        } else {
            &right_schema
        };
        let mut fields = source_schema.fields().to_vec();
        fields[1].data_type = LogicalType::Boolean;
        let invalid_schema = Schema::new(fields).unwrap();
        let invalid = Row::new(
            &invalid_schema,
            vec![Value::BigInt(7), Value::Boolean(true)],
        )
        .unwrap();
        let mut left_changes = vec![(left.clone(), 1)];
        let mut right_changes = vec![(right.clone(), 1)];
        if invalid_left {
            left_changes.push((invalid, 0));
        } else {
            right_changes.push((invalid, 0));
        }
        let mut engine = JoinEngine::new(&plan, limits()).unwrap();
        let bad_field = if invalid_left { FieldId(2) } else { FieldId(4) };
        assert_eq!(
            engine.apply(Epoch(0), &left_changes, &right_changes),
            Err(Error::InvalidRow(rock_core::RowError::WrongType(bad_field)))
        );
        assert_eq!(engine.epoch(), Epoch(0));
        assert_eq!(
            engine
                .apply(
                    Epoch(0),
                    &vec![(left.clone(), 1)],
                    &vec![(right.clone(), 1)]
                )
                .unwrap(),
            &[(result.clone(), 1)]
        );
        assert!(
            engine
                .apply(
                    Epoch(1),
                    &vec![(left.clone(), 0)],
                    &vec![(right.clone(), 0)]
                )
                .unwrap()
                .is_empty()
        );
    }
}
#[test]
fn complete_epochs_match_independent_bags_and_retry() {
    let plan = plan();
    let left = row(&schema(1, 2), Some(7), 10);
    let right = row(&schema(3, 4), Some(7), 20);
    let null = row(&schema(1, 2), None, 99);
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(10),
            Value::BigInt(7),
            Value::BigInt(20),
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    let mut observed = BTreeMap::new();
    let d0 = engine
        .apply(
            Epoch(0),
            &vec![(left.clone(), 2), (null.clone(), 1)],
            &vec![(right.clone(), 3)],
        )
        .unwrap();
    assert_eq!(d0, &[(expected.clone(), 6)]);
    apply_output(&mut observed, d0);
    let d1 = engine
        .apply(
            Epoch(1),
            &vec![(left.clone(), 1)],
            &vec![(right.clone(), -1)],
        )
        .unwrap();
    assert!(d1.is_empty());
    apply_output(&mut observed, d1);
    let sources = Sources::from([
        (RelationId(1), vec![(left.clone(), 3), (null.clone(), 1)]),
        (RelationId(2), vec![(right.clone(), 2)]),
    ]);
    let reference = evaluate(
        &plan,
        &sources,
        ReferenceLimits {
            work: 1_000_000,
            rows: 1000,
            bytes: 1_000_000,
        },
    )
    .unwrap();
    assert_eq!(observed, reference);
    assert_eq!(observed, BTreeMap::from([(expected.clone(), 6)]));
    assert_eq!(
        engine.apply(
            Epoch(2),
            &vec![(left.clone(), -4)],
            &vec![(right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    let d2 = engine
        .apply(Epoch(2), &vec![(left, -3), (null, -1)], &vec![(right, -2)])
        .unwrap();
    assert_eq!(d2, &[(expected, -6)]);
    apply_output(&mut observed, d2);
    assert!(observed.is_empty());
}
#[test]
fn join_rejects_unsupported_and_resource_limits_without_advancing() {
    let plan = plan();
    let mut small = limits();
    small.state_rows = 1;
    let mut engine = JoinEngine::new(&plan, small).unwrap();
    let l = row(&schema(1, 2), Some(1), 10);
    let r = row(&schema(3, 4), Some(1), 20);
    assert_eq!(
        engine.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(matches!(
        JoinEngine::new(&Plan::source(RelationId(1), schema(1, 2)), limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn both_sides_composite_keys_and_overflow_are_atomic() {
    let left_schema = schema(1, 2);
    let right_schema = schema(3, 4);
    let plan = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(3)), (FieldId(2), FieldId(4))],
    )
    .unwrap();
    let a = row(&left_schema, Some(3), 8);
    let b = row(&right_schema, Some(3), 8);
    let wrong = row(&right_schema, Some(3), 9);
    let output = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(3),
            Value::BigInt(8),
            Value::BigInt(3),
            Value::BigInt(8),
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine.apply(
            Epoch(0),
            &vec![(a.clone(), i64::MAX)],
            &vec![(b.clone(), 2)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(a.clone(), 2)],
                &vec![(b.clone(), 3), (wrong, 1)]
            )
            .unwrap(),
        &[(output.clone(), 6)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(a, -1)], &vec![(b, -2)])
            .unwrap(),
        &[(output, -5)]
    );
}

#[test]
fn output_rejection_does_not_commit_either_source() {
    let plan = plan();
    let mut bounded = limits();
    bounded.output_rows = 0;
    let mut engine = JoinEngine::new(&plan, bounded).unwrap();
    let l = row(&schema(1, 2), Some(1), 2);
    let r = row(&schema(3, 4), Some(1), 3);
    assert_eq!(
        engine.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    // If either failed side leaked into state this retry would emit a match.
    assert!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(r, 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
}

#[test]
fn multirow_histories_match_raw_expected_bags_at_every_cut() {
    let plan = plan();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    let left_rows = [
        row(&schema(1, 2), Some(1), 10),
        row(&schema(1, 2), Some(1), 11),
        row(&schema(1, 2), None, 12),
    ];
    let right_rows = [
        row(&schema(3, 4), Some(1), 20),
        row(&schema(3, 4), Some(1), 21),
        row(&schema(3, 4), None, 22),
    ];
    let cuts: [([i64; 3], [i64; 3]); 5] = [
        ([2, 1, 1], [1, 3, 1]),
        ([1, 2, 0], [3, 1, 2]),
        ([0, 1, 2], [2, 0, 0]),
        ([3, 0, 0], [0, 2, 1]),
        ([0, 0, 0], [0, 0, 0]),
    ];
    let mut old_l = [0; 3];
    let mut old_r = [0; 3];
    let mut actual = BTreeMap::new();
    for (cut, (next_l, next_r)) in cuts.into_iter().enumerate() {
        let l = left_rows
            .iter()
            .zip(next_l.iter().zip(old_l))
            .filter(|(_, (new, old))| **new != *old)
            .map(|(row, (&new, old))| (row.clone(), new - old))
            .collect::<Vec<_>>();
        let r = right_rows
            .iter()
            .zip(next_r.iter().zip(old_r))
            .filter(|(_, (new, old))| **new != *old)
            .map(|(row, (&new, old))| (row.clone(), new - old))
            .collect::<Vec<_>>();
        let output = engine.apply(Epoch(cut as u64), &l, &r).unwrap();
        apply_output(&mut actual, output);
        let mut expected = BTreeMap::new();
        for (i, &left_count) in next_l.iter().enumerate().take(2) {
            for (j, &right_count) in next_r.iter().enumerate().take(2) {
                let count = left_count * right_count;
                if count > 0 {
                    let row = Row::new(
                        plan.schema(),
                        vec![
                            Value::BigInt(1),
                            Value::BigInt(10 + i as i64),
                            Value::BigInt(1),
                            Value::BigInt(20 + j as i64),
                        ],
                    )
                    .unwrap();
                    expected.insert(row, count);
                }
            }
        }
        assert_eq!(actual, expected, "cut {cut}");
        old_l = next_l;
        old_r = next_r;
    }
    assert!(engine.apply(Epoch(5), &vec![], &vec![]).unwrap().is_empty());
    let delta = engine
        .apply(
            Epoch(6),
            &vec![(left_rows[0].clone(), 1)],
            &vec![(right_rows[0].clone(), 1)],
        )
        .unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(10),
            Value::BigInt(1),
            Value::BigInt(20),
        ],
    )
    .unwrap();
    assert_eq!(delta, &[(expected, 1)]);
}

#[test]
fn exhausted_input_work_and_bytes_are_retryable() {
    let plan = plan();
    let l = row(&schema(1, 2), Some(1), 2);
    for kind in 0..3 {
        let mut bounded = limits();
        match kind {
            0 => bounded.input_rows = 0,
            1 => bounded.work = 1_000,
            _ => bounded.bytes = 2_000,
        }
        let mut engine = JoinEngine::new(&plan, bounded).unwrap();
        let error = engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![])
            .unwrap_err();
        assert!(matches!(
            (kind, error),
            (0, Error::InputLimit) | (1, Error::WorkLimit) | (2, Error::ByteLimit)
        ));
        assert_eq!(engine.epoch(), Epoch(0));
        assert!(engine.apply(Epoch(0), &vec![], &vec![]).unwrap().is_empty());
        assert_eq!(engine.epoch(), Epoch(1));
    }
}

#[test]
fn complex_projected_inputs_retain_raw_preimages() {
    let project = |input: Plan, key: u64, payload: u64, old_key: u64, old_payload: u64| {
        Plan::project(
            input,
            vec![
                Projection {
                    id: FieldId(key),
                    name: "key".into(),
                    expr: Expr::Column(FieldId(old_key)),
                },
                Projection {
                    id: FieldId(payload),
                    name: "payload".into(),
                    expr: Expr::Column(FieldId(old_payload)),
                },
            ],
        )
        .unwrap()
    };
    let input = Plan::source(RelationId(1), schema(1, 2));
    let alias = project(input.clone(), 3, 4, 1, 2);
    let self_join = Plan::inner_join(input, alias, vec![(FieldId(1), FieldId(4))]).unwrap();
    assert!(JoinEngine::new(&self_join, limits()).is_ok());
    let left = Plan::source(RelationId(1), schema(1, 2));
    let right = Plan::project(
        Plan::source(RelationId(2), schema(3, 4)),
        vec![Projection {
            id: FieldId(5),
            name: "key".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let join = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(5))]).unwrap();
    let mut engine = JoinEngine::new(&join, limits()).unwrap();
    let l = row(&schema(1, 2), Some(1), 2);
    let r = row(&schema(3, 4), Some(1), 9);
    let expected = Row::new(
        join.schema(),
        vec![Value::BigInt(1), Value::BigInt(2), Value::BigInt(1)],
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(l, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
    let reordered = Plan::project(
        Plan::source(RelationId(2), schema(3, 4)),
        vec![
            Projection {
                id: FieldId(5),
                name: "payload".into(),
                expr: Expr::Column(FieldId(4)),
            },
            Projection {
                id: FieldId(6),
                name: "key".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1, 2)),
        reordered,
        vec![(FieldId(2), FieldId(5))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&join, limits()).unwrap();
    let l = row(&schema(1, 2), Some(1), 2);
    let r = row(&schema(3, 4), Some(1), 2);
    let expected = Row::new(
        join.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(2),
            Value::BigInt(2),
            Value::BigInt(1),
        ],
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(l, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn renamed_projection_storage_is_admitted() {
    let right = Plan::project(
        Plan::source(RelationId(2), schema(3, 4)),
        vec![
            Projection {
                id: FieldId(5),
                name: "x".repeat(100_000),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(6),
                name: "payload".into(),
                expr: Expr::Column(FieldId(4)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1, 2)),
        right,
        vec![(FieldId(1), FieldId(5))],
    )
    .unwrap();
    let mut small = limits();
    small.bytes = 100_000;
    assert!(matches!(
        JoinEngine::new(&join, small),
        Err(Error::ByteLimit)
    ));
    assert!(JoinEngine::new(&join, limits()).is_ok());
}

#[test]
fn renamed_join_inputs_preserve_source_identity_and_atomic_epochs() {
    let input = schema(1, 2);
    let rename = |id, key, payload| {
        Plan::project(
            Plan::source(RelationId(id), input.clone()),
            vec![
                Projection {
                    id: FieldId(key),
                    name: "renamed_key".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(payload),
                    name: "renamed_payload".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let plan = Plan::inner_join(
        rename(1, 11, 12),
        rename(2, 21, 22),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    let left = row(&input, Some(7), 10);
    let right = row(&input, Some(7), 20);
    let output = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(10),
            Value::BigInt(7),
            Value::BigInt(20),
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    assert_eq!(engine.sources(), (RelationId(1), RelationId(2)));
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(left.clone(), 2)],
                &vec![(right.clone(), 3)]
            )
            .unwrap(),
        &[(output.clone(), 6)]
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            &vec![(left.clone(), -3)],
            &vec![(right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(left, -1)], &vec![(right, -1)])
            .unwrap(),
        &[(output, -4)]
    );

    let mut wrong_fields = input.fields().to_vec();
    wrong_fields[1].nullable = true;
    let wrong = Row::new(
        &Schema::new(wrong_fields).unwrap(),
        vec![Value::BigInt(7), Value::Null],
    )
    .unwrap();
    assert_eq!(
        engine.apply(Epoch(2), &vec![], &vec![(wrong, 1)]),
        Err(Error::InvalidRow(rock_core::RowError::UnexpectedNull(
            FieldId(2)
        )))
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert!(engine.apply(Epoch(2), &vec![], &vec![]).unwrap().is_empty());

    let single = Plan::inner_join(
        Plan::source(RelationId(1), input.clone()),
        rename(2, 21, 22),
        vec![(FieldId(1), FieldId(21))],
    )
    .unwrap();
    let expected = Row::new(
        single.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(10),
            Value::BigInt(7),
            Value::BigInt(20),
        ],
    )
    .unwrap();
    let mut one_side = JoinEngine::new(&single, limits()).unwrap();
    assert_eq!(
        one_side
            .apply(
                Epoch(0),
                &vec![(row(&input, Some(7), 10), 1)],
                &vec![(row(&input, Some(7), 20), 1)]
            )
            .unwrap(),
        &[(expected, 1)]
    );
}

#[test]
fn narrow_integer_join_keys_match_signed_endpoints_and_exclude_nulls() {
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
        let make_schema = |id| {
            Schema::new(vec![Field {
                id: FieldId(id),
                name: "key".into(),
                data_type: ty,
                nullable: true,
            }])
            .unwrap()
        };
        let left = make_schema(1);
        let right = make_schema(2);
        let plan = Plan::inner_join(
            Plan::source(RelationId(1), left.clone()),
            Plan::source(RelationId(2), right.clone()),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap();
        let lmin = Row::new(&left, vec![min.clone()]).unwrap();
        let lmax = Row::new(&left, vec![max.clone()]).unwrap();
        let lnull = Row::new(&left, vec![Value::Null]).unwrap();
        let rmin = Row::new(&right, vec![min.clone()]).unwrap();
        let rmax = Row::new(&right, vec![max.clone()]).unwrap();
        let rnull = Row::new(&right, vec![Value::Null]).unwrap();
        let out_min = Row::new(plan.schema(), vec![min.clone(), min]).unwrap();
        let out_max = Row::new(plan.schema(), vec![max.clone(), max]).unwrap();
        let mut engine = JoinEngine::new(&plan, limits()).unwrap();
        assert_eq!(
            engine
                .apply(
                    Epoch(0),
                    &vec![(lmin.clone(), 2), (lmax.clone(), 1), (lnull, 1)],
                    &vec![(rmin.clone(), 3), (rnull, 1)]
                )
                .unwrap(),
            &[(out_min.clone(), 6)]
        );
        assert_eq!(
            engine
                .apply(Epoch(1), &vec![(lmin, -1)], &vec![(rmin, -1), (rmax, 1)])
                .unwrap(),
            &[(out_min, -4), (out_max, 1)]
        );
    }
}

#[test]
fn row_limit_covers_left_insert_before_right_removal() {
    let plan = plan();
    let left = row(&schema(1, 2), Some(7), 10);
    let right = row(&schema(3, 4), Some(7), 20);
    let mut bounds = limits();
    bounds.state_rows = 1;
    let mut engine = JoinEngine::new(&plan, bounds).unwrap();
    assert!(
        engine
            .apply(Epoch(0), &vec![], &vec![(right.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(left, 1)], &vec![(right.clone(), -1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), &vec![], &vec![(right, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn unfiltered_join_preserves_existing_work_boundary() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan();
        let mut bounds = limits();
        bounds.work = 3_936_531;
        let mut engine = JoinEngine::new(&p, bounds).unwrap();
        assert_eq!(
            engine
                .apply(
                    Epoch(0),
                    &vec![(row(&schema(1, 2), Some(7), 1), 1)],
                    &vec![(row(&schema(3, 4), Some(7), 2), 1)]
                )
                .unwrap()
                .len(),
            1
        );
    }
}

// Recovered from independently reviewed PR #285.
#[test]
fn large_cancelling_source_changes_are_order_independent_and_atomic() {
    let plan = plan();
    let left = row(&schema(1, 2), Some(7), 10);
    let right_old = row(&schema(3, 4), Some(7), 20);
    let right_new = row(&schema(3, 4), Some(7), 21);
    let joined = |right| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(7),
                Value::BigInt(10),
                Value::BigInt(7),
                Value::BigInt(right),
            ],
        )
        .unwrap()
    };
    let max = i64::MAX;
    for weights in [
        [max, max, -max, -max, 1],
        [-max, -max, max, max, 1],
        [1, max, -max, max, -max],
    ] {
        let mut engine = JoinEngine::new(&plan, limits()).unwrap();
        assert_eq!(
            engine
                .apply(
                    Epoch(0),
                    &vec![(left.clone(), max - 2)],
                    &vec![(right_old.clone(), 1)]
                )
                .unwrap(),
            &[(joined(20), max - 2)]
        );
        let changes: Vec<_> = weights.into_iter().map(|n| (left.clone(), n)).collect();
        let delta = engine
            .apply(
                Epoch(1),
                &changes,
                &vec![(right_new.clone(), 1), (right_old.clone(), -1)],
            )
            .unwrap();
        let mut observed = BTreeMap::from([(joined(20), max - 2)]);
        apply_output(&mut observed, delta);
        assert_eq!(observed, BTreeMap::from([(joined(21), max - 1)]));
        assert_eq!(
            engine.apply(
                Epoch(2),
                &vec![(left.clone(), 2)],
                &vec![(right_new.clone(), -1)]
            ),
            Err(Error::Overflow)
        );
        assert_eq!(engine.epoch(), Epoch(2));
        assert_eq!(
            engine
                .apply(Epoch(2), &vec![(left.clone(), 1)], &vec![])
                .unwrap(),
            &[(joined(21), 1)]
        );
    }
}

#[test]
fn simultaneous_max_weight_swap_cancels_wide_join_terms() {
    let plan = plan();
    let left = row(&schema(1, 2), Some(7), 10);
    let right = row(&schema(3, 4), Some(7), 20);
    let joined = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(10),
            Value::BigInt(7),
            Value::BigInt(20),
        ],
    )
    .unwrap();
    let max = i64::MAX;
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    let mut observed = BTreeMap::new();
    let initial = engine
        .apply(
            Epoch(0),
            &vec![(left.clone(), 1)],
            &vec![(right.clone(), max)],
        )
        .unwrap();
    apply_output(&mut observed, initial);
    assert_eq!(observed, BTreeMap::from([(joined.clone(), max)]));

    let replacement = engine
        .apply(
            Epoch(1),
            &vec![(left.clone(), max - 1)],
            &vec![(right.clone(), -(max - 1))],
        )
        .unwrap();
    assert!(replacement.is_empty());
    apply_output(&mut observed, replacement);
    assert_eq!(observed, BTreeMap::from([(joined.clone(), max)]));

    assert_eq!(
        engine.apply(Epoch(2), &vec![], &vec![(right.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    let retry = engine
        .apply(Epoch(2), &vec![(left, -(max - 1))], &vec![(right, max - 1)])
        .unwrap();
    assert!(retry.is_empty());
    apply_output(&mut observed, retry);
    assert_eq!(observed, BTreeMap::from([(joined, max)]));
}
