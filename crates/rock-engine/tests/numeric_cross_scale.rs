use rock_algebra::Plan;
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Engine, Limits};

fn schema() -> Schema {
    Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap()
}
fn row(schema: &Schema, coefficient: i64, scale: i16) -> Row {
    Row::new(
        schema,
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
        )],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 8,
        output_rows: 8,
        bytes: 1_000_000,
        work: 1_000_000_000,
    }
}
fn representation(row: &Row) -> String {
    let [Value::Numeric(value)] = row.values() else {
        panic!("numeric result")
    };
    value.to_string()
}

#[test]
fn value_equal_retractions_emit_retained_representation() {
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let one = row(&schema, 10, 1);
    let one_hundredth = row(&schema, 100, 2);
    let one_thousandth = row(&schema, 1000, 3);
    let initial = engine
        .apply(Epoch(0), RelationId(1), &vec![(one, 3)])
        .unwrap();
    assert_eq!(
        (representation(&initial[0].0), initial[0].1),
        ("1.0".into(), 3)
    );
    let removed = engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(one_hundredth, -1), (one_thousandth, -1)],
        )
        .unwrap();
    assert_eq!(removed.len(), 1);
    assert_eq!(
        (representation(&removed[0].0), removed[0].1),
        ("1.0".into(), -2)
    );
    let removed = engine
        .apply(Epoch(2), RelationId(1), &vec![(row(&schema, 100, 2), -1)])
        .unwrap();
    assert_eq!(
        (representation(&removed[0].0), removed[0].1),
        ("1.0".into(), -1)
    );
}

#[test]
fn same_representation_cancellation_remains_a_noop() {
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    engine
        .apply(Epoch(0), RelationId(1), &vec![(row(&schema, 10, 1), 1)])
        .unwrap();
    let row = row(&schema, 10, 1);
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row.clone(), -1), (row, 1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn projected_value_equal_retraction_emits_retained_scale() {
    use rock_algebra::{Expr, Projection};
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let source = |coefficient, scale| {
        Row::new(
            &schema,
            vec![
                Value::Numeric(
                    ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap(),
                ),
                Value::BigInt(7),
            ],
        )
        .unwrap()
    };
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![Projection {
            id: FieldId(3),
            name: "n".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    engine
        .apply(Epoch(0), RelationId(1), &vec![(source(10, 1), 1)])
        .unwrap();
    let output = engine
        .apply(Epoch(1), RelationId(1), &vec![(source(100, 2), -1)])
        .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(
        (representation(&output[0].0), output[0].1),
        ("1.0".into(), -1)
    );
}

#[test]
fn value_equal_vacant_cancellation_is_a_noop() {
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    assert!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(row(&schema, 10, 1), 1), (row(&schema, 100, 2), -1)]
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn vacant_cancellation_does_not_hide_unrelated_insert() {
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let output = engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![
                (row(&schema, 10, 1), 1),
                (row(&schema, 100, 2), -1),
                (row(&schema, 20, 1), 1),
            ],
        )
        .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(
        (representation(&output[0].0), output[0].1),
        ("2.0".into(), 1)
    );
}

#[test]
fn vacant_cross_scale_retraction_preserves_unique_inserted_representation() {
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let output = engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(&schema, 10, 1), 2), (row(&schema, 100, 2), -1)],
        )
        .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(
        (representation(&output[0].0), output[0].1),
        ("1.0".into(), 1)
    );
}

#[test]
fn invalid_cross_scale_retraction_preserves_retained_value_for_retry() {
    use rock_engine::Error;
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    engine
        .apply(Epoch(0), RelationId(1), &vec![(row(&schema, 10, 1), 1)])
        .unwrap();
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(&schema, 100, 2), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let output = engine
        .apply(Epoch(1), RelationId(1), &vec![(row(&schema, 100, 2), -1)])
        .unwrap();
    assert_eq!(
        (representation(&output[0].0), output[0].1),
        ("1.0".into(), -1)
    );
}

#[test]
fn mixed_scale_epoch_that_removes_the_value_emits_stored_representation() {
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    engine
        .apply(Epoch(0), RelationId(1), &vec![(row(&schema, 10, 1), 1)])
        .unwrap();
    let output = engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(row(&schema, 100, 2), -2), (row(&schema, 100, 2), 1)],
        )
        .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(
        (representation(&output[0].0), output[0].1),
        ("1.0".into(), -1)
    );
}

#[test]
fn invalid_source_multiplicity_precedes_other_class_collision() {
    use rock_engine::Error;
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let changes = vec![
        (row(&schema, 10, 1), 1),
        (row(&schema, 100, 2), 1),
        (row(&schema, 20, 1), -1),
    ];
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &changes),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    let output = engine
        .apply(Epoch(0), RelationId(1), &vec![(row(&schema, 30, 1), 1)])
        .unwrap();
    assert_eq!(
        (representation(&output[0].0), output[0].1),
        ("3.0".into(), 1)
    );
}

#[test]
fn finite_value_classes_match_enumerated_survivors() {
    use rock_engine::Error;
    let schema = schema();
    let plan = Plan::source(RelationId(1), schema.clone());
    let variant = |repr| match repr {
        0 => row(&schema, 10, 1),
        _ => row(&schema, 100, 2),
    };
    let label = |repr| if repr == 0 { "1.0" } else { "1.00" };
    for old_repr in 0..2 {
        for old in 0i64..=2 {
            for p0 in 0i64..=2 {
                for p1 in 0i64..=2 {
                    for n0 in 0i64..=2 {
                        for n1 in 0i64..=2 {
                            let mut engine = Engine::new(&plan, limits()).unwrap();
                            let initial = if old == 0 {
                                vec![]
                            } else {
                                vec![(variant(old_repr), old)]
                            };
                            engine.apply(Epoch(0), RelationId(1), &initial).unwrap();
                            let mut available = [p0, p1];
                            available[old_repr] += old;
                            let total = available[0] + available[1] - n0 - n1;
                            // Negative representations do not select which equal value is removed.
                            let mut survivors = Vec::new();
                            if total >= 0 {
                                for a in 0..=available[0] {
                                    for b in 0..=available[1] {
                                        if a + b == total {
                                            survivors.push((a, b));
                                        }
                                    }
                                }
                            }
                            let expected = if total < 0 {
                                Err(Error::InvalidMultiplicity)
                            } else if survivors.len() != 1
                                || (survivors[0].0 > 0 && survivors[0].1 > 0)
                            {
                                Err(Error::RepresentationCollision)
                            } else {
                                Ok(survivors[0])
                            };
                            let mut changes = Vec::new();
                            for (repr, weight) in [(0, p0), (1, p1), (0, -n0), (1, -n1)] {
                                if weight != 0 {
                                    changes.push((variant(repr), weight));
                                }
                            }
                            let actual = engine.apply(Epoch(1), RelationId(1), &changes);
                            match expected {
                                Err(error) => assert_eq!(
                                    actual.unwrap_err(),
                                    error,
                                    "old={old_repr}:{old} p={p0},{p1} n={n0},{n1}"
                                ),
                                Ok((a, b)) => {
                                    let final_count = a + b;
                                    let want = if final_count == 0 {
                                        if old > 0 {
                                            vec![(label(old_repr).to_string(), -old)]
                                        } else {
                                            vec![]
                                        }
                                    } else if final_count == old {
                                        vec![]
                                    } else {
                                        vec![(
                                            label(usize::from(a == 0)).to_string(),
                                            final_count - old,
                                        )]
                                    };
                                    let got: Vec<_> = actual
                                        .unwrap()
                                        .iter()
                                        .map(|(row, weight)| (representation(row), *weight))
                                        .collect();
                                    assert_eq!(
                                        got, want,
                                        "old={old_repr}:{old} p={p0},{p1} n={n0},{n1}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
