use rock_algebra::{Expr, Plan, Projection};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Engine, Error, Limits};

fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    }
}
fn schema(extra_numeric: bool) -> Schema {
    let mut fields = vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Numeric),
    ];
    if extra_numeric {
        fields.push(field(3, LogicalType::Numeric));
    }
    Schema::new(fields).unwrap()
}
fn numeric(value: i64, scale: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(value), scale).unwrap())
}
fn source(schema: &Schema, value: i64, scale: i16) -> Row {
    Row::new(schema, vec![Value::BigInt(7), numeric(value, scale)]).unwrap()
}
fn limits(work: usize) -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 1_000_000,
        work,
    }
}
fn projection(id: u64, source: u64) -> Projection {
    Projection {
        id: FieldId(id),
        name: format!("f{id}"),
        expr: Expr::Column(FieldId(source)),
    }
}
fn dropped_plan(schema: &Schema) -> Plan {
    Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![projection(3, 1)],
    )
    .unwrap()
}
fn literal_bool(value: bool) -> Expr {
    Expr::Literal {
        value: Value::Boolean(value),
        data_type: LogicalType::Boolean,
    }
}

#[test]
fn scale_replacement_is_unobservable_after_numeric_column_is_dropped() {
    let schema = schema(false);
    let plan = dropped_plan(&schema);
    let output = Row::new(plan.schema(), vec![Value::BigInt(7)]).unwrap();
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(source(&schema, 10, 1), 1)])
            .unwrap(),
        &[(output.clone(), 1)]
    );
    assert!(
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(source(&schema, 10, 1), -1), (source(&schema, 100, 2), 1)]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine
            .apply(
                Epoch(2),
                RelationId(1),
                &vec![(source(&schema, 100, 2), -1)]
            )
            .unwrap(),
        &[(output, -1)]
    );
}

#[test]
fn unobservable_mixed_representations_survive_partial_retractions() {
    let schema = schema(false);
    let plan = dropped_plan(&schema);
    let output = Row::new(plan.schema(), vec![Value::BigInt(7)]).unwrap();
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(source(&schema, 10, 1), 2), (source(&schema, 100, 2), 3)]
            )
            .unwrap(),
        &[(output.clone(), 5)]
    );
    assert_eq!(
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(source(&schema, 1_000, 3), -2)]
            )
            .unwrap(),
        &[(output.clone(), -2)]
    );
    assert_eq!(
        engine
            .apply(
                Epoch(2),
                RelationId(1),
                &vec![(source(&schema, 100, 2), -2), (source(&schema, 10, 1), -1)]
            )
            .unwrap(),
        &[(output, -3)]
    );
}

#[test]
fn scale_replacement_of_dropped_numeric_is_unobservable_with_other_numeric_output() {
    let schema = schema(true);
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![projection(4, 1), projection(5, 2)],
    )
    .unwrap();
    let input = |value, scale| {
        Row::new(
            &schema,
            vec![Value::BigInt(7), numeric(20, 1), numeric(value, scale)],
        )
        .unwrap()
    };
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    let first = engine
        .apply(Epoch(0), RelationId(1), &vec![(input(10, 1), 1)])
        .unwrap();
    assert_eq!(first.len(), 1);
    let Value::Numeric(visible) = &first[0].0.values()[1] else {
        panic!("numeric")
    };
    assert_eq!(visible.scale(), 1);
    assert!(
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(input(10, 1), -1), (input(100, 2), 1)]
            )
            .unwrap()
            .is_empty()
    );
    let last = engine
        .apply(Epoch(2), RelationId(1), &vec![(input(100, 2), -1)])
        .unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].1, -1);
    let Value::Numeric(visible) = &last[0].0.values()[1] else {
        panic!("numeric")
    };
    assert_eq!(visible.scale(), 1);
}

#[test]
fn scale_replacement_hidden_by_false_filter_is_unobservable() {
    let schema = schema(false);
    let plan = Plan::filter(
        Plan::source(RelationId(1), schema.clone()),
        literal_bool(false),
    )
    .unwrap();
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(source(&schema, 10, 1), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(source(&schema, 10, 1), -1), (source(&schema, 100, 2), 1)]
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(
                Epoch(2),
                RelationId(1),
                &vec![(source(&schema, 100, 2), -1)]
            )
            .unwrap()
            .is_empty()
    );
}

fn fallible_numeric_plan() -> (Schema, Plan) {
    let schema = schema(false);
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![
            Projection {
                id: FieldId(3),
                name: "x_minus_one".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(-1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            },
            projection(4, 2),
        ],
    )
    .unwrap();
    (schema, plan)
}
fn fallible_row(schema: &Schema, x: i64, value: i64, scale: i16) -> Row {
    Row::new(schema, vec![Value::BigInt(x), numeric(value, scale)]).unwrap()
}

#[test]
fn invalid_source_precedes_mixed_representation_transform_error() {
    let (schema, plan) = fallible_numeric_plan();
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    let bad = vec![
        (fallible_row(&schema, i64::MIN, 10, 1), 1),
        (fallible_row(&schema, i64::MIN, 100, 2), 1),
        (fallible_row(&schema, 0, 70, 1), -1),
    ];
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &bad),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    let retry = engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(fallible_row(&schema, 0, 70, 1), 1)],
        )
        .unwrap();
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].1, 1);
    assert_eq!(retry[0].0.values()[0], Value::BigInt(-1));
}

#[test]
fn vacant_net_zero_numeric_class_does_not_evaluate_fallible_projection() {
    let (schema, plan) = fallible_numeric_plan();
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    let cancels = vec![
        (fallible_row(&schema, i64::MIN, 10, 1), 1),
        (fallible_row(&schema, i64::MIN, 100, 2), -1),
    ];
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &cancels)
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(1));
}

#[test]
fn visible_scale_replacement_still_rejects_atomically() {
    let schema = schema(false);
    let plan = Plan::filter(
        Plan::source(RelationId(1), schema.clone()),
        literal_bool(true),
    )
    .unwrap();
    let mut engine = Engine::new(&plan, limits(usize::MAX / 4)).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(source(&schema, 10, 1), 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(source(&schema, 10, 1), -1), (source(&schema, 100, 2), 1)]
        ),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let output = engine
        .apply(Epoch(1), RelationId(1), &vec![(source(&schema, 10, 1), -1)])
        .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].1, -1);
    let Value::Numeric(n) = &output[0].0.values()[1] else {
        panic!("numeric")
    };
    assert_eq!(n.scale(), 1);
}

#[test]
fn numeric_observation_work_rejection_preserves_epoch_and_state() {
    if !cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        return;
    }
    let schema = schema(false);
    let plan = dropped_plan(&schema);
    let output = Row::new(plan.schema(), vec![Value::BigInt(7)]).unwrap();
    let mut engine = Engine::new(&plan, limits(500_000)).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(source(&schema, 10, 1), 1)])
            .unwrap(),
        &[(output.clone(), 1)]
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(source(&schema, 10, 1), -1), (source(&schema, 100, 2), 1)]
        ),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(source(&schema, 10, 1), -1)])
            .unwrap(),
        &[(output, -1)]
    );
}

#[test]
fn numeric_observation_byte_rejection_preserves_epoch_and_state() {
    if !cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        return;
    }
    let schema = schema(false);
    let plan = dropped_plan(&schema);
    let output = Row::new(plan.schema(), vec![Value::BigInt(7)]).unwrap();
    let mut bounded = limits(usize::MAX / 4);
    bounded.bytes = 3_300;
    let mut engine = Engine::new(&plan, bounded).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(source(&schema, 10, 1), 1)])
            .unwrap(),
        &[(output.clone(), 1)]
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(source(&schema, 10, 1), -1), (source(&schema, 100, 2), 1)]
        ),
        Err(Error::ByteLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(source(&schema, 10, 1), -1)])
            .unwrap(),
        &[(output, -1)]
    );
}
