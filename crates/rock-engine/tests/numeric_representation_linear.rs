//! Linear epochs preserve NUMERIC display scale where the source rows identify it.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Engine, Error, Limits};

fn limits() -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 8,
        output_rows: 8,
        bytes: 1_000_000,
        work: 100_000_000,
    }
}
fn numeric(coefficient: i64, scale: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap())
}
fn display(row: &Row) -> String {
    display_values(row.values())
}
fn display_values(values: &[Value]) -> String {
    let [Value::Numeric(value)] = values else {
        panic!("expected numeric")
    };
    value.to_string()
}
fn display_bag(rows: &[(Row, i64)]) -> std::collections::BTreeMap<String, i64> {
    rows.iter()
        .map(|(row, weight)| (display(row), *weight))
        .collect()
}
fn accumulate_bag(observed: &mut std::collections::BTreeMap<String, i64>, delta: &[(Row, i64)]) {
    for (label, weight) in display_bag(delta) {
        let next = observed.get(&label).copied().unwrap_or(0) + weight;
        if next == 0 {
            observed.remove(&label);
        } else {
            observed.insert(label, next);
        }
    }
}
fn reference_bag(
    plan: &Plan,
    source_rows: &[(Row, i64)],
) -> std::collections::BTreeMap<String, i64> {
    evaluate_representations(
        plan,
        &Sources::from([(RelationId(1), source_rows.to_vec())]),
        ReferenceLimits {
            work: 100_000_000,
            rows: 100,
            bytes: 1_000_000,
        },
    )
    .unwrap()
    .iter()
    .map(|(row, weight)| (display_values(row.values()), *weight))
    .collect()
}

#[test]
fn source_representations_reject_batch_and_retained_collisions_atomically() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let row = |value| Row::new(&schema, vec![value]).unwrap();
    let a = row(numeric(10, 1));
    let b = row(numeric(100, 2));
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), -1), (b.clone(), 1)]
        ),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(b, 1)]),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let retry = engine
        .apply(Epoch(1), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    assert_eq!((display(&retry[0].0), retry[0].1), ("1.0".into(), 1));
    let removal = engine
        .apply(Epoch(2), RelationId(1), &vec![(a, -2)])
        .unwrap();
    assert_eq!((display(&removal[0].0), removal[0].1), ("1.0".into(), -2));
}

#[test]
fn projected_distinct_representations_keep_scale_through_retry_and_retractions() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |value, tag| Row::new(&schema, vec![value, Value::BigInt(tag)]).unwrap();
    let a = row(numeric(10, 1), 1);
    let b = row(numeric(100, 2), 2);
    let empty = Vec::new();
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![Projection {
            id: FieldId(3),
            name: "n".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let mut bounded = limits();
    bounded.output_rows = 1;
    let mut engine = Engine::new(&plan, bounded).unwrap();
    assert!(engine.output().is_empty());
    assert!(reference_bag(&plan, &empty).is_empty());
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());

    let mut observed = std::collections::BTreeMap::new();
    let first = engine
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    assert_eq!(
        display_bag(first),
        std::collections::BTreeMap::from([("1.0".into(), 1)])
    );
    accumulate_bag(&mut observed, first);
    assert_eq!(observed, reference_bag(&plan, &[(a.clone(), 1)]));

    let second = engine
        .apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)])
        .unwrap();
    assert_eq!(
        display_bag(second),
        std::collections::BTreeMap::from([("1.00".into(), 1)])
    );
    accumulate_bag(&mut observed, second);
    assert_eq!(
        observed,
        reference_bag(&plan, &[(a.clone(), 1), (b.clone(), 1)])
    );

    let removed_a = engine
        .apply(Epoch(2), RelationId(1), &vec![(a.clone(), -1)])
        .unwrap();
    assert_eq!(
        display_bag(removed_a),
        std::collections::BTreeMap::from([("1.0".into(), -1)])
    );
    accumulate_bag(&mut observed, removed_a);
    assert_eq!(observed, reference_bag(&plan, &[(b.clone(), 1)]));

    let removed_b = engine
        .apply(Epoch(3), RelationId(1), &vec![(b.clone(), -1)])
        .unwrap();
    assert_eq!(
        display_bag(removed_b),
        std::collections::BTreeMap::from([("1.00".into(), -1)])
    );
    accumulate_bag(&mut observed, removed_b);
    assert!(observed.is_empty());
    assert_eq!(engine.epoch(), Epoch(4));
    assert_eq!(observed, reference_bag(&plan, &empty));
}

#[test]
fn numeric_result_overflow_precedes_output_limit() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |tag| Row::new(&schema, vec![numeric(10, 1), Value::BigInt(tag)]).unwrap();
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![Projection {
            id: FieldId(3),
            name: "n".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let mut bounded = limits();
    bounded.output_rows = 0;
    let mut engine = Engine::new(&plan, bounded).unwrap();
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(1), i64::MAX), (row(2), i64::MAX)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());
}

#[test]
fn retained_inline_and_wide_numeric_collision_is_rejected() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let inline = Row::new(&schema, vec![numeric(1, 0)]).unwrap();
    let mut limbs = vec![0; 10];
    limbs[9] = 1;
    let wide = Row::new(
        &schema,
        vec![Value::Numeric(
            ScaledNumeric::try_from_limbs(&limbs, false, 81).unwrap(),
        )],
    )
    .unwrap();
    assert_eq!(inline, wide);
    assert_ne!(display(&inline), display(&wide));
    let plan = Plan::source(RelationId(1), schema.clone());
    let mut engine = Engine::new(&plan, limits()).unwrap();
    engine
        .apply(Epoch(0), RelationId(1), &vec![(inline.clone(), 1)])
        .unwrap();
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(wide, 1)]),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let retry = engine
        .apply(Epoch(1), RelationId(1), &vec![(inline, -1)])
        .unwrap();
    assert_eq!((display(&retry[0].0), retry[0].1), ("1".into(), -1));
}

#[test]
fn mismatched_scale_cancellation_cannot_hide_retained_replacement() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let a = Row::new(&schema, vec![numeric(10, 1)]).unwrap();
    let b = Row::new(&schema, vec![numeric(100, 2)]).unwrap();
    let plan = Plan::source(RelationId(1), schema);
    let mut engine = Engine::new(&plan, limits()).unwrap();
    engine
        .apply(Epoch(0), RelationId(1), &vec![(a, 2)])
        .unwrap();
    assert_eq!(
        engine.apply(
            Epoch(1),
            RelationId(1),
            &vec![(b.clone(), -2), (b.clone(), 1)]
        ),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let output = engine
        .apply(Epoch(1), RelationId(1), &vec![(b, -1)])
        .unwrap();
    assert_eq!((display(&output[0].0), output[0].1), ("1.0".into(), -1));
}
