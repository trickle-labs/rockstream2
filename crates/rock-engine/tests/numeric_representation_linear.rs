//! Linear epochs fail closed when value equality would erase NUMERIC display scale.
use rock_algebra::{Expr, Plan, Projection};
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
    let [Value::Numeric(value)] = row.values() else {
        panic!("expected numeric")
    };
    value.to_string()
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
fn projected_representations_reject_batch_and_retained_collisions_atomically() {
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
    let safe = row(numeric(20, 1), 2);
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
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)]
        ),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    let first = engine
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    assert_eq!((display(&first[0].0), first[0].1), ("1.0".into(), 1));
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(b, 1)]),
        Err(Error::RepresentationCollision)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let retry = engine
        .apply(Epoch(1), RelationId(1), &vec![(safe.clone(), 1)])
        .unwrap();
    assert_eq!((display(&retry[0].0), retry[0].1), ("2.0".into(), 1));
    let final_delta = engine
        .apply(Epoch(2), RelationId(1), &vec![(a, -1), (safe, -1)])
        .unwrap();
    assert_eq!(
        final_delta
            .iter()
            .map(|(row, n)| (display(row), *n))
            .collect::<Vec<_>>(),
        vec![("1.0".into(), -1), ("2.0".into(), -1)]
    );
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
