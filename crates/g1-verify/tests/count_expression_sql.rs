//! SQL-bound COUNT boolean expression: false counts; NULL does not.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

#[test]
fn count_boolean_expression_counts_false_and_ignores_null() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let plan = bind(
        "SELECT COUNT(v > 0) FROM items",
        "items",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let row = |v| Row::new(&schema, vec![v]).unwrap();
    let input = vec![
        (row(Value::BigInt(-1)), 1),
        (row(Value::BigInt(1)), 2),
        (row(Value::Null), 1),
    ];
    let mut engine = CountEngine::new(
        &plan,
        Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    let three = Row::new(plan.schema(), vec![Value::BigInt(3)]).unwrap();
    assert_eq!(engine.output(), &[(zero.clone(), 1)]);
    let observed = engine
        .apply(Epoch(0), RelationId(1), &input)
        .unwrap()
        .iter()
        .cloned()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(observed, BTreeMap::from([(zero, -1), (three.clone(), 1)]));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 1_000,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(three, 1)])
    );
}
