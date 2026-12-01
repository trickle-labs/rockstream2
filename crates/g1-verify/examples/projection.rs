//! Fixed SQL-to-engine transcript for independent PostgreSQL comparison.

use std::collections::BTreeMap;

use rock_algebra::Sources;
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
use rock_sql::{BindError, bind};

const QUERY: &str = "SELECT region, amount + 1 AS result FROM orders WHERE amount > 0";
const QUALIFIED_QUERY: &str =
    "SELECT o.region, o.amount + 1 AS result FROM orders AS o WHERE o.amount > 0";

fn schema() -> Schema {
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

fn row(region: &str, amount: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            Value::Text(region.into()),
            amount.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}

fn transcript(query: &str) -> Vec<String> {
    let plan = bind(query, "orders", RelationId(1), schema()).unwrap();
    assert!(matches!(
        bind(
            "SELECT DISTINCT region FROM orders",
            "orders",
            RelationId(1),
            schema()
        ),
        Err(BindError::Unsupported)
    ));
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 1_000_000,
            work: 1_000_000,
        },
    )
    .unwrap();
    let mut observed = BTreeMap::<Row, i64>::new();
    let mut lines = vec!["0|".to_string()];
    let changes = [
        vec![
            (row("A", Some(2)), 2),
            (row("B", None), 1),
            (row("C", Some(-1)), 1),
        ],
        vec![(row("A", Some(2)), -1), (row("B", Some(4)), 2)],
        vec![(row("A", Some(2)), -1), (row("D", Some(3)), 1)],
        vec![],
    ];
    let snapshots = [
        vec![
            (row("A", Some(2)), 2),
            (row("B", None), 1),
            (row("C", Some(-1)), 1),
        ],
        vec![
            (row("A", Some(2)), 1),
            (row("B", None), 1),
            (row("B", Some(4)), 2),
            (row("C", Some(-1)), 1),
        ],
        vec![
            (row("B", None), 1),
            (row("B", Some(4)), 2),
            (row("C", Some(-1)), 1),
            (row("D", Some(3)), 1),
        ],
        vec![
            (row("B", None), 1),
            (row("B", Some(4)), 2),
            (row("C", Some(-1)), 1),
            (row("D", Some(3)), 1),
        ],
    ];
    for (epoch, (change, snapshot)) in changes.iter().zip(snapshots).enumerate() {
        if epoch == 2 {
            let bad = vec![(row("X", Some(9)), 1), (row("Y", Some(i64::MAX)), 1)];
            assert_eq!(
                engine.apply(Epoch(2), RelationId(1), &bad),
                Err(Error::Overflow)
            );
            assert_eq!(engine.epoch(), Epoch(2));
            assert_eq!(
                engine.apply(Epoch(2), RelationId(1), &vec![(row("X", Some(9)), -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(2));
        }
        for (row, weight) in engine
            .apply(Epoch(epoch as u64), RelationId(1), change)
            .unwrap()
        {
            let count = observed.get(row).copied().unwrap_or(0) + weight;
            if count == 0 {
                observed.remove(row);
            } else {
                observed.insert(row.clone(), count);
            }
        }
        let expected = evaluate(&plan, &Sources::from([(RelationId(1), snapshot)])).unwrap();
        assert_eq!(observed, expected);
        let rows = observed
            .iter()
            .map(|(row, count)| match row.values() {
                [Value::Text(region), Value::BigInt(value)] => format!("{region}:{value}:{count}"),
                _ => panic!("unexpected output schema"),
            })
            .collect::<Vec<_>>()
            .join(",");
        lines.push(format!("{}|{rows}", epoch + 1));
    }
    lines
}

fn binding_control() -> String {
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "first".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "second".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let source = Row::new(&input, vec![Value::BigInt(11), Value::BigInt(29)]).unwrap();
    let mut values = Vec::new();
    for query in ["SELECT second FROM names", "SELECT first FROM names"] {
        let plan = bind(query, "names", RelationId(2), input.clone()).unwrap();
        let mut engine = Engine::new(
            &plan,
            Limits {
                input_rows: 4,
                state_rows: 4,
                output_rows: 4,
                bytes: 100_000,
                work: 100_000,
            },
        )
        .unwrap();
        let input_rows = vec![(source.clone(), 1)];
        let actual = engine.apply(Epoch(0), RelationId(2), &input_rows).unwrap();
        let expected = evaluate(&plan, &Sources::from([(RelationId(2), input_rows)])).unwrap();
        assert_eq!(actual.iter().cloned().collect::<BTreeMap<_, _>>(), expected);
        let [Value::BigInt(value)] = actual[0].0.values() else {
            panic!("unexpected binding result")
        };
        values.push(*value);
    }
    format!("binding|{}|{}", values[0], values[1])
}

fn main() {
    for query in [QUERY, QUALIFIED_QUERY] {
        for line in transcript(query) {
            println!("{line}");
        }
    }
    println!("{}", binding_control());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_epoch_does_not_leave_result_state() {
        let plan = bind(QUERY, "orders", RelationId(1), schema()).unwrap();
        let mut engine = Engine::new(
            &plan,
            Limits {
                input_rows: 4,
                state_rows: 4,
                output_rows: 4,
                bytes: 100_000,
                work: 100_000,
            },
        )
        .unwrap();
        let a = row("A", Some(2));
        engine
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), i64::MAX - 1)])
            .unwrap();
        let bad = vec![(a.clone(), 1), (row("Y", Some(i64::MAX)), 1)];
        assert_eq!(
            engine.apply(Epoch(1), RelationId(1), &bad),
            Err(Error::Overflow)
        );
        let delta = engine
            .apply(Epoch(1), RelationId(1), &vec![(a, 1)])
            .unwrap();
        let expected = Row::new(
            plan.schema(),
            vec![Value::Text("A".into()), Value::BigInt(3)],
        )
        .unwrap();
        assert_eq!(delta, &[(expected, 1)]);
    }

    #[test]
    fn sql_to_engine_transcript() {
        assert_eq!(binding_control(), "binding|29|11");
        let expected = [
            "0|",
            "1|A:3:2",
            "2|A:3:1,B:5:2",
            "3|B:5:2,D:4:1",
            "4|B:5:2,D:4:1",
        ];
        assert_eq!(transcript(QUERY), expected);
        assert_eq!(transcript(QUALIFIED_QUERY), expected);
    }
}
