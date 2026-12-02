//! Different-key filtered self-join COUNT(expression), checked against PostgreSQL.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

fn cuts() -> Vec<String> {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    };
    let schema = Schema::new(vec![
        field(1, "left_key", LogicalType::BigInt),
        field(2, "right_key", LogicalType::BigInt),
        field(3, "enabled", LogicalType::Boolean),
        field(4, "score", LogicalType::BigInt),
    ])
    .unwrap();
    let plan = bind_join(
        "SELECT a.left_key, COUNT(b.score + 1) AS n FROM items a JOIN items b ON a.left_key = b.right_key WHERE b.enabled GROUP BY a.left_key",
        &[Relation { name: "items", id: RelationId(9), schema: &schema }],
    ).unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 5_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let row = |a, b, enabled, score| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(a),
                Value::BigInt(b),
                Value::Boolean(enabled),
                Value::BigInt(score),
            ],
        )
        .unwrap()
    };
    let (a, disabled, bad, six) = (
        row(1, 2, true, 4),
        row(2, 1, false, i64::MAX),
        row(2, 1, true, i64::MAX),
        row(2, 1, true, 6),
    );
    let mut bag = BTreeMap::<Row, i64>::new();
    for (row, weight) in engine.output() {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    let render = |cut, bag: &BTreeMap<Row, i64>| {
        let entries = bag
            .iter()
            .map(|(row, weight)| {
                assert_eq!(*weight, 1);
                let [Value::BigInt(key), Value::BigInt(n)] = row.values() else {
                    panic!("group and count")
                };
                format!("{key}:{n}")
            })
            .collect::<Vec<_>>()
            .join(",");
        format!("{cut}|{entries}")
    };
    let mut result = vec![render(0, &bag)];
    for (row, weight) in engine
        .apply_self(Epoch(0), &vec![(a.clone(), 1), (disabled.clone(), 1)])
        .unwrap()
    {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    result.push(render(1, &bag));
    let previous = engine.output().to_vec();
    assert_eq!(
        engine.apply_self(Epoch(1), &vec![(disabled.clone(), -1), (bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), previous);
    for (row, weight) in engine
        .apply_self(Epoch(1), &vec![(disabled, -1), (six.clone(), 1)])
        .unwrap()
    {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    result.push(render(2, &bag));
    for (row, weight) in engine
        .apply_self(Epoch(2), &vec![(a, -1), (six, -1)])
        .unwrap()
    {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    result.push(render(3, &bag));
    result
}
fn main() {
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(super::cuts(), ["0|", "1|2:1", "2|1:1,2:1", "3|"]);
    }
}
