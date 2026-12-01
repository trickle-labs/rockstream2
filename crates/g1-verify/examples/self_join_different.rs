//! Different-key self-join COUNT, compared against original SQL in PostgreSQL.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

fn cuts() -> Vec<String> {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let plan = bind_join(
        "SELECT COUNT(*) FROM items a JOIN items b ON a.id = b.v",
        &[Relation {
            name: "items",
            id: RelationId(1),
            schema: &schema,
        }],
    )
    .unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 64,
            output_rows: 32,
            bytes: 2_000_000,
            work: 50_000_000,
        },
    )
    .unwrap();
    let row = |id: Option<i64>, v: Option<i64>| {
        Row::new(
            &schema,
            vec![
                id.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let a = row(Some(1), Some(2));
    let b = row(Some(2), Some(1));
    let epochs = [
        vec![(a.clone(), 2), (b, 3)],
        vec![(a, -1)],
        vec![(row(None, Some(99)), 1)],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    for (row, weight) in engine.output() {
        *bag.entry(row.clone()).or_default() += weight;
    }
    let render = |cut, bag: &BTreeMap<Row, i64>| {
        let entries = bag.iter().collect::<Vec<_>>();
        let [(row, weight)] = entries.as_slice() else {
            panic!("one aggregate row")
        };
        let [Value::BigInt(count)] = row.values() else {
            panic!("count")
        };
        format!("{cut}|{count}:{weight}")
    };
    let mut result = vec![render(0, &bag)];
    for (epoch, changes) in epochs.into_iter().enumerate() {
        for (row, weight) in engine.apply_self(Epoch(epoch as u64), &changes).unwrap() {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, count| *count != 0);
        result.push(render(epoch + 1, &bag));
    }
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
        assert_eq!(super::cuts(), ["0|0:1", "1|12:1", "2|6:1", "3|6:1"]);
    }
}
