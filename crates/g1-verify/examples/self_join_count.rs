//! Same-key SQL self-join COUNT compared with PostgreSQL at complete cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str = "SELECT a.id, COUNT(*) FROM items a JOIN items b ON a.id = b.id GROUP BY a.id";
fn schema() -> Schema {
    Schema::new(vec![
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
    .unwrap()
}
fn row(s: &Schema, id: Option<i64>, value: i64) -> Row {
    Row::new(
        s,
        vec![id.map_or(Value::Null, Value::BigInt), Value::BigInt(value)],
    )
    .unwrap()
}
fn cuts() -> Vec<String> {
    let s = schema();
    let plan = bind_join(
        SQL,
        &[Relation {
            name: "items",
            id: RelationId(1),
            schema: &s,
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
    let a = row(&s, Some(5), 11);
    let b = row(&s, Some(5), 29);
    let epochs = [
        vec![(a.clone(), 2), (b, 3), (row(&s, None, 88), 4)],
        vec![(a.clone(), -2)],
        vec![(a, 1)],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut result = vec!["0|".to_owned()];
    for (epoch, changes) in epochs.into_iter().enumerate() {
        if epoch == 1 {
            assert_eq!(
                engine.apply_self(Epoch(1), &vec![(row(&s, Some(99), 1), -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
        }
        for (row, weight) in engine.apply_self(Epoch(epoch as u64), &changes).unwrap() {
            let count = bag
                .get(row)
                .copied()
                .unwrap_or(0)
                .checked_add(*weight)
                .unwrap();
            assert!(count >= 0);
            if count == 0 {
                bag.remove(row);
            } else {
                bag.insert(row.clone(), count);
            }
        }
        let rows = bag
            .iter()
            .map(|(row, count)| match row.values() {
                [Value::BigInt(id), Value::BigInt(n)] => format!("{id}:{n}:{count}"),
                _ => panic!("unexpected self-join result"),
            })
            .collect::<Vec<_>>()
            .join(",");
        result.push(format!("{}|{rows}", epoch + 1));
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
    fn raw_complete_cuts() {
        assert_eq!(super::cuts(), ["0|", "1|5:25:1", "2|5:9:1", "3|5:16:1"]);
    }
}
