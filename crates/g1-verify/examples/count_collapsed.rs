//! SQL-bound key-dropping COUNT with independently replayed complete cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: &str = "SELECT COUNT(v) FROM items GROUP BY g";
fn cuts() -> Vec<String> {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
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
    let p = bind(SQL, "items", RelationId(1), schema.clone()).unwrap();
    let row = |g: i64, v: Option<i64>| {
        Row::new(
            &schema,
            vec![Value::BigInt(g), v.map_or(Value::Null, Value::BigInt)],
        )
        .unwrap()
    };
    let a = row(1, Some(10));
    let b = row(2, Some(10));
    let n = row(3, None);
    let mut e = CountEngine::new(
        &p,
        Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 32,
            bytes: 2_000_000,
            work: 50_000_000,
        },
    )
    .unwrap();
    assert!(e.output().is_empty(), "grouped Q(empty) must be empty");
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut result = vec!["0|".to_owned()];
    let epochs = [
        vec![(a.clone(), 2), (b.clone(), 2), (n.clone(), 1)],
        vec![(a.clone(), -1)],
        vec![(b, -2)],
        vec![(a, -1), (n, -1)],
    ];
    for (epoch, changes) in epochs.into_iter().enumerate() {
        if epoch == 1 {
            let before = e.output().to_vec();
            assert_eq!(
                e.apply(Epoch(1), RelationId(1), &vec![(row(1, Some(10)), -3)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), before);
        }
        for (row, weight) in e
            .apply(Epoch(epoch as u64), RelationId(1), &changes)
            .unwrap()
        {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
        let rendered = bag
            .iter()
            .map(|(row, weight)| {
                assert!(*weight > 0, "negative accumulated multiplicity");
                let [Value::BigInt(count)] = row.values() else {
                    panic!("COUNT output")
                };
                format!("{count}:{weight}")
            })
            .collect::<Vec<_>>()
            .join(",");
        result.push(format!("{}|{rendered}", epoch + 1));
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    for line in cuts() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            ["0|", "1|0:1,2:2", "2|0:1,1:1,2:1", "3|0:1,1:1", "4|"]
        );
    }
}
