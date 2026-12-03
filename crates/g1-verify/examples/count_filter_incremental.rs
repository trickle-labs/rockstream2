//! Original filtered COUNT SQL through the incremental engine.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

const QUERY: &str = "SELECT g, COUNT(v) FROM t WHERE v > 1 GROUP BY g";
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
    let plan = bind(QUERY, "t", RelationId(1), schema.clone()).unwrap();
    let mut engine = CountEngine::new(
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
    let row = |g: Option<i64>, v: Option<i64>| {
        Row::new(
            &schema,
            vec![
                g.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let a = row(Some(1), Some(2));
    let b = row(Some(2), Some(3));
    let excluded = row(Some(1), Some(1));
    let null = row(None, None);
    let selected_null_group = row(None, Some(2));
    let changes = [
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (excluded.clone(), 1),
            (null.clone(), 1),
        ],
        vec![(a.clone(), -1), (selected_null_group.clone(), 1)],
        vec![
            (a, -1),
            (b, -1),
            (excluded.clone(), -1),
            (null, -1),
            (selected_null_group, -1),
        ],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    for (row, weight) in engine.output() {
        *bag.entry(row.clone()).or_default() += weight;
    }
    let mut output = Vec::new();
    for cut in 0..4 {
        if cut > 0 {
            if cut == 2 {
                let previous = engine.output().to_vec();
                assert_eq!(
                    engine.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), Epoch(1));
                assert_eq!(engine.output(), previous);
            }
            for (row, weight) in engine
                .apply(Epoch((cut - 1) as u64), RelationId(1), &changes[cut - 1])
                .unwrap()
            {
                *bag.entry(row.clone()).or_default() += weight;
            }
            bag.retain(|_, weight| *weight != 0);
        }
        let mut records = Vec::new();
        for (row, weight) in &bag {
            assert!(*weight > 0, "complete bag multiplicity must be positive");
            let [group, Value::BigInt(count)] = row.values() else {
                panic!("unexpected COUNT row")
            };
            let group = match group {
                Value::Null => "N".to_owned(),
                Value::BigInt(v) => format!("I{v}"),
                _ => panic!("unexpected group"),
            };
            for _ in 0..*weight {
                records.push(format!("{group}:{count}"));
            }
        }
        records.sort();
        output.push(format!("{cut}|{}", records.join(",")));
    }
    output
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--query") {
        println!("{QUERY}");
    } else {
        for cut in cuts() {
            println!("{cut}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_complete_bags() {
        assert_eq!(
            super::cuts(),
            ["0|", "1|I1:2,I2:1", "2|I1:1,I2:1,N:1", "3|"]
        );
    }
}
