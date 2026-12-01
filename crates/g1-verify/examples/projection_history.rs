//! Replay bounded generated epochs and accumulate the actual emitted deltas.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
use std::io::{self, Read};

fn main() {
    let schema = Schema::new(vec![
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
    .unwrap();
    let wrong = std::env::args().nth(1).as_deref() == Some("--wrong-filter");
    let sql = if wrong {
        "SELECT region, amount + 1 AS result FROM orders WHERE 0 > amount"
    } else {
        "SELECT region, amount + 1 AS result FROM orders WHERE amount > 0"
    };
    let plan = bind(sql, "orders", RelationId(1), schema.clone()).unwrap();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 1_000_000,
            work: 10_000_000,
        },
    )
    .unwrap();
    let mut input = String::new();
    io::stdin().read_to_string(&mut input).unwrap();
    let mut output = BTreeMap::<Row, i64>::new();
    println!("0|");
    for (epoch, line) in input.lines().enumerate() {
        let changes = if line == "-" {
            Vec::new()
        } else {
            line.split(';')
                .map(|item| {
                    let parts: Vec<_> = item.split(':').collect();
                    assert_eq!(parts.len(), 3);
                    let amount = if parts[1] == "null" {
                        Value::Null
                    } else {
                        Value::BigInt(parts[1].parse().unwrap())
                    };
                    let row =
                        Row::new(&schema, vec![Value::Text(parts[0].into()), amount]).unwrap();
                    (row, parts[2].parse::<i64>().unwrap())
                })
                .collect()
        };
        for (row, weight) in engine
            .apply(Epoch(epoch as u64), RelationId(1), &changes)
            .unwrap()
        {
            *output.entry(row.clone()).or_default() += weight;
        }
        output.retain(|_, count| *count != 0);
        let result = output
            .iter()
            .map(|(row, count)| match row.values() {
                [Value::Text(region), Value::BigInt(value)] => format!("{region}:{value}:{count}"),
                _ => panic!("unexpected output"),
            })
            .collect::<Vec<_>>()
            .join(",");
        println!("{}|{result}", epoch + 1);
    }
}
