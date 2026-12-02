//! Original SQL BIGINT AVG through the bounded reference and incremental engine.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, AvgRow, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

const SQL: [&str; 2] = [
    "SELECT AVG(v) FROM items",
    "SELECT g, AVG(v) FROM items GROUP BY g",
];
fn schema() -> Schema {
    Schema::new(vec![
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
        Field {
            id: FieldId(3),
            name: "other".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn initial_bag(changes: impl IntoIterator<Item = (AvgRow, i64)>) -> BTreeMap<AvgRow, i64> {
    let mut bag = BTreeMap::new();
    for (row, weight) in changes {
        *bag.entry(row).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    bag
}
fn cuts() -> Vec<String> {
    let s = schema();
    let row = |g: Option<i64>, v: Option<i64>, other| {
        Row::new(
            &s,
            vec![
                g.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
                Value::BigInt(other),
            ],
        )
        .unwrap()
    };
    let a = row(Some(1), Some(1), 9);
    let b = row(Some(1), Some(2), 9);
    let null = row(Some(2), None, 4);
    let snapshots = [
        vec![],
        vec![(a.clone(), 1), (b.clone(), 2), (null.clone(), 1)],
        vec![(b.clone(), 2), (null.clone(), 1)],
    ];
    let changes = [vec![], snapshots[1].clone(), vec![(a.clone(), -1)]];
    let mut output = Vec::new();
    for (index, sql) in SQL.iter().enumerate() {
        let plan = bind(sql, "items", RelationId(1), s.clone()).unwrap();
        let mut engine = AvgEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 32,
                output_rows: 16,
                bytes: 2_000_000,
                work: 10_000_000,
            },
        )
        .unwrap();
        let mut materialized = initial_bag(
            engine
                .output()
                .iter()
                .map(|(row, weight)| (row.to_owned(), weight)),
        );
        for (cut, (rows, delta)) in snapshots.iter().zip(changes.iter()).enumerate() {
            if cut != 0 {
                for (row, weight) in engine
                    .apply(Epoch(cut as u64), RelationId(1), delta)
                    .unwrap()
                    .iter()
                {
                    *materialized.entry(row.to_owned()).or_default() += weight;
                }
            }
            materialized.retain(|_, weight| *weight != 0);
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), rows.clone())]),
                ReferenceLimits {
                    work: 10_000_000,
                    rows: 1000,
                    bytes: 10_000_000,
                },
            )
            .unwrap();
            let records = |entries: Vec<(&[Value], i64)>| {
                let mut records = Vec::new();
                for (values, weight) in entries {
                    assert!(weight > 0);
                    let values = values
                        .iter()
                        .map(|v| match v {
                            Value::Null => "N".to_owned(),
                            Value::BigInt(n) => format!("G{n}"),
                            Value::Numeric(n) => format!("I{n}"),
                            _ => panic!("unexpected AVG output"),
                        })
                        .collect::<Vec<_>>()
                        .join("|");
                    for _ in 0..weight {
                        records.push(values.clone());
                    }
                }
                records.sort();
                records
            };
            let expected = records(
                bag.iter()
                    .map(|(row, weight)| (row.values(), *weight))
                    .collect(),
            );
            let actual = records(
                materialized
                    .iter()
                    .map(|(row, weight)| (row.values(), *weight))
                    .collect(),
            );
            assert_eq!(actual, expected);
            output.push(format!("{cut}:{index}:{}", actual.join(",")));
            if cut == 0 {
                assert!(
                    engine
                        .apply(Epoch(0), RelationId(1), delta)
                        .unwrap()
                        .is_empty()
                );
            }
        }
        assert_eq!(
            engine
                .apply(Epoch(3), RelationId(1), &vec![(a.clone(), -1)])
                .err(),
            Some(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(3));
        assert!(
            engine
                .apply(Epoch(3), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
    }
    output.sort();
    output
}
fn main() {
    if let Some(arg) = std::env::args().nth(1) {
        if arg == "--sql-0" {
            println!("{}", SQL[0]);
            return;
        }
        if arg == "--sql-1" {
            println!("{}", SQL[1]);
            return;
        }
        panic!("unexpected argument");
    }
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use rock_sql::BindError;
    #[test]
    fn raw_expected_cuts() {
        assert_eq!(
            cuts(),
            [
                "0:0:N",
                "0:1:",
                "1:0:I1.6666666666666667",
                "1:1:G1|I1.6666666666666667,G2|N",
                "2:0:I2.0000000000000000",
                "2:1:G1|I2.0000000000000000,G2|N"
            ]
        );
    }
    #[test]
    fn duplicate_initial_output_is_detected() {
        let plan = bind(SQL[0], "items", RelationId(1), schema()).unwrap();
        let engine = AvgEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 32,
                output_rows: 16,
                bytes: 2_000_000,
                work: 10_000_000,
            },
        )
        .unwrap();
        let initial: Vec<_> = engine
            .output()
            .iter()
            .map(|(row, weight)| (row.to_owned(), weight))
            .collect();
        assert_eq!(initial.len(), 1);
        let expected = initial_bag(initial.clone());
        let duplicated = initial_bag(initial.iter().cloned().chain(initial.iter().cloned()));
        assert_ne!(duplicated, expected);
    }
    #[test]
    fn bound_avg_preserves_scale_only_replacement() {
        let s = schema();
        let row = |value| {
            Row::new(
                &s,
                vec![Value::Null, Value::BigInt(value), Value::BigInt(0)],
            )
            .unwrap()
        };
        let one = row(1);
        let two = row(2);
        let plan = bind(SQL[0], "items", RelationId(1), s).unwrap();
        let mut engine = AvgEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 32,
                output_rows: 16,
                bytes: 2_000_000,
                work: 10_000_000,
            },
        )
        .unwrap();
        let mut bag = BTreeMap::<AvgRow, i64>::new();
        for (row, weight) in engine.output().iter() {
            *bag.entry(row.to_owned()).or_default() += weight;
        }
        let multiplier = 99_999_999i64;
        for (epoch, delta, snapshot, expected) in [
            (
                0,
                vec![(one.clone(), 9999), (two.clone(), 1)],
                vec![(one.clone(), 9999), (two.clone(), 1)],
                "1.00010000000000000000",
            ),
            (
                1,
                vec![
                    (one.clone(), 9999 * (multiplier - 1)),
                    (two.clone(), multiplier - 1),
                ],
                vec![(one, 9999 * multiplier), (two, multiplier)],
                "1.0001000000000000",
            ),
        ] {
            for (row, weight) in engine
                .apply(Epoch(epoch), RelationId(1), &delta)
                .unwrap()
                .iter()
            {
                *bag.entry(row.to_owned()).or_default() += weight;
            }
            bag.retain(|_, weight| *weight != 0);
            assert_eq!(bag.len(), 1);
            let (result, weight) = bag.first_key_value().unwrap();
            assert_eq!(*weight, 1);
            let [Value::Numeric(actual)] = result.values() else {
                panic!("AVG output");
            };
            assert_eq!(actual.to_string(), expected);
            let reference = evaluate(
                &plan,
                &Sources::from([(RelationId(1), snapshot)]),
                ReferenceLimits {
                    work: 10_000_000,
                    rows: 1000,
                    bytes: 10_000_000,
                },
            )
            .unwrap();
            let (row, weight) = reference.first_key_value().unwrap();
            assert_eq!(*weight, 1);
            let [Value::Numeric(value)] = row.values() else {
                panic!("reference AVG output");
            };
            assert_eq!(value.to_string(), expected);
        }
    }
    #[test]
    fn unsupported_avg_shapes_remain_closed() {
        for sql in [
            "SELECT AVG(v) FROM items WHERE g > 0",
            "SELECT AVG(*) FROM items",
            "SELECT AVG(DISTINCT v) FROM items",
            "SELECT AVG(v + 1) FROM items",
            "SELECT AVG(v), SUM(v) FROM items",
            "SELECT AVG(v) FILTER (WHERE g > 0) FROM items",
        ] {
            assert!(
                bind(sql, "items", RelationId(1), schema()).is_err(),
                "{sql}"
            );
        }
        let decimal = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::Decimal(rock_core::decimal::DecimalType::new(8, 2).unwrap()),
            nullable: true,
        }])
        .unwrap();
        assert!(bind("SELECT AVG(v) FROM items", "items", RelationId(1), decimal).is_err());
        assert_eq!(
            bind(
                "SELECT AVG(v) FROM items JOIN items b ON items.g = b.g",
                "items",
                RelationId(1),
                schema()
            ),
            Err(BindError::Unsupported)
        );
    }
}
