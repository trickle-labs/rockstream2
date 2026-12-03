//! Original SQL filtered SUM at complete incremental cuts.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;

const SQL: &str = "SELECT g, SUM(v) FROM t WHERE flag > 0 GROUP BY g";

fn cuts() -> Vec<String> {
    let mut result = Vec::new();
    for (index, decimal) in [false, true].into_iter().enumerate() {
        let ty = DecimalType::new(8, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "g".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "flag".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(3),
                name: "v".into(),
                data_type: if decimal {
                    LogicalType::Decimal(ty)
                } else {
                    LogicalType::BigInt
                },
                nullable: true,
            },
        ])
        .unwrap();
        let row = |flag: Option<i64>, value: Option<i128>| {
            Row::new(
                &schema,
                vec![
                    Value::BigInt(1),
                    flag.map_or(Value::Null, Value::BigInt),
                    value.map_or(Value::Null, |v| {
                        if decimal {
                            Value::Decimal(Decimal::new(ty, v).unwrap())
                        } else {
                            Value::BigInt(i64::try_from(v).unwrap())
                        }
                    }),
                ],
            )
            .unwrap()
        };
        let plan = bind(SQL, "t", RelationId(1), schema.clone()).unwrap();
        let mut engine = SumEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 64,
                output_rows: 32,
                bytes: 2_000_000,
                work: 50_000_000,
            },
        )
        .unwrap();
        let mut bag = BTreeMap::<Row, i64>::new();
        for (row, weight) in engine.output() {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
        assert!(bag.is_empty());
        result.push(format!("{index}:0:"));
        let a = row(Some(1), Some(123));
        let null = row(Some(2), None);
        let excluded = row(Some(0), Some(99));
        let unknown = row(None, Some(88));
        let epochs = [
            vec![
                (a.clone(), 2),
                (null.clone(), 1),
                (excluded.clone(), 1),
                (unknown.clone(), 1),
            ],
            vec![(a.clone(), -2), (excluded.clone(), -1), (unknown, -1)],
            vec![(null, -1)],
        ];
        for (epoch, changes) in epochs.into_iter().enumerate() {
            if epoch == 1 {
                let before = engine.output().to_vec();
                assert_eq!(
                    engine.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), Epoch(1));
                assert_eq!(engine.output(), before);
            }
            for (r, weight) in engine
                .apply(Epoch(epoch as u64), RelationId(1), &changes)
                .unwrap()
            {
                let n = bag
                    .get(r)
                    .copied()
                    .unwrap_or(0)
                    .checked_add(*weight)
                    .unwrap();
                assert!(n >= 0);
                if n == 0 {
                    bag.remove(r);
                } else {
                    bag.insert(r.clone(), n);
                }
            }
            let rendered = bag
                .iter()
                .map(|(r, weight)| match r.values() {
                    [Value::BigInt(g), Value::Numeric(v)] => format!("{g}:I{v}:{weight}"),
                    [Value::BigInt(g), Value::Null] => format!("{g}:N:{weight}"),
                    _ => panic!("unexpected SUM output"),
                })
                .collect::<Vec<_>>()
                .join(",");
            result.push(format!("{index}:{}:{rendered}", epoch + 1));
        }
    }
    result
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
    } else {
        for line in cuts() {
            println!("{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0:0:",
                "0:1:1:I246:1",
                "0:2:1:N:1",
                "0:3:",
                "1:0:",
                "1:1:1:I2.46:1",
                "1:2:1:N:1",
                "1:3:"
            ]
        );
    }
}
