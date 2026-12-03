//! Original SQL DECIMAL SUM at complete incremental cuts.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;

const SQL: &str = "SELECT SUM(amount), g, g FROM items GROUP BY g";

fn apply(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        let n = bag
            .get(row)
            .copied()
            .unwrap_or(0)
            .checked_add(*weight)
            .unwrap();
        assert!(n >= 0);
        if n == 0 {
            bag.remove(row);
        } else {
            bag.insert(row.clone(), n);
        }
    }
}

fn cuts() -> Vec<String> {
    let mut result = Vec::new();
    for (index, scale) in [2, -1000, 1000].into_iter().enumerate() {
        let ty = DecimalType::new(if scale == 2 { 8 } else { 1 }, scale).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "g".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "amount".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
            Field {
                id: FieldId(3),
                name: "other".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
        ])
        .unwrap();
        let row = |amount: Option<i128>, other: i128| {
            Row::new(
                &schema,
                vec![
                    Value::BigInt(1),
                    amount.map_or(Value::Null, |v| {
                        Value::Decimal(Decimal::new(ty, v).unwrap())
                    }),
                    Value::Decimal(Decimal::new(ty, other).unwrap()),
                ],
            )
            .unwrap()
        };
        let plan = bind(SQL, "items", RelationId(1), schema.clone()).unwrap();
        let mut engine = SumEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 64,
                output_rows: 32,
                bytes: 5_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let a = row(
            Some(if scale == 2 { 123 } else { 1 }),
            if scale == 2 { 456 } else { 2 },
        );
        let null = row(None, if scale == 2 { 456 } else { 2 });
        let mut bag = BTreeMap::<Row, i64>::new();
        apply(&mut bag, engine.output());
        assert!(bag.is_empty());
        result.push(format!("{index}:0:"));
        for (epoch, changes) in [
            vec![(a.clone(), 2), (null.clone(), 1)],
            vec![(a.clone(), -1)],
            vec![(a.clone(), -1)],
            vec![(null, -1)],
        ]
        .into_iter()
        .enumerate()
        {
            if epoch == 1 {
                let before = engine.output().to_vec();
                assert_eq!(
                    engine.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -3)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), Epoch(1));
                assert_eq!(engine.output(), before);
            }
            apply(
                &mut bag,
                engine
                    .apply(Epoch(epoch as u64), RelationId(1), &changes)
                    .unwrap(),
            );
            let rendered = bag
                .iter()
                .map(|(row, weight)| match row.values() {
                    [Value::Numeric(n), Value::BigInt(1), Value::BigInt(1)] => {
                        assert_eq!(n.scale(), scale);
                        format!("I{n}:1:1:{weight}")
                    }
                    [Value::Null, Value::BigInt(1), Value::BigInt(1)] => format!("N:1:1:{weight}"),
                    _ => panic!("unexpected projected SUM row"),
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
        return;
    }
    for line in cuts() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_complete_cuts() {
        let mut expected = Vec::new();
        for (index, one, two) in [
            (0, "1.23".to_owned(), "2.46".to_owned()),
            (
                1,
                format!("1{}", "0".repeat(1000)),
                format!("2{}", "0".repeat(1000)),
            ),
            (
                2,
                format!("0.{}1", "0".repeat(999)),
                format!("0.{}2", "0".repeat(999)),
            ),
        ] {
            expected.extend([
                format!("{index}:0:"),
                format!("{index}:1:I{two}:1:1:1"),
                format!("{index}:2:I{one}:1:1:1"),
                format!("{index}:3:N:1:1:1"),
                format!("{index}:4:"),
            ]);
        }
        assert_eq!(super::cuts(), expected);
    }
}
