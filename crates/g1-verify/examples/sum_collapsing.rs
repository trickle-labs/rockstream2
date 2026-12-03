//! SQL-bound key-dropping SUM epochs, compared with PostgreSQL complete cuts.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;

const SQL: &str = "SELECT SUM(v) FROM items GROUP BY g";
const EXPR_SQL: &str = "SELECT SUM(v + 1) FROM items GROUP BY g";

fn cuts(decimal: bool, expr: bool) -> Vec<String> {
    let ty = DecimalType::new(8, 2).unwrap();
    let numeric = if decimal {
        LogicalType::Decimal(ty)
    } else {
        LogicalType::BigInt
    };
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
            data_type: numeric,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "other".into(),
            data_type: numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let row = |g: Option<i64>, value: Option<i64>, other: Option<i64>| {
        let convert = |v: Option<i64>| {
            v.map_or(Value::Null, |v| {
                if decimal {
                    Value::Decimal(Decimal::new(ty, i128::from(v) * 100).unwrap())
                } else {
                    Value::BigInt(v)
                }
            })
        };
        Row::new(
            &schema,
            vec![
                g.map_or(Value::Null, Value::BigInt),
                convert(value),
                convert(other),
            ],
        )
        .unwrap()
    };
    let p = bind(
        if expr { EXPR_SQL } else { SQL },
        "items",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let mut engine = SumEngine::new(
        &p,
        Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 32,
            bytes: 2_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let a = row(Some(1), Some(4), Some(8));
    let b = row(Some(2), Some(4), Some(9));
    let n = row(None, None, Some(7));
    let c = row(Some(1), Some(5), Some(6));
    let epochs = [
        vec![(a.clone(), 1), (b.clone(), 1), (n.clone(), 1)],
        vec![(a, -1), (c.clone(), 1)],
        vec![(b, -1), (n, -1), (c, -1)],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut out = Vec::new();
    let update = |bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)], cut| {
        for (row, weight) in changes {
            let next = bag
                .get(row)
                .copied()
                .unwrap_or(0)
                .checked_add(*weight)
                .unwrap();
            assert!(next >= 0);
            if next == 0 {
                bag.remove(row);
            } else {
                bag.insert(row.clone(), next);
            }
        }
        let mut encoded = bag
            .iter()
            .map(|(row, weight)| {
                assert!(*weight > 0);
                let [value] = row.values() else {
                    panic!("one aggregate");
                };
                let value = match value {
                    Value::Null => "N".to_owned(),
                    Value::Numeric(n) => format!("I{n}"),
                    _ => panic!("numeric aggregate"),
                };
                format!("{value}:{weight}")
            })
            .collect::<Vec<_>>();
        encoded.sort();
        format!("{cut}|{}", encoded.join(","))
    };
    out.push(update(&mut bag, engine.output(), 0));
    for (epoch, changes) in epochs.into_iter().enumerate() {
        if epoch == 1 {
            assert_eq!(
                engine.apply(
                    Epoch(1),
                    RelationId(1),
                    &vec![(row(Some(99), Some(9), None), -1)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
        }
        out.push(update(
            &mut bag,
            engine
                .apply(Epoch(epoch as u64), RelationId(1), &changes)
                .unwrap(),
            epoch + 1,
        ));
    }
    out
}
fn main() {
    let arg = std::env::args().nth(1);
    if arg.as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    if arg.as_deref() == Some("--sql-expr") {
        println!("{EXPR_SQL}");
        return;
    }
    for (kind, (decimal, expr)) in [(false, false), (true, false), (false, true)]
        .into_iter()
        .enumerate()
    {
        for line in cuts(decimal, expr) {
            println!("{kind}:{line}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(false, false),
            ["0|", "1|I4:2,N:1", "2|I4:1,I5:1,N:1", "3|"]
        );
        assert_eq!(
            super::cuts(true, false),
            ["0|", "1|I4.00:2,N:1", "2|I4.00:1,I5.00:1,N:1", "3|"]
        );
        assert_eq!(
            super::cuts(false, true),
            ["0|", "1|I5:2,N:1", "2|I5:1,I6:1,N:1", "3|"]
        );
    }
}
