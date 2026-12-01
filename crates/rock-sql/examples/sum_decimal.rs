//! Original SQL direct DECIMAL SUM against the bounded reference.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_sql::bind;

const SQL: &str = "SELECT SUM(amount) FROM items";
fn transcript() -> Vec<String> {
    let mut result = Vec::new();
    for (index, scale) in [2, -1000, 1000].into_iter().enumerate() {
        let ty = DecimalType::new(if scale == 2 { 8 } else { 1 }, scale).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "amount".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "other".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
        ])
        .unwrap();
        let plan = bind(SQL, "items", RelationId(1), schema.clone()).unwrap();
        let amount = if scale == 2 { 123 } else { 1 };
        let other = if scale == 2 { 456 } else { 2 };
        let row = Row::new(
            &schema,
            vec![
                Value::Decimal(Decimal::new(ty, amount).unwrap()),
                Value::Decimal(Decimal::new(ty, other).unwrap()),
            ],
        )
        .unwrap();
        for (cut, rows) in [vec![], vec![(row, 2)]].into_iter().enumerate() {
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), rows)]),
                ReferenceLimits {
                    work: 2_000_000,
                    rows: 10_000,
                    bytes: 10_000_000,
                },
            )
            .unwrap();
            let (row, weight) = bag.iter().next().expect("ungrouped result");
            assert_eq!(*weight, 1);
            assert_eq!(bag.len(), 1);
            let value = match row.values() {
                [Value::Null] => "N".to_owned(),
                [Value::Numeric(value)] => format!("I{value}"),
                _ => panic!("unexpected SUM"),
            };
            result.push(format!("{index}:{cut}:{value}"));
        }
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    for line in transcript() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_expected() {
        assert_eq!(
            super::transcript(),
            [
                "0:0:N".to_owned(),
                "0:1:I2.46".to_owned(),
                "1:0:N".to_owned(),
                format!("1:1:I2{}", "0".repeat(1000)),
                "2:0:N".to_owned(),
                format!("2:1:I0.{}2", "0".repeat(999))
            ]
        );
    }
}
