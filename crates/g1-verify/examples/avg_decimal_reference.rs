//! Typed DECIMAL AVG reference snapshots compared with original PostgreSQL SQL.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

const SQL: &str = "SELECT AVG(v) FROM items";

fn cuts() -> Vec<String> {
    let ty = DecimalType::new(22, 20).unwrap();
    let schema = Schema::new(
        ["v", "other"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Field {
                id: FieldId(i as u64 + 1),
                name: name.into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            })
            .collect(),
    )
    .unwrap();
    let plan = Plan::avg_decimal(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        FieldId(1),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let row = |v: Option<i128>| {
        let value = |n| Value::Decimal(Decimal::new(ty, n).unwrap());
        Row::new(
            &schema,
            vec![
                v.map_or(Value::Null, value),
                value(400_000_000_000_000_000_000),
            ],
        )
        .unwrap()
    };
    let pos = row(Some(100_000_000_000_000_000_001));
    let neg = row(Some(-100_000_000_000_000_000_001));
    let zero = row(Some(0));
    let null = row(None);
    let snapshots = [
        vec![],
        vec![(pos, 1), (zero.clone(), 1), (null.clone(), 1)],
        vec![(neg, 1), (zero, 1), (null.clone(), 1)],
        vec![(null, 1)],
        vec![],
    ];
    snapshots
        .into_iter()
        .enumerate()
        .map(|(cut, rows)| {
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), rows)]),
                ReferenceLimits {
                    rows: 1000,
                    bytes: 100_000_000,
                    work: 100_000_000,
                },
            )
            .unwrap();
            assert_eq!(bag.len(), 1);
            let (row, weight) = bag.first_key_value().unwrap();
            assert_eq!(*weight, 1);
            match row.values() {
                [Value::Null] => format!("{cut}|N"),
                [Value::Numeric(n)] => format!("{cut}|I{n}"),
                _ => panic!("AVG output"),
            }
        })
        .collect()
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
    } else {
        for cut in cuts() {
            println!("{cut}");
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
                "0|N",
                "1|I0.50000000000000000001",
                "2|I-0.50000000000000000001",
                "3|N",
                "4|N"
            ]
        );
    }
}
