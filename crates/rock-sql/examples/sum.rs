//! Original SQL SUM over complete snapshots in the bounded batch reference.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_sql::bind;

const QUERIES: [&str; 2] = [
    "SELECT SUM(amount) AS total FROM orders",
    "SELECT o.region AS r, SUM(o.amount) AS total FROM orders AS o GROUP BY o.region",
];
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(0),
            name: "region".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(1),
            name: "amount".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "other".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, region: Option<&str>, amount: Option<i64>, other: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            region.map_or(Value::Null, |x| Value::Text(x.into())),
            amount.map_or(Value::Null, Value::BigInt),
            other.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn transcript() -> Vec<String> {
    let s = schema();
    let a = row(&s, Some("A"), Some(2), None);
    let an = row(&s, Some("A"), None, Some(9));
    let n = row(&s, None, None, Some(8));
    let b = row(&s, Some("B"), Some(4), None);
    let bn = row(&s, Some("B"), None, Some(7));
    let cuts = [
        vec![],
        vec![(a.clone(), 2), (an.clone(), 1), (n, 1), (b.clone(), 1)],
        vec![(a, 1), (an, 1), (b, 1), (bn, 1)],
        vec![],
    ];
    let mut output = Vec::new();
    for (cut, rows) in cuts.into_iter().enumerate() {
        for (index, sql) in QUERIES.iter().enumerate() {
            let plan = bind(sql, "orders", RelationId(1), s.clone()).unwrap();
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), rows.clone())]),
                ReferenceLimits {
                    work: 10_000_000,
                    rows: 100_000,
                    bytes: 100_000_000,
                },
            )
            .unwrap();
            let mut records = Vec::new();
            for (row, weight) in bag {
                let record = row
                    .values()
                    .iter()
                    .map(|v| match v {
                        Value::Null => "N".to_owned(),
                        Value::Numeric(n) => format!("I{n}"),
                        Value::Text(t) => format!("T{t}"),
                        _ => panic!("unexpected result"),
                    })
                    .collect::<Vec<_>>()
                    .join("|");
                for _ in 0..weight {
                    records.push(record.clone());
                }
            }
            records.sort();
            output.push(format!("{cut}:{index}:{}", records.join(",")));
        }
    }
    output
}
fn main() {
    for line in transcript() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_expected_bags() {
        assert_eq!(
            super::transcript(),
            [
                "0:0:N",
                "0:1:",
                "1:0:I8",
                "1:1:N|N,TA|I4,TB|I4",
                "2:0:I6",
                "2:1:TA|I2,TB|I4",
                "3:0:N",
                "3:1:"
            ]
        );
    }
}
