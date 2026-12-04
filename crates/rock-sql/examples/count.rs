//! SQL-to-reference transcript compared with the original SQL in PostgreSQL.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_sql::bind;

fn main() {
    let schema = Schema::new(vec![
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
    .unwrap();
    let row = |region: Option<&str>, amount: Option<i64>, other: Option<i64>| {
        Row::new(
            &schema,
            vec![
                region.map_or(Value::Null, |v| Value::Text(v.into())),
                amount.map_or(Value::Null, Value::BigInt),
                other.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let a = row(Some("A"), Some(2), None);
    let a_null = row(Some("A"), None, Some(9));
    let null = row(None, None, Some(8));
    let b = row(Some("B"), Some(4), None);
    let b_null = row(Some("B"), None, Some(7));
    let cuts = [
        vec![],
        vec![
            (a.clone(), 2),
            (a_null.clone(), 1),
            (null, 1),
            (b.clone(), 1),
        ],
        vec![(a, 1), (a_null, 1), (b, 1), (b_null, 1)],
        vec![],
    ];
    let queries = [
        "SELECT COUNT(*) AS n FROM orders",
        "SELECT COUNT(amount) AS n FROM orders",
        "SELECT o.region AS r, COUNT(o.amount) AS n FROM orders AS o GROUP BY o.region",
        "SELECT COUNT(amount) AS n FROM orders GROUP BY region",
        "SELECT region AS r, COUNT(*) AS n FROM orders WHERE amount > 0 GROUP BY region",
        "SELECT COUNT(other) AS n FROM orders",
        "SELECT COUNT(region) AS n FROM orders",
        "SELECT region AS r, COUNT(region) AS n FROM orders GROUP BY region",
    ];
    for (cut, rows) in cuts.into_iter().enumerate() {
        for (index, sql) in queries.iter().enumerate() {
            let plan = bind(sql, "orders", RelationId(1), schema.clone()).unwrap();
            let sources = Sources::from([(RelationId(1), rows.clone())]);
            let result = evaluate(
                &plan,
                &sources,
                ReferenceLimits {
                    work: 10_000_000,
                    rows: 100_000,
                    bytes: 100_000_000,
                },
            )
            .unwrap();
            let mut records = Vec::new();
            for (row, weight) in result {
                let record = row
                    .values()
                    .iter()
                    .map(|value| match value {
                        Value::Null => "N".to_owned(),
                        Value::BigInt(v) => format!("I{v}"),
                        Value::Text(v) => format!("T{v}"),
                        _ => panic!("unexpected output type"),
                    })
                    .collect::<Vec<_>>()
                    .join("|");
                for _ in 0..weight {
                    records.push(record.clone());
                }
            }
            records.sort();
            println!("{cut}:{index}:{}", records.join(","));
        }
    }
}
