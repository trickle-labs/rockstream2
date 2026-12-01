//! Original SQL BIGINT AVG through the bounded reference only.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, Error, Limits};
use rock_sql::bind;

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
    let inputs = [
        vec![],
        vec![(a, 1), (b.clone(), 2), (null.clone(), 1)],
        vec![(b, 2), (null, 1)],
    ];
    let mut output = Vec::new();
    for (cut, rows) in inputs.into_iter().enumerate() {
        for (index, sql) in SQL.iter().enumerate() {
            let plan = bind(sql, "items", RelationId(1), s.clone()).unwrap();
            assert!(matches!(
                AvgEngine::new(
                    &plan,
                    Limits {
                        input_rows: 16,
                        state_rows: 32,
                        output_rows: 16,
                        bytes: 2_000_000,
                        work: 10_000_000
                    }
                ),
                Err(Error::UnsupportedPlan)
            ));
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
            let mut records = Vec::new();
            for (row, weight) in bag {
                assert!(weight > 0);
                let values = row
                    .values()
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
            output.push(format!("{cut}:{index}:{}", records.join(",")));
        }
    }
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
