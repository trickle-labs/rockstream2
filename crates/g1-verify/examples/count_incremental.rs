//! Original SQL through direct-source incremental COUNT at complete cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

const QUERIES: [&str; 2] = [
    "SELECT COUNT(amount) FROM orders",
    "SELECT region, COUNT(amount) FROM orders GROUP BY region",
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
            region.map_or(Value::Null, |v| Value::Text(v.into())),
            amount.map_or(Value::Null, Value::BigInt),
            other.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn record(bag: &BTreeMap<Row, i64>) -> String {
    let mut rows = Vec::new();
    for (row, &weight) in bag {
        assert!(weight > 0);
        let s = row
            .values()
            .iter()
            .map(|v| match v {
                Value::Null => "N".to_owned(),
                Value::BigInt(n) => format!("I{n}"),
                Value::Text(s) => format!("T{s}"),
                _ => panic!("unexpected value"),
            })
            .collect::<Vec<_>>()
            .join("|");
        for _ in 0..weight {
            rows.push(s.clone());
        }
    }
    rows.sort();
    rows.join(",")
}
fn apply_delta(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        let count = bag
            .get(row)
            .copied()
            .unwrap_or(0)
            .checked_add(*weight)
            .unwrap();
        assert!(count >= 0);
        if count == 0 {
            bag.remove(row);
        } else {
            bag.insert(row.clone(), count);
        }
    }
}
fn transcript() -> Vec<String> {
    let s = schema();
    let a = row(&s, Some("A"), Some(2), None);
    let an = row(&s, Some("A"), None, Some(9));
    let n = row(&s, None, None, Some(8));
    let b = row(&s, Some("B"), Some(4), None);
    let bn = row(&s, Some("B"), None, Some(7));
    let epochs = [
        vec![
            (a.clone(), 2),
            (an.clone(), 1),
            (n.clone(), 1),
            (b.clone(), 1),
        ],
        vec![(a.clone(), -1), (n, -1), (bn.clone(), 1)],
        vec![(a, -1), (an, -1), (b, -1), (bn, -1)],
    ];
    let mut lines = Vec::new();
    for (index, sql) in QUERIES.iter().enumerate() {
        let plan = bind(sql, "orders", RelationId(1), s.clone()).unwrap();
        let limits = Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 2_000_000,
            work: 50_000_000,
        };
        let mut engine = CountEngine::new(&plan, limits).unwrap();
        let mut bag = BTreeMap::new();
        apply_delta(&mut bag, engine.output());
        lines.push(format!("{index}:0:{}", record(&bag)));
        for (epoch, delta) in epochs.iter().enumerate() {
            if epoch == 1 {
                let before = engine.output().to_vec();
                assert_eq!(
                    engine.apply(
                        Epoch(1),
                        RelationId(1),
                        &vec![(row(&s, Some("X"), Some(1), None), -1)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), Epoch(1));
                assert_eq!(engine.output(), before);
            }
            apply_delta(
                &mut bag,
                engine
                    .apply(Epoch(epoch as u64), RelationId(1), delta)
                    .unwrap(),
            );
            lines.push(format!("{index}:{}:{}", epoch + 1, record(&bag)));
        }
    }
    lines
}
fn main() {
    for line in transcript() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn emitted_cuts_match_raw_bags() {
        assert_eq!(
            super::transcript(),
            [
                "0:0:I0",
                "0:1:I3",
                "0:2:I2",
                "0:3:I0",
                "1:0:",
                "1:1:N|I0,TA|I2,TB|I1",
                "1:2:TA|I1,TB|I1",
                "1:3:"
            ]
        );
    }
    #[test]
    fn filtered_count_preserves_excluded_source_rows() {
        use super::*;
        let plan = bind(
            "SELECT COUNT(amount) FROM orders WHERE amount > 0",
            "orders",
            RelationId(1),
            schema(),
        )
        .unwrap();
        let limits = Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 2_000_000,
            work: 50_000_000,
        };
        let s = schema();
        let selected = row(&s, Some("A"), Some(2), None);
        let excluded = row(&s, Some("B"), Some(0), None);
        let null = row(&s, None, None, None);
        let mut engine = CountEngine::new(&plan, limits).unwrap();
        let mut bag = BTreeMap::new();
        apply_delta(&mut bag, engine.output());
        assert_eq!(record(&bag), "I0");
        apply_delta(
            &mut bag,
            engine
                .apply(
                    Epoch(0),
                    RelationId(1),
                    &vec![(selected, 2), (excluded.clone(), 1), (null, 1)],
                )
                .unwrap(),
        );
        assert_eq!(record(&bag), "I2");
        assert_eq!(
            engine.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(1));
        assert!(
            engine
                .apply(Epoch(1), RelationId(1), &vec![(excluded, -1)])
                .unwrap()
                .is_empty()
        );
        assert_eq!(record(&bag), "I2");
    }
}
