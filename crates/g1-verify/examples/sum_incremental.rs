//! Original direct-source SUM SQL through the incremental engine.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;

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

fn apply_delta(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        let next = bag
            .get(row)
            .copied()
            .unwrap_or(0)
            .checked_add(*weight)
            .unwrap();
        assert!(next >= 0, "complete bag multiplicity must be nonnegative");
        if next == 0 {
            bag.remove(row);
        } else {
            bag.insert(row.clone(), next);
        }
    }
}

fn transcript() -> Vec<String> {
    let s = schema();
    let plans: Vec<_> = QUERIES
        .iter()
        .map(|sql| bind(sql, "orders", RelationId(1), s.clone()).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 64,
        output_rows: 32,
        bytes: 2_000_000,
        work: 50_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|plan| SumEngine::new(plan, limits).unwrap())
        .collect();
    let mut bags = [BTreeMap::<Row, i64>::new(), BTreeMap::new()];
    for (engine, bag) in engines.iter().zip(bags.iter_mut()) {
        apply_delta(bag, engine.output());
    }
    let a = row(&s, Some("A"), Some(2), None);
    let an = row(&s, Some("A"), None, Some(9));
    let n = row(&s, None, None, Some(8));
    let b = row(&s, Some("B"), Some(4), None);
    let bn = row(&s, Some("B"), None, Some(7));
    let changes = [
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
    for cut in 0..4 {
        if cut > 0 {
            for (engine, bag) in engines.iter_mut().zip(bags.iter_mut()) {
                if cut == 2 {
                    let prior = engine.output().to_vec();
                    let prior_bag = bag.clone();
                    assert_eq!(
                        engine.apply(
                            Epoch(1),
                            RelationId(1),
                            &vec![(row(&s, Some("missing"), None, None), -1)]
                        ),
                        Err(Error::InvalidMultiplicity)
                    );
                    assert_eq!(engine.epoch(), Epoch(1));
                    assert_eq!(engine.output(), prior);
                    assert_eq!(*bag, prior_bag);
                }
                apply_delta(
                    bag,
                    engine
                        .apply(Epoch((cut - 1) as u64), RelationId(1), &changes[cut - 1])
                        .unwrap(),
                );
            }
        }
        for (index, bag) in bags.iter().enumerate() {
            let mut records = Vec::new();
            for (row, weight) in bag {
                assert!(*weight > 0, "complete bag multiplicity must be positive");
                let record = row
                    .values()
                    .iter()
                    .map(|value| match value {
                        Value::Null => "N".to_owned(),
                        Value::Numeric(n) => format!("I{n}"),
                        Value::Text(t) => format!("T{t}"),
                        _ => panic!("unexpected result"),
                    })
                    .collect::<Vec<_>>()
                    .join("|");
                for _ in 0..*weight {
                    records.push(record.clone());
                }
            }
            records.sort();
            lines.push(format!("{cut}:{index}:{}", records.join(",")));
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
    fn independent_raw_complete_bags() {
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
