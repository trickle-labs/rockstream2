//! SQL CAST complete cuts for independent PostgreSQL comparison.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

const QUERY: &str = "SELECT CAST(v AS NUMERIC(4,1)) AS x FROM t";
const WRONG: &str = "SELECT CAST(other AS NUMERIC(4,1)) AS x FROM t";

fn schema() -> Schema {
    let ty = LogicalType::Decimal(DecimalType::new(8, 2).unwrap());
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "other".into(),
            data_type: ty,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(v: Option<i128>, other: Option<i128>) -> Row {
    let ty = DecimalType::new(8, 2).unwrap();
    let value = |n: Option<i128>| {
        n.map_or(Value::Null, |n| {
            Value::Decimal(Decimal::new(ty, n).unwrap())
        })
    };
    Row::new(&schema(), vec![value(v), value(other)]).unwrap()
}
fn transcript(query: &str) -> Vec<String> {
    let plan = bind(query, "t", RelationId(1), schema()).unwrap();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 16,
            output_rows: 16,
            bytes: 1_000_000,
            work: 1_000_000,
        },
    )
    .unwrap();
    let a = row(Some(123), Some(777));
    let b = row(Some(124), Some(888));
    let c = row(Some(-125), Some(999));
    let d = row(None, Some(111));
    let changes = [
        vec![
            (a.clone(), 1),
            (b.clone(), 2),
            (c.clone(), 1),
            (d.clone(), 1),
        ],
        vec![(b.clone(), -1), (c.clone(), -1)],
        vec![(a.clone(), -1), (b.clone(), -1), (d.clone(), -1)],
    ];
    let snapshots = [
        changes[0].clone(),
        vec![(a.clone(), 1), (b.clone(), 1), (d.clone(), 1)],
        vec![],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut lines = vec!["0|".to_string()];
    for (epoch, (change, snapshot)) in changes.iter().zip(snapshots).enumerate() {
        for (row, weight) in engine
            .apply(Epoch(epoch as u64), RelationId(1), change)
            .unwrap()
        {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, count| *count != 0);
        assert_eq!(
            bag,
            evaluate(
                &plan,
                &Sources::from([(RelationId(1), snapshot)]),
                ReferenceLimits {
                    work: 1_000_000,
                    rows: 100,
                    bytes: 1_000_000
                }
            )
            .unwrap()
        );
        let mut rows = bag
            .iter()
            .map(|(row, count)| {
                let key = match row.values() {
                    [Value::Decimal(v)] => v.coefficient().to_string(),
                    [Value::Null] => "N".into(),
                    _ => panic!("unexpected CAST output"),
                };
                format!("{key}:{count}")
            })
            .collect::<Vec<_>>();
        rows.sort();
        lines.push(format!("{}|{}", epoch + 1, rows.join(",")));
    }
    lines
}
const PREDICATE_SQL: &str = "SELECT v FROM t WHERE CAST(v AS NUMERIC(4,1)) > threshold";
fn predicate_transcript() -> Vec<String> {
    let source = DecimalType::new(8, 2).unwrap();
    let target = DecimalType::new(4, 1).unwrap();
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "threshold".into(),
            data_type: LogicalType::Decimal(target),
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "other".into(),
            data_type: LogicalType::Decimal(target),
            nullable: true,
        },
    ])
    .unwrap();
    let row = |v: Option<i128>, t: Option<i128>, other: Option<i128>| {
        Row::new(
            &input,
            vec![
                v.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(source, n).unwrap())
                }),
                t.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(target, n).unwrap())
                }),
                other.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(target, n).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let plan = bind(PREDICATE_SQL, "t", RelationId(1), input.clone()).unwrap();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 32,
            output_rows: 16,
            bytes: 2_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let yes = row(Some(125), Some(12), Some(14));
    let no = row(Some(-125), Some(-12), Some(-14));
    let null_v = row(None, Some(12), Some(14));
    let null_t = row(Some(125), None, Some(14));
    let bad = row(Some(99995), Some(0), Some(0));
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut lines = Vec::new();
    for (cut, delta) in [
        vec![],
        vec![(yes.clone(), 2), (no, 1), (null_v, 1), (null_t, 1)],
        vec![(yes, -1)],
    ]
    .into_iter()
    .enumerate()
    {
        if cut == 2 {
            assert_eq!(
                engine.apply(Epoch(2), RelationId(1), &vec![(bad.clone(), 1)]),
                Err(Error::Overflow)
            );
            assert_eq!(engine.epoch(), Epoch(2));
        }
        for (row, w) in engine
            .apply(Epoch(cut as u64), RelationId(1), &delta)
            .unwrap()
        {
            *bag.entry(row.clone()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
        let encoded = bag
            .iter()
            .map(|(r, w)| match r.values() {
                [Value::Decimal(v)] => format!("{}:{w}", v.coefficient()),
                _ => panic!("unexpected predicate output"),
            })
            .collect::<Vec<_>>()
            .join(",");
        lines.push(format!("{cut}|{encoded}"));
    }
    lines
}
fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("--predicate-sql") => {
            println!("{PREDICATE_SQL}");
            return;
        }
        Some("--predicate") => {
            for line in predicate_transcript() {
                println!("{line}");
            }
            return;
        }
        _ => {}
    }
    for line in transcript(QUERY).into_iter().chain(transcript(WRONG)) {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cast_greater_cuts_have_independent_raw_expectations() {
        assert_eq!(predicate_transcript(), ["0|", "1|125:2", "2|125:1"]);
    }
    #[test]
    fn complete_cuts_have_independent_raw_expected_values() {
        assert_eq!(
            transcript(QUERY),
            ["0|", "1|-13:1,12:3,N:1", "2|12:2,N:1", "3|"]
        );
        assert_eq!(
            transcript(WRONG),
            ["0|", "1|100:1,11:1,78:1,89:2", "2|11:1,78:1,89:1", "3|"]
        );
    }
}
