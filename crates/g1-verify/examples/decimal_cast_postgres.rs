//! SQL CAST complete cuts for independent PostgreSQL comparison.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Limits};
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
fn main() {
    for line in transcript(QUERY).into_iter().chain(transcript(WRONG)) {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    use super::*;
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
