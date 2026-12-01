//! Same-descriptor DECIMAL ordering through SQL, reference and engine.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: &str = "SELECT id FROM items WHERE a > b";
fn schema(scale: i16) -> Schema {
    let ty = LogicalType::Decimal(DecimalType::new(38, scale).unwrap());
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "a".into(),
            data_type: ty,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "b".into(),
            data_type: ty,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(scale: i16, id: i64, a: Option<i128>, b: Option<i128>) -> Row {
    let ty = DecimalType::new(38, scale).unwrap();
    let val = |v: Option<i128>| {
        v.map_or(Value::Null, |n| {
            Value::Decimal(Decimal::new(ty, n).unwrap())
        })
    };
    Row::new(&schema(scale), vec![Value::BigInt(id), val(a), val(b)]).unwrap()
}
fn cuts(scale: i16) -> Vec<String> {
    let plan = bind(SQL, "items", RelationId(1), schema(scale)).unwrap();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 64,
            output_rows: 32,
            bytes: 5_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let a = row(scale, 1, Some(2), Some(1));
    let b = row(scale, 2, Some(-2), Some(-1));
    let b2 = row(scale, 2, Some(2), Some(-1));
    let n = row(scale, 3, None, Some(0));
    let equal = row(scale, 4, Some(1), Some(1));
    let neg = row(scale, 5, Some(-1), Some(-2));
    let snapshots = [
        vec![],
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (n.clone(), 1),
            (equal.clone(), 1),
            (neg.clone(), 1),
        ],
        vec![
            (a.clone(), 1),
            (b2.clone(), 1),
            (n.clone(), 1),
            (equal.clone(), 1),
            (neg.clone(), 1),
        ],
        vec![],
    ];
    let changes = [
        snapshots[1].clone(),
        vec![(a.clone(), -1), (b.clone(), -1), (b2.clone(), 1)],
        vec![(a, -1), (b2, -1), (n.clone(), -1), (equal, -1), (neg, -1)],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut result = vec!["0|".to_owned()];
    for (i, delta) in changes.into_iter().enumerate() {
        if i == 1 {
            let prior = bag.clone();
            assert_eq!(
                engine.apply(Epoch(1), RelationId(1), &vec![(n.clone(), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(bag, prior);
        }
        for (r, w) in engine
            .apply(Epoch(i as u64), RelationId(1), &delta)
            .unwrap()
        {
            let n = bag.get(r).copied().unwrap_or(0).checked_add(*w).unwrap();
            assert!(n >= 0);
            if n == 0 {
                bag.remove(r);
            } else {
                bag.insert(r.clone(), n);
            }
        }
        let batch = evaluate(
            &plan,
            &Sources::from([(RelationId(1), snapshots[i + 1].clone())]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        assert_eq!(bag, batch);
        let records = bag
            .iter()
            .map(|(r, w)| {
                assert!(*w > 0);
                let [Value::BigInt(id)] = r.values() else {
                    panic!("id")
                };
                format!("{id}:{w}")
            })
            .collect::<Vec<_>>()
            .join(",");
        result.push(format!("{}|{records}", i + 1));
    }
    result
}
fn main() {
    let arg = std::env::args().nth(1).unwrap_or_else(|| "2".into());
    if arg == "--sql" {
        println!("{SQL}");
        return;
    }
    let scale: i16 = arg.parse().unwrap();
    for cut in cuts(scale) {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn count_expression_counts_false_but_not_null() {
        use super::*;
        use rock_engine::CountEngine;
        let plan = bind(
            "SELECT COUNT(a > b) FROM items",
            "items",
            RelationId(1),
            schema(2),
        )
        .unwrap();
        let mut engine = CountEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 32,
                output_rows: 16,
                bytes: 5_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
        let two = Row::new(plan.schema(), vec![Value::BigInt(2)]).unwrap();
        let input = vec![
            (row(2, 1, Some(2), Some(1)), 1),
            (row(2, 2, Some(1), Some(2)), 1),
            (row(2, 3, None, Some(0)), 1),
        ];
        assert_eq!(
            engine.apply(Epoch(0), RelationId(1), &input).unwrap(),
            &[(zero, -1), (two, 1)]
        );
        let expected =
            BTreeMap::from([(Row::new(plan.schema(), vec![Value::BigInt(2)]).unwrap(), 1)]);
        assert_eq!(
            evaluate(
                &plan,
                &Sources::from([(RelationId(1), input)]),
                ReferenceLimits {
                    rows: 1000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            expected
        );
    }

    #[test]
    fn raw_cuts() {
        for scale in [-1000, 2, 1000] {
            assert_eq!(
                super::cuts(scale),
                ["0|", "1|1:2,5:1", "2|1:1,2:1,5:1", "3|"]
            );
        }
    }
}
