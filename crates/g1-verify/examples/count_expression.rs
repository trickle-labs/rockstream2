//! Original SQL COUNT(expression) through the bounded incremental engine.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

const SQL: &str = "SELECT COUNT(v + 1) FROM items WHERE flag > 0 GROUP BY g";
fn schema() -> Schema {
    Schema::new(
        ["g", "v", "flag", "other"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Field {
                id: FieldId(i as u64 + 1),
                name: name.into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(g: i64, v: Option<i64>, flag: Option<i64>, other: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            Value::BigInt(g),
            v.map_or(Value::Null, Value::BigInt),
            flag.map_or(Value::Null, Value::BigInt),
            other.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn cuts() -> Vec<String> {
    let plan = bind(SQL, "items", RelationId(1), schema()).unwrap();
    let mut engine = CountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 64,
            output_rows: 32,
            bytes: 2_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let a = row(1, Some(4), Some(1), Some(9));
    let b = row(2, Some(4), Some(1), Some(8));
    let n = row(3, None, Some(1), Some(7));
    let excluded = row(4, Some(i64::MAX), Some(0), Some(8));
    let unknown = row(5, Some(i64::MAX), None, Some(9));
    let a2 = row(1, None, Some(1), Some(9));
    let cuts = [
        vec![],
        vec![
            (a.clone(), 1),
            (b.clone(), 1),
            (n.clone(), 1),
            (excluded.clone(), 1),
            (unknown.clone(), 1),
        ],
        vec![
            (a2.clone(), 1),
            (b.clone(), 1),
            (n.clone(), 1),
            (excluded.clone(), 1),
            (unknown.clone(), 1),
        ],
        vec![],
    ];
    let epochs = [
        cuts[1].clone(),
        vec![(a, -1), (a2.clone(), 1)],
        vec![
            (a2, -1),
            (b, -1),
            (n, -1),
            (excluded.clone(), -1),
            (unknown, -1),
        ],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let update = |bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)], cut| {
        for (row, weight) in delta {
            let next = bag
                .get(row)
                .copied()
                .unwrap_or(0)
                .checked_add(*weight)
                .unwrap();
            assert!(next >= 0);
            if next == 0 {
                bag.remove(row);
            } else {
                bag.insert(row.clone(), next);
            }
        }
        let mut out = Vec::new();
        for (row, weight) in bag.iter() {
            assert!(*weight > 0);
            let [Value::BigInt(count)] = row.values() else {
                panic!("count output");
            };
            out.push(format!("{count}:{weight}"));
        }
        out.sort();
        format!("{cut}|{}", out.join(","))
    };
    let mut result = vec![update(&mut bag, engine.output(), 0)];
    for (i, changes) in epochs.into_iter().enumerate() {
        if i == 1 {
            let before = engine.output().to_vec();
            assert_eq!(
                engine.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), before);
            let bad = row(6, Some(i64::MAX), Some(1), None);
            assert_eq!(
                engine.apply(Epoch(1), RelationId(1), &vec![(bad.clone(), 1)]),
                Err(Error::Overflow)
            );
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), before);
            assert_eq!(
                engine.apply(Epoch(1), RelationId(1), &vec![(bad, -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), before);
        }
        result.push(update(
            &mut bag,
            engine
                .apply(Epoch(i as u64), RelationId(1), &changes)
                .unwrap(),
            i + 1,
        ));
        let reference = evaluate(
            &plan,
            &Sources::from([(RelationId(1), cuts[i + 1].clone())]),
            ReferenceLimits {
                work: 5_000_000,
                rows: 10_000,
                bytes: 5_000_000,
            },
        )
        .unwrap();
        assert_eq!(bag, reference);
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_complete_cuts() {
        assert_eq!(super::cuts(), ["0|", "1|0:1,1:2", "2|0:2,1:1", "3|"]);
    }
}
