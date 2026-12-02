//! Selected original-SQL narrow projection/filter cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: &str = "SELECT s, i FROM items WHERE s = s2";
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "s".into(),
            data_type: LogicalType::SmallInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "s2".into(),
            data_type: LogicalType::SmallInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "i".into(),
            data_type: LogicalType::Integer,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(s: Option<i16>, s2: Option<i16>, i: Option<i32>) -> Row {
    Row::new(
        &schema(),
        vec![
            s.map_or(Value::Null, Value::SmallInt),
            s2.map_or(Value::Null, Value::SmallInt),
            i.map_or(Value::Null, Value::Integer),
        ],
    )
    .unwrap()
}
fn cuts() -> Vec<String> {
    let plan = bind(SQL, "items", RelationId(1), schema()).unwrap();
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|f| f.data_type)
            .collect::<Vec<_>>(),
        [LogicalType::SmallInt, LogicalType::Integer]
    );
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 32,
            output_rows: 16,
            bytes: 2_000_000,
            work: 10_000_000,
        },
    )
    .unwrap();
    let a = row(Some(i16::MIN), Some(i16::MIN), Some(i32::MIN));
    let b = row(Some(i16::MAX), Some(0), Some(i32::MAX));
    let n = row(None, None, None);
    let d = row(Some(i16::MAX), Some(i16::MAX), None);
    let e = row(Some(0), Some(0), Some(i32::MAX));
    let deltas = [
        vec![],
        vec![(a.clone(), 2), (b.clone(), 1), (n, 1), (d, 1)],
        vec![(a, -1), (e, 1)],
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut lines = Vec::new();
    for (cut, delta) in deltas.into_iter().enumerate() {
        if cut == 2 {
            assert_eq!(
                engine.apply(Epoch(2), RelationId(1), &vec![(b.clone(), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(2));
        }
        for (r, w) in engine
            .apply(Epoch(cut as u64), RelationId(1), &delta)
            .unwrap()
        {
            *bag.entry(r.clone()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
        let rows = bag
            .iter()
            .map(|(r, w)| match r.values() {
                [Value::SmallInt(s), Value::Integer(i)] => format!("{s}:{i}:{w}"),
                [Value::SmallInt(s), Value::Null] => format!("{s}:N:{w}"),
                _ => panic!("unexpected row"),
            })
            .collect::<Vec<_>>()
            .join(",");
        lines.push(format!("{cut}|{rows}"));
    }
    lines
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    for line in cuts() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|",
                "1|-32768:-2147483648:2,32767:N:1",
                "2|-32768:-2147483648:1,0:2147483647:1,32767:N:1"
            ]
        );
    }
}
