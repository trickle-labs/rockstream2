//! Original join/COUNT SQL through the incremental engine.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str =
    "SELECT l.id, COUNT(r.value) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id";
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, id: Option<i64>, value: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            id.map_or(Value::Null, Value::BigInt),
            value.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn observe(observed: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)], cut: usize) -> String {
    for (row, weight) in changes {
        *observed.entry(row.clone()).or_default() += weight;
    }
    observed.retain(|_, weight| *weight != 0);
    let bag = observed
        .iter()
        .map(|(row, weight)| match row.values() {
            [Value::BigInt(id), Value::BigInt(count)] => format!("{id}:{count}:{weight}"),
            _ => panic!("unexpected output"),
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("{cut}|{bag}")
}
fn cuts() -> Vec<String> {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 64,
            output_rows: 32,
            bytes: 2_000_000,
            work: 50_000_000,
        },
    )
    .unwrap();
    let l5 = row(&s, Some(5), Some(11));
    let lnull = row(&s, None, Some(77));
    let l6 = row(&s, Some(6), Some(12));
    let r5 = row(&s, Some(5), Some(29));
    let rnull = row(&s, Some(5), None);
    let r6 = row(&s, Some(6), Some(30));
    let changes = [
        (
            vec![(l5.clone(), 2), (lnull.clone(), 1)],
            vec![(r5.clone(), 3), (rnull, 1)],
        ),
        (
            vec![(l5, -1), (lnull, -1), (l6, 1)],
            vec![(r5, -3), (r6, 1)],
        ),
    ];
    let mut observed = BTreeMap::<Row, i64>::new();
    let mut result = vec![observe(&mut observed, engine.output(), 0)];
    for (epoch, (left, right)) in changes.into_iter().enumerate() {
        let changes = engine.apply(Epoch(epoch as u64), &left, &right).unwrap();
        result.push(observe(&mut observed, changes, epoch + 1));
    }
    result
}
fn main() {
    for line in cuts() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_expected_bags() {
        assert_eq!(super::cuts(), ["0|", "1|5:6:1", "2|5:0:1,6:1:1"]);
    }
}
