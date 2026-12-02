//! Original composite-key SQL through the binder and incremental join.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str =
    "SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id AND r.value = l.value";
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
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, id: Option<i64>, value: i64) -> Row {
    Row::new(
        s,
        vec![id.map_or(Value::Null, Value::BigInt), Value::BigInt(value)],
    )
    .unwrap()
}
fn transcript() -> Vec<String> {
    let schema = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &schema,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &schema,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let a = row(&schema, Some(5), 10);
    let b = row(&schema, Some(5), 20);
    let null = row(&schema, None, 10);
    let epochs = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (null.clone(), 1)],
            vec![(a.clone(), 3), (b.clone(), 1), (null.clone(), 1)],
        ),
        (vec![(a.clone(), -1)], vec![(a.clone(), 1), (b.clone(), -1)]),
        (
            vec![(a.clone(), -1), (b, -1), (null.clone(), -1)],
            vec![(a, -4), (null, -1)],
        ),
    ];
    let mut left = BTreeMap::<Row, i64>::new();
    let mut right = BTreeMap::<Row, i64>::new();
    let mut output = BTreeMap::<Row, i64>::new();
    let mut cuts = vec!["0|".to_string()];
    for (epoch, (lc, rc)) in epochs.into_iter().enumerate() {
        for (row, weight) in engine.apply(Epoch(epoch as u64), &lc, &rc).unwrap() {
            *output.entry(row.clone()).or_default() += weight;
        }
        output.retain(|_, weight| *weight != 0);
        for (batch, state) in [(&lc, &mut left), (&rc, &mut right)] {
            for (row, weight) in batch {
                *state.entry(row.clone()).or_default() += weight;
            }
            state.retain(|_, weight| *weight != 0);
        }
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        assert_eq!(
            output,
            evaluate(
                &plan,
                &sources,
                ReferenceLimits {
                    rows: 1000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap()
        );
        let bag = output
            .iter()
            .map(|(row, weight)| match row.values() {
                [Value::BigInt(a), Value::BigInt(b)] => format!("{a}:{b}:{weight}"),
                _ => panic!("unexpected joined row"),
            })
            .collect::<Vec<_>>()
            .join(",");
        cuts.push(format!("{}|{bag}", epoch + 1));
    }
    assert_eq!(cuts, ["0|", "1|10:10:6,20:20:1", "2|10:10:4", "3|"]);
    cuts
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
    } else {
        for cut in transcript() {
            println!("{cut}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn complete_cuts() {
        super::transcript();
    }
}
