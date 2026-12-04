//! Original filtered join/COUNT SQL through the incremental engine.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str = "SELECT l.id, COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id WHERE r.value > 1 GROUP BY l.id";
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
    let l5 = row(&s, Some(5), Some(0));
    let lnull = row(&s, None, Some(77));
    let l6 = row(&s, Some(6), Some(3));
    let r5 = row(&s, Some(5), Some(2));
    let rnull = row(&s, Some(5), None);
    let r6 = row(&s, Some(6), Some(2));
    let changes = [
        (
            vec![(l5.clone(), 2), (lnull.clone(), 1)],
            vec![(r5.clone(), 3), (rnull.clone(), 1)],
        ),
        (
            vec![(l5.clone(), -1), (lnull.clone(), -1), (l6.clone(), 1)],
            vec![(r5.clone(), -2), (r6.clone(), 1)],
        ),
    ];
    let snapshots = [
        (
            vec![(l5.clone(), 2), (lnull, 1)],
            vec![(r5.clone(), 3), (rnull.clone(), 1)],
        ),
        (vec![(l5, 1), (l6, 1)], vec![(r5, 1), (rnull, 1), (r6, 1)]),
    ];
    let mut observed = BTreeMap::<Row, i64>::new();
    for (row, weight) in engine.output() {
        *observed.entry(row.clone()).or_default() += weight;
    }
    observed.retain(|_, weight| *weight != 0);
    let render = |bag: &BTreeMap<Row, i64>| {
        bag.iter()
            .map(|(row, weight)| match row.values() {
                [Value::BigInt(id), Value::BigInt(count)] => format!("{id}:{count}:{weight}"),
                _ => panic!("unexpected output"),
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    let mut result = vec![format!("0|{}", render(&observed))];
    for (epoch, ((left, right), (left_snapshot, right_snapshot))) in
        changes.into_iter().zip(snapshots).enumerate()
    {
        for (row, weight) in engine.apply(Epoch(epoch as u64), &left, &right).unwrap() {
            *observed.entry(row.clone()).or_default() += weight;
        }
        observed.retain(|_, weight| *weight != 0);
        assert_eq!(
            observed,
            evaluate(
                &plan,
                &Sources::from([
                    (RelationId(1), left_snapshot),
                    (RelationId(2), right_snapshot)
                ]),
                ReferenceLimits {
                    work: 50_000_000,
                    rows: 1000,
                    bytes: 10_000_000
                }
            )
            .unwrap()
        );
        let bag = render(&observed);
        result.push(format!("{}|{bag}", epoch + 1));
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
        assert_eq!(super::cuts(), ["0|", "1|5:6:1", "2|5:1:1,6:1:1"]);
    }
}
