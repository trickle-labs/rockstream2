//! Original SQL through the incremental join, compared at complete cuts.
use std::collections::BTreeMap;

use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use rock_sql::{Relation, bind_join};

const QUERY: &str = "SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id";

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

fn row(schema: &Schema, id: Option<i64>, value: i64) -> Row {
    Row::new(
        schema,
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
    let plan = bind_join(QUERY, &relations).unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 2_000_000,
            work: 50_000_000,
        },
    )
    .unwrap();
    let l = row(&schema, Some(5), 11);
    let r = row(&schema, Some(5), 29);
    let l2 = row(&schema, Some(6), 12);
    let r2 = row(&schema, Some(6), 30);
    let epochs = [
        (
            vec![(l.clone(), 2), (row(&schema, None, 77), 1)],
            vec![(r.clone(), 3), (row(&schema, None, 88), 1)],
        ),
        (
            vec![(l.clone(), -1), (l2, 1)],
            vec![(r.clone(), -1), (r2.clone(), 1)],
        ),
        (vec![(l, -1)], vec![(r2, -1)]),
        (vec![], vec![]),
    ];
    let mut observed = BTreeMap::<Row, i64>::new();
    let mut cuts = vec!["0|".to_owned()];
    for (epoch, (left, right)) in epochs.into_iter().enumerate() {
        if epoch == 1 {
            assert_eq!(
                engine.apply(Epoch(1), &vec![(row(&schema, Some(99), 1), -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
        }
        for (row, weight) in engine.apply(Epoch(epoch as u64), &left, &right).unwrap() {
            let count = observed
                .get(row)
                .copied()
                .unwrap_or(0)
                .checked_add(*weight)
                .unwrap();
            if count == 0 {
                observed.remove(row);
            } else {
                observed.insert(row.clone(), count);
            }
        }
        let values = observed
            .iter()
            .map(|(row, count)| match row.values() {
                [Value::BigInt(a), Value::BigInt(b)] => format!("{a}:{b}:{count}"),
                _ => panic!("unexpected output"),
            })
            .collect::<Vec<_>>()
            .join(",");
        cuts.push(format!("{}|{values}", epoch + 1));
    }
    cuts
}

fn main() {
    for cut in transcript() {
        println!("{cut}");
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn complete_cuts_match_raw_expected_bags() {
        assert_eq!(
            super::transcript(),
            ["0|", "1|11:29:6", "2|11:29:2,12:30:1", "3|", "4|"]
        );
    }
}
