//! Original SQL through the incremental join, compared at complete cuts.

use rock_algebra::{Bag, Plan, ReferenceLimits, Sources, evaluate};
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

fn raw_join(plan: &Plan, left: &Bag, right: &Bag) -> Bag {
    let mut result = Bag::new();
    for (left_row, left_weight) in left {
        let Value::BigInt(left_key) = &left_row.values()[0] else {
            continue;
        };
        let Value::BigInt(left_value) = &left_row.values()[1] else {
            panic!("unexpected left value type");
        };
        for (right_row, right_weight) in right {
            let Value::BigInt(right_key) = &right_row.values()[0] else {
                continue;
            };
            if left_key != right_key {
                continue;
            }
            let Value::BigInt(right_value) = &right_row.values()[1] else {
                panic!("unexpected right value type");
            };
            let output = Row::new(
                plan.schema(),
                vec![Value::BigInt(*left_value), Value::BigInt(*right_value)],
            )
            .unwrap();
            let weight = i128::from(*left_weight) * i128::from(*right_weight);
            let total = i128::from(result.get(&output).copied().unwrap_or(0)) + weight;
            result.insert(output, i64::try_from(total).unwrap());
        }
    }
    result
}

fn apply_changes(snapshot: &mut Bag, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        let next = snapshot
            .get(row)
            .copied()
            .unwrap_or(0)
            .checked_add(*weight)
            .unwrap();
        assert!(next >= 0, "source snapshot must have nonnegative weights");
        if next == 0 {
            snapshot.remove(row);
        } else {
            snapshot.insert(row.clone(), next);
        }
    }
}

fn record_cut(cut: usize, plan: &Plan, observed: &Bag, left: &Bag, right: &Bag) -> String {
    assert_eq!(observed, &raw_join(plan, left, right));
    let sources = Sources::from([
        (
            RelationId(1),
            left.iter()
                .map(|(row, weight)| (row.clone(), *weight))
                .collect(),
        ),
        (
            RelationId(2),
            right
                .iter()
                .map(|(row, weight)| (row.clone(), *weight))
                .collect(),
        ),
    ]);
    assert_eq!(
        observed,
        &evaluate(
            plan,
            &sources,
            ReferenceLimits {
                rows: 10_000,
                bytes: 2_000_000,
                work: 50_000_000,
            },
        )
        .unwrap()
    );
    let values = observed
        .iter()
        .map(|(row, count)| match row.values() {
            [Value::BigInt(a), Value::BigInt(b)] => format!("{a}:{b}:{count}"),
            _ => panic!("unexpected output"),
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("{cut}|{values}")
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
        // Minimized from the P1.5 omitted-cross-term property (seed
        // 0x14500102): inserting L while retracting the only R leaves empty.
        (vec![], vec![(row(&schema, Some(2), 0), 1)]),
        (
            vec![(row(&schema, Some(2), 0), 1)],
            vec![(row(&schema, Some(2), 0), -1)],
        ),
    ];
    let mut observed = Bag::new();
    let mut left_snapshot = Bag::new();
    let mut right_snapshot = Bag::new();
    let mut cuts = vec![record_cut(
        0,
        &plan,
        &observed,
        &left_snapshot,
        &right_snapshot,
    )];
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
        apply_changes(&mut left_snapshot, &left);
        apply_changes(&mut right_snapshot, &right);
        cuts.push(record_cut(
            epoch + 1,
            &plan,
            &observed,
            &left_snapshot,
            &right_snapshot,
        ));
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
            [
                "0|",
                "1|11:29:6",
                "2|11:29:2,12:30:1",
                "3|",
                "4|",
                "5|",
                "6|",
            ]
        );
    }
}
