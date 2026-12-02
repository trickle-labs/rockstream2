//! Typed two-key join cuts compared with independently submitted PostgreSQL.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinEngine, Limits};
use std::collections::BTreeMap;

fn schema(first: u64) -> Schema {
    Schema::new(
        (first..first + 3)
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(schema: &Schema, a: i64, b: Option<i64>, value: i64) -> Row {
    Row::new(
        schema,
        vec![
            Value::BigInt(a),
            b.map_or(Value::Null, Value::BigInt),
            Value::BigInt(value),
        ],
    )
    .unwrap()
}
fn transcript() -> Vec<String> {
    let left_schema = schema(1);
    let right_schema = schema(4);
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(4)), (FieldId(2), FieldId(5))],
    )
    .unwrap();
    let plan = Plan::project(
        join,
        vec![
            Projection {
                id: FieldId(7),
                name: "l".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(8),
                name: "r".into(),
                expr: Expr::Column(FieldId(6)),
            },
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 64,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let l1 = row(&left_schema, 1, Some(1), 10);
    let l2 = row(&left_schema, 1, Some(2), 11);
    let l3 = row(&left_schema, 1, Some(2), 10);
    let ln = row(&left_schema, 1, None, 12);
    let r1 = row(&right_schema, 1, Some(1), 20);
    let r2 = row(&right_schema, 1, Some(2), 21);
    let r3 = row(&right_schema, 1, Some(2), 20);
    let rn = row(&right_schema, 1, None, 22);
    let epochs = [
        (
            vec![(l1.clone(), 2), (l2.clone(), 1), (ln.clone(), 1)],
            vec![(r1.clone(), 2), (r2.clone(), 1), (rn.clone(), 1)],
        ),
        (
            vec![(l1.clone(), -1), (l3.clone(), 1)],
            vec![(r1.clone(), -1), (r3.clone(), 1)],
        ),
        (
            vec![(l1, -1), (l2, -1), (l3, -1), (ln, -1)],
            vec![(r1, -1), (r2, -1), (r3, -1), (rn, -1)],
        ),
    ];
    let mut left = BTreeMap::<Row, i64>::new();
    let mut right = BTreeMap::<Row, i64>::new();
    let mut output = BTreeMap::<Row, i64>::new();
    let mut cuts = vec!["0|".to_owned()];
    for (epoch, (lc, rc)) in epochs.into_iter().enumerate() {
        for (row, weight) in engine.apply(Epoch(epoch as u64), &lc, &rc).unwrap() {
            *output.entry(row.clone()).or_default() += weight;
        }
        output.retain(|_, w| *w != 0);
        for (changes, state) in [(&lc, &mut left), (&rc, &mut right)] {
            for (row, weight) in changes {
                *state.entry(row.clone()).or_default() += weight;
            }
            state.retain(|_, w| *w != 0);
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
        let reference = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 10000,
                bytes: 10_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        assert_eq!(output, reference);
        let bag = output
            .iter()
            .map(|(row, count)| match row.values() {
                [Value::BigInt(a), Value::BigInt(b)] => format!("{a}:{b}:{count}"),
                _ => panic!("unexpected composite join output"),
            })
            .collect::<Vec<_>>()
            .join(",");
        cuts.push(format!("{}|{bag}", epoch + 1));
    }
    assert_eq!(
        cuts,
        [
            "0|",
            "1|10:20:4,11:21:1",
            "2|10:20:2,10:21:1,11:20:1,11:21:1",
            "3|"
        ]
    );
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
    fn composite_join_cuts() {
        super::transcript();
    }
}
