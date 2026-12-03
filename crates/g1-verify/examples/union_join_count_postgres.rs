//! Original SQL UNION-join-COUNT binding and incremental cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str = "SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k";
fn schema() -> Schema {
    Schema::new(
        [(1, "k", false), (2, "id", false), (3, "v", true)]
            .into_iter()
            .map(|(id, name, nullable)| Field {
                id: FieldId(id),
                name: name.into(),
                data_type: LogicalType::BigInt,
                nullable,
            })
            .collect(),
    )
    .unwrap()
}
fn cuts() -> Vec<String> {
    let s = schema();
    let relations = [
        Relation {
            name: "ujr",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "ujs",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(SQL, &relations).unwrap();
    let mut e = JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 16,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let row = |id, v: Option<i64>| {
        Row::new(
            &s,
            vec![
                Value::BigInt(7),
                Value::BigInt(id),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let (a, b) = (row(1, Some(1)), row(2, None));
    let deltas = [
        (vec![(a.clone(), 1)], vec![(b.clone(), 1)]),
        (vec![(a.clone(), 1)], vec![]),
        (vec![(a, -1)], vec![(b, -1)]),
    ];
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut cuts = Vec::new();
    let mut record = |cut, changes: &[(Row, i64)]| {
        for (row, weight) in changes {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
        assert_eq!(bag.len(), 1);
        let (row, weight) = bag.iter().next().unwrap();
        assert_eq!(*weight, 1);
        let [Value::BigInt(count)] = row.values() else {
            panic!("COUNT output")
        };
        cuts.push(format!("{cut}|{count}"));
    };
    record(0, e.output());
    for (epoch, (r, s)) in deltas.into_iter().enumerate() {
        if epoch == 1 {
            let before = e.output().to_vec();
            let invalid = vec![(row(1, Some(1)), -2)];
            let empty = vec![];
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &invalid), (RelationId(2), &empty)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), before);
        }
        record(
            epoch + 1,
            e.apply_sources(
                Epoch(epoch as u64),
                &[(RelationId(1), &r), (RelationId(2), &s)],
            )
            .unwrap(),
        );
    }
    cuts
}
fn main() {
    if std::env::args().any(|arg| arg == "--sql") {
        println!("{SQL}");
    } else {
        for cut in cuts() {
            println!("{cut}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn bound_cuts_match_raw_expected_counts() {
        assert_eq!(super::cuts(), ["0|0", "1|1", "2|4", "3|1"]);
    }
}
