//! Typed UNION-join-COUNT engine cuts for comparison with original SQL.
use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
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
fn role(id: u64, schema: &Schema, key: u64, value: u64) -> Plan {
    Plan::project(
        Plan::source(RelationId(id), schema.clone()),
        vec![
            Projection {
                id: FieldId(key),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(value),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap()
}
fn cuts() -> Vec<String> {
    let s = schema();
    let u = Plan::union_all(role(1, &s, 11, 12), role(2, &s, 21, 22)).unwrap();
    let j = Plan::inner_join(u, role(1, &s, 31, 32), vec![(FieldId(11), FieldId(31))]).unwrap();
    let p = Plan::count(
        j,
        vec![],
        Some(Expr::Column(FieldId(12))),
        FieldId(40),
        "n".into(),
    )
    .unwrap();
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
    fn typed_cuts_match_raw_expected_counts() {
        assert_eq!(super::cuts(), ["0|0", "1|1", "2|4", "3|1"]);
    }
}
