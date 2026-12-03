//! Bound engine cuts for the original derived-join SQL oracle.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str = "SELECT COUNT(t.x) FROM (SELECT r.value + 1 AS x FROM lefts l JOIN rights r ON l.id = r.id WHERE l.value > 0) AS t WHERE t.x > 0";
fn schema() -> Schema {
    Schema::new(
        ["id", "value"]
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
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 64,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
fn relations(s: &Schema) -> [Relation<'_>; 2] {
    [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: s,
        },
    ]
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    let s = schema();
    let plan = bind_join(SQL, &relations(&s)).unwrap();
    let r = |id, v, n| (row(&s, id, v), n);
    let batches = [
        (
            vec![
                r(Some(1), Some(1), 2),
                r(Some(1), Some(0), 1),
                r(Some(1), None, 1),
                r(Some(2), Some(2), 1),
                r(None, Some(1), 1),
            ],
            vec![
                r(Some(1), Some(1), 2),
                r(Some(1), Some(-1), 1),
                r(Some(1), None, 1),
                r(Some(2), Some(0), 1),
                r(None, Some(1), 1),
            ],
        ),
        (
            vec![r(Some(1), Some(1), -1), r(Some(1), Some(2), 1)],
            vec![r(Some(1), Some(1), -1), r(Some(1), Some(2), 1)],
        ),
        (
            vec![r(Some(1), Some(0), -1), r(Some(1), Some(1), 1)],
            vec![r(Some(1), Some(-1), -1), r(Some(1), Some(0), 1)],
        ),
        (
            vec![
                r(Some(1), Some(1), -2),
                r(Some(1), Some(2), -1),
                r(Some(1), None, -1),
                r(Some(2), Some(2), -1),
                r(None, Some(1), -1),
            ],
            vec![
                r(Some(1), Some(1), -1),
                r(Some(1), Some(2), -1),
                r(Some(1), Some(0), -1),
                r(Some(1), None, -1),
                r(Some(2), Some(0), -1),
                r(None, Some(1), -1),
            ],
        ),
    ];
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    let mut bag = BTreeMap::new();
    for (row, weight) in engine.output() {
        bag.insert(row.clone(), *weight);
    }
    let print_cut = |cut, bag: &BTreeMap<Row, i64>| {
        let [(row, 1)] = bag
            .iter()
            .map(|(row, weight)| (row, *weight))
            .collect::<Vec<_>>()[..]
        else {
            panic!("invalid count bag");
        };
        let [Value::BigInt(value)] = row.values() else {
            panic!("invalid count value");
        };
        println!("{cut}|{value}");
    };
    print_cut(0, &bag);
    for (i, (left, right)) in batches.iter().enumerate() {
        for (row, weight) in engine.apply(Epoch(i as u64), left, right).unwrap() {
            let value = bag.entry(row.clone()).or_insert(0);
            *value += weight;
        }
        bag.retain(|_, weight| *weight != 0);
        print_cut(i + 1, &bag);
    }
}
