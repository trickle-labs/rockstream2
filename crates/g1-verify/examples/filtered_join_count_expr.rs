//! Original filtered join COUNT(expr) cuts for the PostgreSQL checker.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, data_type: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    }
}
fn format_bag(bag: &BTreeMap<Row, i64>) -> String {
    bag.iter()
        .map(|(row, weight)| {
            assert_eq!(*weight, 1);
            let [Value::Text(region), Value::BigInt(n)] = row.values() else {
                panic!()
            };
            format!("{region}:{n}")
        })
        .collect::<Vec<_>>()
        .join(",")
}
fn main() {
    let c = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt, false),
        field(2, "region", LogicalType::BinaryUtf8V1, false),
    ])
    .unwrap();
    let o = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt, false),
        field(2, "enabled", LogicalType::Boolean, false),
        field(3, "score", LogicalType::BigInt, true),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &c,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &o,
        },
    ];
    let plan = bind_join("SELECT c.region, COUNT(o.score + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled GROUP BY c.region", &relations).unwrap();
    let wrong = bind_join("SELECT c.region, COUNT(o.customer_id + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled GROUP BY c.region", &relations).unwrap();
    let bounds = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 5_000_000,
        work: 100_000_000,
    };
    let mut engine = JoinCountEngine::new(&plan, bounds).unwrap();
    let mut bad_engine = JoinCountEngine::new(&wrong, bounds).unwrap();
    let customer =
        |region: &str| Row::new(&c, vec![Value::BigInt(7), Value::Text(region.into())]).unwrap();
    let order = |enabled, score: Option<i64>| {
        Row::new(
            &o,
            vec![
                Value::BigInt(7),
                Value::Boolean(enabled),
                score.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut bad = BTreeMap::<Row, i64>::new();
    for (row, weight) in engine.output() {
        *bag.entry(row.clone()).or_default() += weight;
    }
    for (row, weight) in bad_engine.output() {
        *bad.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, n| *n != 0);
    bad.retain(|_, n| *n != 0);
    println!("0|{}", format_bag(&bag));
    assert!(bag.is_empty());
    assert!(bad.is_empty());
    for (cut, left, right) in [
        (
            1,
            vec![(customer("North"), 1)],
            vec![(order(true, None), 2), (order(false, Some(i64::MAX)), 1)],
        ),
        (
            2,
            vec![(customer("North"), -1), (customer("South"), 1)],
            vec![(order(true, None), -2), (order(true, Some(4)), 2)],
        ),
        (
            3,
            vec![(customer("South"), -1), (customer("East"), 1)],
            vec![
                (order(false, Some(i64::MAX)), -1),
                (order(true, Some(6)), 1),
            ],
        ),
        (
            4,
            vec![(customer("East"), -1)],
            vec![(order(true, Some(4)), -2), (order(true, Some(6)), -1)],
        ),
    ] {
        for (row, weight) in engine.apply(Epoch(cut - 1), &left, &right).unwrap() {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, n| *n != 0);
        for (row, weight) in bad_engine.apply(Epoch(cut - 1), &left, &right).unwrap() {
            *bad.entry(row.clone()).or_default() += weight;
        }
        bad.retain(|_, n| *n != 0);
        println!("{cut}|{}", format_bag(&bag));
        if cut == 1 {
            println!("wrong|{}", format_bag(&bad));
        }
    }
}
