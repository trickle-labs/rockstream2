//! Original filtered join COUNT(expr) cuts for the PostgreSQL checker.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const GENERATED_TRANSACTIONS: &str =
    include_str!("../../../fixtures/g1/filtered-join-count-expression/transactions.csv");
const GENERATED_SQL: &str = "SELECT t.region, COUNT(t.adjusted) AS n FROM (SELECT c.region, o.score + 1 AS adjusted, o.customer_id AS customer_id FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled) t GROUP BY t.region";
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

    let mut generated_epochs: Vec<[Vec<(Row, i64)>; 2]> =
        (0..4).map(|_| [Vec::new(), Vec::new()]).collect();
    for line in GENERATED_TRANSACTIONS
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let parts = line.split(',').collect::<Vec<_>>();
        let [epoch, relation, weight, region, enabled, score] = parts.as_slice() else {
            panic!("invalid generated filtered COUNT fixture row")
        };
        let (side, row) = match *relation {
            "customer" => (0, customer(region)),
            "order" => (
                1,
                order(
                    enabled.parse().unwrap(),
                    if *score == "NULL" {
                        None
                    } else {
                        Some(score.parse().unwrap())
                    },
                ),
            ),
            _ => panic!("invalid generated filtered COUNT fixture relation"),
        };
        generated_epochs[epoch.parse::<usize>().unwrap()][side]
            .push((row, weight.parse().unwrap()));
    }
    let generated_plan = bind_join(GENERATED_SQL, &relations).unwrap();
    let mut generated_engine = JoinCountEngine::new(
        &generated_plan,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 5_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut generated_bag = BTreeMap::new();
    for (row, weight) in generated_engine.output() {
        *generated_bag.entry(row.clone()).or_default() += weight;
    }
    generated_bag.retain(|_, weight| *weight != 0);
    println!("g0|{}", format_bag(&generated_bag));
    for (epoch, [left, right]) in generated_epochs.iter().enumerate() {
        for (row, weight) in generated_engine
            .apply(Epoch(epoch as u64), left, right)
            .unwrap()
        {
            *generated_bag.entry(row.clone()).or_default() += weight;
        }
        generated_bag.retain(|_, weight| *weight != 0);
        println!("g{}|{}", epoch + 1, format_bag(&generated_bag));
    }
}
