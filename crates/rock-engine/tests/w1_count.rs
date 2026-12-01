//! W1-G COUNT projection only; this does not implement revenue or qualify W1-G.
use std::collections::BTreeMap;

use rock_algebra::Plan;
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};

fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    }
}
fn customer_schema() -> Schema {
    Schema::new(vec![
        field(1, "id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap()
}
fn order_schema() -> Schema {
    Schema::new(vec![
        field(3, "id", LogicalType::BigInt),
        field(4, "customer", LogicalType::BigInt),
        field(5, "cents", LogicalType::BigInt),
    ])
    .unwrap()
}
fn customer(id: i64, region: &str) -> Row {
    Row::new(
        &customer_schema(),
        vec![Value::BigInt(id), Value::Text(region.into())],
    )
    .unwrap()
}
fn order(id: i64, customer_id: i64, cents: i64) -> Row {
    Row::new(
        &order_schema(),
        vec![
            Value::BigInt(id),
            Value::BigInt(customer_id),
            Value::BigInt(cents),
        ],
    )
    .unwrap()
}
fn accumulate(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        let n = bag
            .get(row)
            .copied()
            .unwrap_or(0)
            .checked_add(*weight)
            .unwrap();
        assert!(n >= 0);
        if n == 0 {
            bag.remove(row);
        } else {
            bag.insert(row.clone(), n);
        }
    }
}
type Batch = Vec<(Row, i64)>;
fn w1_transactions() -> [(Batch, Batch); 4] {
    let mut epochs = std::array::from_fn(|_| (Vec::new(), Vec::new()));
    for line in include_str!("../../../fixtures/w1g/transactions.csv").lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let fields: Vec<_> = line.split(',').collect();
        assert_eq!(fields.len(), 6);
        let epoch: usize = fields[0].parse().unwrap();
        let weight: i64 = fields[2].parse().unwrap();
        assert!(matches!(weight, -1 | 1));
        let id = fields[3].parse().unwrap();
        match fields[1] {
            "customer" => epochs[epoch].0.push((customer(id, fields[4]), weight)),
            "order" => epochs[epoch].1.push((
                order(id, fields[4].parse().unwrap(), fields[5].parse().unwrap()),
                weight,
            )),
            _ => panic!("unknown W1 relation"),
        }
    }
    epochs
}
#[test]
fn w1_count_projection_with_unrelated_groups() {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), customer_schema()),
        Plan::source(RelationId(2), order_schema()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let plan = Plan::count(join, vec![FieldId(2)], None, FieldId(6), "n".into()).unwrap();
    // Fixed across the ladder; includes the build as well as live epochs.
    let bounds = Limits {
        input_rows: 32,
        state_rows: 512,
        output_rows: 32,
        bytes: 20_000_000,
        work: 100_000_000,
    };
    for background in [1, 10, 100] {
        let mut engine = JoinCountEngine::new(&plan, bounds).unwrap();
        let mut observed = BTreeMap::new();
        for n in 0..background {
            let id = 1000 + i64::from(n);
            let region = format!("bg{n:03}");
            let delta = engine
                .apply(
                    Epoch(n as u64),
                    &vec![(customer(id, &region), 1)],
                    &vec![(order(id, id, 100), 1)],
                )
                .unwrap();
            accumulate(&mut observed, delta);
        }
        let w1 = w1_transactions();
        let expected = [
            vec![("North", 2), ("South", 1)],
            vec![("South", 3)],
            vec![("North", 1), ("South", 1)],
            vec![],
        ];
        for (step, ((left, right), want)) in w1.into_iter().zip(expected).enumerate() {
            accumulate(
                &mut observed,
                engine
                    .apply(Epoch(background as u64 + step as u64), &left, &right)
                    .unwrap(),
            );
            let mut raw = BTreeMap::new();
            for n in 0..background {
                let row = Row::new(
                    plan.schema(),
                    vec![Value::Text(format!("bg{n:03}")), Value::BigInt(1)],
                )
                .unwrap();
                raw.insert(row, 1);
            }
            for (region, count) in want {
                let row = Row::new(
                    plan.schema(),
                    vec![Value::Text(region.into()), Value::BigInt(count)],
                )
                .unwrap();
                raw.insert(row, 1);
            }
            assert_eq!(
                observed,
                raw,
                "background {background}, W1 cut {}",
                step + 1
            );
        }
    }
}
