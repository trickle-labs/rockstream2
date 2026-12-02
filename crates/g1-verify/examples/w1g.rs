//! Replay the frozen W1-G SQL and source transactions through the G1 binder.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str = include_str!("../../../fixtures/w1g/query.sql");
const TRANSACTIONS: &str = include_str!("../../../fixtures/w1g/transactions.csv");

fn cuts() -> Vec<String> {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    };
    let decimal = DecimalType::new(18, 2).unwrap();
    let customers = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let orders = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt),
        field(2, "customer_id", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(decimal)),
    ])
    .unwrap();
    let relations = [
        Relation {
            id: RelationId(1),
            name: "customers",
            schema: &customers,
        },
        Relation {
            id: RelationId(2),
            name: "orders",
            schema: &orders,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["region", "order_count", "revenue"]
    );
    let mut epochs: [[Vec<(Row, i64)>; 2]; 4] = Default::default();
    for line in TRANSACTIONS.lines().filter(|s| !s.starts_with('#')) {
        let parts = line.split(',').collect::<Vec<_>>();
        let [epoch, table, weight, id, value, cents] = parts[..] else {
            panic!("invalid W1-G row")
        };
        let id = Value::BigInt(id.parse().unwrap());
        let (side, row) = match table {
            "customer" => (0, Row::new(&customers, vec![id, Value::Text(value.into())])),
            "order" => (
                1,
                Row::new(
                    &orders,
                    vec![
                        id,
                        Value::BigInt(value.parse().unwrap()),
                        Value::Decimal(Decimal::new(decimal, cents.parse().unwrap()).unwrap()),
                    ],
                ),
            ),
            _ => panic!("unexpected W1-G table"),
        };
        epochs[epoch.parse::<usize>().unwrap()][side].push((row.unwrap(), weight.parse().unwrap()));
    }
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 128,
            state_rows: 1000,
            output_rows: 128,
            bytes: 16_000_000,
            work: 150_000_000,
        },
    )
    .unwrap();
    let mut observed = engine.output().iter().cloned().collect::<BTreeMap<_, _>>();
    let mut snapshots = [BTreeMap::<Row, i64>::new(), BTreeMap::new()];
    let mut transcript = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let [left, right] = &epochs[cut - 1];
            for (row, weight) in engine.apply(Epoch((cut - 1) as u64), left, right).unwrap() {
                let value = observed.entry(row.clone()).or_insert(0);
                *value = i64::checked_add(*value, *weight).unwrap();
            }
            observed.retain(|_, weight| *weight != 0);
            for (state, changes) in snapshots.iter_mut().zip(&epochs[cut - 1]) {
                for (row, weight) in changes {
                    let next = state
                        .get(row)
                        .copied()
                        .unwrap_or(0)
                        .checked_add(*weight)
                        .unwrap();
                    assert!(next >= 0);
                    if next == 0 {
                        state.remove(row);
                    } else {
                        state.insert(row.clone(), next);
                    }
                }
            }
        }
        let sources = relations
            .iter()
            .zip(&snapshots)
            .map(|(rel, state)| (rel.id, state.clone().into_iter().collect()))
            .collect::<Sources>();
        let rows = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 16_000_000,
                work: 50_000_000,
            },
        )
        .unwrap();
        assert_eq!(observed, rows, "incremental mismatch at cut {cut}");
        let mut output = Vec::new();
        for (row, weight) in &observed {
            let [
                Value::Text(region),
                Value::BigInt(count),
                Value::Numeric(sum),
            ] = row.values()
            else {
                panic!("unexpected W1-G output")
            };
            assert_eq!(*weight, 1);
            assert_eq!(sum.scale(), 2);
            output.push(format!(
                "{region}:{count}:{}",
                sum.try_coefficient().unwrap()
            ));
        }
        transcript.push(format!("{cut}|{}", output.join(",")));
    }
    transcript
}

fn main() {
    for line in cuts() {
        println!("{line}");
    }
}

#[test]
fn all_frozen_cuts() {
    let mut expected: [Vec<String>; 5] = Default::default();
    for line in include_str!("../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|s| !s.starts_with('#'))
    {
        let parts = line.split(',').collect::<Vec<_>>();
        let [cut, region, count, cents] = parts[..] else {
            panic!("invalid expected row")
        };
        expected[cut.parse::<usize>().unwrap()].push(format!("{region}:{count}:{cents}"));
    }
    assert_eq!(
        cuts(),
        expected
            .iter()
            .enumerate()
            .map(|(cut, rows)| format!("{cut}|{}", rows.join(",")))
            .collect::<Vec<_>>()
    );
}
