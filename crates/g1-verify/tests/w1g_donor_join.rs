//! W1-G join-only replay recovered from historical PR #196.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinEngine, Limits};
use std::collections::BTreeMap;
type Joined = (i64, i64, i64, i64);
type Bag = BTreeMap<Joined, i64>;
fn schema(first: u64, second: u64) -> Schema {
    Schema::new(
        vec![first, second]
            .into_iter()
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: false,
            })
            .collect(),
    )
    .unwrap()
}
fn row(schema: &Schema, key: i64, value: i64) -> Row {
    Row::new(schema, vec![Value::BigInt(key), Value::BigInt(value)]).unwrap()
}
fn donor_cuts() -> [Bag; 5] {
    let mut cuts: [Bag; 5] = std::array::from_fn(|_| Bag::new());
    for line in include_str!("../../../fixtures/w1g/donor-join-cuts.csv")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let values = line
            .split(',')
            .map(|part| part.parse::<i64>().unwrap())
            .collect::<Vec<_>>();
        let &[cut, a, b, c, d, count] = values.as_slice() else {
            panic!("bad donor row")
        };
        assert!(count > 0);
        assert!(
            cuts[usize::try_from(cut).unwrap()]
                .insert((a, b, c, d), count)
                .is_none()
        );
    }
    cuts
}
fn raw_batch(customers: &BTreeMap<i64, i64>, orders: &BTreeMap<i64, (i64, i64)>) -> Bag {
    let mut bag = Bag::new();
    for &(customer, cents) in orders.values() {
        if let Some(&region) = customers.get(&customer) {
            *bag.entry((customer, region, customer, cents)).or_default() += 1;
        }
    }
    bag
}
fn apply_delta(bag: &mut Bag, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        let [
            Value::BigInt(a),
            Value::BigInt(b),
            Value::BigInt(c),
            Value::BigInt(d),
        ] = row.values()
        else {
            panic!("invalid G1 result row")
        };
        *bag.entry((*a, *b, *c, *d)).or_default() += weight;
    }
    bag.retain(|_, count| *count != 0);
}
#[test]
fn w1g_join_emitted_deltas_match_donor_and_raw_bags_at_every_cut() {
    let left_schema = schema(1, 2);
    let right_schema = schema(3, 4);
    let plan = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let mut observed = Bag::new();
    let donor = donor_cuts();
    let lines: Vec<_> = include_str!("../../../fixtures/w1g/donor-join-actual.txt")
        .lines()
        .filter(|line| line.starts_with("cut "))
        .collect();
    assert_eq!(lines.len(), donor.len());
    for (cut, bag) in donor.iter().enumerate() {
        assert_eq!(lines[cut], format!("cut {cut}: {bag:?}"));
    }
    // JoinEngine has no constructor-output accessor; observe an empty epoch.
    assert!(engine.apply(Epoch(0), &vec![], &vec![]).unwrap().is_empty());
    assert_eq!(observed, donor[0]);
    assert_eq!(observed, raw_batch(&customers, &orders));
    assert!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
            ReferenceLimits {
                rows: 1000,
                bytes: 1_000_000,
                work: 100_000_000,
            },
        )
        .unwrap()
        .is_empty()
    );
    let fixture = include_str!("../../../fixtures/w1g/transactions.csv");
    for epoch in 0..4 {
        let mut left = Vec::new();
        let mut right = Vec::new();
        for line in fixture
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let fields = line.split(',').collect::<Vec<_>>();
            assert_eq!(fields.len(), 6);
            let event_epoch = fields[0].parse::<usize>().unwrap();
            assert!(event_epoch < 4, "fixture epoch outside the frozen history");
            if event_epoch != epoch {
                continue;
            }
            let weight = fields[2].parse::<i64>().unwrap();
            assert!(weight == 1 || weight == -1);
            let id = fields[3].parse::<i64>().unwrap();
            match fields[1] {
                "customer" => {
                    let region = match fields[4] {
                        "North" => 1,
                        "South" => 2,
                        _ => panic!("unknown region"),
                    };
                    if weight == 1 {
                        assert!(customers.insert(id, region).is_none());
                    } else {
                        assert_eq!(customers.remove(&id), Some(region));
                    }
                    left.push((row(&left_schema, id, region), weight));
                }
                "order" => {
                    let customer = fields[4].parse::<i64>().unwrap();
                    let cents = fields[5].parse::<i64>().unwrap();
                    if weight == 1 {
                        assert!(orders.insert(id, (customer, cents)).is_none());
                    } else {
                        assert_eq!(orders.remove(&id), Some((customer, cents)));
                    }
                    right.push((row(&right_schema, customer, cents), weight));
                }
                _ => panic!("unknown relation"),
            }
        }
        let delta = engine
            .apply(Epoch(epoch as u64 + 1), &left, &right)
            .unwrap();
        apply_delta(&mut observed, delta);
        assert_eq!(
            observed,
            raw_batch(&customers, &orders),
            "independent raw bag at cut {}",
            epoch + 1
        );
        assert_eq!(
            observed,
            donor[epoch + 1],
            "recorded donor bag at cut {}",
            epoch + 1
        );
        let sources = Sources::from([
            (
                RelationId(1),
                customers
                    .iter()
                    .map(|(&key, &value)| (row(&left_schema, key, value), 1))
                    .collect(),
            ),
            (
                RelationId(2),
                orders
                    .values()
                    .map(|&(key, value)| (row(&right_schema, key, value), 1))
                    .collect(),
            ),
        ]);
        let reference = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 1_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let mut reference_bag = Bag::new();
        apply_delta(
            &mut reference_bag,
            &reference.into_iter().collect::<Vec<_>>(),
        );
        assert_eq!(observed, reference_bag, "batch bag at cut {}", epoch + 1);
    }
    assert_eq!(engine.epoch(), Epoch(5));
    assert_eq!(customers.len(), 2);
    assert!(orders.is_empty());
}
