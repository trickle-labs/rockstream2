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

fn raw_join(left: &BTreeMap<Row, i64>, right: &BTreeMap<Row, i64>) -> Bag {
    let mut bag = Bag::new();
    for (left_row, left_weight) in left {
        let [Value::BigInt(left_key), Value::BigInt(left_value)] = left_row.values() else {
            panic!("invalid left source row")
        };
        for (right_row, right_weight) in right {
            let [Value::BigInt(right_key), Value::BigInt(right_value)] = right_row.values() else {
                panic!("invalid right source row")
            };
            if left_key == right_key {
                *bag.entry((*left_key, *left_value, *right_key, *right_value))
                    .or_default() += *left_weight * *right_weight;
            }
        }
    }
    bag.retain(|_, weight| *weight != 0);
    bag
}

fn reference_join(plan: &Plan, left: &BTreeMap<Row, i64>, right: &BTreeMap<Row, i64>) -> Bag {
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
    let result = evaluate(
        plan,
        &sources,
        ReferenceLimits {
            rows: 1000,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut bag = Bag::new();
    apply_delta(&mut bag, &result.into_iter().collect::<Vec<_>>());
    bag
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

#[test]
fn pinned_v1_donor_join_01_matches_engine_and_independent_bags() {
    // Captured from rockstream v1 commit d3f973a84f4263bedd6505039d7f469d4708c478,
    // delta_native_join_tests::test_delta_native_join_inner_i64.
    let pinned_v1_deltas = [
        Bag::from([((1, 10, 1, 0), 2), ((1, 10, 1, 30), 2)]),
        Bag::from([((1, 10, 1, 0), -2), ((1, 10, 1, 30), -2)]),
    ];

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
            input_rows: 16,
            state_rows: 32,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let left_one = row(&left_schema, 1, 10);
    let left_two = row(&left_schema, 2, 20);
    let right_zero = row(&right_schema, 1, 0);
    let right_thirty = row(&right_schema, 1, 30);
    let initial_left = vec![(left_one.clone(), 2), (left_two, 1)];
    let initial_right = vec![(right_zero, 1), (right_thirty, 1)];
    let retract_left = vec![(left_one, -2)];
    let mut left_state = BTreeMap::new();
    let mut right_state = BTreeMap::new();
    let mut observed = Bag::new();
    let empty = Vec::<(Row, i64)>::new();

    // JoinEngine has no constructor-output accessor; its empty epoch observes Q(empty).
    assert!(engine.apply(Epoch(0), &empty, &empty).unwrap().is_empty());
    assert!(observed.is_empty());
    assert_eq!(raw_join(&left_state, &right_state), observed);
    assert_eq!(reference_join(&plan, &left_state, &right_state), observed);

    // The two source snapshots in the original v1 test map to current complete cuts 1 and 2.
    let first_delta = engine
        .apply(Epoch(1), &initial_left, &initial_right)
        .unwrap();
    let mut first_bag = Bag::new();
    apply_delta(&mut first_bag, &first_delta);
    assert_eq!(first_bag, pinned_v1_deltas[0]);
    apply_delta(&mut observed, &first_delta);
    left_state.insert(initial_left[0].0.clone(), 2);
    left_state.insert(initial_left[1].0.clone(), 1);
    right_state.insert(initial_right[0].0.clone(), 1);
    right_state.insert(initial_right[1].0.clone(), 1);
    let first_raw = raw_join(&left_state, &right_state);
    assert_eq!(first_raw, pinned_v1_deltas[0]);
    assert_eq!(observed, first_raw);
    assert_eq!(observed, reference_join(&plan, &left_state, &right_state));

    let retraction_delta = engine.apply(Epoch(2), &retract_left, &empty).unwrap();
    let mut retraction_bag = Bag::new();
    apply_delta(&mut retraction_bag, &retraction_delta);
    assert_eq!(retraction_bag, pinned_v1_deltas[1]);
    apply_delta(&mut observed, &retraction_delta);
    assert_eq!(left_state.remove(&retract_left[0].0), Some(2));
    let final_raw = raw_join(&left_state, &right_state);
    assert!(final_raw.is_empty());
    assert_eq!(observed, final_raw);
    assert_eq!(observed, reference_join(&plan, &left_state, &right_state));
    assert_eq!(engine.epoch(), Epoch(3));
}
