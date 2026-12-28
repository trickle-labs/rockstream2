//! Original SQL binding through joins, ordered filters/projects and grouped COUNT expressions.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::{cell::RefCell, collections::BTreeMap};

const SQL: &str = "SELECT c.region, COUNT(o.score + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled GROUP BY c.region";
const DERIVED_SQL: &str = "SELECT t.region, COUNT(t.adjusted) AS n FROM (SELECT c.region, o.score + 1 AS adjusted, o.customer_id AS customer_id FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled) t GROUP BY t.region";
fn schemas() -> (Schema, Schema) {
    let field = |id, name: &str, data_type, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    };
    (
        Schema::new(vec![
            field(1, "customer_id", LogicalType::BigInt, false),
            field(2, "region", LogicalType::BinaryUtf8V1, false),
        ])
        .unwrap(),
        Schema::new(vec![
            field(1, "customer_id", LogicalType::BigInt, false),
            field(2, "enabled", LogicalType::Boolean, false),
            field(3, "score", LogicalType::BigInt, true),
        ])
        .unwrap(),
    )
}
fn customer(schema: &Schema, region: &str) -> Row {
    Row::new(schema, vec![Value::BigInt(7), Value::Text(region.into())]).unwrap()
}
fn order(schema: &Schema, enabled: bool, score: Option<i64>) -> Row {
    Row::new(
        schema,
        vec![
            Value::BigInt(7),
            Value::Boolean(enabled),
            score.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn apply_delta(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}

type RawCustomer = (u8, u8);
type RawOrder = (bool, Option<i64>, u8);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Snapshot {
    customers: Vec<RawCustomer>,
    orders: Vec<RawOrder>,
}

type History = Vec<Snapshot>;

fn region(id: u8) -> &'static str {
    ["North", "South", "East", "West"][usize::from(id)]
}

fn source_rows(
    snapshot: &Snapshot,
    customer_schema: &Schema,
    order_schema: &Schema,
) -> (BTreeMap<Row, i64>, BTreeMap<Row, i64>) {
    let customers = snapshot
        .customers
        .iter()
        .map(|&(region_id, weight)| {
            (
                customer(customer_schema, region(region_id)),
                i64::from(weight),
            )
        })
        .collect();
    let orders = snapshot
        .orders
        .iter()
        .map(|&(enabled, score, weight)| (order(order_schema, enabled, score), i64::from(weight)))
        .collect();
    (customers, orders)
}

fn row_changes(old: &BTreeMap<Row, i64>, new: &BTreeMap<Row, i64>) -> Vec<(Row, i64)> {
    let mut changes = new.clone();
    for (row, weight) in old {
        *changes.entry(row.clone()).or_default() -= weight;
    }
    changes
        .into_iter()
        .filter(|(_, weight)| *weight != 0)
        .collect()
}

fn raw_expected(plan: &rock_algebra::Plan, snapshot: &Snapshot) -> BTreeMap<Row, i64> {
    let mut groups = BTreeMap::<u8, i64>::new();
    for &(region, customer_weight) in &snapshot.customers {
        for &(enabled, score, order_weight) in &snapshot.orders {
            if enabled {
                let count = groups.entry(region).or_default();
                if score.is_some() {
                    *count += i64::from(customer_weight) * i64::from(order_weight);
                }
            }
        }
    }
    groups
        .into_iter()
        .map(|(region_id, count)| {
            (
                Row::new(
                    plan.schema(),
                    vec![Value::Text(region(region_id).into()), Value::BigInt(count)],
                )
                .unwrap(),
                1,
            )
        })
        .collect()
}

fn history_strategy() -> impl Strategy<Value = History> {
    (
        1u8..4,
        1u8..4,
        1u8..4,
        1u8..4,
        1u8..4,
        1u8..4,
        1u8..4,
        1u8..4,
        -8i64..8,
        prop_oneof![Just(-1i64), Just(1i64)],
    )
        .prop_map(
            |(c0, c1, c2, c3, null0, count1, count2, null3, score, step)| {
                let mut history = vec![
                    Snapshot {
                        customers: vec![(0, c0)],
                        orders: vec![(true, None, null0), (false, Some(i64::MAX), 1)],
                    },
                    Snapshot {
                        customers: vec![(1, c1)],
                        orders: vec![(true, Some(score), count1), (false, Some(i64::MAX), 1)],
                    },
                    Snapshot {
                        customers: vec![(2, c2)],
                        orders: vec![(true, Some(score + step), count2)],
                    },
                    Snapshot {
                        customers: vec![(3, c3)],
                        orders: vec![(true, None, null3)],
                    },
                ];
                for snapshot in &mut history {
                    snapshot.customers.sort();
                    snapshot.orders.sort();
                }
                history
            },
        )
}

fn retained_generated_history() -> History {
    let mut customers = BTreeMap::<u8, i64>::new();
    let mut orders = BTreeMap::<(bool, Option<i64>), i64>::new();
    let mut history = Vec::new();
    for epoch in 0..4 {
        for line in
            include_str!("../../../fixtures/g1/filtered-join-count-expression/transactions.csv")
                .lines()
                .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let parts = line.split(',').collect::<Vec<_>>();
            let [row_epoch, relation, weight, region, enabled, score] = parts.as_slice() else {
                panic!("invalid filtered COUNT expression fixture row")
            };
            if row_epoch.parse::<usize>().unwrap() != epoch {
                continue;
            }
            let weight = weight.parse::<i64>().unwrap();
            match *relation {
                "customer" => {
                    let key = match *region {
                        "North" => 0,
                        "South" => 1,
                        "East" => 2,
                        "West" => 3,
                        _ => panic!("invalid generated fixture region"),
                    };
                    update_snapshot(&mut customers, key, weight);
                }
                "order" => {
                    let score = if *score == "NULL" {
                        None
                    } else {
                        Some(score.parse::<i64>().unwrap())
                    };
                    update_snapshot(
                        &mut orders,
                        (enabled.parse::<bool>().unwrap(), score),
                        weight,
                    );
                }
                _ => panic!("invalid filtered COUNT expression fixture relation"),
            }
        }
        history.push(Snapshot {
            customers: customers
                .iter()
                .map(|(&region, &weight)| (region, u8::try_from(weight).unwrap()))
                .collect(),
            orders: orders
                .iter()
                .map(|(&(enabled, score), &weight)| (enabled, score, u8::try_from(weight).unwrap()))
                .collect(),
        });
    }
    history
}

fn update_snapshot<K: Ord>(state: &mut BTreeMap<K, i64>, key: K, weight: i64) {
    let next = state
        .get(&key)
        .copied()
        .unwrap_or_default()
        .checked_add(weight)
        .unwrap();
    assert!(next >= 0);
    if next == 0 {
        state.remove(&key);
    } else {
        state.insert(key, next);
    }
}

fn history_config() -> Config {
    Config {
        cases: 64,
        rng_seed: RngSeed::Fixed(0x1450_0401),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 256,
        ..Config::default()
    }
}

fn verify_history(
    plan: &rock_algebra::Plan,
    customer_schema: &Schema,
    order_schema: &Schema,
    history: &History,
) -> Result<(), TestCaseError> {
    let empty = Snapshot {
        customers: vec![],
        orders: vec![],
    };
    let mut engine = JoinCountEngine::new(plan, limits())
        .map_err(|error| TestCaseError::fail(format!("engine construction: {error:?}")))?;
    let mut observed = BTreeMap::new();
    apply_delta(&mut observed, engine.output());
    prop_assert_eq!(&observed, &raw_expected(plan, &empty));
    let reference_empty = evaluate(
        plan,
        &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
        ReferenceLimits {
            work: 10_000_000,
            rows: 1_000,
            bytes: 10_000_000,
        },
    )
    .map_err(|error| TestCaseError::fail(format!("empty reference: {error:?}")))?;
    prop_assert_eq!(&observed, &reference_empty);
    let mut old_customers = BTreeMap::new();
    let mut old_orders = BTreeMap::new();
    for (epoch, snapshot) in history.iter().enumerate() {
        let (customers, orders) = source_rows(snapshot, customer_schema, order_schema);
        let left = row_changes(&old_customers, &customers);
        let right = row_changes(&old_orders, &orders);
        prop_assert!(!left.is_empty() && !right.is_empty());
        let delta = engine
            .apply(Epoch(epoch as u64), &left, &right)
            .map_err(|error| TestCaseError::fail(format!("epoch {epoch}: {error:?}")))?;
        apply_delta(&mut observed, delta);

        let expected = raw_expected(plan, snapshot);
        prop_assert_eq!(&observed, &expected);
        let actual = evaluate(
            plan,
            &Sources::from([
                (RelationId(1), customers.clone().into_iter().collect()),
                (RelationId(2), orders.clone().into_iter().collect()),
            ]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1_000,
                bytes: 10_000_000,
            },
        )
        .map_err(|error| TestCaseError::fail(format!("epoch {epoch} reference: {error:?}")))?;
        prop_assert_eq!(&observed, &actual);
        old_customers = customers;
        old_orders = orders;
    }
    Ok(())
}

#[test]
fn generated_sql_bound_projected_join_count_histories_match_each_cut() {
    let (customer_schema, order_schema) = schemas();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &customer_schema,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &order_schema,
        },
    ];
    let plan = bind_join(DERIVED_SQL, &relations).unwrap();
    let first = RefCell::new(None);
    TestRunner::new(history_config())
        .run(&history_strategy(), |history| {
            if first.borrow().is_none() {
                *first.borrow_mut() = Some(history.clone());
            }
            verify_history(&plan, &customer_schema, &order_schema, &history)
        })
        .unwrap();
    assert_eq!(first.into_inner().unwrap(), retained_generated_history());
}

#[test]
fn bigint_boundary_filter_duplicate_retraction_and_reversal_match_each_cut() {
    let (customer_schema, order_schema) = schemas();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &customer_schema,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &order_schema,
        },
    ];
    let threshold = i64::MAX - 2;
    let sql = format!(
        "SELECT c.region, COUNT(*) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.score > {threshold} GROUP BY c.region"
    );
    let plan = bind_join(&sql, &relations).unwrap();
    let wrong_threshold = bind_join(
        &sql.replace(&threshold.to_string(), &(threshold - 1).to_string()),
        &relations,
    )
    .unwrap();
    let output = |count| {
        Row::new(
            plan.schema(),
            vec![Value::Text("North".into()), Value::BigInt(count)],
        )
        .unwrap()
    };
    let expected = |count: Option<i64>| {
        count
            .map(|count| BTreeMap::from([(output(count), 1)]))
            .unwrap_or_default()
    };
    let customer = customer(&customer_schema, "North");
    let excluded = order(&order_schema, true, Some(threshold));
    let included = order(&order_schema, true, Some(threshold + 1));
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    let mut observed = BTreeMap::new();
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let verify = |cut,
                  count,
                  observed: &BTreeMap<Row, i64>,
                  customers: &BTreeMap<Row, i64>,
                  orders: &BTreeMap<Row, i64>| {
        assert_eq!(observed, &expected(count), "raw expectation at cut {cut}");
        let sources = Sources::from([
            (
                RelationId(1),
                customers
                    .iter()
                    .map(|(row, weight)| (row.clone(), *weight))
                    .collect(),
            ),
            (
                RelationId(2),
                orders
                    .iter()
                    .map(|(row, weight)| (row.clone(), *weight))
                    .collect(),
            ),
        ]);
        let reference = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                work: 10_000_000,
                rows: 1_000,
                bytes: 10_000_000,
            },
        )
        .unwrap();
        assert_eq!(observed, &reference, "independent reference at cut {cut}");
        if cut == 3 {
            assert_eq!(
                evaluate(
                    &wrong_threshold,
                    &sources,
                    ReferenceLimits {
                        work: 10_000_000,
                        rows: 1_000,
                        bytes: 10_000_000,
                    },
                )
                .unwrap(),
                expected(Some(1)),
                "one-lower threshold must distinguish the boundary cut"
            );
        }
    };
    verify(0, None, &observed, &customers, &orders);
    let steps = [
        (
            vec![(customer.clone(), 1)],
            vec![(included.clone(), 2)],
            Some(2),
        ),
        (vec![], vec![(included.clone(), -1)], Some(1)),
        (
            vec![],
            vec![(included.clone(), -1), (excluded.clone(), 1)],
            None,
        ),
        (vec![], vec![(excluded, -1), (included.clone(), 1)], Some(1)),
        (vec![(customer, -1)], vec![(included, -1)], None),
    ];
    for (cut, (left, right, count)) in steps.iter().enumerate() {
        apply_delta(&mut customers, left);
        apply_delta(&mut orders, right);
        apply_delta(
            &mut observed,
            engine.apply(Epoch(cut as u64), left, right).unwrap(),
        );
        verify(cut + 1, *count, &observed, &customers, &orders);
    }
}

#[test]
fn original_sql_filtered_count_expression_runs_complete_epochs_and_retries() {
    let (c, o) = schemas();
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
    let plan = bind_join(SQL, &relations).unwrap();
    let output = |region: &str, n| {
        Row::new(
            plan.schema(),
            vec![Value::Text(region.into()), Value::BigInt(n)],
        )
        .unwrap()
    };
    let north = customer(&c, "North");
    let south = customer(&c, "South");
    let east = customer(&c, "East");
    let null = order(&o, true, None);
    let four = order(&o, true, Some(4));
    let disabled = order(&o, false, Some(i64::MAX));
    let overflow = order(&o, true, Some(i64::MAX));
    let six = order(&o, true, Some(6));
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    assert!(engine.output().is_empty());
    let mut bag = BTreeMap::new();
    apply_delta(
        &mut bag,
        engine
            .apply(
                Epoch(0),
                &vec![(north.clone(), 1)],
                &vec![(null.clone(), 2), (disabled.clone(), 1)],
            )
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(output("North", 0), 1)]));
    apply_delta(
        &mut bag,
        engine
            .apply(
                Epoch(1),
                &vec![(north, -1), (south.clone(), 1)],
                &vec![(null, -2), (four.clone(), 2)],
            )
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(output("South", 2), 1)]));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(south.clone(), 1)]),
                (
                    RelationId(2),
                    vec![(four.clone(), 2), (disabled.clone(), 1)]
                )
            ]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        bag
    );
    let before = engine.output().to_vec();
    assert_eq!(
        engine.apply(
            Epoch(2),
            &vec![(south.clone(), -1), (east.clone(), 1)],
            &vec![(disabled.clone(), -1), (overflow, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(engine.output(), before);
    apply_delta(
        &mut bag,
        engine
            .apply(
                Epoch(2),
                &vec![(south, -1), (east.clone(), 1)],
                &vec![(disabled, -1), (six.clone(), 1)],
            )
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(output("East", 3), 1)]));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(east.clone(), 1)]),
                (RelationId(2), vec![(four.clone(), 2), (six.clone(), 1)])
            ]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        bag
    );
    apply_delta(
        &mut bag,
        engine
            .apply(Epoch(3), &vec![(east, -1)], &vec![(four, -2), (six, -1)])
            .unwrap(),
    );
    assert!(bag.is_empty());
}

#[test]
fn ungrouped_zero_and_invalid_excluded_retraction_retry() {
    let (c, o) = schemas();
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
    let sql = "SELECT COUNT(o.score + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled";
    let plan = bind_join(sql, &relations).unwrap();
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(engine.output(), &[(zero, 1)]);
    let l = customer(&c, "North");
    let excluded = order(&o, false, Some(i64::MAX));
    assert!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![(excluded.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(excluded.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), &vec![], &vec![(excluded, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn late_output_limit_rejection_retries_like_clean_replay() {
    let (c, o) = schemas();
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
    let plan = bind_join(SQL, &relations).unwrap();
    let mut bounds = limits();
    bounds.output_rows = 1;
    let north = customer(&c, "North");
    let south = customer(&c, "South");
    let yes = order(&o, true, Some(1));
    let no = order(&o, false, Some(2));
    let first_left = vec![(north.clone(), 1)];
    let first_right = vec![(yes, 1), (no.clone(), 1)];
    let mut engine = JoinCountEngine::new(&plan, bounds).unwrap();
    let first = engine
        .apply(Epoch(0), &first_left, &first_right)
        .unwrap()
        .to_vec();
    assert_eq!(
        engine.apply(Epoch(1), &vec![(north, -1), (south, 1)], &vec![]),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), first);
    let retry = engine
        .apply(Epoch(1), &vec![], &vec![(no.clone(), -1)])
        .unwrap()
        .to_vec();
    let mut clean = JoinCountEngine::new(&plan, bounds).unwrap();
    assert_eq!(
        clean.apply(Epoch(0), &first_left, &first_right).unwrap(),
        first
    );
    assert_eq!(
        clean.apply(Epoch(1), &vec![], &vec![(no, -1)]).unwrap(),
        retry
    );
    assert_eq!(clean.epoch(), engine.epoch());
}

#[test]
fn nullable_filter_masks_wide_rows_and_preserves_zero_count_group() {
    let (c, base_o) = schemas();
    let mut fields = base_o.fields().to_vec();
    fields[1].nullable = true;
    let o = Schema::new(fields).unwrap();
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
    let p = bind_join(SQL, &relations).unwrap();
    let north = customer(&c, "North");
    let excluded = Row::new(
        &o,
        vec![Value::BigInt(7), Value::Null, Value::BigInt(i64::MAX)],
    )
    .unwrap();
    let included_null = order(&o, true, None);
    let zero = Row::new(
        p.schema(),
        vec![Value::Text("North".into()), Value::BigInt(0)],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(
        e.apply(
            Epoch(0),
            &vec![(north, i64::MAX)],
            &vec![(excluded.clone(), 3)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(included_null, 2)])
            .unwrap(),
        &[(zero.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(excluded.clone(), -4)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), &[(zero, 1)]);
    assert!(
        e.apply(Epoch(2), &vec![], &vec![(excluded, -3)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn sql_filtered_self_join_expression_distinct_keys_retries() {
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "left_key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "right_key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "score".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let relations = [Relation {
        name: "items",
        id: RelationId(9),
        schema: &input,
    }];
    let plan = bind_join("SELECT a.left_key, COUNT(b.score + 1) AS n FROM items a JOIN items b ON a.left_key = b.right_key WHERE b.enabled GROUP BY a.left_key", &relations).unwrap();
    let row = |a, b, enabled, score| {
        Row::new(
            &input,
            vec![
                Value::BigInt(a),
                Value::BigInt(b),
                Value::Boolean(enabled),
                Value::BigInt(score),
            ],
        )
        .unwrap()
    };
    let (a, disabled, bad, six) = (
        row(1, 2, true, 4),
        row(2, 1, false, i64::MAX),
        row(2, 1, true, i64::MAX),
        row(2, 1, true, 6),
    );
    let group = |key| Row::new(plan.schema(), vec![Value::BigInt(key), Value::BigInt(1)]).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    let mut bag = BTreeMap::new();
    apply_delta(&mut bag, engine.output());
    assert!(bag.is_empty());
    apply_delta(
        &mut bag,
        engine
            .apply_self(Epoch(0), &vec![(a.clone(), 1), (disabled.clone(), 1)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(group(2), 1)]));
    let old_output = engine.output().to_vec();
    assert_eq!(
        engine.apply_self(Epoch(1), &vec![(disabled.clone(), -1), (bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), old_output);
    apply_delta(
        &mut bag,
        engine
            .apply_self(Epoch(1), &vec![(disabled, -1), (six.clone(), 1)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(group(1), 1), (group(2), 1)]));
    apply_delta(
        &mut bag,
        engine
            .apply_self(Epoch(2), &vec![(a, -1), (six, -1)])
            .unwrap(),
    );
    assert!(bag.is_empty());
}
