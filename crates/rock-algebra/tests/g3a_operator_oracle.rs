//! G3a/P3.1a raw-cut fixture for left-join match crossings and DISTINCT deletes.
//! SQL binding, incremental execution and durable recovery remain with their
//! owning G3a work.

use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
struct Customer {
    id: i64,
    region: &'static str,
    key: Option<i64>,
}

#[derive(Clone, Copy)]
struct Order {
    id: i64,
    key: Option<i64>,
    // Non-key output makes a NULL=NULL match differ from an unmatched row.
    payload: i64,
}

struct Cut {
    customers: Vec<Customer>,
    orders: Vec<Order>,
}

type JoinRow = (i64, &'static str, Option<i64>);

#[derive(Debug, PartialEq, Eq)]
struct Results {
    left_join: BTreeMap<JoinRow, usize>,
    distinct_order_keys: BTreeSet<Option<i64>>,
}

fn customer(id: i64, region: &'static str, key: Option<i64>) -> Customer {
    Customer { id, region, key }
}

fn order(id: i64, key: Option<i64>, payload: i64) -> Order {
    Order { id, key, payload }
}

fn evaluate(cut: &Cut) -> Results {
    let mut left_join = BTreeMap::new();
    for customer in &cut.customers {
        let mut matched = false;
        for order in cut
            .orders
            .iter()
            .filter(|order| customer.key.is_some() && customer.key == order.key)
        {
            matched = true;
            *left_join
                .entry((customer.id, customer.region, Some(order.payload)))
                .or_default() += 1;
        }
        if !matched {
            *left_join
                .entry((customer.id, customer.region, None))
                .or_default() += 1;
        }
    }

    Results {
        left_join,
        distinct_order_keys: cut.orders.iter().map(|order| order.key).collect(),
    }
}

fn history() -> Vec<Cut> {
    let customers = vec![
        customer(1, "North", Some(1)),
        customer(2, "South", Some(2)),
        customer(3, "West", Some(3)),
        customer(4, "Unknown", None),
    ];
    let orders = vec![
        order(11, Some(1), 1),
        order(12, Some(1), 1),
        order(13, Some(1), 1),
        order(21, Some(2), 2),
        order(41, None, 41),
    ];
    let mut cuts = vec![Cut {
        customers: customers.clone(),
        orders: orders.clone(),
    }];

    let mut customers = customers;
    customers[1].region = "East";
    let mut orders = orders;
    orders.extend([order(22, Some(2), 2), order(31, Some(3), 3)]);
    cuts.push(Cut {
        customers: customers.clone(),
        orders: orders.clone(),
    });

    orders.retain(|order| !matches!(order.id, 12 | 13));
    cuts.push(Cut {
        customers: customers.clone(),
        orders: orders.clone(),
    });

    orders.retain(|order| !matches!(order.id, 11 | 21 | 22));
    orders.push(order(14, Some(1), 1));
    cuts.push(Cut {
        customers: customers.clone(),
        orders: orders.clone(),
    });

    orders.retain(|order| !matches!(order.id, 14 | 31));
    cuts.push(Cut { customers, orders });
    cuts
}

fn row(id: i64, region: &'static str, order_payload: Option<i64>) -> JoinRow {
    (id, region, order_payload)
}

fn expected(left_join: &[(JoinRow, usize)], distinct_order_keys: &[Option<i64>]) -> Results {
    Results {
        left_join: left_join.iter().copied().collect(),
        distinct_order_keys: distinct_order_keys.iter().copied().collect(),
    }
}

#[test]
fn g3a_oracle_covers_first_last_matches_duplicate_delete_and_null_keys() {
    let expected = [
        expected(
            &[
                (row(1, "North", Some(1)), 3),
                (row(2, "South", Some(2)), 1),
                (row(3, "West", None), 1),
                (row(4, "Unknown", None), 1),
            ],
            &[None, Some(1), Some(2)],
        ),
        expected(
            &[
                (row(1, "North", Some(1)), 3),
                (row(2, "East", Some(2)), 2),
                (row(3, "West", Some(3)), 1),
                (row(4, "Unknown", None), 1),
            ],
            &[None, Some(1), Some(2), Some(3)],
        ),
        expected(
            &[
                (row(1, "North", Some(1)), 1),
                (row(2, "East", Some(2)), 2),
                (row(3, "West", Some(3)), 1),
                (row(4, "Unknown", None), 1),
            ],
            &[None, Some(1), Some(2), Some(3)],
        ),
        expected(
            &[
                (row(1, "North", Some(1)), 1),
                (row(2, "East", None), 1),
                (row(3, "West", Some(3)), 1),
                (row(4, "Unknown", None), 1),
            ],
            &[None, Some(1), Some(3)],
        ),
        expected(
            &[
                (row(1, "North", None), 1),
                (row(2, "East", None), 1),
                (row(3, "West", None), 1),
                (row(4, "Unknown", None), 1),
            ],
            &[None],
        ),
    ];

    let actual = history().iter().map(evaluate).collect::<Vec<_>>();
    assert_eq!(actual, expected);
    assert!(actual[0].left_join.contains_key(&row(4, "Unknown", None)));
    assert!(
        !actual[0]
            .left_join
            .contains_key(&row(4, "Unknown", Some(41)))
    );
    assert_eq!(actual[0].left_join[&row(1, "North", Some(1))], 3);
    assert!(actual[3].left_join.contains_key(&row(1, "North", Some(1))));
    assert!(!actual[3].left_join.contains_key(&row(1, "North", None)));
    assert!(actual[4].left_join.contains_key(&row(1, "North", None)));
    assert!(actual[2].distinct_order_keys.contains(&Some(1)));
    assert!(actual[3].distinct_order_keys.contains(&Some(1)));
    assert!(!actual[4].distinct_order_keys.contains(&Some(1)));
}
