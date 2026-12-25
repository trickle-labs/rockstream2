use super::*;
use rock_sql::ApplicationQuery;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

type Bag = BTreeMap<String, i64>;

fn change(old: Option<Row>, new: Option<Row>) -> Change {
    Change {
        old,
        new,
        note: None,
    }
}

fn queries() -> [ApplicationQuery; 10] {
    [
        ApplicationQuery::Left,
        ApplicationQuery::NullableLeft,
        ApplicationQuery::Distinct,
        ApplicationQuery::Semi,
        ApplicationQuery::Anti,
        ApplicationQuery::Grouped,
        ApplicationQuery::Scalar,
        ApplicationQuery::RegionalSales,
        ApplicationQuery::RegionalAvg,
        ApplicationQuery::NotIn,
    ]
}

fn add(bag: &mut Bag, row: Vec<Value>, weight: i64) {
    let row = Value::Array(row).to_string();
    let next = bag
        .get(&row)
        .copied()
        .unwrap_or(0)
        .checked_add(weight)
        .unwrap();
    if next == 0 {
        bag.remove(&row);
    } else {
        bag.insert(row, next);
    }
}

fn contains(bag: &Bag, row: Vec<Value>) -> bool {
    bag.contains_key(&Value::Array(row).to_string())
}

fn count(bag: &Bag, row: Vec<Value>) -> Option<&i64> {
    bag.get(&Value::Array(row).to_string())
}

// Independent bounded reference for PostgreSQL AVG(NUMERIC(18,2)): select
// PostgreSQL's base-10000 division scale from decimal digits, then round ties
// away from zero and render every selected fractional digit.
fn reference_avg(sum_cents: i128, count: i64) -> String {
    assert!(count > 0);
    let magnitude = sum_cents.unsigned_abs();
    let (sum_weight, sum_leading) = if magnitude == 0 {
        (0, 0)
    } else {
        let digits = magnitude.to_string().len() as i32;
        let exponent = digits - 1 - 2;
        let leading = (exponent.rem_euclid(4) + 1) as u32;
        let first = if digits >= leading as i32 {
            magnitude / 10u128.pow(digits as u32 - leading)
        } else {
            magnitude * 10u128.pow(leading - digits as u32)
        };
        (exponent.div_euclid(4), first)
    };
    let mut count_leading = u128::try_from(count).unwrap();
    let mut count_weight = 0;
    while count_leading >= 10_000 {
        count_leading /= 10_000;
        count_weight += 1;
    }
    let weight = sum_weight - count_weight - i32::from(sum_leading <= count_leading);
    let scale = (16 - 4 * weight).max(2) as u32;
    let scaled = magnitude * 10u128.pow(scale - 2);
    let divisor = u128::try_from(count).unwrap();
    let mut coefficient = scaled / divisor;
    if scaled % divisor >= divisor.div_ceil(2) {
        coefficient += 1;
    }
    let digits = coefficient.to_string();
    let scale = scale as usize;
    let body = if digits.len() <= scale {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    } else {
        let split = digits.len() - scale;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if sum_cents < 0 && coefficient != 0 {
        format!("-{body}")
    } else {
        body
    }
}

pub(in crate::native) fn observed(rows: Vec<(Vec<Value>, i64)>) -> Bag {
    let mut bag = Bag::new();
    for (row, weight) in rows {
        assert!(
            weight > 0,
            "application result has nonpositive multiplicity"
        );
        add(&mut bag, row, weight);
    }
    bag
}

fn nullable_key(id: i64) -> Option<i64> {
    (id != 0).then_some(id)
}

fn nullable_cents(cents: i64) -> Option<i64> {
    (cents != 0).then_some(cents)
}

fn null_safe_join_key(left: i64, right: i64) -> bool {
    left != 0 && right != 0 && left == right
}

/// Raw nested-loop SQL semantics over canonical source images. This does not
/// call the incremental operator or its physical indexes.
pub(in crate::native) fn raw_bag(query: ApplicationQuery, images: &BTreeMap<[u8; 9], Row>) -> Bag {
    let customers = images
        .values()
        .filter_map(|row| match row {
            Row::C(id, region) => Some((*id, region.as_str())),
            Row::O(..) => None,
        })
        .collect::<Vec<_>>();
    let orders = images
        .values()
        .filter_map(|row| match row {
            Row::O(id, customer, cents) => Some((*id, *customer, *cents)),
            Row::C(..) => None,
        })
        .collect::<Vec<_>>();
    let mut result = Bag::new();

    match query {
        ApplicationQuery::Left => {
            for (customer, region) in customers {
                let matches = orders
                    .iter()
                    .filter(|(_, order_customer, _)| customer == *order_customer)
                    .collect::<Vec<_>>();
                if matches.is_empty() {
                    add(
                        &mut result,
                        vec![json!(customer), json!(region), Value::Null],
                        1,
                    );
                } else {
                    for (_, _, cents) in matches {
                        add(
                            &mut result,
                            vec![json!(customer), json!(region), json!(cents)],
                            1,
                        );
                    }
                }
            }
        }
        ApplicationQuery::NullableLeft => {
            for (customer, region) in customers {
                let matches = orders
                    .iter()
                    .filter(|(_, order_customer, _)| {
                        matches!((nullable_key(customer), nullable_key(*order_customer)), (Some(a), Some(b)) if a == b)
                    })
                    .collect::<Vec<_>>();
                if matches.is_empty() {
                    add(
                        &mut result,
                        vec![json!(customer), json!(region), Value::Null],
                        1,
                    );
                } else {
                    for (_, _, cents) in matches {
                        add(
                            &mut result,
                            vec![json!(customer), json!(region), json!(cents)],
                            1,
                        );
                    }
                }
            }
        }
        ApplicationQuery::Distinct => {
            let keys = orders
                .iter()
                .map(|(_, customer, _)| nullable_key(*customer))
                .collect::<BTreeSet<_>>();
            for key in keys {
                add(&mut result, vec![json!(key)], 1);
            }
        }
        ApplicationQuery::Semi | ApplicationQuery::Anti => {
            for (customer, region) in customers {
                let exists = orders
                    .iter()
                    .any(|(_, order_customer, _)| null_safe_join_key(customer, *order_customer));
                if exists == matches!(query, ApplicationQuery::Semi) {
                    add(&mut result, vec![json!(region)], 1);
                }
            }
        }
        ApplicationQuery::Grouped => {
            let mut groups: BTreeMap<Option<i64>, Vec<Option<i64>>> = BTreeMap::new();
            for (_, customer, cents) in orders {
                groups
                    .entry(nullable_key(customer))
                    .or_default()
                    .push(nullable_cents(cents));
            }
            for (customer, cents) in groups {
                let mut present = cents.into_iter().flatten().collect::<Vec<_>>();
                present.sort_unstable();
                add(
                    &mut result,
                    vec![
                        json!(customer),
                        json!(present.first().copied()),
                        json!(present.last().copied()),
                    ],
                    1,
                );
            }
        }
        ApplicationQuery::RegionalSales | ApplicationQuery::RegionalAvg => {
            let mut groups: BTreeMap<&str, (i64, i128)> = BTreeMap::new();
            for &(customer, region) in &customers {
                for &(_, order_customer, cents) in &orders {
                    if customer == order_customer {
                        let (count, sum) = groups.entry(region).or_default();
                        *count += 1;
                        *sum += i128::from(cents);
                    }
                }
            }
            for (region, (count, sum)) in groups {
                if query == ApplicationQuery::RegionalSales {
                    add(
                        &mut result,
                        vec![json!(region), json!(count), json!(sum.to_string())],
                        1,
                    );
                } else {
                    add(
                        &mut result,
                        vec![json!(region), json!(reference_avg(sum, count))],
                        1,
                    );
                }
            }
        }
        ApplicationQuery::NotIn => {
            let right = orders
                .iter()
                .map(|(_, customer, _)| nullable_key(*customer))
                .collect::<BTreeSet<_>>();
            let has_null = right.contains(&None);
            for &(customer, region) in &customers {
                let left = nullable_key(customer);
                if right.is_empty() || (left.is_some() && !has_null && !right.contains(&left)) {
                    add(&mut result, vec![json!(region)], 1);
                }
            }
        }
        ApplicationQuery::Scalar => {
            let mut present = orders
                .iter()
                .filter_map(|(_, _, cents)| nullable_cents(*cents))
                .collect::<Vec<_>>();
            present.sort_unstable();
            add(
                &mut result,
                vec![
                    json!(present.first().copied()),
                    json!(present.last().copied()),
                ],
                1,
            );
        }
    }
    result
}

fn apply_raw(images: &mut BTreeMap<[u8; 9], Row>, changes: &[Change]) {
    let mut next = images.clone();
    for change in changes {
        match (&change.old, &change.new) {
            (Some(old), Some(new)) => assert_eq!(old.key(), new.key()),
            (None, None) => panic!("invalid empty test change"),
            _ => {}
        }
        if let Some(old) = &change.old {
            assert_eq!(next.remove(&old.key()).as_ref(), Some(old));
        }
        if let Some(new) = &change.new {
            assert!(next.insert(new.key(), new.clone()).is_none());
        }
    }
    *images = next;
}

fn check_cut(view: &View, query: ApplicationQuery, images: &BTreeMap<[u8; 9], Row>) -> Outcome<()> {
    view.verify(images)?;
    assert_eq!(observed(view.application_rows()), raw_bag(query, images));
    Ok(())
}

fn transaction_history() -> Vec<Vec<Change>> {
    let c1 = Row::C(1, "North".into());
    let c2 = Row::C(2, "North".into());
    let c3 = Row::C(3, "South".into());
    let c0 = Row::C(0, "Zero".into());
    let c4 = Row::C(4, "West".into());
    let o10 = Row::O(10, 1, 100);
    let o11 = Row::O(11, 1, 100);
    let o12 = Row::O(12, 1, 200);
    let o20 = Row::O(20, 2, 0);
    let o30 = Row::O(30, 3, 200);
    let o31 = Row::O(31, 3, 300);
    let o40 = Row::O(40, 0, 0);
    let o41 = Row::O(41, 0, 100);
    let o42 = Row::O(42, 99, 300);
    let o43 = Row::O(43, 8, 0);

    vec![
        [c1.clone(), c2.clone(), c3.clone(), c0.clone(), c4.clone()]
            .into_iter()
            .chain([
                o10.clone(),
                o11.clone(),
                o12.clone(),
                o20.clone(),
                o30.clone(),
                o31.clone(),
                o40.clone(),
                o41.clone(),
                o42.clone(),
                o43.clone(),
            ])
            .map(|row| change(None, Some(row)))
            .collect(),
        vec![
            change(Some(c1), Some(Row::C(1, "East".into()))),
            change(Some(c2), Some(Row::C(2, "East".into()))),
            change(Some(o10.clone()), Some(Row::O(10, 2, 100))),
            change(Some(Row::O(10, 2, 100)), Some(Row::O(10, 3, 300))),
            change(Some(o20.clone()), Some(Row::O(20, 1, 100))),
        ],
        vec![change(Some(o12), None), change(Some(o30), None)],
        vec![
            change(Some(o11), None),
            change(Some(Row::O(20, 1, 100)), None),
            change(Some(Row::O(10, 3, 300)), None),
            change(Some(o31), None),
        ],
        vec![
            change(None, Some(Row::O(13, 1, 0))),
            change(None, Some(Row::O(14, 2, 200))),
        ],
        vec![change(Some(o40), None)],
        vec![change(Some(o41), None)],
        vec![
            change(Some(Row::O(13, 1, 0)), None),
            change(Some(Row::O(14, 2, 200)), None),
            change(Some(o42), None),
            change(Some(o43), None),
        ],
        vec![change(Some(Row::C(1, "East".into())), None)],
    ]
}

fn exercise_history(query: ApplicationQuery, history: &[Vec<Change>]) -> Outcome<()> {
    for plan in [Plan::Scan, Plan::Indexed] {
        let mut view = View::application(plan, query);
        let mut images = BTreeMap::new();
        check_cut(&view, query, &images)?;
        for changes in history {
            view.apply(changes)?;
            apply_raw(&mut images, changes);
            check_cut(&view, query, &images)?;
        }
    }
    Ok(())
}

#[test]
fn fixed_query_histories_match_independent_raw_bags_at_every_cut() -> Outcome<()> {
    let history = transaction_history();
    for query in queries() {
        exercise_history(query, &history)?;
    }
    Ok(())
}

#[test]
fn small_exhaustive_order_replacements_match_every_fixed_query() -> Outcome<()> {
    let states = [0, 1, 2]
        .into_iter()
        .flat_map(|key| [0, 100].into_iter().map(move |cents| (key, cents)));
    let states = states.collect::<Vec<_>>();
    for &(old_key, old_cents) in &states {
        for &(new_key, new_cents) in &states {
            let history = vec![
                vec![
                    change(None, Some(Row::C(1, "N".into()))),
                    change(None, Some(Row::C(2, "S".into()))),
                    change(None, Some(Row::O(10, old_key, old_cents))),
                ],
                vec![change(
                    Some(Row::O(10, old_key, old_cents)),
                    Some(Row::O(10, new_key, new_cents)),
                )],
            ];
            for query in queries() {
                exercise_history(query, &history)?;
            }
        }
    }
    Ok(())
}

#[test]
fn delete_reinsert_and_side_order_preserve_every_complete_cut() -> Outcome<()> {
    let customer = Row::C(1, "N".into());
    let replacement = Row::C(1, "S".into());
    let order = Row::O(10, 1, 100);
    for key in [0, 1, 2] {
        for amount in [-100, 0, 100] {
            for duplicate in [false, true] {
                let mut seed = vec![
                    change(None, Some(customer.clone())),
                    change(None, Some(order.clone())),
                ];
                if duplicate {
                    seed.push(change(None, Some(Row::O(11, 1, 100))));
                }
                let moved = Row::O(10, key, amount);
                let left = change(Some(customer.clone()), Some(replacement.clone()));
                let right = change(Some(order.clone()), Some(moved.clone()));
                let alternatives = [
                    vec![left.clone(), right.clone()],
                    vec![right, left],
                    vec![
                        change(Some(order.clone()), None),
                        change(Some(customer.clone()), None),
                        change(None, Some(moved.clone())),
                        change(None, Some(replacement.clone())),
                    ],
                ];
                for query in queries() {
                    for changes in &alternatives {
                        exercise_history(
                            query,
                            &[
                                seed.clone(),
                                changes.clone(),
                                vec![change(Some(moved.clone()), None)],
                            ],
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

#[test]
fn edge_limit_skew_and_failed_batches_preserve_each_result() -> Outcome<()> {
    let seed = (1..=16)
        .map(|id| {
            change(
                None,
                Some(Row::C(id, (if id == 1 { "Hot" } else { "Cold" }).into())),
            )
        })
        .chain((1..=16).map(|id| change(None, Some(Row::O(100 + id, 1, id * 100)))))
        .collect::<Vec<_>>();
    assert_eq!(seed.len(), 32);

    for query in queries() {
        for plan in [Plan::Scan, Plan::Indexed] {
            let mut view = View::application(plan, query);
            let mut images = BTreeMap::new();
            check_cut(&view, query, &images)?;
            view.apply(&seed)?;
            apply_raw(&mut images, &seed);
            check_cut(&view, query, &images)?;

            let before = observed(view.application_rows());
            let extra = change(None, Some(Row::O(200, 1, 0)));
            assert!(view.apply(&[extra]).is_err());
            check_cut(&view, query, &images)?;
            let too_many = (100..133)
                .map(|id| change(None, Some(Row::C(id, "Rejected".into()))))
                .collect::<Vec<_>>();
            assert!(view.apply(&too_many).is_err());
            assert_eq!(observed(view.application_rows()), before);
            check_cut(&view, query, &images)?;

            let partially_valid = [
                change(
                    Some(Row::C(1, "Hot".into())),
                    Some(Row::C(1, "Warm".into())),
                ),
                change(
                    Some(Row::C(2, "Wrong old image".into())),
                    Some(Row::C(2, "Warm".into())),
                ),
            ];
            assert!(view.apply(&partially_valid).is_err());
            assert_eq!(observed(view.application_rows()), before);
            check_cut(&view, query, &images)?;

            let retry = [
                change(
                    Some(Row::C(1, "Hot".into())),
                    Some(Row::C(1, "Warm".into())),
                ),
                change(
                    Some(Row::C(2, "Cold".into())),
                    Some(Row::C(2, "Warm".into())),
                ),
            ];
            view.apply(&retry)?;
            apply_raw(&mut images, &retry);
            check_cut(&view, query, &images)?;
        }
    }
    Ok(())
}

#[test]
fn semantic_negative_controls_distinguish_null_moves_support_and_successors() -> Outcome<()> {
    let history = transaction_history();
    let mut images = BTreeMap::new();
    apply_raw(&mut images, &history[0]);

    let null_left = raw_bag(ApplicationQuery::NullableLeft, &images);
    assert!(contains(
        &null_left,
        vec![json!(0), json!("Zero"), Value::Null]
    ));
    assert!(!contains(
        &null_left,
        vec![json!(0), json!("Zero"), json!(0)]
    ));
    let null_as_equal = vec![
        (vec![json!(0), json!("Zero"), json!(0)], 1),
        (vec![json!(0), json!("Zero"), json!(100)], 1),
    ];
    assert_ne!(null_left, observed(null_as_equal));

    let left = raw_bag(ApplicationQuery::Left, &images);
    assert_eq!(
        count(&left, vec![json!(1), json!("North"), json!(100)]),
        Some(&2)
    );
    assert!(!contains(
        &left,
        vec![json!(1), json!("North"), Value::Null]
    ));
    let wrong_binding = vec![(vec![json!(1), json!("South"), json!(100)], 1)];
    assert_ne!(left, observed(wrong_binding));

    let grouped = raw_bag(ApplicationQuery::Grouped, &images);
    assert!(contains(&grouped, vec![json!(1), json!(100), json!(200)]));
    assert!(contains(&grouped, vec![json!(2), Value::Null, Value::Null]));
    assert!(contains(&grouped, vec![json!(8), Value::Null, Value::Null]));
    let scalar = raw_bag(ApplicationQuery::Scalar, &images);
    assert!(contains(&scalar, vec![json!(100), json!(300)]));
    apply_raw(&mut images, &history[1]);
    apply_raw(&mut images, &history[2]);
    let successor = raw_bag(ApplicationQuery::Grouped, &images);
    assert!(contains(&successor, vec![json!(1), json!(100), json!(100)]));
    assert!(!contains(
        &successor,
        vec![json!(1), json!(100), json!(200)]
    ));

    let distinct = raw_bag(ApplicationQuery::Distinct, &images);
    assert!(contains(&distinct, vec![Value::Null]));
    apply_raw(&mut images, &history[3]);
    let last_match = raw_bag(ApplicationQuery::Left, &images);
    assert!(contains(
        &last_match,
        vec![json!(1), json!("East"), Value::Null]
    ));
    assert!(!contains(
        &last_match,
        vec![json!(1), json!("East"), json!(100)]
    ));
    let semi = raw_bag(ApplicationQuery::Semi, &images);
    let anti = raw_bag(ApplicationQuery::Anti, &images);
    assert!(!contains(&semi, vec![json!("East")]));
    assert_eq!(count(&anti, vec![json!("East")]), Some(&2));
    apply_raw(&mut images, &history[4]);
    apply_raw(&mut images, &history[5]);
    apply_raw(&mut images, &history[6]);
    apply_raw(&mut images, &history[7]);
    assert!(contains(
        &raw_bag(ApplicationQuery::Scalar, &images),
        vec![Value::Null, Value::Null]
    ));
    Ok(())
}

#[test]
fn ms140_regional_aggregates_match_exact_sales_and_numeric_average() -> Outcome<()> {
    let sales = ApplicationQuery::RegionalSales;
    let avg = ApplicationQuery::RegionalAvg;
    let initial = [
        change(None, Some(Row::C(1, "North".into()))),
        change(None, Some(Row::C(2, "South".into()))),
        change(None, Some(Row::O(10, 1, 1_000))),
        change(None, Some(Row::O(11, 1, 2_000))),
        change(None, Some(Row::O(12, 2, 700))),
    ];
    for plan in [Plan::Scan, Plan::Indexed] {
        let mut view = View::application(plan, sales);
        let mut images = BTreeMap::new();
        check_cut(&view, sales, &images)?;
        view.apply(&initial)?;
        apply_raw(&mut images, &initial);
        check_cut(&view, sales, &images)?;
        assert_eq!(
            observed(view.application_rows()),
            observed(vec![
                (vec![json!("North"), json!(2), json!("3000")], 1),
                (vec![json!("South"), json!(1), json!("700")], 1),
            ])
        );

        let mut average = View::application(plan, avg);
        let mut avg_images = BTreeMap::new();
        average.apply(&initial)?;
        apply_raw(&mut avg_images, &initial);
        check_cut(&average, avg, &avg_images)?;
        assert_eq!(
            observed(average.application_rows()),
            observed(vec![
                (vec![json!("North"), json!("15.0000000000000000")], 1),
                (vec![json!("South"), json!("7.0000000000000000")], 1),
            ])
        );

        let replace = [
            change(
                Some(Row::C(1, "North".into())),
                Some(Row::C(1, "West".into())),
            ),
            change(Some(Row::O(10, 1, 1_000)), Some(Row::O(10, 2, 1_001))),
        ];
        view.apply(&replace)?;
        apply_raw(&mut images, &replace);
        check_cut(&view, sales, &images)?;
        average.apply(&replace)?;
        apply_raw(&mut avg_images, &replace);
        check_cut(&average, avg, &avg_images)?;

        let remove = [
            change(Some(Row::O(10, 2, 1_001)), None),
            change(Some(Row::O(11, 1, 2_000)), None),
            change(Some(Row::O(12, 2, 700)), None),
        ];
        view.apply(&remove)?;
        apply_raw(&mut images, &remove);
        check_cut(&view, sales, &images)?;
        average.apply(&remove)?;
        apply_raw(&mut avg_images, &remove);
        check_cut(&average, avg, &avg_images)?;
        assert!(view.application_rows().is_empty());
        assert!(average.application_rows().is_empty());
    }

    let tie = [
        change(None, Some(Row::C(1, "N".into()))),
        change(None, Some(Row::O(1, 1, 100))),
        change(None, Some(Row::O(2, 1, 101))),
    ];
    for plan in [Plan::Scan, Plan::Indexed] {
        let mut view = View::application(plan, avg);
        let mut images = BTreeMap::new();
        view.apply(&tie)?;
        apply_raw(&mut images, &tie);
        check_cut(&view, avg, &images)?;
        assert_eq!(
            view.application_rows(),
            vec![(vec![json!("N"), json!("1.00500000000000000000")], 1)]
        );
    }

    // At this magnitude PostgreSQL selects scale four. Eight rows leave an
    // exact half at the fifth fractional digit, which rounds away from zero.
    let maximum_cents = 999_999_999_999_999_999i64;
    for sign in [1, -1] {
        let mut rounding = vec![change(None, Some(Row::C(1, "N".into())))];
        rounding.extend((0..8).map(|id| {
            let cents = if id == 0 {
                maximum_cents - 7
            } else {
                maximum_cents
            };
            change(None, Some(Row::O(100 + id, 1, cents * sign)))
        }));
        for plan in [Plan::Scan, Plan::Indexed] {
            let mut view = View::application(plan, avg);
            let mut images = BTreeMap::new();
            view.apply(&rounding)?;
            apply_raw(&mut images, &rounding);
            check_cut(&view, avg, &images)?;
            let expected = if sign > 0 {
                "9999999999999999.9813"
            } else {
                "-9999999999999999.9813"
            };
            assert_eq!(
                view.application_rows(),
                vec![(vec![json!("N"), json!(expected)], 1)]
            );
        }
    }
    Ok(())
}

#[test]
fn ms140_not_in_observes_empty_input_matches_and_null_witnesses() -> Outcome<()> {
    let query = ApplicationQuery::NotIn;
    let history = [
        vec![
            change(None, Some(Row::C(0, "NullKey".into()))),
            change(None, Some(Row::C(1, "Alpha".into()))),
            change(None, Some(Row::C(2, "Beta".into()))),
        ],
        vec![change(None, Some(Row::O(10, 3, 100)))],
        vec![change(None, Some(Row::O(11, 2, 200)))],
        vec![change(Some(Row::O(11, 2, 200)), None)],
        vec![change(None, Some(Row::O(12, 0, 300)))],
        vec![change(Some(Row::O(12, 0, 300)), None)],
        vec![change(Some(Row::O(10, 3, 100)), None)],
    ];
    exercise_history(query, &history)?;

    let mut images = BTreeMap::new();
    apply_raw(&mut images, &history[0]);
    assert_eq!(
        raw_bag(query, &images),
        observed(vec![
            (vec![json!("NullKey")], 1),
            (vec![json!("Alpha")], 1),
            (vec![json!("Beta")], 1),
        ])
    );
    apply_raw(&mut images, &history[1]);
    assert_eq!(
        raw_bag(query, &images),
        observed(vec![(vec![json!("Alpha")], 1), (vec![json!("Beta")], 1)])
    );
    apply_raw(&mut images, &history[2]);
    assert_eq!(
        raw_bag(query, &images),
        observed(vec![(vec![json!("Alpha")], 1)])
    );
    apply_raw(&mut images, &history[3]);
    assert_eq!(
        raw_bag(query, &images),
        observed(vec![(vec![json!("Alpha")], 1), (vec![json!("Beta")], 1)])
    );
    apply_raw(&mut images, &history[4]);
    assert!(raw_bag(query, &images).is_empty());
    apply_raw(&mut images, &history[5]);
    assert_eq!(
        raw_bag(query, &images),
        observed(vec![(vec![json!("Alpha")], 1), (vec![json!("Beta")], 1)])
    );
    apply_raw(&mut images, &history[6]);
    assert_eq!(
        raw_bag(query, &images),
        observed(vec![
            (vec![json!("NullKey")], 1),
            (vec![json!("Alpha")], 1),
            (vec![json!("Beta")], 1),
        ])
    );
    Ok(())
}

#[test]
fn restored_regional_totals_reject_oversized_maps_and_keys() {
    let totals = (0..=MAX_CURRENT_ROWS)
        .map(|id| (format!("R{id}"), json!([i128::try_from(id).unwrap(), 1])))
        .collect::<serde_json::Map<_, _>>();
    let oversized = json!({"query": 8, "rows": [], "totals": totals});
    assert!(serde_json::from_value::<Application>(oversized).is_err());

    let long_key = "R".repeat(33);
    let oversized_key = json!({
        "query": 8,
        "rows": [],
        "totals": {long_key: [100, 1]}
    });
    assert!(serde_json::from_value::<Application>(oversized_key).is_err());
}

#[test]
fn ms140_ids_remain_outside_the_ms130_decoder() {
    assert_eq!(ApplicationQuery::from_id(8), None);
    assert_eq!(ApplicationQuery::from_id(9), None);
    assert_eq!(ApplicationQuery::from_id(10), None);
    assert_eq!(
        ApplicationQuery::from_ms140_id(8),
        Some(ApplicationQuery::RegionalSales)
    );
    assert_eq!(
        ApplicationQuery::from_ms140_id(9),
        Some(ApplicationQuery::RegionalAvg)
    );
    assert_eq!(
        ApplicationQuery::from_ms140_id(10),
        Some(ApplicationQuery::NotIn)
    );
}

#[test]
fn fixed_update_separates_bucket_visits_from_whole_image_copies() -> Outcome<()> {
    for query in queries() {
        for plan in [Plan::Scan, Plan::Indexed] {
            for (matches, unrelated) in [(1, 0), (1, 8), (1, 30), (31, 0)] {
                let mut view = View::application(plan, query);
                let mut seed = vec![change(None, Some(Row::C(1, "West".into())))];
                for id in 1..=matches + unrelated {
                    let key = if id <= matches { 1 } else { id };
                    seed.push(change(None, Some(Row::O(id, key, 200))));
                }
                view.apply(&seed)?;
                view.apply(&[change(Some(Row::O(1, 1, 200)), Some(Row::O(1, 1, 100)))])?;
                let rows = usize::try_from(matches + unrelated + 1)?;
                let expected = match (plan, query) {
                    (Plan::Scan, ApplicationQuery::NotIn) => 6 * rows,
                    (Plan::Scan, _) => 2 * rows,
                    (Plan::Indexed, ApplicationQuery::Scalar) => 0,
                    (Plan::Indexed, ApplicationQuery::NotIn) => 0,
                    (Plan::Indexed, _) => 2 * usize::try_from(matches)?,
                };
                assert_eq!(view.access.copied_images, 0);
                // Affected-key staging clones only the touched row (new + undo + apply;
                // NotIn adds one pre-check apply and rollback), never unrelated images.
                let expected_clones = if query == ApplicationQuery::NotIn {
                    5
                } else {
                    3
                };
                assert_eq!(view.access.staged_row_clones, expected_clones);
                assert_eq!(view.access.visits, expected);
                if query == ApplicationQuery::NotIn {
                    let probes = match plan {
                        Plan::Scan => 4,
                        Plan::Indexed => 8,
                    };
                    assert_eq!(view.access.probes, probes);
                    assert!(view.access.visits <= 8 * 32);
                    assert!(view.access.probes <= 8);
                }
                assert_eq!(view.access.affected_keys, 1);
                eprintln!(
                    "access {}",
                    json!({"query":query.id(),"plan":plan,"matches":matches,"unrelated":unrelated,"cost":view.access})
                );
            }
        }
    }
    Ok(())
}

#[test]
fn failed_apply_validation_leaves_view_unchanged_without_cloning() -> Outcome<()> {
    for plan in [Plan::Scan, Plan::Indexed] {
        let mut view = View::application(plan, ApplicationQuery::RegionalSales);
        view.apply(&[
            change(None, Some(Row::C(1, "West".into()))),
            change(None, Some(Row::C(2, "East".into()))),
            change(None, Some(Row::O(1, 1, 100))),
        ])?;
        let before = view.clone();
        // Validation-loop failures: invalid old image and duplicate insert.
        // Post-apply rollback paths are exercised directly in view.rs unit tests.
        let err = view.apply(&[
            change(Some(Row::O(1, 1, 100)), Some(Row::O(1, 1, 200))),
            change(
                Some(Row::C(2, "Wrong".into())),
                Some(Row::C(2, "North".into())),
            ),
        ]);
        assert!(err.is_err());
        assert_eq!(view, before);
        let dup = view.apply(&[
            change(
                Some(Row::C(1, "West".into())),
                Some(Row::C(1, "South".into())),
            ),
            change(None, Some(Row::O(1, 1, 100))),
        ]);
        assert!(dup.is_err());
        assert_eq!(view, before);
    }
    Ok(())
}

#[test]
fn deleting_thirty_equal_extrema_exposes_only_the_final_successor() -> Outcome<()> {
    let hot = |id| Row::O(id, 1, -100);
    let mut seed = vec![
        change(None, Some(Row::C(1, "N".into()))),
        change(None, Some(Row::O(31, 1, 200))),
    ];
    seed.extend((1..=30).map(|id| change(None, Some(hot(id)))));
    let remove = (1..=29).map(|id| change(Some(hot(id)), None)).collect();
    let last = vec![change(Some(hot(30)), None)];
    let history = [seed, remove, last];
    for query in queries() {
        exercise_history(query, &history)?;
    }
    Ok(())
}

#[test]
fn signed_extrema_and_negative_successor() -> Outcome<()> {
    let edge = 999_999_999_999_999_999;
    let mut rows = vec![change(None, Some(Row::C(1, "North".into())))];
    for (id, amount) in [(1, -edge), (2, -edge), (3, -1), (4, 0), (5, edge)] {
        rows.push(change(None, Some(Row::O(id, 1, amount))));
    }
    let mut history = vec![rows];
    for (id, amount) in [(1, -edge), (2, -edge), (5, edge), (3, -1)] {
        history.push(vec![change(Some(Row::O(id, 1, amount)), None)]);
    }
    for query in queries() {
        exercise_history(query, &history)?;
    }
    Ok(())
}
