//! Filtered self-join COUNT through shared prepare/commit.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use std::collections::BTreeMap;

type Raw = (Option<i64>, Option<i64>);
fn schema() -> Schema {
    Schema::new(
        (1..=2)
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(raw: Raw) -> Row {
    Row::new(
        &schema(),
        vec![
            raw.0.map_or(Value::Null, Value::BigInt),
            raw.1.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(right_filtered: bool, different_keys: bool, grouped: bool, count_column: bool) -> Plan {
    let src = Plan::source(RelationId(1), schema());
    let filter = Plan::filter(
        src.clone(),
        Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let renamed = Plan::project(
        src,
        vec![
            Projection {
                id: FieldId(3),
                name: "key".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(4),
                name: "value".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let (left, right, left_key, right_key, right_value) = if right_filtered {
        (renamed, filter, 3, if different_keys { 2 } else { 1 }, 2)
    } else {
        (filter, renamed, 1, if different_keys { 4 } else { 3 }, 4)
    };
    let join =
        Plan::inner_join(left, right, vec![(FieldId(left_key), FieldId(right_key))]).unwrap();
    Plan::count(
        join,
        if grouped {
            vec![FieldId(left_key)]
        } else {
            vec![]
        },
        count_column.then(|| Expr::Column(FieldId(right_value))),
        FieldId(5),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 64,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn out(p: &Plan, group: Option<i64>, n: i64) -> Row {
    let mut values = vec![];
    if let Some(group) = group {
        values.push(Value::BigInt(group));
    }
    values.push(Value::BigInt(n));
    Row::new(p.schema(), values).unwrap()
}
fn expected(
    p: &Plan,
    input: &BTreeMap<Raw, i64>,
    right_filtered: bool,
    different_keys: bool,
    grouped: bool,
    count_column: bool,
) -> BTreeMap<Row, i64> {
    let mut counts = BTreeMap::<i64, i64>::new();
    for (&left, &lw) in input {
        for (&right, &rw) in input {
            let filter_value = if right_filtered { right.1 } else { left.1 };
            let right_key = if different_keys { right.1 } else { right.0 };
            if !filter_value.is_some_and(|v| v > 0) || left.0.is_none() || left.0 != right_key {
                continue;
            }
            let group = left.0.unwrap();
            let count = counts.entry(group).or_default();
            if !count_column || right.1.is_some() {
                *count += lw * rw;
            }
        }
    }
    if grouped {
        counts
            .into_iter()
            .map(|(group, n)| (out(p, Some(group), n), 1))
            .collect()
    } else {
        BTreeMap::from([(out(p, None, counts.values().sum()), 1)])
    }
}
#[test]
fn both_roles_keys_and_counts_match_raw_and_reference_cuts() {
    let a = (Some(1), Some(2));
    let b = (Some(2), Some(1));
    let excluded = (Some(1), Some(-1));
    let null_value = (Some(2), None);
    let null_key = (None, Some(3));
    let cuts = [
        vec![
            (a, 2),
            (b, 1),
            (excluded, 1),
            (null_value, 1),
            (null_key, 1),
        ],
        vec![(a, -1), (excluded, -1), (b, 1)],
        vec![(a, -1), (b, -2), (null_value, -1), (null_key, -1)],
    ];
    for right_filtered in [false, true] {
        for different_keys in [false, true] {
            for grouped in [false, true] {
                for count_column in [false, true] {
                    let p = plan(right_filtered, different_keys, grouped, count_column);
                    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
                    let mut output: BTreeMap<Row, i64> = e.output().iter().cloned().collect();
                    let mut input = BTreeMap::<Raw, i64>::new();
                    assert_eq!(
                        output,
                        expected(
                            &p,
                            &input,
                            right_filtered,
                            different_keys,
                            grouped,
                            count_column
                        )
                    );
                    for (epoch, batch) in cuts.iter().enumerate() {
                        let changes: Vec<_> =
                            batch.iter().map(|(raw, w)| (row(*raw), *w)).collect();
                        for (r, w) in e.apply_self(Epoch(epoch as u64), &changes).unwrap() {
                            *output.entry(r.clone()).or_default() += w;
                        }
                        output.retain(|_, w| *w != 0);
                        for (raw, w) in batch {
                            *input.entry(*raw).or_default() += w;
                        }
                        input.retain(|_, w| *w != 0);
                        let raw_expected = expected(
                            &p,
                            &input,
                            right_filtered,
                            different_keys,
                            grouped,
                            count_column,
                        );
                        assert_eq!(
                            output, raw_expected,
                            "role={right_filtered}, different={different_keys}, grouped={grouped}, column={count_column}, epoch={epoch}"
                        );
                        let sources = Sources::from([(
                            RelationId(1),
                            input.iter().map(|(r, w)| (row(*r), *w)).collect(),
                        )]);
                        assert_eq!(
                            evaluate(
                                &p,
                                &sources,
                                ReferenceLimits {
                                    rows: 10_000,
                                    bytes: 10_000_000,
                                    work: 100_000_000
                                }
                            )
                            .unwrap(),
                            raw_expected
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn aggregate_overflow_after_successful_join_rolls_back_and_retries() {
    for right_filtered in [false, true] {
        for different_keys in [false, true] {
            let p = plan(right_filtered, different_keys, false, false);
            let (a, b, weight_a, weight_b) = if different_keys {
                ((Some(1), Some(2)), (Some(2), Some(1)), i64::MAX, 1)
            } else {
                (
                    (Some(1), Some(1)),
                    (Some(2), Some(1)),
                    3_037_000_499,
                    3_037_000_499,
                )
            };
            let huge = vec![(row(a), weight_a), (row(b), weight_b)];
            let rock_algebra::Node::Count { input, .. } = p.node() else {
                panic!()
            };
            let mut join = JoinEngine::new(input, limits()).unwrap();
            assert_eq!(join.apply_self(Epoch(0), &huge).unwrap().len(), 2);
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            let zero = out(&p, None, 0);
            assert_eq!(e.output(), &[(zero.clone(), 1)]);
            assert_eq!(e.apply_self(Epoch(0), &huge), Err(Error::Overflow));
            assert_eq!(e.epoch(), Epoch(0));
            assert_eq!(e.output(), &[(zero.clone(), 1)]);
            assert_eq!(
                e.apply_self(Epoch(0), &vec![(row(a), 1), (row(b), 1)])
                    .unwrap(),
                &[(zero, -1), (out(&p, None, 2), 1)]
            );
            assert_eq!(
                e.apply_self(Epoch(1), &vec![(row(a), -2)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            e.apply_self(Epoch(1), &vec![(row(a), -1), (row(b), -1)])
                .unwrap();
        }
    }
}

#[test]
fn combined_state_admission_rejects_after_join_and_keeps_excluded_rows() {
    for right_filtered in [false, true] {
        for different_keys in [false, true] {
            let p = plan(right_filtered, different_keys, true, false);
            let mut bound = limits();
            bound.state_rows = if different_keys { 2 } else { 1 };
            let good = row((Some(1), Some(1)));
            let excluded = row((Some(2), Some(-1)));
            let rock_algebra::Node::Count { input, .. } = p.node() else {
                panic!()
            };
            let mut join = JoinEngine::new(input, bound).unwrap();
            assert_eq!(
                join.apply_self(Epoch(0), &vec![(good.clone(), 1)])
                    .unwrap()
                    .len(),
                1
            );
            let mut e = JoinCountEngine::new(&p, bound).unwrap();
            assert_eq!(
                e.apply_self(Epoch(0), &vec![(good.clone(), 1)]),
                Err(Error::StateLimit)
            );
            assert_eq!(e.epoch(), Epoch(0));
            assert!(e.output().is_empty());
            assert!(
                e.apply_self(Epoch(0), &vec![(excluded.clone(), 1)])
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                e.apply_self(Epoch(1), &vec![(good, -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert!(
                e.apply_self(Epoch(1), &vec![(excluded, -1)])
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn projected_group_collisions_remain_correct_for_filtered_self_count() {
    for right_filtered in [false, true] {
        for different_keys in [false, true] {
            let base = plan(right_filtered, different_keys, true, false);
            let p = Plan::project(
                base,
                vec![Projection {
                    id: FieldId(6),
                    name: "n".into(),
                    expr: Expr::Column(FieldId(5)),
                }],
            )
            .unwrap();
            let (a, b) = if different_keys {
                ((Some(1), Some(2)), (Some(2), Some(1)))
            } else {
                ((Some(1), Some(1)), (Some(2), Some(1)))
            };
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            assert!(e.output().is_empty());
            let one = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
            assert_eq!(
                e.apply_self(Epoch(0), &vec![(row(a), 1), (row(b), 1)])
                    .unwrap(),
                &[(one.clone(), 2)]
            );
            let sources = Sources::from([(RelationId(1), vec![(row(a), 1), (row(b), 1)])]);
            assert_eq!(
                evaluate(
                    &p,
                    &sources,
                    ReferenceLimits {
                        rows: 10_000,
                        bytes: 10_000_000,
                        work: 100_000_000
                    }
                )
                .unwrap(),
                BTreeMap::from([(one, 2)])
            );
        }
    }
}

#[test]
fn filtered_self_count_accepts_two_input_filters_in_both_orders() {
    let source = Plan::source(RelationId(1), schema());
    let rename = |input| {
        Plan::project(
            input,
            vec![
                Projection {
                    id: FieldId(3),
                    name: "key".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(4),
                    name: "value".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let predicate = |id| {
        Expr::Greater(
            Box::new(Expr::Column(FieldId(id))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        )
    };
    let inputs = [
        Plan::filter(
            Plan::filter(rename(source.clone()), predicate(4)).unwrap(),
            predicate(4),
        )
        .unwrap(),
        rename(
            Plan::filter(
                Plan::filter(source.clone(), predicate(2)).unwrap(),
                predicate(2),
            )
            .unwrap(),
        ),
    ];
    for input in inputs {
        let joined =
            Plan::inner_join(source.clone(), input, vec![(FieldId(1), FieldId(3))]).unwrap();
        let p = Plan::count(joined, vec![], None, FieldId(5), "n".into()).unwrap();
        let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
        let zero = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
        let four = Row::new(p.schema(), vec![Value::BigInt(4)]).unwrap();
        let input = row((Some(1), Some(2)));
        assert_eq!(engine.output(), &[(zero.clone(), 1)]);
        assert_eq!(
            engine.apply_self(Epoch(0), &vec![(input, 2)]).unwrap(),
            &[(zero, -1), (four, 1)]
        );
    }
}
