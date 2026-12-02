//! Filtered self-join COUNT through shared prepare/commit.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use std::cell::Cell;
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
// Exercise the two #304 filter/positional-rename orders on either alias.
fn composed_plan(
    right_filtered: bool,
    different_keys: bool,
    grouped: bool,
    count_column: bool,
    filter_above: bool,
) -> Plan {
    let src = Plan::source(RelationId(1), schema());
    let predicate = |id| {
        Expr::Greater(
            Box::new(Expr::Column(FieldId(id))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        )
    };
    let rename = |p| {
        Plan::project(
            p,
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
    let filtered = if filter_above {
        Plan::filter(rename(src.clone()), predicate(4)).unwrap()
    } else {
        rename(Plan::filter(src.clone(), predicate(2)).unwrap())
    };
    let (left, right, lk, rk, rv) = if right_filtered {
        (src, filtered, 1, if different_keys { 4 } else { 3 }, 4)
    } else {
        (filtered, src, 3, if different_keys { 2 } else { 1 }, 2)
    };
    let join = Plan::inner_join(left, right, vec![(FieldId(lk), FieldId(rk))]).unwrap();
    Plan::count(
        join,
        if grouped { vec![FieldId(lk)] } else { vec![] },
        count_column.then(|| Expr::Column(FieldId(rv))),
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

type Snapshot = Vec<(Raw, u8)>;
type History = Vec<Snapshot>;

fn snapshot(rows: &Snapshot) -> BTreeMap<Raw, i64> {
    let mut bag = BTreeMap::new();
    for (raw, weight) in rows {
        *bag.entry(*raw).or_default() += i64::from(*weight);
    }
    bag
}

fn run(
    history: &History,
    right: bool,
    different: bool,
    grouped: bool,
    column: bool,
    coverage: &Cell<[bool; 8]>,
) -> Result<(), TestCaseError> {
    let p = plan(right, different, grouped, column);
    run_plan(&p, history, right, different, grouped, column, coverage)
}

fn run_plan(
    p: &Plan,
    history: &History,
    right: bool,
    different: bool,
    grouped: bool,
    column: bool,
    coverage: &Cell<[bool; 8]>,
) -> Result<(), TestCaseError> {
    let mut engine = JoinCountEngine::new(p, limits()).unwrap();
    let mut input = BTreeMap::<Raw, i64>::new();
    let mut output: BTreeMap<Row, i64> = engine.output().iter().cloned().collect();
    prop_assert_eq!(
        &output,
        &expected(p, &input, right, different, grouped, column)
    );
    for (i, rows) in history.iter().enumerate() {
        let next = snapshot(rows);
        let mut diff = next.clone();
        for (raw, weight) in &input {
            *diff.entry(*raw).or_default() -= weight;
        }
        let delta: Vec<_> = diff
            .into_iter()
            .filter(|(_, w)| *w != 0)
            .map(|(r, w)| (row(r), w))
            .collect();
        let mut seen = coverage.get();
        seen[0] |= rows.iter().any(|(r, _)| r.0.is_none());
        seen[1] |= rows.iter().any(|(r, _)| r.1.is_none());
        seen[2] |= rows.iter().any(|(r, _)| r.1.is_some_and(|v| v <= 0));
        seen[3] |= rows.iter().any(|(_, n)| *n > 1);
        seen[4] |= input.iter().any(|(r, n)| next.get(r).unwrap_or(&0) < n);
        seen[5] |= delta.len() > 1;
        seen[6] |= grouped && !expected(p, &next, right, different, grouped, column).is_empty();
        seen[7] |= rows.is_empty();
        coverage.set(seen);
        let epoch = Epoch(i as u64);
        let previous_delta = engine.output().to_vec();
        let mut bad = delta.clone();
        bad.push((row((Some(99), Some(1))), -1));
        prop_assert_eq!(
            engine.apply_self(epoch, &bad),
            Err(Error::InvalidMultiplicity)
        );
        prop_assert_eq!(engine.epoch(), epoch);
        prop_assert_eq!(engine.output(), previous_delta);
        for (r, weight) in engine.apply_self(epoch, &delta).unwrap() {
            *output.entry(r.clone()).or_default() += weight;
        }
        output.retain(|_, w| *w != 0);
        input = next;
        let wanted = expected(p, &input, right, different, grouped, column);
        prop_assert_eq!(&output, &wanted);

        let sources = Sources::from([(
            RelationId(1),
            input.iter().map(|(r, w)| (row(*r), *w)).collect(),
        )]);
        prop_assert_eq!(
            evaluate(
                p,
                &sources,
                ReferenceLimits {
                    rows: 10_000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            wanted
        );
    }
    Ok(())
}

#[test]
fn generated_filtered_self_count_histories_match_every_cut() {
    let raw = (
        proptest::option::of(0i64..3),
        proptest::option::of(-1i64..4),
    );
    let strategy = proptest::collection::vec(proptest::collection::vec((raw, 1u8..4), 0..6), 0..7);
    let coverage = Cell::new([false; 8]);
    let config = Config {
        cases: 96,
        rng_seed: RngSeed::Fixed(0x1450_0302),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 2048,
        ..Config::default()
    };
    TestRunner::new(config)
        .run(&strategy, |history| {
            for right in [false, true] {
                for different in [false, true] {
                    for grouped in [false, true] {
                        for column in [false, true] {
                            run(&history, right, different, grouped, column, &coverage)?;
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(coverage.get(), [true; 8]);
}

#[test]
fn generated_filter_rename_self_count_histories_match_every_cut() {
    let raw = (
        proptest::option::of(0i64..3),
        proptest::option::of(-1i64..4),
    );
    let strategy = proptest::collection::vec(proptest::collection::vec((raw, 1u8..4), 0..6), 0..7);
    let coverage = Cell::new([false; 8]);
    let config = Config {
        cases: 96,
        rng_seed: RngSeed::Fixed(0x3040_0515),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 2048,
        ..Config::default()
    };
    TestRunner::new(config)
        .run(&strategy, |history| {
            for right in [false, true] {
                for different in [false, true] {
                    for grouped in [false, true] {
                        for column in [false, true] {
                            for filter_above in [false, true] {
                                let p =
                                    composed_plan(right, different, grouped, column, filter_above);
                                run_plan(
                                    &p, &history, right, different, grouped, column, &coverage,
                                )?;
                            }
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(coverage.get(), [true; 8]);
}

#[test]
fn composed_filter_role_replays() {
    // The filter-discovery mutant shrank to a single excluded NULL row.
    let minimized = vec![vec![((Some(0), None), 1)]];
    let p = composed_plan(false, false, false, false, false);
    run_plan(
        &p,
        &minimized,
        false,
        false,
        false,
        false,
        &Cell::new([false; 8]),
    )
    .unwrap();
    let history = vec![vec![((Some(2), None), 1), ((Some(2), Some(1)), 1)]];
    for right in [false, true] {
        let column = !right;
        let p = composed_plan(right, false, false, column, false);
        run_plan(
            &p,
            &history,
            right,
            false,
            false,
            column,
            &Cell::new([false; 8]),
        )
        .unwrap();
    }
}

#[test]
fn minimized_null_count_mutant_replays() {
    // A mutant that counts NULL as non-NULL shrank to this single cut.
    let history = vec![vec![((Some(2), None), 1), ((Some(2), Some(1)), 1)]];
    run(&history, false, false, false, true, &Cell::new([false; 8])).unwrap();
}

#[test]
fn late_count_overflow_after_prior_cut_rolls_back_and_retries() {
    for right in [false, true] {
        for different in [false, true] {
            let p = plan(right, different, false, false);
            let rock_algebra::Node::Count { input, .. } = p.node() else {
                panic!()
            };
            let mut join = JoinEngine::new(input, limits()).unwrap();
            let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
            let prefix = (Some(98), Some(1));
            let initial = vec![(row(prefix), 1)];
            join.apply_self(Epoch(0), &initial).unwrap();
            engine.apply_self(Epoch(0), &initial).unwrap();
            let prior = engine.output().to_vec();
            let (a, b, wa, wb) = if different {
                ((Some(1), Some(2)), (Some(2), Some(1)), i64::MAX, 1)
            } else {
                (
                    (Some(1), Some(1)),
                    (Some(2), Some(1)),
                    3_037_000_499,
                    3_037_000_499,
                )
            };
            let huge = vec![(row(a), wa), (row(b), wb)];
            assert!(!join.apply_self(Epoch(1), &huge).unwrap().is_empty());
            assert_eq!(engine.apply_self(Epoch(1), &huge), Err(Error::Overflow));
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(engine.output(), prior);
            let mut actual = expected(
                &p,
                &BTreeMap::from([(prefix, 1)]),
                right,
                different,
                false,
                false,
            );
            for (r, w) in engine
                .apply_self(Epoch(1), &vec![(row(a), 1), (row(b), 1)])
                .unwrap()
            {
                *actual.entry(r.clone()).or_default() += w;
            }
            actual.retain(|_, w| *w != 0);
            let state = BTreeMap::from([(prefix, 1), (a, 1), (b, 1)]);
            assert_eq!(actual, expected(&p, &state, right, different, false, false));
        }
    }
}
