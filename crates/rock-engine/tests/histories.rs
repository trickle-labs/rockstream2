//! P1.5: single-source complete epochs through the current projection/filter engine.
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};

type Raw = (u8, Option<i8>);
type Snapshot = Vec<(u8, Option<i8>, u8)>;
type Source = BTreeMap<Raw, i64>;
type Output = BTreeMap<i64, i64>;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}

fn plan() -> Plan {
    let input = Plan::source(RelationId(1), schema());
    let literal = || Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    };
    let input = Plan::filter(
        input,
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal())),
    )
    .unwrap();
    Plan::project(
        input,
        vec![Projection {
            id: FieldId(3),
            name: "y".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(literal())),
        }],
    )
    .unwrap()
}

fn row((id, x): Raw) -> Row {
    Row::new(
        &schema(),
        vec![
            Value::BigInt(i64::from(id)),
            x.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
        ],
    )
    .unwrap()
}

fn snapshot(rows: &Snapshot) -> Source {
    let mut source = Source::new();
    for &(id, x, count) in rows {
        *source.entry((id, x)).or_default() += i64::from(count);
    }
    source
}

// Build each complete transaction from raw snapshots, so deleting/shrinking any
// prior epoch cannot turn a valid retraction into an invalid one.
fn transaction(old: &Source, new: &Source) -> Vec<(Row, i64)> {
    let mut weights = new.clone();
    for (&key, &count) in old {
        *weights.entry(key).or_default() -= count;
    }
    weights
        .into_iter()
        .filter(|(_, count)| *count != 0)
        .map(|(key, count)| (row(key), count))
        .collect()
}

fn expected(source: &Source) -> Output {
    let mut result = Output::new();
    for (&(_, x), &count) in source {
        if let Some(x) = x.filter(|x| *x > 1) {
            *result.entry(i64::from(x) + 1).or_default() += count;
        }
    }
    result
}

fn add_output(output: &mut Output, delta: &[(Row, i64)], drop_first: bool) {
    for (index, (row, weight)) in delta.iter().enumerate() {
        if drop_first && index == 0 {
            continue;
        }
        let [Value::BigInt(value)] = row.values() else {
            panic!("unexpected output {row:?}")
        };
        *output.entry(*value).or_default() += weight;
    }
    output.retain(|_, count| *count != 0);
}

fn history_strategy() -> impl Strategy<Value = Vec<(Snapshot, bool)>> {
    let item = (0u8..3, proptest::option::of(-3i8..5), 1u8..4);
    proptest::collection::vec((proptest::collection::vec(item, 0..8), any::<bool>()), 0..8)
}

fn config(seed: u64) -> Config {
    Config {
        cases: 96,
        rng_seed: RngSeed::Fixed(seed),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 512,
        ..Config::default()
    }
}

fn run_history(history: &[(Snapshot, bool)], drop_first: bool) -> Result<(), TestCaseError> {
    let plan = plan();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 1_000_000,
            work: 10_000_000,
        },
    )
    .unwrap();
    let mut source = Source::new();
    let mut output = Output::new();
    prop_assert_eq!(&output, &expected(&source));
    for (cut, (rows, invalid)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let changes = transaction(&source, &next);
        let epoch = Epoch(cut as u64);
        if *invalid {
            let mut rejected = changes.clone();
            rejected.push((row((100, Some(2))), -1));
            prop_assert_eq!(
                engine.apply(epoch, RelationId(1), &rejected),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(&output, &expected(&source));
        }
        let delta = engine.apply(epoch, RelationId(1), &changes).unwrap();
        add_output(&mut output, delta, drop_first);
        source = next;
        let expected = expected(&source);
        let sources = Sources::from([(
            RelationId(1),
            source
                .iter()
                .map(|(&key, &count)| (row(key), count))
                .collect(),
        )]);
        let reference = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                work: 1_000_000,
                rows: 10_000,
                bytes: 1_000_000,
            },
        )
        .unwrap()
        .into_iter()
        .map(|(row, count)| {
            let [Value::BigInt(value)] = row.values() else {
                panic!("unexpected reference row")
            };
            (*value, count)
        })
        .collect::<Output>();
        prop_assert_eq!(&reference, &expected);
        prop_assert_eq!(&output, &expected);
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}

#[test]
fn generated_histories_match_every_cut_and_retry_invalid_epochs() {
    let coverage = Cell::new((false, false, false, false, false));
    TestRunner::new(config(0x1450_0003))
        .run(&history_strategy(), |history| {
            let (mut empty, mut null, mut duplicate, mut retract, mut invalid) = coverage.get();
            let mut previous = Source::new();
            for (rows, reject) in &history {
                let next = snapshot(rows);
                empty |= rows.is_empty();
                null |= rows.iter().any(|(_, value, _)| value.is_none());
                duplicate |= rows.iter().any(|(_, _, count)| *count > 1)
                    || rows.iter().enumerate().any(|(i, row)| {
                        rows[..i]
                            .iter()
                            .any(|other| (row.0, row.1) == (other.0, other.1))
                    });
                retract |= previous
                    .iter()
                    .any(|(key, count)| next.get(key).unwrap_or(&0) < count);
                invalid |= *reject;
                previous = next;
            }
            coverage.set((empty, null, duplicate, retract, invalid));
            run_history(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true));
}

fn donor_cancellation(id: u8, x: i8, w: i64) -> Result<(), TestCaseError> {
    let plan = Plan::source(RelationId(1), schema());
    let limits = Limits {
        input_rows: 4,
        state_rows: 4,
        output_rows: 4,
        bytes: 1_000_000,
        work: 10_000_000,
    };
    let row = row((id, Some(x)));
    let mut engine = Engine::new(&plan, limits).unwrap();
    let cancelled = vec![(row.clone(), w), (row.clone(), -w)];
    prop_assert!(
        engine
            .apply(Epoch(0), RelationId(1), &cancelled)
            .unwrap()
            .is_empty()
    );
    prop_assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    prop_assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row.clone(), w)])
            .unwrap(),
        &[(row.clone(), w)]
    );
    prop_assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(row.clone(), -w)])
            .unwrap(),
        &[(row.clone(), -w)]
    );
    prop_assert_eq!(
        engine.apply(Epoch(3), RelationId(1), &vec![(row, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    prop_assert_eq!(engine.epoch(), Epoch(3));
    Ok(())
}

#[test]
fn donor_insert_delete_cancels_at_and_across_epochs() {
    TestRunner::new(config(0x1450_0008))
        .run(&(any::<u8>(), any::<i8>(), 1i64..10_000), |(id, x, w)| {
            donor_cancellation(id, x, w)
        })
        .unwrap();
}

#[test]
fn donor_cancellation_minimized_dropped_retraction_replays() {
    donor_cancellation(0, 0, 1).unwrap();
}

#[test]
fn dropped_delta_is_detected_and_shrunk_to_a_valid_history() {
    let first = RefCell::new(None);
    let result = TestRunner::new(config(0x1450_0004)).run(&history_strategy(), |history| {
        let result = run_history(&history, true);
        if result.is_err() && first.borrow().is_none() {
            *first.borrow_mut() = Some(history);
        }
        result
    });
    match result {
        Err(TestError::Fail(_, history)) => {
            assert_eq!(history, vec![(vec![(0, Some(2), 1)], false)]);
            assert!(run_history(&history, false).is_ok());
            assert!(run_history(&history, true).is_err());
            eprintln!(
                "seed=0x14500004 rng=ChaCha first={:?} minimized={history:?}",
                first.into_inner().unwrap()
            );
        }
        other => panic!("dropped output was not detected: {other:?}"),
    }
}

#[test]
fn minimized_dropped_delta_counterexample_replays() {
    let history = vec![(vec![(0, Some(2), 1)], false)];
    assert!(run_history(&history, false).is_ok());
    assert!(run_history(&history, true).is_err());
}

fn run_overflow_history(history: &[(Snapshot, bool)]) -> Result<(), TestCaseError> {
    let plan = plan();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 32,
            output_rows: 32,
            bytes: 1_000_000,
            work: 10_000_000,
        },
    )
    .unwrap();
    let mut source = Source::new();
    let mut output = Output::new();
    for (cut, (rows, _)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let changes = transaction(&source, &next);
        let delta = engine
            .apply(Epoch(cut as u64), RelationId(1), &changes)
            .unwrap();
        add_output(&mut output, delta, false);
        source = next;
        prop_assert_eq!(&output, &expected(&source));
    }
    let cut = Epoch(history.len() as u64);
    let good = row((100, Some(2)));
    let overflow = Row::new(&schema(), vec![Value::BigInt(101), Value::BigInt(i64::MAX)]).unwrap();
    prop_assert_eq!(
        engine.apply(
            cut,
            RelationId(1),
            &vec![(good.clone(), 1), (overflow.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    prop_assert_eq!(engine.epoch(), cut);
    prop_assert_eq!(
        engine.apply(cut, RelationId(1), &vec![(overflow, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = engine
        .apply(cut, RelationId(1), &vec![(good.clone(), 1)])
        .unwrap();
    add_output(&mut output, delta, false);
    *source.entry((100, Some(2))).or_default() += 1;
    prop_assert_eq!(&output, &expected(&source));
    let delta = engine
        .apply(Epoch(cut.0 + 1), RelationId(1), &vec![(good, -1)])
        .unwrap();
    add_output(&mut output, delta, false);
    source.remove(&(100, Some(2)));
    prop_assert_eq!(&output, &expected(&source));
    Ok(())
}

#[test]
fn generated_histories_reject_expression_overflow_and_retry_the_same_cut() {
    TestRunner::new(config(0x1450_0005))
        .run(&history_strategy(), |history| {
            run_overflow_history(&history)
        })
        .unwrap();
    // The production saturation mutant shrinks to this empty prior history.
    assert!(run_overflow_history(&[]).is_ok());
}
