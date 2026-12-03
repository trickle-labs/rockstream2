//! Generated complete epochs for different-key self-joins.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};

type Key = (Option<u8>, Option<u8>);
type Snapshot = Vec<(Option<u8>, Option<u8>, u8)>;
type History = Vec<(Snapshot, bool)>;
type Bag = BTreeMap<Key, i64>;
type Output = BTreeMap<(Key, Key), i64>;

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
fn plan() -> Plan {
    let source = Plan::source(RelationId(1), schema());
    let alias = Plan::project(
        source.clone(),
        (1..=2)
            .map(|id| Projection {
                id: FieldId(id + 2),
                name: format!("a{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    Plan::inner_join(source, alias, vec![(FieldId(1), FieldId(4))]).unwrap()
}
fn row(key: Key) -> Row {
    Row::new(
        &schema(),
        [key.0, key.1]
            .into_iter()
            .map(|n| n.map_or(Value::Null, |n| Value::BigInt(i64::from(n))))
            .collect(),
    )
    .unwrap()
}
fn raw(row: &Row) -> (Key, Key) {
    let [a, b, c, d] = row.values() else {
        panic!("unexpected joined row")
    };
    let value = |v: &Value| match v {
        Value::Null => None,
        Value::BigInt(n) => Some(u8::try_from(*n).unwrap()),
        _ => panic!("unexpected value"),
    };
    ((value(a), value(b)), (value(c), value(d)))
}
fn snapshot(rows: &Snapshot) -> Bag {
    let mut result = Bag::new();
    for &(a, b, n) in rows {
        *result.entry((a, b)).or_default() += i64::from(n);
    }
    result
}
// Derive changes from snapshots after shrinking so retractions remain valid.
fn changes(old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut delta = new.clone();
    for (&key, &n) in old {
        *delta.entry(key).or_default() -= n;
    }
    delta
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(key, n)| (row(key), n))
        .collect()
}
fn expected(source: &Bag) -> Output {
    let mut result = Output::new();
    for (&left, &a) in source {
        for (&right, &b) in source {
            if left.0.is_some() && left.0 == right.1 {
                result.insert((left, right), a * b);
            }
        }
    }
    result
}
fn strategy() -> impl Strategy<Value = History> {
    let item = (
        proptest::option::of(0u8..3),
        proptest::option::of(0u8..3),
        1u8..4,
    );
    proptest::collection::vec((proptest::collection::vec(item, 0..7), any::<bool>()), 0..7)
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
fn run(history: &History, drop_first: bool) -> Result<(), TestCaseError> {
    let plan = plan();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 256,
            output_rows: 256,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut source = Bag::new();
    let mut observed = Output::new();
    for (cut, (rows, invalid)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let delta = changes(&source, &next);
        let epoch = Epoch(cut as u64);
        if *invalid {
            let mut rejected = delta.clone();
            rejected.push((row((Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply_self(epoch, &rejected),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(&observed, &expected(&source));
        }
        for (index, (r, n)) in engine.apply_self(epoch, &delta).unwrap().iter().enumerate() {
            if !(drop_first && index == 0) {
                *observed.entry(raw(r)).or_default() += n;
            }
        }
        observed.retain(|_, n| *n != 0);
        source = next;
        let expected = expected(&source);
        let sources = Sources::from([(
            RelationId(1),
            source.iter().map(|(&key, &n)| (row(key), n)).collect(),
        )]);
        let reference: Output = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 10_000,
                bytes: 4_000_000,
                work: 100_000_000,
            },
        )
        .unwrap()
        .into_iter()
        .map(|(r, n)| (raw(&r), n))
        .collect();
        prop_assert_eq!(&reference, &expected);
        prop_assert_eq!(&observed, &expected);
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}
#[test]
fn generated_different_key_self_join_histories() {
    let coverage = Cell::new((false, false, false, false));
    TestRunner::new(config(0x1450_0031))
        .run(&strategy(), |history| {
            let (mut asymmetric_null, mut duplicates, mut retract, mut invalid) = coverage.get();
            let mut old = Bag::new();
            for (rows, reject) in &history {
                let next = snapshot(rows);
                asymmetric_null |= rows.iter().any(|(a, b, _)| a.is_some() != b.is_some());
                duplicates |= next.values().any(|n| *n > 1);
                retract |= old.iter().any(|(key, n)| next.get(key).unwrap_or(&0) < n);
                invalid |= *reject;
                old = next;
            }
            coverage.set((asymmetric_null, duplicates, retract, invalid));
            run(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true));
}
#[test]
fn dropped_delta_control_shrinks_to_replayable_history() {
    let result =
        TestRunner::new(config(0x1450_0032)).run(&strategy(), |history| run(&history, true));
    match result {
        Err(TestError::Fail(_, history)) => {
            eprintln!("seed=0x14500032 rng=ChaCha minimized={history:?}");
            assert_eq!(
                history,
                vec![(vec![(None, Some(0), 1), (Some(0), None, 1)], false)]
            );
            assert!(run(&history, false).is_ok());
            assert!(run(&history, true).is_err());
        }
        other => panic!("dropped delta not detected: {other:?}"),
    }
}

#[test]
fn minimized_asymmetric_null_counterexample_replays() {
    let history = vec![(vec![(None, Some(0), 1), (Some(0), None, 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}
