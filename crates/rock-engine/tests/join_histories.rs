//! P1.5: generated complete two-source cuts, with independent raw bags.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::cell::Cell;
use std::collections::BTreeMap;

type Key = (Option<u8>, u8);
type Snapshot = Vec<(Option<u8>, u8, u8)>;
type Bag = BTreeMap<Key, i64>;
type ResultBag = BTreeMap<(Key, Key), i64>;
type History = Vec<(Snapshot, Snapshot, bool)>;

fn schema(id: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(id + 1),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, (key, value): Key) -> Row {
    Row::new(
        s,
        vec![
            key.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
            Value::BigInt(i64::from(value)),
        ],
    )
    .unwrap()
}
fn raw(row: &Row) -> (Key, Key) {
    let [a, Value::BigInt(b), c, Value::BigInt(d)] = row.values() else {
        panic!("unexpected joined row")
    };
    let key = |v: &Value| match v {
        Value::Null => None,
        Value::BigInt(n) => Some(u8::try_from(*n).unwrap()),
        _ => panic!("unexpected key"),
    };
    (
        (key(a), u8::try_from(*b).unwrap()),
        (key(c), u8::try_from(*d).unwrap()),
    )
}
fn snapshot(rows: &Snapshot) -> Bag {
    let mut result = Bag::new();
    for &(k, v, n) in rows {
        *result.entry((k, v)).or_default() += i64::from(n);
    }
    result
}
// Derive complete changes from each raw snapshot after shrinking.
fn changes(s: &Schema, old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut delta = new.clone();
    for (key, count) in old {
        *delta.entry(*key).or_default() -= count;
    }
    delta
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(k, n)| (row(s, k), n))
        .collect()
}
fn expected(left: &Bag, right: &Bag) -> ResultBag {
    let mut output = ResultBag::new();
    for (&l, &a) in left {
        for (&r, &b) in right {
            if l.0.is_some() && l.0 == r.0 {
                output.insert((l, r), a * b);
            }
        }
    }
    output
}
fn add(into: &mut ResultBag, from: &ResultBag, sign: i64) {
    for (key, count) in from {
        *into.entry(*key).or_default() += sign * count;
    }
    into.retain(|_, n| *n != 0);
}
fn strategy() -> impl Strategy<Value = History> {
    let item = (proptest::option::of(0u8..3), 0u8..3, 1u8..4);
    proptest::collection::vec(
        (
            proptest::collection::vec(item.clone(), 0..6),
            proptest::collection::vec(item, 0..6),
            any::<bool>(),
        ),
        0..7,
    )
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
fn run(history: &History, omit_cross: bool) -> Result<(), TestCaseError> {
    let lschema = schema(1);
    let rschema = schema(3);
    let plan = Plan::inner_join(
        Plan::source(RelationId(1), lschema.clone()),
        Plan::source(RelationId(2), rschema.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 128,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut left = Bag::new();
    let mut right = Bag::new();
    let mut observed = ResultBag::new();
    for (cut, (lrows, rrows, invalid)) in history.iter().enumerate() {
        let nl = snapshot(lrows);
        let nr = snapshot(rrows);
        let dl = changes(&lschema, &left, &nl);
        let dr = changes(&rschema, &right, &nr);
        let epoch = Epoch(cut as u64);
        if *invalid {
            let mut bad = dl.clone();
            bad.push((row(&lschema, (Some(100), 100)), -1));
            prop_assert_eq!(
                engine.apply(epoch, &bad, &dr),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(&observed, &expected(&left, &right));
        }
        let emitted = engine.apply(epoch, &dl, &dr).unwrap();
        if omit_cross {
            // Deliberately apply ΔL⋈R0 + L0⋈ΔR, dropping ΔL⋈ΔR.
            add(&mut observed, &expected(&nl, &right), 1);
            add(&mut observed, &expected(&left, &nr), 1);
            add(&mut observed, &expected(&left, &right), -2);
        } else {
            for (r, n) in emitted {
                *observed.entry(raw(r)).or_default() += n;
            }
            observed.retain(|_, n| *n != 0);
        }
        left = nl;
        right = nr;
        let raw_expected = expected(&left, &right);
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(&k, &n)| (row(&lschema, k), n)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(&k, &n)| (row(&rschema, k), n)).collect(),
            ),
        ]);
        let reference: ResultBag = evaluate(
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
        .map(|(r, n)| (raw(&r), n))
        .collect();
        prop_assert_eq!(&reference, &raw_expected);
        prop_assert_eq!(&observed, &raw_expected);
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}
#[test]
fn generated_two_source_histories_match_every_cut() {
    let coverage = Cell::new((false, false, false, false, false));
    TestRunner::new(config(0x1450_0101))
        .run(&strategy(), |history| {
            let (mut both, mut null, mut duplicates, mut retract, mut invalid) = coverage.get();
            let (mut left, mut right) = (Bag::new(), Bag::new());
            for (l, r, rejected) in &history {
                let (nl, nr) = (snapshot(l), snapshot(r));
                both |= left != nl && right != nr;
                null |= l.iter().chain(r).any(|(key, _, _)| key.is_none());
                duplicates |= nl.values().chain(nr.values()).any(|&n| n > 1);
                retract |= left.iter().any(|(k, n)| nl.get(k).unwrap_or(&0) < n)
                    || right.iter().any(|(k, n)| nr.get(k).unwrap_or(&0) < n);
                invalid |= *rejected;
                left = nl;
                right = nr;
            }
            coverage.set((both, null, duplicates, retract, invalid));
            run(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true));
}
#[test]
fn omitted_cross_term_is_detected_and_shrunk() {
    match TestRunner::new(config(0x1450_0102)).run(&strategy(), |history| run(&history, true)) {
        Err(TestError::Fail(_, history)) => {
            assert!(run(&history, false).is_ok());
            assert!(run(&history, true).is_err());
            eprintln!("seed=0x14500102 rng=ChaCha minimized={history:?}");
        }
        other => panic!("omitted cross term was not detected: {other:?}"),
    }
}
#[test]
fn omitted_cross_term_fixed_replay() {
    let history = vec![
        (vec![], vec![(Some(2), 0, 1)], false),
        (vec![(Some(2), 0, 1)], vec![], false),
    ];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn production_cross_term_mutant_counterexample_replays() {
    let history = vec![(vec![(Some(2), 0, 1)], vec![(Some(2), 0, 1)], false)];
    assert!(run(&history, false).is_ok());
}
