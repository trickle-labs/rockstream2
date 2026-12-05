//! P1.5: generated SQL-bound plain-join cuts, with independent raw bags.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::cell::Cell;
use std::collections::BTreeMap;

type Key = (Option<u8>, u8);
type Snapshot = Vec<(Option<u8>, u8, u8)>;
type Bag = BTreeMap<Key, i64>;
type ResultBag = BTreeMap<(u8, u8), i64>;
type History = Vec<(Snapshot, Snapshot, bool)>;

fn schema(id: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "id".into(),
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
fn raw(row: &Row) -> (u8, u8) {
    let [Value::BigInt(a), Value::BigInt(b)] = row.values() else {
        panic!("unexpected joined row")
    };
    (u8::try_from(*a).unwrap(), u8::try_from(*b).unwrap())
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
                *output.entry((l.1, r.1)).or_default() += a * b;
            }
        }
    }
    output.retain(|_, count| *count != 0);
    output
}

fn bound_plan(lschema: &Schema, rschema: &Schema) -> Plan {
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: lschema,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: rschema,
        },
    ];
    bind_join(
        "SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id",
        &relations,
    )
    .unwrap()
}
fn add(into: &mut ResultBag, from: &ResultBag, sign: i64) {
    for (key, count) in from {
        *into.entry(*key).or_default() += sign * count;
    }
    into.retain(|_, n| *n != 0);
}
fn accumulate(into: &mut ResultBag, emitted: &[(Row, i64)]) {
    for (row, weight) in emitted {
        *into.entry(raw(row)).or_default() += weight;
    }
    into.retain(|_, weight| *weight != 0);
}
fn reference(
    plan: &Plan,
    lschema: &Schema,
    rschema: &Schema,
    left: &Bag,
    right: &Bag,
) -> ResultBag {
    let sources = Sources::from([
        (
            RelationId(1),
            left.iter()
                .map(|(&key, &weight)| (row(lschema, key), weight))
                .collect(),
        ),
        (
            RelationId(2),
            right
                .iter()
                .map(|(&key, &weight)| (row(rschema, key), weight))
                .collect(),
        ),
    ]);
    evaluate(
        plan,
        &sources,
        ReferenceLimits {
            work: 1_000_000,
            rows: 10_000,
            bytes: 1_000_000,
        },
    )
    .unwrap()
    .into_iter()
    .map(|(row, weight)| (raw(&row), weight))
    .collect()
}
fn assert_cut(
    plan: &Plan,
    lschema: &Schema,
    rschema: &Schema,
    observed: &ResultBag,
    left: &Bag,
    right: &Bag,
) {
    let raw_expected = expected(left, right);
    assert_eq!(observed, &raw_expected);
    assert_eq!(reference(plan, lschema, rschema, left, right), raw_expected);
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
    let plan = bound_plan(&lschema, &rschema);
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
        prop_assert_eq!(
            &reference(&plan, &lschema, &rschema, &left, &right),
            &raw_expected
        );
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

#[test]
fn split_reversed_transaction_fragments_match_consolidated_epoch() {
    let lschema = schema(1);
    let rschema = schema(3);
    let plan = bound_plan(&lschema, &rschema);
    let make_engine = || {
        JoinEngine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 128,
                output_rows: 128,
                bytes: 4_000_000,
                work: 100_000_000,
            },
        )
        .unwrap()
    };
    let mut engines = [make_engine(), make_engine(), make_engine()];
    let mut observed = [ResultBag::new(), ResultBag::new(), ResultBag::new()];
    let empty = Bag::new();
    for result in &observed {
        assert_cut(&plan, &lschema, &rschema, result, &empty, &empty);
    }

    let parent_left = Bag::from([((Some(1), 0), 2)]);
    let parent_right = Bag::from([((Some(1), 10), 2)]);
    let parent_left_changes = vec![(row(&lschema, (Some(1), 0)), 2)];
    let parent_right_changes = vec![(row(&rschema, (Some(1), 10)), 2)];
    for (engine, result) in engines.iter_mut().zip(&mut observed) {
        accumulate(
            result,
            engine
                .apply(Epoch(0), &parent_left_changes, &parent_right_changes)
                .unwrap(),
        );
        assert_cut(
            &plan,
            &lschema,
            &rschema,
            result,
            &parent_left,
            &parent_right,
        );
    }

    let final_left = Bag::from([((Some(1), 1), 2)]);
    let final_right = Bag::from([((Some(1), 11), 2)]);
    let consolidated_left = changes(&lschema, &parent_left, &final_left);
    let consolidated_right = changes(&rschema, &parent_right, &final_right);
    let removed_left = row(&lschema, (Some(1), 0));
    let added_left = row(&lschema, (Some(1), 1));
    let removed_right = row(&rschema, (Some(1), 10));
    let added_right = row(&rschema, (Some(1), 11));
    assert_eq!(
        consolidated_left,
        vec![(removed_left.clone(), -2), (added_left.clone(), 2)]
    );
    assert_eq!(
        consolidated_right,
        vec![(removed_right.clone(), -2), (added_right.clone(), 2)]
    );
    let split_left = vec![
        (added_left.clone(), 1),
        (added_left.clone(), 1),
        (removed_left.clone(), -1),
        (removed_left, -1),
    ];
    let split_right = vec![
        (added_right.clone(), 1),
        (added_right.clone(), 1),
        (removed_right.clone(), -1),
        (removed_right, -1),
    ];
    let mut dropped_left = split_left.clone();
    dropped_left.remove(0);
    let dropped_left_result = Bag::from([((Some(1), 1), 1)]);
    let encodings = [
        (&consolidated_left, &consolidated_right),
        (&split_left, &split_right),
        (&dropped_left, &split_right),
    ];
    let results = [
        (&final_left, &final_right),
        (&final_left, &final_right),
        (&dropped_left_result, &final_right),
    ];
    for index in 0..engines.len() {
        let (left, right) = encodings[index];
        accumulate(
            &mut observed[index],
            engines[index].apply(Epoch(1), left, right).unwrap(),
        );
        assert_cut(
            &plan,
            &lschema,
            &rschema,
            &observed[index],
            results[index].0,
            results[index].1,
        );
    }
    assert_eq!(observed[0], observed[1]);
    assert_ne!(observed[2], expected(&final_left, &final_right));
}
