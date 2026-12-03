//! Generated two-source join-to-COUNT histories with shrinkable valid snapshots.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};

type Key = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Option<i8>, Option<i8>, u8)>;
type Source = BTreeMap<Key, i64>;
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
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(schema: &Schema, (key, value): Key) -> Row {
    Row::new(
        schema,
        vec![
            key.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
            value.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
        ],
    )
    .unwrap()
}
fn snapshot(rows: &Snapshot) -> Source {
    let mut source = Source::new();
    for &(key, value, n) in rows {
        *source.entry((key, value)).or_default() += i64::from(n);
    }
    source
}
fn changes(schema: &Schema, old: &Source, new: &Source) -> Vec<(Row, i64)> {
    let mut delta = new.clone();
    for (&key, &n) in old {
        *delta.entry(key).or_default() -= n;
    }
    delta
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(key, n)| (row(schema, key), n))
        .collect()
}
fn raw(plan: &Plan, left: &Source, right: &Source) -> BTreeMap<Row, i64> {
    let mut groups = BTreeMap::<Option<i8>, i64>::new();
    for (&(lk, group), &lw) in left {
        for (&(rk, _), &rw) in right {
            if lk.is_some() && lk == rk {
                *groups.entry(group).or_default() += lw * rw;
            }
        }
    }
    groups
        .into_iter()
        .map(|(g, n)| {
            (
                Row::new(
                    plan.schema(),
                    vec![
                        g.map_or(Value::Null, |g| Value::BigInt(i64::from(g))),
                        Value::BigInt(n),
                    ],
                )
                .unwrap(),
                1,
            )
        })
        .collect()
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
fn strategy() -> impl Strategy<Value = History> {
    let item = (
        proptest::option::of(0i8..3),
        proptest::option::of(0i8..3),
        1u8..4,
    );
    proptest::collection::vec(
        (
            proptest::collection::vec(item.clone(), 0..6),
            proptest::collection::vec(item, 0..6),
            any::<bool>(),
        ),
        0..6,
    )
}
fn run(history: &History, drop_first: bool) -> Result<(), TestCaseError> {
    let lschema = schema(1);
    let rschema = schema(3);
    let join = Plan::inner_join(
        Plan::source(RelationId(1), lschema.clone()),
        Plan::source(RelationId(2), rschema.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::count(join, vec![FieldId(2)], None, FieldId(5), "count".into()).unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 64,
            bytes: 8_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let (mut left, mut right) = (Source::new(), Source::new());
    let mut output = BTreeMap::<Row, i64>::new();
    prop_assert!(engine.output().is_empty());
    for (cut, (lrows, rrows, reject)) in history.iter().enumerate() {
        let (nl, nr) = (snapshot(lrows), snapshot(rrows));
        let (dl, dr) = (
            changes(&lschema, &left, &nl),
            changes(&rschema, &right, &nr),
        );
        let epoch = Epoch(cut as u64);
        if *reject {
            let previous_output = engine.output().to_vec();
            let mut bad_left = dl.clone();
            bad_left.push((row(&lschema, (Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply(epoch, &bad_left, &dr),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(engine.output(), previous_output.as_slice());
            let mut bad_right = dr.clone();
            bad_right.push((row(&rschema, (Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply(epoch, &dl, &bad_right),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(engine.output(), previous_output.as_slice());
        }
        for (index, (row, weight)) in engine.apply(epoch, &dl, &dr).unwrap().iter().enumerate() {
            if !(drop_first && index == 0) {
                *output.entry(row.clone()).or_default() += weight;
            }
        }
        output.retain(|_, n| *n != 0);
        (left, right) = (nl, nr);
        let expected = raw(&plan, &left, &right);
        let reference = evaluate(
            &plan,
            &Sources::from([
                (
                    RelationId(1),
                    left.iter().map(|(&k, &n)| (row(&lschema, k), n)).collect(),
                ),
                (
                    RelationId(2),
                    right.iter().map(|(&k, &n)| (row(&rschema, k), n)).collect(),
                ),
            ]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 10_000,
                bytes: 10_000_000,
            },
        )
        .unwrap();
        prop_assert_eq!(&reference, &expected);
        prop_assert_eq!(&output, &expected);
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}
#[test]
fn generated_join_count_histories_match_raw_and_reference() {
    let coverage = Cell::new((false, false, false, false, false, false, false));
    TestRunner::new(config(0x1450_0015))
        .run(&strategy(), |history| {
            let (
                mut null,
                mut duplicate,
                mut retract,
                mut invalid,
                mut simultaneous,
                mut null_group,
                mut duplicate_group,
            ) = coverage.get();
            let (mut left, mut right) = (Source::new(), Source::new());
            for (lrows, rrows, reject) in &history {
                let (nl, nr) = (snapshot(lrows), snapshot(rrows));
                null |= lrows
                    .iter()
                    .chain(rrows)
                    .any(|(k, v, _)| k.is_none() || v.is_none());
                duplicate |= nl.values().chain(nr.values()).any(|n| *n > 1);
                retract |= left.iter().any(|(key, n)| nl.get(key).unwrap_or(&0) < n)
                    || right.iter().any(|(key, n)| nr.get(key).unwrap_or(&0) < n);
                let mut group_counts = BTreeMap::<Option<i8>, i64>::new();
                for (&(lk, group), &lw) in &nl {
                    for (&(rk, _), &rw) in &nr {
                        if lk.is_some() && lk == rk {
                            *group_counts.entry(group).or_default() += lw * rw;
                        }
                    }
                }
                null_group |= group_counts.contains_key(&None);
                duplicate_group |= group_counts.values().any(|n| *n > 1);
                simultaneous |= nl != left && nr != right;
                invalid |= *reject;
                (left, right) = (nl, nr);
            }
            coverage.set((
                null,
                duplicate,
                retract,
                invalid,
                simultaneous,
                null_group,
                duplicate_group,
            ));
            run(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true, true, true));
}
#[test]
fn dropped_join_count_delta_is_detected_and_replayed() {
    let result =
        TestRunner::new(config(0x1450_0016)).run(&strategy(), |history| run(&history, true));
    let Err(TestError::Fail(_, history)) = result else {
        panic!("dropped join COUNT delta not detected")
    };
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
    eprintln!("seed=0x14500016 rng=ChaCha minimized={history:?}");
}

#[test]
fn minimized_dropped_join_count_delta_replays() {
    let history = vec![(vec![(Some(0), None, 1)], vec![(Some(0), None, 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn minimized_omitted_join_cross_term_mutant_replays() {
    let history = vec![(vec![(Some(1), None, 1)], vec![(Some(1), None, 1)], false)];
    assert!(run(&history, false).is_ok());
}
