//! P1.5: generated direct BIGINT AVG histories with valid snapshot shrinking.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, AvgRow, Error, Limits};

type Key = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Option<i8>, Option<i8>, u8)>;
type Bag = BTreeMap<Key, i64>;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row((g, v): Key) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, |x| Value::BigInt(i64::from(x))),
            v.map_or(Value::Null, |x| Value::BigInt(i64::from(x))),
        ],
    )
    .unwrap()
}
fn snapshot(input: &Snapshot) -> Bag {
    let mut bag = Bag::new();
    for &(g, v, count) in input {
        *bag.entry((g, v)).or_default() += i64::from(count);
    }
    bag
}
fn changes(old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut delta = new.clone();
    for (&key, &count) in old {
        *delta.entry(key).or_default() -= count;
    }
    delta
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(k, n)| (row(k), n))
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
fn strategy() -> impl Strategy<Value = Vec<(Snapshot, bool)>> {
    let item = (
        proptest::option::of(-2i8..3),
        proptest::option::of(-3i8..4),
        1u8..4,
    );
    proptest::collection::vec((proptest::collection::vec(item, 0..7), any::<bool>()), 0..7)
}
fn verify(plan: &Plan, source: &Bag, output: &BTreeMap<AvgRow, i64>) -> Result<(), TestCaseError> {
    let reference = evaluate(
        plan,
        &Sources::from([(
            RelationId(1),
            source.iter().map(|(&k, &n)| (row(k), n)).collect(),
        )]),
        ReferenceLimits {
            work: 5_000_000,
            rows: 10_000,
            bytes: 10_000_000,
        },
    )
    .unwrap();
    let mut expected = BTreeMap::new();
    for (row, weight) in reference {
        let [g, value] = row.values() else {
            panic!("reference shape")
        };
        let g = match g {
            Value::Null => None,
            Value::BigInt(g) => Some(*g),
            _ => panic!("group type"),
        };
        let value = match value {
            Value::Null => None,
            Value::Numeric(n) => Some((n.try_coefficient().unwrap().to_string(), n.scale())),
            _ => panic!("AVG type"),
        };
        expected.insert(g, (value, weight));
    }
    let mut observed = BTreeMap::new();
    for (row, &weight) in output {
        prop_assert!(weight > 0);
        let [g, value] = row.values() else {
            panic!("output shape")
        };
        let g = match g {
            Value::Null => None,
            Value::BigInt(g) => Some(*g),
            _ => panic!("group type"),
        };
        let value = match value {
            Value::Null => None,
            Value::Numeric(n) => Some((n.try_coefficient().unwrap().to_string(), n.scale())),
            _ => panic!("AVG type"),
        };
        prop_assert!(observed.insert(g, (value, weight)).is_none());
    }
    prop_assert_eq!(&observed, &expected);
    // Independently check that each emitted coefficient is the rounded raw ratio.
    let mut raw = BTreeMap::<Option<i64>, (i128, i128)>::new();
    for (&(g, v), &weight) in source {
        let entry = raw.entry(g.map(i64::from)).or_default();
        if let Some(v) = v {
            entry.0 += i128::from(v) * i128::from(weight);
            entry.1 += i128::from(weight);
        }
    }
    prop_assert_eq!(raw.len(), observed.len());
    for (group, (sum, count)) in raw {
        let (value, weight) = &observed[&group];
        prop_assert_eq!(*weight, 1);
        if count == 0 {
            prop_assert!(value.is_none());
            continue;
        }
        let (coefficient, scale) = value.as_ref().unwrap();
        let factor = 10i128.pow(u32::try_from(*scale).unwrap());
        let magnitude = sum.abs() * factor;
        let mut rounded = magnitude / count;
        if magnitude % count >= (count + 1) / 2 {
            rounded += 1;
        }
        if sum < 0 {
            rounded = -rounded;
        }
        prop_assert_eq!(coefficient.parse::<i128>().unwrap(), rounded);
    }
    Ok(())
}
fn run(history: &[(Snapshot, bool)], drop_first: bool) -> Result<(), TestCaseError> {
    let p = Plan::avg_bigint(
        Plan::source(RelationId(1), schema()),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let mut engine = AvgEngine::new(
        &p,
        Limits {
            input_rows: 64,
            state_rows: 128,
            output_rows: 64,
            bytes: 8_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut source = Bag::new();
    let mut output = BTreeMap::<AvgRow, i64>::new();
    prop_assert!(engine.output().is_empty());
    verify(&p, &source, &output)?;
    for (cut, (rows, reject)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let delta = changes(&source, &next);
        let epoch = Epoch(cut as u64);
        if *reject {
            let mut invalid = delta.clone();
            invalid.push((row((Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply(epoch, RelationId(1), &invalid),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
        }
        for (index, (row, weight)) in engine
            .apply(epoch, RelationId(1), &delta)
            .unwrap()
            .iter()
            .enumerate()
        {
            if !(drop_first && index == 0) {
                *output.entry(row.to_owned()).or_default() += weight;
            }
        }
        output.retain(|_, n| *n != 0);
        source = next;
        verify(&p, &source, &output)?;
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}
#[test]
fn generated_avg_histories_match_reference_and_raw_ratios() {
    let coverage = Cell::new((false, false, false, false, false));
    TestRunner::new(config(0x1450_0007))
        .run(&strategy(), |history| {
            let (mut empty, mut null, mut duplicate, mut retract, mut invalid) = coverage.get();
            let mut previous = Bag::new();
            for (rows, reject) in &history {
                let next = snapshot(rows);
                empty |= rows.is_empty();
                null |= rows.iter().any(|(g, v, _)| g.is_none() || v.is_none());
                duplicate |= next.values().any(|&n| n > 1);
                retract |= previous
                    .iter()
                    .any(|(key, n)| next.get(key).unwrap_or(&0) < n);
                invalid |= *reject;
                previous = next;
            }
            coverage.set((empty, null, duplicate, retract, invalid));
            run(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true));
}
#[test]
fn dropped_avg_delta_is_detected_with_valid_shrinking() {
    let result =
        TestRunner::new(config(0x1450_0008)).run(&strategy(), |history| run(&history, true));
    let Err(proptest::test_runner::TestError::Fail(_, history)) = result else {
        panic!("dropped AVG delta was not detected")
    };
    assert_eq!(history, vec![(vec![(None, None, 1)], false)]);
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
    eprintln!("seed=0x14500008 rng=ChaCha minimized={history:?}");
}

#[test]
fn minimized_dropped_avg_delta_replays() {
    let history = vec![(vec![(None, None, 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn minimized_visible_avg_update_replays() {
    let history = vec![
        (vec![(None, None, 1)], false),
        (vec![(None, Some(0), 1)], false),
    ];
    assert!(run(&history, false).is_ok());
}
