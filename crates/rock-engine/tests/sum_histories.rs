//! Generated direct DECIMAL SUM histories, compared with independent bags.
//! Recovered from PR #256, head 5e54a6fd1a7000979fa7cc12b2bb2b87e9acae9a.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, Limits, SumEngine};

type Key = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Option<i8>, Option<i8>, u8)>;
type Source = BTreeMap<Key, i64>;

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
            data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
            nullable: true,
        },
    ])
    .unwrap()
}
fn row((g, v): Key) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
            v.map_or(Value::Null, |n| {
                Value::Decimal(
                    Decimal::new(DecimalType::new(8, 2).unwrap(), i128::from(n)).unwrap(),
                )
            }),
        ],
    )
    .unwrap()
}
fn plan() -> Plan {
    Plan::sum_decimal(
        Plan::source(RelationId(1), schema()),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "sum".into(),
    )
    .unwrap()
}
fn snapshot(rows: &Snapshot) -> Source {
    let mut out = Source::new();
    for &(g, v, n) in rows {
        *out.entry((g, v)).or_default() += i64::from(n);
    }
    out
}
fn changes(old: &Source, new: &Source) -> Vec<(Row, i64)> {
    let mut diff = new.clone();
    for (&key, &n) in old {
        *diff.entry(key).or_default() -= n;
    }
    diff.into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(key, n)| (row(key), n))
        .collect()
}
fn raw(p: &Plan, source: &Source) -> BTreeMap<Row, i64> {
    let mut groups = BTreeMap::<Option<i8>, (i128, bool)>::new();
    for (&(g, v), &n) in source {
        let state = groups.entry(g).or_default();
        if let Some(v) = v {
            state.0 += i128::from(v) * i128::from(n);
            state.1 = true;
        }
    }
    groups
        .into_iter()
        .map(|(g, (sum, seen))| {
            let result = if seen {
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(sum), 2).unwrap())
            } else {
                Value::Null
            };
            (
                Row::new(
                    p.schema(),
                    vec![
                        g.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
                        result,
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
fn strategy() -> impl Strategy<Value = Vec<(Snapshot, bool)>> {
    let item = (
        proptest::option::of(-2i8..3),
        proptest::option::of(-2i8..3),
        1u8..4,
    );
    proptest::collection::vec((proptest::collection::vec(item, 0..7), any::<bool>()), 0..7)
}
fn run(history: &[(Snapshot, bool)], drop_first: bool) -> Result<(), TestCaseError> {
    let p = plan();
    let mut engine = SumEngine::new(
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
    let mut source = Source::new();
    let mut output = BTreeMap::<Row, i64>::new();
    prop_assert!(engine.output().is_empty());
    for (cut, (rows, reject)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let delta = changes(&source, &next);
        let epoch = Epoch(cut as u64);
        if *reject {
            let previous_output = engine.output().to_vec();
            let mut invalid = delta.clone();
            invalid.push((row((Some(100), Some(0))), -1));
            prop_assert_eq!(
                engine.apply(epoch, RelationId(1), &invalid),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(engine.output(), previous_output.as_slice());
        }
        for (index, (row, weight)) in engine
            .apply(epoch, RelationId(1), &delta)
            .unwrap()
            .iter()
            .enumerate()
        {
            if drop_first && index == 0 {
                continue;
            }
            if let [_, Value::Numeric(value)] = row.values() {
                prop_assert_eq!(value.scale(), 2);
            }
            *output.entry(row.clone()).or_default() += weight;
        }
        output.retain(|_, n| *n != 0);
        source = next;
        let expected = raw(&p, &source);
        let reference = evaluate(
            &p,
            &Sources::from([(
                RelationId(1),
                source.iter().map(|(&key, &n)| (row(key), n)).collect(),
            )]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 10_000,
                bytes: 10_000_000,
            },
        )
        .unwrap();
        for row in output.keys().chain(reference.keys()) {
            if let [_, Value::Numeric(value)] = row.values() {
                prop_assert_eq!(value.scale(), 2);
            }
        }
        prop_assert_eq!(&reference, &expected);
        prop_assert_eq!(&output, &expected);
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}
#[test]
fn generated_decimal_sum_histories_match_raw_and_reference() {
    let coverage = Cell::new((false, false, false, false, false));
    TestRunner::new(config(0x1450_0011))
        .run(&strategy(), |history| {
            let (mut null, mut duplicate, mut retract, mut invalid, mut opposite_signs) =
                coverage.get();
            let mut previous = Source::new();
            for (rows, reject) in &history {
                let next = snapshot(rows);
                null |= rows.iter().any(|(g, v, _)| g.is_none() || v.is_none());
                duplicate |= next.values().any(|&n| n > 1);
                retract |= previous
                    .iter()
                    .any(|(key, n)| next.get(key).unwrap_or(&0) < n);
                invalid |= *reject;
                opposite_signs |= next
                    .keys()
                    .any(|(g, v)| v.is_some_and(|v| v != 0 && next.contains_key(&(*g, Some(-v)))));
                previous = next;
            }
            coverage.set((null, duplicate, retract, invalid, opposite_signs));
            run(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true));
}
#[test]
fn dropped_sum_delta_is_detected_and_replayed() {
    let result =
        TestRunner::new(config(0x1450_0012)).run(&strategy(), |history| run(&history, true));
    let Err(TestError::Fail(_, history)) = result else {
        panic!("dropped SUM delta was not detected")
    };
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
    eprintln!("seed=0x14500012 rng=ChaCha minimized={history:?}");
}

#[test]
fn minimized_dropped_sum_delta_replays() {
    let history = vec![(vec![(None, None, 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn minimized_suppressed_sum_mutant_replays() {
    let history = vec![(vec![(None, Some(-1), 1)], false)];
    assert!(run(&history, false).is_ok());
}
