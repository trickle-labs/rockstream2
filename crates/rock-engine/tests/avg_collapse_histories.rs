//! Generated grouped AVG histories after dropping group keys.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, AvgRow, Error, Limits};

type Key = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Option<i8>, Option<i8>, u8)>;
type Source = BTreeMap<Key, i64>;
type Numeric = Option<(i128, i16)>;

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
            g.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
            v.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
        ],
    )
    .unwrap()
}
fn snapshot(rows: &Snapshot) -> Source {
    let mut source = Source::new();
    for &(g, v, n) in rows {
        *source.entry((g, v)).or_default() += i64::from(n);
    }
    source
}
fn delta(old: &Source, new: &Source) -> Vec<(Row, i64)> {
    let mut changes = new.clone();
    for (&key, &n) in old {
        *changes.entry(key).or_default() -= n;
    }
    changes
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(key, n)| (row(key), n))
        .collect()
}
fn numeric(value: &Value) -> Numeric {
    match value {
        Value::Null => None,
        Value::Numeric(n) => Some((n.try_coefficient().unwrap().to_i128().unwrap(), n.scale())),
        _ => panic!("unexpected AVG value"),
    }
}
fn verify(
    plan: &Plan,
    source: &Source,
    observed: &BTreeMap<AvgRow, i64>,
) -> Result<bool, TestCaseError> {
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
    let mut groups = BTreeMap::<Option<i8>, (i128, i128)>::new();
    for (&(g, v), &weight) in source {
        let entry = groups.entry(g).or_default();
        if let Some(v) = v {
            entry.0 += i128::from(v) * i128::from(weight);
            entry.1 += i128::from(weight);
        }
    }
    let mut raw = BTreeMap::<Option<i8>, Numeric>::new();
    let mut expected = BTreeMap::<Numeric, i64>::new();
    for (&g, &(sum, count)) in &groups {
        let value = if count == 0 {
            None
        } else {
            // Generated magnitudes fit one base-10000 digit, so the PostgreSQL
            // leading-digit rule selects scale 20 or 16 directly.
            prop_assert!(sum.abs() < 10_000 && count < 10_000);
            let scale = if sum.abs() <= count { 20 } else { 16 };
            let magnitude = sum.abs() * 10i128.pow(scale as u32);
            let rounded = magnitude / count + i128::from(magnitude % count >= (count + 1) / 2);
            Some((if sum < 0 { -rounded } else { rounded }, scale))
        };
        raw.insert(g, value);
        *expected.entry(value).or_default() += 1;
    }
    for (row, weight) in reference {
        prop_assert_eq!(weight, 1);
        let [g, value] = row.values() else {
            panic!("reference shape")
        };
        let g = match g {
            Value::Null => None,
            Value::BigInt(v) => Some(i8::try_from(*v).unwrap()),
            _ => panic!("group"),
        };
        prop_assert_eq!(Some(numeric(value)), raw.remove(&g));
    }
    prop_assert!(raw.is_empty());
    let mut actual = BTreeMap::<Numeric, i64>::new();
    for (row, &weight) in observed {
        prop_assert!(weight > 0);
        let [value] = row.values() else {
            panic!("projected AVG shape")
        };
        *actual.entry(numeric(value)).or_default() += weight;
    }
    let collision = expected.values().any(|n| *n > 1);
    prop_assert_eq!(actual, expected);
    Ok(collision)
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
fn run(history: &[(Snapshot, bool)], drop_first: bool) -> Result<bool, TestCaseError> {
    let direct = Plan::avg_bigint(
        Plan::source(RelationId(1), schema()),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let plan = Plan::project(
        direct.clone(),
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 64,
            state_rows: 128,
            output_rows: 64,
            bytes: 8_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let mut source = Source::new();
    let mut output = BTreeMap::<AvgRow, i64>::new();
    prop_assert!(engine.output().is_empty());
    let mut collision = false;
    for (cut, (rows, invalid)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let changes = delta(&source, &next);
        let epoch = Epoch(cut as u64);
        if *invalid {
            let before: Vec<_> = engine
                .output()
                .iter()
                .map(|(r, n)| (r.to_owned(), n))
                .collect();
            let mut rejected = changes.clone();
            rejected.push((row((Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply(epoch, RelationId(1), &rejected).err(),
                Some(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            let after: Vec<_> = engine
                .output()
                .iter()
                .map(|(r, n)| (r.to_owned(), n))
                .collect();
            prop_assert_eq!(after, before);
        }
        for (index, (r, n)) in engine
            .apply(epoch, RelationId(1), &changes)
            .unwrap()
            .iter()
            .enumerate()
        {
            if !(drop_first && index == 0) {
                *output.entry(r.to_owned()).or_default() += n;
            }
        }
        output.retain(|_, n| *n != 0);
        source = next;
        collision |= verify(&direct, &source, &output)?;
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(collision)
}
#[test]
fn generated_collapsed_avg_histories_match_raw_and_reference() {
    let coverage = Cell::new((false, false, false, false, false));
    TestRunner::new(config(0x1450_0013))
        .run(&strategy(), |history| {
            let (mut null, mut duplicate, mut retract, mut invalid, mut collision) = coverage.get();
            let mut previous = Source::new();
            for (rows, rejected) in &history {
                let next = snapshot(rows);
                null |= rows.iter().any(|(g, v, _)| g.is_none() || v.is_none());
                duplicate |= next.values().any(|n| *n > 1);
                retract |= previous
                    .iter()
                    .any(|(key, n)| next.get(key).unwrap_or(&0) < n);
                invalid |= *rejected;
                previous = next;
            }
            collision |= run(&history, false)?;
            coverage.set((null, duplicate, retract, invalid, collision));
            Ok(())
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true));
}
#[test]
fn dropped_projected_avg_delta_is_detected_and_replayed() {
    let result = TestRunner::new(config(0x1450_0014))
        .run(&strategy(), |history| run(&history, true).map(|_| ()));
    let Err(TestError::Fail(_, history)) = result else {
        panic!("dropped projected AVG delta was not detected")
    };
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
    eprintln!("seed=0x14500014 rng=ChaCha minimized={history:?}");
}

#[test]
fn minimized_dropped_projected_avg_delta_replays() {
    let history = vec![(vec![(None, None, 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn minimized_zeroed_avg_sum_mutant_replays() {
    let history = vec![(vec![(None, Some(1), 1)], false)];
    assert!(run(&history, false).is_ok());
}
