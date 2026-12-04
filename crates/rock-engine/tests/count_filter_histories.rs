//! P1.5: generated filtered, key-dropping COUNT histories.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};

type Key = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Option<i8>, Option<i8>, u8)>;
type Source = BTreeMap<Key, i64>;
type Output = BTreeMap<i64, i64>;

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
fn plan() -> Plan {
    let input = Plan::filter(
        Plan::source(RelationId(1), schema()),
        Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let count = Plan::count(input, vec![FieldId(1)], None, FieldId(3), "n".into()).unwrap();
    Plan::project(
        count,
        vec![Projection {
            id: FieldId(4),
            name: "n".into(),
            expr: Expr::Column(FieldId(3)),
        }],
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
fn raw(source: &Source) -> Output {
    let mut groups = BTreeMap::<Option<i8>, i64>::new();
    for (&(g, v), &n) in source {
        if v.is_some_and(|v| v > 0) {
            *groups.entry(g).or_default() += n;
        }
    }
    let mut result = Output::new();
    for (_, count) in groups {
        *result.entry(count).or_default() += 1;
    }
    result
}
fn verify(p: &Plan, source: &Source, output: &Output) -> Result<(), TestCaseError> {
    let expected = raw(source);
    let reference = evaluate(
        p,
        &Sources::from([(
            RelationId(1),
            source.iter().map(|(&key, &n)| (row(key), n)).collect(),
        )]),
        ReferenceLimits {
            work: 5_000_000,
            rows: 10_000,
            bytes: 10_000_000,
        },
    )
    .unwrap()
    .into_iter()
    .map(|(row, n)| {
        let [Value::BigInt(value)] = row.values() else {
            panic!("reference COUNT")
        };
        (*value, n)
    })
    .collect::<Output>();
    prop_assert_eq!(&reference, &expected);
    prop_assert_eq!(output, &expected);
    Ok(())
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
    let mut engine = CountEngine::new(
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
    let mut output = Output::new();
    prop_assert!(engine.output().is_empty());
    verify(&p, &source, &output)?;
    for (cut, (rows, reject)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let delta = changes(&source, &next);
        let epoch = Epoch(cut as u64);
        if *reject {
            let mut invalid = delta.clone();
            invalid.push((row((Some(100), Some(0))), -1));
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
            if drop_first && index == 0 {
                continue;
            }
            let [Value::BigInt(n)] = row.values() else {
                panic!("COUNT output")
            };
            *output.entry(*n).or_default() += weight;
        }
        output.retain(|_, n| *n != 0);
        source = next;
        verify(&p, &source, &output)?;
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}
#[test]
fn generated_filtered_count_histories_match_raw_and_reference() {
    let coverage = Cell::new((false, false, false, false, false, false));
    TestRunner::new(config(0x1450_0009))
        .run(&strategy(), |history| {
            let (mut null, mut excluded, mut duplicate, mut retract, mut invalid, mut collision) =
                coverage.get();
            let mut previous = Source::new();
            for (rows, reject) in &history {
                let next = snapshot(rows);
                null |= rows.iter().any(|(g, v, _)| g.is_none() || v.is_none());
                excluded |= rows.iter().any(|(_, v, _)| v.is_none_or(|v| v <= 0));
                duplicate |= next.values().any(|&n| n > 1);
                collision |= raw(&next).values().any(|&n| n > 1);
                retract |= previous
                    .iter()
                    .any(|(key, n)| next.get(key).unwrap_or(&0) < n);
                invalid |= *reject;
                previous = next;
            }
            coverage.set((null, excluded, duplicate, retract, invalid, collision));
            run(&history, false)
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true, true));
}
#[test]
fn dropped_count_delta_is_detected_with_valid_shrinking() {
    let result =
        TestRunner::new(config(0x1450_000a)).run(&strategy(), |history| run(&history, true));
    let Err(TestError::Fail(_, history)) = result else {
        panic!("dropped COUNT delta was not detected")
    };
    assert_eq!(history, vec![(vec![(None, Some(1), 1)], false)]);
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
    eprintln!("seed=0x1450000a rng=ChaCha minimized={history:?}");
}

#[test]
fn minimized_dropped_count_delta_replays() {
    let history = vec![(vec![(None, Some(1), 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn minimized_filter_bypass_mutant_case_replays() {
    let history = vec![(vec![(None, None, 1)], false)];
    assert!(run(&history, false).is_ok());
}
