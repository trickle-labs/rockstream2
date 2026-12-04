//! Generated two-source join-to-COUNT/SUM histories with shrinkable valid snapshots.
//! Adapted from join_count_histories.rs: independent raw decimal coefficients and NULL support.
//! The wrong-NULL and dropped-delta controls are test-side mutations, not production mutants.
use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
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
            data_type: if id == 3 {
                LogicalType::Decimal(DecimalType::new(18, 2).unwrap())
            } else {
                LogicalType::BigInt
            },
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
            value.map_or(Value::Null, |n| {
                if let LogicalType::Decimal(ty) = schema.fields()[1].data_type {
                    Value::Decimal(Decimal::new(ty, i128::from(n)).unwrap())
                } else {
                    Value::BigInt(i64::from(n))
                }
            }),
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
fn raw(plan: &Plan, left: &Source, right: &Source, null_as_zero: bool) -> BTreeMap<Row, i64> {
    let mut groups = BTreeMap::<Option<i8>, (i64, i128, i64)>::new();
    for (&(lk, group), &lw) in left {
        for (&(rk, amount), &rw) in right {
            if lk.is_some() && lk == rk {
                let state = groups.entry(group).or_default();
                state.0 += lw * rw;
                if let Some(amount) = amount {
                    state.1 += i128::from(amount) * i128::from(lw) * i128::from(rw);
                    state.2 += lw * rw;
                }
            }
        }
    }
    groups
        .into_iter()
        .map(|(g, (n, sum, support))| {
            (
                Row::new(
                    plan.schema(),
                    vec![
                        g.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
                        Value::BigInt(n),
                        if support == 0 && !null_as_zero {
                            Value::Null
                        } else {
                            Value::Numeric(ScaledNumeric::new(sum.into(), 2).unwrap())
                        },
                    ],
                )
                .unwrap(),
                1,
            )
        })
        .collect()
}
fn sum_scale_is_two(row: &Row) -> bool {
    match &row.values()[2] {
        Value::Null => true,
        Value::Numeric(value) => value.scale() == 2,
        _ => false,
    }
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
        proptest::option::of(-2i8..3),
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
    let plan = Plan::count_sum_decimal(
        join,
        vec![FieldId(2)],
        FieldId(4),
        FieldId(5),
        "count".into(),
        FieldId(6),
        "sum".into(),
    )
    .unwrap();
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
        let prior = raw(&plan, &left, &right, false);
        let mut emitted = BTreeMap::<Row, i64>::new();
        for (index, (row, weight)) in engine.apply(epoch, &dl, &dr).unwrap().iter().enumerate() {
            prop_assert!(
                sum_scale_is_two(row),
                "emitted SUM has incorrect scale: {:?}",
                row
            );
            if !(drop_first && index == 0) {
                *output.entry(row.clone()).or_default() += weight;
                *emitted.entry(row.clone()).or_default() += weight;
            }
        }
        output.retain(|_, n| *n != 0);
        (left, right) = (nl, nr);
        let expected = raw(&plan, &left, &right, false);
        let mut expected_delta = expected.clone();
        for (row, weight) in prior {
            *expected_delta.entry(row).or_default() -= weight;
        }
        expected_delta.retain(|_, weight| *weight != 0);
        emitted.retain(|_, weight| *weight != 0);
        prop_assert_eq!(emitted, expected_delta);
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
fn generated_join_count_sum_histories_match_raw_and_reference() {
    let coverage = Cell::new((false, false, false, false, false, false, false));
    TestRunner::new(config(0x1450_0715))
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
fn dropped_join_count_sum_delta_is_detected_and_replayed() {
    let result =
        TestRunner::new(config(0x1450_0716)).run(&strategy(), |history| run(&history, true));
    let Err(TestError::Fail(_, history)) = result else {
        panic!("dropped join COUNT delta not detected")
    };
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
    eprintln!("seed=0x14500716 rng=ChaCha minimized={history:?}");
}

#[test]
fn minimized_dropped_join_count_sum_delta_replays() {
    let history = vec![(vec![(Some(0), None, 1)], vec![(Some(0), None, 1)], false)];
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn wrong_null_sum_control_is_detected_and_shrunk() {
    let ls = schema(1);
    let rs = schema(3);
    let join = Plan::inner_join(
        Plan::source(RelationId(1), ls),
        Plan::source(RelationId(2), rs),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::count_sum_decimal(
        join,
        vec![FieldId(2)],
        FieldId(4),
        FieldId(5),
        "count".into(),
        FieldId(6),
        "sum".into(),
    )
    .unwrap();
    let check = |history: &History| -> Result<(), TestCaseError> {
        for (l, r, _) in history {
            let (l, r) = (snapshot(l), snapshot(r));
            prop_assert_eq!(raw(&plan, &l, &r, false), raw(&plan, &l, &r, true));
        }
        Ok(())
    };
    let Err(TestError::Fail(_, history)) =
        TestRunner::new(config(0x1450_0717)).run(&strategy(), |h| check(&h))
    else {
        panic!("wrong NULL SUM control escaped")
    };
    assert!(check(&history).is_err());
    assert!(run(&history, false).is_ok());
    eprintln!("seed=0x14500717 rng=ChaCha minimized={history:?}");
}

#[test]
fn equal_numeric_rows_with_wrong_scale_are_distinguished() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "sum".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let result = |coefficient, scale| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(1),
                Value::BigInt(1),
                Value::Numeric(ScaledNumeric::new(coefficient, scale).unwrap()),
            ],
        )
        .unwrap()
    };
    let correct = result(100.into(), 2);
    let wrong = result(10.into(), 1);
    assert_eq!(correct, wrong);
    assert!(sum_scale_is_two(&correct));
    assert!(!sum_scale_is_two(&wrong));
}

#[test]
fn nonnull_sum_scale_check_runs_on_insert_and_drain() {
    let history = vec![
        (
            vec![(Some(1), Some(2), 1)],
            vec![(Some(1), Some(-1), 1)],
            false,
        ),
        (vec![], vec![], false),
    ];
    run(&history, false).unwrap();
}
