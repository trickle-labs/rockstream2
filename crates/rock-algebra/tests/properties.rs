//! P1.5, #145. Independent raw snapshots and expected bags exercise the
//! integrated P1.2 interpreter. These tests do not exercise incremental state,
//! SQL binding, transaction rejection, or PostgreSQL replay.

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

type RawRow = (u8, Option<i64>, u8);
type ExpectedBag = BTreeMap<(String, i64), i64>;

fn config(seed: u64) -> Config {
    Config {
        cases: 96,
        max_local_rejects: 0,
        max_global_rejects: 0,
        max_flat_map_regens: 0,
        failure_persistence: None,
        source_file: None,
        test_name: None,
        max_shrink_time: 0,
        max_shrink_iters: 512,
        max_default_size_range: 16,
        verbose: 0,
        rng_seed: RngSeed::Fixed(seed),
        rng_algorithm: RngAlgorithm::ChaCha,
        ..Config::default()
    }
}

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "region".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}

fn plan(reversed: bool) -> Plan {
    let amount = Expr::Column(FieldId(2));
    let zero = Expr::Literal {
        value: Value::BigInt(0),
        data_type: LogicalType::BigInt,
    };
    let (left, right) = if reversed {
        (zero, amount.clone())
    } else {
        (amount.clone(), zero)
    };
    let input = Plan::source(RelationId(7), schema());
    let filtered = Plan::filter(input, Expr::Greater(Box::new(left), Box::new(right))).unwrap();
    Plan::project(
        filtered,
        vec![
            Projection {
                id: FieldId(11),
                name: "region".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "adjusted".into(),
                expr: Expr::Add(
                    Box::new(amount),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            },
        ],
    )
    .unwrap()
}

fn region(id: u8) -> String {
    format!("region-{id}")
}

fn source(rows: &[RawRow]) -> Sources {
    let schema = schema();
    let input = rows
        .iter()
        .map(|&(id, amount, count)| {
            let value = amount.map_or(Value::Null, Value::BigInt);
            let row = Row::new(&schema, vec![Value::Text(region(id)), value]).unwrap();
            (row, i64::from(count))
        })
        .collect();
    BTreeMap::from([(RelationId(7), input)])
}

fn expected(rows: &[RawRow]) -> Result<ExpectedBag, EvaluationError> {
    let mut output = BTreeMap::new();
    for &(id, amount, count) in rows {
        if let Some(value) = amount.filter(|v| *v > 0) {
            let value = value.checked_add(1).ok_or(EvaluationError::Overflow)?;
            *output.entry((region(id), value)).or_insert(0) += i64::from(count);
        }
    }
    Ok(output)
}

fn observed(plan: &Plan, rows: &[RawRow]) -> Result<ExpectedBag, EvaluationError> {
    evaluate(
        plan,
        &source(rows),
        ReferenceLimits {
            work: 10_000_000,
            rows: 100_000,
            bytes: 100_000_000,
        },
    )
    .map(|bag| {
        bag.into_iter()
            .map(|(row, count)| match row.values() {
                [Value::Text(name), Value::BigInt(value)] => ((name.clone(), *value), count),
                other => panic!("unexpected output row: {other:?}"),
            })
            .collect()
    })
}

#[test]
fn generated_complete_snapshots_match_independent_bags() {
    let snapshot = proptest::collection::vec(
        (
            0u8..3,
            proptest::option::of(prop_oneof![(-4i64..5), Just(i64::MAX), Just(i64::MIN)]),
            1u8..5,
        ),
        0..12,
    );
    let snapshots = proptest::collection::vec(snapshot, 0..8);
    let plan = plan(false);
    let coverage = Cell::new((false, false, false, false));
    TestRunner::new(config(0x1450_0001))
        .run(&snapshots, |cuts| {
            for rows in cuts {
                let (empty, null, overflow, duplicate) = coverage.get();
                coverage.set((
                    empty || rows.is_empty(),
                    null || rows.iter().any(|row| row.1.is_none()),
                    overflow || rows.iter().any(|row| row.1 == Some(i64::MAX)),
                    duplicate
                        || rows.iter().enumerate().any(|(i, row)| {
                            rows[..i]
                                .iter()
                                .any(|other| row.0 == other.0 && row.1 == other.1)
                        }),
                ));
                prop_assert_eq!(observed(&plan, &rows), expected(&rows));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true));
}

#[test]
fn generator_detects_and_shrinks_reversed_filter() {
    let snapshot = proptest::collection::vec((0u8..3, 1i64..10, 1u8..5), 1..8);
    let mutant = plan(true);
    let first = RefCell::new(None);
    let result = TestRunner::new(config(0x1450_0002)).run(&snapshot, |values| {
        let rows: Vec<RawRow> = values
            .iter()
            .map(|&(region, amount, count)| (region, Some(amount), count))
            .collect();
        let wanted = expected(&rows);
        let actual = observed(&mutant, &rows);
        if wanted != actual && first.borrow().is_none() {
            *first.borrow_mut() = Some(rows);
        }
        prop_assert_eq!(actual, wanted);
        Ok(())
    });
    match result {
        Err(TestError::Fail(_, minimal)) => {
            assert_eq!(minimal, vec![(0, 1, 1)]);
            let first = first.into_inner().unwrap();
            assert!(!first.is_empty());
            eprintln!(
                "seed=0x14500002 rng=ChaCha first={first:?} minimized={minimal:?}; expected region-0/2 count 1; reversed filter returned empty"
            );
        }
        other => panic!("reversed filter was not detected and shrunk: {other:?}"),
    }
}

#[test]
fn minimized_reversed_filter_counterexample_replays() {
    let input = [(0, Some(1), 1)];
    let expected = BTreeMap::from([(("region-0".to_owned(), 2), 1)]);
    assert_eq!(observed(&plan(false), &input), Ok(expected));
    assert_eq!(observed(&plan(true), &input), Ok(BTreeMap::new()));
}
