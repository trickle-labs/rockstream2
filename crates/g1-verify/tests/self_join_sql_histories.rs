//! P1.5: generated self-join histories through SQL binding and incremental COUNT.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::cell::Cell;
use std::collections::BTreeMap;

type Key = (Option<u8>, Option<u8>, bool);
type Bag = BTreeMap<Key, i64>;
type Snapshot = Vec<(Option<u8>, Option<u8>, bool, u8)>;
type History = Vec<(Snapshot, bool)>;
type Output = BTreeMap<i64, i64>;

#[derive(Clone, Copy)]
enum FilterRole {
    Left,
    Right,
}

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(schema: &Schema, key: Key) -> Row {
    Row::new(
        schema,
        vec![
            key.0.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
            key.1.map_or(Value::Null, |n| Value::BigInt(i64::from(n))),
            Value::Boolean(key.2),
        ],
    )
    .unwrap()
}
fn snapshot(rows: &Snapshot) -> Bag {
    let mut result = Bag::new();
    for &(id, value, enabled, weight) in rows {
        *result.entry((id, value, enabled)).or_default() += i64::from(weight);
    }
    result
}
fn changes(schema: &Schema, old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut delta = new.clone();
    for (&key, &weight) in old {
        *delta.entry(key).or_default() -= weight;
    }
    delta
        .into_iter()
        .filter(|(_, weight)| *weight != 0)
        .map(|(key, weight)| (row(schema, key), weight))
        .collect()
}
fn expected(source: &Bag, filter: Option<FilterRole>) -> i64 {
    source
        .iter()
        .flat_map(|(&(left_id, _, left_enabled), &left_weight)| {
            source
                .iter()
                .filter_map(move |(&(_, right_value, right_enabled), &right_weight)| {
                    let included = match filter {
                        None => true,
                        Some(FilterRole::Left) => left_enabled,
                        Some(FilterRole::Right) => right_enabled,
                    };
                    (included && left_id.is_some() && left_id == right_value)
                        .then_some(left_weight * right_weight)
                })
        })
        .sum()
}
fn count(row: &Row) -> i64 {
    let [Value::BigInt(value)] = row.values() else {
        panic!("expected scalar COUNT output")
    };
    *value
}
fn add(into: &mut Output, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *into.entry(count(row)).or_default() += weight;
    }
    into.retain(|_, weight| *weight != 0);
}
fn reference(plan: &Plan, schema: &Schema, source: &Bag) -> Output {
    let sources = Sources::from([(
        RelationId(1),
        source
            .iter()
            .map(|(&key, &weight)| (row(schema, key), weight))
            .collect(),
    )]);
    evaluate(
        plan,
        &sources,
        ReferenceLimits {
            rows: 10_000,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap()
    .into_iter()
    .map(|(row, weight)| (count(&row), weight))
    .collect()
}
fn strategy() -> impl Strategy<Value = History> {
    let item = (
        proptest::option::of(0u8..3),
        proptest::option::of(0u8..3),
        any::<bool>(),
        1u8..4,
    );
    proptest::collection::vec((proptest::collection::vec(item, 0..8), any::<bool>()), 0..8)
}
fn run(history: &History, filter: Option<FilterRole>) -> Result<(), TestCaseError> {
    let schema = schema();
    let sql = match filter {
        None => "SELECT COUNT(*) AS n FROM items a JOIN items b ON a.id = b.v",
        Some(FilterRole::Left) => {
            "SELECT COUNT(*) AS n FROM items a JOIN items b ON a.id = b.v WHERE a.enabled"
        }
        Some(FilterRole::Right) => {
            "SELECT COUNT(*) AS n FROM items a JOIN items b ON a.id = b.v WHERE b.enabled"
        }
    };
    let plan = bind_join(
        sql,
        &[Relation {
            name: "items",
            id: RelationId(1),
            schema: &schema,
        }],
    )
    .unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 256,
            output_rows: 32,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut source = Bag::new();
    let mut observed = Output::new();
    add(&mut observed, engine.output());
    prop_assert_eq!(&observed, &BTreeMap::from([(expected(&source, filter), 1)]));
    prop_assert_eq!(&observed, &reference(&plan, &schema, &source));

    for (cut, (rows, invalid)) in history.iter().enumerate() {
        let next = snapshot(rows);
        let delta = changes(&schema, &source, &next);
        let epoch = Epoch(cut as u64);
        if *invalid {
            let mut rejected = delta.clone();
            rejected.push((row(&schema, (Some(100), Some(100), false)), -1));
            let before = observed.clone();
            let before_output = engine.output().to_vec();
            prop_assert_eq!(
                engine.apply_self(epoch, &rejected),
                Err(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(engine.output(), before_output);
            prop_assert_eq!(&observed, &before);
            prop_assert_eq!(&observed, &BTreeMap::from([(expected(&source, filter), 1)]));
        }
        add(&mut observed, engine.apply_self(epoch, &delta).unwrap());
        source = next;
        prop_assert_eq!(&observed, &BTreeMap::from([(expected(&source, filter), 1)]));
        prop_assert_eq!(&observed, &reference(&plan, &schema, &source));
        prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
    }
    Ok(())
}

#[test]
fn generated_sql_bound_self_join_count_and_filter_histories_match_every_cut() {
    let coverage = Cell::new((
        false, false, false, false, false, false, false, false, false, false, false,
    ));
    let schema = schema();
    TestRunner::new(Config {
        cases: 96,
        rng_seed: RngSeed::Fixed(0x1450_0033),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 512,
        ..Config::default()
    })
    .run(&strategy(), |history| {
        let (
            mut multi_row_epoch,
            mut null,
            mut duplicates,
            mut retract,
            mut invalid,
            mut match_found,
            mut empty,
            mut left_filter_match,
            mut right_filter_match,
            mut filtered_out_match,
            mut asymmetric_filters,
        ) = coverage.get();
        let mut old = Bag::new();
        for (rows, rejected) in &history {
            let next = snapshot(rows);
            let delta = changes(&schema, &old, &next);
            multi_row_epoch |= delta.len() > 1;
            null |= rows
                .iter()
                .any(|(id, value, _, _)| id.is_none() || value.is_none());
            duplicates |= next.values().any(|&weight| weight > 1);
            retract |= old
                .iter()
                .any(|(key, weight)| next.get(key).unwrap_or(&0) < weight);
            invalid |= *rejected;
            let matches = expected(&next, None);
            let left_matches = expected(&next, Some(FilterRole::Left));
            let right_matches = expected(&next, Some(FilterRole::Right));
            match_found |= matches > 0;
            left_filter_match |= left_matches > 0;
            right_filter_match |= right_matches > 0;
            filtered_out_match |= left_matches < matches || right_matches < matches;
            asymmetric_filters |= left_matches != right_matches;
            empty |= next.is_empty();
            old = next;
        }
        coverage.set((
            multi_row_epoch,
            null,
            duplicates,
            retract,
            invalid,
            match_found,
            empty,
            left_filter_match,
            right_filter_match,
            filtered_out_match,
            asymmetric_filters,
        ));
        for filter in [None, Some(FilterRole::Left), Some(FilterRole::Right)] {
            run(&history, filter)?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(
        coverage.get(),
        (
            true, true, true, true, true, true, true, true, true, true, true,
        )
    );
}
