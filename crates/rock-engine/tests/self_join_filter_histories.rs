//! P1.5: shrinking complete histories for filtered same-source joins.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::{cell::Cell, collections::BTreeMap};

type Raw = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Raw, u8)>;
type Bag = BTreeMap<Raw, i64>;
type Output = BTreeMap<(Raw, Raw), i64>;
type History = Vec<Snapshot>;

fn schema() -> Schema {
    Schema::new(
        (1..=2)
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row((key, value): Raw) -> Row {
    Row::new(
        &schema(),
        vec![
            key.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
            value.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
        ],
    )
    .unwrap()
}
fn pair(row: &Row) -> (Raw, Raw) {
    let [a, b, c, d] = row.values() else {
        panic!("unexpected joined row")
    };
    let value = |v: &Value| match v {
        Value::Null => None,
        Value::BigInt(v) => Some(i8::try_from(*v).unwrap()),
        _ => panic!("unexpected value"),
    };
    ((value(a), value(b)), (value(c), value(d)))
}
fn plan(right_filtered: bool, different_keys: bool) -> Plan {
    let source = Plan::source(RelationId(1), schema());
    let filtered = Plan::filter(
        source.clone(),
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(2))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                }),
            )),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let renamed = Plan::project(
        source,
        (0..2)
            .map(|n| Projection {
                id: FieldId(3 + n),
                name: format!("p{n}"),
                expr: Expr::Column(FieldId(1 + n)),
            })
            .collect(),
    )
    .unwrap();
    if right_filtered {
        Plan::inner_join(
            renamed,
            filtered,
            vec![(FieldId(3), FieldId(if different_keys { 2 } else { 1 }))],
        )
        .unwrap()
    } else {
        Plan::inner_join(
            filtered,
            renamed,
            vec![(FieldId(1), FieldId(if different_keys { 4 } else { 3 }))],
        )
        .unwrap()
    }
}
fn snapshot(rows: &Snapshot) -> Bag {
    let mut bag = Bag::new();
    for (r, n) in rows {
        *bag.entry(*r).or_default() += i64::from(*n);
    }
    bag
}
fn changes(old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut diff = new.clone();
    for (r, n) in old {
        *diff.entry(*r).or_default() -= n;
    }
    diff.into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(r, n)| (row(r), n))
        .collect()
}
fn expected(source: &Bag, right_filtered: bool, different_keys: bool) -> Output {
    let mut out = Output::new();
    for (&a, &an) in source {
        for (&b, &bn) in source {
            let rhs = if different_keys { b.1 } else { b.0 };
            let pred = if right_filtered { b.1 } else { a.1 };
            if a.0.is_some() && a.0 == rhs && pred.is_some_and(|n| n > -1) {
                out.insert((a, b), an * bn);
            }
        }
    }
    out
}
fn strategy() -> impl Strategy<Value = History> {
    let raw = (proptest::option::of(0i8..3), proptest::option::of(-2i8..4));
    proptest::collection::vec(proptest::collection::vec((raw, 1u8..4), 0..6), 0..7)
}
fn config() -> Config {
    Config {
        cases: 96,
        rng_seed: RngSeed::Fixed(0x1450_0301),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 1024,
        ..Config::default()
    }
}
fn run(
    history: &History,
    right_filtered: bool,
    different_keys: bool,
    coverage: &Cell<[bool; 10]>,
) -> Result<(), TestCaseError> {
    let p = plan(right_filtered, different_keys);
    let mut engine = JoinEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 128,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let (mut source, mut output) = (Bag::new(), Output::new());
    for (i, rows) in history.iter().enumerate() {
        let next = snapshot(rows);
        let delta = changes(&source, &next);
        let mut seen = coverage.get();
        seen[0] |= rows.iter().any(|(r, _)| r.0.is_none());
        seen[1] |= rows.iter().any(|(r, _)| r.1.is_none());
        seen[2] |= rows.iter().any(|(r, _)| r.1.is_some_and(|v| v < 0));
        seen[3] |= rows.iter().any(|(_, n)| *n > 1);
        seen[4] |= source.iter().any(|(r, n)| next.get(r).unwrap_or(&0) < n);
        seen[5] |= delta.len() > 1;
        seen[6 + usize::from(right_filtered) * 2 + usize::from(different_keys)] |=
            !expected(&next, right_filtered, different_keys).is_empty();
        coverage.set(seen);
        let epoch = Epoch(i as u64);
        let mut bad = delta.clone();
        bad.push((row((Some(99), Some(1))), -1));
        prop_assert_eq!(
            engine.apply_self(epoch, &bad),
            Err(Error::InvalidMultiplicity)
        );
        prop_assert_eq!(engine.epoch(), epoch);
        let result = engine.apply_self(epoch, &delta).unwrap();
        for (r, n) in result {
            *output.entry(pair(r)).or_default() += n;
        }
        output.retain(|_, n| *n != 0);
        source = next;
        let wanted = expected(&source, right_filtered, different_keys);
        prop_assert_eq!(&output, &wanted);
        let sources = Sources::from([(
            RelationId(1),
            source.iter().map(|(r, n)| (row(*r), *n)).collect(),
        )]);
        let batch: Output = evaluate(
            &p,
            &sources,
            ReferenceLimits {
                work: 100_000_000,
                rows: 10_000,
                bytes: 10_000_000,
            },
        )
        .unwrap()
        .into_iter()
        .map(|(r, n)| (pair(&r), n))
        .collect();
        prop_assert_eq!(&batch, &wanted);
    }
    // An unmatched NULL key still evaluates the selected role's predicate.
    let epoch = Epoch(history.len() as u64);
    let bad = Row::new(&schema(), vec![Value::Null, Value::BigInt(i64::MAX)]).unwrap();
    prop_assert_eq!(
        engine.apply_self(epoch, &vec![(bad.clone(), 1)]),
        Err(Error::Overflow)
    );
    prop_assert_eq!(engine.epoch(), epoch);
    prop_assert_eq!(
        engine.apply_self(epoch, &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    prop_assert!(engine.apply_self(epoch, &vec![]).unwrap().is_empty());
    Ok(())
}
#[test]
fn generated_filtered_self_join_histories_match_every_cut_and_retry() {
    let coverage = Cell::new([false; 10]);
    TestRunner::new(config())
        .run(&strategy(), |h| {
            for right_filtered in [false, true] {
                for different_keys in [false, true] {
                    run(&h, right_filtered, different_keys, &coverage)?;
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(coverage.get(), [true; 10]);
}

#[test]
fn minimized_right_role_preflight_history_replays() {
    // The isolated production preflight mutant shrank to an empty prior history.
    run(&vec![], true, false, &Cell::new([false; 10])).unwrap();
}
