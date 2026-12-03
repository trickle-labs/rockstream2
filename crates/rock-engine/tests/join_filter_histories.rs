//! P1.5: distinct-source input filters across complete shrinking join histories.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::{cell::Cell, collections::BTreeMap};

type Raw = (Option<u8>, Option<i8>);
type Snapshot = Vec<(Raw, u8)>;
type Bag = BTreeMap<Raw, i64>;
type Output = BTreeMap<(Raw, Raw), i64>;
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
fn row(schema: &Schema, (key, value): Raw) -> Row {
    Row::new(
        schema,
        vec![
            key.map_or(Value::Null, |x| Value::BigInt(i64::from(x))),
            value.map_or(Value::Null, |x| Value::BigInt(i64::from(x))),
        ],
    )
    .unwrap()
}
fn raw_pair(row: &Row) -> (Raw, Raw) {
    let [a, b, c, d] = row.values() else {
        panic!("unexpected joined row")
    };
    let key = |v: &Value| match v {
        Value::Null => None,
        Value::BigInt(x) => Some(u8::try_from(*x).unwrap()),
        _ => panic!("unexpected key"),
    };
    let val = |v: &Value| match v {
        Value::Null => None,
        Value::BigInt(x) => Some(i8::try_from(*x).unwrap()),
        _ => panic!("unexpected value"),
    };
    ((key(a), val(b)), (key(c), val(d)))
}
fn plan() -> Plan {
    let input = |relation, id, threshold| {
        let src = Plan::source(RelationId(relation), schema(id));
        Plan::filter(
            src,
            Expr::Greater(
                Box::new(Expr::Column(FieldId(id + 1))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(threshold),
                    data_type: LogicalType::BigInt,
                }),
            ),
        )
        .unwrap()
    };
    Plan::inner_join(
        input(1, 1, 0),
        input(2, 3, 1),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
fn snapshot(raw: &Snapshot) -> Bag {
    let mut bag = Bag::new();
    for (r, n) in raw {
        *bag.entry(*r).or_default() += i64::from(*n);
    }
    bag
}
fn changes(schema: &Schema, old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut diff = new.clone();
    for (key, n) in old {
        *diff.entry(*key).or_default() -= n;
    }
    diff.into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(r, n)| (row(schema, r), n))
        .collect()
}
fn expected(left: &Bag, right: &Bag) -> Output {
    let mut out = Output::new();
    for (&a, &an) in left {
        for (&b, &bn) in right {
            if a.0.is_some()
                && a.0 == b.0
                && a.1.is_some_and(|x| x > 0)
                && b.1.is_some_and(|x| x > 1)
            {
                out.insert((a, b), an * bn);
            }
        }
    }
    out
}
fn strategy() -> impl Strategy<Value = History> {
    let row = (proptest::option::of(0u8..3), proptest::option::of(-1i8..4));
    let item = (row, 1u8..4);
    proptest::collection::vec(
        (
            proptest::collection::vec(item.clone(), 0..6),
            proptest::collection::vec(item, 0..6),
            any::<bool>(),
        ),
        0..7,
    )
}
fn config() -> Config {
    Config {
        cases: 128,
        rng_seed: RngSeed::Fixed(0x1450_0201),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 1024,
        ..Config::default()
    }
}
fn run(p: &Plan, history: &History, coverage: &Cell<[bool; 7]>) -> Result<(), TestCaseError> {
    let (ls, rs) = (schema(1), schema(3));
    let mut engine = JoinEngine::new(
        p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 128,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let (mut left, mut right, mut output) = (Bag::new(), Bag::new(), Output::new());
    for (i, (l, r, invalid_left)) in history.iter().enumerate() {
        let (next_l, next_r) = (snapshot(l), snapshot(r));
        let (lc, rc) = (changes(&ls, &left, &next_l), changes(&rs, &right, &next_r));
        let mut seen = coverage.get();
        seen[usize::from(*invalid_left)] = true;
        seen[2] |= l
            .iter()
            .chain(r)
            .any(|(row, _)| row.0.is_none() || row.1.is_none());
        seen[3] |= l
            .iter()
            .chain(r)
            .any(|(row, _)| row.1.is_some_and(|v| v <= 0));
        seen[4] |= l.iter().chain(r).any(|(_, n)| *n > 1);
        seen[5] |= left
            .iter()
            .any(|(row, n)| next_l.get(row).unwrap_or(&0) < n)
            || right
                .iter()
                .any(|(row, n)| next_r.get(row).unwrap_or(&0) < n);
        seen[6] |= !lc.is_empty() && !rc.is_empty();
        coverage.set(seen);
        let epoch = Epoch(i as u64);
        let (mut bad_l, mut bad_r) = (lc.clone(), rc.clone());
        if *invalid_left {
            bad_l.push((row(&ls, (Some(99), Some(2))), -1));
        } else {
            bad_r.push((row(&rs, (Some(99), Some(2))), -1));
        }
        prop_assert_eq!(
            engine.apply(epoch, &bad_l, &bad_r),
            Err(Error::InvalidMultiplicity)
        );
        prop_assert_eq!(engine.epoch(), epoch);
        let delta = engine.apply(epoch, &lc, &rc).unwrap();
        for (r, n) in delta {
            *output.entry(raw_pair(r)).or_default() += n;
        }
        output.retain(|_, n| *n != 0);
        left = next_l;
        right = next_r;
        let wanted = expected(&left, &right);
        prop_assert_eq!(&output, &wanted);
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, n)| (row(&ls, *r), *n)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, n)| (row(&rs, *r), *n)).collect(),
            ),
        ]);
        let batch: Output = evaluate(
            p,
            &sources,
            ReferenceLimits {
                work: 100_000_000,
                rows: 10_000,
                bytes: 10_000_000,
            },
        )
        .unwrap()
        .into_iter()
        .map(|(r, n)| (raw_pair(&r), n))
        .collect();
        prop_assert_eq!(&batch, &wanted);
    }
    Ok(())
}
#[test]
fn generated_filtered_join_histories_match_every_cut_and_retry() {
    let coverage = Cell::new([false; 7]);
    TestRunner::new(config())
        .run(&strategy(), |h| run(&plan(), &h, &coverage))
        .unwrap();
    assert_eq!(coverage.get(), [true; 7]);
}

#[test]
fn minimized_bypassed_filter_histories_replay() {
    let cases = [(0, None, None), (2, None, Some(2)), (0, Some(1), None)];
    for (key, left, right) in cases {
        let h = vec![(
            vec![((Some(key), left), 1)],
            vec![((Some(key), right), 1)],
            false,
        )];
        run(&plan(), &h, &Cell::new([false; 7])).unwrap();
    }
}

fn renamed_filter_plan(left_filter_above: bool) -> Plan {
    let input = |relation, original, renamed, threshold, filter_above| {
        let src = Plan::source(RelationId(relation), schema(original));
        let rename = |input| {
            Plan::project(
                input,
                (0..2)
                    .map(|n| Projection {
                        id: FieldId(renamed + n),
                        name: format!("alias{n}"),
                        expr: Expr::Column(FieldId(original + n)),
                    })
                    .collect(),
            )
            .unwrap()
        };
        let filter = |input, id| {
            Plan::filter(
                input,
                Expr::Greater(
                    Box::new(Expr::Column(FieldId(id))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(threshold),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            )
            .unwrap()
        };
        if filter_above {
            filter(rename(src), renamed + 1)
        } else {
            rename(filter(src, original + 1))
        }
    };
    Plan::inner_join(
        input(1, 1, 11, 0, left_filter_above),
        input(2, 3, 13, 1, !left_filter_above),
        vec![(FieldId(11), FieldId(13))],
    )
    .unwrap()
}

#[test]
fn generated_histories_cover_filtered_input_rename_orders() {
    let coverage = Cell::new([false; 7]);
    let nonempty = Cell::new(false);
    TestRunner::new(Config {
        rng_seed: RngSeed::Fixed(0x1450_0202),
        ..config()
    })
    .run(&strategy(), |h| {
        for (l, r, _) in &h {
            nonempty.set(nonempty.get() || !expected(&snapshot(l), &snapshot(r)).is_empty());
        }
        for above in [false, true] {
            run(&renamed_filter_plan(above), &h, &coverage)?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(coverage.get(), [true; 7]);
    assert!(nonempty.get());
}

fn replay_filter_under_rename(left: Option<i8>, right: Option<i8>, left_filter_above: bool) {
    let history = vec![(
        vec![((Some(0), left), 1)],
        vec![((Some(0), right), 1)],
        false,
    )];
    run(
        &renamed_filter_plan(left_filter_above),
        &history,
        &Cell::new([false; 7]),
    )
    .unwrap();
}

#[test]
fn minimized_left_filter_under_rename_replays() {
    replay_filter_under_rename(None, Some(2), false);
}

#[test]
fn minimized_right_filter_under_rename_replays() {
    replay_filter_under_rename(Some(1), None, true);
}
