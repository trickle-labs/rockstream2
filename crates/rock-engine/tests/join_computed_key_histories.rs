//! P1.5: total computed-key join histories with source identity.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::{cell::Cell, collections::BTreeMap};

type Raw = (Option<u8>, Option<i8>);
type Snapshot = Vec<(Raw, u8)>;
type Bag = BTreeMap<Raw, i64>;
type Output = BTreeMap<Row, i64>;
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
fn plan() -> Plan {
    let input = |relation, id, alias, threshold| {
        let src = Plan::source(RelationId(relation), schema(id));
        Plan::project(
            src,
            vec![
                Projection {
                    id: FieldId(alias),
                    name: "key".into(),
                    expr: Expr::Column(FieldId(id)),
                },
                Projection {
                    id: FieldId(alias + 1),
                    name: "value".into(),
                    expr: Expr::Column(FieldId(id + 1)),
                },
                Projection {
                    id: FieldId(alias + 2),
                    name: "derived".into(),
                    expr: Expr::Greater(
                        Box::new(Expr::Column(FieldId(id + 1))),
                        Box::new(Expr::Literal {
                            value: Value::BigInt(threshold),
                            data_type: LogicalType::BigInt,
                        }),
                    ),
                },
            ],
        )
        .unwrap()
    };
    Plan::inner_join(
        input(1, 1, 11, 0),
        input(2, 3, 21, 1),
        vec![(FieldId(13), FieldId(23))],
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
fn expected(p: &Plan, left: &Bag, right: &Bag) -> Output {
    let mut out = Output::new();
    for (&a, &an) in left {
        for (&b, &bn) in right {
            let (Some(av), Some(bv)) = (a.1, b.1) else {
                continue;
            };
            let (af, bf) = (av > 0, bv > 1);
            if af == bf {
                let vals = vec![
                    a.0.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
                    Value::BigInt(i64::from(av)),
                    Value::Boolean(af),
                    b.0.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
                    Value::BigInt(i64::from(bv)),
                    Value::Boolean(bf),
                ];
                out.insert(Row::new(p.schema(), vals).unwrap(), an * bn);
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
        rng_seed: RngSeed::Fixed(0x1450_0311),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 1024,
        ..Config::default()
    }
}
fn run(p: &Plan, history: &History, coverage: &Cell<[bool; 9]>) -> Result<(), TestCaseError> {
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
        if *invalid_left {
            seen[7] |= left.keys().any(|r| r.1.is_some_and(|v| v > 0));
        } else {
            seen[8] |= right.keys().any(|r| r.1.is_some_and(|v| v > 1));
        }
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
            *output.entry(r.clone()).or_default() += n;
        }
        output.retain(|_, n| *n != 0);
        left = next_l;
        right = next_r;
        let wanted = expected(p, &left, &right);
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
        .unwrap();
        prop_assert_eq!(&batch, &wanted);
    }
    Ok(())
}
#[test]
fn generated_computed_key_join_histories() {
    let coverage = Cell::new([false; 9]);
    let collision = Cell::new(false);
    let nonempty = Cell::new(false);
    let p = plan();
    TestRunner::new(config())
        .run(&strategy(), |h| {
            for (l, r, _) in &h {
                let lb = snapshot(l);
                let rb = snapshot(r);
                nonempty.set(nonempty.get() || !expected(&p, &lb, &rb).is_empty());
                collision.set(
                    collision.get()
                        || lb.keys().any(|a| {
                            lb.keys().any(|b| {
                                a != b
                                    && a.1.is_some()
                                    && b.1.is_some()
                                    && a.1.map(|v| v > 0) == b.1.map(|v| v > 0)
                                    && rb.keys().any(|r| r.1.map(|v| v > 1) == a.1.map(|v| v > 0))
                            })
                        }),
                );
            }
            run(&p, &h, &coverage)
        })
        .unwrap();
    assert_eq!(coverage.get(), [true; 9]);
    assert!(collision.get());
    assert!(nonempty.get());
}

#[test]
fn minimized_constant_key_mutant_replays() {
    // The computed-key replacement mutant shrank to this NULL-key cut.
    let history = vec![(vec![((None, None), 1)], vec![((None, None), 1)], false)];
    run(&plan(), &history, &Cell::new([false; 9])).unwrap();
}
