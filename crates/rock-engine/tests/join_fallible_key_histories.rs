//! P1.5: fallible computed join keys and source validation histories.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::{cell::Cell, collections::BTreeMap};
fn schema(id: u64) -> Schema {
    Schema::new(
        (id..id + 3)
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
type Raw = (u8, Option<i8>, Option<i8>);
type Snapshot = Vec<(Raw, u8)>;
type Bag = BTreeMap<Raw, i64>;
type History = Vec<(Snapshot, Snapshot, bool)>;
fn row(s: &Schema, (key, value, gate): Raw) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(i64::from(key)),
            value.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
            gate.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
        ],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn filter(input: Plan, field: u64) -> Plan {
    Plan::filter(
        input,
        Expr::Greater(Box::new(Expr::Column(FieldId(field))), Box::new(lit(0))),
    )
    .unwrap()
}
fn project(input: Plan, id: u64, alias: u64) -> Plan {
    let mut v: Vec<_> = (0..3)
        .map(|n| Projection {
            id: FieldId(alias + n),
            name: format!("p{n}"),
            expr: Expr::Column(FieldId(id + n)),
        })
        .collect();
    v.push(Projection {
        id: FieldId(alias + 3),
        name: "plus".into(),
        expr: Expr::Add(Box::new(Expr::Column(FieldId(id + 1))), Box::new(lit(1))),
    });
    Plan::project(input, v).unwrap()
}
fn input(id: u64, relation: u64, alias: u64, filter_above: bool) -> Plan {
    let src = Plan::source(RelationId(relation), schema(id));
    if filter_above {
        filter(project(src, id, alias), alias + 2)
    } else {
        project(filter(src, id + 2), id, alias)
    }
}
fn plan(left_above: bool, right_above: bool) -> Plan {
    Plan::inner_join(
        input(1, 1, 11, left_above),
        input(4, 2, 21, right_above),
        vec![(FieldId(14), FieldId(24))],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 64,
        bytes: 20_000_000,
        work: 100_000_000,
    }
}
fn snapshot(rows: &Snapshot) -> Bag {
    let mut bag = Bag::new();
    for (r, w) in rows {
        *bag.entry(*r).or_default() += i64::from(*w);
    }
    bag
}
fn changes(s: &Schema, old: &Bag, next: &Bag) -> Vec<(Row, i64)> {
    let mut delta = next.clone();
    for (r, w) in old {
        *delta.entry(*r).or_default() -= w;
    }
    delta
        .into_iter()
        .filter(|(_, w)| *w != 0)
        .map(|(r, w)| (row(s, r), w))
        .collect()
}
fn expected(p: &Plan, left: &Bag, right: &Bag) -> BTreeMap<Row, i64> {
    let mut out = BTreeMap::new();
    for (&a, &aw) in left {
        for (&b, &bw) in right {
            let (Some(av), Some(bv)) = (a.1, b.1) else {
                continue;
            };
            if av != bv || !a.2.is_some_and(|v| v > 0) || !b.2.is_some_and(|v| v > 0) {
                continue;
            }
            let values = vec![
                Value::BigInt(i64::from(a.0)),
                Value::BigInt(i64::from(av)),
                a.2.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
                Value::BigInt(i64::from(av) + 1),
                Value::BigInt(i64::from(b.0)),
                Value::BigInt(i64::from(bv)),
                b.2.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
                Value::BigInt(i64::from(bv) + 1),
            ];
            out.insert(Row::new(p.schema(), values).unwrap(), aw * bw);
        }
    }
    out
}
fn run(h: &History, la: bool, ra: bool, coverage: &Cell<[bool; 8]>) -> Result<(), TestCaseError> {
    let p = plan(la, ra);
    let (ls, rs) = (schema(1), schema(4));
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let (mut left, mut right, mut actual) = (Bag::new(), Bag::new(), BTreeMap::<Row, i64>::new());
    for (i, (l, r, invalid_left)) in h.iter().enumerate() {
        let (nl, nr) = (snapshot(l), snapshot(r));
        let (lc, rc) = (changes(&ls, &left, &nl), changes(&rs, &right, &nr));
        let mut seen = coverage.get();
        seen[usize::from(*invalid_left)] = true;
        seen[2] |= l
            .iter()
            .chain(r)
            .any(|((_, v, g), _)| v.is_none() || g.is_none());
        seen[3] |= l
            .iter()
            .chain(r)
            .any(|((_, _, g), _)| g.is_some_and(|v| v <= 0));
        seen[4] |= l.iter().chain(r).any(|(_, w)| *w > 1);
        seen[5] |= left.iter().any(|(r, w)| nl.get(r).unwrap_or(&0) < w)
            || right.iter().any(|(r, w)| nr.get(r).unwrap_or(&0) < w);
        seen[6] |= !lc.is_empty() && !rc.is_empty();
        seen[7] |= nl.keys().any(|a| {
            nl.keys().any(|b| {
                a != b
                    && a.1.is_some()
                    && a.1 == b.1
                    && a.2.is_some_and(|v| v > 0)
                    && b.2.is_some_and(|v| v > 0)
                    && nr.keys().any(|r| r.1 == a.1 && r.2.is_some_and(|v| v > 0))
            })
        });
        coverage.set(seen);
        let e = Epoch(i as u64);
        let mut bl = lc.clone();
        let mut br = rc.clone();
        let overflow = |s: &Schema| {
            Row::new(
                s,
                vec![Value::BigInt(98), Value::BigInt(i64::MAX), Value::BigInt(1)],
            )
            .unwrap()
        };
        if *invalid_left {
            bl.push((row(&ls, (99, Some(1), Some(1))), -1));
            br.push((overflow(&rs), 1));
        } else {
            br.push((row(&rs, (99, Some(1), Some(1))), -1));
            bl.push((overflow(&ls), 1));
        }
        prop_assert_eq!(engine.apply(e, &bl, &br), Err(Error::InvalidMultiplicity));
        prop_assert_eq!(engine.epoch(), e);
        for (r, w) in engine.apply(e, &lc, &rc).unwrap() {
            *actual.entry(r.clone()).or_default() += w;
        }
        actual.retain(|_, w| *w != 0);
        left = nl;
        right = nr;
        let want = expected(&p, &left, &right);
        prop_assert_eq!(&actual, &want);
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (row(&ls, *r), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (row(&rs, *r), *w)).collect(),
            ),
        ]);
        prop_assert_eq!(
            evaluate(
                &p,
                &sources,
                ReferenceLimits {
                    rows: 10_000,
                    bytes: 20_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            want
        );
    }
    Ok(())
}
#[test]
fn generated_fallible_key_histories() {
    let raw = (
        0u8..3,
        proptest::option::of(-1i8..4),
        proptest::option::of(-1i8..3),
    );
    let item = (raw, 1u8..4);
    // Generate a matched derived-key collision after the variable-length prefix.
    // The key value and invalid-input role remain shrinkable.
    let strategy = (
        proptest::collection::vec(
            (
                proptest::collection::vec(item.clone(), 0..6),
                proptest::collection::vec(item, 0..6),
                any::<bool>(),
            ),
            0..7,
        ),
        -1i8..4,
        any::<bool>(),
    )
        .prop_map(|(mut history, value, invalid_left)| {
            history.push((
                vec![
                    ((0, Some(value), Some(1)), 1),
                    ((1, Some(value), Some(1)), 1),
                ],
                vec![((2, Some(value), Some(1)), 1)],
                invalid_left,
            ));
            history
        });
    let cfg = Config {
        cases: 128,
        rng_seed: RngSeed::Fixed(0x1450_0314),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 2048,
        ..Config::default()
    };
    let seen = Cell::new([false; 8]);
    TestRunner::new(cfg)
        .run(&strategy, |h| {
            for la in [false, true] {
                for ra in [false, true] {
                    run(&h, la, ra, &seen)?;
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(seen.get(), [true; 8]);
}

#[test]
fn minimized_eager_overflow_mutant_replays() {
    // The eager-overflow mutant shrank to the mandatory generated collision cut.
    let h = vec![(
        vec![((0, Some(0), Some(1)), 1), ((1, Some(0), Some(1)), 1)],
        vec![((2, Some(0), Some(1)), 1)],
        false,
    )];
    run(&h, false, false, &Cell::new([false; 8])).unwrap();
}
