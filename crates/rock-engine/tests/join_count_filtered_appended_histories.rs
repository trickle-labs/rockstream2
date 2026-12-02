//! P1.5: generated filtered appended-input join COUNT histories.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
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
        vec![(FieldId(11), FieldId(21))],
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
fn aggregate(la: bool, ra: bool, grouped: bool, column: bool, post: bool) -> Plan {
    let join = plan(la, ra);
    let input = if post { filter(join, 12) } else { join };
    Plan::count(
        input,
        if grouped { vec![FieldId(14)] } else { vec![] },
        column.then(|| {
            if post {
                Expr::Add(Box::new(Expr::Column(FieldId(22))), Box::new(lit(1)))
            } else {
                Expr::Column(FieldId(24))
            }
        }),
        FieldId(30),
        "n".into(),
    )
    .unwrap()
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
fn expected(
    p: &Plan,
    l: &Bag,
    r: &Bag,
    grouped: bool,
    column: bool,
    post: bool,
) -> BTreeMap<Row, i64> {
    let mut groups = BTreeMap::<Option<i64>, i64>::new();
    for (&(lk, lv, lg), &lw) in l {
        for (&(rk, rv, rg), &rw) in r {
            if lk != rk
                || !lg.is_some_and(|v| v > 0)
                || !rg.is_some_and(|v| v > 0)
                || (post && !lv.is_some_and(|v| v > 0))
            {
                continue;
            }
            let group = if grouped {
                lv.map(|v| i64::from(v) + 1)
            } else {
                None
            };
            let count = groups.entry(group).or_default();
            if !column || rv.is_some() {
                *count += lw * rw;
            }
        }
    }
    if !grouped {
        groups.entry(None).or_default();
    }
    groups
        .into_iter()
        .map(|(group, n)| {
            let mut vals = Vec::new();
            if grouped {
                vals.push(group.map_or(Value::Null, Value::BigInt));
            }
            vals.push(Value::BigInt(n));
            (Row::new(p.schema(), vals).unwrap(), 1)
        })
        .collect()
}
fn output_bag(changes: &[(Row, i64)]) -> BTreeMap<Row, i64> {
    let mut bag = BTreeMap::new();
    for (row, weight) in changes {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    bag
}
fn run(
    h: &History,
    la: bool,
    ra: bool,
    grouped: bool,
    column: bool,
    post: bool,
    seen: &Cell<[bool; 10]>,
) -> Result<(), TestCaseError> {
    let p = aggregate(la, ra, grouped, column, post);
    let (ls, rs) = (schema(1), schema(4));
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let (mut left, mut right) = (Bag::new(), Bag::new());
    let mut actual = output_bag(engine.output());
    prop_assert_eq!(&actual, &expected(&p, &left, &right, grouped, column, post));
    prop_assert_eq!(
        &actual,
        &evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
            ReferenceLimits {
                rows: 10_000,
                bytes: 20_000_000,
                work: 100_000_000
            },
        )
        .unwrap()
    );
    for (i, (l, r, invalid_left)) in h.iter().enumerate() {
        let (nl, nr) = (snapshot(l), snapshot(r));
        let (lc, rc) = (changes(&ls, &left, &nl), changes(&rs, &right, &nr));
        let mut coverage = seen.get();
        coverage[usize::from(*invalid_left)] = true;
        coverage[2] |= l
            .iter()
            .chain(r)
            .any(|((_, v, g), _)| v.is_none() || g.is_none());
        coverage[3] |= l
            .iter()
            .chain(r)
            .any(|((_, _, g), _)| g.is_some_and(|v| v <= 0));
        coverage[4] |= l.iter().chain(r).any(|(_, w)| *w > 1);
        coverage[5] |= left.iter().any(|(r, w)| nl.get(r).unwrap_or(&0) < w)
            || right.iter().any(|(r, w)| nr.get(r).unwrap_or(&0) < w);
        coverage[6] |= !lc.is_empty() && !rc.is_empty();
        coverage[7] |= grouped && !expected(&p, &nl, &nr, grouped, column, post).is_empty();
        if post {
            for &(lk, lv, lg) in nl.keys() {
                for &(rk, rv, rg) in nr.keys() {
                    if lk == rk && lg.is_some_and(|v| v > 0) && rg.is_some_and(|v| v > 0) {
                        coverage[8] |= lv.is_some_and(|v| v > 0) && rv.is_none();
                        coverage[9] |= !lv.is_some_and(|v| v > 0);
                    }
                }
            }
        }
        seen.set(coverage);
        let (mut bl, mut br) = (lc.clone(), rc.clone());
        if *invalid_left {
            bl.push((row(&ls, (99, Some(1), Some(1))), -1));
        } else {
            br.push((row(&rs, (99, Some(1), Some(1))), -1));
        }
        let e = Epoch(i as u64);
        let previous = engine.output().to_vec();
        prop_assert_eq!(engine.apply(e, &bl, &br), Err(Error::InvalidMultiplicity));
        prop_assert_eq!(engine.epoch(), e);
        prop_assert_eq!(engine.output(), previous);
        for (r, w) in engine.apply(e, &lc, &rc).unwrap() {
            *actual.entry(r.clone()).or_default() += w;
        }
        actual.retain(|_, w| *w != 0);
        left = nl;
        right = nr;
        let wanted = expected(&p, &left, &right, grouped, column, post);
        prop_assert_eq!(&actual, &wanted);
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
            wanted
        );
    }
    // Two legal per-pair join weights exceed i64 only after their COUNT is combined.
    let w = 3_037_000_499i64;
    let la = vec![
        (row(&ls, (90, Some(1), Some(1))), w),
        (row(&ls, (91, Some(1), Some(1))), w),
    ];
    let ra = vec![
        (row(&rs, (90, Some(1), Some(1))), w),
        (row(&rs, (91, Some(1), Some(1))), w),
    ];
    let e = Epoch(h.len() as u64);
    let prior = engine.output().to_vec();
    prop_assert_eq!(engine.apply(e, &la, &ra), Err(Error::Overflow));
    prop_assert_eq!(engine.epoch(), e);
    prop_assert_eq!(engine.output(), prior);
    prop_assert_eq!(
        engine.apply(e, &vec![(la[0].0.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    prop_assert_eq!(
        engine.apply(e, &vec![], &vec![(ra[0].0.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    prop_assert!(engine.apply(e, &vec![], &vec![]).unwrap().is_empty());
    Ok(())
}
#[test]
fn generated_filtered_appended_count_histories() {
    let raw = (
        0u8..3,
        proptest::option::of(-1i8..4),
        proptest::option::of(-1i8..3),
    );
    let item = (raw, 1u8..4);
    let strategy = proptest::collection::vec(
        (
            proptest::collection::vec(item.clone(), 0..6),
            proptest::collection::vec(item, 0..6),
            any::<bool>(),
        ),
        0..7,
    );
    let cfg = Config {
        cases: 128,
        rng_seed: RngSeed::Fixed(0x1450_0310),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 2048,
        ..Config::default()
    };
    let seen = Cell::new([false; 10]);
    TestRunner::new(cfg)
        .run(&strategy, |h| {
            for la in [false, true] {
                for ra in [false, true] {
                    for grouped in [false, true] {
                        for column in [false, true] {
                            for post in [false, true] {
                                run(&h, la, ra, grouped, column, post, &seen)?;
                            }
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(seen.get(), [true; 10]);
}

#[test]
fn minimized_null_count_mutant_replays() {
    // The production NULL-counting mutant shrank to this complete cut.
    let h = vec![(
        vec![((2, None, Some(1)), 1)],
        vec![((2, None, Some(1)), 1)],
        false,
    )];
    run(
        &h,
        false,
        false,
        false,
        true,
        false,
        &Cell::new([false; 10]),
    )
    .unwrap();
}

#[test]
fn initial_output_duplicate_is_detected() {
    let p = aggregate(false, false, false, true, true);
    let engine = JoinCountEngine::new(&p, limits()).unwrap();
    let wanted = expected(&p, &Bag::new(), &Bag::new(), false, true, true);
    assert_eq!(output_bag(engine.output()), wanted);
    let mut duplicate = engine.output().to_vec();
    duplicate.extend_from_slice(engine.output());
    assert_ne!(output_bag(&duplicate), wanted);
}
