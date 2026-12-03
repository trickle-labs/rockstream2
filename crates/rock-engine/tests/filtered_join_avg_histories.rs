//! Small independent snapshot histories for filtered joined AVG representations.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgRow, Error, JoinAvgEngine, Limits};
use std::collections::BTreeMap;

type Key = (Option<i8>, Option<i8>);
type Snapshot = Vec<(Option<i8>, Option<i8>, u8)>;
type Source = BTreeMap<Key, i64>;
type History = Vec<(Snapshot, Snapshot, bool)>;
type Numeric = Option<(i128, i16)>;
fn schema(left: bool) -> Schema {
    let ty = if left {
        LogicalType::BigInt
    } else {
        LogicalType::Decimal(DecimalType::new(8, 0).unwrap())
    };
    let start = if left { 1 } else { 3 };
    Schema::new(vec![
        Field {
            id: FieldId(start),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(start + 1),
            name: "value".into(),
            data_type: ty,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(left: bool, (k, v): Key) -> Row {
    let s = schema(left);
    Row::new(
        &s,
        vec![
            k.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
            v.map_or(Value::Null, |v| {
                if left {
                    Value::BigInt(i64::from(v))
                } else {
                    Value::Decimal(
                        Decimal::new(DecimalType::new(8, 0).unwrap(), i128::from(v)).unwrap(),
                    )
                }
            }),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool) -> Plan {
    let j = Plan::inner_join(
        Plan::source(RelationId(1), schema(true)),
        Plan::source(RelationId(2), schema(false)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(
        j,
        Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let agg = Plan::ordered_aggregates(
        filtered,
        if grouped { vec![FieldId(1)] } else { vec![] },
        vec![AggregateSlot::AvgDecimal {
            field: FieldId(4),
            id: FieldId(5),
            name: "avg".into(),
        }],
    )
    .unwrap();
    if grouped {
        Plan::project(
            agg,
            vec![Projection {
                id: FieldId(6),
                name: "avg".into(),
                expr: Expr::Column(FieldId(5)),
            }],
        )
        .unwrap()
    } else {
        agg
    }
}
fn snapshot(rows: &Snapshot) -> Source {
    let mut s = Source::new();
    for &(k, v, n) in rows {
        *s.entry((k, v)).or_default() += i64::from(n);
    }
    s
}
fn changes(left: bool, old: &Source, new: &Source) -> Vec<(Row, i64)> {
    let mut d = new.clone();
    for (&k, &n) in old {
        *d.entry(k).or_default() -= n;
    }
    d.into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(k, n)| (row(left, k), n))
        .collect()
}
fn numeric(values: &[Value]) -> Numeric {
    match &values[0] {
        Value::Null => None,
        Value::Numeric(v) => Some((v.try_coefficient().unwrap().to_i128().unwrap(), v.scale())),
        _ => panic!("unexpected AVG"),
    }
}
fn raw(left: &Source, right: &Source, grouped: bool) -> BTreeMap<Numeric, i64> {
    let mut groups = BTreeMap::<Option<i8>, (i128, i128)>::new();
    for (&(lk, flag), &lw) in left {
        for (&(rk, v), &rw) in right {
            if lk.is_some() && lk == rk && flag.is_some_and(|n| n > 0) {
                let state = groups.entry(if grouped { lk } else { None }).or_default();
                if let Some(v) = v {
                    state.0 += i128::from(v) * i128::from(lw) * i128::from(rw);
                    state.1 += i128::from(lw) * i128::from(rw);
                }
            }
        }
    }
    if !grouped && groups.is_empty() {
        groups.insert(None, (0, 0));
    }
    let mut bag = BTreeMap::new();
    for (_, (sum, count)) in groups {
        let val = if count == 0 {
            None
        } else {
            // These generated sums and supports are <10,000: the first base-10000
            // digits determine scale 20 when |sum| <= count, otherwise 16.
            assert!(sum.abs() < 10_000 && count < 10_000);
            let scale: i16 = if sum.abs() <= count { 20 } else { 16 };
            let num = sum.abs() * 10i128.pow(scale as u32);
            let rounded = num / count + i128::from(num % count >= (count + 1) / 2);
            Some((if sum < 0 { -rounded } else { rounded }, scale))
        };
        *bag.entry(val).or_default() += 1;
    }
    bag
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
fn run(history: &History, grouped: bool, drop_first: bool) -> Result<(), TestCaseError> {
    let p = plan(grouped);
    let mut engine = JoinAvgEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 64,
            bytes: 100_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    for (r, w) in engine.output().iter() {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    let (mut left, mut right) = (Source::new(), Source::new());
    let initial = bag
        .iter()
        .map(|(r, w)| (numeric(r.values()), *w))
        .collect::<BTreeMap<_, _>>();
    prop_assert_eq!(initial, raw(&left, &right, grouped));
    for (cut, (l, r, reject)) in history.iter().enumerate() {
        let (nl, nr) = (snapshot(l), snapshot(r));
        let (dl, dr) = (changes(true, &left, &nl), changes(false, &right, &nr));
        let epoch = Epoch(cut as u64);
        if *reject {
            let before = engine
                .output()
                .iter()
                .map(|(r, w)| (r.to_owned(), w))
                .collect::<Vec<_>>();
            let mut bad = dl.clone();
            bad.push((row(true, (Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply(epoch, &bad, &dr).err(),
                Some(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(
                engine
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>(),
                before.clone()
            );
            let mut bad = dr.clone();
            bad.push((row(false, (Some(100), Some(100))), -1));
            prop_assert_eq!(
                engine.apply(epoch, &dl, &bad).err(),
                Some(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(
                engine
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>(),
                before
            );
        }
        for (index, (r, w)) in engine.apply(epoch, &dl, &dr).unwrap().iter().enumerate() {
            if !(drop_first && index == 0) {
                *bag.entry(r.to_owned()).or_default() += w;
            }
        }
        bag.retain(|_, w| *w != 0);
        (left, right) = (nl, nr);
        let expected = raw(&left, &right, grouped);
        let mut actual = BTreeMap::<Numeric, i64>::new();
        for (r, &w) in &bag {
            *actual.entry(numeric(r.values())).or_default() += w;
        }
        let reference = evaluate_avg_representations(
            &p,
            &Sources::from([
                (
                    RelationId(1),
                    left.iter().map(|(&k, &w)| (row(true, k), w)).collect(),
                ),
                (
                    RelationId(2),
                    right.iter().map(|(&k, &w)| (row(false, k), w)).collect(),
                ),
            ]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 2_000_000_000,
            },
        )
        .unwrap();
        let mut oracle = BTreeMap::<Numeric, i64>::new();
        for (r, w) in reference {
            *oracle.entry(numeric(r.values())).or_default() += w;
        }
        prop_assert_eq!(&actual, &expected, "cut={}, grouped={}", cut, grouped);
        prop_assert_eq!(&oracle, &expected, "cut={}, grouped={}", cut, grouped);
    }
    Ok(())
}
#[test]
fn seeded_valid_histories_match_raw_and_reference() {
    for grouped in [false, true] {
        TestRunner::new(config(0x1450_2026))
            .run(&strategy(), |h| run(&h, grouped, false))
            .unwrap();
    }
}

#[test]
fn dropped_delta_is_detected_and_shrunk() {
    let Err(TestError::Fail(_, history)) =
        TestRunner::new(config(0x1450_2027)).run(&strategy(), |h| run(&h, true, true))
    else {
        panic!("dropped delta was not detected")
    };
    assert!(run(&history, true, true).is_err());
    assert!(run(&history, true, false).is_ok());
    eprintln!("seed=0x14502027 minimized={history:?}");
}

#[test]
fn filtered_group_projection_distinguishes_equal_values_with_different_scales() {
    let p = plan(true);
    let mut e = JoinAvgEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 64,
            bytes: 100_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let a = row(true, (Some(1), Some(1)));
    let b = row(true, (Some(2), Some(1)));
    let rights = vec![
        (row(false, (Some(1), Some(1))), 9999),
        (row(false, (Some(1), Some(2))), 1),
        (row(false, (Some(2), Some(1))), 9999),
        (row(false, (Some(2), Some(2))), 1),
    ];
    let k = 99_999_999;
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    for (r, w) in e
        .apply(Epoch(0), &vec![(a.clone(), 1), (b.clone(), k)], &rights)
        .unwrap()
        .iter()
    {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    let render = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .filter(|(_, w)| **w != 0)
            .map(|(r, w)| {
                let Value::Numeric(n) = &r.values()[0] else {
                    panic!("numeric AVG")
                };
                ((n.to_string(), n.scale()), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    let expected = BTreeMap::from([
        (("1.00010000000000000000".to_string(), 20), 1),
        (("1.0001000000000000".to_string(), 16), 1),
    ]);
    assert_eq!(render(&bag), expected);
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a.clone(), 1), (b.clone(), k)]),
            (RelationId(2), rights.clone()),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let reference = reference
        .iter()
        .map(|(r, w)| {
            let Value::Numeric(n) = &r.values()[0] else {
                panic!("numeric AVG")
            };
            ((n.to_string(), n.scale()), *w)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(reference, expected);
    // A value-only bag loses the scale distinction even though both rows are equal numerically.
    let mut dropped_scale = BTreeMap::new();
    for ((text, _), weight) in &expected {
        let canonical = text.trim_end_matches('0').trim_end_matches('.');
        *dropped_scale.entry(canonical.to_string()).or_insert(0) += weight;
    }
    assert_eq!(dropped_scale, BTreeMap::from([("1.0001".to_string(), 2)]));
    assert_ne!(dropped_scale.len(), expected.len());
    for (r, w) in e
        .apply(Epoch(1), &vec![(a.clone(), k - 1)], &vec![])
        .unwrap()
        .iter()
    {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
    let expected_after = BTreeMap::from([(("1.0001000000000000".to_string(), 16), 2)]);
    assert_eq!(render(&bag), expected_after);
    let reference_after = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(a, k), (b, k)]),
            (RelationId(2), rights),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let reference_after = reference_after
        .iter()
        .map(|(r, w)| {
            let Value::Numeric(n) = &r.values()[0] else {
                panic!("numeric AVG")
            };
            ((n.to_string(), n.scale()), *w)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(reference_after, expected_after);
}

#[test]
fn minimized_dropped_delta_replays() {
    let history = vec![(vec![(Some(1), Some(1), 1)], vec![(Some(1), None, 1)], false)];
    assert!(run(&history, true, false).is_ok());
    assert!(run(&history, true, true).is_err());
}

#[test]
fn filtered_simultaneous_retractions_and_retry() {
    let history = vec![
        (
            vec![
                (Some(1), Some(1), 2),
                (Some(1), None, 1),
                (Some(1), Some(0), 1),
            ],
            vec![(Some(1), Some(2), 1), (Some(1), None, 1)],
            true,
        ),
        (
            vec![(Some(1), Some(1), 1)],
            vec![(Some(1), Some(-2), 1)],
            true,
        ),
        (vec![], vec![], false),
    ];
    assert!(run(&history, false, false).is_ok());
    assert!(run(&history, true, false).is_ok());
}
