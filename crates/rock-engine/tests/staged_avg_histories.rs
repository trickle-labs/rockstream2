//! Shrinkable physical-row histories through filter, lossy project, filter, and ordered AVG.
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestError, TestRunner};
use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgRow, Error, JoinAvgEngine, Limits};
use std::collections::BTreeMap;

fn f(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn lit(v: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(v),
        data_type: LogicalType::BigInt,
    }
}
fn plan() -> (Plan, Schema, Schema) {
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::Boolean),
        f(4, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(5, LogicalType::BigInt),
        f(6, LogicalType::BigInt),
        f(7, LogicalType::BigInt),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(5))],
    )
    .unwrap();
    let a = Plan::filter(j, Expr::Column(FieldId(3))).unwrap();
    let p = Plan::project(
        a,
        vec![
            Projection {
                id: FieldId(10),
                name: "region".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(11),
                name: "v".into(),
                expr: Expr::Column(FieldId(6)),
            },
            Projection {
                id: FieldId(12),
                name: "n".into(),
                expr: Expr::Column(FieldId(7)),
            },
        ],
    )
    .unwrap();
    let b = Plan::filter(
        p,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(11))),
                Box::new(lit(1)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap();
    let agg = Plan::ordered_aggregates(
        b,
        vec![FieldId(10)],
        vec![
            AggregateSlot::Count {
                field: FieldId(12),
                id: FieldId(13),
                name: "count".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(11),
                id: FieldId(14),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    (agg, l, r)
}

type Left = (Option<i8>, Option<i8>, Option<bool>, i8);
type Right = (Option<i8>, Option<i8>, Option<i8>);
type Source<T> = BTreeMap<T, i64>;
type History = Vec<(Vec<(Left, u8)>, Vec<(Right, u8)>, bool)>;
type ResultRow = (Option<i8>, i64, i128, i16);

fn val(v: Option<i8>) -> Value {
    v.map_or(Value::Null, |v| Value::BigInt(i64::from(v)))
}
fn left_row(schema: &Schema, (k, group, enabled, tag): Left) -> Row {
    Row::new(
        schema,
        vec![
            val(k),
            val(group),
            enabled.map_or(Value::Null, Value::Boolean),
            Value::BigInt(i64::from(tag)),
        ],
    )
    .unwrap()
}
fn right_row(schema: &Schema, (k, v, n): Right) -> Row {
    Row::new(schema, vec![val(k), val(v), val(n)]).unwrap()
}
fn snapshot<T: Ord + Copy>(items: &[(T, u8)]) -> Source<T> {
    let mut result = Source::new();
    for &(key, n) in items {
        *result.entry(key).or_default() += i64::from(n);
    }
    result
}
fn changes<T: Ord + Copy>(
    old: &Source<T>,
    new: &Source<T>,
    make: impl Fn(T) -> Row,
) -> Vec<(Row, i64)> {
    let mut diff = new.clone();
    for (&key, &weight) in old {
        *diff.entry(key).or_default() -= weight;
    }
    diff.into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(key, n)| (make(key), n))
        .collect()
}
fn representation(values: &[Value]) -> ResultRow {
    let group = match values[0] {
        Value::Null => None,
        Value::BigInt(v) => Some(i8::try_from(v).unwrap()),
        _ => panic!("group"),
    };
    let count = match values[1] {
        Value::BigInt(v) => v,
        _ => panic!("count"),
    };
    let Value::Numeric(n) = &values[2] else {
        panic!("avg")
    };
    (
        group,
        count,
        n.try_coefficient().unwrap().to_i128().unwrap(),
        n.scale(),
    )
}
fn raw(left: &Source<Left>, right: &Source<Right>) -> BTreeMap<ResultRow, i64> {
    let mut groups = BTreeMap::<Option<i8>, (i64, i128, i128)>::new();
    for (&(lk, group, enabled, _tag), &lw) in left {
        for (&(rk, v, n), &rw) in right {
            if lk.is_none() || lk != rk || enabled != Some(true) {
                continue;
            }
            let Some(v) = v else { continue };
            if v < 0 {
                continue;
            } // v + 1 > 0, in this bounded domain
            let weight = lw * rw;
            let state = groups.entry(group).or_default();
            if n.is_some() {
                state.0 += weight;
            }
            state.1 += i128::from(v) * i128::from(weight);
            state.2 += i128::from(weight);
        }
    }
    groups
        .into_iter()
        .map(|(group, (count, sum, support))| {
            // Every source has at most 5 entries of weight <= 3, so support <= 225
            // and sum <= 450. Both fit in one base-10000 digit. PostgreSQL's
            // selected scale is 20 if sum <= support, and 16 otherwise.
            assert!(sum < 10_000 && support > 0 && support < 10_000);
            let scale: i16 = if sum <= support { 20 } else { 16 };
            let num = sum * 10i128.pow(scale as u32);
            let coeff = num / support + i128::from(num % support >= (support + 1) / 2);
            ((group, count, coeff, scale), 1)
        })
        .collect()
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
    let left = (
        (
            proptest::option::of(0i8..3),
            proptest::option::of(0i8..3),
            proptest::option::of(any::<bool>()),
            0i8..3,
        ),
        1u8..4,
    );
    let right = (
        (
            proptest::option::of(0i8..3),
            proptest::option::of(-1i8..3),
            proptest::option::of(0i8..2),
        ),
        1u8..4,
    );
    proptest::collection::vec(
        (
            proptest::collection::vec(left, 0..6),
            proptest::collection::vec(right, 0..6),
            any::<bool>(),
        ),
        0..6,
    )
}
fn observed(bag: &BTreeMap<AvgRow, i64>) -> BTreeMap<ResultRow, i64> {
    let mut out = BTreeMap::new();
    for (r, &w) in bag {
        *out.entry(representation(r.values())).or_default() += w;
    }
    out.retain(|_, w| *w != 0);
    out
}
fn fragments(batch: &[(Row, i64)], drop_fragment: bool) -> Vec<(Row, i64)> {
    let mut result = Vec::new();
    let mut dropped = false;
    for (row, weight) in batch.iter().rev() {
        if weight.abs() > 1 {
            let first = weight.signum();
            if drop_fragment && !dropped {
                dropped = true;
            } else {
                result.push((row.clone(), first));
            }
            result.push((row.clone(), weight - first));
        } else {
            result.push((row.clone(), *weight));
        }
    }
    result
}
fn run(history: &History, drop_first: bool) -> Result<(), TestCaseError> {
    run_modes(history, drop_first, false)
}
fn run_modes(
    history: &History,
    drop_first: bool,
    drop_fragment: bool,
) -> Result<(), TestCaseError> {
    let (p, l, r) = plan();
    let limits = Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let mut engine = JoinAvgEngine::new(&p, limits).unwrap();
    let mut fragmented = JoinAvgEngine::new(&p, limits).unwrap();
    let mut fragment_bag = BTreeMap::<AvgRow, i64>::new();
    for (row, w) in fragmented.output().iter() {
        *fragment_bag.entry(row.to_owned()).or_default() += w;
    }
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    for (row, w) in engine.output().iter() {
        *bag.entry(row.to_owned()).or_default() += w;
    }
    let (mut left, mut right) = (Source::new(), Source::new());
    prop_assert_eq!(observed(&bag), raw(&left, &right));
    prop_assert_eq!(observed(&fragment_bag), raw(&left, &right));
    for (cut, (ls, rs, reject)) in history.iter().enumerate() {
        let (nl, nr) = (snapshot(ls), snapshot(rs));
        let (dl, dr) = (
            changes(&left, &nl, |key| left_row(&l, key)),
            changes(&right, &nr, |key| right_row(&r, key)),
        );
        let epoch = Epoch(cut as u64);
        if *reject {
            let before = engine
                .output()
                .iter()
                .map(|(row, w)| (row.to_owned(), w))
                .collect::<Vec<_>>();
            let mut bad_left = dl.clone();
            bad_left.push((left_row(&l, (Some(99), Some(99), Some(true), 99)), -1));
            prop_assert_eq!(
                engine.apply(epoch, &bad_left, &dr).err(),
                Some(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(
                engine
                    .output()
                    .iter()
                    .map(|(row, w)| (row.to_owned(), w))
                    .collect::<Vec<_>>(),
                before.clone()
            );
            let mut bad_right = dr.clone();
            bad_right.push((right_row(&r, (Some(99), Some(99), Some(99))), -1));
            prop_assert_eq!(
                engine.apply(epoch, &dl, &bad_right).err(),
                Some(Error::InvalidMultiplicity)
            );
            prop_assert_eq!(engine.epoch(), epoch);
            prop_assert_eq!(
                engine
                    .output()
                    .iter()
                    .map(|(row, w)| (row.to_owned(), w))
                    .collect::<Vec<_>>(),
                before
            );
        }
        for (index, (row, w)) in engine.apply(epoch, &dl, &dr).unwrap().iter().enumerate() {
            if !(drop_first && index == 0) {
                *bag.entry(row.to_owned()).or_default() += w;
            }
        }
        bag.retain(|_, w| *w != 0);
        let fl = fragments(&dl, drop_fragment);
        let fr = fragments(&dr, false);
        for (row, w) in fragmented.apply(epoch, &fl, &fr).unwrap().iter() {
            *fragment_bag.entry(row.to_owned()).or_default() += w;
        }
        fragment_bag.retain(|_, w| *w != 0);
        (left, right) = (nl, nr);
        let expected = raw(&left, &right);
        let reference = evaluate_avg_representations(
            &p,
            &Sources::from([
                (
                    RelationId(1),
                    left.iter()
                        .map(|(&key, &w)| (left_row(&l, key), w))
                        .collect(),
                ),
                (
                    RelationId(2),
                    right
                        .iter()
                        .map(|(&key, &w)| (right_row(&r, key), w))
                        .collect(),
                ),
            ]),
            ReferenceLimits {
                rows: 1000,
                bytes: 200_000_000,
                work: 2_000_000_000,
            },
        )
        .unwrap();
        let mut ref_bag = BTreeMap::new();
        for (row, w) in reference {
            *ref_bag.entry(representation(row.values())).or_default() += w;
        }
        prop_assert_eq!(observed(&bag), expected.clone(), "cut={}", cut);
        prop_assert_eq!(
            observed(&fragment_bag),
            expected.clone(),
            "fragmented cut={}",
            cut
        );
        prop_assert_eq!(ref_bag, expected, "cut={}", cut);
    }
    Ok(())
}
#[test]
fn seeded_staged_histories_match_raw_and_batch() {
    TestRunner::new(config(0x4030_2026))
        .run(&strategy(), |h| run(&h, false))
        .unwrap();
}
#[test]
fn dropped_delta_is_detected_shrunk_and_replayed() {
    let Err(TestError::Fail(_, history)) =
        TestRunner::new(config(0x4030_2027)).run(&strategy(), |h| run(&h, true))
    else {
        panic!("dropped delta was not detected")
    };
    assert!(run(&history, true).is_err());
    assert!(run(&history, false).is_ok());
    eprintln!("seed=0x40302027 minimized={history:?}");
}
#[test]
fn projected_collisions_filters_simultaneous_retry() {
    let history = vec![
        (
            vec![
                ((Some(1), Some(1), Some(true), 1), 1),
                ((Some(1), Some(1), Some(true), 2), 1),
                ((Some(1), Some(1), Some(false), 3), 1),
                ((Some(1), Some(1), None, 4), 1),
            ],
            vec![
                ((Some(1), Some(1), Some(1)), 1),
                ((Some(1), Some(0), None), 1),
                ((Some(1), Some(-1), Some(1)), 1),
                ((Some(1), None, Some(1)), 1),
            ],
            true,
        ),
        (
            vec![
                ((Some(1), Some(1), Some(true), 1), 1),
                ((Some(1), Some(1), Some(true), 2), 1),
            ],
            vec![((Some(1), Some(2), Some(1)), 1)],
            true,
        ),
        (vec![], vec![], false),
    ];
    let first = raw(&snapshot(&history[0].0), &snapshot(&history[0].1));
    assert_eq!(
        first,
        BTreeMap::from([((Some(1), 2, 50_000_000_000_000_000_000, 20), 1)])
    );
    let second = raw(&snapshot(&history[1].0), &snapshot(&history[1].1));
    assert_eq!(
        second,
        BTreeMap::from([((Some(1), 2, 20_000_000_000_000_000, 16), 1)])
    );
    let mut lost_physical_row = history[0].0.clone();
    lost_physical_row.remove(1);
    assert_ne!(
        first,
        raw(&snapshot(&lost_physical_row), &snapshot(&history[0].1))
    );
    let mut ignored_boolean_filter = history[0].0.clone();
    for (row, _) in &mut ignored_boolean_filter {
        row.2 = Some(true);
    }
    assert_ne!(
        first,
        raw(&snapshot(&ignored_boolean_filter), &snapshot(&history[0].1))
    );
    assert!(run(&history, false).is_ok());
    assert!(run(&history, true).is_err());
}

#[test]
fn dropped_fragment_is_detected_on_fixed_history() {
    let key = (Some(1), Some(1), Some(true), 0);
    let (_, l, _) = plan();
    let row = left_row(&l, key);
    assert_eq!(
        fragments(&[(row.clone(), 2)], false),
        vec![(row.clone(), 1), (row.clone(), 1)]
    );
    assert_eq!(
        fragments(&[(row.clone(), -2)], false),
        vec![(row.clone(), -1), (row, -1)]
    );
    let history = vec![
        (
            vec![(key, 2)],
            vec![((Some(1), Some(1), Some(1)), 1)],
            false,
        ),
        (vec![], vec![], false),
    ];
    assert!(run_modes(&history, false, false).is_ok());
    assert!(run_modes(&history, false, true).is_err());
}
