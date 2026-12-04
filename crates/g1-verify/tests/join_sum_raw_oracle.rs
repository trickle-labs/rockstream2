//! Independent literal expectations for wide direct join SUM and an existing SUM composition.
use rock_algebra::{EvaluationError, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;

const M: i64 = i64::MAX;
const D: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
const TEN_T: &str = "85070591730234615847396907784232501248149294082697653841526030922157674987510";

fn field(id: u64, name: &str, data_type: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    }
}
fn reference_limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 100_000_000,
        rows: 10_000,
        bytes: 4_000_000,
    }
}
fn engine_limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 16,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
fn setup() -> (Plan, Schema, Schema) {
    let left = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "g", LogicalType::BigInt, false),
    ])
    .unwrap();
    let right = Schema::new(vec![
        field(3, "k", LogicalType::BigInt, false),
        field(4, "id", LogicalType::BigInt, false),
        field(
            5,
            "v",
            LogicalType::Decimal(DecimalType::new(38, 0).unwrap()),
            true,
        ),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    (
        Plan::sum_decimal(join, vec![FieldId(2)], FieldId(5), FieldId(6), "s".into()).unwrap(),
        left,
        right,
    )
}
fn l(schema: &Schema) -> Row {
    Row::new(schema, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap()
}
fn r(schema: &Schema, id: i64, v: Option<i128>) -> Row {
    let ty = DecimalType::new(38, 0).unwrap();
    Row::new(
        schema,
        vec![
            Value::BigInt(1),
            Value::BigInt(id),
            v.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(ty, n).unwrap())
            }),
        ],
    )
    .unwrap()
}
fn rendered(bag: &BTreeMap<Row, i64>) -> Vec<(String, i64)> {
    bag.iter()
        .map(|(row, w)| {
            let values = row
                .values()
                .iter()
                .map(|v| match v {
                    Value::BigInt(x) => x.to_string(),
                    Value::Null => "NULL".to_owned(),
                    Value::Numeric(x) => {
                        assert_eq!(x.scale(), 0);
                        x.to_string()
                    }
                    _ => panic!("unexpected output"),
                })
                .collect::<Vec<_>>()
                .join(":");
            (values, *w)
        })
        .collect()
}
fn bag_of(delta: &[(Row, i64)]) -> BTreeMap<Row, i64> {
    let mut bag = BTreeMap::new();
    accumulate(&mut bag, delta);
    bag
}
fn accumulate(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, w) in delta {
        *bag.entry(row.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
#[test]
fn complete_cuts_match_frozen_raw_values_and_reject_invalid_bags() {
    let (plan, left, right) = setup();
    let probe = l(&left);
    assert_eq!(
        bag_of(&[(probe.clone(), 1), (probe.clone(), 1)]),
        BTreeMap::from([(probe.clone(), 2)])
    );
    assert!(bag_of(&[(probe.clone(), 1), (probe, -1)]).is_empty());
    let one = vec![(l(&left), M)];
    let positive: Vec<_> = (0..10).map(|i| (r(&right, i, Some(D)), M)).collect();
    let negative: Vec<_> = (10..20).map(|i| (r(&right, i, Some(-D)), M)).collect();
    let both = positive
        .iter()
        .chain(&negative)
        .cloned()
        .collect::<Vec<_>>();
    let null = vec![(r(&right, 20, None), M)];
    let expected = [
        vec![],
        vec![(format!("9:{TEN_T}"), 1)],
        vec![(format!("9:-{TEN_T}"), 1)],
        vec![("9:0".into(), 1)],
        vec![("9:NULL".into(), 1)],
        vec![],
    ];
    let cuts = [
        (vec![], vec![]),
        (one.clone(), positive),
        (one.clone(), negative),
        (one.clone(), both),
        (one.clone(), null),
        (one.clone(), vec![]),
    ];
    for ((left_rows, right_rows), expected) in cuts.into_iter().zip(expected) {
        let actual = evaluate(
            &plan,
            &Sources::from([(RelationId(1), left_rows), (RelationId(2), right_rows)]),
            reference_limits(),
        )
        .unwrap();
        assert_eq!(rendered(&actual), expected);
    }
    for sources in [
        Sources::from([
            (RelationId(1), vec![(l(&left), -1)]),
            (RelationId(2), vec![]),
        ]),
        Sources::from([
            (RelationId(1), vec![]),
            (RelationId(2), vec![(r(&right, 0, Some(D)), -1)]),
        ]),
    ] {
        assert_eq!(
            evaluate(&plan, &sources, reference_limits()),
            Err(EvaluationError::InvalidMultiplicity)
        );
    }
    let source = Sources::from([
        (RelationId(1), one),
        (RelationId(2), vec![(r(&right, 0, Some(D)), M)]),
    ]);
    let mut low = reference_limits();
    low.work = 0;
    assert_eq!(
        evaluate(&plan, &source, low),
        Err(EvaluationError::WorkLimit)
    );
    let mut low = reference_limits();
    low.bytes = 0;
    assert_eq!(
        evaluate(&plan, &source, low),
        Err(EvaluationError::ByteLimit)
    );
}

#[test]
fn filtered_projected_sum_preserves_duplicate_outputs_and_source_identity() {
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(11, "g", LogicalType::BigInt, false),
        field(12, "flag", LogicalType::BigInt, false),
        field(13, "v", LogicalType::Decimal(ty), true),
    ])
    .unwrap();
    let plan = bind(
        "SELECT SUM(v) FROM t WHERE flag > 0 GROUP BY g",
        "t",
        RelationId(11),
        schema.clone(),
    )
    .unwrap();
    let row = |g, flag, v: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::BigInt(flag),
                v.map_or(Value::Null, |x| {
                    Value::Decimal(Decimal::new(ty, x).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let (a, b, b8, bnull, excluded) = (
        row(1, 1, Some(700)),
        row(2, 1, Some(700)),
        row(2, 1, Some(800)),
        row(2, 1, None),
        row(3, 0, Some(999)),
    );
    let mut engine = SumEngine::new(&plan, engine_limits()).unwrap();
    let mut bag = bag_of(engine.output());
    let show = |bag: &BTreeMap<Row, i64>| -> Vec<(String, i64)> {
        bag.iter()
            .map(|(r, w)| match r.values() {
                [Value::Numeric(n)] => {
                    assert_eq!(n.scale(), 2);
                    (n.to_string(), *w)
                }
                [Value::Null] => ("NULL".into(), *w),
                _ => panic!("unexpected projection"),
            })
            .collect()
    };
    let steps = [
        (
            vec![(a.clone(), 1), (b.clone(), 1), (excluded.clone(), 1)],
            vec![("7.00", 2)],
        ),
        (
            vec![(b, -1), (b8.clone(), 1)],
            vec![("7.00", 1), ("8.00", 1)],
        ),
        (vec![(a, -1), (excluded, -1)], vec![("8.00", 1)]),
        (vec![(b8, -1), (bnull.clone(), 1)], vec![("NULL", 1)]),
        (vec![(bnull, -1)], vec![]),
    ];
    for (epoch, (changes, expected)) in steps.into_iter().enumerate() {
        accumulate(
            &mut bag,
            engine
                .apply(Epoch(epoch as u64), RelationId(11), &changes)
                .unwrap(),
        );
        assert_eq!(
            show(&bag),
            expected
                .into_iter()
                .map(|(s, n)| (s.to_owned(), n))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn candidate_incremental_history_matches_raw_cuts_and_retries() {
    use rock_engine::{Error, JoinCountEngine};
    let (plan, left, right) = setup();
    let mut engine = JoinCountEngine::new(&plan, engine_limits()).unwrap();
    let mut bag = bag_of(engine.output());
    assert!(bag.is_empty());
    let left_row = l(&left);
    let positive: Vec<_> = (0..10).map(|i| (r(&right, i, Some(D)), M)).collect();
    let negative: Vec<_> = (10..20).map(|i| (r(&right, i, Some(-D)), M)).collect();
    let null = r(&right, 20, None);
    accumulate(
        &mut bag,
        engine
            .apply(Epoch(0), &vec![(left_row.clone(), M)], &positive)
            .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![(format!("9:{TEN_T}"), 1)]);
    let previous = engine.output().to_vec();
    let invalid = r(&right, 100, Some(1));
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(invalid, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), previous);
    let excessive = vec![(r(&right, 101, Some(1)), 1); 33];
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &excessive),
        Err(Error::InputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), previous);
    let replacement: Vec<_> = positive
        .iter()
        .map(|(row, w)| (row.clone(), -*w))
        .chain(negative.iter().cloned())
        .collect();
    let delta = engine.apply(Epoch(1), &vec![], &replacement).unwrap();
    assert_eq!(
        rendered(&bag_of(delta)),
        vec![(format!("9:-{TEN_T}"), 1), (format!("9:{TEN_T}"), -1)]
    );
    accumulate(&mut bag, delta);
    assert_eq!(rendered(&bag), vec![(format!("9:-{TEN_T}"), 1)]);
    accumulate(
        &mut bag,
        engine.apply(Epoch(2), &vec![], &positive).unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("9:0".into(), 1)]);
    let remove: Vec<_> = positive
        .iter()
        .chain(&negative)
        .map(|(row, w)| (row.clone(), -*w))
        .chain([(null.clone(), M)])
        .collect();
    accumulate(&mut bag, engine.apply(Epoch(3), &vec![], &remove).unwrap());
    assert_eq!(rendered(&bag), vec![("9:NULL".into(), 1)]);
    accumulate(
        &mut bag,
        engine.apply(Epoch(4), &vec![], &vec![(null, -M)]).unwrap(),
    );
    assert!(bag.is_empty());
}

#[test]
fn candidate_negative_first_and_ungrouped_empty() {
    use rock_algebra::Node;
    use rock_engine::JoinCountEngine;
    let (grouped, left, right) = setup();
    let Node::SumDecimal { input, field, .. } = grouped.node() else {
        panic!()
    };
    let p = Plan::sum_decimal((**input).clone(), vec![], *field, FieldId(6), "s".into()).unwrap();
    let mut e = JoinCountEngine::new(&p, engine_limits()).unwrap();
    assert_eq!(rendered(&bag_of(e.output())), vec![("NULL".into(), 1)]);
    let negative: Vec<_> = (0..10).map(|i| (r(&right, i, Some(-D)), M)).collect();
    let positive: Vec<_> = (10..20).map(|i| (r(&right, i, Some(D)), M)).collect();
    let mut both = negative;
    both.extend(positive);
    let delta = e.apply(Epoch(0), &vec![(l(&left), M)], &both).unwrap();
    assert_eq!(
        rendered(&bag_of(delta)),
        vec![("NULL".into(), -1), ("0".into(), 1)]
    );
    let drain: Vec<_> = both
        .into_iter()
        .map(|(row, weight)| (row, -weight))
        .collect();
    let delta = e.apply(Epoch(1), &vec![], &drain).unwrap();
    assert_eq!(
        rendered(&bag_of(delta)),
        vec![("NULL".into(), 1), ("0".into(), -1)]
    );
}

#[test]
fn candidate_extra_group_state_limit_rolls_back_and_retries() {
    use rock_engine::{Error, JoinCountEngine};
    let (p, left, right) = setup();
    let mut limit = engine_limits();
    limit.state_rows = 7;
    let mut e = JoinCountEngine::new(&p, limit).unwrap();
    e.apply(
        Epoch(0),
        &vec![(l(&left), 1)],
        &vec![(r(&right, 0, Some(2)), 1)],
    )
    .unwrap();
    let before = e.output().to_vec();
    let l2 = Row::new(&left, vec![Value::BigInt(2), Value::BigInt(10)]).unwrap();
    let ty = DecimalType::new(38, 0).unwrap();
    let r2 = Row::new(
        &right,
        vec![
            Value::BigInt(2),
            Value::BigInt(100),
            Value::Decimal(Decimal::new(ty, 3).unwrap()),
        ],
    )
    .unwrap();
    assert_eq!(
        e.apply(Epoch(1), &vec![(l2.clone(), 1)], &vec![(r2.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(l2, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(r2, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    e.apply(Epoch(1), &vec![], &vec![(r(&right, 0, Some(2)), -1)])
        .unwrap();
    assert_eq!(rendered(&bag_of(e.output())), vec![("9:2".into(), -1)]);
}

#[test]
fn candidate_projected_groups_consolidate_equal_results() {
    use rock_algebra::{Expr, Projection};
    use rock_engine::JoinCountEngine;
    let (p, left, right) = setup();
    let p = Plan::project(
        p,
        vec![Projection {
            id: FieldId(20),
            name: "s".into(),
            expr: Expr::Column(FieldId(6)),
        }],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, engine_limits()).unwrap();
    let l2 = Row::new(&left, vec![Value::BigInt(1), Value::BigInt(10)]).unwrap();
    let delta = e
        .apply(
            Epoch(0),
            &vec![(l(&left), 1), (l2.clone(), 1)],
            &vec![(r(&right, 0, Some(2)), 1)],
        )
        .unwrap();
    assert_eq!(rendered(&bag_of(delta)), vec![("2".into(), 2)]);
    let delta = e.apply(Epoch(1), &vec![(l2, -1)], &vec![]).unwrap();
    assert_eq!(rendered(&bag_of(delta)), vec![("2".into(), -1)]);
}

#[test]
fn candidate_output_limit_preserves_wide_state_and_epoch() {
    use rock_engine::{Error, JoinCountEngine};
    let (p, left, right) = setup();
    let mut limit = engine_limits();
    limit.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, limit).unwrap();
    let positive = r(&right, 0, Some(D));
    e.apply(Epoch(0), &vec![(l(&left), M)], &vec![(positive.clone(), M)])
        .unwrap();
    let before = e.output().to_vec();
    let negative = r(&right, 1, Some(-D));
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![],
            &vec![(positive.clone(), -M), (negative.clone(), M)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(negative, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    e.apply(Epoch(1), &vec![], &vec![(positive, -M)]).unwrap();
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(
        rendered(&bag_of(e.output())),
        vec![(format!("9:{}", &TEN_T[..TEN_T.len() - 1]), -1)]
    );
}

#[test]
fn candidate_minimum_weight_is_valid_only_after_full_batch_consolidation() {
    use rock_engine::{Error, JoinCountEngine};
    let (p, left, right) = setup();
    let mut e = JoinCountEngine::new(&p, engine_limits()).unwrap();
    let l = l(&left);
    let r = r(&right, 0, Some(1));
    e.apply(Epoch(0), &vec![(l.clone(), M)], &vec![(r.clone(), M)])
        .unwrap();
    let expected = "9:85070591730234615847396907784232501249";
    assert_eq!(rendered(&bag_of(e.output())), vec![(expected.into(), 1)]);
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(l.clone(), i64::MIN)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(r.clone(), i64::MIN)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    e.apply(
        Epoch(1),
        &vec![(l.clone(), i64::MIN), (l.clone(), 1)],
        &vec![],
    )
    .unwrap();
    assert_eq!(rendered(&bag_of(e.output())), vec![(expected.into(), -1)]);
    e.apply(Epoch(2), &vec![(l, M)], &vec![]).unwrap();
    assert_eq!(rendered(&bag_of(e.output())), vec![(expected.into(), 1)]);
    e.apply(Epoch(3), &vec![], &vec![(r.clone(), i64::MIN), (r, 1)])
        .unwrap();
    assert_eq!(rendered(&bag_of(e.output())), vec![(expected.into(), -1)]);
    assert_eq!(e.epoch(), Epoch(4));
}

#[test]
fn candidate_calibrated_work_and_byte_rejections_preserve_seed_and_retry() {
    use rock_engine::{Error, JoinCountEngine};
    let (p, left, right) = setup();
    let l = l(&left);
    let seed = r(&right, 0, Some(1));
    let large: Vec<_> = (1..=10)
        .map(|i| (r(&right, i, Some(i as i128)), 1))
        .collect();
    for work in [true, false] {
        let high = if work { 100_000_000 } else { 4_000_000 };
        let trial = |n| {
            let mut limits = engine_limits();
            if work {
                limits.work = n;
            } else {
                limits.bytes = n;
            }
            let Ok(mut e) = JoinCountEngine::new(&p, limits) else {
                return false;
            };
            if e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(seed.clone(), 1)])
                .is_err()
            {
                return false;
            }
            e.apply(Epoch(1), &vec![], &large).is_ok()
        };
        assert!(trial(high));
        let (mut low, mut hi) = (0, high);
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) {
                hi = mid;
            } else {
                low = mid;
            }
        }
        eprintln!(
            "{} fixed limit: seed succeeds and large epoch fails at {low}, succeeds at {hi}",
            if work { "work" } else { "bytes" }
        );
        let mut limits = engine_limits();
        if work {
            limits.work = low;
        } else {
            limits.bytes = low;
        }
        let mut e = JoinCountEngine::new(&p, limits).unwrap();
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(seed.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        let expected = if work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(e.apply(Epoch(1), &vec![], &large), Err(expected));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(large[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        e.apply(Epoch(1), &vec![], &vec![(seed.clone(), -1)])
            .unwrap();
        assert_eq!(rendered(&bag_of(e.output())), vec![("9:1".into(), -1)]);
        let mut clean = JoinCountEngine::new(&p, limits).unwrap();
        clean
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(seed.clone(), 1)])
            .unwrap();
        clean
            .apply(Epoch(1), &vec![], &vec![(seed.clone(), -1)])
            .unwrap();
        assert_eq!(e.epoch(), clean.epoch());
        assert_eq!(e.output(), clean.output());
    }
}

#[test]
fn distinct_source_join_sum_preserves_extreme_scale_at_complete_cuts() {
    for scale in [-1000, 1000] {
        let ty = DecimalType::new(38, scale).unwrap();
        let left = Schema::new(vec![
            field(31, "k", LogicalType::BigInt, false),
            field(32, "g", LogicalType::BigInt, false),
        ])
        .unwrap();
        let right = Schema::new(vec![
            field(33, "k", LogicalType::BigInt, false),
            field(34, "amount", LogicalType::Decimal(ty), true),
            field(35, "other", LogicalType::Decimal(ty), false),
        ])
        .unwrap();
        let join = Plan::inner_join(
            Plan::source(RelationId(31), left.clone()),
            Plan::source(RelationId(32), right.clone()),
            vec![(FieldId(31), FieldId(33))],
        )
        .unwrap();
        let grouped = Plan::sum_decimal(
            join.clone(),
            vec![FieldId(32)],
            FieldId(34),
            FieldId(36),
            "sum".into(),
        )
        .unwrap();
        let global =
            Plan::sum_decimal(join.clone(), vec![], FieldId(34), FieldId(37), "sum".into())
                .unwrap();
        let wrong = Plan::sum_decimal(
            join,
            vec![FieldId(32)],
            FieldId(35),
            FieldId(38),
            "sum".into(),
        )
        .unwrap();
        let left_row = Row::new(&left, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
        let right_row = |other, amount| {
            Row::new(
                &right,
                vec![
                    Value::BigInt(1),
                    Value::Decimal(Decimal::new(ty, amount).unwrap()),
                    Value::Decimal(Decimal::new(ty, other).unwrap()),
                ],
            )
            .unwrap()
        };
        let n = |coefficient: i64| {
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap())
        };
        let cuts = [
            (
                vec![],
                vec![],
                BTreeMap::new(),
                BTreeMap::from([(Row::new(global.schema(), vec![Value::Null]).unwrap(), 1)]),
            ),
            (
                vec![(left_row.clone(), 1)],
                vec![(right_row(7, 2), 1)],
                BTreeMap::from([(
                    Row::new(grouped.schema(), vec![Value::BigInt(9), n(2)]).unwrap(),
                    1,
                )]),
                BTreeMap::from([(Row::new(global.schema(), vec![n(2)]).unwrap(), 1)]),
            ),
            (
                vec![(left_row.clone(), 1)],
                vec![(right_row(7, -3), 1)],
                BTreeMap::from([(
                    Row::new(grouped.schema(), vec![Value::BigInt(9), n(-3)]).unwrap(),
                    1,
                )]),
                BTreeMap::from([(Row::new(global.schema(), vec![n(-3)]).unwrap(), 1)]),
            ),
            (
                vec![],
                vec![],
                BTreeMap::new(),
                BTreeMap::from([(Row::new(global.schema(), vec![Value::Null]).unwrap(), 1)]),
            ),
        ];
        for (cut, (left_rows, right_rows, expected_grouped, expected_global)) in
            cuts.into_iter().enumerate()
        {
            let sources =
                Sources::from([(RelationId(31), left_rows), (RelationId(32), right_rows)]);
            assert_eq!(
                evaluate(&grouped, &sources, reference_limits()).unwrap(),
                expected_grouped,
                "scale={scale}, cut={cut}"
            );
            assert_eq!(
                evaluate(&global, &sources, reference_limits()).unwrap(),
                expected_global,
                "scale={scale}, cut={cut}"
            );
            if cut == 1 {
                assert_eq!(
                    evaluate(&wrong, &sources, reference_limits()).unwrap(),
                    BTreeMap::from([(
                        Row::new(wrong.schema(), vec![Value::BigInt(9), n(7)]).unwrap(),
                        1,
                    )])
                );
                assert_ne!(
                    evaluate(&wrong, &sources, reference_limits()).unwrap(),
                    evaluate(&grouped, &sources, reference_limits()).unwrap()
                );
            }
        }
    }
}
