//! COUNT over an inner join: independent raw epoch expectations.
use rock_algebra::{Expr, Plan};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};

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
fn row(schema: &Schema, key: Option<i64>, value: Option<i64>) -> Row {
    Row::new(
        schema,
        vec![
            key.map_or(Value::Null, Value::BigInt),
            value.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool, expr: bool) -> Plan {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    Plan::count(
        join,
        if grouped { vec![FieldId(1)] } else { vec![] },
        expr.then_some(Expr::Column(FieldId(4))),
        FieldId(5),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 64,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
fn output(plan: &Plan, values: Vec<Value>) -> Row {
    Row::new(plan.schema(), values).unwrap()
}

#[test]
fn ordered_post_join_filters_preserve_error_masking() {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let false_predicate = || Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let overflowing = || {
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(4))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                }),
            )),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        )
    };
    let make = |inner, outer| {
        let input = Plan::filter(Plan::filter(join.clone(), inner).unwrap(), outer).unwrap();
        Plan::count(input, vec![], None, FieldId(5), "n".into()).unwrap()
    };
    let l = row(&schema(1), Some(1), Some(1));
    let r = row(&schema(3), Some(1), Some(i64::MAX));
    let masked = make(false_predicate(), overflowing());
    let mut e = JoinCountEngine::new(&masked, limits()).unwrap();
    assert!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    let unmasked = make(overflowing(), false_predicate());
    let mut e = JoinCountEngine::new(&unmasked, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
}
#[test]
fn grouped_counts_simultaneous_changes_null_and_retractions() {
    let p = plan(true, true);
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(engine.output().is_empty());
    let l = row(&schema(1), Some(1), Some(11));
    let r = row(&schema(3), Some(1), Some(9));
    let rn = row(&schema(3), Some(1), None);
    let null = row(&schema(1), None, Some(3));
    let c6 = output(&p, vec![Value::BigInt(1), Value::BigInt(6)]);
    let c4 = output(&p, vec![Value::BigInt(1), Value::BigInt(4)]);
    let c0 = output(&p, vec![Value::BigInt(1), Value::BigInt(0)]);
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(l.clone(), 2), (null, 1)],
                &vec![(r.clone(), 3), (rn.clone(), 1)]
            )
            .unwrap(),
        &[(c6.clone(), 1)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(l.clone(), -1)], &vec![(r.clone(), 1)])
            .unwrap(),
        &[(c6, -1), (c4.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(2), &vec![], &vec![(r, -4)]).unwrap(),
        &[(c4, -1), (c0.clone(), 1)]
    );
    assert_eq!(
        engine
            .apply(Epoch(3), &vec![(l, -1)], &vec![(rn, -1)])
            .unwrap(),
        &[(c0, -1)]
    );
}
#[test]
fn ungrouped_initial_zero_and_atomic_late_overflow_retry() {
    let p = plan(false, false);
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let zero = output(&p, vec![Value::BigInt(0)]);
    let max = output(&p, vec![Value::BigInt(i64::MAX)]);
    assert_eq!(engine.output(), &[(zero.clone(), 1)]);
    let l = row(&schema(1), Some(1), Some(1));
    let l2 = row(&schema(1), Some(1), Some(2));
    let r = row(&schema(3), Some(1), Some(1));
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(l.clone(), 1)],
                &vec![(r.clone(), i64::MAX)]
            )
            .unwrap(),
        &[(zero.clone(), -1), (max.clone(), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(l2.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), &[(zero, -1), (max.clone(), 1)]);
    let one = output(&p, vec![Value::BigInt(1)]);
    assert_eq!(
        engine
            .apply(
                Epoch(1),
                &vec![(l, -1), (l2, 1)],
                &vec![(r, -(i64::MAX - 1))]
            )
            .unwrap(),
        &[(max, -1), (one, 1)]
    );
}

#[test]
fn combined_state_limit_rejects_after_both_preparations_and_retries() {
    let p = plan(true, false);
    let mut bounds = limits();
    bounds.state_rows = 2;
    let mut engine = JoinCountEngine::new(&p, bounds).unwrap();
    let l = row(&schema(1), Some(1), Some(1));
    let r = row(&schema(3), Some(1), Some(1));
    // Two source rows and one group require three slots.
    assert_eq!(
        engine.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());
    assert!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(1));
}
#[test]
fn fixed_delta_does_not_scan_unrelated_groups() {
    // Retain the post-join filter work smoke from #239 as well as the
    // existing unfiltered case. This checks admission, not physical work.
    for (filtered, background) in [false, true]
        .into_iter()
        .flat_map(|filtered| [1, 10, 100].map(|n| (filtered, n)))
    {
        let p = if filtered {
            let join = Plan::inner_join(
                Plan::source(RelationId(1), schema(1)),
                Plan::source(RelationId(2), schema(3)),
                vec![(FieldId(1), FieldId(3))],
            )
            .unwrap();
            let predicate = Expr::Greater(
                Box::new(Expr::Column(FieldId(4))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(0),
                    data_type: LogicalType::BigInt,
                }),
            );
            Plan::count(
                Plan::filter(join, predicate).unwrap(),
                vec![FieldId(1)],
                None,
                FieldId(5),
                "n".into(),
            )
            .unwrap()
        } else {
            plan(true, false)
        };
        let mut bounds = limits();
        bounds.state_rows = 512;
        bounds.work = 5_000_000;
        let mut engine = JoinCountEngine::new(&p, bounds).unwrap();
        for n in 0..background {
            let key = Some(i64::from(n));
            engine
                .apply(
                    Epoch(n as u64),
                    &vec![(row(&schema(1), key, Some(1)), 1)],
                    &vec![(row(&schema(3), key, Some(1)), 1)],
                )
                .unwrap();
        }
        let target = Some(1000);
        assert_eq!(
            engine
                .apply(
                    Epoch(background as u64),
                    &vec![(row(&schema(1), target, Some(1)), 1)],
                    &vec![(row(&schema(3), target, Some(1)), 1)]
                )
                .unwrap(),
            &[(output(&p, vec![Value::BigInt(1000), Value::BigInt(1)]), 1)]
        );
    }
}

#[test]
fn same_epoch_wide_replacement_consolidates_before_final_count() {
    let p = plan(false, false);
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let a = row(&schema(1), Some(1), Some(1));
    let b = row(&schema(1), Some(1), Some(2));
    let r = row(&schema(3), Some(1), Some(1));
    engine
        .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(r, i64::MAX)])
        .unwrap();
    assert!(
        engine
            .apply(Epoch(1), &vec![(a, -1), (b, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(2));
}

#[test]
fn emitted_deltas_match_reference_at_each_complete_cut() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let p = plan(true, false);
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let l = row(&schema(1), Some(3), Some(4));
    let r = row(&schema(3), Some(3), Some(5));
    let mut result = BTreeMap::<Row, i64>::new();
    for (epoch, (dl, dr, left, right)) in [
        (vec![(l.clone(), 2)], vec![(r.clone(), 3)], 2, 3),
        (vec![(l.clone(), -1)], vec![(r.clone(), -1)], 1, 2),
        (vec![(l.clone(), -1)], vec![], 0, 2),
    ]
    .into_iter()
    .enumerate()
    {
        for (row, weight) in engine.apply(Epoch(epoch as u64), &dl, &dr).unwrap() {
            *result.entry(row.clone()).or_default() += weight;
        }
        result.retain(|_, n| *n != 0);
        let sources = Sources::from([
            (
                RelationId(1),
                if left == 0 {
                    vec![]
                } else {
                    vec![(l.clone(), left)]
                },
            ),
            (RelationId(2), vec![(r.clone(), right)]),
        ]);
        let reference = evaluate(
            &p,
            &sources,
            ReferenceLimits {
                work: 1_000_000,
                rows: 1000,
                bytes: 1_000_000,
            },
        )
        .unwrap();
        assert_eq!(result, reference);
    }
}

#[test]
fn private_wide_join_null_count_and_atomic_retry() {
    let p = plan(false, true);
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let zero = output(&p, vec![Value::BigInt(0)]);
    let max = output(&p, vec![Value::BigInt(i64::MAX)]);
    let l = row(&schema(1), Some(1), Some(1));
    let null = row(&schema(3), Some(1), None);
    let nonnull = row(&schema(3), Some(1), Some(7));
    assert_eq!(engine.output(), &[(zero.clone(), 1)]);
    assert!(
        engine
            .apply(
                Epoch(0),
                &vec![(l.clone(), i64::MAX)],
                &vec![(null.clone(), 2)]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![], &vec![(nonnull.clone(), 1)])
            .unwrap(),
        &[(zero.clone(), -1), (max.clone(), 1)]
    );
    let prior = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(2), &vec![], &vec![(nonnull.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(engine.output(), prior);
    assert_eq!(
        engine
            .apply(Epoch(2), &vec![], &vec![(nonnull, -1)])
            .unwrap(),
        &[(max, -1), (zero, 1)]
    );
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let mut public = rock_engine::JoinEngine::new(&join, limits()).unwrap();
    assert_eq!(
        public.apply(Epoch(0), &vec![(l, i64::MAX)], &vec![(null, 2)]),
        Err(Error::Overflow)
    );
    assert_eq!(public.epoch(), Epoch(0));
}

#[test]
fn wide_distinct_key_self_join_counts_only_non_null_values() {
    use rock_algebra::Projection;
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "a".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "b".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let src = Plan::source(RelationId(9), schema.clone());
    let alias = Plan::project(
        src.clone(),
        (1..=3)
            .map(|id| Projection {
                id: FieldId(id + 3),
                name: format!("r{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    let j = Plan::inner_join(src, alias, vec![(FieldId(1), FieldId(5))]).unwrap();
    let p = Plan::count(
        j.clone(),
        vec![],
        Some(Expr::Column(FieldId(3))),
        FieldId(7),
        "n".into(),
    )
    .unwrap();
    let mk = |a, b| {
        Row::new(
            &schema,
            vec![Value::BigInt(a), Value::BigInt(b), Value::Null],
        )
        .unwrap()
    };
    let a = mk(1, 2);
    let b = mk(2, 3);
    let c = mk(3, 1);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let zero = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(e.output(), &[(zero, 1)]);
    assert!(
        e.apply_self(
            Epoch(0),
            &vec![
                (a.clone(), i64::MAX),
                (b.clone(), i64::MAX),
                (c.clone(), i64::MAX)
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply_self(
            Epoch(1),
            &vec![
                (a.clone(), -i64::MAX),
                (b.clone(), -i64::MAX),
                (c.clone(), -i64::MAX)
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply_self(Epoch(2), &vec![(a.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert!(e.apply_self(Epoch(2), &vec![]).unwrap().is_empty());
    let mut public = rock_engine::JoinEngine::new(&j, limits()).unwrap();
    assert_eq!(
        public.apply_self(Epoch(0), &vec![(a, i64::MAX), (b, i64::MAX), (c, i64::MAX)]),
        Err(Error::Overflow)
    );
}

#[test]
fn private_fanout_exceeds_source_batch_and_public_output_caps() {
    let p = plan(false, false);
    let zero = output(&p, vec![Value::BigInt(0)]);
    let nine = output(&p, vec![Value::BigInt(9)]);
    let left: Vec<_> = (0..3)
        .map(|i| (row(&schema(1), Some(1), Some(i)), 1))
        .collect();
    let right: Vec<_> = (0..3)
        .map(|i| (row(&schema(3), Some(1), Some(i)), 1))
        .collect();
    let mut bounded = limits();
    bounded.input_rows = 6;
    bounded.output_rows = 2;
    let mut e = JoinCountEngine::new(&p, bounded).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &left, &right).unwrap(),
        &[(zero.clone(), -1), (nine.clone(), 1)]
    );
    let prior = e.output().to_vec();
    let oversized = vec![(left[0].0.clone(), 0); 7];
    assert_eq!(
        e.apply(Epoch(1), &oversized, &vec![]),
        Err(Error::InputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), prior);
    assert!(e.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
    let j = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let mut standalone = rock_engine::JoinEngine::new(&j, bounded).unwrap();
    assert_eq!(
        standalone.apply(Epoch(0), &left, &right),
        Err(Error::OutputLimit)
    );
    assert_eq!(standalone.epoch(), Epoch(0));
    bounded.output_rows = 1;
    let mut final_limited = JoinCountEngine::new(&p, bounded).unwrap();
    assert_eq!(
        final_limited.apply(Epoch(0), &left, &right),
        Err(Error::OutputLimit)
    );
    assert_eq!(final_limited.epoch(), Epoch(0));
    assert_eq!(final_limited.output(), &[(zero, 1)]);
    assert!(
        final_limited
            .apply(Epoch(0), &left, &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn filtered_self_join_count_expression_masks_overflow_and_retries_one_epoch() {
    use rock_algebra::Projection;
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "score".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let source = Plan::source(RelationId(9), input.clone());
    let alias = Plan::project(
        source.clone(),
        (1..=3)
            .map(|id| Projection {
                id: FieldId(id + 3),
                name: format!("r{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    let join = Plan::inner_join(source, alias, vec![(FieldId(1), FieldId(4))]).unwrap();
    let filtered = Plan::filter(join, Expr::Column(FieldId(5))).unwrap();
    let plan = Plan::count(
        filtered,
        vec![FieldId(1)],
        Some(Expr::Add(
            Box::new(Expr::Column(FieldId(6))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        FieldId(7),
        "n".into(),
    )
    .unwrap();
    let row = |enabled, score: Option<i64>| {
        Row::new(
            &input,
            vec![
                Value::BigInt(1),
                Value::Boolean(enabled),
                score.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let (null, disabled_max, enabled_four, enabled_max, enabled_six) = (
        row(true, None),
        row(false, Some(i64::MAX)),
        row(true, Some(4)),
        row(true, Some(i64::MAX)),
        row(true, Some(6)),
    );
    let group =
        |count| Row::new(plan.schema(), vec![Value::BigInt(1), Value::BigInt(count)]).unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply_self(
            Epoch(0),
            &vec![(null.clone(), 1), (disabled_max.clone(), 1)]
        )
        .unwrap(),
        &[(group(0), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(enabled_four.clone(), 1)])
            .unwrap(),
        &[(group(0), -1), (group(3), 1)]
    );
    let previous = e.output().to_vec();
    assert_eq!(
        e.apply_self(
            Epoch(2),
            &vec![(disabled_max.clone(), -1), (enabled_max, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), previous);
    assert_eq!(
        e.apply_self(
            Epoch(2),
            &vec![(disabled_max, -1), (enabled_six.clone(), 1)]
        )
        .unwrap(),
        &[(group(3), -1), (group(6), 1)]
    );
    assert_eq!(
        e.apply_self(
            Epoch(3),
            &vec![(null, -1), (enabled_four, -1), (enabled_six, -1)]
        )
        .unwrap(),
        &[(group(6), -1)]
    );
}

#[test]
fn filtered_self_join_expression_uses_distinct_key_arrangements() {
    use rock_algebra::Projection;
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "left_key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "right_key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "score".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let source = Plan::source(RelationId(9), input.clone());
    let alias = Plan::project(
        source.clone(),
        (1..=4)
            .map(|id| Projection {
                id: FieldId(id + 4),
                name: format!("r{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    let join = Plan::inner_join(source, alias, vec![(FieldId(1), FieldId(6))]).unwrap();
    let filtered = Plan::filter(join, Expr::Column(FieldId(7))).unwrap();
    let plan = Plan::count(
        filtered,
        vec![FieldId(1)],
        Some(Expr::Add(
            Box::new(Expr::Column(FieldId(8))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        FieldId(9),
        "n".into(),
    )
    .unwrap();
    let row = |a, b, enabled, score| {
        Row::new(
            &input,
            vec![
                Value::BigInt(a),
                Value::BigInt(b),
                Value::Boolean(enabled),
                Value::BigInt(score),
            ],
        )
        .unwrap()
    };
    let (a, disabled_max, enabled_max, enabled_six) = (
        row(1, 2, true, 4),
        row(2, 1, false, i64::MAX),
        row(2, 1, true, i64::MAX),
        row(2, 1, true, 6),
    );
    let group = |key| Row::new(plan.schema(), vec![Value::BigInt(key), Value::BigInt(1)]).unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(a.clone(), 1), (disabled_max.clone(), 1)])
            .unwrap(),
        &[(group(2), 1)]
    );
    let previous = e.output().to_vec();
    assert_eq!(
        e.apply_self(
            Epoch(1),
            &vec![(disabled_max.clone(), -1), (enabled_max, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), previous);
    assert_eq!(
        e.apply_self(
            Epoch(1),
            &vec![(disabled_max, -1), (enabled_six.clone(), 1)]
        )
        .unwrap(),
        &[(group(1), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(2), &vec![(a, -1), (enabled_six, -1)])
            .unwrap(),
        &[(group(1), -1), (group(2), -1)]
    );
}

#[test]
fn filtered_join_count_matches_raw_and_reference_and_validates_false_rows() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let predicate = Expr::Greater(
        Box::new(Expr::Column(FieldId(4))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = Plan::count(
        Plan::filter(join, predicate).unwrap(),
        vec![FieldId(1)],
        None,
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    let left = row(&schema(1), Some(1), Some(9));
    let yes = row(&schema(3), Some(1), Some(3));
    let no = row(&schema(3), Some(1), Some(0));
    let null = row(&schema(3), Some(1), None);
    let expected = output(&p, vec![Value::BigInt(1), Value::BigInt(6)]);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), 2)],
            &vec![(yes.clone(), 3), (no.clone(), 1), (null.clone(), 1)]
        )
        .unwrap(),
        &[(expected.clone(), 1)]
    );
    let sources = Sources::from([
        (RelationId(1), vec![(left.clone(), 2)]),
        (
            RelationId(2),
            vec![(yes.clone(), 3), (no.clone(), 1), (null, 1)],
        ),
    ]);
    assert_eq!(
        evaluate(
            &p,
            &sources,
            ReferenceLimits {
                work: 10_000_000,
                rows: 10_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(left.clone(), -1)], &vec![(no.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(expected.clone(), 1)]);
    let next = output(&p, vec![Value::BigInt(1), Value::BigInt(3)]);
    assert_eq!(
        e.apply(Epoch(1), &vec![(left, -1)], &vec![(no, -1)])
            .unwrap(),
        &[(expected, -1), (next, 1)]
    );
}

#[test]
fn join_filter_expression_failure_rolls_back_both_sources() {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let predicate = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(4))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = Plan::count(
        Plan::filter(join, predicate).unwrap(),
        vec![],
        None,
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    let left = row(&schema(1), Some(1), Some(0));
    let bad = row(&schema(3), Some(1), Some(i64::MAX));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let initial = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(0), &vec![(left.clone(), 1)], &vec![(bad.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), initial);
    assert_eq!(
        e.apply(Epoch(0), &vec![(left.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let good = row(&schema(3), Some(1), Some(2));
    assert!(
        e.apply(Epoch(0), &vec![(left, 1)], &vec![(good, 1)])
            .is_ok()
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn nested_filter_and_filtered_join_input_are_admitted() {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert_eq!(
        Plan::avg_bigint(
            filtered.clone(),
            vec![],
            FieldId(4),
            FieldId(5),
            "avg".into()
        ),
        Err(rock_algebra::PlanError::WrongExpressionType)
    );
    let nested = Plan::filter(
        filtered,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let p = Plan::count(nested, vec![], None, FieldId(5), "n".into()).unwrap();
    assert!(JoinCountEngine::new(&p, limits()).is_ok());
    let filtered_source = Plan::filter(
        Plan::source(RelationId(1), schema(1)),
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let join = Plan::inner_join(
        filtered_source,
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::count(join, vec![], None, FieldId(5), "n".into()).unwrap();
    assert!(JoinCountEngine::new(&p, limits()).is_ok());
}
