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
fn nested_filter_and_filtered_join_input_remain_unsupported() {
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
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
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
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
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
fn fixed_delta_work_admission_with_unrelated_groups() {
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
