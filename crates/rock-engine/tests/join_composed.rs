use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;

fn schema(key: u64, value: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(key),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(value),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(schema: &Schema, key: i64, value: Option<i64>) -> Row {
    Row::new(
        schema,
        vec![Value::BigInt(key), value.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn literal(value: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(value),
        data_type: LogicalType::BigInt,
    }
}
fn plan(add: i64) -> Plan {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1, 2)),
        Plan::source(RelationId(2), schema(3, 4)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filter = Plan::filter(
        join,
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal(0))),
    )
    .unwrap();
    Plan::project(
        filter,
        vec![Projection {
            id: FieldId(5),
            name: "result".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(4))), Box::new(literal(add))),
        }],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 32,
        bytes: 2_000_000,
        work: 50_000_000,
    }
}
fn output(plan: &Plan, value: Option<i64>) -> Row {
    Row::new(
        plan.schema(),
        vec![value.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn apply_delta(observed: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        *observed.entry(row.clone()).or_default() += weight;
    }
    observed.retain(|_, value| *value != 0);
}
fn check(
    plan: &Plan,
    sources: Sources,
    observed: &BTreeMap<Row, i64>,
    expected: BTreeMap<Row, i64>,
) {
    assert_eq!(observed, &expected);
    assert_eq!(
        evaluate(
            plan,
            &sources,
            ReferenceLimits {
                work: 5_000_000,
                rows: 10_000,
                bytes: 5_000_000
            }
        )
        .unwrap(),
        expected
    );
}

#[test]
fn composed_join_emits_complete_bags_for_simultaneous_changes() {
    let p = plan(1);
    let l1 = row(&schema(1, 2), 7, Some(2));
    let l2 = row(&schema(1, 2), 7, Some(3));
    let null = row(&schema(1, 2), 7, None);
    let r1 = row(&schema(3, 4), 7, Some(10));
    let rnull = row(&schema(3, 4), 7, None);
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let mut observed = BTreeMap::new();
    let delta = engine
        .apply(
            Epoch(0),
            &vec![(l1.clone(), 1), (l2.clone(), 1), (null.clone(), 1)],
            &vec![(r1.clone(), 2), (rnull.clone(), 1)],
        )
        .unwrap();
    apply_delta(&mut observed, delta);
    check(
        &p,
        Sources::from([
            (
                RelationId(1),
                vec![(l1.clone(), 1), (l2.clone(), 1), (null.clone(), 1)],
            ),
            (RelationId(2), vec![(r1.clone(), 2), (rnull.clone(), 1)]),
        ]),
        &observed,
        BTreeMap::from([(output(&p, Some(11)), 4), (output(&p, None), 2)]),
    );
    let delta = engine
        .apply(Epoch(1), &vec![(l1.clone(), -1)], &vec![(r1.clone(), -1)])
        .unwrap();
    apply_delta(&mut observed, delta);
    check(
        &p,
        Sources::from([
            (RelationId(1), vec![(l2.clone(), 1), (null.clone(), 1)]),
            (RelationId(2), vec![(r1.clone(), 1), (rnull.clone(), 1)]),
        ]),
        &observed,
        BTreeMap::from([(output(&p, Some(11)), 1), (output(&p, None), 1)]),
    );
    let delta = engine
        .apply(
            Epoch(2),
            &vec![(l2, -1), (null, -1)],
            &vec![(r1, -1), (rnull, -1)],
        )
        .unwrap();
    apply_delta(&mut observed, delta);
    check(
        &p,
        Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
        &observed,
        BTreeMap::new(),
    );
}

#[test]
fn downstream_overflow_rejects_both_inputs_then_retry_succeeds() {
    let p = plan(1);
    let l = row(&schema(1, 2), 1, Some(2));
    let r = row(&schema(3, 4), 1, Some(i64::MAX));
    let safe = row(&schema(3, 4), 1, Some(5));
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![(safe, 1)])
            .unwrap(),
        &[(output(&p, Some(6)), 1)]
    );
}

#[test]
fn projection_collisions_check_retained_result_multiplicity() {
    let p = plan(0);
    let l1 = row(&schema(1, 2), 1, Some(2));
    let l2 = row(&schema(1, 2), 1, Some(3));
    let r = row(&schema(3, 4), 1, Some(9));
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l1.clone(), 1)], &vec![(r, i64::MAX)])
            .unwrap(),
        &[(output(&p, Some(9)), i64::MAX)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(l2.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), &vec![(l1, -1), (l2, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn downstream_output_limit_and_invalid_retraction_leave_both_sides_retryable() {
    let p = plan(0);
    let l = row(&schema(1, 2), 1, Some(2));
    let r1 = row(&schema(3, 4), 1, Some(5));
    let r2 = row(&schema(3, 4), 1, Some(6));
    let mut bounds = limits();
    bounds.output_rows = 1;
    let mut engine = JoinEngine::new(&p, bounds).unwrap();
    assert_eq!(
        engine.apply(
            Epoch(0),
            &vec![(l.clone(), 1)],
            &vec![(r1.clone(), 1), (r2.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r1.clone(), 1)])
            .unwrap(),
        &[(output(&p, Some(5)), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(l.clone(), -2)], &vec![(r2, 1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(l, -1)], &vec![(r1, -1)])
            .unwrap(),
        &[(output(&p, Some(5)), -1)]
    );
}

#[test]
fn zero_column_projection_consolidates_distinct_joined_rows() {
    let joined = Plan::inner_join(
        Plan::source(RelationId(1), schema(1, 2)),
        Plan::source(RelationId(2), schema(3, 4)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::project(joined, vec![]).unwrap();
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let l1 = row(&schema(1, 2), 1, Some(2));
    let l2 = row(&schema(1, 2), 1, Some(3));
    let r = row(&schema(3, 4), 1, Some(5));
    let empty = Row::new(p.schema(), vec![]).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(l1.clone(), 2), (l2.clone(), 1)],
                &vec![(r.clone(), 2)]
            )
            .unwrap(),
        &[(empty.clone(), 6)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(l1, -2), (l2, -1)], &vec![(r, -2)])
            .unwrap(),
        &[(empty, -6)]
    );
}

#[test]
fn retained_projected_result_is_included_in_state_admission() {
    let p = plan(0);
    let mut bounds = limits();
    bounds.state_rows = 2;
    let mut engine = JoinEngine::new(&p, bounds).unwrap();
    let l = row(&schema(1, 2), 1, Some(2));
    let filtered = row(&schema(1, 2), 1, None);
    let r = row(&schema(3, 4), 1, Some(5));
    assert_eq!(
        engine.apply(Epoch(0), &vec![(l, 1)], &vec![(r.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), &vec![(filtered, 1)], &vec![(r, 1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn nested_input_filters_preserve_output_projection() {
    let left = Plan::filter(
        Plan::source(RelationId(1), schema(1, 2)),
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal(0))),
    )
    .unwrap();
    let left = Plan::filter(
        left,
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal(1))),
    )
    .unwrap();
    let joined = Plan::inner_join(
        left,
        Plan::source(RelationId(2), schema(3, 4)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let projected = Plan::project(
        joined,
        vec![Projection {
            id: FieldId(5),
            name: "v".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    let expected = Row::new(projected.schema(), vec![Value::BigInt(4)]).unwrap();
    let mut engine = JoinEngine::new(&projected, limits()).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(row(&schema(1, 2), 1, Some(2)), 1)],
                &vec![(row(&schema(3, 4), 1, Some(4)), 1)]
            )
            .unwrap(),
        &[(expected, 1)]
    );
}

#[test]
fn count_above_join_remains_unsupported() {
    let counted = Plan::count(plan(0), vec![], None, FieldId(99), "count".into()).unwrap();
    assert!(matches!(
        JoinEngine::new(&counted, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn renamed_inputs_compose_with_top_level_filter_and_projection_atomically() {
    let input = schema(1, 2);
    let rename = |source, key, value| {
        Plan::project(
            Plan::source(RelationId(source), input.clone()),
            vec![
                Projection {
                    id: FieldId(key),
                    name: "key".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(value),
                    name: "value".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let joined = Plan::inner_join(
        rename(1, 11, 12),
        rename(2, 21, 22),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap();
    let filtered = Plan::filter(
        joined,
        Expr::Greater(Box::new(Expr::Column(FieldId(12))), Box::new(literal(0))),
    )
    .unwrap();
    let p = Plan::project(
        filtered,
        vec![Projection {
            id: FieldId(30),
            name: "result".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(22))), Box::new(literal(1))),
        }],
    )
    .unwrap();
    let l = row(&input, 7, Some(2));
    let null = row(&input, 7, None);
    let r = row(&input, 7, Some(5));
    let bad = row(&input, 7, Some(i64::MAX));
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    let mut observed = BTreeMap::new();
    apply_delta(
        &mut observed,
        engine
            .apply(
                Epoch(0),
                &vec![(l.clone(), 2), (null.clone(), 1)],
                &vec![(r.clone(), 3)],
            )
            .unwrap(),
    );
    check(
        &p,
        Sources::from([
            (RelationId(1), vec![(l.clone(), 2), (null.clone(), 1)]),
            (RelationId(2), vec![(r.clone(), 3)]),
        ]),
        &observed,
        BTreeMap::from([(output(&p, Some(6)), 6)]),
    );
    let before = observed.clone();
    assert_eq!(
        engine.apply(Epoch(1), &vec![(l.clone(), 1)], &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(observed, before);
    apply_delta(
        &mut observed,
        engine
            .apply(Epoch(1), &vec![(l.clone(), 1)], &vec![(r.clone(), -1)])
            .unwrap(),
    );
    check(
        &p,
        Sources::from([
            (RelationId(1), vec![(l.clone(), 3), (null.clone(), 1)]),
            (RelationId(2), vec![(r.clone(), 2)]),
        ]),
        &observed,
        BTreeMap::from([(output(&p, Some(6)), 6)]),
    );
    apply_delta(
        &mut observed,
        engine
            .apply(Epoch(2), &vec![(l, -3), (null, -1)], &vec![(r, -2)])
            .unwrap(),
    );
    check(
        &p,
        Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
        &observed,
        BTreeMap::new(),
    );
}

#[test]
fn composed_join_accounts_for_renamed_input_plan_storage() {
    let input = schema(1, 2);
    let mut large_name = String::with_capacity(100_000);
    large_name.push('k');
    let left = Plan::project(
        Plan::source(RelationId(1), input.clone()),
        vec![
            Projection {
                id: FieldId(11),
                name: large_name,
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let right = Plan::project(
        Plan::source(RelationId(2), input),
        vec![
            Projection {
                id: FieldId(21),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(22),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(left, right, vec![(FieldId(11), FieldId(21))]).unwrap();
    let p = Plan::project(
        join,
        vec![Projection {
            id: FieldId(30),
            name: "result".into(),
            expr: Expr::Column(FieldId(22)),
        }],
    )
    .unwrap();
    let mut bounds = limits();
    bounds.bytes = 50_000;
    assert!(matches!(JoinEngine::new(&p, bounds), Err(Error::ByteLimit)));
    assert!(JoinEngine::new(&p, limits()).is_ok());
}

#[test]
fn row_limit_covers_projected_result_replacement_peak() {
    let p = plan(0);
    let l = row(&schema(1, 2), 1, Some(2));
    let old = row(&schema(3, 4), 1, Some(5));
    let new = row(&schema(3, 4), 1, Some(4));
    let mut bounds = limits();
    bounds.state_rows = 4;
    let mut engine = JoinEngine::new(&p, bounds).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(old.clone(), 1)])
            .unwrap(),
        &[(output(&p, Some(5)), 1)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(old.clone(), -1), (new, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(old, -1)]).unwrap(),
        &[(output(&p, Some(5)), -1)]
    );
}
