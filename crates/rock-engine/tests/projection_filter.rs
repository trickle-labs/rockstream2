use std::collections::BTreeMap;

use rock_algebra::{Expr, Plan, Projection, Sources};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Value};
use rock_engine::{Engine, Error, Limits, SumEngine};

fn field(id: u64, name: &str, data_type: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    }
}

fn schema() -> rock_core::Schema {
    rock_core::Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "x", LogicalType::BigInt, true),
    ])
    .unwrap()
}

fn row(id: i64, x: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![Value::BigInt(id), x.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}

fn literal(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}

fn plan() -> Plan {
    let input = Plan::source(RelationId(1), schema());
    let filtered = Plan::filter(
        input,
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal(1))),
    )
    .unwrap();
    Plan::project(
        filtered,
        vec![Projection {
            id: FieldId(3),
            name: "y".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(literal(1))),
        }],
    )
    .unwrap()
}

fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 16,
        output_rows: 16,
        bytes: 100_000,
        work: 100_000,
    }
}

fn result(n: i64) -> Row {
    Row::new(&plan().schema().clone(), vec![Value::BigInt(n)]).unwrap()
}

fn apply_delta(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        let next = bag.get(row).copied().unwrap_or(0) + weight;
        if next == 0 {
            bag.remove(row);
        } else {
            bag.insert(row.clone(), next);
        }
    }
}

#[test]
fn invisible_projection_collision_and_scalar_order() {
    let input = || Plan::source(RelationId(1), schema());
    let project = |plan: Plan, expr| {
        Plan::project(
            plan,
            vec![Projection {
                id: FieldId(3),
                name: "value".into(),
                expr,
            }],
        )
        .unwrap()
    };
    let false_expr = || Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let projected = project(input(), Expr::Column(FieldId(2)));
    let masked = Plan::filter(projected.clone(), false_expr()).unwrap();
    let changes = vec![(row(1, Some(1)), i64::MAX), (row(2, Some(1)), 1)];
    assert_eq!(
        Engine::new(&masked, limits())
            .unwrap()
            .apply(Epoch(0), RelationId(1), &changes),
        Ok(&[][..])
    );
    assert_eq!(
        Engine::new(&projected, limits())
            .unwrap()
            .apply(Epoch(0), RelationId(1), &changes),
        Err(Error::Overflow)
    );
    let scalar = || Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(literal(1)));
    let eager = Plan::filter(project(input(), scalar()), false_expr()).unwrap();
    let masked = project(Plan::filter(input(), false_expr()).unwrap(), scalar());
    let bad = vec![(row(1, Some(i64::MAX)), 1)];
    assert_eq!(
        Engine::new(&eager, limits())
            .unwrap()
            .apply(Epoch(0), RelationId(1), &bad),
        Err(Error::Overflow)
    );
    assert_eq!(
        Engine::new(&masked, limits())
            .unwrap()
            .apply(Epoch(0), RelationId(1), &bad),
        Ok(&[][..])
    );
}

#[test]
fn projection_filter_emits_complete_epoch_changes_and_retries_after_error() {
    let plan = plan();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let mut observed = BTreeMap::new();
    let mut source = BTreeMap::new();
    let first = vec![
        (row(1, Some(2)), 2),
        (row(2, Some(2)), 1),
        (row(3, None), 1),
        (row(4, Some(1)), 1),
    ];
    let delta = engine.apply(Epoch(0), RelationId(1), &first).unwrap();
    assert_eq!(delta, &vec![(result(3), 3)]);
    apply_delta(&mut observed, delta);
    for (row, count) in first {
        source.insert(row, count);
    }
    let sources = Sources::from([(
        RelationId(1),
        source.iter().map(|(r, n)| (r.clone(), *n)).collect(),
    )]);
    assert_eq!(observed, evaluate(&plan, &sources).unwrap());

    let second = vec![(row(1, Some(2)), -1), (row(5, Some(5)), 1)];
    let delta = engine.apply(Epoch(1), RelationId(1), &second).unwrap();
    assert_eq!(delta, &vec![(result(3), -1), (result(6), 1)]);
    apply_delta(&mut observed, delta);
    source.insert(row(1, Some(2)), 1);
    source.insert(row(5, Some(5)), 1);
    let sources = Sources::from([(
        RelationId(1),
        source.iter().map(|(r, n)| (r.clone(), *n)).collect(),
    )]);
    assert_eq!(observed, evaluate(&plan, &sources).unwrap());

    let bad = vec![(row(6, Some(6)), 1), (row(7, Some(i64::MAX)), 1)];
    assert_eq!(
        engine.apply(Epoch(2), RelationId(1), &bad),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(
        engine.apply(Epoch(2), RelationId(1), &vec![(row(99, Some(2)), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = engine
        .apply(Epoch(2), RelationId(1), &vec![(row(6, Some(6)), 1)])
        .unwrap();
    assert_eq!(delta, &vec![(result(7), 1)]);
    apply_delta(&mut observed, delta);
    source.insert(row(6, Some(6)), 1);
    let sources = Sources::from([(
        RelationId(1),
        source.iter().map(|(r, n)| (r.clone(), *n)).collect(),
    )]);
    assert_eq!(observed, evaluate(&plan, &sources).unwrap());
    assert!(
        engine
            .apply(Epoch(3), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(4));
}

#[test]
fn rejects_budgets_and_wrong_epoch_without_advancing() {
    let plan = plan();
    let mut tight = limits();
    tight.output_rows = 0;
    let mut engine = Engine::new(&plan, tight).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row(1, Some(2)), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![]),
        Err(Error::WrongEpoch)
    );
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(1, None), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(1));
}

#[test]
fn consolidated_input_and_output_overflow_rejection_are_atomic() {
    let plan = plan();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let item = row(1, Some(2));
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![
                    (item.clone(), i64::MAX),
                    (item.clone(), 1),
                    (item.clone(), -1)
                ]
            )
            .unwrap(),
        &vec![(result(3), i64::MAX)]
    );
    let other = row(2, Some(2));
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(other.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(item, -1), (other, 1)])
            .unwrap(),
        &vec![]
    );
}

#[test]
fn state_and_work_exhaustion_leave_the_epoch_retryable() {
    let plan = plan();
    let mut bounds = limits();
    bounds.state_rows = 1;
    let mut engine = Engine::new(&plan, bounds).unwrap();
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(1, Some(2)), 1), (row(2, Some(2)), 1)]
        ),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(1, Some(2)), 1)])
            .unwrap(),
        &vec![(result(3), 1)]
    );

    bounds.work = 20;
    let mut engine = Engine::new(&plan, bounds).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row(1, Some(2)), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn oversized_text_is_rejected_before_state_change() {
    let text_schema =
        rock_core::Schema::new(vec![field(4, "text", LogicalType::BinaryUtf8V1, false)]).unwrap();
    let plan = Plan::source(RelationId(2), text_schema.clone());
    let mut bounds = limits();
    bounds.bytes = 5_000;
    let mut engine = Engine::new(&plan, bounds).unwrap();
    let large = Row::new(&text_schema, vec![Value::Text("x".repeat(10_000))]).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(2), &vec![(large, 1)]),
        Err(Error::ByteLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    let mut overallocated = String::with_capacity(10_000);
    overallocated.push('x');
    let large_backing = Row::new(&text_schema, vec![Value::Text(overallocated)]).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(2), &vec![(large_backing, 1)]),
        Err(Error::ByteLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    let small = Row::new(&text_schema, vec![Value::Text("x".into())]).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(2), &vec![(small.clone(), 1)])
            .unwrap(),
        &vec![(small, 1)]
    );
}

#[test]
fn deep_expression_exhaustion_rejects_and_empty_epoch_can_retry() {
    let input = Plan::source(RelationId(1), schema());
    let mut expr = Expr::Column(FieldId(2));
    for _ in 0..128 {
        expr = Expr::Add(Box::new(expr), Box::new(literal(1)));
    }
    let plan = Plan::project(
        input,
        vec![Projection {
            id: FieldId(3),
            name: "y".into(),
            expr,
        }],
    )
    .unwrap();
    assert!(matches!(
        Engine::new(&plan, limits()),
        Err(Error::WorkLimit)
    ));
}

#[test]
fn a_cancelled_overflowing_row_is_not_evaluated() {
    let plan = plan();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let overflowing = row(8, Some(i64::MAX));
    assert!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(overflowing.clone(), 1), (overflowing, -1)]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(1));
}

#[test]
fn retained_plan_allocations_are_admitted() {
    let mut large_name = String::with_capacity(10_000);
    large_name.push('x');
    let large_schema = rock_core::Schema::new(vec![Field {
        id: FieldId(1),
        name: large_name,
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let plan = Plan::source(RelationId(1), large_schema);
    let mut bounds = limits();
    bounds.bytes = 5_000;
    assert!(matches!(Engine::new(&plan, bounds), Err(Error::ByteLimit)));

    let mut large_literal = String::with_capacity(10_000);
    large_literal.push('x');
    let input = Plan::source(RelationId(1), schema());
    let plan = Plan::project(
        input,
        vec![Projection {
            id: FieldId(3),
            name: "value".into(),
            expr: Expr::Literal {
                value: Value::Text(large_literal),
                data_type: LogicalType::BinaryUtf8V1,
            },
        }],
    )
    .unwrap();
    assert!(matches!(Engine::new(&plan, bounds), Err(Error::ByteLimit)));
}

#[test]
fn oversized_input_vec_capacity_is_charged() {
    let plan = plan();
    let mut bounds = limits();
    bounds.bytes = 5_000;
    let mut engine = Engine::new(&plan, bounds).unwrap();
    let mut input = Vec::with_capacity(10_000);
    input.push((row(1, Some(2)), 1));
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &input),
        Err(Error::ByteLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(1, Some(2)), 1)])
            .unwrap(),
        &[(result(3), 1)]
    );
}

#[test]
fn unsupported_join_is_rejected_during_engine_construction() {
    let left = Plan::source(RelationId(1), schema());
    let right_schema =
        rock_core::Schema::new(vec![field(3, "other", LogicalType::BigInt, true)]).unwrap();
    let right = Plan::source(RelationId(2), right_schema);
    let plan = Plan::inner_join(left, right, vec![(FieldId(2), FieldId(3))]).unwrap();
    assert!(matches!(
        Engine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

fn evaluate(
    plan: &rock_algebra::Plan,
    sources: &rock_algebra::Sources,
) -> Result<rock_algebra::Bag, rock_algebra::EvaluationError> {
    rock_algebra::evaluate(
        plan,
        sources,
        rock_algebra::ReferenceLimits {
            work: 10_000_000,
            rows: 100_000,
            bytes: 100_000_000,
        },
    )
}

#[test]
fn union_all_accepts_sources_and_sum_still_rejects_it() {
    let plan = Plan::union_all(
        Plan::source(RelationId(1), schema()),
        Plan::source(RelationId(2), schema()),
    )
    .unwrap();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let left = vec![(row(1, Some(2)), 1)];
    let right = vec![(row(2, Some(3)), 1)];
    assert_eq!(
        engine
            .apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &right)])
            .unwrap(),
        &[(row(1, Some(2)), 1), (row(2, Some(3)), 1)]
    );
    assert!(matches!(
        SumEngine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn linear_engine_rejects_count_plans() {
    let plan = Plan::count(
        Plan::source(RelationId(1), schema()),
        vec![],
        None,
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    assert!(matches!(
        Engine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn zero_weight_rows_are_validated_before_atomic_commit() {
    let plan = plan();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let valid = row(1, Some(2));
    let invalid_schema = rock_core::Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "x", LogicalType::Boolean, false),
    ])
    .unwrap();
    let invalid = Row::new(
        &invalid_schema,
        vec![Value::BigInt(2), Value::Boolean(true)],
    )
    .unwrap();
    assert!(matches!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(valid.clone(), 1), (invalid, 0)]
        ),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(valid.clone(), 1)])
            .unwrap(),
        &vec![(result(3), 1)]
    );
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row(3, Some(4)), 0)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(2), RelationId(1), &vec![(row(3, Some(4)), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(valid, -1)])
            .unwrap(),
        &vec![(result(3), -1)]
    );
}

#[test]
fn invalid_source_retraction_precedes_other_row_expression_overflow() {
    let plan = Plan::project(
        Plan::source(RelationId(1), schema()),
        vec![Projection {
            id: FieldId(3),
            name: "incremented".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(literal(1))),
        }],
    )
    .unwrap();
    let changes = vec![(row(1, Some(i64::MAX)), 1), (row(2, Some(0)), -1)];
    let sources = Sources::from([(RelationId(1), changes.clone())]);
    assert_eq!(
        evaluate(&plan, &sources),
        Err(rock_algebra::EvaluationError::InvalidMultiplicity)
    );
    let mut engine = Engine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &changes),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row(3, Some(0)), 1)]),
        Ok(&[(Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap(), 1)][..])
    );
}
