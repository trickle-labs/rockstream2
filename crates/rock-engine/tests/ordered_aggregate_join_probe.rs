use rock_algebra::{AggregateSlot, EvaluationError, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
fn field(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn joined_slots_match_raw_cuts_and_cancel_wide_changes() {
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(7)]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 3).unwrap()),
        ],
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::ordered_aggregates(
        join,
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(5),
                name: "all".into(),
            },
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(6),
                name: "x".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let out = |count: i64| {
        Row::new(
            plan.schema(),
            vec![
                Value::BigInt(count),
                Value::BigInt(count),
                if count == 0 {
                    Value::Null
                } else {
                    Value::Numeric(
                        ScaledNumeric::new(
                            NumericInteger::from(count) * NumericInteger::from(3),
                            2,
                        )
                        .unwrap(),
                    )
                },
            ],
        )
        .unwrap()
    };
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(e.output(), &vec![(out(0), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), 1)],
            &vec![(right.clone(), i64::MAX)]
        )
        .unwrap(),
        &vec![(out(0), -1), (out(i64::MAX), 1)]
    );
    let left_change = vec![(left.clone(), i64::MAX - 1)];
    let right_change = vec![(right.clone(), -(i64::MAX - 1))];
    assert!(
        e.apply(Epoch(1), &left_change, &right_change)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(left.clone(), -i64::MAX)],
            &vec![(right.clone(), -1)]
        )
        .unwrap(),
        &vec![(out(i64::MAX), -1), (out(0), 1)]
    );
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(left, 1)]),
                (RelationId(2), vec![(right, 1)])
            ]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        ),
        Err(EvaluationError::UnsupportedPlan)
    );
}

#[test]
fn nullable_count_does_not_limit_joined_wide_decimal_sum() {
    let d = DecimalType::new(38, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id), Value::Null]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(
                Decimal::new(d, 99_999_999_999_999_999_999_999_999_999_999_999_999).unwrap(),
            ),
        ],
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let plan = Plan::ordered_aggregates(
        join,
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(7),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let empty = Row::new(plan.schema(), vec![Value::BigInt(0), Value::Null]).unwrap();
    // Independently calculated integer coefficient 8 * (2^63-1)^2 * (10^38-1), base 10^9.
    let exact = ScaledNumeric::try_from_limbs(
        &[
            139990008, 824737726, 123073220, 435266158, 998519, 526227386, 692677917, 473384187,
            68056,
        ],
        false,
        2,
    )
    .unwrap();
    assert!(exact.wide_coefficient().is_some());
    assert_eq!(exact.scale(), 2);
    let result = Row::new(plan.schema(), vec![Value::BigInt(0), Value::Numeric(exact)]).unwrap();
    let batch = (0..8).map(|id| (left(id), i64::MAX)).collect::<Vec<_>>();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &batch, &vec![(right.clone(), i64::MAX)])
            .unwrap(),
        &vec![(empty.clone(), -1), (result.clone(), 1)]
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(left(0), -i64::MAX), (left(0), -1)],
            &vec![]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let drain = (0..8).map(|id| (left(id), -i64::MAX)).collect::<Vec<_>>();
    assert_eq!(
        e.apply(Epoch(1), &drain, &vec![(right, -i64::MAX)])
            .unwrap(),
        &vec![(result, -1), (empty, 1)]
    );
}

#[test]
fn projected_ordered_join_initializes_and_emits_projected_results() {
    use rock_algebra::{Expr, Projection};
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let aggregate = Plan::ordered_aggregates(
        join,
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(4),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let projected = Plan::project(
        aggregate,
        vec![Projection {
            id: FieldId(6),
            name: "s".into(),
            expr: Expr::Column(FieldId(5)),
        }],
    )
    .unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 250).unwrap()),
        ],
    )
    .unwrap();
    let empty = Row::new(projected.schema(), vec![Value::Null]).unwrap();
    let value = Row::new(
        projected.schema(),
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(250), 2).unwrap(),
        )],
    )
    .unwrap();
    let mut engine = JoinCountEngine::new(&projected, limits()).unwrap();
    assert_eq!(engine.output(), &vec![(empty.clone(), 1)]);
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(left.clone(), 1)],
                &vec![(right.clone(), 1)]
            )
            .unwrap(),
        &vec![(empty.clone(), -1), (value.clone(), 1)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(left, -1)], &vec![(right, -1)])
            .unwrap(),
        &vec![(empty, 1), (value, -1)]
    );
}
