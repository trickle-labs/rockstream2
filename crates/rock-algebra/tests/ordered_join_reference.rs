//! Raw snapshot controls for joined ordered aggregate slots.
use rock_algebra::{AggregateSlot, EvaluationError, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use std::collections::BTreeMap;
fn f(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn lim() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn setup(star: bool, grouped: bool) -> (Plan, Schema, Schema) {
    let d = DecimalType::new(38, 2).unwrap();
    let l = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(4, LogicalType::BigInt),
        f(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let mut slots = vec![
        AggregateSlot::Count {
            field: FieldId(3),
            id: FieldId(6),
            name: "count".into(),
        },
        AggregateSlot::SumDecimal {
            field: FieldId(5),
            id: FieldId(7),
            name: "sum".into(),
        },
    ];
    if star {
        slots.insert(
            0,
            AggregateSlot::CountStar {
                id: FieldId(8),
                name: "all".into(),
            },
        );
    }
    (
        Plan::ordered_aggregates(j, if grouped { vec![FieldId(2)] } else { vec![] }, slots)
            .unwrap(),
        l,
        r,
    )
}
#[test]
fn empty_null_support_wide_sum_and_count_star_overflow() {
    let (p, l, r) = setup(false, false);
    let d = DecimalType::new(38, 2).unwrap();
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id), Value::Null]).unwrap();
    let right = |value: Option<i128>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(1),
                value.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
            ],
        )
        .unwrap()
    };
    let out = |sum| Row::new(p.schema(), vec![Value::BigInt(0), sum]).unwrap();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(
        evaluate(&p, &empty, lim()).unwrap(),
        BTreeMap::from([(out(Value::Null), 1)])
    );
    let a = (0..8).map(|id| (left(id), i64::MAX)).collect::<Vec<_>>();
    let null = Sources::from([
        (RelationId(1), a.clone()),
        (RelationId(2), vec![(right(None), i64::MAX)]),
    ]);
    assert_eq!(
        evaluate(&p, &null, lim()).unwrap(),
        BTreeMap::from([(out(Value::Null), 1)])
    );
    let expected = ScaledNumeric::try_from_limbs(
        &[
            139990008, 824737726, 123073220, 435266158, 998519, 526227386, 692677917, 473384187,
            68056,
        ],
        false,
        2,
    )
    .unwrap();
    assert!(expected.wide_coefficient().is_some());
    let src = Sources::from([
        (RelationId(1), a.clone()),
        (
            RelationId(2),
            vec![(
                right(Some(99_999_999_999_999_999_999_999_999_999_999_999_999)),
                i64::MAX,
            )],
        ),
    ]);
    let actual = evaluate(&p, &src, lim()).unwrap();
    let [Value::BigInt(0), Value::Numeric(got)] = actual.keys().next().unwrap().values() else {
        panic!("output")
    };
    assert_eq!(got.to_string(), expected.to_string());
    assert_eq!(got.scale(), 2);
    let (star, _, _) = setup(true, false);
    assert_eq!(
        evaluate(&star, &null, lim()),
        Err(EvaluationError::Overflow)
    );
}
#[test]
fn grouped_cartesian_products_null_keys_and_empty() {
    let (p, l, r) = setup(true, true);
    let d = DecimalType::new(38, 2).unwrap();
    let left = |k: Option<i64>, g, x: Option<i64>| {
        Row::new(
            &l,
            vec![
                k.map_or(Value::Null, Value::BigInt),
                Value::BigInt(g),
                x.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let right = |k: Option<i64>, v: Option<i128>| {
        Row::new(
            &r,
            vec![
                k.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert!(evaluate(&p, &empty, lim()).unwrap().is_empty());
    let s = Sources::from([
        (
            RelationId(1),
            vec![
                (left(Some(1), 10, Some(7)), 2),
                (left(Some(1), 20, None), 1),
                (left(None, 30, Some(7)), 1),
            ],
        ),
        (
            RelationId(2),
            vec![
                (right(Some(1), Some(125)), 3),
                (right(Some(1), None), 1),
                (right(None, Some(4)), 1),
            ],
        ),
    ]);
    let numeric = |n: i128| Value::Numeric(ScaledNumeric::new(n.into(), 2).unwrap());
    let row = |g, all, count, sum| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(g),
                Value::BigInt(all),
                Value::BigInt(count),
                sum,
            ],
        )
        .unwrap()
    };
    assert_eq!(
        evaluate(&p, &s, lim()).unwrap(),
        BTreeMap::from([
            (row(10, 8, 8, numeric(750)), 1),
            (row(20, 4, 0, numeric(375)), 1)
        ])
    );
}

#[test]
fn invalid_sources_and_reference_limits_fail_closed() {
    let (plan, left, right) = setup(false, false);
    let l = Row::new(&left, vec![Value::BigInt(1), Value::BigInt(1), Value::Null]).unwrap();
    let r = Row::new(&right, vec![Value::BigInt(1), Value::Null]).unwrap();
    let invalid = Sources::from([
        (RelationId(1), vec![(l.clone(), 1)]),
        (RelationId(2), vec![(r.clone(), -1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &invalid, lim()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let valid = Sources::from([(RelationId(1), vec![(l, 1)]), (RelationId(2), vec![(r, 1)])]);
    let base = lim();
    assert!(matches!(
        evaluate(&plan, &valid, ReferenceLimits { rows: 0, ..base }),
        Err(EvaluationError::RowLimit)
    ));
    assert!(matches!(
        evaluate(&plan, &valid, ReferenceLimits { bytes: 0, ..base }),
        Err(EvaluationError::ByteLimit)
    ));
    assert!(matches!(
        evaluate(&plan, &valid, ReferenceLimits { work: 0, ..base }),
        Err(EvaluationError::WorkLimit)
    ));
}

#[test]
fn paired_wide_same_result_after_simultaneous_swap() {
    let (plan, left, right) = setup(true, false);
    let d = DecimalType::new(38, 2).unwrap();
    let l = Row::new(
        &left,
        vec![Value::BigInt(1), Value::BigInt(1), Value::BigInt(2)],
    )
    .unwrap();
    let r = Row::new(
        &right,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 3).unwrap()),
        ],
    )
    .unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(i64::MAX),
            Value::BigInt(i64::MAX),
            Value::Numeric(ScaledNumeric::new((i128::from(i64::MAX) * 3).into(), 2).unwrap()),
        ],
    )
    .unwrap();
    for (lw, rw) in [(1, i64::MAX), (i64::MAX, 1)] {
        let sources = Sources::from([
            (RelationId(1), vec![(l.clone(), lw)]),
            (RelationId(2), vec![(r.clone(), rw)]),
        ]);
        assert_eq!(
            evaluate(&plan, &sources, lim()).unwrap(),
            BTreeMap::from([(expected.clone(), 1)])
        );
    }
}

#[test]
fn positional_aliases_preserve_empty_global_count() {
    use rock_algebra::{Expr, Projection};
    let (_, l, r) = setup(false, false);
    let left = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        (1..=3)
            .map(|id| Projection {
                id: FieldId(id),
                name: format!("alias{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    let join = Plan::inner_join(
        left,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let plan = Plan::ordered_aggregates(
        join,
        vec![],
        vec![AggregateSlot::CountStar {
            id: FieldId(9),
            name: "n".into(),
        }],
    )
    .unwrap();
    let sources = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(
        evaluate(&plan, &sources, lim()).unwrap(),
        BTreeMap::from([(zero, 1)])
    );
    let lrow = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(2), Value::Null]).unwrap();
    let rrow = Row::new(&r, vec![Value::BigInt(1), Value::Null]).unwrap();
    let bad_right = Sources::from([
        (RelationId(1), vec![(lrow.clone(), 1)]),
        (RelationId(2), vec![(rrow.clone(), -1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &bad_right, lim()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let bad_left = Sources::from([
        (RelationId(1), vec![(lrow.clone(), -1)]),
        (RelationId(2), vec![(rrow.clone(), 1)]),
    ]);
    assert_eq!(
        evaluate(&plan, &bad_left, lim()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let valid = Sources::from([
        (RelationId(1), vec![(lrow.clone(), 1)]),
        (RelationId(2), vec![(rrow.clone(), 1)]),
    ]);
    let max = Row::new(plan.schema(), vec![Value::BigInt(i64::MAX)]).unwrap();
    for (a, b) in [(1, i64::MAX), (i64::MAX, 1)] {
        let snapshot = Sources::from([
            (RelationId(1), vec![(lrow.clone(), a)]),
            (RelationId(2), vec![(rrow.clone(), b)]),
        ]);
        assert_eq!(
            evaluate(&plan, &snapshot, lim()).unwrap(),
            BTreeMap::from([(max.clone(), 1)])
        );
    }
    let overflow = Sources::from([
        (RelationId(1), vec![(lrow, i64::MAX)]),
        (RelationId(2), vec![(rrow, i64::MAX)]),
    ]);
    assert_eq!(
        evaluate(&plan, &overflow, lim()),
        Err(EvaluationError::Overflow)
    );
    assert!(matches!(
        evaluate(&plan, &valid, ReferenceLimits { work: 0, ..lim() }),
        Err(EvaluationError::WorkLimit)
    ));
    assert!(matches!(
        evaluate(&plan, &valid, ReferenceLimits { bytes: 0, ..lim() }),
        Err(EvaluationError::ByteLimit)
    ));
    assert!(matches!(
        evaluate(&plan, &valid, ReferenceLimits { rows: 0, ..lim() }),
        Err(EvaluationError::RowLimit)
    ));
}

#[test]
fn empty_right_charges_left_snapshot_iteration() {
    let (plan, left, _) = setup(false, false);
    let rows = (0..3)
        .map(|id| {
            (
                Row::new(
                    &left,
                    vec![Value::BigInt(1), Value::BigInt(id), Value::Null],
                )
                .unwrap(),
                1,
            )
        })
        .collect();
    let sources = Sources::from([(RelationId(1), rows), (RelationId(2), vec![])]);
    // Fixed after measuring this input; removing the three-row scan makes 2842 pass.
    assert_eq!(
        evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                work: 2842,
                ..lim()
            }
        ),
        Err(EvaluationError::WorkLimit)
    );
    assert!(
        evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                work: 2843,
                ..lim()
            }
        )
        .is_ok()
    );
}

#[test]
fn aliased_numeric_payload_remains_fenced() {
    use rock_algebra::{Expr, Projection};
    let left_schema =
        Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::Numeric)]).unwrap();
    let right_schema = Schema::new(vec![f(3, LogicalType::BigInt)]).unwrap();
    let left = Plan::project(
        Plan::source(RelationId(1), left_schema),
        (1..=2)
            .map(|id| Projection {
                id: FieldId(id),
                name: format!("a{id}"),
                expr: Expr::Column(FieldId(id)),
            })
            .collect(),
    )
    .unwrap();
    let join = Plan::inner_join(
        left,
        Plan::source(RelationId(2), right_schema),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::ordered_aggregates(
        join,
        vec![],
        vec![AggregateSlot::CountStar {
            id: FieldId(4),
            name: "n".into(),
        }],
    )
    .unwrap();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(
        evaluate(&plan, &empty, lim()),
        Err(EvaluationError::UnsupportedPlan)
    );
}
