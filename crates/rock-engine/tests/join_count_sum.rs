use rock_algebra::{Expr, Plan, Projection};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{
    AvgEngine, CountEngine, Engine, Error, JoinCountEngine, JoinEngine, Limits, SumEngine,
};
use std::collections::BTreeMap;

fn ungrouped(scale: i16) -> (Plan, Schema, Schema) {
    let schema = |id, ty| {
        Schema::new(vec![Field {
            id: FieldId(id),
            name: "v".into(),
            data_type: ty,
            nullable: false,
        }])
        .unwrap()
    };
    let left = schema(1, LogicalType::BigInt);
    let right = Schema::new(vec![
        Field {
            id: FieldId(2),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::Decimal(DecimalType::new(38, scale).unwrap()),
            nullable: true,
        },
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let p = Plan::count_sum_decimal(
        join,
        vec![],
        FieldId(3),
        FieldId(4),
        "count".into(),
        FieldId(5),
        "sum".into(),
    )
    .unwrap();
    (p, left, right)
}

fn limits() -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 8,
        output_rows: 8,
        bytes: 1_000_000,
        work: 100_000_000,
    }
}

#[test]
fn only_join_count_accepts_the_paired_plan() {
    let (p, _, _) = ungrouped(2);
    let limits = limits();
    let projected = Plan::project(
        p.clone(),
        vec![Projection {
            id: FieldId(6),
            name: "count".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    for plan in [&p, &projected] {
        assert!(matches!(
            Engine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            CountEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            SumEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            AvgEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
        assert!(matches!(
            JoinEngine::new(plan, limits),
            Err(Error::UnsupportedPlan)
        ));
    }
    assert!(JoinCountEngine::new(&p, limits).is_ok());
    assert!(matches!(
        JoinCountEngine::new(&projected, limits),
        Err(Error::UnsupportedPlan)
    ));
}

fn amount(schema: &Schema, cents: Option<i128>) -> Row {
    let LogicalType::Decimal(ty) = schema.fields()[1].data_type else {
        panic!("amount type")
    };
    let value = cents.map_or(Value::Null, |n| {
        Value::Decimal(Decimal::new(ty, n).unwrap())
    });
    Row::new(schema, vec![Value::BigInt(1), value]).unwrap()
}

fn result(plan: &Plan, count: i64, coefficient: Option<i128>) -> Row {
    let value = coefficient.map_or(Value::Null, |n| {
        Value::Numeric(ScaledNumeric::new(n.into(), 2).unwrap())
    });
    Row::new(plan.schema(), vec![Value::BigInt(count), value]).unwrap()
}

#[test]
fn count_only_changes_null_sum_and_retracts_to_empty() {
    let (p, left, right) = ungrouped(2);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
    let null = amount(&right, None);
    let value = amount(&right, Some(-100));
    let zero = result(&p, 0, None);
    let two = result(&p, 2, None);
    let three = result(&p, 3, Some(-100));
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(null.clone(), 2)])
            .unwrap(),
        &[(zero.clone(), -1), (two.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(value.clone(), 1)])
            .unwrap(),
        &[(two, -1), (three.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(l, -1)], &vec![(null, -2), (value, -1)])
            .unwrap(),
        &[(three, -1), (zero, 1)]
    );
    assert_eq!(e.current_results().unwrap(), [(result(&p, 0, None), 1)]);
}

#[test]
fn projected_scalar_read_charges_work_and_survives_rejection() {
    let (p, left, right) = ungrouped(2);
    let p = Plan::project(
        p,
        vec![
            Projection {
                id: FieldId(6),
                name: "sum".into(),
                expr: Expr::Column(FieldId(5)),
            },
            Projection {
                id: FieldId(7),
                name: "count".into(),
                expr: Expr::Column(FieldId(4)),
            },
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let empty = Row::new(p.schema(), vec![Value::Null, Value::BigInt(0)]).unwrap();
    assert_eq!(e.output(), &[(empty.clone(), 1)]);
    assert!(e.apply(Epoch(0), &vec![], &vec![]).unwrap().is_empty());
    let (rows, work) = e.current_results_bounded(usize::MAX);
    assert_eq!(rows.unwrap(), [(empty.clone(), 1)]);
    assert!(work > 0);
    let (refused, charged) = e.current_results_bounded(work - 1);
    assert_eq!(refused, Err(Error::WorkLimit));
    assert!(charged > 0 && charged < work);
    assert_eq!(
        e.current_results_bounded(work),
        (Ok(vec![(empty.clone(), 1)]), work)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.output().is_empty());

    let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
    let r = amount(&right, Some(123));
    let sum = Value::Numeric(ScaledNumeric::new(246.into(), 2).unwrap());
    let full = Row::new(p.schema(), vec![sum, Value::BigInt(2)]).unwrap();
    assert_eq!(
        e.apply(Epoch(1), &vec![(l.clone(), 1)], &vec![(r, 2)])
            .unwrap(),
        &[(empty.clone(), -1), (full.clone(), 1)]
    );
    assert_eq!(e.current_results().unwrap(), [(full.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(2), &vec![(l.clone(), -2)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.current_results().unwrap(), [(full.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(2), &vec![(l, -1)], &vec![]).unwrap(),
        &[(full, -1), (empty.clone(), 1)]
    );
    assert_eq!(e.current_results().unwrap(), [(empty, 1)]);
}

#[test]
fn late_count_overflow_discards_both_aggregates_and_allows_same_epoch_retry() {
    let (p, left, right) = ungrouped(2);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let max = i64::MAX;
    let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
    let one = amount(&right, Some(1));
    let ten = amount(&right, Some(10));
    let old = result(&p, max - 1, Some(i128::from(max) - 1));
    let initial = [(result(&p, 0, None), -1), (old.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![(one, max - 1)])
            .unwrap(),
        &initial
    );
    // Each joined row fits i64 and SUM is prepared. Final COUNT(*) exceeds BIGINT.
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(ten.clone(), 2)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &initial);
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(ten, 1)]).unwrap(),
        &[(old, -1), (result(&p, max, Some(i128::from(max) + 9)), 1)]
    );
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn wide_sum_changes_sign_at_constant_maximum_count() {
    let (p, left, right) = ungrouped(2);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
    let coefficient = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    let positive = amount(&right, Some(coefficient));
    let negative = amount(&right, Some(-coefficient));
    let wide: rock_core::NumericInteger =
        "922337203685477580699999999999999999990776627963145224193"
            .parse()
            .unwrap();
    let expected = |n| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(i64::MAX),
                Value::Numeric(ScaledNumeric::new(n, 2).unwrap()),
            ],
        )
        .unwrap()
    };
    let prior = expected(wide);
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![(positive.clone(), i64::MAX)])
            .unwrap(),
        &[(result(&p, 0, None), -1), (prior.clone(), 1)]
    );
    let changes = e
        .apply(
            Epoch(1),
            &vec![],
            &vec![(negative, i64::MAX), (positive, -i64::MAX)],
        )
        .unwrap();
    assert_eq!(changes, &[(prior, -1), (expected(-wide), 1)]);
    for (row, _) in changes {
        let Value::Numeric(sum) = &row.values()[1] else {
            panic!("expected numeric sum")
        };
        assert_eq!(sum.scale(), 2);
    }
}

#[test]
fn extreme_decimal_scales_preserve_the_coefficient_and_display() {
    for scale in [-1000, 1000] {
        let (p, left, right) = ungrouped(scale);
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
        let r = amount(&right, Some(1));
        let changes = e
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
            .unwrap();
        let [(_, -1), (added, 1)] = changes else {
            panic!("replaced empty aggregate")
        };
        let [Value::BigInt(1), Value::Numeric(sum)] = added.values() else {
            panic!("paired result")
        };
        assert_eq!(
            sum.try_coefficient().unwrap(),
            rock_core::NumericInteger::from(1)
        );
        assert_eq!(sum.scale(), scale);
        let expected = if scale < 0 {
            format!("1{}", "0".repeat(1000))
        } else {
            format!("0.{}1", "0".repeat(999))
        };
        assert_eq!(sum.to_string(), expected);
        let changes = e.apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)]).unwrap();
        let [(_, -1), (empty, 1)] = changes else {
            panic!("returned to empty aggregate")
        };
        assert_eq!(empty.values(), &[Value::BigInt(0), Value::Null]);
    }
}

#[test]
fn joined_sum_combines_precision_38_extreme_scale_and_maximum_count() {
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let exact: rock_core::NumericInteger =
        "922337203685477580699999999999999999990776627963145224193"
            .parse()
            .unwrap();

    for scale in [-1000, 1000] {
        let (p, left, right) = ungrouped(scale);
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
        let r = amount(&right, Some(max));
        let empty = result(&p, 0, None);
        let empty_sources = rock_algebra::Sources::from([
            (RelationId(1), Vec::<(Row, i64)>::new()),
            (RelationId(2), Vec::<(Row, i64)>::new()),
        ]);
        let reference_limits = rock_algebra::ReferenceLimits {
            rows: 64,
            bytes: 1_000_000,
            work: 100_000_000,
        };
        let empty_reference = rock_algebra::evaluate(&p, &empty_sources, reference_limits).unwrap();
        assert_eq!(
            empty_reference,
            rock_algebra::Bag::from([(empty.clone(), 1)])
        );
        let expected = Row::new(
            p.schema(),
            vec![
                Value::BigInt(i64::MAX),
                Value::Numeric(ScaledNumeric::new(exact, scale).unwrap()),
            ],
        )
        .unwrap();

        assert_eq!(e.output(), &[(empty.clone(), 1)]);
        let mut observed = BTreeMap::from([(empty.clone(), 1)]);
        let delta = e
            .apply(
                Epoch(0),
                &vec![(l.clone(), 1)],
                &vec![(r.clone(), i64::MAX)],
            )
            .unwrap();
        assert_eq!(delta, &[(empty.clone(), -1), (expected.clone(), 1)]);
        for (row, weight) in delta {
            *observed.entry(row.clone()).or_default() += weight;
        }
        observed.retain(|_, weight| *weight != 0);
        assert_eq!(observed, rock_algebra::Bag::from([(expected.clone(), 1)]));
        let [Value::BigInt(count), Value::Numeric(sum)] = expected.values() else {
            panic!("paired count and NUMERIC sum")
        };
        assert_eq!(*count, i64::MAX);
        assert_eq!(sum.try_coefficient().unwrap(), exact);
        assert_eq!(sum.scale(), scale);
        let populated = rock_algebra::Sources::from([
            (RelationId(1), vec![(l.clone(), 1)]),
            (RelationId(2), vec![(r.clone(), i64::MAX)]),
        ]);
        let reference = rock_algebra::evaluate(&p, &populated, reference_limits).unwrap();
        assert_eq!(reference, observed);
        let (reference_row, reference_weight) = reference.first_key_value().unwrap();
        assert_eq!(*reference_weight, 1);
        let [
            Value::BigInt(reference_count),
            Value::Numeric(reference_sum),
        ] = reference_row.values()
        else {
            panic!("paired reference count and NUMERIC sum")
        };
        assert_eq!(*reference_count, i64::MAX);
        assert_eq!(reference_sum.try_coefficient().unwrap(), exact);
        assert_eq!(reference_sum.scale(), scale);

        let delta = e
            .apply(Epoch(1), &vec![(l, -1)], &vec![(r, -i64::MAX)])
            .unwrap();
        assert_eq!(delta, &[(expected, -1), (empty.clone(), 1)]);
        for (row, weight) in delta {
            *observed.entry(row.clone()).or_default() += weight;
        }
        observed.retain(|_, weight| *weight != 0);
        assert_eq!(observed, empty_reference);
        assert_eq!(e.epoch(), Epoch(2));
    }
}

#[test]
fn paired_work_and_state_exhaustion_leave_both_sources_at_the_old_epoch() {
    let (p, left, right) = ungrouped(2);
    let l = Row::new(&left, vec![Value::BigInt(1)]).unwrap();
    let r = amount(&right, Some(1));
    let mut lo = 0;
    let mut hi = limits().work;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut probe = limits();
        probe.work = mid;
        let admitted = JoinCountEngine::new(&p, probe)
            .is_ok_and(|mut e| e.apply(Epoch(0), &vec![], &vec![(r.clone(), 1)]).is_ok());
        if admitted {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    for (bounds, error) in [
        (
            Limits {
                work: lo,
                ..limits()
            },
            Error::WorkLimit,
        ),
        (
            Limits {
                state_rows: 1,
                ..limits()
            },
            Error::StateLimit,
        ),
    ] {
        let mut e = JoinCountEngine::new(&p, bounds).unwrap();
        assert_eq!(
            e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)]),
            Err(error)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert_eq!(e.output(), &[(result(&p, 0, None), 1)]);
        assert_eq!(
            e.apply(Epoch(0), &vec![], &vec![(r.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert!(
            e.apply(Epoch(0), &vec![], &vec![(r.clone(), 1)])
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn paired_self_join_is_rejected_but_distinct_sources_are_admitted() {
    let (plan, _, _) = ungrouped(2);
    assert!(JoinCountEngine::new(&plan, limits()).is_ok());
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
            nullable: true,
        },
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), schema);
    let renamed = Plan::project(
        source.clone(),
        vec![
            Projection {
                id: FieldId(3),
                name: "key".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(4),
                name: "amount".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(source, renamed, vec![(FieldId(1), FieldId(3))]).unwrap();
    let paired = Plan::count_sum_decimal(
        join,
        vec![],
        FieldId(2),
        FieldId(5),
        "count".into(),
        FieldId(6),
        "sum".into(),
    )
    .unwrap();
    assert!(matches!(
        JoinCountEngine::new(&paired, limits()),
        Err(Error::UnsupportedPlan)
    ));
}
