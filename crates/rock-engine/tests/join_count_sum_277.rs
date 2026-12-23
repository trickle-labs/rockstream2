//! Independent paired join-aggregate behavior and rollback.
use rock_algebra::Plan;
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn schemas() -> (Schema, Schema) {
    let ty = DecimalType::new(38, 2).unwrap();
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
        ])
        .unwrap(),
        Schema::new(vec![
            field(3, LogicalType::BigInt),
            field(4, LogicalType::Decimal(ty)),
            field(5, LogicalType::BigInt),
        ])
        .unwrap(),
    )
}
fn plan(grouped: bool) -> Plan {
    let (l, r) = schemas();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    Plan::count_sum_decimal(
        j,
        if grouped { vec![FieldId(2)] } else { vec![] },
        FieldId(4),
        FieldId(6),
        "count".into(),
        FieldId(7),
        "sum".into(),
    )
    .unwrap()
}
fn left(key: i64, group: i64) -> Row {
    Row::new(&schemas().0, vec![Value::BigInt(key), Value::BigInt(group)]).unwrap()
}
fn right(key: i64, amount: Option<i128>, tag: i64) -> Row {
    let ty = DecimalType::new(38, 2).unwrap();
    Row::new(
        &schemas().1,
        vec![
            Value::BigInt(key),
            amount.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(ty, n).unwrap())
            }),
            Value::BigInt(tag),
        ],
    )
    .unwrap()
}
fn out(p: &Plan, group: Option<i64>, count: i64, sum: Option<i128>) -> Row {
    let mut v = vec![];
    if let Some(g) = group {
        v.push(Value::BigInt(g));
    }
    v.push(Value::BigInt(count));
    v.push(sum.map_or(Value::Null, |n| {
        Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap())
    }));
    Row::new(p.schema(), v).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 512,
        output_rows: 64,
        bytes: 20_000_000,
        work: 100_000_000,
    }
}
#[test]
fn nulls_simultaneous_updates_and_empty_retractions() {
    let p = plan(false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let zero = out(&p, None, 0, None);
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let l = left(1, 1);
    let r = right(1, Some(100), 1);
    let n = right(1, None, 2);
    let first = out(&p, None, 8, Some(600));
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(l.clone(), 2)],
            &vec![(r.clone(), 3), (n.clone(), 1)]
        )
        .unwrap(),
        &[(zero, -1), (first.clone(), 1)]
    );
    let second = out(&p, None, 5, Some(400));
    assert_eq!(
        e.apply(Epoch(1), &vec![(l.clone(), -1)], &vec![(r.clone(), 1)])
            .unwrap(),
        &[(first, -1), (second.clone(), 1)]
    );
    let third = out(&p, None, 1, None);
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(r, -4)]).unwrap(),
        &[(second, -1), (third.clone(), 1)]
    );
    let empty = out(&p, None, 0, None);
    assert_eq!(
        e.apply(Epoch(3), &vec![(l, -1)], &vec![(n, -1)]).unwrap(),
        &[(third, -1), (empty, 1)]
    );
}
#[test]
fn overflow_is_atomic_and_same_epoch_replacement_does_not_overflow() {
    let p = plan(false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let a = left(1, 1);
    let b = left(1, 2);
    let r = right(1, Some(0), 1);
    let zero = out(&p, None, 0, None);
    let max = out(&p, None, i64::MAX, Some(0));
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1)],
            &vec![(r.clone(), i64::MAX)]
        )
        .unwrap(),
        &[(zero.clone(), -1), (max.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(zero, -1), (max.clone(), 1)]);
    assert!(
        e.apply(Epoch(1), &vec![(b, 1), (a, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.epoch(), Epoch(2));
}
#[test]
fn widened_sum_exceeds_i128_and_retry_after_state_limit() {
    let p = plan(false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let m = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let result = e
        .apply(
            Epoch(0),
            &vec![(left(1, 1), 2)],
            &vec![(right(1, Some(m), 1), 1)],
        )
        .unwrap();
    let [(_, -1), (row, 1)] = result else {
        panic!()
    };
    let [Value::BigInt(2), Value::Numeric(n)] = row.values() else {
        panic!()
    };
    assert_eq!(
        n.try_coefficient().unwrap().to_string(),
        "199999999999999999999999999999999999998"
    );
    let grouped = plan(true);
    let mut low = limits();
    low.state_rows = 2;
    let mut e = JoinCountEngine::new(&grouped, low).unwrap();
    let l = left(1, 1);
    let r = right(1, Some(1), 1);
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}
#[test]
fn fixed_delta_has_bounded_work_for_the_paired_plan() {
    // Before empty-arrangement lookup elimination this five-column plan used
    // 5,086,866 units. Retain rejection and atomic retry at the new boundary.
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan(true);
        let mut too_small = limits();
        let mut lo = 0;
        let mut hi = too_small.work;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut probe = too_small;
            probe.work = mid;
            let retry_fits = JoinCountEngine::new(&p, probe).is_ok_and(|mut e| {
                e.apply(Epoch(0), &vec![], &vec![(right(1, Some(100), 1), 1)])
                    .is_ok()
                    && e.apply(
                        Epoch(1),
                        &vec![(left(1, 1), 1)],
                        &vec![(right(1, Some(100), 1), -1)],
                    )
                    .is_ok()
            });
            if retry_fits {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        too_small.work = lo;
        let mut limited = JoinCountEngine::new(&p, too_small).unwrap();
        assert_eq!(
            limited.apply(
                Epoch(0),
                &vec![(left(1, 1), 1)],
                &vec![(right(1, Some(100), 1), 1)]
            ),
            Err(Error::WorkLimit)
        );
        assert_eq!(limited.epoch(), Epoch(0));
        assert!(limited.output().is_empty());
        assert!(
            limited
                .apply(Epoch(0), &vec![], &vec![(right(1, Some(100), 1), 1)])
                .unwrap()
                .is_empty()
        );
        assert!(
            limited
                .apply(
                    Epoch(1),
                    &vec![(left(1, 1), 1)],
                    &vec![(right(1, Some(100), 1), -1)]
                )
                .unwrap()
                .is_empty()
        );
    }
    for background in [1, 10, 100] {
        let p = plan(true);
        let mut b = limits();
        b.work = 5_100_000;
        let mut e = JoinCountEngine::new(&p, b).unwrap();
        for n in 0..background {
            e.apply(
                Epoch(n),
                &vec![(left(n as i64, n as i64), 1)],
                &vec![(right(n as i64, Some(100), 1), 1)],
            )
            .unwrap_or_else(|err| panic!("background {background}, insertion {n}: {err:?}"));
        }
        assert_eq!(
            e.apply(
                Epoch(background),
                &vec![(left(1000, 1000), 1)],
                &vec![(right(1000, Some(100), 1), 1)]
            )
            .unwrap(),
            &[(out(&p, Some(1000), 1, Some(100)), 1)]
        );
    }
}

#[test]
fn signed_wide_replacement_cancels_only_after_complete_epoch() {
    let p = plan(false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let magnitude = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let positive = right(1, Some(magnitude), 1);
    let negative = right(1, Some(-magnitude), 2);
    e.apply(
        Epoch(0),
        &vec![(left(1, 1), 1)],
        &vec![(positive.clone(), i64::MAX)],
    )
    .unwrap();
    let changes = e
        .apply(
            Epoch(1),
            &vec![],
            &vec![(positive, -i64::MAX), (negative, i64::MAX)],
        )
        .unwrap();
    let [(old, -1), (new, 1)] = changes else {
        panic!()
    };
    let [Value::BigInt(a), Value::Numeric(x)] = old.values() else {
        panic!()
    };
    let [Value::BigInt(b), Value::Numeric(y)] = new.values() else {
        panic!()
    };
    assert_eq!((*a, *b), (i64::MAX, i64::MAX));
    assert_eq!(
        x.try_coefficient().unwrap().to_string(),
        "922337203685477580699999999999999999990776627963145224193"
    );
    assert_eq!(
        y.try_coefficient().unwrap().to_string(),
        "-922337203685477580699999999999999999990776627963145224193"
    );
}

#[test]
fn extreme_decimal_scales_preserve_coefficient_and_display() {
    for scale in [-1000, 1000] {
        let ty = DecimalType::new(1, scale).unwrap();
        let ls = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
        let rs = Schema::new(vec![
            field(2, LogicalType::BigInt),
            field(3, LogicalType::Decimal(ty)),
        ])
        .unwrap();
        let join = Plan::inner_join(
            Plan::source(RelationId(1), ls.clone()),
            Plan::source(RelationId(2), rs.clone()),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap();
        let p = Plan::count_sum_decimal(
            join,
            vec![],
            FieldId(3),
            FieldId(4),
            "n".into(),
            FieldId(5),
            "s".into(),
        )
        .unwrap();
        let l = Row::new(&ls, vec![Value::BigInt(1)]).unwrap();
        let r = Row::new(
            &rs,
            vec![
                Value::BigInt(1),
                Value::Decimal(Decimal::new(ty, 1).unwrap()),
            ],
        )
        .unwrap();
        let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
        let changes = engine
            .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
            .unwrap();
        let [(_, -1), (added, 1)] = changes else {
            panic!()
        };
        let [Value::BigInt(1), Value::Numeric(n)] = added.values() else {
            panic!()
        };
        assert_eq!(n.try_coefficient().unwrap(), NumericInteger::from(1));
        assert_eq!(n.scale(), scale);
        let expected = if scale < 0 {
            format!("1{}", "0".repeat(1000))
        } else {
            format!("0.{}1", "0".repeat(999))
        };
        assert_eq!(n.to_string(), expected);
        let changes = engine
            .apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)])
            .unwrap();
        let [(_, -1), (empty, 1)] = changes else {
            panic!()
        };
        assert_eq!(empty.values(), &[Value::BigInt(0), Value::Null]);
    }
}

#[test]
fn paired_signed_maximal_replacement_is_consolidated_before_sum() {
    let p = plan(false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let d = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let left = left(1, 1);
    let negative = right(1, Some(-d), 0);
    let positive = right(1, Some(d), 1);
    let first = e
        .apply(
            Epoch(0),
            &vec![(left, 1)],
            &vec![(negative.clone(), i64::MAX)],
        )
        .unwrap();
    let [(_, -1), (old, 1)] = first else {
        panic!("expected old sum")
    };
    let [Value::BigInt(count), Value::Numeric(sum)] = old.values() else {
        panic!("expected count and sum")
    };
    assert_eq!(*count, i64::MAX);
    assert_eq!(sum.scale(), 2);
    assert_eq!(
        sum.try_coefficient().unwrap().to_string(),
        "-922337203685477580699999999999999999990776627963145224193"
    );
    let delta = e
        .apply(
            Epoch(1),
            &vec![],
            &vec![(negative, -i64::MAX), (positive, i64::MAX)],
        )
        .unwrap();
    let [(old, -1), (new, 1)] = delta else {
        panic!("expected signed replacement")
    };
    let [Value::BigInt(old_count), Value::Numeric(old_sum)] = old.values() else {
        panic!("old")
    };
    let [Value::BigInt(new_count), Value::Numeric(new_sum)] = new.values() else {
        panic!("new")
    };
    assert_eq!((*old_count, *new_count), (i64::MAX, i64::MAX));
    assert_eq!((old_sum.scale(), new_sum.scale()), (2, 2));
    assert_eq!(
        old_sum.try_coefficient().unwrap().to_string(),
        "-922337203685477580699999999999999999990776627963145224193"
    );
    assert_eq!(
        new_sum.try_coefficient().unwrap().to_string(),
        "922337203685477580699999999999999999990776627963145224193"
    );
}

#[test]
fn paired_join_sum_still_rejects_key_dropping_projection() {
    use rock_algebra::{Expr, Projection};
    let paired = plan(true);
    let projected = Plan::project(
        paired,
        vec![Projection {
            id: FieldId(8),
            name: "sum".into(),
            expr: Expr::Column(FieldId(7)),
        }],
    )
    .unwrap();
    assert!(matches!(
        JoinCountEngine::new(&projected, limits()),
        Err(Error::UnsupportedPlan)
    ));
}
