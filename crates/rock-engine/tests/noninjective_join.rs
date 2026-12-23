use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType as T, RelationId, Row, Schema, Value};
#[cfg(rockstream_w1_ladder)]
use rock_engine::w1_observe::{self, Control, Counts};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;
fn f(id: u64, t: T, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            f(1, T::BigInt, false),
            f(2, T::BigInt, false),
            f(3, T::BigInt, true),
            f(4, T::Boolean, true),
        ])
        .unwrap(),
        Schema::new(vec![f(21, T::BigInt, false)]).unwrap(),
    )
}
fn left(s: &Schema, id: i64, v: Option<i64>, flag: Option<bool>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
            flag.map_or(Value::Null, Value::Boolean),
        ],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: T::BigInt,
    }
}
fn role(s: &Schema, early_filter: bool) -> Plan {
    let src = Plan::source(RelationId(1), s.clone());
    let src = if early_filter {
        Plan::filter(src, Expr::Column(FieldId(4))).unwrap()
    } else {
        src
    };
    let p = Plan::project(
        src,
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "vplus".into(),
                expr: Expr::Add(Box::new(Expr::Column(FieldId(3))), Box::new(lit(1))),
            },
        ],
    )
    .unwrap();
    if early_filter {
        Plan::filter(
            p,
            Expr::Greater(Box::new(Expr::Column(FieldId(12))), Box::new(lit(0))),
        )
        .unwrap()
    } else {
        Plan::filter(
            p,
            Expr::Literal {
                value: Value::Boolean(false),
                data_type: T::Boolean,
            },
        )
        .unwrap()
    }
}
fn join(l: Plan, r: &Schema) -> Plan {
    Plan::inner_join(
        l,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap()
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
#[test]
fn raw_preimages_collide_but_reference_keeps_correct_complete_cuts() {
    let (l, r) = schemas();
    let p = join(role(&l, true), &r);
    let a = left(&l, 10, Some(2), Some(true));
    let b = left(&l, 11, Some(2), Some(true));
    let hidden = left(&l, 12, Some(i64::MAX), Some(false));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let out = Row::new(
        p.schema(),
        vec![Value::BigInt(7), Value::BigInt(3), Value::BigInt(7)],
    )
    .unwrap();
    for (ls, rs, w) in [
        (vec![], vec![], 0),
        (
            vec![(a.clone(), 1), (b.clone(), 1), (hidden.clone(), 1)],
            vec![(y.clone(), 2)],
            4,
        ),
        (
            vec![(b.clone(), 1), (hidden.clone(), 1)],
            vec![(y.clone(), 1)],
            1,
        ),
        (vec![(hidden.clone(), 1)], vec![(y.clone(), 1)], 0),
    ] {
        let got = evaluate(
            &p,
            &Sources::from([(RelationId(1), ls), (RelationId(2), rs)]),
            refs(),
        )
        .unwrap();
        let expected = if w == 0 {
            BTreeMap::new()
        } else {
            BTreeMap::from([(out.clone(), w)])
        };
        assert_eq!(got, expected);
    }
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let mut engine = JoinEngine::new(&p, limits).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 1), (hidden.clone(), 1)],
                &vec![(y.clone(), 2)]
            )
            .unwrap(),
        &[(out.clone(), 4)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(y.clone(), -1)])
            .unwrap(),
        &[(out.clone(), -3)]
    );
    assert_eq!(
        engine.apply(Epoch(2), &vec![(a, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(
        engine.apply(Epoch(2), &vec![(b, -1)], &vec![]).unwrap(),
        &[(out, -1)]
    );
}
#[test]
fn later_false_filter_cannot_mask_earlier_unmatched_projection_error() {
    let (l, r) = schemas();
    let p = join(role(&l, false), &r);
    let bad = left(&l, 12, Some(i64::MAX), Some(false));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(bad.clone(), 1)]),
                (RelationId(2), vec![])
            ]),
            refs()
        ),
        Err(EvaluationError::Overflow)
    );
    let mut engine = JoinEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let good = left(&l, 11, Some(1), Some(false));
    let right = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    assert!(
        engine
            .apply(Epoch(0), &vec![(good.clone(), 1)], &vec![(right, 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(bad, 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), &vec![(good, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn intermediate_pair_terms_cancel_before_visible_narrowing() {
    let (l, r) = schemas();
    let p = join(role(&l, true), &r);
    let rows: Vec<_> = (1..=3)
        .map(|id| left(&l, id, Some(2), Some(true)))
        .collect();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let mut e = JoinEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    assert!(
        e.apply(Epoch(0), &vec![], &vec![(y.clone(), i64::MAX)])
            .unwrap()
            .is_empty()
    );
    let insert = rows.iter().map(|row| (row.clone(), i64::MAX)).collect();
    assert!(
        e.apply(Epoch(1), &insert, &vec![(y.clone(), -i64::MAX)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(y.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert!(e.apply(Epoch(2), &vec![], &vec![]).unwrap().is_empty());
    let remove = rows.into_iter().map(|row| (row, -i64::MAX)).collect();
    assert!(e.apply(Epoch(3), &remove, &vec![]).unwrap().is_empty());
}

#[test]
fn both_physical_sources_validate_before_a_lossy_role_overflow() {
    for lossy_left in [false, true] {
        let (l, r) = schemas();
        let bad_role = role(&l, false);
        let other = Plan::source(RelationId(2), r.clone());
        let p = if lossy_left {
            Plan::inner_join(bad_role, other, vec![(FieldId(11), FieldId(21))]).unwrap()
        } else {
            Plan::inner_join(other, bad_role, vec![(FieldId(21), FieldId(11))]).unwrap()
        };
        let mut e = JoinEngine::new(
            &p,
            Limits {
                input_rows: 32,
                state_rows: 128,
                output_rows: 32,
                bytes: 10_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let bad = left(&l, 12, Some(i64::MAX), Some(false));
        let absent = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
        let (a, b) = if lossy_left {
            (vec![(bad.clone(), 1)], vec![(absent.clone(), -1)])
        } else {
            (vec![(absent.clone(), -1)], vec![(bad.clone(), 1)])
        };
        assert_eq!(e.apply(Epoch(0), &a, &b), Err(Error::InvalidMultiplicity));
        assert_eq!(e.epoch(), Epoch(0));
        let wrong = bad.clone();
        let (a, b) = if lossy_left {
            (vec![(bad.clone(), 1)], vec![(wrong, 0)])
        } else {
            (vec![(wrong, 0)], vec![(bad.clone(), 1)])
        };
        assert!(matches!(
            e.apply(Epoch(0), &a, &b),
            Err(Error::InvalidRow(_))
        ));
        assert_eq!(e.epoch(), Epoch(0));
        let (a, b) = if lossy_left {
            (vec![(bad.clone(), 1)], vec![])
        } else {
            (vec![], vec![(bad, 1)])
        };
        assert_eq!(e.apply(Epoch(0), &a, &b), Err(Error::Overflow));
        assert_eq!(e.epoch(), Epoch(0));
        let good = left(&l, 12, Some(0), Some(false));
        let (a, b) = if lossy_left {
            (vec![(good, 1)], vec![(absent, 1)])
        } else {
            (vec![(absent, 1)], vec![(good, 1)])
        };
        assert!(e.apply(Epoch(0), &a, &b).unwrap().is_empty());
    }
}

#[test]
fn same_key_excluded_rows_fixed_history_work_admission() {
    let (l, r) = schemas();
    let p = join(role(&l, true), &r);
    let mut minimum = Vec::new();
    let probe_steps = |rows: usize| (usize::BITS - rows.leading_zeros()) as usize * 22;
    let work_ceiling = |work_at_one_row: usize, max_rows: usize| {
        work_at_one_row
            .saturating_mul(probe_steps(max_rows))
            .div_ceil(probe_steps(1))
    };
    for count in [1usize, 10, 100] {
        let fits = |work| {
            let limits = Limits {
                input_rows: 32,
                state_rows: 512,
                output_rows: 32,
                bytes: 20_000_000,
                work,
            };
            let Ok(mut e) = JoinEngine::new(&p, limits) else {
                return false;
            };
            for n in 0..count {
                if e.apply(
                    Epoch(n as u64),
                    &vec![(left(&l, 1000 + n as i64, Some(i64::MAX), Some(false)), 1)],
                    &vec![],
                )
                .is_err()
                {
                    return false;
                }
            }
            let a = left(&l, 1, Some(2), Some(true));
            let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
            let expected = Row::new(
                p.schema(),
                vec![Value::BigInt(7), Value::BigInt(3), Value::BigInt(7)],
            )
            .unwrap();
            e.apply(Epoch(count as u64), &vec![(a, 1)], &vec![(y, 1)])
                .is_ok_and(|d| d == [(expected, 1)])
        };
        let (mut low, mut high) = (0, 100_000_000);
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        minimum.push(high);
    }
    eprintln!("same-key excluded rows, full-history work minima: {minimum:?}");
    assert!(minimum[1] <= work_ceiling(minimum[0], 10));
    assert!(minimum[2] <= work_ceiling(minimum[0], 100));
    #[cfg(rockstream_w1_ladder)]
    {
        let measure = |count, work, control| {
            let limits = Limits {
                input_rows: 32,
                state_rows: 512,
                output_rows: 32,
                bytes: 20_000_000,
                work,
            };
            let mut engine = JoinEngine::new(&p, limits).unwrap();
            w1_observe::set_control(Control::Indexed);
            for n in 0..count {
                engine
                    .apply(
                        Epoch(n as u64),
                        &vec![(left(&l, 1000 + n as i64, Some(i64::MAX), Some(false)), 1)],
                        &vec![],
                    )
                    .unwrap();
            }
            w1_observe::set_control(control);
            w1_observe::reset();
            let a = left(&l, 1, Some(2), Some(true));
            let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
            let expected = Row::new(
                p.schema(),
                vec![Value::BigInt(7), Value::BigInt(3), Value::BigInt(7)],
            )
            .unwrap();
            let allocation = allocation_counter::measure(|| {
                assert_eq!(
                    engine
                        .apply(Epoch(count as u64), &vec![(a, 1)], &vec![(y, 1)])
                        .unwrap(),
                    &[(expected, 1)]
                );
            });
            let counts = w1_observe::snapshot();
            w1_observe::set_control(Control::Indexed);
            (work, counts, allocation.bytes_total)
        };
        let indexed: Vec<_> = [(1, minimum[0]), (10, minimum[1]), (100, minimum[2])]
            .into_iter()
            .map(|(n, work)| measure(n, work, Control::Indexed))
            .collect();
        let within = |actual: (usize, Counts, u64), max_rows| {
            actual.0 <= work_ceiling(indexed[0].0, max_rows)
                && actual.1.visits <= indexed[0].1.visits + 50
                && actual.1.probes == indexed[0].1.probes
                && actual.1.matches == indexed[0].1.matches
                && actual.1.copied_bytes == indexed[0].1.copied_bytes
                && actual.2 <= indexed[0].2 + 8192
        };
        assert!(within(indexed[1], 10));
        assert!(within(indexed[2], 100));
        let scan = measure(100, minimum[2], Control::Scan);
        let copy = measure(100, minimum[2], Control::Copy);
        assert!(!within(scan, 100));
        assert!(!within(copy, 100));
        assert!(scan.1.visits > indexed[0].1.visits + 50);
        assert!(copy.2 > indexed[0].2 + 8192);
    }
}

#[test]
fn fixed_limits_preserve_source_and_output_across_rejection_and_retry() {
    let (l, r) = schemas();
    let p = join(role(&l, true), &r);
    let a = left(&l, 1, Some(2), Some(true));
    let b = left(&l, 2, Some(2), Some(true));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let big: Vec<_> = (0..16)
        .map(|i| (left(&l, 100 + i, Some(i + 10), Some(true)), 1))
        .collect();
    let small = vec![(b.clone(), 1)];
    let seed_l = vec![(a.clone(), 1)];
    let seed_r = vec![(y.clone(), 1)];
    let empty = vec![];
    for kind in 0..4 {
        let bounds = |n| {
            let mut lim = Limits {
                input_rows: 32,
                state_rows: 128,
                output_rows: 32,
                bytes: 20_000_000,
                work: 100_000_000,
            };
            match kind {
                0 => lim.work = n,
                1 => lim.bytes = n,
                2 => lim.state_rows = n,
                _ => lim.output_rows = n,
            };
            lim
        };
        let fits = |n| {
            let Ok(mut e) = JoinEngine::new(&p, bounds(n)) else {
                return false;
            };
            e.apply(Epoch(0), &seed_l, &seed_r).is_ok()
                && e.apply(Epoch(1), &small, &empty).is_ok()
                && e.apply(Epoch(2), &vec![(b.clone(), -1)], &empty).is_ok()
                && e.apply(Epoch(3), &vec![(a.clone(), -1)], &empty).is_ok()
        };
        let mut low = 0;
        let mut high = [100_000_000, 20_000_000, 128, 32][kind];
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        let mut e = JoinEngine::new(&p, bounds(high)).unwrap();
        let mut clean = JoinEngine::new(&p, bounds(high)).unwrap();
        assert_eq!(
            e.apply(Epoch(0), &seed_l, &seed_r).unwrap(),
            clean.apply(Epoch(0), &seed_l, &seed_r).unwrap()
        );
        let err = [
            Error::WorkLimit,
            Error::ByteLimit,
            Error::StateLimit,
            Error::OutputLimit,
        ][kind]
            .clone();
        assert_eq!(e.apply(Epoch(1), &big, &empty), Err(err));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(
            e.apply(Epoch(1), &small, &empty).unwrap(),
            clean.apply(Epoch(1), &small, &empty).unwrap()
        );
        assert_eq!(
            e.apply(Epoch(2), &vec![(big[15].0.clone(), -1)], &empty),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(
            e.apply(Epoch(2), &vec![(b.clone(), -1)], &empty).unwrap(),
            clean
                .apply(Epoch(2), &vec![(b.clone(), -1)], &empty)
                .unwrap()
        );
        assert_eq!(
            e.apply(Epoch(3), &vec![(a.clone(), -1)], &empty).unwrap(),
            clean
                .apply(Epoch(3), &vec![(a.clone(), -1)], &empty)
                .unwrap()
        );
    }
}

#[test]
fn canceled_invisible_join_row_does_not_evaluate_outer_projection() {
    let (l, r) = schemas();
    let joined = join(role(&l, true), &r);
    let p = Plan::project(
        joined,
        vec![Projection {
            id: FieldId(31),
            name: "overflow".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(11))), Box::new(lit(i64::MAX))),
        }],
    )
    .unwrap();
    let a = left(&l, 1, Some(2), Some(true));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let mut e = JoinEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    assert!(
        e.apply(Epoch(0), &vec![], &vec![(y.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![]),
                (RelationId(2), vec![(y.clone(), 1)])
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::new()
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 1)]),
                (RelationId(2), vec![])
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::new()
    );
    assert!(
        e.apply(Epoch(1), &vec![(a, 1)], &vec![(y, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn mask_order_preserves_established_visible_state_and_retry() {
    let (l, r) = schemas();
    let p = join(role(&l, true), &r);
    let good = left(&l, 1, Some(2), Some(true));
    let bad = left(&l, 2, Some(i64::MAX), Some(true));
    let hidden = left(&l, 3, Some(i64::MAX), Some(false));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let expected = Row::new(
        p.schema(),
        vec![Value::BigInt(7), Value::BigInt(3), Value::BigInt(7)],
    )
    .unwrap();
    let mut e = JoinEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(good.clone(), 1)], &vec![(y, 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(bad, 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply(Epoch(1), &vec![(hidden, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(good, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn nullable_key_and_zero_column_output_keep_distinct_preimages() {
    let (l, _) = schemas();
    let mut fields = l.fields().to_vec();
    fields[0].nullable = true;
    let l = Schema::new(fields).unwrap();
    let r = Schema::new(vec![f(21, T::BigInt, true), f(22, T::BigInt, false)]).unwrap();
    let right = Plan::project(
        Plan::source(RelationId(2), r.clone()),
        vec![Projection {
            id: FieldId(23),
            name: "key".into(),
            expr: Expr::Column(FieldId(21)),
        }],
    )
    .unwrap();
    let joined = Plan::inner_join(role(&l, true), right, vec![(FieldId(11), FieldId(23))]).unwrap();
    let p = Plan::project(joined, vec![]).unwrap();
    let null_l = Row::new(
        &l,
        vec![
            Value::Null,
            Value::BigInt(1),
            Value::BigInt(2),
            Value::Boolean(true),
        ],
    )
    .unwrap();
    let l1 = left(&l, 2, Some(2), Some(true));
    let l2 = left(&l, 3, Some(2), Some(true));
    let null_r = Row::new(&r, vec![Value::Null, Value::BigInt(1)]).unwrap();
    let r1 = Row::new(&r, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let r2 = Row::new(&r, vec![Value::BigInt(7), Value::BigInt(2)]).unwrap();
    let out = Row::new(p.schema(), vec![]).unwrap();
    let mut e = JoinEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(null_l.clone(), 1), (l1.clone(), 1), (l2.clone(), 1)],
            &vec![(null_r, 1), (r1.clone(), 1), (r2.clone(), 1)]
        )
        .unwrap(),
        &[(out.clone(), 4)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(l1, -1)], &vec![(r1, -1)]).unwrap(),
        &[(out.clone(), -3)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(l2, -1), (null_l, -1)], &vec![(r2, -1)])
            .unwrap(),
        &[(out, -1)]
    );
}
