use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    }
}
fn value(row: &Row) -> String {
    match &row.values()[1] {
        Value::Numeric(n) => {
            assert_eq!(n.scale(), 0);
            n.to_string()
        }
        Value::Null => "NULL".into(),
        _ => panic!("SUM"),
    }
}
#[test]
fn weighted_wide_replacement_null_and_atomic_retry() {
    let l = Schema::new(vec![field(1, "k", false), field(2, "g", false)]).unwrap();
    let r = Schema::new(vec![field(3, "k", false), field(4, "v", true)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let row = |v| Row::new(&r, vec![Value::BigInt(1), v]).unwrap();
    let pos = row(Value::BigInt(i64::MAX));
    let neg = row(Value::BigInt(i64::MIN));
    let null = row(Value::Null);
    let lim = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    let m = i64::MAX;
    let ld = vec![(left.clone(), m - 1), (left.clone(), 1)];
    let rd = vec![(pos.clone(), m - 1), (pos.clone(), 1)];
    let positive = "784637716923335095224261902710254454442933591094742482943";
    let delta = e.apply(Epoch(0), &ld, &rd).unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].1, 1);
    assert_eq!(value(&delta[0].0), positive);
    let current = e.current_results().unwrap();
    assert_eq!(current, e.output());
    assert_eq!(value(&current[0].0), positive);
    let refbag = evaluate(
        &p,
        &Sources::from([(RelationId(1), ld.clone()), (RelationId(2), rd.clone())]),
        ReferenceLimits {
            rows: 1000,
            bytes: 10_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(refbag.len(), 1);
    assert_eq!(value(refbag.keys().next().unwrap()), positive);
    let old = e.output().to_vec();
    let rejected_left = Row::new(&l, vec![Value::BigInt(2), Value::BigInt(9)]).unwrap();
    let rejected_right = Row::new(&r, vec![Value::BigInt(2), Value::BigInt(1)]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(rejected_left.clone(), 1)],
            &vec![(neg.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(rejected_left, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let missing_left = Row::new(&l, vec![Value::BigInt(3), Value::BigInt(9)]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(missing_left, -1)],
            &vec![(rejected_right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(rejected_right, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), old);
    let delta = e
        .apply(
            Epoch(1),
            &vec![],
            &vec![(pos.clone(), -m), (neg.clone(), m)],
        )
        .unwrap();
    let actual = delta.to_vec();
    let mut clean = JoinCountEngine::new(&p, lim).unwrap();
    clean.apply(Epoch(0), &ld, &rd).unwrap();
    assert_eq!(
        actual,
        clean
            .apply(
                Epoch(1),
                &vec![],
                &vec![(pos.clone(), -m), (neg.clone(), m)]
            )
            .unwrap()
    );
    let found: BTreeMap<_, _> = actual.iter().map(|(r, w)| (value(r), *w)).collect();
    assert_eq!(
        found,
        BTreeMap::from([
            (positive.to_string(), -1),
            (
                "-784637716923335095309332494440489070290330498878974984192".into(),
                1
            )
        ])
    );
    let delta = e
        .apply(Epoch(2), &vec![], &vec![(neg, -m), (null.clone(), m)])
        .unwrap();
    let found: BTreeMap<_, _> = delta.iter().map(|(r, w)| (value(r), *w)).collect();
    assert_eq!(
        found,
        BTreeMap::from([
            (
                "-784637716923335095309332494440489070290330498878974984192".into(),
                -1
            ),
            ("NULL".into(), 1),
        ])
    );
    let drained = e
        .apply(Epoch(3), &vec![(left, -m)], &vec![(null, -m)])
        .unwrap();
    assert_eq!(drained.len(), 1);
    assert_eq!((value(&drained[0].0), drained[0].1), ("NULL".into(), -1));
}

#[test]
fn fixed_state_and_output_limits_preserve_sources_and_retry() {
    let l = Schema::new(vec![field(1, "k", false), field(2, "g", false)]).unwrap();
    let r = Schema::new(vec![field(3, "k", false), field(4, "v", true)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
    let lr = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let rr = |k, v| Row::new(&r, vec![Value::BigInt(k), Value::BigInt(v)]).unwrap();
    let a = lr(1);
    let b = rr(1, 2);
    let new_l = lr(2);
    let new_r = rr(2, 3);
    let replacement = rr(1, 3);
    for state in [true, false] {
        let mut lim = Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 10_000_000,
            work: 1_000_000_000,
        };
        if state {
            lim.state_rows = 7;
        } else {
            lim.output_rows = 1;
        }
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        let (dl, dr, expected) = if state {
            (
                vec![(new_l.clone(), 1)],
                vec![(new_r.clone(), 1)],
                Error::StateLimit,
            )
        } else {
            (
                vec![],
                vec![(b.clone(), -1), (replacement.clone(), 1)],
                Error::OutputLimit,
            )
        };
        assert_eq!(e.apply(Epoch(1), &dl, &dr), Err(expected));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        if state {
            assert_eq!(
                e.apply(Epoch(1), &vec![(new_l.clone(), -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(
                e.apply(Epoch(1), &vec![], &vec![(new_r.clone(), -1)]),
                Err(Error::InvalidMultiplicity)
            );
        } else {
            assert_eq!(
                e.apply(Epoch(1), &vec![], &vec![(replacement.clone(), -1)]),
                Err(Error::InvalidMultiplicity)
            );
        }
        let actual = e
            .apply(Epoch(1), &vec![], &vec![(b.clone(), -1)])
            .unwrap()
            .to_vec();
        assert_eq!(actual.len(), 1);
        assert_eq!((value(&actual[0].0), actual[0].1), ("2".into(), -1));
        let mut clean = JoinCountEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        assert_eq!(
            actual,
            clean
                .apply(Epoch(1), &vec![], &vec![(b.clone(), -1)])
                .unwrap()
        );
    }
}

#[test]
fn projected_equal_group_results_keep_multiplicity() {
    use rock_algebra::{Expr, Projection};
    let l = Schema::new(vec![field(1, "k", false), field(2, "g", false)]).unwrap();
    let r = Schema::new(vec![field(3, "k", false), field(4, "v", true)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
    let p = Plan::project(
        p,
        vec![Projection {
            id: FieldId(6),
            name: "s".into(),
            expr: Expr::Column(FieldId(5)),
        }],
    )
    .unwrap();
    let lim = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let a = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    let b = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    let v = Row::new(&r, vec![Value::BigInt(1), Value::BigInt(7)]).unwrap();
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    let d = e
        .apply(Epoch(0), &vec![(a.clone(), 1), (b, 1)], &vec![(v, 1)])
        .unwrap();
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].1, 2);
    let Value::Numeric(n) = &d[0].0.values()[0] else {
        panic!("numeric")
    };
    assert_eq!(n.to_string(), "7");
    assert_eq!(n.scale(), 0);
    let d = e.apply(Epoch(1), &vec![(a, -1)], &vec![]).unwrap();
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].1, -1);
    let Value::Numeric(n) = &d[0].0.values()[0] else {
        panic!("numeric")
    };
    assert_eq!(n.to_string(), "7");
}

#[test]
fn calibrated_work_and_byte_limits_retry_after_established_sum() {
    let l = Schema::new(vec![field(1, "k", false), field(2, "g", false)]).unwrap();
    let r = Schema::new(vec![field(3, "k", false), field(4, "v", true)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
    let a = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let row = |v| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(v)]).unwrap();
    let b = row(1);
    let large: Vec<_> = (2..12).map(|i| (row(i), 1)).collect();
    for work in [true, false] {
        let high = if work { 1_000_000_000 } else { 100_000_000 };
        let limits = |n| {
            let mut lim = Limits {
                input_rows: 16,
                state_rows: 128,
                output_rows: 16,
                bytes: 100_000_000,
                work: 1_000_000_000,
            };
            if work {
                lim.work = n;
            } else {
                lim.bytes = n;
            }
            lim
        };
        let trial = |n| {
            let Ok(mut e) = JoinCountEngine::new(&p, limits(n)) else {
                return false;
            };
            if e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                .is_err()
            {
                return false;
            }
            e.apply(Epoch(1), &vec![], &large).is_ok()
        };
        assert!(trial(high));
        let (mut lo, mut hi) = (0, high);
        while lo + 1 < hi {
            let mid = lo + (hi - lo) / 2;
            if trial(mid) {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        eprintln!(
            "{} failure={lo}, success={hi}",
            if work { "work" } else { "bytes" }
        );
        let mut e = JoinCountEngine::new(&p, limits(lo)).unwrap();
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), &vec![], &large),
            Err(if work {
                Error::WorkLimit
            } else {
                Error::ByteLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(large[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let actual = e
            .apply(Epoch(1), &vec![], &vec![(b.clone(), -1)])
            .unwrap()
            .to_vec();
        let mut clean = JoinCountEngine::new(&p, limits(lo)).unwrap();
        clean
            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        assert_eq!(
            actual,
            clean
                .apply(Epoch(1), &vec![], &vec![(b.clone(), -1)])
                .unwrap()
        );
        assert_eq!((value(&actual[0].0), actual[0].1), ("1".into(), -1));
    }
}
