//! Independent weighted boundaries for narrow join SUM.
use rock_algebra::{EvaluationError, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable,
    }
}
fn schemas(ty: LogicalType) -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt, false),
            field(2, LogicalType::BigInt, false),
        ])
        .unwrap(),
        Schema::new(vec![
            field(3, LogicalType::BigInt, false),
            field(4, LogicalType::BigInt, false),
            field(5, ty, true),
        ])
        .unwrap(),
    )
}
fn input_join(l: &Schema, r: &Schema) -> Plan {
    Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
fn plan(l: &Schema, r: &Schema, grouped: bool) -> Plan {
    Plan::sum_bigint(
        input_join(l, r),
        if grouped { vec![FieldId(2)] } else { vec![] },
        FieldId(5),
        FieldId(6),
        "sum".into(),
    )
    .expect("narrow join SUM constructor")
}
fn lrow(s: &Schema) -> Row {
    Row::new(s, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap()
}
fn rrow(s: &Schema, ty: LogicalType, id: i64, v: Option<i64>) -> Row {
    let v = match (ty, v) {
        (_, None) => Value::Null,
        (LogicalType::SmallInt, Some(v)) => Value::SmallInt(i16::try_from(v).unwrap()),
        (LogicalType::Integer, Some(v)) => Value::Integer(i32::try_from(v).unwrap()),
        _ => unreachable!(),
    };
    Row::new(s, vec![Value::BigInt(1), Value::BigInt(id), v]).unwrap()
}
fn result(p: &Plan, grouped: bool, v: Option<i64>) -> Row {
    let mut values = vec![];
    if grouped {
        values.push(Value::BigInt(9));
    }
    values.push(v.map_or(Value::Null, Value::BigInt));
    Row::new(p.schema(), values).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn eval(
    p: &Plan,
    l: Vec<(Row, i64)>,
    r: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
        ReferenceLimits {
            rows: 10000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += *w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn admitted_result_is_bigint() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let (l, r) = schemas(ty);
        let plan = plan(&l, &r, false);
        assert_eq!(
            plan.schema().fields().last().unwrap().data_type,
            LogicalType::BigInt
        );
    }
}
#[test]
fn cancellation_and_atomic_overflow_retry_preserve_wide_support() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        for grouped in [false, true] {
            let (l, r) = schemas(ty);
            let p = plan(&l, &r, grouped);
            assert_eq!(
                p.schema().fields().last().unwrap().data_type,
                LogicalType::BigInt
            );
            let a = lrow(&l);
            let plus1 = rrow(&r, ty, 1, Some(1));
            let plus2 = rrow(&r, ty, 2, Some(1));
            let minus1 = rrow(&r, ty, 3, Some(-1));
            let minus2 = rrow(&r, ty, 4, Some(-1));
            let null = rrow(&r, ty, 5, None);
            let m = i64::MAX;
            let lb = vec![(a.clone(), m)];
            let rb = vec![
                (plus1.clone(), m),
                (plus2.clone(), m),
                (minus1.clone(), m),
                (minus2.clone(), m),
                (null.clone(), m),
            ];
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            let mut clean = JoinCountEngine::new(&p, limits()).unwrap();
            let mut bag = BTreeMap::new();
            add(&mut bag, e.output());
            let initial = if grouped {
                BTreeMap::new()
            } else {
                BTreeMap::from([(result(&p, false, None), 1)])
            };
            assert_eq!(bag, initial);
            assert_eq!(eval(&p, vec![], vec![]), Ok(initial));
            add(&mut bag, e.apply(Epoch(0), &lb, &rb).unwrap());
            clean.apply(Epoch(0), &lb, &rb).unwrap();
            let zero = BTreeMap::from([(result(&p, grouped, Some(0)), 1)]);
            assert_eq!(bag, zero);
            let retained = [(result(&p, grouped, Some(0)), 1)];
            assert_eq!(e.current_results().unwrap(), retained);
            assert_eq!(eval(&p, lb.clone(), rb.clone()), Ok(zero));
            let before = e.output().to_vec();
            assert_eq!(
                e.apply(Epoch(1), &vec![], &vec![(plus1.clone(), -m)]),
                Err(Error::Overflow)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), before);
            assert_eq!(e.current_results().unwrap(), retained);
            let remove = vec![(plus1, -m), (plus2, -m), (minus1, -m), (minus2, -m)];
            let d = e.apply(Epoch(1), &vec![], &remove).unwrap().to_vec();
            assert_eq!(d, clean.apply(Epoch(1), &vec![], &remove).unwrap());
            add(&mut bag, &d);
            assert_eq!(bag, BTreeMap::from([(result(&p, grouped, None), 1)]));
            assert_eq!(
                e.current_results().unwrap(),
                [(result(&p, grouped, None), 1)]
            );
            assert_eq!(eval(&p, lb, vec![(null.clone(), m)]), Ok(bag.clone()));
            let d = e
                .apply(Epoch(2), &vec![(a, -m)], &vec![(null, -m)])
                .unwrap();
            add(&mut bag, d);
            assert_eq!(
                bag,
                if grouped {
                    BTreeMap::new()
                } else {
                    BTreeMap::from([(result(&p, false, None), 1)])
                }
            );
        }
    }
}
#[test]
fn signed_minimum_finalization_and_failed_epoch_retry() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let (l, r) = schemas(ty);
        let p = plan(&l, &r, false);
        let a = lrow(&l);
        let x = rrow(&r, ty, 1, Some(-1));
        let y = rrow(&r, ty, 2, Some(-1));
        let z = rrow(&r, ty, 3, Some(-1));
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let m = i64::MAX;
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1)],
            &vec![(x.clone(), m), (y.clone(), 1)],
        )
        .unwrap();
        assert!(
            e.output()
                .iter()
                .any(|(r, w)| r == &result(&p, false, Some(i64::MIN)) && *w == 1)
        );
        assert_eq!(
            e.current_results().unwrap(),
            [(result(&p, false, Some(i64::MIN)), 1)]
        );
        assert_eq!(
            eval(&p, vec![(a, 1)], vec![(x, m), (y.clone(), 1)]),
            Ok(BTreeMap::from([(result(&p, false, Some(i64::MIN)), 1)]))
        );
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(z.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(z, -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let d = e.apply(Epoch(1), &vec![], &vec![(y, -1)]).unwrap();
        assert!(
            d.iter()
                .any(|(r, w)| r == &result(&p, false, Some(-m)) && *w == 1)
        );
    }
}

#[test]
fn sql_narrow_join_key_sum_has_bigint_result() {
    use rock_sql::{Relation, bind_join};
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "k".into(),
                data_type: ty,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap();
        let rel = [
            Relation {
                name: "l",
                id: RelationId(1),
                schema: &schema,
            },
            Relation {
                name: "r",
                id: RelationId(2),
                schema: &schema,
            },
        ];
        let p = bind_join("SELECT SUM(a.k) FROM l a JOIN r b ON a.k = b.k", &rel).unwrap();
        let two = if ty == LogicalType::SmallInt {
            Value::SmallInt(2)
        } else {
            Value::Integer(2)
        };
        let row = Row::new(&schema, vec![two.clone(), two]).unwrap();
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let delta = e
            .apply(Epoch(0), &vec![(row.clone(), 2)], &vec![(row, 1)])
            .unwrap();
        assert_eq!(delta.len(), 2);
        assert!(
            delta
                .iter()
                .any(|(r, w)| r.values() == [Value::Null] && *w == -1)
        );
        assert!(
            delta
                .iter()
                .any(|(r, w)| r.values() == [Value::BigInt(4)] && *w == 1)
        );
        let (rows, work) = e.current_results_bounded(usize::MAX);
        assert_eq!(rows.unwrap(), [(result(&p, false, Some(4)), 1)]);
        assert!(work > 0);
        assert_eq!(e.current_results_bounded(work - 1).0, Err(Error::WorkLimit));
        assert_eq!(
            e.current_results_bounded(work).0.unwrap(),
            [(result(&p, false, Some(4)), 1)]
        );
    }
}

#[test]
fn narrow_join_fixed_limits_reject_atomically_and_retry() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let (l, r) = schemas(ty);
        let p = plan(&l, &r, true);
        let a = lrow(&l);
        let b = rrow(&r, ty, 1, Some(1));
        let rejected_l = Row::new(&l, vec![Value::BigInt(2), Value::BigInt(10)]).unwrap();
        let rejected_r = Row::new(
            &r,
            vec![
                Value::BigInt(2),
                Value::BigInt(2),
                match ty {
                    LogicalType::SmallInt => Value::SmallInt(2),
                    LogicalType::Integer => Value::Integer(2),
                    _ => unreachable!(),
                },
            ],
        )
        .unwrap();
        let replacement = rrow(&r, ty, 2, Some(2));
        for state in [true, false] {
            let mut lim = limits();
            if state {
                lim.state_rows = 7;
            } else {
                lim.output_rows = 1;
            }
            let mut e = JoinCountEngine::new(&p, lim).unwrap();
            assert_eq!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .unwrap(),
                &[(result(&p, true, Some(1)), 1)]
            );
            let before = e.output().to_vec();
            let (dl, dr, error) = if state {
                (
                    vec![(rejected_l.clone(), 1)],
                    vec![(rejected_r.clone(), 1)],
                    Error::StateLimit,
                )
            } else {
                (vec![], vec![(replacement.clone(), 1)], Error::OutputLimit)
            };
            assert_eq!(e.apply(Epoch(1), &dl, &dr), Err(error));
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), before);
            if state {
                assert_eq!(
                    e.apply(Epoch(1), &vec![(rejected_l.clone(), -1)], &vec![]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    e.apply(Epoch(1), &vec![], &vec![(rejected_r.clone(), -1)]),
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
            assert_eq!(actual, vec![(result(&p, true, Some(1)), -1)]);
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
}

#[test]
fn narrow_join_calibrated_work_and_byte_rejection_retry() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        for work in [true, false] {
            let (l, r) = schemas(ty);
            let p = plan(&l, &r, true);
            let a = lrow(&l);
            let b = rrow(&r, ty, 1, Some(1));
            let large: Vec<_> = (2..12).map(|id| (rrow(&r, ty, id, Some(id)), 1)).collect();
            let high = if work { 1_000_000_000 } else { 100_000_000 };
            let lim = |n| {
                let mut lim = limits();
                if work {
                    lim.work = n
                } else {
                    lim.bytes = n
                };
                lim
            };
            let trial = |n| {
                let Ok(mut e) = JoinCountEngine::new(&p, lim(n)) else {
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
            let (mut low, mut hi) = (0, high);
            while low + 1 < hi {
                let mid = low + (hi - low) / 2;
                if trial(mid) { hi = mid } else { low = mid }
            }
            eprintln!("{ty:?} work={work} failure={low} success={hi}");
            let mut e = JoinCountEngine::new(&p, lim(low)).unwrap();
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
            assert_eq!(actual, vec![(result(&p, true, Some(1)), -1)]);
            let mut clean = JoinCountEngine::new(&p, lim(low)).unwrap();
            clean
                .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                .unwrap();
            assert_eq!(
                actual,
                clean.apply(Epoch(1), &vec![], &vec![(b, -1)]).unwrap()
            );
        }
    }
}
