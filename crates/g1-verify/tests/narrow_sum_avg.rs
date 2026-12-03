use rock_algebra::{
    EvaluationError, ReferenceLimits, Sources, evaluate, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, Error, Limits, SumEngine};
use rock_sql::bind;
fn schema(ty: LogicalType) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, ty: LogicalType, v: i64, tag: i64) -> Row {
    let v = match ty {
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(v).unwrap()),
        LogicalType::Integer => Value::Integer(i32::try_from(v).unwrap()),
        _ => unreachable!(),
    };
    Row::new(s, vec![v, Value::BigInt(tag)]).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn narrow_sum_overflows_but_avg_succeeds_and_retry_is_atomic() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let sum = bind("SELECT SUM(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let avg = bind("SELECT AVG(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let a = row(&s, ty, 1, 1);
        let b = row(&s, ty, 1, 2);
        let m = i64::MAX;
        let mut se = SumEngine::new(&sum, limits()).unwrap();
        let mut ae = AvgEngine::new(&avg, limits()).unwrap();
        assert_eq!(se.output()[0].0.values(), &[Value::Null]);
        assert_eq!(
            ae.output().iter().next().unwrap().0.values(),
            &[Value::Null]
        );
        se.apply(Epoch(0), RelationId(1), &vec![(a.clone(), m)])
            .unwrap();
        ae.apply(Epoch(0), RelationId(1), &vec![(a.clone(), m)])
            .unwrap();
        let before = se.output().to_vec();
        assert_eq!(
            se.apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(se.epoch(), Epoch(1));
        assert_eq!(se.output(), before);
        assert_eq!(
            se.apply(Epoch(1), RelationId(1), &vec![(b.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let avg_delta = ae
            .apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)])
            .unwrap();
        assert!(avg_delta.is_empty());
        assert!(
            se.apply(
                Epoch(1),
                RelationId(1),
                &vec![(a.clone(), -1), (b.clone(), 1)]
            )
            .unwrap()
            .is_empty()
        );
        let plus = row(&s, ty, 1, 3);
        let minus = row(&s, ty, -1, 4);
        assert!(
            se.apply(
                Epoch(2),
                RelationId(1),
                &vec![(plus.clone(), 1), (minus.clone(), 1)]
            )
            .unwrap()
            .is_empty()
        );
        let mut reverse = SumEngine::new(&sum, limits()).unwrap();
        reverse
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), m)])
            .unwrap();
        assert!(
            reverse
                .apply(Epoch(1), RelationId(1), &vec![(minus, 1), (plus, 1)])
                .unwrap()
                .is_empty()
        );
        let sources = Sources::from([(RelationId(1), vec![(a.clone(), m), (b.clone(), 1)])]);
        let lim = ReferenceLimits {
            rows: 1000,
            bytes: 10_000_000,
            work: 1_000_000_000,
        };
        assert_eq!(
            evaluate(&sum, &sources, lim),
            Err(EvaluationError::Overflow)
        );
        let reference = evaluate_avg_representations(&avg, &sources, lim).unwrap();
        assert_eq!(reference.len(), 1);
        let (r, w) = reference.iter().next().unwrap();
        assert_eq!(*w, 1);
        let [Value::Numeric(n)] = r.values() else {
            panic!("AVG")
        };
        assert_eq!(n.to_string(), "1.00000000000000000000");
        assert_eq!(n.scale(), 20);
    }
}

#[test]
fn narrow_avg_scale_only_replacement_remains_observable() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let p = bind("SELECT AVG(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let one = row(&s, ty, 1, 1);
        let two = row(&s, ty, 2, 2);
        let k = 99_999_999i64;
        let mut e = AvgEngine::new(&p, limits()).unwrap();
        let d = e
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(one.clone(), 9999), (two.clone(), 1)],
            )
            .unwrap();
        let render = |changes: rock_engine::AvgChanges<'_>| {
            changes
                .iter()
                .map(|(row, w)| {
                    let value = match row.values() {
                        [Value::Numeric(n)] => (n.to_string(), n.scale()),
                        [Value::Null] => ("NULL".into(), 0),
                        _ => panic!("AVG"),
                    };
                    (value, w)
                })
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let first = render(d);
        assert_eq!(
            first,
            std::collections::BTreeMap::from([
                (("NULL".into(), 0), -1),
                (("1.00010000000000000000".into(), 20), 1)
            ])
        );
        let d = e
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(one.clone(), 9999 * (k - 1)), (two.clone(), k - 1)],
            )
            .unwrap();
        assert_eq!(
            render(d),
            std::collections::BTreeMap::from([
                (("1.00010000000000000000".into(), 20), -1),
                (("1.0001000000000000".into(), 16), 1)
            ])
        );
        let reference = evaluate_avg_representations(
            &p,
            &Sources::from([(RelationId(1), vec![(one, 9999 * k), (two, k)])]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 1_000_000_000,
            },
        )
        .unwrap();
        let (r, w) = reference.iter().next().unwrap();
        assert_eq!(*w, 1);
        let [Value::Numeric(n)] = r.values() else {
            panic!("AVG")
        };
        assert_eq!(
            (n.to_string(), n.scale()),
            ("1.0001000000000000".into(), 16)
        );
    }
}

#[test]
fn negative_boundary_and_narrow_endpoints_are_checked_only_at_final_sum() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let p = bind("SELECT SUM(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let mut e = SumEngine::new(&p, limits()).unwrap();
        let a = row(&s, ty, -1, 1);
        let b = row(&s, ty, -1, 2);
        let c = row(&s, ty, -1, 3);
        let m = i64::MAX;
        e.apply(Epoch(0), RelationId(1), &vec![(a, m)]).unwrap();
        let d = e.apply(Epoch(1), RelationId(1), &vec![(b, 1)]).unwrap();
        assert!(
            d.iter()
                .any(|(r, w)| r.values() == [Value::BigInt(i64::MIN)] && *w == 1)
        );
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(2), RelationId(1), &vec![(c.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.output(), before);
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(
            e.apply(Epoch(2), RelationId(1), &vec![(c, -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let mut e = SumEngine::new(&p, limits()).unwrap();
        let max = if ty == LogicalType::SmallInt {
            i64::from(i16::MAX)
        } else {
            i64::from(i32::MAX)
        };
        let maxrow = row(&s, ty, max, 10);
        let d = e
            .apply(Epoch(0), RelationId(1), &vec![(maxrow, 2)])
            .unwrap();
        assert!(
            d.iter()
                .any(|(r, w)| r.values() == [Value::BigInt(2 * max)] && *w == 1)
        );
    }
}

#[test]
fn reordered_narrow_group_and_dropped_group_projections() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let a = row(&s, ty, 1, 1);
        let b = row(&s, ty, 1, 2);
        let sources = Sources::from([(RelationId(1), vec![(a.clone(), 1), (b.clone(), 1)])]);
        let rlim = ReferenceLimits {
            rows: 1000,
            bytes: 10_000_000,
            work: 1_000_000_000,
        };
        let sum = bind(
            "SELECT SUM(v), v FROM t GROUP BY v",
            "t",
            RelationId(1),
            s.clone(),
        )
        .unwrap();
        let mut se = SumEngine::new(&sum, limits()).unwrap();
        let d = se
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 1), (b.clone(), 1)],
            )
            .unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].1, 1);
        assert_eq!(d[0].0.values(), &[Value::BigInt(2), a.values()[0].clone()]);
        let reference = evaluate(&sum, &sources, rlim).unwrap();
        assert_eq!(reference.len(), 1);
        assert_eq!(reference.keys().next().unwrap(), &d[0].0);
        let avg = bind(
            "SELECT AVG(v), v FROM t GROUP BY v",
            "t",
            RelationId(1),
            s.clone(),
        )
        .unwrap();
        let mut ae = AvgEngine::new(&avg, limits()).unwrap();
        let d = ae
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 1), (b.clone(), 1)],
            )
            .unwrap();
        let (r, w) = d.iter().next().unwrap();
        assert_eq!(w, 1);
        assert_eq!(r.values()[1], a.values()[0]);
        let Value::Numeric(n) = &r.values()[0] else {
            panic!("AVG")
        };
        assert_eq!(n.to_string(), "1.00000000000000000000");
        assert_eq!(n.scale(), 20);
        let refbag = evaluate_avg_representations(&avg, &sources, rlim).unwrap();
        let (rr, rw) = refbag.iter().next().unwrap();
        assert_eq!(*rw, 1);
        assert_eq!(rr.values(), r.values());
        let collapsed = bind(
            "SELECT SUM(v) FROM t GROUP BY tag",
            "t",
            RelationId(1),
            s.clone(),
        )
        .unwrap();
        let mut ce = SumEngine::new(&collapsed, limits()).unwrap();
        let d = ce
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 1), (b.clone(), 1)],
            )
            .unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!((d[0].0.values(), d[0].1), (&[Value::BigInt(1)][..], 2));
        let reference = evaluate(&collapsed, &sources, rlim).unwrap();
        assert_eq!(reference.values().next(), Some(&2));
        let collapsed_avg = bind(
            "SELECT AVG(v) FROM t GROUP BY tag",
            "t",
            RelationId(1),
            s.clone(),
        )
        .unwrap();
        let mut ae = AvgEngine::new(&collapsed_avg, limits()).unwrap();
        let d = ae
            .apply(Epoch(0), RelationId(1), &vec![(a, 1), (b, 1)])
            .unwrap();
        let (r, w) = d.iter().next().unwrap();
        assert_eq!(w, 2);
        let [Value::Numeric(n)] = r.values() else {
            panic!("AVG")
        };
        assert_eq!(n.scale(), 20);
        let reference = evaluate_avg_representations(&collapsed_avg, &sources, rlim).unwrap();
        assert_eq!(reference.values().next(), Some(&2));
    }
}

#[test]
fn narrow_output_limit_rolls_back_both_aggregate_engines() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let sum = bind(
            "SELECT tag, SUM(v) FROM t GROUP BY tag",
            "t",
            RelationId(1),
            s.clone(),
        )
        .unwrap();
        let avg = bind(
            "SELECT tag, AVG(v) FROM t GROUP BY tag",
            "t",
            RelationId(1),
            s.clone(),
        )
        .unwrap();
        let a = row(&s, ty, 1, 1);
        let rejected = row(&s, ty, 2, 1);
        let mut lim = limits();
        lim.output_rows = 1;
        let mut se = SumEngine::new(&sum, lim).unwrap();
        let mut ae = AvgEngine::new(&avg, lim).unwrap();
        se.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap();
        ae.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap();
        let before = se.output().to_vec();
        let avg_before = ae
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>();
        assert_eq!(
            se.apply(Epoch(1), RelationId(1), &vec![(rejected.clone(), 1)]),
            Err(Error::OutputLimit)
        );
        assert!(matches!(
            ae.apply(Epoch(1), RelationId(1), &vec![(rejected.clone(), 1)]),
            Err(Error::OutputLimit)
        ));
        assert_eq!(se.epoch(), Epoch(1));
        assert_eq!(se.output(), before);
        assert_eq!(ae.epoch(), Epoch(1));
        assert_eq!(
            ae.output()
                .iter()
                .map(|(r, w)| (r.to_owned(), w))
                .collect::<Vec<_>>(),
            avg_before
        );
        assert_eq!(
            se.apply(Epoch(1), RelationId(1), &vec![(rejected.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert!(matches!(
            ae.apply(Epoch(1), RelationId(1), &vec![(rejected, -1)]),
            Err(Error::InvalidMultiplicity)
        ));
        let sum_delta = se
            .apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
            .unwrap();
        assert_eq!(sum_delta.len(), 1);
        assert_eq!(sum_delta[0].1, -1);
        assert_eq!(
            sum_delta[0].0.values(),
            &[Value::BigInt(1), Value::BigInt(1)]
        );
        let avg_delta = ae.apply(Epoch(1), RelationId(1), &vec![(a, -1)]).unwrap();
        let (r, w) = avg_delta.iter().next().unwrap();
        assert_eq!(w, -1);
        let [Value::BigInt(1), Value::Numeric(n)] = r.values() else {
            panic!("AVG")
        };
        assert_eq!(n.to_string(), "1.00000000000000000000");
        assert_eq!(n.scale(), 20);
    }
}

#[test]
fn all_null_support_above_i64_stays_null_and_drains() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let sum = bind("SELECT SUM(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let avg = bind("SELECT AVG(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let null = |tag| Row::new(&s, vec![Value::Null, Value::BigInt(tag)]).unwrap();
        let a = null(1);
        let b = null(2);
        let m = i64::MAX;
        let mut se = SumEngine::new(&sum, limits()).unwrap();
        let mut ae = AvgEngine::new(&avg, limits()).unwrap();
        let insert = vec![(a.clone(), m), (b.clone(), 1)];
        assert!(
            se.apply(Epoch(0), RelationId(1), &insert)
                .unwrap()
                .is_empty()
        );
        assert!(
            ae.apply(Epoch(0), RelationId(1), &insert)
                .unwrap()
                .is_empty()
        );
        let remove = vec![(a, -m), (b, -1)];
        assert!(
            se.apply(Epoch(1), RelationId(1), &remove)
                .unwrap()
                .is_empty()
        );
        assert!(
            ae.apply(Epoch(1), RelationId(1), &remove)
                .unwrap()
                .is_empty()
        );
    }
}
