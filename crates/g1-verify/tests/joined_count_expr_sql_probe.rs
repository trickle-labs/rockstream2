use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
#[test]
fn count_join_expression_is_filtered_and_atomic() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "score", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "o",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let sql = "SELECT COUNT(o.score+1), COUNT(*), SUM(o.amount) FROM l JOIN o ON l.id=o.id WHERE l.enabled";
    let p = bind_join(sql, &rel).unwrap();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let left = |id, enabled| Row::new(&l, vec![Value::BigInt(id), enabled]).unwrap();
    let right = |id, score, amount| {
        Row::new(
            &r,
            vec![
                Value::BigInt(id),
                score,
                Value::Decimal(Decimal::new(d, amount).unwrap()),
            ],
        )
        .unwrap()
    };
    let yes = left(1, Value::Boolean(true));
    let no = left(2, Value::Boolean(false));
    let null = left(2, Value::Null);
    let eligible = left(9, Value::Boolean(true));
    let fresh = left(7, Value::Boolean(true));
    let a = right(1, Value::BigInt(1), 2);
    let b = right(1, Value::Null, 3);
    let masked = right(2, Value::BigInt(i64::MAX), 5);
    let bad = right(9, Value::BigInt(i64::MAX), 7);
    let unseen = right(8, Value::Null, 1);
    let out = |n, all, sum: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(n),
                Value::BigInt(all),
                sum.map_or(Value::Null, |v| {
                    Value::Numeric(ScaledNumeric::new(v.into(), 0).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let (zero, first, second) = (out(0, 0, None), out(1, 2, Some(5)), out(1, 2, Some(3)));
    let wrong = bind_join("SELECT COUNT(o.amount), COUNT(*), SUM(o.amount) FROM l JOIN o ON l.id=o.id WHERE l.enabled", &rel).unwrap();
    let mut wrong_engine = JoinCountEngine::new(&wrong, lim).unwrap();
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let snap = |a, b| Sources::from([(RelationId(1), a), (RelationId(2), b)]);
    assert_eq!(
        evaluate(&p, &snap(vec![], vec![]), refs).unwrap(),
        BTreeMap::from([(zero.clone(), 1)])
    );
    let ls = vec![(yes.clone(), 1), (no.clone(), 1), (null.clone(), 1)];
    let rs = vec![
        (a.clone(), 1),
        (b.clone(), 1),
        (masked.clone(), 1),
        (bad.clone(), 1),
    ];
    let wrong_delta = wrong_engine.apply(Epoch(0), &ls, &rs).unwrap();
    assert!(wrong_delta.iter().any(|(r,w)| *w == 1 && matches!(r.values(), [Value::BigInt(2),Value::BigInt(2),Value::Numeric(v)] if v.to_string() == "5")));
    assert_eq!(
        e.apply(Epoch(0), &ls, &rs).unwrap(),
        &[(zero.clone(), -1), (first.clone(), 1)]
    );
    assert_eq!(
        evaluate(&p, &snap(ls.clone(), rs.clone()), refs).unwrap(),
        BTreeMap::from([(first.clone(), 1)])
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(eligible.clone(), 1)],
            &vec![(unseen.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), -1), (eligible.clone(), 1)],
            &vec![]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(eligible.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(eligible, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let extra = right(7, Value::Null, 1);
    let retry = e
        .apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(b.clone(), -1), (extra.clone(), 1)],
        )
        .unwrap()
        .to_vec();
    assert_eq!(retry, vec![(first, -1), (second.clone(), 1)]);
    let mut clean = JoinCountEngine::new(&p, lim).unwrap();
    clean.apply(Epoch(0), &ls, &rs).unwrap();
    assert_eq!(
        retry,
        clean
            .apply(
                Epoch(1),
                &vec![(fresh.clone(), 1)],
                &vec![(b.clone(), -1), (extra.clone(), 1)]
            )
            .unwrap()
    );
    let mut next = ls.clone();
    next.push((fresh.clone(), 1));
    assert_eq!(
        evaluate(
            &p,
            &snap(
                next,
                vec![
                    (a.clone(), 1),
                    (masked.clone(), 1),
                    (bad.clone(), 1),
                    (extra.clone(), 1)
                ]
            ),
            refs
        )
        .unwrap(),
        BTreeMap::from([(second.clone(), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(yes, -1), (no, -1), (null, -1), (fresh, -1)],
            &vec![(a, -1), (masked, -1), (bad, -1), (extra, -1)]
        )
        .unwrap(),
        &[(second, -1), (zero, 1)]
    );
    for sql in [
        "SELECT COUNT(a.id+1), COUNT(*) FROM l a JOIN l b ON a.id=b.id",
        "SELECT COUNT(o.score+1), COUNT(*) FROM l JOIN o ON l.id+1=o.id",
        "SELECT COUNT(DISTINCT o.score+1), COUNT(*) FROM l JOIN o ON l.id=o.id",
    ] {
        assert!(bind_join(sql, &rel).is_err(), "{sql}");
    }
}
#[test]
fn joined_expression_resource_rejection_retries() {
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "score", LogicalType::BigInt),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "o",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p=bind_join("SELECT l.id, COUNT(o.score+1), COUNT(*) FROM l JOIN o ON l.id=o.id WHERE l.enabled GROUP BY l.id",&rel).unwrap();
    let left = |i| Row::new(&l, vec![Value::BigInt(i), Value::Boolean(true)]).unwrap();
    let right = |i| Row::new(&r, vec![Value::BigInt(i), Value::BigInt(1)]).unwrap();
    let (a, b) = (left(0), right(0));
    let dl = (1..7).map(|i| (left(i), 1)).collect::<Vec<_>>();
    let dr = (1..7).map(|i| (right(i), 1)).collect::<Vec<_>>();
    let bounds = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    for byte in [false, true] {
        let fits = |n| {
            let mut lim = bounds;
            if byte {
                lim.bytes = n
            } else {
                lim.work = n
            };
            JoinCountEngine::new(&p, lim).is_ok_and(|mut e| {
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .is_ok()
                    && e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
                        .is_ok()
            })
        };
        let (mut lo, mut hi) = (0, if byte { bounds.bytes } else { bounds.work });
        assert!(fits(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if fits(mid) { hi = mid } else { lo = mid + 1 }
        }
        let mut lim = bounds;
        if byte {
            lim.bytes = lo
        } else {
            lim.work = lo
        };
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), &dl, &dr),
            Err(if byte {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![(dl[0].0.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(dr[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let actual = e
            .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
            .unwrap()
            .to_vec();
        let mut clean = JoinCountEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap();
        assert_eq!(
            actual,
            clean
                .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(b.clone(), -1)])
                .unwrap()
        );
    }
    let mut lim = bounds;
    lim.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
        .unwrap();
    let before = e.output().to_vec();
    let changed = Row::new(&r, vec![Value::BigInt(0), Value::Null]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(dl[0].0.clone(), 1)],
            &vec![(b.clone(), -1), (changed.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(dl[0].0.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(changed, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(a, -1)], &vec![(b, -1)])
            .unwrap()
            .len(),
        1
    );
}
#[test]
fn joined_count_expression_and_avg_share_representation_and_retry() {
    use rock_algebra::evaluate_avg_representations;
    use rock_engine::JoinAvgEngine;
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "score", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "o",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(o.score+1), AVG(o.amount) FROM l JOIN o ON l.id=o.id",
        &rel,
    )
    .unwrap();
    let lim = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let left = |id, enabled| Row::new(&l, vec![Value::BigInt(id), enabled]).unwrap();
    let right = |id, score, amount| {
        Row::new(
            &r,
            vec![
                Value::BigInt(id),
                score,
                Value::Decimal(Decimal::new(d, amount).unwrap()),
            ],
        )
        .unwrap()
    };
    let yes = left(1, Value::Boolean(true));
    let hidden = left(2, Value::Boolean(false));
    let absent = left(8, Value::Boolean(true));
    let a = right(1, Value::BigInt(2), 1);
    let b = right(1, Value::Null, 2);
    let masked = right(3, Value::BigInt(i64::MAX), 9);
    let extra = right(7, Value::BigInt(0), 1);
    let ls = vec![(yes.clone(), 1), (hidden.clone(), 1)];
    let rs = vec![(a.clone(), 1), (b.clone(), 1), (masked.clone(), 1)];
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    assert!(matches!(
        e.output().iter().next().unwrap().0.values(),
        [Value::BigInt(0), Value::Null]
    ));
    let delta = e.apply(Epoch(0), &ls, &rs).unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(1),Value::Numeric(v)] if v.scale()==16&&v.to_string()=="1.5000000000000000")));
    let src = |a, b| Sources::from([(RelationId(1), a), (RelationId(2), b)]);
    let reference = evaluate_avg_representations(&p, &src(ls.clone(), rs.clone()), refs).unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(1),Value::Numeric(v)] if v.scale()==16&&v.to_string()=="1.5000000000000000")
    );
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(matches!(
        e.apply(Epoch(1), &vec![(absent, -1)], &vec![(extra.clone(), 1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert!(matches!(
        e.apply(Epoch(1), &vec![], &vec![(extra, -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    let delta = e.apply(Epoch(1), &vec![], &vec![(b.clone(), -1)]).unwrap();
    assert!(delta.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(1),Value::Numeric(v)] if v.scale()==20&&v.to_string()=="1.00000000000000000000")));
    let reference =
        evaluate_avg_representations(&p, &src(ls, vec![(a, 1), (masked, 1)]), refs).unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(1),Value::Numeric(v)] if v.scale()==20&&v.to_string()=="1.00000000000000000000")
    );
}

#[test]
fn count_expression_and_avg_share_filtered_join_epoch() {
    use rock_algebra::evaluate_avg_representations;
    use rock_engine::{AvgChanges, AvgRow, JoinAvgEngine};
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "score", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "o",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(o.score+1), AVG(o.amount) FROM l JOIN o ON l.id=o.id WHERE l.enabled",
        &rel,
    )
    .unwrap();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let left = |k, v| Row::new(&l, vec![Value::BigInt(k), v]).unwrap();
    let right = |k, score, n| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                score,
                Value::Decimal(Decimal::new(d, n).unwrap()),
            ],
        )
        .unwrap()
    };
    let yes = left(1, Value::Boolean(true));
    let no = left(2, Value::Boolean(false));
    let unknown = left(3, Value::Null);
    let a = right(1, Value::BigInt(2), 1);
    let b = right(1, Value::Null, 2);
    let masked = right(2, Value::BigInt(i64::MAX), 9);
    let null_masked = right(3, Value::BigInt(i64::MAX), 9);
    let unmatched = right(4, Value::BigInt(i64::MAX), 9);
    let ls = vec![(yes.clone(), 1), (no.clone(), 1), (unknown.clone(), 1)];
    let rs = vec![
        (a.clone(), 1),
        (b.clone(), 1),
        (masked.clone(), 1),
        (null_masked.clone(), 1),
        (unmatched.clone(), 1),
    ];
    fn add(bag: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
        for (r, w) in d.iter() {
            *bag.entry(r.to_owned()).or_default() += w
        }
        bag.retain(|_, w| *w != 0)
    }
    let render = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::BigInt(c), value] = r.values() else {
                    panic!()
                };
                let v = match value {
                    Value::Null => "NULL".to_owned(),
                    Value::Numeric(n) => n.to_string(),
                    _ => panic!(),
                };
                ((*c, v), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(render(&bag), BTreeMap::from([((0, "NULL".into()), 1)]));
    let delta = e.apply(Epoch(0), &ls, &rs).unwrap();
    assert_eq!(delta.len(), 2);
    add(&mut bag, delta);
    assert_eq!(
        render(&bag),
        BTreeMap::from([((1, "1.5000000000000000".into()), 1)])
    );
    let refbag = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), ls.clone()), (RelationId(2), rs.clone())]),
        refs,
    )
    .unwrap();
    assert_eq!(refbag.len(), 1);
    let (rr, w) = refbag.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert!(
        matches!(rr.values(),[Value::BigInt(1),Value::Numeric(v)] if v.scale()==16 && v.to_string()=="1.5000000000000000")
    );
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(Epoch(1), &vec![(no.clone(), -2)], &vec![(b.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let delta = e
        .apply(Epoch(1), &vec![(no.clone(), -1)], &vec![(b.clone(), -1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    add(&mut bag, delta);
    assert_eq!(
        render(&bag),
        BTreeMap::from([((1, "1.00000000000000000000".into()), 1)])
    );
    let refbag = evaluate_avg_representations(
        &p,
        &Sources::from([
            (RelationId(1), vec![(yes.clone(), 1), (unknown.clone(), 1)]),
            (
                RelationId(2),
                vec![
                    (a.clone(), 1),
                    (masked.clone(), 1),
                    (null_masked.clone(), 1),
                    (unmatched.clone(), 1),
                ],
            ),
        ]),
        refs,
    )
    .unwrap();
    assert_eq!(refbag.len(), 1);
    assert!(
        matches!(refbag.first_key_value().unwrap().0.values(),[Value::BigInt(1),Value::Numeric(v)] if v.scale()==20 && v.to_string()=="1.00000000000000000000")
    );
    add(
        &mut bag,
        e.apply(
            Epoch(2),
            &vec![(yes, -1), (unknown, -1)],
            &vec![(a, -1), (masked, -1), (null_masked, -1), (unmatched, -1)],
        )
        .unwrap(),
    );
    assert_eq!(render(&bag), BTreeMap::from([((0, "NULL".into()), 1)]));
}
