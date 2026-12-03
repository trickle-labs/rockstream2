use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

#[test]
fn joined_expression_wide_simultaneous_and_retry() {
    let field = |id, name: &str, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    };
    let l = Schema::new(vec![field(1, "k", false)]).unwrap();
    let r = Schema::new(vec![field(1, "k", false), field(2, "v", true)]).unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join("SELECT SUM(r.v+1) FROM l JOIN r ON l.k=r.k", &rel).unwrap();
    let lr = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let right = |k, v| Row::new(&r, vec![Value::BigInt(k), v]).unwrap();
    let good = right(1, Value::BigInt(i64::MAX - 1));
    let bad = right(1, Value::BigInt(i64::MAX));
    let masked = right(2, Value::BigInt(i64::MAX));
    let null = right(1, Value::Null);
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let zero = Row::new(p.schema(), vec![Value::Null]).unwrap();
    let square = i128::from(i64::MAX) * i128::from(i64::MAX);
    let expected = Row::new(
        p.schema(),
        vec![Value::Numeric(NumericInteger::from(square).into())],
    )
    .unwrap();
    let mut engine = JoinCountEngine::new(&p, lim).unwrap();
    assert_eq!(engine.output(), &[(zero.clone(), 1)]);
    let left = vec![(lr.clone(), 1)];
    let right0 = vec![
        (good.clone(), i64::MAX),
        (masked.clone(), 1),
        (null.clone(), 1),
    ];
    assert_eq!(
        engine.apply(Epoch(0), &left, &right0).unwrap(),
        &[(zero.clone(), -1), (expected.clone(), 1)]
    );
    let check = |lweight, rweight| {
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(lr.clone(), lweight)]),
                (
                    RelationId(2),
                    vec![
                        (good.clone(), rweight),
                        (masked.clone(), 1),
                        (null.clone(), 1),
                    ],
                ),
            ]),
            refs,
        )
    };
    assert_eq!(
        check(1, i64::MAX).unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    assert!(
        engine
            .apply(
                Epoch(1),
                &vec![(lr.clone(), i64::MAX - 1)],
                &vec![(good.clone(), -(i64::MAX - 1))]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        check(i64::MAX, 1).unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    let before = engine.output().to_vec();
    let wrong_schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "k".into(),
        data_type: LogicalType::Boolean,
        nullable: false,
    }])
    .unwrap();
    let malformed = Row::new(&wrong_schema, vec![Value::Boolean(true)]).unwrap();
    assert!(matches!(
        engine.apply(Epoch(2), &vec![(malformed, 0)], &vec![(bad.clone(), 1)]),
        Err(Error::InvalidRow(_))
    ));
    let rejected_left = Row::new(&l, vec![Value::BigInt(3)]).unwrap();
    assert_eq!(
        engine.apply(
            Epoch(2),
            &vec![(lr.clone(), -1), (rejected_left.clone(), 1)],
            &vec![(bad.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.output(), before);
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(
        engine.apply(Epoch(2), &vec![(rejected_left, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        engine.apply(Epoch(2), &vec![], &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        engine
            .apply(Epoch(2), &vec![], &vec![(null, -1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine
            .apply(
                Epoch(3),
                &vec![(lr, -i64::MAX)],
                &vec![(good, -1), (masked, -1)]
            )
            .unwrap(),
        &[(expected, -1), (zero, 1)]
    );
}

#[test]
fn grouped_expression_simultaneous_changes_and_wrong_argument() {
    let field = |id, name: &str, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    };
    let l = Schema::new(vec![field(1, "k", false)]).unwrap();
    let r = Schema::new(vec![field(1, "k", false), field(2, "v", true)]).unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT l.k, SUM(r.v+1) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        &rel,
    )
    .unwrap();
    let wrong = bind_join(
        "SELECT l.k, SUM(r.v) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        &rel,
    )
    .unwrap();
    let lr = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let rr = |v| Row::new(&r, vec![Value::BigInt(1), v]).unwrap();
    let old = rr(Value::BigInt(2));
    let new = rr(Value::BigInt(4));
    let null = rr(Value::Null);
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let out = |n| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(1),
                Value::Numeric(NumericInteger::from(n).into()),
            ],
        )
        .unwrap()
    };
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(lr.clone(), 1)],
            &vec![(old.clone(), 1), (null.clone(), 1)]
        )
        .unwrap(),
        &[(out(3), 1)]
    );
    let left = vec![(lr.clone(), 2)];
    let right = vec![(new.clone(), 1), (null.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(1), &vec![(lr.clone(), 1)], &vec![(old, -1), (new, 1)])
            .unwrap(),
        &[(out(3), -1), (out(10), 1)]
    );
    let sources = Sources::from([(RelationId(1), left), (RelationId(2), right)]);
    assert_eq!(
        evaluate(&p, &sources, refs).unwrap(),
        BTreeMap::from([(out(10), 1)])
    );
    assert_ne!(
        evaluate(&wrong, &sources, refs).unwrap(),
        BTreeMap::from([(out(10), 1)])
    );
}

#[test]
fn joined_sum_expression_work_and_byte_rejection_retries() {
    let f = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    };
    let l = Schema::new(vec![f(1, "k")]).unwrap();
    let r = Schema::new(vec![f(1, "k"), f(2, "v")]).unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT l.k, SUM(r.v+1) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        &rel,
    )
    .unwrap();
    let left = |i| Row::new(&l, vec![Value::BigInt(i)]).unwrap();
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
            }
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
        }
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
}
