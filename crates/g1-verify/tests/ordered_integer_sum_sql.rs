use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
fn f(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
#[test]
fn original_sql_wide_cancellation_and_atomic_negative_boundary() {
    let l = Schema::new(vec![f(1, "k", LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "id", LogicalType::BigInt),
        f(3, "v", LogicalType::Integer),
        f(4, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let relations = [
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
        "SELECT COUNT(r.x), SUM(r.v) FROM l JOIN r ON l.k=r.k",
        &relations,
    )
    .unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let right = |id, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(1),
                Value::BigInt(id),
                Value::Integer(v),
                Value::Null,
            ],
        )
        .unwrap()
    };
    let pos = right(1, 1);
    let neg = right(2, -1);
    let rs = vec![(pos.clone(), i64::MAX), (neg.clone(), i64::MAX)];
    let mut engine = JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let init = engine.output()[0].0.clone();
    let zero = Row::new(p.schema(), vec![Value::BigInt(0), Value::BigInt(0)]).unwrap();
    let delta = engine
        .apply(Epoch(0), &vec![(left.clone(), i64::MAX)], &rs)
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(init.clone(), -1)));
    assert!(delta.contains(&(zero.clone(), 1)));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(left.clone(), i64::MAX)]),
                (RelationId(2), rs)
            ]),
            ReferenceLimits {
                rows: 100,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(zero.clone(), 1)])
    );
    let old = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(pos.clone(), -i64::MAX)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.output(), old);
    assert_eq!(engine.epoch(), Epoch(1));
    let delta = engine
        .apply(
            Epoch(1),
            &vec![(left, -i64::MAX)],
            &vec![(pos, -i64::MAX), (neg, -i64::MAX)],
        )
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(zero, -1)));
    assert!(delta.contains(&(init, 1)));
}

#[test]
fn filtered_join_count_expression_and_integer_sum_retry() {
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
        f(3, "v", LogicalType::Integer),
    ])
    .unwrap();
    let relations = [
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
        "SELECT COUNT(r.x+1), SUM(r.v) FROM l JOIN r ON l.k=r.k WHERE l.enabled",
        &relations,
    )
    .unwrap();
    let left =
        |key, enabled| Row::new(&l, vec![Value::BigInt(key), Value::Boolean(enabled)]).unwrap();
    let right = |key, x, v| Row::new(&r, vec![Value::BigInt(key), x, Value::Integer(v)]).unwrap();
    let null = right(1, Value::Null, 4);
    let good = right(1, Value::BigInt(2), 6);
    let bad = right(2, Value::BigInt(i64::MAX), 8);
    let zero = Row::new(p.schema(), vec![Value::BigInt(0), Value::Null]).unwrap();
    let first = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(14)]).unwrap();
    let second = Row::new(p.schema(), vec![Value::BigInt(2), Value::BigInt(20)]).unwrap();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 100,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let ls = vec![(left(1, true), 1), (left(2, false), 1)];
    let rs = vec![(null.clone(), 2), (good.clone(), 1), (bad.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), &ls, &rs).unwrap(),
        &[(zero.clone(), -1), (first.clone(), 1)]
    );
    let snapshot = |right| Sources::from([(RelationId(1), ls.clone()), (RelationId(2), right)]);
    assert_eq!(
        evaluate(&p, &snapshot(rs.clone()), refs).unwrap(),
        BTreeMap::from([(first.clone(), 1)])
    );
    let previous = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(left(2, false), -1), (left(2, true), 1)],
            &vec![]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), previous);
    assert_eq!(
        e.apply(Epoch(1), &vec![(left(2, true), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(good.clone(), 1)])
            .unwrap(),
        &[(first, -1), (second.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &snapshot(vec![(null.clone(), 2), (good.clone(), 2), (bad.clone(), 1)]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(second.clone(), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(left(1, true), -1), (left(2, false), -1)],
            &vec![(null, -2), (good, -2), (bad, -1)]
        )
        .unwrap(),
        &[(second, -1), (zero, 1)]
    );
}
