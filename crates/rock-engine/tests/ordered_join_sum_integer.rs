use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn joined_sum_wide_cancellation_reference_and_retry() {
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![field(4, LogicalType::BigInt)]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![],
        vec![AggregateSlot::SumInteger {
            field: FieldId(3),
            id: FieldId(5),
            name: "s".into(),
        }],
    )
    .unwrap();
    let row = |id, value| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id), value]).unwrap();
    let a = row(1, Value::BigInt(1));
    let b = row(2, Value::BigInt(-1));
    let c = row(3, Value::BigInt(0));
    let right = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let left = vec![
        (a.clone(), i64::MAX),
        (b.clone(), i64::MAX),
        (c.clone(), i64::MAX),
    ];
    let delta = e
        .apply(Epoch(0), &left, &vec![(right.clone(), i64::MAX)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    let (zero, weight) = delta.iter().find(|(_, w)| *w == 1).unwrap();
    assert_eq!(*weight, 1);
    assert!(matches!(zero.values(), [Value::Numeric(v)] if v.scale() == 0 && v.to_string() == "0"));
    let zero = zero.clone();
    let expected = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), left),
            (RelationId(2), vec![(right.clone(), i64::MAX)]),
        ]),
        ReferenceLimits {
            rows: 100,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(expected, BTreeMap::from([(zero.clone(), 1)]));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(row(4, Value::Null), 1)],
            &vec![(right.clone(), i64::MIN)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    let delta = e
        .apply(
            Epoch(1),
            &vec![(a, -i64::MAX), (b, -i64::MAX), (c, -i64::MAX)],
            &vec![(right, -i64::MAX)],
        )
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(zero, -1)));
    assert!(
        delta
            .iter()
            .any(|(r, w)| *w == 1 && matches!(r.values(), [Value::Null]))
    );
}

#[test]
fn joined_min_null_cross_terms_and_count_star_overflow() {
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Integer),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, LogicalType::BigInt)]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let slots = vec![
        AggregateSlot::CountStar {
            id: FieldId(4),
            name: "count".into(),
        },
        AggregateSlot::SumInteger {
            field: FieldId(2),
            id: FieldId(5),
            name: "sum".into(),
        },
    ];
    let p = Plan::ordered_aggregates(join, vec![], slots).unwrap();
    let min = Row::new(&l, vec![Value::BigInt(1), Value::Integer(i32::MIN)]).unwrap();
    let null = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let initial = e.output().to_vec();
    let n = 4_294_967_296;
    let delta = e
        .apply(Epoch(0), &vec![(min.clone(), n)], &vec![(right.clone(), 1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    let expected = Row::new(p.schema(), vec![Value::BigInt(n), Value::BigInt(i64::MIN)]).unwrap();
    assert!(delta.contains(&(initial[0].0.clone(), -1)));
    assert!(delta.contains(&(expected.clone(), 1)));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(min.clone(), n)]),
                (RelationId(2), vec![(right.clone(), 1)])
            ]),
            ReferenceLimits {
                rows: 100,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    let old = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(null.clone(), i64::MAX)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), old);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(null.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(
            Epoch(1),
            &vec![(min.clone(), -n), (null.clone(), 1)],
            &vec![(right.clone(), 1)],
        )
        .unwrap();
    let null_result = Row::new(p.schema(), vec![Value::BigInt(2), Value::Null]).unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(expected, -1)));
    assert!(delta.contains(&(null_result.clone(), 1)));
    let delta = e
        .apply(Epoch(2), &vec![(null, -1)], &vec![(right, -2)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(null_result, -1)));
    assert!(delta.contains(&(initial[0].0.clone(), 1)));
}

#[test]
fn joined_output_limit_preserves_both_sources_and_retry() {
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Integer),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, LogicalType::BigInt)]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![FieldId(1)],
        vec![AggregateSlot::SumInteger {
            field: FieldId(2),
            id: FieldId(4),
            name: "s".into(),
        }],
    )
    .unwrap();
    let left = |k, v| Row::new(&l, vec![Value::BigInt(k), Value::Integer(v)]).unwrap();
    let right = |k| Row::new(&r, vec![Value::BigInt(k)]).unwrap();
    let a = left(1, 2);
    let b = left(1, 3);
    let c = left(2, 4);
    let x = right(1);
    let y = right(2);
    let mut lim = limits();
    lim.output_rows = 2;
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(x.clone(), 1)])
        .unwrap();
    let old = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(b.clone(), 1), (c.clone(), 1)],
            &vec![(y.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.output(), old);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(c.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(y.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), &vec![(a.clone(), -1), (b.clone(), 1)], &vec![])
        .unwrap();
    assert_eq!(delta.len(), 2);
    let expected = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(3)]).unwrap();
    assert!(delta.contains(&(old[0].0.clone(), -1)));
    assert!(delta.contains(&(expected.clone(), 1)));
    let reference = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), vec![(b.clone(), 1)]),
            (RelationId(2), vec![(x.clone(), 1)]),
        ]),
        ReferenceLimits {
            rows: 100,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(reference, BTreeMap::from([(expected.clone(), 1)]));
    let drain = e.apply(Epoch(2), &vec![(b, -1)], &vec![(x, -1)]).unwrap();
    assert_eq!(drain, &[(expected, -1)]);
}

#[test]
fn positional_alias_join_uses_physical_sources_and_reference() {
    use rock_algebra::{Expr, Projection};
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::SmallInt),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, LogicalType::BigInt)]).unwrap();
    let alias = |id, schema: Schema, ids: &[u64]| {
        let exprs = schema
            .fields()
            .iter()
            .zip(ids)
            .map(|(f, id)| Projection {
                id: FieldId(*id),
                name: format!("a{id}"),
                expr: Expr::Column(f.id),
            })
            .collect();
        Plan::project(Plan::source(RelationId(id), schema), exprs).unwrap()
    };
    let join = Plan::inner_join(
        alias(1, l.clone(), &[11, 12]),
        alias(2, r.clone(), &[13]),
        vec![(FieldId(11), FieldId(13))],
    )
    .unwrap();
    let p = Plan::ordered_aggregates(
        join,
        vec![],
        vec![AggregateSlot::SumInteger {
            field: FieldId(12),
            id: FieldId(14),
            name: "s".into(),
        }],
    )
    .unwrap();
    let a = Row::new(&l, vec![Value::BigInt(7), Value::SmallInt(-3)]).unwrap();
    let b = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let expected = Row::new(p.schema(), vec![Value::BigInt(-12)]).unwrap();
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let initial = engine.output()[0].0.clone();
    let delta = engine
        .apply(Epoch(0), &vec![(a.clone(), 2)], &vec![(b.clone(), 2)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(initial.clone(), -1)));
    assert!(delta.contains(&(expected.clone(), 1)));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 2)]),
                (RelationId(2), vec![(b.clone(), 2)])
            ]),
            ReferenceLimits {
                rows: 100,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    let delta = engine
        .apply(Epoch(1), &vec![(a, -2)], &vec![(b, -2)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.contains(&(expected, -1)));
    assert!(delta.contains(&(initial, 1)));
}
