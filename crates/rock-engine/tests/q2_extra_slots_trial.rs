use rock_algebra::{
    AggregateSlot, Expr, Node, Plan, Projection, ReferenceLimits, Sources, evaluate,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, "k", LogicalType::BigInt),
            field(2, "x", LogicalType::BigInt),
            field(3, "s", LogicalType::SmallInt),
            field(4, "i", LogicalType::Integer),
            field(5, "b", LogicalType::BigInt),
            field(6, "tag", LogicalType::BigInt),
        ])
        .unwrap(),
        Schema::new(vec![field(7, "k", LogicalType::BigInt)]).unwrap(),
    )
}
fn plan(slots: Vec<AggregateSlot>, both: bool) -> (Plan, Schema, Schema) {
    let (s, r) = schemas();
    let role = |on| {
        let input = Plan::filter(
            Plan::source(RelationId(1), s.clone()),
            Expr::Literal {
                value: Value::Boolean(on),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap();
        Plan::project(
            input,
            (1..=5)
                .map(|id| Projection {
                    id: FieldId(id + 10),
                    name: format!("f{id}"),
                    expr: Expr::Column(FieldId(id)),
                })
                .collect(),
        )
        .unwrap()
    };
    let join = Plan::inner_join(
        Plan::union_all(role(true), role(both)).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(7))],
    )
    .unwrap();
    (
        Plan::ordered_aggregates(join, vec![FieldId(11)], slots).unwrap(),
        s,
        r,
    )
}
fn bounds() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn star(id: u64) -> AggregateSlot {
    AggregateSlot::CountStar {
        id: FieldId(id),
        name: format!("c{id}"),
    }
}
fn count(id: u64) -> AggregateSlot {
    AggregateSlot::Count {
        field: FieldId(12),
        id: FieldId(id),
        name: format!("c{id}"),
    }
}
fn sum(id: u64, field: u64) -> AggregateSlot {
    AggregateSlot::SumInteger {
        field: FieldId(field),
        id: FieldId(id),
        name: format!("s{id}"),
    }
}
fn row(s: &Schema, x: Value, small: i16, integer: i32, big: i64, tag: i64) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(1),
            x,
            Value::SmallInt(small),
            Value::Integer(integer),
            Value::BigInt(big),
            Value::BigInt(tag),
        ],
    )
    .unwrap()
}
fn rrow(s: &Schema) -> Row {
    Row::new(s, vec![Value::BigInt(1)]).unwrap()
}
#[test]
fn count_and_integer_sum_types_complete_epochs_and_retry() {
    let (p, s, r) = plan(
        vec![star(20), count(21), sum(22, 13), sum(23, 14), sum(24, 15)],
        true,
    );
    let a = row(&s, Value::Null, 1, -2, 3, 1);
    let b = row(&s, Value::BigInt(5), 2, 4, -1, 2);
    let c = row(&s, Value::BigInt(7), 3, 5, 7, 3);
    let right = rrow(&r);
    let out = |all, nonnull, small, integer, big| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(1),
                Value::BigInt(all),
                Value::BigInt(nonnull),
                Value::BigInt(small),
                Value::BigInt(integer),
                Value::Numeric(NumericInteger::from(big).into()),
            ],
        )
        .unwrap()
    };
    let seed = vec![(a.clone(), 1), (b.clone(), 2)];
    let rr = vec![(right.clone(), 1)];
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let mut clean = JoinCountEngine::new(&p, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &seed), (RelationId(2), &rr)])
            .unwrap(),
        &[(out(6, 4, 10, 12, 2), 1)]
    );
    clean
        .apply_sources(Epoch(0), &[(RelationId(1), &seed), (RelationId(2), &rr)])
        .unwrap();
    let mut observed = BTreeMap::new();
    for (row, weight) in e.output() {
        *observed.entry(row.clone()).or_default() += weight;
    }
    assert_eq!(observed, BTreeMap::from([(out(6, 4, 10, 12, 2), 1)]));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), seed.clone()), (RelationId(2), rr.clone())]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out(6, 4, 10, 12, 2), 1)])
    );
    let before = e.output().to_vec();
    let too_large = row(&s, Value::BigInt(2), 0, i32::MAX, 0, 99);
    let large = vec![(too_large.clone(), 5_000_000_000)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &large), (RelationId(2), &empty)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(too_large, -1)]),
                (RelationId(2), &empty)
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let missing = vec![(c.clone(), -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &missing), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let change = vec![(a, -1), (c.clone(), 1)];
    let actual = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &change), (RelationId(2), &empty)],
        )
        .unwrap()
        .to_vec();
    assert_eq!(actual.len(), 2);
    assert!(
        actual.contains(&(out(6, 4, 10, 12, 2), -1))
            && actual.contains(&(out(6, 6, 14, 26, 10), 1))
    );
    for (row, weight) in &actual {
        *observed.entry(row.clone()).or_default() += weight;
    }
    observed.retain(|_, weight| *weight != 0);
    assert_eq!(observed, BTreeMap::from([(out(6, 6, 14, 26, 10), 1)]));
    assert_eq!(
        actual,
        clean
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &change), (RelationId(2), &empty)]
            )
            .unwrap()
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(b, 2), (c, 1)]), (RelationId(2), rr)]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out(6, 6, 14, 26, 10), 1)])
    );
}
#[test]
fn count_star_final_overflow_and_same_result_swap() {
    let (p, s, r) = plan(vec![star(20)], false);
    let a = row(&s, Value::BigInt(2), 0, 0, 0, 1);
    let b = row(&s, Value::BigInt(1), 0, 0, 0, 2);
    let c = row(&s, Value::BigInt(0), 0, 0, 0, 3);
    let right = rrow(&r);
    let left = vec![(a.clone(), i64::MAX)];
    let rr = vec![(right.clone(), 1)];
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let mut clean = JoinCountEngine::new(&p, bounds()).unwrap();
    let out = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(i64::MAX)]).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &rr)])
            .unwrap(),
        &[(out.clone(), 1)]
    );
    clean
        .apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &rr)])
        .unwrap();
    let swap = vec![(a, -i64::MAX), (b.clone(), i64::MAX)];
    let empty = vec![];
    assert!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &swap), (RelationId(2), &empty)])
            .unwrap()
            .is_empty()
    );
    clean
        .apply_sources(Epoch(1), &[(RelationId(1), &swap), (RelationId(2), &empty)])
        .unwrap();
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(b.clone(), i64::MAX)]),
                (RelationId(2), rr)
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out.clone(), 1)])
    );
    let failed = vec![(c.clone(), 1)];
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[(RelationId(1), &failed), (RelationId(2), &empty)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    let bad = vec![(c, -1)];
    assert_eq!(
        e.apply_sources(Epoch(2), &[(RelationId(1), &bad), (RelationId(2), &empty)]),
        Err(Error::InvalidMultiplicity)
    );
    let drain = vec![(b, -i64::MAX)];
    let rrdrain = vec![(right, -1)];
    let delta = e
        .apply_sources(
            Epoch(2),
            &[(RelationId(1), &drain), (RelationId(2), &rrdrain)],
        )
        .unwrap()
        .to_vec();
    assert_eq!(delta, vec![(out, -1)]);
    assert_eq!(
        delta,
        clean
            .apply_sources(
                Epoch(2),
                &[(RelationId(1), &drain), (RelationId(2), &rrdrain)]
            )
            .unwrap()
    );
}
#[test]
fn null_count_and_zero_integer_sum_ignore_wide_presence() {
    let (p, s, r) = plan(vec![count(20), sum(21, 14)], true);
    let a = row(&s, Value::Null, 0, 1, 0, 1);
    let b = row(&s, Value::Null, 0, 1, 0, 2);
    let c = row(&s, Value::Null, 0, -1, 0, 3);
    let d = row(&s, Value::Null, 0, -1, 0, 4);
    let right = rrow(&r);
    let left = vec![(a, i64::MAX), (b, i64::MAX), (c, i64::MAX), (d, i64::MAX)];
    let rr = vec![(right, i64::MAX)];
    let expected = Row::new(
        p.schema(),
        vec![Value::BigInt(1), Value::BigInt(0), Value::BigInt(0)],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &rr)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), left.clone()), (RelationId(2), rr.clone())]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    let before = e.output().to_vec();
    let nonnull = row(&s, Value::BigInt(1), 0, 0, 0, 5);
    let bad = vec![(nonnull.clone(), 1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &bad), (RelationId(2), &empty)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(nonnull, -1)]),
                (RelationId(2), &empty)
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let drain_left = left
        .into_iter()
        .map(|(row, weight)| (row, -weight))
        .collect();
    let drain_right = rr.into_iter().map(|(row, weight)| (row, -weight)).collect();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &drain_left), (RelationId(2), &drain_right)]
        )
        .unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn scalar_count_and_integer_sums_establish_empty_once_and_preserve_nulls() {
    let (grouped, s, r) = plan(vec![count(20), sum(21, 14), sum(22, 15)], true);
    let Node::OrderedAggregates { input, .. } = grouped.node() else {
        panic!()
    };
    let p = Plan::ordered_aggregates(
        input.as_ref().clone(),
        vec![],
        vec![count(20), sum(21, 14), sum(22, 15)],
    )
    .unwrap();
    let row = Row::new(
        &s,
        vec![
            Value::BigInt(1),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::BigInt(5),
        ],
    )
    .unwrap();
    let right = rrow(&r);
    let out = Row::new(p.schema(), vec![Value::BigInt(0), Value::Null, Value::Null]).unwrap();
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    assert_eq!(e.output(), &[(out.clone(), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out.clone(), 1)])
    );
    let left = vec![(row.clone(), 2)];
    let rr = vec![(right.clone(), 1)];
    assert!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &rr)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), left), (RelationId(2), rr)]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(out.clone(), 1)])
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(row, -2)]),
                (RelationId(2), &vec![(right, -1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
}
