use rock_algebra::{AggregateSlot, Expr, Plan, Projection};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
fn field(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 1,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn joined_key_dropping_collisions_and_late_output_retry() {
    let d = DecimalType::new(8, 2).unwrap();
    let ls = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::BigInt),
    ])
    .unwrap();
    let rs = Schema::new(vec![
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let left = |g| {
        Row::new(
            &ls,
            vec![Value::BigInt(1), Value::BigInt(g), Value::BigInt(7)],
        )
        .unwrap()
    };
    let right = |v| {
        Row::new(
            &rs,
            vec![
                Value::BigInt(1),
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b, r, r_new) = (left(10), left(20), right(250), right(300));
    let join = Plan::inner_join(
        Plan::source(RelationId(1), ls.clone()),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let aggregate = Plan::ordered_aggregates(
        join,
        vec![FieldId(2)],
        vec![
            AggregateSlot::Count {
                field: FieldId(3),
                id: FieldId(6),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(5),
                id: FieldId(7),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let plan = Plan::project(
        aggregate,
        vec![
            Projection {
                id: FieldId(8),
                name: "c".into(),
                expr: Expr::Column(FieldId(6)),
            },
            Projection {
                id: FieldId(9),
                name: "s".into(),
                expr: Expr::Column(FieldId(7)),
            },
        ],
    )
    .unwrap();
    let output = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(250), 2).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1), (b.clone(), 1)],
            &vec![(r.clone(), 1)]
        )
        .unwrap(),
        &vec![(output.clone(), 2)]
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![],
            &vec![(r.clone(), -1), (r_new.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.output(), &vec![(output.clone(), 2)]);
    let [Value::BigInt(1), Value::Numeric(sum)] = e.output()[0].0.values() else {
        panic!("expected projected sum")
    };
    assert_eq!(sum.scale(), 2);
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), -2)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(r_new, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let mut clean = JoinCountEngine::new(&plan, limits()).unwrap();
    clean
        .apply(
            Epoch(0),
            &vec![(a.clone(), 1), (b.clone(), 1)],
            &vec![(r.clone(), 1)],
        )
        .unwrap();
    let expected = clean
        .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![])
        .unwrap()
        .to_vec();
    assert_eq!(expected, vec![(output.clone(), -1)]);
    assert_eq!(
        e.apply(Epoch(1), &vec![(a, -1)], &vec![]).unwrap(),
        expected
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(b, -1)], &vec![(r, -1)]).unwrap(),
        &vec![(output, -1)]
    );
}

#[test]
fn direct_source_projected_groups_consolidate_and_retry() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_engine::CountEngine;
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |g| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::BigInt(7),
                Value::Decimal(Decimal::new(d, 250).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b) = (row(10), row(20));
    let agg = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(4),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let plan = Plan::project(
        agg,
        vec![
            Projection {
                id: FieldId(6),
                name: "c".into(),
                expr: Expr::Column(FieldId(4)),
            },
            Projection {
                id: FieldId(7),
                name: "s".into(),
                expr: Expr::Column(FieldId(5)),
            },
        ],
    )
    .unwrap();
    let out = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(250), 2).unwrap()),
        ],
    )
    .unwrap();
    let input = vec![(a.clone(), 1), (b.clone(), 1)];
    let mut e = CountEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &input).unwrap(),
        &vec![(out.clone(), 2)]
    );
    let [Value::BigInt(1), Value::Numeric(sum)] = e.output()[0].0.values() else {
        panic!("expected projected sum")
    };
    assert_eq!(sum.scale(), 2);
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000_000,
                rows: 128,
                bytes: 100_000_000
            }
        )
        .unwrap(),
        std::collections::BTreeMap::from([(out.clone(), 2)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]).unwrap(),
        &vec![(out.clone(), -1)]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(b, -1)]).unwrap(),
        &vec![(out, -1)]
    );
}

#[test]
fn ungrouped_slot_projection_obeys_constructor_work_limit() {
    use rock_engine::CountEngine;
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let agg = Plan::ordered_aggregates(
        Plan::source(RelationId(1), schema),
        vec![],
        vec![
            AggregateSlot::Count {
                field: FieldId(1),
                id: FieldId(3),
                name: "c".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(2),
                id: FieldId(4),
                name: "s".into(),
            },
        ],
    )
    .unwrap();
    let plan = Plan::project(
        agg,
        vec![Projection {
            id: FieldId(5),
            name: "s".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    let fits = |n| {
        let mut l = limits();
        l.work = n;
        CountEngine::new(&plan, l).is_ok()
    };
    let (mut lo, mut hi) = (0, 1_000_000);
    assert!(fits(hi));
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if fits(mid) { hi = mid } else { lo = mid + 1 }
    }
    assert!(lo > 0);
    let mut low = limits();
    low.work = lo - 1;
    assert!(matches!(
        CountEngine::new(&plan, low),
        Err(Error::WorkLimit)
    ));
    let mut enough = limits();
    enough.work = lo;
    let e = CountEngine::new(&plan, enough).unwrap();
    let expected = Row::new(plan.schema(), vec![Value::Null]).unwrap();
    assert_eq!(e.output(), &vec![(expected, 1)]);
}
