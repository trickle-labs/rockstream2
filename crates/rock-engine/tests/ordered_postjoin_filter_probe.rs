use rock_algebra::{AggregateSlot, Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn f(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: true,
    }
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 16,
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
fn plan(pred: Expr) -> (Plan, Schema, Schema, DecimalType) {
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(j, pred).unwrap();
    let p = Plan::ordered_aggregates(
        filtered,
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(5),
                name: "all".into(),
            },
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(6),
                name: "count".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "sum".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(8),
                name: "again".into(),
            },
        ],
    )
    .unwrap();
    (p, l, r, d)
}
#[test]
fn matched_predicate_and_both_source_rollback() {
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(1)),
        )),
        Box::new(lit(0)),
    );
    let (p, l, r, d) = plan(pred);
    let left = |key, flag| Row::new(&l, vec![Value::BigInt(key), flag]).unwrap();
    let right = |key| {
        Row::new(
            &r,
            vec![
                Value::BigInt(key),
                Value::Decimal(Decimal::new(d, 300).unwrap()),
            ],
        )
        .unwrap()
    };
    let yes = left(1, Value::BigInt(2));
    let no = left(1, Value::BigInt(-2));
    let null = left(1, Value::Null);
    let bad = left(9, Value::BigInt(i64::MAX));
    let fresh = left(7, Value::BigInt(1));
    let matched = right(1);
    let pending = right(9);
    let out = |n, amount: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(n),
                Value::BigInt(n),
                amount
                    .map(|v| Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap()))
                    .unwrap_or(Value::Null),
                amount
                    .map(|v| Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap()))
                    .unwrap_or(Value::Null),
            ],
        )
        .unwrap()
    };
    let zero = out(0, None);
    let one = out(1, Some(300));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let initial = vec![
        (yes.clone(), 1),
        (no.clone(), 1),
        (null.clone(), 1),
        (bad.clone(), 1),
    ];
    assert_eq!(
        e.apply(Epoch(0), &initial, &vec![(matched.clone(), 1)])
            .unwrap(),
        &[(zero.clone(), -1), (one.clone(), 1)]
    );
    let [
        Value::BigInt(1),
        Value::BigInt(1),
        Value::Numeric(first),
        Value::Numeric(last),
    ] = e
        .output()
        .iter()
        .find(|(_, weight)| *weight == 1)
        .unwrap()
        .0
        .values()
    else {
        panic!("expected both SUM slots");
    };
    for actual in [first, last] {
        assert_eq!(actual.scale(), 2);
        assert_eq!(actual.display_scale(), 2);
        assert_eq!(actual.to_string(), "3.00");
    }
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), initial.clone()),
                (RelationId(2), vec![(matched.clone(), 1)])
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(one.clone(), 1)])
    );
    // Invalid physical retractions win over a simultaneously matched overflow.
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), -1)],
            &vec![(pending.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(pending.clone(), 1), (right(100), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(pending.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(zero.clone(), -1), (one.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(pending.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(1), &vec![(bad, -1)], &vec![(pending, 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (
                    RelationId(1),
                    vec![(yes.clone(), 1), (no.clone(), 1), (null.clone(), 1)]
                ),
                (RelationId(2), vec![(matched.clone(), 1), (right(9), 1)])
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(one.clone(), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(yes, -1), (no, -1), (null, -1)],
            &vec![(matched, -1), (right(9), -1)]
        )
        .unwrap(),
        &[(one, -1), (zero, 1)]
    );
}
#[test]
fn excluded_wide_pair_never_narrows() {
    for v in [Value::Boolean(false), Value::Null] {
        let (p, l, r, d) = plan(Expr::Literal {
            value: v,
            data_type: LogicalType::Boolean,
        });
        let a = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
        let b = Row::new(
            &r,
            vec![
                Value::BigInt(1),
                Value::Decimal(Decimal::new(d, 300).unwrap()),
            ],
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let initial = e.output().to_vec();
        assert!(
            e.apply(
                Epoch(0),
                &vec![(a.clone(), i64::MAX)],
                &vec![(b.clone(), i64::MAX)]
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            evaluate(
                &p,
                &Sources::from([
                    (RelationId(1), vec![(a.clone(), i64::MAX)]),
                    (RelationId(2), vec![(b.clone(), i64::MAX)])
                ]),
                refs()
            )
            .unwrap(),
            BTreeMap::from([initial[0].clone()])
        );
        assert!(
            e.apply(Epoch(1), &vec![(a, -i64::MAX)], &vec![(b, -i64::MAX)])
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn staged_slots_limits_preserve_both_sources_and_retry() {
    let (p, l, r, d) = plan(Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    });
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(1)]).unwrap();
    let right = |k| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, 200).unwrap()),
            ],
        )
        .unwrap()
    };
    let (seed_l, seed_r) = (left(0), right(0));
    let dl: Vec<_> = (1..=6).map(|k| (left(k), 1)).collect();
    let dr: Vec<_> = (1..=6).map(|k| (right(k), 1)).collect();
    for work in [true, false] {
        let mut hi = if work { 1_000_000_000 } else { 100_000_000 };
        let trial = |n| {
            let mut lim = limits();
            if work {
                lim.work = n
            } else {
                lim.bytes = n
            }
            let Ok(mut e) = JoinCountEngine::new(&p, lim) else {
                return false;
            };
            e.apply(
                Epoch(0),
                &vec![(seed_l.clone(), 1)],
                &vec![(seed_r.clone(), 1)],
            )
            .is_ok()
                && e.apply(Epoch(1), &dl, &dr).is_ok()
        };
        assert!(trial(hi));
        let mut low = 0;
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) { hi = mid } else { low = mid }
        }
        let mut lim = limits();
        if work {
            lim.work = low
        } else {
            lim.bytes = low
        }
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        e.apply(
            Epoch(0),
            &vec![(seed_l.clone(), 1)],
            &vec![(seed_r.clone(), 1)],
        )
        .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(1), &dl, &dr),
            Err(if work {
                Error::WorkLimit
            } else {
                Error::ByteLimit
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
        let retry = e
            .apply(
                Epoch(1),
                &vec![(seed_l.clone(), -1)],
                &vec![(seed_r.clone(), -1)],
            )
            .unwrap()
            .to_vec();
        let mut clean = JoinCountEngine::new(&p, lim).unwrap();
        clean
            .apply(
                Epoch(0),
                &vec![(seed_l.clone(), 1)],
                &vec![(seed_r.clone(), 1)],
            )
            .unwrap();
        assert_eq!(
            retry,
            clean
                .apply(
                    Epoch(1),
                    &vec![(seed_l.clone(), -1)],
                    &vec![(seed_r.clone(), -1)]
                )
                .unwrap()
        );
        assert_eq!(retry.len(), 2);
    }
}

#[test]
fn mixed_side_filter_preserves_nullable_aggregate_support() {
    use rock_algebra::Node;
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(1)),
        )),
        Box::new(Expr::Column(FieldId(3))),
    );
    let (original, l, r, d) = plan(pred);
    let Node::OrderedAggregates { input, .. } = original.node() else {
        panic!("slots")
    };
    let p = Plan::ordered_aggregates(
        (**input).clone(),
        vec![],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(5),
                name: "all".into(),
            },
            AggregateSlot::Count {
                field: FieldId(4),
                id: FieldId(6),
                name: "nonnull".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(4),
                id: FieldId(7),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let left = |flag| Row::new(&l, vec![Value::BigInt(1), flag]).unwrap();
    let yes = left(Value::BigInt(1));
    let no = left(Value::BigInt(0));
    let null = left(Value::Null);
    let present = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 300).unwrap()),
        ],
    )
    .unwrap();
    let missing = Row::new(&r, vec![Value::BigInt(1), Value::Null]).unwrap();
    let out = |all, n, amount: Option<i64>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(all),
                Value::BigInt(n),
                amount
                    .map(|v| Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap()))
                    .unwrap_or(Value::Null),
            ],
        )
        .unwrap()
    };
    let zero = out(0, 0, None);
    let two = out(2, 1, Some(300));
    let one = out(1, 0, None);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let ls = vec![(yes.clone(), 1), (no.clone(), 1), (null.clone(), 1)];
    let rs = vec![(present.clone(), 1), (missing.clone(), 1)];
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &ls, &rs).unwrap(),
        &[(zero, -1), (two.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), ls), (RelationId(2), rs)]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(two.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(present, -1)]).unwrap(),
        &[(two, -1), (one.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(yes, 1), (no, 1), (null, 1)]),
                (RelationId(2), vec![(missing, 1)])
            ]),
            refs()
        )
        .unwrap(),
        BTreeMap::from([(one, 1)])
    );
}
