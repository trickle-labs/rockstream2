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
