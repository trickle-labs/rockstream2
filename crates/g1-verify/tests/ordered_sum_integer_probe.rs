use rock_algebra::{AggregateSlot, Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Error, Limits};
use std::collections::BTreeMap;
#[test]
fn direct_filtered_integer_slots_complete_epochs() {
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let s = Schema::new(vec![
        f(1, "x", LogicalType::BigInt),
        f(2, "s", LogicalType::SmallInt),
        f(3, "i", LogicalType::Integer),
        f(4, "b", LogicalType::BigInt),
        f(5, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let row = |x, small, i, b, enabled| Row::new(&s, vec![x, small, i, b, enabled]).unwrap();
    let a = row(
        Value::BigInt(1),
        Value::SmallInt(i16::MAX),
        Value::Integer(i32::MAX),
        Value::BigInt(i64::MAX),
        Value::Boolean(true),
    );
    let b = row(
        Value::Null,
        Value::SmallInt(i16::MIN),
        Value::Integer(i32::MIN),
        Value::BigInt(i64::MIN),
        Value::Boolean(true),
    );
    let hidden = row(
        Value::BigInt(i64::MAX),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Boolean(false),
    );
    let overflow = row(
        Value::BigInt(i64::MAX),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Boolean(true),
    );
    let absent = row(
        Value::BigInt(2),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Boolean(false),
    );
    let input = Plan::filter(Plan::source(RelationId(1), s), Expr::Column(FieldId(5))).unwrap();
    let p = Plan::ordered_aggregates(
        input,
        vec![],
        vec![
            AggregateSlot::CountExpr {
                expr: Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                )),
                id: FieldId(6),
                name: "count".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(2),
                id: FieldId(7),
                name: "small".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(3),
                id: FieldId(8),
                name: "integer".into(),
            },
            AggregateSlot::SumInteger {
                field: FieldId(4),
                id: FieldId(9),
                name: "big".into(),
            },
        ],
    )
    .unwrap();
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
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.data_type)
            .collect::<Vec<_>>(),
        vec![
            LogicalType::BigInt,
            LogicalType::BigInt,
            LogicalType::BigInt,
            LogicalType::Numeric
        ]
    );
    let out = |count, s: Option<i64>, i: Option<i64>, b: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(count),
                s.map_or(Value::Null, Value::BigInt),
                i.map_or(Value::Null, Value::BigInt),
                b.map_or(Value::Null, |n| {
                    Value::Numeric(ScaledNumeric::new(n.into(), 0).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let zero = out(0, None, None, None);
    let first = out(1, Some(-1), Some(-1), Some(-1));
    let second = out(
        1,
        Some(i16::MAX as i64),
        Some(i32::MAX as i64),
        Some(i64::MAX as i128),
    );
    let mut e = CountEngine::new(&p, lim).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let initial = vec![(a.clone(), 1), (b.clone(), 1), (hidden.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        &[(zero.clone(), -1), (first.clone(), 1)]
    );
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), initial)]), refs).unwrap(),
        BTreeMap::from([(first.clone(), 1)])
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(overflow.clone(), 1), (absent, -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(overflow, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), i64::MAX - 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(b, -1), (hidden.clone(), -1)]
        )
        .unwrap(),
        &[(first, -1), (second.clone(), 1)]
    );
    let [_, _, _, Value::Numeric(n)] = e.output()[1].0.values() else {
        panic!()
    };
    assert_eq!(n.scale(), 0);
    assert_eq!(n.to_string(), i64::MAX.to_string());
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a.clone(), 1)])]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(second.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(a.clone(), -1)])
            .unwrap(),
        &[(second, -1), (zero.clone(), 1)]
    );
    let wide = out(
        2,
        Some(2 * i64::from(i16::MAX)),
        Some(2 * i64::from(i32::MAX)),
        Some(2 * i128::from(i64::MAX)),
    );
    assert_eq!(
        e.apply(Epoch(3), RelationId(1), &vec![(a.clone(), 2)])
            .unwrap(),
        &[(zero, -1), (wide.clone(), 1)]
    );
    let [_, _, _, Value::Numeric(n)] = e.output()[1].0.values() else {
        panic!()
    };
    assert_eq!(n.scale(), 0);
    assert_eq!(n.to_string(), "18446744073709551614");
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), vec![(a, 2)])]), refs).unwrap(),
        BTreeMap::from([(wide, 1)])
    );
}
