use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
#[test]
fn filtered_count_expression_shares_epoch_and_masks_overflow() {
    let d = DecimalType::new(8, 2).unwrap();
    let field = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let schema = Schema::new(vec![
        field(1, "x", LogicalType::BigInt),
        field(2, "y", LogicalType::Decimal(d)),
        field(3, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let row = |x, y: i128, enabled| {
        Row::new(
            &schema,
            vec![x, Value::Decimal(Decimal::new(d, y).unwrap()), enabled],
        )
        .unwrap()
    };
    let a = row(Value::Null, 250, Value::Boolean(true));
    let b = row(Value::BigInt(7), -50, Value::Boolean(true));
    let masked = row(Value::BigInt(i64::MAX), 900, Value::Boolean(false));
    let unknown = row(Value::BigInt(i64::MAX), 800, Value::Null);
    let overflow = row(Value::BigInt(i64::MAX), 100, Value::Boolean(true));
    let absent = row(Value::BigInt(8), 200, Value::Boolean(false));
    let sql = "SELECT COUNT(x+1), COUNT(x), SUM(y) FROM t WHERE enabled";
    let p = bind(sql, "t", RelationId(1), schema.clone())
        .expect("COUNT(expression) ordered slots must bind");
    let wrong = bind(
        "SELECT COUNT(y), COUNT(x), SUM(y) FROM t WHERE enabled",
        "t",
        RelationId(1),
        schema,
    )
    .unwrap();
    let out = |p: &rock_algebra::Plan, c1, c2, sum: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(c1),
                Value::BigInt(c2),
                sum.map_or(Value::Null, |n| {
                    Value::Numeric(ScaledNumeric::new(n.into(), 2).unwrap())
                }),
            ],
        )
        .unwrap()
    };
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
    let empty = out(&p, 0, 0, None);
    let first = out(&p, 1, 1, Some(450));
    let second = out(&p, 1, 1, Some(200));
    let mut e = CountEngine::new(&p, lim).unwrap();
    assert_eq!(e.output(), &[(empty.clone(), 1)]);
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), vec![])]), refs).unwrap(),
        BTreeMap::from([(empty.clone(), 1)])
    );
    let initial = vec![
        (a.clone(), 2),
        (b.clone(), 1),
        (masked.clone(), 1),
        (unknown.clone(), 1),
    ];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        &[(empty.clone(), -1), (first.clone(), 1)]
    );
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), initial.clone())]), refs).unwrap(),
        BTreeMap::from([(first.clone(), 1)])
    );
    let mut w = CountEngine::new(&wrong, lim).unwrap();
    let wrong_out = out(&wrong, 3, 1, Some(450));
    let delta = w.apply(Epoch(0), RelationId(1), &initial).unwrap();
    assert_eq!(delta, &[(out(&wrong, 0, 0, None), -1), (wrong_out, 1)]);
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
        e.apply(Epoch(1), RelationId(1), &vec![(overflow.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(overflow, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), -1), (masked, -1)]
        )
        .unwrap(),
        &[(first, -1), (second.clone(), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(
                RelationId(1),
                vec![(a.clone(), 1), (b.clone(), 1), (unknown.clone(), 1)]
            )]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(second.clone(), 1)])
    );
    assert_eq!(
        e.apply(
            Epoch(2),
            RelationId(1),
            &vec![(a, -1), (b, -1), (unknown, -1)]
        )
        .unwrap(),
        &[(second, -1), (empty, 1)]
    );
}
