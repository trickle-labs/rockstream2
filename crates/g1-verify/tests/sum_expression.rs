//! SQL-bound direct BIGINT SUM expressions over validated source rows.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(g: i64, v: Option<i64>, tag: i64, enabled: bool) -> Row {
    Row::new(
        &schema(),
        vec![
            Value::BigInt(g),
            v.map_or(Value::Null, Value::BigInt),
            Value::BigInt(tag),
            Value::Boolean(enabled),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 64,
        output_rows: 32,
        bytes: 2_000_000,
        work: 2_000_000_000,
    }
}
fn num(n: i64) -> Value {
    Value::Numeric(NumericInteger::from(n).into())
}

#[test]
fn grouped_collisions_mask_errors_and_retry() {
    let plan = bind(
        "SELECT SUM(v + 1) FROM items WHERE enabled GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let out = |v| Row::new(plan.schema(), vec![v]).unwrap();
    let mut e = SumEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    let a = row(1, Some(3), 1, true);
    let b = row(2, Some(3), 2, true);
    let hidden = row(3, Some(i64::MAX), 3, false);
    let null = row(4, None, 4, true);
    let first = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![
                (a.clone(), 1),
                (b.clone(), 1),
                (hidden.clone(), 1),
                (null, 1),
            ],
        )
        .unwrap();
    assert_eq!(
        first
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>(),
        std::collections::BTreeMap::from([(out(num(4)), 2), (out(Value::Null), 1)])
    );
    let before = e.output().to_vec();
    let bad = row(3, Some(i64::MAX), 3, true);
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(hidden.clone(), -1), (bad, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let absent = row(90, Some(0), 0, true);
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(row(8, Some(i64::MAX), 0, true), 1), (absent, -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    e.apply(Epoch(1), RelationId(1), &vec![(a, -1), (hidden, -1)])
        .unwrap();
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn ungrouped_null_and_wide_equal_expression_support() {
    let plan = bind(
        "SELECT SUM(v + 1) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let out = |v| Row::new(plan.schema(), vec![v]).unwrap();
    let mut e = SumEngine::new(&plan, limits()).unwrap();
    assert_eq!(e.output(), &[(out(Value::Null), 1)]);
    let a = row(1, Some(-1), 1, true);
    let b = row(1, Some(-1), 2, true);
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), i64::MAX), (b.clone(), i64::MAX)]
        )
        .unwrap(),
        &[(out(Value::Null), -1), (out(num(0)), 1)]
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a, -i64::MAX), (b, -i64::MAX)]
        )
        .unwrap(),
        &[(out(num(0)), -1), (out(Value::Null), 1)]
    );
}

#[test]
fn malformed_zero_weight_and_resource_rejections_retry() {
    let plan = bind(
        "SELECT SUM(v + 1) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = SumEngine::new(&plan, limits()).unwrap();
    let invalid_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
    ])
    .unwrap();
    let malformed = Row::new(
        &invalid_schema,
        vec![
            Value::BigInt(1),
            Value::Boolean(true),
            Value::BigInt(1),
            Value::Boolean(true),
        ],
    )
    .unwrap();
    assert!(matches!(
        e.apply(Epoch(0), RelationId(1), &vec![(malformed, 0)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    let a = row(1, Some(1), 1, true);
    let b = row(2, Some(2), 2, true);
    let mut bound = limits();
    bound.output_rows = 1;
    let mut limited = SumEngine::new(&plan, bound).unwrap();
    assert_eq!(
        limited.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1), (b, 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(limited.epoch(), Epoch(0));
    assert!(limited.output().is_empty());
    assert!(
        limited
            .apply(Epoch(0), RelationId(1), &vec![(a, 1)])
            .is_ok()
    );
}

#[test]
fn expression_budget_exhaustion_preserves_epoch_and_allows_retry() {
    let plan = bind(
        "SELECT SUM(v + 1) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let a = row(1, Some(2), 1, true);
    for is_bytes in [true, false] {
        let mut found = false;
        for n in (1024..1_000_000).step_by(1024) {
            let mut bound = limits();
            if is_bytes {
                bound.bytes = n;
            } else {
                bound.work = n;
            }
            let Ok(mut engine) = SumEngine::new(&plan, bound) else {
                continue;
            };
            let before = engine.output().to_vec();
            let expected = if is_bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            if engine.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]) == Err(expected) {
                assert_eq!(engine.epoch(), Epoch(0));
                assert_eq!(engine.output(), before);
                if engine.apply(Epoch(0), RelationId(1), &vec![]).is_ok() {
                    found = true;
                    break;
                }
            }
        }
        assert!(found, "no retryable resource limit for bytes={is_bytes}");
    }
}
