use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{AvgEngine, Error, Limits};
use std::collections::BTreeMap;

#[test]
fn filtered_avg_retains_excluded_rows_and_retries() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let row = |flag: Option<i64>, v: Option<i64>| {
        Row::new(
            &schema,
            vec![
                flag.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let source = Plan::source(RelationId(1), schema.clone());
    let filter = Plan::filter(
        source,
        Expr::Greater(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let plan = Plan::avg_bigint(filter, vec![], FieldId(2), FieldId(3), "avg".into()).unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 16,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let yes = row(Some(1), Some(2));
    let no = row(Some(0), Some(99));
    let unknown = row(None, Some(88));
    let input = vec![(yes.clone(), 2), (no.clone(), 1), (unknown.clone(), 1)];
    let changes = engine.apply(Epoch(0), RelationId(1), &input).unwrap();
    let expected = Row::new(
        plan.schema(),
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(20_000_000_000_000_000i128), 16).unwrap(),
        )],
    )
    .unwrap();
    assert!(
        changes
            .iter()
            .any(|(r, w)| r.values() == expected.values() && w == 1)
    );
    let value = changes
        .iter()
        .find_map(|(row, weight)| match row.values() {
            [Value::Numeric(value)] if weight == 1 => Some(value.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(value.scale(), 16);
    assert_eq!(value.to_string(), "2.0000000000000000");
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected, 1)])
    );
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(no.clone(), -2)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(no, -1), (unknown, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn filter_error_does_not_publish_an_avg_epoch() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |flag| Row::new(&schema, vec![Value::BigInt(flag), Value::BigInt(2)]).unwrap();
    let one = || Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    };
    let predicate = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(one()),
        )),
        Box::new(one()),
    );
    let plan = Plan::avg_bigint(
        Plan::filter(Plan::source(RelationId(1), schema.clone()), predicate).unwrap(),
        vec![],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 16,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(row(1), 1), (row(i64::MAX), 1)]
            )
            .err(),
        Some(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(1), -1)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    let changes = engine
        .apply(Epoch(0), RelationId(1), &vec![(row(1), 1)])
        .unwrap();
    let value = changes
        .iter()
        .find_map(|(row, weight)| match row.values() {
            [Value::Numeric(value)] if weight == 1 => Some(value.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(value.to_string(), "2.0000000000000000");
}

#[test]
fn filtered_avg_preserves_scale_only_changes_after_failed_predicate() {
    use rock_engine::AvgRow;
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |flag, v| Row::new(&schema, vec![Value::BigInt(flag), Value::BigInt(v)]).unwrap();
    let one = || Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    };
    let predicate = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(one()),
        )),
        Box::new(one()),
    );
    let plan = Plan::avg_bigint(
        Plan::filter(Plan::source(RelationId(1), schema.clone()), predicate).unwrap(),
        vec![],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 16,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    for (row, weight) in engine.output().iter() {
        *bag.entry(row.to_owned()).or_default() += weight;
    }
    let a = row(1, 1);
    let b = row(1, 2);
    let multiplier = 99_999_999i64;
    for (epoch, delta, expected) in [
        (
            0,
            vec![(a.clone(), 9999), (b.clone(), 1)],
            "1.00010000000000000000",
        ),
        (
            1,
            vec![(a, 9999 * (multiplier - 1)), (b, multiplier - 1)],
            "1.0001000000000000",
        ),
    ] {
        for (row, weight) in engine
            .apply(Epoch(epoch), RelationId(1), &delta)
            .unwrap()
            .iter()
        {
            *bag.entry(row.to_owned()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
        assert_eq!(bag.len(), 1);
        let (row, weight) = bag.first_key_value().unwrap();
        assert_eq!(*weight, 1);
        let [Value::Numeric(value)] = row.values() else {
            panic!("expected numeric AVG");
        };
        assert_eq!(value.to_string(), expected);
    }
    let before = engine
        .output()
        .iter()
        .map(|(row, weight)| (row.to_owned(), weight))
        .collect::<Vec<_>>();
    assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(row(i64::MAX, 5), 1)])
            .err(),
        Some(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(
        engine
            .output()
            .iter()
            .map(|(row, weight)| (row.to_owned(), weight))
            .collect::<Vec<_>>(),
        before
    );
    let retry = engine
        .apply(Epoch(2), RelationId(1), &vec![(row(1, 1), -1)])
        .unwrap();
    assert!(retry.iter().any(|(row, weight)| match row.values() {
        [Value::Numeric(value)] => weight == -1 && value.to_string() == "1.0001000000000000",
        _ => false,
    }));
}

#[test]
fn filtered_collapsed_avg_validates_excluded_rows_and_consolidates() {
    use rock_algebra::Projection;
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let row = |g: Option<i64>, v: Option<i64>| {
        Row::new(
            &schema,
            vec![
                g.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let source = Plan::source(RelationId(1), schema.clone());
    let filter = Plan::filter(
        source,
        Expr::Greater(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let avg = Plan::avg_bigint(
        filter,
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let plan = Plan::project(
        avg,
        vec![Projection {
            id: FieldId(4),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 32,
            output_rows: 16,
            bytes: 1_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let a = row(Some(1), Some(4));
    let b = row(Some(2), Some(4));
    let excluded = row(Some(0), Some(99));
    let output = engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b, 1), (excluded.clone(), 1)],
        )
        .unwrap();
    let (r, weight) = output.iter().next().unwrap();
    let [Value::Numeric(value)] = r.values() else {
        panic!("numeric average");
    };
    assert_eq!(value.to_string(), "4.0000000000000000");
    assert_eq!(weight, 2);
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    let output = engine
        .apply(Epoch(1), RelationId(1), &vec![(a, -1), (excluded, -1)])
        .unwrap();
    let (r, weight) = output.iter().next().unwrap();
    let [Value::Numeric(value)] = r.values() else {
        panic!("numeric average");
    };
    assert_eq!(value.to_string(), "4.0000000000000000");
    assert_eq!(weight, -1);
}
