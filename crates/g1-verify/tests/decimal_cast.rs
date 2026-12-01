use std::collections::BTreeMap;

use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;

#[test]
fn sql_decimal_cast_rounds_collisions_and_retries_after_overflow() {
    let source = DecimalType::new(8, 2).unwrap();
    let target = DecimalType::new(4, 1).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(source),
        nullable: true,
    }])
    .unwrap();
    let row = |n: Option<i128>| {
        Row::new(
            &schema,
            vec![n.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(source, n).unwrap())
            })],
        )
        .unwrap()
    };
    let plan = bind(
        "SELECT CAST(v AS NUMERIC(4,1)) AS x FROM t",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    for sql in [
        "SELECT CAST(v AS NUMERIC(4,1)) FROM t",
        "SELECT t.v::NUMERIC(4,1) FROM t",
    ] {
        assert_eq!(
            bind(sql, "t", RelationId(1), schema.clone())
                .unwrap()
                .schema()
                .fields()[0]
                .name,
            "v"
        );
    }
    let output = |n: Option<i128>| {
        Row::new(
            plan.schema(),
            vec![n.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(target, n).unwrap())
            })],
        )
        .unwrap()
    };
    let input = vec![
        (row(Some(123)), 1),
        (row(Some(124)), 2),
        (row(Some(-125)), 1),
        (row(None), 1),
    ];
    let expected = BTreeMap::from([
        (output(Some(12)), 3),
        (output(Some(-13)), 1),
        (output(None), 1),
    ]);
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 16,
            output_rows: 16,
            bytes: 1_000_000,
            work: 1_000_000,
        },
    )
    .unwrap();
    let actual = engine
        .apply(Epoch(0), RelationId(1), &input)
        .unwrap()
        .iter()
        .cloned()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual, expected);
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
        expected
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(Some(99995)), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    for sql in [
        "SELECT TRY_CAST(v AS NUMERIC(4,1)) FROM t",
        "SELECT CAST(v AS NUMERIC) FROM t",
        "SELECT CAST(v AS NUMERIC(0,1)) FROM t",
        "SELECT CAST(v AS BIGINT) FROM t",
        "SELECT CAST(1 AS NUMERIC(4,1)) FROM t",
    ] {
        assert!(
            bind(sql, "t", RelationId(1), schema.clone()).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn typed_cast_scale_boundaries_and_work_rejection() {
    use rock_algebra::{Expr, Plan, Projection};
    for (source_scale, target_scale, input, expected) in [
        (2, 1, 125, Some(13)),
        (2, 1, -125, Some(-13)),
        (0, 2, 123, Some(12300)),
        (
            38,
            0,
            50_000_000_000_000_000_000_000_000_000_000_000_000,
            Some(1),
        ),
        (
            39,
            0,
            50_000_000_000_000_000_000_000_000_000_000_000_000,
            Some(0),
        ),
        (1000, -1000, 1, Some(0)),
        (-1000, 1000, 0, Some(0)),
        (-1000, 1000, 1, None),
    ] {
        let source = DecimalType::new(38, source_scale).unwrap();
        let target = DecimalType::new(38, target_scale).unwrap();
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::Decimal(source),
            nullable: true,
        }])
        .unwrap();
        let row = Row::new(
            &schema,
            vec![Value::Decimal(Decimal::new(source, input).unwrap())],
        )
        .unwrap();
        let plan = Plan::project(
            Plan::source(RelationId(1), schema),
            vec![Projection {
                id: FieldId(2),
                name: "x".into(),
                expr: Expr::CastDecimal {
                    field: FieldId(1),
                    target,
                },
            }],
        )
        .unwrap();
        assert_eq!(
            plan.schema().fields()[0].data_type,
            LogicalType::Decimal(target)
        );
        assert!(plan.schema().fields()[0].nullable);
        let mut engine = Engine::new(
            &plan,
            Limits {
                input_rows: 2,
                state_rows: 2,
                output_rows: 2,
                bytes: 1_000_000,
                work: 1_000_000,
            },
        )
        .unwrap();
        let result = engine.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)]);
        let reference = evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(row, 1)])]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000,
            },
        );
        if let Some(coefficient) = expected {
            let expected_row = Row::new(
                plan.schema(),
                vec![Value::Decimal(Decimal::new(target, coefficient).unwrap())],
            )
            .unwrap();
            assert_eq!(result.unwrap(), &vec![(expected_row.clone(), 1)]);
            assert_eq!(reference.unwrap(), BTreeMap::from([(expected_row, 1)]));
        } else {
            assert_eq!(result, Err(Error::Overflow));
            assert_eq!(reference, Err(rock_algebra::EvaluationError::Overflow));
        }
    }
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(ty),
        nullable: true,
    }])
    .unwrap();
    let row = Row::new(
        &schema,
        vec![Value::Decimal(Decimal::new(ty, 123).unwrap())],
    )
    .unwrap();
    let plan = bind(
        "SELECT CAST(v AS NUMERIC(4,1)) FROM t",
        "t",
        RelationId(1),
        schema,
    )
    .unwrap();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 2,
            state_rows: 2,
            output_rows: 2,
            bytes: 1_000_000,
            work: rock_core::decimal::CAST_WORK - 1,
        },
    )
    .unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(row, 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn filter_excludes_overflow_before_cast_and_keeps_source_state() {
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |flag| {
        Row::new(
            &schema,
            vec![
                Value::Decimal(Decimal::new(ty, 99995).unwrap()),
                Value::BigInt(flag),
            ],
        )
        .unwrap()
    };
    let plan = bind(
        "SELECT CAST(v AS NUMERIC(4,1)) FROM t WHERE flag > 0",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let mut engine = Engine::new(
        &plan,
        Limits {
            input_rows: 4,
            state_rows: 4,
            output_rows: 4,
            bytes: 1_000_000,
            work: 1_000_000,
        },
    )
    .unwrap();
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(0), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(0), -1), (row(1), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row(0), -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn sql_count_cast_expression_observes_null_overflow_and_retry() {
    use rock_engine::CountEngine;
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(ty),
        nullable: true,
    }])
    .unwrap();
    let row = |n: Option<i128>| {
        Row::new(
            &schema,
            vec![n.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(ty, n).unwrap())
            })],
        )
        .unwrap()
    };
    let plan = bind(
        "SELECT COUNT(CAST(v AS NUMERIC(4,1))) FROM t",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let input = vec![(row(Some(123)), 2), (row(None), 1)];
    let output = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
    let expected = BTreeMap::from([(output(2), 1)]);
    let mut engine = CountEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 16,
            output_rows: 16,
            bytes: 1_000_000,
            work: 10_000_000,
        },
    )
    .unwrap();
    let changes = engine
        .apply(Epoch(0), RelationId(1), &input)
        .unwrap()
        .iter()
        .cloned()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(changes, BTreeMap::from([(output(0), -1), (output(2), 1)]));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(Some(99995)), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}
