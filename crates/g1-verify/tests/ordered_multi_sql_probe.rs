use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

#[test]
fn ordered_sql_raw_cuts_and_wrong_argument() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "z".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
        Field {
            id: FieldId(4),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap();
    let row = |x, y: Option<i128>, z: Option<i128>, enabled| {
        Row::new(
            &schema,
            vec![
                x,
                y.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                z.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                enabled,
            ],
        )
        .unwrap()
    };
    let a = row(Value::Null, Some(250), Some(900), Value::Boolean(true));
    let b = row(Value::BigInt(7), Some(-50), None, Value::Boolean(true));
    let excluded = row(Value::BigInt(9), Some(999), Some(100), Value::Null);
    let sql = "SELECT SUM(y) AS s, COUNT(*) AS all_count, COUNT(x) AS c FROM t WHERE enabled";
    let wrong = "SELECT SUM(z) AS s, COUNT(*) AS all_count, COUNT(x) AS c FROM t WHERE enabled";
    let p = bind(sql, "t", RelationId(1), schema.clone()).unwrap();
    let w = bind(wrong, "t", RelationId(1), schema.clone()).unwrap();
    let out = |plan: &rock_algebra::Plan, sum: Option<i128>, all, count| {
        Row::new(
            plan.schema(),
            vec![
                sum.map_or(Value::Null, |v| {
                    Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap())
                }),
                Value::BigInt(all),
                Value::BigInt(count),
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
    let mut e = CountEngine::new(&p, lim).unwrap();
    let mut other = CountEngine::new(&w, lim).unwrap();
    let initial = out(&p, None, 0, 0);
    assert_eq!(e.output(), &[(initial.clone(), 1)]);
    let changes = vec![(a.clone(), 2), (b.clone(), 1), (excluded.clone(), 1)];
    let expected = out(&p, Some(450), 3, 1);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &changes).unwrap(),
        &[(initial, -1), (expected.clone(), 1)]
    );
    let wrong_result = out(&w, Some(1800), 3, 1);
    let wrong_delta = other.apply(Epoch(0), RelationId(1), &changes).unwrap();
    assert!(wrong_delta.contains(&(wrong_result, 1)));
    let sources = Sources::from([(RelationId(1), changes)]);
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(
        evaluate(&p, &sources, refs).unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    let after = out(&p, Some(200), 2, 1);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
            .unwrap(),
        &[(expected, -1), (after.clone(), 1)]
    );
    let actual = e.output().iter().find(|(_, w)| *w == 1).unwrap();
    let [Value::Numeric(sum), ..] = actual.0.values() else {
        panic!()
    };
    assert_eq!(sum.scale(), 2);
    assert_eq!(
        e.apply(
            Epoch(2),
            RelationId(1),
            &vec![(a, -1), (b, -1), (excluded, -1)]
        )
        .unwrap(),
        &[(after, -1), (out(&p, None, 0, 0), 1)]
    );
}

#[test]
fn unsupported_multi_aggregate_syntax_stays_fenced() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
    ])
    .unwrap();
    assert!(
        bind(
            "SELECT SUM(x), COUNT(*) FROM t",
            "t",
            RelationId(1),
            schema.clone()
        )
        .is_ok()
    );
    for sql in [
        "SELECT COUNT(DISTINCT x), SUM(y) FROM t",
        "SELECT COUNT(*) FILTER (WHERE x>1), SUM(y) FROM t",
    ] {
        assert!(
            bind(sql, "t", RelationId(1), schema.clone()).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn grouped_duplicate_slots_keep_aliases_and_order() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let p = bind(
        "SELECT COUNT(x) AS a, g, COUNT(x) AS b FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "g", "b"]
    );
    let row = Row::new(&schema, vec![Value::BigInt(4), Value::BigInt(8)]).unwrap();
    let expected = Row::new(
        p.schema(),
        vec![Value::BigInt(2), Value::BigInt(4), Value::BigInt(2)],
    )
    .unwrap();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = CountEngine::new(&p, lim).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 2)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(row.clone(), 2)])]),
            refs
        )
        .unwrap(),
        BTreeMap::from([(expected.clone(), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row, -2)]).unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn former_count_pair_rejection_now_executes() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "amount".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let plan = bind(
        "SELECT COUNT(*), COUNT(amount) FROM orders",
        "orders",
        RelationId(7),
        schema.clone(),
    )
    .unwrap();
    let a = Row::new(&schema, vec![Value::Null]).unwrap();
    let b = Row::new(&schema, vec![Value::BigInt(5)]).unwrap();
    let out = |all, n| Row::new(plan.schema(), vec![Value::BigInt(all), Value::BigInt(n)]).unwrap();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = CountEngine::new(&plan, lim).unwrap();
    assert_eq!(e.output(), &[(out(0, 0), 1)]);
    let changes = vec![(a, 2), (b, 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(7), &changes).unwrap(),
        &[(out(0, 0), -1), (out(3, 1), 1)]
    );
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(
        evaluate(&plan, &Sources::from([(RelationId(7), changes)]), refs).unwrap(),
        BTreeMap::from([(out(3, 1), 1)])
    );
}

#[test]
fn sql_group_key_drop_consolidates_equal_slot_results() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let plan = bind(
        "SELECT COUNT(*) AS a, COUNT(x) AS b FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let row = |g| Row::new(&schema, vec![Value::BigInt(g), Value::BigInt(8)]).unwrap();
    let (a, b) = (row(1), row(2));
    let out = Row::new(plan.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = CountEngine::new(&plan, lim).unwrap();
    let changes = vec![(a.clone(), 1), (b.clone(), 1)];
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &changes).unwrap(),
        &[(out.clone(), 2)]
    );
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(
        evaluate(&plan, &Sources::from([(RelationId(1), changes)]), refs).unwrap(),
        BTreeMap::from([(out.clone(), 2)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]).unwrap(),
        &[(out.clone(), -1)]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(b, -1)]).unwrap(),
        &[(out, -1)]
    );
}

#[test]
fn count_expression_with_sum_executes() {
    let d = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "x".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "y".into(),
            data_type: LogicalType::Decimal(d),
            nullable: true,
        },
    ])
    .unwrap();
    let p = bind(
        "SELECT COUNT(x+1), SUM(y) FROM t",
        "t",
        RelationId(1),
        s.clone(),
    )
    .unwrap();
    let row = Row::new(
        &s,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(d, 250).unwrap()),
        ],
    )
    .unwrap();
    let mut e = CountEngine::new(
        &p,
        Limits {
            input_rows: 8,
            state_rows: 16,
            output_rows: 8,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let zero = Row::new(p.schema(), vec![Value::BigInt(0), Value::Null]).unwrap();
    let one = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::Numeric(ScaledNumeric::new(250.into(), 2).unwrap()),
        ],
    )
    .unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row, 1)]).unwrap(),
        &[(zero, -1), (one, 1)]
    );
}
