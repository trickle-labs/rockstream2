//! SQL and typed BIGINT AVG expressions retain raw identities and representations.
use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgChanges, AvgEngine, AvgRow, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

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
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 2_000_000_000,
    }
}
fn expr() -> Expr {
    Expr::Add(
        Box::new(Expr::Column(FieldId(2))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    )
}
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, n) in d.iter() {
        *b.entry(r.to_owned()).or_default() += n;
    }
    b.retain(|_, n| *n != 0);
}
fn render(b: &BTreeMap<AvgRow, i64>) -> BTreeMap<(String, i16), i64> {
    b.iter()
        .map(|(r, n)| {
            let [Value::Numeric(v)] = r.values() else {
                panic!("numeric AVG")
            };
            ((v.to_string(), v.scale()), *n)
        })
        .collect()
}
fn reference(plan: &Plan, rows: Vec<(Row, i64)>) -> BTreeMap<(String, i16), i64> {
    evaluate_avg_representations(
        plan,
        &Sources::from([(RelationId(1), rows)]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 100_000_000,
        },
    )
    .unwrap()
    .iter()
    .map(|(r, n)| {
        let [Value::Numeric(v)] = r.values() else {
            panic!("numeric AVG")
        };
        ((v.to_string(), v.scale()), *n)
    })
    .collect()
}

#[test]
fn projected_equal_values_retain_distinct_scales_across_raw_and_reference() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let k = 99_999_999i64;
    let rows = vec![
        (row(1, Some(0), 1, true), 9999),
        (row(1, Some(1), 2, true), 1),
        (row(2, Some(0), 1, true), 9999 * k),
        (row(2, Some(1), 2, true), k),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &rows).unwrap());
    let expected = BTreeMap::from([
        (("1.00010000000000000000".into(), 20), 1),
        (("1.0001000000000000".into(), 16), 1),
    ]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows.clone()), expected);
    let rejected = vec![(row(90, Some(0), 0, true), -1)];
    let before = e
        .output()
        .iter()
        .map(|(r, n)| (r.to_owned(), n))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &rejected).err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, n)| (r.to_owned(), n))
            .collect::<Vec<_>>(),
        before
    );
    let retract = rows.iter().map(|(r, n)| (r.clone(), -*n)).collect();
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &retract).unwrap(),
    );
    assert!(bag.is_empty());
}

#[test]
fn wide_equal_expression_support_does_not_narrow() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(matches!(bag.keys().next().unwrap().values(), [Value::Null]));
    let a = row(1, Some(-1), 1, true);
    let b = row(1, Some(-1), 2, true);
    let rows = vec![(a.clone(), i64::MAX), (b.clone(), i64::MAX)];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &rows).unwrap());
    let expected = BTreeMap::from([(("0.000000000000000000000000000000000000".into(), 36), 1)]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows), expected);
    add(
        &mut bag,
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a, -i64::MAX), (b, -i64::MAX)],
        )
        .unwrap(),
    );
    assert!(matches!(bag.keys().next().unwrap().values(), [Value::Null]));
}

#[test]
fn typed_filter_masks_expression_and_source_errors_precede_it() {
    let filtered = Plan::filter(
        Plan::source(RelationId(1), schema()),
        Expr::Column(FieldId(4)),
    )
    .unwrap();
    let p = Plan::avg_bigint_expr(filtered, vec![], expr(), FieldId(10), "avg".into()).unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let hidden = row(1, Some(i64::MAX), 1, false);
    e.apply(Epoch(0), RelationId(1), &vec![(hidden.clone(), 1)])
        .unwrap();
    let before = e
        .output()
        .iter()
        .map(|(r, n)| (r.to_owned(), n))
        .collect::<Vec<_>>();
    let bad = row(1, Some(i64::MAX), 1, true);
    let absent = row(9, Some(0), 0, true);
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(bad.clone(), 1), (absent, -1)]
        )
        .err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(bad, 1)]).err(),
        Some(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, n)| (r.to_owned(), n))
            .collect::<Vec<_>>(),
        before
    );
    assert!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(hidden, -1), (row(1, Some(-2), 1, true), 1)]
        )
        .is_ok()
    );
    assert!(
        bind(
            "SELECT AVG(v + 1) FROM items WHERE enabled",
            "items",
            RelationId(1),
            schema()
        )
        .is_err()
    );
}

#[test]
fn signed_values_nulls_and_malformed_zero_weight() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(matches!(bag.keys().next().unwrap().values(), [Value::Null]));
    let rows = vec![
        (row(1, Some(-3), 1, true), 1),
        (row(1, Some(-4), 2, true), 1),
        (row(2, None, 3, true), 1),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &rows).unwrap());
    let expected = BTreeMap::from([(("-2.5000000000000000".into(), 16), 1)]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows), expected);
    let wrong = Schema::new(vec![Field {
        id: FieldId(1),
        name: "wrong".into(),
        data_type: LogicalType::Boolean,
        nullable: false,
    }])
    .unwrap();
    let malformed = Row::new(&wrong, vec![Value::Boolean(true)]).unwrap();
    let before = e
        .output()
        .iter()
        .map(|(r, n)| (r.to_owned(), n))
        .collect::<Vec<_>>();
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(malformed, 0)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, n)| (r.to_owned(), n))
            .collect::<Vec<_>>(),
        before
    );
    assert!(e.apply(Epoch(1), RelationId(1), &vec![]).is_ok());
}

#[test]
fn work_and_byte_rejections_leave_epoch_retryable() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let a = row(1, Some(2), 1, true);
    for is_bytes in [true, false] {
        let mut found = false;
        for n in (1024..2_000_000).step_by(1024) {
            let mut bound = limits();
            if is_bytes {
                bound.bytes = n;
            } else {
                bound.work = n;
            }
            let Ok(mut e) = AvgEngine::new(&p, bound) else {
                continue;
            };
            let before = e
                .output()
                .iter()
                .map(|(r, n)| (r.to_owned(), n))
                .collect::<Vec<_>>();
            let expected = if is_bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            if e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .err()
                == Some(expected)
            {
                assert_eq!(e.epoch(), Epoch(0));
                assert_eq!(
                    e.output()
                        .iter()
                        .map(|(r, n)| (r.to_owned(), n))
                        .collect::<Vec<_>>(),
                    before
                );
                if e.apply(Epoch(0), RelationId(1), &vec![]).is_ok() {
                    found = true;
                    break;
                }
            }
        }
        assert!(found, "no retryable resource boundary bytes={is_bytes}");
    }
}

#[test]
fn computed_avg_join_and_non_bigint_arguments_remain_unsupported() {
    let src = Plan::source(RelationId(1), schema());
    assert!(matches!(
        Plan::avg_bigint_expr(
            src.clone(),
            vec![],
            Expr::Column(FieldId(4)),
            FieldId(10),
            "avg".into()
        ),
        Err(rock_algebra::PlanError::WrongExpressionType)
    ));
    let right_schema = Schema::new(vec![Field {
        id: FieldId(20),
        name: "k".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let joined = Plan::inner_join(
        src,
        Plan::source(RelationId(2), right_schema),
        vec![(FieldId(1), FieldId(20))],
    )
    .unwrap();
    assert!(matches!(
        Plan::avg_bigint_expr(joined, vec![], expr(), FieldId(30), "avg".into()),
        Err(rock_algebra::PlanError::WrongExpressionType)
    ));
}
