use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::collections::BTreeMap;

fn limits() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn schema(id: u64, nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(id + 1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, k: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(k), v.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}

#[test]
fn collapsed_null_support_remains_wide_until_count() {
    let s = schema(1, true);
    let source = Plan::source(RelationId(1), s.clone());
    let projected = Plan::project(
        source,
        vec![Projection {
            id: FieldId(3),
            name: "v".into(),
            expr: Expr::Column(FieldId(2)),
        }],
    )
    .unwrap();
    let union = Plan::union_all(projected.clone(), projected).unwrap();
    let count = Plan::count(
        union.clone(),
        vec![],
        Some(Expr::Column(FieldId(3))),
        FieldId(4),
        "n".into(),
    )
    .unwrap();
    let all = Plan::count(union.clone(), vec![], None, FieldId(4), "n".into()).unwrap();
    let sources = Sources::from([(
        RelationId(1),
        (1..=3).map(|k| (row(&s, k, None), i64::MAX)).collect(),
    )]);
    let zero = Row::new(count.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(
        evaluate(&count, &sources, limits()),
        Ok(BTreeMap::from([(zero, 1)]))
    );
    assert_eq!(
        evaluate(&all, &sources, limits()),
        Err(EvaluationError::Overflow)
    );
    assert_eq!(
        evaluate(&union, &sources, limits()),
        Err(EvaluationError::Overflow)
    );
}

#[test]
fn distinct_sources_use_union_schema_and_validate_before_roles() {
    let left = schema(1, false);
    let right = schema(3, true);
    let l = Plan::source(RelationId(1), left.clone());
    let r = Plan::source(RelationId(2), right.clone());
    let union = Plan::union_all(l, r).unwrap();
    let count = Plan::count(
        union,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    let sources = Sources::from([
        (RelationId(1), vec![(row(&left, 1, Some(3)), 2)]),
        (RelationId(2), vec![(row(&right, 1, None), 1)]),
    ]);
    let expected = Row::new(count.schema(), vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    assert_eq!(
        evaluate(&count, &sources, limits()),
        Ok(BTreeMap::from([(expected, 1)]))
    );
    let mut invalid = sources;
    invalid.get_mut(&RelationId(2)).unwrap()[0].1 = -1;
    assert_eq!(
        evaluate(&count, &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    assert!(matches!(
        evaluate(
            &count,
            &invalid,
            ReferenceLimits {
                work: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::WorkLimit)
    ));
    assert!(matches!(
        evaluate(&count, &Sources::new(), limits()),
        Err(EvaluationError::MissingSource(_))
    ));
}

#[test]
fn role_filter_masks_only_later_projection_errors() {
    let s = schema(1, true);
    let source = Plan::source(RelationId(1), s.clone());
    let predicate = Expr::Greater(
        Box::new(Expr::Column(FieldId(1))),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let project = |input| {
        Plan::project(
            input,
            vec![Projection {
                id: FieldId(3),
                name: "v".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(2))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            }],
        )
        .unwrap()
    };
    let excluded = Plan::filter(source.clone(), predicate).unwrap();
    let masked = project(excluded);
    let bare = project(source);
    let union = Plan::union_all(masked.clone(), masked).unwrap();
    let count = Plan::count(
        union,
        vec![],
        Some(Expr::Column(FieldId(3))),
        FieldId(4),
        "n".into(),
    )
    .unwrap();
    let empty = Row::new(count.schema(), vec![Value::BigInt(0)]).unwrap();
    let inputs = Sources::from([(RelationId(1), vec![(row(&s, -1, Some(i64::MAX)), 1)])]);
    assert_eq!(
        evaluate(&count, &inputs, limits()),
        Ok(BTreeMap::from([(empty, 1)]))
    );
    let union = Plan::union_all(bare.clone(), bare).unwrap();
    let count = Plan::count(
        union,
        vec![],
        Some(Expr::Column(FieldId(3))),
        FieldId(4),
        "n".into(),
    )
    .unwrap();
    assert_eq!(
        evaluate(&count, &inputs, limits()),
        Err(EvaluationError::Overflow)
    );
    assert!(matches!(
        evaluate(
            &count,
            &inputs,
            ReferenceLimits {
                bytes: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::ByteLimit)
    ));
    assert!(matches!(
        evaluate(
            &count,
            &inputs,
            ReferenceLimits {
                rows: 0,
                ..limits()
            }
        ),
        Err(EvaluationError::RowLimit)
    ));
}

#[test]
fn invalid_other_source_precedes_role_overflow() {
    let left = schema(1, true);
    let right = schema(3, true);
    let l = Plan::source(RelationId(1), left.clone());
    let r = Plan::source(RelationId(2), right.clone());
    let project = |source, id| {
        Plan::project(
            source,
            vec![Projection {
                id: FieldId(9),
                name: "v".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(id))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            }],
        )
        .unwrap()
    };
    let union = Plan::union_all(project(l, 2), project(r, 4)).unwrap();
    let count = Plan::count(union, vec![], None, FieldId(10), "n".into()).unwrap();
    let sources = Sources::from([
        (RelationId(1), vec![(row(&left, 1, Some(i64::MAX)), 1)]),
        (RelationId(2), vec![(row(&right, 1, Some(1)), -1)]),
    ]);
    assert_eq!(
        evaluate(&count, &sources, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
}

#[test]
fn seven_source_occurrences_keep_null_count_zero() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let projection = |id, name: &str, col| Projection {
        id: FieldId(id),
        name: name.into(),
        expr: Expr::Column(FieldId(col)),
    };
    let mut joined = source.clone();
    for _ in 0..6 {
        let right = Plan::project(
            source.clone(),
            vec![projection(3, "rk", 1), projection(4, "rv", 2)],
        )
        .unwrap();
        let pair = Plan::inner_join(joined, right, vec![(FieldId(1), FieldId(3))]).unwrap();
        joined = Plan::project(pair, vec![projection(1, "k", 1), projection(2, "v", 2)]).unwrap();
    }
    let count_all = Plan::count(joined.clone(), vec![], None, FieldId(5), "n".into()).unwrap();
    let count = Plan::count(
        joined,
        vec![],
        Some(Expr::Column(FieldId(2))),
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    let source_row = Row::new(&schema, vec![Value::BigInt(1), Value::Null]).unwrap();
    let result = Row::new(count.schema(), vec![Value::BigInt(0)]).unwrap();
    let sources = Sources::from([(RelationId(1), vec![(source_row, i64::MAX)])]);
    let limits = ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    assert_eq!(
        evaluate(&count, &sources, limits),
        Ok(BTreeMap::from([(result, 1)]))
    );
    assert_eq!(
        evaluate(&count_all, &sources, limits),
        Err(EvaluationError::Overflow)
    );
}
