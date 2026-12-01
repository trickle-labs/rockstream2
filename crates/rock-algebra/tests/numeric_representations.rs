use rock_algebra::{
    EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate,
    evaluate_representations,
};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use std::collections::BTreeMap;

fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 100_000_000,
        rows: 1000,
        bytes: 10_000_000,
    }
}
fn numeric(c: i64, scale: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(c), scale).unwrap())
}
fn as_bag(rows: &BTreeMap<rock_algebra::RepresentationRow, i64>) -> BTreeMap<String, i64> {
    rows.iter()
        .map(|(row, weight)| {
            let [Value::Numeric(n)] = row.values() else {
                panic!("expected numeric")
            };
            (n.to_string(), *weight)
        })
        .collect()
}

#[test]
fn source_filter_and_projection_preserve_equal_numeric_representations() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "keep".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap();
    let mut limbs = vec![0; 10];
    limbs[9] = 1;
    let wide = Value::Numeric(ScaledNumeric::try_from_limbs(&limbs, false, 81).unwrap());
    let mk = |n, keep| Row::new(&schema, vec![n, keep]).unwrap();
    let a = mk(numeric(10, 1), Value::Boolean(true));
    let b = mk(numeric(100, 2), Value::Boolean(true));
    let c = mk(wide, Value::Boolean(true));
    assert_eq!(a, b);
    assert_eq!(b, c);
    let rows = vec![
        (a.clone(), 1),
        (a, 2),
        (b, 3),
        (c, 4),
        (mk(numeric(2, 0), Value::Boolean(false)), 7),
        (mk(Value::Null, Value::Null), 9),
    ];
    let sources = Sources::from([(RelationId(1), rows)]);
    let source = Plan::source(RelationId(1), schema);
    let source_result = evaluate_representations(&source, &sources, limits()).unwrap();
    assert_eq!(source_result.len(), 5);
    assert_eq!(
        evaluate(&source, &sources, limits()),
        Err(EvaluationError::RepresentationCollision)
    );
    let filtered = Plan::filter(source, Expr::Column(FieldId(2))).unwrap();
    let plan = Plan::project(
        filtered,
        vec![Projection {
            id: FieldId(3),
            name: "n".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let actual = evaluate_representations(&plan, &sources, limits()).unwrap();
    assert_eq!(
        as_bag(&actual),
        BTreeMap::from([
            ("1.0".to_string(), 3),
            ("1.00".to_string(), 3),
            (format!("1.{}", "0".repeat(81)), 4),
        ])
    );
    let no_columns = Plan::project(plan, vec![]).unwrap();
    let collapsed = evaluate_representations(&no_columns, &sources, limits()).unwrap();
    assert_eq!(collapsed.len(), 1);
    assert_eq!(*collapsed.values().next().unwrap(), 10);
}

#[test]
fn source_validation_limits_and_unsupported_shapes_fail_closed() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let good = Row::new(&schema, vec![numeric(10, 1)]).unwrap();
    let rows = Sources::from([(RelationId(1), vec![(good.clone(), 1)])]);
    let mut short = limits();
    short.work = 1;
    assert_eq!(
        evaluate_representations(&source, &rows, short),
        Err(EvaluationError::WorkLimit)
    );
    short = limits();
    short.bytes = 1;
    assert_eq!(
        evaluate_representations(&source, &rows, short),
        Err(EvaluationError::ByteLimit)
    );
    assert_eq!(
        evaluate_representations(&source, &Sources::new(), limits()),
        Err(EvaluationError::MissingSource(RelationId(1)))
    );
    let bad_schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let invalid = Row::new(&bad_schema, vec![Value::BigInt(1)]).unwrap();
    assert!(matches!(
        evaluate_representations(
            &source,
            &Sources::from([(RelationId(1), vec![(invalid, 0)])]),
            limits()
        ),
        Err(EvaluationError::InvalidRow(_))
    ));
    assert_eq!(
        evaluate_representations(
            &source,
            &Sources::from([(RelationId(1), vec![(good.clone(), -1)])]),
            limits()
        ),
        Err(EvaluationError::InvalidMultiplicity)
    );
    assert_eq!(
        evaluate_representations(
            &source,
            &Sources::from([(RelationId(1), vec![(good.clone(), i64::MAX), (good, 1)])]),
            limits()
        ),
        Err(EvaluationError::Overflow)
    );
    let unsupported = Plan::project(
        source,
        vec![Projection {
            id: FieldId(2),
            name: "literal".into(),
            expr: Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            },
        }],
    )
    .unwrap();
    assert_eq!(
        evaluate_representations(&unsupported, &rows, limits()),
        Err(EvaluationError::UnsupportedRepresentationPlan)
    );
}
