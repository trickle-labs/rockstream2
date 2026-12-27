use rock_algebra::{
    EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate,
    evaluate_avg_representations, evaluate_representations,
};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};

#[test]
fn projected_avg_keeps_equal_values_at_distinct_scales() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "group".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let avg = Plan::avg_bigint(
        source,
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
    let row = |g, v| Row::new(&schema, vec![Value::BigInt(g), Value::BigInt(v)]).unwrap();
    let k = 99_999_999i64;
    let sources = Sources::from([(
        RelationId(1),
        vec![
            (row(1, 1), 9999),
            (row(1, 2), 1),
            (row(2, 1), 9999 * k),
            (row(2, 2), k),
        ],
    )]);
    let limits = ReferenceLimits {
        work: 2_000_000_000,
        rows: 10_000,
        bytes: 10_000_000,
    };
    assert_eq!(
        evaluate(&plan, &sources, limits),
        Err(EvaluationError::RepresentationCollision)
    );
    let result = evaluate_avg_representations(&plan, &sources, limits).unwrap();
    let actual = result
        .iter()
        .map(|(row, weight)| {
            let [Value::Numeric(value)] = row.values() else {
                panic!("numeric result")
            };
            (value.to_string(), *weight)
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        actual,
        std::collections::BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1),
        ])
    );
    let nested = Plan::project(
        plan,
        vec![Projection {
            id: FieldId(5),
            name: "again".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    let nested_result = evaluate_avg_representations(&nested, &sources, limits).unwrap();
    assert_eq!(nested_result, result);
    let expanded = evaluate_representations(&nested, &sources, limits).unwrap();
    let actual_expanded = expanded
        .iter()
        .map(|(row, weight)| {
            let [Value::Numeric(value)] = row.values() else {
                panic!("numeric result")
            };
            ((value.to_string(), value.scale()), *weight)
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        actual_expanded,
        std::collections::BTreeMap::from([
            (("1.0001000000000000".into(), 16), 1),
            (("1.00010000000000000000".into(), 20), 1),
        ])
    );
    let collapsed = Plan::project(nested, vec![]).unwrap();
    let empty = evaluate_avg_representations(&collapsed, &sources, limits).unwrap();
    assert_eq!(empty.len(), 1);
    assert_eq!(*empty.values().next().unwrap(), 2);
}

#[test]
fn generic_source_fails_closed_on_numeric_representation_collision() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let a = Value::Numeric(ScaledNumeric::new(NumericInteger::from(10), 1).unwrap());
    let b = Value::Numeric(ScaledNumeric::new(NumericInteger::from(100), 2).unwrap());
    assert_eq!(a, b);
    let rows = vec![
        (Row::new(&schema, vec![a]).unwrap(), 1),
        (Row::new(&schema, vec![b]).unwrap(), 1),
    ];
    let plan = Plan::source(RelationId(1), schema);
    let limits = ReferenceLimits {
        work: 2_000_000_000,
        rows: 100,
        bytes: 10_000_000,
    };
    let identical = vec![rows[0].clone(), rows[0].clone()];
    let output = evaluate(&plan, &Sources::from([(RelationId(1), identical)]), limits).unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(*output.values().next().unwrap(), 2);
    assert_eq!(
        evaluate(&plan, &Sources::from([(RelationId(1), rows)]), limits),
        Err(EvaluationError::RepresentationCollision)
    );
    assert_eq!(
        evaluate_avg_representations(&plan, &Sources::new(), limits),
        Err(EvaluationError::UnsupportedRepresentationPlan)
    );
}

#[test]
fn scalar_avg_materializes_one_result_after_group_and_snapshot() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let plan = Plan::avg_bigint(
        Plan::source(RelationId(1), schema),
        vec![],
        FieldId(1),
        FieldId(2),
        "avg".into(),
    )
    .unwrap();
    let sources = Sources::from([(RelationId(1), vec![])]);
    let run = |rows| {
        evaluate_avg_representations(
            &plan,
            &sources,
            ReferenceLimits {
                rows,
                work: 2_000_000_000,
                bytes: 10_000_000,
            },
        )
    };
    let result = run(3).unwrap();
    assert_eq!(result.len(), 1);
    let (row, count) = result.first_key_value().unwrap();
    assert_eq!(row.values(), &[Value::Null]);
    assert_eq!(*count, 1);
    assert_eq!(run(2), Err(EvaluationError::RowLimit));
}
