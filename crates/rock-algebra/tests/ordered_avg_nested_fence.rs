use rock_algebra::{
    AggregateSlot, EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate,
    evaluate_avg_representations,
};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
#[test]
fn joined_ordered_avg_cannot_lose_scale_at_outer_projection() {
    let d = DecimalType::new(8, 0).unwrap();
    let source = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let right = Schema::new(vec![field(6, LogicalType::BigInt)]).unwrap();
    let avg = Plan::ordered_aggregates(
        Plan::source(RelationId(1), source.clone()),
        vec![FieldId(1)],
        vec![
            AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(4),
                name: "count".into(),
            },
            AggregateSlot::AvgDecimal {
                field: FieldId(3),
                id: FieldId(5),
                name: "avg".into(),
            },
        ],
    )
    .unwrap();
    let row = |g, v| {
        Row::new(
            &source,
            vec![
                Value::BigInt(g),
                Value::Null,
                Value::Decimal(Decimal::new(d, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let k = 99_999_999i64;
    let rows = vec![
        (row(1, 1), 9999),
        (row(1, 2), 1),
        (row(2, 1), 9999 * k),
        (row(2, 2), k),
    ];
    let rr = |g| Row::new(&right, vec![Value::BigInt(g)]).unwrap();
    let sources = Sources::from([
        (RelationId(1), rows),
        (RelationId(2), vec![(rr(1), 1), (rr(2), 1)]),
    ]);
    let limits = ReferenceLimits {
        rows: 100,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let independent = evaluate_avg_representations(&avg, &sources, limits).unwrap();
    let mut scales = independent
        .keys()
        .map(|row| match row.values() {
            [_, _, Value::Numeric(v)] => v.scale(),
            _ => panic!(),
        })
        .collect::<Vec<_>>();
    scales.sort();
    assert_eq!(scales, vec![16, 20]);
    let join = Plan::inner_join(
        avg,
        Plan::source(RelationId(2), right),
        vec![(FieldId(1), FieldId(6))],
    )
    .unwrap();
    assert_eq!(
        evaluate(&join, &sources, limits),
        Err(EvaluationError::UnsupportedPlan)
    );
    let projected = Plan::project(
        join,
        vec![Projection {
            id: FieldId(7),
            name: "avg".into(),
            expr: Expr::Column(FieldId(5)),
        }],
    )
    .unwrap();
    assert_eq!(
        evaluate(&projected, &sources, limits),
        Err(EvaluationError::UnsupportedPlan)
    );
}

#[test]
fn far_end_ordered_avg_is_fenced_through_join() {
    let d = DecimalType::new(8, 0).unwrap();
    let source = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let right = Schema::new(vec![field(3, LogicalType::BigInt)]).unwrap();
    let slots = (0..64)
        .map(|i| {
            if i == 63 {
                AggregateSlot::AvgDecimal {
                    field: FieldId(2),
                    id: FieldId(10 + i),
                    name: format!("a{i}"),
                }
            } else {
                AggregateSlot::Count {
                    field: FieldId(1),
                    id: FieldId(10 + i),
                    name: format!("c{i}"),
                }
            }
        })
        .collect();
    let avg =
        Plan::ordered_aggregates(Plan::source(RelationId(1), source), vec![FieldId(1)], slots)
            .unwrap();
    let join = Plan::inner_join(
        avg,
        Plan::source(RelationId(2), right),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let projected = Plan::project(
        join,
        vec![Projection {
            id: FieldId(100),
            name: "avg".into(),
            expr: Expr::Column(FieldId(73)),
        }],
    )
    .unwrap();
    let sources = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(
        evaluate(
            &projected,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        ),
        Err(EvaluationError::UnsupportedPlan)
    );
}
