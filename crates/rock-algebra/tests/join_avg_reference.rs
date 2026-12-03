//! Independent integer expectations for complete-bag joined decimal AVG.
use rock_algebra::{
    Expr, Plan, Projection, ReferenceLimits, Sources, evaluate, evaluate_avg_representations,
};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn field(id: u64, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type,
        nullable: true,
    }
}
fn setup(scale: i16) -> (Plan, Schema, Schema) {
    let left = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let right = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::BigInt),
        field(
            5,
            LogicalType::Decimal(DecimalType::new(38, scale).unwrap()),
        ),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    (
        Plan::avg_decimal(join, vec![FieldId(2)], FieldId(5), FieldId(6), "avg".into()).unwrap(),
        left,
        right,
    )
}
fn left(schema: &Schema, key: i64, group: i64) -> Row {
    Row::new(schema, vec![Value::BigInt(key), Value::BigInt(group)]).unwrap()
}
fn right(schema: &Schema, key: i64, id: i64, value: Option<i128>) -> Row {
    let LogicalType::Decimal(ty) = schema.fields()[2].data_type else {
        panic!()
    };
    Row::new(
        schema,
        vec![
            Value::BigInt(key),
            Value::BigInt(id),
            value.map_or(Value::Null, |v| {
                Value::Decimal(Decimal::new(ty, v).unwrap())
            }),
        ],
    )
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        rows: 10_000,
        bytes: 100_000_000,
        work: 200_000_000,
    }
}
fn result(scale: i16, rows: Vec<(i64, Option<i128>, i64)>) -> Option<(String, i16)> {
    let (p, l, r) = setup(scale);
    let src = Sources::from([
        (RelationId(1), vec![(left(&l, 1, 9), i64::MAX)]),
        (
            RelationId(2),
            rows.into_iter()
                .map(|(id, v, w)| (right(&r, 1, id, v), w))
                .collect(),
        ),
    ]);
    let bag = evaluate(&p, &src, limits()).unwrap();
    if bag.is_empty() {
        return None;
    }
    let [Value::BigInt(9), v] = bag.keys().next().unwrap().values() else {
        panic!()
    };
    Some(match v {
        Value::Null => ("NULL".into(), 0),
        Value::Numeric(n) => (n.to_string(), n.scale()),
        _ => panic!(),
    })
}
#[test]
fn wide_ties_nulls_and_scales_match_raw_integer_values() {
    let m = i64::MAX;
    let d = 10_i128.pow(38) - 1;
    for sign in [1, -1] {
        assert_eq!(
            result(0, (0..10).map(|i| (i, Some(sign * d), m)).collect()),
            Some(((sign * d).to_string(), 0))
        );
        let rows = (0..4)
            .map(|i| (i, Some(if i < 2 { sign } else { 0 }), m))
            .collect();
        let (v, s) = result(1000, rows).unwrap();
        assert_eq!(s, 1000);
        assert_eq!(
            v,
            format!("{}0.{}1", if sign < 0 { "-" } else { "" }, "0".repeat(999))
        );
    }
    assert_eq!(
        result(
            0,
            (0..20)
                .map(|i| (i, Some(if i < 10 { d } else { -d }), m))
                .collect()
        ),
        Some((format!("0.{}", "0".repeat(56)), 56))
    );
    let rows = vec![(0, Some(1), m), (1, Some(0), m), (2, Some(0), m)];
    assert_eq!(result(-1000, rows.clone()), Some(("3".repeat(1000), 0)));
    assert_eq!(
        result(1000, rows),
        Some((format!("0.{}", "0".repeat(1000)), 1000))
    );
    assert_eq!(result(0, vec![(1, None, m)]), Some(("NULL".into(), 0)));
    assert_eq!(result(0, vec![]), None);
}
#[test]
fn projected_equal_values_preserve_distinct_scales() {
    let (p, l, r) = setup(0);
    let p = Plan::project(
        p,
        vec![Projection {
            id: FieldId(7),
            name: "avg".into(),
            expr: Expr::Column(FieldId(6)),
        }],
    )
    .unwrap();
    let src = Sources::from([
        (
            RelationId(1),
            vec![(left(&l, 1, 1), 1), (left(&l, 2, 2), 59_971_451)],
        ),
        (
            RelationId(2),
            vec![
                (right(&r, 1, 0, Some(1)), 9647),
                (right(&r, 1, 1, Some(2)), 2853),
                (right(&r, 2, 0, Some(1)), 9647),
                (right(&r, 2, 1, Some(2)), 2853),
            ],
        ),
    ]);
    let bag = evaluate_avg_representations(&p, &src, limits()).unwrap();
    let actual: Vec<_> = bag
        .keys()
        .map(|r| match r.values() {
            [Value::Numeric(n)] => n.to_string(),
            _ => panic!(),
        })
        .collect();
    assert_eq!(actual, ["1.2282400000000000", "1.22824000000000000000"]);
}

#[test]
fn global_empty_invalid_sources_and_limits_fail_closed() {
    use rock_algebra::{EvaluationError, Node};
    let (grouped, l, r) = setup(0);
    let Node::AvgDecimal { input, field, .. } = grouped.node() else {
        panic!()
    };
    let global =
        Plan::avg_decimal((**input).clone(), vec![], *field, FieldId(6), "avg".into()).unwrap();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let initial = evaluate(&global, &empty, limits()).unwrap();
    assert_eq!(initial.len(), 1);
    assert!(matches!(
        initial.keys().next().unwrap().values(),
        [Value::Null]
    ));
    let bad_left = Sources::from([
        (RelationId(1), vec![(left(&l, 1, 1), -1)]),
        (RelationId(2), vec![]),
    ]);
    let bad_right = Sources::from([
        (RelationId(1), vec![]),
        (RelationId(2), vec![(right(&r, 1, 1, Some(1)), -1)]),
    ]);
    assert_eq!(
        evaluate(&global, &bad_left, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    assert_eq!(
        evaluate(&global, &bad_right, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let mut low = limits();
    low.work = 0;
    assert_eq!(
        evaluate(&global, &empty, low),
        Err(EvaluationError::WorkLimit)
    );
    let mut low = limits();
    low.bytes = 0;
    assert_eq!(
        evaluate(&global, &empty, low),
        Err(EvaluationError::ByteLimit)
    );
}
