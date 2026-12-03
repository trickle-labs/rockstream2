//! SUM and AVG collapsing projections retain their respective result semantics.
use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, Limits, SumEngine};

#[test]
fn sum_and_avg_collisions_remain_independent() {
    let schema = Schema::new(vec![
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
            nullable: false,
        },
    ])
    .unwrap();
    let source = || Plan::source(RelationId(1), schema.clone());
    let sum = Plan::sum_bigint(
        source(),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "s".into(),
    )
    .unwrap();
    let avg = Plan::avg_bigint(
        source(),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(3),
        "a".into(),
    )
    .unwrap();
    let project = |input| {
        Plan::project(
            input,
            vec![Projection {
                id: FieldId(4),
                name: "value".into(),
                expr: Expr::Column(FieldId(3)),
            }],
        )
        .unwrap()
    };
    let (sum, avg) = (project(sum), project(avg));
    let limits = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 5_000_000,
        work: 2_000_000_000,
    };
    let mut sums = SumEngine::new(&sum, limits).unwrap();
    let mut avgs = AvgEngine::new(&avg, limits).unwrap();
    let row = |g, v| Row::new(&schema, vec![Value::BigInt(g), Value::BigInt(v)]).unwrap();
    let input = vec![
        (row(1, 1), 1),
        (row(1, 2), 1),
        (row(2, 1), 1),
        (row(2, 2), 1),
    ];
    let sum_delta = sums.apply(Epoch(0), RelationId(1), &input).unwrap();
    assert_eq!(sum_delta.len(), 1);
    let [Value::Numeric(value)] = sum_delta[0].0.values() else {
        panic!("numeric SUM");
    };
    assert_eq!(value.scale(), 0);
    assert_eq!(value.to_string(), "3");
    assert_eq!(sum_delta[0].1, 2);
    let avg_delta = avgs.apply(Epoch(0), RelationId(1), &input).unwrap();
    assert_eq!(avg_delta.len(), 1);
    let (r, weight) = avg_delta.iter().next().unwrap();
    let [Value::Numeric(value)] = r.values() else {
        panic!("numeric AVG");
    };
    assert_eq!(value.scale(), 16);
    assert_eq!(value.to_string(), "1.5000000000000000");
    assert_eq!(weight, 2);
    let delta = vec![(row(1, 1), -1), (row(1, 2), -1)];
    let sum_delta = sums.apply(Epoch(1), RelationId(1), &delta).unwrap();
    assert_eq!(sum_delta.len(), 1);
    assert_eq!(sum_delta[0].1, -1);
    let avg_delta = avgs.apply(Epoch(1), RelationId(1), &delta).unwrap();
    assert_eq!(avg_delta.len(), 1);
    assert_eq!(avg_delta.iter().next().unwrap().1, -1);
}
