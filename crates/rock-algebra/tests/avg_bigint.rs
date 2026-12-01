//! Independent raw expected bags for the bounded BIGINT AVG reference.
use rock_algebra::{EvaluationError, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use std::collections::BTreeMap;
fn schema() -> Schema {
    Schema::new(vec![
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
    .unwrap()
}
fn row(g: Option<i64>, v: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool) -> Plan {
    Plan::avg_bigint(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 2_000_000,
        rows: 10_000,
        bytes: 5_000_000,
    }
}
fn numeric(c: i128, s: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(c), s).unwrap())
}
fn out(p: &Plan, values: Vec<Value>) -> Row {
    Row::new(p.schema(), values).unwrap()
}
#[test]
fn grouped_empty_null_and_weighted_snapshots() {
    let p = plan(true);
    let empty = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(evaluate(&p, &empty, limits()), Ok(BTreeMap::new()));
    let rows = vec![
        (row(Some(1), Some(1)), 1),
        (row(Some(1), Some(2)), 2),
        (row(Some(1), None), 3),
        (row(None, None), 1),
    ];
    let input = Sources::from([(RelationId(1), rows)]);
    let got = evaluate(&p, &input, limits()).unwrap();
    assert_eq!(
        got,
        BTreeMap::from([
            (
                out(
                    &p,
                    vec![Value::BigInt(1), numeric(16_666_666_666_666_667, 16)]
                ),
                1
            ),
            (out(&p, vec![Value::Null, Value::Null]), 1)
        ])
    );
    let result = got
        .keys()
        .find(|r| matches!(r.values(), [Value::BigInt(1), Value::Numeric(_)]))
        .unwrap();
    let [_, Value::Numeric(value)] = result.values() else {
        panic!()
    };
    assert_eq!(value.scale(), 16);
    assert_eq!(value.to_string(), "1.6666666666666667");
    let after = Sources::from([(RelationId(1), vec![(row(Some(1), None), 3)])]);
    assert_eq!(
        evaluate(&p, &after, limits()),
        Ok(BTreeMap::from([(
            out(&p, vec![Value::BigInt(1), Value::Null]),
            1
        )]))
    );
}
#[test]
fn ungrouped_zero_negative_ties_and_large_values() {
    let p = plan(false);
    let empty = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(
        evaluate(&p, &empty, limits()),
        Ok(BTreeMap::from([(out(&p, vec![Value::Null]), 1)]))
    );
    for (values, want, scale) in [
        (vec![0], "0.00000000000000000000", 20),
        (
            vec![999999999999999999, 999999999999999998],
            "999999999999999999",
            0,
        ),
        (
            vec![-999999999999999999, -999999999999999998],
            "-999999999999999999",
            0,
        ),
    ] {
        let src = Sources::from([(
            RelationId(1),
            values
                .into_iter()
                .enumerate()
                .map(|(i, v)| (row(Some(i as i64), Some(v)), 1))
                .collect(),
        )]);
        let got = evaluate(&p, &src, limits()).unwrap();
        let [Value::Numeric(value)] = got.keys().next().unwrap().values() else {
            panic!()
        };
        assert_eq!(value.scale(), scale);
        assert_eq!(value.to_string(), want);
    }
}
#[test]
fn wide_nonnull_count_and_admission_errors() {
    let p = plan(false);
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(Some(1), Some(1)), 1),
            (row(Some(2), Some(0)), i64::MAX),
        ],
    )]);
    let got = evaluate(&p, &src, limits()).unwrap();
    let [Value::Numeric(value)] = got.keys().next().unwrap().values() else {
        panic!()
    };
    assert_eq!(value.scale(), 36);
    assert_eq!(value.to_string(), "0.000000000000000000108420217248550443");
    let mut bound = limits();
    bound.work = 0;
    assert_eq!(evaluate(&p, &src, bound), Err(EvaluationError::WorkLimit));
    assert_eq!(
        Plan::avg_bigint(
            Plan::source(RelationId(1), schema()),
            vec![],
            FieldId(99),
            FieldId(3),
            "a".into()
        ),
        Err(PlanError::UnknownField(FieldId(99)))
    );
    let invalid = Sources::from([(RelationId(1), vec![(row(None, Some(1)), -1)])]);
    assert_eq!(
        evaluate(&p, &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
}
