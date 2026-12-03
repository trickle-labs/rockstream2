use rock_algebra::{Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use std::collections::BTreeMap;
fn schema(ty: DecimalType) -> Schema {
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
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 1_000_000,
        rows: 10_000,
        bytes: 10_000_000,
    }
}
fn plan(ty: DecimalType, grouped: bool) -> Plan {
    Plan::sum_decimal(
        Plan::source(RelationId(1), schema(ty)),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "sum".into(),
    )
    .unwrap()
}
fn row(ty: DecimalType, g: Option<i64>, v: Option<i128>) -> Row {
    Row::new(
        &schema(ty),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, |v| {
                Value::Decimal(Decimal::new(ty, v).unwrap())
            }),
        ],
    )
    .unwrap()
}
fn n(v: i128, scale: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), scale).unwrap())
}
fn out(p: &Plan, v: Vec<Value>) -> Row {
    Row::new(p.schema(), v).unwrap()
}
#[test]
fn grouped_null_and_retraction_snapshots() {
    let ty = DecimalType::new(8, 2).unwrap();
    let p = plan(ty, true);
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(ty, Some(1), Some(123)), 2),
            (row(ty, Some(1), None), 1),
            (row(ty, None, None), 3),
        ],
    )]);
    assert_eq!(
        evaluate(&p, &src, limits()),
        Ok(BTreeMap::from([
            (out(&p, vec![Value::BigInt(1), n(246, 2)]), 1),
            (out(&p, vec![Value::Null, Value::Null]), 1)
        ]))
    );
    let after = Sources::from([(RelationId(1), vec![(row(ty, Some(1), None), 1)])]);
    assert_eq!(
        evaluate(&p, &after, limits()),
        Ok(BTreeMap::from([(
            out(&p, vec![Value::BigInt(1), Value::Null]),
            1
        )]))
    );
}
#[test]
fn extreme_scales_display_and_empty() {
    for scale in [-1000, 1000] {
        let ty = DecimalType::new(1, scale).unwrap();
        let p = plan(ty, false);
        let empty = Sources::from([(RelationId(1), vec![])]);
        assert_eq!(
            evaluate(&p, &empty, limits()),
            Ok(BTreeMap::from([(out(&p, vec![Value::Null]), 1)]))
        );
        let src = Sources::from([(RelationId(1), vec![(row(ty, None, Some(1)), 2)])]);
        assert_eq!(
            evaluate(&p, &src, limits()),
            Ok(BTreeMap::from([(out(&p, vec![n(2, scale)]), 1)]))
        );
    }
}
#[test]
fn rejects_wrong_type_and_nondirect_input() {
    let ty = DecimalType::new(2, 0).unwrap();
    let src = Plan::source(RelationId(1), schema(ty));
    assert_eq!(
        Plan::sum_decimal(src.clone(), vec![], FieldId(1), FieldId(3), "s".into()),
        Err(PlanError::WrongExpressionType)
    );
    let predicate = || rock_algebra::Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let nested = Plan::filter(Plan::filter(src, predicate()).unwrap(), predicate()).unwrap();
    assert_eq!(
        Plan::sum_decimal(nested, vec![], FieldId(2), FieldId(3), "s".into()),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn full_precision_weighted_sum_and_display_scale() {
    let ty = DecimalType::new(38, 2).unwrap();
    let p = plan(ty, false);
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let src = Sources::from([(
        RelationId(1),
        vec![
            (row(ty, Some(1), Some(max)), i64::MAX),
            (row(ty, Some(2), Some(max)), i64::MAX),
        ],
    )]);
    let result = evaluate(&p, &src, limits()).unwrap();
    let entries = result.iter().collect::<Vec<_>>();
    let [(row, weight)] = entries.as_slice() else {
        panic!()
    };
    assert_eq!(**weight, 1);
    let [Value::Numeric(value)] = row.values() else {
        panic!()
    };
    assert_eq!(
        value.try_coefficient().unwrap(),
        "1844674407370955161399999999999999999981553255926290448386"
            .parse()
            .unwrap()
    );
    assert_eq!(value.scale(), 2);
    assert_eq!(
        value.to_string(),
        "18446744073709551613999999999999999999815532559262904483.86"
    );
}

#[test]
fn numeric_comparison_work_is_admitted_before_reference_map_access() {
    use rock_algebra::EvaluationError;
    let s = Schema::new(vec![Field {
        id: FieldId(9),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let p = Plan::source(RelationId(3), s.clone());
    let item = Row::new(&s, vec![n(1, 1)]).unwrap();
    let source = Sources::from([(RelationId(3), vec![(item, 1)])]);
    let mut bound = limits();
    bound.work = 10_000;
    assert_eq!(
        evaluate(&p, &source, bound),
        Err(EvaluationError::WorkLimit)
    );
    assert!(evaluate(&p, &source, limits()).is_ok());
}
