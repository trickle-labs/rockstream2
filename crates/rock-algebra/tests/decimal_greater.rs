//! Same-descriptor decimal order and fail-closed mixed descriptors.
use rock_algebra::{Expr, Plan, PlanError, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
#[test]
fn same_descriptor_compares_raw_extrema_and_null_at_all_scale_ends() {
    for scale in [-1000, 0, 1000] {
        let ty = DecimalType::new(38, scale).unwrap();
        let schema = Schema::new(vec![
            field(1, LogicalType::Decimal(ty)),
            field(2, LogicalType::Decimal(ty)),
        ])
        .unwrap();
        let p = Plan::project(
            Plan::source(RelationId(1), schema.clone()),
            vec![Projection {
                id: FieldId(3),
                name: "gt".into(),
                expr: Expr::Greater(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Column(FieldId(2))),
                ),
            }],
        )
        .unwrap();
        let m = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
        let d = |n| Value::Decimal(Decimal::new(ty, n).unwrap());
        let rows = vec![
            (Row::new(&schema, vec![d(m), d(-m)]).unwrap(), 1),
            (Row::new(&schema, vec![d(-m), d(m)]).unwrap(), 1),
            (Row::new(&schema, vec![d(0), d(0)]).unwrap(), 1),
            (Row::new(&schema, vec![Value::Null, d(0)]).unwrap(), 1),
        ];
        let bag = evaluate(
            &p,
            &Sources::from([(RelationId(1), rows)]),
            ReferenceLimits {
                rows: 100,
                bytes: 1_000_000,
                work: 10_000_000,
            },
        )
        .unwrap();
        assert_eq!(
            bag,
            BTreeMap::from([
                (Row::new(p.schema(), vec![Value::Boolean(true)]).unwrap(), 1),
                (
                    Row::new(p.schema(), vec![Value::Boolean(false)]).unwrap(),
                    2
                ),
                (Row::new(p.schema(), vec![Value::Null]).unwrap(), 1)
            ])
        );
    }
}
#[test]
fn donor_decimal_key_order_transfers_to_typed_greater() {
    // Pinned v1 canonical_type_tests::test_decimal_key_ordering, p38/s10.
    let ty = DecimalType::new(38, 10).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::Decimal(ty)),
        field(2, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let plan = Plan::project(
        Plan::source(RelationId(1), schema.clone()),
        vec![Projection {
            id: FieldId(3),
            name: "gt".into(),
            expr: Expr::Greater(
                Box::new(Expr::Column(FieldId(1))),
                Box::new(Expr::Column(FieldId(2))),
            ),
        }],
    )
    .unwrap();
    let values = [
        -1_000_000_000_000_000_000i128,
        -100,
        0,
        100,
        1_000_000_000_000_000_000,
    ];
    let expected = [
        [false, false, false, false, false],
        [true, false, false, false, false],
        [true, true, false, false, false],
        [true, true, true, false, false],
        [true, true, true, true, false],
    ];
    for (i, left) in values.into_iter().enumerate() {
        for (j, right) in values.into_iter().enumerate() {
            let row = Row::new(
                &schema,
                vec![
                    Value::Decimal(Decimal::new(ty, left).unwrap()),
                    Value::Decimal(Decimal::new(ty, right).unwrap()),
                ],
            )
            .unwrap();
            let result = evaluate(
                &plan,
                &Sources::from([(RelationId(1), vec![(row, 1)])]),
                ReferenceLimits {
                    rows: 100,
                    bytes: 1_000_000,
                    work: 10_000_000,
                },
            )
            .unwrap();
            assert_eq!(
                result,
                BTreeMap::from([(
                    Row::new(plan.schema(), vec![Value::Boolean(expected[i][j])]).unwrap(),
                    1
                )]),
                "left={left}, right={right}"
            );
        }
    }
}
#[test]
fn mixed_descriptors_and_numeric_coercions_remain_rejected() {
    let a = DecimalType::new(8, 2).unwrap();
    let b = DecimalType::new(8, 1).unwrap();
    for right in [
        LogicalType::Decimal(b),
        LogicalType::BigInt,
        LogicalType::Numeric,
    ] {
        let schema = Schema::new(vec![field(1, LogicalType::Decimal(a)), field(2, right)]).unwrap();
        let expr = Expr::Greater(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(Expr::Column(FieldId(2))),
        );
        assert_eq!(
            Plan::filter(Plan::source(RelationId(1), schema), expr),
            Err(PlanError::WrongExpressionType)
        );
    }
}

#[test]
fn same_descriptor_typed_literals_are_admitted_in_either_order() {
    let ty = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![field(1, LogicalType::Decimal(ty))]).unwrap();
    let lit = Expr::Literal {
        value: Value::Decimal(Decimal::new(ty, 120).unwrap()),
        data_type: LogicalType::Decimal(ty),
    };
    let col = Expr::Column(FieldId(1));
    let source = Plan::source(RelationId(1), schema.clone());
    for (left, right, expected) in [(col.clone(), lit.clone(), true), (lit, col, false)] {
        let plan = Plan::project(
            source.clone(),
            vec![Projection {
                id: FieldId(2),
                name: "gt".into(),
                expr: Expr::Greater(Box::new(left), Box::new(right)),
            }],
        )
        .unwrap();
        let input = Row::new(
            &schema,
            vec![Value::Decimal(Decimal::new(ty, 123).unwrap())],
        )
        .unwrap();
        let bag = evaluate(
            &plan,
            &Sources::from([(RelationId(1), vec![(input, 1)])]),
            ReferenceLimits {
                rows: 10,
                bytes: 100_000,
                work: 1_000_000,
            },
        )
        .unwrap();
        assert_eq!(bag.len(), 1);
        let (r, w) = bag.first_key_value().unwrap();
        assert_eq!(*w, 1);
        assert_eq!(r.values(), &[Value::Boolean(expected)]);
    }
}
