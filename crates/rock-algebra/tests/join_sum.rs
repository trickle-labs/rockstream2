use rock_algebra::{EvaluationError, Expr, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use std::collections::BTreeMap;

fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 1_000_000,
        rows: 10_000,
        bytes: 10_000_000,
    }
}

#[test]
fn joined_sum_complete_bags_cover_nulls_duplicates_and_retractions() {
    for ty in [
        LogicalType::BigInt,
        LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
    ] {
        let left = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "key".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "group".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
        ])
        .unwrap();
        let right = Schema::new(vec![
            Field {
                id: FieldId(3),
                name: "key".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(4),
                name: "value".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap();
        let join = Plan::inner_join(
            Plan::source(RelationId(1), left.clone()),
            Plan::source(RelationId(2), right.clone()),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap();
        let make = |grouped| {
            match ty {
                LogicalType::BigInt => {
                    Plan::sum_bigint(join.clone(), grouped, FieldId(4), FieldId(5), "sum".into())
                }
                LogicalType::Decimal(_) => {
                    Plan::sum_decimal(join.clone(), grouped, FieldId(4), FieldId(5), "sum".into())
                }
                _ => unreachable!(),
            }
            .unwrap()
        };
        let grouped = make(vec![FieldId(2)]);
        let all = make(vec![]);
        let l = |key, group| Row::new(&left, vec![key, group]).unwrap();
        let r = |key, value| Row::new(&right, vec![key, value]).unwrap();
        let value = match ty {
            LogicalType::BigInt => Value::BigInt(123),
            LogicalType::Decimal(d) => Value::Decimal(Decimal::new(d, 123).unwrap()),
            _ => unreachable!(),
        };
        let n = |v| {
            Value::Numeric(
                ScaledNumeric::new(
                    NumericInteger::from(v),
                    if ty == LogicalType::BigInt { 0 } else { 2 },
                )
                .unwrap(),
            )
        };
        let left_rows = vec![
            (l(Value::BigInt(1), Value::BigInt(7)), 2),
            (l(Value::BigInt(2), Value::Null), 1),
            (l(Value::Null, Value::BigInt(9)), 1),
        ];
        let right_rows = vec![
            (r(Value::BigInt(1), value.clone()), 3),
            (r(Value::BigInt(2), Value::Null), 1),
            (r(Value::Null, value.clone()), 1),
        ];
        let sources = Sources::from([
            (RelationId(1), left_rows.clone()),
            (RelationId(2), right_rows),
        ]);
        let out = |plan: &Plan, values| Row::new(plan.schema(), values).unwrap();
        assert_eq!(
            evaluate(&grouped, &sources, limits()),
            Ok(BTreeMap::from([
                (out(&grouped, vec![Value::BigInt(7), n(738)]), 1),
                (out(&grouped, vec![Value::Null, Value::Null]), 1),
            ]))
        );
        assert_eq!(
            evaluate(&all, &sources, limits()),
            Ok(BTreeMap::from([(out(&all, vec![n(738)]), 1)]))
        );
        let mut limited = limits();
        limited.work = 0;
        assert_eq!(
            evaluate(&all, &sources, limited),
            Err(EvaluationError::WorkLimit)
        );
        for (which, error) in [
            (0, EvaluationError::WorkLimit),
            (1, EvaluationError::RowLimit),
            (2, EvaluationError::ByteLimit),
        ] {
            let budget = |n| {
                let mut bound = limits();
                match which {
                    0 => bound.work = n,
                    1 => bound.rows = n,
                    _ => bound.bytes = n,
                }
                bound
            };
            let mut low = 0;
            let mut high = match which {
                0 => limits().work,
                1 => limits().rows,
                _ => limits().bytes,
            };
            assert!(evaluate(&join, &sources, budget(high)).is_ok());
            while low < high {
                let middle = low + (high - low) / 2;
                if evaluate(&join, &sources, budget(middle)).is_ok() {
                    high = middle;
                } else {
                    low = middle + 1;
                }
            }
            assert!(evaluate(&join, &sources, budget(low)).is_ok());
            assert_eq!(evaluate(&all, &sources, budget(low)), Err(error));
        }
        let zero = match ty {
            LogicalType::BigInt => Value::BigInt(0),
            LogicalType::Decimal(d) => Value::Decimal(Decimal::new(d, 0).unwrap()),
            _ => unreachable!(),
        };
        let overflow = Sources::from([
            (
                RelationId(1),
                vec![(l(Value::BigInt(1), Value::BigInt(7)), i64::MAX)],
            ),
            (RelationId(2), vec![(r(Value::BigInt(1), zero), 2)]),
        ]);
        assert_eq!(
            evaluate(&all, &overflow, limits()),
            Ok(BTreeMap::from([(out(&all, vec![n(0)]), 1)]))
        );
        let after = Sources::from([
            (RelationId(1), left_rows),
            (RelationId(2), vec![(r(Value::BigInt(2), Value::Null), 1)]),
        ]);
        assert_eq!(
            evaluate(&grouped, &after, limits()),
            Ok(BTreeMap::from([(
                out(&grouped, vec![Value::Null, Value::Null]),
                1
            )]))
        );
        assert_eq!(
            evaluate(&all, &after, limits()),
            Ok(BTreeMap::from([(out(&all, vec![Value::Null]), 1)]))
        );
        let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
        assert_eq!(evaluate(&grouped, &empty, limits()), Ok(BTreeMap::new()));
        assert_eq!(
            evaluate(&all, &empty, limits()),
            Ok(BTreeMap::from([(out(&all, vec![Value::Null]), 1)]))
        );
        let count = Plan::count(join.clone(), vec![], None, FieldId(5), "n".into()).unwrap();
        assert_eq!(
            Plan::sum_bigint(count, vec![], FieldId(5), FieldId(6), "s".into()),
            Err(PlanError::WrongExpressionType)
        );
        if ty == LogicalType::BigInt {
            assert_eq!(
                Plan::avg_bigint(join.clone(), vec![], FieldId(4), FieldId(5), "avg".into()),
                Err(PlanError::WrongExpressionType)
            );
            let filtered_join = Plan::filter(
                join.clone(),
                Expr::Literal {
                    value: Value::Boolean(true),
                    data_type: LogicalType::Boolean,
                },
            )
            .unwrap();
            assert_eq!(
                Plan::sum_bigint(filtered_join, vec![], FieldId(4), FieldId(5), "s".into()),
                Err(PlanError::WrongExpressionType)
            );
        }
    }
}
