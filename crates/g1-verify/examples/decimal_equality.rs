//! Original SQL same-descriptor DECIMAL column equality at complete cuts.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

const SQL: &str = "SELECT id FROM items WHERE a = b";
fn cuts() -> Vec<String> {
    let mut out = Vec::new();
    for (index, scale) in [2, -1000, 1000].into_iter().enumerate() {
        let ty = DecimalType::new(if scale == 2 { 38 } else { 1 }, scale).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "a".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
            Field {
                id: FieldId(3),
                name: "b".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
        ])
        .unwrap();
        let value = |n: Option<i128>| {
            n.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(ty, n).unwrap())
            })
        };
        let row =
            |id, a, b| Row::new(&schema, vec![Value::BigInt(id), value(a), value(b)]).unwrap();
        let plan = bind(SQL, "items", RelationId(1), schema.clone()).unwrap();
        let mut engine = Engine::new(
            &plan,
            Limits {
                input_rows: 16,
                state_rows: 32,
                output_rows: 16,
                bytes: 2_000_000,
                work: 10_000_000,
            },
        )
        .unwrap();
        let magnitude = if scale == 2 { 10_i128.pow(38) - 1 } else { 1 };
        let (equal, different, null, zero) = (
            row(1, Some(-magnitude), Some(-magnitude)),
            row(2, Some(-magnitude), Some(magnitude)),
            row(3, None, Some(magnitude)),
            row(4, Some(0), Some(0)),
        );
        assert!(
            engine
                .apply(Epoch(0), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
        out.push(format!("{index}:0:"));
        let epochs = [
            vec![
                (equal.clone(), 2),
                (different.clone(), 1),
                (null.clone(), 1),
                (zero, 1),
            ],
            vec![(equal.clone(), -1), (different.clone(), -1)],
            vec![(equal, -1), (null, -1)],
        ];
        let mut bag = BTreeMap::<Row, i64>::new();
        for (epoch, changes) in epochs.into_iter().enumerate() {
            if epoch == 1 {
                assert_eq!(
                    engine.apply(Epoch(2), RelationId(1), &vec![(different.clone(), -2)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), Epoch(2));
            }
            for (row, weight) in engine
                .apply(Epoch(epoch as u64 + 1), RelationId(1), &changes)
                .unwrap()
            {
                let n = bag
                    .get(row)
                    .copied()
                    .unwrap_or(0)
                    .checked_add(*weight)
                    .unwrap();
                assert!(n >= 0);
                if n == 0 {
                    bag.remove(row);
                } else {
                    bag.insert(row.clone(), n);
                }
            }
            let rows = bag
                .iter()
                .map(|(row, weight)| match row.values() {
                    [Value::BigInt(id)] => format!("{id}:{weight}"),
                    _ => panic!("unexpected result"),
                })
                .collect::<Vec<_>>()
                .join(",");
            out.push(format!("{index}:{}:{rows}", epoch + 1));
        }
    }
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn raw_complete_cuts() {
        assert_eq!(
            cuts(),
            [
                "0:0:",
                "0:1:1:2,4:1",
                "0:2:1:1,4:1",
                "0:3:4:1",
                "1:0:",
                "1:1:1:2,4:1",
                "1:2:1:1,4:1",
                "1:3:4:1",
                "2:0:",
                "2:1:1:2,4:1",
                "2:2:1:1,4:1",
                "2:3:4:1"
            ]
        );
    }
    #[test]
    fn rejects_mixed_descriptors_and_decimal_literals() {
        let a = DecimalType::new(8, 2).unwrap();
        let b = DecimalType::new(8, 1).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "a".into(),
                data_type: LogicalType::Decimal(a),
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "b".into(),
                data_type: LogicalType::Decimal(b),
                nullable: true,
            },
        ])
        .unwrap();
        assert!(
            bind(
                "SELECT a FROM items WHERE a = b",
                "items",
                RelationId(1),
                schema.clone()
            )
            .is_err()
        );
        assert!(
            bind(
                "SELECT a FROM items WHERE a = 1",
                "items",
                RelationId(1),
                schema
            )
            .is_err()
        );
    }
    #[test]
    fn reference_returns_true_false_and_null() {
        use rock_algebra::{ReferenceLimits, Sources, evaluate};
        let ty = DecimalType::new(38, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "a".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "b".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
        ])
        .unwrap();
        let value = |n| Value::Decimal(Decimal::new(ty, n).unwrap());
        let plan = bind(
            "SELECT a = b FROM items",
            "items",
            RelationId(1),
            schema.clone(),
        )
        .unwrap();
        let rows = vec![
            (Row::new(&schema, vec![value(-1), value(-1)]).unwrap(), 2),
            (Row::new(&schema, vec![value(-1), value(1)]).unwrap(), 1),
            (Row::new(&schema, vec![Value::Null, value(1)]).unwrap(), 1),
        ];
        let actual = evaluate(
            &plan,
            &Sources::from([(RelationId(1), rows)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 100,
                bytes: 1_000_000,
            },
        )
        .unwrap();
        let output = |value| Row::new(plan.schema(), vec![value]).unwrap();
        assert_eq!(
            actual,
            BTreeMap::from([
                (output(Value::Boolean(true)), 2),
                (output(Value::Boolean(false)), 1),
                (output(Value::Null), 1)
            ])
        );
    }
    #[test]
    fn joined_decimal_predicates_remain_unsupported() {
        use rock_sql::{BindError, Relation, bind_join};
        let ty = DecimalType::new(8, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "a".into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            },
        ])
        .unwrap();
        let relations = [Relation {
            name: "items",
            id: RelationId(1),
            schema: &schema,
        }];
        assert_eq!(
            bind_join(
                "SELECT a.id FROM items a JOIN items b ON a.id = b.id WHERE a.a = b.a",
                &relations
            ),
            Err(BindError::Unsupported)
        );
    }
}
