//! Distinct-source controls adapted from PR #317; its self-join coverage remains separate.
use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use std::collections::BTreeMap;

fn schema(key: u64, value: u64) -> Schema {
    Schema::new(
        [key, value]
            .into_iter()
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(schema: &Schema, key: i64, value: Option<i64>) -> Row {
    Row::new(
        schema,
        vec![Value::BigInt(key), value.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn nested(s: Schema, rel: u64, key: u64, value: u64) -> Plan {
    let source = Plan::source(RelationId(rel), s);
    let inner = Plan::filter(
        source,
        Expr::Greater(Box::new(Expr::Column(FieldId(key))), Box::new(lit(0))),
    )
    .unwrap();
    Plan::filter(
        inner,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(value))),
                Box::new(lit(1)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap()
}
fn plan() -> Plan {
    Plan::inner_join(
        nested(schema(1, 2), 1, 1, 2),
        nested(schema(3, 4), 2, 3, 4),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
#[test]
fn filtered_nested_join_count_late_overflow_and_retry() {
    let p = Plan::count(plan(), vec![], None, FieldId(10), "n".into()).unwrap();
    let value = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let l = row(&schema(1, 2), 1, Some(1));
    let r = row(&schema(3, 4), 1, Some(2));
    let other = row(&schema(1, 2), 1, Some(3));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(value(0), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(l.clone(), i64::MAX)],
            &vec![(r.clone(), 1)]
        )
        .unwrap(),
        &[(value(0), -1), (value(i64::MAX), 1)]
    );
    let reference = ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(l.clone(), i64::MAX)]),
                (RelationId(2), vec![(r.clone(), 1)])
            ]),
            reference
        )
        .unwrap(),
        BTreeMap::from([(value(i64::MAX), 1)])
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(other.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(value(0), -1), (value(i64::MAX), 1)]);
    assert!(
        e.apply(
            Epoch(1),
            &vec![(l.clone(), -1), (other.clone(), 1)],
            &vec![]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (
                    RelationId(1),
                    vec![(l.clone(), i64::MAX - 1), (other.clone(), 1)]
                ),
                (RelationId(2), vec![(r.clone(), 1)])
            ]),
            reference
        )
        .unwrap(),
        BTreeMap::from([(value(i64::MAX), 1)])
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(l, -(i64::MAX - 1)), (other, -1)], &vec![])
            .unwrap(),
        &[(value(i64::MAX), -1), (value(0), 1)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![(r, 1)])]),
            reference
        )
        .unwrap(),
        BTreeMap::from([(value(0), 1)])
    );
}

#[test]
fn nested_filter_and_opposite_fallible_key_keep_masking_and_atomicity() {
    use rock_algebra::Projection;
    for nested_left in [false, true] {
        let (nested_id, other_id, alias, nested_rel, other_rel) = if nested_left {
            (1, 3, 21, 1, 2)
        } else {
            (3, 1, 11, 2, 1)
        };
        let nested_schema = schema(nested_id, nested_id + 1);
        let other_schema = schema(other_id, other_id + 1);
        let double = nested(nested_schema.clone(), nested_rel, nested_id, nested_id + 1);
        let projected = Plan::project(
            Plan::source(RelationId(other_rel), other_schema.clone()),
            vec![
                Projection {
                    id: FieldId(alias),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(other_id)),
                },
                Projection {
                    id: FieldId(alias + 1),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(other_id + 1)),
                },
                Projection {
                    id: FieldId(alias + 2),
                    name: "plus".into(),
                    expr: Expr::Add(
                        Box::new(Expr::Column(FieldId(other_id + 1))),
                        Box::new(lit(1)),
                    ),
                },
            ],
        )
        .unwrap();
        let (left, right, key) = if nested_left {
            (double, projected, (FieldId(nested_id), FieldId(alias + 2)))
        } else {
            (projected, double, (FieldId(alias + 2), FieldId(nested_id)))
        };
        let p = Plan::inner_join(left, right, vec![key]).unwrap();
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let excluded = row(&nested_schema, 0, Some(i64::MAX));
        let zero = row(&other_schema, 7, Some(-1));
        let (l, r) = if nested_left {
            (vec![(excluded.clone(), 1)], vec![(zero.clone(), 1)])
        } else {
            (vec![(zero.clone(), 1)], vec![(excluded.clone(), 1)])
        };
        assert!(e.apply(Epoch(0), &l, &r).unwrap().is_empty());
        let pass = row(&nested_schema, 1, Some(1));
        let bad = row(&other_schema, 8, Some(i64::MAX));
        let (l, r) = if nested_left {
            (vec![(pass.clone(), 1)], vec![(bad, 1)])
        } else {
            (vec![(bad, 1)], vec![(pass.clone(), 1)])
        };
        assert_eq!(e.apply(Epoch(1), &l, &r), Err(Error::Overflow));
        assert_eq!(e.epoch(), Epoch(1));
        let good = row(&other_schema, 8, Some(0));
        let (l, r) = if nested_left {
            (vec![(pass.clone(), 1)], vec![(good.clone(), 1)])
        } else {
            (vec![(good.clone(), 1)], vec![(pass.clone(), 1)])
        };
        let wanted = if nested_left {
            vec![
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(8),
                Value::BigInt(0),
                Value::BigInt(1),
            ]
        } else {
            vec![
                Value::BigInt(8),
                Value::BigInt(0),
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(1),
            ]
        };
        let expected = Row::new(p.schema(), wanted).unwrap();
        assert_eq!(e.apply(Epoch(1), &l, &r).unwrap(), &[(expected.clone(), 1)]);
        let source_rows = if nested_left {
            [
                (
                    RelationId(1),
                    vec![(excluded.clone(), 1), (pass.clone(), 1)],
                ),
                (RelationId(2), vec![(zero, 1), (good, 1)]),
            ]
        } else {
            [
                (RelationId(1), vec![(zero, 1), (good, 1)]),
                (
                    RelationId(2),
                    vec![(excluded.clone(), 1), (pass.clone(), 1)],
                ),
            ]
        };
        assert_eq!(
            evaluate(
                &p,
                &Sources::from(source_rows),
                ReferenceLimits {
                    rows: 1000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            BTreeMap::from([(expected.clone(), 1)])
        );
        let (invalid_l, invalid_r) = if nested_left {
            (vec![(excluded.clone(), -2)], vec![])
        } else {
            (vec![], vec![(excluded.clone(), -2)])
        };
        assert_eq!(
            e.apply(Epoch(2), &invalid_l, &invalid_r),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        let (l, r) = if nested_left {
            (vec![(excluded, -1)], vec![])
        } else {
            (vec![], vec![(excluded, -1)])
        };
        assert!(e.apply(Epoch(2), &l, &r).unwrap().is_empty());
        let (l, r) = if nested_left {
            (vec![(pass, -1)], vec![])
        } else {
            (vec![], vec![(pass, -1)])
        };
        assert_eq!(e.apply(Epoch(3), &l, &r).unwrap(), &[(expected, -1)]);
        let count = Plan::count(p, vec![], None, FieldId(40), "n".into()).unwrap();
        assert!(matches!(
            JoinCountEngine::new(&count, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
}
