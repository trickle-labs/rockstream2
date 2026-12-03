//! Total appended scalar expressions as typed join keys.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;
fn schema(id: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "n".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(id + 1),
            name: "text".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, n: Option<i64>, t: Option<&str>) -> Row {
    Row::new(
        s,
        vec![
            n.map_or(Value::Null, Value::BigInt),
            t.map_or(Value::Null, |v| Value::Text(v.into())),
        ],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn project(relation: u64, id: u64, out: u64, expr: Expr) -> Plan {
    Plan::project(
        Plan::source(RelationId(relation), schema(id)),
        vec![
            Projection {
                id: FieldId(out),
                name: "n".into(),
                expr: Expr::Column(FieldId(id)),
            },
            Projection {
                id: FieldId(out + 1),
                name: "t".into(),
                expr: Expr::Column(FieldId(id + 1)),
            },
            Projection {
                id: FieldId(out + 2),
                name: "k".into(),
                expr,
            },
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 64,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
#[test]
fn appended_text_columns_preserve_backing_and_raw_identity() {
    let (ls, rs) = (schema(1), schema(3));
    let left = project(1, 1, 11, Expr::Column(FieldId(2)));
    let right = project(2, 3, 21, Expr::Column(FieldId(4)));
    let p = Plan::inner_join(left, right, vec![(FieldId(13), FieldId(23))]).unwrap();
    let (a, b, n, r) = (
        row(&ls, Some(1), Some("shared")),
        row(&ls, Some(2), Some("shared")),
        row(&ls, Some(3), None),
        row(&rs, Some(4), Some("shared")),
    );
    let joined = |l: &Row| {
        let mut v = l.values().to_vec();
        v.push(Value::Text("shared".into()));
        v.extend_from_slice(r.values());
        v.push(Value::Text("shared".into()));
        Row::new(p.schema(), v).unwrap()
    };
    let expected = BTreeMap::from([(joined(&a), 6), (joined(&b), 3)]);
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let lc = vec![(a.clone(), 2), (b.clone(), 1), (n, 1)];
    let rc = vec![(r, 3)];
    let actual: BTreeMap<_, _> = e
        .apply(Epoch(0), &lc, &rc)
        .unwrap()
        .iter()
        .cloned()
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), lc), (RelationId(2), rc)]),
            ReferenceLimits {
                rows: 10_000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        expected
    );
    let absent = row(&ls, Some(99), Some("shared"));
    assert_eq!(
        e.apply(Epoch(1), &vec![(absent, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
}
#[test]
fn nested_equality_and_literal_keys_are_total_with_nulls() {
    let expression = |id| {
        Expr::Equal(
            Box::new(Expr::Greater(
                Box::new(Expr::Column(FieldId(id))),
                Box::new(lit(0)),
            )),
            Box::new(Expr::Equal(
                Box::new(Expr::Column(FieldId(id + 1))),
                Box::new(Expr::Literal {
                    value: Value::Text("yes".into()),
                    data_type: LogicalType::BinaryUtf8V1,
                }),
            )),
        )
    };
    let p = Plan::inner_join(
        project(1, 1, 11, expression(1)),
        project(
            2,
            3,
            21,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        ),
        vec![(FieldId(13), FieldId(23))],
    )
    .unwrap();
    let (ls, rs) = (schema(1), schema(3));
    let a = row(&ls, Some(1), Some("yes"));
    let no = row(&ls, Some(1), Some("no"));
    let null = row(&ls, None, Some("yes"));
    let r = row(&rs, Some(4), Some("other"));
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::Text("yes".into()),
            Value::Boolean(true),
            Value::BigInt(4),
            Value::Text("other".into()),
            Value::Boolean(true),
        ],
    )
    .unwrap();
    let lc = vec![(a, 2), (no, 1), (null, 1)];
    let rc = vec![(r, 3)];
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &lc, &rc).unwrap(),
        &[(expected.clone(), 6)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), lc), (RelationId(2), rc)]),
            ReferenceLimits {
                rows: 10_000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(expected, 6)])
    );
}
#[test]
fn arithmetic_nested_in_a_key_is_admitted() {
    let expr = Expr::Equal(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(lit(1)),
        )),
        Box::new(lit(0)),
    );
    let p = Plan::inner_join(
        project(1, 1, 11, expr),
        project(
            2,
            3,
            21,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        ),
        vec![(FieldId(13), FieldId(23))],
    )
    .unwrap();
    let l = row(&schema(1), Some(-1), None);
    let r = row(&schema(3), Some(3), None);
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(-1),
            Value::Null,
            Value::Boolean(true),
            Value::BigInt(3),
            Value::Null,
            Value::Boolean(true),
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l, 2)], &vec![(r, 3)])
            .unwrap(),
        &[(expected, 6)]
    );
}

#[test]
fn bigint_literal_keys_and_null_literal_keys_follow_sql_null_rules() {
    let right = || Plan::source(RelationId(2), schema(3));
    let make = |value| {
        Plan::inner_join(
            project(
                1,
                1,
                11,
                Expr::Literal {
                    value,
                    data_type: LogicalType::BigInt,
                },
            ),
            right(),
            vec![(FieldId(13), FieldId(3))],
        )
        .unwrap()
    };
    let a = row(&schema(1), Some(9), None);
    let b = row(&schema(3), Some(7), Some("x"));
    for (value, expected_weight) in [(Value::BigInt(7), 6), (Value::Null, 0)] {
        let p = make(value);
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let lc = vec![(a.clone(), 2)];
        let rc = vec![(b.clone(), 3)];
        let out = e.apply(Epoch(0), &lc, &rc).unwrap();
        assert_eq!(out.iter().map(|(_, w)| w).sum::<i64>(), expected_weight);
        let expected = evaluate(
            &p,
            &Sources::from([(RelationId(1), lc), (RelationId(2), rc)]),
            ReferenceLimits {
                rows: 10_000,
                bytes: 10_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        assert_eq!(out.iter().cloned().collect::<BTreeMap<_, _>>(), expected);
    }
}

#[test]
fn text_key_validates_malformed_zero_weight_before_opposite_commit() {
    let p = Plan::inner_join(
        project(1, 1, 11, Expr::Column(FieldId(2))),
        project(2, 3, 21, Expr::Column(FieldId(4))),
        vec![(FieldId(13), FieldId(23))],
    )
    .unwrap();
    let mut fields = schema(1).fields().to_vec();
    fields[1].data_type = LogicalType::Boolean;
    let invalid_schema = Schema::new(fields).unwrap();
    let wrong = Row::new(
        &invalid_schema,
        vec![Value::BigInt(1), Value::Boolean(true)],
    )
    .unwrap();
    let a = row(&schema(1), Some(1), Some("x"));
    let b = row(&schema(3), Some(2), Some("x"));
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert!(matches!(
        e.apply(Epoch(0), &vec![(wrong, 0)], &vec![(b.clone(), 1)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![(b, 1)])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn numeric_computed_keys_are_rejected_by_the_typed_join_contract() {
    let make = |relation, original, alias, use_null| {
        let s = Schema::new(vec![Field {
            id: FieldId(original),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        }])
        .unwrap();
        let expr = if use_null {
            Expr::Literal {
                value: Value::Null,
                data_type: LogicalType::Numeric,
            }
        } else {
            Expr::Column(FieldId(original))
        };
        Plan::project(
            Plan::source(RelationId(relation), s),
            vec![
                Projection {
                    id: FieldId(alias),
                    name: "n".into(),
                    expr: Expr::Column(FieldId(original)),
                },
                Projection {
                    id: FieldId(alias + 1),
                    name: "key".into(),
                    expr,
                },
            ],
        )
        .unwrap()
    };
    for use_null in [false, true] {
        assert!(matches!(
            Plan::inner_join(
                make(1, 1, 11, use_null),
                make(2, 2, 21, use_null),
                vec![(FieldId(12), FieldId(22))]
            ),
            Err(rock_algebra::PlanError::WrongExpressionType)
        ));
    }
}

#[test]
fn numeric_physical_payloads_and_numeric_computed_outputs_fail_closed() {
    let source = |relation: u64, id: u64, numeric_source: bool, numeric_append: bool| {
        let mut fields = vec![Field {
            id: FieldId(id),
            name: "n".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        }];
        if numeric_source {
            fields.push(Field {
                id: FieldId(id + 1),
                name: "numeric".into(),
                data_type: LogicalType::Numeric,
                nullable: true,
            });
        }
        let s = Schema::new(fields).unwrap();
        let mut items: Vec<_> = s
            .fields()
            .iter()
            .enumerate()
            .map(|(n, f)| Projection {
                id: FieldId(id + 100 + n as u64),
                name: format!("p{n}"),
                expr: Expr::Column(f.id),
            })
            .collect();
        let key = FieldId(id + 110);
        items.push(Projection {
            id: key,
            name: "flag".into(),
            expr: Expr::Greater(Box::new(Expr::Column(FieldId(id))), Box::new(lit(0))),
        });
        if numeric_append {
            items.push(Projection {
                id: FieldId(id + 111),
                name: "numeric-extra".into(),
                expr: Expr::Literal {
                    value: Value::Null,
                    data_type: LogicalType::Numeric,
                },
            });
        }
        (
            Plan::project(Plan::source(RelationId(relation), s), items).unwrap(),
            key,
        )
    };
    for numeric_left in [false, true] {
        for numeric_source in [false, true] {
            let (l, lk) = source(
                1,
                1,
                numeric_left && numeric_source,
                numeric_left && !numeric_source,
            );
            let (r, rk) = source(
                2,
                20,
                !numeric_left && numeric_source,
                !numeric_left && !numeric_source,
            );
            let p = Plan::inner_join(l, r, vec![(lk, rk)]).unwrap();
            assert!(matches!(
                JoinEngine::new(&p, limits()),
                Err(Error::UnsupportedPlan)
            ));
        }
    }
    let numeric_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "numeric".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let right = Plan::source(RelationId(2), schema(3));
    let direct = Plan::inner_join(
        Plan::source(RelationId(1), numeric_schema.clone()),
        right.clone(),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    assert!(matches!(
        JoinEngine::new(&direct, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let renamed = Plan::project(
        Plan::source(RelationId(1), numeric_schema),
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "numeric".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let positional = Plan::inner_join(renamed, right, vec![(FieldId(11), FieldId(3))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&positional, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn computed_text_key_budget_rejection_keeps_epoch_retryable() {
    let p = Plan::inner_join(
        project(1, 1, 11, Expr::Column(FieldId(2))),
        project(2, 3, 21, Expr::Column(FieldId(4))),
        vec![(FieldId(13), FieldId(23))],
    )
    .unwrap();
    let mut bound = limits();
    bound.bytes = 20_000;
    let mut e = JoinEngine::new(&p, bound).unwrap();
    let large = "x".repeat(50_000);
    let a = row(&schema(1), Some(1), Some(&large));
    let b = row(&schema(3), Some(2), Some("x"));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![(b.clone(), 1)]),
        Err(Error::ByteLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let small = row(&schema(1), Some(1), Some("x"));
    assert_eq!(
        e.apply(Epoch(0), &vec![(small, 1)], &vec![(b, 1)])
            .unwrap()
            .len(),
        1
    );
}
