//! SQL-bound join COUNT through the atomic incremental runtime.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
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
fn row(s: &Schema, id: Option<i64>, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            id.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 64,
        output_rows: 32,
        bytes: 2_000_000,
        work: 50_000_000,
    }
}

#[test]
fn sql_bound_filtered_self_join_count_keeps_cross_term_and_retries() {
    let s = schema();
    let relations = [Relation {
        name: "t",
        id: RelationId(1),
        schema: &s,
    }];
    assert_eq!(
        bind_join(
            "SELECT AVG(a.v) FROM t a JOIN t b ON a.id = b.id WHERE a.v > 1",
            &relations
        ),
        Err(rock_sql::BindError::Unsupported)
    );
    let p = bind_join(
        "SELECT a.id, COUNT(*) FROM t a JOIN t b ON a.id = b.id WHERE a.v > 1 GROUP BY a.id",
        &relations,
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let yes = row(&s, Some(1), Some(2));
    let no = row(&s, Some(1), Some(0));
    let out = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(6)]).unwrap();
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(yes.clone(), 2), (no.clone(), 1)])
            .unwrap(),
        &[(out.clone(), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(no.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let next = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(yes, -1)]).unwrap(),
        &[(out, -1), (next, 1)]
    );
}

#[test]
fn filtered_join_count_dropped_keys_consolidate_and_reject_late() {
    let s = schema();
    let relations = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM l JOIN r ON l.id = r.id WHERE r.v > 1 GROUP BY l.id",
        &relations,
    )
    .unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, bound).unwrap();
    let a = row(&s, Some(1), Some(2));
    let b = row(&s, Some(2), Some(2));
    let out = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    assert!(
        e.apply(Epoch(0), &vec![(a.clone(), 1), (b.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(a.clone(), 1)]).unwrap(),
        &[(out.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(b, 1)]).unwrap(),
        &[(out.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(3), &vec![(a.clone(), 1)], &vec![]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert_eq!(e.output(), &[(out.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(3), &vec![(a, -1)], &vec![]).unwrap(),
        &[(out, -1)]
    );
}
#[test]
fn grouped_join_count_accumulates_exact_raw_deltas_and_retries() {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(r.v), l.id FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id",
        &relations,
    )
    .unwrap();
    let out = |n, id| Row::new(p.schema(), vec![Value::BigInt(n), Value::BigInt(id)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let l = row(&s, Some(5), Some(11));
    let r = row(&s, Some(5), Some(29));
    let rn = row(&s, Some(5), None);
    let no_key = row(&s, None, Some(77));
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(l.clone(), 2), (no_key, 1)],
            &vec![(r.clone(), 3), (rn.clone(), 1)]
        )
        .unwrap(),
        &[(out(6, 5), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(row(&s, Some(99), None), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(l.clone(), -1)], &vec![(r.clone(), -1)])
            .unwrap(),
        &[(out(6, 5), -1), (out(2, 5), 1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(r, -2)]).unwrap(),
        &[(out(2, 5), -1), (out(0, 5), 1)]
    );
    assert_eq!(
        e.apply(Epoch(3), &vec![(l, -1)], &vec![(rn, -1)]).unwrap(),
        &[(out(0, 5), -1)]
    );
}
#[test]
fn ungrouped_join_count_starts_at_zero_and_rolls_back_late_overflow() {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id",
        &relations,
    )
    .unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(out(0), 1)]);
    let l = row(&s, Some(1), Some(1));
    let l2 = row(&s, Some(1), Some(2));
    let r = row(&s, Some(1), Some(1));
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(l.clone(), 1)],
            &vec![(r.clone(), i64::MAX)]
        )
        .unwrap(),
        &[(out(0), -1), (out(i64::MAX), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(l2.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(l, -1), (l2, 1)],
            &vec![(r, -(i64::MAX - 1))]
        )
        .unwrap(),
        &[(out(i64::MAX), -1), (out(1), 1)]
    );
}
#[test]
fn key_dropping_consolidates_join_groups() {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id",
        &relations,
    )
    .unwrap();
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let a = row(&s, Some(1), None);
    let b = row(&s, Some(2), None);
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 1)],
                &vec![(a.clone(), 1), (b.clone(), 1)]
            )
            .unwrap(),
        &[(out(1), 2)]
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(row(&s, Some(3), None), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine.apply(Epoch(1), &vec![(a, -1)], &vec![]).unwrap(),
        &[(out(1), -1)]
    );
}

#[test]
fn key_dropping_join_output_failure_rolls_back_both_inputs() {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id",
        &relations,
    )
    .unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, bound).unwrap();
    let a = row(&s, Some(1), Some(1));
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(a.clone(), 1)])
            .unwrap(),
        &[(out(1), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), 1)], &vec![]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out(1), 1)]);
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![]).unwrap(),
        &[(out(1), -1)]
    );
    assert!(
        e.apply(Epoch(2), &vec![], &vec![(a, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn repeated_reordered_projection_budget_failures_preserve_epoch() {
    use rock_algebra::Node;
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let sql = "SELECT COUNT(*), l.id, l.id, l.id, l.id, l.id, l.id, l.id, l.id FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.id";
    let p = bind_join(sql, &relations).unwrap();
    let Node::Project { input, .. } = p.node() else {
        panic!("expected projection")
    };
    for bytes_limited in [true, false] {
        let l = vec![(row(&s, Some(5), Some(1)), 1)];
        let r = vec![(row(&s, Some(5), Some(2)), 1)];
        let mut lo = 0usize;
        let mut hi = if bytes_limited { 2_000_000 } else { 50_000_000 };
        while lo < hi {
            let amount = lo + (hi - lo) / 2;
            let mut bound = limits();
            if bytes_limited {
                bound.bytes = amount;
            } else {
                bound.work = amount;
            }
            let success = JoinCountEngine::new(&p, bound)
                .is_ok_and(|mut e| e.apply(Epoch(0), &l, &r).is_ok());
            if success {
                hi = amount;
            } else {
                lo = amount + 1;
            }
        }
        let mut bound = limits();
        if bytes_limited {
            bound.bytes = lo - 1;
        } else {
            bound.work = lo - 1;
        }
        let mut projected = JoinCountEngine::new(&p, bound).unwrap();
        let mut direct = JoinCountEngine::new(input, bound).unwrap();
        assert!(direct.apply(Epoch(0), &l, &r).is_ok());
        assert_eq!(
            projected.apply(Epoch(0), &l, &r),
            Err(if bytes_limited {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            })
        );
        assert_eq!(projected.epoch(), Epoch(0));
        assert!(projected.output().is_empty());
        assert!(
            projected
                .apply(Epoch(0), &vec![], &vec![])
                .unwrap()
                .is_empty()
        );
        assert!(projected.apply(Epoch(1), &l, &vec![]).unwrap().is_empty());
        let expected = Row::new(
            p.schema(),
            vec![
                Value::BigInt(1),
                Value::BigInt(5),
                Value::BigInt(5),
                Value::BigInt(5),
                Value::BigInt(5),
                Value::BigInt(5),
                Value::BigInt(5),
                Value::BigInt(5),
                Value::BigInt(5),
            ],
        )
        .unwrap();
        assert_eq!(
            projected.apply(Epoch(2), &vec![], &r).unwrap(),
            &[(expected, 1)]
        );
        eprintln!(
            "{} bound={}",
            if bytes_limited { "bytes" } else { "work" },
            lo - 1
        );
    }
}

#[test]
fn self_join_count_applies_one_source_epoch_and_retries_atomically() {
    let s = schema();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    let p = bind_join(
        "SELECT a.id, COUNT(*) FROM items a JOIN items b ON a.id = b.id GROUP BY a.id",
        &relations,
    )
    .unwrap();
    let output = |n| Row::new(p.schema(), vec![Value::BigInt(5), Value::BigInt(n)]).unwrap();
    let a = row(&s, Some(5), Some(11));
    let b = row(&s, Some(5), Some(29));
    let null = row(&s, None, Some(88));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    // Supplying two independently chosen batches is not a self-join transaction.
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 2)], &vec![]),
        Err(Error::UnsupportedPlan)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(a.clone(), 2), (b.clone(), 3), (null, 4)])
            .unwrap(),
        &[(output(25), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -3)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -2)]).unwrap(),
        &[(output(25), -1), (output(9), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(2), &vec![(a, 1)]).unwrap(),
        &[(output(9), -1), (output(16), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(3), &vec![(b, i64::MAX - 3)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert!(e.apply_self(Epoch(3), &vec![]).unwrap().is_empty());
}

#[test]
fn self_join_uses_one_source_arrangement_and_counts_cross_term() {
    use rock_engine::JoinEngine;
    let s = schema();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    let p = bind_join(
        "SELECT a.v, b.v FROM items a JOIN items b ON a.id = b.id",
        &relations,
    )
    .unwrap();
    let mut bound = limits();
    // One source row and one projected result; two stored copies would exceed this.
    bound.state_rows = 2;
    let a = row(&s, Some(5), Some(11));
    let mut exhausted = bound;
    exhausted.input_rows = 0;
    let mut rejected = JoinEngine::new(&p, exhausted).unwrap();
    assert_eq!(
        rejected.apply_self(Epoch(0), &vec![(a.clone(), 1)]),
        Err(Error::InputLimit)
    );
    assert_eq!(rejected.epoch(), Epoch(0));
    assert!(rejected.apply_self(Epoch(0), &vec![]).unwrap().is_empty());
    let mut e = JoinEngine::new(&p, bound).unwrap();
    let expected = Row::new(p.schema(), vec![Value::BigInt(11), Value::BigInt(11)]).unwrap();
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(a.clone(), 2)]).unwrap(),
        &[(expected.clone(), 4)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a, -1)]).unwrap(),
        &[(expected, -3)]
    );
}

#[test]
fn sql_join_count_preserves_decimal_groups_and_null_counted_values() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(3, 2).unwrap();
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join("SELECT COUNT(r.amount), l.amount FROM lefts l JOIN rights r ON l.id = r.id GROUP BY l.amount", &relations).unwrap();
    let decimal = |n| Value::Decimal(Decimal::new(ty, n).unwrap());
    let left = Row::new(&s, vec![Value::BigInt(7), decimal(-12)]).unwrap();
    let right = Row::new(&s, vec![Value::BigInt(7), decimal(42)]).unwrap();
    let null = Row::new(&s, vec![Value::BigInt(7), Value::Null]).unwrap();
    let output = |n| Row::new(p.schema(), vec![Value::BigInt(n), decimal(-12)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(left.clone(), 2)],
            &vec![(right.clone(), 3), (null, 4)]
        )
        .unwrap(),
        &[(output(6), 1)]
    );
    let changes = e
        .apply(Epoch(1), &vec![(left, -1)], &vec![(right, -1)])
        .unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(
        changes
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>(),
        std::collections::BTreeMap::from([(output(6), -1), (output(2), 1)])
    );
}

#[test]
fn self_join_count_supports_decimal_payload_but_rejects_decimal_keys() {
    use rock_algebra::PlanError;
    use rock_core::decimal::{Decimal, DecimalType};
    use rock_sql::BindError;
    let ty = DecimalType::new(3, 2).unwrap();
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "amount".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    assert_eq!(
        bind_join(
            "SELECT COUNT(*) FROM items a JOIN items b ON a.amount = b.amount",
            &relations
        ),
        Err(BindError::InvalidPlan(
            PlanError::UnsupportedDecimalOperation
        ))
    );
    let p = bind_join("SELECT a.amount, COUNT(b.amount) FROM items a JOIN items b ON a.id = b.id GROUP BY a.amount", &relations).unwrap();
    let value = Value::Decimal(Decimal::new(ty, 42).unwrap());
    let a = Row::new(&s, vec![Value::BigInt(5), value.clone()]).unwrap();
    let n = Row::new(&s, vec![Value::BigInt(5), Value::Null]).unwrap();
    let expected = Row::new(p.schema(), vec![value, Value::BigInt(4)]).unwrap();
    let null_group = Row::new(p.schema(), vec![Value::Null, Value::BigInt(2)]).unwrap();
    let mut engine = JoinCountEngine::new(&p, limits()).unwrap();
    let changes = engine.apply_self(Epoch(0), &vec![(a, 2), (n, 1)]).unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(
        changes
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>(),
        std::collections::BTreeMap::from([(expected, 1), (null_group, 1)])
    );
}

#[test]
fn self_join_keeps_sum_and_numeric_keys_outside_runtime_scope() {
    use rock_algebra::{Plan, PlanError};
    use rock_engine::JoinEngine;
    use rock_sql::BindError;
    let s = schema();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    let join = bind_join(
        "SELECT a.v, b.v FROM items a JOIN items b ON a.id = b.id",
        &relations,
    )
    .unwrap();
    assert_eq!(
        Plan::sum_bigint(join, vec![], FieldId(0), FieldId(9), "s".into()),
        Err(PlanError::WrongExpressionType)
    );
    let sum = Plan::sum_bigint(
        Plan::source(RelationId(1), s),
        vec![],
        FieldId(2),
        FieldId(9),
        "s".into(),
    )
    .unwrap();
    assert!(matches!(
        JoinCountEngine::new(&sum, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        JoinEngine::new(&sum, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let numeric = Schema::new(vec![Field {
        id: FieldId(1),
        name: "x".into(),
        data_type: LogicalType::Numeric,
        nullable: true,
    }])
    .unwrap();
    let numeric_relation = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &numeric,
    }];
    assert_eq!(
        bind_join(
            "SELECT COUNT(*) FROM items a JOIN items b ON a.x = b.x",
            &numeric_relation
        ),
        Err(BindError::Unsupported)
    );
    let source = Plan::source(RelationId(1), numeric);
    let alias = Plan::project(
        source.clone(),
        vec![rock_algebra::Projection {
            id: FieldId(2),
            name: "x".into(),
            expr: rock_algebra::Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    assert_eq!(
        Plan::inner_join(source, alias, vec![(FieldId(1), FieldId(2))]),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn different_key_self_join_counts_cross_term_and_retries_atomically() {
    let s = schema();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    let p = bind_join(
        "SELECT COUNT(*) FROM items l JOIN items r ON l.id = r.v",
        &relations,
    )
    .unwrap();
    let output = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let a = row(&s, Some(1), Some(2));
    let b = row(&s, Some(2), Some(1));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(output(0), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 2)], &vec![]),
        Err(Error::UnsupportedPlan)
    );
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(a.clone(), 2), (b.clone(), 3)])
            .unwrap(),
        &[(output(0), -1), (output(12), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -3)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(output(0), -1), (output(12), 1)]);
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a, -1)]).unwrap(),
        &[(output(12), -1), (output(6), 1)]
    );
    let null = row(&s, None, Some(99));
    assert!(e.apply_self(Epoch(2), &vec![(null, 1)]).unwrap().is_empty());
}

#[test]
fn different_key_self_join_accounts_two_indexes_and_one_input_batch() {
    use rock_algebra::Node;
    use rock_engine::JoinEngine;
    let s = schema();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    let p = bind_join(
        "SELECT COUNT(*) FROM items l JOIN items r ON l.id = r.v",
        &relations,
    )
    .unwrap();
    let Node::Project { input, .. } = p.node() else {
        panic!()
    };
    let Node::Count { input: join, .. } = input.node() else {
        panic!()
    };
    let changes = vec![
        (row(&s, Some(1), Some(2)), 1),
        (row(&s, Some(2), Some(1)), 1),
    ];
    let mut bounded = limits();
    bounded.input_rows = 2;
    bounded.state_rows = 3;
    let mut e = JoinEngine::new(join, bounded).unwrap();
    assert_eq!(e.apply_self(Epoch(0), &changes), Err(Error::StateLimit));
    assert_eq!(e.epoch(), Epoch(0));
    bounded.state_rows = 4;
    let mut e = JoinEngine::new(join, bounded).unwrap();
    assert_eq!(e.apply_self(Epoch(0), &changes).unwrap().len(), 2);
}

#[test]
fn different_key_self_join_preserves_nonnull_alias_of_asymmetric_null_rows() {
    let s = schema();
    let relations = [Relation {
        name: "items",
        id: RelationId(1),
        schema: &s,
    }];
    let p = bind_join(
        "SELECT COUNT(*) FROM items l JOIN items r ON l.id = r.v",
        &relations,
    )
    .unwrap();
    let result = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let a = row(&s, None, Some(1));
    let b = row(&s, Some(1), None);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(a.clone(), 1), (b.clone(), 1)])
            .unwrap(),
        &[(result(0), -1), (result(1), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a, -1)]).unwrap(),
        &[(result(1), -1), (result(0), 1)]
    );
}
