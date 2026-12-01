//! Bound SQL COUNT projections through the incremental engine.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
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
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 32,
        bytes: 1_000_000,
        work: 10_000_000,
    }
}
#[test]
fn bound_ungrouped_count_preserves_initial_zero_and_retry() {
    let p = bind("SELECT COUNT(*) FROM t", "t", RelationId(1), schema()).unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    assert_eq!(e.output(), &[(out(0), 1)]);
    let x = row(Some(1), Some(2));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(x.clone(), i64::MAX)])
            .unwrap(),
        &[(out(0), -1), (out(i64::MAX), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row(Some(2), Some(3)), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(x, -1)]).unwrap(),
        &[(out(i64::MAX), -1), (out(i64::MAX - 1), 1)]
    );
}
#[test]
fn bound_grouped_count_reorders_columns_and_preserves_null_groups() {
    let p = bind(
        "SELECT COUNT(v), g FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let out = |n, g| Row::new(p.schema(), vec![Value::BigInt(n), g]).unwrap();
    let a = row(Some(1), Some(3));
    let a_null = row(Some(1), None);
    let null = row(None, None);
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 2), (a_null, 1), (null.clone(), 1)]
        )
        .unwrap(),
        &[(out(0, Value::Null), 1), (out(2, Value::BigInt(1)), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -2), (null, -1)])
            .unwrap(),
        &[
            (out(0, Value::Null), -1),
            (out(2, Value::BigInt(1)), -1),
            (out(0, Value::BigInt(1)), 1)
        ]
    );
}

#[test]
fn dropped_group_keys_consolidate_and_retry() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let p = bind(
        "SELECT COUNT(v) FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let a = row(Some(1), Some(1));
    let b = row(Some(2), Some(1));
    let c = row(None, None);
    let cut = vec![(a.clone(), 1), (b.clone(), 1), (c.clone(), 1)];
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &cut).unwrap(),
        &[(out(0), 1), (out(1), 2)]
    );
    let expected = BTreeMap::from([(out(0), 1), (out(1), 2)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), cut)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 1000,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(row(Some(9), None), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, 1), (c, -1)])
            .unwrap(),
        &[(out(0), -1), (out(1), -2), (out(2), 1)]
    );
}

#[test]
fn dropped_count_consolidates_null_group_values() {
    use rock_algebra::{Expr, Plan, Projection};
    let count = Plan::count(
        Plan::source(RelationId(1), schema()),
        vec![FieldId(1), FieldId(2)],
        None,
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let p = Plan::project(
        count,
        vec![Projection {
            id: FieldId(4),
            name: "g".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let out = Row::new(p.schema(), vec![Value::Null]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(None, Some(1)), 1), (row(None, Some(2)), 1)]
        )
        .unwrap(),
        &[(out, 2)]
    );
}

#[test]
fn collapsed_projection_output_limit_rejects_before_commit() {
    let p = bind(
        "SELECT COUNT(v) FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = CountEngine::new(&p, bound).unwrap();
    let a = row(Some(1), Some(1));
    let b = row(Some(2), None);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1), (b, 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    let out = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a, 1)]).unwrap(),
        &[(out, 1)]
    );
}

#[test]
fn projected_result_replacement_requires_peak_headroom() {
    let p = bind(
        "SELECT COUNT(v) FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut bound = limits();
    bound.state_rows = 3;
    let mut e = CountEngine::new(&p, bound).unwrap();
    let a = row(Some(1), Some(1));
    let out = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap(),
        &[(out.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out, 1)]);
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn collapsed_projection_byte_and_work_limits_leave_epoch_retryable() {
    let p = bind(
        "SELECT COUNT(v) FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let rock_algebra::Node::Project { input, .. } = p.node() else {
        panic!()
    };
    for work_limit in [false, true] {
        let mut found = false;
        let range = if work_limit {
            1_000..10_000_000
        } else {
            1_000..200_000
        };
        for limit in range.step_by(256) {
            let mut bound = limits();
            if work_limit {
                bound.work = limit;
            } else {
                bound.bytes = limit;
            }
            let (Ok(mut projected), Ok(mut direct)) =
                (CountEngine::new(&p, bound), CountEngine::new(input, bound))
            else {
                continue;
            };
            let change = vec![(row(Some(1), Some(1)), 1)];
            let error = if work_limit {
                Error::WorkLimit
            } else {
                Error::ByteLimit
            };
            if direct.apply(Epoch(0), RelationId(1), &change).is_ok()
                && projected.apply(Epoch(0), RelationId(1), &change) == Err(error)
            {
                assert_eq!(projected.epoch(), Epoch(0));
                assert!(projected.output().is_empty());
                assert!(
                    projected
                        .apply(Epoch(0), RelationId(1), &vec![])
                        .unwrap()
                        .is_empty()
                );
                found = true;
                break;
            }
        }
        assert!(
            found,
            "expected extra projected-result admission for work={work_limit}"
        );
    }
}

#[test]
fn projection_byte_rejection_keeps_the_epoch_retryable() {
    let sql = "SELECT g, g, g, g, g, g, g, g, g, g, g, g, g, g, g, g, COUNT(*) FROM t GROUP BY g";
    let p = bind(sql, "t", RelationId(1), schema()).unwrap();
    let rock_algebra::Node::Project { input, .. } = p.node() else {
        panic!()
    };
    let mut found = false;
    for bytes in (2_000..200_000).step_by(256) {
        let mut bound = limits();
        bound.bytes = bytes;
        let (Ok(mut projected), Ok(mut direct)) =
            (CountEngine::new(&p, bound), CountEngine::new(input, bound))
        else {
            continue;
        };
        let change = vec![(row(Some(1), Some(1)), 1)];
        if direct.apply(Epoch(0), RelationId(1), &change).is_ok()
            && projected.apply(Epoch(0), RelationId(1), &change) == Err(Error::ByteLimit)
        {
            assert_eq!(projected.epoch(), Epoch(0));
            assert!(projected.output().is_empty());
            assert!(
                projected
                    .apply(Epoch(0), RelationId(1), &vec![])
                    .unwrap()
                    .is_empty()
            );
            found = true;
            break;
        }
    }
    assert!(
        found,
        "expected bounded projected output to require extra memory"
    );
}

#[test]
fn bound_join_count_is_not_a_direct_count_plan() {
    use rock_engine::JoinCountEngine;
    use rock_sql::{Relation, bind_join};
    let schema = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &schema,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &schema,
        },
    ];
    let p = bind_join(
        "SELECT l.g, COUNT(r.v) FROM lefts l JOIN rights r ON l.g = r.g GROUP BY l.g",
        &relations,
    )
    .unwrap();
    assert!(matches!(
        CountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(JoinCountEngine::new(&p, limits()).is_ok());
}

#[test]
fn bound_count_projection_preserves_decimal_groups_and_nulls() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(3, -2).unwrap();
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap();
    let p = bind(
        "SELECT COUNT(v), g FROM t GROUP BY g",
        "t",
        RelationId(1),
        input.clone(),
    )
    .unwrap();
    let value = |n| Value::Decimal(Decimal::new(ty, n).unwrap());
    let a = Row::new(&input, vec![value(-2), value(1)]).unwrap();
    let null = Row::new(&input, vec![value(-2), Value::Null]).unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n), value(-2)]).unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 2), (null, 1)])
            .unwrap(),
        &[(out(2), 1)]
    );
    let changes = e.apply(Epoch(1), RelationId(1), &vec![(a, -2)]).unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(
        changes
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>(),
        std::collections::BTreeMap::from([(out(0), 1), (out(2), -1)])
    );
}

#[test]
fn sql_bound_sum_is_only_admitted_by_sum_engine() {
    use rock_engine::{Engine, JoinCountEngine, SumEngine};
    let plan = bind("SELECT SUM(v) FROM t", "t", RelationId(1), schema()).unwrap();
    assert!(matches!(
        Engine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        CountEngine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        JoinCountEngine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(SumEngine::new(&plan, limits()).is_ok());
    let rock_algebra::Node::Project { input, .. } = plan.node() else {
        panic!()
    };
    assert!(SumEngine::new(input, limits()).is_ok());
}

#[test]
fn bound_filtered_count_validates_excluded_source_rows_and_retries() {
    let p = bind(
        "SELECT g, COUNT(*) FROM t WHERE v > 1 GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let pass = row(Some(1), Some(2));
    let no = row(Some(1), Some(0));
    let null = row(None, None);
    let out = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(pass.clone(), 2), (no.clone(), 1), (null.clone(), 1)]
        )
        .unwrap(),
        &[(out.clone(), 1)]
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(no.clone(), -2), (pass.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out.clone(), 1)]);
    let new = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(no, -1), (null, -1), (pass, -1)]
        )
        .unwrap(),
        &[(out, -1), (new, 1)]
    );
}

#[test]
fn filtered_key_dropping_consolidates_and_rolls_back() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use std::collections::BTreeMap;
    let p = bind(
        "SELECT COUNT(v) FROM t WHERE v > 1 GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = CountEngine::new(&p, bound).unwrap();
    let a = row(Some(1), Some(2));
    let b = row(Some(2), Some(2));
    let no = row(Some(1), Some(0));
    let null = row(None, None);
    let input = vec![
        (a.clone(), 1),
        (b.clone(), 1),
        (no.clone(), 1),
        (null.clone(), 1),
    ];
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &input).unwrap(),
        &[(out(1), 2)]
    );
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 1000,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(out(1), 2)])
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(no.clone(), -2), (a.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out(1), 2)]);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out(1), 2)]);
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(no, -1), (null, -1), (a, -1)]
        )
        .unwrap(),
        &[(out(1), -1)]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(b, -1)]).unwrap(),
        &[(out(1), -1)]
    );
}

#[test]
fn filtered_key_dropping_state_limit_counts_excluded_rows_and_results() {
    let p = bind(
        "SELECT COUNT(v) FROM t WHERE v > 1 GROUP BY g",
        "t",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut bound = limits();
    bound.state_rows = 5;
    let mut e = CountEngine::new(&p, bound).unwrap();
    let a = row(Some(1), Some(2));
    let b = row(Some(2), Some(2));
    let excluded = row(Some(1), Some(0));
    let out = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a, 1), (excluded.clone(), 1)]
        )
        .unwrap(),
        &[(out.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(out.clone(), 1)]);
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(excluded, -1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(b, 1)]).unwrap(),
        &[(out, 1)]
    );
}

#[test]
fn sql_bound_decimal_sum_remains_unsupported_by_incremental_sum_engine() {
    use rock_core::decimal::DecimalType;
    use rock_engine::SumEngine;
    let input = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    let plan = bind("SELECT SUM(v) FROM t", "t", RelationId(1), input).unwrap();
    assert!(matches!(
        SumEngine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn filtered_collapsed_count_over_decimal_values_remains_count() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(8, 2).unwrap();
    let input = Schema::new(vec![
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
    .unwrap();
    let plan = bind(
        "SELECT COUNT(v) FROM t WHERE g > 0 GROUP BY g",
        "t",
        RelationId(1),
        input.clone(),
    )
    .unwrap();
    let row = |g: i64| {
        Row::new(
            &input,
            vec![
                Value::BigInt(g),
                Value::Decimal(Decimal::new(ty, 123).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1);
    let b = row(2);
    let excluded = row(-1);
    let out = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
    let mut engine = CountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 1), (b.clone(), 1), (excluded.clone(), 1)]
            )
            .unwrap(),
        &[(out.clone(), 2)]
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -1), (excluded, -1)])
            .unwrap(),
        &[(out, -1)]
    );
}
