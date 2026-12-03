use rock_algebra::{Expr, Plan};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};

fn input(id: u64) -> Schema {
    Schema::new(vec![Field {
        id: FieldId(id),
        name: format!("k{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap()
}
fn case(predicate: bool) -> (Plan, Row, Row) {
    let l = input(1);
    let r = input(2);
    let left = Row::new(&l, vec![Value::BigInt(7)]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let plan = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(predicate),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    (plan, left, right)
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
#[test]
fn false_filter_masks_wide_pair_and_retraction() {
    let (p, l, r) = case(false);
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    assert!(
        e.apply(Epoch(0), &vec![(l.clone(), m)], &vec![(r.clone(), m)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(l, -m)], &vec![(r, -m)])
            .unwrap()
            .is_empty()
    );
}
#[test]
fn true_filter_overflow_keeps_both_sources_for_retry() {
    let (p, l, r) = case(true);
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), m)], &vec![(r.clone(), m)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![], &vec![(r.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn stage_order_masks_only_later_expression_errors() {
    use rock_algebra::Projection;
    let l = input(1);
    let r = input(2);
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let no = || Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let one = || Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    };
    let plus = || {
        vec![Projection {
            id: FieldId(3),
            name: "x".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(1))), Box::new(one())),
        }]
    };
    let after = Plan::project(Plan::filter(join.clone(), no()).unwrap(), plus()).unwrap();
    let before = Plan::filter(Plan::project(join, plus()).unwrap(), no()).unwrap();
    let left = Row::new(&l, vec![Value::BigInt(i64::MAX)]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(i64::MAX)]).unwrap();
    let mut masked = JoinEngine::new(&after, limits()).unwrap();
    assert!(
        masked
            .apply(
                Epoch(0),
                &vec![(left.clone(), 1)],
                &vec![(right.clone(), 1)]
            )
            .unwrap()
            .is_empty()
    );
    let mut unmasked = JoinEngine::new(&before, limits()).unwrap();
    assert_eq!(
        unmasked.apply(Epoch(0), &vec![(left, 1)], &vec![(right, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(unmasked.epoch(), Epoch(0));
}

#[test]
fn wide_visible_failure_preserves_seeded_output_and_same_epoch_retry() {
    let (p, l, r) = case(true);
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    let before = e
        .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
        .unwrap()
        .to_vec();
    assert_eq!(before.len(), 1);
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(l.clone(), m - 1)],
            &vec![(r.clone(), m - 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(l.clone(), -2)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(r.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    let deleted = e.apply(Epoch(1), &vec![(l, -1)], &vec![(r, -1)]).unwrap();
    assert_eq!(deleted, &[(before[0].0.clone(), -1)]);
}

#[test]
fn simultaneous_wide_terms_cancel_when_visible_pair_is_unchanged() {
    let (p, l, r) = case(true);
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    let first = e
        .apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), m)])
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].1, m);
    let delta = e
        .apply(
            Epoch(1),
            &vec![(l.clone(), m - 1)],
            &vec![(r.clone(), -(m - 1))],
        )
        .unwrap();
    assert!(delta.is_empty());
    let delta = e.apply(Epoch(2), &vec![(l, -m)], &vec![(r, -1)]).unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].1, -m);
}

#[test]
fn projected_rows_over_i64_are_masked_by_later_false_filter() {
    use rock_algebra::Projection;
    let l = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let r = input(3);
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let projection = Plan::project(
        j,
        vec![Projection {
            id: FieldId(4),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let p = Plan::filter(
        projection,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let left = |id| Row::new(&l, vec![Value::BigInt(7), Value::BigInt(id)]).unwrap();
    let right = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    assert!(
        e.apply(
            Epoch(0),
            &vec![(left(1), 1), (left(2), 1)],
            &vec![(right, m)]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn different_key_self_join_wide_filtered_pair_drains_and_retries() {
    use rock_algebra::Projection;
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "a".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "b".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let alias = Plan::project(
        source.clone(),
        vec![
            Projection {
                id: FieldId(3),
                name: "a".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(4),
                name: "b".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(source, alias, vec![(FieldId(1), FieldId(4))]).unwrap();
    let plan = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let row = |a, b| Row::new(&schema, vec![Value::BigInt(a), Value::BigInt(b)]).unwrap();
    let (a, b, missing) = (row(7, 8), row(8, 7), row(9, 10));
    let m = i64::MAX;
    let mut e = JoinEngine::new(&plan, limits()).unwrap();
    assert!(
        e.apply_self(Epoch(0), &vec![(a.clone(), m), (b.clone(), m)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(missing, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -m), (b.clone(), -m)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply_self(Epoch(2), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn same_key_filtered_alias_wide_pair_drains_and_retries() {
    use rock_algebra::Projection;
    let schema = input(1);
    let source = Plan::source(RelationId(1), schema.clone());
    let yes = Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let left = Plan::filter(source.clone(), yes).unwrap();
    let alias = Plan::project(
        source,
        vec![Projection {
            id: FieldId(2),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let join = Plan::inner_join(left, alias, vec![(FieldId(1), FieldId(2))]).unwrap();
    let plan = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let a = Row::new(&schema, vec![Value::BigInt(7)]).unwrap();
    let absent = Row::new(&schema, vec![Value::BigInt(8)]).unwrap();
    let m = i64::MAX;
    let mut e = JoinEngine::new(&plan, limits()).unwrap();
    assert!(
        e.apply_self(Epoch(0), &vec![(a.clone(), m)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(absent, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -m)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply_self(Epoch(2), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn filtered_input_keeps_excluded_rows_during_wide_fallback() {
    let l = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
    ])
    .unwrap();
    let r = input(3);
    let left = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Column(FieldId(2)),
    )
    .unwrap();
    let join = Plan::inner_join(
        left,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::filter(
        join,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let left_row = |enabled| Row::new(&l, vec![Value::BigInt(7), Value::Boolean(enabled)]).unwrap();
    let (included, excluded, right) = (
        left_row(true),
        left_row(false),
        Row::new(&r, vec![Value::BigInt(7)]).unwrap(),
    );
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let m = i64::MAX;
    assert!(
        e.apply(
            Epoch(0),
            &vec![(included.clone(), m), (excluded.clone(), m)],
            &vec![(right.clone(), m)]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(excluded.clone(), -m)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(2), &vec![(included, -m)], &vec![(right, -m)])
            .unwrap()
            .is_empty()
    );
}
