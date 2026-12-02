use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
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
fn filter(schema: Schema, relation: u64, value: u64, add: i64) -> Plan {
    Plan::filter(
        Plan::source(RelationId(relation), schema),
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(value))),
                Box::new(lit(add)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap()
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
fn apply(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, w) in changes {
        *bag.entry(row.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
#[test]
fn both_input_filters_preserve_source_validation_and_complete_cuts() {
    let ls = schema(1, 2);
    let rs = schema(3, 4);
    let plan = Plan::inner_join(
        filter(ls.clone(), 1, 2, 0),
        filter(rs.clone(), 2, 4, 0),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let (a, excluded, null) = (
        row(&ls, 1, Some(3)),
        row(&ls, 1, Some(-1)),
        row(&ls, 1, None),
    );
    let (b, no) = (row(&rs, 1, Some(4)), row(&rs, 1, Some(-2)));
    let joined = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(3),
            Value::BigInt(1),
            Value::BigInt(4),
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    let mut output = BTreeMap::new();
    let cuts = [
        (
            vec![(a.clone(), 2), (excluded.clone(), 1), (null.clone(), 1)],
            vec![(b.clone(), 3), (no.clone(), 1)],
            6,
        ),
        (
            vec![(a.clone(), -1), (excluded.clone(), -1)],
            vec![(b.clone(), -1), (no.clone(), -1)],
            2,
        ),
        (vec![(a.clone(), -1), (null, -1)], vec![(b, -2)], 0),
    ];
    for (i, (lc, rc, expected)) in cuts.into_iter().enumerate() {
        apply(
            &mut output,
            engine.apply(Epoch(i as u64), &lc, &rc).unwrap(),
        );
        apply(&mut left, &lc);
        apply(&mut right, &rc);
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let expected = if expected == 0 {
            BTreeMap::new()
        } else {
            BTreeMap::from([(joined.clone(), expected)])
        };
        assert_eq!(output, expected);
        assert_eq!(
            evaluate(
                &plan,
                &sources,
                ReferenceLimits {
                    rows: 10000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            expected
        );
    }
    assert_eq!(
        engine.apply(Epoch(3), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(3));
    assert!(engine.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
}

#[test]
fn unmatched_predicate_overflow_rejects_both_inputs_and_retries() {
    let ls = schema(1, 2);
    let rs = schema(3, 4);
    let plan = Plan::inner_join(
        filter(ls.clone(), 1, 2, 1),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let bad = row(&ls, 99, Some(i64::MAX));
    let right = row(&rs, 1, Some(4));
    let good = row(&ls, 1, Some(3));
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    assert!(
        engine
            .apply(
                Epoch(0),
                &vec![(bad.clone(), 0), (bad.clone(), 1), (bad.clone(), -1)],
                &vec![]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![(bad, 1)], &vec![(right.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let out = engine
        .apply(Epoch(1), &vec![(good, 1)], &vec![(right, 1)])
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1, 1);
}

#[test]
fn input_filter_state_exhaustion_is_atomic() {
    let ls = schema(1, 2);
    let rs = schema(3, 4);
    let plan = Plan::inner_join(
        filter(ls.clone(), 1, 2, 0),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let mut bounded = limits();
    bounded.state_rows = 1;
    let mut engine = JoinEngine::new(&plan, bounded).unwrap();
    let excluded = row(&ls, 1, Some(-1));
    let right = row(&rs, 1, Some(1));
    assert_eq!(
        engine.apply(Epoch(0), &vec![(excluded.clone(), 1)], &vec![(right, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(
        engine
            .apply(Epoch(0), &vec![(excluded.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(Epoch(1), &vec![(excluded, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn filtered_self_join_is_explicitly_rejected() {
    let schema = schema(1, 2);
    let left = filter(schema.clone(), 1, 2, 0);
    let right = Plan::project(
        Plan::source(RelationId(1), schema),
        vec![
            rock_algebra::Projection {
                id: FieldId(3),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            rock_algebra::Projection {
                id: FieldId(4),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let plan = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(3))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&plan, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn filtered_input_validates_zero_weight_rows_before_commit() {
    let ls = schema(1, 2);
    let rs = schema(3, 4);
    let plan = Plan::inner_join(
        filter(ls.clone(), 1, 2, 0),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let wrong_schema = Schema::new(vec![
        ls.fields()[0].clone(),
        Field {
            id: FieldId(2),
            name: "f2".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap();
    let wrong = Row::new(&wrong_schema, vec![Value::BigInt(1), Value::Boolean(true)]).unwrap();
    let right = row(&rs, 1, Some(2));
    let left = row(&ls, 1, Some(1));
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    assert!(matches!(
        engine.apply(Epoch(0), &vec![(wrong, 0)], &vec![(right.clone(), 1)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(left, 1)], &vec![(right, 1)])
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn later_matching_input_does_not_revive_excluded_row() {
    let ls = schema(1, 2);
    let rs = schema(3, 4);
    let plan = Plan::inner_join(
        filter(ls.clone(), 1, 2, 0),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    let excluded = row(&ls, 1, Some(-1));
    let passing = row(&ls, 1, Some(2));
    let right = row(&rs, 1, Some(3));
    assert!(
        engine
            .apply(Epoch(0), &vec![(excluded.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(Epoch(1), &vec![], &vec![(right, 1)])
            .unwrap()
            .is_empty()
    );
    let expected = Row::new(
        plan.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(2),
            Value::BigInt(1),
            Value::BigInt(3),
        ],
    )
    .unwrap();
    assert_eq!(
        engine
            .apply(Epoch(2), &vec![(passing, 1)], &vec![])
            .unwrap(),
        &[(expected, 1)]
    );
    assert!(
        engine
            .apply(Epoch(3), &vec![(excluded, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn excluded_matches_do_not_overflow_the_filtered_join() {
    let ls = schema(1, 2);
    let rs = schema(3, 4);
    let plan = Plan::inner_join(
        filter(ls.clone(), 1, 2, 0),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let excluded = row(&ls, 1, Some(-1));
    let right = row(&rs, 1, Some(1));
    let mut engine = JoinEngine::new(&plan, limits()).unwrap();
    assert!(
        engine
            .apply(
                Epoch(0),
                &vec![(excluded.clone(), i64::MAX)],
                &vec![(right.clone(), i64::MAX)]
            )
            .unwrap()
            .is_empty()
    );
    let sources = Sources::from([
        (RelationId(1), vec![(excluded, i64::MAX)]),
        (RelationId(2), vec![(right, i64::MAX)]),
    ]);
    assert!(
        evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 10000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap()
        .is_empty()
    );
}
