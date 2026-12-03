use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
use std::collections::BTreeMap;

fn schema(nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
fn project(input: Plan, fields: &[u64]) -> Plan {
    Plan::project(
        input,
        fields
            .iter()
            .enumerate()
            .map(|(i, id)| Projection {
                id: FieldId(10 + i as u64),
                name: format!("p{i}"),
                expr: Expr::Column(FieldId(*id)),
            })
            .collect(),
    )
    .unwrap()
}
fn add(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
#[test]
fn distinct_sources_project_nullable_collisions_and_retry() {
    let l = schema(false);
    let r = schema(true);
    let union = Plan::union_all(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
    )
    .unwrap();
    let plan = project(union, &[2, 1, 2]);
    let row = |s: &Schema, k, v| Row::new(s, vec![Value::BigInt(k), v]).unwrap();
    let a = row(&l, 7, Value::BigInt(4));
    let b = row(&r, 7, Value::BigInt(4));
    let n = row(&r, 8, Value::Null);
    let expected =
        |v: Value, k| Row::new(plan.schema(), vec![v.clone(), Value::BigInt(k), v]).unwrap();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    assert!(engine.output().is_empty());
    let mut observed = BTreeMap::new();
    add(
        &mut observed,
        engine
            .apply_sources(
                Epoch(0),
                &[
                    (RelationId(1), &vec![(a.clone(), 1)]),
                    (RelationId(2), &vec![(b.clone(), 2), (n.clone(), 1)]),
                ],
            )
            .unwrap(),
    );
    assert_eq!(
        observed,
        BTreeMap::from([
            (expected(Value::BigInt(4), 7), 3),
            (expected(Value::Null, 8), 1)
        ])
    );
    assert_eq!(
        observed,
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 1)]),
                (RelationId(2), vec![(b.clone(), 2), (n.clone(), 1)])
            ]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap()
    );
    let before = engine.output().to_vec();
    assert_eq!(
        engine.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -2)]),
                (RelationId(2), &vec![(n.clone(), -1)])
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), before);
    add(
        &mut observed,
        engine
            .apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(a, -1)]),
                    (RelationId(2), &vec![(b, -2), (n, -1)]),
                ],
            )
            .unwrap(),
    );
    assert!(observed.is_empty());
}
#[test]
fn repeated_source_zero_columns_and_visible_overflow() {
    let s = schema(false);
    let source = Plan::source(RelationId(1), s.clone());
    let plan = project(Plan::union_all(source.clone(), source).unwrap(), &[]);
    let a = Row::new(&s, vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &vec![(a.clone(), i64::MAX)])]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &vec![(a.clone(), -1)])]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply_sources(Epoch(0), &[(RelationId(1), &vec![(a.clone(), 2)])])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert!(delta[0].0.values().is_empty());
    assert_eq!(delta[0].1, 4);
    let delta = e
        .apply_sources(Epoch(1), &[(RelationId(1), &vec![(a, -2)])])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert!(delta[0].0.values().is_empty());
    assert_eq!(delta[0].1, -4);
}
#[test]
fn computed_or_nested_projection_remains_fenced() {
    let s = schema(false);
    let src = Plan::source(RelationId(1), s);
    let union = Plan::union_all(src.clone(), src).unwrap();
    let computed = Plan::project(
        union.clone(),
        vec![Projection {
            id: FieldId(10),
            name: "x".into(),
            expr: Expr::Add(
                Box::new(Expr::Column(FieldId(1))),
                Box::new(Expr::Column(FieldId(2))),
            ),
        }],
    )
    .unwrap();
    assert!(matches!(
        Engine::new(&computed, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        Engine::new(&project(project(union, &[1]), &[10]), limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn simultaneous_role_swap_cancels_and_output_limit_retry_is_atomic() {
    let s = schema(false);
    let union = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let plan = project(union, &[1]);
    let row = |k, v| Row::new(&s, vec![Value::BigInt(k), Value::BigInt(v)]).unwrap();
    let a = row(1, 10);
    let b = row(1, 20);
    let c = row(2, 30);
    let mut lim = limits();
    lim.output_rows = 1;
    let mut engine = Engine::new(&plan, lim).unwrap();
    let empty = vec![];
    assert_eq!(
        engine
            .apply_sources(
                Epoch(0),
                &[
                    (RelationId(1), &vec![(a.clone(), 1)]),
                    (RelationId(2), &empty)
                ]
            )
            .unwrap()
            .len(),
        1
    );
    assert!(
        engine
            .apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(a.clone(), -1)]),
                    (RelationId(2), &vec![(b.clone(), 1)])
                ]
            )
            .unwrap()
            .is_empty()
    );
    let before = engine.output().to_vec();
    assert_eq!(
        engine.apply_sources(
            Epoch(2),
            &[
                (RelationId(1), &vec![(c.clone(), 1)]),
                (RelationId(2), &vec![(b.clone(), -1)])
            ]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(engine.output(), before);
    assert_eq!(
        engine.apply_sources(
            Epoch(2),
            &[(RelationId(1), &vec![(c, -1)]), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let out = engine
        .apply_sources(
            Epoch(2),
            &[(RelationId(1), &empty), (RelationId(2), &vec![(b, -1)])],
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].0.values(), &[Value::BigInt(1)]);
    assert_eq!(out[0].1, -1);
}
