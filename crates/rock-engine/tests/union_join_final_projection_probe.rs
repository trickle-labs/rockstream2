use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Limits, UnionJoinEngine};
fn f(id: u64) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    }
}
fn projection(input: Plan, id: u64, from: u64) -> Plan {
    Plan::project(
        input,
        vec![Projection {
            id: FieldId(id),
            name: format!("p{id}"),
            expr: Expr::Column(FieldId(from)),
        }],
    )
    .unwrap()
}
fn lim() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn projected_repeated_source_collides_and_retracts() {
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let src = Plan::source(RelationId(1), s.clone());
    let branch = projection(src.clone(), 10, 1);
    let union = Plan::union_all(branch.clone(), branch).unwrap();
    let right = projection(src, 20, 1);
    let j = Plan::inner_join(union, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = projection(j, 30, 10);
    let mut e = UnionJoinEngine::new(&p, lim()).unwrap();
    let a = Row::new(&s, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let b = Row::new(&s, vec![Value::BigInt(7), Value::BigInt(2)]).unwrap();
    let d = e
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &vec![(a.clone(), 1), (b.clone(), 1)])],
        )
        .unwrap();
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].0.values(), &[Value::BigInt(7)]);
    assert_eq!(d[0].1, 8);
    let d = e
        .apply_sources(Epoch(1), &[(RelationId(1), &vec![(a, -1), (b, -1)])])
        .unwrap();
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].1, -8);
}

#[test]
fn distinct_source_wide_collision_overflow_retry_and_cancellation() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_engine::Error;
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let cols = |p: Plan, a, b| {
        Plan::project(
            p,
            vec![
                Projection {
                    id: FieldId(a),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(b),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let r = Plan::source(RelationId(1), s.clone());
    let other = Plan::source(RelationId(2), s.clone());
    let u = Plan::union_all(cols(r.clone(), 10, 11), cols(other, 10, 11)).unwrap();
    let j = Plan::inner_join(u, cols(r, 20, 21), vec![(FieldId(10), FieldId(20))]).unwrap();
    let p = projection(j, 30, 10);
    let row = |id| Row::new(&s, vec![Value::BigInt(7), Value::BigInt(id)]).unwrap();
    let base = row(1);
    let a = row(2);
    let b = row(3);
    let mut e = UnionJoinEngine::new(&p, lim()).unwrap();
    let empty = vec![];
    let first = e
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(base.clone(), 1)]),
                (RelationId(2), &empty),
            ],
        )
        .unwrap()
        .to_vec();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].1, 1);
    let before = e.output().to_vec();
    let too_big = vec![(a.clone(), i64::MAX)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &too_big)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &empty),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let add = vec![(a.clone(), i64::MAX - 1)];
    let delta = e
        .apply_sources(Epoch(1), &[(RelationId(1), &empty), (RelationId(2), &add)])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].1, i64::MAX - 1);
    let refs = evaluate(
        &p,
        &Sources::from([
            (RelationId(1), vec![(base.clone(), 1)]),
            (RelationId(2), add),
        ]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(*refs.values().next().unwrap(), i64::MAX);
    let swap = vec![(a.clone(), -(i64::MAX - 1)), (b.clone(), i64::MAX - 1)];
    assert!(
        e.apply_sources(Epoch(2), &[(RelationId(1), &empty), (RelationId(2), &swap)])
            .unwrap()
            .is_empty()
    );
    let out = e
        .apply_sources(
            Epoch(3),
            &[
                (RelationId(1), &vec![(base, -1)]),
                (RelationId(2), &vec![(b, -(i64::MAX - 1))]),
            ],
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1, -i64::MAX);
}

#[test]
fn final_filter_computed_and_nested_projection_stay_fenced() {
    use rock_engine::Error;
    let s = Schema::new(vec![f(1), f(2)]).unwrap();
    let src = Plan::source(RelationId(1), s);
    let left = projection(src.clone(), 10, 1);
    let union = Plan::union_all(left.clone(), left).unwrap();
    let right = projection(src, 20, 1);
    let j = Plan::inner_join(union, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    let computed = Plan::project(
        j.clone(),
        vec![Projection {
            id: FieldId(30),
            name: "n".into(),
            expr: Expr::Add(
                Box::new(Expr::Column(FieldId(10))),
                Box::new(Expr::Column(FieldId(20))),
            ),
        }],
    )
    .unwrap();
    assert!(matches!(
        UnionJoinEngine::new(&computed, lim()),
        Err(Error::UnsupportedPlan)
    ));
    let twice = projection(projection(j.clone(), 30, 10), 40, 30);
    assert!(matches!(
        UnionJoinEngine::new(&twice, lim()),
        Err(Error::UnsupportedPlan)
    ));
    let pred = Plan::filter(
        j,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert!(matches!(
        UnionJoinEngine::new(&pred, lim()),
        Err(Error::UnsupportedPlan)
    ));
}
