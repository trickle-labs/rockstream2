use rock_algebra::{Expr, Plan, Projection};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
fn field(id: u64) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    }
}
fn bounds() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn pred(v: Value) -> Expr {
    Expr::Literal {
        value: v,
        data_type: LogicalType::Boolean,
    }
}
fn add(input: Plan) -> Plan {
    Plan::project(
        input,
        vec![Projection {
            id: FieldId(3),
            name: "n".into(),
            expr: Expr::Add(
                Box::new(Expr::Column(FieldId(1))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                }),
            ),
        }],
    )
    .unwrap()
}
#[test]
fn post_union_stage_order_masks_only_later_errors() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let source = Plan::source(RelationId(1), s.clone());
    let u = Plan::union_all(source.clone(), source).unwrap();
    let row = Row::new(&s, vec![Value::BigInt(i64::MAX)]).unwrap();
    for v in [Value::Boolean(false), Value::Null] {
        let masked = add(Plan::filter(u.clone(), pred(v.clone())).unwrap());
        let eager = Plan::filter(add(u.clone()), pred(v)).unwrap();
        let mut e = Engine::new(&masked, bounds()).unwrap();
        assert!(
            e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
                .unwrap()
                .is_empty()
        );
        let mut e = Engine::new(&eager, bounds()).unwrap();
        assert_eq!(
            e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(e.epoch(), Epoch(0));
    }
}
#[test]
fn wide_invisible_and_visible_union_and_canceling_physical_swap() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let u = Plan::union_all(r, t).unwrap();
    let a = Row::new(&s, vec![Value::BigInt(1)]).unwrap();
    let hidden = Plan::filter(u.clone(), pred(Value::Boolean(false))).unwrap();
    let mut e = Engine::new(&hidden, bounds()).unwrap();
    assert!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -i64::MAX)]),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    let visible = Plan::filter(u.clone(), pred(Value::Boolean(true))).unwrap();
    let mut e = Engine::new(&visible, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    for (r, s) in [
        (vec![(a.clone(), -1)], vec![]),
        (vec![], vec![(a.clone(), -1)]),
    ] {
        assert_eq!(
            e.apply_sources(Epoch(0), &[(RelationId(1), &r), (RelationId(2), &s)]),
            Err(Error::InvalidMultiplicity)
        );
    }
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), i64::MAX - 1)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap(),
        &[(a.clone(), i64::MAX)]
    );
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -(i64::MAX - 1))]),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        )
        .unwrap(),
        &[(a.clone(), -i64::MAX)]
    );
    let mut e = Engine::new(&visible, bounds()).unwrap();
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), 1)]),
                (RelationId(2), &empty)
            ]
        )
        .unwrap(),
        &[(a.clone(), 1)]
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -1)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[
                (RelationId(1), &empty),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        )
        .unwrap(),
        &[(a, -1)]
    );
}

#[test]
fn valid_transfer_cancels_after_projection() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let p = add(Plan::filter(Plan::union_all(r, t).unwrap(), pred(Value::Boolean(true))).unwrap());
    let row = |v| Row::new(&s, vec![Value::BigInt(v)]).unwrap();
    let a = row(3);
    let phantom = row(9);
    let empty = vec![];
    let mut e = Engine::new(&p, bounds()).unwrap();
    let result = Row::new(p.schema(), vec![Value::BigInt(4)]).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(a.clone(), 1)]),
                (RelationId(2), &empty)
            ]
        )
        .unwrap(),
        &[(result.clone(), 1)]
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(phantom.clone(), 1)]),
                (RelationId(2), &vec![(a.clone(), -1)])
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(phantom, -1)]),
                (RelationId(2), &empty)
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(a.clone(), -1)]),
                (RelationId(2), &vec![(a.clone(), 1)])
            ]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply_sources(
            Epoch(2),
            &[(RelationId(1), &empty), (RelationId(2), &vec![(a, -1)])]
        )
        .unwrap(),
        &[(result, -1)]
    );
}
#[test]
fn repeated_physical_role_uses_one_batch_and_validates_retractions() {
    let s = Schema::new(vec![field(1)]).unwrap();
    let src = Plan::source(RelationId(1), s.clone());
    let p = Plan::filter(
        Plan::union_all(src.clone(), src).unwrap(),
        pred(Value::Boolean(true)),
    )
    .unwrap();
    let row = Row::new(&s, vec![Value::BigInt(2)]).unwrap();
    let mut e = Engine::new(&p, bounds()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row.clone(), 2)])
            .unwrap(),
        &[(row.clone(), 4)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row.clone(), -1)])
            .unwrap(),
        &[(row.clone(), -2)]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(row.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(row.clone(), -1)])
            .unwrap(),
        &[(row, -2)]
    );
}

#[test]
fn staged_union_fences_numeric_physical_input_and_union_count() {
    use rock_engine::UnionCountEngine;
    let s = Schema::new(vec![
        field(1),
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: true,
        },
    ])
    .unwrap();
    let src = Plan::source(RelationId(1), s);
    let role = Plan::project(
        src,
        vec![Projection {
            id: FieldId(10),
            name: "x".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let u = Plan::union_all(role.clone(), role).unwrap();
    let fast = Plan::project(
        u.clone(),
        vec![Projection {
            id: FieldId(11),
            name: "x".into(),
            expr: Expr::Column(FieldId(10)),
        }],
    )
    .unwrap();
    assert!(Engine::new(&fast, bounds()).is_ok());
    let staged = Plan::filter(u, pred(Value::Boolean(true))).unwrap();
    assert!(matches!(
        Engine::new(&staged, bounds()),
        Err(Error::UnsupportedPlan)
    ));
    let count = Plan::count(staged, vec![], None, FieldId(12), "n".into()).unwrap();
    assert!(matches!(
        UnionCountEngine::new(&count, bounds()),
        Err(Error::UnsupportedPlan)
    ));
}
