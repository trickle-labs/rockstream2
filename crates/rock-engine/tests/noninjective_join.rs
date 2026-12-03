use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType as T, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;
fn f(id: u64, t: T, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            f(1, T::BigInt, false),
            f(2, T::BigInt, false),
            f(3, T::BigInt, true),
            f(4, T::Boolean, true),
        ])
        .unwrap(),
        Schema::new(vec![f(21, T::BigInt, false)]).unwrap(),
    )
}
fn left(s: &Schema, id: i64, v: Option<i64>, flag: Option<bool>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
            flag.map_or(Value::Null, Value::Boolean),
        ],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: T::BigInt,
    }
}
fn role(s: &Schema, early_filter: bool) -> Plan {
    let src = Plan::source(RelationId(1), s.clone());
    let src = if early_filter {
        Plan::filter(src, Expr::Column(FieldId(4))).unwrap()
    } else {
        src
    };
    let p = Plan::project(
        src,
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "vplus".into(),
                expr: Expr::Add(Box::new(Expr::Column(FieldId(3))), Box::new(lit(1))),
            },
        ],
    )
    .unwrap();
    if early_filter {
        Plan::filter(
            p,
            Expr::Greater(Box::new(Expr::Column(FieldId(12))), Box::new(lit(0))),
        )
        .unwrap()
    } else {
        Plan::filter(
            p,
            Expr::Literal {
                value: Value::Boolean(false),
                data_type: T::Boolean,
            },
        )
        .unwrap()
    }
}
fn join(l: Plan, r: &Schema) -> Plan {
    Plan::inner_join(
        l,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap()
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
#[test]
fn raw_preimages_collide_but_reference_keeps_correct_complete_cuts() {
    let (l, r) = schemas();
    let p = join(role(&l, true), &r);
    let a = left(&l, 10, Some(2), Some(true));
    let b = left(&l, 11, Some(2), Some(true));
    let hidden = left(&l, 12, Some(i64::MAX), Some(false));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let out = Row::new(
        p.schema(),
        vec![Value::BigInt(7), Value::BigInt(3), Value::BigInt(7)],
    )
    .unwrap();
    for (ls, rs, w) in [
        (vec![], vec![], 0),
        (
            vec![(a.clone(), 1), (b.clone(), 1), (hidden.clone(), 1)],
            vec![(y.clone(), 2)],
            4,
        ),
        (
            vec![(b.clone(), 1), (hidden.clone(), 1)],
            vec![(y.clone(), 1)],
            1,
        ),
        (vec![(hidden.clone(), 1)], vec![(y.clone(), 1)], 0),
    ] {
        let got = evaluate(
            &p,
            &Sources::from([(RelationId(1), ls), (RelationId(2), rs)]),
            refs(),
        )
        .unwrap();
        let expected = if w == 0 {
            BTreeMap::new()
        } else {
            BTreeMap::from([(out.clone(), w)])
        };
        assert_eq!(got, expected);
    }
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let mut engine = JoinEngine::new(&p, limits).unwrap();
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 1), (hidden.clone(), 1)],
                &vec![(y.clone(), 2)]
            )
            .unwrap(),
        &[(out.clone(), 4)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(y.clone(), -1)])
            .unwrap(),
        &[(out.clone(), -3)]
    );
    assert_eq!(
        engine.apply(Epoch(2), &vec![(a, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(
        engine.apply(Epoch(2), &vec![(b, -1)], &vec![]).unwrap(),
        &[(out, -1)]
    );
}
#[test]
fn later_false_filter_cannot_mask_earlier_unmatched_projection_error() {
    let (l, r) = schemas();
    let p = join(role(&l, false), &r);
    let bad = left(&l, 12, Some(i64::MAX), Some(false));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(bad, 1)]), (RelationId(2), vec![])]),
            refs()
        ),
        Err(EvaluationError::Overflow)
    );
}
