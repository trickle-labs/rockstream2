//! A distinct-source join with identity-preserving computed input columns.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;
fn schema(id: u64) -> Schema {
    Schema::new(
        [id, id + 1]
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
fn row(s: &Schema, key: i64, value: Option<i64>) -> Row {
    Row::new(
        s,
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
fn projected(relation: u64, original: u64, alias: u64) -> Plan {
    Plan::project(
        Plan::source(RelationId(relation), schema(original)),
        vec![
            Projection {
                id: FieldId(alias),
                name: "k".into(),
                expr: Expr::Column(FieldId(original)),
            },
            Projection {
                id: FieldId(alias + 1),
                name: "v".into(),
                expr: Expr::Column(FieldId(original + 1)),
            },
            Projection {
                id: FieldId(alias + 2),
                name: "plus".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(original + 1))),
                    Box::new(lit(1)),
                ),
            },
            Projection {
                id: FieldId(alias + 3),
                name: "positive".into(),
                expr: Expr::Greater(
                    Box::new(Expr::Column(FieldId(original + 1))),
                    Box::new(lit(0)),
                ),
            },
        ],
    )
    .unwrap()
}
fn plan() -> Plan {
    Plan::inner_join(
        projected(1, 1, 11),
        projected(2, 3, 21),
        vec![(FieldId(11), FieldId(21))],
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
fn add(b: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn computed_columns_preserve_original_identity_and_match_reference_cuts() {
    let p = plan();
    let (ls, rs) = (schema(1), schema(3));
    let (a, other, null, b) = (
        row(&ls, 1, Some(2)),
        row(&ls, 1, Some(-1)),
        row(&ls, 1, None),
        row(&rs, 1, Some(3)),
    );
    let expected_row = |v: Option<i64>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(1),
                v.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, |x| Value::BigInt(x + 1)),
                v.map_or(Value::Null, |x| Value::Boolean(x > 0)),
                Value::BigInt(1),
                Value::BigInt(3),
                Value::BigInt(4),
                Value::Boolean(true),
            ],
        )
        .unwrap()
    };
    let cuts = [
        (
            vec![(a.clone(), 2), (other.clone(), 1), (null.clone(), 1)],
            vec![(b.clone(), 3)],
            vec![
                (expected_row(Some(2)), 6),
                (expected_row(Some(-1)), 3),
                (expected_row(None), 3),
            ],
        ),
        (
            vec![(a.clone(), -1), (other.clone(), -1)],
            vec![(b.clone(), -1)],
            vec![(expected_row(Some(2)), 2), (expected_row(None), 2)],
        ),
        (vec![(a, -1), (null, -1)], vec![(b, -2)], vec![]),
    ];
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let (mut left, mut right, mut actual) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for (epoch, (lc, rc, wanted)) in cuts.into_iter().enumerate() {
        add(&mut actual, e.apply(Epoch(epoch as u64), &lc, &rc).unwrap());
        add(&mut left, &lc);
        add(&mut right, &rc);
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
        assert_eq!(actual, wanted.into_iter().collect());
        assert_eq!(
            evaluate(
                &p,
                &sources,
                ReferenceLimits {
                    rows: 10_000,
                    bytes: 10_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            actual
        );
    }
    assert_eq!(
        e.apply(Epoch(3), &vec![(other, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert!(e.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
}
#[test]
fn unmatched_expression_error_and_state_exhaustion_are_atomic() {
    let p = plan();
    let (ls, rs) = (schema(1), schema(3));
    let bad = row(&ls, 99, Some(i64::MAX));
    let a = row(&ls, 1, Some(2));
    let b = row(&rs, 1, Some(3));
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert!(
        e.apply(
            Epoch(0),
            &vec![(bad.clone(), 0), (bad.clone(), 1), (bad.clone(), -1)],
            &vec![]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(bad, 1)], &vec![(b.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
            .unwrap()
            .len(),
        1
    );
    let mut bound = limits();
    bound.state_rows = 1;
    let mut e = JoinEngine::new(&p, bound).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}
#[test]
fn computed_keys_and_nested_filters_are_admitted_but_self_joins_are_not() {
    let left = projected(1, 1, 11);
    let right = projected(2, 3, 21);
    let key = Plan::inner_join(
        left.clone(),
        right.clone(),
        vec![(FieldId(13), FieldId(23))],
    )
    .unwrap();
    let l = row(&schema(1), 7, Some(4));
    let r = row(&schema(3), 8, Some(4));
    let expected = Row::new(
        key.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(4),
            Value::BigInt(5),
            Value::Boolean(true),
            Value::BigInt(8),
            Value::BigInt(4),
            Value::BigInt(5),
            Value::Boolean(true),
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(&key, limits()).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), &vec![(l, 2)], &vec![(r, 3)])
            .unwrap(),
        &[(expected, 6)]
    );
    let filter = Plan::filter(
        left.clone(),
        Expr::Greater(Box::new(Expr::Column(FieldId(13))), Box::new(lit(0))),
    )
    .unwrap();
    let filter = Plan::filter(
        filter,
        Expr::Greater(Box::new(Expr::Column(FieldId(13))), Box::new(lit(0))),
    )
    .unwrap();
    let join = Plan::inner_join(filter, right.clone(), vec![(FieldId(11), FieldId(21))]).unwrap();
    let expected = Row::new(
        join.schema(),
        vec![
            Value::BigInt(7),
            Value::BigInt(4),
            Value::BigInt(5),
            Value::Boolean(true),
            Value::BigInt(7),
            Value::BigInt(4),
            Value::BigInt(5),
            Value::Boolean(true),
        ],
    )
    .unwrap();
    let mut nested = JoinEngine::new(&join, limits()).unwrap();
    assert_eq!(
        nested
            .apply(
                Epoch(0),
                &vec![(row(&schema(1), 7, Some(4)), 2)],
                &vec![(row(&schema(3), 7, Some(4)), 3)]
            )
            .unwrap(),
        &[(expected, 6)]
    );
    let other = projected(1, 1, 21);
    let same = Plan::inner_join(left.clone(), other, vec![(FieldId(11), FieldId(21))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&same, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn appended_literal_backing_is_admitted_before_engine_construction() {
    let input = Plan::source(RelationId(1), schema(1));
    let p = Plan::project(
        input,
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(13),
                name: "constant".into(),
                expr: Expr::Literal {
                    value: Value::Text("x".repeat(200_000)),
                    data_type: LogicalType::BinaryUtf8V1,
                },
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(
        p,
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let mut bound = limits();
    bound.bytes = 100_000;
    assert!(matches!(
        JoinEngine::new(&join, bound),
        Err(Error::ByteLimit)
    ));
    assert!(JoinEngine::new(&join, limits()).is_ok());
}

#[test]
fn appended_work_and_bytes_are_bounded_and_retryable() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan();
        let base = Plan::inner_join(
            Plan::source(RelationId(1), schema(1)),
            Plan::source(RelationId(2), schema(3)),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap();
        let a = row(&schema(1), 1, Some(2));
        let b = row(&schema(3), 1, Some(3));
        for bytes in [false, true] {
            let mut bound = limits();
            if bytes {
                bound.bytes = 10_000;
            } else {
                // Find the exact base-plan admission boundary, so this
                // contrast remains meaningful when real probe work is removed.
                let mut lo = 0;
                let mut hi = bound.work;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut probe = bound;
                    probe.work = mid;
                    let admitted = JoinEngine::new(&base, probe).is_ok_and(|mut engine| {
                        engine
                            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                            .is_ok()
                    });
                    if admitted {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                bound.work = lo;
            }
            let mut direct = JoinEngine::new(&base, bound).unwrap();
            assert_eq!(
                direct
                    .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)])
                    .unwrap()
                    .len(),
                1
            );
            let mut appended = JoinEngine::new(&p, bound).unwrap();
            let error = if bytes {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(
                appended.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)]),
                Err(error)
            );
            assert_eq!(appended.epoch(), Epoch(0));
            assert!(
                appended
                    .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn unmatched_right_expression_error_rejects_both_inputs() {
    let p = plan();
    let a = row(&schema(1), 1, Some(2));
    let bad = row(&schema(3), 99, Some(i64::MAX));
    let b = row(&schema(3), 1, Some(3));
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![(b, 1)])
            .unwrap()
            .len(),
        1
    );
}
