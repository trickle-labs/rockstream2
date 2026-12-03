use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;

fn schema(start: u64) -> Schema {
    Schema::new(
        (start..start + 2)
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
fn row(s: &Schema, k: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(k), v.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn col(id: u64) -> Expr {
    Expr::Column(FieldId(id))
}
fn plus(id: u64) -> Expr {
    Expr::Add(
        Box::new(col(id)),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    )
}
fn no() -> Expr {
    Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    }
}
fn project(input: Plan, expr: Expr) -> Plan {
    Plan::project(
        input,
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: col(1),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr,
            },
        ],
    )
    .unwrap()
}
fn join() -> Plan {
    Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
fn count(input: Plan, grouped: bool, expr: Option<Expr>) -> Plan {
    Plan::count(
        input,
        if grouped { vec![FieldId(11)] } else { vec![] },
        expr,
        FieldId(20),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 1024,
        output_rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 10_000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn eval(
    p: &Plan,
    l: Vec<(Row, i64)>,
    r: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
        refs(),
    )
}
fn out(p: &Plan, group: Option<i64>, n: i64) -> Row {
    let mut v = Vec::new();
    if let Some(g) = group {
        v.push(Value::BigInt(g));
    }
    v.push(Value::BigInt(n));
    Row::new(p.schema(), v).unwrap()
}
fn add(b: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (r, w) in delta {
        *b.entry(r.clone()).or_default() += *w;
    }
    b.retain(|_, w| *w != 0);
}

#[test]
fn collision_and_retraction() {
    let p = count(project(join(), col(4)), true, Some(plus(12)));
    let (ls, rs) = (schema(1), schema(3));
    let (a, b, y) = (
        row(&ls, 1, Some(1)),
        row(&ls, 1, Some(2)),
        row(&rs, 1, Some(10)),
    );
    let expected = BTreeMap::from([(out(&p, Some(1), 5), 1)]);
    assert_eq!(
        eval(
            &p,
            vec![(a.clone(), 2), (b.clone(), 3)],
            vec![(y.clone(), 1)]
        ),
        Ok(expected.clone())
    );
    let mut e = JoinCountEngine::new(&p, limits()).expect("constructor collision");
    let mut bag = BTreeMap::new();
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 2), (b.clone(), 3)],
            &vec![(y.clone(), 1)],
        )
        .unwrap(),
    );
    assert_eq!(bag, expected);
    assert!(
        e.apply(Epoch(1), &vec![(a, -2), (b, 2)], &vec![])
            .unwrap()
            .is_empty()
    );
    add(
        &mut bag,
        e.apply(Epoch(2), &vec![], &vec![(y, -1)]).unwrap(),
    );
    assert!(bag.is_empty());
}
#[test]
fn wide_null_and_star() {
    let input = project(join(), col(4));
    let p = count(input.clone(), true, Some(col(12)));
    let star = count(input, true, None);
    let (ls, rs) = (schema(1), schema(3));
    let m = i64::MAX;
    let l: Vec<_> = (1..=3).map(|v| (row(&ls, 1, Some(v)), m)).collect();
    let r = vec![(row(&rs, 1, None), m)];
    let expected = BTreeMap::from([(out(&p, Some(1), 0), 1)]);
    assert_eq!(eval(&p, l.clone(), r.clone()), Ok(expected.clone()));
    assert_eq!(
        eval(&star, l.clone(), r.clone()),
        Err(EvaluationError::Overflow)
    );
    let mut e = JoinCountEngine::new(&p, limits()).expect("constructor wide null");
    let mut bag = BTreeMap::new();
    add(&mut bag, e.apply(Epoch(0), &l, &r).unwrap());
    assert_eq!(bag, expected);
    let mut s = JoinCountEngine::new(&star, limits()).expect("constructor wide star");
    assert_eq!(s.apply(Epoch(0), &l, &r), Err(Error::Overflow));
    assert_eq!(s.epoch(), Epoch(0));
}
#[test]
fn cancellation_and_retry() {
    let p = count(project(join(), col(4)), false, Some(plus(12)));
    let (ls, rs) = (schema(1), schema(3));
    let a = row(&ls, 1, Some(7));
    let bad = row(&rs, 1, Some(i64::MAX));
    let good = row(&rs, 1, Some(2));
    let zero = out(&p, None, 0);
    assert_eq!(
        eval(&p, vec![(a.clone(), 1)], vec![]),
        Ok(BTreeMap::from([(zero.clone(), 1)]))
    );
    assert_eq!(
        eval(&p, vec![], vec![(bad.clone(), 1)]),
        Ok(BTreeMap::from([(zero.clone(), 1)]))
    );
    let mut e = JoinCountEngine::new(&p, limits()).expect("constructor cancellation");
    assert!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(bad.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    let old = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(2), &vec![(a.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), old);
    assert_eq!(
        e.apply(Epoch(2), &vec![(a.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(good.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let d = e
        .apply(Epoch(2), &vec![(a.clone(), 1)], &vec![(bad, -1), (good, 1)])
        .unwrap()
        .to_vec();
    assert_eq!(d, vec![(zero, -1), (out(&p, None, 1), 1)]);
}
#[test]
fn projection_and_filter_order() {
    let before = count(
        Plan::filter(project(join(), plus(4)), no()).unwrap(),
        false,
        None,
    );
    let after = count(
        project(Plan::filter(join(), no()).unwrap(), plus(4)),
        false,
        None,
    );
    let (ls, rs) = (schema(1), schema(3));
    let l = vec![(row(&ls, 1, Some(1)), 1)];
    let r = vec![(row(&rs, 1, Some(i64::MAX)), 1)];
    assert_eq!(
        eval(&before, l.clone(), r.clone()),
        Err(EvaluationError::Overflow)
    );
    assert_eq!(
        eval(&after, l.clone(), r.clone()),
        Ok(BTreeMap::from([(out(&after, None, 0), 1)]))
    );
    let mut e =
        JoinCountEngine::new(&before, limits()).expect("constructor filter after fallible project");
    assert_eq!(e.apply(Epoch(0), &l, &r), Err(Error::Overflow));
    assert_eq!(e.epoch(), Epoch(0));
    let mut e =
        JoinCountEngine::new(&after, limits()).expect("constructor filter before fallible project");
    assert!(e.apply(Epoch(0), &l, &r).unwrap().is_empty());
}

#[test]
fn numeric_intermediate_schema_rejected_even_if_projected_away() {
    let n = Plan::project(
        join(),
        vec![Projection {
            id: FieldId(30),
            name: "n".into(),
            expr: Expr::Literal {
                value: Value::Null,
                data_type: LogicalType::Numeric,
            },
        }],
    )
    .unwrap();
    let p = Plan::project(
        n,
        vec![Projection {
            id: FieldId(31),
            name: "v".into(),
            expr: Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            },
        }],
    )
    .unwrap();
    let p = Plan::count(p, vec![], None, FieldId(32), "n".into()).unwrap();
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn fixed_decimal_and_binary_text_stages_collapse_and_retract() {
    use rock_core::decimal::{Decimal, DecimalType};
    let t = DecimalType::new(8, 2).unwrap();
    let ls = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "text".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(5),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let rs = Schema::new(vec![
        Field {
            id: FieldId(3),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "d".into(),
            data_type: LogicalType::Decimal(t),
            nullable: true,
        },
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), ls.clone()),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let stage = Plan::project(
        j,
        vec![
            Projection {
                id: FieldId(10),
                name: "text".into(),
                expr: col(2),
            },
            Projection {
                id: FieldId(11),
                name: "d".into(),
                expr: col(4),
            },
        ],
    )
    .unwrap();
    let p = Plan::count(
        stage,
        vec![FieldId(10)],
        Some(col(11)),
        FieldId(12),
        "n".into(),
    )
    .unwrap();
    let l = |tag| {
        Row::new(
            &ls,
            vec![
                Value::BigInt(1),
                Value::Text("ø".into()),
                Value::BigInt(tag),
            ],
        )
        .unwrap()
    };
    let (a, b) = (l(1), l(2));
    let r = Row::new(
        &rs,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(t, 123).unwrap()),
        ],
    )
    .unwrap();
    let null = Row::new(&rs, vec![Value::BigInt(1), Value::Null]).unwrap();
    let expected = Row::new(p.schema(), vec![Value::Text("ø".into()), Value::BigInt(2)]).unwrap();
    assert_eq!(
        eval(
            &p,
            vec![(a.clone(), 1), (b.clone(), 1)],
            vec![(r.clone(), 1), (null.clone(), 1)]
        ),
        Ok(BTreeMap::from([(expected.clone(), 1)]))
    );
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1), (b.clone(), 1)],
            &vec![(r.clone(), 1), (null, 1)]
        )
        .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(a, -1), (b, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
}

#[test]
fn lossy_input_preimages_feed_ordered_project_without_narrowing() {
    let (ls, rs) = (schema(1), schema(3));
    let m = i64::MAX;
    let physical = Plan::source(RelationId(1), ls.clone());
    let lossy = Plan::project(
        physical,
        vec![Projection {
            id: FieldId(1),
            name: "k".into(),
            expr: col(1),
        }],
    )
    .unwrap();
    let joined = Plan::inner_join(
        lossy,
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let stage = project(joined, col(4));
    let p = count(stage.clone(), true, Some(col(12)));
    let star = count(stage, true, None);
    let left: Vec<_> = (1..=3).map(|v| (row(&ls, 1, Some(v)), m)).collect();
    let right = vec![(row(&rs, 1, None), m)];
    let expected = out(&p, Some(1), 0);
    assert_eq!(
        eval(&p, left.clone(), right.clone()),
        Ok(BTreeMap::from([(expected.clone(), 1)]))
    );
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &left, &right).unwrap(),
        &[(expected.clone(), 1)]
    );
    assert!(
        e.apply(Epoch(1), &vec![(left[0].0.clone(), -m)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(left[0].0.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(2), &vec![], &vec![(right[0].0.clone(), -m)])
            .unwrap()
            .iter()
            .any(|(r, w)| r == &expected && *w == -1)
    );
    let mut overflow = JoinCountEngine::new(&star, limits()).unwrap();
    assert_eq!(
        overflow.apply(Epoch(0), &left, &right),
        Err(Error::Overflow)
    );
    assert_eq!(overflow.epoch(), Epoch(0));
}

#[test]
fn self_aliases_share_one_physical_batch_through_postjoin_project() {
    let s = schema(1);
    let source = Plan::source(RelationId(1), s.clone());
    let right = Plan::project(
        source.clone(),
        vec![
            Projection {
                id: FieldId(3),
                name: "k".into(),
                expr: col(1),
            },
            Projection {
                id: FieldId(4),
                name: "v".into(),
                expr: col(2),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(source, right, vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = count(project(j, col(4)), true, Some(col(12)));
    let a = row(&s, 1, Some(1));
    let b = row(&s, 1, Some(2));
    let expected = BTreeMap::from([(out(&p, Some(1), 4), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a.clone(), 1), (b.clone(), 1)])]),
            refs()
        ),
        Ok(expected.clone())
    );
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(
        &mut bag,
        e.apply_self(Epoch(0), &vec![(a.clone(), 1), (b, 1)])
            .unwrap(),
    );
    assert_eq!(bag, expected);
    add(&mut bag, e.apply_self(Epoch(1), &vec![(a, -1)]).unwrap());
    assert_eq!(bag, BTreeMap::from([(out(&p, Some(1), 1), 1)]));
}

#[test]
fn staged_union_role_owner_remains_fenced() {
    let l = Plan::source(RelationId(1), schema(1));
    let u = Plan::union_all(l.clone(), l).unwrap();
    let j = Plan::inner_join(
        u,
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = count(project(j, col(4)), true, Some(col(12)));
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn numeric_input_role_intermediate_is_rejected_even_when_removed() {
    let source = Plan::source(RelationId(1), schema(1));
    let with_numeric = Plan::project(
        source,
        vec![
            Projection {
                id: FieldId(1),
                name: "k".into(),
                expr: col(1),
            },
            Projection {
                id: FieldId(2),
                name: "v".into(),
                expr: col(2),
            },
            Projection {
                id: FieldId(5),
                name: "n".into(),
                expr: Expr::Literal {
                    value: Value::Null,
                    data_type: LogicalType::Numeric,
                },
            },
        ],
    )
    .unwrap();
    let removed = Plan::project(
        with_numeric,
        vec![
            Projection {
                id: FieldId(1),
                name: "k".into(),
                expr: col(1),
            },
            Projection {
                id: FieldId(2),
                name: "v".into(),
                expr: col(2),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(
        removed,
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = count(project(j, col(4)), true, Some(col(12)));
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn four_ordered_stages_preserve_empty_epochs() {
    let first = project(join(), col(4));
    let positive = Plan::filter(
        first,
        Expr::Greater(
            Box::new(col(12)),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let second = Plan::project(
        positive,
        vec![
            Projection {
                id: FieldId(21),
                name: "k".into(),
                expr: col(11),
            },
            Projection {
                id: FieldId(22),
                name: "v".into(),
                expr: col(12),
            },
        ],
    )
    .unwrap();
    let last = Plan::filter(
        second,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let p = Plan::count(
        last,
        vec![FieldId(21)],
        Some(col(22)),
        FieldId(23),
        "n".into(),
    )
    .unwrap();
    let l = row(&schema(1), 1, Some(1));
    let r = row(&schema(3), 1, Some(5));
    let expected = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    assert_eq!(
        eval(&p, vec![(l.clone(), 1)], vec![(r.clone(), 1)]),
        Ok(BTreeMap::from([(expected.clone(), 1)]))
    );
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![(r, 1)]).unwrap(),
        &[(expected, 1)]
    );
    assert!(e.apply(Epoch(1), &vec![], &vec![]).unwrap().is_empty());
    assert!(e.apply(Epoch(2), &vec![], &vec![]).unwrap().is_empty());
    assert_eq!(e.epoch(), Epoch(3));
}

#[test]
fn ordered_output_limit_rejects_after_join_and_retries_cleanly() {
    let p = count(project(join(), col(4)), true, Some(col(12)));
    let (ls, rs) = (schema(1), schema(3));
    let a = row(&ls, 1, Some(1));
    let b = row(&ls, 1, Some(2));
    let y = row(&rs, 1, Some(10));
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, bound).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(y.clone(), 1)])
            .unwrap(),
        &[(out(&p, Some(1), 1), 1)]
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), 1)], &vec![]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(b, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let actual = e
        .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![])
        .unwrap()
        .to_vec();
    assert_eq!(actual, vec![(out(&p, Some(1), 1), -1)]);
    let mut clean = JoinCountEngine::new(&p, bound).unwrap();
    clean
        .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(y, 1)])
        .unwrap();
    assert_eq!(
        actual,
        clean.apply(Epoch(1), &vec![(a, -1)], &vec![]).unwrap()
    );
}

#[test]
fn ordered_state_limit_rejection_preserves_both_sources() {
    let p = count(project(join(), col(4)), true, Some(col(12)));
    let (ls, rs) = (schema(1), schema(3));
    let a = row(&ls, 1, Some(1));
    let y = row(&rs, 1, Some(10));
    let b = row(&ls, 2, Some(2));
    let z = row(&rs, 2, Some(20));
    let mut bound = limits();
    bound.state_rows = 5;
    let mut e = JoinCountEngine::new(&p, bound).unwrap();
    e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(y.clone(), 1)])
        .unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), 1)], &vec![(z.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(b, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(z, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let actual = e
        .apply(Epoch(1), &vec![], &vec![(y.clone(), -1)])
        .unwrap()
        .to_vec();
    assert_eq!(actual, vec![(out(&p, Some(1), 1), -1)]);
    let mut clean = JoinCountEngine::new(&p, bound).unwrap();
    clean
        .apply(Epoch(0), &vec![(a, 1)], &vec![(y.clone(), 1)])
        .unwrap();
    assert_eq!(
        actual,
        clean.apply(Epoch(1), &vec![], &vec![(y, -1)]).unwrap()
    );
}

#[test]
fn ordered_calibrated_byte_and_work_failures_preserve_seed_and_retry() {
    let p = count(project(join(), col(4)), true, Some(col(12)));
    let (ls, rs) = (schema(1), schema(3));
    let a = row(&ls, 1, Some(1));
    let y = row(&rs, 1, Some(10));
    let large: Vec<_> = (20..30).map(|i| (row(&rs, 1, Some(i)), 1)).collect();
    for work in [true, false] {
        let high = if work { 1_000_000_000 } else { 100_000_000 };
        let trial = |n| {
            let mut bound = limits();
            if work {
                bound.work = n;
            } else {
                bound.bytes = n;
            }
            let Ok(mut e) = JoinCountEngine::new(&p, bound) else {
                return false;
            };
            if e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(y.clone(), 1)])
                .is_err()
            {
                return false;
            }
            e.apply(Epoch(1), &vec![], &large).is_ok()
        };
        assert!(trial(high));
        let (mut low, mut hi) = (0, high);
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) {
                hi = mid;
            } else {
                low = mid;
            }
        }
        eprintln!(
            "ordered {}: fails {low}, succeeds {hi}",
            if work { "work" } else { "bytes" }
        );
        let mut bound = limits();
        if work {
            bound.work = low;
        } else {
            bound.bytes = low;
        }
        let mut e = JoinCountEngine::new(&p, bound).unwrap();
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(y.clone(), 1)])
            .unwrap();
        let before = e.output().to_vec();
        let expected = if work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(e.apply(Epoch(1), &vec![], &large), Err(expected));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(large[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        let actual = e
            .apply(Epoch(1), &vec![], &vec![(y.clone(), -1)])
            .unwrap()
            .to_vec();
        assert_eq!(actual, vec![(out(&p, Some(1), 1), -1)]);
        let mut clean = JoinCountEngine::new(&p, bound).unwrap();
        clean
            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(y.clone(), 1)])
            .unwrap();
        assert_eq!(
            actual,
            clean
                .apply(Epoch(1), &vec![], &vec![(y.clone(), -1)])
                .unwrap()
        );
    }
}
