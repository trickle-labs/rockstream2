//! Independent snapshots and complete public UNION -> JOIN -> COUNT epochs.
use rock_algebra::{
    EvaluationError, Expr, Node, Plan, Projection, ReferenceLimits, Sources, evaluate,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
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
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, id: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn role(rel: u64, s: &Schema, k: u64, v: u64) -> Plan {
    Plan::project(
        Plan::source(RelationId(rel), s.clone()),
        vec![
            Projection {
                id: FieldId(k),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(v),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap()
}
fn plan(
    r: &Schema,
    s: &Schema,
    second_r: bool,
    right_r: bool,
    expr: Option<Expr>,
    grouped: bool,
) -> Plan {
    let l = role(1, r, 11, 12);
    let b = if second_r {
        role(1, r, 21, 22)
    } else {
        role(2, s, 21, 22)
    };
    let union = Plan::union_all(l, b).unwrap();
    let right = if right_r {
        role(1, r, 31, 32)
    } else {
        role(2, s, 31, 32)
    };
    let j = Plan::inner_join(union, right, vec![(FieldId(11), FieldId(31))]).unwrap();
    Plan::count(
        j,
        if grouped { vec![FieldId(11)] } else { vec![] },
        expr,
        FieldId(40),
        "n".into(),
    )
    .unwrap()
}
fn snap(
    p: &Plan,
    r: Vec<(Row, i64)>,
    s: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), r), (RelationId(2), s)]),
        ReferenceLimits {
            rows: 10000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
}
fn bounds() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn join(r: &Schema, s: &Schema, repeated: bool, right_r: bool) -> Plan {
    let p = plan(r, s, repeated, right_r, None, false);
    let Node::Count { input, .. } = p.node() else {
        unreachable!()
    };
    (**input).clone()
}
fn literal(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn post(p: Plan, bad: bool) -> Plan {
    Plan::project(
        p,
        vec![
            Projection {
                id: FieldId(51),
                name: "k".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(52),
                name: "v".into(),
                expr: if bad {
                    Expr::Add(Box::new(Expr::Column(FieldId(12))), Box::new(literal(1)))
                } else {
                    Expr::Column(FieldId(12))
                },
            },
        ],
    )
    .unwrap()
}
fn result(p: &Plan, n: i64) -> Row {
    Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(n)]).unwrap()
}
fn counted(p: Plan, expr: Option<Expr>) -> Plan {
    Plan::count(p, vec![FieldId(51)], expr, FieldId(60), "n".into()).unwrap()
}
fn accumulate(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += *w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn staged_and_unstaged_union_are_admitted() {
    let (r, s) = (schema(true), schema(true));
    let original = plan(&r, &s, false, true, None, true);
    assert!(JoinCountEngine::new(&original, bounds()).is_ok());
    let staged = counted(post(join(&r, &s, false, true), false), None);
    assert!(JoinCountEngine::new(&staged, bounds()).is_ok());
}
#[test]
fn distinct_branches_shared_right_collision_retry_and_drain() {
    let (r, s) = (schema(true), schema(true));
    let p = counted(
        post(join(&r, &s, false, true), false),
        Some(Expr::Column(FieldId(52))),
    );
    let a = row(&r, 1, Some(1));
    let b = row(&s, 2, Some(1));
    assert_eq!(snap(&p, vec![], vec![]), Ok(BTreeMap::new()));
    let want = BTreeMap::from([(result(&p, 6), 1)]);
    assert_eq!(
        snap(&p, vec![(a.clone(), 2)], vec![(b.clone(), 1)]),
        Ok(want.clone())
    );
    let mut e = JoinCountEngine::new(&p, bounds()).expect("staged role constructor");
    let mut actual = BTreeMap::new();
    let aa = vec![(a.clone(), 2)];
    let bb = vec![(b.clone(), 1)];
    accumulate(
        &mut actual,
        e.apply_sources(Epoch(0), &[(RelationId(1), &aa), (RelationId(2), &bb)])
            .unwrap(),
    );
    assert_eq!(actual, want);
    let invalid = vec![(b.clone(), -2)];
    let empty = vec![];
    let before = e.output().to_vec();
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let rem = vec![(a.clone(), -1)];
    accumulate(
        &mut actual,
        e.apply_sources(Epoch(1), &[(RelationId(1), &rem), (RelationId(2), &empty)])
            .unwrap(),
    );
    assert_eq!(actual, BTreeMap::from([(result(&p, 2), 1)]));
    let dr = vec![(a, -1)];
    let ds = vec![(b, -1)];
    accumulate(
        &mut actual,
        e.apply_sources(Epoch(2), &[(RelationId(1), &dr), (RelationId(2), &ds)])
            .unwrap(),
    );
    assert!(actual.is_empty());
}
#[test]
fn repeated_branch_null_support_beyond_i128_and_count_star() {
    let (r, s) = (schema(true), schema(true));
    let j = join(&r, &s, true, false);
    let p = counted(post(j.clone(), false), Some(Expr::Column(FieldId(52))));
    let star = counted(post(j, false), None);
    let m = i64::MAX;
    let left: Vec<_> = (1..=3).map(|id| (row(&r, id, None), m)).collect();
    let right = vec![(row(&s, 1, Some(1)), m)];
    assert_eq!(
        snap(&p, left.clone(), right.clone()),
        Ok(BTreeMap::from([(result(&p, 0), 1)]))
    );
    assert_eq!(
        snap(&star, left.clone(), right.clone()),
        Err(EvaluationError::Overflow)
    );
    let mut e = JoinCountEngine::new(&p, bounds()).expect("staged wide constructor");
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &right)])
            .unwrap(),
        &[(result(&p, 0), 1)]
    );
    let mut e = JoinCountEngine::new(&star, bounds()).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &right)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
}
#[test]
fn stage_order_masks_or_preserves_projection_overflow() {
    let (r, s) = (schema(true), schema(true));
    let j = join(&r, &s, true, false);
    let false_expr = || Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let before = counted(
        Plan::filter(post(j.clone(), true), false_expr()).unwrap(),
        None,
    );
    let after = counted(post(Plan::filter(j, false_expr()).unwrap(), true), None);
    let l = vec![(row(&r, 1, Some(i64::MAX)), 1)];
    let rr = vec![(row(&s, 1, Some(1)), 1)];
    assert_eq!(
        snap(&before, l.clone(), rr.clone()),
        Err(EvaluationError::Overflow)
    );
    assert_eq!(snap(&after, l.clone(), rr.clone()), Ok(BTreeMap::new()));
    let mut e = JoinCountEngine::new(&before, bounds()).expect("staged order constructor");
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &l), (RelationId(2), &rr)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let bad_remove = vec![(l[0].0.clone(), -1)];
    let right_remove = vec![(rr[0].0.clone(), -1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &bad_remove), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &empty), (RelationId(2), &right_remove)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let safe = vec![(row(&r, 1, Some(1)), 1)];
    assert!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &safe), (RelationId(2), &rr)])
            .unwrap()
            .is_empty()
    );
    let mut e = JoinCountEngine::new(&after, bounds()).unwrap();
    assert!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &l), (RelationId(2), &rr)])
            .unwrap()
            .is_empty()
    );
}
fn numeric_role(p: Plan, key: u64, value: u64) -> Plan {
    let add = Plan::project(
        p,
        vec![
            Projection {
                id: FieldId(key),
                name: "k".into(),
                expr: Expr::Column(FieldId(key)),
            },
            Projection {
                id: FieldId(value),
                name: "v".into(),
                expr: Expr::Column(FieldId(value)),
            },
            Projection {
                id: FieldId(99),
                name: "n".into(),
                expr: Expr::Literal {
                    value: Value::Null,
                    data_type: LogicalType::Numeric,
                },
            },
        ],
    )
    .unwrap();
    Plan::project(
        add,
        vec![
            Projection {
                id: FieldId(key),
                name: "k".into(),
                expr: Expr::Column(FieldId(key)),
            },
            Projection {
                id: FieldId(value),
                name: "v".into(),
                expr: Expr::Column(FieldId(value)),
            },
        ],
    )
    .unwrap()
}
#[test]
fn hidden_numeric_in_each_role_is_fenced_without_panic() {
    let (r, s) = (schema(true), schema(true));
    for which in 0..3 {
        let a = role(1, &r, 11, 12);
        let b = role(2, &s, 21, 22);
        let c = role(1, &r, 31, 32);
        let a = if which == 0 {
            numeric_role(a, 11, 12)
        } else {
            a
        };
        let b = if which == 1 {
            numeric_role(b, 21, 22)
        } else {
            b
        };
        let c = if which == 2 {
            numeric_role(c, 31, 32)
        } else {
            c
        };
        let u = Plan::union_all(a, b).unwrap();
        let j = Plan::inner_join(u, c, vec![(FieldId(11), FieldId(31))]).unwrap();
        let p = counted(post(j, false), None);
        assert!(
            matches!(
                JoinCountEngine::new(&p, bounds()),
                Err(Error::UnsupportedPlan)
            ),
            "role {which}"
        );
    }
}
fn keyrow(s: &Schema, k: i64, id: i64) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(k), Value::BigInt(id), Value::BigInt(1)],
    )
    .unwrap()
}
#[test]
fn unrelated_source_keys_keep_exact_local_update_result() {
    let (r, s) = (schema(true), schema(true));
    let p = counted(post(join(&r, &s, true, false), false), None);
    for n in [1u64, 64] {
        let mut limits = bounds();
        limits.state_rows = 2048;
        let mut e = JoinCountEngine::new(&p, limits).expect("staged locality constructor");
        for i in 0..n {
            let a = vec![(keyrow(&r, i as i64, 1), 1)];
            let b = vec![(keyrow(&s, i as i64, 1), 1)];
            e.apply_sources(Epoch(i), &[(RelationId(1), &a), (RelationId(2), &b)])
                .unwrap();
        }
        let a = vec![(keyrow(&r, 1000, 1), 1)];
        let b = vec![(keyrow(&s, 1000, 1), 1)];
        let expected = Row::new(p.schema(), vec![Value::BigInt(1000), Value::BigInt(2)]).unwrap();
        assert_eq!(
            e.apply_sources(Epoch(n), &[(RelationId(1), &a), (RelationId(2), &b)])
                .unwrap(),
            &[(expected, 1)]
        );
    }
}

#[test]
fn fixed_state_failure_retains_both_sources_and_retries() {
    let (r, s) = (schema(true), schema(true));
    let p = counted(
        post(join(&r, &s, true, false), false),
        Some(Expr::Column(FieldId(52))),
    );
    let a = keyrow(&r, 7, 1);
    let b = keyrow(&s, 7, 1);
    let rejected_r = keyrow(&r, 8, 1);
    let rejected_s = keyrow(&s, 8, 1);
    let mut lim = bounds();
    lim.state_rows = 6;
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    let aa = vec![(a.clone(), 1)];
    let bb = vec![(b.clone(), 1)];
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &aa), (RelationId(2), &bb)])
            .unwrap(),
        &[(result(&p, 2), 1)]
    );
    let before = e.output().to_vec();
    let rr = vec![(rejected_r.clone(), 1)];
    let ss = vec![(rejected_s.clone(), 1)];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &rr), (RelationId(2), &ss)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    let empty = vec![];
    let probe_r = vec![(rejected_r, -1)];
    let probe_s = vec![(rejected_s, -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &probe_r), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &probe_s)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let remove = vec![(b.clone(), -1)];
    let actual = e
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &remove)],
        )
        .unwrap()
        .to_vec();
    assert_eq!(actual, vec![(result(&p, 2), -1)]);
    let mut clean = JoinCountEngine::new(&p, lim).unwrap();
    clean
        .apply_sources(Epoch(0), &[(RelationId(1), &aa), (RelationId(2), &bb)])
        .unwrap();
    assert_eq!(
        actual,
        clean
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &remove)]
            )
            .unwrap()
    );
}

#[test]
fn disappearing_left_and_new_right_do_not_evaluate_phantom_overflow() {
    let (r, s) = (schema(true), schema(true));
    let p = counted(
        post(join(&r, &s, true, false), true),
        Some(Expr::Column(FieldId(52))),
    );
    let bad = row(&r, 1, Some(i64::MAX));
    let right = row(&s, 2, Some(1));
    let empty = vec![];
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let insert = vec![(bad.clone(), 1)];
    assert!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &insert), (RelationId(2), &empty)]
        )
        .unwrap()
        .is_empty()
    );
    let remove = vec![(bad, -1)];
    let add_right = vec![(right, 1)];
    assert!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &remove), (RelationId(2), &add_right)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn output_limit_rolls_back_staged_role_epoch() {
    let (r, s) = (schema(true), schema(true));
    let p = counted(
        post(join(&r, &s, true, false), false),
        Some(Expr::Column(FieldId(52))),
    );
    let a = keyrow(&r, 7, 1);
    let b = keyrow(&s, 7, 1);
    let rejected = keyrow(&s, 7, 2);
    let mut lim = bounds();
    lim.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    let aa = vec![(a.clone(), 1)];
    let bb = vec![(b.clone(), 1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &aa), (RelationId(2), &bb)])
            .unwrap(),
        &[(result(&p, 2), 1)]
    );
    let before = e.output().to_vec();
    let bad = vec![(rejected.clone(), 1)];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &empty), (RelationId(2), &bad)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    let probe = vec![(rejected, -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &probe)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    let remove = vec![(b, -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &remove)]
        )
        .unwrap(),
        &[(result(&p, 2), -1)]
    );
}

#[test]
fn calibrated_work_and_bytes_reject_and_retry() {
    let (r, s) = (schema(true), schema(true));
    let p = counted(
        post(join(&r, &s, true, false), false),
        Some(Expr::Column(FieldId(52))),
    );
    let a = vec![(keyrow(&r, 7, 1), 1)];
    let b = vec![(keyrow(&s, 7, 1), 1)];
    let empty = vec![];
    let large: Vec<_> = (20..30).map(|id| (keyrow(&s, 7, id), 1)).collect();
    for work in [true, false] {
        let high = if work { 1_000_000_000 } else { 100_000_000 };
        let trial = |n| {
            let mut lim = bounds();
            if work {
                lim.work = n;
            } else {
                lim.bytes = n;
            }
            let Ok(mut e) = JoinCountEngine::new(&p, lim) else {
                return false;
            };
            if e.apply_sources(Epoch(0), &[(RelationId(1), &a), (RelationId(2), &b)])
                .is_err()
            {
                return false;
            }
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &large)],
            )
            .is_ok()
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
            "{} failure {low}, success {hi}",
            if work { "work" } else { "bytes" }
        );
        let mut lim = bounds();
        if work {
            lim.work = low;
        } else {
            lim.bytes = low;
        }
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        e.apply_sources(Epoch(0), &[(RelationId(1), &a), (RelationId(2), &b)])
            .unwrap();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &large)]
            ),
            Err(if work {
                Error::WorkLimit
            } else {
                Error::ByteLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        let probe = vec![(large[0].0.clone(), -1)];
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &probe)]
            ),
            Err(Error::InvalidMultiplicity)
        );
        let remove = vec![(b[0].0.clone(), -1)];
        let actual = e
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &remove)],
            )
            .unwrap()
            .to_vec();
        let mut clean = JoinCountEngine::new(&p, lim).unwrap();
        clean
            .apply_sources(Epoch(0), &[(RelationId(1), &a), (RelationId(2), &b)])
            .unwrap();
        assert_eq!(
            actual,
            clean
                .apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &empty), (RelationId(2), &remove)]
                )
                .unwrap()
        );
        assert_eq!(actual, vec![(result(&p, 2), -1)]);
    }
}

#[test]
fn distinct_union_preimages_cancel_before_nonfallible_stage() {
    let (r, s) = (schema(true), schema(true));
    let union = Plan::union_all(role(1, &r, 11, 12), role(2, &s, 21, 22)).unwrap();
    let filtered = Plan::filter(
        Plan::source(RelationId(1), r.clone()),
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal(0))),
    )
    .unwrap();
    let right = Plan::project(
        filtered,
        vec![
            Projection {
                id: FieldId(31),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(32),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(union, right, vec![(FieldId(11), FieldId(31))]).unwrap();
    let p = counted(post(j, false), Some(Expr::Column(FieldId(52))));
    let fixed = row(&r, 1, Some(1));
    let old = row(&r, -1, Some(1));
    let new = row(&s, 2, Some(1));
    let want = BTreeMap::from([(result(&p, 2), 1)]);
    assert_eq!(
        snap(&p, vec![(fixed.clone(), 1), (old.clone(), 1)], vec![]),
        Ok(want.clone())
    );
    assert_eq!(
        snap(&p, vec![(fixed.clone(), 1)], vec![(new.clone(), 1)]),
        Ok(want.clone())
    );
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let first = vec![(fixed, 1), (old.clone(), 1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &first), (RelationId(2), &empty)]
        )
        .unwrap(),
        &[(result(&p, 2), 1)]
    );
    let remove = vec![(old, -1)];
    let insert = vec![(new, 1)];
    assert!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &remove), (RelationId(2), &insert)]
        )
        .unwrap()
        .is_empty()
    );
}
