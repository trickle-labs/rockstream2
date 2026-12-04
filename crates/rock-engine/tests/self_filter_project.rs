//! Self-join role filters composed with positional aliases.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(
        (1..=2)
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
fn row(key: Option<i64>, value: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            key.map_or(Value::Null, Value::BigInt),
            value.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn filtered(input: Plan, value: u64, threshold: i64, offset: i64) -> Plan {
    Plan::filter(
        input,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(value))),
                Box::new(lit(offset)),
            )),
            Box::new(lit(threshold)),
        ),
    )
    .unwrap()
}
fn alias(input: Plan) -> Plan {
    Plan::project(
        input,
        (0..2)
            .map(|n| Projection {
                id: FieldId(11 + n),
                name: format!("alias{n}"),
                expr: Expr::Column(FieldId(1 + n)),
            })
            .collect(),
    )
    .unwrap()
}
fn plan(
    alias_left: bool,
    filter_above: bool,
    different_keys: bool,
    offset: i64,
    both: bool,
) -> Plan {
    let source = Plan::source(RelationId(1), schema());
    let aliased = if filter_above {
        filtered(alias(source.clone()), 12, 0, offset)
    } else {
        alias(filtered(source.clone(), 2, 0, offset))
    };
    let other = if both {
        filtered(source, 2, 1, 0)
    } else {
        source
    };
    let (left, right) = if alias_left {
        (aliased, other)
    } else {
        (other, aliased)
    };
    let lkey = if alias_left { 11 } else { 1 };
    let rkey = if alias_left {
        if different_keys { 2 } else { 1 }
    } else if different_keys {
        12
    } else {
        11
    };
    Plan::inner_join(left, right, vec![(FieldId(lkey), FieldId(rkey))]).unwrap()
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
fn raw_expected(
    p: &Plan,
    source: &BTreeMap<Row, i64>,
    alias_left: bool,
    different_keys: bool,
) -> BTreeMap<Row, i64> {
    let mut out = BTreeMap::new();
    for (a, aw) in source {
        for (b, bw) in source {
            let (ak, av, bk, bv) = (
                &a.values()[0],
                &a.values()[1],
                &b.values()[0],
                &b.values()[1],
            );
            let pass_alias = |v: &Value| matches!(v, Value::BigInt(x) if *x > 0);
            let pass_other = |v: &Value| matches!(v, Value::BigInt(x) if *x > 1);
            let (lp, rp) = if alias_left {
                (pass_alias(av), pass_other(bv))
            } else {
                (pass_other(av), pass_alias(bv))
            };
            let right_key = if different_keys { bv } else { bk };
            if lp && rp && *ak != Value::Null && *right_key != Value::Null && ak == right_key {
                let values = a.values().iter().chain(b.values()).cloned().collect();
                out.insert(Row::new(p.schema(), values).unwrap(), aw * bw);
            }
        }
    }
    out
}
#[test]
fn roles_orders_and_key_modes_match_raw_and_reference_at_each_cut() {
    let (a, b, c, n) = (
        row(Some(1), Some(2)),
        row(Some(2), Some(1)),
        row(Some(1), Some(-1)),
        row(Some(2), None),
    );
    for alias_left in [false, true] {
        for filter_above in [false, true] {
            for different in [false, true] {
                let p = plan(alias_left, filter_above, different, 0, true);
                let mut e = JoinEngine::new(&p, limits()).unwrap();
                let (mut input, mut output) = (BTreeMap::new(), BTreeMap::new());
                let cuts = [
                    vec![
                        (a.clone(), 2),
                        (b.clone(), 1),
                        (c.clone(), 1),
                        (n.clone(), 1),
                    ],
                    vec![(a.clone(), -1), (c.clone(), -1)],
                    vec![(a.clone(), -1), (b.clone(), -1), (n.clone(), -1)],
                ];
                for (epoch, changes) in cuts.into_iter().enumerate() {
                    add(
                        &mut output,
                        e.apply_self(Epoch(epoch as u64), &changes).unwrap(),
                    );
                    add(&mut input, &changes);
                    let raw = raw_expected(&p, &input, alias_left, different);
                    assert_eq!(
                        output, raw,
                        "alias_left={alias_left} filter_above={filter_above} different={different} cut={epoch}"
                    );
                    let sources = Sources::from([(
                        RelationId(1),
                        input.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                    )]);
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
                        raw
                    );
                }
                assert_eq!(
                    e.apply_self(Epoch(3), &vec![(c.clone(), -1)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(3));
                assert!(e.apply_self(Epoch(3), &vec![]).unwrap().is_empty());
            }
        }
    }
}
#[test]
fn unmatched_aliased_role_errors_roll_back_both_arrangements() {
    let bad = row(None, Some(i64::MAX));
    let good = row(Some(1), Some(2));
    for alias_left in [false, true] {
        for filter_above in [false, true] {
            for different in [false, true] {
                let p = plan(alias_left, filter_above, different, 1, false);
                let mut e = JoinEngine::new(&p, limits()).unwrap();
                let before = e
                    .apply_self(Epoch(0), &vec![(good.clone(), 1)])
                    .unwrap()
                    .to_vec();
                assert_eq!(
                    e.apply_self(Epoch(1), &vec![(bad.clone(), 1), (good.clone(), 1)]),
                    Err(Error::Overflow)
                );
                assert_eq!(e.epoch(), Epoch(1));
                e.apply_self(Epoch(1), &vec![(good.clone(), -1)]).unwrap();
                assert_eq!(
                    e.apply_self(Epoch(2), &vec![(good.clone(), 1)]).unwrap(),
                    before
                );
                assert_eq!(
                    e.apply_self(Epoch(3), &vec![(bad.clone(), -1)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert!(e.apply(Epoch(3), &vec![], &vec![]).is_err());
                assert_eq!(e.epoch(), Epoch(3));
            }
        }
    }
}
#[test]
fn source_state_limit_rejects_and_retries_with_both_key_modes() {
    let a = row(Some(1), Some(-1));
    let b = row(Some(2), Some(-2));
    for different in [false, true] {
        let p = plan(false, true, different, 0, true);
        let mut bound = limits();
        bound.state_rows = if different { 2 } else { 1 };
        let mut e = JoinEngine::new(&p, bound).unwrap();
        assert!(
            e.apply_self(Epoch(0), &vec![(a.clone(), 1)])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(b.clone(), 1)]),
            Err(Error::StateLimit)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert!(
            e.apply_self(Epoch(1), &vec![(a.clone(), -1)])
                .unwrap()
                .is_empty()
        );
        assert!(
            e.apply_self(Epoch(2), &vec![(b.clone(), 1)])
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn count_composed_self_aliases_match_raw_and_reference_cuts() {
    let (a, b, c, n) = (
        row(Some(1), Some(2)),
        row(Some(2), Some(1)),
        row(Some(1), Some(-1)),
        row(Some(2), None),
    );
    for alias_left in [false, true] {
        for filter_above in [false, true] {
            for different in [false, true] {
                let join = plan(alias_left, filter_above, different, 0, true);
                let p = Plan::count(join.clone(), vec![], None, FieldId(30), "n".into()).unwrap();
                let mut e = rock_engine::JoinCountEngine::new(&p, limits()).unwrap();
                let empty = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
                assert_eq!(e.output(), &[(empty.clone(), 1)]);
                let mut observed = BTreeMap::from([(empty, 1)]);
                let mut input = BTreeMap::new();
                let cuts = [
                    vec![
                        (a.clone(), 2),
                        (b.clone(), 1),
                        (c.clone(), 1),
                        (n.clone(), 1),
                    ],
                    vec![(a.clone(), -1), (c.clone(), -1)],
                    vec![(a.clone(), -1), (b.clone(), -1), (n.clone(), -1)],
                ];
                for (epoch, change) in cuts.into_iter().enumerate() {
                    add(
                        &mut observed,
                        e.apply_self(Epoch(epoch as u64), &change).unwrap(),
                    );
                    add(&mut input, &change);
                    let count: i64 = raw_expected(&join, &input, alias_left, different)
                        .values()
                        .sum();
                    let raw = BTreeMap::from([(
                        Row::new(p.schema(), vec![Value::BigInt(count)]).unwrap(),
                        1,
                    )]);
                    let sources = Sources::from([(
                        RelationId(1),
                        input.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                    )]);
                    assert_eq!(
                        observed, raw,
                        "alias_left={alias_left} filter_above={filter_above} different={different} cut={epoch}"
                    );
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
                        raw
                    );
                }
                assert_eq!(
                    e.apply_self(Epoch(3), &vec![(c.clone(), -1)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(3));
                assert!(e.apply_self(Epoch(3), &vec![]).unwrap().is_empty());
            }
        }
    }
}

#[test]
fn count_composed_self_alias_predicate_and_late_overflow_are_atomic() {
    for alias_left in [false, true] {
        for filter_above in [false, true] {
            let join = plan(alias_left, filter_above, false, 1, false);
            let p = Plan::count(join, vec![], None, FieldId(30), "n".into()).unwrap();
            let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
            let mut e = rock_engine::JoinCountEngine::new(&p, limits()).unwrap();
            let bad = row(None, Some(i64::MAX));
            assert_eq!(
                e.apply_self(Epoch(0), &vec![(bad, 1)]),
                Err(Error::Overflow)
            );
            assert_eq!(e.epoch(), Epoch(0));
            assert_eq!(e.output(), &[(out(0), 1)]);
            let a = row(Some(1), Some(2));
            let b = row(Some(2), Some(2));
            let w = 3_037_000_499i64;
            let square = w * w;
            assert_eq!(
                e.apply_self(Epoch(0), &vec![(a.clone(), w)]).unwrap(),
                &[(out(0), -1), (out(square), 1)]
            );
            assert_eq!(
                e.apply_self(Epoch(1), &vec![(b.clone(), w)]),
                Err(Error::Overflow)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), &[(out(0), -1), (out(square), 1)]);
            assert_eq!(
                e.apply_self(Epoch(1), &vec![(b, 1)]).unwrap(),
                &[(out(square), -1), (out(square + 1), 1)]
            );
        }
    }
}
