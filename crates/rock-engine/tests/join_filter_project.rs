use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use std::collections::BTreeMap;

fn schema(first: u64) -> Schema {
    Schema::new(
        [first, first + 1]
            .into_iter()
            .map(|n| Field {
                id: FieldId(n),
                name: format!("f{n}"),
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
fn rename(input: Plan, before: u64, after: u64) -> Plan {
    Plan::project(
        input,
        (0..2)
            .map(|n| Projection {
                id: FieldId(after + n),
                name: format!("p{n}"),
                expr: Expr::Column(FieldId(before + n)),
            })
            .collect(),
    )
    .unwrap()
}
fn filter(input: Plan, field: u64, offset: i64) -> Plan {
    Plan::filter(
        input,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(field))),
                Box::new(lit(offset)),
            )),
            Box::new(lit(0)),
        ),
    )
    .unwrap()
}
fn plan() -> Plan {
    let left = filter(rename(Plan::source(RelationId(1), schema(1)), 1, 11), 12, 1);
    let right = rename(filter(Plan::source(RelationId(2), schema(3)), 4, 0), 3, 13);
    Plan::inner_join(left, right, vec![(FieldId(11), FieldId(13))]).unwrap()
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
fn add(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
#[test]
fn both_filter_projection_orders_preserve_mapping_and_epoch_cuts() {
    let p = plan();
    let (ls, rs) = (schema(1), schema(3));
    let (a, excluded, null) = (
        row(&ls, 1, Some(2)),
        row(&ls, 1, Some(-2)),
        row(&ls, 1, None),
    );
    let (b, no) = (row(&rs, 1, Some(3)), row(&rs, 1, Some(-1)));
    let expected_row = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::BigInt(2),
            Value::BigInt(1),
            Value::BigInt(3),
        ],
    )
    .unwrap();
    let cuts = [
        (
            vec![(a.clone(), 2), (excluded.clone(), 1), (null.clone(), 1)],
            vec![(b.clone(), 3), (no.clone(), 1)],
            6,
        ),
        (
            vec![(a.clone(), -1), (excluded.clone(), -1)],
            vec![(b.clone(), -1), (no, -1)],
            2,
        ),
        (vec![(a, -1), (null, -1)], vec![(b, -2)], 0),
    ];
    let (mut left, mut right, mut actual) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    for (epoch, (lc, rc, weight)) in cuts.into_iter().enumerate() {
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
        let expected = if weight == 0 {
            BTreeMap::new()
        } else {
            BTreeMap::from([(expected_row.clone(), weight)])
        };
        assert_eq!(actual, expected);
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
            expected
        );
    }
    assert_eq!(
        e.apply(Epoch(3), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert!(e.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
}
#[test]
fn predicate_and_downstream_errors_are_atomic() {
    let join = plan();
    let p = Plan::project(
        join,
        vec![Projection {
            id: FieldId(20),
            name: "v".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(14))), Box::new(lit(i64::MAX))),
        }],
    )
    .unwrap();
    let mut e = JoinEngine::new(&p, limits()).unwrap();
    let bad = row(&schema(1), 99, Some(i64::MAX));
    let left = row(&schema(1), 1, Some(1));
    let right = row(&schema(3), 1, Some(1));
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad, 1)], &vec![(right.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), &vec![(left.clone(), 1)], &vec![(right, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![(left.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(left, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}
#[test]
fn lossy_projection_join_and_count_run() {
    let original = Plan::source(RelationId(1), schema(1));
    let bad_project = Plan::project(
        filter(original, 2, 0),
        vec![Projection {
            id: FieldId(11),
            name: "only".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let join = Plan::inner_join(
        bad_project,
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(11), FieldId(3))],
    )
    .unwrap();
    let mut e = JoinEngine::new(&join, limits()).unwrap();
    let l = row(&schema(1), 1, Some(1));
    let r = row(&schema(3), 1, Some(1));
    let expected = Row::new(
        join.schema(),
        vec![Value::BigInt(1), Value::BigInt(1), Value::BigInt(1)],
    )
    .unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)])
            .unwrap(),
        &[(expected.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(l, -1)], &vec![]).unwrap(),
        &[(expected, -1)]
    );
    let count = Plan::count(join, vec![], None, FieldId(19), "n".into()).unwrap();
    let mut e = rock_engine::JoinCountEngine::new(&count, limits()).unwrap();
    let zero = Row::new(count.schema(), vec![Value::BigInt(0)]).unwrap();
    let one = Row::new(count.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let l = row(&schema(1), 1, Some(1));
    let r = row(&schema(3), 1, Some(1));
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r, 1)])
            .unwrap(),
        &[(zero.clone(), -1), (one.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(l, -1)], &vec![]).unwrap(),
        &[(one, -1), (zero, 1)]
    );
}

#[test]
fn composed_input_limits_and_rejections_are_atomic() {
    let p = plan();
    let mut small = limits();
    small.state_rows = 1;
    let mut e = JoinEngine::new(&p, small).unwrap();
    let a = row(&schema(1), 1, Some(-2));
    let b = row(&schema(3), 1, Some(1));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(a, -1)], &vec![])
            .unwrap()
            .is_empty()
    );

    let mut low = limits();
    low.bytes = 1;
    assert!(matches!(JoinEngine::new(&p, low), Err(Error::ByteLimit)));
}

#[test]
fn count_composed_distinct_inputs_emits_projected_group_bags() {
    let join = plan();
    let count = Plan::count(join, vec![FieldId(11)], None, FieldId(19), "n".into()).unwrap();
    let p = Plan::project(
        count,
        vec![Projection {
            id: FieldId(20),
            name: "count".into(),
            expr: Expr::Column(FieldId(19)),
        }],
    )
    .unwrap();
    let (ls, rs) = (schema(1), schema(3));
    let (a, b, excluded) = (
        row(&ls, 1, Some(2)),
        row(&ls, 2, Some(2)),
        row(&ls, 1, Some(-2)),
    );
    let (x, y) = (row(&rs, 1, Some(3)), row(&rs, 2, Some(3)));
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let cuts = [
        (
            vec![(a.clone(), 1), (b.clone(), 1), (excluded.clone(), 1)],
            vec![(x.clone(), 2), (y.clone(), 2)],
            vec![(out(2), 2)],
        ),
        (
            vec![(excluded.clone(), -1)],
            vec![(x.clone(), -1)],
            vec![(out(1), 1), (out(2), 1)],
        ),
        (vec![(a, -1), (b, -1)], vec![(x, -1), (y, -2)], vec![]),
    ];
    let mut e = rock_engine::JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let (mut left, mut right, mut actual) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for (epoch, (lc, rc, expected)) in cuts.into_iter().enumerate() {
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
        assert_eq!(actual, expected.into_iter().collect());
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
        e.apply(Epoch(3), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert!(e.apply(Epoch(3), &vec![], &vec![]).unwrap().is_empty());
}

#[test]
fn count_composed_distinct_state_limit_rolls_back_and_retries() {
    let p = Plan::count(plan(), vec![FieldId(11)], None, FieldId(19), "n".into()).unwrap();
    let mut bound = limits();
    bound.state_rows = 2;
    let mut e = rock_engine::JoinCountEngine::new(&p, bound).unwrap();
    let a = row(&schema(1), 1, Some(2));
    let b = row(&schema(3), 1, Some(3));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn count_composed_distinct_work_and_byte_limits_retry() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = Plan::count(plan(), vec![FieldId(11)], None, FieldId(19), "n".into()).unwrap();
        let a = row(&schema(1), 1, Some(2));
        let b = row(&schema(3), 1, Some(3));
        for bytes_limit in [false, true] {
            let mut bound = limits();
            if bytes_limit {
                bound.bytes = 10_000;
            } else {
                let mut lo = 0;
                let mut hi = bound.work;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let mut probe = bound;
                    probe.work = mid;
                    let admitted =
                        rock_engine::JoinCountEngine::new(&p, probe).is_ok_and(|mut e| {
                            e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![]).is_ok()
                        });
                    if admitted {
                        hi = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
                bound.work = lo;
            }
            let mut e = rock_engine::JoinCountEngine::new(&p, bound).unwrap();
            let expected = if bytes_limit {
                Error::ByteLimit
            } else {
                Error::WorkLimit
            };
            assert_eq!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)]),
                Err(expected)
            );
            assert_eq!(e.epoch(), Epoch(0));
            assert!(e.output().is_empty());
            assert!(
                e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![])
                    .unwrap()
                    .is_empty()
            );
        }
    }
}
