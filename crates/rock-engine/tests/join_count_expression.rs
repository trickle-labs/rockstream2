//! Typed expressions over joined complete epochs, without SQL binding.
use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;

fn schema(id: u64) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "key".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(id + 1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, key: Option<i64>, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            key.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn literal(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn plan(expr: Expr) -> Plan {
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    Plan::count(join, vec![FieldId(1)], Some(expr), FieldId(5), "n".into()).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn output(p: &Plan, count: i64) -> Row {
    Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(count)]).unwrap()
}
fn add(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
fn check(
    p: &Plan,
    bag: &BTreeMap<Row, i64>,
    l: Vec<(Row, i64)>,
    r: Vec<(Row, i64)>,
    expected: BTreeMap<Row, i64>,
) {
    assert_eq!(bag, &expected);
    assert_eq!(
        evaluate(
            p,
            &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 10_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        expected
    );
}
#[test]
fn simultaneous_count_expression_cuts_match_raw_and_reference() {
    let p = plan(Expr::Add(
        Box::new(Expr::Column(FieldId(4))),
        Box::new(literal(1)),
    ));
    let (ls, rs) = (schema(1), schema(3));
    let l = row(&ls, Some(1), Some(10));
    let r = row(&rs, Some(1), Some(-1));
    let n = row(&rs, Some(1), None);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(l.clone(), 2)],
            &vec![(r.clone(), 3), (n.clone(), 1)],
        )
        .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(l.clone(), 2)],
        vec![(r.clone(), 3), (n.clone(), 1)],
        BTreeMap::from([(output(&p, 6), 1)]),
    );
    add(
        &mut bag,
        e.apply(Epoch(1), &vec![(l.clone(), -1)], &vec![(r.clone(), -2)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(l.clone(), 1)],
        vec![(r.clone(), 1), (n.clone(), 1)],
        BTreeMap::from([(output(&p, 1), 1)]),
    );
    add(
        &mut bag,
        e.apply(Epoch(2), &vec![], &vec![(r, -1)]).unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(l.clone(), 1)],
        vec![(n.clone(), 1)],
        BTreeMap::from([(output(&p, 0), 1)]),
    );
    add(
        &mut bag,
        e.apply(Epoch(3), &vec![(l, -1)], &vec![(n, -1)]).unwrap(),
    );
    check(&p, &bag, vec![], vec![], BTreeMap::new());
}
#[test]
fn boolean_false_counts_and_null_does_not() {
    let p = plan(Expr::Greater(
        Box::new(Expr::Column(FieldId(4))),
        Box::new(literal(0)),
    ));
    let (ls, rs) = (schema(1), schema(3));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(row(&ls, Some(1), None), 1)],
            &vec![
                (row(&rs, Some(1), Some(-2)), 1),
                (row(&rs, Some(1), None), 1)
            ]
        )
        .unwrap(),
        &[(output(&p, 1), 1)]
    );
}
#[test]
fn late_expression_overflow_rejects_both_inputs_and_same_epoch_retries() {
    let p = plan(Expr::Add(
        Box::new(Expr::Column(FieldId(4))),
        Box::new(literal(1)),
    ));
    let (ls, rs) = (schema(1), schema(3));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let l = row(&ls, Some(1), Some(1));
    let good = row(&rs, Some(1), Some(4));
    let bad = row(&rs, Some(1), Some(i64::MAX));
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(l.clone(), 1)],
            &vec![(good.clone(), 1), (bad.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), &vec![(l.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![], &vec![(good.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), &vec![(l, 1)], &vec![(good, 1)]).unwrap(),
        &[(output(&p, 1), 1)]
    );
}

#[test]
fn self_join_expression_uses_one_source_epoch_and_retries() {
    use rock_algebra::Projection;
    let source_schema = schema(1);
    let occurrence = |first_id| {
        Plan::project(
            Plan::source(RelationId(1), source_schema.clone()),
            vec![
                Projection {
                    id: FieldId(first_id),
                    name: "key".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(first_id + 1),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let join =
        Plan::inner_join(occurrence(1), occurrence(3), vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = Plan::count(
        join,
        vec![FieldId(1)],
        Some(Expr::Add(
            Box::new(Expr::Column(FieldId(4))),
            Box::new(literal(1)),
        )),
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    let a = row(&source_schema, Some(1), Some(-1));
    let n = row(&source_schema, Some(1), None);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply_self(Epoch(0), &vec![(a.clone(), 2), (n.clone(), 1)])
            .unwrap(),
        &[(output(&p, 6), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -3)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(output(&p, 6), 1)]);
    assert_eq!(
        e.apply_self(Epoch(1), &vec![(a.clone(), -1)]).unwrap(),
        &[(output(&p, 6), -1), (output(&p, 2), 1)]
    );
    assert_eq!(
        e.apply_self(Epoch(2), &vec![(a, -1), (n, -1)]).unwrap(),
        &[(output(&p, 2), -1)]
    );
}

#[test]
fn expression_join_work_and_byte_limits_preserve_both_sources() {
    let p = plan(Expr::Add(
        Box::new(Expr::Column(FieldId(4))),
        Box::new(literal(1)),
    ));
    let l = row(&schema(1), Some(1), Some(3));
    let r = row(&schema(3), Some(1), Some(4));
    for work in [false, true] {
        let mut lo = 1usize;
        let mut hi = if work { 100_000_000 } else { 5_000_000 };
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut bound = limits();
            if work {
                bound.work = mid;
            } else {
                bound.bytes = mid;
            }
            let ok = JoinCountEngine::new(&p, bound).is_ok_and(|mut e| {
                e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)])
                    .is_ok()
            });
            if ok {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        let mut bound = limits();
        if work {
            bound.work = lo - 1;
        } else {
            bound.bytes = lo - 1;
        }
        let mut e = JoinCountEngine::new(&p, bound).unwrap();
        let error = if work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(
            e.apply(Epoch(0), &vec![(l.clone(), 1)], &vec![(r.clone(), 1)]),
            Err(error)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert!(e.output().is_empty());
        assert!(e.apply(Epoch(0), &vec![], &vec![]).unwrap().is_empty());
        assert_eq!(
            e.apply(Epoch(1), &vec![(l.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(r.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
    }
}
