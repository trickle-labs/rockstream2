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
