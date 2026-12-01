use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
};
use rock_engine::{CountEngine, Error, Limits, SumEngine};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(g: Option<&str>, v: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, |g| Value::Text(g.into())),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool) -> Plan {
    Plan::sum_bigint(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "sum".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 100,
        output_rows: 64,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn out(p: &Plan, group: Option<Option<&str>>, n: Option<i64>) -> Row {
    let mut v = Vec::new();
    if let Some(g) = group {
        v.push(g.map_or(Value::Null, |g| Value::Text(g.into())));
    }
    v.push(n.map_or(Value::Null, |n| {
        Value::Numeric(NumericInteger::from(n).into())
    }));
    Row::new(p.schema(), v).unwrap()
}
fn add(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn check(p: &Plan, bag: &BTreeMap<Row, i64>, src: Vec<(Row, i64)>, want: BTreeMap<Row, i64>) {
    assert_eq!(bag, &want);
    assert_eq!(
        evaluate(
            p,
            &Sources::from([(RelationId(1), src)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 10_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        want
    );
}

#[test]
fn grouped_null_zero_and_retractions_each_cut() {
    let p = plan(true);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    assert!(e.output().is_empty());
    let a = row(Some("a"), Some(7));
    let null = row(Some("a"), None);
    let z = row(None, Some(0));
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 3), (null.clone(), 2), (z.clone(), 1)],
        )
        .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(a.clone(), 3), (null.clone(), 2), (z.clone(), 1)],
        BTreeMap::from([
            (out(&p, Some(Some("a")), Some(21)), 1),
            (out(&p, Some(None), Some(0)), 1),
        ]),
    );
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -3)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(null.clone(), 2), (z.clone(), 1)],
        BTreeMap::from([
            (out(&p, Some(Some("a")), None), 1),
            (out(&p, Some(None), Some(0)), 1),
        ]),
    );
    add(
        &mut bag,
        e.apply(Epoch(2), RelationId(1), &vec![(null, -2), (z, -1)])
            .unwrap(),
    );
    check(&p, &bag, vec![], BTreeMap::new());
}

#[test]
fn ungrouped_initial_null_invalid_and_limit_retry() {
    let p = plan(false);
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = SumEngine::new(&p, lim).unwrap();
    let initial = vec![(out(&p, None, None), 1)];
    assert_eq!(e.output(), initial);
    let a = row(Some("a"), Some(5));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), initial);
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(None, None), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.output().is_empty());
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn wide_final_sum_and_support_are_not_narrowed() {
    let p = plan(false);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    let input = vec![
        (row(Some("a"), Some(i64::MIN)), i64::MAX),
        (row(Some("b"), Some(i64::MIN)), i64::MAX),
        (row(Some("c"), Some(i64::MIN)), i64::MAX),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &input).unwrap());
    let exact: NumericInteger = "-255211775190703847569860839463261831168".parse().unwrap();
    let want = BTreeMap::from([(
        Row::new(p.schema(), vec![Value::Numeric(exact.into())]).unwrap(),
        1,
    )]);
    check(&p, &bag, input, want);
}

#[test]
fn reject_other_shapes() {
    let p = plan(false);
    assert!(matches!(
        CountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let source = Plan::source(RelationId(1), schema());
    assert!(matches!(
        SumEngine::new(&source, limits()),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn mixed_sign_replacement_is_independent_of_batch_order() {
    let p = plan(false);
    let left = row(Some("a"), Some(i64::MAX));
    let right = row(Some("b"), Some(-i64::MAX));
    let later = row(Some("c"), Some(5));
    let initial = vec![(left.clone(), i64::MAX), (right.clone(), i64::MAX)];
    let changes = vec![
        (left.clone(), -i64::MAX),
        (right.clone(), -i64::MAX),
        (later.clone(), 2),
    ];
    let mut reversed = changes.clone();
    reversed.reverse();
    for delta in [changes, reversed] {
        let mut e = SumEngine::new(&p, limits()).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        add(
            &mut bag,
            e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
        );
        check(
            &p,
            &bag,
            initial.clone(),
            BTreeMap::from([(out(&p, None, Some(0)), 1)]),
        );
        add(&mut bag, e.apply(Epoch(1), RelationId(1), &delta).unwrap());
        check(
            &p,
            &bag,
            vec![(later.clone(), 2)],
            BTreeMap::from([(out(&p, None, Some(10)), 1)]),
        );
    }
}
