use rock_algebra::{EvaluationError, Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "flag".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(g: Option<i64>, v: Option<i64>, flag: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
            flag.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn literal(value: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(value),
        data_type: LogicalType::BigInt,
    }
}
fn added() -> Expr {
    Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(literal(1)))
}
fn plan(grouped: bool, filter: bool, expr: Option<Expr>) -> Plan {
    let source = Plan::source(RelationId(1), schema());
    let source = if filter {
        Plan::filter(
            source,
            Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(literal(0))),
        )
        .unwrap()
    } else {
        source
    };
    Plan::count(
        source,
        if grouped { vec![FieldId(1)] } else { vec![] },
        expr,
        FieldId(4),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 2_000_000,
        work: 100_000_000,
    }
}
fn output(p: &Plan, group: Option<Option<i64>>, count: i64) -> Row {
    let mut fields = Vec::new();
    if let Some(group) = group {
        fields.push(group.map_or(Value::Null, Value::BigInt));
    }
    fields.push(Value::BigInt(count));
    Row::new(p.schema(), fields).unwrap()
}
fn accumulate(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
fn check(
    p: &Plan,
    bag: &BTreeMap<Row, i64>,
    source: Vec<(Row, i64)>,
    expected: BTreeMap<Row, i64>,
) {
    assert_eq!(bag, &expected);
    assert_eq!(
        evaluate(
            p,
            &Sources::from([(RelationId(1), source)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 10_000,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
}
#[test]
fn grouped_count_expression_tracks_nulls_duplicates_and_retractions() {
    let p = plan(true, false, Some(added()));
    let a = row(Some(7), Some(2), Some(1));
    let null = row(Some(7), None, Some(1));
    let null_group = row(None, None, Some(1));
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    let first = vec![(a.clone(), 2), (null.clone(), 3), (null_group.clone(), 1)];
    accumulate(&mut bag, e.apply(Epoch(0), RelationId(1), &first).unwrap());
    check(
        &p,
        &bag,
        first,
        BTreeMap::from([
            (output(&p, Some(Some(7)), 2), 1),
            (output(&p, Some(None), 0), 1),
        ]),
    );
    let delta = vec![(a.clone(), -1), (null.clone(), -3), (null_group, -1)];
    accumulate(&mut bag, e.apply(Epoch(1), RelationId(1), &delta).unwrap());
    check(
        &p,
        &bag,
        vec![(a, 1)],
        BTreeMap::from([(output(&p, Some(Some(7)), 1), 1)]),
    );
}
#[test]
fn false_is_counted_and_null_is_not() {
    let expr = Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(literal(0)));
    let p = plan(false, false, Some(expr));
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let mut bag = e.output().iter().cloned().collect();
    let input = vec![
        (row(None, Some(-2), None), 1),
        (row(None, Some(2), None), 2),
        (row(None, None, None), 1),
    ];
    accumulate(&mut bag, e.apply(Epoch(0), RelationId(1), &input).unwrap());
    check(&p, &bag, input, BTreeMap::from([(output(&p, None, 3), 1)]));
}
#[test]
fn overflow_and_invalid_excluded_retraction_are_atomic() {
    let p = plan(false, true, Some(added()));
    let good = row(None, Some(2), Some(1));
    let excluded = row(None, Some(i64::MAX), Some(0));
    let bad = row(None, Some(i64::MAX), Some(1));
    let mut e = CountEngine::new(&p, limits()).unwrap();
    e.apply(Epoch(0), RelationId(1), &vec![(excluded.clone(), 1)])
        .unwrap();
    let before = e.output().to_vec();
    let failing_snapshot = vec![(excluded.clone(), 1), (good.clone(), 1), (bad.clone(), 1)];
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), failing_snapshot)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 10_000,
                bytes: 1_000_000
            }
        ),
        Err(EvaluationError::Overflow)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(good.clone(), 1), (bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(good.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    let mut bag = BTreeMap::from([(output(&p, None, 0), 1)]);
    accumulate(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(good.clone(), 1)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(excluded, 1), (good, 1)],
        BTreeMap::from([(output(&p, None, 1), 1)]),
    );
}
#[test]
fn count_expression_plan_work_limit_rejects_and_same_epoch_retry_succeeds() {
    let expression_plan = plan(false, false, Some(added()));
    let base = plan(false, false, None);
    let input = vec![(row(None, Some(1), None), 1)];
    let mut low = 0;
    let mut high = limits().work;
    while low < high {
        let work = low + (high - low) / 2;
        let mut bound = limits();
        bound.work = work;
        if CountEngine::new(&base, bound)
            .is_ok_and(|mut engine| engine.apply(Epoch(0), RelationId(1), &input).is_ok())
        {
            high = work;
        } else {
            low = work + 1;
        }
    }
    let mut bound = limits();
    bound.work = low;
    let mut simple = CountEngine::new(&base, bound).unwrap();
    let mut expr = CountEngine::new(&expression_plan, bound).unwrap();
    assert!(simple.apply(Epoch(0), RelationId(1), &input).is_ok());
    assert_eq!(
        expr.apply(Epoch(0), RelationId(1), &input),
        Err(Error::WorkLimit)
    );
    assert_eq!(expr.epoch(), Epoch(0));
    assert!(
        expr.apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        expr.apply(Epoch(1), RelationId(1), &vec![(input[0].0.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
}
#[test]
fn join_count_expression_counts_only_non_null_results() {
    let right_schema = Schema::new(vec![Field {
        id: FieldId(5),
        name: "id".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), schema()),
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(1), FieldId(5))],
    )
    .unwrap();
    let p = Plan::count(join, vec![], Some(added()), FieldId(6), "n".into()).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let right = Row::new(&right_schema, vec![Value::BigInt(1)]).unwrap();
    let zero = output(&p, None, 0);
    let two = output(&p, None, 2);
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![
                (row(Some(1), Some(2), None), 2),
                (row(Some(1), None, None), 1)
            ],
            &vec![(right, 1)]
        )
        .unwrap(),
        &[(zero, -1), (two, 1)]
    );
}
