use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, Limits, UnionCountEngine};
use std::collections::BTreeMap;

fn schema(id: u64, nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(id),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(id + 1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn row(schema: &Schema, k: i64, v: Option<i64>) -> Row {
    Row::new(
        schema,
        vec![Value::BigInt(k), v.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
fn bag(delta: &[(Row, i64)]) -> BTreeMap<Row, i64> {
    let mut bag = BTreeMap::new();
    for (row, weight) in delta {
        *bag.entry(row.clone()).or_insert(0) += weight;
    }
    bag.retain(|_, weight| *weight != 0);
    bag
}
#[test]
fn wide_repeated_null_then_overflow_rolls_back_and_retries() {
    let schema = schema(1, true);
    let source = Plan::source(RelationId(1), schema.clone());
    let union = Plan::union_all(source.clone(), source).unwrap();
    let plan = Plan::count(
        union,
        vec![],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    let mut e = UnionCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(bag(e.output()), BTreeMap::from([(zero.clone(), 1)]));
    let null = row(&schema, 1, None);
    assert!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &vec![(null.clone(), i64::MAX)])]
        )
        .unwrap()
        .is_empty()
    );
    let good = row(&schema, 1, Some(1));
    let update = vec![(null.clone(), -i64::MAX), (good.clone(), i64::MAX)];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &update)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.output().is_empty());
    let update = vec![(null, -i64::MAX), (good, 1)];
    let two = Row::new(plan.schema(), vec![Value::BigInt(2)]).unwrap();
    assert_eq!(
        bag(e
            .apply_sources(Epoch(1), &[(RelationId(1), &update)])
            .unwrap()),
        BTreeMap::from([(zero, -1), (two, 1)])
    );
}
#[test]
fn distinct_nullable_sources_and_simultaneous_updates_match_reference() {
    let left = schema(1, false);
    let right = schema(3, true);
    let union = Plan::union_all(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
    )
    .unwrap();
    let plan = Plan::count(
        union,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(5),
        "count".into(),
    )
    .unwrap();
    let mut e = UnionCountEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    let l = row(&left, 1, Some(3));
    let n = row(&right, 1, None);
    let x = row(&right, 2, Some(4));
    let d = e
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(l.clone(), 2)]),
                (RelationId(2), &vec![(n.clone(), 1), (x.clone(), 1)]),
            ],
        )
        .unwrap();
    let a = Row::new(plan.schema(), vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    let b = Row::new(plan.schema(), vec![Value::BigInt(2), Value::BigInt(1)]).unwrap();
    assert_eq!(bag(d), BTreeMap::from([(a.clone(), 1), (b.clone(), 1)]));
    let mut sources = Sources::new();
    sources.insert(RelationId(1), vec![(l.clone(), 2)]);
    sources.insert(RelationId(2), vec![(n.clone(), 1), (x.clone(), 1)]);
    assert_eq!(
        evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 4_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        BTreeMap::from([(a.clone(), 1), (b.clone(), 1)])
    );
    let invalid = vec![(n.clone(), -2)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let d = e
        .apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(l, -1)]),
                (RelationId(2), &vec![(n, -1), (x, -1)]),
            ],
        )
        .unwrap();
    let c = Row::new(plan.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    assert_eq!(bag(d), BTreeMap::from([(a, -1), (b, -1), (c, 1)]));
}
#[test]
fn projected_group_collisions_reject_late_output_then_retry() {
    let s = schema(1, true);
    let source = Plan::source(RelationId(1), s.clone());
    let union = Plan::union_all(source.clone(), source).unwrap();
    let count = Plan::count(
        union,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let plan = Plan::project(
        count,
        vec![Projection {
            id: FieldId(4),
            name: "count".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let mut limit = limits();
    limit.output_rows = 1;
    let mut e = UnionCountEngine::new(&plan, limit).unwrap();
    assert!(e.output().is_empty());
    let a = row(&s, 1, Some(1));
    let b = row(&s, 2, Some(1));
    let two = Row::new(plan.schema(), vec![Value::BigInt(2)]).unwrap();
    assert_eq!(
        bag(e
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &vec![(a.clone(), 1), (b.clone(), 1)])]
            )
            .unwrap()),
        BTreeMap::from([(two.clone(), 2)])
    );
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &vec![(a.clone(), 1)])]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(bag(e.output()), BTreeMap::from([(two.clone(), 2)]));
    assert_eq!(
        bag(e
            .apply_sources(Epoch(1), &[(RelationId(1), &vec![(a, -1), (b, -1)])])
            .unwrap()),
        BTreeMap::from([(two, -2)])
    );
}

#[test]
fn combined_source_and_group_peak_is_atomic() {
    let s = schema(1, true);
    let source = Plan::source(RelationId(1), s.clone());
    let union = Plan::union_all(source.clone(), source).unwrap();
    let plan = Plan::count(
        union,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let mut bound = limits();
    bound.state_rows = 3;
    let mut e = UnionCountEngine::new(&plan, bound).unwrap();
    let a = row(&s, 1, Some(1));
    let b = row(&s, 2, Some(1));
    let before = Row::new(plan.schema(), vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    assert_eq!(
        bag(e
            .apply_sources(Epoch(0), &[(RelationId(1), &vec![(a.clone(), 1)])])
            .unwrap()),
        BTreeMap::from([(before.clone(), 1)])
    );
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &vec![(b, 1)])]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(bag(e.output()), BTreeMap::from([(before.clone(), 1)]));
    assert_eq!(
        bag(e
            .apply_sources(Epoch(1), &[(RelationId(1), &vec![(a, -1)])])
            .unwrap()),
        BTreeMap::from([(before, -1)])
    );
}
