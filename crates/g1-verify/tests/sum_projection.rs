//! SQL-bound BIGINT SUM plans through the bounded incremental engine.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;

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
            g.map_or(Value::Null, |s| Value::Text(s.into())),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 32,
        bytes: 2_000_000,
        work: 50_000_000,
    }
}
fn numeric(n: i64) -> Value {
    Value::Numeric(NumericInteger::from(n).into())
}

#[test]
fn bound_grouped_sum_projects_raw_deltas_and_retries() {
    let plan = bind(
        "SELECT SUM(t.v) AS total, t.g FROM items t GROUP BY t.g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let out = |v, g| Row::new(plan.schema(), vec![v, g]).unwrap();
    let a = row(Some("a"), Some(7));
    let an = row(Some("a"), None);
    let n = row(None, None);
    let mut e = SumEngine::new(&plan, limits()).unwrap();
    assert!(e.output().is_empty());
    let first = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 2), (an.clone(), 1), (n.clone(), 1)],
        )
        .unwrap()
        .iter()
        .cloned()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        first,
        std::collections::BTreeMap::from([
            (out(numeric(14), Value::Text("a".into())), 1),
            (out(Value::Null, Value::Null), 1)
        ])
    );
    let prev = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -3)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), prev);
    let second = e
        .apply(Epoch(1), RelationId(1), &vec![(a, -2)])
        .unwrap()
        .iter()
        .cloned()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        second,
        std::collections::BTreeMap::from([
            (out(numeric(14), Value::Text("a".into())), -1),
            (out(Value::Null, Value::Text("a".into())), 1)
        ])
    );
}

#[test]
fn bound_ungrouped_sum_starts_and_returns_to_null() {
    let plan = bind("SELECT SUM(v) FROM items", "items", RelationId(1), schema()).unwrap();
    let out = |v| Row::new(plan.schema(), vec![v]).unwrap();
    let mut e = SumEngine::new(&plan, limits()).unwrap();
    assert_eq!(e.output(), &[(out(Value::Null), 1)]);
    let a = row(Some("a"), Some(3));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 2)])
            .unwrap(),
        &[(out(Value::Null), -1), (out(numeric(6)), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -2)]).unwrap(),
        &[(out(numeric(6)), -1), (out(Value::Null), 1)]
    );
}

#[test]
fn bound_key_dropping_sum_consolidates_equal_groups() {
    let plan = bind(
        "SELECT SUM(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut bound = limits();
    bound.work = 2_000_000_000;
    let mut engine = SumEngine::new(&plan, bound).unwrap();
    let a = row(Some("a"), Some(4));
    let b = row(Some("b"), Some(4));
    let expected = Row::new(plan.schema(), vec![numeric(4)]).unwrap();
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1), (b, 1)])
            .unwrap(),
        &[(expected.clone(), 2)]
    );
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -1)])
            .unwrap(),
        &[(expected, -1)]
    );
}
