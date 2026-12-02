use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "s".into(),
            data_type: LogicalType::SmallInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "s2".into(),
            data_type: LogicalType::SmallInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "i".into(),
            data_type: LogicalType::Integer,
            nullable: true,
        },
    ])
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 2_000_000,
        work: 10_000_000,
    }
}
fn row(s: Option<i16>, s2: Option<i16>, i: Option<i32>) -> Row {
    Row::new(
        &schema(),
        vec![
            s.map_or(Value::Null, Value::SmallInt),
            s2.map_or(Value::Null, Value::SmallInt),
            i.map_or(Value::Null, Value::Integer),
        ],
    )
    .unwrap()
}
#[test]
fn typed_projection_filter_count_and_same_epoch_retry() {
    let p = bind(
        "SELECT s, i FROM items WHERE s = s2",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.data_type)
            .collect::<Vec<_>>(),
        vec![LogicalType::SmallInt, LogicalType::Integer]
    );
    let c = bind(
        "SELECT COUNT(i) FROM items WHERE s = s2",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut projection = Engine::new(&p, limits()).unwrap();
    let mut count = CountEngine::new(&c, limits()).unwrap();
    let count_row = |v| Row::new(c.schema(), vec![Value::BigInt(v)]).unwrap();
    assert_eq!(count.output(), &[(count_row(0), 1)]);
    assert!(
        projection
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert!(
        count
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    let a = row(Some(i16::MIN), Some(i16::MIN), Some(i32::MIN));
    let b = row(Some(i16::MAX), Some(0), Some(i32::MAX));
    let n = row(None, None, None);
    let d = row(Some(i16::MAX), Some(i16::MAX), None);
    let e = row(Some(0), Some(0), Some(i32::MAX));
    let mut out = BTreeMap::<Row, i64>::new();
    let mut totals = BTreeMap::from([(count_row(0), 1i64)]);
    for (index, delta) in [
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (n.clone(), 1),
            (d.clone(), 1),
        ],
        vec![(a.clone(), -1), (e.clone(), 1)],
    ]
    .into_iter()
    .enumerate()
    {
        let epoch = Epoch(index as u64 + 1);
        if index == 1 {
            let invalid = vec![(b.clone(), -2)];
            assert_eq!(
                projection.apply(epoch, RelationId(1), &invalid),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(
                count.apply(epoch, RelationId(1), &invalid),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(projection.epoch(), epoch);
            assert_eq!(count.epoch(), epoch);
        }
        for (r, w) in projection.apply(epoch, RelationId(1), &delta).unwrap() {
            *out.entry(r.clone()).or_default() += w;
        }
        out.retain(|_, w| *w != 0);
        for (r, w) in count.apply(epoch, RelationId(1), &delta).unwrap() {
            *totals.entry(r.clone()).or_default() += w;
        }
        totals.retain(|_, w| *w != 0);
        let projected = |s, i| Row::new(p.schema(), vec![Value::SmallInt(s), i]).unwrap();
        let mut expected = BTreeMap::from([
            (
                projected(i16::MIN, Value::Integer(i32::MIN)),
                if index == 0 { 2 } else { 1 },
            ),
            (projected(i16::MAX, Value::Null), 1),
        ]);
        if index == 1 {
            expected.insert(projected(0, Value::Integer(i32::MAX)), 1);
        }
        assert_eq!(out, expected);
        assert_eq!(totals, BTreeMap::from([(count_row(2), 1)]));
    }
}

#[test]
fn integer_grouped_count_tracks_raw_cuts_and_retry() {
    let plan = bind(
        "SELECT i, COUNT(s) FROM items GROUP BY i",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    assert_eq!(plan.schema().fields()[0].data_type, LogicalType::Integer);
    let mut engine = CountEngine::new(
        &plan,
        Limits {
            work: 100_000_000,
            ..limits()
        },
    )
    .unwrap();
    let mut bag = BTreeMap::<Row, i64>::new();
    for (r, w) in engine.output() {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
    assert!(bag.is_empty());
    let a = row(Some(i16::MIN), Some(0), Some(i32::MIN));
    let b = row(None, Some(0), Some(i32::MIN));
    let n = row(Some(i16::MAX), Some(0), None);
    for (r, w) in engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 2), (b.clone(), 1), (n.clone(), 1)],
        )
        .unwrap()
    {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
    let out = |key, count| Row::new(plan.schema(), vec![key, Value::BigInt(count)]).unwrap();
    assert_eq!(
        bag,
        BTreeMap::from([
            (out(Value::Integer(i32::MIN), 2), 1),
            (out(Value::Null, 1), 1)
        ])
    );
    let before = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(b.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), before);
    for (r, w) in engine
        .apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, -1), (n, -1)])
        .unwrap()
    {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
    assert_eq!(bag, BTreeMap::from([(out(Value::Integer(i32::MIN), 1), 1)]));
}
