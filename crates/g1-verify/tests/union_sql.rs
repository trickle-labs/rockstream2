use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits, UnionCountEngine};
use rock_sql::bind;
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(11),
            name: "a".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(12),
            name: "b".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 16,
        output_rows: 8,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
#[test]
fn sql_union_invalid_source_retraction_retries_without_losing_state() {
    let s = schema();
    let row = Row::new(&s, vec![Value::BigInt(1), Value::Null]).unwrap();
    let p = bind(
        "SELECT a AS v FROM t UNION ALL SELECT b AS v FROM t",
        "t",
        RelationId(1),
        s,
    )
    .unwrap();
    let mut e = Engine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let first = e
        .apply(Epoch(0), RelationId(1), &vec![(row.clone(), 1)])
        .unwrap()
        .to_vec();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), first);
    let delta = e.apply(Epoch(1), RelationId(1), &vec![(row, -1)]).unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.iter().all(|(_, w)| *w == -1));
}
#[test]
fn sql_derived_union_count_handles_wide_nulls_and_count_overflow() {
    let s = schema();
    let row = Row::new(&s, vec![Value::Null, Value::Null]).unwrap();
    let query = "SELECT COUNT(u.v) FROM (SELECT a AS v FROM t UNION ALL SELECT b AS v FROM t) u";
    let wrong = "SELECT COUNT(*) FROM (SELECT a AS v FROM t UNION ALL SELECT b AS v FROM t) u";
    let p = bind(query, "t", RelationId(1), s.clone()).unwrap();
    let q = bind(wrong, "t", RelationId(1), s).unwrap();
    let mut e = UnionCountEngine::new(&p, limits()).unwrap();
    let mut all = UnionCountEngine::new(&q, limits()).unwrap();
    let zero = Row::new(p.schema(), vec![Value::BigInt(0)]).unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(all.output(), &[(zero.clone(), 1)]);
    let big = vec![(row.clone(), i64::MAX)];
    assert!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &big)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        all.apply_sources(Epoch(0), &[(RelationId(1), &big)]),
        Err(Error::Overflow)
    );
    assert_eq!(all.epoch(), Epoch(0));
    assert_eq!(all.output(), &[(zero.clone(), 1)]);
    let small = vec![(row, 1)];
    let two = Row::new(q.schema(), vec![Value::BigInt(2)]).unwrap();
    assert_eq!(
        all.apply_sources(Epoch(0), &[(RelationId(1), &small)])
            .unwrap(),
        &[(zero, -1), (two, 1)]
    );
}
