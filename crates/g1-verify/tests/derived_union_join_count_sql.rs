use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits, UnionJoinEngine};
use rock_sql::{BindError, Relation, bind_join, bind_relations};

const SQL: &str = "SELECT COUNT(t.x) FROM (SELECT u.v + 1 AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k WHERE z.v > 0) t WHERE t.x > 1";

fn schema() -> Schema {
    Schema::new(
        ["k", "v"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Field {
                id: FieldId(i as u64 + 1),
                name: name.into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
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

#[test]
fn ordered_stages_fail_atomically_and_retry() {
    let s = schema();
    let relations = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    assert_eq!(plan, bind_relations(SQL, &relations).unwrap());
    let row = |value| Row::new(&s, vec![Value::BigInt(1), Value::BigInt(value)]).unwrap();
    let (negative, positive, overflow, safe) = (row(-1), row(1), row(i64::MAX), row(2));
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    assert!(
        engine
            .apply_sources(
                Epoch(0),
                &[
                    (RelationId(1), &vec![(negative.clone(), 1)]),
                    (RelationId(2), &vec![(overflow.clone(), 1)])
                ]
            )
            .unwrap()
            .is_empty()
    );
    let mut clean = JoinCountEngine::new(&plan, limits()).unwrap();
    clean
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(negative.clone(), 1)]),
                (RelationId(2), &vec![(overflow.clone(), 1)]),
            ],
        )
        .unwrap();
    let before = engine.output().to_vec();
    assert_eq!(
        engine.apply_sources(
            Epoch(1),
            &[
                (
                    RelationId(1),
                    &vec![(negative.clone(), -1), (positive.clone(), 1)]
                ),
                (RelationId(2), &vec![(safe.clone(), 1)])
            ]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), before);
    for (r, s) in [
        (vec![(positive.clone(), -1)], vec![]),
        (vec![], vec![(safe.clone(), -1)]),
    ] {
        assert_eq!(
            engine.apply_sources(Epoch(1), &[(RelationId(1), &r), (RelationId(2), &s)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(1));
        assert_eq!(engine.output(), before);
    }
    let r = vec![(negative, -1), (positive, 1)];
    let s = vec![(overflow, -1), (safe.clone(), 1)];
    let batches = [(RelationId(1), &r), (RelationId(2), &s)];
    let output = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
    let retry = engine.apply_sources(Epoch(1), &batches).unwrap().to_vec();
    assert_eq!(retry, vec![(output(0), -1), (output(2), 1)]);
    assert_eq!(retry, clean.apply_sources(Epoch(1), &batches).unwrap());
    let r = vec![];
    let s = vec![(safe, -1)];
    let batches = [(RelationId(1), &r), (RelationId(2), &s)];
    let delta = engine.apply_sources(Epoch(2), &batches).unwrap().to_vec();
    assert_eq!(delta, vec![(output(2), -1), (output(1), 1)]);
    assert_eq!(delta, clean.apply_sources(Epoch(2), &batches).unwrap());

    let sql = SQL.replace("WHERE t.x > 1", "WHERE false");
    let plan = bind_join(&sql, &relations).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(row(1), 1)]),
                (RelationId(2), &vec![(row(i64::MAX), 1)])
            ]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
}

#[test]
fn derived_union_fences_and_names() {
    let s = schema();
    let relations = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    for sql in [
        "SELECT SUM(t.x) FROM (SELECT u.v AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k) t",
        "SELECT COUNT(t.x) FROM (SELECT u.v AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k+1=z.k) t",
        "SELECT COUNT(t.x) FROM (SELECT u.v AS x FROM (SELECT k,v FROM r UNION SELECT k,v FROM s) u JOIN r z ON u.k=z.k) t",
        "SELECT COUNT(t.x) FROM (SELECT u.v AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k ORDER BY u.v) t",
        "SELECT COUNT(t.x) FROM (SELECT u.v AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k) t(x)",
    ] {
        assert!(bind_join(sql, &relations).is_err(), "{sql}");
    }
    let projected = bind_join(
        "SELECT u.v FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k",
        &relations,
    )
    .unwrap();
    let mut join = UnionJoinEngine::new(&projected, limits()).unwrap();
    let row = |v| Row::new(&s, vec![Value::BigInt(1), Value::BigInt(v)]).unwrap();
    let delta = join
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(row(5), 1)]),
                (RelationId(2), &vec![(row(7), 1)]),
            ],
        )
        .unwrap()
        .to_vec();
    let output = |v| Row::new(projected.schema(), vec![Value::BigInt(v)]).unwrap();
    assert_eq!(delta, vec![(output(5), 1), (output(7), 1)]);
    let unknown = SQL.replace("t.x > 1", "other.x > 1");
    assert!(matches!(
        bind_join(&unknown, &relations),
        Err(BindError::UnknownRelation)
    ));
    let wrong_alias = SQL
        .replace(
            "SELECT k,v FROM r UNION ALL SELECT k,v FROM s",
            "SELECT k AS first,v FROM r UNION ALL SELECT k AS second,v FROM s",
        )
        .replace("u.k=z.k", "u.second=z.k");
    assert!(matches!(
        bind_join(&wrong_alias, &relations),
        Err(BindError::UnknownField(_))
    ));
}
