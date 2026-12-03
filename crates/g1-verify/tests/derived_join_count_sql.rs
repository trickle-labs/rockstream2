use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{BindError, Relation, bind_join, bind_relations};

const SQL: &str = "SELECT COUNT(t.x) FROM (SELECT r.value + 1 AS x FROM lefts l JOIN rights r ON l.id = r.id WHERE l.value > 0) AS t WHERE t.x > 0";
fn schema() -> Schema {
    Schema::new(
        ["id", "value"]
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
fn row(s: &Schema, id: Option<i64>, value: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            id.map_or(Value::Null, Value::BigInt),
            value.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 64,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
fn relations(s: &Schema) -> [Relation<'_>; 2] {
    [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: s,
        },
    ]
}
#[test]
fn original_sql_epochs_match_independent_raw_cuts_and_retry() {
    let s = schema();
    let plan = bind_join(SQL, &relations(&s)).unwrap();
    assert_eq!(plan, bind_relations(SQL, &relations(&s)).unwrap());
    let r = |id, v, n| (row(&s, id, v), n);
    let batches = [
        (
            vec![
                r(Some(1), Some(1), 2),
                r(Some(1), Some(0), 1),
                r(Some(1), None, 1),
                r(Some(2), Some(2), 1),
                r(None, Some(1), 1),
            ],
            vec![
                r(Some(1), Some(1), 2),
                r(Some(1), Some(-1), 1),
                r(Some(1), None, 1),
                r(Some(2), Some(0), 1),
                r(None, Some(1), 1),
            ],
        ),
        (
            vec![r(Some(1), Some(1), -1), r(Some(1), Some(2), 1)],
            vec![r(Some(1), Some(1), -1), r(Some(1), Some(2), 1)],
        ),
        (
            vec![r(Some(1), Some(0), -1), r(Some(1), Some(1), 1)],
            vec![r(Some(1), Some(-1), -1), r(Some(1), Some(0), 1)],
        ),
        (
            vec![
                r(Some(1), Some(1), -2),
                r(Some(1), Some(2), -1),
                r(Some(1), None, -1),
                r(Some(2), Some(2), -1),
                r(None, Some(1), -1),
            ],
            vec![
                r(Some(1), Some(1), -1),
                r(Some(1), Some(2), -1),
                r(Some(1), Some(0), -1),
                r(Some(1), None, -1),
                r(Some(2), Some(0), -1),
                r(None, Some(1), -1),
            ],
        ),
    ];
    let expected = [0, 5, 5, 10, 0];
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    let mut clean = JoinCountEngine::new(&plan, limits()).unwrap();
    let out = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
    assert_eq!(e.output(), &[(out(0), 1)]);
    for (i, (left, right)) in batches.iter().enumerate() {
        if i == 1 {
            let prior = e.output().to_vec();
            assert_eq!(
                e.apply(Epoch(i as u64), &vec![r(Some(99), Some(1), -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(i as u64));
            assert_eq!(e.output(), prior);
        }
        let delta = e.apply(Epoch(i as u64), left, right).unwrap().to_vec();
        assert_eq!(delta, clean.apply(Epoch(i as u64), left, right).unwrap());
        let want = if expected[i] == expected[i + 1] {
            vec![]
        } else {
            vec![(out(expected[i]), -1), (out(expected[i + 1]), 1)]
        };
        assert_eq!(delta, want);
    }
}
#[test]
fn derived_join_binder_fences_and_names() {
    let s = schema();
    for sql in [
        "SELECT COUNT(t.x) FROM (SELECT r.value AS x FROM lefts l JOIN rights r ON l.id = r.id) t WHERE q.x > 0",
        "SELECT COUNT(t.x) FROM (SELECT r.value AS x, l.value AS x FROM lefts l JOIN rights r ON l.id = r.id) t",
        "SELECT COUNT(t.x) FROM (SELECT COUNT(*) AS x FROM lefts l JOIN rights r ON l.id = r.id) t",
        "SELECT COUNT(t.x) FROM (SELECT r.value AS x FROM (SELECT id, value FROM lefts) l JOIN rights r ON l.id = r.id) t",
        "SELECT SUM(t.x) FROM (SELECT r.value AS x FROM lefts l JOIN rights r ON l.id = r.id) t",
        "SELECT COUNT(t.x) FROM (SELECT r.value AS x FROM lefts l JOIN rights r ON l.id = r.id) t(x)",
        "SELECT COUNT(t.x) FROM (SELECT value AS x FROM lefts UNION ALL SELECT value FROM rights) t WHERE t.x > 0",
        "SELECT COUNT(t.x) FROM (SELECT r.value AS x FROM lefts l JOIN rights r ON l.id = r.id ORDER BY r.value) t",
    ] {
        assert!(bind_join(sql, &relations(&s)).is_err(), "{sql}");
    }
    assert!(matches!(
        bind_join(
            "SELECT COUNT(t.x) FROM (SELECT r.value AS x FROM lefts l JOIN rights r ON l.id = r.id) t WHERE q.x > 0",
            &relations(&s)
        ),
        Err(BindError::UnknownRelation)
    ));
}

#[test]
fn ordered_filter_masks_overflow_and_failed_epoch_retries() {
    let s = schema();
    let plan = bind_join(SQL, &relations(&s)).unwrap();
    let out = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    let masked = row(&s, Some(1), Some(0));
    let passing = row(&s, Some(1), Some(1));
    let overflow = row(&s, Some(1), Some(i64::MAX));
    let safe = row(&s, Some(1), Some(2));
    assert!(
        e.apply(
            Epoch(0),
            &vec![(masked.clone(), 1)],
            &vec![(overflow.clone(), 1)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(masked.clone(), -1), (passing.clone(), 1)],
            &vec![]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(masked, -1), (passing, 1)],
            &vec![(overflow, -1), (safe, 1)]
        )
        .unwrap(),
        &[(out(0), -1), (out(1), 1)]
    );
}

#[test]
fn outer_false_filter_does_not_mask_prior_projection_error() {
    let s = schema();
    let sql = "SELECT COUNT(*) FROM (SELECT r.value + 1 AS x FROM lefts l JOIN rights r ON l.id = r.id) t WHERE false";
    let plan = bind_join(sql, &relations(&s)).unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(row(&s, Some(1), Some(1)), 1)],
            &vec![(row(&s, Some(1), Some(i64::MAX)), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(
            Epoch(0),
            &vec![(row(&s, Some(1), Some(1)), 1)],
            &vec![(row(&s, Some(1), Some(1)), 1)]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn derived_self_join_uses_one_source_epoch() {
    let s = schema();
    let sql = "SELECT COUNT(t.x) FROM (SELECT b.value AS x FROM lefts a JOIN lefts b ON a.id = b.id) t WHERE t.x > 0";
    let plan = bind_join(sql, &relations(&s)).unwrap();
    let out = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&plan, limits()).unwrap();
    let input = vec![(row(&s, Some(1), Some(2)), 2)];
    assert!(matches!(
        e.apply(Epoch(0), &input, &input),
        Err(Error::UnsupportedPlan)
    ));
    assert_eq!(
        e.apply_self(Epoch(0), &input).unwrap(),
        &[(out(0), -1), (out(4), 1)]
    );
}

#[test]
fn derived_join_respects_catalog_and_parser_limits() {
    let s = schema();
    let three = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
        Relation {
            name: "third",
            id: RelationId(3),
            schema: &s,
        },
    ];
    assert_eq!(bind_join(SQL, &three), Err(BindError::Unsupported));
    assert_eq!(bind_relations(SQL, &three), Err(BindError::Unsupported));
    let long = format!("{} {}", SQL, " ".repeat(65_537));
    assert_eq!(
        bind_join(&long, &relations(&s)),
        Err(BindError::ResourceLimit)
    );
    assert_eq!(
        bind_relations(&long, &relations(&s)),
        Err(BindError::ResourceLimit)
    );
}

#[test]
fn derived_join_composes_with_narrow_key_and_projection() {
    for (ty, value) in [
        (LogicalType::SmallInt, Value::SmallInt(i16::MIN)),
        (LogicalType::Integer, Value::Integer(i32::MIN)),
    ] {
        let s = Schema::new(vec![Field {
            id: FieldId(1),
            name: "n".into(),
            data_type: ty,
            nullable: true,
        }])
        .unwrap();
        let plan = bind_join(
            "SELECT COUNT(t.x) FROM (SELECT r.n AS x FROM lefts l JOIN rights r ON l.n = r.n) t",
            &relations(&s),
        )
        .unwrap();
        let out = |n| Row::new(plan.schema(), vec![Value::BigInt(n)]).unwrap();
        let row = Row::new(&s, vec![value]).unwrap();
        let null = Row::new(&s, vec![Value::Null]).unwrap();
        let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
        assert_eq!(
            engine
                .apply(
                    Epoch(0),
                    &vec![(row.clone(), 2), (null.clone(), 1)],
                    &vec![(row, 2), (null, 1)]
                )
                .unwrap(),
            &[(out(0), -1), (out(4), 1)]
        );
    }
}
