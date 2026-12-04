//! SQL-bound UNION JOIN COUNT complete epochs with independent raw cuts.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
fn schema(nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, id: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn bag(p: &rock_algebra::Plan, grouped: bool, n: i64) -> BTreeMap<Row, i64> {
    let mut values = vec![];
    if grouped {
        values.push(Value::BigInt(7));
    }
    values.push(Value::BigInt(n));
    BTreeMap::from([(Row::new(p.schema(), values).unwrap(), 1)])
}
#[test]
fn repeated_source_self_fanout_and_retry() {
    let s = schema(true);
    let rel = [Relation {
        name: "r",
        id: RelationId(1),
        schema: &s,
    }];
    let sql = "SELECT COUNT(*) FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM r) u JOIN r t ON u.k = t.k";
    let p = bind_join(sql, &rel).unwrap();
    let a = row(&s, 1, Some(1));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut observed = BTreeMap::new();
    add(&mut observed, e.output());
    assert_eq!(observed, bag(&p, false, 0));
    let one = vec![(a.clone(), 1)];
    add(
        &mut observed,
        e.apply_sources(Epoch(0), &[(RelationId(1), &one)]).unwrap(),
    );
    assert_eq!(observed, bag(&p, false, 2));
    let before = e.output().to_vec();
    let invalid = vec![(a.clone(), -2)];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &invalid)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    add(
        &mut observed,
        e.apply_sources(Epoch(1), &[(RelationId(1), &one)]).unwrap(),
    );
    assert_eq!(observed, bag(&p, false, 8));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(a, 2)])]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        observed
    );
}
#[test]
fn bound_nullable_union_wide_count_and_star_overflow() {
    let (r, s) = (schema(true), schema(true));
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &r,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let query = |count: &str| {
        format!(
            "SELECT u.k, {count} FROM (SELECT k, v FROM r UNION ALL SELECT k, v FROM r) u JOIN s t ON u.k = t.k GROUP BY u.k"
        )
    };
    let p = bind_join(&query("COUNT(u.v)"), &rel).unwrap();
    let star = bind_join(&query("COUNT(*)"), &rel).unwrap();
    let rr = (1..=3)
        .map(|i| (row(&r, i, None), i64::MAX))
        .collect::<Vec<_>>();
    let ss = vec![(row(&s, 1, Some(1)), i64::MAX)];
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let mut observed = BTreeMap::new();
    add(
        &mut observed,
        e.apply_sources(Epoch(0), &[(RelationId(1), &rr), (RelationId(2), &ss)])
            .unwrap(),
    );
    assert_eq!(observed, bag(&p, true, 0));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), rr.clone()), (RelationId(2), ss.clone())]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        observed
    );
    let mut e = JoinCountEngine::new(&star, limits()).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &rr), (RelationId(2), &ss)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    let one = vec![(row(&r, 9, None), 1)];
    let other = vec![(row(&s, 9, Some(1)), 1)];
    let mut observed = BTreeMap::new();
    add(
        &mut observed,
        e.apply_sources(Epoch(0), &[(RelationId(1), &one), (RelationId(2), &other)])
            .unwrap(),
    );
    assert_eq!(observed, bag(&star, true, 2));
}

#[test]
fn first_branch_aliases_nullable_widening_and_overlapping_source_ids() {
    let (r, s) = (schema(false), schema(true));
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &r,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let sql = "SELECT u.left_key, COUNT(u.left_value) FROM (SELECT k AS left_key, v AS left_value FROM r UNION ALL SELECT k AS other_key, v AS other_value FROM s) u JOIN r t ON u.left_key = t.k GROUP BY u.left_key";
    let p = bind_join(sql, &rel).unwrap();
    let a = row(&r, 1, Some(3));
    let b = row(&s, 2, None);
    let (rr, ss) = (vec![(a.clone(), 1)], vec![(b.clone(), 1)]);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut observed = BTreeMap::new();
    add(&mut observed, e.output());
    add(
        &mut observed,
        e.apply_sources(Epoch(0), &[(RelationId(1), &rr), (RelationId(2), &ss)])
            .unwrap(),
    );
    assert_eq!(observed, bag(&p, true, 1));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), rr), (RelationId(2), ss)]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        observed
    );
}

#[test]
fn branch_filter_masks_expression_and_invalid_retractions_retry() {
    let (r, s) = (schema(true), schema(true));
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &r,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let sql = "SELECT COUNT(u.v) FROM (SELECT k, v + 1 AS v FROM r WHERE k > 0 UNION ALL SELECT k, v FROM s) u JOIN s t ON u.k = t.k";
    let p = bind_join(sql, &rel).unwrap();
    let make = |schema: &Schema, key, id, value| {
        Row::new(
            schema,
            vec![Value::BigInt(key), Value::BigInt(id), Value::BigInt(value)],
        )
        .unwrap()
    };
    let hidden = make(&r, 0, 1, i64::MAX);
    let other = make(&s, 0, 1, 1);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut observed = bag(&p, false, 0);
    add(
        &mut observed,
        e.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(hidden.clone(), 1)]),
                (RelationId(2), &vec![(other, 1)]),
            ],
        )
        .unwrap(),
    );
    assert_eq!(observed, bag(&p, false, 1));
    let before = e.output().to_vec();
    let bad = make(&r, 5, 2, i64::MAX);
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(hidden.clone(), -2), (bad.clone(), 1)]),
                (RelationId(2), &vec![])
            ]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &vec![(bad, 1)]), (RelationId(2), &vec![])]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &vec![(hidden, -1)]),
                (RelationId(2), &vec![])
            ]
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn multikey_join_checks_both_keys_and_source_ids() {
    let (r, s) = (schema(true), schema(true));
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &r,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let sql = "SELECT COUNT(*) FROM (SELECT k, id, v FROM r UNION ALL SELECT k, id, v FROM s) u JOIN r t ON u.k = t.k AND u.id = t.id";
    let p = bind_join(sql, &rel).unwrap();
    let a = row(&r, 1, Some(1));
    let b = row(&s, 2, Some(1));
    let rr = vec![(a.clone(), 1)];
    let ss = vec![(b.clone(), 1)];
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &rr), (RelationId(1), &rr)]),
        Err(Error::WrongSource)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let mut observed = bag(&p, false, 0);
    add(
        &mut observed,
        e.apply_sources(Epoch(0), &[(RelationId(2), &ss), (RelationId(1), &rr)])
            .unwrap(),
    );
    assert_eq!(observed, bag(&p, false, 1));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), rr), (RelationId(2), ss)]),
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        observed
    );
}
