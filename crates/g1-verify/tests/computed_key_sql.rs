//! SQL-bound total computed join keys share the typed join/count path.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    }
}
fn left() -> Schema {
    Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "v", LogicalType::BigInt, true),
    ])
    .unwrap()
}
fn right() -> Schema {
    Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "enabled", LogicalType::Boolean, true),
    ])
    .unwrap()
}
fn lr(id: i64, v: Option<i64>) -> Row {
    Row::new(
        &left(),
        vec![Value::BigInt(id), v.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn rr(id: i64, v: Option<bool>) -> Row {
    Row::new(
        &right(),
        vec![Value::BigInt(id), v.map_or(Value::Null, Value::Boolean)],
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
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, n) in d {
        *b.entry(r.clone()).or_default() += n;
    }
    b.retain(|_, n| *n != 0);
}
#[test]
fn bound_total_key_count_matches_raw_and_reference_cuts() {
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
        &rel,
    )
    .unwrap();
    let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(bag, BTreeMap::from([(out(0), 1)]));
    let (a, b, n, x, y) = (
        lr(1, Some(1)),
        lr(2, Some(-1)),
        lr(3, None),
        rr(1, Some(true)),
        rr(2, Some(false)),
    );
    let initial = vec![(a.clone(), 2), (b.clone(), 1), (n.clone(), 1)];
    let other = vec![(x.clone(), 3), (y.clone(), 1)];
    add(&mut bag, e.apply(Epoch(0), &initial, &other).unwrap());
    assert_eq!(bag, BTreeMap::from([(out(7), 1)]));
    let sources = Sources::from([(RelationId(1), initial), (RelationId(2), other)]);
    assert_eq!(
        evaluate(
            &p,
            &sources,
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000
            }
        )
        .unwrap(),
        bag
    );
    let previous = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(lr(99, Some(1)), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), previous);
    add(
        &mut bag,
        e.apply(Epoch(1), &vec![(a, -1)], &vec![(x, -1)]).unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(out(3), 1)]));
}

#[test]
fn source_side_binding_and_unsupported_shapes_are_explicit() {
    use rock_sql::BindError;
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    for sql in [
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON r.enabled = (l.v > 0)",
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = (r.id > 0)",
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled WHERE r.id > 0",
    ] {
        let p = bind_join(sql, &rel).unwrap();
        assert!(JoinCountEngine::new(&p, limits()).is_ok(), "{sql}");
    }
    for sql in [
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v + 1) = r.id",
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > r.id) = r.enabled",
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = (l.id > 0)",
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = TRUE",
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (CAST(l.v AS DECIMAL(8,1)) > 0) = r.enabled",
        "SELECT COUNT(*) FROM lefts l JOIN lefts x ON (l.v > 0) = (x.v > 0)",
    ] {
        assert!(bind_join(sql, &rel).is_err(), "{sql}");
    }
    assert!(matches!(
        bind_join(
            "SELECT COUNT(*) FROM lefts l JOIN rights r ON (id > 0) = r.enabled",
            &rel
        ),
        Err(BindError::AmbiguousField(_))
    ));
    assert!(matches!(
        bind_join(
            "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.missing > 0) = r.enabled",
            &rel
        ),
        Err(BindError::UnknownField(_))
    ));
}

#[test]
fn source_schema_validation_and_hidden_output_names_hold() {
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
        &rel,
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let before = e.output().to_vec();
    assert!(matches!(
        e.apply(Epoch(0), &vec![(rr(1, Some(true)), 0)], &vec![]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(
        e.apply(
            Epoch(0),
            &vec![(lr(1, Some(1)), 1)],
            &vec![(rr(1, Some(true)), 1)]
        )
        .is_ok()
    );
    assert_eq!(
        bind_join(
            "SELECT l.__join_key FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
            &rel
        ),
        Err(rock_sql::BindError::UnknownField("__join_key".into()))
    );
}

#[test]
fn post_join_filter_masks_count_expression_overflow() {
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let prefix = "SELECT COUNT(l.v + 1) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled";
    let p = bind_join(prefix, &rel).unwrap();
    let masked = bind_join(&format!("{prefix} WHERE FALSE"), &rel).unwrap();
    let bad = lr(1, Some(i64::MAX));
    let good = lr(1, Some(4));
    let yes = rr(1, Some(true));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(yes.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(
        e.apply(Epoch(0), &vec![(good, 1)], &vec![(yes.clone(), 1)])
            .is_ok()
    );
    let mut filtered = JoinCountEngine::new(&masked, limits()).unwrap();
    let before = filtered.output().to_vec();
    assert!(
        filtered
            .apply(Epoch(0), &vec![(bad, 1)], &vec![(yes, 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        before,
        vec![(
            Row::new(masked.schema(), vec![Value::BigInt(0)]).unwrap(),
            1
        )]
    );
}

#[test]
fn fixed_limits_reject_after_nonempty_join_then_retry() {
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
        &rel,
    )
    .unwrap();
    let a = lr(1, Some(1));
    let b = lr(2, Some(1));
    let yes = rr(1, Some(true));
    let first = vec![(a.clone(), 1)];
    let rs = vec![(yes, 1)];
    let small = vec![(b.clone(), 1)];
    let remove = vec![(a, -1), (b, -1)];
    let large: Vec<_> = (10..26).map(|i| (lr(i, Some(1)), 1)).collect();
    for bytes in [true, false] {
        let bound = |n| {
            let mut b = limits();
            if bytes {
                b.bytes = n
            } else {
                b.work = n
            };
            b
        };
        let fits = |n| {
            let Ok(mut e) = JoinCountEngine::new(&p, bound(n)) else {
                return false;
            };
            e.apply(Epoch(0), &first, &rs).is_ok()
                && e.apply(Epoch(1), &small, &vec![]).is_ok()
                && e.apply(Epoch(2), &remove, &vec![]).is_ok()
        };
        let mut low = 0;
        let mut high = if bytes { limits().bytes } else { limits().work };
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        let mut e = JoinCountEngine::new(&p, bound(high)).unwrap();
        let mut clean = JoinCountEngine::new(&p, bound(high)).unwrap();
        let out = |n| Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert_eq!(
            e.apply(Epoch(0), &first, &rs).unwrap(),
            clean.apply(Epoch(0), &first, &rs).unwrap()
        );
        add(&mut bag, e.output());
        assert_eq!(bag, BTreeMap::from([(out(1), 1)]));
        let before = e.output().to_vec();
        let expected = if bytes {
            Error::ByteLimit
        } else {
            Error::WorkLimit
        };
        assert_eq!(e.apply(Epoch(1), &large, &vec![]), Err(expected));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(1), &small, &vec![]).unwrap(),
            clean.apply(Epoch(1), &small, &vec![]).unwrap()
        );
        add(&mut bag, e.output());
        assert_eq!(bag, BTreeMap::from([(out(2), 1)]));
        let only_rejected = large.last().unwrap().0.clone();
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(2), &vec![(only_rejected, -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply(Epoch(2), &remove, &vec![]).unwrap(),
            clean.apply(Epoch(2), &remove, &vec![]).unwrap()
        );
        add(&mut bag, e.output());
        assert_eq!(bag, BTreeMap::from([(out(0), 1)]));
    }
}

#[test]
fn computed_key_parser_budget_and_public_alias_are_preserved() {
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(*) AS total FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
        &rel,
    )
    .unwrap();
    assert_eq!(p.schema().fields().len(), 1);
    assert_eq!(p.schema().fields()[0].name, "total");
    let sql = format!(
        "SELECT COUNT(*) FROM lefts l JOIN rights r ON {}",
        vec!["(l.v > 0) = r.enabled"; 40].join(" AND ")
    );
    assert_eq!(
        bind_join(&sql, &rel),
        Err(rock_sql::BindError::ResourceLimit)
    );
}

#[test]
fn computed_keys_do_not_open_numeric_sources_or_paired_sum() {
    let l = left();
    let decimal = rock_core::decimal::DecimalType::new(8, 2).unwrap();
    let r = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "enabled", LogicalType::Boolean, true),
        field(3, "amount", LogicalType::Decimal(decimal), true),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    assert!(
        bind_join(
            "SELECT COUNT(*), SUM(r.amount) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
            &rel
        )
        .is_err()
    );
    let n = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "v", LogicalType::BigInt, true),
        field(3, "payload", LogicalType::Numeric, true),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &n,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    assert_eq!(
        bind_join(
            "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled",
            &rel
        ),
        Err(rock_sql::BindError::Unsupported)
    );
}

#[test]
fn grouped_count_both_computed_sides_and_where_match_raw_reference() {
    let (l, r) = (left(), right());
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let sql = "SELECT l.id, COUNT(r.id) AS n FROM lefts l JOIN rights r ON (r.id > 0) = (l.v > 0) WHERE r.enabled GROUP BY l.id";
    let p = bind_join(sql, &rel).unwrap();
    let out = |id, n| Row::new(p.schema(), vec![Value::BigInt(id), Value::BigInt(n)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let a = lr(1, Some(1));
    let b = lr(2, Some(-1));
    let x = rr(1, Some(true));
    let y = rr(2, Some(false));
    let z = rr(-2, Some(true));
    let first = vec![(a.clone(), 2), (b.clone(), 1)];
    let right_first = vec![(x.clone(), 3), (y.clone(), 1)];
    add(&mut bag, e.apply(Epoch(0), &first, &right_first).unwrap());
    let expected = BTreeMap::from([(out(1, 6), 1)]);
    assert_eq!(bag, expected);
    let ref_limits = ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), first), (RelationId(2), right_first)]),
            ref_limits
        )
        .unwrap(),
        expected
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(lr(99, Some(1)), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    add(
        &mut bag,
        e.apply(
            Epoch(1),
            &vec![(a.clone(), -1)],
            &vec![(y, -1), (z.clone(), 1)],
        )
        .unwrap(),
    );
    let expected = BTreeMap::from([(out(1, 3), 1), (out(2, 1), 1)]);
    assert_eq!(bag, expected);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a, 1), (b, 1)]),
                (RelationId(2), vec![(x, 3), (z, 1)])
            ]),
            ref_limits
        )
        .unwrap(),
        expected
    );
}
