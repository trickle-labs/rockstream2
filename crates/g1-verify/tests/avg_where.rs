//! SQL WHERE over direct BIGINT/DECIMAL AVG uses existing filtered source state.
use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgChanges, AvgEngine, AvgRow, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

fn field(id: u64, name: &str, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    }
}
fn schema() -> Schema {
    Schema::new(vec![
        field(1, "g", LogicalType::BigInt, false),
        field(2, "v", LogicalType::BigInt, true),
        field(3, "flag", LogicalType::Boolean, true),
        field(4, "tag", LogicalType::BigInt, false),
    ])
    .unwrap()
}
fn row(g: i64, v: Option<i64>, flag: Option<bool>, tag: i64) -> Row {
    Row::new(
        &schema(),
        vec![
            Value::BigInt(g),
            v.map_or(Value::Null, Value::BigInt),
            flag.map_or(Value::Null, Value::Boolean),
            Value::BigInt(tag),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 2_000_000_000,
    }
}
fn add(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
    for (r, w) in changes.iter() {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn value_key(values: &[Value]) -> String {
    let [v] = values else {
        panic!("unexpected result")
    };
    match v {
        Value::Null => "NULL".into(),
        Value::Numeric(n) => format!("{}@{}", n, n.scale()),
        _ => panic!("not numeric"),
    }
}
fn render(bag: &BTreeMap<AvgRow, i64>) -> BTreeMap<String, i64> {
    bag.iter()
        .map(|(r, w)| (value_key(r.values()), *w))
        .collect()
}
fn reference(p: &rock_algebra::Plan, rows: Vec<(Row, i64)>) -> BTreeMap<String, i64> {
    evaluate_avg_representations(
        p,
        &Sources::from([(RelationId(1), rows)]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 100_000_000,
        },
    )
    .unwrap()
    .iter()
    .map(|(r, w)| (value_key(r.values()), *w))
    .collect()
}

#[test]
fn grouped_expression_masks_excluded_rows_and_retries() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items WHERE flag GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let a = row(1, Some(1), Some(true), 1);
    let b = row(2, Some(1), Some(true), 2);
    let null = row(3, None, Some(true), 3);
    let hidden = row(4, Some(i64::MAX), Some(false), 4);
    let unknown = row(5, Some(i64::MAX), None, 5);
    let rows = vec![
        (a.clone(), 1),
        (b.clone(), 1),
        (null.clone(), 1),
        (hidden.clone(), 1),
        (unknown.clone(), 1),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &rows).unwrap());
    let expected = BTreeMap::from([("2.0000000000000000@16".into(), 2), ("NULL".into(), 1)]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows.clone()), expected);
    let before = e
        .output()
        .iter()
        .map(|(r, n)| (r.to_owned(), n))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(hidden.clone(), -2)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let bad = row(4, Some(i64::MAX), Some(true), 4);
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(hidden.clone(), -1), (bad, 1)]
        )
        .err(),
        Some(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, n)| (r.to_owned(), n))
            .collect::<Vec<_>>(),
        before
    );
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1), (hidden, -1)])
            .unwrap(),
    );
    let expected = BTreeMap::from([("2.0000000000000000@16".into(), 1), ("NULL".into(), 1)]);
    assert_eq!(render(&bag), expected);
    assert_eq!(
        reference(&p, vec![(b, 1), (null, 1), (unknown, 1)]),
        expected
    );
}

#[test]
fn ungrouped_decimal_where_observes_null_and_false() {
    use rock_core::decimal::{Decimal, DecimalType};
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        field(1, "v", LogicalType::Decimal(ty), true),
        field(2, "flag", LogicalType::Boolean, true),
    ])
    .unwrap();
    let p = bind(
        "SELECT AVG(v) FROM items WHERE flag",
        "items",
        RelationId(1),
        s.clone(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(render(&bag), BTreeMap::from([("NULL".into(), 1)]));
    let r = |v: Option<i128>, flag: Option<bool>| {
        Row::new(
            &s,
            vec![
                v.map_or(Value::Null, |x| {
                    Value::Decimal(Decimal::new(ty, x).unwrap())
                }),
                flag.map_or(Value::Null, Value::Boolean),
            ],
        )
        .unwrap()
    };
    let rows = vec![
        (r(Some(125), Some(true)), 1),
        (r(None, Some(true)), 1),
        (r(Some(999), Some(false)), 1),
        (r(Some(999), None), 1),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &rows).unwrap());
    let expected = BTreeMap::from([("1.25000000000000000000@20".into(), 1)]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows), expected);
}

#[test]
fn filtered_key_drop_preserves_scale_only_replacement() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items WHERE flag GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let k = 99_999_999i64;
    let a = row(1, Some(0), Some(true), 1);
    let b = row(1, Some(1), Some(true), 2);
    let c = row(2, Some(0), Some(true), 1);
    let d = row(2, Some(1), Some(true), 2);
    let hidden = row(3, Some(i64::MAX), Some(false), 3);
    let mut rows = vec![
        (a.clone(), 9999),
        (b.clone(), 1),
        (c, 9999 * k),
        (d, k),
        (hidden, 1),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &rows).unwrap());
    let expected = BTreeMap::from([
        ("1.00010000000000000000@20".into(), 1),
        ("1.0001000000000000@16".into(), 1),
    ]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows.clone()), expected);
    let changes = vec![(a, 9999 * (k - 1)), (b, k - 1)];
    let emitted = e.apply(Epoch(1), RelationId(1), &changes).unwrap();
    let mut delta = BTreeMap::new();
    add(&mut delta, emitted);
    assert_eq!(
        render(&delta),
        BTreeMap::from([
            ("1.00010000000000000000@20".into(), -1),
            ("1.0001000000000000@16".into(), 1)
        ])
    );
    add(&mut bag, emitted);
    rows[0].1 = 9999 * k;
    rows[1].1 = k;
    let expected = BTreeMap::from([("1.0001000000000000@16".into(), 2)]);
    assert_eq!(render(&bag), expected);
    assert_eq!(reference(&p, rows), expected);
}

#[test]
fn fixed_limits_reject_after_nonempty_filtered_avg_and_retry() {
    let p = bind(
        "SELECT AVG(v + 1) FROM items WHERE flag",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let seed = row(1, Some(2), Some(true), 1);
    let next = row(1, Some(4), Some(true), 2);
    let first = vec![(seed.clone(), 1)];
    let small = vec![(next.clone(), 1)];
    let remove = vec![(seed, -1), (next, -1)];
    let large: Vec<_> = (10..26)
        .map(|i| (row(1, Some(2), Some(true), i), 1))
        .collect();
    for is_bytes in [true, false] {
        let make_limits = |n| {
            let mut b = limits();
            if is_bytes {
                b.bytes = n
            } else {
                b.work = n
            };
            b
        };
        let fits = |n| {
            let Ok(mut e) = AvgEngine::new(&p, make_limits(n)) else {
                return false;
            };
            e.apply(Epoch(0), RelationId(1), &first).is_ok()
                && e.apply(Epoch(1), RelationId(1), &small).is_ok()
                && e.apply(Epoch(2), RelationId(1), &remove).is_ok()
        };
        let mut low = 0;
        let mut high = if is_bytes {
            limits().bytes
        } else {
            limits().work
        };
        assert!(fits(high));
        while low + 1 < high {
            let mid = low + (high - low) / 2;
            if fits(mid) { high = mid } else { low = mid }
        }
        let mut e = AvgEngine::new(&p, make_limits(high)).unwrap();
        let mut clean = AvgEngine::new(&p, make_limits(high)).unwrap();
        let own = |d: AvgChanges<'_>| d.iter().map(|(r, n)| (r.to_owned(), n)).collect::<Vec<_>>();
        let mut bag = BTreeMap::new();
        add(&mut bag, e.output());
        assert_eq!(
            own(e.apply(Epoch(0), RelationId(1), &first).unwrap()),
            own(clean.apply(Epoch(0), RelationId(1), &first).unwrap())
        );
        add(&mut bag, e.output());
        assert_eq!(
            render(&bag),
            BTreeMap::from([("3.0000000000000000@16".into(), 1)])
        );
        let before = own(e.output());
        let err = if is_bytes {
            Error::ByteLimit
        } else {
            Error::WorkLimit
        };
        assert_eq!(e.apply(Epoch(1), RelationId(1), &large).err(), Some(err));
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(own(e.output()), before);
        assert_eq!(
            own(e.apply(Epoch(1), RelationId(1), &small).unwrap()),
            own(clean.apply(Epoch(1), RelationId(1), &small).unwrap())
        );
        add(&mut bag, e.output());
        assert_eq!(
            render(&bag),
            BTreeMap::from([("4.0000000000000000@16".into(), 1)])
        );
        let rejected = large.last().unwrap().0.clone();
        let before = own(e.output());
        assert_eq!(
            e.apply(Epoch(2), RelationId(1), &vec![(rejected, -1)])
                .err(),
            Some(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        assert_eq!(own(e.output()), before);
        assert_eq!(
            own(e.apply(Epoch(2), RelationId(1), &remove).unwrap()),
            own(clean.apply(Epoch(2), RelationId(1), &remove).unwrap())
        );
        add(&mut bag, e.output());
        assert_eq!(render(&bag), BTreeMap::from([("NULL".into(), 1)]));
    }
}

#[test]
fn ungrouped_bigint_column_excludes_false_and_unknown_predicates() {
    let p = bind(
        "SELECT AVG(v) FROM items WHERE flag",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(render(&bag), BTreeMap::from([("NULL".into(), 1)]));
    let hidden = row(1, Some(8), Some(false), 1);
    let unknown = row(2, Some(9), None, 2);
    let yes = row(3, Some(-2), Some(true), 3);
    let excluded = vec![(hidden.clone(), 1), (unknown.clone(), 1)];
    assert!(
        e.apply(Epoch(0), RelationId(1), &excluded)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reference(&p, excluded.clone()),
        BTreeMap::from([("NULL".into(), 1)])
    );
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(yes.clone(), 1)])
            .unwrap(),
    );
    let expected = BTreeMap::from([("-2.0000000000000000@16".into(), 1)]);
    assert_eq!(render(&bag), expected);
    let mut rows = excluded;
    rows.push((yes, 1));
    assert_eq!(reference(&p, rows), expected);
}

#[test]
fn avg_where_does_not_admit_modifiers_or_join_derived_inputs() {
    use rock_sql::BindError;
    assert!(
        bind(
            "SELECT AVG(v), COUNT(*) FROM items WHERE flag",
            "items",
            RelationId(1),
            schema()
        )
        .is_ok()
    );
    for sql in [
        "SELECT AVG(DISTINCT v) FROM items WHERE flag",
        "SELECT AVG(v) FILTER (WHERE flag) FROM items",
        "SELECT AVG(v) FROM (SELECT v FROM items UNION ALL SELECT v FROM items) AS x WHERE v > 0",
    ] {
        assert!(
            bind(sql, "items", RelationId(1), schema()).is_err(),
            "{sql}"
        );
    }
    assert_eq!(
        bind(
            "SELECT AVG(flag) FROM items WHERE flag",
            "items",
            RelationId(1),
            schema()
        ),
        Err(BindError::Unsupported)
    );
}
