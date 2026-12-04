//! Representation-aware SQL AVG histories; the ordinary bag reference rejects projected DECIMAL AVG.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgEngine, AvgRow, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(DecimalType::new(1, 0).unwrap()),
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(g: i64, v: Option<i128>) -> Row {
    Row::new(
        &schema(),
        vec![
            Value::BigInt(g),
            v.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(DecimalType::new(1, 0).unwrap(), n).unwrap())
            }),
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
        work: 100_000_000,
    }
}
fn add(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
    for (r, w) in changes.iter() {
        *bag.entry(r.to_owned()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn rendered(bag: &BTreeMap<AvgRow, i64>) -> Vec<(String, i64)> {
    bag.iter()
        .map(|(r, w)| {
            (
                match r.values() {
                    [Value::Null] => "NULL".into(),
                    [Value::Numeric(n)] => n.to_string(),
                    _ => panic!("unexpected output"),
                },
                *w,
            )
        })
        .collect()
}

#[test]
fn grouped_key_drop_keeps_equal_averages_with_distinct_scales() {
    let p = bind(
        "SELECT AVG(v) AS mean FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    assert_eq!(p.schema().fields()[0].name, "mean");
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    let (a, b, c, d) = (
        row(1, Some(1)),
        row(1, Some(2)),
        row(2, Some(1)),
        row(2, Some(2)),
    );
    let k = 99_999_999i64;
    let delta = vec![
        (a.clone(), 9999),
        (b.clone(), 1),
        (c.clone(), 9999 * k),
        (d.clone(), k),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &delta).unwrap());
    assert_eq!(
        rendered(&bag),
        vec![
            ("1.0001000000000000".into(), 1),
            ("1.00010000000000000000".into(), 1)
        ]
    );
    let previous = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -10000)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        previous
    );
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -9999), (b, -1)])
            .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("1.0001000000000000".into(), 1)]);
    let (x, y) = (row(3, Some(1)), row(3, Some(2)));
    add(
        &mut bag,
        e.apply(
            Epoch(2),
            RelationId(1),
            &vec![(x.clone(), 9999 * k), (y.clone(), k)],
        )
        .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("1.0001000000000000".into(), 2)]);
    add(
        &mut bag,
        e.apply(Epoch(3), RelationId(1), &vec![(x, -9999 * k), (y, -k)])
            .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("1.0001000000000000".into(), 1)]);
}

#[test]
fn projected_output_limit_rejects_and_retries_same_epoch() {
    let p = bind(
        "SELECT AVG(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut l = limits();
    l.output_rows = 1;
    let mut e = AvgEngine::new(&p, l).unwrap();
    let (a, b) = (row(1, Some(1)), row(2, Some(2)));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1), (b, 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    let mut bag = BTreeMap::new();
    add(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &vec![(a, 1)]).unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("1.00000000000000000000".into(), 1)]);
}

#[test]
fn zero_scale_collision_matches_postgresql_raw_expectations() {
    let p = bind(
        "SELECT AVG(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    let (a, b) = (row(1, Some(0)), row(2, Some(0)));
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 10000)],
        )
        .unwrap(),
    );
    assert_eq!(
        rendered(&bag),
        vec![
            (format!("0.{}", "0".repeat(20)), 1),
            (format!("0.{}", "0".repeat(24)), 1)
        ]
    );
    let changes = e.apply(Epoch(1), RelationId(1), &vec![(b, -9999)]).unwrap();
    let delta: Vec<_> = changes.iter().map(|(r, w)| (r.to_owned(), w)).collect();
    assert_eq!(delta.len(), 2);
    assert!(
        delta
            .iter()
            .any(|(r, w)| *w == -1 && matches!(r.values(), [Value::Numeric(n)] if n.scale() == 24))
    );
    assert!(
        delta
            .iter()
            .any(|(r, w)| *w == 1 && matches!(r.values(), [Value::Numeric(n)] if n.scale() == 20))
    );
    add(&mut bag, changes);
    assert_eq!(rendered(&bag), vec![(format!("0.{}", "0".repeat(20)), 2)]);
    add(
        &mut bag,
        e.apply(Epoch(2), RelationId(1), &vec![(a, -1)]).unwrap(),
    );
    assert_eq!(rendered(&bag), vec![(format!("0.{}", "0".repeat(20)), 1)]);
}

#[test]
fn projected_work_and_byte_rejections_keep_epoch_and_source_uncommitted() {
    let p = bind(
        "SELECT AVG(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let rock_algebra::Node::Project { input: direct, .. } = p.node() else {
        panic!("projection")
    };
    let a = row(1, Some(1));
    for work in [false, true] {
        let (mut lo, mut hi) = (1usize, if work { limits().work } else { limits().bytes });
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut bound = limits();
            if work {
                bound.work = mid;
            } else {
                bound.bytes = mid;
            }
            let accepted = AvgEngine::new(&p, bound).is_ok_and(|mut e| {
                e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                    .is_ok()
            });
            if accepted {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        let mut bound = limits();
        if work {
            bound.work = lo - 1;
        } else {
            bound.bytes = lo - 1;
        }
        let mut e = AvgEngine::new(&p, bound).unwrap();
        let mut baseline = AvgEngine::new(direct, bound).unwrap();
        assert!(
            baseline
                .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .is_ok()
        );
        let error = if work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(
            e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
            Err(error)
        );
        assert_eq!(e.epoch(), Epoch(0));
        assert!(e.output().is_empty());
        assert!(
            e.apply(Epoch(0), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
    }
}

#[test]
fn decimal_avg_sql_unsupported_shapes_and_reference_boundary_remain_closed() {
    use rock_algebra::{EvaluationError, ReferenceLimits, Sources, evaluate};
    use rock_sql::BindError;
    for sql in [
        "SELECT AVG(DISTINCT v) FROM items",
        "SELECT AVG(v + 1) FROM items",
        "SELECT AVG(v) FILTER (WHERE g > 0) FROM items",
    ] {
        assert!(
            bind(sql, "items", RelationId(1), schema()).is_err(),
            "{sql}"
        );
    }
    let paired = bind(
        "SELECT AVG(v), COUNT(*) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut paired_engine = rock_engine::OrderedAvgEngine::new(&paired, limits()).unwrap();
    let changes = paired_engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(1, Some(1)), 1), (row(2, Some(2)), 1)],
        )
        .unwrap();
    assert!(changes.iter().any(|(r, w)| w == 1 && matches!(r.values(), [Value::Numeric(v), Value::BigInt(2)] if v.to_string() == "1.5000000000000000")));
    assert_eq!(
        bind(
            "SELECT AVG(v) FROM items JOIN items b ON items.g = b.g",
            "items",
            RelationId(1),
            schema()
        ),
        Err(BindError::Unsupported)
    );
    let p = bind("SELECT AVG(v) FROM items", "items", RelationId(1), schema()).unwrap();
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![])]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 100_000_000
            }
        ),
        Err(EvaluationError::UnsupportedPlan)
    );
}

#[test]
fn projected_wide_average_collides_by_representation_and_retries_byte_limit() {
    let ty = DecimalType::new(1, -1000).unwrap();
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: false,
        },
    ])
    .unwrap();
    let make = |g, v| {
        Row::new(
            &s,
            vec![
                Value::BigInt(g),
                Value::Decimal(Decimal::new(ty, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let p = bind(
        "SELECT AVG(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        s.clone(),
    )
    .unwrap();
    let rock_algebra::Node::Project { input: direct, .. } = p.node() else {
        panic!("projection")
    };
    let (one, zero) = (make(1, 1), make(1, 0));
    let input = vec![(one.clone(), 1), (zero.clone(), 2)];
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &input).unwrap());
    assert_eq!(rendered(&bag), vec![("3".repeat(1000), 1)]);
    let second = vec![(make(2, 1), 1), (make(2, 0), 2)];
    add(&mut bag, e.apply(Epoch(1), RelationId(1), &second).unwrap());
    assert_eq!(rendered(&bag), vec![("3".repeat(1000), 2)]);
    add(
        &mut bag,
        e.apply(
            Epoch(2),
            RelationId(1),
            &vec![(one.clone(), -1), (zero, -2)],
        )
        .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("3".repeat(1000), 1)]);
    let (mut lo, mut hi) = (1usize, limits().bytes);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut bound = limits();
        bound.bytes = mid;
        let ok = AvgEngine::new(&p, bound)
            .is_ok_and(|mut e| e.apply(Epoch(0), RelationId(1), &input).is_ok());
        if ok {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut bound = limits();
    bound.bytes = lo - 1;
    let mut rejected = AvgEngine::new(&p, bound).unwrap();
    let mut baseline = AvgEngine::new(direct, bound).unwrap();
    assert!(baseline.apply(Epoch(0), RelationId(1), &input).is_ok());
    assert_eq!(
        rejected.apply(Epoch(0), RelationId(1), &input),
        Err(Error::ByteLimit)
    );
    assert_eq!(rejected.epoch(), Epoch(0));
    assert!(rejected.output().is_empty());
    assert!(
        rejected
            .apply(Epoch(0), RelationId(1), &vec![(make(1, 0), 1)])
            .is_ok()
    );
    assert_eq!(
        rejected.apply(Epoch(1), RelationId(1), &vec![(one, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn projected_decimal_avg_reference_matches_actual_epoch_cuts() {
    use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
    let plan = bind(
        "SELECT AVG(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut engine = AvgEngine::new(&plan, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, engine.output());
    let reference = |rows: Vec<(Row, i64)>| {
        let output = evaluate_avg_representations(
            &plan,
            &Sources::from([(RelationId(1), rows)]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let mut out = output
            .iter()
            .map(|(r, w)| {
                let [Value::Numeric(n)] = r.values() else {
                    panic!("numeric average")
                };
                (n.to_string(), *w)
            })
            .collect::<Vec<_>>();
        out.sort();
        out
    };
    assert_eq!(rendered(&bag), reference(vec![]));
    let (a, b) = (row(1, Some(0)), row(2, Some(0)));
    add(
        &mut bag,
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 1), (b.clone(), 10000)],
            )
            .unwrap(),
    );
    let expected = vec![
        (format!("0.{}", "0".repeat(20)), 1),
        (format!("0.{}", "0".repeat(24)), 1),
    ];
    assert_eq!(rendered(&bag), expected);
    assert_eq!(
        rendered(&bag),
        reference(vec![(a.clone(), 1), (b.clone(), 10000)])
    );
    let previous = engine
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(b.clone(), -10001)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        previous
    );
    add(
        &mut bag,
        engine
            .apply(Epoch(1), RelationId(1), &vec![(b.clone(), -9999)])
            .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![(format!("0.{}", "0".repeat(20)), 2)]);
    assert_eq!(
        rendered(&bag),
        reference(vec![(a.clone(), 1), (b.clone(), 1)])
    );
    add(
        &mut bag,
        engine
            .apply(Epoch(2), RelationId(1), &vec![(a, -1), (b, -1)])
            .unwrap(),
    );
    assert!(bag.is_empty());
    assert_eq!(rendered(&bag), reference(vec![]));
}
