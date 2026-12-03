use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

#[test]
fn bound_direct_join_decimal_sum_constructs() {
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(
            2,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
        ),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT l.g, SUM(r.amount) FROM l JOIN r ON l.k = r.k GROUP BY l.g",
        &relations,
    )
    .unwrap();
    JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
}

#[test]
fn joined_sum_sql_fences_unproved_shapes() {
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(
            2,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
        ),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let cases = [
        "SELECT SUM(r.amount) FROM l JOIN r ON l.k + 1 = r.k",
        "SELECT SUM(r.amount) FROM l JOIN r ON l.k + 1 = r.k WHERE l.g > 0",
        "SELECT SUM(r.k) FROM l JOIN r ON l.k = r.k WHERE l.g > 0",
        "SELECT AVG(r.amount) FROM l JOIN r ON l.k = r.k WHERE l.g > 0",
        "SELECT SUM(DISTINCT r.amount) FROM l JOIN r ON l.k = r.k WHERE l.g > 0",
        "SELECT SUM(y.amount) FROM r x JOIN r y ON x.k = y.k WHERE x.k > 0",
        "SELECT SUM(u.amount) FROM (SELECT k, amount FROM r UNION ALL SELECT k, amount FROM r) u JOIN l ON u.k = l.k WHERE l.g > 0",
        "SELECT SUM(r.amount + 1) FROM l JOIN r ON l.k = r.k",
        "SELECT SUM(y.amount) FROM r x JOIN r y ON x.k = y.k",
    ];
    for sql in cases {
        assert!(bind_join(sql, &rel).is_err(), "unexpectedly admitted {sql}");
    }
    let filtered = bind_join(
        "SELECT SUM(r.amount) FROM l JOIN r ON l.k = r.k WHERE l.g > 0",
        &rel,
    )
    .unwrap();
    assert!(
        JoinCountEngine::new(
            &filtered,
            Limits {
                input_rows: 16,
                state_rows: 128,
                output_rows: 16,
                bytes: 1_000_000,
                work: 100_000_000
            }
        )
        .is_ok()
    );
    assert!(bind_join("SELECT AVG(r.amount) FROM l JOIN r ON l.k = r.k", &rel).is_ok());
    assert!(bind_join("SELECT SUM(k) FROM l JOIN r ON l.k = r.k", &rel).is_err());
    let plan = bind_join("SELECT SUM(r.k) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    use rock_core::{Epoch, Row, Value, decimal::Decimal};
    let left = Row::new(&l, vec![Value::BigInt(3), Value::BigInt(1)]).unwrap();
    let decimal = DecimalType::new(18, 2).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(3),
            Value::Decimal(Decimal::new(decimal, 100).unwrap()),
        ],
    )
    .unwrap();
    // This formerly fenced pair now uses ordered slots above the post-join filter.
    use rock_algebra::{ReferenceLimits, Sources, evaluate};
    use rock_core::scaled_numeric::ScaledNumeric;
    use std::collections::BTreeMap;
    let pair = bind_join(
        "SELECT COUNT(*), SUM(r.amount) FROM l JOIN r ON l.k = r.k WHERE l.g > 0",
        &rel,
    )
    .unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 1_000_000,
        work: 100_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 1_000_000,
        work: 100_000_000,
    };
    let mut paired = JoinCountEngine::new(&pair, limits).unwrap();
    let zero = Row::new(pair.schema(), vec![Value::BigInt(0), Value::Null]).unwrap();
    let two = Row::new(
        pair.schema(),
        vec![
            Value::BigInt(2),
            Value::Numeric(ScaledNumeric::new(200.into(), 2).unwrap()),
        ],
    )
    .unwrap();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(paired.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        evaluate(&pair, &empty, refs).unwrap(),
        BTreeMap::from([(zero.clone(), 1)])
    );
    let hidden = Row::new(&l, vec![Value::BigInt(3), Value::BigInt(0)]).unwrap();
    let left_batch = vec![(left.clone(), 2), (hidden.clone(), 1)];
    let right_batch = vec![(right.clone(), 1)];
    assert_eq!(
        paired.apply(Epoch(0), &left_batch, &right_batch).unwrap(),
        &[(zero.clone(), -1), (two.clone(), 1)]
    );
    let Value::Numeric(actual) = &paired.output()[1].0.values()[1] else {
        panic!("SUM")
    };
    assert_eq!(
        (actual.scale(), actual.display_scale(), actual.to_string()),
        (2, 2, "2.00".into())
    );
    let sources = Sources::from([(RelationId(1), left_batch), (RelationId(2), right_batch)]);
    assert_eq!(
        evaluate(&pair, &sources, refs).unwrap(),
        BTreeMap::from([(two.clone(), 1)])
    );
    assert_eq!(
        paired
            .apply(
                Epoch(1),
                &vec![(left.clone(), -2), (hidden, -1)],
                &vec![(right.clone(), -1)]
            )
            .unwrap(),
        &[(two, -1), (zero.clone(), 1)]
    );
    assert_eq!(
        evaluate(&pair, &empty, refs).unwrap(),
        BTreeMap::from([(zero, 1)])
    );
    let union = bind_join(
        "SELECT SUM(u.amount) FROM (SELECT k, amount FROM r UNION ALL SELECT k, amount FROM r) u JOIN l ON u.k = l.k", &rel
    ).unwrap();
    let mut union_engine = JoinCountEngine::new(
        &union,
        Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let union_delta = union_engine
        .apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &vec![(left.clone(), 2)]),
                (RelationId(2), &vec![(right.clone(), 1)]),
            ],
        )
        .unwrap();
    assert_eq!(union_delta.len(), 2);
    assert!(
        union_delta
            .iter()
            .any(|(row, weight)| row.values() == [Value::Null] && *weight == -1)
    );
    assert!(union_delta.iter().any(
        |(row, weight)| matches!(&row.values()[0], Value::Numeric(n) if n.to_string() == "4.00")
            && *weight == 1
    ));
    let delta = engine
        .apply(Epoch(0), &vec![(left, 2)], &vec![(right, 1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(
        delta
            .iter()
            .any(|(row, weight)| row.values() == [Value::Null] && *weight == -1)
    );
    assert!(delta.iter().any(|(row, weight)| matches!(&row.values()[0], Value::Numeric(n) if n.to_string() == "6" && n.scale() == 0) && *weight == 1));
}

#[test]
fn bound_positional_sources_preserve_wide_join_sum() {
    use rock_core::{Epoch, Row, Value, decimal::Decimal};
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: false,
    };
    let ty = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![f(1, "k", LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "id", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join("SELECT SUM(r.amount) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    let mut e = JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 16,
            bytes: 10_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let d = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let right: Vec<_> = (0..10)
        .map(|id| {
            (
                Row::new(
                    &r,
                    vec![
                        Value::BigInt(1),
                        Value::BigInt(id),
                        Value::Decimal(Decimal::new(ty, d).unwrap()),
                    ],
                )
                .unwrap(),
                i64::MAX,
            )
        })
        .collect();
    let delta = e.apply(Epoch(0), &vec![(left, i64::MAX)], &right).unwrap();
    let [(_, -1), (row, 1)] = delta else {
        panic!("NULL must be replaced by SUM")
    };
    let [Value::Numeric(sum)] = row.values() else {
        panic!("NUMERIC sum")
    };
    assert_eq!(sum.scale(), 0);
    assert_eq!(
        sum.to_string(),
        "85070591730234615847396907784232501248149294082697653841526030922157674987510"
    );
}

#[test]
fn bound_postjoin_sum_masks_unmatched_errors_and_retries_matched_error() {
    use rock_core::{Epoch, Row, Value, decimal::Decimal};
    use rock_engine::Error;
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: false,
    };
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "flag", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "amount", LogicalType::Decimal(d)),
        f(3, "threshold", LogicalType::BigInt),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT SUM(r.amount) FROM l JOIN r ON l.k = r.k WHERE l.flag + 1 > r.threshold",
        &relations,
    )
    .unwrap();
    let lim = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    assert_eq!(e.sources(), (RelationId(1), RelationId(2)));
    let left = |k, flag| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(flag)]).unwrap();
    let right = |k| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, 200).unwrap()),
                Value::BigInt(0),
            ],
        )
        .unwrap()
    };
    let (bad, good, fresh, unmatched, matched) = (
        left(7, i64::MAX),
        left(7, 1),
        left(9, 1),
        right(8),
        right(7),
    );
    assert!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(unmatched, 1)])
            .unwrap()
            .is_empty()
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(matched.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(matched.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), &vec![(bad, -1), (good, 1)], &vec![(matched, 1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    let rendered: std::collections::BTreeMap<_, _> = delta
        .iter()
        .map(|(row, w)| {
            (
                match row.values() {
                    [Value::Null] => "NULL".to_owned(),
                    [Value::Numeric(v)] => v.to_string(),
                    _ => panic!("SUM"),
                },
                *w,
            )
        })
        .collect();
    assert_eq!(rendered.len(), delta.len());
    assert_eq!(
        rendered,
        std::collections::BTreeMap::from([("NULL".into(), -1), ("2.00".into(), 1)])
    );
}
