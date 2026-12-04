//! Raw PostgreSQL-derived DECIMAL AVG expectations against the incremental engine.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgEngine, AvgRow, Error, Limits};
use std::collections::BTreeMap;
fn schema(ty: DecimalType) -> Schema {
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
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(ty: DecimalType, g: i64, v: Option<i128>) -> Row {
    Row::new(
        &schema(ty),
        vec![
            Value::BigInt(g),
            v.map_or(Value::Null, |c| {
                Value::Decimal(Decimal::new(ty, c).unwrap())
            }),
        ],
    )
    .unwrap()
}
fn plan(ty: DecimalType, grouped: bool) -> Plan {
    Plan::avg_decimal(
        Plan::source(RelationId(1), schema(ty)),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 256,
        output_rows: 64,
        bytes: 100_000_000,
        work: 100_000_000,
    }
}
fn result(ty: DecimalType, items: Vec<(Option<i128>, i64)>) -> String {
    let p = plan(ty, false);
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut out = BTreeMap::<AvgRow, i64>::new();
    for (r, w) in e.output().iter() {
        *out.entry(r.to_owned()).or_default() += w;
    }
    let input: Vec<_> = items
        .into_iter()
        .enumerate()
        .map(|(i, (v, w))| (row(ty, i as i64, v), w))
        .collect();
    for (r, w) in e.apply(Epoch(0), RelationId(1), &input).unwrap().iter() {
        *out.entry(r.to_owned()).or_default() += w;
    }
    out.retain(|_, w| *w != 0);
    assert_eq!(out.len(), 1);
    let got = out.keys().next().unwrap();
    let text = match got.values() {
        [Value::Null] => "NULL".into(),
        [Value::Numeric(n)] => n.to_string(),
        _ => panic!(),
    };
    let reference = evaluate(
        &p,
        &Sources::from([(RelationId(1), input)]),
        ReferenceLimits {
            rows: 10_000,
            bytes: 100_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let reference = match reference.keys().next().unwrap().values() {
        [Value::Null] => "NULL".into(),
        [Value::Numeric(n)] => n.to_string(),
        _ => panic!(),
    };
    assert_eq!(text, reference);
    text
}
#[test]
fn postgresql_raw_scale_rounding_and_full_range() {
    assert_eq!(result(DecimalType::new(3, 2).unwrap(), vec![]), "NULL");
    assert_eq!(
        result(DecimalType::new(3, 2).unwrap(), vec![(None, 3)]),
        "NULL"
    );
    let ty = DecimalType::new(22, 20).unwrap();
    assert_eq!(
        result(
            ty,
            vec![(Some(100_000_000_000_000_000_001), 1), (Some(0), 1)]
        ),
        "0.50000000000000000001"
    );
    assert_eq!(
        result(
            ty,
            vec![(Some(-100_000_000_000_000_000_001), 1), (Some(0), 1)]
        ),
        "-0.50000000000000000001"
    );
    let ty = DecimalType::new(19, 17).unwrap();
    assert_eq!(
        result(
            ty,
            vec![
                (Some(999_999_999_999_999_999), 1),
                (Some(1_000_000_000_000_000_000), 1)
            ]
        ),
        "10.00000000000000000"
    );
    assert_eq!(
        result(
            ty,
            vec![
                (Some(-999_999_999_999_999_999), 1),
                (Some(-1_000_000_000_000_000_000), 1)
            ]
        ),
        "-10.00000000000000000"
    );
    assert_eq!(
        result(DecimalType::new(1, -76).unwrap(), vec![(Some(1), 1)]),
        format!("1{}", "0".repeat(76))
    );
    assert_eq!(
        result(DecimalType::new(1, -77).unwrap(), vec![(Some(1), 1)]),
        format!("1{}", "0".repeat(77))
    );
    assert_eq!(
        result(
            DecimalType::new(1, -1000).unwrap(),
            vec![(Some(1), 1), (Some(0), 2)]
        ),
        "3".repeat(1000)
    );
    let rounded = format!("1{}7", "6".repeat(998));
    assert_eq!(
        result(
            DecimalType::new(1, -1000).unwrap(),
            vec![(Some(1), 1), (Some(0), 5)]
        ),
        rounded
    );
    assert_eq!(
        result(
            DecimalType::new(1, -1000).unwrap(),
            vec![(Some(-1), 1), (Some(0), 5)]
        ),
        format!("-{rounded}")
    );
    assert_eq!(
        result(
            DecimalType::new(1, 1000).unwrap(),
            vec![(Some(1), 1), (Some(0), 2)]
        ),
        format!("0.{}", "0".repeat(1000))
    );
    assert_eq!(
        result(
            DecimalType::new(3, 2).unwrap(),
            vec![(Some(125), 3), (Some(-200), 2), (None, 5)]
        ),
        "-0.05000000000000000000"
    );
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    assert_eq!(
        result(
            DecimalType::new(38, 2).unwrap(),
            vec![(Some(max), 2), (Some(-max), 1), (Some(0), 1)]
        ),
        "250000000000000000000000000000000000.00"
    );
    assert_eq!(
        result(
            DecimalType::new(1, 1000).unwrap(),
            vec![(Some(1), 1), (Some(-1), 1)]
        ),
        format!("0.{}", "0".repeat(1000))
    );
    assert_eq!(
        result(
            DecimalType::new(3, 2).unwrap(),
            vec![(Some(100), i64::MAX), (Some(0), 2)]
        ),
        "0.99999999999999999978"
    );
}

#[test]
fn precision_38_extreme_scale_avg_with_wide_support() {
    fn accumulate(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
        for (row, weight) in changes.iter() {
            *bag.entry(row.to_owned()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
    }

    fn assert_bag(bag: &BTreeMap<AvgRow, i64>, expected: Option<(&str, i16)>) {
        assert_eq!(bag.len(), 1);
        let (row, weight) = bag.first_key_value().unwrap();
        assert_eq!(*weight, 1);
        match (row.values(), expected) {
            ([Value::Null], None) => (),
            ([Value::Numeric(actual)], Some((text, scale))) => {
                assert_eq!(actual.scale(), scale);
                assert_eq!(actual.to_string(), text);
            }
            _ => panic!("unexpected DECIMAL AVG output"),
        }
    }

    fn assert_reference(bag: &BTreeMap<Row, i64>, expected: Option<(&str, i16)>) {
        assert_eq!(bag.len(), 1);
        let (row, weight) = bag.first_key_value().unwrap();
        assert_eq!(*weight, 1);
        match (row.values(), expected) {
            ([Value::Null], None) => (),
            ([Value::Numeric(actual)], Some((text, scale))) => {
                assert_eq!(actual.scale(), scale);
                assert_eq!(actual.to_string(), text);
            }
            _ => panic!("unexpected DECIMAL AVG reference output"),
        }
    }

    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let reference_limits = ReferenceLimits {
        rows: 10_000,
        bytes: 100_000_000,
        work: 100_000_000,
    };
    for (scale, expected, output_scale) in [
        (-1000, format!("4{}5{}", "9".repeat(37), "0".repeat(999)), 0),
        (
            1000,
            format!("0.{}5{}", "0".repeat(962), "0".repeat(37)),
            1000,
        ),
    ] {
        let ty = DecimalType::new(38, scale).unwrap();
        let p = plan(ty, false);
        let input = vec![
            (row(ty, 1, Some(max)), i64::MAX),
            (row(ty, 2, Some(0)), i64::MAX),
        ];
        let mut engine = AvgEngine::new(&p, limits()).unwrap();
        let mut observed = BTreeMap::new();
        accumulate(&mut observed, engine.output());
        assert_bag(&observed, None);
        let empty = evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![])]),
            reference_limits,
        )
        .unwrap();
        assert_reference(&empty, None);

        accumulate(
            &mut observed,
            engine.apply(Epoch(0), RelationId(1), &input).unwrap(),
        );
        assert_bag(&observed, Some((&expected, output_scale)));
        let reference = evaluate(
            &p,
            &Sources::from([(RelationId(1), input.clone())]),
            reference_limits,
        )
        .unwrap();
        assert_reference(&reference, Some((&expected, output_scale)));

        let retractions: Vec<_> = input
            .iter()
            .map(|(row, weight)| (row.clone(), -*weight))
            .collect();
        accumulate(
            &mut observed,
            engine.apply(Epoch(1), RelationId(1), &retractions).unwrap(),
        );
        assert_bag(&observed, None);
        let empty_after = evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![])]),
            reference_limits,
        )
        .unwrap();
        assert_reference(&empty_after, None);
    }
}

#[test]
fn unequal_weights_discriminate_wide_support_extreme_scale_avg() {
    let max = 10_i128.pow(38) - 1;
    let high_weight = i64::MAX - 1;
    let low_weight = high_weight / 2;
    assert!(i128::from(high_weight) + i128::from(low_weight) > i128::from(i64::MAX));
    assert_eq!(max % 3, 0);
    let expected_coefficient = (max / 3) * 2;

    for scale in [-1000, 1000] {
        let ty = DecimalType::new(38, scale).unwrap();
        let expected = if scale < 0 {
            format!("{expected_coefficient}{}", "0".repeat(1000))
        } else {
            format!(
                "0.{}{}",
                "0".repeat(1000 - expected_coefficient.to_string().len()),
                expected_coefficient
            )
        };
        let weighted = result(ty, vec![(Some(max), high_weight), (Some(0), low_weight)]);
        assert_eq!(weighted, expected);

        let unweighted = result(ty, vec![(Some(max), 1), (Some(0), 1)]);
        let unweighted_expected = if scale < 0 {
            format!("4{}5{}", "9".repeat(37), "0".repeat(999))
        } else {
            format!("0.{}5{}", "0".repeat(962), "0".repeat(37))
        };
        assert_eq!(unweighted, unweighted_expected);
        assert_ne!(weighted, unweighted);
    }
}

#[test]
fn grouped_null_and_retractions() {
    let ty = DecimalType::new(3, 2).unwrap();
    let p = plan(ty, true);
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let a = row(ty, 1, Some(100));
    let b = row(ty, 1, Some(300));
    let null = row(ty, 2, None);
    let delta = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1), (null, 1)],
        )
        .unwrap();
    let got: Vec<_> = delta
        .iter()
        .map(|(r, w)| (r.values().to_vec(), w))
        .collect();
    assert_eq!(got.len(), 2);
    assert!(
        got.iter()
            .any(|(r, w)| *w == 1 && matches!(r.as_slice(), [Value::BigInt(2), Value::Null]))
    );
    assert!(got.iter().any(|(r,w)|*w==1&&matches!(r.as_slice(),[Value::BigInt(1),Value::Numeric(n)] if n.to_string()=="2.0000000000000000")));
    let delta = e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]).unwrap();
    let got: Vec<_> = delta
        .iter()
        .map(|(r, w)| (r.values().to_vec(), w))
        .collect();
    assert!(got.iter().any(|(r,w)|*w == -1&&matches!(r.as_slice(),[Value::BigInt(1),Value::Numeric(n)] if n.to_string()=="2.0000000000000000")));
    assert!(got.iter().any(|(r,w)|*w == 1&&matches!(r.as_slice(),[Value::BigInt(1),Value::Numeric(n)] if n.to_string()=="3.0000000000000000")));
}
#[test]
fn work_rejection_is_atomic_and_retryable() {
    let ty = DecimalType::new(1, -1000).unwrap();
    let p = plan(ty, false);
    let mut low = limits();
    low.work = 3_000_000;
    let mut e = AvgEngine::new(&p, low).unwrap();
    let r = row(ty, 1, Some(1));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(r.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(r, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    // The zero value stays on the bounded inline path and can retry this epoch.
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(ty, 2, Some(0)), 1)])
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn fixed_seed_varied_scales_match_independent_reference() {
    let mut seed = 0x1234_5678_9abc_def0u64;
    for scale in [-1000, -300, -77, -12, -1, 0, 1, 37, 80, 300, 1000] {
        for _ in 0..8 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let a = ((seed >> 16) % 1_000_000_000) as i128 - 500_000_000;
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let b = ((seed >> 16) % 1_000_000_000) as i128 - 500_000_000;
            result(
                DecimalType::new(12, scale).unwrap(),
                vec![(Some(a), 1), (Some(b), 2), (None, 1)],
            );
        }
    }
}

#[test]
fn wide_scratch_byte_rejection_keeps_epoch_and_input_uncommitted() {
    let ty = DecimalType::new(1, -1000).unwrap();
    let p = plan(ty, false);
    let mut low = limits();
    low.bytes = 10_000;
    let mut e = AvgEngine::new(&p, low).unwrap();
    let wide = row(ty, 1, Some(1));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(wide.clone(), 1)]),
        Err(Error::ByteLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(wide, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(ty, 2, Some(0)), 1)])
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn equal_numeric_values_with_new_scale_emit_replacement() {
    let ty = DecimalType::new(1, 0).unwrap();
    let p = plan(ty, true);
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let a = row(ty, 1, Some(1));
    let b = row(ty, 1, Some(2));
    e.apply(
        Epoch(0),
        RelationId(1),
        &vec![(a.clone(), 9999), (b.clone(), 1)],
    )
    .unwrap();
    let k = 99_999_999i64;
    let change = e
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(a, 9999 * (k - 1)), (b, k - 1)],
        )
        .unwrap();
    let rows: Vec<_> = change.iter().map(|(r, w)| (r.to_owned(), w)).collect();
    let [(old, -1), (new, 1)] = rows.as_slice() else {
        panic!()
    };
    let [Value::BigInt(1), Value::Numeric(a)] = old.values() else {
        panic!()
    };
    let [Value::BigInt(1), Value::Numeric(b)] = new.values() else {
        panic!()
    };
    assert_eq!(a, b);
    assert_eq!((a.scale(), b.scale()), (20, 16));
    assert_eq!(a.to_string(), "1.00010000000000000000");
    assert_eq!(b.to_string(), "1.0001000000000000");
}

#[test]
fn source_filter_excludes_rows_and_still_validates_input() {
    use rock_algebra::Expr;
    let ty = DecimalType::new(3, 2).unwrap();
    let predicate = Expr::Greater(
        Box::new(Expr::Column(FieldId(1))),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let source = Plan::source(RelationId(1), schema(ty));
    let filtered = Plan::filter(source, predicate).unwrap();
    let p = Plan::avg_decimal(filtered, vec![], FieldId(2), FieldId(3), "avg".into()).unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let good = row(ty, 1, Some(200));
    let excluded = row(ty, -1, Some(900));
    let changes = e
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(good, 1), (excluded.clone(), 1)],
        )
        .unwrap();
    assert!(changes.iter().any(|(r, w)| w == 1
        && matches!(r.values(),[Value::Numeric(n)] if n.to_string()=="2.0000000000000000")));
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(excluded, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    let wrong = row(DecimalType::new(3, 1).unwrap(), -1, Some(9));
    assert!(matches!(
        e.apply(Epoch(2), RelationId(1), &vec![(wrong, 1)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(2));
}

#[test]
fn common_decimal_avg_keeps_five_million_work_smoke() {
    let ty = DecimalType::new(3, 2).unwrap();
    for background in [1u64, 10, 100] {
        let p = plan(ty, true);
        let mut b = limits();
        b.work = 5_000_000;
        let mut e = AvgEngine::new(&p, b).unwrap();
        for n in 0..background {
            e.apply(
                Epoch(n),
                RelationId(1),
                &vec![(row(ty, n as i64, Some(100)), 1)],
            )
            .unwrap();
        }
        let change = e
            .apply(
                Epoch(background),
                RelationId(1),
                &vec![(row(ty, 1000, Some(100)), 1)],
            )
            .unwrap();
        assert!(change.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(1000),Value::Numeric(n)] if n.to_string()=="1.00000000000000000000")));
    }
}

#[test]
fn grouped_support_and_nonnull_count_can_exceed_i64_and_retry() {
    use rock_algebra::Expr;
    use rock_engine::{AvgChanges, CountEngine};
    fn accumulate(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
        for (row, weight) in changes.iter() {
            *bag.entry(row.to_owned()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
    }
    fn render(bag: &BTreeMap<AvgRow, i64>) -> Vec<(String, i64)> {
        bag.iter()
            .map(|(row, weight)| {
                let text = match row.values() {
                    [Value::BigInt(1), Value::Null] => "NULL".to_owned(),
                    [Value::BigInt(1), Value::Numeric(n)] => n.to_string(),
                    _ => panic!("unexpected grouped AVG row"),
                };
                (text, *weight)
            })
            .collect()
    }
    let ty = DecimalType::new(3, 2).unwrap();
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
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap();
    let make = |id, v: Option<i128>| {
        Row::new(
            &s,
            vec![
                Value::BigInt(1),
                v.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(ty, n).unwrap())
                }),
                Value::BigInt(id),
            ],
        )
        .unwrap()
    };
    let source = Plan::source(RelationId(1), s.clone());
    let avg = Plan::avg_decimal(
        source.clone(),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(4),
        "avg".into(),
    )
    .unwrap();
    let count = Plan::count(
        source.clone(),
        vec![FieldId(1)],
        None,
        FieldId(4),
        "count".into(),
    )
    .unwrap();
    let count_expr = Plan::count(
        source,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(4),
        "count".into(),
    )
    .unwrap();
    let (null_a, null_b, plus, minus) = (
        make(1, None),
        make(2, None),
        make(3, Some(1)),
        make(4, Some(-1)),
    );
    let all_null = vec![(null_a.clone(), i64::MAX), (null_b.clone(), 1)];
    let limits_ref = ReferenceLimits {
        rows: 10_000,
        bytes: 100_000_000,
        work: 100_000_000,
    };
    let reference = |snapshot: Vec<(Row, i64)>| {
        evaluate(
            &avg,
            &Sources::from([(RelationId(1), snapshot)]),
            limits_ref,
        )
        .unwrap()
        .into_iter()
        .map(|(row, w)| {
            let text = match row.values() {
                [Value::BigInt(1), Value::Null] => "NULL".to_owned(),
                [Value::BigInt(1), Value::Numeric(n)] => n.to_string(),
                _ => panic!("unexpected reference AVG row"),
            };
            (text, w)
        })
        .collect::<Vec<_>>()
    };
    let mut e = AvgEngine::new(&avg, limits()).unwrap();
    let mut bag = BTreeMap::new();
    accumulate(&mut bag, e.output());
    assert_eq!(render(&bag), reference(vec![]));
    assert!(bag.is_empty());
    accumulate(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &all_null).unwrap(),
    );
    assert_eq!(render(&bag), vec![("NULL".to_owned(), 1)]);
    assert_eq!(render(&bag), reference(all_null.clone()));
    let mut c = CountEngine::new(&count, limits()).unwrap();
    assert_eq!(
        c.apply(Epoch(0), RelationId(1), &all_null),
        Err(Error::Overflow)
    );
    assert_eq!(c.epoch(), Epoch(0));
    let mut cx = CountEngine::new(&count_expr, limits()).unwrap();
    cx.apply(Epoch(0), RelationId(1), &all_null).unwrap();
    let swap = vec![
        (null_a, -i64::MAX),
        (null_b, -1),
        (plus.clone(), i64::MAX),
        (minus.clone(), i64::MAX),
    ];
    let previous_count = cx.output().to_vec();
    assert_eq!(
        cx.apply(Epoch(1), RelationId(1), &swap),
        Err(Error::Overflow)
    );
    assert_eq!(cx.epoch(), Epoch(1));
    assert_eq!(cx.output(), previous_count);
    assert!(
        cx.apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    let changes = e.apply(Epoch(1), RelationId(1), &swap).unwrap();
    let delta: Vec<_> = changes.iter().map(|(row, w)| (row.to_owned(), w)).collect();
    assert_eq!(delta.len(), 2);
    assert!(
        delta
            .iter()
            .any(|(r, w)| *w == -1 && matches!(r.values(), [Value::BigInt(1), Value::Null]))
    );
    assert!(delta.iter().any(|(r, w)| *w == 1 && matches!(r.values(), [Value::BigInt(1), Value::Numeric(n)] if n.to_string() == format!("0.{}", "0".repeat(36)))));
    accumulate(&mut bag, changes);
    let snapshot = vec![(plus.clone(), i64::MAX), (minus.clone(), i64::MAX)];
    assert_eq!(render(&bag), vec![(format!("0.{}", "0".repeat(36)), 1)]);
    assert_eq!(render(&bag), reference(snapshot));
    let previous_output: Vec<_> = e.output().iter().map(|(r, w)| (r.to_owned(), w)).collect();
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(make(5, Some(1)), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        previous_output
    );
    assert_eq!(render(&bag), vec![(format!("0.{}", "0".repeat(36)), 1)]);
    let changes = e
        .apply(Epoch(2), RelationId(1), &vec![(minus, -i64::MAX)])
        .unwrap();
    let delta: Vec<_> = changes.iter().map(|(row, w)| (row.to_owned(), w)).collect();
    assert_eq!(delta.len(), 2);
    assert!(delta.iter().any(|(r,w)| *w == -1 && matches!(r.values(), [Value::BigInt(1),Value::Numeric(n)] if n.to_string() == format!("0.{}", "0".repeat(36)))));
    assert!(delta.iter().any(|(r,w)| *w == 1 && matches!(r.values(), [Value::BigInt(1),Value::Numeric(n)] if n.to_string() == "0.01000000000000000000")));
    accumulate(&mut bag, changes);
    assert_eq!(render(&bag), vec![("0.01000000000000000000".to_owned(), 1)]);
    assert_eq!(render(&bag), reference(vec![(plus.clone(), i64::MAX)]));
    let changes = e
        .apply(Epoch(3), RelationId(1), &vec![(plus, -i64::MAX)])
        .unwrap();
    assert_eq!(changes.len(), 1);
    assert!(changes.iter().any(|(r,w)| w == -1 && matches!(r.values(), [Value::BigInt(1),Value::Numeric(n)] if n.to_string() == "0.01000000000000000000")));
    accumulate(&mut bag, changes);
    assert!(bag.is_empty());
    assert_eq!(render(&bag), reference(vec![]));
}
