//! Raw PostgreSQL-derived DECIMAL AVG expectations against the incremental engine.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgEngine, AvgRow, Error, Limits};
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
