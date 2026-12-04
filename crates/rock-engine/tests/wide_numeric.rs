use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Engine, Error, Limits};

fn schema() -> Schema {
    Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap()
}
fn narrow() -> Row {
    Row::new(
        &schema(),
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(1), 0).unwrap(),
        )],
    )
    .unwrap()
}
fn wide() -> Row {
    // (10^999 + 1) / 10^999: a long common prefix with narrow 1.
    let mut limbs = vec![0; 112];
    limbs[0] = 1;
    limbs[111] = 1;
    Row::new(
        &schema(),
        vec![Value::Numeric(
            ScaledNumeric::try_from_limbs(&limbs, false, 999).unwrap(),
        )],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 4,
        state_rows: 8,
        output_rows: 4,
        bytes: 1_000_000,
        work: 100_000_000,
    }
}
fn engine(work: usize, bytes: usize, p: &Plan) -> Result<Engine<'_>, Error> {
    let mut bound = limits();
    bound.work = work;
    bound.bytes = bytes;
    Engine::new(p, bound)
}
#[test]
fn wide_retained_narrow_probe_matches_batch() {
    let p = Plan::source(RelationId(1), schema());
    let mut e = engine(limits().work, limits().bytes, &p).unwrap();
    let w = wide();
    let n = narrow();
    assert!(w > n);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)])
            .unwrap(),
        &[(w.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(n.clone(), 1)])
            .unwrap(),
        &[(n.clone(), 1)]
    );
    let expected = std::collections::BTreeMap::from([(w.clone(), 1), (n.clone(), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(w.clone(), 1), (n.clone(), 1)])]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 100,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(w.clone(), -1)])
            .unwrap(),
        &[(w, -1)]
    );
}
#[test]
fn wide_input_byte_limit_rejects_before_commit_and_retries() {
    let p = Plan::source(RelationId(1), schema());
    let n = narrow();
    let w = wide();
    let mut low = 0;
    let mut high = limits().bytes;
    while low < high {
        let mid = low + (high - low) / 2;
        if engine(limits().work, mid, &p).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(n.clone(), 1)])
                .is_ok()
        }) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    let mut e = engine(limits().work, low, &p).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(w, 1)]),
        Err(Error::ByteLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(n.clone(), 1)])
            .unwrap(),
        &[(n, 1)]
    );
}
#[test]
fn wide_retained_narrow_probe_work_limit_rejects_and_retries() {
    let p = Plan::source(RelationId(1), schema());
    let n = narrow();
    let w = wide();
    let mut first_low = 0;
    let mut first_high = limits().work;
    while first_low < first_high {
        let mid = first_low + (first_high - first_low) / 2;
        if engine(mid, limits().bytes, &p).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)])
                .is_ok()
        }) {
            first_high = mid;
        } else {
            first_low = mid + 1;
        }
    }
    let mut both_low = first_low;
    let mut both_high = limits().work;
    while both_low < both_high {
        let mid = both_low + (both_high - both_low) / 2;
        let ok = engine(mid, limits().bytes, &p).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)])
                .is_ok()
                && e.apply(Epoch(1), RelationId(1), &vec![(n.clone(), 1)])
                    .is_ok()
        });
        if ok {
            both_high = mid;
        } else {
            both_low = mid + 1;
        }
    }
    assert!(both_low > first_low);
    // The retained wide row makes a narrow Numeric probe perform additional
    // charged comparisons in both input and result arrangements.
    assert!(both_low - first_low >= 8 * rock_core::scaled_numeric::COMPARISON_WORK);
    let mut e = engine(both_low - 1, limits().bytes, &p).unwrap();
    e.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)])
        .unwrap();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(n.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(n, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn count_retains_wide_numeric_payload_and_compares_narrow_probe() {
    use rock_algebra::Expr;
    use rock_engine::CountEngine;
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "n".into(),
            data_type: LogicalType::Numeric,
            nullable: false,
        },
    ])
    .unwrap();
    let row = |n: &Row| {
        Row::new(
            &s,
            vec![Value::BigInt(7), n.values()[0].try_clone().unwrap()],
        )
        .unwrap()
    };
    let w = row(&wide());
    let n = row(&narrow());
    let p = Plan::count(
        Plan::source(RelationId(1), s),
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "n".into(),
    )
    .unwrap();
    let mut low = 0;
    let mut high = limits().work;
    while low < high {
        let work = low + (high - low) / 2;
        let mut bound = limits();
        bound.work = work;
        let passes = CountEngine::new(&p, bound).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)])
                .is_ok()
        });
        if passes {
            high = work;
        } else {
            low = work + 1;
        }
    }
    assert!(low > 0 && low < limits().work);
    let mut bound = limits();
    bound.work = low - 1;
    let mut limited = CountEngine::new(&p, bound).unwrap();
    assert_eq!(
        limited.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(limited.epoch(), Epoch(0));
    assert!(
        limited
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let output =
        |count| Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(count)]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(w.clone(), 1)])
            .unwrap(),
        &[(output(1), 1)]
    );
    let changes = e
        .apply(Epoch(1), RelationId(1), &vec![(n.clone(), 1)])
        .unwrap()
        .iter()
        .cloned()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        changes,
        std::collections::BTreeMap::from([(output(1), -1), (output(2), 1)])
    );
    let expected = std::collections::BTreeMap::from([(output(2), 1)]);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![(w.clone(), 1), (n, 1)])]),
            ReferenceLimits {
                work: 100_000_000,
                rows: 1000,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
    let changes = e
        .apply(Epoch(2), RelationId(1), &vec![(w, -1)])
        .unwrap()
        .iter()
        .cloned()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        changes,
        std::collections::BTreeMap::from([(output(1), 1), (output(2), -1)])
    );
}
