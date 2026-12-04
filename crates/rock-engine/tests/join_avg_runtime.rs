//! Direct-join AVG runtime and independent reference cuts.
use rock_algebra::{Plan, ReferenceLimits, Sources};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgRow, Error, JoinAvgEngine, JoinCountEngine, Limits};
use std::collections::BTreeMap;

fn setup() -> (Plan, Schema, Schema) {
    setup_with_scale(0)
}

fn setup_with_scale(scale: i16) -> (Plan, Schema, Schema) {
    let f = |id, name: &str, ty, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    };
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt, false),
        f(2, "g", LogicalType::BigInt, false),
    ])
    .unwrap();
    let t = DecimalType::new(38, scale).unwrap();
    let r = Schema::new(vec![
        f(3, "k", LogicalType::BigInt, false),
        f(4, "id", LogicalType::BigInt, false),
        f(5, "v", LogicalType::Decimal(t), true),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    (
        Plan::avg_decimal(j, vec![FieldId(2)], FieldId(5), FieldId(6), "avg".into()).unwrap(),
        l,
        r,
    )
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 256,
        output_rows: 64,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn left(s: &Schema, k: i64, g: i64) -> Row {
    Row::new(s, vec![Value::BigInt(k), Value::BigInt(g)]).unwrap()
}
fn right(s: &Schema, k: i64, id: i64, n: Option<i128>) -> Row {
    let t = DecimalType::new(38, 0).unwrap();
    Row::new(
        s,
        vec![
            Value::BigInt(k),
            Value::BigInt(id),
            n.map_or(Value::Null, |v| Value::Decimal(Decimal::new(t, v).unwrap())),
        ],
    )
    .unwrap()
}
fn collect(b: &mut BTreeMap<AvgRow, i64>, changes: rock_engine::AvgChanges<'_>) {
    for (r, w) in changes.iter() {
        *b.entry(r.try_to_owned().unwrap()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn reference_rendered(
    plan: &Plan,
    left: Vec<(Row, i64)>,
    right: Vec<(Row, i64)>,
) -> Vec<(String, i16, i64)> {
    let sources = Sources::from([(RelationId(1), left), (RelationId(2), right)]);
    rock_algebra::evaluate_avg_representations(
        plan,
        &sources,
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap()
    .iter()
    .map(|(row, weight)| {
        let [Value::Numeric(v)] = row.values() else {
            panic!("NUMERIC reference")
        };
        (v.to_string(), v.scale(), *weight)
    })
    .collect()
}
fn rendered(b: &BTreeMap<AvgRow, i64>) -> Vec<(String, i16, i64)> {
    b.iter()
        .map(|(row, w)| {
            let [Value::Numeric(v)] = row.values() else {
                panic!("NUMERIC")
            };
            (v.to_string(), v.scale(), *w)
        })
        .collect()
}

#[test]
fn wide_support_signed_replacement_and_null_retry() {
    let (p, l, r) = setup();
    assert!(matches!(
        JoinCountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        rock_engine::AvgEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let a = left(&l, 1, 9);
    let d = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let pos: Vec<_> = (0..10)
        .map(|i| (right(&r, 1, i, Some(d)), i64::MAX))
        .collect();
    let neg: Vec<_> = (10..20)
        .map(|i| (right(&r, 1, i, Some(-d)), i64::MAX))
        .collect();
    let delta = e.apply(Epoch(0), &vec![(a, i64::MAX)], &pos).unwrap();
    let values: Vec<_> = delta
        .iter()
        .map(|(r, w)| (r.values().to_vec(), w))
        .collect();
    assert_eq!(values.len(), 1);
    let [Value::BigInt(9), Value::Numeric(v)] = &values[0].0[..] else {
        panic!("grouped AVG")
    };
    assert_eq!(values[0].1, 1);
    assert_eq!(v.scale(), 0);
    assert_eq!(v.to_string(), "99999999999999999999999999999999999999");
    let mut before = BTreeMap::new();
    collect(&mut before, e.output());
    let bad = right(&r, 1, 99, Some(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let mut after = BTreeMap::new();
    collect(&mut after, e.output());
    assert_eq!(before, after);
    let replace: Vec<_> = pos
        .iter()
        .map(|(row, w)| (row.clone(), -*w))
        .chain(neg.iter().cloned())
        .collect();
    let out = e.apply(Epoch(1), &vec![], &replace).unwrap();
    let rows: Vec<_> = out.iter().map(|(r, w)| (r.values().to_vec(), w)).collect();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|(v,w)| *w==1 && matches!(&v[1],Value::Numeric(n) if n.to_string()=="-99999999999999999999999999999999999999" && n.scale()==0)));
    assert!(rows.iter().any(|(v,w)| *w==-1 && matches!(&v[1],Value::Numeric(n) if n.to_string()=="99999999999999999999999999999999999999" && n.scale()==0)));
}

#[test]
fn projected_equal_averages_preserve_different_scales() {
    use rock_algebra::{Expr, Projection};
    let (base, l, r) = setup();
    let p = Plan::project(
        base,
        vec![Projection {
            id: FieldId(10),
            name: "avg".into(),
            expr: Expr::Column(FieldId(6)),
        }],
    )
    .unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    collect(&mut bag, e.output());
    assert!(bag.is_empty());
    let l1 = left(&l, 1, 1);
    let l2 = left(&l, 2, 2);
    let rights = vec![
        (right(&r, 1, 1, Some(1)), 9647),
        (right(&r, 1, 2, Some(2)), 2853),
        (right(&r, 2, 3, Some(1)), 9647),
        (right(&r, 2, 4, Some(2)), 2853),
    ];
    collect(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(l1.clone(), 1), (l2.clone(), 59_971_451)],
            &rights,
        )
        .unwrap(),
    );
    assert_eq!(
        rendered(&bag),
        vec![
            ("1.2282400000000000".into(), 16, 1),
            ("1.22824000000000000000".into(), 20, 1)
        ]
    );
    assert_eq!(
        rendered(&bag),
        reference_rendered(
            &p,
            vec![(l1.clone(), 1), (l2.clone(), 59_971_451)],
            rights.clone()
        )
    );
    collect(
        &mut bag,
        e.apply(Epoch(1), &vec![(l1.clone(), 59_971_450)], &vec![])
            .unwrap(),
    );
    assert_eq!(rendered(&bag), vec![("1.2282400000000000".into(), 16, 2)]);
    assert_eq!(
        rendered(&bag),
        reference_rendered(
            &p,
            vec![(l1.clone(), 59_971_451), (l2.clone(), 59_971_451)],
            rights.clone()
        )
    );
    collect(
        &mut bag,
        e.apply(Epoch(2), &vec![(l1.clone(), -59_971_450)], &vec![])
            .unwrap(),
    );
    assert_eq!(
        rendered(&bag),
        vec![
            ("1.2282400000000000".into(), 16, 1),
            ("1.22824000000000000000".into(), 20, 1)
        ]
    );
    assert_eq!(
        rendered(&bag),
        reference_rendered(&p, vec![(l1, 1), (l2, 59_971_451)], rights)
    );
}

#[test]
fn ungrouped_empty_null_zero_and_drain() {
    use rock_algebra::Node;
    let (grouped, l, r) = setup();
    let Node::AvgDecimal { input, field, .. } = grouped.node() else {
        panic!()
    };
    let p = Plan::avg_decimal((**input).clone(), vec![], *field, FieldId(6), "avg".into()).unwrap();
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    collect(&mut bag, e.output());
    assert_eq!(
        bag.iter()
            .map(|(r, w)| (r.values().to_vec(), *w))
            .collect::<Vec<_>>(),
        vec![(vec![Value::Null], 1)]
    );
    let a = left(&l, 1, 9);
    let null = right(&r, 1, 0, None);
    let zero = right(&r, 1, 1, Some(0));
    assert!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(null.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    let changed = e
        .apply(Epoch(1), &vec![], &vec![(null, -1), (zero.clone(), 1)])
        .unwrap();
    collect(&mut bag, changed);
    assert_eq!(
        rendered(&bag),
        vec![("0.00000000000000000000".into(), 20, 1)]
    );
    let changed = e.apply(Epoch(2), &vec![], &vec![(zero, -1)]).unwrap();
    collect(&mut bag, changed);
    assert_eq!(
        bag.iter()
            .map(|(r, w)| (r.values().to_vec(), *w))
            .collect::<Vec<_>>(),
        vec![(vec![Value::Null], 1)]
    );
    assert!(
        e.apply(Epoch(3), &vec![(a, -1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn projected_output_limit_rejects_and_retries_atomically() {
    let (p, l, r) = setup();
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    let a = left(&l, 1, 9);
    let v1 = right(&r, 1, 0, Some(1));
    let v2 = right(&r, 1, 1, Some(2));
    e.apply(Epoch(0), &vec![(a, 1)], &vec![(v1.clone(), 1)])
        .unwrap();
    let mut before = BTreeMap::new();
    collect(&mut before, e.output());
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(v1.clone(), -1), (v2.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let mut after = BTreeMap::new();
    collect(&mut after, e.output());
    assert_eq!(after, before);
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(v2, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let out = e.apply(Epoch(1), &vec![], &vec![(v1, -1)]).unwrap();
    let mut actual = BTreeMap::new();
    collect(&mut actual, out);
    let expected = before
        .into_iter()
        .map(|(row, weight)| (row, -weight))
        .collect();
    assert_eq!(actual, expected);
}

#[test]
fn state_limit_and_invalid_opposite_source_leave_both_sources_uncommitted() {
    let (p, l, r) = setup();
    let mut lim = limits();
    lim.state_rows = 7;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    let a = left(&l, 1, 9);
    let x = right(&r, 1, 0, Some(1));
    e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(x.clone(), 1)])
        .unwrap();
    let mut before = BTreeMap::new();
    collect(&mut before, e.output());
    let b = left(&l, 2, 10);
    let y = right(&r, 2, 1, Some(2));
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), 1)], &vec![(y.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let mut after = BTreeMap::new();
    collect(&mut after, e.output());
    assert_eq!(after, before);
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(y.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), 1)], &vec![(x.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(b, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let mut after = BTreeMap::new();
    collect(&mut after, e.output());
    assert_eq!(after, before);
    let delta = e.apply(Epoch(1), &vec![], &vec![(x.clone(), -1)]).unwrap();
    let mut got = BTreeMap::new();
    collect(&mut got, delta);
    let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
    clean
        .apply(Epoch(0), &vec![(a, 1)], &vec![(x.clone(), 1)])
        .unwrap();
    let mut expected = BTreeMap::new();
    collect(
        &mut expected,
        clean.apply(Epoch(1), &vec![], &vec![(x, -1)]).unwrap(),
    );
    assert_eq!(got, expected);
}

#[test]
fn calibrated_fixed_byte_and_work_limits_rollback_and_retry() {
    let (p, l, r) = setup();
    let a = left(&l, 1, 9);
    let seed = right(&r, 1, 0, Some(1));
    let large: Vec<_> = (1..=10)
        .map(|i| (right(&r, 1, i, Some(i as i128)), 1))
        .collect();
    for work in [true, false] {
        let high = if work { 1_000_000_000 } else { 100_000_000 };
        let trial = |bound| {
            let mut lim = limits();
            if work {
                lim.work = bound;
            } else {
                lim.bytes = bound;
            }
            let Ok(mut e) = JoinAvgEngine::new(&p, lim) else {
                return false;
            };
            if e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(seed.clone(), 1)])
                .is_err()
            {
                return false;
            }
            e.apply(Epoch(1), &vec![], &large).is_ok()
        };
        assert!(trial(high));
        let (mut low, mut hi) = (0, high);
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) {
                hi = mid;
            } else {
                low = mid;
            }
        }
        eprintln!(
            "joined AVG {}: fails {low}, succeeds {hi}",
            if work { "work" } else { "bytes" }
        );
        let mut lim = limits();
        if work {
            lim.work = low;
        } else {
            lim.bytes = low;
        }
        let mut e = JoinAvgEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(seed.clone(), 1)])
            .unwrap();
        let mut before = BTreeMap::new();
        collect(&mut before, e.output());
        let expected = if work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(e.apply(Epoch(1), &vec![], &large), Err(expected));
        assert_eq!(e.epoch(), Epoch(1));
        let mut after = BTreeMap::new();
        collect(&mut after, e.output());
        assert_eq!(before, after);
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(large[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        let mut got = BTreeMap::new();
        collect(
            &mut got,
            e.apply(Epoch(1), &vec![], &vec![(seed.clone(), -1)])
                .unwrap(),
        );
        let mut clean = JoinAvgEngine::new(&p, lim).unwrap();
        clean
            .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(seed.clone(), 1)])
            .unwrap();
        let mut want = BTreeMap::new();
        collect(
            &mut want,
            clean
                .apply(Epoch(1), &vec![], &vec![(seed.clone(), -1)])
                .unwrap(),
        );
        assert_eq!(got, want);
        assert_eq!(e.epoch(), clean.epoch());
    }
}

#[test]
fn joined_extreme_scale_rounding_with_wide_support() {
    for scale in [-1000, 1000] {
        let f = |id, name: &str, ty| Field {
            id: FieldId(id),
            name: name.into(),
            data_type: ty,
            nullable: false,
        };
        let ty = DecimalType::new(1, scale).unwrap();
        let l = Schema::new(vec![f(1, "k", LogicalType::BigInt)]).unwrap();
        let r = Schema::new(vec![
            f(2, "k", LogicalType::BigInt),
            f(3, "id", LogicalType::BigInt),
            f(4, "v", LogicalType::Decimal(ty)),
        ])
        .unwrap();
        let j = Plan::inner_join(
            Plan::source(RelationId(1), l.clone()),
            Plan::source(RelationId(2), r.clone()),
            vec![(FieldId(1), FieldId(2))],
        )
        .unwrap();
        let p = Plan::avg_decimal(j, vec![], FieldId(4), FieldId(5), "avg".into()).unwrap();
        let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
        let left = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
        let right = |id, v| {
            Row::new(
                &r,
                vec![
                    Value::BigInt(1),
                    Value::BigInt(id),
                    Value::Decimal(Decimal::new(ty, v).unwrap()),
                ],
            )
            .unwrap()
        };
        let n = if scale == -1000 { 3 } else { 2 };
        let batch: Vec<_> = (0..n)
            .map(|i| (right(i, if i == 0 { 1 } else { 0 }), i64::MAX))
            .collect();
        let delta = e.apply(Epoch(0), &vec![(left, i64::MAX)], &batch).unwrap();
        let rows: Vec<_> = delta.iter().filter(|(_, w)| *w == 1).collect();
        assert_eq!(rows.len(), 1);
        let [Value::Numeric(value)] = rows[0].0.values() else {
            panic!("NUMERIC AVG")
        };
        if scale == -1000 {
            assert_eq!(value.scale(), 0);
            assert_eq!(value.to_string(), "3".repeat(1000));
        } else {
            assert_eq!(value.scale(), 1000);
            assert_eq!(value.try_coefficient().unwrap(), 1.into());
        }
    }
}

#[test]
fn joined_precision_38_extreme_scale_with_wide_support() {
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let m = i64::MAX;

    for (scale, expected, output_scale) in [
        (-1000, format!("4{}5{}", "9".repeat(37), "0".repeat(999)), 0),
        (
            1000,
            format!("0.{}5{}", "0".repeat(962), "0".repeat(37)),
            1000,
        ),
    ] {
        let ty = DecimalType::new(38, scale).unwrap();
        let (p, l, r) = setup_with_scale(scale);
        let left = vec![(left(&l, 1, 9), m)];
        // Fifty of the 100 M²-weighted matches push the predivision sum past i256.
        let right: Vec<_> = (0..100)
            .map(|id| {
                let row = Row::new(
                    &r,
                    vec![
                        Value::BigInt(1),
                        Value::BigInt(id),
                        Value::Decimal(Decimal::new(ty, if id < 50 { max } else { 0 }).unwrap()),
                    ],
                )
                .unwrap();
                (row, m)
            })
            .collect();
        let mut limits = limits();
        limits.input_rows = 128;
        let mut e = JoinAvgEngine::new(&p, limits).unwrap();
        let mut actual = BTreeMap::new();
        collect(&mut actual, e.output());
        assert!(actual.is_empty());
        let empty_sources = Sources::from([
            (RelationId(1), Vec::<(Row, i64)>::new()),
            (RelationId(2), Vec::<(Row, i64)>::new()),
        ]);
        let reference_limits = ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        };
        assert!(
            rock_algebra::evaluate_avg_representations(&p, &empty_sources, reference_limits)
                .unwrap()
                .is_empty()
        );

        collect(&mut actual, e.apply(Epoch(0), &left, &right).unwrap());
        assert_eq!(actual.len(), 1);
        let (row, weight) = actual.first_key_value().unwrap();
        assert_eq!(*weight, 1);
        let [Value::BigInt(group), Value::Numeric(value)] = row.values() else {
            panic!("grouped NUMERIC AVG")
        };
        assert_eq!(*group, 9);
        assert_eq!(value.to_string(), expected);
        assert_eq!(value.scale(), output_scale);
        let populated = Sources::from([
            (RelationId(1), left.clone()),
            (RelationId(2), right.clone()),
        ]);
        let reference =
            rock_algebra::evaluate_avg_representations(&p, &populated, reference_limits).unwrap();
        assert_eq!(reference.len(), 1);
        let (reference_row, reference_weight) = reference.first_key_value().unwrap();
        assert_eq!(*reference_weight, 1);
        let [
            Value::BigInt(reference_group),
            Value::Numeric(reference_value),
        ] = reference_row.values()
        else {
            panic!("grouped NUMERIC AVG reference")
        };
        assert_eq!(*reference_group, 9);
        assert_eq!(reference_value.to_string(), expected);
        assert_eq!(reference_value.scale(), output_scale);

        let left_retractions: Vec<_> = left
            .iter()
            .map(|(row, weight)| (row.clone(), -*weight))
            .collect();
        let right_retractions: Vec<_> = right
            .iter()
            .map(|(row, weight)| (row.clone(), -*weight))
            .collect();
        collect(
            &mut actual,
            e.apply(Epoch(1), &left_retractions, &right_retractions)
                .unwrap(),
        );
        assert!(actual.is_empty());
        assert!(
            rock_algebra::evaluate_avg_representations(&p, &empty_sources, reference_limits)
                .unwrap()
                .is_empty()
        );
    }
}
