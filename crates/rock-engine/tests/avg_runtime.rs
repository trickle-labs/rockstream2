use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{AvgChanges, AvgEngine, AvgRow, CountEngine, Error, Limits, SumEngine};
use std::collections::BTreeMap;
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(g: Option<i64>, v: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool) -> Plan {
    Plan::avg_bigint(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 100,
        output_rows: 64,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn numeric(coeff: i128, scale: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(coeff), scale).unwrap())
}
fn out(p: &Plan, values: Vec<Value>) -> Row {
    Row::new(p.schema(), values).unwrap()
}
fn snapshot(changes: AvgChanges<'_>) -> Vec<(AvgRow, i64)> {
    changes
        .iter()
        .map(|(row, weight)| (row.to_owned(), weight))
        .collect()
}
fn add(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
    for (row, weight) in changes.iter() {
        *bag.entry(row.to_owned()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
fn check(
    p: &Plan,
    bag: &BTreeMap<AvgRow, i64>,
    input: Vec<(Row, i64)>,
    expected: BTreeMap<Row, i64>,
) {
    let observed = bag
        .iter()
        .map(|(row, weight)| {
            (
                Row::new(p.schema(), row.values().to_vec()).unwrap(),
                *weight,
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(observed, expected);
    assert_eq!(
        evaluate(
            p,
            &Sources::from([(RelationId(1), input)]),
            ReferenceLimits {
                work: 2_000_000,
                rows: 10_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        expected
    );
}
#[test]
fn grouped_null_duplicates_and_retractions() {
    let p = plan(true);
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    assert!(e.output().is_empty());
    let a = row(Some(7), Some(1));
    let b = row(Some(7), Some(2));
    let null = row(None, None);
    let changes = vec![(a.clone(), 1), (b.clone(), 2), (null.clone(), 1)];
    add(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &changes).unwrap(),
    );
    check(
        &p,
        &bag,
        changes,
        BTreeMap::from([
            (
                out(
                    &p,
                    vec![Value::BigInt(7), numeric(16_666_666_666_666_667, 16)],
                ),
                1,
            ),
            (out(&p, vec![Value::Null, Value::Null]), 1),
        ]),
    );
    let value = bag
        .keys()
        .find_map(|r| match r.values() {
            [Value::BigInt(7), Value::Numeric(v)] => Some(v),
            _ => None,
        })
        .unwrap();
    assert_eq!(value.scale(), 16);
    assert_eq!(value.to_string(), "1.6666666666666667");
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, -2)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(null.clone(), 1)],
        BTreeMap::from([(out(&p, vec![Value::Null, Value::Null]), 1)]),
    );
    add(
        &mut bag,
        e.apply(Epoch(2), RelationId(1), &vec![(null, -1)]).unwrap(),
    );
    assert!(bag.is_empty());
}
#[test]
fn ungrouped_null_and_late_limit_retry() {
    let p = plan(false);
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = AvgEngine::new(&p, lim).unwrap();
    let initial = snapshot(e.output());
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].0.values(), &[Value::Null]);
    assert_eq!(initial[0].1, 1);
    let input = row(Some(1), Some(5));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(snapshot(e.output()), initial);
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(None, None), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(input, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}
#[test]
fn equal_values_with_different_display_scale_emit_replacement() {
    let p = plan(false);
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let one = row(None, Some(1));
    let two = row(None, Some(2));
    e.apply(
        Epoch(0),
        RelationId(1),
        &vec![(one.clone(), 9999), (two.clone(), 1)],
    )
    .unwrap();
    let k = 99_999_999i64;
    let changes = vec![(one, 9999 * (k - 1)), (two, k - 1)];
    let delta = e.apply(Epoch(1), RelationId(1), &changes).unwrap();
    let delta: Vec<_> = delta.iter().collect();
    assert_eq!(delta.len(), 2);
    let [Value::Numeric(old)] = delta[0].0.values() else {
        panic!("old numeric")
    };
    let [Value::Numeric(new)] = delta[1].0.values() else {
        panic!("new numeric")
    };
    assert_eq!(delta[0].1, -1);
    assert_eq!(delta[1].1, 1);
    assert_eq!(old.to_string(), "1.00010000000000000000");
    assert_eq!(old.scale(), 20);
    assert_eq!(new.to_string(), "1.0001000000000000");
    assert_eq!(new.scale(), 16);
    assert_eq!(old, new);
}
#[test]
fn unsupported_shapes_remain_closed() {
    use rock_algebra::{Expr, PlanError, Projection};
    let p = plan(false);
    assert!(matches!(
        CountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    assert!(matches!(
        SumEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let proj = Plan::project(
        p,
        vec![Projection {
            id: FieldId(9),
            name: "a".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    assert!(AvgEngine::new(&proj, limits()).is_ok());
    assert!(matches!(
        AvgEngine::new(&Plan::source(RelationId(1), schema()), limits()),
        Err(Error::UnsupportedPlan)
    ));
    let filtered = Plan::filter(
        Plan::source(RelationId(1), schema()),
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let filtered = Plan::filter(
        filtered,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert_eq!(
        Plan::avg_bigint(filtered, vec![], FieldId(2), FieldId(3), "avg".into()),
        Err(PlanError::WrongExpressionType)
    );
    let decimal_schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::Decimal(rock_core::decimal::DecimalType::new(8, 2).unwrap()),
        nullable: true,
    }])
    .unwrap();
    assert_eq!(
        Plan::avg_bigint(
            Plan::source(RelationId(1), decimal_schema),
            vec![],
            FieldId(1),
            FieldId(2),
            "avg".into()
        ),
        Err(PlanError::WrongExpressionType)
    );
    let right = Schema::new(vec![Field {
        id: FieldId(4),
        name: "k".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let joined = Plan::inner_join(
        Plan::source(RelationId(1), schema()),
        Plan::source(RelationId(2), right),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    assert_eq!(
        Plan::avg_bigint(joined, vec![], FieldId(2), FieldId(3), "avg".into()),
        Err(PlanError::WrongExpressionType)
    );
}

#[test]
fn widened_count_and_negative_tie() {
    let p = plan(false);
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    let input = vec![
        (row(Some(1), Some(0)), i64::MAX),
        (row(Some(2), Some(0)), i64::MAX),
        (row(Some(3), Some(1)), 1),
    ];
    add(&mut bag, e.apply(Epoch(0), RelationId(1), &input).unwrap());
    let expected = BTreeMap::from([(out(&p, vec![numeric(54_210_108_624_275_222, 36)]), 1)]);
    check(&p, &bag, input, expected);
    let [Value::Numeric(value)] = bag.keys().next().unwrap().values() else {
        panic!("numeric")
    };
    assert_eq!(value.scale(), 36);
    assert_eq!(value.to_string(), "0.000000000000000000054210108624275222");
    let mut other = AvgEngine::new(&p, limits()).unwrap();
    let result = other
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![
                (row(None, Some(-999_999_999_999_999_999)), 1),
                (row(None, Some(-999_999_999_999_999_998)), 1),
            ],
        )
        .unwrap();
    let result: Vec<_> = result.iter().collect();
    let [Value::Numeric(value)] = result[1].0.values() else {
        panic!("numeric")
    };
    assert_eq!(value.scale(), 0);
    assert_eq!(value.to_string(), "-999999999999999999");
}

#[test]
fn work_limit_rejection_preserves_source_and_epoch() {
    let p = plan(false);
    let input = row(None, Some(7));
    let mut lo = 0usize;
    let mut hi = limits().work;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut lim = limits();
        lim.work = mid;
        let ok = AvgEngine::new(&p, lim).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)])
                .is_ok()
        });
        if ok {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut lim = limits();
    lim.work = lo - 1;
    let mut e = AvgEngine::new(&p, lim).unwrap();
    let before = snapshot(e.output());
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(snapshot(e.output()), before);
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(input, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn avg_finalization_work_is_charged_before_commit() {
    let avg = plan(false);
    let sum = Plan::sum_bigint(
        Plan::source(RelationId(1), schema()),
        vec![],
        FieldId(2),
        FieldId(3),
        "avg".into(),
    )
    .unwrap();
    let input = row(None, Some(7));
    let threshold = |is_avg: bool| {
        let mut lo = 0usize;
        let mut hi = limits().work;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut lim = limits();
            lim.work = mid;
            let ok = if is_avg {
                AvgEngine::new(&avg, lim).is_ok_and(|mut e| {
                    e.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)])
                        .is_ok()
                })
            } else {
                SumEngine::new(&sum, lim).is_ok_and(|mut e| {
                    e.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)])
                        .is_ok()
                })
            };
            if ok {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        lo
    };
    assert_eq!(threshold(true) - threshold(false), 4 * 8192);
}

#[test]
fn materialized_output_preserves_equal_values_with_different_scales() {
    let p = plan(false);
    let mut engine = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, engine.output());
    let one = row(None, Some(1));
    let two = row(None, Some(2));
    add(
        &mut bag,
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(one.clone(), 9999), (two.clone(), 1)],
            )
            .unwrap(),
    );
    let old = bag.keys().next().unwrap().clone();
    let k = 99_999_999i64;
    add(
        &mut bag,
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(one, 9999 * (k - 1)), (two, k - 1)],
            )
            .unwrap(),
    );
    assert_eq!(bag.len(), 1);
    let new = bag.keys().next().unwrap();
    let ([Value::Numeric(a)], [Value::Numeric(b)]) = (old.values(), new.values()) else {
        panic!()
    };
    assert_eq!(a, b);
    assert_ne!(&old, new);
    assert_eq!(a.to_string(), "1.00010000000000000000");
    assert_eq!(b.to_string(), "1.0001000000000000");
    assert_eq!(b.scale(), 16);
    assert_eq!(bag[new], 1);
}

#[test]
fn projected_avg_preserves_keys_values_and_retry() {
    use rock_algebra::{Expr, Projection};
    let p = Plan::project(
        plan(true),
        vec![
            Projection {
                id: FieldId(10),
                name: "avg".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(11),
                name: "g".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "again".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    assert!(e.output().is_empty());
    let a = row(Some(7), Some(1));
    let b = row(Some(7), Some(2));
    let null = row(None, None);
    let changes = vec![(a.clone(), 1), (b.clone(), 2), (null.clone(), 1)];
    add(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &changes).unwrap(),
    );
    let value = numeric(16_666_666_666_666_667, 16);
    check(
        &p,
        &bag,
        changes,
        BTreeMap::from([
            (out(&p, vec![value.clone(), Value::BigInt(7), value]), 1),
            (out(&p, vec![Value::Null, Value::Null, Value::Null]), 1),
        ]),
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, -2)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(null, 1)],
        BTreeMap::from([(out(&p, vec![Value::Null, Value::Null, Value::Null]), 1)]),
    );
}

#[test]
fn projected_avg_rejects_computation_and_preserves_display_scale() {
    use rock_algebra::{Expr, Projection};
    let grouped = plan(true);
    let computed = Plan::project(
        grouped,
        vec![
            Projection {
                id: FieldId(10),
                name: "g".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(11),
                name: "avg".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(12),
                name: "constant".into(),
                expr: Expr::Literal {
                    value: Value::BigInt(1),
                    data_type: LogicalType::BigInt,
                },
            },
        ],
    )
    .unwrap();
    assert!(matches!(
        AvgEngine::new(&computed, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let projected = Plan::project(
        plan(false),
        vec![
            Projection {
                id: FieldId(10),
                name: "avg".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(11),
                name: "again".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let mut e = AvgEngine::new(&projected, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    let one = row(None, Some(1));
    let two = row(None, Some(2));
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(one.clone(), 9999), (two.clone(), 1)],
        )
        .unwrap(),
    );
    let k = 99_999_999i64;
    add(
        &mut bag,
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(one, 9999 * (k - 1)), (two, k - 1)],
        )
        .unwrap(),
    );
    assert_eq!(bag.len(), 1);
    let [Value::Numeric(a), Value::Numeric(b)] = bag.keys().next().unwrap().values() else {
        panic!("projected AVG")
    };
    assert_eq!(a.scale(), 16);
    assert_eq!(a.to_string(), "1.0001000000000000");
    assert_eq!(a.scale(), b.scale());
    assert_eq!(a.try_coefficient(), b.try_coefficient());
}

#[test]
fn projected_avg_work_rejection_preserves_source_and_epoch() {
    use rock_algebra::{Expr, Projection};
    let direct = plan(true);
    let projections = (0..12)
        .map(|i| Projection {
            id: FieldId(10 + i),
            name: format!("c{i}"),
            expr: Expr::Column(if i % 2 == 0 { FieldId(1) } else { FieldId(3) }),
        })
        .collect();
    let projected = Plan::project(direct.clone(), projections).unwrap();
    let a = row(Some(1), Some(4));
    let mut lo = 0;
    let mut hi = limits().work;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut bound = limits();
        bound.work = mid;
        if AvgEngine::new(&projected, bound).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .is_ok()
        }) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut bound = limits();
    bound.work = lo - 1;
    let mut e = AvgEngine::new(&projected, bound).unwrap();
    let mut base = AvgEngine::new(&direct, bound).unwrap();
    assert!(
        base.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .is_ok()
    );
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn projected_avg_output_limit_rejects_and_retries_atomically() {
    use rock_algebra::{Expr, Projection};
    let p = Plan::project(
        plan(false),
        vec![Projection {
            id: FieldId(10),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = AvgEngine::new(&p, bound).unwrap();
    let before = snapshot(e.output());
    let a = row(Some(1), Some(4));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(snapshot(e.output()), before);
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(None, None), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn avg_handles_narrow_group_and_payload_with_retry() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::SmallInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "payload".into(),
            data_type: LogicalType::Integer,
            nullable: false,
        },
    ])
    .unwrap();
    let p = Plan::avg_bigint(
        Plan::source(RelationId(1), schema.clone()),
        vec![FieldId(1)],
        FieldId(2),
        FieldId(4),
        "avg".into(),
    )
    .unwrap();
    let input = Row::new(
        &schema,
        vec![
            Value::SmallInt(i16::MIN),
            Value::BigInt(2),
            Value::Integer(i32::MAX),
        ],
    )
    .unwrap();
    let mut e = AvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 2)])
            .unwrap(),
    );
    assert_eq!(bag.len(), 1);
    let [Value::SmallInt(group), Value::Numeric(value)] = bag.keys().next().unwrap().values()
    else {
        panic!("AVG output")
    };
    assert_eq!(*group, i16::MIN);
    assert_eq!(value.to_string(), "2.0000000000000000");
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(input.clone(), -3)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(input, -2)])
            .unwrap(),
    );
    assert!(bag.is_empty());
}

#[test]
fn dropped_avg_group_keys_keep_colliding_display_representations() {
    use rock_algebra::{Expr, Projection};
    let p = Plan::project(
        plan(true),
        vec![
            Projection {
                id: FieldId(10),
                name: "avg".into(),
                expr: Expr::Column(FieldId(3)),
            },
            Projection {
                id: FieldId(11),
                name: "again".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let mut bound = limits();
    bound.work = 2_000_000_000;
    let mut engine = AvgEngine::new(&p, bound).unwrap();
    let mut bag = BTreeMap::new();
    let a1 = row(Some(1), Some(1));
    let a2 = row(Some(1), Some(2));
    let b1 = row(Some(2), Some(1));
    let b2 = row(Some(2), Some(2));
    let k = 99_999_999i64;
    add(
        &mut bag,
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a1.clone(), 9999), (a2.clone(), 1), (b1, 9999 * k), (b2, k)],
            )
            .unwrap(),
    );
    let rows = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::Numeric(a), Value::Numeric(b)] = r.values() else {
                    panic!("expected repeated AVG");
                };
                assert_eq!(a.scale(), b.scale());
                assert_eq!(a.try_coefficient(), b.try_coefficient());
                (a.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        rows(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
    add(
        &mut bag,
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(a1.clone(), 9999 * (k - 1)), (a2.clone(), k - 1)],
            )
            .unwrap(),
    );
    assert_eq!(
        rows(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2)])
    );
    add(
        &mut bag,
        engine
            .apply(
                Epoch(2),
                RelationId(1),
                &vec![(a1, -9999 * (k - 1)), (a2, -(k - 1))],
            )
            .unwrap(),
    );
    assert_eq!(
        rows(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
}

#[test]
fn collapsed_avg_zero_columns_and_state_limit_retry() {
    use rock_algebra::{Expr, Projection};
    let ungrouped = Plan::project(plan(false), vec![]).unwrap();
    let mut engine = AvgEngine::new(&ungrouped, limits()).unwrap();
    assert_eq!(snapshot(engine.output())[0].0.values(), &[]);
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(None, Some(5)), 1)])
            .unwrap()
            .is_empty()
    );
    let grouped = Plan::project(
        plan(true),
        vec![Projection {
            id: FieldId(10),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let mut bound = limits();
    bound.work = 2_000_000_000;
    bound.state_rows = 3;
    let mut engine = AvgEngine::new(&grouped, bound).unwrap();
    let a = row(Some(1), Some(1));
    engine
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    let before = snapshot(engine.output());
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(row(Some(1), Some(2)), 1)])
            .err(),
        Some(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(snapshot(engine.output()), before);
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(row(Some(1), Some(2)), -1)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
}

#[test]
fn collapsed_avg_output_limit_rejects_and_retries() {
    use rock_algebra::{Expr, Projection};
    let p = Plan::project(
        plan(true),
        vec![Projection {
            id: FieldId(10),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let mut bound = limits();
    bound.work = 2_000_000_000;
    bound.output_rows = 1;
    let mut engine = AvgEngine::new(&p, bound).unwrap();
    let a = row(Some(1), Some(1));
    let b = row(Some(2), Some(2));
    assert_eq!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 1), (b.clone(), 1)]
            )
            .err(),
        Some(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(a, 1)])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(b, -1)]).err(),
        Some(Error::InvalidMultiplicity)
    );
}

#[test]
fn collapsed_avg_byte_and_work_limits_leave_source_uncommitted() {
    use rock_algebra::{Expr, Projection};
    let p = Plan::project(
        plan(true),
        vec![Projection {
            id: FieldId(10),
            name: "avg".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    let a = row(Some(1), Some(4));
    for work in [false, true] {
        let mut lo = 1usize;
        let mut hi = if work { 2_000_000_000 } else { 5_000_000 };
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut bound = limits();
            if work {
                bound.work = mid;
            } else {
                bound.bytes = mid;
                bound.work = 2_000_000_000;
            }
            let ok = AvgEngine::new(&p, bound).is_ok_and(|mut e| {
                e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                    .is_ok()
            });
            if ok {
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
            bound.work = 2_000_000_000;
        }
        let mut engine = AvgEngine::new(&p, bound).unwrap();
        let error = if work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(
            engine
                .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .err(),
            Some(error)
        );
        assert_eq!(engine.epoch(), Epoch(0));
        assert!(engine.output().is_empty());
        assert!(
            engine
                .apply(Epoch(0), RelationId(1), &vec![])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            engine
                .apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
                .err(),
            Some(Error::InvalidMultiplicity)
        );
    }
}

#[test]
fn grouped_zero_column_avg_consolidates_and_retries_retractions() {
    let p = Plan::project(plan(true), vec![]).unwrap();
    let mut engine = AvgEngine::new(&p, limits()).unwrap();
    let a = row(Some(1), Some(1));
    let b = row(None, None);
    let mut bag = BTreeMap::new();
    let delta = engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)],
        )
        .unwrap();
    assert_eq!(delta.len(), 1);
    let (empty, weight) = delta.iter().next().unwrap();
    assert!(empty.values().is_empty());
    assert_eq!(weight, 2);
    add(&mut bag, delta);
    let delta = engine
        .apply(Epoch(1), RelationId(1), &vec![(a, -1)])
        .unwrap();
    assert_eq!(delta.iter().next().unwrap().1, -1);
    add(&mut bag, delta);
    assert_eq!(bag.values().copied().collect::<Vec<_>>(), vec![1]);
    let prior = snapshot(engine.output());
    assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(b.clone(), -2)])
            .err(),
        Some(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(snapshot(engine.output()), prior);
    let delta = engine
        .apply(Epoch(2), RelationId(1), &vec![(b, -1)])
        .unwrap();
    assert_eq!(delta.iter().next().unwrap().1, -1);
    add(&mut bag, delta);
    assert!(bag.is_empty());
}
