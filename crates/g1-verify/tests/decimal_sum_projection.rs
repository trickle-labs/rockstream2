//! Direct SQL-bound DECIMAL SUM projection through the incremental engine.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;
fn schema() -> Schema {
    let t = DecimalType::new(38, 2).unwrap();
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
            data_type: LogicalType::Decimal(t),
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(g: Option<i64>, v: Option<i128>, id: i64) -> Row {
    let t = DecimalType::new(38, 2).unwrap();
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, |v| Value::Decimal(Decimal::new(t, v).unwrap())),
            Value::BigInt(id),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 32,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn out(p: &rock_algebra::Plan, v: Value, g: Value) -> Row {
    Row::new(p.schema(), vec![v, g]).unwrap()
}
fn accum(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (r, w) in delta {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
#[test]
fn bound_grouped_decimal_sum_wide_null_and_retry() {
    let p = bind(
        "SELECT SUM(v), g FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let a = row(Some(1), Some(max), 1);
    let b = row(Some(1), Some(max), 2);
    let null = row(None, None, 3);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    accum(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![
                (a.clone(), i64::MAX),
                (b.clone(), i64::MAX),
                (null.clone(), 1),
            ],
        )
        .unwrap(),
    );
    let exact: NumericInteger = "1844674407370955161399999999999999999981553255926290448386"
        .parse()
        .unwrap();
    let expected = BTreeMap::from([
        (
            out(
                &p,
                Value::Numeric(ScaledNumeric::new(exact, 2).unwrap()),
                Value::BigInt(1),
            ),
            1,
        ),
        (out(&p, Value::Null, Value::Null), 1),
    ]);
    assert_eq!(bag, expected);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(
                RelationId(1),
                vec![
                    (a.clone(), i64::MAX),
                    (b.clone(), i64::MAX),
                    (null.clone(), 1)
                ]
            )]),
            ReferenceLimits {
                work: 2_000_000,
                rows: 10000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        expected
    );
    let scaled = bag
        .keys()
        .find_map(|r| match r.values() {
            [Value::Numeric(v), Value::BigInt(1)] => Some(v),
            _ => None,
        })
        .unwrap();
    assert_eq!(scaled.scale(), 2);
    assert_eq!(
        scaled.to_string(),
        "18446744073709551613999999999999999999815532559262904483.86"
    );
    let previous = e.output().to_vec();
    let invalid = row(Some(9), Some(1), 9);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(invalid, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), previous);
    accum(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -i64::MAX)])
            .unwrap(),
    );
    let half: NumericInteger = "922337203685477580699999999999999999990776627963145224193"
        .parse()
        .unwrap();
    let expected = BTreeMap::from([
        (
            out(
                &p,
                Value::Numeric(ScaledNumeric::new(half, 2).unwrap()),
                Value::BigInt(1),
            ),
            1,
        ),
        (out(&p, Value::Null, Value::Null), 1),
    ]);
    assert_eq!(bag, expected);
}
#[test]
fn bound_decimal_sum_empty() {
    let p = bind("SELECT SUM(v) FROM items", "items", RelationId(1), schema()).unwrap();
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let null = Row::new(p.schema(), vec![Value::Null]).unwrap();
    assert_eq!(e.output(), &[(null, 1)]);
    let a = row(Some(1), Some(123), 1);
    let values = e.apply(Epoch(0), RelationId(1), &vec![(a, 2)]).unwrap();
    let [Value::Numeric(n)] = values[1].0.values() else {
        panic!()
    };
    assert_eq!(n.scale(), 2);
    assert_eq!(n.to_string(), "2.46");
}

#[test]
fn bound_decimal_projection_work_rejection_is_atomic() {
    let sql = "SELECT g, g, g, g, g, g, g, g, SUM(v) FROM items GROUP BY g";
    let p = bind(sql, "items", RelationId(1), schema()).unwrap();
    let rock_algebra::Node::Project { input, .. } = p.node() else {
        panic!()
    };
    let a = row(Some(1), Some(123), 1);
    let mut lo = 0usize;
    let mut hi = limits().work;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut l = limits();
        l.work = mid;
        let success = SumEngine::new(&p, l).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .is_ok()
        });
        if success { hi = mid } else { lo = mid + 1 }
    }
    let mut l = limits();
    l.work = lo - 1;
    let mut projected = SumEngine::new(&p, l).unwrap();
    let mut direct = SumEngine::new(input, l).unwrap();
    assert!(
        direct
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .is_ok()
    );
    assert_eq!(
        projected.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(projected.epoch(), Epoch(0));
    assert!(projected.output().is_empty());
    assert!(
        projected
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        projected.apply(Epoch(1), RelationId(1), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(projected.epoch(), Epoch(1));
}

#[test]
fn decimal_sum_join_binds_distinct_sources_and_rejects_self_join() {
    use rock_engine::JoinCountEngine;
    use rock_sql::{BindError, Relation, bind_join};
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let p = bind_join(
        "SELECT SUM(l.v) FROM lefts l JOIN rights r ON l.g = r.g",
        &relations,
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        e.output(),
        &[(Row::new(p.schema(), vec![Value::Null]).unwrap(), 1)]
    );
    let delta = e
        .apply(
            Epoch(0),
            &vec![(row(Some(1), Some(1234), 1), 1)],
            &vec![(row(Some(1), None, 2), 1)],
        )
        .unwrap();
    let sum = Value::Numeric(ScaledNumeric::new(NumericInteger::from(1234), 2).unwrap());
    assert_eq!(
        delta,
        &[
            (Row::new(p.schema(), vec![Value::Null]).unwrap(), -1),
            (Row::new(p.schema(), vec![sum]).unwrap(), 1)
        ]
    );
    assert_eq!(
        bind_join(
            "SELECT SUM(l.v) FROM lefts l JOIN lefts r ON l.g = r.g",
            &relations
        ),
        Err(BindError::Unsupported)
    );
}

#[test]
fn projected_decimal_sum_preserves_extreme_scales_and_retractions() {
    use rock_algebra::{Expr, Plan, Projection};
    for scale in [-1000, 1000] {
        let ty = DecimalType::new(1, scale).unwrap();
        let input = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::Decimal(ty),
            nullable: true,
        }])
        .unwrap();
        let direct = Plan::sum_decimal(
            Plan::source(RelationId(1), input.clone()),
            vec![],
            FieldId(1),
            FieldId(2),
            "sum".into(),
        )
        .unwrap();
        let plan = Plan::project(
            direct,
            vec![
                Projection {
                    id: FieldId(3),
                    name: "a".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(4),
                    name: "b".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap();
        let row = Row::new(&input, vec![Value::Decimal(Decimal::new(ty, 1).unwrap())]).unwrap();
        let mut e = SumEngine::new(&plan, limits()).unwrap();
        let result = e
            .apply(Epoch(0), RelationId(1), &vec![(row.clone(), 2)])
            .unwrap();
        let [Value::Numeric(a), Value::Numeric(b)] = result[1].0.values() else {
            panic!("projected numeric")
        };
        assert_eq!(a.try_coefficient(), Some(NumericInteger::from(2)));
        assert_eq!(b.try_coefficient(), Some(NumericInteger::from(2)));
        assert_eq!(a.scale(), scale);
        assert_eq!(b.scale(), scale);
        let expected = if scale < 0 {
            format!("2{}", "0".repeat(1000))
        } else {
            format!("0.{}2", "0".repeat(999))
        };
        assert_eq!(a.to_string(), expected);
        assert_eq!(b.to_string(), expected);
        let null = Row::new(plan.schema(), vec![Value::Null, Value::Null]).unwrap();
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(row, -2)])
                .unwrap()
                .last(),
            Some(&(null, 1))
        );
    }
}

#[test]
fn sql_decimal_sum_accepts_unreferenced_narrow_payload_and_retries() {
    for (ty, narrow) in [
        (LogicalType::SmallInt, Value::SmallInt(i16::MIN)),
        (LogicalType::Integer, Value::Integer(i32::MAX)),
    ] {
        let decimal_type = DecimalType::new(8, 2).unwrap();
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "n".into(),
                data_type: ty,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: LogicalType::Decimal(decimal_type),
                nullable: true,
            },
        ])
        .unwrap();
        let narrow_plan = bind(
            "SELECT SUM(n) FROM items",
            "items",
            RelationId(1),
            schema.clone(),
        )
        .unwrap();
        let narrow_row = Row::new(&schema, vec![narrow.clone(), Value::Null]).unwrap();
        let expected = match narrow {
            Value::SmallInt(n) => i64::from(n),
            Value::Integer(n) => i64::from(n),
            _ => unreachable!(),
        } * 2;
        let mut narrow_engine = SumEngine::new(&narrow_plan, limits()).unwrap();
        let delta = narrow_engine
            .apply(Epoch(0), RelationId(1), &vec![(narrow_row, 2)])
            .unwrap();
        assert_eq!(delta.len(), 2);
        assert!(
            delta
                .iter()
                .any(|(row, weight)| row.values() == [Value::Null] && *weight == -1)
        );
        assert!(
            delta
                .iter()
                .any(|(row, weight)| row.values() == [Value::BigInt(expected)] && *weight == 1)
        );
        let plan = bind(
            "SELECT SUM(v) FROM items",
            "items",
            RelationId(1),
            schema.clone(),
        )
        .unwrap();
        let input = Row::new(
            &schema,
            vec![
                narrow,
                Value::Decimal(Decimal::new(decimal_type, 123).unwrap()),
            ],
        )
        .unwrap();
        let mut engine = SumEngine::new(&plan, limits()).unwrap();
        let mut bag = BTreeMap::new();
        accum(&mut bag, engine.output());
        accum(
            &mut bag,
            engine
                .apply(Epoch(0), RelationId(1), &vec![(input.clone(), 2)])
                .unwrap(),
        );
        let expected = Row::new(
            plan.schema(),
            vec![Value::Numeric(
                ScaledNumeric::new(NumericInteger::from(246), 2).unwrap(),
            )],
        )
        .unwrap();
        assert_eq!(bag, BTreeMap::from([(expected, 1)]));
        assert_eq!(
            engine.apply(Epoch(1), RelationId(1), &vec![(input.clone(), -3)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(engine.epoch(), Epoch(1));
        accum(
            &mut bag,
            engine
                .apply(Epoch(1), RelationId(1), &vec![(input, -1)])
                .unwrap(),
        );
        let expected = Row::new(
            plan.schema(),
            vec![Value::Numeric(
                ScaledNumeric::new(NumericInteger::from(123), 2).unwrap(),
            )],
        )
        .unwrap();
        assert_eq!(bag, BTreeMap::from([(expected, 1)]));
    }
}

#[test]
fn dropped_decimal_group_keys_consolidate_nulls_and_preserve_scale() {
    let p = bind(
        "SELECT SUM(v) FROM items GROUP BY g",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let a = row(Some(1), Some(123), 1);
    let b = row(Some(2), Some(123), 2);
    let n = row(None, None, 3);
    let c = row(Some(3), Some(200), 4);
    let a2 = row(Some(1), Some(200), 1);
    let mut engine = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    accum(
        &mut bag,
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![
                    (a.clone(), 1),
                    (b.clone(), 1),
                    (n.clone(), 1),
                    (c.clone(), 1),
                ],
            )
            .unwrap(),
    );
    let numeric = Value::Numeric(ScaledNumeric::new(NumericInteger::from(123), 2).unwrap());
    let sum_row = Row::new(p.schema(), vec![numeric]).unwrap();
    let null_row = Row::new(p.schema(), vec![Value::Null]).unwrap();
    let two = Row::new(
        p.schema(),
        vec![Value::Numeric(
            ScaledNumeric::new(NumericInteger::from(200), 2).unwrap(),
        )],
    )
    .unwrap();
    let expected = BTreeMap::from([
        (sum_row.clone(), 2),
        (two.clone(), 1),
        (null_row.clone(), 1),
    ]);
    assert_eq!(bag, expected);
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(
                RelationId(1),
                vec![
                    (a.clone(), 1),
                    (b.clone(), 1),
                    (n.clone(), 1),
                    (c.clone(), 1)
                ]
            )]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        expected
    );
    let check_scales = |bag: &BTreeMap<Row, i64>| {
        let numeric = bag
            .keys()
            .filter_map(|row| match row.values() {
                [Value::Numeric(value)] => Some(value),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(numeric.len(), 2);
        assert!(numeric.iter().all(|value| value.scale() == 2));
        assert_eq!(
            numeric.iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["1.23", "2.00"]
        );
    };
    check_scales(&bag);
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    accum(
        &mut bag,
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -1), (a2.clone(), 1)])
            .unwrap(),
    );
    assert_eq!(
        bag,
        BTreeMap::from([
            (sum_row.clone(), 1),
            (two.clone(), 2),
            (null_row.clone(), 1)
        ])
    );
    check_scales(&bag);
    accum(
        &mut bag,
        engine
            .apply(Epoch(2), RelationId(1), &vec![(a2, -1)])
            .unwrap(),
    );
    assert_eq!(
        bag,
        BTreeMap::from([(sum_row, 1), (two, 1), (null_row.clone(), 1)])
    );
    check_scales(&bag);
    accum(
        &mut bag,
        engine
            .apply(Epoch(3), RelationId(1), &vec![(b, -1), (c, -1), (n, -1)])
            .unwrap(),
    );
    assert!(bag.is_empty());
}
