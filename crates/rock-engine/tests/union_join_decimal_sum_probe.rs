//! Local discriminator for binary UNION roles feeding DECIMAL SUM.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn render(rows: &[(Row, i64)]) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for (r, w) in rows {
        let value = match r.values() {
            [Value::Null] => "NULL".to_owned(),
            [Value::Numeric(v)] => v.to_string(),
            _ => panic!("SUM"),
        };
        assert!(out.insert(value, *w).is_none());
    }
    out
}
#[test]
fn repeated_physical_source_counts_both_union_roles_without_narrowing() {
    let d = DecimalType::new(38, 0).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let union = Plan::union_all(source.clone(), source.clone()).unwrap();
    let right = Plan::project(
        source,
        vec![
            Projection {
                id: FieldId(3),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(4),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(union, right, vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = Plan::sum_decimal(j, vec![], FieldId(4), FieldId(5), "sum".into()).unwrap();
    let dmax = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let row = Row::new(
        &schema,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, dmax).unwrap()),
        ],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let expected = "17014118346046923169479381556846500249629858816539530768305206184431534997502";
    let batch = vec![(row.clone(), i64::MAX)];
    let r = e
        .apply_sources(Epoch(0), &[(RelationId(1), &batch)])
        .unwrap();
    assert_eq!(
        render(r),
        BTreeMap::from([("NULL".into(), -1), (expected.into(), 1)])
    );
    let refs = evaluate(
        &p,
        &Sources::from([(RelationId(1), batch)]),
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        render(&refs.into_iter().collect::<Vec<_>>()),
        BTreeMap::from([(expected.into(), 1)])
    );
    let invalid = vec![(row.clone(), i64::MIN)];
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &invalid)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let remove = vec![(row, -i64::MAX)];
    let r = e
        .apply_sources(Epoch(1), &[(RelationId(1), &remove)])
        .unwrap();
    assert_eq!(
        render(r),
        BTreeMap::from([("NULL".into(), 1), (expected.into(), -1)])
    );
}

// Raw grouped cuts were independently calculated from physical source bags
// using integer cents, before comparing engine and reference results here.
#[test]
fn independent_distinct_and_repeated_role_histories() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |k, id, v: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(k),
                Value::BigInt(id),
                v.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let (a, b, n, c, s1, s2, sneg) = (
        row(1, 1, Some(100)),
        row(1, 2, Some(-100)),
        row(2, 3, None),
        row(1, 6, None),
        row(1, 4, Some(500)),
        row(2, 5, Some(100)),
        row(1, 7, Some(-500)),
    );
    for repeated in [false, true] {
        let r = Plan::source(RelationId(1), schema.clone());
        let s = if repeated {
            r.clone()
        } else {
            Plan::source(RelationId(2), schema.clone())
        };
        let union = Plan::union_all(r.clone(), s).unwrap();
        let alias = Plan::project(
            r,
            vec![
                Projection {
                    id: FieldId(4),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(5),
                    name: "id".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(6),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap();
        let j = Plan::inner_join(union, alias, vec![(FieldId(1), FieldId(4))]).unwrap();
        let scalar =
            Plan::sum_decimal(j.clone(), vec![], FieldId(6), FieldId(7), "sum".into()).unwrap();
        let p =
            Plan::sum_decimal(j, vec![FieldId(1)], FieldId(6), FieldId(7), "sum".into()).unwrap();
        let mut scalar_engine = JoinCountEngine::new(&scalar, limits()).unwrap();
        assert_eq!(
            render(scalar_engine.output()),
            BTreeMap::from([("NULL".into(), 1)])
        );
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        assert!(e.output().is_empty());
        let mut result = BTreeMap::<Row, i64>::new();
        let mut rs = BTreeMap::<Row, i64>::new();
        let mut ss = BTreeMap::<Row, i64>::new();
        let add = |bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]| {
            for (row, w) in delta {
                *bag.entry(row.clone()).or_default() += w;
            }
            bag.retain(|_, w| *w != 0);
        };
        let render_group = |bag: &BTreeMap<Row, i64>| -> BTreeMap<String, i64> {
            bag.iter()
                .map(|(row, w)| {
                    (
                        match row.values() {
                            [Value::BigInt(k), Value::Numeric(n)] => format!("{k}:{n}"),
                            [Value::BigInt(k), Value::Null] => format!("{k}:NULL"),
                            _ => panic!("group"),
                        },
                        *w,
                    )
                })
                .collect()
        };
        let dr = vec![(a.clone(), 2), (b.clone(), 1), (n.clone(), 1)];
        let ds = vec![(s1.clone(), 1), (s2.clone(), 1)];
        let delta = if repeated {
            e.apply_sources(Epoch(0), &[(RelationId(1), &dr)]).unwrap()
        } else {
            e.apply_sources(Epoch(0), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            delta
                .iter()
                .map(|(row, _)| row)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            delta.len()
        );
        add(&mut result, delta);
        let scalar_delta = if repeated {
            scalar_engine
                .apply_sources(Epoch(0), &[(RelationId(1), &dr)])
                .unwrap()
        } else {
            scalar_engine
                .apply_sources(Epoch(0), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            render(scalar_delta),
            BTreeMap::from([
                ("NULL".into(), -1),
                (if repeated { "6.00" } else { "4.00" }.into(), 1)
            ])
        );
        add(&mut rs, &dr);
        if !repeated {
            add(&mut ss, &ds)
        }
        assert_eq!(
            render_group(&result),
            BTreeMap::from([
                ("1:".to_owned() + if repeated { "6.00" } else { "4.00" }, 1),
                ("2:NULL".into(), 1)
            ])
        );
        let mut sources = Sources::from([(
            RelationId(1),
            rs.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]);
        if !repeated {
            sources.insert(
                RelationId(2),
                ss.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            );
        }
        assert_eq!(
            evaluate(
                &p,
                &sources,
                ReferenceLimits {
                    rows: 1000,
                    bytes: 100_000_000,
                    work: 1_000_000_000
                }
            )
            .unwrap(),
            result
        );
        if !repeated {
            let bad_r = vec![(c.clone(), 1)];
            let bad_s = vec![(s1.clone(), -2)];
            let before = e.output().to_vec();
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &bad_r), (RelationId(2), &bad_s)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), before);
            let probe = vec![(c.clone(), -1)];
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &probe), (RelationId(2), &vec![])]
                ),
                Err(Error::InvalidMultiplicity)
            );
            let bad_r = vec![(a.clone(), -3)];
            let fresh_s = vec![(sneg.clone(), 1)];
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &bad_r), (RelationId(2), &fresh_s)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), Epoch(1));
            assert_eq!(e.output(), before);
            let probe_s = vec![(sneg.clone(), -1)];
            assert_eq!(
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &vec![]), (RelationId(2), &probe_s)]
                ),
                Err(Error::InvalidMultiplicity)
            );
        }
        let dr = vec![(a.clone(), -1), (c.clone(), 1)];
        let ds = vec![(s1.clone(), -1), (sneg.clone(), 1)];
        let delta = if repeated {
            e.apply_sources(Epoch(1), &[(RelationId(1), &dr)]).unwrap()
        } else {
            e.apply_sources(Epoch(1), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            delta
                .iter()
                .map(|(row, _)| row)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            delta.len()
        );
        add(&mut result, delta);
        let scalar_delta = if repeated {
            scalar_engine
                .apply_sources(Epoch(1), &[(RelationId(1), &dr)])
                .unwrap()
        } else {
            scalar_engine
                .apply_sources(Epoch(1), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            render(scalar_delta),
            BTreeMap::from([
                (if repeated { "6.00" } else { "4.00" }.into(), -1),
                ("0.00".into(), 1)
            ])
        );
        add(&mut rs, &dr);
        if !repeated {
            add(&mut ss, &ds)
        }
        assert_eq!(
            render_group(&result),
            BTreeMap::from([("1:0.00".into(), 1), ("2:NULL".into(), 1)])
        );
        let check_reference =
            |result: &BTreeMap<Row, i64>, rs: &BTreeMap<Row, i64>, ss: &BTreeMap<Row, i64>| {
                let mut sources = Sources::from([(
                    RelationId(1),
                    rs.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                )]);
                if !repeated {
                    sources.insert(
                        RelationId(2),
                        ss.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                    );
                }
                assert_eq!(
                    evaluate(
                        &p,
                        &sources,
                        ReferenceLimits {
                            rows: 1000,
                            bytes: 100_000_000,
                            work: 1_000_000_000
                        }
                    )
                    .unwrap(),
                    *result
                );
            };
        check_reference(&result, &rs, &ss);
        let dr = vec![(b.clone(), -1)];
        let ds = vec![];
        let delta = if repeated {
            e.apply_sources(Epoch(2), &[(RelationId(1), &dr)]).unwrap()
        } else {
            e.apply_sources(Epoch(2), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            delta
                .iter()
                .map(|(row, _)| row)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            delta.len()
        );
        add(&mut result, delta);
        let scalar_delta = if repeated {
            scalar_engine
                .apply_sources(Epoch(2), &[(RelationId(1), &dr)])
                .unwrap()
        } else {
            scalar_engine
                .apply_sources(Epoch(2), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            render(scalar_delta),
            BTreeMap::from([
                ("0.00".into(), -1),
                (if repeated { "4.00" } else { "3.00" }.into(), 1)
            ])
        );
        add(&mut rs, &dr);
        assert_eq!(
            render_group(&result),
            BTreeMap::from([
                ("1:".to_owned() + if repeated { "4.00" } else { "3.00" }, 1),
                ("2:NULL".into(), 1)
            ])
        );
        check_reference(&result, &rs, &ss);
        let dr = vec![(a.clone(), -1)];
        let delta = if repeated {
            e.apply_sources(Epoch(3), &[(RelationId(1), &dr)]).unwrap()
        } else {
            e.apply_sources(Epoch(3), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            delta
                .iter()
                .map(|(row, _)| row)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            delta.len()
        );
        add(&mut result, delta);
        let scalar_delta = if repeated {
            scalar_engine
                .apply_sources(Epoch(3), &[(RelationId(1), &dr)])
                .unwrap()
        } else {
            scalar_engine
                .apply_sources(Epoch(3), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            render(scalar_delta),
            BTreeMap::from([
                (if repeated { "4.00" } else { "3.00" }.into(), -1),
                ("NULL".into(), 1)
            ])
        );
        add(&mut rs, &dr);
        assert_eq!(
            render_group(&result),
            BTreeMap::from([("1:NULL".into(), 1), ("2:NULL".into(), 1)])
        );
        check_reference(&result, &rs, &ss);
        let dr = vec![(c.clone(), -1), (n.clone(), -1)];
        let ds = vec![(sneg.clone(), -1), (s2.clone(), -1)];
        let delta = if repeated {
            e.apply_sources(Epoch(4), &[(RelationId(1), &dr)]).unwrap()
        } else {
            e.apply_sources(Epoch(4), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert_eq!(
            delta
                .iter()
                .map(|(row, _)| row)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            delta.len()
        );
        add(&mut result, delta);
        let scalar_delta = if repeated {
            scalar_engine
                .apply_sources(Epoch(4), &[(RelationId(1), &dr)])
                .unwrap()
        } else {
            scalar_engine
                .apply_sources(Epoch(4), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        assert!(scalar_delta.is_empty());
        add(&mut rs, &dr);
        if !repeated {
            add(&mut ss, &ds)
        }
        assert!(result.is_empty());
        check_reference(&result, &rs, &ss);
    }
}

#[test]
fn non_positional_union_branch_and_three_sources_remain_fenced() {
    use rock_algebra::PlanError;
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let src = |id| Plan::source(RelationId(id), schema.clone());
    let alias = |p| {
        Plan::project(
            p,
            vec![
                Projection {
                    id: FieldId(3),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(4),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap()
    };
    let union = Plan::union_all(src(1), src(2)).unwrap();
    let j = Plan::inner_join(union, alias(src(3)), vec![(FieldId(1), FieldId(3))]).unwrap();
    assert!(matches!(
        Plan::sum_decimal(j, vec![], FieldId(4), FieldId(5), "sum".into()),
        Err(PlanError::WrongExpressionType)
    ));
    let dropped = Plan::project(
        src(2),
        vec![Projection {
            id: FieldId(1),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let one_field = Plan::project(
        src(1),
        vec![Projection {
            id: FieldId(1),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let union = Plan::union_all(one_field, dropped).unwrap();
    let j = Plan::inner_join(union, alias(src(1)), vec![(FieldId(1), FieldId(3))]).unwrap();
    assert!(matches!(
        Plan::sum_decimal(j, vec![], FieldId(4), FieldId(5), "sum".into()),
        Err(PlanError::WrongExpressionType)
    ));
}

#[test]
fn union_nullable_schema_is_or_of_branch_nullability() {
    let d = DecimalType::new(8, 2).unwrap();
    let mut rk = field(1, LogicalType::BigInt);
    rk.nullable = false;
    let mut rv = field(2, LogicalType::Decimal(d));
    rv.nullable = false;
    let rs = Schema::new(vec![rk.clone(), rv.clone()]).unwrap();
    rv.nullable = true;
    let ss = Schema::new(vec![rk, rv]).unwrap();
    let r = Plan::source(RelationId(1), rs.clone());
    let s = Plan::source(RelationId(2), ss.clone());
    let union = Plan::union_all(r.clone(), s).unwrap();
    assert!(union.schema().fields()[1].nullable);
    let alias = Plan::project(
        r,
        vec![
            Projection {
                id: FieldId(3),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(4),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(union, alias, vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = Plan::sum_decimal(j, vec![], FieldId(2), FieldId(5), "sum".into()).unwrap();
    let a = Row::new(
        &rs,
        vec![
            Value::BigInt(7),
            Value::Decimal(Decimal::new(d, 200).unwrap()),
        ],
    )
    .unwrap();
    let b = Row::new(&ss, vec![Value::BigInt(7), Value::Null]).unwrap();
    let (dr, ds) = (vec![(a.clone(), 1)], vec![(b.clone(), 1)]);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(
        render(
            e.apply_sources(Epoch(0), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        ),
        BTreeMap::from([("NULL".into(), -1), ("2.00".into(), 1)])
    );
    let src = Sources::from([(RelationId(1), dr), (RelationId(2), ds)]);
    let out = evaluate(
        &p,
        &src,
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(
        render(&out.into_iter().collect::<Vec<_>>()),
        BTreeMap::from([("2.00".into(), 1)])
    );
}

#[test]
fn wrong_branch_key_and_argument_controls_are_distinct() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |k, id, v: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(k),
                Value::BigInt(id),
                v.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let rs = vec![
        (row(1, 1, Some(100)), 2),
        (row(1, 2, Some(-100)), 1),
        (row(2, 3, None), 1),
    ];
    let ss = vec![(row(1, 4, Some(500)), 1), (row(2, 5, Some(100)), 1)];
    for control in 0..3 {
        let r = Plan::source(RelationId(1), schema.clone());
        let s = Plan::source(RelationId(2), schema.clone());
        let union = Plan::union_all(r.clone(), s).unwrap();
        let alias = Plan::project(
            r,
            vec![
                Projection {
                    id: FieldId(4),
                    name: "k".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(5),
                    name: "id".into(),
                    expr: Expr::Column(FieldId(2)),
                },
                Projection {
                    id: FieldId(6),
                    name: "v".into(),
                    expr: Expr::Column(FieldId(3)),
                },
            ],
        )
        .unwrap();
        let keys = if control == 1 {
            vec![(FieldId(2), FieldId(5))]
        } else {
            vec![(FieldId(1), FieldId(4))]
        };
        let join = Plan::inner_join(union, alias, keys).unwrap();
        let p = Plan::sum_decimal(
            join,
            vec![FieldId(1)],
            if control == 2 { FieldId(3) } else { FieldId(6) },
            FieldId(7),
            "sum".into(),
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let empty = vec![];
        let s = if control == 0 { &empty } else { &ss };
        let delta = e
            .apply_sources(Epoch(0), &[(RelationId(1), &rs), (RelationId(2), s)])
            .unwrap();
        let mut out = BTreeMap::new();
        for (row, w) in delta {
            let key = match row.values() {
                [Value::BigInt(k), Value::Numeric(n)] => format!("{k}:{n}"),
                [Value::BigInt(k), Value::Null] => format!("{k}:NULL"),
                _ => panic!("group"),
            };
            assert!(out.insert(key, *w).is_none());
        }
        let expected = match control {
            0 | 1 => BTreeMap::from([("1:3.00".into(), 1), ("2:NULL".into(), 1)]),
            _ => BTreeMap::from([("1:18.00".into(), 1), ("2:1.00".into(), 1)]),
        };
        assert_eq!(out, expected);
    }
}

#[test]
fn union_sum_resource_rejections_preserve_both_sources_and_retry() {
    let d = DecimalType::new(8, 2).unwrap();
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |k, n| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(d, n).unwrap()),
            ],
        )
        .unwrap()
    };
    let r = Plan::source(RelationId(1), schema.clone());
    let s = Plan::source(RelationId(2), schema.clone());
    let u = Plan::union_all(r.clone(), s).unwrap();
    let alias = Plan::project(
        r,
        vec![
            Projection {
                id: FieldId(3),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(4),
                name: "v".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(u, alias, vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = Plan::sum_decimal(j, vec![FieldId(1)], FieldId(4), FieldId(5), "sum".into()).unwrap();
    let seed = row(1, 200);
    let new = row(1, 400);
    let fresh_s = row(9, 100);
    let empty = vec![];
    let seed_batch = vec![(seed.clone(), 1)];
    let change_r = vec![(seed.clone(), -1), (new.clone(), 1)];
    let change_s = vec![(fresh_s.clone(), 1)];
    let large_r: Vec<_> = (10..16).map(|k| (row(k, 200), 1)).collect();
    let large_s: Vec<_> = (10..16).map(|k| (row(k, 100), 1)).collect();
    for kind in 0..3 {
        let mut l = limits();
        if kind == 0 {
            l.output_rows = 1;
        } else {
            let trial = |n| {
                let mut l = limits();
                if kind == 1 {
                    l.work = n;
                } else {
                    l.bytes = n;
                }
                let Ok(mut e) = JoinCountEngine::new(&p, l) else {
                    return false;
                };
                if e.apply_sources(
                    Epoch(0),
                    &[(RelationId(1), &seed_batch), (RelationId(2), &empty)],
                )
                .is_err()
                {
                    return false;
                }
                e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &large_r), (RelationId(2), &large_s)],
                )
                .is_ok()
            };
            let mut hi = if kind == 1 {
                1_000_000_000
            } else {
                100_000_000
            };
            assert!(trial(hi));
            let mut low = 0;
            while low + 1 < hi {
                let mid = low + (hi - low) / 2;
                if trial(mid) {
                    hi = mid;
                } else {
                    low = mid;
                }
            }
            if kind == 1 {
                l.work = low;
            } else {
                l.bytes = low;
            }
        }
        let mut e = JoinCountEngine::new(&p, l).unwrap();
        let seeded = e
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_batch), (RelationId(2), &empty)],
            )
            .unwrap()
            .to_vec();
        assert_eq!(seeded.len(), 1);
        let before = e.output().to_vec();
        let (bad_r, bad_s) = if kind == 0 {
            (&change_r, &change_s)
        } else {
            (&large_r, &large_s)
        };
        let expected = match kind {
            0 => Error::OutputLimit,
            1 => Error::WorkLimit,
            _ => Error::ByteLimit,
        };
        assert_eq!(
            e.apply_sources(Epoch(1), &[(RelationId(1), bad_r), (RelationId(2), bad_s)]),
            Err(expected)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &vec![(bad_r.last().unwrap().0.clone(), -1)]),
                    (RelationId(2), &empty)
                ]
            ),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[
                    (RelationId(1), &empty),
                    (RelationId(2), &vec![(bad_s[0].0.clone(), -1)])
                ]
            ),
            Err(Error::InvalidMultiplicity)
        );
        let remove = vec![(seed.clone(), -1)];
        let delta = e
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &remove), (RelationId(2), &empty)],
            )
            .unwrap()
            .to_vec();
        assert_eq!(delta, vec![(before[0].0.clone(), -1)]);
        let mut clean = JoinCountEngine::new(&p, l).unwrap();
        clean
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_batch), (RelationId(2), &empty)],
            )
            .unwrap();
        assert_eq!(
            clean
                .apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &remove), (RelationId(2), &empty)]
                )
                .unwrap(),
            delta
        );
        assert_eq!(
            e.apply_sources(
                Epoch(2),
                &[(RelationId(1), &remove), (RelationId(2), &empty)]
            ),
            Err(Error::InvalidMultiplicity)
        );
    }
}
