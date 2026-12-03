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
        let p =
            Plan::sum_decimal(j, vec![FieldId(1)], FieldId(6), FieldId(7), "sum".into()).unwrap();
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
        add(&mut result, delta);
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
        }
        let dr = vec![(a.clone(), -1), (c.clone(), 1)];
        let ds = vec![(s1.clone(), -1), (sneg.clone(), 1)];
        let delta = if repeated {
            e.apply_sources(Epoch(1), &[(RelationId(1), &dr)]).unwrap()
        } else {
            e.apply_sources(Epoch(1), &[(RelationId(1), &dr), (RelationId(2), &ds)])
                .unwrap()
        };
        add(&mut result, delta);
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
        add(&mut result, delta);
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
        add(&mut result, delta);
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
        add(&mut result, delta);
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
