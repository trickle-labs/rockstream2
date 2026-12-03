use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, JoinEngine, Limits, UnionJoinEngine};
fn field(id: u64, name: &str, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 256,
        state_rows: 2048,
        output_rows: 64,
        bytes: 50_000_000,
        work: 500_000_000,
    }
}
fn project(source: Plan, fields: &[(u64, u64)]) -> Plan {
    Plan::project(
        source,
        fields
            .iter()
            .map(|(id, src)| Projection {
                id: FieldId(*id),
                name: format!("f{id}"),
                expr: Expr::Column(FieldId(*src)),
            })
            .collect(),
    )
    .unwrap()
}

#[test]
fn fixed_public_limits_reject_then_retry_and_retract() {
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "id", LogicalType::BigInt, false),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, "k", LogicalType::BigInt, false)]).unwrap();
    let branch = project(Plan::source(RelationId(1), l.clone()), &[(10, 1), (11, 2)]);
    let plan = Plan::inner_join(
        Plan::union_all(branch.clone(), branch).unwrap(),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(10), FieldId(3))],
    )
    .unwrap();
    let lr = |id| Row::new(&l, vec![Value::BigInt(7), Value::BigInt(id)]).unwrap();
    let rr = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let result = Row::new(
        plan.schema(),
        vec![Value::BigInt(7), Value::BigInt(0), Value::BigInt(7)],
    )
    .unwrap();
    let seed_l = vec![(lr(0), 1)];
    let seed_r = vec![(rr, 1)];
    let small = vec![(lr(0), 1)];
    let retract = vec![(lr(0), -2)];
    let large: Vec<_> = (1..=8).map(|id| (lr(id), 1)).collect();
    let empty = vec![];
    let baseline = limits();
    for kind in 0..4 {
        let make_bounds = |value| {
            let mut b = baseline;
            match kind {
                0 => b.work = value,
                1 => b.bytes = value,
                2 => b.state_rows = value,
                _ => b.output_rows = value,
            }
            b
        };
        let passes = |value| {
            let Ok(mut e) = UnionJoinEngine::new(&plan, make_bounds(value)) else {
                return false;
            };
            e.apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_l), (RelationId(2), &seed_r)],
            )
            .is_ok()
                && e.apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &small), (RelationId(2), &empty)],
                )
                .is_ok()
                && e.apply_sources(
                    Epoch(2),
                    &[(RelationId(1), &retract), (RelationId(2), &empty)],
                )
                .is_ok()
        };
        let (mut low, mut high) = (
            0,
            match kind {
                0 => baseline.work,
                1 => baseline.bytes,
                2 => baseline.state_rows,
                _ => baseline.output_rows,
            },
        );
        assert!(passes(high));
        while low < high {
            let mid = low + (high - low) / 2;
            if passes(mid) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        let bounds = make_bounds(low);
        eprintln!("fixed-limit case {kind}: minimum successful limit {low}");
        let mut e = UnionJoinEngine::new(&plan, bounds).unwrap();
        assert_eq!(
            e.apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_l), (RelationId(2), &seed_r)]
            )
            .unwrap(),
            &[(result.clone(), 2)]
        );
        let expected_error = match kind {
            0 => Error::WorkLimit,
            1 => Error::ByteLimit,
            2 => Error::StateLimit,
            _ => Error::OutputLimit,
        };
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &large), (RelationId(2), &empty)]
            ),
            Err(expected_error)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), &[(result.clone(), 2)]);
        assert_eq!(
            e.apply_sources(
                Epoch(1),
                &[(RelationId(1), &small), (RelationId(2), &empty)]
            )
            .unwrap(),
            &[(result.clone(), 2)]
        );
        assert_eq!(
            e.apply_sources(
                Epoch(2),
                &[(RelationId(1), &retract), (RelationId(2), &empty)]
            )
            .unwrap(),
            &[(result.clone(), -4)]
        );
        let mut clean = UnionJoinEngine::new(&plan, bounds).unwrap();
        clean
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &seed_l), (RelationId(2), &seed_r)],
            )
            .unwrap();
        assert_eq!(
            clean
                .apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &small), (RelationId(2), &empty)]
                )
                .unwrap(),
            &[(result.clone(), 2)]
        );
        assert_eq!(
            clean
                .apply_sources(
                    Epoch(2),
                    &[(RelationId(1), &retract), (RelationId(2), &empty)]
                )
                .unwrap(),
            &[(result.clone(), -4)]
        );
    }
}

#[test]
fn wide_signed_cross_terms_cancel_between_empty_cuts() {
    let left = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "id", LogicalType::BigInt, false),
    ])
    .unwrap();
    let right = Schema::new(vec![field(3, "k", LogicalType::BigInt, false)]).unwrap();
    let branch = project(Plan::source(RelationId(1), left.clone()), &[(10, 1)]);
    let union = Plan::union_all(branch.clone(), branch).unwrap();
    let plan = Plan::inner_join(
        union,
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(10), FieldId(3))],
    )
    .unwrap();
    let r = Row::new(&right, vec![Value::BigInt(7)]).unwrap();
    let rows: Vec<_> = (0..3)
        .map(|id| {
            (
                Row::new(&left, vec![Value::BigInt(7), Value::BigInt(id)]).unwrap(),
                i64::MAX,
            )
        })
        .collect();
    let empty = vec![];
    let initial = vec![(r.clone(), i64::MAX)];
    let mut engine = UnionJoinEngine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &empty), (RelationId(2), &initial)]
            )
            .unwrap(),
        &[]
    );
    let remove = vec![(r, -i64::MAX)];
    assert_eq!(
        engine
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &rows), (RelationId(2), &remove)]
            )
            .unwrap(),
        &[]
    );
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 50_000_000,
        work: 500_000_000,
    };
    for sources in [
        std::collections::BTreeMap::from([
            (RelationId(1), empty.clone()),
            (RelationId(2), initial),
        ]),
        std::collections::BTreeMap::from([(RelationId(1), rows), (RelationId(2), empty)]),
    ] {
        assert_eq!(
            evaluate(&plan, &sources, refs),
            Ok(std::collections::BTreeMap::new())
        );
    }
}

#[test]
fn source_validation_precedes_unmatched_role_errors_and_filters_mask_in_order() {
    let l = Schema::new(vec![field(1, "k", LogicalType::BigInt, false)]).unwrap();
    let r = Schema::new(vec![field(2, "k", LogicalType::BigInt, false)]).unwrap();
    let source = || Plan::source(RelationId(1), l.clone());
    let other = || Plan::source(RelationId(2), r.clone());
    let false_predicate = || Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    };
    let projection = |input| {
        Plan::project(
            input,
            vec![Projection {
                id: FieldId(10),
                name: "derived".into(),
                expr: Expr::Add(
                    Box::new(Expr::Column(FieldId(1))),
                    Box::new(Expr::Literal {
                        value: Value::BigInt(1),
                        data_type: LogicalType::BigInt,
                    }),
                ),
            }],
        )
        .unwrap()
    };
    let make = |left| {
        let union = Plan::union_all(left, project(other(), &[(11, 2)])).unwrap();
        Plan::inner_join(
            union,
            project(other(), &[(20, 2)]),
            vec![(FieldId(10), FieldId(20))],
        )
        .unwrap()
    };
    let eager = make(Plan::filter(projection(source()), false_predicate()).unwrap());
    let masked = make(projection(
        Plan::filter(source(), false_predicate()).unwrap(),
    ));
    let input = vec![(Row::new(&l, vec![Value::BigInt(i64::MAX)]).unwrap(), 1)];
    let empty = vec![];
    let malformed_schema =
        Schema::new(vec![field(2, "k", LogicalType::BinaryUtf8V1, false)]).unwrap();
    let malformed = vec![(
        Row::new(&malformed_schema, vec![Value::Text("bad".into())]).unwrap(),
        0,
    )];
    // A fixed constructor-admitted work budget may fail before a later
    // scalar overflow; adequate work must report the scalar error.
    let mut lo = 0;
    let mut hi = limits().work;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut bound = limits();
        bound.work = mid;
        if UnionJoinEngine::new(&eager, bound).is_ok() {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut bound = limits();
    bound.work = lo;
    let mut low_work = UnionJoinEngine::new(&eager, bound).unwrap();
    assert_eq!(
        low_work.apply_sources(
            Epoch(0),
            &[(RelationId(1), &input), (RelationId(2), &empty)]
        ),
        Err(Error::WorkLimit)
    );
    assert_eq!(low_work.epoch(), Epoch(0));
    assert!(low_work.output().is_empty());
    let mut engine = UnionJoinEngine::new(&eager, limits()).unwrap();
    assert!(matches!(
        engine.apply_sources(
            Epoch(0),
            &[(RelationId(1), &input), (RelationId(2), &malformed)]
        ),
        Err(Error::InvalidRow(_))
    ));
    let invalid = vec![(Row::new(&r, vec![Value::BigInt(7)]).unwrap(), -1)];
    assert_eq!(
        engine.apply_sources(
            Epoch(0),
            &[(RelationId(1), &input), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        engine.apply_sources(
            Epoch(0),
            &[(RelationId(1), &input), (RelationId(2), &empty)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());
    assert_eq!(
        UnionJoinEngine::new(&masked, limits())
            .unwrap()
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &input), (RelationId(2), &empty)]
            )
            .unwrap(),
        &[]
    );
}
#[test]
fn projected_three_max_preimages_null_then_visible_overflow_retry() {
    let s = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, true),
        field(2, "v", LogicalType::BigInt, true),
        field(3, "id", LogicalType::BigInt, false),
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), s.clone());
    let a = project(source.clone(), &[(10, 1), (11, 2)]);
    let u = Plan::union_all(a.clone(), a).unwrap();
    let right = project(source, &[(20, 1), (21, 3)]);
    let p = Plan::inner_join(u, right, vec![(FieldId(10), FieldId(20))]).unwrap();
    let row = |key: Option<i64>, id| {
        Row::new(
            &s,
            vec![
                key.map_or(Value::Null, Value::BigInt),
                Value::Null,
                Value::BigInt(id),
            ],
        )
        .unwrap()
    };
    let mut e = UnionJoinEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let nulls: Vec<_> = (1..=3).map(|id| (row(None, id), i64::MAX)).collect();
    assert!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &nulls)])
            .unwrap()
            .is_empty()
    );
    let mut changes: Vec<_> = (1..=3).map(|id| (row(None, id), -i64::MAX)).collect();
    changes.extend((1..=3).map(|id| (row(Some(1), id), i64::MAX)));
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &changes)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(e.output().is_empty());
    let one = vec![(row(Some(1), 9), 1)];
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(1),
            Value::Null,
            Value::BigInt(1),
            Value::BigInt(9),
        ],
    )
    .unwrap();
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &one)]).unwrap(),
        &[(expected.clone(), 2)]
    );
    let plus = vec![(row(Some(1), 9), 2)];
    assert_eq!(
        e.apply_sources(Epoch(2), &[(RelationId(1), &plus)])
            .unwrap(),
        &[(expected, 16)]
    );
}
#[test]
fn distinct_sources_filtered_role_widens_nullable_and_retries() {
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "active", LogicalType::Boolean, false),
        field(3, "v", LogicalType::BigInt, false),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(4, "k", LogicalType::BigInt, false),
        field(5, "active", LogicalType::Boolean, false),
        field(6, "v", LogicalType::BigInt, true),
    ])
    .unwrap();
    let lsource = Plan::source(RelationId(1), l.clone());
    let rsource = Plan::source(RelationId(2), r.clone());
    let active = Plan::filter(lsource, Expr::Column(FieldId(2))).unwrap();
    let union = Plan::union_all(active, rsource.clone()).unwrap();
    assert!(union.schema().fields()[2].nullable);
    let right = project(rsource, &[(10, 4), (11, 5), (12, 6)]);
    let p = Plan::inner_join(union, right, vec![(FieldId(1), FieldId(10))]).unwrap();
    let lr = |active, v| {
        Row::new(
            &l,
            vec![Value::BigInt(7), Value::Boolean(active), Value::BigInt(v)],
        )
        .unwrap()
    };
    let rr = |v: Option<i64>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(7),
                Value::Boolean(true),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let mut e = UnionJoinEngine::new(&p, limits()).unwrap();
    let l0 = vec![(lr(false, 9), 1)];
    let r0 = vec![(rr(None), 1)];
    let first = Row::new(
        p.schema(),
        vec![
            Value::BigInt(7),
            Value::Boolean(true),
            Value::Null,
            Value::BigInt(7),
            Value::Boolean(true),
            Value::Null,
        ],
    )
    .unwrap();
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &l0), (RelationId(2), &r0)])
            .unwrap(),
        &[(first.clone(), 1)]
    );
    let invalid = vec![(lr(false, 9), -2)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &invalid), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(first.clone(), 1)]);
    let malformed_schema = Schema::new(vec![
        field(4, "k", LogicalType::BigInt, false),
        field(5, "active", LogicalType::Boolean, false),
        field(6, "v", LogicalType::BinaryUtf8V1, true),
    ])
    .unwrap();
    let malformed = Row::new(
        &malformed_schema,
        vec![
            Value::BigInt(7),
            Value::Boolean(true),
            Value::Text("wrong".into()),
        ],
    )
    .unwrap();
    assert!(matches!(
        e.apply_sources(
            Epoch(1),
            &[
                (RelationId(1), &empty),
                (RelationId(2), &vec![(malformed, 0)])
            ]
        ),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(first.clone(), 1)]);
    let l1 = vec![(lr(true, 20), 2)];
    let r1 = vec![(rr(None), 1)];
    let second = Row::new(
        p.schema(),
        vec![
            Value::BigInt(7),
            Value::Boolean(true),
            Value::BigInt(20),
            Value::BigInt(7),
            Value::Boolean(true),
            Value::Null,
        ],
    )
    .unwrap();
    assert_eq!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &l1), (RelationId(2), &r1)])
            .unwrap(),
        &[(first, 3), (second, 4)]
    );
}
#[test]
fn numeric_physical_sources_fail_closed_for_both_join_engines() {
    let n = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "v", LogicalType::Numeric, true),
    ])
    .unwrap();
    let p = Schema::new(vec![field(3, "k", LogicalType::BigInt, false)]).unwrap();
    for numeric_first in [false, true] {
        let ns = Plan::source(RelationId(1), n.clone());
        let ps = Plan::source(RelationId(2), p.clone());
        let nr = project(ns.clone(), &[(10, 1)]);
        let pr = project(ps.clone(), &[(11, 3)]);
        let union = if numeric_first {
            Plan::union_all(nr, pr).unwrap()
        } else {
            Plan::union_all(pr, nr).unwrap()
        };
        assert!(Engine::new(&union, limits()).is_ok());
        let left_id = union.schema().fields()[0].id;
        let right = project(ps, &[(20, 3)]);
        let plan = Plan::inner_join(union, right, vec![(left_id, FieldId(20))]).unwrap();
        assert!(matches!(
            UnionJoinEngine::new(&plan, limits()),
            Err(Error::UnsupportedPlan)
        ));
        let plain = Plan::inner_join(
            ns,
            Plan::source(RelationId(2), p.clone()),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap();
        assert!(matches!(
            JoinEngine::new(&plain, limits()),
            Err(Error::UnsupportedPlan)
        ));
    }
}
