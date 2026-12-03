//! Independent raw bags for standalone UNION ALL epochs.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Engine, Error, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    }
}
fn schema(first: u64, nullable: bool) -> Schema {
    Schema::new(vec![
        field(first, "k", LogicalType::BigInt, false),
        field(first + 1, "v", LogicalType::BigInt, nullable),
    ])
    .unwrap()
}
fn row(s: &Schema, k: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(k), v.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn bag(delta: &[(Row, i64)]) -> BTreeMap<Row, i64> {
    let mut out = BTreeMap::new();
    for (r, w) in delta {
        let n = out.entry(r.clone()).or_insert(0i64);
        *n = n.checked_add(*w).unwrap();
    }
    out.retain(|_, v| *v != 0);
    out
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 4_000_000,
        work: 100_000_000,
    }
}
#[test]
fn distinct_sources_use_union_schema_and_validate_nullability_both_directions() {
    for left_nullable in [false, true] {
        let l = schema(1, left_nullable);
        let r = schema(3, !left_nullable);
        let plan = Plan::union_all(
            Plan::source(RelationId(1), l.clone()),
            Plan::source(RelationId(2), r.clone()),
        )
        .unwrap();
        assert_eq!(plan.schema().fields()[0].id, FieldId(1));
        assert!(plan.schema().fields()[1].nullable);
        let mut e = Engine::new(&plan, limits()).unwrap();
        let lv = if left_nullable { None } else { Some(10) };
        let rv = if left_nullable { Some(20) } else { None };
        let left = vec![(row(&l, 1, lv), 1)];
        let right = vec![(row(&r, 2, rv), 1)];
        assert_eq!(
            bag(e
                .apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &right)])
                .unwrap()),
            BTreeMap::from([
                (row(plan.schema(), 1, lv), 1),
                (row(plan.schema(), 2, rv), 1)
            ])
        );
        let empty = vec![];
        let del = vec![(row(&r, 2, rv), -2)];
        assert_eq!(
            e.apply_sources(Epoch(1), &[(RelationId(1), &empty), (RelationId(2), &del)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        let del = vec![(row(&r, 2, rv), -1)];
        assert_eq!(
            bag(e
                .apply_sources(Epoch(1), &[(RelationId(2), &del), (RelationId(1), &empty)])
                .unwrap()),
            BTreeMap::from([(row(plan.schema(), 2, rv), -1)])
        );
    }
}
#[test]
fn repeated_source_projection_collision_keeps_raw_preimages() {
    let s = schema(1, true);
    let source = Plan::source(RelationId(1), s.clone());
    let project = Plan::project(
        source,
        vec![Projection {
            id: FieldId(3),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let plan = Plan::union_all(project.clone(), project).unwrap();
    let mut bounds = limits();
    bounds.input_rows = 2;
    let mut e = Engine::new(&plan, bounds).unwrap();
    let out = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
    let a = row(&s, 1, Some(10));
    let b = row(&s, 1, Some(20));
    assert_eq!(
        bag(e
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 2), (b.clone(), 1)]
            )
            .unwrap()),
        BTreeMap::from([(out.clone(), 6)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row(&s, 1, Some(30)), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        bag(e
            .apply(Epoch(1), RelationId(1), &vec![(a, -1), (b, -1)])
            .unwrap()),
        BTreeMap::from([(out, -4)])
    );
}
#[test]
fn visible_union_overflow_and_cross_source_replacement_are_atomic() {
    let s = schema(1, true);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let x = row(&s, 1, Some(7));
    let empty = vec![];
    let max = vec![(x.clone(), i64::MAX)];
    assert_eq!(
        bag(e
            .apply_sources(Epoch(0), &[(RelationId(1), &max), (RelationId(2), &empty)])
            .unwrap()),
        BTreeMap::from([(x.clone(), i64::MAX)])
    );
    let minus = vec![(x.clone(), -i64::MAX)];
    assert!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &minus), (RelationId(2), &max)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply_sources(Epoch(2), &[(RelationId(2), &minus), (RelationId(1), &max)])
            .unwrap()
            .is_empty()
    );
    let plus = vec![(x.clone(), 1)];
    assert_eq!(
        e.apply_sources(Epoch(3), &[(RelationId(1), &empty), (RelationId(2), &plus)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(3));
    assert!(
        e.apply_sources(Epoch(3), &[(RelationId(1), &minus), (RelationId(2), &max)])
            .unwrap()
            .is_empty()
    );
    let p = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(1), s),
    )
    .unwrap();
    let mut e = Engine::new(&p, limits()).unwrap();
    let half = i64::MAX / 2;
    assert_eq!(
        bag(e
            .apply(Epoch(0), RelationId(1), &vec![(x.clone(), half)])
            .unwrap()),
        BTreeMap::from([(x.clone(), half * 2)])
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(x.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        bag(e.apply(Epoch(1), RelationId(1), &vec![(x, -half)]).unwrap())
            .values()
            .copied()
            .collect::<Vec<_>>(),
        vec![-2 * half]
    );
}

fn numeric_schema() -> Schema {
    Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "n", LogicalType::Numeric, false),
    ])
    .unwrap()
}
fn numeric_row(s: &Schema, k: i64, coefficient: i64, scale: i16) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(k),
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(coefficient), scale).unwrap()),
        ],
    )
    .unwrap()
}
fn numeric_role(source: Plan, out: u64, filtered: bool) -> Plan {
    let through = Plan::project(
        source,
        vec![
            Projection {
                id: FieldId(1),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(2),
                name: "n".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let through = if filtered {
        Plan::filter(
            through,
            Expr::Literal {
                value: Value::Boolean(true),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap()
    } else {
        through
    };
    Plan::project(
        through,
        vec![Projection {
            id: FieldId(out),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap()
}
#[test]
fn numeric_source_witness_and_two_role_observations_are_unobservable() {
    let s = numeric_schema();
    let source = Plan::source(RelationId(1), s.clone());
    let plan = Plan::union_all(
        numeric_role(source.clone(), 3, false),
        numeric_role(source, 4, true),
    )
    .unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let output = Row::new(plan.schema(), vec![Value::BigInt(7)]).unwrap();
    let a = numeric_row(&s, 7, 10, 1);
    let b = numeric_row(&s, 7, 100, 2);
    assert_eq!(
        bag(e
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 2), (b.clone(), 3)]
            )
            .unwrap()),
        BTreeMap::from([(output.clone(), 10)])
    );
    assert_eq!(
        bag(e.apply(Epoch(1), RelationId(1), &vec![(b, -2)]).unwrap()),
        BTreeMap::from([(output.clone(), -4)])
    );
    assert_eq!(
        bag(e.apply(Epoch(2), RelationId(1), &vec![(a, -3)]).unwrap()),
        BTreeMap::from([(output, -6)])
    );
    let invalid = Row::new(&schema(1, true), vec![Value::BigInt(7), Value::Null]).unwrap();
    assert!(matches!(
        e.apply(Epoch(3), RelationId(1), &vec![(invalid, 0)]),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(3));
}
fn plus_role(source: Plan, id: u64, masked: bool) -> Plan {
    let input = if masked {
        Plan::filter(
            source,
            Expr::Literal {
                value: Value::Boolean(false),
                data_type: LogicalType::Boolean,
            },
        )
        .unwrap()
    } else {
        source
    };
    Plan::project(
        input,
        vec![Projection {
            id: FieldId(id),
            name: "v".into(),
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
}
#[test]
fn all_physical_sources_validate_before_any_fallible_role_and_retry() {
    let s = numeric_schema();
    let r = Plan::source(RelationId(1), s.clone());
    let t = Plan::source(RelationId(2), s.clone());
    let plan = Plan::union_all(plus_role(r, 3, false), plus_role(t, 4, true)).unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let overflow = vec![
        (numeric_row(&s, i64::MAX, 10, 1), 1),
        (numeric_row(&s, i64::MAX, 100, 2), 1),
    ];
    let invalid = vec![(numeric_row(&s, 0, 10, 1), -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &overflow), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &overflow), (RelationId(2), &empty)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let good = vec![(numeric_row(&s, 0, 10, 1), 1)];
    let out = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
    assert_eq!(
        bag(e
            .apply_sources(Epoch(0), &[(RelationId(1), &good), (RelationId(2), &empty)])
            .unwrap()),
        BTreeMap::from([(out, 1)])
    );
}
#[test]
fn filter_projection_order_masks_only_the_inner_false_branch() {
    let s = numeric_schema();
    let source = Plan::source(RelationId(1), s.clone());
    let masked = plus_role(source.clone(), 3, true);
    let projected = plus_role(source, 4, false);
    let unmasked = Plan::filter(
        projected,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let plan = Plan::union_all(masked, unmasked).unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let huge = numeric_row(&s, i64::MAX, 10, 1);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(huge, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(numeric_row(&s, 0, 10, 1), 1)]
        )
        .unwrap()
        .is_empty()
    );
}
#[test]
fn late_output_limit_rejects_both_sources_and_allows_retry() {
    let s = schema(1, true);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = Engine::new(&plan, bound).unwrap();
    let a = row(&s, 1, Some(1));
    let b = row(&s, 2, Some(2));
    let left = vec![(a.clone(), 1)];
    let right = vec![(b.clone(), 1)];
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &right)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let empty = vec![];
    assert_eq!(
        bag(e
            .apply_sources(Epoch(0), &[(RelationId(1), &left), (RelationId(2), &empty)])
            .unwrap()),
        BTreeMap::from([(a, 1)])
    );
    assert_eq!(
        bag(e
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &empty), (RelationId(2), &right)]
            )
            .unwrap()),
        BTreeMap::from([(b, 1)])
    );
}
#[test]
fn combined_source_and_result_peak_rejects_then_retries() {
    let s = schema(1, true);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let mut bound = limits();
    bound.state_rows = 3;
    let mut e = Engine::new(&plan, bound).unwrap();
    let a = row(&s, 1, Some(1));
    let b = row(&s, 2, Some(2));
    let one = vec![(a.clone(), 1)];
    assert_eq!(
        bag(e
            .apply_sources(Epoch(0), &[(RelationId(1), &one), (RelationId(2), &one)])
            .unwrap()),
        BTreeMap::from([(a.clone(), 2)])
    );
    let replace = vec![(a.clone(), -1), (b, 1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &replace), (RelationId(2), &empty)]
        ),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    let remove = vec![(a.clone(), -1)];
    assert_eq!(
        bag(e
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &remove), (RelationId(2), &empty)]
            )
            .unwrap()),
        BTreeMap::from([(a, -1)])
    );
}
#[test]
fn numeric_source_budget_failures_are_atomic_and_retryable() {
    let s = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "n", LogicalType::Numeric, false),
        field(3, "payload", LogicalType::BinaryUtf8V1, false),
    ])
    .unwrap();
    let source = Plan::source(RelationId(1), s.clone());
    let role = Plan::project(
        source,
        vec![Projection {
            id: FieldId(4),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let plan = Plan::union_all(role.clone(), role).unwrap();
    for bytes in [true, false] {
        let mut bound = limits();
        bound.state_rows = 8;
        bound.input_rows = 2;
        bound.output_rows = 4;
        if bytes {
            bound.bytes = 100_000;
        } else {
            bound.bytes = 4_000_000;
            bound.work = 500_000;
        }
        let mut e = Engine::new(&plan, bound).unwrap();
        let numeric = Value::Numeric(ScaledNumeric::new(NumericInteger::from(10), 1).unwrap());
        let mut payload = String::with_capacity(1_000_000);
        payload.push('x');
        let large = Row::new(
            &s,
            vec![Value::BigInt(1), numeric.clone(), Value::Text(payload)],
        )
        .unwrap();
        let expected = if bytes {
            Error::ByteLimit
        } else {
            Error::WorkLimit
        };
        assert_eq!(
            e.apply(Epoch(0), RelationId(1), &vec![(large, 1)]),
            Err(expected)
        );
        assert_eq!(e.epoch(), Epoch(0));
        let small = Row::new(&s, vec![Value::BigInt(1), numeric, Value::Text("x".into())]).unwrap();
        let out = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
        assert_eq!(
            bag(e.apply(Epoch(0), RelationId(1), &vec![(small, 1)]).unwrap()),
            BTreeMap::from([(out, 2)])
        );
    }
}

#[test]
fn projected_distinct_sources_match_raw_and_reference_at_every_cut() {
    let s = schema(1, true);
    let project = |id| {
        Plan::project(
            Plan::source(RelationId(id), s.clone()),
            vec![Projection {
                id: FieldId(3),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            }],
        )
        .unwrap()
    };
    let plan = Plan::union_all(project(1), project(2)).unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let a = row(&s, 1, Some(10));
    let b = row(&s, 1, Some(20));
    let c = row(&s, 1, None);
    let d = row(&s, 2, Some(20));
    let output = |k| Row::new(plan.schema(), vec![Value::BigInt(k)]).unwrap();
    let empty = vec![];
    let mut actual = BTreeMap::<Row, i64>::new();
    let mut apply = |e: &mut Engine<'_>, epoch, r: &Vec<(Row, i64)>, t: &Vec<(Row, i64)>| {
        for (row, weight) in e
            .apply_sources(Epoch(epoch), &[(RelationId(1), r), (RelationId(2), t)])
            .unwrap()
        {
            let value = actual.entry(row.clone()).or_default();
            *value = value.checked_add(*weight).unwrap();
        }
        actual.retain(|_, weight| *weight != 0);
    };
    let check = |sources: Sources, expected: BTreeMap<Row, i64>| {
        assert_eq!(
            evaluate(
                &plan,
                &sources,
                ReferenceLimits {
                    rows: 1000,
                    bytes: 4_000_000,
                    work: 100_000_000
                }
            )
            .unwrap(),
            expected
        );
    };
    apply(&mut e, 0, &empty, &empty);
    check(
        Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
        BTreeMap::new(),
    );
    let first = vec![(a.clone(), 2), (b.clone(), 1)];
    let second = vec![(c.clone(), 1), (d.clone(), 1)];
    apply(&mut e, 1, &first, &second);
    let expected = BTreeMap::from([(output(1), 4), (output(2), 1)]);
    check(
        Sources::from([(RelationId(1), first), (RelationId(2), second)]),
        expected.clone(),
    );
    // Compare the actual accumulated cut independently, not just each delta.
    drop(apply);
    assert_eq!(actual, expected);
    let r = vec![(a.clone(), -1), (b.clone(), -1)];
    let empty = vec![];
    for (row, weight) in e
        .apply_sources(Epoch(2), &[(RelationId(1), &r), (RelationId(2), &empty)])
        .unwrap()
    {
        let n = actual.entry(row.clone()).or_default();
        *n = n.checked_add(*weight).unwrap();
    }
    actual.retain(|_, n| *n != 0);
    let expected = BTreeMap::from([(output(1), 2), (output(2), 1)]);
    assert_eq!(actual, expected);
    check(
        Sources::from([
            (RelationId(1), vec![(a, 1)]),
            (RelationId(2), vec![(c.clone(), 1), (d.clone(), 1)]),
        ]),
        expected,
    );
    let invalid = vec![(d.clone(), -2)];
    assert_eq!(
        e.apply_sources(
            Epoch(3),
            &[(RelationId(1), &empty), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(3));
    let valid = vec![(d, -1)];
    for (row, weight) in e
        .apply_sources(
            Epoch(3),
            &[(RelationId(1), &empty), (RelationId(2), &valid)],
        )
        .unwrap()
    {
        let n = actual.entry(row.clone()).or_default();
        *n = n.checked_add(*weight).unwrap();
    }
    actual.retain(|_, n| *n != 0);
    let expected = BTreeMap::from([(output(1), 2)]);
    assert_eq!(actual, expected);
    check(
        Sources::from([
            (RelationId(1), vec![(row(&s, 1, Some(10)), 1)]),
            (RelationId(2), vec![(c, 1)]),
        ]),
        expected,
    );
}

#[test]
fn complete_cancelling_epoch_keeps_physical_sources_empty() {
    let s = schema(1, true);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let x = row(&s, 1, Some(7));
    let cancel = vec![(x.clone(), i64::MAX), (x.clone(), -i64::MAX)];
    let empty = vec![];
    assert!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &cancel), (RelationId(2), &cancel)]
        )
        .unwrap()
        .is_empty()
    );
    let invalid = vec![(x, -1)];
    assert_eq!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &invalid), (RelationId(2), &empty)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply_sources(
            Epoch(1),
            &[(RelationId(1), &empty), (RelationId(2), &empty)]
        )
        .unwrap()
        .is_empty()
    );
}
#[test]
fn repeated_source_uses_one_batch_and_one_physical_state() {
    let s = schema(1, true);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(1), s.clone()),
    )
    .unwrap();
    let mut bound = limits();
    bound.input_rows = 1;
    bound.state_rows = 2;
    let mut e = Engine::new(&plan, bound).unwrap();
    let a = row(&s, 1, Some(4));
    assert_eq!(
        bag(e
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap()),
        BTreeMap::from([(a, 2)])
    );
}
#[test]
fn distinct_batches_require_unique_ids_and_validate_zero_weight() {
    let s = schema(1, true);
    let plan = Plan::union_all(
        Plan::source(RelationId(1), s.clone()),
        Plan::source(RelationId(2), s.clone()),
    )
    .unwrap();
    let mut e = Engine::new(&plan, limits()).unwrap();
    let good = vec![(row(&s, 1, Some(2)), 1)];
    let empty = vec![];
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &good)]),
        Err(Error::WrongSource)
    );
    assert_eq!(
        e.apply_sources(Epoch(0), &[(RelationId(1), &good), (RelationId(1), &empty)]),
        Err(Error::WrongSource)
    );
    let bad_schema = Schema::new(vec![
        field(1, "k", LogicalType::Boolean, false),
        field(2, "v", LogicalType::BigInt, true),
    ])
    .unwrap();
    let bad = Row::new(&bad_schema, vec![Value::Boolean(true), Value::Null]).unwrap();
    let invalid = vec![(bad, 0)];
    assert!(matches!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &good), (RelationId(2), &invalid)]
        ),
        Err(Error::InvalidRow(_))
    ));
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        bag(e
            .apply_sources(Epoch(0), &[(RelationId(1), &good), (RelationId(2), &empty)])
            .unwrap()),
        BTreeMap::from([(row(&s, 1, Some(2)), 1)])
    );
}

#[test]
fn repeated_source_cast_roles_reject_overflow_and_retry_atomically() {
    use rock_core::decimal::{Decimal, DecimalType};
    let src_ty = DecimalType::new(8, 2).unwrap();
    let dst_ty = DecimalType::new(4, 1).unwrap();
    let s = Schema::new(vec![field(1, "v", LogicalType::Decimal(src_ty), true)]).unwrap();
    let role = Plan::project(
        Plan::source(RelationId(1), s.clone()),
        vec![Projection {
            id: FieldId(2),
            name: "x".into(),
            expr: Expr::CastDecimal {
                field: FieldId(1),
                target: dst_ty,
            },
        }],
    )
    .unwrap();
    let plan = Plan::union_all(role.clone(), role).unwrap();
    let row = |n: Option<i128>| {
        Row::new(
            &s,
            vec![n.map_or(Value::Null, |v| {
                Value::Decimal(Decimal::new(src_ty, v).unwrap())
            })],
        )
        .unwrap()
    };
    let expected = Row::new(
        plan.schema(),
        vec![Value::Decimal(Decimal::new(dst_ty, 13).unwrap())],
    )
    .unwrap();
    let null = Row::new(plan.schema(), vec![Value::Null]).unwrap();
    let good = row(Some(125));
    let bad = row(Some(99995));
    let null_input = row(None);
    let mut engine = Engine::new(&plan, limits()).unwrap();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        bag(engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(good.clone(), 1), (null_input.clone(), 1)]
            )
            .unwrap()),
        BTreeMap::from([(expected.clone(), 2), (null.clone(), 2)])
    );
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(good.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        bag(engine
            .apply(Epoch(1), RelationId(1), &vec![(good, -1), (null_input, -1)])
            .unwrap()),
        BTreeMap::from([(expected, -2), (null, -2)])
    );
}
