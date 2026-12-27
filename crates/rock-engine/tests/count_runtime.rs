use rock_algebra::{Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, Error, Limits};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "group".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(group: Option<&str>, value: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            group.map_or(Value::Null, |s| Value::Text(s.into())),
            value.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn plan(grouped: bool, counted: bool) -> Plan {
    Plan::count(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        counted.then_some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 64,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn result(plan: &Plan, group: Option<Option<&str>>, count: i64) -> Row {
    let mut values = Vec::new();
    if let Some(group) = group {
        values.push(group.map_or(Value::Null, |s| Value::Text(s.into())));
    }
    values.push(Value::BigInt(count));
    Row::new(plan.schema(), values).unwrap()
}
fn accumulate(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
fn check(
    plan: &Plan,
    source: Vec<(Row, i64)>,
    bag: &BTreeMap<Row, i64>,
    expected: BTreeMap<Row, i64>,
) {
    assert_eq!(bag, &expected);
    assert_eq!(
        evaluate(
            plan,
            &Sources::from([(RelationId(1), source)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 10_000,
                bytes: 1_000_000
            }
        )
        .unwrap(),
        expected
    );
}

#[test]
fn zero_column_projection_counts_groups_and_initial_ungrouped_row() {
    let grouped = Plan::project(plan(true, true), vec![]).unwrap();
    let empty = Row::new(grouped.schema(), vec![]).unwrap();
    let mut e = CountEngine::new(&grouped, limits()).unwrap();
    let a = row(Some("a"), None);
    let b = row(None, Some(1));
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)]
        )
        .unwrap(),
        &[(empty.clone(), 2)]
    );
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(a, -2), (b, -1)])
            .unwrap(),
        &[(empty.clone(), -2)]
    );
    assert!(e.current_results().unwrap().is_empty());
    let ungrouped = Plan::project(plan(false, false), vec![]).unwrap();
    let mut u = CountEngine::new(&ungrouped, limits()).unwrap();
    assert_eq!(u.current_results().unwrap(), [(empty, 1)]);
    assert_eq!(
        u.output(),
        &[(Row::new(ungrouped.schema(), vec![]).unwrap(), 1)]
    );
    assert!(
        u.apply(Epoch(0), RelationId(1), &vec![(row(None, None), 1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn collapsed_projection_peak_limit_rejects_and_retries_atomically() {
    let p = Plan::project(plan(true, true), vec![]).unwrap();
    let mut bound = limits();
    bound.state_rows = 4;
    let mut e = CountEngine::new(&p, bound).unwrap();
    let a = row(Some("a"), None);
    let b = row(Some("b"), None);
    let empty = Row::new(p.schema(), vec![]).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a, 1)]).unwrap(),
        &[(empty.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(empty, 1)]);
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn collapsed_projection_fixed_delta_ignores_unrelated_groups() {
    for background in [1, 10, 100] {
        let p = Plan::project(plan(true, true), vec![]).unwrap();
        let mut bound = limits();
        bound.state_rows = 512;
        bound.work = 5_000_000;
        let mut e = CountEngine::new(&p, bound).unwrap();
        for i in 0..background {
            let key = format!("background-{i}");
            e.apply(
                Epoch(i),
                RelationId(1),
                &vec![(row(Some(&key), Some(1)), 1)],
            )
            .unwrap();
        }
        let empty = Row::new(p.schema(), vec![]).unwrap();
        assert_eq!(
            e.apply(
                Epoch(background),
                RelationId(1),
                &vec![(row(Some("target"), Some(1)), 1)]
            )
            .unwrap(),
            &[(empty, 1)]
        );
    }
}

#[test]
fn ungrouped_initial_zero_and_epoch_transitions() {
    let p = plan(false, false);
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    let mut observed = BTreeMap::new();
    accumulate(&mut observed, engine.output());
    check(
        &p,
        vec![],
        &observed,
        BTreeMap::from([(result(&p, None, 0), 1)]),
    );
    let zero = [(result(&p, None, 0), 1)];
    assert_eq!(engine.current_results().unwrap(), zero);
    let a = row(Some("A"), None);
    let b = row(Some("B"), Some(4));
    accumulate(
        &mut observed,
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 2), (b.clone(), 1)],
            )
            .unwrap(),
    );
    check(
        &p,
        vec![(a.clone(), 2), (b.clone(), 1)],
        &observed,
        BTreeMap::from([(result(&p, None, 3), 1)]),
    );
    assert_eq!(
        engine.current_results().unwrap(),
        [(result(&p, None, 3), 1)]
    );
    accumulate(
        &mut observed,
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -2), (b, -1)])
            .unwrap(),
    );
    check(
        &p,
        vec![],
        &observed,
        BTreeMap::from([(result(&p, None, 0), 1)]),
    );
    assert_eq!(engine.current_results().unwrap(), zero);
    assert!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.current_results().unwrap(), zero);
}

#[test]
fn grouped_count_expr_keeps_null_groups_until_last_row_leaves() {
    let p = plan(true, true);
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    assert!(engine.output().is_empty());
    assert!(engine.current_results().unwrap().is_empty());
    let a = row(Some("A"), None);
    let b = row(Some("A"), Some(7));
    let null_group = row(None, None);
    let mut observed = BTreeMap::new();
    accumulate(
        &mut observed,
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), 2), (b.clone(), 3), (null_group.clone(), 1)],
            )
            .unwrap(),
    );
    check(
        &p,
        vec![(a.clone(), 2), (b.clone(), 3), (null_group.clone(), 1)],
        &observed,
        BTreeMap::from([
            (result(&p, Some(Some("A")), 3), 1),
            (result(&p, Some(None), 0), 1),
        ]),
    );
    accumulate(
        &mut observed,
        engine
            .apply(Epoch(1), RelationId(1), &vec![(b, -3)])
            .unwrap(),
    );
    check(
        &p,
        vec![(a.clone(), 2), (null_group.clone(), 1)],
        &observed,
        BTreeMap::from([
            (result(&p, Some(Some("A")), 0), 1),
            (result(&p, Some(None), 0), 1),
        ]),
    );
    accumulate(
        &mut observed,
        engine
            .apply(Epoch(2), RelationId(1), &vec![(a, -2), (null_group, -1)])
            .unwrap(),
    );
    check(&p, vec![], &observed, BTreeMap::new());
    assert!(engine.current_results().unwrap().is_empty());
}

#[test]
fn null_presence_is_wide_but_count_output_is_checked() {
    let a = row(Some("A"), None);
    let b = row(Some("B"), None);
    let p = plan(false, true);
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    assert!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), i64::MAX), (b.clone(), 1)]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(1));
    let star = plan(false, false);
    let mut engine = CountEngine::new(&star, limits()).unwrap();
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), i64::MAX), (b, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), &[(result(&star, None, 0), 1)]);
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(a, i64::MAX)])
            .unwrap(),
        &[
            (result(&star, None, 0), -1),
            (result(&star, None, i64::MAX), 1)
        ]
    );
}

#[test]
fn rejected_output_and_bad_preimages_are_atomic_and_retryable() {
    let p = plan(true, false);
    let mut bounds = limits();
    bounds.output_rows = 1;
    let mut engine = CountEngine::new(&p, bounds).unwrap();
    let a = row(Some("A"), Some(1));
    let b = row(Some("B"), Some(2));
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap(),
        &[(result(&p, Some(Some("A")), 1), 1)]
    );
    let prior = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -2), (b, 1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.output(), prior);
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -1)])
            .unwrap(),
        &[(result(&p, Some(Some("A")), 1), -1)]
    );
}

#[test]
fn count_expression_and_initial_output_limits() {
    let expression = Expr::Add(
        Box::new(Expr::Column(FieldId(2))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = Plan::count(
        Plan::source(RelationId(1), schema()),
        vec![],
        Some(expression),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    let changes = engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(Some("A"), Some(1)), 1), (row(Some("A"), None), 1)],
        )
        .unwrap();
    assert_eq!(
        changes.iter().cloned().collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(result(&p, None, 0), -1), (result(&p, None, 1), 1)])
    );
    let p = plan(false, false);
    let mut bounds = limits();
    bounds.output_rows = 0;
    assert!(matches!(
        CountEngine::new(&p, bounds),
        Err(Error::OutputLimit)
    ));
}

#[test]
fn fixed_delta_succeeds_with_more_unrelated_groups_under_same_work_limit() {
    for background in [1, 10, 100] {
        let p = plan(true, true);
        let mut bounds = limits();
        bounds.input_rows = 4;
        bounds.state_rows = 512;
        bounds.work = 5_000_000;
        let mut engine = CountEngine::new(&p, bounds).unwrap();
        let mut epoch = 0;
        for index in 0..background {
            let key = format!("background-{index}");
            engine
                .apply(
                    Epoch(epoch),
                    RelationId(1),
                    &vec![(row(Some(&key), Some(1)), 1)],
                )
                .unwrap();
            epoch += 1;
        }
        let target = row(Some("target"), Some(2));
        assert_eq!(
            engine
                .apply(Epoch(epoch), RelationId(1), &vec![(target, 1)])
                .unwrap(),
            &[(result(&p, Some(Some("target")), 1), 1)]
        );
    }
}

#[test]
fn same_group_replacement_with_zero_net_count_has_no_output() {
    let p = plan(true, true);
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    let a = row(Some("A"), Some(1));
    let b = row(Some("A"), Some(2));
    engine
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    assert!(
        engine
            .apply(Epoch(1), RelationId(1), &vec![(a, -1), (b.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine
            .apply(Epoch(2), RelationId(1), &vec![(b, -1)])
            .unwrap(),
        &[(result(&p, Some(Some("A")), 1), -1)]
    );
}

#[test]
fn state_and_work_exhaustion_preserve_initial_output_and_cut() {
    let p = plan(false, false);
    let input = row(Some("A"), Some(1));
    let mut bounds = limits();
    bounds.state_rows = 1;
    let mut engine = CountEngine::new(&p, bounds).unwrap();
    let initial = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(input.clone(), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), initial);
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );

    let mut bounds = limits();
    bounds.work = 5_000;
    let mut engine = CountEngine::new(&p, bounds).unwrap();
    let initial = engine.output().to_vec();
    assert_eq!(
        engine.apply(Epoch(0), RelationId(1), &vec![(input, 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), initial);
    assert!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn oversized_input_bytes_reject_without_advancing() {
    let p = plan(true, false);
    let mut bounds = limits();
    bounds.bytes = 50_000;
    let mut engine = CountEngine::new(&p, bounds).unwrap();
    let huge = "x".repeat(100_000);
    assert_eq!(
        engine.apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(Some(&huge), Some(1)), 1)]
        ),
        Err(Error::ByteLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());
    assert_eq!(
        engine
            .apply(Epoch(0), RelationId(1), &vec![(row(Some("A"), Some(1)), 1)])
            .unwrap(),
        &[(result(&p, Some(Some("A")), 1), 1)]
    );
}

#[test]
fn deterministic_valid_histories_match_raw_bags_and_reference_at_every_cut() {
    let p = plan(true, true);
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    let raw = [
        (Some("A"), None),
        (Some("A"), Some(1)),
        (Some("B"), None),
        (Some("B"), Some(2)),
        (None, None),
        (None, Some(3)),
    ];
    let mut counts = [0i64; 6];
    let mut seed = 0x1450_0010u64;
    let mut observed = BTreeMap::new();
    for epoch in 0..96 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let index = (seed as usize) % raw.len();
        let next = ((seed >> 32) % 4) as i64;
        let change = next - counts[index];
        counts[index] = next;
        let batch = if change == 0 {
            vec![]
        } else {
            vec![(row(raw[index].0, raw[index].1), change)]
        };
        accumulate(
            &mut observed,
            engine.apply(Epoch(epoch), RelationId(1), &batch).unwrap(),
        );
        let mut grouped = BTreeMap::<Option<&str>, (i64, i64)>::new();
        let mut sources = Vec::new();
        for (i, (group, value)) in raw.iter().enumerate() {
            if counts[i] != 0 {
                let entry = grouped.entry(*group).or_default();
                entry.0 += counts[i];
                if value.is_some() {
                    entry.1 += counts[i];
                }
                sources.push((row(*group, *value), counts[i]));
            }
        }
        let expected = grouped
            .into_iter()
            .map(|(group, (_, count))| (result(&p, Some(group), count), 1))
            .collect();
        check(&p, sources, &observed, expected);
    }
}

#[test]
fn high_presence_replacement_is_order_independent() {
    let p = plan(false, true);
    let mut engine = CountEngine::new(&p, limits()).unwrap();
    let a = row(Some("A"), None);
    let b = row(Some("B"), None);
    let c = row(Some("C"), None);
    assert!(
        engine
            .apply(
                Epoch(0),
                RelationId(1),
                &vec![(a.clone(), i64::MAX), (b.clone(), i64::MAX)]
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(
                Epoch(1),
                RelationId(1),
                &vec![(c.clone(), i64::MAX), (a, -i64::MAX)]
            )
            .unwrap()
            .is_empty()
    );
    assert!(
        engine
            .apply(
                Epoch(2),
                RelationId(1),
                &vec![(b, -i64::MAX), (c, -i64::MAX)]
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(engine.epoch(), Epoch(3));
}

#[test]
fn filtered_count_matches_raw_and_reference_at_each_cut() {
    let predicate = Expr::Greater(
        Box::new(Expr::Column(FieldId(2))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let filtered = Plan::filter(Plan::source(RelationId(1), schema()), predicate).unwrap();
    let p = Plan::count(
        filtered,
        vec![FieldId(1)],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    let yes = row(Some("A"), Some(2));
    let no = row(Some("A"), Some(0));
    let null = row(None, None);
    accumulate(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(yes.clone(), 2), (no.clone(), 1), (null.clone(), 1)],
        )
        .unwrap(),
    );
    check(
        &p,
        vec![(yes.clone(), 2), (no.clone(), 1), (null.clone(), 1)],
        &bag,
        BTreeMap::from([(result(&p, Some(Some("A")), 2), 1)]),
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(no.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    accumulate(
        &mut bag,
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(yes.clone(), -1), (no, -1), (null, -1)],
        )
        .unwrap(),
    );
    check(
        &p,
        vec![(yes, 1)],
        &bag,
        BTreeMap::from([(result(&p, Some(Some("A")), 1), 1)]),
    );
}

#[test]
fn filter_expression_overflow_rejects_without_committing_source() {
    let predicate = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            }),
        )),
        Box::new(Expr::Literal {
            value: Value::BigInt(0),
            data_type: LogicalType::BigInt,
        }),
    );
    let filtered = Plan::filter(Plan::source(RelationId(1), schema()), predicate).unwrap();
    let p = Plan::count(filtered, vec![], None, FieldId(3), "count".into()).unwrap();
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let before = e.output().to_vec();
    let bad = row(Some("A"), Some(i64::MAX));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(bad.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(bad, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(Some("A"), None), 1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn excluded_rows_consume_state_and_remain_key_local() {
    let predicate = Expr::Greater(
        Box::new(Expr::Column(FieldId(2))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = Plan::count(
        Plan::filter(Plan::source(RelationId(1), schema()), predicate).unwrap(),
        vec![],
        None,
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let mut limited = limits();
    limited.state_rows = 1;
    let mut e = CountEngine::new(&p, limited).unwrap();
    let no = row(Some("a"), Some(0));
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![(no.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(row(Some("b"), None), 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert!(
        e.apply(Epoch(1), RelationId(1), &vec![(no, -1)])
            .unwrap()
            .is_empty()
    );
    for background in [1, 10, 100] {
        let mut bound = limits();
        bound.state_rows = 512;
        bound.work = 5_000_000;
        let mut engine = CountEngine::new(&p, bound).unwrap();
        for i in 0..background {
            let key = format!("background-{i}");
            engine
                .apply(
                    Epoch(i),
                    RelationId(1),
                    &vec![(row(Some(&key), Some(0)), 1)],
                )
                .unwrap();
        }
        assert!(
            engine
                .apply(
                    Epoch(background),
                    RelationId(1),
                    &vec![(row(Some("target"), None), 1)]
                )
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn nested_filters_remain_unsupported() {
    let predicate = || Expr::Literal {
        value: Value::Boolean(true),
        data_type: LogicalType::Boolean,
    };
    let source = || Plan::source(RelationId(1), schema());
    let nested = Plan::filter(Plan::filter(source(), predicate()).unwrap(), predicate()).unwrap();
    let count = Plan::count(nested, vec![], None, FieldId(3), "n".into()).unwrap();
    assert!(matches!(
        CountEngine::new(&count, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let filtered = Plan::filter(Plan::filter(source(), predicate()).unwrap(), predicate()).unwrap();
    assert_eq!(
        Plan::sum_bigint(filtered, vec![], FieldId(2), FieldId(3), "s".into()),
        Err(rock_algebra::PlanError::WrongExpressionType)
    );
}

#[test]
fn filtered_count_preserves_narrow_group_and_numeric_payload() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    for (ty, group) in [
        (LogicalType::SmallInt, Value::SmallInt(i16::MIN)),
        (LogicalType::Integer, Value::Integer(i32::MIN)),
    ] {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "g".into(),
                data_type: ty,
                nullable: false,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(3),
                name: "n".into(),
                data_type: LogicalType::Numeric,
                nullable: true,
            },
        ])
        .unwrap();
        let predicate = Expr::Greater(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        );
        let filter = Plan::filter(Plan::source(RelationId(1), schema.clone()), predicate).unwrap();
        let p = Plan::count(
            filter,
            vec![FieldId(1)],
            Some(Expr::Column(FieldId(3))),
            FieldId(4),
            "n".into(),
        )
        .unwrap();
        let numeric = Value::Numeric(ScaledNumeric::new(NumericInteger::from(10), 1).unwrap());
        let yes = Row::new(
            &schema,
            vec![group.clone(), Value::BigInt(1), numeric.clone()],
        )
        .unwrap();
        let no = Row::new(&schema, vec![group.clone(), Value::BigInt(-1), numeric]).unwrap();
        let out = Row::new(p.schema(), vec![group, Value::BigInt(2)]).unwrap();
        let mut bound = limits();
        bound.work = usize::MAX / 4;
        let mut e = CountEngine::new(&p, bound).unwrap();
        assert_eq!(
            e.apply(
                Epoch(0),
                RelationId(1),
                &vec![(yes.clone(), 2), (no.clone(), 1)]
            )
            .unwrap(),
            &[(out.clone(), 1)]
        );
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(no.clone(), -2)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), &[(out.clone(), 1)]);
        let one = Row::new(p.schema(), vec![yes.values()[0].clone(), Value::BigInt(1)]).unwrap();
        assert_eq!(
            e.apply(Epoch(1), RelationId(1), &vec![(yes, -1), (no, -1)])
                .unwrap(),
            &[(out, -1), (one, 1)]
        );
    }
}
