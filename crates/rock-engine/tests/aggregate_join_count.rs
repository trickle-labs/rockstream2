use std::cell::Cell;
use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};

fn schema(fields: &[(u64, &str)]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|(id, name)| Field {
                id: FieldId(*id),
                name: (*name).into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            })
            .collect(),
    )
    .unwrap()
}

fn row(schema: &Schema, values: &[i64]) -> Row {
    Row::new(schema, values.iter().copied().map(Value::BigInt).collect()).unwrap()
}

fn apply(state: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *state.entry(row.clone()).or_default() += weight;
    }
    state.retain(|_, weight| *weight != 0);
}

fn bag(changes: &[(Row, i64)]) -> BTreeMap<Row, i64> {
    changes.iter().cloned().collect()
}

fn one() -> Expr {
    Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    }
}

fn check_reference(
    plan: &Plan,
    observed: &BTreeMap<Row, i64>,
    left: &BTreeMap<Row, i64>,
    right: &BTreeMap<Row, i64>,
) {
    let expected = evaluate(
        plan,
        &Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]),
        ReferenceLimits {
            work: 1_000_000,
            rows: 10_000,
            bytes: 1_000_000,
        },
    )
    .unwrap();
    assert_eq!(observed, &expected);
}

fn check_single_source_reference(
    plan: &Plan,
    observed: &BTreeMap<Row, i64>,
    source: &BTreeMap<Row, i64>,
) {
    let expected = evaluate(
        plan,
        &Sources::from([(
            RelationId(1),
            source.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]),
        ReferenceLimits {
            work: 1_000_000,
            rows: 10_000,
            bytes: 1_000_000,
        },
    )
    .unwrap();
    assert_eq!(observed, &expected);
}

fn grouped_count_self_join(schema: &Schema, count_left: bool) -> Plan {
    let source = Plan::source(RelationId(1), schema.clone());
    let count = Plan::count(
        source.clone(),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "count".into(),
    )
    .unwrap();
    let alias = Plan::project(
        source,
        vec![
            Projection {
                id: FieldId(20),
                name: "alias_group".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(21),
                name: "alias_value".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    if count_left {
        Plan::inner_join(count, alias, vec![(FieldId(1), FieldId(20))]).unwrap()
    } else {
        Plan::inner_join(alias, count, vec![(FieldId(20), FieldId(1))]).unwrap()
    }
}

fn grouped_count_join_on_alias_key(schema: &Schema) -> Plan {
    let source = Plan::source(RelationId(1), schema.clone());
    let count = Plan::count(
        source.clone(),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "count".into(),
    )
    .unwrap();
    let alias = Plan::project(
        source,
        vec![
            Projection {
                id: FieldId(20),
                name: "alias_group".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(21),
                name: "alias_key".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(22),
                name: "alias_value".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    Plan::inner_join(count, alias, vec![(FieldId(1), FieldId(21))]).unwrap()
}

type ChildSource = BTreeMap<(i8, i8, i8), i64>;
type ChildSnapshot = Vec<(i8, i8, i8, u8)>;
type ChildHistory = Vec<ChildSnapshot>;

fn count_child_snapshot(rows: &ChildSnapshot) -> ChildSource {
    let mut source = ChildSource::new();
    for &(group, lookup, value, weight) in rows {
        *source.entry((group, lookup, value)).or_default() += i64::from(weight);
    }
    source
}

fn count_child_reference_source(schema: &Schema, source: &ChildSource) -> BTreeMap<Row, i64> {
    source
        .iter()
        .map(|(&(group, lookup, value), &weight)| {
            (
                row(
                    schema,
                    &[i64::from(group), i64::from(lookup), i64::from(value)],
                ),
                weight,
            )
        })
        .collect()
}

fn count_child_delta(schema: &Schema, old: &ChildSource, new: &ChildSource) -> Vec<(Row, i64)> {
    let mut delta = new.clone();
    for (&key, &weight) in old {
        *delta.entry(key).or_default() -= weight;
    }
    delta
        .into_iter()
        .filter(|(_, weight)| *weight != 0)
        .map(|((group, lookup, value), weight)| {
            (
                row(
                    schema,
                    &[i64::from(group), i64::from(lookup), i64::from(value)],
                ),
                weight,
            )
        })
        .collect()
}

fn raw_count_child_join(plan: &Plan, source: &ChildSource) -> BTreeMap<Row, i64> {
    let mut counts = BTreeMap::<i8, i64>::new();
    for (&(group, _, _), &weight) in source {
        *counts.entry(group).or_default() += weight;
    }
    let mut output = BTreeMap::new();
    for (&(_, lookup, value), &weight) in source {
        if let Some(&count) = counts.get(&lookup) {
            *output
                .entry(row(
                    plan.schema(),
                    &[i64::from(lookup), count, i64::from(value)],
                ))
                .or_default() += weight;
        }
    }
    output.retain(|_, weight| *weight != 0);
    output
}

fn count_alias_cross_term(old: &ChildSource, new: &ChildSource) -> bool {
    for group in 0i8..4 {
        let old_count: i64 = old
            .iter()
            .filter(|((source_group, _, _), _)| *source_group == group)
            .map(|(_, weight)| *weight)
            .sum();
        let new_count: i64 = new
            .iter()
            .filter(|((source_group, _, _), _)| *source_group == group)
            .map(|(_, weight)| *weight)
            .sum();
        let mut alias_delta = BTreeMap::<(i8, i8), i64>::new();
        for (&(_, lookup, value), &weight) in new {
            if lookup == group {
                *alias_delta.entry((lookup, value)).or_default() += weight;
            }
        }
        for (&(_, lookup, value), &weight) in old {
            if lookup == group {
                *alias_delta.entry((lookup, value)).or_default() -= weight;
            }
        }
        if old_count != new_count && alias_delta.values().any(|weight| *weight != 0) {
            return true;
        }
    }
    false
}

fn count_child_history_strategy() -> impl Strategy<Value = ChildHistory> {
    let item = (0i8..4, 0i8..4, 0i8..4, 1u8..4);
    proptest::collection::vec(proptest::collection::vec(item, 0..6), 0..5).prop_map(|tail| {
        let repeated = (1, 1, 5, 1);
        let base = vec![repeated, repeated, (2, 1, 6, 1)];
        let inserted = vec![repeated, repeated, repeated, (2, 1, 6, 1), (3, 1, 8, 1)];
        let retracted = vec![repeated, repeated, (2, 1, 6, 1), (3, 1, 8, 1)];
        [base, inserted, retracted, Vec::new()]
            .into_iter()
            .chain(tail)
            .collect()
    })
}

fn count_child_history_config() -> Config {
    Config {
        cases: 96,
        rng_seed: RngSeed::Fixed(0x1450_0036),
        rng_algorithm: RngAlgorithm::ChaCha,
        failure_persistence: None,
        max_shrink_iters: 512,
        ..Config::default()
    }
}

#[test]
fn generated_grouped_count_child_alias_join_histories_match_raw_and_reference() {
    let coverage = Cell::new((false, false, false, false, false));
    TestRunner::new(count_child_history_config())
        .run(&count_child_history_strategy(), |history| {
            let source_schema = schema(&[(1, "group"), (2, "lookup"), (3, "value")]);
            let plan = grouped_count_output(grouped_count_join_on_alias_key(&source_schema));
            let mut engine = JoinEngine::new(
                &plan,
                Limits {
                    input_rows: 32,
                    state_rows: 128,
                    output_rows: 256,
                    bytes: 8_000_000,
                    work: 2_000_000_000,
                },
            )
            .unwrap();
            let mut source = ChildSource::new();
            let mut observed = bag(engine.output());
            prop_assert!(engine.output().is_empty());
            prop_assert_eq!(&observed, &raw_count_child_join(&plan, &source));
            check_single_source_reference(&plan, &observed, &BTreeMap::new());

            let (mut duplicate, mut cross_term, mut retraction, mut rejected, mut drained) =
                coverage.get();
            for (cut, snapshot) in history.iter().enumerate() {
                let next = count_child_snapshot(snapshot);
                let delta = count_child_delta(&source_schema, &source, &next);
                duplicate |= next.values().any(|weight| *weight > 1);
                cross_term |= count_alias_cross_term(&source, &next);
                retraction |= delta.iter().any(|(_, weight)| *weight < 0);

                let epoch = Epoch(cut as u64);
                if cut == 1 {
                    let mut invalid = delta.clone();
                    invalid.push((row(&source_schema, &[99, 99, 99]), -1));
                    let previous_output = engine.output().to_vec();
                    prop_assert_eq!(
                        engine.apply_sources(epoch, &[(RelationId(1), &invalid)]),
                        Err(Error::InvalidMultiplicity)
                    );
                    prop_assert_eq!(engine.epoch(), epoch);
                    prop_assert_eq!(engine.output(), previous_output.as_slice());
                    prop_assert_eq!(&observed, &raw_count_child_join(&plan, &source));
                    check_single_source_reference(
                        &plan,
                        &observed,
                        &count_child_reference_source(&source_schema, &source),
                    );
                    rejected = true;
                }

                let emitted = engine
                    .apply_sources(epoch, &[(RelationId(1), &delta)])
                    .unwrap()
                    .to_vec();
                apply(&mut observed, &emitted);
                source = next;
                let raw = raw_count_child_join(&plan, &source);
                prop_assert_eq!(&observed, &raw);
                check_single_source_reference(
                    &plan,
                    &observed,
                    &count_child_reference_source(&source_schema, &source),
                );
                drained |= snapshot.is_empty() && observed.is_empty();
            }
            coverage.set((duplicate, cross_term, retraction, rejected, drained));
            Ok(())
        })
        .unwrap();
    assert_eq!(coverage.get(), (true, true, true, true, true));
}

fn grouped_count_output(plan: Plan) -> Plan {
    Plan::project(
        plan,
        vec![
            Projection {
                id: FieldId(30),
                name: "group".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(31),
                name: "count".into(),
                expr: Expr::Column(FieldId(10)),
            },
            Projection {
                id: FieldId(32),
                name: "value".into(),
                expr: Expr::Column(FieldId(22)),
            },
        ],
    )
    .unwrap()
}

#[test]
fn grouped_count_same_source_different_keys_preserves_fanout_and_cross_terms() {
    let source_schema = schema(&[(1, "group"), (2, "lookup"), (3, "value")]);
    let plan = grouped_count_output(grouped_count_join_on_alias_key(&source_schema));
    let limits = Limits {
        input_rows: 8,
        state_rows: 256,
        output_rows: 32,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut engine = JoinEngine::new(&plan, limits).unwrap();
    let mut observed = bag(engine.output());
    let mut source = BTreeMap::new();
    check_single_source_reference(&plan, &observed, &source);
    assert!(observed.is_empty());

    let r1 = row(&source_schema, &[10, 10, 1]);
    let r2 = row(&source_schema, &[10, 20, 2]);
    let r3 = row(&source_schema, &[20, 10, 3]);
    let first = vec![(r1.clone(), 1), (r2.clone(), 1), (r3.clone(), 1)];
    let delta = engine
        .apply_sources(Epoch(0), &[(RelationId(1), &first)])
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &first);
    let cut1 = BTreeMap::from([
        (row(plan.schema(), &[10, 2, 1]), 1),
        (row(plan.schema(), &[10, 2, 3]), 1),
        (row(plan.schema(), &[20, 1, 2]), 1),
    ]);
    assert_eq!(observed, cut1);
    check_single_source_reference(&plan, &observed, &source);

    let r4 = row(&source_schema, &[10, 10, 4]);
    let second = vec![(r4.clone(), 1)];
    let delta = engine
        .apply_sources(Epoch(1), &[(RelationId(1), &second)])
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &second);
    let cut2 = BTreeMap::from([
        (row(plan.schema(), &[10, 3, 1]), 1),
        (row(plan.schema(), &[10, 3, 3]), 1),
        (row(plan.schema(), &[10, 3, 4]), 1),
        (row(plan.schema(), &[20, 1, 2]), 1),
    ]);
    assert_eq!(observed, cut2);
    let mut expected_delta = BTreeMap::new();
    apply(
        &mut expected_delta,
        &[
            (row(plan.schema(), &[10, 2, 1]), -1),
            (row(plan.schema(), &[10, 2, 3]), -1),
            (row(plan.schema(), &[10, 3, 1]), 1),
            (row(plan.schema(), &[10, 3, 3]), 1),
            (row(plan.schema(), &[10, 3, 4]), 1),
        ],
    );
    let mut actual_delta = BTreeMap::new();
    apply(&mut actual_delta, &delta);
    assert_eq!(actual_delta, expected_delta);
    check_single_source_reference(&plan, &observed, &source);

    let r5 = row(&source_schema, &[20, 20, 5]);
    let third = vec![(r1.clone(), -1), (r5.clone(), 1)];
    let delta = engine
        .apply_sources(Epoch(2), &[(RelationId(1), &third)])
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &third);
    let cut3 = BTreeMap::from([
        (row(plan.schema(), &[10, 2, 3]), 1),
        (row(plan.schema(), &[10, 2, 4]), 1),
        (row(plan.schema(), &[20, 2, 2]), 1),
        (row(plan.schema(), &[20, 2, 5]), 1),
    ]);
    assert_eq!(observed, cut3);
    check_single_source_reference(&plan, &observed, &source);

    let empty = Vec::new();
    let delta = engine
        .apply_sources(Epoch(3), &[(RelationId(1), &empty)])
        .unwrap()
        .to_vec();
    assert!(delta.is_empty());
    apply(&mut observed, &delta);
    check_single_source_reference(&plan, &observed, &source);
}

#[test]
fn grouped_count_same_source_late_projection_overflow_retries_atomically() {
    let source_schema = schema(&[(1, "group"), (2, "lookup"), (3, "enabled")]);
    let joined = grouped_count_join_on_alias_key(&source_schema);
    let filtered = Plan::filter(
        joined,
        Expr::Equal(Box::new(Expr::Column(FieldId(22))), Box::new(one())),
    )
    .unwrap();
    let plan = Plan::project(
        filtered,
        vec![Projection {
            id: FieldId(30),
            name: "count_plus_one".into(),
            expr: Expr::Add(Box::new(Expr::Column(FieldId(10))), Box::new(one())),
        }],
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 4,
            state_rows: 64,
            output_rows: 4,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let enabled = row(&source_schema, &[7, 7, 1]);
    let disabled = row(&source_schema, &[7, 8, 0]);
    let mut source = BTreeMap::new();
    let mut observed = bag(engine.output());
    assert!(observed.is_empty());
    check_single_source_reference(&plan, &observed, &source);

    let initial = vec![(enabled.clone(), 1), (disabled.clone(), i64::MAX - 2)];
    let delta = engine
        .apply_sources(Epoch(0), &[(RelationId(1), &initial)])
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &initial);
    let initial_row = row(plan.schema(), &[i64::MAX]);
    assert_eq!(observed, BTreeMap::from([(initial_row.clone(), 1)]));
    check_single_source_reference(&plan, &observed, &source);

    let failing = vec![(disabled.clone(), 1)];
    assert_eq!(
        engine.apply_sources(Epoch(1), &[(RelationId(1), &failing)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        bag(engine.output()),
        BTreeMap::from([(initial_row.clone(), 1)])
    );
    assert_eq!(observed, BTreeMap::from([(initial_row.clone(), 1)]));

    let retry = vec![(disabled.clone(), -1)];
    let delta = engine
        .apply_sources(Epoch(1), &[(RelationId(1), &retry)])
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &retry);
    let retry_row = row(plan.schema(), &[i64::MAX - 1]);
    assert_eq!(observed, BTreeMap::from([(retry_row.clone(), 1)]));
    check_single_source_reference(&plan, &observed, &source);

    let drain = vec![(disabled, -(i64::MAX - 3))];
    let delta = engine
        .apply_sources(Epoch(2), &[(RelationId(1), &drain)])
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &drain);
    assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[2]), 1)]));
    check_single_source_reference(&plan, &observed, &source);
}

#[test]
fn grouped_count_self_join_terminal_outputs_and_retries_atomically() {
    let source_schema = schema(&[(1, "group"), (2, "value")]);
    let source_row = row(&source_schema, &[7, 9]);
    let limits = Limits {
        input_rows: 1,
        state_rows: 64,
        output_rows: 2,
        bytes: 4_000_000,
        work: 100_000_000,
    };

    for count_left in [true, false] {
        let joined = grouped_count_self_join(&source_schema, count_left);
        let plan = Plan::project(
            joined,
            vec![
                Projection {
                    id: FieldId(30),
                    name: "group".into(),
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(31),
                    name: "count_plus_one".into(),
                    expr: Expr::Add(Box::new(Expr::Column(FieldId(10))), Box::new(one())),
                },
            ],
        )
        .unwrap();
        let mut engine = JoinEngine::new(&plan, limits).unwrap();
        let mut observed = bag(engine.output());
        let mut source = BTreeMap::new();
        check_single_source_reference(&plan, &observed, &source);

        let first = vec![(source_row.clone(), 1)];
        let delta = if count_left {
            engine
                .apply_sources(Epoch(0), &[(RelationId(1), &first)])
                .unwrap()
        } else {
            engine.apply_self(Epoch(0), &first).unwrap()
        }
        .to_vec();
        apply(&mut observed, &delta);
        apply(&mut source, &first);
        assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[7, 2]), 1)]));
        check_single_source_reference(&plan, &observed, &source);

        let second = vec![(source_row.clone(), 1)];
        let delta = if count_left {
            engine
                .apply_sources(Epoch(1), &[(RelationId(1), &second)])
                .unwrap()
        } else {
            engine.apply_self(Epoch(1), &second).unwrap()
        }
        .to_vec();
        assert_eq!(
            bag(&delta),
            BTreeMap::from([
                (row(plan.schema(), &[7, 2]), -1),
                (row(plan.schema(), &[7, 3]), 2),
            ])
        );
        apply(&mut observed, &delta);
        apply(&mut source, &second);
        assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[7, 3]), 2)]));
        check_single_source_reference(&plan, &observed, &source);

        let invalid_retraction = vec![(source_row.clone(), -3)];
        let previous_delta = engine.output().to_vec();
        let invalid = if count_left {
            engine.apply_sources(Epoch(2), &[(RelationId(1), &invalid_retraction)])
        } else {
            engine.apply_self(Epoch(2), &invalid_retraction)
        };
        assert_eq!(invalid, Err(Error::InvalidMultiplicity));
        assert_eq!(engine.epoch(), Epoch(2));
        assert_eq!(engine.output(), previous_delta.as_slice());
        assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[7, 3]), 2)]));
        check_single_source_reference(&plan, &observed, &source);

        let bad = vec![(source_row.clone(), i64::MAX - 2)];
        let previous_delta = engine.output().to_vec();
        let overflow = if count_left {
            engine.apply_sources(Epoch(2), &[(RelationId(1), &bad)])
        } else {
            engine.apply_self(Epoch(2), &bad)
        };
        assert_eq!(overflow, Err(Error::Overflow));
        assert_eq!(engine.epoch(), Epoch(2));
        assert_eq!(engine.output(), previous_delta.as_slice());
        assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[7, 3]), 2)]));
        check_single_source_reference(&plan, &observed, &source);

        let retry = vec![(source_row.clone(), -1)];
        let delta = if count_left {
            engine
                .apply_sources(Epoch(2), &[(RelationId(1), &retry)])
                .unwrap()
        } else {
            engine.apply_self(Epoch(2), &retry).unwrap()
        }
        .to_vec();
        assert_eq!(
            bag(&delta),
            BTreeMap::from([
                (row(plan.schema(), &[7, 2]), 1),
                (row(plan.schema(), &[7, 3]), -2),
            ])
        );
        apply(&mut observed, &delta);
        apply(&mut source, &retry);
        assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[7, 2]), 1)]));
        check_single_source_reference(&plan, &observed, &source);

        let drain = vec![(source_row.clone(), -1)];
        let delta = if count_left {
            engine
                .apply_sources(Epoch(3), &[(RelationId(1), &drain)])
                .unwrap()
        } else {
            engine.apply_self(Epoch(3), &drain).unwrap()
        }
        .to_vec();
        apply(&mut observed, &delta);
        apply(&mut source, &drain);
        assert!(observed.is_empty());
        check_single_source_reference(&plan, &observed, &source);
    }
}

#[test]
fn grouped_count_self_join_can_feed_downstream_count() {
    let source_schema = schema(&[(1, "group"), (2, "value")]);
    let source_row = row(&source_schema, &[7, 9]);
    let joined = grouped_count_self_join(&source_schema, true);
    let plan = Plan::count(joined, vec![], None, FieldId(30), "rows".into()).unwrap();
    let limits = Limits {
        input_rows: 1,
        state_rows: 64,
        output_rows: 2,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    let mut observed = bag(engine.output());
    let mut source = BTreeMap::new();
    assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[0]), 1)]));
    check_single_source_reference(&plan, &observed, &source);

    for (epoch, weight, expected) in [(Epoch(0), 1, 1), (Epoch(1), 1, 2), (Epoch(2), -2, 0)] {
        let changes = vec![(source_row.clone(), weight)];
        let delta = if epoch == Epoch(1) {
            engine
                .apply_sources(epoch, &[(RelationId(1), &changes)])
                .unwrap()
        } else {
            engine.apply_self(epoch, &changes).unwrap()
        }
        .to_vec();
        apply(&mut observed, &delta);
        apply(&mut source, &changes);
        assert_eq!(
            observed,
            BTreeMap::from([(row(plan.schema(), &[expected]), 1)])
        );
        check_single_source_reference(&plan, &observed, &source);
    }
}

#[test]
fn grouped_count_self_join_private_changes_do_not_use_public_output_rows() {
    let source_schema = schema(&[(1, "group"), (2, "value")]);
    let source_row = row(&source_schema, &[7, 9]);
    let plan = Plan::filter(
        grouped_count_self_join(&source_schema, true),
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 1,
            state_rows: 64,
            output_rows: 0,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut observed = bag(engine.output());
    let mut source = BTreeMap::new();
    check_single_source_reference(&plan, &observed, &source);

    for (epoch, weight) in [(Epoch(0), 1), (Epoch(1), 1), (Epoch(2), -2)] {
        let changes = vec![(source_row.clone(), weight)];
        let delta = engine.apply_self(epoch, &changes).unwrap().to_vec();
        assert!(delta.is_empty());
        apply(&mut observed, &delta);
        apply(&mut source, &changes);
        assert!(observed.is_empty());
        check_single_source_reference(&plan, &observed, &source);
    }
}

#[test]
fn grouped_count_self_join_public_output_limit_retries_atomically() {
    let source_schema = schema(&[(1, "group"), (2, "value")]);
    let source_row = row(&source_schema, &[7, 9]);
    let plan = grouped_count_self_join(&source_schema, true);
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 1,
            state_rows: 64,
            output_rows: 1,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut observed = bag(engine.output());
    let mut source = BTreeMap::new();
    check_single_source_reference(&plan, &observed, &source);

    let initial = vec![(source_row.clone(), 2)];
    let delta = engine.apply_self(Epoch(0), &initial).unwrap().to_vec();
    apply(&mut observed, &delta);
    apply(&mut source, &initial);
    assert_eq!(
        observed,
        BTreeMap::from([(row(plan.schema(), &[7, 2, 7, 9]), 2)])
    );
    check_single_source_reference(&plan, &observed, &source);

    let too_many_results = vec![(source_row.clone(), 1)];
    let previous_delta = engine.output().to_vec();
    assert_eq!(
        engine.apply_self(Epoch(1), &too_many_results),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), previous_delta.as_slice());
    assert_eq!(
        observed,
        BTreeMap::from([(row(plan.schema(), &[7, 2, 7, 9]), 2)])
    );
    check_single_source_reference(&plan, &observed, &source);

    let retry = vec![(source_row.clone(), -2)];
    let delta = engine.apply_self(Epoch(1), &retry).unwrap().to_vec();
    assert_eq!(
        bag(&delta),
        BTreeMap::from([(row(plan.schema(), &[7, 2, 7, 9]), -2)])
    );
    apply(&mut observed, &delta);
    apply(&mut source, &retry);
    assert!(observed.is_empty());
    check_single_source_reference(&plan, &observed, &source);
}

#[test]
fn grouped_count_self_join_downstream_limit_retries_the_whole_epoch() {
    let source_schema = schema(&[(1, "group"), (2, "value")]);
    let source_row = row(&source_schema, &[7, 9]);
    let joined = grouped_count_self_join(&source_schema, true);
    let plan = Plan::count(joined, vec![FieldId(1)], None, FieldId(30), "rows".into()).unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 1,
            state_rows: 64,
            output_rows: 1,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut observed = bag(engine.output());
    let mut source = BTreeMap::new();
    check_single_source_reference(&plan, &observed, &source);

    let initial = vec![(source_row.clone(), 1)];
    let delta = engine.apply_self(Epoch(0), &initial).unwrap().to_vec();
    assert_eq!(
        bag(&delta),
        BTreeMap::from([(row(plan.schema(), &[7, 1]), 1)])
    );
    apply(&mut observed, &delta);
    apply(&mut source, &initial);
    check_single_source_reference(&plan, &observed, &source);

    let over_limit = vec![(source_row.clone(), 1)];
    let previous_delta = engine.output().to_vec();
    assert_eq!(
        engine.apply_self(Epoch(1), &over_limit),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), previous_delta.as_slice());
    assert_eq!(observed, BTreeMap::from([(row(plan.schema(), &[7, 1]), 1)]));
    check_single_source_reference(&plan, &observed, &source);

    let retry = vec![(source_row.clone(), -1)];
    let delta = engine.apply_self(Epoch(1), &retry).unwrap().to_vec();
    assert_eq!(
        bag(&delta),
        BTreeMap::from([(row(plan.schema(), &[7, 1]), -1)])
    );
    apply(&mut observed, &delta);
    apply(&mut source, &retry);
    assert!(observed.is_empty());
    check_single_source_reference(&plan, &observed, &source);
}

#[test]
fn grouped_count_self_join_resource_rejections_retry_the_same_epoch() {
    let source_schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "group".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: false,
        },
    ])
    .unwrap();
    let plan = grouped_count_self_join(&source_schema, true);
    let make_row = |value: String| {
        Row::new(&source_schema, vec![Value::BigInt(7), Value::Text(value)]).unwrap()
    };

    for (bytes, work, expected_error) in [
        (32_768, 100_000_000, Error::ByteLimit),
        (32_000_000, 50_000_000, Error::WorkLimit),
    ] {
        let limits = Limits {
            input_rows: 1,
            state_rows: 64,
            output_rows: 2,
            bytes,
            work,
        };
        let mut engine = JoinEngine::new(&plan, limits).unwrap();
        let mut clean = JoinEngine::new(&plan, limits).unwrap();
        assert!(
            clean
                .apply_self(Epoch(0), &vec![(make_row("x".into()), 1)])
                .is_ok(),
            "clean short input must fit with work={work}"
        );
        let mut observed = bag(engine.output());
        let mut source = BTreeMap::new();
        check_single_source_reference(&plan, &observed, &source);

        let large = vec![(make_row("x".repeat(2_000_000)), 1)];
        assert_eq!(
            engine.apply_self(Epoch(0), &large),
            Err(expected_error.clone())
        );
        assert_eq!(engine.epoch(), Epoch(0));
        assert!(engine.output().is_empty());
        check_single_source_reference(&plan, &observed, &source);

        let retry = vec![(make_row("x".into()), 1)];
        let delta = engine
            .apply_self(Epoch(0), &retry)
            .unwrap_or_else(|error| {
                panic!("{expected_error:?} retry at work={work} failed: {error:?}")
            })
            .to_vec();
        apply(&mut observed, &delta);
        apply(&mut source, &retry);
        check_single_source_reference(&plan, &observed, &source);

        let drain = vec![(make_row("x".into()), -1)];
        let delta = engine.apply_self(Epoch(1), &drain).unwrap().to_vec();
        apply(&mut observed, &delta);
        apply(&mut source, &drain);
        assert!(observed.is_empty());
        check_single_source_reference(&plan, &observed, &source);
    }
}

#[test]
fn grouped_count_self_join_rejects_non_identity_source_aliases() {
    let source_schema = schema(&[(1, "group"), (2, "value")]);
    let limits = Limits {
        input_rows: 1,
        state_rows: 64,
        output_rows: 2,
        bytes: 4_000_000,
        work: 100_000_000,
    };

    let count_other = Plan::count(
        Plan::source(RelationId(1), source_schema.clone()),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "count".into(),
    )
    .unwrap();
    let other_relation = Plan::project(
        Plan::source(RelationId(2), source_schema.clone()),
        vec![
            Projection {
                id: FieldId(20),
                name: "alias_group".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(21),
                name: "alias_value".into(),
                expr: Expr::Column(FieldId(2)),
            },
        ],
    )
    .unwrap();
    let different_source =
        Plan::inner_join(count_other, other_relation, vec![(FieldId(1), FieldId(20))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&different_source, limits),
        Err(Error::UnsupportedPlan)
    ));

    let count_reordered = Plan::count(
        Plan::source(RelationId(1), source_schema.clone()),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "count".into(),
    )
    .unwrap();
    let reordered_alias = Plan::project(
        Plan::source(RelationId(1), source_schema.clone()),
        vec![
            Projection {
                id: FieldId(20),
                name: "alias_value".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(21),
                name: "alias_group".into(),
                expr: Expr::Column(FieldId(1)),
            },
        ],
    )
    .unwrap();
    let reordered = Plan::inner_join(
        count_reordered,
        reordered_alias,
        vec![(FieldId(1), FieldId(21))],
    )
    .unwrap();
    assert!(matches!(
        JoinEngine::new(&reordered, limits),
        Err(Error::UnsupportedPlan)
    ));

    let count_same = Plan::count(
        Plan::source(RelationId(1), source_schema.clone()),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "count".into(),
    )
    .unwrap();
    let lossy_alias = Plan::project(
        Plan::source(RelationId(1), source_schema),
        vec![Projection {
            id: FieldId(20),
            name: "alias_group".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let dropped_field =
        Plan::inner_join(count_same, lossy_alias, vec![(FieldId(1), FieldId(20))]).unwrap();
    assert!(matches!(
        JoinEngine::new(&dropped_field, limits),
        Err(Error::UnsupportedPlan)
    ));
}

#[test]
fn grouped_count_child_feeds_join_and_downstream_count_atomically() {
    let left_schema = schema(&[(1, "group")]);
    let right_schema = schema(&[(20, "target"), (21, "marker")]);
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 8,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let left_source = Plan::filter(
        Plan::source(RelationId(1), left_schema.clone()),
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    let grouped =
        Plan::count(left_source, vec![FieldId(1)], None, FieldId(10), "n".into()).unwrap();
    let right_source = Plan::source(RelationId(2), right_schema.clone());
    let join = Plan::inner_join(grouped, right_source, vec![(FieldId(10), FieldId(20))]).unwrap();
    assert!(JoinEngine::new(&join, limits).is_ok());
    let plan = Plan::count(join, vec![], None, FieldId(30), "total".into()).unwrap();

    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    assert_eq!(engine.positional_sources(), None);
    let mut observed = bag(engine.output());
    let zero = row(plan.schema(), &[0]);
    assert_eq!(observed, BTreeMap::from([(zero.clone(), 1)]));
    check_reference(&plan, &observed, &BTreeMap::new(), &BTreeMap::new());

    let a10 = row(&left_schema, &[10]);
    let a20 = row(&left_schema, &[20]);
    let b1 = row(&right_schema, &[1, 0]);
    let b2 = row(&right_schema, &[2, 0]);
    let left0 = vec![(a10.clone(), 2), (a20.clone(), 1)];
    let right0 = vec![(b2.clone(), 3), (b1.clone(), 2)];

    let invalid_left = vec![(a10.clone(), -1)];
    let empty = Vec::new();
    assert_eq!(
        engine.apply_sources(
            Epoch(0),
            &[(RelationId(1), &invalid_left), (RelationId(2), &empty),],
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        engine.apply_sources(Epoch(0), &[(RelationId(1), &left0)]),
        Err(Error::WrongSource)
    );
    assert_eq!(engine.epoch(), Epoch(0));

    let mut bounded = JoinCountEngine::new(
        &plan,
        Limits {
            state_rows: 8,
            ..limits
        },
    )
    .unwrap();
    assert_eq!(
        bounded.apply_sources(
            Epoch(0),
            &[(RelationId(1), &left0), (RelationId(2), &right0)],
        ),
        Err(Error::StateLimit)
    );
    assert_eq!(bounded.epoch(), Epoch(0));
    assert_eq!(bounded.output(), &[(zero.clone(), 1)]);
    let mut bounded_observed = BTreeMap::from([(zero.clone(), 1)]);
    let small_left = vec![(a10.clone(), 2)];
    let small_right = vec![(b2.clone(), 3)];
    let bounded_delta = bounded
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &small_left), (RelationId(2), &small_right)],
        )
        .unwrap()
        .to_vec();
    apply(&mut bounded_observed, &bounded_delta);
    assert_eq!(
        bounded_observed,
        BTreeMap::from([(row(plan.schema(), &[3]), 1)])
    );
    check_reference(
        &plan,
        &bounded_observed,
        &BTreeMap::from([(a10.clone(), 2)]),
        &BTreeMap::from([(b2.clone(), 3)]),
    );

    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    let changes = engine
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &left0), (RelationId(2), &right0)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &changes);
    apply(&mut left, &left0);
    apply(&mut right, &right0);
    let five = row(plan.schema(), &[5]);
    assert_eq!(observed, BTreeMap::from([(five, 1)]));
    check_reference(&plan, &observed, &left, &right);

    let left1 = vec![(a10.clone(), -1)];
    let right1 = vec![(b2.clone(), -1), (b1.clone(), 1)];
    let changes = engine
        .apply_sources(
            Epoch(1),
            &[(RelationId(1), &left1), (RelationId(2), &right1)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &changes);
    apply(&mut left, &left1);
    apply(&mut right, &right1);
    let six = row(plan.schema(), &[6]);
    assert_eq!(observed, BTreeMap::from([(six.clone(), 1)]));
    // Omitting ΔL⋈ΔR yields 4 for this simultaneous update; the exact bag is 6.
    check_reference(&plan, &observed, &left, &right);

    let max = i64::MAX;
    let b_max_0 = row(&right_schema, &[max, 0]);
    let b_max_1 = row(&right_schema, &[max, 1]);
    let late_left = vec![(a10.clone(), max - 1), (a20.clone(), -1)];
    let late_right = vec![
        (b1.clone(), -3),
        (b2.clone(), -2),
        (b_max_0.clone(), max),
        (b_max_1, 1),
    ];
    assert_eq!(
        engine.apply_sources(
            Epoch(2),
            &[(RelationId(1), &late_left), (RelationId(2), &late_right)],
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(observed, BTreeMap::from([(six, 1)]));

    let retry_right = vec![(b1, -3), (b2, -2), (b_max_0.clone(), max)];
    let changes = engine
        .apply_sources(
            Epoch(2),
            &[(RelationId(1), &late_left), (RelationId(2), &retry_right)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &changes);
    apply(&mut left, &late_left);
    apply(&mut right, &retry_right);
    let maximum = row(plan.schema(), &[max]);
    assert_eq!(observed, BTreeMap::from([(maximum, 1)]));
    check_reference(&plan, &observed, &left, &right);

    let final_left = vec![(a10, -max)];
    let final_right = vec![(b_max_0, -max)];
    let changes = engine
        .apply_sources(
            Epoch(3),
            &[(RelationId(1), &final_left), (RelationId(2), &final_right)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &changes);
    apply(&mut left, &final_left);
    apply(&mut right, &final_right);
    assert_eq!(observed, BTreeMap::from([(zero, 1)]));
    check_reference(&plan, &observed, &left, &right);
}

#[test]
fn grouped_count_child_can_feed_the_right_join_input() {
    let left_schema = schema(&[(20, "target")]);
    let right_schema = schema(&[(1, "group")]);
    let limits = Limits {
        input_rows: 8,
        state_rows: 32,
        output_rows: 4,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let left = Plan::source(RelationId(1), left_schema.clone());
    let right = Plan::count(
        Plan::source(RelationId(2), right_schema.clone()),
        vec![FieldId(1)],
        None,
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let join = Plan::inner_join(left, right, vec![(FieldId(20), FieldId(30))]).unwrap();
    let plan = Plan::count(join, vec![], None, FieldId(40), "total".into()).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    let zero = row(plan.schema(), &[0]);
    let mut result = BTreeMap::from([(zero, 1)]);
    let left_batch = vec![(row(&left_schema, &[2]), 3)];
    let right_batch = vec![(row(&right_schema, &[2]), 1), (row(&right_schema, &[1]), 2)];
    let delta = engine
        .apply_sources(
            Epoch(0),
            &[(RelationId(1), &left_batch), (RelationId(2), &right_batch)],
        )
        .unwrap()
        .to_vec();
    apply(&mut result, &delta);
    assert_eq!(result, BTreeMap::from([(row(plan.schema(), &[3]), 1)]));
    check_reference(
        &plan,
        &result,
        &BTreeMap::from([(row(&left_schema, &[2]), 3)]),
        &BTreeMap::from([(row(&right_schema, &[2]), 1), (row(&right_schema, &[1]), 2)]),
    );
}

#[test]
fn grouped_count_child_can_be_a_terminal_join_input() {
    let left_schema = schema(&[(1, "group"), (2, "id")]);
    let right_schema = schema(&[(20, "target"), (21, "marker")]);
    let grouped = Plan::count(
        Plan::source(RelationId(1), left_schema.clone()),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "n".into(),
    )
    .unwrap();
    let join = Plan::inner_join(
        grouped,
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 8,
        bytes: 4_000_000,
        work: 100_000_000,
    };

    let mut engine = JoinEngine::new(&join, limits).unwrap();
    let mut observed = bag(engine.output());
    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    assert!(observed.is_empty());
    check_reference(&join, &observed, &left, &right);

    let left0 = vec![(row(&left_schema, &[7, 11]), 2)];
    let right0 = vec![(row(&right_schema, &[2, 9]), 1)];
    let delta = engine
        .apply_sources(
            Epoch(0),
            &[(RelationId(2), &right0), (RelationId(1), &left0)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut left, &left0);
    apply(&mut right, &right0);
    assert_eq!(
        observed,
        BTreeMap::from([(row(join.schema(), &[7, 2, 2, 9]), 1)])
    );
    check_reference(&join, &observed, &left, &right);

    let left1 = vec![(row(&left_schema, &[7, 11]), -1)];
    let right1 = vec![
        (row(&right_schema, &[2, 9]), -1),
        (row(&right_schema, &[1, 8]), 1),
    ];
    let delta = engine
        .apply_sources(
            Epoch(1),
            &[(RelationId(2), &right1), (RelationId(1), &left1)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut left, &left1);
    apply(&mut right, &right1);
    assert_eq!(
        observed,
        BTreeMap::from([(row(join.schema(), &[7, 1, 1, 8]), 1)])
    );
    check_reference(&join, &observed, &left, &right);

    let left2 = vec![(row(&left_schema, &[7, 11]), -1)];
    let right2 = vec![(row(&right_schema, &[1, 8]), -1)];
    let delta = engine
        .apply_sources(
            Epoch(2),
            &[(RelationId(2), &right2), (RelationId(1), &left2)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut left, &left2);
    apply(&mut right, &right2);
    assert!(observed.is_empty());
    check_reference(&join, &observed, &left, &right);
}

#[test]
fn terminal_project_after_grouped_count_join_overflow_retries_atomically() {
    let left_schema = schema(&[(1, "target"), (2, "value")]);
    let right_schema = schema(&[(20, "group"), (21, "id")]);
    let grouped = Plan::count(
        Plan::source(RelationId(2), right_schema.clone()),
        vec![FieldId(20)],
        None,
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        grouped,
        vec![(FieldId(1), FieldId(30))],
    )
    .unwrap();
    let plan = Plan::project(
        join,
        vec![
            Projection {
                id: FieldId(40),
                name: "group".into(),
                expr: Expr::Column(FieldId(20)),
            },
            Projection {
                id: FieldId(41),
                name: "value_plus_one".into(),
                expr: Expr::Add(Box::new(Expr::Column(FieldId(2))), Box::new(one())),
            },
        ],
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 8,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut observed = bag(engine.output());
    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    assert!(observed.is_empty());
    check_reference(&plan, &observed, &left, &right);

    let left0 = vec![(row(&left_schema, &[2, 10]), 1)];
    let right0 = vec![(row(&right_schema, &[7, 11]), 2)];
    let delta = engine
        .apply_sources(
            Epoch(0),
            &[(RelationId(2), &right0), (RelationId(1), &left0)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut left, &left0);
    apply(&mut right, &right0);
    assert_eq!(
        observed,
        BTreeMap::from([(row(plan.schema(), &[7, 11]), 1)])
    );
    check_reference(&plan, &observed, &left, &right);

    let left_bad = vec![
        (row(&left_schema, &[2, 10]), -1),
        (row(&left_schema, &[1, i64::MAX]), 1),
    ];
    let right1 = vec![(row(&right_schema, &[7, 11]), -1)];
    assert_eq!(
        engine.apply_sources(
            Epoch(1),
            &[(RelationId(2), &right1), (RelationId(1), &left_bad)],
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), &[(row(plan.schema(), &[7, 11]), 1)]);
    assert_eq!(
        observed,
        BTreeMap::from([(row(plan.schema(), &[7, 11]), 1)])
    );
    check_reference(&plan, &observed, &left, &right);

    let left_retry = vec![
        (row(&left_schema, &[2, 10]), -1),
        (row(&left_schema, &[1, 20]), 1),
    ];
    let delta = engine
        .apply_sources(
            Epoch(1),
            &[(RelationId(2), &right1), (RelationId(1), &left_retry)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut left, &left_retry);
    apply(&mut right, &right1);
    assert_eq!(
        observed,
        BTreeMap::from([(row(plan.schema(), &[7, 21]), 1)])
    );
    check_reference(&plan, &observed, &left, &right);

    let left2 = vec![(row(&left_schema, &[1, 20]), -1)];
    let right2 = Vec::new();
    let delta = engine
        .apply_sources(
            Epoch(2),
            &[(RelationId(2), &right2), (RelationId(1), &left2)],
        )
        .unwrap()
        .to_vec();
    apply(&mut observed, &delta);
    apply(&mut left, &left2);
    apply(&mut right, &right2);
    assert!(observed.is_empty());
    check_reference(&plan, &observed, &left, &right);
}

#[test]
fn terminal_join_bounds_physical_input_and_final_output_not_child_changes() {
    let left_schema = schema(&[(1, "target"), (2, "marker")]);
    let right_schema = schema(&[(20, "group"), (21, "id")]);
    let grouped = Plan::count(
        Plan::source(RelationId(2), right_schema.clone()),
        vec![FieldId(20)],
        None,
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        grouped,
        vec![(FieldId(1), FieldId(30))],
    )
    .unwrap();
    let left_empty = Vec::new();
    let right0 = vec![(row(&right_schema, &[7, 11]), 1)];
    let right1 = vec![(row(&right_schema, &[7, 11]), 1)];

    for limits in [
        Limits {
            input_rows: 1,
            state_rows: 64,
            output_rows: 2,
            bytes: 4_000_000,
            work: 100_000_000,
        },
        Limits {
            input_rows: 2,
            state_rows: 64,
            output_rows: 1,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    ] {
        let mut engine = JoinEngine::new(&join, limits).unwrap();
        let mut observed = bag(engine.output());
        let left = BTreeMap::new();
        let mut right = BTreeMap::new();
        assert!(observed.is_empty());
        check_reference(&join, &observed, &left, &right);

        if limits.input_rows == 1 {
            let too_many = vec![
                (row(&right_schema, &[7, 11]), 1),
                (row(&right_schema, &[7, 12]), 1),
            ];
            assert_eq!(
                engine.apply_sources(
                    Epoch(0),
                    &[(RelationId(1), &left_empty), (RelationId(2), &too_many)],
                ),
                Err(Error::InputLimit)
            );
            assert_eq!(engine.epoch(), Epoch(0));
            assert!(engine.output().is_empty());
        }

        let delta = engine
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &left_empty), (RelationId(2), &right0)],
            )
            .unwrap()
            .to_vec();
        apply(&mut observed, &delta);
        apply(&mut right, &right0);
        assert!(observed.is_empty());
        check_reference(&join, &observed, &left, &right);

        let delta = engine
            .apply_sources(
                Epoch(1),
                &[(RelationId(1), &left_empty), (RelationId(2), &right1)],
            )
            .unwrap()
            .to_vec();
        apply(&mut observed, &delta);
        apply(&mut right, &right1);
        assert!(observed.is_empty());
        check_reference(&join, &observed, &left, &right);
        assert_eq!(engine.epoch(), Epoch(2));
    }
}

#[test]
fn terminal_join_output_limit_failure_keeps_child_epoch_retryable() {
    let left_schema = schema(&[(1, "target"), (2, "marker")]);
    let right_schema = schema(&[(20, "group"), (21, "id")]);
    let grouped = Plan::count(
        Plan::source(RelationId(2), right_schema.clone()),
        vec![FieldId(20)],
        None,
        FieldId(30),
        "n".into(),
    )
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left_schema.clone()),
        grouped,
        vec![(FieldId(1), FieldId(30))],
    )
    .unwrap();
    let mut engine = JoinEngine::new(
        &join,
        Limits {
            input_rows: 8,
            state_rows: 32,
            output_rows: 1,
            bytes: 4_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let left_too_many = vec![
        (row(&left_schema, &[2, 9]), 1),
        (row(&left_schema, &[2, 10]), 1),
    ];
    let left_retry = vec![(row(&left_schema, &[2, 9]), 1)];
    let right = vec![(row(&right_schema, &[7, 11]), 2)];

    assert_eq!(
        engine.apply_sources(
            Epoch(0),
            &[(RelationId(2), &right), (RelationId(1), &left_too_many)],
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert!(engine.output().is_empty());

    let delta = engine
        .apply_sources(
            Epoch(0),
            &[(RelationId(2), &right), (RelationId(1), &left_retry)],
        )
        .unwrap()
        .to_vec();
    let expected = BTreeMap::from([(row(join.schema(), &[2, 9, 7, 2]), 1)]);
    assert_eq!(bag(&delta), expected);
    check_reference(
        &join,
        &expected,
        &BTreeMap::from([(row(&left_schema, &[2, 9]), 1)]),
        &BTreeMap::from([(row(&right_schema, &[7, 11]), 2)]),
    );
}

#[test]
fn invalid_join_source_is_checked_before_upstream_count_overflow() {
    let left_schema = schema(&[(1, "group"), (2, "id")]);
    let right_schema = schema(&[(20, "target")]);
    let grouped = Plan::count(
        Plan::source(RelationId(1), left_schema.clone()),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "n".into(),
    )
    .unwrap();
    let join = Plan::inner_join(
        grouped,
        Plan::source(RelationId(2), right_schema.clone()),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let plan = Plan::count(join, vec![], None, FieldId(30), "total".into()).unwrap();
    let limits = Limits {
        input_rows: 3,
        state_rows: 32,
        output_rows: 4,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    let zero = row(plan.schema(), &[0]);
    let first = row(&left_schema, &[1, 1]);
    let second = row(&left_schema, &[1, 2]);
    let too_many = vec![(first.clone(), i64::MAX), (second.clone(), 1)];
    let invalid_retraction = vec![(row(&right_schema, &[1]), -1)];
    let oversized_peer = vec![invalid_retraction[0].clone(), invalid_retraction[0].clone()];

    assert_eq!(
        engine.apply_sources(
            Epoch(1),
            &[(RelationId(1), &too_many), (RelationId(2), &oversized_peer),],
        ),
        Err(Error::WrongEpoch)
    );
    assert_eq!(engine.epoch(), Epoch(0));

    assert_eq!(
        engine.apply_sources(
            Epoch(0),
            &[
                (RelationId(1), &too_many),
                (RelationId(2), &invalid_retraction),
            ],
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(0));
    assert_eq!(engine.output(), &[(zero.clone(), 1)]);

    let valid_left = vec![(first, 1)];
    let valid_right = vec![(row(&right_schema, &[1]), 2)];
    assert_eq!(
        engine
            .apply_sources(
                Epoch(0),
                &[(RelationId(1), &valid_left), (RelationId(2), &valid_right)],
            )
            .unwrap(),
        &[(zero, -1), (row(plan.schema(), &[2]), 1)]
    );
}
