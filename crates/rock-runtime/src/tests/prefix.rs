//! Complete result limits apply to every cut folded by a pin.
use super::*;

const BAD: PublicationGroupId = BAD_QUARANTINE_GROUP;

async fn open<'a>(
    store: &Arc<dyn ObjectStore>,
    owner: u64,
    plan: &'a Plan,
    schemas: &[RelationSchema; 2],
    output_rows: usize,
) -> Result<DurableJoinCount<'a>, RuntimeError> {
    let (durable, limits) = runtime_limits();
    let constrained = EngineLimits {
        output_rows,
        ..limits.engine
    };
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        Path::from("metadata/root"),
        scope(),
        fence(owner),
        durable,
        limits,
        schemas.clone(),
        &quarantine_views(plan, constrained, limits.engine),
    )
    .await?;
    if owner == 1 {
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
    }
    Ok(runtime)
}

fn history(schemas: &[RelationSchema; 2]) -> [InputTransaction; 4] {
    let (mut input, customers, orders) = unrelated_populated_groups(fence(1), schemas, 2);
    let [c0, c1, o0, o1]: [_; 4] = std::mem::take(&mut input.changes).try_into().unwrap();
    let delete = pk_changes(
        ORDERS,
        &schemas[1].key,
        &BTreeMap::from([(20_001, orders[&20_001].clone())]),
        &BTreeMap::new(),
    );
    let mut moved = customers.clone();
    moved.insert(
        10_000,
        Row::new(
            &schemas[0].image,
            vec![Value::BigInt(10_000), Value::Text("West".into())],
        )
        .unwrap(),
    );
    let relocate = pk_changes(CUSTOMERS, &schemas[0].key, &customers, &moved);
    [
        (1, vec![c0, o0]),
        (2, vec![c1, o1]),
        (3, delete),
        (4, relocate),
    ]
    .map(|(sequence, changes)| {
        input.identity.sequence = Sequence(sequence);
        input.changes = changes;
        input.clone()
    })
}

async fn publish_healthy(
    runtime: &mut DurableJoinCount<'_>,
    input: InputTransaction,
) -> WriteToken {
    let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
        panic!("valid input rejected")
    };
    runtime.wait_for_publication(token).await.unwrap();
    token
}

fn first_row() -> BTreeMap<String, (i64, String)> {
    BTreeMap::from([("unrelated-0".to_owned(), (1, "1.00".to_owned()))])
}

#[tokio::test]
async fn projected_count_collision_preserves_the_readable_cut() {
    const GROUP: PublicationGroupId = COUPLED_QUARANTINE_GROUP;
    let (sales, schemas) = plans();
    let count = fixture_plan(
        "SELECT COUNT(*) AS n FROM customers c JOIN orders o \
         ON c.customer_id = o.customer_id GROUP BY o.amount",
        &schemas,
    );
    let (mut durable, limits) = runtime_limits();
    durable.max_input_segments = 5;
    let members = coupled_quarantine_views(
        &sales,
        &count,
        EngineLimits {
            output_rows: 1,
            ..limits.engine
        },
        limits.engine,
    );
    let count_row = |n| Row::new(count.schema(), vec![Value::BigInt(n)]).unwrap();
    let assert_cut =
        async |runtime: &DurableJoinCount<'_>, upper, orders, revenue: &str, weight| {
            let sale = runtime
                .pin_view_cut(GROUP, COUPLED_GOOD_VIEW, upper)
                .unwrap()
                .read()
                .await
                .unwrap();
            assert_eq!(sale.rows.len(), 1);
            assert_eq!(
                observed(&sale),
                BTreeMap::from([("A".into(), (orders, revenue.to_owned()))])
            );
            let projected = runtime
                .pin_view_cut(GROUP, COUPLED_BAD_VIEW, upper)
                .unwrap()
                .read()
                .await
                .unwrap();
            assert_eq!(projected.rows, [(count_row(1), weight)]);
        };
    let order = |id, cents| {
        Row::new(
            &schemas[1].image,
            vec![
                Value::BigInt(id),
                Value::BigInt(10_000),
                Value::Decimal(Decimal::new(DecimalType::new(18, 2).unwrap(), cents).unwrap()),
            ],
        )
        .unwrap()
    };
    let change_orders = |before: &BTreeMap<i64, Row>, after: &BTreeMap<i64, Row>| {
        pk_changes(ORDERS, &schemas[1].key, before, after)
    };
    let offer = |owner, sequence, changes| InputTransaction {
        identity: InputIdentity {
            client: CLIENT,
            generation: GENERATION,
            sequence: Sequence(sequence),
        },
        fence: fence(owner),
        schemas: schemas.to_vec(),
        source_transaction: None,
        changes,
    };
    let order_100 = BTreeMap::from([(20_000, order(20_000, 100))]);
    let order_200 = BTreeMap::from([(20_000, order(20_000, 200))]);
    let customer = BTreeMap::from([(
        10_000,
        Row::new(
            &schemas[0].image,
            vec![Value::BigInt(10_000), Value::Text("A".into())],
        )
        .unwrap(),
    )]);
    let mut seed = pk_changes(CUSTOMERS, &schemas[0].key, &BTreeMap::new(), &customer);
    seed.extend(change_orders(&BTreeMap::new(), &order_100));

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum History {
        Fits,
        SingleInsert,
        EmptySecond,
        Cold,
        Continuous,
    }
    for history in [
        History::Fits,
        History::SingleInsert,
        History::EmptySecond,
        History::Cold,
        History::Continuous,
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let open = |owner| {
            DurableJoinCount::open_views(
                store.clone(),
                Path::from("metadata/root"),
                scope(),
                fence(owner),
                durable,
                limits,
                schemas.clone(),
                &members,
            )
        };
        let mut owner = 1;
        let mut runtime = open(owner).await.unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let mut fourth = match history {
            History::Fits => {
                BTreeMap::from([(20_002, order(20_002, 150)), (20_003, order(20_003, 350))])
            }
            _ => BTreeMap::from([(20_002, order(20_002, 200)), (20_003, order(20_003, 300))]),
        };
        if history == History::SingleInsert {
            fourth.remove(&20_003);
        }
        let empty_second = history == History::EmptySecond;
        let changes = [
            seed.clone(),
            if empty_second {
                Vec::new()
            } else {
                change_orders(&order_100, &order_200)
            },
            change_orders(
                &BTreeMap::new(),
                &BTreeMap::from([(20_001, order(20_001, 100))]),
            ),
            change_orders(&BTreeMap::new(), &fourth),
        ];
        let (last_cut, last_orders, last_revenue, last_weight, failed_epoch) = match history {
            History::Fits => (Epoch(4), 4, "8.00", 4, None),
            History::EmptySecond => (Epoch(2), 1, "1.00", 1, Some(Epoch(2))),
            _ => (Epoch(3), 2, "3.00", 2, Some(Epoch(3))),
        };
        for (sequence, changes) in (1..=4).zip(changes) {
            let upper = Epoch(sequence);
            let AcceptResult::Accepted(token) = runtime
                .accept(offer(owner, sequence, changes))
                .await
                .unwrap()
            else {
                panic!("valid {history:?} input was rejected at {upper:?}");
            };
            let group = &runtime.views[&GROUP];
            let projected = &group.views[&COUPLED_BAD_VIEW].engine;
            if sequence == 2 {
                assert!(projected.output().is_empty());
            }
            let parent = runtime
                .admission
                .group_publications(GROUP)
                .last()
                .unwrap()
                .clone();
            if sequence == 4 && matches!(history, History::Cold | History::Continuous) {
                let status = runtime.status_for(GROUP).unwrap();
                assert_eq!(status.quarantine, None);
                assert_eq!(
                    (
                        status.accepted_upper,
                        status.computed_upper,
                        status.published_upper
                    ),
                    (Epoch(4), Epoch(4), Epoch(3))
                );
                assert_eq!(projected.output(), [(count_row(2), 1)]);
                stage_group_record(group, limits.max_snapshot_bytes, durable.max_group_members)
                    .unwrap();
            }
            if (sequence == 4 && history == History::SingleInsert)
                || (sequence == 3 && empty_second)
            {
                assert_eq!(projected.epoch(), parent.upper);
                assert_eq!(
                    projected.current_results().unwrap(),
                    [(count_row(1), last_weight)]
                );
                let quarantine = runtime.status_for(GROUP).unwrap().quarantine.unwrap();
                assert_eq!(
                    quarantine.diagnostic_digest,
                    quarantine_digest(&EngineError::OutputLimit)
                );
            }
            runtime.wait_for_publication(token).await.unwrap();
            let result = runtime
                .wait_for_view_publication(GROUP, COUPLED_GOOD_VIEW, token)
                .await;
            if upper > last_cut {
                let Err(RuntimeError::ViewQuarantined {
                    published_upper,
                    quarantine,
                }) = result
                else {
                    let read = runtime
                        .pin_view_cut(GROUP, COUPLED_BAD_VIEW, upper)
                        .unwrap()
                        .read()
                        .await;
                    panic!("{history:?} selected cut {upper:?} with projected read {read:?}");
                };
                assert_eq!(published_upper, last_cut);
                assert_eq!(Some(quarantine.failed_epoch), failed_epoch);
                assert_eq!(quarantine.code, QuarantineCode::ResourceLimit);
                assert_eq!(
                    runtime
                        .admission
                        .group_publications(GROUP)
                        .last()
                        .unwrap()
                        .id,
                    parent.id
                );
            } else {
                result.unwrap();
                let selected = runtime.admission.group_publications(GROUP).last().unwrap();
                assert_eq!(selected.upper, upper);
                assert_eq!(selected.parent, Some(parent.id));
                let (orders, revenue, weight) = match sequence {
                    1 => (1, "1.00", 1),
                    2 if empty_second => (1, "1.00", 1),
                    2 => (1, "2.00", 1),
                    3 => (2, "3.00", 2),
                    _ => (last_orders, last_revenue, last_weight),
                };
                assert_cut(&runtime, upper, orders, revenue, weight).await;
            }
            if sequence == 2 && history != History::Continuous {
                drop(runtime);
                owner += 1;
                runtime = open(owner).await.unwrap();
                assert_eq!(runtime.status_for(GROUP).unwrap().published_upper, Epoch(2));
            }
            if sequence == 4 {
                drop(runtime);
                owner += 1;
                runtime = open(owner).await.unwrap();
                runtime.validate_write_token(token).unwrap();
            }
        }
        let (orders, revenue) = match history {
            History::EmptySecond => (4, "7.00"),
            History::SingleInsert => (3, "5.00"),
            _ => (4, "8.00"),
        };
        let sibling = runtime.pin_cut(Epoch(4)).unwrap().read().await.unwrap();
        assert_eq!(sibling.rows.len(), 1);
        assert_eq!(
            observed(&sibling),
            BTreeMap::from([("A".into(), (orders, revenue.into()))])
        );
        assert_eq!(
            runtime
                .status_for(GROUP)
                .unwrap()
                .quarantine
                .map(|q| q.failed_epoch),
            failed_epoch
        );
        assert_cut(&runtime, last_cut, last_orders, last_revenue, last_weight).await;
        if history == History::Cold {
            let next = change_orders(
                &BTreeMap::new(),
                &BTreeMap::from([(20_004, order(20_004, 400))]),
            );
            let token = publish_healthy(&mut runtime, offer(owner, 5, next)).await;
            let sibling = runtime.pin_cut(Epoch(5)).unwrap().read().await.unwrap();
            assert_eq!(
                observed(&sibling),
                BTreeMap::from([("A".into(), (5, "12.00".into()))])
            );
            assert!(matches!(
                runtime
                    .wait_for_view_publication(GROUP, COUPLED_GOOD_VIEW, token)
                    .await,
                Err(RuntimeError::ViewQuarantined {
                    published_upper: Epoch(3),
                    ..
                })
            ));
        }
    }
}

#[tokio::test]
async fn empty_delta_keeps_rows_and_advances_the_parent_after_reopen() {
    let (plan, schemas) = plans();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut runtime = open(&store, 1, &plan, &schemas, 2).await.unwrap();
    let [first, mut second, ..] = history(&schemas);
    let mut empty = second.clone();
    empty.changes.clear();
    second.identity.sequence = Sequence(3);
    for input in [first, empty, second] {
        let token = publish_healthy(&mut runtime, input).await;
        runtime
            .wait_for_group_publication(BAD, token)
            .await
            .unwrap();
    }
    drop(runtime);
    let recovered = open(&store, 2, &plan, &schemas, 2).await.unwrap();
    let mut expected = first_row();
    for upper in [Epoch(2), Epoch(3)] {
        if upper == Epoch(3) {
            expected.insert("unrelated-1".to_owned(), (1, "1.01".to_owned()));
        }
        for pin in [
            recovered.pin_cut(upper),
            recovered.pin_group_cut(BAD, upper),
        ] {
            assert_eq!(observed(&pin.unwrap().read().await.unwrap()), expected);
        }
    }
}

#[tokio::test]
async fn bounded_deltas_cannot_publish_an_unreadable_group_prefix() {
    let (plan, schemas) = plans();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut runtime = open(&store, 1, &plan, &schemas, 1).await.unwrap();
    let first = first_row();
    let mut both = first.clone();
    both.insert("unrelated-1".to_owned(), (1, "1.01".to_owned()));
    let west = BTreeMap::from([("West".to_owned(), (1, "1.00".to_owned()))]);
    for (input, expected) in history(&schemas)
        .into_iter()
        .zip([&first, &both, &first, &west])
    {
        let upper = Epoch(input.identity.sequence.0);
        let token = publish_healthy(&mut runtime, input).await;
        let good = runtime.pin_cut(upper).unwrap().read().await.unwrap();
        assert_eq!(good.rows.len(), expected.len());
        assert_eq!(&observed(&good), expected);
        let pin = runtime.wait_for_group_publication(BAD, token).await;
        if upper == Epoch(1) {
            assert_eq!(observed(&pin.unwrap().read().await.unwrap()), first);
        } else {
            let Err(RuntimeError::ViewQuarantined {
                published_upper: Epoch(1),
                quarantine,
            }) = pin
            else {
                panic!("unreadable accumulated result must quarantine before publication")
            };
            assert_eq!(quarantine.failed_epoch, Epoch(1));
            assert_eq!(quarantine.code, QuarantineCode::ResourceLimit);
        }
    }
    drop(runtime);
    let reopened = open(&store, 2, &plan, &schemas, 1).await.unwrap();
    assert_eq!(reopened.status().published_upper, Epoch(4));
    assert_eq!(
        observed(&reopened.pin_cut(Epoch(4)).unwrap().read().await.unwrap()),
        west
    );
    let status = reopened.status_for(BAD).unwrap();
    assert_eq!(status.published_upper, Epoch(1));
    assert_eq!(
        status.quarantine.unwrap().replay_state,
        rock_meta::ReplayState::BackfillRequired
    );
    let last = reopened
        .pin_group_cut(BAD, Epoch(1))
        .unwrap()
        .read()
        .await
        .unwrap();
    assert_eq!(last.rows.len(), 1);
    assert_eq!(observed(&last), first);
}

#[tokio::test]
async fn legacy_oversized_prefix_cannot_block_sibling_restart() {
    let (plan, schemas) = plans();
    for shrink in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut runtime = open(&store, 1, &plan, &schemas, 2).await.unwrap();
        // Old writers could select the same two one-row deltas at output_rows=1.
        let [first, second, mut third, mut fourth] = history(&schemas);
        for input in [first, second] {
            let token = publish_healthy(&mut runtime, input).await;
            runtime
                .wait_for_group_publication(BAD, token)
                .await
                .unwrap();
        }
        drop(runtime);
        let mut runtime = open(&store, 2, &plan, &schemas, 1).await.unwrap();
        assert!(matches!(
            runtime.pin_group_cut(BAD, Epoch(2)).unwrap().read().await,
            Err(RuntimeError::ResourceLimit)
        ));
        third.fence = fence(2);
        if !shrink {
            third.changes.clear();
        }
        let token = publish_healthy(&mut runtime, third).await;
        assert!(matches!(
            runtime.wait_for_group_publication(BAD, token).await,
            Err(RuntimeError::ViewQuarantined {
                published_upper: Epoch(2),
                ..
            })
        ));
        assert_eq!(
            runtime
                .status_for(BAD)
                .unwrap()
                .quarantine
                .unwrap()
                .replay_state,
            rock_meta::ReplayState::BackfillRequired
        );
        drop(runtime);
        let mut reopened = open(&store, 3, &plan, &schemas, 1).await.unwrap();
        let mut expected = first_row();
        if !shrink {
            expected.insert("unrelated-1".to_owned(), (1, "1.01".to_owned()));
        }
        assert_eq!(
            observed(&reopened.pin_cut(Epoch(3)).unwrap().read().await.unwrap()),
            expected
        );
        assert!(matches!(
            reopened.pin_group_cut(BAD, Epoch(2)).unwrap().read().await,
            Err(RuntimeError::ResourceLimit)
        ));
        assert_eq!(reopened.admission.group_replay_floor(BAD).unwrap(), None);
        fourth.fence = fence(3);
        publish_healthy(&mut reopened, fourth).await;
        drop(reopened);
        let next = open(&store, 4, &plan, &schemas, 1).await.unwrap();
        expected.remove("unrelated-0");
        expected.insert("West".to_owned(), (1, "1.00".to_owned()));
        assert_eq!(
            observed(&next.pin_cut(Epoch(4)).unwrap().read().await.unwrap()),
            expected
        );
    }
}

#[tokio::test]
async fn backfill_checks_later_records_and_preserves_readable_replacements() {
    let (plan, schemas) = plans();
    for oversized in [false, true] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut runtime = open(&store, 1, &plan, &schemas, 2).await.unwrap();
        let [first, mut second, third, fourth] = history(&schemas);
        let (inputs, mut failed) = if oversized {
            // Only cut 2 is too large. Recovery must still check cut 3.
            (vec![first, second, third], fourth)
        } else {
            // Move one group at cut 2. The delta needs two rows, every folded cut needs one.
            second.changes = fourth.changes;
            (vec![first, second], third)
        };
        failed.changes.clear();
        for input in inputs {
            let token = publish_healthy(&mut runtime, input).await;
            runtime
                .wait_for_group_publication(BAD, token)
                .await
                .unwrap();
        }
        let last = runtime
            .admission
            .group_publications(BAD)
            .last()
            .unwrap()
            .clone();
        publish_healthy(&mut runtime, failed).await;
        runtime
            .admission
            .quarantine_group(
                BAD,
                1,
                Some(last.id),
                1,
                last.upper,
                QuarantineCode::ResourceLimit,
                quarantine_digest(&EngineError::OutputLimit),
            )
            .await
            .unwrap();
        assert_eq!(
            runtime
                .status_for(BAD)
                .unwrap()
                .quarantine
                .unwrap()
                .replay_state,
            rock_meta::ReplayState::BackfillRequired
        );
        if oversized {
            pending::write_stage(&runtime.views[&BAD].db, &last.snapshot_key, b"different").await;
        }
        drop(runtime);
        let recovered = open(&store, 2, &plan, &schemas, 1).await;
        if oversized {
            assert!(matches!(recovered, Err(RuntimeError::Corrupt)));
        } else {
            let last = recovered
                .unwrap()
                .pin_group_cut(BAD, Epoch(2))
                .unwrap()
                .read()
                .await
                .unwrap();
            assert_eq!(
                observed(&last),
                BTreeMap::from([("West".to_owned(), (1, "1.00".to_owned()))])
            );
        }
    }
}

#[test]
fn result_row_count_tracks_distinct_rows_after_projection() {
    let (_, schemas) = plans();
    let limits = runtime_limits().1.engine;
    let (input, _, _) = unrelated_populated_groups(fence(1), &schemas, 2);
    for (columns, group_by, before, after) in [
        ("COUNT(*)", "", 1, 1),
        ("COUNT(*)", "GROUP BY c.region", 0, 1),
        (
            "c.region, COUNT(*), COUNT(o.amount)",
            "GROUP BY c.region",
            0,
            2,
        ),
        (
            "c.region, COUNT(o.order_id), COUNT(o.amount)",
            "GROUP BY c.region",
            0,
            2,
        ),
    ] {
        let plan = fixture_plan(
            &format!(
                "SELECT {columns} FROM customers c JOIN orders o ON c.customer_id=o.customer_id {group_by}"
            ),
            &schemas,
        );
        let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
        let (mut left, mut right) =
            source_changes(&input, &schemas, engine.sources(), limits.input_rows).unwrap();
        assert_eq!(engine.result_row_count(), before);
        let slot = size_of::<(Row, i64)>() + size_of::<Value>();
        let initial = before * slot;
        assert_eq!(unindexed_bytes(0, &engine), Some(initial));
        engine.apply(Epoch(0), &left, &right).unwrap();
        assert_eq!(engine.result_row_count(), after);
        let populated = unindexed_bytes(initial, &engine).unwrap();
        if before == 0 && after == 1 {
            let count = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
            assert_eq!(engine.current_results().unwrap(), [(count, 2)]);
            assert_eq!(populated, 0);
        } else if after == 2 {
            assert_eq!(
                populated,
                2 * (slot + 2 * size_of::<Value>() + "unrelated-0".len())
            );
        } else {
            assert_eq!(populated, slot);
        }
        engine.apply(Epoch(1), &Vec::new(), &Vec::new()).unwrap();
        assert_eq!(engine.result_row_count(), after);
        assert_eq!(unindexed_bytes(populated, &engine), Some(populated));
        for (_, weight) in left.iter_mut().chain(&mut right) {
            *weight = -*weight;
        }
        engine.apply(Epoch(2), &left, &right).unwrap();
        assert_eq!(engine.result_row_count(), before);
        assert_eq!(unindexed_bytes(populated, &engine), Some(initial));
    }
}

#[test]
fn exact_fit_fold_preserves_six_rows_and_releases_retracted_bytes() {
    let schema = Schema::new(vec![field(100, "value", LogicalType::BigInt)]).unwrap();
    let rows: WeightedRows = (0..6)
        .map(|n| (Row::new(&schema, vec![Value::BigInt(n)]).unwrap(), 1))
        .collect();
    let unit = size_of::<(Row, i64)>() + size_of::<Value>();
    let fold = |limit| apply_result_delta(rows[..4].to_vec(), rows[4..].to_vec(), 8, limit);
    assert!(matches!(
        fold(6 * unit - 1),
        Err(RuntimeError::ResourceLimit)
    ));
    let complete = fold(6 * unit).unwrap();
    assert_eq!(complete, rows);
    let first = rows[0].0.clone();
    let second = rows[1].0.clone();
    let delta = vec![(first.clone(), -1), (second.clone(), 2)];
    let remaining = apply_result_delta(complete, delta, 5, 5 * unit).unwrap();
    assert_eq!(remaining[0], (second, 3));
    assert_eq!(&remaining[1..], &rows[2..]);
    assert!(matches!(
        apply_result_delta(remaining, vec![(first, -1)], 8, 8 * unit),
        Err(RuntimeError::Corrupt)
    ));
}

#[tokio::test]
async fn accumulated_bytes_bound_coupled_publication_and_legacy_replay() {
    const WIDTH: usize = 1024;
    const EXACT: usize = 8 * (size_of::<(Row, i64)>() + 33 * size_of::<Value>() + 32 * WIDTH);
    const GROUP: PublicationGroupId = COUPLED_QUARANTINE_GROUP;
    use rock_algebra::{Expr, Node, Projection};
    let (_, schemas) = plans();
    let small = count_plan(&schemas);
    let count = match small.node() {
        Node::Project { input, .. } => input.as_ref(),
        _ => &small,
    };
    assert!(matches!(count.node(), Node::Count { .. }));
    let plan = Plan::project(
        count.clone(),
        (0..=32)
            .map(|i| Projection {
                id: FieldId(100 + i),
                name: format!("field{i}"),
                expr: Expr::Column(count.schema().fields()[usize::from(i == 32)].id),
            })
            .collect(),
    )
    .unwrap();
    let (mut durable, mut limits) = runtime_limits();
    durable.max_input_segments = 10;
    limits.max_snapshot_bytes = 128 << 10;
    durable.max_segment_bytes = limits.max_snapshot_bytes;
    let members = |bytes| {
        coupled_quarantine_views(
            &small,
            &plan,
            EngineLimits {
                output_rows: 8,
                bytes,
                ..limits.engine
            },
            limits.engine,
        )
    };
    let (mut input, _, _) = unrelated_populated_groups(fence(1), &schemas, 8);
    let mut customers = std::mem::take(&mut input.changes);
    let orders = customers.split_off(8);
    let mut history = Vec::new();
    for (i, (mut c, o)) in customers.into_iter().zip(orders).enumerate() {
        let id = 10_000 + i as i64;
        c.after = Some(
            Row::new(
                &schemas[0].image,
                vec![Value::BigInt(id), Value::Text(format!("{i:0WIDTH$}"))],
            )
            .unwrap(),
        );
        input.changes = vec![c, o];
        input.identity.sequence = Sequence(i as u64 + 1);
        history.push(input.clone());
    }
    input.changes.clear();
    input.identity.sequence = Sequence(9);
    history.push(input.clone());
    for (initial, reopened) in [(EXACT - 1, EXACT - 1), (EXACT, EXACT), (EXACT, EXACT - 1)] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let open = |owner, bytes| {
            let store = store.clone();
            let schemas = schemas.clone();
            let views = members(bytes);
            async move {
                DurableJoinCount::open_views(
                    store,
                    Path::from("metadata/root"),
                    scope(),
                    fence(owner),
                    durable,
                    limits,
                    schemas,
                    &views,
                )
                .await
            }
        };
        let mut runtime = open(1, initial).await.unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        for tx in &history {
            let upper = Epoch(tx.identity.sequence.0);
            let token = publish_healthy(&mut runtime, tx.clone()).await;
            let pin = runtime
                .wait_for_view_publication(GROUP, COUPLED_GOOD_VIEW, token)
                .await;
            if initial < EXACT && upper >= Epoch(8) {
                assert!(matches!(
                    pin,
                    Err(RuntimeError::ViewQuarantined {
                        published_upper: Epoch(7),
                        ..
                    })
                ));
            } else {
                pin.unwrap();
            }
        }
        let published = if initial == EXACT { Epoch(9) } else { Epoch(7) };
        let last = runtime
            .admission
            .group_publications(GROUP)
            .last()
            .unwrap()
            .clone();
        assert_eq!(last.upper, published);
        drop(runtime);
        let mut runtime = open(2, reopened).await.unwrap();
        let mut next = input.clone();
        next.fence = fence(2);
        next.identity.sequence = Sequence(10);
        let token = publish_healthy(&mut runtime, next).await;
        let result = runtime
            .wait_for_view_publication(GROUP, COUPLED_BAD_VIEW, token)
            .await;
        if reopened == EXACT {
            assert_eq!(result.unwrap().read().await.unwrap().rows.len(), 8);
        } else {
            assert!(
                matches!(result, Err(RuntimeError::ViewQuarantined {published_upper, quarantine}) if published_upper==published && quarantine.code==QuarantineCode::ResourceLimit)
            );
            assert_eq!(
                runtime
                    .status_for(GROUP)
                    .unwrap()
                    .quarantine
                    .unwrap()
                    .replay_state,
                rock_meta::ReplayState::BackfillRequired
            );
        }
        drop(runtime);
        let runtime = open(3, reopened).await.unwrap();
        let good = runtime.pin_cut(Epoch(10)).unwrap().read().await.unwrap();
        assert_eq!(
            observed_counts(&good),
            (0..8).map(|i| (format!("{i:0WIDTH$}"), 1)).collect()
        );
        let rows = runtime
            .pin_view_cut(GROUP, COUPLED_BAD_VIEW, published)
            .unwrap()
            .read()
            .await;
        if initial != reopened {
            // A legacy writer published a too-large eighth cut and an empty ninth delta.
            assert!(matches!(rows, Err(RuntimeError::ResourceLimit)));
            assert_eq!(runtime.admission.group_replay_floor(GROUP).unwrap(), None);
            pending::write_stage(&runtime.views[&GROUP].db, &last.snapshot_key, b"different").await;
            drop(runtime);
            assert!(matches!(
                open(4, reopened).await,
                Err(RuntimeError::Corrupt)
            ));
        } else {
            let rows = rows.unwrap().rows;
            assert_eq!(rows.len(), if initial == EXACT { 8 } else { 7 });
            for (i, (row, weight)) in rows.iter().enumerate() {
                assert_eq!(*weight, 1);
                assert_eq!(
                    &row.values()[..32],
                    vec![Value::Text(format!("{i:0WIDTH$}")); 32]
                );
                assert_eq!(row.values()[32], Value::BigInt(1));
            }
        }
    }
}
