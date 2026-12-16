//! Small counterexamples from the post-G2 qualification cases. Every run owns
//! its store. Reopen drops runtime state but does not simulate a provider crash.
use super::*;
use rock_engine::{Error as EngineError, JoinCountEngine};
use rock_meta::DurableError;
use rock_runtime::{RuntimeError, WriteToken};

const BY_CUSTOMER: ViewId = ViewId([12; 16]);
const MOVE: &str = "2,customer,-1,1,South,\n2,customer,1,1,North,\n";
const MOVE_BACK: &str = "3,customer,-1,1,North,\n3,customer,1,1,South,\n";
const SNAPSHOT: &str = "0,customer,1,1,South,\n0,customer,1,2,South,\n0,order,1,101,1,1000\n0,order,1,102,1,2500\n0,order,1,104,2,400\n";
const PAIR: &str = "2,order,-1,101,1,1000
2,order,1,101,1,1100
3,order,-1,101,1,1100
3,order,1,101,1,1000";

fn prefix(swap: bool) -> String {
    let mut log = String::new();
    for line in TRANSACTIONS.lines() {
        let line = match line {
            "1,order,1,102,1,2500" if swap => "1,order,1,102,1,400",
            "1,order,1,104,2,400" if swap => "1,order,1,104,2,2500",
            other if other.starts_with("0,") || other.starts_with("1,") => other,
            _ => continue,
        };
        log.push_str(line);
        log.push('\n');
    }
    log
}

async fn open<'a>(
    store: &Arc<dyn ObjectStore>,
    owner_generation: u64,
    segments: usize,
    regional: &'a Plan,
    customer: Option<&'a Plan>,
) -> DurableJoinCount<'a> {
    let (mut durable, limits) = durable_limits();
    durable.max_input_segments = segments;
    let view = |view_id, plan| DurableViewPlan {
        group_id: FUSED_GROUP,
        view_id,
        plan,
        engine_limits: limits.engine,
        catalog_binding: None,
    };
    let mut views = vec![view(FUSED_VIEW, regional)];
    if let Some(plan) = customer {
        views.push(view(BY_CUSTOMER, plan));
    }
    let mut runtime = DurableJoinCount::open_views(
        store.clone(),
        ObjectPath::from("metadata/root"),
        scope(),
        Fence {
            owner_generation,
            ..fence()
        },
        durable,
        limits,
        schemas(),
        &views,
    )
    .await
    .unwrap();
    if owner_generation == 1 {
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
    }
    runtime
}

async fn accept(runtime: &mut DurableJoinCount<'_>, cut: &FixtureCut, epoch: u64) -> WriteToken {
    let mut input = cut.input.clone();
    input.identity.sequence = Sequence(epoch);
    input.fence = runtime.fence();
    let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
        panic!("rejected epoch {epoch}")
    };
    assert_eq!(token.position, Epoch(epoch));
    token
}

async fn check(runtime: &DurableJoinCount<'_>, upper: u64, cut: &FixtureCut) {
    let pin = runtime
        .pin_view_cut(FUSED_GROUP, FUSED_VIEW, Epoch(upper))
        .unwrap();
    assert_eq!(pin.publication().upper, Epoch(upper));
    assert_eq!(observe_fused(&pin.read().await.unwrap()), cut.expected);
}

async fn publish(runtime: &mut DurableJoinCount<'_>, cut: &FixtureCut, epoch: u64) -> WriteToken {
    let token = accept(runtime, cut, epoch).await;
    runtime
        .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, token)
        .await
        .unwrap();
    check(runtime, epoch + 1, cut).await;
    token
}

async fn accept_source(
    runtime: &mut DurableJoinCount<'_>,
    source: rock_meta::ClientId,
    incarnation: ClientGeneration,
    position: u64,
    cut: &FixtureCut,
) -> Result<AcceptResult, RuntimeError> {
    runtime
        .accept_source_transaction(
            rock_meta::SourceTransactionIdentity {
                source,
                incarnation,
                commit_position: rock_meta::SourcePosition(position),
            },
            schemas().to_vec(),
            cut.input.changes.clone(),
        )
        .await
}

#[tokio::test]
async fn cold_move_recovers_hidden_state_and_stops_at_the_segment_limit() {
    let plan = bind(QUERY, &schemas());
    for swap in [false, true] {
        let log = prefix(swap);
        let cuts = replay(&schemas(), &format!("{log}{PAIR}"));
        let moved = replay(&schemas(), &format!("{log}{MOVE}"));
        let after = &moved[2];
        let (north, south) = if swap { (1400, 2500) } else { (3500, 400) };
        assert_eq!(after.expected["North"], (2, north));
        assert_eq!(after.expected["South"], (1, south));
        assert_eq!(cuts[1].expected["South"], (3, 3900));
        assert_eq!(cuts[2].expected["South"], (3, 4000));
        assert_eq!(cuts[3].expected, cuts[1].expected);

        // One series at a fixed test-only ceiling, plus the CLI ceiling.
        for (segments, pairs) in [(10, 0), (10, 1), (10, 3), (4, 0), (4, 1)] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let mut runtime = open(&store, 1, segments, &plan, None).await;
            let depth = 2 + 2 * pairs;
            for epoch in 0..depth {
                let index = if epoch < 2 { epoch } else { 2 + epoch % 2 };
                publish(&mut runtime, &cuts[index as usize], epoch).await;
            }
            drop(runtime);
            // No result read between recovery and the first write.
            let mut runtime = open(&store, 2, segments, &plan, None).await;
            if segments == 4 && pairs == 0 {
                // Check this owner's output before a second replay can mask it.
                publish(&mut runtime, after, depth).await;
                check(&runtime, depth, &cuts[1]).await;
                continue;
            }
            if segments == 4 {
                let mut input = after.input.clone();
                input.identity.sequence = Sequence(depth);
                input.fence = runtime.fence();
                let identity = input.identity;
                assert!(matches!(
                    runtime.accept(input).await,
                    Err(RuntimeError::Metadata(e)) if matches!(*e, DurableError::ResourceLimit)
                ));
                drop(runtime);
                let recovered = open(&store, 3, segments, &plan, None).await;
                assert_eq!(recovered.status().accepted_upper, Epoch(depth));
                assert_eq!(recovered.status().published_upper, Epoch(depth));
                assert_eq!(
                    recovered.write_receipt_for_identity(identity).unwrap(),
                    None
                );
                check(&recovered, depth, &cuts[1]).await;
                check(&recovered, depth - 1, &cuts[2]).await;
                continue;
            }
            let token = accept(&mut runtime, after, depth).await;
            assert_eq!(runtime.status().accepted_upper, Epoch(depth + 1));
            assert_eq!(runtime.status().published_upper, Epoch(depth));
            let work = runtime.last_apply_work();
            drop(runtime);
            let mut recovered = open(&store, 3, segments, &plan, None).await;
            assert_eq!(recovered.status().published_upper, Epoch(depth + 1));
            assert_eq!(accept(&mut recovered, after, depth).await, token);
            assert_eq!(recovered.status().accepted_upper, Epoch(depth + 1));
            check(&recovered, depth, &cuts[1]).await;
            check(&recovered, depth + 1, after).await;
            let retained = recovered.retained_publication_count_for_group(FUSED_GROUP);
            eprintln!("W1-G swap={swap} depth={depth} retained={retained} move_work={work}");
        }
    }
}

#[tokio::test]
async fn w15_cold_recovery_keeps_row_images_needed_for_first_source_update() {
    let plan = bind(QUERY, &schemas());
    let schemas = schemas();
    let source = rock_meta::ClientId(0x5352_4302);
    let incarnation = ClientGeneration(1);
    let histories = [("A", 1000, 2000, 2700), ("B", 2000, 1000, 1700)];
    let mut initial_outputs = Vec::new();
    let (_, runtime_limits) = durable_limits();
    let mut image_a = None;
    let mut image_b = None;
    let mut update_a = None;

    for (label, order_101, order_102, expected_south) in histories {
        let log = format!(
            "0,customer,1,1,North,\n\
             0,customer,1,2,South,\n\
             0,order,1,101,1,{order_101}\n\
             0,order,1,102,1,{order_102}\n\
             0,order,1,103,2,700\n\
             1,customer,-1,1,North,\n\
             1,customer,1,1,South,\n\
             1,order,-1,101,1,{order_101}\n"
        );
        let cuts = replay(&schemas, &log);
        let initial = &cuts[0];
        let after_move = &cuts[1];
        assert_eq!(
            initial.expected,
            BTreeMap::from([
                ("North".to_owned(), (2, 3000)),
                ("South".to_owned(), (1, 700)),
            ])
        );
        assert_eq!(after_move.expected.get("North"), None);
        assert_eq!(after_move.expected.get("South"), Some(&(2, expected_south)));
        initial_outputs.push(initial.expected.clone());

        let source_image = |relation| {
            initial
                .input
                .changes
                .iter()
                .filter(|change| change.key.relation == relation)
                .map(|change| (change.after.clone().expect("snapshot inserts row"), 1))
                .collect::<Vec<_>>()
        };
        let customer_image = source_image(CUSTOMER);
        let order_image = source_image(ORDERS);
        let image_batches = [(CUSTOMER, &customer_image), (ORDERS, &order_image)];
        for weight in [-1, 0, 2] {
            let mut invalid_customer_image = customer_image.clone();
            invalid_customer_image[0].1 = weight;
            let invalid_image = [(CUSTOMER, &invalid_customer_image), (ORDERS, &order_image)];
            assert!(matches!(
                JoinCountEngine::from_primary_key_image(
                    &plan,
                    runtime_limits.engine,
                    &invalid_image,
                ),
                Err(EngineError::InvalidMultiplicity)
            ));
        }
        let mut engine =
            JoinCountEngine::from_primary_key_image(&plan, runtime_limits.engine, &image_batches)
                .unwrap();
        let image_result = rock_meta::ResultSnapshot {
            schema: plan.schema().clone(),
            rows: engine.current_results().unwrap(),
        };
        assert_eq!(observe_fused(&image_result), initial.expected);
        assert_eq!(engine.epoch(), Epoch(1));

        let source_delta = |relation| {
            after_move
                .input
                .changes
                .iter()
                .filter(|change| change.key.relation == relation)
                .flat_map(|change| {
                    change
                        .before
                        .iter()
                        .cloned()
                        .map(|row| (row, -1))
                        .chain(change.after.iter().cloned().map(|row| (row, 1)))
                })
                .collect::<Vec<_>>()
        };
        let customer_delta = source_delta(CUSTOMER);
        let order_delta = source_delta(ORDERS);
        engine
            .apply(Epoch(1), &customer_delta, &order_delta)
            .unwrap();
        let updated_result = rock_meta::ResultSnapshot {
            schema: plan.schema().clone(),
            rows: engine.current_results().unwrap(),
        };
        assert_eq!(observe_fused(&updated_result), after_move.expected);
        if label == "A" {
            image_a = Some((customer_image, order_image));
            update_a = Some((customer_delta, order_delta));
        } else {
            image_b = Some((customer_image, order_image));
        }

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut owner = open(&store, 1, 4, &plan, None).await;
        owner
            .register_generation(source, incarnation)
            .await
            .unwrap();
        let AcceptResult::Accepted(snapshot_token) =
            accept_source(&mut owner, source, incarnation, 100, initial)
                .await
                .unwrap()
        else {
            panic!("source snapshot was rejected")
        };
        owner
            .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, snapshot_token)
            .await
            .unwrap();
        check(&owner, 1, initial).await;
        drop(owner);

        let mut recovered = open(&store, 2, 4, &plan, None).await;
        assert_eq!(recovered.status().accepted_upper, Epoch(1));
        assert_eq!(recovered.status().published_upper, Epoch(1));
        check(&recovered, 1, initial).await;
        let snapshot_identity = InputIdentity {
            client: source,
            generation: incarnation,
            sequence: Sequence(0),
        };
        let snapshot_input = recovered
            .accepted_input_for_identity(snapshot_identity)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot_input.source_transaction.unwrap().commit_position,
            rock_meta::SourcePosition(100)
        );
        let customer_key = PrimaryKey::new(
            CUSTOMER,
            Row::new(&schemas[0].key, vec![Value::BigInt(1)]).unwrap(),
        );
        let order_101_key = PrimaryKey::new(
            ORDERS,
            Row::new(&schemas[1].key, vec![Value::BigInt(101)]).unwrap(),
        );
        let order_102_key = PrimaryKey::new(
            ORDERS,
            Row::new(&schemas[1].key, vec![Value::BigInt(102)]).unwrap(),
        );
        assert_eq!(
            recovered.primary_key_image(&customer_key).unwrap().values(),
            &[Value::BigInt(1), Value::Text("North".to_owned())]
        );
        assert_eq!(
            recovered
                .primary_key_image(&order_101_key)
                .unwrap()
                .values(),
            &[
                Value::BigInt(101),
                Value::BigInt(1),
                Value::Decimal(Decimal::new(DecimalType::new(18, 2).unwrap(), order_101).unwrap()),
            ]
        );
        assert_eq!(
            recovered
                .primary_key_image(&order_102_key)
                .unwrap()
                .values(),
            &[
                Value::BigInt(102),
                Value::BigInt(1),
                Value::Decimal(Decimal::new(DecimalType::new(18, 2).unwrap(), order_102).unwrap()),
            ]
        );

        let AcceptResult::Accepted(update_token) =
            accept_source(&mut recovered, source, incarnation, 200, after_move)
                .await
                .unwrap()
        else {
            panic!("post-recovery source transaction was rejected")
        };
        recovered
            .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, update_token)
            .await
            .unwrap();
        check(&recovered, 2, after_move).await;
        assert_eq!(recovered.status().accepted_upper, Epoch(2));
        assert_eq!(recovered.status().published_upper, Epoch(2));
        assert_eq!(
            accept_source(&mut recovered, source, incarnation, 200, after_move)
                .await
                .unwrap(),
            AcceptResult::Accepted(update_token)
        );
        assert_eq!(recovered.status().accepted_upper, Epoch(2));
        assert_eq!(recovered.status().published_upper, Epoch(2));
        check(&recovered, 2, after_move).await;
        eprintln!(
            "W15 cold first update history={label} probed_key_images=3 accepted_source_transactions=2"
        );
    }

    assert_eq!(initial_outputs[0], initial_outputs[1]);
    assert_ne!(histories[0].3, histories[1].3);

    let (customer_a, order_a) = image_a.unwrap();
    let (customer_b, order_b) = image_b.unwrap();
    let (customer_update_a, order_update_a) = update_a.unwrap();
    let wrong_image = [(CUSTOMER, &customer_b), (ORDERS, &order_b)];
    let mut wrong_engine =
        JoinCountEngine::from_primary_key_image(&plan, runtime_limits.engine, &wrong_image)
            .unwrap();
    assert_eq!(customer_a, customer_b);
    assert_ne!(order_a, order_b);
    assert!(matches!(
        wrong_engine.apply(Epoch(1), &customer_update_a, &order_update_a),
        Err(EngineError::InvalidMultiplicity)
    ));
    assert_eq!(wrong_engine.epoch(), Epoch(1));
    let unchanged = rock_meta::ResultSnapshot {
        schema: plan.schema().clone(),
        rows: wrong_engine.current_results().unwrap(),
    };
    assert_eq!(observe_fused(&unchanged), initial_outputs[1]);
}

#[tokio::test]
async fn source_identity_replay_and_first_post_restart_update_are_exact() {
    let plan = bind(QUERY, &schemas());
    let snapshot = replay(&schemas(), SNAPSHOT);
    let move_a = replay(&schemas(), &format!("{SNAPSHOT}{MOVE}"));
    let move_back = replay(&schemas(), &format!("{SNAPSHOT}{MOVE}{MOVE_BACK}"));
    let a = &move_a[2];
    let b = &move_back[3];
    assert_eq!(b.expected, snapshot[0].expected);

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = rock_meta::ClientId(0x5352_4301);
    let incarnation = ClientGeneration(1);
    let mut runtime = open(&store, 1, 4, &plan, None).await;
    runtime
        .register_generation(source, incarnation)
        .await
        .unwrap();
    let mut unordered = snapshot[0].input.clone();
    unordered.identity.client = source;
    unordered.identity.generation = incarnation;
    unordered.fence = runtime.fence();
    unordered.source_transaction = Some(rock_meta::SourceTransactionIdentity {
        source,
        incarnation,
        commit_position: rock_meta::SourcePosition(100),
    });
    assert!(matches!(
        runtime.accept(unordered).await,
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::SourceIdentityRequiresOrderedAdmission)
    ));
    assert_eq!(runtime.status().accepted_upper, Epoch(0));
    for (sequence, cut) in snapshot.iter().take(1).enumerate() {
        let mut input = cut.input.clone();
        input.identity.sequence = Sequence(sequence as u64);
        input.fence = runtime.fence();
        let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
            panic!("direct seed transaction was rejected")
        };
        runtime
            .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, token)
            .await
            .unwrap();
    }
    assert_eq!(
        runtime
            .latest_source_transaction(source, incarnation)
            .await
            .unwrap(),
        None
    );

    let AcceptResult::Accepted(token_a) = accept_source(&mut runtime, source, incarnation, 100, a)
        .await
        .unwrap()
    else {
        panic!("source transaction A was rejected")
    };
    runtime
        .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, token_a)
        .await
        .unwrap();
    check(&runtime, token_a.position.0 + 1, a).await;
    assert_eq!(
        runtime
            .latest_source_transaction(source, incarnation)
            .await
            .unwrap()
            .unwrap()
            .commit_position,
        rock_meta::SourcePosition(100)
    );

    let AcceptResult::Accepted(token_b) = accept_source(&mut runtime, source, incarnation, 200, b)
        .await
        .unwrap()
    else {
        panic!("source transaction B was rejected")
    };
    runtime
        .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, token_b)
        .await
        .unwrap();
    check(&runtime, token_b.position.0 + 1, b).await;
    assert_eq!(
        runtime
            .latest_source_transaction(source, incarnation)
            .await
            .unwrap()
            .unwrap()
            .commit_position,
        rock_meta::SourcePosition(200)
    );
    let head = runtime.status().accepted_upper;
    assert!(matches!(
        accept_source(&mut runtime, source, incarnation, 100, b).await,
        Err(RuntimeError::Metadata(error)) if matches!(*error, DurableError::Admission(_))
    ));
    assert!(matches!(
        accept_source(&mut runtime, source, incarnation, 150, a).await,
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::SourcePositionOutOfOrder)
    ));
    assert_eq!(runtime.status().accepted_upper, head);
    drop(runtime);

    let mut recovered = open(&store, 2, 4, &plan, None).await;
    assert_eq!(
        recovered
            .latest_source_transaction(source, incarnation)
            .await
            .unwrap()
            .unwrap()
            .commit_position,
        rock_meta::SourcePosition(200)
    );
    let AcceptResult::Accepted(replayed_a) =
        accept_source(&mut recovered, source, incarnation, 100, a)
            .await
            .unwrap()
    else {
        panic!("replayed source transaction A was rejected")
    };
    assert_eq!(replayed_a, token_a);
    let AcceptResult::Accepted(replayed_b) =
        accept_source(&mut recovered, source, incarnation, 200, b)
            .await
            .unwrap()
    else {
        panic!("replayed source transaction B was rejected")
    };
    assert_eq!(replayed_b, token_b);
    assert_eq!(
        recovered.status().accepted_upper,
        token_b.position.checked_next().unwrap()
    );
    assert_eq!(
        recovered.status().published_upper,
        token_b.position.checked_next().unwrap()
    );

    let AcceptResult::Accepted(token_c) =
        accept_source(&mut recovered, source, incarnation, 300, a)
            .await
            .unwrap()
    else {
        panic!("later identical source transaction C was rejected")
    };
    assert_ne!(token_c.identity, token_a.identity);
    assert_ne!(token_c.position, token_a.position);
    assert_eq!(recovered.status().accepted_upper, Epoch(4));
    assert_eq!(
        recovered
            .latest_source_transaction(source, incarnation)
            .await
            .unwrap()
            .unwrap()
            .commit_position,
        rock_meta::SourcePosition(300)
    );
    recovered
        .wait_for_view_publication(FUSED_GROUP, FUSED_VIEW, token_c)
        .await
        .unwrap();
    check(&recovered, token_c.position.0 + 1, a).await;

    let before_limit = recovered.status();
    let at_limit = accept_source(&mut recovered, source, incarnation, 400, b).await;
    assert!(
        matches!(
            &at_limit,
            Err(RuntimeError::Metadata(error))
                if matches!(**error, DurableError::ResourceLimit)
        ),
        "source admission at cap returned {at_limit:?}"
    );
    assert!(matches!(
        accept_source(&mut recovered, source, incarnation, 400, b).await,
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::ResourceLimit)
    ));
    assert_eq!(recovered.status(), before_limit);
    assert_eq!(
        recovered
            .latest_source_transaction(source, incarnation)
            .await
            .unwrap()
            .unwrap()
            .commit_position,
        rock_meta::SourcePosition(300)
    );
    check(&recovered, token_c.position.0 + 1, a).await;
    drop(recovered);

    let mut capped = open(&store, 3, 4, &plan, None).await;
    assert_eq!(capped.status().accepted_upper, Epoch(4));
    assert_eq!(capped.status().published_upper, Epoch(4));
    assert_eq!(
        accept_source(&mut capped, source, incarnation, 300, a)
            .await
            .unwrap(),
        AcceptResult::Accepted(token_c)
    );
    assert!(matches!(
        accept_source(&mut capped, source, incarnation, 400, b).await,
        Err(RuntimeError::Metadata(error))
            if matches!(*error, DurableError::ResourceLimit)
    ));
    assert_eq!(capped.status().accepted_upper, Epoch(4));
    assert_eq!(capped.status().published_upper, Epoch(4));
    check(&capped, token_c.position.0 + 1, a).await;
}

#[tokio::test]
async fn two_private_views_recover_one_cut_but_only_regions_move() {
    let region = bind(QUERY, &schemas());
    let customer = bind(&QUERY.replace("c.region", "c.customer_id"), &schemas());
    for swap in [false, true] {
        let log = prefix(swap) + MOVE;
        let cuts = replay(&schemas(), &log);
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut runtime = open(&store, 1, 4, &region, Some(&customer)).await;
        publish(&mut runtime, &cuts[0], 0).await;
        publish(&mut runtime, &cuts[1], 1).await;
        drop(runtime);
        let mut runtime = open(&store, 2, 4, &region, Some(&customer)).await;
        check(&runtime, 2, &cuts[1]).await;
        publish(&mut runtime, &cuts[2], 2).await;
        let work = runtime.last_apply_work_for_group(FUSED_GROUP).unwrap();
        eprintln!("W2 private engines swap={swap} move_engine_work={work}");
        for upper in [1, 2, 3] {
            let pin = runtime
                .pin_view_cut(FUSED_GROUP, BY_CUSTOMER, Epoch(upper))
                .unwrap();
            let regional = runtime
                .pin_view_cut(FUSED_GROUP, FUSED_VIEW, Epoch(upper))
                .unwrap();
            assert_eq!(pin.publication().id, regional.publication().id);
            let snapshot = pin.read().await.unwrap();
            let mut actual = BTreeMap::new();
            for (row, weight) in &snapshot.rows {
                assert_eq!(*weight, 1);
                let values = row.values();
                let [Value::BigInt(id), Value::BigInt(n), Value::Numeric(sum)] = values else {
                    panic!("unexpected customer result")
                };
                assert_eq!(sum.scale(), 2);
                let cents: i64 = sum.try_coefficient().unwrap().to_string().parse().unwrap();
                assert!(actual.insert(*id, (*n, cents)).is_none());
            }
            let (one, two) = match (upper, swap) {
                (1, _) => (3000, 700),
                (_, false) => (3500, 400),
                (_, true) => (1400, 2500),
            };
            assert_eq!(actual, BTreeMap::from([(1, (2, one)), (2, (1, two))]));
        }
    }
}

#[tokio::test]
async fn hot_move_and_control_have_equal_population_and_output_size() {
    use std::fmt::Write;

    let plan = bind(QUERY, &schemas());
    for customer in [1, 2] {
        let mut log = prefix(false);
        log.push_str(MOVE);
        for id in 201..217 {
            writeln!(log, "1,order,1,{id},{customer},100").unwrap();
            writeln!(log, "3,order,-1,{id},{customer},100").unwrap();
        }
        let cuts = replay(&schemas(), &log);
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut runtime = open(&store, 1, 4, &plan, None).await;
        for (index, cut) in cuts.iter().enumerate() {
            publish(&mut runtime, cut, index as u64).await;
            if index == 2 {
                let work = runtime.last_apply_work();
                assert!(work > 0);
                eprintln!("W7 first-order extra_orders_for={customer} move_engine_work={work}");
            }
        }
        assert_eq!(cuts[1].expected["South"], (19, 5500));
        let north = if customer == 1 { (18, 5100) } else { (2, 3500) };
        assert_eq!(cuts[2].expected["North"], north);
        assert_eq!(cuts[3].expected["North"], (2, 3500));
        assert_eq!(cuts[3].expected["South"], (1, 400));
    }
}

// The PostgreSQL lane supplies committed OLD/NEW images in fixture format.
// Sequence is the transaction ordinal in this single-writer capture, never a WAL LSN.
#[tokio::test]
#[ignore = "run via scripts/check-postgres.py with disposable PostgreSQL"]
async fn postgres_repeated_changes() {
    let log = std::env::var("ROCKSTREAM_W5_IMAGES").unwrap();
    assert!(log.len() <= 2048);
    let cuts = replay(&schemas(), &log);
    let golden = fixture(&schemas());
    for (epoch, cut) in cuts.iter().enumerate() {
        assert_eq!(cut.expected, golden[epoch % 2].expected);
        assert_eq!(cut.input.changes.len(), if epoch == 0 { 5 } else { 4 });
    }
    assert_eq!(cuts[0].input.changes, golden[0].input.changes);
    assert_eq!(cuts[1].input.changes, golden[1].input.changes);
    assert_eq!(cuts[3].input.changes, cuts[1].input.changes);

    let plan = bind(QUERY, &schemas());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut runtime = open(&store, 1, 4, &plan, None).await;
    publish(&mut runtime, &cuts[0], 0).await;
    let a = accept(&mut runtime, &cuts[1], 1).await;
    assert_eq!(runtime.status().published_upper, Epoch(1));
    drop(runtime);
    let mut runtime = open(&store, 2, 4, &plan, None).await;
    check(&runtime, 2, &cuts[1]).await;
    assert_eq!(accept(&mut runtime, &cuts[1], 1).await, a);
    publish(&mut runtime, &cuts[2], 2).await;
    // A's preimages match again. Its replay must not become C.
    let before = runtime.status();
    assert_eq!(accept(&mut runtime, &cuts[1], 1).await, a);
    assert_eq!(runtime.status(), before);
    assert_eq!(before.accepted_upper, Epoch(3));
    let c = accept(&mut runtime, &cuts[3], 3).await;
    assert_eq!(c.digest, a.digest);
    assert_ne!(c.identity, a.identity);
    assert_eq!(runtime.status().accepted_upper, Epoch(4));
    assert_eq!(runtime.status().published_upper, Epoch(3));
    drop(runtime);
    let runtime = open(&store, 3, 4, &plan, None).await;
    assert_eq!(runtime.status().published_upper, Epoch(4));
    for (index, cut) in cuts.iter().enumerate() {
        check(&runtime, index as u64 + 1, cut).await;
        let token = runtime
            .write_token_for_identity(cut.input.identity)
            .unwrap()
            .unwrap();
        assert_eq!(token.position, Epoch(index as u64));
    }
    println!("W5 verified four committed cuts and replay");
}
