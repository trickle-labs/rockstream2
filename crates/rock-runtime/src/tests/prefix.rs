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
        let (left, right) =
            source_changes(&input, &schemas, engine.sources(), limits.input_rows).unwrap();
        assert_eq!(engine.result_row_count(), before);
        engine.apply(Epoch(0), &left, &right).unwrap();
        assert_eq!(engine.result_row_count(), after);
        if before == 0 && after == 1 {
            let count = Row::new(plan.schema(), vec![Value::BigInt(1)]).unwrap();
            assert_eq!(engine.current_results().unwrap(), [(count, 2)]);
        }
        engine.apply(Epoch(1), &Vec::new(), &Vec::new()).unwrap();
        assert_eq!(engine.result_row_count(), after);
    }
}
