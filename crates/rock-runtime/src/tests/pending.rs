//! M2 conformance at the metadata / SlateDB boundary. The checked-in projection
//! keeps ordinary Rust tests independent of Node and the symbolic checker.
use super::*;

const TRACES: &str = include_str!("../../../../models/g2/pending.traces");

fn proposal(
    previous: Option<&Publication>,
    owner: u64,
    staging: u64,
    bytes: &[u8],
    schema_digest: [u8; 32],
) -> Publication {
    let parent = previous.map(|p| p.id);
    let upper = previous.map_or(Epoch(0), |p| p.upper.checked_next().unwrap());
    let plan_digest = [20; 32];
    let digest = Sha256::digest(bytes).into();
    Publication {
        id: publication_id(
            scope(),
            owner,
            upper,
            parent,
            plan_digest,
            schema_digest,
            digest,
        ),
        parent,
        upper,
        owner_generation: owner,
        staging_owner_generation: staging,
        plan_revision: 1,
        plan_digest,
        schema_revision: 1,
        schema_digest,
        snapshot_key: snapshot_key(scope(), staging, upper, plan_digest, schema_digest, digest),
        snapshot_bytes: bytes.len(),
        snapshot_digest: digest,
    }
}

fn reply(result: Result<(), DurableError>) -> &'static str {
    match result {
        Ok(()) => "ok",
        Err(DurableError::Fenced) => "fenced",
        Err(DurableError::Conflict) => "conflict",
        Err(DurableError::Corrupt) => "corrupt",
        Err(DurableError::OutcomeUnknown) => "unknown",
        Err(error) => panic!("unexpected metadata error: {error:?}"),
    }
}

#[tokio::test]
async fn replay_pending_publication() {
    let traces: Vec<_> = TRACES.split("# ").skip(1).collect();
    assert_eq!(traces.len(), 9);
    for trace in traces {
        replay(trace).await;
    }
}

pub(super) async fn write_stage(db: &Db, key: &str, data: &[u8]) {
    let mut batch = WriteBatch::new();
    batch.put(key, data);
    db.write(batch)
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
}

async fn replay(trace: &str) {
    let mut lines = trace.lines();
    let name = lines.next().unwrap();
    assert_eq!(lines.next(), Some("open ok 0 1 0 0 0 0 0 0 0 0"));
    let root = Path::from("metadata/root");
    let store = Arc::new(DropRootResponseStore {
        inner: Arc::new(InMemory::new()),
        root: root.to_string(),
        armed: AtomicBool::new(false),
        skip_root_puts: AtomicUsize::new(0),
        fail_reconcile_read: trace.contains("blind"),
        fail_next_root_read: AtomicBool::new(false),
        metrics: Arc::new(StoreMetrics::default()),
    });
    let (limits, _) = runtime_limits();
    let (plan, schemas) = plans();
    let schema = encode_result_snapshot(plan.schema(), &[], limits.max_segment_bytes).unwrap();
    let bytes =
        rock_meta::encode_result_delta(plan.schema(), &[], limits.max_segment_bytes).unwrap();
    let mut corrupt = bytes.clone();
    corrupt[0] ^= 1;
    let candidate = |previous: Option<&Publication>, owner, staging| {
        proposal(
            previous,
            owner,
            staging,
            &bytes,
            Sha256::digest(&schema).into(),
        )
    };
    let db = Db::builder("g2/staging", store.clone())
        .build()
        .await
        .unwrap();
    let open = |generation| {
        DurableAdmission::open(
            store.clone(),
            root.clone(),
            scope(),
            fence(generation),
            limits,
        )
    };
    let mut current = open(1).await.unwrap();
    assert_eq!(current.revision(), 0);
    assert!(current.publications().is_empty());
    let mut old = None;
    let mut prepared = candidate(None, 1, 1);
    let mut history: Vec<Publication> = Vec::new();
    let mut last_id = 0;
    let mut last_parent = 0;
    let mut accepted = 0usize;
    for line in lines {
        let mut fields = line.split_whitespace();
        let op = fields.next().unwrap();
        let expected = fields.next().unwrap();
        let [
            revision,
            owner,
            pending,
            staged,
            publisher,
            key,
            effects,
            input,
            head,
            parent,
        ]: [u64; 10] = std::array::from_fn(|_| fields.next().unwrap().parse().unwrap());
        assert!(fields.next().is_none());
        let generation = current.fence().owner_generation;
        let fresh = candidate(history.last(), generation, generation);
        if matches!(
            op,
            "loseReserve" | "losePublish" | "blindReserve" | "blindPublish"
        ) {
            store.armed.store(true, Ordering::Release);
        }
        let result = match op {
            "reserve" | "loseReserve" | "blindReserve" | "reuse" => current
                .reserve_publication(&fresh)
                .await
                .map(|(path, stage)| {
                    assert_eq!(stage, pending, "{name}: {line}");
                    prepared = candidate(history.last(), generation, stage);
                    assert_eq!(path, prepared.snapshot_key, "{name}: {line}");
                }),
            "accept" => {
                if accepted == 0 {
                    current
                        .register_generation(CLIENT, GENERATION)
                        .await
                        .unwrap();
                }
                let transaction = fixture(fence(generation), &schemas)[accepted].input.clone();
                let position = Epoch(u64::try_from(accepted).unwrap());
                accepted = accepted.checked_add(1).unwrap();
                current.accept(transaction).await.map(|result| {
                    assert_eq!(result, Outcome::Accepted { position });
                })
            }
            "mismatch" => {
                let other = proposal(
                    history.last(),
                    generation,
                    generation,
                    &schema,
                    fresh.schema_digest,
                );
                current.reserve_publication(&other).await.map(|_| ())
            }
            "stage" | "corrupt" => {
                let data = if op == "stage" { &bytes } else { &corrupt };
                write_stage(&db, &prepared.snapshot_key, data).await;
                Ok(())
            }
            "reopen" => {
                let next = open(generation.checked_add(1).unwrap()).await.unwrap();
                old = Some(std::mem::replace(&mut current, next));
                Ok(())
            }
            "publish" | "losePublish" | "blindPublish" | "retry" | "wrongKey" | "wrongParent"
            | "retryFirst" => {
                // Submit through the actual stale handle, including its cached
                // root version. A retry uses the new handle and the old ID.
                let handle = if op == "publish" && prepared.owner_generation != generation {
                    old.as_mut().unwrap()
                } else {
                    &mut current
                };
                let request = if op == "retryFirst" {
                    history[0].clone()
                } else if op == "wrongKey" {
                    // Even identical durable bytes under an unreserved key
                    // cannot authorize replacing the pending descriptor.
                    assert_ne!(fresh.snapshot_key, prepared.snapshot_key);
                    write_stage(&db, &fresh.snapshot_key, &bytes).await;
                    fresh
                } else {
                    prepared.clone()
                };
                let expected_parent = if op == "wrongParent" {
                    assert!(request.parent.is_some());
                    None
                } else {
                    request.parent
                };
                handle
                    .publish_cut(&db, expected_parent, request.clone())
                    .await
                    .map(|receipt| {
                        assert_eq!(receipt, request, "{name}: {line}");
                    })
            }
            "blocked" => current.reserve_publication(&fresh).await.map(|_| ()),
            _ => panic!("unknown action: {line}"),
        };
        assert_eq!(reply(result), expected, "{name}: {line}");
        assert!(
            !store.armed.load(Ordering::Acquire),
            "lost PUT did not fire: {line}"
        );
        assert!(
            !store.fail_next_root_read.load(Ordering::Acquire),
            "read fault did not fire: {line}"
        );

        // Observe the selected root independently, even if the handle is poisoned.
        let observed = DurableAdmission::read_publication_group_snapshot(
            store.clone(),
            root.clone(),
            scope(),
            limits,
            rock_meta::default_publication_group(scope()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (observed.revision, observed.fence),
            (revision, fence(owner)),
            "{name}: {line}"
        );
        assert_eq!(observed.input_head, Epoch(input), "{name}: {line}");
        if head != last_id {
            assert_eq!(parent, last_id, "{name}: {line}");
            assert_eq!(head, revision);
            last_parent = last_id;
            last_id = head;
            history.push(candidate(history.last(), publisher, key));
        }
        assert_eq!(last_parent, parent);
        assert_eq!(history.len(), usize::try_from(effects).unwrap());
        assert_eq!(observed.publications, history, "{name}: {line}");
        for retained in &history {
            let data = db
                .get(retained.snapshot_key.as_str())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(data.as_ref(), bytes.as_slice(), "{name}: {line}");
        }
        if pending == 0 {
            assert_eq!(staged, 1);
            continue;
        }
        let path = candidate(history.last(), owner, pending).snapshot_key;
        let value = db.get(path.as_str()).await.unwrap();
        let data = match staged {
            0 => None,
            1 => Some(bytes.as_slice()),
            2 => Some(corrupt.as_slice()),
            _ => panic!("invalid stage: {line}"),
        };
        assert_eq!(value.as_deref(), data, "{name}: {line}");
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn reconcile_pending_delta_before_rejecting_oversized_cut() {
    enum Pending {
        Matching,
        Different,
        Damaged,
    }
    let (plan, schemas) = plans();
    let (durable, limits) = runtime_limits();
    for pending in [Pending::Matching, Pending::Different, Pending::Damaged] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let open = |owner, output_rows| {
            let mut profile = limits;
            profile.engine.output_rows = output_rows;
            DurableJoinCount::open(
                store.clone(),
                Path::from("metadata/root"),
                scope(),
                fence(owner),
                durable,
                profile,
                schemas.clone(),
                &plan,
            )
        };
        let group = PublicationGroupId(scope().stream);
        let mut runtime = open(1, 2).await.unwrap();
        runtime
            .register_generation(CLIENT, GENERATION)
            .await
            .unwrap();
        let (mut input, _, _) = unrelated_populated_groups(fence(1), &schemas, 2);
        let [c0, c1, o0, o1]: [_; 4] = input.changes.try_into().unwrap();
        input.changes = vec![c0, o0];
        let AcceptResult::Accepted(token) = runtime.accept(input.clone()).await.unwrap() else {
            panic!("valid input rejected")
        };
        runtime.wait_for_publication(token).await.unwrap();

        input.identity.sequence = Sequence(2);
        input.changes = vec![c1, o1];
        let receipt = runtime
            .admission
            .accept_with_receipt(input.clone())
            .await
            .unwrap();
        assert_eq!(receipt.outcome, Outcome::Accepted { position: Epoch(1) });
        if matches!(pending, Pending::Different) {
            // Simulate a pending descriptor for a different delta at the same cut.
            input.changes.clear();
        }
        runtime.apply_input(group, Epoch(1), &input).unwrap();
        let staged = runtime.stage_snapshot(group, Epoch(2)).await.unwrap();
        if matches!(pending, Pending::Damaged) {
            write_stage(
                &runtime.views[&group].db,
                &staged.snapshot_key,
                b"different",
            )
            .await;
        }
        drop(runtime);

        let recovered = open(2, 1).await;
        match pending {
            Pending::Matching => {
                let runtime = recovered.unwrap();
                let status = runtime.status();
                assert_eq!(status.published_upper, Epoch(1));
                assert_eq!(
                    status.quarantine.unwrap().code,
                    QuarantineCode::ResourceLimit
                );
                assert_eq!(
                    observed(&runtime.pin_cut(Epoch(1)).unwrap().read().await.unwrap()),
                    BTreeMap::from([("unrelated-0".to_owned(), (1, "1.00".to_owned()))])
                );
                assert!(matches!(
                    runtime.pin_cut(Epoch(2)),
                    Err(RuntimeError::WrongToken)
                ));
            }
            Pending::Different => assert!(
                matches!(recovered, Err(RuntimeError::Metadata(e)) if matches!(*e, DurableError::Conflict))
            ),
            Pending::Damaged => assert!(matches!(recovered, Err(RuntimeError::Corrupt))),
        }
    }
}
