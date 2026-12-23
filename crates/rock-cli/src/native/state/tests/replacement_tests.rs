use super::*;

const BOOT: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";
const BUCKET: &str = "test-store";

fn request(state: &State, epoch: u64) -> Request {
    Request {
        installation: BUCKET.into(),
        parent: state.source.clone(),
        cut: state.cut,
        epoch,
        operation: format!("{epoch:016x}{epoch:032x}"),
    }
}

fn source(req: &Request, seed: u64) -> String {
    format!(
        "ms110:2:13:1:postgres:2:wfpub:3:4:5:wfslot_{}:{seed}",
        req.operation
    )
}

#[test]
fn replacement_counts_candidate_writes_and_retired_keys_against_one_batch_cap() -> Outcome<()> {
    let binding = Binding::initial(BOOT)?;
    let mut binding_value = serde_json::to_value(&binding)?;
    binding_value["gaps"] = json!([{
        "request": request(&State::new(BOOT.into()), 1),
        "sequence": 0,
        "mapping": 1,
        "reason": "missing",
        "seed": 1
    }]);
    let selected_binding: Binding = serde_json::from_value(binding_value)?;
    let mut prior = State::new(BOOT.into());
    prior.binding = Some(binding.clone());
    for id in 0..MAX_ROWS {
        prior
            .images
            .insert(key(b'C', id as i64), Row::C(id as i64, "N".into()));
        prior.sales.insert(format!("R{id}"), (1, "1.00".into()));
        prior.paired.insert(id as i64, (1, 100));
    }
    let candidate = |binding: Binding| {
        let mut state = State::new(BOOT.into());
        state.binding = Some(binding);
        state
    };
    let mut counters = crate::native::counters::Counters::default();
    for candidate_rows in [2, 3] {
        let mut next = candidate(selected_binding.clone());
        let mut batch = WriteBatch::new();
        let mut rows = 0;
        for id in 0..candidate_rows {
            count_batch_row(&mut rows)?;
            batch.put(format!("candidate-{id}"), b"x");
        }
        next.finish_replacement(&prior, &mut batch, &mut counters, &mut rows)?;
        assert_eq!(rows, candidate_rows + 3 * MAX_ROWS);
        assert!(rows <= MAX_COMMIT_ROWS);
    }

    let mut next = candidate(selected_binding);
    let mut batch = WriteBatch::new();
    let mut rows = 0;
    for id in 0..4 {
        count_batch_row(&mut rows)?;
        batch.put(format!("candidate-{id}"), b"x");
    }
    assert_eq!(rows, 4);
    assert_eq!(
        next.finish_replacement(&prior, &mut batch, &mut counters, &mut rows)
            .unwrap_err()
            .to_string(),
        "batch row bound"
    );
    assert_eq!(rows, MAX_COMMIT_ROWS);
    Ok(())
}

fn snapshot(lsn: u64, rows: Vec<Row>) -> Tx {
    Tx {
        xid: 0,
        lsn: SourceEnd(lsn),
        changes: rows.into_iter().map(insert).collect(),
        bytes: 0,
    }
}

async fn save(db: &Db, mut batch: WriteBatch, writer: u64) -> Outcome<()> {
    batch.put(
        b"owner",
        crate::native::recovery_tail::owner_value(
            &format!("ms110-v3/{BUCKET}"),
            writer,
            crate::native::recovery_tail::Continuation::Normal,
            0,
        ),
    );
    db.write(batch).await?.await_durable().await?;
    Ok(())
}

async fn save_work(db: &Db, mut batch: WriteBatch, owner: Option<(&str, u64)>) -> Outcome<()> {
    if let Some((path, writer)) = owner {
        batch.put(
            b"owner",
            crate::native::recovery_tail::owner_value(
                path,
                writer,
                crate::native::recovery_tail::Continuation::Normal,
                0,
            ),
        );
    }
    db.write(batch).await?.await_durable().await?;
    Ok(())
}

#[tokio::test]
async fn replacement_rebuilds_hidden_support_and_preserves_original_frozen_sources() -> Outcome<()>
{
    let store = Arc::new(InMemory::new());
    let db = Db::open("replacements", store.clone()).await?;
    let (plan, schemas) = w1g_profile()?;
    let kernel = || {
        let mut engine = fresh(&plan, &schemas);
        engine.filtered = Some(JoinCountEngine::new(&plan, LIMITS).unwrap());
        engine
    };
    let mut engine = kernel();
    let mut a = State::new_overlap(BOOT.into(), 5);
    let boot = snapshot(1, vec![Row::C(1, "North".into()), Row::O(7, 1, 50)]);
    save(&db, a.apply(&mut engine, &boot)?, 1).await?;
    let mut failure = transaction(9, vec![update(Row::O(7, 1, 50), Row::O(7, 1, 12000))]);
    failure.changes[0].note = Some((None, None));
    save(&db, a.apply_bound(&mut engine, &failure, BOOT, 2)?, 1).await?;
    assert_eq!(a.mapping_version(), 2);
    assert_eq!(a.read("r3 stale")["rows"], json!([["North", "50"]]));
    assert_eq!(a.read("orders stale")["rows"], json!([[7, 50, 50]]));
    let req = request(&a, 1);
    // A discarded operation cannot name another snapshot after inspection.
    let mut rebound = req.clone();
    rebound.epoch = 2;
    assert!(a.validate_request(&rebound, BUCKET, 2).is_err());
    let id = source(&req, 1);
    let seed = snapshot(1, vec![Row::O(8, 2, -25)]);
    // A reused hydrated engine or a schema rollback must leave A untouched.
    assert!(
        a.replacement(&mut engine, req.clone(), "missing", id.clone(), &seed)
            .is_err()
    );
    drop(engine);
    assert!(
        a.replacement(
            &mut kernel(),
            req.clone(),
            "missing",
            id.replace("ms110:2", "ms110:1"),
            &seed
        )
        .is_err()
    );
    let mut engine = kernel();
    let (mut b, batch) = a.replacement(&mut engine, req.clone(), "missing", id.clone(), &seed)?;
    assert!(b.replacement_seed() && b.matches_parent(&a, BUCKET, 2));
    assert!(!b.matches_parent(&a, BUCKET, 3));
    assert!(!b.matches_parent(&a, "other", 2));
    assert!(!b.matches_parent(&State::new(BOOT.into()), BUCKET, 2));
    for key in ["r3", "orders"] {
        let mut value = serde_json::to_value(&b)?;
        value["binding"][key] = serde_json::Value::Null;
        let changed: State = serde_json::from_value(value)?;
        assert!(!changed.matches_parent(&a, BUCKET, 2));
    }
    assert_eq!(b.binding_source(), Some(id.as_str()));
    assert_eq!(b.read("sales")["rows"], json!([]));
    assert_eq!(b.lineage()["images"], json!([{"O":[8,2,-25]}]));
    assert_eq!(b.lineage()["receipt"], json!([1, 0, seed.changes]));
    assert!(b.apply_bound(&mut engine, &seed, &id, 2).is_err());
    assert!(b.selected(&req)?);
    let mut conflict = req.clone();
    conflict.epoch += 1;
    assert!(b.selected(&conflict).is_err());
    save(&db, batch, 2).await?;
    drop(engine);
    db.close().await?;

    let db = Db::open("replacements", store).await?;
    let mut engine = kernel();
    let mut cold = State::restore_overlap(&db, &mut engine, 5).await?;
    let c = transaction(9, vec![insert(Row::C(2, "South".into()))]);
    assert!(cold.apply_bound(&mut engine, &c, BOOT, 2).is_err());
    assert!(cold.apply_bound(&mut engine, &c, &id, 1).is_err());
    save(&db, cold.apply_bound(&mut engine, &c, &id, 2)?, 2).await?;
    assert_eq!(cold.read("sales")["rows"], json!([["South", 1, "-25"]]));
    assert_eq!(cold.read("r5")["rows"], json!([]));
    assert!(cold.apply_bound(&mut engine, &c, BOOT, 2).is_err());
    assert!(cold.apply_bound(&mut engine, &c, &id, 2)?.is_empty());
    assert!(cold.apply_bound(&mut engine, &failure, &id, 2).is_err());
    let mut d = transaction(10, vec![update(Row::O(8, 2, -25), Row::O(8, 2, 71))]);
    d.changes[0].note = Some((None, None));
    save(&db, cold.apply_bound(&mut engine, &d, &id, 2)?, 2).await?;
    assert!(cold.selected(&req)?);
    assert_eq!(cold.lineage()["gap"]["seed"], json!(1));
    assert_eq!(cold.read("r5")["rows"], json!([["South", "71"]]));
    drop(engine);
    let second = request(&cold, 2);
    let (_, batch) = cold.replacement(
        &mut kernel(),
        second.clone(),
        "wal_removed",
        source(&second, 20),
        &snapshot(20, vec![]),
    )?;
    save(&db, batch, 3).await?;
    let again = State::restore_overlap(&db, &mut kernel(), 5).await?;
    assert!(again.selected(&req).is_err());
    assert!(again.selected(&second)?);
    assert!(again.matches_parent(&cold, BUCKET, 3));
    let mut history = serde_json::to_value(&again)?;
    history["binding"]["gaps"][0]["reason"] = json!("wal_removed");
    let changed: State = serde_json::from_value(history)?;
    assert!(!changed.matches_parent(&cold, BUCKET, 3));
    for group in ["orders", "r3"] {
        assert_eq!(again.read(group), json!({"error":"quarantined"}));
        let stale = format!("{group} stale");
        assert_eq!(again.read(&stale), a.read(&stale));
    }
    assert_eq!(again.lineage()["images"], json!([]));
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn replacement_retires_obsolete_pairs_and_refuses_wrong_custody() -> Outcome<()> {
    let db = Db::open("replacement-owner", Arc::new(InMemory::new())).await?;
    let (plan, schemas) = w1g_profile()?;
    let kernel = || fresh(&plan, &schemas);
    let mut a = State::new(BOOT.into());
    save(
        &db,
        a.apply(&mut kernel(), &snapshot(1, vec![Row::O(1, 1, 21)]))?,
        3,
    )
    .await?;
    let req = request(&a, 3);
    let id = source(&req, 4);
    let seed = snapshot(4, vec![Row::O(8, 2, 72)]);
    assert!(a.validate_request(&req, BUCKET, 4).is_err());
    assert!(a.validate_request(&req, "foreign", 3).is_err());
    assert!(
        a.replacement(
            &mut kernel(),
            req.clone(),
            "missing",
            id.replace("wfpub:3", "wfpub:4"),
            &seed
        )
        .is_err()
    );
    let too_many = snapshot(
        4,
        (0..=i64::try_from(super::super::MAX_TX_CHANGES)?)
            .map(|id| Row::C(id, "Extra".into()))
            .collect(),
    );
    let error = a
        .replacement(&mut kernel(), req.clone(), "missing", id.clone(), &too_many)
        .err()
        .ok_or("accepted 33 replacement rows")?;
    assert_eq!(error.to_string(), "invalid replacement seed or engine");
    assert!(
        a.replacement(
            &mut kernel(),
            req.clone(),
            "missing",
            id.clone(),
            &snapshot(4, vec![Row::O(8, 2, 72); 2])
        )
        .is_err()
    );
    let unchanged = State::restore(&db, &mut kernel()).await?;
    assert_eq!(unchanged.lineage(), a.lineage());
    let (_, batch) = a.replacement(&mut kernel(), req.clone(), "idle_timeout", id, &seed)?;
    db.write(batch).await?.await_durable().await?;
    assert!(State::restore(&db, &mut kernel()).await.is_err());
    db.put(b"owner", b"ms110-v3/other:4:n")
        .await?
        .await_durable()
        .await?;
    assert!(State::restore(&db, &mut kernel()).await.is_err());
    save(&db, WriteBatch::new(), 4).await?;
    let b = State::restore(&db, &mut kernel()).await?;
    assert_eq!(b.read("orders")["rows"], json!([[8, 72, 72]]));
    let next = request(&b, 4);
    let failed_at = source(&next, 1);
    let (_, batch) = b.replacement(
        &mut kernel(),
        next,
        "missing",
        failed_at.clone(),
        &snapshot(1, vec![Row::O(9, 2, 10000)]),
    )?;
    save(&db, batch, 5).await?;
    let c = State::restore(&db, &mut kernel()).await?;
    let stale = c.read("orders stale");
    assert_eq!(stale["source"], b.source);
    assert_eq!(stale["failed_source"], failed_at);
    assert_eq!(stale["rows"], json!([[8, 72, 72]]));
    db.close().await?;
    Ok(())
}

#[test]
fn bounded_history_rejects_reused_operations_and_detached_predecessors() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let kernel = || fresh(&plan, &schemas);
    let seed = snapshot(1, vec![]);
    let mut state = State::new(BOOT.into());
    state.apply(&mut kernel(), &seed)?;
    let first = request(&state, 1);
    for epoch in 1..=128 {
        let req = request(&state, epoch);
        let child = source(&req, 1);
        let next = state.replacement(&mut kernel(), req, "missing", child, &seed);
        if epoch > 2 {
            let mut reused = request(&state, epoch);
            reused.operation.clone_from(&first.operation);
            assert!(state.validate_request(&reused, BUCKET, epoch).is_err());
        }
        match next {
            Ok((next, _)) => state = next,
            Err(error) => {
                assert_eq!(error.to_string(), "replacement history full");
                assert!(epoch > 2);
                let mut record = serde_json::to_value(&state)?;
                record["binding"]["gaps"][1]["request"]["parent"] = json!(BOOT);
                let mut invalid: State = serde_json::from_value(record)?;
                invalid.source = BOOT.into();
                assert!(
                    invalid
                        .restore_binding(Some(b"ms110-v3/test-store:200"))
                        .is_err()
                );
                return Ok(());
            }
        }
    }
    panic!("history must refuse growth");
}

#[test]
fn precharges_healthy_and_frozen_outputs_before_kernel_mutation() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut engine = fresh(&plan, &schemas);
    engine.filtered = Some(JoinCountEngine::new(&plan, LIMITS).unwrap());
    let mut state = State::new_overlap(BOOT.into(), 5);
    state.apply(&mut engine, &snapshot(1, vec![]))?;
    for id in 1..=80 {
        state.apply_bound(
            &mut engine,
            &transaction(
                id + 1,
                vec![
                    insert(Row::C(id as i64, id.to_string())),
                    insert(Row::O(id as i64, id as i64, 1)),
                ],
            ),
            BOOT,
            1,
        )?;
    }
    let overflow = transaction(82, vec![update(Row::O(1, 1, 1), Row::O(1, 1, 12000))]);
    state.apply_bound(&mut engine, &overflow, BOOT, 1)?;
    assert!(state.failed.is_some() && state.r3_failed());
    let request = request(&state, 1);
    let id = source(&request, 2);
    drop(engine);
    let mut next = fresh(&plan, &schemas);
    next.filtered = Some(JoinCountEngine::new(&plan, LIMITS).unwrap());
    let err = state
        .replacement(&mut next, request, "missing", id, &snapshot(2, vec![]))
        .err()
        .unwrap();
    assert_eq!(err.to_string(), "replacement map budget");
    assert_eq!(next.sales.epoch().0, 0);
    assert_eq!(next.filtered.unwrap().epoch().0, 0);
    Ok(())
}

#[tokio::test]
async fn replacement_keeps_initial_no_result_obligation() -> Outcome<()> {
    let db = Db::open("no-prior", Arc::new(InMemory::new())).await?;
    let (plan, schemas) = w1g_profile()?;
    let kernel = || {
        let mut engine = fresh(&plan, &schemas);
        engine.filtered = Some(JoinCountEngine::new(&plan, LIMITS).unwrap());
        engine
    };
    let mut a = State::new_overlap(BOOT.into(), 5);
    let seed = snapshot(
        1,
        vec![
            Row::C(1, "North".into()),
            Row::O(1, 1, 5000),
            Row::O(2, 1, 5000),
        ],
    );
    save(&db, a.apply(&mut kernel(), &seed)?, 1).await?;
    assert!(a.r3_failed() && a.failed.is_none());
    let req = request(&a, 1);
    let id = source(&req, 3);
    let (_, batch) = a.replacement(
        &mut kernel(),
        req,
        "missing",
        id.clone(),
        &snapshot(3, vec![]),
    )?;
    save(&db, batch, 2).await?;
    let b = State::restore_overlap(&db, &mut kernel(), 5).await?;
    assert_eq!(
        b.read("r3 stale"),
        json!({"error":"no prior result","failed":1,"error_code":"22003","source":BOOT})
    );
    assert_eq!(b.read("orders")["source"], id);
    assert_eq!(b.read("orders")["rows"], json!([]));
    db.close().await?;
    Ok(())
}

#[test]
fn equal_end_replay_must_match_mapping() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut engine = fresh(&plan, &schemas);
    let mut state = State::new(BOOT.into());
    state.apply(&mut engine, &snapshot(1, vec![]))?;
    let tx = transaction(2, vec![insert(Row::C(1, "North".into()))]);
    state.apply_bound(&mut engine, &tx, BOOT, 1)?;
    assert!(state.apply_bound(&mut engine, &tx, BOOT, 2).is_err());
    assert_eq!(state.mapping_version(), 1);
    assert!(state.apply_bound(&mut engine, &tx, BOOT, 1)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn note_receipt_survives_reopen_and_rejects_changed_images() -> Outcome<()> {
    let db = Db::open("note-receipt", Arc::new(InMemory::new())).await?;
    let (plan, schemas) = w1g_profile()?;
    let mut engine = fresh(&plan, &schemas);
    let mut state = State::new(BOOT.into());
    let order = Row::O(1, 1, 42);
    let seed = snapshot(1, vec![order.clone()]);
    save(&db, state.apply(&mut engine, &seed)?, 1).await?;
    let mut tx = transaction(2, vec![update(order.clone(), order)]);
    tx.changes[0].note = Some((None, Some("old".into())));
    save(&db, state.apply_bound(&mut engine, &tx, BOOT, 2)?, 1).await?;
    let mut engine = fresh(&plan, &schemas);
    let mut cold = State::restore(&db, &mut engine).await?;
    let before = cold.lineage();
    assert_eq!(before["receipt"][2][0]["note"], json!([null, "old"]));
    for changed in [
        None,
        Some((Some(String::new()), Some("old".into()))),
        Some((None, Some("new".into()))),
        Some((None, None)),
    ] {
        let mut conflict = tx.clone();
        conflict.changes[0].note = changed;
        assert!(cold.apply_bound(&mut engine, &conflict, BOOT, 2).is_err());
        assert_eq!(cold.lineage(), before);
    }
    assert!(cold.apply_bound(&mut engine, &tx, BOOT, 2)?.is_empty());
    tx.changes[0].note = Some((Some("a".repeat(8192)), Some("b".repeat(8193))));
    assert!(State::validate_notes(&tx.changes, true).is_err());
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn warm_and_cold_admit_the_same_last_rows_after_selection() -> Outcome<()> {
    use crate::native::MS110_LIMITS;
    let store = Arc::new(InMemory::new());
    let db = Db::open("capacity", store.clone()).await?;
    let (plan, schemas) = w1g_profile()?;
    let kernel = || Engine {
        sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: crate::native::counters::Counters::default(),
    };
    let mut a = State::new_overlap(BOOT.into(), 5);
    save(&db, a.apply(&mut kernel(), &snapshot(1, vec![]))?, 1).await?;
    let req = request(&a, 1);
    let id = source(&req, 2);
    let mut hot = kernel();
    let (mut b, batch) =
        a.replacement(&mut hot, req, "missing", id.clone(), &snapshot(2, vec![]))?;
    save(&db, batch, 2).await?;
    let rows = |start: u64, n: u64| {
        transaction(
            start + 3,
            (start..start + n)
                .map(|i| insert(Row::C(i as i64, "East".into())))
                .collect(),
        )
    };
    for start in (0..248).step_by(8) {
        save(&db, b.apply_bound(&mut hot, &rows(start, 8), &id, 2)?, 2).await?;
    }
    let mut cold = kernel();
    let mut restored = State::restore_overlap(&db, &mut cold, 5).await?;
    let batch = b.apply_bound(&mut hot, &rows(248, 8), &id, 2)?;
    assert_eq!(b.images.len(), MAX_ROWS);
    save(&db, batch, 2).await?;
    restored.apply_bound(&mut cold, &rows(248, 8), &id, 2)?;
    assert_eq!(restored.images.len(), MAX_ROWS);
    assert!(
        restored
            .apply_bound(&mut cold, &rows(256, 1), &id, 2)
            .is_err()
    );
    let tx = transaction(
        252,
        vec![
            insert(Row::C(999, "South".into())),
            Change {
                note: None,
                old: Some(Row::C(0, "East".into())),
                new: None,
            },
        ],
    );
    let batch = b.apply_bound(&mut hot, &tx, &id, 2)?;
    assert_eq!(b.images.len(), MAX_ROWS);
    save(&db, batch, 2).await?;
    drop(restored);
    drop(b);
    drop(hot);
    db.close().await?;

    let db = Db::open("capacity", store.clone()).await?;
    let mut verified = kernel();
    let mut cold_after = State::restore_overlap(&db, &mut verified, 5).await?;
    assert_eq!(cold_after.images.len(), MAX_ROWS);
    assert_eq!(
        cold_after.images.get(&Row::C(999, "South".into()).key()),
        Some(&Row::C(999, "South".into()))
    );
    assert!(
        !cold_after
            .images
            .contains_key(&Row::C(0, "East".into()).key())
    );
    let next = transaction(
        253,
        vec![update(
            Row::C(999, "South".into()),
            Row::C(999, "West".into()),
        )],
    );
    save(
        &db,
        cold_after.apply_bound(&mut verified, &next, &id, 2)?,
        2,
    )
    .await?;
    assert_eq!(
        cold_after.images.get(&Row::C(999, "West".into()).key()),
        Some(&Row::C(999, "West".into()))
    );
    drop(cold_after);
    drop(verified);
    db.close().await?;

    let db = Db::open("capacity", store).await?;
    let final_state = State::restore_overlap(&db, &mut kernel(), 5).await?;
    assert_eq!(final_state.images.len(), MAX_ROWS);
    assert_eq!(
        final_state.images.get(&Row::C(999, "West".into()).key()),
        Some(&Row::C(999, "West".into()))
    );
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn replacement_256_row_restore_and_32_row_seed_preserve_frozen_results() -> Outcome<()> {
    for mode in [1, 2, 5] {
        replacement_256_row_restore_and_32_row_seed_preserve_frozen_results_in_mode(mode).await?;
    }
    Ok(())
}

async fn replacement_256_row_restore_and_32_row_seed_preserve_frozen_results_in_mode(
    mode: u8,
) -> Outcome<()> {
    use crate::native::MS110_LIMITS;
    let path = format!("ms110-v3/replacement-work-{mode}");
    let store = Arc::new(InMemory::new());
    let db = Db::open(path.clone(), store.clone()).await?;
    let (plan, schemas) = w1g_profile()?;
    let kernel = || Engine {
        sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
        filtered: (mode == 5).then(|| JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Default::default(),
    };
    let mut prior = State::new_overlap(BOOT.into(), mode);
    let mut before = kernel();
    let initial = snapshot(1, vec![Row::C(1, "North".into()), Row::O(101, 1, 1000)]);
    save_work(&db, prior.apply(&mut before, &initial)?, Some((&path, 1))).await?;
    for (lsn, start) in (2u64..).zip((2..=255).step_by(32)) {
        let changes = (start..=(start + 31).min(255))
            .map(|id| insert(Row::C(id as i64, "Extra".into())))
            .collect();
        let tx = transaction(lsn, changes);
        save_work(&db, prior.apply_bound(&mut before, &tx, BOOT, 1)?, None).await?;
    }
    assert_eq!(prior.images.len(), 256);
    let overflow = transaction(
        10,
        vec![update(Row::O(101, 1, 1000), Row::O(101, 1, 10000))],
    );
    save_work(
        &db,
        prior.apply_bound(&mut before, &overflow, BOOT, 1)?,
        None,
    )
    .await?;
    assert!(prior.failed.is_some());
    let frozen_orders = prior.read("orders stale");
    let frozen_r3 = (mode == 5).then(|| prior.read("r3 stale"));
    let expected = prior.lineage();
    let mut req = request(&prior, 1);
    req.installation = path.strip_prefix("ms110-v3/").unwrap().into();
    let id = source(&req, 2);
    let mut rows = vec![Row::C(1, "North".into()), Row::C(2, "South".into())];
    rows.extend((1001..=1026).map(|id| Row::C(id, "Extra".into())));
    rows.extend([
        Row::O(101, 1, 1000),
        Row::O(102, 1, -300),
        Row::O(103, 2, 700),
        Row::O(105, 9, -200),
    ]);
    assert_eq!(rows.len(), 32);
    let mut candidate_engine = kernel();
    candidate_engine.counters.begin_work();
    let manifest = db.manifest().clone();
    let tail = crate::native::recovery_tail::verify_with_work(
        store.clone(),
        &path,
        &manifest,
        &mut candidate_engine.counters,
    )
    .await?;
    assert!(tail.files <= 64);
    let verified_tail_work = candidate_engine.counters.work_spent();
    let restored =
        State::restore_overlap_for_request(&db, &mut candidate_engine, mode, &req).await?;
    let recovery_work = crate::native::LIMITS.work - candidate_engine.counters.work_limit();
    let init_work = candidate_engine.init_work()?;
    let mut counters = std::mem::take(&mut candidate_engine.counters);
    drop(candidate_engine);
    let mut candidate_engine =
        crate::native::construct_after_seed(&mut counters, init_work, || Ok(kernel()))?;
    if candidate_engine.take_init_work()? != init_work {
        return Err("engine initialization work changed".into());
    }
    candidate_engine.counters = counters;
    let (mut candidate, batch) = restored.replacement(
        &mut candidate_engine,
        req.clone(),
        "missing",
        id.clone(),
        &snapshot(2, rows),
    )?;
    assert_eq!(
        candidate.read("sales")["rows"],
        json!([["North", 2, "700"], ["South", 1, "700"]])
    );
    assert_eq!(candidate.read("orders stale"), frozen_orders);
    assert_eq!(candidate.read("orders"), json!({"error":"quarantined"}));
    if mode >= 2 {
        assert_eq!(
            candidate.read("r2")["rows"],
            json!([["North", 2], ["South", 1]])
        );
    }
    if mode == 5 {
        assert_eq!(candidate.read("r3"), json!({"error":"quarantined"}));
        assert_eq!(
            candidate.read("r3 stale"),
            frozen_r3.as_ref().unwrap().clone()
        );
        assert_eq!(
            candidate.read("r4")["rows"],
            json!([["North", 1], ["South", 1]])
        );
        assert_eq!(
            candidate.read("r5")["rows"],
            json!([["North", "1000"], ["South", "700"]])
        );
    }
    let total_work = crate::native::LIMITS.work - candidate_engine.counters.work_limit();
    assert!(total_work < crate::native::LIMITS.work);
    candidate_engine.counters.finish_activation();
    eprintln!(
        "256-row frozen cold recovery work={recovery_work}, verified tail work={verified_tail_work}, total replacement work={total_work}, counters={}",
        candidate_engine.counters.json()["replacement"]
    );
    assert!(recovery_work < crate::native::LIMITS.work);
    assert_eq!(prior.lineage(), expected);
    save_work(&db, batch, Some((&path, 2))).await?;
    let mut first = transaction(
        3,
        vec![
            insert(Row::C(2000, "Extra".into())),
            insert(Row::O(9999, 2000, 500)),
        ],
    );
    first.changes[1].note = Some((None, None));
    save_work(
        &db,
        candidate.apply_bound(&mut candidate_engine, &first, &id, 2)?,
        None,
    )
    .await?;
    assert_eq!(candidate.images.len(), 34);
    drop(candidate_engine);
    let mut retry_engine = kernel();
    let mut recovered =
        State::restore_overlap_for_request(&db, &mut retry_engine, mode, &req).await?;
    assert!(recovered.selected(&req)?);
    assert!(retry_engine.counters.json().get("replacement").is_none());
    assert_eq!(retry_engine.counters.work_limit(), usize::MAX);
    retry_engine.counters.finish_activation();
    let mut update = transaction(4, vec![update(Row::O(101, 1, 1000), Row::O(101, 1, 1500))]);
    update.changes[0].note = Some((None, None));
    save_work(
        &db,
        recovered.apply_bound(&mut retry_engine, &update, &id, 2)?,
        None,
    )
    .await?;
    assert_eq!(
        recovered.read("sales")["rows"],
        json!([
            ["Extra", 1, "500"],
            ["North", 2, "1200"],
            ["South", 1, "700"]
        ])
    );
    assert_eq!(recovered.read("orders stale"), frozen_orders);
    assert_eq!(recovered.read("orders"), json!({"error":"quarantined"}));
    if mode >= 2 {
        assert_eq!(
            recovered.read("r2")["rows"],
            json!([["Extra", 1], ["North", 2], ["South", 1]])
        );
    }
    if mode == 5 {
        assert_eq!(recovered.read("r3"), json!({"error":"quarantined"}));
        assert_eq!(
            recovered.read("r3 stale"),
            frozen_r3.as_ref().unwrap().clone()
        );
        assert_eq!(
            recovered.read("r4")["rows"],
            json!([["Extra", 1], ["North", 1], ["South", 1]])
        );
        assert_eq!(
            recovered.read("r5")["rows"],
            json!([["Extra", "500"], ["North", "1500"], ["South", "700"]])
        );
    }
    drop(retry_engine);
    let cold = State::restore_overlap(&db, &mut kernel(), mode).await?;
    assert_eq!(cold.lineage(), recovered.lineage());
    db.close().await?;
    Ok(())
}

#[test]
fn replacement_work_budget_is_shared_and_precharged_at_exact_boundary() -> Outcome<()> {
    use crate::native::{LIMITS, MS110_LIMITS, counters::MapCharge};
    let (plan, schemas) = w1g_profile()?;
    let kernel = || Engine {
        sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Default::default(),
    };
    let changes = vec![
        insert(Row::C(1, "North".into())),
        insert(Row::O(7, 1, 1000)),
    ];
    for filtered in [false, true] {
        let apply = |engine: &mut Engine<'_>| -> Outcome<()> {
            if filtered {
                engine.advance_filtered(&changes)?;
            } else {
                engine.advance(&changes)?;
            }
            Ok(())
        };
        let work = |engine: &Engine<'_>| {
            if filtered {
                engine.filtered.as_ref().unwrap().last_work()
            } else {
                engine.sales.last_work()
            }
        };
        let mut baseline = kernel();
        apply(&mut baseline)?;
        let required = work(&baseline);
        assert!(required > 1 && required < MS110_LIMITS.work);
        let read_kernel = if filtered {
            baseline.filtered.as_ref().unwrap()
        } else {
            &baseline.sales
        };
        let (rows, read_work) = read_kernel.current_results_bounded(usize::MAX);
        let rows = rows.unwrap();
        assert_eq!(rows.len(), 1);
        assert!(read_work > 0);
        let (exact, exact_work) = read_kernel.current_results_bounded(read_work);
        assert_eq!(exact.unwrap(), rows);
        assert_eq!(exact_work, read_work);
        let (under, charged) = read_kernel.current_results_bounded(read_work - 1);
        assert_eq!(under.unwrap_err(), rock_engine::Error::WorkLimit);
        assert!(charged < read_work);
        for extra in [0, 1] {
            let mut bounded = kernel();
            bounded.counters.begin_work();
            bounded.counters.reserve_maps(MapCharge {
                state_rows: 0,
                output_rows: 0,
                bytes: 0,
                work: LIMITS.work - required + extra,
            })?;
            let result = apply(&mut bounded);
            if extra == 0 {
                result?;
                assert_eq!(bounded.counters.work_limit(), 0);
                assert_eq!(work(&bounded), required);
            } else {
                assert_eq!(result.unwrap_err().to_string(), "W1-G admission: WorkLimit");
                assert!(work(&bounded) < required);
                assert_eq!(bounded.counters.work_limit(), required - 1 - work(&bounded));
                let epoch = if filtered {
                    bounded.filtered.as_ref().unwrap().epoch()
                } else {
                    bounded.sales.epoch()
                };
                assert_eq!(epoch.0, 0);
            }
        }
    }
    Ok(())
}

#[test]
fn cumulative_hydration_reopens_admitted_predecessors() -> Outcome<()> {
    use crate::native::{LIMITS, MS110_LIMITS};
    let (plan, schemas) = w1g_profile()?;
    for count in [120, 248, 256] {
        for mode in [1, 5] {
            let mut prior = State::new_overlap(BOOT.into(), mode);
            let mut writer = Engine {
                sales: JoinCountEngine::new(&plan, LIMITS).unwrap(),
                filtered: (mode == 5).then(|| JoinCountEngine::new(&plan, LIMITS).unwrap()),
                schemas: schemas.clone(),
                counters: Default::default(),
            };
            for id in 1..=count {
                let tx = transaction(id as u64, vec![insert(Row::C(id, "N".into()))]);
                if id == 1 {
                    prior.apply(&mut writer, &tx)?;
                } else {
                    prior.apply_bound(&mut writer, &tx, BOOT, 1)?;
                }
            }
            let expected = prior.lineage();
            let mut reader = Engine {
                sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
                filtered: (mode == 5).then(|| JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
                schemas: schemas.clone(),
                counters: Default::default(),
            };
            reader.counters.begin_hydration();
            prior.verify(&mut reader)?;
            let consumed = LIMITS.work - reader.counters.work_limit();
            assert!(consumed < LIMITS.work, "{count} rows, mode {mode}");
            assert_eq!(prior.lineage(), expected);
            eprintln!("{count} rows, mode {mode}, hydration work {consumed}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn cold_recovery_handles_maximum_many_region_and_fanout_images() -> Outcome<()> {
    use crate::native::MS110_LIMITS;
    for mode in [1, 5] {
        for many_regions in [true, false] {
            eprintln!("recover shape mode={mode}, many_regions={many_regions}");
            let name = format!("restore-shape-{mode}-{many_regions}");
            let db = Db::open(name.as_str(), Arc::new(InMemory::new())).await?;
            let (plan, schemas) = w1g_profile()?;
            let kernel = || Engine {
                sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
                filtered: (mode == 5).then(|| JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
                schemas: schemas.clone(),
                counters: Default::default(),
            };
            let mut state = State::new_overlap(BOOT.into(), mode);
            let mut engine = kernel();
            let initial = if many_regions {
                vec![Row::C(1, "R0".into()), Row::O(2000, 1, 100)]
            } else {
                vec![Row::C(1, "N".into()), Row::O(3000, 1, 100)]
            };
            save(&db, state.apply(&mut engine, &snapshot(1, initial))?, 1).await?;
            let remaining = if many_regions {
                (1..128)
                    .flat_map(|i| {
                        [
                            insert(Row::C(i + 1, format!("R{i}"))),
                            insert(Row::O(2000 + i, i + 1, 100)),
                        ]
                    })
                    .collect::<Vec<_>>()
            } else {
                (1..255)
                    .map(|i| insert(Row::O(3000 + i, 1, 100)))
                    .collect::<Vec<_>>()
            };
            let mut lsn = 2;
            for changes in remaining.chunks(8) {
                let tx = transaction(lsn, changes.to_vec());
                let batch = state
                    .apply_bound(&mut engine, &tx, BOOT, 1)
                    .map_err(|error| format!("live {many_regions} at {lsn}: {error}"))?;
                save(&db, batch, 1).await?;
                lsn += 1;
            }
            assert_eq!(state.images.len(), MAX_ROWS);
            drop(engine);
            let mut engine = kernel();
            let mut recovered = State::restore_overlap(&db, &mut engine, mode)
                .await
                .map_err(|error| format!("restore {many_regions}: {error}"))?;
            if many_regions {
                let mut regions: Vec<_> = (0..128).map(|i| format!("R{i}")).collect();
                regions.sort();
                let sales: Vec<_> = regions.iter().map(|r| json!([r, 1, "100"])).collect();
                assert_eq!(recovered.read("sales")["rows"], json!(sales));
                if mode == 5 {
                    let counts: Vec<_> = regions.iter().map(|r| json!([r, 1])).collect();
                    let sums: Vec<_> = regions.iter().map(|r| json!([r, "100"])).collect();
                    assert_eq!(recovered.read("r2")["rows"], json!(counts));
                    assert_eq!(recovered.read("r3")["rows"], json!(sums));
                    assert_eq!(recovered.read("r4")["rows"], json!(counts));
                    assert_eq!(recovered.read("r5")["rows"], json!(sums));
                }
                let tx = transaction(
                    lsn,
                    vec![update(Row::O(2000, 1, 100), Row::O(2000, 1, 200))],
                );
                save(&db, recovered.apply_bound(&mut engine, &tx, BOOT, 1)?, 1).await?;
                assert_eq!(recovered.read("sales")["rows"][0], json!(["R0", 1, "200"]));
            } else {
                assert_eq!(
                    recovered.read("sales")["rows"],
                    json!([["N", 255, "25500"]])
                );
                let frozen_r3 = recovered.read("r3 stale")["rows"].clone();
                if mode == 5 {
                    assert_eq!(recovered.read("r2")["rows"], json!([["N", 255]]));
                    assert_eq!(recovered.read("r3"), json!({"error":"quarantined"}));
                    assert_eq!(recovered.read("r4")["rows"], json!([["N", 255]]));
                    assert_eq!(recovered.read("r5")["rows"], json!([["N", "25500"]]));
                }
                let tx = transaction(
                    lsn,
                    vec![update(Row::O(3254, 1, 100), Row::O(3254, 1, 200))],
                );
                save(&db, recovered.apply_bound(&mut engine, &tx, BOOT, 1)?, 1).await?;
                assert_eq!(
                    recovered.read("sales")["rows"],
                    json!([["N", 255, "25600"]])
                );
                if mode == 5 {
                    assert_eq!(recovered.read("r3 stale")["rows"], frozen_r3);
                    assert_eq!(recovered.read("r3"), json!({"error":"quarantined"}));
                }
            }
            drop(engine);
            let cold = State::restore_overlap(&db, &mut kernel(), mode).await?;
            assert_eq!(cold.lineage(), recovered.lineage());
            db.close().await?;
        }
    }
    Ok(())
}
