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

fn snapshot(lsn: u64, rows: Vec<Row>) -> Tx {
    Tx {
        xid: 0,
        lsn: SourceEnd(lsn),
        changes: rows.into_iter().map(insert).collect(),
        bytes: 0,
    }
}

async fn save(db: &Db, mut batch: WriteBatch, writer: u64) -> Outcome<()> {
    batch.put(b"owner", format!("ms110-v1/{BUCKET}:{writer}"));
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
    assert!(
        a.replacement(
            &mut kernel(),
            req.clone(),
            "missing",
            id.clone(),
            &snapshot(4, vec![Row::O(8, 2, 72); 33])
        )
        .is_err()
    );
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
    db.put(b"owner", b"ms110-v1/other:4")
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
                        .restore_binding(Some(b"ms110-v1/test-store:200"))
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
    let db = Db::open("capacity", Arc::new(InMemory::new())).await?;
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
    for (state, engine) in [(&mut b, &mut hot), (&mut restored, &mut cold)] {
        state.apply_bound(engine, &rows(248, 8), &id, 2)?;
        assert_eq!(state.images.len(), MAX_ROWS);
        assert!(state.apply_bound(engine, &rows(256, 1), &id, 2).is_err());
    }
    db.close().await?;
    Ok(())
}
