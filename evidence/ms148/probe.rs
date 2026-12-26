// Append only to the isolated MS-147 test module in a disposable worktree.

#[tokio::test]
async fn ms148_lifetime_component_probe() -> Outcome<()> {
    use recovery_tail::{ProfileVersionLedger, verify_with_versions};
    for n in [32, 256, 1024] {
        let (db, store, mut state, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(n - 3, 3),
        )
        .await?;
        let (_, start) =
            verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None).await?;
        let mut ledger = ProfileVersionLedger::from_verified(start)?;
        let mut updates = 0;
        while ledger.admits_ordinary_data() {
            assert!(updates < 8192);
            let old = Row::O(10001, 1, 2 + updates % 2);
            let new = Row::O(10001, 1, 3 - updates % 2);
            let _batch = state.apply_bound(
                &mut engine,
                &tx(2 + updates as u64, vec![upd(old, new)]),
                SOURCE,
                1,
            )?;
            assert_eq!(state.source_rows(), n);
            assert_eq!(state.wal_rows(), 4);
            ledger.reserve(state.wal_rows())?;
            updates += 1;
        }
        println!(
            "data n={n} start={start} tx={updates} left={}",
            ledger.remaining()
        );
        db.close().await?;
    }
    for (drain, separate) in [(false, false), (true, false), (false, true)] {
        let (db, store, mut state, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(1021, 3),
        )
        .await?;
        let (_, start) =
            verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None).await?;
        let mut ledger = ProfileVersionLedger::from_verified(start)?;
        for op in 1..=4 {
            if !ledger.admits_build(1024)? {
                println!("refused op={op} left={}", ledger.remaining());
                break;
            }
            state.select(Control::Build(op, op - 1, SourceEnd(1)), 1)?;
            let (batch, rows) = state.control_batch()?;
            assert_eq!(rows, 1025);
            ledger.reserve(rows)?;
            append(&db, batch).await?;
            profile_build_checkpoint(&db).await?;
            let mut turns = 0;
            while state.needs_step() {
                assert!(turns < 2048 && state.run_step(1, drain)?);
                turns += 1;
            }
            state.select(Control::Activate(op, SourceEnd(1)), 1)?;
            let (batch, rows) = state.control_batch()?;
            assert_eq!(rows, 1025);
            ledger.reserve(rows)?;
            append(&db, batch).await?;
            if separate {
                profile_build_checkpoint(&db).await?;
            }
            assert_eq!(count_live_b_keys(&db).await?, 0);
            assert_eq!(state.read("view")["generation"], json!(op));
            println!(
                "build drain={drain} start={start} op={op} turns={turns} left={}",
                ledger.remaining()
            );
        }
        profile_build_checkpoint(&db).await?;
        observe_ssts(&db, store.clone()).await?;
        let (_, verified) =
            verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None).await?;
        println!(
            "after flush separate={separate} left={} verified={verified}",
            ledger.remaining()
        );
        assert!(!ledger.admits_build(1024)?);
        assert!(!ProfileVersionLedger::from_verified(verified)?.admits_build(1024)?);
        db.close().await?;
        let mut settings = crate::native::db::writer_settings(true, MS147_PATH);
        let options = settings
            .compactor_options
            .take()
            .ok_or("missing compactor")?;
        let builder = CompactorBuilder::new(MS147_PATH.to_owned(), store.clone())
            .with_options(options)
            .with_scheduler_supplier(Arc::new(crate::native::db::OnlineSupplier));
        let reopened = Db::builder(MS147_PATH.to_owned(), store.clone())
            .with_settings(settings)
            .with_compactor_builder(builder)
            .build()
            .await?;
        tokio::time::timeout(Duration::from_secs(10), async {
            while reopened.manifest().compacted().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        observe_ssts(&reopened, store.clone()).await?;
        let (_, fresh) = verify_with_versions(
            store.clone(),
            MS147_PATH,
            &reopened.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut restored =
            State::restore_mode_ms146(&reopened, &mut engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(restored.source_rows(), 1024);
        assert_eq!(restored.read("view")["generation"], json!(3));
        assert!(ProfileVersionLedger::from_verified(fresh)?.admits_build(1024)?);
        assert!(!ledger.admits_build(1024)?);
        restored.select(Control::Build(4, 3, SourceEnd(1)), 1)?;
        println!(
            "after compaction fresh={fresh} verify_only={}",
            counters.work_spent()
        );
        reopened.close().await?;
    }
    println!("component complete");
    Ok(())
}

async fn observe_ssts(db: &Db, store: Arc<InMemory>) -> Outcome<()> {
    use slatedb::{SstReader, ValueDeletable};
    let manifest = db.manifest();
    let mut heads = Vec::new();
    let mut versions = 0usize;
    let mut snapshots = [0; 7];
    let mut retired = [0; 7];
    for view in manifest.all_sst_views() {
        let reader = SstReader::new(MS147_PATH, store.clone(), None, None);
        let file = reader.open(view.sst.id.value()).await?;
        for block in 0..file.index().await?.len() {
            for row in file.read_block(block).await? {
                if row.key == b"owner"[..] {
                    continue;
                }
                versions += 1;
                assert!(versions <= 8192);
                if row.key == b"0head"[..] {
                    assert!(heads.len() < 7);
                    heads.push(row.seq);
                } else if row.key.first() == Some(&b'B') {
                    let index = usize::try_from(row.seq.checked_sub(1).ok_or("zero seq")?)?;
                    assert!(index < 7);
                    match row.value {
                        ValueDeletable::Value(_) => snapshots[index] += 1,
                        ValueDeletable::Tombstone => retired[index] += 1,
                        _ => return Err("unexpected B value".into()),
                    }
                }
            }
        }
    }
    heads.sort_unstable();
    println!("sst {}", json!([versions, heads, snapshots, retired]));
    Ok(())
}

#[tokio::test]
async fn ms148_synthetic_selected_limits() -> Outcome<()> {
    // Force distinct unmerged L0s only to isolate the selected-record guards.
    subscription::test_key();
    for heads in [false, true] {
        let store = Arc::new(InMemory::new());
        let mut settings = plain_settings();
        settings.l0_max_ssts = 256;
        settings.l0_max_ssts_per_key = 256;
        let db = Db::builder(MS147_PATH, store.clone())
            .with_settings(settings)
            .build()
            .await?;
        let mut engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms147()?;
        let seed = fixture_1024(1021, 3);
        let mut batch = state.apply(&mut engine, &tx(1, seed.into_iter().map(ins).collect()))?;
        batch.put(
            b"owner",
            recovery_tail::owner_value(MS147_PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        append(&db, batch).await?;
        profile_build_checkpoint(&db).await?;
        if !heads {
            for op in 1..=3 {
                state.select(Control::Build(op, op - 1, SourceEnd(1)), 1)?;
                append(&db, state.control_batch()?.0).await?;
                profile_build_checkpoint(&db).await?;
                assert!(state.run_step(1, true)?);
                state.select(Control::Activate(op, SourceEnd(1)), 1)?;
                append(&db, state.control_batch()?.0).await?;
                profile_build_checkpoint(&db).await?;
            }
        }
        // 1,032 seed + 6,150 B cycles + 30 * 33 + 20 = 8,192.
        let steps = if heads { 127 } else { 31 };
        for step in 0..steps {
            let count = if heads {
                1
            } else if step == 30 {
                19
            } else {
                32
            };
            let changes = (10..10 + count)
                .map(|id| {
                    let a = Row::C(id, format!("R{:031}", id % 16));
                    let b = Row::C(id, "alternate".into());
                    if step % 2 == 0 { upd(a, b) } else { upd(b, a) }
                })
                .collect();
            let batch = state.apply_bound(&mut engine, &tx(step + 2, changes), SOURCE, 1)?;
            assert_eq!(state.wal_rows(), count as usize + 1);
            append(&db, batch).await?;
            profile_build_checkpoint(&db).await?;
        }
        let (_, left) =
            recovery_tail::verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None)
                .await?;
        assert_eq!(left, if heads { 8192 - 1032 - 127 * 2 } else { 0 });
        let (batch, reason) = if heads {
            let extra = upd(Row::C(10, "alternate".into()), Row::C(10, "final".into()));
            (
                state.apply_bound(&mut engine, &tx(129, vec![extra]), SOURCE, 1)?,
                "selected head capacity",
            )
        } else {
            state.select(Control::Drop(4, 3, SourceEnd(32)), 1)?;
            let (batch, rows) = state.control_batch()?;
            assert_eq!(rows, 1);
            (batch, "unsupported recovery history")
        };
        append(&db, batch).await?;
        profile_build_checkpoint(&db).await?;
        let err = recovery_tail::verify(store, MS147_PATH, &db.manifest())
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), reason);
        db.close().await?;
    }
    Ok(())
}

#[test]
fn ms148_sales_boundary() -> Outcome<()> {
    subscription::test_key();
    for (groups, orders, expected) in [
        (16, 16, None),
        (17, 17, Some("sales output capacity")),
        (1, 31, None),
        (1, 32, Some("invalid delivery output")),
    ] {
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms147()?;
        let mut engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let changes = (0..32)
            .map(|id| ins(Row::C(id, format!("R{}", id % groups))))
            .chain((0..orders).map(|id| ins(Row::O(10000 + id, id, 2))))
            .collect();
        let result = state.apply(&mut engine, &tx(1, changes));
        assert_eq!(result.err().map(|e| e.to_string()).as_deref(), expected);
    }
    Ok(())
}
