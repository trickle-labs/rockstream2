use super::*;
use crate::native::{
    DELIVERY_LIMITS, NativeFormat, direct, recovery_tail,
    state::lifecycle::{self, Control, Reason},
    subscription,
};
use rock_sql::ApplicationQuery;
use slatedb::WriteBatch;
use std::time::Duration;

const MS146_PATH: &str = "ms146-v1/test";
const MS146_DIRECT_PATH: &str = "ms146-v1/direct-test";
const MS140_PATH: &str = "ms140-v2/test";

fn make_engine() -> Outcome<Engine<'static>> {
    static PROFILE: std::sync::OnceLock<(rock_algebra::Plan, [rock_meta::RelationSchema; 2])> =
        std::sync::OnceLock::new();
    let (plan, schemas) = PROFILE.get_or_init(|| crate::w1g_profile().unwrap());
    Ok(Engine {
        sales: JoinCountEngine::new(plan, DELIVERY_LIMITS).map_err(|_| "sales engine")?,
        filtered: Some(JoinCountEngine::new(plan, DELIVERY_LIMITS).map_err(|_| "filtered engine")?),
        schemas: schemas.clone(),
        counters: Default::default(),
    })
}

fn plain_settings() -> Settings {
    Settings {
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: None,
        ..Default::default()
    }
}

async fn open_mem(path: &str, store: Arc<InMemory>) -> Outcome<Db> {
    Ok(Db::builder(path, store)
        .with_settings(plain_settings())
        .build()
        .await?)
}

async fn flush_memtable(db: &Db) -> Outcome<()> {
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    Ok(())
}

fn ins(row: Row) -> Change {
    Change {
        old: None,
        new: Some(row),
        note: None,
    }
}

fn upd(old: Row, new: Row) -> Change {
    Change {
        old: Some(old),
        new: Some(new),
        note: None,
    }
}

fn del(row: Row) -> Change {
    Change {
        old: Some(row),
        new: None,
        note: None,
    }
}

fn tx(lsn: u64, changes: Vec<Change>) -> Tx {
    Tx {
        xid: if lsn == 1 {
            0
        } else {
            u32::try_from(lsn).unwrap()
        },
        lsn: SourceEnd(lsn),
        bytes: 0,
        changes,
    }
}

async fn seed_store(
    path: &str,
    ms146: bool,
    query: ApplicationQuery,
    rows: Vec<Row>,
) -> Outcome<(Db, Arc<InMemory>, State, Engine<'static>)> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let db = open_mem(path, store.clone()).await?;
    let mut engine = make_engine()?;
    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(query);
    state.init_delivery("test")?;
    if ms146 {
        state.init_ms146()?;
    }
    let mut batch = state.apply(&mut engine, &tx(1, rows.into_iter().map(ins).collect()))?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(path, 1, recovery_tail::Continuation::Normal, 1080),
    );
    append(&db, batch).await?;
    Ok((db, store, state, engine))
}

async fn count_live_b_keys(db: &Db) -> Outcome<usize> {
    let mut scan = db.scan(..).await?;
    let mut count = 0usize;
    while let Some(row) = scan.next().await? {
        if row.key.first() == Some(&b'B') {
            count += 1;
        }
    }
    Ok(count)
}

#[tokio::test]
async fn compaction_schedule_1_pending_build_then_data_flush_and_controls() -> Outcome<()> {
    let rows = vec![
        Row::C(1, "North".into()),
        Row::C(2, "South".into()),
        Row::O(1, 1, 100),
    ];
    let (db, store, mut state, mut engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;

    // Build(op=1) puts 3 b'B' keys, followed by Data updating 0head before MemTable flush.
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    let (build_batch, build_rows) = state.control_batch()?;
    assert_eq!(build_rows, 4);
    append(&db, build_batch).await?;
    assert_eq!(count_live_b_keys(&db).await?, 3);

    let data = state.apply_bound(
        &mut engine,
        &tx(2, vec![upd(Row::O(1, 1, 100), Row::O(1, 1, 250))]),
        SOURCE,
        1,
    )?;
    append(&db, data).await?;
    // Flush collapses Build's 0head while retaining b'B'||1||* puts at Build's seq.
    flush_memtable(&db).await?;

    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;
    let mut cold_engine = make_engine()?;
    let mut resumed =
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
    assert!(resumed.pending());
    assert!(resumed.run_step(1, true)?);
    resumed.select(Control::Activate(1, SourceEnd(2)), 1)?;
    let (act_batch, act_rows) = resumed.control_batch()?;
    assert_eq!(act_rows, 4);
    append(&db, act_batch).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);
    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;
    db.close().await?;

    // Negative 1a: dropping one live b'B' key fails Layer 3 cold open.
    {
        let (db, _store, mut state, mut engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into()), Row::O(1, 1, 100)],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        let data = state.apply_bound(
            &mut engine,
            &tx(2, vec![ins(Row::C(2, "East".into()))]),
            SOURCE,
            1,
        )?;
        append(&db, data).await?;
        let mut tamper = WriteBatch::new();
        tamper.delete(lifecycle::snapshot_key(1, Row::C(1, "North".into()).key()));
        append(&db, tamper).await?;
        let mut cold_engine = make_engine()?;
        assert!(
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146)
                .await
                .is_err()
        );
        db.close().await?;
    }

    // Negative 1b: b'B' row with op_id > newest_head.id().0 fails Layer 2 selected().
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        let mut bad = WriteBatch::new();
        let row = Row::C(1, "North".into());
        bad.put(
            lifecycle::snapshot_key(99, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, bad).await?;
        flush_memtable(&db).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn compaction_schedule_2_cancel_then_delivery_flush_and_mixed_control_guard() -> Outcome<()> {
    let rows = vec![Row::C(1, "North".into()), Row::O(1, 1, 50)];
    let (db, store, mut state, _engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;

    // Flush after Build so an older L0 SST retains shadowed b'B'||1||* puts.
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    flush_memtable(&db).await?;

    // Cancel tombstones b'B'||1||*, then Delivery control writes newer 0head before flush.
    state.select(Control::Cancel(1), 1)?;
    let (cancel_batch, cancel_rows) = state.control_batch()?;
    assert_eq!(cancel_rows, 3);
    append(&db, cancel_batch).await?;

    let (_, changed) = state.delivery_request("grant 0 1 1", subscription::now()?)?;
    assert!(changed);
    state.begin_delivery()?;
    let (del_batch, del_rows) = state.control_batch()?;
    assert_eq!(del_rows, 1);
    append(&db, del_batch).await?;
    flush_memtable(&db).await?;

    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);
    let mut cold_engine = make_engine()?;
    let resumed =
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
    assert!(!resumed.pending());
    db.close().await?;

    // Negative: genuine data key (b'C') written between source_revision and Delivery control still triggers mixed selected control.
    let (db, store, mut state, _engine) = seed_store(
        MS146_PATH,
        true,
        ApplicationQuery::Semi,
        vec![Row::C(1, "North".into())],
    )
    .await?;
    let mut stray = WriteBatch::new();
    let extra = Row::C(9, "West".into());
    stray.put(extra.key(), serde_json::to_vec(&extra)?);
    append(&db, stray).await?;
    state.set_owner_sequence(2);
    let (_, changed) = state.delivery_request("grant 0 1 1", subscription::now()?)?;
    assert!(changed);
    state.begin_delivery()?;
    append(&db, state.control_batch()?.0).await?;
    flush_memtable(&db).await?;
    let err = recovery_tail::verify(store, MS146_PATH, &db.manifest())
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err == "mixed selected control" || err == "data newer than selected source",
        "unexpected error: {err}"
    );
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn compaction_schedule_3_sequential_activates_flush_and_bad_pairing_controls() -> Outcome<()>
{
    let rows = vec![Row::C(1, "North".into()), Row::O(1, 1, 75)];
    let (db, store, mut state, _engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;

    // Build(1) -> Activate(1) -> Build(2) -> Activate(2) before single MemTable flush.
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert!(state.run_step(1, true)?);
    state.select(Control::Activate(1, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;

    state.select(Control::Build(2, 1, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert!(state.run_step(1, true)?);
    state.select(Control::Activate(2, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    flush_memtable(&db).await?;

    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);
    let mut cold_engine = make_engine()?;
    let resumed =
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
    assert_eq!(resumed.read("view")["generation"], json!(2));
    db.close().await?;

    // Negative 3a: wrong op_id tombstone paired with surviving Activate(2) 0head fails Layer 2.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        assert!(state.run_step(1, true)?);
        state.select(Control::Activate(1, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        state.select(Control::Build(2, 1, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        assert!(state.run_step(1, true)?);
        state.select(Control::Activate(2, SourceEnd(1)), 1)?;
        let mut wrong = state.control_batch()?.0;
        wrong.delete(lifecycle::snapshot_key(1, Row::C(1, "North".into()).key()));
        append(&db, wrong).await?;
        flush_memtable(&db).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // Negative 3b: mixed puts+tombstones at one seq fails Layer 2.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into()), Row::C(2, "South".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        let mut mixed = state.control_batch()?.0;
        mixed.delete(lifecycle::snapshot_key(1, Row::C(9, "Extra".into()).key()));
        append(&db, mixed).await?;
        flush_memtable(&db).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn compacted_lifecycle_follows_gap_and_equal_boundary_mismatch() -> Outcome<()> {
    let rows = vec![Row::C(1, "North".into())];
    let (db, store, mut state, mut engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;
    // Flush seed head (coverage_count = 1).
    flush_memtable(&db).await?;

    // Data changes row count from 1 to 2, then Build(1) starts with snapshot_count = 2.
    let data = state.apply_bound(
        &mut engine,
        &tx(2, vec![ins(Row::C(2, "South".into()))]),
        SOURCE,
        1,
    )?;
    append(&db, data).await?;
    state.select(Control::Build(1, 0, SourceEnd(2)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    // Flush collapses Data's 0head so selected() compares seed head (count=1) directly to Build head (snapshot_count=2).
    flush_memtable(&db).await?;

    recovery_tail::verify(store, MS146_PATH, &db.manifest()).await?;
    db.close().await?;

    // Negative: equal-boundary (upper == new.start) mismatch between build.snapshot_count and prev.coverage_count fails closed.
    let (db, _store, mut state, _engine) = seed_store(
        MS146_PATH,
        true,
        ApplicationQuery::Semi,
        vec![Row::C(1, "North".into())],
    )
    .await?;
    let seed_json = serde_json::to_value(&state)?;
    let mut prev: State = serde_json::from_value(seed_json)?;
    prev.remember_sizes([1, 0, 0]);
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    let mut bad_json = serde_json::to_value(&state)?;
    bad_json["lifecycle"]["last"]["phase"]["pending"]["snapshot_count"] = json!(2);
    let mut bad: State = serde_json::from_value(bad_json)?;
    bad.remember_sizes([1, 0, 0]);
    assert!(bad.check_selected_parent(&prev, "test", 1).is_err());
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn wal_and_drain_structural_guards_and_capture() -> Outcome<()> {
    let rows = vec![Row::C(1, "North".into()), Row::O(1, 1, 100)];
    let (db, store, mut state, _engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;

    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    // Layer 1 (uncompacted WAL) + capture(db, true) + verify_drain with live b'B' keys.
    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;
    let mut captured = recovery_tail::capture(&db, NativeFormat::Ms146).await?;
    assert!(captured.keys().any(|k| k.first() == Some(&b'B')));
    let mut owner_batch = WriteBatch::new();
    owner_batch.put(
        b"owner",
        recovery_tail::owner_value(MS146_PATH, 1, recovery_tail::Continuation::Normal, 0),
    );
    append(&db, owner_batch).await?;
    flush_memtable(&db).await?;
    recovery_tail::verify_drain_with_work(
        store.as_ref(),
        MS146_PATH,
        &db.manifest(),
        &captured,
        recovery_tail::Continuation::Normal,
        None,
    )
    .await?;

    // Negative: mutated live b'B' value during verify_drain fails closed.
    let b_key = captured
        .keys()
        .find(|k| k.first() == Some(&b'B'))
        .unwrap()
        .clone();
    captured.insert(b_key.clone(), b"tampered".to_vec());
    assert!(
        recovery_tail::verify_drain_with_work(
            store.as_ref(),
            MS146_PATH,
            &db.manifest(),
            &captured,
            recovery_tail::Continuation::Normal,
            None,
        )
        .await
        .is_err()
    );
    // Negative: missing live b'B' key during verify_drain fails closed.
    captured.remove(&b_key);
    assert!(
        recovery_tail::verify_drain_with_work(
            store.as_ref(),
            MS146_PATH,
            &db.manifest(),
            &captured,
            recovery_tail::Continuation::Normal,
            None,
        )
        .await
        .is_err()
    );
    db.close().await?;

    // Negative: Body::Control with b'C' row fails Layer 1 classify().
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        let mut mixed = state.control_batch()?.0;
        let extra = Row::C(5, "Bad".into());
        mixed.put(extra.key(), serde_json::to_vec(&extra)?);
        append(&db, mixed).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // Negative: Body::Data with b'B' put fails Layer 1 classify().
    {
        let (db, store, mut state, mut engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        let mut data = state.apply_bound(
            &mut engine,
            &tx(2, vec![ins(Row::C(2, "East".into()))]),
            SOURCE,
            1,
        )?;
        let row = Row::C(1, "North".into());
        data.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, data).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // Negative: b'B' key paired with Delivery control fails closed.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        let (_, changed) = state.delivery_request("grant 0 1 1", subscription::now()?)?;
        assert!(changed);
        state.begin_delivery()?;
        let mut bad = state.control_batch()?.0;
        let row = Row::C(1, "North".into());
        bad.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, bad).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // Negative: leaked live b'B' row when Phase != Pending fails Layer 3 restore_mode_ms146.
    {
        let (db, _store, _state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        let row = Row::C(1, "North".into());
        let mut leak = WriteBatch::new();
        leak.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, leak).await?;
        let mut cold_engine = make_engine()?;
        assert!(
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146)
                .await
                .is_err()
        );
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn snapshot_retention_through_concurrent_mutations_and_cold_resume() -> Outcome<()> {
    let rows = vec![
        Row::C(1, "North".into()),
        Row::C(2, "South".into()),
        Row::C(3, "East".into()),
        Row::C(4, "West".into()),
        Row::O(1, 1, 100),
        Row::O(2, 2, 200),
    ];
    let (db, store, mut state, mut engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;

    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;

    // Concurrent updates and deletions mutate & remove rows that existed at Build start.
    let d1 = state.apply_bound(
        &mut engine,
        &tx(
            2,
            vec![
                upd(Row::C(1, "North".into()), Row::C(1, "Changed".into())),
                del(Row::O(2, 2, 200)),
            ],
        ),
        SOURCE,
        1,
    )?;
    append(&db, d1).await?;
    let d2 = state.apply_bound(
        &mut engine,
        &tx(
            3,
            vec![del(Row::C(3, "East".into())), ins(Row::O(3, 4, 50))],
        ),
        SOURCE,
        1,
    )?;
    append(&db, d2).await?;

    // Run incremental TURN = 4 chunks while live self.images already reflects post-mutation rows.
    assert!(state.run_step(1, false)?);
    assert!(state.run_step(1, false)?);
    assert!(state.run_step(1, true)?);
    state.select(Control::Activate(1, SourceEnd(3)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);
    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;

    // Also test cold reopen while Pending after concurrent mutations, then complete progress + Activate.
    state.select(Control::Build(2, 1, SourceEnd(3)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    let d3 = state.apply_bound(
        &mut engine,
        &tx(
            4,
            vec![upd(Row::C(4, "West".into()), Row::C(4, "Central".into()))],
        ),
        SOURCE,
        1,
    )?;
    append(&db, d3).await?;
    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;

    let mut cold_engine = make_engine()?;
    let mut resumed =
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
    assert!(resumed.pending());
    assert!(resumed.run_step(1, true)?);
    resumed.select(Control::Activate(2, SourceEnd(4)), 1)?;
    append(&db, resumed.control_batch()?.0).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);
    assert_eq!(resumed.read("view")["generation"], json!(2));
    recovery_tail::verify(store, MS146_PATH, &db.manifest()).await?;
    db.close().await?;

    // Negative: mutated b'B' row vs build.tail / actual_images fails replay on cold reopen.
    let (db, _store, mut state, mut engine) = seed_store(
        MS146_PATH,
        true,
        ApplicationQuery::Semi,
        vec![Row::C(1, "North".into()), Row::O(1, 1, 100)],
    )
    .await?;
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    let d = state.apply_bound(
        &mut engine,
        &tx(
            2,
            vec![upd(Row::C(1, "North".into()), Row::C(1, "South".into()))],
        ),
        SOURCE,
        1,
    )?;
    append(&db, d).await?;
    let mut bad = WriteBatch::new();
    let wrong = Row::C(1, "Tampered".into());
    bad.put(
        lifecycle::snapshot_key(1, wrong.key()),
        serde_json::to_vec(&wrong)?,
    );
    append(&db, bad).await?;
    let mut cold_engine = make_engine()?;
    assert!(
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146)
            .await
            .is_err()
    );
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn cancellation_tombstone_handoff_all_paths_sorted_run_gc_and_controls() -> Outcome<()> {
    // 1. Control::Cancel, abort_view (Timeout/Capacity/Evaluation), Control::Activate, Drop, Delivery.
    let rows = vec![Row::C(1, "North".into()), Row::O(1, 1, 100)];
    let (db, store, mut state, mut engine) =
        seed_store(MS146_PATH, true, ApplicationQuery::Semi, rows).await?;

    // Cancel
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    let (b, r) = state.control_batch()?;
    assert_eq!(r, 3);
    append(&db, b).await?;
    state.select(Control::Cancel(1), 1)?;
    let (b, r) = state.control_batch()?;
    assert_eq!(r, 3);
    append(&db, b).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);

    // Subsequent Delivery emits ZERO b'B' tombstones (rows == 1).
    let (_, changed) = state.delivery_request("grant 0 1 1", subscription::now()?)?;
    assert!(changed);
    state.begin_delivery()?;
    let (b, r) = state.control_batch()?;
    assert_eq!(r, 1);
    append(&db, b).await?;

    // abort_view for Timeout, Capacity, Evaluation
    for (op, reason) in [
        (2, Reason::Timeout),
        (3, Reason::Capacity),
        (4, Reason::Evaluation),
    ] {
        state.select(Control::Build(op, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        assert_eq!(count_live_b_keys(&db).await?, 2);
        state.abort_view(reason)?;
        let (b, r) = state.control_batch()?;
        assert_eq!(r, 3);
        append(&db, b).await?;
        assert_eq!(count_live_b_keys(&db).await?, 0);
    }

    // Inline advance_view (!b.fits, TAIL = 4 -> 5th tx cancels inline and tombstones b'B')
    state.select(Control::Build(5, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert_eq!(count_live_b_keys(&db).await?, 2);
    for step in 2..=6u64 {
        let amt = i64::try_from(100 + step - 1).unwrap();
        let prev = i64::try_from(100 + step - 2).unwrap();
        let batch = state.apply_bound(
            &mut engine,
            &tx(step, vec![upd(Row::O(1, 1, prev), Row::O(1, 1, amt))]),
            SOURCE,
            1,
        )?;
        let expected_inline_cancel = step == 6;
        if expected_inline_cancel {
            assert!(!state.pending());
            // batch_rows includes the 2 b'B' tombstones on inline cancel!
            assert!(state.batch_rows() >= 5);
        }
        append(&db, batch).await?;
    }
    assert_eq!(count_live_b_keys(&db).await?, 0);
    // Subsequent Data emits zero b'B' tombstones.
    let d7 = state.apply_bound(
        &mut engine,
        &tx(7, vec![upd(Row::O(1, 1, 105), Row::O(1, 1, 106))]),
        SOURCE,
        1,
    )?;
    append(&db, d7).await?;
    recovery_tail::verify(store.clone(), MS146_PATH, &db.manifest()).await?;

    // Cold-open-then-cancel
    state.select(Control::Build(6, 0, SourceEnd(7)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert_eq!(count_live_b_keys(&db).await?, 2);
    let mut cold_engine = make_engine()?;
    let mut resumed =
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
    resumed.abort_view(Reason::Timeout)?;
    let (b, r) = resumed.control_batch()?;
    assert_eq!(r, 3);
    append(&db, b).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);

    // Activate + Drop (Drop emits rows == 1, zero b'B' rows)
    resumed.select(Control::Build(7, 0, SourceEnd(7)), 1)?;
    append(&db, resumed.control_batch()?.0).await?;
    assert!(resumed.run_step(1, true)?);
    resumed.select(Control::Activate(7, SourceEnd(7)), 1)?;
    append(&db, resumed.control_batch()?.0).await?;
    resumed.select(Control::Drop(8, 7, SourceEnd(7)), 1)?;
    let (b, r) = resumed.control_batch()?;
    assert_eq!(r, 1);
    append(&db, b).await?;
    recovery_tail::verify(store, MS146_PATH, &db.manifest()).await?;
    db.close().await?;

    // 2. Empty-table Build -> Activate (snapshot_count == 0, rows == 1).
    {
        let (db, store, mut state, _engine) =
            seed_store(MS146_PATH, true, ApplicationQuery::Semi, vec![]).await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        let (b, r) = state.control_batch()?;
        assert_eq!(r, 1);
        append(&db, b).await?;
        assert_eq!(count_live_b_keys(&db).await?, 0);
        assert!(state.run_step(1, true)?);
        state.select(Control::Activate(1, SourceEnd(1)), 1)?;
        let (b, r) = state.control_batch()?;
        assert_eq!(r, 1);
        append(&db, b).await?;
        recovery_tail::verify(store, MS146_PATH, &db.manifest()).await?;
        db.close().await?;
    }

    // 3. Real bottommost SortedRun(0) compaction dropping b'B' tombstones while 0head@Activate survives.
    {
        subscription::test_key();
        let store = Arc::new(InMemory::new());
        let db = Db::builder(MS146_PATH, store.clone())
            .with_settings(crate::native::db::writer_settings(true, MS146_PATH))
            .build()
            .await?;
        let mut engine = make_engine()?;
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms146()?;
        let mut seed = state.apply(
            &mut engine,
            &tx(
                1,
                vec![ins(Row::C(1, "North".into())), ins(Row::O(1, 1, 50))],
            ),
        )?;
        seed.put(
            b"owner",
            recovery_tail::owner_value(MS146_PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        append(&db, seed).await?;
        flush_memtable(&db).await?;
        let data = state.apply_bound(
            &mut engine,
            &tx(2, vec![upd(Row::O(1, 1, 50), Row::O(1, 1, 75))]),
            SOURCE,
            1,
        )?;
        append(&db, data).await?;
        flush_memtable(&db).await?;
        state.select(Control::Build(1, 0, SourceEnd(2)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        flush_memtable(&db).await?;
        assert!(state.run_step(1, true)?);
        state.select(Control::Activate(1, SourceEnd(2)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        flush_memtable(&db).await?;
        tokio::time::timeout(Duration::from_secs(6), async {
            while db.manifest().compacted().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        recovery_tail::verify(store, MS146_PATH, &db.manifest()).await?;
        let mut cold_engine = make_engine()?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
        assert_eq!(resumed.read("view")["generation"], json!(1));
        assert_eq!(
            resumed.lifecycle_transition_state().map(|s| (s.0, s.1)),
            Some((true, false))
        );
        db.close().await?;
    }

    // 4. Negative: missing b'B' puts on a surviving Build-start 0head (snapshot_count > 0) fails Layer 2.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        // Write only 0head without the b'B' put.
        let mut head_only = WriteBatch::new();
        head_only.put(b"0head", state.encode_head()?);
        append(&db, head_only).await?;
        flush_memtable(&db).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn cross_format_isolation_and_warm_locality_proof() -> Outcome<()> {
    // Compare 5 vs 31 unmatched customers on Semi (Q4 EXISTS) across ms140-v2 vs ms146-v1.
    let measure = |ms146: bool, unmatched: i64| async move {
        let path = if ms146 { MS146_PATH } else { MS140_PATH };
        let mut rows = vec![Row::C(1, "North".into()), Row::O(1, 1, 100)];
        for id in 2..=(unmatched + 1) {
            rows.push(Row::C(id, format!("region_{id:02}_xxxxxxxxxxxxxxxxxxxxxx")));
        }
        let (db, store, mut state, mut engine) =
            seed_store(path, ms146, ApplicationQuery::Semi, rows).await?;
        let d = state.apply_bound(
            &mut engine,
            &tx(2, vec![upd(Row::O(1, 1, 100), Row::O(1, 1, 200))]),
            SOURCE,
            1,
        )?;
        append(&db, d).await?;
        let data_unsealed_bytes = serde_json::to_vec(&state)?.len();
        let data_head_bytes = state.encode_head()?.len();

        let (_, changed) = state.delivery_request("grant 0 1 1", subscription::now()?)?;
        assert!(changed);
        state.begin_delivery()?;
        let ctrl_unsealed_bytes = serde_json::to_vec(&state)?.len();
        let (b, _, ctrl_head_bytes, _) = state.control_batch_measured()?;
        append(&db, b).await?;

        let (reg, changed) = state.delivery_request("sub 0 0 1 register", subscription::now()?)?;
        assert!(changed);
        state.begin_delivery()?;
        let reg_unsealed_bytes = serde_json::to_vec(&state)?.len();
        let (b, _, reg_head_bytes, _) = state.control_batch_measured()?;
        append(&db, b).await?;

        recovery_tail::verify(store.clone(), path, &db.manifest()).await?;
        db.close().await?;
        Ok::<_, Box<dyn std::error::Error>>((
            (data_head_bytes, ctrl_head_bytes, reg_head_bytes),
            (data_unsealed_bytes, ctrl_unsealed_bytes, reg_unsealed_bytes),
            reg,
            store,
        ))
    };

    let ((m140_d5, m140_c5, m140_r5), _, reg140, store140) = measure(false, 3).await?;
    let ((m140_d31, m140_c31, m140_r31), _, _, _) = measure(false, 29).await?;
    let ((m146_d5, m146_c5, m146_r5), (u146_d5, u146_c5, u146_r5), reg146, store146) =
        measure(true, 3).await?;
    let ((m146_d31, m146_c31, m146_r31), (u146_d31, u146_c31, u146_r31), _, _) =
        measure(true, 29).await?;

    // ms140-v2 grows >1 KiB per commit with 26 extra unrelated customers.
    assert!(m140_d31 - m140_d5 > 1000);
    assert!(m140_c31 - m140_c5 > 1000);
    assert!(m140_r31 - m140_r5 > 1000);
    // Unsealed ms146-v1 0head is O(1) — differs by only 1 digit ("5" vs "31")!
    assert!(
        u146_d31.abs_diff(u146_d5) <= 2,
        "unsealed ms146 data head grew: {u146_d5} vs {u146_d31}"
    );
    assert!(
        u146_c31.abs_diff(u146_c5) <= 2,
        "unsealed ms146 ctrl head grew: {u146_c5} vs {u146_c31}"
    );
    assert!(
        u146_r31.abs_diff(u146_r5) <= 2,
        "unsealed ms146 reg head grew: {u146_r5} vs {u146_r31}"
    );
    // Sealed 0head varies only by random 32-byte HMAC decimal-array encoding (<= 64 B).
    assert!(
        m146_d31.abs_diff(m146_d5) <= 64,
        "sealed ms146 data head grew: {m146_d5} vs {m146_d31}"
    );
    assert!(
        m146_c31.abs_diff(m146_c5) <= 64,
        "sealed ms146 ctrl head grew: {m146_c5} vs {m146_c31}"
    );
    assert!(
        m146_r31.abs_diff(m146_r5) <= 64,
        "sealed ms146 reg head grew: {m146_r5} vs {m146_r31}"
    );
    assert!(m146_d31 + 1000 < m140_d31);
    assert!(m146_r31 + 1000 < m140_r31);

    // Delivery HMAC domain separation: binding and cursor tokens differ across formats.
    assert_ne!(reg140["binding"], reg146["binding"]);
    assert_ne!(reg140["token"], reg146["token"]);

    // Cross-open ms140-v2 under ms146-v1/ and vice versa fails closed at both Layer 2 and Layer 3.
    let db140 = open_mem(MS140_PATH, store140.clone()).await?;
    let mut e = make_engine()?;
    assert!(
        State::restore_mode_ms146(&db140, &mut e, Some(5), NativeFormat::Ms146)
            .await
            .is_err()
    );
    assert!(
        recovery_tail::verify(store140, MS146_PATH, &db140.manifest())
            .await
            .is_err()
    );
    db140.close().await?;

    let db146 = open_mem(MS146_PATH, store146.clone()).await?;
    let mut e = make_engine()?;
    assert!(
        State::restore_mode_ms146(&db146, &mut e, Some(5), NativeFormat::Legacy)
            .await
            .is_err()
    );
    assert!(
        recovery_tail::verify(store146, MS140_PATH, &db146.manifest())
            .await
            .is_err()
    );
    db146.close().await?;

    // Injecting b'B' into ms140-v2 fails closed.
    {
        let (db, store, _state, _engine) = seed_store(
            MS140_PATH,
            false,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        let row = Row::C(1, "North".into());
        let mut bad = WriteBatch::new();
        bad.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, bad).await?;
        assert!(
            recovery_tail::verify(store, MS140_PATH, &db.manifest())
                .await
                .is_err()
        );
        let mut e = make_engine()?;
        assert!(
            State::restore_mode_ms146(&db, &mut e, Some(5), NativeFormat::Legacy)
                .await
                .is_err()
        );
        db.close().await?;
    }

    // Direct ms146-v1/direct-test positive lifecycle + cross-format direct isolation.
    {
        subscription::test_key();
        let store = Arc::new(InMemory::new());
        let db = open_mem(MS146_DIRECT_PATH, store.clone()).await?;
        let mut engine = make_engine()?;
        let id = direct::source_identity("test", NativeFormat::Ms146);
        assert_eq!(id, "direct-ms146:test:1");
        let mut state = State::new_overlap(id, 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms146()?;
        state.init_direct("test")?;
        let mut batch = state.apply(&mut engine, &tx(1, vec![]))?;
        batch.put(
            b"owner",
            recovery_tail::owner_value(
                MS146_DIRECT_PATH,
                1,
                recovery_tail::Continuation::Normal,
                1080,
            ),
        );
        append(&db, batch).await?;
        recovery_tail::verify(store.clone(), MS146_DIRECT_PATH, &db.manifest()).await?;
        let mut cold_engine = make_engine()?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms146).await?;
        assert!(resumed.ms146() && resumed.direct_mode());
        // Cross-format direct identity rejection: direct-ms140 cannot init under ms146 and vice versa.
        let mut bad_direct =
            State::new_overlap(direct::source_identity("test", NativeFormat::Legacy), 5);
        bad_direct.init_application(ApplicationQuery::Semi);
        bad_direct.init_delivery("test")?;
        bad_direct.init_ms146()?;
        assert!(bad_direct.init_direct("test").is_err());
        let mut bad_legacy =
            State::new_overlap(direct::source_identity("test", NativeFormat::Ms146), 5);
        bad_legacy.init_application(ApplicationQuery::Semi);
        bad_legacy.init_delivery("test")?;
        assert!(bad_legacy.init_direct("test").is_err());
        db.close().await?;
    }

    // Profile selector validation (pure helper, no global env mutation).
    assert!(!crate::native::parse_ms146_profile(
        Err(std::env::VarError::NotPresent),
        false,
        false
    )?);
    assert!(crate::native::parse_ms146_profile(
        Ok("1".into()),
        true,
        true
    )?);
    assert!(crate::native::parse_ms146_profile(Ok("1".into()), false, true).is_err());
    assert!(crate::native::parse_ms146_profile(Ok("1".into()), true, false).is_err());
    assert!(crate::native::parse_ms146_profile(Ok("0".into()), true, true).is_err());
    assert!(crate::native::parse_ms146_profile(Ok("yes".into()), true, true).is_err());

    // Seal HMAC domain separation + fail-closed delivery head capacity in seal.rs.
    {
        let (db, _store, state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        let head_bytes = state.encode_head()?;
        let mut head_val: serde_json::Value = serde_json::from_slice(&head_bytes)?;
        // Remove ms146 flag while keeping ms146 seal -> verify_seal fails closed.
        head_val[0].as_object_mut().unwrap().remove("ms146");
        head_val[0]["lifecycle"]
            .as_object_mut()
            .unwrap()
            .remove("coverage_count");
        head_val[0]["lifecycle"]["coverage"] = json!([Row::C(1, "North".into())]);
        let (mut forged, sizes): (State, [usize; 3]) = serde_json::from_value(head_val)?;
        assert!(forged.verify_seal(sizes).is_err());
        db.close().await?;
    }

    // Additional Layer 1 / Layer 2 fail-closed controls:
    // (a) b'B' with seq > newest_head_seq (valid op_id = 1) fails Layer 2.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        let mut late_b = WriteBatch::new();
        let row = Row::C(1, "North".into());
        late_b.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, late_b).await?;
        flush_memtable(&db).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // (b) b'B' sharing seq with owner fails Layer 2.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        let mut owner_b = WriteBatch::new();
        owner_b.put(
            b"owner",
            recovery_tail::owner_value(MS146_PATH, 2, recovery_tail::Continuation::Normal, 0),
        );
        let row = Row::C(1, "North".into());
        owner_b.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, owner_b).await?;
        flush_memtable(&db).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // (c) Body::Seed with b'B' key (counts[3] != 0) fails Layer 1.
    {
        subscription::test_key();
        let store = Arc::new(InMemory::new());
        let db = open_mem(MS146_PATH, store.clone()).await?;
        let mut engine = make_engine()?;
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms146()?;
        let row = Row::C(1, "North".into());
        let mut seed = state.apply(&mut engine, &tx(1, vec![ins(row.clone())]))?;
        seed.put(
            b"owner",
            recovery_tail::owner_value(MS146_PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        seed.put(
            lifecycle::snapshot_key(1, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, seed).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // (d) b'B' on Drop and skipped tombstone after Cancel both fail closed.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        // Write Cancel 0head WITHOUT b'B' tombstones (skipped tombstone -> fails Layer 1 & Layer 3).
        state.select(Control::Cancel(1), 1)?;
        let mut skipped = WriteBatch::new();
        skipped.put(b"0head", state.encode_head()?);
        append(&db, skipped).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        let mut cold = make_engine()?;
        assert!(
            State::restore_mode_ms146(&db, &mut cold, Some(5), NativeFormat::Ms146)
                .await
                .is_err()
        );
        db.close().await?;
    }

    // (e) b'B' entry paired with Control::Drop fails closed.
    {
        let (db, store, mut state, _engine) = seed_store(
            MS146_PATH,
            true,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        assert!(state.run_step(1, true)?);
        state.select(Control::Activate(1, SourceEnd(1)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        state.select(Control::Drop(2, 1, SourceEnd(1)), 1)?;
        let mut bad_drop = state.control_batch()?.0;
        let row = Row::C(1, "North".into());
        bad_drop.put(
            lifecycle::snapshot_key(2, row.key()),
            serde_json::to_vec(&row)?,
        );
        append(&db, bad_drop).await?;
        assert!(
            recovery_tail::verify(store, MS146_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }
    Ok(())
}

async fn reopen_after_updates(
    db: Db,
    store: Arc<InMemory>,
    format: NativeFormat,
    query: ApplicationQuery,
) -> Outcome<(Db, State, Engine<'static>)> {
    let path = if format == NativeFormat::Ms146 {
        MS146_PATH
    } else {
        MS140_PATH
    };
    let mut cold = make_engine()?;
    cold.counters.begin_work();
    cold.counters.charge_work(subscription::TURN_WORK)?;
    cold.counters
        .charge_work(lifecycle::activation_work_for_format(false, format)?)?;
    cold.counters.charge_read_work(cold.init_work()?)?;
    recovery_tail::verify_with_work(store.clone(), path, &db.manifest(), &mut cold.counters)
        .await?
        .check_definition(Some(query))?;
    db.close().await?;
    let db = open_mem(path, store).await?;
    let resumed = State::restore_mode_ms146(&db, &mut cold, Some(5), format).await?;
    Ok((db, resumed, cold))
}

fn repeated_order_updates(end: u64, text: &str) -> Tx {
    let order = |n| Row::O(i64::MIN, i64::MIN, n);
    tx(
        end,
        (0..32)
            .map(|i| Change {
                note: Some(((i > 0).then(|| text.repeat(32)), Some(text.repeat(32)))),
                ..upd(order(9998 + i % 2), order(9999 - i % 2))
            })
            .collect(),
    )
}

#[tokio::test]
async fn escaped_receipt_with_pending_replacement() -> Outcome<()> {
    use super::delivery::{delivery_control, lifecycle_control};
    let region = "\u{1}".repeat(32);
    let order = |n| Row::O(i64::MIN, i64::MIN, n);
    for (text, pending) in [("a", true), ("\u{1}", false), ("\u{1}", true)] {
        let rows = (0..31)
            .map(|i| Row::C(i64::MIN + i, region.clone()))
            .chain([order(9998)])
            .collect();
        let (db, store, mut s, mut engine) =
            seed_store(MS140_PATH, false, ApplicationQuery::Left, rows).await?;
        delivery_control(&db, &mut s, "grant 0 1 1").await?;
        lifecycle_control(&db, &mut s, Control::Build(1, 0, SourceEnd(1))).await?;
        assert!(s.run_step(1, true)?);
        lifecycle_control(&db, &mut s, Control::Activate(1, SourceEnd(1))).await?;
        let (page, _) = delivery_control(&db, &mut s, "sub 0 0 1 register").await?;
        let pull = format!("sub 0 1 0 pull {}", page["token"].as_str().unwrap());
        let frame = s.delivery_request(&pull, subscription::now()?)?;
        let rows = format!("sub 0 1 0 pull {}", frame.0["token"].as_str().unwrap());
        let snapshot = s.delivery_request(&rows, subscription::now()?)?;
        assert_eq!(
            snapshot.0["rows"],
            serde_json::json!([[region, 1, "9998", 1]])
        );
        if pending {
            lifecycle_control(&db, &mut s, Control::Build(2, 1, SourceEnd(1))).await?;
        }
        // The same receipt is retained in the pending tail. JSON expands each
        // control byte sixfold, while the original source transaction fits.
        let updates = repeated_order_updates(2, text);
        append(&db, s.apply_bound(&mut engine, &updates, SOURCE, 2)?).await?;
        drop((s, engine));
        let (db, mut resumed, mut cold) =
            reopen_after_updates(db, store, NativeFormat::Legacy, ApplicationQuery::Left).await?;
        assert_eq!(resumed.sequence.0, 2);
        assert_eq!(resumed.read("view")["generation"], 1);
        assert_eq!(
            resumed.delivery_request(&pull, subscription::now()?)?,
            frame
        );
        assert_eq!(
            resumed.delivery_request(&rows, subscription::now()?)?,
            snapshot
        );
        assert_eq!(resumed.pending(), pending && text == "a");
        if pending && text != "a" {
            let status = resumed.status();
            assert_eq!(status["operation"], 2);
            assert_eq!(status["status"], "cancelled");
            assert_eq!(status["reason"], "capacity");
            let end = super::delivery::pull_end(&mut resumed, 0, page["token"].as_str().unwrap())?;
            let ack = format!("sub 0 1 2 ack {end}");
            assert_eq!(
                delivery_control(&db, &mut resumed, &ack).await?.0["status"],
                "acked"
            );
            let tail = format!("sub 0 1 0 pull {end}");
            let (begin, _) = resumed.delivery_request(&tail, subscription::now()?)?;
            assert_eq!(begin["sequence"], 2);
            assert_eq!(begin["snapshot"], false);
        }
        assert!(
            resumed
                .apply_bound(&mut cold, &updates, SOURCE, 2)?
                .is_empty()
        );
        // A rejected attempt discards its private engine.
        let mut rejected = make_engine()?;
        let mut check = State::restore_mode(&db, &mut rejected, Some(5)).await?;
        let mut conflict = updates.clone();
        conflict.changes[0].note = Some((None, Some("changed".into())));
        assert_eq!(
            check
                .apply_bound(&mut rejected, &conflict, SOURCE, 2)
                .err()
                .unwrap()
                .to_string(),
            "conflicting replay"
        );
        drop((check, rejected));
        let next = tx(
            3,
            vec![Change {
                note: Some((Some(text.repeat(32)), None)),
                ..upd(order(9998), order(9999))
            }],
        );
        cold.counters.begin_work();
        append(&db, resumed.apply_bound(&mut cold, &next, SOURCE, 2)?).await?;
        assert_eq!(
            resumed.read("sales")["rows"],
            serde_json::json!([[region, 1, "9999"]])
        );
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn escaped_receipt_releases_keyed_snapshot_in_the_source_batch() -> Outcome<()> {
    use super::delivery::lifecycle_control;
    let rows: Vec<_> = (1u8..=21)
        .filter(|n| !matches!(n, 8..=10 | 12 | 13))
        .enumerate()
        .flat_map(|(i, ch)| {
            let id = i64::MIN + i as i64;
            [
                Row::C(id, char::from(ch).to_string().repeat(32)),
                Row::O(id, id, 9998),
            ]
        })
        .collect();
    assert_eq!(rows.len(), 32);
    let (db, store, mut s, mut engine) = seed_store(
        MS146_PATH,
        true,
        ApplicationQuery::RegionalSales,
        rows[..8].to_vec(),
    )
    .await?;
    for (i, part) in rows[8..].chunks(8).enumerate() {
        append(
            &db,
            s.apply_bound(
                &mut engine,
                &tx(i as u64 + 2, part.iter().cloned().map(ins).collect()),
                SOURCE,
                1,
            )?,
        )
        .await?;
    }
    lifecycle_control(&db, &mut s, Control::Build(1, 0, SourceEnd(4))).await?;
    assert!(s.run_step(1, true)?);
    lifecycle_control(&db, &mut s, Control::Activate(1, SourceEnd(4))).await?;
    lifecycle_control(&db, &mut s, Control::Build(2, 1, SourceEnd(4))).await?;
    assert_eq!(count_live_b_keys(&db).await?, 32);
    let updates = repeated_order_updates(5, "\u{1}");
    append(&db, s.apply_bound(&mut engine, &updates, SOURCE, 2)?).await?;
    assert_eq!(s.status()["status"], "cancelled");
    assert_eq!(count_live_b_keys(&db).await?, 0);
    drop((s, engine));
    let (db, resumed, _) = reopen_after_updates(
        db,
        store,
        NativeFormat::Ms146,
        ApplicationQuery::RegionalSales,
    )
    .await?;
    assert_eq!(resumed.status()["reason"], "capacity");
    assert_eq!(resumed.read("view")["generation"], 1);
    db.close().await?;
    Ok(())
}
