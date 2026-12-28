use super::*;
use crate::native::{
    DELIVERY_LIMITS, LIMITS, MS147_AGGREGATE_LIMITS, MS147_LIMITS, MS147_RECOVERY_WORK,
    NativeFormat, aggregate_limits, direct, parse_ms147_profile, recovery_budget, recovery_drain,
    recovery_tail,
    state::{
        MS147_MAX_ORDERS, MS147_SOURCE_BYTES, MS147_SOURCE_ROWS,
        direct::{Check, Mutation, Table, mutation_digest},
        lifecycle::{self, Control},
        seed_receipt_from_rows,
    },
    subscription,
    view::{Plan, View},
};
use rock_sql::ApplicationQuery;
use slatedb::{CompactorBuilder, WriteBatch};
use std::collections::BTreeMap;
use std::env::VarError;
use std::time::Duration;

const MS147_PATH: &str = "ms147-v1/test";
const MS147_DIRECT_PATH: &str = "ms147-v1/direct-test";
const MS146_PATH: &str = "ms146-v1/test";
const MS140_PATH: &str = "ms140-v2/test";

fn make_engine(format: NativeFormat, work_budget: usize) -> Outcome<Engine<'static>> {
    static PROFILE: std::sync::OnceLock<(rock_algebra::Plan, [rock_meta::RelationSchema; 2])> =
        std::sync::OnceLock::new();
    let (plan, schemas) = PROFILE.get_or_init(|| crate::w1g_profile().unwrap());
    let limits = if format == NativeFormat::Ms147 {
        MS147_LIMITS
    } else {
        DELIVERY_LIMITS
    };
    Ok(Engine {
        sales: JoinCountEngine::new(plan, limits).map_err(|_| "sales engine")?,
        filtered: Some(JoinCountEngine::new(plan, limits).map_err(|_| "filtered engine")?),
        schemas: schemas.clone(),
        counters: Counters::with_work_budget(work_budget),
    })
}

fn plain_settings() -> Settings {
    Settings {
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: None,
        l0_max_ssts: 64,
        l0_max_ssts_per_key: 64,
        ..Default::default()
    }
}

async fn open_mem(path: &str, store: Arc<InMemory>) -> Outcome<Db> {
    Ok(Db::builder(path, store)
        .with_settings(plain_settings())
        .build()
        .await?)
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

fn fixture_1024(customer_count: usize, order_count: usize) -> Vec<Row> {
    let mut rows = Vec::with_capacity(customer_count + order_count);
    for id in 0..customer_count {
        rows.push(Row::C(id as i64, format!("R{:031}", id % 16)));
    }
    for id in 0..order_count {
        rows.push(Row::O(10_000 + id as i64, id as i64, 2));
    }
    rows
}

fn exact_byte_fixture(escaped_replacements: usize, short_replacements: usize) -> Vec<Row> {
    let mut regions = vec!['R'; 992 * 32];
    for slot in regions.iter_mut().take(escaped_replacements) {
        *slot = '\u{1}';
    }
    for slot in regions
        .iter_mut()
        .skip(escaped_replacements)
        .take(short_replacements)
    {
        *slot = '\n';
    }
    (0..992)
        .map(|id| {
            Row::C(
                id,
                regions[id as usize * 32..id as usize * 32 + 32]
                    .iter()
                    .collect(),
            )
        })
        .chain((0..32).map(|id| {
            // Place order 31 on customer 64 ("R" region) so no single region
            // exceeds Target::Sales's preserved 31-order-per-region delivery cap
            // while preserving exact 65,536-byte canonical serialization.
            let customer_id = if id == 31 { 64 } else { id };
            Row::O(10_000 + id, customer_id, 2)
        }))
        .collect()
}

async fn seed_store(
    path: &str,
    format: NativeFormat,
    query: ApplicationQuery,
    rows: Vec<Row>,
) -> Outcome<(Db, Arc<InMemory>, State, Engine<'static>)> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let db = open_mem(path, store.clone()).await?;
    let mut engine = make_engine(format, aggregate_limits(format).work)?;
    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(query);
    state.init_delivery("test")?;
    match format {
        NativeFormat::Legacy => {}
        NativeFormat::Ms146 => state.init_ms146()?,
        NativeFormat::Ms147 => state.init_ms147()?,
    }
    let mut batch = state.apply(&mut engine, &tx(1, rows.into_iter().map(ins).collect()))?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(path, 1, recovery_tail::Continuation::Normal, 1080),
    );
    append(&db, batch).await?;
    if format == NativeFormat::Ms147 {
        profile_build_checkpoint(&db).await?;
    }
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
async fn ms147_selector_prefix_and_three_way_format_isolation() -> Outcome<()> {
    subscription::test_key();

    // 1. Profile selector positive & negative controls.
    assert!(!parse_ms147_profile(
        Err(VarError::NotPresent),
        false,
        false,
        Err(VarError::NotPresent)
    )?);
    assert!(parse_ms147_profile(
        Ok("1".into()),
        true,
        true,
        Err(VarError::NotPresent)
    )?);
    assert!(parse_ms147_profile(Ok("1".into()), false, true, Err(VarError::NotPresent)).is_err());
    assert!(parse_ms147_profile(Ok("1".into()), true, false, Err(VarError::NotPresent)).is_err());
    assert!(parse_ms147_profile(Ok("0".into()), true, true, Err(VarError::NotPresent)).is_err());
    assert!(parse_ms147_profile(Ok("2".into()), true, true, Err(VarError::NotPresent)).is_err());
    assert!(parse_ms147_profile(Ok("true".into()), true, true, Err(VarError::NotPresent)).is_err());
    assert!(parse_ms147_profile(Ok("1".into()), true, true, Ok("1".into())).is_err());
    assert!(parse_ms147_profile(Ok("1".into()), true, true, Ok("0".into())).is_err());

    // 2. Format bounds remain strictly isolated from Legacy / Ms146.
    assert_eq!(aggregate_limits(NativeFormat::Legacy).work, 100_000_000);
    assert_eq!(aggregate_limits(NativeFormat::Ms146).work, 100_000_000);
    assert_eq!(aggregate_limits(NativeFormat::Ms147).work, 4_000_000_000);
    assert_eq!(MS147_AGGREGATE_LIMITS.state_rows, 7_392);
    assert_eq!(MS147_AGGREGATE_LIMITS.bytes, 32 << 20);
    assert_eq!(MS147_LIMITS.work, 1_500_000_000);
    assert_eq!(MS147_RECOVERY_WORK, 2_000_000_000);
    assert_eq!(LIMITS.work, 100_000_000);
    assert_eq!(DELIVERY_LIMITS.work, 40_000_000);
    assert_eq!(NativeFormat::Legacy.online_source_rows(), 32);
    assert_eq!(NativeFormat::Ms146.online_source_rows(), 32);
    assert_eq!(NativeFormat::Ms147.online_source_rows(), 1_024);
    assert_eq!(NativeFormat::Legacy.max_batch_rows(), 771);
    assert_eq!(NativeFormat::Ms146.max_batch_rows(), 771);
    assert_eq!(NativeFormat::Ms147.max_batch_rows(), 1_185);
    assert_eq!(NativeFormat::Legacy.max_capture_rows(), 770);
    assert_eq!(NativeFormat::Ms146.max_capture_rows(), 770);
    assert_eq!(NativeFormat::Ms147.max_capture_rows(), 2_114);

    // 3. State::init_ms147 refuses double-init with ms146 or missing prerequisites.
    {
        let mut s = State::new_overlap(SOURCE.into(), 5);
        assert!(s.init_ms147().is_err());
        s.init_application(ApplicationQuery::Semi);
        assert!(s.init_ms147().is_err());
        s.init_delivery("test")?;
        s.init_ms146()?;
        assert!(s.init_ms147().is_err());
    }
    {
        let mut s = State::new_overlap(SOURCE.into(), 5);
        s.init_application(ApplicationQuery::Semi);
        s.init_delivery("test")?;
        s.init_ms147()?;
        assert!(s.init_ms146().is_err());
    }

    // 4. 3x3 cross-format isolation across durable stores, recovery_tail and restore.
    let small = vec![Row::C(1, "North".into()), Row::O(1, 1, 50)];
    let (db147, store147, _, _) = seed_store(
        MS147_PATH,
        NativeFormat::Ms147,
        ApplicationQuery::Semi,
        small.clone(),
    )
    .await?;
    let (db146, store146, _, _) = seed_store(
        MS146_PATH,
        NativeFormat::Ms146,
        ApplicationQuery::Semi,
        small.clone(),
    )
    .await?;
    let (db140, store140, _, _) = seed_store(
        MS140_PATH,
        NativeFormat::Legacy,
        ApplicationQuery::Semi,
        small,
    )
    .await?;

    // Each store succeeds only under its own format.
    recovery_tail::verify(store147.clone(), MS147_PATH, &db147.manifest()).await?;
    recovery_tail::verify(store146.clone(), MS146_PATH, &db146.manifest()).await?;
    recovery_tail::verify(store140.clone(), MS140_PATH, &db140.manifest()).await?;

    // Every cross-format restore attempt MUST fail closed.
    for (db, wrong_fmt) in [
        (&db147, NativeFormat::Legacy),
        (&db147, NativeFormat::Ms146),
        (&db146, NativeFormat::Legacy),
        (&db146, NativeFormat::Ms147),
        (&db140, NativeFormat::Ms146),
        (&db140, NativeFormat::Ms147),
    ] {
        let mut engine = make_engine(wrong_fmt, MS147_RECOVERY_WORK)?;
        assert!(
            State::restore_mode_ms146(db, &mut engine, Some(5), wrong_fmt)
                .await
                .is_err()
        );
    }

    // Wrong prefix in recovery_tail::verify fails closed.
    assert!(
        recovery_tail::verify(store147.clone(), MS146_PATH, &db147.manifest())
            .await
            .is_err()
    );
    assert!(
        recovery_tail::verify(store147.clone(), MS140_PATH, &db147.manifest())
            .await
            .is_err()
    );
    assert!(
        recovery_tail::verify(store146.clone(), MS147_PATH, &db146.manifest())
            .await
            .is_err()
    );
    assert!(
        recovery_tail::verify(store140.clone(), MS147_PATH, &db140.manifest())
            .await
            .is_err()
    );

    // Direct identities & generation tokens are 3-way isolated.
    let id140 = direct::source_identity("app", NativeFormat::Legacy);
    let id146 = direct::source_identity("app", NativeFormat::Ms146);
    let id147 = direct::source_identity("app", NativeFormat::Ms147);
    assert_eq!(id140, "direct-ms140:app:1");
    assert_eq!(id146, "direct-ms146:app:1");
    assert_eq!(id147, "direct-ms147:app:1");
    let t140 = direct::generation_token("app", 1, NativeFormat::Legacy)?;
    let t146 = direct::generation_token("app", 1, NativeFormat::Ms146)?;
    let t147 = direct::generation_token("app", 1, NativeFormat::Ms147)?;
    assert_ne!(t140, t146);
    assert_ne!(t140, t147);
    assert_ne!(t146, t147);

    // Tampering ms147 flag on a sealed 0head breaks seal HMAC and fails restore.
    let head = db147.get(b"0head").await?.ok_or("missing head")?;
    let mut json_head: serde_json::Value = serde_json::from_slice(&head)?;
    json_head[0]["ms147"] = json!(false);
    json_head[0]["ms146"] = json!(true);
    let mut bad = WriteBatch::new();
    bad.put(b"0head", serde_json::to_vec(&json_head)?);
    append(&db147, bad).await?;
    let mut engine = make_engine(NativeFormat::Ms146, MS147_RECOVERY_WORK)?;
    assert!(
        State::restore_mode_ms146(&db147, &mut engine, Some(5), NativeFormat::Ms146)
            .await
            .is_err()
    );

    db147.close().await?;
    db146.close().await?;
    db140.close().await?;
    Ok(())
}

#[tokio::test]
async fn ms147_seed_receipt_semantics_and_three_layer_tamper_controls() -> Outcome<()> {
    subscription::test_key();

    // 1. Empty seed (0 rows) is valid with canonical SeedReceipt { count: 0, encoded_bytes: 0 }.
    {
        let (db, store, state, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            vec![],
        )
        .await?;
        let seed = state.seed_receipt().ok_or("missing empty seed receipt")?;
        assert_eq!(seed.count, 0);
        assert_eq!(seed.encoded_bytes, 0);
        assert_eq!(*seed, seed_receipt_from_rows(std::iter::empty::<&Row>())?);
        assert!(state.receipt_changes().is_empty());
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        recovery_tail::verify_with_versions(store, MS147_PATH, &db.manifest(), Some(&mut counters))
            .await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(resumed.source_rows(), 0);
        assert_eq!(resumed.seed_receipt(), Some(seed));
        db.close().await?;
    }

    // 2. 32-row control seed passes Layer 1/2/3 recovery cleanly.
    {
        let rows32 = fixture_1024(24, 8);
        let (db, store, state, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            rows32,
        )
        .await?;
        assert_eq!(state.source_rows(), 32);
        recovery_tail::verify(store, MS147_PATH, &db.manifest()).await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(resumed.source_rows(), 32);
        db.close().await?;
    }

    // 3. 1,024-row seed: replay dedup, conflicting replay, seq-1 warmup control,
    // and seq-2 transition dropping SeedReceipt and validating ordinary receipt overlay.
    let rows = fixture_1024(992, 32);
    let (db, store, mut state, mut engine) = seed_store(
        MS147_PATH,
        NativeFormat::Ms147,
        ApplicationQuery::Semi,
        rows.clone(),
    )
    .await?;
    let expected_seed = seed_receipt_from_rows(rows.iter())?;
    assert_eq!(state.seed_receipt(), Some(&expected_seed));
    assert!(state.receipt_changes().is_empty());
    let head_bytes = db.get(b"0head").await?.ok_or("missing head")?.len();
    assert!(
        head_bytes < 16 << 10,
        "compact seed head was {head_bytes} bytes"
    );

    // Re-submitting seq 1 on an ms110 stream is refused fail-closed.
    assert_eq!(
        state
            .apply_bound(
                &mut engine,
                &tx(1, rows.iter().cloned().map(ins).collect()),
                SOURCE,
                1,
            )
            .unwrap_err()
            .to_string(),
        "invalid stream binding or transaction"
    );
    assert!(
        state
            .apply(&mut engine, &tx(1, rows.iter().cloned().map(ins).collect()))
            .is_err()
    );

    // Warmup control at seq == 1 preserves SeedReceipt across same_source.
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    assert_eq!(state.seed_receipt(), Some(&expected_seed));
    let (build_batch, build_rows) = state.control_batch()?;
    assert_eq!(build_rows, 1_025);
    append(&db, build_batch).await?;
    profile_build_checkpoint(&db).await?;

    // Verify seq-1 seed + seq-1 warmup control passes Layer 1/2/3.
    {
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        recovery_tail::verify_with_versions(
            store.clone(),
            MS147_PATH,
            &db.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert!(resumed.pending());
        assert_eq!(resumed.seed_receipt(), Some(&expected_seed));
    }

    // Sequence-2 ordinary update clears SeedReceipt and resumes ordinary receipt validation.
    let updated_row = Row::O(10_000, 0, 5);
    let tx2 = tx(2, vec![upd(Row::O(10_000, 0, 2), updated_row)]);
    let data = state.apply_bound(&mut engine, &tx2, SOURCE, 1)?;
    assert!(state.seed_receipt().is_none());
    assert_eq!(state.receipt_changes().len(), 1);
    // Exact replay at seq 2 is idempotent (empty WriteBatch).
    assert!(state.apply_bound(&mut engine, &tx2, SOURCE, 1)?.is_empty());
    // Conflicting replay at seq 2 fails closed.
    assert_eq!(
        state
            .apply_bound(
                &mut engine,
                &tx(2, vec![upd(Row::O(10_000, 0, 2), Row::O(10_000, 0, 99))]),
                SOURCE,
                1,
            )
            .unwrap_err()
            .to_string(),
        "conflicting replay"
    );
    append(&db, data).await?;
    {
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        recovery_tail::verify_with_versions(
            store.clone(),
            MS147_PATH,
            &db.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert!(resumed.seed_receipt().is_none());
        assert_eq!(resumed.source_rows(), 1_024);
    }
    db.close().await?;

    // 4. Layer 1 & Layer 3 tamper controls on sequence-1 seed.
    // 4a: Swapped source row payload in live keyspace (digest mismatch).
    {
        let (db, _store, _, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(32, 4),
        )
        .await?;
        let swapped = Row::C(0, "Z".repeat(32));
        let mut tamper = WriteBatch::new();
        tamper.put(swapped.key(), serde_json::to_vec(&swapped)?);
        append(&db, tamper).await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        assert!(
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147)
                .await
                .is_err()
        );
        db.close().await?;
    }

    // 4b: Missing one source row in uncompacted seed WAL fails Layer 1 verify.
    {
        let store = Arc::new(InMemory::new());
        let db = open_mem(MS147_PATH, store.clone()).await?;
        let mut eng = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let mut st = State::new_overlap(SOURCE.into(), 5);
        st.init_application(ApplicationQuery::Semi);
        st.init_delivery("test")?;
        st.init_ms147()?;
        let base_rows = vec![Row::C(1, "North".into()), Row::C(2, "South".into())];
        let mut batch = st.apply(&mut eng, &tx(1, base_rows.into_iter().map(ins).collect()))?;
        batch.delete(Row::C(2, "South".into()).key());
        batch.put(
            b"owner",
            recovery_tail::owner_value(MS147_PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        append(&db, batch).await?;
        assert!(
            recovery_tail::verify(store, MS147_PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }

    // 4c: Inline receipt.2 non-empty at seq 1 or seed present at seq 2 fails preflight.
    {
        let (db, _, state, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            vec![Row::C(1, "North".into())],
        )
        .await?;
        let head = db.get(b"0head").await?.ok_or("missing head")?;
        let mut bad_inline: serde_json::Value = serde_json::from_slice(&head)?;
        bad_inline[0]["receipt"][2] = json!([{"old": null, "new": {"C": [1, "North"]}}]);
        assert!(
            lifecycle::preflight::preflight(
                &serde_json::to_vec(&bad_inline)?,
                NativeFormat::Ms147,
            )
            .is_err()
        );

        let mut bad_seq2: serde_json::Value = serde_json::from_slice(&head)?;
        bad_seq2[0]["sequence"] = json!(2);
        assert!(
            lifecycle::preflight::preflight(&serde_json::to_vec(&bad_seq2)?, NativeFormat::Ms147,)
                .is_err()
        );
        assert!(state.seed_receipt().is_some());
        db.close().await?;
    }

    Ok(())
}

#[tokio::test]
async fn ms147_cardinality_order_cap_byte_cap_and_ordinary_tx_bounds() -> Outcome<()> {
    subscription::test_key();

    // 1. 1,025th source row refused on seed; 10,000-row static refusal leaves empty store.
    for excess in [1_025usize, 10_000usize] {
        let mut engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms147()?;
        let rows: Vec<Change> = (0..excess)
            .map(|id| ins(Row::C(id as i64, "N".into())))
            .collect();
        assert!(state.apply(&mut engine, &tx(1, rows)).is_err());
    }

    // 2. 1,024 rows admitted; 1,025th row on ordinary insert refused; delete+insert=1,024 succeeds.
    {
        let rows = fixture_1024(992, 32);
        let (db, _, mut state, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            rows,
        )
        .await?;
        let mut probe_state = State::restore_mode_ms146(
            &db,
            &mut make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?,
            Some(5),
            NativeFormat::Ms147,
        )
        .await?;
        let mut probe_engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let _ =
            State::restore_mode_ms146(&db, &mut probe_engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(
            probe_state
                .apply_bound(
                    &mut probe_engine,
                    &tx(2, vec![ins(Row::C(50_000, "Overflow".into()))]),
                    SOURCE,
                    1,
                )
                .unwrap_err()
                .to_string(),
            "source capacity"
        );
        // Delete 1 customer + insert 1 customer keeps cardinality at 1,024.
        let swap = state.apply_bound(
            &mut engine,
            &tx(
                2,
                vec![
                    del(Row::C(991, format!("R{:031}", 991 % 16))),
                    ins(Row::C(50_001, "R0000000000000000000000000000000".into())),
                ],
            ),
            SOURCE,
            1,
        )?;
        assert_eq!(state.source_rows(), MS147_SOURCE_ROWS);
        append(&db, swap).await?;
        db.close().await?;
    }

    // 3. 32-order cap enforced on seed, ordinary apply, under quarantine, and cold restore.
    {
        // 3a. Seed with 33 orders refused even with total rows < 1,024.
        let mut engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("test")?;
        state.init_ms147()?;
        let rows33: Vec<Change> = fixture_1024(100, 33).into_iter().map(ins).collect();
        assert_eq!(
            state
                .apply(&mut engine, &tx(1, rows33))
                .unwrap_err()
                .to_string(),
            "MS-147 order capacity"
        );
    }
    {
        // 3b. Ordinary apply with 33rd order refused even when total rows < 1,024.
        let (db, _, mut state, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(100, 32),
        )
        .await?;
        assert_eq!(
            state
                .apply_bound(
                    &mut engine,
                    &tx(2, vec![ins(Row::O(99_999, 0, 2))]),
                    SOURCE,
                    1,
                )
                .unwrap_err()
                .to_string(),
            "MS-147 order capacity"
        );

        // 3c. Quarantine orders group (amount = 10_000 triggers order projection overflow -> failed = Some),
        // then verify 33rd order is STILL refused independently of quarantine / paired.len()!
        let mut q_engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let mut q_state =
            State::restore_mode_ms146(&db, &mut q_engine, Some(5), NativeFormat::Ms147).await?;
        q_engine
            .counters
            .set_work_budget(MS147_AGGREGATE_LIMITS.work);
        let q_batch = q_state.apply_bound(
            &mut q_engine,
            &tx(
                2,
                vec![upd(Row::O(10_000, 0, 2), Row::O(10_000, 0, 10_000))],
            ),
            SOURCE,
            1,
        )?;
        assert!(
            q_state.failed.is_some(),
            "orders group should be quarantined"
        );
        append(&db, q_batch).await?;

        assert_eq!(
            q_state
                .apply_bound(
                    &mut q_engine,
                    &tx(3, vec![ins(Row::O(99_998, 0, 2))]),
                    SOURCE,
                    1,
                )
                .unwrap_err()
                .to_string(),
            "MS-147 order capacity"
        );

        // 3d. Cold recovery of quarantined store with a tampered 33rd order fails in State::verify.
        let extra = Row::O(99_997, 0, 2);
        let mut bad = WriteBatch::new();
        bad.put(extra.key(), serde_json::to_vec(&extra)?);
        let head = db.get(b"0head").await?.ok_or("missing head")?;
        let mut v: serde_json::Value = serde_json::from_slice(&head)?;
        v[1][0] = json!(133);
        bad.put(b"0head", serde_json::to_vec(&v)?);
        append(&db, bad).await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        assert!(
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147)
                .await
                .is_err()
        );
        db.close().await?;
    }

    // 4. Exact 65,536-byte canonical live source cap vs 65,537-byte refusal on seed & ordinary update.
    {
        let exact = exact_byte_fixture(2_046, 2);
        let over = exact_byte_fixture(2_046, 3);
        assert_eq!(
            seed_receipt_from_rows(exact.iter())?.encoded_bytes,
            MS147_SOURCE_BYTES
        );
        assert!(seed_receipt_from_rows(over.iter()).is_err());

        // Seed with exact 65,536 bytes succeeds and recovers cleanly.
        let (db, store, mut state, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            exact.clone(),
        )
        .await?;
        recovery_tail::verify(store, MS147_PATH, &db.manifest()).await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let restored =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(restored.source_rows(), 1_024);

        // Ordinary update pushing live source bytes from 65,536 -> 65,537 fails closed!
        let old_c = exact[64].clone();
        let Row::C(cid, region) = &old_c else {
            return Err("expected customer".into());
        };
        assert_eq!(region.as_bytes()[0], b'R');
        let mut heavier = region.clone();
        heavier.replace_range(0..1, "\n");
        let new_c = Row::C(*cid, heavier);
        assert_eq!(
            state
                .apply_bound(
                    &mut engine,
                    &tx(2, vec![upd(old_c.clone(), new_c.clone())]),
                    SOURCE,
                    1
                )
                .unwrap_err()
                .to_string(),
            "MS-147 source byte capacity"
        );

        // Cold restore also enforces the 65,536-byte live source cap (tampering customer 64 to push
        // live bytes to 65,537 fails closed in State::restore_mode_for_request_inner).
        let mut tamper = WriteBatch::new();
        tamper.put(new_c.key(), serde_json::to_vec(&new_c)?);
        append(&db, tamper).await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        assert_eq!(
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147)
                .await
                .err()
                .ok_or("expected cold live byte capacity error")?
                .to_string(),
            "MS-147 source byte capacity"
        );
        db.close().await?;
    }

    // 5. Ordinary transaction bounds preserved: 33 changes refused at seq == 2.
    {
        let (db, _, mut state, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(100, 10),
        )
        .await?;
        let changes33: Vec<Change> = (200..233).map(|id| ins(Row::C(id, "N".into()))).collect();
        assert!(
            state
                .apply_bound(&mut engine, &tx(2, changes33), SOURCE, 1)
                .is_err()
        );
        db.close().await?;
    }

    assert_eq!(MS147_MAX_ORDERS, 32);
    Ok(())
}

#[tokio::test]
async fn ms147_production_indexed_lifecycle_delivery_drain_and_compaction() -> Outcome<()> {
    subscription::test_key();
    let rows = fixture_1024(992, 32);
    let (db, store, mut state, mut engine) = seed_store(
        MS147_PATH,
        NativeFormat::Ms147,
        ApplicationQuery::Semi,
        rows.clone(),
    )
    .await?;

    // 1. Build(1, 0, 1) -> 1,025 rows (0head + 1,024 b'B') + profile_build_checkpoint.
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    let (build_batch, build_rows) = state.control_batch()?;
    assert_eq!(build_rows, 1_025);
    append(&db, build_batch).await?;
    profile_build_checkpoint(&db).await?;
    assert_eq!(count_live_b_keys(&db).await?, 1_024);

    // 2. Apply 4 ordinary updates while pending.
    let mut current_orders: Vec<Row> = (0..32).map(|id| Row::O(10_000 + id, id, 2)).collect();
    for step in 0..4u64 {
        let old = current_orders[step as usize].clone();
        let new = Row::O(10_000 + step as i64, step as i64, 4 + step as i64);
        current_orders[step as usize] = new.clone();
        let batch =
            state.apply_bound(&mut engine, &tx(2 + step, vec![upd(old, new)]), SOURCE, 1)?;
        assert!(state.pending());
        append(&db, batch).await?;
    }

    // 3. Cold reopen while pending under 2B recovery budget + capture up to 2,114 rows.
    let captured = recovery_tail::capture(&db, NativeFormat::Ms147).await?;
    assert!(captured.len() > 2_048 && captured.len() <= 2_114);
    {
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        let (verified, versions_left) = recovery_tail::verify_with_versions(
            store.clone(),
            MS147_PATH,
            &db.manifest(),
            Some(&mut counters),
        )
        .await?;
        assert!(verified.seq >= 6);
        assert!(versions_left < recovery_tail::ONLINE_VERSIONS);
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert!(resumed.pending());
        assert_eq!(resumed.pending_tail_len(), Some(4));
        assert!(resumed.run_step(1, true)?);
        resumed.select(Control::Activate(1, SourceEnd(5)), 1)?;
        let (act_batch, act_rows) = resumed.control_batch()?;
        assert_eq!(act_rows, 1_025);
        append(&db, act_batch).await?;
        assert_eq!(count_live_b_keys(&db).await?, 0);
        assert_eq!(resumed.read("view")["plan"], json!("indexed"));
        assert_eq!(resumed.read("view")["generation"], json!(1));
    }

    // 4. Cold reopen AFTER activation exercises chunked-by-32 restore_view + O(N log N) verify
    // + affected-key locality on first post-recovery update (copied_images == 0).
    {
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        recovery_tail::verify_with_versions(
            store.clone(),
            MS147_PATH,
            &db.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        cold_engine
            .counters
            .set_work_budget(MS147_AGGREGATE_LIMITS.work);
        assert_eq!(resumed.read("view")["plan"], json!("indexed"));
        let old = current_orders[4].clone();
        let new = Row::O(10_004, 4, 9);
        current_orders[4] = new.clone();
        let batch =
            resumed.apply_bound(&mut cold_engine, &tx(6, vec![upd(old, new)]), SOURCE, 1)?;
        assert_eq!(
            resumed.status()["access"]["copied_images"],
            json!(0),
            "MS-147 warm update must not copy source images"
        );
        append(&db, batch).await?;
        state = resumed;
        engine = cold_engine;
    }

    // 5. Replacement Build(2, 1, 6) stays Plan::Indexed -> 4 tails + 5th tail triggers inline cancel
    // emitting all 1,024 b'B' tombstones atomically within <= 1,185 batch_rows / <= 1,153 wal_rows.
    state.select(Control::Build(2, 1, SourceEnd(6)), 1)?;
    let (rep_batch, rep_rows) = state.control_batch()?;
    assert_eq!(rep_rows, 1_025);
    append(&db, rep_batch).await?;
    profile_build_checkpoint(&db).await?;
    assert_eq!(count_live_b_keys(&db).await?, 1_024);

    for step in 0..4u64 {
        let idx = 5 + step as usize;
        let old = current_orders[idx].clone();
        let new = Row::O(10_000 + idx as i64, idx as i64, 10 + step as i64);
        current_orders[idx] = new.clone();
        let batch =
            state.apply_bound(&mut engine, &tx(7 + step, vec![upd(old, new)]), SOURCE, 1)?;
        assert!(state.pending());
        append(&db, batch).await?;
    }
    // 5th tail triggers inline cancellation + 1,024 b'B' tombstones in one batch!
    let old = current_orders[9].clone();
    let new = Row::O(10_009, 9, 25);
    current_orders[9] = new.clone();
    let cancel_batch = state.apply_bound(&mut engine, &tx(11, vec![upd(old, new)]), SOURCE, 1)?;
    assert!(!state.pending());
    assert!(state.batch_rows() <= 1_185);
    assert!(state.wal_rows() <= 1_153);
    append(&db, cancel_batch).await?;
    assert_eq!(count_live_b_keys(&db).await?, 0);

    // 6. Drop(3, 1, 11) -> 1-row batch -> cold verify + restore.
    state.select(Control::Drop(3, 1, SourceEnd(11)), 1)?;
    let (drop_batch, drop_rows) = state.control_batch()?;
    assert_eq!(drop_rows, 1);
    append(&db, drop_batch).await?;
    {
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        recovery_tail::verify_with_versions(
            store.clone(),
            MS147_PATH,
            &db.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let resumed =
            State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(resumed.source_rows(), 1_024);
    }

    db.close().await?;

    // 8. All 10 ApplicationQuery variants verify O(N log N) over 1,024 rows via View::profile_application.
    let all_queries = [
        ApplicationQuery::Left,
        ApplicationQuery::NullableLeft,
        ApplicationQuery::Distinct,
        ApplicationQuery::Semi,
        ApplicationQuery::Anti,
        ApplicationQuery::Grouped,
        ApplicationQuery::Scalar,
        ApplicationQuery::RegionalSales,
        ApplicationQuery::RegionalAvg,
        ApplicationQuery::NotIn,
    ];
    let expected_map: BTreeMap<_, _> = rows.iter().map(|r| (r.key(), r.clone())).collect();
    for query in all_queries {
        // Queries whose output rows scale with customers (Left, NullableLeft, Anti, NotIn)
        // stay within the preserved 32-output cap when seeded with 32 customers + 992 orders
        // (or 32 customers + 32 orders for Left/NullableLeft where order join fans out),
        // while grouped/distinct/semi/scalar/regional queries handle 992 customers + 32 orders.
        let (q_rows, q_map) = match query {
            ApplicationQuery::Left
            | ApplicationQuery::NullableLeft
            | ApplicationQuery::Anti
            | ApplicationQuery::NotIn => {
                let r: Vec<Row> = (0..32)
                    .map(|id| Row::C(id, format!("R{id:031}")))
                    .chain((0..32).map(|id| Row::O(20_000 + id, id, 2)))
                    .collect();
                let m: BTreeMap<_, _> = r.iter().map(|row| (row.key(), row.clone())).collect();
                (r, m)
            }
            _ => (rows.clone(), expected_map.clone()),
        };
        let mut view = View::profile_application(Plan::Indexed, query, MS147_SOURCE_ROWS);
        for chunk in q_rows.chunks(32) {
            let changes: Vec<Change> = chunk.iter().cloned().map(ins).collect();
            view.apply(&changes)?;
        }
        view.verify(&q_map)?;
    }

    // 9. Negative b'B' control on 1,024-row store: missing 1 b'B' key fails Layer 3 restore.
    {
        let (db_neg, _store_neg, mut st_neg, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(992, 32),
        )
        .await?;
        st_neg.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db_neg, st_neg.control_batch()?.0).await?;
        let mut tamper = WriteBatch::new();
        tamper.delete(lifecycle::snapshot_key(
            1,
            Row::C(0, format!("R{:031}", 0)).key(),
        ));
        append(&db_neg, tamper).await?;
        let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        assert!(
            State::restore_mode_ms146(&db_neg, &mut cold_engine, Some(5), NativeFormat::Ms147)
                .await
                .is_err()
        );
        db_neg.close().await?;
    }

    // 10. Real 4-L0 compaction + cold reopen on ms147-v1/ with 1,024 rows + pending b'B'.
    {
        let store_c = Arc::new(InMemory::new());
        let path_c = "ms147-v1/compact";
        let mut settings_c = crate::native::db::writer_settings(true, path_c);
        settings_c.compactor_options = None;
        let db_c = Db::builder(path_c.to_owned(), store_c.clone())
            .with_settings(settings_c)
            .build()
            .await?;
        let mut eng_c = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
        let mut st_c = State::new_overlap(SOURCE.into(), 5);
        st_c.init_application(ApplicationQuery::Semi);
        st_c.init_delivery("compact")?;
        st_c.init_ms147()?;
        let mut seed_b = st_c.apply(
            &mut eng_c,
            &tx(1, fixture_1024(992, 32).into_iter().map(ins).collect()),
        )?;
        seed_b.put(
            b"owner",
            recovery_tail::owner_value(path_c, 1, recovery_tail::Continuation::Normal, 1080),
        );
        append(&db_c, seed_b).await?;
        profile_build_checkpoint(&db_c).await?;

        st_c.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db_c, st_c.control_batch()?.0).await?;
        profile_build_checkpoint(&db_c).await?;

        for step in 0..2u64 {
            let old = Row::O(10_000 + step as i64, step as i64, 2);
            let new = Row::O(10_000 + step as i64, step as i64, 3 + step as i64);
            let b = st_c.apply_bound(&mut eng_c, &tx(2 + step, vec![upd(old, new)]), SOURCE, 1)?;
            append(&db_c, b).await?;
            profile_build_checkpoint(&db_c).await?;
        }
        assert_eq!(db_c.manifest().l0().len(), 4);
        db_c.close().await?;

        let mut reopen_settings = crate::native::db::writer_settings(true, path_c);
        let options = reopen_settings
            .compactor_options
            .take()
            .ok_or("missing compactor options")?;
        let compactor = CompactorBuilder::new(path_c.to_owned(), store_c.clone())
            .with_options(options)
            .with_scheduler_supplier(Arc::new(crate::native::db::OnlineSupplier));
        let reopened = Db::builder(path_c.to_owned(), store_c.clone())
            .with_settings(reopen_settings)
            .with_compactor_builder(compactor)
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
        recovery_tail::verify_with_versions(
            store_c.clone(),
            path_c,
            &reopened.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut cold_eng = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let resumed =
            State::restore_mode_ms146(&reopened, &mut cold_eng, Some(5), NativeFormat::Ms147)
                .await?;
        assert!(resumed.pending());
        assert_eq!(resumed.source_rows(), 1_024);
        reopened.close().await?;
    }

    Ok(())
}

#[tokio::test]
async fn ms147_direct_admission_1024_rows_replay_conflict_and_recovery() -> Outcome<()> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let db = open_mem(MS147_DIRECT_PATH, store.clone()).await?;
    let mut engine = make_engine(NativeFormat::Ms147, MS147_AGGREGATE_LIMITS.work)?;
    let source = direct::source_identity("test", NativeFormat::Ms147);
    let mut state = State::new_overlap(source, 5);
    state.init_application(ApplicationQuery::Semi);
    state.init_delivery("test")?;
    state.init_ms147()?;
    state.init_direct("test")?;

    // Fresh empty direct seed at seq == 1 has canonical empty SeedReceipt.
    let mut seed_batch = state.apply(&mut engine, &tx(1, vec![]))?;
    seed_batch.put(
        b"owner",
        recovery_tail::owner_value(
            MS147_DIRECT_PATH,
            1,
            recovery_tail::Continuation::Normal,
            1080,
        ),
    );
    append(&db, seed_batch).await?;
    profile_build_checkpoint(&db).await?;
    assert_eq!(state.seed_receipt().ok_or("missing seed")?.count, 0);
    state.validate_direct("test")?;
    recovery_tail::verify(store.clone(), MS147_DIRECT_PATH, &db.manifest()).await?;

    // Admit 1,024 direct rows (31 batches of 32 customers = 992, plus 1 batch of 32 orders).
    let mut req_seq = 0u64;
    for batch_idx in 0..31 {
        req_seq += 1;
        let mutations: Vec<Mutation> = (0..32)
            .map(|offset| {
                let id = (batch_idx * 32 + offset) as i64;
                Mutation::Insert {
                    table: Table::Customers,
                    id,
                    region: Some(format!("R{:031}", id % 16)),
                    customer_id: None,
                    amount: None,
                }
            })
            .collect();
        let bytes = serde_json::to_vec(&mutations)?.len();
        let digest = mutation_digest(&mutations)?;
        let Check::Apply(prepared) = state.check_direct(1, req_seq, digest, bytes, &mutations)?
        else {
            return Err("expected direct customer apply".into());
        };
        let crate::native::state::direct::Applied::Commit(batch, _) =
            state.apply_direct(&mut engine, prepared)?;
        append(&db, batch).await?;
        if req_seq.is_multiple_of(4) {
            profile_build_checkpoint(&db).await?;
        }
    }
    let (last_mutations, last_digest) = {
        req_seq += 1;
        let mutations: Vec<Mutation> = (0..32)
            .map(|id| Mutation::Insert {
                table: Table::Orders,
                id: 10_000 + id,
                region: None,
                customer_id: Some(id),
                amount: Some(2),
            })
            .collect();
        let bytes = serde_json::to_vec(&mutations)?.len();
        let digest = mutation_digest(&mutations)?;
        let Check::Apply(prepared) = state.check_direct(1, req_seq, digest, bytes, &mutations)?
        else {
            return Err("expected direct order apply".into());
        };
        let crate::native::state::direct::Applied::Commit(batch, _) =
            state.apply_direct(&mut engine, prepared)?;
        append(&db, batch).await?;
        (mutations, digest)
    };
    assert_eq!(state.source_rows(), 1_024);

    // Exact replay returns Check::Replay; conflicting digest returns Reject.
    assert!(matches!(
        state.check_direct(1, req_seq, last_digest, 512, &last_mutations)?,
        Check::Replay(_)
    ));
    let mut bad_digest = last_digest;
    bad_digest[0] ^= 0xff;
    assert!(matches!(
        state.check_direct(1, req_seq, bad_digest, 512, &last_mutations)?,
        Check::Reject("conflicting identity")
    ));

    // 1,025th row fails closed during apply_direct without mutating committed DB state.
    {
        let mut probe_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut probe_state =
            State::restore_mode_ms146(&db, &mut probe_engine, Some(5), NativeFormat::Ms147).await?;
        probe_engine
            .counters
            .set_work_budget(MS147_AGGREGATE_LIMITS.work);
        let extra = vec![Mutation::Insert {
            table: Table::Customers,
            id: 99_999,
            region: Some("Overflow".into()),
            customer_id: None,
            amount: None,
        }];
        let bytes = serde_json::to_vec(&extra)?.len();
        let digest = mutation_digest(&extra)?;
        let Check::Apply(prepared) =
            probe_state.check_direct(1, req_seq + 1, digest, bytes, &extra)?
        else {
            return Err("expected prepared 1025th".into());
        };
        assert_eq!(
            probe_state
                .apply_direct(&mut probe_engine, prepared)
                .err()
                .ok_or("expected 1025th failure")?
                .to_string(),
            "source capacity"
        );
    }

    // 33rd order via direct apply fails closed (even after deleting 1 customer so total <= 1,024).
    {
        let mut probe_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut probe_state =
            State::restore_mode_ms146(&db, &mut probe_engine, Some(5), NativeFormat::Ms147).await?;
        probe_engine
            .counters
            .set_work_budget(MS147_AGGREGATE_LIMITS.work);
        let over_order = vec![
            Mutation::Delete {
                table: Table::Customers,
                id: 991,
            },
            Mutation::Insert {
                table: Table::Orders,
                id: 99_999,
                region: None,
                customer_id: Some(0),
                amount: Some(2),
            },
        ];
        let bytes = serde_json::to_vec(&over_order)?.len();
        let digest = mutation_digest(&over_order)?;
        let Check::Apply(prepared) =
            probe_state.check_direct(1, req_seq + 1, digest, bytes, &over_order)?
        else {
            return Err("expected prepared 33rd order".into());
        };
        assert_eq!(
            probe_state
                .apply_direct(&mut probe_engine, prepared)
                .err()
                .ok_or("expected 33rd order failure")?
                .to_string(),
            "MS-147 order capacity"
        );
    }

    // Pushing direct live source bytes past 65,536 via heavy escaped region fails closed.
    {
        let mut probe_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut probe_state =
            State::restore_mode_ms146(&db, &mut probe_engine, Some(5), NativeFormat::Ms147).await?;
        probe_engine
            .counters
            .set_work_budget(MS147_AGGREGATE_LIMITS.work);
        let heavy_region = "\u{1}".repeat(32);
        let mut next_seq = req_seq;
        let mut hit_byte_limit = false;
        for chunk_idx in 1..6usize {
            next_seq += 1;
            let heavy: Vec<Mutation> = (0..32)
                .map(|off| Mutation::Update {
                    table: Table::Customers,
                    id: (chunk_idx * 32 + off) as i64,
                    region: Some(heavy_region.clone()),
                    customer_id: None,
                    amount: None,
                })
                .collect();
            let bytes = serde_json::to_vec(&heavy)?.len();
            let digest = mutation_digest(&heavy)?;
            let Check::Apply(prepared) =
                probe_state.check_direct(1, next_seq, digest, bytes, &heavy)?
            else {
                return Err("expected prepared heavy direct update".into());
            };
            match probe_state.apply_direct(&mut probe_engine, prepared) {
                Ok(_) => {}
                Err(err) => {
                    assert_eq!(err.to_string(), "MS-147 source byte capacity");
                    hit_byte_limit = true;
                    break;
                }
            }
        }
        assert!(
            hit_byte_limit,
            "expected direct MS-147 live source byte cap refusal"
        );
    }

    // Cold recovery restores all 1,024 direct rows and accepts the next direct update!
    let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
    counters.begin_work();
    recovery_tail::verify_with_versions(
        store.clone(),
        MS147_DIRECT_PATH,
        &db.manifest(),
        Some(&mut counters),
    )
    .await?;
    let mut cold_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
    let mut resumed =
        State::restore_mode_ms146(&db, &mut cold_engine, Some(5), NativeFormat::Ms147).await?;
    cold_engine
        .counters
        .set_work_budget(MS147_AGGREGATE_LIMITS.work);
    assert_eq!(resumed.source_rows(), 1_024);
    let update = vec![Mutation::Update {
        table: Table::Orders,
        id: 10_000,
        region: None,
        customer_id: Some(0),
        amount: Some(7),
    }];
    let bytes = serde_json::to_vec(&update)?.len();
    let digest = mutation_digest(&update)?;
    let Check::Apply(prepared) = resumed.check_direct(1, req_seq + 1, digest, bytes, &update)?
    else {
        return Err("expected post-recovery direct update".into());
    };
    let crate::native::state::direct::Applied::Commit(batch, _) =
        resumed.apply_direct(&mut cold_engine, prepared)?;
    append(&db, batch).await?;
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn ms147_version_ledger_surviving_heads_and_budget_accounting() -> Outcome<()> {
    subscription::test_key();

    // 1. ProfileVersionLedger production admission formulas & boundaries.
    use recovery_tail::ProfileVersionLedger;
    // Preserve the historical debit boundaries and exercise the funded continuation separately.
    for (charge, projected) in [
        (2_694, ProfileVersionLedger::build_cycle_versions(1_024)?),
        (
            1_669,
            ProfileVersionLedger::pending_extension_versions(0, 1_024)?,
        ),
        (
            1_153,
            ProfileVersionLedger::pending_extension_versions(4, 1_024)?,
        ),
    ] {
        let mut exact = ProfileVersionLedger::from_verified(charge)?;
        exact.reserve(charge)?;
        assert_eq!(exact.remaining(), 0);
        let mut short = ProfileVersionLedger::from_verified(charge - 1)?;
        assert!(short.reserve(charge).is_err());
        assert_eq!(short.remaining(), charge - 1);
        let mut funded = ProfileVersionLedger::from_verified(projected)?;
        funded.reserve(charge)?;
        for _ in 0..6 {
            assert!(funded.admits_control());
            funded.reserve(1)?;
        }
        assert!(funded.admits_ordinary_data());
        funded.reserve(129)?;
        assert_eq!(funded.remaining(), 0);
    }
    assert!(ProfileVersionLedger::build_cycle_versions(usize::MAX).is_err());
    assert!(ProfileVersionLedger::pending_extension_versions(4, usize::MAX - 129).is_err());
    assert!(ProfileVersionLedger::pending_extension_versions(5, 1_024).is_err());
    assert!(ProfileVersionLedger::from_verified(8_193).is_err());

    let mut ledger = ProfileVersionLedger::from_verified(8_192)?;
    // Recheck the original two-cycle history against the larger admission reserve.
    ledger.reserve(1_090)?;
    assert!(ledger.admits_build(1_024)?);
    ledger.reserve(2_694)?;
    assert!(ledger.admits_build(1_024)?);
    ledger.reserve(2_694)?;
    assert!(!ledger.admits_build(1_024)?);
    assert_eq!(ledger.remaining(), 8_192 - 1_090 - 2 * 2_694);
    assert!(ledger.admits_ordinary_data());
    assert!(ledger.admits_control());

    // Exact boundary for ordinary data (129 vs 128) and control (1 vs 0).
    let exact_data = ProfileVersionLedger::from_verified(129)?;
    assert!(exact_data.admits_ordinary_data());
    assert!(!ProfileVersionLedger::from_verified(128)?.admits_ordinary_data());
    assert!(ProfileVersionLedger::from_verified(1)?.admits_control());
    assert!(!ProfileVersionLedger::from_verified(0)?.admits_control());
    for left in [2_693, 2_694, 2_828, 2_829] {
        assert_eq!(
            ProfileVersionLedger::from_verified(left)?.admits_build(1_024)?,
            left == 2_829
        );
    }
    for (tail, old, exact) in [(0, 1_669, 1_804), (4, 1_153, 1_288)] {
        for left in [old - 1, old, exact - 1, exact] {
            assert_eq!(
                ProfileVersionLedger::from_verified(left)?.admits_pending_extension(tail, 1_024)?,
                left == exact
            );
        }
    }

    // 2. Prefix batch-row parameterization keeps Legacy/Ms146 at 771 and Ms147 at 1,185.
    assert_eq!(recovery_tail::prefix_max_batch_rows(MS147_PATH), 1_185);
    assert_eq!(
        recovery_tail::prefix_max_batch_rows(MS147_DIRECT_PATH),
        1_185
    );
    assert_eq!(recovery_tail::prefix_max_batch_rows(MS146_PATH), 771);
    assert_eq!(recovery_tail::prefix_max_batch_rows(MS140_PATH), 771);

    // 3. Surviving online heads cap: 129 surviving heads in selected SSTs fails with "selected head capacity".
    {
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
        let mut seed_b = state.apply(
            &mut engine,
            &tx(
                1,
                vec![ins(Row::C(1, "North".into())), ins(Row::O(1, 1, 2))],
            ),
        )?;
        seed_b.put(
            b"owner",
            recovery_tail::owner_value(MS147_PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        append(&db, seed_b).await?;
        profile_build_checkpoint(&db).await?;
        // Write 128 more distinct head versions (each flushed to its own L0 so all 129 survive).
        for step in 1..=128u64 {
            let old = Row::O(1, 1, (step + 1) as i64);
            let new = Row::O(1, 1, (step + 2) as i64);
            let b =
                state.apply_bound(&mut engine, &tx(1 + step, vec![upd(old, new)]), SOURCE, 1)?;
            append(&db, b).await?;
            profile_build_checkpoint(&db).await?;
        }
        let err = recovery_tail::verify(store, MS147_PATH, &db.manifest())
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "selected head capacity");
        db.close().await?;
    }

    Ok(())
}

#[tokio::test]
async fn ms147_cold_drain_with_real_env_selector_and_2b_recovery_budget() -> Outcome<()> {
    const CHILD: &str = "ROCKSTREAM_MS147_DRAIN_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let exe = std::env::current_exe()?;
        let status = std::process::Command::new(exe)
            .args([
                "--exact",
                "native::online::tests::ms147::ms147_cold_drain_with_real_env_selector_and_2b_recovery_budget",
                "--nocapture",
            ])
            .env_clear()
            .env(CHILD, "1")
            .env("ROCKSTREAM_NATIVE_MS120", "1")
            .env("ROCKSTREAM_NATIVE_RESULTS", "5")
            .env("ROCKSTREAM_NATIVE_SQL", ApplicationQuery::Semi.sql())
            .output()?;
        assert!(
            status.status.success() && String::from_utf8_lossy(&status.stdout).contains("1 passed"),
            "child: {} {}",
            String::from_utf8_lossy(&status.stdout),
            String::from_utf8_lossy(&status.stderr)
        );
        return Ok(());
    }

    subscription::test_key();

    // Seed 1,024 rows + pending Build(1) (1,024 b'B' keys) + 1 tail update, then run real
    // production recovery_drain::drain under MS147_RECOVERY_WORK (2B budget) and verify_drain_with_work.
    let rows = fixture_1024(992, 32);
    let (db, store, mut state, mut engine) = seed_store(
        MS147_PATH,
        NativeFormat::Ms147,
        ApplicationQuery::Semi,
        rows,
    )
    .await?;
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    profile_build_checkpoint(&db).await?;
    let data = state.apply_bound(
        &mut engine,
        &tx(2, vec![upd(Row::O(10_000, 0, 2), Row::O(10_000, 0, 9))]),
        SOURCE,
        1,
    )?;
    append(&db, data).await?;
    db.close().await?;

    let prior = slatedb::admin::Admin::builder(MS147_PATH.to_owned(), store.clone())
        .build()
        .read_manifest(None)
        .await?
        .ok_or("missing drain manifest")?;
    let mut drain_engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
    drain_engine.counters.begin_work();
    drain_engine
        .counters
        .charge_work(lifecycle::activation_work_for_format(
            false,
            NativeFormat::Ms147,
        )?)?;
    drain_engine.counters.charge_work(subscription::TURN_WORK)?;
    let init = drain_engine.init_work()?;
    drain_engine.counters.charge_work(init)?;
    let (verified, _) = recovery_tail::verify_with_versions(
        store.clone(),
        MS147_PATH,
        &prior,
        Some(&mut drain_engine.counters),
    )
    .await?;
    let budget = recovery_budget::Budget::new(MS147_PATH).activate_stage(
        recovery_budget::Cost::default(),
        0,
        true,
        u64::MAX,
        verified.files,
        false,
        recovery_tail::Continuation::Normal,
    )?;
    budget.attach_ids(
        recovery_budget::IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
        recovery_budget::IdDemand::terminal_drain(),
    )?;
    recovery_drain::drain(
        store.clone(),
        MS147_PATH,
        plain_settings(),
        &prior,
        &verified,
        0,
        budget,
        &mut drain_engine,
        Some(5),
    )
    .await?;
    assert!(drain_engine.counters.work_spent() < MS147_RECOVERY_WORK);
    Ok(())
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
fn with_ms147_env(
    test: &str,
    run: impl FnOnce(&dyn Fn(&str) -> std::process::Command) -> Outcome<()>,
) -> Outcome<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let dir = std::env::temp_dir().join(format!("ms147-{}", ulid::Ulid::new()));
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let key_path = dir.join("key");
    std::fs::write(&key_path, [0x42u8; 32])?;
    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600))?;
    let cred_paths: Vec<_> = (0..3)
        .map(|idx| {
            let p = dir.join(format!("principal-{idx}"));
            std::fs::write(&p, format!("secret-ms147-principal-{idx}-0000"))?;
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600))?;
            Ok::<_, Box<dyn std::error::Error>>(p)
        })
        .collect::<Outcome<Vec<_>>>()?;
    let wall_ms = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let ticks = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    let mono_ms = u64::try_from(ticks.tv_sec)?
        .checked_mul(1000)
        .and_then(|s| s.checked_add(u64::try_from(ticks.tv_nsec).ok()? / 1_000_000))
        .ok_or("monotonic clock overflow")?;
    let now_ms = wall_ms
        .checked_sub(mono_ms)
        .ok_or("clock origin underflow")?
        .to_string();
    let exe = std::env::current_exe()?;
    let child = |mode: &str| {
        let query = if matches!(mode, "prefix" | "subscriber") {
            ApplicationQuery::NotIn
        } else {
            ApplicationQuery::Semi
        };
        let mut cmd = std::process::Command::new(&exe);
        cmd.args(["--exact", test, "--nocapture"])
            .env_clear()
            .env("ROCKSTREAM_MS147_ENV_CHILD", mode)
            .env("ROCKSTREAM_NATIVE_RESULTS", "5")
            .env("ROCKSTREAM_NATIVE_SQL", query.sql())
            .env("ROCKSTREAM_NATIVE_MS120", "1")
            .env("ROCKSTREAM_NATIVE_MS140", &key_path)
            .env(
                "ROCKSTREAM_NATIVE_TARGET",
                if mode == "subscriber" {
                    "view"
                } else {
                    "sales"
                },
            )
            .env("ROCKSTREAM_NATIVE_CLOCK_ORIGIN_MS", &now_ms)
            .env(
                "ROCKSTREAM_NATIVE_PRINCIPAL_0",
                format!("file:{}", cred_paths[0].display()),
            )
            .env(
                "ROCKSTREAM_NATIVE_PRINCIPAL_1",
                format!("file:{}", cred_paths[1].display()),
            )
            .env(
                "ROCKSTREAM_NATIVE_PRINCIPAL_2",
                format!("file:{}", cred_paths[2].display()),
            )
            .env("ROCKSTREAM_NATIVE_MS147", "1");
        cmd
    };
    let result = run(&child);
    std::fs::remove_file(&key_path)?;
    for p in &cred_paths {
        std::fs::remove_file(p)?;
    }
    std::fs::remove_dir(dir)?;
    result
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
#[tokio::test]
async fn ms147_native_format_env_selector_exercises_real_subscription_configuration() -> Outcome<()>
{
    const CHILD: &str = "ROCKSTREAM_MS147_ENV_CHILD";
    if std::env::var_os(CHILD).is_none() {
        return with_ms147_env(
            "native::online::tests::ms147::ms147_native_format_env_selector_exercises_real_subscription_configuration",
            |child| {
                let run_case = |mode: &str, ms146: Option<&str>| -> Outcome<std::process::Output> {
                    let mut cmd = child(mode);
                    if let Some(v) = ms146 {
                        cmd.env("ROCKSTREAM_NATIVE_MS146", v);
                    }
                    Ok(cmd.output()?)
                };
                let ok = run_case("ok", None)?;
                eprint!("{}", String::from_utf8_lossy(&ok.stderr));
                let prefix = run_case("prefix", None)?;
                eprint!("{}", String::from_utf8_lossy(&prefix.stderr));
                let subscriber = run_case("subscriber", None)?;
                eprint!("{}", String::from_utf8_lossy(&subscriber.stderr));
                let conflict = run_case("conflict", Some("1"))?;
                assert!(
                    subscriber.status.success()
                        && String::from_utf8_lossy(&subscriber.stdout).contains("1 passed"),
                    "{}",
                    String::from_utf8_lossy(&subscriber.stdout)
                );
                assert!(
                    prefix.status.success()
                        && String::from_utf8_lossy(&prefix.stdout).contains("1 passed"),
                    "prefix child: {}",
                    String::from_utf8_lossy(&prefix.stdout)
                );
                assert!(
                    ok.status.success() && String::from_utf8_lossy(&ok.stdout).contains("1 passed"),
                    "ok child: {} {}",
                    String::from_utf8_lossy(&ok.stdout),
                    String::from_utf8_lossy(&ok.stderr)
                );
                assert!(
                    conflict.status.success()
                        && String::from_utf8_lossy(&conflict.stdout).contains("1 passed"),
                    "conflict child: {} {}",
                    String::from_utf8_lossy(&conflict.stdout),
                    String::from_utf8_lossy(&conflict.stderr)
                );
                Ok(())
            },
        );
    }

    let mode = std::env::var(CHILD)?;
    if matches!(mode.as_str(), "prefix" | "subscriber") {
        subscription::configure(Some(ApplicationQuery::NotIn))?;
        return recovery::prefix(mode == "subscriber").await;
    }
    subscription::configure(Some(ApplicationQuery::Semi))?;
    if mode == "ok" {
        assert_eq!(
            crate::native::native_format(Some(ApplicationQuery::Semi))?,
            NativeFormat::Ms147
        );
        Box::pin(recovery::reconcile()).await?;
    } else {
        assert!(crate::native::native_format(Some(ApplicationQuery::Semi)).is_err());
    }
    Ok(())
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
#[path = "ms148_recovery.rs"]
mod recovery;

#[tokio::test]
async fn ms147_private_copy_restarts_before_chronological_tail() -> Outcome<()> {
    for query in [ApplicationQuery::Anti, ApplicationQuery::NotIn] {
        let mut rows: Vec<_> = (1..=64)
            .map(|i| Row::C(i, if i == 32 { "B" } else { "A" }.into()))
            .collect();
        let target = if query == ApplicationQuery::Anti {
            32
        } else {
            0
        };
        rows.extend((1..32).map(|i| Row::O(i, i, 2)));
        rows.push(Row::O(32, target, 2));
        // Preserve the old prefix as a negative control for bag multiplicity.
        let mut old = View::profile_application(Plan::Indexed, query, MS147_SOURCE_ROWS);
        old.apply(&rows[..32].iter().cloned().map(ins).collect::<Vec<_>>())?;
        assert_eq!(
            old.apply(&rows[32..64].iter().cloned().map(ins).collect::<Vec<_>>())
                .unwrap_err()
                .to_string(),
            "invalid bag support"
        );
        let (db, store, mut s, mut engine) =
            seed_store(MS147_PATH, NativeFormat::Ms147, query, rows).await?;
        s.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        profile_build_checkpoint(&db).await?;
        assert!(s.run_step(1, false)?);
        assert_eq!(s.status()["copied"], 32);
        for n in [2, 3] {
            let order = |v| Row::O(32, target, v);
            let batch = s.apply_bound(
                &mut engine,
                &tx(n, vec![upd(order(n as i64), order(n as i64 + 1))]),
                SOURCE,
                1,
            )?;
            append(&db, batch).await?;
        }
        db.close().await?;
        let db = open_mem(MS147_PATH, store.clone()).await?;
        let restore = || make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK);
        let mut resumed =
            State::restore_overlap_ms146(&db, &mut restore()?, 5, NativeFormat::Ms147).await?;
        assert_eq!(resumed.status()["copied"], 0);
        assert_eq!(resumed.pending_tail_len(), Some(2));
        assert!(resumed.run_step(2, true)?);
        assert_eq!(resumed.status()["applied"], 2);
        resumed.select(Control::Activate(1, SourceEnd(3)), 2)?;
        append(&db, resumed.control_batch()?.0).await?;
        assert_eq!(count_live_b_keys(&db).await?, 0);
        let expected = if target == 0 {
            json!([])
        } else {
            json!([[["A"], 32]])
        };
        assert_eq!(resumed.read("view")["rows"], expected);
        let active =
            State::restore_overlap_ms146(&db, &mut restore()?, 5, NativeFormat::Ms147).await?;
        assert_eq!(active.read("view")["rows"], expected);
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn ms147_full_order_turn_suppresses_all_customers() -> Outcome<()> {
    for (id, amount) in [(0, 2), (i64::MIN, 2), (100, -2)] {
        let mut rows = fixture_1024(992, 31);
        rows.push(Row::O(id, 0, amount));
        // The fixture's original order 10000 must not supply a second NULL.
        rows[992] = Row::O(10000, 32, 2);
        let (db, _, mut s, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::NotIn,
            rows,
        )
        .await?;
        s.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        for copied in (32..=1024).step_by(32) {
            assert!(s.run_step(1, false)?);
            assert_eq!(s.status()["copied"], copied);
        }
        assert!(s.run_step(1, false)?);
        s.select(Control::Activate(1, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        let mut cold = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let restored = State::restore_overlap_ms146(&db, &mut cold, 5, NativeFormat::Ms147).await?;
        assert_eq!(restored.read("view")["rows"], json!([]));
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn ms147_oversized_build_cut_cannot_be_repaired_by_a_later_tail() -> Outcome<()> {
    for duplicate in [false, true] {
        let rows = (1..=33)
            .map(|i| {
                Row::C(
                    i,
                    if duplicate {
                        "A".into()
                    } else {
                        format!("R{i}")
                    },
                )
            })
            .collect();
        let (db, _, mut s, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::NotIn,
            rows,
        )
        .await?;
        s.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        let batch = s.apply_bound(&mut engine, &tx(2, vec![ins(Row::O(1, 0, 2))]), SOURCE, 1)?;
        append(&db, batch).await?;
        assert!(!s.run_step(1, true)?);
        assert_eq!(s.status()["reason"], "evaluation");
        assert_eq!(s.read("view")["error"], "absent");
        db.close().await?;
    }
    Ok(())
}
