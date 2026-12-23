use super::*;
use crate::native::{
    recovery_budget::{Budget, Cost, IdDemand, IdHighwater},
    recovery_drain,
    recovery_tail::Continuation,
    state::direct::{Applied, Check, Mutation},
};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{TryStreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as StoreResult, path::Path,
};
use slatedb::config::CloseOptions;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

const DIRECT: &str = "ms140-v2/direct-test";

type Prefix = BTreeMap<String, Bytes>;

struct CheckpointCapture {
    manifest: String,
    candidate: Bytes,
    created_tables: BTreeSet<String>,
    prefix: Prefix,
}

struct CheckpointStore {
    inner: Arc<InMemory>,
    checkpoint_armed: AtomicBool,
    checkpoint_failed: AtomicBool,
    baseline: Mutex<BTreeSet<String>>,
    captured: Mutex<Option<CheckpointCapture>>,
    wal_failed: AtomicBool,
    wal_attempts: AtomicUsize,
}

impl CheckpointStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            checkpoint_armed: AtomicBool::new(false),
            checkpoint_failed: AtomicBool::new(false),
            baseline: Mutex::new(BTreeSet::new()),
            captured: Mutex::new(None),
            wal_failed: AtomicBool::new(false),
            wal_attempts: AtomicUsize::new(0),
        }
    }

    async fn snapshot(&self) -> Outcome<Prefix> {
        let mut paths = self.inner.list(None);
        let mut objects = BTreeMap::new();
        while let Some(meta) = paths.try_next().await? {
            let bytes = self.inner.get(&meta.location).await?.bytes().await?;
            objects.insert(meta.location.to_string(), bytes);
        }
        Ok(objects)
    }

    async fn arm_checkpoint_failure(&self) -> Outcome<()> {
        let prefix = self.snapshot().await?;
        *self.baseline.lock().unwrap() = prefix.keys().cloned().collect();
        self.checkpoint_failed.store(false, Ordering::SeqCst);
        self.checkpoint_armed.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn fail_checkpoint_selection(&self, path: &Path, candidate: Bytes) -> Outcome<bool> {
        if !self.checkpoint_armed.load(Ordering::SeqCst) || !is_manifest(path) {
            return Ok(false);
        }
        if self.checkpoint_failed.load(Ordering::SeqCst) {
            return Ok(true);
        }
        let prefix = self.snapshot().await?;
        let baseline = self.baseline.lock().unwrap().clone();
        let created_tables = prefix
            .keys()
            .filter(|object| {
                object.ends_with(".sst") && !is_wal_key(object) && !baseline.contains(*object)
            })
            .cloned()
            .collect::<BTreeSet<_>>();
        if created_tables.is_empty() {
            return Ok(false);
        }
        *self.captured.lock().unwrap() = Some(CheckpointCapture {
            manifest: path.to_string(),
            candidate,
            created_tables,
            prefix,
        });
        self.checkpoint_failed.store(true, Ordering::SeqCst);
        Ok(true)
    }

    fn disarm_checkpoint_failure(&self) {
        self.checkpoint_armed.store(false, Ordering::SeqCst);
        self.checkpoint_failed.store(false, Ordering::SeqCst);
    }

    fn take_checkpoint_capture(&self) -> Option<CheckpointCapture> {
        self.captured.lock().unwrap().take()
    }

    fn fail_wal_writes(&self, fail: bool) {
        self.wal_failed.store(fail, Ordering::SeqCst);
    }

    fn wal_attempts(&self) -> usize {
        self.wal_attempts.load(Ordering::SeqCst)
    }
}

fn is_manifest(path: &Path) -> bool {
    path.as_ref().contains("/manifest/") && path.as_ref().ends_with(".manifest")
}

fn is_wal_key(path: &str) -> bool {
    path.split('/').any(|part| part == "wal")
}

fn injected_store_failure(reason: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "ms140-checkpoint-test",
        source: Box::new(std::io::Error::other(reason)),
    }
}

impl fmt::Debug for CheckpointStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CheckpointStore")
    }
}

impl fmt::Display for CheckpointStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("checkpoint-probed-in-memory")
    }
}

#[async_trait]
impl ObjectStore for CheckpointStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        if self.checkpoint_armed.load(Ordering::SeqCst) && is_manifest(path) {
            let mut candidate = Vec::new();
            for bytes in &payload {
                candidate.extend_from_slice(bytes);
            }
            if self
                .fail_checkpoint_selection(path, Bytes::from(candidate))
                .await
                .map_err(|_| injected_store_failure("checkpoint prefix capture failed"))?
            {
                return Err(injected_store_failure(
                    "checkpoint manifest selection interrupted",
                ));
            }
        }
        if self.wal_failed.load(Ordering::SeqCst) && is_wal_key(path.as_ref()) {
            self.wal_attempts.fetch_add(1, Ordering::SeqCst);
            return Err(injected_store_failure(
                "first post-checkpoint WAL append lost",
            ));
        }
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        if self
            .fail_checkpoint_selection(path, Bytes::new())
            .await
            .map_err(|_| injected_store_failure("checkpoint prefix capture failed"))?
        {
            return Err(injected_store_failure(
                "checkpoint manifest selection interrupted",
            ));
        }
        if self.wal_failed.load(Ordering::SeqCst) && is_wal_key(path.as_ref()) {
            self.wal_attempts.fetch_add(1, Ordering::SeqCst);
            return Err(injected_store_failure(
                "first post-checkpoint WAL append lost",
            ));
        }
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> StoreResult<GetResult> {
        self.inner.get_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> StoreResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

fn start_cold_ledger(engine: &mut Engine<'_>) -> Outcome<()> {
    engine.counters.begin_work();
    engine.counters.charge_work(subscription::TURN_WORK)?;
    engine
        .counters
        .charge_work(lifecycle::activation_work(false)?)?;
    let init = engine.init_work()?;
    engine.counters.charge_work(init)?;
    Ok(())
}

fn terminal_drain_budget(files: usize) -> Outcome<Budget> {
    let writer = Budget::new(DIRECT).activate_stage(
        Cost::default(),
        0,
        true,
        u64::MAX,
        files,
        false,
        Continuation::Normal,
    )?;
    writer.attach_ids(
        IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
        IdDemand::terminal_drain(),
    )?;
    Ok(writer)
}

fn retained_history_sequences(state: &State) -> Outcome<BTreeSet<u64>> {
    let head = serde_json::to_value(state)?;
    let history = head
        .get("delivery")
        .and_then(|delivery| delivery.get("history"))
        .and_then(Value::as_array)
        .ok_or("missing retained delivery history")?;
    history
        .iter()
        .map(|position| {
            position
                .get("delivery_sequence")
                .and_then(Value::as_u64)
                .ok_or_else(|| "invalid retained delivery position".into())
        })
        .collect()
}

async fn activate(db: &Db, state: &mut State, tail: u64) -> Outcome<()> {
    let mut owner = slatedb::WriteBatch::new();
    owner.put(
        b"owner",
        recovery_tail::owner_value(
            DIRECT,
            db.manifest().writer_epoch(),
            Continuation::Low,
            tail,
        ),
    );
    super::super::append(db, owner).await?;
    flush_fixture(db).await?;
    state.set_owner_sequence(db.snapshot()?.seq());
    Ok(())
}

async fn change(db: &Db, s: &mut State, engine: &mut Engine<'_>, sequence: u64) -> Outcome<()> {
    let mut rows = Vec::new();
    let inserting = sequence <= 4;
    let first = (sequence - 1) % 4 * 8;
    for id in first..first + 8 {
        rows.push(serde_json::json!({
            "op": if inserting { "insert" } else { "update" },
            "id":id, "table":"customers",
            "region":escaped_region(if inserting {1} else {2}, usize::try_from(id)?)
        }));
    }
    let changes: Vec<Mutation> = serde_json::from_value(Value::Array(rows))?;
    let bytes = serde_json::to_vec(&changes)?;
    let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
    let Check::Apply(prepared) = s.check_direct(
        1,
        sequence,
        digest.as_ref().try_into()?,
        bytes.len(),
        &changes,
    )?
    else {
        return Err("direct admission".into());
    };
    let Applied::Commit(batch, _) = s.apply_direct(engine, prepared)?;
    super::super::append(db, batch).await
}

// View configuration is process-wide. Isolate the target and SQL from sales tests.
#[tokio::test]
async fn direct_view_cold_drain_uses_one_ledger() -> Outcome<()> {
    const CHILD: &str = "MS140_TEST_DRAIN";
    let Some(suffix) = std::env::var_os(CHILD) else {
        let test = module_path!().split_once("::").unwrap().1;
        for suffix in [8, 9] {
            let status = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", &format!("{test}::direct_view_cold_drain_uses_one_ledger"), "--nocapture"])
            .env_clear()
            .env(CHILD, suffix.to_string())
            .env("ROCKSTREAM_NATIVE_MS120", "1")
            .env("ROCKSTREAM_NATIVE_RESULTS", "5")
            .env("ROCKSTREAM_NATIVE_SQL", "SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id;")
            .output()?;
            assert!(
                status.status.success()
                    && String::from_utf8_lossy(&status.stdout).contains("1 passed"),
                "child: {} {}",
                String::from_utf8_lossy(&status.stdout),
                String::from_utf8_lossy(&status.stderr)
            );
            println!("{}", String::from_utf8_lossy(&status.stdout));
        }
        return Ok(());
    };
    let suffix = suffix.to_str().unwrap().parse::<usize>()?;
    tokio::time::timeout(std::time::Duration::from_secs(60), run_drain(suffix)).await?
}

async fn run_drain(suffix: usize) -> Outcome<()> {
    subscription::test_key();
    subscription::test_view_target();
    let store = Arc::new(CheckpointStore::new());
    let db = Db::builder(DIRECT, store.clone())
        .with_settings(crate::native::db::writer_settings(true, DIRECT))
        .build()
        .await?;
    let (plan, schemas) = crate::w1g_profile()?;
    let make = || Engine {
        sales: JoinCountEngine::new(&plan, DELIVERY_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, DELIVERY_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Default::default(),
    };
    let mut engine = make();
    let mut state = State::new_overlap("direct-ms140:test:1".into(), 5);
    state.init_application(rock_sql::ApplicationQuery::Left);
    state.init_delivery("test")?;
    state.init_direct("test")?;
    let mut batch = state.apply(
        &mut engine,
        &Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: vec![],
        },
    )?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(DIRECT, 1, Continuation::Normal, 1080),
    );
    super::super::append(&db, batch).await?;
    for seq in 1..=4 {
        checkpoint(&db).await?;
        change(&db, &mut state, &mut engine, seq).await?;
    }
    lifecycle_control(&db, &mut state, Control::Build(1, 0, SourceEnd(5))).await?;
    assert!(state.run_step(1, true)?);
    lifecycle_control(&db, &mut state, Control::Activate(1, SourceEnd(5))).await?;
    for i in 0..3 {
        assert!(
            delivery_control(&db, &mut state, &format!("grant {i} 1 1"))
                .await?
                .1
        );
        assert!(
            delivery_control(&db, &mut state, &format!("sub {i} 0 1 register"))
                .await?
                .1
        );
    }
    let (pin, changed) = delivery_control(&db, &mut state, "protect 1").await?;
    assert!(changed);
    assert_eq!(pin["rows"].as_array().unwrap().len(), 32);
    flush_fixture(&db).await?;
    for i in 0..3 {
        assert_eq!(
            unflushed_delivery_control(&db, &mut state, &format!("sub {i} 1 2 renew")).await?["status"],
            "renewed"
        );
    }
    lifecycle_control(&db, &mut state, Control::Build(2, 1, SourceEnd(5))).await?;
    for seq in 5..=7 {
        change(&db, &mut state, &mut engine, seq).await?;
    }
    assert_eq!(
        retained_delivery_sequences(&state)?,
        BTreeSet::from([5, 6, 7, 8])
    );
    // At eight files cancellation preserves the three slots, four view positions
    // and the old pin. At nine the fourth update expires the slots and the
    // activation has used its reserved terminal write.
    if suffix == 9 {
        change(&db, &mut state, &mut engine, 8).await?;
        assert!(state.run_step(1, true)?);
        lifecycle_control(&db, &mut state, Control::Activate(2, SourceEnd(9))).await?;
    } else {
        assert_eq!(suffix, 8);
        lifecycle_control(&db, &mut state, Control::Cancel(2)).await?;
    }
    let mut manifest = db.manifest();
    let retained_positions = retained_delivery_sequences(&state)?;
    let retained_view = state.read("view")["rows"].clone();
    let prior_receipt = state
        .direct_receipt()
        .cloned()
        .ok_or("missing pre-drain direct receipt")?;
    if suffix == 8 {
        // Interrupt the normal barrier after the terminal cancellation, before D.
        store.arm_checkpoint_failure().await?;
        assert!(checkpoint(&db).await.is_err());
        let _ = db
            .close_with_options(CloseOptions { flush_type: None })
            .await;
        let captured = store
            .take_checkpoint_capture()
            .ok_or("missing prefix capture at checkpoint selection")?;
        assert!(!captured.candidate.is_empty());
        assert!(
            !captured.created_tables.is_empty()
                && captured
                    .created_tables
                    .iter()
                    .all(|path| captured.prefix.contains_key(path)),
            "the captured prefix must include the newly flushed table objects"
        );
        assert!(
            !captured.prefix.contains_key(&captured.manifest),
            "the failed candidate manifest must not exist in the captured prefix"
        );
        store.disarm_checkpoint_failure();

        let selected = slatedb::admin::Admin::builder(DIRECT, store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing selected manifest after interrupted checkpoint")?;
        assert_eq!(selected.last_l0_seq(), manifest.last_l0_seq());
        assert_eq!(
            selected.replay_after_wal_id(),
            manifest.replay_after_wal_id()
        );
        assert_eq!(selected.writer_epoch(), manifest.writer_epoch());
        manifest = selected;
    } else {
        db.close_with_options(CloseOptions { flush_type: None })
            .await?;
    }

    let mut cold = make();
    start_cold_ledger(&mut cold)?;
    let verified =
        recovery_tail::verify_with_work(store.clone(), DIRECT, &manifest, &mut cold.counters)
            .await?;
    assert_eq!(verified.files, suffix);

    let before = cold.counters.work_spent();
    let writer = terminal_drain_budget(verified.files)?;
    recovery_drain::drain(
        store.clone(),
        DIRECT,
        crate::native::db::settings(true),
        &manifest,
        &verified,
        896,
        writer,
        &mut cold,
        Some(5),
    )
    .await?;
    let spent = cold.counters.work_spent();
    println!(
        "direct LEFT drain WALs={suffix}, verified={before}, including flush and reread={spent}"
    );
    assert!(spent > before);
    let left = LIMITS
        .work
        .checked_sub(spent)
        .ok_or("shared drain work overflow")?;
    assert!(cold.counters.charge_work(left + 1).is_err());
    cold.counters.charge_work(left)?;
    assert_eq!(cold.counters.work_spent(), LIMITS.work);

    if suffix == 8 {
        let checkpoint_db = Db::builder(DIRECT, store.clone())
            .with_settings(crate::native::db::writer_settings(true, DIRECT))
            .build()
            .await?;
        let checkpoint_manifest = checkpoint_db.manifest();
        let mut first_input = make();
        start_cold_ledger(&mut first_input)?;
        let checkpoint_verified = recovery_tail::verify_with_work(
            store.clone(),
            DIRECT,
            &checkpoint_manifest,
            &mut first_input.counters,
        )
        .await?;
        assert_eq!(checkpoint_verified.seq, verified.seq + 1);
        let mut checkpoint_state =
            State::restore_mode(&checkpoint_db, &mut first_input, Some(5)).await?;
        assert_eq!(checkpoint_state.direct_receipt(), Some(&prior_receipt));
        assert_eq!(checkpoint_state.direct_floor()?, prior_receipt.sequence);
        assert!(!checkpoint_state.pending());
        assert_eq!(
            retained_delivery_sequences(&checkpoint_state)?,
            retained_positions
        );
        assert_eq!(
            retained_history_sequences(&checkpoint_state)?,
            BTreeSet::from([5, 6, 7, 8])
        );
        assert_eq!(checkpoint_state.read("view")["rows"], retained_view);
        assert_eq!(
            checkpoint_state.delivery_request("protected 1", subscription::now()?)?,
            (pin.clone(), false)
        );
        for slot in 0..3 {
            assert!(checkpoint_state.lag_three(slot, subscription::now()?)?);
            assert_eq!(
                checkpoint_state
                    .delivery_request(&format!("sub {slot} 1 0 status"), subscription::now()?,)?
                    .0["status"],
                "Snapshot"
            );
        }

        activate(&checkpoint_db, &mut checkpoint_state, 709).await?;
        let work_before_lost_append = store.wal_attempts();
        store.fail_wal_writes(true);
        let lost = change(&checkpoint_db, &mut checkpoint_state, &mut first_input, 8).await;
        assert!(
            lost.is_err(),
            "the first ordinary post-checkpoint D must be lost"
        );
        assert!(store.wal_attempts() > work_before_lost_append);
        let _ = checkpoint_db
            .close_with_options(CloseOptions { flush_type: None })
            .await;
        store.fail_wal_writes(false);
        assert!(first_input.counters.work_spent() <= LIMITS.work);

        let retry_db = Db::builder(DIRECT, store.clone())
            .with_settings(crate::native::db::writer_settings(true, DIRECT))
            .build()
            .await?;
        let retry_manifest = retry_db.manifest();
        let mut retry_engine = make();
        start_cold_ledger(&mut retry_engine)?;
        let before_retry = recovery_tail::verify_with_work(
            store.clone(),
            DIRECT,
            &retry_manifest,
            &mut retry_engine.counters,
        )
        .await?;
        // Activation flushed the first fence and owner. Only the retry fence follows.
        assert_eq!(checkpoint_verified.files, 1);
        assert_eq!(before_retry.files, 1);
        assert_eq!(
            before_retry.seq,
            checkpoint_verified.seq + 1,
            "the selected source cut must not skip D"
        );
        let mut retry_state = State::restore_mode(&retry_db, &mut retry_engine, Some(5)).await?;
        assert_eq!(retry_state.sequence.0, 8);
        assert_eq!(retry_state.direct_receipt(), Some(&prior_receipt));
        assert_eq!(retry_state.direct_floor()?, prior_receipt.sequence);
        assert!(!retry_state.pending());
        assert_eq!(
            retained_delivery_sequences(&retry_state)?,
            retained_positions
        );
        assert_eq!(retry_state.read("view")["rows"], retained_view);
        assert_eq!(
            retry_state.delivery_request("protected 1", subscription::now()?)?,
            (pin.clone(), false)
        );
        for slot in 0..3 {
            assert!(retry_state.lag_three(slot, subscription::now()?)?);
        }

        activate(&retry_db, &mut retry_state, 577).await?;
        change(&retry_db, &mut retry_state, &mut retry_engine, 8).await?;
        let current_receipt = retry_state
            .direct_receipt()
            .ok_or("missing retried direct receipt")?;
        assert_eq!(current_receipt.sequence, 8);
        assert_eq!(current_receipt.parent, prior_receipt.cut);
        assert_eq!(
            current_receipt.cut.0,
            prior_receipt
                .cut
                .0
                .checked_add(1)
                .ok_or("direct cut overflow")?
        );
        assert_eq!(retry_state.sequence.0, 9);
        assert_eq!(retry_state.direct_floor()?, 8);
        assert!(!retry_state.pending());
        // D expires every subscription. Only the head and the separate copied pin remain.
        assert_ne!(retry_state.read("view")["rows"], retained_view);
        assert_eq!(retry_state.read("view"), checkpoint_state.read("view"));
        assert_eq!(
            retained_history_sequences(&retry_state)?,
            BTreeSet::from([9])
        );
        for slot in 0..3 {
            let status = retry_state
                .delivery_request(&format!("sub {slot} 1 0 status"), subscription::now()?)?
                .0;
            assert_eq!(status["error"], "RS_CURSOR_EXPIRED");
            assert!(!retry_state.lag_three(slot, subscription::now()?)?);
        }
        assert_eq!(
            retry_state.delivery_request("protected 1", subscription::now()?)?,
            (pin.clone(), false),
            "the copied pin remains available after all lagging slots expire"
        );

        let selected_after_retry = retry_db.manifest();
        let after_retry = recovery_tail::verify_with_work(
            store.clone(),
            DIRECT,
            &selected_after_retry,
            &mut retry_engine.counters,
        )
        .await?;
        assert_eq!(after_retry.seq, before_retry.seq + 2);
        retry_db
            .close_with_options(CloseOptions { flush_type: None })
            .await?;
        let readback_db = Db::builder(DIRECT, store.clone())
            .with_settings(crate::native::db::writer_settings(true, DIRECT))
            .build()
            .await?;
        let mut persisted = State::restore_mode(&readback_db, &mut retry_engine, Some(5)).await?;
        assert_eq!(persisted.direct_receipt(), retry_state.direct_receipt());
        assert_eq!(persisted.read("view"), retry_state.read("view"));
        assert_eq!(persisted.direct_floor()?, 8);
        assert_eq!(persisted.sequence.0, 9);
        assert!(!persisted.pending());
        assert_eq!(retained_history_sequences(&persisted)?, BTreeSet::from([9]));
        for slot in 0..3 {
            assert_eq!(
                persisted
                    .delivery_request(&format!("sub {slot} 1 0 status"), subscription::now()?,)?
                    .0["error"],
                "RS_CURSOR_EXPIRED"
            );
        }
        assert_eq!(
            persisted.delivery_request("protected 1", subscription::now()?)?,
            (pin, false)
        );
        let spent = retry_engine.counters.work_spent();
        let remaining = LIMITS
            .work
            .checked_sub(spent)
            .ok_or("retry and readback exceeded the shared work ledger")?;
        assert!(retry_engine.counters.charge_work(remaining + 1).is_err());
        retry_engine.counters.charge_work(remaining)?;
        assert_eq!(retry_engine.counters.work_spent(), LIMITS.work);
        readback_db
            .close_with_options(CloseOptions { flush_type: None })
            .await?;
    }
    Ok(())
}
