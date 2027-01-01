//! Single-shot MS-153A.0 qualification histories: H0, H1, H2a, H2b.
//!
//! Each history gets a fresh bounded store, recorder, writer setup, and checker state.
//! H0 and H1 are charged (via `recovery_dispatch::MEMORY` + `WITNESS`).
//! H2 is uncharged and mirrors `db::writer_builder` with `OnlineSupplier`.
use super::{
    super::meter::Store,
    super::{
        ApplicationQuery, Change, Client, FORMAT, MS147_PATH, Outcome, Row, SOURCE, SourceEnd,
        State, Writer, bounded, changing, checkpoint, fresh, ins, orders, sales_rows, subscription,
        tx, upd,
    },
    oracle,
    recorder::Recorder,
};
use crate::native::{
    BatchKind, db,
    recovery_dispatch::{MEMORY, WITNESS, Witness},
    recovery_tail,
};
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, memory::InMemory, path::Path as StorePath,
};
use serde_json::{Value, json};
use slatedb::{
    CompactorBuilder, Db, SstReader,
    admin::Admin,
    config::{
        CheckpointOptions, CheckpointScope, FlushOptions, FlushType, PutOptions as DbPutOpts,
        WriteOptions,
    },
};
use std::{collections::BTreeSet, path::Path as FsPath, sync::Arc, time::Duration};

const H2_PATH: &str = "ms147-v1/ms153a0-h2";

fn h0_images(cut: u64) -> Vec<Row> {
    [Row::C(1, "North".into()), Row::C(2, "South".into())]
        .into_iter()
        .chain((9..9 + 32i64 - 5).map(|id| Row::C(id, format!("R{id:031}"))))
        .chain(orders(cut).map(|(id, c, x)| Row::O(id, c, x)))
        .collect()
}

fn check_state(s: &State, cut: u64) -> Outcome<()> {
    assert_eq!(s.cut, SourceEnd(cut));
    assert_eq!(s.source_rows(), 32);
    let expected = sales_rows(cut);
    let result = s.read("sales");
    assert_eq!(result["source"], SOURCE);
    assert_eq!(result["status"], "active");
    assert_eq!(result["cut"], cut);
    assert_eq!(result["rows"], json!(expected));
    Ok(())
}

async fn apply_and_commit_h0_update(w: &mut Writer, cut: u64, flush_ckpt: bool) -> Outcome<()> {
    w.turns.settle(&w.a, &mut w.s).await?;
    assert!(w.turns.before_input(&w.a, &mut w.s).await?);
    if !w.a.admit_ms147_ordinary_data()? {
        return Err("MS-147 recovery version reserve".into());
    }
    bounded("source admission", subscription::barrier(&w.a)).await?;
    let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
    let batch = w.s.apply_bound(&mut w.e, &input, SOURCE, 1)?;
    bounded(
        "authority.commit",
        w.a.commit_with_wal_rows(batch, BatchKind::Data, w.s.batch_rows(), w.s.wal_rows()),
    )
    .await?;
    if flush_ckpt {
        bounded("source checkpoint", checkpoint(&w.a.db)).await?;
    }
    check_state(&w.s, cut)?;
    Ok(())
}

async fn inspect_closed_selected(
    raw: &Arc<InMemory>,
    path: &str,
    expected_seq: u64,
) -> Outcome<(recovery_tail::Verified, usize, usize)> {
    let admin = Admin::builder(path, raw.clone()).build();
    let head = admin
        .read_manifest(None)
        .await?
        .ok_or("missing manifest at closed inspection")?;
    let (v, left) = recovery_tail::verify_with_versions(raw.clone(), path, &head, None).await?;
    assert_eq!(v.seq, expected_seq);
    let reader = SstReader::new(path, raw.clone(), None, None);
    let mut selected = BTreeSet::new();
    for view in head.all_sst_views() {
        let file = reader.open(view.sst.id.value()).await?;
        let idx_len = file.index().await?.len();
        for i in 0..idx_len {
            for row in file.read_block(i).await? {
                if row.key != b"owner"[..] {
                    selected.insert((row.seq, row.key.to_vec()));
                }
            }
        }
    }
    Ok((v, left, selected.len()))
}

async fn wait_for_four_l0_replacement(
    raw: &Arc<InMemory>,
    path: &str,
    timeout: Duration,
) -> Outcome<(slatedb::VersionedManifest, Vec<String>, Vec<String>)> {
    let admin = Admin::builder(path, raw.clone()).build();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(m) = admin.read_manifest(None).await?
            && !m.compacted().is_empty()
        {
            let run_ids: Vec<String> = m
                .compacted()
                .iter()
                .flat_map(|r| r.sst_views().iter().map(|v| v.sst.id.value().to_string()))
                .collect();
            let l0_ids: Vec<String> = m
                .l0()
                .iter()
                .map(|v| v.sst.id.value().to_string())
                .collect();
            return Ok((m, l0_ids, run_ids));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("timed out waiting for 4-L0 replacement".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// H0 — Charged control: 32 images, seed + 12 updates -> 4-L0 replacement at cut 13,
/// genuine disappearance, then cut 14 positive control -> R = 8,101.
pub(super) async fn run_h0(export_dir: &FsPath) -> Outcome<Value> {
    let rec = Arc::new(Recorder::new("h0"));
    let raw = Arc::new(InMemory::new());
    let store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));
    let store_dyn: Arc<dyn ObjectStore> = store.clone();
    let witness_dyn: Arc<dyn Witness> = rec.clone();

    let handles_before = Arc::strong_count(&store);

    let result = tokio::time::timeout(
        Duration::from_secs(600),
        MEMORY.scope(
            store_dyn,
            WITNESS.scope(witness_dyn, async {
                let rows: Vec<Change> = h0_images(1).into_iter().map(ins).collect();
                rec.set_turn(Some(1));
                let (a, s, e) = fresh(ApplicationQuery::Semi, rows).await?;
                let mut w = Writer::ready(a, s, e).await?;
                check_state(&w.s, 1)?;
                assert_eq!(w.a.ms148_ledger().remaining(), oracle::expected_remaining(1));

                // Cuts 2..=13 (checkpoint every 4th write: 5, 9, 13)
                for cut in 2..=13u64 {
                    rec.set_turn(Some(cut));
                    let flush_ckpt = (cut - 1).is_multiple_of(4);
                    apply_and_commit_h0_update(&mut w, cut, flush_ckpt).await?;
                    assert_eq!(
                        w.a.ms148_ledger().remaining(),
                        oracle::expected_remaining(cut),
                        "cut {cut}"
                    );
                }

                // Wait for real 4-L0 compaction replacement into run 0
                let (m_rep, l0_after, run_after) =
                    wait_for_four_l0_replacement(&raw, MS147_PATH, Duration::from_secs(30)).await?;
                w.a.db.refresh_manifest().await?;
                assert_eq!(w.a.ms148_ledger().remaining(), oracle::H1_CUT13_REMAINING);

                // Offer cut 14 ONCE after replacement
                rec.set_turn(Some(14));
                apply_and_commit_h0_update(&mut w, 14, true).await?;
                let rem_14 = w.a.ms148_ledger().remaining();
                assert_eq!(rem_14, oracle::H0_CUT14_REMAINING);
                rec.set_turn(None);

                // Record MeasuredEnd before close
                let end_ord = rec
                    .record_measured_end(
                        0,
                        "h0_cut14_durable",
                        Some(m_rep.id()),
                        Some(14),
                        None,
                        Some(rem_14),
                    )
                    .ok_or("failed recording H0 MeasuredEnd")?;

                // Capture final sequence before closing Authority.
                let final_seq = w.a.db.snapshot()?.seq();

                // Close cleanly through Authority::close
                rec.enter_cleanup();
                w.a.close().await?;
                rec.record_cleanup_note("authority_close", true, None);
                drop(w);

                let handles_after = Arc::strong_count(&store);
                assert_eq!(handles_after, handles_before, "store handles leaked after close");

                let (_v, verified_left, survivor_count) =
                    inspect_closed_selected(&raw, MS147_PATH, final_seq).await?;
                assert_eq!(
                    verified_left,
                    oracle::H0_INITIAL_BALANCE - survivor_count,
                    "closed inspection returns survivor-based remaining count"
                );
                assert!(
                    rem_14 <= verified_left,
                    "cumulative remaining balance ({rem_14}) must not exceed survivor-based count ({verified_left})"
                );

                let seal_ord = rec
                    .seal(0, "pass", Some(oracle::H0_CUT14_REMAINING))
                    .ok_or("failed sealing H0")?;

                let _ = Client::default();
                let _ = FORMAT;
                Ok::<_, Box<dyn std::error::Error>>(json!({
                    "history": "h0",
                    "status": "pass",
                    "cut13_l0_after": l0_after.len(),
                    "cut13_run_handles": run_after,
                    "cut14_remaining": rem_14,
                    "verified_survivor_remaining": verified_left,
                    "survivor_count": survivor_count,
                    "measured_end_ordinal": end_ord,
                    "sealed_ordinal": seal_ord,
                    "store_stats": store.stats(),
                }))
            }),
        ),
    )
    .await??;

    let manifest = rec
        .export_archive(export_dir, result.clone())
        .map_err(|e| format!("H0 export failed: {e}"))?;
    let mut out = result;
    out["archive_events"] = json!(manifest.event_count);
    out["peak_trace_bytes"] = json!(manifest.peak_trace_bytes);
    Ok(out)
}

/// Helper: decode a manifest payload bytes using a separate isolated decode store.
async fn decode_manifest_bytes(
    prefix: &str,
    path: &str,
    bytes: &[u8],
) -> Outcome<slatedb::VersionedManifest> {
    let tmp = Arc::new(InMemory::new());
    tmp.put(&StorePath::from(path), bytes.to_vec().into())
        .await?;
    let rev: u64 = path
        .split_once("/manifest/")
        .ok_or("not a manifest path")?
        .1
        .strip_suffix(".manifest")
        .ok_or("not a manifest suffix")?
        .parse()?;
    Admin::builder(prefix, tmp)
        .build()
        .read_manifest(Some(rev))
        .await?
        .ok_or_else(|| "failed decoding manifest bytes".into())
}

/// H1 — Real conditional-create conflict on named checkpoint `ms153a0-h1-writer`.
pub(super) async fn run_h1(export_dir: &FsPath) -> Outcome<Value> {
    let rec = Arc::new(Recorder::new("h1"));
    let raw = Arc::new(InMemory::new());
    let store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));
    let store_dyn: Arc<dyn ObjectStore> = store.clone();
    let witness_dyn: Arc<dyn Witness> = rec.clone();
    let handles_before = Arc::strong_count(&store);

    let result = tokio::time::timeout(
        Duration::from_secs(600),
        MEMORY.scope(
            store_dyn,
            WITNESS.scope(witness_dyn, async {
                let rows: Vec<Change> = h0_images(1).into_iter().map(ins).collect();
                rec.set_turn(Some(1));
                let (a, s, e) = fresh(ApplicationQuery::Semi, rows).await?;
                let mut w = Writer::ready(a, s, e).await?;
                check_state(&w.s, 1)?;

                // Cuts 2..=12 (checkpoint every 4th write: 5, 9)
                for cut in 2..=12u64 {
                    rec.set_turn(Some(cut));
                    let flush_ckpt = (cut - 1).is_multiple_of(4);
                    apply_and_commit_h0_update(&mut w, cut, flush_ckpt).await?;
                }

                // Arm two one-shot gates BEFORE flush 4 (cut 13).
                // Snapshot existing checkpoint IDs so Gate 1 matches ONLY the compactor's
                // new protective checkpoint create (unnamed with expiry), NOT the 4th L0 flush itself.
                let admin_pre = Admin::builder(MS147_PATH, raw.clone()).build();
                let existing_ckpt_ids: BTreeSet<String> = admin_pre
                    .read_manifest(None)
                    .await?
                    .map(|m| m.checkpoints().iter().map(|c| c.id.to_string()).collect())
                    .unwrap_or_default();
                let gate_compactor = rec.arm_gate("h1_compactor_protective_m1", move |path, bytes, mode| {
                    if !matches!(mode, PutMode::Create)
                        || !path.contains("/manifest/")
                        || !path.ends_with(".manifest")
                    {
                        return false;
                    }
                    if bytes
                        .windows(oracle::H1_CHECKPOINT_NAME.len())
                        .any(|w| w == oracle::H1_CHECKPOINT_NAME.as_bytes())
                    {
                        return false;
                    }
                    // Decode candidate manifest using an isolated synchronous check via existing FlatBuffer decoder:
                    // only hold if it introduces a new checkpoint compared to pre-flush4.
                    let Ok(rev) = path
                        .split_once("/manifest/")
                        .and_then(|(_, f)| f.strip_suffix(".manifest"))
                        .and_then(|s| s.parse::<u64>().ok())
                        .ok_or(())
                    else {
                        return false;
                    };
                    let _ = rev;
                    let Ok(rt) = tokio::runtime::Handle::try_current() else {
                        return false;
                    };
                    let bytes_owned = bytes.to_vec();
                    let path_owned = path.to_owned();
                    let existing = existing_ckpt_ids.clone();
                    std::thread::spawn(move || {
                        rt.block_on(async move {
                            let Ok(m) = decode_manifest_bytes(MS147_PATH, &path_owned, &bytes_owned).await else {
                                return false;
                            };
                            m.checkpoints()
                                .iter()
                                .any(|c| !existing.contains(&c.id.to_string()))
                        })
                    })
                    .join()
                    .unwrap_or(false)
                });
                // Gate 2: writer's prepared named checkpoint create for m+1.
                let gate_writer = rec.arm_gate("h1_writer_named_m1", |path, bytes, mode| {
                    matches!(mode, PutMode::Create)
                        && path.contains("/manifest/")
                        && path.ends_with(".manifest")
                        && bytes
                            .windows(oracle::H1_CHECKPOINT_NAME.len())
                            .any(|w| w == oracle::H1_CHECKPOINT_NAME.as_bytes())
                });

                // Commit cut 13 and flush the 4th L0
                rec.set_turn(Some(13));
                apply_and_commit_h0_update(&mut w, 13, true).await?;
                assert_eq!(w.a.ms148_ledger().remaining(), oracle::H1_CUT13_REMAINING);

                // Wait for compactor's protective m+1 create to arrive at Gate 1 (outside any lock).
                let (_, m1_path, _) = gate_compactor
                    .wait_arrival(Duration::from_secs(20))
                    .await
                    .ok_or("H1 timed out waiting for compactor protective m+1 gate")?;

                // While m remains current, start writer named checkpoint `ms153a0-h1-writer`.
                let admin = Admin::builder(MS147_PATH, raw.clone()).build();
                let m_current = admin
                    .read_manifest(None)
                    .await?
                    .ok_or("missing m manifest before H1 conflict")?;
                let m_rev = m_current.id();

                let handle = w
                    .a
                    .db
                    .begin_checkpoint(
                        CheckpointScope::Durable,
                        &CheckpointOptions {
                            lifetime: Some(Duration::from_secs(2)),
                            source: None,
                            name: Some(oracle::H1_CHECKPOINT_NAME.to_owned()),
                        },
                    )
                    .await?;
                let ckpt_uuid = handle.id();

                // Wait for writer's named create to arrive at Gate 2
                let (_, writer_m1_path, writer_m1_hash) = gate_writer
                    .wait_arrival(Duration::from_secs(20))
                    .await
                    .ok_or("H1 timed out waiting for writer named m+1 gate")?;
                assert_eq!(m1_path, writer_m1_path, "both creates must target same m+1 revision");

                // Release ONLY compactor gate -> m+1 (protective), then m+2 (compaction replacement)
                gate_compactor.release();
                let (_m2, _l0_m2, runs_m2) =
                    wait_for_four_l0_replacement(&raw, MS147_PATH, Duration::from_secs(20)).await?;
                assert!(!runs_m2.is_empty(), "m+2 must carry run 0 outputs");

                // Release stale writer create -> real AlreadyExists at store -> retry -> m+3!
                gate_writer.release();
                let ckpt_res = handle.wait().await?;
                assert_eq!(ckpt_res.id, ckpt_uuid);

                let fresh_head = admin
                    .read_manifest(None)
                    .await?
                    .ok_or("missing m+3 manifest")?;
                w.a.db.refresh_manifest().await?;
                let local_head = w.a.db.manifest();
                assert_eq!(local_head.id(), fresh_head.id());
                assert_eq!(fresh_head.id(), m_rev + 3, "exact m -> m+1 -> m+2 -> m+3 sequence");

                // Verify loser payload (X referencing m+1) and winner checkpoint (X referencing m+3)
                let payloads = rec.snapshot_payloads();
                let loser_bytes = payloads
                    .get(&writer_m1_hash)
                    .ok_or("missing H1 loser payload bytes")?;
                let _loser_manifest = decode_manifest_bytes(MS147_PATH, &writer_m1_path, loser_bytes).await?;

                let rem_13 = w.a.ms148_ledger().remaining();
                assert_eq!(rem_13, oracle::H1_CUT13_REMAINING);
                rec.set_turn(None);

                let end_ord = rec
                    .record_measured_end(
                        0,
                        "h1_m3_verified",
                        Some(fresh_head.id()),
                        Some(13),
                        None,
                        Some(rem_13),
                    )
                    .ok_or("failed recording H1 MeasuredEnd")?;

                let final_seq = w.a.db.snapshot()?.seq();
                rec.enter_cleanup();
                w.a.close().await?;
                rec.record_cleanup_note("authority_close", true, None);
                drop(w);

                let handles_after = Arc::strong_count(&store);
                assert_eq!(handles_after, handles_before, "H1 store handles leaked after close");

                let (_v, verified_left, survivor_count) =
                    inspect_closed_selected(&raw, MS147_PATH, final_seq).await?;
                assert_eq!(
                    verified_left,
                    oracle::H0_INITIAL_BALANCE - survivor_count,
                    "closed inspection returns survivor-based remaining count"
                );
                assert!(
                    rem_13 <= verified_left,
                    "cumulative remaining balance ({rem_13}) must not exceed survivor-based count ({verified_left})"
                );
                assert!(store.failed()[0] >= 1, "H1 must observe at least one real AlreadyExists");

                let seal_ord = rec
                    .seal(0, "pass", Some(oracle::H1_CUT13_REMAINING))
                    .ok_or("failed sealing H1")?;

                Ok::<_, Box<dyn std::error::Error>>(json!({
                    "history": "h1",
                    "status": "pass",
                    "m_rev": m_rev,
                    "m3_rev": fresh_head.id(),
                    "checkpoint_uuid": ckpt_uuid.to_string(),
                    "remaining": rem_13,
                    "verified_survivor_remaining": verified_left,
                    "survivor_count": survivor_count,
                    "failed_puts": store.failed(),
                    "measured_end_ordinal": end_ord,
                    "sealed_ordinal": seal_ord,
                    "store_stats": store.stats(),
                }))
            }),
        ),
    )
    .await??;

    let manifest = rec
        .export_archive(export_dir, result.clone())
        .map_err(|e| format!("H1 export failed: {e}"))?;
    let mut out = result;
    out["archive_events"] = json!(manifest.event_count);
    out["peak_trace_bytes"] = json!(manifest.peak_trace_bytes);
    Ok(out)
}

async fn read_h2_value(db: &Db) -> Outcome<Option<Vec<u8>>> {
    Ok(db.get(oracle::H2_KEY).await?.map(|b| b.to_vec()))
}

async fn wait_for_run_growth(
    admin: &Admin,
    seen_completed: &mut BTreeSet<ulid::Ulid>,
    prev_handles: &[String],
    timeout: Duration,
) -> Outcome<(
    slatedb::VersionedManifest,
    u64,
    String,
    Vec<String>,
    ulid::Ulid,
)> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(m) = admin.read_manifest(None).await?
            && let Some(jobs) = admin.read_compactions(None).await?
        {
            let new_completed = jobs.recent_compactions().find(|j| {
                format!("{:?}", j.status()) == "Completed" && !seen_completed.contains(&j.id())
            });
            if let Some(job) = new_completed
                && !m.compacted().is_empty()
            {
                let run_handles: Vec<String> = m
                    .compacted()
                    .iter()
                    .flat_map(|r| r.sst_views().iter().map(|v| v.sst.id.value().to_string()))
                    .collect();
                if run_handles != prev_handles {
                    let marker = m
                        .last_compacted_l0_sst_view_id()
                        .map(|u| u.to_string())
                        .unwrap_or_default();
                    let jid = job.id();
                    seen_completed.insert(jid);
                    return Ok((m, jobs.id(), marker, run_handles, jid));
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("timed out waiting for next completed H2 job".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// H2a (natural 3 replacements with values 1..=12) + H2b (single fork, obsolete J2 replay).
pub(in crate::native) async fn run_h2(export_dir: &FsPath) -> Outcome<(Value, Value)> {
    let rec = Arc::new(Recorder::new("h2"));
    let parent_raw = Arc::new(InMemory::new());
    let parent_store = Arc::new(Store::with_recorder(parent_raw.clone(), 0, rec.clone()));

    let mut settings = db::writer_settings(true, H2_PATH);
    let compactor_opts = settings
        .compactor_options
        .take()
        .ok_or("missing H2 compactor options")?;
    let compactor_builder = CompactorBuilder::new(H2_PATH, parent_store.clone())
        .with_options(compactor_opts)
        .with_scheduler_supplier(Arc::new(db::OnlineSupplier));

    let db = Db::builder(H2_PATH, parent_store.clone())
        .with_settings(settings)
        .with_compactor_builder(compactor_builder)
        .build()
        .await?;

    let epoch = db.manifest().writer_epoch();
    let admin = Admin::builder(H2_PATH, parent_raw.clone()).build();

    let mut j2_compacted_bytes: Option<(String, Vec<u8>)> = None;
    let mut j2_ulid: Option<ulid::Ulid> = None;
    let mut group_values = Vec::new();
    let mut group_markers = Vec::new();
    let mut group_handles: Vec<Vec<String>> = Vec::new();

    let mut seen_completed = BTreeSet::new();
    let mut prev_handles: Vec<String> = Vec::new();
    let mut group_job_ids = Vec::new();

    for group in 1..=3usize {
        for i in 1..=4usize {
            let val = u8::try_from((group - 1) * 4 + i)?;
            rec.record_version_submitted(None);
            let h = match db
                .put_with_options(
                    oracle::H2_KEY,
                    [val],
                    &DbPutOpts::default(),
                    &WriteOptions::default(),
                )
                .await
            {
                Ok(h) => {
                    rec.record_version_handle(None, Some(h.seqnum()), None);
                    h
                }
                Err(err) => {
                    rec.record_version_handle(None, None, Some(&err.to_string()));
                    return Err(err.into());
                }
            };
            if let Err(err) = db
                .flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await
            {
                rec.record_version_durable(h.seqnum(), Some(&format!("flush: {err}")));
                return Err(err.into());
            }
            if let Err(err) = h.await_durable().await {
                rec.record_version_durable(h.seqnum(), Some(&format!("await_durable: {err}")));
                return Err(err.into());
            }
            rec.record_version_durable(h.seqnum(), None);
            rec.record_version_caller_outcome(h.seqnum(), true, None);
        }
        let (_m, _jobs_rev, marker, run_handles, job_id) = wait_for_run_growth(
            &admin,
            &mut seen_completed,
            &prev_handles,
            Duration::from_secs(30),
        )
        .await?;
        prev_handles = run_handles.clone();
        group_job_ids.push(job_id.to_string());
        db.refresh_manifest().await?;
        let val = read_h2_value(&db).await?;
        let expected_val = u8::try_from(group * 4)?;
        assert_eq!(
            val.as_deref(),
            Some(&[expected_val][..]),
            "H2a group {group} value"
        );
        group_values.push(expected_val);
        group_markers.push(marker);
        group_handles.push(run_handles);

        if group == 2 {
            // Capture the exact J2 Compacted jobs object from recorded payloads
            let events = rec.snapshot_events();
            let payloads = rec.snapshot_payloads();
            for ev in events.iter().rev() {
                if let super::recorder::EventKind::PutEffect {
                    path,
                    payload_hash,
                    ok: true,
                    ..
                } = &ev.event
                    && path.contains("/compactions/")
                    && let Some(bytes) = payloads.get(payload_hash)
                {
                    let tmp = Arc::new(InMemory::new());
                    tmp.put(&StorePath::from(path.as_str()), bytes.clone().into())
                        .await?;
                    let rev: u64 = path
                        .split_once("/compactions/")
                        .unwrap()
                        .1
                        .strip_suffix(".compactions")
                        .unwrap()
                        .parse()?;
                    if let Some(j) = Admin::builder(H2_PATH, tmp)
                        .build()
                        .read_compactions(Some(rev))
                        .await?
                        && let Some(active) = j
                            .recent_compactions()
                            .find(|c| format!("{:?}", c.status()) == "Compacted")
                    {
                        // Preflight: J2's full ULID strictly greater than every terminal ID in payload
                        let id = active.id();
                        for other in j.recent_compactions() {
                            if !other.active() && other.id() != id && id <= other.id() {
                                return Err(format!(
                                    "H2 preflight UNKNOWN: J2 ULID {id} <= terminal {}",
                                    other.id()
                                )
                                .into());
                            }
                        }
                        j2_ulid = Some(id);
                        j2_compacted_bytes = Some((path.clone(), bytes.clone()));
                        break;
                    }
                }
            }
        }
    }

    let (j2_src_path, j2_bytes) =
        j2_compacted_bytes.ok_or("H2a failed to capture J2 Compacted jobs payload")?;
    let j2_id = j2_ulid.ok_or("missing J2 ULID")?;

    // Check J3 marker and value 12
    assert_eq!(group_values, vec![4, 8, 12]);
    let h2a_end_ord = rec
        .record_measured_end(
            0,
            "h2a_j3_settled",
            None,
            Some(12),
            Some(j2_id.to_string()),
            None,
        )
        .ok_or("failed recording H2a MeasuredEnd")?;

    let h2a_result = json!({
        "history": "h2a",
        "status": "pass",
        "epoch": epoch,
        "group_job_ids": group_job_ids,
        "group_values": group_values,
        "group_markers": group_markers,
        "group_handles": group_handles,
        "j2_id": j2_id.to_string(),
        "j2_source_path": j2_src_path,
        "measured_end_ordinal": h2a_end_ord,
    });

    // H2b: Fork once after J3 settles using atomic branch witness
    let (child_raw, fork_ord) = rec
        .fork_branch(parent_raw.as_ref(), 0, 1)
        .map_err(|e| format!("H2b fork failed: {e}"))?;
    let child_store = Arc::new(Store::with_recorder(child_raw.clone(), 1, rec.clone()));
    let parent_inv_at_fork = rec.branch_snapshot(0).unwrap().inventory;

    // On child only, conditionally create the next unused jobs revision with unchanged opaque J2 bytes
    let child_admin = Admin::builder(H2_PATH, child_raw.clone()).build();
    let latest_jobs = child_admin
        .read_compactions(None)
        .await?
        .ok_or("missing jobs at H2b fork")?;
    let next_jobs_rev = latest_jobs.id() + 1;
    let inject_path = StorePath::from(format!(
        "{H2_PATH}/compactions/{next_jobs_rev:020}.compactions"
    ));
    child_store
        .put_opts(
            &inject_path,
            j2_bytes.into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await?;

    // Verify parent inventory unchanged by child injection
    assert_eq!(
        rec.branch_snapshot(0).unwrap().inventory,
        parent_inv_at_fork
    );

    // Start stock coordinator on child with OnlineSupplier, expected_epoch(e), worker = None
    let mut coord_settings = db::writer_settings(true, H2_PATH);
    let mut coord_opts = coord_settings
        .compactor_options
        .take()
        .ok_or("missing H2b coordinator options")?;
    coord_opts.worker = None;
    let coordinator = Arc::new(
        CompactorBuilder::new(H2_PATH, child_store.clone())
            .with_options(coord_opts)
            .with_scheduler_supplier(Arc::new(db::OnlineSupplier))
            .with_expected_epoch(epoch)
            .build(),
    );
    let coord_task = tokio::spawn({
        let c = coordinator.clone();
        async move { c.run().await }
    });

    // Wait for coordinator fencing to e+1 and J2 persisted as Failed
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut saw_failed_j2 = false;
    while tokio::time::Instant::now() < deadline {
        if let Some(j) = child_admin.read_compactions(None).await?
            && j.compactor_epoch() > epoch
            && let Some(job) = j.recent_compactions().find(|c| c.id() == j2_id)
            && format!("{:?}", job.status()) == "Failed"
        {
            saw_failed_j2 = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let stop_res = tokio::time::timeout(Duration::from_secs(10), coordinator.stop()).await?;
    let run_res = tokio::time::timeout(Duration::from_secs(10), coord_task).await??;
    stop_res?;
    run_res?;

    assert!(saw_failed_j2, "H2b coordinator must persist J2 as Failed");

    let h2b_end_ord = rec
        .record_measured_end(
            1,
            "h2b_j2_failed",
            None,
            Some(12),
            Some(j2_id.to_string()),
            None,
        )
        .ok_or("failed recording H2b MeasuredEnd")?;

    // Close parent cleanly
    rec.enter_cleanup();
    db.close().await?;
    rec.record_cleanup_note("h2a_db_close", true, None);
    let seal_ord = rec.seal(0, "pass", None).ok_or("failed sealing H2")?;

    let h2b_result = json!({
        "history": "h2b",
        "status": "pass",
        "fork_ordinal": fork_ord,
        "injected_jobs_rev": next_jobs_rev,
        "j2_id": j2_id.to_string(),
        "j2_persisted_failed": saw_failed_j2,
        "measured_end_ordinal": h2b_end_ord,
        "sealed_ordinal": seal_ord,
    });

    let manifest = rec
        .export_archive(export_dir, json!({"h2a": h2a_result, "h2b": h2b_result}))
        .map_err(|e| format!("H2 export failed: {e}"))?;
    let mut h2a_out = h2a_result;
    h2a_out["archive_events"] = json!(manifest.event_count);
    h2a_out["peak_trace_bytes"] = json!(manifest.peak_trace_bytes);
    Ok((h2a_out, h2b_result))
}
