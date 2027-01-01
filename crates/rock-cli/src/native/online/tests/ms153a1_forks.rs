//! MS-153A.1 v8 real charged submission-cut forks (L1, L2, L3) and real
//! C4a/C4b crash-cut forks (including R1 terminal `Failed` check and R4 recovery
//! from the resulting prefix after interrupted verification).
//!
//! Every L1/L2/L3 fork exercises the ACTUAL Rockstream reservation and charged
//! dispatch path (`Authority::commit_with_wal_rows` inside `MEMORY` + `WITNESS`),
//! verifies exact cold recovery before new input, reoffers/deduplicates cut 2,
//! applies the distinguishing cut-3 correction, and applies 32 subsequent changes.
use super::super::meter::Store;
use super::*;
use crate::native::db::inherited;
use crate::native::recovery_dispatch::{MEMORY, WITNESS};
use object_store::{PutMode, memory::InMemory};
use slatedb::admin::Admin;
use std::time::Duration;

fn seed_32_changes() -> Vec<Change> {
    [Row::C(1, "North".into()), Row::C(2, "South".into())]
        .into_iter()
        .chain((9..9 + 32i64 - 5).map(|id| Row::C(id, format!("R{id:031}"))))
        .chain(orders(1).map(|(id, c, x)| Row::O(id, c, x)))
        .map(ins)
        .collect()
}

/// Shared cold object-only recovery + pre-input oracle + optional duplicate reoffer
/// + distinguishing correction + 32 subsequent changes.
pub(super) async fn recover_and_continue_32(
    child: Arc<InMemory>,
    expected_cut: u64,
    expected_r0: usize,
    reoffer_cut2_as_dup: bool,
    reoffer_cut2_fresh: bool,
    correction_cut: u64,
) -> Outcome<Value> {
    recover_and_continue_32_with_post_verify(
        child,
        expected_cut,
        expected_r0,
        reoffer_cut2_as_dup,
        reoffer_cut2_fresh,
        correction_cut,
        None,
    )
    .await
}

pub(super) async fn recover_and_continue_32_with_post_verify(
    child: Arc<InMemory>,
    expected_cut: u64,
    expected_r0: usize,
    reoffer_cut2_as_dup: bool,
    reoffer_cut2_fresh: bool,
    correction_cut: u64,
    assert_absorbed_job_failed: Option<&str>,
) -> Outcome<Value> {
    let admin = Admin::builder(MS147_PATH, child.clone()).build();
    let head = admin
        .read_manifest(None)
        .await?
        .ok_or("missing cold recovery manifest")?;
    let (_v, left) =
        recovery_tail::verify_with_versions(child.clone(), MS147_PATH, &head, None).await?;
    assert_eq!(left, expected_r0, "cold pre-open R0 mismatch");

    let (used_specialized, absorbed_post_status, final_cut, final_r, total_wal_rows) = MEMORY
        .scope(child.clone(), async {
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let mut cap = cold_a
                .c4b_requirement()
                .map(|_| recovery_tail::RawRestoreCapture::new());
            let mut cold_s = State::restore_overlap_ms146_with_capture(
                &cold_a.db,
                &mut cold_e,
                Some(5),
                FORMAT,
                cap.as_mut(),
            )
            .await?;

            // Pre-input verification against independent oracle expectations.
            assert_eq!(cold_s.cut, SourceEnd(expected_cut));
            assert_eq!(
                cold_s.read("sales")["rows"],
                json!(sales_rows(expected_cut))
            );
            assert_eq!(cold_a.ledger_remaining(), Some(expected_r0));

            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_s.set_owner_sequence(cold_a.db.snapshot()?.seq());
            let specialized = if let Some(capture) = cap {
                cold_a
                    .verify_c4b_and_startup_collect(&capture, &mut cold_e.counters)
                    .await?;
                true
            } else {
                cold_a.startup_collect().await?;
                false
            };
            assert_eq!(
                cold_a.ledger_remaining(),
                Some(expected_r0),
                "cold recovery/reconciliation must preserve R0"
            );

            let absorbed_status = if let Some(job_id) = assert_absorbed_job_failed {
                let jobs = Admin::builder(MS147_PATH, child.clone())
                    .build()
                    .read_compactions(None)
                    .await?
                    .ok_or("missing post-C4b jobs immediately after verify")?;
                let st = jobs
                    .recent_compactions()
                    .find(|j| j.id().to_string() == job_id)
                    .map(|j| format!("{:?}", j.status()));
                assert_eq!(
                    st.as_deref(),
                    Some("Failed"),
                    "R1 absorbed C4b job {job_id} must be terminal Failed immediately after verify, got {st:?}"
                );
                st
            } else {
                None
            };

            let mut turns = subscription::Turns::default();
            let mut total_wal: usize = 0;

            if reoffer_cut2_as_dup {
                let dup = tx(2, vec![upd(changing(1), changing(2))]);
                let _dup_b = cold_s.apply_bound(&mut cold_e, &dup, SOURCE, 1)?;
                assert_eq!(cold_s.batch_rows(), 0, "duplicate cut 2 must be zero-row");
                assert_eq!(cold_s.wal_rows(), 0, "duplicate cut 2 must be zero-WAL");
                assert_eq!(cold_s.cut, SourceEnd(expected_cut));
                assert_eq!(
                    cold_s.read("sales")["rows"],
                    json!(sales_rows(expected_cut))
                );
                assert_eq!(cold_a.ledger_remaining(), Some(expected_r0));
            }

            let first_cut = if reoffer_cut2_fresh {
                2
            } else {
                correction_cut
            };
            let end_cut = correction_cut + 32; // correction + 32 subsequent changes
            for cut in first_cut..=end_cut {
                turns.settle(&cold_a, &mut cold_s).await?;
                assert!(turns.before_input(&cold_a, &mut cold_s).await?);
                assert!(cold_a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&cold_a)).await?;
                let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                let batch = cold_s.apply_bound(&mut cold_e, &input, SOURCE, 1)?;
                let wal = cold_s.wal_rows();
                total_wal += wal;
                cold_a
                    .commit_with_wal_rows(batch, BatchKind::Data, cold_s.batch_rows(), wal)
                    .await?;
                if cut % 4 == 0 || cut == end_cut {
                    checkpoint(&cold_a.db).await?;
                }
                assert_eq!(cold_s.cut, SourceEnd(cut));
                assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(cut)));
            }
            let final_r = cold_a.ledger_remaining();
            assert_eq!(
                final_r,
                Some(expected_r0 - total_wal),
                "final ledger R must equal R0 minus sum of post-recovery WAL debits"
            );
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>((
                specialized,
                absorbed_status,
                end_cut,
                final_r,
                total_wal,
            ))
        })
        .await?;

    Ok(json!({
        "cold_cut": expected_cut,
        "r0": expected_r0,
        "used_specialized_verifier": used_specialized,
        "absorbed_post_status": absorbed_post_status,
        "reoffer_cut2_dup": reoffer_cut2_as_dup,
        "reoffer_cut2_fresh": reoffer_cut2_fresh,
        "correction_cut": correction_cut,
        "final_cut": final_cut,
        "changes_after_correction": 32,
        "post_recovery_wal_rows": total_wal_rows,
        "final_r": final_r,
    }))
}

/// Real charged L1, L2, and L3 submission-cut forks (MS-153A.1 v8 §5).
/// Each exercises the actual `Authority::commit_with_wal_rows` reservation & charged
/// dispatch path through `MEMORY` + `WITNESS` + `Store::with_recorder`.
pub(super) async fn run_l1_l2_l3_forks() -> Outcome<Value> {
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    let trace_base = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from);

    // --- L1: actual reservation debits R=8153->8149, aborts BEFORE VersionSubmitted/db.write ---
    let l1_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l1"));
    let l1_raw = Arc::new(InMemory::new());
    let l1_store = Arc::new(Store::with_recorder(l1_raw.clone(), 0, l1_rec.clone()));
    let l1_child = MEMORY
        .scope(
            l1_store.clone(),
            WITNESS.scope(l1_rec.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let mut turns = subscription::Turns::default();
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                assert_eq!(s.wal_rows(), 4);

                let events_before_l1 = l1_rec.snapshot_events().len();
                l1_rec.arm_after_debit_abort(4);
                let err = a
                    .commit_with_wal_rows(batch2, BatchKind::Data, s.batch_rows(), s.wal_rows())
                    .await
                    .expect_err("L1 must abort after debit before submission");
                assert!(
                    err.to_string().contains("L1 test abort after debit"),
                    "unexpected L1 error: {err}"
                );
                // Live writer has debited R = 8149 with sum(B) = 4 and ZERO submission/WAL dispatch.
                assert_eq!(a.ledger_remaining(), Some(8_149));
                let l1_slice = &l1_rec.snapshot_events()[events_before_l1..];
                let saw_reserve = l1_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionReserved {
                            before: 8_153,
                            delta: 4,
                            after: 8_149,
                            accepted: true,
                            ..
                        }
                    )
                });
                let saw_submit = l1_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionSubmitted { .. }
                    )
                });
                assert!(saw_reserve, "L1 must record VersionReserved 8153->8149");
                assert!(!saw_submit, "L1 must NOT submit after debit abort");

                let forked = Arc::new(l1_raw.fork());
                l1_rec.seal(0, "pass", Some(8_149));
                a.close().await?;
                drop((a, s, e, turns));
                Ok::<_, Box<dyn std::error::Error>>(forked)
            }),
        )
        .await?;
    if let Some(base) = &trace_base {
        let l1_dir = base.join("a1_l1");
        if !l1_dir.join("manifest.json").exists() {
            l1_rec.export_archive(
                &l1_dir,
                json!({"case": "l1", "cut": "after_debit_before_submit"}),
            )?;
        }
    }
    let l1_cold = recover_and_continue_32(l1_child, 1, 8_153, false, true, 3).await?;

    // --- L2: actual charged WAL dispatch held at before_put_gate BEFORE forwarding (suppressed) ---
    let l2_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l2"));
    let l2_raw = Arc::new(InMemory::new());
    let l2_store = Arc::new(Store::with_recorder(l2_raw.clone(), 0, l2_rec.clone()));
    let l2_child = MEMORY
        .scope(
            l2_store.clone(),
            WITNESS.scope(l2_rec.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let mut turns = subscription::Turns::default();
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                assert_eq!(s.wal_rows(), 4);

                let wal_prefix = format!("{MS147_PATH}/wal/");
                let g_wal = l2_rec.arm_gate("l2_wal_suppress", move |p, _b, mode| {
                    matches!(mode, PutMode::Create) && p.starts_with(&wal_prefix)
                });
                let events_before_l2 = l2_rec.snapshot_events().len();
                let a = Arc::new(a);
                let write_task = tokio::spawn({
                    let a_ref = a.clone();
                    let batch_rows = s.batch_rows();
                    let wal_rows = s.wal_rows();
                    let rec_c = l2_rec.clone();
                    let store_c = l2_store.clone();
                    MEMORY.scope(
                        store_c,
                        WITNESS.scope(rec_c, async move {
                            a_ref
                                .commit_with_wal_rows(batch2, BatchKind::Data, batch_rows, wal_rows)
                                .await
                                .map_err(|e| e.to_string())
                        }),
                    )
                });
                let (attempt_id, wal_path, _) =
                    g_wal
                        .wait_arrival(Duration::from_secs(10))
                        .await
                        .ok_or("L2 WAL gate did not fire on actual commit_with_wal_rows")?;

                // While held: R is debited (8149), PutForward fired, PutEffect NOT fired for wal_path.
                assert_eq!(a.ledger_remaining(), Some(8_149));
                let l2_slice = &l2_rec.snapshot_events()[events_before_l2..];
                let saw_reserve = l2_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionReserved {
                            before: 8_153,
                            delta: 4,
                            after: 8_149,
                            accepted: true,
                            ..
                        }
                    )
                });
                let saw_forward = l2_slice.iter().any(|ev| {
                    matches!(
                        &ev.event,
                        super::ms153a0::recorder::EventKind::PutForward { path, .. }
                            if path == &wal_path
                    )
                });
                let saw_effect = l2_slice.iter().any(|ev| {
                    matches!(
                        &ev.event,
                        super::ms153a0::recorder::EventKind::PutEffect { path, .. }
                            if path == &wal_path
                    )
                });
                assert!(saw_reserve, "L2 must reserve R=8153->8149");
                assert!(saw_forward, "L2 must record PutForward before gate");
                assert!(!saw_effect, "L2 must NOT have PutEffect before forwarding");

                // Fork child while WAL is suppressed (definitively excluded on child).
                let suppressed_fork = Arc::new(l2_raw.fork());
                l2_rec.record_put_suppressed(0, attempt_id, &wal_path, "l2_fork_before_forward");
                l2_rec.seal(0, "pass", Some(8_149));
                // Cleanly release parent task and close parent store (child is completely isolated).
                g_wal.release();
                l2_rec.release_all_gates();
                let _ = tokio::time::timeout(Duration::from_secs(10), write_task).await;
                Arc::try_unwrap(a)
                    .map_err(|_| "L2 writer task still holds Authority")?
                    .close()
                    .await?;
                Ok::<_, Box<dyn std::error::Error>>(suppressed_fork)
            }),
        )
        .await?;
    if let Some(base) = &trace_base {
        let l2_dir = base.join("a1_l2");
        if !l2_dir.join("manifest.json").exists() {
            l2_rec.export_archive(
                &l2_dir,
                json!({"case": "l2", "cut": "after_dispatch_before_forward"}),
            )?;
        }
    }
    let l2_cold = recover_and_continue_32(l2_child, 1, 8_153, false, true, 3).await?;

    // --- L3: actual charged WAL effect LANDS, reply held at after_put_gate BEFORE PutConfirm ---
    let l3_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l3"));
    let l3_raw = Arc::new(InMemory::new());
    let l3_store = Arc::new(Store::with_recorder(l3_raw.clone(), 0, l3_rec.clone()));
    let l3_child = MEMORY
        .scope(
            l3_store.clone(),
            WITNESS.scope(l3_rec.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let mut turns = subscription::Turns::default();
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                assert_eq!(s.wal_rows(), 4);

                let wal_prefix = format!("{MS147_PATH}/wal/");
                let g_after = l3_rec.arm_after_put_gate("l3_lost_reply", move |p, _b, mode| {
                    matches!(mode, PutMode::Create) && p.starts_with(&wal_prefix)
                });
                let events_before_l3 = l3_rec.snapshot_events().len();
                let a = Arc::new(a);
                let write_task = tokio::spawn({
                    let a_ref = a.clone();
                    let batch_rows = s.batch_rows();
                    let wal_rows = s.wal_rows();
                    let rec_c = l3_rec.clone();
                    let store_c = l3_store.clone();
                    MEMORY.scope(
                        store_c,
                        WITNESS.scope(rec_c, async move {
                            a_ref
                                .commit_with_wal_rows(batch2, BatchKind::Data, batch_rows, wal_rows)
                                .await
                                .map_err(|e| e.to_string())
                        }),
                    )
                });
                let (_attempt_id, wal_path, _) = g_after
                    .wait_arrival(Duration::from_secs(10))
                    .await
                    .ok_or("L3 after_put_gate did not fire")?;

                // While reply is held: PutEffect { ok: true } IS recorded, PutConfirm has NOT fired yet,
                // caller has NOT observed durability success, R = 8149.
                assert_eq!(a.ledger_remaining(), Some(8_149));
                let l3_slice = &l3_rec.snapshot_events()[events_before_l3..];
                let saw_effect_ok = l3_slice.iter().any(|ev| {
                    matches!(
                        &ev.event,
                        super::ms153a0::recorder::EventKind::PutEffect { path, ok: true, .. }
                            if path == &wal_path
                    )
                });
                let saw_confirm = l3_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::PutConfirm { .. }
                    )
                });
                let saw_durable = l3_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionDurable { .. }
                    )
                });
                assert!(saw_effect_ok, "L3 must have physical WAL PutEffect ok=true");
                assert!(!saw_confirm, "L3 must NOT have PutConfirm before reply");
                assert!(!saw_durable, "L3 must NOT have VersionDurable before reply");

                // Fork child with physical WAL effect present and lost caller reply.
                let committed_fork = Arc::new(l3_raw.fork());
                l3_rec.seal(0, "pass", Some(8_149));
                g_after.release();
                l3_rec.release_all_gates();
                let _ = tokio::time::timeout(Duration::from_secs(10), write_task).await;
                Arc::try_unwrap(a)
                    .map_err(|_| "L3 writer task still holds Authority")?
                    .close()
                    .await?;
                Ok::<_, Box<dyn std::error::Error>>(committed_fork)
            }),
        )
        .await?;
    if let Some(base) = &trace_base {
        let l3_dir = base.join("a1_l3");
        if !l3_dir.join("manifest.json").exists() {
            l3_rec.export_archive(
                &l3_dir,
                json!({"case": "l3", "cut": "after_effect_before_confirm"}),
            )?;
        }
    }
    let l3_cold = recover_and_continue_32(l3_child, 2, 8_149, true, false, 3).await?;

    Ok(json!({
        "status": "pass",
        "l1": l1_cold,
        "l2": l2_cold,
        "l3": l3_cold,
    }))
}

/// Real charged C4a (`SourcesPresent`) and C4b (`OutputAlreadySelected`) crash-cut forks
/// using a real 4-L0 compaction on `ms147-v1/sales`, recovering:
/// - C4a cold -> cut 4 -> correction 5 + 32 changes (6..=37)
/// - R4: fork C4b, interrupt `verify_c4b_and_startup_collect` with exhausted meter,
///   then RECOVER FROM THE RESULTING PREFIX (not untouched `c4b_child`)!
/// - C4b (R1): recover untouched `c4b_child` through `verify_c4b_and_startup_collect`,
///   verify terminal `Failed` status on absorbed job + unchanged ledger R, then
///   correction 5 + 32 changes (6..=37).
pub(super) async fn run_c4a_c4b_real_forks() -> Outcome<Value> {
    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c4-real-forks"));
    let admin = Admin::builder(MS147_PATH, raw.clone()).build();

    let (c4a_child, c4b_child, c4b_job_id_str) = {
        MEMORY
            .scope(raw.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                let mut turns = subscription::Turns::default();
                for cut in 2..=3u64 {
                    turns.settle(&a, &mut s).await?;
                    assert!(turns.before_input(&a, &mut s).await?);
                    assert!(a.admit_ms147_ordinary_data()?);
                    bounded("source admission", subscription::barrier(&a)).await?;
                    let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                    let batch = s.apply_bound(&mut e, &input, SOURCE, 1)?;
                    a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
                        .await?;
                    a.db.flush_with_options(slatedb::config::FlushOptions {
                        flush_type: slatedb::config::FlushType::MemTable,
                    })
                    .await?;
                }
                a.close().await?;
                drop((a, s, e, turns));
                Ok::<_, Box<dyn std::error::Error>>(())
            })
            .await?;

        let metered_store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));
        let mut settings = db::writer_settings(true, MS147_PATH);
        let opts = settings
            .compactor_options
            .take()
            .ok_or("missing compactor options")?;
        let compactor_builder = slatedb::CompactorBuilder::new(MS147_PATH, metered_store.clone())
            .with_options(opts)
            .with_scheduler_supplier(Arc::new(db::OnlineSupplier));
        let db = slatedb::Db::builder(MS147_PATH, metered_store.clone())
            .with_settings(settings)
            .with_compactor_builder(compactor_builder)
            .build()
            .await?;
        let epoch2 = db.manifest().writer_epoch();
        let owner_val =
            recovery_tail::owner_value(MS147_PATH, epoch2, recovery_tail::Continuation::Normal, 0);
        let mut owner_b = slatedb::WriteBatch::new();
        owner_b.put(b"owner", owner_val.as_bytes());
        let ho = db.write(owner_b).await?;
        db.flush().await?;
        ho.await_durable().await?;

        let mut e2 = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
        let mut s2 = State::restore_overlap_ms146(&db, &mut e2, 5, FORMAT).await?;
        s2.set_owner_sequence(db.snapshot()?.seq());
        let input4 = tx(4, vec![upd(changing(3), changing(4))]);
        let cut4_batch = s2.apply_bound(&mut e2, &input4, SOURCE, 1)?;

        let before_4th = admin
            .read_manifest(None)
            .await?
            .ok_or("missing C4 manifest before 4th L0")?;
        let p_manifest = format!("{MS147_PATH}/manifest/");
        let min_replace = before_4th.id() + 2;
        let g_replace = rec.arm_gate("c4a_before_replace", move |p, _b, mode| {
            if !matches!(mode, PutMode::Create) {
                return false;
            }
            if let Some(rest) = p.strip_prefix(&p_manifest)
                && let Some(id_s) = rest.strip_suffix(".manifest")
                && let Ok(id) = id_s.parse::<u64>()
            {
                return id > min_replace;
            }
            false
        });

        let h4 = db.write(cut4_batch).await?;
        db.flush().await?;
        h4.await_durable().await?;
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await?;

        g_replace
            .wait_arrival(Duration::from_secs(10))
            .await
            .ok_or("C4a gate did not fire")?;
        let c4a_fork = Arc::new(raw.fork());

        let cur_jobs = admin
            .read_compactions(None)
            .await?
            .ok_or("missing jobs at C4a cut")?;
        let p_jobs = format!("{MS147_PATH}/compactions/");
        let min_term = cur_jobs.id() + 1;
        let g_term = rec.arm_gate("c4b_before_terminal_jobs", move |p, _b, mode| {
            if !matches!(mode, PutMode::Create) {
                return false;
            }
            if let Some(rest) = p.strip_prefix(&p_jobs)
                && let Some(id_s) = rest.strip_suffix(".compactions")
                && let Ok(id) = id_s.parse::<u64>()
            {
                return id >= min_term;
            }
            false
        });

        g_replace.release();
        g_term
            .wait_arrival(Duration::from_secs(10))
            .await
            .ok_or("C4b terminal-jobs gate did not fire")?;
        let c4b_fork = Arc::new(raw.fork());
        let c4b_j = admin
            .read_compactions(None)
            .await?
            .ok_or("missing C4b jobs")?;
        let job_id_str = c4b_j
            .recent_compactions()
            .find(|j| j.active())
            .ok_or("missing active C4b job")?
            .id()
            .to_string();

        g_term.release();
        rec.release_all_gates();
        db.close().await?;

        (c4a_fork, c4b_fork, job_id_str)
    };

    // Verify C4a/C4b classifications.
    let c4a_admin = Admin::builder(MS147_PATH, c4a_child.clone()).build();
    let c4a_m = c4a_admin
        .read_manifest(None)
        .await?
        .ok_or("missing C4a manifest")?;
    let c4a_j = c4a_admin
        .read_compactions(None)
        .await?
        .ok_or("missing C4a jobs")?;
    let mut c4a_ids = inherited::CompactedIds::new();
    let mut list = c4a_child.list(None);
    while let Some(meta) = list.try_next().await? {
        if let Some(rest) = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{MS147_PATH}/compacted/"))
            && let Some(id_str) = rest.strip_suffix(".sst")
        {
            c4a_ids.record_compacted(inherited::parse_ulid_key(id_str)?)?;
        }
    }
    let c4a_disp = inherited::classify_inherited(&c4a_m, &c4a_j, &c4a_ids)?;
    assert_eq!(c4a_disp, inherited::InheritedDisposition::SourcesPresent);

    let c4b_admin = Admin::builder(MS147_PATH, c4b_child.clone()).build();
    let c4b_m = c4b_admin
        .read_manifest(None)
        .await?
        .ok_or("missing C4b manifest")?;
    let c4b_j = c4b_admin
        .read_compactions(None)
        .await?
        .ok_or("missing C4b jobs")?;
    let mut c4b_ids = inherited::CompactedIds::new();
    let mut list = c4b_child.list(None);
    while let Some(meta) = list.try_next().await? {
        if let Some(rest) = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{MS147_PATH}/compacted/"))
            && let Some(id_str) = rest.strip_suffix(".sst")
        {
            c4b_ids.record_compacted(inherited::parse_ulid_key(id_str)?)?;
        }
    }
    let c4b_disp = inherited::classify_inherited(&c4b_m, &c4b_j, &c4b_ids)?;
    assert!(matches!(
        c4b_disp,
        inherited::InheritedDisposition::OutputAlreadySelected { .. }
    ));

    // Recover C4a cold -> correction 5 + 32 changes (6..=37).
    let c4a_r0 = {
        let (_v, left) =
            recovery_tail::verify_with_versions(c4a_child.clone(), MS147_PATH, &c4a_m, None)
                .await?;
        left
    };
    let c4a_cont = recover_and_continue_32(c4a_child, 4, c4a_r0, false, false, 5).await?;

    // R4: interrupt specialized verification on `r4_fork`, close/discard worker, then
    // RECOVER FROM THE RESULTING PREFIX `r4_fork` (NOT untouched `c4b_child`)!
    let r4_fork = Arc::new(c4b_child.fork());
    let r4_pre_r = MEMORY
        .scope(r4_fork.clone(), async {
            let mut r4_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let r4_a = open(&mut r4_e, false).await?;
            let mut cap = r4_a
                .c4b_requirement()
                .map(|_| recovery_tail::RawRestoreCapture::new());
            let mut r4_s = State::restore_overlap_ms146_with_capture(
                &r4_a.db,
                &mut r4_e,
                Some(5),
                FORMAT,
                cap.as_mut(),
            )
            .await?;
            let pre_r = r4_a.ledger_remaining();
            r4_a.commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            r4_a.activate().await?;
            r4_s.set_owner_sequence(r4_a.db.snapshot()?.seq());
            let capture = cap.ok_or("R4 missing C4b capture")?;
            let mut exhausted = Counters::with_work_budget(0);
            exhausted.begin_work();
            let err = r4_a
                .verify_c4b_and_startup_collect(&capture, &mut exhausted)
                .await
                .expect_err("R4 exhausted meter during C4b verification must fail");
            assert!(err.to_string().contains("work limit"));
            assert_eq!(r4_a.ledger_remaining(), pre_r);
            r4_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(pre_r.ok_or("missing R4 pre_r")?)
        })
        .await?;

    // Now recover R4 from `r4_fork` itself (the resulting prefix after failed verification)!
    let r4_after_res = MEMORY
        .scope(r4_fork.clone(), async {
            let mut drain_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            match open(&mut drain_e, false).await {
                Ok(a) => {
                    a.close().await?;
                }
                Err(_) => {
                    let mut d_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                    db::drain(
                        Supervisor::explicit(0, "test", QUERY).dispatch()?,
                        &mut d_e,
                        Some(5),
                    )
                    .await?;
                }
            }
            let r4_m = Admin::builder(MS147_PATH, r4_fork.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing R4 post-prefix manifest")?;
            let (_v, r4_r0) =
                recovery_tail::verify_with_versions(r4_fork.clone(), MS147_PATH, &r4_m, None)
                    .await?;
            Ok::<_, Box<dyn std::error::Error>>(r4_r0)
        })
        .await?;
    let r4_cont = recover_and_continue_32(r4_fork, 4, r4_after_res, false, false, 5).await?;

    // R1 (C4b ordinary takeover): recover untouched `c4b_child` through specialized verifier,
    // verify absorbed job transitions to terminal `Failed`, unchanged R, then correction + 32 changes.
    let c4b_r0 = {
        let (_v, left) =
            recovery_tail::verify_with_versions(c4b_child.clone(), MS147_PATH, &c4b_m, None)
                .await?;
        left
    };
    let c4b_cont = recover_and_continue_32_with_post_verify(
        c4b_child.clone(),
        4,
        c4b_r0,
        false,
        false,
        5,
        Some(&c4b_job_id_str),
    )
    .await?;
    assert_eq!(c4b_cont["used_specialized_verifier"], json!(true));
    let absorbed_status = c4b_cont["absorbed_post_status"].clone();

    Ok(json!({
        "status": "pass",
        "c4a_disposition": format!("{c4a_disp:?}"),
        "c4a_continuation": c4a_cont,
        "c4b_disposition": format!("{c4b_disp:?}"),
        "c4b_job_id": c4b_job_id_str,
        "c4b_post_status": absorbed_status,
        "c4b_continuation": c4b_cont,
        "r4_pre_r": r4_pre_r,
        "r4_recovered_from_resulting_prefix": r4_cont,
    }))
}
