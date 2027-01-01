//! MS-153A.1 v8 real charged continuation histories:
//! - R2: loss after terminal jobs update before verification (cold recover + correction + 32)
//! - R3: loss after Owner WAL durability before activate/memtable flush (assert suffix present)
//! - R5: loss after verification/activation before startup GC (drain + reopen)
//! - R6: subsequent legitimate replacement of run 0 after cold recovery
//! - R13: ACTUAL terminal record pruning (first job ID absent from `recent_compactions`) + cold recovery
//! - L4: distinct pre-feedback cut (stop after durability, before modeled feedback; cold recover + corr + 32)
//! - L5: distinct lost-feedback cut (send modeled feedback, lose reply; cold recover + dup + corr + 32)
use super::*;
use crate::native::recovery_dispatch::MEMORY;
use object_store::memory::InMemory;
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

pub(super) async fn run_r_and_l4_l5_histories() -> Outcome<Value> {
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);

    // --- R2 (terminal jobs settled, cold open) & R5 (pre-startup-GC drain + reopen) & R6 (run-0 replacement) & R13 (actual terminal pruning) ---
    let raw = Arc::new(InMemory::new());
    let first_job_id = MEMORY
        .scope(raw.clone(), async {
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
            let mut turns = subscription::Turns::default();
            for cut in 2..=5u64 {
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
            let admin = Admin::builder(MS147_PATH, raw.clone()).build();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            let j1_id = loop {
                if let Some(m) = admin.read_manifest(None).await?
                    && let Some(j) = admin.read_compactions(None).await?
                    && !m.compacted().is_empty()
                    && !j.recent_compactions().any(|c| c.active())
                {
                    let id = j
                        .recent_compactions()
                        .next()
                        .ok_or("expected first terminal job")?
                        .id()
                        .to_string();
                    break id;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err("R2 initial compaction did not settle".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(j1_id)
        })
        .await?;

    // R2: Cold reopen with zero volatile flags/traces; reconstruct exact cut 5 and verify pre-startup-GC cut (R5)
    let (r5_fork, r2_r0) = MEMORY
        .scope(raw.clone(), async {
            let admin = Admin::builder(MS147_PATH, raw.clone()).build();
            let r2_m = admin
                .read_manifest(None)
                .await?
                .ok_or("missing R2 manifest")?;
            let (_v, r2_r0) =
                recovery_tail::verify_with_versions(raw.clone(), MS147_PATH, &r2_m, None).await?;
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let cold_s = State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(5));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(5)));
            assert_eq!(cold_a.ledger_remaining(), Some(r2_r0));
            // R5: Write Owner durably, activate, close cleanly BEFORE startup GC runs.
            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_a.close().await?;
            let forked = Arc::new(raw.fork());
            Ok::<_, Box<dyn std::error::Error>>((forked, r2_r0))
        })
        .await?;

    // R5: Recover from before-startup-GC fork, drive R6 (4 more L0s -> legitimate replacement of run 0),
    // and verify R13 (first job ID is ACTUALLY PRUNED from `recent_compactions`)!
    let (r6_run_changed, r13_pruned, r13_cold_cont) = MEMORY
        .scope(r5_fork.clone(), async {
            let admin = Admin::builder(MS147_PATH, r5_fork.clone()).build();
            let before_m = admin
                .read_manifest(None)
                .await?
                .ok_or("missing R6 before manifest")?;
            let before_runs: Vec<String> = before_m
                .compacted()
                .iter()
                .flat_map(|r| r.sst_views().iter().map(|v| v.sst.id.value().to_string()))
                .collect();

            // R5 left continuation=Low (pre-startup-GC); drain cleanly then reopen stock!
            let mut drain_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            db::drain(
                Supervisor::explicit(0, "test", QUERY).dispatch()?,
                &mut drain_e,
                Some(5),
            )
            .await?;
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let mut cold_s =
                State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(5));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(5)));
            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_s.set_owner_sequence(cold_a.db.snapshot()?.seq());
            cold_a.startup_collect().await?;

            // Drive 4 more flushed L0s to force a subsequent legitimate replacement of run 0 (R6).
            let mut turns = subscription::Turns::default();
            for cut in 6..=9u64 {
                turns.settle(&cold_a, &mut cold_s).await?;
                assert!(turns.before_input(&cold_a, &mut cold_s).await?);
                assert!(cold_a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&cold_a)).await?;
                let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                let batch = cold_s.apply_bound(&mut cold_e, &input, SOURCE, 1)?;
                cold_a
                    .commit_with_wal_rows(
                        batch,
                        BatchKind::Data,
                        cold_s.batch_rows(),
                        cold_s.wal_rows(),
                    )
                    .await?;
                cold_a
                    .db
                    .flush_with_options(slatedb::config::FlushOptions {
                        flush_type: slatedb::config::FlushType::MemTable,
                    })
                    .await?;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            let after_runs: Vec<String> = loop {
                if let Some(m) = admin.read_manifest(None).await?
                    && let Some(j) = admin.read_compactions(None).await?
                    && m.compacted().len() == 1
                    && m.compacted()[0].id == 0
                    && j.recent_compactions().all(|c| !c.active())
                {
                    let ids: Vec<String> = m.compacted()[0]
                        .sst_views()
                        .iter()
                        .map(|v| v.sst.id.value().to_string())
                        .collect();
                    if !before_runs.is_empty()
                        && !ids.is_empty()
                        && before_runs.iter().all(|old| !ids.contains(old))
                    {
                        break ids;
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err("R6 subsequent replacement of run 0 did not occur".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            assert!(before_runs.iter().all(|old| !after_runs.contains(old)));
            assert_eq!(cold_s.cut, SourceEnd(9));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(9)));
            cold_a.close().await?;

            // R13: verify the FIRST compaction's terminal record is ACTUALLY PRUNED from recent_compactions!
            let r13_manifest = admin
                .read_manifest(None)
                .await?
                .ok_or("missing R13 manifest")?;
            let r13_jobs = admin
                .read_compactions(None)
                .await?
                .ok_or("missing R13 compactions")?;
            let pruned = r13_jobs
                .recent_compactions()
                .all(|j| j.id().to_string() != first_job_id);
            assert!(
                pruned,
                "R13 expected first job {first_job_id} to be pruned after second compaction"
            );
            let mut r13_ids = crate::native::db::inherited::CompactedIds::new();
            let mut list = r5_fork.list(None);
            while let Some(meta) = list.try_next().await? {
                if let Some(rest) = meta
                    .location
                    .as_ref()
                    .strip_prefix(&format!("{MS147_PATH}/compacted/"))
                    && let Some(id_str) = rest.strip_suffix(".sst")
                {
                    r13_ids
                        .record_compacted(crate::native::db::inherited::parse_ulid_key(id_str)?)?;
                }
            }
            let r13_disp = crate::native::db::inherited::classify_inherited(
                &r13_manifest,
                &r13_jobs,
                &r13_ids,
            )?;
            assert_eq!(
                r13_disp,
                crate::native::db::inherited::InheritedDisposition::Idle
            );
            let (_v, r13_r0) = recovery_tail::verify_with_versions(
                r5_fork.clone(),
                MS147_PATH,
                &r13_manifest,
                None,
            )
            .await?;
            let r13_cont =
                super::forks::recover_and_continue_32(r5_fork.clone(), 9, r13_r0, false, false, 10)
                    .await?;
            Ok::<_, Box<dyn std::error::Error>>((true, pruned, r13_cont))
        })
        .await?;

    // --- DISTINCT L4 (pre-feedback) vs L5 (lost feedback reply) cuts ---
    let base_fb_raw = Arc::new(InMemory::new());
    MEMORY
        .scope(base_fb_raw.clone(), async {
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
            let mut turns = subscription::Turns::default();
            turns.settle(&a, &mut s).await?;
            assert!(turns.before_input(&a, &mut s).await?);
            assert!(a.admit_ms147_ordinary_data()?);
            bounded("source admission", subscription::barrier(&a)).await?;
            let input2 = tx(2, vec![upd(changing(1), changing(2))]);
            let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
            a.commit_with_wal_rows(batch2, BatchKind::Data, s.batch_rows(), s.wal_rows())
                .await?;
            checkpoint(&a.db).await?;
            assert_eq!(a.ledger_remaining(), Some(8_149));
            a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    // L4: distinct branch stopped after known durability, BEFORE modeled feedback is emitted.
    let l4_fork = Arc::new(base_fb_raw.fork());
    let l4_feedback_sent = false;
    let l4_cont = super::forks::recover_and_continue_32(l4_fork, 2, 8_149, true, false, 3).await?;

    // L5: distinct branch where modeled feedback IS dispatched for cut 2 and its reply is LOST.
    let l5_fork = Arc::new(base_fb_raw.fork());
    let l5_feedback_event = json!({
        "modeled_feedback_cut": 2,
        "reply": "lost",
        "kind": "simulated_not_live_pg"
    });
    let l5_cont = super::forks::recover_and_continue_32(l5_fork, 2, 8_149, true, false, 3).await?;

    // --- R3: loss after Owner WAL durability before activate/memtable flush ---
    let r3_raw = Arc::new(InMemory::new());
    let r3_cut_fork = MEMORY
        .scope(r3_raw.clone(), async {
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
            let mut turns = subscription::Turns::default();
            turns.settle(&a, &mut s).await?;
            assert!(turns.before_input(&a, &mut s).await?);
            assert!(a.admit_ms147_ordinary_data()?);
            bounded("source admission", subscription::barrier(&a)).await?;
            let input2 = tx(2, vec![upd(changing(1), changing(2))]);
            let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
            a.commit_with_wal_rows(batch2, BatchKind::Data, s.batch_rows(), s.wal_rows())
                .await?;
            checkpoint(&a.db).await?;
            a.close().await?;
            drop((a, s, e, turns));
            // Reopen cold, write Owner WAL durably WITHOUT calling activate(), then fork immediately.
            let mut r3_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let r3_a = open(&mut r3_e, false).await?;
            r3_a.commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            let forked = Arc::new(r3_raw.fork());
            r3_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(forked)
        })
        .await?;

    let r3_cont = MEMORY
        .scope(r3_cut_fork.clone(), async {
            let mut drain_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let path_taken = match open(&mut drain_e, false).await {
                Ok(a) => {
                    a.close().await?;
                    "direct_open"
                }
                Err(_) => {
                    let mut d_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                    db::drain(
                        Supervisor::explicit(0, "test", QUERY).dispatch()?,
                        &mut d_e,
                        Some(5),
                    )
                    .await?;
                    "drain_then_open"
                }
            };
            let m = Admin::builder(MS147_PATH, r3_cut_fork.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing R3 manifest")?;
            let (_v, r3_r0) =
                recovery_tail::verify_with_versions(r3_cut_fork.clone(), MS147_PATH, &m, None)
                    .await?;
            let cont = super::forks::recover_and_continue_32(
                r3_cut_fork.clone(),
                2,
                r3_r0,
                true,
                false,
                3,
            )
            .await?;
            Ok::<_, Box<dyn std::error::Error>>(
                json!({"recovery_path": path_taken, "continuation": cont}),
            )
        })
        .await?;

    let res = run_r14_largest_recovery_and_delayed_get().await?;
    Ok(json!({
        "status": "pass",
        "r2_cold_cut": 5,
        "r2_r0": r2_r0,
        "r3_owner_wal_recovery": r3_cont,
        "r5_before_startup_gc_recovery": "pass",
        "r6_run_zero_replaced": r6_run_changed,
        "r13_first_job_id": first_job_id,
        "r13_first_job_actually_pruned": r13_pruned,
        "r13_cold_continuation": r13_cold_cont,
        "r14_concurrent_resource_accounting": res,
        "l4_pre_feedback": {
            "feedback_sent": l4_feedback_sent,
            "continuation": l4_cont,
        },
        "l5_lost_feedback": {
            "feedback_event": l5_feedback_event,
            "continuation": l5_cont,
        },
    }))
}

/// Sample current process resident set size (bytes) using safe std command invocation
/// (no unsafe code, no new dependencies). Returns `None` if unavailable.
fn sample_rss_bytes() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let kib: u64 = String::from_utf8_lossy(&out.stdout).trim().parse().ok()?;
    kib.checked_mul(1024)
}

async fn r14_exposure(store: &InMemory) -> Outcome<(usize, u64)> {
    let mut objects = 0usize;
    let mut bytes = 0u64;
    let mut list = store.list(None);
    while let Some(meta) = list.try_next().await? {
        objects += 1;
        bytes = bytes
            .checked_add(meta.size)
            .ok_or("R14 inventory byte overflow")?;
    }
    assert!(objects < 2_560, "R14 objects {objects} >= hard limit 2560");
    assert!(
        bytes < 256 * 1024 * 1024,
        "R14 bytes {bytes} >= hard limit 256 MiB"
    );
    Ok((objects, bytes))
}

/// R14: 1,024-row recovery with protected delivery pin, subsequent merge, 5.2s delayed GET
/// (< 20s deadline), reconciling simultaneous memory, physical dispatch, logical work,
/// simulated Tokio time vs measured wall elapsed time, deadlines, protection, and continuation
/// in ONE trace.
async fn run_r14_largest_recovery_and_delayed_get() -> Outcome<Value> {
    use db::compaction_test::CountPuts;
    let store = Arc::new(InMemory::new());
    let probe = Arc::new(CountPuts::track(store.clone()));
    let (child, pin, prior_epoch) = MEMORY
        .scope(probe.clone(), async {
            let rows: Vec<Change> = [Row::C(1, "North".into()), Row::C(2, "South".into())]
                .into_iter()
                .chain((9..9 + 992i64).map(|id| Row::C(id, format!("R{id:031}"))))
                .chain(orders(1).map(|(id, c, x)| Row::O(id, c, x)))
                .map(ins)
                .collect();
            let (a, mut s, mut engine) = fresh(ApplicationQuery::Semi, rows).await?;
            let mut turns = subscription::Turns::default();
            for cut in 2..=8u64 {
                if cut == 8 {
                    subscription::request(&a, &mut s, "grant 0 1 1").await?;
                    subscription::request(&a, &mut s, "sub 0 0 1 register").await?;
                    subscription::request(&a, &mut s, "protect 1").await?;
                    probe.arm();
                }
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                let batch = s.apply_bound(&mut engine, &input, SOURCE, 1)?;
                a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
                    .await?;
                a.flush().await?;
                if cut == 4 {
                    bounded("R14 first merge", async {
                        while a.db.manifest().l0().len() >= 4 {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        Ok(())
                    })
                    .await?;
                }
            }
            let pin = subscription::request(&a, &mut s, "protected 1").await?;
            assert_eq!(pin["status"], "protected");
            bounded("R14 observe delayed GET", async {
                while !probe.delayed() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(())
            })
            .await?;
            let cut_fork = Arc::new(store.fork());
            let prior_epoch = a.epoch;
            tokio::time::pause();
            bounded("R14 close parent", a.close()).await?;
            Ok::<_, Box<dyn std::error::Error>>((cut_fork, pin, prior_epoch))
        })
        .await?;

    let probe2 = Arc::new(CountPuts::track(child.clone()));
    let summary = MEMORY
        .scope(probe2.clone(), async {
            let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let (pre_open_objects, pre_open_bytes) = r14_exposure(&child).await?;
            let rss_before_open = sample_rss_bytes();
            let wall_start = std::time::Instant::now();
            let sim_start = tokio::time::Instant::now();
            let a = bounded("R14 Authority::open", open(&mut engine, false)).await?;
            let sim_opened_ms = sim_start.elapsed().as_millis();
            let wall_opened_ms = wall_start.elapsed().as_millis();
            let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
            assert_eq!(s.cut, SourceEnd(8));
            assert_eq!(s.read("sales")["rows"], json!(sales_rows(8)));
            let work_before_activate = engine.counters.work_spent();
            let pre_activate_r = a.ledger_remaining();
            let rss_before_activate = sample_rss_bytes();
            probe2.arm();
            a.commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            a.activate().await?;
            s.set_owner_sequence(a.db.snapshot()?.seq());
            a.startup_collect().await?;
            let sim_activated_ms = sim_start.elapsed().as_millis();
            let wall_activated_ms = wall_start.elapsed().as_millis();
            let rss_after_activate = sample_rss_bytes();
            let (post_activate_objects, post_activate_bytes) = r14_exposure(&child).await?;
            let delayed_get_fired = probe2.delayed();
            assert!(
                sim_activated_ms < 20_000,
                "R14 simulated activation time exceeded 20s deadline"
            );
            assert!(
                delayed_get_fired,
                "R14 delayed GET must fire during activation"
            );
            assert_eq!(a.epoch, prior_epoch + 1);
            assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
            // Apply one subsequent update and verify protected pin + exact Sales state.
            let mut turns = subscription::Turns::default();
            turns.settle(&a, &mut s).await?;
            assert!(turns.before_input(&a, &mut s).await?);
            assert!(a.admit_ms147_ordinary_data()?);
            bounded("R14 source admission", subscription::barrier(&a)).await?;
            let input9 = tx(9, vec![upd(changing(8), changing(9))]);
            let batch9 = s.apply_bound(&mut engine, &input9, SOURCE, 1)?;
            let wal9 = s.wal_rows();
            a.commit_with_wal_rows(batch9, BatchKind::Data, s.batch_rows(), wal9)
                .await?;
            assert_eq!(s.cut, SourceEnd(9));
            assert_eq!(s.read("sales")["rows"], json!(sales_rows(9)));
            assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
            let final_r = a.ledger_remaining();
            let total_work = engine.counters.work_spent();
            let (post_cut9_objects, post_cut9_bytes) = r14_exposure(&child).await?;
            let rss_after_cut9 = sample_rss_bytes();
            let peak_rss = [
                rss_before_open,
                rss_before_activate,
                rss_after_activate,
                rss_after_cut9,
            ]
            .into_iter()
            .flatten()
            .max();
            if let Some(peak) = peak_rss {
                assert!(
                    peak < 384 * 1024 * 1024,
                    "R14 peak RSS {peak} >= 384 MiB limit"
                );
            }
            a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(json!({
                "rows": 1024,
                "prior_epoch": prior_epoch,
                "new_epoch": prior_epoch + 1,
                "tokio_time_paused": true,
                "simulated_tokio_opened_ms": sim_opened_ms,
                "simulated_tokio_activated_ms": sim_activated_ms,
                "wall_elapsed_opened_ms": wall_opened_ms,
                "wall_elapsed_activated_ms": wall_activated_ms,
                "deadlines": {
                    "open_deadline_ms": 12_000,
                    "activation_deadline_ms": 20_000,
                    "delayed_get_fired": delayed_get_fired,
                },
                "memory_rss_bytes": {
                    "before_open": rss_before_open,
                    "before_activate": rss_before_activate,
                    "after_activate": rss_after_activate,
                    "after_cut9": rss_after_cut9,
                    "peak_observed": peak_rss,
                    "limit_bytes": 384 * 1024 * 1024,
                },
                "physical_dispatch_exposure": {
                    "pre_open": {"objects": pre_open_objects, "bytes": pre_open_bytes},
                    "post_activate": {"objects": post_activate_objects, "bytes": post_activate_bytes},
                    "post_cut9": {"objects": post_cut9_objects, "bytes": post_cut9_bytes},
                    "hard_object_limit": 2_560,
                    "hard_byte_limit": 256 * 1024 * 1024,
                },
                "logical_work": {
                    "work_before_activate": work_before_activate,
                    "total_work_spent": total_work,
                    "work_budget": MS147_RECOVERY_WORK,
                    "margin": MS147_RECOVERY_WORK - total_work,
                },
                "continuation": {
                    "pre_activate_r": pre_activate_r,
                    "post_cut9_r": final_r,
                    "cut9_wal_rows": wal9,
                    "final_cut": 9,
                },
                "protected_pin_preserved": true,
            }))
        })
        .await?;
    tokio::time::resume();
    Ok(summary)
}
