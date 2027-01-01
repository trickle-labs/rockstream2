//! MS-153A.1 v8 real charged continuation histories:
//! - R2: loss after terminal jobs update before verification
//! - R3: loss after Owner WAL durability before activate/memtable flush
//! - R5: loss after activation before startup GC (drain + reopen)
//! - R6: subsequent legitimate replacement of run 0 after cold recovery
//! - L4: after known durability, before simulated feedback (cold recover once)
//! - L5: after lost feedback reply (cold recover + duplicate cut-2 reoffer -> no-op, single debit)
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

    // --- R2 (terminal jobs settled, cold open) & R5 (pre-startup-GC drain + reopen) & R6 (subsequent run-0 replacement) ---
    let raw = Arc::new(InMemory::new());
    MEMORY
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
            // Wait for run 0 to settle (terminal jobs updated, R2 cut).
            let admin = Admin::builder(MS147_PATH, raw.clone()).build();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(m) = admin.read_manifest(None).await?
                    && let Some(j) = admin.read_compactions(None).await?
                    && !m.compacted().is_empty()
                    && !j.recent_compactions().any(|c| c.active())
                {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err("R2 initial compaction did not settle".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    // R2: Cold reopen with zero volatile flags/traces; reconstruct exact cut 5 and verify pre-startup-GC cut (R5)
    let r5_fork = MEMORY
        .scope(raw.clone(), async {
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let cold_s = State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(5));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(5)));
            // R5: Write Owner durably, activate, close cleanly (no startup GC ran).
            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_a.close().await?;
            let forked = Arc::new(raw.fork());
            Ok::<_, Box<dyn std::error::Error>>(forked)
        })
        .await?;

    // R5: Recover from before-startup-GC fork and drive R6 (4 more L0s -> legitimate replacement of run 0)
    let r6_run_changed = MEMORY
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
                    && m.compacted().len() == 1
                    && m.compacted()[0].id == 0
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
            assert!(
                before_runs.iter().all(|old| !after_runs.contains(old)),
                "R6 prior run-0 SSTs must be replaced"
            );
            assert_eq!(cold_s.cut, SourceEnd(9));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(9)));
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(true)
        })
        .await?;

    // --- L4 (after known durability before simulated feedback) & L5 (after lost feedback reply) ---
    let fb_raw = Arc::new(InMemory::new());
    let l4_left = MEMORY
        .scope(fb_raw.clone(), async {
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
            let left = a.ledger_remaining();
            assert_eq!(left, Some(8_149));
            // L4: stop immediately after known durability, before any modeled feedback is sent.
            a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(left)
        })
        .await?;

    // L4/L5 cold recovery: successor cut 2 recovered exactly once, single debit R = 8,149.
    MEMORY
        .scope(fb_raw.clone(), async {
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let mut cold_s =
                State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(2));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(2)));
            assert_eq!(cold_a.ledger_remaining(), l4_left);
            // L5: reoffering already-accepted exact cut 2 is an idempotent no-op (Ok, zero rows, single debit R = 8,149).
            let dup = tx(2, vec![upd(changing(1), changing(2))]);
            let _dup_batch = cold_s.apply_bound(&mut cold_e, &dup, SOURCE, 1)?;
            assert_eq!(
                cold_s.batch_rows(),
                0,
                "duplicate cut 2 must produce zero batch rows"
            );
            assert_eq!(
                cold_s.wal_rows(),
                0,
                "duplicate cut 2 must produce zero WAL rows"
            );
            assert_eq!(cold_s.cut, SourceEnd(2));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(2)));
            assert_eq!(cold_a.ledger_remaining(), Some(8_149));
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    // --- R3: loss after Owner WAL durability before activate/memtable flush -> drain + cold reopen continues ---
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
            // Reopen cold, write Owner WAL durably WITHOUT calling activate(), then fork immediately (R3 cut).
            let mut r3_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let r3_a = open(&mut r3_e, false).await?;
            r3_a.commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            let forked = Arc::new(r3_raw.fork());
            r3_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(forked)
        })
        .await?;

    MEMORY
        .scope(r3_cut_fork.clone(), async {
            // Reopen cold from R3 owner-WAL-only fork (handles suffix directly or via drain).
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
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let cold_s = State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(2));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(2)));
            assert_eq!(cold_a.ledger_remaining(), Some(8_149));
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    // --- R13: legitimate terminal job pruning — no obsolete job metadata required for cold recovery ---
    let r13_admin = Admin::builder(MS147_PATH, raw.clone()).build();
    let r13_manifest = r13_admin
        .read_manifest(None)
        .await?
        .ok_or("missing R13 manifest")?;
    let r13_jobs = r13_admin
        .read_compactions(None)
        .await?
        .ok_or("missing R13 compactions")?;
    assert!(
        !r13_manifest.compacted().is_empty() && r13_jobs.recent_compactions().all(|j| !j.active()),
        "R13 expects compacted run 0 with zero active jobs"
    );
    let mut r13_ids = crate::native::db::inherited::CompactedIds::new();
    let mut list = raw.list(None);
    while let Some(meta) = list.try_next().await? {
        if let Some(rest) = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{MS147_PATH}/compacted/"))
            && let Some(id_str) = rest.strip_suffix(".sst")
        {
            r13_ids.record_compacted(crate::native::db::inherited::parse_ulid_key(id_str)?)?;
        }
    }
    let r13_disp =
        crate::native::db::inherited::classify_inherited(&r13_manifest, &r13_jobs, &r13_ids)?;
    assert_eq!(
        r13_disp,
        crate::native::db::inherited::InheritedDisposition::Idle
    );

    Ok(json!({
        "status": "pass",
        "r2_cold_cut": 5,
        "r3_owner_wal_recovery": "pass",
        "r5_before_startup_gc_recovery": "pass",
        "r6_run_zero_replaced": r6_run_changed,
        "r13_terminal_idle_cold_recovery": "pass",
        "l4_cut2_recovered_once": true,
        "l5_duplicate_cut2_noop_single_debit": true,
    }))
}
