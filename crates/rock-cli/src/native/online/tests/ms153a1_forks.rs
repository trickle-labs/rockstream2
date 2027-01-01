//! MS-153A.1 v8 real charged submission-cut forks (L1, L2, L3) and real
//! C4a/C4b crash-cut forks with full cold `Authority::open` recovery.
use super::*;
use super::super::meter::Store;
use crate::native::db::inherited;
use crate::native::recovery_dispatch::MEMORY;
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

/// Real charged L1, L2, and L3 submission-cut forks (MS-153A.1 v8 §5).
/// Replaces arithmetic-only assertions with actual `Authority::open` cold recovery.
pub(super) async fn run_l1_l2_l3_forks() -> Outcome<Value> {
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);

    // --- L1: pause after debit, before WAL dispatch -> cold cut 1, R = 8153 ---
    let l1_raw = Arc::new(InMemory::new());
    let l1_child = MEMORY
        .scope(l1_raw.clone(), async {
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
            assert_eq!(a.ledger_remaining(), Some(8_153));
            let mut turns = subscription::Turns::default();
            turns.settle(&a, &mut s).await?;
            assert!(turns.before_input(&a, &mut s).await?);
            assert!(a.admit_ms147_ordinary_data()?);
            bounded("source admission", subscription::barrier(&a)).await?;
            let input2 = tx(2, vec![upd(changing(1), changing(2))]);
            let _batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
            assert_eq!(s.wal_rows(), 4);
            // Fork BEFORE calling db.write — simulates pause right after debit, before handoff.
            let forked = Arc::new(l1_raw.fork());
            // Drop writer without dispatching WAL.
            a.close().await?;
            drop((a, s, e, turns));
            Ok::<_, Box<dyn std::error::Error>>(forked)
        })
        .await?;

    let l1_recovered_left = MEMORY
        .scope(l1_child.clone(), async {
            let admin = Admin::builder(MS147_PATH, l1_child.clone()).build();
            let head = admin
                .read_manifest(None)
                .await?
                .ok_or("missing L1 manifest")?;
            let (_v, left) =
                recovery_tail::verify_with_versions(l1_child.clone(), MS147_PATH, &head, None)
                    .await?;
            assert_eq!(left, 8_153);
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let cold_s = State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(1));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(1)));
            assert_eq!(cold_a.ledger_remaining(), Some(8_153));
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(left)
        })
        .await?;

    // --- L2: WAL dispatched, held at recorder gate before forwarding -> fork child, cold cut 1, R = 8153 ---
    let l2_raw = Arc::new(InMemory::new());
    let l2_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l2-suppress"));
    let l2_store = Arc::new(Store::with_recorder(l2_raw.clone(), 0, l2_rec.clone()));
    let l2_child = {
        let cut2_batch = MEMORY
            .scope(l2_raw.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                a.close().await?;
                drop((a, s, e));
                Ok::<_, Box<dyn std::error::Error>>(batch2)
            })
            .await?;
        let mut settings = db::writer_settings(true, MS147_PATH);
        settings.compactor_options = None;
        let db = slatedb::Db::builder(MS147_PATH, l2_store.clone())
            .with_settings(settings)
            .build()
            .await?;
        let wal_prefix = format!("{MS147_PATH}/wal/");
        let g_wal = l2_rec.arm_gate("l2_wal_suppress", move |p, _b, mode| {
            matches!(mode, PutMode::Create) && p.starts_with(&wal_prefix)
        });
        let write_task = tokio::spawn({
            let db_c = db.clone();
            async move {
                let h = db_c.write(cut2_batch).await?;
                db_c.flush().await?;
                h.await_durable().await
            }
        });
        g_wal
            .wait_arrival(Duration::from_secs(10))
            .await
            .ok_or("L2 WAL gate did not fire")?;
        // Fork while cut-2 WAL is held BEFORE forwarding (definitively suppressed on child).
        let suppressed_fork = Arc::new(l2_raw.fork());
        g_wal.release();
        l2_rec.release_all_gates();
        let _ = tokio::time::timeout(Duration::from_secs(10), write_task).await;
        db.close().await?;
        suppressed_fork
    };

    let l2_recovered_left = MEMORY
        .scope(l2_child.clone(), async {
            let admin = Admin::builder(MS147_PATH, l2_child.clone()).build();
            let head = admin
                .read_manifest(None)
                .await?
                .ok_or("missing L2 manifest")?;
            let (_v, left) =
                recovery_tail::verify_with_versions(l2_child.clone(), MS147_PATH, &head, None)
                    .await?;
            assert_eq!(left, 8_153);
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let cold_s = State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(1));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(1)));
            assert_eq!(cold_a.ledger_remaining(), Some(8_153));
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(left)
        })
        .await?;

    // --- L3: WAL effect lands, caller reply lost -> cold cut 2, R = 8149 + cut 3 correction ---
    let l3_raw = Arc::new(InMemory::new());
    MEMORY
        .scope(l3_raw.clone(), async {
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
            assert_eq!(a.ledger_remaining(), Some(8_153));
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
            // Discard caller state without updating any external feedback (models lost reply after durable effect).
            assert_eq!(a.ledger_remaining(), Some(8_149));
            a.close().await?;
            drop((a, s, e, turns));
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    let l3_recovered_left = MEMORY
        .scope(l3_raw.clone(), async {
            let admin = Admin::builder(MS147_PATH, l3_raw.clone()).build();
            let head = admin
                .read_manifest(None)
                .await?
                .ok_or("missing L3 manifest")?;
            let (_v, left) =
                recovery_tail::verify_with_versions(l3_raw.clone(), MS147_PATH, &head, None)
                    .await?;
            assert_eq!(left, 8_149);
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let mut cold_s =
                State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(2));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(2)));
            assert_eq!(cold_a.ledger_remaining(), Some(8_149));
            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_s.set_owner_sequence(cold_a.db.snapshot()?.seq());
            cold_a.startup_collect().await?;

            // Apply cut-3 correction whose old image depends on cut 2.
            let mut cold_turns = subscription::Turns::default();
            cold_turns.settle(&cold_a, &mut cold_s).await?;
            assert!(cold_turns.before_input(&cold_a, &mut cold_s).await?);
            assert!(cold_a.admit_ms147_ordinary_data()?);
            bounded("source admission", subscription::barrier(&cold_a)).await?;
            let input3 = tx(3, vec![upd(changing(2), changing(3))]);
            let batch3 = cold_s.apply_bound(&mut cold_e, &input3, SOURCE, 1)?;
            let wal3 = cold_s.wal_rows();
            cold_a
                .commit_with_wal_rows(batch3, BatchKind::Data, cold_s.batch_rows(), wal3)
                .await?;
            assert_eq!(cold_s.cut, SourceEnd(3));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(3)));
            assert_eq!(cold_a.ledger_remaining(), Some(8_149 - wal3));
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(left)
        })
        .await?;

    Ok(json!({
        "status": "pass",
        "l1_cold_cut": 1,
        "l1_r0": l1_recovered_left,
        "l2_cold_cut": 1,
        "l2_r0": l2_recovered_left,
        "l3_cold_cut": 2,
        "l3_r0": l3_recovered_left,
        "l3_cut3_correction": "pass",
    }))
}

/// Real charged C4a (`SourcesPresent`) and C4b (`OutputAlreadySelected`) crash-cut forks
/// using a real 4-L0 compaction on `ms147-v1/sales`, recovering C4b through the full
/// `Authority::open` -> `restore_overlap_ms146_with_capture` -> `Owner` -> `activate`
/// -> `verify_c4b_and_startup_collect` pipeline (R1 + activated-owner postcondition).
pub(super) async fn run_c4a_c4b_real_forks() -> Outcome<Value> {
    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c4-real-forks"));
    let admin = Admin::builder(MS147_PATH, raw.clone()).build();

    let (c4a_child, c4b_child) = {
        // Phase 1: create charged ms147-v1/sales store at cut 3 with 3 flushed L0s (no compaction yet).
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

        // Phase 2: reopen with Store::with_recorder + OnlineSupplier so compactor PUTs pass through Recorder gates!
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

        // Restore State AFTER Owner write so cut-4's sealed head revision matches!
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

        // Write cut-4 batch and flush 4th L0 to trigger real 4-L0 compaction.
        let h4 = db.write(cut4_batch).await?;
        db.flush().await?;
        h4.await_durable().await?;
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await?;

        // Wait for compactor to hold replacement manifest PUT -> C4a cut!
        let (c4a_attempt, c4a_path, _) = match g_replace
            .wait_arrival(Duration::from_secs(10))
            .await
        {
            Some(a) => a,
            None => {
                let m_ev: Vec<_> = rec
                    .snapshot_events()
                    .into_iter()
                    .filter_map(|ev| match ev.event {
                        super::ms153a0::recorder::EventKind::PutEffect { path, ok, .. }
                            if path.contains("/manifest/") || path.contains("/compactions/") =>
                        {
                            Some(format!("{path} ok={ok}"))
                        }
                        _ => None,
                    })
                    .collect();
                return Err(format!(
                    "C4a gate did not fire (before_4th={}, l0={}, runs={}, min={}): {m_ev:?}",
                    before_4th.id(),
                    before_4th.l0().len(),
                    before_4th.compacted().len(),
                    min_replace + 1
                )
                .into());
            }
        };
        let _ = (c4a_attempt, c4a_path);
        let c4a_fork = Arc::new(raw.fork());

        // Arm gate on next compactions Create (terminal jobs update after replacement) -> C4b cut!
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

        // Release C4a replacement gate -> replacement commits, then compactor holds terminal jobs update!
        g_replace.release();
        g_term
            .wait_arrival(Duration::from_secs(10))
            .await
            .ok_or("C4b terminal-jobs gate did not fire")?;
        let c4b_fork = Arc::new(raw.fork());

        // Release everything and close parent cleanly.
        g_term.release();
        rec.release_all_gates();
        db.close().await?;

        (c4a_fork, c4b_fork)
    };

    // Inspect C4a fork classification.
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
    assert_eq!(
        c4a_disp,
        inherited::InheritedDisposition::SourcesPresent,
        "C4a fork must classify SourcesPresent"
    );

    // Inspect C4b fork classification.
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
    assert!(
        matches!(
            c4b_disp,
            inherited::InheritedDisposition::OutputAlreadySelected { .. }
        ),
        "C4b fork must classify OutputAlreadySelected, got {c4b_disp:?}"
    );

    // Recover C4a cold from object storage only.
    MEMORY
        .scope(c4a_child.clone(), async {
            let mut cold_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let cold_a = open(&mut cold_e, false).await?;
            let mut cold_s =
                State::restore_overlap_ms146(&cold_a.db, &mut cold_e, 5, FORMAT).await?;
            assert_eq!(cold_s.cut, SourceEnd(4));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(4)));
            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_s.set_owner_sequence(cold_a.db.snapshot()?.seq());
            cold_a.startup_collect().await?;
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    // R4: fork C4b BEFORE recovery, simulate mid-verification failure (exhausted meter),
    // verify no readiness and unchanged ledger, then recover cleanly from untouched `c4b_child`.
    let r4_fork = Arc::new(c4b_child.fork());
    MEMORY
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
            assert!(
                err.to_string().contains("work limit"),
                "R4 unexpected error: {err}"
            );
            assert_eq!(
                r4_a.ledger_remaining(),
                pre_r,
                "R4 failed verification must not alter ledger R"
            );
            r4_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;

    // Recover C4b cold from object storage only (exercises real RawRestoreCapture + verify_c4b_and_startup_collect when OutputAlreadySelected!).
    let c4b_used_specialized = MEMORY
        .scope(c4b_child.clone(), async {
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
            assert_eq!(cold_s.cut, SourceEnd(4));
            assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(4)));
            let pre_r = cold_a.ledger_remaining();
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
                pre_r,
                "C4b reconciliation must leave ledger R unchanged"
            );
            cold_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(specialized)
        })
        .await?;

    assert!(
        c4b_used_specialized,
        "C4b cold recovery MUST execute verify_c4b_and_startup_collect"
    );

    Ok(json!({
        "status": "pass",
        "c4a_disposition": format!("{c4a_disp:?}"),
        "c4b_disposition": format!("{c4b_disp:?}"),
        "c4b_used_specialized_verifier": c4b_used_specialized,
        "r4_mid_verification_failure": "pass",
    }))
}
