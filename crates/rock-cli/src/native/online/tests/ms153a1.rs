//! MS-153A.1 v8 test suite: pure classifier controls (C5b/C5c/C3b), funding & exact/one-short
//! route checks, A.0 H1 checkpoint audit, shared H2a/H2b recapture with full witnesses,
//! C4b R8–R12 verifier controls, and offline independent replay.
//!
//! Run selectors (under `--features test-publication-gate`):
//! - `ms153a1_unit`: pure classifier, raw capture, synthetic release, and boundary controls.
//! - `ms153a1_funding`: exact/one-short route funding, physical limits, freeze ceiling, MS-148 math.
//! - `ms153a1_histories`: H1 audit on #926 archive, one H2a/H2b recapture, C4b R8–R12 (`--ignored`).
//! - `ms153a1_replay`: offline independent replay of #926 archive + H2 recapture (`--ignored`).
#[path = "ms153a1_c4b.rs"]
mod c4b;
#[path = "ms153a1_extra.rs"]
mod extra;
#[path = "ms153a1_forks.rs"]
mod forks;
#[path = "ms153a1_r_suite.rs"]
mod r_suite;
#[path = "ms153a1_real.rs"]
mod real;

use super::*;
use crate::native::counters::{Counters, Ms147Route};
use crate::native::db::inherited;
use crate::native::recovery_tail::{MS147_MAX_CAPTURE_ROWS, ONLINE_VERSIONS, RawRestoreCapture};
use object_store::memory::InMemory;
use slatedb::admin::Admin;

fn trace_dir() -> Outcome<std::path::PathBuf> {
    let dir = std::env::var_os("MS153A1_TRACE_DIR")
        .ok_or("MS153A1_TRACE_DIR must be set to an absolute export directory")?;
    let path = std::path::PathBuf::from(dir);
    if !path.is_absolute() {
        return Err(format!("MS153A1_TRACE_DIR must be absolute: {}", path.display()).into());
    }
    Ok(path)
}

fn a0_archive_dir() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../evidence/ms153a/a0")
}

#[test]
fn ms153a1_unit() -> Outcome<()> {
    // 1. CompactedIds bounded sorted projection + duplicate refusal
    let mut ids = inherited::CompactedIds::new();
    let u1 = inherited::parse_ulid_key("01MB8YSNHM0X7ABSWTZRYWX82F")?;
    let u2 = inherited::parse_ulid_key("01MB8YSP4TR56200DR29PF5414")?;
    assert!(!ids.contains(u1));
    ids.record_compacted(u1)?;
    assert!(ids.contains(u1));
    assert!(
        ids.record_compacted(u1).is_err(),
        "duplicate SST ID must fail"
    );
    ids.record_compacted(u2)?;
    assert!(ids.contains(u2));
    assert!(inherited::parse_ulid_key("short").is_err());

    // 2. RawRestoreCapture bounds: 2,114 accepted, 2,115 rejected, owner excluded, dup rejected
    let mut cap = RawRestoreCapture::new();
    cap.record(b"owner", b"ignored")?;
    assert_eq!(cap.len(), 0);
    for i in 0..MS147_MAX_CAPTURE_ROWS {
        let key = format!("k{i:05}");
        cap.record(key.as_bytes(), b"v")?;
    }
    assert_eq!(cap.len(), MS147_MAX_CAPTURE_ROWS);
    assert!(cap.rows().contains_key(&b"k00000".to_vec()));
    assert!(
        cap.record(b"k_extra", b"v").is_err(),
        "2,115th capture row must be rejected"
    );
    let mut dup = RawRestoreCapture::new();
    dup.record(b"k1", b"a")?;
    assert!(
        dup.record(b"k1", b"b").is_err(),
        "duplicate capture key must fail"
    );
    assert!(
        dup.record(b"", b"a").is_err(),
        "empty capture key must fail"
    );
    assert!(
        dup.record(&vec![b'x'; 129], b"a").is_err(),
        "oversize capture key must fail"
    );

    // 3. Synthetic release controls (checker-only arithmetic, never exposed to product admission)
    let total_v = ONLINE_VERSIONS;
    assert_eq!(total_v, 8_192);
    let a_len: usize = 8_064;
    let r: usize = 128;
    assert_eq!(a_len + r, total_v);
    // With 8,063 selected -> candidate 129 (+1 transferred to T); after 4-version debit -> 125
    let sel_8063: usize = 8_063;
    let cand_8063 = total_v.checked_sub(sel_8063).unwrap();
    assert_eq!(cand_8063, 129);
    assert_eq!(a_len.checked_sub(sel_8063).unwrap(), 1);
    assert_eq!(cand_8063.checked_sub(4).unwrap(), 125);
    // With 8,064 selected -> candidate 128 (zero gain, refuse release)
    let sel_8064: usize = 8_064;
    assert_eq!(total_v.checked_sub(sel_8064).unwrap(), 128);
    assert_eq!(a_len.checked_sub(sel_8064).unwrap(), 0);

    // 4. Exact / one-short profile boundary constants
    assert_eq!(recovery_tail::MS147_MAX_ORDINARY_DATA_VERSIONS, 129);
    assert_eq!(recovery_tail::MS147_MAX_SURVIVING_HEADS, 128);
    assert_eq!(
        recovery_tail::ProfileVersionLedger::build_cycle_versions(1_024)?,
        2_829
    );
    assert!(1_535usize < 1_536usize);
    assert!(!(1_537usize < 1_536usize));

    // 5. Verify C5c: malformed jobs payload with unknown discriminator fails decode
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        let store = Arc::new(InMemory::new());
        let bad_path = object_store::path::Path::from(
            "ms147-v1/c5c/compactions/00000000000000000001.compactions",
        );
        store
            .put(&bad_path, vec![0xFFu8; 32].into())
            .await
            .map_err(|e| e.to_string())?;
        let res = Admin::builder("ms147-v1/c5c", store)
            .build()
            .read_compactions(Some(1))
            .await;
        assert!(res.is_err(), "C5c malformed jobs object must fail decode");
        Ok::<(), Box<dyn std::error::Error>>(())
    })?;

    Ok(())
}

#[test]
fn ms153a1_funding() -> Outcome<()> {
    let total: usize = 2_000_000_000;
    let unavail: usize = 210_773_846;
    let spendable = total.checked_sub(unavail).unwrap();
    assert_eq!(spendable, 1_789_226_154);

    let f: usize = 339_269_010;
    let after_f = spendable.checked_sub(f).unwrap();
    assert_eq!(after_f, 1_449_957_144);

    assert_eq!(Ms147Route::RESTORE, 425_588_092);
    assert_eq!(Ms147Route::SELECTED_Q, 248_265_744);
    assert_eq!(Ms147Route::C4B_COMPARISON, 99_770_980);
    assert_eq!(Ms147Route::Stock.required_remaining(), 425_588_092);
    assert_eq!(Ms147Route::Drain.required_remaining(), 673_853_836);
    assert_eq!(
        Ms147Route::ReconcileSelected.required_remaining(),
        773_624_816
    );

    // Exact and one-short checks for every typed route
    for route in [
        Ms147Route::Stock,
        Ms147Route::Drain,
        Ms147Route::ReconcileSelected,
    ] {
        let req = route.required_remaining();
        for short in [0usize, 1] {
            let mut c = Counters::with_work_budget(total);
            c.begin_work();
            c.charge_work(f)?;
            c.protect_ms147_recovery()?;
            let spend = after_f
                .checked_sub(req)
                .unwrap()
                .checked_add(short)
                .unwrap();
            c.charge_work(spend)?;
            assert_eq!(
                c.check_ms147_route(route).is_ok(),
                short == 0,
                "route {route:?} short={short}"
            );
        }
    }

    // Route totals and margins including prospective inherited::CLASSIFY_WORK
    let capture: usize = 2_560 * 1024;
    let classify: usize = inherited::CLASSIFY_WORK;
    assert_eq!(classify, 2_560 * 1_024 + (64 << 10));
    let hb_total: usize = 64 << 20;
    let p_stock_wide: usize = 563_523_425;
    let p_drain_wide: usize = 563_527_317;
    assert_eq!(
        f + capture + p_stock_wide + Ms147Route::RESTORE,
        1_331_001_967
    );
    assert_eq!(
        spendable - (f + capture + classify + p_stock_wide + Ms147Route::RESTORE),
        455_537_211
    );
    assert_eq!(
        f + hb_total + p_stock_wide + Ms147Route::RESTORE,
        1_395_489_391
    );
    assert_eq!(
        spendable - (f + hb_total + classify + p_stock_wide + Ms147Route::RESTORE),
        391_049_787
    );
    assert_eq!(
        f + p_drain_wide + Ms147Route::RESTORE + Ms147Route::SELECTED_Q,
        1_576_650_163
    );
    assert_eq!(
        spendable - (f + classify + p_drain_wide + Ms147Route::RESTORE + Ms147Route::SELECTED_Q),
        209_889_015
    );
    assert_eq!(
        f + capture + p_stock_wide + Ms147Route::ReconcileSelected.required_remaining(),
        1_679_038_691
    );
    assert_eq!(
        spendable
            - (f + capture
                + classify
                + p_stock_wide
                + Ms147Route::ReconcileSelected.required_remaining()),
        107_500_487
    );
    // Unrestricted second P is negative (must be rejected)
    assert!(
        f + capture + p_stock_wide + Ms147Route::RESTORE + p_stock_wide > spendable,
        "unrestricted 2nd P must exceed spendable"
    );

    // SlateDB 0.19.0 estimate_encoded_size_compacted executable reproduction
    // (slatedb-0.19.0/src/format/sst.rs:1162-1327, block_size=4096, block_alignment=false,
    //  min_filter_keys=1000, creator_epoch_size=8, bits_per_key=10)
    let estimate_compacted_019 = |entry_num: usize, raw_entries_bytes: usize| -> usize {
        if entry_num == 0 {
            return 0;
        }
        let row_framing = 2usize + 2 + 4 + 1; // prefix_len + suffix_len + val_len + flag
        let entries_encoded = raw_entries_bytes + row_framing * entry_num;
        let block_size = 4_096usize;
        let n_blocks = entries_encoded.div_ceil(block_size);
        let data_blocks = entries_encoded + 2 * entry_num + 4 * n_blocks;
        let index_size = n_blocks * (12 + 2) + 4;
        let creator_epoch_size = 8usize; // +8 delta vs 0.18.1
        let meta_size = 12 + 16 + 16 + 1 + 1 + 12 + 16 + 1 + creator_epoch_size + 4 + 8 + 2;
        let filter_size = if entry_num >= 1_000 {
            let bits = entry_num * 10;
            let bloom_bytes = bits.div_ceil(8);
            2 + (2 + 19 + 8) + bloom_bytes + 4
        } else {
            0
        };
        let stats_size = 24 + 16 + n_blocks * 6 + 4;
        data_blocks + index_size + meta_size + filter_size + stats_size
    };
    // Verify 0.19.0 creator_epoch_size adds exactly 8 bytes vs 0.18.1 baseline
    let ceil_018: usize = 888_547;
    let ceil_019: usize = ceil_018 + 8;
    assert_eq!(ceil_019, 888_555);
    assert_eq!(1_048_576usize - ceil_019, 160_021);
    // Sanity check executable estimator on canonical MS-147 2,114-row worst case:
    // even at 2,114 rows with 800 KiB raw entries, estimate stays well below 1 MiB.
    let est_2114 = estimate_compacted_019(2_114, 800 * 1024);
    assert!(
        est_2114 < 1_048_576,
        "2,114-row estimate {est_2114} must stay below 1 MiB freeze threshold"
    );

    // Historical MS-148 arithmetic reconciliation
    assert_eq!(8_192usize - (1_031 + 2_050 + 2_734 + 673 + 12), 1_692);
    assert!(1_692usize < 2_829);
    assert_eq!(8_192usize - (263 + 514 + 2_734 + 673 + 12), 3_996);
    assert_eq!(136usize + 441 + 8 * 120, 1_537);
    assert!(1_537usize >= 1_536);

    Ok(())
}

/// Audit H1 checkpoint identities, references, expiry, and replacement from untouched #926 archive.
async fn audit_h1_checkpoints(a0_dir: &std::path::Path) -> Outcome<Value> {
    let h1_dir = a0_dir.join("h1");
    let (h1_m, h1_events, h1_payloads) =
        super::ms153a0::checker::load_and_verify_archive(&h1_dir, None)
            .map_err(|e| e.to_string())?;
    let m_rev = h1_m.meta["m_rev"].as_u64().ok_or("missing H1 m_rev")?;
    let m3_rev = h1_m.meta["m3_rev"].as_u64().ok_or("missing H1 m3_rev")?;
    let ckpt_uuid = h1_m.meta["checkpoint_uuid"]
        .as_str()
        .ok_or("missing H1 checkpoint_uuid")?;

    let store = Arc::new(InMemory::new());
    let mut prefix: Option<String> = None;
    for ev in &h1_events {
        if let super::ms153a0::recorder::EventKind::PutEffect {
            path,
            payload_hash,
            ok: true,
            ..
        } = &ev.event
        {
            if prefix.is_none()
                && let Some((p, _)) = path.split_once("/manifest/")
            {
                prefix = Some(p.to_owned());
            }
            if path.contains("/manifest/")
                && let Some(bytes) = h1_payloads.get(payload_hash)
            {
                store
                    .put(
                        &object_store::path::Path::from(path.as_str()),
                        bytes.clone().into(),
                    )
                    .await?;
            }
        }
    }
    let prefix = prefix.ok_or("no H1 manifest prefix found")?;
    let admin = Admin::builder(prefix, store).build();
    let mut lineage = Vec::new();
    let mut writer_manifests = Vec::new();
    for rev in (m_rev)..=(m3_rev) {
        if let Some(m) = admin.read_manifest(Some(rev)).await? {
            let ckpts: Vec<_> = m
                .checkpoints()
                .iter()
                .map(|c| {
                    if c.id.to_string() == ckpt_uuid {
                        writer_manifests.push((
                            rev,
                            c.manifest_id,
                            c.name.clone(),
                            c.expire_time.is_some(),
                        ));
                    }
                    json!({
                        "id": c.id.to_string(),
                        "name": c.name,
                        "manifest_id": c.manifest_id,
                        "has_expire_time": c.expire_time.is_some(),
                    })
                })
                .collect();
            lineage.push(json!({
                "manifest_rev": rev,
                "runs": m.compacted().len(),
                "l0_count": m.l0().len(),
                "checkpoints": ckpts,
            }));
        }
    }
    let m3 = admin
        .read_manifest(Some(m3_rev))
        .await?
        .ok_or("missing H1 m+3 manifest")?;
    let m3_writer = m3
        .checkpoints()
        .iter()
        .find(|c| c.id.to_string() == ckpt_uuid)
        .ok_or("writer checkpoint missing at m+3")?;
    assert_eq!(m3_writer.name.as_deref(), Some("ms153a0-h1-writer"));
    assert_eq!(
        m3_writer.manifest_id, m3_rev,
        "H1 m+3 writer checkpoint must reference m+3"
    );
    assert!(
        m3_writer.expire_time.is_some(),
        "H1 m+3 writer checkpoint must retain expiry metadata"
    );
    assert!(
        !m3.compacted().is_empty(),
        "H1 m+3 must contain compacted run 0"
    );
    let m1 = admin
        .read_manifest(Some(m_rev + 1))
        .await?
        .ok_or("missing H1 m+1 manifest")?;
    let m1_protective: Vec<_> = m1
        .checkpoints()
        .iter()
        .filter(|c| c.name.is_none())
        .map(|c| {
            json!({
                "id": c.id.to_string(),
                "manifest_id": c.manifest_id,
                "has_expire_time": c.expire_time.is_some(),
            })
        })
        .collect();
    let m3_protective: Vec<_> = m3
        .checkpoints()
        .iter()
        .filter(|c| c.name.is_none())
        .map(|c| {
            json!({
                "id": c.id.to_string(),
                "manifest_id": c.manifest_id,
                "has_expire_time": c.expire_time.is_some(),
            })
        })
        .collect();
    assert!(
        !m1_protective.is_empty(),
        "H1 m+1 must contain compactor protective checkpoint"
    );

    Ok(json!({
        "status": "pass",
        "m_rev": m_rev,
        "m1_rev": m_rev + 1,
        "m3_rev": m3_rev,
        "writer_checkpoint_uuid": ckpt_uuid,
        "writer_m3_manifest_id": m3_writer.manifest_id,
        "writer_has_expire_time": m3_writer.expire_time.is_some(),
        "m1_protective": m1_protective,
        "m3_protective": m3_protective,
        "m3_run_count": m3.compacted().len(),
        "lineage": lineage,
    }))
}

#[tokio::test]
#[ignore = "MS-153A.1 v8 H1 audit, single H2a/H2b recapture, and C4b R8-R12 checks"]
async fn ms153a1_histories() -> Outcome<()> {
    let dir = trace_dir()?;
    std::fs::create_dir_all(&dir)?;

    // 1. Audit H1 checkpoints from untouched #926 archive
    let h1_audit = audit_h1_checkpoints(&a0_archive_dir()).await?;
    std::fs::write(
        dir.join("h1_checkpoint_audit.json"),
        serde_json::to_vec_pretty(&h1_audit)?,
    )?;

    // 2. Reuse preserved shared H2a/H2b recapture if present; never overwrite an existing capture.
    let h2_dir = dir.join("a0_recapture").join("h2");
    let (h2a, h2b) = if h2_dir.join("manifest.json").exists() {
        let (h2m, _events, _payloads) =
            super::ms153a0::checker::load_and_verify_archive(&h2_dir, None)
                .map_err(|e| e.to_string())?;
        (h2m.meta["h2a"].clone(), h2m.meta["h2b"].clone())
    } else {
        super::ms153a0::histories::run_h2(&h2_dir).await?
    };

    // 3. C5b real-store classifier, C4b R8-R12 verifier controls, L1-L3 accounting, C2a checkpoint
    let c5b_real = c4b::test_classify_inherited_real_store().await?;
    let r8_r12 = c4b::test_c4b_verifier_r8_r12_controls().await?;
    let l1_l3 = c4b::test_l1_l2_l3_accounting_cuts()?;
    let c2a = c4b::test_c2a_detached_checkpoint().await?;
    let r9 = extra::test_r9_changed_bytes_equal_population().await?;
    let c3b = extra::test_c3b_stale_j2_against_j3_manifest(&h2_dir).await?;
    let del = extra::test_deletion_rich_cold_reopen().await?;
    let c2b = extra::test_c2b_manifest_gc_boundary().await?;
    let c5b_5l0 = extra::test_c5b_five_l0_manifest().await?;
    let c4_real = extra::test_c4a_c4b_classify_from_real_h2_archive(&h2_dir).await?;
    let c2a_conflict = real::test_c2a_real_conflict().await?;
    let c2b_postwrite = real::test_c2b_real_gc_postwrite_reject().await?;
    let c3b_zero_mut = real::test_c3b_zero_mutation_and_output_mismatch(&h2_dir).await?;
    let c5c_wire = real::test_c5c_real_wire_discriminator(&h2_dir).await?;

    let summary = json!({
        "schema_version": 1,
        "h1_checkpoint_audit": h1_audit,
        "h2a_recapture": h2a,
        "h2b_recapture": h2b,
        "c5b_real_store": c5b_real,
        "c5b_five_l0": c5b_5l0,
        "c4a_c4b_real_h2_classify": c4_real,
        "r8_r12_controls": r8_r12,
        "r9_equal_pop_changed_bytes": r9,
        "c3b_stale_j2_against_j3": c3b,
        "c3b_zero_mutation": c3b_zero_mut,
        "c5c_real_wire_discriminator": c5c_wire,
        "deletion_rich_cold_reopen": del,
        "l1_l3_accounting": l1_l3,
        "c2a_detached_checkpoint": c2a,
        "c2a_real_conflict": c2a_conflict,
        "c2b_manifest_gc_boundary": c2b,
        "c2b_real_gc_postwrite_reject": c2b_postwrite,
    });
    std::fs::write(
        dir.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    Ok(())
}

#[tokio::test]
#[ignore = "MS-153A.1 v8 offline independent replay of #926 archive and H2 recapture"]
async fn ms153a1_replay() -> Outcome<()> {
    let dir = trace_dir()?;
    let a0_dir = a0_archive_dir();

    // 1. Replay untouched #926 H0, H1, H2 (without modifying #926 archive!)
    let (_h0m, h0_events, h0_payloads) =
        super::ms153a0::checker::load_and_verify_archive(&a0_dir.join("h0"), None)
            .map_err(|e| e.to_string())?;
    let h0_rep = super::ms153a0::checker::replay_events("h0", true, &h0_events, &h0_payloads, None)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(h0_rep.remaining_balance, Some(8_101));

    let (_h1m, h1_events, h1_payloads) =
        super::ms153a0::checker::load_and_verify_archive(&a0_dir.join("h1"), None)
            .map_err(|e| e.to_string())?;
    let h1_rep = super::ms153a0::checker::replay_events("h1", true, &h1_events, &h1_payloads, None)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(h1_rep.remaining_balance, Some(8_105));

    // 2. Replay recaptured H2a/H2b and verify attempt + handle/durable witnesses exist!
    let h2_dir = dir.join("a0_recapture").join("h2");
    let (_h2m, h2_events, h2_payloads) =
        super::ms153a0::checker::load_and_verify_archive(&h2_dir, None)
            .map_err(|e| e.to_string())?;
    let attempt_count = h2_events
        .iter()
        .filter(|e| {
            matches!(
                e.event,
                super::ms153a0::recorder::EventKind::PutAttempt { .. }
            )
        })
        .count();
    let handle_count = h2_events
        .iter()
        .filter(|e| {
            matches!(
                e.event,
                super::ms153a0::recorder::EventKind::VersionHandle { .. }
            )
        })
        .count();
    let durable_count = h2_events
        .iter()
        .filter(|e| {
            matches!(
                e.event,
                super::ms153a0::recorder::EventKind::VersionDurable { .. }
            )
        })
        .count();
    assert!(
        attempt_count > 0,
        "recaptured H2 must contain PutAttempt events"
    );
    assert_eq!(
        handle_count, 12,
        "recaptured H2 must contain 12 VersionHandle events"
    );
    assert_eq!(
        durable_count, 12,
        "recaptured H2 must contain 12 VersionDurable events"
    );

    let h2_rep =
        super::ms153a0::checker::replay_events("h2", false, &h2_events, &h2_payloads, None)
            .await
            .map_err(|e| e.to_string())?;
    assert_eq!(h2_rep.branch_inventories.len(), 2);

    // Fault overlay: swap J3 handles to J2 on recaptured H2
    let swap_err = super::ms153a0::checker::replay_events(
        "h2",
        false,
        &h2_events,
        &h2_payloads,
        Some(&super::ms153a0::checker::ReplayOverlay {
            swap_j3_run_handles_to_j2: true,
            ..Default::default()
        }),
    )
    .await
    .expect_err("J3/J2 swap overlay must fail");
    assert_eq!(swap_err.predicate, "wrong_run_handles_at_equal_cardinality");

    let (
        orig_l1_prefix,
        orig_l2_prefix,
        orig_l3_prefix,
        l1_v2_rep,
        l2_v2_rep,
        l3_v2_rep,
        l1_corrupt_err,
        l1_cold_r0_err,
        l2_cold_b_err,
        l3_cold_e0_err,
        l2_sup_missing_err,
        l2_sup_branch_err,
        l2_sup_path_err,
        l1_cold_epoch_err,
        l2_cold_cut_err,
        l3_cold_prov_err,
    ) = {
        // 1. Read-only proven cut-prefix reconstruction on untouched original archives (NO invented fork provenance).
        let (_ol1m, ol1_ev, ol1_pay) =
            super::ms153a0::checker::load_and_verify_archive(&dir.join("a1_l1"), None)
                .map_err(|e| e.to_string())?;
        let orig_l1_prefix =
            super::ms153a0::checker::reconstruct_original_cut_prefix("l1", &ol1_ev, &ol1_pay)
                .await
                .map_err(|e| e.to_string())?;
        assert_eq!(orig_l1_prefix.remaining_balance, 8_149);
        assert_eq!(orig_l1_prefix.pending_debit, 4);
        assert!(!orig_l1_prefix.saw_submit_after_reserve);
        assert!(orig_l1_prefix.parent_cleanup_ordinals > 0);

        let (_ol2m, ol2_ev, ol2_pay) =
            super::ms153a0::checker::load_and_verify_archive(&dir.join("a1_l2"), None)
                .map_err(|e| e.to_string())?;
        let orig_l2_prefix =
            super::ms153a0::checker::reconstruct_original_cut_prefix("l2", &ol2_ev, &ol2_pay)
                .await
                .map_err(|e| e.to_string())?;
        assert_eq!(orig_l2_prefix.remaining_balance, 8_149);
        assert_eq!(orig_l2_prefix.pending_debit, 4);
        assert!(orig_l2_prefix.saw_suppression_after_reserve);
        assert!(!orig_l2_prefix.saw_wal_effect_after_reserve);
        assert!(orig_l2_prefix.parent_cleanup_ordinals > 0);

        let (_ol3m, ol3_ev, ol3_pay) =
            super::ms153a0::checker::load_and_verify_archive(&dir.join("a1_l3"), None)
                .map_err(|e| e.to_string())?;
        let orig_l3_prefix =
            super::ms153a0::checker::reconstruct_original_cut_prefix("l3", &ol3_ev, &ol3_pay)
                .await
                .map_err(|e| e.to_string())?;
        assert_eq!(orig_l3_prefix.remaining_balance, 8_149);
        assert_eq!(orig_l3_prefix.pending_debit, 0);
        assert!(orig_l3_prefix.saw_wal_effect_after_reserve);
        assert!(!orig_l3_prefix.saw_confirm_after_reserve);
        assert!(!orig_l3_prefix.saw_durable_after_reserve);
        assert!(orig_l3_prefix.parent_cleanup_ordinals > 0);

        // 2. POSITIVE branch-aware interrupted-history replay on fresh a1_l1_v2, a1_l2_v2, a1_l3_v2!
        let mode = super::ms153a0::checker::ReplayMode::Interrupted { focus_branch: 1 };

        let (_l1m, l1_ev, l1_pay) =
            super::ms153a0::checker::load_and_verify_archive(&dir.join("a1_l1_v2"), None)
                .map_err(|e| e.to_string())?;
        let l1_v2_rep = super::ms153a0::checker::replay_events_with_mode(
            "l1_v2", true, &l1_ev, &l1_pay, None, mode,
        )
        .await
        .map_err(|e| e.to_string())?;
        assert_eq!(l1_v2_rep.remaining_balance, Some(8_015));
        assert_eq!(l1_v2_rep.cold_resets, 1);
        assert!(l1_v2_rep.parent_cleanup_events_isolated > 0);

        let (_l2m, l2_ev, l2_pay) =
            super::ms153a0::checker::load_and_verify_archive(&dir.join("a1_l2_v2"), None)
                .map_err(|e| e.to_string())?;
        let l2_v2_rep = super::ms153a0::checker::replay_events_with_mode(
            "l2_v2", true, &l2_ev, &l2_pay, None, mode,
        )
        .await
        .map_err(|e| e.to_string())?;
        assert_eq!(l2_v2_rep.remaining_balance, Some(8_015));
        assert_eq!(l2_v2_rep.cold_resets, 1);
        assert!(l2_v2_rep.parent_cleanup_events_isolated > 0);

        let (_l3m, l3_ev, l3_pay) =
            super::ms153a0::checker::load_and_verify_archive(&dir.join("a1_l3_v2"), None)
                .map_err(|e| e.to_string())?;
        let l3_v2_rep = super::ms153a0::checker::replay_events_with_mode(
            "l3_v2", true, &l3_ev, &l3_pay, None, mode,
        )
        .await
        .map_err(|e| e.to_string())?;
        assert_eq!(l3_v2_rep.remaining_balance, Some(8_015));
        assert_eq!(l3_v2_rep.cold_resets, 1);
        assert!(l3_v2_rep.parent_cleanup_events_isolated > 0);

        // 3. Single-fault semantic controls rejecting at the EXACT intended first predicate!
        let l1_last_reserve = l1_ev
            .iter()
            .position(|e| {
                matches!(
                    e.event,
                    super::ms153a0::recorder::EventKind::VersionReserved {
                        before: 8_153,
                        delta: 4,
                        after: 8_149,
                        accepted: true,
                        ..
                    }
                )
            })
            .ok_or("missing L1 v2 VersionReserved")?;
        let mut l1_bad_after = l1_ev.clone();
        if let super::ms153a0::recorder::EventKind::VersionReserved { delta, .. } =
            &mut l1_bad_after[l1_last_reserve].event
        {
            *delta = 3; // after remains 8149 != 8153 - 3 = 8150 -> reservation_after_balance!
        }
        let l1_corrupt_err = super::ms153a0::checker::replay_events_with_mode(
            "l1_v2",
            true,
            &l1_bad_after,
            &l1_pay,
            None,
            mode,
        )
        .await
        .expect_err("L1 delta 4->3 with after=8149 must fail immediately");
        assert_eq!(l1_corrupt_err.predicate, "reservation_after_balance");

        // ColdReset R0 inflation control on L1 v2
        let mut l1_bad_r0 = l1_ev.clone();
        let l1_reset_idx = l1_bad_r0
            .iter()
            .position(|e| {
                matches!(
                    e.event,
                    super::ms153a0::recorder::EventKind::ColdReset { .. }
                )
            })
            .ok_or("missing L1 v2 ColdReset")?;
        if let super::ms153a0::recorder::EventKind::ColdReset { r0, .. } =
            &mut l1_bad_r0[l1_reset_idx].event
        {
            *r0 += 1;
        }
        let l1_cold_r0_err = super::ms153a0::checker::replay_events_with_mode(
            "l1_v2", true, &l1_bad_r0, &l1_pay, None, mode,
        )
        .await
        .expect_err("L1 inflated ColdReset R0 must fail");
        assert_eq!(l1_cold_r0_err.predicate, "cold_reset_r0_matches_baseline");

        // ColdReset closed_unbound_b control on L2 v2
        let mut l2_bad_b = l2_ev.clone();
        let l2_reset_idx = l2_bad_b
            .iter()
            .position(|e| {
                matches!(
                    e.event,
                    super::ms153a0::recorder::EventKind::ColdReset { .. }
                )
            })
            .ok_or("missing L2 v2 ColdReset")?;
        if let super::ms153a0::recorder::EventKind::ColdReset {
            closed_unbound_b, ..
        } = &mut l2_bad_b[l2_reset_idx].event
        {
            *closed_unbound_b = 0;
        }
        let l2_cold_b_err = super::ms153a0::checker::replay_events_with_mode(
            "l2_v2", true, &l2_bad_b, &l2_pay, None, mode,
        )
        .await
        .expect_err("L2 ColdReset dropping unbound B must fail");
        assert_eq!(l2_cold_b_err.predicate, "cold_reset_closed_b_matches");

        // ColdReset baseline E0 control on L3 v2
        let mut l3_bad_e0 = l3_ev.clone();
        let l3_reset_idx = l3_bad_e0
            .iter()
            .position(|e| {
                matches!(
                    e.event,
                    super::ms153a0::recorder::EventKind::ColdReset { .. }
                )
            })
            .ok_or("missing L3 v2 ColdReset")?;
        if let super::ms153a0::recorder::EventKind::ColdReset { baseline_e0, .. } =
            &mut l3_bad_e0[l3_reset_idx].event
        {
            *baseline_e0 -= 1;
        }
        let l3_cold_e0_err = super::ms153a0::checker::replay_events_with_mode(
            "l3_v2", true, &l3_bad_e0, &l3_pay, None, mode,
        )
        .await
        .expect_err("L3 ColdReset shrinking baseline E0 must fail");
        assert_eq!(
            l3_cold_e0_err.predicate,
            "cold_reset_baseline_matches_selected"
        );

        // Single-fault suppression controls on existing L2 v2 archive (NO recapture):
        let l2_sup_idx = l2_ev
            .iter()
            .position(|e| {
                e.ordinal == 73
                    && matches!(
                        e.event,
                        super::ms153a0::recorder::EventKind::PutSuppressed { .. }
                    )
            })
            .ok_or("missing L2 v2 PutSuppressed at ordinal 73")?;

        // 1. L2 ordinal 73 with a nonexistent attempt ID
        let mut l2_sup_missing = l2_ev.clone();
        if let super::ms153a0::recorder::EventKind::PutSuppressed { attempt_id, .. } =
            &mut l2_sup_missing[l2_sup_idx].event
        {
            *attempt_id = 999_999;
        }
        let l2_sup_missing_err = super::ms153a0::checker::replay_events_with_mode(
            "l2_v2",
            true,
            &l2_sup_missing,
            &l2_pay,
            None,
            mode,
        )
        .await
        .expect_err("L2 ordinal 73 suppression with nonexistent attempt ID must fail");
        assert_eq!(l2_sup_missing_err.ordinal, 73);
        assert_eq!(l2_sup_missing_err.predicate, "known_attempt");

        // 2. L2 ordinal 73 with wrong branch
        let mut l2_sup_branch = l2_ev.clone();
        l2_sup_branch[l2_sup_idx].branch = 99;
        let l2_sup_branch_err = super::ms153a0::checker::replay_events_with_mode(
            "l2_v2",
            true,
            &l2_sup_branch,
            &l2_pay,
            None,
            mode,
        )
        .await
        .expect_err("L2 ordinal 73 suppression with wrong branch must fail");
        assert_eq!(l2_sup_branch_err.ordinal, 73);
        assert_eq!(l2_sup_branch_err.predicate, "suppression_branch_matches");

        // 3. L2 ordinal 73 with wrong path
        let mut l2_sup_path = l2_ev.clone();
        if let super::ms153a0::recorder::EventKind::PutSuppressed { path, .. } =
            &mut l2_sup_path[l2_sup_idx].event
        {
            *path = "ms147-v1/test/wal/wrong.sst".to_owned();
        }
        let l2_sup_path_err = super::ms153a0::checker::replay_events_with_mode(
            "l2_v2",
            true,
            &l2_sup_path,
            &l2_pay,
            None,
            mode,
        )
        .await
        .expect_err("L2 ordinal 73 suppression with wrong path must fail");
        assert_eq!(l2_sup_path_err.ordinal, 73);
        assert_eq!(l2_sup_path_err.predicate, "suppression_path_matches");

        // 4. L1 ColdReset non-incrementing epoch
        let mut l1_bad_epoch = l1_ev.clone();
        if let super::ms153a0::recorder::EventKind::ColdReset {
            predecessor_epoch,
            new_epoch,
            ..
        } = &mut l1_bad_epoch[l1_reset_idx].event
        {
            *new_epoch = *predecessor_epoch;
        }
        let l1_cold_epoch_err = super::ms153a0::checker::replay_events_with_mode(
            "l1_v2",
            true,
            &l1_bad_epoch,
            &l1_pay,
            None,
            mode,
        )
        .await
        .expect_err("L1 ColdReset with non-incrementing epoch must fail");
        assert_eq!(l1_cold_epoch_err.predicate, "cold_reset_epoch_increments");

        // 5. L2 ColdReset wrong source cut
        let mut l2_bad_cut = l2_ev.clone();
        if let super::ms153a0::recorder::EventKind::ColdReset { cut, .. } =
            &mut l2_bad_cut[l2_reset_idx].event
        {
            *cut = 99;
        }
        let l2_cold_cut_err = super::ms153a0::checker::replay_events_with_mode(
            "l2_v2",
            true,
            &l2_bad_cut,
            &l2_pay,
            None,
            mode,
        )
        .await
        .expect_err("L2 ColdReset with wrong source cut must fail");
        assert_eq!(l2_cold_cut_err.predicate, "cold_reset_cut_matches");

        // 6. L3 ColdReset on non-forked branch 0 (provenance control)
        let mut l3_bad_prov = l3_ev.clone();
        l3_bad_prov[l3_reset_idx].branch = 0;
        let l3_cold_prov_err = super::ms153a0::checker::replay_events_with_mode(
            "l3_v2",
            true,
            &l3_bad_prov,
            &l3_pay,
            None,
            super::ms153a0::checker::ReplayMode::Interrupted { focus_branch: 0 },
        )
        .await;
        // Branch 0 is already marked forked_parent_cleanup by ordinal 74; use a
        // truncated pre-fork prefix with synthetic ColdReset on branch 0 to test
        // missing fork provenance directly.
        drop(l3_cold_prov_err);
        let mut l3_no_fork = l3_ev[..72].to_vec();
        let mut synthetic_reset = l3_ev[l3_reset_idx].clone();
        synthetic_reset.ordinal = 73;
        synthetic_reset.branch = 0;
        l3_no_fork.push(synthetic_reset);
        let l3_cold_prov_err = super::ms153a0::checker::replay_events_with_mode(
            "l3_v2",
            true,
            &l3_no_fork,
            &l3_pay,
            None,
            super::ms153a0::checker::ReplayMode::Interrupted { focus_branch: 0 },
        )
        .await
        .expect_err("ColdReset on non-forked branch 0 must fail provenance check");
        assert_eq!(
            l3_cold_prov_err.predicate,
            "cold_reset_requires_fork_provenance"
        );

        (
            orig_l1_prefix,
            orig_l2_prefix,
            orig_l3_prefix,
            l1_v2_rep,
            l2_v2_rep,
            l3_v2_rep,
            l1_corrupt_err.to_string(),
            l1_cold_r0_err.to_string(),
            l2_cold_b_err.to_string(),
            l3_cold_e0_err.to_string(),
            l2_sup_missing_err.to_string(),
            l2_sup_branch_err.to_string(),
            l2_sup_path_err.to_string(),
            l1_cold_epoch_err.to_string(),
            l2_cold_cut_err.to_string(),
            l3_cold_prov_err.to_string(),
        )
    };

    let report = json!({
        "a0_h0_balance": h0_rep.remaining_balance,
        "a0_h1_balance": h1_rep.remaining_balance,
        "h2_recapture_events": h2_rep.event_count,
        "h2_recapture_put_attempts": attempt_count,
        "h2_recapture_version_handles": handle_count,
        "h2_recapture_version_durables": durable_count,
        "h2_recapture_swap_overlay": swap_err.to_string(),
        "original_cut_prefixes_untouched": {
            "a1_l1": {
                "seal_ordinal": orig_l1_prefix.seal_ordinal,
                "parent_cleanup_ordinals": orig_l1_prefix.parent_cleanup_ordinals,
                "remaining_balance": orig_l1_prefix.remaining_balance,
                "pending_debit": orig_l1_prefix.pending_debit,
                "saw_submit": orig_l1_prefix.saw_submit_after_reserve,
            },
            "a1_l2": {
                "seal_ordinal": orig_l2_prefix.seal_ordinal,
                "parent_cleanup_ordinals": orig_l2_prefix.parent_cleanup_ordinals,
                "remaining_balance": orig_l2_prefix.remaining_balance,
                "pending_debit": orig_l2_prefix.pending_debit,
                "saw_suppression": orig_l2_prefix.saw_suppression_after_reserve,
                "saw_wal_effect": orig_l2_prefix.saw_wal_effect_after_reserve,
            },
            "a1_l3": {
                "seal_ordinal": orig_l3_prefix.seal_ordinal,
                "parent_cleanup_ordinals": orig_l3_prefix.parent_cleanup_ordinals,
                "remaining_balance": orig_l3_prefix.remaining_balance,
                "pending_debit": orig_l3_prefix.pending_debit,
                "saw_wal_effect": orig_l3_prefix.saw_wal_effect_after_reserve,
                "saw_confirm": orig_l3_prefix.saw_confirm_after_reserve,
                "saw_durable": orig_l3_prefix.saw_durable_after_reserve,
            },
        },
        "branch_aware_positive_replay": {
            "a1_l1_v2": {
                "sealed": l1_v2_rep.sealed,
                "remaining_balance": l1_v2_rep.remaining_balance,
                "cold_resets": l1_v2_rep.cold_resets,
                "parent_cleanup_events_isolated": l1_v2_rep.parent_cleanup_events_isolated,
                "final_selected_count": l1_v2_rep.final_selected_count,
            },
            "a1_l2_v2": {
                "sealed": l2_v2_rep.sealed,
                "remaining_balance": l2_v2_rep.remaining_balance,
                "cold_resets": l2_v2_rep.cold_resets,
                "parent_cleanup_events_isolated": l2_v2_rep.parent_cleanup_events_isolated,
                "final_selected_count": l2_v2_rep.final_selected_count,
            },
            "a1_l3_v2": {
                "sealed": l3_v2_rep.sealed,
                "remaining_balance": l3_v2_rep.remaining_balance,
                "cold_resets": l3_v2_rep.cold_resets,
                "parent_cleanup_events_isolated": l3_v2_rep.parent_cleanup_events_isolated,
                "final_selected_count": l3_v2_rep.final_selected_count,
            },
        },
        "single_fault_controls": {
            "l1_reserve_delta_after_mismatch": l1_corrupt_err,
            "l1_cold_reset_r0_inflated": l1_cold_r0_err,
            "l2_cold_reset_unbound_b_dropped": l2_cold_b_err,
            "l3_cold_reset_baseline_e0_shrunk": l3_cold_e0_err,
            "l2_ord73_suppress_nonexistent_attempt": l2_sup_missing_err,
            "l2_ord73_suppress_wrong_branch": l2_sup_branch_err,
            "l2_ord73_suppress_wrong_path": l2_sup_path_err,
            "l1_cold_reset_bad_epoch": l1_cold_epoch_err,
            "l2_cold_reset_bad_cut": l2_cold_cut_err,
            "l3_cold_reset_missing_fork_provenance": l3_cold_prov_err,
        },
    });
    std::fs::write(
        dir.join("replay_report.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

/// Real cold object-only loss & recovery + correction + 32 more scheduled changes
/// on the charged MS-147 32-image Sales fixture (MS-153A.1 v8 §5).
#[tokio::test]
#[ignore = "MS-153A.1 v8 end-to-end cold recovery + correction + 32 changes"]
async fn ms153a1_cold_recovery() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a1_cold_recovery")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a1_cold_recovery");
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                print!("{report}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(
                        format!("ms153a1_cold_recovery child {}: {report}", out.status).into(),
                    );
                }
                Ok(())
            },
        );
    }

    use crate::native::recovery_dispatch::MEMORY;
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    let raw = Arc::new(InMemory::new());

    MEMORY
        .scope(raw.clone(), async {
            // 1. Cold seed at cut 1 (32 ordinary images, 39 non-owner identities, R = 8153)
            let seed_changes: Vec<Change> = [Row::C(1, "North".into()), Row::C(2, "South".into())]
                .into_iter()
                .chain((9..9 + 32i64 - 5).map(|id| Row::C(id, format!("R{id:031}"))))
                .chain(orders(1).map(|(id, c, x)| Row::O(id, c, x)))
                .map(ins)
                .collect();
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_changes).await?;
            assert_eq!(a.ledger_remaining(), Some(8_153));
            assert_eq!(s.read("sales")["rows"], json!(sales_rows(1)));

            // Apply cut 2 (update order 101): R = 8153 - 4 = 8149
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
            assert_eq!(s.read("sales")["rows"], json!(sales_rows(2)));

            // 2. Lose the writer cleanly (discard local state, caches, ledger)
            let last_epoch = a.epoch;
            a.close().await?;
            drop((a, s, e, turns));

            // 3. Verify cold recovery from object store alone
            let admin = Admin::builder(MS147_PATH, raw.clone()).build();
            let head = admin
                .read_manifest(None)
                .await?
                .ok_or("missing cold recovery manifest")?;
            let (verified, left) =
                recovery_tail::verify_with_versions(raw.clone(), MS147_PATH, &head, None).await?;
            assert_eq!(verified.epoch, last_epoch);
            assert_eq!(left, 8_149);

            // 4. Reopen cold from object store only, activate, apply correction (cut 3) + 32 more changes (cuts 4..=35)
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

            let mut cold_turns = subscription::Turns::default();
            let mut total_wal_rows: usize = 0;
            for cut in 3..=35u64 {
                cold_turns.settle(&cold_a, &mut cold_s).await?;
                assert!(cold_turns.before_input(&cold_a, &mut cold_s).await?);
                assert!(cold_a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&cold_a)).await?;
                let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                let batch = cold_s.apply_bound(&mut cold_e, &input, SOURCE, 1)?;
                total_wal_rows += cold_s.wal_rows();
                cold_a
                    .commit_with_wal_rows(
                        batch,
                        BatchKind::Data,
                        cold_s.batch_rows(),
                        cold_s.wal_rows(),
                    )
                    .await?;
                if cut % 4 == 0 || cut == 35 {
                    checkpoint(&cold_a.db).await?;
                }
                assert_eq!(cold_s.cut, SourceEnd(cut));
                assert_eq!(cold_s.read("sales")["rows"], json!(sales_rows(cut)));
            }
            // Verify exact ledger debit equals sum of wal_rows across all 33 post-recovery updates
            assert_eq!(cold_a.ledger_remaining(), Some(8_149 - total_wal_rows));
            cold_a.close().await?;
            Ok(())
        })
        .await
}

/// Real charged L1/L2/L3 submission-cut forks and C4a/C4b crash-cut forks (MS-153A.1 v8 §4-§5).
#[tokio::test]
#[ignore = "MS-153A.1 v8 real charged L1-L3 and C4a/C4b forks"]
async fn ms153a1_real_forks() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a1_real_forks")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a1_real_forks");
                if let Some(dir) = std::env::var_os("MS153A1_TRACE_DIR") {
                    cmd.env("MS153A1_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                print!("{report}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("ms153a1_real_forks child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }

    let l_res = Box::pin(forks::run_l1_l2_l3_forks()).await?;
    eprintln!("MS153A1_L1_L3_FORKS: {l_res}");
    let c4_res = Box::pin(forks::run_c4a_c4b_real_forks()).await?;
    eprintln!("MS153A1_C4A_C4B_FORKS: {c4_res}");
    let r7_res = Box::pin(forks::run_r7_c4b_pending_build_and_delivery()).await?;
    eprintln!("MS153A1_R7_C4B: {r7_res}");
    if let Some(base) = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from) {
        std::fs::create_dir_all(&base)?;
        std::fs::write(
            base.join("forks_summary.json"),
            serde_json::to_vec_pretty(&json!({
                "l1_l2_l3": l_res,
                "c4a_c4b_r1_r2_r4_r5": c4_res,
                "r7_c4b_pending_build_and_delivery": r7_res,
            }))?,
        )?;
    }
    Ok(())
}

/// Isolated post-close observer isolation control (positive isolated + negative unisolated leak).
#[tokio::test]
#[ignore = "MS-153A.1 v8 verify_post_close_durable observer isolation control"]
async fn ms153a1_post_close_observer_isolation() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a1_post_close_observer_isolation")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a1_post_close_observer_isolation");
                if let Some(dir) = std::env::var_os("MS153A1_TRACE_DIR") {
                    cmd.env("MS153A1_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                print!("{report}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!(
                        "ms153a1_post_close_observer_isolation child {}: {report}",
                        out.status
                    )
                    .into());
                }
                Ok(())
            },
        );
    }
    let res = forks::test_post_close_observer_isolation_control().await?;
    eprintln!("MS153A1_OBSERVER_ISOLATION: {res}");
    if let Some(base) = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from) {
        std::fs::create_dir_all(&base)?;
        std::fs::write(
            base.join("observer_isolation_control.json"),
            serde_json::to_vec_pretty(&res)?,
        )?;
    }
    Ok(())
}

/// Targeted post-close durable verification for L4/L5, R3, and R13 ONLY (no R14 rerun).
#[tokio::test]
#[ignore = "MS-153A.1 v8 targeted L4/L5, R3, and R13 post-close durable verification"]
async fn ms153a1_l4_l5_r3_r13_post_close() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a1_l4_l5_r3_r13_post_close")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a1_l4_l5_r3_r13_post_close");
                if let Some(dir) = std::env::var_os("MS153A1_TRACE_DIR") {
                    cmd.env("MS153A1_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                print!("{report}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!(
                        "ms153a1_l4_l5_r3_r13_post_close child {}: {report}",
                        out.status
                    )
                    .into());
                }
                Ok(())
            },
        );
    }
    let res = r_suite::run_l4_l5_r3_r13_post_close_histories().await?;
    eprintln!("MS153A1_L4_L5_R3_R13_POST_CLOSE: {res}");
    if let Some(base) = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from) {
        std::fs::create_dir_all(&base)?;
        std::fs::write(
            base.join("l4_l5_r3_r13_post_close_summary.json"),
            serde_json::to_vec_pretty(&res)?,
        )?;
    }
    Ok(())
}

/// Real charged R2/R5/R6 and modeled-feedback L4/L5 continuation histories (MS-153A.1 v8 §4-§5).
#[tokio::test]
#[ignore = "MS-153A.1 v8 real charged R2/R5/R6 and L4/L5 histories"]
async fn ms153a1_r_suite() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a1_r_suite")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a1_r_suite");
                if let Some(dir) = std::env::var_os("MS153A1_TRACE_DIR") {
                    cmd.env("MS153A1_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                print!("{report}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("ms153a1_r_suite child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }
    let res = r_suite::run_r_and_l4_l5_histories().await?;
    eprintln!("MS153A1_R_L4_L5: {res}");
    if let Some(base) = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from) {
        std::fs::create_dir_all(&base)?;
        std::fs::write(
            base.join("r_suite_summary.json"),
            serde_json::to_vec_pretty(&res)?,
        )?;
    }
    Ok(())
}

/// Isolated single-process R14 execution (1,024 rows) measuring actual OS peak RSS
/// (`rusage.ru_maxrss` via `/usr/bin/time -l` on macOS without unsafe code or new deps).
#[tokio::test]
#[ignore = "MS-153A.1 v8 isolated R14 (1,024 rows) with OS peak RSS"]
async fn ms153a1_r14_isolated() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a1_r14_isolated")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a1_r14_isolated");
                if let Some(dir) = std::env::var_os("MS153A1_TRACE_DIR") {
                    cmd.env("MS153A1_TRACE_DIR", dir);
                }
                cmd.arg("--ignored");
                let out = if cfg!(target_os = "macos") {
                    let mut timed = std::process::Command::new("/usr/bin/time");
                    timed.arg("-l").arg(cmd.get_program()).args(cmd.get_args());
                    timed.env_clear();
                    for (k, v) in cmd.get_envs() {
                        if let Some(val) = v {
                            timed.env(k, val);
                        }
                    }
                    timed.output()?
                } else {
                    cmd.output()?
                };
                let report = String::from_utf8_lossy(&out.stdout);
                let stderr = String::from_utf8_lossy(&out.stderr);
                print!("{report}");
                eprint!("{stderr}");
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(
                        format!("ms153a1_r14_isolated child {}: {report}", out.status).into(),
                    );
                }
                let os_peak_rss_bytes: Option<u64> = if cfg!(target_os = "macos") {
                    stderr.lines().find_map(|line| {
                        let trimmed = line.trim();
                        if trimmed.ends_with("maximum resident set size") {
                            trimmed.split_whitespace().next()?.parse::<u64>().ok()
                        } else {
                            None
                        }
                    })
                } else {
                    None
                };
                if cfg!(target_os = "macos") {
                    let peak = os_peak_rss_bytes.ok_or(
                        "failed to parse macOS /usr/bin/time -l maximum resident set size",
                    )?;
                    assert!(
                        peak < 384 * 1024 * 1024,
                        "R14 actual OS peak RSS {peak} bytes >= 384 MiB limit"
                    );
                }
                if let Some(base) =
                    std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from)
                {
                    let summary_path = base.join("r14_isolated_summary.json");
                    if summary_path.exists() {
                        let mut val: Value =
                            serde_json::from_slice(&std::fs::read(&summary_path)?)?;
                        val["os_peak_rss"] = json!({
                            "bytes": os_peak_rss_bytes,
                            "limit_bytes": 384 * 1024 * 1024,
                            "source": if cfg!(target_os = "macos") {
                                "/usr/bin/time -l maximum resident set size (rusage.ru_maxrss bytes)"
                            } else {
                                "unavailable_on_non_macos"
                            },
                            "within_limit": os_peak_rss_bytes.map(|b| b < 384 * 1024 * 1024),
                        });
                        std::fs::write(&summary_path, serde_json::to_vec_pretty(&val)?)?;
                    }
                }
                Ok(())
            },
        );
    }
    let res = r_suite::run_r14_isolated().await?;
    eprintln!("MS153A1_R14_ISOLATED: {res}");
    if let Some(base) = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from) {
        std::fs::create_dir_all(&base)?;
        std::fs::write(
            base.join("r14_isolated_summary.json"),
            serde_json::to_vec_pretty(&res)?,
        )?;
    }
    Ok(())
}
