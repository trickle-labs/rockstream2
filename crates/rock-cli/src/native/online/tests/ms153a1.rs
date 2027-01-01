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

    // Route totals and margins
    let capture: usize = 2_560 * 1024;
    let hb_total: usize = 64 << 20;
    let p_stock_wide: usize = 563_523_425;
    let p_drain_wide: usize = 563_527_317;
    assert_eq!(
        f + capture + p_stock_wide + Ms147Route::RESTORE,
        1_331_001_967
    );
    assert_eq!(
        spendable - (f + capture + p_stock_wide + Ms147Route::RESTORE),
        458_224_187
    );
    assert_eq!(
        f + hb_total + p_stock_wide + Ms147Route::RESTORE,
        1_395_489_391
    );
    assert_eq!(
        f + p_drain_wide + Ms147Route::RESTORE + Ms147Route::SELECTED_Q,
        1_576_650_163
    );
    assert_eq!(
        f + capture + p_stock_wide + Ms147Route::ReconcileSelected.required_remaining(),
        1_679_038_691
    );
    assert_eq!(
        spendable
            - (f + capture + p_stock_wide + Ms147Route::ReconcileSelected.required_remaining()),
        110_187_463
    );
    // Unrestricted second P is negative (must be rejected)
    assert!(
        f + capture + p_stock_wide + Ms147Route::RESTORE + p_stock_wide > spendable,
        "unrestricted 2nd P must exceed spendable"
    );

    // SlateDB 0.19.0 freeze ceiling arithmetic (0.18.1 888,547 + 8 creator_epoch_size)
    let ceil_018: usize = 888_547;
    let ceil_019: usize = ceil_018 + 8;
    assert_eq!(ceil_019, 888_555);
    assert_eq!(1_048_576usize - ceil_019, 160_021);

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

    // 2. Single shared H2a/H2b parent/fork recapture with attempt + write-handle/flush/durability witnesses
    let h2_dir = dir.join("a0_recapture").join("h2");
    let (h2a, h2b) = super::ms153a0::histories::run_h2(&h2_dir).await?;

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

    let summary = json!({
        "schema_version": 1,
        "h1_checkpoint_audit": h1_audit,
        "h2a_recapture": h2a,
        "h2b_recapture": h2b,
        "c5b_real_store": c5b_real,
        "c5b_five_l0": c5b_5l0,
        "r8_r12_controls": r8_r12,
        "r9_equal_pop_changed_bytes": r9,
        "c3b_stale_j2_against_j3": c3b,
        "deletion_rich_cold_reopen": del,
        "l1_l3_accounting": l1_l3,
        "c2a_detached_checkpoint": c2a,
        "c2b_manifest_gc_boundary": c2b,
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

    let report = json!({
        "a0_h0_balance": h0_rep.remaining_balance,
        "a0_h1_balance": h1_rep.remaining_balance,
        "h2_recapture_events": h2_rep.event_count,
        "h2_recapture_put_attempts": attempt_count,
        "h2_recapture_version_handles": handle_count,
        "h2_recapture_version_durables": durable_count,
        "h2_recapture_swap_overlay": swap_err.to_string(),
    });
    std::fs::write(
        dir.join("replay_report.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}
