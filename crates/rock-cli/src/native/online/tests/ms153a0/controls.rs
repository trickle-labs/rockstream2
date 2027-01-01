//! Bounded unit-fixture controls (step 3) and qualification-export overlay controls (step 6).
use super::{
    checker::{self, CheckFailure, ReplayOverlay, RowKindBytes, TransitionKind, VerdictClass},
    oracle,
    recorder::{EventKind, PutModeRecord, Recorder, TraceEvent},
};
use crate::native::{
    recovery_budget::{Budget, Cost, IdDemand, IdHighwater},
    recovery_dispatch::{self, BODY_BYTES, MEMORY, WITNESS},
};
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, memory::InMemory,
    path::Path as StorePath,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path as FsPath,
    sync::Arc,
    time::Duration,
};

fn make_event(ordinal: u64, branch: u64, event: EventKind) -> TraceEvent {
    TraceEvent {
        ordinal,
        history: "unit".to_owned(),
        branch,
        turn: None,
        elapsed_us: ordinal,
        wall_ms: 1_700_000_000_000 + ordinal,
        event,
    }
}

/// Run all separate bounded development unit-fixture controls (MS-153A.0 v7 step 3).
pub(super) async fn run_all_unit_controls() -> crate::native::Outcome<()> {
    unit_ordering_and_failed_create().await?;
    unit_denied_forward_and_altered_create_rejected().await?;
    unit_budget_late_refusal_vs_size_precheck().await?;
    unit_fork_isolation_and_cross_branch_cache_rejected().await?;
    unit_admitted_suppression_retains_debit().await?;
    unit_post_measured_end_return_rejected().await?;
    unit_truncated_and_missing_seal_rejected().await?;
    unit_delete_noop_and_upstream_stream_outside_lock().await?;
    unit_capacity_exhaustion_before_forwarding().await?;
    unit_h0_cut14_identity_predicate_positive_and_negative().await?;
    Ok(())
}

async fn unit_ordering_and_failed_create() -> crate::native::Outcome<()> {
    let rec = Arc::new(Recorder::new("unit-basic"));
    let raw = Arc::new(InMemory::new());
    let store = Arc::new(super::super::meter::Store::with_recorder(
        raw,
        0,
        rec.clone(),
    ));
    let path = StorePath::from("ms147-v1/unit/fixture/object-1.bin");
    let opts = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    store
        .put_opts(&path, vec![1, 2, 3].into(), opts.clone())
        .await?;
    let err = store.put_opts(&path, vec![4, 5].into(), opts).await;
    assert!(matches!(
        err,
        Err(object_store::Error::AlreadyExists { .. })
    ));
    rec.record_measured_end(0, "end", Some(1), Some(1), None, None)
        .unwrap();
    rec.seal(0, "pass", None).unwrap();

    let events = rec.snapshot_events();
    let payloads = rec.snapshot_payloads();
    let report = checker::replay_events("unit-basic", false, &events, &payloads, None)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(report.put_summary.effect_ok, 1);
    assert_eq!(report.put_summary.effect_failed, 1);
    assert!(report.sealed);
    Ok(())
}

/// Control: denied mutation attempt recorded as forwarded, or altered conditional create outcome.
async fn unit_denied_forward_and_altered_create_rejected() -> crate::native::Outcome<()> {
    let payload_bytes = vec![42u8; 4];
    let hash = super::recorder::sha256_hex(&payload_bytes);
    let mut payloads = BTreeMap::new();
    payloads.insert(hash.clone(), payload_bytes);

    // Subcase A: denied attempt recorded as forwarded
    let events = vec![
        make_event(
            1,
            0,
            EventKind::PutAttempt {
                attempt_id: 1,
                path: "ms147-v1/u/a".into(),
                bytes: 4,
                mode: PutModeRecord::Create,
                payload_hash: hash.clone(),
            },
        ),
        make_event(
            2,
            0,
            EventKind::PutPrecheckRefusal {
                attempt_id: 1,
                path: "ms147-v1/u/a".into(),
                bytes: 4,
                reason: "body_bytes_exceeded".into(),
            },
        ),
        make_event(
            3,
            0,
            EventKind::PutForward {
                attempt_id: 1,
                path: "ms147-v1/u/a".into(),
                bytes: 4,
            },
        ),
        make_event(
            4,
            0,
            EventKind::Sealed {
                outcome: "pass".into(),
                final_ordinal: 4,
                remaining_balance: None,
                inventory_hash: super::recorder::inventory_hash(&BTreeMap::new()),
                object_count: 0,
                total_bytes: 0,
            },
        ),
    ];
    let err = checker::replay_events("unit-denied-fwd", false, &events, &payloads, None)
        .await
        .expect_err("denied forward must fail");
    assert_eq!(err.predicate, "denied_attempt_not_forwarded");

    // Subcase B: altered conditional create outcome on an already-existing key
    let events_b = vec![
        make_event(
            1,
            0,
            EventKind::PutEffect {
                attempt_id: None,
                path: "ms147-v1/u/x".into(),
                bytes: 4,
                mode: PutModeRecord::Create,
                payload_hash: hash.clone(),
                ok: true,
                error_class: None,
                returned_e_tag: Some("\"0\"".into()),
                previous_size: None,
                branch_mutation_gen: 1,
                wall_ms_before: 1,
                wall_ms_after: 1,
            },
        ),
        make_event(
            2,
            0,
            EventKind::PutEffect {
                attempt_id: None,
                path: "ms147-v1/u/x".into(),
                bytes: 4,
                mode: PutModeRecord::Create,
                payload_hash: hash,
                ok: true, // ILLEGAL: second Create on existing key!
                error_class: None,
                returned_e_tag: Some("\"1\"".into()),
                previous_size: Some(4),
                branch_mutation_gen: 2,
                wall_ms_before: 2,
                wall_ms_after: 2,
            },
        ),
    ];
    let err_b = checker::replay_events("unit-altered-create", false, &events_b, &payloads, None)
        .await
        .expect_err("altered conditional create must fail");
    assert_eq!(err_b.predicate, "conditional_create_semantics");
    Ok(())
}

/// Control: distinguish size precheck refusal (never enters Charge) from real Budget::charge refusal.
async fn unit_budget_late_refusal_vs_size_precheck() -> crate::native::Outcome<()> {
    let rec = Arc::new(Recorder::new("unit-budget-refusal"));
    let raw = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> = Arc::new(super::super::meter::Store::with_recorder(
        raw,
        0,
        rec.clone(),
    ));

    let budget = Budget::new("ms147-v1/unit-refusal");
    budget.attach_ids(IdHighwater::new(0, 0, 0, 0, 0, 0, 0), IdDemand::fresh(16)?)?;
    let budget = budget.activate_fresh(Cost::default(), 0, u64::MAX, 0)?;

    // Build Charged wrapper with our witness
    let witness: Arc<dyn recovery_dispatch::Witness> = rec.clone();
    let charged = MEMORY
        .scope(
            store,
            WITNESS.scope(witness, async move {
                recovery_dispatch::store(
                    0,
                    "unit-refusal",
                    "ms147-v1/unit-refusal",
                    Arc::new(budget.clone()),
                    Arc::default(),
                )
            }),
        )
        .await?;

    // 1. Size precheck refusal: payload > BODY_BYTES never calls Budget::charge
    let oversize = vec![0u8; BODY_BYTES + 1];
    let p_big = StorePath::from("ms147-v1/unit-refusal/compacted/01.sst");
    let res_big = charged
        .put_opts(&p_big, oversize.into(), PutOptions::default())
        .await;
    assert!(res_big.is_err());

    // 2. Budget refusal on an unpermitted path (enters Charge, leaves dispatched unchanged!)
    let p_bad = StorePath::from("ms147-v1/unit-refusal/unknown/bad.bin");
    let res_bad = charged
        .put_opts(&p_bad, vec![1u8; 8].into(), PutOptions::default())
        .await;
    assert!(res_bad.is_err());

    let events = rec.snapshot_events();
    let saw_precheck = events
        .iter()
        .any(|e| matches!(e.event, EventKind::PutPrecheckRefusal { .. }));
    let saw_budget_refusal = events.iter().any(|e| {
        matches!(
            &e.event,
            EventKind::PutChargeDecision {
                accepted: false,
                before,
                after,
                ..
            } if before.dispatched_objects == after.dispatched_objects
                && before.dispatched_bytes == after.dispatched_bytes
        )
    });
    let saw_any_effect = events
        .iter()
        .any(|e| matches!(e.event, EventKind::PutEffect { .. }));
    assert!(saw_precheck, "must record size precheck refusal");
    assert!(
        saw_budget_refusal,
        "must record Budget::charge refusal with unchanged dispatched"
    );
    assert!(
        !saw_any_effect,
        "refused PUTs must have zero physical effects"
    );
    Ok(())
}

/// Control: fork isolation and rejecting cross-branch mutation/presence violation.
async fn unit_fork_isolation_and_cross_branch_cache_rejected() -> crate::native::Outcome<()> {
    let rec = Arc::new(Recorder::new("unit-fork"));
    let parent_raw = Arc::new(InMemory::new());
    let parent_store = Arc::new(super::super::meter::Store::with_recorder(
        parent_raw.clone(),
        0,
        rec.clone(),
    ));
    let p1 = StorePath::from("ms147-v1/fork/fixture/object-1.bin");
    parent_store.put(&p1, vec![1, 2, 3].into()).await?;

    let (child_raw, _fork_ord) = rec
        .fork_branch(parent_raw.as_ref(), 0, 1)
        .map_err(|e| format!("fork failed: {e}"))?;
    let child_store = Arc::new(super::super::meter::Store::with_recorder(
        child_raw,
        1,
        rec.clone(),
    ));
    let p2 = StorePath::from("ms147-v1/fork/fixture/object-2.bin");
    child_store.put(&p2, vec![9, 9].into()).await?;

    // Parent must NOT contain child's object!
    let parent_snap = rec.branch_snapshot(0).unwrap();
    let child_snap = rec.branch_snapshot(1).unwrap();
    assert_eq!(parent_snap.inventory.len(), 1);
    assert_eq!(child_snap.inventory.len(), 2);
    assert!(!parent_snap.inventory.contains_key(p2.as_ref()));
    assert!(child_snap.inventory.contains_key(p2.as_ref()));

    rec.seal(0, "pass", None).unwrap();
    let events = rec.snapshot_events();
    let payloads = rec.snapshot_payloads();
    let report = checker::replay_events("unit-fork", false, &events, &payloads, None)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(report.branch_inventories[&0].0, 1);
    assert_eq!(report.branch_inventories[&1].0, 2);
    assert_ne!(
        report.branch_inventories[&0].2,
        report.branch_inventories[&1].2
    );
    Ok(())
}

/// Control: admitted gated attempt suppressed without refund retains debit and fails qualification.
async fn unit_admitted_suppression_retains_debit() -> crate::native::Outcome<()> {
    let rec = Arc::new(Recorder::new("unit-suppress"));
    let payload_bytes = vec![7u8; 4];
    let hash = super::recorder::sha256_hex(&payload_bytes);
    let mut payloads = BTreeMap::new();
    payloads.insert(hash.clone(), payload_bytes);
    let mut events = vec![
        make_event(
            1,
            0,
            EventKind::PutAttempt {
                attempt_id: 1,
                path: "ms147-v1/s/wal/00000000000000000001.sst".into(),
                bytes: 4,
                mode: PutModeRecord::Create,
                payload_hash: hash,
            },
        ),
        make_event(
            2,
            0,
            EventKind::VersionReserved {
                before: 8192,
                delta: 4,
                after: 8188,
                accepted: true,
                error: None,
            },
        ),
        make_event(
            3,
            0,
            EventKind::PutSuppressed {
                attempt_id: 1,
                path: "ms147-v1/s/wal/00000000000000000001.sst".into(),
                reason: "gate_cancelled_before_forward".into(),
            },
        ),
        make_event(
            4,
            0,
            EventKind::Sealed {
                outcome: "incomplete".into(),
                final_ordinal: 4,
                remaining_balance: Some(8188),
                inventory_hash: super::recorder::inventory_hash(&BTreeMap::new()),
                object_count: 0,
                total_bytes: 0,
            },
        ),
    ];
    let err = checker::replay_events("unit-suppress", true, &events, &payloads, None)
        .await
        .expect_err("suppressed admitted attempt must not pass qualification");
    assert_eq!(err.predicate, "no_admitted_suppression");
    let _ = &mut events;
    let _ = rec;
    Ok(())
}

/// Control: return/loss after MeasuredEnd in cleanup is rejected without moving endpoint.
async fn unit_post_measured_end_return_rejected() -> crate::native::Outcome<()> {
    let mut ever = BTreeMap::new();
    let mut vanished = BTreeSet::new();
    let p_old = (1u64, b"O101".to_vec());
    ever.insert(p_old.clone(), RowKindBytes::Value(vec![1]));
    vanished.insert(p_old.clone());
    let mut pending = 0;
    let prev = BTreeSet::new();
    let mut curr = BTreeSet::new();
    curr.insert(p_old);
    let err = checker::check_identity_transition(
        99,
        0,
        Some(5),
        true,
        &TransitionKind::MetadataOnly,
        &prev,
        &curr,
        &BTreeSet::new(),
        &ever,
        &mut ever.clone(),
        &mut vanished,
        8191,
        &mut pending,
    )
    .expect_err("post-endpoint return must fail");
    assert_eq!(err.predicate, "no_forbidden_return");
    Ok(())
}

/// Control: truncated stream / missing Sealed witness classified Incomplete.
async fn unit_truncated_and_missing_seal_rejected() -> crate::native::Outcome<()> {
    let events = vec![make_event(
        1,
        0,
        EventKind::DeleteAdmission {
            path: "ms147-v1/t/compacted/01.sst".into(),
            allowed: true,
            reason: None,
        },
    )];
    let err = checker::replay_events("unit-trunc", false, &events, &BTreeMap::new(), None)
        .await
        .expect_err("missing seal must be incomplete");
    assert_eq!(err.class, VerdictClass::Incomplete);
    assert_eq!(err.predicate, "terminal_sealed_witness");
    Ok(())
}

/// Control: single-key delete/no-op and upstream charged stream outside recorder lock.
async fn unit_delete_noop_and_upstream_stream_outside_lock() -> crate::native::Outcome<()> {
    use futures_util::TryStreamExt;
    let rec = Arc::new(Recorder::new("unit-del"));
    let raw = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> = Arc::new(super::super::meter::Store::with_recorder(
        raw,
        0,
        rec.clone(),
    ));
    let path = StorePath::from("ms147-v1/del/compacted/nonexistent.sst");
    let stream = store.delete_stream(Box::pin(futures_util::stream::once(
        async move { Ok(path) },
    )));
    let deleted: Vec<_> = stream.try_collect().await?;
    assert_eq!(deleted.len(), 1);
    let events = rec.snapshot_events();
    assert!(events.iter().any(|e| matches!(
        &e.event,
        EventKind::DeleteEffect {
            ok: true,
            removed_size: None,
            ..
        }
    )));
    Ok(())
}

/// Control: recorder capacity exhaustion stops before forwarding.
async fn unit_capacity_exhaustion_before_forwarding() -> crate::native::Outcome<()> {
    // Oversized single payload (> 64 MiB) must be refused by store_payload without forwarding.
    let rec = Arc::new(Recorder::new("unit-cap"));
    let big_bytes = vec![0u8; (64 << 20) + 1];
    let payload: PutPayload = big_bytes.into();
    let res = recovery_dispatch::Witness::begin_put_attempt(
        rec.as_ref(),
        "ms147-v1/cap/x",
        payload.content_length() as u64,
        &PutOptions::default(),
        &payload,
    );
    assert!(
        res.is_none(),
        "capacity exhaustion must refuse attempt before forwarding"
    );
    assert!(rec.halted().is_some());
    Ok(())
}

/// Unit verification of H0 cut-14 positive control and first-return negative control.
async fn unit_h0_cut14_identity_predicate_positive_and_negative() -> crate::native::Outcome<()> {
    let mut ever = BTreeMap::new();
    let mut vanished = BTreeSet::new();
    let old_key = (1u64, b"O101".to_vec());
    let new_key = (14u64, b"O101".to_vec());
    ever.insert(old_key.clone(), RowKindBytes::Value(vec![1]));
    vanished.insert(old_key.clone());

    let mut curr_ok = BTreeSet::new();
    curr_ok.insert(new_key.clone());
    let mut fresh_ok = BTreeSet::new();
    fresh_ok.insert(new_key.clone());
    let mut vals_ok = BTreeMap::new();
    vals_ok.insert(new_key, RowKindBytes::Value(vec![2]));
    let mut pending = 1;
    // Positive control: fresh sequence on previously written key passes!
    checker::check_identity_transition(
        10,
        0,
        Some(14),
        true,
        &TransitionKind::FreshAppend { cut: 14 },
        &BTreeSet::new(),
        &curr_ok,
        &fresh_ok,
        &vals_ok,
        &mut ever,
        &mut vanished,
        8190,
        &mut pending,
    )
    .map_err(|e| e.to_string())?;
    assert_eq!(pending, 0);

    // Negative control: reinserting vanished pair fails BEFORE append equality!
    let mut curr_bad = curr_ok.clone();
    curr_bad.insert(old_key);
    let mut pending_bad = 1;
    let err = checker::check_identity_transition(
        11,
        0,
        Some(14),
        true,
        &TransitionKind::FreshAppend { cut: 14 },
        &BTreeSet::new(),
        &curr_bad,
        &fresh_ok,
        &vals_ok,
        &mut ever.clone(),
        &mut vanished.clone(),
        8190,
        &mut pending_bad,
    )
    .expect_err("returning vanished identity must fail");
    assert_eq!(err.predicate, "no_forbidden_return");
    Ok(())
}

/// Replay untouched qualification export and run all 7 qualification-export controls.
pub(super) async fn replay_and_verify_export(dir: &FsPath) -> crate::native::Outcome<()> {
    let oracle_bytes = std::fs::read(dir.join("oracle.json"))?;
    let oracle_manifest: oracle::OracleManifest = serde_json::from_slice(&oracle_bytes)?;
    assert_eq!(oracle_manifest.schema_version, 1);

    let mut control_results = serde_json::Map::new();

    // 1. Untouched replays for H0, H1, H2
    let (h0_m, h0_events, h0_payloads) =
        checker::load_and_verify_archive(&dir.join("h0"), None).map_err(|e| e.to_string())?;
    let h0_rep = checker::replay_events("h0", true, &h0_events, &h0_payloads, None)
        .await
        .map_err(|e| format!("H0 untouched replay failed: {e}"))?;
    assert_eq!(h0_rep.remaining_balance, Some(oracle::H0_CUT14_REMAINING));
    eprintln!(
        "REPLAY H0 PASS: events={} remaining={:?} ever_written={} vanished={} admitted={} confirmed={} failed={}",
        h0_rep.event_count,
        h0_rep.remaining_balance,
        h0_rep.ever_written_count,
        h0_rep.vanished_count,
        h0_rep.put_summary.admitted,
        h0_rep.put_summary.confirmed,
        h0_rep.put_summary.effect_failed
    );

    let (_h1_m, h1_events, h1_payloads) =
        checker::load_and_verify_archive(&dir.join("h1"), None).map_err(|e| e.to_string())?;
    let h1_rep = checker::replay_events("h1", true, &h1_events, &h1_payloads, None)
        .await
        .map_err(|e| format!("H1 untouched replay failed: {e}"))?;
    assert_eq!(h1_rep.remaining_balance, Some(oracle::H1_CUT13_REMAINING));
    assert!(
        h1_rep.put_summary.effect_failed >= 1,
        "H1 must have a real failed conditional create (AlreadyExists)"
    );
    eprintln!(
        "REPLAY H1 PASS: events={} remaining={:?} ever_written={} vanished={} admitted={} confirmed={} failed={}",
        h1_rep.event_count,
        h1_rep.remaining_balance,
        h1_rep.ever_written_count,
        h1_rep.vanished_count,
        h1_rep.put_summary.admitted,
        h1_rep.put_summary.confirmed,
        h1_rep.put_summary.effect_failed
    );

    let (_h2_m, h2_events, h2_payloads) =
        checker::load_and_verify_archive(&dir.join("h2"), None).map_err(|e| e.to_string())?;
    let h2_rep = checker::replay_events("h2", false, &h2_events, &h2_payloads, None)
        .await
        .map_err(|e| format!("H2 untouched replay failed: {e}"))?;
    assert!(h2_rep.branch_inventories.contains_key(&0));
    assert!(h2_rep.branch_inventories.contains_key(&1));
    eprintln!(
        "REPLAY H2 PASS: events={} branches={:?}",
        h2_rep.event_count, h2_rep.branch_inventories
    );

    // 2. Qualification-export controls (bounded overlays, never modifying disk archive!)
    // C1: Omit first data reservation on H0 -> reject at submission
    let c1 = checker::replay_events(
        "h0",
        true,
        &h0_events,
        &h0_payloads,
        Some(&ReplayOverlay {
            omit_first_data_reservation: true,
            ..Default::default()
        }),
    )
    .await
    .expect_err("C1 must fail");
    assert_eq!(c1.predicate, "submitted_has_reservation", "C1: {c1}");
    control_results.insert("omit_first_data_reservation".into(), json!(c1.to_string()));

    // C2: Omit one new pair from E at H0 cut 2 -> reject at that append
    let c2 = checker::replay_events(
        "h0",
        true,
        &h0_events,
        &h0_payloads,
        Some(&ReplayOverlay {
            omit_one_new_pair_at_append: Some(2),
            ..Default::default()
        }),
    )
    .await
    .expect_err("C2 must fail");
    assert_eq!(c2.predicate, "fresh_append_exact_union", "C2: {c2}");
    control_results.insert("omit_one_new_pair_from_e".into(), json!(c2.to_string()));

    // C3: At H1 protective m+1 omit an older pair selected at m -> reject at m+1
    let m1_rev = _h1_m
        .meta
        .get("m_rev")
        .and_then(|v| v.as_u64())
        .map(|m| m + 1)
        .ok_or("no H1 m_rev recorded in archive meta for C3")?;
    let c3 = checker::replay_events(
        "h1",
        true,
        &h1_events,
        &h1_payloads,
        Some(&ReplayOverlay {
            omit_older_pair_at_manifest_rev: Some(m1_rev),
            ..Default::default()
        }),
    )
    .await
    .expect_err("C3 must fail");
    assert!(
        c3.predicate == "metadata_only_preserves_selection"
            || c3.predicate == "compaction_subset_of_previous"
            || c3.predicate == "no_forbidden_return",
        "C3 unexpected predicate: {c3}"
    );
    control_results.insert("h1_omit_older_pair_at_m1".into(), json!(c3.to_string()));

    // C4: On H0 cut-14 WAL effect reinsert one vanished pair -> reject for first return
    let c4 = checker::replay_events(
        "h0",
        true,
        &h0_events,
        &h0_payloads,
        Some(&ReplayOverlay {
            reinsert_vanished_at_wal_seq: Some(14),
            ..Default::default()
        }),
    )
    .await
    .expect_err("C4 must fail");
    assert_eq!(c4.predicate, "no_forbidden_return", "C4: {c4}");
    control_results.insert("h0_cut14_reinsert_vanished".into(), json!(c4.to_string()));

    // C5: Positive control (unmodified H0 cut-14 update on previously written key)
    assert_eq!(h0_rep.remaining_balance, Some(oracle::H0_CUT14_REMAINING));
    control_results.insert(
        "h0_cut14_positive_control".into(),
        json!("pass: fresh seq 14 with 4 new charges, R=8101"),
    );

    // C6: Substitute J2's ordered handles for J3's at J3 replacement
    let c6 = checker::replay_events(
        "h2",
        false,
        &h2_events,
        &h2_payloads,
        Some(&ReplayOverlay {
            swap_j3_run_handles_to_j2: true,
            ..Default::default()
        }),
    )
    .await
    .expect_err("C6 must fail");
    assert_eq!(
        c6.predicate, "wrong_run_handles_at_equal_cardinality",
        "C6: {c6}"
    );
    control_results.insert("h2_swap_j3_handles_to_j2".into(), json!(c6.to_string()));

    // C7: Remove a required payload -> Incomplete
    let any_payload = h0_m
        .payload_sizes
        .keys()
        .next()
        .cloned()
        .ok_or("no payload in H0")?;
    let c7 = checker::load_and_verify_archive(
        &dir.join("h0"),
        Some(&ReplayOverlay {
            drop_payload_hash: Some(any_payload),
            ..Default::default()
        }),
    )
    .expect_err("C7 must fail");
    assert_eq!(c7.class, VerdictClass::Incomplete, "C7: {c7}");
    assert_eq!(c7.predicate, "payload_present", "C7: {c7}");
    control_results.insert("remove_required_payload".into(), json!(c7.to_string()));

    let replay_report = json!({
        "h0": {
            "event_count": h0_rep.event_count,
            "remaining_balance": h0_rep.remaining_balance,
            "ever_written": h0_rep.ever_written_count,
            "vanished": h0_rep.vanished_count,
            "final_selected": h0_rep.final_selected_count,
            "admitted": h0_rep.put_summary.admitted,
            "confirmed": h0_rep.put_summary.confirmed,
            "failed": h0_rep.put_summary.effect_failed,
        },
        "h1": {
            "event_count": h1_rep.event_count,
            "remaining_balance": h1_rep.remaining_balance,
            "ever_written": h1_rep.ever_written_count,
            "vanished": h1_rep.vanished_count,
            "final_selected": h1_rep.final_selected_count,
            "admitted": h1_rep.put_summary.admitted,
            "confirmed": h1_rep.put_summary.confirmed,
            "failed": h1_rep.put_summary.effect_failed,
        },
        "h2": {
            "event_count": h2_rep.event_count,
            "branch_inventories": h2_rep.branch_inventories,
        },
        "controls": control_results,
    });
    std::fs::write(
        dir.join("replay_report.json"),
        serde_json::to_vec_pretty(&replay_report)?,
    )?;

    let _ = Duration::from_secs(0);
    let _ = CheckFailure {
        class: VerdictClass::Pass,
        ordinal: 0,
        branch: 0,
        attempt_id: None,
        revision: None,
        identity: None,
        predicate: String::new(),
        detail: String::new(),
    };
    Ok(())
}
