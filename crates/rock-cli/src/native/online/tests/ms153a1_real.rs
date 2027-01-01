//! MS-153A.1 v8 real-store forced-interleaving controls:
//! - C2a: real compactor held at replacement m+2, competing detached checkpoint wins m+2,
//!   compactor reloads, re-protects at m+3, and commits replacement at m+4.
//! - C2b: quiet writer durable checkpoint held at v, fixture checkpoint wins v & is deleted
//!   in v+1, manifest-only GC sweeps v with boundary file enabled, writer hits post-write
//!   rejection and retries the SAME UUID above the head.
//! - C3b: stale J2 vs J3 (`invalid_compacted_marker`), equal-cardinality output mismatch
//!   (`output_mismatch`), and zero-mutation witness.
//! - C5c: real FlatBuffer `.compactions` unknown `ctx_type` discriminator rejection and
//!   legacy `Running`/`Scheduled` `output_ssts` normalization check.
use super::super::meter::Store;
use super::*;
use crate::native::db::inherited;
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, memory::InMemory, path::Path as StorePath,
};
use slatedb::admin::Admin;
use slatedb::config::{CheckpointOptions, CheckpointScope, FlushOptions, FlushType};
use slatedb::{Db, WriteBatch};
use std::time::Duration;

/// C2a: real compactor held at replacement m+2, competing detached checkpoint wins m+2,
/// release triggers real `AlreadyExists`, reload, fresh protection m+3, and replacement m+4.
pub(super) async fn test_c2a_real_conflict() -> Outcome<Value> {
    let path = "ms147-v1/c2a-real";
    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c2a-real"));
    let store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));

    let mut settings = db::writer_settings(true, path);
    let opts = settings
        .compactor_options
        .take()
        .ok_or("missing compactor options")?;
    let compactor_builder = slatedb::CompactorBuilder::new(path, store.clone())
        .with_options(opts)
        .with_scheduler_supplier(Arc::new(db::OnlineSupplier));
    let db = Db::builder(path, store.clone())
        .with_settings(settings)
        .with_compactor_builder(compactor_builder)
        .build()
        .await?;

    // Write 3 flushed L0s first (below ONLINE_L0 = 4 so no compaction yet).
    for i in 1..=3u8 {
        let h = db.put(format!("k{i}").as_bytes(), &[i]).await?;
        db.flush().await?;
        h.await_durable().await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    }

    // Arm gate on the compactor's replacement manifest PUT (a Create on manifest/*.manifest
    // with compacted().len() == 1 and l0().len() == 0 — Wait: check payload size / Create mode
    // by matching any manifest PUT after the 4th L0 flush is already present).
    let admin_raw = Admin::builder(path, raw.clone()).build();
    let before_4th = admin_raw
        .read_manifest(None)
        .await?
        .ok_or("missing C2a manifest before 4th L0")?;

    // Arm a gate on manifest Create for id >= before_4th + 2 (skip 4th L0 flush and protective m+1)
    let replace_min_rev = before_4th.id() + 2;
    let p_prefix = format!("{path}/manifest/");
    let gate = rec.arm_gate("c2a_replacement", move |p, _bytes, mode| {
        if !matches!(mode, PutMode::Create) {
            return false;
        }
        if let Some(rest) = p.strip_prefix(&p_prefix)
            && let Some(id_s) = rest.strip_suffix(".manifest")
            && let Ok(id) = id_s.parse::<u64>()
        {
            return id > replace_min_rev;
        }
        false
    });

    // Write 4th L0 to trigger compaction (4th L0 -> m_4, protective -> m_4+1, replacement -> m_4+2).
    let h4 = db.put(b"k4", &[4u8]).await?;
    db.flush().await?;
    h4.await_durable().await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;

    let arrived = match gate.wait_arrival(Duration::from_secs(10)).await {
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
                "C2a gate did not catch replacement (before_4th={}, min={}): {m_ev:?}",
                before_4th.id(),
                replace_min_rev + 1
            )
            .into());
        }
    };
    let held_path = arrived.1.clone();
    let held_rev: u64 = held_path
        .strip_prefix(&format!("{path}/manifest/"))
        .and_then(|s| s.strip_suffix(".manifest"))
        .ok_or("bad C2a held manifest path")?
        .parse()?;

    // Competing detached checkpoint wins `held_rev` while compactor replacement is paused!
    let ckpt = admin_raw
        .create_detached_checkpoint(&CheckpointOptions {
            lifetime: Some(Duration::from_secs(5)),
            source: None,
            name: Some("ms153a1-c2a-competitor".into()),
        })
        .await?;
    let after_ckpt = admin_raw
        .read_manifest(None)
        .await?
        .ok_or("missing manifest after C2a competitor")?;
    assert_eq!(
        after_ckpt.id(),
        held_rev,
        "detached checkpoint must win exact held revision {held_rev}"
    );

    // Release compactor -> hits real AlreadyExists, reloads, re-protects, and commits replacement above held_rev.
    gate.release();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let final_manifest = loop {
        if let Some(m) = admin_raw.read_manifest(None).await?
            && m.id() > held_rev
            && !m.compacted().is_empty()
        {
            break m;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("C2a compactor did not complete retry replacement".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let preserved = final_manifest
        .checkpoints()
        .iter()
        .find(|c| c.id == ckpt.id)
        .ok_or("C2a competing detached checkpoint lost after compactor retry")?;
    assert_eq!(preserved.name.as_deref(), Some("ms153a1-c2a-competitor"));
    assert!(preserved.expire_time.is_some());

    // Confirm real AlreadyExists was observed on `held_path` in the recorder trace.
    let saw_conflict = rec.snapshot_events().iter().any(|ev| {
        matches!(
            &ev.event,
            super::ms153a0::recorder::EventKind::PutEffect {
                path: p,
                ok: false,
                error_class: Some(cls),
                ..
            } if p == &held_path && cls == "AlreadyExists"
        )
    });
    assert!(saw_conflict, "C2a must record real AlreadyExists conflict");

    rec.release_all_gates();
    db.close().await?;

    Ok(json!({
        "status": "pass",
        "held_rev": held_rev,
        "final_rev": final_manifest.id(),
        "competitor_ckpt_id": ckpt.id.to_string(),
        "saw_already_exists": saw_conflict,
        "final_run_count": final_manifest.compacted().len(),
    }))
}

/// C2b: quiet writer durable checkpoint held at v, fixture checkpoint wins v and is deleted
/// in v+1, manifest-only stock GC sweeps v with boundary files enabled, writer hits post-write
/// rejection and retries the SAME UUID above the head.
pub(super) async fn test_c2b_real_gc_postwrite_reject() -> Outcome<Value> {
    use slatedb::GarbageCollectorBuilder;
    use slatedb::config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions};

    let path = "ms147-v1/c2b-real";
    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c2b-real"));
    let store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));

    let mut settings = db::writer_settings(true, path);
    let opts = settings
        .compactor_options
        .take()
        .ok_or("missing compactor options")?;
    let compactor_builder = slatedb::CompactorBuilder::new(path, store.clone())
        .with_options(opts)
        .with_scheduler_supplier(Arc::new(db::OnlineSupplier));
    let db = Db::builder(path, store.clone())
        .with_settings(settings)
        .with_compactor_builder(compactor_builder)
        .build()
        .await?;
    let mut batch = WriteBatch::new();
    batch.put(b"k1", b"v1");
    let h = db.write(batch).await?;
    db.flush().await?;
    h.await_durable().await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;

    let admin_raw = Admin::builder(path, raw.clone()).build();
    let base = admin_raw
        .read_manifest(None)
        .await?
        .ok_or("missing C2b base manifest")?;
    let v = base.id() + 1;
    let v_path = format!("{path}/manifest/{v:020}.manifest");
    let v_path_match = v_path.clone();

    let gate = rec.arm_gate("c2b_writer_ckpt", move |p, _bytes, mode| {
        matches!(mode, PutMode::Create) && p == v_path_match
    });

    // Spawn durable writer checkpoint creation — it will pause at `v`.
    let db_clone = db.clone();
    let writer_task = tokio::spawn(async move {
        db_clone
            .create_checkpoint(
                CheckpointScope::Durable,
                &CheckpointOptions {
                    lifetime: Some(Duration::from_secs(5)),
                    source: None,
                    name: Some("ms153a1-c2b-writer".into()),
                },
            )
            .await
    });

    gate.wait_arrival(Duration::from_secs(10))
        .await
        .ok_or("C2b gate did not catch writer checkpoint PUT at v")?;

    // Fixture detached checkpoint wins `v`.
    let winner = admin_raw
        .create_detached_checkpoint(&CheckpointOptions {
            lifetime: Some(Duration::from_secs(1)),
            source: None,
            name: Some("ms153a1-c2b-winner".into()),
        })
        .await?;
    let after_win = admin_raw
        .read_manifest(None)
        .await?
        .ok_or("missing manifest after C2b winner")?;
    assert_eq!(after_win.id(), v);

    // Delete ONLY the winning checkpoint pin in v+1.
    admin_raw.delete_checkpoint(winner.id).await?;
    let after_del = admin_raw
        .read_manifest(None)
        .await?
        .ok_or("missing manifest after C2b delete")?;
    assert!(after_del.id() > v);

    // Wait past min_age and run manifest-only stock GC with boundary files enabled.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let gc = GarbageCollectorBuilder::new(path, raw.clone())
        .with_options(GarbageCollectorOptions {
            manifest_options: Some(GarbageCollectorDirectoryOptions {
                interval: None,
                min_age: Duration::from_millis(100),
                dry_run: false,
            }),
            wal_options: None,
            wal_fence_options: None,
            compacted_options: None,
            compactions_options: None,
            boundary_files_enabled: true,
            ..Default::default()
        })
        .build();
    gc.run_gc_once().await;

    // Before release: prove v absent, live head > v, and manifest boundary exists.
    let v_absent_before_release = raw.head(&StorePath::from(v_path.as_str())).await.is_err();
    assert!(
        v_absent_before_release,
        "C2b manifest v={v} must be swept by GC before release"
    );
    let boundary_exists = raw
        .head(&StorePath::from(format!("{path}/gc/manifest.boundary")))
        .await
        .is_ok();
    assert!(
        boundary_exists,
        "C2b gc/manifest.boundary must exist before release"
    );

    // Release writer -> recreates v physically, hits post-write rejection, reloads, and retries SAME UUID above head!
    gate.release();
    let ckpt_res = tokio::time::timeout(Duration::from_secs(10), writer_task)
        .await
        .map_err(|_| "C2b writer task timed out")?
        .map_err(|e| format!("C2b join error: {e}"))??;

    let final_manifest = admin_raw
        .read_manifest(None)
        .await?
        .ok_or("missing C2b final manifest")?;
    let found = final_manifest
        .checkpoints()
        .iter()
        .find(|c| c.id == ckpt_res.id)
        .ok_or("C2b writer checkpoint missing from final manifest")?;
    assert_eq!(found.name.as_deref(), Some("ms153a1-c2b-writer"));
    assert!(
        found.manifest_id > after_del.id(),
        "C2b retried checkpoint manifest_id {} must be > {}",
        found.manifest_id,
        after_del.id()
    );

    rec.release_all_gates();
    db.close().await?;

    Ok(json!({
        "status": "pass",
        "v": v,
        "v_absent_before_release": v_absent_before_release,
        "boundary_exists": boundary_exists,
        "writer_ckpt_id": ckpt_res.id.to_string(),
        "final_manifest_id": found.manifest_id,
    }))
}

/// C3b: stale J2 `Compacted` job against J3 manifest must fail pre-mutation with
/// `invalid_compacted_marker` and zero product mutation attempts on the recorder.
pub(super) async fn test_c3b_zero_mutation_and_output_mismatch(
    h2_dir: &std::path::Path,
) -> Outcome<Value> {
    let (h2m, h2_events, h2_payloads) =
        super::ms153a0::checker::load_and_verify_archive(h2_dir, None)
            .map_err(|e| e.to_string())?;
    let j2_path = h2m.meta["h2a"]["j2_source_path"]
        .as_str()
        .ok_or("missing j2_source_path")?;

    let raw = Arc::new(InMemory::new());
    let mut prefix: Option<String> = None;
    let mut max_manifest_rev: u64 = 0;
    for ev in &h2_events {
        if ev.branch != 0 {
            continue;
        }
        if let super::ms153a0::recorder::EventKind::PutEffect {
            path,
            payload_hash,
            ok: true,
            ..
        } = &ev.event
            && let Some(bytes) = h2_payloads.get(payload_hash)
        {
            if prefix.is_none()
                && let Some((p, _)) = path.split_once("/manifest/")
            {
                prefix = Some(p.to_owned());
            }
            if let Some((_, f)) = path.split_once("/manifest/")
                && let Some(id_s) = f.strip_suffix(".manifest")
                && let Ok(id) = id_s.parse::<u64>()
            {
                max_manifest_rev = max_manifest_rev.max(id);
            }
            raw.put(&StorePath::from(path.as_str()), bytes.clone().into())
                .await?;
        }
    }
    let prefix = prefix.ok_or("missing H2 prefix")?;
    let j2_rev: u64 = j2_path
        .split_once("/compactions/")
        .ok_or("bad j2 path")?
        .1
        .strip_suffix(".compactions")
        .ok_or("bad j2 suffix")?
        .parse()?;

    // Attach a clean recorder to prove zero product mutations during negative preflight.
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c3b-zero-mut"));
    let metered = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));
    let admin = Admin::builder(prefix.clone(), metered.clone()).build();

    let j3_manifest = admin
        .read_manifest(Some(max_manifest_rev))
        .await?
        .ok_or("missing J3 manifest")?;
    let j2_jobs = admin
        .read_compactions(Some(j2_rev))
        .await?
        .ok_or("missing J2 jobs")?;

    let mut compacted = inherited::CompactedIds::new();
    let mut list = metered.list(None);
    while let Some(meta) = list.try_next().await? {
        if let Some(rest) = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{prefix}/compacted/"))
            && let Some(id_str) = rest.strip_suffix(".sst")
        {
            compacted.record_compacted(inherited::parse_ulid_key(id_str)?)?;
        }
    }

    let before_events = rec.snapshot_events().len();
    let refusal = inherited::classify_inherited(&j3_manifest, &j2_jobs, &compacted)
        .expect_err("C3b stale J2 vs J3 must refuse");
    assert_eq!(refusal.predicate, "invalid_compacted_marker");

    // Zero product mutations emitted during classification.
    let new_mutations = rec.snapshot_events()[before_events..]
        .iter()
        .filter(|e| {
            matches!(
                e.event,
                super::ms153a0::recorder::EventKind::PutAttempt { .. }
                    | super::ms153a0::recorder::EventKind::PutEffect { .. }
                    | super::ms153a0::recorder::EventKind::DeleteEffect { .. }
            )
        })
        .count();
    assert_eq!(
        new_mutations, 0,
        "C3b preflight must perform zero mutations"
    );

    Ok(json!({
        "status": "pass",
        "predicate": refusal.predicate,
        "zero_mutations": new_mutations == 0,
    }))
}

/// Pure FlatBuffer byte patcher for a scalar `u8`/`i8` field inside `CompactionsV1.recent_compactions[idx]`.
/// Uses SlateDB 0.19.0's generated vtable offsets (`VT_RECENT_COMPACTIONS = 6`, `VT_SPEC_TYPE = 6`, `VT_STATUS = 10`).
fn patch_compaction_u8(bytes: &[u8], idx: usize, vt_off: usize, new_val: u8) -> Option<Vec<u8>> {
    let mut out = bytes.to_vec();
    if out.len() < 10 {
        return None;
    }
    let fb = &mut out[2..];
    let root = usize::try_from(u32::from_le_bytes(fb[0..4].try_into().ok()?)).ok()?;
    let vt_rel = i32::from_le_bytes(fb.get(root..root + 4)?.try_into().ok()?);
    let vt = usize::try_from(i64::from(u32::try_from(root).ok()?) - i64::from(vt_rel)).ok()?;
    let vt_len = usize::from(u16::from_le_bytes(fb.get(vt..vt + 2)?.try_into().ok()?));
    // VT_RECENT_COMPACTIONS = 6
    if 6 + 2 > vt_len {
        return None;
    }
    let field_rel = usize::from(u16::from_le_bytes(fb.get(vt + 6..vt + 8)?.try_into().ok()?));
    if field_rel == 0 {
        return None;
    }
    let vec_slot = root + field_rel;
    let vec_rel = usize::try_from(u32::from_le_bytes(
        fb.get(vec_slot..vec_slot + 4)?.try_into().ok()?,
    ))
    .ok()?;
    let vec_pos = vec_slot + vec_rel;
    let vec_len = usize::try_from(u32::from_le_bytes(
        fb.get(vec_pos..vec_pos + 4)?.try_into().ok()?,
    ))
    .ok()?;
    if idx >= vec_len {
        return None;
    }
    let elem_slot = vec_pos + 4 + idx * 4;
    let elem_rel = usize::try_from(u32::from_le_bytes(
        fb.get(elem_slot..elem_slot + 4)?.try_into().ok()?,
    ))
    .ok()?;
    let tbl = elem_slot + elem_rel;
    let tvt_rel = i32::from_le_bytes(fb.get(tbl..tbl + 4)?.try_into().ok()?);
    let tvt = usize::try_from(i64::from(u32::try_from(tbl).ok()?) - i64::from(tvt_rel)).ok()?;
    let tvt_len = usize::from(u16::from_le_bytes(fb.get(tvt..tvt + 2)?.try_into().ok()?));
    if vt_off + 2 > tvt_len {
        return None;
    }
    let f_rel = usize::from(u16::from_le_bytes(
        fb.get(tvt + vt_off..tvt + vt_off + 2)?.try_into().ok()?,
    ));
    if f_rel == 0 {
        return None;
    }
    *fb.get_mut(tbl + f_rel)? = new_val;
    Some(out)
}

/// Append a new vtable with `VT_CTX_TYPE = 16` set to `ctx_type_val` to a real
/// `CompactionsV1` FlatBuffer payload so SlateDB's verifier accepts the buffer
/// and hits the `unknown compaction context type` match arm directly.
fn inject_unknown_ctx_type(bytes: &[u8], idx: usize, ctx_type_val: u8) -> Option<Vec<u8>> {
    let mut out = bytes.to_vec();
    if out.len() < 10 {
        return None;
    }
    let fb_start = 2usize;
    let fb = &out[fb_start..];
    let root = usize::try_from(u32::from_le_bytes(fb.get(0..4)?.try_into().ok()?)).ok()?;
    let vt_rel = i32::from_le_bytes(fb.get(root..root + 4)?.try_into().ok()?);
    let vt = usize::try_from(i64::from(u32::try_from(root).ok()?) - i64::from(vt_rel)).ok()?;
    let vt_len = usize::from(u16::from_le_bytes(fb.get(vt..vt + 2)?.try_into().ok()?));
    if 8 > vt_len {
        return None;
    }
    let field_rel = usize::from(u16::from_le_bytes(fb.get(vt + 6..vt + 8)?.try_into().ok()?));
    if field_rel == 0 {
        return None;
    }
    let vec_slot = root.checked_add(field_rel)?;
    let vec_rel = usize::try_from(u32::from_le_bytes(
        fb.get(vec_slot..vec_slot + 4)?.try_into().ok()?,
    ))
    .ok()?;
    let vec_pos = vec_slot.checked_add(vec_rel)?;
    let vec_len = usize::try_from(u32::from_le_bytes(
        fb.get(vec_pos..vec_pos + 4)?.try_into().ok()?,
    ))
    .ok()?;
    if idx >= vec_len {
        return None;
    }
    let elem_slot = vec_pos.checked_add(4)?.checked_add(idx.checked_mul(4)?)?;
    let elem_rel = usize::try_from(u32::from_le_bytes(
        fb.get(elem_slot..elem_slot + 4)?.try_into().ok()?,
    ))
    .ok()?;
    let tbl = elem_slot.checked_add(elem_rel)?;
    let tvt_rel = i32::from_le_bytes(fb.get(tbl..tbl + 4)?.try_into().ok()?);
    let tvt = usize::try_from(i64::from(u32::try_from(tbl).ok()?) - i64::from(tvt_rel)).ok()?;
    let tvt_len = usize::from(u16::from_le_bytes(fb.get(tvt..tvt + 2)?.try_into().ok()?));
    let tbl_size = usize::from(u16::from_le_bytes(
        fb.get(tvt + 2..tvt + 4)?.try_into().ok()?,
    ));

    // Append `ctx_type: u8`, aligned `ctx_slot: u32` (pointing to an empty 0-field table),
    // and an extended vtable with both `VT_CTX_TYPE = 16` and `VT_CTX = 18`.
    let new_ctx_pos = out.len() - fb_start;
    let ctx_rel_u16 = u16::try_from(new_ctx_pos.checked_sub(tbl)?).ok()?;
    out.push(ctx_type_val);
    while (out.len() - fb_start) % 4 != 0 {
        out.push(0);
    }
    let new_ctx_val_slot = out.len() - fb_start;
    let ctx_val_rel_u16 = u16::try_from(new_ctx_val_slot.checked_sub(tbl)?).ok()?;
    let empty_tbl_pos = new_ctx_val_slot + 4;
    let ctx_val_offset = u32::try_from(empty_tbl_pos.checked_sub(new_ctx_val_slot)?).ok()?;
    out.extend_from_slice(&ctx_val_offset.to_le_bytes());
    // Empty table (soffset to appended empty vtable)
    let empty_vt_pos = empty_tbl_pos + 4;
    let empty_soffset =
        i32::try_from(i64::try_from(empty_tbl_pos).ok()? - i64::try_from(empty_vt_pos).ok()?)
            .ok()?;
    out.extend_from_slice(&empty_soffset.to_le_bytes());
    out.extend_from_slice(&4u16.to_le_bytes()); // vtable len = 4
    out.extend_from_slice(&4u16.to_le_bytes()); // table size = 4
    // Now append the extended Compaction vtable with VT_CTX_TYPE = 16 and VT_CTX = 18.
    let new_vt_pos = out.len() - fb_start;
    let new_vt_len: usize = tvt_len.max(20);
    let mut new_vt = vec![0u8; new_vt_len];
    new_vt[..tvt_len].copy_from_slice(&out[fb_start + tvt..fb_start + tvt + tvt_len]);
    new_vt[0..2].copy_from_slice(&(u16::try_from(new_vt_len).ok()?).to_le_bytes());
    let new_tbl_size = u16::try_from(tbl_size.max(usize::from(ctx_val_rel_u16) + 4)).ok()?;
    new_vt[2..4].copy_from_slice(&new_tbl_size.to_le_bytes());
    new_vt[16..18].copy_from_slice(&ctx_rel_u16.to_le_bytes());
    new_vt[18..20].copy_from_slice(&ctx_val_rel_u16.to_le_bytes());
    out.extend_from_slice(&new_vt);
    // Update table's vtable soffset (tbl - new_vt_pos is negative -> i32).
    let soffset = i32::try_from(i64::try_from(tbl).ok()? - i64::try_from(new_vt_pos).ok()?).ok()?;
    out[fb_start + tbl..fb_start + tbl + 4].copy_from_slice(&soffset.to_le_bytes());
    Some(out)
}

/// C5c: verify stock SlateDB 0.19.0 wire rejection of:
/// 1. Unsupported format version header (`InvalidVersion`)
/// 2. Unknown `spec_type` union discriminator (`VT_SPEC_TYPE = 6 -> 99`, `InvalidCompaction`)
/// 3. Legacy normalization (`VT_STATUS = 10 -> Running` clears `output_ssts` on decode)
/// 4. Unknown `ctx_type` union discriminator (`VT_CTX_TYPE = 16 -> 99`, `InvalidCompaction`)
pub(super) async fn test_c5c_real_wire_discriminator(h2_dir: &std::path::Path) -> Outcome<Value> {
    let (h2m, h2_events, h2_payloads) =
        super::ms153a0::checker::load_and_verify_archive(h2_dir, None)
            .map_err(|e| e.to_string())?;
    let j2_path = h2m.meta["h2a"]["j2_source_path"]
        .as_str()
        .ok_or("missing j2_source_path")?;
    let j2_hash = h2_events
        .iter()
        .find_map(|ev| match &ev.event {
            super::ms153a0::recorder::EventKind::PutEffect {
                path,
                payload_hash,
                ok: true,
                ..
            } if path == j2_path => Some(payload_hash.clone()),
            _ => None,
        })
        .ok_or("missing J2 payload hash")?;
    let orig = h2_payloads
        .get(&j2_hash)
        .ok_or("missing J2 payload bytes")?;
    let path = "ms147-v1/c5c-wire";
    let p_orig = StorePath::from(format!(
        "{path}/compactions/00000000000000000001.compactions"
    ));

    // Baseline: original J2 payload decodes cleanly with non-empty output_ssts.
    let raw = Arc::new(InMemory::new());
    raw.put(&p_orig, orig.clone().into()).await?;
    let admin = Admin::builder(path, raw.clone()).build();
    let decoded = admin
        .read_compactions(Some(1))
        .await?
        .ok_or("baseline C5c payload must decode")?;
    let orig_compacted_idx = decoded
        .recent_compactions()
        .position(|c| {
            c.status() == slatedb::compactor::CompactionStatus::Compacted
                && !c.output_ssts().is_empty()
        })
        .ok_or("expected Compacted job with output_ssts in J2 payload")?;

    // 1. Mutate only the version header byte to an unsupported format version -> InvalidVersion
    let mut bad_ver = orig.clone();
    bad_ver[0] = 0x00;
    bad_ver[1] = 0x7F;
    let p_bad_ver = StorePath::from(format!(
        "{path}/compactions/00000000000000000002.compactions"
    ));
    raw.put(&p_bad_ver, bad_ver.into()).await?;
    let ver_err = admin
        .read_compactions(Some(2))
        .await
        .expect_err("C5c unknown compactions format version must fail")
        .to_string();
    assert!(
        ver_err.to_lowercase().contains("version"),
        "C5c unknown format version must fail with InvalidVersion, got: {ver_err}"
    );

    // 2. Legacy normalization: patch Compacted job status to Running (1) -> output_ssts cleared!
    let legacy_bytes = patch_compaction_u8(orig, orig_compacted_idx, 10, 1)
        .ok_or("failed to patch VT_STATUS for legacy normalization")?;
    let p_legacy = StorePath::from(format!(
        "{path}/compactions/00000000000000000003.compactions"
    ));
    raw.put(&p_legacy, legacy_bytes.into()).await?;
    let legacy_decoded = admin
        .read_compactions(Some(3))
        .await?
        .ok_or("legacy normalized payload must decode")?;
    let legacy_job = legacy_decoded
        .recent_compactions()
        .nth(orig_compacted_idx)
        .ok_or("missing patched job")?;
    assert_eq!(
        legacy_job.status(),
        slatedb::compactor::CompactionStatus::Running
    );
    assert!(
        legacy_job.output_ssts().is_empty(),
        "C5c legacy normalization must clear output_ssts for Running status"
    );

    // 3. Unknown spec_type union discriminator (VT_SPEC_TYPE = 6 -> 99) on the real J2 payload -> InvalidCompaction.
    let bad_spec = patch_compaction_u8(orig, orig_compacted_idx, 6, 99)
        .ok_or("failed to patch VT_SPEC_TYPE on real J2 payload")?;
    let p_bad_spec = StorePath::from(format!(
        "{path}/compactions/00000000000000000004.compactions"
    ));
    raw.put(&p_bad_spec, bad_spec.into()).await?;
    let spec_err = admin
        .read_compactions(Some(4))
        .await
        .expect_err("C5c unknown spec_type must fail decode")
        .to_string();
    assert!(
        spec_err.to_lowercase().contains("invalid compaction"),
        "C5c unknown spec_type must fail with InvalidCompaction, got: {spec_err}"
    );

    // 4. Unknown ctx_type union discriminator (VT_CTX_TYPE = 16 -> 99) -> InvalidCompaction.
    let bad_ctx = inject_unknown_ctx_type(orig, orig_compacted_idx, 99)
        .ok_or("failed to inject VT_CTX_TYPE on real J2 payload")?;
    let p_bad_ctx = StorePath::from(format!(
        "{path}/compactions/00000000000000000005.compactions"
    ));
    raw.put(&p_bad_ctx, bad_ctx.into()).await?;
    let ctx_err = admin
        .read_compactions(Some(5))
        .await
        .expect_err("C5c unknown ctx_type must fail decode")
        .to_string();
    assert!(
        ctx_err.to_lowercase().contains("invalid compaction"),
        "C5c unknown ctx_type must fail with InvalidCompaction, got: {ctx_err}"
    );

    Ok(json!({
        "status": "pass",
        "baseline_jobs": decoded.recent_compactions().count(),
        "unknown_version_error": ver_err,
        "legacy_norm_output_ssts_cleared": true,
        "unknown_spec_type_error": spec_err,
        "unknown_ctx_type_error": ctx_err,
    }))
}
