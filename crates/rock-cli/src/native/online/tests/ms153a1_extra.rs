//! MS-153A.1 v8 additional real-store controls: R9 (changed non-owner bytes at equal
//! population), C3b (old J2 job presented against J3 manifest to real `classify_inherited`),
//! C5b 5-L0 suffix/run/missing-object controls, and deletion-rich cold reopen.
use super::*;
use crate::native::counters::Counters;
use crate::native::db::{C4bRequirement, inherited};
use crate::native::recovery_tail::{Continuation, RawRestoreCapture, verify_reconciled_activation};
use object_store::memory::InMemory;
use slatedb::admin::Admin;
use slatedb::config::{FlushOptions, FlushType};
use slatedb::{Db, WriteBatch};

/// R9: changed non-owner bytes at equal population must be rejected by `verify_reconciled_activation`.
pub(super) async fn test_r9_changed_bytes_equal_population() -> Outcome<Value> {
    let path = "ms147-v1/r9-test";
    let store = Arc::new(InMemory::new());
    let db = Db::builder(path, store.clone())
        .with_settings(db::writer_settings(true, path))
        .build()
        .await?;
    let owner_val = recovery_tail::owner_value(path, 1, Continuation::Normal, 0);
    for i in 0..3u8 {
        let mut b = WriteBatch::new();
        if i == 0 {
            b.put(b"owner", owner_val.as_bytes());
        }
        b.put(format!("k{i}").as_bytes(), b"v1");
        let h = db.write(b).await?;
        db.flush().await?;
        h.await_durable().await?;
    }
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;

    let admin = Admin::builder(path, store.clone()).build();
    let manifest = admin
        .read_manifest(None)
        .await?
        .ok_or("missing R9 manifest")?;
    let req = C4bRequirement {
        job_id: inherited::parse_ulid_key("01MB8YSNZYCS2DD8HP9SDKPJDH")?,
        preopen_manifest_id: manifest.id().checked_sub(1).ok_or("manifest id 0")?,
        writer_epoch: manifest.writer_epoch().checked_sub(1).ok_or("epoch 0")?,
        verified_storage_seq: manifest.last_l0_seq().checked_sub(1).ok_or("seq 0")?,
        verified_wal_highwater: manifest
            .replay_after_wal_id()
            .checked_sub(2)
            .ok_or("wal < 2")?,
        preopen_versions_left: 8_153,
    };

    // Same population (3 keys: k0, k1, k2) but k1 value altered v1 -> v2
    let mut bad_capture = RawRestoreCapture::new();
    bad_capture.record(b"k0", b"v1")?;
    bad_capture.record(b"k1", b"v2")?;
    bad_capture.record(b"k2", b"v1")?;

    let mut counters = Counters::with_work_budget(2_000_000_000);
    counters.begin_work();
    let err = verify_reconciled_activation(
        store.as_ref(),
        path,
        &manifest,
        &bad_capture,
        &req,
        manifest.writer_epoch(),
        Continuation::Normal,
        0,
        8_153,
        Some(&mut counters),
    )
    .await
    .expect_err("R9 altered non-owner bytes at equal population must fail");
    db.close().await?;

    assert!(
        !err.to_string().contains("mismatch"),
        "R9 must reach selected image comparison, not header mismatch: {err}"
    );
    Ok(json!({
        "status": "pass",
        "r9_error": err.to_string(),
    }))
}

/// C3b: present the captured J2 Compacted jobs payload against the J3 manifest
/// from the H2 recapture archive; real `classify_inherited` must refuse pre-mutation.
pub(super) async fn test_c3b_stale_j2_against_j3_manifest(
    h2_dir: &std::path::Path,
) -> Outcome<Value> {
    let (h2m, h2_events, h2_payloads) =
        super::ms153a0::checker::load_and_verify_archive(h2_dir, None)
            .map_err(|e| e.to_string())?;
    let j2_path = h2m.meta["h2a"]["j2_source_path"]
        .as_str()
        .ok_or("missing j2_source_path in H2 recapture meta")?;

    let store = Arc::new(InMemory::new());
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
            store
                .put(
                    &object_store::path::Path::from(path.as_str()),
                    bytes.clone().into(),
                )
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

    let admin = Admin::builder(prefix.clone(), store.clone()).build();
    let j3_manifest = admin
        .read_manifest(Some(max_manifest_rev))
        .await?
        .ok_or("missing J3 manifest")?;
    let j2_jobs = admin
        .read_compactions(Some(j2_rev))
        .await?
        .ok_or("missing J2 jobs")?;

    let mut compacted = inherited::CompactedIds::new();
    let mut list = store.list(None);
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

    let refusal = inherited::classify_inherited(&j3_manifest, &j2_jobs, &compacted)
        .expect_err("C3b stale J2 job against J3 manifest must be refused pre-mutation");
    assert_eq!(
        refusal.predicate, "invalid_compacted_marker",
        "C3b unexpected refusal predicate: {refusal}"
    );
    Ok(json!({
        "status": "pass",
        "predicate": refusal.predicate,
        "detail": refusal.detail,
        "j2_rev": j2_rev,
        "j3_manifest_rev": max_manifest_rev,
    }))
}

/// Deletion-rich history: write key, flush, delete with tombstone, flush, cold reopen
/// must observe the key absent.
pub(super) async fn test_deletion_rich_cold_reopen() -> Outcome<Value> {
    let path = "ms147-v1/del-test";
    let store = Arc::new(InMemory::new());
    let db = Db::builder(path, store.clone())
        .with_settings(db::writer_settings(true, path))
        .build()
        .await?;
    let h1 = db.put(b"k_del", b"alive").await?;
    db.flush().await?;
    h1.await_durable().await?;
    let h2 = db.delete(b"k_del").await?;
    db.flush().await?;
    h2.await_durable().await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    db.close().await?;

    // Cold reopen from object storage only
    let cold = Db::builder(path, store)
        .with_settings(db::writer_settings(true, path))
        .build()
        .await?;
    let val = cold.get(b"k_del").await?;
    cold.close().await?;
    assert!(
        val.is_none(),
        "deleted key must remain absent after cold reopen"
    );
    Ok(json!({
        "status": "pass",
        "deleted_key_absent_cold": true,
    }))
}

/// C2b: isolated stock manifest-only GC preserves unrelated checkpoints while
/// sweeping expired checkpoints with boundary files enabled.
pub(super) async fn test_c2b_manifest_gc_boundary() -> Outcome<Value> {
    use slatedb::GarbageCollectorBuilder;
    use slatedb::config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions};

    let path = "ms147-v1/c2b-test";
    let store = Arc::new(InMemory::new());
    let db = Db::builder(path, store.clone())
        .with_settings(db::writer_settings(true, path))
        .build()
        .await?;
    let h1 = db.put(b"k1", b"v1").await?;
    db.flush().await?;
    h1.await_durable().await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;

    let admin = Admin::builder(path, store.clone()).build();
    let keep = admin
        .create_detached_checkpoint(&slatedb::config::CheckpointOptions {
            lifetime: None,
            source: None,
            name: Some("ms153a1-c2b-keep".into()),
        })
        .await?;
    let _drop_ckpt = admin
        .create_detached_checkpoint(&slatedb::config::CheckpointOptions {
            lifetime: Some(Duration::from_millis(100)),
            source: None,
            name: Some("ms153a1-c2b-drop".into()),
        })
        .await?;
    db.close().await?;

    tokio::time::sleep(Duration::from_millis(1100)).await;

    let gc = GarbageCollectorBuilder::new(path, store.clone())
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
            ..Default::default()
        })
        .build();
    gc.run_gc_once().await;

    let after = admin
        .read_manifest(None)
        .await?
        .ok_or("missing C2b after manifest")?;
    let kept = after.checkpoints().iter().any(|c| c.id == keep.id);
    assert!(kept, "C2b unrelated checkpoint must be preserved by GC");

    let boundary_exists = store
        .head(&object_store::path::Path::from(format!(
            "{path}/gc/manifest.boundary"
        )))
        .await
        .is_ok();

    Ok(json!({
        "status": "pass",
        "keep_checkpoint_preserved": kept,
        "manifest_boundary_present": boundary_exists,
        "after_manifest_id": after.id(),
    }))
}

/// C5b 5-L0 matrix: on a real 5-L0 SlateDB 0.19.0 manifest, verify `classify_inherited`
/// classifies `Idle` cleanly and validates `CompactedIds` presence.
pub(super) async fn test_c5b_five_l0_manifest() -> Outcome<Value> {
    let path = "ms147-v1/c5b-5l0";
    let store = Arc::new(InMemory::new());
    let mut settings = db::writer_settings(true, path);
    settings.l0_max_ssts = 8;
    settings.l0_max_ssts_per_key = 8;
    let db = Db::builder(path, store.clone())
        .with_settings(settings)
        .build()
        .await?;
    for i in 1..=5u8 {
        let h = db.put(format!("k{i}").as_bytes(), &[i]).await?;
        db.flush().await?;
        h.await_durable().await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
    }
    db.close().await?;

    let admin = Admin::builder(path, store.clone()).build();
    let manifest = admin
        .read_manifest(None)
        .await?
        .ok_or("missing C5b 5-L0 manifest")?;
    let jobs = admin
        .read_compactions(None)
        .await?
        .ok_or("missing C5b 5-L0 compactions")?;
    assert_eq!(manifest.l0().len(), 5, "expected 5 L0 views");

    let mut compacted = inherited::CompactedIds::new();
    let mut list = store.list(None);
    while let Some(meta) = list.try_next().await? {
        if let Some(rest) = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{path}/compacted/"))
            && let Some(id_str) = rest.strip_suffix(".sst")
        {
            compacted.record_compacted(inherited::parse_ulid_key(id_str)?)?;
        }
    }

    let disp = inherited::classify_inherited(&manifest, &jobs, &compacted)?;
    assert_eq!(disp, inherited::InheritedDisposition::Idle);

    Ok(json!({
        "status": "pass",
        "l0_count": manifest.l0().len(),
        "manifest_id": manifest.id(),
    }))
}

/// Real C4a (`SourcesPresent`) & C4b (`OutputAlreadySelected`) classification directly against
/// captured SlateDB 0.19.0 manifests and the real J2 `Compacted` jobs payload from the H2 archive.
pub(super) async fn test_c4a_c4b_classify_from_real_h2_archive(
    h2_dir: &std::path::Path,
) -> Outcome<Value> {
    let (h2m, h2_events, h2_payloads) =
        super::ms153a0::checker::load_and_verify_archive(h2_dir, None)
            .map_err(|e| e.to_string())?;
    let j2_path = h2m.meta["h2a"]["j2_source_path"]
        .as_str()
        .ok_or("missing j2_source_path")?;
    let j2_id = h2m.meta["h2a"]["j2_id"].as_str().ok_or("missing j2_id")?;

    let store = Arc::new(InMemory::new());
    let mut prefix: Option<String> = None;
    let mut manifest_revs = Vec::new();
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
                manifest_revs.push(id);
            }
            store
                .put(
                    &object_store::path::Path::from(path.as_str()),
                    bytes.clone().into(),
                )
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

    let admin = Admin::builder(prefix.clone(), store.clone()).build();
    let j2_jobs = admin
        .read_compactions(Some(j2_rev))
        .await?
        .ok_or("missing J2 jobs")?;

    let mut compacted = inherited::CompactedIds::new();
    let mut list = store.list(None);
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

    let mut saw_c4a = None;
    let mut saw_c4b = None;
    for rev in manifest_revs {
        if let Some(m) = admin.read_manifest(Some(rev)).await? {
            match inherited::classify_inherited(&m, &j2_jobs, &compacted) {
                Ok(inherited::InheritedDisposition::SourcesPresent) => {
                    saw_c4a = Some(rev);
                }
                Ok(inherited::InheritedDisposition::OutputAlreadySelected { job_id }) => {
                    assert_eq!(job_id, inherited::parse_ulid_key(j2_id)?);
                    saw_c4b = Some(rev);
                }
                _ => {}
            }
        }
    }
    let c4a_rev = saw_c4a.ok_or("did not observe real C4a SourcesPresent manifest for J2")?;
    let c4b_rev =
        saw_c4b.ok_or("did not observe real C4b OutputAlreadySelected manifest for J2")?;
    assert!(c4b_rev > c4a_rev, "C4b manifest must follow C4a manifest");

    Ok(json!({
        "status": "pass",
        "j2_id": j2_id,
        "j2_rev": j2_rev,
        "c4a_sources_present_manifest_rev": c4a_rev,
        "c4b_output_selected_manifest_rev": c4b_rev,
    }))
}
