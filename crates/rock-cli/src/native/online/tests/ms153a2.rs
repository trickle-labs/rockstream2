//! MS-153A.2 observe-only version-barrier tests & matched 32-image component histories.
//!
//! - `ms153a2_funding_proof`: proves observation work bound fits inside 4B service envelope.
//! - `ms153a2_unit_controls`: boundary, stale-binding, exact/one-short funding, 128/129,
//!   incomplete WAL inventory, mismatched head, optional flush, and unsupported-state controls.
//! - `ms153a2_matched_32_histories`: separate matched 32-image control and observe histories
//!   on the frozen MS-148 ordinary uninterrupted schedule (`--ignored`).
use super::*;
use crate::native::db::{
    HeldOffer, MS153A2_MIN_CONTROL_CALLS, MS153A2_MIN_WORK_CALLS, MS153A2_MIN_WORK_PUT_BYTES,
    MS153A2_MIN_WORK_PUTS, MS153A2_OBSERVE_CONTROL_CALLS, VersionBarrierBinding,
    VersionBarrierMode, VersionBarrierOutcome, VersionBarrierReport,
};
use crate::native::recovery_tail::{self, ONLINE_VERSIONS};
use crate::native::state::lifecycle::ms147_cleanup_work;
use crate::native::{MS147_AGGREGATE_LIMITS, MS147_LIMITS, MS147_RECOVERY_WORK};
use object_store::{ObjectStoreExt, path::Path};
use slatedb::{SstReader, admin::Admin};
use std::collections::BTreeSet;
use std::io::Write;
use std::path::PathBuf;

const PROVISIONAL_ALLOWANCE: usize = 938_214_362;
const MS147_FRESH_NON_KERNEL: usize = 36_174_720;
const MS147_UNAVAILABLE_RECOVERY_RESERVE: usize = 210_773_846;

fn output_dir() -> PathBuf {
    std::env::var_os("MS153A2_TRACE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("evidence/ms153a/a2"))
}

fn write_json(name: &str, value: &Value) -> Outcome<()> {
    let dir = output_dir();
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path)?;
    f.write_all(serde_json::to_string_pretty(value)?.as_bytes())?;
    f.write_all(b"\n")?;
    Ok(())
}

async fn make_binding_from_offer(
    a: &Authority,
    head_bytes: Vec<u8>,
    source_cut: u64,
    held_offer: HeldOffer,
) -> Outcome<VersionBarrierBinding> {
    let (ledger_generation, ledger_remaining) = a.ledger_snapshot().unwrap_or((0, 0));
    let owner_bytes =
        a.db.get(b"owner")
            .await?
            .ok_or("missing owner record for binding")?;
    let (_, _, continuation, ready_tail) = recovery_tail::decode_owner(&owner_bytes)?;
    let held_offer_fingerprint = held_offer.fingerprint();
    Ok(VersionBarrierBinding {
        path: MS147_PATH.to_owned(),
        format: FORMAT,
        epoch: a.epoch,
        ledger_generation,
        ledger_remaining,
        canonical_head: head_bytes,
        source_cut: Some(source_cut),
        held_offer_fingerprint,
        held_offer,
        expected_query: Some(ApplicationQuery::Semi),
        expected_continuation: continuation,
        expected_ready_tail: ready_tail,
        pending_at_entry: false,
        has_active_grant: false,
        has_protected_delivery: false,
        has_reader_pin: false,
        unresolved_submission: false,
        allow_compaction_checkpoints: false,
    })
}

async fn make_binding(
    a: &Authority,
    head_bytes: Vec<u8>,
    source_cut: u64,
    tx_offer: Tx,
    deadline: tokio::time::Instant,
) -> Outcome<VersionBarrierBinding> {
    let offer_time = tokio::time::Instant::now();
    let held_offer = HeldOffer::new(SOURCE.to_owned(), 1, tx_offer, offer_time, deadline)
        .map_err(|e| format!("held offer error: {e}"))?;
    make_binding_from_offer(a, head_bytes, source_cut, held_offer).await
}

fn make_ordinary_tx(cut: u64) -> Tx {
    tx(cut, vec![upd(changing(cut - 1), changing(cut))])
}

/// Delay wrapper placed over the real metered `ObjectStore` for genuine mid-observation timeout tests.
#[derive(Debug)]
struct DelayStore {
    inner: Arc<dyn ObjectStore>,
    delay: Duration,
    triggered: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for DelayStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "DelayStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for DelayStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.triggered
            .store(true, std::sync::atomic::Ordering::Release);
        tokio::time::sleep(self.delay).await;
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn seed_writer_32() -> Outcome<Writer> {
    let rows: Vec<Change> = source_images(32, 1).into_iter().map(ins).collect();
    let (a, s, e) = fresh(ApplicationQuery::Semi, rows).await?;
    Writer::ready(a, s, e).await
}

fn check_sales_state(s: &State, cut: u64) -> Outcome<()> {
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

/// Frozen MS-148 ordinary uninterrupted step (matches `ms148_windows.rs:533-570`).
async fn step_ordinary_frozen(w: &mut Writer, cut: u64) -> Outcome<()> {
    if w.monitored.elapsed() >= Duration::from_secs(1) {
        w.a.monitor(&mut w.maintenance).await?;
        w.monitored = Instant::now();
    }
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
    bounded("source checkpoint", checkpoint(&w.a.db)).await?;
    check_sales_state(&w.s, cut)?;
    Ok(())
}

/// Independently count distinct non-owner `(key, seq)` pairs from selected SSTs.
async fn independent_selected_identities(
    store: Arc<dyn ObjectStore>,
    path: &str,
) -> Outcome<(u64, u64, usize, usize, BTreeSet<(Vec<u8>, u64)>)> {
    let admin = Admin::builder(path, store.clone()).build();
    let manifest = admin
        .read_manifest(None)
        .await?
        .ok_or("missing manifest for independent count")?;
    let paths = slatedb::PathResolver::new(path, &manifest);
    let mut ids = BTreeSet::new();
    for view in manifest.all_sst_views() {
        let key = paths.sst_path(&view.sst.id);
        let obj = store.get(&key).await?;
        let bytes = obj.bytes().await?;
        let buf = Arc::new(object_store::memory::InMemory::new());
        buf.put(&key, bytes.into()).await?;
        let reader = SstReader::new(path, buf, None, None);
        let file = reader.open(view.sst.id.value()).await?;
        for block in 0..file.index().await?.len() {
            for row in file.read_block(block).await? {
                if row.key.as_ref() != b"owner" {
                    ids.insert((row.key.to_vec(), row.seq));
                }
            }
        }
    }
    Ok((
        manifest.id(),
        manifest.last_l0_seq(),
        manifest.l0().len(),
        manifest.checkpoints().len(),
        ids,
    ))
}

#[test]
fn ms153a2_funding_proof() -> Outcome<()> {
    let observe_bound = recovery_tail::ms153a2_observe_work_bound()?;
    let cleanup = ms147_cleanup_work()?;
    assert_eq!(cleanup, 22_610_918);
    let reserved_non_kernel = MS147_FRESH_NON_KERNEL + subscription::TURN_WORK + cleanup;
    let remaining_4b = MS147_AGGREGATE_LIMITS.work - 2 * MS147_LIMITS.work - reserved_non_kernel;
    assert_eq!(remaining_4b, PROVISIONAL_ALLOWANCE);
    assert!(
        observe_bound <= remaining_4b,
        "observe bound {observe_bound} exceeds remaining 4B allowance {remaining_4b}"
    );
    let margin = remaining_4b - observe_bound;
    assert!(
        margin > 200_000_000,
        "expected healthy unallocated margin, got {margin}"
    );
    // Confirm 2B recovery budget and unavailable reserve are completely untouched.
    assert_eq!(MS147_RECOVERY_WORK, 2_000_000_000);
    assert_eq!(
        MS147_RECOVERY_WORK - MS147_UNAVAILABLE_RECOVERY_RESERVE,
        1_789_226_154
    );
    // Confirm ProfileVersionLedger generation monotonically advances and fails closed on overflow.
    let mut ledger = recovery_tail::ProfileVersionLedger::from_verified(ONLINE_VERSIONS)?;
    assert_eq!(ledger.snapshot(), (0, 8192));
    ledger.reserve(1)?;
    assert_eq!(ledger.snapshot(), (1, 8191));
    ledger.reserve(4)?;
    assert_eq!(ledger.snapshot(), (2, 8187));
    assert!(ledger.reserve(8188).is_err());
    // Failed reserve must not advance generation or mutate balance.
    assert_eq!(ledger.snapshot(), (2, 8187));
    // Exact 128/129 ordinary guard boundary.
    assert!(recovery_tail::ProfileVersionLedger::from_verified(129)?.admits_ordinary_data());
    assert!(!recovery_tail::ProfileVersionLedger::from_verified(128)?.admits_ordinary_data());
    eprintln!(
        "ms153a2_funding_proof: observe_bound={observe_bound} remaining_4b={remaining_4b} margin={margin}"
    );
    Ok(())
}

#[tokio::test]
async fn ms153a2_unit_controls() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a2_unit_controls")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let out = child("ms153a2_unit")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("ms153a2 unit child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(Some(ApplicationQuery::Semi))?;
    let bound = recovery_tail::ms153a2_observe_work_bound()?;
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async {
            let mut w = seed_writer_32().await?;
            let head = w.s.encode_head()?;

            // 1. Disabled mode never probes or mutates ledger.
            let offer_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let b0 =
                make_binding(&w.a, head.clone(), 1, make_ordinary_tx(2), offer_deadline).await?;
            let r_disabled =
                w.a.try_observe_version_barrier(VersionBarrierMode::Disabled, &b0)
                    .await;
            assert_eq!(r_disabled.outcome, VersionBarrierOutcome::Disabled);
            assert_eq!(r_disabled.metadata_reads, 0);
            assert_eq!(r_disabled.ledger_before, r_disabled.ledger_after);

            // 2. Exact 129 (not refused) => Ineligible.
            w.a.set_test_version_ledger(129)?;
            let b129 =
                make_binding(&w.a, head.clone(), 1, make_ordinary_tx(2), offer_deadline).await?;
            let r_129 =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b129)
                    .await;
            assert!(matches!(
                r_129.outcome,
                VersionBarrierOutcome::Ineligible {
                    reason: "ordinary version guard not refused"
                }
            ));
            assert_eq!(r_129.metadata_reads, 0);

            // 3. Stale path, epoch, generation, balance controls.
            w.a.set_test_version_ledger(128)?;
            let b =
                make_binding(&w.a, head.clone(), 1, make_ordinary_tx(2), offer_deadline).await?;
            let (gen_ref, rem_ref) = w.a.ledger_snapshot().unwrap();
            assert_eq!(rem_ref, 128);

            let mut stale_path = b.clone();
            stale_path.path = "ms147-v1/wrong".into();
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &stale_path)
                    .await
                    .outcome,
                VersionBarrierOutcome::Stale { .. }
            ));
            let mut stale_epoch = b.clone();
            stale_epoch.epoch = 99;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &stale_epoch)
                    .await
                    .outcome,
                VersionBarrierOutcome::Stale { .. }
            ));
            let mut stale_gen = b.clone();
            stale_gen.ledger_generation = 999;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &stale_gen)
                    .await
                    .outcome,
                VersionBarrierOutcome::Stale { .. }
            ));
            let mut stale_rem = b.clone();
            stale_rem.ledger_remaining = 100;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &stale_rem)
                    .await
                    .outcome,
                VersionBarrierOutcome::Stale { .. }
            ));

            // 4. Unsupported-state controls at genuine 128 refusal.
            for (label, mutate) in [
                (
                    "pending_at_entry",
                    Box::new(|x: &mut VersionBarrierBinding| x.pending_at_entry = true)
                        as Box<dyn FnOnce(&mut VersionBarrierBinding)>,
                ),
                (
                    "unresolved_submission",
                    Box::new(|x: &mut VersionBarrierBinding| x.unresolved_submission = true),
                ),
                (
                    "has_active_grant",
                    Box::new(|x: &mut VersionBarrierBinding| x.has_active_grant = true),
                ),
                (
                    "has_protected_delivery",
                    Box::new(|x: &mut VersionBarrierBinding| x.has_protected_delivery = true),
                ),
                (
                    "has_reader_pin",
                    Box::new(|x: &mut VersionBarrierBinding| x.has_reader_pin = true),
                ),
            ] {
                let mut bad = b.clone();
                mutate(&mut bad);
                let r =
                    w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &bad)
                        .await;
                assert!(
                    matches!(r.outcome, VersionBarrierOutcome::Ineligible { .. }),
                    "expected Ineligible for {label}, got {:?}",
                    r.outcome
                );
                assert_eq!(r.metadata_reads, 0);
            }

            // 5. One-short work budget => Unfunded with zero dispatches.
            let r_short = w
                .a
                .try_observe_version_barrier_with_budget(VersionBarrierMode::Observe, &b, bound - 1)
                .await;
            assert!(matches!(
                r_short.outcome,
                VersionBarrierOutcome::Unfunded { .. }
            ));
            assert_eq!(r_short.metadata_reads, 0);
            assert_eq!(w.a.ledger_snapshot().unwrap(), (gen_ref, rem_ref));

            // 6. Mismatched canonical head bytes => InvalidEvidence, ledger unchanged.
            let mut bad_head = b.clone();
            if let Some(byte) = bad_head.canonical_head.first_mut() {
                *byte ^= 0x01;
            }
            let r_bad_head =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &bad_head)
                    .await;
            assert!(
                matches!(
                    r_bad_head.outcome,
                    VersionBarrierOutcome::InvalidEvidence { .. }
                ),
                "expected InvalidEvidence on corrupted head, got {:?}",
                r_bad_head.outcome
            );
            assert_eq!(r_bad_head.expected_head_matches, Some(false));
            assert_eq!(w.a.ledger_snapshot().unwrap(), (gen_ref, rem_ref));

            // 7. Exact work budget on already-flushed boundary => Observed without installation!
            let r_exact =
                w.a.try_observe_version_barrier_with_budget(VersionBarrierMode::Observe, &b, bound)
                    .await;
            assert!(
                matches!(
                    r_exact.outcome,
                    VersionBarrierOutcome::Observed {
                        would_admit: true,
                        ..
                    }
                ),
                "expected Observed(would_admit=true), got {:?}",
                r_exact.outcome
            );
            assert!(!r_exact.flushed);
            assert_eq!(r_exact.expected_head_matches, Some(true));
            assert_eq!(r_exact.suffix_files, Some(0));
            assert_eq!(r_exact.ledger_before, Some((gen_ref, rem_ref)));
            assert_eq!(r_exact.ledger_after, Some((gen_ref, rem_ref)));
            assert_eq!(w.a.ledger_snapshot().unwrap(), (gen_ref, rem_ref));
            assert!(r_exact.work_spent < bound);
            let (_, _, _, _, e_ids) =
                independent_selected_identities(store.clone(), MS147_PATH).await?;
            assert_eq!(
                r_exact.candidate_remaining,
                Some(ONLINE_VERSIONS - e_ids.len())
            );

            // 8. Malformed WAL filename control => InvalidEvidence before verification.
            let bad_wal = Path::from(format!("{MS147_PATH}/wal/not-canonical.sst"));
            store.put(&bad_wal, vec![1u8; 4].into()).await?;
            let r_bad_wal =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b)
                    .await;
            assert!(
                matches!(
                    r_bad_wal.outcome,
                    VersionBarrierOutcome::InvalidEvidence { .. }
                ),
                "expected InvalidEvidence on malformed WAL, got {:?}",
                r_bad_wal.outcome
            );
            assert_eq!(w.a.ledger_snapshot().unwrap(), (gen_ref, rem_ref));
            store.delete(&bad_wal).await?;

            // 9. Optional flush control: one unflushed ordinary commit => flushed=true, suffix=0, ledger untouched.
            w.a.set_test_version_ledger(ONLINE_VERSIONS)?;
            step_ordinary_frozen(&mut w, 2).await?;
            w.a.set_test_version_ledger(128)?;
            let head2 = w.s.encode_head()?;
            let b2 = make_binding(&w.a, head2, 2, make_ordinary_tx(3), offer_deadline).await?;
            let snap2 = w.a.ledger_snapshot().unwrap();
            let r_flush =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b2)
                    .await;
            assert!(
                matches!(
                    r_flush.outcome,
                    VersionBarrierOutcome::Observed {
                        would_admit: true,
                        ..
                    }
                ),
                "expected Observed after optional flush, got {:?}",
                r_flush.outcome
            );
            assert!(r_flush.flushed);
            assert_eq!(r_flush.metadata_reads, 3);
            assert_eq!(r_flush.suffix_files, Some(0));
            assert_eq!(r_flush.expected_head_matches, Some(true));
            assert_eq!(w.a.ledger_snapshot().unwrap(), snap2);

            // 10. Invalid held-offer identity / payload substitution / missing source_cut / expiry / empty canonical_head fail closed.
            let mut b_bad_offer = b2.clone();
            b_bad_offer.held_offer_fingerprint.clear();
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_bad_offer)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));
            let mut b_tampered_payload = b2.clone();
            b_tampered_payload.held_offer.tx.xid = 999_999;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_tampered_payload)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));
            let mut b_tampered_inc = b2.clone();
            b_tampered_inc.held_offer.incarnation = 2;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_tampered_inc)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));
            let mut b_tampered_src = b2.clone();
            b_tampered_src.held_offer.source = "other-source".to_owned();
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_tampered_src)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));
            let mut b_wrong_lsn = b2.clone();
            let wrong_offer = HeldOffer::new(
                SOURCE.to_owned(),
                1,
                make_ordinary_tx(99),
                tokio::time::Instant::now(),
                offer_deadline,
            )
            .map_err(|e| format!("{e}"))?;
            b_wrong_lsn.held_offer_fingerprint = wrong_offer.fingerprint();
            b_wrong_lsn.held_offer = wrong_offer;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_wrong_lsn)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));
            let mut b_expired = b2.clone();
            b_expired.held_offer.original_deadline = tokio::time::Instant::now();
            assert_eq!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_expired)
                    .await
                    .outcome,
                VersionBarrierOutcome::Unfunded {
                    reason: "observe deadline exceeded"
                }
            );
            let mut b_bad_cut = b2.clone();
            b_bad_cut.source_cut = None;
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_bad_cut)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));
            let mut b_bad_head = b2.clone();
            b_bad_head.canonical_head.clear();
            assert!(matches!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_bad_head)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence { .. }
            ));

            // 11. Canonical validation negative controls (definition, continuation, ready_tail).
            let mut b_bad_query = b2.clone();
            b_bad_query.expected_query = Some(ApplicationQuery::Anti);
            assert_eq!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_bad_query)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence {
                    reason: "verified definition mismatch"
                }
            );
            let mut b_bad_cont = b2.clone();
            b_bad_cont.expected_continuation = recovery_tail::Continuation::Low;
            assert_eq!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_bad_cont)
                    .await
                    .outcome,
                VersionBarrierOutcome::Stale {
                    reason: "stale owner continuation binding"
                }
            );
            let mut b_bad_tail = b2.clone();
            b_bad_tail.expected_ready_tail = b2.expected_ready_tail.saturating_add(1);
            assert_eq!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_bad_tail)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence {
                    reason: "verified continuation or ready_tail mismatch"
                }
            );

            w.a.close().await?;
            Ok(())
        })
        .await
}

async fn run_32_arm(mode: VersionBarrierMode) -> Outcome<(Value, Option<VersionBarrierReport>)> {
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async {
            let mut w = seed_writer_32().await?;
            let mut cut = 1u64;
            let mut accepted = 0usize;
            let refusal_error: String;
            loop {
                match step_ordinary_frozen(&mut w, cut + 1).await {
                    Ok(()) => {
                        cut += 1;
                        accepted += 1;
                    }
                    Err(err) => {
                        refusal_error = err.to_string();
                        break;
                    }
                }
            }
            let (gen_before, rem_before) = w.a.ledger_snapshot().unwrap();
            let head_bytes = w.s.encode_head()?;
            let held_cut = cut + 1;
            let held_tx = make_ordinary_tx(held_cut);
            let offer_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let binding = make_binding(&w.a, head_bytes, cut, held_tx, offer_deadline).await?;
            let held_fingerprint = binding.held_offer_fingerprint.clone();

            let report = if matches!(mode, VersionBarrierMode::Observe) {
                Some(w.a.try_observe_version_barrier(mode, &binding).await)
            } else {
                None
            };

            let (gen_after, rem_after) = w.a.ledger_snapshot().unwrap();
            assert_eq!((gen_after, rem_after), (gen_before, rem_before));

            // Independent identity count E from raw SSTs.
            let (manifest_id, last_l0_seq, l0_count, ckpt_count, e_ids) =
                independent_selected_identities(store.clone(), MS147_PATH).await?;
            let independent_candidate = ONLINE_VERSIONS.checked_sub(e_ids.len());
            let stats = store.stats();
            let size = store.size();
            let headroom = w.a.budget_observe_headroom();
            let close_result = w.a.close().await.map_err(|e| e.to_string());

            let summary = json!({
                "mode": if matches!(mode, VersionBarrierMode::Observe) { "observe" } else { "control" },
                "n": 32,
                "accepted_ordinary_changes": accepted,
                "committed_cut": cut,
                "held_offer_cut": held_cut,
                "held_offer_fingerprint": held_fingerprint,
                "first_refusal": refusal_error,
                "original_refusal_retained": true,
                "ledger_before": [gen_before, rem_before],
                "ledger_after": [gen_after, rem_after],
                "independent_manifest_id": manifest_id,
                "independent_last_l0_seq": last_l0_seq,
                "independent_l0_count": l0_count,
                "independent_checkpoint_count": ckpt_count,
                "independent_e_count": e_ids.len(),
                "independent_candidate": independent_candidate,
                "prospective_retirements": independent_candidate.map(|c| c.saturating_sub(rem_before)),
                "store_size_at_refusal": [size.0, size.1],
                "headroom_at_refusal": headroom,
                "store_stats": stats,
                "close_result": close_result,
                "report": report,
            });
            Ok((summary, report))
        })
        .await
}

#[tokio::test]
#[ignore = "MS-153A.2 matched 32-image control and observe component histories"]
async fn ms153a2_matched_32_histories() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a2_matched_32_histories")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a2_histories");
                if let Some(dir) = std::env::var_os("MS153A2_TRACE_DIR") {
                    cmd.env("MS153A2_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!("ms153a2 histories child {}: {report}", out.status).into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(Some(ApplicationQuery::Semi))?;
    let (control, _) = run_32_arm(VersionBarrierMode::Disabled).await?;
    let (observe, report) = run_32_arm(VersionBarrierMode::Observe).await?;

    // Both arms retain their original refusal, ledger, and committed cut.
    assert_eq!(control["original_refusal_retained"], true);
    assert_eq!(observe["original_refusal_retained"], true);
    assert_eq!(control["ledger_before"], control["ledger_after"]);
    assert_eq!(observe["ledger_before"], observe["ledger_after"]);

    let observe_bound = recovery_tail::ms153a2_observe_work_bound()?;
    let disposition = match report.as_ref().map(|r| &r.outcome) {
        Some(VersionBarrierOutcome::Observed {
            would_admit: true, ..
        }) => "useful_candidate_observed_no_install",
        Some(VersionBarrierOutcome::Ineligible {
            reason: "ordinary version guard not refused",
        }) => "obstructed_non_version_refusal_before_version_guard",
        _ => "obstructed_or_ineligible",
    };
    let summary = json!({
        "schema_version": 1,
        "gate": "MS-153A.2",
        "disposition": disposition,
        "authorizes_a3": false,
        "slatedb": "0.19.0",
        "object_store": "0.14.3",
        "observe_work_budget": observe_bound,
        "provisional_4b_allowance": PROVISIONAL_ALLOWANCE,
        "unallocated_4b_margin": PROVISIONAL_ALLOWANCE - observe_bound,
        "control": control,
        "observe": observe,
    });
    write_json("summary.json", &summary)?;
    Ok(())
}

async fn run_32_preventive_arm(
    mode: VersionBarrierMode,
    allow_compaction_checkpoints: bool,
) -> Outcome<(Value, Option<VersionBarrierReport>)> {
    use crate::native::db::{PreventiveMaintenanceMode, PreventiveReport};
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async {
            let mut w = seed_writer_32().await?;
            let mut cut = 1u64;
            let mut accepted = 0usize;
            let mut episodes: Vec<PreventiveReport> = Vec::new();
            let refusal_error: String;
            let held_after_refusal: (HeldOffer, tokio::time::Instant);
            loop {
                match w
                    .a
                    .try_preventive_maintenance(
                        PreventiveMaintenanceMode::Enabled,
                        &mut w.maintenance,
                        w.s.pending(),
                        w.turns.responding(Instant::now()),
                    )
                    .await
                {
                    Ok(Some(ep)) => {
                        assert_eq!(ep.ledger_before, ep.ledger_after);
                        assert!(ep.settled);
                        assert!(ep.control_put_objects_spent <= 4);
                        assert!(ep.control_put_bytes_spent <= 1 << 20);
                        assert!(ep.elapsed_ms <= 12_000);
                        episodes.push(ep);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        let offer_time = tokio::time::Instant::now();
                        let offer_deadline = offer_time + Duration::from_secs(30);
                        let held_offer = HeldOffer::new(
                            SOURCE.to_owned(),
                            1,
                            make_ordinary_tx(cut + 1),
                            offer_time,
                            offer_deadline,
                        )
                        .map_err(|e| format!("held offer error: {e}"))?;
                        refusal_error = format!("preventive: {err}");
                        held_after_refusal = (held_offer, offer_time);
                        break;
                    }
                }
                w.turns.settle(&w.a, &mut w.s).await?;
                assert!(w.turns.before_input(&w.a, &mut w.s).await?);
                // Construct the actual immutable transaction BEFORE the ordinary admission decision.
                let next = cut + 1;
                let offer_time = tokio::time::Instant::now();
                let offer_deadline = offer_time + Duration::from_secs(30);
                let held_offer = HeldOffer::new(
                    SOURCE.to_owned(),
                    1,
                    make_ordinary_tx(next),
                    offer_time,
                    offer_deadline,
                )
                .map_err(|e| format!("held offer error: {e}"))?;
                let decision_time = tokio::time::Instant::now();
                if !w.a.admit_ms147_ordinary_data()? {
                    refusal_error = "MS-147 recovery version reserve".into();
                    held_after_refusal = (held_offer, decision_time);
                    break;
                }
                if let Err(err) = bounded("source admission", subscription::barrier(&w.a)).await {
                    refusal_error = err.to_string();
                    held_after_refusal = (held_offer, decision_time);
                    break;
                }
                // Accepted path uses the exact same pre-constructed transaction.
                let batch = w.s.apply_bound(&mut w.e, &held_offer.tx, SOURCE, 1)?;
                bounded(
                    "authority.commit",
                    w.a.commit_with_wal_rows(batch, BatchKind::Data, w.s.batch_rows(), w.s.wal_rows()),
                )
                .await?;
                bounded("source checkpoint", checkpoint(&w.a.db)).await?;
                check_sales_state(&w.s, next)?;
                cut = next;
                accepted += 1;
                if cut.is_multiple_of(128) {
                    check_ms148_lineage(&w.s, 32, cut, None);
                    check_ms148_state(&w.s, 32, cut, 0);
                }
            }
            let (gen_before, rem_before) = w.a.ledger_snapshot().ok_or("missing ledger before")?;
            let head_bytes = w.s.encode_head()?;
            let (held_offer, admission_decision_time) = held_after_refusal;
            let expected_offer = held_offer.clone();
            let held_cut = expected_offer.tx.lsn.0;
            let pre_admission_elapsed_ms = u64::try_from(
                admission_decision_time
                    .saturating_duration_since(expected_offer.offer_time)
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            assert!(expected_offer.offer_time <= admission_decision_time);
            assert_eq!(held_cut, cut + 1);
            let mut binding = make_binding_from_offer(&w.a, head_bytes, cut, held_offer).await?;
            let held_fingerprint = binding.held_offer_fingerprint.clone();
            assert_eq!(binding.held_offer, expected_offer);
            assert_eq!(binding.held_offer.offer_time, expected_offer.offer_time);
            assert_eq!(
                binding.held_offer.original_deadline,
                expected_offer.original_deadline
            );
            assert_eq!(
                binding.held_offer.payload_digest,
                expected_offer.payload_digest
            );
            binding.allow_compaction_checkpoints = allow_compaction_checkpoints;

            // Capture terminal metadata state before observe (or for disabled control).
            let admin = Admin::builder(MS147_PATH, store.clone()).build();
            let term_manifest = admin
                .read_manifest(None)
                .await?
                .ok_or("missing terminal manifest")?;
            let term_jobs = admin
                .read_compactions(None)
                .await?
                .ok_or("missing terminal compactions")?;
            let term_active_jobs = term_jobs.recent_compactions().any(|job| job.active());
            let term_q = {
                let snap = w.a.db.snapshot()?;
                let s = snap.seq();
                drop(snap);
                s
            };
            let headroom_before = w.a.budget_observe_headroom();

            let report = if matches!(mode, VersionBarrierMode::Observe) {
                Some(w.a.try_observe_version_barrier(mode, &binding).await)
            } else {
                None
            };
            // Exact held offer identity, timing, payload, and digest survive refusal and observation unchanged.
            assert_eq!(binding.held_offer, expected_offer);
            if let Some(ref r) = report {
                assert_eq!(
                    r.held_offer_digest.as_deref(),
                    Some(expected_offer.digest_hex().as_str())
                );
            }

            let (gen_after, rem_after) = w.a.ledger_snapshot().ok_or("missing ledger after")?;
            assert_eq!((gen_after, rem_after), (gen_before, rem_before));

            let refs = w.a.references().await?;
            let protected_count = refs["protected"]
                .as_array()
                .map(|a| a.len())
                .unwrap_or(0);
            let eligible_after = if protected_count == 0 {
                Some(store.eligible(&refs).await?)
            } else {
                None
            };

            // Independent identity count E and SQL state reconciliation.
            let oracle_lineage = check_ms148_lineage(&w.s, 32, cut, None);
            check_ms148_state(&w.s, 32, cut, 0);
            check_sales_state(&w.s, cut)?;
            let (manifest_id, last_l0_seq, l0_count, ckpt_count, e_ids) =
                independent_selected_identities(store.clone(), MS147_PATH).await?;
            let independent_candidate = ONLINE_VERSIONS.checked_sub(e_ids.len());
            let stats = store.stats();
            let size = store.size();
            let headroom_after = w.a.budget_observe_headroom();
            let close_result = w.a.close().await.map_err(|e| e.to_string());

            let mut summary = json!({
                "mode": if matches!(mode, VersionBarrierMode::Observe) { "observe_preventive" } else { "control_preventive" },
                "n": 32,
                "accepted_ordinary_changes": accepted,
                "committed_cut": cut,
                "held_offer_cut": held_cut,
                "held_offer_fingerprint": held_fingerprint,
                "first_refusal": refusal_error,
                "original_refusal_retained": true,
                "episode_count": episodes.len(),
                "episodes": episodes,
                "ledger_before": [gen_before, rem_before],
                "ledger_after": [gen_after, rem_after],
                "oracle_sequence": oracle_lineage["sequence"],
                "terminal_q_seq": term_q,
                "terminal_manifest_id": term_manifest.id(),
                "terminal_compactions_id": term_jobs.id(),
                "terminal_last_l0_seq": term_manifest.last_l0_seq(),
                "terminal_replay_after_wal_id": term_manifest.replay_after_wal_id(),
                "terminal_l0_count": term_manifest.l0().len(),
                "terminal_checkpoint_count": term_manifest.checkpoints().len(),
                "terminal_active_jobs": term_active_jobs,
                "terminal_protected_count": protected_count,
                "terminal_eligible_after": eligible_after,
                "terminal_verified_remaining": refs["verified_remaining"],
                "independent_manifest_id": manifest_id,
                "independent_last_l0_seq": last_l0_seq,
                "independent_l0_count": l0_count,
                "independent_checkpoint_count": ckpt_count,
                "independent_e_count": e_ids.len(),
                "independent_candidate": independent_candidate,
                "prospective_retirements": independent_candidate.map(|c| c.saturating_sub(rem_before)),
                "store_size_at_refusal": [size.0, size.1],
                "headroom_before_observe": headroom_before,
                "headroom_after_observe": headroom_after,
                "store_stats": stats,
                "close_result": close_result,
                "report": report,
            });
            if let Some(obj) = summary.as_object_mut() {
                obj.insert(
                    "held_offer_digest".into(),
                    Value::String(expected_offer.digest_hex()),
                );
                obj.insert(
                    "held_offer_source".into(),
                    Value::String(expected_offer.source.clone()),
                );
                obj.insert(
                    "held_offer_incarnation".into(),
                    json!(expected_offer.incarnation),
                );
                obj.insert("held_offer_xid".into(), json!(expected_offer.tx.xid));
                obj.insert(
                    "held_offer_constructed_before_admission".into(),
                    Value::Bool(true),
                );
                obj.insert(
                    "held_offer_pre_admission_elapsed_ms".into(),
                    json!(pre_admission_elapsed_ms),
                );
            }
            Ok((summary, report))
        })
        .await
}

#[tokio::test]
#[ignore = "MS-153A.2 matched 32-image ordinary histories with preventive maintenance enabled"]
async fn ms153a2_matched_32_preventive_histories() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a2_matched_32_preventive_histories")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a2_prev_histories");
                if let Some(dir) = std::env::var_os("MS153A2_PREVENTIVE_TRACE_DIR") {
                    cmd.env("MS153A2_PREVENTIVE_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!(
                        "ms153a2 preventive histories child {}: {report}",
                        out.status
                    )
                    .into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(Some(ApplicationQuery::Semi))?;
    let (control, _) = run_32_preventive_arm(VersionBarrierMode::Disabled, false).await?;
    let (observe, report) = run_32_preventive_arm(VersionBarrierMode::Observe, false).await?;

    assert_eq!(control["original_refusal_retained"], true);
    assert_eq!(observe["original_refusal_retained"], true);
    assert_eq!(control["ledger_before"], control["ledger_after"]);
    assert_eq!(observe["ledger_before"], observe["ledger_after"]);

    let observe_bound = recovery_tail::ms153a2_observe_work_bound()?;
    let disposition = match report.as_ref().map(|r| &r.outcome) {
        Some(VersionBarrierOutcome::Observed {
            would_admit: true, ..
        }) => "useful_candidate_observed_no_install",
        Some(VersionBarrierOutcome::Ineligible {
            reason: "ordinary version guard not refused",
        }) => "obstructed_non_version_refusal_before_version_guard",
        _ => "obstructed_or_ineligible",
    };
    let summary = json!({
        "schema_version": 1,
        "gate": "MS-153A.2-preventive-32",
        "disposition": disposition,
        "authorizes_a3": false,
        "slatedb": "0.19.0",
        "object_store": "0.14.3",
        "observe_work_budget": observe_bound,
        "provisional_4b_allowance": PROVISIONAL_ALLOWANCE,
        "unallocated_4b_margin": PROVISIONAL_ALLOWANCE - observe_bound,
        "control": control,
        "observe": observe,
    });
    let dir = std::env::var_os("MS153A2_PREVENTIVE_TRACE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("evidence/ms153a/a2-preventive"));
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("summary.json");
    let mut f = std::fs::File::create(&path)?;
    f.write_all(serde_json::to_string_pretty(&summary)?.as_bytes())?;
    f.write_all(b"\n")?;
    eprintln!("MS153A2_PREVENTIVE_DISPOSITION={disposition}");
    Ok(())
}

#[tokio::test]
async fn ms153a2_checkpoint_closure_and_deadline_controls() -> Outcome<()> {
    use crate::native::db::validate_settled_compaction_checkpoints;

    // Checked physical headroom constants match actual control/work pool routing:
    // - control pool: 310 observation read calls + 8 cleanup + 8 held ordinary control = 326
    // - work pool: 16 flush/retry/background + 112 held ordinary (111 work + 1 WAL) = 128
    assert_eq!(MS153A2_OBSERVE_CONTROL_CALLS, 310);
    assert_eq!(MS153A2_MIN_CONTROL_CALLS, 326);
    assert_eq!(MS153A2_MIN_WORK_CALLS, 128);
    assert_eq!(MS153A2_MIN_WORK_PUTS, 2);
    assert_eq!(MS153A2_MIN_WORK_PUT_BYTES, (1 << 20) + 524_248);
    assert_eq!(MS153A2_MIN_WORK_PUT_BYTES, 1_572_824);

    // Outer work bound fits inside 4B allowance with 4 WAL listings and boundary reads included.
    let observe_bound = recovery_tail::ms153a2_observe_work_bound()?;
    assert!(
        observe_bound <= PROVISIONAL_ALLOWANCE,
        "observe bound {observe_bound} exceeds provisional 4B allowance {PROVISIONAL_ALLOWANCE}"
    );

    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(
                module_path!(),
                "::ms153a2_checkpoint_closure_and_deadline_controls"
            )
            .split_once("::")
            .unwrap()
            .1,
            |child| {
                let out = child("ms153a2_ckpt_controls")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!(
                        "ms153a2 checkpoint controls child {}: {report}",
                        out.status
                    )
                    .into());
                }
                Ok(())
            },
        );
    }

    subscription::configure(Some(ApplicationQuery::Semi))?;
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async {
            let mut w = seed_writer_32().await?;
            // Create a real DB state and advance manifest to create a settled internal-style checkpoint.
            let admin = Admin::builder(MS147_PATH, store.clone()).build();
            let cp =
                w.a.db
                    .create_checkpoint(
                        slatedb::config::CheckpointScope::Durable,
                        &slatedb::config::CheckpointOptions {
                            lifetime: Some(Duration::from_secs(2)),
                            name: None,
                            ..Default::default()
                        },
                    )
                    .await?;
            // Advance manifest so cp.manifest_id < m.id().
            let next_tx = tx(2, vec![upd(changing(1), changing(2))]);
            let batch = w.s.apply_bound(&mut w.e, &next_tx, SOURCE, 1)?;
            w.a.commit_with_wal_rows(batch, BatchKind::Data, w.s.batch_rows(), w.s.wal_rows())
                .await?;
            checkpoint(&w.a.db).await?;
            w.a.flush().await?;
            let m = admin
                .read_manifest(None)
                .await?
                .ok_or("missing manifest with checkpoint")?;
            assert!(
                m.checkpoints().iter().any(|c| c.id == cp.id),
                "expected checkpoint in manifest"
            );
            assert!(
                cp.manifest_id < m.id(),
                "expected settled checkpoint manifest_id < m.id()"
            );

            // 1. Default exclusion preserved when allow_compaction_checkpoints == false.
            assert_eq!(
                validate_settled_compaction_checkpoints(&m, false),
                Err("checkpoints present")
            );
            // 2. Opt-in extension accepts the valid settled internal compaction checkpoint.
            assert_eq!(validate_settled_compaction_checkpoints(&m, true), Ok(()));

            // 3. Named checkpoint rejected.
            let named =
                w.a.db
                    .create_checkpoint(
                        slatedb::config::CheckpointScope::Durable,
                        &slatedb::config::CheckpointOptions {
                            lifetime: Some(Duration::from_secs(2)),
                            name: Some("external".to_owned()),
                            ..Default::default()
                        },
                    )
                    .await?;
            let m_named = admin.read_manifest(None).await?.ok_or("missing manifest")?;
            assert!(m_named.checkpoints().iter().any(|c| c.id == named.id));
            assert_eq!(
                validate_settled_compaction_checkpoints(&m_named, true),
                Err("named checkpoint present")
            );

            // 4. Outer deadline control (Duration::ZERO) returns Unfunded without mutating ledger.
            w.a.set_test_version_ledger(127)?;
            let ledger_before = w.a.ledger_snapshot().ok_or("missing ledger")?;
            let offer_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let binding =
                make_binding(&w.a, w.s.encode_head()?, 2, make_ordinary_tx(3), offer_deadline)
                    .await?;
            let r_timeout =
                w.a.try_observe_version_barrier_with_budget_and_deadline(
                    VersionBarrierMode::Observe,
                    &binding,
                    observe_bound,
                    Duration::ZERO,
                )
                .await;
            assert_eq!(
                r_timeout.outcome,
                VersionBarrierOutcome::Unfunded {
                    reason: "observe deadline exceeded"
                }
            );
            assert_eq!(r_timeout.ledger_before, Some(ledger_before));
            assert_eq!(r_timeout.ledger_after, Some(ledger_before));
            assert!(r_timeout.calls_after.is_some());

            // 5. End-to-end barrier with allow_compaction_checkpoints == false still excludes.
            let m_latest = admin.read_manifest(None).await?.ok_or("missing manifest")?;
            assert!(!m_latest.checkpoints().is_empty());
            let r_excl =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &binding)
                    .await;
            assert_eq!(
                r_excl.outcome,
                VersionBarrierOutcome::Ineligible {
                    reason: "checkpoints present"
                }
            );
            assert_eq!(r_excl.ledger_after, Some(ledger_before));
            assert!(r_excl.calls_after.is_some());

            // 6. Exact and one-short physical pool boundary controls with zero unfunded dispatch.
            let mut b_ckpt = binding.clone();
            b_ckpt.allow_compaction_checkpoints = true;
            for (label, wc, cc, objs, bytes, expect_reason) in [
                (
                    "control_calls_one_short",
                    MS153A2_MIN_WORK_CALLS,
                    MS153A2_MIN_CONTROL_CALLS - 1,
                    MS153A2_MIN_WORK_PUTS,
                    MS153A2_MIN_WORK_PUT_BYTES,
                    Some("insufficient control call reserve"),
                ),
                (
                    "work_calls_one_short",
                    MS153A2_MIN_WORK_CALLS - 1,
                    MS153A2_MIN_CONTROL_CALLS,
                    MS153A2_MIN_WORK_PUTS,
                    MS153A2_MIN_WORK_PUT_BYTES,
                    Some("insufficient work call reserve"),
                ),
                (
                    "work_puts_one_short",
                    MS153A2_MIN_WORK_CALLS,
                    MS153A2_MIN_CONTROL_CALLS,
                    MS153A2_MIN_WORK_PUTS - 1,
                    MS153A2_MIN_WORK_PUT_BYTES,
                    Some("insufficient work put object reserve"),
                ),
                (
                    "work_put_bytes_one_short",
                    MS153A2_MIN_WORK_CALLS,
                    MS153A2_MIN_CONTROL_CALLS,
                    MS153A2_MIN_WORK_PUTS,
                    MS153A2_MIN_WORK_PUT_BYTES - 1,
                    Some("insufficient work put byte reserve"),
                ),
                (
                    "exact_all_pools",
                    MS153A2_MIN_WORK_CALLS,
                    MS153A2_MIN_CONTROL_CALLS,
                    MS153A2_MIN_WORK_PUTS,
                    MS153A2_MIN_WORK_PUT_BYTES,
                    None,
                ),
            ] {
                w.a.set_test_observe_headroom(wc, cc, objs, bytes)?;
                let r =
                    w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_ckpt)
                        .await;
                if let Some(reason) = expect_reason {
                    assert_eq!(
                        r.outcome,
                        VersionBarrierOutcome::Unfunded { reason },
                        "pool boundary {label}"
                    );
                    assert_eq!(r.metadata_reads, 0, "no dispatch for {label}");
                    assert_eq!(r.calls_before, r.calls_after, "no calls spent for {label}");
                } else {
                    // Exact headroom passes precheck and dispatches (no Unfunded refusal).
                    assert!(
                        !matches!(r.outcome, VersionBarrierOutcome::Unfunded { .. }),
                        "exact pool boundary {label} must pass precheck, got {:?}",
                        r.outcome
                    );
                    assert!(r.metadata_reads >= 1, "exact pool boundary {label} dispatched");
                }
                assert_eq!(r.ledger_after, Some(ledger_before));
            }

            // 7. Genuine mid-observation timeout preserves incurred work, calls, exposure, ledger,
            //    and sets mutation_finality_unknown = true.
            w.a.set_test_observe_headroom(4000, 4000, 100, 8 << 20)?;
            let delay_store = Arc::new(DelayStore {
                inner: w.a.test_store(),
                delay: Duration::from_millis(200),
                triggered: std::sync::atomic::AtomicBool::new(false),
            });
            let orig_store = w.a.replace_test_store(delay_store.clone());
            let r_mid =
                w.a.try_observe_version_barrier_with_budget_and_deadline(
                    VersionBarrierMode::Observe,
                    &b_ckpt,
                    observe_bound,
                    Duration::from_millis(40),
                )
                .await;
            w.a.replace_test_store(orig_store);
            assert!(
                delay_store
                    .triggered
                    .load(std::sync::atomic::Ordering::Acquire),
                "expected mid-observation delay to trigger inside GET"
            );
            assert_eq!(
                r_mid.outcome,
                VersionBarrierOutcome::Unfunded {
                    reason: "observe deadline exceeded"
                }
            );
            assert!(r_mid.mutation_finality_unknown);
            assert!(r_mid.q_seq.is_some(), "mid-observation must have captured q_seq");
            assert!(r_mid.work_spent > 0, "incurred work must be preserved on timeout");
            assert!(r_mid.exposure_after.is_some(), "exposure must be preserved on timeout");
            assert_eq!(r_mid.ledger_before, Some(ledger_before));
            assert_eq!(r_mid.ledger_after, Some(ledger_before));
            let (_, cc_before) = r_mid.calls_before.ok_or("missing calls_before")?;
            let (_, cc_after) = r_mid.calls_after.ok_or("missing calls_after")?;
            assert!(
                cc_after < cc_before,
                "control calls spent before mid-observation timeout must be preserved ({cc_after} < {cc_before})"
            );

            let _ = w.a.close().await;
            Ok(())
        })
        .await
}

#[tokio::test]
#[ignore = "MS-153A.2 fresh 32-image preventive observe history with proof-approved compaction checkpoint eligibility"]
async fn ms153a2_checkpoint_32_preventive_observe() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a2_checkpoint_32_preventive_observe")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let mut cmd = child("ms153a2_ckpt_prev_observe");
                if let Some(dir) = std::env::var_os("MS153A2_CHECKPOINT_TRACE_DIR") {
                    cmd.env("MS153A2_CHECKPOINT_TRACE_DIR", dir);
                }
                let out = cmd
                    .arg("--ignored")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!(
                        "ms153a2 checkpoint preventive observe child {}: {report}",
                        out.status
                    )
                    .into());
                }
                Ok(())
            },
        );
    }
    subscription::configure(Some(ApplicationQuery::Semi))?;
    let (observe, report) = run_32_preventive_arm(VersionBarrierMode::Observe, true).await?;

    assert_eq!(observe["original_refusal_retained"], true);
    assert_eq!(observe["ledger_before"], observe["ledger_after"]);

    // Verify equivalence with archived disabled control in evidence/ms153a/a2-preventive/summary.json.
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let archived_path = repo_root.join("evidence/ms153a/a2-preventive/summary.json");
    let archived: Value = serde_json::from_reader(std::fs::File::open(&archived_path)?)?;
    let archived_control = &archived["control"];
    let control_equiv = archived_control["committed_cut"] == observe["committed_cut"]
        && archived_control["accepted_ordinary_changes"] == observe["accepted_ordinary_changes"]
        && archived_control["first_refusal"] == observe["first_refusal"]
        && archived_control["ledger_before"] == observe["ledger_before"]
        && archived_control["terminal_q_seq"] == observe["terminal_q_seq"]
        && archived_control["terminal_manifest_id"] == observe["terminal_manifest_id"]
        && archived_control["terminal_compactions_id"] == observe["terminal_compactions_id"]
        && archived_control["terminal_l0_count"] == observe["terminal_l0_count"]
        && archived_control["terminal_last_l0_seq"] == observe["terminal_last_l0_seq"]
        && archived_control["terminal_replay_after_wal_id"]
            == observe["terminal_replay_after_wal_id"]
        && archived_control["independent_e_count"] == observe["independent_e_count"]
        && archived_control["independent_candidate"] == observe["independent_candidate"]
        && archived_control["prospective_retirements"] == observe["prospective_retirements"]
        && archived_control["episode_count"] == observe["episode_count"];

    // Enforce independent candidate reconciliation and archived-control equivalence as acceptance conditions.
    let rep = report
        .as_ref()
        .ok_or("missing observe report in checkpoint preventive run")?;
    assert!(
        control_equiv,
        "archived disabled control equivalence check failed"
    );
    assert_eq!(
        rep.candidate_remaining,
        observe["independent_candidate"]
            .as_u64()
            .map(|v| v as usize),
        "candidate_remaining must match independent SST identity count"
    );
    assert!(!rep.mutation_finality_unknown);
    assert_eq!(rep.ledger_before, rep.ledger_after);
    assert!(
        rep.ledger_before.is_some_and(|(_, r)| r < 129),
        "expected natural ordinary version refusal R < 129"
    );
    assert!(
        rep.candidate_remaining.is_some_and(|c| c >= 129),
        "expected useful candidate 8192 - C >= 129"
    );

    let observe_bound = recovery_tail::ms153a2_observe_work_bound()?;
    let disposition = match &rep.outcome {
        VersionBarrierOutcome::Observed {
            would_admit: true, ..
        } => "useful_candidate_observed_no_install",
        VersionBarrierOutcome::Ineligible {
            reason: "ordinary version guard not refused",
        } => "obstructed_non_version_refusal_before_version_guard",
        _ => "obstructed_or_ineligible",
    };
    let summary = json!({
        "schema_version": 1,
        "gate": "MS-153A.2-final-preventive-32",
        "disposition": disposition,
        "authorizes_a3": false,
        "slatedb": "0.19.0",
        "object_store": "0.14.3",
        "proof": "evidence/ms153a/a2-checkpoint/checkpoint-closure.md",
        "reused_disabled_control": "evidence/ms153a/a2-preventive/summary.json#control",
        "archived_control_equivalent": control_equiv,
        "independent_candidate_reconciled": true,
        "observe_work_budget": observe_bound,
        "provisional_4b_allowance": PROVISIONAL_ALLOWANCE,
        "unallocated_4b_margin": PROVISIONAL_ALLOWANCE - observe_bound,
        "control_call_reserve": MS153A2_MIN_CONTROL_CALLS,
        "work_call_reserve": MS153A2_MIN_WORK_CALLS,
        "observe": observe,
    });
    let dir = std::env::var_os("MS153A2_FINAL_TRACE_DIR")
        .or_else(|| std::env::var_os("MS153A2_CHECKPOINT_TRACE_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|| repo_root.join("evidence/ms153a/a2-final"));
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("summary.json");
    let mut f = std::fs::File::create(&path)?;
    f.write_all(serde_json::to_string_pretty(&summary)?.as_bytes())?;
    f.write_all(b"\n")?;
    eprintln!("MS153A2_CHECKPOINT_DISPOSITION={disposition} CONTROL_EQUIV={control_equiv}");
    Ok(())
}

#[tokio::test]
async fn ms153a2_held_offer_ordering_and_identity_preservation() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(
                module_path!(),
                "::ms153a2_held_offer_ordering_and_identity_preservation"
            )
            .split_once("::")
            .unwrap()
            .1,
            |child| {
                let out = child("ms153a2_offer_order")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(
                        format!("ms153a2 offer ordering child {}: {report}", out.status).into(),
                    );
                }
                Ok(())
            },
        );
    }

    subscription::configure(Some(ApplicationQuery::Semi))?;
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async {
            let mut w = seed_writer_32().await?;
            // 1. Accepted path: construct immutable offer BEFORE ordinary admission, then apply that exact tx.
            let offer_time_acc = tokio::time::Instant::now();
            let deadline_acc = offer_time_acc + Duration::from_secs(30);
            let offered_acc = HeldOffer::new(
                SOURCE.to_owned(),
                1,
                make_ordinary_tx(2),
                offer_time_acc,
                deadline_acc,
            )
            .map_err(|e| format!("{e}"))?;
            let decision_time_acc = tokio::time::Instant::now();
            assert!(offered_acc.offer_time <= decision_time_acc);
            assert!(w.a.admit_ms147_ordinary_data()?);
            let batch = w.s.apply_bound(&mut w.e, &offered_acc.tx, SOURCE, 1)?;
            w.a.commit_with_wal_rows(batch, BatchKind::Data, w.s.batch_rows(), w.s.wal_rows())
                .await?;
            checkpoint(&w.a.db).await?;
            w.a.flush().await?;
            check_sales_state(&w.s, 2)?;

            // 2. Rejected path: construct immutable offer BEFORE admission refusal; preserve exact identity & timing.
            w.a.set_test_version_ledger(127)?;
            let offer_time_rej = tokio::time::Instant::now();
            let deadline_rej = offer_time_rej + Duration::from_secs(30);
            let offered_rej = HeldOffer::new(
                SOURCE.to_owned(),
                1,
                make_ordinary_tx(3),
                offer_time_rej,
                deadline_rej,
            )
            .map_err(|e| format!("{e}"))?;
            let expected_rej = offered_rej.clone();
            let decision_time_rej = tokio::time::Instant::now();
            assert!(expected_rej.offer_time <= decision_time_rej);
            assert!(!w.a.admit_ms147_ordinary_data()?);

            let binding = make_binding_from_offer(&w.a, w.s.encode_head()?, 2, offered_rej).await?;
            assert_eq!(binding.held_offer, expected_rej);
            assert_eq!(binding.held_offer.offer_time, offer_time_rej);
            assert_eq!(binding.held_offer.original_deadline, deadline_rej);

            let report =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &binding)
                    .await;
            assert_eq!(
                report.held_offer_digest.as_deref(),
                Some(expected_rej.digest_hex().as_str())
            );
            assert_eq!(binding.held_offer, expected_rej);
            assert_eq!(binding.held_offer.offer_time, offer_time_rej);
            assert_eq!(binding.held_offer.original_deadline, deadline_rej);
            assert_eq!(binding.held_offer.source, SOURCE);
            assert_eq!(binding.held_offer.incarnation, 1);
            assert_eq!(binding.held_offer.tx, expected_rej.tx);
            assert!(matches!(
                report.outcome,
                VersionBarrierOutcome::Observed {
                    would_admit: true,
                    ..
                }
            ));

            // 3. Deadline before offer_time rejected at construction.
            let t_now = tokio::time::Instant::now();
            assert_eq!(
                HeldOffer::new(
                    SOURCE.to_owned(),
                    1,
                    make_ordinary_tx(3),
                    t_now + Duration::from_secs(5),
                    t_now,
                ),
                Err("held offer deadline precedes offer time")
            );

            // 4. Tampered future offer_time fails closed as InvalidEvidence.
            let mut b_future = binding.clone();
            b_future.held_offer.offer_time = tokio::time::Instant::now() + Duration::from_secs(60);
            assert_eq!(
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &b_future)
                    .await
                    .outcome,
                VersionBarrierOutcome::InvalidEvidence {
                    reason: "invalid held offer or source cut binding"
                }
            );

            let _ = w.a.close().await;
            Ok(())
        })
        .await
}

#[tokio::test]
async fn ms153a2_exposure_underflow_fails_closed() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms153a2_exposure_underflow_fails_closed")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let out = child("ms153a2_exposure_underflow")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                let report = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || !report.contains("1 passed") {
                    return Err(format!(
                        "ms153a2 exposure underflow child {}: {report}",
                        out.status
                    )
                    .into());
                }
                Ok(())
            },
        );
    }

    subscription::configure(Some(ApplicationQuery::Semi))?;
    let store = Arc::new(Store::default());
    MEMORY
        .scope(store.clone(), async {
            let w = seed_writer_32().await?;
            w.a.set_test_version_ledger(127)?;
            let offer_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let binding = make_binding(
                &w.a,
                w.s.encode_head()?,
                1,
                make_ordinary_tx(2),
                offer_deadline,
            )
            .await?;

            // 1. Exposure objects underflow (dispatched.objects < confirmed.objects).
            w.a.set_test_exposure_raw(1, 100, 2, 50)?;
            let err_obj =
                w.a.test_observe_pool_headroom()
                    .expect_err("objects underflow must fail closed");
            assert!(
                err_obj.to_string().contains("exposure objects underflow"),
                "unexpected error: {err_obj}"
            );
            let r_obj =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &binding)
                    .await;
            assert_eq!(
                r_obj.outcome,
                VersionBarrierOutcome::InvalidEvidence {
                    reason: "physical accounting invalid"
                }
            );
            assert_eq!(r_obj.metadata_reads, 0);

            // 2. Exposure bytes underflow (dispatched.bytes < confirmed.bytes).
            w.a.set_test_exposure_raw(2, 50, 1, 100)?;
            let err_bytes =
                w.a.test_observe_pool_headroom()
                    .expect_err("bytes underflow must fail closed");
            assert!(
                err_bytes.to_string().contains("exposure bytes underflow"),
                "unexpected error: {err_bytes}"
            );
            let r_bytes =
                w.a.try_observe_version_barrier(VersionBarrierMode::Observe, &binding)
                    .await;
            assert_eq!(
                r_bytes.outcome,
                VersionBarrierOutcome::InvalidEvidence {
                    reason: "physical accounting invalid"
                }
            );
            assert_eq!(r_bytes.metadata_reads, 0);

            // 3. Exact equality (zero exposure) still succeeds.
            w.a.set_test_exposure_raw(2, 100, 2, 100)?;
            let ok_zero = w.a.test_observe_pool_headroom()?;
            assert_eq!(ok_zero.exposure_objects, 0);
            assert_eq!(ok_zero.exposure_bytes, 0);

            let _ = w.a.close().await;
            Ok(())
        })
        .await
}
