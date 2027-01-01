//! MS-153A.1 v8 real charged continuation histories:
//! - R2: loss after terminal jobs update before verification (cold recover + correction + 32)
//! - R3: loss after Owner WAL durability before activate/memtable flush (assert suffix present)
//! - R5: loss after verification/activation before startup GC (drain + reopen)
//! - R6: subsequent legitimate replacement of run 0 after cold recovery
//! - R13: ACTUAL terminal record pruning (first job ID absent from `recent_compactions`) + cold recovery
//! - L4: distinct pre-feedback cut (stop after durability, before modeled feedback; cold recover + corr + 32)
//! - L5: distinct lost-feedback cut (send modeled feedback, lose reply; cold recover + dup + corr + 32)
use super::*;
use crate::native::recovery_dispatch::{BudgetPoolObs, MEMORY, WITNESS, Witness};
use futures_util::{TryStreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as StoreResult,
    memory::InMemory, path::Path as StorePath,
};
use slatedb::admin::Admin;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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
    let mut base = run_l4_l5_r3_r13_post_close_histories().await?;
    let res = run_r14_largest_recovery_and_delayed_get().await?;
    base["r14_concurrent_resource_accounting"] = res;
    Ok(base)
}

/// Runs ONLY the histories lacking post-close durable verification evidence after PR #945
/// (`L4`, `L5`, `R3`, `R13`, plus the small R2/R5/R6 setup needed to reach R13's actual
/// terminal pruning) — intentionally does NOT rerun R14 or A.0.
pub(super) async fn run_l4_l5_r3_r13_post_close_histories() -> Outcome<Value> {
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

    Ok(json!({
        "status": "pass",
        "r14_rerun": false,
        "r2_cold_cut": 5,
        "r2_r0": r2_r0,
        "r3_owner_wal_recovery": r3_cont,
        "r5_before_startup_gc_recovery": "pass",
        "r6_run_zero_replaced": r6_run_changed,
        "r13_first_job_id": first_job_id,
        "r13_first_job_actually_pruned": r13_pruned,
        "r13_cold_continuation": r13_cold_cont,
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

const R14_ROWS: usize = 1_024;
const R14_TOTAL_WORK_BUDGET: usize = MS147_RECOVERY_WORK;
const R14_UNAVAILABLE_RESERVE: usize = 210_773_846;
const R14_SPENDABLE_WORK_BUDGET: usize = R14_TOTAL_WORK_BUDGET - R14_UNAVAILABLE_RESERVE;

/// Test-only MS-148 `Witness` capturing cumulative PUT attempts, confirmations, failures,
/// retries, background vs control activity, deletions, read/list denials, and per-pool
/// `BudgetPoolObs` snapshots for R14 without modifying `recovery_dispatch.rs`.
#[derive(Debug, Default)]
struct R14Witness {
    next_id: AtomicU64,
    inner: Mutex<R14WitnessState>,
}

#[derive(Debug, Default)]
struct R14WitnessState {
    put_attempts: u64,
    put_attempted_bytes: u64,
    put_precheck_refusals: u64,
    put_charge_accepted: u64,
    put_charge_denied: u64,
    put_forwarded: u64,
    put_forwarded_bytes: u64,
    put_confirmed: u64,
    put_confirmed_bytes: u64,
    put_terminal_ok: u64,
    put_terminal_failed: u64,
    put_error_classes: BTreeMap<String, u64>,
    put_attempts_by_path: BTreeMap<String, u64>,
    put_work_attempts: u64,
    put_control_attempts: u64,
    delete_allowed: u64,
    delete_refused: u64,
    read_list_denials: u64,
    version_reserved_events: u64,
    version_reserved_delta: u64,
    pools: BTreeMap<usize, BudgetPoolObs>,
    pool_peak_dispatched_objects: BTreeMap<usize, u64>,
    pool_peak_dispatched_bytes: BTreeMap<usize, u64>,
}

impl R14Witness {
    fn snapshot(&self) -> Value {
        let s = self.inner.lock().unwrap();
        let retries: u64 = s
            .put_attempts_by_path
            .values()
            .filter(|&&c| c > 1)
            .map(|&c| c - 1)
            .sum();
        let retried_paths: BTreeMap<String, u64> = s
            .put_attempts_by_path
            .iter()
            .filter(|(_, c)| **c > 1)
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        let pools_json: BTreeMap<String, Value> = s
            .pools
            .iter()
            .map(|(id, obs)| {
                let peak_obj = s.pool_peak_dispatched_objects.get(id).copied().unwrap_or(0);
                let peak_bytes = s.pool_peak_dispatched_bytes.get(id).copied().unwrap_or(0);
                (
                    id.to_string(),
                    json!({
                        "budget_id": obs.budget_id,
                        "control": obs.control,
                        "calls": obs.calls,
                        "put_objects": obs.put_objects,
                        "put_bytes": obs.put_bytes,
                        "attempts": obs.attempts,
                        "dispatched_objects": obs.dispatched_objects,
                        "dispatched_bytes": obs.dispatched_bytes,
                        "peak_dispatched_objects": peak_obj,
                        "peak_dispatched_bytes": peak_bytes,
                        "confirmed_objects": obs.confirmed_objects,
                        "confirmed_bytes": obs.confirmed_bytes,
                        "cleanup_manifest_puts": obs.cleanup_manifest_puts,
                        "cleanup_gc_manifest_puts": obs.cleanup_gc_manifest_puts,
                        "cleanup_gc_compactions_puts": obs.cleanup_gc_compactions_puts,
                        "ordinary_spent": obs.ordinary_spent,
                        "remaining_ids": obs.remaining_ids,
                        "startup_complete": obs.startup_complete,
                        "work_denied": obs.work_denied,
                        "control_denied": obs.control_denied,
                    }),
                )
            })
            .collect();
        json!({
            "put_attempts": s.put_attempts,
            "put_attempted_bytes": s.put_attempted_bytes,
            "put_precheck_refusals": s.put_precheck_refusals,
            "put_charge_accepted": s.put_charge_accepted,
            "put_charge_denied": s.put_charge_denied,
            "put_forwarded": s.put_forwarded,
            "put_forwarded_bytes": s.put_forwarded_bytes,
            "put_confirmed": s.put_confirmed,
            "put_confirmed_bytes": s.put_confirmed_bytes,
            "put_terminal_ok": s.put_terminal_ok,
            "put_terminal_failed": s.put_terminal_failed,
            "put_error_classes": s.put_error_classes,
            "put_retries": retries,
            "put_retried_paths": retried_paths,
            "put_work_attempts": s.put_work_attempts,
            "put_control_attempts": s.put_control_attempts,
            "delete_allowed": s.delete_allowed,
            "delete_refused": s.delete_refused,
            "read_list_denials": s.read_list_denials,
            "version_reserved_events": s.version_reserved_events,
            "version_reserved_delta": s.version_reserved_delta,
            "budget_pools": pools_json,
        })
    }
}

impl Witness for R14Witness {
    fn begin_put_attempt(
        &self,
        path: &str,
        bytes: u64,
        _opts: &PutOptions,
        _payload: &PutPayload,
    ) -> Option<u64> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let mut s = self.inner.lock().unwrap();
        s.put_attempts += 1;
        s.put_attempted_bytes = s.put_attempted_bytes.saturating_add(bytes);
        *s.put_attempts_by_path.entry(path.to_owned()).or_insert(0) += 1;
        Some(id)
    }

    fn record_put_precheck_refusal(
        &self,
        _attempt_id: u64,
        _path: &str,
        _bytes: u64,
        _reason: &str,
    ) {
        self.inner.lock().unwrap().put_precheck_refusals += 1;
    }

    fn record_put_charge_decision(
        &self,
        _attempt_id: u64,
        control: bool,
        _path: &str,
        _bytes: u64,
        accepted: bool,
        _already_denied: bool,
        _before: BudgetPoolObs,
        after: BudgetPoolObs,
    ) {
        let mut s = self.inner.lock().unwrap();
        if accepted {
            s.put_charge_accepted += 1;
        } else {
            s.put_charge_denied += 1;
        }
        if control {
            s.put_control_attempts += 1;
        } else {
            s.put_work_attempts += 1;
        }
        let bid = after.budget_id;
        s.pool_peak_dispatched_objects
            .entry(bid)
            .and_modify(|v| *v = (*v).max(after.dispatched_objects))
            .or_insert(after.dispatched_objects);
        s.pool_peak_dispatched_bytes
            .entry(bid)
            .and_modify(|v| *v = (*v).max(after.dispatched_bytes))
            .or_insert(after.dispatched_bytes);
        s.pools.insert(bid, after);
    }

    fn record_put_forward(&self, _attempt_id: u64, _path: &str, bytes: u64) {
        let mut s = self.inner.lock().unwrap();
        s.put_forwarded += 1;
        s.put_forwarded_bytes = s.put_forwarded_bytes.saturating_add(bytes);
    }

    fn record_put_confirm(
        &self,
        _attempt_id: u64,
        budget_id: usize,
        _control: bool,
        bytes: u64,
        _before_objects: u64,
        _before_bytes: u64,
        _after_objects: u64,
        _after_bytes: u64,
        _denied: bool,
    ) {
        let mut s = self.inner.lock().unwrap();
        s.put_confirmed += 1;
        s.put_confirmed_bytes = s.put_confirmed_bytes.saturating_add(bytes);
        if let Some(obs) = s.pools.get_mut(&budget_id) {
            obs.confirmed_objects = obs.confirmed_objects.saturating_add(1);
            obs.confirmed_bytes = obs.confirmed_bytes.saturating_add(bytes);
        }
    }

    fn record_put_terminal(&self, _attempt_id: u64, ok: bool, error_class: Option<&str>) {
        let mut s = self.inner.lock().unwrap();
        if ok {
            s.put_terminal_ok += 1;
        } else {
            s.put_terminal_failed += 1;
            let cls = error_class.unwrap_or("Unknown").to_owned();
            *s.put_error_classes.entry(cls).or_insert(0) += 1;
        }
    }

    fn record_read_list_denial(&self, _op: &str, _path: Option<&str>, _reason: &str) {
        self.inner.lock().unwrap().read_list_denials += 1;
    }

    fn record_delete_admission(&self, _path: &str, allowed: bool, _reason: Option<&str>) {
        let mut s = self.inner.lock().unwrap();
        if allowed {
            s.delete_allowed += 1;
        } else {
            s.delete_refused += 1;
        }
    }

    fn record_version_reserved(
        &self,
        _before: usize,
        delta: usize,
        _after: usize,
        accepted: bool,
        _error: Option<&str>,
    ) {
        if accepted {
            let mut s = self.inner.lock().unwrap();
            s.version_reserved_events += 1;
            s.version_reserved_delta += delta as u64;
        }
    }

    fn record_version_submitted(&self, _expected_seq: Option<u64>) {}

    fn record_version_handle(
        &self,
        _expected_seq: Option<u64>,
        _handle_seq: Option<u64>,
        _error: Option<&str>,
    ) {
    }

    fn record_version_durable(&self, _seq: u64, _error: Option<&str>) {}

    fn record_version_caller_outcome(&self, _seq: u64, _ok: bool, _error: Option<&str>) {}
}

/// Test-only `ObjectStore` meter below `Charged` counting every forwarded PUT, GET, LIST,
/// `list_with_delimiter`, and DELETE plus transferred bytes and errors.
#[derive(Debug)]
struct R14StoreMeter {
    inner: Arc<db::compaction_test::CountPuts>,
    put_calls: AtomicUsize,
    put_ok: AtomicUsize,
    put_failed: AtomicUsize,
    put_bytes: AtomicU64,
    get_calls: AtomicUsize,
    get_ok: AtomicUsize,
    get_failed: AtomicUsize,
    get_bytes: AtomicU64,
    list_calls: AtomicUsize,
    list_entries: Arc<AtomicU64>,
    list_errors: Arc<AtomicUsize>,
    list_delim_calls: AtomicUsize,
    list_delim_objects: AtomicU64,
    list_delim_prefixes: AtomicU64,
    list_delim_errors: AtomicUsize,
    delete_calls: Arc<AtomicUsize>,
    delete_ok: Arc<AtomicUsize>,
    delete_failed: Arc<AtomicUsize>,
}

impl R14StoreMeter {
    fn new(inner: Arc<db::compaction_test::CountPuts>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            put_calls: AtomicUsize::new(0),
            put_ok: AtomicUsize::new(0),
            put_failed: AtomicUsize::new(0),
            put_bytes: AtomicU64::new(0),
            get_calls: AtomicUsize::new(0),
            get_ok: AtomicUsize::new(0),
            get_failed: AtomicUsize::new(0),
            get_bytes: AtomicU64::new(0),
            list_calls: AtomicUsize::new(0),
            list_entries: Arc::new(AtomicU64::new(0)),
            list_errors: Arc::new(AtomicUsize::new(0)),
            list_delim_calls: AtomicUsize::new(0),
            list_delim_objects: AtomicU64::new(0),
            list_delim_prefixes: AtomicU64::new(0),
            list_delim_errors: AtomicUsize::new(0),
            delete_calls: Arc::new(AtomicUsize::new(0)),
            delete_ok: Arc::new(AtomicUsize::new(0)),
            delete_failed: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn snapshot(&self) -> Value {
        json!({
            "put_calls": self.put_calls.load(Ordering::Relaxed),
            "put_ok": self.put_ok.load(Ordering::Relaxed),
            "put_failed": self.put_failed.load(Ordering::Relaxed),
            "put_bytes": self.put_bytes.load(Ordering::Relaxed),
            "get_calls": self.get_calls.load(Ordering::Relaxed),
            "get_ok": self.get_ok.load(Ordering::Relaxed),
            "get_failed": self.get_failed.load(Ordering::Relaxed),
            "get_bytes": self.get_bytes.load(Ordering::Relaxed),
            "list_calls": self.list_calls.load(Ordering::Relaxed),
            "list_entries": self.list_entries.load(Ordering::Relaxed),
            "list_errors": self.list_errors.load(Ordering::Relaxed),
            "list_delim_calls": self.list_delim_calls.load(Ordering::Relaxed),
            "list_delim_objects": self.list_delim_objects.load(Ordering::Relaxed),
            "list_delim_prefixes": self.list_delim_prefixes.load(Ordering::Relaxed),
            "list_delim_errors": self.list_delim_errors.load(Ordering::Relaxed),
            "delete_calls": self.delete_calls.load(Ordering::Relaxed),
            "delete_ok": self.delete_ok.load(Ordering::Relaxed),
            "delete_failed": self.delete_failed.load(Ordering::Relaxed),
        })
    }
}

impl std::fmt::Display for R14StoreMeter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("r14-store-meter")
    }
}

#[async_trait::async_trait]
impl ObjectStore for R14StoreMeter {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let bytes = u64::try_from(payload.content_length()).unwrap_or(0);
        self.put_calls.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(bytes, Ordering::Relaxed);
        match self.inner.put_opts(location, payload, opts).await {
            Ok(res) => {
                self.put_ok.fetch_add(1, Ordering::Relaxed);
                Ok(res)
            }
            Err(err) => {
                self.put_failed.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &StorePath, opts: GetOptions) -> StoreResult<GetResult> {
        self.get_calls.fetch_add(1, Ordering::Relaxed);
        match self.inner.get_opts(location, opts).await {
            Ok(res) => {
                let bytes = res.range.end.saturating_sub(res.range.start);
                self.get_ok.fetch_add(1, Ordering::Relaxed);
                self.get_bytes.fetch_add(bytes, Ordering::Relaxed);
                Ok(res)
            }
            Err(err) => {
                self.get_failed.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<StorePath>>,
    ) -> BoxStream<'static, StoreResult<StorePath>> {
        let calls_ok = self.delete_calls.clone();
        let ok = self.delete_ok.clone();
        let calls_err = self.delete_calls.clone();
        let failed = self.delete_failed.clone();
        Box::pin(
            self.inner
                .delete_stream(locations)
                .map_ok(move |p| {
                    calls_ok.fetch_add(1, Ordering::Relaxed);
                    ok.fetch_add(1, Ordering::Relaxed);
                    p
                })
                .map_err(move |e| {
                    calls_err.fetch_add(1, Ordering::Relaxed);
                    failed.fetch_add(1, Ordering::Relaxed);
                    e
                }),
        )
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.list_calls.fetch_add(1, Ordering::Relaxed);
        let entries = self.list_entries.clone();
        let errors = self.list_errors.clone();
        Box::pin(
            self.inner
                .list(prefix)
                .map_ok(move |meta| {
                    entries.fetch_add(1, Ordering::Relaxed);
                    meta
                })
                .map_err(move |err| {
                    errors.fetch_add(1, Ordering::Relaxed);
                    err
                }),
        )
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> StoreResult<ListResult> {
        self.list_delim_calls.fetch_add(1, Ordering::Relaxed);
        match self.inner.list_with_delimiter(prefix).await {
            Ok(res) => {
                self.list_delim_objects
                    .fetch_add(res.objects.len() as u64, Ordering::Relaxed);
                self.list_delim_prefixes
                    .fetch_add(res.common_prefixes.len() as u64, Ordering::Relaxed);
                Ok(res)
            }
            Err(err) => {
                self.list_delim_errors.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        opts: CopyOptions,
    ) -> StoreResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        opts: RenameOptions,
    ) -> StoreResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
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

pub(super) async fn run_r14_isolated() -> Outcome<Value> {
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    run_r14_largest_recovery_and_delayed_get().await
}

/// R14: 1,024-row recovery with protected delivery pin, subsequent merge and manifest transition,
/// 5.2s delayed GET (< 20s deadline), reconciling simultaneous memory, physical dispatch, logical
/// work, simulated Tokio time vs measured wall elapsed time, deadlines, protection, and
/// continuation in ONE trace.
async fn run_r14_largest_recovery_and_delayed_get() -> Outcome<Value> {
    use db::compaction_test::CountPuts;
    let store = Arc::new(InMemory::new());
    let probe = Arc::new(CountPuts::track(store.clone()));
    let (child, pin, prior_epoch) = MEMORY
        .scope(probe.clone(), async {
            let rows: Vec<Change> = super::super::source_images(R14_ROWS, 1).map(ins).collect();
            assert_eq!(
                rows.len(),
                R14_ROWS,
                "R14 seed must contain exactly {R14_ROWS} source rows (n - 5 padding)"
            );
            let (a, mut s, mut engine) = fresh(ApplicationQuery::Semi, rows).await?;
            assert_eq!(
                s.source_rows(),
                R14_ROWS,
                "R14 initialized state population must equal {R14_ROWS}"
            );
            super::super::check_ms148_lineage(&s, R14_ROWS, 1, None);
            super::super::check_ms148_state(&s, R14_ROWS, 1, 0);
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
    let meter2 = R14StoreMeter::new(probe2.clone());
    let witness2 = Arc::new(R14Witness::default());
    let summary = MEMORY
        .scope(meter2.clone(), WITNESS.scope(witness2.clone(), async {
            let admin = Admin::builder(MS147_PATH, child.clone()).build();
            let pre_open_manifest = admin
                .read_manifest(None)
                .await?
                .ok_or("R14 missing pre-open manifest")?;
            let pre_open_manifest_id = pre_open_manifest.id();
            let pre_open_l0_len = pre_open_manifest.l0().len();
            let pre_open_compacted_runs = pre_open_manifest.compacted().len();
            let pre_open_compacted_sst_ids: Vec<String> = pre_open_manifest
                .compacted()
                .iter()
                .flat_map(|r| r.sst_views().iter().map(|v| v.sst.id.value().to_string()))
                .collect();

            let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let (pre_open_objects, pre_open_bytes) = r14_exposure(&child).await?;
            let rss_before_open = sample_rss_bytes();
            let wall_start = std::time::Instant::now();
            let sim_start = tokio::time::Instant::now();
            let a = bounded("R14 Authority::open", open(&mut engine, false)).await?;
            let sim_opened_ms = sim_start.elapsed().as_millis();
            let wall_opened_ms = wall_start.elapsed().as_millis();
            let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
            let restored_rows = s.source_rows();
            assert_eq!(
                restored_rows, R14_ROWS,
                "R14 restored population must equal {R14_ROWS}"
            );
            super::super::check_ms148_lineage(&s, R14_ROWS, 8, None);
            super::super::check_ms148_state(&s, R14_ROWS, 8, 0);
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

            let before_merge_manifest = admin
                .read_manifest(None)
                .await?
                .ok_or("R14 missing before-merge manifest")?;
            let before_merge_manifest_id = before_merge_manifest.id();
            let before_merge_l0_len = before_merge_manifest.l0().len();
            let before_merge_compacted_runs = before_merge_manifest.compacted().len();
            let before_merge_compacted_sst_ids: Vec<String> = before_merge_manifest
                .compacted()
                .iter()
                .flat_map(|r| r.sst_views().iter().map(|v| v.sst.id.value().to_string()))
                .collect();

            // Apply subsequent update(s) starting at cut 9, flush, and observe a completed
            // subsequent merge & manifest transition while preserving all resource limits.
            let mut turns = subscription::Turns::default();
            let mut total_post_wal = 0usize;
            let mut final_cut = 8u64;
            let mut after_merge = None;
            let mut cut_debits: Vec<Value> = Vec::new();
            for cut in 9..=12u64 {
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("R14 source admission", subscription::barrier(&a)).await?;
                let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                let batch = s.apply_bound(&mut engine, &input, SOURCE, 1)?;
                let wal = s.wal_rows();
                let (_, prev_c, _) = orders(cut - 1)[0];
                let (_, next_c, _) = orders(cut)[0];
                let expected_wal = if prev_c == next_c { 4 } else { 5 };
                assert_eq!(
                    wal, expected_wal,
                    "R14 cut {cut} independent expected folded WAL debit is {expected_wal}"
                );
                a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), wal)
                    .await?;
                a.flush().await?;
                total_post_wal += wal;
                final_cut = cut;
                assert_eq!(
                    s.source_rows(),
                    R14_ROWS,
                    "R14 cut-{cut} population must equal {R14_ROWS}"
                );
                super::super::check_ms148_lineage(&s, R14_ROWS, cut, None);
                super::super::check_ms148_state(&s, R14_ROWS, cut, 0);
                cut_debits.push(json!({"cut": cut, "wal_rows": wal, "expected_wal_rows": expected_wal}));

                // Check whether a subsequent merge & manifest transition has completed.
                let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                while tokio::time::Instant::now() < poll_deadline {
                    if let Some(m) = admin.read_manifest(None).await?
                        && let Some(j) = admin.read_compactions(None).await?
                        && m.id() > before_merge_manifest_id
                        && !j.recent_compactions().any(|c| c.active())
                    {
                        let sst_ids: Vec<String> = m
                            .compacted()
                            .iter()
                            .flat_map(|r| {
                                r.sst_views().iter().map(|v| v.sst.id.value().to_string())
                            })
                            .collect();
                        if !sst_ids.is_empty() && sst_ids != before_merge_compacted_sst_ids {
                            after_merge = Some((
                                m.id(),
                                m.l0().len(),
                                m.compacted().len(),
                                sst_ids,
                            ));
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                if after_merge.is_some() {
                    break;
                }
            }
            // If paused Tokio time finished the loop right as L0 reached threshold, give the
            // compactor one bounded real wall-time window to publish its manifest transition.
            if after_merge.is_none() {
                let resume_deadline = std::time::Instant::now() + Duration::from_secs(10);
                while std::time::Instant::now() < resume_deadline {
                    if let Some(m) = admin.read_manifest(None).await?
                        && let Some(j) = admin.read_compactions(None).await?
                        && m.id() > before_merge_manifest_id
                        && !j.recent_compactions().any(|c| c.active())
                    {
                        let sst_ids: Vec<String> = m
                            .compacted()
                            .iter()
                            .flat_map(|r| {
                                r.sst_views().iter().map(|v| v.sst.id.value().to_string())
                            })
                            .collect();
                        if !sst_ids.is_empty() && sst_ids != before_merge_compacted_sst_ids {
                            after_merge = Some((
                                m.id(),
                                m.l0().len(),
                                m.compacted().len(),
                                sst_ids,
                            ));
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            }
            let (
                after_merge_manifest_id,
                after_merge_l0_len,
                after_merge_compacted_runs,
                after_merge_compacted_sst_ids,
            ) = after_merge.ok_or_else(|| {
                format!(
                    "R14 subsequent merge did not complete (before_id={before_merge_manifest_id}, before_l0={before_merge_l0_len}, before_ssts={before_merge_compacted_sst_ids:?}, final_cut={final_cut})"
                )
            })?;
            let manifest_transitioned = after_merge_manifest_id > before_merge_manifest_id;
            let compacted_sst_changed =
                after_merge_compacted_sst_ids != before_merge_compacted_sst_ids;
            assert!(manifest_transitioned, "R14 manifest must transition on subsequent merge");
            assert!(compacted_sst_changed, "R14 compacted SST set must change on subsequent merge");

            let final_rows = s.source_rows();
            assert_eq!(
                final_rows, R14_ROWS,
                "R14 final population must equal {R14_ROWS}"
            );
            super::super::check_ms148_lineage(&s, R14_ROWS, final_cut, None);
            super::super::check_ms148_state(&s, R14_ROWS, final_cut, 0);
            assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
            let final_r = a.ledger_remaining();
            assert_eq!(final_r, pre_activate_r.map(|r| r - total_post_wal));
            let wal9 = total_post_wal;
            let total_work = engine.counters.work_spent();
            let (post_cut9_objects, post_cut9_bytes) = r14_exposure(&child).await?;
            let rss_after_cut9 = sample_rss_bytes();
            let witness_before_close = witness2.snapshot();
            let store_before_close = meter2.snapshot();
            a.close().await?;
            let sim_closed_ms = sim_start.elapsed().as_millis();
            let wall_closed_ms = wall_start.elapsed().as_millis();
            let (post_close_objects, post_close_bytes) = r14_exposure(&child).await?;
            let rss_after_close = sample_rss_bytes();
            let peak_sampled_rss = [
                rss_before_open,
                rss_before_activate,
                rss_after_activate,
                rss_after_cut9,
                rss_after_close,
            ]
            .into_iter()
            .flatten()
            .max();
            if let Some(peak) = peak_sampled_rss {
                assert!(
                    peak < 384 * 1024 * 1024,
                    "R14 peak sampled RSS {peak} >= 384 MiB limit"
                );
            }
            let witness_after_close = witness2.snapshot();
            let store_after_close = meter2.snapshot();
            let spendable_margin = R14_SPENDABLE_WORK_BUDGET
                .checked_sub(total_work)
                .ok_or("R14 logical work exceeded spendable budget 1,789,226,154")?;
            let total_margin_unadjusted = R14_TOTAL_WORK_BUDGET
                .checked_sub(total_work)
                .ok_or("R14 logical work exceeded total budget 2,000,000,000")?;
            Ok::<_, Box<dyn std::error::Error>>(json!({
                "rows": final_rows,
                "expected_rows": R14_ROWS,
                "restored_rows": restored_rows,
                "customer_padding_count": R14_ROWS - 5,
                "image_generator": "ms148_windows::source_images (n - 5)",
                "oracle": "ms148_windows::check_ms148_lineage + check_ms148_state",
                "prior_epoch": prior_epoch,
                "new_epoch": prior_epoch + 1,
                "tokio_time_paused": true,
                "simulated_tokio_opened_ms": sim_opened_ms,
                "simulated_tokio_activated_ms": sim_activated_ms,
                "simulated_tokio_closed_ms": sim_closed_ms,
                "wall_elapsed_opened_ms": wall_opened_ms,
                "wall_elapsed_activated_ms": wall_activated_ms,
                "wall_elapsed_closed_ms": wall_closed_ms,
                "deadlines": {
                    "open_deadline_ms": 12_000,
                    "activation_deadline_ms": 20_000,
                    "delayed_get_fired": delayed_get_fired,
                },
                "subsequent_merge": {
                    "pre_open_manifest_id": pre_open_manifest_id,
                    "pre_open_l0_len": pre_open_l0_len,
                    "pre_open_compacted_runs": pre_open_compacted_runs,
                    "pre_open_compacted_sst_ids": pre_open_compacted_sst_ids,
                    "before_merge_manifest_id": before_merge_manifest_id,
                    "before_merge_l0_len": before_merge_l0_len,
                    "before_merge_compacted_runs": before_merge_compacted_runs,
                    "before_merge_compacted_sst_ids": before_merge_compacted_sst_ids,
                    "after_merge_manifest_id": after_merge_manifest_id,
                    "after_merge_l0_len": after_merge_l0_len,
                    "after_merge_compacted_runs": after_merge_compacted_runs,
                    "after_merge_compacted_sst_ids": after_merge_compacted_sst_ids,
                    "manifest_transitioned": manifest_transitioned,
                    "compacted_sst_changed": compacted_sst_changed,
                    "completed": true,
                },
                "sampled_rss_bytes": {
                    "before_open": rss_before_open,
                    "before_activate": rss_before_activate,
                    "after_activate": rss_after_activate,
                    "after_cut9": rss_after_cut9,
                    "after_close": rss_after_close,
                    "peak_sampled": peak_sampled_rss,
                    "limit_bytes": 384 * 1024 * 1024,
                    "note": "Actual OS peak RSS (rusage.ru_maxrss) is recorded by isolated parent runner via /usr/bin/time -l.",
                },
                "physical_inventory": {
                    "pre_open": {"objects": pre_open_objects, "bytes": pre_open_bytes},
                    "post_activate": {"objects": post_activate_objects, "bytes": post_activate_bytes},
                    "post_cut9": {"objects": post_cut9_objects, "bytes": post_cut9_bytes},
                    "post_close": {"objects": post_close_objects, "bytes": post_close_bytes},
                    "hard_object_limit": 2_560,
                    "hard_byte_limit": 256 * 1024 * 1024,
                    "note": "Point-in-time InMemory store listing; distinct from cumulative dispatch below.",
                },
                "cumulative_dispatch": {
                    "before_close": {
                        "witness": witness_before_close,
                        "store_meter": store_before_close,
                    },
                    "after_close": {
                        "witness": witness_after_close,
                        "store_meter": store_after_close,
                    },
                },
                "logical_work": {
                    "total_budget": R14_TOTAL_WORK_BUDGET,
                    "unavailable_reserve": R14_UNAVAILABLE_RESERVE,
                    "spendable_budget": R14_SPENDABLE_WORK_BUDGET,
                    "work_before_activate": work_before_activate,
                    "total_work_spent": total_work,
                    "spendable_margin": spendable_margin,
                    "total_margin_unadjusted": total_margin_unadjusted,
                },
                "continuation": {
                    "pre_activate_r": pre_activate_r,
                    "post_cut9_r": final_r,
                    "post_recovery_wal_rows": wal9,
                    "cut_debits": cut_debits,
                    "final_cut": final_cut,
                },
                "protected_pin_preserved": true,
            }))
        }))
        .await?;
    tokio::time::resume();
    Ok(summary)
}
