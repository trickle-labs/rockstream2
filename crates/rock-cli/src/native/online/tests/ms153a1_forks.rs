//! MS-153A.1 v8 real charged submission-cut forks (L1, L2, L3) and real
//! C4a/C4b crash-cut forks (including R1 terminal `Failed` check and R4 recovery
//! from the resulting prefix after interrupted verification).
//!
//! Every L1/L2/L3 fork exercises the ACTUAL Rockstream reservation and charged
//! dispatch path (`Authority::commit_with_wal_rows` inside `MEMORY` + `WITNESS`),
//! verifies exact cold recovery before new input, reoffers/deduplicates cut 2,
//! applies the distinguishing cut-3 correction, and applies 32 subsequent changes.
use super::super::meter::Store;
use super::*;
use crate::native::db::inherited;
use crate::native::recovery_dispatch::{BudgetPoolObs, MEMORY, WITNESS, Witness};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Isolated test-only `Witness` scoped strictly to `verify_post_close_durable` so
/// disposable-fork reopen/drain/close operations never leak into the caller's `WITNESS`
/// (e.g. a recorded `ms153a0::recorder::Recorder` branch, inventory, or sealed ledger).
#[derive(Debug, Default)]
struct ForkWitness {
    next_id: AtomicU64,
    inner: Mutex<ForkWitnessState>,
}

#[derive(Debug, Default)]
struct ForkWitnessState {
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
    delete_allowed: u64,
    delete_refused: u64,
    read_list_denials: u64,
    version_reserved_events: u64,
    version_reserved_delta: u64,
    version_submitted: u64,
    version_handle: u64,
    version_durable: u64,
    version_caller_outcome: u64,
}

impl ForkWitness {
    fn snapshot(&self) -> Value {
        let s = self.inner.lock().unwrap();
        assert_eq!(
            s.put_attempts,
            s.put_precheck_refusals + s.put_charge_accepted + s.put_charge_denied,
            "fork_witness: put_attempts accounting mismatch"
        );
        assert!(
            s.put_charge_accepted >= s.put_forwarded,
            "fork_witness: put_forwarded ({}) exceeded put_charge_accepted ({})",
            s.put_forwarded,
            s.put_charge_accepted
        );
        assert!(
            s.put_forwarded >= s.put_confirmed,
            "fork_witness: put_confirmed ({}) exceeded put_forwarded ({})",
            s.put_confirmed,
            s.put_forwarded
        );
        assert_eq!(
            s.put_attempts,
            s.put_terminal_ok + s.put_terminal_failed,
            "fork_witness: put_terminal accounting mismatch"
        );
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
            "delete_allowed": s.delete_allowed,
            "delete_refused": s.delete_refused,
            "read_list_denials": s.read_list_denials,
            "version_reserved_events": s.version_reserved_events,
            "version_reserved_delta": s.version_reserved_delta,
            "version_submitted": s.version_submitted,
            "version_handle": s.version_handle,
            "version_durable": s.version_durable,
            "version_caller_outcome": s.version_caller_outcome,
            "reconciled": true,
        })
    }

    fn total_events(&self) -> u64 {
        let s = self.inner.lock().unwrap();
        s.put_attempts
            + s.delete_allowed
            + s.delete_refused
            + s.read_list_denials
            + s.version_reserved_events
            + s.version_submitted
            + s.version_handle
            + s.version_durable
            + s.version_caller_outcome
    }
}

impl Witness for ForkWitness {
    fn begin_put_attempt(
        &self,
        _path: &str,
        bytes: u64,
        _opts: &object_store::PutOptions,
        _payload: &object_store::PutPayload,
    ) -> Option<u64> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let mut s = self.inner.lock().unwrap();
        s.put_attempts += 1;
        s.put_attempted_bytes += bytes;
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
        _control: bool,
        _path: &str,
        _bytes: u64,
        accepted: bool,
        _already_denied: bool,
        _before: BudgetPoolObs,
        _after: BudgetPoolObs,
    ) {
        let mut s = self.inner.lock().unwrap();
        if accepted {
            s.put_charge_accepted += 1;
        } else {
            s.put_charge_denied += 1;
        }
    }

    fn record_put_forward(&self, _attempt_id: u64, _path: &str, bytes: u64) {
        let mut s = self.inner.lock().unwrap();
        s.put_forwarded += 1;
        s.put_forwarded_bytes += bytes;
    }

    fn record_put_confirm(
        &self,
        _attempt_id: u64,
        _budget_id: usize,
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
        s.put_confirmed_bytes += bytes;
    }

    fn record_put_terminal(&self, _attempt_id: u64, ok: bool, _error_class: Option<&str>) {
        let mut s = self.inner.lock().unwrap();
        if ok {
            s.put_terminal_ok += 1;
        } else {
            s.put_terminal_failed += 1;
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
        _accepted: bool,
        _error: Option<&str>,
    ) {
        let mut s = self.inner.lock().unwrap();
        s.version_reserved_events += 1;
        s.version_reserved_delta += delta as u64;
    }

    fn record_version_submitted(&self, _expected_seq: Option<u64>) {
        self.inner.lock().unwrap().version_submitted += 1;
    }

    fn record_version_handle(
        &self,
        _expected_seq: Option<u64>,
        _handle_seq: Option<u64>,
        _error: Option<&str>,
    ) {
        self.inner.lock().unwrap().version_handle += 1;
    }

    fn record_version_durable(&self, _seq: u64, _error: Option<&str>) {
        self.inner.lock().unwrap().version_durable += 1;
    }

    fn record_version_caller_outcome(&self, _seq: u64, _ok: bool, _error: Option<&str>) {
        self.inner.lock().unwrap().version_caller_outcome += 1;
    }
}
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

/// Pure independent inventory exposure check (objects < 2,560 and bytes < 256 MiB).
async fn physical_exposure(store: &InMemory) -> Outcome<(usize, u64)> {
    let mut objects = 0usize;
    let mut bytes = 0u64;
    let mut list = store.list(None);
    while let Some(meta) = list.try_next().await? {
        objects += 1;
        bytes = bytes
            .checked_add(meta.size)
            .ok_or("inventory byte overflow")?;
    }
    assert!(
        objects < 2_560,
        "physical inventory objects {objects} >= hard limit 2560"
    );
    assert!(
        bytes < 256 * 1024 * 1024,
        "physical inventory bytes {bytes} >= hard limit 256 MiB"
    );
    Ok((objects, bytes))
}

/// Independently derive the exact folded WAL debit for an order-101 update from
/// `prev_cut` to `next_cut`, without consulting product `State::wal_rows()`.
/// - Duplicate/reoffer (`prev_cut == next_cut`): 0 rows
/// - Same customer (amount change only): 1 O + 1 S + 1 P + 1 `0head` = 4 rows
/// - Customer/region move (`cut % 32 == 0` or `cut % 32 == 1`): 1 O + 2 S + 1 P + 1 `0head` = 5 rows
fn expected_folded_wal_debit(prev_cut: u64, next_cut: u64) -> usize {
    if prev_cut == next_cut {
        return 0;
    }
    let (_, prev_c, _) = orders(prev_cut)[0];
    let (_, next_c, _) = orders(next_cut)[0];
    if prev_c == next_c { 4 } else { 5 }
}

/// Independently construct the exact canonical `(SourceEnd, xid, changes)` receipt at `cut`.
/// For MS-147 seed (`cut == 1`), `sequence == 1` stores `SeedReceipt` separately and the head
/// receipt holds an empty change list with `xid == 0`. For every subsequent update (`cut >= 2`),
/// the receipt carries the exact `xid == cut` and normalized change `[upd(changing(cut-1), changing(cut))]`.
fn expected_receipt(cut: u64) -> Value {
    if cut == 1 {
        json!([1u64, 0u32, []])
    } else {
        json!([
            cut,
            u32::try_from(cut).expect("cut fits u32 xid"),
            [upd(changing(cut - 1), changing(cut))]
        ])
    }
}

/// Independently construct the exact canonical source image set at `cut` for the 32-row fixture,
/// reusing the MS-148 `n - 5` image generator (`ms148_windows::source_images`).
fn expected_source_images(cut: u64) -> Vec<Value> {
    let mut rows: Vec<Value> = super::super::source_images(32, cut)
        .map(|r| serde_json::to_value(r).expect("Row serializes"))
        .collect();
    rows.sort_by_key(|v| v.to_string());
    rows
}

/// Pure fallible v8 §5 oracle checker (used by both live continuation tests and negative controls).
#[allow(clippy::too_many_arguments)]
fn check_oracle_at_cut(
    lin: &Value,
    bags: &[(&str, &Value)],
    state_cut: u64,
    pending_tail_len: Option<usize>,
    cut: u64,
    expected_images: &[Value],
    expected_source: &str,
    expected_mapping: u8,
    expected_r: Option<usize>,
    actual_r: Option<usize>,
    expected_wal_debit: Option<usize>,
    actual_wal_debit: Option<usize>,
    label: &str,
) -> Result<(), String> {
    if state_cut != cut {
        return Err(format!(
            "{label}: cut mismatch (expected {cut}, got {state_cut})"
        ));
    }
    if pending_tail_len.is_some() {
        return Err(format!(
            "{label}: unexpected pending Build tail ({pending_tail_len:?})"
        ));
    }
    if lin["source"] != json!(expected_source) {
        return Err(format!(
            "{label}: source identity mismatch (expected {expected_source:?}, got {})",
            lin["source"]
        ));
    }
    if lin["orders_source"] != json!(expected_source) {
        return Err(format!(
            "{label}: orders_source mismatch (expected {expected_source:?}, got {})",
            lin["orders_source"]
        ));
    }
    if lin["r3_source"] != json!(expected_source) {
        return Err(format!(
            "{label}: r3_source mismatch (expected {expected_source:?}, got {})",
            lin["r3_source"]
        ));
    }
    if lin["mapping"] != json!(expected_mapping) {
        return Err(format!(
            "{label}: mapping mismatch (expected {expected_mapping}, got {})",
            lin["mapping"]
        ));
    }
    if lin["cut"] != json!(cut) {
        return Err(format!(
            "{label}: lineage cut mismatch (expected {cut}, got {})",
            lin["cut"]
        ));
    }
    let exp_receipt = expected_receipt(cut);
    if lin["receipt"] != exp_receipt {
        return Err(format!(
            "{label}: receipt mismatch (expected {exp_receipt}, got {})",
            lin["receipt"]
        ));
    }
    if lin["floor"] != json!(cut) {
        return Err(format!(
            "{label}: floor mismatch (expected {cut}, got {})",
            lin["floor"]
        ));
    }
    if !lin["gap"].is_null() {
        return Err(format!("{label}: unexpected gap ({})", lin["gap"]));
    }
    if !lin["gaps"].is_null() && lin["gaps"].as_array().is_some_and(|g| !g.is_empty()) {
        return Err(format!("{label}: unexpected gaps ({})", lin["gaps"]));
    }
    if lin["sequence"].as_u64().is_none_or(|s| s < 1) {
        return Err(format!(
            "{label}: invalid ownership sequence ({})",
            lin["sequence"]
        ));
    }

    // Exact source image set comparison (not just count).
    let mut actual_images = lin["images"]
        .as_array()
        .cloned()
        .ok_or_else(|| format!("{label}: missing images array"))?;
    actual_images.sort_by_key(|v| v.to_string());
    if actual_images.len() != expected_images.len() {
        return Err(format!(
            "{label}: image count mismatch (expected {}, got {})",
            expected_images.len(),
            actual_images.len()
        ));
    }
    if actual_images != expected_images {
        return Err(format!(
            "{label}: exact source image set mismatch at cut {cut}"
        ));
    }

    // Independently expected result bags: sales, orders, r2, r3, r4, r5.
    let expected_sales = sales_rows(cut);
    let mut expected_orders: Vec<(i64, i64, i64)> = orders(cut)
        .into_iter()
        .map(|(oid, _cid, cents)| (oid, cents, cents))
        .collect();
    expected_orders.sort_by_key(|(oid, _, _)| *oid);
    let expected_counts: Vec<(&'static str, i64)> =
        expected_sales.iter().map(|(r, n, _)| (*r, *n)).collect();
    let expected_sums: Vec<(&'static str, &str)> = expected_sales
        .iter()
        .map(|(r, _, s)| (*r, s.as_str()))
        .collect();

    let bag_map: BTreeMap<&str, &Value> = bags.iter().copied().collect();
    for (name, expected_rows) in [
        ("sales", json!(expected_sales)),
        ("orders", json!(expected_orders)),
        ("r2", json!(expected_counts)),
        ("r3", json!(expected_sums)),
        ("r4", json!(expected_counts)),
        ("r5", json!(expected_sums)),
    ] {
        let val = bag_map
            .get(name)
            .ok_or_else(|| format!("{label}: missing result bag {name}"))?;
        if val["status"] != "active" {
            return Err(format!("{label}: base bag {name} not active"));
        }
        if val["cut"] != json!(cut) {
            return Err(format!("{label}: base bag {name} cut mismatch"));
        }
        if val["rows"] != expected_rows {
            return Err(format!(
                "{label}: base bag {name} rows mismatch at cut {cut}"
            ));
        }
    }

    if let Some(exp_wal) = expected_wal_debit
        && actual_wal_debit != Some(exp_wal)
    {
        return Err(format!(
            "{label}: folded WAL debit mismatch at cut {cut} (expected {exp_wal}, got {actual_wal_debit:?})"
        ));
    }

    if let Some(exp_r) = expected_r
        && actual_r != Some(exp_r)
    {
        return Err(format!(
            "{label}: ledger remaining mismatch at cut {cut} (expected {exp_r}, got {actual_r:?})"
        ));
    }
    Ok(())
}

/// Pure independent verification of the v8 §5 oracle at `cut`.
#[allow(clippy::too_many_arguments)]
fn verify_oracle_at_cut(
    state: &State,
    cut: u64,
    expected_images: &[Value],
    expected_r: Option<usize>,
    actual_r: Option<usize>,
    expected_wal_debit: Option<usize>,
    actual_wal_debit: Option<usize>,
    label: &str,
) {
    verify_oracle_at_cut_with_pending(
        state,
        cut,
        expected_images,
        expected_r,
        actual_r,
        expected_wal_debit,
        actual_wal_debit,
        None,
        label,
    );
}

#[allow(clippy::too_many_arguments)]
fn verify_oracle_at_cut_with_pending(
    state: &State,
    cut: u64,
    expected_images: &[Value],
    expected_r: Option<usize>,
    actual_r: Option<usize>,
    expected_wal_debit: Option<usize>,
    actual_wal_debit: Option<usize>,
    expected_pending_tail_len: Option<usize>,
    label: &str,
) {
    assert_eq!(
        state.pending_tail_len(),
        expected_pending_tail_len,
        "{label}: pending Build tail mismatch"
    );
    let lin = state.lineage();
    let sales = state.read("sales");
    let orders_res = state.read("orders");
    let r2 = state.read("r2");
    let r3 = state.read("r3");
    let r4 = state.read("r4");
    let r5 = state.read("r5");
    let bags = [
        ("sales", &sales),
        ("orders", &orders_res),
        ("r2", &r2),
        ("r3", &r3),
        ("r4", &r4),
        ("r5", &r5),
    ];
    // `check_oracle_at_cut` rejects any unexpected pending tail (`Some(_)`).
    // When `expected_pending_tail_len` is `Some(_)`, we already asserted the exact
    // length above; pass `None` here so all other §5 oracle predicates still run.
    check_oracle_at_cut(
        &lin,
        &bags,
        state.cut.0,
        None,
        cut,
        expected_images,
        SOURCE,
        1,
        expected_r,
        actual_r,
        expected_wal_debit,
        actual_wal_debit,
        label,
    )
    .unwrap_or_else(|e| panic!("{e}"));
}

async fn verify_post_close_durable(
    child: &InMemory,
    end_cut: u64,
    closed_e0_r: usize,
) -> Outcome<Value> {
    verify_post_close_durable_with_obligations(child, end_cut, closed_e0_r, None, None).await
}

async fn verify_post_close_durable_with_obligations(
    child: &InMemory,
    end_cut: u64,
    closed_e0_r: usize,
    expected_pending_tail_len: Option<usize>,
    expected_protected_pin: Option<(u64, &Value)>,
) -> Outcome<Value> {
    // Snapshot parent inventory before forking so we prove the disposable fork
    // never mutates the closed store.
    let (parent_objects_before, parent_bytes_before) = physical_exposure(child).await?;
    // Reopen a disposable fork of the closed store with BOTH `MEMORY` and `WITNESS`
    // isolated so fork open/drain/close operations can never contaminate any outer
    // recorded branch, inventory, or sealed ledger.
    let post_fork = Arc::new(child.fork());
    let fork_witness = Arc::new(ForkWitness::default());
    let (recovery_path, pin_verified) = Box::pin(MEMORY.scope(
        post_fork.clone(),
        WITNESS.scope(
            fork_witness.clone(),
            Box::pin(async {
                let mut post_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                let (post_a, mut post_e, recovery_path) =
                    match Box::pin(open(&mut post_e, false)).await {
                        Ok(a) => (a, post_e, "direct_open"),
                        Err(err) if err.to_string().contains("exclusive native drain") => {
                            let mut d_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                            Box::pin(db::drain(
                                Supervisor::explicit(0, "test", QUERY).dispatch()?,
                                &mut d_e,
                                Some(5),
                            ))
                            .await?;
                            let mut o_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                            (
                                Box::pin(open(&mut o_e, false)).await?,
                                o_e,
                                "drain_then_open",
                            )
                        }
                        Err(err) => return Err(err),
                    };
                let mut post_s = Box::pin(State::restore_overlap_ms146(
                    &post_a.db,
                    &mut post_e,
                    5,
                    FORMAT,
                ))
                .await?;
                assert_eq!(
                    post_s.source_rows(),
                    32,
                    "post_close_durable: source row population mismatch"
                );
                verify_oracle_at_cut(
                    &post_s,
                    end_cut,
                    &expected_source_images(end_cut),
                    Some(closed_e0_r),
                    post_a.ledger_remaining(),
                    None,
                    None,
                    "post_close_durable",
                );
                assert_eq!(
                    post_s.pending_tail_len(),
                    expected_pending_tail_len,
                    "post_close_durable: pending Build tail mismatch"
                );
                let pin_verified = if let Some((pin_id, expected_pin)) = expected_protected_pin {
                    let post_pin =
                        subscription::request(&post_a, &mut post_s, &format!("protected {pin_id}"))
                            .await?;
                    assert_eq!(
                        &post_pin, expected_pin,
                        "post_close_durable: protected delivery pin {pin_id} mismatch"
                    );
                    true
                } else {
                    false
                };
                Box::pin(post_a.close()).await?;
                Ok::<_, Box<dyn std::error::Error>>((recovery_path, pin_verified))
            }),
        ),
    ))
    .await?;

    let (parent_objects_after, parent_bytes_after) = physical_exposure(child).await?;
    assert_eq!(
        (parent_objects_after, parent_bytes_after),
        (parent_objects_before, parent_bytes_before),
        "post_close_durable: parent store inventory changed across disposable fork verification"
    );
    let (fork_objects_after, fork_bytes_after) = physical_exposure(&post_fork).await?;
    let witness_summary = fork_witness.snapshot();
    Ok(json!({
        "isolated_memory": true,
        "isolated_witness": true,
        "recovery_path": recovery_path,
        "parent_inventory_unchanged": true,
        "parent_objects": parent_objects_after,
        "parent_bytes": parent_bytes_after,
        "fork_objects_after": fork_objects_after,
        "fork_bytes_after": fork_bytes_after,
        "protected_pin_verified": pin_verified,
        "witness": witness_summary,
    }))
}

/// Shared cold object-only recovery + pre-input oracle + optional duplicate reoffer
/// + distinguishing correction + 32 subsequent changes.
pub(super) async fn recover_and_continue_32(
    child: Arc<InMemory>,
    expected_cut: u64,
    expected_r0: usize,
    reoffer_cut2_as_dup: bool,
    reoffer_cut2_fresh: bool,
    correction_cut: u64,
) -> Outcome<Value> {
    recover_and_continue_32_inner(
        child,
        expected_cut,
        expected_r0,
        reoffer_cut2_as_dup,
        reoffer_cut2_fresh,
        correction_cut,
        None,
        None,
    )
    .await
}

pub(super) async fn recover_and_continue_32_with_post_verify(
    child: Arc<InMemory>,
    expected_cut: u64,
    expected_r0: usize,
    reoffer_cut2_as_dup: bool,
    reoffer_cut2_fresh: bool,
    correction_cut: u64,
    assert_absorbed_job_failed: Option<&str>,
) -> Outcome<Value> {
    recover_and_continue_32_inner(
        child,
        expected_cut,
        expected_r0,
        reoffer_cut2_as_dup,
        reoffer_cut2_fresh,
        correction_cut,
        assert_absorbed_job_failed,
        None,
    )
    .await
}

/// Variant that records child cold recovery, `ColdReset`, duplicate/reoffer, correction,
/// and 32 subsequent changes on a dedicated `child_branch` inside `rec`.
pub(super) async fn recover_and_continue_32_recorded(
    child_raw: Arc<InMemory>,
    rec: Arc<super::ms153a0::recorder::Recorder>,
    child_branch: u64,
    predecessor_epoch: u64,
    closed_unbound_b: usize,
    expected_cut: u64,
    expected_r0: usize,
    reoffer_cut2_as_dup: bool,
    reoffer_cut2_fresh: bool,
    correction_cut: u64,
) -> Outcome<Value> {
    recover_and_continue_32_inner(
        child_raw,
        expected_cut,
        expected_r0,
        reoffer_cut2_as_dup,
        reoffer_cut2_fresh,
        correction_cut,
        None,
        Some((rec, child_branch, predecessor_epoch, closed_unbound_b)),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn recover_and_continue_32_inner(
    child: Arc<InMemory>,
    expected_cut: u64,
    expected_r0: usize,
    reoffer_cut2_as_dup: bool,
    reoffer_cut2_fresh: bool,
    correction_cut: u64,
    assert_absorbed_job_failed: Option<&str>,
    recording: Option<(Arc<super::ms153a0::recorder::Recorder>, u64, u64, usize)>,
) -> Outcome<Value> {
    let admin = Admin::builder(MS147_PATH, child.clone()).build();
    let head = admin
        .read_manifest(None)
        .await?
        .ok_or("missing cold recovery manifest")?;
    let (_v, left) =
        recovery_tail::verify_with_versions(child.clone(), MS147_PATH, &head, None).await?;
    assert_eq!(left, expected_r0, "cold pre-open R0 mismatch");

    let run_store: Arc<dyn object_store::ObjectStore> = match &recording {
        Some((rec, br, _, _)) => Arc::new(Store::with_recorder(child.clone(), *br, rec.clone())),
        None => child.clone(),
    };

    let work = async {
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

        // Pre-input verification against independent oracle expectations (v8 §5.3).
        let (pre_objects, pre_bytes) = physical_exposure(&child).await?;
        verify_oracle_at_cut(
            &cold_s,
            expected_cut,
            &expected_source_images(expected_cut),
            Some(expected_r0),
            cold_a.ledger_remaining(),
            None,
            None,
            "pre_input",
        );
        assert!(
            cold_s.pending_tail_len().is_none(),
            "pre_input: unexpected pending Build tail"
        );

        if let Some((rec, br, pred_epoch, closed_b)) = &recording {
            let baseline_e0 = 8_192usize
                .checked_sub(expected_r0)
                .ok_or("expected_r0 exceeds 8192")?;
            rec.record_cold_reset(
                *br,
                *pred_epoch,
                cold_a.epoch,
                baseline_e0,
                expected_r0,
                0,
                *closed_b,
                expected_cut,
            )
            .ok_or("failed recording ColdReset")?;
        }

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
            Some(expected_r0),
            "cold recovery/reconciliation must preserve R0"
        );

        let absorbed_status = if let Some(job_id) = assert_absorbed_job_failed {
            let jobs = Admin::builder(MS147_PATH, child.clone())
                .build()
                .read_compactions(None)
                .await?
                .ok_or("missing post-C4b jobs immediately after verify")?;
            let st = jobs
                .recent_compactions()
                .find(|j| j.id().to_string() == job_id)
                .map(|j| format!("{:?}", j.status()));
            assert_eq!(
                st.as_deref(),
                Some("Failed"),
                "R1 absorbed C4b job {job_id} must be terminal Failed immediately after verify, got {st:?}"
            );
            st
        } else {
            None
        };

        let mut turns = subscription::Turns::default();
        let mut total_wal: usize = 0;

        if reoffer_cut2_as_dup {
            let dup = tx(2, vec![upd(changing(1), changing(2))]);
            let _dup_b = cold_s.apply_bound(&mut cold_e, &dup, SOURCE, 1)?;
            assert_eq!(cold_s.batch_rows(), 0, "duplicate cut 2 must be zero-row");
            let expected_dup_wal = expected_folded_wal_debit(expected_cut, expected_cut);
            let actual_dup_wal = cold_s.wal_rows();
            verify_oracle_at_cut(
                &cold_s,
                expected_cut,
                &expected_source_images(expected_cut),
                Some(expected_r0),
                cold_a.ledger_remaining(),
                Some(expected_dup_wal),
                Some(actual_dup_wal),
                "after_dup_cut2",
            );
        }

        let first_cut = if reoffer_cut2_fresh {
            2
        } else {
            correction_cut
        };
        let end_cut = correction_cut + 32; // correction + 32 subsequent changes
        let mut running_r = expected_r0;
        let mut prev_cut = expected_cut;
        for cut in first_cut..=end_cut {
            turns.settle(&cold_a, &mut cold_s).await?;
            assert!(turns.before_input(&cold_a, &mut cold_s).await?);
            assert!(cold_a.admit_ms147_ordinary_data()?);
            bounded("source admission", subscription::barrier(&cold_a)).await?;
            let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
            let batch = cold_s.apply_bound(&mut cold_e, &input, SOURCE, 1)?;
            let expected_wal = expected_folded_wal_debit(prev_cut, cut);
            let wal = cold_s.wal_rows();
            assert_eq!(
                wal, expected_wal,
                "cut {cut}: product wal_rows ({wal}) != independently derived folded WAL debit ({expected_wal})"
            );
            total_wal += expected_wal;
            running_r = running_r
                .checked_sub(expected_wal)
                .ok_or("ledger underflow during continuation")?;
            cold_a
                .commit_with_wal_rows(batch, BatchKind::Data, cold_s.batch_rows(), wal)
                .await?;
            if cut % 4 == 0 || cut == end_cut {
                checkpoint(&cold_a.db).await?;
            }
            verify_oracle_at_cut(
                &cold_s,
                cut,
                &expected_source_images(cut),
                Some(running_r),
                cold_a.ledger_remaining(),
                Some(expected_wal),
                Some(wal),
                &format!("cut_{cut}"),
            );
            prev_cut = cut;
        }
        let final_r = cold_a.ledger_remaining();
        assert_eq!(
            final_r,
            Some(expected_r0 - total_wal),
            "final ledger R must equal R0 minus sum of independently derived post-recovery WAL debits"
        );
        assert!(cold_s.pending_tail_len().is_none());
        let final_epoch = cold_a.epoch;
        cold_a.close().await?;
        // Final closed-state oracle reconciliation strictly AFTER close (v8 §5.4).
        let (final_objects, final_bytes) = physical_exposure(&child).await?;
        let closed_manifest = Admin::builder(MS147_PATH, child.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing manifest after close during final closed-state reconciliation")?;
        let (_closed_v, closed_e0_r) =
            recovery_tail::verify_with_versions(child.clone(), MS147_PATH, &closed_manifest, None)
                .await?;
        if let Some(fr) = final_r {
            assert!(
                closed_e0_r >= fr,
                "final closed-state E0 remaining ({closed_e0_r}) fell below live ledger R ({fr})"
            );
        }
        // Snapshot recorded branch state BEFORE disposable-fork post-close verification
        // to prove observer isolation (zero leaked events, inventory, or ledger contamination).
        let pre_verify_obs = recording
            .as_ref()
            .map(|(rec, br, _, _)| (rec.snapshot_events().len(), rec.branch_snapshot(*br)));
        let post_close_obs =
            Box::pin(verify_post_close_durable(&child, end_cut, closed_e0_r)).await?;
        let recorded_branch_uncontaminated =
            if let (Some((rec, br, _, _)), Some((pre_events_len, pre_branch))) =
                (&recording, &pre_verify_obs)
            {
                assert_eq!(
                    rec.snapshot_events().len(),
                    *pre_events_len,
                    "post_close_durable leaked events into outer recorded branch {br}"
                );
                assert_eq!(
                    &rec.branch_snapshot(*br),
                    pre_branch,
                    "post_close_durable contaminated outer recorded branch {br} state/inventory"
                );
                true
            } else {
                false
            };
        if let Some((rec, br, _, _)) = &recording {
            let seal_ord = rec
                .seal(*br, "pass", final_r)
                .ok_or("failed sealing child branch")?;
            let sealed_events = rec.snapshot_events();
            let last_ev = sealed_events
                .last()
                .ok_or("missing Sealed event after seal")?;
            assert_eq!(last_ev.ordinal, seal_ord);
            assert!(
                matches!(
                    &last_ev.event,
                    super::ms153a0::recorder::EventKind::Sealed {
                        remaining_balance,
                        outcome,
                        ..
                    } if remaining_balance == &final_r && outcome == "pass"
                ),
                "sealed ledger mismatch after isolated post_close_durable: {last_ev:?}"
            );
        }
        Ok::<_, Box<dyn std::error::Error>>((
            specialized,
            absorbed_status,
            end_cut,
            final_r,
            closed_e0_r,
            total_wal,
            final_epoch,
            pre_objects,
            pre_bytes,
            final_objects,
            final_bytes,
            post_close_obs,
            recorded_branch_uncontaminated,
        ))
    };

    let (
        used_specialized,
        absorbed_post_status,
        final_cut,
        final_r,
        closed_e0_r,
        total_wal_rows,
        final_epoch,
        pre_objects,
        pre_bytes,
        final_objects,
        final_bytes,
        post_close_obs,
        recorded_branch_uncontaminated,
    ) = match &recording {
        Some((rec, br, _, _)) => {
            let child_rec = Arc::new(rec.for_branch(*br));
            MEMORY
                .scope(run_store, WITNESS.scope(child_rec, work))
                .await?
        }
        None => MEMORY.scope(run_store, work).await?,
    };

    Ok(json!({
        "cold_cut": expected_cut,
        "r0": expected_r0,
        "used_specialized_verifier": used_specialized,
        "absorbed_post_status": absorbed_post_status,
        "reoffer_cut2_dup": reoffer_cut2_as_dup,
        "reoffer_cut2_fresh": reoffer_cut2_fresh,
        "correction_cut": correction_cut,
        "final_cut": final_cut,
        "changes_after_correction": 32,
        "post_recovery_wal_rows": total_wal_rows,
        "final_r": final_r,
        "final_closed_e0_r": closed_e0_r,
        "final_epoch": final_epoch,
        "oracle_bags_checked": ["sales", "orders", "r2", "r3", "r4", "r5"],
        "oracle_source_images_exact": true,
        "oracle_receipt_mapping_exact": true,
        "oracle_folded_wal_independent": true,
        "oracle_final_closed_state_reconciled": true,
        "pre_exposure": {"objects": pre_objects, "bytes": pre_bytes},
        "final_exposure": {"objects": final_objects, "bytes": final_bytes},
        "post_close_durable_observer": post_close_obs,
        "recorded_branch_uncontaminated": recorded_branch_uncontaminated,
    }))
}

/// Real charged L1, L2, and L3 submission-cut forks (MS-153A.1 v8 §5).
/// Each exercises the actual `Authority::commit_with_wal_rows` reservation & charged
/// dispatch path through `MEMORY` + `WITNESS` + `Store::with_recorder`.
pub(super) async fn run_l1_l2_l3_forks() -> Outcome<Value> {
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    let trace_base = std::env::var_os("MS153A1_TRACE_DIR").map(std::path::PathBuf::from);

    // --- L1: actual reservation debits R=8153->8149, aborts BEFORE VersionSubmitted/db.write ---
    let l1_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l1_v2"));
    let l1_raw = Arc::new(InMemory::new());
    let l1_store = Arc::new(Store::with_recorder(l1_raw.clone(), 0, l1_rec.clone()));
    let (l1_child, l1_pred_epoch) = MEMORY
        .scope(
            l1_store.clone(),
            WITNESS.scope(l1_rec.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let pred_epoch = a.epoch;
                let mut turns = subscription::Turns::default();
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                assert_eq!(s.wal_rows(), 4);

                let events_before_l1 = l1_rec.snapshot_events().len();
                l1_rec.arm_after_debit_abort(4);
                let err = a
                    .commit_with_wal_rows(batch2, BatchKind::Data, s.batch_rows(), s.wal_rows())
                    .await
                    .expect_err("L1 must abort after debit before submission");
                assert!(
                    err.to_string().contains("L1 test abort after debit"),
                    "unexpected L1 error: {err}"
                );
                // Live writer has debited R = 8149 with sum(B) = 4 and ZERO submission/WAL dispatch.
                assert_eq!(a.ledger_remaining(), Some(8_149));
                let l1_slice = &l1_rec.snapshot_events()[events_before_l1..];
                let saw_reserve = l1_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionReserved {
                            before: 8_153,
                            delta: 4,
                            after: 8_149,
                            accepted: true,
                            ..
                        }
                    )
                });
                let saw_submit = l1_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionSubmitted { .. }
                    )
                });
                assert!(saw_reserve, "L1 must record VersionReserved 8153->8149");
                assert!(!saw_submit, "L1 must NOT submit after debit abort");

                let (forked, _fork_ord) = l1_rec.fork_branch_at_cut(&l1_raw, 0, 1)?;
                l1_rec.seal(0, "pass", Some(8_149));
                a.close().await?;
                drop((a, s, e, turns));
                Ok::<_, Box<dyn std::error::Error>>((forked, pred_epoch))
            }),
        )
        .await?;
    let l1_cold = recover_and_continue_32_recorded(
        l1_child,
        l1_rec.clone(),
        1,
        l1_pred_epoch,
        4,
        1,
        8_153,
        false,
        true,
        3,
    )
    .await?;
    if let Some(base) = &trace_base {
        let l1_dir = base.join("a1_l1_v2");
        if !l1_dir.join("manifest.json").exists() {
            l1_rec.export_archive(
                &l1_dir,
                json!({"case": "l1_v2", "cut": "after_debit_before_submit", "focus_branch": 1}),
            )?;
        }
    }

    // --- L2: actual charged WAL dispatch held at before_put_gate BEFORE forwarding (suppressed) ---
    let l2_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l2_v2"));
    let l2_raw = Arc::new(InMemory::new());
    let l2_store = Arc::new(Store::with_recorder(l2_raw.clone(), 0, l2_rec.clone()));
    let (l2_child, l2_pred_epoch) = MEMORY
        .scope(
            l2_store.clone(),
            WITNESS.scope(l2_rec.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let pred_epoch = a.epoch;
                let mut turns = subscription::Turns::default();
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                assert_eq!(s.wal_rows(), 4);

                let wal_prefix = format!("{MS147_PATH}/wal/");
                let g_wal = l2_rec.arm_gate("l2_wal_suppress", move |p, _b, mode| {
                    matches!(mode, PutMode::Create) && p.starts_with(&wal_prefix)
                });
                let events_before_l2 = l2_rec.snapshot_events().len();
                let a = Arc::new(a);
                let write_task = tokio::spawn({
                    let a_ref = a.clone();
                    let batch_rows = s.batch_rows();
                    let wal_rows = s.wal_rows();
                    let rec_c = l2_rec.clone();
                    let store_c = l2_store.clone();
                    MEMORY.scope(
                        store_c,
                        WITNESS.scope(rec_c, async move {
                            a_ref
                                .commit_with_wal_rows(batch2, BatchKind::Data, batch_rows, wal_rows)
                                .await
                                .map_err(|e| e.to_string())
                        }),
                    )
                });
                let (attempt_id, wal_path, _) =
                    g_wal
                        .wait_arrival(Duration::from_secs(10))
                        .await
                        .ok_or("L2 WAL gate did not fire on actual commit_with_wal_rows")?;

                // While held: R is debited (8149), PutForward fired, PutEffect NOT fired for wal_path.
                assert_eq!(a.ledger_remaining(), Some(8_149));
                let l2_slice = &l2_rec.snapshot_events()[events_before_l2..];
                let saw_reserve = l2_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionReserved {
                            before: 8_153,
                            delta: 4,
                            after: 8_149,
                            accepted: true,
                            ..
                        }
                    )
                });
                let saw_forward = l2_slice.iter().any(|ev| {
                    matches!(
                        &ev.event,
                        super::ms153a0::recorder::EventKind::PutForward { path, .. }
                            if path == &wal_path
                    )
                });
                let saw_effect = l2_slice.iter().any(|ev| {
                    matches!(
                        &ev.event,
                        super::ms153a0::recorder::EventKind::PutEffect { path, .. }
                            if path == &wal_path
                    )
                });
                assert!(saw_reserve, "L2 must reserve R=8153->8149");
                assert!(saw_forward, "L2 must record PutForward before gate");
                assert!(!saw_effect, "L2 must NOT have PutEffect before forwarding");

                // Fork child while WAL is suppressed (definitively excluded on child).
                l2_rec.record_put_suppressed(0, attempt_id, &wal_path, "l2_fork_before_forward");
                let (suppressed_fork, _fork_ord) = l2_rec.fork_branch_at_cut(&l2_raw, 0, 1)?;
                l2_rec.seal(0, "pass", Some(8_149));
                // Cleanly release parent task and close parent store (child is completely isolated).
                g_wal.release();
                l2_rec.release_all_gates();
                let _ = tokio::time::timeout(Duration::from_secs(10), write_task).await;
                Arc::try_unwrap(a)
                    .map_err(|_| "L2 writer task still holds Authority")?
                    .close()
                    .await?;
                Ok::<_, Box<dyn std::error::Error>>((suppressed_fork, pred_epoch))
            }),
        )
        .await?;
    let l2_cold = recover_and_continue_32_recorded(
        l2_child,
        l2_rec.clone(),
        1,
        l2_pred_epoch,
        4,
        1,
        8_153,
        false,
        true,
        3,
    )
    .await?;
    if let Some(base) = &trace_base {
        let l2_dir = base.join("a1_l2_v2");
        if !l2_dir.join("manifest.json").exists() {
            l2_rec.export_archive(
                &l2_dir,
                json!({"case": "l2_v2", "cut": "after_dispatch_before_forward", "focus_branch": 1}),
            )?;
        }
    }

    // --- L3: actual charged WAL effect LANDS, reply held at after_put_gate BEFORE PutConfirm ---
    let l3_rec = Arc::new(super::ms153a0::recorder::Recorder::new("l3_v2"));
    let l3_raw = Arc::new(InMemory::new());
    let l3_store = Arc::new(Store::with_recorder(l3_raw.clone(), 0, l3_rec.clone()));
    let (l3_child, l3_pred_epoch) = MEMORY
        .scope(
            l3_store.clone(),
            WITNESS.scope(l3_rec.clone(), async {
                let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                assert_eq!(a.ledger_remaining(), Some(8_153));
                let pred_epoch = a.epoch;
                let mut turns = subscription::Turns::default();
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("source admission", subscription::barrier(&a)).await?;
                let input2 = tx(2, vec![upd(changing(1), changing(2))]);
                let batch2 = s.apply_bound(&mut e, &input2, SOURCE, 1)?;
                assert_eq!(s.wal_rows(), 4);

                let wal_prefix = format!("{MS147_PATH}/wal/");
                let g_after = l3_rec.arm_after_put_gate("l3_lost_reply", move |p, _b, mode| {
                    matches!(mode, PutMode::Create) && p.starts_with(&wal_prefix)
                });
                let events_before_l3 = l3_rec.snapshot_events().len();
                let a = Arc::new(a);
                let write_task = tokio::spawn({
                    let a_ref = a.clone();
                    let batch_rows = s.batch_rows();
                    let wal_rows = s.wal_rows();
                    let rec_c = l3_rec.clone();
                    let store_c = l3_store.clone();
                    MEMORY.scope(
                        store_c,
                        WITNESS.scope(rec_c, async move {
                            a_ref
                                .commit_with_wal_rows(batch2, BatchKind::Data, batch_rows, wal_rows)
                                .await
                                .map_err(|e| e.to_string())
                        }),
                    )
                });
                let (_attempt_id, wal_path, _) = g_after
                    .wait_arrival(Duration::from_secs(10))
                    .await
                    .ok_or("L3 after_put_gate did not fire")?;

                // While reply is held: PutEffect { ok: true } IS recorded, PutConfirm has NOT fired yet,
                // caller has NOT observed durability success, R = 8149.
                assert_eq!(a.ledger_remaining(), Some(8_149));
                let l3_slice = &l3_rec.snapshot_events()[events_before_l3..];
                let saw_effect_ok = l3_slice.iter().any(|ev| {
                    matches!(
                        &ev.event,
                        super::ms153a0::recorder::EventKind::PutEffect { path, ok: true, .. }
                            if path == &wal_path
                    )
                });
                let saw_confirm = l3_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::PutConfirm { .. }
                    )
                });
                let saw_durable = l3_slice.iter().any(|ev| {
                    matches!(
                        ev.event,
                        super::ms153a0::recorder::EventKind::VersionDurable { .. }
                    )
                });
                assert!(saw_effect_ok, "L3 must have physical WAL PutEffect ok=true");
                assert!(!saw_confirm, "L3 must NOT have PutConfirm before reply");
                assert!(!saw_durable, "L3 must NOT have VersionDurable before reply");

                // Fork child with physical WAL effect present and lost caller reply.
                let (committed_fork, _fork_ord) = l3_rec.fork_branch_at_cut(&l3_raw, 0, 1)?;
                l3_rec.seal(0, "pass", Some(8_149));
                g_after.release();
                l3_rec.release_all_gates();
                let _ = tokio::time::timeout(Duration::from_secs(10), write_task).await;
                Arc::try_unwrap(a)
                    .map_err(|_| "L3 writer task still holds Authority")?
                    .close()
                    .await?;
                Ok::<_, Box<dyn std::error::Error>>((committed_fork, pred_epoch))
            }),
        )
        .await?;
    let l3_cold = recover_and_continue_32_recorded(
        l3_child,
        l3_rec.clone(),
        1,
        l3_pred_epoch,
        0,
        2,
        8_149,
        true,
        false,
        3,
    )
    .await?;
    if let Some(base) = &trace_base {
        let l3_dir = base.join("a1_l3_v2");
        if !l3_dir.join("manifest.json").exists() {
            l3_rec.export_archive(
                &l3_dir,
                json!({"case": "l3_v2", "cut": "after_effect_before_confirm", "focus_branch": 1}),
            )?;
        }
    }

    Ok(json!({
        "status": "pass",
        "l1": l1_cold,
        "l2": l2_cold,
        "l3": l3_cold,
    }))
}

/// Real charged C4a (`SourcesPresent`) and C4b (`OutputAlreadySelected`) crash-cut forks
/// using a real 4-L0 compaction on `ms147-v1/sales`, recovering:
/// - C4a cold -> cut 4 -> correction 5 + 32 changes (6..=37)
/// - R4: fork C4b, interrupt `verify_c4b_and_startup_collect` with exhausted meter,
///   then RECOVER FROM THE RESULTING PREFIX (not untouched `c4b_child`)!
/// - C4b (R1): recover untouched `c4b_child` through `verify_c4b_and_startup_collect`,
///   verify terminal `Failed` status on absorbed job + unchanged ledger R, then
///   correction 5 + 32 changes (6..=37).
pub(super) async fn run_c4a_c4b_real_forks() -> Outcome<Value> {
    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c4-real-forks"));
    let admin = Admin::builder(MS147_PATH, raw.clone()).build();

    let (c4a_child, c4b_child, c4b_job_id_str) = {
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

        let h4 = db.write(cut4_batch).await?;
        db.flush().await?;
        h4.await_durable().await?;
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await?;

        g_replace
            .wait_arrival(Duration::from_secs(10))
            .await
            .ok_or("C4a gate did not fire")?;
        let c4a_fork = Arc::new(raw.fork());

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

        g_replace.release();
        g_term
            .wait_arrival(Duration::from_secs(10))
            .await
            .ok_or("C4b terminal-jobs gate did not fire")?;
        let c4b_fork = Arc::new(raw.fork());
        let c4b_j = admin
            .read_compactions(None)
            .await?
            .ok_or("missing C4b jobs")?;
        let job_id_str = c4b_j
            .recent_compactions()
            .find(|j| j.active())
            .ok_or("missing active C4b job")?
            .id()
            .to_string();

        g_term.release();
        rec.release_all_gates();
        db.close().await?;

        (c4a_fork, c4b_fork, job_id_str)
    };

    // Verify C4a/C4b classifications.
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
    assert_eq!(c4a_disp, inherited::InheritedDisposition::SourcesPresent);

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
    assert!(matches!(
        c4b_disp,
        inherited::InheritedDisposition::OutputAlreadySelected { .. }
    ));

    // Recover C4a cold -> correction 5 + 32 changes (6..=37).
    let c4a_r0 = {
        let (_v, left) =
            recovery_tail::verify_with_versions(c4a_child.clone(), MS147_PATH, &c4a_m, None)
                .await?;
        left
    };
    let c4a_cont = recover_and_continue_32(c4a_child, 4, c4a_r0, false, false, 5).await?;

    // R4: interrupt specialized verification on `r4_fork`, close/discard worker, then
    // RECOVER FROM THE RESULTING PREFIX `r4_fork` (NOT untouched `c4b_child`)!
    let r4_fork = Arc::new(c4b_child.fork());
    let r4_pre_r = MEMORY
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
            assert!(err.to_string().contains("work limit"));
            assert_eq!(r4_a.ledger_remaining(), pre_r);
            r4_a.close().await?;
            Ok::<_, Box<dyn std::error::Error>>(pre_r.ok_or("missing R4 pre_r")?)
        })
        .await?;

    // Now recover R4 from `r4_fork` itself (the resulting prefix after failed verification)!
    let r4_after_res = MEMORY
        .scope(r4_fork.clone(), async {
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
            let r4_m = Admin::builder(MS147_PATH, r4_fork.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing R4 post-prefix manifest")?;
            let (_v, r4_r0) =
                recovery_tail::verify_with_versions(r4_fork.clone(), MS147_PATH, &r4_m, None)
                    .await?;
            Ok::<_, Box<dyn std::error::Error>>(r4_r0)
        })
        .await?;
    let r4_cont = recover_and_continue_32(r4_fork, 4, r4_after_res, false, false, 5).await?;

    // R1 (C4b ordinary takeover): recover untouched `c4b_child` through specialized verifier,
    // verify absorbed job transitions to terminal `Failed`, unchanged R, then correction + 32 changes.
    let c4b_r0 = {
        let (_v, left) =
            recovery_tail::verify_with_versions(c4b_child.clone(), MS147_PATH, &c4b_m, None)
                .await?;
        left
    };

    // R2 (ACTUAL C4b): fork c4b_child, run stock open so the absorbed C4b job transitions
    // to terminal `Failed` in compactions, capture the prefix BEFORE `verify_c4b_and_startup_collect`
    // or readiness, discard worker, and run a FULL fresh cold verification + recovery + correction + 32 changes!
    let r2_c4b_fork = Arc::new(c4b_child.fork());
    let r2_c4b_cut = {
        let r2_job_id_target = c4b_job_id_str.clone();
        let (r2_prefix_store, r2_post_status) = MEMORY
            .scope(r2_c4b_fork.clone(), async {
                let mut r2_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                let r2_a = open(&mut r2_e, false).await?;
                let admin_r2 = Admin::builder(MS147_PATH, r2_c4b_fork.clone()).build();
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                let post_status = loop {
                    if let Some(j) = admin_r2.read_compactions(None).await?
                        && let Some(st) = j
                            .recent_compactions()
                            .find(|c| c.id().to_string() == r2_job_id_target)
                            .map(|c| format!("{:?}", c.status()))
                        && st == "Failed"
                    {
                        break st;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err("R2 absorbed C4b job did not transition to Failed".into());
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                // Capture prefix AFTER terminal `Failed` jobs update and BEFORE verify_c4b / readiness.
                let prefix = Arc::new(r2_c4b_fork.fork());
                r2_a.close().await?;
                Ok::<_, Box<dyn std::error::Error>>((prefix, post_status))
            })
            .await?;
        let r2_recovery_path = MEMORY
            .scope(r2_prefix_store.clone(), async {
                let mut e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                match open(&mut e, false).await {
                    Ok(a) => {
                        a.close().await?;
                        Ok::<_, Box<dyn std::error::Error>>("direct_open")
                    }
                    Err(_) => {
                        let mut d_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                        db::drain(
                            Supervisor::explicit(0, "test", QUERY).dispatch()?,
                            &mut d_e,
                            Some(5),
                        )
                        .await?;
                        Ok::<_, Box<dyn std::error::Error>>("drain_then_open")
                    }
                }
            })
            .await?;
        let r2_m_final = Admin::builder(MS147_PATH, r2_prefix_store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing R2 C4b final manifest")?;
        let (_v, r2_next_r0) = recovery_tail::verify_with_versions(
            r2_prefix_store.clone(),
            MS147_PATH,
            &r2_m_final,
            None,
        )
        .await?;
        let r2_cont =
            recover_and_continue_32(r2_prefix_store, 4, r2_next_r0, false, false, 5).await?;
        json!({
            "post_terminal_job_status": r2_post_status,
            "recovery_path": r2_recovery_path,
            "next_r0": r2_next_r0,
            "continuation": r2_cont,
        })
    };

    // R5 (ACTUAL C4b): fork c4b_child, pause via test-only PRE_GC_GATE immediately AFTER
    // successful `verify_reconciled_activation` and STRICTLY BEFORE `collect_idle` (startup GC),
    // atomically capture that exact isolated prefix, then recover it through the required
    // continuation without consuming any old verification result!
    let r5_c4b_fork = Arc::new(c4b_child.fork());
    let r5_c4b_cut = MEMORY
        .scope(r5_c4b_fork.clone(), async {
            let mut r5_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let r5_a = open(&mut r5_e, false).await?;
            let mut cap = r5_a
                .c4b_requirement()
                .map(|_| recovery_tail::RawRestoreCapture::new());
            let mut r5_s = State::restore_overlap_ms146_with_capture(
                &r5_a.db,
                &mut r5_e,
                Some(5),
                FORMAT,
                cap.as_mut(),
            )
            .await?;
            r5_a.commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            r5_a.activate().await?;
            r5_s.set_owner_sequence(r5_a.db.snapshot()?.seq());
            let capture = cap.ok_or("R5 C4b missing capture")?;
            let pre_gc_gate = db::PreGcGate::new();
            let r5_a = Arc::new(r5_a);
            let mut ctrs = r5_e.counters;
            let verify_task = tokio::spawn({
                let a_ref = r5_a.clone();
                let gate_c = pre_gc_gate.clone();
                let store_c = r5_c4b_fork.clone();
                MEMORY.scope(
                    store_c,
                    db::PRE_GC_GATE.scope(gate_c, async move {
                        a_ref
                            .verify_c4b_and_startup_collect(&capture, &mut ctrs)
                            .await
                            .map_err(|e| e.to_string())
                    }),
                )
            });
            assert!(
                pre_gc_gate.wait_arrived(Duration::from_secs(10)).await,
                "R5 pre-GC gate did not fire after verify_reconciled_activation"
            );
            // Capture exact post-verify, PRE-GC inventory & prefix!
            let (pre_gc_objects, pre_gc_bytes) = physical_exposure(&r5_c4b_fork).await?;
            let post_verify_prefix = Arc::new(r5_c4b_fork.fork());
            let r5_verify_r = r5_a.ledger_remaining();
            // Release gate so parent can complete startup GC cleanly and close.
            pre_gc_gate.release();
            verify_task
                .await
                .map_err(|e| format!("R5 verify task join: {e}"))??;
            let (post_gc_objects, post_gc_bytes) = physical_exposure(&r5_c4b_fork).await?;
            Arc::try_unwrap(r5_a)
                .map_err(|_| "R5 verify task still holds Authority")?
                .close()
                .await?;
            let r5_recovery_path = MEMORY
                .scope(post_verify_prefix.clone(), async {
                    let mut e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                    match open(&mut e, false).await {
                        Ok(a) => {
                            a.close().await?;
                            Ok::<_, Box<dyn std::error::Error>>("direct_open")
                        }
                        Err(_) => {
                            let mut d_e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                            db::drain(
                                Supervisor::explicit(0, "test", QUERY).dispatch()?,
                                &mut d_e,
                                Some(5),
                            )
                            .await?;
                            Ok::<_, Box<dyn std::error::Error>>("drain_then_open")
                        }
                    }
                })
                .await?;
            let r5_m = Admin::builder(MS147_PATH, post_verify_prefix.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing R5 post-verify manifest")?;
            let (_v, r5_r0) = recovery_tail::verify_with_versions(
                post_verify_prefix.clone(),
                MS147_PATH,
                &r5_m,
                None,
            )
            .await?;
            let r5_cont =
                recover_and_continue_32(post_verify_prefix, 4, r5_r0, false, false, 5).await?;
            Ok::<_, Box<dyn std::error::Error>>(json!({
                "fork_point": "after_verify_reconciled_activation_before_collect_idle",
                "pre_gc_exposure": {"objects": pre_gc_objects, "bytes": pre_gc_bytes},
                "post_gc_parent_exposure": {"objects": post_gc_objects, "bytes": post_gc_bytes},
                "pre_close_verify_r": r5_verify_r,
                "recovery_path": r5_recovery_path,
                "post_prefix_r0": r5_r0,
                "continuation": r5_cont,
            }))
        })
        .await?;

    let c4b_cont = Box::pin(recover_and_continue_32_with_post_verify(
        c4b_child.clone(),
        4,
        c4b_r0,
        false,
        false,
        5,
        Some(&c4b_job_id_str),
    ))
    .await?;
    assert_eq!(c4b_cont["used_specialized_verifier"], json!(true));
    let absorbed_status = c4b_cont["absorbed_post_status"].clone();

    Ok(json!({
        "status": "pass",
        "c4a_disposition": format!("{c4a_disp:?}"),
        "c4a_continuation": c4a_cont,
        "c4b_disposition": format!("{c4b_disp:?}"),
        "c4b_job_id": c4b_job_id_str,
        "c4b_post_status": absorbed_status,
        "c4b_continuation": c4b_cont,
        "r2_c4b_actual": r2_c4b_cut,
        "r4_pre_r": r4_pre_r,
        "r4_recovered_from_resulting_prefix": r4_cont,
        "r5_c4b_actual": r5_c4b_cut,
    }))
}

/// R7 (ACTUAL C4b): pending Build snapshot + active protected delivery pin survive a real
/// `OutputAlreadySelected` C4b takeover and `verify_c4b_and_startup_collect`, verified BEFORE
/// any cancellation or extension, and preserved across the next update.
pub(super) async fn run_r7_c4b_pending_build_and_delivery() -> Outcome<Value> {
    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("c4b-r7"));
    let admin = Admin::builder(MS147_PATH, raw.clone()).build();

    let (
        c4b_child,
        pre_pin,
        pre_pending_status,
        pre_snapshot_count,
        pre_tail_len,
        pre_snapshot_bytes,
        pre_delivery_bytes,
        expected_cut,
    ) = MEMORY
        .scope(raw.clone(), async {
            let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
            // 1. Apply cut 2 with memtable flush (plus fresh + Build/sub/protect close = 3 L0s, 0 runs).
            let mut turns = subscription::Turns::default();
            for cut in 2..=2u64 {
                turns.settle(&a, &mut s).await?;
                assert!(turns.before_input(&a, &mut s).await?);
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("R7 source admission", subscription::barrier(&a)).await?;
                let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
                let batch = s.apply_bound(&mut e, &input, SOURCE, 1)?;
                a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
                    .await?;
                a.db.flush_with_options(slatedb::config::FlushOptions {
                    flush_type: slatedb::config::FlushType::MemTable,
                })
                .await?;
            }
            // 2. Register delivery subscription, protect pin 1, and start pending Build
            //    WITHOUT flushing an extra L0 so we stay at exactly 3 L0s, 0 runs.
            subscription::request(&a, &mut s, "grant 0 1 1").await?;
            subscription::request(&a, &mut s, "sub 0 0 1 register").await?;
            let pin = subscription::request(&a, &mut s, "protect 1").await?;
            assert_eq!(pin["status"], "protected");
            let build_reply = command(&a, &mut s, Control::Build(1, 0, SourceEnd(2))).await?;
            assert_eq!(build_reply["status"], "pending");
            a.close().await?;
            drop((a, s, e, turns));

            // 3. Reopen with gated compactor and cut right at C4b (exact same sequence as C4a/C4b).
            let metered_store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));
            let mut settings = db::writer_settings(true, MS147_PATH);
            let opts = settings
                .compactor_options
                .take()
                .ok_or("missing R7 compactor options")?;
            let compactor_builder =
                slatedb::CompactorBuilder::new(MS147_PATH, metered_store.clone())
                    .with_options(opts)
                    .with_scheduler_supplier(Arc::new(db::OnlineSupplier));
            let db = slatedb::Db::builder(MS147_PATH, metered_store.clone())
                .with_settings(settings)
                .with_compactor_builder(compactor_builder)
                .build()
                .await?;
            let epoch2 = db.manifest().writer_epoch();
            let owner_val = recovery_tail::owner_value(
                MS147_PATH,
                epoch2,
                recovery_tail::Continuation::Normal,
                0,
            );
            let mut owner_b = slatedb::WriteBatch::new();
            owner_b.put(b"owner", owner_val.as_bytes());
            let ho = db.write(owner_b).await?;
            db.flush().await?;
            ho.await_durable().await?;

            let mut e2 = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let mut s2 = State::restore_overlap_ms146(&db, &mut e2, 5, FORMAT).await?;
            s2.set_owner_sequence(db.snapshot()?.seq());
            let input3 = tx(3, vec![upd(changing(2), changing(3))]);
            let cut3_batch = s2.apply_bound(&mut e2, &input3, SOURCE, 1)?;
            let pre_snapshot_count = s2.pending_snapshot_count();
            let pre_tail_len = s2.pending_tail_len();

            let before_4th = admin
                .read_manifest(None)
                .await?
                .ok_or("missing R7 manifest before 4th L0")?;
            assert_eq!(
                before_4th.l0().len(),
                3,
                "R7 expected 3 L0s before trigger cut, got {} (runs={})",
                before_4th.l0().len(),
                before_4th.compacted().len()
            );
            let p_manifest = format!("{MS147_PATH}/manifest/");
            let min_replace = before_4th.id() + 2;
            let g_replace = rec.arm_gate("r7_before_replace", move |p, _b, mode| {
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
            let h4 = db.write(cut3_batch).await?;
            db.flush().await?;
            h4.await_durable().await?;
            // Capture independent pre-crash raw b'B' snapshot keys and delivery/0head obligations
            // AFTER cut 3 is durable (the exact state frozen into the C4b fork).
            let mut pre_b_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut pre_delivery_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut pre_scan = db.scan(..).await?;
            while let Some(kv) = pre_scan.next().await? {
                let k = kv.key.to_vec();
                let v = kv.value.to_vec();
                if k.first() == Some(&b'B') {
                    pre_b_rows.insert(k, v);
                } else if k.starts_with(b"0head") || k.starts_with(b"D") || k.starts_with(b"d") {
                    pre_delivery_rows.insert(k, v);
                }
            }
            drop(pre_scan);
            db.flush_with_options(slatedb::config::FlushOptions {
                flush_type: slatedb::config::FlushType::MemTable,
            })
            .await?;

            g_replace
                .wait_arrival(Duration::from_secs(10))
                .await
                .ok_or("R7 C4a gate did not fire")?;
            let cur_jobs = admin
                .read_compactions(None)
                .await?
                .ok_or("missing R7 jobs at C4a cut")?;
            let p_jobs = format!("{MS147_PATH}/compactions/");
            let min_term = cur_jobs.id() + 1;
            let g_term = rec.arm_gate("r7_before_terminal_jobs", move |p, _b, mode| {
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
            g_replace.release();
            g_term
                .wait_arrival(Duration::from_secs(5))
                .await
                .ok_or("R7 C4b terminal-jobs gate did not fire")?;
            let c4b_fork = Arc::new(raw.fork());
            g_term.release();
            rec.release_all_gates();
            db.close().await?;
            Ok::<_, Box<dyn std::error::Error>>((
                c4b_fork,
                pin,
                build_reply["status"].clone(),
                pre_snapshot_count,
                pre_tail_len,
                pre_b_rows,
                pre_delivery_rows,
                3u64,
            ))
        })
        .await?;

    // Verify classification is OutputAlreadySelected.
    let c4b_admin = Admin::builder(MS147_PATH, c4b_child.clone()).build();
    let c4b_m = c4b_admin
        .read_manifest(None)
        .await?
        .ok_or("missing R7 C4b manifest")?;
    let c4b_j = c4b_admin
        .read_compactions(None)
        .await?
        .ok_or("missing R7 C4b jobs")?;
    let mut ids = inherited::CompactedIds::new();
    let mut list = c4b_child.list(None);
    while let Some(meta) = list.try_next().await? {
        if let Some(rest) = meta
            .location
            .as_ref()
            .strip_prefix(&format!("{MS147_PATH}/compacted/"))
            && let Some(id_str) = rest.strip_suffix(".sst")
        {
            ids.record_compacted(inherited::parse_ulid_key(id_str)?)?;
        }
    }
    let disp = inherited::classify_inherited(&c4b_m, &c4b_j, &ids)?;
    assert!(
        matches!(
            disp,
            inherited::InheritedDisposition::OutputAlreadySelected { .. }
        ),
        "R7 must classify OutputAlreadySelected, got {disp:?}"
    );
    let (_v, r0) =
        recovery_tail::verify_with_versions(c4b_child.clone(), MS147_PATH, &c4b_m, None).await?;

    // Cold recover through specialized C4b verifier and verify pending Build + protected delivery pin
    // BEFORE any cancellation or extension!
    let result = MEMORY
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
            assert_eq!(cold_s.cut, SourceEnd(expected_cut));
            assert_eq!(
                cold_s.read("sales")["rows"],
                json!(sales_rows(expected_cut))
            );
            assert_eq!(cold_a.ledger_remaining(), Some(r0));
            cold_a
                .commit_with_wal_rows(slatedb::WriteBatch::new(), BatchKind::Owner, 0, 0)
                .await?;
            cold_a.activate().await?;
            cold_s.set_owner_sequence(cold_a.db.snapshot()?.seq());
            let capture = cap.ok_or("R7 missing C4b capture")?;
            cold_a
                .verify_c4b_and_startup_collect(&capture, &mut cold_e.counters)
                .await?;
            assert_eq!(cold_a.ledger_remaining(), Some(r0));

            // Verify protected delivery pin matches pre-crash pin BEFORE any cancellation/extension.
            let post_pin = subscription::request(&cold_a, &mut cold_s, "protected 1").await?;
            assert_eq!(
                post_pin, pre_pin,
                "R7 protected delivery pin must survive C4b"
            );

            // Independently verify COMPLETE pending Build snapshot, tail, and delivery obligations
            // against pre-crash raw capture BEFORE any cancellation or extension!
            let post_snapshot_count = cold_s.pending_snapshot_count();
            let pending_tail_len = cold_s.pending_tail_len();
            assert_eq!(
                post_snapshot_count, pre_snapshot_count,
                "R7 pending Build snapshot count mismatch"
            );
            assert!(
                post_snapshot_count.is_some_and(|n| n > 0),
                "R7 pending Build snapshot must be nonempty"
            );
            assert_eq!(
                pending_tail_len, pre_tail_len,
                "R7 pending Build tail length mismatch"
            );
            assert_eq!(
                pending_tail_len,
                Some(1),
                "R7 pending Build tail length must be 1"
            );
            let mut post_b_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut post_delivery_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for (k, v) in capture.rows() {
                if k.first() == Some(&b'B') {
                    post_b_rows.insert(k.clone(), v.clone());
                } else if k.starts_with(b"0head") || k.starts_with(b"D") || k.starts_with(b"d") {
                    post_delivery_rows.insert(k.clone(), v.clone());
                }
            }
            assert_eq!(
                post_b_rows, pre_snapshot_bytes,
                "R7 raw b'B' pending Build snapshot bytes changed across C4b recovery"
            );
            assert_eq!(
                post_delivery_rows, pre_delivery_bytes,
                "R7 raw delivery/0head obligation bytes changed across C4b recovery"
            );

            let has_pending_build = pending_tail_len.is_some();
            // Verify full §5 oracle at the recovered C4b cut BEFORE any cancellation or extension.
            let (pre_objects, pre_bytes) = physical_exposure(&c4b_child).await?;
            verify_oracle_at_cut_with_pending(
                &cold_s,
                expected_cut,
                &expected_source_images(expected_cut),
                Some(r0),
                cold_a.ledger_remaining(),
                None,
                None,
                pending_tail_len,
                "r7_pre_input",
            );

            let cont = Box::pin(r7_continue_and_verify(
                c4b_child.clone(),
                cold_a,
                cold_s,
                cold_e,
                pre_pin.clone(),
                expected_cut,
                r0,
                pre_objects,
                pre_bytes,
            ))
            .await?;
            Ok::<_, Box<dyn std::error::Error>>(json!({
                "status": "pass",
                "c4b_disposition": format!("{disp:?}"),
                "pre_pending_status": pre_pending_status,
                "post_pending_build_preserved": has_pending_build,
                "pre_pending_snapshot_count": pre_snapshot_count,
                "post_pending_snapshot_count": post_snapshot_count,
                "raw_b_snapshot_rows_exact": post_b_rows.len(),
                "raw_delivery_head_rows_exact": post_delivery_rows.len(),
                "pre_pending_tail_len": pre_tail_len,
                "post_pending_tail_len": pending_tail_len,
                "protected_pin_preserved": post_pin == pre_pin,
                "protected_pin_preserved_after_continuation": cont["protected_pin_preserved_after_continuation"],
                "settled_pending_build": cont["settled_pending_build"],
                "final_pending_tail_len": cont["final_pending_tail_len"],
                "r0_preserved": r0,
                "continuation": cont,
            }))
        })
        .await?;
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
async fn r7_continue_and_verify(
    c4b_child: Arc<InMemory>,
    cold_a: Authority,
    mut cold_s: State,
    mut cold_e: Engine<'static>,
    pre_pin: Value,
    expected_cut: u64,
    r0: usize,
    pre_objects: usize,
    pre_bytes: u64,
) -> Outcome<Value> {
    // §5 continuation on the actual C4b pending-Build + protected-delivery branch:
    // correction cut 4 + 32 more changes (cuts 5..=36). Track online Build-turn WAL
    // debits separately from independently derived per-cut data WAL debits.
    let correction_cut = expected_cut + 1;
    let end_cut = correction_cut + 32;
    let mut turns = subscription::Turns::default();
    let mut total_data_wal: usize = 0;
    let mut total_tombstone_wal: usize = 0;
    let mut total_settle_wal: usize = 0;
    let mut inline_cancel_cut: Option<u64> = None;
    let mut running_r = r0;
    let mut prev_cut = expected_cut;
    let mut settled_pending_build = false;
    for cut in correction_cut..=end_cut {
        let r_before_settle = cold_a
            .ledger_remaining()
            .ok_or("R7 missing ledger before settle")?;
        assert_eq!(
            r_before_settle, running_r,
            "R7 ledger mismatch before settle at cut {cut}"
        );
        Box::pin(turns.settle(&cold_a, &mut cold_s)).await?;
        let r_after_settle = cold_a
            .ledger_remaining()
            .ok_or("R7 missing ledger after settle")?;
        let settle_debit = r_before_settle
            .checked_sub(r_after_settle)
            .ok_or("R7 ledger increased across settle")?;
        total_settle_wal += settle_debit;
        running_r = r_after_settle;
        if cold_s.pending_tail_len().is_none() {
            settled_pending_build = true;
        }
        assert!(Box::pin(turns.before_input(&cold_a, &mut cold_s)).await?);
        assert!(cold_a.admit_ms147_ordinary_data()?);
        bounded("R7 source admission", subscription::barrier(&cold_a)).await?;
        let prev_pending_snapshot_count = cold_s.pending_snapshot_count();
        let input = tx(cut, vec![upd(changing(cut - 1), changing(cut))]);
        let batch = cold_s.apply_bound(&mut cold_e, &input, SOURCE, 1)?;
        let expected_data_wal = expected_folded_wal_debit(prev_cut, cut);
        let tombstone_wal = match (prev_pending_snapshot_count, cold_s.pending_tail_len()) {
            (Some(n), None) => {
                inline_cancel_cut = Some(cut);
                n
            }
            _ => 0,
        };
        let expected_wal = expected_data_wal + tombstone_wal;
        let wal = cold_s.wal_rows();
        assert_eq!(
            wal, expected_wal,
            "R7 cut {cut}: product wal_rows ({wal}) != expected data ({expected_data_wal}) + inline-cancel b'B' tombstones ({tombstone_wal})"
        );
        total_data_wal += expected_data_wal;
        total_tombstone_wal += tombstone_wal;
        running_r = running_r
            .checked_sub(expected_wal)
            .ok_or("R7 ledger underflow during continuation")?;
        Box::pin(cold_a.commit_with_wal_rows(batch, BatchKind::Data, cold_s.batch_rows(), wal))
            .await?;
        if cut % 4 == 0 || cut == end_cut {
            checkpoint(&cold_a.db).await?;
        }
        if let Some(t) = cold_s.pending_tail_len() {
            assert!(
                t <= 4,
                "R7 cut {cut}: pending Build tail ({t}) exceeded MS-147 TAIL bound (4)"
            );
        }
        verify_oracle_at_cut_with_pending(
            &cold_s,
            cut,
            &expected_source_images(cut),
            Some(running_r),
            cold_a.ledger_remaining(),
            Some(expected_wal),
            Some(wal),
            cold_s.pending_tail_len(),
            &format!("r7_cut_{cut}"),
        );
        prev_cut = cut;
    }
    let final_r = cold_a.ledger_remaining();
    assert_eq!(
        final_r,
        Some(r0 - total_settle_wal - total_tombstone_wal - total_data_wal),
        "R7 final ledger R must equal R0 minus settle, inline-cancel tombstone, and data WAL debits"
    );
    let post_cont_pin = subscription::request(&cold_a, &mut cold_s, "protected 1").await?;
    assert_eq!(
        post_cont_pin, pre_pin,
        "R7 protected delivery pin must survive §5 continuation"
    );
    let final_pending_tail_len = cold_s.pending_tail_len();
    let final_epoch = cold_a.epoch;
    cold_a.close().await?;

    // Final closed-state version reconciliation strictly AFTER close (v8 §5.4).
    let (final_objects, final_bytes) = physical_exposure(&c4b_child).await?;
    let closed_manifest = Admin::builder(MS147_PATH, c4b_child.clone())
        .build()
        .read_manifest(None)
        .await?
        .ok_or("R7 missing manifest after close")?;
    let (_closed_v, closed_e0_r) =
        recovery_tail::verify_with_versions(c4b_child.clone(), MS147_PATH, &closed_manifest, None)
            .await?;
    if let Some(fr) = final_r {
        assert!(
            closed_e0_r >= fr,
            "R7 final closed-state E0 remaining ({closed_e0_r}) fell below live ledger R ({fr})"
        );
    }
    // Isolated disposable-fork post-close durable verification (both MEMORY and WITNESS
    // isolated), including protected delivery pin survival and pending-Build tail check.
    let post_close_obs = Box::pin(verify_post_close_durable_with_obligations(
        &c4b_child,
        end_cut,
        closed_e0_r,
        final_pending_tail_len,
        Some((1, &pre_pin)),
    ))
    .await?;
    Ok(json!({
        "cold_cut": expected_cut,
        "r0": r0,
        "correction_cut": correction_cut,
        "final_cut": end_cut,
        "changes_after_correction": 32,
        "post_recovery_settle_wal_rows": total_settle_wal,
        "post_recovery_inline_cancel_tombstone_wal_rows": total_tombstone_wal,
        "inline_cancel_cut": inline_cancel_cut,
        "post_recovery_data_wal_rows": total_data_wal,
        "post_recovery_wal_rows": total_settle_wal + total_tombstone_wal + total_data_wal,
        "final_r": final_r,
        "final_closed_e0_r": closed_e0_r,
        "final_epoch": final_epoch,
        "settled_pending_build": settled_pending_build,
        "final_pending_tail_len": final_pending_tail_len,
        "protected_pin_preserved_after_continuation": post_cont_pin == pre_pin,
        "oracle_bags_checked": ["sales", "orders", "r2", "r3", "r4", "r5"],
        "oracle_source_images_exact": true,
        "oracle_receipt_mapping_exact": true,
        "oracle_folded_wal_independent": true,
        "oracle_final_closed_state_reconciled": true,
        "pre_exposure": {"objects": pre_objects, "bytes": pre_bytes},
        "final_exposure": {"objects": final_objects, "bytes": final_bytes},
        "post_close_durable_observer": post_close_obs,
    }))
}

/// Minimal targeted negative controls proving sensitivity of every independent v8 §5
/// continuation oracle predicate (single-fault mutations on a valid cut-32 baseline).
#[test]
fn ms153a1_oracle_negative_controls() {
    let cut = 32u64;
    let images = expected_source_images(cut);
    let expected_wal = expected_folded_wal_debit(31, 32);
    assert_eq!(expected_wal, 5, "cut 31->32 moves order 101 across regions");
    assert_eq!(expected_folded_wal_debit(2, 2), 0, "duplicate cut is 0 WAL");
    assert_eq!(
        expected_folded_wal_debit(2, 3),
        4,
        "same-customer edit is 4 WAL"
    );

    let sales_expected = sales_rows(cut);
    let mut orders_expected: Vec<(i64, i64, i64)> = orders(cut)
        .into_iter()
        .map(|(oid, _cid, cents)| (oid, cents, cents))
        .collect();
    orders_expected.sort_by_key(|(oid, _, _)| *oid);
    let counts: Vec<(&'static str, i64)> =
        sales_expected.iter().map(|(r, n, _)| (*r, *n)).collect();
    let sums: Vec<(&'static str, &str)> = sales_expected
        .iter()
        .map(|(r, _, s)| (*r, s.as_str()))
        .collect();

    let base_lin = json!({
        "source": SOURCE,
        "orders_source": SOURCE,
        "r3_source": SOURCE,
        "mapping": 1u8,
        "sequence": 40u64,
        "cut": cut,
        "floor": cut,
        "receipt": expected_receipt(cut),
        "images": images,
        "gap": Value::Null,
        "gaps": Value::Null,
    });
    let sales_val = json!({"status": "active", "cut": cut, "rows": sales_expected});
    let orders_val = json!({"status": "active", "cut": cut, "rows": orders_expected});
    let r2_val = json!({"status": "active", "cut": cut, "rows": counts});
    let r3_val = json!({"status": "active", "cut": cut, "rows": sums});
    let r4_val = json!({"status": "active", "cut": cut, "rows": counts});
    let r5_val = json!({"status": "active", "cut": cut, "rows": sums});
    let base_bags = [
        ("sales", &sales_val),
        ("orders", &orders_val),
        ("r2", &r2_val),
        ("r3", &r3_val),
        ("r4", &r4_val),
        ("r5", &r5_val),
    ];

    // Positive baseline must pass.
    check_oracle_at_cut(
        &base_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "positive_baseline",
    )
    .expect("valid cut-32 baseline must pass");

    // 1. Wrong source image at equal population (32 rows).
    let mut bad_lin = base_lin.clone();
    bad_lin["images"][0] =
        serde_json::to_value(Row::C(9, "WRONG_REGION_PADDING_00000000000".into())).unwrap();
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_image",
    )
    .unwrap_err();
    assert!(
        err.contains("exact source image set mismatch"),
        "got: {err}"
    );

    // 2. Wrong receipt.
    let mut bad_lin = base_lin.clone();
    bad_lin["receipt"] = json!(cut - 1);
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_receipt",
    )
    .unwrap_err();
    assert!(err.contains("receipt mismatch"), "got: {err}");

    // 3. Wrong mapping version.
    let mut bad_lin = base_lin.clone();
    bad_lin["mapping"] = json!(2u8);
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_mapping",
    )
    .unwrap_err();
    assert!(err.contains("mapping mismatch"), "got: {err}");

    // 4. Wrong source identity / orders_source / r3_source.
    let mut bad_lin = base_lin.clone();
    bad_lin["source"] = json!("wrong-source");
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_source",
    )
    .unwrap_err();
    assert!(err.contains("source identity mismatch"), "got: {err}");

    let mut bad_lin = base_lin.clone();
    bad_lin["orders_source"] = json!("wrong-orders-source");
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_orders_source",
    )
    .unwrap_err();
    assert!(err.contains("orders_source mismatch"), "got: {err}");

    let mut bad_lin = base_lin.clone();
    bad_lin["r3_source"] = json!("wrong-r3-source");
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_r3_source",
    )
    .unwrap_err();
    assert!(err.contains("r3_source mismatch"), "got: {err}");

    // 5. Invalid ownership sequence (0).
    let mut bad_lin = base_lin.clone();
    bad_lin["sequence"] = json!(0u64);
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_seq",
    )
    .unwrap_err();
    assert!(err.contains("invalid ownership sequence"), "got: {err}");

    // 6. Unexpected pending Build tail.
    let err = check_oracle_at_cut(
        &base_lin,
        &base_bags,
        cut,
        Some(1),
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_pending",
    )
    .unwrap_err();
    assert!(err.contains("unexpected pending Build tail"), "got: {err}");

    // 7. Wrong folded WAL debit (4 instead of independently derived 5 for cut 31->32).
    let err = check_oracle_at_cut(
        &base_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(4),
        "neg_wal",
    )
    .unwrap_err();
    assert!(err.contains("folded WAL debit mismatch"), "got: {err}");

    // 8. Wrong ledger remaining balance.
    let err = check_oracle_at_cut(
        &base_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_029),
        Some(5),
        Some(5),
        "neg_ledger",
    )
    .unwrap_err();
    assert!(err.contains("ledger remaining mismatch"), "got: {err}");

    // 9. Wrong result bag (r4).
    let bad_r4 = json!({"status": "active", "cut": cut, "rows": [("North", 99), ("South", 1)]});
    let mut bad_bags = base_bags;
    bad_bags[4] = ("r4", &bad_r4);
    let err = check_oracle_at_cut(
        &base_lin,
        &bad_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_bag",
    )
    .unwrap_err();
    assert!(err.contains("base bag r4 rows mismatch"), "got: {err}");

    // 10. Wrong floor.
    let mut bad_lin = base_lin.clone();
    bad_lin["floor"] = json!(cut - 1);
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_floor",
    )
    .unwrap_err();
    assert!(err.contains("floor mismatch"), "got: {err}");

    // 11. Unexpected gap / gaps.
    let mut bad_lin = base_lin.clone();
    bad_lin["gap"] = json!("unexpected-gap");
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_gap",
    )
    .unwrap_err();
    assert!(err.contains("unexpected gap"), "got: {err}");

    let mut bad_lin = base_lin.clone();
    bad_lin["gaps"] = json!([{"from": 1, "to": 2}]);
    let err = check_oracle_at_cut(
        &bad_lin,
        &base_bags,
        cut,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_gaps",
    )
    .unwrap_err();
    assert!(err.contains("unexpected gaps"), "got: {err}");

    // 12. Wrong state_cut.
    let err = check_oracle_at_cut(
        &base_lin,
        &base_bags,
        cut - 1,
        None,
        cut,
        &images,
        SOURCE,
        1,
        Some(8_028),
        Some(8_028),
        Some(5),
        Some(5),
        "neg_state_cut",
    )
    .unwrap_err();
    assert!(err.contains("cut mismatch"), "got: {err}");
}

/// Semantic controls proving `verify_post_close_durable` isolates BOTH `MEMORY` and
/// `WITNESS` so disposable-fork operations cannot contaminate an outer recorded branch,
/// inventory, or sealed ledger, while the unisolated control demonstrably leaks.
pub(super) async fn test_post_close_observer_isolation_control() -> Outcome<Value> {
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);

    let raw = Arc::new(InMemory::new());
    let rec = Arc::new(super::ms153a0::recorder::Recorder::new("obs-iso-ctrl"));
    let store = Arc::new(Store::with_recorder(raw.clone(), 0, rec.clone()));
    let r_after_close = MEMORY
        .scope(
            store.clone(),
            WITNESS.scope(rec.clone(), async {
                let (a, _s, _e) = fresh(ApplicationQuery::Semi, seed_32_changes()).await?;
                let r = a.ledger_remaining();
                a.close().await?;
                Ok::<_, Box<dyn std::error::Error>>(r)
            }),
        )
        .await?;

    let pre_events_len = rec.snapshot_events().len();
    let pre_branch = rec.branch_snapshot(0);
    let (parent_objs_before, parent_bytes_before) = physical_exposure(&raw).await?;
    let closed_m = Admin::builder(MS147_PATH, raw.clone())
        .build()
        .read_manifest(None)
        .await?
        .ok_or("isolation control: missing manifest")?;
    let (_v, closed_e0_r) =
        recovery_tail::verify_with_versions(raw.clone(), MS147_PATH, &closed_m, None).await?;

    // Positive control: `verify_post_close_durable` called INSIDE an outer `WITNESS`
    // bound to `rec` (and a separate `outer_witness`) must leak zero events and leave
    // `raw`, `rec`'s branch state, and the sealed ledger completely untouched.
    let outer_witness = Arc::new(ForkWitness::default());
    let obs = WITNESS
        .scope(
            outer_witness.clone(),
            verify_post_close_durable(&raw, 1, closed_e0_r),
        )
        .await?;
    assert_eq!(
        outer_witness.total_events(),
        0,
        "positive control failed: isolated verify_post_close_durable leaked into outer ForkWitness"
    );
    let obs_put_attempts = obs["witness"]["put_attempts"].as_u64().unwrap_or(0);
    assert!(
        obs_put_attempts > 0,
        "positive control sanity failed: isolated ForkWitness observed 0 put_attempts"
    );

    // Repeat with `rec` itself as the outer `WITNESS`.
    let obs_rec = WITNESS
        .scope(rec.clone(), verify_post_close_durable(&raw, 1, closed_e0_r))
        .await?;
    assert_eq!(
        rec.snapshot_events().len(),
        pre_events_len,
        "positive control failed: isolated verify_post_close_durable leaked events into Recorder"
    );
    assert_eq!(
        rec.branch_snapshot(0),
        pre_branch,
        "positive control failed: isolated verify_post_close_durable contaminated Recorder branch 0"
    );
    let (parent_objs_after, parent_bytes_after) = physical_exposure(&raw).await?;
    assert_eq!(
        (parent_objs_after, parent_bytes_after),
        (parent_objs_before, parent_bytes_before),
        "positive control failed: parent inventory changed"
    );
    let seal_ord = rec
        .seal(0, "pass", r_after_close)
        .ok_or("isolation control: failed sealing branch 0")?;
    let sealed_events = rec.snapshot_events();
    let last_ev = sealed_events
        .last()
        .ok_or("isolation control: missing Sealed event")?;
    assert_eq!(last_ev.ordinal, seal_ord);
    assert!(matches!(
        &last_ev.event,
        super::ms153a0::recorder::EventKind::Sealed {
            remaining_balance,
            outcome,
            ..
        } if remaining_balance == &r_after_close && outcome == "pass"
    ));

    // Negative control: omitting `WITNESS.scope(...)` (the pre-fix PR #945 pattern)
    // MUST demonstrably leak disposable-fork witness events into `leak_witness`.
    let leak_fork = Arc::new(raw.fork());
    let leak_witness = Arc::new(ForkWitness::default());
    MEMORY
        .scope(
            leak_fork.clone(),
            WITNESS.scope(leak_witness.clone(), async {
                let mut e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                let a = open(&mut e, false).await?;
                a.close().await?;
                Ok::<_, Box<dyn std::error::Error>>(())
            }),
        )
        .await?;
    let leaked_events = leak_witness.total_events();
    assert!(
        leaked_events > 0,
        "negative control failed: unisolated fork open/close produced 0 witness events"
    );

    Ok(json!({
        "status": "pass",
        "positive_outer_fork_witness_events": outer_witness.total_events(),
        "positive_isolated_put_attempts": obs_put_attempts,
        "positive_recorder_events_delta": 0,
        "positive_recorder_branch_unchanged": true,
        "positive_parent_inventory_unchanged": true,
        "positive_sealed_ledger_remaining": r_after_close,
        "positive_recorder_run_reconciled": obs_rec["witness"]["reconciled"],
        "negative_unisolated_leaked_events": leaked_events,
    }))
}
