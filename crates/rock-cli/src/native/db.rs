//! One serialized writer under supervised exclusion. The bucket name is
//! the never-reused installation ID. No local cache or second commit record.
use super::{
    Outcome, State,
    recovery_budget::{
        Budget, Cost, HIGH_DRAIN_ENTRY_TAIL, IdDemand, IdHighwater, MAX_MANIFEST_BYTES,
    },
    recovery_dispatch, recovery_tail,
    supervision::Launch,
};
use futures_util::TryStreamExt;
use object_store::ObjectStore;
use serde_json::{Value, json};
use slatedb::{
    Db, GarbageCollectorBuilder, Settings, WriteBatch,
    admin::Admin,
    compactor::{
        CompactionScheduler, CompactionSchedulerSupplier, CompactionSpec, CompactorStateView,
        SizeTieredCompactionSchedulerSupplier, SourceId,
    },
    config::{FlushOptions, FlushType, GarbageCollectorDirectoryOptions, GarbageCollectorOptions},
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy)]
pub(super) enum BatchKind {
    Owner,
    Data,
    Delivery,
    Build,
    Activate,
    Cancel,
    Drop,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum PreventiveMaintenanceMode {
    #[default]
    Disabled,
    #[cfg_attr(
        not(all(test, debug_assertions, feature = "test-publication-gate")),
        allow(dead_code)
    )]
    Enabled,
}

pub(super) const PREVENTIVE_DEADLINE: Duration = Duration::from_secs(12);
const PREVENTIVE_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(super) struct PreventiveReport {
    pub triggered: bool,
    pub effective_before_objects: usize,
    pub effective_before_bytes: u64,
    pub effective_after_objects: usize,
    pub effective_after_bytes: u64,
    pub inventory_before_objects: usize,
    pub inventory_before_bytes: u64,
    pub inventory_after_objects: usize,
    pub inventory_after_bytes: u64,
    pub checkpoints_before: usize,
    pub checkpoints_after: usize,
    pub l0_before: usize,
    pub l0_after: usize,
    pub manifest_before: u64,
    pub manifest_after: u64,
    pub compactions_before: u64,
    pub compactions_after: u64,
    pub ledger_before: Option<usize>,
    pub ledger_after: Option<usize>,
    pub polls: usize,
    pub gc_ran: bool,
    pub elapsed_ms: u64,
    pub control_calls_spent: usize,
    pub control_put_objects_spent: usize,
    pub control_put_bytes_spent: u64,
    pub work_calls_spent: usize,
    pub work_put_objects_spent: usize,
    pub work_put_bytes_spent: u64,
    pub settled: bool,
}

pub(super) mod inherited;

const ONLINE_L0: usize = 4;
const CHECKPOINT_LIFETIME: Duration = Duration::from_secs(2);

#[derive(Default)]
struct Inventory {
    cost: Cost,
    manifest: u64,
    last_wal: u64,
    wal: usize,
    compactions: u64,
    compacted_ids: inherited::CompactedIds,
}

async fn inventory(store: &dyn ObjectStore, path: &str) -> Outcome<Inventory> {
    inventory_with_snapshot(store, path, None).await
}

#[cfg(test)]
pub(super) async fn inventory_cost_for_test(
    store: &dyn ObjectStore,
    path: &str,
) -> Outcome<super::recovery_budget::Cost> {
    inventory(store, path).await.map(|inventory| inventory.cost)
}

async fn inventory_with_snapshot(
    store: &dyn ObjectStore,
    path: &str,
    mut snapshot: Option<&mut inherited::Snapshot>,
) -> Outcome<Inventory> {
    let mut list = store.list(None);
    let mut total = Inventory::default();
    let limit = recovery_tail::inventory_limit(path);
    let prefix = format!("{path}/");
    while let Some(item) = list.try_next().await? {
        let name = item
            .location
            .as_ref()
            .strip_prefix(&prefix)
            .ok_or("wrong store identity")?;
        if let Some(id) = name
            .rsplit('/')
            .next()
            .and_then(|s| s.strip_suffix(".compactions"))
        {
            total.compactions = total.compactions.max(id.parse()?);
        }
        if path.starts_with("ms110-v3/") || super::online_prefix(path) {
            if item.size > 2 << 20 {
                return Err("oversize storage object".into());
            }
            let revision = |dir: &str, suffix: &str| -> Outcome<u64> {
                let id = name
                    .strip_prefix(dir)
                    .and_then(|n| n.strip_suffix(suffix))
                    .ok_or("wrong storage key")?
                    .parse::<u64>()?;
                if id == 0 || name != format!("{dir}{id:020}{suffix}") {
                    return Err("invalid storage id".into());
                }
                Ok(id)
            };
            match name.split_once('/') {
                Some(("wal", _)) => total.last_wal = total.last_wal.max(revision("wal/", ".sst")?),
                Some(("manifest", _)) => {
                    if item.size > MAX_MANIFEST_BYTES {
                        return Err("oversize manifest object".into());
                    }
                    total.manifest = total.manifest.max(revision("manifest/", ".manifest")?)
                }
                Some(("compactions", _)) => {
                    revision("compactions/", ".compactions")?;
                }
                Some(("gc", "manifest.boundary" | "compactions.boundary")) => {}
                Some(("compacted", file))
                    if file.strip_suffix(".sst").is_some_and(|id| {
                        id.len() == 26
                            && id
                                .bytes()
                                .all(|v| v.is_ascii_uppercase() || v.is_ascii_digit())
                    }) =>
                {
                    let sst_id = inherited::parse_ulid_key(
                        file.strip_suffix(".sst").ok_or("wrong storage key")?,
                    )?;
                    total.compacted_ids.record_compacted(sst_id)?;
                }
                _ => return Err("unexpected storage object".into()),
            }
        }
        total.cost.objects += 1;
        total.wal += usize::from(name.starts_with("wal/"));
        total.cost.bytes = total
            .cost
            .bytes
            .checked_add(item.size)
            .ok_or("inventory overflow")?;
        if total.cost.objects > limit.objects || total.cost.bytes > limit.bytes {
            return Err("recovery reserve".into());
        }
        if let Some(record) = snapshot.as_deref_mut() {
            record.record(item);
        }
    }
    Ok(total)
}

pub(super) fn settings(ms110: bool) -> Settings {
    let tick = Duration::from_millis(250);
    let mut settings = Settings {
        flush_interval: None,
        manifest_poll_interval: tick,
        manifest_update_timeout: Duration::from_secs(5),
        object_store_max_retries: Some(0),
        max_unflushed_bytes: 4 << 20,
        l0_sst_size_bytes: 1 << 20,
        garbage_collector_options: None,
        ..Default::default()
    };
    if let Some(c) = &mut settings.compactor_options {
        if ms110 {
            // A small owner-only run may never match the seed's size tier.
            c.scheduler_options
                .insert("sorted_run_consolidation_threshold".into(), "2".into());
        }
        c.poll_interval = tick;
        // Recover a killed compaction before the eight-L0 flush limit
        // strands idle replacements behind the default 30-second timeout.
        c.worker_heartbeat_timeout = Duration::from_secs(2);
        c.commit_compacted_interval = tick;
        c.manifest_update_timeout = settings.manifest_update_timeout;
        c.checkpoint_lifetime = CHECKPOINT_LIFETIME;
        c.max_concurrent_compactions = 1;
        c.object_store_max_retries = Some(0);
        if let Some(w) = &mut c.worker {
            w.compactions_poll_interval = tick;
            w.heartbeat_interval = tick;
            w.max_concurrent_compactions = 1;
            w.max_fetch_tasks = 1;
            w.object_store_max_retries = Some(0);
        }
    }
    settings
}

pub(super) fn writer_settings(ms110: bool, path: &str) -> Settings {
    let mut writer = settings(ms110);
    if super::online_prefix(path) {
        // Only stock writers can compact. Keep the other four L0 slots
        // available for recovery even when an activation is interrupted.
        writer.l0_max_ssts = ONLINE_L0;
        writer.l0_max_ssts_per_key = ONLINE_L0;
        // Budget the heartbeat writes of a slow inherited merge. Reclaim
        // a lost worker early enough to finish within the 12s flush limit.
        if let Some(c) = &mut writer.compactor_options {
            c.worker_heartbeat_timeout = Duration::from_secs(8);
            if let Some(w) = &mut c.worker {
                w.heartbeat_interval = Duration::from_secs(5);
                if path.starts_with("ms147-v1/") {
                    // Only new jobs are planned here. SlateDB resumes persisted ranges verbatim.
                    w.max_subcompactions = 1;
                }
            }
        }
    }
    writer
}

// The fresh online format has one tree and at most one sorted run.
// Fold that run into each L0 merge, avoiding an independent consolidation
// that could compete with the mandatory owner flush or terminal WAL.
struct OnlineScheduler(Box<dyn CompactionScheduler>);

pub(super) struct OnlineSupplier;

#[cfg(test)]
pub(super) mod compaction_test;

impl CompactionSchedulerSupplier for OnlineSupplier {
    fn compaction_scheduler(
        &self,
        options: &slatedb::config::CompactorOptions,
    ) -> Box<dyn CompactionScheduler + Send + Sync> {
        Box::new(OnlineScheduler(
            SizeTieredCompactionSchedulerSupplier.compaction_scheduler(options),
        ))
    }
}

fn online_job(spec: &CompactionSpec) -> bool {
    let sources = spec.sources();
    let l0 = sources
        .iter()
        .take_while(|s| matches!(s, SourceId::SstView(_)))
        .count();
    spec.segment().is_empty()
        && spec.destination() == Some(0)
        && sources.len() <= 8
        && l0 >= ONLINE_L0
        && matches!(&sources[l0..], [] | [SourceId::SortedRun(0)])
}

impl CompactionScheduler for OnlineScheduler {
    fn propose(&self, state: &CompactorStateView) -> Vec<CompactionSpec> {
        let head = state.manifest();
        if head.l0().len() < ONLINE_L0
            || state
                .compactions()
                .is_some_and(|jobs| jobs.recent_compactions().any(|job| job.active()))
        {
            return vec![];
        }
        // Keep the oldest consecutive inputs within SlateDB's eight-source limit.
        let skip = (head.l0().len() + head.compacted().len()).saturating_sub(8);
        let inputs = head
            .l0()
            .iter()
            .skip(skip)
            .map(|v| SourceId::SstView(v.id))
            .chain(head.compacted().iter().map(|r| SourceId::SortedRun(r.id)))
            .collect();
        let job = CompactionSpec::new(inputs, 0);
        if online_job(&job) { vec![job] } else { vec![] }
    }

    fn validate(
        &self,
        state: &CompactorStateView,
        spec: &CompactionSpec,
    ) -> Result<(), slatedb::Error> {
        self.0.validate(state, spec)
    }
}

fn writer_builder(
    path: String,
    writer: Arc<dyn ObjectStore>,
    budget: Option<&Budget>,
) -> Outcome<slatedb::DbBuilder<String>> {
    let mut settings = writer_settings(budget.is_some(), &path);
    let mut builder = Db::builder(path.clone(), writer.clone());
    if super::online_prefix(&path) {
        budget.ok_or("missing online budget")?;
        let compactor = slatedb::CompactorBuilder::new(path, writer)
            .with_options(
                settings
                    .compactor_options
                    .take()
                    .ok_or("missing online compactor")?,
            )
            .with_scheduler_supplier(Arc::new(OnlineSupplier));
        builder = builder.with_compactor_builder(compactor);
    }
    Ok(builder.with_settings(settings))
}

#[derive(Default)]
pub(super) struct Maintenance {
    progress: Option<(slatedb::VersionedManifest, u64)>,
    polls_until_collection: u8,
}

impl Maintenance {
    // A failed job can return to Scheduled indefinitely, writing new
    // .compactions versions even without input and with successful GC.
    pub(super) fn observe(
        &mut self,
        manifest: slatedb::VersionedManifest,
        revision: u64,
    ) -> Outcome<()> {
        if let Some((old, start)) = &self.progress
            && old.compacted() == manifest.compacted()
            && old.last_compacted_l0_sst_view_id() == manifest.last_compacted_l0_sst_view_id()
        {
            let attempts = revision
                .checked_sub(*start)
                .ok_or("compaction regression")?;
            if attempts >= 32 {
                return Err("compaction stalled".into());
            }
        } else {
            self.progress = Some((manifest, revision));
        }
        Ok(())
    }
}

fn bounded_commit_rows(
    batch_rows: usize,
    activation: bool,
    format: super::NativeFormat,
) -> Outcome<usize> {
    let rows = batch_rows
        .checked_add(usize::from(activation))
        .ok_or("batch row bound")?;
    if rows > format.max_batch_rows() {
        return Err("batch row bound".into());
    }
    Ok(rows)
}

fn precharge_initial_engine(
    counters: &mut super::counters::Counters,
    init_work: usize,
    replacement: bool,
) -> Outcome<()> {
    if replacement {
        counters.begin_work();
        counters.charge_read_work(init_work)?;
    }
    Ok(())
}

/// Transient pre-open C4b binding carried only on nonfresh MS-147 stock open
/// classified `OutputAlreadySelected` (MS-153A.1 v8 §2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct C4bRequirement {
    pub(super) job_id: inherited::UlidKey,
    pub(super) preopen_manifest_id: u64,
    pub(super) writer_epoch: u64,
    pub(super) verified_storage_seq: u64,
    pub(super) verified_wal_highwater: u64,
    pub(super) preopen_versions_left: usize,
}

pub(super) struct Authority {
    pub db: Db,
    pub(super) epoch: u64,
    store: Arc<dyn ObjectStore>,
    path: String,
    format: super::NativeFormat,
    sales128: bool,
    budget: Option<Budget>,
    c4b: Option<C4bRequirement>,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    startup_versions: Option<(u64, usize)>,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    startup_compacted: Vec<String>,
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    witness: Option<Arc<dyn recovery_dispatch::Witness>>,
    version_ledger: Option<std::sync::Mutex<recovery_tail::ProfileVersionLedger>>,
    through: u64,
    continuation: recovery_tail::Continuation,
    control_serialized_bytes: std::sync::atomic::AtomicUsize,
    control_put_bytes: std::sync::atomic::AtomicUsize,
    control_commits: std::sync::atomic::AtomicUsize,
}

struct Prepared {
    inherited: Option<inherited::Worker>,
    path: String,
    format: super::NativeFormat,
    sales128: bool,
    store: Arc<dyn ObjectStore>,
    writer: Arc<dyn ObjectStore>,
    budget: Option<Budget>,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    startup_manifest: u64,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    startup_compacted: Vec<String>,
    versions_left: Option<usize>,
    expected: u64,
    through: u64,
    continuation: recovery_tail::Continuation,
    c4b: Option<C4bRequirement>,
    maintenance: Option<(slatedb::VersionedManifest, recovery_tail::Verified)>,
}

fn recovery_basis_matches(
    current: &slatedb::VersionedManifest,
    selected_id: u64,
    replay_after: u64,
    writer_epoch: u64,
) -> bool {
    current.id() == selected_id
        && current.replay_after_wal_id() == replay_after
        && current.writer_epoch() == writer_epoch
}

async fn prepare(
    launch: Launch<'_>,
    fresh: bool,
    overlap: Option<u8>,
    drain: bool,
    mut evaluation: Option<&mut super::counters::Counters>,
) -> Outcome<Prepared> {
    let online = super::online_profile()?;
    let query = launch.query();
    let format = super::native_format(query)?;
    let (port, bucket, automatic) = launch.consume(fresh, drain, format)?;
    if automatic
        && (overlap != Some(5)
            || super::direct::enabled()
            || !super::subscription::enabled()
            || super::subscription::target() != super::state::Target::Sales)
    {
        return Err("wrong automatic recovery profile".into());
    }
    if !fresh && format == super::NativeFormat::Ms147 {
        let meter = evaluation.as_deref_mut().ok_or("missing recovery meter")?;
        meter.protect_ms147_recovery()?;
        if !drain {
            meter.charge_read_work(inherited::CAPTURE_WORK)?;
        }
    }
    let version = match format {
        super::NativeFormat::Ms147 => "ms147-v1",
        super::NativeFormat::Ms146 => "ms146-v1",
        super::NativeFormat::Legacy => {
            if super::subscription::enabled() {
                "ms140-v2"
            } else if online {
                if query.is_some() {
                    "ms130-v1"
                } else {
                    "ms120-v1"
                }
            } else {
                match std::env::var("ROCKSTREAM_NATIVE_MS110") {
                    Ok(value) if value == "1" => "ms110-v3",
                    Err(std::env::VarError::NotPresent) if overlap.is_some() => "ms106-v1",
                    Err(std::env::VarError::NotPresent) => "ms105-v1",
                    _ => return Err("invalid native format".into()),
                }
            }
        }
    };
    if drain && !online && version != "ms110-v3" {
        return Err("drain requires MS-110".into());
    }
    // Keep the caller's Silo bucket. Only the internal installation prefix differs.
    let name = super::direct::store_prefix(
        bucket,
        super::direct::enabled(),
        super::subscription::enabled() || format.keyed(),
    )?;
    let path = format!("{version}/{name}");
    let budget = (online || version == "ms110-v3").then(|| Budget::new(&path));
    let latest_revisions = recovery_dispatch::RevisionWitnesses::default();
    let store = match &budget {
        Some(b) => recovery_dispatch::store(
            port,
            bucket,
            &path,
            Arc::new(b.clone()),
            latest_revisions.clone(),
        )?,
        None => super::super::silo_store(port, bucket, 1)?,
    };
    let mut snapshot = inherited::Snapshot::for_open(format, fresh, drain);
    let total = inventory_with_snapshot(store.as_ref(), &path, snapshot.as_mut()).await?;
    let mut inherited = None;
    if fresh != (total.cost.objects == 0) {
        return Err("wrong store identity".into());
    }
    // Db::open can initialize an absent manifest. Require the existing
    // manifest and a contiguous replay range before claiming its epoch.
    let mut last_wal = 0;
    let mut files = 0;
    let mut continuation = recovery_tail::Continuation::Normal;
    let mut activation_continuation = recovery_tail::Continuation::Normal;
    let mut prior_tail = 0;
    let mut id_stage_tail = 0;
    let mut maintenance = None;
    let mut maintenance_retry = false;
    let mut drain_failures = 0;
    let mut epoch_gap = 0;
    let mut ownerless_fences = 0;
    let mut low_manifest_retry = false;
    let mut checkpoint_prune_id_needed = false;
    let mut versions_left =
        (format == super::NativeFormat::Ms147).then_some(recovery_tail::ONLINE_VERSIONS);
    let mut sales128 = fresh && format == super::NativeFormat::Ms147 && super::sales128_profile();
    let mut c4b: Option<C4bRequirement> = None;
    let remaining = u64::MAX;
    let mut id_highwater = IdHighwater::new(0, 0, 0, 0, 0, 0, 0);
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    let mut startup_compacted = Vec::new();
    let expected = if fresh {
        0
    } else {
        let manifest = Admin::builder(path.clone(), store.clone())
            .build()
            .read_manifest(None)
            .await?
            .ok_or("missing manifest")?;
        if !manifest.initialized() || !manifest.external_dbs().is_empty() {
            return Err("wrong store identity".into());
        }
        let epoch = manifest.writer_epoch();
        if budget.is_some() {
            let admin = Admin::builder(path.clone(), store.clone()).build();
            let jobs = admin
                .read_compactions(None)
                .await?
                .ok_or("missing compactions")?;
            if manifest.id() != total.manifest
                || jobs.id() != total.compactions
                || jobs.compactor_epoch() > manifest.compactor_epoch()
            {
                return Err("inconsistent metadata".into());
            }
            if online {
                let mut active = jobs.recent_compactions().filter(|job| job.active());
                let first = active.next();
                if manifest.compacted().len() > 1
                    || manifest.compacted().iter().any(|r| r.id != 0)
                    || first.is_some_and(|job| !online_job(job.spec()))
                    || active.next().is_some()
                {
                    return Err("invalid online compaction".into());
                }
                if let (Some(record), Some(job)) = (snapshot.take(), first) {
                    inherited = record.running(
                        manifest.l0().len(),
                        job.status(),
                        job.worker().map(|w| w.last_heartbeat_ms),
                    );
                }
            }
            let ms147_disposition = if format == super::NativeFormat::Ms147 {
                evaluation
                    .as_deref_mut()
                    .ok_or("missing recovery meter")?
                    .charge_read_work(inherited::CLASSIFY_WORK)?;
                Some(inherited::classify_inherited(
                    &manifest,
                    &jobs,
                    &total.compacted_ids,
                )?)
            } else {
                None
            };
            let (verified, verified_versions_left) = recovery_tail::verify_with_versions(
                store.clone(),
                &path,
                &manifest,
                evaluation.as_deref_mut(),
            )
            .await?;
            // A valid but different SQL definition must not spend a writer fence.
            verified.check_definition(query)?;
            if !drain && format == super::NativeFormat::Ms147 {
                let after = manifest.replay_after_wal_id();
                let through = after
                    .checked_add(u64::try_from(verified.files)?)
                    .ok_or("WAL overflow")?;
                if total.last_wal > through {
                    return Err("changed WAL end".into());
                }
                let reader = super::recovery_drain::wal_reader(store.clone(), &path)?;
                super::recovery_drain::check_wal_end(&reader, after, through).await?;
                let current = Admin::builder(path.clone(), store.clone())
                    .build()
                    .read_manifest(None)
                    .await?
                    .ok_or("missing manifest")?;
                if !recovery_basis_matches(&current, manifest.id(), after, epoch) {
                    return Err("changed recovery manifest".into());
                }
            }
            if let Some(disposition) = ms147_disposition {
                let route = if drain {
                    super::counters::Ms147Route::Drain
                } else if let inherited::InheritedDisposition::OutputAlreadySelected { job_id } =
                    disposition
                {
                    let wal_highwater = manifest
                        .replay_after_wal_id()
                        .checked_add(u64::try_from(verified.files)?)
                        .ok_or("WAL highwater overflow")?;
                    c4b = Some(C4bRequirement {
                        job_id,
                        preopen_manifest_id: manifest.id(),
                        writer_epoch: manifest.writer_epoch(),
                        verified_storage_seq: verified.seq,
                        verified_wal_highwater: wal_highwater,
                        preopen_versions_left: verified_versions_left,
                    });
                    super::counters::Ms147Route::ReconcileSelected
                } else {
                    super::counters::Ms147Route::Stock
                };
                // Before either offline collection fallback or the epoch claim.
                evaluation
                    .ok_or("missing recovery meter")?
                    .check_ms147_route(route)?;
                versions_left = Some(verified_versions_left);
                sales128 = verified.sales128;
                #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
                {
                    startup_compacted = manifest
                        .compacted()
                        .iter()
                        .flat_map(|run| run.sst_views())
                        .map(|v| v.sst.id.value().to_string())
                        .collect();
                }
            }
            files = verified.files;
            continuation = verified.continuation;
            let normalized_tail =
                Budget::normalize_normal_tail(continuation, verified.files, verified.ready_tail);
            prior_tail = normalized_tail;
            id_stage_tail = normalized_tail;
            activation_continuation =
                Budget::transition_continuation(continuation, drain, verified.files);
            epoch_gap = writer_epoch_gap(manifest.writer_epoch(), verified.epoch)?;
            ownerless_fences = verified.ownerless_fences;
            checkpoint_prune_id_needed = has_pending_checkpoint_prune(&manifest);
            // A Low stock retry can compact. Repeated optional owner-only drains
            // would consume the L0 slots reserved for mandatory transitions.
            low_manifest_retry = stock_retry(drain && !online, &verified, epoch_gap)?;
            let low_recompute =
                !drain && Budget::low_recomputes_tail(continuation, verified.ready_tail);
            let normal_recompute = !drain
                && Budget::normal_recomputes_tail(
                    continuation,
                    verified.files,
                    verified.ready_tail,
                );
            if low_recompute || normal_recompute {
                // Rebuild both horizons from current inventory and durable identifier highwaters.
                prior_tail = 0;
                if normal_recompute || verified.ready_tail < 64 {
                    id_stage_tail = 0;
                }
            }
            if continuation == recovery_tail::Continuation::High && verified.files > 1 {
                return Err("invalid high continuation".into());
            }
            maintenance_retry = drain_retry(
                verified.files,
                epoch_gap,
                verified.continuation,
                verified.ready_tail,
            ) && !low_manifest_retry;
            if maintenance_retry {
                drain_failures = drain_failure_count(
                    verified.files,
                    epoch_gap,
                    verified.continuation,
                    verified.ready_tail,
                );
            }
            let requires_drain = requires_drain(
                verified.files,
                epoch_gap,
                verified.continuation,
                verified.ready_tail,
            ) && !low_manifest_retry;
            if automatic
                && ownerless_fences
                    .checked_add(epoch_gap)
                    .is_none_or(|debt| debt >= 2)
            {
                return Err("explicit recovery required".into());
            }
            if requires_drain != drain
                && (automatic
                    || !(drain
                        && early_drain_allowed(verified.files, epoch_gap, verified.continuation)))
            {
                return Err(if drain {
                    "drain requires a 63–68 file suffix or an interrupted open"
                } else {
                    "verified WAL or writer epoch requires exclusive native drain"
                }
                .into());
            }
            last_wal = manifest
                .replay_after_wal_id()
                .checked_add(u64::try_from(verified.files)?)
                .ok_or("WAL overflow")?;
            let run = manifest
                .compacted()
                .iter()
                .map(|r| r.id)
                .chain(
                    jobs.recent_compactions()
                        .filter_map(|job| job.spec().destination()),
                )
                .max()
                .unwrap_or(0);
            // Admit each identifier namespace against its own durable headroom.
            // The old scalar minimum made unrelated counters consume one another's reserve.
            id_highwater = IdHighwater::new(
                manifest.id(),
                jobs.id(),
                epoch,
                manifest.compactor_epoch().max(jobs.compactor_epoch()),
                verified.seq,
                last_wal.max(total.last_wal),
                u64::from(run),
            );
            if drain {
                maintenance = Some((manifest, verified));
            }
        } else {
            let mut wal = store.list(Some(&format!("{path}/wal").into()));
            let mut ids = Vec::new();
            while let Some(item) = wal.try_next().await? {
                let id = item
                    .location
                    .filename()
                    .and_then(|s| s.strip_suffix(".sst"))
                    .ok_or("invalid WAL name")?
                    .parse::<u64>()?;
                if id > manifest.replay_after_wal_id() {
                    if ids.len() == 64 {
                        return Err("replay reserve".into());
                    }
                    ids.push(id);
                }
            }
            ids.sort_unstable();
            let mut last = manifest.replay_after_wal_id();
            for id in ids {
                if last.checked_add(1) != Some(id) {
                    return Err("missing WAL".into());
                }
                last = id;
            }
        }
        epoch
    };
    let budget = if let Some(control) = budget {
        let available = control.credits(total.cost, remaining);
        let required = Budget::minimum(files, drain, false).ok_or("invalid recovery suffix")?;
        let terminal = terminal_recovery(
            std::env::var("ROCKSTREAM_NATIVE_TERMINAL"),
            available,
            required,
            fresh,
            drain,
        )?;
        if automatic && terminal {
            return Err("explicit recovery required".into());
        }
        let max_batch_rows = format.max_batch_rows();
        let demand = if terminal {
            IdDemand::terminal_drain().with_cleanup_manifest(checkpoint_prune_id_needed)?
        } else if low_manifest_retry {
            IdDemand::low_for_tail_after_failures_and_cleanup(
                max_batch_rows,
                id_stage_tail,
                ownerless_fences,
                epoch_gap,
                checkpoint_prune_id_needed,
            )?
        } else if fresh {
            IdDemand::fresh(max_batch_rows)?
        } else if continuation == recovery_tail::Continuation::High
            || activation_continuation == recovery_tail::Continuation::High
        {
            let high_tail = high_recovery_tail(continuation, files, prior_tail);
            IdDemand::high(max_batch_rows, high_tail, drain_failures)?
                .with_cleanup_manifest(checkpoint_prune_id_needed)?
        } else if drain {
            let attempts = IdDemand::low_drain_attempts(id_stage_tail, required, drain_failures)?;
            if continuation == recovery_tail::Continuation::Normal {
                IdDemand::normal_drain_with_cleanup(
                    max_batch_rows,
                    id_stage_tail,
                    attempts,
                    checkpoint_prune_id_needed,
                )?
            } else {
                IdDemand::low_for_tail_with_drains_and_cleanup(
                    max_batch_rows,
                    id_stage_tail,
                    attempts,
                    checkpoint_prune_id_needed,
                )?
            }
        } else if continuation == recovery_tail::Continuation::Normal {
            IdDemand::normal_for_tail_with_cleanup(
                max_batch_rows,
                id_stage_tail,
                files,
                checkpoint_prune_id_needed,
            )?
        } else {
            IdDemand::low_for_tail_with_cleanup(
                max_batch_rows,
                id_stage_tail,
                checkpoint_prune_id_needed,
            )?
        };
        if let Err(error) = control.attach_ids(id_highwater, demand) {
            if automatic {
                return Err(error);
            }
            // ID refusal cannot be repaired by checkpoint pruning: a
            // deletion-only collection may release eligible objects, but it
            // cannot advance a durable ID counter or change protected refs.
            let refusal = identifier_reserve_failure(&error.to_string());
            let cleanup = control.cleanup_stage(
                total.cost,
                remaining,
                files,
                drain,
                if maintenance_retry { drain_failures } else { 0 },
                terminal,
                false,
                fresh,
                Budget::reserve_continuation(continuation, activation_continuation, drain),
                prior_tail,
            );
            if cleanup.is_ok() {
                collect_once(&path, store.clone()).await;
                control.check()?;
                let after = inventory(store.as_ref(), &path).await?;
                return Err(format!(
                    "{refusal}; deletion-only collection left {} objects, {} bytes",
                    after.cost.objects, after.cost.bytes
                )
                .into());
            }
            return Err(refusal.into());
        }
        let admission = if fresh {
            control
                .clone()
                .activate_fresh(total.cost, last_wal, remaining, files)
        } else if maintenance_retry {
            control.clone().activate_drain_retry_stage_with_cleanup(
                total.cost,
                last_wal,
                remaining,
                files,
                drain_failures,
                terminal,
                continuation,
                activation_continuation,
                prior_tail,
                checkpoint_prune_id_needed,
            )
        } else {
            control.clone().activate_transition_with_cleanup(
                total.cost,
                last_wal,
                drain,
                remaining,
                files,
                terminal,
                continuation,
                activation_continuation,
                prior_tail,
                checkpoint_prune_id_needed,
            )
        };
        match admission {
            Ok(writer) => {
                if automatic {
                    writer.check_automatic(
                        total.cost,
                        files,
                        drain,
                        epoch_gap,
                        versions_left.ok_or("missing version ledger")?,
                    )?;
                }
                Some(writer)
            }
            Err(error) if !automatic && error.to_string() == "recovery reserve" => {
                // Excluded predecessors, validated authority and no writer. A
                // cleanup-only invocation may release old debt before the
                // current activation grant. Reopen only on a new invocation
                // after the supervisor drains outstanding I/O.
                let manifest_prune = wait_for_expiring_checkpoints(&path, store.clone()).await?;
                control.cleanup_stage(
                    total.cost,
                    remaining,
                    files,
                    drain,
                    if maintenance_retry { drain_failures } else { 0 },
                    terminal,
                    manifest_prune,
                    fresh,
                    Budget::reserve_continuation(continuation, activation_continuation, drain),
                    prior_tail,
                )?;
                collect_once(&path, store.clone()).await;
                control.check()?;
                let after = inventory(store.as_ref(), &path).await?;
                let reason = if early_drain_allowed(files, 0, continuation) {
                    "verified 63–66-file suffix requires exclusive native drain".to_owned()
                } else {
                    error.to_string()
                };
                return Err(format!(
                    "{reason} after offline collection: {} objects, {} bytes",
                    after.cost.objects, after.cost.bytes
                )
                .into());
            }
            Err(error) => {
                return Err(format!("{error}, {available} recovery attempts available").into());
            }
        }
    } else {
        None
    };
    let writer = match &budget {
        Some(b) => {
            recovery_dispatch::store(port, bucket, &path, Arc::new(b.clone()), latest_revisions)?
        }
        None => store.clone(),
    };
    let continuation = if activation_continuation == recovery_tail::Continuation::Normal
        && budget
            .as_ref()
            .map(Budget::ready_tail)
            .transpose()?
            .is_some_and(|tail| {
                Budget::continuation_requires_drain(recovery_tail::Continuation::Low, tail)
            }) {
        recovery_tail::Continuation::Low
    } else {
        activation_continuation
    };
    Ok(Prepared {
        inherited,
        path,
        format,
        sales128,
        store,
        writer,
        budget,
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_manifest: total.manifest,
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_compacted,
        versions_left,
        expected,
        through: last_wal,
        continuation,
        c4b,
        maintenance,
    })
}

pub(super) fn terminal_recovery(
    value: Result<String, std::env::VarError>,
    available: usize,
    required: usize,
    fresh: bool,
    maintenance: bool,
) -> Outcome<bool> {
    match value {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(v) if v == "confirmed" && available < required && !fresh && maintenance => Ok(true),
        Ok(v) if v == "confirmed" && available < required && !fresh => {
            Err("terminal recovery requires maintenance".into())
        }
        _ => Err("invalid terminal recovery".into()),
    }
}

fn writer_epoch_gap(manifest_epoch: u64, verified_epoch: u64) -> Outcome<u64> {
    manifest_epoch
        .checked_sub(verified_epoch)
        .ok_or_else(|| "inconsistent writer epoch".into())
}

fn identifier_reserve_failure(reason: &str) -> String {
    format!("{reason}; cleanup cannot replenish monotonic identifier headroom")
}

// The suffix may also contain data and lifecycle WALs. Count failed
// opens from the proven trailing fences and manifest epoch gap alone.
fn stock_retry(prefer_drain: bool, v: &recovery_tail::Verified, gap: u64) -> Outcome<bool> {
    if v.continuation != recovery_tail::Continuation::Low
        || !(1..=super::recovery_budget::LOW_READY_TAIL).contains(&v.ready_tail)
    {
        return Ok(false);
    }
    if v.ownerless_fences.checked_add(gap).is_none_or(|n| n > 2) {
        return Err("Low retry exhausted".into());
    }
    Ok(!prefer_drain
        && Budget::low_manifest_retry(
            v.files,
            v.ownerless_fences,
            gap,
            v.continuation,
            v.ready_tail,
        ))
}

fn requires_drain(
    files: usize,
    epoch_gap: u64,
    continuation: recovery_tail::Continuation,
    ready_tail: u64,
) -> bool {
    files > 66 || epoch_gap > 0 || Budget::continuation_requires_drain(continuation, ready_tail)
}

fn early_drain_allowed(
    files: usize,
    epoch_gap: u64,
    continuation: recovery_tail::Continuation,
) -> bool {
    (63..=66).contains(&files)
        && epoch_gap == 0
        && matches!(
            continuation,
            recovery_tail::Continuation::Normal | recovery_tail::Continuation::Low
        )
}

fn drain_retry(
    files: usize,
    epoch_gap: u64,
    _continuation: recovery_tail::Continuation,
    _ready_tail: u64,
) -> bool {
    // A durable epoch fence spends the attempt even when the opener was stock.
    files <= 68 && epoch_gap > 0
}

fn drain_failure_count(
    _files: usize,
    epoch_gap: u64,
    _continuation: recovery_tail::Continuation,
    _ready_tail: u64,
) -> u64 {
    epoch_gap
}

fn high_recovery_tail(
    continuation: recovery_tail::Continuation,
    files: usize,
    ready_tail: u64,
) -> u64 {
    if Budget::normal_fence_only_gap(continuation, files, ready_tail) {
        HIGH_DRAIN_ENTRY_TAIL
    } else {
        ready_tail
    }
}

pub(super) async fn drain(
    launch: Launch<'_>,
    engine: &mut super::Engine<'_>,
    mode: Option<u8>,
) -> Outcome<()> {
    let evaluation = if super::online_profile()? {
        let work = engine.init_work()?;
        engine.counters.charge_work(work)?;
        Some(&mut engine.counters)
    } else {
        None
    };
    let prepared = prepare(launch, false, mode, true, evaluation).await?;
    let (manifest, verified) = prepared.maintenance.ok_or("missing replay evidence")?;
    let ready_tail = prepared
        .budget
        .as_ref()
        .map(Budget::ready_tail)
        .transpose()?
        .unwrap_or(0);
    super::recovery_drain::drain(
        prepared.writer,
        &prepared.path,
        settings(true),
        &manifest,
        &verified,
        ready_tail,
        prepared.budget.clone().ok_or("missing drain budget")?,
        engine,
        mode,
    )
    .await?;
    inventory(prepared.store.as_ref(), &prepared.path).await?;
    prepared.budget.ok_or("missing drain budget")?.check()
}

async fn collect_once(path: &str, store: Arc<dyn ObjectStore>) {
    // INV-04/09. No GC during replay, uncertain writes or takeover.
    // Fence deletion requires exclusion of even delayed predecessor I/O.
    let directory = Some(GarbageCollectorDirectoryOptions {
        interval: None,
        min_age: Duration::from_secs(1),
        dry_run: false,
    });
    GarbageCollectorBuilder::new(path, store)
        .with_options(GarbageCollectorOptions {
            wal_options: directory,
            wal_fence_options: directory,
            manifest_options: directory,
            compacted_options: directory,
            compactions_options: directory,
            detach_options: None,
            boundary_files_enabled: true,
            object_store_max_retries: Some(0),
            ..Default::default()
        })
        .build()
        .run_gc_once()
        .await;
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
async fn startup_collect_gate(site: &str) {
    if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("list503-startup-collect") {
        eprintln!("HIT startup-collect-{site}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn wait_for_expiring_checkpoints(path: &str, store: Arc<dyn ObjectStore>) -> Outcome<bool> {
    let checkpoints = Admin::builder(path, store)
        .build()
        .list_checkpoints(None)
        .await?;
    let Some(expiry_ms) = checkpoints
        .iter()
        .filter_map(|checkpoint| {
            checkpoint
                .expire_time
                .as_ref()
                .map(|time| time.timestamp_millis())
        })
        .max()
    else {
        return Ok(false);
    };
    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock")?
            .as_millis(),
    )?;
    let wait_ms = expiry_ms.saturating_sub(now_ms);
    let limit_ms = i64::try_from(CHECKPOINT_LIFETIME.as_millis())?;
    if wait_ms > limit_ms {
        return Err("checkpoint retention exceeds cleanup wait".into());
    }
    if wait_ms > 0 {
        tokio::time::sleep(Duration::from_millis(u64::try_from(wait_ms)?)).await;
    }
    Ok(true)
}

// INV-07/09. No application writes during collection. A checkpoint
// and its merge can each beat a prune. Require no job and too few L0
// inputs to propose another before spending the four control PUTs.
async fn online_gc_status(path: &str, store: Arc<dyn ObjectStore>) -> Outcome<(bool, u64)> {
    let admin = Admin::builder(path, store).build();
    let head = admin
        .read_manifest(None)
        .await?
        .ok_or("missing GC manifest")?;
    let jobs = admin
        .read_compactions(None)
        .await?
        .ok_or("missing GC jobs")?;
    let compactions_id = jobs.id();
    if head.l0().len() >= ONLINE_L0 || jobs.recent_compactions().any(|job| job.active()) {
        return Ok((false, compactions_id));
    }
    // Five GC tasks each check expiry. Charge at most one prune for
    // already expired checkpoints and one later prune, plus both boundaries.
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let ready = head.checkpoints().len() <= 2
        || head
            .checkpoints()
            .iter()
            .filter_map(|c| c.expire_time.as_ref())
            .filter(|t| t.timestamp_millis() >= now)
            .count()
            <= 1;
    Ok((ready, compactions_id))
}

async fn online_gc_ready(path: &str, store: Arc<dyn ObjectStore>) -> Outcome<bool> {
    online_gc_status(path, store).await.map(|(ready, _)| ready)
}

async fn wait_for_online_gc(path: &str, store: Arc<dyn ObjectStore>) -> Outcome<()> {
    for _ in 0..48 {
        if online_gc_ready(path, store.clone()).await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err("startup GC deadline".into())
}

fn has_pending_checkpoint_prune(manifest: &slatedb::VersionedManifest) -> bool {
    manifest
        .checkpoints()
        .iter()
        .any(|checkpoint| checkpoint.expire_time.is_some())
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Default)]
pub(in crate::native) struct PreGcGate {
    arrived: std::sync::Arc<tokio::sync::Notify>,
    release: std::sync::Arc<tokio::sync::Notify>,
    did_arrive: std::sync::Arc<std::sync::atomic::AtomicBool>,
    is_released: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
impl PreGcGate {
    pub(in crate::native) fn new() -> Self {
        Self::default()
    }

    pub(in crate::native) async fn hold(&self) {
        self.did_arrive
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.arrived.notify_waiters();
        while !self.is_released.load(std::sync::atomic::Ordering::SeqCst) {
            self.release.notified().await;
        }
    }

    pub(in crate::native) async fn wait_arrived(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        while !self.did_arrive.load(std::sync::atomic::Ordering::SeqCst) {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return false;
            }
            let _ = tokio::time::timeout(rem, self.arrived.notified()).await;
        }
        true
    }

    pub(in crate::native) fn release(&self) {
        self.is_released
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.release.notify_waiters();
    }
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
tokio::task_local! {
    pub(in crate::native) static PRE_GC_GATE: PreGcGate;
}

/// MS-153A.2 version-barrier mode. Observe-only; installation is not enabled in A.2.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum VersionBarrierMode {
    #[default]
    Disabled,
    Observe,
}

/// Immutable held offer captured before ordinary admission and revalidated across refusal and observation.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct HeldOffer {
    pub source: String,
    pub incarnation: u64,
    pub tx: super::Tx,
    pub payload_digest: [u8; 32],
    pub offer_time: tokio::time::Instant,
    pub original_deadline: tokio::time::Instant,
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
impl HeldOffer {
    pub(super) fn canonical_digest(
        source: &str,
        incarnation: u64,
        tx: &super::Tx,
    ) -> Result<[u8; 32], &'static str> {
        let encoded_changes =
            serde_json::to_vec(&tx.changes).map_err(|_| "held offer payload serialize failed")?;
        let mut ctx = ring::digest::Context::new(&ring::digest::SHA256);
        let src_len = u64::try_from(source.len()).map_err(|_| "held offer source length")?;
        ctx.update(&src_len.to_be_bytes());
        ctx.update(source.as_bytes());
        ctx.update(&incarnation.to_be_bytes());
        ctx.update(&tx.xid.to_be_bytes());
        ctx.update(&tx.lsn.0.to_be_bytes());
        let tx_bytes = u64::try_from(tx.bytes).map_err(|_| "held offer bytes")?;
        ctx.update(&tx_bytes.to_be_bytes());
        let ch_len =
            u64::try_from(encoded_changes.len()).map_err(|_| "held offer changes length")?;
        ctx.update(&ch_len.to_be_bytes());
        ctx.update(&encoded_changes);
        let digest = ctx.finish();
        digest
            .as_ref()
            .try_into()
            .map_err(|_| "held offer digest length")
    }

    pub(super) fn new(
        source: String,
        incarnation: u64,
        tx: super::Tx,
        offer_time: tokio::time::Instant,
        original_deadline: tokio::time::Instant,
    ) -> Result<Self, &'static str> {
        if source.is_empty() || incarnation == 0 || tx.lsn.0 == 0 || tx.changes.is_empty() {
            return Err("invalid held offer identity or payload");
        }
        if original_deadline < offer_time {
            return Err("held offer deadline precedes offer time");
        }
        let payload_digest = Self::canonical_digest(&source, incarnation, &tx)?;
        Ok(Self {
            source,
            incarnation,
            tx,
            payload_digest,
            offer_time,
            original_deadline,
        })
    }

    pub(super) fn verify_integrity(&self) -> Result<(), &'static str> {
        if self.source.is_empty()
            || self.incarnation == 0
            || self.tx.lsn.0 == 0
            || self.tx.changes.is_empty()
        {
            return Err("invalid held offer identity or payload");
        }
        let expected = Self::canonical_digest(&self.source, self.incarnation, &self.tx)?;
        if self.payload_digest != expected {
            return Err("held offer payload digest mismatch");
        }
        Ok(())
    }

    pub(super) fn digest_hex(&self) -> String {
        let mut out = String::with_capacity(64);
        for b in self.payload_digest {
            use std::fmt::Write;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    }

    pub(super) fn fingerprint(&self) -> String {
        format!(
            "cut={}:xid={}:inc={}:sha256={}",
            self.tx.lsn.0,
            self.tx.xid,
            self.incarnation,
            &self.digest_hex()[..16]
        )
    }
}

/// Attempt-scoped binding captured before an MS-153A.2 observation attempt.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct VersionBarrierBinding {
    pub path: String,
    pub format: super::NativeFormat,
    pub epoch: u64,
    pub ledger_generation: u64,
    pub ledger_remaining: usize,
    pub canonical_head: Vec<u8>,
    pub source_cut: Option<u64>,
    pub held_offer_fingerprint: String,
    /// Actual immutable transaction held across ordinary refusal and observation.
    pub held_offer: HeldOffer,
    /// Expected application query definition for canonical `Verified::check_definition`.
    pub expected_query: Option<rock_sql::ApplicationQuery>,
    /// Expected owner continuation and ready-tail floor.
    pub expected_continuation: recovery_tail::Continuation,
    pub expected_ready_tail: u64,
    pub pending_at_entry: bool,
    pub has_active_grant: bool,
    pub has_protected_delivery: bool,
    pub has_reader_pin: bool,
    pub unresolved_submission: bool,
    /// Opt-in for proof-approved settled internal compaction checkpoints
    /// (`evidence/ms153a/a2-checkpoint/checkpoint-closure.md`).
    pub allow_compaction_checkpoints: bool,
}

/// Exhaustive outcome classification for MS-153A.2 observe-only barrier.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum VersionBarrierOutcome {
    Disabled,
    Ineligible {
        reason: &'static str,
    },
    Unfunded {
        reason: &'static str,
    },
    Stale {
        reason: &'static str,
    },
    InvalidEvidence {
        reason: &'static str,
    },
    Observed {
        would_admit: bool,
        reason: &'static str,
    },
}

/// Structured report emitted by `Authority::try_observe_version_barrier`.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
#[derive(Clone, Debug, serde::Serialize)]
pub(super) struct VersionBarrierReport {
    pub outcome: VersionBarrierOutcome,
    pub q_seq: Option<u64>,
    pub manifest_id: Option<u64>,
    pub compactions_id: Option<u64>,
    pub replay_after_wal_id: Option<u64>,
    pub suffix_files: Option<usize>,
    pub l0_count: Option<usize>,
    pub active_jobs: Option<bool>,
    pub checkpoint_count: Option<usize>,
    pub verified_seq: Option<u64>,
    pub expected_head_matches: Option<bool>,
    pub candidate_remaining: Option<usize>,
    pub gain: Option<i64>,
    pub ledger_before: Option<(u64, usize)>,
    pub ledger_after: Option<(u64, usize)>,
    pub flushed: bool,
    pub metadata_reads: u8,
    pub final_manifest_id: Option<u64>,
    pub final_compactions_id: Option<u64>,
    pub elapsed_ms: u64,
    pub work_budget: usize,
    pub work_spent: usize,
    pub work_margin: usize,
    pub calls_before: Option<(usize, usize)>,
    pub calls_after: Option<(usize, usize)>,
    pub exposure_before: Option<(usize, u64)>,
    pub exposure_after: Option<(usize, u64)>,
    pub mutation_finality_unknown: bool,
    pub held_offer_digest: Option<String>,
}

/// Minimum physical call and PUT headroom required before attempting an A.2 observation.
/// Checked derivation against actual `control` / `work` pool routing:
/// - `self.store` (`admin.read_manifest`, `admin.read_compactions`, `scan_observe_wal_suffix`,
///   `verify_with_versions_and_head`, boundary reads) charges the **control** pool (`control: true`):
///   - 3 passes * (16 manifest LIST + 1 GET + 16 compactions LIST + 1 GET + 16 WAL LIST) = 150
///   - `verify_with_versions_and_head` (16 WAL LIST + 128 SST GETs) = 144
///   - boundary reads / retries / overhead = 16
///   - subtotal observation read calls = 310
///   - cleanup reserve (8) + subsequent held ordinary control (8) = 16
///   -> total **326** control calls.
/// - `self.db` (optional `self.flush()`, background exposure, retries) charges the **work** pool (`control: false`):
///   - optional flush / retries / background exposure / overhead = 16
///   - subsequent held ordinary change reserve (111 work + 1 WAL) = 112
///   -> total **128** work calls.
/// - `work.puts`: optional flush (1 L0 SST + 1 manifest PUT) = 2 objects, (1 MiB + 524,248 B = 1,572,824 B).
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) const MS153A2_OBSERVE_CONTROL_CALLS: usize =
    3 * (16 + 1 + 16 + 1 + 16) + (16 + 128) + 16;
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) const MS153A2_MIN_CONTROL_CALLS: usize = MS153A2_OBSERVE_CONTROL_CALLS + 8 + 8;
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) const MS153A2_MIN_WORK_CALLS: usize = 16 + 112;
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) const MS153A2_MIN_WORK_PUTS: usize = 2;
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) const MS153A2_MIN_WORK_PUT_BYTES: u64 = (1 << 20) + 524_248;
/// Complete wall-clock deadline for an MS-153A.2 observation episode.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) const MS153A2_OBSERVE_DEADLINE: Duration = Duration::from_secs(12);

/// Check prospective pool reservations against actual `control` and `work` pool headroom.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) fn check_observe_pool_headroom(
    h: &super::recovery_budget::ObservePoolHeadroom,
) -> Result<(), &'static str> {
    if h.work_denied || h.control_denied {
        return Err("physical pool denied");
    }
    if h.control_calls < MS153A2_MIN_CONTROL_CALLS {
        return Err("insufficient control call reserve");
    }
    if h.work_calls < MS153A2_MIN_WORK_CALLS {
        return Err("insufficient work call reserve");
    }
    if h.work_put_objects < MS153A2_MIN_WORK_PUTS {
        return Err("insufficient work put object reserve");
    }
    if h.work_put_bytes < MS153A2_MIN_WORK_PUT_BYTES {
        return Err("insufficient work put byte reserve");
    }
    Ok(())
}

/// Validate that every checkpoint in `manifest` is a settled internal compaction checkpoint
/// per `evidence/ms153a/a2-checkpoint/checkpoint-closure.md`.
///
/// Always rejects non-empty `external_dbs()`. When `allow_compaction_checkpoints` is `false`,
/// preserves the original exclusion for any checkpoint.
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) fn validate_settled_compaction_checkpoints(
    manifest: &slatedb::VersionedManifest,
    allow_compaction_checkpoints: bool,
) -> Result<(), &'static str> {
    if !manifest.external_dbs().is_empty() {
        return Err("external_dbs present");
    }
    let checkpoints = manifest.checkpoints();
    if checkpoints.is_empty() {
        return Ok(());
    }
    if !allow_compaction_checkpoints {
        return Err("checkpoints present");
    }
    let max_lifetime = chrono::Duration::from_std(CHECKPOINT_LIFETIME)
        .map_err(|_| "checkpoint lifetime invalid")?;
    let mut seen_ids = std::collections::BTreeSet::new();
    for cp in checkpoints {
        if !seen_ids.insert(cp.id) {
            return Err("duplicate checkpoint id");
        }
        if cp.name.is_some() {
            return Err("named checkpoint present");
        }
        let Some(expire_time) = cp.expire_time else {
            return Err("non-expiring checkpoint present");
        };
        let delta = expire_time.signed_duration_since(cp.create_time);
        if delta <= chrono::Duration::zero() || delta > max_lifetime {
            return Err("checkpoint lifetime invalid");
        }
        if cp.manifest_id == 0 || cp.manifest_id >= manifest.id() {
            return Err("unsettled or invalid checkpoint manifest_id");
        }
    }
    Ok(())
}

/// Complete manifest topology, epoch, checkpoint, and external-DB stability check (`M0 == M1`).
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
fn manifest_topology_eq(m0: &slatedb::VersionedManifest, m1: &slatedb::VersionedManifest) -> bool {
    if m0.id() != m1.id()
        || m0.writer_epoch() != m1.writer_epoch()
        || m0.compactor_epoch() != m1.compactor_epoch()
        || m0.initialized() != m1.initialized()
        || m0.last_l0_seq() != m1.last_l0_seq()
        || m0.replay_after_wal_id() != m1.replay_after_wal_id()
        || m0.next_wal_sst_id() != m1.next_wal_sst_id()
        || m0.external_dbs() != m1.external_dbs()
        || m0.checkpoints() != m1.checkpoints()
        || m0.l0().len() != m1.l0().len()
        || m0.compacted().len() != m1.compacted().len()
    {
        return false;
    }
    if !m0
        .l0()
        .iter()
        .zip(m1.l0().iter())
        .all(|(a, b)| a.id == b.id && a.sst.id == b.sst.id)
    {
        return false;
    }
    m0.compacted()
        .iter()
        .zip(m1.compacted().iter())
        .all(|(r0, r1)| {
            r0.id == r1.id
                && r0.sst_views().len() == r1.sst_views().len()
                && r0
                    .sst_views()
                    .iter()
                    .zip(r1.sst_views().iter())
                    .all(|(a, b)| a.id == b.id && a.sst.id == b.sst.id)
        })
}

/// Complete compactions snapshot stability check (`jobs0 == jobs1`).
#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
fn compactions_snapshot_eq(
    j0: &slatedb::VersionedCompactions,
    j1: &slatedb::VersionedCompactions,
) -> bool {
    if j0.id() != j1.id() || j0.compactor_epoch() != j1.compactor_epoch() {
        return false;
    }
    let a: Vec<_> = j0
        .recent_compactions()
        .map(|c| (c.id(), c.status(), c.spec()))
        .collect();
    let b: Vec<_> = j1
        .recent_compactions()
        .map(|c| (c.id(), c.status(), c.spec()))
        .collect();
    a == b
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
async fn scan_observe_wal_suffix(
    store: &dyn ObjectStore,
    wal_prefix: &object_store::path::Path,
    wal_limit: usize,
    replay_after: u64,
    counters: &mut super::counters::Counters,
) -> Outcome<usize> {
    use futures_util::TryStreamExt;
    let mut list = store.list(Some(wal_prefix));
    let mut seen: usize = 0;
    let mut suffix: usize = 0;
    while let Some(item) = list.try_next().await? {
        seen = seen
            .checked_add(1)
            .filter(|&n| n <= wal_limit)
            .ok_or("observe WAL listing bound exceeded")?;
        counters.charge_read_work(1024)?;
        let name = item
            .location
            .filename()
            .and_then(|s| s.strip_suffix(".sst"))
            .ok_or("invalid WAL filename")?;
        let id = name.parse::<u64>()?;
        if id == 0 || item.location.as_ref() != format!("{wal_prefix}/{id:020}.sst") {
            return Err("non-canonical WAL path".into());
        }
        if id > replay_after {
            suffix = suffix.checked_add(1).ok_or("WAL suffix overflow")?;
        }
    }
    Ok(suffix)
}

impl Authority {
    pub(super) fn c4b_requirement(&self) -> Option<&C4bRequirement> {
        self.c4b.as_ref()
    }

    pub(super) fn ledger_remaining(&self) -> Option<usize> {
        self.version_ledger
            .as_ref()
            .and_then(|l| l.lock().ok().map(|g| g.remaining()))
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn ledger_snapshot(&self) -> Option<(u64, usize)> {
        self.version_ledger
            .as_ref()
            .and_then(|l| l.lock().ok().map(|g| g.snapshot()))
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn set_test_sales128(&mut self, sales128: bool) -> Outcome<()> {
        let remaining = self.ledger_remaining().ok_or("missing version ledger")?;
        self.sales128 = sales128;
        let mut guard = self
            .version_ledger
            .as_ref()
            .ok_or("missing version ledger")?
            .lock()
            .map_err(|_| "version ledger")?;
        *guard = recovery_tail::ProfileVersionLedger::from_verified_profile(remaining, sales128)?;
        Ok(())
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn set_test_version_ledger(&self, remaining: usize) -> Outcome<()> {
        let ledger = self
            .version_ledger
            .as_ref()
            .ok_or("missing version ledger")?;
        let mut guard = ledger.lock().map_err(|_| "version ledger")?;
        *guard =
            recovery_tail::ProfileVersionLedger::from_verified_profile(remaining, self.sales128)?;
        Ok(())
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn set_test_observe_headroom(
        &self,
        work_calls: usize,
        control_calls: usize,
        work_put_objects: usize,
        work_put_bytes: u64,
    ) -> Outcome<()> {
        self.budget
            .as_ref()
            .ok_or("missing budget")?
            .set_test_observe_headroom(work_calls, control_calls, work_put_objects, work_put_bytes)
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn set_test_exposure_raw(
        &self,
        dispatched_objects: usize,
        dispatched_bytes: u64,
        confirmed_objects: usize,
        confirmed_bytes: u64,
    ) -> Outcome<()> {
        self.budget
            .as_ref()
            .ok_or("missing budget")?
            .set_test_exposure_raw(
                dispatched_objects,
                dispatched_bytes,
                confirmed_objects,
                confirmed_bytes,
            )
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn test_observe_pool_headroom(
        &self,
    ) -> Outcome<super::recovery_budget::ObservePoolHeadroom> {
        self.budget
            .as_ref()
            .ok_or("missing budget")?
            .observe_pool_headroom()
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn test_store(&self) -> Arc<dyn ObjectStore> {
        self.store.clone()
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn replace_test_store(
        &mut self,
        store: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        std::mem::replace(&mut self.store, store)
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn budget_observe_headroom(&self) -> Value {
        match self.budget.as_ref().map(Budget::observe_pool_headroom) {
            Some(Ok(h)) => json!({
                "work_calls": h.work_calls,
                "control_calls": h.control_calls,
                "work_put_objects": h.work_put_objects,
                "work_put_bytes": h.work_put_bytes,
                "control_put_objects": h.control_put_objects,
                "control_put_bytes": h.control_put_bytes,
                "exposure_objects": h.exposure_objects,
                "exposure_bytes": h.exposure_bytes,
                "work_denied": h.work_denied,
                "control_denied": h.control_denied,
            }),
            Some(Err(e)) => json!({"error": e.to_string()}),
            None => Value::Null,
        }
    }

    /// Observe-only MS-153A.2 version barrier. Never modifies the ledger or grants credit.
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) async fn try_observe_version_barrier(
        &self,
        mode: VersionBarrierMode,
        binding: &VersionBarrierBinding,
    ) -> VersionBarrierReport {
        let budget = match recovery_tail::ms153a2_observe_work_bound() {
            Ok(b) => b,
            Err(_) => {
                let snap = self.ledger_snapshot();
                return VersionBarrierReport {
                    outcome: VersionBarrierOutcome::InvalidEvidence {
                        reason: "observe work bound overflow",
                    },
                    q_seq: None,
                    manifest_id: None,
                    compactions_id: None,
                    replay_after_wal_id: None,
                    suffix_files: None,
                    l0_count: None,
                    active_jobs: None,
                    checkpoint_count: None,
                    verified_seq: None,
                    expected_head_matches: None,
                    candidate_remaining: None,
                    gain: None,
                    ledger_before: snap,
                    ledger_after: snap,
                    flushed: false,
                    metadata_reads: 0,
                    final_manifest_id: None,
                    final_compactions_id: None,
                    elapsed_ms: 0,
                    work_budget: 0,
                    work_spent: 0,
                    work_margin: 0,
                    calls_before: None,
                    calls_after: None,
                    exposure_before: None,
                    exposure_after: None,
                    mutation_finality_unknown: false,
                    held_offer_digest: None,
                };
            }
        };
        self.try_observe_version_barrier_with_budget(mode, binding, budget)
            .await
    }

    /// Internal entry point allowing exact / one-short funding controls.
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) async fn try_observe_version_barrier_with_budget(
        &self,
        mode: VersionBarrierMode,
        binding: &VersionBarrierBinding,
        work_budget: usize,
    ) -> VersionBarrierReport {
        self.try_observe_version_barrier_with_budget_and_deadline(
            mode,
            binding,
            work_budget,
            MS153A2_OBSERVE_DEADLINE,
        )
        .await
    }

    /// Internal entry point allowing exact / one-short funding and deadline controls.
    /// Preserves all incurred work, calls, exposure, progress, and ledger state on every exit,
    /// including genuine mid-observation timeouts (never inferring mutation finality).
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) async fn try_observe_version_barrier_with_budget_and_deadline(
        &self,
        mode: VersionBarrierMode,
        binding: &VersionBarrierBinding,
        work_budget: usize,
        deadline: Duration,
    ) -> VersionBarrierReport {
        let started = tokio::time::Instant::now();
        let ledger_before = self.ledger_snapshot();
        let (pool_before, pool_before_err) = match self.budget.as_ref() {
            Some(b) => match b.observe_pool_headroom() {
                Ok(h) => (Some(h), None),
                Err(_) => (None, Some("physical accounting invalid")),
            },
            None => (None, None),
        };
        let calls_before = pool_before.map(|h| (h.work_calls, h.control_calls));
        let exposure_before = pool_before.map(|h| (h.exposure_objects, h.exposure_bytes));
        let mut report = VersionBarrierReport {
            outcome: VersionBarrierOutcome::Disabled,
            q_seq: None,
            manifest_id: None,
            compactions_id: None,
            replay_after_wal_id: None,
            suffix_files: None,
            l0_count: None,
            active_jobs: None,
            checkpoint_count: None,
            verified_seq: None,
            expected_head_matches: None,
            candidate_remaining: None,
            gain: None,
            ledger_before,
            ledger_after: ledger_before,
            flushed: false,
            metadata_reads: 0,
            final_manifest_id: None,
            final_compactions_id: None,
            elapsed_ms: 0,
            work_budget,
            work_spent: 0,
            work_margin: work_budget,
            calls_before,
            calls_after: calls_before,
            exposure_before,
            exposure_after: exposure_before,
            mutation_finality_unknown: false,
            held_offer_digest: Some(binding.held_offer.digest_hex()),
        };
        if matches!(mode, VersionBarrierMode::Disabled) {
            return report;
        }
        if let Some(reason) = pool_before_err {
            report.outcome = VersionBarrierOutcome::InvalidEvidence { reason };
            report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            report.ledger_after = self.ledger_snapshot();
            return report;
        }
        let offer_remaining = binding
            .held_offer
            .original_deadline
            .saturating_duration_since(started);
        let effective_deadline = deadline.min(offer_remaining);
        if effective_deadline.is_zero() || started.elapsed() >= effective_deadline {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "observe deadline exceeded",
            };
            report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            report.ledger_after = self.ledger_snapshot();
            return report;
        }
        let mut observe_counters = super::counters::Counters::with_work_budget(work_budget);
        let timed_out = tokio::time::timeout(
            effective_deadline,
            self.try_observe_version_barrier_inner(
                binding,
                effective_deadline,
                started,
                &mut report,
                &mut observe_counters,
            ),
        )
        .await
        .is_err();
        if timed_out {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "observe deadline exceeded",
            };
            report.mutation_finality_unknown = true;
        }
        let spent = observe_counters.work_spent();
        report.work_spent = spent;
        report.work_margin = work_budget.saturating_sub(spent);
        report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Some(budget) = &self.budget {
            match budget.observe_pool_headroom() {
                Ok(h) => {
                    report.calls_after = Some((h.work_calls, h.control_calls));
                    report.exposure_after = Some((h.exposure_objects, h.exposure_bytes));
                }
                Err(_) => {
                    report.calls_after = None;
                    report.exposure_after = None;
                    if matches!(report.outcome, VersionBarrierOutcome::Observed { .. }) {
                        report.outcome = VersionBarrierOutcome::InvalidEvidence {
                            reason: "physical accounting invalid after observation",
                        };
                    }
                }
            }
        }
        report.ledger_after = self.ledger_snapshot();
        report
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    async fn try_observe_version_barrier_inner(
        &self,
        binding: &VersionBarrierBinding,
        effective_deadline: Duration,
        started: tokio::time::Instant,
        report: &mut VersionBarrierReport,
        observe_counters: &mut super::counters::Counters,
    ) {
        let work_budget = report.work_budget;
        // Fail closed immediately if live version ledger evidence is unavailable.
        let Some(ledger_before) = report.ledger_before else {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "version ledger unavailable",
            };
            return;
        };
        // Validate actual immutable held-offer integrity, source cut, fingerprint, and canonical head bytes.
        if binding.held_offer.verify_integrity().is_err()
            || binding.held_offer.fingerprint() != binding.held_offer_fingerprint
            || !matches!(binding.source_cut, Some(cut) if cut > 0 && cut.checked_add(1) == Some(binding.held_offer.tx.lsn.0))
            || binding.held_offer.offer_time > tokio::time::Instant::now()
            || binding.canonical_head.is_empty()
        {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "invalid held offer or source cut binding",
            };
            return;
        }
        if tokio::time::Instant::now() >= binding.held_offer.original_deadline {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "held offer deadline expired",
            };
            return;
        }
        // 1. Check authority health, exclusive ownership, fresh writer, and eligibility.
        if self.check().is_err() {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "authority unhealthy",
            };
            return;
        }
        if self.format != super::NativeFormat::Ms147
            || binding.format != super::NativeFormat::Ms147
            || self.path.starts_with("ms147-v1/direct-")
        {
            report.outcome = VersionBarrierOutcome::Ineligible {
                reason: "unsupported profile or direct path",
            };
            return;
        }
        if binding.path != self.path || binding.epoch != self.epoch {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "stale path or writer epoch binding",
            };
            return;
        }
        if self.epoch != 1 || self.c4b.is_some() {
            report.outcome = VersionBarrierOutcome::Ineligible {
                reason: "non-fresh writer or inherited reconciliation",
            };
            return;
        }
        if binding.expected_continuation != self.continuation {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "stale owner continuation binding",
            };
            return;
        }
        if binding.ledger_generation != ledger_before.0
            || binding.ledger_remaining != ledger_before.1
        {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "stale ledger generation or balance",
            };
            return;
        }
        if ledger_before.1 >= recovery_tail::MS147_MAX_ORDINARY_DATA_VERSIONS {
            report.outcome = VersionBarrierOutcome::Ineligible {
                reason: "ordinary version guard not refused",
            };
            return;
        }
        if binding.pending_at_entry {
            report.outcome = VersionBarrierOutcome::Ineligible {
                reason: "pending build at turn entry",
            };
            return;
        }
        if binding.unresolved_submission {
            report.outcome = VersionBarrierOutcome::Ineligible {
                reason: "unresolved submission",
            };
            return;
        }
        if binding.has_active_grant || binding.has_protected_delivery || binding.has_reader_pin {
            report.outcome = VersionBarrierOutcome::Ineligible {
                reason: "unsupported protection or active grant state",
            };
            return;
        }

        // 2. Prospective funding check (logical work budget + actual control/work physical pools).
        let required_work = match recovery_tail::ms153a2_observe_work_bound() {
            Ok(w) => w,
            Err(_) => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "observe work bound overflow",
                };
                return;
            }
        };
        if work_budget < required_work {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "insufficient observe work budget",
            };
            return;
        }
        if let Some(budget) = &self.budget {
            match budget.observe_pool_headroom() {
                Ok(h) => {
                    report.calls_before = Some((h.work_calls, h.control_calls));
                    report.exposure_before = Some((h.exposure_objects, h.exposure_bytes));
                    if let Err(reason) = check_observe_pool_headroom(&h) {
                        report.outcome = VersionBarrierOutcome::Unfunded { reason };
                        return;
                    }
                }
                Err(_) => {
                    report.outcome = VersionBarrierOutcome::InvalidEvidence {
                        reason: "budget check failed",
                    };
                    return;
                }
            }
        }
        observe_counters.begin_work();

        // 3. Capture Q = db.snapshot()?.seq() and drop snapshot promptly.
        let q_seq = match self.db.snapshot() {
            Ok(snap) => {
                let seq = snap.seq();
                drop(snap);
                seq
            }
            Err(_) => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "snapshot seq failed",
                };
                return;
            }
        };
        report.q_seq = Some(q_seq);

        let admin = Admin::builder(self.path.clone(), self.store.clone()).build();
        let wal_prefix = object_store::path::Path::from(format!("{}/wal", self.path));
        let wal_limit = recovery_tail::inventory_limit(&self.path).objects;

        // 4. Read fresh remote M0 and jobs0 + complete canonical WAL listing.
        if observe_counters
            .charge_read_work(inherited::CLASSIFY_WORK)
            .is_err()
        {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "classify work exhausted",
            };
            return;
        }
        let mut m0 = match admin.read_manifest(None).await {
            Ok(Some(m)) => m,
            _ => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "missing or unreadable remote manifest",
                };
                return;
            }
        };
        let mut jobs0 = match admin.read_compactions(None).await {
            Ok(Some(j)) => j,
            _ => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "missing or unreadable remote compactions",
                };
                return;
            }
        };
        report.metadata_reads = report.metadata_reads.saturating_add(1);
        let mut suffix0 = match scan_observe_wal_suffix(
            self.store.as_ref(),
            &wal_prefix,
            wal_limit,
            m0.replay_after_wal_id(),
            observe_counters,
        )
        .await
        {
            Ok(s) => s,
            Err(_) => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "incomplete or invalid initial WAL listing",
                };
                return;
            }
        };

        // 5. Prefer already flushed boundary; allow at most one optional flush.
        if m0.last_l0_seq() < q_seq || suffix0 > 0 {
            if started.elapsed() >= effective_deadline {
                report.outcome = VersionBarrierOutcome::Unfunded {
                    reason: "observe deadline exceeded",
                };
                return;
            }
            if observe_counters
                .charge_read_work(inherited::CLASSIFY_WORK)
                .is_err()
            {
                report.outcome = VersionBarrierOutcome::Unfunded {
                    reason: "post-flush classify work exhausted",
                };
                return;
            }
            if self.flush().await.is_err() {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "optional flush failed",
                };
                report.mutation_finality_unknown = true;
                return;
            }
            report.flushed = true;
            m0 = match admin.read_manifest(None).await {
                Ok(Some(m)) => m,
                _ => {
                    report.outcome = VersionBarrierOutcome::InvalidEvidence {
                        reason: "missing manifest after optional flush",
                    };
                    return;
                }
            };
            jobs0 = match admin.read_compactions(None).await {
                Ok(Some(j)) => j,
                _ => {
                    report.outcome = VersionBarrierOutcome::InvalidEvidence {
                        reason: "missing compactions after optional flush",
                    };
                    return;
                }
            };
            report.metadata_reads = report.metadata_reads.saturating_add(1);
            suffix0 = match scan_observe_wal_suffix(
                self.store.as_ref(),
                &wal_prefix,
                wal_limit,
                m0.replay_after_wal_id(),
                observe_counters,
            )
            .await
            {
                Ok(s) => s,
                Err(_) => {
                    report.outcome = VersionBarrierOutcome::InvalidEvidence {
                        reason: "incomplete or invalid post-flush WAL listing",
                    };
                    return;
                }
            };
        }

        report.manifest_id = Some(m0.id());
        report.compactions_id = Some(jobs0.id());
        report.replay_after_wal_id = Some(m0.replay_after_wal_id());
        report.suffix_files = Some(suffix0);
        report.l0_count = Some(m0.l0().len());
        let active_jobs = jobs0.recent_compactions().any(|job| job.active());
        report.active_jobs = Some(active_jobs);
        report.checkpoint_count = Some(m0.checkpoints().len());

        // Check producer and layout conditions on M0 / jobs0.
        if m0.writer_epoch() != self.epoch {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "manifest writer epoch mismatch",
            };
            return;
        }
        if let Err(reason) =
            validate_settled_compaction_checkpoints(&m0, binding.allow_compaction_checkpoints)
        {
            report.outcome = VersionBarrierOutcome::Ineligible { reason };
            return;
        }
        if m0.l0().len() >= ONLINE_L0 {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "four or more L0s",
            };
            return;
        }
        if active_jobs || jobs0.compactor_epoch() > m0.compactor_epoch() {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "active compaction job or compactor epoch ahead",
            };
            return;
        }
        if m0.last_l0_seq() != q_seq {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "manifest last_l0_seq != Q",
            };
            return;
        }
        if suffix0 != 0 {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "non-empty WAL replay suffix",
            };
            return;
        }

        // 6. Single metered canonical verification with expected-head byte equality.
        let (verified, candidate, head_matches) =
            match recovery_tail::verify_with_versions_and_head(
                self.store.clone(),
                &self.path,
                &m0,
                Some(observe_counters),
                Some(&binding.canonical_head),
            )
            .await
            {
                Ok(res) => res,
                Err(_) => {
                    report.outcome = VersionBarrierOutcome::InvalidEvidence {
                        reason: "canonical verification failed",
                    };
                    return;
                }
            };
        report.verified_seq = Some(verified.seq);
        report.expected_head_matches = head_matches;
        report.suffix_files = Some(verified.files);
        if verified.files != 0 {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "non-empty verified replay suffix",
            };
            return;
        }
        if verified.check_definition(binding.expected_query).is_err() {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "verified definition mismatch",
            };
            return;
        }
        if verified.continuation != binding.expected_continuation
            || verified.ready_tail != binding.expected_ready_tail
        {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "verified continuation or ready_tail mismatch",
            };
            return;
        }
        if verified.seq != q_seq
            || verified.epoch != self.epoch
            || verified.ownerless_fences != 0
            || head_matches != Some(true)
        {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "verified seq, epoch, fences, or head mismatch",
            };
            return;
        }

        // 7. Re-read remote M1, jobs1, and complete canonical WAL listing; require unchanged.
        if observe_counters
            .charge_read_work(inherited::CLASSIFY_WORK)
            .is_err()
        {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "post classify work exhausted",
            };
            return;
        }
        let m1 = match admin.read_manifest(None).await {
            Ok(Some(m)) => m,
            _ => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "missing final remote manifest",
                };
                return;
            }
        };
        let jobs1 = match admin.read_compactions(None).await {
            Ok(Some(j)) => j,
            _ => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "missing final remote compactions",
                };
                return;
            }
        };
        report.metadata_reads = report.metadata_reads.saturating_add(1);
        report.final_manifest_id = Some(m1.id());
        report.final_compactions_id = Some(jobs1.id());
        let suffix1 = match scan_observe_wal_suffix(
            self.store.as_ref(),
            &wal_prefix,
            wal_limit,
            m1.replay_after_wal_id(),
            observe_counters,
        )
        .await
        {
            Ok(s) => s,
            Err(_) => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "incomplete or invalid final WAL listing",
                };
                return;
            }
        };
        if !manifest_topology_eq(&m0, &m1)
            || !compactions_snapshot_eq(&jobs0, &jobs1)
            || suffix1 != 0
            || jobs1.recent_compactions().any(|job| job.active())
            || validate_settled_compaction_checkpoints(&m1, binding.allow_compaction_checkpoints)
                .is_err()
        {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "metadata or WAL changed during observation",
            };
            return;
        }
        let final_q = match self.db.snapshot() {
            Ok(snap) => {
                let s = snap.seq();
                drop(snap);
                s
            }
            Err(_) => {
                report.outcome = VersionBarrierOutcome::InvalidEvidence {
                    reason: "final snapshot seq failed",
                };
                return;
            }
        };
        let Some(ledger_after) = self.ledger_snapshot() else {
            report.ledger_after = None;
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "version ledger unavailable after observation",
            };
            return;
        };
        report.ledger_after = Some(ledger_after);
        if started.elapsed() >= effective_deadline
            || tokio::time::Instant::now() >= binding.held_offer.original_deadline
        {
            report.outcome = VersionBarrierOutcome::Unfunded {
                reason: "observe deadline exceeded",
            };
            return;
        }
        if binding.held_offer.verify_integrity().is_err()
            || binding.held_offer.fingerprint() != binding.held_offer_fingerprint
        {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "held offer changed during observation",
            };
            return;
        }
        if self.check().is_err() {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "authority lost during observation",
            };
            return;
        }
        if final_q != q_seq || ledger_after != ledger_before {
            report.outcome = VersionBarrierOutcome::Stale {
                reason: "Q or ledger changed during observation",
            };
            return;
        }

        // 8. Classify result without modifying the ledger (observe only!).
        report.candidate_remaining = Some(candidate);
        let gain = i64::try_from(candidate)
            .ok()
            .zip(i64::try_from(ledger_before.1).ok())
            .and_then(|(c, r)| c.checked_sub(r));
        report.gain = gain;
        if candidate < ledger_before.1 {
            report.outcome = VersionBarrierOutcome::InvalidEvidence {
                reason: "candidate below live ledger balance",
            };
        } else if candidate == ledger_before.1 {
            report.outcome = VersionBarrierOutcome::Observed {
                would_admit: false,
                reason: "equal balance",
            };
        } else if candidate < recovery_tail::MS147_MAX_ORDINARY_DATA_VERSIONS {
            report.outcome = VersionBarrierOutcome::Observed {
                would_admit: false,
                reason: "insufficient gain",
            };
        } else {
            report.outcome = VersionBarrierOutcome::Observed {
                would_admit: true,
                reason: "useful candidate observed without installation",
            };
        }
    }

    pub(super) fn ms110(&self) -> bool {
        self.budget.is_some()
    }

    pub async fn open(
        launch: Launch<'_>,
        fresh: bool,
        overlap: Option<u8>,
        init_work: Option<usize>,
        counters: &mut super::counters::Counters,
    ) -> Outcome<Self> {
        let opened = tokio::time::Instant::now();
        precharge_initial_engine(counters, init_work.unwrap_or(0), init_work.is_some())?;
        let evaluation = init_work.map(|_| &mut *counters);
        let Prepared {
            inherited,
            path,
            format,
            sales128,
            store,
            writer,
            budget,
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            startup_manifest,
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            startup_compacted,
            versions_left,
            expected,
            through,
            continuation,
            c4b,
            ..
        } = prepare(launch, fresh, overlap, false, evaluation).await?;
        let version_ledger = versions_left
            .map(|n| recovery_tail::ProfileVersionLedger::from_verified_profile(n, sales128))
            .transpose()?
            .map(std::sync::Mutex::new);
        let epoch = expected.checked_add(1).ok_or("writer epoch exhausted")?;
        if let Some(budget) = &budget {
            budget.reserve_builder()?;
        }
        let mut builder = writer_builder(path.clone(), writer, budget.as_ref())?;
        if let Some(worker) = inherited {
            let clock = worker.wait(&path, store.as_ref(), counters, opened).await?;
            builder = builder.with_system_clock(clock);
        }
        let db = builder
            .with_db_cache_disabled()
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(expected))
            .build()
            .await?;
        let this = Self {
            db,
            epoch,
            store,
            path,
            format,
            sales128,
            budget,
            c4b,
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            startup_versions: versions_left.map(|n| (startup_manifest, n)),
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            startup_compacted,
            #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
            witness: recovery_dispatch::WITNESS.try_with(Arc::clone).ok(),
            version_ledger,
            through,
            continuation,
            control_serialized_bytes: std::sync::atomic::AtomicUsize::new(0),
            control_put_bytes: std::sync::atomic::AtomicUsize::new(0),
            control_commits: std::sync::atomic::AtomicUsize::new(0),
        };
        this.check()?;
        if !fresh {
            let owner = this.db.get(b"owner").await?.ok_or("missing owner")?;
            let saved = if this.ms110() {
                let (installation, saved, _, _) = recovery_tail::decode_owner(&owner)?;
                if installation != this.path {
                    return Err("invalid prior epoch".into());
                }
                saved
            } else {
                std::str::from_utf8(&owner)?
                    .strip_prefix(&format!("{}:", this.path))
                    .ok_or("wrong store identity")?
                    .parse::<u64>()?
            };
            // Failed opens may have fenced without writing an owner marker.
            if saved == 0 || saved > expected {
                return Err("invalid prior epoch".into());
            }
        }
        Ok(this)
    }

    pub async fn activate(&self) -> Outcome<()> {
        self.flush().await?;
        if self.budget.is_some() {
            let manifest = Admin::builder(self.path.clone(), self.store.clone())
                .build()
                .read_manifest(None)
                .await?
                .ok_or("missing activation manifest")?;
            let owner = self.owner_value()?;
            if manifest.writer_epoch() != self.epoch
                || manifest.replay_after_wal_id() < self.through + 1
                || manifest.last_l0_seq() != self.db.snapshot()?.seq()
                || self.db.get(b"owner").await?.as_deref() != Some(owner.as_bytes())
            {
                return Err("unconfirmed activation".into());
            }
        }
        self.check()
    }

    pub async fn close(&self) -> Outcome<()> {
        // A denial is terminal. Do not mint a shutdown grant shared with
        // background work or attempt a close on a failed authority.
        self.check()?;
        self.db.close().await?;
        // SlateDB can log a shutdown error without returning it.
        if let Some(b) = &self.budget {
            b.check()?;
        }
        Ok(())
    }

    pub fn check(&self) -> Outcome<()> {
        if let Some(b) = &self.budget {
            b.check()?;
        }
        let status = self.db.status();
        if status.close_reason.is_some() || status.current_manifest.writer_epoch() != self.epoch {
            return Err("lost writer".into());
        }
        Ok(())
    }

    pub(super) fn record_control_bytes(&self, head_bytes: usize, put_bytes: usize) -> Outcome<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let add = |slot: &std::sync::atomic::AtomicUsize, delta: usize| -> Outcome<()> {
            slot.try_update(Relaxed, Relaxed, |v| v.checked_add(delta))
                .map_err(|_| "counter overflow")?;
            Ok(())
        };
        add(&self.control_serialized_bytes, head_bytes)?;
        add(&self.control_put_bytes, put_bytes)?;
        add(&self.control_commits, 1)?;
        Ok(())
    }

    pub(super) fn control_stats(&self) -> (usize, usize, usize) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.control_serialized_bytes.load(Relaxed),
            self.control_put_bytes.load(Relaxed),
            self.control_commits.load(Relaxed),
        )
    }

    pub(super) fn admit_ms147_build(&self, source_rows: usize) -> Outcome<bool> {
        let Some(ledger) = &self.version_ledger else {
            return Ok(true);
        };
        ledger
            .lock()
            .map_err(|_| "version ledger")?
            .admits_build(source_rows)
    }

    pub(super) fn admit_ms147_pending_extension(
        &self,
        tail_len: usize,
        snapshot_rows: usize,
    ) -> Outcome<bool> {
        let Some(ledger) = &self.version_ledger else {
            return Ok(true);
        };
        ledger
            .lock()
            .map_err(|_| "version ledger")?
            .admits_pending_extension(tail_len, snapshot_rows)
    }

    pub(super) fn check_ms147_sequence(&self, rows: usize) -> Outcome<()> {
        if self.format == super::NativeFormat::Ms147 {
            self.budget
                .as_ref()
                .ok_or("missing MS-147 budget")?
                .check_sequence_rows(rows)?;
        }
        Ok(())
    }

    pub(super) fn ordinary_data_rows(&self) -> usize {
        if self.sales128 {
            recovery_tail::sales128_data_rows()
        } else {
            recovery_tail::ms147_data_rows()
        }
    }

    pub(super) fn admit_ms147_ordinary_data(&self) -> Outcome<bool> {
        let Some(ledger) = &self.version_ledger else {
            return Ok(true);
        };
        self.check_ms147_sequence(self.ordinary_data_rows())?;
        Ok(ledger
            .lock()
            .map_err(|_| "version ledger")?
            .admits_ordinary_data())
    }

    pub(super) fn admit_ms147_control(&self) -> Outcome<bool> {
        let Some(ledger) = &self.version_ledger else {
            return Ok(true);
        };
        self.check_ms147_sequence(1)?;
        Ok(ledger
            .lock()
            .map_err(|_| "version ledger")?
            .admits_control())
    }

    pub async fn commit(
        &self,
        batch: WriteBatch,
        kind: BatchKind,
        batch_rows: usize,
    ) -> Outcome<()> {
        self.commit_with_wal_rows(batch, kind, batch_rows, batch_rows)
            .await
    }

    pub async fn commit_with_wal_rows(
        &self,
        mut batch: WriteBatch,
        kind: BatchKind,
        batch_rows: usize,
        wal_rows: usize,
    ) -> Outcome<()> {
        let activation = matches!(kind, BatchKind::Owner);
        self.check()?;
        let commit_rows = bounded_commit_rows(batch_rows, activation, self.format)?;
        if wal_rows > batch_rows {
            return Err("invalid WAL version count".into());
        }
        if activation {
            batch.put(b"owner", self.owner_value()?);
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("owner-before-write") {
                eprintln!("OWNER_EPOCH {}", self.epoch);
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            super::hit("owner-before-write")?;
        }
        if !batch.is_empty() {
            if let Some(ledger) = &self.version_ledger
                && wal_rows > 0
            {
                let mut guard = ledger.lock().map_err(|_| "version ledger")?;
                #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                let before = guard.remaining();
                let res = guard.reserve(wal_rows);
                #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                if let Some(w) = &self.witness {
                    let after = guard.remaining();
                    w.record_version_reserved(
                        before,
                        wal_rows,
                        after,
                        res.is_ok(),
                        res.as_ref().err().map(|e| e.to_string()).as_deref(),
                    );
                    if res.is_ok() {
                        drop(guard);
                        if w.after_version_reserved_abort(before, wal_rows, after) {
                            return Err("L1 test abort after debit before submission".into());
                        }
                    }
                }
                res?;
            }
            if let Some(budget) = &self.budget {
                budget.reserve_sequence_rows(commit_rows)?;
            }
            let expected = if super::online_prefix(&self.path) {
                Some(
                    self.db
                        .snapshot()?
                        .seq()
                        .checked_add(1)
                        .ok_or("native sequence exhausted")?,
                )
            } else {
                None
            };
            #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
            if let Some(w) = &self.witness {
                w.record_version_submitted(expected);
            }
            let handle = match self.db.write(batch).await {
                Ok(h) => {
                    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                    if let Some(w) = &self.witness {
                        w.record_version_handle(expected, Some(h.seqnum()), None);
                    }
                    h
                }
                Err(err) => {
                    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                    if let Some(w) = &self.witness {
                        w.record_version_handle(expected, None, Some(&err.to_string()));
                    }
                    return Err(err.into());
                }
            };
            if expected.is_some_and(|seq| seq != handle.seqnum()) {
                return Err("unexpected native sequence".into());
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if !activation {
                super::hit("before")?;
                match kind {
                    BatchKind::Activate => super::hit("activate-submitted")?,
                    BatchKind::Cancel => super::hit("cancel-submitted")?,
                    BatchKind::Drop => super::hit("drop-submitted")?,
                    _ => {}
                }
            }
            if let Err(err) = self.db.flush().await {
                #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                if let Some(w) = &self.witness {
                    w.record_version_durable(handle.seqnum(), Some(&format!("flush: {err}")));
                }
                return Err(err.into());
            }
            if let Err(err) = handle.await_durable().await {
                #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
                if let Some(w) = &self.witness {
                    w.record_version_durable(
                        handle.seqnum(),
                        Some(&format!("await_durable: {err}")),
                    );
                }
                return Err(err.into());
            }
            #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
            if let Some(w) = &self.witness {
                w.record_version_durable(handle.seqnum(), None);
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if activation {
                if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("owner-durable") {
                    eprintln!("OWNER_EPOCH {}", self.epoch);
                }
                super::hit("owner-durable")?;
            }
            let check_res = self.check();
            #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
            if let Some(w) = &self.witness {
                w.record_version_caller_outcome(
                    handle.seqnum(),
                    check_res.is_ok(),
                    check_res.as_ref().err().map(|e| e.to_string()).as_deref(),
                );
            }
            check_res?;
            // Model an ambiguous caller result only after the remote batch is durable.
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if matches!(kind, BatchKind::Data)
                && std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("handoff-lostreply")
            {
                eprintln!("HIT handoff-seed-reply-lost");
                return Err("test lost seed commit reply".into());
            }
        }
        Ok(())
    }

    fn owner_value(&self) -> Outcome<String> {
        if self.ms110() {
            let ready_tail = self
                .budget
                .as_ref()
                .map(Budget::ready_tail)
                .transpose()?
                .unwrap_or(0);
            Ok(recovery_tail::owner_value(
                &self.path,
                self.epoch,
                self.continuation,
                ready_tail,
            ))
        } else {
            Ok(format!("{}:{}", self.path, self.epoch))
        }
    }

    pub async fn flush(&self) -> Outcome<()> {
        self.db
            .flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await?;
        Ok(())
    }

    pub async fn startup_collect(&self) -> Outcome<()> {
        if super::online_prefix(&self.path) {
            wait_for_online_gc(&self.path, self.store.clone()).await?;
        }
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_collect_gate("startup").await;
        self.collect_idle().await
    }

    /// Specialized C4b startup path (MS-153A.1 v8 §2): wait for idle, observe
    /// fresh jobs-first then manifest, run `verify_reconciled_activation` on the
    /// same command meter, and only then run startup GC.
    pub(super) async fn verify_c4b_and_startup_collect(
        &self,
        expected_image: &recovery_tail::RawRestoreCapture,
        counters: &mut super::counters::Counters,
    ) -> Outcome<()> {
        let req = self.c4b_requirement().ok_or("missing C4b requirement")?;
        wait_for_online_gc(&self.path, self.store.clone()).await?;
        let admin = Admin::builder(self.path.clone(), self.store.clone()).build();
        // Stock ordering: read jobs FIRST, then manifest.
        let jobs = admin
            .read_compactions(None)
            .await?
            .ok_or("missing C4b post-activation jobs")?;
        let manifest = admin
            .read_manifest(None)
            .await?
            .ok_or("missing C4b post-activation manifest")?;
        if jobs.compactor_epoch() > manifest.compactor_epoch()
            || manifest.l0().len() >= ONLINE_L0
            || jobs.recent_compactions().any(|job| job.active())
        {
            return Err("C4b post-activation metadata not settled".into());
        }
        let ready_tail = self
            .budget
            .as_ref()
            .map(Budget::ready_tail)
            .transpose()?
            .unwrap_or(0);
        let ledger_remaining = self
            .ledger_remaining()
            .ok_or("missing C4b version ledger")?;
        recovery_tail::verify_reconciled_activation(
            self.store.as_ref(),
            &self.path,
            &manifest,
            expected_image,
            req,
            self.epoch,
            self.continuation,
            ready_tail,
            ledger_remaining,
            Some(counters),
        )
        .await?;
        #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
        if let Ok(gate) = PRE_GC_GATE.try_with(Clone::clone) {
            gate.hold().await;
        }
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        startup_collect_gate("c4b").await;
        self.collect_idle().await
    }

    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) async fn verify_c4b_pre_gc_gate_present() -> bool {
        PRE_GC_GATE.try_with(|_| ()).is_ok()
    }

    pub async fn collect(&self) -> Outcome<()> {
        // During service defer a busy pass instead of blocking readers.
        if super::online_prefix(&self.path)
            && !online_gc_ready(&self.path, self.store.clone()).await?
        {
            return self.check();
        }
        self.collect_idle().await
    }

    // Default-disabled, production-path preventive maintenance episode for
    // ordinary ms147-v1/ CDC only. Reuses stock compaction, checkpoint expiry,
    // online_gc_ready, collect_once, and existing Budget/inventory accounting.
    // Fails closed if unfunded, denied, stalled, over deadline, or unsettled.
    #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn check_preventive_funding_for_test(
        &self,
        before: Cost,
        inventory: Cost,
        max_polls: usize,
    ) -> Outcome<super::recovery_budget::PreventiveHeadroom> {
        self.budget
            .as_ref()
            .ok_or("missing budget")?
            .check_preventive_funding(before, inventory, max_polls)
    }

    pub(super) async fn try_preventive_maintenance(
        &self,
        mode: PreventiveMaintenanceMode,
        monitor: &mut Maintenance,
        has_pending: bool,
        delivery_responding: bool,
    ) -> Outcome<Option<PreventiveReport>> {
        if mode == PreventiveMaintenanceMode::Disabled
            || self.format != super::NativeFormat::Ms147
            || has_pending
            || delivery_responding
        {
            return Ok(None);
        }
        let Some(budget) = &self.budget else {
            return Ok(None);
        };
        let before = budget.before_list()?;
        let initial = inventory(self.store.as_ref(), &self.path).await?;
        self.try_preventive_maintenance_from_inventory(
            mode,
            monitor,
            has_pending,
            delivery_responding,
            before,
            initial,
            PREVENTIVE_DEADLINE,
            super::recovery_budget::PREVENTIVE_EPISODE_MAX_POLLS,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_preventive_maintenance_from_inventory(
        &self,
        mode: PreventiveMaintenanceMode,
        monitor: &mut Maintenance,
        has_pending: bool,
        delivery_responding: bool,
        before: Cost,
        initial: Inventory,
        deadline: Duration,
        max_polls: usize,
    ) -> Outcome<Option<PreventiveReport>> {
        if mode == PreventiveMaintenanceMode::Disabled
            || self.format != super::NativeFormat::Ms147
            || has_pending
            || delivery_responding
        {
            return Ok(None);
        }
        let Some(budget) = &self.budget else {
            return Ok(None);
        };
        let effective_before = budget.effective_exposure(before, initial.cost)?;
        if !super::recovery_budget::preventive_due(effective_before) {
            return Ok(None);
        }
        // Prospectively fund one bounded episode inside the active ordinary grant.
        let headroom = budget.check_preventive_funding(before, initial.cost, max_polls)?;
        self.check()?;
        let manifest_view_before = self.db.manifest();
        monitor.observe(manifest_view_before.clone(), initial.compactions)?;
        let checkpoints_before = manifest_view_before.checkpoints().len();
        let l0_before = manifest_view_before.l0().len();
        let manifest_before = initial.manifest;
        let compactions_before = initial.compactions;
        let ledger_before = self.ledger_remaining();

        let started = tokio::time::Instant::now();
        let mut polls = 0usize;
        let mut latest_compactions = compactions_before;
        loop {
            self.check()?;
            if polls >= max_polls || started.elapsed() >= deadline {
                return Err("preventive maintenance deadline".into());
            }
            polls = polls.checked_add(1).ok_or("preventive poll overflow")?;
            let (ready, fresh_compactions) =
                online_gc_status(&self.path, self.store.clone()).await?;
            latest_compactions = latest_compactions.max(fresh_compactions);
            monitor.observe(self.db.manifest(), latest_compactions)?;
            if ready {
                break;
            }
            let remaining = deadline.saturating_sub(started.elapsed());
            if remaining.is_zero() || polls >= max_polls {
                return Err("preventive maintenance deadline".into());
            }
            tokio::time::sleep(remaining.min(PREVENTIVE_POLL_INTERVAL)).await;
        }
        if started.elapsed() >= deadline {
            return Err("preventive maintenance deadline".into());
        }

        // Single stock GC pass within the 4-PUT / 1-MiB GC ceiling.
        self.check()?;
        collect_once(&self.path, self.store.clone()).await;
        self.check()?;

        let after_before = budget.before_list()?;
        let after = inventory(self.store.as_ref(), &self.path).await?;
        let effective_after = budget.effective_exposure(after_before, after.cost)?;
        let manifest_view_after = self.db.manifest();
        monitor.observe(manifest_view_after.clone(), after.compactions)?;
        let ledger_after = self.ledger_remaining();
        if ledger_after != ledger_before {
            return Err("preventive maintenance mutated version ledger".into());
        }
        let (control_calls_after, control_puts_after, work_calls_after, work_puts_after) =
            budget.pool_snapshot()?;
        let settled = super::recovery_budget::is_settled(effective_after);
        let report = PreventiveReport {
            triggered: true,
            effective_before_objects: effective_before.objects,
            effective_before_bytes: effective_before.bytes,
            effective_after_objects: effective_after.objects,
            effective_after_bytes: effective_after.bytes,
            inventory_before_objects: initial.cost.objects,
            inventory_before_bytes: initial.cost.bytes,
            inventory_after_objects: after.cost.objects,
            inventory_after_bytes: after.cost.bytes,
            checkpoints_before,
            checkpoints_after: manifest_view_after.checkpoints().len(),
            l0_before,
            l0_after: manifest_view_after.l0().len(),
            manifest_before,
            manifest_after: after.manifest,
            compactions_before,
            compactions_after: after.compactions,
            ledger_before,
            ledger_after,
            polls,
            gc_ran: true,
            elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            control_calls_spent: headroom
                .control_calls
                .checked_sub(control_calls_after)
                .ok_or("control calls accounting")?,
            control_put_objects_spent: headroom
                .control_puts
                .objects
                .checked_sub(control_puts_after.objects)
                .ok_or("control put objects accounting")?,
            control_put_bytes_spent: headroom
                .control_puts
                .bytes
                .checked_sub(control_puts_after.bytes)
                .ok_or("control put bytes accounting")?,
            work_calls_spent: headroom
                .work_calls
                .checked_sub(work_calls_after)
                .ok_or("work calls accounting")?,
            work_put_objects_spent: headroom
                .work_puts
                .objects
                .checked_sub(work_puts_after.objects)
                .ok_or("work put objects accounting")?,
            work_put_bytes_spent: headroom
                .work_puts
                .bytes
                .checked_sub(work_puts_after.bytes)
                .ok_or("work put bytes accounting")?,
            settled,
        };
        if !settled {
            return Err(format!(
                "preventive maintenance unsettled: objects={} bytes={} checkpoints={} l0={}",
                effective_after.objects,
                effective_after.bytes,
                report.checkpoints_after,
                report.l0_after
            )
            .into());
        }
        Ok(Some(report))
    }

    async fn collect_idle(&self) -> Outcome<()> {
        self.check()?;
        collect_once(&self.path, self.store.clone()).await;
        self.check()
    }

    pub async fn monitor(&self, monitor: &mut Maintenance) -> Outcome<()> {
        self.monitor_traced(monitor, super::Profile(None)).await
    }

    pub(super) async fn monitor_traced(
        &self,
        monitor: &mut Maintenance,
        profile: super::Profile<'_>,
    ) -> Outcome<()> {
        // MS105/106: sample every poll, but avoid retrying every denied
        // deletion on every poll. Pressure always forces a sweep and fresh LIST.
        if !self.ms110() && monitor.polls_until_collection > 0 {
            self.check()?;
            let started = profile.now();
            let sample = inventory(self.store.as_ref(), &self.path).await?;
            profile.finish("inventory", started)?;
            self.check()?;
            monitor.observe(self.db.manifest(), sample.compactions)?;
            if !sample.cost.pressure() {
                monitor.polls_until_collection -= 1;
                return Ok(());
            }
        }
        let started = profile.now();
        self.collect().await?;
        profile.finish("collection", started)?;
        let before = self.budget.as_ref().map(Budget::before_list).transpose()?;
        let started = profile.now();
        let total = inventory(self.store.as_ref(), &self.path).await?;
        profile.finish("inventory", started)?;
        if let (Some(b), Some(start)) = (&self.budget, before) {
            b.refresh(start, total.cost, None)?;
        }
        if total.cost.pressure() && self.budget.is_none() {
            return Err("storage pressure".into());
        }
        monitor.observe(self.db.manifest(), total.compactions)?;
        monitor.polls_until_collection = 2;
        Ok(())
    }

    pub async fn admit(&self) -> Outcome<()> {
        self.admit_inner(None).await.map(|_| ())
    }

    pub fn terminal_wal(&self) -> Outcome<()> {
        self.budget
            .as_ref()
            .ok_or("missing terminal reservation")?
            .terminal_wal()
    }

    pub async fn admit_pending(&self, state: &State) -> Outcome<bool> {
        let rows = if self.format == super::NativeFormat::Ms147 {
            if state.sales128() != self.sales128 {
                return Err("sales128 profile mismatch".into());
            }
            let snapshot = if state.pending() {
                Some(
                    state
                        .pending_snapshot_count()
                        .ok_or("missing build snapshot")?,
                )
            } else {
                None
            };
            if self.sales128 {
                recovery_tail::sales128_pending_rows(state.source_rows(), snapshot)?
            } else {
                recovery_tail::ms147_pending_rows(state.source_rows(), snapshot)?
            }
        } else {
            0
        };
        self.admit_inner(Some(rows)).await
    }

    async fn admit_inner(&self, pending_rows: Option<usize>) -> Outcome<bool> {
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("initial-admission") {
            return Err("initial WAL admission test refusal".into());
        }
        // run_gc_once logs individual delete failures. Only actual inventory
        // can release the charge for failed or still in-flight deletions.
        let mut before = self.budget.as_ref().map(Budget::before_list).transpose()?;
        let mut total = inventory(self.store.as_ref(), &self.path).await?;
        // Online startup has already collected. Do not spend a second
        // control grant before the pending intent has been resolved.
        if total.cost.pressure() && !super::online_prefix(&self.path) {
            self.collect().await?;
            before = self.budget.as_ref().map(Budget::before_list).transpose()?;
            total = inventory(self.store.as_ref(), &self.path).await?;
            if total.cost.pressure() && self.budget.is_none() {
                return Err("storage pressure".into());
            }
        }
        if let (Some(b), Some(start)) = (&self.budget, before) {
            let replay = self.db.manifest().replay_after_wal_id();
            let last = total.last_wal.max(replay);
            if last - replay >= 64 || last.checked_add(133).is_none() {
                return Err("replay reserve".into());
            }
            if let Some(rows) = pending_rows {
                let funded = b.refresh_pending(start, total.cost, last + 1, last - replay, rows)?;
                self.check()?;
                return Ok(funded);
            }
            b.refresh(start, total.cost, Some(last + 1))?;
        }
        self.check()?;
        Ok(false)
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub(super) fn ms148_telemetry(&self, state: &State) -> Outcome<Value> {
        let remaining = self
            .version_ledger
            .as_ref()
            .ok_or("missing version ledger")?
            .lock()
            .map_err(|_| "version ledger")?
            .remaining();
        let budget = self
            .budget
            .as_ref()
            .ok_or("missing budget")?
            .ms148_ledger()?;
        let manifest = self.db.manifest();
        let l0: Vec<_> = manifest.l0().iter().map(|v| v.sst.id.value()).collect();
        let (startup_manifest, startup_remaining) =
            self.startup_versions.ok_or("missing startup versions")?;
        Ok(json!({
            "startup_compacted": self.startup_compacted,
            "startup_manifest": startup_manifest, "startup_remaining": startup_remaining,
            "epoch": self.epoch, "remaining": remaining, "budget": budget,
            "data": state.ms148_receipt(), "l0": l0, "last_compacted": manifest
                .last_compacted_l0_sst_view_id().map(|id| id.to_string()),
        }))
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    pub async fn references(&self) -> Outcome<Value> {
        for attempt in 0..8u8 {
            match self.references_once().await {
                Ok(value) => return Ok(value),
                Err(err) if err.to_string() == "changing reference sample" && attempt < 7 => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(err) => return Err(err),
            }
        }
        Err("changing reference sample".into())
    }

    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    async fn references_once(&self) -> Outcome<Value> {
        self.check()?;
        let admin = Admin::builder(self.path.clone(), self.store.clone()).build();
        let head = admin.read_manifest(None).await?.ok_or("missing manifest")?;
        if head.writer_epoch() != self.epoch || head.checkpoints().len() > 8 {
            return Err("unverified reference sample".into());
        }
        let mut protected = Vec::new();
        for checkpoint in head.checkpoints() {
            let prior = admin
                .read_manifest(Some(checkpoint.manifest_id))
                .await?
                .ok_or("missing protected manifest")?;
            protected.push(prior);
        }
        let jobs = admin
            .read_compactions(None)
            .await?
            .ok_or("missing compactions")?;
        if jobs.compactor_epoch() > head.compactor_epoch() {
            return Err("unverified reference sample".into());
        }
        let compaction_ids: Vec<_> = jobs.recent_compactions().map(|job| job.id()).collect();
        let destination_ids: Vec<_> = jobs
            .recent_compactions()
            .filter_map(|job| job.spec().destination())
            .collect();
        let run_highwater = head
            .compacted()
            .iter()
            .map(|run| run.id)
            .chain(destination_ids.iter().copied())
            .max()
            .unwrap_or(0);
        let total = inventory(self.store.as_ref(), &self.path).await?;
        if head.id() != total.manifest || jobs.id() != total.compactions {
            return Err("changing reference sample".into());
        }
        let (verified, verified_remaining) =
            recovery_tail::verify_with_versions(self.store.clone(), &self.path, &head, None)
                .await?;
        let sequence_highwater = verified.seq;
        let recovery_continuation = match verified.continuation {
            recovery_tail::Continuation::Normal => "Normal",
            recovery_tail::Continuation::High => "High",
            recovery_tail::Continuation::Low => "Low",
        };
        let wal_highwater = head
            .replay_after_wal_id()
            .checked_add(u64::try_from(verified.files)?)
            .ok_or("WAL overflow")?
            .max(total.last_wal);
        let current_head = admin.read_manifest(None).await?.ok_or("missing manifest")?;
        let current_jobs = admin
            .read_compactions(None)
            .await?
            .ok_or("missing compactions")?;
        if current_head.id() != head.id() || current_jobs.id() != jobs.id() {
            return Err("changing reference sample".into());
        }
        let l0_ids: Vec<_> = head.l0().iter().map(|view| view.sst.id.value()).collect();
        let compaction_jobs: Vec<_> = jobs
            .recent_compactions()
            .map(|job| {
                json!({
                    "id":job.id(),
                    "status":job.status(),
                    "destination":job.spec().destination()
                })
            })
            .collect();
        let newest_l0_ms = l0_ids
            .iter()
            .map(|id| id.timestamp_ms())
            .max()
            .or_else(|| {
                head.last_compacted_l0_sst_view_id()
                    .map(|id| id.timestamp_ms())
            })
            .unwrap_or(0);
        let compaction_low_watermark_ms = compaction_ids
            .iter()
            .map(|id| id.timestamp_ms())
            .min()
            .unwrap_or(0);
        self.check()?;
        Ok(json!({
            "head":head,
            "verified_remaining":verified_remaining,
            "protected":protected,
            "highwaters":{
                "manifest_revision":head.id(),
                "compactions_revision":jobs.id(),
                "writer_epoch":head.writer_epoch(),
                "compactor_epoch":head.compactor_epoch().max(jobs.compactor_epoch()),
                "sequence_row":sequence_highwater,
                "wal_id":wal_highwater,
                "sorted_run_id":run_highwater
            },
            "inventory":{
                "manifest_revision":total.manifest,
                "compactions_revision":total.compactions,
                "last_wal_id":total.last_wal,
                "verified_suffix_files":verified.files
            },
            "recovery":{
                "continuation":recovery_continuation,
                "ready_tail":verified.ready_tail
            },
            "gc":{
                "min_age_ms":1000,
                "compaction_low_watermark_ms":compaction_low_watermark_ms,
                "compactions_revision":jobs.id(),
                "compactions_compactor_epoch":jobs.compactor_epoch(),
                "compactions":compaction_jobs,
                "l0_ids":l0_ids,
                "newest_l0_ms":newest_l0_ms
            }
        }))
    }

    pub async fn stats(&self, state: &State) -> Outcome<Value> {
        // Reads during a build cannot spend the protected LIST allowance.
        if state.pending() {
            return Ok(
                json!({"cut":state.cut,"sequence":state.sequence,"floor":state.cut,
                "receipts":1,"epoch":self.epoch,"lifecycle":state.status()}),
            );
        }
        let total = inventory(self.store.as_ref(), &self.path).await?;
        let manifest = self.db.manifest();
        Ok(
            json!({"cut":state.cut,"sequence":state.sequence,"floor":state.cut,"receipts":1,
            "objects":total.cost.objects,"bytes":total.cost.bytes,"wal":total.wal,"epoch":self.epoch,
            "replay_after":manifest.replay_after_wal_id(),
            "last_compacted":manifest.last_compacted_l0_sst_view_id().map(|id|id.to_string())}),
        )
    }
}

#[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
pub(super) async fn interrupt_ms148_open(engine: &mut super::Engine<'_>) -> Outcome<()> {
    let init = engine.init_work()?;
    precharge_initial_engine(&mut engine.counters, init, true)?;
    let p = prepare(
        super::supervision::Supervisor::explicit(
            0,
            "test",
            super::application_query(&engine.schemas)?,
        )
        .dispatch()?,
        false,
        Some(5),
        false,
        Some(&mut engine.counters),
    )
    .await?;
    p.budget.as_ref().unwrap().reserve_builder()?;
    assert!(
        writer_builder(p.path, p.writer, p.budget.as_ref())?
            .with_db_cache_disabled()
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(p.expected))
            .with_wal_writer(Box::new(
                super::recovery_drain::tests::InterruptedAfterManifest
            ))
            .build()
            .await
            .is_err()
    );
    Ok(())
}

#[cfg(test)]
impl Authority {
    // Isolate command admission from HTTP dispatch and concurrent compaction.
    pub(super) async fn ms148_fixture(
        path: &str,
        store: Arc<dyn ObjectStore>,
        compact: bool,
    ) -> Outcome<Self> {
        let format = super::NativeFormat::Ms147;
        let budget = Budget::new(path);
        budget.attach_ids(
            IdHighwater::new(0, 0, 0, 0, 0, 0, 0),
            IdDemand::fresh(format.max_batch_rows())?,
        )?;
        let budget = budget.activate_fresh(Cost::default(), 0, u64::MAX, 0)?;
        budget.reserve_builder()?;
        let builder = if compact {
            writer_builder(path.to_owned(), store.clone(), Some(&budget))?
        } else {
            let mut settings = writer_settings(true, path);
            settings.compactor_options = None;
            Db::builder(path.to_owned(), store.clone()).with_settings(settings)
        };
        let db = builder
            .with_db_cache_disabled()
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(0))
            .build()
            .await?;
        let versions =
            recovery_tail::ProfileVersionLedger::from_verified(recovery_tail::ONLINE_VERSIONS)?;
        Ok(Self {
            db,
            epoch: 1,
            store,
            path: path.into(),
            format,
            sales128: false,
            budget: Some(budget),
            c4b: None,
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            startup_versions: None,
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            startup_compacted: Vec::new(),
            #[cfg(all(test, debug_assertions, feature = "test-publication-gate"))]
            witness: recovery_dispatch::WITNESS.try_with(Arc::clone).ok(),
            version_ledger: Some(std::sync::Mutex::new(versions)),
            through: 0,
            continuation: recovery_tail::Continuation::Normal,
            control_serialized_bytes: Default::default(),
            control_put_bytes: Default::default(),
            control_commits: Default::default(),
        })
    }

    pub(super) fn ms148_ledger(
        &self,
    ) -> std::sync::MutexGuard<'_, recovery_tail::ProfileVersionLedger> {
        self.version_ledger.as_ref().unwrap().lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::super::recovery_budget::LOW_DRAIN_TAIL;

    #[test]
    fn identifier_reserve_refusal_names_why_cleanup_cannot_recover_ids() {
        assert_eq!(
            super::identifier_reserve_failure("identifier reserve"),
            "identifier reserve; cleanup cannot replenish monotonic identifier headroom"
        );
    }

    #[test]
    fn initial_engine_work_is_charged_before_prepare_and_only_for_replacement() {
        let mut exact = super::super::counters::Counters::default();
        super::precharge_initial_engine(&mut exact, 17, true).unwrap();
        assert_eq!(exact.work_spent(), 17);

        let mut ordinary = super::super::counters::Counters::default();
        super::precharge_initial_engine(&mut ordinary, 17, false).unwrap();
        assert_eq!(ordinary.work_spent(), 0);

        let mut short = super::super::counters::Counters::default();
        short.begin_work();
        short.charge_work(super::super::LIMITS.work - 16).unwrap();
        assert!(super::precharge_initial_engine(&mut short, 17, true).is_err());
        assert_eq!(short.work_spent(), super::super::LIMITS.work - 16);
    }

    #[test]
    fn authority_commit_counts_its_owner_row_inside_the_recovery_cap() {
        use super::super::NativeFormat::{Legacy, Ms146, Ms147};
        for format in [Legacy, Ms146] {
            assert_eq!(
                super::bounded_commit_rows(super::recovery_tail::MAX_BATCH_ROWS - 1, true, format)
                    .unwrap(),
                super::recovery_tail::MAX_BATCH_ROWS
            );
            assert_eq!(
                super::bounded_commit_rows(super::recovery_tail::MAX_BATCH_ROWS, false, format)
                    .unwrap(),
                super::recovery_tail::MAX_BATCH_ROWS
            );
            assert!(
                super::bounded_commit_rows(super::recovery_tail::MAX_BATCH_ROWS, true, format)
                    .is_err()
            );
            assert!(
                super::bounded_commit_rows(super::recovery_tail::MAX_BATCH_ROWS + 1, false, format)
                    .is_err()
            );
        }
        assert_eq!(
            super::bounded_commit_rows(super::recovery_tail::MS147_MAX_BATCH_ROWS - 1, true, Ms147)
                .unwrap(),
            super::recovery_tail::MS147_MAX_BATCH_ROWS
        );
        assert_eq!(
            super::bounded_commit_rows(super::recovery_tail::MS147_MAX_BATCH_ROWS, false, Ms147)
                .unwrap(),
            super::recovery_tail::MS147_MAX_BATCH_ROWS
        );
        assert!(
            super::bounded_commit_rows(super::recovery_tail::MS147_MAX_BATCH_ROWS, true, Ms147)
                .is_err()
        );
        assert!(
            super::bounded_commit_rows(
                super::recovery_tail::MS147_MAX_BATCH_ROWS + 1,
                false,
                Ms147
            )
            .is_err()
        );
    }

    use super::*;
    use object_store::memory::InMemory;
    use slatedb::config::CloseOptions;

    #[tokio::test]
    async fn ordinary_recovery_basis_requires_the_same_manifest_floor_and_epoch() -> Outcome<()> {
        let store = Arc::new(InMemory::new());
        let db = Db::builder("ms153/recovery-basis", store)
            .with_db_cache_disabled()
            .build()
            .await?;
        let current = db.manifest().clone();
        assert!(super::recovery_basis_matches(
            &current,
            current.id(),
            current.replay_after_wal_id(),
            current.writer_epoch(),
        ));
        assert!(!super::recovery_basis_matches(
            &current,
            current.id().checked_add(1).ok_or("manifest id overflow")?,
            current.replay_after_wal_id(),
            current.writer_epoch(),
        ));
        assert!(!super::recovery_basis_matches(
            &current,
            current.id(),
            current
                .replay_after_wal_id()
                .checked_add(1)
                .ok_or("replay floor overflow")?,
            current.writer_epoch(),
        ));
        assert!(!super::recovery_basis_matches(
            &current,
            current.id(),
            current.replay_after_wal_id(),
            current
                .writer_epoch()
                .checked_add(1)
                .ok_or("epoch overflow")?,
        ));
        db.close_with_options(CloseOptions { flush_type: None })
            .await?;
        Ok(())
    }

    #[test]
    fn terminal_reserve_is_available_only_to_explicit_maintenance() {
        assert!(
            !terminal_recovery(Err(std::env::VarError::NotPresent), 3, 4, false, false).unwrap()
        );
        assert!(terminal_recovery(Ok("confirmed".into()), 3, 4, false, true).unwrap());
        assert!(terminal_recovery(Ok("confirmed".into()), 3, 4, false, false).is_err());
        assert!(terminal_recovery(Ok("confirmed".into()), 4, 4, false, true).is_err());
        assert!(terminal_recovery(Ok("confirmed".into()), 3, 4, true, true).is_err());
        assert!(terminal_recovery(Ok("invalid".into()), 3, 4, false, false).is_err());
    }

    #[test]
    fn epoch_gaps_are_checked_without_rejecting_repeated_drain_interruption() {
        assert_eq!(writer_epoch_gap(4, 4).unwrap(), 0);
        assert_eq!(writer_epoch_gap(5, 4).unwrap(), 1);
        assert_eq!(writer_epoch_gap(6, 4).unwrap(), 2);
        assert_eq!(writer_epoch_gap(8, 4).unwrap(), 4);
        assert!(writer_epoch_gap(3, 4).is_err());
    }

    #[test]
    fn fresh_normal_tail_rebuilds_for_the_63_through_66_suffix() {
        use recovery_tail::Continuation::{Low, Normal};
        let tail = super::super::recovery_budget::NORMAL_FRESH_READY_TAIL;
        for files in 63..=66 {
            assert!(
                super::super::recovery_budget::Budget::normal_recomputes_tail(Normal, files, tail)
            );
        }
        assert!(!super::super::recovery_budget::Budget::normal_recomputes_tail(Normal, 62, tail));
        assert!(!super::super::recovery_budget::Budget::normal_recomputes_tail(Normal, 67, tail));
        assert!(!super::super::recovery_budget::Budget::normal_recomputes_tail(Low, 64, tail));
    }

    #[test]
    fn a_manifest_only_open_gap_blocks_stock_before_its_next_fence() {
        use recovery_tail::Continuation::{High, Low, Normal};
        let normal_ready = super::super::recovery_budget::NORMAL_64_READY_TAIL;
        let fresh_ready = super::super::recovery_budget::NORMAL_FRESH_READY_TAIL;
        assert!(!requires_drain(66, 0, Normal, 0));
        assert!(requires_drain(66, 1, Normal, 0));
        assert!(drain_retry(66, 1, Normal, 0));
        assert!(requires_drain(66, 2, Normal, 0));
        assert!(drain_retry(66, 2, Normal, 0));
        assert!(requires_drain(67, 0, Normal, 0));
        assert!(early_drain_allowed(63, 0, Normal));
        assert!(early_drain_allowed(64, 0, Normal));
        assert!(early_drain_allowed(65, 0, Normal));
        assert!(early_drain_allowed(66, 0, Normal));
        assert!(!early_drain_allowed(62, 0, Normal));
        assert!(!early_drain_allowed(67, 0, Normal));
        assert!(!early_drain_allowed(66, 1, Normal));
        assert!(early_drain_allowed(66, 0, Low));
        assert!(!drain_retry(67, 0, Normal, 0));
        assert!(drain_retry(67, 1, Normal, 0));
        assert!(Budget::normal_fence_only_gap(Normal, 67, normal_ready));
        assert_eq!(drain_failure_count(67, 0, Normal, normal_ready), 0);
        assert_eq!(drain_failure_count(67, 1, Normal, normal_ready), 1);
        assert_eq!(drain_failure_count(67, 3, Normal, normal_ready), 3);
        assert_eq!(
            high_recovery_tail(Normal, 67, normal_ready),
            super::super::recovery_budget::HIGH_DRAIN_ENTRY_TAIL
        );
        assert_eq!(
            IdDemand::high(
                recovery_tail::MAX_BATCH_ROWS,
                high_recovery_tail(Normal, 67, normal_ready),
                0,
            )
            .unwrap(),
            IdDemand::high(
                recovery_tail::MAX_BATCH_ROWS,
                super::super::recovery_budget::HIGH_DRAIN_ENTRY_TAIL,
                0,
            )
            .unwrap()
        );
        assert!(Budget::normal_fence_only_gap(Normal, 67, fresh_ready));
        assert_eq!(drain_failure_count(67, 1, Normal, fresh_ready), 1);
        assert_eq!(
            high_recovery_tail(Normal, 67, fresh_ready),
            high_recovery_tail(Normal, 67, normal_ready)
        );
        assert!(!Budget::normal_fence_only_gap(Normal, 67, 1637));
        assert!(!Budget::normal_fence_only_gap(Normal, 68, normal_ready));
        assert!(!Budget::normal_fence_only_gap(Low, 67, normal_ready));
        assert!(drain_retry(68, 2, Normal, 0));
        assert!(requires_drain(0, 0, High, 0));
        assert!(requires_drain(1, 0, High, 0));
        assert!(!drain_retry(1, 0, High, 0));
        assert!(drain_retry(1, 1, High, 0));
        assert!(requires_drain(0, 1, High, 0));
        assert!(drain_retry(0, 1, High, 0));
        assert!(drain_retry(0, 2, High, 0));
        assert!(drain_retry(0, 3, High, 0));
        assert_eq!(drain_failure_count(1, 1, High, 0), 1);
        assert_eq!(drain_failure_count(1, 3, High, 0), 3);
        assert_eq!(drain_failure_count(0, 1, High, 0), 1);
        assert_eq!(drain_failure_count(0, 3, High, 0), 3);
        assert_eq!(drain_failure_count(66, 1, Normal, 0), 1);
        assert_eq!(drain_failure_count(66, 3, Normal, 0), 3);
        assert_eq!(drain_failure_count(67, 3, Normal, 0), 3);
        assert!(requires_drain(0, 0, Low, LOW_DRAIN_TAIL));
        assert!(drain_retry(0, 1, Low, LOW_DRAIN_TAIL));
        assert_eq!(drain_failure_count(0, 2, Low, LOW_DRAIN_TAIL), 2);
        for files in 0..=2 {
            assert!(Budget::low_manifest_retry(files, 0, 2, Low, 393));
            assert!(Budget::low_manifest_retry(files, 1, 1, Low, 393));
            assert!(Budget::low_manifest_retry(files, 2, 0, Low, 393));
            assert!(!Budget::low_manifest_retry(files, 2, 1, Low, 393));
            assert!(requires_drain(files, 2, Low, 393));
        }
        for files in [0, 2] {
            assert!(!Budget::low_manifest_retry(
                files,
                0,
                2,
                Low,
                LOW_DRAIN_TAIL
            ));
            assert!(requires_drain(files, 2, Low, LOW_DRAIN_TAIL));
        }
        assert!(!Budget::low_manifest_retry(68, 0, 2, Low, 393));
        assert!(requires_drain(68, 2, Low, 393));
        assert!(requires_drain(0, 1, Low, 950));
        assert!(drain_retry(0, 1, Low, 950));
        assert!(drain_retry(0, 2, Low, 950));
        assert_eq!(drain_failure_count(0, 1, Low, 950), 1);
        assert_eq!(drain_failure_count(0, 2, Low, 950), 2);
    }

    #[test]
    fn only_online_stock_withholds_the_drain_slots() {
        for (ms110, path, limit) in [
            (false, "ms105-v1/test", 8),
            (false, "ms106-v1/test", 8),
            (true, "ms110-v3/test", 8),
            (true, "ms120-v1/test", 4),
        ] {
            let s = super::writer_settings(ms110, path);
            assert_eq!((s.l0_max_ssts, s.l0_max_ssts_per_key), (limit, limit));
            let c = s.compactor_options.unwrap();
            let w = c.worker.unwrap();
            assert_eq!(
                c.worker_heartbeat_timeout.as_secs(),
                if limit == 4 { 8 } else { 2 }
            );
            assert_eq!(
                w.heartbeat_interval.as_millis(),
                if limit == 4 { 5000 } else { 250 }
            );
        }
        let drain = super::settings(true);
        assert_eq!((drain.l0_max_ssts, drain.l0_max_ssts_per_key), (8, 8));
    }

    #[test]
    fn low_exhaustion_cannot_fall_through_with_pending_data() {
        for k in 0..=3 {
            for g in 0..=3 {
                let v = recovery_tail::Verified {
                    query: None,
                    sales128: false,
                    files: 1 + k as usize,
                    seq: 3,
                    epoch: 1 + k,
                    ownerless_fences: k,
                    continuation: recovery_tail::Continuation::Low,
                    ready_tail: 136,
                };
                if k + g > 2 {
                    assert!(stock_retry(false, &v, g).is_err());
                    assert!(stock_retry(true, &v, g).is_err());
                } else {
                    assert_eq!(stock_retry(false, &v, g).unwrap(), k + g > 0);
                }
            }
        }
    }

    #[test]
    fn fixture_sst_ids_match_the_pinned_ulid_parser() {
        let value = 0x0123456789abcdef0123456789abcdefu128;
        let encoded = ulid::Ulid::from(value).to_string();
        assert_eq!(encoded, "014D2PF2DBSQQG28T5CY4TQKFF");
        assert_eq!(
            ulid::Ulid::from_string(&encoded).unwrap().to_string(),
            encoded
        );
        let overflow = format!("8{}", "0".repeat(25));
        assert_ne!(
            ulid::Ulid::from_string(&overflow).unwrap().to_string(),
            overflow
        );
    }

    #[tokio::test]
    async fn excluded_cleanup_releases_old_fences_but_preserves_replay() -> Outcome<()> {
        let path = "ms110-v3/cleanup";
        let store = Arc::new(InMemory::new());
        for i in 1..=3 {
            let db = Db::builder(path, store.clone())
                .with_settings(settings(true))
                .build()
                .await?;
            if i < 3 {
                db.put(
                    b"owner",
                    recovery_tail::owner_value(path, i, recovery_tail::Continuation::Normal, 0),
                )
                .await?;
                db.flush().await?;
                db.flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await?;
            }
            db.close_with_options(CloseOptions { flush_type: None })
                .await?;
        }
        let admin = Admin::builder(path, store.clone()).build();
        let mark = admin
            .read_manifest(None)
            .await?
            .unwrap()
            .replay_after_wal_id();
        assert_eq!(mark, 4);
        assert_eq!(inventory(store.as_ref(), path).await?.wal, 5);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        collect_once(path, store.clone()).await;
        let mut ids: Vec<_> = store
            .list(Some(&format!("{path}/wal").into()))
            .map_ok(|o| o.location.to_string())
            .try_collect()
            .await?;
        ids.sort();
        assert_eq!(
            ids,
            [
                format!("{path}/wal/{mark:020}.sst"),
                format!("{path}/wal/{:020}.sst", mark + 1)
            ]
        );
        Ok(())
    }

    #[test]
    fn ms148_only_ms147_limits_new_jobs_to_one_subcompaction() {
        for (path, ranges) in [("ms146-v1/test", 4), ("ms147-v1/test", 1)] {
            let options = writer_settings(true, path).compactor_options.unwrap();
            assert_eq!(options.max_concurrent_compactions, 1);
            assert_eq!(options.worker.unwrap().max_subcompactions, ranges);
        }
    }

    #[tokio::test]
    async fn ms148_inventory_limits_are_profile_specific() -> Outcome<()> {
        use object_store::{ObjectStoreExt, path::Path};

        let body = bytes::Bytes::from(vec![0; 1 << 20]);
        for (path, objects, bytes) in [
            ("ms146-v1/test", 768, 48 << 20),
            ("ms147-v1/test", 2_559, (256 << 20) - 1),
        ] {
            let store = InMemory::new();
            let key = |id| Path::from(format!("{path}/wal/{id:020}.sst"));
            let mut left = bytes;
            for id in 1..=objects {
                let n = body.len().min(left);
                store.put(&key(id), body.slice(..n).into()).await?;
                left -= n;
            }
            let cost = inventory(&store, path).await?.cost;
            assert_eq!((cost.objects, cost.bytes), (objects, u64::try_from(bytes)?));
            store.put(&key(objects), vec![0].into()).await?;
            assert!(
                matches!(inventory(&store, path).await, Err(e) if e.to_string() == "recovery reserve")
            );
            store.put(&key(objects), vec![].into()).await?;
            store.put(&key(objects + 1), vec![].into()).await?;
            assert!(
                matches!(inventory(&store, path).await, Err(e) if e.to_string() == "recovery reserve")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn new_ms110_format_refuses_an_older_namespace() -> Outcome<()> {
        use object_store::{ObjectStoreExt, PutPayload, path::Path};

        let store = InMemory::new();
        store
            .put(
                &Path::from("ms110-v2/cleanup/wal/00000000000000000001.sst"),
                PutPayload::from_static(b"old format"),
            )
            .await?;
        assert!(matches!(
            inventory(&store, "ms110-v3/cleanup").await,
            Err(error) if error.to_string() == "wrong store identity"
        ));
        Ok(())
    }
}
