//! First bounded durable single-process execution path.

use object_store::{ObjectStore, path::Path};
use rock_algebra::{Plan, PlanError};
use rock_core::decimal::DecimalType;
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema};
use rock_engine::{Error as EngineError, JoinCountEngine, Limits as EngineLimits};
use rock_meta::{
    AuthorizationPolicy, AuthorizationSnapshot, CatalogViewBinding, DurableAdmission, DurableError,
    DurableInputReceipt, DurableLimits, DurablePublicationGroupSnapshot, Fence, GroupStatus,
    InputIdentity, InputTransaction, Outcome, PayloadDigest, PrimaryKey, Publication,
    PublicationGroupId, PublicationGroupRequest, PublicationViewDescriptor, Quarantine,
    QuarantineCode, ReadPinId, RelationSchema, ResultGroupRecord, ResultRecord, ResultSnapshot,
    Scope, Sequence, SourceTransactionIdentity, ViewId, decode_result_record, encode_result_record,
    encode_result_snapshot, input_schema_digest, publication_group_plan_digest,
    publication_group_schema_digest, publication_id_for_group, relation_schemas_match,
    snapshot_key_for_group,
};
use sha2::{Digest, Sha256};
use slatedb::{CloseReason, Db, Error as SlateError, ErrorKind, Settings, WriteBatch};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    mem::size_of,
    sync::Arc,
    time::Instant,
};

const PLAN_DESCRIPTOR_VERSION: &[u8] = b"rockstream-plan-descriptor-v1\0";
const RUNTIME_PLAN_DESCRIPTOR_VERSION: &[u8] = b"rockstream-runtime-plan-v1\0";

#[derive(Clone, Copy, Debug)]
pub struct RuntimeLimits {
    pub engine: EngineLimits,
    pub max_snapshot_bytes: usize,
    pub max_plan_descriptor_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteToken {
    scope: Scope,
    pub identity: InputIdentity,
    pub position: Epoch,
    pub digest: PayloadDigest,
}

const WRITE_TOKEN_MAGIC: &[u8; 4] = b"RSWT";
const WRITE_TOKEN_VERSION: u8 = 1;
const WRITE_TOKEN_BYTES: usize = 157;

impl WriteToken {
    /// Encode the opaque token for a client to retain and present later.
    pub fn to_hex(self) -> String {
        let mut bytes = [0; WRITE_TOKEN_BYTES];
        bytes[..4].copy_from_slice(WRITE_TOKEN_MAGIC);
        bytes[4] = WRITE_TOKEN_VERSION;
        bytes[5..21].copy_from_slice(&self.scope.run);
        bytes[21..37].copy_from_slice(&self.scope.tenant);
        bytes[37..53].copy_from_slice(&self.scope.database);
        bytes[53..69].copy_from_slice(&self.scope.domain);
        bytes[69..85].copy_from_slice(&self.scope.stream);
        bytes[85..101].copy_from_slice(&self.identity.client.0.to_be_bytes());
        bytes[101..109].copy_from_slice(&self.identity.generation.0.to_be_bytes());
        bytes[109..117].copy_from_slice(&self.identity.sequence.0.to_be_bytes());
        bytes[117..125].copy_from_slice(&self.position.0.to_be_bytes());
        bytes[125..].copy_from_slice(&self.digest.0);

        hex::encode(bytes)
    }

    /// Decode a client-held token. Validate it against the durable receipt before use.
    pub fn from_hex(encoded: &str) -> Result<Self, RuntimeError> {
        if encoded.len() != WRITE_TOKEN_BYTES * 2 || !encoded.is_ascii() {
            return Err(RuntimeError::WrongToken);
        }
        let bytes: [u8; WRITE_TOKEN_BYTES] = hex::decode(encoded)
            .map_err(|_| RuntimeError::WrongToken)?
            .try_into()
            .map_err(|_| RuntimeError::WrongToken)?;
        if &bytes[..4] != WRITE_TOKEN_MAGIC || bytes[4] != WRITE_TOKEN_VERSION {
            return Err(RuntimeError::WrongToken);
        }
        Ok(Self {
            scope: Scope {
                run: bytes[5..21]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
                tenant: bytes[21..37]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
                database: bytes[37..53]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
                domain: bytes[53..69]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
                stream: bytes[69..85]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
            },
            identity: InputIdentity {
                client: rock_meta::ClientId(u128::from_be_bytes(
                    bytes[85..101]
                        .try_into()
                        .map_err(|_| RuntimeError::WrongToken)?,
                )),
                generation: rock_meta::ClientGeneration(u64::from_be_bytes(
                    bytes[101..109]
                        .try_into()
                        .map_err(|_| RuntimeError::WrongToken)?,
                )),
                sequence: rock_meta::Sequence(u64::from_be_bytes(
                    bytes[109..117]
                        .try_into()
                        .map_err(|_| RuntimeError::WrongToken)?,
                )),
            },
            position: Epoch(u64::from_be_bytes(
                bytes[117..125]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
            )),
            digest: PayloadDigest(
                bytes[125..]
                    .try_into()
                    .map_err(|_| RuntimeError::WrongToken)?,
            ),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptResult {
    Accepted(WriteToken),
    Rejected(Outcome),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeStatus {
    pub accepted_upper: Epoch,
    pub computed_upper: Epoch,
    pub published_upper: Epoch,
    pub owner_generation: u64,
    pub quarantine: Option<Quarantine>,
    pub dropped: bool,
}

pub struct DurableViewPlan<'plan> {
    pub group_id: PublicationGroupId,
    pub view_id: ViewId,
    pub plan: &'plan Plan,
    pub engine_limits: EngineLimits,
    pub catalog_binding: Option<CatalogViewBinding>,
}

pub struct ReconstructedView {
    pub group_id: PublicationGroupId,
    pub view_id: ViewId,
    pub plan: Plan,
    pub catalog_binding: Option<CatalogViewBinding>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StageMetrics {
    materialized_rows: usize,
    materialized_bytes: usize,
    serialized_bytes: usize,
    hashed_bytes: usize,
    allocation_count: u64,
    allocated_bytes: u64,
    peak_allocation_bytes: u64,
}

#[derive(Debug)]
pub enum RuntimeError {
    Metadata(Box<DurableError>),
    Engine(Box<EngineError>),
    Slate(Box<SlateError>),
    ResourceLimit,
    Corrupt,
    IncompatiblePlan,
    WrongToken,
    Backpressured,
    ViewQuarantined {
        published_upper: Epoch,
        quarantine: Quarantine,
    },
    ViewDropped,
    AcceptedButUncomputed(Box<(WriteToken, EngineError)>),
}

#[cfg(test)]
type StageSerialization = Result<(Vec<u8>, usize, usize), RuntimeError>;

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for RuntimeError {}

impl From<DurableError> for RuntimeError {
    fn from(value: DurableError) -> Self {
        Self::Metadata(Box::new(value))
    }
}

impl From<EngineError> for RuntimeError {
    fn from(value: EngineError) -> Self {
        Self::Engine(Box::new(value))
    }
}

impl From<SlateError> for RuntimeError {
    fn from(value: SlateError) -> Self {
        Self::Slate(Box::new(value))
    }
}

struct RuntimeView<'plan> {
    sources: (RelationId, RelationId),
    engine: JoinCountEngine<'plan>,
    unindexed_bytes: Option<usize>,
    plan_digest: [u8; 32],
    schema: Schema,
    schema_digest: [u8; 32],
    engine_limits: EngineLimits,
}

impl RuntimeView<'_> {
    fn apply(&mut self, epoch: Epoch, batch: &SourceBatches) -> Result<(), EngineError> {
        self.engine.apply(epoch, &batch.0, &batch.1)?;
        self.unindexed_bytes = self
            .unindexed_bytes
            .and_then(|prior| unindexed_bytes(prior, &self.engine));
        Ok(())
    }
}

fn unindexed_bytes(prior: usize, engine: &JoinCountEngine<'_>) -> Option<usize> {
    if engine.result_indexed() {
        // The result index already charges backing and a node per distinct row.
        return Some(0);
    }
    engine
        .output()
        .iter()
        .try_fold(prior, |total, (row, weight)| {
            // Match decode_row's exact lengths, independent of producer capacity.
            let mut bytes = size_of::<(Row, i64)>().checked_add(size_of_val(row.values()))?;
            for value in row.values() {
                let extra = match value {
                    rock_core::Value::Text(text) => text.len(),
                    rock_core::Value::Numeric(n) => n
                        .wide_coefficient()
                        .map_or(0, |(_, limbs)| size_of_val(limbs)),
                    _ => 0,
                };
                bytes = bytes.checked_add(extra)?;
            }
            match weight {
                1 => total.checked_add(bytes),
                -1 => total.checked_sub(bytes),
                _ => unreachable!("an injective aggregate has one result per group"),
            }
        })
}

struct RuntimeGroup<'plan> {
    db: Arc<Db>,
    views: BTreeMap<ViewId, RuntimeView<'plan>>,
    plan_digest: [u8; 32],
    schema_digest: [u8; 32],
    plan_revision: u64,
    schema_revision: u64,
    // A pinned read folds every prefix, including cuts selected by older writers.
    oversized_prefix: bool,
    pending_accepted_at: Option<Instant>,
    last_accept_to_publish_micros: Option<u64>,
}

impl RuntimeGroup<'_> {
    fn exceeds_result_limits(&self) -> bool {
        self.views.values().any(|view| {
            view.engine.result_row_count() > view.engine_limits.output_rows
                || view
                    .unindexed_bytes
                    .is_none_or(|bytes| bytes > view.engine_limits.bytes)
        })
    }
}

struct PreparedView<'plan> {
    sources: (RelationId, RelationId),
    engine: JoinCountEngine<'plan>,
    plan_digest: [u8; 32],
    plan_descriptor: Vec<u8>,
    input_schema_digest: [u8; 32],
    schema: Schema,
    schema_digest: [u8; 32],
    engine_limits: EngineLimits,
    catalog_binding: Option<CatalogViewBinding>,
}

pub struct DurableJoinCount<'plan> {
    admission: DurableAdmission,
    serving_store: Arc<dyn ObjectStore>,
    root_path: Path,
    durable_limits: DurableLimits,
    scope: Scope,
    fence: Fence,
    input_schemas: [RelationSchema; 2],
    views: BTreeMap<PublicationGroupId, RuntimeGroup<'plan>>,
    default_group: PublicationGroupId,
    limits: RuntimeLimits,
    max_group_members: usize,
    poisoned: bool,
    #[cfg(test)]
    db: Option<Arc<Db>>,
    #[cfg(test)]
    last_stage_metrics: StageMetrics,
}

impl<'plan> DurableJoinCount<'plan> {
    #[allow(clippy::too_many_arguments)]
    /// Opens one view using the default publication group for this scope.
    ///
    /// Opens an owner after its supervisor has drained or confirmed termination of any predecessor.
    /// A higher generation fences writes but does not transfer process-local read pins.
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
        input_schemas: [RelationSchema; 2],
        plan: &'plan Plan,
    ) -> Result<Self, RuntimeError> {
        let view = DurableViewPlan {
            group_id: PublicationGroupId(scope.stream),
            view_id: ViewId(scope.stream),
            plan,
            engine_limits: limits.engine,
            catalog_binding: None,
        };
        Self::open_views(
            store,
            root_path,
            scope,
            fence,
            durable_limits,
            limits,
            input_schemas,
            &[view],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    /// Opens bounded publication groups over one accepted-input log and root.
    ///
    /// Opens an owner after its supervisor has drained or confirmed termination of any predecessor.
    /// A higher generation fences writes but does not transfer process-local read pins.
    pub async fn open_views(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
        mut input_schemas: [RelationSchema; 2],
        view_plans: &[DurableViewPlan<'plan>],
    ) -> Result<Self, RuntimeError> {
        let serving_store = store.clone();
        let serving_root_path = root_path.clone();
        if limits.max_snapshot_bytes == 0
            || limits.max_snapshot_bytes > durable_limits.max_segment_bytes
            || limits.max_plan_descriptor_bytes == 0
            || durable_limits.max_attempts == 0
            || u32::try_from(durable_limits.max_attempts.saturating_sub(1)).is_err()
            || fence.owner_generation == 0
            || durable_limits.max_group_members == 0
            || view_plans.len()
                > durable_limits
                    .max_publication_groups
                    .checked_mul(durable_limits.max_group_members)
                    .ok_or(RuntimeError::ResourceLimit)?
        {
            return Err(RuntimeError::ResourceLimit);
        }
        input_schemas.sort_by_key(|schema| schema.relation);
        if input_schemas[0].relation == input_schemas[1].relation
            || input_schemas.iter().any(|input| input.version == 0)
        {
            return Err(RuntimeError::IncompatiblePlan);
        }
        let input_schema_digest =
            input_schema_digest(&input_schemas, limits.max_plan_descriptor_bytes)?;
        let persisted_groups = if view_plans.is_empty()
            || !view_plans
                .iter()
                .any(|view| view.group_id == PublicationGroupId(scope.stream))
        {
            let groups = DurableAdmission::read_group_plan_descriptors(
                store.clone(),
                root_path.clone(),
                scope,
                durable_limits,
            )
            .await?;
            if view_plans.is_empty()
                && (groups.is_empty()
                    || groups.iter().any(|group| {
                        !matches!(group.status, GroupStatus::Dropped { .. })
                            || group.members.values().any(|member| {
                                member.input_schema_digest != Some(input_schema_digest)
                            })
                    }))
            {
                return Err(RuntimeError::IncompatiblePlan);
            }
            Some(groups)
        } else {
            None
        };

        let mut prepared: BTreeMap<PublicationGroupId, BTreeMap<ViewId, PreparedView<'plan>>> =
            BTreeMap::new();
        let mut view_ids = BTreeSet::new();
        let mut descriptor_bytes = 0usize;
        for config in view_plans {
            if !view_ids.insert(config.view_id) {
                return Err(RuntimeError::IncompatiblePlan);
            }
            if config.catalog_binding.as_ref().is_some_and(|binding| {
                binding.view_id != config.view_id
                    || binding.schema_name.is_empty()
                    || binding.schema_name.len() > 63
                    || binding.schema_name.contains('\0')
                    || binding.view_name.is_empty()
                    || binding.view_name.len() > 63
                    || binding.view_name.contains('\0')
            }) {
                return Err(RuntimeError::IncompatiblePlan);
            }
            let engine = JoinCountEngine::new(config.plan, config.engine_limits)?;
            // Live maintenance and replay both use positional apply.
            let sources = engine
                .positional_sources()
                .ok_or(RuntimeError::IncompatiblePlan)?;
            let source_schemas = engine.source_schemas();
            if !input_schemas.iter().any(|input| {
                input.relation == source_schemas.0.0 && input.image == *source_schemas.0.1
            }) || !input_schemas.iter().any(|input| {
                input.relation == source_schemas.1.0 && input.image == *source_schemas.1.1
            }) {
                return Err(RuntimeError::IncompatiblePlan);
            }
            let plan_digest = plan_digest(config.plan, limits.max_plan_descriptor_bytes)?;
            let plan_descriptor = plan_descriptor(
                config.plan,
                &input_schemas,
                limits.max_plan_descriptor_bytes,
            )?;
            descriptor_bytes = descriptor_bytes
                .checked_add(plan_descriptor.len())
                .filter(|bytes| *bytes <= durable_limits.max_manifest_bytes)
                .ok_or(RuntimeError::ResourceLimit)?;
            let schema = config.plan.schema().clone();
            let empty = encode_result_snapshot(&schema, &[], limits.max_snapshot_bytes)?;
            let schema_digest = Sha256::digest(empty).into();
            let view = PreparedView {
                sources,
                engine,
                plan_digest,
                plan_descriptor,
                input_schema_digest,
                schema,
                schema_digest,
                engine_limits: config.engine_limits,
                catalog_binding: config.catalog_binding.clone(),
            };
            let group = prepared.entry(config.group_id).or_default();
            if group.insert(config.view_id, view).is_some() {
                return Err(RuntimeError::IncompatiblePlan);
            }
        }
        let legacy_group = PublicationGroupId(scope.stream);
        if prepared
            .get(&legacy_group)
            .is_some_and(|members| members.len() != 1)
        {
            return Err(RuntimeError::IncompatiblePlan);
        }
        if prepared.len() > durable_limits.max_publication_groups
            || prepared
                .values()
                .any(|members| members.len() > durable_limits.max_group_members)
        {
            return Err(RuntimeError::ResourceLimit);
        }
        let mut descriptors = Vec::new();
        descriptors
            .try_reserve_exact(prepared.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        for (&group_id, members) in &mut prepared {
            let mut member_descriptors = Vec::new();
            member_descriptors
                .try_reserve_exact(members.len())
                .map_err(|_| RuntimeError::ResourceLimit)?;
            let mut catalog_bindings = Vec::new();
            catalog_bindings
                .try_reserve_exact(members.len())
                .map_err(|_| RuntimeError::ResourceLimit)?;
            for (&view_id, view) in members {
                member_descriptors.push(PublicationViewDescriptor {
                    view_id,
                    plan_revision: 1,
                    plan_digest: view.plan_digest,
                    schema_revision: 1,
                    schema_digest: view.schema_digest,
                    input_schema_digest: view.input_schema_digest,
                    plan_descriptor: std::mem::take(&mut view.plan_descriptor),
                });
                if let Some(binding) = &view.catalog_binding {
                    catalog_bindings.push(binding.clone());
                }
            }
            descriptors.push(PublicationGroupRequest {
                group_id,
                members: member_descriptors,
                catalog_bindings,
            });
        }
        let (mut admission, accepted) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root_path.clone(),
            scope,
            fence,
            durable_limits,
            &descriptors,
        )
        .await
        .map_err(|error| match error {
            DurableError::IncompatiblePlan => RuntimeError::IncompatiblePlan,
            error => RuntimeError::Metadata(Box::new(error)),
        })?;

        let named_default_group = descriptors.iter().any(|request| {
            request.group_id == legacy_group && !request.catalog_bindings.is_empty()
        });
        if !named_default_group
            && let Some(default_descriptor) = descriptors
                .iter()
                .find(|request| request.group_id == legacy_group)
                .and_then(|request| request.members.first())
        {
            admission
                .bind_plan_descriptor(
                    default_descriptor.plan_descriptor.clone(),
                    limits.max_plan_descriptor_bytes,
                    default_descriptor.plan_revision,
                    default_descriptor.plan_digest,
                )
                .await
                .map_err(|error| match error {
                    DurableError::IncompatiblePlan => RuntimeError::IncompatiblePlan,
                    error => RuntimeError::Metadata(Box::new(error)),
                })?;
        }
        let default_group = if prepared.contains_key(&legacy_group)
            || descriptors
                .iter()
                .any(|request| request.group_id == legacy_group)
            || persisted_groups
                .as_ref()
                .is_some_and(|groups| groups.iter().any(|group| group.group_id == legacy_group))
        {
            legacy_group
        } else {
            prepared
                .keys()
                .next()
                .copied()
                .or_else(|| {
                    persisted_groups
                        .as_ref()
                        .and_then(|groups| groups.first().map(|group| group.group_id))
                })
                .unwrap_or(legacy_group)
        };

        let mut views = BTreeMap::new();
        for (group_id, members) in prepared {
            let member_descriptors = descriptors
                .iter()
                .find(|request| request.group_id == group_id)
                .map(|request| request.members.as_slice())
                .ok_or(RuntimeError::Corrupt)?;
            admission
                .register_publication_group(group_id, fence.owner_generation, member_descriptors)
                .await?;
            let plan_digest = publication_group_plan_digest(member_descriptors);
            let schema_digest = publication_group_schema_digest(member_descriptors);
            let plan_revision = member_descriptors
                .iter()
                .map(|member| member.plan_revision)
                .max()
                .ok_or(RuntimeError::Corrupt)?;
            let schema_revision = member_descriptors
                .iter()
                .map(|member| member.schema_revision)
                .max()
                .ok_or(RuntimeError::Corrupt)?;
            let view_scope = group_scope(scope, group_id);
            let path = slate_db_path(view_scope, &root_path);
            let (db, slate_epoch) = open_fenced_db(
                path,
                store.clone(),
                admission
                    .group_slate_epoch(group_id)
                    .ok_or(RuntimeError::Corrupt)?,
                durable_limits.max_attempts,
                limits.max_snapshot_bytes,
            )
            .await?;
            admission
                .record_group_slate_epoch(group_id, fence.owner_generation, slate_epoch)
                .await?;
            let mut runtime_members = BTreeMap::new();
            for (view_id, prepared) in members {
                runtime_members.insert(
                    view_id,
                    RuntimeView {
                        sources: prepared.sources,
                        unindexed_bytes: unindexed_bytes(0, &prepared.engine),
                        engine: prepared.engine,
                        plan_digest: prepared.plan_digest,
                        schema: prepared.schema,
                        schema_digest: prepared.schema_digest,
                        engine_limits: prepared.engine_limits,
                    },
                );
            }
            let group = RuntimeGroup {
                db: Arc::new(db),
                views: runtime_members,
                plan_digest,
                schema_digest,
                plan_revision,
                schema_revision,
                oversized_prefix: false,
                pending_accepted_at: None,
                last_accept_to_publish_micros: None,
            };
            if views.insert(group_id, group).is_some() {
                return Err(RuntimeError::IncompatiblePlan);
            }
        }
        #[cfg(test)]
        let default_db = views.get(&default_group).map(|group| group.db.clone());
        let mut runtime = Self {
            admission,
            serving_store,
            root_path: serving_root_path,
            durable_limits,
            scope,
            fence,
            input_schemas,
            views,
            default_group,
            limits,
            max_group_members: durable_limits.max_group_members,
            poisoned: false,
            #[cfg(test)]
            db: default_db,
            #[cfg(test)]
            last_stage_metrics: StageMetrics::default(),
        };
        runtime.recover(&accepted).await?;
        Ok(runtime)
    }

    /// Rebuild the default view's validated plan and input catalog without claiming ownership.
    pub async fn reconstruct_plan(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
    ) -> Result<(Plan, [RelationSchema; 2]), RuntimeError> {
        let (views, input_schemas) =
            Self::reconstruct_views(store, root_path, scope, durable_limits, limits).await?;
        let mut default = views
            .into_iter()
            .filter(|view| view.group_id == PublicationGroupId(scope.stream));
        let plan = default.next().ok_or(RuntimeError::IncompatiblePlan)?.plan;
        if default.next().is_some() {
            return Err(RuntimeError::IncompatiblePlan);
        }
        Ok((plan, input_schemas))
    }

    #[allow(clippy::too_many_arguments)]
    /// Reopen the active plans and names returned by `reconstruct_views`.
    pub async fn open_reconstructed_views(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
        input_schemas: [RelationSchema; 2],
        reconstructed: &'plan [ReconstructedView],
    ) -> Result<Self, RuntimeError> {
        let mut views = Vec::new();
        views
            .try_reserve_exact(reconstructed.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        for view in reconstructed {
            views.push(DurableViewPlan {
                group_id: view.group_id,
                view_id: view.view_id,
                plan: &view.plan,
                engine_limits: limits.engine,
                catalog_binding: view.catalog_binding.clone(),
            });
        }
        Self::open_views(
            store,
            root_path,
            scope,
            fence,
            durable_limits,
            limits,
            input_schemas,
            &views,
        )
        .await
    }

    /// Rebuild all persisted publication-group plans and their shared input catalog without fencing.
    pub async fn reconstruct_views(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
    ) -> Result<(Vec<ReconstructedView>, [RelationSchema; 2]), RuntimeError> {
        let (catalog_snapshot, descriptors) =
            DurableAdmission::read_catalog_and_group_plan_descriptors(
                store,
                root_path,
                scope,
                durable_limits,
            )
            .await?;
        let mut catalog_bindings = BTreeMap::new();
        for view in catalog_snapshot
            .views
            .into_iter()
            .filter(|view| !view.dropped)
        {
            if catalog_bindings
                .insert(
                    (view.group_id, view.view_id),
                    CatalogViewBinding {
                        schema_id: view.schema_id,
                        schema_name: view.schema_name,
                        view_name: view.name,
                        view_id: view.view_id,
                    },
                )
                .is_some()
            {
                return Err(RuntimeError::Corrupt);
            }
        }
        if descriptors.len() > durable_limits.max_publication_groups {
            return Err(RuntimeError::ResourceLimit);
        }
        let descriptor_bytes = descriptors.iter().try_fold(0usize, |total, group| {
            group.members.values().try_fold(total, |total, member| {
                total.checked_add(member.plan_descriptor.as_ref().map_or(0, Vec::len))
            })
        });
        if descriptor_bytes
            .filter(|bytes| *bytes <= durable_limits.max_manifest_bytes)
            .is_none()
        {
            return Err(RuntimeError::ResourceLimit);
        }
        let total_members = descriptors
            .iter()
            .try_fold(0usize, |count, group| {
                count.checked_add(group.members.len())
            })
            .ok_or(RuntimeError::ResourceLimit)?;
        if total_members
            > durable_limits
                .max_publication_groups
                .checked_mul(durable_limits.max_group_members)
                .ok_or(RuntimeError::ResourceLimit)?
        {
            return Err(RuntimeError::ResourceLimit);
        }
        let mut views = Vec::new();
        views
            .try_reserve_exact(total_members)
            .map_err(|_| RuntimeError::ResourceLimit)?;
        let mut input_schemas: Option<[RelationSchema; 2]> = None;
        let mut view_ids = BTreeSet::new();
        for descriptor in descriptors {
            if descriptor.members.is_empty()
                || descriptor.members.len() > durable_limits.max_group_members
            {
                return Err(RuntimeError::ResourceLimit);
            }
            if descriptor.group_id == PublicationGroupId(scope.stream)
                && descriptor.members.len() != 1
            {
                return Err(RuntimeError::IncompatiblePlan);
            }
            let mut group_input_schemas: Option<[RelationSchema; 2]> = None;
            for (&view_id, member) in &descriptor.members {
                if member.view_id != view_id || !view_ids.insert(view_id) {
                    return Err(RuntimeError::IncompatiblePlan);
                }
                let _plan_revision = member
                    .plan_revision
                    .filter(|revision| *revision == 1)
                    .ok_or(RuntimeError::IncompatiblePlan)?;
                let _schema_revision = member
                    .schema_revision
                    .filter(|revision| *revision == 1)
                    .ok_or(RuntimeError::IncompatiblePlan)?;
                let bytes = member
                    .plan_descriptor
                    .as_deref()
                    .ok_or(RuntimeError::IncompatiblePlan)?;
                let (plan, catalog) =
                    decode_plan_descriptor(bytes, limits.max_plan_descriptor_bytes)?;
                let engine = JoinCountEngine::new(&plan, limits.engine)?;
                let source_schemas = engine.source_schemas();
                if engine.sources().0 == engine.sources().1 {
                    return Err(RuntimeError::IncompatiblePlan);
                }
                let mut reconstructed = Vec::new();
                reconstructed
                    .try_reserve_exact(2)
                    .map_err(|_| RuntimeError::ResourceLimit)?;
                for entry in catalog {
                    let image = if entry.relation == source_schemas.0.0 {
                        source_schemas.0.1
                    } else if entry.relation == source_schemas.1.0 {
                        source_schemas.1.1
                    } else {
                        return Err(RuntimeError::IncompatiblePlan);
                    };
                    reconstructed.push(RelationSchema {
                        relation: entry.relation,
                        version: entry.version,
                        key: entry.key,
                        image: image.clone(),
                    });
                }
                reconstructed.sort_by_key(|schema| schema.relation);
                let reconstructed: [RelationSchema; 2] = reconstructed
                    .try_into()
                    .map_err(|_| RuntimeError::IncompatiblePlan)?;
                let schema_binding =
                    input_schema_digest(&reconstructed, limits.max_plan_descriptor_bytes)?;
                let computed_plan_digest = plan_digest(&plan, limits.max_plan_descriptor_bytes)?;
                if member
                    .input_schema_digest
                    .is_some_and(|expected| expected != schema_binding)
                    || member
                        .plan_digest
                        .is_some_and(|expected| expected != computed_plan_digest)
                {
                    return Err(RuntimeError::IncompatiblePlan);
                }
                let empty = encode_result_snapshot(plan.schema(), &[], limits.max_snapshot_bytes)?;
                let computed_schema_digest: [u8; 32] = Sha256::digest(empty).into();
                if member
                    .schema_digest
                    .is_some_and(|expected| expected != computed_schema_digest)
                {
                    return Err(RuntimeError::IncompatiblePlan);
                }
                if group_input_schemas
                    .as_ref()
                    .is_some_and(|expected| !relation_schemas_match(&reconstructed, expected))
                {
                    return Err(RuntimeError::IncompatiblePlan);
                }
                group_input_schemas.get_or_insert(reconstructed);
                if !matches!(descriptor.status, GroupStatus::Dropped { .. }) {
                    if engine.positional_sources().is_none() {
                        return Err(RuntimeError::IncompatiblePlan);
                    }
                    let catalog_binding = catalog_bindings.remove(&(descriptor.group_id, view_id));
                    views.push(ReconstructedView {
                        group_id: descriptor.group_id,
                        view_id,
                        plan,
                        catalog_binding,
                    });
                }
            }
            let group_schema = group_input_schemas.ok_or(RuntimeError::Corrupt)?;
            if input_schemas
                .as_ref()
                .is_some_and(|expected| !relation_schemas_match(&group_schema, expected))
            {
                return Err(RuntimeError::IncompatiblePlan);
            }
            input_schemas.get_or_insert(group_schema);
        }
        if !catalog_bindings.is_empty() {
            return Err(RuntimeError::IncompatiblePlan);
        }
        Ok((views, input_schemas.ok_or(RuntimeError::IncompatiblePlan)?))
    }

    pub fn status(&self) -> RuntimeStatus {
        self.status_for(self.default_group)
            .expect("default publication group is registered")
    }

    pub fn fence(&self) -> Fence {
        self.fence
    }

    pub fn input_schemas(&self) -> &[RelationSchema; 2] {
        &self.input_schemas
    }

    pub fn read_pin_count(&self) -> usize {
        self.admission.read_pin_count()
    }

    pub fn retained_publication_count_for_group(&self, group_id: PublicationGroupId) -> usize {
        self.admission.group_publications(group_id).len()
    }

    pub fn last_published_snapshot_bytes_for_group(
        &self,
        group_id: PublicationGroupId,
    ) -> Option<usize> {
        self.admission
            .group_publications(group_id)
            .last()
            .map(|publication| publication.snapshot_bytes)
    }

    /// Elapsed time from durable acceptance to the last confirmed in-process publication.
    /// This is `None` after open until a newly accepted input is published.
    pub fn last_accept_to_publish_micros_for_group(
        &self,
        group_id: PublicationGroupId,
    ) -> Option<u64> {
        self.views
            .get(&group_id)
            .and_then(|group| group.last_accept_to_publish_micros)
    }

    pub fn primary_key_image(&self, key: &PrimaryKey) -> Option<&Row> {
        self.admission.image(key)
    }

    pub fn write_token_for_identity(
        &self,
        identity: InputIdentity,
    ) -> Result<Option<WriteToken>, RuntimeError> {
        let Some(receipt) = self.write_receipt_for_identity(identity)? else {
            return Ok(None);
        };
        let Outcome::Accepted { position } = receipt.outcome else {
            return Ok(None);
        };
        Ok(Some(WriteToken {
            scope: self.scope,
            identity,
            position,
            digest: receipt.digest,
        }))
    }

    pub fn write_receipt_for_identity(
        &self,
        identity: InputIdentity,
    ) -> Result<Option<DurableInputReceipt>, RuntimeError> {
        Ok(self.admission.lookup_receipt(identity)?)
    }

    /// Read the original accepted payload when it remains in the bounded input log.
    pub async fn accepted_input_for_identity(
        &self,
        identity: InputIdentity,
    ) -> Result<Option<InputTransaction>, RuntimeError> {
        Ok(self.admission.accepted_input_for_identity(identity).await?)
    }

    /// Return the last source transaction retained in the bounded input log.
    pub async fn latest_source_transaction(
        &self,
        source: rock_meta::ClientId,
        incarnation: rock_meta::ClientGeneration,
    ) -> Result<Option<rock_meta::SourceTransactionIdentity>, RuntimeError> {
        Ok(self
            .admission
            .latest_source_transaction(source, incarnation)
            .await?)
    }

    pub async fn catalog_snapshot(&self) -> Result<rock_meta::CatalogSnapshot, RuntimeError> {
        self.catalog_reader().catalog_snapshot().await
    }

    /// Create a bounded catalog reader independent of the mutation runtime lock.
    pub fn catalog_reader(&self) -> DurableCatalogReader {
        DurableCatalogReader {
            store: self.serving_store.clone(),
            root_path: self.root_path.clone(),
            scope: self.scope,
            durable_limits: self.durable_limits,
        }
    }

    /// Reconcile the bootstrap authorization policy through the same fenced
    /// root used by catalog and publication metadata.
    pub async fn configure_authorization(
        &mut self,
        policy: &AuthorizationPolicy,
    ) -> Result<AuthorizationSnapshot, RuntimeError> {
        let snapshot = self
            .admission
            .configure_authorization(self.fence, policy)
            .await?;
        self.fence = snapshot.fence;
        Ok(snapshot)
    }

    pub async fn create_catalog_schema(
        &mut self,
        id: rock_meta::SchemaId,
        name: &str,
    ) -> Result<(), RuntimeError> {
        self.admission
            .create_catalog_schema(
                id,
                name,
                self.fence.owner_generation,
                self.fence.catalog_revision,
            )
            .await?;
        Ok(())
    }

    pub async fn drop_catalog_schema(
        &mut self,
        id: rock_meta::SchemaId,
    ) -> Result<(), RuntimeError> {
        self.admission
            .drop_catalog_schema(id, self.fence.owner_generation, self.fence.catalog_revision)
            .await?;
        Ok(())
    }

    /// Persist names for every view in one existing publication group.
    pub async fn create_catalog_views(
        &mut self,
        group_id: PublicationGroupId,
        bindings: &[CatalogViewBinding],
    ) -> Result<(), RuntimeError> {
        self.admission
            .create_catalog_views(
                group_id,
                bindings,
                self.fence.owner_generation,
                self.fence.catalog_revision,
            )
            .await?;
        Ok(())
    }

    pub fn status_for(&self, group_id: PublicationGroupId) -> Result<RuntimeStatus, RuntimeError> {
        let status = self
            .admission
            .group_status(group_id)
            .ok_or(RuntimeError::Corrupt)?;
        let (computed_upper, quarantine, dropped) = match (self.views.get(&group_id), status) {
            (Some(group), GroupStatus::Active) => (
                group
                    .views
                    .values()
                    .map(|view| view.engine.epoch())
                    .min()
                    .ok_or(RuntimeError::Corrupt)?,
                None,
                false,
            ),
            (Some(_), GroupStatus::Quarantined(quarantine)) => (
                self.admission
                    .group_published_upper(group_id)
                    .unwrap_or(Epoch(0)),
                Some(quarantine),
                false,
            ),
            (None, GroupStatus::Dropped { .. }) => (
                self.admission
                    .group_published_upper(group_id)
                    .unwrap_or(Epoch(0)),
                None,
                true,
            ),
            (Some(_), GroupStatus::Dropped { .. }) => (
                self.admission
                    .group_published_upper(group_id)
                    .unwrap_or(Epoch(0)),
                None,
                true,
            ),
            _ => return Err(RuntimeError::IncompatiblePlan),
        };
        let published_upper = self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0));
        Ok(RuntimeStatus {
            accepted_upper: self.admission.input_head(),
            computed_upper: if quarantine.is_some() {
                published_upper
            } else {
                computed_upper
            },
            published_upper,
            owner_generation: self.fence.owner_generation,
            quarantine,
            dropped,
        })
    }

    pub async fn register_generation(
        &mut self,
        client: rock_meta::ClientId,
        generation: rock_meta::ClientGeneration,
    ) -> Result<(), RuntimeError> {
        self.ensure_healthy()?;
        self.admission
            .register_generation(client, generation)
            .await?;
        Ok(())
    }

    /// Bind the single source in this profile to its durable upstream identity.
    pub async fn register_source_generation(
        &mut self,
        source: rock_meta::ClientId,
        generation: rock_meta::ClientGeneration,
        local_writer: rock_meta::ClientId,
    ) -> Result<(), RuntimeError> {
        self.ensure_healthy()?;
        if self
            .admission
            .has_registered_client_other_than(source, local_writer)
        {
            return Err(rock_meta::DurableError::SourceIdentityMismatch.into());
        }
        self.register_generation(source, generation).await
    }

    pub fn current_results(&self) -> Result<Vec<(Row, i64)>, RuntimeError> {
        self.current_results_for(self.default_group)
    }

    pub fn current_results_for(
        &self,
        group_id: PublicationGroupId,
    ) -> Result<Vec<(Row, i64)>, RuntimeError> {
        let view_id = self.singleton_view_id(group_id)?;
        self.current_results_for_view(group_id, view_id)
    }

    pub fn current_results_for_view(
        &self,
        group_id: PublicationGroupId,
        view_id: ViewId,
    ) -> Result<Vec<(Row, i64)>, RuntimeError> {
        self.ensure_healthy()?;
        self.ensure_group_active(group_id)?;
        self.views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?
            .views
            .get(&view_id)
            .ok_or(RuntimeError::IncompatiblePlan)?
            .engine
            .current_results()
            .map_err(Into::into)
    }

    pub fn last_apply_work(&self) -> usize {
        self.views
            .get(&self.default_group)
            .and_then(|group| group.views.values().next())
            .map_or(0, |view| view.engine.last_work())
    }

    pub fn last_apply_work_for_group(
        &self,
        group_id: PublicationGroupId,
    ) -> Result<usize, RuntimeError> {
        self.views.get(&group_id).map_or(Ok(0), |group| {
            group.views.values().try_fold(0usize, |work, view| {
                work.checked_add(view.engine.last_work())
                    .ok_or(RuntimeError::ResourceLimit)
            })
        })
    }

    /// Retire one publication group while preserving its published snapshots.
    pub async fn drop_publication_group(
        &mut self,
        group_id: PublicationGroupId,
    ) -> Result<(), RuntimeError> {
        self.ensure_healthy()?;
        let expected_parent = self
            .admission
            .group_publications(group_id)
            .last()
            .map(|publication| publication.id);
        let result = self
            .admission
            .drop_publication_group(
                group_id,
                self.fence.owner_generation,
                self.fence.catalog_revision,
                expected_parent,
            )
            .await;
        if matches!(&result, Err(DurableError::OutcomeUnknown)) {
            self.poisoned = true;
        }
        result?;
        self.fence = self.admission.fence();
        self.views.remove(&group_id);
        Ok(())
    }

    /// Persist the input once, then apply it to every active publication group.
    pub async fn accept(&mut self, input: InputTransaction) -> Result<AcceptResult, RuntimeError> {
        self.accept_inner(input, None).await
    }

    /// Admit one complete source transaction using its ordered source position.
    pub async fn accept_source_transaction(
        &mut self,
        source_transaction: SourceTransactionIdentity,
        schemas: Vec<RelationSchema>,
        changes: Vec<rock_meta::PkChange>,
    ) -> Result<AcceptResult, RuntimeError> {
        self.accept_inner(
            InputTransaction {
                identity: InputIdentity {
                    client: source_transaction.source,
                    generation: source_transaction.incarnation,
                    sequence: Sequence(0),
                },
                fence: self.fence,
                schemas,
                changes,
                source_transaction: Some(source_transaction),
            },
            Some(source_transaction),
        )
        .await
    }

    async fn accept_inner(
        &mut self,
        input: InputTransaction,
        source_transaction: Option<SourceTransactionIdentity>,
    ) -> Result<AcceptResult, RuntimeError> {
        self.ensure_healthy()?;
        if source_transaction != input.source_transaction {
            return Err(RuntimeError::Metadata(Box::new(
                if source_transaction.is_some() {
                    DurableError::SourceIdentityMismatch
                } else {
                    DurableError::SourceIdentityRequiresOrderedAdmission
                },
            )));
        }
        let replay = match source_transaction {
            Some(_) => self.admission.check_source_replay(&input).await?,
            None => self.admission.check_replay(&input)?,
        };
        if let Some(receipt) = replay {
            return self.accept_replay(receipt);
        }
        validate_input_domain(&input, &self.input_schemas)?;
        let mut active = Vec::new();
        active
            .try_reserve_exact(self.views.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        for &group_id in self.views.keys() {
            if matches!(
                self.admission.group_status(group_id),
                Some(GroupStatus::Active)
            ) {
                active.push(group_id);
            }
        }
        for group_id in &active {
            let group = self.views.get(group_id).ok_or(RuntimeError::Corrupt)?;
            let published = self
                .admission
                .group_published_upper(*group_id)
                .unwrap_or(Epoch(0));
            if group
                .views
                .values()
                .any(|view| view.engine.epoch() != published)
                || published != self.admission.input_head()
            {
                return Err(RuntimeError::Backpressured);
            }
        }
        let mut changes = BTreeMap::new();
        let mut batches = Vec::new();
        for group_id in &active {
            let group = self.views.get(group_id).ok_or(RuntimeError::Corrupt)?;
            let mut member_changes = BTreeMap::new();
            for (&view_id, view) in &group.views {
                member_changes.insert(
                    view_id,
                    shared_source_changes(
                        &mut batches,
                        &input,
                        &self.input_schemas,
                        view.sources,
                        view.engine_limits.input_rows,
                    ),
                );
            }
            changes.insert(*group_id, member_changes);
        }
        let accepted = match source_transaction {
            Some(source_transaction) => {
                self.admission
                    .accept_source_with_receipt(
                        source_transaction,
                        input.fence,
                        input.schemas,
                        input.changes,
                    )
                    .await
            }
            None => self.admission.accept_with_receipt(input).await,
        };
        let DurableInputReceipt {
            identity,
            digest,
            outcome,
        } = match accepted {
            Ok(receipt) => receipt,
            Err(error) => {
                // A cap rejection is pre-CAS; keep the last certified cut readable unless admission state is uncertain.
                if !matches!(&error, DurableError::ResourceLimit) || self.admission.is_poisoned() {
                    self.poisoned = true;
                }
                return Err(RuntimeError::Metadata(Box::new(error)));
            }
        };
        let Outcome::Accepted { position } = outcome else {
            return Ok(AcceptResult::Rejected(outcome));
        };
        let token = WriteToken {
            scope: self.scope,
            identity,
            position,
            digest,
        };
        let accepted_at = Instant::now();
        for group_id in &active {
            let group = self.views.get_mut(group_id).ok_or(RuntimeError::Corrupt)?;
            debug_assert!(group.pending_accepted_at.is_none());
            group.pending_accepted_at = Some(accepted_at);
        }
        for group_id in active {
            let member_changes = changes.remove(&group_id).ok_or(RuntimeError::Corrupt)?;
            let mut failed = None;
            {
                let group = self.views.get_mut(&group_id).ok_or(RuntimeError::Corrupt)?;
                for (&view_id, view) in &mut group.views {
                    let result = match member_changes.get(&view_id).ok_or(RuntimeError::Corrupt)? {
                        Err(error) => Err(error.clone()),
                        Ok(index) => {
                            let Some(batch) =
                                batches.get(*index).and_then(|entry| entry.rows.as_ref())
                            else {
                                self.poisoned = true;
                                return Err(RuntimeError::Corrupt);
                            };
                            view.apply(position, batch)
                        }
                    };
                    if let Err(error) = result {
                        failed = Some(error);
                        break;
                    }
                }
            }
            for index in member_changes
                .values()
                .filter_map(|result| result.as_ref().ok())
            {
                if release_source_batch(&mut batches, *index).is_err() {
                    self.poisoned = true;
                    return Err(RuntimeError::Corrupt);
                }
            }
            if let Some(error) = failed {
                let Some(code) = quarantine_code(&error) else {
                    self.poisoned = true;
                    return Err(RuntimeError::AcceptedButUncomputed(Box::new((
                        token, error,
                    ))));
                };
                let parent = self
                    .admission
                    .group_publications(group_id)
                    .last()
                    .map(|publication| publication.id);
                let plan_revision = self
                    .views
                    .get(&group_id)
                    .ok_or(RuntimeError::Corrupt)?
                    .plan_revision;
                if let Err(metadata_error) = self
                    .admission
                    .quarantine_group(
                        group_id,
                        self.fence.owner_generation,
                        parent,
                        plan_revision,
                        position,
                        code,
                        quarantine_digest(&error),
                    )
                    .await
                {
                    self.poisoned = true;
                    let _ = metadata_error;
                    return Err(RuntimeError::AcceptedButUncomputed(Box::new((
                        token, error,
                    ))));
                }
            }
        }
        Ok(AcceptResult::Accepted(token))
    }

    fn accept_replay(
        &mut self,
        receipt: DurableInputReceipt,
    ) -> Result<AcceptResult, RuntimeError> {
        let Outcome::Accepted { position } = receipt.outcome else {
            return Ok(AcceptResult::Rejected(receipt.outcome));
        };
        let token = WriteToken {
            scope: self.scope,
            identity: receipt.identity,
            position,
            digest: receipt.digest,
        };
        if position < self.admission.input_head() {
            Ok(AcceptResult::Accepted(token))
        } else {
            self.poisoned = true;
            Err(RuntimeError::AcceptedButUncomputed(Box::new((
                token,
                EngineError::WrongEpoch,
            ))))
        }
    }

    /// Make the default group's computed interval visible through the root.
    pub async fn publish_pending(&mut self) -> Result<Option<Publication>, RuntimeError> {
        self.publish_group_pending(self.default_group).await
    }

    pub async fn publish_group_pending(
        &mut self,
        group_id: PublicationGroupId,
    ) -> Result<Option<Publication>, RuntimeError> {
        self.ensure_healthy()?;
        self.ensure_group_active(group_id)?;
        let group = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let published = self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0));
        if group
            .views
            .values()
            .all(|view| view.engine.epoch() == published)
        {
            return Ok(None);
        }
        let computed = group
            .views
            .values()
            .map(|view| view.engine.epoch())
            .min()
            .ok_or(RuntimeError::Corrupt)?;
        if published.checked_next() != Some(computed)
            || group
                .views
                .values()
                .any(|view| view.engine.epoch() != computed)
            || self.admission.input_head() != computed
        {
            return Err(RuntimeError::Backpressured);
        }
        self.stage_and_publish(group_id, computed).await.map(Some)
    }

    pub async fn wait_for_publication(
        &mut self,
        token: WriteToken,
    ) -> Result<PinnedResult, RuntimeError> {
        self.wait_for_group_publication(self.default_group, token)
            .await
    }

    pub async fn wait_for_group_publication(
        &mut self,
        group_id: PublicationGroupId,
        token: WriteToken,
    ) -> Result<PinnedResult, RuntimeError> {
        let view_id = self.singleton_view_id(group_id)?;
        self.wait_for_view_publication(group_id, view_id, token)
            .await
    }

    pub async fn wait_for_view_publication(
        &mut self,
        group_id: PublicationGroupId,
        view_id: ViewId,
        token: WriteToken,
    ) -> Result<PinnedResult, RuntimeError> {
        self.ensure_healthy()?;
        self.validate_write_token(token)?;
        if matches!(
            self.admission.group_status(group_id),
            Some(GroupStatus::Dropped { .. })
        ) {
            return Err(RuntimeError::ViewDropped);
        }
        self.views
            .get(&group_id)
            .and_then(|group| group.views.get(&view_id))
            .ok_or_else(|| {
                if matches!(
                    self.admission.group_status(group_id),
                    Some(GroupStatus::Dropped { .. })
                ) {
                    RuntimeError::ViewDropped
                } else {
                    RuntimeError::IncompatiblePlan
                }
            })?;
        let requested = token
            .position
            .checked_next()
            .ok_or(RuntimeError::ResourceLimit)?;
        let published = self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0));
        if published >= requested {
            return self.pin_view_cut(group_id, view_id, requested);
        }
        if let Some(GroupStatus::Quarantined(quarantine)) = self.admission.group_status(group_id) {
            return Err(RuntimeError::ViewQuarantined {
                published_upper: published,
                quarantine,
            });
        }
        if self.status_for(group_id)?.computed_upper < requested {
            return Err(RuntimeError::Backpressured);
        }
        self.publish_group_pending(group_id).await?;
        if self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0))
            < requested
        {
            return Err(RuntimeError::Backpressured);
        }
        self.pin_view_cut(group_id, view_id, requested)
    }

    /// Check a client-supplied token against its retained durable acceptance receipt.
    pub fn validate_write_token(&self, token: WriteToken) -> Result<(), RuntimeError> {
        if token.scope != self.scope {
            return Err(RuntimeError::WrongToken);
        }
        let receipt = match self.admission.lookup_receipt(token.identity) {
            Ok(Some(receipt)) => receipt,
            Ok(None)
            | Err(DurableError::Admission(
                rock_meta::Error::UnknownClient | rock_meta::Error::UnknownGeneration,
            )) => return Err(RuntimeError::WrongToken),
            Err(error) => return Err(RuntimeError::Metadata(Box::new(error))),
        };
        if receipt.digest != token.digest
            || receipt.outcome
                != (Outcome::Accepted {
                    position: token.position,
                })
        {
            return Err(RuntimeError::WrongToken);
        }
        Ok(())
    }

    /// Create a read handle that resolves each query from the current durable root.
    pub fn reader_for_view(
        &self,
        group_id: PublicationGroupId,
        view_id: ViewId,
    ) -> Result<DurableViewReader, RuntimeError> {
        let group = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let view = group
            .views
            .get(&view_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let mut member_ids = Vec::new();
        member_ids
            .try_reserve_exact(group.views.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        member_ids.extend(group.views.keys().copied());
        Ok(DurableViewReader {
            store: self.serving_store.clone(),
            root_path: self.root_path.clone(),
            scope: self.scope,
            owner_generation: self.fence.owner_generation,
            catalog_revision: self.fence.catalog_revision,
            durable_limits: self.durable_limits,
            db: group.db.clone(),
            group_id,
            view_id,
            member_ids,
            group_plan_digest: group.plan_digest,
            group_schema_digest: group.schema_digest,
            group_plan_revision: group.plan_revision,
            group_schema_revision: group.schema_revision,
            view_plan_digest: view.plan_digest,
            view_schema_digest: view.schema_digest,
            max_record_bytes: self.limits.max_snapshot_bytes,
            max_group_members: self.max_group_members,
            max_state_bytes: view.engine_limits.bytes,
            max_rows: view.engine_limits.output_rows,
        })
    }

    /// Select the current cut and protect it in the durable metadata root.
    pub async fn pin_view_latest_durably(
        &mut self,
        group_id: PublicationGroupId,
        view_id: ViewId,
        pin_id: ReadPinId,
    ) -> Result<(PinnedResult, Epoch), RuntimeError> {
        self.ensure_healthy()?;
        let reader = self.reader_for_view(group_id, view_id)?;
        let (snapshot, publication_id) = match self
            .admission
            .pin_latest_publication_group(group_id, pin_id)
            .await
        {
            Ok(value) => value,
            Err(error) => {
                if matches!(&error, DurableError::OutcomeUnknown) {
                    self.poisoned = true;
                }
                return Err(error.into());
            }
        };
        let Some(upper) = snapshot
            .publications
            .iter()
            .find(|publication| publication.id == publication_id)
            .map(|publication| publication.upper)
        else {
            if self
                .admission
                .release_read_pin(pin_id, self.fence.owner_generation)
                .await
                .is_err()
            {
                self.poisoned = true;
                return Err(DurableError::OutcomeUnknown.into());
            }
            return Err(RuntimeError::Corrupt);
        };
        match reader.pin_snapshot(snapshot, Some(upper)) {
            Ok(pinned) => Ok((pinned, upper)),
            Err(error) => {
                if self
                    .admission
                    .release_read_pin(pin_id, self.fence.owner_generation)
                    .await
                    .is_err()
                {
                    self.poisoned = true;
                    return Err(DurableError::OutcomeUnknown.into());
                }
                Err(error)
            }
        }
    }

    pub async fn release_read_pin(&mut self, pin_id: ReadPinId) -> Result<(), RuntimeError> {
        self.admission
            .release_read_pin(pin_id, self.fence.owner_generation)
            .await?;
        Ok(())
    }

    /// Pin one exact published interval boundary in the default group.
    pub fn pin_cut(&self, upper: Epoch) -> Result<PinnedResult, RuntimeError> {
        self.pin_group_cut(self.default_group, upper)
    }

    pub fn pin_group_cut(
        &self,
        group_id: PublicationGroupId,
        upper: Epoch,
    ) -> Result<PinnedResult, RuntimeError> {
        let view_id = self.singleton_view_id(group_id)?;
        self.pin_view_cut(group_id, view_id, upper)
    }

    pub fn pin_view_cut(
        &self,
        group_id: PublicationGroupId,
        view_id: ViewId,
        upper: Epoch,
    ) -> Result<PinnedResult, RuntimeError> {
        self.ensure_healthy()?;
        if matches!(
            self.admission.group_status(group_id),
            Some(GroupStatus::Dropped { .. })
        ) {
            return Err(RuntimeError::ViewDropped);
        }
        let group = self.views.get(&group_id).ok_or_else(|| {
            if matches!(
                self.admission.group_status(group_id),
                Some(GroupStatus::Dropped { .. })
            ) {
                RuntimeError::ViewDropped
            } else {
                RuntimeError::IncompatiblePlan
            }
        })?;
        let view = group
            .views
            .get(&view_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let publications = self.admission.group_publications(group_id);
        let (index, publication) = publications
            .iter()
            .enumerate()
            .find(|(_, publication)| publication.upper == upper)
            .ok_or(RuntimeError::WrongToken)?;
        self.check_publication_identity(group_id, publication)?;
        let publication_count = index.checked_add(1).ok_or(RuntimeError::ResourceLimit)?;
        let mut pinned_publications = Vec::new();
        pinned_publications
            .try_reserve_exact(publication_count)
            .map_err(|_| RuntimeError::ResourceLimit)?;
        pinned_publications.extend(publications[..=index].iter().cloned());
        let mut member_ids = Vec::new();
        member_ids
            .try_reserve_exact(group.views.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        member_ids.extend(group.views.keys().copied());
        Ok(PinnedResult {
            db: group.db.clone(),
            selected_root_revision: self.admission.revision(),
            publication: publication.clone(),
            publications: pinned_publications,
            view_id,
            member_ids,
            group_plan_digest: group.plan_digest,
            view_schema_digest: view.schema_digest,
            max_record_bytes: self.limits.max_snapshot_bytes,
            max_group_members: self.max_group_members,
            max_state_bytes: view.engine_limits.bytes,
            max_rows: view.engine_limits.output_rows,
        })
    }

    fn singleton_view_id(&self, group_id: PublicationGroupId) -> Result<ViewId, RuntimeError> {
        if matches!(
            self.admission.group_status(group_id),
            Some(GroupStatus::Dropped { .. })
        ) {
            return Err(RuntimeError::ViewDropped);
        }
        let group = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        if group.views.len() != 1 {
            return Err(RuntimeError::IncompatiblePlan);
        }
        group
            .views
            .keys()
            .next()
            .copied()
            .ok_or(RuntimeError::Corrupt)
    }

    async fn recover(&mut self, accepted: &[rock_meta::AcceptedInput]) -> Result<(), RuntimeError> {
        let mut groups = Vec::new();
        groups
            .try_reserve_exact(self.views.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        groups.extend(self.views.keys().copied());
        for group_id in groups {
            self.recover_group(group_id, accepted).await?;
        }
        Ok(())
    }

    async fn can_read_group(
        &self,
        group_id: PublicationGroupId,
        published: Epoch,
    ) -> Result<bool, RuntimeError> {
        let group = self.views.get(&group_id).ok_or(RuntimeError::Corrupt)?;
        for view_id in group.views.keys().copied() {
            let pin = self.pin_view_cut(group_id, view_id, published)?;
            match pin.read().await {
                Ok(_) => {}
                // v11 retains every input. Verify oversized legacy prefixes by replay
                // through the committed head, never the failing epoch.
                Err(RuntimeError::ResourceLimit) => return Ok(false),
                Err(error) => return Err(error),
            }
        }
        Ok(true)
    }

    async fn recover_group(
        &mut self,
        group_id: PublicationGroupId,
        accepted: &[rock_meta::AcceptedInput],
    ) -> Result<(), RuntimeError> {
        let status = self
            .admission
            .group_status(group_id)
            .ok_or(RuntimeError::Corrupt)?;
        let persisted_quarantine = match status {
            GroupStatus::Active => None,
            GroupStatus::Quarantined(quarantine) => Some(quarantine),
            GroupStatus::Dropped { .. } => return Err(RuntimeError::ViewDropped),
        };
        // INV-01: genesis is Q(empty), verifiable even after replay history expires.
        if let Some(genesis) = self.admission.group_publications(group_id).first() {
            if genesis.upper != Epoch(0) {
                return Err(RuntimeError::Corrupt);
            }
            self.verify_snapshot(group_id, genesis).await?;
        } else if persisted_quarantine.is_some() {
            return Err(RuntimeError::Corrupt);
        } else {
            self.stage_and_publish(group_id, Epoch(0)).await?;
        }
        let backfill = persisted_quarantine.is_some_and(|quarantine| {
            quarantine.replay_state == rock_meta::ReplayState::BackfillRequired
        });
        if let Some(quarantine) = persisted_quarantine {
            let published = self
                .admission
                .group_published_upper(group_id)
                .ok_or(RuntimeError::Corrupt)?;
            if quarantine.failed_epoch < published
                || quarantine.failed_epoch >= self.admission.input_head()
            {
                return Err(RuntimeError::Corrupt);
            }
            if backfill && self.can_read_group(group_id, published).await? {
                return Ok(());
            }
        }

        for accepted_input in accepted {
            let published = self
                .admission
                .group_published_upper(group_id)
                .unwrap_or(Epoch(0));
            if persisted_quarantine.is_some() && accepted_input.position >= published {
                break;
            }
            let computed = self
                .views
                .get(&group_id)
                .and_then(|group| group.views.values().map(|view| view.engine.epoch()).min())
                .ok_or(RuntimeError::Corrupt)?;
            if accepted_input.position != computed
                || self.views[&group_id]
                    .views
                    .values()
                    .any(|view| view.engine.epoch() != computed)
            {
                return Err(RuntimeError::Corrupt);
            }
            if let Err(error) =
                self.apply_input(group_id, accepted_input.position, &accepted_input.input)
            {
                if accepted_input.position < published {
                    return Err(RuntimeError::Engine(Box::new(error)));
                }
                let Some(code) = quarantine_code(&error) else {
                    return Err(RuntimeError::Engine(Box::new(error)));
                };
                let parent = self
                    .admission
                    .group_publications(group_id)
                    .last()
                    .map(|publication| publication.id);
                self.admission
                    .quarantine_group(
                        group_id,
                        self.fence.owner_generation,
                        parent,
                        self.views
                            .get(&group_id)
                            .ok_or(RuntimeError::Corrupt)?
                            .plan_revision,
                        accepted_input.position,
                        code,
                        quarantine_digest(&error),
                    )
                    .await?;
                break;
            }
            let group = self.views.get(&group_id).ok_or(RuntimeError::Corrupt)?;
            let upper = group
                .views
                .values()
                .map(|view| view.engine.epoch())
                .min()
                .ok_or(RuntimeError::Corrupt)?;
            if group
                .views
                .values()
                .any(|view| view.engine.epoch() != upper)
            {
                return Err(RuntimeError::Corrupt);
            }
            if let Some(publication) = self
                .admission
                .group_publications(group_id)
                .iter()
                .find(|publication| publication.upper == upper)
            {
                self.verify_snapshot(group_id, publication).await?;
                if group.exceeds_result_limits() {
                    self.views
                        .get_mut(&group_id)
                        .ok_or(RuntimeError::Corrupt)?
                        .oversized_prefix = true;
                }
            } else if upper <= published {
                return Err(RuntimeError::Corrupt);
            } else {
                match self.stage_and_publish(group_id, upper).await {
                    Ok(_) => {}
                    Err(RuntimeError::ViewQuarantined { .. }) => break,
                    Err(error) => return Err(error),
                }
            }
        }
        let published = self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0));
        if backfill {
            let group = self.views.get(&group_id).ok_or(RuntimeError::Corrupt)?;
            if group
                .views
                .values()
                .any(|view| view.engine.epoch() != published)
            {
                return Err(RuntimeError::Corrupt);
            }
            if !group.oversized_prefix {
                return Err(RuntimeError::ResourceLimit);
            }
        }
        match self.admission.group_status(group_id) {
            Some(GroupStatus::Active)
                if self.views[&group_id]
                    .views
                    .values()
                    .all(|view| view.engine.epoch() == self.admission.input_head())
                    && published == self.admission.input_head() =>
            {
                Ok(())
            }
            Some(GroupStatus::Quarantined(quarantine))
                if quarantine.failed_epoch >= published
                    && quarantine.failed_epoch < self.admission.input_head() =>
            {
                Ok(())
            }
            Some(GroupStatus::Dropped { .. }) => Err(RuntimeError::ViewDropped),
            _ => Err(RuntimeError::Corrupt),
        }
    }

    async fn stage_and_publish(
        &mut self,
        group_id: PublicationGroupId,
        upper: Epoch,
    ) -> Result<Publication, RuntimeError> {
        let publication = match self.stage_snapshot(group_id, upper).await {
            Ok(publication) => publication,
            Err(error) if is_publication_resource_limit(&error) && upper != Epoch(0) => {
                self.quarantine_publication_resource_limit(group_id, upper)
                    .await?;
                unreachable!("quarantine_publication_resource_limit must return an error")
            }
            Err(error) => return Err(error),
        };
        let publication = self
            .admission
            .publish_group_cut(
                group_id,
                &self.views[&group_id].db,
                publication.parent,
                publication,
            )
            .await
            .map_err(RuntimeError::from)?;
        if self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0))
            == self.admission.input_head()
            && let Some(group) = self.views.get_mut(&group_id)
            && let Some(accepted_at) = group.pending_accepted_at.take()
        {
            let elapsed = accepted_at.elapsed().as_micros();
            group.last_accept_to_publish_micros = Some(u64::try_from(elapsed).unwrap_or(u64::MAX));
        }
        Ok(publication)
    }

    async fn quarantine_publication_resource_limit(
        &mut self,
        group_id: PublicationGroupId,
        upper: Epoch,
    ) -> Result<(), RuntimeError> {
        let failed_epoch = Epoch(upper.0.checked_sub(1).ok_or(RuntimeError::Corrupt)?);
        let parent = self
            .admission
            .group_publications(group_id)
            .last()
            .map(|publication| publication.id);
        let plan_revision = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::Corrupt)?
            .plan_revision;
        let published_upper = self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0));
        if let Err(error) = self
            .admission
            .quarantine_group(
                group_id,
                self.fence.owner_generation,
                parent,
                plan_revision,
                failed_epoch,
                QuarantineCode::ResourceLimit,
                quarantine_digest(&EngineError::OutputLimit),
            )
            .await
        {
            self.poisoned = true;
            return Err(RuntimeError::Metadata(Box::new(error)));
        }
        let Some(GroupStatus::Quarantined(quarantine)) = self.admission.group_status(group_id)
        else {
            return Err(RuntimeError::Corrupt);
        };
        Err(RuntimeError::ViewQuarantined {
            published_upper,
            quarantine,
        })
    }

    async fn stage_snapshot(
        &mut self,
        group_id: PublicationGroupId,
        upper: Epoch,
    ) -> Result<Publication, RuntimeError> {
        self.ensure_group_active(group_id)?;
        let group = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        #[cfg(test)]
        let (bytes, metrics) = {
            let mut result: Option<StageSerialization> = None;
            let allocation = allocation_counter::measure(|| {
                result = Some(stage_group_record(
                    group,
                    self.limits.max_snapshot_bytes,
                    self.max_group_members,
                ));
            });
            let (bytes, materialized_rows, materialized_bytes) =
                result.ok_or(RuntimeError::Corrupt)??;
            let metrics = StageMetrics {
                materialized_rows,
                materialized_bytes,
                serialized_bytes: bytes.len(),
                hashed_bytes: bytes.len(),
                allocation_count: allocation.count_total,
                allocated_bytes: allocation.bytes_total,
                peak_allocation_bytes: allocation.bytes_max,
            };
            (bytes, metrics)
        };
        #[cfg(not(test))]
        let bytes = stage_group_record(
            group,
            self.limits.max_snapshot_bytes,
            self.max_group_members,
        )?
        .0;
        let plan_digest = group.plan_digest;
        let schema_digest = group.schema_digest;
        let plan_revision = group.plan_revision;
        let schema_revision = group.schema_revision;
        let snapshot_digest: [u8; 32] = Sha256::digest(&bytes).into();
        let parent = self
            .admission
            .group_publications(group_id)
            .last()
            .map(|publication| publication.id);
        let mut publication = Publication {
            id: publication_id_for_group(
                self.scope,
                group_id,
                self.fence.owner_generation,
                upper,
                parent,
                plan_digest,
                schema_digest,
                snapshot_digest,
            ),
            parent,
            upper,
            owner_generation: self.fence.owner_generation,
            staging_owner_generation: self.fence.owner_generation,
            plan_revision,
            plan_digest,
            schema_revision,
            schema_digest,
            snapshot_key: snapshot_key_for_group(
                self.scope,
                group_id,
                self.fence.owner_generation,
                upper,
                plan_digest,
                schema_digest,
                snapshot_digest,
            ),
            snapshot_bytes: bytes.len(),
            snapshot_digest,
        };
        let (key, staging_owner_generation) = self
            .admission
            .reserve_group_publication(group_id, &publication)
            .await?;
        publication.snapshot_key = key;
        publication.staging_owner_generation = staging_owner_generation;
        publication.id = publication_id_for_group(
            self.scope,
            group_id,
            publication.owner_generation,
            publication.upper,
            publication.parent,
            publication.plan_digest,
            publication.schema_digest,
            publication.snapshot_digest,
        );
        let existing = group.db.get(publication.snapshot_key.as_str()).await?;
        if existing.as_ref().is_some_and(|stored| stored != &bytes) {
            return Err(RuntimeError::Corrupt);
        }
        // INV-06/07: reconcile pending bytes before quarantining an unreadable prefix.
        if group.oversized_prefix || group.exceeds_result_limits() {
            return Err(RuntimeError::ResourceLimit);
        }
        if existing.is_none() {
            let batch = snapshot_write_batch(publication.snapshot_key.as_str(), bytes);
            group.db.write(batch).await?.await_durable().await?;
        }
        #[cfg(test)]
        if group_id == self.default_group {
            self.last_stage_metrics = metrics;
        }
        Ok(publication)
    }

    fn apply_input(
        &mut self,
        group_id: PublicationGroupId,
        epoch: Epoch,
        input: &InputTransaction,
    ) -> Result<(), EngineError> {
        validate_input_domain(input, &self.input_schemas).map_err(|_| EngineError::WrongSource)?;
        let group = self
            .views
            .get_mut(&group_id)
            .ok_or(EngineError::WrongEpoch)?;
        for view in group.views.values_mut() {
            let batch = source_changes(
                input,
                &self.input_schemas,
                view.sources,
                view.engine_limits.input_rows,
            )?;
            view.apply(epoch, &batch)?;
        }
        Ok(())
    }

    async fn verify_snapshot(
        &self,
        group_id: PublicationGroupId,
        publication: &Publication,
    ) -> Result<(), RuntimeError> {
        self.check_publication_identity(group_id, publication)?;
        let group = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let record = read_result_record(
            &group.db,
            publication,
            group.plan_digest,
            self.limits.max_snapshot_bytes,
            self.max_group_members,
        )
        .await?;
        let mut member_ids = Vec::new();
        member_ids
            .try_reserve_exact(group.views.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        member_ids.extend(group.views.keys().copied());
        validate_group_record(&record, &member_ids)?;
        for (&view_id, view) in &group.views {
            let member_record = result_record_for_view(&record, &member_ids, view_id)?;
            let matches = match member_record {
                ResultRecord::Snapshot(snapshot) => {
                    snapshot.schema == view.schema
                        && snapshot.rows == self.result_rows(group_id, view_id)?
                }
                ResultRecord::Delta(delta) => {
                    let (expected_delta, _) = canonical_result_delta(
                        view.engine.output(),
                        view.engine_limits.output_rows,
                        view.engine_limits.bytes,
                    )?;
                    delta.schema == view.schema && delta.rows == expected_delta
                }
                ResultRecord::Group(_) => return Err(RuntimeError::Corrupt),
            };
            if !matches {
                return Err(RuntimeError::Corrupt);
            }
        }
        Ok(())
    }

    fn result_rows(
        &self,
        group_id: PublicationGroupId,
        view_id: ViewId,
    ) -> Result<Vec<(Row, i64)>, RuntimeError> {
        let view = self
            .views
            .get(&group_id)
            .and_then(|group| group.views.get(&view_id))
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let rows = view.engine.current_results()?;
        if rows.len() > view.engine_limits.output_rows {
            return Err(RuntimeError::ResourceLimit);
        }
        Ok(rows)
    }

    fn check_publication_identity(
        &self,
        group_id: PublicationGroupId,
        publication: &Publication,
    ) -> Result<(), RuntimeError> {
        let group = self
            .views
            .get(&group_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        validate_publication_identity(
            self.scope,
            group_id,
            group.plan_digest,
            group.schema_digest,
            group.plan_revision,
            group.schema_revision,
            self.limits.max_snapshot_bytes,
            publication,
        )
    }

    fn ensure_healthy(&self) -> Result<(), RuntimeError> {
        if self.poisoned {
            Err(RuntimeError::Backpressured)
        } else {
            Ok(())
        }
    }

    fn ensure_group_active(&self, group_id: PublicationGroupId) -> Result<(), RuntimeError> {
        let published_upper = self
            .admission
            .group_published_upper(group_id)
            .unwrap_or(Epoch(0));
        match self.admission.group_status(group_id) {
            Some(GroupStatus::Active) => Ok(()),
            Some(GroupStatus::Quarantined(quarantine)) => Err(RuntimeError::ViewQuarantined {
                published_upper,
                quarantine,
            }),
            Some(GroupStatus::Dropped { .. }) => Err(RuntimeError::ViewDropped),
            None => Err(RuntimeError::IncompatiblePlan),
        }
    }
}

fn group_scope(mut scope: Scope, group_id: PublicationGroupId) -> Scope {
    scope.stream = group_id.0;
    scope
}

fn quarantine_code(error: &EngineError) -> Option<QuarantineCode> {
    match error {
        EngineError::Overflow => Some(QuarantineCode::Overflow),
        EngineError::InvalidMultiplicity
        | EngineError::RepresentationCollision
        | EngineError::InvalidRow(_) => Some(QuarantineCode::Evaluation),
        EngineError::InputLimit
        | EngineError::StateLimit
        | EngineError::OutputLimit
        | EngineError::ByteLimit
        | EngineError::WorkLimit
        | EngineError::Allocation => Some(QuarantineCode::ResourceLimit),
        _ => None,
    }
}

fn is_publication_resource_limit(error: &RuntimeError) -> bool {
    matches!(error, RuntimeError::ResourceLimit)
        || matches!(
            error,
            RuntimeError::Metadata(error) if matches!(error.as_ref(), DurableError::ResourceLimit)
        )
}

fn quarantine_digest(error: &EngineError) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rockstream-derived-error-v1\0");
    let label: &[u8] = match error {
        EngineError::Overflow => b"overflow".as_slice(),
        EngineError::InputLimit => b"input-limit",
        EngineError::StateLimit => b"state-limit",
        EngineError::OutputLimit => b"output-limit",
        EngineError::ByteLimit => b"byte-limit",
        EngineError::WorkLimit => b"work-limit",
        EngineError::Allocation => b"allocation",
        EngineError::InvalidMultiplicity
        | EngineError::RepresentationCollision
        | EngineError::InvalidRow(_) => b"evaluation",
        _ => b"non-quarantine-error",
    };
    digest.update(label);
    digest.finalize().into()
}

fn snapshot_write_batch(key: &str, bytes: Vec<u8>) -> WriteBatch {
    let mut batch = WriteBatch::new();
    batch.put(key, bytes.as_slice());
    batch
}

fn stage_group_record(
    group: &RuntimeGroup<'_>,
    max_bytes: usize,
    max_group_members: usize,
) -> Result<(Vec<u8>, usize, usize), RuntimeError> {
    if group.views.len() > max_group_members {
        return Err(RuntimeError::ResourceLimit);
    }
    let mut members = Vec::new();
    members
        .try_reserve_exact(group.views.len())
        .map_err(|_| RuntimeError::ResourceLimit)?;
    let mut materialized_rows = 0usize;
    let mut materialized_bytes = 0usize;
    for (&view_id, view) in &group.views {
        let (rows, bytes) = canonical_result_delta(
            view.engine.output(),
            view.engine_limits.output_rows,
            view.engine_limits.bytes,
        )?;
        materialized_rows = materialized_rows
            .checked_add(rows.len())
            .ok_or(RuntimeError::ResourceLimit)?;
        materialized_bytes = materialized_bytes
            .checked_add(bytes)
            .filter(|bytes| *bytes <= max_bytes)
            .ok_or(RuntimeError::ResourceLimit)?;
        members.push((
            view_id,
            ResultRecord::Delta(rock_meta::ResultDelta {
                schema: view.schema.clone(),
                rows,
            }),
        ));
    }
    let record = if members.len() == 1 {
        members.pop().ok_or(RuntimeError::Corrupt)?.1
    } else {
        ResultRecord::Group(ResultGroupRecord { members })
    };
    let remaining = max_bytes
        .checked_sub(materialized_bytes)
        .ok_or(RuntimeError::ResourceLimit)?;
    let bytes = encode_result_record(&record, remaining, max_group_members).map_err(|error| {
        if matches!(error, DurableError::ResourceLimit) {
            RuntimeError::ResourceLimit
        } else {
            error.into()
        }
    })?;
    Ok((bytes, materialized_rows, materialized_bytes))
}

// shortcut: this is a logical per-view budget; revisit when physical ownership of aliases and dependencies is enforceable.
fn canonical_result_delta(
    rows: &[(Row, i64)],
    max_rows: usize,
    max_bytes: usize,
) -> Result<(Vec<(Row, i64)>, usize), RuntimeError> {
    if rows.len() > max_rows {
        return Err(RuntimeError::ResourceLimit);
    }
    let requested_bytes = rows
        .len()
        .checked_mul(size_of::<(Row, i64)>())
        .filter(|bytes| *bytes <= max_bytes)
        .ok_or(RuntimeError::ResourceLimit)?;
    let mut canonical = Vec::new();
    canonical
        .try_reserve_exact(rows.len())
        .map_err(|_| RuntimeError::ResourceLimit)?;
    let mut bytes = canonical
        .capacity()
        .checked_mul(size_of::<(Row, i64)>())
        .filter(|bytes| *bytes <= max_bytes && *bytes >= requested_bytes)
        .ok_or(RuntimeError::ResourceLimit)?;
    for (row, weight) in rows {
        let bytes_before_row = bytes;
        let next_bytes = bytes
            .checked_add(row.allocated_bytes().ok_or(RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
        if next_bytes > max_bytes {
            return Err(RuntimeError::ResourceLimit);
        }
        bytes = next_bytes;
        if *weight != 0 {
            let copied = row.try_clone().map_err(|_| RuntimeError::ResourceLimit)?;
            let copied_bytes = bytes_before_row
                .checked_add(
                    copied
                        .allocated_bytes()
                        .ok_or(RuntimeError::ResourceLimit)?,
                )
                .ok_or(RuntimeError::ResourceLimit)?;
            bytes = bytes.max(copied_bytes);
            if bytes > max_bytes {
                return Err(RuntimeError::ResourceLimit);
            }
            canonical.push((copied, *weight));
        }
    }
    // Projection can merge distinct aggregate groups, so normalize only this epoch's delta.
    canonical.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let mut write = 0usize;
    let mut read = 0usize;
    while read < canonical.len() {
        let first = read;
        let mut weight = 0i128;
        while read < canonical.len() && canonical[first].0 == canonical[read].0 {
            weight = weight
                .checked_add(i128::from(canonical[read].1))
                .ok_or(RuntimeError::Corrupt)?;
            read += 1;
        }
        if weight < i128::from(i64::MIN) || weight > i128::from(i64::MAX) {
            return Err(RuntimeError::Corrupt);
        }
        if weight != 0 {
            if write != first {
                canonical.swap(write, first);
            }
            canonical[write].1 = i64::try_from(weight).map_err(|_| RuntimeError::Corrupt)?;
            write += 1;
        }
    }
    canonical.truncate(write);
    let mut materialized_bytes = canonical
        .capacity()
        .checked_mul(size_of::<(Row, i64)>())
        .ok_or(RuntimeError::ResourceLimit)?;
    for (row, _) in &canonical {
        materialized_bytes = materialized_bytes
            .checked_add(row.allocated_bytes().ok_or(RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
    }
    Ok((canonical, materialized_bytes))
}

fn validate_group_record(
    record: &ResultRecord,
    expected_members: &[ViewId],
) -> Result<(), RuntimeError> {
    match record {
        ResultRecord::Group(group) => {
            if group.members.len() != expected_members.len()
                || group.members.iter().zip(expected_members).any(
                    |((view_id, member), expected)| {
                        view_id != expected || matches!(member, ResultRecord::Group(_))
                    },
                )
            {
                return Err(RuntimeError::Corrupt);
            }
        }
        ResultRecord::Snapshot(_) | ResultRecord::Delta(_) if expected_members.len() == 1 => {}
        ResultRecord::Snapshot(_) | ResultRecord::Delta(_) => return Err(RuntimeError::Corrupt),
    }
    Ok(())
}

fn result_record_for_view<'a>(
    record: &'a ResultRecord,
    expected_members: &[ViewId],
    view_id: ViewId,
) -> Result<&'a ResultRecord, RuntimeError> {
    validate_group_record(record, expected_members)?;
    match record {
        ResultRecord::Group(group) => group
            .members
            .iter()
            .find(|(member_id, _)| *member_id == view_id)
            .map(|(_, member)| member)
            .ok_or(RuntimeError::IncompatiblePlan),
        ResultRecord::Snapshot(_) | ResultRecord::Delta(_)
            if expected_members.first() == Some(&view_id) =>
        {
            Ok(record)
        }
        _ => Err(RuntimeError::IncompatiblePlan),
    }
}

fn take_group_member(
    record: ResultRecord,
    expected_members: &[ViewId],
    view_id: ViewId,
) -> Result<ResultRecord, RuntimeError> {
    validate_group_record(&record, expected_members)?;
    match record {
        ResultRecord::Group(group) => group
            .members
            .into_iter()
            .find_map(|(member_id, member)| (member_id == view_id).then_some(member))
            .ok_or(RuntimeError::IncompatiblePlan),
        record @ (ResultRecord::Snapshot(_) | ResultRecord::Delta(_))
            if expected_members.first() == Some(&view_id) =>
        {
            Ok(record)
        }
        _ => Err(RuntimeError::IncompatiblePlan),
    }
}

async fn read_result_record(
    db: &Db,
    publication: &Publication,
    plan_digest: [u8; 32],
    max_bytes: usize,
    max_group_members: usize,
) -> Result<ResultRecord, RuntimeError> {
    if publication.plan_digest != plan_digest {
        return Err(RuntimeError::IncompatiblePlan);
    }
    let bytes = db
        .get(publication.snapshot_key.as_str())
        .await?
        .ok_or(RuntimeError::Corrupt)?;
    if bytes.len() != publication.snapshot_bytes
        || bytes.len() > max_bytes
        || <[u8; 32]>::from(Sha256::digest(&bytes)) != publication.snapshot_digest
    {
        return Err(RuntimeError::Corrupt);
    }
    decode_result_record(&bytes, max_bytes, max_group_members).map_err(Into::into)
}

pub struct DurableViewReader {
    store: Arc<dyn ObjectStore>,
    root_path: Path,
    scope: Scope,
    owner_generation: u64,
    catalog_revision: u64,
    durable_limits: DurableLimits,
    db: Arc<Db>,
    group_id: PublicationGroupId,
    view_id: ViewId,
    member_ids: Vec<ViewId>,
    group_plan_digest: [u8; 32],
    group_schema_digest: [u8; 32],
    group_plan_revision: u64,
    group_schema_revision: u64,
    view_plan_digest: [u8; 32],
    view_schema_digest: [u8; 32],
    max_record_bytes: usize,
    max_group_members: usize,
    max_state_bytes: usize,
    max_rows: usize,
}

pub struct DurableCatalogReader {
    store: Arc<dyn ObjectStore>,
    root_path: Path,
    scope: Scope,
    durable_limits: DurableLimits,
}

impl DurableCatalogReader {
    /// Read the bounded durable catalog without taking the mutation runtime lock.
    pub async fn catalog_snapshot(&self) -> Result<rock_meta::CatalogSnapshot, RuntimeError> {
        Ok(DurableAdmission::read_catalog(
            self.store.clone(),
            self.root_path.clone(),
            self.scope,
            self.durable_limits,
        )
        .await?)
    }
}

impl DurableViewReader {
    /// Whether dropping the configured view cannot affect sibling group members.
    pub fn is_single_view_group(&self) -> bool {
        self.member_ids.len() == 1
    }

    /// Read the bounded durable catalog without taking the mutation runtime lock.
    pub async fn catalog_snapshot(&self) -> Result<rock_meta::CatalogSnapshot, RuntimeError> {
        DurableCatalogReader {
            store: self.store.clone(),
            root_path: self.root_path.clone(),
            scope: self.scope,
            durable_limits: self.durable_limits,
        }
        .catalog_snapshot()
        .await
    }

    /// Select the latest published result from one inline durable-root read.
    pub async fn pin_latest(&self) -> Result<PinnedResult, RuntimeError> {
        self.pin(None).await
    }

    /// Select one retained published boundary from one inline durable-root read.
    pub async fn pin_cut(&self, upper: Epoch) -> Result<PinnedResult, RuntimeError> {
        self.pin(Some(upper)).await
    }

    async fn pin(&self, requested_upper: Option<Epoch>) -> Result<PinnedResult, RuntimeError> {
        let snapshot = DurableAdmission::read_publication_group_snapshot(
            self.store.clone(),
            self.root_path.clone(),
            self.scope,
            self.durable_limits,
            self.group_id,
        )
        .await?
        .ok_or(RuntimeError::Corrupt)?;
        self.pin_snapshot(snapshot, requested_upper)
    }

    pub fn pin_snapshot(
        &self,
        snapshot: DurablePublicationGroupSnapshot,
        requested_upper: Option<Epoch>,
    ) -> Result<PinnedResult, RuntimeError> {
        if snapshot.fence.owner_generation != self.owner_generation
            || snapshot.fence.catalog_revision != self.catalog_revision
        {
            return Err(RuntimeError::Metadata(Box::new(DurableError::Fenced)));
        }
        if matches!(snapshot.plan.status, GroupStatus::Dropped { .. }) {
            return Err(RuntimeError::ViewDropped);
        }
        if snapshot.plan.members.len() != self.member_ids.len()
            || !snapshot
                .plan
                .members
                .keys()
                .copied()
                .eq(self.member_ids.iter().copied())
        {
            return Err(RuntimeError::IncompatiblePlan);
        }
        let member = snapshot
            .plan
            .members
            .get(&self.view_id)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        if member
            .plan_revision
            .is_some_and(|revision| revision != self.group_plan_revision)
            || member
                .schema_revision
                .is_some_and(|revision| revision != self.group_schema_revision)
            || member
                .plan_digest
                .is_some_and(|digest| digest != self.view_plan_digest)
            || member
                .schema_digest
                .is_some_and(|digest| digest != self.view_schema_digest)
        {
            return Err(RuntimeError::IncompatiblePlan);
        }
        let mut publications = snapshot.publications;
        let upper = requested_upper
            .or_else(|| publications.last().map(|publication| publication.upper))
            .ok_or(RuntimeError::WrongToken)?;
        let (index, publication) = publications
            .iter()
            .enumerate()
            .find(|(_, publication)| publication.upper == upper)
            .ok_or(RuntimeError::WrongToken)?;
        validate_publication_identity(
            self.scope,
            self.group_id,
            self.group_plan_digest,
            self.group_schema_digest,
            self.group_plan_revision,
            self.group_schema_revision,
            self.max_record_bytes,
            publication,
        )?;
        let publication = publications[index].clone();
        publications.truncate(index + 1);
        let mut member_ids = Vec::new();
        member_ids
            .try_reserve_exact(self.member_ids.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        member_ids.extend(self.member_ids.iter().copied());
        Ok(PinnedResult {
            db: self.db.clone(),
            selected_root_revision: snapshot.revision,
            publication,
            publications,
            view_id: self.view_id,
            member_ids,
            group_plan_digest: self.group_plan_digest,
            view_schema_digest: self.view_schema_digest,
            max_record_bytes: self.max_record_bytes,
            max_group_members: self.max_group_members,
            max_state_bytes: self.max_state_bytes,
            max_rows: self.max_rows,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_publication_identity(
    scope: Scope,
    group_id: PublicationGroupId,
    plan_digest: [u8; 32],
    schema_digest: [u8; 32],
    plan_revision: u64,
    schema_revision: u64,
    max_snapshot_bytes: usize,
    publication: &Publication,
) -> Result<(), RuntimeError> {
    if publication.plan_digest != plan_digest
        || publication.schema_digest != schema_digest
        || publication.plan_revision != plan_revision
        || publication.schema_revision != schema_revision
        || publication.snapshot_bytes > max_snapshot_bytes
        || publication.id
            != publication_id_for_group(
                scope,
                group_id,
                publication.owner_generation,
                publication.upper,
                publication.parent,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
        || publication.snapshot_key
            != snapshot_key_for_group(
                scope,
                group_id,
                publication.staging_owner_generation,
                publication.upper,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
    {
        return Err(RuntimeError::IncompatiblePlan);
    }
    Ok(())
}

pub struct PinnedResult {
    db: Arc<Db>,
    selected_root_revision: u64,
    publication: Publication,
    publications: Vec<Publication>,
    view_id: ViewId,
    member_ids: Vec<ViewId>,
    group_plan_digest: [u8; 32],
    view_schema_digest: [u8; 32],
    max_record_bytes: usize,
    max_group_members: usize,
    max_state_bytes: usize,
    max_rows: usize,
}

impl PinnedResult {
    pub fn selected_root_revision(&self) -> u64 {
        self.selected_root_revision
    }

    pub fn publication(&self) -> &Publication {
        &self.publication
    }

    pub async fn read(&self) -> Result<ResultSnapshot, RuntimeError> {
        if self.publications.last() != Some(&self.publication) {
            return Err(RuntimeError::Corrupt);
        }
        let mut rows = Vec::new();
        let mut schema = None;
        let mut parent = None;
        for (index, publication) in self.publications.iter().enumerate() {
            let upper = u64::try_from(index).map_err(|_| RuntimeError::ResourceLimit)?;
            if publication.upper != Epoch(upper) || publication.parent != parent {
                return Err(RuntimeError::Corrupt);
            }
            let record = read_result_record(
                &self.db,
                publication,
                self.group_plan_digest,
                self.max_record_bytes,
                self.max_group_members,
            )
            .await?;
            let member = take_group_member(record, &self.member_ids, self.view_id)?;
            let record_schema = match &member {
                ResultRecord::Snapshot(snapshot) => &snapshot.schema,
                ResultRecord::Delta(delta) => &delta.schema,
                ResultRecord::Group(_) => return Err(RuntimeError::Corrupt),
            };
            let empty = encode_result_snapshot(record_schema, &[], self.max_record_bytes)?;
            if <[u8; 32]>::from(Sha256::digest(empty)) != self.view_schema_digest {
                return Err(RuntimeError::IncompatiblePlan);
            }
            if schema
                .as_ref()
                .is_some_and(|previous| previous != record_schema)
            {
                return Err(RuntimeError::IncompatiblePlan);
            }
            schema = Some(record_schema.clone());
            match member {
                ResultRecord::Snapshot(snapshot) => {
                    validate_result_state(
                        &snapshot.rows,
                        snapshot.rows.capacity(),
                        self.max_rows,
                        self.max_state_bytes,
                    )?;
                    rows = snapshot.rows;
                }
                // The prior rows already passed this pin's limits.
                ResultRecord::Delta(delta) if delta.rows.is_empty() => {}
                ResultRecord::Delta(delta) => {
                    rows =
                        apply_result_delta(rows, delta.rows, self.max_rows, self.max_state_bytes)?;
                }
                ResultRecord::Group(_) => return Err(RuntimeError::Corrupt),
            }
            parent = Some(publication.id);
        }
        Ok(ResultSnapshot {
            schema: schema.ok_or(RuntimeError::Corrupt)?,
            rows,
        })
    }
}

fn validate_result_state(
    rows: &[(Row, i64)],
    row_capacity: usize,
    max_rows: usize,
    max_bytes: usize,
) -> Result<(), RuntimeError> {
    if rows.len() > max_rows {
        return Err(RuntimeError::ResourceLimit);
    }
    let mut bytes = row_capacity
        .checked_mul(size_of::<(Row, i64)>())
        .ok_or(RuntimeError::ResourceLimit)?;
    for (index, (row, weight)) in rows.iter().enumerate() {
        if *weight <= 0 || rows.get(index + 1).is_some_and(|(next, _)| row >= next) {
            return Err(RuntimeError::Corrupt);
        }
        bytes = bytes
            .checked_add(row.allocated_bytes().ok_or(RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
    }
    if bytes > max_bytes {
        return Err(RuntimeError::ResourceLimit);
    }
    Ok(())
}

fn apply_result_delta(
    current: WeightedRows,
    delta: WeightedRows,
    max_rows: usize,
    max_bytes: usize,
) -> Result<WeightedRows, RuntimeError> {
    // Determine the exact live cardinality before reserving. Spare slots can
    // otherwise consume the bytes needed by later rows of a fitting result.
    let mut count = 0usize;
    let mut backing = 0usize;
    merge_result_rows(&current, &delta, |(row, _), _| {
        count = count
            .checked_add(1)
            .filter(|n| *n <= max_rows)
            .ok_or(RuntimeError::ResourceLimit)?;
        backing = backing
            .checked_add(row.allocated_bytes().ok_or(RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
        Ok(())
    })?;
    let fits = |slots: usize| {
        slots
            .checked_mul(size_of::<(Row, i64)>())
            .and_then(|bytes| bytes.checked_add(backing))
            .is_some_and(|bytes| bytes <= max_bytes)
    };
    if !fits(count) {
        return Err(RuntimeError::ResourceLimit);
    }
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| RuntimeError::ResourceLimit)?;
    if !fits(rows.capacity()) {
        return Err(RuntimeError::ResourceLimit);
    }
    merge_result_rows(current, delta, |(row, _), weight| {
        assert!(rows.len() < count);
        rows.push((row, weight));
        Ok(())
    })?;
    assert_eq!(rows.len(), count);
    Ok(rows)
}

fn merge_result_rows<T: std::borrow::Borrow<(Row, i64)>>(
    current: impl IntoIterator<Item = T>,
    delta: impl IntoIterator<Item = T>,
    mut emit: impl FnMut(T, i64) -> Result<(), RuntimeError>,
) -> Result<(), RuntimeError> {
    let mut current = current.into_iter().peekable();
    let mut delta = delta.into_iter().peekable();
    while let (Some(old), Some(change)) = (current.peek(), delta.peek()) {
        let (old_row, old_weight) = old.borrow();
        let (change_row, change_weight) = change.borrow();
        match old_row.cmp(change_row) {
            Ordering::Less => {
                let weight = *old_weight;
                emit(current.next().ok_or(RuntimeError::Corrupt)?, weight)?;
            }
            Ordering::Greater => {
                let weight = *change_weight;
                if weight <= 0 {
                    return Err(RuntimeError::Corrupt);
                }
                emit(delta.next().ok_or(RuntimeError::Corrupt)?, weight)?;
            }
            Ordering::Equal => {
                let weight = old_weight
                    .checked_add(*change_weight)
                    .filter(|n| *n >= 0)
                    .ok_or(RuntimeError::Corrupt)?;
                let row = current.next().ok_or(RuntimeError::Corrupt)?;
                delta.next().ok_or(RuntimeError::Corrupt)?;
                if weight > 0 {
                    emit(row, weight)?;
                }
            }
        }
    }
    for row in current.chain(delta) {
        let weight = row.borrow().1;
        if weight <= 0 {
            return Err(RuntimeError::Corrupt);
        }
        emit(row, weight)?;
    }
    Ok(())
}

async fn open_fenced_db(
    path: String,
    store: Arc<dyn ObjectStore>,
    last_epoch: u64,
    max_attempts: usize,
    max_snapshot_bytes: usize,
) -> Result<(Db, u64), RuntimeError> {
    let retries =
        u32::try_from(max_attempts.saturating_sub(1)).map_err(|_| RuntimeError::ResourceLimit)?;
    let mut settings = Settings {
        l0_sst_size_bytes: max_snapshot_bytes,
        max_unflushed_bytes: max_snapshot_bytes
            .checked_mul(2)
            .ok_or(RuntimeError::ResourceLimit)?,
        l0_flush_parallelism: 1,
        object_store_max_retries: Some(retries),
        ..Settings::default()
    };
    if let Some(compactor) = &mut settings.compactor_options {
        compactor.max_concurrent_compactions = 1;
        compactor.object_store_max_retries = Some(retries);
        if let Some(worker) = &mut compactor.worker {
            worker.max_concurrent_compactions = 1;
            worker.max_fetch_tasks = 1;
            worker.bytes_to_fetch = max_snapshot_bytes;
            worker.max_subcompactions = 1;
            worker.max_sst_size = max_snapshot_bytes;
            worker.object_store_max_retries = Some(retries);
        }
    }
    for attempt in 0..max_attempts {
        let expected = last_epoch
            .checked_add(u64::try_from(attempt).map_err(|_| RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
        match Db::builder(path.clone(), store.clone())
            .with_epoch_claim(slatedb::config::EpochClaim::ExpectCurrent(expected))
            .with_settings(settings.clone())
            .with_db_cache_disabled()
            .build()
            .await
        {
            Ok(db) => {
                return Ok((
                    db,
                    expected.checked_add(1).ok_or(RuntimeError::ResourceLimit)?,
                ));
            }
            Err(error) if error.kind() == ErrorKind::Closed(CloseReason::Fenced) => {}
            Err(error) => return Err(RuntimeError::Slate(Box::new(error))),
        }
    }
    Err(RuntimeError::Metadata(Box::new(DurableError::Fenced)))
}

type WeightedRows = Vec<(Row, i64)>;
type SourceBatches = (WeightedRows, WeightedRows);

struct SharedSourceBatch {
    sources: (RelationId, RelationId),
    rows: Option<SourceBatches>,
    remaining: usize,
}

fn shared_source_changes(
    batches: &mut Vec<SharedSourceBatch>,
    input: &InputTransaction,
    input_schemas: &[RelationSchema; 2],
    sources: (RelationId, RelationId),
    max_input_rows: usize,
) -> Result<usize, EngineError> {
    // Opened views use the same two distinct sources, in either order.
    if let Some((index, entry)) = batches
        .iter_mut()
        .enumerate()
        .find(|(_, entry)| entry.sources == sources)
    {
        let rows = entry.rows.as_ref().ok_or(EngineError::WrongEpoch)?;
        if rows.0.len() > max_input_rows || rows.1.len() > max_input_rows {
            return Err(EngineError::InputLimit);
        }
        entry.remaining = entry
            .remaining
            .checked_add(1)
            .ok_or(EngineError::Allocation)?;
        return Ok(index);
    }
    let rows = source_changes(input, input_schemas, sources, max_input_rows)?;
    batches
        .try_reserve_exact(1)
        .map_err(|_| EngineError::Allocation)?;
    let index = batches.len();
    batches.push(SharedSourceBatch {
        sources,
        rows: Some(rows),
        remaining: 1,
    });
    Ok(index)
}

fn release_source_batch(
    batches: &mut [SharedSourceBatch],
    index: usize,
) -> Result<(), RuntimeError> {
    let entry = batches.get_mut(index).ok_or(RuntimeError::Corrupt)?;
    entry.remaining = entry
        .remaining
        .checked_sub(1)
        .ok_or(RuntimeError::Corrupt)?;
    if entry.remaining == 0 {
        entry.rows.take().ok_or(RuntimeError::Corrupt)?;
    }
    Ok(())
}

fn validate_input_domain(
    input: &InputTransaction,
    input_schemas: &[RelationSchema; 2],
) -> Result<(), RuntimeError> {
    if input.schemas.as_slice() != input_schemas
        || input.changes.iter().any(|change| {
            !input_schemas
                .iter()
                .any(|schema| schema.relation == change.key.relation)
        })
    {
        return Err(RuntimeError::IncompatiblePlan);
    }
    Ok(())
}

fn source_changes(
    input: &InputTransaction,
    input_schemas: &[RelationSchema; 2],
    sources: (RelationId, RelationId),
    max_input_rows: usize,
) -> Result<(WeightedRows, WeightedRows), EngineError> {
    if sources.0 == sources.1
        || input.schemas.len() != input_schemas.len()
        || input
            .schemas
            .iter()
            .any(|schema| !input_schemas.contains(schema))
    {
        return Err(EngineError::WrongSource);
    }
    let mut left_count = 0usize;
    let mut right_count = 0usize;
    for change in &input.changes {
        let count = if change.key.relation == sources.0 {
            &mut left_count
        } else if change.key.relation == sources.1 {
            &mut right_count
        } else {
            return Err(EngineError::WrongSource);
        };
        *count = count
            .checked_add(usize::from(change.before.is_some()))
            .and_then(|count| count.checked_add(usize::from(change.after.is_some())))
            .ok_or(EngineError::InputLimit)?;
        if *count > max_input_rows {
            return Err(EngineError::InputLimit);
        }
    }
    let mut left = Vec::new();
    let mut right = Vec::new();
    left.try_reserve_exact(left_count)
        .map_err(|_| EngineError::Allocation)?;
    right
        .try_reserve_exact(right_count)
        .map_err(|_| EngineError::Allocation)?;
    for change in &input.changes {
        let target = if change.key.relation == sources.0 {
            &mut left
        } else if change.key.relation == sources.1 {
            &mut right
        } else {
            return Err(EngineError::WrongSource);
        };
        if let Some(before) = &change.before {
            target.push((before.try_clone().map_err(|_| EngineError::Allocation)?, -1));
        }
        if let Some(after) = &change.after {
            target.push((after.try_clone().map_err(|_| EngineError::Allocation)?, 1));
        }
    }
    Ok((left, right))
}

struct PlanHasher {
    hasher: Sha256,
    written: usize,
    limit: usize,
}

impl std::fmt::Write for PlanHasher {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.written = self
            .written
            .checked_add(value.len())
            .filter(|written| *written <= self.limit)
            .ok_or(std::fmt::Error)?;
        self.hasher.update(value.as_bytes());
        Ok(())
    }
}

fn plan_digest(plan: &Plan, limit: usize) -> Result<[u8; 32], RuntimeError> {
    let mut writer = PlanHasher {
        hasher: Sha256::new(),
        written: 0,
        limit,
    };
    writer
        .write_str(std::str::from_utf8(PLAN_DESCRIPTOR_VERSION).map_err(|_| RuntimeError::Corrupt)?)
        .map_err(|_| RuntimeError::ResourceLimit)?;
    write!(&mut writer, "{plan:#?}").map_err(|_| RuntimeError::ResourceLimit)?;
    Ok(writer.hasher.finalize().into())
}

struct PlanDescriptorWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl PlanDescriptorWriter {
    fn raw(&mut self, value: &[u8]) -> Result<(), RuntimeError> {
        let next = self
            .bytes
            .len()
            .checked_add(value.len())
            .filter(|next| *next <= self.limit)
            .ok_or(RuntimeError::ResourceLimit)?;
        if next > self.bytes.capacity() {
            let target = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(next)
                .min(self.limit);
            self.bytes
                .try_reserve_exact(target - self.bytes.len())
                .map_err(|_| RuntimeError::ResourceLimit)?;
        }
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn u8(&mut self, value: u8) -> Result<(), RuntimeError> {
        self.raw(&[value])
    }

    fn u32(&mut self, value: u32) -> Result<(), RuntimeError> {
        self.raw(&value.to_le_bytes())
    }

    fn u64(&mut self, value: u64) -> Result<(), RuntimeError> {
        self.raw(&value.to_le_bytes())
    }

    fn string(&mut self, value: &str) -> Result<(), RuntimeError> {
        self.u32(u32::try_from(value.len()).map_err(|_| RuntimeError::ResourceLimit)?)?;
        self.raw(value.as_bytes())
    }
}

fn plan_descriptor(
    plan: &Plan,
    input_schemas: &[RelationSchema; 2],
    limit: usize,
) -> Result<Vec<u8>, RuntimeError> {
    let mut writer = PlanDescriptorWriter {
        bytes: Vec::new(),
        limit,
    };
    writer.raw(RUNTIME_PLAN_DESCRIPTOR_VERSION)?;
    writer.u8(2)?;
    for schema in input_schemas {
        writer.u64(schema.relation.0)?;
        writer.u64(schema.version)?;
        encode_schema(&mut writer, &schema.key)?;
    }
    let remaining = limit
        .checked_sub(writer.bytes.len())
        .and_then(|bytes| bytes.checked_sub(std::mem::size_of::<u32>()))
        .ok_or(RuntimeError::ResourceLimit)?;
    // shortcut: holds the plan and wrapper buffers simultaneously (at most 2× limit); stream if open-time memory needs reduction.
    let plan_bytes = plan.encode_descriptor(remaining).map_err(map_plan_error)?;
    writer.u32(u32::try_from(plan_bytes.len()).map_err(|_| RuntimeError::ResourceLimit)?)?;
    writer.raw(&plan_bytes)?;
    Ok(writer.bytes)
}

fn decode_plan_descriptor(
    bytes: &[u8],
    limit: usize,
) -> Result<(Plan, [CatalogDescriptor; 2]), RuntimeError> {
    if bytes.len() > limit {
        return Err(RuntimeError::ResourceLimit);
    }
    let mut input = RuntimeDescriptorDecoder { bytes, position: 0 };
    if input.raw(RUNTIME_PLAN_DESCRIPTOR_VERSION.len())? != RUNTIME_PLAN_DESCRIPTOR_VERSION
        || input.u8()? != 2
    {
        return Err(RuntimeError::IncompatiblePlan);
    }
    let mut schemas = Vec::new();
    schemas
        .try_reserve_exact(2)
        .map_err(|_| RuntimeError::ResourceLimit)?;
    for _ in 0..2 {
        schemas.push(CatalogDescriptor {
            relation: RelationId(input.u64()?),
            version: input.u64()?,
            key: decode_schema(&mut input)?,
        });
    }
    if schemas[0].version == 0
        || schemas[1].version == 0
        || schemas[0].relation == schemas[1].relation
    {
        return Err(RuntimeError::IncompatiblePlan);
    }
    schemas.sort_by_key(|schema| schema.relation);
    let plan_len = usize::try_from(input.u32()?).map_err(|_| RuntimeError::ResourceLimit)?;
    let plan = Plan::decode_descriptor(input.raw(plan_len)?, limit).map_err(map_plan_error)?;
    input.finish()?;
    Ok((plan, schemas.try_into().map_err(|_| RuntimeError::Corrupt)?))
}

struct CatalogDescriptor {
    relation: RelationId,
    version: u64,
    key: Schema,
}

fn map_plan_error(error: PlanError) -> RuntimeError {
    match error {
        PlanError::ResourceLimit => RuntimeError::ResourceLimit,
        _ => RuntimeError::IncompatiblePlan,
    }
}

fn encode_schema(out: &mut PlanDescriptorWriter, schema: &Schema) -> Result<(), RuntimeError> {
    if schema.fields().len() > 4096 {
        return Err(RuntimeError::ResourceLimit);
    }
    out.u32(u32::try_from(schema.fields().len()).map_err(|_| RuntimeError::ResourceLimit)?)?;
    for field in schema.fields() {
        out.u64(field.id.0)?;
        out.string(&field.name)?;
        encode_type(out, field.data_type)?;
        out.u8(u8::from(field.nullable))?;
    }
    Ok(())
}

fn decode_schema(input: &mut RuntimeDescriptorDecoder<'_>) -> Result<Schema, RuntimeError> {
    let count = input.count()?;
    let mut fields = Vec::new();
    fields
        .try_reserve_exact(count)
        .map_err(|_| RuntimeError::ResourceLimit)?;
    for _ in 0..count {
        fields.push(Field {
            id: FieldId(input.u64()?),
            name: input.string()?,
            data_type: decode_type(input)?,
            nullable: input.bool()?,
        });
    }
    Schema::new(fields).map_err(|_| RuntimeError::IncompatiblePlan)
}

fn encode_type(out: &mut PlanDescriptorWriter, value: LogicalType) -> Result<(), RuntimeError> {
    match value {
        LogicalType::Boolean => out.u8(0),
        LogicalType::SmallInt => out.u8(1),
        LogicalType::Integer => out.u8(2),
        LogicalType::BigInt => out.u8(3),
        LogicalType::Numeric => out.u8(4),
        LogicalType::Decimal(value) => {
            out.u8(5)?;
            out.u8(value.precision())?;
            out.raw(&value.scale().to_le_bytes())
        }
        LogicalType::BinaryUtf8V1 => out.u8(6),
    }
}

fn decode_type(input: &mut RuntimeDescriptorDecoder<'_>) -> Result<LogicalType, RuntimeError> {
    Ok(match input.u8()? {
        0 => LogicalType::Boolean,
        1 => LogicalType::SmallInt,
        2 => LogicalType::Integer,
        3 => LogicalType::BigInt,
        4 => LogicalType::Numeric,
        5 => LogicalType::Decimal(
            DecimalType::new(input.u8()?, input.i16()?)
                .map_err(|_| RuntimeError::IncompatiblePlan)?,
        ),
        6 => LogicalType::BinaryUtf8V1,
        _ => return Err(RuntimeError::IncompatiblePlan),
    })
}

struct RuntimeDescriptorDecoder<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> RuntimeDescriptorDecoder<'a> {
    fn raw(&mut self, length: usize) -> Result<&'a [u8], RuntimeError> {
        let end = self
            .position
            .checked_add(length)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        let bytes = self
            .bytes
            .get(self.position..end)
            .ok_or(RuntimeError::IncompatiblePlan)?;
        self.position = end;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8, RuntimeError> {
        Ok(self.raw(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, RuntimeError> {
        Ok(u32::from_le_bytes(
            self.raw(4)?.try_into().expect("fixed length"),
        ))
    }

    fn u64(&mut self) -> Result<u64, RuntimeError> {
        Ok(u64::from_le_bytes(
            self.raw(8)?.try_into().expect("fixed length"),
        ))
    }

    fn i16(&mut self) -> Result<i16, RuntimeError> {
        Ok(i16::from_le_bytes(
            self.raw(2)?.try_into().expect("fixed length"),
        ))
    }

    fn count(&mut self) -> Result<usize, RuntimeError> {
        let count = usize::try_from(self.u32()?).map_err(|_| RuntimeError::ResourceLimit)?;
        if count > 4096 {
            return Err(RuntimeError::ResourceLimit);
        }
        Ok(count)
    }

    fn string(&mut self) -> Result<String, RuntimeError> {
        let length = usize::try_from(self.u32()?).map_err(|_| RuntimeError::ResourceLimit)?;
        let value =
            std::str::from_utf8(self.raw(length)?).map_err(|_| RuntimeError::IncompatiblePlan)?;
        let mut copy = String::new();
        copy.try_reserve_exact(value.len())
            .map_err(|_| RuntimeError::ResourceLimit)?;
        copy.push_str(value);
        Ok(copy)
    }

    fn bool(&mut self) -> Result<bool, RuntimeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(RuntimeError::IncompatiblePlan),
        }
    }

    fn finish(&self) -> Result<(), RuntimeError> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(RuntimeError::IncompatiblePlan)
        }
    }
}

fn slate_db_path(scope: Scope, root_path: &Path) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-slate-db-path-v1\0");
    hasher.update(root_path.as_ref().as_bytes());
    hasher.update(scope.run);
    hasher.update(scope.tenant);
    hasher.update(scope.database);
    hasher.update(scope.domain);
    hasher.update(scope.stream);
    format!("g2/db/{}", hex(&hasher.finalize()))
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(HEX[usize::from(byte >> 4)] as char);
        result.push(HEX[usize::from(byte & 15)] as char);
    }
    result
}

#[cfg(test)]
mod tests;
