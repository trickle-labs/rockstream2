use crate::{
    Admission, ClientGeneration, ClientId, Error as AdmissionError, Outcome, PayloadDigest,
    PrepareResult, PrimaryKey, Rejection, RequestId, Sequence, Transaction, transaction_bytes,
};
use bytes::Bytes;
use futures_util::StreamExt;
#[cfg(not(target_arch = "wasm32"))]
use object_store::GetResultPayload;
use object_store::{GetResult, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use sha2::{Digest, Sha256};
use slatedb::Db;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};

const FORMAT_VERSION: u16 = 1;
const PAYLOAD_FORMAT_WITH_SOURCE_POSITION: u16 = 2;
const MANIFEST_FORMAT_WITH_PUBLICATIONS: u16 = 2;
const MANIFEST_FORMAT_WITH_PENDING: u16 = 3;
const MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR: u16 = 4;
const MANIFEST_FORMAT_WITH_GROUPS: u16 = 5;
const MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING: u16 = 6;
const MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS: u16 = 7;
const MANIFEST_FORMAT_WITH_DROPPED_GROUPS: u16 = 8;
const MANIFEST_FORMAT_WITH_NAMED_CATALOG: u16 = 9;
const MANIFEST_FORMAT_WITH_DURABLE_READ_PINS: u16 = 10;
const MANIFEST_FORMAT_WITH_AUTHORIZATION: u16 = 11;
const MANIFEST_FORMAT_VERSION: u16 = MANIFEST_FORMAT_WITH_AUTHORIZATION;
const CHECKSUM_BYTES: usize = 32;
const MAX_CATALOG_NAME_BYTES: usize = 63;
const MAX_AUTHORIZATION_PRINCIPALS: usize = 16;
const MAX_AUTHORIZATION_GRANTS: usize = 64;
const MAX_SECRET_REFERENCE_BYTES: usize = 1024;
const ROOT_MAGIC: &[u8; 4] = b"RSRT";
const MANIFEST_MAGIC: &[u8; 4] = b"RSMF";
const SEGMENT_MAGIC: &[u8; 4] = b"RSIN";
const PAYLOAD_MAGIC: &[u8; 4] = b"RSPY";
const RESULT_MAGIC: &[u8; 4] = b"RSOR";
const RESULT_DELTA_MAGIC: &[u8; 4] = b"RSDL";
const RESULT_GROUP_MAGIC: &[u8; 4] = b"RSGR";
const RESULT_GROUP_FORMAT_VERSION: u16 = 2;
const SNAPSHOT_KEY_PREFIX: &str = "g2/history";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scope {
    pub run: [u8; 16],
    pub tenant: [u8; 16],
    pub database: [u8; 16],
    pub domain: [u8; 16],
    pub stream: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fence {
    pub owner_generation: u64,
    pub catalog_revision: u64,
    pub authorization_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InputIdentity {
    pub client: ClientId,
    pub generation: ClientGeneration,
    pub sequence: Sequence,
}

impl InputIdentity {
    fn request(self) -> RequestId {
        RequestId {
            client: self.client,
            generation: self.generation,
            sequence: self.sequence,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationSchema {
    pub relation: RelationId,
    pub version: u64,
    pub key: Schema,
    pub image: Schema,
}

pub fn relation_schemas_match(actual: &[RelationSchema], expected: &[RelationSchema]) -> bool {
    actual.len() == expected.len() && actual.iter().all(|schema| expected.contains(schema))
}

fn validate_accepted_schemas(
    accepted: &[AcceptedInput],
    expected: Option<&[RelationSchema]>,
) -> Result<(), DurableError> {
    if expected.is_some_and(|expected| {
        accepted
            .iter()
            .any(|input| !relation_schemas_match(&input.input.schemas, expected))
    }) {
        return Err(DurableError::IncompatiblePlan);
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputTransaction {
    pub identity: InputIdentity,
    pub fence: Fence,
    pub schemas: Vec<RelationSchema>,
    pub changes: Vec<crate::PkChange>,
    pub source_transaction: Option<SourceTransactionIdentity>,
}

/// Source commit position, distinct from Rockstream's assigned `Epoch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourcePosition(pub u64);

/// Identity of one complete committed transaction from one source incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceTransactionIdentity {
    /// Stable source client identity allocated through the existing client registry.
    pub source: ClientId,
    /// The registered source generation; a resnapshot uses a new generation.
    pub incarnation: ClientGeneration,
    /// Connector-specific commit position (PostgreSQL uses the commit/end LSN).
    pub commit_position: SourcePosition,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedInput {
    pub position: Epoch,
    pub digest: PayloadDigest,
    pub input: InputTransaction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableInputReceipt {
    pub identity: InputIdentity,
    pub digest: PayloadDigest,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublicationId(pub [u8; 32]);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadPinId(pub [u8; 16]);

/// Stable catalog identity for one atomically published result group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublicationGroupId(pub [u8; 16]);

/// Stable identity for one view inside an atomic publication group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ViewId(pub [u8; 16]);

/// Stable identity for one SQL schema namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SchemaId(pub [u8; 16]);

/// The name-to-identity part of a named view creation request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogViewBinding {
    pub schema_id: SchemaId,
    pub schema_name: String,
    pub view_name: String,
    pub view_id: ViewId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogSchemaRecord {
    pub id: SchemaId,
    pub name: String,
    pub dropped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogViewRecord {
    pub schema_id: SchemaId,
    pub schema_name: String,
    pub name: String,
    pub group_id: PublicationGroupId,
    pub view_id: ViewId,
    pub dropped: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub root_fence: Option<Fence>,
    pub schemas: Vec<CatalogSchemaRecord>,
    pub views: Vec<CatalogViewRecord>,
}

/// External reference used to resolve a credential. The value itself is never
/// persisted in the durable catalog.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SecretReference(String);

impl SecretReference {
    pub fn new(reference: impl Into<String>) -> Result<Self, DurableError> {
        let reference = reference.into();
        validate_secret_reference(&reference)?;
        Ok(Self(reference))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretReference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretReference([redacted])")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogPrincipal {
    pub name: String,
    pub secret_reference: SecretReference,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum CatalogPrivilege {
    Select,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CatalogGrant {
    pub principal: String,
    pub schema_id: SchemaId,
    pub view_id: ViewId,
    pub privilege: CatalogPrivilege,
}

/// Bootstrap authorization for the single-process G2 profile. The owner is
/// the control role; other configured principals receive only explicit grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizationPolicy {
    pub owner_principal: String,
    pub principals: Vec<CatalogPrincipal>,
    pub grants: Vec<CatalogGrant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizationSnapshot {
    pub fence: Fence,
    pub policy: AuthorizationPolicy,
}

/// Immutable plan and schema binding for one publication-group member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicationViewDescriptor {
    pub view_id: ViewId,
    pub plan_revision: u64,
    pub plan_digest: [u8; 32],
    pub schema_revision: u64,
    pub schema_digest: [u8; 32],
    pub input_schema_digest: [u8; 32],
    pub plan_descriptor: Vec<u8>,
}

/// Recovered descriptor fields can be absent in pre-v6 manifests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredPublicationViewDescriptor {
    pub view_id: ViewId,
    pub plan_revision: Option<u64>,
    pub plan_digest: Option<[u8; 32]>,
    pub schema_revision: Option<u64>,
    pub schema_digest: Option<[u8; 32]>,
    pub input_schema_digest: Option<[u8; 32]>,
    pub plan_descriptor: Option<Vec<u8>>,
}

/// One requested atomic group. Members must be sorted by stable view ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicationGroupRequest {
    pub group_id: PublicationGroupId,
    pub members: Vec<PublicationViewDescriptor>,
    pub catalog_bindings: Vec<CatalogViewBinding>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuarantineCode {
    Evaluation,
    Overflow,
    ResourceLimit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayState {
    IncrementalRetained,
    BackfillRequired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quarantine {
    pub failed_epoch: Epoch,
    /// Exclusive input-head boundary; replay expires when the head reaches it.
    pub retained_until: Epoch,
    pub code: QuarantineCode,
    pub diagnostic_digest: [u8; 32],
    pub replay_state: ReplayState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationGroupStatus {
    Active,
    Quarantined(Quarantine),
    Dropped {
        previous_quarantine: Option<Quarantine>,
    },
}

pub type GroupStatus = PublicationGroupStatus;

/// Immutable result snapshot selected by the authoritative admission root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub id: PublicationId,
    pub parent: Option<PublicationId>,
    pub upper: Epoch,
    pub owner_generation: u64,
    pub staging_owner_generation: u64,
    pub plan_revision: u64,
    pub plan_digest: [u8; 32],
    pub schema_revision: u64,
    pub schema_digest: [u8; 32],
    pub snapshot_key: String,
    pub snapshot_bytes: usize,
    pub snapshot_digest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultSnapshot {
    pub schema: Schema,
    pub rows: Vec<(Row, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultDelta {
    pub schema: Schema,
    pub rows: Vec<(Row, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultGroupRecord {
    pub members: Vec<(ViewId, ResultRecord)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResultRecord {
    Snapshot(ResultSnapshot),
    Delta(ResultDelta),
    Group(ResultGroupRecord),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableLimits {
    pub admission: crate::Limits,
    pub max_manifest_bytes: usize,
    pub max_segment_bytes: usize,
    pub max_input_segments: usize,
    pub max_attempts: usize,
    pub max_publication_groups: usize,
    pub max_group_members: usize,
    pub max_read_pins: usize,
    /// Maximum accepted-input segments retained starting at `failed_epoch` before backfill.
    pub max_quarantine_retained_segments: usize,
}

#[derive(Debug)]
pub enum DurableError {
    Admission(AdmissionError),
    IncompatiblePlan,
    ResourceLimit,
    WrongScope,
    UnknownCatalogSchema,
    UnknownPublicationGroup,
    GroupDropped,
    Fenced,
    Conflict,
    SourceIdentityMismatch,
    SourceIdentityRequiresOrderedAdmission,
    SourcePositionOutOfOrder,
    Quarantined,
    Corrupt,
    OutcomeUnknown,
    Storage(object_store::Error),
    Slate(slatedb::Error),
}

impl std::fmt::Display for DurableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for DurableError {}

impl From<AdmissionError> for DurableError {
    fn from(value: AdmissionError) -> Self {
        Self::Admission(value)
    }
}

impl From<slatedb::Error> for DurableError {
    fn from(value: slatedb::Error) -> Self {
        Self::Slate(value)
    }
}

pub fn publication_id(
    scope: Scope,
    owner_generation: u64,
    upper: Epoch,
    parent: Option<PublicationId>,
    plan: [u8; 32],
    schema: [u8; 32],
    snapshot: [u8; 32],
) -> PublicationId {
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-publication-v1\0");
    hash_scope(&mut hasher, scope);
    hasher.update(owner_generation.to_le_bytes());
    hasher.update(upper.0.to_le_bytes());
    if let Some(parent) = parent {
        hasher.update([1]);
        hasher.update(parent.0);
    } else {
        hasher.update([0]);
    }
    hasher.update(plan);
    hasher.update(schema);
    hasher.update(snapshot);
    PublicationId(hasher.finalize().into())
}

pub fn snapshot_key(
    scope: Scope,
    staging_owner_generation: u64,
    upper: Epoch,
    plan: [u8; 32],
    schema: [u8; 32],
    snapshot: [u8; 32],
) -> String {
    format!(
        "{SNAPSHOT_KEY_PREFIX}/{}/{}/{}/{}/{}/{}",
        hex(&scope_digest(scope)),
        staging_owner_generation,
        upper.0,
        hex(&plan),
        hex(&schema),
        hex(&snapshot)
    )
}

pub const fn default_publication_group(scope: Scope) -> PublicationGroupId {
    PublicationGroupId(scope.stream)
}

/// Legacy publications keep their original identity; new groups bind the
/// group ID into both the publication identity and staged snapshot key.
#[allow(clippy::too_many_arguments)]
pub fn publication_id_for_group(
    scope: Scope,
    group: PublicationGroupId,
    owner_generation: u64,
    upper: Epoch,
    parent: Option<PublicationId>,
    plan: [u8; 32],
    schema: [u8; 32],
    snapshot: [u8; 32],
) -> PublicationId {
    if group == default_publication_group(scope) {
        return publication_id(
            scope,
            owner_generation,
            upper,
            parent,
            plan,
            schema,
            snapshot,
        );
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-group-publication-v1\0");
    hash_scope(&mut hasher, scope);
    hasher.update(group.0);
    hasher.update(owner_generation.to_le_bytes());
    hasher.update(upper.0.to_le_bytes());
    if let Some(parent) = parent {
        hasher.update([1]);
        hasher.update(parent.0);
    } else {
        hasher.update([0]);
    }
    hasher.update(plan);
    hasher.update(schema);
    hasher.update(snapshot);
    PublicationId(hasher.finalize().into())
}

pub fn snapshot_key_for_group(
    scope: Scope,
    group: PublicationGroupId,
    staging_owner_generation: u64,
    upper: Epoch,
    plan: [u8; 32],
    schema: [u8; 32],
    snapshot: [u8; 32],
) -> String {
    if group == default_publication_group(scope) {
        return snapshot_key(
            scope,
            staging_owner_generation,
            upper,
            plan,
            schema,
            snapshot,
        );
    }
    format!(
        "{SNAPSHOT_KEY_PREFIX}/{}/{}/{}/{}/{}/{}/{}",
        hex(&scope_digest(scope)),
        hex(&group.0),
        staging_owner_generation,
        upper.0,
        hex(&plan),
        hex(&schema),
        hex(&snapshot)
    )
}

/// Aggregate member plan identity in sorted `view_id` order. A singleton
/// preserves its historical digest so existing publication heads stay stable.
pub fn publication_group_plan_digest(members: &[PublicationViewDescriptor]) -> [u8; 32] {
    if let [member] = members {
        return member.plan_digest;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-publication-group-plan-v1\0");
    hasher.update((members.len() as u64).to_le_bytes());
    for member in members {
        hasher.update(member.view_id.0);
        hasher.update(member.plan_revision.to_le_bytes());
        hasher.update(member.plan_digest);
        hasher.update(member.input_schema_digest);
        hasher.update(Sha256::digest(&member.plan_descriptor));
    }
    hasher.finalize().into()
}

/// Aggregate member schema identity in sorted `view_id` order. A singleton
/// preserves its historical digest so existing publication heads stay stable.
pub fn publication_group_schema_digest(members: &[PublicationViewDescriptor]) -> [u8; 32] {
    if let [member] = members {
        return member.schema_digest;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-publication-group-schema-v1\0");
    hasher.update((members.len() as u64).to_le_bytes());
    for member in members {
        hasher.update(member.view_id.0);
        hasher.update(member.schema_revision.to_le_bytes());
        hasher.update(member.schema_digest);
    }
    hasher.finalize().into()
}

fn hash_scope(hasher: &mut Sha256, scope: Scope) {
    hasher.update(scope.run);
    hasher.update(scope.tenant);
    hasher.update(scope.database);
    hasher.update(scope.domain);
    hasher.update(scope.stream);
}

fn scope_digest(scope: Scope) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-snapshot-scope-v1\0");
    hash_scope(&mut hasher, scope);
    hasher.finalize().into()
}

#[derive(Clone, Debug)]
struct Recorded {
    digest: PayloadDigest,
    outcome: Outcome,
}

#[derive(Clone, Debug)]
struct Client {
    generation: ClientGeneration,
    replay_floor: Sequence,
    closed: bool,
    outcomes: BTreeMap<Sequence, Recorded>,
}

#[derive(Clone, Debug)]
struct SegmentRef {
    path: String,
    size: usize,
    attempt_revision: u64,
    position: Epoch,
    identity: InputIdentity,
    digest: PayloadDigest,
    checksum: [u8; 32],
}

#[derive(Clone, Debug)]
struct Manifest {
    scope: Scope,
    fence: Fence,
    revision: u64,
    input_head: Epoch,
    plan_descriptor: Option<Vec<u8>>,
    clients: BTreeMap<ClientId, Client>,
    segments: Vec<SegmentRef>,
    publication_groups: BTreeMap<PublicationGroupId, PublicationGroup>,
    catalog: BTreeMap<String, CatalogSchema>,
    read_pins: BTreeMap<ReadPinId, ReadPinRecord>,
    authorization: Option<AuthorizationState>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReadPinRecord {
    group_id: PublicationGroupId,
    publication_id: PublicationId,
    owner_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CatalogSchema {
    id: SchemaId,
    dropped: bool,
    views: BTreeMap<String, CatalogView>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CatalogView {
    group_id: PublicationGroupId,
    view_id: ViewId,
    dropped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AuthorizationState {
    owner_principal: String,
    principals: BTreeMap<String, SecretReference>,
    grants: BTreeSet<CatalogGrant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct GroupDescriptor {
    catalog_revision: u64,
    members: BTreeMap<ViewId, RecoveredPublicationViewDescriptor>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicationGroupPlanDescriptor {
    pub group_id: PublicationGroupId,
    pub members: BTreeMap<ViewId, RecoveredPublicationViewDescriptor>,
    pub status: PublicationGroupStatus,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurablePublicationGroupSnapshot {
    pub revision: u64,
    pub fence: Fence,
    pub input_head: Epoch,
    pub plan: PublicationGroupPlanDescriptor,
    pub publications: Vec<Publication>,
}

#[derive(Clone, Debug)]
struct PublicationGroup {
    descriptor: Option<GroupDescriptor>,
    slate_epoch: u64,
    replay_floor: Option<Epoch>,
    pending_publication: Option<Publication>,
    publications: Vec<Publication>,
    status: PublicationGroupStatus,
}

#[derive(Clone, Debug)]
struct Root {
    scope: Scope,
    revision: u64,
    manifest_path: String,
    manifest_digest: [u8; 32],
}

/// Durable accepted-input root. It persists only bounded identity/outcome
/// metadata and immutable transaction references; the PK image is replayed
/// from those references after a process restart.
pub struct DurableAdmission {
    store: Arc<dyn ObjectStore>,
    root_path: Path,
    scope: Scope,
    limits: DurableLimits,
    manifest: Manifest,
    root_version: UpdateVersion,
    admission: Admission,
    validated_group_bindings:
        BTreeMap<PublicationGroupId, BTreeMap<ViewId, PublicationViewDescriptor>>,
    validated_catalog_bindings: BTreeMap<PublicationGroupId, Vec<CatalogViewBinding>>,
    poisoned: bool,
}

impl DurableAdmission {
    /// Whether the durable input root already contains another client identity.
    pub fn has_registered_client_other_than(
        &self,
        source: ClientId,
        local_writer: ClientId,
    ) -> bool {
        self.manifest
            .clients
            .keys()
            .any(|client| *client != source && *client != local_writer)
    }

    /// Read the root-bound plan descriptor without advancing its fence or
    /// replaying accepted input segments.
    pub async fn read_plan_descriptor(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        limits: DurableLimits,
    ) -> Result<Option<Vec<u8>>, DurableError> {
        validate_limits(limits)?;
        let Some(manifest) = Self::load_manifest_only(&store, &root_path, scope, limits).await?
        else {
            return Ok(None);
        };
        Ok(manifest.plan_descriptor)
    }

    /// Read every recoverable group's bounded plan descriptor without fencing the owner.
    pub async fn read_group_plan_descriptors(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        limits: DurableLimits,
    ) -> Result<Vec<PublicationGroupPlanDescriptor>, DurableError> {
        validate_limits(limits)?;
        let Some(manifest) = Self::load_manifest_only(&store, &root_path, scope, limits).await?
        else {
            return Ok(Vec::new());
        };
        group_plan_descriptors(&manifest, limits)
    }

    /// Read named schemas and views from the same bounded root manifest without fencing it.
    pub async fn read_catalog(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        limits: DurableLimits,
    ) -> Result<CatalogSnapshot, DurableError> {
        validate_limits(limits)?;
        let Some(manifest) = Self::load_manifest_only(&store, &root_path, scope, limits).await?
        else {
            return Ok(CatalogSnapshot::default());
        };
        catalog_snapshot(&manifest, limits)
    }

    /// Read the named catalog and plan descriptors from one root revision.
    pub async fn read_catalog_and_group_plan_descriptors(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        limits: DurableLimits,
    ) -> Result<(CatalogSnapshot, Vec<PublicationGroupPlanDescriptor>), DurableError> {
        validate_limits(limits)?;
        let Some(manifest) = Self::load_manifest_only(&store, &root_path, scope, limits).await?
        else {
            return Ok((CatalogSnapshot::default(), Vec::new()));
        };
        Ok((
            catalog_snapshot(&manifest, limits)?,
            group_plan_descriptors(&manifest, limits)?,
        ))
    }

    /// Read one group's plan, status, and published heads from one root revision.
    pub async fn read_publication_group_snapshot(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        limits: DurableLimits,
        group_id: PublicationGroupId,
    ) -> Result<Option<DurablePublicationGroupSnapshot>, DurableError> {
        validate_limits(limits)?;
        let Some(manifest) = Self::load_manifest_only(&store, &root_path, scope, limits).await?
        else {
            return Ok(None);
        };
        durable_group_snapshot(&manifest, group_id, limits)
    }

    /// Select and protect the latest publication in one metadata-root CAS.
    pub async fn pin_latest_publication_group(
        &mut self,
        group_id: PublicationGroupId,
        pin_id: ReadPinId,
    ) -> Result<(DurablePublicationGroupSnapshot, PublicationId), DurableError> {
        self.ensure_healthy()?;
        let owner_generation = self.manifest.fence.owner_generation;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            if let Some(existing) = self.manifest.read_pins.get(&pin_id) {
                if existing.group_id != group_id || existing.owner_generation != owner_generation {
                    return Err(DurableError::Conflict);
                }
                let publication_id = existing.publication_id;
                let snapshot = self
                    .pinned_group_snapshot(group_id, pin_id, owner_generation, publication_id)
                    .await?;
                return Ok((snapshot, publication_id));
            }
            if self.manifest.read_pins.len() >= self.limits.max_read_pins {
                return Err(DurableError::ResourceLimit);
            }
            let group = self.group(group_id)?;
            if matches!(group.status, PublicationGroupStatus::Dropped { .. }) {
                return Err(DurableError::GroupDropped);
            }
            let publication = group
                .publications
                .last()
                .ok_or(DurableError::UnknownPublicationGroup)?;
            let publication_id = publication.id;
            let mut next = self.manifest.clone();
            next.read_pins.insert(
                pin_id,
                ReadPinRecord {
                    group_id,
                    publication_id,
                    owner_generation,
                },
            );
            match self.commit_manifest(next).await {
                Ok(()) => {
                    let snapshot = self
                        .pinned_group_snapshot(group_id, pin_id, owner_generation, publication_id)
                        .await?;
                    return Ok((snapshot, publication_id));
                }
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if let Some(existing) = self.manifest.read_pins.get(&pin_id) {
                        if existing.group_id != group_id
                            || existing.publication_id != publication_id
                            || existing.owner_generation != owner_generation
                        {
                            return Err(DurableError::Conflict);
                        }
                        let snapshot = self
                            .pinned_group_snapshot(
                                group_id,
                                pin_id,
                                owner_generation,
                                publication_id,
                            )
                            .await?;
                        return Ok((snapshot, publication_id));
                    }
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        Err(DurableError::Conflict)
    }

    async fn pinned_group_snapshot(
        &mut self,
        group_id: PublicationGroupId,
        pin_id: ReadPinId,
        owner_generation: u64,
        publication_id: PublicationId,
    ) -> Result<DurablePublicationGroupSnapshot, DurableError> {
        let snapshot = durable_group_snapshot(&self.manifest, group_id, self.limits)
            .and_then(|snapshot| snapshot.ok_or(DurableError::UnknownPublicationGroup))
            .and_then(|snapshot| {
                if snapshot
                    .publications
                    .iter()
                    .any(|publication| publication.id == publication_id)
                {
                    Ok(snapshot)
                } else {
                    Err(DurableError::Corrupt)
                }
            });
        if snapshot.is_err()
            && self
                .release_read_pin(pin_id, owner_generation)
                .await
                .is_err()
        {
            self.poisoned = true;
            return Err(DurableError::OutcomeUnknown);
        }
        snapshot
    }

    /// Release one read pin. Repeating a release is safe; an old owner cannot
    /// release a pin after a newer generation has taken over.
    pub async fn release_read_pin(
        &mut self,
        pin_id: ReadPinId,
        owner_generation: u64,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            let Some(pin) = self.manifest.read_pins.get(&pin_id) else {
                return Ok(());
            };
            if pin.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            let mut next = self.manifest.clone();
            next.read_pins.remove(&pin_id);
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if !self.manifest.read_pins.contains_key(&pin_id) {
                        return Ok(());
                    }
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        Err(DurableError::Conflict)
    }

    pub async fn open(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        limits: DurableLimits,
    ) -> Result<Self, DurableError> {
        Self::open_with_replay(store, root_path, scope, fence, limits, None)
            .await
            .map(|(instance, _)| instance)
    }

    /// Open the root and return its committed inputs in position order for
    /// cold engine reconstruction. Rejected identities are not in this log.
    pub async fn open_with_replay(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        limits: DurableLimits,
        expected_schemas: Option<&[RelationSchema]>,
    ) -> Result<(Self, Vec<AcceptedInput>), DurableError> {
        Self::open_with_replay_and_groups_checked(
            store,
            root_path,
            scope,
            fence,
            limits,
            &[],
            expected_schemas,
        )
        .await
    }

    /// Open the root after validating every requested group descriptor and
    /// capacity bound against the same manifest that will be fenced. A failed
    /// validation therefore cannot advance the root owner generation.
    pub async fn open_with_replay_and_groups(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        limits: DurableLimits,
        groups: &[PublicationGroupRequest],
    ) -> Result<(Self, Vec<AcceptedInput>), DurableError> {
        Self::open_with_replay_and_groups_checked(
            store, root_path, scope, fence, limits, groups, None,
        )
        .await
    }

    async fn open_with_replay_and_groups_checked(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        limits: DurableLimits,
        groups: &[PublicationGroupRequest],
        expected_schemas: Option<&[RelationSchema]>,
    ) -> Result<(Self, Vec<AcceptedInput>), DurableError> {
        validate_limits(limits)?;
        validate_requested_group_count(groups, limits)?;
        match Self::load(&store, &root_path, scope, limits).await {
            Ok((manifest, root_version, admission, accepted)) => {
                if fence.owner_generation <= manifest.fence.owner_generation
                    || !fence_at_least(fence, manifest.fence)
                {
                    return Err(DurableError::Fenced);
                }
                validate_accepted_schemas(&accepted, expected_schemas)?;
                validate_requested_groups(&manifest, scope, fence, limits, groups, &accepted)?;
                let validated_group_bindings = requested_group_bindings(groups, limits)?;
                let mut instance = Self {
                    store,
                    root_path,
                    scope,
                    limits,
                    manifest,
                    root_version,
                    admission,
                    validated_group_bindings,
                    validated_catalog_bindings: requested_catalog_bindings(groups, limits)?,
                    poisoned: false,
                };
                if instance.manifest.fence != fence {
                    instance.advance_fence(fence).await?;
                }
                Ok((instance, accepted))
            }
            Err(LoadError::Missing) => {
                let mut instance = Self {
                    store,
                    root_path,
                    scope,
                    limits,
                    manifest: empty_manifest(scope, fence),
                    root_version: UpdateVersion {
                        e_tag: None,
                        version: None,
                    },
                    admission: Admission::new(limits.admission),
                    validated_group_bindings: requested_group_bindings(groups, limits)?,
                    validated_catalog_bindings: requested_catalog_bindings(groups, limits)?,
                    poisoned: false,
                };
                validate_requested_groups(&instance.manifest, scope, fence, limits, groups, &[])?;
                match instance.create_root().await {
                    Ok(()) => Ok((instance, Vec::new())),
                    Err(DurableError::Storage(object_store::Error::AlreadyExists { .. }))
                    | Err(DurableError::Storage(object_store::Error::Precondition { .. })) => {
                        let accepted = instance.refresh_with_replay().await?;
                        validate_accepted_schemas(&accepted, expected_schemas)?;
                        if fence.owner_generation <= instance.manifest.fence.owner_generation
                            || !fence_at_least(fence, instance.manifest.fence)
                        {
                            return Err(DurableError::Fenced);
                        }
                        validate_requested_groups(
                            &instance.manifest,
                            scope,
                            fence,
                            limits,
                            groups,
                            &accepted,
                        )?;
                        if instance.manifest.fence != fence {
                            instance.advance_fence(fence).await?;
                        }
                        Ok((instance, accepted))
                    }
                    Err(error) => {
                        // A failed create response may follow a successful root creation.
                        if let Ok(accepted) = instance.refresh_with_replay().await {
                            validate_accepted_schemas(&accepted, expected_schemas)?;
                            if fence.owner_generation > instance.manifest.fence.owner_generation
                                && fence_at_least(fence, instance.manifest.fence)
                            {
                                validate_requested_groups(
                                    &instance.manifest,
                                    scope,
                                    fence,
                                    limits,
                                    groups,
                                    &accepted,
                                )?;
                                if instance.manifest.fence != fence {
                                    instance.advance_fence(fence).await?;
                                }
                                return Ok((instance, accepted));
                            }
                        }
                        Err(error)
                    }
                }
            }
            Err(LoadError::Storage(error)) => Err(DurableError::Storage(error)),
            Err(LoadError::Invalid(error)) => Err(error),
        }
    }

    /// Bind this root to one bounded plan descriptor under the publication CAS.
    pub async fn bind_plan_descriptor(
        &mut self,
        descriptor: Vec<u8>,
        descriptor_limit: usize,
        plan_revision: u64,
        plan_digest: [u8; 32],
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        if descriptor.len() > descriptor_limit {
            return Err(DurableError::ResourceLimit);
        }
        if descriptor.is_empty() || plan_revision == 0 {
            return Err(DurableError::IncompatiblePlan);
        }
        let default_group = self.group(default_publication_group(self.scope))?;
        let persisted_group = default_group.descriptor.as_ref();
        if persisted_group.is_some_and(|group| group.members.len() != 1)
            || persisted_group
                .and_then(|group| group.members.values().next())
                .is_some_and(|member| {
                    member
                        .plan_revision
                        .is_some_and(|persisted| persisted != plan_revision)
                        || member
                            .plan_digest
                            .is_some_and(|persisted| persisted != plan_digest)
                        || member
                            .plan_descriptor
                            .as_deref()
                            .is_some_and(|persisted| persisted != descriptor.as_slice())
                })
        {
            return Err(DurableError::IncompatiblePlan);
        }
        if default_group
            .publications
            .iter()
            .chain(default_group.pending_publication.iter())
            .any(|publication| {
                publication.plan_revision != plan_revision || publication.plan_digest != plan_digest
            })
        {
            return Err(DurableError::IncompatiblePlan);
        }
        if let Some(persisted) = &self.manifest.plan_descriptor {
            return if persisted.as_slice() == descriptor.as_slice() {
                Ok(())
            } else {
                Err(DurableError::IncompatiblePlan)
            };
        }
        let validated_default_plan = self
            .validated_group_bindings
            .get(&default_publication_group(self.scope))
            .is_some_and(|members| {
                members.len() == 1
                    && members.values().next().is_some_and(|member| {
                        member.plan_revision == plan_revision
                            && member.plan_digest == plan_digest
                            && member.plan_descriptor == descriptor
                    })
            });
        if default_plan_is_unbound(&self.manifest, default_group) && !validated_default_plan {
            return Err(DurableError::IncompatiblePlan);
        }
        let mut next = self.manifest.clone();
        next.plan_descriptor = Some(descriptor);
        self.persist_metadata(next).await
    }

    pub fn plan_descriptor(&self) -> Option<&[u8]> {
        self.manifest.plan_descriptor.as_deref()
    }

    pub fn input_head(&self) -> Epoch {
        self.admission.input_head()
    }

    pub fn image(&self, key: &PrimaryKey) -> Option<&Row> {
        self.admission.image(key)
    }

    pub fn revision(&self) -> u64 {
        self.manifest.revision
    }

    pub fn read_pin_count(&self) -> usize {
        self.manifest.read_pins.len()
    }

    pub fn fence(&self) -> Fence {
        self.manifest.fence
    }

    /// Whether this admission instance must be reopened after uncertain metadata state.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn published_upper(&self) -> Option<Epoch> {
        self.group_published_upper(default_publication_group(self.scope))
    }

    pub fn publications(&self) -> &[Publication] {
        self.group_publications(default_publication_group(self.scope))
    }

    pub fn slate_epoch(&self) -> u64 {
        self.group_slate_epoch(default_publication_group(self.scope))
            .expect("the default publication group is always present")
    }

    pub fn group_status(&self, id: PublicationGroupId) -> Option<PublicationGroupStatus> {
        self.manifest
            .publication_groups
            .get(&id)
            .map(|group| group.status)
    }

    /// Create by stable `(id, name)` identity; exact retries survive later drops.
    pub async fn create_catalog_schema(
        &mut self,
        id: SchemaId,
        name: &str,
        owner_generation: u64,
        catalog_revision: u64,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        validate_catalog_name(name)?;
        let name = copy_catalog_name(name)?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            self.check_catalog_fence(owner_generation, catalog_revision)?;
            if let Some(existing) = self.manifest.catalog.get(&name) {
                return if existing.id == id {
                    Ok(())
                } else {
                    Err(DurableError::Conflict)
                };
            }
            if self.manifest.catalog.values().any(|schema| schema.id == id) {
                return Err(DurableError::Conflict);
            }
            if self.manifest.catalog.len() >= catalog_entry_limit(self.limits)? {
                return Err(DurableError::ResourceLimit);
            }
            let mut next = self.manifest.clone();
            next.catalog.insert(
                name.clone(),
                CatalogSchema {
                    id,
                    dropped: false,
                    views: BTreeMap::new(),
                },
            );
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self
                        .manifest
                        .catalog
                        .get(&name)
                        .is_some_and(|schema| schema.id == id)
                    {
                        return Ok(());
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Tombstone an empty schema; names and stable IDs are never reused.
    pub async fn drop_catalog_schema(
        &mut self,
        id: SchemaId,
        owner_generation: u64,
        catalog_revision: u64,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            self.check_catalog_fence(owner_generation, catalog_revision)?;
            let Some((name, schema)) = self
                .manifest
                .catalog
                .iter()
                .find(|(_, schema)| schema.id == id)
            else {
                return Err(DurableError::UnknownCatalogSchema);
            };
            if schema.dropped {
                return Ok(());
            }
            if schema.views.values().any(|view| !view.dropped) {
                return Err(DurableError::Conflict);
            }
            let name = name.clone();
            let mut next = self.manifest.clone();
            next.catalog
                .get_mut(&name)
                .ok_or(DurableError::Corrupt)?
                .dropped = true;
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self
                        .manifest
                        .catalog
                        .get(&name)
                        .is_some_and(|schema| schema.id == id && schema.dropped)
                    {
                        return Ok(());
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Add stable names to every member of an existing group in one root transition.
    pub async fn create_catalog_views(
        &mut self,
        id: PublicationGroupId,
        bindings: &[CatalogViewBinding],
        owner_generation: u64,
        catalog_revision: u64,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let bindings = clone_catalog_bindings(bindings, self.limits)?;
        if bindings.is_empty() {
            return Err(DurableError::Conflict);
        }
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            self.check_catalog_fence(owner_generation, catalog_revision)?;
            let group = self.group(id)?;
            let descriptor = group
                .descriptor
                .as_ref()
                .ok_or(DurableError::UnknownPublicationGroup)?;
            if descriptor.catalog_revision != catalog_revision {
                return Err(DurableError::Conflict);
            }
            if catalog_group_matches(&self.manifest, id, &bindings) {
                self.validated_catalog_bindings.insert(id, bindings);
                return Ok(());
            }
            if matches!(group.status, PublicationGroupStatus::Dropped { .. }) {
                return Err(DurableError::GroupDropped);
            }
            validate_catalog_group_bindings(
                &self.manifest,
                id,
                descriptor.members.keys().copied(),
                &bindings,
                self.limits,
            )?;
            let mut next = self.manifest.clone();
            insert_catalog_group(&mut next, id, &bindings, self.limits)?;
            match self.commit_manifest(next).await {
                Ok(()) => {
                    self.validated_catalog_bindings.insert(id, bindings);
                    return Ok(());
                }
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if catalog_group_matches(&self.manifest, id, &bindings) {
                        self.validated_catalog_bindings.insert(id, bindings);
                        return Ok(());
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Persist the bounded bootstrap identity and grant policy in the same
    /// fenced root as the named catalog. Credentials are supplied only as
    /// external references; secret values never enter the manifest.
    pub async fn configure_authorization(
        &mut self,
        expected_fence: Fence,
        policy: &AuthorizationPolicy,
    ) -> Result<AuthorizationSnapshot, DurableError> {
        self.ensure_healthy()?;
        let state = authorization_state_from_policy(policy, &self.manifest, self.limits)?;
        self.check_authorization_fence(expected_fence)?;
        if let Some(current) = &self.manifest.authorization {
            if current.owner_principal != state.owner_principal {
                return Err(DurableError::Conflict);
            }
            if current == &state {
                return Ok(authorization_snapshot(self.manifest.fence, current));
            }
        }
        if self.manifest.fence.authorization_revision != expected_fence.authorization_revision {
            return Err(DurableError::Conflict);
        }
        let next_authorization_revision = self
            .manifest
            .fence
            .authorization_revision
            .checked_add(1)
            .ok_or(DurableError::ResourceLimit)?;
        let mut next = self.manifest.clone();
        next.authorization = Some(state.clone());
        next.fence.authorization_revision = next_authorization_revision;
        match self.commit_manifest(next).await {
            Ok(()) => Ok(authorization_snapshot(
                self.manifest.fence,
                self.manifest
                    .authorization
                    .as_ref()
                    .ok_or(DurableError::Corrupt)?,
            )),
            Err(CommitError::Conflict) => {
                self.refresh().await?;
                self.check_authorization_fence(expected_fence)?;
                if self.manifest.authorization.as_ref() == Some(&state) {
                    Ok(authorization_snapshot(
                        self.manifest.fence,
                        self.manifest
                            .authorization
                            .as_ref()
                            .ok_or(DurableError::Corrupt)?,
                    ))
                } else {
                    Err(DurableError::Conflict)
                }
            }
            Err(CommitError::Unknown) => {
                if self.refresh().await.is_err() {
                    self.poisoned = true;
                    return Err(DurableError::OutcomeUnknown);
                }
                self.check_authorization_fence(expected_fence)?;
                if self.manifest.authorization.as_ref() == Some(&state) {
                    Ok(authorization_snapshot(
                        self.manifest.fence,
                        self.manifest
                            .authorization
                            .as_ref()
                            .ok_or(DurableError::Corrupt)?,
                    ))
                } else {
                    Err(DurableError::OutcomeUnknown)
                }
            }
            Err(CommitError::Failed(error)) => Err(error),
        }
    }

    fn check_authorization_fence(&self, expected: Fence) -> Result<(), DurableError> {
        if self.manifest.fence.owner_generation != expected.owner_generation {
            return Err(DurableError::Fenced);
        }
        if self.manifest.fence.catalog_revision != expected.catalog_revision {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    fn check_catalog_fence(
        &self,
        owner_generation: u64,
        catalog_revision: u64,
    ) -> Result<(), DurableError> {
        if self.manifest.fence.owner_generation != owner_generation {
            return Err(DurableError::Fenced);
        }
        if self.manifest.fence.catalog_revision != catalog_revision {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    pub fn group_replay_floor(
        &self,
        id: PublicationGroupId,
    ) -> Result<Option<Epoch>, DurableError> {
        self.manifest
            .publication_groups
            .get(&id)
            .map(|group| group.replay_floor)
            .ok_or(DurableError::UnknownPublicationGroup)
    }

    pub fn group_publications(&self, id: PublicationGroupId) -> &[Publication] {
        self.manifest
            .publication_groups
            .get(&id)
            .map_or(&[], |group| group.publications.as_slice())
    }

    pub fn group_published_upper(&self, id: PublicationGroupId) -> Option<Epoch> {
        self.manifest
            .publication_groups
            .get(&id)?
            .publications
            .last()
            .map(|publication| publication.upper)
    }

    pub fn group_slate_epoch(&self, id: PublicationGroupId) -> Option<u64> {
        self.manifest
            .publication_groups
            .get(&id)
            .map(|group| group.slate_epoch)
    }

    /// Register the immutable semantic descriptor for a publication group.
    /// Repeating the same descriptor is safe; a mismatch never mutates state.
    pub async fn register_publication_group(
        &mut self,
        id: PublicationGroupId,
        owner_generation: u64,
        members: &[PublicationViewDescriptor],
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        if owner_generation != self.manifest.fence.owner_generation {
            return Err(DurableError::Fenced);
        }
        if !self.manifest.publication_groups.contains_key(&id)
            && configured_publication_group_count(&self.manifest)
                >= self.limits.max_publication_groups
        {
            return Err(DurableError::ResourceLimit);
        }
        let requested_members = requested_member_map(members, self.limits)?;
        let Some(validated) = self.validated_group_bindings.get(&id) else {
            return Err(DurableError::Conflict);
        };
        let catalog_bindings = self
            .validated_catalog_bindings
            .get(&id)
            .ok_or(DurableError::Conflict)?;
        let catalog_bindings = clone_catalog_bindings(catalog_bindings, self.limits)?;
        if validated != &requested_members {
            return Err(DurableError::Conflict);
        }
        let descriptor = GroupDescriptor {
            catalog_revision: self.manifest.fence.catalog_revision,
            members: recovered_members_from_request(members)?,
        };
        let default_group = default_publication_group(self.scope);
        if id == default_group {
            if members.len() != 1 && self.manifest.plan_descriptor.is_some() {
                return Err(DurableError::IncompatiblePlan);
            }
            if let ([member], Some(root_descriptor)) =
                (members, self.manifest.plan_descriptor.as_deref())
                && root_descriptor != member.plan_descriptor.as_slice()
            {
                return Err(DurableError::IncompatiblePlan);
            }
        }
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            if self.manifest.fence.catalog_revision != descriptor.catalog_revision {
                return Err(DurableError::Conflict);
            }
            match self.manifest.publication_groups.get(&id) {
                Some(group) => {
                    if matches!(group.status, PublicationGroupStatus::Dropped { .. }) {
                        return Err(DurableError::GroupDropped);
                    }
                    let matches_request = group.descriptor.as_ref().is_some_and(|current| {
                        group_descriptor_matches_request(current, members)
                            && group.publications.iter().all(|publication| {
                                publication_matches_members(publication, members)
                            })
                            && group
                                .pending_publication
                                .as_ref()
                                .is_none_or(|publication| {
                                    publication_matches_members(publication, members)
                                })
                    });
                    if group.status != PublicationGroupStatus::Active && !matches_request {
                        return Err(DurableError::Conflict);
                    }
                    if matches_request
                        && group.descriptor.as_ref() == Some(&descriptor)
                        && catalog_group_matches(&self.manifest, id, &catalog_bindings)
                    {
                        return Ok(());
                    }
                }
                None => {
                    if configured_publication_group_count(&self.manifest)
                        >= self.limits.max_publication_groups
                    {
                        return Err(DurableError::ResourceLimit);
                    }
                }
            }
            let mut next = self.manifest.clone();
            let previous = next.publication_groups.get(&id).cloned();
            if id == default_group && members.len() == 1 && next.plan_descriptor.is_none() {
                let member = members.first().ok_or(DurableError::Corrupt)?;
                let mut root_descriptor = Vec::new();
                root_descriptor
                    .try_reserve_exact(member.plan_descriptor.len())
                    .map_err(|_| DurableError::ResourceLimit)?;
                root_descriptor.extend_from_slice(&member.plan_descriptor);
                next.plan_descriptor = Some(root_descriptor);
            }
            next.publication_groups.insert(
                id,
                PublicationGroup {
                    descriptor: Some(descriptor.clone()),
                    slate_epoch: previous.as_ref().map_or(0, |group| group.slate_epoch),
                    replay_floor: previous
                        .as_ref()
                        .map_or(Some(Epoch(0)), |group| group.replay_floor),
                    pending_publication: previous
                        .as_ref()
                        .and_then(|group| group.pending_publication.clone()),
                    publications: previous
                        .as_ref()
                        .map_or_else(Vec::new, |group| group.publications.clone()),
                    status: previous.map_or(PublicationGroupStatus::Active, |group| group.status),
                },
            );
            insert_catalog_group(&mut next, id, &catalog_bindings, self.limits)?;
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self
                        .manifest
                        .publication_groups
                        .get(&id)
                        .is_some_and(|group| group.descriptor.as_ref() == Some(&descriptor))
                        && catalog_group_matches(&self.manifest, id, &catalog_bindings)
                    {
                        return Ok(());
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Retire a publication group without deleting its published history.
    /// The expected head makes a retry of a lost response unambiguous.
    pub async fn drop_publication_group(
        &mut self,
        id: PublicationGroupId,
        owner_generation: u64,
        catalog_revision: u64,
        expected_parent: Option<PublicationId>,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            if self.manifest.fence.catalog_revision != catalog_revision {
                return Err(DurableError::Conflict);
            }
            let group = self.group(id)?;
            let descriptor = group
                .descriptor
                .as_ref()
                .ok_or(DurableError::UnknownPublicationGroup)?;
            if descriptor.catalog_revision != catalog_revision
                || group.publications.last().map(|publication| publication.id) != expected_parent
            {
                return Err(DurableError::Conflict);
            }
            if matches!(group.status, PublicationGroupStatus::Dropped { .. }) {
                return Ok(());
            }
            let previous_quarantine = match group.status {
                PublicationGroupStatus::Active => None,
                PublicationGroupStatus::Quarantined(quarantine) => Some(quarantine),
                PublicationGroupStatus::Dropped { .. } => return Ok(()),
            };
            let mut next = self.manifest.clone();
            let group = next
                .publication_groups
                .get_mut(&id)
                .ok_or(DurableError::UnknownPublicationGroup)?;
            group.status = PublicationGroupStatus::Dropped {
                previous_quarantine,
            };
            group.pending_publication = None;
            for schema in next.catalog.values_mut() {
                for view in schema.views.values_mut().filter(|view| view.group_id == id) {
                    view.dropped = true;
                }
            }
            let dropped_views = next
                .catalog
                .values()
                .flat_map(|schema| {
                    schema
                        .views
                        .values()
                        .filter(|view| view.group_id == id)
                        .map(|view| (schema.id, view.view_id))
                })
                .collect::<BTreeSet<_>>();
            if let Some(authorization) = next.authorization.as_mut() {
                let previous_grant_count = authorization.grants.len();
                authorization
                    .grants
                    .retain(|grant| !dropped_views.contains(&(grant.schema_id, grant.view_id)));
                if authorization.grants.len() != previous_grant_count {
                    next.fence.authorization_revision = next
                        .fence
                        .authorization_revision
                        .checked_add(1)
                        .ok_or(DurableError::ResourceLimit)?;
                }
            }
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self
                        .manifest
                        .publication_groups
                        .get(&id)
                        .is_some_and(|group| {
                            group.status
                                == PublicationGroupStatus::Dropped {
                                    previous_quarantine,
                                }
                                && group.descriptor.as_ref().is_some_and(|descriptor| {
                                    descriptor.catalog_revision == catalog_revision
                                })
                                && group.publications.last().map(|publication| publication.id)
                                    == expected_parent
                        })
                    {
                        return Ok(());
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Reserve an unpublished snapshot key. A takeover reuses the same
    /// immutable intent after recomputing and verifying its bytes.
    pub async fn reserve_publication(
        &mut self,
        publication: &Publication,
    ) -> Result<(String, u64), DurableError> {
        self.reserve_group_publication(default_publication_group(self.scope), publication)
            .await
    }

    pub async fn reserve_group_publication(
        &mut self,
        id: PublicationGroupId,
        publication: &Publication,
    ) -> Result<(String, u64), DurableError> {
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != publication.owner_generation {
                return Err(DurableError::Fenced);
            }
            let group = self.group(id)?;
            ensure_group_active(group)?;
            ensure_group_catalog_current(&self.manifest, group)?;
            if let Some(pending) = &group.pending_publication {
                if !same_publication_content(pending, publication) {
                    return Err(DurableError::Conflict);
                }
                return Ok((
                    pending.snapshot_key.clone(),
                    pending.staging_owner_generation,
                ));
            }
            validate_publication(
                &self.manifest,
                id,
                publication.parent,
                publication,
                self.limits,
            )?;
            let mut next = self.manifest.clone();
            let group = next
                .publication_groups
                .get_mut(&id)
                .ok_or(DurableError::UnknownPublicationGroup)?;
            if group.descriptor.is_none() {
                group.descriptor = Some(descriptor_from_publication(
                    self.manifest.fence.catalog_revision,
                    id,
                    publication,
                ));
            }
            group.pending_publication = Some(publication.clone());
            match self.commit_manifest(next).await {
                Ok(()) => {
                    return Ok((
                        publication.snapshot_key.clone(),
                        publication.staging_owner_generation,
                    ));
                }
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if let Some(pending) = self
                        .manifest
                        .publication_groups
                        .get(&id)
                        .and_then(|group| group.pending_publication.as_ref())
                    {
                        if same_publication_content(pending, publication) {
                            return Ok((
                                pending.snapshot_key.clone(),
                                pending.staging_owner_generation,
                            ));
                        }
                        return Err(DurableError::Conflict);
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Record the SlateDB writer epoch acquired by the current fenced owner.
    /// A crash between backend fencing and this root update is recovered by a
    /// bounded expected-epoch probe on the next activation.
    pub async fn record_slate_epoch(
        &mut self,
        owner_generation: u64,
        epoch: u64,
    ) -> Result<(), DurableError> {
        self.record_group_slate_epoch(
            default_publication_group(self.scope),
            owner_generation,
            epoch,
        )
        .await
    }

    pub async fn record_group_slate_epoch(
        &mut self,
        id: PublicationGroupId,
        owner_generation: u64,
        epoch: u64,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            let group = self.group(id)?;
            ensure_group_catalog_current(&self.manifest, group)?;
            if epoch == group.slate_epoch {
                return Ok(());
            }
            let max_advance =
                u64::try_from(self.limits.max_attempts).map_err(|_| DurableError::ResourceLimit)?;
            if epoch < group.slate_epoch
                || epoch
                    .checked_sub(group.slate_epoch)
                    .is_none_or(|advance| advance > max_advance)
            {
                return Err(DurableError::ResourceLimit);
            }
            let mut next = self.manifest.clone();
            next.publication_groups
                .get_mut(&id)
                .ok_or(DurableError::UnknownPublicationGroup)?
                .slate_epoch = epoch;
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self.group_slate_epoch(id) == Some(epoch)
                        && self.manifest.fence.owner_generation == owner_generation
                    {
                        return Ok(());
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Select one already-durable immutable snapshot from the same root that
    /// records accepted input. A stable id resolves a lost CAS response even
    /// if later input-only roots have advanced the manifest revision.
    pub async fn publish_cut(
        &mut self,
        db: &Db,
        expected_parent: Option<PublicationId>,
        publication: Publication,
    ) -> Result<Publication, DurableError> {
        self.publish_group_cut(
            default_publication_group(self.scope),
            db,
            expected_parent,
            publication,
        )
        .await
    }

    pub async fn publish_group_cut(
        &mut self,
        id: PublicationGroupId,
        db: &Db,
        expected_parent: Option<PublicationId>,
        publication: Publication,
    ) -> Result<Publication, DurableError> {
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            let group = self.group(id)?;
            if let Some(existing) = group
                .publications
                .iter()
                .find(|existing| existing.id == publication.id)
            {
                verify_staged_publication(
                    db,
                    self.scope,
                    id,
                    group.descriptor.as_ref().ok_or(DurableError::Conflict)?,
                    existing,
                    self.limits,
                )
                .await?;
                return if existing == &publication {
                    Ok(existing.clone())
                } else {
                    Err(DurableError::Conflict)
                };
            }
            ensure_group_active(group)?;
            validate_publication(
                &self.manifest,
                id,
                expected_parent,
                &publication,
                self.limits,
            )?;
            let pending = group
                .pending_publication
                .as_ref()
                .ok_or(DurableError::Conflict)?;
            if !same_publication_content(pending, &publication)
                || pending.snapshot_key != publication.snapshot_key
                || pending.staging_owner_generation != publication.staging_owner_generation
            {
                return Err(DurableError::Conflict);
            }
            verify_staged_publication(
                db,
                self.scope,
                id,
                group.descriptor.as_ref().ok_or(DurableError::Conflict)?,
                &publication,
                self.limits,
            )
            .await?;
            let mut next = self.manifest.clone();
            let next_group = next
                .publication_groups
                .get_mut(&id)
                .ok_or(DurableError::UnknownPublicationGroup)?;
            next_group
                .publications
                .try_reserve(1)
                .map_err(|_| DurableError::ResourceLimit)?;
            next_group.publications.push(publication.clone());
            next_group.pending_publication = None;
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(publication),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if let Some(existing) =
                        self.manifest.publication_groups.get(&id).and_then(|group| {
                            group
                                .publications
                                .iter()
                                .find(|existing| existing.id == publication.id)
                        })
                    {
                        return if existing == &publication {
                            Ok(existing.clone())
                        } else {
                            Err(DurableError::Conflict)
                        };
                    }
                    unknown = true;
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        if unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    /// Persist the group's first accepted-input failure at its current head.
    /// A lost response succeeds only if reread finds this exact durable state.
    #[allow(clippy::too_many_arguments)]
    pub async fn quarantine_group(
        &mut self,
        id: PublicationGroupId,
        owner_generation: u64,
        expected_parent: Option<PublicationId>,
        expected_plan_revision: u64,
        failed_epoch: Epoch,
        code: QuarantineCode,
        diagnostic_digest: [u8; 32],
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let expected_descriptor = self
            .group(id)?
            .descriptor
            .clone()
            .ok_or(DurableError::Conflict)?;
        let expected_catalog_revision = expected_descriptor.catalog_revision;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            if self.manifest.fence.catalog_revision != expected_catalog_revision {
                return Err(DurableError::Conflict);
            }
            let group = self.group(id)?;
            ensure_group_catalog_current(&self.manifest, group)?;
            let descriptor = group.descriptor.as_ref().ok_or(DurableError::Conflict)?;
            if descriptor != &expected_descriptor
                || group_descriptor_plan_revision(descriptor) != Some(expected_plan_revision)
            {
                return Err(DurableError::Conflict);
            }
            let head = group.publications.last().map(|publication| publication.id);
            if let PublicationGroupStatus::Quarantined(existing) = group.status
                && existing.failed_epoch == failed_epoch
                && existing.code == code
                && existing.diagnostic_digest == diagnostic_digest
                && head == expected_parent
            {
                return Ok(());
            }
            if group.status != PublicationGroupStatus::Active {
                return Err(DurableError::Conflict);
            }
            let published_upper = group
                .publications
                .last()
                .map(|publication| publication.upper)
                .unwrap_or(Epoch(0));
            if head != expected_parent
                || failed_epoch < published_upper
                || failed_epoch >= self.manifest.input_head
            {
                return Err(DurableError::Conflict);
            }
            let retained_until =
                retained_until(failed_epoch, self.limits.max_quarantine_retained_segments)?;
            let needed_slots = retained_until
                .0
                .checked_sub(self.manifest.input_head.0)
                .and_then(|remaining| usize::try_from(remaining).ok());
            let available_slots = self
                .limits
                .max_input_segments
                .saturating_sub(self.manifest.segments.len());
            let replay_state = if self.manifest.input_head >= retained_until
                || needed_slots.is_some_and(|needed| available_slots >= needed)
            {
                ReplayState::IncrementalRetained
            } else {
                ReplayState::BackfillRequired
            };
            let quarantine = Quarantine {
                failed_epoch,
                retained_until,
                code,
                diagnostic_digest,
                replay_state,
            };
            let mut next = self.manifest.clone();
            {
                let next_group = next
                    .publication_groups
                    .get_mut(&id)
                    .ok_or(DurableError::UnknownPublicationGroup)?;
                next_group.pending_publication = None;
                next_group.status = PublicationGroupStatus::Quarantined(quarantine);
                next_group.replay_floor =
                    (replay_state == ReplayState::IncrementalRetained).then_some(Epoch(0));
            }
            release_expired_group_floors(&mut next);
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self.group(id).is_ok_and(|group| {
                        group.status == PublicationGroupStatus::Quarantined(quarantine)
                            && group.publications.last().map(|publication| publication.id)
                                == expected_parent
                            && group.pending_publication.is_none()
                            && group.descriptor.as_ref() == Some(&expected_descriptor)
                    }) {
                        return Ok(());
                    }
                    self.poisoned = true;
                    return Err(DurableError::OutcomeUnknown);
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
        }
        Err(DurableError::Conflict)
    }

    /// Advance owner, catalog, or authorization generations after the caller
    /// authenticates the new values. A stale process cannot lower any fence.
    pub async fn advance_fence(&mut self, fence: Fence) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        if !fence_at_least(fence, self.manifest.fence) {
            return Err(DurableError::Fenced);
        }
        if fence == self.manifest.fence {
            return Ok(());
        }
        let mut next = self.manifest.clone();
        if fence.owner_generation > self.manifest.fence.owner_generation {
            // A higher owner generation is installed only after the predecessor drained or died.
            next.read_pins
                .retain(|_, pin| pin.owner_generation == fence.owner_generation);
        }
        next.fence = fence;
        self.persist_metadata(next).await
    }

    /// Register an authenticated client generation in the authoritative root.
    pub async fn register_generation(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let mut next = self.manifest.clone();
        if let Some(current) = next.clients.get(&client) {
            if generation < current.generation {
                return Err(DurableError::Admission(AdmissionError::Expired));
            }
            if generation == current.generation {
                return if current.closed {
                    Err(DurableError::Admission(AdmissionError::GenerationClosed))
                } else {
                    Ok(())
                };
            }
            next.clients.insert(
                client,
                Client {
                    generation,
                    replay_floor: Sequence(0),
                    closed: false,
                    outcomes: BTreeMap::new(),
                },
            );
        } else {
            if next.clients.len() >= self.limits.admission.max_clients {
                return Err(DurableError::ResourceLimit);
            }
            next.clients.insert(
                client,
                Client {
                    generation,
                    replay_floor: Sequence(0),
                    closed: false,
                    outcomes: BTreeMap::new(),
                },
            );
        }
        self.persist_metadata(next).await?;
        self.admission.register_generation(client, generation)?;
        Ok(())
    }

    pub async fn advance_replay_floor(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
        floor: Sequence,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let current = self
            .manifest
            .clients
            .get(&client)
            .ok_or(DurableError::Admission(AdmissionError::UnknownClient))?;
        check_generation(current, generation)?;
        if floor < current.replay_floor {
            return Err(DurableError::Admission(AdmissionError::Expired));
        }
        if floor == current.replay_floor {
            return Ok(());
        }
        let mut next = self.manifest.clone();
        let client_state = next.clients.get_mut(&client).ok_or(DurableError::Corrupt)?;
        client_state.outcomes = client_state.outcomes.split_off(&floor);
        client_state.replay_floor = floor;
        self.persist_metadata(next).await?;
        self.admission
            .advance_replay_floor(client, generation, floor)?;
        Ok(())
    }

    pub async fn close_generation(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
    ) -> Result<(), DurableError> {
        self.ensure_healthy()?;
        let current = self
            .manifest
            .clients
            .get(&client)
            .ok_or(DurableError::Admission(AdmissionError::UnknownClient))?;
        check_generation(current, generation)?;
        if current.closed {
            return Ok(());
        }
        let mut next = self.manifest.clone();
        next.clients
            .get_mut(&client)
            .ok_or(DurableError::Corrupt)?
            .closed = true;
        self.persist_metadata(next).await?;
        self.admission.close_generation(client, generation)?;
        Ok(())
    }

    /// Accept or durably reject one normalized transaction. The manifest/root
    /// CAS is the only acknowledgement point; upload success alone is not.
    pub async fn accept(&mut self, input: InputTransaction) -> Result<Outcome, DurableError> {
        self.accept_with_receipt(input)
            .await
            .map(|receipt| receipt.outcome)
    }

    /// Accept one complete source transaction using the existing per-client outcome window.
    pub async fn accept_source_with_receipt(
        &mut self,
        source_transaction: SourceTransactionIdentity,
        fence: Fence,
        schemas: Vec<RelationSchema>,
        changes: Vec<crate::PkChange>,
    ) -> Result<DurableInputReceipt, DurableError> {
        self.ensure_healthy()?;
        let identity = self.source_input_identity(source_transaction).await?;
        let input = InputTransaction {
            identity,
            fence,
            schemas,
            changes,
            source_transaction: Some(source_transaction),
        };
        self.accept_with_receipt_inner(input).await
    }

    /// Check an ordered source retry without assigning or accepting new input.
    pub async fn check_source_replay(
        &self,
        input: &InputTransaction,
    ) -> Result<Option<DurableInputReceipt>, DurableError> {
        self.ensure_healthy()?;
        let Some(source_transaction) = input.source_transaction else {
            return Err(DurableError::SourceIdentityMismatch);
        };
        if input.identity.client != source_transaction.source
            || input.identity.generation != source_transaction.incarnation
        {
            return Err(DurableError::SourceIdentityMismatch);
        }
        self.check_replay_size(input)?;
        let identity = self.source_input_identity(source_transaction).await?;
        self.check_replay_with_identity(input, identity)
    }

    async fn source_input_identity(
        &self,
        source_transaction: SourceTransactionIdentity,
    ) -> Result<InputIdentity, DurableError> {
        let transactions = self
            .source_transactions(source_transaction.source, source_transaction.incarnation)
            .await?;
        if let Some((_, identity)) = transactions
            .iter()
            .find(|(previous, _)| *previous == source_transaction)
        {
            return Ok(*identity);
        }
        if transactions.last().is_some_and(|(previous, _)| {
            source_transaction.commit_position <= previous.commit_position
        }) {
            return Err(DurableError::SourcePositionOutOfOrder);
        }
        Ok(InputIdentity {
            client: source_transaction.source,
            generation: source_transaction.incarnation,
            sequence: Sequence(
                u64::try_from(transactions.len()).map_err(|_| DurableError::ResourceLimit)?,
            ),
        })
    }

    /// Return the last accepted source position retained in the bounded input log.
    pub async fn latest_source_transaction(
        &self,
        source: ClientId,
        incarnation: ClientGeneration,
    ) -> Result<Option<SourceTransactionIdentity>, DurableError> {
        Ok(self
            .source_transactions(source, incarnation)
            .await?
            .last()
            .map(|(transaction, _)| *transaction))
    }

    async fn source_transactions(
        &self,
        source: ClientId,
        incarnation: ClientGeneration,
    ) -> Result<Vec<(SourceTransactionIdentity, InputIdentity)>, DurableError> {
        self.ensure_healthy()?;
        let client = self
            .manifest
            .clients
            .get(&source)
            .ok_or(DurableError::Admission(AdmissionError::UnknownClient))?;
        check_generation(client, incarnation)?;
        // shortcut: scan the bounded input log; persist a source cursor before raising its cap.
        let mut transactions = Vec::new();
        transactions
            .try_reserve_exact(self.manifest.segments.len())
            .map_err(|_| DurableError::ResourceLimit)?;
        let mut last_position = None;
        for reference in &self.manifest.segments {
            let expected_position =
                usize::try_from(reference.position.0).map_err(|_| DurableError::ResourceLimit)?;
            let input = read_segment_reference(
                &self.store,
                &self.root_path,
                self.scope,
                self.manifest.fence,
                self.limits,
                expected_position,
                reference,
            )
            .await?
            .input;
            let Some(previous) = input.source_transaction else {
                continue;
            };
            if previous.source != source || previous.incarnation != incarnation {
                continue;
            }
            if input.identity.sequence
                != Sequence(
                    u64::try_from(transactions.len()).map_err(|_| DurableError::ResourceLimit)?,
                )
                || last_position.is_some_and(|position| previous.commit_position <= position)
            {
                return Err(DurableError::Corrupt);
            }
            last_position = Some(previous.commit_position);
            transactions.push((previous, input.identity));
        }
        Ok(transactions)
    }

    /// Return a previously recorded outcome without modifying metadata. This
    /// lets the runtime avoid preparing an epoch for an identity replay.
    pub fn check_replay(
        &self,
        input: &InputTransaction,
    ) -> Result<Option<DurableInputReceipt>, DurableError> {
        self.ensure_healthy()?;
        self.check_replay_with_identity(input, input.identity)
    }

    fn check_replay_with_identity(
        &self,
        input: &InputTransaction,
        identity: InputIdentity,
    ) -> Result<Option<DurableInputReceipt>, DurableError> {
        self.check_replay_size(input)?;
        validate_source_identity(input)?;
        let payload = encode_payload(input, self.limits.max_segment_bytes)?;
        let digest = PayloadDigest(Sha256::digest(payload).into());
        match self.recorded(identity, digest)? {
            Some(outcome) => Ok(Some(DurableInputReceipt {
                identity,
                digest,
                outcome,
            })),
            None if input.fence != self.manifest.fence => Err(DurableError::Fenced),
            None => Ok(None),
        }
    }

    fn check_replay_size(&self, input: &InputTransaction) -> Result<(), DurableError> {
        if input.changes.len() > self.limits.admission.max_changes_per_transaction
            || transaction_bytes(&input.changes, input.changes.capacity())
                .is_none_or(|bytes| bytes > self.limits.admission.max_transaction_bytes)
        {
            return Err(DurableError::ResourceLimit);
        }
        Ok(())
    }

    /// Look up one still-retained durable outcome without resubmitting its payload.
    pub fn lookup_receipt(
        &self,
        identity: InputIdentity,
    ) -> Result<Option<DurableInputReceipt>, DurableError> {
        self.ensure_healthy()?;
        let client = self
            .manifest
            .clients
            .get(&identity.client)
            .ok_or(DurableError::Admission(AdmissionError::UnknownClient))?;
        check_generation(client, identity.generation)?;
        if identity.sequence < client.replay_floor {
            return Err(DurableError::Admission(AdmissionError::Expired));
        }
        Ok(client
            .outcomes
            .get(&identity.sequence)
            .map(|recorded| DurableInputReceipt {
                identity,
                digest: recorded.digest,
                outcome: recorded.outcome,
            }))
    }

    /// Read a still-retained accepted payload so a caller can reconstruct an
    /// identical retry without deriving preimages from the already-updated PK index.
    pub async fn accepted_input_for_identity(
        &self,
        identity: InputIdentity,
    ) -> Result<Option<InputTransaction>, DurableError> {
        let Some(receipt) = self.lookup_receipt(identity)? else {
            return Ok(None);
        };
        let Outcome::Accepted { position } = receipt.outcome else {
            return Ok(None);
        };
        let Some(reference) = self
            .manifest
            .segments
            .iter()
            .find(|reference| reference.identity == identity)
        else {
            return Ok(None);
        };
        if reference.position != position || reference.digest != receipt.digest {
            return Err(DurableError::Corrupt);
        }
        let expected_position =
            usize::try_from(position.0).map_err(|_| DurableError::ResourceLimit)?;
        let segment = read_segment_reference(
            &self.store,
            &self.root_path,
            self.scope,
            self.manifest.fence,
            self.limits,
            expected_position,
            reference,
        )
        .await?;
        Ok(Some(segment.input))
    }

    /// Accept a caller-sequenced transaction; source-tagged inputs use the ordered source path.
    pub async fn accept_with_receipt(
        &mut self,
        input: InputTransaction,
    ) -> Result<DurableInputReceipt, DurableError> {
        if input.source_transaction.is_some() {
            validate_source_identity(&input)?;
            return Err(DurableError::SourceIdentityRequiresOrderedAdmission);
        }
        self.accept_with_receipt_inner(input).await
    }

    async fn accept_with_receipt_inner(
        &mut self,
        mut input: InputTransaction,
    ) -> Result<DurableInputReceipt, DurableError> {
        self.ensure_healthy()?;
        if input.changes.len() > self.limits.admission.max_changes_per_transaction
            || transaction_bytes(&input.changes, input.changes.capacity())
                .is_none_or(|bytes| bytes > self.limits.admission.max_transaction_bytes)
        {
            return Err(DurableError::ResourceLimit);
        }
        validate_source_identity(&input)?;
        input.schemas.sort_by_key(|schema| schema.relation);
        input.changes.sort_by(|a, b| {
            a.key
                .cmp(&b.key)
                .then_with(|| a.before.cmp(&b.before))
                .then_with(|| a.after.cmp(&b.after))
        });
        let payload = encode_payload(&input, self.limits.max_segment_bytes)?;
        let digest = PayloadDigest(Sha256::digest(&payload).into());
        let identity = input.identity;
        let fence = input.fence;
        if let Some(outcome) = self.recorded(identity, digest)? {
            return Ok(DurableInputReceipt {
                identity,
                digest,
                outcome,
            });
        }
        if fence != self.manifest.fence {
            return Err(DurableError::Fenced);
        }
        let schema_rejection = validate_input(&input).err();
        let mut last_commit_unknown = false;
        for _ in 0..self.limits.max_attempts {
            let transaction = Transaction {
                request: identity.request(),
                digest,
                changes: try_clone_changes(&input.changes)?,
            };
            let prepared = match schema_rejection {
                Some(reason) => self.admission.prepare_rejection(transaction, reason)?,
                None => self.admission.prepare(transaction)?,
            };
            let (prepared, outcome) = match prepared {
                PrepareResult::Replay(outcome) => {
                    return Ok(DurableInputReceipt {
                        identity,
                        digest,
                        outcome,
                    });
                }
                PrepareResult::New(prepared) => {
                    let outcome = prepared.outcome;
                    (prepared, outcome)
                }
            };
            let mut next = self.manifest.clone();
            record_outcome(&mut next, identity, digest, outcome, self.limits)?;
            if let Outcome::Accepted { position } = outcome {
                // shortcut: cap the input log at max_input_segments until the selected layout adds registered PK checkpoints.
                if next.segments.len() >= self.limits.max_input_segments {
                    return Err(DurableError::ResourceLimit);
                }
                let segment = encode_segment(
                    self.scope,
                    fence,
                    identity,
                    position,
                    digest,
                    &payload,
                    self.limits.max_segment_bytes,
                )?;
                let checksum = checksum(&segment)?;
                let path = segment_path(
                    &self.root_path,
                    fence,
                    identity,
                    self.manifest.revision,
                    position,
                    digest,
                );
                self.put_immutable(&path, &segment).await?;
                next.segments.push(SegmentRef {
                    path: path.to_string(),
                    size: segment.len(),
                    attempt_revision: self.manifest.revision,
                    position,
                    identity,
                    digest,
                    checksum,
                });
                next.input_head = position.checked_next().ok_or(DurableError::ResourceLimit)?;
                release_expired_group_floors(&mut next);
            }
            match self.commit_manifest(next).await {
                Ok(()) => {
                    if self.admission.commit(prepared).is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    return Ok(DurableInputReceipt {
                        identity,
                        digest,
                        outcome,
                    });
                }
                Err(CommitError::Conflict) => {
                    if let Err(error) = self.refresh().await {
                        self.poisoned = true;
                        return Err(error);
                    }
                    last_commit_unknown = false;
                }
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    match self.recorded(input.identity, digest)? {
                        Some(outcome) => {
                            return Ok(DurableInputReceipt {
                                identity,
                                digest,
                                outcome,
                            });
                        }
                        None => last_commit_unknown = true,
                    }
                }
                Err(CommitError::Failed(error)) => return Err(error),
            }
            if self.manifest.fence != fence {
                return Err(DurableError::Fenced);
            }
        }
        if last_commit_unknown {
            Err(DurableError::OutcomeUnknown)
        } else {
            Err(DurableError::Conflict)
        }
    }

    fn ensure_healthy(&self) -> Result<(), DurableError> {
        if self.poisoned {
            Err(DurableError::OutcomeUnknown)
        } else {
            Ok(())
        }
    }

    fn group(&self, id: PublicationGroupId) -> Result<&PublicationGroup, DurableError> {
        self.manifest
            .publication_groups
            .get(&id)
            .ok_or(DurableError::UnknownPublicationGroup)
    }

    fn recorded(
        &self,
        identity: InputIdentity,
        digest: PayloadDigest,
    ) -> Result<Option<Outcome>, DurableError> {
        let Some(client) = self.manifest.clients.get(&identity.client) else {
            return Err(DurableError::Admission(AdmissionError::UnknownClient));
        };
        check_generation(client, identity.generation)?;
        if identity.sequence < client.replay_floor {
            return Err(DurableError::Admission(AdmissionError::Expired));
        }
        match client.outcomes.get(&identity.sequence) {
            Some(recorded) if recorded.digest == digest => Ok(Some(recorded.outcome)),
            Some(_) => Err(DurableError::Admission(AdmissionError::IdentityConflict)),
            None => Ok(None),
        }
    }

    async fn create_root(&mut self) -> Result<(), DurableError> {
        let (manifest_path, manifest_digest, manifest_bytes) =
            self.encode_manifest(&self.manifest)?;
        self.put_immutable(&Path::from(manifest_path.clone()), &manifest_bytes)
            .await?;
        let root = encode_root(
            &Root {
                scope: self.scope,
                revision: self.manifest.revision,
                manifest_path,
                manifest_digest,
            },
            self.limits.max_manifest_bytes,
        )?;
        let result = self
            .store
            .put_opts(&self.root_path, root.into(), PutMode::Create.into())
            .await
            .map_err(DurableError::Storage)?;
        self.root_version = UpdateVersion {
            e_tag: result.e_tag,
            version: result.version,
        };
        if self.root_version.e_tag.is_none() && self.root_version.version.is_none() {
            return Err(DurableError::Corrupt);
        }
        Ok(())
    }

    async fn persist_metadata(&mut self, next: Manifest) -> Result<(), DurableError> {
        match self.commit_manifest(next).await {
            Ok(()) => Ok(()),
            Err(CommitError::Conflict) => {
                self.refresh().await?;
                Err(DurableError::Conflict)
            }
            Err(CommitError::Unknown) => {
                self.refresh()
                    .await
                    .map_err(|_| DurableError::OutcomeUnknown)?;
                Err(DurableError::OutcomeUnknown)
            }
            Err(CommitError::Failed(error)) => Err(error),
        }
    }

    async fn commit_manifest(&mut self, mut next: Manifest) -> Result<(), CommitError> {
        next.revision = self
            .manifest
            .revision
            .checked_add(1)
            .ok_or(CommitError::Failed(DurableError::ResourceLimit))?;
        if next.scope != self.scope || !fence_at_least(next.fence, self.manifest.fence) {
            return Err(CommitError::Failed(DurableError::Fenced));
        }
        validate_publication_history(&next, self.limits).map_err(CommitError::Failed)?;
        if let Some(authorization) = &next.authorization {
            validate_authorization_state(authorization, &next, self.limits)
                .map_err(CommitError::Failed)?;
        }
        let (manifest_path, manifest_digest, manifest_bytes) =
            self.encode_manifest(&next).map_err(CommitError::Failed)?;
        self.put_immutable(&Path::from(manifest_path.clone()), &manifest_bytes)
            .await
            .map_err(CommitError::Failed)?;
        let root_bytes = encode_root(
            &Root {
                scope: self.scope,
                revision: next.revision,
                manifest_path,
                manifest_digest,
            },
            self.limits.max_manifest_bytes,
        )
        .map_err(CommitError::Failed)?;
        let options = PutMode::Update(self.root_version.clone()).into();
        match self
            .store
            .put_opts(&self.root_path, root_bytes.into(), options)
            .await
        {
            Ok(result) => {
                let version = UpdateVersion {
                    e_tag: result.e_tag,
                    version: result.version,
                };
                if version.e_tag.is_none() && version.version.is_none() {
                    return Err(CommitError::Unknown);
                }
                self.root_version = version;
                self.manifest = next;
                Ok(())
            }
            Err(object_store::Error::Precondition { .. }) => Err(CommitError::Conflict),
            Err(_) => Err(CommitError::Unknown),
        }
    }

    fn encode_manifest(
        &self,
        manifest: &Manifest,
    ) -> Result<(String, [u8; 32], Vec<u8>), DurableError> {
        let bytes = encode_manifest(manifest, self.limits.max_manifest_bytes)?;
        let digest = checksum(&bytes)?;
        let path = manifest_path(&self.root_path, manifest.revision, digest);
        Ok((path, digest, bytes))
    }

    async fn put_immutable(&self, path: &Path, bytes: &[u8]) -> Result<(), DurableError> {
        match self
            .store
            .put_opts(path, bytes.to_vec().into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. })
            | Err(object_store::Error::Precondition { .. }) => {
                let existing = self.read_bounded(path, bytes.len()).await?;
                if existing == bytes {
                    Ok(())
                } else {
                    Err(DurableError::Corrupt)
                }
            }
            Err(error) => Err(DurableError::Storage(error)),
        }
    }

    async fn read_bounded(&self, path: &Path, limit: usize) -> Result<Bytes, DurableError> {
        let result = self.store.get(path).await.map_err(DurableError::Storage)?;
        if usize::try_from(result.meta.size).map_or(true, |size| size > limit) {
            return Err(DurableError::ResourceLimit);
        }
        collect_bounded(result, limit, DurableError::ResourceLimit).await
    }

    async fn refresh(&mut self) -> Result<(), DurableError> {
        self.refresh_with_replay().await.map(|_| ())
    }

    async fn refresh_with_replay(&mut self) -> Result<Vec<AcceptedInput>, DurableError> {
        let (manifest, root_version, admission, accepted) =
            Self::load(&self.store, &self.root_path, self.scope, self.limits)
                .await
                .map_err(|error| match error {
                    LoadError::Missing => DurableError::Corrupt,
                    LoadError::Storage(error) => DurableError::Storage(error),
                    LoadError::Invalid(error) => error,
                })?;
        self.manifest = manifest;
        self.root_version = root_version;
        self.admission = admission;
        self.poisoned = false;
        Ok(accepted)
    }

    async fn load(
        store: &Arc<dyn ObjectStore>,
        root_path: &Path,
        expected_scope: Scope,
        limits: DurableLimits,
    ) -> Result<(Manifest, UpdateVersion, Admission, Vec<AcceptedInput>), LoadError> {
        let root_result = match store.get(root_path).await {
            Ok(value) => value,
            Err(object_store::Error::NotFound { .. }) => return Err(LoadError::Missing),
            Err(error) => return Err(LoadError::Storage(error)),
        };
        if usize::try_from(root_result.meta.size).map_or(true, |size| size > root_limit(limits)) {
            return Err(LoadError::Invalid(DurableError::ResourceLimit));
        }
        let root_version = UpdateVersion {
            e_tag: root_result.meta.e_tag.clone(),
            version: root_result.meta.version.clone(),
        };
        if root_version.e_tag.is_none() && root_version.version.is_none() {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let root_bytes =
            collect_bounded(root_result, root_limit(limits), DurableError::ResourceLimit)
                .await
                .map_err(load_error)?;
        let root = decode_root(&root_bytes, root_limit(limits)).map_err(LoadError::Invalid)?;
        drop(root_bytes);
        if root.scope != expected_scope {
            return Err(LoadError::Invalid(DurableError::WrongScope));
        }
        if root.manifest_path != manifest_path(root_path, root.revision, root.manifest_digest) {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let manifest_path = Path::from(root.manifest_path);
        let manifest_result = store
            .get(&manifest_path)
            .await
            .map_err(LoadError::Storage)?;
        if usize::try_from(manifest_result.meta.size)
            .map_or(true, |size| size > limits.max_manifest_bytes)
        {
            return Err(LoadError::Invalid(DurableError::ResourceLimit));
        }
        let manifest_bytes = collect_bounded(
            manifest_result,
            limits.max_manifest_bytes,
            DurableError::ResourceLimit,
        )
        .await
        .map_err(load_error)?;
        if checksum(&manifest_bytes).map_err(LoadError::Invalid)? != root.manifest_digest {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let manifest = decode_manifest(&manifest_bytes, limits).map_err(LoadError::Invalid)?;
        drop(manifest_bytes);
        if manifest.scope != expected_scope || manifest.revision != root.revision {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let mut decoded = Vec::new();
        decoded
            .try_reserve_exact(manifest.segments.len())
            .map_err(|_| LoadError::Invalid(DurableError::ResourceLimit))?;
        for (expected_position, reference) in manifest.segments.iter().enumerate() {
            let segment = read_segment_reference(
                store,
                root_path,
                expected_scope,
                manifest.fence,
                limits,
                expected_position,
                reference,
            )
            .await
            .map_err(|error| match error {
                DurableError::Storage(error) => LoadError::Storage(error),
                error => LoadError::Invalid(error),
            })?;
            decoded.push(segment);
        }
        if manifest.input_head.0 != manifest.segments.len() as u64 {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let admission =
            restore_admission(&manifest, &decoded, limits.admission).map_err(LoadError::Invalid)?;
        let mut accepted = Vec::new();
        accepted
            .try_reserve_exact(decoded.len())
            .map_err(|_| LoadError::Invalid(DurableError::ResourceLimit))?;
        for segment in decoded {
            accepted.push(AcceptedInput {
                position: segment.position,
                digest: segment.digest,
                input: segment.input,
            });
        }
        Ok((manifest, root_version, admission, accepted))
    }

    async fn load_manifest_only(
        store: &Arc<dyn ObjectStore>,
        root_path: &Path,
        expected_scope: Scope,
        limits: DurableLimits,
    ) -> Result<Option<Manifest>, DurableError> {
        let root_result = match store.get(root_path).await {
            Ok(value) => value,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(DurableError::Storage(error)),
        };
        if usize::try_from(root_result.meta.size).map_or(true, |size| size > root_limit(limits)) {
            return Err(DurableError::ResourceLimit);
        }
        if root_result.meta.e_tag.is_none() && root_result.meta.version.is_none() {
            return Err(DurableError::Corrupt);
        }
        let root_bytes =
            collect_bounded(root_result, root_limit(limits), DurableError::ResourceLimit).await?;
        let root = decode_root(&root_bytes, root_limit(limits))?;
        drop(root_bytes);
        if root.scope != expected_scope {
            return Err(DurableError::WrongScope);
        }
        if root.manifest_path != manifest_path(root_path, root.revision, root.manifest_digest) {
            return Err(DurableError::Corrupt);
        }
        let path = Path::from(root.manifest_path);
        let result = store.get(&path).await.map_err(DurableError::Storage)?;
        if usize::try_from(result.meta.size).map_or(true, |size| size > limits.max_manifest_bytes) {
            return Err(DurableError::ResourceLimit);
        }
        let bytes = collect_bounded(
            result,
            limits.max_manifest_bytes,
            DurableError::ResourceLimit,
        )
        .await?;
        if checksum(&bytes)? != root.manifest_digest {
            return Err(DurableError::Corrupt);
        }
        let manifest = decode_manifest(&bytes, limits)?;
        drop(bytes);
        if manifest.scope != expected_scope || manifest.revision != root.revision {
            return Err(DurableError::Corrupt);
        }
        Ok(Some(manifest))
    }
}

fn group_plan_descriptors(
    manifest: &Manifest,
    limits: DurableLimits,
) -> Result<Vec<PublicationGroupPlanDescriptor>, DurableError> {
    let mut result = Vec::new();
    result
        .try_reserve_exact(manifest.publication_groups.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    for &group_id in manifest.publication_groups.keys() {
        if let Some(descriptor) = group_plan_descriptor(manifest, group_id, limits)? {
            result.push(descriptor);
        }
    }
    Ok(result)
}

fn group_plan_descriptor(
    manifest: &Manifest,
    group_id: PublicationGroupId,
    limits: DurableLimits,
) -> Result<Option<PublicationGroupPlanDescriptor>, DurableError> {
    let default_id = default_publication_group(manifest.scope);
    let root_descriptor = manifest.plan_descriptor.as_deref();
    let group = manifest
        .publication_groups
        .get(&group_id)
        .ok_or(DurableError::UnknownPublicationGroup)?;
    let mut members = match &group.descriptor {
        Some(descriptor) => clone_recovered_members(&descriptor.members)?,
        None => BTreeMap::new(),
    };
    if members.is_empty()
        && group_id == default_id
        && let Some(publication) = group.publications.last()
    {
        members.insert(
            ViewId(group_id.0),
            recovered_member_from_publication(ViewId(group_id.0), publication),
        );
    }
    if members.is_empty() && group_id == default_id && root_descriptor.is_some() {
        members.insert(
            ViewId(group_id.0),
            RecoveredPublicationViewDescriptor {
                view_id: ViewId(group_id.0),
                plan_revision: None,
                plan_digest: None,
                schema_revision: None,
                schema_digest: None,
                input_schema_digest: None,
                plan_descriptor: root_descriptor.map(copy_bounded).transpose()?,
            },
        );
    }
    if group_id == default_id && members.len() == 1 {
        let member = members.values_mut().next().ok_or(DurableError::Corrupt)?;
        if let (Some(root), Some(member_bytes)) =
            (root_descriptor, member.plan_descriptor.as_deref())
            && root != member_bytes
        {
            return Err(DurableError::IncompatiblePlan);
        }
        if member.plan_descriptor.is_none() {
            member.plan_descriptor = root_descriptor.map(copy_bounded).transpose()?;
        }
    }
    let has_saved_plan = !members.is_empty()
        && members.values().all(|member| {
            member
                .plan_descriptor
                .as_ref()
                .is_some_and(|bytes| !bytes.is_empty())
        });
    if !has_saved_plan {
        if !group.publications.is_empty() || group.pending_publication.is_some() {
            return Err(DurableError::IncompatiblePlan);
        }
        return Ok(None);
    }
    for member in members.values_mut() {
        let bytes = member
            .plan_descriptor
            .as_ref()
            .ok_or(DurableError::IncompatiblePlan)?;
        if bytes.len() > limits.max_manifest_bytes {
            return Err(DurableError::ResourceLimit);
        }
        let mut copy = Vec::new();
        copy.try_reserve_exact(bytes.len())
            .map_err(|_| DurableError::ResourceLimit)?;
        copy.extend_from_slice(bytes);
        member.plan_descriptor = Some(copy);
    }
    Ok(Some(PublicationGroupPlanDescriptor {
        group_id,
        members,
        status: group.status,
    }))
}

fn group_publication_descriptor(
    manifest: &Manifest,
    group_id: PublicationGroupId,
) -> Result<Option<PublicationGroupPlanDescriptor>, DurableError> {
    let group = manifest
        .publication_groups
        .get(&group_id)
        .ok_or(DurableError::UnknownPublicationGroup)?;
    let mut members = BTreeMap::new();
    if let Some(descriptor) = &group.descriptor {
        for (&view_id, member) in &descriptor.members {
            members.insert(
                view_id,
                RecoveredPublicationViewDescriptor {
                    view_id: member.view_id,
                    plan_revision: member.plan_revision,
                    plan_digest: member.plan_digest,
                    schema_revision: member.schema_revision,
                    schema_digest: member.schema_digest,
                    input_schema_digest: member.input_schema_digest,
                    plan_descriptor: None,
                },
            );
        }
    } else if group_id == default_publication_group(manifest.scope)
        && let Some(publication) = group.publications.last()
    {
        members.insert(
            ViewId(group_id.0),
            recovered_member_from_publication(ViewId(group_id.0), publication),
        );
    }
    if members.is_empty() {
        return Ok(None);
    }
    Ok(Some(PublicationGroupPlanDescriptor {
        group_id,
        members,
        status: group.status,
    }))
}

fn durable_group_snapshot(
    manifest: &Manifest,
    group_id: PublicationGroupId,
    limits: DurableLimits,
) -> Result<Option<DurablePublicationGroupSnapshot>, DurableError> {
    let Some(plan) = group_publication_descriptor(manifest, group_id)? else {
        return Ok(None);
    };
    let group = manifest
        .publication_groups
        .get(&group_id)
        .ok_or(DurableError::Corrupt)?;
    Ok(Some(DurablePublicationGroupSnapshot {
        revision: manifest.revision,
        fence: manifest.fence,
        input_head: manifest.input_head,
        plan,
        publications: clone_publications(&group.publications, limits)?,
    }))
}

fn clone_publications(
    publications: &[Publication],
    limits: DurableLimits,
) -> Result<Vec<Publication>, DurableError> {
    let max_publications = limits
        .max_input_segments
        .checked_add(1)
        .ok_or(DurableError::ResourceLimit)?;
    if publications.len() > max_publications {
        return Err(DurableError::ResourceLimit);
    }
    let mut copied = Vec::new();
    copied
        .try_reserve_exact(publications.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    for publication in publications {
        let snapshot_key = copy_bounded(publication.snapshot_key.as_bytes())?;
        copied.push(Publication {
            id: publication.id,
            parent: publication.parent,
            upper: publication.upper,
            owner_generation: publication.owner_generation,
            staging_owner_generation: publication.staging_owner_generation,
            plan_revision: publication.plan_revision,
            plan_digest: publication.plan_digest,
            schema_revision: publication.schema_revision,
            schema_digest: publication.schema_digest,
            snapshot_key: String::from_utf8(snapshot_key).map_err(|_| DurableError::Corrupt)?,
            snapshot_bytes: publication.snapshot_bytes,
            snapshot_digest: publication.snapshot_digest,
        });
    }
    Ok(copied)
}

fn empty_manifest(scope: Scope, fence: Fence) -> Manifest {
    Manifest {
        scope,
        fence,
        revision: 0,
        input_head: Epoch(0),
        plan_descriptor: None,
        clients: BTreeMap::new(),
        segments: Vec::new(),
        publication_groups: BTreeMap::from([(
            default_publication_group(scope),
            PublicationGroup {
                descriptor: None,
                slate_epoch: 0,
                replay_floor: Some(Epoch(0)),
                pending_publication: None,
                publications: Vec::new(),
                status: PublicationGroupStatus::Active,
            },
        )]),
        catalog: BTreeMap::new(),
        read_pins: BTreeMap::new(),
        authorization: None,
    }
}

fn validate_requested_group_count(
    groups: &[PublicationGroupRequest],
    limits: DurableLimits,
) -> Result<(), DurableError> {
    if groups.len() > limits.max_publication_groups {
        return Err(DurableError::ResourceLimit);
    }
    let mut ids = std::collections::BTreeSet::new();
    for group in groups {
        if !ids.insert(group.group_id) {
            return Err(DurableError::Corrupt);
        }
        requested_member_map(&group.members, limits)?;
        if !group.catalog_bindings.is_empty() && group.catalog_bindings.len() != group.members.len()
        {
            return Err(DurableError::Conflict);
        }
    }
    Ok(())
}

fn configured_publication_group_count(manifest: &Manifest) -> usize {
    manifest
        .publication_groups
        .values()
        .filter(|group| group.descriptor.is_some())
        .count()
}

fn validate_requested_groups(
    manifest: &Manifest,
    scope: Scope,
    fence: Fence,
    limits: DurableLimits,
    groups: &[PublicationGroupRequest],
    accepted: &[AcceptedInput],
) -> Result<(), DurableError> {
    validate_requested_group_count(groups, limits)?;
    validate_requested_catalog(manifest, groups, limits)?;
    if configured_publication_group_count(manifest) > limits.max_publication_groups
        || !manifest
            .publication_groups
            .contains_key(&default_publication_group(scope))
    {
        return Err(DurableError::Corrupt);
    }
    let default_id = default_publication_group(scope);
    let mut accepted_bindings = Vec::new();
    accepted_bindings
        .try_reserve_exact(accepted.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    for input in accepted {
        accepted_bindings.push(input_schema_digest(
            &input.input.schemas,
            limits.max_segment_bytes,
        )?);
    }
    let requested_ids = groups
        .iter()
        .map(|group| group.group_id)
        .collect::<std::collections::BTreeSet<_>>();
    if groups
        .iter()
        .flat_map(|group| &group.members)
        .any(|member| {
            manifest.publication_groups.values().any(|stored| {
                matches!(stored.status, PublicationGroupStatus::Dropped { .. })
                    && stored
                        .descriptor
                        .as_ref()
                        .is_some_and(|descriptor| descriptor.members.contains_key(&member.view_id))
            })
        })
    {
        return Err(DurableError::IncompatiblePlan);
    }
    if !requested_ids.is_empty()
        && manifest
            .publication_groups
            .iter()
            .any(|(id, group)| match group.status {
                PublicationGroupStatus::Dropped { .. } => requested_ids.contains(id),
                PublicationGroupStatus::Active | PublicationGroupStatus::Quarantined(_) => {
                    group.descriptor.is_some() && !requested_ids.contains(id)
                }
            })
    {
        return Err(DurableError::IncompatiblePlan);
    }
    for request in groups {
        let members = requested_member_map(&request.members, limits)?;
        if accepted_bindings.iter().any(|accepted_digest| {
            members
                .values()
                .any(|member| member.input_schema_digest != *accepted_digest)
        }) {
            return Err(DurableError::IncompatiblePlan);
        }
        if request.group_id == default_id {
            let default_group = manifest
                .publication_groups
                .get(&default_id)
                .ok_or(DurableError::Corrupt)?;
            if default_group.descriptor.is_some()
                && default_plan_is_unbound(manifest, default_group)
            {
                return Err(DurableError::IncompatiblePlan);
            }
            if members.len() != 1 && manifest.plan_descriptor.is_some() {
                return Err(DurableError::IncompatiblePlan);
            }
            if let ([member], Some(stored)) = (
                request.members.as_slice(),
                manifest.plan_descriptor.as_deref(),
            ) && stored != member.plan_descriptor.as_slice()
            {
                return Err(DurableError::IncompatiblePlan);
            }
        }
        match manifest.publication_groups.get(&request.group_id) {
            Some(group)
                if group_matches_request(
                    group,
                    request.group_id,
                    default_id,
                    fence.catalog_revision,
                    &request.members,
                ) => {}
            Some(_) => return Err(DurableError::IncompatiblePlan),
            None => {}
        }
    }
    let configured = manifest
        .publication_groups
        .iter()
        .filter(|(_, group)| group.descriptor.is_some())
        .map(|(&id, _)| id)
        .chain(groups.iter().map(|group| group.group_id))
        .collect::<std::collections::BTreeSet<_>>();
    if configured.len() > limits.max_publication_groups {
        return Err(DurableError::ResourceLimit);
    }
    Ok(())
}

fn requested_group_bindings(
    groups: &[PublicationGroupRequest],
    limits: DurableLimits,
) -> Result<BTreeMap<PublicationGroupId, BTreeMap<ViewId, PublicationViewDescriptor>>, DurableError>
{
    groups
        .iter()
        .map(|group| {
            Ok((
                group.group_id,
                requested_member_map(&group.members, limits)?,
            ))
        })
        .collect()
}

fn requested_catalog_bindings(
    groups: &[PublicationGroupRequest],
    limits: DurableLimits,
) -> Result<BTreeMap<PublicationGroupId, Vec<CatalogViewBinding>>, DurableError> {
    let mut result = BTreeMap::new();
    for group in groups {
        let bindings = clone_catalog_bindings(&group.catalog_bindings, limits)?;
        if result.insert(group.group_id, bindings).is_some() {
            return Err(DurableError::Corrupt);
        }
    }
    Ok(result)
}

fn clone_catalog_bindings(
    bindings: &[CatalogViewBinding],
    limits: DurableLimits,
) -> Result<Vec<CatalogViewBinding>, DurableError> {
    if bindings.len() > limits.max_group_members {
        return Err(DurableError::ResourceLimit);
    }
    let mut copied = Vec::new();
    copied
        .try_reserve_exact(bindings.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    for binding in bindings {
        copied.push(CatalogViewBinding {
            schema_id: binding.schema_id,
            schema_name: copy_catalog_name(&binding.schema_name)?,
            view_name: copy_catalog_name(&binding.view_name)?,
            view_id: binding.view_id,
        });
    }
    Ok(copied)
}

fn catalog_entry_limit(limits: DurableLimits) -> Result<usize, DurableError> {
    limits
        .max_publication_groups
        .checked_mul(limits.max_group_members)
        .ok_or(DurableError::ResourceLimit)
}

fn validate_catalog_name(name: &str) -> Result<(), DurableError> {
    if name.is_empty() || name.len() > MAX_CATALOG_NAME_BYTES || name.contains('\0') {
        return Err(DurableError::IncompatiblePlan);
    }
    Ok(())
}

fn validate_principal(name: &str) -> Result<(), DurableError> {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return Err(DurableError::IncompatiblePlan);
    };
    if name.len() > MAX_CATALOG_NAME_BYTES
        || !(first == b'_' || first.is_ascii_lowercase())
        || bytes.any(|byte| !(byte == b'_' || byte.is_ascii_lowercase() || byte.is_ascii_digit()))
    {
        return Err(DurableError::IncompatiblePlan);
    }
    Ok(())
}

fn validate_secret_reference(reference: &str) -> Result<(), DurableError> {
    if reference.is_empty()
        || reference.len() > MAX_SECRET_REFERENCE_BYTES
        || reference
            .bytes()
            .any(|byte| byte == 0 || byte.is_ascii_control())
    {
        return Err(DurableError::IncompatiblePlan);
    }
    if let Some(variable) = reference.strip_prefix("env:") {
        let mut bytes = variable.bytes();
        let Some(first) = bytes.next() else {
            return Err(DurableError::IncompatiblePlan);
        };
        if !(first == b'_' || first.is_ascii_uppercase())
            || bytes
                .any(|byte| !(byte == b'_' || byte.is_ascii_uppercase() || byte.is_ascii_digit()))
        {
            return Err(DurableError::IncompatiblePlan);
        }
        return Ok(());
    }
    if reference
        .strip_prefix("file:")
        .is_some_and(|path| path.starts_with('/') && path.len() > 1)
    {
        return Ok(());
    }
    Err(DurableError::IncompatiblePlan)
}

fn authorization_state_from_policy(
    policy: &AuthorizationPolicy,
    manifest: &Manifest,
    limits: DurableLimits,
) -> Result<AuthorizationState, DurableError> {
    validate_principal(&policy.owner_principal)?;
    if policy.principals.is_empty()
        || policy.principals.len() > MAX_AUTHORIZATION_PRINCIPALS
        || policy.grants.len() > MAX_AUTHORIZATION_GRANTS
    {
        return Err(DurableError::ResourceLimit);
    }
    let mut principals = BTreeMap::new();
    for principal in &policy.principals {
        validate_principal(&principal.name)?;
        validate_secret_reference(principal.secret_reference.as_str())?;
        if principals
            .insert(principal.name.clone(), principal.secret_reference.clone())
            .is_some()
        {
            return Err(DurableError::IncompatiblePlan);
        }
    }
    if !principals.contains_key(&policy.owner_principal) {
        return Err(DurableError::IncompatiblePlan);
    }

    let mut grants = BTreeSet::new();
    for grant in &policy.grants {
        validate_principal(&grant.principal)?;
        if grant.principal == policy.owner_principal
            || !principals.contains_key(&grant.principal)
            || !catalog_view_is_active(manifest, grant.schema_id, grant.view_id)
            || !grants.insert(grant.clone())
        {
            return Err(DurableError::IncompatiblePlan);
        }
    }
    let state = AuthorizationState {
        owner_principal: policy.owner_principal.clone(),
        principals,
        grants,
    };
    validate_authorization_state(&state, manifest, limits)?;
    Ok(state)
}

fn validate_authorization_state(
    state: &AuthorizationState,
    manifest: &Manifest,
    _limits: DurableLimits,
) -> Result<(), DurableError> {
    validate_principal(&state.owner_principal)?;
    if state.principals.is_empty()
        || state.principals.len() > MAX_AUTHORIZATION_PRINCIPALS
        || state.grants.len() > MAX_AUTHORIZATION_GRANTS
        || !state.principals.contains_key(&state.owner_principal)
    {
        return Err(DurableError::Corrupt);
    }
    for (principal, reference) in &state.principals {
        validate_principal(principal).map_err(|_| DurableError::Corrupt)?;
        validate_secret_reference(reference.as_str()).map_err(|_| DurableError::Corrupt)?;
    }
    for grant in &state.grants {
        validate_principal(&grant.principal).map_err(|_| DurableError::Corrupt)?;
        if grant.principal == state.owner_principal
            || !state.principals.contains_key(&grant.principal)
            || !catalog_view_is_active(manifest, grant.schema_id, grant.view_id)
        {
            return Err(DurableError::Corrupt);
        }
    }
    Ok(())
}

fn catalog_view_is_active(manifest: &Manifest, schema_id: SchemaId, view_id: ViewId) -> bool {
    manifest.catalog.values().any(|schema| {
        schema.id == schema_id
            && !schema.dropped
            && schema
                .views
                .values()
                .any(|view| view.view_id == view_id && !view.dropped)
    })
}

fn authorization_policy(state: &AuthorizationState) -> AuthorizationPolicy {
    AuthorizationPolicy {
        owner_principal: state.owner_principal.clone(),
        principals: state
            .principals
            .iter()
            .map(|(name, secret_reference)| CatalogPrincipal {
                name: name.clone(),
                secret_reference: secret_reference.clone(),
            })
            .collect(),
        grants: state.grants.iter().cloned().collect(),
    }
}

fn authorization_snapshot(fence: Fence, state: &AuthorizationState) -> AuthorizationSnapshot {
    AuthorizationSnapshot {
        fence,
        policy: authorization_policy(state),
    }
}

fn copy_catalog_name(name: &str) -> Result<String, DurableError> {
    validate_catalog_name(name)?;
    let mut copy = String::new();
    copy.try_reserve_exact(name.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    copy.push_str(name);
    Ok(copy)
}

fn validate_requested_catalog(
    manifest: &Manifest,
    groups: &[PublicationGroupRequest],
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let mut requested_names = std::collections::BTreeSet::new();
    let mut requested_view_ids = std::collections::BTreeSet::new();
    for request in groups {
        validate_catalog_group_bindings(
            manifest,
            request.group_id,
            request.members.iter().map(|member| member.view_id),
            &request.catalog_bindings,
            limits,
        )?;
        for binding in &request.catalog_bindings {
            if !requested_view_ids.insert(binding.view_id)
                || !requested_names
                    .insert((binding.schema_name.as_str(), binding.view_name.as_str()))
            {
                return Err(DurableError::Conflict);
            }
        }
    }
    Ok(())
}

fn validate_catalog_group_bindings(
    manifest: &Manifest,
    group_id: PublicationGroupId,
    member_ids: impl Iterator<Item = ViewId> + Clone,
    bindings: &[CatalogViewBinding],
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let mapped = manifest
        .catalog
        .values()
        .flat_map(|schema| schema.views.values())
        .filter(|view| view.group_id == group_id)
        .count();
    if mapped > limits.max_group_members {
        return Err(DurableError::ResourceLimit);
    }
    if bindings.is_empty() {
        return if mapped == 0 {
            Ok(())
        } else {
            Err(DurableError::IncompatiblePlan)
        };
    }
    if bindings.len() > limits.max_group_members {
        return Err(DurableError::ResourceLimit);
    }
    if bindings.len() != member_ids.clone().count() {
        return Err(DurableError::Conflict);
    }
    let mut requested_names = std::collections::BTreeSet::new();
    let mut requested_view_ids = std::collections::BTreeSet::new();
    for binding in bindings {
        validate_catalog_name(&binding.schema_name)?;
        validate_catalog_name(&binding.view_name)?;
        if !member_ids
            .clone()
            .any(|member_id| member_id == binding.view_id)
            || !requested_view_ids.insert(binding.view_id)
            || !requested_names.insert((binding.schema_name.as_str(), binding.view_name.as_str()))
        {
            return Err(DurableError::Conflict);
        }
        let schema = manifest
            .catalog
            .get(&binding.schema_name)
            .ok_or(DurableError::UnknownCatalogSchema)?;
        if schema.id != binding.schema_id || schema.dropped {
            return Err(DurableError::Conflict);
        }
        if let Some(existing) = schema.views.get(&binding.view_name)
            && (existing.group_id != group_id
                || existing.view_id != binding.view_id
                || existing.dropped)
        {
            return Err(DurableError::Conflict);
        }
        if manifest.catalog.values().any(|candidate| {
            candidate.views.iter().any(|(name, view)| {
                view.view_id == binding.view_id
                    && (candidate.id != binding.schema_id || name != &binding.view_name)
            })
        }) {
            return Err(DurableError::Conflict);
        }
    }
    for (schema_name, schema) in &manifest.catalog {
        for (view_name, view) in &schema.views {
            if view.group_id == group_id
                && (view.dropped
                    || !bindings.iter().any(|binding| {
                        binding.schema_id == schema.id
                            && binding.schema_name.as_str() == schema_name.as_str()
                            && binding.view_name.as_str() == view_name.as_str()
                            && binding.view_id == view.view_id
                    }))
            {
                return Err(DurableError::IncompatiblePlan);
            }
        }
    }
    Ok(())
}

fn insert_catalog_group(
    manifest: &mut Manifest,
    group_id: PublicationGroupId,
    bindings: &[CatalogViewBinding],
    limits: DurableLimits,
) -> Result<(), DurableError> {
    if bindings.is_empty() {
        return Ok(());
    }
    validate_catalog_name_count(bindings, limits)?;
    for binding in bindings {
        let schema = manifest
            .catalog
            .get(&binding.schema_name)
            .ok_or(DurableError::UnknownCatalogSchema)?;
        if schema.id != binding.schema_id || schema.dropped {
            return Err(DurableError::Conflict);
        }
        match schema.views.get(&binding.view_name) {
            Some(existing)
                if existing.group_id == group_id
                    && existing.view_id == binding.view_id
                    && !existing.dropped => {}
            Some(_) => return Err(DurableError::Conflict),
            None => {
                if manifest.catalog.values().any(|candidate| {
                    candidate
                        .views
                        .values()
                        .any(|view| view.view_id == binding.view_id)
                }) {
                    return Err(DurableError::Conflict);
                }
                manifest
                    .catalog
                    .get_mut(&binding.schema_name)
                    .ok_or(DurableError::Corrupt)?
                    .views
                    .insert(
                        binding.view_name.clone(),
                        CatalogView {
                            group_id,
                            view_id: binding.view_id,
                            dropped: false,
                        },
                    );
            }
        }
    }
    Ok(())
}

fn validate_catalog_name_count(
    bindings: &[CatalogViewBinding],
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let bound = catalog_entry_limit(limits)?;
    if bindings.len() > limits.max_group_members || bound == 0 {
        return Err(DurableError::ResourceLimit);
    }
    let mut seen = std::collections::BTreeSet::new();
    for binding in bindings {
        validate_catalog_name(&binding.schema_name)?;
        validate_catalog_name(&binding.view_name)?;
        if !seen.insert((binding.schema_id, binding.view_id)) {
            return Err(DurableError::Conflict);
        }
    }
    Ok(())
}

fn catalog_group_matches(
    manifest: &Manifest,
    group_id: PublicationGroupId,
    bindings: &[CatalogViewBinding],
) -> bool {
    let dropped = manifest
        .publication_groups
        .get(&group_id)
        .is_some_and(|group| matches!(group.status, PublicationGroupStatus::Dropped { .. }));
    let mut mapped = 0usize;
    for (schema_name, schema) in &manifest.catalog {
        for (view_name, view) in &schema.views {
            if view.group_id == group_id {
                mapped += 1;
                if view.dropped != dropped
                    || !bindings.iter().any(|binding| {
                        binding.schema_id == schema.id
                            && binding.schema_name.as_str() == schema_name.as_str()
                            && binding.view_name.as_str() == view_name.as_str()
                            && binding.view_id == view.view_id
                    })
                {
                    return false;
                }
            }
        }
    }
    mapped == bindings.len()
}

fn catalog_snapshot(
    manifest: &Manifest,
    limits: DurableLimits,
) -> Result<CatalogSnapshot, DurableError> {
    let view_count = manifest.catalog.values().try_fold(0usize, |count, schema| {
        count.checked_add(schema.views.len())
    });
    let view_count = view_count.ok_or(DurableError::ResourceLimit)?;
    let bound = catalog_entry_limit(limits)?;
    if manifest.catalog.len() > bound || view_count > bound {
        return Err(DurableError::ResourceLimit);
    }
    let mut snapshot = CatalogSnapshot {
        root_fence: Some(manifest.fence),
        ..CatalogSnapshot::default()
    };
    snapshot
        .schemas
        .try_reserve_exact(manifest.catalog.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    snapshot
        .views
        .try_reserve_exact(view_count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for (schema_name, schema) in &manifest.catalog {
        snapshot.schemas.push(CatalogSchemaRecord {
            id: schema.id,
            name: copy_catalog_name(schema_name)?,
            dropped: schema.dropped,
        });
        for (view_name, view) in &schema.views {
            snapshot.views.push(CatalogViewRecord {
                schema_id: schema.id,
                schema_name: copy_catalog_name(schema_name)?,
                name: copy_catalog_name(view_name)?,
                group_id: view.group_id,
                view_id: view.view_id,
                dropped: view.dropped,
            });
        }
    }
    Ok(snapshot)
}

fn ensure_group_active(group: &PublicationGroup) -> Result<(), DurableError> {
    match group.status {
        PublicationGroupStatus::Active => Ok(()),
        PublicationGroupStatus::Quarantined(_) => Err(DurableError::Quarantined),
        PublicationGroupStatus::Dropped { .. } => Err(DurableError::GroupDropped),
    }
}

fn retained_until(failed_epoch: Epoch, retained_segments: usize) -> Result<Epoch, DurableError> {
    let retained_segments =
        u64::try_from(retained_segments).map_err(|_| DurableError::ResourceLimit)?;
    Ok(Epoch(failed_epoch.0.saturating_add(retained_segments)))
}

fn release_expired_group_floors(manifest: &mut Manifest) {
    let input_head = manifest.input_head;
    for group in manifest.publication_groups.values_mut() {
        match group.status {
            PublicationGroupStatus::Quarantined(mut quarantine)
                if quarantine.replay_state == ReplayState::IncrementalRetained
                    && input_head >= quarantine.retained_until =>
            {
                quarantine.replay_state = ReplayState::BackfillRequired;
                group.status = PublicationGroupStatus::Quarantined(quarantine);
                group.replay_floor = None;
            }
            PublicationGroupStatus::Dropped {
                previous_quarantine: Some(mut quarantine),
            } if quarantine.replay_state == ReplayState::IncrementalRetained
                && input_head >= quarantine.retained_until =>
            {
                quarantine.replay_state = ReplayState::BackfillRequired;
                group.status = PublicationGroupStatus::Dropped {
                    previous_quarantine: Some(quarantine),
                };
                group.replay_floor = None;
            }
            _ => {}
        }
    }
}

fn ensure_group_catalog_current(
    manifest: &Manifest,
    group: &PublicationGroup,
) -> Result<(), DurableError> {
    if group
        .descriptor
        .as_ref()
        .is_some_and(|descriptor| descriptor.catalog_revision != manifest.fence.catalog_revision)
    {
        Err(DurableError::Conflict)
    } else {
        Ok(())
    }
}

fn descriptor_from_publication(
    catalog_revision: u64,
    group_id: PublicationGroupId,
    publication: &Publication,
) -> GroupDescriptor {
    GroupDescriptor {
        catalog_revision,
        members: BTreeMap::from([(
            ViewId(group_id.0),
            recovered_member_from_publication(ViewId(group_id.0), publication),
        )]),
    }
}

fn recovered_member_from_publication(
    view_id: ViewId,
    publication: &Publication,
) -> RecoveredPublicationViewDescriptor {
    RecoveredPublicationViewDescriptor {
        view_id,
        plan_revision: Some(publication.plan_revision),
        plan_digest: Some(publication.plan_digest),
        schema_revision: Some(publication.schema_revision),
        schema_digest: Some(publication.schema_digest),
        input_schema_digest: None,
        plan_descriptor: None,
    }
}

fn group_descriptor_plan_revision(descriptor: &GroupDescriptor) -> Option<u64> {
    let mut revision = None;
    for member in descriptor.members.values() {
        let current = member.plan_revision?;
        revision = Some(revision.map_or(current, |previous: u64| previous.max(current)));
    }
    revision
}

fn requested_member_map(
    members: &[PublicationViewDescriptor],
    limits: DurableLimits,
) -> Result<BTreeMap<ViewId, PublicationViewDescriptor>, DurableError> {
    if members.is_empty() {
        return Err(DurableError::IncompatiblePlan);
    }
    if members.len() > limits.max_group_members {
        return Err(DurableError::ResourceLimit);
    }
    let mut result = BTreeMap::new();
    for (index, member) in members.iter().enumerate() {
        if member.plan_revision == 0 || member.schema_revision == 0 {
            return Err(DurableError::Corrupt);
        }
        if member.plan_descriptor.is_empty() {
            return Err(DurableError::IncompatiblePlan);
        }
        if member.plan_descriptor.len() > limits.max_manifest_bytes {
            return Err(DurableError::ResourceLimit);
        }
        if index > 0 && members[index - 1].view_id >= member.view_id {
            return Err(DurableError::Corrupt);
        }
        result.insert(member.view_id, clone_view_descriptor(member)?);
    }
    Ok(result)
}

fn clone_view_descriptor(
    member: &PublicationViewDescriptor,
) -> Result<PublicationViewDescriptor, DurableError> {
    let mut plan_descriptor = Vec::new();
    plan_descriptor
        .try_reserve_exact(member.plan_descriptor.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    plan_descriptor.extend_from_slice(&member.plan_descriptor);
    Ok(PublicationViewDescriptor {
        view_id: member.view_id,
        plan_revision: member.plan_revision,
        plan_digest: member.plan_digest,
        schema_revision: member.schema_revision,
        schema_digest: member.schema_digest,
        input_schema_digest: member.input_schema_digest,
        plan_descriptor,
    })
}

fn default_plan_is_unbound(manifest: &Manifest, default_group: &PublicationGroup) -> bool {
    !manifest.segments.is_empty()
        && manifest.plan_descriptor.is_none()
        && default_group.publications.is_empty()
        && default_group.pending_publication.is_none()
        && default_group.descriptor.as_ref().is_none_or(|descriptor| {
            descriptor.members.is_empty()
                || descriptor
                    .members
                    .values()
                    .any(|member| member.plan_digest.is_none() && member.plan_descriptor.is_none())
        })
}

fn clone_recovered_members(
    members: &BTreeMap<ViewId, RecoveredPublicationViewDescriptor>,
) -> Result<BTreeMap<ViewId, RecoveredPublicationViewDescriptor>, DurableError> {
    let mut copied = BTreeMap::new();
    for (&view_id, member) in members {
        let plan_descriptor = member
            .plan_descriptor
            .as_deref()
            .map(copy_bounded)
            .transpose()?;
        copied.insert(
            view_id,
            RecoveredPublicationViewDescriptor {
                view_id: member.view_id,
                plan_revision: member.plan_revision,
                plan_digest: member.plan_digest,
                schema_revision: member.schema_revision,
                schema_digest: member.schema_digest,
                input_schema_digest: member.input_schema_digest,
                plan_descriptor,
            },
        );
    }
    Ok(copied)
}

fn recovered_members_from_request(
    members: &[PublicationViewDescriptor],
) -> Result<BTreeMap<ViewId, RecoveredPublicationViewDescriptor>, DurableError> {
    members
        .iter()
        .map(|member| {
            let mut plan_descriptor = Vec::new();
            plan_descriptor
                .try_reserve_exact(member.plan_descriptor.len())
                .map_err(|_| DurableError::ResourceLimit)?;
            plan_descriptor.extend_from_slice(&member.plan_descriptor);
            Ok((
                member.view_id,
                RecoveredPublicationViewDescriptor {
                    view_id: member.view_id,
                    plan_revision: Some(member.plan_revision),
                    plan_digest: Some(member.plan_digest),
                    schema_revision: Some(member.schema_revision),
                    schema_digest: Some(member.schema_digest),
                    input_schema_digest: Some(member.input_schema_digest),
                    plan_descriptor: Some(plan_descriptor),
                },
            ))
        })
        .collect()
}

fn group_descriptor_matches_request(
    descriptor: &GroupDescriptor,
    members: &[PublicationViewDescriptor],
) -> bool {
    descriptor.members.len() == members.len()
        && members.iter().all(|member| {
            descriptor
                .members
                .get(&member.view_id)
                .is_some_and(|stored| {
                    stored.view_id == member.view_id
                        && stored
                            .plan_revision
                            .is_none_or(|value| value == member.plan_revision)
                        && stored
                            .plan_digest
                            .is_none_or(|value| value == member.plan_digest)
                        && stored
                            .schema_revision
                            .is_none_or(|value| value == member.schema_revision)
                        && stored
                            .schema_digest
                            .is_none_or(|value| value == member.schema_digest)
                        && stored
                            .input_schema_digest
                            .is_none_or(|value| value == member.input_schema_digest)
                        && stored
                            .plan_descriptor
                            .as_deref()
                            .is_none_or(|value| value == member.plan_descriptor.as_slice())
                })
        })
}

fn publication_group_plan_revision(members: &[PublicationViewDescriptor]) -> u64 {
    members
        .iter()
        .map(|member| member.plan_revision)
        .max()
        .unwrap_or(0)
}

fn publication_group_schema_revision(members: &[PublicationViewDescriptor]) -> u64 {
    members
        .iter()
        .map(|member| member.schema_revision)
        .max()
        .unwrap_or(0)
}

fn publication_matches_members(
    publication: &Publication,
    members: &[PublicationViewDescriptor],
) -> bool {
    publication.plan_revision == publication_group_plan_revision(members)
        && publication.plan_digest == publication_group_plan_digest(members)
        && publication.schema_revision == publication_group_schema_revision(members)
        && publication.schema_digest == publication_group_schema_digest(members)
}

fn publication_matches_group_descriptor(
    publication: &Publication,
    descriptor: &GroupDescriptor,
) -> bool {
    publication.plan_revision == group_descriptor_plan_revision(descriptor).unwrap_or(0)
        && publication.schema_revision == group_descriptor_schema_revision(descriptor).unwrap_or(0)
        && group_descriptor_plan_digest(descriptor) == Some(publication.plan_digest)
        && group_descriptor_schema_digest(descriptor) == Some(publication.schema_digest)
}

fn group_descriptor_schema_revision(descriptor: &GroupDescriptor) -> Option<u64> {
    let mut revision = None;
    for member in descriptor.members.values() {
        let current = member.schema_revision?;
        revision = Some(revision.map_or(current, |previous: u64| previous.max(current)));
    }
    revision
}

fn group_descriptor_plan_digest(descriptor: &GroupDescriptor) -> Option<[u8; 32]> {
    if descriptor.members.len() == 1 {
        return descriptor.members.values().next()?.plan_digest;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-publication-group-plan-v1\0");
    hasher.update((descriptor.members.len() as u64).to_le_bytes());
    for (view_id, member) in &descriptor.members {
        hasher.update(view_id.0);
        hasher.update(member.plan_revision?.to_le_bytes());
        hasher.update(member.plan_digest?);
        hasher.update(member.input_schema_digest?);
        hasher.update(Sha256::digest(member.plan_descriptor.as_deref()?));
    }
    Some(hasher.finalize().into())
}

fn group_descriptor_schema_digest(descriptor: &GroupDescriptor) -> Option<[u8; 32]> {
    if descriptor.members.len() == 1 {
        return descriptor.members.values().next()?.schema_digest;
    }
    let mut hasher = Sha256::new();
    hasher.update(b"rockstream-publication-group-schema-v1\0");
    hasher.update((descriptor.members.len() as u64).to_le_bytes());
    for (view_id, member) in &descriptor.members {
        hasher.update(view_id.0);
        hasher.update(member.schema_revision?.to_le_bytes());
        hasher.update(member.schema_digest?);
    }
    Some(hasher.finalize().into())
}

fn group_matches_request(
    group: &PublicationGroup,
    group_id: PublicationGroupId,
    default_group: PublicationGroupId,
    catalog_revision: u64,
    members: &[PublicationViewDescriptor],
) -> bool {
    match &group.descriptor {
        Some(descriptor) => {
            !matches!(group.status, PublicationGroupStatus::Dropped { .. })
                && descriptor.catalog_revision <= catalog_revision
                && group_descriptor_matches_request(descriptor, members)
                && group
                    .publications
                    .iter()
                    .all(|publication| publication_matches_members(publication, members))
                && group
                    .pending_publication
                    .as_ref()
                    .is_none_or(|publication| publication_matches_members(publication, members))
        }
        None => {
            group_id == default_group
                && group.status == PublicationGroupStatus::Active
                && group.publications.is_empty()
                && group.pending_publication.is_none()
        }
    }
}

fn try_clone_changes(changes: &[crate::PkChange]) -> Result<Vec<crate::PkChange>, DurableError> {
    let mut copied = Vec::new();
    copied
        .try_reserve_exact(changes.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    for change in changes {
        copied.push(crate::PkChange::new(
            PrimaryKey::new(
                change.key.relation,
                change
                    .key
                    .key
                    .try_clone()
                    .map_err(|_| DurableError::ResourceLimit)?,
            ),
            change
                .before
                .as_ref()
                .map(Row::try_clone)
                .transpose()
                .map_err(|_| DurableError::ResourceLimit)?,
            change
                .after
                .as_ref()
                .map(Row::try_clone)
                .transpose()
                .map_err(|_| DurableError::ResourceLimit)?,
        ));
    }
    Ok(copied)
}

enum LoadError {
    Missing,
    Storage(object_store::Error),
    Invalid(DurableError),
}

fn load_error(error: DurableError) -> LoadError {
    match error {
        DurableError::Storage(error) => LoadError::Storage(error),
        error => LoadError::Invalid(error),
    }
}

async fn collect_bounded(
    result: GetResult,
    limit: usize,
    oversized: DurableError,
) -> Result<Bytes, DurableError> {
    if result.range.start != 0 || result.range.end != result.meta.size {
        return Err(DurableError::Corrupt);
    }
    let expected_len = match usize::try_from(result.range.end - result.range.start) {
        Ok(size) => size,
        Err(_) => return Err(oversized),
    };
    if expected_len > limit {
        return Err(oversized);
    }
    #[cfg(not(target_arch = "wasm32"))]
    if matches!(&result.payload, GetResultPayload::File(..)) {
        let bytes = result.bytes().await.map_err(DurableError::Storage)?;
        if bytes.len() != expected_len {
            return Err(DurableError::Corrupt);
        }
        return Ok(bytes);
    }
    let mut stream = result.into_stream();
    let Some(first) = stream.next().await else {
        return if expected_len == 0 {
            Ok(Bytes::new())
        } else {
            Err(DurableError::Corrupt)
        };
    };
    let first = first.map_err(DurableError::Storage)?;
    if first.len() > expected_len {
        return Err(DurableError::Corrupt);
    }
    let Some(second) = stream.next().await else {
        return if first.len() == expected_len {
            Ok(first)
        } else {
            Err(DurableError::Corrupt)
        };
    };
    let second = second.map_err(DurableError::Storage)?;
    let Some(initial) = first.len().checked_add(second.len()) else {
        return Err(DurableError::Corrupt);
    };
    if initial > expected_len {
        return Err(DurableError::Corrupt);
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(expected_len)
        .map_err(|_| DurableError::ResourceLimit)?;
    if bytes.capacity() > limit {
        return Err(DurableError::ResourceLimit);
    }
    for chunk in [&first, &second] {
        let Some(next) = bytes.len().checked_add(chunk.len()) else {
            return Err(DurableError::Corrupt);
        };
        if next > bytes.capacity() {
            reserve_read_bytes(&mut bytes, next, limit)?;
        }
        bytes.extend_from_slice(chunk);
    }
    drop(first);
    drop(second);
    let mut chunks = 2usize;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(DurableError::Storage)?;
        chunks = chunks.checked_add(1).ok_or(DurableError::ResourceLimit)?;
        // Permit one chunk per admitted byte plus an empty framing chunk.
        if chunks > limit.saturating_add(1) {
            return Err(DurableError::ResourceLimit);
        }
        let Some(next) = bytes.len().checked_add(chunk.len()) else {
            return Err(DurableError::Corrupt);
        };
        if next > expected_len {
            return Err(DurableError::Corrupt);
        }
        if next > bytes.capacity() {
            reserve_read_bytes(&mut bytes, next, limit)?;
        }
        bytes.extend_from_slice(&chunk);
        if chunks.is_multiple_of(64) {
            tokio::task::yield_now().await;
        }
    }
    if bytes.len() != expected_len {
        return Err(DurableError::Corrupt);
    }
    Ok(bytes.into())
}

fn reserve_read_bytes(bytes: &mut Vec<u8>, next: usize, limit: usize) -> Result<(), DurableError> {
    // shortcut: matches pinned Vec<u8> growth, recheck allocation controls on toolchain upgrade.
    let target = bytes
        .capacity()
        .saturating_mul(2)
        .max(next)
        .max(8)
        .min(limit);
    bytes
        .try_reserve_exact(target - bytes.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    if bytes.capacity() > limit {
        return Err(DurableError::ResourceLimit);
    }
    Ok(())
}

enum CommitError {
    Conflict,
    Unknown,
    Failed(DurableError),
}

struct Segment {
    identity: InputIdentity,
    position: Epoch,
    digest: PayloadDigest,
    input: InputTransaction,
}

async fn read_segment_reference(
    store: &Arc<dyn ObjectStore>,
    root_path: &Path,
    scope: Scope,
    manifest_fence: Fence,
    limits: DurableLimits,
    expected_position: usize,
    reference: &SegmentRef,
) -> Result<Segment, DurableError> {
    if reference.position.0 != expected_position as u64 || reference.size > limits.max_segment_bytes
    {
        return Err(DurableError::Corrupt);
    }
    let path = Path::from(reference.path.clone());
    let result = store.get(&path).await.map_err(DurableError::Storage)?;
    if usize::try_from(result.meta.size).ok() != Some(reference.size) {
        return Err(DurableError::Corrupt);
    }
    let bytes = collect_bounded(result, reference.size, DurableError::Corrupt).await?;
    if bytes.len() != reference.size || checksum(&bytes)? != reference.checksum {
        return Err(DurableError::Corrupt);
    }
    let segment = decode_segment(&bytes, scope, limits.max_segment_bytes)?;
    drop(bytes);
    if segment.identity != reference.identity
        || segment.position != reference.position
        || segment.digest != reference.digest
        || !fence_at_least(manifest_fence, segment.input.fence)
        || reference.path
            != segment_path(
                root_path,
                segment.input.fence,
                segment.identity,
                reference.attempt_revision,
                segment.position,
                segment.digest,
            )
            .to_string()
    {
        return Err(DurableError::Corrupt);
    }
    let payload = encode_payload(&segment.input, limits.max_segment_bytes)?;
    if PayloadDigest(Sha256::digest(payload).into()) != segment.digest {
        return Err(DurableError::Corrupt);
    }
    Ok(segment)
}

fn validate_limits(limits: DurableLimits) -> Result<(), DurableError> {
    if limits.max_manifest_bytes < 256
        || limits.max_segment_bytes < 256
        || limits.max_input_segments == 0
        || limits.max_attempts == 0
        || limits.max_publication_groups == 0
        || limits.max_group_members == 0
        || limits.max_read_pins == 0
        || limits.max_quarantine_retained_segments == 0
        || limits.max_quarantine_retained_segments > limits.max_input_segments
        || limits.admission.max_outcomes == 0
        || limits.admission.max_clients == 0
    {
        Err(DurableError::ResourceLimit)
    } else {
        Ok(())
    }
}

fn root_limit(limits: DurableLimits) -> usize {
    limits.max_manifest_bytes.min(4096)
}

fn check_generation(client: &Client, generation: ClientGeneration) -> Result<(), DurableError> {
    if generation < client.generation {
        Err(DurableError::Admission(AdmissionError::Expired))
    } else if generation > client.generation {
        Err(DurableError::Admission(AdmissionError::UnknownGeneration))
    } else {
        Ok(())
    }
}

fn fence_at_least(candidate: Fence, current: Fence) -> bool {
    candidate.owner_generation >= current.owner_generation
        && candidate.catalog_revision >= current.catalog_revision
        && candidate.authorization_revision >= current.authorization_revision
}

fn record_outcome(
    manifest: &mut Manifest,
    identity: InputIdentity,
    digest: PayloadDigest,
    outcome: Outcome,
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let outcome_count = manifest
        .clients
        .values()
        .try_fold(0usize, |count, client| {
            count.checked_add(client.outcomes.len())
        })
        .ok_or(DurableError::ResourceLimit)?;
    if outcome_count >= limits.admission.max_outcomes {
        return Err(DurableError::ResourceLimit);
    }
    let client = manifest
        .clients
        .get_mut(&identity.client)
        .ok_or(DurableError::Admission(AdmissionError::UnknownClient))?;
    check_generation(client, identity.generation)?;
    if identity.sequence < client.replay_floor {
        return Err(DurableError::Admission(AdmissionError::Expired));
    }
    if identity.sequence.0 - client.replay_floor.0 >= limits.admission.max_sequence_span {
        return Err(DurableError::Admission(
            AdmissionError::SequenceOutsideWindow,
        ));
    }
    if client.closed {
        return Err(DurableError::Admission(AdmissionError::GenerationClosed));
    }
    if client.outcomes.contains_key(&identity.sequence) {
        return Err(DurableError::Admission(AdmissionError::IdentityConflict));
    }
    if let Outcome::Accepted { position } = outcome {
        if position != manifest.input_head {
            return Err(DurableError::Corrupt);
        }
    } else if matches!(outcome, Outcome::Rejected { at, .. } if at != manifest.input_head) {
        return Err(DurableError::Corrupt);
    }
    client
        .outcomes
        .insert(identity.sequence, Recorded { digest, outcome });
    Ok(())
}

fn restore_admission(
    manifest: &Manifest,
    segments: &[Segment],
    limits: crate::Limits,
) -> Result<Admission, DurableError> {
    let mut admission = Admission::new(limits);
    admission.input_head = manifest.input_head;
    for (id, client) in &manifest.clients {
        let outcomes = client
            .outcomes
            .iter()
            .map(|(sequence, recorded)| {
                (
                    *sequence,
                    crate::RecordedOutcome {
                        digest: recorded.digest,
                        outcome: recorded.outcome,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        admission.outcome_count = admission
            .outcome_count
            .checked_add(outcomes.len())
            .ok_or(DurableError::ResourceLimit)?;
        admission.clients.insert(
            *id,
            crate::ClientState {
                generation: client.generation,
                replay_floor: client.replay_floor,
                closed: client.closed,
                outcomes,
            },
        );
    }
    if admission.clients.len() > limits.max_clients || admission.outcome_count > limits.max_outcomes
    {
        return Err(DurableError::Corrupt);
    }
    let mut accepted_segments = BTreeMap::new();
    for (index, segment) in segments.iter().enumerate() {
        if segment.position.0 != index as u64
            || segment.identity != segment.input.identity
            || validate_input(&segment.input).is_err()
        {
            return Err(DurableError::Corrupt);
        }
        if accepted_segments
            .insert(segment.identity, (segment.position, segment.digest))
            .is_some()
        {
            return Err(DurableError::Corrupt);
        }
        let transaction = Transaction {
            request: segment.identity.request(),
            digest: segment.digest,
            changes: try_clone_changes(&segment.input.changes)?,
        };
        let (count, bytes) = admission.next_primary_key_size(&transaction.changes)?;
        if count > limits.max_primary_key_images || bytes > limits.max_primary_key_bytes {
            return Err(DurableError::Corrupt);
        }
        for change in transaction.changes {
            if admission.primary_keys.get(&change.key) != change.before.as_ref() {
                return Err(DurableError::Corrupt);
            }
            admission.primary_keys.remove(&change.key);
            if let Some(after) = change.after {
                admission.primary_keys.insert(change.key, after);
            }
        }
        admission.primary_key_bytes = bytes;
        if let Some(client) = manifest.clients.get(&segment.identity.client)
            && segment.identity.generation == client.generation
            && let Some(recorded) = client.outcomes.get(&segment.identity.sequence)
            && (recorded.digest != segment.digest
                || recorded.outcome
                    != (Outcome::Accepted {
                        position: segment.position,
                    }))
        {
            return Err(DurableError::Corrupt);
        }
    }
    for (client_id, client) in &manifest.clients {
        for (sequence, recorded) in &client.outcomes {
            if let Outcome::Accepted { position } = recorded.outcome {
                let identity = InputIdentity {
                    client: *client_id,
                    generation: client.generation,
                    sequence: *sequence,
                };
                if accepted_segments.get(&identity) != Some(&(position, recorded.digest)) {
                    return Err(DurableError::Corrupt);
                }
            }
        }
    }
    if admission.primary_keys.len() > limits.max_primary_key_images
        || admission.primary_key_bytes > limits.max_primary_key_bytes
    {
        return Err(DurableError::Corrupt);
    }
    Ok(admission)
}

fn validate_publication(
    manifest: &Manifest,
    group_id: PublicationGroupId,
    expected_parent: Option<PublicationId>,
    publication: &Publication,
    limits: DurableLimits,
) -> Result<(), DurableError> {
    if publication.owner_generation != manifest.fence.owner_generation {
        return Err(DurableError::Fenced);
    }
    if publication.staging_owner_generation == 0
        || publication.staging_owner_generation > publication.owner_generation
        || publication.id
            != publication_id_for_group(
                manifest.scope,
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
                manifest.scope,
                group_id,
                publication.staging_owner_generation,
                publication.upper,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
    {
        return Err(DurableError::Corrupt);
    }
    let group = manifest
        .publication_groups
        .get(&group_id)
        .ok_or(DurableError::UnknownPublicationGroup)?;
    ensure_group_active(group)?;
    ensure_group_catalog_current(manifest, group)?;
    let parent = group.publications.last();
    let next_upper = parent
        .map(|published| published.upper.checked_next())
        .unwrap_or(Some(Epoch(0)))
        .ok_or(DurableError::ResourceLimit)?;
    let max_publications = limits
        .max_input_segments
        .checked_add(1)
        .ok_or(DurableError::ResourceLimit)?;
    if group.publications.len() >= max_publications
        || publication.parent != expected_parent
        || parent.map(|published| published.id) != expected_parent
        || publication.upper != next_upper
        || publication.upper > manifest.input_head
        || publication.snapshot_key.is_empty()
        || publication.snapshot_key.len() > limits.max_manifest_bytes
        || publication.snapshot_bytes == 0
        || publication.snapshot_bytes > limits.max_segment_bytes
    {
        return Err(DurableError::Conflict);
    }
    match &group.descriptor {
        Some(descriptor) if publication_matches_group_descriptor(publication, descriptor) => {}
        None if group_id == default_publication_group(manifest.scope)
            && group.publications.is_empty()
            && group.pending_publication.is_none()
            && publication.plan_revision == 1
            && publication.schema_revision == 1 => {}
        _ => return Err(DurableError::Conflict),
    }
    Ok(())
}

fn same_publication_content(left: &Publication, right: &Publication) -> bool {
    left.parent == right.parent
        && left.upper == right.upper
        && left.plan_revision == right.plan_revision
        && left.plan_digest == right.plan_digest
        && left.schema_revision == right.schema_revision
        && left.schema_digest == right.schema_digest
        && left.snapshot_bytes == right.snapshot_bytes
        && left.snapshot_digest == right.snapshot_digest
}

async fn verify_staged_publication(
    db: &Db,
    scope: Scope,
    group: PublicationGroupId,
    descriptor: &GroupDescriptor,
    publication: &Publication,
    limits: DurableLimits,
) -> Result<(), DurableError> {
    if publication.snapshot_bytes == 0
        || publication.snapshot_bytes > limits.max_segment_bytes
        || publication.snapshot_key.is_empty()
        || publication.snapshot_key.len() > limits.max_manifest_bytes
    {
        return Err(DurableError::ResourceLimit);
    }
    if publication.id
        != publication_id_for_group(
            scope,
            group,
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
                group,
                publication.staging_owner_generation,
                publication.upper,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
    {
        return Err(DurableError::Corrupt);
    }
    if !publication_matches_group_descriptor(publication, descriptor) {
        return Err(DurableError::Corrupt);
    }
    let bytes = db
        .get(publication.snapshot_key.as_str())
        .await?
        .ok_or(DurableError::Corrupt)?;
    if bytes.len() != publication.snapshot_bytes
        || <[u8; 32]>::from(Sha256::digest(&bytes)) != publication.snapshot_digest
    {
        return Err(DurableError::Corrupt);
    }
    let record = decode_result_record(&bytes, limits.max_segment_bytes, limits.max_group_members)?;
    match record {
        ResultRecord::Group(group_record) => {
            if group_record.members.len() != descriptor.members.len()
                || group_record.members.len() < 2
            {
                return Err(DurableError::Corrupt);
            }
            for ((view_id, record), (expected_id, member)) in
                group_record.members.iter().zip(&descriptor.members)
            {
                if view_id != expected_id || member.view_id != *expected_id {
                    return Err(DurableError::Corrupt);
                }
                let schema = result_record_schema(record)?;
                let empty = encode_result_snapshot(schema, &[], limits.max_segment_bytes)?;
                let schema_digest: [u8; 32] = Sha256::digest(empty).into();
                if member.schema_digest != Some(schema_digest) {
                    return Err(DurableError::Corrupt);
                }
            }
        }
        record => {
            if descriptor.members.len() != 1 {
                return Err(DurableError::Corrupt);
            }
            let (view_id, member) = descriptor
                .members
                .iter()
                .next()
                .ok_or(DurableError::Corrupt)?;
            if member.view_id != *view_id
                || member
                    .schema_digest
                    .is_some_and(|digest| digest != publication.schema_digest)
            {
                return Err(DurableError::Corrupt);
            }
            let schema = result_record_schema(&record)?;
            let empty = encode_result_snapshot(schema, &[], limits.max_segment_bytes)?;
            if <[u8; 32]>::from(Sha256::digest(empty)) != publication.schema_digest {
                return Err(DurableError::Corrupt);
            }
        }
    }
    Ok(())
}

fn result_record_schema(record: &ResultRecord) -> Result<&Schema, DurableError> {
    match record {
        ResultRecord::Snapshot(snapshot) => Ok(&snapshot.schema),
        ResultRecord::Delta(delta) => Ok(&delta.schema),
        ResultRecord::Group(_) => Err(DurableError::Corrupt),
    }
}

fn validate_publication_history(
    manifest: &Manifest,
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let max_publications = limits
        .max_input_segments
        .checked_add(1)
        .ok_or(DurableError::ResourceLimit)?;
    if manifest.plan_descriptor.as_ref().is_some_and(Vec::is_empty)
        || configured_publication_group_count(manifest) > limits.max_publication_groups
        || !manifest
            .publication_groups
            .contains_key(&default_publication_group(manifest.scope))
    {
        return Err(DurableError::Corrupt);
    }
    let mut ids = std::collections::BTreeSet::new();
    for (group_id, group) in &manifest.publication_groups {
        if group.descriptor.as_ref().is_some_and(|descriptor| {
            descriptor.catalog_revision > manifest.fence.catalog_revision
                || descriptor.members.is_empty()
                || descriptor.members.len() > limits.max_group_members
                || descriptor.members.iter().any(|(view_id, member)| {
                    member.view_id != *view_id
                        || member.plan_revision.is_some_and(|revision| revision == 0)
                        || member.schema_revision.is_some_and(|revision| revision == 0)
                        || member.plan_descriptor.as_ref().is_some_and(Vec::is_empty)
                        || member
                            .plan_descriptor
                            .as_ref()
                            .is_some_and(|bytes| bytes.len() > limits.max_manifest_bytes)
                })
        }) || (group.descriptor.is_none()
            && (*group_id != default_publication_group(manifest.scope)
                || !group.publications.is_empty()
                || group.pending_publication.is_some()))
            || group.publications.len() > max_publications
        {
            return Err(DurableError::Corrupt);
        }
        match group.status {
            PublicationGroupStatus::Active if group.replay_floor != Some(Epoch(0)) => {
                return Err(DurableError::Corrupt);
            }
            PublicationGroupStatus::Quarantined(Quarantine {
                replay_state: ReplayState::IncrementalRetained,
                ..
            }) if group.replay_floor != Some(Epoch(0)) => {
                return Err(DurableError::Corrupt);
            }
            PublicationGroupStatus::Quarantined(Quarantine {
                replay_state: ReplayState::BackfillRequired,
                ..
            }) if group.replay_floor.is_some() => return Err(DurableError::Corrupt),
            PublicationGroupStatus::Dropped {
                previous_quarantine,
            } if group.descriptor.is_none()
                || group.pending_publication.is_some()
                || match previous_quarantine {
                    None => group.replay_floor != Some(Epoch(0)),
                    Some(Quarantine {
                        replay_state: ReplayState::IncrementalRetained,
                        ..
                    }) => group.replay_floor != Some(Epoch(0)),
                    Some(Quarantine {
                        replay_state: ReplayState::BackfillRequired,
                        ..
                    }) => group.replay_floor.is_some(),
                } =>
            {
                return Err(DurableError::Corrupt);
            }
            _ => {}
        }
        let mut parent = None;
        for (index, publication) in group.publications.iter().enumerate() {
            let upper = u64::try_from(index).map_err(|_| DurableError::Corrupt)?;
            if publication.upper != Epoch(upper)
                || publication.upper > manifest.input_head
                || publication.parent != parent
                || publication.owner_generation == 0
                || publication.owner_generation > manifest.fence.owner_generation
                || publication.staging_owner_generation == 0
                || publication.staging_owner_generation > publication.owner_generation
                || publication.snapshot_key.is_empty()
                || publication.snapshot_key.len() > limits.max_manifest_bytes
                || publication.snapshot_bytes == 0
                || publication.snapshot_bytes > limits.max_segment_bytes
                || publication.id
                    != publication_id_for_group(
                        manifest.scope,
                        *group_id,
                        publication.owner_generation,
                        publication.upper,
                        publication.parent,
                        publication.plan_digest,
                        publication.schema_digest,
                        publication.snapshot_digest,
                    )
                || publication.snapshot_key
                    != snapshot_key_for_group(
                        manifest.scope,
                        *group_id,
                        publication.staging_owner_generation,
                        publication.upper,
                        publication.plan_digest,
                        publication.schema_digest,
                        publication.snapshot_digest,
                    )
                || !ids.insert(publication.id)
                || group.descriptor.as_ref().is_none_or(|descriptor| {
                    !publication_matches_group_descriptor(publication, descriptor)
                })
            {
                return Err(DurableError::Corrupt);
            }
            parent = Some(publication.id);
        }
        if let Some(pending) = &group.pending_publication {
            let next_upper = group
                .publications
                .last()
                .map(|publication| publication.upper.checked_next())
                .unwrap_or(Some(Epoch(0)))
                .ok_or(DurableError::ResourceLimit)?;
            if pending.upper != next_upper
                || pending.upper > manifest.input_head
                || pending.parent != parent
                || pending.owner_generation == 0
                || pending.owner_generation > manifest.fence.owner_generation
                || pending.staging_owner_generation == 0
                || pending.staging_owner_generation > pending.owner_generation
                || pending.snapshot_key.is_empty()
                || pending.snapshot_key.len() > limits.max_manifest_bytes
                || pending.snapshot_bytes == 0
                || pending.snapshot_bytes > limits.max_segment_bytes
                || pending.id
                    != publication_id_for_group(
                        manifest.scope,
                        *group_id,
                        pending.owner_generation,
                        pending.upper,
                        pending.parent,
                        pending.plan_digest,
                        pending.schema_digest,
                        pending.snapshot_digest,
                    )
                || pending.snapshot_key
                    != snapshot_key_for_group(
                        manifest.scope,
                        *group_id,
                        pending.staging_owner_generation,
                        pending.upper,
                        pending.plan_digest,
                        pending.schema_digest,
                        pending.snapshot_digest,
                    )
                || group.descriptor.as_ref().is_none_or(|descriptor| {
                    !publication_matches_group_descriptor(pending, descriptor)
                })
                || !ids.insert(pending.id)
                || !matches!(group.status, PublicationGroupStatus::Active)
            {
                return Err(DurableError::Corrupt);
            }
        }
        let quarantine = match group.status {
            PublicationGroupStatus::Quarantined(quarantine) => Some(quarantine),
            PublicationGroupStatus::Dropped {
                previous_quarantine,
            } => previous_quarantine,
            PublicationGroupStatus::Active => None,
        };
        if let Some(quarantine) = quarantine {
            let published_upper = group
                .publications
                .last()
                .map(|publication| publication.upper)
                .unwrap_or(Epoch(0));
            if group.pending_publication.is_some()
                || group.descriptor.is_none()
                || quarantine.failed_epoch < published_upper
                || quarantine.failed_epoch >= manifest.input_head
                || quarantine.retained_until <= quarantine.failed_epoch
                || (quarantine.replay_state == ReplayState::IncrementalRetained
                    && (manifest.input_head >= quarantine.retained_until
                        || quarantine
                            .retained_until
                            .0
                            .checked_sub(quarantine.failed_epoch.0)
                            .is_none_or(|quota| {
                                usize::try_from(quota)
                                    .map_or(true, |quota| quota > limits.max_input_segments)
                            })))
            {
                return Err(DurableError::Corrupt);
            }
        }
    }
    if manifest.read_pins.len() > limits.max_read_pins {
        return Err(DurableError::ResourceLimit);
    }
    for pin in manifest.read_pins.values() {
        if pin.owner_generation != manifest.fence.owner_generation
            || !manifest
                .publication_groups
                .get(&pin.group_id)
                .is_some_and(|group| {
                    group
                        .publications
                        .iter()
                        .any(|publication| publication.id == pin.publication_id)
                })
        {
            return Err(DurableError::Corrupt);
        }
    }
    validate_catalog_manifest(manifest, limits)?;
    Ok(())
}

fn validate_catalog_manifest(
    manifest: &Manifest,
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let entry_limit = catalog_entry_limit(limits)?;
    let view_count = manifest.catalog.values().try_fold(0usize, |count, schema| {
        count.checked_add(schema.views.len())
    });
    if manifest.catalog.len() > entry_limit
        || view_count.ok_or(DurableError::ResourceLimit)? > entry_limit
    {
        return Err(DurableError::ResourceLimit);
    }
    let mut schema_ids = std::collections::BTreeSet::new();
    let mut view_ids = std::collections::BTreeSet::new();
    let mut group_counts = BTreeMap::<PublicationGroupId, usize>::new();
    for (schema_name, schema) in &manifest.catalog {
        validate_catalog_name(schema_name).map_err(|_| DurableError::Corrupt)?;
        if !schema_ids.insert(schema.id)
            || (schema.dropped && schema.views.values().any(|view| !view.dropped))
        {
            return Err(DurableError::Corrupt);
        }
        for (view_name, view) in &schema.views {
            validate_catalog_name(view_name).map_err(|_| DurableError::Corrupt)?;
            if !view_ids.insert(view.view_id) {
                return Err(DurableError::Corrupt);
            }
            let group = manifest
                .publication_groups
                .get(&view.group_id)
                .ok_or(DurableError::Corrupt)?;
            let descriptor = group.descriptor.as_ref().ok_or(DurableError::Corrupt)?;
            if !descriptor.members.contains_key(&view.view_id)
                || (view.dropped != matches!(group.status, PublicationGroupStatus::Dropped { .. }))
            {
                return Err(DurableError::Corrupt);
            }
            *group_counts.entry(view.group_id).or_default() += 1;
        }
    }
    for (group_id, count) in group_counts {
        let group = manifest
            .publication_groups
            .get(&group_id)
            .ok_or(DurableError::Corrupt)?;
        if group
            .descriptor
            .as_ref()
            .is_none_or(|descriptor| descriptor.members.len() != count)
        {
            return Err(DurableError::Corrupt);
        }
    }
    Ok(())
}

fn validate_input(input: &InputTransaction) -> Result<(), Rejection> {
    if input.schemas.iter().any(|schema| schema.version == 0)
        || input
            .schemas
            .windows(2)
            .any(|pair| pair[0].relation >= pair[1].relation)
    {
        return Err(Rejection::SchemaMismatch);
    }
    for change in &input.changes {
        let Ok(index) = input
            .schemas
            .binary_search_by_key(&change.key.relation, |schema| schema.relation)
        else {
            return Err(Rejection::SchemaMismatch);
        };
        let schema = &input.schemas[index];
        if change.key.key.validate(&schema.key).is_err()
            || change
                .before
                .as_ref()
                .is_some_and(|row| row.validate(&schema.image).is_err())
            || change
                .after
                .as_ref()
                .is_some_and(|row| row.validate(&schema.image).is_err())
        {
            return Err(Rejection::SchemaMismatch);
        }
    }
    Ok(())
}

fn validate_source_identity(input: &InputTransaction) -> Result<(), DurableError> {
    if input.source_transaction.is_some_and(|source| {
        input.identity.client != source.source || input.identity.generation != source.incarnation
    }) {
        return Err(DurableError::SourceIdentityMismatch);
    }
    Ok(())
}

fn manifest_path(root: &Path, revision: u64, digest: [u8; 32]) -> String {
    format!("{}/manifests/{revision}-{}", root.as_ref(), hex(&digest))
}

fn segment_path(
    root: &Path,
    fence: Fence,
    identity: InputIdentity,
    revision: u64,
    position: Epoch,
    digest: PayloadDigest,
) -> Path {
    Path::from(format!(
        "{}/attempts/{:016x}/{:032x}/{:016x}/{:016x}/{:016x}-{:016x}-{}",
        root.as_ref(),
        fence.owner_generation,
        identity.client.0,
        identity.generation.0,
        identity.sequence.0,
        revision,
        position.0,
        hex(&digest.0)
    ))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

struct Encoder {
    bytes: Vec<u8>,
    limit: usize,
}

impl Encoder {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    fn raw(&mut self, value: &[u8]) -> Result<(), DurableError> {
        let next = self
            .bytes
            .len()
            .checked_add(value.len())
            .ok_or(DurableError::ResourceLimit)?;
        if next > self.limit.saturating_sub(CHECKSUM_BYTES) {
            return Err(DurableError::ResourceLimit);
        }
        if next > self.bytes.capacity() {
            let body_limit = self.limit.saturating_sub(CHECKSUM_BYTES);
            let target = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(next)
                .min(body_limit);
            self.bytes
                .try_reserve_exact(target - self.bytes.len())
                .map_err(|_| DurableError::ResourceLimit)?;
        }
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn u8(&mut self, value: u8) -> Result<(), DurableError> {
        self.raw(&[value])
    }
    fn u16(&mut self, value: u16) -> Result<(), DurableError> {
        self.raw(&value.to_le_bytes())
    }
    fn u32(&mut self, value: u32) -> Result<(), DurableError> {
        self.raw(&value.to_le_bytes())
    }
    fn i64(&mut self, value: i64) -> Result<(), DurableError> {
        self.raw(&value.to_le_bytes())
    }
    fn u64(&mut self, value: u64) -> Result<(), DurableError> {
        self.raw(&value.to_le_bytes())
    }
    fn u128(&mut self, value: u128) -> Result<(), DurableError> {
        self.raw(&value.to_le_bytes())
    }
    fn bytes(&mut self, value: &[u8]) -> Result<(), DurableError> {
        self.u32(u32::try_from(value.len()).map_err(|_| DurableError::ResourceLimit)?)?;
        self.raw(value)
    }
    fn string(&mut self, value: &str) -> Result<(), DurableError> {
        self.bytes(value.as_bytes())
    }
    fn sealed(mut self) -> Result<Vec<u8>, DurableError> {
        let digest: [u8; 32] = Sha256::digest(&self.bytes).into();
        self.bytes
            .try_reserve_exact(digest.len())
            .map_err(|_| DurableError::ResourceLimit)?;
        self.bytes.extend_from_slice(&digest);
        if self.bytes.len() > self.limit {
            return Err(DurableError::ResourceLimit);
        }
        Ok(self.bytes)
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
    format_version: u16,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8], limit: usize, magic: &[u8; 4]) -> Result<Self, DurableError> {
        Self::new_with_versions(bytes, limit, magic, &[FORMAT_VERSION])
    }

    fn new_with_versions(
        bytes: &'a [u8],
        limit: usize,
        magic: &[u8; 4],
        supported_versions: &[u16],
    ) -> Result<Self, DurableError> {
        if bytes.len() > limit || bytes.len() < 4 + 2 + CHECKSUM_BYTES {
            return Err(DurableError::Corrupt);
        }
        let (body, supplied) = bytes.split_at(bytes.len() - CHECKSUM_BYTES);
        let actual: [u8; 32] = Sha256::digest(body).into();
        if supplied != actual {
            return Err(DurableError::Corrupt);
        }
        let mut decoder = Self {
            bytes: body,
            offset: 0,
            format_version: 0,
        };
        let found_magic = decoder.raw(4)?;
        let format_version = decoder.u16()?;
        if found_magic != magic || !supported_versions.contains(&format_version) {
            return Err(DurableError::Corrupt);
        }
        decoder.format_version = format_version;
        Ok(decoder)
    }

    fn raw(&mut self, length: usize) -> Result<&'a [u8], DurableError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or(DurableError::Corrupt)?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or(DurableError::Corrupt)?;
        self.offset = end;
        Ok(bytes)
    }
    fn u8(&mut self) -> Result<u8, DurableError> {
        Ok(self.raw(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, DurableError> {
        Ok(u16::from_le_bytes(
            self.raw(2)?.try_into().map_err(|_| DurableError::Corrupt)?,
        ))
    }
    fn u32(&mut self) -> Result<u32, DurableError> {
        Ok(u32::from_le_bytes(
            self.raw(4)?.try_into().map_err(|_| DurableError::Corrupt)?,
        ))
    }
    fn i64(&mut self) -> Result<i64, DurableError> {
        Ok(i64::from_le_bytes(
            self.raw(8)?.try_into().map_err(|_| DurableError::Corrupt)?,
        ))
    }
    fn u64(&mut self) -> Result<u64, DurableError> {
        Ok(u64::from_le_bytes(
            self.raw(8)?.try_into().map_err(|_| DurableError::Corrupt)?,
        ))
    }
    fn u128(&mut self) -> Result<u128, DurableError> {
        Ok(u128::from_le_bytes(
            self.raw(16)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        ))
    }
    fn bytes(&mut self, max: usize) -> Result<&'a [u8], DurableError> {
        let length = usize::try_from(self.u32()?).map_err(|_| DurableError::Corrupt)?;
        if length > max {
            return Err(DurableError::ResourceLimit);
        }
        self.raw(length)
    }
    fn owned_bytes(&mut self, max: usize) -> Result<Vec<u8>, DurableError> {
        let bytes = self.bytes(max)?;
        let mut copy = Vec::new();
        copy.try_reserve_exact(bytes.len())
            .map_err(|_| DurableError::ResourceLimit)?;
        copy.extend_from_slice(bytes);
        Ok(copy)
    }
    fn string(&mut self, max: usize) -> Result<String, DurableError> {
        let bytes = self.bytes(max)?;
        let mut copy = Vec::new();
        copy.try_reserve_exact(bytes.len())
            .map_err(|_| DurableError::ResourceLimit)?;
        copy.extend_from_slice(bytes);
        String::from_utf8(copy).map_err(|_| DurableError::Corrupt)
    }
    fn finish(self) -> Result<(), DurableError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(DurableError::Corrupt)
        }
    }
}

fn checksum(bytes: &[u8]) -> Result<[u8; 32], DurableError> {
    Ok(Sha256::digest(bytes).into())
}

fn encode_scope(encoder: &mut Encoder, scope: Scope) -> Result<(), DurableError> {
    encoder.raw(&scope.run)?;
    encoder.raw(&scope.tenant)?;
    encoder.raw(&scope.database)?;
    encoder.raw(&scope.domain)?;
    encoder.raw(&scope.stream)
}

fn decode_scope(decoder: &mut Decoder<'_>) -> Result<Scope, DurableError> {
    Ok(Scope {
        run: decoder
            .raw(16)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
        tenant: decoder
            .raw(16)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
        database: decoder
            .raw(16)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
        domain: decoder
            .raw(16)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
        stream: decoder
            .raw(16)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
    })
}

fn encode_fence(encoder: &mut Encoder, fence: Fence) -> Result<(), DurableError> {
    encoder.u64(fence.owner_generation)?;
    encoder.u64(fence.catalog_revision)?;
    encoder.u64(fence.authorization_revision)
}

fn decode_fence(decoder: &mut Decoder<'_>) -> Result<Fence, DurableError> {
    Ok(Fence {
        owner_generation: decoder.u64()?,
        catalog_revision: decoder.u64()?,
        authorization_revision: decoder.u64()?,
    })
}

fn encode_identity(encoder: &mut Encoder, identity: InputIdentity) -> Result<(), DurableError> {
    encoder.u128(identity.client.0)?;
    encoder.u64(identity.generation.0)?;
    encoder.u64(identity.sequence.0)
}

fn decode_identity(decoder: &mut Decoder<'_>) -> Result<InputIdentity, DurableError> {
    Ok(InputIdentity {
        client: ClientId(decoder.u128()?),
        generation: ClientGeneration(decoder.u64()?),
        sequence: Sequence(decoder.u64()?),
    })
}

fn encode_root(root: &Root, limit: usize) -> Result<Vec<u8>, DurableError> {
    let mut encoder = Encoder::new(limit);
    encoder.raw(ROOT_MAGIC)?;
    encoder.u16(FORMAT_VERSION)?;
    encode_scope(&mut encoder, root.scope)?;
    encoder.u64(root.revision)?;
    encoder.string(&root.manifest_path)?;
    encoder.raw(&root.manifest_digest)?;
    encoder.sealed()
}

fn decode_root(bytes: &[u8], limit: usize) -> Result<Root, DurableError> {
    let mut decoder = Decoder::new(bytes, limit, ROOT_MAGIC)?;
    let root = Root {
        scope: decode_scope(&mut decoder)?,
        revision: decoder.u64()?,
        manifest_path: decoder.string(limit)?,
        manifest_digest: decoder
            .raw(32)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
    };
    decoder.finish()?;
    Ok(root)
}

fn encode_manifest(manifest: &Manifest, limit: usize) -> Result<Vec<u8>, DurableError> {
    encode_manifest_with_version(manifest, limit, MANIFEST_FORMAT_VERSION)
}

fn encode_manifest_with_version(
    manifest: &Manifest,
    limit: usize,
    format_version: u16,
) -> Result<Vec<u8>, DurableError> {
    if !matches!(
        format_version,
        MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR
            | MANIFEST_FORMAT_WITH_GROUPS
            | MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING
            | MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS
            | MANIFEST_FORMAT_WITH_DROPPED_GROUPS
            | MANIFEST_FORMAT_WITH_NAMED_CATALOG
            | MANIFEST_FORMAT_WITH_DURABLE_READ_PINS
            | MANIFEST_FORMAT_WITH_AUTHORIZATION
    ) {
        return Err(DurableError::Corrupt);
    }
    if format_version < MANIFEST_FORMAT_WITH_NAMED_CATALOG && !manifest.catalog.is_empty() {
        return Err(DurableError::Corrupt);
    }
    if format_version < MANIFEST_FORMAT_WITH_AUTHORIZATION && manifest.authorization.is_some() {
        return Err(DurableError::Corrupt);
    }
    let mut encoder = Encoder::new(limit);
    encoder.raw(MANIFEST_MAGIC)?;
    encoder.u16(format_version)?;
    encode_scope(&mut encoder, manifest.scope)?;
    encode_fence(&mut encoder, manifest.fence)?;
    encoder.u64(manifest.revision)?;
    encoder.u64(manifest.input_head.0)?;
    if format_version < MANIFEST_FORMAT_WITH_GROUPS {
        let default_group = manifest
            .publication_groups
            .get(&default_publication_group(manifest.scope))
            .ok_or(DurableError::Corrupt)?;
        encoder.u64(default_group.slate_epoch)?;
    }
    encoder.u32(u32::try_from(manifest.clients.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for (id, client) in &manifest.clients {
        encoder.u128(id.0)?;
        encoder.u64(client.generation.0)?;
        encoder.u64(client.replay_floor.0)?;
        encoder.u8(u8::from(client.closed))?;
        encoder
            .u32(u32::try_from(client.outcomes.len()).map_err(|_| DurableError::ResourceLimit)?)?;
        for (sequence, recorded) in &client.outcomes {
            encoder.u64(sequence.0)?;
            encoder.raw(&recorded.digest.0)?;
            encode_outcome(&mut encoder, recorded.outcome)?;
        }
    }
    encoder
        .u32(u32::try_from(manifest.segments.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for segment in &manifest.segments {
        encoder.string(&segment.path)?;
        encoder.u64(u64::try_from(segment.size).map_err(|_| DurableError::ResourceLimit)?)?;
        encoder.u64(segment.attempt_revision)?;
        encoder.u64(segment.position.0)?;
        encode_identity(&mut encoder, segment.identity)?;
        encoder.raw(&segment.digest.0)?;
        encoder.raw(&segment.checksum)?;
    }
    if format_version < MANIFEST_FORMAT_WITH_GROUPS {
        let group = manifest
            .publication_groups
            .get(&default_publication_group(manifest.scope))
            .ok_or(DurableError::Corrupt)?;
        encoder.u32(
            u32::try_from(group.publications.len()).map_err(|_| DurableError::ResourceLimit)?,
        )?;
        for publication in &group.publications {
            encode_publication(&mut encoder, publication)?;
        }
        match &group.pending_publication {
            Some(publication) => {
                encoder.u8(1)?;
                encode_publication(&mut encoder, publication)?;
            }
            None => encoder.u8(0)?,
        }
    } else {
        if manifest.publication_groups.len() > u32::MAX as usize {
            return Err(DurableError::ResourceLimit);
        }
        encoder.u32(
            u32::try_from(manifest.publication_groups.len())
                .map_err(|_| DurableError::ResourceLimit)?,
        )?;
        for (id, group) in &manifest.publication_groups {
            encoder.raw(&id.0)?;
            match &group.descriptor {
                Some(descriptor) => {
                    encoder.u8(1)?;
                    encoder.u64(descriptor.catalog_revision)?;
                    if format_version >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
                        encoder.u32(
                            u32::try_from(descriptor.members.len())
                                .map_err(|_| DurableError::ResourceLimit)?,
                        )?;
                        for (view_id, member) in &descriptor.members {
                            encoder.raw(&view_id.0)?;
                            encode_optional_u64(&mut encoder, member.plan_revision)?;
                            encode_optional_digest(&mut encoder, member.plan_digest)?;
                            encode_optional_u64(&mut encoder, member.schema_revision)?;
                            encode_optional_digest(&mut encoder, member.schema_digest)?;
                            encode_optional_digest(&mut encoder, member.input_schema_digest)?;
                            encode_optional_bytes(&mut encoder, member.plan_descriptor.as_deref())?;
                        }
                    } else {
                        if descriptor.members.len() != 1 {
                            return Err(DurableError::Corrupt);
                        }
                        let member = descriptor
                            .members
                            .values()
                            .next()
                            .ok_or(DurableError::Corrupt)?;
                        encoder.u64(member.plan_revision.ok_or(DurableError::Corrupt)?)?;
                        encoder.raw(&member.plan_digest.ok_or(DurableError::Corrupt)?)?;
                        encoder.u64(member.schema_revision.ok_or(DurableError::Corrupt)?)?;
                        encoder.raw(&member.schema_digest.ok_or(DurableError::Corrupt)?)?;
                        if format_version >= MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING {
                            encode_optional_digest(&mut encoder, member.input_schema_digest)?;
                            encode_optional_bytes(&mut encoder, member.plan_descriptor.as_deref())?;
                        }
                    }
                }
                None => encoder.u8(0)?,
            }
            encoder.u64(group.slate_epoch)?;
            if format_version >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
                match group.replay_floor {
                    Some(floor) => {
                        encoder.u8(1)?;
                        encoder.u64(floor.0)?;
                    }
                    None => encoder.u8(0)?,
                }
            }
            encode_group_status(&mut encoder, group.status, format_version)?;
            encoder.u32(
                u32::try_from(group.publications.len()).map_err(|_| DurableError::ResourceLimit)?,
            )?;
            for publication in &group.publications {
                encode_publication(&mut encoder, publication)?;
            }
            match &group.pending_publication {
                Some(publication) => {
                    encoder.u8(1)?;
                    encode_publication(&mut encoder, publication)?;
                }
                None => encoder.u8(0)?,
            }
        }
    }
    if format_version >= MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR {
        match &manifest.plan_descriptor {
            Some(descriptor) => {
                encoder.u8(1)?;
                encoder.bytes(descriptor)?;
            }
            None => encoder.u8(0)?,
        }
    }
    if format_version >= MANIFEST_FORMAT_WITH_NAMED_CATALOG {
        encode_catalog(&mut encoder, &manifest.catalog)?;
    }
    if format_version >= MANIFEST_FORMAT_WITH_DURABLE_READ_PINS {
        if manifest.read_pins.len() > u32::MAX as usize {
            return Err(DurableError::ResourceLimit);
        }
        encoder.u32(
            u32::try_from(manifest.read_pins.len()).map_err(|_| DurableError::ResourceLimit)?,
        )?;
        for (id, pin) in &manifest.read_pins {
            encoder.raw(&id.0)?;
            encoder.raw(&pin.group_id.0)?;
            encoder.raw(&pin.publication_id.0)?;
            encoder.u64(pin.owner_generation)?;
        }
    } else if !manifest.read_pins.is_empty() {
        return Err(DurableError::Corrupt);
    }
    if format_version >= MANIFEST_FORMAT_WITH_AUTHORIZATION {
        match &manifest.authorization {
            Some(authorization) => {
                encoder.u8(1)?;
                encode_authorization(&mut encoder, authorization)?;
            }
            None => encoder.u8(0)?,
        }
    }
    encoder.sealed()
}

fn encode_authorization(
    encoder: &mut Encoder,
    authorization: &AuthorizationState,
) -> Result<(), DurableError> {
    validate_principal(&authorization.owner_principal)?;
    if authorization.principals.len() > MAX_AUTHORIZATION_PRINCIPALS
        || authorization.grants.len() > MAX_AUTHORIZATION_GRANTS
    {
        return Err(DurableError::ResourceLimit);
    }
    encoder.string(&authorization.owner_principal)?;
    encoder.u32(
        u32::try_from(authorization.principals.len()).map_err(|_| DurableError::ResourceLimit)?,
    )?;
    for (principal, reference) in &authorization.principals {
        validate_principal(principal)?;
        validate_secret_reference(reference.as_str())?;
        encoder.string(principal)?;
        encoder.string(reference.as_str())?;
    }
    encoder
        .u32(u32::try_from(authorization.grants.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for grant in &authorization.grants {
        encoder.string(&grant.principal)?;
        encoder.raw(&grant.schema_id.0)?;
        encoder.raw(&grant.view_id.0)?;
        encoder.u8(match grant.privilege {
            CatalogPrivilege::Select => 1,
        })?;
    }
    Ok(())
}

fn encode_catalog(
    encoder: &mut Encoder,
    catalog: &BTreeMap<String, CatalogSchema>,
) -> Result<(), DurableError> {
    encoder.u32(u32::try_from(catalog.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for (schema_name, schema) in catalog {
        validate_catalog_name(schema_name)?;
        encoder.string(schema_name)?;
        encoder.raw(&schema.id.0)?;
        encoder.u8(u8::from(schema.dropped))?;
        encoder.u32(u32::try_from(schema.views.len()).map_err(|_| DurableError::ResourceLimit)?)?;
        for (view_name, view) in &schema.views {
            validate_catalog_name(view_name)?;
            encoder.string(view_name)?;
            encoder.raw(&view.group_id.0)?;
            encoder.raw(&view.view_id.0)?;
            encoder.u8(u8::from(view.dropped))?;
        }
    }
    Ok(())
}

fn decode_catalog(
    decoder: &mut Decoder<'_>,
    limits: DurableLimits,
) -> Result<BTreeMap<String, CatalogSchema>, DurableError> {
    let entry_limit = catalog_entry_limit(limits)?;
    let schema_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if schema_count > entry_limit {
        return Err(DurableError::ResourceLimit);
    }
    let mut catalog = BTreeMap::new();
    let mut total_views = 0usize;
    let mut previous_schema: Option<String> = None;
    for _ in 0..schema_count {
        let name = decoder.string(MAX_CATALOG_NAME_BYTES)?;
        validate_catalog_name(&name)?;
        if previous_schema
            .as_ref()
            .is_some_and(|previous| previous >= &name)
        {
            return Err(DurableError::Corrupt);
        }
        let id = SchemaId(
            decoder
                .raw(16)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        );
        let dropped = decode_catalog_flag(decoder)?;
        let view_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
        total_views = total_views
            .checked_add(view_count)
            .ok_or(DurableError::ResourceLimit)?;
        if total_views > entry_limit {
            return Err(DurableError::ResourceLimit);
        }
        let mut views = BTreeMap::new();
        let mut previous_view: Option<String> = None;
        for _ in 0..view_count {
            let view_name = decoder.string(MAX_CATALOG_NAME_BYTES)?;
            validate_catalog_name(&view_name)?;
            if previous_view
                .as_ref()
                .is_some_and(|previous| previous >= &view_name)
            {
                return Err(DurableError::Corrupt);
            }
            let group_id = PublicationGroupId(
                decoder
                    .raw(16)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let view_id = ViewId(
                decoder
                    .raw(16)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let view_dropped = decode_catalog_flag(decoder)?;
            views.insert(
                view_name.clone(),
                CatalogView {
                    group_id,
                    view_id,
                    dropped: view_dropped,
                },
            );
            previous_view = Some(view_name);
        }
        catalog.insert(name.clone(), CatalogSchema { id, dropped, views });
        previous_schema = Some(name);
    }
    Ok(catalog)
}

fn decode_catalog_flag(decoder: &mut Decoder<'_>) -> Result<bool, DurableError> {
    match decoder.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(DurableError::Corrupt),
    }
}

fn decode_manifest(bytes: &[u8], limits: DurableLimits) -> Result<Manifest, DurableError> {
    let mut decoder = Decoder::new_with_versions(
        bytes,
        limits.max_manifest_bytes,
        MANIFEST_MAGIC,
        &[
            FORMAT_VERSION,
            MANIFEST_FORMAT_WITH_PUBLICATIONS,
            MANIFEST_FORMAT_WITH_PENDING,
            MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR,
            MANIFEST_FORMAT_WITH_GROUPS,
            MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING,
            MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS,
            MANIFEST_FORMAT_WITH_DROPPED_GROUPS,
            MANIFEST_FORMAT_WITH_NAMED_CATALOG,
            MANIFEST_FORMAT_WITH_DURABLE_READ_PINS,
            MANIFEST_FORMAT_WITH_AUTHORIZATION,
        ],
    )?;
    let manifest_format = decoder.format_version;
    let scope = decode_scope(&mut decoder)?;
    let fence = decode_fence(&mut decoder)?;
    let revision = decoder.u64()?;
    let input_head = Epoch(decoder.u64()?);
    let legacy_slate_epoch = if (MANIFEST_FORMAT_WITH_PUBLICATIONS..MANIFEST_FORMAT_WITH_GROUPS)
        .contains(&manifest_format)
    {
        decoder.u64()?
    } else {
        0
    };
    let client_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if client_count > limits.admission.max_clients {
        return Err(DurableError::ResourceLimit);
    }
    let mut clients = BTreeMap::new();
    let mut outcome_count = 0usize;
    for _ in 0..client_count {
        let id = ClientId(decoder.u128()?);
        let generation = ClientGeneration(decoder.u64()?);
        let replay_floor = Sequence(decoder.u64()?);
        let closed = match decoder.u8()? {
            0 => false,
            1 => true,
            _ => return Err(DurableError::Corrupt),
        };
        let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
        outcome_count = outcome_count
            .checked_add(count)
            .ok_or(DurableError::Corrupt)?;
        if outcome_count > limits.admission.max_outcomes {
            return Err(DurableError::ResourceLimit);
        }
        let mut outcomes = BTreeMap::new();
        for _ in 0..count {
            let sequence = Sequence(decoder.u64()?);
            let digest = PayloadDigest(
                decoder
                    .raw(32)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let outcome = decode_outcome(&mut decoder)?;
            if matches!(outcome, Outcome::Accepted { position } if position >= input_head)
                || matches!(outcome, Outcome::Rejected { at, .. } if at > input_head)
            {
                return Err(DurableError::Corrupt);
            }
            if sequence < replay_floor
                || sequence.0 - replay_floor.0 >= limits.admission.max_sequence_span
                || outcomes
                    .insert(sequence, Recorded { digest, outcome })
                    .is_some()
            {
                return Err(DurableError::Corrupt);
            }
        }
        if clients
            .insert(
                id,
                Client {
                    generation,
                    replay_floor,
                    closed,
                    outcomes,
                },
            )
            .is_some()
        {
            return Err(DurableError::Corrupt);
        }
    }
    let segment_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if segment_count > limits.max_input_segments {
        return Err(DurableError::ResourceLimit);
    }
    let mut segments = Vec::new();
    segments
        .try_reserve_exact(segment_count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..segment_count {
        let path = decoder.string(limits.max_manifest_bytes)?;
        let size = usize::try_from(decoder.u64()?).map_err(|_| DurableError::Corrupt)?;
        let attempt_revision = decoder.u64()?;
        let position = Epoch(decoder.u64()?);
        let identity = decode_identity(&mut decoder)?;
        let digest = PayloadDigest(
            decoder
                .raw(32)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        );
        let checksum = decoder
            .raw(32)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?;
        segments.push(SegmentRef {
            path,
            size,
            attempt_revision,
            position,
            identity,
            digest,
            checksum,
        });
    }
    let mut publication_groups = BTreeMap::new();
    if manifest_format >= MANIFEST_FORMAT_WITH_GROUPS {
        let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
        let max_stored_groups = limits
            .max_publication_groups
            .checked_add(1)
            .ok_or(DurableError::ResourceLimit)?;
        if count == 0 || count > max_stored_groups {
            return Err(if count > max_stored_groups {
                DurableError::ResourceLimit
            } else {
                DurableError::Corrupt
            });
        }
        for _ in 0..count {
            let id = PublicationGroupId(
                decoder
                    .raw(16)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let descriptor = match decoder.u8()? {
                0 => None,
                1 => {
                    let catalog_revision = decoder.u64()?;
                    let members = if manifest_format
                        >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS
                    {
                        let member_count =
                            usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
                        if member_count == 0 || member_count > limits.max_group_members {
                            return Err(if member_count > limits.max_group_members {
                                DurableError::ResourceLimit
                            } else {
                                DurableError::Corrupt
                            });
                        }
                        let mut members = BTreeMap::new();
                        let mut previous = None;
                        for _ in 0..member_count {
                            let view_id = ViewId(
                                decoder
                                    .raw(16)?
                                    .try_into()
                                    .map_err(|_| DurableError::Corrupt)?,
                            );
                            if previous.is_some_and(|previous| previous >= view_id) {
                                return Err(DurableError::Corrupt);
                            }
                            let member = RecoveredPublicationViewDescriptor {
                                view_id,
                                plan_revision: decode_optional_u64(&mut decoder)?,
                                plan_digest: decode_optional_digest(&mut decoder)?,
                                schema_revision: decode_optional_u64(&mut decoder)?,
                                schema_digest: decode_optional_digest(&mut decoder)?,
                                input_schema_digest: decode_optional_digest(&mut decoder)?,
                                plan_descriptor: decode_optional_bytes(
                                    &mut decoder,
                                    limits.max_manifest_bytes,
                                )?,
                            };
                            if members.insert(view_id, member).is_some() {
                                return Err(DurableError::Corrupt);
                            }
                            previous = Some(view_id);
                        }
                        members
                    } else {
                        let plan_revision = decoder.u64()?;
                        let plan_digest = decoder
                            .raw(32)?
                            .try_into()
                            .map_err(|_| DurableError::Corrupt)?;
                        let schema_revision = decoder.u64()?;
                        let schema_digest = decoder
                            .raw(32)?
                            .try_into()
                            .map_err(|_| DurableError::Corrupt)?;
                        let input_schema_digest =
                            if manifest_format >= MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING {
                                decode_optional_digest(&mut decoder)?
                            } else {
                                None
                            };
                        let plan_descriptor =
                            if manifest_format >= MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING {
                                decode_optional_bytes(&mut decoder, limits.max_manifest_bytes)?
                            } else {
                                None
                            };
                        BTreeMap::from([(
                            ViewId(id.0),
                            RecoveredPublicationViewDescriptor {
                                view_id: ViewId(id.0),
                                plan_revision: Some(plan_revision),
                                plan_digest: Some(plan_digest),
                                schema_revision: Some(schema_revision),
                                schema_digest: Some(schema_digest),
                                input_schema_digest,
                                plan_descriptor,
                            },
                        )])
                    };
                    Some(GroupDescriptor {
                        catalog_revision,
                        members,
                    })
                }
                _ => return Err(DurableError::Corrupt),
            };
            let slate_epoch = decoder.u64()?;
            let replay_floor =
                if manifest_format >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
                    match decoder.u8()? {
                        0 => None,
                        1 => Some(Epoch(decoder.u64()?)),
                        _ => return Err(DurableError::Corrupt),
                    }
                } else {
                    None
                };
            let status = decode_group_status(&mut decoder, manifest_format, limits)?;
            let replay_floor =
                if manifest_format >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
                    replay_floor
                } else {
                    replay_floor_for_status(status)
                };
            let publication_count =
                usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
            if publication_count > limits.max_input_segments.saturating_add(1) {
                return Err(DurableError::ResourceLimit);
            }
            let mut publications = Vec::new();
            publications
                .try_reserve_exact(publication_count)
                .map_err(|_| DurableError::ResourceLimit)?;
            for _ in 0..publication_count {
                publications.push(decode_publication(&mut decoder, limits, manifest_format)?);
            }
            let pending_publication = match decoder.u8()? {
                0 => None,
                1 => Some(decode_publication(&mut decoder, limits, manifest_format)?),
                _ => return Err(DurableError::Corrupt),
            };
            if publication_groups
                .insert(
                    id,
                    PublicationGroup {
                        descriptor,
                        slate_epoch,
                        replay_floor,
                        pending_publication,
                        publications,
                        status,
                    },
                )
                .is_some()
            {
                return Err(DurableError::Corrupt);
            }
        }
    } else {
        let mut publications = Vec::new();
        if manifest_format >= MANIFEST_FORMAT_WITH_PUBLICATIONS {
            let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
            if count > limits.max_input_segments.saturating_add(1) {
                return Err(DurableError::ResourceLimit);
            }
            publications
                .try_reserve_exact(count)
                .map_err(|_| DurableError::ResourceLimit)?;
            for _ in 0..count {
                publications.push(decode_publication(&mut decoder, limits, manifest_format)?);
            }
        }
        let pending_publication = if manifest_format >= MANIFEST_FORMAT_WITH_PENDING {
            match decoder.u8()? {
                0 => None,
                1 => Some(decode_publication(&mut decoder, limits, manifest_format)?),
                _ => return Err(DurableError::Corrupt),
            }
        } else {
            None
        };
        let descriptor_source = publications.first().or(pending_publication.as_ref());
        let group_id = default_publication_group(scope);
        let descriptor = descriptor_source.map(|publication| {
            descriptor_from_publication(fence.catalog_revision, group_id, publication)
        });
        publication_groups.insert(
            group_id,
            PublicationGroup {
                descriptor,
                slate_epoch: legacy_slate_epoch,
                replay_floor: Some(Epoch(0)),
                pending_publication,
                publications,
                status: PublicationGroupStatus::Active,
            },
        );
    }
    let plan_descriptor = if manifest_format >= MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR {
        match decoder.u8()? {
            0 => None,
            1 => Some(decoder.owned_bytes(limits.max_manifest_bytes)?),
            _ => return Err(DurableError::Corrupt),
        }
    } else {
        None
    };
    let catalog = if manifest_format >= MANIFEST_FORMAT_WITH_NAMED_CATALOG {
        decode_catalog(&mut decoder, limits)?
    } else {
        BTreeMap::new()
    };
    let mut read_pins = BTreeMap::new();
    if manifest_format >= MANIFEST_FORMAT_WITH_DURABLE_READ_PINS {
        let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
        if count > limits.max_read_pins {
            return Err(DurableError::ResourceLimit);
        }
        for _ in 0..count {
            let id = ReadPinId(
                decoder
                    .raw(16)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let group_id = PublicationGroupId(
                decoder
                    .raw(16)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let publication_id = PublicationId(
                decoder
                    .raw(32)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            let owner_generation = decoder.u64()?;
            if owner_generation == 0
                || read_pins
                    .insert(
                        id,
                        ReadPinRecord {
                            group_id,
                            publication_id,
                            owner_generation,
                        },
                    )
                    .is_some()
            {
                return Err(DurableError::Corrupt);
            }
        }
    }
    let authorization = if manifest_format >= MANIFEST_FORMAT_WITH_AUTHORIZATION {
        match decoder.u8()? {
            0 => None,
            1 => Some(decode_authorization(&mut decoder)?),
            _ => return Err(DurableError::Corrupt),
        }
    } else {
        None
    };
    decoder.finish()?;
    let mut manifest = Manifest {
        scope,
        fence,
        revision,
        input_head,
        plan_descriptor,
        clients,
        segments,
        publication_groups,
        catalog,
        read_pins,
        authorization,
    };
    if manifest_format < MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
        release_expired_group_floors(&mut manifest);
    }
    validate_publication_history(&manifest, limits)?;
    if let Some(authorization) = &manifest.authorization {
        validate_authorization_state(authorization, &manifest, limits)
            .map_err(|_| DurableError::Corrupt)?;
    }
    Ok(manifest)
}

fn decode_authorization(decoder: &mut Decoder<'_>) -> Result<AuthorizationState, DurableError> {
    let owner_principal = decoder.string(MAX_CATALOG_NAME_BYTES)?;
    validate_principal(&owner_principal).map_err(|_| DurableError::Corrupt)?;
    let principal_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if principal_count == 0 || principal_count > MAX_AUTHORIZATION_PRINCIPALS {
        return Err(DurableError::ResourceLimit);
    }
    let mut principals = BTreeMap::new();
    let mut previous_principal: Option<String> = None;
    for _ in 0..principal_count {
        let principal = decoder.string(MAX_CATALOG_NAME_BYTES)?;
        validate_principal(&principal).map_err(|_| DurableError::Corrupt)?;
        if previous_principal
            .as_ref()
            .is_some_and(|previous| previous >= &principal)
        {
            return Err(DurableError::Corrupt);
        }
        let reference = decoder.string(MAX_SECRET_REFERENCE_BYTES)?;
        let reference = SecretReference::new(reference).map_err(|_| DurableError::Corrupt)?;
        principals.insert(principal.clone(), reference);
        previous_principal = Some(principal);
    }

    let grant_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if grant_count > MAX_AUTHORIZATION_GRANTS {
        return Err(DurableError::ResourceLimit);
    }
    let mut grants = BTreeSet::new();
    let mut previous_grant: Option<CatalogGrant> = None;
    for _ in 0..grant_count {
        let principal = decoder.string(MAX_CATALOG_NAME_BYTES)?;
        validate_principal(&principal).map_err(|_| DurableError::Corrupt)?;
        let schema_id = SchemaId(
            decoder
                .raw(16)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        );
        let view_id = ViewId(
            decoder
                .raw(16)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        );
        let privilege = match decoder.u8()? {
            1 => CatalogPrivilege::Select,
            _ => return Err(DurableError::Corrupt),
        };
        let grant = CatalogGrant {
            principal,
            schema_id,
            view_id,
            privilege,
        };
        if previous_grant
            .as_ref()
            .is_some_and(|previous| previous >= &grant)
            || !grants.insert(grant.clone())
        {
            return Err(DurableError::Corrupt);
        }
        previous_grant = Some(grant);
    }
    Ok(AuthorizationState {
        owner_principal,
        principals,
        grants,
    })
}

fn encode_group_status(
    encoder: &mut Encoder,
    status: PublicationGroupStatus,
    format_version: u16,
) -> Result<(), DurableError> {
    match status {
        PublicationGroupStatus::Active => encoder.u8(0),
        PublicationGroupStatus::Quarantined(quarantine) => {
            encoder.u8(1)?;
            encode_quarantine(encoder, quarantine, format_version)
        }
        PublicationGroupStatus::Dropped {
            previous_quarantine,
        } => {
            if format_version < MANIFEST_FORMAT_WITH_DROPPED_GROUPS {
                return Err(DurableError::Corrupt);
            }
            encoder.u8(2)?;
            match previous_quarantine {
                Some(quarantine) => {
                    encoder.u8(1)?;
                    encode_quarantine(encoder, quarantine, format_version)
                }
                None => encoder.u8(0),
            }
        }
    }
}

fn encode_quarantine(
    encoder: &mut Encoder,
    quarantine: Quarantine,
    format_version: u16,
) -> Result<(), DurableError> {
    encoder.u64(quarantine.failed_epoch.0)?;
    if format_version >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
        encoder.u64(quarantine.retained_until.0)?;
    }
    encoder.u8(match quarantine.code {
        QuarantineCode::Evaluation => 0,
        QuarantineCode::Overflow => 1,
        QuarantineCode::ResourceLimit => 2,
    })?;
    encoder.raw(&quarantine.diagnostic_digest)?;
    encoder.u8(match quarantine.replay_state {
        ReplayState::IncrementalRetained => 0,
        ReplayState::BackfillRequired => 1,
    })
}

fn decode_group_status(
    decoder: &mut Decoder<'_>,
    format_version: u16,
    limits: DurableLimits,
) -> Result<PublicationGroupStatus, DurableError> {
    match decoder.u8()? {
        0 => Ok(PublicationGroupStatus::Active),
        1 => Ok(PublicationGroupStatus::Quarantined(decode_quarantine(
            decoder,
            format_version,
            limits,
        )?)),
        2 if format_version >= MANIFEST_FORMAT_WITH_DROPPED_GROUPS => {
            let previous_quarantine = match decoder.u8()? {
                0 => None,
                1 => Some(decode_quarantine(decoder, format_version, limits)?),
                _ => return Err(DurableError::Corrupt),
            };
            Ok(PublicationGroupStatus::Dropped {
                previous_quarantine,
            })
        }
        _ => Err(DurableError::Corrupt),
    }
}

fn decode_quarantine(
    decoder: &mut Decoder<'_>,
    format_version: u16,
    limits: DurableLimits,
) -> Result<Quarantine, DurableError> {
    let failed_epoch = Epoch(decoder.u64()?);
    let retained_until = if format_version >= MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS {
        Epoch(decoder.u64()?)
    } else {
        retained_until(failed_epoch, limits.max_quarantine_retained_segments)?
    };
    Ok(Quarantine {
        failed_epoch,
        retained_until,
        code: match decoder.u8()? {
            0 => QuarantineCode::Evaluation,
            1 => QuarantineCode::Overflow,
            2 => QuarantineCode::ResourceLimit,
            _ => return Err(DurableError::Corrupt),
        },
        diagnostic_digest: decoder
            .raw(32)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
        replay_state: match decoder.u8()? {
            0 => ReplayState::IncrementalRetained,
            1 => ReplayState::BackfillRequired,
            _ => return Err(DurableError::Corrupt),
        },
    })
}

fn replay_floor_for_status(status: PublicationGroupStatus) -> Option<Epoch> {
    match status {
        PublicationGroupStatus::Active
        | PublicationGroupStatus::Quarantined(Quarantine {
            replay_state: ReplayState::IncrementalRetained,
            ..
        }) => Some(Epoch(0)),
        PublicationGroupStatus::Quarantined(Quarantine {
            replay_state: ReplayState::BackfillRequired,
            ..
        }) => None,
        PublicationGroupStatus::Dropped { .. } => None,
    }
}

fn encode_optional_u64(encoder: &mut Encoder, value: Option<u64>) -> Result<(), DurableError> {
    match value {
        Some(value) => {
            encoder.u8(1)?;
            encoder.u64(value)
        }
        None => encoder.u8(0),
    }
}

fn encode_optional_digest(
    encoder: &mut Encoder,
    value: Option<[u8; 32]>,
) -> Result<(), DurableError> {
    match value {
        Some(value) => {
            encoder.u8(1)?;
            encoder.raw(&value)
        }
        None => encoder.u8(0),
    }
}

fn encode_optional_bytes(encoder: &mut Encoder, value: Option<&[u8]>) -> Result<(), DurableError> {
    match value {
        Some(value) => {
            encoder.u8(1)?;
            encoder.bytes(value)
        }
        None => encoder.u8(0),
    }
}

fn decode_optional_u64(decoder: &mut Decoder<'_>) -> Result<Option<u64>, DurableError> {
    match decoder.u8()? {
        0 => Ok(None),
        1 => Ok(Some(decoder.u64()?)),
        _ => Err(DurableError::Corrupt),
    }
}

fn decode_optional_digest(decoder: &mut Decoder<'_>) -> Result<Option<[u8; 32]>, DurableError> {
    match decoder.u8()? {
        0 => Ok(None),
        1 => Ok(Some(
            decoder
                .raw(32)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        )),
        _ => Err(DurableError::Corrupt),
    }
}

fn decode_optional_bytes(
    decoder: &mut Decoder<'_>,
    limit: usize,
) -> Result<Option<Vec<u8>>, DurableError> {
    match decoder.u8()? {
        0 => Ok(None),
        1 => Ok(Some(decoder.owned_bytes(limit)?)),
        _ => Err(DurableError::Corrupt),
    }
}

fn encode_publication(
    encoder: &mut Encoder,
    publication: &Publication,
) -> Result<(), DurableError> {
    encoder.raw(&publication.id.0)?;
    match publication.parent {
        Some(parent) => {
            encoder.u8(1)?;
            encoder.raw(&parent.0)?;
        }
        None => encoder.u8(0)?,
    }
    encoder.u64(publication.upper.0)?;
    encoder.u64(publication.owner_generation)?;
    encoder.u64(publication.staging_owner_generation)?;
    encoder.u64(publication.plan_revision)?;
    encoder.raw(&publication.plan_digest)?;
    encoder.u64(publication.schema_revision)?;
    encoder.raw(&publication.schema_digest)?;
    encoder.string(&publication.snapshot_key)?;
    encoder
        .u64(u64::try_from(publication.snapshot_bytes).map_err(|_| DurableError::ResourceLimit)?)?;
    encoder.raw(&publication.snapshot_digest)
}

fn decode_publication(
    decoder: &mut Decoder<'_>,
    limits: DurableLimits,
    format_version: u16,
) -> Result<Publication, DurableError> {
    let id = PublicationId(
        decoder
            .raw(32)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
    );
    let parent = match decoder.u8()? {
        0 => None,
        1 => Some(PublicationId(
            decoder
                .raw(32)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        )),
        _ => return Err(DurableError::Corrupt),
    };
    let upper = Epoch(decoder.u64()?);
    let owner_generation = decoder.u64()?;
    let staging_owner_generation = if format_version >= MANIFEST_FORMAT_WITH_PENDING {
        decoder.u64()?
    } else {
        owner_generation
    };
    let plan_revision = decoder.u64()?;
    let plan_digest = decoder
        .raw(32)?
        .try_into()
        .map_err(|_| DurableError::Corrupt)?;
    let schema_revision = decoder.u64()?;
    let schema_digest = decoder
        .raw(32)?
        .try_into()
        .map_err(|_| DurableError::Corrupt)?;
    let snapshot_key = decoder.string(limits.max_manifest_bytes)?;
    let snapshot_bytes = usize::try_from(decoder.u64()?).map_err(|_| DurableError::Corrupt)?;
    let snapshot_digest = decoder
        .raw(32)?
        .try_into()
        .map_err(|_| DurableError::Corrupt)?;
    Ok(Publication {
        id,
        parent,
        upper,
        owner_generation,
        staging_owner_generation,
        plan_revision,
        plan_digest,
        schema_revision,
        schema_digest,
        snapshot_key,
        snapshot_bytes,
        snapshot_digest,
    })
}

fn encode_outcome(encoder: &mut Encoder, outcome: Outcome) -> Result<(), DurableError> {
    match outcome {
        Outcome::Accepted { position } => {
            encoder.u8(0)?;
            encoder.u64(position.0)
        }
        Outcome::Rejected { at, reason } => {
            encoder.u8(1)?;
            encoder.u64(at.0)?;
            encoder.u8(match reason {
                Rejection::StalePreimage => 0,
                Rejection::DuplicatePrimaryKey => 1,
                Rejection::UnchangedImage => 2,
                Rejection::SchemaMismatch => 3,
            })
        }
    }
}

fn decode_outcome(decoder: &mut Decoder<'_>) -> Result<Outcome, DurableError> {
    match decoder.u8()? {
        0 => Ok(Outcome::Accepted {
            position: Epoch(decoder.u64()?),
        }),
        1 => Ok(Outcome::Rejected {
            at: Epoch(decoder.u64()?),
            reason: match decoder.u8()? {
                0 => Rejection::StalePreimage,
                1 => Rejection::DuplicatePrimaryKey,
                2 => Rejection::UnchangedImage,
                3 => Rejection::SchemaMismatch,
                _ => return Err(DurableError::Corrupt),
            },
        }),
        _ => Err(DurableError::Corrupt),
    }
}

fn encode_schema(encoder: &mut Encoder, schema: &Schema) -> Result<(), DurableError> {
    encoder.u32(u32::try_from(schema.fields().len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for field in schema.fields() {
        encoder.u64(field.id.0)?;
        encoder.string(&field.name)?;
        encode_type(encoder, field.data_type)?;
        encoder.u8(u8::from(field.nullable))?;
    }
    Ok(())
}

fn decode_schema(decoder: &mut Decoder<'_>, limit: usize) -> Result<Schema, DurableError> {
    let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if count > limit / 10 {
        return Err(DurableError::ResourceLimit);
    }
    let mut fields = Vec::new();
    fields
        .try_reserve_exact(count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..count {
        let id = FieldId(decoder.u64()?);
        let name = decoder.string(limit)?;
        let data_type = decode_type(decoder)?;
        let nullable = match decoder.u8()? {
            0 => false,
            1 => true,
            _ => return Err(DurableError::Corrupt),
        };
        fields.push(Field {
            id,
            name,
            data_type,
            nullable,
        });
    }
    Schema::new(fields).map_err(|_| DurableError::Corrupt)
}

fn encode_type(encoder: &mut Encoder, data_type: LogicalType) -> Result<(), DurableError> {
    match data_type {
        LogicalType::Boolean => encoder.u8(0),
        LogicalType::SmallInt => encoder.u8(1),
        LogicalType::Integer => encoder.u8(2),
        LogicalType::BigInt => encoder.u8(3),
        LogicalType::Numeric => encoder.u8(4),
        LogicalType::Decimal(data_type) => {
            encoder.u8(5)?;
            encoder.u8(data_type.precision())?;
            encoder.u16(data_type.scale() as u16)
        }
        LogicalType::BinaryUtf8V1 => encoder.u8(6),
    }
}

fn decode_type(decoder: &mut Decoder<'_>) -> Result<LogicalType, DurableError> {
    match decoder.u8()? {
        0 => Ok(LogicalType::Boolean),
        1 => Ok(LogicalType::SmallInt),
        2 => Ok(LogicalType::Integer),
        3 => Ok(LogicalType::BigInt),
        4 => Ok(LogicalType::Numeric),
        5 => Ok(LogicalType::Decimal(
            DecimalType::new(decoder.u8()?, decoder.u16()? as i16)
                .map_err(|_| DurableError::Corrupt)?,
        )),
        6 => Ok(LogicalType::BinaryUtf8V1),
        _ => Err(DurableError::Corrupt),
    }
}

fn encode_row(encoder: &mut Encoder, row: &Row) -> Result<(), DurableError> {
    encoder.u32(u32::try_from(row.values().len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for value in row.values() {
        encode_value(encoder, value)?;
    }
    Ok(())
}

fn decode_row(
    decoder: &mut Decoder<'_>,
    schema: &Schema,
    limit: usize,
) -> Result<Row, DurableError> {
    let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if count != schema.fields().len() || count > limit / 2 {
        return Err(DurableError::Corrupt);
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..count {
        values.push(decode_value(decoder, limit)?);
    }
    Row::new(schema, values).map_err(|_| DurableError::Corrupt)
}

fn encode_value(encoder: &mut Encoder, value: &Value) -> Result<(), DurableError> {
    match value {
        Value::Null => encoder.u8(0),
        Value::Boolean(value) => {
            encoder.u8(1)?;
            encoder.u8(u8::from(*value))
        }
        Value::SmallInt(value) => {
            encoder.u8(2)?;
            encoder.raw(&value.to_le_bytes())
        }
        Value::Integer(value) => {
            encoder.u8(3)?;
            encoder.raw(&value.to_le_bytes())
        }
        Value::BigInt(value) => {
            encoder.u8(4)?;
            encoder.raw(&value.to_le_bytes())
        }
        Value::Numeric(value) => {
            encoder.u8(5)?;
            encoder.u16(value.scale() as u16)?;
            if let Some(coefficient) = value.try_coefficient() {
                encoder.u8(0)?;
                encoder.raw(&coefficient.to_le_bytes())
            } else {
                let (negative, limbs) = value.wide_coefficient().ok_or(DurableError::Corrupt)?;
                encoder.u8(1)?;
                encoder.u8(u8::from(negative))?;
                encoder
                    .u16(u16::try_from(limbs.len()).map_err(|_| DurableError::ResourceLimit)?)?;
                for limb in limbs {
                    encoder.u32(*limb)?;
                }
                Ok(())
            }
        }
        Value::Decimal(value) => {
            encoder.u8(6)?;
            encoder.u8(value.data_type().precision())?;
            encoder.u16(value.data_type().scale() as u16)?;
            encoder.raw(&value.coefficient().to_le_bytes())
        }
        Value::Text(value) => {
            encoder.u8(7)?;
            encoder.string(value)
        }
    }
}

fn decode_value(decoder: &mut Decoder<'_>, limit: usize) -> Result<Value, DurableError> {
    match decoder.u8()? {
        0 => Ok(Value::Null),
        1 => match decoder.u8()? {
            0 => Ok(Value::Boolean(false)),
            1 => Ok(Value::Boolean(true)),
            _ => Err(DurableError::Corrupt),
        },
        2 => Ok(Value::SmallInt(i16::from_le_bytes(
            decoder
                .raw(2)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        ))),
        3 => Ok(Value::Integer(i32::from_le_bytes(
            decoder
                .raw(4)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        ))),
        4 => Ok(Value::BigInt(i64::from_le_bytes(
            decoder
                .raw(8)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        ))),
        5 => {
            let scale = decoder.u16()? as i16;
            match decoder.u8()? {
                0 => {
                    let coefficient = NumericInteger::from_le_bytes(
                        decoder
                            .raw(32)?
                            .try_into()
                            .map_err(|_| DurableError::Corrupt)?,
                    );
                    Ok(Value::Numeric(
                        ScaledNumeric::new(coefficient, scale).ok_or(DurableError::Corrupt)?,
                    ))
                }
                1 => {
                    let negative = match decoder.u8()? {
                        0 => false,
                        1 => true,
                        _ => return Err(DurableError::Corrupt),
                    };
                    let count = usize::from(decoder.u16()?);
                    if count == 0 || count > limit / 4 {
                        return Err(DurableError::Corrupt);
                    }
                    let mut limbs = Vec::new();
                    limbs
                        .try_reserve_exact(count)
                        .map_err(|_| DurableError::ResourceLimit)?;
                    for _ in 0..count {
                        limbs.push(decoder.u32()?);
                    }
                    if limbs.last() == Some(&0) || (negative && limbs.iter().all(|limb| *limb == 0))
                    {
                        return Err(DurableError::Corrupt);
                    }
                    let value = ScaledNumeric::try_from_limbs(&limbs, negative, scale)
                        .map_err(|_| DurableError::Corrupt)?;
                    if value.wide_coefficient().is_none() {
                        return Err(DurableError::Corrupt);
                    }
                    Ok(Value::Numeric(value))
                }
                _ => Err(DurableError::Corrupt),
            }
        }
        6 => {
            let precision = decoder.u8()?;
            let scale = decoder.u16()? as i16;
            let data_type =
                DecimalType::new(precision, scale).map_err(|_| DurableError::Corrupt)?;
            let coefficient = i128::from_le_bytes(
                decoder
                    .raw(16)?
                    .try_into()
                    .map_err(|_| DurableError::Corrupt)?,
            );
            Ok(Value::Decimal(
                Decimal::new(data_type, coefficient).map_err(|_| DurableError::Corrupt)?,
            ))
        }
        7 => Ok(Value::Text(decoder.string(limit)?)),
        _ => Err(DurableError::Corrupt),
    }
}

fn encode_payload(input: &InputTransaction, limit: usize) -> Result<Vec<u8>, DurableError> {
    encode_payload_values(
        &input.schemas,
        &input.changes,
        input.source_transaction,
        limit,
    )
}

fn encode_payload_values(
    schemas: &[RelationSchema],
    changes: &[crate::PkChange],
    source_transaction: Option<SourceTransactionIdentity>,
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    let mut schema_refs = Vec::new();
    schema_refs
        .try_reserve_exact(schemas.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    schema_refs.extend(schemas.iter());
    schema_refs.sort_by_key(|schema| schema.relation);
    let mut change_refs = Vec::new();
    change_refs
        .try_reserve_exact(changes.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    change_refs.extend(changes.iter());
    change_refs.sort_by(|a, b| {
        a.key
            .cmp(&b.key)
            .then_with(|| a.before.cmp(&b.before))
            .then_with(|| a.after.cmp(&b.after))
    });
    encode_payload_refs(&schema_refs, &change_refs, source_transaction, limit)
}

fn encode_payload_parts(
    schemas: &[RelationSchema],
    changes: &[crate::PkChange],
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    encode_payload_values(schemas, changes, None, limit)
}

/// Hash a canonical input schema set using the bounded payload codec.
pub fn input_schema_digest(
    schemas: &[RelationSchema],
    limit: usize,
) -> Result<[u8; 32], DurableError> {
    let encoded = encode_payload_parts(schemas, &[], limit)?;
    Ok(Sha256::digest(encoded).into())
}

fn encode_payload_refs(
    schemas: &[&RelationSchema],
    changes: &[&crate::PkChange],
    source_transaction: Option<SourceTransactionIdentity>,
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    let mut encoder = Encoder::new(limit);
    encoder.raw(PAYLOAD_MAGIC)?;
    encoder.u16(if source_transaction.is_some() {
        PAYLOAD_FORMAT_WITH_SOURCE_POSITION
    } else {
        FORMAT_VERSION
    })?;
    if let Some(source) = source_transaction {
        encoder.u128(source.source.0)?;
        encoder.u64(source.incarnation.0)?;
        encoder.u64(source.commit_position.0)?;
    }
    encoder.u32(u32::try_from(schemas.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for schema in schemas {
        encoder.u64(schema.relation.0)?;
        encoder.u64(schema.version)?;
        encode_schema(&mut encoder, &schema.key)?;
        encode_schema(&mut encoder, &schema.image)?;
    }
    encoder.u32(u32::try_from(changes.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    for change in changes {
        encoder.u64(change.key.relation.0)?;
        encode_row(&mut encoder, &change.key.key)?;
        match &change.before {
            Some(row) => {
                encoder.u8(1)?;
                encode_row(&mut encoder, row)?;
            }
            None => encoder.u8(0)?,
        }
        match &change.after {
            Some(row) => {
                encoder.u8(1)?;
                encode_row(&mut encoder, row)?;
            }
            None => encoder.u8(0)?,
        }
    }
    encoder.sealed()
}

type DecodedPayload = (
    Vec<RelationSchema>,
    Vec<crate::PkChange>,
    Option<SourceTransactionIdentity>,
);

fn decode_payload(bytes: &[u8], limit: usize) -> Result<DecodedPayload, DurableError> {
    let mut decoder = Decoder::new_with_versions(
        bytes,
        limit,
        PAYLOAD_MAGIC,
        &[FORMAT_VERSION, PAYLOAD_FORMAT_WITH_SOURCE_POSITION],
    )?;
    let source_transaction = if decoder.format_version == PAYLOAD_FORMAT_WITH_SOURCE_POSITION {
        Some(SourceTransactionIdentity {
            source: ClientId(decoder.u128()?),
            incarnation: ClientGeneration(decoder.u64()?),
            commit_position: SourcePosition(decoder.u64()?),
        })
    } else {
        None
    };
    let schema_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if schema_count > limit / 20 {
        return Err(DurableError::ResourceLimit);
    }
    let mut schemas = Vec::new();
    schemas
        .try_reserve_exact(schema_count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..schema_count {
        schemas.push(RelationSchema {
            relation: RelationId(decoder.u64()?),
            version: decoder.u64()?,
            key: decode_schema(&mut decoder, limit)?,
            image: decode_schema(&mut decoder, limit)?,
        });
    }
    let change_count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if change_count > limit / 16 {
        return Err(DurableError::ResourceLimit);
    }
    let mut changes = Vec::new();
    changes
        .try_reserve_exact(change_count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..change_count {
        let relation = RelationId(decoder.u64()?);
        let schema_index = schemas
            .binary_search_by_key(&relation, |schema| schema.relation)
            .map_err(|_| DurableError::Corrupt)?;
        let schema = &schemas[schema_index];
        let key = decode_row(&mut decoder, &schema.key, limit)?;
        let before = match decoder.u8()? {
            0 => None,
            1 => Some(decode_row(&mut decoder, &schema.image, limit)?),
            _ => return Err(DurableError::Corrupt),
        };
        let after = match decoder.u8()? {
            0 => None,
            1 => Some(decode_row(&mut decoder, &schema.image, limit)?),
            _ => return Err(DurableError::Corrupt),
        };
        changes.push(crate::PkChange::new(
            PrimaryKey::new(relation, key),
            before,
            after,
        ));
    }
    decoder.finish()?;
    if encode_payload_values(&schemas, &changes, source_transaction, limit)? != bytes {
        return Err(DurableError::Corrupt);
    }
    Ok((schemas, changes, source_transaction))
}

pub fn encode_result_snapshot(
    schema: &Schema,
    rows: &[(Row, i64)],
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    let mut encoder = Encoder::new(limit);
    encoder.raw(RESULT_MAGIC)?;
    encoder.u16(FORMAT_VERSION)?;
    encode_schema(&mut encoder, schema)?;
    encoder.u32(u32::try_from(rows.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    let mut previous: Option<&Row> = None;
    for (row, weight) in rows {
        row.validate(schema).map_err(|_| DurableError::Corrupt)?;
        if *weight <= 0 || previous.is_some_and(|previous| previous >= row) {
            return Err(DurableError::Corrupt);
        }
        encode_row(&mut encoder, row)?;
        encoder.u64(u64::try_from(*weight).map_err(|_| DurableError::Corrupt)?)?;
        previous = Some(row);
    }
    encoder.sealed()
}

pub fn decode_result_snapshot(bytes: &[u8], limit: usize) -> Result<ResultSnapshot, DurableError> {
    let mut decoder = Decoder::new(bytes, limit, RESULT_MAGIC)?;
    let schema = decode_schema(&mut decoder, limit)?;
    let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if count > limit / 16 {
        return Err(DurableError::ResourceLimit);
    }
    let mut rows: Vec<(Row, i64)> = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..count {
        let row = decode_row(&mut decoder, &schema, limit)?;
        let weight = i64::try_from(decoder.u64()?).map_err(|_| DurableError::Corrupt)?;
        if weight <= 0 || rows.last().is_some_and(|(previous, _)| previous >= &row) {
            return Err(DurableError::Corrupt);
        }
        rows.push((row, weight));
    }
    decoder.finish()?;
    if encode_result_snapshot(&schema, &rows, limit)? != bytes {
        return Err(DurableError::Corrupt);
    }
    Ok(ResultSnapshot { schema, rows })
}

pub fn encode_result_delta(
    schema: &Schema,
    rows: &[(Row, i64)],
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    let mut encoder = Encoder::new(limit);
    encoder.raw(RESULT_DELTA_MAGIC)?;
    encoder.u16(FORMAT_VERSION)?;
    encode_schema(&mut encoder, schema)?;
    encoder.u32(u32::try_from(rows.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    let mut previous: Option<&Row> = None;
    for (row, weight) in rows {
        row.validate(schema).map_err(|_| DurableError::Corrupt)?;
        if *weight == 0 || previous.is_some_and(|previous| previous >= row) {
            return Err(DurableError::Corrupt);
        }
        encode_row(&mut encoder, row)?;
        encoder.i64(*weight)?;
        previous = Some(row);
    }
    encoder.sealed()
}

pub fn decode_result_delta(bytes: &[u8], limit: usize) -> Result<ResultDelta, DurableError> {
    let mut decoder = Decoder::new(bytes, limit, RESULT_DELTA_MAGIC)?;
    let schema = decode_schema(&mut decoder, limit)?;
    let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if count > limit / 16 {
        return Err(DurableError::ResourceLimit);
    }
    let mut rows: Vec<(Row, i64)> = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..count {
        let row = decode_row(&mut decoder, &schema, limit)?;
        let weight = decoder.i64()?;
        if weight == 0 || rows.last().is_some_and(|(previous, _)| previous >= &row) {
            return Err(DurableError::Corrupt);
        }
        rows.push((row, weight));
    }
    decoder.finish()?;
    if encode_result_delta(&schema, &rows, limit)? != bytes {
        return Err(DurableError::Corrupt);
    }
    Ok(ResultDelta { schema, rows })
}

pub fn decode_result_record(
    bytes: &[u8],
    limit: usize,
    max_group_members: usize,
) -> Result<ResultRecord, DurableError> {
    if bytes.starts_with(RESULT_GROUP_MAGIC) {
        decode_result_group_record(bytes, limit, max_group_members).map(ResultRecord::Group)
    } else if bytes.starts_with(RESULT_DELTA_MAGIC) {
        decode_result_delta(bytes, limit).map(ResultRecord::Delta)
    } else {
        decode_result_snapshot(bytes, limit).map(ResultRecord::Snapshot)
    }
}

/// Encode one result record. Singleton records retain their existing v1 bytes;
/// grouped records use a bounded, sorted bundle envelope.
pub fn encode_result_record(
    record: &ResultRecord,
    limit: usize,
    max_group_members: usize,
) -> Result<Vec<u8>, DurableError> {
    match record {
        ResultRecord::Snapshot(snapshot) => {
            encode_result_snapshot(&snapshot.schema, &snapshot.rows, limit)
        }
        ResultRecord::Delta(delta) => encode_result_delta(&delta.schema, &delta.rows, limit),
        ResultRecord::Group(group) => encode_result_group_record(group, limit, max_group_members),
    }
}

fn encode_result_group_record(
    group: &ResultGroupRecord,
    limit: usize,
    max_group_members: usize,
) -> Result<Vec<u8>, DurableError> {
    if group.members.len() < 2 {
        return Err(DurableError::Corrupt);
    }
    if group.members.len() > max_group_members || group.members.len() > limit / (16 + 4 + 42) {
        return Err(DurableError::ResourceLimit);
    }
    let mut encoder = Encoder::new(limit);
    encoder.raw(RESULT_GROUP_MAGIC)?;
    encoder.u16(RESULT_GROUP_FORMAT_VERSION)?;
    encoder.u32(u32::try_from(group.members.len()).map_err(|_| DurableError::ResourceLimit)?)?;
    let mut previous = None;
    for (index, (view_id, record)) in group.members.iter().enumerate() {
        if previous.is_some_and(|previous| previous >= *view_id)
            || matches!(record, ResultRecord::Group(_))
        {
            return Err(DurableError::Corrupt);
        }
        let future_members = group.members.len() - index - 1;
        let reserved = 16usize
            .checked_add(4 + CHECKSUM_BYTES)
            .and_then(|reserved| {
                future_members
                    .checked_mul(16 + 4 + 42)
                    .and_then(|future| reserved.checked_add(future))
            })
            .ok_or(DurableError::ResourceLimit)?;
        let remaining = limit
            .checked_sub(encoder.bytes.len())
            .and_then(|remaining| remaining.checked_sub(reserved))
            .ok_or(DurableError::ResourceLimit)?;
        let bytes = match record {
            ResultRecord::Snapshot(snapshot) => {
                encode_result_snapshot(&snapshot.schema, &snapshot.rows, remaining)?
            }
            ResultRecord::Delta(delta) => {
                encode_result_delta(&delta.schema, &delta.rows, remaining)?
            }
            ResultRecord::Group(_) => return Err(DurableError::Corrupt),
        };
        encoder.raw(&view_id.0)?;
        encoder.bytes(&bytes)?;
        previous = Some(*view_id);
    }
    encoder.sealed()
}

fn decode_result_group_record(
    bytes: &[u8],
    limit: usize,
    max_group_members: usize,
) -> Result<ResultGroupRecord, DurableError> {
    let mut decoder = Decoder::new_with_versions(
        bytes,
        limit,
        RESULT_GROUP_MAGIC,
        &[RESULT_GROUP_FORMAT_VERSION],
    )?;
    let count = usize::try_from(decoder.u32()?).map_err(|_| DurableError::Corrupt)?;
    if count < 2 || count > max_group_members || count > limit / (16 + 4 + 42) {
        return Err(
            if count > max_group_members || count > limit / (16 + 4 + 42) {
                DurableError::ResourceLimit
            } else {
                DurableError::Corrupt
            },
        );
    }
    let mut members = Vec::new();
    members
        .try_reserve_exact(count)
        .map_err(|_| DurableError::ResourceLimit)?;
    for _ in 0..count {
        let view_id = ViewId(
            decoder
                .raw(16)?
                .try_into()
                .map_err(|_| DurableError::Corrupt)?,
        );
        if members
            .last()
            .is_some_and(|(previous, _): &(ViewId, ResultRecord)| *previous >= view_id)
        {
            return Err(DurableError::Corrupt);
        }
        let encoded = decoder.bytes(limit)?;
        let record = decode_result_record(encoded, limit, max_group_members)?;
        if matches!(record, ResultRecord::Group(_)) {
            return Err(DurableError::Corrupt);
        }
        members.push((view_id, record));
    }
    decoder.finish()?;
    let group = ResultGroupRecord { members };
    if encode_result_group_record(&group, limit, max_group_members)? != bytes {
        return Err(DurableError::Corrupt);
    }
    Ok(group)
}

fn encode_segment(
    scope: Scope,
    fence: Fence,
    identity: InputIdentity,
    position: Epoch,
    digest: PayloadDigest,
    payload: &[u8],
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    let mut encoder = Encoder::new(limit);
    encoder.raw(SEGMENT_MAGIC)?;
    encoder.u16(FORMAT_VERSION)?;
    encode_scope(&mut encoder, scope)?;
    encode_fence(&mut encoder, fence)?;
    encode_identity(&mut encoder, identity)?;
    encoder.u64(position.0)?;
    encoder.raw(&digest.0)?;
    encoder.bytes(payload)?;
    encoder.sealed()
}

fn decode_segment(bytes: &[u8], scope: Scope, limit: usize) -> Result<Segment, DurableError> {
    let mut decoder = Decoder::new(bytes, limit, SEGMENT_MAGIC)?;
    if decode_scope(&mut decoder)? != scope {
        return Err(DurableError::WrongScope);
    }
    let fence = decode_fence(&mut decoder)?;
    let identity = decode_identity(&mut decoder)?;
    let position = Epoch(decoder.u64()?);
    let digest = PayloadDigest(
        decoder
            .raw(32)?
            .try_into()
            .map_err(|_| DurableError::Corrupt)?,
    );
    let payload = copy_bounded(decoder.bytes(limit)?)?;
    decoder.finish()?;
    let (schemas, changes, source_transaction) = decode_payload(&payload, limit)?;
    let input = InputTransaction {
        identity,
        fence,
        schemas,
        changes,
        source_transaction,
    };
    if validate_source_identity(&input).is_err() {
        return Err(DurableError::Corrupt);
    }
    Ok(Segment {
        identity,
        position,
        digest,
        input,
    })
}

fn copy_bounded(bytes: &[u8]) -> Result<Vec<u8>, DurableError> {
    let mut copied = Vec::new();
    copied
        .try_reserve_exact(bytes.len())
        .map_err(|_| DurableError::ResourceLimit)?;
    copied.extend_from_slice(bytes);
    Ok(copied)
}

#[cfg(test)]
mod codec_tests {
    use super::*;
    use futures_util::stream;
    use object_store::GetResultPayload;
    use slatedb::WriteBatch;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Debug)]
    struct LyingStore {
        inner: object_store::memory::InMemory,
        emitted: Option<usize>,
        replacement: Option<(Path, Bytes)>,
        range_end: Option<u64>,
        writes: Arc<AtomicUsize>,
    }
    impl std::fmt::Display for LyingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("lying-store")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for LyingStore {
        async fn put_opts(
            &self,
            path: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.put_opts(path, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            path: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(path, opts).await
        }
        async fn get_opts(
            &self,
            path: &Path,
            opts: object_store::GetOptions,
        ) -> object_store::Result<GetResult> {
            let mut result = self.inner.get_opts(path, opts).await?;
            if let Some((replacement_path, bytes)) = &self.replacement {
                if path == replacement_path {
                    result.payload =
                        GetResultPayload::Stream(stream::iter(vec![Ok(bytes.clone())]).boxed());
                    if let Some(end) = self.range_end {
                        result.range = 0..end;
                    }
                }
            } else if let Some(emitted) = self.emitted {
                result.payload = GetResultPayload::Stream(
                    stream::iter(vec![Ok(vec![1; emitted].into())]).boxed(),
                );
            }
            Ok(result)
        }
        fn delete_stream(
            &self,
            paths: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(paths)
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
            opts: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    #[tokio::test]
    async fn stale_root_with_current_token_is_rejected_before_any_write() {
        let inner = object_store::memory::InMemory::new();
        let root_path = Path::from("stale-root-current-token");
        let store: Arc<dyn ObjectStore> = Arc::new(inner.clone());
        let initial_fence = Fence {
            owner_generation: 1,
            catalog_revision: 1,
            authorization_revision: 1,
        };
        let (mut state, _) = DurableAdmission::open_with_replay(
            store,
            root_path.clone(),
            scope(),
            initial_fence,
            durable_limits(),
            None,
        )
        .await
        .unwrap();

        let mut stale = None;
        for catalog_revision in 2..=10 {
            state
                .advance_fence(Fence {
                    owner_generation: 1,
                    catalog_revision,
                    authorization_revision: 1,
                })
                .await
                .unwrap();
            if catalog_revision == 10 {
                stale = Some(inner.get(&root_path).await.unwrap().bytes().await.unwrap());
            }
        }
        let stale = stale.unwrap();
        assert_eq!(
            decode_root(&stale, root_limit(durable_limits()))
                .unwrap()
                .revision,
            9
        );
        state
            .advance_fence(Fence {
                owner_generation: 1,
                catalog_revision: 11,
                authorization_revision: 1,
            })
            .await
            .unwrap();
        let current = inner.get(&root_path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            decode_root(&current, root_limit(durable_limits()))
                .unwrap()
                .revision,
            10
        );
        assert_eq!(current.len(), stale.len() + 1);

        for range_end in [None, Some(stale.len() as u64)] {
            let writes = Arc::new(AtomicUsize::new(0));
            let store: Arc<dyn ObjectStore> = Arc::new(LyingStore {
                inner: inner.clone(),
                emitted: None,
                replacement: Some((root_path.clone(), stale.clone())),
                range_end,
                writes: writes.clone(),
            });
            let result = DurableAdmission::open(
                store,
                root_path.clone(),
                scope(),
                Fence {
                    owner_generation: 2,
                    catalog_revision: 11,
                    authorization_revision: 1,
                },
                durable_limits(),
            )
            .await;
            assert!(matches!(result, Err(DurableError::Corrupt)));
            assert_eq!(writes.load(Ordering::SeqCst), 0);
            assert_eq!(
                inner.get(&root_path).await.unwrap().bytes().await.unwrap(),
                current
            );
        }
    }

    #[tokio::test]
    async fn lying_object_stream_length_is_rejected_at_root_and_segment() {
        let path = Path::from("bounded-fake");
        let fake = LyingStore {
            inner: object_store::memory::InMemory::new(),
            emitted: Some(4097),
            replacement: None,
            range_end: None,
            writes: Arc::new(AtomicUsize::new(0)),
        };
        fake.inner.put(&path, vec![1].into()).await.unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(fake);
        assert!(matches!(
            DurableAdmission::load_manifest_only(&store, &path, scope(), durable_limits()).await,
            Err(DurableError::Corrupt)
        ));
        assert!(matches!(
            DurableAdmission::load(&store, &path, scope(), durable_limits()).await,
            Err(LoadError::Invalid(DurableError::Corrupt))
        ));
        let reference = SegmentRef {
            path: path.to_string(),
            size: 1,
            attempt_revision: 0,
            position: Epoch(0),
            identity: InputIdentity {
                client: ClientId(1),
                generation: ClientGeneration(1),
                sequence: Sequence(1),
            },
            digest: PayloadDigest([0; 32]),
            checksum: [0; 32],
        };
        assert!(matches!(
            read_segment_reference(
                &store,
                &path,
                scope(),
                fence(),
                durable_limits(),
                0,
                &reference
            )
            .await,
            Err(DurableError::Corrupt)
        ));
    }

    #[test]
    fn bounded_single_chunk_preserves_zero_copy() {
        const SIZE: usize = 256 * 1024;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let store = object_store::memory::InMemory::new();
        let path = Path::from("single-chunk-copy");
        runtime
            .block_on(store.put(&path, vec![7; SIZE].into()))
            .unwrap();
        let baseline = runtime.block_on(store.get(&path)).unwrap();
        let candidate = runtime.block_on(store.get(&path)).unwrap();
        let mut old_bytes = None;
        let old = allocation_counter::measure(|| {
            old_bytes = Some(runtime.block_on(baseline.bytes()).unwrap())
        });
        let mut owned_bytes = None;
        let new = allocation_counter::measure(|| {
            owned_bytes = Some(
                runtime
                    .block_on(collect_bounded(
                        candidate,
                        SIZE,
                        DurableError::ResourceLimit,
                    ))
                    .unwrap(),
            )
        });
        eprintln!("single-chunk previous={old:?} bounded={new:?}");
        let old_bytes = old_bytes.unwrap();
        let owned_bytes = owned_bytes.unwrap();
        assert_eq!(old_bytes, owned_bytes);
        assert_eq!(old_bytes.as_ptr(), owned_bytes.as_ptr());
        assert_eq!(new.bytes_total, old.bytes_total);
    }

    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn local_file_read_overlap() {
        const SIZE: usize = 256 * 1024;
        let directory =
            std::env::temp_dir().join(format!("rock-meta-bounded-file-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        std::fs::write(directory.join("input"), vec![7; SIZE]).unwrap();
        let store = object_store::local::LocalFileSystem::new_with_prefix(&directory).unwrap();
        let path = Path::from("input");
        let baseline = futures_executor::block_on(store.get(&path)).unwrap();
        let candidate = futures_executor::block_on(store.get(&path)).unwrap();
        assert!(matches!(&baseline.payload, GetResultPayload::File(..)));
        let old = allocation_counter::measure(|| {
            assert_eq!(
                futures_executor::block_on(baseline.bytes()).unwrap().len(),
                SIZE
            );
        });
        let new = allocation_counter::measure(|| {
            assert_eq!(
                futures_executor::block_on(collect_bounded(
                    candidate,
                    SIZE,
                    DurableError::ResourceLimit
                ))
                .unwrap()
                .len(),
                SIZE
            );
        });
        eprintln!("local-file previous={old:?} bounded={new:?}");
        assert!(new.bytes_max <= old.bytes_max);
        let oversized = futures_executor::block_on(store.get(&path)).unwrap();
        assert!(matches!(
            futures_executor::block_on(collect_bounded(
                oversized,
                SIZE - 1,
                DurableError::ResourceLimit
            )),
            Err(DurableError::ResourceLimit)
        ));
        let mut oversized = futures_executor::block_on(store.get(&path)).unwrap();
        oversized.range = 0..(SIZE as u64 + 1);
        assert!(matches!(
            futures_executor::block_on(collect_bounded(
                oversized,
                SIZE,
                DurableError::ResourceLimit
            )),
            Err(DurableError::Corrupt)
        ));
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn bounded_multichunk_read_does_not_increase_overlap() {
        const SIZE: usize = 256 * 1024;
        const CHUNK: usize = SIZE / 4;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let store = object_store::memory::InMemory::new();
        let path = Path::from("multichunk");
        runtime.block_on(store.put(&path, vec![1].into())).unwrap();
        let template = runtime.block_on(store.get(&path)).unwrap();
        let mut meta = template.meta.clone();
        meta.size = SIZE as u64;
        let make = || GetResult {
            payload: GetResultPayload::Stream(
                stream::iter(0..4)
                    .map(|_| Ok(vec![7; CHUNK].into()))
                    .boxed(),
            ),
            meta: meta.clone(),
            range: 0..SIZE as u64,
            attributes: Default::default(),
            extensions: Default::default(),
        };
        let old = allocation_counter::measure(|| {
            assert_eq!(runtime.block_on(make().bytes()).unwrap().len(), SIZE);
        });
        let new = allocation_counter::measure(|| {
            assert_eq!(
                runtime
                    .block_on(collect_bounded(make(), SIZE, DurableError::ResourceLimit))
                    .unwrap()
                    .len(),
                SIZE
            );
        });
        eprintln!("multichunk previous={old:?} bounded={new:?}");
        assert!(new.bytes_max <= old.bytes_max);
    }

    #[test]
    fn exact_range_preserves_bounded_allocation_growth() {
        static SMALL: [u8; 50] = [7; 50];
        static LARGE: [u8; 25_000] = [7; 25_000];
        static ONE: [u8; 1] = [8];
        let store = object_store::memory::InMemory::new();
        let path = Path::from("short-range-growth");
        futures_executor::block_on(store.put(&path, vec![1].into())).unwrap();
        let template = futures_executor::block_on(store.get(&path)).unwrap();
        for (first, limit) in [(&SMALL[..], 200usize), (&LARGE[..], 65_536)] {
            let expected = (first.len() + 2) as u64;
            let mut meta = template.meta.clone();
            meta.size = expected;
            let make = || GetResult {
                payload: GetResultPayload::Stream(
                    stream::iter(vec![
                        Ok(Bytes::from_static(first)),
                        Ok(Bytes::from_static(&ONE)),
                        Ok(Bytes::from_static(&ONE)),
                    ])
                    .boxed(),
                ),
                meta: meta.clone(),
                range: 0..expected,
                attributes: Default::default(),
                extensions: Default::default(),
            };
            let old = allocation_counter::measure(|| {
                assert_eq!(
                    futures_executor::block_on(make().bytes()).unwrap().len(),
                    first.len() + 2
                );
            });
            let new = allocation_counter::measure(|| {
                assert_eq!(
                    futures_executor::block_on(collect_bounded(
                        make(),
                        limit,
                        DurableError::ResourceLimit
                    ))
                    .unwrap()
                    .len(),
                    first.len() + 2
                );
            });
            eprintln!("exact range={expected} previous={old:?} bounded={new:?}");
            assert!(new.bytes_max <= old.bytes_max);
        }
    }

    #[tokio::test]
    async fn bounded_read_accepts_empty_chunks_with_exact_range() {
        let store = object_store::memory::InMemory::new();
        let path = Path::from("short-hint");
        store.put(&path, vec![1; 128 * 1024].into()).await.unwrap();
        let mut result = store.get(&path).await.unwrap();
        result.payload = GetResultPayload::Stream(
            stream::iter(vec![
                Ok(Bytes::new()),
                Ok(Bytes::new()),
                Ok(vec![3; 64 * 1024].into()),
                Ok(vec![4; 64 * 1024].into()),
            ])
            .boxed(),
        );
        assert_eq!(result.range, 0..128 * 1024);
        let bytes = collect_bounded(result, 128 * 1024, DurableError::ResourceLimit)
            .await
            .unwrap();
        assert_eq!(bytes.len(), 128 * 1024);
        assert!(bytes[..64 * 1024].iter().all(|byte| *byte == 3));
        assert!(bytes[64 * 1024..].iter().all(|byte| *byte == 4));
    }

    #[tokio::test]
    async fn incomplete_ranges_fail_before_streaming() {
        let store = object_store::memory::InMemory::new();
        let path = Path::from("incomplete-range");
        store.put(&path, vec![1; 4].into()).await.unwrap();
        for (range, payload_len) in [(2..1, 4), (0..5, 4), (1..4, 3), (0..3, 3)] {
            let observed = Arc::new(AtomicUsize::new(0));
            let count = observed.clone();
            let mut result = store.get(&path).await.unwrap();
            result.range = range;
            result.payload = GetResultPayload::Stream(
                stream::iter(vec![Ok(vec![1; payload_len].into())])
                    .inspect(move |_| {
                        count.fetch_add(1, Ordering::SeqCst);
                    })
                    .boxed(),
            );
            assert!(matches!(
                collect_bounded(result, 4, DurableError::ResourceLimit).await,
                Err(DurableError::Corrupt)
            ));
            assert_eq!(observed.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn streamed_reads_bound_backing_and_release_on_cancellation() {
        let store = object_store::memory::InMemory::new();
        let path = Path::from("bounded-read");
        store.put(&path, vec![1].into()).await.unwrap();

        let mut result = store.get(&path).await.unwrap();
        result.meta.size = 4;
        result.range = 0..4;
        result.payload = GetResultPayload::Stream(
            stream::iter(vec![Ok(vec![1, 2].into()), Ok(vec![3, 4].into())]).boxed(),
        );
        assert_eq!(
            collect_bounded(result, 4, DurableError::ResourceLimit)
                .await
                .unwrap(),
            vec![1, 2, 3, 4]
        );

        let observed = Arc::new(AtomicUsize::new(0));
        let count = observed.clone();
        let mut result = store.get(&path).await.unwrap();
        result.meta.size = 4;
        result.range = 0..4;
        result.payload = GetResultPayload::Stream(
            stream::iter(vec![
                Ok(vec![0; 3].into()),
                Ok(vec![0; 2].into()),
                Ok(vec![0; 1].into()),
            ])
            .inspect(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
            })
            .boxed(),
        );
        assert!(matches!(
            collect_bounded(result, 4, DurableError::ResourceLimit).await,
            Err(DurableError::Corrupt)
        ));
        assert_eq!(observed.load(Ordering::SeqCst), 2);

        let mut result = store.get(&path).await.unwrap();
        result.meta.size = 4;
        result.range = 0..4;
        result.payload =
            GetResultPayload::Stream(stream::iter(vec![Ok(vec![0; 5].into())]).boxed());
        assert!(matches!(
            collect_bounded(result, 4, DurableError::Corrupt).await,
            Err(DurableError::Corrupt)
        ));
        assert!(matches!(
            reserve_read_bytes(&mut Vec::new(), usize::MAX, usize::MAX),
            Err(DurableError::ResourceLimit)
        ));

        let mut result = store.get(&path).await.unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        result.payload = GetResultPayload::Stream(
            stream::repeat_with(|| Ok(bytes::Bytes::new()))
                .inspect(move |_| {
                    observed.fetch_add(1, Ordering::SeqCst);
                })
                .boxed(),
        );
        assert!(matches!(
            collect_bounded(result, 4, DurableError::ResourceLimit).await,
            Err(DurableError::ResourceLimit)
        ));
        assert_eq!(count.load(Ordering::SeqCst), 6);

        let mut result = store.get(&path).await.unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        result.payload = GetResultPayload::Stream(
            stream::repeat_with(|| Ok(bytes::Bytes::new()))
                .inspect(move |_| {
                    observed.fetch_add(1, Ordering::SeqCst);
                })
                .boxed(),
        );
        let mut read = Box::pin(collect_bounded(result, 128, DurableError::ResourceLimit));
        assert!(futures_util::poll!(read.as_mut()).is_pending());
        assert_eq!(count.load(Ordering::SeqCst), 64);
        drop(read);

        let mut result = store.get(&path).await.unwrap();
        result.payload = GetResultPayload::Stream(
            stream::iter(vec![
                Ok(vec![1].into()),
                Err(object_store::Error::Generic {
                    store: "test",
                    source: Box::new(std::io::Error::other("fault")),
                }),
            ])
            .boxed(),
        );
        assert!(matches!(
            collect_bounded(result, 4, DurableError::ResourceLimit).await,
            Err(DurableError::Storage(_))
        ));

        let mut result = store.get(&path).await.unwrap();
        result.meta.size = 5;
        result.range = 0..5;
        result.payload =
            GetResultPayload::Stream(stream::iter(vec![Ok(vec![0; 5].into())]).boxed());
        assert!(matches!(
            collect_bounded(result, 4, DurableError::ResourceLimit).await,
            Err(DurableError::ResourceLimit)
        ));

        struct Backing {
            bytes: Vec<u8>,
            dropped: Arc<AtomicBool>,
        }
        impl AsRef<[u8]> for Backing {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        impl Drop for Backing {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }
        let backing_dropped = Arc::new(AtomicBool::new(false));
        let owner = bytes::Bytes::from_owner(Backing {
            bytes: vec![7; 1024],
            dropped: backing_dropped.clone(),
        });
        let alias = owner.slice(..4);
        drop(owner);
        let mut result = store.get(&path).await.unwrap();
        result.meta.size = 4;
        result.range = 0..4;
        result.payload = GetResultPayload::Stream(stream::iter(vec![Ok(alias.clone())]).boxed());
        let returned = collect_bounded(result, 4, DurableError::ResourceLimit)
            .await
            .unwrap();
        assert!(!backing_dropped.load(Ordering::SeqCst));
        drop(alias);
        assert!(!backing_dropped.load(Ordering::SeqCst));
        assert_eq!(returned.as_ref(), &[7; 4]);
        drop(returned);
        assert!(backing_dropped.load(Ordering::SeqCst));

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let released = Arc::new(AtomicBool::new(false));
        let template = store.get(&path).await.unwrap();
        let mut meta = template.meta.clone();
        meta.size = 2;
        let allocation = allocation_counter::measure(|| {
            let guard = DropFlag(released.clone());
            let result = GetResult {
                payload: GetResultPayload::Stream(
                    stream::iter(vec![Ok(vec![1].into()), Ok(vec![2].into())])
                        .chain(stream::pending())
                        .map(move |value| {
                            let _ = &guard;
                            value
                        })
                        .boxed(),
                ),
                meta: meta.clone(),
                range: 0..2,
                attributes: Default::default(),
                extensions: Default::default(),
            };
            let mut read = Box::pin(collect_bounded(result, 4, DurableError::ResourceLimit));
            let waker = futures_util::task::noop_waker();
            let mut context = std::task::Context::from_waker(&waker);
            assert!(std::future::Future::poll(read.as_mut(), &mut context).is_pending());
            drop(read);
        });
        assert!(allocation.bytes_total >= 2);
        assert_eq!(allocation.bytes_current, 0);
        assert!(released.load(Ordering::SeqCst));
    }

    fn schema() -> RelationSchema {
        RelationSchema {
            relation: RelationId(7),
            version: 3,
            key: Schema::new(vec![Field {
                id: FieldId(1),
                name: "id".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap(),
            image: Schema::new(vec![Field {
                id: FieldId(2),
                name: "value".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            }])
            .unwrap(),
        }
    }

    fn binding_digest() -> [u8; 32] {
        input_schema_digest(&[schema()], 8192).unwrap()
    }

    fn plan_descriptor_bytes() -> Vec<u8> {
        b"test-plan-descriptor-v1".to_vec()
    }

    fn row(field: u64, value: i64) -> Row {
        let schema = Schema::new(vec![Field {
            id: FieldId(field),
            name: if field == 1 { "id" } else { "value" }.into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        Row::new(&schema, vec![Value::BigInt(value)]).unwrap()
    }

    fn input(change: crate::PkChange) -> InputTransaction {
        InputTransaction {
            identity: InputIdentity {
                client: ClientId(42),
                generation: ClientGeneration(8),
                sequence: Sequence(15),
            },
            fence: Fence {
                owner_generation: 9,
                catalog_revision: 10,
                authorization_revision: 11,
            },
            schemas: vec![schema()],
            source_transaction: None,
            changes: vec![change],
        }
    }

    fn durable_limits() -> DurableLimits {
        DurableLimits {
            admission: crate::Limits {
                max_clients: 4,
                max_outcomes: 32,
                max_sequence_span: 32,
                max_changes_per_transaction: 8,
                max_transaction_bytes: 4096,
                max_primary_key_images: 32,
                max_primary_key_bytes: 16_384,
            },
            max_manifest_bytes: 32_768,
            max_segment_bytes: 8192,
            max_input_segments: 4,
            max_attempts: 4,
            max_publication_groups: 4,
            max_group_members: 8,
            max_read_pins: 16,
            max_quarantine_retained_segments: 3,
        }
    }

    #[tokio::test]
    async fn source_position_replay_is_distinct_from_identical_later_changes_and_stops_at_cap() {
        async fn accept_source(
            state: &mut DurableAdmission,
            source: ClientId,
            incarnation: ClientGeneration,
            position: u64,
            changes: Vec<crate::PkChange>,
            fence: Fence,
        ) -> Result<DurableInputReceipt, DurableError> {
            state
                .accept_source_with_receipt(
                    SourceTransactionIdentity {
                        source,
                        incarnation,
                        commit_position: SourcePosition(position),
                    },
                    fence,
                    vec![schema()],
                    changes,
                )
                .await
        }

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("g2/source-replay-root");
        let limits = durable_limits();
        let source = ClientId(0x5352_4301);
        let incarnation = ClientGeneration(1);
        let (mut state, _) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            None,
        )
        .await
        .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        state
            .register_generation(source, incarnation)
            .await
            .unwrap();

        assert!(matches!(
            state
                .accept_with_receipt(InputTransaction {
                    identity: InputIdentity {
                        client: ClientId(99),
                        generation: incarnation,
                        sequence: Sequence(0),
                    },
                    fence: fence(),
                    schemas: vec![schema()],
                    changes: Vec::new(),
                    source_transaction: Some(SourceTransactionIdentity {
                        source,
                        incarnation,
                        commit_position: SourcePosition(100),
                    }),
                })
                .await,
            Err(DurableError::SourceIdentityMismatch)
        ));
        let revision_before = state.manifest.revision;
        assert!(matches!(
            state
                .accept_with_receipt(InputTransaction {
                    identity: InputIdentity {
                        client: source,
                        generation: incarnation,
                        sequence: Sequence(0),
                    },
                    fence: fence(),
                    schemas: vec![schema()],
                    changes: Vec::new(),
                    source_transaction: Some(SourceTransactionIdentity {
                        source,
                        incarnation,
                        commit_position: SourcePosition(200),
                    }),
                })
                .await,
            Err(DurableError::SourceIdentityRequiresOrderedAdmission)
        ));
        assert_eq!(state.manifest.revision, revision_before);
        assert_eq!(state.input_head(), Epoch(0));

        let base = row(2, 10);
        let changed = row(2, 20);
        let key = PrimaryKey::new(RelationId(7), row(1, 1));
        assert_eq!(
            state
                .accept(input(crate::PkChange::new(
                    key.clone(),
                    None,
                    Some(base.clone()),
                )))
                .await
                .unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        state
            .advance_replay_floor(ClientId(42), ClientGeneration(8), Sequence(16))
            .await
            .unwrap();
        let a_changes = vec![crate::PkChange::new(
            key.clone(),
            Some(base.clone()),
            Some(changed.clone()),
        )];
        let a = accept_source(
            &mut state,
            source,
            incarnation,
            100,
            a_changes.clone(),
            fence(),
        )
        .await
        .unwrap();
        assert_eq!(a.outcome, Outcome::Accepted { position: Epoch(1) });
        let b = accept_source(
            &mut state,
            source,
            incarnation,
            200,
            vec![crate::PkChange::new(
                key.clone(),
                Some(changed.clone()),
                Some(base.clone()),
            )],
            fence(),
        )
        .await
        .unwrap();
        assert_eq!(b.outcome, Outcome::Accepted { position: Epoch(2) });

        assert!(matches!(
            accept_source(
                &mut state,
                source,
                incarnation,
                150,
                vec![crate::PkChange::new(
                    key.clone(),
                    Some(base.clone()),
                    Some(changed.clone()),
                )],
                fence(),
            )
            .await,
            Err(DurableError::SourcePositionOutOfOrder)
        ));

        let c_changes = a_changes.clone();
        let c = accept_source(
            &mut state,
            source,
            incarnation,
            300,
            c_changes.clone(),
            fence(),
        )
        .await
        .unwrap();
        assert_eq!(c.outcome, Outcome::Accepted { position: Epoch(3) });
        assert_eq!(a_changes, c_changes);
        assert_ne!(a.digest, c.digest);
        assert_ne!(a.identity, c.identity);

        assert!(matches!(
            accept_source(
                &mut state,
                source,
                incarnation,
                100,
                vec![crate::PkChange::new(
                    key.clone(),
                    Some(base.clone()),
                    Some(row(2, 99)),
                )],
                fence(),
            )
            .await,
            Err(DurableError::Admission(AdmissionError::IdentityConflict))
        ));

        assert_eq!(state.input_head(), Epoch(4));
        assert!(matches!(
            accept_source(&mut state, source, incarnation, 400, Vec::new(), fence(),).await,
            Err(DurableError::ResourceLimit)
        ));
        assert_eq!(state.input_head(), Epoch(4));
        drop(state);

        let (mut recovered, accepted) = DurableAdmission::open_with_replay(
            store,
            root,
            scope(),
            Fence {
                owner_generation: 10,
                ..fence()
            },
            limits,
            None,
        )
        .await
        .unwrap();
        assert_eq!(accepted.len(), 4);
        assert_eq!(
            accepted[1]
                .input
                .source_transaction
                .unwrap()
                .commit_position,
            SourcePosition(100)
        );
        assert_eq!(
            accepted[3]
                .input
                .source_transaction
                .unwrap()
                .commit_position,
            SourcePosition(300)
        );
        let replayed_a = recovered
            .accept_source_with_receipt(
                SourceTransactionIdentity {
                    source,
                    incarnation,
                    commit_position: SourcePosition(100),
                },
                Fence {
                    owner_generation: 10,
                    ..fence()
                },
                vec![schema()],
                vec![crate::PkChange::new(key, Some(base), Some(changed))],
            )
            .await
            .unwrap();
        assert_eq!(replayed_a.identity, a.identity);
        assert_eq!(replayed_a.outcome, a.outcome);
        assert_eq!(recovered.input_head(), Epoch(4));
        assert!(matches!(
            recovered
                .accept_source_with_receipt(
                    SourceTransactionIdentity {
                        source,
                        incarnation,
                        commit_position: SourcePosition(400),
                    },
                    Fence {
                        owner_generation: 10,
                        ..fence()
                    },
                    vec![schema()],
                    Vec::new(),
                )
                .await,
            Err(DurableError::ResourceLimit)
        ));
        assert_eq!(recovered.input_head(), Epoch(4));
    }

    fn scope() -> Scope {
        Scope {
            run: [1; 16],
            tenant: [2; 16],
            database: [3; 16],
            domain: [4; 16],
            stream: [5; 16],
        }
    }

    fn fence() -> Fence {
        Fence {
            owner_generation: 9,
            catalog_revision: 10,
            authorization_revision: 11,
        }
    }

    fn snapshot_bytes(value: u8) -> Vec<u8> {
        let schema = schema().image;
        encode_result_snapshot(&schema, &[(row(2, i64::from(value)), 1)], 4096).unwrap()
    }

    fn publication(
        owner_generation: u64,
        parent: Option<PublicationId>,
        upper: u64,
        value: u8,
    ) -> Publication {
        let bytes = snapshot_bytes(value);
        let staging_owner_generation = owner_generation;
        let plan_digest = [20; 32];
        let schema = schema().image;
        let empty = encode_result_snapshot(&schema, &[], 4096).unwrap();
        let schema_digest = Sha256::digest(empty).into();
        let snapshot_digest = Sha256::digest(&bytes).into();
        let id = publication_id(
            scope(),
            owner_generation,
            Epoch(upper),
            parent,
            plan_digest,
            schema_digest,
            snapshot_digest,
        );
        Publication {
            id,
            parent,
            upper: Epoch(upper),
            owner_generation,
            staging_owner_generation,
            plan_revision: 1,
            plan_digest,
            schema_revision: 1,
            schema_digest,
            snapshot_key: snapshot_key(
                scope(),
                staging_owner_generation,
                Epoch(upper),
                plan_digest,
                schema_digest,
                snapshot_digest,
            ),
            snapshot_bytes: bytes.len(),
            snapshot_digest,
        }
    }

    fn publication_for_group(
        group: PublicationGroupId,
        owner_generation: u64,
        parent: Option<PublicationId>,
        upper: u64,
        value: u8,
    ) -> Publication {
        let mut publication = publication(owner_generation, parent, upper, value);
        publication.id = publication_id_for_group(
            scope(),
            group,
            owner_generation,
            publication.upper,
            publication.parent,
            publication.plan_digest,
            publication.schema_digest,
            publication.snapshot_digest,
        );
        publication.snapshot_key = snapshot_key_for_group(
            scope(),
            group,
            publication.staging_owner_generation,
            publication.upper,
            publication.plan_digest,
            publication.schema_digest,
            publication.snapshot_digest,
        );
        publication
    }

    fn view_descriptor(
        group: PublicationGroupId,
        publication: &Publication,
        input_digest: [u8; 32],
        plan_descriptor: &[u8],
    ) -> PublicationViewDescriptor {
        PublicationViewDescriptor {
            view_id: ViewId(group.0),
            plan_revision: publication.plan_revision,
            plan_digest: publication.plan_digest,
            schema_revision: publication.schema_revision,
            schema_digest: publication.schema_digest,
            input_schema_digest: input_digest,
            plan_descriptor: plan_descriptor.to_vec(),
        }
    }

    fn group_request(
        group_id: PublicationGroupId,
        member: PublicationViewDescriptor,
    ) -> PublicationGroupRequest {
        PublicationGroupRequest {
            group_id,
            members: vec![member],
            catalog_bindings: Vec::new(),
        }
    }

    fn encode_legacy_publication(encoder: &mut Encoder, publication: &Publication, format: u16) {
        encoder.raw(&publication.id.0).unwrap();
        match publication.parent {
            Some(parent) => {
                encoder.u8(1).unwrap();
                encoder.raw(&parent.0).unwrap();
            }
            None => encoder.u8(0).unwrap(),
        }
        encoder.u64(publication.upper.0).unwrap();
        encoder.u64(publication.owner_generation).unwrap();
        if format >= MANIFEST_FORMAT_WITH_PENDING {
            encoder.u64(publication.staging_owner_generation).unwrap();
        }
        encoder.u64(publication.plan_revision).unwrap();
        encoder.raw(&publication.plan_digest).unwrap();
        encoder.u64(publication.schema_revision).unwrap();
        encoder.raw(&publication.schema_digest).unwrap();
        encoder.string(&publication.snapshot_key).unwrap();
        encoder
            .u64(u64::try_from(publication.snapshot_bytes).unwrap())
            .unwrap();
        encoder.raw(&publication.snapshot_digest).unwrap();
    }

    fn legacy_manifest_bytes(
        format: u16,
        slate_epoch: u64,
        publications: &[Publication],
        pending: Option<&Publication>,
        plan_descriptor: Option<&[u8]>,
    ) -> Vec<u8> {
        let mut encoder = Encoder::new(32_768);
        encoder.raw(MANIFEST_MAGIC).unwrap();
        encoder.u16(format).unwrap();
        encode_scope(&mut encoder, scope()).unwrap();
        encode_fence(&mut encoder, fence()).unwrap();
        encoder.u64(17).unwrap();
        encoder.u64(0).unwrap();
        if format >= MANIFEST_FORMAT_WITH_PUBLICATIONS {
            encoder.u64(slate_epoch).unwrap();
        }
        encoder.u32(0).unwrap(); // clients
        encoder.u32(0).unwrap(); // accepted input segments
        if format >= MANIFEST_FORMAT_WITH_PUBLICATIONS {
            encoder
                .u32(u32::try_from(publications.len()).unwrap())
                .unwrap();
            for publication in publications {
                encode_legacy_publication(&mut encoder, publication, format);
            }
        }
        if format >= MANIFEST_FORMAT_WITH_PENDING {
            match pending {
                Some(publication) => {
                    encoder.u8(1).unwrap();
                    encode_legacy_publication(&mut encoder, publication, format);
                }
                None => encoder.u8(0).unwrap(),
            }
        }
        if format >= MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR {
            match plan_descriptor {
                Some(descriptor) => {
                    encoder.u8(1).unwrap();
                    encoder.bytes(descriptor).unwrap();
                }
                None => encoder.u8(0).unwrap(),
            }
        }
        encoder.sealed().unwrap()
    }

    fn v3_manifest_with_history(manifest: &Manifest) -> Vec<u8> {
        let default_group = manifest
            .publication_groups
            .get(&default_publication_group(manifest.scope))
            .unwrap();
        let mut encoder = Encoder::new(32_768);
        encoder.raw(MANIFEST_MAGIC).unwrap();
        encoder.u16(MANIFEST_FORMAT_WITH_PENDING).unwrap();
        encode_scope(&mut encoder, manifest.scope).unwrap();
        encode_fence(&mut encoder, manifest.fence).unwrap();
        encoder.u64(manifest.revision).unwrap();
        encoder.u64(manifest.input_head.0).unwrap();
        encoder.u64(default_group.slate_epoch).unwrap();
        encoder
            .u32(u32::try_from(manifest.clients.len()).unwrap())
            .unwrap();
        for (id, client) in &manifest.clients {
            encoder.u128(id.0).unwrap();
            encoder.u64(client.generation.0).unwrap();
            encoder.u64(client.replay_floor.0).unwrap();
            encoder.u8(u8::from(client.closed)).unwrap();
            encoder
                .u32(u32::try_from(client.outcomes.len()).unwrap())
                .unwrap();
            for (sequence, recorded) in &client.outcomes {
                encoder.u64(sequence.0).unwrap();
                encoder.raw(&recorded.digest.0).unwrap();
                encode_outcome(&mut encoder, recorded.outcome).unwrap();
            }
        }
        encoder
            .u32(u32::try_from(manifest.segments.len()).unwrap())
            .unwrap();
        for segment in &manifest.segments {
            encoder.string(&segment.path).unwrap();
            encoder.u64(u64::try_from(segment.size).unwrap()).unwrap();
            encoder.u64(segment.attempt_revision).unwrap();
            encoder.u64(segment.position.0).unwrap();
            encode_identity(&mut encoder, segment.identity).unwrap();
            encoder.raw(&segment.digest.0).unwrap();
            encoder.raw(&segment.checksum).unwrap();
        }
        encoder
            .u32(u32::try_from(default_group.publications.len()).unwrap())
            .unwrap();
        for publication in &default_group.publications {
            encode_legacy_publication(&mut encoder, publication, MANIFEST_FORMAT_WITH_PENDING);
        }
        match &default_group.pending_publication {
            Some(publication) => {
                encoder.u8(1).unwrap();
                encode_legacy_publication(&mut encoder, publication, MANIFEST_FORMAT_WITH_PENDING);
            }
            None => encoder.u8(0).unwrap(),
        }
        encoder.sealed().unwrap()
    }

    async fn rewrite_as_v3_manifest(state: &DurableAdmission) {
        let mut manifest = state.manifest.clone();
        manifest.revision = manifest.revision.checked_add(1).unwrap();
        manifest.plan_descriptor = None;
        let bytes = v3_manifest_with_history(&manifest);
        rewrite_manifest_root(state, manifest, bytes).await;
    }

    async fn rewrite_as_v5_manifest(state: &DurableAdmission) {
        let mut manifest = state.manifest.clone();
        manifest.revision = manifest.revision.checked_add(1).unwrap();
        let bytes = encode_manifest_with_version(
            &manifest,
            state.limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_GROUPS,
        )
        .unwrap();
        rewrite_manifest_root(state, manifest, bytes).await;
    }

    async fn rewrite_manifest_root(state: &DurableAdmission, manifest: Manifest, bytes: Vec<u8>) {
        let digest = checksum(&bytes).unwrap();
        let path = manifest_path(&state.root_path, manifest.revision, digest);
        state
            .put_immutable(&Path::from(path.clone()), &bytes)
            .await
            .unwrap();
        let root = encode_root(
            &Root {
                scope: manifest.scope,
                revision: manifest.revision,
                manifest_path: path,
                manifest_digest: digest,
            },
            root_limit(state.limits),
        )
        .unwrap();
        state
            .store
            .put_opts(
                &state.root_path,
                root.into(),
                PutMode::Update(state.root_version.clone()).into(),
            )
            .await
            .unwrap();
    }

    #[test]
    fn old_manifests_migrate_the_single_chain_into_the_default_group() {
        let limits = durable_limits();
        let default = default_publication_group(scope());

        let v1 = decode_manifest(
            &legacy_manifest_bytes(FORMAT_VERSION, 0, &[], None, None),
            limits,
        )
        .unwrap();
        let v1_group = v1.publication_groups.get(&default).unwrap();
        assert_eq!(v1_group.slate_epoch, 0);
        assert!(v1_group.publications.is_empty());
        assert_eq!(v1_group.status, PublicationGroupStatus::Active);

        let prior = publication(9, None, 0, 1);
        let default_identity = publication_id_for_group(
            scope(),
            default,
            prior.owner_generation,
            prior.upper,
            prior.parent,
            prior.plan_digest,
            prior.schema_digest,
            prior.snapshot_digest,
        );
        let default_key = snapshot_key_for_group(
            scope(),
            default,
            prior.staging_owner_generation,
            prior.upper,
            prior.plan_digest,
            prior.schema_digest,
            prior.snapshot_digest,
        );
        assert_eq!(default_identity, prior.id);
        assert_eq!(default_key, prior.snapshot_key);
        let v2 = decode_manifest(
            &legacy_manifest_bytes(
                MANIFEST_FORMAT_WITH_PUBLICATIONS,
                7,
                std::slice::from_ref(&prior),
                None,
                None,
            ),
            limits,
        )
        .unwrap();
        let v2_group = v2.publication_groups.get(&default).unwrap();
        assert_eq!(v2_group.slate_epoch, 7);
        assert_eq!(
            v2_group.publications.as_slice(),
            std::slice::from_ref(&prior)
        );
        assert_eq!(v2_group.publications[0].id, prior.id);
        assert_eq!(
            v2_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].plan_digest,
            Some(prior.plan_digest)
        );
        assert_eq!(
            v2_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].input_schema_digest,
            None
        );

        let pending = publication(9, None, 0, 2);
        let v3 = decode_manifest(
            &legacy_manifest_bytes(MANIFEST_FORMAT_WITH_PENDING, 11, &[], Some(&pending), None),
            limits,
        )
        .unwrap();
        let v3_group = v3.publication_groups.get(&default).unwrap();
        assert_eq!(v3_group.slate_epoch, 11);
        assert_eq!(v3_group.pending_publication, Some(pending.clone()));
        assert_eq!(
            v3_group.pending_publication.as_ref().unwrap().id,
            pending.id
        );
        assert_eq!(
            v3_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].input_schema_digest,
            None
        );

        let v4 = decode_manifest(
            &legacy_manifest_bytes(
                MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR,
                13,
                std::slice::from_ref(&prior),
                None,
                Some(b"root-plan-v4"),
            ),
            limits,
        )
        .unwrap();
        assert_eq!(
            v4.plan_descriptor.as_deref(),
            Some(b"root-plan-v4".as_slice())
        );
        assert_eq!(
            v4.publication_groups
                .get(&default)
                .unwrap()
                .descriptor
                .as_ref()
                .unwrap()
                .members[&ViewId(default.0)]
                .input_schema_digest,
            None
        );
        assert_eq!(v4.publication_groups.get(&default).unwrap().slate_epoch, 13);

        let v5 = encode_manifest_with_version(
            &v4,
            limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_GROUPS,
        )
        .unwrap();
        let v5 = decode_manifest(&v5, limits).unwrap();
        let v5_group = v5.publication_groups.get(&default).unwrap();
        assert_eq!(
            v5.plan_descriptor.as_deref(),
            Some(b"root-plan-v4".as_slice())
        );
        assert_eq!(
            v5_group.publications.as_slice(),
            std::slice::from_ref(&prior)
        );
        assert_eq!(
            v5_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].input_schema_digest,
            None
        );
        assert_eq!(
            v5_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].plan_descriptor,
            None
        );

        let mut v6 = v5.clone();
        v6.plan_descriptor = Some(plan_descriptor_bytes());
        let descriptor = v6
            .publication_groups
            .get_mut(&default)
            .unwrap()
            .descriptor
            .as_mut()
            .unwrap()
            .members
            .get_mut(&ViewId(default.0))
            .unwrap();
        descriptor.input_schema_digest = Some(binding_digest());
        descriptor.plan_descriptor = Some(plan_descriptor_bytes());
        let v6 = decode_manifest(
            &encode_manifest_with_version(
                &v6,
                limits.max_manifest_bytes,
                MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING,
            )
            .unwrap(),
            limits,
        )
        .unwrap();
        let v6_group = v6.publication_groups.get(&default).unwrap();
        assert_eq!(
            v6_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].input_schema_digest,
            Some(binding_digest())
        );
        assert_eq!(
            v6_group.descriptor.as_ref().unwrap().members[&ViewId(default.0)].plan_descriptor,
            Some(plan_descriptor_bytes())
        );

        let rewritten = encode_manifest(&v2, limits.max_manifest_bytes).unwrap();
        let current = decode_manifest(&rewritten, limits).unwrap();
        assert_eq!(
            current
                .publication_groups
                .get(&default)
                .unwrap()
                .publications,
            [prior]
        );
    }

    #[test]
    fn named_catalog_v9_round_trips_and_v8_migrates_tombstones() {
        let limits = durable_limits();
        let scope = scope();
        let group_id = default_publication_group(scope);
        let view_id = ViewId(group_id.0);
        let mut manifest = empty_manifest(scope, fence());
        let group = manifest.publication_groups.get_mut(&group_id).unwrap();
        group.descriptor = Some(GroupDescriptor {
            catalog_revision: fence().catalog_revision,
            members: BTreeMap::from([(
                view_id,
                RecoveredPublicationViewDescriptor {
                    view_id,
                    plan_revision: Some(1),
                    plan_digest: Some([1; 32]),
                    schema_revision: Some(1),
                    schema_digest: Some([2; 32]),
                    input_schema_digest: Some(binding_digest()),
                    plan_descriptor: Some(plan_descriptor_bytes()),
                },
            )]),
        });
        manifest.catalog.insert(
            "analytics".to_owned(),
            CatalogSchema {
                id: SchemaId([3; 16]),
                dropped: false,
                views: BTreeMap::from([(
                    "orders".to_owned(),
                    CatalogView {
                        group_id,
                        view_id,
                        dropped: false,
                    },
                )]),
            },
        );

        let encoded = encode_manifest(&manifest, limits.max_manifest_bytes).unwrap();
        assert_eq!(
            decode_manifest(&encoded, limits).unwrap().catalog,
            manifest.catalog
        );

        let legacy = empty_manifest(scope, fence());
        let encoded = encode_manifest_with_version(
            &legacy,
            limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_DROPPED_GROUPS,
        )
        .unwrap();
        assert!(
            decode_manifest(&encoded, limits)
                .unwrap()
                .catalog
                .is_empty()
        );

        let dropped_group_id = PublicationGroupId([8; 16]);
        let dropped_view_id = ViewId([9; 16]);
        let mut legacy = empty_manifest(scope, fence());
        legacy.publication_groups.insert(
            dropped_group_id,
            PublicationGroup {
                descriptor: Some(GroupDescriptor {
                    catalog_revision: fence().catalog_revision,
                    members: BTreeMap::from([(
                        dropped_view_id,
                        RecoveredPublicationViewDescriptor {
                            view_id: dropped_view_id,
                            plan_revision: Some(1),
                            plan_digest: Some([4; 32]),
                            schema_revision: Some(1),
                            schema_digest: Some([5; 32]),
                            input_schema_digest: Some(binding_digest()),
                            plan_descriptor: Some(plan_descriptor_bytes()),
                        },
                    )]),
                }),
                slate_epoch: 0,
                replay_floor: Some(Epoch(0)),
                pending_publication: None,
                publications: Vec::new(),
                status: PublicationGroupStatus::Dropped {
                    previous_quarantine: None,
                },
            },
        );
        let v8 = encode_manifest_with_version(
            &legacy,
            limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_DROPPED_GROUPS,
        )
        .unwrap();
        let reopened_v8 = decode_manifest(&v8, limits).unwrap();
        assert!(matches!(
            reopened_v8.publication_groups[&dropped_group_id].status,
            PublicationGroupStatus::Dropped {
                previous_quarantine: None
            }
        ));
        let upgraded_v9 = decode_manifest(
            &encode_manifest(&reopened_v8, limits.max_manifest_bytes).unwrap(),
            limits,
        )
        .unwrap();
        assert!(matches!(
            upgraded_v9.publication_groups[&dropped_group_id].status,
            PublicationGroupStatus::Dropped {
                previous_quarantine: None
            }
        ));
        assert_eq!(
            upgraded_v9.publication_groups[&dropped_group_id].replay_floor,
            Some(Epoch(0))
        );
        assert!(
            upgraded_v9.publication_groups[&dropped_group_id]
                .descriptor
                .as_ref()
                .unwrap()
                .members
                .contains_key(&dropped_view_id)
        );
        assert!(upgraded_v9.catalog.is_empty());

        let mut duplicate_schema_id = manifest.clone();
        duplicate_schema_id.catalog.insert(
            "reporting".to_owned(),
            CatalogSchema {
                id: SchemaId([3; 16]),
                dropped: false,
                views: BTreeMap::new(),
            },
        );
        let encoded = encode_manifest(&duplicate_schema_id, limits.max_manifest_bytes).unwrap();
        assert!(matches!(
            decode_manifest(&encoded, limits),
            Err(DurableError::Corrupt)
        ));

        let mut over_limit = manifest.clone();
        over_limit.catalog.insert(
            "reporting".to_owned(),
            CatalogSchema {
                id: SchemaId([4; 16]),
                dropped: false,
                views: BTreeMap::new(),
            },
        );
        let encoded = encode_manifest(&over_limit, limits.max_manifest_bytes).unwrap();
        let bounded = DurableLimits {
            max_publication_groups: 1,
            max_group_members: 1,
            ..limits
        };
        assert!(matches!(
            decode_manifest(&encoded, bounded),
            Err(DurableError::ResourceLimit)
        ));
    }

    #[tokio::test]
    async fn authorization_policy_is_versioned_bounded_and_root_fenced() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("g2/authorization-policy-root");
        let limits = DurableLimits {
            max_manifest_bytes: 8192,
            ..durable_limits()
        };
        let schema_id = SchemaId([33; 16]);
        let group_id = default_publication_group(scope());
        let view_id = ViewId(group_id.0);
        let (mut bootstrap, _) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            None,
        )
        .await
        .unwrap();
        bootstrap
            .create_catalog_schema(
                schema_id,
                "analytics",
                fence().owner_generation,
                fence().catalog_revision,
            )
            .await
            .unwrap();
        drop(bootstrap);

        let proposal = publication(10, None, 0, 1);
        let member = view_descriptor(
            group_id,
            &proposal,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        let request = PublicationGroupRequest {
            group_id,
            members: vec![member.clone()],
            catalog_bindings: vec![CatalogViewBinding {
                schema_id,
                schema_name: "analytics".to_owned(),
                view_name: "sales_by_region".to_owned(),
                view_id,
            }],
        };
        let next_fence = Fence {
            owner_generation: fence().owner_generation + 1,
            ..fence()
        };
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            next_fence,
            limits,
            &[request],
        )
        .await
        .unwrap();
        state
            .register_publication_group(group_id, next_fence.owner_generation, &[member])
            .await
            .unwrap();

        let policy = AuthorizationPolicy {
            owner_principal: "rockstream_local".to_owned(),
            principals: vec![
                CatalogPrincipal {
                    name: "rockstream_local".to_owned(),
                    secret_reference: SecretReference::new("file:/run/secrets/local-password")
                        .unwrap(),
                },
                CatalogPrincipal {
                    name: "reports_reader".to_owned(),
                    secret_reference: SecretReference::new("env:ROCKSTREAM_READER_PASSWORD")
                        .unwrap(),
                },
            ],
            grants: vec![CatalogGrant {
                principal: "reports_reader".to_owned(),
                schema_id,
                view_id,
                privilege: CatalogPrivilege::Select,
            }],
        };
        let expected = state.manifest.fence;
        let prior_manifest_revision = state.manifest.revision;
        let configured = state
            .configure_authorization(expected, &policy)
            .await
            .unwrap();
        assert_eq!(
            configured.fence.authorization_revision,
            expected.authorization_revision + 1
        );
        assert_eq!(configured.fence.owner_generation, expected.owner_generation);
        assert_eq!(state.manifest.revision, prior_manifest_revision + 1);
        assert_eq!(configured.policy.owner_principal, policy.owner_principal);
        assert_eq!(configured.policy.grants, policy.grants);
        assert_eq!(
            configured
                .policy
                .principals
                .iter()
                .map(|principal| principal.name.as_str())
                .collect::<Vec<_>>(),
            ["reports_reader", "rockstream_local"]
        );

        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.authorization.as_ref().unwrap().owner_principal,
            "rockstream_local"
        );
        assert_eq!(
            persisted.authorization.as_ref().unwrap().principals["reports_reader"].as_str(),
            "env:ROCKSTREAM_READER_PASSWORD"
        );
        let current_bytes = encode_manifest(&persisted, limits.max_manifest_bytes).unwrap();
        assert!(!format!("{policy:?}").contains("/run/secrets/local-password"));

        let mut v10 = persisted.clone();
        v10.authorization = None;
        let legacy_bytes = encode_manifest_with_version(
            &v10,
            limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_DURABLE_READ_PINS,
        )
        .unwrap();
        let migrated = decode_manifest(&legacy_bytes, limits).unwrap();
        assert!(migrated.authorization.is_none());
        assert_eq!(migrated.catalog, persisted.catalog);
        assert_eq!(
            decode_manifest(&current_bytes, limits)
                .unwrap()
                .authorization
                .as_ref()
                .unwrap()
                .grants,
            persisted.authorization.as_ref().unwrap().grants
        );

        let mut revoked = policy.clone();
        revoked.grants.clear();
        let stale = state.configure_authorization(expected, &revoked).await;
        assert!(matches!(stale, Err(DurableError::Conflict)));
        assert_eq!(state.manifest.revision, persisted.revision);
        assert_eq!(state.manifest.fence, configured.fence);
        assert_eq!(
            DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
                .await
                .unwrap()
                .unwrap()
                .revision,
            persisted.revision
        );

        let mut too_many = policy.clone();
        for index in 0..MAX_AUTHORIZATION_PRINCIPALS {
            too_many.principals.push(CatalogPrincipal {
                name: format!("extra{index}"),
                secret_reference: SecretReference::new("env:EXTRA_SECRET").unwrap(),
            });
        }
        let over_bound = state
            .configure_authorization(configured.fence, &too_many)
            .await;
        assert!(matches!(over_bound, Err(DurableError::ResourceLimit)));
        assert_eq!(state.manifest.revision, persisted.revision);
        assert_eq!(state.manifest.fence, configured.fence);
        assert_eq!(
            DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
                .await
                .unwrap()
                .unwrap()
                .revision,
            persisted.revision
        );

        let mut over_bytes = policy.clone();
        for index in 0..(MAX_AUTHORIZATION_PRINCIPALS - 2) {
            over_bytes.principals.push(CatalogPrincipal {
                name: format!("large{index}"),
                secret_reference: SecretReference::new(format!("file:/{}", "x".repeat(1000)))
                    .unwrap(),
            });
        }
        let over_manifest = state
            .configure_authorization(configured.fence, &over_bytes)
            .await;
        assert!(matches!(over_manifest, Err(DurableError::ResourceLimit)));
        assert_eq!(state.manifest.revision, persisted.revision);
        assert_eq!(state.manifest.fence, configured.fence);
        assert_eq!(
            DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
                .await
                .unwrap()
                .unwrap()
                .revision,
            persisted.revision
        );

        state
            .drop_publication_group(
                group_id,
                configured.fence.owner_generation,
                configured.fence.catalog_revision,
                None,
            )
            .await
            .unwrap();
        assert!(
            state
                .manifest
                .authorization
                .as_ref()
                .unwrap()
                .grants
                .is_empty()
        );
        assert_eq!(
            state.manifest.fence.authorization_revision,
            configured.fence.authorization_revision + 1
        );

        let mut malformed = current_bytes.clone();
        let grant_principal = b"reports_reader";
        let body_end = malformed.len() - CHECKSUM_BYTES;
        let principal_offset = malformed[..body_end]
            .windows(grant_principal.len())
            .rposition(|window| window == grant_principal)
            .unwrap();
        let privilege_offset = principal_offset + grant_principal.len() + 16 + 16;
        assert_eq!(malformed[privilege_offset], 1);
        malformed[privilege_offset] = 2;
        let manifest_checksum: [u8; CHECKSUM_BYTES] = Sha256::digest(&malformed[..body_end]).into();
        malformed[body_end..].copy_from_slice(&manifest_checksum);
        let digest = checksum(&malformed).unwrap();
        let malformed_path = manifest_path(&root, persisted.revision, digest);
        store
            .put_opts(
                &Path::from(malformed_path.clone()),
                malformed.into(),
                PutMode::Create.into(),
            )
            .await
            .unwrap();
        let malformed_root = Root {
            scope: scope(),
            revision: persisted.revision,
            manifest_path: malformed_path,
            manifest_digest: digest,
        };
        store
            .put_opts(
                &root,
                encode_root(&malformed_root, root_limit(limits))
                    .unwrap()
                    .into(),
                PutMode::Update(state.root_version.clone()).into(),
            )
            .await
            .unwrap();
        let root_before = decode_root(
            &store.get(&root).await.unwrap().bytes().await.unwrap(),
            root_limit(limits),
        )
        .unwrap();
        assert!(matches!(
            DurableAdmission::load_manifest_only(&store, &root, scope(), limits).await,
            Err(DurableError::Corrupt)
        ));
        let root_after = decode_root(
            &store.get(&root).await.unwrap().bytes().await.unwrap(),
            root_limit(limits),
        )
        .unwrap();
        assert_eq!(root_after.revision, root_before.revision);
    }

    #[test]
    fn requested_catalog_bindings_respect_group_member_limit_before_copy() {
        let limits = durable_limits();
        let group = PublicationGroupRequest {
            group_id: PublicationGroupId([6; 16]),
            members: Vec::new(),
            catalog_bindings: vec![
                CatalogViewBinding {
                    schema_id: SchemaId([3; 16]),
                    schema_name: "analytics".to_owned(),
                    view_name: "orders".to_owned(),
                    view_id: ViewId([9; 16]),
                };
                limits.max_group_members + 1
            ],
        };
        assert!(matches!(
            requested_catalog_bindings(&[group], limits),
            Err(DurableError::ResourceLimit)
        ));
    }

    #[tokio::test]
    async fn named_default_plan_and_mapping_commit_in_one_root_transition() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("g2/named-default-atomic-root");
        let limits = durable_limits();
        let schema_id = SchemaId([31; 16]);
        let group_id = default_publication_group(scope());
        let view_id = ViewId(group_id.0);
        let (mut state, _) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            None,
        )
        .await
        .unwrap();
        state
            .create_catalog_schema(
                schema_id,
                "analytics",
                fence().owner_generation,
                fence().catalog_revision,
            )
            .await
            .unwrap();
        let member = PublicationViewDescriptor {
            view_id,
            plan_revision: 1,
            plan_digest: [1; 32],
            schema_revision: 1,
            schema_digest: [2; 32],
            input_schema_digest: binding_digest(),
            plan_descriptor: plan_descriptor_bytes(),
        };
        let request = PublicationGroupRequest {
            group_id,
            members: vec![member.clone()],
            catalog_bindings: vec![CatalogViewBinding {
                schema_id,
                schema_name: "analytics".to_owned(),
                view_name: "orders".to_owned(),
                view_id,
            }],
        };
        let next_fence = Fence {
            owner_generation: fence().owner_generation + 1,
            ..fence()
        };
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            next_fence,
            limits,
            &[request],
        )
        .await
        .unwrap();
        let before = state.revision();
        state
            .register_publication_group(group_id, next_fence.owner_generation, &[member])
            .await
            .unwrap();
        assert_eq!(state.revision(), before + 1);

        let manifest = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert!(manifest.plan_descriptor.is_some());
        assert!(catalog_group_matches(
            &manifest,
            group_id,
            &[CatalogViewBinding {
                schema_id,
                schema_name: "analytics".to_owned(),
                view_name: "orders".to_owned(),
                view_id,
            }]
        ));
        let serving = DurableAdmission::read_publication_group_snapshot(
            store,
            root,
            scope(),
            limits,
            group_id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(serving.revision, state.revision());
        assert_eq!(serving.fence, next_fence);
        assert_eq!(serving.plan.group_id, group_id);
        assert_eq!(serving.plan.members[&view_id].plan_digest, Some([1; 32]));
        assert!(serving.publications.is_empty());
    }

    #[tokio::test]
    async fn v6_and_v7_histories_reopen_and_migrate_to_v9() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let db = Db::builder("g2/v6-migration-slate", store.clone())
            .build()
            .await
            .unwrap();
        let root = Path::from("g2/v6-migration-root");
        let limits = durable_limits();
        let group = default_publication_group(scope());
        let proposal = publication(9, None, 0, 1);
        let member = view_descriptor(group, &proposal, binding_digest(), &plan_descriptor_bytes());
        let requests = [group_request(group, member.clone())];
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            &requests,
        )
        .await
        .unwrap();
        state
            .register_publication_group(group, 9, &[member])
            .await
            .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        assert_eq!(
            state
                .accept(input(crate::PkChange::new(
                    PrimaryKey::new(RelationId(7), row(1, 9)),
                    None,
                    Some(row(2, 20)),
                )))
                .await
                .unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        let (stage_key, stage_owner) = state.reserve_publication(&proposal).await.unwrap();
        assert_eq!(stage_key, proposal.snapshot_key);
        assert_eq!(stage_owner, 9);
        stage(&db, &proposal, 1).await;
        state
            .publish_cut(&db, None, proposal.clone())
            .await
            .unwrap();
        assert_eq!(state.input_head(), Epoch(1));
        assert_eq!(
            state.group_publications(group),
            std::slice::from_ref(&proposal)
        );

        let v6_bytes = encode_manifest_with_version(
            &state.manifest,
            limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING,
        )
        .unwrap();
        let v6_digest = checksum(&v6_bytes).unwrap();
        let v6_path = manifest_path(&root, state.manifest.revision, v6_digest);
        state
            .put_immutable(&Path::from(v6_path.clone()), &v6_bytes)
            .await
            .unwrap();
        let root_bytes = encode_root(
            &Root {
                scope: scope(),
                revision: state.manifest.revision,
                manifest_path: v6_path,
                manifest_digest: v6_digest,
            },
            root_limit(limits),
        )
        .unwrap();
        store
            .put_opts(
                &root,
                root_bytes.into(),
                PutMode::Update(state.root_version.clone()).into(),
            )
            .await
            .unwrap();
        drop(state);

        let (reopened, replay) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            Fence {
                owner_generation: 10,
                ..fence()
            },
            limits,
            &requests,
        )
        .await
        .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].position, Epoch(0));
        assert_eq!(
            reopened.image(&PrimaryKey::new(RelationId(7), row(1, 9))),
            Some(&row(2, 20))
        );
        assert_eq!(reopened.input_head(), Epoch(1));
        assert_eq!(
            reopened.group_publications(group),
            std::slice::from_ref(&proposal)
        );
        assert_eq!(reopened.group_replay_floor(group).unwrap(), Some(Epoch(0)));

        let migrated = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        let migrated_bytes = encode_manifest(&migrated, limits.max_manifest_bytes).unwrap();
        assert_eq!(
            &migrated_bytes[4..6],
            &MANIFEST_FORMAT_VERSION.to_le_bytes()
        );
        let descriptors = DurableAdmission::read_group_plan_descriptors(
            store.clone(),
            root.clone(),
            scope(),
            limits,
        )
        .await
        .unwrap();
        assert_eq!(descriptors.len(), 1);
        assert_eq!(descriptors[0].members.len(), 1);
        assert_eq!(
            descriptors[0].members[&ViewId(group.0)].plan_descriptor,
            Some(plan_descriptor_bytes())
        );

        let mut v7_manifest = reopened.manifest.clone();
        v7_manifest.revision = v7_manifest.revision.checked_add(1).unwrap();
        let v7_bytes = encode_manifest_with_version(
            &v7_manifest,
            limits.max_manifest_bytes,
            MANIFEST_FORMAT_WITH_GROUP_MEMBERS_AND_REPLAY_FLOORS,
        )
        .unwrap();
        let v7_digest = checksum(&v7_bytes).unwrap();
        let v7_path = manifest_path(&root, v7_manifest.revision, v7_digest);
        reopened
            .put_immutable(&Path::from(v7_path.clone()), &v7_bytes)
            .await
            .unwrap();
        let root_bytes = encode_root(
            &Root {
                scope: scope(),
                revision: v7_manifest.revision,
                manifest_path: v7_path,
                manifest_digest: v7_digest,
            },
            root_limit(limits),
        )
        .unwrap();
        store
            .put_opts(
                &root,
                root_bytes.into(),
                PutMode::Update(reopened.root_version.clone()).into(),
            )
            .await
            .unwrap();
        drop(reopened);

        let (v7_reopened, replay) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            Fence {
                owner_generation: 11,
                ..fence()
            },
            limits,
            &requests,
        )
        .await
        .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(v7_reopened.input_head(), Epoch(1));
        assert_eq!(
            v7_reopened.group_publications(group),
            std::slice::from_ref(&proposal)
        );
        assert_eq!(
            v7_reopened.group_replay_floor(group).unwrap(),
            Some(Epoch(0))
        );
        let migrated = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        let migrated_bytes = encode_manifest(&migrated, limits.max_manifest_bytes).unwrap();
        assert_eq!(
            &migrated_bytes[4..6],
            &MANIFEST_FORMAT_VERSION.to_le_bytes()
        );
    }

    #[tokio::test]
    async fn publication_groups_keep_heads_and_pending_stages_independent() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let limits = durable_limits();
        let root = Path::from("g2/grouped-root");
        let group_a = default_publication_group(scope());
        let group_b = PublicationGroupId([6; 16]);
        let a = publication(9, None, 0, 1);
        let b = publication_for_group(group_b, 9, None, 0, 2);
        let input_digest = binding_digest();
        let plan_descriptor = plan_descriptor_bytes();
        let descriptor_a = view_descriptor(group_a, &a, input_digest, &plan_descriptor);
        let descriptor_b = view_descriptor(group_b, &b, input_digest, &plan_descriptor);
        let group_descriptors = [
            group_request(group_a, descriptor_a.clone()),
            group_request(group_b, descriptor_b.clone()),
        ];
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root,
            scope(),
            fence(),
            limits,
            &group_descriptors,
        )
        .await
        .unwrap();
        state
            .register_publication_group(group_a, 9, std::slice::from_ref(&descriptor_a))
            .await
            .unwrap();
        state
            .bind_plan_descriptor(
                plan_descriptor.clone(),
                limits.max_manifest_bytes,
                a.plan_revision,
                a.plan_digest,
            )
            .await
            .unwrap();
        assert_eq!(state.plan_descriptor(), Some(plan_descriptor.as_slice()));
        let same_snapshot_b = publication_for_group(group_b, 9, None, 0, 1);
        assert_ne!(same_snapshot_b.id, a.id);
        assert_ne!(same_snapshot_b.snapshot_key, a.snapshot_key);
        state
            .register_publication_group(group_b, 9, std::slice::from_ref(&descriptor_b))
            .await
            .unwrap();
        assert_eq!(
            state
                .manifest
                .publication_groups
                .get(&group_b)
                .unwrap()
                .descriptor
                .as_ref()
                .unwrap()
                .members[&ViewId(group_b.0)]
                .input_schema_digest,
            Some(input_digest)
        );
        assert_eq!(
            state
                .manifest
                .publication_groups
                .get(&group_b)
                .unwrap()
                .descriptor
                .as_ref()
                .unwrap()
                .members[&ViewId(group_b.0)]
                .plan_descriptor,
            Some(plan_descriptor.clone())
        );
        state
            .register_publication_group(group_b, 9, std::slice::from_ref(&descriptor_b))
            .await
            .unwrap();
        assert!(matches!(
            state
                .register_publication_group(
                    group_b,
                    9,
                    &[PublicationViewDescriptor {
                        plan_digest: [99; 32],
                        ..descriptor_b.clone()
                    }],
                )
                .await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            state
                .register_publication_group(
                    group_b,
                    9,
                    &[PublicationViewDescriptor {
                        plan_descriptor: b"different-plan-descriptor".to_vec(),
                        ..descriptor_b.clone()
                    }],
                )
                .await,
            Err(DurableError::Conflict)
        ));

        let (a_key, _) = state.reserve_publication(&a).await.unwrap();
        let (b_key, _) = state.reserve_group_publication(group_b, &b).await.unwrap();
        assert_ne!(a_key, b_key);
        assert_eq!(
            state.reserve_group_publication(group_b, &b).await.unwrap(),
            (b_key.clone(), 9)
        );
        assert_eq!(
            state
                .manifest
                .publication_groups
                .get(&group_a)
                .unwrap()
                .pending_publication
                .as_ref(),
            Some(&a)
        );
        assert_eq!(
            state
                .manifest
                .publication_groups
                .get(&group_b)
                .unwrap()
                .pending_publication
                .as_ref(),
            Some(&b)
        );

        let db_a = Db::builder("g2/group-a", store.clone())
            .build()
            .await
            .unwrap();
        let db_b = Db::builder("g2/group-b", store.clone())
            .build()
            .await
            .unwrap();
        stage(&db_b, &b, 2).await;
        state
            .publish_group_cut(group_b, &db_b, None, b.clone())
            .await
            .unwrap();
        assert_eq!(
            state
                .manifest
                .publication_groups
                .get(&group_a)
                .unwrap()
                .pending_publication
                .as_ref(),
            Some(&a)
        );
        assert_eq!(
            state
                .manifest
                .publication_groups
                .get(&group_b)
                .unwrap()
                .pending_publication
                .as_ref(),
            None
        );
        assert_eq!(state.group_published_upper(group_a), None);
        assert_eq!(state.group_published_upper(group_b), Some(Epoch(0)));
        assert!(state.group_publications(group_a).is_empty());
        assert_eq!(state.group_publications(group_b), std::slice::from_ref(&b));

        stage(&db_a, &a, 1).await;
        state.publish_cut(&db_a, None, a.clone()).await.unwrap();
        assert_eq!(state.group_published_upper(group_a), Some(Epoch(0)));
        assert_eq!(state.group_publications(group_a), &[a]);
        assert_eq!(state.group_publications(group_b), &[b]);
    }

    #[tokio::test]
    async fn quarantine_is_fenced_idempotent_and_codec_persistent() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let limits = durable_limits();
        let root = Path::from("g2/quarantine-root");
        let group = default_publication_group(scope());
        let descriptor = publication(9, None, 0, 1);
        let sibling = PublicationGroupId([77; 16]);
        let sibling_publication = publication_for_group(sibling, 9, None, 0, 2);
        let input_digest = binding_digest();
        let plan_descriptor = plan_descriptor_bytes();
        let member = view_descriptor(group, &descriptor, input_digest, &plan_descriptor);
        let sibling_member = view_descriptor(
            sibling,
            &sibling_publication,
            input_digest,
            &plan_descriptor,
        );
        let requests = [
            group_request(group, member.clone()),
            group_request(sibling, sibling_member.clone()),
        ];
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            &requests,
        )
        .await
        .unwrap();
        state
            .register_publication_group(group, 9, &[member])
            .await
            .unwrap();
        state
            .register_publication_group(sibling, 9, &[sibling_member])
            .await
            .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        let accepted = input(crate::PkChange::new(
            PrimaryKey::new(RelationId(7), row(1, 9)),
            None,
            Some(row(2, 20)),
        ));
        assert_eq!(
            state.accept(accepted).await.unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );

        let code = QuarantineCode::Overflow;
        let diagnostic_digest = [33; 32];
        assert!(matches!(
            state
                .quarantine_group(group, 8, None, 1, Epoch(0), code, diagnostic_digest)
                .await,
            Err(DurableError::Fenced)
        ));
        assert!(matches!(
            state
                .quarantine_group(
                    group,
                    9,
                    Some(PublicationId([90; 32])),
                    1,
                    Epoch(0),
                    code,
                    diagnostic_digest,
                )
                .await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            state
                .quarantine_group(group, 9, None, 2, Epoch(0), code, diagnostic_digest)
                .await,
            Err(DurableError::Conflict)
        ));
        state
            .quarantine_group(group, 9, None, 1, Epoch(0), code, diagnostic_digest)
            .await
            .unwrap();
        let quarantined = Quarantine {
            failed_epoch: Epoch(0),
            retained_until: Epoch(3),
            code,
            diagnostic_digest,
            replay_state: ReplayState::IncrementalRetained,
        };
        assert_eq!(
            state.group_status(group),
            Some(PublicationGroupStatus::Quarantined(quarantined))
        );
        assert_eq!(state.group_replay_floor(group).unwrap(), Some(Epoch(0)));
        assert_eq!(state.group_replay_floor(sibling).unwrap(), Some(Epoch(0)));
        state
            .quarantine_group(group, 9, None, 1, Epoch(0), code, diagnostic_digest)
            .await
            .unwrap();
        assert!(matches!(
            state
                .quarantine_group(
                    group,
                    9,
                    None,
                    1,
                    Epoch(0),
                    QuarantineCode::Evaluation,
                    diagnostic_digest,
                )
                .await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            state.reserve_group_publication(group, &descriptor).await,
            Err(DurableError::Quarantined)
        ));

        let mut final_input = None;
        for sequence in 16..=18 {
            let key = i64::try_from(sequence).unwrap();
            let mut next_input = input(crate::PkChange::new(
                PrimaryKey::new(RelationId(7), row(1, key)),
                None,
                Some(row(2, key * 2)),
            ));
            next_input.identity.sequence = Sequence(sequence);
            assert_eq!(
                state.accept(next_input.clone()).await.unwrap(),
                Outcome::Accepted {
                    position: Epoch(sequence - 15),
                }
            );
            assert_eq!(
                state.group_replay_floor(group).unwrap(),
                if sequence <= 16 { Some(Epoch(0)) } else { None }
            );
            assert_eq!(state.group_replay_floor(sibling).unwrap(), Some(Epoch(0)));
            if sequence == 18 {
                final_input = Some(next_input);
            }
        }
        assert_eq!(state.input_head(), Epoch(4));
        let expired = Quarantine {
            replay_state: ReplayState::BackfillRequired,
            ..quarantined
        };
        assert_eq!(
            state.group_status(group),
            Some(PublicationGroupStatus::Quarantined(expired))
        );
        assert_eq!(state.group_replay_floor(group).unwrap(), None);

        let next_fence = Fence {
            owner_generation: 10,
            ..fence()
        };
        let (mut successor, replay) = DurableAdmission::open_with_replay_and_groups(
            store,
            root,
            scope(),
            next_fence,
            limits,
            &requests,
        )
        .await
        .unwrap();
        assert_eq!(replay.len(), 4);
        assert_eq!(successor.input_head(), Epoch(4));
        assert_eq!(successor.group_status(group), state.group_status(group));
        assert_eq!(successor.group_replay_floor(group).unwrap(), None);
        assert_eq!(
            successor.group_replay_floor(sibling).unwrap(),
            Some(Epoch(0))
        );
        let retried = successor
            .accept_with_receipt(final_input.ok_or(DurableError::Corrupt).unwrap())
            .await
            .unwrap();
        assert_eq!(retried.outcome, Outcome::Accepted { position: Epoch(3) });
        assert_eq!(successor.input_head(), Epoch(4));
        assert_eq!(successor.group_replay_floor(group).unwrap(), None);
        assert_eq!(successor.group_published_upper(group), None);
        let quarantined_status = successor.group_status(group);
        let quarantined_publications = successor.group_publications(group).to_vec();
        successor
            .record_group_slate_epoch(group, 10, 1)
            .await
            .unwrap();
        assert_eq!(successor.group_slate_epoch(group), Some(1));
        assert_eq!(successor.group_status(group), quarantined_status);
        assert_eq!(
            successor.group_publications(group),
            quarantined_publications
        );
        let bytes = encode_manifest(&successor.manifest, limits.max_manifest_bytes).unwrap();
        let recovered = decode_manifest(&bytes, limits).unwrap();
        assert_eq!(recovered.input_head, Epoch(4));
        assert_eq!(
            recovered.publication_groups.get(&group).unwrap().status,
            PublicationGroupStatus::Quarantined(expired)
        );
        assert_eq!(
            recovered
                .publication_groups
                .get(&group)
                .unwrap()
                .replay_floor,
            None
        );
        assert_eq!(
            recovered
                .publication_groups
                .get(&sibling)
                .unwrap()
                .replay_floor,
            Some(Epoch(0))
        );
    }

    #[tokio::test]
    async fn quarantine_requires_backfill_when_the_hard_cap_cannot_reach_its_quota() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut limits = durable_limits();
        limits.max_input_segments = 4;
        limits.max_quarantine_retained_segments = 3;
        let root = Path::from("g2/quarantine-cap-root");
        let group = default_publication_group(scope());
        let sibling = PublicationGroupId([78; 16]);
        let proposal = publication(9, None, 0, 1);
        let sibling_proposal = publication_for_group(sibling, 9, None, 0, 2);
        let input_digest = binding_digest();
        let plan_descriptor = plan_descriptor_bytes();
        let member = view_descriptor(group, &proposal, input_digest, &plan_descriptor);
        let sibling_member =
            view_descriptor(sibling, &sibling_proposal, input_digest, &plan_descriptor);
        let requests = [
            group_request(group, member.clone()),
            group_request(sibling, sibling_member.clone()),
        ];
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            &requests,
        )
        .await
        .unwrap();
        state
            .register_publication_group(group, 9, &[member])
            .await
            .unwrap();
        state
            .register_publication_group(sibling, 9, &[sibling_member])
            .await
            .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();

        for sequence in 16..=18 {
            let mut next_input = input(crate::PkChange::new(
                PrimaryKey::new(RelationId(7), row(1, i64::try_from(sequence).unwrap())),
                None,
                Some(row(2, i64::try_from(sequence * 2).unwrap())),
            ));
            next_input.identity.sequence = Sequence(sequence);
            assert_eq!(
                state.accept(next_input).await.unwrap(),
                Outcome::Accepted {
                    position: Epoch(sequence - 16),
                }
            );
        }
        assert_eq!(state.input_head(), Epoch(3));
        assert_eq!(state.manifest.segments.len(), 3);

        state
            .quarantine_group(
                group,
                9,
                None,
                1,
                Epoch(2),
                QuarantineCode::Overflow,
                [34; 32],
            )
            .await
            .unwrap();
        let quarantine = Quarantine {
            failed_epoch: Epoch(2),
            retained_until: Epoch(5),
            code: QuarantineCode::Overflow,
            diagnostic_digest: [34; 32],
            replay_state: ReplayState::BackfillRequired,
        };
        assert_eq!(
            state.group_status(group),
            Some(PublicationGroupStatus::Quarantined(quarantine))
        );
        assert_eq!(state.group_replay_floor(group).unwrap(), None);
        assert_eq!(state.group_replay_floor(sibling).unwrap(), Some(Epoch(0)));

        let mut final_input = input(crate::PkChange::new(
            PrimaryKey::new(RelationId(7), row(1, 99)),
            None,
            Some(row(2, 198)),
        ));
        final_input.identity.sequence = Sequence(19);
        assert_eq!(
            state.accept(final_input).await.unwrap(),
            Outcome::Accepted { position: Epoch(3) }
        );
        assert_eq!(state.group_replay_floor(group).unwrap(), None);
        assert_eq!(state.input_head(), Epoch(4));

        let (reopened, replay) = DurableAdmission::open_with_replay_and_groups(
            store,
            root,
            scope(),
            Fence {
                owner_generation: 10,
                ..fence()
            },
            limits,
            &requests,
        )
        .await
        .unwrap();
        assert_eq!(replay.len(), 4);
        assert_eq!(
            reopened.group_status(group),
            Some(PublicationGroupStatus::Quarantined(quarantine))
        );
        assert_eq!(reopened.group_replay_floor(group).unwrap(), None);
        assert_eq!(
            reopened.group_replay_floor(sibling).unwrap(),
            Some(Epoch(0))
        );
    }

    #[tokio::test]
    async fn quarantine_keeps_a_partially_consumed_quota_when_remaining_capacity_suffices() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut limits = durable_limits();
        limits.max_input_segments = 9;
        limits.max_quarantine_retained_segments = 4;
        let root = Path::from("g2/quarantine-partial-quota-root");
        let group = default_publication_group(scope());
        let proposal = publication(9, None, 0, 1);
        let member = view_descriptor(group, &proposal, binding_digest(), &plan_descriptor_bytes());
        let requests = [group_request(group, member.clone())];
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store,
            root,
            scope(),
            fence(),
            limits,
            &requests,
        )
        .await
        .unwrap();
        state
            .register_publication_group(group, 9, &[member])
            .await
            .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        for sequence in 16..24 {
            let mut next_input = input(crate::PkChange::new(
                PrimaryKey::new(RelationId(7), row(1, i64::try_from(sequence).unwrap())),
                None,
                Some(row(2, i64::try_from(sequence * 2).unwrap())),
            ));
            next_input.identity.sequence = Sequence(sequence);
            assert_eq!(
                state.accept(next_input).await.unwrap(),
                Outcome::Accepted {
                    position: Epoch(sequence - 16),
                }
            );
        }
        assert_eq!(state.input_head(), Epoch(8));
        state
            .quarantine_group(
                group,
                9,
                None,
                1,
                Epoch(5),
                QuarantineCode::Overflow,
                [35; 32],
            )
            .await
            .unwrap();
        let retained = Quarantine {
            failed_epoch: Epoch(5),
            retained_until: Epoch(9),
            code: QuarantineCode::Overflow,
            diagnostic_digest: [35; 32],
            replay_state: ReplayState::IncrementalRetained,
        };
        assert_eq!(
            state.group_status(group),
            Some(PublicationGroupStatus::Quarantined(retained))
        );
        assert_eq!(state.group_replay_floor(group).unwrap(), Some(Epoch(0)));

        for (sequence, expected_state) in [(24, ReplayState::BackfillRequired)] {
            let mut next_input = input(crate::PkChange::new(
                PrimaryKey::new(RelationId(7), row(1, i64::try_from(sequence).unwrap())),
                None,
                Some(row(2, i64::try_from(sequence * 2).unwrap())),
            ));
            next_input.identity.sequence = Sequence(sequence);
            state.accept(next_input).await.unwrap();
            let Some(PublicationGroupStatus::Quarantined(quarantine)) = state.group_status(group)
            else {
                panic!("accepted quarantine should remain durable")
            };
            assert_eq!(quarantine.replay_state, expected_state);
        }
        assert_eq!(state.input_head(), Epoch(9));
        assert_eq!(state.group_replay_floor(group).unwrap(), None);
    }

    #[test]
    fn group_status_codec_rejects_unknown_tags_and_codes() {
        for bytes in [
            {
                let mut encoder = Encoder::new(64);
                encoder.raw(b"TEST").unwrap();
                encoder.u16(1).unwrap();
                encoder.u8(2).unwrap();
                encoder.sealed().unwrap()
            },
            {
                let mut encoder = Encoder::new(64);
                encoder.raw(b"TEST").unwrap();
                encoder.u16(1).unwrap();
                encoder.u8(1).unwrap();
                encoder.u64(0).unwrap();
                encoder.u8(255).unwrap();
                encoder.sealed().unwrap()
            },
        ] {
            let mut decoder = Decoder::new(&bytes, 64, b"TEST").unwrap();
            assert!(matches!(
                decode_group_status(
                    &mut decoder,
                    MANIFEST_FORMAT_WITH_GROUP_INPUT_BINDING,
                    durable_limits(),
                ),
                Err(DurableError::Corrupt)
            ));
        }
    }

    #[tokio::test]
    async fn publication_group_count_is_bounded() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut limits = durable_limits();
        limits.max_publication_groups = 1;
        let root = Path::from("g2/group-limit");
        let group = PublicationGroupId([7; 16]);
        let publication = publication_for_group(group, 9, None, 0, 1);
        let member = view_descriptor(
            group,
            &publication,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        let request = group_request(group, member.clone());
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            std::slice::from_ref(&request),
        )
        .await
        .unwrap();
        state
            .register_publication_group(group, 9, std::slice::from_ref(&member))
            .await
            .unwrap();
        let second_group = PublicationGroupId([8; 16]);
        let second_publication = publication_for_group(second_group, 9, None, 0, 1);
        let second_member = view_descriptor(
            second_group,
            &second_publication,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        let second_request = group_request(second_group, second_member.clone());
        assert!(matches!(
            DurableAdmission::open_with_replay_and_groups(
                store.clone(),
                root.clone(),
                scope(),
                Fence {
                    owner_generation: 10,
                    ..fence()
                },
                limits,
                &[request.clone(), second_request.clone()],
            )
            .await,
            Err(DurableError::ResourceLimit)
        ));
        assert_eq!(state.fence().owner_generation, 9);
        state
            .drop_publication_group(group, 9, fence().catalog_revision, None)
            .await
            .unwrap();
        let dropped_revision = state.manifest.revision;
        assert!(matches!(
            DurableAdmission::open_with_replay_and_groups(
                store.clone(),
                root.clone(),
                scope(),
                Fence {
                    owner_generation: 10,
                    ..fence()
                },
                limits,
                std::slice::from_ref(&second_request),
            )
            .await,
            Err(DurableError::ResourceLimit)
        ));
        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.revision, dropped_revision);
        assert_eq!(persisted.fence.owner_generation, 9);
        assert!(!persisted.publication_groups.contains_key(&second_group));
        assert_eq!(
            persisted
                .publication_groups
                .get(&group)
                .map(|group| group.status),
            Some(PublicationGroupStatus::Dropped {
                previous_quarantine: None,
            })
        );
        assert!(matches!(
            state
                .register_publication_group(second_group, 9, &[second_member])
                .await,
            Err(DurableError::ResourceLimit)
        ));
        assert_eq!(state.group_status(second_group), None);
    }

    #[tokio::test]
    async fn grouped_open_rejects_incompatible_catalog_before_owner_fencing() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let limits = durable_limits();
        let root = Path::from("g2/group-preflight");
        let group = PublicationGroupId([8; 16]);
        let publication = publication_for_group(group, 9, None, 0, 1);
        let member = view_descriptor(
            group,
            &publication,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        let request = group_request(group, member.clone());
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            std::slice::from_ref(&request),
        )
        .await
        .unwrap();
        state
            .register_publication_group(group, 9, std::slice::from_ref(&member))
            .await
            .unwrap();
        let incompatible = PublicationGroupRequest {
            group_id: group,
            members: vec![PublicationViewDescriptor {
                plan_digest: [99; 32],
                ..member
            }],
            catalog_bindings: Vec::new(),
        };
        assert!(matches!(
            DurableAdmission::open_with_replay_and_groups(
                store.clone(),
                root.clone(),
                scope(),
                Fence {
                    owner_generation: 10,
                    ..fence()
                },
                limits,
                &[incompatible],
            )
            .await,
            Err(DurableError::IncompatiblePlan)
        ));
        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.fence.owner_generation, 9);
    }

    #[tokio::test]
    async fn grouped_open_rejects_unbound_legacy_group_before_owner_fencing() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let limits = durable_limits();
        let root = Path::from("g2/group-unbound-legacy-input");
        let (mut legacy, _) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            None,
        )
        .await
        .unwrap();
        legacy
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        let transaction = input(crate::PkChange::new(
            PrimaryKey::new(schema().relation, row(1, 1)),
            None,
            Some(row(2, 10)),
        ));
        assert_eq!(
            legacy.accept(transaction).await.unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        let default = default_publication_group(scope());
        let initial_publication = publication(9, None, 0, 1);
        let mut descriptor =
            descriptor_from_publication(fence().catalog_revision, default, &initial_publication);
        descriptor
            .members
            .get_mut(&ViewId(default.0))
            .unwrap()
            .plan_digest = None;
        let mut manifest = legacy.manifest.clone();
        manifest
            .publication_groups
            .get_mut(&default)
            .unwrap()
            .descriptor = Some(descriptor);
        legacy.persist_metadata(manifest).await.unwrap();

        let member = view_descriptor(
            default,
            &initial_publication,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        assert!(matches!(
            DurableAdmission::open_with_replay_and_groups(
                store.clone(),
                root.clone(),
                scope(),
                Fence {
                    owner_generation: 10,
                    ..fence()
                },
                limits,
                &[group_request(default, member)],
            )
            .await,
            Err(DurableError::IncompatiblePlan)
        ));
        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.fence.owner_generation, 9);
        assert!(persisted.plan_descriptor.is_none());
        let mut manifest = legacy.manifest.clone();
        manifest
            .publication_groups
            .get_mut(&default)
            .unwrap()
            .descriptor = None;
        legacy.persist_metadata(manifest).await.unwrap();
        drop(legacy);

        let (mut owner, replay) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            Fence {
                owner_generation: 10,
                ..fence()
            },
            limits,
            None,
        )
        .await
        .unwrap();
        assert_eq!(replay.len(), 1);
        let pending = publication(10, None, 0, 2);
        owner.reserve_publication(&pending).await.unwrap();
        rewrite_as_v3_manifest(&owner).await;
        drop(owner);

        let pending_member = view_descriptor(
            default,
            &pending,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        let incompatible = PublicationViewDescriptor {
            plan_digest: [99; 32],
            ..pending_member.clone()
        };
        assert!(matches!(
            DurableAdmission::open_with_replay_and_groups(
                store.clone(),
                root.clone(),
                scope(),
                Fence {
                    owner_generation: 11,
                    ..fence()
                },
                limits,
                &[group_request(default, incompatible)],
            )
            .await,
            Err(DurableError::IncompatiblePlan)
        ));
        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.fence.owner_generation, 10);
        assert!(persisted.plan_descriptor.is_none());

        let (mut recovered, replay) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            Fence {
                owner_generation: 11,
                ..fence()
            },
            limits,
            &[group_request(default, pending_member.clone())],
        )
        .await
        .unwrap();
        assert_eq!(replay.len(), 1);
        assert_eq!(recovered.fence().owner_generation, 11);
        recovered
            .bind_plan_descriptor(
                pending_member.plan_descriptor,
                8192,
                pending_member.plan_revision,
                pending_member.plan_digest,
            )
            .await
            .unwrap();
        drop(recovered);

        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.fence.owner_generation, 11);
    }

    #[tokio::test]
    async fn v5_digest_only_plan_rejects_mismatched_legacy_binding() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let limits = durable_limits();
        let root = Path::from("g2/v5-digest-only-plan");
        let (mut state, _) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            None,
        )
        .await
        .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        state
            .accept(input(crate::PkChange::new(
                PrimaryKey::new(schema().relation, row(1, 9)),
                None,
                Some(row(2, 20)),
            )))
            .await
            .unwrap();

        let default = default_publication_group(scope());
        let publication = publication(9, None, 0, 1);
        let mut manifest = state.manifest.clone();
        manifest
            .publication_groups
            .get_mut(&default)
            .unwrap()
            .descriptor = Some(descriptor_from_publication(
            fence().catalog_revision,
            default,
            &publication,
        ));
        state.persist_metadata(manifest).await.unwrap();
        rewrite_as_v5_manifest(&state).await;
        drop(state);

        let (mut reopened, accepted) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            Fence {
                owner_generation: 10,
                ..fence()
            },
            limits,
            None,
        )
        .await
        .unwrap();
        assert_eq!(accepted.len(), 1);
        assert!(matches!(
            reopened
                .bind_plan_descriptor(
                    plan_descriptor_bytes(),
                    8192,
                    publication.plan_revision,
                    [99; 32],
                )
                .await,
            Err(DurableError::IncompatiblePlan)
        ));
        drop(reopened);

        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.fence.owner_generation, 10);
        assert!(persisted.plan_descriptor.is_none());
    }

    #[test]
    fn legacy_group_binding_requires_every_accepted_input_schema_to_match() {
        let default = default_publication_group(scope());
        let publication = publication(9, None, 0, 1);
        let mut manifest = empty_manifest(scope(), fence());
        manifest
            .publication_groups
            .get_mut(&default)
            .unwrap()
            .descriptor = Some(GroupDescriptor {
            catalog_revision: fence().catalog_revision,
            members: BTreeMap::from([(
                ViewId(default.0),
                RecoveredPublicationViewDescriptor {
                    view_id: ViewId(default.0),
                    plan_revision: Some(1),
                    plan_digest: Some(publication.plan_digest),
                    schema_revision: Some(1),
                    schema_digest: Some(publication.schema_digest),
                    input_schema_digest: None,
                    plan_descriptor: None,
                },
            )]),
        });
        let accepted = [AcceptedInput {
            position: Epoch(0),
            digest: PayloadDigest([22; 32]),
            input: input(crate::PkChange::new(
                PrimaryKey::new(RelationId(7), row(1, 9)),
                None,
                Some(row(2, 20)),
            )),
        }];
        let member = view_descriptor(
            default,
            &publication,
            binding_digest(),
            &plan_descriptor_bytes(),
        );
        let request = [group_request(default, member.clone())];
        validate_requested_groups(
            &manifest,
            scope(),
            fence(),
            durable_limits(),
            &request,
            &accepted,
        )
        .unwrap();
        let incompatible = [group_request(
            default,
            PublicationViewDescriptor {
                input_schema_digest: [99; 32],
                ..member
            },
        )];
        assert!(matches!(
            validate_requested_groups(
                &manifest,
                scope(),
                fence(),
                durable_limits(),
                &incompatible,
                &accepted,
            ),
            Err(DurableError::IncompatiblePlan)
        ));
    }

    #[tokio::test]
    async fn grouped_open_checks_accepted_schema_binding_before_fencing() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let limits = durable_limits();
        let root = Path::from("g2/input-binding");
        let (mut state, _) = DurableAdmission::open_with_replay_and_groups(
            store.clone(),
            root.clone(),
            scope(),
            fence(),
            limits,
            &[],
        )
        .await
        .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        state
            .accept(input(crate::PkChange::new(
                PrimaryKey::new(RelationId(7), row(1, 9)),
                None,
                Some(row(2, 20)),
            )))
            .await
            .unwrap();

        let group = default_publication_group(scope());
        let publication = publication(9, None, 0, 1);
        let input_digest = binding_digest();
        let member = view_descriptor(group, &publication, input_digest, &plan_descriptor_bytes());
        let wrong_member = PublicationViewDescriptor {
            input_schema_digest: [99; 32],
            ..member.clone()
        };
        let next_fence = Fence {
            owner_generation: 10,
            ..fence()
        };
        assert!(matches!(
            DurableAdmission::open_with_replay_and_groups(
                store.clone(),
                root.clone(),
                scope(),
                next_fence,
                limits,
                &[group_request(group, wrong_member)],
            )
            .await,
            Err(DurableError::IncompatiblePlan)
        ));
        assert_eq!(
            DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
                .await
                .unwrap()
                .unwrap()
                .fence
                .owner_generation,
            9
        );

        let (mut reopened, accepted) = DurableAdmission::open_with_replay_and_groups(
            store,
            root,
            scope(),
            next_fence,
            limits,
            &[group_request(group, member.clone())],
        )
        .await
        .unwrap();
        assert_eq!(accepted.len(), 1);
        reopened
            .bind_plan_descriptor(
                member.plan_descriptor.clone(),
                8192,
                member.plan_revision,
                member.plan_digest,
            )
            .await
            .unwrap();
        reopened
            .register_publication_group(group, 10, &[member])
            .await
            .unwrap();
        assert_eq!(
            reopened
                .manifest
                .publication_groups
                .get(&group)
                .unwrap()
                .descriptor
                .as_ref()
                .unwrap()
                .members[&ViewId(group.0)]
                .input_schema_digest,
            Some(input_digest)
        );
    }

    #[test]
    fn input_schema_digest_uses_canonical_bounded_payload_encoding() {
        let first = schema();
        let mut second = schema();
        second.relation = RelationId(8);
        assert_eq!(
            input_schema_digest(&[first.clone(), second.clone()], 8192).unwrap(),
            input_schema_digest(&[second, first], 8192).unwrap()
        );
        assert!(matches!(
            input_schema_digest(&[schema()], 64),
            Err(DurableError::ResourceLimit)
        ));
    }

    fn restage_for_owner(
        mut publication: Publication,
        owner_generation: u64,
        staging_owner_generation: u64,
        snapshot_key: String,
    ) -> Publication {
        publication.owner_generation = owner_generation;
        publication.staging_owner_generation = staging_owner_generation;
        publication.snapshot_key = snapshot_key;
        publication.id = publication_id(
            scope(),
            publication.owner_generation,
            publication.upper,
            publication.parent,
            publication.plan_digest,
            publication.schema_digest,
            publication.snapshot_digest,
        );
        publication
    }

    async fn stage(db: &Db, publication: &Publication, id: u8) {
        let mut batch = WriteBatch::new();
        batch.put(
            publication.snapshot_key.as_str(),
            snapshot_bytes(id).as_slice(),
        );
        db.write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn accepted_replay_and_publication_receipts_share_one_bounded_root() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let db = Db::builder("g2/slate", store.clone())
            .build()
            .await
            .unwrap();
        let root = Path::from("g2/root");
        let limits = durable_limits();
        let mut state =
            DurableAdmission::open(store.clone(), root.clone(), scope(), fence(), limits)
                .await
                .unwrap();
        state
            .register_generation(ClientId(42), ClientGeneration(8))
            .await
            .unwrap();
        let accepted = input(crate::PkChange::new(
            PrimaryKey::new(RelationId(7), row(1, 99)),
            None,
            Some(row(2, 123)),
        ));
        assert_eq!(
            state.accept(accepted.clone()).await.unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        assert_eq!(
            state
                .accepted_input_for_identity(accepted.identity)
                .await
                .unwrap(),
            Some(accepted.clone())
        );

        let mut rejected = input(crate::PkChange::new(
            PrimaryKey::new(RelationId(7), row(1, 99)),
            Some(row(2, 122)),
            Some(row(2, 124)),
        ));
        rejected.identity.sequence = Sequence(16);
        assert!(matches!(
            state.accept(rejected).await.unwrap(),
            Outcome::Rejected {
                reason: Rejection::StalePreimage,
                ..
            }
        ));

        assert!(matches!(
            DurableAdmission::open(store.clone(), root.clone(), scope(), fence(), limits,).await,
            Err(DurableError::Fenced)
        ));
        let (mut recovered, replay) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope(),
            Fence {
                owner_generation: 10,
                ..fence()
            },
            limits,
            None,
        )
        .await
        .unwrap();
        assert_eq!(recovered.input_head(), Epoch(1));
        let mut stale_input = input(crate::PkChange::new(
            PrimaryKey::new(RelationId(7), row(1, 100)),
            None,
            Some(row(2, 124)),
        ));
        stale_input.identity.sequence = Sequence(17);
        assert!(matches!(
            state.accept(stale_input.clone()).await,
            Err(DurableError::Fenced)
        ));
        assert_eq!(
            recovered.lookup_receipt(stale_input.identity).unwrap(),
            None
        );
        assert_eq!(recovered.input_head(), Epoch(1));
        let persisted = DurableAdmission::load_manifest_only(&store, &root, scope(), limits)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.fence.owner_generation, 10);
        assert_eq!(persisted.input_head, Epoch(1));
        assert_eq!(persisted.segments.len(), 1);
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].position, Epoch(0));
        assert_eq!(
            recovered
                .accepted_input_for_identity(accepted.identity)
                .await
                .unwrap(),
            Some(accepted.clone())
        );
        assert_eq!(replay[0].input.changes[0].after, Some(row(2, 123)));
        assert_eq!(
            recovered.image(&replay[0].input.changes[0].key),
            Some(&row(2, 123))
        );

        let proposal = publication(10, None, 0, 1);
        let (stage_key, stage_owner) = recovered.reserve_publication(&proposal).await.unwrap();
        assert_eq!(stage_owner, 10);
        assert_eq!(stage_key, proposal.snapshot_key);
        let (mut recovered, _) = DurableAdmission::open_with_replay(
            store.clone(),
            Path::from("g2/root"),
            scope(),
            Fence {
                owner_generation: 11,
                ..fence()
            },
            limits,
            None,
        )
        .await
        .unwrap();
        let next_proposal = publication(11, None, 0, 1);
        let (reused_key, reused_owner) =
            recovered.reserve_publication(&next_proposal).await.unwrap();
        assert_eq!(reused_key, stage_key);
        assert_eq!(reused_owner, stage_owner);
        let first = restage_for_owner(next_proposal, 11, reused_owner, reused_key);
        assert!(matches!(
            recovered.publish_cut(&db, None, first.clone()).await,
            Err(DurableError::Corrupt)
        ));
        assert!(recovered.publications().is_empty());
        stage(&db, &first, 2).await;
        assert!(matches!(
            recovered.publish_cut(&db, None, first.clone()).await,
            Err(DurableError::Corrupt)
        ));
        stage(&db, &first, 1).await;
        let mut malformed_id = first.clone();
        malformed_id.id = PublicationId([99; 32]);
        assert!(
            recovered
                .publish_cut(&db, None, malformed_id)
                .await
                .is_err()
        );
        let mut malformed_key = first.clone();
        malformed_key.snapshot_key.push_str("/wrong");
        assert!(
            recovered
                .publish_cut(&db, None, malformed_key)
                .await
                .is_err()
        );
        let mut malformed_revision = first.clone();
        malformed_revision.plan_revision = 2;
        assert!(
            recovered
                .publish_cut(&db, None, malformed_revision)
                .await
                .is_err()
        );
        assert!(recovered.publications().is_empty());
        recovered
            .publish_cut(&db, None, first.clone())
            .await
            .unwrap();
        let second_proposal = publication(11, Some(first.id), 1, 2);
        let (second_key, second_owner) = recovered
            .reserve_publication(&second_proposal)
            .await
            .unwrap();
        let second = restage_for_owner(second_proposal, 11, second_owner, second_key);
        stage(&db, &second, 2).await;
        recovered
            .publish_cut(&db, Some(first.id), second.clone())
            .await
            .unwrap();
        let revision = recovered.revision();
        assert_eq!(
            recovered
                .publish_cut(&db, Some(first.id), second.clone())
                .await
                .unwrap(),
            second
        );
        assert_eq!(recovered.revision(), revision);
        assert_eq!(recovered.published_upper(), Some(Epoch(1)));
        assert_eq!(recovered.publications(), &[first.clone(), second.clone()]);
        assert!(matches!(
            recovered
                .publish_cut(&db, None, publication(11, None, 2, 3))
                .await,
            Err(DurableError::Conflict)
        ));

        recovered
            .advance_fence(Fence {
                owner_generation: 11,
                ..fence()
            })
            .await
            .unwrap();
        assert_eq!(
            recovered.check_replay(&accepted).unwrap().unwrap().outcome,
            Outcome::Accepted { position: Epoch(0) }
        );
        assert_eq!(
            recovered
                .publish_cut(&db, Some(first.id), second.clone())
                .await
                .unwrap(),
            second
        );
    }

    #[test]
    fn versioned_payload_and_segment_reject_truncation_scope_and_schema_corruption() {
        let input = input(crate::PkChange::new(
            PrimaryKey::new(RelationId(7), row(1, 1)),
            None,
            Some(row(2, 2)),
        ));
        let payload = encode_payload(&input, 4096).unwrap();
        let (schemas, changes, source) = decode_payload(&payload, 4096).unwrap();
        assert_eq!(schemas, input.schemas);
        assert_eq!(changes, input.changes);
        assert_eq!(source, None);
        assert_eq!(
            u16::from_le_bytes(payload[4..6].try_into().unwrap()),
            FORMAT_VERSION
        );
        assert!(decode_payload(&payload[..payload.len() - 1], 4096).is_err());

        let scope = Scope {
            run: [1; 16],
            tenant: [2; 16],
            database: [3; 16],
            domain: [4; 16],
            stream: [5; 16],
        };
        let digest = PayloadDigest(Sha256::digest(&payload).into());
        let segment = encode_segment(
            scope,
            input.fence,
            input.identity,
            Epoch(0),
            digest,
            &payload,
            4096,
        )
        .unwrap();
        assert!(decode_segment(&segment[..segment.len() - 1], scope, 4096).is_err());
        let mut wrong_scope = scope;
        wrong_scope.stream = [6; 16];
        assert!(matches!(
            decode_segment(&segment, wrong_scope, 4096),
            Err(DurableError::WrongScope)
        ));

        let mut wrong_schema = input.clone();
        wrong_schema.schemas[0].image = Schema::new(vec![Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: false,
        }])
        .unwrap();
        assert!(matches!(
            decode_payload(&encode_payload(&wrong_schema, 4096).unwrap(), 4096),
            Err(DurableError::Corrupt)
        ));
        assert_ne!(
            Sha256::digest(&payload).as_slice(),
            Sha256::digest(encode_payload(&wrong_schema, 4096).unwrap()).as_slice()
        );
    }

    #[test]
    fn payload_round_trips_all_supported_value_representations() {
        let key = Schema::new(vec![Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let image = Schema::new(vec![
            Field {
                id: FieldId(2),
                name: "nullable".into(),
                data_type: LogicalType::BigInt,
                nullable: true,
            },
            Field {
                id: FieldId(3),
                name: "boolean".into(),
                data_type: LogicalType::Boolean,
                nullable: false,
            },
            Field {
                id: FieldId(4),
                name: "smallint".into(),
                data_type: LogicalType::SmallInt,
                nullable: false,
            },
            Field {
                id: FieldId(5),
                name: "integer".into(),
                data_type: LogicalType::Integer,
                nullable: false,
            },
            Field {
                id: FieldId(6),
                name: "bigint".into(),
                data_type: LogicalType::BigInt,
                nullable: false,
            },
            Field {
                id: FieldId(7),
                name: "numeric_small".into(),
                data_type: LogicalType::Numeric,
                nullable: false,
            },
            Field {
                id: FieldId(8),
                name: "numeric_wide".into(),
                data_type: LogicalType::Numeric,
                nullable: false,
            },
            Field {
                id: FieldId(9),
                name: "decimal".into(),
                data_type: LogicalType::Decimal(DecimalType::new(18, -2).unwrap()),
                nullable: false,
            },
            Field {
                id: FieldId(10),
                name: "text".into(),
                data_type: LogicalType::BinaryUtf8V1,
                nullable: false,
            },
        ])
        .unwrap();
        let wide = ScaledNumeric::try_from_limbs(&[999_999_999; 10], true, 7).unwrap();
        let image_row = Row::new(
            &image,
            vec![
                Value::Null,
                Value::Boolean(true),
                Value::SmallInt(-7),
                Value::Integer(123_456),
                Value::BigInt(i64::MIN),
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(-1234), -3).unwrap()),
                Value::Numeric(wide),
                Value::Decimal(Decimal::new(DecimalType::new(18, -2).unwrap(), -12_345).unwrap()),
                Value::Text("canonical utf8".into()),
            ],
        )
        .unwrap();
        let input = InputTransaction {
            identity: InputIdentity {
                client: ClientId(42),
                generation: ClientGeneration(8),
                sequence: Sequence(16),
            },
            fence: Fence {
                owner_generation: 9,
                catalog_revision: 10,
                authorization_revision: 11,
            },
            schemas: vec![RelationSchema {
                relation: RelationId(8),
                version: 4,
                key,
                image,
            }],
            source_transaction: None,
            changes: vec![crate::PkChange::new(
                PrimaryKey::new(RelationId(8), row(1, 9)),
                None,
                Some(image_row),
            )],
        };
        let payload = encode_payload(&input, 4096).unwrap();
        let (schemas, changes, source) = decode_payload(&payload, 4096).unwrap();
        assert_eq!(schemas, input.schemas);
        assert_eq!(changes, input.changes);
        assert_eq!(source, None);
        assert!(validate_input(&input).is_ok());
    }

    #[test]
    fn result_snapshot_is_typed_bounded_and_canonical() {
        let schema = schema().image;
        let rows = vec![(row(2, 123), 2)];
        let encoded = encode_result_snapshot(&schema, &rows, 4096).unwrap();
        assert_eq!(decode_result_snapshot(&encoded, 4096).unwrap().rows, rows);
        assert!(matches!(
            encode_result_snapshot(&schema, &[(row(2, 123), 0)], 4096),
            Err(DurableError::Corrupt)
        ));
        let mut corrupt = encoded;
        corrupt[7] ^= 1;
        assert!(decode_result_snapshot(&corrupt, 4096).is_err());
    }

    #[test]
    fn grouped_result_records_are_member_bounded_and_canonical() {
        let result_schema = schema().image;
        let group = ResultRecord::Group(ResultGroupRecord {
            members: vec![
                (
                    ViewId([1; 16]),
                    ResultRecord::Snapshot(ResultSnapshot {
                        schema: result_schema.clone(),
                        rows: vec![(row(2, 1), 1)],
                    }),
                ),
                (
                    ViewId([2; 16]),
                    ResultRecord::Delta(ResultDelta {
                        schema: result_schema,
                        rows: vec![(row(2, 2), -1)],
                    }),
                ),
            ],
        });
        let encoded = encode_result_record(&group, 4096, 2).unwrap();
        assert_eq!(decode_result_record(&encoded, 4096, 2).unwrap(), group);
        assert!(matches!(
            decode_result_record(&encoded, 4096, 1),
            Err(DurableError::ResourceLimit)
        ));
        assert!(matches!(
            encode_result_record(&group, 4096, 1),
            Err(DurableError::ResourceLimit)
        ));

        let duplicate = ResultRecord::Group(ResultGroupRecord {
            members: vec![
                (
                    ViewId([1; 16]),
                    ResultRecord::Snapshot(ResultSnapshot {
                        schema: schema().image,
                        rows: Vec::new(),
                    }),
                ),
                (
                    ViewId([1; 16]),
                    ResultRecord::Snapshot(ResultSnapshot {
                        schema: schema().image,
                        rows: Vec::new(),
                    }),
                ),
            ],
        });
        assert!(matches!(
            encode_result_record(&duplicate, 4096, 2),
            Err(DurableError::Corrupt)
        ));
    }

    #[test]
    fn v7_group_descriptor_round_trips_sorted_members_and_rejects_bad_order() {
        let group_id = PublicationGroupId([44; 16]);
        let members = vec![
            PublicationViewDescriptor {
                view_id: ViewId([1; 16]),
                plan_revision: 3,
                plan_digest: [11; 32],
                schema_revision: 5,
                schema_digest: [21; 32],
                input_schema_digest: binding_digest(),
                plan_descriptor: b"plan-one".to_vec(),
            },
            PublicationViewDescriptor {
                view_id: ViewId([2; 16]),
                plan_revision: 4,
                plan_digest: [12; 32],
                schema_revision: 6,
                schema_digest: [22; 32],
                input_schema_digest: binding_digest(),
                plan_descriptor: b"plan-two".to_vec(),
            },
        ];
        assert!(requested_member_map(&members, durable_limits()).is_ok());
        assert!(matches!(
            requested_member_map(&[members[1].clone(), members[0].clone()], durable_limits()),
            Err(DurableError::Corrupt)
        ));
        assert!(matches!(
            requested_member_map(&[members[0].clone(), members[0].clone()], durable_limits()),
            Err(DurableError::Corrupt)
        ));
        assert_ne!(
            publication_group_plan_digest(&members),
            publication_group_plan_digest(&[members[0].clone()])
        );

        let mut manifest = empty_manifest(scope(), fence());
        manifest.publication_groups.insert(
            group_id,
            PublicationGroup {
                descriptor: Some(GroupDescriptor {
                    catalog_revision: fence().catalog_revision,
                    members: recovered_members_from_request(&members).unwrap(),
                }),
                slate_epoch: 0,
                replay_floor: Some(Epoch(0)),
                pending_publication: None,
                publications: Vec::new(),
                status: PublicationGroupStatus::Active,
            },
        );
        let encoded = encode_manifest(&manifest, durable_limits().max_manifest_bytes).unwrap();
        let decoded = decode_manifest(&encoded, durable_limits()).unwrap();
        let persisted = &decoded.publication_groups[&group_id]
            .descriptor
            .as_ref()
            .unwrap()
            .members;
        assert_eq!(persisted.len(), 2);
        assert_eq!(
            persisted[&ViewId([1; 16])].plan_descriptor,
            Some(b"plan-one".to_vec())
        );
        assert_eq!(
            persisted[&ViewId([2; 16])].plan_descriptor,
            Some(b"plan-two".to_vec())
        );
    }

    #[test]
    fn result_delta_is_signed_canonical_and_snapshot_compatible() {
        let schema = schema().image;
        let rows = vec![(row(2, 1), -1), (row(2, 2), 3)];
        let encoded = encode_result_delta(&schema, &rows, 4096).unwrap();
        assert_eq!(decode_result_delta(&encoded, 4096).unwrap().rows, rows);
        assert!(matches!(
            decode_result_record(&encoded, 4096, durable_limits().max_group_members).unwrap(),
            ResultRecord::Delta(_)
        ));
        let snapshot = encode_result_snapshot(&schema, &[(row(2, 2), 1)], 4096).unwrap();
        assert!(matches!(
            decode_result_record(&snapshot, 4096, durable_limits().max_group_members).unwrap(),
            ResultRecord::Snapshot(_)
        ));
        assert!(matches!(
            encode_result_delta(&schema, &[(row(2, 1), 0)], 4096),
            Err(DurableError::Corrupt)
        ));
        assert!(matches!(
            encode_result_delta(&schema, &[(row(2, 2), 1), (row(2, 1), -1)], 4096),
            Err(DurableError::Corrupt)
        ));
        let mut corrupt = encoded;
        corrupt[7] ^= 1;
        assert!(decode_result_delta(&corrupt, 4096).is_err());
    }

    #[tokio::test]
    async fn pending_stage_key_is_reused_across_repeated_owner_takeovers() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("g2/pending-stage");
        let limits = durable_limits();
        let proposal = publication(9, None, 0, 1);
        let mut state =
            DurableAdmission::open(store.clone(), root.clone(), scope(), fence(), limits)
                .await
                .unwrap();
        let (key, owner) = state.reserve_publication(&proposal).await.unwrap();
        assert_eq!(owner, 9);

        for generation in 10..=14 {
            let (mut next, _) = DurableAdmission::open_with_replay(
                store.clone(),
                root.clone(),
                scope(),
                Fence {
                    owner_generation: generation,
                    ..fence()
                },
                limits,
                None,
            )
            .await
            .unwrap();
            let candidate = publication(generation, None, 0, 1);
            let (reused_key, reused_owner) = next.reserve_publication(&candidate).await.unwrap();
            assert_eq!(reused_key, key);
            assert_eq!(reused_owner, owner);
        }
    }
}
