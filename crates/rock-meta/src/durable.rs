use crate::{
    Admission, ClientGeneration, ClientId, Error as AdmissionError, Outcome, PayloadDigest,
    PrepareResult, PrimaryKey, Rejection, RequestId, Sequence, Transaction, transaction_bytes,
};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use sha2::{Digest, Sha256};
use slatedb::Db;
use std::{collections::BTreeMap, sync::Arc};

const FORMAT_VERSION: u16 = 1;
const MANIFEST_FORMAT_WITH_PUBLICATIONS: u16 = 2;
const MANIFEST_FORMAT_WITH_PENDING_PUBLICATION: u16 = 3;
const MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR: u16 = 4;
const MANIFEST_FORMAT_VERSION: u16 = 4;
const CHECKSUM_BYTES: usize = 32;
const ROOT_MAGIC: &[u8; 4] = b"RSRT";
const MANIFEST_MAGIC: &[u8; 4] = b"RSMF";
const SEGMENT_MAGIC: &[u8; 4] = b"RSIN";
const PAYLOAD_MAGIC: &[u8; 4] = b"RSPY";
const RESULT_MAGIC: &[u8; 4] = b"RSOR";
const RESULT_DELTA_MAGIC: &[u8; 4] = b"RSDL";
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
pub enum ResultRecord {
    Snapshot(ResultSnapshot),
    Delta(ResultDelta),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableLimits {
    pub admission: crate::Limits,
    pub max_manifest_bytes: usize,
    pub max_segment_bytes: usize,
    pub max_input_segments: usize,
    pub max_attempts: usize,
}

#[derive(Debug)]
pub enum DurableError {
    Admission(AdmissionError),
    ResourceLimit,
    IncompatiblePlan,
    WrongScope,
    Fenced,
    Conflict,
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
    slate_epoch: u64,
    plan_descriptor: Option<Vec<u8>>,
    pending_publication: Option<Publication>,
    clients: BTreeMap<ClientId, Client>,
    segments: Vec<SegmentRef>,
    publications: Vec<Publication>,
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
    poisoned: bool,
}

impl DurableAdmission {
    /// Read a plan descriptor without advancing the owner fence or replaying input segments.
    pub async fn read_plan_descriptor(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        limits: DurableLimits,
    ) -> Result<Option<Vec<u8>>, DurableError> {
        validate_limits(limits)?;
        let root_result = match store.get(&root_path).await {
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
        let root_bytes = root_result.bytes().await.map_err(DurableError::Storage)?;
        let root = decode_root(&root_bytes, root_limit(limits))?;
        if root.scope != scope
            || root.manifest_path != manifest_path(&root_path, root.revision, root.manifest_digest)
        {
            return Err(if root.scope != scope {
                DurableError::WrongScope
            } else {
                DurableError::Corrupt
            });
        }
        let manifest_path = Path::from(root.manifest_path);
        let manifest_result = store
            .get(&manifest_path)
            .await
            .map_err(DurableError::Storage)?;
        if usize::try_from(manifest_result.meta.size)
            .map_or(true, |size| size > limits.max_manifest_bytes)
        {
            return Err(DurableError::ResourceLimit);
        }
        let manifest_bytes = manifest_result
            .bytes()
            .await
            .map_err(DurableError::Storage)?;
        if checksum(&manifest_bytes)? != root.manifest_digest {
            return Err(DurableError::Corrupt);
        }
        let manifest = decode_manifest(&manifest_bytes, limits)?;
        if manifest.scope != scope || manifest.revision != root.revision {
            return Err(DurableError::Corrupt);
        }
        Ok(manifest.plan_descriptor)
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
        validate_limits(limits)?;
        match Self::load(&store, &root_path, scope, limits).await {
            Ok((manifest, root_version, admission, accepted)) => {
                if fence.owner_generation <= manifest.fence.owner_generation
                    || !fence_at_least(fence, manifest.fence)
                {
                    return Err(DurableError::Fenced);
                }
                validate_accepted_schemas(&accepted, expected_schemas)?;
                let mut instance = Self {
                    store,
                    root_path,
                    scope,
                    limits,
                    manifest,
                    root_version,
                    admission,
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
                    manifest: Manifest {
                        scope,
                        fence,
                        revision: 0,
                        input_head: Epoch(0),
                        slate_epoch: 0,
                        plan_descriptor: None,
                        pending_publication: None,
                        clients: BTreeMap::new(),
                        segments: Vec::new(),
                        publications: Vec::new(),
                    },
                    root_version: UpdateVersion {
                        e_tag: None,
                        version: None,
                    },
                    admission: Admission::new(limits.admission),
                    poisoned: false,
                };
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
        if self
            .manifest
            .publications
            .iter()
            .chain(self.manifest.pending_publication.iter())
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
        if !self.manifest.segments.is_empty() && self.manifest.publications.is_empty() {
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

    pub fn fence(&self) -> Fence {
        self.manifest.fence
    }

    pub fn published_upper(&self) -> Option<Epoch> {
        self.manifest
            .publications
            .last()
            .map(|publication| publication.upper)
    }

    pub fn publications(&self) -> &[Publication] {
        &self.manifest.publications
    }

    pub fn slate_epoch(&self) -> u64 {
        self.manifest.slate_epoch
    }

    /// Reserve an unpublished snapshot key. A takeover reuses the same
    /// immutable intent after recomputing and verifying its bytes.
    pub async fn reserve_publication(
        &mut self,
        publication: &Publication,
    ) -> Result<(String, u64), DurableError> {
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != publication.owner_generation {
                return Err(DurableError::Fenced);
            }
            if let Some(pending) = &self.manifest.pending_publication {
                if !same_publication_content(pending, publication) {
                    return Err(DurableError::Conflict);
                }
                return Ok((
                    pending.snapshot_key.clone(),
                    pending.staging_owner_generation,
                ));
            }
            validate_publication(&self.manifest, publication.parent, publication, self.limits)?;
            let mut next = self.manifest.clone();
            next.pending_publication = Some(publication.clone());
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
                    if let Some(pending) = &self.manifest.pending_publication {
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
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if self.manifest.fence.owner_generation != owner_generation {
                return Err(DurableError::Fenced);
            }
            if epoch == self.manifest.slate_epoch {
                return Ok(());
            }
            let max_advance =
                u64::try_from(self.limits.max_attempts).map_err(|_| DurableError::ResourceLimit)?;
            if epoch < self.manifest.slate_epoch
                || epoch
                    .checked_sub(self.manifest.slate_epoch)
                    .is_none_or(|advance| advance > max_advance)
            {
                return Err(DurableError::ResourceLimit);
            }
            let mut next = self.manifest.clone();
            next.slate_epoch = epoch;
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(()),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if self.manifest.slate_epoch == epoch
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
        self.ensure_healthy()?;
        let mut unknown = false;
        for _ in 0..self.limits.max_attempts {
            if let Some(existing) = self
                .manifest
                .publications
                .iter()
                .find(|existing| existing.id == publication.id)
            {
                verify_staged_publication(db, self.scope, existing, self.limits).await?;
                return if existing == &publication {
                    Ok(existing.clone())
                } else {
                    Err(DurableError::Conflict)
                };
            }
            validate_publication(&self.manifest, expected_parent, &publication, self.limits)?;
            let pending = self
                .manifest
                .pending_publication
                .as_ref()
                .ok_or(DurableError::Conflict)?;
            if !same_publication_content(pending, &publication)
                || pending.snapshot_key != publication.snapshot_key
                || pending.staging_owner_generation != publication.staging_owner_generation
            {
                return Err(DurableError::Conflict);
            }
            verify_staged_publication(db, self.scope, &publication, self.limits).await?;
            let mut next = self.manifest.clone();
            next.publications
                .try_reserve(1)
                .map_err(|_| DurableError::ResourceLimit)?;
            next.publications.push(publication.clone());
            next.pending_publication = None;
            match self.commit_manifest(next).await {
                Ok(()) => return Ok(publication),
                Err(CommitError::Conflict) => self.refresh().await?,
                Err(CommitError::Unknown) => {
                    if self.refresh().await.is_err() {
                        self.poisoned = true;
                        return Err(DurableError::OutcomeUnknown);
                    }
                    if let Some(existing) = self
                        .manifest
                        .publications
                        .iter()
                        .find(|existing| existing.id == publication.id)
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

    /// Return a previously recorded outcome without modifying metadata. This
    /// lets the runtime avoid preparing an epoch for an identity replay.
    pub fn check_replay(
        &self,
        input: &InputTransaction,
    ) -> Result<Option<DurableInputReceipt>, DurableError> {
        self.ensure_healthy()?;
        if input.changes.len() > self.limits.admission.max_changes_per_transaction
            || transaction_bytes(&input.changes, input.changes.capacity())
                .is_none_or(|bytes| bytes > self.limits.admission.max_transaction_bytes)
        {
            return Err(DurableError::ResourceLimit);
        }
        let payload = encode_payload_parts(
            &input.schemas,
            &input.changes,
            self.limits.max_segment_bytes,
        )?;
        let digest = PayloadDigest(Sha256::digest(payload).into());
        match self.recorded(input.identity, digest)? {
            Some(outcome) => Ok(Some(DurableInputReceipt {
                identity: input.identity,
                digest,
                outcome,
            })),
            None if input.fence != self.manifest.fence => Err(DurableError::Fenced),
            None => Ok(None),
        }
    }

    pub async fn accept_with_receipt(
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
                    self.refresh().await?;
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

    async fn read_bounded(&self, path: &Path, limit: usize) -> Result<Vec<u8>, DurableError> {
        let result = self.store.get(path).await.map_err(DurableError::Storage)?;
        if usize::try_from(result.meta.size).map_or(true, |size| size > limit) {
            return Err(DurableError::ResourceLimit);
        }
        let bytes = result.bytes().await.map_err(DurableError::Storage)?;
        if bytes.len() > limit {
            return Err(DurableError::ResourceLimit);
        }
        Ok(bytes.to_vec())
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
        let root_bytes = root_result.bytes().await.map_err(LoadError::Storage)?;
        let root = decode_root(&root_bytes, root_limit(limits)).map_err(LoadError::Invalid)?;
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
        let manifest_bytes = manifest_result.bytes().await.map_err(LoadError::Storage)?;
        if checksum(&manifest_bytes).map_err(LoadError::Invalid)? != root.manifest_digest {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let manifest = decode_manifest(&manifest_bytes, limits).map_err(LoadError::Invalid)?;
        if manifest.scope != expected_scope || manifest.revision != root.revision {
            return Err(LoadError::Invalid(DurableError::Corrupt));
        }
        let mut decoded = Vec::new();
        decoded
            .try_reserve_exact(manifest.segments.len())
            .map_err(|_| LoadError::Invalid(DurableError::ResourceLimit))?;
        for (expected_position, reference) in manifest.segments.iter().enumerate() {
            if reference.position.0 != expected_position as u64
                || reference.size > limits.max_segment_bytes
            {
                return Err(LoadError::Invalid(DurableError::Corrupt));
            }
            let path = Path::from(reference.path.clone());
            let result = store.get(&path).await.map_err(LoadError::Storage)?;
            if usize::try_from(result.meta.size).ok() != Some(reference.size) {
                return Err(LoadError::Invalid(DurableError::Corrupt));
            }
            let bytes = result.bytes().await.map_err(LoadError::Storage)?;
            if bytes.len() != reference.size
                || checksum(&bytes).map_err(LoadError::Invalid)? != reference.checksum
            {
                return Err(LoadError::Invalid(DurableError::Corrupt));
            }
            let segment = decode_segment(&bytes, expected_scope, limits.max_segment_bytes)
                .map_err(LoadError::Invalid)?;
            if segment.identity != reference.identity
                || segment.position != reference.position
                || segment.digest != reference.digest
                || !fence_at_least(manifest.fence, segment.input.fence)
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
                return Err(LoadError::Invalid(DurableError::Corrupt));
            }
            let payload = encode_payload(&segment.input, limits.max_segment_bytes)
                .map_err(LoadError::Invalid)?;
            if PayloadDigest(Sha256::digest(payload).into()) != segment.digest {
                return Err(LoadError::Invalid(DurableError::Corrupt));
            }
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

fn validate_limits(limits: DurableLimits) -> Result<(), DurableError> {
    if limits.max_manifest_bytes < 256
        || limits.max_segment_bytes < 256
        || limits.max_input_segments == 0
        || limits.max_attempts == 0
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
            != publication_id(
                manifest.scope,
                publication.owner_generation,
                publication.upper,
                publication.parent,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
        || publication.snapshot_key
            != snapshot_key(
                manifest.scope,
                publication.staging_owner_generation,
                publication.upper,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
    {
        return Err(DurableError::Corrupt);
    }
    let parent = manifest.publications.last();
    let next_upper = parent
        .map(|published| published.upper.checked_next())
        .unwrap_or(Some(Epoch(0)))
        .ok_or(DurableError::ResourceLimit)?;
    let max_publications = limits
        .max_input_segments
        .checked_add(1)
        .ok_or(DurableError::ResourceLimit)?;
    if manifest.publications.len() >= max_publications
        || publication.parent != expected_parent
        || parent.map(|published| published.id) != expected_parent
        || publication.upper != next_upper
        || publication.upper > manifest.input_head
        || publication.plan_revision != 1
        || publication.schema_revision != 1
        || publication.snapshot_key.is_empty()
        || publication.snapshot_key.len() > limits.max_manifest_bytes
        || publication.snapshot_bytes == 0
        || publication.snapshot_bytes > limits.max_segment_bytes
    {
        return Err(DurableError::Conflict);
    }
    if let Some(previous) = parent
        && (publication.plan_revision != previous.plan_revision
            || publication.plan_digest != previous.plan_digest
            || publication.schema_revision != previous.schema_revision
            || publication.schema_digest != previous.schema_digest)
    {
        return Err(DurableError::Conflict);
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
        != publication_id(
            scope,
            publication.owner_generation,
            publication.upper,
            publication.parent,
            publication.plan_digest,
            publication.schema_digest,
            publication.snapshot_digest,
        )
        || publication.snapshot_key
            != snapshot_key(
                scope,
                publication.staging_owner_generation,
                publication.upper,
                publication.plan_digest,
                publication.schema_digest,
                publication.snapshot_digest,
            )
    {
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
    let record = decode_result_record(&bytes, limits.max_segment_bytes)?;
    let schema = match record {
        ResultRecord::Snapshot(snapshot) => snapshot.schema,
        ResultRecord::Delta(delta) => delta.schema,
    };
    let empty = encode_result_snapshot(&schema, &[], limits.max_segment_bytes)?;
    if <[u8; 32]>::from(Sha256::digest(empty)) != publication.schema_digest {
        return Err(DurableError::Corrupt);
    }
    Ok(())
}

fn validate_publication_history(
    manifest: &Manifest,
    limits: DurableLimits,
) -> Result<(), DurableError> {
    let mut ids = std::collections::BTreeSet::new();
    let mut parent = None;
    let mut plan = None;
    let mut schema = None;
    let max_publications = limits
        .max_input_segments
        .checked_add(1)
        .ok_or(DurableError::ResourceLimit)?;
    if manifest.publications.len() > max_publications {
        return Err(DurableError::ResourceLimit);
    }
    for (index, publication) in manifest.publications.iter().enumerate() {
        let upper = u64::try_from(index).map_err(|_| DurableError::Corrupt)?;
        if publication.upper != Epoch(upper)
            || publication.upper > manifest.input_head
            || publication.parent != parent
            || publication.owner_generation == 0
            || publication.owner_generation > manifest.fence.owner_generation
            || publication.staging_owner_generation == 0
            || publication.staging_owner_generation > publication.owner_generation
            || publication.plan_revision != 1
            || publication.schema_revision != 1
            || publication.snapshot_key.is_empty()
            || publication.snapshot_key.len() > limits.max_manifest_bytes
            || publication.snapshot_bytes == 0
            || publication.snapshot_bytes > limits.max_segment_bytes
            || publication.id
                != publication_id(
                    manifest.scope,
                    publication.owner_generation,
                    publication.upper,
                    publication.parent,
                    publication.plan_digest,
                    publication.schema_digest,
                    publication.snapshot_digest,
                )
            || publication.snapshot_key
                != snapshot_key(
                    manifest.scope,
                    publication.staging_owner_generation,
                    publication.upper,
                    publication.plan_digest,
                    publication.schema_digest,
                    publication.snapshot_digest,
                )
            || !ids.insert(publication.id)
        {
            return Err(DurableError::Corrupt);
        }
        let current_plan = (publication.plan_revision, publication.plan_digest);
        let current_schema = (publication.schema_revision, publication.schema_digest);
        if plan.is_some_and(|value| value != current_plan)
            || schema.is_some_and(|value| value != current_schema)
        {
            return Err(DurableError::Corrupt);
        }
        plan = Some(current_plan);
        schema = Some(current_schema);
        parent = Some(publication.id);
    }
    if let Some(pending) = &manifest.pending_publication {
        let next_upper = manifest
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
            || pending.plan_revision != 1
            || pending.schema_revision != 1
            || pending.snapshot_key.len() > limits.max_manifest_bytes
            || pending.snapshot_bytes == 0
            || pending.snapshot_bytes > limits.max_segment_bytes
            || pending.id
                != publication_id(
                    manifest.scope,
                    pending.owner_generation,
                    pending.upper,
                    pending.parent,
                    pending.plan_digest,
                    pending.schema_digest,
                    pending.snapshot_digest,
                )
            || pending.snapshot_key
                != snapshot_key(
                    manifest.scope,
                    pending.staging_owner_generation,
                    pending.upper,
                    pending.plan_digest,
                    pending.schema_digest,
                    pending.snapshot_digest,
                )
            || plan.is_some_and(|value| value != (pending.plan_revision, pending.plan_digest))
            || schema.is_some_and(|value| value != (pending.schema_revision, pending.schema_digest))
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
    let mut encoder = Encoder::new(limit);
    encoder.raw(MANIFEST_MAGIC)?;
    encoder.u16(MANIFEST_FORMAT_VERSION)?;
    encode_scope(&mut encoder, manifest.scope)?;
    encode_fence(&mut encoder, manifest.fence)?;
    encoder.u64(manifest.revision)?;
    encoder.u64(manifest.input_head.0)?;
    encoder.u64(manifest.slate_epoch)?;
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
    encoder.u32(
        u32::try_from(manifest.publications.len()).map_err(|_| DurableError::ResourceLimit)?,
    )?;
    for publication in &manifest.publications {
        encode_publication(&mut encoder, publication)?;
    }
    match &manifest.pending_publication {
        Some(publication) => {
            encoder.u8(1)?;
            encode_publication(&mut encoder, publication)?;
        }
        None => encoder.u8(0)?,
    }
    match &manifest.plan_descriptor {
        Some(descriptor) => {
            encoder.u8(1)?;
            encoder.bytes(descriptor)?;
        }
        None => encoder.u8(0)?,
    }
    encoder.sealed()
}

fn decode_manifest(bytes: &[u8], limits: DurableLimits) -> Result<Manifest, DurableError> {
    let mut decoder = Decoder::new_with_versions(
        bytes,
        limits.max_manifest_bytes,
        MANIFEST_MAGIC,
        &[
            FORMAT_VERSION,
            MANIFEST_FORMAT_WITH_PUBLICATIONS,
            MANIFEST_FORMAT_WITH_PENDING_PUBLICATION,
            MANIFEST_FORMAT_VERSION,
        ],
    )?;
    let manifest_format = decoder.format_version;
    let scope = decode_scope(&mut decoder)?;
    let fence = decode_fence(&mut decoder)?;
    let revision = decoder.u64()?;
    let input_head = Epoch(decoder.u64()?);
    let slate_epoch = if manifest_format >= MANIFEST_FORMAT_WITH_PUBLICATIONS {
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
    let pending_publication = if manifest_format >= MANIFEST_FORMAT_WITH_PENDING_PUBLICATION {
        match decoder.u8()? {
            0 => None,
            1 => Some(decode_publication(&mut decoder, limits, manifest_format)?),
            _ => return Err(DurableError::Corrupt),
        }
    } else {
        None
    };
    let plan_descriptor = if manifest_format >= MANIFEST_FORMAT_WITH_PLAN_DESCRIPTOR {
        match decoder.u8()? {
            0 => None,
            1 => Some(decoder.owned_bytes(limits.max_manifest_bytes)?),
            _ => return Err(DurableError::Corrupt),
        }
    } else {
        None
    };
    decoder.finish()?;
    let manifest = Manifest {
        scope,
        fence,
        revision,
        input_head,
        slate_epoch,
        plan_descriptor,
        pending_publication,
        clients,
        segments,
        publications,
    };
    validate_publication_history(&manifest, limits)?;
    Ok(manifest)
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
    let staging_owner_generation = if format_version >= MANIFEST_FORMAT_WITH_PENDING_PUBLICATION {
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
    encode_payload_parts(&input.schemas, &input.changes, limit)
}

fn encode_payload_parts(
    schemas: &[RelationSchema],
    changes: &[crate::PkChange],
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
    encode_payload_refs(&schema_refs, &change_refs, limit)
}

fn encode_payload_refs(
    schemas: &[&RelationSchema],
    changes: &[&crate::PkChange],
    limit: usize,
) -> Result<Vec<u8>, DurableError> {
    let mut encoder = Encoder::new(limit);
    encoder.raw(PAYLOAD_MAGIC)?;
    encoder.u16(FORMAT_VERSION)?;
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

fn decode_payload(
    bytes: &[u8],
    limit: usize,
) -> Result<(Vec<RelationSchema>, Vec<crate::PkChange>), DurableError> {
    let mut decoder = Decoder::new(bytes, limit, PAYLOAD_MAGIC)?;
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
    if encode_payload_parts(&schemas, &changes, limit)? != bytes {
        return Err(DurableError::Corrupt);
    }
    Ok((schemas, changes))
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

pub fn decode_result_record(bytes: &[u8], limit: usize) -> Result<ResultRecord, DurableError> {
    if bytes.starts_with(RESULT_DELTA_MAGIC) {
        decode_result_delta(bytes, limit).map(ResultRecord::Delta)
    } else {
        decode_result_snapshot(bytes, limit).map(ResultRecord::Snapshot)
    }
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
    let (schemas, changes) = decode_payload(&payload, limit)?;
    Ok(Segment {
        identity,
        position,
        digest,
        input: InputTransaction {
            identity,
            fence,
            schemas,
            changes,
        },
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
    use slatedb::WriteBatch;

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
        }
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

    #[test]
    fn manifests_v1_and_v2_decode_without_publication_descriptors() {
        for format in [FORMAT_VERSION, MANIFEST_FORMAT_WITH_PUBLICATIONS] {
            let mut encoder = Encoder::new(32_768);
            encoder.raw(MANIFEST_MAGIC).unwrap();
            encoder.u16(format).unwrap();
            encode_scope(&mut encoder, scope()).unwrap();
            encode_fence(&mut encoder, fence()).unwrap();
            encoder.u64(0).unwrap();
            encoder.u64(0).unwrap();
            if format >= MANIFEST_FORMAT_WITH_PUBLICATIONS {
                encoder.u64(0).unwrap();
            }
            encoder.u32(0).unwrap();
            encoder.u32(0).unwrap();
            if format >= MANIFEST_FORMAT_WITH_PUBLICATIONS {
                encoder.u32(0).unwrap();
            }
            let decoded = decode_manifest(&encoder.sealed().unwrap(), durable_limits()).unwrap();
            assert_eq!(decoded.plan_descriptor, None);
            assert!(decoded.publications.is_empty());
            assert_eq!(decoded.slate_epoch, 0);
        }
    }

    #[test]
    fn manifest_v2_preserves_publication_chain_without_staging_owner_field() {
        let first = publication(fence().owner_generation, None, 0, 1);
        let second = publication(fence().owner_generation, Some(first.id), 1, 2);
        let mut encoder = Encoder::new(32_768);
        encoder.raw(MANIFEST_MAGIC).unwrap();
        encoder.u16(MANIFEST_FORMAT_WITH_PUBLICATIONS).unwrap();
        encode_scope(&mut encoder, scope()).unwrap();
        encode_fence(&mut encoder, fence()).unwrap();
        encoder.u64(0).unwrap();
        encoder.u64(2).unwrap();
        encoder.u64(2).unwrap();
        encoder.u32(0).unwrap();
        encoder.u32(0).unwrap();
        encoder.u32(2).unwrap();
        encode_publication_v2(&mut encoder, &first);
        encode_publication_v2(&mut encoder, &second);

        let decoded = decode_manifest(&encoder.sealed().unwrap(), durable_limits()).unwrap();
        assert_eq!(decoded.publications, vec![first.clone(), second.clone()]);
        assert_eq!(decoded.publications[0].id, first.id);
        assert_eq!(decoded.publications[1].id, second.id);
        assert!(decoded.plan_descriptor.is_none());
    }

    #[test]
    fn manifest_v3_upgrade_preserves_publication_identity() {
        let first = publication(fence().owner_generation, None, 0, 1);
        let second = publication(fence().owner_generation, Some(first.id), 1, 2);
        let manifest = Manifest {
            scope: scope(),
            fence: fence(),
            revision: 0,
            input_head: Epoch(2),
            slate_epoch: 2,
            plan_descriptor: None,
            pending_publication: None,
            clients: BTreeMap::new(),
            segments: Vec::new(),
            publications: vec![first.clone(), second.clone()],
        };
        let encoded = encode_manifest(&manifest, 32_768).unwrap();
        let mut legacy = encoded[..encoded.len() - CHECKSUM_BYTES].to_vec();
        assert_eq!(legacy.pop(), Some(0));
        legacy[4..6].copy_from_slice(&MANIFEST_FORMAT_WITH_PENDING_PUBLICATION.to_le_bytes());
        let digest: [u8; 32] = Sha256::digest(&legacy).into();
        legacy.extend_from_slice(&digest);

        let decoded = decode_manifest(&legacy, durable_limits()).unwrap();
        assert_eq!(decoded.plan_descriptor, None);
        assert_eq!(decoded.slate_epoch, 2);
        assert_eq!(decoded.pending_publication, None);
        assert_eq!(decoded.publications, vec![first.clone(), second.clone()]);

        let mut upgraded = decoded;
        upgraded.plan_descriptor = Some(b"versioned-plan-descriptor".to_vec());
        let upgraded = decode_manifest(
            &encode_manifest(&upgraded, 32_768).unwrap(),
            durable_limits(),
        )
        .unwrap();
        assert_eq!(upgraded.publications, vec![first.clone(), second.clone()]);
        assert_eq!(upgraded.publications[0].id, first.id);
        assert_eq!(upgraded.publications[1].id, second.id);
        assert_eq!(
            upgraded.plan_descriptor.as_deref(),
            Some(b"versioned-plan-descriptor".as_slice())
        );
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

    fn encode_publication_v2(encoder: &mut Encoder, publication: &Publication) {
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
        assert_eq!(recovered.input_head(), Epoch(1));
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].position, Epoch(0));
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
        let (schemas, changes) = decode_payload(&payload, 4096).unwrap();
        assert_eq!(schemas, input.schemas);
        assert_eq!(changes, input.changes);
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
            changes: vec![crate::PkChange::new(
                PrimaryKey::new(RelationId(8), row(1, 9)),
                None,
                Some(image_row),
            )],
        };
        let payload = encode_payload(&input, 4096).unwrap();
        let (schemas, changes) = decode_payload(&payload, 4096).unwrap();
        assert_eq!(schemas, input.schemas);
        assert_eq!(changes, input.changes);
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
    fn result_delta_is_signed_canonical_and_snapshot_compatible() {
        let schema = schema().image;
        let rows = vec![(row(2, 1), -1), (row(2, 2), 3)];
        let encoded = encode_result_delta(&schema, &rows, 4096).unwrap();
        assert_eq!(decode_result_delta(&encoded, 4096).unwrap().rows, rows);
        assert!(matches!(
            decode_result_record(&encoded, 4096).unwrap(),
            ResultRecord::Delta(_)
        ));
        let snapshot = encode_result_snapshot(&schema, &[(row(2, 2), 1)], 4096).unwrap();
        assert!(matches!(
            decode_result_record(&snapshot, 4096).unwrap(),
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
