//! First bounded durable single-process execution path.

use object_store::{ObjectStore, path::Path};
use rock_algebra::Plan;
use rock_core::{Epoch, RelationId, Row, Schema};
use rock_engine::{Error as EngineError, JoinCountEngine, Limits as EngineLimits};
use rock_meta::{
    DurableAdmission, DurableError, DurableInputReceipt, DurableLimits, Fence, InputIdentity,
    InputTransaction, Outcome, PayloadDigest, Publication, RelationSchema, ResultSnapshot, Scope,
    decode_result_snapshot, encode_result_snapshot, publication_id, snapshot_key,
};
use sha2::{Digest, Sha256};
use slatedb::{CloseReason, Db, Error as SlateError, ErrorKind, Settings, WriteBatch};
use std::{fmt::Write as _, sync::Arc};

const PLAN_DESCRIPTOR_VERSION: &[u8] = b"rockstream-plan-descriptor-v1\0";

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
    AcceptedButUncomputed(Box<(WriteToken, EngineError)>),
}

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

pub struct DurableJoinCount<'plan> {
    admission: DurableAdmission,
    db: Arc<Db>,
    scope: Scope,
    fence: Fence,
    sources: (RelationId, RelationId),
    input_schemas: [RelationSchema; 2],
    engine: JoinCountEngine<'plan>,
    plan_digest: [u8; 32],
    schema: Schema,
    schema_digest: [u8; 32],
    limits: RuntimeLimits,
    poisoned: bool,
}

impl<'plan> DurableJoinCount<'plan> {
    #[allow(clippy::too_many_arguments)]
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        fence: Fence,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
        mut input_schemas: [RelationSchema; 2],
        plan: &'plan Plan,
    ) -> Result<Self, RuntimeError> {
        if limits.max_snapshot_bytes == 0
            || limits.max_snapshot_bytes > durable_limits.max_segment_bytes
            || limits.max_plan_descriptor_bytes == 0
            || durable_limits.max_attempts == 0
            || u32::try_from(durable_limits.max_attempts.saturating_sub(1)).is_err()
            || fence.owner_generation == 0
        {
            return Err(RuntimeError::ResourceLimit);
        }
        let slate_path = slate_db_path(scope, &root_path);
        let (mut admission, accepted) = DurableAdmission::open_with_replay(
            store.clone(),
            root_path,
            scope,
            fence,
            durable_limits,
        )
        .await?;
        let (db, slate_epoch) = open_fenced_db(
            slate_path,
            store,
            admission.slate_epoch(),
            durable_limits.max_attempts,
            limits.max_snapshot_bytes,
        )
        .await?;
        admission
            .record_slate_epoch(fence.owner_generation, slate_epoch)
            .await?;

        let plan_digest = plan_digest(plan, limits.max_plan_descriptor_bytes)?;
        let schema = plan.schema().clone();
        let empty = encode_result_snapshot(&schema, &[], limits.max_snapshot_bytes)?;
        let schema_digest: [u8; 32] = Sha256::digest(empty).into();
        let engine = JoinCountEngine::new(plan, limits.engine)?;
        let sources = engine.sources();
        input_schemas.sort_by_key(|schema| schema.relation);
        let source_schemas = engine.source_schemas();
        if sources.0 == sources.1
            || input_schemas[0].relation == input_schemas[1].relation
            || input_schemas.iter().any(|input| input.version == 0)
            || !input_schemas.iter().any(|input| {
                input.relation == source_schemas.0.0 && input.image == *source_schemas.0.1
            })
            || !input_schemas.iter().any(|input| {
                input.relation == source_schemas.1.0 && input.image == *source_schemas.1.1
            })
        {
            return Err(RuntimeError::IncompatiblePlan);
        }
        let mut runtime = Self {
            admission,
            db: Arc::new(db),
            scope,
            fence,
            sources,
            input_schemas,
            engine,
            plan_digest,
            schema,
            schema_digest,
            limits,
            poisoned: false,
        };
        runtime.recover(accepted).await?;
        Ok(runtime)
    }

    pub fn status(&self) -> RuntimeStatus {
        RuntimeStatus {
            accepted_upper: self.admission.input_head(),
            computed_upper: self.engine.epoch(),
            published_upper: self.admission.published_upper().unwrap_or(Epoch(0)),
            owner_generation: self.fence.owner_generation,
        }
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

    pub fn current_results(&self) -> Result<Vec<(Row, i64)>, RuntimeError> {
        self.engine.current_results().map_err(Into::into)
    }

    pub fn last_apply_work(&self) -> usize {
        self.engine.last_work()
    }

    /// Persist the input first, then evaluate it exactly once in this process.
    /// The returned token exists even if evaluation subsequently needs recovery.
    pub async fn accept(&mut self, input: InputTransaction) -> Result<AcceptResult, RuntimeError> {
        self.ensure_healthy()?;
        let status = self.status();
        if status.computed_upper != status.published_upper
            || status.accepted_upper != status.computed_upper
        {
            return Err(RuntimeError::Backpressured);
        }
        if let Some(receipt) = self.admission.check_replay(&input)? {
            return self.accept_replay(receipt);
        }
        let (left, right) = source_changes(
            &input,
            &self.input_schemas,
            self.sources,
            self.limits.engine.input_rows,
        )?;
        let DurableInputReceipt {
            identity,
            digest,
            outcome,
        } = match self.admission.accept_with_receipt(input).await {
            Ok(receipt) => receipt,
            Err(error) => {
                self.poisoned = true;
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
        if position < self.engine.epoch() {
            return Ok(AcceptResult::Accepted(token));
        }
        if position > self.engine.epoch() {
            self.poisoned = true;
            return Err(RuntimeError::AcceptedButUncomputed(Box::new((
                token,
                EngineError::WrongEpoch,
            ))));
        }
        if let Err(error) = self.engine.apply(position, &left, &right) {
            self.poisoned = true;
            return Err(RuntimeError::AcceptedButUncomputed(Box::new((
                token,
                error.clone(),
            ))));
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
        if position < self.engine.epoch() {
            Ok(AcceptResult::Accepted(token))
        } else {
            self.poisoned = true;
            Err(RuntimeError::AcceptedButUncomputed(Box::new((
                token,
                EngineError::WrongEpoch,
            ))))
        }
    }

    /// Make one computed interval visible through the existing admission root.
    pub async fn publish_pending(&mut self) -> Result<Option<Publication>, RuntimeError> {
        self.ensure_healthy()?;
        let status = self.status();
        if status.computed_upper == status.published_upper {
            return Ok(None);
        }
        if status.published_upper.checked_next() != Some(status.computed_upper)
            || status.accepted_upper != status.computed_upper
        {
            return Err(RuntimeError::Backpressured);
        }
        self.stage_and_publish(status.computed_upper)
            .await
            .map(Some)
    }

    pub async fn wait_for_publication(
        &mut self,
        token: WriteToken,
    ) -> Result<PinnedResult, RuntimeError> {
        self.ensure_healthy()?;
        if token.scope != self.scope {
            return Err(RuntimeError::WrongToken);
        }
        let requested = token
            .position
            .checked_next()
            .ok_or(RuntimeError::ResourceLimit)?;
        if self.status().published_upper < requested {
            self.publish_pending().await?;
        }
        if self.status().published_upper < requested {
            return Err(RuntimeError::Backpressured);
        }
        self.pin_cut(requested)
    }

    /// Pin one exact root-selected interval boundary in this process.
    pub fn pin_cut(&self, upper: Epoch) -> Result<PinnedResult, RuntimeError> {
        self.ensure_healthy()?;
        let publication = self
            .admission
            .publications()
            .iter()
            .find(|publication| publication.upper == upper)
            .ok_or(RuntimeError::WrongToken)?;
        self.check_publication_identity(publication)?;
        Ok(PinnedResult {
            db: self.db.clone(),
            publication: publication.clone(),
            plan_digest: self.plan_digest,
            schema_digest: self.schema_digest,
            max_bytes: self.limits.max_snapshot_bytes,
        })
    }

    async fn recover(
        &mut self,
        accepted: Vec<rock_meta::AcceptedInput>,
    ) -> Result<(), RuntimeError> {
        if self.admission.publications().is_empty() {
            self.stage_and_publish(Epoch(0)).await?;
        } else {
            let genesis = self
                .admission
                .publications()
                .first()
                .ok_or(RuntimeError::Corrupt)?;
            if genesis.upper != Epoch(0) {
                return Err(RuntimeError::Corrupt);
            }
            self.verify_snapshot(genesis).await?;
        }

        for accepted in accepted {
            if accepted.position != self.engine.epoch() {
                return Err(RuntimeError::Corrupt);
            }
            self.apply_input(accepted.position, &accepted.input)?;
            let upper = self.engine.epoch();
            if let Some(publication) = self
                .admission
                .publications()
                .iter()
                .find(|publication| publication.upper == upper)
            {
                self.verify_snapshot(publication).await?;
            } else {
                self.stage_and_publish(upper).await?;
            }
        }
        if self.admission.input_head() != self.engine.epoch()
            || self.admission.published_upper() != Some(self.engine.epoch())
        {
            return Err(RuntimeError::Corrupt);
        }
        Ok(())
    }

    async fn stage_and_publish(&mut self, upper: Epoch) -> Result<Publication, RuntimeError> {
        let publication = self.stage_snapshot(upper).await?;
        self.admission
            .publish_cut(&self.db, publication.parent, publication)
            .await
            .map_err(Into::into)
    }

    async fn stage_snapshot(&mut self, upper: Epoch) -> Result<Publication, RuntimeError> {
        let rows = self.result_rows()?;
        let bytes = encode_result_snapshot(&self.schema, &rows, self.limits.max_snapshot_bytes)?;
        let snapshot_digest: [u8; 32] = Sha256::digest(&bytes).into();
        let parent = self
            .admission
            .publications()
            .last()
            .map(|publication| publication.id);
        let mut publication = Publication {
            id: publication_id(
                self.scope,
                self.fence.owner_generation,
                upper,
                parent,
                self.plan_digest,
                self.schema_digest,
                snapshot_digest,
            ),
            parent,
            upper,
            owner_generation: self.fence.owner_generation,
            staging_owner_generation: self.fence.owner_generation,
            plan_revision: 1,
            plan_digest: self.plan_digest,
            schema_revision: 1,
            schema_digest: self.schema_digest,
            snapshot_key: snapshot_key(
                self.scope,
                self.fence.owner_generation,
                upper,
                self.plan_digest,
                self.schema_digest,
                snapshot_digest,
            ),
            snapshot_bytes: bytes.len(),
            snapshot_digest,
        };
        let (key, staging_owner_generation) =
            self.admission.reserve_publication(&publication).await?;
        publication.snapshot_key = key;
        publication.staging_owner_generation = staging_owner_generation;
        publication.id = publication_id(
            self.scope,
            publication.owner_generation,
            publication.upper,
            publication.parent,
            publication.plan_digest,
            publication.schema_digest,
            publication.snapshot_digest,
        );
        match self.db.get(publication.snapshot_key.as_str()).await? {
            Some(existing) if existing == bytes => {}
            Some(_) => return Err(RuntimeError::Corrupt),
            None => {
                let mut batch = WriteBatch::new();
                batch.put(publication.snapshot_key.as_str(), bytes.as_slice());
                self.db.write(batch).await?.await_durable().await?;
            }
        }
        Ok(publication)
    }

    fn result_rows(&self) -> Result<Vec<(Row, i64)>, RuntimeError> {
        let rows = self.engine.current_results()?;
        if rows.len() > self.limits.engine.output_rows {
            return Err(RuntimeError::ResourceLimit);
        }
        Ok(rows)
    }

    fn apply_input(&mut self, epoch: Epoch, input: &InputTransaction) -> Result<(), RuntimeError> {
        let (left, right) = source_changes(
            input,
            &self.input_schemas,
            self.sources,
            self.limits.engine.input_rows,
        )?;
        self.engine.apply(epoch, &left, &right)?;
        Ok(())
    }

    async fn verify_snapshot(&self, publication: &Publication) -> Result<(), RuntimeError> {
        self.check_publication_identity(publication)?;
        let pinned = PinnedResult {
            db: self.db.clone(),
            publication: publication.clone(),
            plan_digest: self.plan_digest,
            schema_digest: self.schema_digest,
            max_bytes: self.limits.max_snapshot_bytes,
        };
        let stored = pinned.read().await?;
        let current = self.result_rows()?;
        if stored.schema != self.schema || stored.rows != current {
            return Err(RuntimeError::Corrupt);
        }
        Ok(())
    }

    fn check_publication_identity(&self, publication: &Publication) -> Result<(), RuntimeError> {
        if publication.plan_digest != self.plan_digest
            || publication.schema_digest != self.schema_digest
            || publication.snapshot_bytes > self.limits.max_snapshot_bytes
            || publication.id
                != publication_id(
                    self.scope,
                    publication.owner_generation,
                    publication.upper,
                    publication.parent,
                    publication.plan_digest,
                    publication.schema_digest,
                    publication.snapshot_digest,
                )
            || publication.snapshot_key
                != snapshot_key(
                    self.scope,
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

    fn ensure_healthy(&self) -> Result<(), RuntimeError> {
        if self.poisoned {
            Err(RuntimeError::Backpressured)
        } else {
            Ok(())
        }
    }
}

pub struct PinnedResult {
    db: Arc<Db>,
    publication: Publication,
    plan_digest: [u8; 32],
    schema_digest: [u8; 32],
    max_bytes: usize,
}

impl PinnedResult {
    pub fn publication(&self) -> &Publication {
        &self.publication
    }

    pub async fn read(&self) -> Result<ResultSnapshot, RuntimeError> {
        let bytes = self
            .db
            .get(self.publication.snapshot_key.as_str())
            .await?
            .ok_or(RuntimeError::Corrupt)?;
        if bytes.len() != self.publication.snapshot_bytes
            || bytes.len() > self.max_bytes
            || <[u8; 32]>::from(Sha256::digest(&bytes)) != self.publication.snapshot_digest
        {
            return Err(RuntimeError::Corrupt);
        }
        let snapshot = decode_result_snapshot(&bytes, self.max_bytes)?;
        let empty = encode_result_snapshot(&snapshot.schema, &[], self.max_bytes)?;
        if <[u8; 32]>::from(Sha256::digest(empty)) != self.schema_digest
            || self.publication.plan_digest != self.plan_digest
        {
            return Err(RuntimeError::IncompatiblePlan);
        }
        Ok(snapshot)
    }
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
            .with_expected_epoch(expected)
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

fn source_changes(
    input: &InputTransaction,
    input_schemas: &[RelationSchema; 2],
    sources: (RelationId, RelationId),
    max_input_rows: usize,
) -> Result<(WeightedRows, WeightedRows), RuntimeError> {
    if sources.0 == sources.1
        || input.schemas.len() != input_schemas.len()
        || input
            .schemas
            .iter()
            .any(|schema| !input_schemas.contains(schema))
    {
        return Err(RuntimeError::IncompatiblePlan);
    }
    let mut left_count = 0usize;
    let mut right_count = 0usize;
    for change in &input.changes {
        let count = if change.key.relation == sources.0 {
            &mut left_count
        } else if change.key.relation == sources.1 {
            &mut right_count
        } else {
            return Err(RuntimeError::IncompatiblePlan);
        };
        *count = count
            .checked_add(usize::from(change.before.is_some()))
            .and_then(|count| count.checked_add(usize::from(change.after.is_some())))
            .ok_or(RuntimeError::ResourceLimit)?;
        if *count > max_input_rows {
            return Err(RuntimeError::ResourceLimit);
        }
    }
    let mut left = Vec::new();
    let mut right = Vec::new();
    left.try_reserve_exact(left_count)
        .map_err(|_| RuntimeError::ResourceLimit)?;
    right
        .try_reserve_exact(right_count)
        .map_err(|_| RuntimeError::ResourceLimit)?;
    for change in &input.changes {
        let target = if change.key.relation == sources.0 {
            &mut left
        } else if change.key.relation == sources.1 {
            &mut right
        } else {
            return Err(RuntimeError::IncompatiblePlan);
        };
        if let Some(before) = &change.before {
            target.push((
                before
                    .try_clone()
                    .map_err(|_| RuntimeError::ResourceLimit)?,
                -1,
            ));
        }
        if let Some(after) = &change.after {
            target.push((
                after.try_clone().map_err(|_| RuntimeError::ResourceLimit)?,
                1,
            ));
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
