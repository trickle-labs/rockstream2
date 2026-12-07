//! First bounded durable single-process execution path.

use object_store::{ObjectStore, path::Path};
use rock_algebra::{Plan, PlanError};
use rock_core::decimal::DecimalType;
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema};
use rock_engine::{Error as EngineError, JoinCountEngine, Limits as EngineLimits};
use rock_meta::{
    DurableAdmission, DurableError, DurableInputReceipt, DurableLimits, Fence, InputIdentity,
    InputTransaction, Outcome, PayloadDigest, Publication, RelationSchema, ResultRecord,
    ResultSnapshot, Scope, decode_result_record, encode_result_delta, encode_result_snapshot,
    publication_id, snapshot_key,
};
use sha2::{Digest, Sha256};
use slatedb::{CloseReason, Db, Error as SlateError, ErrorKind, Settings, WriteBatch};
use std::{cmp::Ordering, fmt::Write as _, mem::size_of, sync::Arc};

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

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StageMetrics {
    materialized_rows: usize,
    materialized_bytes: usize,
    serialized_bytes: usize,
    hashed_bytes: usize,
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
    #[cfg(test)]
    last_stage_metrics: StageMetrics,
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
        input_schemas.sort_by_key(|schema| schema.relation);
        let engine = JoinCountEngine::new(plan, limits.engine)?;
        let sources = engine.sources();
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
        let plan_descriptor =
            plan_descriptor(plan, &input_schemas, limits.max_plan_descriptor_bytes)?;
        let plan_digest = plan_digest(plan, limits.max_plan_descriptor_bytes)?;
        let slate_path = slate_db_path(scope, &root_path);
        let (mut admission, accepted) = DurableAdmission::open_with_replay(
            store.clone(),
            root_path,
            scope,
            fence,
            durable_limits,
        )
        .await?;
        for replay in &accepted {
            validate_input_schemas(&replay.input, &input_schemas, sources)?;
        }
        admission
            .bind_plan_descriptor(
                plan_descriptor,
                limits.max_plan_descriptor_bytes,
                1,
                plan_digest,
            )
            .await
            .map_err(|error| match error {
                DurableError::IncompatiblePlan => RuntimeError::IncompatiblePlan,
                error => RuntimeError::Metadata(Box::new(error)),
            })?;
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

        let schema = plan.schema().clone();
        let empty = encode_result_snapshot(&schema, &[], limits.max_snapshot_bytes)?;
        let schema_digest: [u8; 32] = Sha256::digest(empty).into();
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
            #[cfg(test)]
            last_stage_metrics: StageMetrics::default(),
        };
        runtime.recover(accepted).await?;
        Ok(runtime)
    }

    /// Rebuild the validated plan and input catalog from durable metadata without claiming ownership.
    pub async fn reconstruct_plan(
        store: Arc<dyn ObjectStore>,
        root_path: Path,
        scope: Scope,
        durable_limits: DurableLimits,
        limits: RuntimeLimits,
    ) -> Result<(Plan, [RelationSchema; 2]), RuntimeError> {
        if limits.max_plan_descriptor_bytes == 0 {
            return Err(RuntimeError::ResourceLimit);
        }
        let descriptor =
            DurableAdmission::read_plan_descriptor(store, root_path, scope, durable_limits)
                .await?
                .ok_or(RuntimeError::IncompatiblePlan)?;
        let (plan, catalog) =
            decode_plan_descriptor(&descriptor, limits.max_plan_descriptor_bytes)?;
        let engine = JoinCountEngine::new(&plan, limits.engine)?;
        let source_schemas = engine.source_schemas();
        let mut input_schemas = Vec::new();
        input_schemas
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
            input_schemas.push(RelationSchema {
                relation: entry.relation,
                version: entry.version,
                key: entry.key,
                image: image.clone(),
            });
        }
        input_schemas.sort_by_key(|schema| schema.relation);
        let input_schemas: [RelationSchema; 2] = input_schemas
            .try_into()
            .map_err(|_| RuntimeError::IncompatiblePlan)?;
        if engine.sources().0 == engine.sources().1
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
        drop(engine);
        Ok((plan, input_schemas))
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
        let publications = self.admission.publications();
        let (index, publication) = publications
            .iter()
            .enumerate()
            .find(|(_, publication)| publication.upper == upper)
            .ok_or(RuntimeError::WrongToken)?;
        self.check_publication_identity(publication)?;
        Ok(PinnedResult {
            db: self.db.clone(),
            publication: publication.clone(),
            publications: publications[..=index].to_vec(),
            plan_digest: self.plan_digest,
            schema_digest: self.schema_digest,
            max_record_bytes: self.limits.max_snapshot_bytes,
            max_state_bytes: self.limits.engine.bytes,
            max_rows: self.limits.engine.output_rows,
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
        #[cfg(test)]
        let (bytes, materialized_rows, materialized_bytes, allocation) = {
            let mut result: Option<StageSerialization> = None;
            let allocation = allocation_counter::measure(|| {
                result = Some((|| {
                    let (rows, materialized_bytes) = canonical_result_delta(
                        self.engine.output(),
                        self.limits.engine.output_rows,
                        self.limits.engine.bytes,
                    )?;
                    let materialized_rows = rows.len();
                    let bytes =
                        encode_result_delta(&self.schema, &rows, self.limits.max_snapshot_bytes)?;
                    Ok((bytes, materialized_rows, materialized_bytes))
                })());
            });
            let (bytes, rows, row_bytes) = result.ok_or(RuntimeError::Corrupt)??;
            (bytes, rows, row_bytes, allocation)
        };
        #[cfg(not(test))]
        let bytes = {
            let (rows, _) = canonical_result_delta(
                self.engine.output(),
                self.limits.engine.output_rows,
                self.limits.engine.bytes,
            )?;
            encode_result_delta(&self.schema, &rows, self.limits.max_snapshot_bytes)?
        };
        let snapshot_digest: [u8; 32] = Sha256::digest(&bytes).into();
        #[cfg(test)]
        {
            self.last_stage_metrics = StageMetrics {
                materialized_rows,
                materialized_bytes,
                serialized_bytes: bytes.len(),
                hashed_bytes: bytes.len(),
                allocated_bytes: allocation.bytes_total,
                peak_allocation_bytes: allocation.bytes_max,
            };
        }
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
        let record = read_result_record(
            &self.db,
            publication,
            self.plan_digest,
            self.schema_digest,
            self.limits.max_snapshot_bytes,
        )
        .await?;
        let matches = match record {
            ResultRecord::Snapshot(snapshot) => {
                snapshot.schema == self.schema && snapshot.rows == self.result_rows()?
            }
            ResultRecord::Delta(delta) => {
                let (expected_delta, _) = canonical_result_delta(
                    self.engine.output(),
                    self.limits.engine.output_rows,
                    self.limits.engine.bytes,
                )?;
                delta.schema == self.schema && delta.rows == expected_delta
            }
        };
        if !matches {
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

fn canonical_result_delta(
    rows: &[(Row, i64)],
    max_rows: usize,
    max_bytes: usize,
) -> Result<(Vec<(Row, i64)>, usize), RuntimeError> {
    if rows.len() > max_rows {
        return Err(RuntimeError::ResourceLimit);
    }
    let mut canonical = Vec::new();
    canonical
        .try_reserve_exact(rows.len())
        .map_err(|_| RuntimeError::ResourceLimit)?;
    let mut bytes = canonical
        .capacity()
        .checked_mul(size_of::<(Row, i64)>())
        .ok_or(RuntimeError::ResourceLimit)?;
    for (row, weight) in rows {
        let next_bytes = bytes
            .checked_add(row.allocated_bytes().ok_or(RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
        if next_bytes > max_bytes {
            return Err(RuntimeError::ResourceLimit);
        }
        bytes = next_bytes;
        if *weight != 0 {
            canonical.push((row.clone(), *weight));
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

async fn read_result_record(
    db: &Db,
    publication: &Publication,
    plan_digest: [u8; 32],
    schema_digest: [u8; 32],
    max_bytes: usize,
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
    let record = decode_result_record(&bytes, max_bytes)?;
    let schema = match &record {
        ResultRecord::Snapshot(snapshot) => &snapshot.schema,
        ResultRecord::Delta(delta) => &delta.schema,
    };
    let empty = encode_result_snapshot(schema, &[], max_bytes)?;
    if <[u8; 32]>::from(Sha256::digest(empty)) != schema_digest {
        return Err(RuntimeError::IncompatiblePlan);
    }
    Ok(record)
}

pub struct PinnedResult {
    db: Arc<Db>,
    publication: Publication,
    publications: Vec<Publication>,
    plan_digest: [u8; 32],
    schema_digest: [u8; 32],
    max_record_bytes: usize,
    max_state_bytes: usize,
    max_rows: usize,
}

impl PinnedResult {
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
                self.plan_digest,
                self.schema_digest,
                self.max_record_bytes,
            )
            .await?;
            let record_schema = match &record {
                ResultRecord::Snapshot(snapshot) => &snapshot.schema,
                ResultRecord::Delta(delta) => &delta.schema,
            };
            if schema
                .as_ref()
                .is_some_and(|previous| previous != record_schema)
            {
                return Err(RuntimeError::IncompatiblePlan);
            }
            schema = Some(record_schema.clone());
            match record {
                ResultRecord::Snapshot(snapshot) => {
                    validate_result_state(
                        &snapshot.rows,
                        snapshot.rows.capacity(),
                        self.max_rows,
                        self.max_state_bytes,
                    )?;
                    rows = snapshot.rows;
                }
                ResultRecord::Delta(delta) => {
                    rows =
                        apply_result_delta(rows, delta.rows, self.max_rows, self.max_state_bytes)?;
                }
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
    current: Vec<(Row, i64)>,
    delta: Vec<(Row, i64)>,
    max_rows: usize,
    max_bytes: usize,
) -> Result<Vec<(Row, i64)>, RuntimeError> {
    let mut current = current.into_iter().peekable();
    let mut delta = delta.into_iter().peekable();
    let mut result = Vec::new();
    let mut row_bytes = 0usize;

    fn push(
        rows: &mut Vec<(Row, i64)>,
        row_bytes: &mut usize,
        row: Row,
        weight: i64,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<(), RuntimeError> {
        if rows.len() >= max_rows {
            return Err(RuntimeError::ResourceLimit);
        }
        let next_row_bytes = row_bytes
            .checked_add(row.allocated_bytes().ok_or(RuntimeError::ResourceLimit)?)
            .ok_or(RuntimeError::ResourceLimit)?;
        if rows.len() == rows.capacity() {
            let next_len = rows
                .len()
                .checked_add(1)
                .ok_or(RuntimeError::ResourceLimit)?;
            let max_capacity = max_rows.min(
                max_bytes
                    .checked_sub(next_row_bytes)
                    .ok_or(RuntimeError::ResourceLimit)?
                    / size_of::<(Row, i64)>(),
            );
            let target = rows
                .capacity()
                .saturating_mul(2)
                .max(next_len)
                .min(max_capacity);
            if target < next_len {
                return Err(RuntimeError::ResourceLimit);
            }
            rows.try_reserve_exact(target - rows.len())
                .map_err(|_| RuntimeError::ResourceLimit)?;
        }
        let vector_bytes = rows
            .capacity()
            .checked_mul(size_of::<(Row, i64)>())
            .ok_or(RuntimeError::ResourceLimit)?;
        if next_row_bytes
            .checked_add(vector_bytes)
            .is_none_or(|bytes| bytes > max_bytes)
        {
            return Err(RuntimeError::ResourceLimit);
        }
        *row_bytes = next_row_bytes;
        rows.push((row, weight));
        Ok(())
    }

    while let (Some((current_row, _)), Some((delta_row, _))) = (current.peek(), delta.peek()) {
        match current_row.cmp(delta_row) {
            Ordering::Less => {
                let (row, weight) = current.next().ok_or(RuntimeError::Corrupt)?;
                push(
                    &mut result,
                    &mut row_bytes,
                    row,
                    weight,
                    max_rows,
                    max_bytes,
                )?;
            }
            Ordering::Greater => {
                let (row, weight) = delta.next().ok_or(RuntimeError::Corrupt)?;
                if weight <= 0 {
                    return Err(RuntimeError::Corrupt);
                }
                push(
                    &mut result,
                    &mut row_bytes,
                    row,
                    weight,
                    max_rows,
                    max_bytes,
                )?;
            }
            Ordering::Equal => {
                let (row, current_weight) = current.next().ok_or(RuntimeError::Corrupt)?;
                let (_, delta_weight) = delta.next().ok_or(RuntimeError::Corrupt)?;
                let weight = i128::from(current_weight)
                    .checked_add(i128::from(delta_weight))
                    .ok_or(RuntimeError::Corrupt)?;
                if weight < 0 || weight > i128::from(i64::MAX) {
                    return Err(RuntimeError::Corrupt);
                }
                if weight > 0 {
                    push(
                        &mut result,
                        &mut row_bytes,
                        row,
                        i64::try_from(weight).map_err(|_| RuntimeError::Corrupt)?,
                        max_rows,
                        max_bytes,
                    )?;
                }
            }
        }
    }
    for (row, weight) in current.chain(delta) {
        if weight <= 0 {
            return Err(RuntimeError::Corrupt);
        }
        push(
            &mut result,
            &mut row_bytes,
            row,
            weight,
            max_rows,
            max_bytes,
        )?;
    }
    Ok(result)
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
    validate_input_schemas(input, input_schemas, sources)?;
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

fn validate_input_schemas(
    input: &InputTransaction,
    input_schemas: &[RelationSchema; 2],
    sources: (RelationId, RelationId),
) -> Result<(), RuntimeError> {
    if sources.0 == sources.1
        || input.schemas.len() != input_schemas.len()
        || input
            .schemas
            .iter()
            .any(|schema| !input_schemas.contains(schema))
    {
        return Err(RuntimeError::IncompatiblePlan);
    }
    Ok(())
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
