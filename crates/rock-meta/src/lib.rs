//! Bounded, layout-neutral metadata transitions for accepted direct input.
//!
//! An `Admission` is scoped to one run, tenant, database, and input domain.
//! Generation authentication, canonical hashing, durable publication, and
//! allocator-level qualification are owned by callers and P2.5.

mod durable;

pub use durable::{
    AcceptedInput, AuthorizationPolicy, AuthorizationSnapshot, CatalogGrant, CatalogPrincipal,
    CatalogPrivilege, CatalogSchemaRecord, CatalogSnapshot, CatalogViewBinding, CatalogViewRecord,
    DurableAdmission, DurableError, DurableInputReceipt, DurableLimits,
    DurablePublicationGroupSnapshot, Fence, GroupStatus, InputIdentity, InputTransaction,
    Publication, PublicationGroupId, PublicationGroupPlanDescriptor, PublicationGroupRequest,
    PublicationGroupStatus, PublicationId, PublicationViewDescriptor, Quarantine, QuarantineCode,
    ReadPinId, RecoveredPublicationViewDescriptor, RelationSchema, ReplayState, ResultDelta,
    ResultGroupRecord, ResultRecord, ResultSnapshot, SchemaId, Scope, SecretReference,
    SourcePosition, SourceTransactionIdentity, ViewId, decode_result_delta, decode_result_record,
    decode_result_snapshot, default_publication_group, encode_result_delta, encode_result_record,
    encode_result_snapshot, input_schema_digest, publication_group_plan_digest,
    publication_group_schema_digest, publication_id, publication_id_for_group,
    relation_schemas_match, snapshot_key, snapshot_key_for_group,
};

use rock_core::{Epoch, RelationId, Row};
use std::{collections::BTreeMap, mem::size_of};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientId(pub u128);

/// Server-issued monotonic generation. Callers authenticate it before use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClientGeneration(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Sequence(pub u64);

/// A digest of the canonical submitted transaction bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PayloadDigest(pub [u8; 32]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestId {
    pub client: ClientId,
    pub generation: ClientGeneration,
    pub sequence: Sequence,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PrimaryKey {
    /// This key row's schema must remain stable for the relation.
    pub relation: RelationId,
    pub key: Row,
}

impl PrimaryKey {
    pub fn new(relation: RelationId, key: Row) -> Self {
        Self { relation, key }
    }
}

/// One normalized final image per primary key in a direct-write transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PkChange {
    pub key: PrimaryKey,
    pub before: Option<Row>,
    pub after: Option<Row>,
}

impl PkChange {
    pub fn new(key: PrimaryKey, before: Option<Row>, after: Option<Row>) -> Self {
        Self { key, before, after }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transaction {
    pub request: RequestId,
    pub digest: PayloadDigest,
    pub changes: Vec<PkChange>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    StalePreimage,
    DuplicatePrimaryKey,
    UnchangedImage,
    SchemaMismatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The assigned position is strictly below the current exclusive head.
    Accepted { position: Epoch },
    /// A definitive rejection recorded at the unchanged accepted head.
    Rejected { at: Epoch, reason: Rejection },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    UnknownClient,
    UnknownGeneration,
    Expired,
    GenerationClosed,
    IdentityConflict,
    SequenceOutsideWindow,
    ResourceLimit,
    HeadOverflow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_clients: usize,
    pub max_outcomes: usize,
    pub max_sequence_span: u64,
    pub max_changes_per_transaction: usize,
    /// Bounds the change vector and typed row backing, not serialized bytes.
    pub max_transaction_bytes: usize,
    pub max_primary_key_images: usize,
    pub max_primary_key_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
struct RecordedOutcome {
    digest: PayloadDigest,
    outcome: Outcome,
}

#[derive(Debug)]
struct ClientState {
    generation: ClientGeneration,
    replay_floor: Sequence,
    closed: bool,
    outcomes: BTreeMap<Sequence, RecordedOutcome>,
}

/// One serialized acceptance root. A returned error leaves its state unchanged.
#[derive(Debug)]
pub struct Admission {
    limits: Limits,
    input_head: Epoch,
    primary_keys: BTreeMap<PrimaryKey, Row>,
    primary_key_bytes: usize,
    clients: BTreeMap<ClientId, ClientState>,
    outcome_count: usize,
}

/// A validated, not-yet-visible input transition. Durable callers persist its
/// outcome before applying it to the in-memory primary-key image.
pub(crate) struct Prepared {
    transaction: Transaction,
    outcome: Outcome,
    next_head: Epoch,
    next_primary_key_bytes: usize,
}

pub(crate) enum PrepareResult {
    Replay(Outcome),
    New(Prepared),
}

impl Admission {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            input_head: Epoch(0),
            primary_keys: BTreeMap::new(),
            primary_key_bytes: 0,
            clients: BTreeMap::new(),
            outcome_count: 0,
        }
    }

    /// Exclusive upper position: each accepted transaction is assigned the
    /// previous head, then advances it by one.
    pub fn input_head(&self) -> Epoch {
        self.input_head
    }

    pub fn image(&self, key: &PrimaryKey) -> Option<&Row> {
        self.primary_keys.get(key)
    }

    pub fn register_generation(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
    ) -> Result<(), Error> {
        if let Some(current) = self.clients.get(&client) {
            if generation < current.generation {
                return Err(Error::Expired);
            }
            if generation == current.generation {
                return if current.closed {
                    Err(Error::GenerationClosed)
                } else {
                    Ok(())
                };
            }
            self.outcome_count -= current.outcomes.len();
        } else if self.clients.len() >= self.limits.max_clients {
            return Err(Error::ResourceLimit);
        }

        self.clients.insert(
            client,
            ClientState {
                generation,
                replay_floor: Sequence(0),
                closed: false,
                outcomes: BTreeMap::new(),
            },
        );
        Ok(())
    }

    pub fn advance_replay_floor(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
        floor: Sequence,
    ) -> Result<(), Error> {
        let removed = {
            let state = self.client_generation_mut(client, generation)?;
            if floor < state.replay_floor {
                return Err(Error::Expired);
            }
            if floor == state.replay_floor {
                return Ok(());
            }

            let retained = state.outcomes.split_off(&floor);
            let removed = state.outcomes.len();
            state.outcomes = retained;
            state.replay_floor = floor;
            removed
        };
        self.outcome_count -= removed;
        Ok(())
    }

    pub fn close_generation(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
    ) -> Result<(), Error> {
        self.client_generation_mut(client, generation)?.closed = true;
        Ok(())
    }

    pub(crate) fn prepare(&self, mut transaction: Transaction) -> Result<PrepareResult, Error> {
        let request = transaction.request;
        let state = self
            .clients
            .get(&request.client)
            .ok_or(Error::UnknownClient)?;
        if request.generation < state.generation {
            return Err(Error::Expired);
        }
        if request.generation > state.generation {
            return Err(Error::UnknownGeneration);
        }
        if request.sequence < state.replay_floor {
            return Err(Error::Expired);
        }
        if request.sequence.0 - state.replay_floor.0 >= self.limits.max_sequence_span {
            return Err(Error::SequenceOutsideWindow);
        }
        if let Some(recorded) = state.outcomes.get(&request.sequence) {
            return if recorded.digest == transaction.digest {
                Ok(PrepareResult::Replay(recorded.outcome))
            } else {
                Err(Error::IdentityConflict)
            };
        }
        if state.closed {
            return Err(Error::GenerationClosed);
        }
        if self.outcome_count >= self.limits.max_outcomes
            || transaction.changes.len() > self.limits.max_changes_per_transaction
            || transaction_bytes(&transaction.changes, transaction.changes.capacity())
                .is_none_or(|bytes| bytes > self.limits.max_transaction_bytes)
        {
            return Err(Error::ResourceLimit);
        }

        transaction
            .changes
            .sort_by(|left, right| left.key.cmp(&right.key));
        if transaction
            .changes
            .windows(2)
            .any(|pair| pair[0].key == pair[1].key)
        {
            return Ok(PrepareResult::New(
                self.rejected(transaction, Rejection::DuplicatePrimaryKey),
            ));
        }
        if transaction
            .changes
            .iter()
            .any(|change| change.before == change.after)
        {
            return Ok(PrepareResult::New(
                self.rejected(transaction, Rejection::UnchangedImage),
            ));
        }
        if transaction
            .changes
            .iter()
            .any(|change| self.primary_keys.get(&change.key) != change.before.as_ref())
        {
            return Ok(PrepareResult::New(
                self.rejected(transaction, Rejection::StalePreimage),
            ));
        }

        let position = self.input_head;
        let next_head = position.checked_next().ok_or(Error::HeadOverflow)?;
        let (next_count, next_bytes) = self.next_primary_key_size(&transaction.changes)?;
        if next_count > self.limits.max_primary_key_images
            || next_bytes > self.limits.max_primary_key_bytes
        {
            return Err(Error::ResourceLimit);
        }

        Ok(PrepareResult::New(Prepared {
            transaction,
            outcome: Outcome::Accepted { position },
            next_head,
            next_primary_key_bytes: next_bytes,
        }))
    }

    pub(crate) fn prepare_rejection(
        &self,
        transaction: Transaction,
        reason: Rejection,
    ) -> Result<PrepareResult, Error> {
        let request = transaction.request;
        let state = self
            .clients
            .get(&request.client)
            .ok_or(Error::UnknownClient)?;
        if request.generation < state.generation {
            return Err(Error::Expired);
        }
        if request.generation > state.generation {
            return Err(Error::UnknownGeneration);
        }
        if request.sequence < state.replay_floor {
            return Err(Error::Expired);
        }
        if request.sequence.0 - state.replay_floor.0 >= self.limits.max_sequence_span {
            return Err(Error::SequenceOutsideWindow);
        }
        if let Some(recorded) = state.outcomes.get(&request.sequence) {
            return if recorded.digest == transaction.digest {
                Ok(PrepareResult::Replay(recorded.outcome))
            } else {
                Err(Error::IdentityConflict)
            };
        }
        if state.closed {
            return Err(Error::GenerationClosed);
        }
        if self.outcome_count >= self.limits.max_outcomes
            || transaction.changes.len() > self.limits.max_changes_per_transaction
            || transaction_bytes(&transaction.changes, transaction.changes.capacity())
                .is_none_or(|bytes| bytes > self.limits.max_transaction_bytes)
        {
            return Err(Error::ResourceLimit);
        }
        Ok(PrepareResult::New(self.rejected(transaction, reason)))
    }

    pub(crate) fn commit(&mut self, prepared: Prepared) -> Result<Outcome, Error> {
        let Prepared {
            transaction,
            outcome,
            next_head,
            next_primary_key_bytes,
        } = prepared;
        self.record(transaction.request, transaction.digest, outcome)?;
        if matches!(outcome, Outcome::Accepted { .. }) {
            for change in transaction.changes {
                self.primary_keys.remove(&change.key);
                if let Some(after) = change.after {
                    self.primary_keys.insert(change.key, after);
                }
            }
            self.primary_key_bytes = next_primary_key_bytes;
            self.input_head = next_head;
        }
        Ok(outcome)
    }

    pub fn submit(&mut self, transaction: Transaction) -> Result<Outcome, Error> {
        match self.prepare(transaction)? {
            PrepareResult::Replay(outcome) => Ok(outcome),
            PrepareResult::New(prepared) => self.commit(prepared),
        }
    }

    fn client_generation_mut(
        &mut self,
        client: ClientId,
        generation: ClientGeneration,
    ) -> Result<&mut ClientState, Error> {
        let state = self.clients.get_mut(&client).ok_or(Error::UnknownClient)?;
        if generation < state.generation {
            return Err(Error::Expired);
        }
        if generation > state.generation {
            return Err(Error::UnknownGeneration);
        }
        Ok(state)
    }

    fn rejected(&self, transaction: Transaction, reason: Rejection) -> Prepared {
        Prepared {
            transaction,
            outcome: Outcome::Rejected {
                at: self.input_head,
                reason,
            },
            next_head: self.input_head,
            next_primary_key_bytes: self.primary_key_bytes,
        }
    }

    fn record(
        &mut self,
        request: RequestId,
        digest: PayloadDigest,
        outcome: Outcome,
    ) -> Result<(), Error> {
        let outcome_count = self
            .outcome_count
            .checked_add(1)
            .ok_or(Error::ResourceLimit)?;
        self.clients
            .get_mut(&request.client)
            .ok_or(Error::UnknownClient)?
            .outcomes
            .insert(request.sequence, RecordedOutcome { digest, outcome });
        self.outcome_count = outcome_count;
        Ok(())
    }

    fn next_primary_key_size(&self, changes: &[PkChange]) -> Result<(usize, usize), Error> {
        changes.iter().try_fold(
            (self.primary_keys.len(), self.primary_key_bytes),
            |(mut count, mut bytes), change| {
                if let Some((stored_key, before)) = self.primary_keys.get_key_value(&change.key) {
                    count = count.checked_sub(1).ok_or(Error::ResourceLimit)?;
                    bytes = bytes
                        .checked_sub(
                            primary_key_entry_bytes(stored_key, before)
                                .ok_or(Error::ResourceLimit)?,
                        )
                        .ok_or(Error::ResourceLimit)?;
                }
                if let Some(after) = &change.after {
                    count = count.checked_add(1).ok_or(Error::ResourceLimit)?;
                    bytes = bytes
                        .checked_add(
                            primary_key_entry_bytes(&change.key, after)
                                .ok_or(Error::ResourceLimit)?,
                        )
                        .ok_or(Error::ResourceLimit)?;
                }
                Ok((count, bytes))
            },
        )
    }
}

fn row_bytes(row: &Row) -> Option<usize> {
    size_of::<Row>().checked_add(row.allocated_bytes()?)
}

fn primary_key_entry_bytes(key: &PrimaryKey, image: &Row) -> Option<usize> {
    size_of::<PrimaryKey>()
        .checked_add(key.key.allocated_bytes()?)?
        .checked_add(row_bytes(image)?)
}

fn transaction_bytes(changes: &[PkChange], capacity: usize) -> Option<usize> {
    capacity
        .checked_mul(size_of::<PkChange>())?
        .checked_add(changes.iter().try_fold(0usize, |bytes, change| {
            let bytes = bytes
                .checked_add(size_of::<PrimaryKey>())?
                .checked_add(change.key.key.allocated_bytes()?)?;
            let bytes = match &change.before {
                Some(row) => bytes.checked_add(row_bytes(row)?)?,
                None => bytes,
            };
            match &change.after {
                Some(row) => bytes.checked_add(row_bytes(row)?),
                None => Some(bytes),
            }
        })?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rock_core::{Field, FieldId, LogicalType, Schema, Value};

    const CLIENT: ClientId = ClientId(9);
    const GENERATION: ClientGeneration = ClientGeneration(1);
    const RELATION: RelationId = RelationId(4);

    fn limits() -> Limits {
        Limits {
            max_clients: 4,
            max_outcomes: 8,
            max_sequence_span: 16,
            max_changes_per_transaction: 8,
            max_transaction_bytes: 4096,
            max_primary_key_images: 8,
            max_primary_key_bytes: 4096,
        }
    }

    fn row(field: u64, value: i64) -> Row {
        let schema = Schema::new(vec![Field {
            id: FieldId(field),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        Row::new(&schema, vec![Value::BigInt(value)]).unwrap()
    }

    fn pk(value: i64) -> PrimaryKey {
        PrimaryKey::new(RELATION, row(1, value))
    }

    fn pk_with_row_capacity(value: i64, capacity: usize) -> PrimaryKey {
        let schema = Schema::new(vec![Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        }])
        .unwrap();
        let mut values = Vec::with_capacity(capacity);
        values.push(Value::BigInt(value));
        PrimaryKey::new(RELATION, Row::new(&schema, values).unwrap())
    }

    fn independently_counted_primary_key_bytes(keys: &BTreeMap<PrimaryKey, Row>) -> usize {
        keys.iter()
            .map(|(key, image)| {
                size_of::<PrimaryKey>()
                    + key.key.allocated_bytes().unwrap()
                    + size_of::<Row>()
                    + image.allocated_bytes().unwrap()
            })
            .sum()
    }

    fn image(value: i64) -> Row {
        row(2, value)
    }

    fn tx(sequence: u64, digest: u8, changes: Vec<PkChange>) -> Transaction {
        Transaction {
            request: RequestId {
                client: CLIENT,
                generation: GENERATION,
                sequence: Sequence(sequence),
            },
            digest: PayloadDigest([digest; 32]),
            changes,
        }
    }

    fn submit_change(
        state: &mut Admission,
        sequence: u64,
        digest: u8,
        key: PrimaryKey,
        before: Option<Row>,
        after: Option<Row>,
    ) -> Result<Outcome, Error> {
        state.submit(tx(
            sequence,
            digest,
            vec![PkChange::new(key, before, after)],
        ))
    }

    fn admission() -> Admission {
        let mut admission = Admission::new(limits());
        admission.register_generation(CLIENT, GENERATION).unwrap();
        admission
    }

    #[test]
    fn accepted_head_drives_preimages_before_publication_and_retries_are_stable() {
        let mut state = admission();
        let key = pk(1);
        let original = image(10);
        let a = image(20);
        let b = image(30);

        assert_eq!(
            state
                .submit(tx(
                    0,
                    1,
                    vec![PkChange::new(key.clone(), None, Some(original.clone()))]
                ))
                .unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        let published_image = original.clone();
        let update_a = tx(
            1,
            2,
            vec![PkChange::new(
                key.clone(),
                Some(original.clone()),
                Some(a.clone()),
            )],
        );
        let accepted_a = state.submit(update_a.clone()).unwrap();
        assert_eq!(accepted_a, Outcome::Accepted { position: Epoch(1) });

        let update_b = tx(
            2,
            3,
            vec![PkChange::new(key.clone(), Some(a.clone()), Some(b.clone()))],
        );
        assert_eq!(
            state.submit(update_b.clone()).unwrap(),
            Outcome::Accepted { position: Epoch(2) }
        );
        assert_eq!(state.image(&key), Some(&b));
        assert_eq!(published_image, original);
        assert_eq!(
            state.submit(update_b).unwrap(),
            Outcome::Accepted { position: Epoch(2) }
        );
        assert_eq!(state.input_head(), Epoch(3));

        let stale = tx(
            3,
            4,
            vec![PkChange::new(
                key.clone(),
                Some(published_image),
                Some(image(40)),
            )],
        );
        let rejected = Outcome::Rejected {
            at: Epoch(3),
            reason: Rejection::StalePreimage,
        };
        assert_eq!(state.submit(stale.clone()).unwrap(), rejected);
        assert_eq!(state.image(&key), Some(&b));
        assert_eq!(state.input_head(), Epoch(3));
        assert_eq!(state.submit(stale).unwrap(), rejected);
        assert_eq!(state.submit(tx(3, 5, vec![])), Err(Error::IdentityConflict));
    }

    #[test]
    fn stale_member_rejects_a_multi_row_transaction_without_partial_images() {
        let mut state = admission();
        let left = pk(1);
        let right = pk(2);
        let left_before = image(10);
        let right_before = image(20);
        state
            .submit(tx(
                0,
                1,
                vec![
                    PkChange::new(left.clone(), None, Some(left_before.clone())),
                    PkChange::new(right.clone(), None, Some(right_before.clone())),
                ],
            ))
            .unwrap();

        let left_after = image(11);
        let outcome = state
            .submit(tx(
                1,
                2,
                vec![
                    PkChange::new(left.clone(), Some(left_before.clone()), Some(left_after)),
                    PkChange::new(right.clone(), Some(image(99)), Some(image(21))),
                ],
            ))
            .unwrap();

        assert_eq!(
            outcome,
            Outcome::Rejected {
                at: Epoch(1),
                reason: Rejection::StalePreimage,
            }
        );
        assert_eq!(state.image(&left), Some(&left_before));
        assert_eq!(state.image(&right), Some(&right_before));
        assert_eq!(state.input_head(), Epoch(1));
    }

    #[test]
    fn replay_floor_generation_close_and_capacity_are_fail_closed() {
        let mut state = admission();
        let key = pk(1);
        state
            .submit(tx(
                0,
                1,
                vec![PkChange::new(key.clone(), None, Some(image(1)))],
            ))
            .unwrap();
        state
            .advance_replay_floor(CLIENT, GENERATION, Sequence(1))
            .unwrap();
        assert_eq!(state.outcome_count, 0);
        assert_eq!(state.submit(tx(0, 1, vec![])), Err(Error::Expired));

        state
            .register_generation(CLIENT, ClientGeneration(2))
            .unwrap();
        assert_eq!(state.submit(tx(1, 2, vec![])), Err(Error::Expired));
        let retained = Transaction {
            request: RequestId {
                client: CLIENT,
                generation: ClientGeneration(2),
                sequence: Sequence(1),
            },
            digest: PayloadDigest([2; 32]),
            changes: vec![],
        };
        let accepted = state.submit(retained.clone()).unwrap();
        assert_eq!(accepted, Outcome::Accepted { position: Epoch(1) });
        state.close_generation(CLIENT, ClientGeneration(2)).unwrap();
        assert_eq!(state.submit(retained.clone()), Ok(accepted));
        assert_eq!(
            state.submit(Transaction {
                digest: PayloadDigest([3; 32]),
                ..retained
            }),
            Err(Error::IdentityConflict)
        );
        assert_eq!(
            state.submit(Transaction {
                request: RequestId {
                    client: CLIENT,
                    generation: ClientGeneration(2),
                    sequence: Sequence(2),
                },
                digest: PayloadDigest([4; 32]),
                changes: vec![],
            }),
            Err(Error::GenerationClosed)
        );
        state
            .advance_replay_floor(CLIENT, ClientGeneration(2), Sequence(2))
            .unwrap();
        assert_eq!(state.outcome_count, 0);
        assert_eq!(
            state.submit(Transaction {
                request: RequestId {
                    client: CLIENT,
                    generation: ClientGeneration(2),
                    sequence: Sequence(1),
                },
                digest: PayloadDigest([2; 32]),
                changes: vec![],
            }),
            Err(Error::Expired)
        );
    }

    #[test]
    fn capacity_rejection_leaves_head_and_images_unchanged_and_can_retry() {
        let mut bounded = limits();
        bounded.max_primary_key_images = 1;
        let mut state = Admission::new(bounded);
        state.register_generation(CLIENT, GENERATION).unwrap();
        let first = pk(1);
        let second = pk(2);
        assert_eq!(
            state.submit(tx(
                0,
                1,
                vec![
                    PkChange::new(first.clone(), None, Some(image(1))),
                    PkChange::new(second, None, Some(image(2))),
                ],
            )),
            Err(Error::ResourceLimit)
        );
        assert_eq!(state.input_head(), Epoch(0));
        assert_eq!(state.primary_keys.len(), 0);
        assert_eq!(state.outcome_count, 0);
        assert_eq!(
            state
                .submit(tx(
                    0,
                    3,
                    vec![PkChange::new(first.clone(), None, Some(image(1)))]
                ))
                .unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        assert_eq!(state.primary_keys.len(), 1);
        assert_eq!(state.image(&first), Some(&image(1)));
    }

    #[test]
    fn primary_key_replacements_and_deletion_account_retained_key_backing() {
        let mut state = admission();
        let small_key_bytes = pk_with_row_capacity(1, 1).key.allocated_bytes();
        let large_key_bytes = pk_with_row_capacity(1, 8).key.allocated_bytes();
        assert_ne!(small_key_bytes, large_key_bytes);

        submit_change(
            &mut state,
            0,
            1,
            pk_with_row_capacity(1, 1),
            None,
            Some(image(10)),
        )
        .unwrap();
        assert_eq!(
            state.primary_key_bytes,
            independently_counted_primary_key_bytes(&state.primary_keys)
        );

        for (sequence, capacity, before, after) in [(1, 8, 10, 20), (2, 1, 20, 30), (3, 8, 30, 40)]
        {
            submit_change(
                &mut state,
                sequence,
                sequence as u8 + 1,
                pk_with_row_capacity(1, capacity),
                Some(image(before)),
                Some(image(after)),
            )
            .unwrap();
            assert_eq!(
                state
                    .primary_keys
                    .keys()
                    .next()
                    .unwrap()
                    .key
                    .allocated_bytes(),
                if capacity == 1 {
                    small_key_bytes
                } else {
                    large_key_bytes
                }
            );
            assert_eq!(
                state.primary_key_bytes,
                independently_counted_primary_key_bytes(&state.primary_keys)
            );
        }

        submit_change(
            &mut state,
            4,
            5,
            pk_with_row_capacity(1, 1),
            Some(image(40)),
            None,
        )
        .unwrap();
        assert_eq!(state.primary_key_bytes, 0);
        assert_eq!(
            state.primary_key_bytes,
            independently_counted_primary_key_bytes(&state.primary_keys)
        );
    }

    #[test]
    fn primary_key_byte_boundary_uses_retained_key_capacity_atomically() {
        let small_key_bytes = pk_with_row_capacity(7, 1).key.allocated_bytes();
        let large_key_bytes = pk_with_row_capacity(7, 8).key.allocated_bytes();
        assert_ne!(small_key_bytes, large_key_bytes);

        let before = image(10);
        let after = image(20);
        let unrelated_image = image(99);
        let expected = BTreeMap::from([
            (pk_with_row_capacity(7, 8), after.clone()),
            (pk_with_row_capacity(99, 32), unrelated_image.clone()),
        ]);
        let exact_bytes = independently_counted_primary_key_bytes(&expected);
        let mut old = BTreeMap::from([
            (pk_with_row_capacity(7, 1), before.clone()),
            (pk_with_row_capacity(99, 32), unrelated_image.clone()),
        ]);
        let old_bytes = independently_counted_primary_key_bytes(&old);
        let incoming_entry_with_old_image = size_of::<PrimaryKey>()
            + large_key_bytes.unwrap()
            + size_of::<Row>()
            + before.allocated_bytes().unwrap();
        assert!(
            old_bytes >= incoming_entry_with_old_image,
            "old bytes {old_bytes}, incoming entry {incoming_entry_with_old_image}"
        );
        let incorrect_incoming_key_subtraction = old_bytes - incoming_entry_with_old_image
            + (size_of::<PrimaryKey>()
                + large_key_bytes.unwrap()
                + size_of::<Row>()
                + after.allocated_bytes().unwrap());
        assert_ne!(incorrect_incoming_key_subtraction, exact_bytes);

        let mut exact_limits = limits();
        exact_limits.max_primary_key_bytes = exact_bytes;
        let mut exact = Admission::new(exact_limits);
        exact.register_generation(CLIENT, GENERATION).unwrap();
        exact
            .submit(tx(
                0,
                1,
                vec![
                    PkChange::new(pk_with_row_capacity(7, 1), None, Some(before.clone())),
                    PkChange::new(
                        pk_with_row_capacity(99, 32),
                        None,
                        Some(unrelated_image.clone()),
                    ),
                ],
            ))
            .unwrap();
        assert_eq!(
            submit_change(
                &mut exact,
                1,
                2,
                pk_with_row_capacity(7, 8),
                Some(before.clone()),
                Some(after.clone()),
            ),
            Ok(Outcome::Accepted { position: Epoch(1) })
        );
        assert_eq!(exact.primary_key_bytes, exact_bytes);
        assert_eq!(
            exact.primary_key_bytes,
            independently_counted_primary_key_bytes(&expected)
        );
        assert_eq!(
            exact.primary_key_bytes,
            independently_counted_primary_key_bytes(&exact.primary_keys)
        );

        let mut insufficient_limits = limits();
        insufficient_limits.max_primary_key_bytes = exact_bytes - 1;
        let mut insufficient = Admission::new(insufficient_limits);
        insufficient
            .register_generation(CLIENT, GENERATION)
            .unwrap();
        insufficient
            .submit(tx(
                0,
                1,
                vec![
                    PkChange::new(pk_with_row_capacity(7, 1), None, Some(before.clone())),
                    PkChange::new(
                        pk_with_row_capacity(99, 32),
                        None,
                        Some(unrelated_image.clone()),
                    ),
                ],
            ))
            .unwrap();
        old.clear();
        old.insert(pk_with_row_capacity(7, 1), before.clone());
        old.insert(pk_with_row_capacity(99, 32), unrelated_image.clone());
        let old_head = insufficient.input_head();
        let old_outcomes = insufficient.clients[&CLIENT]
            .outcomes
            .iter()
            .map(|(sequence, recorded)| (*sequence, recorded.digest, recorded.outcome))
            .collect::<Vec<_>>();
        let old_outcome_count = insufficient.outcome_count;
        let old_accounted_bytes = insufficient.primary_key_bytes;
        assert_eq!(
            submit_change(
                &mut insufficient,
                1,
                2,
                pk_with_row_capacity(7, 8),
                Some(before.clone()),
                Some(after),
            ),
            Err(Error::ResourceLimit)
        );
        assert_eq!(insufficient.input_head(), old_head);
        assert_eq!(insufficient.primary_keys, old);
        assert_eq!(
            insufficient.clients[&CLIENT]
                .outcomes
                .iter()
                .map(|(sequence, recorded)| (*sequence, recorded.digest, recorded.outcome))
                .collect::<Vec<_>>(),
            old_outcomes
        );
        assert_eq!(insufficient.outcome_count, old_outcome_count);
        assert_eq!(insufficient.primary_key_bytes, old_accounted_bytes);
        assert_eq!(
            insufficient.primary_key_bytes,
            independently_counted_primary_key_bytes(&insufficient.primary_keys)
        );

        assert_eq!(
            submit_change(
                &mut insufficient,
                1,
                3,
                pk_with_row_capacity(7, 1),
                Some(before),
                Some(image(20)),
            ),
            Ok(Outcome::Accepted { position: Epoch(1) })
        );
        assert_eq!(insufficient.input_head(), Epoch(2));
        assert_eq!(
            insufficient.primary_key_bytes,
            independently_counted_primary_key_bytes(&insufficient.primary_keys)
        );
    }

    #[test]
    fn transaction_bytes_outcomes_and_sequence_window_are_bounded() {
        let mut bounded = limits();
        bounded.max_transaction_bytes = 1;
        bounded.max_outcomes = 1;
        bounded.max_sequence_span = 2;
        let mut state = Admission::new(bounded);
        state.register_generation(CLIENT, GENERATION).unwrap();

        assert_eq!(
            state.submit(tx(0, 1, vec![PkChange::new(pk(1), None, Some(image(1)))],)),
            Err(Error::ResourceLimit)
        );
        assert_eq!(state.input_head(), Epoch(0));
        assert_eq!(state.outcome_count, 0);

        bounded.max_transaction_bytes = 4096;
        bounded.max_primary_key_bytes = 1;
        state = Admission::new(bounded);
        state.register_generation(CLIENT, GENERATION).unwrap();
        assert_eq!(
            state.submit(tx(0, 1, vec![PkChange::new(pk(1), None, Some(image(1)))])),
            Err(Error::ResourceLimit)
        );
        assert_eq!(state.input_head(), Epoch(0));
        assert_eq!(state.primary_keys.len(), 0);

        bounded.max_primary_key_bytes = 4096;
        state = Admission::new(bounded);
        state.register_generation(CLIENT, GENERATION).unwrap();
        assert_eq!(
            state
                .submit(tx(0, 1, vec![PkChange::new(pk(1), None, Some(image(1)))]))
                .unwrap(),
            Outcome::Accepted { position: Epoch(0) }
        );
        assert_eq!(state.submit(tx(1, 2, vec![])), Err(Error::ResourceLimit));
        assert_eq!(state.input_head(), Epoch(1));
        assert_eq!(
            state.submit(tx(2, 3, vec![])),
            Err(Error::SequenceOutsideWindow)
        );

        state
            .advance_replay_floor(CLIENT, GENERATION, Sequence(1))
            .unwrap();
        assert_eq!(state.outcome_count, 0);
        assert_eq!(
            state.submit(tx(1, 2, vec![])).unwrap(),
            Outcome::Accepted { position: Epoch(1) }
        );
    }

    #[test]
    fn duplicate_keys_and_unchanged_images_are_recorded_rejections() {
        let mut state = admission();
        let duplicate = tx(
            0,
            1,
            vec![
                PkChange::new(pk(1), None, Some(image(1))),
                PkChange::new(pk(1), None, Some(image(2))),
            ],
        );
        let rejected = Outcome::Rejected {
            at: Epoch(0),
            reason: Rejection::DuplicatePrimaryKey,
        };
        assert_eq!(state.submit(duplicate.clone()).unwrap(), rejected);
        assert_eq!(state.submit(duplicate).unwrap(), rejected);

        assert_eq!(
            state
                .submit(tx(1, 2, vec![PkChange::new(pk(2), None, None)],))
                .unwrap(),
            Outcome::Rejected {
                at: Epoch(0),
                reason: Rejection::UnchangedImage,
            }
        );
        assert_eq!(state.input_head(), Epoch(0));
        assert_eq!(state.primary_keys.len(), 0);
    }

    #[test]
    fn client_and_change_limits_reject_before_admission() {
        let mut bounded = limits();
        bounded.max_clients = 1;
        bounded.max_changes_per_transaction = 1;
        let mut state = Admission::new(bounded);
        state.register_generation(CLIENT, GENERATION).unwrap();
        assert_eq!(
            state.register_generation(ClientId(10), GENERATION),
            Err(Error::ResourceLimit)
        );
        assert_eq!(
            state.submit(tx(
                0,
                1,
                vec![
                    PkChange::new(pk(1), None, Some(image(1))),
                    PkChange::new(pk(2), None, Some(image(2))),
                ],
            )),
            Err(Error::ResourceLimit)
        );
        assert_eq!(state.input_head(), Epoch(0));
        assert_eq!(state.outcome_count, 0);
        assert_eq!(state.primary_keys.len(), 0);
    }
}
