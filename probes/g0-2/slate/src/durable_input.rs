use futures_util::stream::BoxStream;
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_meta::{
    ClientGeneration, ClientId, DurableAdmission, DurableError, DurableLimits, Fence,
    InputIdentity, InputTransaction, Outcome, PkChange, PrimaryKey, RelationSchema, Scope,
    Sequence,
};
use slatedb::object_store::{self as os, path::Path, ObjectStore};
use std::{
    error::Error,
    fmt, io,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::sync::Mutex;

const CLIENT_A: ClientId = ClientId(9);
const CLIENT_B: ClientId = ClientId(10);
const GENERATION: ClientGeneration = ClientGeneration(1);
const RELATION: RelationId = RelationId(7);
const FENCE: Fence = Fence {
    owner_generation: 1,
    catalog_revision: 1,
    authorization_revision: 1,
};

fn scope() -> Scope {
    Scope {
        run: [1; 16],
        tenant: [2; 16],
        database: [3; 16],
        domain: [4; 16],
        stream: [5; 16],
    }
}

fn limits() -> DurableLimits {
    DurableLimits {
        admission: rock_meta::Limits {
            max_clients: 4,
            max_outcomes: 16,
            max_sequence_span: 16,
            max_changes_per_transaction: 8,
            max_transaction_bytes: 4096,
            max_primary_key_images: 8,
            max_primary_key_bytes: 4096,
        },
        max_manifest_bytes: 16 * 1024,
        max_segment_bytes: 8 * 1024,
        max_input_segments: 8,
        max_attempts: 4,
    }
}

fn relation_schema() -> RelationSchema {
    relation_schema_for(RELATION)
}

fn relation_schema_for(relation: RelationId) -> RelationSchema {
    let key = Schema::new(vec![Field {
        id: FieldId(1),
        name: "id".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let image = Schema::new(vec![Field {
        id: FieldId(2),
        name: "value".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    RelationSchema {
        relation,
        version: 1,
        key,
        image,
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

fn change(key: i64, before: Option<i64>, after: Option<i64>) -> PkChange {
    PkChange::new(
        PrimaryKey::new(RELATION, row(1, key)),
        before.map(|value| row(2, value)),
        after.map(|value| row(2, value)),
    )
}

fn transaction(client: ClientId, sequence: u64, changes: Vec<PkChange>) -> InputTransaction {
    InputTransaction {
        identity: InputIdentity {
            client,
            generation: GENERATION,
            sequence: Sequence(sequence),
        },
        fence: FENCE,
        schemas: vec![relation_schema()],
        changes,
    }
}

async fn open(
    store: Arc<dyn ObjectStore>,
    root: &Path,
    fence: Fence,
) -> Result<DurableAdmission, DurableError> {
    DurableAdmission::open(store, root.clone(), scope(), fence, limits()).await
}

async fn check_conflict_revalidation(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<(), Box<dyn Error>> {
    let root = Path::from(format!("{prefix}/root"));
    let mut initialized = open(store.clone(), &root, FENCE).await?;
    initialized
        .register_generation(CLIENT_A, GENERATION)
        .await?;
    initialized
        .register_generation(CLIENT_B, GENERATION)
        .await?;
    drop(initialized);

    let faults = Arc::new(Faults::default());
    let fault_store: Arc<dyn ObjectStore> = Arc::new(FaultStore {
        inner: store.clone(),
        root: root.to_string(),
        faults: faults.clone(),
    });
    let mut losing = open(fault_store, &root, FENCE).await?;
    let winning = open(store.clone(), &root, FENCE).await?;
    faults.arm_conflict_after_advance(
        winning,
        transaction(CLIENT_B, 0, vec![change(1, None, Some(10))]),
    );

    let stale_insert = transaction(CLIENT_A, 0, vec![change(1, None, Some(20))]);
    let expected = Outcome::Rejected {
        at: rock_core::Epoch(1),
        reason: rock_meta::Rejection::StalePreimage,
    };
    assert_eq!(losing.accept(stale_insert.clone()).await?, expected);
    assert!(faults.advanced.load(Ordering::Acquire));
    assert_eq!(losing.input_head().0, 1);
    assert_eq!(
        losing.image(&PrimaryKey::new(RELATION, row(1, 1))),
        Some(&row(2, 10))
    );

    drop(losing);
    let mut recovered = open(store, &root, FENCE).await?;
    assert_eq!(recovered.input_head().0, 1);
    assert_eq!(recovered.accept(stale_insert).await?, expected);
    assert_eq!(
        recovered.image(&PrimaryKey::new(RELATION, row(1, 1))),
        Some(&row(2, 10))
    );
    Ok(())
}

pub async fn run_fault_checks(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<(), Box<dyn Error>> {
    check_conflict_revalidation(store.clone(), &format!("{prefix}/concurrent-writers")).await?;
    let root = Path::from(format!("{prefix}/acceptance/root"));
    let faults = Arc::new(Faults::default());
    let fault_store: Arc<dyn ObjectStore> = Arc::new(FaultStore {
        inner: store.clone(),
        root: root.to_string(),
        faults: faults.clone(),
    });
    let mut state = open(fault_store, &root, FENCE).await?;
    state.register_generation(CLIENT_A, GENERATION).await?;
    state.register_generation(CLIENT_B, GENERATION).await?;

    faults.arm(FaultSite::SegmentBefore);
    assert!(matches!(
        state
            .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
            .await,
        Err(DurableError::Storage(_))
    ));
    assert_eq!(faults.delivered.load(Ordering::Relaxed), 1);
    assert_eq!(state.input_head().0, 0);
    assert_eq!(state.image(&PrimaryKey::new(RELATION, row(1, 1))), None);
    assert_eq!(
        state
            .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
            .await?,
        Outcome::Accepted {
            position: rock_core::Epoch(0)
        }
    );

    faults.arm(FaultSite::ManifestBefore);
    assert!(matches!(
        state
            .accept(transaction(CLIENT_A, 1, vec![change(2, None, Some(20))]))
            .await,
        Err(DurableError::Storage(_))
    ));
    assert_eq!(faults.delivered.load(Ordering::Relaxed), 2);
    assert_eq!(state.input_head().0, 1);
    assert_eq!(
        state
            .accept(transaction(CLIENT_A, 1, vec![change(2, None, Some(20))]))
            .await?,
        Outcome::Accepted {
            position: rock_core::Epoch(1)
        }
    );

    faults.arm(FaultSite::RootConflict);
    assert_eq!(
        state
            .accept(transaction(CLIENT_A, 2, vec![change(3, None, Some(30))]))
            .await?,
        Outcome::Accepted {
            position: rock_core::Epoch(2)
        }
    );
    assert_eq!(faults.delivered.load(Ordering::Relaxed), 3);

    let replica = open(store.clone(), &root, FENCE).await?;
    faults.arm(FaultSite::RootAfter);
    assert_eq!(
        state
            .accept(transaction(CLIENT_A, 3, vec![change(4, None, Some(40))]))
            .await?,
        Outcome::Accepted {
            position: rock_core::Epoch(3)
        }
    );
    assert_eq!(faults.delivered.load(Ordering::Relaxed), 4);
    assert_eq!(state.input_head().0, 4);

    // The first CAS commits but loses its response. A second writer advances
    // the root before reconciliation; the first identity still resolves once.
    faults.arm_after_root_and_advance(
        replica,
        transaction(CLIENT_B, 0, vec![change(5, None, Some(50))]),
    );
    assert_eq!(
        state
            .accept(transaction(CLIENT_A, 4, vec![change(6, None, Some(60))]))
            .await?,
        Outcome::Accepted {
            position: rock_core::Epoch(4)
        }
    );
    assert!(faults.advanced.load(Ordering::Relaxed));
    assert_eq!(state.input_head().0, 6);
    let reopened = open(store, &root, FENCE).await?;
    assert_eq!(reopened.input_head().0, 6);
    assert_eq!(
        reopened.image(&PrimaryKey::new(RELATION, row(1, 6))),
        Some(&row(2, 60))
    );
    Ok(())
}

pub async fn run_crash_writer(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<(), Box<dyn Error>> {
    let root = Path::from(format!("{prefix}/acceptance/root"));
    let mut state = open(store, &root, FENCE).await?;
    state.register_generation(CLIENT_A, GENERATION).await?;
    // The caller intentionally withholds both outcomes. The second CAS moves
    // the root past the first identity before this process is killed.
    let _lost_ack = state
        .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
        .await?;
    let _unrelated = state
        .accept(transaction(CLIENT_A, 1, vec![change(2, None, Some(20))]))
        .await?;
    println!("READY");
    std::io::Write::flush(&mut std::io::stdout())?;
    std::future::pending::<()>().await;
    Ok(())
}

pub async fn run_crash_recovery(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<(), Box<dyn Error>> {
    let root = Path::from(format!("{prefix}/acceptance/root"));
    let mut state = open(store, &root, FENCE).await?;
    assert_eq!(state.input_head().0, 2);
    assert_eq!(
        state.image(&PrimaryKey::new(RELATION, row(1, 1))),
        Some(&row(2, 10))
    );
    assert_eq!(
        state.image(&PrimaryKey::new(RELATION, row(1, 2))),
        Some(&row(2, 20))
    );
    assert_eq!(
        state
            .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
            .await?,
        Outcome::Accepted {
            position: rock_core::Epoch(0)
        }
    );
    assert_eq!(state.input_head().0, 2);
    println!("INPUT-RECOVERED head=2 retry=position-0");
    Ok(())
}

#[derive(Clone, Copy)]
enum FaultSite {
    SegmentBefore,
    ManifestBefore,
    RootConflict,
    RootConflictAfterAdvance,
    RootAfter,
    RootAfterAdvance,
}

#[derive(Default)]
struct Faults {
    site: std::sync::Mutex<Option<FaultSite>>,
    delivered: AtomicUsize,
    advanced: AtomicBool,
    lose_response: AtomicBool,
    advance: Mutex<Option<(DurableAdmission, InputTransaction)>>,
}

impl Faults {
    fn arm(&self, site: FaultSite) {
        *self.site.lock().unwrap() = Some(site);
    }

    fn arm_after_root_and_advance(&self, admission: DurableAdmission, input: InputTransaction) {
        *self.advance.try_lock().expect("single test writer") = Some((admission, input));
        self.arm(FaultSite::RootAfterAdvance);
    }

    fn arm_conflict_after_advance(&self, admission: DurableAdmission, input: InputTransaction) {
        *self.advance.try_lock().expect("single test writer") = Some((admission, input));
        self.arm(FaultSite::RootConflictAfterAdvance);
    }

    fn take(&self, path: &Path, root: &str) -> Option<FaultSite> {
        let mut site = self.site.lock().unwrap();
        let matches = match *site {
            Some(FaultSite::SegmentBefore) => path.as_ref().contains("/attempts/"),
            Some(FaultSite::ManifestBefore) => path.as_ref().contains("/manifests/"),
            Some(
                FaultSite::RootConflict
                | FaultSite::RootConflictAfterAdvance
                | FaultSite::RootAfter
                | FaultSite::RootAfterAdvance,
            ) => path.as_ref() == root,
            None => false,
        };
        if matches {
            site.take()
        } else {
            None
        }
    }
}

struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    root: String,
    faults: Arc<Faults>,
}

impl fmt::Debug for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultStore").finish_non_exhaustive()
    }
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "fault-store({})", self.inner)
    }
}

fn injected(path: &Path) -> os::Error {
    os::Error::Generic {
        store: "rockstream-input-fault",
        source: Box::new(io::Error::other(format!("injected fault at {path}"))),
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: os::PutPayload,
        options: os::PutOptions,
    ) -> os::Result<os::PutResult> {
        let Some(site) = self.faults.take(path, &self.root) else {
            return self.inner.put_opts(path, payload, options).await;
        };
        match site {
            FaultSite::SegmentBefore | FaultSite::ManifestBefore => {
                self.faults.delivered.fetch_add(1, Ordering::Relaxed);
                Err(injected(path))
            }
            FaultSite::RootConflict => {
                self.faults.delivered.fetch_add(1, Ordering::Relaxed);
                Err(os::Error::Precondition {
                    path: path.to_string(),
                    source: Box::new(io::Error::other("injected stale root token")),
                })
            }
            FaultSite::RootConflictAfterAdvance => {
                let (mut admission, input) = self
                    .faults
                    .advance
                    .lock()
                    .await
                    .take()
                    .ok_or_else(|| injected(path))?;
                admission
                    .accept(input)
                    .await
                    .map_err(|error| os::Error::Generic {
                        store: "rockstream-input-fault",
                        source: Box::new(io::Error::other(format!(
                            "competing root advance failed: {error:?}"
                        ))),
                    })?;
                self.faults.advanced.store(true, Ordering::Release);
                self.faults.delivered.fetch_add(1, Ordering::Relaxed);
                self.inner.put_opts(path, payload, options).await
            }
            FaultSite::RootAfter | FaultSite::RootAfterAdvance => {
                let committed = self.inner.put_opts(path, payload, options).await?;
                self.faults.delivered.fetch_add(1, Ordering::Relaxed);
                if matches!(site, FaultSite::RootAfterAdvance) {
                    self.faults.lose_response.store(true, Ordering::Release);
                }
                drop(committed);
                Err(injected(path))
            }
        }
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: os::PutMultipartOptions,
    ) -> os::Result<Box<dyn os::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: os::GetOptions) -> os::Result<os::GetResult> {
        if path.as_ref() == self.root && self.faults.lose_response.swap(false, Ordering::AcqRel) {
            if let Some((mut admission, input)) = self.faults.advance.lock().await.take() {
                admission
                    .accept(input)
                    .await
                    .map_err(|error| os::Error::Generic {
                        store: "rockstream-input-fault",
                        source: Box::new(io::Error::other(format!(
                            "root-advance hook failed: {error:?}"
                        ))),
                    })?;
                self.faults.advanced.store(true, Ordering::Release);
            }
        }
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, os::Result<Path>>,
    ) -> BoxStream<'static, os::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> os::Result<os::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: os::CopyOptions) -> os::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    fn memory() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    #[tokio::test]
    async fn accepted_head_rejects_stale_preimages_and_recovers_after_root_advance() {
        let store = memory();
        let root = Path::from("history/root");
        let mut state = open(store.clone(), &root, FENCE).await.unwrap();
        state
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();
        let original = transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]);
        assert_eq!(
            state.accept(original.clone()).await.unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(0)
            }
        );
        assert_eq!(
            state
                .accept(transaction(CLIENT_A, 1, vec![change(1, Some(1), Some(20))]))
                .await
                .unwrap(),
            Outcome::Rejected {
                at: rock_core::Epoch(1),
                reason: rock_meta::Rejection::StalePreimage,
            }
        );
        assert_eq!(
            state
                .accept(transaction(CLIENT_A, 2, vec![change(2, None, Some(20))]))
                .await
                .unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(1)
            }
        );
        assert_eq!(
            state
                .accept(transaction(CLIENT_A, 1, vec![change(1, Some(1), Some(20))]))
                .await
                .unwrap(),
            Outcome::Rejected {
                at: rock_core::Epoch(1),
                reason: rock_meta::Rejection::StalePreimage,
            }
        );
        assert_eq!(state.input_head().0, 2);
        assert_eq!(
            state.image(&PrimaryKey::new(RELATION, row(1, 1))),
            Some(&row(2, 10))
        );
        drop(state);

        let mut recovered = open(store.clone(), &root, FENCE).await.unwrap();
        assert_eq!(recovered.input_head().0, 2);
        assert_eq!(
            recovered.accept(original).await.unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(0)
            }
        );
        assert!(matches!(
            recovered
                .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(11))]))
                .await,
            Err(DurableError::Admission(rock_meta::Error::IdentityConflict))
        ));
    }

    #[tokio::test]
    async fn normalized_order_and_multirow_transactions_are_atomic() {
        let store = memory();
        let root = Path::from("multirow/root");
        let mut state = open(store.clone(), &root, FENCE).await.unwrap();
        state
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();

        let first = change(1, None, Some(10));
        let second = change(2, None, Some(20));
        let mut unordered = transaction(CLIENT_A, 0, vec![first.clone(), second.clone()]);
        unordered.changes.reverse();
        unordered.schemas = vec![relation_schema(), relation_schema_for(RelationId(8))];
        assert_eq!(
            state.accept(unordered).await.unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(0)
            }
        );
        let mut same_request_different_order =
            transaction(CLIENT_A, 0, vec![second.clone(), first.clone()]);
        same_request_different_order.schemas =
            vec![relation_schema_for(RelationId(8)), relation_schema()];
        assert_eq!(
            state.accept(same_request_different_order).await.unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(0)
            }
        );

        let mut partly_stale = transaction(
            CLIENT_A,
            1,
            vec![change(1, Some(10), Some(11)), change(2, Some(99), Some(21))],
        );
        partly_stale.changes.reverse();
        assert_eq!(
            state.accept(partly_stale).await.unwrap(),
            Outcome::Rejected {
                at: rock_core::Epoch(1),
                reason: rock_meta::Rejection::StalePreimage,
            }
        );
        assert_eq!(state.input_head().0, 1);
        assert_eq!(
            state.image(&PrimaryKey::new(RELATION, row(1, 1))),
            Some(&row(2, 10))
        );
        assert_eq!(
            state.image(&PrimaryKey::new(RELATION, row(1, 2))),
            Some(&row(2, 20))
        );
    }

    #[tokio::test]
    async fn wrong_schema_is_a_durable_rejection_and_resource_caps_do_not_advance() {
        let store = memory();
        let root = Path::from("schema-and-limits/root");
        let mut state = open(store.clone(), &root, FENCE).await.unwrap();
        state
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();
        let text_schema = Schema::new(vec![Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BinaryUtf8V1,
            nullable: false,
        }])
        .unwrap();
        let text = Row::new(&text_schema, vec![Value::Text("wrong schema".into())]).unwrap();
        let malformed = InputTransaction {
            identity: InputIdentity {
                client: CLIENT_A,
                generation: GENERATION,
                sequence: Sequence(0),
            },
            fence: FENCE,
            schemas: vec![relation_schema()],
            changes: vec![PkChange::new(
                PrimaryKey::new(RELATION, row(1, 1)),
                None,
                Some(text),
            )],
        };
        assert_eq!(
            state.accept(malformed.clone()).await.unwrap(),
            Outcome::Rejected {
                at: rock_core::Epoch(0),
                reason: rock_meta::Rejection::SchemaMismatch,
            }
        );
        drop(state);
        let mut state = open(store.clone(), &root, FENCE).await.unwrap();
        assert_eq!(
            state.accept(malformed).await.unwrap(),
            Outcome::Rejected {
                at: rock_core::Epoch(0),
                reason: rock_meta::Rejection::SchemaMismatch,
            }
        );
        assert_eq!(state.input_head().0, 0);
        assert!(state.image(&PrimaryKey::new(RELATION, row(1, 1))).is_none());

        let capped = DurableLimits {
            max_input_segments: 1,
            ..limits()
        };
        let root = Path::from("segment-cap/root");
        let mut capped_state = DurableAdmission::open(store, root, scope(), FENCE, capped)
            .await
            .unwrap();
        capped_state
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();
        capped_state
            .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
            .await
            .unwrap();
        let revision = capped_state.revision();
        assert!(matches!(
            capped_state
                .accept(transaction(CLIENT_A, 1, vec![change(2, None, Some(20))]))
                .await,
            Err(DurableError::ResourceLimit)
        ));
        assert_eq!(capped_state.input_head().0, 1);
        assert_eq!(capped_state.revision(), revision);
        assert!(capped_state
            .image(&PrimaryKey::new(RELATION, row(1, 2)))
            .is_none());
    }

    #[tokio::test]
    async fn fences_generations_and_replay_floors_survive_reopen() {
        let store = memory();
        let root = Path::from("fences/root");
        let mut state = open(store.clone(), &root, FENCE).await.unwrap();
        state
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();
        state
            .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
            .await
            .unwrap();
        state
            .advance_replay_floor(CLIENT_A, GENERATION, Sequence(1))
            .await
            .unwrap();
        state
            .register_generation(CLIENT_A, ClientGeneration(2))
            .await
            .unwrap();
        drop(state);

        let mut current = open(store.clone(), &root, FENCE).await.unwrap();
        assert!(matches!(
            current
                .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
                .await,
            Err(DurableError::Admission(rock_meta::Error::Expired))
        ));
        let newer_fence = Fence {
            owner_generation: 2,
            catalog_revision: 2,
            authorization_revision: 2,
        };
        current.advance_fence(newer_fence).await.unwrap();
        assert!(matches!(
            current
                .accept(transaction(CLIENT_A, 1, vec![change(2, None, Some(20))]))
                .await,
            Err(DurableError::Fenced)
        ));
        let mut next_generation = transaction(CLIENT_A, 1, vec![change(2, None, Some(20))]);
        next_generation.identity.generation = ClientGeneration(2);
        next_generation.fence = newer_fence;
        assert_eq!(
            current.accept(next_generation).await.unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(1)
            }
        );
        drop(current);
        assert!(matches!(
            open(store.clone(), &root, FENCE).await,
            Err(DurableError::Fenced)
        ));
        let current = open(store.clone(), &root, newer_fence).await.unwrap();
        assert_eq!(current.input_head().0, 2);
        let wrong_scope = Scope {
            tenant: [99; 16],
            ..scope()
        };
        assert!(matches!(
            DurableAdmission::open(store, root, wrong_scope, FENCE, limits()).await,
            Err(DurableError::WrongScope)
        ));
    }

    #[tokio::test]
    async fn response_loss_is_reconciled_after_another_root_advance() {
        let store = memory();
        let root = Path::from("response-loss/root");
        let faults = Arc::new(Faults::default());
        let fault_store: Arc<dyn ObjectStore> = Arc::new(FaultStore {
            inner: store.clone(),
            root: root.to_string(),
            faults: faults.clone(),
        });
        let mut first = open(fault_store, &root, FENCE).await.unwrap();
        first
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();
        first
            .register_generation(CLIENT_B, GENERATION)
            .await
            .unwrap();
        let second = open(store.clone(), &root, FENCE).await.unwrap();
        faults.arm_after_root_and_advance(
            second,
            transaction(CLIENT_B, 0, vec![change(2, None, Some(20))]),
        );
        assert_eq!(
            first
                .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
                .await
                .unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(0)
            }
        );
        assert!(faults.advanced.load(Ordering::Acquire));
        let recovered = open(store, &root, FENCE).await.unwrap();
        assert_eq!(recovered.input_head().0, 2);
        assert_eq!(
            recovered.image(&PrimaryKey::new(RELATION, row(1, 1))),
            Some(&row(2, 10))
        );
        assert_eq!(
            recovered.image(&PrimaryKey::new(RELATION, row(1, 2))),
            Some(&row(2, 20))
        );
    }

    #[tokio::test]
    async fn upload_manifest_cas_and_lost_response_faults_preserve_acceptance() {
        run_fault_checks(memory(), "faults")
            .await
            .expect("fault-boundary acceptance checks");
    }

    #[tokio::test]
    async fn cas_conflict_revalidates_against_the_competing_accepted_image() {
        check_conflict_revalidation(memory(), "concurrent-writers")
            .await
            .expect("concurrent writer conflict must be refreshed and revalidated");
    }

    #[tokio::test]
    async fn exhausted_cas_retries_report_conflict_without_advancing_the_head() {
        let store = memory();
        let root = Path::from("retry-cap/root");
        let faults = Arc::new(Faults::default());
        let fault_store: Arc<dyn ObjectStore> = Arc::new(FaultStore {
            inner: store,
            root: root.to_string(),
            faults: faults.clone(),
        });
        let one_attempt = DurableLimits {
            max_attempts: 1,
            ..limits()
        };
        let mut state = DurableAdmission::open(fault_store, root, scope(), FENCE, one_attempt)
            .await
            .unwrap();
        state
            .register_generation(CLIENT_A, GENERATION)
            .await
            .unwrap();
        faults.arm(FaultSite::RootConflict);
        assert!(matches!(
            state
                .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
                .await,
            Err(DurableError::Conflict)
        ));
        assert_eq!(state.input_head().0, 0);
        assert_eq!(
            state
                .accept(transaction(CLIENT_A, 0, vec![change(1, None, Some(10))]))
                .await
                .unwrap(),
            Outcome::Accepted {
                position: rock_core::Epoch(0)
            }
        );
    }
}
