//! PostgreSQL wire serving for one durably named result view.

#[cfg(all(feature = "test-publication-gate", not(debug_assertions)))]
compile_error!("test-publication-gate must not be enabled when debug assertions are disabled");

use async_trait::async_trait;
use futures_util::{Sink, StreamExt, stream::FuturesUnordered};
use pgwire::{
    api::{
        ClientInfo, ClientPortalStore, ConnectionManager, NoopHandler, PgWireConnectionState, Type,
        auth::mechanism::AuthMechanismFactory,
        auth::{AuthDriver, AuthOutcome, DefaultServerParameterProvider, StartupHandler},
        cancel::DefaultCancelHandler,
        portal::Portal,
        query::{ExtendedQueryHandler, SimpleQueryHandler},
        results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag},
        stmt::QueryParser,
    },
    error::{ErrorInfo, PgWireError, PgWireResult, SEVERITY_ERROR, SEVERITY_FATAL},
    messages::{
        PgWireBackendMessage, PgWireFrontendMessage, data::DataRow, extendedquery::Execute,
    },
    tokio::server::{negotiate_tls, process_error, process_message},
};
use rock_core::{Field, FieldId, LogicalType, Row, Schema, Value};
use rock_meta::{
    AuthorizationPolicy, CatalogPrivilege, ClientGeneration, ClientId, DurableError, InputIdentity,
    InputTransaction, Outcome, PkChange, PrimaryKey, QuarantineCode, ReadPinId, RelationSchema,
    ReplayState, Sequence, SourceTransactionIdentity, ViewId, relation_schemas_match,
};
use rock_runtime::{
    AcceptResult, DurableCatalogReader, DurableJoinCount, DurableViewReader, PinnedResult,
    RuntimeError, WriteToken,
};
use sqlparser::{
    ast::{
        AssignmentTarget, BinaryOperator, Expr, FromTable, FunctionArg, FunctionArgExpr,
        FunctionArguments, GroupByExpr, Ident, Insert, ObjectName, ObjectNamePart, ObjectType,
        Query, Select, SelectItem, Set, SetExpr, Statement, TableFactor, TableObject,
        TransactionAccessMode, TransactionMode, Update, Value as SqlValue,
    },
    dialect::PostgreSqlDialect,
    parser::Parser,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Semaphore, mpsc, oneshot},
    time,
};

#[cfg(any(test, feature = "test-publication-gate"))]
use tokio::sync::Notify;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_STATEMENTS_PER_QUERY: usize = 16;
const MAX_RESULT_ROWS: usize = 128;
const MAX_RESULT_BYTES: usize = 64 * 1024;
const CATALOG_ID_HEX_BYTES: usize = 32;
const CATALOG_ROW_FRAMING_BYTES: usize = 40;
static NEXT_READ_PIN: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct InputTable {
    pub name: String,
    pub schema: RelationSchema,
}

#[derive(Clone, Debug)]
pub struct PgWireConfig {
    pub principal: String,
    pub authorization: AuthorizationPolicy,
    pub schema_id: rock_meta::SchemaId,
    pub schema_name: String,
    pub view_name: String,
    pub group_id: rock_meta::PublicationGroupId,
    pub view_id: ViewId,
    pub client_id: ClientId,
    pub generation: ClientGeneration,
    pub tables: [InputTable; 2],
    pub max_connections: usize,
    pub allow_view_drop: bool,
    pub max_statement_bytes: usize,
    pub max_transaction_changes: usize,
    pub max_transaction_bytes: usize,
    /// Must be between 1 and 128, inclusive.
    pub max_result_rows: usize,
    /// Must be between 1 and 64 KiB, inclusive.
    pub max_result_bytes: usize,
    pub statement_timeout: Duration,
}

pub struct PgWireServer<'plan, A> {
    state: Arc<ServerState<'plan>>,
    startup: Arc<A>,
    pin_release_rx: Mutex<mpsc::Receiver<PendingPinRelease>>,
    operation_rx: Mutex<mpsc::Receiver<PendingOperation>>,
    #[cfg(any(test, feature = "test-publication-gate"))]
    publication_gate: Option<Arc<TestPublicationGate>>,
    #[cfg(feature = "test-publication-gate")]
    source_publication_gate: Option<Arc<TestPublicationGate>>,
    #[cfg(feature = "test-publication-gate")]
    cgroup_oom_gate: Option<Arc<TestCgroupOomGate>>,
}

/// Bounded ingress for a source connector sharing the pgwire server's runtime owner.
/// Register the source generation before its first transaction and call while `serve` is active.
pub struct SourceAdmissionHandle {
    operation_tx: mpsc::Sender<PendingOperation>,
    operation_slots: Arc<Semaphore>,
    group_id: rock_meta::PublicationGroupId,
    view_id: ViewId,
    write_client_id: ClientId,
}

impl SourceAdmissionHandle {
    fn reserve_operation(&self) -> Result<tokio::sync::OwnedSemaphorePermit, ServerError> {
        self.operation_slots
            .clone()
            .try_acquire_owned()
            .map_err(|error| match error {
                tokio::sync::TryAcquireError::NoPermits => ServerError::ServiceBusy,
                tokio::sync::TryAcquireError::Closed => ServerError::ServiceStopping,
            })
    }

    /// Register this source incarnation through the server's runtime owner.
    pub async fn register_generation(
        &self,
        source: ClientId,
        incarnation: ClientGeneration,
    ) -> Result<(), ServerError> {
        if source == self.write_client_id {
            return Err(ServerError::InvalidConfig(
                "source identity must differ from the pgwire write client",
            ));
        }
        let permit = self.reserve_operation()?;
        let (response, receiver) = oneshot::channel();
        self.operation_tx
            .send(PendingOperation::SourceRegister(PendingSourceRegister {
                source,
                incarnation,
                local_writer: self.write_client_id,
                response,
                _permit: permit,
            }))
            .await
            .map_err(|_| ServerError::ServiceStopping)?;
        receiver
            .await
            .map_err(|_| ServerError::ServiceStopping)?
            .map_err(ServerError::Runtime)
    }

    /// Read the latest accepted position for this source from the bounded durable input log.
    pub async fn latest_accepted_source_transaction(
        &self,
        source: ClientId,
        incarnation: ClientGeneration,
    ) -> Result<Option<SourceTransactionIdentity>, ServerError> {
        let permit = self.reserve_operation()?;
        let (response, receiver) = oneshot::channel();
        self.operation_tx
            .send(PendingOperation::SourceProgress(PendingSourceProgress {
                source,
                incarnation,
                response,
                _permit: permit,
            }))
            .await
            .map_err(|_| ServerError::ServiceStopping)?;
        receiver
            .await
            .map_err(|_| ServerError::ServiceStopping)?
            .map_err(ServerError::Runtime)
    }

    /// Durably admit one complete transaction without waiting for view publication.
    /// The source may acknowledge upstream only after this returns `Accepted`.
    /// Serialize source positions and bound decoded changes before calling.
    pub async fn accept_transaction(
        &self,
        source_transaction: SourceTransactionIdentity,
        schemas: Vec<RelationSchema>,
        changes: Vec<PkChange>,
    ) -> Result<AcceptResult, ServerError> {
        if source_transaction.source == self.write_client_id {
            return Err(ServerError::InvalidConfig(
                "source identity must differ from the pgwire write client",
            ));
        }
        let permit = self.reserve_operation()?;
        let (response, receiver) = oneshot::channel();
        self.operation_tx
            .send(PendingOperation::SourceCommit(PendingSourceCommit {
                source_transaction,
                schemas,
                changes,
                response,
                _permit: permit,
            }))
            .await
            .map_err(|_| ServerError::ServiceStopping)?;
        receiver
            .await
            .map_err(|_| ServerError::ServiceStopping)?
            .map_err(ServerError::Runtime)
    }

    /// Wait for the accepted token to publish before admitting a later source transaction.
    pub async fn wait_for_publication(&self, token: WriteToken) -> Result<(), ServerError> {
        let permit = self.reserve_operation()?;
        let (response, receiver) = oneshot::channel();
        self.operation_tx
            .send(PendingOperation::Wait(PendingWait {
                group_id: self.group_id,
                view_id: self.view_id,
                token,
                response,
                _permit: permit,
            }))
            .await
            .map_err(|_| ServerError::ServiceStopping)?;
        let pinned = receiver
            .await
            .map_err(|_| ServerError::ServiceStopping)?
            .map_err(ServerError::Runtime)?;
        drop(pinned);
        Ok(())
    }
}

#[cfg(any(test, feature = "test-publication-gate"))]
#[derive(Default)]
struct TestPublicationGate {
    accepted: Notify,
    resume: Notify,
    #[cfg(feature = "test-publication-gate")]
    directory: Option<std::path::PathBuf>,
}

#[cfg(any(test, feature = "test-publication-gate"))]
impl TestPublicationGate {
    async fn hold_after_accept(&self) {
        #[cfg(feature = "test-publication-gate")]
        if let Some(directory) = &self.directory {
            let pending = directory.join("publication-pending");
            let release = directory.join("publication-release");
            std::fs::write(&pending, b"accepted").expect("write test publication-pending marker");
            while !release.exists() {
                time::sleep(Duration::from_millis(10)).await;
            }
            return;
        }
        self.resume.notified().await;
    }
}

#[cfg(feature = "test-publication-gate")]
struct TestCgroupOomGate {
    directory: std::path::PathBuf,
}

#[cfg(feature = "test-publication-gate")]
impl TestCgroupOomGate {
    async fn exhaust_after_accept(&self) -> ! {
        use std::time::Duration;

        std::fs::write(self.directory.join("accepted-before-response"), b"accepted")
            .expect("write cgroup OOM acceptance marker");
        let trigger = self.directory.join("exhaust-memory");
        tokio::time::timeout(Duration::from_secs(60), async {
            while !trigger.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cgroup OOM test was not triggered");

        let mut retained = Vec::new();
        loop {
            retained.push(vec![0xa5; 8 * 1024 * 1024]);
            std::hint::black_box(&retained);
        }
    }
}

struct ServerState<'plan> {
    runtime: Mutex<DurableJoinCount<'plan>>,
    reader: Option<DurableViewReader>,
    catalog_reader: DurableCatalogReader,
    drop_supported: bool,
    config: PgWireConfig,
    authorization: AuthorizationPolicy,
    view_schema: Option<Schema>,
    pin_release_tx: mpsc::Sender<PendingPinRelease>,
    operation_tx: mpsc::Sender<PendingOperation>,
    operation_slots: Arc<Semaphore>,
    pin_cleanup_slots: Arc<Semaphore>,
    #[cfg(test)]
    pin_cleanup_started: Notify,
}

enum PendingOperation {
    Wait(PendingWait),
    Commit(PendingCommit),
    SourceCommit(PendingSourceCommit),
    SourceRegister(PendingSourceRegister),
    SourceProgress(PendingSourceProgress),
    Pin(PendingPin),
}

struct PendingWait {
    group_id: rock_meta::PublicationGroupId,
    view_id: ViewId,
    token: WriteToken,
    response: oneshot::Sender<Result<PinnedResult, RuntimeError>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct PendingCommit {
    input: InputTransaction,
    response: oneshot::Sender<Result<AcceptResult, RuntimeError>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct PendingSourceCommit {
    source_transaction: SourceTransactionIdentity,
    schemas: Vec<RelationSchema>,
    changes: Vec<PkChange>,
    response: oneshot::Sender<Result<AcceptResult, RuntimeError>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct PendingSourceRegister {
    source: ClientId,
    incarnation: ClientGeneration,
    local_writer: ClientId,
    response: oneshot::Sender<Result<(), RuntimeError>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct PendingSourceProgress {
    source: ClientId,
    incarnation: ClientGeneration,
    response: oneshot::Sender<Result<Option<SourceTransactionIdentity>, RuntimeError>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

struct PendingPin {
    group_id: rock_meta::PublicationGroupId,
    view_id: ViewId,
    pin_id: ReadPinId,
    response: oneshot::Sender<Result<(ServerReadPin, rock_core::Epoch), RuntimeError>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    cleanup_permit: tokio::sync::OwnedSemaphorePermit,
}

struct PendingPinRelease {
    pin_id: ReadPinId,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl<'plan, A> PgWireServer<'plan, A>
where
    A: AuthMechanismFactory<String> + 'static,
{
    pub async fn new(
        mut runtime: DurableJoinCount<'plan>,
        config: PgWireConfig,
        startup: A,
    ) -> Result<Self, ServerError> {
        validate_config(&config)?;
        if config
            .tables
            .iter()
            .any(|table| !runtime.input_schemas().contains(&table.schema))
            || config.tables[0].schema.relation == config.tables[1].schema.relation
        {
            return Err(ServerError::InvalidConfig(
                "input tables do not match the runtime schemas",
            ));
        }
        let catalog = runtime.catalog_snapshot().await?;
        let binding = catalog.views.iter().find(|view| {
            !view.dropped
                && view.schema_id == config.schema_id
                && view.schema_name == config.schema_name
                && view.name == config.view_name
        });
        let active_view = binding.is_some_and(|view| {
            catalog
                .schemas
                .iter()
                .any(|schema| schema.id == view.schema_id && !schema.dropped)
                && view.group_id == config.group_id
                && view.view_id == config.view_id
                && view.schema_id == config.schema_id
        });
        let dropped_view = catalog.views.iter().any(|view| {
            view.dropped
                && view.schema_name == config.schema_name
                && view.name == config.view_name
                && view.group_id == config.group_id
                && view.view_id == config.view_id
                && view.schema_id == config.schema_id
                && catalog.schemas.iter().any(|schema| {
                    schema.id == view.schema_id
                        && schema.name == config.schema_name
                        && !schema.dropped
                })
        }) && catalog.views.iter().all(|view| view.dropped);
        if !active_view && !dropped_view {
            return Err(ServerError::InvalidConfig(
                "named view does not match the durable catalog",
            ));
        }
        let authorization = runtime
            .configure_authorization(&config.authorization)
            .await?;
        runtime
            .register_generation(config.client_id, config.generation)
            .await?;
        let (reader, view_schema) = if active_view {
            let reader = runtime.reader_for_view(config.group_id, config.view_id)?;
            let initial = reader.pin_latest().await?.read().await?;
            (Some(reader), Some(initial.schema))
        } else {
            (None, None)
        };
        let drop_supported = reader
            .as_ref()
            .is_some_and(DurableViewReader::is_single_view_group);
        let catalog_reader = runtime.catalog_reader();
        let (pin_release_tx, pin_release_rx) = mpsc::channel(config.max_connections);
        let (operation_tx, operation_rx) = mpsc::channel(config.max_connections);
        let operation_slots = Arc::new(Semaphore::new(config.max_connections));
        let pin_cleanup_slots = Arc::new(Semaphore::new(config.max_connections));
        Ok(Self {
            state: Arc::new(ServerState {
                runtime: Mutex::new(runtime),
                reader,
                catalog_reader,
                drop_supported,
                config,
                authorization: authorization.policy,
                view_schema,
                pin_release_tx,
                operation_tx,
                operation_slots,
                pin_cleanup_slots,
                #[cfg(test)]
                pin_cleanup_started: Notify::new(),
            }),
            startup: Arc::new(startup),
            pin_release_rx: Mutex::new(pin_release_rx),
            operation_rx: Mutex::new(operation_rx),
            #[cfg(any(test, feature = "test-publication-gate"))]
            publication_gate: None,
            #[cfg(feature = "test-publication-gate")]
            source_publication_gate: None,
            #[cfg(feature = "test-publication-gate")]
            cgroup_oom_gate: None,
        })
    }

    /// Return a source ingress handle sharing this server's bounded mutation queue.
    pub fn source_admission_handle(&self) -> SourceAdmissionHandle {
        SourceAdmissionHandle {
            operation_tx: self.state.operation_tx.clone(),
            operation_slots: self.state.operation_slots.clone(),
            group_id: self.state.config.group_id,
            view_id: self.state.config.view_id,
            write_client_id: self.state.config.client_id,
        }
    }

    /// Hold the first accepted input before publication for an executable-level recovery test.
    #[cfg(feature = "test-publication-gate")]
    pub fn pause_publication_after_accept_for_test(
        mut self,
        directory: std::path::PathBuf,
    ) -> Self {
        self.publication_gate = Some(Arc::new(TestPublicationGate {
            accepted: Notify::new(),
            resume: Notify::new(),
            directory: Some(directory),
        }));
        self
    }

    /// Hold the next admitted source transaction before its WAL feedback in an executable test.
    #[cfg(feature = "test-publication-gate")]
    pub fn pause_source_after_accept_for_test(mut self, directory: std::path::PathBuf) -> Self {
        self.source_publication_gate = Some(Arc::new(TestPublicationGate {
            accepted: Notify::new(),
            resume: Notify::new(),
            directory: Some(directory),
        }));
        self
    }

    /// Force the configured cgroup to terminate this executable after durable admission.
    #[cfg(feature = "test-publication-gate")]
    pub fn exhaust_cgroup_after_accept_for_test(
        mut self,
        directory: std::path::PathBuf,
    ) -> io::Result<Self> {
        let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max")?;
        if limit.trim() == "max" || limit.trim().parse::<u64>().unwrap_or_default() == 0 {
            return Err(io::Error::other(
                "cgroup OOM test requires a finite memory.max",
            ));
        }
        self.cgroup_oom_gate = Some(Arc::new(TestCgroupOomGate { directory }));
        Ok(self)
    }

    /// Serve concurrent connections within the configured in-flight limit.
    pub async fn serve(&self, listener: TcpListener) -> io::Result<()> {
        let manager = Arc::new(ConnectionManager::new());
        let startup = Arc::new(ServerStartup {
            auth: self.startup.clone(),
            principals: self
                .state
                .authorization
                .principals
                .iter()
                .map(|principal| principal.name.clone())
                .collect(),
            owner_principal: self.state.authorization.owner_principal.clone(),
            client_id: self.state.config.client_id,
            generation: self.state.config.generation,
            driver: AuthDriver::new(DefaultServerParameterProvider::default())
                .with_connection_manager(manager.clone()),
        });
        let query = Arc::new(QueryHandler {
            state: self.state.clone(),
        });
        let cancel = Arc::new(DefaultCancelHandler::new(manager));
        let mut pin_release_rx = self.pin_release_rx.lock().await;
        let mut operation_rx = self.operation_rx.lock().await;
        let mut connections: FuturesUnordered<
            Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>>,
        > = FuturesUnordered::new();
        let mut pending_operations: FuturesUnordered<
            Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'plan>>,
        > = FuturesUnordered::new();
        #[cfg(any(test, feature = "test-publication-gate"))]
        let publication_gate = self.publication_gate.clone();
        #[cfg(feature = "test-publication-gate")]
        let source_publication_gate = self.source_publication_gate.clone();
        #[cfg(feature = "test-publication-gate")]
        let cgroup_oom_gate = self.cgroup_oom_gate.clone();
        loop {
            tokio::select! {
                request = operation_rx.recv() => {
                    if let Some(request) = request {
                        let state = self.state.clone();
                        #[cfg(any(test, feature = "test-publication-gate"))]
                        let publication_gate = publication_gate.clone();
                        #[cfg(feature = "test-publication-gate")]
                        let source_publication_gate = source_publication_gate.clone();
                        #[cfg(feature = "test-publication-gate")]
                        let cgroup_oom_gate = cgroup_oom_gate.clone();
                        pending_operations.push(Box::pin(async move {
                            match request {
                                PendingOperation::Wait(request) => {
                                    #[cfg(feature = "test-publication-gate")]
                                    if let Some(gate) = publication_gate.clone() {
                                        let unpublished = {
                                            let runtime = state.runtime.lock().await;
                                            request
                                                .token
                                                .position
                                                .checked_next()
                                                .zip(runtime.status_for(request.group_id).ok())
                                                .is_some_and(|(requested, status)| {
                                                    status.computed_upper >= requested
                                                        && status.published_upper < requested
                                                })
                                        };
                                        if unpublished {
                                            if let Some(directory) = &gate.directory {
                                                std::fs::write(
                                                    directory.join("publication-wait-pending"),
                                                    b"waiting",
                                                )
                                                .expect("write test publication-wait-pending marker");
                                            }
                                            gate.accepted.notify_one();
                                            gate.hold_after_accept().await;
                                        }
                                    }
                                    let result = state.runtime.lock().await.wait_for_view_publication(
                                        request.group_id,
                                        request.view_id,
                                        request.token,
                                    ).await;
                                    let _ = request.response.send(result);
                                }
                                PendingOperation::Commit(request) => {
                                    let mut runtime = state.runtime.lock().await;
                                    let result = runtime.accept(request.input).await;
                                    let accepted_token = match &result {
                                        Ok(AcceptResult::Accepted(token)) => Some(*token),
                                        Ok(AcceptResult::Rejected(_)) | Err(_) => None,
                                    };
                                    #[cfg(feature = "test-publication-gate")]
                                    if accepted_token.is_some()
                                        && let Some(gate) = cgroup_oom_gate
                                    {
                                        drop(runtime);
                                        gate.exhaust_after_accept().await;
                                    }
                                    let _ = request.response.send(result);
                                    if let Some(token) = accepted_token {
                                        #[cfg(any(test, feature = "test-publication-gate"))]
                                        match publication_gate {
                                            Some(gate) => {
                                                drop(runtime);
                                                gate.accepted.notify_one();
                                                gate.hold_after_accept().await;
                                                let mut runtime = state.runtime.lock().await;
                                                let _ = runtime
                                                    .wait_for_view_publication(
                                                        state.config.group_id,
                                                        state.config.view_id,
                                                        token,
                                                    )
                                                    .await;
                                            }
                                            None => {
                                                let _ = runtime
                                                    .wait_for_view_publication(
                                                        state.config.group_id,
                                                        state.config.view_id,
                                                        token,
                                                    )
                                                    .await;
                                            }
                                        }
                                        #[cfg(not(any(test, feature = "test-publication-gate")))]
                                        let _ = runtime
                                            .wait_for_view_publication(
                                                state.config.group_id,
                                                state.config.view_id,
                                                token,
                                            )
                                            .await;
                                    }
                                }
                                PendingOperation::SourceCommit(request) => {
                                    let result = {
                                        let mut runtime = state.runtime.lock().await;
                                        runtime
                                            .accept_source_transaction(
                                                request.source_transaction,
                                                request.schemas,
                                                request.changes,
                                            )
                                            .await
                                    };
                                    #[cfg(feature = "test-publication-gate")]
                                    if matches!(&result, Ok(AcceptResult::Accepted(_)))
                                        && source_publication_gate.as_ref().is_some_and(|gate| {
                                            gate.directory.as_ref().is_some_and(|directory| {
                                                directory.join("source-publication-gate").is_file()
                                            })
                                        })
                                        && let Some(gate) = source_publication_gate.clone()
                                    {
                                        gate.accepted.notify_one();
                                        gate.hold_after_accept().await;
                                    }
                                    let _ = request.response.send(result);
                                }
                                PendingOperation::SourceRegister(request) => {
                                    let result = state.runtime.lock().await.register_source_generation(
                                        request.source,
                                        request.incarnation,
                                        request.local_writer,
                                    ).await;
                                    let _ = request.response.send(result);
                                }
                                PendingOperation::SourceProgress(request) => {
                                    let result = state.runtime.lock().await.latest_source_transaction(
                                        request.source,
                                        request.incarnation,
                                    ).await;
                                    let _ = request.response.send(result);
                                }
                                PendingOperation::Pin(request) => {
                                    let pin_result = state.runtime.lock().await.pin_view_latest_durably(
                                        request.group_id,
                                        request.view_id,
                                        request.pin_id,
                                    ).await;
                                    let result = match pin_result {
                                        Ok((pinned, upper)) => Ok((
                                            ServerReadPin {
                                                pin_id: Some(request.pin_id),
                                                pinned,
                                                release_tx: state.pin_release_tx.clone(),
                                                cleanup_permit: Some(request.cleanup_permit),
                                            },
                                            upper,
                                        )),
                                        Err(error) => {
                                            if matches!(
                                                &error,
                                                RuntimeError::Metadata(error)
                                                    if matches!(error.as_ref(), DurableError::OutcomeUnknown)
                                            ) {
                                                let _ = state.pin_release_tx.send(PendingPinRelease {
                                                    pin_id: request.pin_id,
                                                    _permit: request.cleanup_permit,
                                                }).await;
                                            }
                                            Err(error)
                                        }
                                    };
                                    let _ = request.response.send(result);
                                }
                            }
                            Ok(())
                        }));
                    }
                }
                result = pending_operations.next(), if !pending_operations.is_empty() => {
                    if let Some(Err(error)) = result {
                        return Err(error);
                    }
                }
                release = pin_release_rx.recv() => {
                    if let Some(release) = release {
                        let state = self.state.clone();
                        pending_operations.push(Box::pin(async move {
                            let _permit = release._permit;
                            #[cfg(test)]
                            state.pin_cleanup_started.notify_one();
                            state.runtime.lock().await.release_read_pin(release.pin_id).await
                                .map_err(|error| io::Error::other(format!("read pin release failed: {error:?}")))?;
                            Ok(())
                        }));
                    }
                }
                accepted = listener.accept(), if connections.len() < self.state.config.max_connections => {
                    let (stream, _) = accepted?;
                    connections.push(Box::pin(process_connection(
                        stream,
                        startup.clone(),
                        query.clone(),
                        cancel.clone(),
                    )));
                }
                result = connections.next(), if !connections.is_empty() => {
                    if let Some(Err(error)) = result
                        && error.kind() == io::ErrorKind::Interrupted
                    {
                        continue;
                    }
                }
            }
        }
    }
}

fn validate_config(config: &PgWireConfig) -> Result<(), ServerError> {
    if config.principal.is_empty()
        || config.principal != config.authorization.owner_principal
        || config.schema_name.is_empty()
        || config.view_name.is_empty()
        || config.tables.iter().any(|table| table.name.is_empty())
        || config.tables[0].name == config.tables[1].name
        || config
            .authorization
            .grants
            .iter()
            .any(|grant| grant.schema_id != config.schema_id || grant.view_id != config.view_id)
        || config.max_connections == 0
        || config.max_statement_bytes == 0
        || config.max_transaction_changes == 0
        || config.max_transaction_bytes == 0
        || config.max_result_rows == 0
        || config.max_result_rows > MAX_RESULT_ROWS
        || config.max_result_bytes == 0
        || config.max_result_bytes > MAX_RESULT_BYTES
        || config.statement_timeout.is_zero()
        || config.tables.iter().any(|table| {
            table.schema.key.fields().is_empty()
                || table.schema.key.fields().iter().any(|key| {
                    !table
                        .schema
                        .image
                        .fields()
                        .iter()
                        .any(|field| field.id == key.id)
                })
        })
    {
        return Err(ServerError::InvalidConfig(
            "server limits, names, or primary keys are invalid",
        ));
    }
    Ok(())
}

async fn process_connection<A>(
    stream: tokio::net::TcpStream,
    startup: Arc<ServerStartup<A>>,
    query: Arc<QueryHandler<'_>>,
    cancel: Arc<DefaultCancelHandler>,
) -> io::Result<()>
where
    A: AuthMechanismFactory<String> + 'static,
{
    let negotiated = time::timeout(
        STARTUP_TIMEOUT,
        negotiate_tls::<ParsedStatement>(stream, None),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "pgwire startup timed out"))??;
    let Some(mut socket) = negotiated else {
        return Ok(());
    };
    loop {
        let message = if matches!(
            socket.state(),
            PgWireConnectionState::AwaitingStartup
                | PgWireConnectionState::AuthenticationInProgress
        ) {
            match time::timeout(STARTUP_TIMEOUT, socket.next()).await {
                Ok(message) => message,
                Err(_) => break,
            }
        } else {
            socket.next().await
        };
        let Some(Ok(message)) = message else {
            break;
        };
        if matches!(message, PgWireFrontendMessage::Terminate(_)) {
            break;
        }
        let is_extended = match socket.state() {
            PgWireConnectionState::CopyInProgress(is_extended) => is_extended,
            _ => message.is_extended_query(),
        };
        let is_cancel = matches!(message, PgWireFrontendMessage::CancelRequest(_));
        if let Err(error) = process_message(
            message,
            &mut socket,
            startup.clone(),
            query.clone(),
            query.clone(),
            Arc::new(NoopHandler),
            cancel.clone(),
        )
        .await
        {
            let fatal = error.is_fatal();
            process_error(&mut socket, error, is_extended).await?;
            if fatal || is_cancel {
                break;
            }
        } else if is_cancel {
            break;
        }
    }
    Ok(())
}

struct ServerStartup<A> {
    auth: Arc<A>,
    principals: BTreeSet<String>,
    owner_principal: String,
    client_id: ClientId,
    generation: ClientGeneration,
    driver: AuthDriver<DefaultServerParameterProvider, String>,
}

struct AuthenticatedPgWireClient {
    principal: String,
    client_id: ClientId,
    generation: ClientGeneration,
    owner: bool,
}

#[async_trait]
impl<A> StartupHandler for ServerStartup<A>
where
    A: AuthMechanismFactory<String>,
{
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let outcome = match (client.state(), message) {
            (PgWireConnectionState::AwaitingStartup, PgWireFrontendMessage::Startup(startup)) => {
                pgwire::api::auth::protocol_negotiation(client, &startup).await?;
                pgwire::api::auth::save_startup_parameters_to_metadata(client, &startup);
                self.driver
                    .begin_authentication(client, self.auth.create())
                    .await
            }
            (
                PgWireConnectionState::AuthenticationInProgress,
                PgWireFrontendMessage::PasswordMessageFamily(message),
            ) => self.driver.advance_authentication(client, message).await,
            _ => return Err(self.authentication_failed()),
        }
        .map_err(|_| self.authentication_failed())?;

        match outcome {
            AuthOutcome::InProgress => Ok(()),
            AuthOutcome::Authenticated {
                identity,
                final_message,
            } => {
                self.complete_authentication(client, identity, final_message)
                    .await
            }
        }
    }
}

impl<A> ServerStartup<A> {
    fn authentication_failed(&self) -> PgWireError {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            SEVERITY_FATAL.to_owned(),
            "28P01".to_owned(),
            "authentication failed".to_owned(),
        )))
    }

    async fn complete_authentication<C>(
        &self,
        client: &mut C,
        identity: Option<String>,
        final_message: Option<pgwire::messages::startup::Authentication>,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some(principal) = identity.filter(|identity| {
            self.principals.contains(identity) && client.metadata().get("user") == Some(identity)
        }) else {
            return Err(self.authentication_failed());
        };
        let owner = principal == self.owner_principal;
        client
            .session_extensions()
            .insert(AuthenticatedPgWireClient {
                principal,
                client_id: self.client_id,
                generation: self.generation,
                owner,
            });
        self.driver
            .complete_authentication(client, final_message)
            .await
    }
}

struct QueryHandler<'plan> {
    state: Arc<ServerState<'plan>>,
}

#[derive(Clone)]
struct ParsedStatement {
    statement: Statement,
    parameter_types: Vec<Option<Type>>,
    principal: String,
}

#[async_trait]
impl QueryParser for QueryHandler<'_> {
    type Statement = ParsedStatement;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        parameter_types: &[Option<Type>],
    ) -> PgWireResult<Option<ParsedStatement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        self.ensure_authenticated(client)?;
        if sql.len() > self.state.config.max_statement_bytes {
            return Err(user_error(
                "54000",
                "SQL statement exceeds the configured byte limit",
            ));
        }
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .map_err(|error| user_error("42601", &error.to_string()))?;
        if statements.is_empty() {
            return Ok(None);
        }
        if statements.len() != 1 {
            return Err(user_error(
                "0A000",
                "prepared statements must contain exactly one SQL statement",
            ));
        }
        Ok(Some(ParsedStatement {
            statement: statements.remove(0),
            parameter_types: parameter_types.to_vec(),
            principal: self.authenticated(client)?.principal.clone(),
        }))
    }

    fn get_parameter_types(&self, statement: &ParsedStatement) -> PgWireResult<Vec<Type>> {
        Ok(statement
            .parameter_types
            .iter()
            .map(|ty| ty.clone().unwrap_or(Type::UNKNOWN))
            .collect())
    }

    fn get_result_schema(
        &self,
        statement: &ParsedStatement,
        column_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        if is_view_select(&statement.statement, &self.state.config)? {
            self.require_select_principal(&statement.principal)?;
            let schema = self
                .state
                .view_schema
                .as_ref()
                .ok_or_else(|| user_error("42P01", "the named view was dropped"))?;
            return schema_fields(schema, column_format);
        }
        if is_status_select(&statement.statement) {
            self.require_owner_principal(&statement.principal)?;
            return Ok(vec![FieldInfo::new(
                "status".to_owned(),
                None,
                None,
                Type::TEXT,
                column_format.map_or(FieldFormat::Text, |fmt| fmt.format_for(0)),
            )]);
        }
        if is_progress_select(&statement.statement)? {
            self.require_progress_principal(&statement.principal)?;
            return Ok(progress_fields(column_format));
        }
        if is_catalog_select(&statement.statement)? {
            return Ok(catalog_fields(column_format));
        }
        Ok(Vec::new())
    }
}

#[async_trait]
impl SimpleQueryHandler for QueryHandler<'_> {
    async fn do_query<C>(&self, client: &mut C, sql: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.ensure_authenticated(client)?;
        if sql.len() > self.state.config.max_statement_bytes {
            return Err(user_error(
                "54000",
                "SQL statement exceeds the configured byte limit",
            ));
        }
        if let Some(wait) = parse_wait(sql, &self.state.config)? {
            return Ok(vec![self.execute_wait(client, wait).await?]);
        }
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .map_err(|error| user_error("42601", &error.to_string()))?;
        if statements.len() > MAX_STATEMENTS_PER_QUERY {
            return Err(user_error(
                "54000",
                "simple query contains too many statements",
            ));
        }
        if statements.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }
        let mut responses = Vec::new();
        for statement in statements {
            responses.push(self.execute_statement(client, statement, &[], None).await?);
        }
        Ok(responses)
    }
}

#[async_trait]
impl<'plan> ExtendedQueryHandler for QueryHandler<'plan> {
    type Statement = ParsedStatement;
    type QueryParser = QueryHandler<'plan>;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(Self {
            state: self.state.clone(),
        })
    }

    async fn on_execute<C>(&self, client: &mut C, mut message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        message.max_rows = bounded_execute_rows(message.max_rows, &self.state.config);
        self._on_execute(client, message).await
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.ensure_authenticated(client)?;
        let params = decode_parameters(portal)?;
        self.execute_statement(
            client,
            portal.statement.statement.statement.clone(),
            &params,
            Some(&portal.result_column_format),
        )
        .await
    }
}

fn bounded_execute_rows(rows: i32, config: &PgWireConfig) -> i32 {
    // View and catalog results charge at least this much per row; status has one row.
    let min_row_bytes = std::mem::size_of::<Row>().min(std::mem::size_of::<DataRow>());
    let max_possible = config
        .max_result_rows
        .min((config.max_result_bytes / min_row_bytes).max(1));
    match usize::try_from(rows) {
        Err(_) => 0,
        Ok(requested) if requested > max_possible => 0,
        Ok(_) => rows,
    }
}

impl QueryHandler<'_> {
    fn ensure_authenticated<C: ClientInfo>(&self, client: &C) -> PgWireResult<()> {
        if client
            .session_extensions()
            .get::<AuthenticatedPgWireClient>()
            .is_some_and(|identity| {
                self.state
                    .authorization
                    .principals
                    .iter()
                    .any(|principal| principal.name == identity.principal)
                    && identity.client_id == self.state.config.client_id
                    && identity.generation == self.state.config.generation
                    && identity.owner
                        == (identity.principal == self.state.authorization.owner_principal)
            })
        {
            Ok(())
        } else {
            Err(user_error("28000", "authenticated pgwire session required"))
        }
    }

    fn authenticated<C: ClientInfo>(
        &self,
        client: &C,
    ) -> PgWireResult<Arc<AuthenticatedPgWireClient>> {
        self.ensure_authenticated(client)?;
        client
            .session_extensions()
            .get::<AuthenticatedPgWireClient>()
            .ok_or_else(|| user_error("28000", "authenticated pgwire session required"))
    }

    fn require_owner<C: ClientInfo>(&self, client: &C) -> PgWireResult<()> {
        self.require_owner_principal(&self.authenticated(client)?.principal)
    }

    fn require_owner_principal(&self, principal: &str) -> PgWireResult<()> {
        if principal == self.state.authorization.owner_principal.as_str() {
            Ok(())
        } else {
            Err(user_error("42501", "insufficient privilege"))
        }
    }

    fn require_select<C: ClientInfo>(&self, client: &C) -> PgWireResult<()> {
        self.require_select_principal(&self.authenticated(client)?.principal)
    }

    fn require_select_principal(&self, principal: &str) -> PgWireResult<()> {
        if principal == self.state.authorization.owner_principal.as_str()
            || self.state.authorization.grants.iter().any(|grant| {
                grant.principal == principal
                    && grant.schema_id == self.state.config.schema_id
                    && grant.view_id == self.state.config.view_id
                    && grant.privilege == CatalogPrivilege::Select
            })
        {
            Ok(())
        } else {
            Err(user_error("42501", "insufficient privilege"))
        }
    }

    fn require_progress_principal(&self, principal: &str) -> PgWireResult<()> {
        if principal == self.state.authorization.owner_principal {
            Ok(())
        } else if self.state.drop_supported {
            self.require_select_principal(principal)
        } else {
            Err(user_error("42501", "insufficient privilege"))
        }
    }

    async fn execute_wait<C>(&self, client: &C, wait: WaitRequest) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        self.require_owner(client)?;
        let session = session(client);
        if session.lock().await.transaction.is_some() {
            return Err(user_error(
                "25001",
                "publication waits are not allowed inside a transaction",
            ));
        }
        let token = WriteToken::from_hex(&wait.token).map_err(runtime_error)?;
        self.wait_for_token(token).await?;
        Ok(Response::Execution(Tag::new("WAIT FOR PUBLICATION")))
    }

    async fn wait_for_token(&self, token: WriteToken) -> PgWireResult<PinnedResult> {
        let deadline = time::Instant::now()
            .checked_add(self.state.config.statement_timeout)
            .ok_or_else(|| timeout_error("publication wait deadline overflow"))?;
        let permit = time::timeout_at(deadline, self.state.operation_slots.clone().acquire_owned())
            .await
            .map_err(|_| {
                timeout_error("publication wait timed out; durable input remains accepted")
            })?
            .map_err(|_| user_error("57P01", "publication wait service is stopping"))?;
        let (response, receiver) = oneshot::channel();
        let request = PendingOperation::Wait(PendingWait {
            group_id: self.state.config.group_id,
            view_id: self.state.config.view_id,
            token,
            response,
            _permit: permit,
        });
        time::timeout_at(deadline, self.state.operation_tx.send(request))
            .await
            .map_err(|_| {
                timeout_error("publication wait timed out; durable input remains accepted")
            })?
            .map_err(|_| user_error("57P01", "publication wait service is stopping"))?;
        let result = time::timeout_at(deadline, receiver)
            .await
            .map_err(|_| {
                timeout_error("publication wait timed out; durable input remains accepted")
            })?
            .map_err(|_| user_error("57P01", "publication wait service stopped unexpectedly"))?;
        result.map_err(runtime_error)
    }

    async fn execute_statement<C>(
        &self,
        client: &C,
        statement: Statement,
        params: &[Value],
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        time::timeout(
            self.state.config.statement_timeout,
            self.execute_statement_inner(client, statement, params, result_format),
        )
        .await
        .map_err(|_| timeout_error("statement timeout; reconcile a COMMIT through rockstream_write_status before retrying"))?
    }

    async fn execute_statement_inner<C>(
        &self,
        client: &C,
        statement: Statement,
        params: &[Value],
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let is_transaction_control = matches!(
            &statement,
            Statement::Rollback {
                chain: false,
                savepoint: None
            } | Statement::Commit {
                chain: false,
                end: false,
                modifier: None
            }
        );
        let session_state = session(client);
        if !matches!(
            &statement,
            Statement::Rollback {
                chain: false,
                savepoint: None
            }
        ) && session_state
            .lock()
            .await
            .transaction
            .as_ref()
            .is_some_and(|transaction| transaction.failed)
        {
            return Err(user_error(
                "25P02",
                "current transaction is aborted; ROLLBACK first",
            ));
        }
        let result = match statement {
            Statement::StartTransaction {
                modes,
                begin: true,
                statements,
                exception: None,
                modifier: None,
                ..
            } if statements.is_empty() => self.begin(client, &modes).await,
            Statement::Commit {
                chain: false,
                end: false,
                modifier: None,
            } => self.commit(client).await,
            Statement::Rollback {
                chain: false,
                savepoint: None,
            } => self.rollback(client).await,
            Statement::Set(Set::SingleAssignment {
                scope: None,
                hivevar: false,
                variable,
                values,
            }) if variable
                .to_string()
                .eq_ignore_ascii_case("rockstream.sequence") =>
            {
                self.require_owner(client)?;
                self.set_sequence(client, values.first(), params).await
            }
            Statement::Set(Set::SingleAssignment {
                scope: None,
                hivevar: false,
                variable,
                values,
            }) if variable
                .to_string()
                .eq_ignore_ascii_case("rockstream.read_policy") =>
            {
                self.require_select(client)?;
                self.set_read_policy(client, values.first(), params).await
            }
            Statement::Drop {
                object_type: ObjectType::View,
                if_exists: false,
                names,
                cascade: false,
                restrict: false,
                purge: false,
                temporary: false,
                table: None,
            } if names.len() == 1
                && (object_name_matches(&names[0], &self.state.config.view_name)
                    || object_name_matches(
                        &names[0],
                        &format!(
                            "{}.{}",
                            self.state.config.schema_name, self.state.config.view_name
                        ),
                    )) =>
            {
                self.require_owner(client)?;
                self.drop_view(client).await
            }
            Statement::Query(_) if is_view_select(&statement, &self.state.config)? => {
                self.require_select(client)?;
                self.select_view(client, result_format).await
            }
            Statement::Query(ref query) if is_status_select(&statement) => {
                self.require_owner(client)?;
                self.select_status(client, query, params, result_format)
                    .await
            }
            Statement::Query(_) if is_progress_select(&statement)? => {
                self.require_progress_principal(&self.authenticated(client)?.principal)?;
                self.select_progress(client, result_format).await
            }
            Statement::Query(_) if is_catalog_select(&statement)? => {
                self.select_catalog(client, result_format).await
            }
            Statement::Insert(insert) => {
                self.require_owner(client)?;
                self.insert(client, &insert, params).await
            }
            Statement::Update(update) => {
                self.require_owner(client)?;
                self.update(client, &update, params).await
            }
            Statement::Delete(delete) => {
                self.require_owner(client)?;
                self.delete(client, &delete, params).await
            }
            _ => Err(user_error(
                "0A000",
                "SQL statement or transaction shape is unsupported",
            )),
        };
        if result.is_err() && !is_transaction_control {
            let mut session = session_state.lock().await;
            if let Some(transaction) = session.transaction.as_mut() {
                transaction.failed = true;
            }
        }
        result
    }

    async fn insert<C>(
        &self,
        client: &C,
        insert: &Insert,
        params: &[Value],
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        if insert.source.is_none()
            || !insert.optimizer_hints.is_empty()
            || insert.or.is_some()
            || insert.on.is_some()
            || insert.returning.is_some()
            || insert.output.is_some()
            || insert.table_alias.is_some()
            || insert.by_name
            || insert.overriding.is_some()
            || insert.overwrite
            || insert.ignore
            || insert.replace_into
            || insert.priority.is_some()
            || insert.insert_alias.is_some()
            || insert.partitioned.is_some()
            || !insert.after_columns.is_empty()
            || insert.settings.is_some()
            || insert.format_clause.is_some()
            || !insert.assignments.is_empty()
            || insert.multi_table_insert_type.is_some()
            || !insert.multi_table_into_clauses.is_empty()
            || !insert.multi_table_when_clauses.is_empty()
            || insert.multi_table_else_clause.is_some()
        {
            return Err(user_error(
                "0A000",
                "only one-row INSERT ... VALUES without conflict clauses is supported",
            ));
        }
        let TableObject::TableName(name) = &insert.table else {
            return Err(user_error(
                "0A000",
                "INSERT requires a registered table name",
            ));
        };
        let table = self.input_table(name)?;
        let source = insert.source.as_ref().expect("checked above");
        if source.with.is_some()
            || source.order_by.is_some()
            || source.limit_clause.is_some()
            || source.fetch.is_some()
            || !source.locks.is_empty()
            || source.for_clause.is_some()
            || source.settings.is_some()
            || source.format_clause.is_some()
            || !source.pipe_operators.is_empty()
        {
            return Err(user_error(
                "0A000",
                "INSERT query modifiers are unsupported",
            ));
        }
        let SetExpr::Values(values) = source.body.as_ref() else {
            return Err(user_error("0A000", "INSERT source must be VALUES"));
        };
        if values.rows.len() != 1 {
            return Err(user_error("0A000", "INSERT must contain exactly one row"));
        }
        let row_exprs = &values.rows[0].content;
        let fields = table.schema.image.fields();
        let columns = if insert.columns.is_empty() {
            (0..fields.len()).collect::<Vec<_>>()
        } else {
            let mut columns = Vec::new();
            columns
                .try_reserve_exact(insert.columns.len())
                .map_err(|_| user_error("54000", "INSERT column allocation failed"))?;
            let mut seen = BTreeSet::new();
            for column in &insert.columns {
                let [ObjectNamePart::Identifier(column)] = column.0.as_slice() else {
                    return Err(user_error(
                        "0A000",
                        "qualified INSERT columns are unsupported",
                    ));
                };
                let index = field_index(fields, column)?;
                if !seen.insert(index) {
                    return Err(user_error(
                        "42601",
                        "INSERT column is specified more than once",
                    ));
                }
                columns.push(index);
            }
            columns
        };
        if columns.len() != row_exprs.len() {
            return Err(user_error(
                "42601",
                "INSERT columns and values have different arity",
            ));
        }
        let mut row_values = vec![Value::Null; fields.len()];
        for (index, expression) in columns.into_iter().zip(row_exprs) {
            row_values[index] = coerce_value(
                expression_value(expression, params)?,
                fields[index].data_type,
            )?;
        }
        let row = Row::new(&table.schema.image, row_values)
            .map_err(|error| user_error("22000", &format!("invalid row: {error:?}")))?;
        let key = primary_key(table, &row)?;
        let session = session(client);
        let mut session = session.lock().await;
        let transaction = input_transaction(&mut session)?;
        let current = if let Some(change) = transaction.changes.get(&key) {
            clone_row_option(change.after.as_ref())?
        } else {
            self.current_image(&key).await?
        };
        if current.is_some() && !(transaction.replaying && transaction.changes.contains_key(&key)) {
            return Err(user_error("23505", "duplicate primary key"));
        }
        let before = transaction
            .changes
            .get(&key)
            .map(|change| clone_row_option(change.before.as_ref()))
            .transpose()?
            .unwrap_or(None);
        set_change(transaction, key, before, Some(row), &self.state.config)?;
        Ok(Response::Execution(Tag::new("INSERT 0 1")))
    }

    async fn update<C>(
        &self,
        client: &C,
        update: &Update,
        params: &[Value],
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        if !update.optimizer_hints.is_empty()
            || !update.table.joins.is_empty()
            || update.from.is_some()
            || update.returning.is_some()
            || update.output.is_some()
            || update.assignments.is_empty()
            || update.on_cluster.is_some()
            || update.or.is_some()
            || !update.order_by.is_empty()
            || update.limit.is_some()
            || update.settings.is_some()
        {
            return Err(user_error(
                "0A000",
                "UPDATE requires one table and simple assignments",
            ));
        }
        let Some(name) = plain_table_name(&update.table.relation) else {
            return Err(user_error(
                "0A000",
                "UPDATE table aliases and table functions are unsupported",
            ));
        };
        let table = self.input_table(name)?;
        let key = primary_key_from_predicate(table, update.selection.as_ref(), params)?;
        let session = session(client);
        let mut session = session.lock().await;
        let transaction = input_transaction(&mut session)?;
        let current = if let Some(change) = transaction.changes.get(&key) {
            clone_row_option(change.after.as_ref())?
        } else {
            self.current_image(&key).await?
        };
        let Some(current) = current else {
            return Ok(Response::Execution(Tag::new("UPDATE 0")));
        };
        let mut row_values = current
            .values()
            .iter()
            .map(|value| {
                value
                    .try_clone()
                    .map_err(|_| user_error("54000", "row allocation failed"))
            })
            .collect::<PgWireResult<Vec<_>>>()?;
        let mut assigned = BTreeSet::new();
        for assignment in &update.assignments {
            let AssignmentTarget::ColumnName(column) = &assignment.target else {
                return Err(user_error("0A000", "tuple assignments are unsupported"));
            };
            let [ObjectNamePart::Identifier(column)] = column.0.as_slice() else {
                return Err(user_error(
                    "0A000",
                    "qualified UPDATE columns are unsupported",
                ));
            };
            let index = field_index(table.schema.image.fields(), column)?;
            if !assigned.insert(index) {
                return Err(user_error(
                    "42601",
                    "UPDATE column is assigned more than once",
                ));
            }
            if table
                .schema
                .key
                .fields()
                .iter()
                .any(|field| field.id == table.schema.image.fields()[index].id)
            {
                return Err(user_error(
                    "0A000",
                    "updating a primary-key column is unsupported",
                ));
            }
            row_values[index] = coerce_value(
                expression_value(&assignment.value, params)?,
                table.schema.image.fields()[index].data_type,
            )?;
        }
        let after = Row::new(&table.schema.image, row_values)
            .map_err(|error| user_error("22000", &format!("invalid row: {error:?}")))?;
        let before = transaction
            .changes
            .get(&key)
            .map(|change| clone_row_option(change.before.as_ref()))
            .transpose()?
            .unwrap_or(Some(current));
        set_change(transaction, key, before, Some(after), &self.state.config)?;
        Ok(Response::Execution(Tag::new("UPDATE 1")))
    }

    async fn delete<C>(
        &self,
        client: &C,
        delete: &sqlparser::ast::Delete,
        params: &[Value],
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        if !delete.optimizer_hints.is_empty()
            || delete.returning.is_some()
            || delete.output.is_some()
            || delete.using.is_some()
            || !delete.tables.is_empty()
            || !delete.order_by.is_empty()
            || delete.limit.is_some()
            || delete.on_cluster.is_some()
            || delete.settings.is_some()
        {
            return Err(user_error(
                "0A000",
                "DELETE must target one table without USING, ORDER BY, or LIMIT",
            ));
        }
        let FromTable::WithFromKeyword(tables) = &delete.from else {
            return Err(user_error("0A000", "DELETE requires FROM"));
        };
        if tables.len() != 1 || !tables[0].joins.is_empty() {
            return Err(user_error("0A000", "DELETE must target exactly one table"));
        }
        let Some(name) = plain_table_name(&tables[0].relation) else {
            return Err(user_error(
                "0A000",
                "DELETE table aliases and table functions are unsupported",
            ));
        };
        let table = self.input_table(name)?;
        let key = primary_key_from_predicate(table, delete.selection.as_ref(), params)?;
        let session = session(client);
        let mut session = session.lock().await;
        let transaction = input_transaction(&mut session)?;
        let current = if let Some(change) = transaction.changes.get(&key) {
            clone_row_option(change.after.as_ref())?
        } else {
            self.current_image(&key).await?
        };
        let Some(current) = current else {
            return Ok(Response::Execution(Tag::new("DELETE 0")));
        };
        let before = transaction
            .changes
            .get(&key)
            .map(|change| clone_row_option(change.before.as_ref()))
            .transpose()?
            .unwrap_or(Some(current));
        set_change(transaction, key, before, None, &self.state.config)?;
        Ok(Response::Execution(Tag::new("DELETE 1")))
    }

    async fn current_image(&self, key: &rock_meta::PrimaryKey) -> PgWireResult<Option<Row>> {
        self.state
            .runtime
            .lock()
            .await
            .primary_key_image(key)
            .map(|row| {
                row.try_clone()
                    .map_err(|_| user_error("54000", "row allocation failed"))
            })
            .transpose()
    }

    fn input_table(&self, name: &ObjectName) -> PgWireResult<&InputTable> {
        self.state
            .config
            .tables
            .iter()
            .find(|table| object_name_matches(name, &table.name))
            .ok_or_else(|| user_error("42P01", "input table is not registered"))
    }

    async fn select_status<C>(
        &self,
        client: &C,
        query: &sqlparser::ast::Query,
        params: &[Value],
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return Err(user_error("0A000", "unsupported status query"));
        };
        let SelectItem::UnnamedExpr(Expr::Function(function)) = &select.projection[0] else {
            return Err(user_error("0A000", "unsupported status query"));
        };
        let FunctionArguments::List(arguments) = &function.args else {
            return Err(user_error(
                "22023",
                "write status requires a sequence argument",
            ));
        };
        if arguments.args.len() != 1 {
            return Err(user_error(
                "22023",
                "write status requires exactly one sequence",
            ));
        }
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) = &arguments.args[0] else {
            return Err(user_error(
                "22023",
                "write status requires a scalar sequence",
            ));
        };
        let Value::BigInt(sequence) = expression_value(expression, params)? else {
            return Err(user_error("22023", "write sequence must be BIGINT"));
        };
        let sequence = u64::try_from(sequence)
            .map_err(|_| user_error("22023", "write sequence must be non-negative"))?;
        let identity = InputIdentity {
            client: self.state.config.client_id,
            generation: self.state.config.generation,
            sequence: Sequence(sequence),
        };
        let runtime = self.state.runtime.lock().await;
        let (status, token) = match runtime
            .write_receipt_for_identity(identity)
            .map_err(runtime_error)?
        {
            Some(receipt) => match receipt.outcome {
                Outcome::Accepted { .. } => {
                    let token = runtime
                        .write_token_for_identity(identity)
                        .map_err(runtime_error)?
                        .ok_or_else(|| {
                            user_error("XX000", "accepted write receipt has no token")
                        })?;
                    (format!("accepted:{}", token.to_hex()), Some(token))
                }
                Outcome::Rejected { reason, .. } => (format!("rejected:{reason:?}"), None),
            },
            None => ("not_found".to_owned(), None),
        };
        drop(runtime);
        if let Some(token) = token {
            session(client).lock().await.last_write_token = Some(token);
        }
        let fields = Arc::new(vec![FieldInfo::new(
            "status".to_owned(),
            None,
            None,
            Type::TEXT,
            result_format.map_or(FieldFormat::Text, |format| format.format_for(0)),
        )]);
        let mut encoder = DataRowEncoder::new(fields.clone());
        encoder.encode_field(&status)?;
        let response =
            QueryResponse::new(fields, futures_util::stream::iter([Ok(encoder.take_row())]));
        Ok(Response::Query(response))
    }

    async fn select_progress(
        &self,
        client: &impl ClientInfo,
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response> {
        let is_owner = self.authenticated(client)?.owner;
        let runtime = self.state.runtime.lock().await;
        let status = runtime
            .status_for(self.state.config.group_id)
            .map_err(runtime_error)?;
        if status.dropped && !is_owner {
            return Err(user_error("42501", "insufficient privilege"));
        }
        let last_apply_work = runtime
            .last_apply_work_for_group(self.state.config.group_id)
            .map_err(runtime_error)?;
        let retained_publications =
            runtime.retained_publication_count_for_group(self.state.config.group_id);
        let durable_read_pins = if is_owner {
            Some(
                i64::try_from(runtime.read_pin_count())
                    .map_err(|_| user_error("22003", "durable read pin count exceeds BIGINT"))?,
            )
        } else {
            None
        };
        let last_published_snapshot_bytes = runtime
            .last_published_snapshot_bytes_for_group(self.state.config.group_id)
            .map(i64::try_from)
            .transpose()
            .map_err(|_| user_error("22003", "snapshot bytes exceed BIGINT"))?;
        let last_accept_to_publish_micros = runtime
            .last_accept_to_publish_micros_for_group(self.state.config.group_id)
            .map(i64::try_from)
            .transpose()
            .map_err(|_| user_error("22003", "accept-to-publish duration exceeds BIGINT"))?;
        let fields = Arc::new(progress_fields(result_format));
        let mut encoder = DataRowEncoder::new(fields.clone());
        for upper in [
            status.accepted_upper.0,
            status.computed_upper.0,
            status.published_upper.0,
            status.owner_generation,
        ] {
            encoder.encode_field(
                &i64::try_from(upper)
                    .map_err(|_| user_error("22003", "progress value exceeds BIGINT"))?,
            )?;
        }
        let (quarantine_code, failed_epoch, replay_state) = match status.quarantine {
            Some(quarantine) => {
                let code = match quarantine.code {
                    QuarantineCode::Evaluation => "evaluation",
                    QuarantineCode::Overflow => "overflow",
                    QuarantineCode::ResourceLimit => "resource_limit",
                };
                let replay_state = match quarantine.replay_state {
                    ReplayState::IncrementalRetained => "incremental_retained",
                    ReplayState::BackfillRequired => "backfill_required",
                };
                (
                    Some(code),
                    Some(
                        i64::try_from(quarantine.failed_epoch.0)
                            .map_err(|_| user_error("22003", "failed epoch exceeds BIGINT"))?,
                    ),
                    Some(replay_state),
                )
            }
            None => (None, None, None),
        };
        encoder.encode_field(&quarantine_code)?;
        encoder.encode_field(&failed_epoch)?;
        encoder.encode_field(&replay_state)?;
        encoder.encode_field(&status.dropped)?;
        encoder.encode_field(
            &i64::try_from(last_apply_work)
                .map_err(|_| user_error("22003", "apply work exceeds BIGINT"))?,
        )?;
        encoder.encode_field(
            &i64::try_from(retained_publications)
                .map_err(|_| user_error("22003", "retained publication count exceeds BIGINT"))?,
        )?;
        encoder.encode_field(&durable_read_pins)?;
        encoder.encode_field(&last_published_snapshot_bytes)?;
        encoder.encode_field(&last_accept_to_publish_micros)?;
        let response =
            QueryResponse::new(fields, futures_util::stream::iter([Ok(encoder.take_row())]));
        Ok(Response::Query(response))
    }

    async fn select_catalog<C>(
        &self,
        client: &C,
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        if session(client).lock().await.transaction.is_some() {
            return Err(user_error(
                "0A000",
                "catalog reads inside transactions are unsupported",
            ));
        }
        let mut catalog = self
            .state
            .catalog_reader
            .catalog_snapshot()
            .await
            .map_err(|_| user_error("58000", "durable catalog read failed"))?;
        let identity = self.authenticated(client)?;
        if !identity.owner {
            let principal = identity.principal.clone();
            catalog.views.retain(|view| {
                !view.dropped
                    && self.state.authorization.grants.iter().any(|grant| {
                        grant.principal == principal
                            && grant.schema_id == view.schema_id
                            && grant.view_id == view.view_id
                            && grant.privilege == CatalogPrivilege::Select
                    })
            });
            let visible_schema_ids = catalog
                .views
                .iter()
                .map(|view| view.schema_id)
                .collect::<BTreeSet<_>>();
            catalog
                .schemas
                .retain(|schema| visible_schema_ids.contains(&schema.id));
        }
        let row_count = catalog
            .schemas
            .len()
            .checked_add(catalog.views.len())
            .ok_or_else(|| {
                user_error("54000", "catalog result exceeds the configured row bound")
            })?;
        if row_count > self.state.config.max_result_rows {
            return Err(user_error(
                "54000",
                "catalog result exceeds the configured row bound",
            ));
        }
        let result_bytes = catalog
            .schemas
            .iter()
            .try_fold(0usize, |bytes, schema| {
                bytes
                    .checked_add(std::mem::size_of::<DataRow>())?
                    .checked_add(CATALOG_ROW_FRAMING_BYTES)?
                    .checked_add("schema".len())?
                    .checked_add(CATALOG_ID_HEX_BYTES)?
                    .checked_add(schema.name.len())
            })
            .and_then(|bytes| {
                catalog.views.iter().try_fold(bytes, |bytes, view| {
                    bytes
                        .checked_add(std::mem::size_of::<DataRow>())?
                        .checked_add(CATALOG_ROW_FRAMING_BYTES)?
                        .checked_add("view".len())?
                        .checked_add(3 * CATALOG_ID_HEX_BYTES)?
                        .checked_add(view.schema_name.len())?
                        .checked_add(view.name.len())
                })
            })
            .ok_or_else(|| {
                user_error("54000", "catalog result exceeds the configured byte bound")
            })?;
        if result_bytes > self.state.config.max_result_bytes {
            return Err(user_error(
                "54000",
                "catalog result exceeds the configured byte bound",
            ));
        }

        let fields = Arc::new(catalog_fields(result_format));
        let mut rows = Vec::new();
        rows.try_reserve_exact(row_count)
            .map_err(|_| user_error("54000", "catalog result allocation failed"))?;
        for schema in catalog.schemas {
            let schema_id = catalog_id(schema.id.0);
            let mut encoder = DataRowEncoder::new(fields.clone());
            encoder.encode_field(&"schema")?;
            encoder.encode_field(&schema.name)?;
            encoder.encode_field(&Option::<String>::None)?;
            encoder.encode_field(&schema_id)?;
            encoder.encode_field(&Option::<String>::None)?;
            encoder.encode_field(&Option::<String>::None)?;
            encoder.encode_field(&schema.dropped)?;
            rows.push(encoder.take_row());
        }
        for view in catalog.views {
            let schema_id = catalog_id(view.schema_id.0);
            let group_id = catalog_id(view.group_id.0);
            let view_id = catalog_id(view.view_id.0);
            let mut encoder = DataRowEncoder::new(fields.clone());
            encoder.encode_field(&"view")?;
            encoder.encode_field(&view.schema_name)?;
            encoder.encode_field(&Some(view.name))?;
            encoder.encode_field(&schema_id)?;
            encoder.encode_field(&Some(group_id))?;
            encoder.encode_field(&Some(view_id))?;
            encoder.encode_field(&view.dropped)?;
            rows.push(encoder.take_row());
        }
        let mut response =
            QueryResponse::new(fields, futures_util::stream::iter(rows.into_iter().map(Ok)));
        response.set_command_tag("SELECT");
        Ok(Response::Query(response))
    }

    async fn begin<C>(&self, client: &C, modes: &[TransactionMode]) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let read_only = modes.iter().any(|mode| {
            matches!(
                mode,
                TransactionMode::AccessMode(TransactionAccessMode::ReadOnly)
            )
        });
        if !read_only {
            self.require_owner(client)?;
        }
        if modes.iter().any(|mode| {
            !matches!(
                mode,
                TransactionMode::AccessMode(
                    TransactionAccessMode::ReadOnly | TransactionAccessMode::ReadWrite
                )
            )
        }) {
            return Err(user_error(
                "0A000",
                "only READ ONLY or READ WRITE transactions are supported",
            ));
        }
        let session = session(client);
        let mut session = session.lock().await;
        if session.transaction.is_some() {
            return Err(user_error("25001", "a transaction is already active"));
        }
        if read_only
            && session.read_policy == ReadPolicy::ReadYourWrites
            && let Some(token) = session.last_write_token
        {
            drop(self.wait_for_token(token).await?);
            session.last_write_token = None;
        }
        let retry_input = if !read_only {
            if let Some(sequence) = session.sequence {
                let identity = InputIdentity {
                    client: self.state.config.client_id,
                    generation: self.state.config.generation,
                    sequence: Sequence(sequence),
                };
                let runtime = self.state.runtime.lock().await;
                if runtime
                    .write_token_for_identity(identity)
                    .map_err(runtime_error)?
                    .is_some()
                {
                    Some(
                        runtime
                            .accepted_input_for_identity(identity)
                            .await
                            .map_err(runtime_error)?
                            .ok_or_else(|| {
                                user_error(
                                    "55000",
                                    "accepted input is no longer retained; use write status and publication wait",
                                )
                            })?,
                    )
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let (changes, bytes, replaying) = match retry_input {
            Some(input) => replay_changes(input, &self.state.config)?,
            None => (BTreeMap::new(), 0, false),
        };
        let read_pin = if read_only {
            let pin_id = next_read_pin_id()?;
            let cleanup_permit = self
                .state
                .pin_cleanup_slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| user_error("57P01", "read pin cleanup service is stopping"))?;
            let permit = self
                .state
                .operation_slots
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| user_error("57P01", "metadata operation service is stopping"))?;
            let (response, receiver) = oneshot::channel();
            self.state
                .operation_tx
                .send(PendingOperation::Pin(PendingPin {
                    group_id: self.state.config.group_id,
                    view_id: self.state.config.view_id,
                    pin_id,
                    response,
                    _permit: permit,
                    cleanup_permit,
                }))
                .await
                .map_err(|_| user_error("57P01", "metadata operation service is stopping"))?;
            let (pin, _) = receiver
                .await
                .map_err(|_| {
                    user_error("57P01", "metadata operation service stopped unexpectedly")
                })?
                .map_err(runtime_error)?;
            Some(pin)
        } else {
            None
        };
        session.transaction = Some(Transaction {
            read_only,
            failed: false,
            replaying,
            changes,
            bytes,
            read_pin,
        });
        Ok(Response::TransactionStart(Tag::new("BEGIN")))
    }

    async fn commit<C>(&self, client: &C) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let session_handle = session(client);
        let mut session_guard = session_handle.lock().await;
        let read_only = session_guard
            .transaction
            .as_ref()
            .ok_or_else(|| user_error("25P01", "no transaction is active"))?
            .read_only;
        if read_only {
            let transaction = session_guard.transaction.take().expect("checked above");
            drop(session_guard);
            if let Some(read_pin) = transaction.read_pin {
                let mut runtime = self.state.runtime.lock().await;
                read_pin
                    .release(&mut runtime)
                    .await
                    .map_err(runtime_error)?;
            }
            return Ok(Response::TransactionEnd(Tag::new("COMMIT")));
        }
        let sequence = session_guard
            .sequence
            .ok_or_else(|| user_error("22023", "SET rockstream.sequence before COMMIT"))?;
        let transaction = session_guard.transaction.as_ref().expect("checked above");
        let mut changes = Vec::new();
        changes
            .try_reserve_exact(transaction.changes.len())
            .map_err(|_| user_error("54000", "transaction allocation failed"))?;
        for change in transaction.changes.values() {
            changes.push(PkChange::new(
                PrimaryKey::new(
                    change.key.relation,
                    change
                        .key
                        .key
                        .try_clone()
                        .map_err(|_| user_error("54000", "row allocation failed"))?,
                ),
                clone_row_option(change.before.as_ref())?,
                clone_row_option(change.after.as_ref())?,
            ));
        }
        let input = InputTransaction {
            identity: InputIdentity {
                client: self.state.config.client_id,
                generation: self.state.config.generation,
                sequence: Sequence(sequence),
            },
            fence: self.state.runtime.lock().await.fence(),
            schemas: self
                .state
                .config
                .tables
                .iter()
                .map(|table| table.schema.clone())
                .collect(),
            source_transaction: None,
            changes,
        };
        let permit = self
            .state
            .operation_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| user_error("57P01", "metadata operation service is stopping"))?;
        let (response, receiver) = oneshot::channel();
        self.state
            .operation_tx
            .send(PendingOperation::Commit(PendingCommit {
                input,
                response,
                _permit: permit,
            }))
            .await
            .map_err(|_| user_error("57P01", "metadata operation service is stopping"))?;
        drop(session_guard.transaction.take().expect("checked above"));
        drop(session_guard);
        let result = receiver
            .await
            .map_err(|_| user_error("57P01", "metadata operation service stopped unexpectedly"))?;
        match result {
            Ok(AcceptResult::Accepted(token)) => {
                let session = session(client);
                let mut session = session.lock().await;
                session.sequence = sequence.checked_add(1);
                session.last_write_token = Some(token);
                Ok(Response::TransactionEnd(Tag::new(&format!(
                    "COMMIT {}",
                    token.to_hex()
                ))))
            }
            Ok(AcceptResult::Rejected(outcome)) => {
                let session = session(client);
                let mut session = session.lock().await;
                session.sequence = sequence.checked_add(1);
                Err(user_error(
                    "40001",
                    &format!("transaction rejected: {outcome:?}"),
                ))
            }
            Err(error) => Err(runtime_error(error)),
        }
    }

    async fn rollback<C>(&self, client: &C) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let session = session(client);
        let mut session = session.lock().await;
        let Some(transaction) = session.transaction.take() else {
            return Err(user_error("25P01", "no transaction is active"));
        };
        drop(session);
        if let Some(read_pin) = transaction.read_pin {
            let mut runtime = self.state.runtime.lock().await;
            read_pin
                .release(&mut runtime)
                .await
                .map_err(runtime_error)?;
        }
        Ok(Response::TransactionEnd(Tag::new("ROLLBACK")))
    }

    async fn set_sequence<C>(
        &self,
        client: &C,
        expression: Option<&Expr>,
        params: &[Value],
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        self.require_select(client)?;
        let expression =
            expression.ok_or_else(|| user_error("22023", "sequence value is required"))?;
        let value = expression_value(expression, params)?;
        let Value::BigInt(sequence) = value else {
            return Err(user_error("22023", "sequence must be a positive BIGINT"));
        };
        if sequence < 0 {
            return Err(user_error("22023", "sequence must be non-negative"));
        }
        let session = session(client);
        let mut session = session.lock().await;
        if session.transaction.is_some() {
            return Err(user_error("25001", "set the request sequence before BEGIN"));
        }
        session.sequence = Some(sequence as u64);
        Ok(Response::Execution(Tag::new("SET")))
    }

    async fn set_read_policy<C>(
        &self,
        client: &C,
        expression: Option<&Expr>,
        params: &[Value],
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let expression =
            expression.ok_or_else(|| user_error("22023", "read policy is required"))?;
        let Value::Text(policy) = expression_value(expression, params)? else {
            return Err(user_error("22023", "read policy must be text"));
        };
        let policy = match policy.to_ascii_lowercase().as_str() {
            "latest_committed" => ReadPolicy::LatestCommitted,
            "read_your_writes" => ReadPolicy::ReadYourWrites,
            _ => {
                return Err(user_error(
                    "22023",
                    "read policy must be latest_committed or read_your_writes",
                ));
            }
        };
        let session = session(client);
        let mut session = session.lock().await;
        if session.transaction.is_some() {
            return Err(user_error(
                "25001",
                "set the read policy outside a transaction",
            ));
        }
        session.read_policy = policy;
        Ok(Response::Execution(Tag::new("SET")))
    }

    async fn drop_view<C>(&self, client: &C) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        if !self.state.config.allow_view_drop {
            return Err(user_error(
                "42501",
                "view lifecycle operation is not authorized",
            ));
        }
        if session(client).lock().await.transaction.is_some() {
            return Err(user_error(
                "25001",
                "view lifecycle changes are not allowed inside a transaction",
            ));
        }
        let mut runtime = self.state.runtime.lock().await;
        if runtime
            .status_for(self.state.config.group_id)
            .map_err(runtime_error)?
            .dropped
        {
            return Err(user_error("42P01", "the named view was dropped"));
        }
        if !self.state.drop_supported {
            return Err(user_error(
                "0A000",
                "dropping one view from a grouped publication is unsupported",
            ));
        }
        runtime
            .drop_publication_group(self.state.config.group_id)
            .await
            .map_err(runtime_error)?;
        Ok(Response::Execution(Tag::new("DROP VIEW")))
    }

    async fn select_view<C>(
        &self,
        client: &C,
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo,
    {
        let session_state = session(client);
        let session = session_state.lock().await;
        if let Some(transaction) = &session.transaction {
            if !transaction.read_only {
                return Err(user_error(
                    "25006",
                    "reads inside an input transaction are unsupported",
                ));
            }
            let snapshot = transaction
                .read_pin
                .as_ref()
                .ok_or_else(|| user_error("XX000", "read transaction pin is missing"))?
                .pinned
                .read()
                .await
                .map_err(runtime_error)?;
            return self.snapshot_response(snapshot, result_format);
        }
        let last_write = session.last_write_token;
        let read_policy = session.read_policy;
        drop(session);
        if read_policy == ReadPolicy::ReadYourWrites
            && let Some(token) = last_write
        {
            drop(self.wait_for_token(token).await?);
        }
        let reader = self
            .state
            .reader
            .as_ref()
            .ok_or_else(|| user_error("42P01", "the named view was dropped"))?;
        let pinned = reader.pin_latest().await.map_err(runtime_error)?;
        if last_write.is_some_and(|token| {
            token
                .position
                .checked_next()
                .is_some_and(|required| pinned.publication().upper >= required)
        }) {
            let mut session = session_state.lock().await;
            if session.last_write_token == last_write {
                session.last_write_token = None;
            }
        }
        let snapshot = pinned.read().await.map_err(runtime_error)?;
        drop(pinned);
        self.snapshot_response(snapshot, result_format)
    }

    fn snapshot_response(
        &self,
        snapshot: rock_meta::ResultSnapshot,
        result_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Response> {
        let row_count = snapshot
            .rows
            .iter()
            .try_fold(0usize, |sum, (_, weight)| {
                let weight = usize::try_from(*weight).ok()?;
                sum.checked_add(weight)
            })
            .ok_or_else(|| user_error("54000", "view result exceeds the configured row bound"))?;
        if row_count > self.state.config.max_result_rows {
            return Err(user_error(
                "54000",
                "view result exceeds the configured row bound",
            ));
        }
        let result_bytes = snapshot
            .rows
            .iter()
            .try_fold(0usize, |sum, (row, weight)| {
                let bytes = std::mem::size_of::<Row>().checked_add(row.allocated_bytes()?)?;
                sum.checked_add(bytes.checked_mul(usize::try_from(*weight).ok()?)?)
            })
            .ok_or_else(|| user_error("54000", "view result exceeds the configured byte bound"))?;
        if result_bytes > self.state.config.max_result_bytes {
            return Err(user_error(
                "54000",
                "view result exceeds the configured byte bound",
            ));
        }
        let fields = Arc::new(schema_fields(&snapshot.schema, result_format)?);
        let mut rows = Vec::new();
        rows.try_reserve_exact(row_count)
            .map_err(|_| user_error("54000", "view result allocation failed"))?;
        for (row, weight) in snapshot.rows {
            for _ in 0..weight {
                rows.push(
                    row.try_clone()
                        .map_err(|_| user_error("54000", "view result allocation failed"))?,
                );
            }
        }
        let schema = snapshot.schema;
        let row_fields = fields.clone();
        let stream = futures_util::stream::iter(
            rows.into_iter()
                .map(move |row| encode_row(&row_fields, &schema, &row)),
        );
        let mut response = QueryResponse::new(fields, stream);
        response.set_command_tag("SELECT");
        Ok(Response::Query(response))
    }
}

#[derive(Default)]
struct Session {
    sequence: Option<u64>,
    last_write_token: Option<WriteToken>,
    read_policy: ReadPolicy,
    transaction: Option<Transaction>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum ReadPolicy {
    #[default]
    LatestCommitted,
    ReadYourWrites,
}

struct Transaction {
    read_only: bool,
    failed: bool,
    replaying: bool,
    changes: BTreeMap<PrimaryKey, PkChange>,
    bytes: usize,
    read_pin: Option<ServerReadPin>,
}

struct ServerReadPin {
    pin_id: Option<ReadPinId>,
    pinned: PinnedResult,
    release_tx: mpsc::Sender<PendingPinRelease>,
    cleanup_permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl ServerReadPin {
    async fn release<'plan>(
        mut self,
        runtime: &mut DurableJoinCount<'plan>,
    ) -> Result<(), RuntimeError> {
        let pin_id = self.pin_id.take().ok_or(RuntimeError::Corrupt)?;
        let result = runtime.release_read_pin(pin_id).await;
        if result.is_err() {
            let cleanup_permit = self.cleanup_permit.take().ok_or(RuntimeError::Corrupt)?;
            let _ = self.release_tx.try_send(PendingPinRelease {
                pin_id,
                _permit: cleanup_permit,
            });
        }
        result
    }
}

impl Drop for ServerReadPin {
    fn drop(&mut self) {
        if let (Some(pin_id), Some(cleanup_permit)) =
            (self.pin_id.take(), self.cleanup_permit.take())
        {
            let _ = self.release_tx.try_send(PendingPinRelease {
                pin_id,
                _permit: cleanup_permit,
            });
        }
    }
}

fn next_read_pin_id() -> PgWireResult<ReadPinId> {
    let counter = NEXT_READ_PIN
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current.checked_add(1)
        })
        .map_err(|_| user_error("54000", "read pin identity space exhausted"))?;
    let mut id = [0; 16];
    id[..8].copy_from_slice(&u64::from(std::process::id()).to_be_bytes());
    id[8..].copy_from_slice(&counter.to_be_bytes());
    Ok(ReadPinId(id))
}

fn input_transaction(session: &mut Session) -> PgWireResult<&mut Transaction> {
    let transaction = session
        .transaction
        .as_mut()
        .ok_or_else(|| user_error("25000", "DML requires an explicit transaction"))?;
    if transaction.read_only {
        return Err(user_error(
            "25006",
            "DML is forbidden in a READ ONLY transaction",
        ));
    }
    if transaction.failed {
        return Err(user_error(
            "25P02",
            "current transaction is aborted; ROLLBACK first",
        ));
    }
    Ok(transaction)
}

fn set_change(
    transaction: &mut Transaction,
    key: PrimaryKey,
    before: Option<Row>,
    after: Option<Row>,
    config: &PgWireConfig,
) -> PgWireResult<()> {
    if before == after {
        transaction.changes.remove(&key);
    } else {
        let new_size = change_bytes(&key, before.as_ref(), after.as_ref())?;
        let mut bytes = 0usize;
        let mut count = 1usize;
        for (existing_key, change) in &transaction.changes {
            if existing_key == &key {
                continue;
            }
            count = count
                .checked_add(1)
                .ok_or_else(|| user_error("54000", "transaction is too large"))?;
            bytes = bytes
                .checked_add(change_bytes(
                    existing_key,
                    change.before.as_ref(),
                    change.after.as_ref(),
                )?)
                .ok_or_else(|| user_error("54000", "transaction is too large"))?;
        }
        bytes = bytes
            .checked_add(new_size)
            .ok_or_else(|| user_error("54000", "transaction is too large"))?;
        if count > config.max_transaction_changes || bytes > config.max_transaction_bytes {
            return Err(user_error(
                "54000",
                "transaction exceeds the configured resource bound",
            ));
        }
        transaction
            .changes
            .insert(key.clone(), PkChange::new(key, before, after));
        transaction.bytes = bytes;
        return Ok(());
    }
    transaction.bytes = transaction
        .changes
        .iter()
        .try_fold(0usize, |sum, (key, change)| {
            sum.checked_add(change_bytes(key, change.before.as_ref(), change.after.as_ref()).ok()?)
        })
        .ok_or_else(|| user_error("54000", "transaction is too large"))?;
    Ok(())
}

fn replay_changes(
    input: InputTransaction,
    config: &PgWireConfig,
) -> PgWireResult<(BTreeMap<PrimaryKey, PkChange>, usize, bool)> {
    let schemas = config
        .tables
        .iter()
        .map(|table| table.schema.clone())
        .collect::<Vec<_>>();
    if !relation_schemas_match(&input.schemas, &schemas) {
        return Err(user_error(
            "XX000",
            "accepted input schemas do not match the registered tables",
        ));
    }
    if input.changes.len() > config.max_transaction_changes {
        return Err(user_error(
            "54000",
            "accepted input exceeds the configured transaction change bound",
        ));
    }
    let mut changes = BTreeMap::new();
    let mut bytes = 0usize;
    for change in input.changes {
        bytes = bytes
            .checked_add(change_bytes(
                &change.key,
                change.before.as_ref(),
                change.after.as_ref(),
            )?)
            .ok_or_else(|| user_error("54000", "accepted transaction size overflow"))?;
        if bytes > config.max_transaction_bytes
            || changes.insert(change.key.clone(), change).is_some()
        {
            return Err(user_error(
                "54000",
                "accepted input exceeds the configured transaction bounds",
            ));
        }
    }
    Ok((changes, bytes, true))
}

fn change_bytes(
    key: &PrimaryKey,
    before: Option<&Row>,
    after: Option<&Row>,
) -> PgWireResult<usize> {
    let row_bytes = |row: &Row| {
        std::mem::size_of::<Row>()
            .checked_add(
                row.allocated_bytes()
                    .ok_or_else(|| user_error("54000", "row size overflow"))?,
            )
            .ok_or_else(|| user_error("54000", "row size overflow"))
    };
    let mut bytes = std::mem::size_of::<PkChange>()
        .checked_add(row_bytes(&key.key)?)
        .ok_or_else(|| user_error("54000", "transaction size overflow"))?;
    if let Some(row) = before {
        bytes = bytes
            .checked_add(row_bytes(row)?)
            .ok_or_else(|| user_error("54000", "transaction size overflow"))?;
    }
    if let Some(row) = after {
        bytes = bytes
            .checked_add(row_bytes(row)?)
            .ok_or_else(|| user_error("54000", "transaction size overflow"))?;
    }
    Ok(bytes)
}

fn clone_row_option(row: Option<&Row>) -> PgWireResult<Option<Row>> {
    row.map(|row| {
        row.try_clone()
            .map_err(|_| user_error("54000", "row allocation failed"))
    })
    .transpose()
}

fn field_index(fields: &[Field], name: &Ident) -> PgWireResult<usize> {
    fields
        .iter()
        .position(|field| sql_identifier_matches(name, &field.name))
        .ok_or_else(|| user_error("42703", "column is not present in the registered table"))
}

fn primary_key(table: &InputTable, row: &Row) -> PgWireResult<PrimaryKey> {
    let values = table
        .schema
        .key
        .fields()
        .iter()
        .map(|key_field| {
            let index = table
                .schema
                .image
                .fields()
                .iter()
                .position(|field| field.id == key_field.id)
                .ok_or_else(|| user_error("XX000", "primary key schema is inconsistent"))?;
            row.values()[index]
                .try_clone()
                .map_err(|_| user_error("54000", "primary key allocation failed"))
        })
        .collect::<PgWireResult<Vec<_>>>()?;
    let key = Row::new(&table.schema.key, values)
        .map_err(|error| user_error("22000", &format!("invalid primary key: {error:?}")))?;
    Ok(PrimaryKey::new(table.schema.relation, key))
}

fn primary_key_from_predicate(
    table: &InputTable,
    predicate: Option<&Expr>,
    params: &[Value],
) -> PgWireResult<PrimaryKey> {
    let predicate = predicate
        .ok_or_else(|| user_error("0A000", "UPDATE and DELETE require a primary-key predicate"))?;
    let mut values = BTreeMap::<FieldId, Value>::new();
    collect_key_equalities(table, predicate, params, &mut values)?;
    if values.len() != table.schema.key.fields().len() {
        return Err(user_error(
            "0A000",
            "predicate must specify every primary-key column",
        ));
    }
    let key_values = table
        .schema
        .key
        .fields()
        .iter()
        .map(|field| {
            values
                .remove(&field.id)
                .ok_or_else(|| user_error("0A000", "predicate omits a primary-key column"))
        })
        .collect::<PgWireResult<Vec<_>>>()?;
    let key = Row::new(&table.schema.key, key_values)
        .map_err(|error| user_error("22000", &format!("invalid primary key: {error:?}")))?;
    Ok(PrimaryKey::new(table.schema.relation, key))
}

fn collect_key_equalities(
    table: &InputTable,
    expression: &Expr,
    params: &[Value],
    values: &mut BTreeMap<FieldId, Value>,
) -> PgWireResult<()> {
    match expression {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_key_equalities(table, left, params, values)?;
            collect_key_equalities(table, right, params, values)
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            let (column, value) = if let Some(name) = expression_column(left) {
                (name, expression_value(right, params)?)
            } else if let Some(name) = expression_column(right) {
                (name, expression_value(left, params)?)
            } else {
                return Err(user_error(
                    "0A000",
                    "predicate must compare primary-key columns with values",
                ));
            };
            let key_field = table
                .schema
                .key
                .fields()
                .iter()
                .find(|field| sql_identifier_matches(column, &field.name))
                .ok_or_else(|| user_error("0A000", "predicate contains a non-key column"))?;
            let value = coerce_value(value, key_field.data_type)?;
            if values.insert(key_field.id, value).is_some() {
                return Err(user_error(
                    "42601",
                    "primary-key column is specified more than once",
                ));
            }
            Ok(())
        }
        _ => Err(user_error(
            "0A000",
            "predicate must use primary-key equality joined by AND",
        )),
    }
}

fn expression_column(expression: &Expr) -> Option<&Ident> {
    match expression {
        Expr::Identifier(identifier) => Some(identifier),
        _ => None,
    }
}

fn coerce_value(value: Value, target: LogicalType) -> PgWireResult<Value> {
    Ok(match (value, target) {
        (Value::Null, _) => Value::Null,
        (value @ Value::Boolean(_), LogicalType::Boolean)
        | (value @ Value::SmallInt(_), LogicalType::SmallInt)
        | (value @ Value::Integer(_), LogicalType::Integer)
        | (value @ Value::BigInt(_), LogicalType::BigInt)
        | (value @ Value::Text(_), LogicalType::BinaryUtf8V1)
        | (value @ Value::Numeric(_), LogicalType::Numeric)
        | (value @ Value::Decimal(_), LogicalType::Decimal(_)) => value,
        (Value::BigInt(value), LogicalType::SmallInt) => Value::SmallInt(
            i16::try_from(value)
                .map_err(|_| user_error("22003", "SMALLINT value is out of range"))?,
        ),
        (Value::BigInt(value), LogicalType::Integer) => Value::Integer(
            i32::try_from(value)
                .map_err(|_| user_error("22003", "INTEGER value is out of range"))?,
        ),
        (Value::SmallInt(value), LogicalType::Integer) => Value::Integer(i32::from(value)),
        (Value::SmallInt(value), LogicalType::BigInt) => Value::BigInt(i64::from(value)),
        (Value::Integer(value), LogicalType::BigInt) => Value::BigInt(i64::from(value)),
        (Value::Text(value), LogicalType::Decimal(data_type)) => {
            Value::Decimal(parse_decimal(&value, data_type)?)
        }
        (Value::Text(value), LogicalType::BigInt) => Value::BigInt(
            value
                .parse()
                .map_err(|_| user_error("22P02", "invalid BIGINT value"))?,
        ),
        (Value::Text(value), LogicalType::Integer) => Value::Integer(
            value
                .parse()
                .map_err(|_| user_error("22P02", "invalid INTEGER value"))?,
        ),
        (Value::Text(value), LogicalType::SmallInt) => Value::SmallInt(
            value
                .parse()
                .map_err(|_| user_error("22P02", "invalid SMALLINT value"))?,
        ),
        (Value::Text(value), LogicalType::Boolean) => {
            Value::Boolean(match value.to_ascii_lowercase().as_str() {
                "true" | "t" | "1" => true,
                "false" | "f" | "0" => false,
                _ => return Err(user_error("22P02", "invalid BOOLEAN value")),
            })
        }
        _ => {
            return Err(user_error(
                "42804",
                "parameter or literal type does not match the registered column",
            ));
        }
    })
}

fn parse_decimal(
    text: &str,
    target: rock_core::decimal::DecimalType,
) -> PgWireResult<rock_core::decimal::Decimal> {
    let (negative, unsigned) = if let Some(unsigned) = text.strip_prefix('-') {
        (true, unsigned)
    } else if let Some(unsigned) = text.strip_prefix('+') {
        (false, unsigned)
    } else {
        (false, text)
    };
    let mut parts = unsigned.split('.');
    let whole = parts.next().unwrap_or_default();
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || whole.is_empty() && fraction.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(user_error("22P02", "invalid DECIMAL value"));
    }
    let digits = format!("{whole}{fraction}");
    let mut coefficient = digits
        .parse::<i128>()
        .map_err(|_| user_error("22003", "DECIMAL value is out of range"))?;
    if negative {
        coefficient = -coefficient;
    }
    let precision = u8::try_from(digits.trim_start_matches('0').len().max(1))
        .unwrap_or(38)
        .min(38);
    let scale = i16::try_from(fraction.len())
        .map_err(|_| user_error("22003", "DECIMAL scale is out of range"))?;
    let source_type = rock_core::decimal::DecimalType::new(precision, scale)
        .map_err(|_| user_error("22003", "DECIMAL value is out of range"))?;
    rock_core::decimal::Decimal::new(source_type, coefficient)
        .and_then(|value| value.cast(target))
        .map_err(|_| user_error("22003", "DECIMAL value is out of range"))
}

#[cfg(test)]
#[test]
fn decimal_parser_rejects_multiple_signs() {
    let target = rock_core::decimal::DecimalType::new(5, 2).unwrap();
    assert!(parse_decimal("-+1", target).is_err());
    assert!(parse_decimal("++1", target).is_err());
    assert!(parse_decimal("+1", target).is_ok());
    assert!(parse_decimal("-1", target).is_ok());
}

fn decimal_text(value: rock_core::decimal::Decimal) -> String {
    let scale = value.data_type().scale();
    let coefficient = value.coefficient();
    let negative = coefficient < 0;
    let digits = coefficient.unsigned_abs().to_string();
    if scale <= 0 {
        format!(
            "{}{}{}",
            if negative { "-" } else { "" },
            digits,
            "0".repeat(scale.unsigned_abs() as usize)
        )
    } else {
        let scale = scale as usize;
        let padded = if digits.len() <= scale {
            format!("{}{}", "0".repeat(scale + 1 - digits.len()), digits)
        } else {
            digits
        };
        let split = padded.len() - scale;
        format!(
            "{}{}.{}",
            if negative { "-" } else { "" },
            &padded[..split],
            &padded[split..]
        )
    }
}

fn session<C: ClientInfo>(client: &C) -> Arc<Mutex<Session>> {
    client
        .session_extensions()
        .get_or_insert_with(|| Mutex::new(Session::default()))
}

#[derive(Clone)]
struct WaitRequest {
    token: String,
}

fn parse_wait(sql: &str, config: &PgWireConfig) -> PgWireResult<Option<WaitRequest>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("WAIT FOR PUBLICATION ") {
        return Ok(None);
    }
    let prefix = "WAIT FOR PUBLICATION ";
    let marker_start = upper[prefix.len()..]
        .find(" IN VIEW ")
        .map(|offset| offset + prefix.len())
        .ok_or_else(|| {
            user_error(
                "42601",
                "expected WAIT FOR PUBLICATION '<token>' IN VIEW <view>",
            )
        })?;
    let quoted = &trimmed[prefix.len()..marker_start];
    let view = &trimmed[marker_start + " IN VIEW ".len()..];
    if view.is_empty() {
        return Err(user_error(
            "42601",
            "expected WAIT FOR PUBLICATION '<token>' IN VIEW <view>",
        ));
    }
    let token = quoted
        .strip_prefix('\'')
        .and_then(|token| token.strip_suffix('\''))
        .ok_or_else(|| user_error("42601", "publication token must be a quoted string"))?;
    if !identifier_matches(view.trim(), &config.view_name)
        && !identifier_matches(
            view.trim(),
            &format!("{}.{}", config.schema_name, config.view_name),
        )
    {
        return Err(user_error(
            "42P01",
            "publication wait target is not the configured named view",
        ));
    }
    WriteToken::from_hex(token).map_err(runtime_error)?;
    Ok(Some(WaitRequest {
        token: token.to_owned(),
    }))
}

fn is_view_select(statement: &Statement, config: &PgWireConfig) -> PgWireResult<bool> {
    let Statement::Query(query) = statement else {
        return Ok(false);
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(false);
    };
    let valid_shape = is_plain_select(query, select)
        && select.projection.len() == 1
        && matches!(&select.projection[0], SelectItem::Wildcard(options) if options.opt_ilike.is_none() && options.opt_exclude.is_none() && options.opt_except.is_none() && options.opt_replace.is_none() && options.opt_rename.is_none() && options.opt_alias.is_none())
        && select.from.len() == 1
        && select.from[0].joins.is_empty();
    if !valid_shape {
        return Ok(false);
    }
    let Some(name) = plain_table_name(&select.from[0].relation) else {
        return Ok(false);
    };
    Ok(object_name_matches(
        name,
        &format!("{}.{}", config.schema_name, config.view_name),
    ) || object_name_matches(name, &config.view_name))
}

fn is_progress_select(statement: &Statement) -> PgWireResult<bool> {
    is_table_function_select(statement, "rockstream_progress")
}

fn is_catalog_select(statement: &Statement) -> PgWireResult<bool> {
    is_table_function_select(statement, "rockstream_catalog")
}

fn is_table_function_select(statement: &Statement, function_name: &str) -> PgWireResult<bool> {
    let Statement::Query(query) = statement else {
        return Ok(false);
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(false);
    };
    let valid_shape = is_plain_select(query, select)
        && select.projection.len() == 1
        && matches!(&select.projection[0], SelectItem::Wildcard(options) if options.opt_ilike.is_none() && options.opt_exclude.is_none() && options.opt_except.is_none() && options.opt_replace.is_none() && options.opt_rename.is_none() && options.opt_alias.is_none())
        && select.from.len() == 1
        && select.from[0].joins.is_empty();
    if !valid_shape {
        return Ok(false);
    }
    let Some(name) = plain_table_function_name(&select.from[0].relation) else {
        return Ok(false);
    };
    Ok(object_name_matches(name, function_name))
}

fn plain_table_name(relation: &TableFactor) -> Option<&ObjectName> {
    let TableFactor::Table {
        name,
        alias: None,
        args: None,
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = relation
    else {
        return None;
    };
    (with_hints.is_empty()
        && version.is_none()
        && !with_ordinality
        && partitions.is_empty()
        && json_path.is_none()
        && sample.is_none()
        && index_directives.is_empty()
        && inheritance.is_none())
    .then_some(name)
}

fn plain_table_function_name(relation: &TableFactor) -> Option<&ObjectName> {
    let TableFactor::Table {
        name,
        alias: None,
        args: Some(arguments),
        with_hints,
        version,
        with_ordinality,
        partitions,
        json_path,
        sample,
        index_directives,
        inheritance,
    } = relation
    else {
        return None;
    };
    (arguments.args.is_empty()
        && arguments.settings.is_none()
        && with_hints.is_empty()
        && version.is_none()
        && !with_ordinality
        && partitions.is_empty()
        && json_path.is_none()
        && sample.is_none()
        && index_directives.is_empty()
        && inheritance.is_none())
    .then_some(name)
}

fn is_status_select(statement: &Statement) -> bool {
    let Statement::Query(query) = statement else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if !is_plain_select(query, select) || !select.from.is_empty() || select.projection.len() != 1 {
        return false;
    }
    matches!(&select.projection[0], SelectItem::UnnamedExpr(Expr::Function(function)) if object_name_matches(&function.name, "rockstream_write_status") && !function.uses_odbc_syntax && matches!(function.parameters, FunctionArguments::None) && function.within_group.is_empty() && function.filter.is_none() && function.null_treatment.is_none() && function.over.is_none() && matches!(&function.args, FunctionArguments::List(arguments) if arguments.duplicate_treatment.is_none() && arguments.clauses.is_empty()))
}

fn is_plain_select(query: &Query, select: &Select) -> bool {
    query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.locks.is_empty()
        && query.for_clause.is_none()
        && query.settings.is_none()
        && query.format_clause.is_none()
        && query.pipe_operators.is_empty()
        && select.optimizer_hints.is_empty()
        && select.distinct.is_none()
        && select.select_modifiers.is_none()
        && select.top.is_none()
        && !select.top_before_distinct
        && select.exclude.is_none()
        && select.into.is_none()
        && select.lateral_views.is_empty()
        && select.prewhere.is_none()
        && select.selection.is_none()
        && select.connect_by.is_empty()
        && matches!(select.group_by, GroupByExpr::Expressions(ref expressions, ref modifiers) if expressions.is_empty() && modifiers.is_empty())
        && select.cluster_by.is_empty()
        && select.distribute_by.is_empty()
        && select.sort_by.is_empty()
        && select.having.is_none()
        && select.named_window.is_empty()
        && select.qualify.is_none()
        && !select.window_before_qualify
        && select.value_table_mode.is_none()
        && matches!(select.flavor, sqlparser::ast::SelectFlavor::Standard)
}

fn object_name_matches(actual: &ObjectName, configured: &str) -> bool {
    let configured = configured.split('.');
    actual.0.len() == configured.clone().count()
        && actual.0.iter().zip(configured).all(|(part, expected)| {
            part.as_ident()
                .is_some_and(|actual| sql_identifier_matches(actual, expected))
        })
}

fn identifier_matches(actual: &str, configured: &str) -> bool {
    let dialect = PostgreSqlDialect {};
    let Ok(mut parser) = Parser::new(&dialect).try_with_sql(actual) else {
        return false;
    };
    let Ok(actual) = parser.parse_multipart_identifier() else {
        return false;
    };
    object_name_matches(&ObjectName::from(actual), configured)
}

fn sql_identifier_matches(actual: &Ident, configured: &str) -> bool {
    if actual.quote_style.is_some() {
        actual.value == configured
    } else {
        actual.value.to_lowercase() == configured
    }
}

fn progress_fields(format: Option<&pgwire::api::portal::Format>) -> Vec<FieldInfo> {
    [
        ("accepted_upper", Type::INT8),
        ("computed_upper", Type::INT8),
        ("published_upper", Type::INT8),
        ("owner_generation", Type::INT8),
        ("quarantine_code", Type::TEXT),
        ("failed_epoch", Type::INT8),
        ("replay_state", Type::TEXT),
        ("dropped", Type::BOOL),
        ("last_apply_work", Type::INT8),
        ("retained_publications", Type::INT8),
        ("durable_read_pins", Type::INT8),
        ("last_published_snapshot_bytes", Type::INT8),
        ("last_accept_to_publish_micros", Type::INT8),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, (name, datatype))| {
        FieldInfo::new(
            name.to_owned(),
            None,
            None,
            datatype,
            format.map_or(FieldFormat::Text, |format| format.format_for(index)),
        )
    })
    .collect()
}

fn catalog_fields(format: Option<&pgwire::api::portal::Format>) -> Vec<FieldInfo> {
    [
        ("object_type", Type::TEXT),
        ("schema_name", Type::TEXT),
        ("object_name", Type::TEXT),
        ("schema_id", Type::TEXT),
        ("publication_group_id", Type::TEXT),
        ("view_id", Type::TEXT),
        ("dropped", Type::BOOL),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, (name, datatype))| {
        FieldInfo::new(
            name.to_owned(),
            None,
            None,
            datatype,
            format.map_or(FieldFormat::Text, |format| format.format_for(index)),
        )
    })
    .collect()
}

fn catalog_id(bytes: [u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(32);
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn schema_fields(
    schema: &Schema,
    format: Option<&pgwire::api::portal::Format>,
) -> PgWireResult<Vec<FieldInfo>> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let datatype = pg_type(field.data_type)?;
            let format = format.map_or(FieldFormat::Text, |format| format.format_for(index));
            if format == FieldFormat::Binary
                && matches!(
                    field.data_type,
                    LogicalType::Numeric | LogicalType::Decimal(_)
                )
            {
                return Err(user_error(
                    "0A000",
                    "binary NUMERIC result format is unsupported",
                ));
            }
            Ok(FieldInfo::new(
                field.name.clone(),
                None,
                None,
                datatype,
                format,
            ))
        })
        .collect()
}

fn pg_type(logical_type: LogicalType) -> PgWireResult<Type> {
    Ok(match logical_type {
        LogicalType::Boolean => Type::BOOL,
        LogicalType::SmallInt => Type::INT2,
        LogicalType::Integer => Type::INT4,
        LogicalType::BigInt => Type::INT8,
        LogicalType::BinaryUtf8V1 => Type::TEXT,
        LogicalType::Numeric | LogicalType::Decimal(_) => Type::NUMERIC,
    })
}

fn encode_row(fields: &Arc<Vec<FieldInfo>>, schema: &Schema, row: &Row) -> PgWireResult<DataRow> {
    let mut encoder = DataRowEncoder::new(fields.clone());
    for (field, value) in schema.fields().iter().zip(row.values()) {
        match value {
            Value::Null => match field.data_type {
                LogicalType::Boolean => encoder.encode_field(&Option::<bool>::None)?,
                LogicalType::SmallInt => encoder.encode_field(&Option::<i16>::None)?,
                LogicalType::Integer => encoder.encode_field(&Option::<i32>::None)?,
                LogicalType::BigInt => encoder.encode_field(&Option::<i64>::None)?,
                LogicalType::BinaryUtf8V1 | LogicalType::Numeric | LogicalType::Decimal(_) => {
                    encoder.encode_field(&Option::<String>::None)?
                }
            },
            Value::Boolean(value) => encoder.encode_field(value)?,
            Value::SmallInt(value) => encoder.encode_field(value)?,
            Value::Integer(value) => encoder.encode_field(value)?,
            Value::BigInt(value) => encoder.encode_field(value)?,
            Value::Text(value) => encoder.encode_field(value)?,
            Value::Numeric(value) => encoder.encode_field(&value.to_string())?,
            Value::Decimal(value) => encoder.encode_field(&decimal_text(*value))?,
        }
    }
    Ok(encoder.take_row())
}

fn decode_parameters<S>(portal: &Portal<S>) -> PgWireResult<Vec<Value>>
where
    S: Clone,
{
    if portal.parameters.len() != portal.statement.parameter_types.len() {
        return Err(user_error(
            "08P01",
            "parameter count does not match the prepared statement",
        ));
    }
    let total = portal
        .parameters
        .iter()
        .filter_map(|value| value.as_ref())
        .try_fold(0usize, |sum, value| sum.checked_add(value.len()));
    if total.is_none_or(|bytes| bytes > 1_048_576) {
        return Err(user_error(
            "54000",
            "parameter payload exceeds the server limit",
        ));
    }
    portal
        .statement
        .parameter_types
        .iter()
        .enumerate()
        .map(|(index, ty)| {
            let ty = ty
                .as_ref()
                .filter(|ty| **ty != Type::UNKNOWN)
                .ok_or_else(|| {
                    user_error(
                        "42P18",
                        "parameter types must be supplied with prepare_typed",
                    )
                })?;
            if portal.parameters[index].is_none() {
                return Ok(Value::Null);
            }
            match *ty {
                Type::BOOL => portal.parameter(index, ty)?.map(Value::Boolean),
                Type::INT2 => portal.parameter(index, ty)?.map(Value::SmallInt),
                Type::INT4 => portal.parameter(index, ty)?.map(Value::Integer),
                Type::INT8 => portal.parameter(index, ty)?.map(Value::BigInt),
                Type::TEXT | Type::VARCHAR | Type::BPCHAR => {
                    portal.parameter(index, ty)?.map(Value::Text)
                }
                Type::NUMERIC if portal.parameter_format.is_text(index) => {
                    let bytes = portal.parameters[index]
                        .as_ref()
                        .expect("checked for NULL above");
                    Some(Value::Text(
                        std::str::from_utf8(bytes)
                            .map_err(|_| user_error("22P02", "DECIMAL parameter is not UTF-8"))?
                            .to_owned(),
                    ))
                }
                Type::NUMERIC => {
                    return Err(user_error(
                        "0A000",
                        "binary NUMERIC parameters are unsupported",
                    ));
                }
                _ => {
                    return Err(user_error(
                        "0A000",
                        &format!("wire parameter type {} is unsupported", ty.name()),
                    ));
                }
            }
            .ok_or_else(|| {
                user_error(
                    "22004",
                    "null parameter must be cast to a declared column type",
                )
            })
        })
        .collect()
}

fn expression_value(expression: &Expr, parameters: &[Value]) -> PgWireResult<Value> {
    match expression {
        Expr::Value(value) => match &value.value {
            SqlValue::Placeholder(name) => {
                let index = name
                    .strip_prefix('$')
                    .and_then(|number| number.parse::<usize>().ok())
                    .and_then(|number| number.checked_sub(1))
                    .ok_or_else(|| user_error("42P02", "unsupported parameter marker"))?;
                parameters
                    .get(index)
                    .cloned()
                    .ok_or_else(|| user_error("42P02", "parameter index is out of range"))
            }
            SqlValue::Number(number, _) if number.contains('.') => Ok(Value::Text(number.clone())),
            SqlValue::Number(number, _) => number
                .parse::<i64>()
                .map(Value::BigInt)
                .map_err(|_| user_error("22003", "integer literal is out of range")),
            SqlValue::SingleQuotedString(text) | SqlValue::DoubleQuotedString(text) => {
                Ok(Value::Text(text.clone()))
            }
            SqlValue::Boolean(value) => Ok(Value::Boolean(*value)),
            SqlValue::Null => Ok(Value::Null),
            _ => Err(user_error(
                "0A000",
                "only scalar typed values are supported",
            )),
        },
        Expr::Nested(expression) => expression_value(expression, parameters),
        _ => Err(user_error(
            "0A000",
            "expressions beyond a single typed value are unsupported",
        )),
    }
}

fn user_error(code: &str, message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        SEVERITY_ERROR.to_owned(),
        code.to_owned(),
        message.to_owned(),
    )))
}

fn timeout_error(message: &str) -> PgWireError {
    user_error("57014", message)
}

fn runtime_error(error: RuntimeError) -> PgWireError {
    match error {
        RuntimeError::WrongToken => user_error("22023", "write token is invalid or expired"),
        RuntimeError::Backpressured => user_error("55P03", "the serving domain is backpressured"),
        RuntimeError::ViewDropped => user_error("42P01", "the named view was dropped"),
        RuntimeError::Metadata(error)
            if matches!(
                error.as_ref(),
                DurableError::Admission(rock_meta::Error::IdentityConflict)
            ) =>
        {
            user_error(
                "40001",
                "write identity was already used with different transaction bytes",
            )
        }
        RuntimeError::ViewQuarantined {
            published_upper,
            quarantine,
        } => user_error(
            "55000",
            &format!(
                "RS_VIEW_QUARANTINED: published_upper={published_upper:?}, failure={quarantine:?}"
            ),
        ),
        RuntimeError::AcceptedButUncomputed(error) => {
            let (token, error) = *error;
            user_error(
                "XX000",
                &format!(
                    "durable input accepted as {}; maintenance failed: {error:?}",
                    token.to_hex()
                ),
            )
        }
        other => user_error("XX000", &format!("Rockstream request failed: {other}")),
    }
}

#[derive(Debug)]
pub enum ServerError {
    InvalidConfig(&'static str),
    ServiceBusy,
    ServiceStopping,
    Runtime(RuntimeError),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for ServerError {}

impl From<RuntimeError> for ServerError {
    fn from(error: RuntimeError) -> Self {
        Self::Runtime(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStore, memory::InMemory, path::Path};
    use pgwire::api::auth::{AuthSource, LoginInfo, Password, cleartext::CleartextPasswordAuth};
    use rock_algebra::Plan;
    use rock_core::{Field, FieldId, RelationId};
    use rock_engine::Limits as EngineLimits;
    use rock_meta::{
        CatalogViewBinding, ClientGeneration, ClientId, DurableLimits, Fence, Limits,
        PublicationGroupId, RelationSchema, SchemaId, Scope, Sequence,
    };
    use rock_runtime::DurableViewPlan;
    use rock_sql::{Relation, bind_join};
    use std::{net::SocketAddr, sync::Arc};
    use tokio_postgres::types::{Format as PgFormat, IsNull, ToSql};
    use tokio_postgres::{NoTls, types::Type as PgType};

    const TEST_PRINCIPAL: &str = "test";
    const TEST_PASSWORD: &str = "rockstream-test-secret";

    fn exact_three_row_catalog_bytes() -> usize {
        3 * std::mem::size_of::<DataRow>()
            + 3 * 40
            + 2 * "schema".len()
            + "view".len()
            + 5 * 32
            + 2 * "analytics".len()
            + "retired".len()
            + "order_counts".len()
    }

    #[derive(Debug)]
    struct TestAuthSource;

    #[async_trait]
    impl AuthSource<String> for TestAuthSource {
        async fn get_password(&self, _login: &LoginInfo) -> PgWireResult<Password> {
            Ok(Password::new(None, Vec::new()))
        }

        async fn verify_password(
            &self,
            login: &LoginInfo,
            presented_password: &[u8],
        ) -> PgWireResult<Option<String>> {
            if presented_password != TEST_PASSWORD.as_bytes() {
                return Err(PgWireError::InvalidOptionValue(format!(
                    "test provider rejected {}",
                    String::from_utf8_lossy(presented_password)
                )));
            }
            if login.user() == Some("identityless") {
                return Ok(None);
            }
            Ok(login.user().map(str::to_owned))
        }
    }

    #[derive(Debug)]
    struct NumericText<'a>(&'a str);

    impl ToSql for NumericText<'_> {
        fn to_sql(
            &self,
            ty: &PgType,
            out: &mut bytes::BytesMut,
        ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
            if !Self::accepts(ty) {
                return Err(std::io::Error::other("expected NUMERIC").into());
            }
            out.extend_from_slice(self.0.as_bytes());
            Ok(IsNull::No)
        }

        fn accepts(ty: &PgType) -> bool {
            *ty == PgType::NUMERIC
        }

        fn to_sql_checked(
            &self,
            ty: &PgType,
            out: &mut bytes::BytesMut,
        ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
            self.to_sql(ty, out)
        }

        fn encode_format(&self, _ty: &PgType) -> PgFormat {
            PgFormat::Text
        }
    }

    fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
        Field {
            id: FieldId(id),
            name: name.to_owned(),
            data_type,
            nullable: false,
        }
    }

    fn schemas_and_plan() -> ([RelationSchema; 2], Plan) {
        let mut amount = field(
            5,
            "amount",
            LogicalType::Decimal(rock_core::decimal::DecimalType::new(6, 2).unwrap()),
        );
        amount.nullable = true;
        let customers = Schema::new(vec![
            field(1, "customer_id", LogicalType::BigInt),
            field(2, "region", LogicalType::BinaryUtf8V1),
            amount,
        ])
        .unwrap();
        let orders = Schema::new(vec![
            field(3, "order_id", LogicalType::BigInt),
            field(4, "customer_id", LogicalType::BigInt),
        ])
        .unwrap();
        let customer_key = Schema::new(vec![field(1, "customer_id", LogicalType::BigInt)]).unwrap();
        let order_key = Schema::new(vec![field(3, "order_id", LogicalType::BigInt)]).unwrap();
        let schemas = [
            RelationSchema {
                relation: RelationId(1),
                version: 1,
                key: customer_key,
                image: customers,
            },
            RelationSchema {
                relation: RelationId(2),
                version: 1,
                key: order_key,
                image: orders,
            },
        ];
        let plan = bind_join(
            "SELECT c.region, COUNT(*) AS order_count FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region",
            &[
                Relation { id: RelationId(1), name: "customers", schema: &schemas[0].image },
                Relation { id: RelationId(2), name: "orders", schema: &schemas[1].image },
            ],
        ).unwrap();
        (schemas, plan)
    }

    fn limits() -> (DurableLimits, rock_runtime::RuntimeLimits) {
        (
            DurableLimits {
                admission: Limits {
                    max_clients: 4,
                    max_outcomes: 32,
                    max_sequence_span: 64,
                    max_changes_per_transaction: 16,
                    max_transaction_bytes: 64 * 1024,
                    max_primary_key_images: 64,
                    max_primary_key_bytes: 64 * 1024,
                },
                max_manifest_bytes: 64 * 1024,
                max_segment_bytes: 64 * 1024,
                max_input_segments: 16,
                max_attempts: 4,
                max_publication_groups: 4,
                max_group_members: 4,
                max_read_pins: 8,
                max_quarantine_retained_segments: 4,
            },
            rock_runtime::RuntimeLimits {
                engine: EngineLimits {
                    input_rows: 32,
                    state_rows: 128,
                    output_rows: 128,
                    bytes: 1_000_000,
                    work: 10_000_000,
                },
                max_snapshot_bytes: 64 * 1024,
                max_plan_descriptor_bytes: 128 * 1024,
            },
        )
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

    fn fence(generation: u64) -> Fence {
        Fence {
            owner_generation: generation,
            catalog_revision: 1,
            authorization_revision: 1,
        }
    }

    fn row(schema: &Schema, values: Vec<Value>) -> Row {
        Row::new(schema, values).unwrap()
    }

    fn config(schemas: &[RelationSchema; 2]) -> PgWireConfig {
        PgWireConfig {
            principal: TEST_PRINCIPAL.to_owned(),
            schema_id: SchemaId([6; 16]),
            authorization: AuthorizationPolicy {
                owner_principal: TEST_PRINCIPAL.to_owned(),
                principals: vec![
                    rock_meta::CatalogPrincipal {
                        name: TEST_PRINCIPAL.to_owned(),
                        secret_reference: rock_meta::SecretReference::new(
                            "env:ROCKSTREAM_TEST_PASSWORD",
                        )
                        .unwrap(),
                    },
                    rock_meta::CatalogPrincipal {
                        name: "reports_reader".to_owned(),
                        secret_reference: rock_meta::SecretReference::new(
                            "env:ROCKSTREAM_READER_PASSWORD",
                        )
                        .unwrap(),
                    },
                    rock_meta::CatalogPrincipal {
                        name: "ungranted_reader".to_owned(),
                        secret_reference: rock_meta::SecretReference::new(
                            "env:ROCKSTREAM_UNGRANTED_PASSWORD",
                        )
                        .unwrap(),
                    },
                ],
                grants: vec![rock_meta::CatalogGrant {
                    principal: "reports_reader".to_owned(),
                    schema_id: SchemaId([6; 16]),
                    view_id: ViewId(scope().stream),
                    privilege: CatalogPrivilege::Select,
                }],
            },
            schema_name: "analytics".to_owned(),
            view_name: "order_counts".to_owned(),
            group_id: PublicationGroupId(scope().stream),
            view_id: ViewId(scope().stream),
            client_id: ClientId(44),
            generation: ClientGeneration(1),
            tables: [
                InputTable {
                    name: "customers".to_owned(),
                    schema: schemas[0].clone(),
                },
                InputTable {
                    name: "orders".to_owned(),
                    schema: schemas[1].clone(),
                },
            ],
            max_connections: 8,
            allow_view_drop: true,
            max_statement_bytes: 16 * 1024,
            max_transaction_changes: 16,
            max_transaction_bytes: 64 * 1024,
            max_result_rows: 128,
            max_result_bytes: 64 * 1024,
            statement_timeout: Duration::from_secs(2),
        }
    }

    #[test]
    fn execute_row_hint_uses_existing_result_bounds() {
        let (schemas, _) = schemas_and_plan();
        let mut config = config(&schemas);
        let row_bytes = std::mem::size_of::<Row>().min(std::mem::size_of::<DataRow>());
        config.max_result_rows = 5;
        config.max_result_bytes = row_bytes * 3;
        assert_eq!(bounded_execute_rows(0, &config), 0);
        for rows in 1..=3 {
            assert_eq!(bounded_execute_rows(rows, &config), rows);
        }
        assert_eq!(bounded_execute_rows(4, &config), 0);
        assert_eq!(bounded_execute_rows(-1, &config), 0);
        assert_eq!(bounded_execute_rows(i32::MAX, &config), 0);

        config.max_result_rows = 1;
        assert_eq!(bounded_execute_rows(1, &config), 1);
        assert_eq!(bounded_execute_rows(2, &config), 0);

        config.max_result_rows = 5;
        config.max_result_bytes = 1;
        assert_eq!(bounded_execute_rows(1, &config), 1);
        assert_eq!(bounded_execute_rows(2, &config), 0);
    }

    #[test]
    fn server_result_limits_fail_closed_at_supported_ceiling() {
        let (schemas, _) = schemas_and_plan();
        let mut config = config(&schemas);
        assert!(validate_config(&config).is_ok());

        config.max_result_rows = MAX_RESULT_ROWS + 1;
        assert!(matches!(
            validate_config(&config),
            Err(ServerError::InvalidConfig(_))
        ));
        config.max_result_rows = MAX_RESULT_ROWS;
        config.max_result_bytes = MAX_RESULT_BYTES + 1;
        assert!(matches!(
            validate_config(&config),
            Err(ServerError::InvalidConfig(_))
        ));
        config.max_result_bytes = 1;
        config.max_result_rows = 1;
        assert!(validate_config(&config).is_ok());
    }

    async fn start_server<'plan>(
        schemas: &[RelationSchema; 2],
        plan: &'plan Plan,
    ) -> (
        PgWireServer<'plan, CleartextPasswordAuth<TestAuthSource>>,
        TcpListener,
    ) {
        start_server_with_limits(schemas, plan, 128, 128, 10_000_000).await
    }

    async fn start_server_with_limits<'plan>(
        schemas: &[RelationSchema; 2],
        plan: &'plan Plan,
        output_rows: usize,
        state_rows: usize,
        work: usize,
    ) -> (
        PgWireServer<'plan, CleartextPasswordAuth<TestAuthSource>>,
        TcpListener,
    ) {
        start_server_with_grouping(schemas, plan, output_rows, state_rows, work, false).await
    }

    async fn start_grouped_server<'plan>(
        schemas: &[RelationSchema; 2],
        plan: &'plan Plan,
    ) -> (
        PgWireServer<'plan, CleartextPasswordAuth<TestAuthSource>>,
        TcpListener,
    ) {
        start_server_with_grouping(schemas, plan, 128, 128, 10_000_000, true).await
    }

    async fn start_server_with_grouping<'plan>(
        schemas: &[RelationSchema; 2],
        plan: &'plan Plan,
        output_rows: usize,
        state_rows: usize,
        work: usize,
        grouped: bool,
    ) -> (
        PgWireServer<'plan, CleartextPasswordAuth<TestAuthSource>>,
        TcpListener,
    ) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (durable_limits, mut runtime_limits) = limits();
        runtime_limits.engine.output_rows = output_rows;
        runtime_limits.engine.state_rows = state_rows;
        runtime_limits.engine.work = work;
        let group = if grouped {
            PublicationGroupId([8; 16])
        } else {
            PublicationGroupId(scope().stream)
        };
        let view_id = ViewId(scope().stream);
        let sibling_view_id = ViewId([9; 16]);
        let engine_limits = runtime_limits.engine;
        let mut runtime = if grouped {
            DurableJoinCount::open_views(
                store,
                Path::from("pgwire-server-test"),
                scope(),
                fence(1),
                durable_limits,
                runtime_limits,
                schemas.clone(),
                &[
                    DurableViewPlan {
                        group_id: group,
                        view_id,
                        plan,
                        engine_limits,
                        catalog_binding: None,
                    },
                    DurableViewPlan {
                        group_id: group,
                        view_id: sibling_view_id,
                        plan,
                        engine_limits,
                        catalog_binding: None,
                    },
                ],
            )
            .await
            .unwrap()
        } else {
            DurableJoinCount::open(
                store,
                Path::from("pgwire-server-test"),
                scope(),
                fence(1),
                durable_limits,
                runtime_limits,
                schemas.clone(),
                plan,
            )
            .await
            .unwrap()
        };
        runtime
            .register_generation(ClientId(44), ClientGeneration(1))
            .await
            .unwrap();
        runtime
            .create_catalog_schema(SchemaId([6; 16]), "analytics")
            .await
            .unwrap();
        let mut catalog_views = vec![CatalogViewBinding {
            schema_id: SchemaId([6; 16]),
            schema_name: "analytics".to_owned(),
            view_name: "order_counts".to_owned(),
            view_id,
        }];
        if grouped {
            catalog_views.push(CatalogViewBinding {
                schema_id: SchemaId([6; 16]),
                schema_name: "analytics".to_owned(),
                view_name: "sibling_counts".to_owned(),
                view_id: sibling_view_id,
            });
        }
        runtime
            .create_catalog_views(group, &catalog_views)
            .await
            .unwrap();
        let customers = row(
            &schemas[0].image,
            vec![
                Value::BigInt(1),
                Value::Text("north".to_owned()),
                Value::Null,
            ],
        );
        let order1 = row(&schemas[1].image, vec![Value::BigInt(10), Value::BigInt(1)]);
        let order2 = row(&schemas[1].image, vec![Value::BigInt(11), Value::BigInt(2)]);
        let input = InputTransaction {
            identity: InputIdentity {
                client: ClientId(44),
                generation: ClientGeneration(1),
                sequence: Sequence(0),
            },
            fence: fence(1),
            schemas: schemas.to_vec(),
            source_transaction: None,
            changes: vec![
                PkChange::new(
                    PrimaryKey::new(RelationId(1), row(&schemas[0].key, vec![Value::BigInt(1)])),
                    None,
                    Some(customers),
                ),
                PkChange::new(
                    PrimaryKey::new(RelationId(2), row(&schemas[1].key, vec![Value::BigInt(10)])),
                    None,
                    Some(order1),
                ),
                PkChange::new(
                    PrimaryKey::new(RelationId(2), row(&schemas[1].key, vec![Value::BigInt(11)])),
                    None,
                    Some(order2),
                ),
            ],
        };
        let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
            panic!("seed write rejected")
        };
        if grouped {
            drop(
                runtime
                    .wait_for_view_publication(group, view_id, token)
                    .await
                    .unwrap(),
            );
        } else {
            drop(runtime.wait_for_publication(token).await.unwrap());
        }
        let mut server_config = config(schemas);
        server_config.group_id = group;
        let server = PgWireServer::new(
            runtime,
            server_config,
            CleartextPasswordAuth::new(Arc::new(TestAuthSource)),
        )
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        (server, listener)
    }

    async fn start_server_with_unrelated_group<'plan>(
        schemas: &[RelationSchema; 2],
        plan: &'plan Plan,
    ) -> (
        PgWireServer<'plan, CleartextPasswordAuth<TestAuthSource>>,
        TcpListener,
        PublicationGroupId,
        ViewId,
    ) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (durable_limits, runtime_limits) = limits();
        let target_group = PublicationGroupId(scope().stream);
        let target_view = ViewId(scope().stream);
        let unrelated_group = PublicationGroupId([8; 16]);
        let unrelated_view = ViewId([9; 16]);
        let mut runtime = DurableJoinCount::open_views(
            store,
            Path::from("pgwire-server-multi-group-test"),
            scope(),
            fence(1),
            durable_limits,
            runtime_limits,
            schemas.clone(),
            &[
                DurableViewPlan {
                    group_id: target_group,
                    view_id: target_view,
                    plan,
                    engine_limits: runtime_limits.engine,
                    catalog_binding: None,
                },
                DurableViewPlan {
                    group_id: unrelated_group,
                    view_id: unrelated_view,
                    plan,
                    engine_limits: runtime_limits.engine,
                    catalog_binding: None,
                },
            ],
        )
        .await
        .unwrap();
        runtime
            .register_generation(ClientId(44), ClientGeneration(1))
            .await
            .unwrap();
        runtime
            .create_catalog_schema(SchemaId([6; 16]), "analytics")
            .await
            .unwrap();
        runtime
            .create_catalog_views(
                target_group,
                &[CatalogViewBinding {
                    schema_id: SchemaId([6; 16]),
                    schema_name: "analytics".to_owned(),
                    view_name: "order_counts".to_owned(),
                    view_id: target_view,
                }],
            )
            .await
            .unwrap();
        runtime
            .create_catalog_views(
                unrelated_group,
                &[CatalogViewBinding {
                    schema_id: SchemaId([6; 16]),
                    schema_name: "analytics".to_owned(),
                    view_name: "unrelated_counts".to_owned(),
                    view_id: unrelated_view,
                }],
            )
            .await
            .unwrap();
        let customers = row(
            &schemas[0].image,
            vec![
                Value::BigInt(1),
                Value::Text("north".to_owned()),
                Value::Null,
            ],
        );
        let order = row(&schemas[1].image, vec![Value::BigInt(10), Value::BigInt(1)]);
        let input = InputTransaction {
            identity: InputIdentity {
                client: ClientId(44),
                generation: ClientGeneration(1),
                sequence: Sequence(0),
            },
            fence: fence(1),
            schemas: schemas.to_vec(),
            source_transaction: None,
            changes: vec![
                PkChange::new(
                    PrimaryKey::new(RelationId(1), row(&schemas[0].key, vec![Value::BigInt(1)])),
                    None,
                    Some(customers),
                ),
                PkChange::new(
                    PrimaryKey::new(RelationId(2), row(&schemas[1].key, vec![Value::BigInt(10)])),
                    None,
                    Some(order),
                ),
            ],
        };
        let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
            panic!("seed write rejected")
        };
        drop(
            runtime
                .wait_for_view_publication(target_group, target_view, token)
                .await
                .unwrap(),
        );
        drop(
            runtime
                .wait_for_view_publication(unrelated_group, unrelated_view, token)
                .await
                .unwrap(),
        );
        let server = PgWireServer::new(
            runtime,
            config(schemas),
            CleartextPasswordAuth::new(Arc::new(TestAuthSource)),
        )
        .await
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        (server, listener, unrelated_group, unrelated_view)
    }

    fn connection_config(address: SocketAddr) -> String {
        connection_config_for(address, TEST_PRINCIPAL, TEST_PASSWORD)
    }

    fn connection_config_for(address: SocketAddr, user: &str, password: &str) -> String {
        format!(
            "host={} port={} user={} password={} dbname=test sslmode=disable",
            address.ip(),
            address.port(),
            user,
            password,
        )
    }

    async fn assert_authentication_rejected(address: SocketAddr, user: &str, password: &str) {
        let error =
            match tokio_postgres::connect(&connection_config_for(address, user, password), NoTls)
                .await
            {
                Err(error) => error,
                Ok((client, connection)) => {
                    drop(client);
                    tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    panic!("unauthorized pgwire principal reached ReadyForQuery")
                }
            };
        let db_error = error
            .as_db_error()
            .expect("authentication error is from pgwire");
        assert_eq!(db_error.code().code(), "28P01");
        assert!(!error.to_string().contains(password));
        assert!(!format!("{error:?}").contains(password));
    }

    #[tokio::test]
    async fn pgwire_requires_authenticated_configured_principal_and_redacts_secrets() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            assert_authentication_rejected(address, "other", TEST_PASSWORD).await;
            let rejected_secret = "must-not-appear-in-an-error";
            assert_authentication_rejected(address, TEST_PRINCIPAL, rejected_secret).await;
            assert_authentication_rejected(address, "identityless", TEST_PASSWORD).await;
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn pgwire_execute_row_hint_is_bounded_and_preserves_portal_results() {
        let (schemas, plan) = schemas_and_plan();
        let (mut server, listener) = start_server(&schemas, &plan).await;
        Arc::get_mut(&mut server.state)
            .unwrap()
            .config
            .max_result_rows = 2;
        {
            let mut runtime = server.state.runtime.lock().await;
            let input = InputTransaction {
                identity: InputIdentity {
                    client: ClientId(44),
                    generation: ClientGeneration(1),
                    sequence: Sequence(1),
                },
                fence: runtime.fence(),
                schemas: schemas.to_vec(),
                source_transaction: None,
                changes: vec![PkChange::new(
                    PrimaryKey::new(RelationId(1), row(&schemas[0].key, vec![Value::BigInt(2)])),
                    None,
                    Some(row(
                        &schemas[0].image,
                        vec![
                            Value::BigInt(2),
                            Value::Text("south".to_owned()),
                            Value::Null,
                        ],
                    )),
                )],
            };
            let AcceptResult::Accepted(token) = runtime.accept(input).await.unwrap() else {
                panic!("input rejected");
            };
            drop(runtime.wait_for_publication(token).await.unwrap());
        }
        let address = listener.local_addr().unwrap();
        let transcript = async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpStream;

            fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
                let mut frame = vec![tag];
                frame.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
                frame.extend_from_slice(body);
                frame
            }
            async fn read_frame(socket: &mut TcpStream) -> (u8, Vec<u8>) {
                let tag = socket.read_u8().await.unwrap();
                let length = socket.read_i32().await.unwrap();
                assert!((4..=65536).contains(&length));
                let mut body = vec![0; usize::try_from(length - 4).unwrap()];
                socket.read_exact(&mut body).await.unwrap();
                (tag, body)
            }
            async fn cycle(socket: &mut TcpStream, frames: &[u8]) -> Vec<(u8, Vec<u8>)> {
                socket.write_all(frames).await.unwrap();
                let mut received = Vec::new();
                loop {
                    let message = read_frame(socket).await;
                    let ready = message.0 == b'Z';
                    received.push(message);
                    if ready {
                        return received;
                    }
                }
            }
            fn parse(name: &str, sql: &str) -> Vec<u8> {
                let mut body = Vec::new();
                body.extend_from_slice(name.as_bytes());
                body.push(0);
                body.extend_from_slice(sql.as_bytes());
                body.push(0);
                body.extend_from_slice(&0i16.to_be_bytes());
                frame(b'P', &body)
            }
            fn bind(portal: &str, statement: &str) -> Vec<u8> {
                let mut body = Vec::new();
                body.extend_from_slice(portal.as_bytes());
                body.push(0);
                body.extend_from_slice(statement.as_bytes());
                body.push(0);
                body.extend_from_slice(&[0; 6]);
                frame(b'B', &body)
            }
            fn execute(portal: &str, limit: i32) -> Vec<u8> {
                let mut body = portal.as_bytes().to_vec();
                body.push(0);
                body.extend_from_slice(&limit.to_be_bytes());
                frame(b'E', &body)
            }
            fn rows(messages: &[(u8, Vec<u8>)]) -> Vec<(String, String)> {
                messages
                    .iter()
                    .filter(|message| message.0 == b'D')
                    .map(|(_, body)| {
                        assert_eq!(&body[..2], &2i16.to_be_bytes());
                        let first =
                            usize::try_from(i32::from_be_bytes(body[2..6].try_into().unwrap()))
                                .unwrap();
                        let second_start = 6 + first;
                        let second = usize::try_from(i32::from_be_bytes(
                            body[second_start..second_start + 4].try_into().unwrap(),
                        ))
                        .unwrap();
                        assert_eq!(body.len(), second_start + 4 + second);
                        (
                            String::from_utf8(body[6..second_start].to_vec()).unwrap(),
                            String::from_utf8(body[second_start + 4..].to_vec()).unwrap(),
                        )
                    })
                    .collect()
            }

            let mut socket = TcpStream::connect(address).await.unwrap();
            let mut startup = b"\0\x03\0\0user\0test\0database\0test\0\0".to_vec();
            let mut packet = i32::try_from(startup.len() + 4)
                .unwrap()
                .to_be_bytes()
                .to_vec();
            packet.append(&mut startup);
            socket.write_all(&packet).await.unwrap();
            let auth = read_frame(&mut socket).await;
            assert_eq!(
                (auth.0, auth.1.as_slice()),
                (b'R', 3i32.to_be_bytes().as_slice())
            );
            let mut password = TEST_PASSWORD.as_bytes().to_vec();
            password.push(0);
            let messages = cycle(&mut socket, &frame(b'p', &password)).await;
            assert!(messages.iter().all(|message| message.0 != b'E'));

            let mut command = parse("cmd", "SET rockstream.read_policy = 'latest_committed'");
            command.extend(bind("cmdportal", "cmd"));
            command.extend(execute("cmdportal", i32::MAX));
            command.extend(frame(b'S', &[]));
            let messages = cycle(&mut socket, &command).await;
            assert!(messages.iter().any(|message| message.0 == b'C'));
            assert!(messages.iter().all(|message| message.0 != b'E'));
            let messages = cycle(&mut socket, &frame(b'Q', b"BEGIN READ ONLY\0")).await;
            assert!(messages.iter().all(|message| message.0 != b'E'));

            let mut partial = parse("stmt", "SELECT * FROM analytics.order_counts");
            partial.extend(bind("partial", "stmt"));
            partial.extend(execute("partial", 1));
            partial.extend(frame(b'S', &[]));
            let messages = cycle(&mut socket, &partial).await;
            assert_eq!(rows(&messages), [("north".to_owned(), "1".to_owned())]);
            assert!(messages.iter().any(|message| message.0 == b's'));
            let mut rest = execute("partial", 3);
            rest.extend(frame(b'S', &[]));
            let messages = cycle(&mut socket, &rest).await;
            assert_eq!(rows(&messages), [("south".to_owned(), "1".to_owned())]);
            assert!(messages.iter().any(|message| message.0 == b'C'));
            for (index, limit) in [-1, i32::MIN, 0, i32::MAX].into_iter().enumerate() {
                let portal = format!("portal{index}");
                let mut request = bind(&portal, "stmt");
                request.extend(execute(&portal, limit));
                request.extend(frame(b'S', &[]));
                let messages = cycle(&mut socket, &request).await;
                assert_eq!(
                    rows(&messages),
                    [
                        ("north".to_owned(), "1".to_owned()),
                        ("south".to_owned(), "1".to_owned())
                    ]
                );
                assert!(messages.iter().any(|message| message.0 == b'C'));
                assert!(messages.iter().all(|message| message.0 != b'E'));
            }
            let messages = cycle(&mut socket, &frame(b'Q', b"COMMIT\0")).await;
            assert!(messages.iter().all(|message| message.0 != b'E'));
            let messages = cycle(
                &mut socket,
                &frame(b'Q', b"SELECT * FROM analytics.order_counts\0"),
            )
            .await;
            assert_eq!(rows(&messages).len(), 2);
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(5), transcript) => result.unwrap(),
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn query_roles_are_grant_scoped_and_catalog_hides_ungranted_views() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_grouped_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript =
            async {
                let (reader, connection) = tokio_postgres::connect(
                    &connection_config_for(address, "reports_reader", TEST_PASSWORD),
                    NoTls,
                )
                .await
                .unwrap();
                tokio::spawn(async move { connection.await.unwrap() });

                let rows = reader
                    .query("SELECT * FROM analytics.order_counts", &[])
                    .await
                    .unwrap();
                assert!(!rows.is_empty());
                let catalog = reader
                    .query("SELECT * FROM rockstream_catalog()", &[])
                    .await
                    .unwrap();
                assert_eq!(catalog.len(), 2);
                assert!(catalog.iter().any(|row| {
                    row.get::<_, Option<String>>(2).as_deref() == Some("order_counts")
                }));
                assert!(!catalog.iter().any(|row| {
                    row.get::<_, Option<String>>(2).as_deref() == Some("sibling_counts")
                }));
                assert_sqlstate(
                    reader
                        .query("SELECT rockstream_write_status(0)", &[])
                        .await
                        .unwrap_err(),
                    "42501",
                );
                assert_sqlstate(
                    reader
                        .simple_query("INSERT INTO orders (order_id, customer_id) VALUES (99, 1)")
                        .await
                        .unwrap_err(),
                    "42501",
                );
                assert_sqlstate(
                    reader
                        .simple_query("DROP VIEW analytics.order_counts")
                        .await
                        .unwrap_err(),
                    "42501",
                );

                let (ungranted, connection) = tokio_postgres::connect(
                    &connection_config_for(address, "ungranted_reader", TEST_PASSWORD),
                    NoTls,
                )
                .await
                .unwrap();
                tokio::spawn(async move { connection.await.unwrap() });
                assert_sqlstate(
                    ungranted
                        .query("SELECT * FROM analytics.order_counts", &[])
                        .await
                        .unwrap_err(),
                    "42501",
                );
                assert!(
                    ungranted
                        .query("SELECT * FROM rockstream_catalog()", &[])
                        .await
                        .unwrap()
                        .is_empty()
                );
                assert_sqlstate(
                    ungranted
                        .query("SELECT * FROM rockstream_progress()", &[])
                        .await
                        .unwrap_err(),
                    "42501",
                );
            };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[test]
    fn server_rejects_grants_outside_its_routed_view() {
        let (schemas, _) = schemas_and_plan();
        let mut config = config(&schemas);
        config.authorization.grants[0].view_id = ViewId([99; 16]);
        assert!(matches!(
            validate_config(&config),
            Err(ServerError::InvalidConfig(_))
        ));
    }

    fn assert_sqlstate(error: tokio_postgres::Error, expected: &str) {
        let actual = error
            .as_db_error()
            .expect("expected a PostgreSQL server error")
            .code()
            .code();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn select_grant_can_read_progress_for_its_single_view() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (reader, connection) = tokio_postgres::connect(
                &connection_config_for(address, "reports_reader", TEST_PASSWORD),
                NoTls,
            )
            .await
            .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let progress = reader
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(progress.get::<_, i64>(2), 1);
            assert_eq!(progress.get::<_, Option<i64>>(10), None);
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn query_progress_hides_root_wide_pins_from_ungranted_groups() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener, unrelated_group, unrelated_view) =
            start_server_with_unrelated_group(&schemas, &plan).await;
        let sibling_pin = {
            let mut runtime = server.state.runtime.lock().await;
            let (pin, _) = runtime
                .pin_view_latest_durably(unrelated_group, unrelated_view, ReadPinId([77; 16]))
                .await
                .unwrap();
            assert_eq!(runtime.read_pin_count(), 1);
            pin
        };
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (reader, connection) = tokio_postgres::connect(
                &connection_config_for(address, "reports_reader", TEST_PASSWORD),
                NoTls,
            )
            .await
            .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let progress = reader
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(progress.get::<_, Option<i64>>(10), None);

            let (owner, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let owner_progress = owner
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(owner_progress.get::<_, Option<i64>>(10), Some(1));
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
        drop(sibling_pin);
    }

    #[tokio::test]
    async fn postgres_progress_relation_reports_exact_group_progress() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });

            let progress = client
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(
                progress
                    .columns()
                    .iter()
                    .map(|column| column.name())
                    .collect::<Vec<_>>(),
                [
                    "accepted_upper",
                    "computed_upper",
                    "published_upper",
                    "owner_generation",
                    "quarantine_code",
                    "failed_epoch",
                    "replay_state",
                    "dropped",
                    "last_apply_work",
                    "retained_publications",
                    "durable_read_pins",
                    "last_published_snapshot_bytes",
                    "last_accept_to_publish_micros",
                ]
            );
            assert_eq!(progress.get::<_, i64>(0), 1);
            assert_eq!(progress.get::<_, i64>(1), 1);
            assert_eq!(progress.get::<_, i64>(2), 1);
            assert_eq!(progress.get::<_, i64>(3), 1);
            assert_eq!(progress.get::<_, Option<String>>(4), None);
            assert_eq!(progress.get::<_, Option<i64>>(5), None);
            assert_eq!(progress.get::<_, Option<String>>(6), None);
            assert!(!progress.get::<_, bool>(7));
            let last_apply_work = progress.get::<_, i64>(8);
            assert!(last_apply_work > 0);
            assert_eq!(
                usize::try_from(last_apply_work).unwrap(),
                server
                    .state
                    .runtime
                    .lock()
                    .await
                    .last_apply_work_for_group(server.state.config.group_id)
                    .unwrap()
            );
            assert!(progress.get::<_, i64>(9) > 0);
            assert_eq!(progress.get::<_, i64>(10), 0);
            let snapshot_bytes = progress.get::<_, Option<i64>>(11);
            assert!(snapshot_bytes.is_some_and(|bytes| bytes > 0));
            let accept_to_publish_micros = progress.get::<_, Option<i64>>(12);
            assert!(accept_to_publish_micros.is_some_and(|micros| micros >= 0));

            assert!(
                client
                    .query("SELECT * FROM unknown_progress()", &[])
                    .await
                    .is_err()
            );
            assert!(
                client
                    .query("SELECT accepted_upper FROM rockstream_progress()", &[],)
                    .await
                    .is_err()
            );
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn source_admission_shares_runtime_with_pgwire_reads() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let source = server.source_admission_handle();
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            assert!(matches!(
                source
                    .register_generation(ClientId(44), ClientGeneration(1))
                    .await,
                Err(ServerError::InvalidConfig(_))
            ));
            assert!(matches!(
                source
                    .accept_transaction(
                        SourceTransactionIdentity {
                            source: ClientId(44),
                            incarnation: ClientGeneration(1),
                            commit_position: rock_meta::SourcePosition(50),
                        },
                        schemas.to_vec(),
                        Vec::new(),
                    )
                    .await,
                Err(ServerError::InvalidConfig(_))
            ));
            source
                .register_generation(ClientId(45), ClientGeneration(1))
                .await
                .unwrap();
            assert_eq!(
                source
                    .latest_accepted_source_transaction(ClientId(45), ClientGeneration(1))
                    .await
                    .unwrap(),
                None
            );

            let customer_key =
                PrimaryKey::new(RelationId(1), row(&schemas[0].key, vec![Value::BigInt(2)]));
            let south = row(
                &schemas[0].image,
                vec![
                    Value::BigInt(2),
                    Value::Text("south".to_owned()),
                    Value::Null,
                ],
            );
            let AcceptResult::Accepted(token) = source
                .accept_transaction(
                    SourceTransactionIdentity {
                        source: ClientId(45),
                        incarnation: ClientGeneration(1),
                        commit_position: rock_meta::SourcePosition(100),
                    },
                    schemas.to_vec(),
                    vec![PkChange::new(customer_key, None, Some(south))],
                )
                .await
                .unwrap()
            else {
                panic!("source insert was rejected")
            };
            assert_eq!(
                source
                    .latest_accepted_source_transaction(ClientId(45), ClientGeneration(1))
                    .await
                    .unwrap(),
                Some(SourceTransactionIdentity {
                    source: ClientId(45),
                    incarnation: ClientGeneration(1),
                    commit_position: rock_meta::SourcePosition(100),
                })
            );
            source.wait_for_publication(token).await.unwrap();
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            let mut actual = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<Vec<_>>();
            actual.sort();
            assert_eq!(actual, [("north".to_owned(), 1), ("south".to_owned(), 1)]);
            let AcceptResult::Accepted(delete_token) = source
                .accept_transaction(
                    SourceTransactionIdentity {
                        source: ClientId(45),
                        incarnation: ClientGeneration(1),
                        commit_position: rock_meta::SourcePosition(200),
                    },
                    schemas.to_vec(),
                    vec![PkChange::new(
                        PrimaryKey::new(
                            RelationId(1),
                            row(&schemas[0].key, vec![Value::BigInt(2)]),
                        ),
                        Some(row(
                            &schemas[0].image,
                            vec![
                                Value::BigInt(2),
                                Value::Text("south".to_owned()),
                                Value::Null,
                            ],
                        )),
                        None,
                    )],
                )
                .await
                .unwrap()
            else {
                panic!("source delete was rejected")
            };
            source.wait_for_publication(delete_token).await.unwrap();
            assert_eq!(
                source
                    .latest_accepted_source_transaction(ClientId(45), ClientGeneration(1))
                    .await
                    .unwrap(),
                Some(SourceTransactionIdentity {
                    source: ClientId(45),
                    incarnation: ClientGeneration(1),
                    commit_position: rock_meta::SourcePosition(200),
                })
            );
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            let actual = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<Vec<_>>();
            assert_eq!(actual, [("north".to_owned(), 1)]);
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn source_admission_fails_fast_when_operation_capacity_is_full() {
        let (schemas, plan) = schemas_and_plan();
        let (server, _) = start_server(&schemas, &plan).await;
        let source = server.source_admission_handle();
        let permits = server
            .state
            .operation_slots
            .clone()
            .acquire_many_owned(server.state.config.max_connections as u32)
            .await
            .unwrap();
        assert!(matches!(
            source
                .register_generation(ClientId(45), ClientGeneration(1))
                .await,
            Err(ServerError::ServiceBusy)
        ));
        drop(permits);
    }

    #[test]
    fn progress_table_function_does_not_shadow_a_configured_view() {
        let (schemas, _) = schemas_and_plan();
        let mut config = config(&schemas);
        config.view_name = "rockstream_progress".to_owned();
        let view = Parser::parse_sql(
            &PostgreSqlDialect {},
            "SELECT * FROM analytics.rockstream_progress",
        )
        .unwrap()
        .remove(0);
        let progress =
            Parser::parse_sql(&PostgreSqlDialect {}, "SELECT * FROM rockstream_progress()")
                .unwrap()
                .remove(0);
        assert!(is_view_select(&view, &config).unwrap());
        assert!(!is_progress_select(&view).unwrap());
        assert!(is_progress_select(&progress).unwrap());
        assert!(!is_view_select(&progress, &config).unwrap());
    }

    #[test]
    fn catalog_table_function_is_strict_and_does_not_shadow_a_view() {
        let (schemas, _) = schemas_and_plan();
        let mut config = config(&schemas);
        config.view_name = "rockstream_catalog".to_owned();
        let view = Parser::parse_sql(
            &PostgreSqlDialect {},
            "SELECT * FROM analytics.rockstream_catalog",
        )
        .unwrap()
        .remove(0);
        let catalog =
            Parser::parse_sql(&PostgreSqlDialect {}, "SELECT * FROM rockstream_catalog()")
                .unwrap()
                .remove(0);
        assert!(is_view_select(&view, &config).unwrap());
        assert!(!is_catalog_select(&view).unwrap());
        assert!(is_catalog_select(&catalog).unwrap());
        assert!(!is_view_select(&catalog, &config).unwrap());

        for sql in [
            "SELECT * FROM rockstream_catalog(1)",
            "SELECT * FROM rockstream_catalog() AS catalog",
            "SELECT * FROM public.rockstream_catalog()",
            "SELECT * FROM rockstream_catalog() WHERE dropped = false",
            "SELECT * FROM rockstream_catalog() JOIN analytics.order_counts ON true",
        ] {
            let statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)
                .unwrap()
                .remove(0);
            assert!(!is_catalog_select(&statement).unwrap(), "{sql}");
        }
    }

    #[tokio::test]
    async fn postgres_catalog_function_reports_durable_names_ids_and_tombstones() {
        let (schemas, plan) = schemas_and_plan();
        let (mut server, listener) = start_server(&schemas, &plan).await;
        {
            let mut runtime = server.state.runtime.lock().await;
            runtime
                .create_catalog_schema(SchemaId([7; 16]), "retired")
                .await
                .unwrap();
            runtime
                .drop_catalog_schema(SchemaId([7; 16]))
                .await
                .unwrap();
        }
        let state = Arc::get_mut(&mut server.state).unwrap();
        state.config.max_result_rows = 3;
        state.config.max_result_bytes = exact_three_row_catalog_bytes();
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });

            let rows = client
                .query("SELECT * FROM rockstream_catalog()", &[])
                .await
                .unwrap();
            assert_eq!(
                rows[0]
                    .columns()
                    .iter()
                    .map(|column| column.name())
                    .collect::<Vec<_>>(),
                [
                    "object_type",
                    "schema_name",
                    "object_name",
                    "schema_id",
                    "publication_group_id",
                    "view_id",
                    "dropped",
                ]
            );
            let mut actual = rows
                .iter()
                .map(|row| {
                    (
                        row.get::<_, String>(0),
                        row.get::<_, String>(1),
                        row.get::<_, Option<String>>(2),
                        row.get::<_, String>(3),
                        row.get::<_, Option<String>>(4),
                        row.get::<_, Option<String>>(5),
                        row.get::<_, bool>(6),
                    )
                })
                .collect::<Vec<_>>();
            actual.sort();
            let schema_id = catalog_id([6; 16]);
            let group_id = catalog_id(scope().stream);
            let mut expected = vec![
                (
                    "schema".to_owned(),
                    "analytics".to_owned(),
                    None,
                    schema_id.clone(),
                    None,
                    None,
                    false,
                ),
                (
                    "schema".to_owned(),
                    "retired".to_owned(),
                    None,
                    catalog_id([7; 16]),
                    None,
                    None,
                    true,
                ),
                (
                    "view".to_owned(),
                    "analytics".to_owned(),
                    Some("order_counts".to_owned()),
                    schema_id,
                    Some(group_id.clone()),
                    Some(group_id),
                    false,
                ),
            ];
            expected.sort();
            assert_eq!(actual, expected);
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_drop_view_rejects_group_member_without_retiring_publication() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_grouped_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });

            let error = client
                .simple_query("DROP VIEW analytics.order_counts")
                .await
                .expect_err("one member cannot retire its grouped publication");
            assert_eq!(error.as_db_error().unwrap().code().code(), "0A000");
            let catalog = client
                .query("SELECT * FROM rockstream_catalog()", &[])
                .await
                .unwrap();
            let mut names = catalog
                .iter()
                .filter(|row| row.get::<_, String>(0) == "view")
                .map(|row| {
                    assert!(!row.get::<_, bool>(6));
                    row.get::<_, String>(2)
                })
                .collect::<Vec<_>>();
            names.sort();
            assert_eq!(names, ["order_counts", "sibling_counts"]);

            let progress = client
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert!(!progress.get::<_, bool>(7));
            assert!(progress.get::<_, i64>(9) > 0);
            assert_eq!(progress.get::<_, i64>(10), 0);
            let result = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].get::<_, String>(0), "north");
            assert_eq!(result[0].get::<_, i64>(1), 1);
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_progress_reports_retained_history_after_drop_until_read_pin_release() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (reader, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let (manager, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });

            reader.simple_query("BEGIN READ ONLY").await.unwrap();
            let before = manager
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert!(!before.get::<_, bool>(7));
            let retained = before.get::<_, i64>(9);
            assert!(retained > 0);
            assert_eq!(before.get::<_, i64>(10), 1);
            let snapshot_bytes = before.get::<_, Option<i64>>(11);
            assert!(snapshot_bytes.is_some_and(|bytes| bytes > 0));

            manager
                .simple_query("DROP VIEW analytics.order_counts")
                .await
                .unwrap();
            let dropped = manager
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert!(dropped.get::<_, bool>(7));
            assert_eq!(dropped.get::<_, i64>(9), retained);
            assert_eq!(dropped.get::<_, i64>(10), 1);
            assert_eq!(dropped.get::<_, Option<i64>>(11), snapshot_bytes);

            let pinned_rows = reader
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(pinned_rows.len(), 1);
            assert_eq!(pinned_rows[0].get::<_, String>(0), "north");
            assert_eq!(pinned_rows[0].get::<_, i64>(1), 1);
            reader.simple_query("COMMIT").await.unwrap();

            let released = manager
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert!(released.get::<_, bool>(7));
            assert_eq!(released.get::<_, i64>(9), retained);
            assert_eq!(released.get::<_, i64>(10), 0);
            assert_eq!(released.get::<_, Option<i64>>(11), snapshot_bytes);
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_catalog_function_rejects_transactional_reads() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });

            for begin in ["BEGIN", "BEGIN READ ONLY"] {
                client.simple_query(begin).await.unwrap();
                let error = client
                    .simple_query("SELECT * FROM rockstream_catalog()")
                    .await
                    .unwrap_err();
                let error = error
                    .as_db_error()
                    .expect("transactional catalog reads are PostgreSQL errors");
                assert_eq!(error.code().code(), "0A000");
                assert!(
                    error
                        .message()
                        .contains("inside transactions are unsupported")
                );
                client.simple_query("ROLLBACK").await.unwrap();
            }
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_catalog_function_fails_when_result_exceeds_limits() {
        let (schemas, plan) = schemas_and_plan();
        for (max_result_rows, max_result_bytes, expected_message) in [
            (2, exact_three_row_catalog_bytes(), "row bound"),
            (3, exact_three_row_catalog_bytes() - 1, "byte bound"),
        ] {
            let (mut server, listener) = start_server(&schemas, &plan).await;
            {
                let mut runtime = server.state.runtime.lock().await;
                runtime
                    .create_catalog_schema(SchemaId([7; 16]), "retired")
                    .await
                    .unwrap();
                runtime
                    .drop_catalog_schema(SchemaId([7; 16]))
                    .await
                    .unwrap();
            }
            Arc::get_mut(&mut server.state)
                .unwrap()
                .config
                .max_result_rows = max_result_rows;
            Arc::get_mut(&mut server.state)
                .unwrap()
                .config
                .max_result_bytes = max_result_bytes;
            let address = listener.local_addr().unwrap();
            let transcript = async {
                let (client, connection) =
                    tokio_postgres::connect(&connection_config(address), NoTls)
                        .await
                        .unwrap();
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                let error = client
                    .query("SELECT * FROM rockstream_catalog()", &[])
                    .await
                    .unwrap_err();
                let error = error
                    .as_db_error()
                    .expect("catalog bounds are PostgreSQL errors");
                assert_eq!(error.code().code(), "54000");
                assert!(
                    error.message().contains(expected_message),
                    "unexpected catalog-bound error: {}",
                    error.message()
                );
            };
            tokio::select! {
                result = transcript => result,
                result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
            }
        }
    }

    #[tokio::test]
    async fn postgres_select_waits_for_the_session_write_token() {
        let (schemas, plan) = schemas_and_plan();
        let (mut server, listener) = start_server(&schemas, &plan).await;
        let gate = Arc::new(TestPublicationGate::default());
        server.publication_gate = Some(gate.clone());
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            client
                .simple_query(
                    "SET rockstream.read_policy = 'read_your_writes'; SET rockstream.sequence = 1; BEGIN",
                )
                .await
                .unwrap();
            client
                .simple_query("INSERT INTO customers (customer_id, region) VALUES (2, 'south')")
                .await
                .unwrap();
            client
                .simple_query("INSERT INTO orders (order_id, customer_id) VALUES (12, 2)")
                .await
                .unwrap();
            client.simple_query("COMMIT").await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), gate.accepted.notified())
                .await
                .expect("commit was durably accepted before the held publication");

            let status = client
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            let status = client
                .query_one(&status, &[&1i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = status
                .strip_prefix("accepted:")
                .expect("COMMIT returned a durable accepted receipt");
            let progress = client
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(
                (
                    progress.get::<_, i64>(0),
                    progress.get::<_, i64>(1),
                    progress.get::<_, i64>(2)
                ),
                (2, 2, 1)
            );
            let retained_publications = progress.get::<_, i64>(9);
            assert!(retained_publications > 0);
            assert_eq!(progress.get::<_, i64>(10), 0);
            let last_apply_work = progress.get::<_, i64>(8);
            assert!(last_apply_work > 0);
            assert_eq!(
                usize::try_from(last_apply_work).unwrap(),
                server
                    .state
                    .runtime
                    .lock()
                    .await
                    .last_apply_work_for_group(server.state.config.group_id)
                    .unwrap()
            );

            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            let mut exact = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<Vec<_>>();
            exact.sort();
            let expected = vec![("north".to_owned(), 1), ("south".to_owned(), 2)];
            assert_eq!(
                exact, expected,
                "read-your-writes returns the exact row bag after pending status is observed"
            );
            gate.resume.notify_one();
            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            let mut exact = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<Vec<_>>();
            exact.sort();
            assert_eq!(
                exact, expected,
                "published result matches the exact row bag"
            );
            let progress = client
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(
                (
                    progress.get::<_, i64>(0),
                    progress.get::<_, i64>(1),
                    progress.get::<_, i64>(2)
                ),
                (2, 2, 2)
            );
            assert_eq!(progress.get::<_, i64>(8), last_apply_work);
            assert_eq!(progress.get::<_, i64>(9), retained_publications + 1);
            assert_eq!(progress.get::<_, i64>(10), 0);
            assert_eq!(
                server.state.runtime.lock().await.status().published_upper,
                rock_core::Epoch(2)
            );
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn latest_read_progresses_while_pin_cleanup_waits_for_metadata_lock() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (pinned, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            let connection = tokio::spawn(async move { connection.await.unwrap() });
            pinned.simple_query("BEGIN READ ONLY").await.unwrap();
            assert_eq!(
                server.state.pin_cleanup_slots.available_permits(),
                server.state.config.max_connections - 1
            );

            let runtime_guard = server.state.runtime.lock().await;
            drop(pinned);
            connection.abort();
            tokio::time::timeout(
                Duration::from_secs(2),
                server.state.pin_cleanup_started.notified(),
            )
            .await
            .expect("durable pin release is dequeued and waiting on the held runtime lock");
            assert_eq!(
                server.state.pin_cleanup_slots.available_permits(),
                server.state.config.max_connections - 1,
                "the disconnected reader keeps its cleanup reservation while metadata is blocked"
            );

            let (latest, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            let connection = tokio::spawn(async move { connection.await.unwrap() });
            let rows = tokio::time::timeout(
                Duration::from_secs(1),
                latest.query("SELECT * FROM analytics.order_counts", &[]),
            )
            .await
            .expect("latest read is independent of blocked durable cleanup")
            .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get::<_, String>(0), "north");
            assert_eq!(rows[0].get::<_, i64>(1), 1);

            drop(runtime_guard);
            tokio::time::timeout(Duration::from_secs(1), async {
                while server.state.pin_cleanup_slots.available_permits()
                    != server.state.config.max_connections
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("durable pin cleanup releases its bounded slot");
            drop(latest);
            connection.abort();
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_numeric_text_parameters_reject_multiple_signs() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let insert_customer = client
                .prepare_typed(
                    "INSERT INTO customers (customer_id, region, amount) VALUES ($1, $2, $3)",
                    &[PgType::INT8, PgType::TEXT, PgType::NUMERIC],
                )
                .await
                .unwrap();
            let insert_order = client
                .prepare_typed(
                    "INSERT INTO orders (order_id, customer_id) VALUES ($1, $2)",
                    &[PgType::INT8, PgType::INT8],
                )
                .await
                .unwrap();

            client
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            let malformed = NumericText("-+1");
            let error = client
                .execute(&insert_customer, &[&2i64, &"south", &malformed])
                .await
                .unwrap_err();
            assert_eq!(error.as_db_error().unwrap().code().code(), "22P02");
            client.simple_query("ROLLBACK").await.unwrap();
            let status = client
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            assert_eq!(
                client
                    .query_one(&status, &[&1i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                "not_found"
            );

            client
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            let positive = NumericText("+1.25");
            client
                .execute(&insert_customer, &[&2i64, &"south", &positive])
                .await
                .unwrap();
            client
                .execute(&insert_order, &[&12i64, &2i64])
                .await
                .unwrap();
            client.simple_query("COMMIT").await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 2; BEGIN")
                .await
                .unwrap();
            let negative = NumericText("-1.25");
            client
                .execute(&insert_customer, &[&3i64, &"west", &negative])
                .await
                .unwrap();
            client
                .execute(&insert_order, &[&13i64, &3i64])
                .await
                .unwrap();
            client.simple_query("COMMIT").await.unwrap();

            let token = client
                .query_one(&status, &[&2i64])
                .await
                .unwrap()
                .get::<_, String>(0)
                .strip_prefix("accepted:")
                .unwrap()
                .to_owned();
            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            let exact = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                exact,
                BTreeMap::from([
                    ("north".to_owned(), 1),
                    ("south".to_owned(), 2),
                    ("west".to_owned(), 1),
                ])
            );
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_driver_runs_typed_keyed_transactions_wait_and_pinned_reads() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move {
                connection.await.unwrap();
            });

            client
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            let insert = client
                .prepare_typed(
                    "INSERT INTO customers (customer_id, region) VALUES ($1, $2)",
                    &[PgType::INT8, PgType::TEXT],
                )
                .await
                .unwrap();
            client.execute(&insert, &[&2i64, &"south"]).await.unwrap();
            client.simple_query("COMMIT").await.unwrap();
            let status_stmt = client
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            let status = client
                .query_one(&status_stmt, &[&1i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = status
                .strip_prefix("accepted:")
                .expect("durable write status is accepted");
            assert_eq!(token.len(), 314);

            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(rows.len(), 2);
            let counts = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<Vec<_>>();
            assert_eq!(
                counts,
                vec![("north".to_owned(), 1), ("south".to_owned(), 1)]
            );
            assert_eq!(status, format!("accepted:{token}"));

            client
                .simple_query("SET rockstream.sequence = 2; BEGIN")
                .await
                .unwrap();
            let update = client
                .prepare_typed(
                    "UPDATE customers SET region = $1 WHERE customer_id = $2",
                    &[PgType::TEXT, PgType::INT8],
                )
                .await
                .unwrap();
            assert_eq!(
                client
                    .execute(&update, &[&"discarded", &2i64])
                    .await
                    .unwrap(),
                1
            );
            let duplicate = client
                .prepare_typed(
                    "INSERT INTO customers (customer_id, region) VALUES ($1, $2)",
                    &[PgType::INT8, PgType::TEXT],
                )
                .await
                .unwrap();
            assert!(
                client
                    .execute(&duplicate, &[&2i64, &"duplicate"])
                    .await
                    .is_err()
            );
            assert!(client.simple_query("COMMIT").await.is_err());
            client.simple_query("ROLLBACK").await.unwrap();
            assert_eq!(
                client
                    .query_one(&status_stmt, &[&2i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                "not_found"
            );

            client
                .simple_query("SET rockstream.sequence = 2; BEGIN")
                .await
                .unwrap();
            let update = client
                .prepare_typed(
                    "UPDATE customers SET region = $1 WHERE customer_id = $2",
                    &[PgType::TEXT, PgType::INT8],
                )
                .await
                .unwrap();
            assert_eq!(client.execute(&update, &[&"east", &2i64]).await.unwrap(), 1);
            let delete = client
                .prepare_typed("DELETE FROM orders WHERE order_id = $1", &[PgType::INT8])
                .await
                .unwrap();
            assert_eq!(client.execute(&delete, &[&10i64]).await.unwrap(), 1);
            client.simple_query("COMMIT").await.unwrap();

            let status_text = client
                .query_one(&status_stmt, &[&2i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = status_text
                .strip_prefix("accepted:")
                .expect("durable write status is accepted");
            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();

            client.simple_query("BEGIN READ ONLY").await.unwrap();
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 1);
            let first = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(
                first
                    .iter()
                    .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                    .collect::<Vec<_>>(),
                vec![("east".to_owned(), 1)]
            );

            let (writer, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move {
                connection.await.unwrap();
            });
            writer
                .simple_query("SET rockstream.sequence = 3; BEGIN")
                .await
                .unwrap();
            let writer_update = writer
                .prepare_typed(
                    "UPDATE customers SET region = $1 WHERE customer_id = $2",
                    &[PgType::TEXT, PgType::INT8],
                )
                .await
                .unwrap();
            assert_eq!(
                writer
                    .execute(&writer_update, &[&"west", &2i64])
                    .await
                    .unwrap(),
                1
            );
            writer.simple_query("COMMIT").await.unwrap();
            let writer_status_stmt = writer
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            let writer_status = writer
                .query_one(&writer_status_stmt, &[&3i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = writer_status
                .strip_prefix("accepted:")
                .expect("durable write status is accepted");
            writer
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();

            let repeatable = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(
                repeatable
                    .iter()
                    .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                    .collect::<Vec<_>>(),
                vec![("east".to_owned(), 1)]
            );
            client.simple_query("COMMIT").await.unwrap();
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 0);
            assert_eq!(first.len(), 1);

            client.simple_query("BEGIN READ ONLY").await.unwrap();
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 1);
            client.simple_query("ROLLBACK").await.unwrap();
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 0);

            let (disconnected, connection) =
                tokio_postgres::connect(&connection_config(address), NoTls)
                    .await
                    .unwrap();
            let connection = tokio::spawn(async move { connection.await.unwrap() });
            disconnected.simple_query("BEGIN READ ONLY").await.unwrap();
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 1);
            drop(disconnected);
            connection.await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while server.state.runtime.lock().await.read_pin_count() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("disconnect releases the durable read pin");

            let (timed_begin, connection) =
                tokio_postgres::connect(&connection_config(address), NoTls)
                    .await
                    .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let mutation = server.state.runtime.lock().await;
            assert!(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    timed_begin.simple_query("BEGIN READ ONLY"),
                )
                .await
                .unwrap()
                .is_err()
            );
            drop(mutation);
            tokio::time::timeout(Duration::from_secs(2), async {
                while server.state.operation_slots.available_permits()
                    != server.state.config.max_connections
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("timed-out BEGIN drains its pin operation");
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 0);
            timed_begin.simple_query("BEGIN READ ONLY").await.unwrap();
            timed_begin.simple_query("ROLLBACK").await.unwrap();
            assert_eq!(server.state.runtime.lock().await.read_pin_count(), 0);

            let latest = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(
                latest
                    .iter()
                    .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                    .collect::<Vec<_>>(),
                vec![("west".to_owned(), 1)]
            );

            client
                .simple_query("SET rockstream.sequence = 4; BEGIN")
                .await
                .unwrap();
            assert_eq!(
                client.execute(&update, &[&"stale", &2i64]).await.unwrap(),
                1
            );
            let current_fence = server.state.runtime.lock().await.fence();
            let external = InputTransaction {
                identity: InputIdentity {
                    client: ClientId(44),
                    generation: ClientGeneration(1),
                    sequence: Sequence(5),
                },
                fence: current_fence,
                schemas: schemas.to_vec(),
                source_transaction: None,
                changes: vec![PkChange::new(
                    PrimaryKey::new(RelationId(1), row(&schemas[0].key, vec![Value::BigInt(2)])),
                    Some(row(
                        &schemas[0].image,
                        vec![
                            Value::BigInt(2),
                            Value::Text("west".to_owned()),
                            Value::Null,
                        ],
                    )),
                    Some(row(
                        &schemas[0].image,
                        vec![
                            Value::BigInt(2),
                            Value::Text("external".to_owned()),
                            Value::Null,
                        ],
                    )),
                )],
            };
            let mut runtime = server.state.runtime.lock().await;
            let prior_accepted_upper = runtime
                .status_for(PublicationGroupId(scope().stream))
                .unwrap()
                .accepted_upper;
            let mut stale_authorization = external.clone();
            stale_authorization.fence.authorization_revision -= 1;
            assert!(matches!(
                runtime.accept(stale_authorization).await,
                Err(RuntimeError::Metadata(error))
                    if matches!(error.as_ref(), DurableError::Fenced)
            ));
            assert_eq!(
                runtime
                    .status_for(PublicationGroupId(scope().stream))
                    .unwrap()
                    .accepted_upper,
                prior_accepted_upper,
                "a stale authorization revision does not advance durable input"
            );
            let AcceptResult::Accepted(token) = runtime.accept(external).await.unwrap() else {
                panic!("concurrent input was rejected")
            };
            drop(
                runtime
                    .wait_for_view_publication(
                        PublicationGroupId(scope().stream),
                        ViewId(scope().stream),
                        token,
                    )
                    .await
                    .unwrap(),
            );
            drop(runtime);
            assert!(client.simple_query("COMMIT").await.is_err());
            assert!(
                client
                    .query_one(&status_stmt, &[&4i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0)
                    .starts_with("rejected:")
            );

            client
                .simple_query("SET rockstream.sequence = 6; BEGIN")
                .await
                .unwrap();
            assert_eq!(
                client.execute(&update, &[&"retry", &2i64]).await.unwrap(),
                1
            );
            client.simple_query("COMMIT").await.unwrap();
            let status_text = client
                .query_one(&status_stmt, &[&6i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = status_text
                .strip_prefix("accepted:")
                .expect("retry is durably accepted");
            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();
            let retried = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(retried[0].get::<_, String>(0), "retry");

            client
                .simple_query("SET rockstream.sequence = 7; BEGIN")
                .await
                .unwrap();
            assert_eq!(
                client.execute(&update, &[&"timeout", &2i64]).await.unwrap(),
                1
            );
            client.simple_query("COMMIT").await.unwrap();
            let accepted = client
                .query_one(&status_stmt, &[&7i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = accepted
                .strip_prefix("accepted:")
                .expect("write remains accepted before publication wait");
            let wait_sql = format!("WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts");
            let mutation = server.state.runtime.lock().await;
            let latest = tokio::time::timeout(
                Duration::from_secs(1),
                client.query("SELECT * FROM analytics.order_counts", &[]),
            )
            .await
            .expect("latest read does not wait on mutation bookkeeping")
            .unwrap();
            assert_eq!(latest[0].get::<_, String>(0), "timeout");
            let (wait_client, connection) =
                tokio_postgres::connect(&connection_config(address), NoTls)
                    .await
                    .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let timed_wait_sql = wait_sql.clone();
            let pending_wait =
                tokio::spawn(async move { wait_client.simple_query(&timed_wait_sql).await });
            assert!(
                tokio::time::timeout(Duration::from_secs(3), pending_wait)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err()
            );
            drop(mutation);
            assert_eq!(
                client
                    .query_one(&status_stmt, &[&7i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                accepted
            );
            client.simple_query(&wait_sql).await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 8; BEGIN")
                .await
                .unwrap();
            assert_eq!(
                client
                    .execute(&update, &[&"canceled", &2i64])
                    .await
                    .unwrap(),
                1
            );
            client.simple_query("COMMIT").await.unwrap();
            let accepted = client
                .query_one(&status_stmt, &[&8i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = accepted
                .strip_prefix("accepted:")
                .expect("write remains accepted before canceled wait");
            let wait_sql = format!("WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts");
            let mutation = server.state.runtime.lock().await;
            let (wait_client, connection) =
                tokio_postgres::connect(&connection_config(address), NoTls)
                    .await
                    .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let cancel = wait_client.cancel_token();
            let pending_wait =
                tokio::spawn(async move { wait_client.simple_query(&wait_sql).await });
            tokio::time::timeout(Duration::from_secs(1), async {
                while server.state.operation_slots.available_permits()
                    == server.state.config.max_connections
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("WAIT is active before cancellation");
            cancel.cancel_query(NoTls).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_secs(1), pending_wait)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err()
            );
            drop(mutation);
            assert_eq!(
                client
                    .query_one(&status_stmt, &[&8i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                accepted
            );
            let token = accepted.strip_prefix("accepted:").unwrap();
            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();
            let mutation = server.state.runtime.lock().await;
            assert!(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    client.simple_query(&format!(
                        "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                    )),
                )
                .await
                .unwrap()
                .is_err()
            );
            drop(mutation);
            assert_eq!(
                client
                    .query_one(&status_stmt, &[&8i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                accepted
            );

            client
                .simple_query("SET rockstream.sequence = 9; BEGIN")
                .await
                .unwrap();
            let qualified_predicate = client
                .prepare_typed(
                    "UPDATE customers SET region = $1 WHERE nonexistent.customer_id = $2",
                    &[PgType::TEXT, PgType::INT8],
                )
                .await
                .unwrap();
            assert!(
                client
                    .execute(&qualified_predicate, &[&"wrong", &2i64])
                    .await
                    .is_err()
            );
            client.simple_query("ROLLBACK").await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 9; BEGIN")
                .await
                .unwrap();
            assert!(
                client
                    .simple_query(
                        "INSERT INTO customers (customer_id, region) OVERRIDING USER VALUE VALUES (12, 'ignored')",
                    )
                    .await
                    .is_err()
            );
            client.simple_query("ROLLBACK").await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 9; BEGIN")
                .await
                .unwrap();
            let quoted_column = client
                .prepare_typed(
                    "UPDATE customers SET \"Region\" = $1 WHERE customer_id = $2",
                    &[PgType::TEXT, PgType::INT8],
                )
                .await
                .unwrap();
            assert!(
                client
                    .execute(&quoted_column, &[&"wrong", &2i64])
                    .await
                    .is_err()
            );
            client.simple_query("ROLLBACK").await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 9; BEGIN")
                .await
                .unwrap();
            client
                .simple_query("UPDATE CUSTOMERS SET REGION = 'upper' WHERE CUSTOMER_ID = 2")
                .await
                .unwrap();
            client.simple_query("ROLLBACK").await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 9; BEGIN")
                .await
                .unwrap();
            assert!(
                client
                    .simple_query(
                        "INSERT INTO customers (customer_id, region) VALUES (12, 'ignored') LIMIT 0",
                    )
                    .await
                    .is_err()
            );
            client.simple_query("ROLLBACK").await.unwrap();

            client
                .simple_query("SET rockstream.sequence = 9; BEGIN")
                .await
                .unwrap();
            let duplicate_update = client
                .prepare_typed(
                    "UPDATE customers SET region = $1, region = $2 WHERE customer_id = $3",
                    &[PgType::TEXT, PgType::TEXT, PgType::INT8],
                )
                .await
                .unwrap();
            assert!(
                client
                    .execute(&duplicate_update, &[&"first", &"second", &2i64])
                    .await
                    .is_err()
            );
            client.simple_query("ROLLBACK").await.unwrap();
            client
                .simple_query("SET rockstream.sequence = 10; BEGIN")
                .await
                .unwrap();
            let duplicate_insert = client
                .prepare_typed(
                    "INSERT INTO customers (customer_id, customer_id) VALUES ($1, $2)",
                    &[PgType::INT8, PgType::INT8],
                )
                .await
                .unwrap();
            assert!(
                client
                    .execute(&duplicate_insert, &[&8i64, &9i64])
                    .await
                    .is_err()
            );
            client.simple_query("ROLLBACK").await.unwrap();
            assert_eq!(
                client
                    .query_one(&status_stmt, &[&10i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                "not_found"
            );
            assert!(client.query("SELECT 1", &[]).await.is_err());
            assert!(
                client
                    .query("SELECT DISTINCT * FROM analytics.order_counts", &[])
                    .await
                    .is_err()
            );
            assert!(
                client
                    .query("SELECT * EXCEPT (region) FROM analytics.order_counts", &[])
                    .await
                    .is_err()
            );
            assert!(
                client
                    .query("SELECT rockstream_write_status(1) WHERE false", &[])
                    .await
                    .is_err()
            );
            assert!(
                client
                    .query(
                        "SELECT rockstream_write_status(1) FILTER (WHERE false)",
                        &[],
                    )
                    .await
                    .is_err()
            );

            let mut writers = Vec::new();
            for (sequence, customer_id, order_id, region) in [
                (11i64, 3i64, 20i64, "stream-a"),
                (12, 4, 21, "stream-b"),
                (13, 5, 22, "stream-c"),
            ] {
                let (writer, connection) =
                    tokio_postgres::connect(&connection_config(address), NoTls)
                        .await
                        .unwrap();
                tokio::spawn(async move {
                    connection.await.unwrap();
                });
                writer
                    .simple_query(&format!("SET rockstream.sequence = {sequence}; BEGIN"))
                    .await
                    .unwrap();
                writer
                    .simple_query(&format!(
                        "INSERT INTO customers (customer_id, region) VALUES ({customer_id}, '{region}')"
                    ))
                    .await
                    .unwrap();
                writer
                    .simple_query(&format!(
                        "INSERT INTO orders (order_id, customer_id) VALUES ({order_id}, {customer_id})"
                    ))
                    .await
                    .unwrap();
                writers.push(writer);
            }
            let commits = futures_util::future::join_all(
                writers.iter().map(|writer| writer.simple_query("COMMIT")),
            )
            .await;
            assert!(commits.into_iter().all(|result| result.is_ok()));
            for sequence in [11i64, 12, 13] {
                let status = client
                    .query_one(&status_stmt, &[&sequence])
                    .await
                    .unwrap()
                    .get::<_, String>(0);
                assert!(status.starts_with("accepted:"));
            }
            let final_status = client
                .query_one(&status_stmt, &[&13i64])
                .await
                .unwrap()
                .get::<_, String>(0);
            let last_token = final_status
                .strip_prefix("accepted:")
                .expect("the last committed write remains accepted");
            client
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{}' IN VIEW analytics.order_counts",
                    last_token
                ))
                .await
                .unwrap();
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            let exact = rows
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                exact,
                BTreeMap::from([
                    ("canceled".to_owned(), 1),
                    ("stream-a".to_owned(), 1),
                    ("stream-b".to_owned(), 1),
                    ("stream-c".to_owned(), 1),
                ])
            );
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_latest_and_pinned_reads_progress_during_sustained_writes() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (latest, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let (pinned, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let (progress_tx, mut progress_rx) = tokio::sync::mpsc::unbounded_channel();
            const WRITERS: usize = 3;
            const WRITES_PER_WORKER: i64 = 4;
            const TOTAL_WRITES: usize = WRITERS * WRITES_PER_WORKER as usize;
            let mut writers = Vec::new();
            for worker in 0..WRITERS {
                let (client, connection) =
                    tokio_postgres::connect(&connection_config(address), NoTls)
                        .await
                        .unwrap();
                tokio::spawn(async move { connection.await.unwrap() });
                let progress_tx = progress_tx.clone();
                writers.push(tokio::spawn(async move {
                    for index in 0..WRITES_PER_WORKER {
                        let sequence = 1 + worker as i64 * WRITES_PER_WORKER + index;
                        let customer_id = 100 + sequence;
                        let order_id = 200 + sequence;
                        client
                            .simple_query(&format!(
                                "SET rockstream.sequence = {sequence}; BEGIN"
                            ))
                            .await
                            .unwrap();
                        client
                            .simple_query(&format!(
                                "INSERT INTO customers (customer_id, region) VALUES ({customer_id}, 'sustained')"
                            ))
                            .await
                            .unwrap();
                        client
                            .simple_query(&format!(
                                "INSERT INTO orders (order_id, customer_id) VALUES ({order_id}, {customer_id})"
                            ))
                            .await
                            .unwrap();
                        client.simple_query("COMMIT").await.unwrap();
                        progress_tx.send((worker, sequence)).unwrap();
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }));
            }
            drop(progress_tx);

            let mut completed_sequences = BTreeSet::new();
            let mut writers_started = [false; WRITERS];
            tokio::time::timeout(Duration::from_secs(2), async {
                while writers_started.iter().any(|started| !started) {
                    let (worker, sequence) = progress_rx
                        .recv()
                        .await
                        .expect("writer progress channel open");
                    writers_started[worker] = true;
                    completed_sequences.insert(sequence);
                }
            })
            .await
            .expect("all writers durably accept their first transaction");

            tokio::time::timeout(
                Duration::from_secs(1),
                pinned.simple_query("BEGIN READ ONLY"),
            )
            .await
            .expect("durable read pin makes progress under write load")
            .unwrap();
            let pinned_rows = pinned
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap()
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<BTreeMap<_, _>>();

            let pin_start_progress = completed_sequences.len();
            let mut latest_total = 0;
            let mut overlapping_reads = 0;
            let mut writes_advanced_while_pinned = false;
            for _ in 0..8 {
                while let Ok((_, sequence)) = progress_rx.try_recv() {
                    completed_sequences.insert(sequence);
                }
                let write_operation_in_flight_before =
                    server.state.operation_slots.available_permits()
                        < server.state.config.max_connections;
                let rows = tokio::time::timeout(
                    Duration::from_secs(1),
                    latest.query("SELECT * FROM analytics.order_counts", &[]),
                )
                .await
                .expect("latest read remains available during writes")
                .unwrap();
                let rows = rows
                    .iter()
                    .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                    .collect::<BTreeMap<_, _>>();
                let observed_total = rows.values().sum::<i64>();
                assert!(observed_total >= latest_total);
                latest_total = observed_total;
                let repeated = pinned
                    .query("SELECT * FROM analytics.order_counts", &[])
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                    .collect::<BTreeMap<_, _>>();
                assert_eq!(repeated, pinned_rows, "read-only transaction keeps its cut");
                if completed_sequences.len() < TOTAL_WRITES
                    && write_operation_in_flight_before
                    && server.state.operation_slots.available_permits()
                        < server.state.config.max_connections
                {
                    overlapping_reads += 1;
                }
                writes_advanced_while_pinned |= completed_sequences.len() > pin_start_progress;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(overlapping_reads >= 2, "latest reads overlap active writes");
            assert!(
                writes_advanced_while_pinned,
                "writers make progress while the durable read pin is held"
            );

            for writer in writers {
                tokio::time::timeout(Duration::from_secs(3), writer)
                    .await
                    .expect("writer task completes")
                    .unwrap();
            }
            while let Ok((_, sequence)) = progress_rx.try_recv() {
                completed_sequences.insert(sequence);
            }
            assert_eq!(completed_sequences.len(), TOTAL_WRITES);
            assert_eq!(
                pinned
                    .query("SELECT * FROM analytics.order_counts", &[])
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                    .collect::<BTreeMap<_, _>>(),
                pinned_rows
            );
            pinned.simple_query("COMMIT").await.unwrap();

            let status = latest
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            for sequence in 1..=TOTAL_WRITES as i64 {
                let state = latest
                    .query_one(&status, &[&sequence])
                    .await
                    .unwrap()
                    .get::<_, String>(0);
                assert!(
                    state.starts_with("accepted:"),
                    "sequence {sequence}: {state}"
                );
            }
            let final_rows = latest
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap()
                .iter()
                .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1)))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                final_rows,
                BTreeMap::from([
                    ("north".to_owned(), 1),
                    ("sustained".to_owned(), TOTAL_WRITES as i64),
                ])
            );
            assert_eq!(
                server.state.operation_slots.available_permits(),
                server.state.config.max_connections,
                "bounded operation permits drain after concurrent writes and reads"
            );
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_lost_commit_response_retries_identically_and_rejects_changed_input() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) = start_server(&schemas, &plan).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (uncertain, connection) =
                tokio_postgres::connect(&connection_config(address), NoTls)
                    .await
                    .unwrap();
            let connection = tokio::spawn(async move { connection.await.unwrap() });
            uncertain
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            uncertain
                .simple_query(
                    "INSERT INTO customers (customer_id, region) VALUES (100, 'ambiguous')",
                )
                .await
                .unwrap();
            uncertain
                .simple_query("INSERT INTO orders (order_id, customer_id) VALUES (200, 100)")
                .await
                .unwrap();

            let commit = tokio::spawn(async move { uncertain.simple_query("COMMIT").await });
            tokio::time::timeout(Duration::from_secs(2), async {
                while server.state.operation_slots.available_permits()
                    == server.state.config.max_connections
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("COMMIT reaches the server-owned durable operation");
            assert!(
                !commit.is_finished(),
                "the connection closes before COMMIT returns an outcome"
            );
            connection.abort();
            commit.abort();
            let _ = commit.await;

            let (reconciler, connection) =
                tokio_postgres::connect(&connection_config(address), NoTls)
                    .await
                    .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            let status = reconciler
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            let accepted = tokio::time::timeout(
                Duration::from_secs(2),
                reconciler.query_one(&status, &[&1i64]),
            )
            .await
            .expect("reconcile the accepted input after losing the COMMIT response")
            .unwrap()
            .get::<_, String>(0);
            let token = accepted
                .strip_prefix("accepted:")
                .expect("the canceled client write was durably accepted")
                .to_owned();

            let (retry, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            retry
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            retry
                .simple_query(
                    "INSERT INTO customers (customer_id, region) VALUES (100, 'ambiguous')",
                )
                .await
                .unwrap();
            retry
                .simple_query("INSERT INTO orders (order_id, customer_id) VALUES (200, 100)")
                .await
                .unwrap();
            retry.simple_query("COMMIT").await.unwrap();
            let retry_status = retry
                .prepare_typed("SELECT rockstream_write_status($1)", &[PgType::INT8])
                .await
                .unwrap();
            assert_eq!(
                retry
                    .query_one(&retry_status, &[&1i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                accepted,
                "same registered identity and bytes return the original token"
            );

            let (changed, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move { connection.await.unwrap() });
            changed
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            changed
                .simple_query("INSERT INTO customers (customer_id, region) VALUES (100, 'changed')")
                .await
                .unwrap();
            changed
                .simple_query("INSERT INTO orders (order_id, customer_id) VALUES (200, 100)")
                .await
                .unwrap();
            let error = changed.simple_query("COMMIT").await.unwrap_err();
            assert_eq!(
                error.as_db_error().unwrap().code().code(),
                "40001",
                "changed bytes under an accepted identity are rejected"
            );
            assert_eq!(
                reconciler
                    .query_one(&status, &[&1i64])
                    .await
                    .unwrap()
                    .get::<_, String>(0),
                accepted
            );

            retry
                .simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                ))
                .await
                .unwrap();
            let rows = retry
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().any(|row| {
                row.get::<_, String>(0) == "ambiguous" && row.get::<_, i64>(1) == 1
            }));
            assert!(
                rows.iter()
                    .any(|row| { row.get::<_, String>(0) == "north" && row.get::<_, i64>(1) == 1 })
            );
            assert_eq!(
                server.state.operation_slots.available_permits(),
                server.state.config.max_connections
            );
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }

    #[tokio::test]
    async fn postgres_wait_fails_fast_on_quarantine_and_reads_last_valid_cut() {
        let (schemas, plan) = schemas_and_plan();
        let (server, listener) =
            start_server_with_limits(&schemas, &plan, 1, 128, 10_000_000).await;
        let address = listener.local_addr().unwrap();
        let transcript = async {
            let (client, connection) = tokio_postgres::connect(&connection_config(address), NoTls)
                .await
                .unwrap();
            tokio::spawn(async move {
                connection.await.unwrap();
            });
            let status_stmt = client
                .prepare("SELECT rockstream_write_status(1)")
                .await
                .unwrap();
            client
                .simple_query("SET rockstream.read_policy = 'read_your_writes'")
                .await
                .unwrap();
            client
                .simple_query("SET rockstream.sequence = 1; BEGIN")
                .await
                .unwrap();
            for (customer_id, order_id, region) in [
                (2, 12, "south"),
                (3, 13, "east"),
                (4, 14, "west"),
                (5, 15, "northwest"),
                (6, 16, "northeast"),
                (7, 17, "southeast"),
                (8, 18, "southwest"),
                (9, 19, "central"),
            ] {
                client
                    .simple_query(&format!(
                        "INSERT INTO customers (customer_id, region) VALUES ({customer_id}, '{region}')"
                    ))
                    .await
                    .unwrap();
                client
                    .simple_query(&format!(
                        "INSERT INTO orders (order_id, customer_id) VALUES ({order_id}, {customer_id})"
                    ))
                    .await
                    .unwrap();
            }
            client.simple_query("COMMIT").await.unwrap();
            let error = tokio::time::timeout(
                Duration::from_millis(500),
                client.simple_query("SELECT * FROM analytics.order_counts"),
            )
            .await
            .expect("read-your-writes fails promptly on the quarantined dependency")
            .unwrap_err();
            let error = error
                .as_db_error()
                .expect("read-your-writes quarantine is a PostgreSQL error");
            assert_eq!(error.code().code(), "55000");
            assert!(error.message().contains("RS_VIEW_QUARANTINED"));
            let status = client
                .query_one(&status_stmt, &[])
                .await
                .unwrap()
                .get::<_, String>(0);
            let token = status
                .strip_prefix("accepted:")
                .expect("accepted input survives a quarantined computation");
            let error = tokio::time::timeout(
                Duration::from_millis(500),
                client.simple_query(&format!(
                    "WAIT FOR PUBLICATION '{token}' IN VIEW analytics.order_counts"
                )),
            )
            .await
            .expect("quarantine is reported before the normal statement timeout")
            .unwrap_err();
            let error = error
                .as_db_error()
                .expect("quarantine is a PostgreSQL error");
            assert_eq!(error.code().code(), "55000");
            assert!(error.message().contains("RS_VIEW_QUARANTINED"));
            assert!(error.message().contains("published_upper=Epoch(1)"));
            assert!(error.message().contains("failed_epoch: Epoch(1)"));
            assert!(error.message().contains("code: ResourceLimit"));
            let progress = client
                .query_one("SELECT * FROM rockstream_progress()", &[])
                .await
                .unwrap();
            assert_eq!(progress.get::<_, String>(4), "resource_limit");
            assert_eq!(progress.get::<_, i64>(5), 1);
            assert_eq!(progress.get::<_, String>(6), "incremental_retained");
            assert_eq!(
                (
                    progress.get::<_, i64>(0),
                    progress.get::<_, i64>(1),
                    progress.get::<_, i64>(2)
                ),
                (2, 1, 1)
            );
            assert!(progress.get::<_, i64>(9) > 0);
            assert_eq!(progress.get::<_, i64>(10), 0);
            assert!(progress.get::<_, Option<i64>>(12).is_some());
            assert_eq!(
                progress.columns().len(),
                13,
                "diagnostic digest is not exposed"
            );
            client
                .simple_query("SET rockstream.read_policy = 'latest_committed'")
                .await
                .unwrap();
            let rows = client
                .query("SELECT * FROM analytics.order_counts", &[])
                .await
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get::<_, String>(0), "north");
            assert_eq!(rows[0].get::<_, i64>(1), 1);
        };
        tokio::select! {
            result = transcript => result,
            result = server.serve(listener) => panic!("server stopped unexpectedly: {result:?}"),
        }
    }
}
