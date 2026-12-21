use async_trait::async_trait;
use futures_util::{StreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, RetryConfig,
    UpdateVersion, aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, local::LocalFileSystem,
    path::Path,
};
use pgwire::api::auth::{AuthSource, LoginInfo, Password, cleartext::CleartextPasswordAuth};
use pgwire::error::PgWireResult;
use rock_algebra::Plan;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::Limits as EngineLimits;
use rock_meta::{
    AuthorizationPolicy, CatalogGrant, CatalogPrincipal, CatalogPrivilege, CatalogViewBinding,
    ClientGeneration, ClientId, DurableAdmission, DurableLimits, Fence, Limits as AdmissionLimits,
    PublicationGroupId, RelationSchema, SchemaId, Scope, SecretReference, ViewId,
};
use rock_runtime::{DurableJoinCount, DurableViewPlan, ReconstructedView, RuntimeLimits};
use rock_server::{InputTable, PgWireConfig, PgWireServer};
use rock_sql::{Relation, bind_join};
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    ffi::{OsStr, OsString},
    fmt,
    fs::{self, File, OpenOptions},
    io::Read,
    net::{SocketAddr, TcpStream},
    path::{Path as FsPath, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, runtime::Builder};

#[cfg(unix)]
mod native;
mod postgres_source;

const PRINCIPAL: &str = "rockstream_local";
const PASSWORD_ENV: &str = "ROCKSTREAM_LOCAL_PASSWORD";
const PASSWORD_FILE_ENV: &str = "ROCKSTREAM_LOCAL_PASSWORD_FILE";
const LOCAL_CLIENT_GENERATION: ClientGeneration = ClientGeneration(1);
const CUSTOMER_RELATION: RelationId = RelationId(1);
const ORDER_RELATION: RelationId = RelationId(2);
const SCHEMA_ID: SchemaId = SchemaId([6; 16]);
const VIEW_NAME: &str = "sales_by_region";
const VIEW_SQL: &str = include_str!("../../../fixtures/w1g/query.sql");
const TOKIO_WORKER_THREADS: usize = 1;
const TOKIO_MAX_BLOCKING_THREADS: usize = 1;
const MAX_CONNECTIONS: usize = 4;
const MAX_QUERY_IDENTITIES: usize = 15;

#[derive(Debug)]
struct Config {
    backend: Backend,
    silo_port: Option<u16>,
    silo_bucket: Option<String>,
    data_dir: PathBuf,
    port: u16,
    max_connections: usize,
    allow_view_drop: bool,
    query_identities: Vec<ConfiguredPrincipal>,
    select_grants: Vec<String>,
}

#[derive(Clone, Debug)]
struct ConfiguredPrincipal {
    name: String,
    secret_reference: SecretReference,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Local,
    Silo,
    Azure,
}

impl Backend {
    fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Silo => "silo-local",
            Self::Azure => "azure-qualification",
        }
    }
}

impl Config {
    fn parse() -> Result<Option<Self>, String> {
        Self::parse_args(env::args().skip(1))
    }

    fn parse_args<I, S>(args: I) -> Result<Option<Self>, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut config = Self {
            backend: Backend::Local,
            silo_port: None,
            silo_bucket: None,
            data_dir: PathBuf::from("rockstream-data"),
            port: 55432,
            max_connections: MAX_CONNECTIONS,
            allow_view_drop: false,
            query_identities: Vec::new(),
            select_grants: Vec::new(),
        };
        let mut args = args.into_iter().map(Into::into);
        while let Some(argument) = args.next() {
            if argument == "--help" || argument == "-h" {
                return Ok(None);
            }
            if argument == "--allow-view-drop" {
                config.allow_view_drop = true;
                continue;
            }
            let Some(value) = args.next() else {
                return Err("option requires a value".to_owned());
            };
            match argument.as_str() {
                "--query-identity" => {
                    let principal = parse_query_identity(&value)?;
                    if principal.name == PRINCIPAL
                        || config
                            .query_identities
                            .iter()
                            .any(|current| current.name == principal.name)
                        || config.query_identities.len() >= MAX_QUERY_IDENTITIES
                    {
                        return Err(
                            "query identity is duplicate or exceeds the configured limit"
                                .to_owned(),
                        );
                    }
                    config.query_identities.push(principal);
                }
                "--grant-select" => {
                    if config.select_grants.len() >= 64
                        || !valid_principal(&value)
                        || config.select_grants.iter().any(|current| current == &value)
                    {
                        return Err("invalid or duplicate SELECT grant principal".to_owned());
                    }
                    config.select_grants.push(value);
                }
                "--backend" => {
                    config.backend = match value.as_str() {
                        "local" => Backend::Local,
                        "silo" => Backend::Silo,
                        "azure" => Backend::Azure,
                        _ => return Err("backend must be local, silo or azure".to_owned()),
                    }
                }
                "--data-dir" => config.data_dir = PathBuf::from(value),
                "--silo-port" => {
                    let port: u16 = value.parse().map_err(|_| "invalid Silo port".to_owned())?;
                    if port == 0 {
                        return Err("invalid Silo port".to_owned());
                    }
                    config.silo_port = Some(port);
                }
                "--silo-bucket" => {
                    if !(3..=63).contains(&value.len())
                        || !value
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                        || value.starts_with('-')
                        || value.ends_with('-')
                    {
                        return Err("invalid Silo bucket".to_owned());
                    }
                    config.silo_bucket = Some(value);
                }
                "--port" => config.port = value.parse().map_err(|_| "invalid port".to_owned())?,
                "--max-connections" => {
                    config.max_connections =
                        bounded_usize("max-connections", &value, 1, MAX_CONNECTIONS)?
                }
                _ => return Err("unknown option".to_owned()),
            }
        }
        if (config.backend == Backend::Silo)
            != (config.silo_port.is_some() && config.silo_bucket.is_some())
            || (config.backend != Backend::Silo
                && (config.silo_port.is_some() || config.silo_bucket.is_some()))
        {
            return Err(
                "Silo requires --silo-port and --silo-bucket only with --backend silo".to_owned(),
            );
        }
        if config.select_grants.iter().any(|principal| {
            !config
                .query_identities
                .iter()
                .any(|identity| identity.name == *principal)
        }) {
            return Err("SELECT grants must name a configured query identity".to_owned());
        }
        Ok(Some(config))
    }
}

fn parse_query_identity(value: &str) -> Result<ConfiguredPrincipal, String> {
    let (name, reference) = value.split_once('=').ok_or_else(|| {
        "query identity must use name=env:NAME or name=file:/absolute/path".to_owned()
    })?;
    if !valid_principal(name) {
        return Err("invalid query identity".to_owned());
    }
    let secret_reference = SecretReference::new(reference.to_owned())
        .map_err(|_| "invalid query identity secret reference".to_owned())?;
    Ok(ConfiguredPrincipal {
        name: name.to_owned(),
        secret_reference,
    })
}

fn valid_principal(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte == b'_' || byte.is_ascii_lowercase())
        && bytes.all(|byte| byte == b'_' || byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && !name.is_empty()
        && name.len() <= 63
}

fn bounded_usize(name: &str, value: &str, minimum: usize, maximum: usize) -> Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| format!("invalid {name}"))?;
    if !(minimum..=maximum).contains(&parsed) {
        return Err(format!("{name} must be in {minimum}..={maximum}"));
    }
    Ok(parsed)
}

fn print_help() {
    println!(
        "Rockstream W1-G profile\n\
         Usage: rockstream [--backend local|silo|azure] [--silo-port PORT --silo-bucket NAME] [--data-dir PATH] [--port PORT] [--max-connections N] [--allow-view-drop]\n\
         Optional query roles: repeat --query-identity name=env:NAME or name=file:/absolute/path and --grant-select name.\n\
         Probe: rockstream probe PORT (checks the loopback listener for up to 250 ms)\n\
         Requires exactly one of {PASSWORD_ENV} or {PASSWORD_FILE_ENV}; listens on 127.0.0.1 only.\n\
         Optional W1-G source: set ROCKSTREAM_POSTGRES_SOURCE_URL to a loopback PostgreSQL URL with sslmode=disable and ROCKSTREAM_POSTGRES_PUBLICATION to a publication of public.customers and public.orders. Keep its schema and publication unchanged while Rockstream is connected; stop and restart Rockstream around source DDL.\n\
         The local backend is the default; --data-dir applies only to it. Silo is for local development and requires a pre-created isolated bucket and loopback port; it serializes Silo CLI owners sharing this home directory. Use the existing local Silo test credentials. Azure qualification mode requires a pre-created, installation-specific container via AZURE_STORAGE_ACCOUNT and AZURE_STORAGE_CONTAINER; configure its endpoint and credentials with the standard AZURE_* object_store variables. It serializes Azure CLI owners sharing this home directory. Different homes are not excluded, so confirm predecessor termination before starting a replacement. Provider behavior is not qualified by these options.\n\
         View retirement is denied by default; --allow-view-drop authorizes it for the configured local principal.\n\
         Runtime profile: 1 Tokio worker thread, at most 1 Tokio blocking thread.\n\
         Defaults: local data-dir rockstream-data, port 55432, connections {MAX_CONNECTIONS}.\n\
         Bounds: connections 1..={MAX_CONNECTIONS}."
    );
}

fn main() -> ExitCode {
    #[cfg(unix)]
    if env::args_os().nth(1).as_deref() == Some(OsStr::new("native")) {
        return match native::run() {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                // A full diagnostic pipe must not strand a failed trace owner.
                if env::var_os("ROCKSTREAM_NATIVE_TRACE").is_none()
                    || !error.to_string().starts_with("publication trace")
                {
                    eprintln!("native: {error}");
                }
                ExitCode::FAILURE
            }
        };
    }
    let mut arguments = env::args_os().skip(1);
    if arguments.next().as_deref() == Some(OsStr::new("probe")) {
        return match parse_probe_port(arguments) {
            Ok(port) if probe_listener(port) => ExitCode::SUCCESS,
            Ok(_) => ExitCode::FAILURE,
            Err(error) => {
                eprintln!("probe error: {error}");
                ExitCode::from(2)
            }
        };
    }

    let config = match Config::parse() {
        Ok(Some(config)) => config,
        Ok(None) => {
            print_help();
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("configuration error: {error}");
            return ExitCode::from(2);
        }
    };
    let (owner_secret_reference, credential_values) = match load_configured_credentials(&config) {
        Ok(credentials) => credentials,
        Err(error) => {
            eprintln!("configuration error: {error}");
            return ExitCode::from(2);
        }
    };
    let postgres_source = match postgres_source::Config::from_env() {
        Ok(source) => source,
        Err(error) => {
            eprintln!("configuration error: {error}");
            return ExitCode::from(2);
        }
    };

    let owner_lock = match acquire_backend_owner_lock(&config) {
        Ok(lock) => lock,
        Err(error) => {
            eprintln!("rockstream owner lock failed: {error}");
            return ExitCode::FAILURE;
        }
    };
    // Keep predecessor exclusion through unwind; the OS releases the lock at process exit.
    std::mem::forget(owner_lock);
    match Builder::new_multi_thread()
        .worker_threads(TOKIO_WORKER_THREADS)
        .max_blocking_threads(TOKIO_MAX_BLOCKING_THREADS)
        .enable_all()
        .build()
    {
        Ok(runtime) => {
            match runtime.block_on(run(
                config,
                owner_secret_reference,
                credential_values,
                postgres_source,
            )) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("rockstream stopped: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Err(error) => {
            eprintln!("could not create Tokio runtime: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
fn load_local_password(
    password: Option<OsString>,
    password_file: Option<OsString>,
) -> Result<Vec<u8>, &'static str> {
    let password = match (password, password_file) {
        (Some(_), Some(_)) => return Err("configure only one local password source"),
        (None, None) => return Err("configure a local password source"),
        (Some(password), None) => password
            .into_string()
            .map_err(|_| "local password must be UTF-8")?
            .into_bytes(),
        (None, Some(path)) => {
            let path = PathBuf::from(path);
            let metadata = fs::metadata(&path).map_err(|_| "local password file is unavailable")?;
            if !metadata.is_file() || metadata.len() > 1024 {
                return Err("local password file must be a regular file of at most 1024 bytes");
            }
            let capacity =
                usize::try_from(metadata.len()).map_err(|_| "local password file is too large")?;
            let mut password = Vec::with_capacity(capacity);
            File::open(&path)
                .map_err(|_| "local password file is unavailable")?
                .take(1025)
                .read_to_end(&mut password)
                .map_err(|_| "local password file is unavailable")?;
            password
        }
    };
    validate_local_password(password)
}

#[cfg(test)]
fn validate_local_password(password: Vec<u8>) -> Result<Vec<u8>, &'static str> {
    validate_password(password).map_err(|error| match error {
        "password must contain 12..=1024 bytes" => "local password must contain 12..=1024 bytes",
        "password must be UTF-8 without NUL bytes" => {
            "local password must be UTF-8 without NUL bytes"
        }
        _ => "local password is invalid",
    })
}

fn validate_password(password: Vec<u8>) -> Result<Vec<u8>, &'static str> {
    if !(12..=1024).contains(&password.len()) {
        return Err("password must contain 12..=1024 bytes");
    }
    if std::str::from_utf8(&password).is_err() || password.contains(&0) {
        return Err("password must be UTF-8 without NUL bytes");
    }
    Ok(password)
}

fn load_configured_credentials(
    config: &Config,
) -> Result<(SecretReference, BTreeMap<String, Vec<u8>>), &'static str> {
    let owner_reference = match (env::var_os(PASSWORD_ENV), env::var_os(PASSWORD_FILE_ENV)) {
        (Some(_), Some(_)) => return Err("configure only one local password source"),
        (None, None) => return Err("configure a local password source"),
        (Some(_), None) => SecretReference::new(format!("env:{PASSWORD_ENV}"))
            .map_err(|_| "invalid local password source")?,
        (None, Some(path)) => {
            let path = PathBuf::from(path);
            let absolute = if path.is_absolute() {
                fs::canonicalize(path).map_err(|_| "local password file is unavailable")?
            } else {
                fs::canonicalize(
                    env::current_dir()
                        .map_err(|_| "current directory is unavailable")?
                        .join(path),
                )
                .map_err(|_| "local password file is unavailable")?
            };
            let path = absolute
                .to_str()
                .ok_or("local password file path must be UTF-8")?;
            SecretReference::new(format!("file:{path}"))
                .map_err(|_| "invalid local password source")?
        }
    };
    let mut credentials = BTreeMap::new();
    credentials.insert(
        PRINCIPAL.to_owned(),
        load_secret_reference(&owner_reference)?,
    );
    for principal in &config.query_identities {
        credentials.insert(
            principal.name.clone(),
            load_secret_reference(&principal.secret_reference)?,
        );
    }
    Ok((owner_reference, credentials))
}

fn load_secret_reference(reference: &SecretReference) -> Result<Vec<u8>, &'static str> {
    let raw = reference.as_str();
    if let Some(variable) = raw.strip_prefix("env:") {
        let value = env::var_os(variable).ok_or("configured credential is unavailable")?;
        let value = value
            .into_string()
            .map_err(|_| "configured credential must be UTF-8")?;
        return validate_password(value.into_bytes());
    }
    let path = raw
        .strip_prefix("file:")
        .ok_or("invalid credential reference")?;
    let metadata = fs::metadata(path).map_err(|_| "configured credential is unavailable")?;
    if !metadata.is_file() || metadata.len() > 1024 {
        return Err("credential file must be a regular file of at most 1024 bytes");
    }
    let capacity = usize::try_from(metadata.len()).map_err(|_| "credential file is too large")?;
    let mut password = Vec::with_capacity(capacity);
    File::open(path)
        .map_err(|_| "configured credential is unavailable")?
        .take(1025)
        .read_to_end(&mut password)
        .map_err(|_| "configured credential is unavailable")?;
    validate_password(password)
}

fn parse_probe_port(mut arguments: impl Iterator<Item = OsString>) -> Result<u16, &'static str> {
    let port = arguments.next().ok_or("usage: rockstream probe PORT")?;
    if arguments.next().is_some() {
        return Err("usage: rockstream probe PORT");
    }
    port.to_str()
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .ok_or("probe port must be in 1..=65535")
}

fn probe_listener(port: u16) -> bool {
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&address, Duration::from_millis(250)).is_ok()
}

#[cfg(unix)]
struct ShutdownSignal(tokio::signal::unix::Signal);

#[cfg(unix)]
impl ShutdownSignal {
    fn install() -> std::io::Result<Self> {
        Ok(Self(tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::terminate(),
        )?))
    }

    async fn wait(&mut self) -> std::io::Result<()> {
        tokio::select! {
            signal = tokio::signal::ctrl_c() => signal,
            _ = self.0.recv() => Ok(()),
        }
    }
}

#[cfg(not(unix))]
struct ShutdownSignal;

#[cfg(not(unix))]
impl ShutdownSignal {
    fn install() -> std::io::Result<Self> {
        Ok(Self)
    }

    async fn wait(&mut self) -> std::io::Result<()> {
        tokio::signal::ctrl_c().await
    }
}

async fn run(
    config: Config,
    owner_secret_reference: SecretReference,
    credential_values: BTreeMap<String, Vec<u8>>,
    postgres_source_config: Option<postgres_source::Config>,
) -> Result<(), Box<dyn Error>> {
    let (durable_limits, runtime_limits) = local_limits();
    let credentials = Arc::new(LocalCredentials(credential_values));
    let store: Arc<dyn ObjectStore> = match config.backend {
        Backend::Local => Arc::new(LocalDurableStore::new(&config.data_dir)?),
        Backend::Silo => silo_store(
            config.silo_port.expect("validated Silo port"),
            config
                .silo_bucket
                .as_deref()
                .expect("validated Silo bucket"),
            durable_limits.max_attempts,
        )?,
        Backend::Azure => azure_store_from_env(durable_limits.max_attempts)?,
    };
    let root = Path::from("metadata/root");
    let scope = local_scope();
    let (plan, schemas) = w1g_profile()?;
    let (catalog, groups) = DurableAdmission::read_catalog_and_group_plan_descriptors(
        store.clone(),
        root.clone(),
        scope,
        durable_limits,
    )
    .await
    .map_err(|error| std::io::Error::other(format!("read durable catalog: {error:?}")))?;

    let mut owner_fence = next_owner_fence(catalog.root_fence)?;
    let reconstructed_storage = if groups.is_empty() {
        None
    } else {
        let (reconstructed, recovered_schemas) = DurableJoinCount::reconstruct_views(
            store.clone(),
            root.clone(),
            scope,
            durable_limits,
            runtime_limits,
        )
        .await
        .map_err(|error| std::io::Error::other(format!("reconstruct durable views: {error:?}")))?;
        validate_reconstructed_profile(
            &catalog,
            &reconstructed,
            &recovered_schemas,
            &plan,
            &schemas,
        )?;
        Some((reconstructed, recovered_schemas))
    };
    let runtime = if let Some((reconstructed, recovered_schemas)) = reconstructed_storage.as_ref() {
        DurableJoinCount::open_reconstructed_views(
            store,
            root,
            scope,
            owner_fence,
            durable_limits,
            runtime_limits,
            recovered_schemas.clone(),
            reconstructed,
        )
        .await
        .map_err(|error| std::io::Error::other(format!("reopen durable views: {error:?}")))?
    } else {
        ensure_initial_catalog(&catalog, &schemas)?;
        if catalog.schemas.is_empty() {
            let (mut admission, _) = DurableAdmission::open_with_replay(
                store.clone(),
                root.clone(),
                scope,
                owner_fence,
                durable_limits,
                Some(&schemas),
            )
            .await
            .map_err(|error| std::io::Error::other(format!("open durable admission: {error:?}")))?;
            admission
                .create_catalog_schema(
                    SCHEMA_ID,
                    "analytics",
                    owner_fence.owner_generation,
                    owner_fence.catalog_revision,
                )
                .await
                .map_err(|error| {
                    std::io::Error::other(format!("create catalog schema: {error:?}"))
                })?;
            drop(admission);
            owner_fence = next_owner_fence(Some(owner_fence))?;
        }
        let group_id = PublicationGroupId(scope.stream);
        let view_id = ViewId(scope.stream);
        let view = DurableViewPlan {
            group_id,
            view_id,
            plan: &plan,
            engine_limits: runtime_limits.engine,
            catalog_binding: Some(CatalogViewBinding {
                schema_id: SCHEMA_ID,
                schema_name: "analytics".to_owned(),
                view_name: VIEW_NAME.to_owned(),
                view_id,
            }),
        };
        DurableJoinCount::open_views(
            store,
            root,
            scope,
            owner_fence,
            durable_limits,
            runtime_limits,
            schemas.clone(),
            &[view],
        )
        .await
        .map_err(|error| std::io::Error::other(format!("open initial durable view: {error:?}")))?
    };

    #[cfg(feature = "test-publication-gate")]
    let listen_address = env::var("ROCKSTREAM_TEST_LISTEN_ADDRESS")
        .unwrap_or_else(|_| format!("127.0.0.1:{}", config.port));
    #[cfg(not(feature = "test-publication-gate"))]
    let listen_address = format!("127.0.0.1:{}", config.port);
    let listen = TcpListener::bind(&listen_address).await?;
    let address = listen.local_addr()?;
    let authorization_catalog = runtime.catalog_snapshot().await?;
    let authorization = AuthorizationPolicy {
        owner_principal: PRINCIPAL.to_owned(),
        principals: std::iter::once(CatalogPrincipal {
            name: PRINCIPAL.to_owned(),
            secret_reference: owner_secret_reference,
        })
        .chain(
            config
                .query_identities
                .iter()
                .map(|principal| CatalogPrincipal {
                    name: principal.name.clone(),
                    secret_reference: principal.secret_reference.clone(),
                }),
        )
        .collect(),
        grants: config
            .select_grants
            .iter()
            .filter(|_| {
                authorization_catalog.views.iter().any(|view| {
                    !view.dropped
                        && view.schema_id == SCHEMA_ID
                        && view.view_id == ViewId(scope.stream)
                })
            })
            .map(|principal| CatalogGrant {
                principal: principal.clone(),
                schema_id: SCHEMA_ID,
                view_id: ViewId(scope.stream),
                privilege: CatalogPrivilege::Select,
            })
            .collect(),
    };
    let pgwire_config = server_config(
        &schemas,
        scope,
        config.max_connections,
        config.allow_view_drop,
        authorization,
    );
    let server = PgWireServer::new(
        runtime,
        pgwire_config.clone(),
        CleartextPasswordAuth::new(credentials),
    )
    .await
    .map_err(|error| std::io::Error::other(format!("start pgwire server: {error:?}")))?;
    #[cfg(feature = "test-publication-gate")]
    let server = match env::var_os("ROCKSTREAM_TEST_PUBLICATION_GATE_DIR") {
        Some(directory) => server.pause_publication_after_accept_for_test(PathBuf::from(directory)),
        None => server,
    };
    #[cfg(feature = "test-publication-gate")]
    let server = match env::var_os("ROCKSTREAM_TEST_SOURCE_GATE_DIR") {
        Some(directory) => server.pause_source_after_accept_for_test(PathBuf::from(directory)),
        None => server,
    };
    #[cfg(feature = "test-publication-gate")]
    let server = match env::var_os("ROCKSTREAM_TEST_CGROUP_OOM_AFTER_ACCEPT_DIR") {
        Some(directory) => server.exhaust_cgroup_after_accept_for_test(PathBuf::from(directory))?,
        None => server,
    };
    let source_admission = server.source_admission_handle();
    let server_future = server.serve(listen);
    tokio::pin!(server_future);
    let source_stream = if let Some(source_config) = postgres_source_config {
        let source_future =
            postgres_source::start(source_config, &source_admission, schemas.clone());
        tokio::pin!(source_future);
        tokio::select! {
            result = &mut server_future => {
                result?;
                return Err("pgwire server stopped during PostgreSQL source startup".into());
            }
            source = &mut source_future => Some(source?),
        }
    } else {
        None
    };
    let mut shutdown_signal = ShutdownSignal::install()?;
    println!(
        "READY backend={} address={address} source={} tokio_worker_threads={} tokio_max_blocking_threads={} max_connections={} max_statement_bytes={} max_transaction_changes={} max_transaction_bytes={} max_result_rows={} max_result_bytes={} max_engine_input_rows={} max_engine_state_rows={} max_engine_output_rows={} max_engine_bytes={} max_engine_work={} max_snapshot_bytes={} max_plan_descriptor_bytes={} max_input_segments={} max_attempts={} max_read_pins={} max_quarantine_retained_segments={}",
        config.backend.as_str(),
        if source_stream.is_some() {
            "postgres-w1g"
        } else {
            "none"
        },
        TOKIO_WORKER_THREADS,
        TOKIO_MAX_BLOCKING_THREADS,
        pgwire_config.max_connections,
        pgwire_config.max_statement_bytes,
        durable_limits.admission.max_changes_per_transaction,
        durable_limits.admission.max_transaction_bytes,
        pgwire_config.max_result_rows,
        pgwire_config.max_result_bytes,
        runtime_limits.engine.input_rows,
        runtime_limits.engine.state_rows,
        runtime_limits.engine.output_rows,
        runtime_limits.engine.bytes,
        runtime_limits.engine.work,
        runtime_limits.max_snapshot_bytes,
        runtime_limits.max_plan_descriptor_bytes,
        durable_limits.max_input_segments,
        durable_limits.max_attempts,
        durable_limits.max_read_pins,
        durable_limits.max_quarantine_retained_segments,
    );
    if let Some(source_stream) = source_stream {
        tokio::select! {
            result = &mut server_future => {
                result?;
                Ok(())
            },
            result = source_stream.run(&source_admission) => result,
            signal = shutdown_signal.wait() => {
                signal?;
                eprintln!("stopping server; acknowledged durable input is recovered on restart");
                Ok(())
            }
        }
    } else {
        tokio::select! {
            result = &mut server_future => {
                result?;
                Ok(())
            },
            signal = shutdown_signal.wait() => {
                signal?;
                eprintln!("stopping server; acknowledged durable input is recovered on restart");
                Ok(())
            }
        }
    }
}

fn ensure_initial_catalog(
    catalog: &rock_meta::CatalogSnapshot,
    schemas: &[RelationSchema; 2],
) -> Result<(), Box<dyn Error>> {
    let active_schemas = catalog
        .schemas
        .iter()
        .filter(|schema| !schema.dropped)
        .count();
    if !catalog.views.is_empty() || active_schemas > 1 {
        return Err("W1-G profile found unsupported catalog state".into());
    }
    if catalog.schemas.is_empty() {
        return Ok(());
    }
    if catalog.schemas.iter().any(|schema| schema.dropped)
        || catalog
            .schemas
            .first()
            .is_none_or(|schema| schema.id != SCHEMA_ID || schema.name != "analytics")
    {
        return Err("W1-G profile found an incompatible schema".into());
    }
    if schemas.len() != 2 {
        return Err("W1-G profile requires two input relations".into());
    }
    Ok(())
}

fn validate_reconstructed_profile(
    catalog: &rock_meta::CatalogSnapshot,
    views: &[ReconstructedView],
    recovered_schemas: &[RelationSchema; 2],
    plan: &Plan,
    expected_schemas: &[RelationSchema; 2],
) -> Result<(), Box<dyn Error>> {
    let scope = local_scope();
    let binding = CatalogViewBinding {
        schema_id: SCHEMA_ID,
        schema_name: "analytics".to_owned(),
        view_name: VIEW_NAME.to_owned(),
        view_id: ViewId(scope.stream),
    };
    let reconstructed_profile = match views {
        [view] => {
            view.group_id == PublicationGroupId(scope.stream)
                && view.view_id == binding.view_id
                && view.plan == *plan
                && view.catalog_binding.as_ref() == Some(&binding)
        }
        [] => true,
        _ => false,
    };
    if !reconstructed_profile
        || recovered_schemas != expected_schemas
        || catalog
            .schemas
            .iter()
            .filter(|schema| !schema.dropped)
            .count()
            != 1
        || catalog
            .schemas
            .iter()
            .find(|schema| !schema.dropped)
            .is_none_or(|schema| schema.id != SCHEMA_ID || schema.name != "analytics")
        || catalog.views.len() != 1
        || catalog.views[0]
            != (rock_meta::CatalogViewRecord {
                schema_id: SCHEMA_ID,
                schema_name: "analytics".to_owned(),
                name: VIEW_NAME.to_owned(),
                group_id: PublicationGroupId(scope.stream),
                view_id: ViewId(scope.stream),
                dropped: views.is_empty(),
            })
    {
        return Err("durable catalog is outside the local W1-G support envelope".into());
    }
    Ok(())
}

fn server_config(
    schemas: &[RelationSchema; 2],
    scope: Scope,
    max_connections: usize,
    allow_view_drop: bool,
    authorization: AuthorizationPolicy,
) -> PgWireConfig {
    PgWireConfig {
        principal: PRINCIPAL.to_owned(),
        schema_id: SCHEMA_ID,
        authorization,
        schema_name: "analytics".to_owned(),
        view_name: VIEW_NAME.to_owned(),
        group_id: PublicationGroupId(scope.stream),
        view_id: ViewId(scope.stream),
        client_id: ClientId(44),
        // Keep the input identity stable across local process restarts so the
        // supported SQL status function can reconcile durable sequence receipts.
        // Owner fencing remains independent in Fence::owner_generation.
        generation: LOCAL_CLIENT_GENERATION,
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
        max_connections,
        allow_view_drop,
        max_statement_bytes: 16 * 1024,
        max_transaction_changes: 32,
        max_transaction_bytes: 64 * 1024,
        max_result_rows: 128,
        max_result_bytes: 64 * 1024,
        statement_timeout: Duration::from_secs(30),
    }
}

fn w1g_profile() -> Result<(Plan, [RelationSchema; 2]), Box<dyn Error>> {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.to_owned(),
        data_type,
        nullable: false,
    };
    let customers = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    let decimal =
        DecimalType::new(18, 2).map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    let orders = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt),
        field(2, "customer_id", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(decimal)),
    ])
    .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    let relations = [
        Relation {
            id: CUSTOMER_RELATION,
            name: "customers",
            schema: &customers,
        },
        Relation {
            id: ORDER_RELATION,
            name: "orders",
            schema: &orders,
        },
    ];
    let plan = bind_join(VIEW_SQL, &relations)
        .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    if plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name.as_str())
        .collect::<Vec<_>>()
        != ["region", "order_count", "revenue"]
    {
        return Err("frozen W1-G query has an unexpected result schema".into());
    }
    let customer_key = Schema::new(vec![field(1, "customer_id", LogicalType::BigInt)])
        .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    let order_key = Schema::new(vec![field(1, "order_id", LogicalType::BigInt)])
        .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    Ok((
        plan,
        [
            RelationSchema {
                relation: CUSTOMER_RELATION,
                version: 1,
                key: customer_key,
                image: customers,
            },
            RelationSchema {
                relation: ORDER_RELATION,
                version: 1,
                key: order_key,
                image: orders,
            },
        ],
    ))
}

fn local_limits() -> (DurableLimits, RuntimeLimits) {
    (
        DurableLimits {
            admission: AdmissionLimits {
                max_clients: 4,
                max_outcomes: 32,
                max_sequence_span: 64,
                max_changes_per_transaction: 32,
                max_transaction_bytes: 64 * 1024,
                max_primary_key_images: 64,
                max_primary_key_bytes: 64 * 1024,
            },
            max_manifest_bytes: 64 * 1024,
            max_segment_bytes: 64 * 1024,
            max_input_segments: 4,
            max_attempts: 4,
            max_publication_groups: 8,
            max_group_members: 8,
            max_read_pins: 16,
            max_quarantine_retained_segments: 4,
        },
        RuntimeLimits {
            engine: EngineLimits {
                input_rows: 128,
                state_rows: 1000,
                output_rows: 128,
                bytes: 16_000_000,
                work: 150_000_000,
            },
            max_snapshot_bytes: 64 * 1024,
            max_plan_descriptor_bytes: 128 * 1024,
        },
    )
}

fn local_scope() -> Scope {
    Scope {
        run: [1; 16],
        tenant: [2; 16],
        database: [3; 16],
        domain: [4; 16],
        stream: [5; 16],
    }
}

fn next_owner_fence(current: Option<Fence>) -> Result<Fence, &'static str> {
    let current = current.unwrap_or(Fence {
        owner_generation: 0,
        catalog_revision: 1,
        authorization_revision: 1,
    });
    Ok(Fence {
        owner_generation: current
            .owner_generation
            .checked_add(1)
            .ok_or("owner generation exhausted")?,
        ..current
    })
}

fn azure_retry_config(max_attempts: usize) -> Result<RetryConfig, &'static str> {
    Ok(RetryConfig {
        max_retries: max_attempts
            .checked_sub(1)
            .ok_or("Azure retry bound must allow at least one attempt")?,
        ..RetryConfig::default()
    })
}

fn silo_store(
    port: u16,
    bucket: &str,
    max_attempts: usize,
) -> Result<Arc<dyn ObjectStore>, Box<dyn Error>> {
    let store = silo_builder(port, bucket, max_attempts)?
        .build()
        .map_err(|_| "Silo object-store configuration failed")?;
    Ok(Arc::new(store))
}

fn silo_builder(
    port: u16,
    bucket: &str,
    max_attempts: usize,
) -> Result<AmazonS3Builder, &'static str> {
    // An explicit excluded proxy disables reqwest's ambient system proxy for this loopback-only store.
    Ok(AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_region("us-east-1")
        .with_endpoint(format!("http://127.0.0.1:{port}"))
        .with_access_key_id("rockstream-local")
        .with_secret_access_key("rockstream-local-test-only")
        .with_allow_http(true)
        .with_proxy_url("http://127.0.0.1:9")
        .with_proxy_excludes("127.0.0.1")
        .with_retry(azure_retry_config(max_attempts)?))
}

/// Return only an allowlisted Azure builder error category.
///
/// `object_store` 0.14.2 keeps several Azure builder error types private and wraps them in
/// `object_store::Error::Generic`. Inspect the pinned error text only to select a static
/// category; never forward the error text, which can include configuration values.
fn azure_builder_error_category(error: &object_store::Error) -> &'static str {
    match error {
        object_store::Error::UnknownConfigurationKey {
            store: "MicrosoftAzure",
            ..
        } => "unknown_configuration_key",
        object_store::Error::Generic {
            store: "Config", ..
        } => "invalid_configuration",
        object_store::Error::Generic {
            store: "MicrosoftAzure",
            source,
        } => {
            let message = source.to_string();
            if message.starts_with("Unable parse source url.")
                || message.starts_with("Unable parse emulator url ")
                || message.starts_with("Unknown url scheme")
                || message.starts_with("URL did not match any known pattern")
            {
                "invalid_endpoint"
            } else if message == "Account must be specified" {
                "missing_account"
            } else if message == "Container name must be specified" {
                "missing_container"
            } else if message == "Failed parsing an SAS key"
                || message == "Missing component in SAS query pair"
            {
                "invalid_sas_token"
            } else if message.starts_with("Unknown credential type:") {
                "unknown_credential_type"
            } else if message.starts_with("Credential type '")
                && message.ends_with("was requested but required configuration is missing")
            {
                "missing_credential_config"
            } else if message.starts_with("Invalid encryption key:") {
                "invalid_encryption_key"
            } else {
                "unclassified"
            }
        }
        _ => "unclassified",
    }
}

fn azure_store_from_env(max_attempts: usize) -> Result<Arc<dyn ObjectStore>, Box<dyn Error>> {
    let account = env::var("AZURE_STORAGE_ACCOUNT")
        .map_err(|_| "AZURE_STORAGE_ACCOUNT is required for the Azure backend")?;
    let container = env::var("AZURE_STORAGE_CONTAINER")
        .map_err(|_| "AZURE_STORAGE_CONTAINER is required for the Azure backend")?;
    let store = MicrosoftAzureBuilder::from_env()
        .with_account(account)
        .with_container_name(container)
        .with_retry(azure_retry_config(max_attempts)?)
        .build()
        .map_err(|error| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "Azure object-store configuration failed ({})",
                    azure_builder_error_category(&error)
                ),
            )
        })?;
    Ok(Arc::new(store))
}

fn acquire_backend_owner_lock(config: &Config) -> Result<Option<File>, std::io::Error> {
    match config.backend {
        Backend::Local => {
            fs::create_dir_all(&config.data_dir)?;
            acquire_local_owner_lock(&config.data_dir).map(Some)
        }
        Backend::Silo => acquire_silo_owner_lock().map(Some),
        Backend::Azure => acquire_azure_owner_lock().map(Some),
    }
}

fn acquire_local_owner_lock(data_dir: &FsPath) -> Result<File, std::io::Error> {
    acquire_owner_lock(
        &data_dir.join("owner.lock"),
        "another local owner already holds this data directory",
    )
}

fn acquire_silo_owner_lock() -> Result<File, std::io::Error> {
    acquire_per_user_remote_owner_lock(
        "silo-owner.lock",
        "another Silo owner already holds the per-user lock",
    )
}

fn acquire_azure_owner_lock() -> Result<File, std::io::Error> {
    acquire_per_user_remote_owner_lock(
        "azure-owner.lock",
        "another Azure owner already holds the per-user lock",
    )
}

fn acquire_per_user_remote_owner_lock(
    lock_name: &'static str,
    conflict: &'static str,
) -> Result<File, std::io::Error> {
    let home = env::home_dir().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "home directory is required for the per-user object-store owner lock",
        )
    })?;
    acquire_per_user_remote_owner_lock_at(&home, lock_name, conflict)
}

fn acquire_per_user_remote_owner_lock_at(
    home: &FsPath,
    lock_name: &'static str,
    conflict: &'static str,
) -> Result<File, std::io::Error> {
    let lock_dir = home.join(".rockstream");
    fs::create_dir_all(&lock_dir)?;
    acquire_owner_lock(&lock_dir.join(lock_name), conflict)
}

fn acquire_owner_lock(path: &FsPath, conflict: &'static str) -> Result<File, std::io::Error> {
    // shortcut: serializes CLIs sharing one home directory; broaden only for a supported multi-home/user/container profile.
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(std::fs::TryLockError::WouldBlock) => Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            conflict,
        )),
        Err(std::fs::TryLockError::Error(error)) => Err(error),
    }
}

#[derive(Debug)]
struct LocalDurableStore {
    inner: Arc<LocalFileSystem>,
    update_lock: tokio::sync::Mutex<()>,
}

impl LocalDurableStore {
    fn new(data_dir: &FsPath) -> Result<Self, object_store::Error> {
        Ok(Self {
            inner: Arc::new(LocalFileSystem::new_with_prefix(data_dir)?),
            update_lock: tokio::sync::Mutex::new(()),
        })
    }
}

impl fmt::Display for LocalDurableStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("rockstream-local-durable-store")
    }
}

#[async_trait]
impl ObjectStore for LocalDurableStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        mut options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let _guard = self.update_lock.lock().await;
        let physical = physical_path(location);
        if let PutMode::Update(expected) = options.mode.clone() {
            let actual = match self.inner.get_opts(&physical, GetOptions::default()).await {
                Ok(result) => UpdateVersion {
                    e_tag: result.meta.e_tag,
                    version: result.meta.version,
                },
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(local_precondition(&physical));
                }
                Err(error) => return Err(error),
            };
            if actual != expected {
                return Err(local_precondition(&physical));
            }
            options.mode = PutMode::Overwrite;
        }
        self.inner.put_opts(&physical, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner
            .put_multipart_opts(&physical_path(location), options)
            .await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(&physical_path(location), options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let locations = locations
            .map(|result| result.map(|path| physical_path(&path)))
            .boxed();
        self.inner
            .delete_stream(locations)
            .map(|result| result.map(|path| logical_path(&path)))
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let physical_prefix = prefix.map(physical_path);
        self.inner
            .list(physical_prefix.as_ref())
            .map(|result| {
                result.map(|mut meta| {
                    meta.location = logical_path(&meta.location);
                    meta
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let physical_prefix = prefix.map(physical_path);
        let mut result = self
            .inner
            .list_with_delimiter(physical_prefix.as_ref())
            .await?;
        for meta in &mut result.objects {
            meta.location = logical_path(&meta.location);
        }
        for prefix in &mut result.common_prefixes {
            *prefix = logical_path(prefix);
        }
        Ok(result)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner
            .copy_opts(&physical_path(from), &physical_path(to), options)
            .await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner
            .rename_opts(&physical_path(from), &physical_path(to), options)
            .await
    }
}

fn physical_path(path: &Path) -> Path {
    if path.as_ref() == "metadata/root" {
        Path::from("metadata/root-object")
    } else {
        path.clone()
    }
}

fn logical_path(path: &Path) -> Path {
    if path.as_ref() == "metadata/root-object" {
        Path::from("metadata/root")
    } else {
        path.clone()
    }
}

fn local_precondition(path: &Path) -> object_store::Error {
    object_store::Error::Precondition {
        path: path.to_string(),
        source: Box::new(std::io::Error::other("stale local root version")),
    }
}

struct LocalCredentials(BTreeMap<String, Vec<u8>>);

impl fmt::Debug for LocalCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalCredentials([redacted])")
    }
}

#[async_trait]
impl AuthSource<String> for LocalCredentials {
    async fn get_password(&self, _login: &LoginInfo) -> PgWireResult<Password> {
        Ok(Password::new(None, Vec::new()))
    }

    async fn verify_password(
        &self,
        login: &LoginInfo,
        presented_password: &[u8],
    ) -> PgWireResult<Option<String>> {
        let Some(principal) = login.user() else {
            return Ok(None);
        };
        Ok(self
            .0
            .get(principal)
            .filter(|expected| expected.as_slice() == presented_password)
            .map(|_| principal.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_configuration_defaults_and_explicit_bounds_are_exact() {
        let defaults = Config::parse_args(std::iter::empty::<String>())
            .unwrap()
            .unwrap();
        assert_eq!(defaults.backend, Backend::Local);
        assert_eq!(defaults.data_dir, PathBuf::from("rockstream-data"));
        assert_eq!(defaults.port, 55432);
        assert_eq!(TOKIO_WORKER_THREADS, 1);
        assert_eq!(TOKIO_MAX_BLOCKING_THREADS, 1);
        assert_eq!(defaults.max_connections, MAX_CONNECTIONS);
        assert!(!defaults.allow_view_drop);

        let authorized = Config::parse_args(["--allow-view-drop"]).unwrap().unwrap();
        assert!(authorized.allow_view_drop);

        let bounded = Config::parse_args(["--max-connections", "4"])
            .unwrap()
            .unwrap();
        assert_eq!(bounded.max_connections, MAX_CONNECTIONS);
        assert_eq!(
            Config::parse_args(["--backend", "azure"])
                .unwrap()
                .unwrap()
                .backend,
            Backend::Azure
        );

        assert!(Config::parse_args(["--workers", "2"]).is_err());
        assert!(Config::parse_args(["--blocking-threads", "2"]).is_err());
        assert!(Config::parse_args(["--backend", "unknown"]).is_err());
        assert!(Config::parse_args(["--backend", "silo"]).is_err());
        assert!(Config::parse_args(["--silo-port", "19020"]).is_err());
        assert!(
            Config::parse_args([
                "--backend",
                "silo",
                "--silo-port",
                "0",
                "--silo-bucket",
                "test-bucket"
            ])
            .is_err()
        );
        assert!(
            Config::parse_args([
                "--backend",
                "silo",
                "--silo-port",
                "19020",
                "--silo-bucket",
                "bad.bucket"
            ])
            .is_err()
        );
        let silo = Config::parse_args([
            "--backend",
            "silo",
            "--silo-port",
            "19020",
            "--silo-bucket",
            "test-bucket",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            (silo.backend, silo.silo_port, silo.silo_bucket.as_deref()),
            (Backend::Silo, Some(19020), Some("test-bucket"))
        );
        assert!(bounded_usize("max-connections", "5", 1, MAX_CONNECTIONS).is_err());
        assert!(Config::parse_args(["--help"]).unwrap().is_none());
    }

    #[test]
    fn owner_lock_rejects_a_competitor_until_the_owner_releases_it() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = env::temp_dir().join(format!("rockstream-owner-lock-{nonce}"));
        fs::create_dir(&root).unwrap();
        let path = root.join("owner.lock");

        let owner = acquire_owner_lock(&path, "another owner holds the lock").unwrap();
        let error = acquire_owner_lock(&path, "another owner holds the lock").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(error.to_string(), "another owner holds the lock");

        drop(owner);
        let replacement = acquire_owner_lock(&path, "another owner holds the lock").unwrap();
        drop(replacement);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn per_user_azure_owner_lock_rejects_a_competitor_until_release() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let home = env::temp_dir().join(format!("rockstream-azure-owner-{nonce}"));
        fs::create_dir(&home).unwrap();

        let owner = acquire_per_user_remote_owner_lock_at(
            &home,
            "azure-owner.lock",
            "another Azure owner already holds the per-user lock",
        )
        .unwrap();
        let error = acquire_per_user_remote_owner_lock_at(
            &home,
            "azure-owner.lock",
            "another Azure owner already holds the per-user lock",
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(
            error.to_string(),
            "another Azure owner already holds the per-user lock"
        );

        drop(owner);
        let replacement = acquire_per_user_remote_owner_lock_at(
            &home,
            "azure-owner.lock",
            "another Azure owner already holds the per-user lock",
        )
        .unwrap();
        drop(replacement);
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn query_identity_references_and_grants_are_bounded_and_redacted() {
        let config = Config::parse_args([
            "--query-identity",
            "reports_reader=env:ROCKSTREAM_REPORTS_PASSWORD",
            "--query-identity",
            "audit_reader=file:/run/secrets/audit-password",
            "--grant-select",
            "reports_reader",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(config.query_identities.len(), 2);
        assert_eq!(config.select_grants, ["reports_reader"]);
        assert!(format!("{config:?}").contains("SecretReference([redacted])"));
        let sentinel = "reader-password-value-must-not-be-logged";
        let credentials = LocalCredentials(BTreeMap::from([(
            "reports_reader".to_owned(),
            sentinel.as_bytes().to_vec(),
        )]));
        assert!(!format!("{credentials:?}").contains(sentinel));
        assert!(
            Config::parse_args([
                "--query-identity",
                "Reports=env:ROCKSTREAM_REPORTS_PASSWORD"
            ])
            .is_err()
        );
        assert!(
            Config::parse_args([
                "--query-identity",
                "reports_reader=env:ROCKSTREAM_REPORTS_PASSWORD",
                "--grant-select",
                "missing_reader"
            ])
            .is_err()
        );
        assert!(
            Config::parse_args([
                "--query-identity",
                "reports_reader=env:ROCKSTREAM_REPORTS_PASSWORD",
                "--query-identity",
                "reports_reader=env:OTHER_PASSWORD"
            ])
            .is_err()
        );
    }

    #[test]
    fn azure_request_retries_follow_the_durable_attempt_bound() {
        let attempts = local_limits().0.max_attempts;
        let retry = azure_retry_config(attempts).unwrap();
        assert_eq!(retry.max_retries, attempts - 1);
        assert!(matches!(
            azure_retry_config(0),
            Err("Azure retry bound must allow at least one attempt")
        ));
    }

    #[tokio::test]
    async fn owner_generation_uses_root_fence_and_rejects_stale_generation() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let data_dir = env::temp_dir().join(format!("rockstream-owner-root-{nonce}"));
        fs::create_dir(&data_dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalDurableStore::new(&data_dir).unwrap());
        let root = Path::from("metadata/root");
        let scope = local_scope();
        let limits = local_limits().0;
        let first_fence = next_owner_fence(Some(Fence {
            owner_generation: 8,
            catalog_revision: 17,
            authorization_revision: 23,
        }))
        .unwrap();
        let mut first =
            DurableAdmission::open(store.clone(), root.clone(), scope, first_fence, limits)
                .await
                .unwrap();
        assert_eq!(first.fence(), first_fence);
        first
            .create_catalog_schema(
                SCHEMA_ID,
                "analytics",
                first_fence.owner_generation,
                first_fence.catalog_revision,
            )
            .await
            .unwrap();
        drop(first);
        assert!(!data_dir.join("owner-generation").exists());

        let catalog = DurableAdmission::read_catalog(store.clone(), root.clone(), scope, limits)
            .await
            .unwrap();
        assert_eq!(catalog.root_fence, Some(first_fence));
        let second_fence = next_owner_fence(catalog.root_fence).unwrap();
        assert_eq!(second_fence.owner_generation, 10);
        assert_eq!(second_fence.catalog_revision, first_fence.catalog_revision);
        assert_eq!(
            second_fence.authorization_revision,
            first_fence.authorization_revision
        );

        let (second, _) = DurableAdmission::open_with_replay(
            store.clone(),
            root.clone(),
            scope,
            second_fence,
            limits,
            None,
        )
        .await
        .unwrap();
        assert_eq!(second.fence(), second_fence);
        assert!(matches!(
            DurableAdmission::open(store.clone(), root.clone(), scope, second_fence, limits).await,
            Err(rock_meta::DurableError::Fenced)
        ));
        assert!(matches!(
            DurableAdmission::open(store, root, scope, first_fence, limits).await,
            Err(rock_meta::DurableError::Fenced)
        ));
        drop(second);
        fs::remove_dir_all(data_dir).unwrap();
    }

    #[test]
    fn owner_fence_increment_preserves_revisions_and_fails_closed_on_overflow() {
        let current = Fence {
            owner_generation: 9,
            catalog_revision: 17,
            authorization_revision: 23,
        };
        assert_eq!(
            next_owner_fence(Some(current)),
            Ok(Fence {
                owner_generation: 10,
                ..current
            })
        );
        assert_eq!(
            next_owner_fence(Some(Fence {
                owner_generation: u64::MAX,
                ..current
            })),
            Err("owner generation exhausted")
        );
    }

    #[test]
    fn readiness_probe_validates_port_and_checks_loopback_listener() {
        assert_eq!(
            parse_probe_port([OsString::from("55432")].into_iter()),
            Ok(55432)
        );
        assert!(parse_probe_port(std::iter::empty()).is_err());
        assert!(parse_probe_port([OsString::from("0")].into_iter()).is_err());
        assert!(parse_probe_port([OsString::from("65536")].into_iter()).is_err());
        assert!(
            parse_probe_port([OsString::from("55432"), OsString::from("extra")].into_iter())
                .is_err()
        );

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(probe_listener(port));
        drop(listener);
        assert!(!probe_listener(port));
    }

    #[test]
    fn configuration_diagnostics_do_not_echo_raw_arguments() {
        let secret = "local-password-must-not-appear";
        let inline = Config::parse_args([format!("--password={secret}")]).unwrap_err();
        let separate = Config::parse_args(["--password", secret]).unwrap_err();

        assert!(!inline.contains(secret));
        assert!(!separate.contains(secret));
        assert_eq!(inline, "option requires a value");
        assert_eq!(separate, "unknown option");
    }

    #[test]
    fn azure_builder_diagnostics_are_allowlisted_and_redacted() {
        let cases = [
            (
                "Unable parse source url. Url: http://user:secret@example.test, Error: invalid",
                "invalid_endpoint",
            ),
            ("Missing component in SAS query pair", "invalid_sas_token"),
            (
                "Missing component in SAS query pair; token=secret-value",
                "unclassified",
            ),
            (
                "Unknown credential type: secret-value",
                "unknown_credential_type",
            ),
            ("unrecognized error with token=secret-value", "unclassified"),
        ];

        for (message, expected_category) in cases {
            let error = object_store::Error::Generic {
                store: "MicrosoftAzure",
                source: Box::new(std::io::Error::other(message)),
            };
            let category = azure_builder_error_category(&error);
            assert_eq!(category, expected_category);
            assert!(!category.contains("secret"));
        }

        let unknown_key = object_store::Error::UnknownConfigurationKey {
            store: "MicrosoftAzure",
            key: "secret-value".to_owned(),
        };
        assert_eq!(
            azure_builder_error_category(&unknown_key),
            "unknown_configuration_key"
        );
    }

    #[test]
    fn azure_builder_diagnostics_classify_pinned_errors_without_external_calls() {
        let configured_builder = || {
            MicrosoftAzureBuilder::new()
                .with_account("test-account")
                .with_container_name("test-container")
        };

        let invalid_endpoint = configured_builder()
            .with_endpoint("not a URL".to_owned())
            .build()
            .expect_err("invalid endpoint must fail builder construction");
        assert_eq!(
            azure_builder_error_category(&invalid_endpoint),
            "invalid_endpoint"
        );

        let missing_sas = configured_builder()
            .with_config(
                object_store::azure::AzureConfigKey::CredentialType,
                "sas_token",
            )
            .build()
            .expect_err("missing SAS token must fail builder construction");
        assert_eq!(
            azure_builder_error_category(&missing_sas),
            "missing_credential_config"
        );

        let malformed_sas = configured_builder()
            .with_config(
                object_store::azure::AzureConfigKey::CredentialType,
                "sas_token",
            )
            .with_config(object_store::azure::AzureConfigKey::SasKey, "malformed")
            .build()
            .expect_err("malformed SAS token must fail builder construction");
        assert_eq!(
            azure_builder_error_category(&malformed_sas),
            "invalid_sas_token"
        );

        let invalid_configuration = configured_builder()
            .with_config(
                object_store::azure::AzureConfigKey::UseEmulator,
                "secret-value",
            )
            .build()
            .expect_err("invalid boolean configuration must fail builder construction");
        assert_eq!(
            azure_builder_error_category(&invalid_configuration),
            "invalid_configuration"
        );
    }

    #[test]
    fn local_password_file_reference_is_exclusive_and_bounded() {
        let secret = "local-password-must-not-appear";
        assert_eq!(
            load_local_password(Some(secret.into()), None).unwrap(),
            secret.as_bytes()
        );
        assert_eq!(
            load_local_password(Some(secret.into()), Some("unused".into())),
            Err("configure only one local password source")
        );
        assert_eq!(
            load_local_password(None, None),
            Err("configure a local password source")
        );

        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = env::temp_dir().join(format!("rockstream-password-file-{nonce}"));
        fs::create_dir(&root).unwrap();
        let path = root.join("password");
        fs::write(&path, secret.as_bytes()).unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())).unwrap(),
            secret.as_bytes()
        );
        fs::write(&path, b"12345678901").unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())),
            Err("local password must contain 12..=1024 bytes")
        );
        fs::write(&path, b"123456789012").unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())).unwrap(),
            b"123456789012"
        );
        let max_password = vec![b'x'; 1024];
        fs::write(&path, &max_password).unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())).unwrap(),
            max_password
        );
        fs::write(&path, vec![b'x'; 1025]).unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())),
            Err("local password file must be a regular file of at most 1024 bytes")
        );
        fs::write(&path, b"12345678901\xff").unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())),
            Err("local password must be UTF-8 without NUL bytes")
        );
        fs::write(&path, b"12345678901\0").unwrap();
        assert_eq!(
            load_local_password(None, Some(path.as_os_str().to_owned())),
            Err("local password must be UTF-8 without NUL bytes")
        );
        fs::remove_dir_all(root).unwrap();
    }
}
