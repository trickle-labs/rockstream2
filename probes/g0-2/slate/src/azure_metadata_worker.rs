//! Consume the private, one-use handoff from the owner-side Azure admission path.
use crate::{mutation_journal::trusted_directory, sas_auth::SasToken};
use rustix::fs::{openat, Mode, OFlags};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::PathBuf,
};
use time::{Duration, OffsetDateTime};

const MAX_CONTROL_BYTES: usize = 4096;
const MAX_PREFLIGHT_BYTES: usize = 2_000_000 + MAX_CONTROL_BYTES;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    version: u8,
    run_id: String,
    worker_id: String,
    plan_sha256: String,
    allocation_directory: PathBuf,
    directory_device: u64,
    directory_inode: u64,
    journal_directory: PathBuf,
    journal_device: u64,
    journal_inode: u64,
    sas_file: PathBuf,
    sas_sha256: String,
    preflight_sha256: String,
    expires_unix: i64,
    copy: Option<CopyGrant>,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CopyGrant {
    pub(crate) directory: PathBuf,
    pub(crate) device: u64,
    pub(crate) inode: u64,
    pub(crate) max_bytes: u64,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u8,
    run_id: String,
    worker_id: String,
    plan_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ticket {
    version: u8,
    run_id: String,
    plan_sha256: String,
    worker: Limits,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Limits {
    id: String,
    pub(crate) attempts: u64,
    pub(crate) body_bytes: u64,
    pub(crate) response_bytes_per_attempt: u64,
}

#[derive(Deserialize)]
struct Preflight {
    run_id: String,
    worker_id: String,
    plan_sha256: String,
    estimated_total_micro_usd: u64,
    version: Option<u8>,
    copy: Option<CopyGrant>,
}

#[derive(Deserialize)]
struct Plan {
    version: u8,
    run_id: String,
    workers: Vec<Limits>,
}

pub(crate) struct Worker {
    pub(crate) run_id: String,
    pub(crate) account: String,
    pub(crate) container: String,
    pub(crate) token: SasToken,
    pub(crate) limits: Limits,
    pub(crate) journal_directory: PathBuf,
    pub(crate) expires: OffsetDateTime,
    pub(crate) deadline: std::time::Instant,
    pub(crate) copy: Option<CopyGrant>,
}

fn refused() -> io::Error {
    io::Error::other("Azure serialized worker handoff refused")
}

fn bounded(reader: impl Read, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take((limit + 1) as u64).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(refused());
    }
    Ok(bytes)
}

fn read_private(directory: &File, name: &str, limit: usize) -> io::Result<Vec<u8>> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = File::from(openat(directory, name, flags, Mode::empty())?);
    let info = file.metadata()?;
    if !info.is_file()
        || info.uid() != rustix::process::geteuid().as_raw()
        || info.mode() & 0o077 != 0
        || info.nlink() != 1
        || info.len() > limit as u64
    {
        return Err(refused());
    }
    bounded(file, limit)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(|_| refused())
}

fn run_uuid(value: &str) -> io::Result<uuid::Uuid> {
    let id = uuid::Uuid::parse_str(value).map_err(|_| refused())?;
    if id.get_version_num() != 4 || value != id.to_string() {
        return Err(refused());
    }
    Ok(id)
}

fn sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Worker {
    pub(crate) fn consume(
        reader: impl Read,
        now: impl Fn() -> OffsetDateTime,
        layout: bool,
    ) -> io::Result<Self> {
        Self::consume_inner(reader, now, layout).map_err(|_| refused())
    }

    fn consume_inner(
        reader: impl Read,
        now: impl Fn() -> OffsetDateTime,
        layout: bool,
    ) -> io::Result<Self> {
        let bytes = bounded(reader, MAX_CONTROL_BYTES)?;
        let grant: Grant = decode(&bytes)?;
        let run = run_uuid(&grant.run_id)?;
        let id = run_uuid(&grant.worker_id)?;
        let expires =
            OffsetDateTime::from_unix_timestamp(grant.expires_unix).map_err(|_| refused())?;
        let started = now();
        if !matches!(
            (layout, grant.version, &grant.copy),
            (false, 2, None) | (true, 3, Some(_))
        ) || !sha256(&grant.plan_sha256)
            || !sha256(&grant.sas_sha256)
            || !sha256(&grant.preflight_sha256)
            || expires <= started
            || expires > started + Duration::seconds(120)
        {
            return Err(refused());
        }

        let directory = trusted_directory(&grant.allocation_directory)?;
        let metadata = directory.metadata()?;
        if (metadata.dev(), metadata.ino()) != (grant.directory_device, grant.directory_inode)
            || read_private(&directory, &format!("grant-{id}.json"), MAX_CONTROL_BYTES)? != bytes
        {
            return Err(refused());
        }
        let intent: Intent = decode(&read_private(
            &directory,
            &format!("launch-{id}.intent"),
            MAX_CONTROL_BYTES,
        )?)?;
        if intent
            != (Intent {
                version: 1,
                run_id: grant.run_id.clone(),
                worker_id: grant.worker_id.clone(),
                plan_sha256: grant.plan_sha256.clone(),
            })
        {
            return Err(refused());
        }
        let ticket: Ticket = decode(&read_private(
            &directory,
            &format!("worker-{id}.ticket"),
            MAX_CONTROL_BYTES,
        )?)?;
        let limits = ticket.worker;
        let plan = read_private(&directory, "worker-plan.json", 32 * 1024)?;
        let frozen: Plan = decode(&plan)?;
        if format!("{:x}", Sha256::digest(&plan)) != grant.plan_sha256
            || frozen.version != 2
            || frozen.run_id != grant.run_id
            || frozen.workers.as_slice() != std::slice::from_ref(&limits)
            || ticket.version != 2
            || ticket.run_id != grant.run_id
            || ticket.plan_sha256 != grant.plan_sha256
            || limits.id != grant.worker_id
            // Minimum possible fixed-suite work. The owner's actual budget also allows retries.
            || limits.attempts < 75
            || limits.body_bytes < 186
            || limits.response_bytes_per_attempt < 15
            || limits
                .attempts
                .checked_mul(limits.response_bytes_per_attempt)
                .is_none()
            || usize::try_from(limits.response_bytes_per_attempt).is_err()
        {
            return Err(refused());
        }

        let preflight_bytes = read_private(
            &directory,
            &format!("launch-{id}.preflight.json"),
            MAX_PREFLIGHT_BYTES,
        )?;
        if format!("{:x}", Sha256::digest(&preflight_bytes)) != grant.preflight_sha256 {
            return Err(refused());
        }
        let preflight: Preflight = decode(&preflight_bytes)?;
        if preflight.run_id != grant.run_id
            || preflight.worker_id != grant.worker_id
            || preflight.plan_sha256 != grant.plan_sha256
            || preflight.version != layout.then_some(3)
            || preflight.copy != grant.copy
            || !(1..25_000_000).contains(&preflight.estimated_total_micro_usd)
        {
            return Err(refused());
        }
        let journal = trusted_directory(&grant.journal_directory)?.metadata()?;
        if (journal.dev(), journal.ino()) != (grant.journal_device, grant.journal_inode)
            || (journal.dev(), journal.ino()) == (metadata.dev(), metadata.ino())
        {
            return Err(refused());
        }
        if let Some(copy) = &grant.copy {
            let claims = trusted_directory(&copy.directory)?.metadata()?;
            let binding = (copy.device, copy.inode);
            if copy.directory.file_name().and_then(|part| part.to_str())
                != Some(grant.run_id.as_str())
                || binding != (claims.dev(), claims.ino())
                || binding == (metadata.dev(), metadata.ino())
                || binding == (journal.dev(), journal.ino())
                || !(1..=crate::azure_sync_copy::MAX_SOURCE).contains(&copy.max_bytes)
            {
                return Err(refused());
            }
        }
        let token = SasToken::from_file(&grant.sas_file, now())?;
        let remaining: std::time::Duration = (expires - now()).try_into().map_err(|_| refused())?;
        if !token.matches_handoff(&grant.sas_sha256, expires) || remaining.is_zero() {
            return Err(refused());
        }
        let deadline = std::time::Instant::now() + remaining;
        let claim = File::from(openat(
            &directory,
            "claim-serialized",
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        claim.sync_all()?;
        directory.sync_all()?;
        Ok(Self {
            run_id: grant.run_id,
            account: format!("rockstreamg02{}", &run.simple().to_string()[..11]),
            container: format!("rockstream-g02-{run}"),
            token,
            limits,
            journal_directory: grant.journal_directory,
            expires,
            deadline,
            copy: grant.copy,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    use time::format_description::well_known::Rfc3339;

    const RUN: &str = "3ff7f2ae-8664-414f-b960-cb70c8e470da";
    const WORKER: &str = "e2ce7768-d4b0-461b-b0f0-8b0db97c6f9c";

    pub(crate) struct Fixture {
        directory: PathBuf,
        started: OffsetDateTime,
    }

    impl Fixture {
        pub(crate) fn new() -> Self {
            let directory = std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(format!("metadata-grant-{}", uuid::Uuid::new_v4()));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&directory)
                .unwrap();
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(directory.join("journal"))
                .unwrap();
            Self {
                directory,
                started: OffsetDateTime::now_utc().replace_nanosecond(0).unwrap(),
            }
        }

        fn write(&self, name: &str, contents: &[u8]) {
            let path = self.directory.join(name);
            std::fs::write(&path, contents).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        fn json(&self, name: &str, value: &Value) -> Vec<u8> {
            let mut bytes = serde_json::to_vec(value).unwrap();
            bytes.push(b'\n');
            self.write(name, &bytes);
            bytes
        }

        fn install(&self, token_lifetime: i64) -> Value {
            self.install_with_limits(token_lifetime, 80, 1024, 4096)
        }

        fn install_with_limits(
            &self,
            token_lifetime: i64,
            attempts: u64,
            body: u64,
            response: u64,
        ) -> Value {
            let worker = json!({"id": WORKER, "attempts": attempts, "body_bytes": body,
                "response_bytes_per_attempt": response});
            let plan = self.json(
                "worker-plan.json",
                &json!({"version": 2, "run_id": RUN,
                "max_attempts": attempts, "max_body_bytes": body, "max_response_bytes": attempts * response,
                "workers": [worker.clone()]}),
            );
            let plan_hash = format!("{:x}", Sha256::digest(plan));
            self.json(
                &format!("launch-{WORKER}.intent"),
                &json!({
                    "version": 1, "run_id": RUN, "worker_id": WORKER, "plan_sha256": plan_hash
                }),
            );
            self.json(
                &format!("worker-{WORKER}.ticket"),
                &json!({
                    "version": 2, "run_id": RUN, "plan_sha256": plan_hash, "worker": worker
                }),
            );
            let preflight = self.json(&format!("launch-{WORKER}.preflight.json"), &json!({
                "run_id": RUN, "worker_id": WORKER, "plan_sha256": plan_hash, "estimated_total_micro_usd": 1_500_000,
            }));
            let start = (self.started - Duration::minutes(1))
                .format(&Rfc3339)
                .unwrap();
            let end = (self.started + Duration::seconds(token_lifetime))
                .format(&Rfc3339)
                .unwrap();
            let fake_token = format!(
                "sp=rcwdl&sr=c&spr=https&sks=b&skoid={RUN}&sktid={RUN}&sv=2023-11-03&skv=2023-11-03&st={start}&skt={start}&se={end}&ske={end}&sig={}%3D",
                "A".repeat(43)
            );
            self.write("sas", format!("{fake_token}\n").as_bytes());
            let metadata = self.directory.metadata().unwrap();
            let journal = self.directory.join("journal").metadata().unwrap();
            json!({
                "version": 2, "run_id": RUN, "worker_id": WORKER, "plan_sha256": plan_hash,
                "allocation_directory": self.directory, "directory_device": metadata.dev(),
                "directory_inode": metadata.ino(), "journal_directory": self.directory.join("journal"),
                "journal_device": journal.dev(), "journal_inode": journal.ino(),
                "sas_file": self.directory.join("sas"),
                "sas_sha256": format!("{:x}", Sha256::digest(fake_token.as_bytes())),
                "preflight_sha256": format!("{:x}", Sha256::digest(preflight)),
                "expires_unix": self.started.unix_timestamp() + 45,
            })
        }

        fn consume(&self, packet: &Value) -> io::Result<Worker> {
            self.consume_as(packet, false)
        }

        pub(crate) fn consume_as(&self, packet: &Value, layout: bool) -> io::Result<Worker> {
            let bytes = self.json(&format!("grant-{WORKER}.json"), packet);
            Worker::consume(bytes.as_slice(), || self.started, layout)
        }

        pub(crate) fn install_layout(&self) -> Value {
            let mut grant = self.install_with_limits(60, 1024, 10 * 1024 * 1024, 2 * 1024 * 1024);
            let claims = self.directory.join(RUN);
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&claims)
                .unwrap();
            let info = claims.metadata().unwrap();
            let copy = json!({
                "directory": claims, "device": info.dev(), "inode": info.ino(), "max_bytes": 4096,
            });
            let record_name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&record_name)).unwrap())
                    .unwrap();
            record["version"] = json!(3);
            record["copy"] = copy.clone();
            let archive = self.json(&record_name, &record);
            grant["version"] = json!(3);
            grant["copy"] = copy;
            grant["preflight_sha256"] = json!(format!("{:x}", Sha256::digest(archive)));
            grant
        }

        fn unclaimed(&self) {
            assert!(!self.directory.join("claim-serialized").exists());
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.directory).unwrap();
        }
    }

    #[test]
    fn chooses_exact_target_and_caps_once() {
        let fixture = Fixture::new();
        let grant = fixture.install(60);
        let worker = fixture.consume(&grant).unwrap();
        assert_eq!(worker.account, "rockstreamg023ff7f2ae866");
        assert_eq!(worker.container, format!("rockstream-g02-{RUN}"));
        assert_eq!(worker.limits.attempts, 80);
        assert_eq!(worker.limits.body_bytes, 1024);
        assert_eq!(worker.limits.response_bytes_per_attempt, 4096);
        assert!(fixture.directory.join("claim-serialized").is_file());
        assert!(fixture.consume(&grant).is_err());
    }

    #[test]
    fn rejects_each_impossible_suite_allotment_before_claim() {
        for (attempts, body, response) in [(74, 186, 15), (75, 185, 15), (75, 186, 14)] {
            let fixture = Fixture::new();
            let grant = fixture.install_with_limits(60, attempts, body, response);
            assert!(fixture.consume(&grant).is_err());
            fixture.unclaimed();
        }
        let fixture = Fixture::new();
        let grant = fixture.install_with_limits(60, 75, 186, 15);
        assert!(fixture.consume(&grant).is_ok());
    }

    #[test]
    fn layout_requires_the_exact_copy_archive_and_claim_binding() {
        let fixture = Fixture::new();
        let metadata = fixture.install(60);
        assert!(fixture.consume_as(&metadata, true).is_err());
        fixture.unclaimed();

        let grant = fixture.install_layout();
        assert!(fixture.consume(&grant).is_err());
        let mut changed = grant.clone();
        changed["copy"]["max_bytes"] = json!(8192);
        assert!(fixture.consume_as(&changed, true).is_err());
        fixture.unclaimed();
        let worker = fixture.consume_as(&grant, true).unwrap();
        assert_eq!(worker.copy.unwrap().max_bytes, 4096);
        assert!(fixture.consume_as(&grant, true).is_err());
    }

    #[test]
    fn layout_refuses_a_replaced_claim_directory_before_claim() {
        let fixture = Fixture::new();
        let grant = fixture.install_layout();
        let original = fixture.directory.join(RUN);
        std::fs::rename(&original, fixture.directory.join("previous")).unwrap();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(original)
            .unwrap();
        assert!(fixture.consume_as(&grant, true).is_err());
        fixture.unclaimed();
    }

    #[test]
    fn rejects_the_previous_serialized_only_grant() {
        let fixture = Fixture::new();
        let mut grant = fixture.install(60);
        grant["version"] = json!(1);
        assert!(fixture.consume(&grant).is_err());
        fixture.unclaimed();
    }

    #[tokio::test]
    async fn consumed_worker_uses_exact_azure_target_and_cap_in_the_sdk_pipeline() {
        use slatedb::object_store::{
            client::{
                ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
                HttpResponse, HttpService,
            },
            path::Path,
            ObjectStoreExt,
        };
        use std::sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        };

        #[derive(Debug)]
        struct Fake(Arc<AtomicU64>);
        impl HttpConnector for Fake {
            fn connect(&self, _: &ClientOptions) -> slatedb::object_store::Result<HttpClient> {
                Ok(HttpClient::new(Self(self.0.clone())))
            }
        }
        #[async_trait::async_trait]
        impl HttpService for Fake {
            async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
                assert_eq!(request.method(), "GET");
                assert_eq!(request.uri().scheme_str(), Some("https"));
                assert_eq!(
                    request.uri().host(),
                    Some("rockstreamg023ff7f2ae866.blob.core.windows.net")
                );
                assert_eq!(
                    request.uri().path(),
                    format!("/rockstream-g02-{RUN}/rockstream-g02-{RUN}/serialized/owner-a/root")
                );
                assert!(request.uri().query().unwrap().contains("sr=c"));
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(HttpError::new(
                    HttpErrorKind::Unknown,
                    io::Error::other("fixture transport"),
                ))
            }
        }

        let fixture = Fixture::new();
        let worker = fixture.consume(&fixture.install(60)).unwrap();
        let calls = Arc::new(AtomicU64::new(0));
        let metrics = Arc::new(crate::http_metrics::HttpMetrics::default());
        let store = crate::store_from_env(
            metrics.clone(),
            Arc::default(),
            None,
            Some(worker),
            Some(Arc::new(Fake(calls.clone()))),
        )
        .unwrap();
        let key = Path::from("serialized/owner-a/root");
        assert!(store.put(&key, vec![b'x'; 1025].into()).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(store.get(&key).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(metrics.class_snapshot()[0].attempts, 1);
    }

    #[test]
    fn refuses_changed_inputs_without_claiming() {
        let fixture = Fixture::new();
        let good = fixture.install(60);
        for (key, value) in [
            ("run_id", json!(WORKER)),
            ("plan_sha256", json!("0".repeat(64))),
            ("sas_sha256", json!("0".repeat(64))),
            ("preflight_sha256", json!("0".repeat(64))),
            ("directory_inode", json!(0)),
            ("journal_inode", json!(0)),
            ("expires_unix", json!(fixture.started.unix_timestamp())),
            (
                "expires_unix",
                json!(fixture.started.unix_timestamp() + 121),
            ),
            ("journal_directory", json!(fixture.directory)),
            ("unknown", json!(true)),
        ] {
            let mut altered = good.clone();
            altered[key] = value;
            assert!(fixture.consume(&altered).is_err(), "{key}");
            fixture.unclaimed();
        }

        let bytes = fixture.json(&format!("grant-{WORKER}.json"), &good);
        assert!(Worker::consume(&bytes[..bytes.len() - 1], || fixture.started, false).is_err());
        assert!(Worker::consume(
            &b" ".repeat(MAX_CONTROL_BYTES + 1)[..],
            || fixture.started,
            false
        )
        .is_err());

        std::fs::remove_file(
            fixture
                .directory
                .join(format!("launch-{WORKER}.preflight.json")),
        )
        .unwrap();
        assert!(fixture.consume(&good).is_err());
        fixture.unclaimed();

        let grant = fixture.install(44);
        assert!(fixture.consume(&grant).is_err());
        fixture.unclaimed();

        let grant = fixture.install(60);
        let ticket_name = format!("worker-{WORKER}.ticket");
        let mut ticket: Value =
            serde_json::from_slice(&std::fs::read(fixture.directory.join(&ticket_name)).unwrap())
                .unwrap();
        ticket["worker"]["body_bytes"] = json!(1);
        fixture.json(&ticket_name, &ticket);
        assert!(fixture.consume(&grant).is_err());
        fixture.unclaimed();
    }
}
