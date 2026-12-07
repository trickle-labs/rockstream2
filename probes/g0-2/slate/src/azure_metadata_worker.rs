//! Consume the private, one-use handoff from the owner-side Azure admission path.
use crate::{mutation_journal::trusted_directory, sas_auth::SasToken};
use rustix::fs::{openat, Mode, OFlags};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::PathBuf,
};
use time::{Duration, OffsetDateTime};

const MAX_CONTROL_BYTES: usize = 4096;
const MAX_PREFLIGHT_BYTES: usize = 2_000_000 + MAX_CONTROL_BYTES;
pub(crate) const CAPACITY_CONTROL_ATTEMPT_RESERVE: u64 = 224;
const CAPACITY_MIN_ATTEMPTS: u64 = 523 + CAPACITY_CONTROL_ATTEMPT_RESERVE;

#[derive(Deserialize, PartialEq, Eq)]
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
    crash: Option<CrashPlan>,
    synthetic: Option<SyntheticWorkload>,
    synthetic_plan: Option<SyntheticPlan>,
    synthetic_role: Option<SyntheticRole>,
    cold_plan: Option<SyntheticPlan>,
    cold_role: Option<SyntheticRole>,
    cold_copy: Option<ColdCopy>,
    role: Option<CrashRole>,
    proof_sha256: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Workload {
    Metadata,
    MetadataCapacity,
    Layout,
    SyntheticWrite,
    SyntheticDelta,
    SyntheticHistory,
    ColdPrepare,
    ColdPure,
    ColdHybrid,
    CrashPublish,
    CrashRecover,
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum SyntheticWorkload {
    PairedWrite,
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum SyntheticRole {
    Write,
    Delta,
    History,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct SyntheticPlan {
    profile: Option<SyntheticProfile>,
    write: PhaseQuota,
    delta: PhaseQuota,
    history: PhaseQuota,
    write_journal: JournalBinding,
    delta_journal: JournalBinding,
    history_journal: JournalBinding,
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum SyntheticProfile {
    BoundedRetentionV1,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyntheticProof {
    version: u8,
    run_id: String,
    worker_id: String,
    returncode: i32,
    stdout_sha256: String,
    writer_grant_sha256: String,
    journal_sha256: String,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum CrashRole {
    Publish,
    Recover,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct CrashPlan {
    publish: PhaseQuota,
    recover: PhaseQuota,
    publish_journal: JournalBinding,
    recover_journal: JournalBinding,
    point: Option<CrashPoint>,
    recover_copy: Option<CopyGrant>,
    publish_copy: Option<CopyGrant>,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum CrashPoint {
    AfterCas,
    MidApply,
    SyntheticReplay,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum HybridPoint {
    AfterCas,
    MidApply,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrashCase {
    Pure,
    Hybrid(HybridPoint),
    SyntheticReplay,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct PhaseQuota {
    attempts: u64,
    body_bytes: u64,
}

#[derive(Clone, Copy)]
struct CrashQuotaFloor {
    attempts: u64,
    body_bytes: u64,
}

// These are minimum grant-admission budgets, not target or observed attempt
// counts. They are derived from the preserved SlateDB 0.18.1 receipts in
// evidence/g0-2/azure-crash-receipts-2026-12-05.json. The pure publisher
// snapshot includes two attempts without classified outcomes; they are counted
// as dispatched attempts without inferring their result.
const PURE_PUBLISH_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 60,
    body_bytes: 1_330,
};
const PURE_RECOVER_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 156,
    body_bytes: 3_668,
};
const AFTER_CAS_PUBLISH_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 216,
    body_bytes: 3_349,
};
const AFTER_CAS_RECOVER_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 320,
    body_bytes: 14_840,
};
const MID_APPLY_PUBLISH_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 220,
    body_bytes: 3_818,
};
const MID_APPLY_RECOVER_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 332,
    body_bytes: 16_318,
};
const SYNTHETIC_REPLAY_PUBLISH_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 104,
    body_bytes: 1_099,
};
// The version-9 local fake replay exercised 251 recovery requests and 18,090
// request bytes; this admission floor is not Azure qualification evidence.
const SYNTHETIC_REPLAY_RECOVER_FLOOR: CrashQuotaFloor = CrashQuotaFloor {
    attempts: 251,
    body_bytes: 18_090,
};

fn crash_quota_floors(
    version: u8,
    point: Option<CrashPoint>,
) -> Option<(CrashQuotaFloor, CrashQuotaFloor)> {
    match (version, point) {
        (4, None) => Some((PURE_PUBLISH_FLOOR, PURE_RECOVER_FLOOR)),
        (5, Some(CrashPoint::AfterCas)) => Some((AFTER_CAS_PUBLISH_FLOOR, AFTER_CAS_RECOVER_FLOOR)),
        (5, Some(CrashPoint::MidApply)) => Some((MID_APPLY_PUBLISH_FLOOR, MID_APPLY_RECOVER_FLOOR)),
        (9, Some(CrashPoint::SyntheticReplay)) => Some((
            SYNTHETIC_REPLAY_PUBLISH_FLOOR,
            SYNTHETIC_REPLAY_RECOVER_FLOOR,
        )),
        _ => None,
    }
}

fn below_crash_quota_floor(quota: &PhaseQuota, floor: CrashQuotaFloor) -> bool {
    quota.attempts < floor.attempts || quota.body_bytes < floor.body_bytes
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct JournalBinding {
    directory: PathBuf,
    device: u64,
    inode: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CrashProof {
    version: u8,
    run_id: String,
    worker_id: String,
    returncode: i32,
    ready_sha256: String,
    writer_grant_sha256: String,
    journal_sha256: String,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ColdCopy {
    directory: PathBuf,
    device: u64,
    inode: u64,
    write_bytes: u64,
    history_bytes: u64,
    max_bytes: u64,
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
    crash: Option<CrashPlan>,
    synthetic: Option<SyntheticWorkload>,
    synthetic_plan: Option<SyntheticPlan>,
    cold_plan: Option<SyntheticPlan>,
    cold_copy: Option<ColdCopy>,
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
    pub(crate) reserved_control_path: Option<String>,
    pub(crate) synthetic_profile: Option<SyntheticProfile>,
    pub(crate) copy: Option<CopyGrant>,
    pub(crate) crash_case: Option<CrashCase>,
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

impl Workload {
    fn accepts_version(self, version: u8) -> bool {
        matches!(
            (self, version),
            (Self::Metadata, 2)
                | (Self::MetadataCapacity, 2)
                | (Self::Layout, 3)
                | (Self::SyntheticWrite, 6 | 7)
                | (Self::SyntheticDelta | Self::SyntheticHistory, 7)
                | (Self::ColdPrepare | Self::ColdPure | Self::ColdHybrid, 8)
                | (Self::CrashPublish | Self::CrashRecover, 4 | 5 | 9)
        )
    }

    fn role(self) -> Option<CrashRole> {
        match self {
            Self::CrashPublish => Some(CrashRole::Publish),
            Self::CrashRecover => Some(CrashRole::Recover),
            Self::Metadata
            | Self::MetadataCapacity
            | Self::Layout
            | Self::SyntheticWrite
            | Self::SyntheticDelta
            | Self::SyntheticHistory
            | Self::ColdPrepare
            | Self::ColdPure
            | Self::ColdHybrid => None,
        }
    }

    fn synthetic_role(self, version: u8) -> Option<SyntheticRole> {
        match (self, version) {
            (Self::SyntheticWrite, 7) => Some(SyntheticRole::Write),
            (Self::SyntheticDelta, 7) => Some(SyntheticRole::Delta),
            (Self::SyntheticHistory, 7) => Some(SyntheticRole::History),
            _ => None,
        }
    }

    fn cold_role(self) -> Option<SyntheticRole> {
        match self {
            Self::ColdPrepare => Some(SyntheticRole::Write),
            Self::ColdPure => Some(SyntheticRole::Delta),
            Self::ColdHybrid => Some(SyntheticRole::History),
            _ => None,
        }
    }

    fn grant_stem(self) -> &'static str {
        match self {
            Self::CrashRecover => "recovery",
            Self::SyntheticDelta => "synthetic-delta",
            Self::SyntheticHistory => "synthetic-history",
            Self::ColdPure => "cold-delta",
            Self::ColdHybrid => "cold-history",
            _ => "grant",
        }
    }

    fn claim_name(self) -> &'static str {
        match self {
            Self::MetadataCapacity => "claim-metadata-capacity",
            Self::CrashRecover => "claim-crash-recovery",
            Self::SyntheticDelta => "claim-synthetic-delta",
            Self::SyntheticHistory => "claim-synthetic-history",
            Self::ColdPure => "claim-cold-delta",
            Self::ColdHybrid => "claim-cold-history",
            _ => "claim-serialized",
        }
    }
}

impl JournalBinding {
    fn identity(&self) -> (u64, u64) {
        (self.device, self.inode)
    }

    fn open(&self) -> io::Result<File> {
        let directory = trusted_directory(&self.directory)?;
        let info = directory.metadata()?;
        if self.identity() != (info.dev(), info.ino()) {
            return Err(refused());
        }
        Ok(directory)
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn writer_journal(directory: &File, run: &str) -> io::Result<String> {
    let prefix = format!("{run}-");
    let mut file = None;
    for entry in rustix::fs::Dir::read_from(directory)? {
        let entry = entry?;
        let name = entry.file_name().to_str().map_err(|_| refused())?;
        if matches!(name, "." | "..") {
            continue;
        }
        let nonce = name
            .strip_prefix(&prefix)
            .and_then(|name| name.strip_suffix(".jsonl"))
            .ok_or_else(refused)?;
        run_uuid(nonce)?;
        if file.replace(name.to_owned()).is_some() {
            return Err(refused());
        }
    }
    let bytes = read_private(
        directory,
        &file.ok_or_else(refused)?,
        crate::mutation_journal::JOURNAL_BYTES_LIMIT,
    )?;
    Ok(digest(&bytes))
}

fn verify_copy(copy: &CopyGrant, run: &str, excluded: &[(u64, u64)]) -> io::Result<()> {
    let claims = trusted_directory(&copy.directory)?.metadata()?;
    let binding = (copy.device, copy.inode);
    if copy.directory.file_name().and_then(|part| part.to_str()) != Some(run)
        || binding != (claims.dev(), claims.ino())
        || excluded.contains(&binding)
        || !(1..=crate::azure_sync_copy::MAX_SOURCE).contains(&copy.max_bytes)
    {
        return Err(refused());
    }
    Ok(())
}

fn phase_limits(
    directory: &File,
    grant: &Grant,
    crash: &CrashPlan,
    role: CrashRole,
    limits: &mut Limits,
) -> io::Result<()> {
    let writer = crash.publish_journal.open()?;
    let _recovery = crash.recover_journal.open()?;
    let publish_identity = crash.publish_journal.identity();
    let recover_identity = crash.recover_journal.identity();
    let case_floors = crash_quota_floors(grant.version, crash.point);
    if publish_identity == recover_identity
        || [publish_identity, recover_identity]
            .contains(&(grant.directory_device, grant.directory_inode))
        || [&crash.publish, &crash.recover]
            .iter()
            .any(|quota| quota.attempts == 0 || quota.body_bytes == 0)
        || case_floors.is_some_and(|(publish, recover)| {
            below_crash_quota_floor(&crash.publish, publish)
                || below_crash_quota_floor(&crash.recover, recover)
        })
        || crash
            .publish
            .attempts
            .checked_add(crash.recover.attempts)
            .is_none_or(|sum| sum > limits.attempts)
        || crash
            .publish
            .body_bytes
            .checked_add(crash.recover.body_bytes)
            .is_none_or(|sum| sum > limits.body_bytes)
    {
        return Err(refused());
    }
    for copy in [&crash.recover_copy, &crash.publish_copy]
        .into_iter()
        .flatten()
    {
        verify_copy(
            copy,
            &grant.run_id,
            &[
                publish_identity,
                recover_identity,
                (grant.directory_device, grant.directory_inode),
            ],
        )?;
    }
    let (quota, journal) = match role {
        CrashRole::Publish => (&crash.publish, &crash.publish_journal),
        CrashRole::Recover => (&crash.recover, &crash.recover_journal),
    };
    if journal.directory != grant.journal_directory
        || journal.identity() != (grant.journal_device, grant.journal_inode)
    {
        return Err(refused());
    }
    if role == CrashRole::Recover {
        let proof_bytes = read_private(
            directory,
            &format!("crash-proof-{}.json", grant.worker_id),
            MAX_CONTROL_BYTES,
        )?;
        let proof: CrashProof = decode(&proof_bytes)?;
        let original = read_private(
            directory,
            &format!("grant-{}.json", grant.worker_id),
            MAX_CONTROL_BYTES,
        )?;
        let mut publish: Grant = decode(&original)?;
        if grant.proof_sha256.as_ref() != Some(&digest(&proof_bytes))
            || proof.version != 1
            || proof.run_id != grant.run_id
            || proof.worker_id != grant.worker_id
            || proof.returncode != -9
            || proof.ready_sha256 != digest(b"READY\n")
            || proof.writer_grant_sha256 != digest(&original)
            || proof.journal_sha256 != writer_journal(&writer, &grant.run_id)?
            || read_private(directory, "claim-serialized", 16)? != b"publish\n"
            || publish.role != Some(CrashRole::Publish)
            || publish.proof_sha256.is_some()
            || publish.journal_directory != crash.publish_journal.directory
            || (publish.journal_device, publish.journal_inode) != publish_identity
        {
            return Err(refused());
        }
        publish.role = Some(CrashRole::Recover);
        publish.proof_sha256.clone_from(&grant.proof_sha256);
        publish
            .journal_directory
            .clone_from(&grant.journal_directory);
        publish.journal_device = grant.journal_device;
        publish.journal_inode = grant.journal_inode;
        if publish != *grant {
            return Err(refused());
        }
    }
    limits.attempts = quota.attempts;
    limits.body_bytes = quota.body_bytes;
    Ok(())
}

fn validate_synthetic_fields(bytes: &[u8], version: u8, preflight: bool) -> io::Result<()> {
    let fields: serde_json::Value = decode(bytes)?;
    let fields = fields.as_object().ok_or_else(refused)?;
    if let Some(crash) = fields.get("crash").and_then(serde_json::Value::as_object) {
        if crash.contains_key("publish_copy") != (version == 9) {
            return Err(refused());
        }
    }
    if version == 8 {
        if [
            "copy",
            "crash",
            "role",
            "synthetic",
            "synthetic_plan",
            "synthetic_role",
        ]
        .iter()
        .any(|name| fields.contains_key(*name))
            || !fields.contains_key("cold_plan")
            || !fields.contains_key("cold_copy")
            || (fields.contains_key("cold_role") == preflight)
            || fields.contains_key("proof_sha256")
                != matches!(
                    fields.get("cold_role").and_then(serde_json::Value::as_str),
                    Some("delta" | "history")
                )
        {
            return Err(refused());
        }
    } else if ["cold_plan", "cold_copy", "cold_role"]
        .iter()
        .any(|name| fields.contains_key(*name))
    {
        return Err(refused());
    }
    if version == 7 {
        if ["copy", "crash", "role", "synthetic"]
            .iter()
            .any(|name| fields.contains_key(*name))
            || !fields.contains_key("synthetic_plan")
            || (fields.contains_key("synthetic_role") == preflight)
            || fields.contains_key("proof_sha256")
                != matches!(
                    fields
                        .get("synthetic_role")
                        .and_then(serde_json::Value::as_str),
                    Some("delta" | "history")
                )
        {
            return Err(refused());
        }
    } else if fields.contains_key("synthetic_plan") || fields.contains_key("synthetic_role") {
        return Err(refused());
    }
    Ok(())
}

fn synthetic_limits(
    directory: &File,
    grant: &Grant,
    plan: &SyntheticPlan,
    role: SyntheticRole,
    limits: &mut Limits,
    cold: bool,
) -> io::Result<()> {
    let write = plan.write_journal.open()?;
    let delta = plan.delta_journal.open()?;
    let history = plan.history_journal.open()?;
    let identities = [
        plan.write_journal.identity(),
        plan.delta_journal.identity(),
        plan.history_journal.identity(),
    ];
    let quotas = [&plan.write, &plan.delta, &plan.history];
    if identities
        .iter()
        .enumerate()
        .any(|(index, value)| identities[..index].contains(value))
        || identities.contains(&(grant.directory_device, grant.directory_inode))
        // The fixed values bound direct fixture requests and publication bodies.
        || (!cold && (plan.write.attempts < 133
            || plan.write.body_bytes < 1154
            || plan.delta.attempts < 116
            || plan.history.attempts < 5))
        || (cold && (plan.write.attempts < 18
            || plan.write.body_bytes < 980
            || plan.delta.attempts < 1
            || plan.history.attempts < 7))
        || quotas
            .iter()
            .any(|quota| quota.attempts == 0 || quota.body_bytes == 0)
        || quotas
            .iter()
            .try_fold(0_u64, |sum, quota| sum.checked_add(quota.attempts))
            .is_none_or(|sum| sum > limits.attempts)
        || quotas
            .iter()
            .try_fold(0_u64, |sum, quota| sum.checked_add(quota.body_bytes))
            .is_none_or(|sum| sum > limits.body_bytes)
    {
        return Err(refused());
    }
    let (quota, journal, held) = match role {
        SyntheticRole::Write => (&plan.write, &plan.write_journal, &write),
        SyntheticRole::Delta => (&plan.delta, &plan.delta_journal, &delta),
        SyntheticRole::History => (&plan.history, &plan.history_journal, &history),
    };
    if journal.directory != grant.journal_directory
        || journal.identity() != (grant.journal_device, grant.journal_inode)
    {
        return Err(refused());
    }
    for entry in rustix::fs::Dir::read_from(held)? {
        if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
            return Err(refused());
        }
    }
    if cold {
        let copy = grant.cold_copy.as_ref().ok_or_else(refused)?;
        if copy.write_bytes == 0
            || copy.history_bytes == 0
            || copy
                .write_bytes
                .checked_add(copy.history_bytes)
                .is_none_or(|n| n > copy.max_bytes)
            || copy.max_bytes > crate::azure_sync_copy::MAX_SOURCE
        {
            return Err(refused());
        }
        verify_copy(
            &CopyGrant {
                directory: copy.directory.clone(),
                device: copy.device,
                inode: copy.inode,
                max_bytes: copy.max_bytes,
            },
            &grant.run_id,
            &[
                identities[0],
                identities[1],
                identities[2],
                (grant.directory_device, grant.directory_inode),
            ],
        )?;
    }
    if role != SyntheticRole::Write {
        let proof_bytes = read_private(
            directory,
            &format!(
                "{}-proof-{}.json",
                if cold { "cold" } else { "synthetic" },
                grant.worker_id
            ),
            MAX_CONTROL_BYTES,
        )?;
        let proof: SyntheticProof = decode(&proof_bytes)?;
        let original = read_private(
            directory,
            &format!("grant-{}.json", grant.worker_id),
            MAX_CONTROL_BYTES,
        )?;
        let mut writer: Grant = decode(&original)?;
        validate_synthetic_fields(&original, writer.version, false)?;
        if grant.proof_sha256.as_ref() != Some(&digest(&proof_bytes))
            || proof.version != 1
            || proof.run_id != grant.run_id
            || proof.worker_id != grant.worker_id
            || proof.returncode != 0
            || !sha256(&proof.stdout_sha256)
            || proof.writer_grant_sha256 != digest(&original)
            || proof.journal_sha256 != writer_journal(&write, &grant.run_id)?
            || read_private(directory, "claim-serialized", 16)?
                != if cold {
                    b"cold-prepare\n".as_slice()
                } else {
                    b"synthetic-write\n".as_slice()
                }
            || if cold {
                writer.cold_role != Some(SyntheticRole::Write)
            } else {
                writer.synthetic_role != Some(SyntheticRole::Write)
            }
            || writer.proof_sha256.is_some()
            || writer.journal_directory != plan.write_journal.directory
            || (writer.journal_device, writer.journal_inode) != plan.write_journal.identity()
        {
            return Err(refused());
        }
        if cold {
            writer.cold_role = Some(role);
        } else {
            writer.synthetic_role = Some(role);
        }
        // Each reader gets a fresh, bounded handoff deadline after the writer settles.
        writer.expires_unix = grant.expires_unix;
        writer.proof_sha256.clone_from(&grant.proof_sha256);
        writer
            .journal_directory
            .clone_from(&grant.journal_directory);
        writer.journal_device = grant.journal_device;
        writer.journal_inode = grant.journal_inode;
        if writer != *grant {
            return Err(refused());
        }
    }
    limits.attempts = quota.attempts;
    limits.body_bytes = quota.body_bytes;
    Ok(())
}

impl Worker {
    pub(crate) fn consume(
        reader: impl Read,
        now: impl Fn() -> OffsetDateTime,
        workload: Workload,
    ) -> io::Result<Self> {
        Self::consume_inner(reader, now, workload).map_err(|_| refused())
    }

    fn consume_inner(
        reader: impl Read,
        now: impl Fn() -> OffsetDateTime,
        workload: Workload,
    ) -> io::Result<Self> {
        let bytes = bounded(reader, MAX_CONTROL_BYTES)?;
        let grant: Grant = decode(&bytes)?;
        validate_synthetic_fields(&bytes, grant.version, false)?;
        let synthetic_role = workload.synthetic_role(grant.version);
        let max_grant_lifetime_seconds =
            if grant.synthetic_plan.as_ref().and_then(|plan| plan.profile)
                == Some(SyntheticProfile::BoundedRetentionV1)
            {
                150
            } else {
                120
            };
        let cold_role = workload.cold_role();
        run_uuid(&grant.run_id)?;
        let id = run_uuid(&grant.worker_id)?;
        let expires =
            OffsetDateTime::from_unix_timestamp(grant.expires_unix).map_err(|_| refused())?;
        let started = now();
        if !workload.accepts_version(grant.version)
            || grant.copy.is_some() != (workload == Workload::Layout)
            || grant.synthetic
                != (grant.version == 6 && workload == Workload::SyntheticWrite)
                    .then_some(SyntheticWorkload::PairedWrite)
            || grant.synthetic_role != synthetic_role
            || grant.synthetic_plan.is_some() != synthetic_role.is_some()
            || grant.cold_role != cold_role
            || grant.cold_plan.is_some() != cold_role.is_some()
            || grant.cold_copy.is_some() != cold_role.is_some()
            || grant.role != workload.role()
            || grant.crash.is_some() != workload.role().is_some()
            || grant.proof_sha256.is_some()
                != matches!(
                    workload,
                    Workload::CrashRecover
                        | Workload::SyntheticDelta
                        | Workload::SyntheticHistory
                        | Workload::ColdPure
                        | Workload::ColdHybrid
                )
            || !sha256(&grant.plan_sha256)
            || !sha256(&grant.sas_sha256)
            || !sha256(&grant.preflight_sha256)
            || expires <= started
            || expires > started + Duration::seconds(max_grant_lifetime_seconds)
        {
            return Err(refused());
        }

        let crash_case = match (&grant.crash, grant.version) {
            (Some(plan), 4)
                if plan.point.is_none()
                    && plan.recover_copy.is_none()
                    && plan.publish_copy.is_none() =>
            {
                Some(CrashCase::Pure)
            }
            (Some(plan), 5)
                if plan.recover_copy.is_some()
                    && plan.publish_copy.is_none()
                    && matches!(
                        plan.point,
                        Some(CrashPoint::AfterCas | CrashPoint::MidApply)
                    ) =>
            {
                Some(CrashCase::Hybrid(match plan.point {
                    Some(CrashPoint::AfterCas) => HybridPoint::AfterCas,
                    Some(CrashPoint::MidApply) => HybridPoint::MidApply,
                    _ => return Err(refused()),
                }))
            }
            (Some(plan), 9)
                if plan.point == Some(CrashPoint::SyntheticReplay)
                    && plan.publish_copy.is_some()
                    && plan.recover_copy.is_none() =>
            {
                Some(CrashCase::SyntheticReplay)
            }
            (None, 2 | 3 | 6 | 7 | 8) => None,
            _ => return Err(refused()),
        };

        let directory = trusted_directory(&grant.allocation_directory)?;
        let metadata = directory.metadata()?;
        if (metadata.dev(), metadata.ino()) != (grant.directory_device, grant.directory_inode)
            || read_private(
                &directory,
                &format!("{}-{id}.json", workload.grant_stem()),
                MAX_CONTROL_BYTES,
            )? != bytes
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
        let mut limits = ticket.worker;
        let plan = read_private(&directory, "worker-plan.json", 32 * 1024)?;
        let frozen: Plan = decode(&plan)?;
        let (min_attempts, min_body_bytes, min_response_bytes) = match workload {
            // Reserve one control GET per 500 ms across the full 110-second grant.
            Workload::MetadataCapacity => (CAPACITY_MIN_ATTEMPTS, 10_166, 15),
            // W1-G needs 61 direct calls and 1,067 PUT bytes. The two controls
            // add 25 calls and 407 bytes, and the required copy adds a HEAD and
            // bodyless PUT. The cut-4 hybrid root is a 298-byte GET response.
            Workload::Layout => (88, 1_474, 298),
            // The synthetic pair needs 99 direct PUTs and 34 verification GETs.
            Workload::SyntheticWrite | Workload::SyntheticDelta | Workload::SyntheticHistory => {
                (133, 186, 15)
            }
            _ => (75, 186, 15),
        };
        if format!("{:x}", Sha256::digest(&plan)) != grant.plan_sha256
            || frozen.version != 2
            || frozen.run_id != grant.run_id
            || frozen.workers.as_slice() != std::slice::from_ref(&limits)
            || ticket.version != 2
            || ticket.run_id != grant.run_id
            || ticket.plan_sha256 != grant.plan_sha256
            || limits.id != grant.worker_id
            // Minimum possible fixed-suite work. The owner's actual budget also allows retries.
            || limits.attempts < min_attempts
            || limits.body_bytes < min_body_bytes
            || limits.response_bytes_per_attempt < min_response_bytes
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
        validate_synthetic_fields(&preflight_bytes, grant.version, true)?;
        let preflight: Preflight = decode(&preflight_bytes)?;
        if preflight.run_id != grant.run_id
            || preflight.worker_id != grant.worker_id
            || preflight.plan_sha256 != grant.plan_sha256
            || preflight.version != (workload != Workload::Metadata).then_some(grant.version)
            || preflight.copy != grant.copy
            || preflight.crash != grant.crash
            || preflight.synthetic != grant.synthetic
            || preflight.synthetic_plan != grant.synthetic_plan
            || preflight.cold_plan != grant.cold_plan
            || preflight.cold_copy != grant.cold_copy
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
            verify_copy(
                copy,
                &grant.run_id,
                &[
                    (metadata.dev(), metadata.ino()),
                    (journal.dev(), journal.ino()),
                ],
            )?;
        }
        if let (Some(crash), Some(role)) = (&grant.crash, grant.role) {
            phase_limits(&directory, &grant, crash, role, &mut limits)?;
        }
        if let (Some(plan), Some(role)) = (&grant.synthetic_plan, synthetic_role) {
            synthetic_limits(&directory, &grant, plan, role, &mut limits, false)?;
        }
        if let (Some(plan), Some(role)) = (&grant.cold_plan, cold_role) {
            synthetic_limits(&directory, &grant, plan, role, &mut limits, true)?;
        }
        let token = SasToken::from_file(&grant.sas_file, now())?;
        let remaining: std::time::Duration = (expires - now()).try_into().map_err(|_| refused())?;
        if !token.matches_handoff(&grant.sas_sha256, expires)
            || remaining.is_zero()
            || (workload == Workload::ColdPrepare && remaining <= std::time::Duration::from_secs(4))
        {
            return Err(refused());
        }
        let deadline = std::time::Instant::now() + remaining;
        let mut claim = File::from(openat(
            &directory,
            workload.claim_name(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        if workload == Workload::CrashPublish {
            claim.write_all(b"publish\n")?;
        } else if synthetic_role == Some(SyntheticRole::Write) {
            claim.write_all(b"synthetic-write\n")?;
        } else if cold_role == Some(SyntheticRole::Write) {
            claim.write_all(b"cold-prepare\n")?;
        }
        claim.sync_all()?;
        directory.sync_all()?;
        let reserved_control_path = (workload == Workload::MetadataCapacity).then(|| {
            format!(
                "/{}/rockstream-g02-{}/serialized/capacity/control/probe",
                crate::azure_target::CONTAINER,
                grant.run_id,
            )
        });
        Ok(Self {
            run_id: grant.run_id,
            account: crate::azure_target::ACCOUNT.to_owned(),
            container: crate::azure_target::CONTAINER.to_owned(),
            token,
            limits,
            journal_directory: grant.journal_directory,
            expires,
            deadline,
            reserved_control_path,
            synthetic_profile: grant.synthetic_plan.as_ref().and_then(|plan| plan.profile),
            copy: if workload == Workload::CrashRecover {
                grant.crash.and_then(|plan| plan.recover_copy)
            } else if workload == Workload::CrashPublish && grant.version == 9 {
                grant.crash.and_then(|plan| plan.publish_copy)
            } else if matches!(workload, Workload::ColdPrepare | Workload::ColdHybrid) {
                grant.cold_copy.map(|copy| CopyGrant {
                    directory: copy.directory,
                    device: copy.device,
                    inode: copy.inode,
                    max_bytes: if workload == Workload::ColdPrepare {
                        copy.write_bytes
                    } else {
                        copy.history_bytes
                    },
                })
            } else {
                grant.copy
            },
            crash_case,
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

        fn install_metadata_capacity(&self, attempts: u64, body: u64, response: u64) -> Value {
            let mut grant = self.install_with_limits(60, attempts, body, response);
            let name = format!("launch-{WORKER}.preflight.json");
            let mut preflight: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            preflight["version"] = json!(2);
            let bytes = self.json(&name, &preflight);
            grant["preflight_sha256"] = json!(format!("{:x}", Sha256::digest(bytes)));
            grant
        }

        fn consume(&self, packet: &Value) -> io::Result<Worker> {
            self.consume_as(packet, false)
        }

        pub(crate) fn consume_as(&self, packet: &Value, layout: bool) -> io::Result<Worker> {
            let bytes = self.json(&format!("grant-{WORKER}.json"), packet);
            Worker::consume(
                bytes.as_slice(),
                || self.started,
                if layout {
                    Workload::Layout
                } else {
                    Workload::Metadata
                },
            )
        }

        pub(crate) fn install_layout(&self) -> Value {
            self.layout_fixture(1024, 128 * 1024, 64 * 1024, 45)
        }

        pub(crate) fn install_layout_with_attempts(&self, attempts: u64) -> Value {
            self.layout_fixture(attempts, 128 * 1024, 64 * 1024, 75)
        }

        fn layout_fixture(
            &self,
            attempts: u64,
            body: u64,
            response: u64,
            handoff_seconds: i64,
        ) -> Value {
            let mut grant =
                self.install_with_limits(handoff_seconds + 15, attempts, body, response);
            grant["expires_unix"] = json!(self.started.unix_timestamp() + handoff_seconds);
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

        pub(crate) fn install_synthetic(&self) -> Value {
            self.install_synthetic_with_attempts(2048)
        }

        fn install_synthetic_with_attempts(&self, attempts: u64) -> Value {
            let mut grant = self.install_with_limits(60, attempts, 20 * 1024 * 1024, 128 * 1024);
            let record_name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&record_name)).unwrap())
                    .unwrap();
            record["version"] = json!(6);
            record["synthetic"] = json!("paired-write");
            let archive = self.json(&record_name, &record);
            grant["version"] = json!(6);
            grant["synthetic"] = json!("paired-write");
            grant["preflight_sha256"] = json!(format!("{:x}", Sha256::digest(archive)));
            grant
        }

        pub(crate) fn consume_synthetic(&self, packet: &Value) -> io::Result<Worker> {
            let bytes = self.json(&format!("grant-{WORKER}.json"), packet);
            Worker::consume(bytes.as_slice(), || self.started, Workload::SyntheticWrite)
        }

        pub(crate) fn install_synthetic_pair(&self) -> Value {
            let mut grant = self.install_with_limits(200, 3072, 384 * 1024, 64 * 1024);
            let create_journal = |name| {
                let path = self.directory.join(name);
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&path)
                    .unwrap();
                let info = path.metadata().unwrap();
                json!({"directory": path, "device": info.dev(), "inode": info.ino()})
            };
            let write = json!({"attempts": 1024, "body_bytes": 128 * 1024});
            let delta = json!({"attempts": 1024, "body_bytes": 128 * 1024});
            let history = json!({"attempts": 1024, "body_bytes": 128 * 1024});
            let synthetic = json!({
                "write": write, "delta": delta, "history": history,
                "write_journal": {"directory": grant["journal_directory"], "device": grant["journal_device"],
                                  "inode": grant["journal_inode"]},
                "delta_journal": create_journal("delta-journal"),
                "history_journal": create_journal("history-journal"),
            });
            let name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            record["version"] = json!(7);
            record["synthetic_plan"] = synthetic.clone();
            grant["version"] = json!(7);
            grant["expires_unix"] = json!(self.started.unix_timestamp() + 60);
            grant["synthetic_plan"] = synthetic;
            grant["synthetic_role"] = json!("write");
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &record)));
            grant
        }

        fn install_bounded_retention_pair(&self) -> Value {
            let mut grant = self.install_synthetic_pair();
            let name = format!("launch-{WORKER}.preflight.json");
            let mut preflight: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            preflight["synthetic_plan"]["profile"] = json!("bounded-retention-v1");
            grant["synthetic_plan"]["profile"] = json!("bounded-retention-v1");
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &preflight)));
            grant
        }

        pub(crate) fn install_cold(&self) -> Value {
            let mut grant = self.install_synthetic_pair();
            let claims = self.directory.join(RUN);
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&claims)
                .unwrap();
            let info = claims.metadata().unwrap();
            let copy = json!({"directory": claims, "device": info.dev(), "inode": info.ino(),
                              "write_bytes": 500, "history_bytes": 400, "max_bytes": 900});
            let plan = grant
                .as_object_mut()
                .unwrap()
                .remove("synthetic_plan")
                .unwrap();
            grant.as_object_mut().unwrap().remove("synthetic_role");
            grant["version"] = json!(8);
            grant["cold_plan"] = plan;
            grant["cold_copy"] = copy;
            grant["cold_role"] = json!("write");
            let name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            record.as_object_mut().unwrap().remove("synthetic_plan");
            record["version"] = json!(8);
            record["cold_plan"] = grant["cold_plan"].clone();
            record["cold_copy"] = grant["cold_copy"].clone();
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &record)));
            grant
        }

        pub(crate) fn seal_cold(
            &self,
            grant: &Value,
            writer_digest: &str,
            stdout_digest: &str,
        ) -> [Value; 2] {
            let original =
                std::fs::read(self.directory.join(format!("grant-{WORKER}.json"))).unwrap();
            let proof = self.json(
                &format!("cold-proof-{WORKER}.json"),
                &json!({
                    "version":1, "run_id":RUN, "worker_id":WORKER, "returncode":0,
                    "stdout_sha256":stdout_digest, "writer_grant_sha256":digest(&original),
                    "journal_sha256":writer_digest,
                }),
            );
            ["delta", "history"].map(|role| {
                let mut reader = grant.clone();
                reader["cold_role"] = json!(role);
                reader["proof_sha256"] = json!(digest(&proof));
                let journal = &grant["cold_plan"][format!("{role}_journal")];
                reader["journal_directory"] = journal["directory"].clone();
                reader["journal_device"] = journal["device"].clone();
                reader["journal_inode"] = journal["inode"].clone();
                reader
            })
        }

        pub(crate) fn place_synthetic_pair(&self, grant: &Value, workload: Workload) -> Vec<u8> {
            self.json(&format!("{}-{WORKER}.json", workload.grant_stem()), grant)
        }

        pub(crate) fn seal_synthetic_pair(
            &self,
            grant: &Value,
            writer_digest: &str,
            stdout_digest: &str,
        ) -> [Value; 2] {
            let original =
                std::fs::read(self.directory.join(format!("grant-{WORKER}.json"))).unwrap();
            let proof = self.json(&format!("synthetic-proof-{WORKER}.json"), &json!({
                "version": 1, "run_id": RUN, "worker_id": WORKER, "returncode": 0,
                "stdout_sha256": stdout_digest, "writer_grant_sha256": digest(&original), "journal_sha256": writer_digest,
            }));
            ["delta", "history"].map(|role| {
                let mut reader = grant.clone();
                reader["synthetic_role"] = json!(role);
                reader["proof_sha256"] = json!(digest(&proof));
                let journal = &grant["synthetic_plan"][format!("{role}_journal")];
                reader["journal_directory"] = journal["directory"].clone();
                reader["journal_device"] = journal["device"].clone();
                reader["journal_inode"] = journal["inode"].clone();
                reader
            })
        }

        fn install_crash(&self, recover_attempts: u64) -> Value {
            let grant = self.install_with_limits(60, 1024, 1024 * 1024, 64 * 1024);
            self.crash_fixture(512, recover_attempts, 512 * 1024, grant)
        }

        pub(crate) fn install_crash_workload(&self) -> Value {
            let grant = self.install_with_limits(60, 2048, 20 * 1024 * 1024, 2 * 1024 * 1024);
            self.crash_fixture(1024, 1024, 10 * 1024 * 1024, grant)
        }

        pub(crate) fn install_synthetic_crash_workload(&self) -> Value {
            let mut grant = self.install_crash_workload();
            let claims = self.directory.join(RUN);
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&claims)
                .unwrap();
            let info = claims.metadata().unwrap();
            grant["version"] = json!(9);
            grant["crash"]["point"] = json!("synthetic-replay");
            grant["crash"]["publish_copy"] = json!({"directory": claims, "device": info.dev(),
                "inode": info.ino(), "max_bytes": 10 * 1024 * 1024});
            let name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            record["version"] = json!(9);
            record["crash"] = grant["crash"].clone();
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &record)));
            grant
        }

        pub(crate) fn install_hybrid_crash_workload(&self, point: &str) -> Value {
            let grant = self.install_with_limits(60, 1024, 1024 * 1024, 64 * 1024);
            let mut grant = self.crash_fixture(512, 512, 512 * 1024, grant);
            let claims = self.directory.join(RUN);
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&claims)
                .unwrap();
            let info = claims.metadata().unwrap();
            grant["version"] = json!(5);
            grant["crash"]["point"] = json!(point);
            grant["crash"]["recover_copy"] = json!({
                "directory": claims, "device": info.dev(), "inode": info.ino(), "max_bytes": 4 * 1024 * 1024,
            });
            let name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            record["version"] = json!(5);
            record["crash"] = grant["crash"].clone();
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &record)));
            grant
        }

        pub(crate) fn directory(&self) -> &std::path::Path {
            &self.directory
        }

        fn crash_fixture(
            &self,
            publish_attempts: u64,
            recover_attempts: u64,
            body_bytes: u64,
            mut grant: Value,
        ) -> Value {
            let recover_journal = self.directory.join("recovery-journal");
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&recover_journal)
                .unwrap();
            let info = recover_journal.metadata().unwrap();
            let crash = json!({
                "publish": {"attempts": publish_attempts, "body_bytes": body_bytes},
                "recover": {"attempts": recover_attempts, "body_bytes": body_bytes},
                "publish_journal": {
                    "directory": grant["journal_directory"], "device": grant["journal_device"], "inode": grant["journal_inode"],
                },
                "recover_journal": {"directory": recover_journal, "device": info.dev(), "inode": info.ino()},
            });
            let name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            record["version"] = json!(4);
            record["crash"] = crash.clone();
            grant["version"] = json!(4);
            grant["crash"] = crash;
            grant["role"] = json!("publish");
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &record)));
            grant
        }

        fn refresh_crash_preflight(&self, grant: &mut Value) {
            let name = format!("launch-{WORKER}.preflight.json");
            let mut record: Value =
                serde_json::from_slice(&std::fs::read(self.directory.join(&name)).unwrap())
                    .unwrap();
            record["version"] = grant["version"].clone();
            record["crash"] = grant["crash"].clone();
            grant["preflight_sha256"] = json!(digest(&self.json(&name, &record)));
        }

        fn seal_fake_crash(&self, grant: &Value, code: i32) -> Value {
            self.write(JOURNAL, b"independently captured journal\n");
            self.seal_observed_crash(grant, code, &digest(b"independently captured journal\n"))
        }

        pub(crate) fn seal_observed_crash(
            &self,
            grant: &Value,
            code: i32,
            journal_sha256: &str,
        ) -> Value {
            let original =
                std::fs::read(self.directory.join(format!("grant-{WORKER}.json"))).unwrap();
            let proof = self.json(
                &format!("crash-proof-{WORKER}.json"),
                &json!({
                    "version":1, "run_id": RUN, "worker_id": WORKER, "returncode": code,
                    "ready_sha256": digest(b"READY\n"), "writer_grant_sha256": digest(&original),
                    "journal_sha256": journal_sha256,
                }),
            );
            let mut recover = grant.clone();
            recover["role"] = json!("recover");
            recover["proof_sha256"] = json!(digest(&proof));
            let journal = &grant["crash"]["recover_journal"];
            recover["journal_directory"] = journal["directory"].clone();
            recover["journal_device"] = journal["device"].clone();
            recover["journal_inode"] = journal["inode"].clone();
            recover
        }

        pub(crate) fn place_crash(&self, grant: &Value, phase: Workload) -> Vec<u8> {
            let name = if phase == Workload::CrashRecover {
                "recovery"
            } else {
                "grant"
            };
            self.json(&format!("{name}-{WORKER}.json"), grant)
        }

        fn consume_crash(&self, grant: &Value, phase: Workload) -> io::Result<Worker> {
            let bytes = self.place_crash(grant, phase);
            Worker::consume(bytes.as_slice(), || self.started, phase)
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

    const JOURNAL: &str = concat!(
        "journal/3ff7f2ae-8664-414f-b960-cb70c8e470da-",
        "e2ce7768-d4b0-461b-b0f0-8b0db97c6f9c.jsonl"
    );

    fn consume_pair(fixture: &Fixture, grant: &Value, workload: Workload) -> io::Result<Worker> {
        let bytes = fixture.place_synthetic_pair(grant, workload);
        Worker::consume(bytes.as_slice(), || fixture.started, workload)
    }

    #[test]
    fn synthetic_pair_grants_are_role_bound_one_use_and_copy_free() {
        let fixture = Fixture::new();
        let grant = fixture.install_synthetic_pair();
        assert!(consume_pair(&fixture, &grant, Workload::SyntheticDelta).is_err());
        let writer = consume_pair(&fixture, &grant, Workload::SyntheticWrite).unwrap();
        assert_eq!(writer.limits.attempts, 1024);
        assert_eq!(writer.limits.body_bytes, 128 * 1024);
        assert!(writer.copy.is_none());
        assert!(consume_pair(&fixture, &grant, Workload::SyntheticWrite).is_err());
        assert_eq!(
            std::fs::read(fixture.directory.join("claim-serialized")).unwrap(),
            b"synthetic-write\n"
        );
        let writer_bytes = b"verified test journal\n";
        fixture.write(JOURNAL, writer_bytes);
        let [delta, history] = fixture.seal_synthetic_pair(
            &grant,
            &digest(writer_bytes),
            &digest(b"test writer stdout"),
        );
        for (role, other, packet, name) in [
            (
                Workload::SyntheticDelta,
                Workload::SyntheticHistory,
                &delta,
                "delta",
            ),
            (
                Workload::SyntheticHistory,
                Workload::SyntheticDelta,
                &history,
                "history",
            ),
        ] {
            assert!(consume_pair(&fixture, packet, other).is_err());
            let reader = consume_pair(&fixture, packet, role).unwrap();
            assert_eq!(reader.limits.attempts, 1024);
            assert_eq!(
                reader.limits.response_bytes_per_attempt,
                writer.limits.response_bytes_per_attempt
            );
            assert_eq!(reader.expires, writer.expires);
            assert_eq!(
                reader.journal_directory,
                fixture.directory.join(format!("{name}-journal"))
            );
            assert!(reader.copy.is_none());
            assert!(consume_pair(&fixture, packet, role).is_err());
        }
    }

    #[test]
    fn bounded_retention_profile_is_bound_to_each_synthetic_role() {
        let fixture = Fixture::new();
        let grant = fixture.install_bounded_retention_pair();
        let writer = consume_pair(&fixture, &grant, Workload::SyntheticWrite).unwrap();
        assert_eq!(
            writer.synthetic_profile,
            Some(SyntheticProfile::BoundedRetentionV1)
        );
        fixture.write(JOURNAL, b"verified retention writer journal\n");
        let [delta, history] = fixture.seal_synthetic_pair(
            &grant,
            &digest(b"verified retention writer journal\n"),
            &digest(b"retention writer stdout"),
        );
        for (packet, role) in [
            (&delta, Workload::SyntheticDelta),
            (&history, Workload::SyntheticHistory),
        ] {
            let mut fresh_deadline = packet.clone();
            fresh_deadline["expires_unix"] = json!(writer.expires.unix_timestamp() + 15);
            let bytes = fixture.place_synthetic_pair(&fresh_deadline, role);
            let reader = Worker::consume(
                bytes.as_slice(),
                || fixture.started + Duration::seconds(61),
                role,
            )
            .unwrap();
            assert_eq!(
                reader.synthetic_profile,
                Some(SyntheticProfile::BoundedRetentionV1)
            );
            assert_eq!(
                reader.expires.unix_timestamp(),
                writer.expires.unix_timestamp() + 15
            );
        }
    }

    #[test]
    fn synthetic_reader_refuses_changed_proof_journal_or_original_packet_before_claim() {
        let fixture = Fixture::new();
        let grant = fixture.install_synthetic_pair();
        consume_pair(&fixture, &grant, Workload::SyntheticWrite).unwrap();
        let writer_bytes = b"journal as observed";
        fixture.write(JOURNAL, writer_bytes);
        let [delta, _] = fixture.seal_synthetic_pair(&grant, &digest(writer_bytes), "malformed");
        assert!(consume_pair(&fixture, &delta, Workload::SyntheticDelta).is_err());
        let [delta, _] =
            fixture.seal_synthetic_pair(&grant, &digest(writer_bytes), &digest(b"captured stdout"));
        fixture.write(JOURNAL, b"replaced journal");
        assert!(consume_pair(&fixture, &delta, Workload::SyntheticDelta).is_err());
        fixture.write(JOURNAL, writer_bytes);
        let mut changed = grant.clone();
        changed["expires_unix"] = json!(fixture.started.unix_timestamp() + 61);
        fixture.place_synthetic_pair(&changed, Workload::SyntheticWrite);
        assert!(consume_pair(&fixture, &delta, Workload::SyntheticDelta).is_err());
        fixture.place_synthetic_pair(&grant, Workload::SyntheticWrite);
        let mut swapped = delta.clone();
        for field in ["directory", "device", "inode"] {
            swapped[format!("journal_{field}")] =
                grant["synthetic_plan"]["history_journal"][field].clone();
        }
        assert!(consume_pair(&fixture, &swapped, Workload::SyntheticDelta).is_err());
        assert!(!fixture.directory.join("claim-synthetic-delta").exists());
        assert!(consume_pair(&fixture, &delta, Workload::SyntheticDelta).is_ok());
    }

    #[test]
    fn synthetic_pair_refuses_oversized_quota_alias_and_explicit_foreign_capability() {
        let fixture = Fixture::new();
        let original = fixture.install_synthetic_pair();
        let name = format!("launch-{WORKER}.preflight.json");
        let mut archive: Value =
            serde_json::from_slice(&std::fs::read(fixture.directory.join(&name)).unwrap()).unwrap();
        for defect in [
            "low-write",
            "low-write-bytes",
            "low-delta",
            "low-history",
            "too-many",
            "sum-overflow",
            "zero-body",
            "alias",
            "foreign-capability",
        ] {
            let mut grant = original.clone();
            let plan = &mut grant["synthetic_plan"];
            match defect {
                "low-write" => plan["write"]["attempts"] = json!(132),
                "low-write-bytes" => plan["write"]["body_bytes"] = json!(1153),
                "low-delta" => plan["delta"]["attempts"] = json!(115),
                "low-history" => plan["history"]["attempts"] = json!(4),
                "too-many" => plan["delta"]["attempts"] = json!(2049),
                "sum-overflow" => plan["delta"]["attempts"] = json!(u64::MAX),
                "zero-body" => plan["history"]["body_bytes"] = json!(0),
                "alias" => plan["delta_journal"] = plan["history_journal"].clone(),
                "foreign-capability" => grant["copy"] = Value::Null,
                _ => unreachable!(),
            }
            archive["synthetic_plan"] = grant["synthetic_plan"].clone();
            grant["preflight_sha256"] = json!(digest(&fixture.json(&name, &archive)));
            assert!(
                consume_pair(&fixture, &grant, Workload::SyntheticWrite).is_err(),
                "accepted {defect}"
            );
            fixture.unclaimed();
        }
    }

    #[test]
    fn cold_grants_partition_copy_and_require_exact_predecessor() {
        let fixture = Fixture::new();
        let grant = fixture.install_cold();
        let packet = fixture.place_synthetic_pair(&grant, Workload::ColdPrepare);
        assert!(Worker::consume(
            packet.as_slice(),
            || fixture.started,
            Workload::SyntheticWrite
        )
        .is_err());
        let writer =
            Worker::consume(packet.as_slice(), || fixture.started, Workload::ColdPrepare).unwrap();
        assert_eq!(writer.copy.unwrap().max_bytes, 500);
        assert!(
            Worker::consume(packet.as_slice(), || fixture.started, Workload::ColdPrepare).is_err()
        );
        let journal = b"independently captured journal\n";
        fixture.write(JOURNAL, journal);
        let [pure, hybrid] =
            fixture.seal_cold(&grant, &digest(journal), &digest(b"validated cold output"));
        let mut pure_fresh_deadline = pure.clone();
        pure_fresh_deadline["expires_unix"] = json!(writer.expires.unix_timestamp() + 15);
        let pure_bytes = fixture.place_synthetic_pair(&pure_fresh_deadline, Workload::ColdPure);
        assert!(Worker::consume(
            pure_bytes.as_slice(),
            || fixture.started + Duration::seconds(61),
            Workload::ColdHybrid
        )
        .is_err());
        let pure_worker = Worker::consume(
            pure_bytes.as_slice(),
            || fixture.started + Duration::seconds(61),
            Workload::ColdPure,
        )
        .unwrap();
        assert!(pure_worker.copy.is_none());
        assert!(Worker::consume(
            pure_bytes.as_slice(),
            || fixture.started,
            Workload::ColdPure
        )
        .is_err());
        let mut hybrid_fresh_deadline = hybrid.clone();
        hybrid_fresh_deadline["expires_unix"] = json!(writer.expires.unix_timestamp() + 15);
        let hybrid_bytes =
            fixture.place_synthetic_pair(&hybrid_fresh_deadline, Workload::ColdHybrid);
        fixture.write(JOURNAL, b"changed journal");
        assert!(Worker::consume(
            hybrid_bytes.as_slice(),
            || fixture.started,
            Workload::ColdHybrid
        )
        .is_err());
        fixture.write(JOURNAL, journal);
        let hybrid_worker = Worker::consume(
            hybrid_bytes.as_slice(),
            || fixture.started + Duration::seconds(61),
            Workload::ColdHybrid,
        )
        .unwrap();
        assert_eq!(hybrid_worker.copy.unwrap().max_bytes, 400);
        assert!(Worker::consume(
            hybrid_bytes.as_slice(),
            || fixture.started,
            Workload::ColdHybrid
        )
        .is_err());
    }

    #[test]
    fn cold_rejects_changed_or_unbounded_capability_before_claim() {
        let fixture = Fixture::new();
        let original = fixture.install_cold();
        let archive_name = format!("launch-{WORKER}.preflight.json");
        let mut archive: Value =
            serde_json::from_slice(&std::fs::read(fixture.directory.join(&archive_name)).unwrap())
                .unwrap();
        for defect in [
            "missing",
            "zero",
            "overflow",
            "sum",
            "replaced",
            "synthetic",
            "low-prepare-attempts",
            "low-prepare-bytes",
            "low-pure-attempts",
            "low-hybrid-attempts",
        ] {
            let mut grant = original.clone();
            match defect {
                "missing" => {
                    grant.as_object_mut().unwrap().remove("cold_copy");
                }
                "zero" => grant["cold_copy"]["write_bytes"] = json!(0),
                "overflow" => grant["cold_copy"]["write_bytes"] = json!(u64::MAX),
                "sum" => grant["cold_copy"]["max_bytes"] = json!(899),
                "replaced" => grant["cold_copy"]["inode"] = json!(0),
                "synthetic" => grant["synthetic"] = Value::Null,
                "low-prepare-attempts" => grant["cold_plan"]["write"]["attempts"] = json!(17),
                "low-prepare-bytes" => grant["cold_plan"]["write"]["body_bytes"] = json!(979),
                "low-pure-attempts" => grant["cold_plan"]["delta"]["attempts"] = json!(0),
                "low-hybrid-attempts" => grant["cold_plan"]["history"]["attempts"] = json!(6),
                _ => unreachable!(),
            }
            archive["cold_copy"] = grant.get("cold_copy").cloned().unwrap_or(Value::Null);
            archive["cold_plan"] = grant["cold_plan"].clone();
            grant["preflight_sha256"] = json!(digest(&fixture.json(&archive_name, &archive)));
            let packet = fixture.place_synthetic_pair(&grant, Workload::ColdPrepare);
            assert!(
                Worker::consume(packet.as_slice(), || fixture.started, Workload::ColdPrepare)
                    .is_err(),
                "accepted {defect}"
            );
            fixture.unclaimed();
        }
    }

    #[test]
    fn cold_preparation_requires_more_than_four_seconds_before_claim() {
        let fixture = Fixture::new();
        let grant = fixture.install_cold();
        let packet = fixture.place_synthetic_pair(&grant, Workload::ColdPrepare);
        assert!(Worker::consume(
            packet.as_slice(),
            || fixture.started + Duration::seconds(56),
            Workload::ColdPrepare
        )
        .is_err());
        fixture.unclaimed();
        assert!(Worker::consume(
            packet.as_slice(),
            || fixture.started + Duration::seconds(55),
            Workload::ColdPrepare
        )
        .is_ok());
    }

    #[test]
    fn crash_grant_includes_only_the_frozen_quota_for_each_one_use_phase() {
        let fixture = Fixture::new();
        let grant = fixture.install_crash(512);
        let worker = fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .unwrap();
        assert_eq!(worker.limits.attempts, 512);
        assert_eq!(worker.limits.body_bytes, 512 * 1024);
        assert!(fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .is_err());
        let recover = fixture.seal_fake_crash(&grant, -9);
        let worker = fixture
            .consume_crash(&recover, Workload::CrashRecover)
            .unwrap();
        assert_eq!(worker.limits.attempts, 512);
        assert_eq!(worker.limits.body_bytes, 512 * 1024);
        assert!(fixture
            .consume_crash(&recover, Workload::CrashRecover)
            .is_err());
    }

    #[test]
    fn pure_crash_grants_reject_each_phase_quota_below_its_case_floor() {
        for (phase, field, floor) in [
            ("publish", "attempts", PURE_PUBLISH_FLOOR.attempts),
            ("publish", "body_bytes", PURE_PUBLISH_FLOOR.body_bytes),
            ("recover", "attempts", PURE_RECOVER_FLOOR.attempts),
            ("recover", "body_bytes", PURE_RECOVER_FLOOR.body_bytes),
        ] {
            let fixture = Fixture::new();
            let mut grant = fixture.install_crash(512);
            grant["crash"][phase][field] = json!(floor - 1);
            fixture.refresh_crash_preflight(&mut grant);
            assert!(
                fixture
                    .consume_crash(&grant, Workload::CrashPublish)
                    .is_err(),
                "accepted pure {phase} {field} below {floor}"
            );
            fixture.unclaimed();
        }
    }

    #[test]
    fn hybrid_crash_grants_reject_each_phase_quota_below_case_floors() {
        for (point, publish_floor, recover_floor) in [
            (
                "after-cas",
                AFTER_CAS_PUBLISH_FLOOR,
                AFTER_CAS_RECOVER_FLOOR,
            ),
            (
                "mid-apply",
                MID_APPLY_PUBLISH_FLOOR,
                MID_APPLY_RECOVER_FLOOR,
            ),
        ] {
            for (phase, floor) in [("publish", publish_floor), ("recover", recover_floor)] {
                for (field, minimum) in [
                    ("attempts", floor.attempts),
                    ("body_bytes", floor.body_bytes),
                ] {
                    let fixture = Fixture::new();
                    let mut grant = fixture.install_hybrid_crash_workload(point);
                    grant["crash"][phase][field] = json!(minimum - 1);
                    fixture.refresh_crash_preflight(&mut grant);
                    assert!(
                        fixture
                            .consume_crash(&grant, Workload::CrashPublish)
                            .is_err(),
                        "accepted hybrid {point} {phase} {field} below {minimum}"
                    );
                    fixture.unclaimed();
                }
            }
        }
    }

    #[test]
    fn crash_grants_accept_phase_quotas_at_each_case_floor() {
        let pure = Fixture::new();
        let mut grant = pure.install_crash(512);
        grant["crash"]["publish"]["attempts"] = json!(PURE_PUBLISH_FLOOR.attempts);
        grant["crash"]["publish"]["body_bytes"] = json!(PURE_PUBLISH_FLOOR.body_bytes);
        grant["crash"]["recover"]["attempts"] = json!(PURE_RECOVER_FLOOR.attempts);
        grant["crash"]["recover"]["body_bytes"] = json!(PURE_RECOVER_FLOOR.body_bytes);
        pure.refresh_crash_preflight(&mut grant);
        assert!(pure.consume_crash(&grant, Workload::CrashPublish).is_ok());

        for (point, publish_floor, recover_floor) in [
            (
                "after-cas",
                AFTER_CAS_PUBLISH_FLOOR,
                AFTER_CAS_RECOVER_FLOOR,
            ),
            (
                "mid-apply",
                MID_APPLY_PUBLISH_FLOOR,
                MID_APPLY_RECOVER_FLOOR,
            ),
        ] {
            let fixture = Fixture::new();
            let mut grant = fixture.install_hybrid_crash_workload(point);
            grant["crash"]["publish"]["attempts"] = json!(publish_floor.attempts);
            grant["crash"]["publish"]["body_bytes"] = json!(publish_floor.body_bytes);
            grant["crash"]["recover"]["attempts"] = json!(recover_floor.attempts);
            grant["crash"]["recover"]["body_bytes"] = json!(recover_floor.body_bytes);
            fixture.refresh_crash_preflight(&mut grant);
            assert!(
                fixture
                    .consume_crash(&grant, Workload::CrashPublish)
                    .is_ok(),
                "rejected hybrid {point} quotas exactly at the case floors"
            );
        }
    }

    #[test]
    fn crash_grant_rejects_overallocation_or_recovery_without_exact_predecessor() {
        let fixture = Fixture::new();
        let oversized = fixture.install_crash(513);
        assert!(fixture
            .consume_crash(&oversized, Workload::CrashPublish)
            .is_err());
        fixture.unclaimed();

        let fixture = Fixture::new();
        let grant = fixture.install_crash(512);
        assert!(fixture
            .consume_crash(&grant, Workload::CrashRecover)
            .is_err());
        fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .unwrap();
        let wrong_signal = fixture.seal_fake_crash(&grant, 0);
        assert!(fixture
            .consume_crash(&wrong_signal, Workload::CrashRecover)
            .is_err());
        let recover = fixture.seal_fake_crash(&grant, -9);
        let mut later = recover.clone();
        later["expires_unix"] = json!(fixture.started.unix_timestamp() + 50);
        assert!(fixture
            .consume_crash(&later, Workload::CrashRecover)
            .is_err());
        fixture.write(JOURNAL, b"changed after sealing");
        assert!(fixture
            .consume_crash(&recover, Workload::CrashRecover)
            .is_err());
        assert!(!fixture.directory.join("claim-crash-recovery").exists());
    }

    #[test]
    fn crash_phase_accounting_rejects_overflowing_totals() {
        for field in ["attempts", "body_bytes"] {
            let fixture = Fixture::new();
            let mut grant = fixture.install_crash(512);
            grant["crash"]["publish"][field] = json!(u64::MAX);
            fixture.refresh_crash_preflight(&mut grant);
            assert!(
                fixture
                    .consume_crash(&grant, Workload::CrashPublish)
                    .is_err(),
                "accepted overflowing crash phase {field} total"
            );
            fixture.unclaimed();
        }
    }

    #[test]
    fn synthetic_replay_copy_is_publisher_only_and_proof_bound() {
        let fixture = Fixture::new();
        let grant = fixture.install_synthetic_crash_workload();
        let writer = fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .unwrap();
        assert!(writer.crash_case == Some(CrashCase::SyntheticReplay));
        assert_eq!(writer.copy.unwrap().max_bytes, 10 * 1024 * 1024);
        assert!(fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .is_err());
        let recovery = fixture.seal_fake_crash(&grant, -9);
        let mut changed = recovery.clone();
        changed["crash"]["publish_copy"]["max_bytes"] = json!(7);
        assert!(fixture
            .consume_crash(&changed, Workload::CrashRecover)
            .is_err());
        let worker = fixture
            .consume_crash(&recovery, Workload::CrashRecover)
            .unwrap();
        assert!(worker.copy.is_none());
        assert!(worker.crash_case == Some(CrashCase::SyntheticReplay));
        assert!(fixture
            .consume_crash(&recovery, Workload::CrashRecover)
            .is_err());
    }

    #[test]
    fn synthetic_replay_rejects_foreign_or_changed_copy_capabilities() {
        let fixture = Fixture::new();
        let original = fixture.install_synthetic_crash_workload();
        let name = format!("launch-{WORKER}.preflight.json");
        let mut record: Value =
            serde_json::from_slice(&std::fs::read(fixture.directory.join(&name)).unwrap()).unwrap();
        for defect in [
            "missing",
            "zero",
            "too-large",
            "inode",
            "wrong-point",
            "hybrid-copy",
            "old-version",
            "publish-attempts",
            "publish-body",
            "recover-attempts",
        ] {
            let mut grant = original.clone();
            match defect {
                "missing" => {
                    grant["crash"]
                        .as_object_mut()
                        .unwrap()
                        .remove("publish_copy");
                }
                "zero" => grant["crash"]["publish_copy"]["max_bytes"] = json!(0),
                "too-large" => {
                    grant["crash"]["publish_copy"]["max_bytes"] = json!(256 * 1024 * 1024 + 1)
                }
                "inode" => grant["crash"]["publish_copy"]["inode"] = json!(0),
                "wrong-point" => grant["crash"]["point"] = json!("after-cas"),
                "hybrid-copy" => {
                    grant["crash"]["recover_copy"] = grant["crash"]["publish_copy"].clone()
                }
                "old-version" => grant["version"] = json!(5),
                "publish-attempts" => grant["crash"]["publish"]["attempts"] = json!(103),
                "publish-body" => grant["crash"]["publish"]["body_bytes"] = json!(1098),
                "recover-attempts" => grant["crash"]["recover"]["attempts"] = json!(12),
                _ => unreachable!(),
            }
            record["version"] = grant["version"].clone();
            record["crash"] = grant["crash"].clone();
            grant["preflight_sha256"] = json!(digest(&fixture.json(&name, &record)));
            assert!(
                fixture
                    .consume_crash(&grant, Workload::CrashPublish)
                    .is_err(),
                "accepted {defect}"
            );
            fixture.unclaimed();
        }
    }

    #[test]
    fn synthetic_replay_rejects_each_phase_quota_below_case_floor() {
        for (phase, floor) in [
            ("publish", SYNTHETIC_REPLAY_PUBLISH_FLOOR),
            ("recover", SYNTHETIC_REPLAY_RECOVER_FLOOR),
        ] {
            for (field, minimum) in [
                ("attempts", floor.attempts),
                ("body_bytes", floor.body_bytes),
            ] {
                let fixture = Fixture::new();
                let mut grant = fixture.install_synthetic_crash_workload();
                grant["crash"][phase][field] = json!(minimum - 1);
                fixture.refresh_crash_preflight(&mut grant);
                assert!(
                    fixture
                        .consume_crash(&grant, Workload::CrashPublish)
                        .is_err(),
                    "accepted synthetic replay {phase} {field} below {minimum}"
                );
                fixture.unclaimed();
            }
        }
    }

    #[test]
    fn synthetic_replay_accepts_exact_minimum_phase_limits() {
        let fixture = Fixture::new();
        let mut grant = fixture.install_synthetic_crash_workload();
        for (phase, floor) in [
            ("publish", SYNTHETIC_REPLAY_PUBLISH_FLOOR),
            ("recover", SYNTHETIC_REPLAY_RECOVER_FLOOR),
        ] {
            grant["crash"][phase]["attempts"] = json!(floor.attempts);
            grant["crash"][phase]["body_bytes"] = json!(floor.body_bytes);
        }
        fixture.refresh_crash_preflight(&mut grant);
        fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .unwrap();
    }

    #[test]
    fn hybrid_copy_is_granted_to_recovery_only_and_bound_to_the_case_and_inode() {
        let fixture = Fixture::new();
        let grant = fixture.install_hybrid_crash_workload("mid-apply");
        let mut changed = grant.clone();
        changed["crash"]["point"] = json!("after-cas");
        assert!(fixture
            .consume_crash(&changed, Workload::CrashPublish)
            .is_err());
        let mut downgraded = grant.clone();
        downgraded["version"] = json!(4);
        assert!(fixture
            .consume_crash(&downgraded, Workload::CrashPublish)
            .is_err());
        let writer = fixture
            .consume_crash(&grant, Workload::CrashPublish)
            .unwrap();
        assert!(writer.crash_case == Some(CrashCase::Hybrid(HybridPoint::MidApply)));
        assert!(writer.copy.is_none());
        let recovery = fixture.seal_fake_crash(&grant, -9);
        let claims = fixture.directory.join(RUN);
        let renamed = fixture.directory.join("original");
        std::fs::rename(&claims, &renamed).unwrap();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&claims)
            .unwrap();
        assert!(fixture
            .consume_crash(&recovery, Workload::CrashRecover)
            .is_err());
        assert!(!fixture.directory.join("claim-crash-recovery").exists());
        std::fs::remove_dir(&claims).unwrap();
        std::fs::rename(renamed, claims).unwrap();
        let worker = fixture
            .consume_crash(&recovery, Workload::CrashRecover)
            .unwrap();
        assert!(worker.crash_case == writer.crash_case);
        assert_eq!(worker.copy.unwrap().max_bytes, 4 * 1024 * 1024);
    }

    #[test]
    fn chooses_exact_target_and_caps_once() {
        let fixture = Fixture::new();
        let grant = fixture.install(60);
        let worker = fixture.consume(&grant).unwrap();
        assert_eq!(worker.account, crate::azure_target::ACCOUNT);
        assert_eq!(worker.container, crate::azure_target::CONTAINER);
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
    fn layout_rejects_each_impossible_allotment_before_claim() {
        for (attempts, body, response) in [(87, 1_474, 298), (88, 1_473, 298), (88, 1_474, 297)] {
            let fixture = Fixture::new();
            let grant = fixture.layout_fixture(attempts, body, response, 45);
            assert!(fixture.consume_as(&grant, true).is_err());
            fixture.unclaimed();
        }

        let fixture = Fixture::new();
        let grant = fixture.layout_fixture(88, 1_474, 298, 45);
        let worker = fixture.consume_as(&grant, true).unwrap();
        assert_eq!(worker.limits.attempts, 88);
        assert_eq!(worker.limits.body_bytes, 1_474);
        assert_eq!(worker.limits.response_bytes_per_attempt, 298);
        assert!(fixture.directory.join("claim-serialized").is_file());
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
    fn synthetic_requires_exact_workload_and_preflight_and_is_one_use() {
        let fixture = Fixture::new();
        let metadata = fixture.install(60);
        assert!(fixture.consume_synthetic(&metadata).is_err());
        let too_small = fixture.install_synthetic_with_attempts(132);
        assert!(fixture.consume_synthetic(&too_small).is_err());
        fixture.unclaimed();
        let grant = fixture.install_synthetic();
        assert!(fixture.consume(&grant).is_err());
        for (key, value) in [
            ("synthetic", json!("paired-read")),
            ("crash", json!({})),
            ("copy", json!({})),
            ("preflight_sha256", metadata["preflight_sha256"].clone()),
        ] {
            let mut altered = grant.clone();
            altered[key] = value;
            assert!(fixture.consume_synthetic(&altered).is_err());
            fixture.unclaimed();
        }
        let worker = fixture.consume_synthetic(&grant).unwrap();
        assert!(worker.copy.is_none() && worker.crash_case.is_none());
        assert!(fixture.consume_synthetic(&grant).is_err());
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
                    Some("grovetest3.blob.core.windows.net")
                );
                assert_eq!(
                    request.uri().path(),
                    format!(
                        "/{}/rockstream-g02-{RUN}/serialized/owner-a/root",
                        crate::azure_target::CONTAINER
                    )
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
        assert!(Worker::consume(
            &bytes[..bytes.len() - 1],
            || fixture.started,
            Workload::Metadata
        )
        .is_err());
        assert!(Worker::consume(
            &b" ".repeat(MAX_CONTROL_BYTES + 1)[..],
            || fixture.started,
            Workload::Metadata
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

    #[test]
    fn accepts_bounded_retention_grant_expiring_at_150_seconds() {
        let fixture = Fixture::new();
        let mut grant = fixture.install_bounded_retention_pair();
        grant["expires_unix"] = json!(fixture.started.unix_timestamp() + 150);
        assert!(fixture.consume_synthetic(&grant).is_ok());
    }

    #[test]
    fn rejects_bounded_retention_grant_expiring_at_151_seconds() {
        let fixture = Fixture::new();
        let mut grant = fixture.install_bounded_retention_pair();
        grant["expires_unix"] = json!(fixture.started.unix_timestamp() + 151);
        assert!(fixture.consume_synthetic(&grant).is_err());
        fixture.unclaimed();
    }

    #[test]
    fn metadata_capacity_worker_requires_its_bounded_comparison_quota() {
        assert_eq!(CAPACITY_CONTROL_ATTEMPT_RESERVE, 224);
        assert_eq!(CAPACITY_MIN_ATTEMPTS, 747);
        for (attempts, body) in [(746, 10_166), (747, 10_165)] {
            let fixture = Fixture::new();
            let grant = fixture.install_metadata_capacity(attempts, body, 64 * 1024);
            let bytes = fixture.json(&format!("grant-{WORKER}.json"), &grant);
            assert!(Worker::consume(
                bytes.as_slice(),
                || fixture.started,
                Workload::MetadataCapacity
            )
            .is_err());
            assert!(!fixture.directory.join("claim-metadata-capacity").exists());
        }

        let fixture = Fixture::new();
        let grant = fixture.install_metadata_capacity(747, 10_166, 64 * 1024);
        let bytes = fixture.json(&format!("grant-{WORKER}.json"), &grant);
        let worker = Worker::consume(
            bytes.as_slice(),
            || fixture.started,
            Workload::MetadataCapacity,
        )
        .unwrap();
        assert_eq!(worker.limits.attempts, 747);
        assert_eq!(worker.limits.body_bytes, 10_166);
        assert_eq!(
            worker.reserved_control_path.as_deref(),
            Some("/rockstream-g2-qualification/rockstream-g02-3ff7f2ae-8664-414f-b960-cb70c8e470da/serialized/capacity/control/probe")
        );
        assert!(fixture.directory.join("claim-metadata-capacity").is_file());
    }
}
