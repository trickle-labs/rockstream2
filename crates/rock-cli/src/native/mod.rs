//! MS-105. Only this loop may select reads, advance state or reply to PostgreSQL.
//! Reuses the bounded CLI and CDC transitions of #685 at f436254e.
mod cdc;
mod counters;
mod db;
mod direct;
mod identity;
mod online;
#[cfg(test)]
mod overlap_tests;
mod recovery_budget;
mod recovery_dispatch;
mod recovery_drain;
mod recovery_tail;
#[cfg(feature = "test-retry-notifications")]
mod retry_notifications;
mod state;
mod subscription;
mod supervision;
mod view;

use subscription::delivery_key;

use cdc::Source;
use db::{Authority, BatchKind};
use rock_engine::{JoinCountEngine, Limits};
use serde_json::{Value, json};
use state::{Engine, Request, State};
use std::{
    env,
    error::Error,
    io::{self, BufRead, Read, Write},
    net::TcpListener,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, String>;
type Outcome<T> = std::result::Result<T, Box<dyn Error>>;
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum Row {
    C(i64, String),
    O(i64, i64, i64),
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Change {
    old: Option<Row>,
    new: Option<Row>,
    // Only the receipt needs the unused nullable column from live v2 orders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<(Option<String>, Option<String>)>,
}
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
struct SourceEnd(u64);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Tx {
    xid: u32,
    lsn: SourceEnd,
    bytes: usize,
    changes: Vec<Change>,
}

// Keep kernel admission identical after handoff and cold restore.
// Two kernels leave half the row and byte budget for both sets of maps.
const MS110_LIMITS: Limits = Limits {
    state_rows: 512,
    output_rows: 256,
    bytes: 8 << 20,
    work: 40_000_000,
    ..LIMITS
};

const DELIVERY_LIMITS: Limits = Limits {
    state_rows: 256,
    output_rows: 64,
    ..MS110_LIMITS
};

const MS147_LIMITS: Limits = Limits {
    input_rows: 1_024,
    state_rows: 1_184,
    output_rows: 64,
    bytes: 8 << 20,
    work: 1_500_000_000,
};

const MS147_AGGREGATE_LIMITS: Limits = Limits {
    input_rows: 1_024,
    state_rows: 7_392,
    output_rows: 1_024,
    bytes: 32 << 20,
    work: 4_000_000_000,
};

const MS147_RECOVERY_WORK: usize = 2_000_000_000;

const LIMITS: Limits = Limits {
    input_rows: state::MAX_ROWS,
    state_rows: 2048,
    output_rows: 1024,
    bytes: 32 * 1024 * 1024,
    work: 100_000_000,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NativeFormat {
    Legacy,
    Ms146,
    Ms147,
}

impl NativeFormat {
    pub(super) fn keyed(self) -> bool {
        matches!(self, Self::Ms146 | Self::Ms147)
    }

    pub(super) fn online_source_rows(self) -> usize {
        match self {
            Self::Ms147 => state::MS147_SOURCE_ROWS,
            Self::Legacy | Self::Ms146 => state::lifecycle::ROWS,
        }
    }

    pub(super) fn max_state_rows(self, online: bool) -> usize {
        match self {
            Self::Ms147 => state::MS147_SOURCE_ROWS,
            Self::Ms146 => state::lifecycle::ROWS,
            Self::Legacy if online => state::lifecycle::ROWS,
            Self::Legacy => state::MAX_ROWS,
        }
    }

    pub(super) fn max_batch_rows(self) -> usize {
        match self {
            Self::Ms147 => recovery_tail::MS147_MAX_BATCH_ROWS,
            Self::Legacy | Self::Ms146 => recovery_tail::MAX_BATCH_ROWS,
        }
    }

    pub(super) fn max_capture_rows(self) -> usize {
        match self {
            Self::Ms147 => recovery_tail::MS147_MAX_CAPTURE_ROWS,
            Self::Legacy | Self::Ms146 => recovery_tail::MAX_BATCH_ROWS - 1,
        }
    }
}

fn aggregate_limits(format: NativeFormat) -> Limits {
    if format == NativeFormat::Ms147 {
        MS147_AGGREGATE_LIMITS
    } else {
        LIMITS
    }
}

fn construct_after_seed<T>(
    counters: &mut counters::Counters,
    init_work: usize,
    construct: impl FnOnce() -> Outcome<T>,
) -> Outcome<T> {
    counters.seed_work(init_work)?;
    construct()
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
fn hit(site: &str) -> Result<()> {
    let fault = env::var("ROCKSTREAM_NATIVE_FAULT").unwrap_or_default();
    if fault == site
        || (site == "after" && matches!(fault.as_str(), "handoff-after" | "ms148-source-crash"))
    {
        eprintln!("HIT {site}");
        thread::sleep(Duration::from_secs(20));
        return Err("test gate timed out".into());
    }
    Ok(())
}

fn command(input: &mut impl BufRead) -> Result<String> {
    let mut line = String::new();
    input
        .take(if direct::enabled() {
            direct::INPUT_LIMIT as u64
        } else if subscription::enabled() {
            2048
        } else {
            64
        })
        .read_line(&mut line)
        .map_err(|_| "input")?;
    if !line.ends_with('\n') {
        return Err("input closed or command too long".into());
    }
    Ok(line.trim().to_owned())
}

enum Pin {
    None,
    Held(Instant, Vec<Value>),
    Expired,
}

const MAX_PIN_BYTES: usize = 2 * 1024 * 1024;

fn snapshot_fits(values: &[Value]) -> bool {
    values
        .iter()
        .try_fold(0usize, |n, value| {
            let size = serde_json::to_vec(value).ok()?.len();
            n.checked_add(size).filter(|&bytes| bytes <= MAX_PIN_BYTES)
        })
        .is_some()
}

impl Pin {
    fn after_publication(&mut self, state: &State, r3_failed: bool) {
        self.expire(state.failed == Some(state.cut) || (!r3_failed && state.r3_failed()));
    }

    fn expire(&mut self, force: bool) {
        if matches!(self, Pin::Held(start, ..) if force || start.elapsed() >= Duration::from_secs(2))
        {
            *self = Self::Expired;
        }
    }

    fn read(&mut self, state: &State, cmd: &str) -> Value {
        self.expire(false);
        if cmd == "end" {
            let expired = matches!(self, Self::Expired);
            *self = Self::None;
            return if expired {
                json!({"error":"expired"})
            } else {
                json!({"ok":true})
            };
        }
        match self {
            Self::Expired => json!({"error":"expired"}),
            Self::None if cmd == "begin" => {
                // Copy the bounded group results. No native
                // iterator or object reference lives across collection.
                let mut values: Vec<_> = ["sales", "orders stale", "r2", "r3 stale", "r4", "r5"]
                    .iter()
                    .map(|cmd| state.read(cmd))
                    .collect();
                if state.online() {
                    values.push(state.read("view"));
                }
                if !snapshot_fits(&values) {
                    return json!({"error":"snapshot capacity"});
                }
                *self = Self::Held(Instant::now(), values);
                json!({"ok":true})
            }
            Self::None => state.read(cmd),
            Self::Held(_, values) => match cmd {
                "sales" => values[0].clone(),
                "orders" if state.failed.is_some() => json!({"error":"quarantined"}),
                "orders" | "orders stale" => values[1].clone(),
                "r2" => values[2].clone(),
                "r3" if state.r3_failed() => json!({"error":"quarantined"}),
                "r3" | "r3 stale" => values[3].clone(),
                "r4" => values[4].clone(),
                "r5" => values[5].clone(),
                "view" if state.online() => values[6].clone(),
                "begin" => json!({"error":"already pinned"}),
                _ => json!({"error":"unsupported command"}),
            },
        }
    }
}

fn measured_read(
    reader: &mut Pin,
    state: &State,
    cmd: &str,
    counters: &mut counters::Counters,
) -> Outcome<Value> {
    reader.expire(false);
    let held = matches!(reader, Pin::Held(..));
    let value = reader.read(state, cmd);
    let rows = |v: &Value| {
        v.get("rows").map_or(0, |rows| match rows {
            Value::Array(a) => a.len(),
            Value::Object(m) => m.len(),
            _ => 0,
        })
    };
    let visits = if cmd == "begin" && !held {
        match reader {
            Pin::Held(_, values) => values.iter().try_fold(0usize, |n, v| {
                n.checked_add(rows(v)).ok_or("counter overflow")
            })?,
            _ => 0,
        }
    } else if !held {
        rows(&value)
    } else {
        0
    };
    let copied = if cmd == "begin" && !held {
        visits
    } else {
        rows(&value)
    };
    counters.read(visits, copied)?;
    Ok(value)
}

// The line reader also needs space for the final newline.
fn overlap_reply_size(bytes: usize, value: &Value) -> Outcome<Option<usize>> {
    let size = serde_json::to_vec(value)?.len();
    Ok(bytes.checked_add(size).filter(|&total| total < 65536))
}

// MS-106 only. Run the same logical reads and charge the same copies as
// the eight-command client. Never end a pin owned by an earlier request.
fn overlap_snapshot(
    reader: &mut Pin,
    state: &State,
    count: u8,
    counters: &mut counters::Counters,
) -> Outcome<Value> {
    let begin = measured_read(reader, state, "begin", counters)?;
    if begin.get("ok") != Some(&Value::Bool(true)) {
        return Ok(begin);
    }
    let mut values = Vec::with_capacity(6);
    let mut bytes = 7usize; // two brackets and five commas
    let commands = ["sales", "r2", "r3", "r4", "r5", "orders"];
    for (i, name) in commands.into_iter().enumerate() {
        let cmd = if i < usize::from(count) || i == 5 {
            name
        } else {
            "sales"
        };
        let value = measured_read(reader, state, cmd, counters)?;
        if value.get("error").is_some() {
            measured_read(reader, state, "end", counters)?;
            return Ok(value);
        }
        let Some(total) = overlap_reply_size(bytes, &value)? else {
            measured_read(reader, state, "end", counters)?;
            return Ok(json!({"error":"snapshot capacity"}));
        };
        bytes = total;
        values.push(value);
    }
    let end = measured_read(reader, state, "end", counters)?;
    if end.get("ok") != Some(&Value::Bool(true)) {
        return Ok(end);
    }
    Ok(Value::Array(values))
}

fn inspection_result(
    state: &State,
    command: &str,
    overlap: Option<u8>,
    counters: &mut counters::Counters,
) -> Outcome<Value> {
    if let Some(mode) = overlap {
        let mut pin = Pin::None;
        let sales = measured_read(&mut pin, state, "sales", counters)?;
        let orders = measured_read(&mut pin, state, command, counters)?;
        let mut result = json!({"sales":sales,"orders":orders,"source":state.source,
            "cut":state.cut,"sequence":state.sequence});
        for (index, name) in [(2, "r2"), (3, "r3"), (4, "r4"), (5, "r5")] {
            if index <= mode {
                let read_command = if name == "r3" && command == "orders stale" {
                    "r3 stale"
                } else {
                    name
                };
                result[name] = measured_read(&mut pin, state, read_command, counters)?;
            }
        }
        result["access"] = counters.json();
        Ok(result)
    } else {
        Ok(
            json!({"sales":state.read("sales"),"orders":state.read(command),
            "source":state.source,"cut":state.cut,"sequence":state.sequence}),
        )
    }
}

fn online_prefix(path: &str) -> bool {
    path.starts_with("ms120-v1/")
        || path.starts_with("ms130-v1/")
        || path.starts_with("ms140-v2/")
        || path.starts_with("ms146-v1/")
        || path.starts_with("ms147-v1/")
}

pub(super) fn parse_ms146_profile(
    value: std::result::Result<String, env::VarError>,
    delivering: bool,
    has_query: bool,
) -> Outcome<bool> {
    match value {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(value) if value == "1" => {
            if !delivering || !has_query {
                return Err("invalid ms146 profile".into());
            }
            Ok(true)
        }
        _ => Err("invalid ms146 profile".into()),
    }
}

pub(super) fn ms146_profile(query: Option<rock_sql::ApplicationQuery>) -> Outcome<bool> {
    parse_ms146_profile(
        env::var("ROCKSTREAM_NATIVE_MS146"),
        subscription::enabled(),
        query.is_some(),
    )
}

pub(super) fn parse_ms147_profile(
    value: std::result::Result<String, env::VarError>,
    delivering: bool,
    has_query: bool,
    ms146: std::result::Result<String, env::VarError>,
) -> Outcome<bool> {
    match value {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(value) if value == "1" => {
            if !delivering || !has_query || !matches!(ms146, Err(env::VarError::NotPresent)) {
                return Err("invalid ms147 profile".into());
            }
            Ok(true)
        }
        _ => Err("invalid ms147 profile".into()),
    }
}

pub(in crate::native) fn parse_sales128_profile(
    value: std::result::Result<String, env::VarError>,
    format: NativeFormat,
    target: state::Target,
    query: Option<rock_sql::ApplicationQuery>,
    direct: bool,
) -> Outcome<bool> {
    match value {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(value) if value == "1" => {
            if format != NativeFormat::Ms147
                || target != state::Target::Sales
                || direct
                || matches!(
                    query,
                    None | Some(
                        rock_sql::ApplicationQuery::Anti | rock_sql::ApplicationQuery::NotIn
                    )
                )
            {
                return Err("invalid sales128 profile".into());
            }
            Ok(true)
        }
        _ => Err("invalid sales128 profile".into()),
    }
}

pub(super) fn sales128_profile() -> bool {
    env::var("ROCKSTREAM_NATIVE_SALES128").as_deref() == Ok("1")
}

pub(super) fn native_format(query: Option<rock_sql::ApplicationQuery>) -> Outcome<NativeFormat> {
    let ms147 = parse_ms147_profile(
        env::var("ROCKSTREAM_NATIVE_MS147"),
        subscription::enabled(),
        query.is_some(),
        env::var("ROCKSTREAM_NATIVE_MS146"),
    )?;
    if ms147 {
        return Ok(NativeFormat::Ms147);
    }
    Ok(if ms146_profile(query)? {
        NativeFormat::Ms146
    } else {
        NativeFormat::Legacy
    })
}

fn application_query(
    schemas: &[rock_meta::RelationSchema; 2],
) -> Outcome<Option<rock_sql::ApplicationQuery>> {
    let Some(sql) = env::var_os("ROCKSTREAM_NATIVE_SQL") else {
        return Ok(None);
    };
    if !online_profile()?
        || env::var("ROCKSTREAM_NATIVE_RESULTS").as_deref() != Ok("5")
        || sql.len() > 512
    {
        return Err("invalid application profile".into());
    }
    let relations = [
        rock_sql::Relation {
            name: "customers",
            id: schemas[0].relation,
            schema: &schemas[0].image,
        },
        rock_sql::Relation {
            name: "orders",
            id: schemas[1].relation,
            schema: &schemas[1].image,
        },
    ];
    let sql = sql.to_str().ok_or("invalid application SQL")?;
    let query = if env::var_os("ROCKSTREAM_NATIVE_MS140").is_some() {
        rock_sql::bind_ms140_application(sql, &relations)
    } else {
        rock_sql::bind_application(sql, &relations)
    };
    Ok(Some(query.map_err(|_| "unsupported application SQL")?))
}

fn online_profile() -> Outcome<bool> {
    match env::var("ROCKSTREAM_NATIVE_MS120") {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(v)
            if v == "1"
                && env::var_os("ROCKSTREAM_NATIVE_MS110").is_none()
                && env::var_os("ROCKSTREAM_NATIVE_TERMINAL").is_none() =>
        {
            Ok(true)
        }
        _ => Err("invalid online profile".into()),
    }
}

pub(super) fn run() -> Outcome<()> {
    let overlap = match env::var("ROCKSTREAM_NATIVE_RESULTS") {
        Err(env::VarError::NotPresent) => None,
        Ok(value) => Some(match value.as_str() {
            "1" => 1,
            "2" => 2,
            "5" => 5,
            _ => return Err("invalid result count".into()),
        }),
        Err(_) => return Err("invalid result count".into()),
    };
    if online_profile()? && !matches!(overlap, None | Some(5)) {
        return Err("online result count".into());
    }
    let mut args = env::args_os().skip(2);
    let mode = args.next().ok_or("expected init, resume or inspect")?;
    let port = args
        .next()
        .and_then(|v| v.to_str()?.parse::<u16>().ok())
        .filter(|p| *p > 0)
        .ok_or("expected Silo port")?;
    let name = args.next().ok_or("expected private bucket")?;
    let bucket = name.to_str().ok_or("invalid bucket")?;
    let replacement = if mode == "resnapshot" {
        if !cfg!(all(debug_assertions, feature = "test-publication-gate"))
            || env::var("ROCKSTREAM_NATIVE_MS110").as_deref() != Ok("1")
            || env::var_os("ROCKSTREAM_NATIVE_TERMINAL").is_some()
        {
            return Err("replacement disabled".into());
        }
        let request =
            env::var("ROCKSTREAM_NATIVE_REQUEST").map_err(|_| "expected replacement request")?;
        if request.len() > 1024 {
            return Err("oversized replacement request".into());
        }
        Some(serde_json::from_str::<Request>(&request).map_err(|_| "invalid replacement request")?)
    } else {
        None
    };
    let inspection = match mode.to_str() {
        Some("inspect") => Some("orders"),
        Some("inspect-stale") => Some("orders stale"),
        _ => None,
    };
    if !(3..=63).contains(&bucket.len())
        || bucket.starts_with('-')
        || bucket.ends_with('-')
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || args.next().is_some()
        || (mode != "init"
            && mode != "resume"
            && mode != "drain"
            && inspection.is_none()
            && replacement.is_none())
    {
        return Err("expected native init|resume|inspect|inspect-stale|drain PORT BUCKET".into());
    }
    if env::var("ROCKSTREAM_NATIVE_EXCLUSIVE").as_deref() != Ok("confirmed") {
        return Err("exclusion required".into());
    }
    #[cfg(feature = "test-retry-notifications")]
    retry_notifications::initialize()?;
    // One controlled network namespace, even across unrelated HOME directories.
    // The supervisor separately excludes prior sessions, I/O and relaunch.
    let _owner = TcpListener::bind(("127.0.0.1", 45483)).map_err(|_| "owner busy")?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()?
        .block_on(start(
            port,
            bucket,
            mode == "init",
            mode == "drain",
            replacement,
            inspection,
            overlap,
        ))
}

const STAGE_TIMEOUT: Duration = Duration::from_secs(12);

async fn bounded<T>(stage: &'static str, op: impl Future<Output = Outcome<T>>) -> Outcome<T> {
    // Any timeout is terminal. Never infer that a canceled PUT failed.
    tokio::time::timeout(STAGE_TIMEOUT, op)
        .await
        .map_err(|_| format!("{stage} deadline"))?
}

async fn close_on_resume_error<T>(
    result: Result<T>,
    close: impl Future<Output = Outcome<()>>,
) -> Outcome<T> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => match bounded("close", close).await {
            Ok(()) => Err(error.into()),
            Err(close_error) => Err(format!("{error}; close failed: {close_error}").into()),
        },
    }
}

async fn start(
    port: u16,
    bucket: &str,
    fresh: bool,
    drain: bool,
    replacement: Option<Request>,
    inspection: Option<&str>,
    overlap: Option<u8>,
) -> Outcome<()> {
    let deadline = Instant::now()
        .checked_add(Duration::from_secs(20))
        .ok_or("activation deadline")?;
    let (plan, schemas) = super::w1g_profile()?;
    let query = application_query(&schemas)?;
    subscription::configure(query)?;
    let format = native_format(query)?;
    let keyed = format.keyed();
    let direct = direct::configured(query)?;
    let sales128 = parse_sales128_profile(
        env::var("ROCKSTREAM_NATIVE_SALES128"),
        format,
        subscription::target(),
        query,
        direct,
    )?;
    if direct && (overlap != Some(5) || replacement.is_some()) {
        return Err("invalid direct profile".into());
    }
    if keyed && (overlap != Some(5) || replacement.is_some()) {
        return Err("invalid keyed profile".into());
    }
    let recovering_ms147 = format == NativeFormat::Ms147 && !fresh;
    let mut supervisor = supervision::Supervisor::explicit(port, bucket, query);
    let launch = supervisor.dispatch()?;
    let startup_work_budget = if recovering_ms147 {
        MS147_RECOVERY_WORK
    } else {
        aggregate_limits(format).work
    };
    let new_engine = |limits, work_budget| -> Outcome<Engine<'_>> {
        Ok(Engine {
            sales: JoinCountEngine::new(&plan, limits).map_err(|_| "W1-G plan")?,
            counters: counters::Counters::with_work_budget(work_budget),
            filtered: if overlap == Some(5) {
                Some(JoinCountEngine::new(&plan, limits).map_err(|_| "W1-G plan")?)
            } else {
                None
            },
            schemas: schemas.clone(),
        })
    };
    let limits = if format == NativeFormat::Ms147 {
        MS147_LIMITS
    } else if subscription::enabled() {
        DELIVERY_LIMITS
    } else if online_profile()? || env::var("ROCKSTREAM_NATIVE_MS110").as_deref() == Ok("1") {
        MS110_LIMITS
    } else {
        LIMITS
    };
    let mut engine = new_engine(limits, startup_work_budget)?;
    let online = online_profile()?;
    if online {
        engine.counters.begin_work();
        engine
            .counters
            .charge_work(state::lifecycle::activation_work_for_format(fresh, format)?)?;
        if subscription::enabled() {
            engine.counters.charge_work(subscription::TURN_WORK)?;
        }
    }
    if drain {
        bounded("drain", db::drain(launch, &mut engine, overlap)).await?;
        writeln!(io::stdout(), "{}", json!({"drained":true}))?;
        return Ok(());
    }
    let initial_engine_work = if replacement.is_some() || online {
        Some(engine.init_work()?)
    } else {
        None
    };
    let authority = bounded(
        "Authority::open",
        Authority::open(
            launch,
            fresh,
            overlap,
            initial_engine_work,
            &mut engine.counters,
        ),
    )
    .await?;
    let (mut state, mut source, seed, c4b_capture) = if fresh {
        let (source, tx, id) = if direct {
            (
                None,
                Tx {
                    xid: 0,
                    lsn: SourceEnd(1),
                    bytes: 0,
                    changes: Vec::new(),
                },
                direct::source_identity(bucket, format),
            )
        } else {
            let (source, tx, id) = if authority.ms110() {
                Source::bootstrap_native_for_format(format, snapshot_gate)?
            } else {
                Source::bootstrap(snapshot_gate)?
            };
            (Some(source), tx, id)
        };
        let mut state = match overlap {
            Some(mode) => State::new_overlap(id, mode),
            None => State::new(id),
        };
        if let Some(q) = query {
            state.init_application(q);
        } else if online {
            state.init_lifecycle();
        }
        if subscription::enabled() {
            state.init_delivery(bucket)?;
        }
        if format == NativeFormat::Ms146 {
            state.init_ms146()?;
        } else if format == NativeFormat::Ms147 {
            state.init_ms147()?;
            if sales128 {
                state.init_sales128()?;
            }
        }
        if direct {
            state.init_direct(bucket)?;
        }
        let batch = state.apply(&mut engine, &tx)?;
        (state, source, batch, None)
    } else {
        let mut c4b_capture = authority
            .c4b_requirement()
            .map(|_| recovery_tail::RawRestoreCapture::new());
        let state = if let Some(mode) = overlap {
            if let Some(request) = replacement.as_ref() {
                bounded(
                    "State::restore",
                    State::restore_mode_for_request_precharged(
                        &authority.db,
                        &mut engine,
                        Some(mode),
                        request,
                        format,
                    ),
                )
                .await?
            } else {
                bounded(
                    "State::restore",
                    State::restore_overlap_ms146_with_capture(
                        &authority.db,
                        &mut engine,
                        Some(mode),
                        format,
                        c4b_capture.as_mut(),
                    ),
                )
                .await?
            }
        } else {
            if let Some(request) = replacement.as_ref() {
                bounded(
                    "State::restore",
                    State::restore_mode_for_request_precharged(
                        &authority.db,
                        &mut engine,
                        None,
                        request,
                        format,
                    ),
                )
                .await?
            } else {
                bounded("State::restore", State::restore(&authority.db, &mut engine)).await?
            }
        };
        if state.delivering() != subscription::enabled()
            || state.format()? != format
            || state.application_query() != query
            || state.online() != online
            || state.direct_mode() != direct
            || authority.ms110() != state.binding_source().is_some()
        {
            return Err("source format mismatch".into());
        }
        (state, None, slatedb::WriteBatch::new(), c4b_capture)
    };
    state.check_delivery_time()?;
    // Advance the native replay watermark even on idle replacement. The
    // owner record never changes the source sequence, cut or receipt.
    let prior_epoch = authority
        .epoch
        .checked_sub(1)
        .ok_or("missing prior epoch")?;
    if let Some(request) = &replacement
        && !state.selected(request)?
    {
        state
            .validate_request(request, bucket, prior_epoch)
            .map_err(|_| "stale replacement request")?;
    }
    if online {
        state.record_activation_work(engine.counters.work_spent())?;
        if !recovering_ms147 {
            engine.counters.finish_activation();
            engine
                .counters
                .set_work_budget(aggregate_limits(format).work);
        }
    }
    let seed_rows = state.batch_rows();
    let seed_wal_rows = state.wal_rows();
    bounded(
        "authority.commit",
        authority.commit_with_wal_rows(seed, BatchKind::Owner, seed_rows, seed_wal_rows),
    )
    .await?;
    bounded("authority.activate", authority.activate()).await?;
    if online {
        state.set_owner_sequence(authority.db.snapshot()?.seq());
    }
    // Replay and activation are complete. Only an actual post-GC LIST
    // can release old debt before renewing the pending reservation.
    if let Some(capture) = c4b_capture {
        bounded(
            "C4b verification and startup collection",
            authority.verify_c4b_and_startup_collect(&capture, &mut engine.counters),
        )
        .await?;
        drop(capture);
    } else {
        bounded("startup collection", authority.startup_collect()).await?;
    }
    online::recover(&authority, &mut state).await?;
    if let Some(request) = replacement
        && !state.selected(&request)?
    {
        bounded("replacement admission", authority.admit()).await?;
        let reason = Source::loss(&state.source, state.cut, state.mapping_version())?;
        let slot = format!("wfslot_{}", request.operation);
        let (mut fresh, tx, id) =
            Source::replacement_snapshot(&state.source, &slot, snapshot_gate)?;
        let init_work = engine.init_work()?;
        let mut counters = std::mem::take(&mut engine.counters);
        drop(engine);
        engine = construct_after_seed(&mut counters, init_work, || {
            new_engine(limits, aggregate_limits(format).work)
        })?;
        if engine.take_init_work()? != init_work {
            return Err("engine initialization work changed".into());
        }
        engine.counters = counters;
        let (next, batch) = state.replacement(&mut engine, request.clone(), reason, id, &tx)?;
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        hit("preselect")?;
        bounded("selection admission", authority.admit()).await?;
        state.validate_request(&request, bucket, prior_epoch)?;
        if Source::loss(&state.source, state.cut, state.mapping_version())? != reason {
            return Err("changed continuity evidence".into());
        }
        fresh.recheck(next.cut)?;
        fresh.retention()?;
        if Instant::now() >= deadline {
            return Err("replacement deadline".into());
        }
        let replacement_rows = next.batch_rows();
        bounded(
            "selection",
            authority.commit(batch, BatchKind::Data, replacement_rows),
        )
        .await?;
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        hit("selected")?;
        state = next;
        source = Some(fresh);
    }
    if !recovering_ms147 {
        engine.counters.finish_activation();
    }
    if Instant::now() >= deadline {
        return Err("activation deadline".into());
    }
    online::expire(&authority, &mut state).await?;
    if inspection.is_none() {
        let mut source = match source {
            Some(seed) => Some(seed),
            None if direct => None,
            None => Some(
                close_on_resume_error(Source::resume(&state.source, state.cut), authority.close())
                    .await?,
            ),
        };
        online::expire(&authority, &mut state).await?;
        if authority.ms110()
            && let Some(source) = &mut source
        {
            source.require_mapping(state.mapping_version())?;
        }
        if Instant::now() >= deadline {
            return Err("activation deadline".into());
        }
        serve(
            &authority,
            source,
            &mut engine,
            &mut state,
            overlap,
            deadline,
        )
        .await?;
    }
    // A blocked inspection pipe must not leave unmonitored background maintenance.
    bounded("close", async { authority.close().await }).await?;
    if let Some(command) = inspection {
        let result = inspect(&authority, &state, command, overlap, &mut engine.counters)?;
        writeln!(io::stdout(), "{result}")?;
    }
    Ok(())
}

fn inspect(
    authority: &Authority,
    state: &State,
    command: &str,
    overlap: Option<u8>,
    counts: &mut counters::Counters,
) -> Outcome<Value> {
    let mut result = inspection_result(state, command, overlap, counts)?;
    if authority.ms110() {
        if state.online() {
            result["view"] = state.read("view");
            result["lifecycle"] = state.status();
            if state.delivering() {
                state.inspect_protection(&mut result["lifecycle"], subscription::now()?)?;
            }
        }
        result["epoch"] = json!(authority.epoch);
        result["lineage"] = state.lineage();
    }
    Ok(result)
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
fn step_source_enabled() -> bool {
    matches!(
        env::var("ROCKSTREAM_NATIVE_FAULT").as_deref(),
        Ok("ms148-source-handoff" | "ms148-source-step" | "ms148-source-crash")
    )
}

fn snapshot_gate(phase: cdc::SnapshotPhase) -> Result<()> {
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    {
        use cdc::SnapshotPhase;

        let fault = env::var("ROCKSTREAM_NATIVE_FAULT").unwrap_or_default();
        let handoff = matches!(
            fault.as_str(),
            "handoff"
                | "handoff-after"
                | "handoff-lostreply"
                | "ms148-source-handoff"
                | "ms148-source-crash"
        );
        let site = match phase {
            SnapshotPhase::CustomerScanComplete if fault == "snapshot" => Some("snapshot"),
            SnapshotPhase::SnapshotComplete if handoff => Some("handoff-after-final-scan"),
            SnapshotPhase::StreamStarted if handoff => Some("handoff-after-stream-start"),
            _ => None,
        };
        if let Some(site) = site {
            eprintln!("HIT {site}");
            if command(&mut io::stdin().lock())? != "continue" {
                return Err("snapshot gate".into());
            }
        }
    }
    #[cfg(not(all(debug_assertions, feature = "test-publication-gate")))]
    let _ = phase;
    Ok(())
}

fn ready_write(fd: impl std::os::fd::AsFd, bytes: &[u8], deadline: Instant) -> Outcome<()> {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
    let flags = fcntl_getfl(&fd)?;
    fcntl_setfl(&fd, flags | OFlags::NONBLOCK)?;
    let result = (|| -> Outcome<()> {
        let mut remaining = bytes;
        while !remaining.is_empty() {
            if Instant::now() >= deadline {
                return Err("activation deadline".into());
            }
            match rustix::io::write(&fd, remaining) {
                Ok(0) => return Err("ready write stopped".into()),
                Ok(n) => remaining = &remaining[n..],
                Err(rustix::io::Errno::AGAIN) => thread::sleep(Duration::from_millis(1)),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    })();
    fcntl_setfl(&fd, flags)?;
    result
}

// A pending build skipped ordinary admission. Expiry can spend its last WAL before feedback or READY.
async fn expire_before_ready(authority: &Authority, state: &mut State) -> Outcome<()> {
    let pending = state.ms147() && state.pending();
    online::expire(authority, state).await?;
    if pending && !state.pending() {
        authority.check_ms147_sequence(recovery_tail::ms147_data_rows())?;
        bounded("post-expiry WAL admission", authority.admit()).await?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Profile<'a>(Option<&'a std::os::unix::net::UnixDatagram>);

impl Profile<'_> {
    fn now(self) -> i128 {
        if self.0.is_none() {
            return 0;
        }
        let ts = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
        i128::from(ts.tv_sec) * 1_000_000_000 + i128::from(ts.tv_nsec)
    }

    fn finish(self, stage: &'static str, start: i128) -> Outcome<()> {
        if let Some(socket) = self.0 {
            let message = format!("MS106_SPAN {stage} {start} {}", self.now());
            if socket.send(message.as_bytes())? != message.len() {
                return Err("incomplete MS106 span".into());
            }
        }
        Ok(())
    }
}

async fn serve(
    authority: &Authority,
    mut source: Option<Source>,
    engine: &mut Engine<'_>,
    state: &mut State,
    _overlap: Option<u8>,
    deadline: Instant,
) -> Outcome<()> {
    let trace = match env::var_os("ROCKSTREAM_NATIVE_TRACE") {
        None => None,
        Some(path) => {
            let socket = std::os::unix::net::UnixDatagram::unbound()
                .map_err(|_| "publication trace unavailable")?;
            socket
                .connect(path)
                .map_err(|_| "publication trace unavailable")?;
            socket
                .set_nonblocking(true)
                .map_err(|_| "publication trace unavailable")?;
            Some(socket)
        }
    };
    let diagnostic = trace.is_some() && !authority.ms110() && !state.online() && _overlap.is_some();
    let profile = if diagnostic && env::var("ROCKSTREAM_NATIVE_PROFILE").as_deref() == Ok("1") {
        Profile(trace.as_ref())
    } else {
        Profile(None)
    };
    let mut reader = Pin::None;
    let mut waiting = None;
    online::expire(authority, state).await?;
    let mut lag = source.as_mut().map_or(Ok(0), Source::retention)?;
    let mut maintenance = db::Maintenance::default();
    let mut monitored = Instant::now();
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    let mut polls = [0_u64; 3];
    authority.check()?;
    if authority.ms110() {
        // Do not acknowledge a source cut or emit READY unless the next
        // ordinary WAL batch can retain its full recovery reserve.
        if !state.pending() {
            authority.check_ms147_sequence(recovery_tail::ms147_data_rows())?;
            bounded("initial WAL admission", authority.admit()).await?;
        }
    }
    expire_before_ready(authority, state).await?;
    state.check_delivery_time()?;
    if let Some(source) = &mut source {
        source.ack(state.cut, Some(deadline))?;
    }
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    if state.replacement_seed() {
        hit("feedback")?;
        if env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("snapshot") {
            eprintln!(
                "SEEDED {}",
                inspect(
                    authority,
                    state,
                    "orders stale",
                    _overlap,
                    &mut engine.counters
                )?
            );
            if command(&mut io::stdin().lock())? != "continue" {
                return Err("seed inspection".into());
            }
        }
    }
    authority.check()?;
    let (requests, inbox) = mpsc::sync_channel(1);
    let (outbox, replies) = mpsc::sync_channel(1);
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    // Fresh resets before owner commit. Recovery continues charging through readiness.
    let activation_charged = state
        .activation_charge()
        .unwrap_or_default()
        .max(engine.counters.work_spent());
    // Slow clients cannot hold the writer or an expired snapshot.
    if authority.ms110() {
        expire_before_ready(authority, state).await?;
        let ready = if state.direct_mode() {
            json!({
                "ready":state.cut,
                "generation_token":direct::generation_token(
                    state.direct_installation().ok_or("missing direct installation")?,
                    state.direct_generation()?,
                    state.format()?,
                )?,
            })
        } else {
            json!({"ready":state.cut})
        };
        ready_write(io::stdout(), format!("{ready}\n").as_bytes(), deadline)?;
        // Inspection and drain exit on their recovery budget. Only a ready
        // writer can start separately funded service turns.
        if state.ms147() {
            engine.counters.finish_activation();
            engine.counters.set_work_budget(MS147_AGGREGATE_LIMITS.work);
        }
        thread::spawn(move || {
            let mut input = io::stdin().lock();
            let mut output = io::stdout().lock();
            while let Ok(cmd) = command(&mut input) {
                if requests.send(cmd).is_err() {
                    break;
                }
                let Ok(response) = replies.recv() else { break };
                if subscription::enabled() {
                    if ready_write(
                        io::stdout(),
                        format!("{response}\n").as_bytes(),
                        Instant::now() + Duration::from_secs(2),
                    )
                    .is_err()
                    {
                        break;
                    }
                    continue;
                }
                if writeln!(output, "{response}")
                    .and_then(|_| output.flush())
                    .is_err()
                {
                    break;
                }
            }
        });
    } else {
        // MS-105 keeps READY delivery on the I/O thread so a full stdout pipe
        // cannot block the CDC progress loop.
        thread::spawn(move || {
            let mut input = io::stdin().lock();
            let mut output = io::stdout().lock();
            while let Ok(response) = replies.recv() {
                if writeln!(output, "{response}")
                    .and_then(|_| output.flush())
                    .is_err()
                {
                    break;
                }
                let Ok(cmd) = command(&mut input) else { break };
                if requests.send(cmd).is_err() {
                    break;
                }
            }
        });
        outbox.try_send(json!({"ready":state.cut}))?;
    }

    let mut turns = subscription::Turns::on_ready(state);
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    let step_source = state.ms147() && step_source_enabled();
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    let mut observed_cut = None;
    loop {
        // Hold each confirmed cut until the fixture checks feedback, before decoding the next.
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if step_source && observed_cut != Some(state.cut) {
            eprintln!("HIT ms148-source-cut {}", state.cut.0);
            if inbox.recv_timeout(Duration::from_secs(3))? != "continue" {
                return Err("source checkpoint".into());
            }
            outbox.try_send(inspect(
                authority,
                state,
                "orders stale",
                _overlap,
                &mut engine.counters,
            )?)?;
            observed_cut = Some(state.cut);
        }
        authority.check()?;
        // Do not spend a lag-three subscriber's response window in maintenance.
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if state.ms147() && monitored.elapsed() >= Duration::from_secs(1) {
            let index = if turns.responding(Instant::now()) {
                2
            } else {
                usize::from(state.pending())
            };
            polls[index] = polls[index].checked_add(1).ok_or("poll counter")?;
        }
        if monitored.elapsed() >= Duration::from_secs(1) && !turns.responding(Instant::now()) {
            if let Some(source) = &mut source {
                let started = profile.now();
                lag = source.retention()?;
                profile.finish("retention", started)?;
            }
            if !state.pending() {
                let monitor = authority.monitor_traced(&mut maintenance, profile);
                bounded("maintenance", monitor).await?;
            }
            monitored = Instant::now();
        }
        reader.expire(false);
        if state.pending() {
            online::tick(authority, state).await?;
        }
        turns.settle(authority, state).await?;
        // If grace expires between an empty poll and the input gate, poll
        // again before advancing over an Ack queued during that interval.
        let polled_at = Instant::now();
        match inbox.try_recv() {
            Ok(cmd)
                if state.delivering()
                    && matches!(
                        cmd.split_once(' '),
                        Some(("app" | "grant" | "protect" | "protected" | "release", _))
                    ) =>
            {
                outbox.try_send(turns.handle(authority, state, &cmd).await?)?;
            }
            Ok(cmd) if state.direct_mode() && cmd.starts_with("direct ") => {
                let prior = state.cut;
                let r3_failed = state.r3_failed();
                let reply = direct::request(authority, state, engine, &mut turns, &cmd).await?;
                if prior != state.cut {
                    reader.after_publication(state, r3_failed);
                    online::expire(authority, state).await?;
                }
                outbox.try_send(reply)?;
            }
            Ok(cmd) if cmd.len() >= 64 => {
                outbox.try_send(json!({"error":"command too long"}))?;
            }
            Ok(ref cmd)
                if turns.responding(Instant::now())
                    && matches!(cmd.as_str(), "collect" | "maintain" | "references") =>
            {
                outbox.try_send(json!({"error":"acknowledgement grace"}))?;
            }
            Ok(ref cmd)
                if state.online()
                    && let Some(control) = state::lifecycle::Control::parse(cmd) =>
            {
                use state::lifecycle::Control;
                if turns.protecting_retirement(state, Instant::now())
                    && control.needs_idle_delivery()
                {
                    outbox.try_send(json!({"error":"acknowledgement grace"}))?;
                } else {
                    if matches!(control, Control::Build(..) | Control::Activate(..))
                        && let Some(source) = &mut source
                    {
                        source.recheck(state.cut)?;
                    }
                    outbox.try_send(online::command(authority, state, control).await?)?;
                }
            }
            Ok(cmd)
                if state.pending()
                    && matches!(cmd.as_str(), "references" | "maintain" | "collect") =>
            {
                outbox.try_send(json!({"error":"build pending"}))?;
            }
            Ok(cmd) if cmd == "quit" => return Ok(()),
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            Ok(cmd) if cmd == "lineage" && state.ms147() => {
                outbox.try_send(state.lineage())?;
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            Ok(cmd) if cmd == "ledger" && state.ms147() => {
                let mut reply = inspection_result(state, "orders", _overlap, &mut engine.counters)?;
                reply["view"] = state.read("view");
                reply["ledger"] = authority.ms148_telemetry(state)?;
                reply["polls"] = json!({
                    "due": polls[0], "pending": polls[1], "grace": polls[2],
                });
                reply["work"] = json!({
                    "activation_charged": activation_charged,
                    "charged": engine.counters.work_spent(),
                    "last_sales": engine.sales.last_work(),
                    "last_filtered": engine.filtered.as_ref().map(|v| v.last_work()),
                });
                // Read-only projection. Never acquire a physical grant for a diagnostic.
                let admission = match authority.admit_ms147_ordinary_data() {
                    Ok(true) => "available",
                    Ok(false) => "version reserve",
                    Err(e) if e.to_string() == "MS-147 sequence identifier reserve" => {
                        "sequence reserve"
                    }
                    Err(e) => return Err(e),
                };
                reply["data_admission"] = json!(admission);
                reply["build_admission"] = json!(authority.admit_ms147_build(state.source_rows())?);
                let (serialized, puts, commits) = authority.control_stats();
                reply["access"]["control_serialized_bytes"] = json!(serialized);
                reply["access"]["control_put_bytes"] = json!(puts);
                reply["access"]["control_commits"] = json!(commits);
                reply["queued"] = json!(source.as_ref().map_or(0, Source::queued));
                reply["peak_queued"] = json!(source.as_ref().map_or(0, |s| s.peak_queued));
                reply["source_restart_lag"] = json!(lag);
                outbox.try_send(reply)?;
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            Ok(cmd) if cmd == "references" && authority.ms110() => {
                outbox.try_send(bounded("references", authority.references()).await?)?;
            }
            Ok(cmd) if matches!(cmd.as_str(), "stats" | "collect" | "maintain") => {
                if cmd == "maintain" {
                    let started = profile.now();
                    bounded("authority.flush", authority.flush()).await?;
                    profile.finish("admin_flush", started)?;
                }
                if cmd != "stats" {
                    if state.online() {
                        bounded("maintenance", authority.monitor(&mut maintenance)).await?;
                    } else {
                        let started = profile.now();
                        bounded("authority.collect", authority.collect()).await?;
                        profile.finish("admin_collection", started)?;
                    }
                }
                let started = Instant::now();
                let sampling = profile.now();
                let mut reply = bounded("authority.stats", authority.stats(state)).await?;
                profile.finish("stats", sampling)?;
                if state.delivering() {
                    turns.exclude_blocking_turn(started, Instant::now())?;
                    subscription::sample_grants(authority, state);
                    state.delivery_stats(&mut reply, subscription::now()?)?;
                }
                reply["queued"] = json!(source.as_ref().map_or(0, Source::queued));
                reply["peak_queued"] = json!(source.as_ref().map_or(0, |s| s.peak_queued));
                reply["source_restart_lag"] = json!(lag);
                let mut access = engine.counters.json();
                let (control_bytes, control_put_bytes, control_commits) = authority.control_stats();
                access["control_serialized_bytes"] = json!(control_bytes);
                access["control_put_bytes"] = json!(control_put_bytes);
                access["control_commits"] = json!(control_commits);
                reply["access"] = access;
                #[cfg(feature = "test-retry-notifications")]
                if let Some(notifications) = retry_notifications::snapshot()? {
                    reply["retry_notifications"] = notifications;
                }
                outbox.try_send(reply)?;
            }
            Ok(cmd) => {
                let started = profile.now();
                let reply = if diagnostic && cmd == "snapshot" {
                    let count = _overlap.ok_or("missing overlap count")?;
                    overlap_snapshot(&mut reader, state, count, &mut engine.counters)?
                } else {
                    measured_read(&mut reader, state, &cmd, &mut engine.counters)?
                };
                profile.finish("read", started)?;
                outbox.try_send(reply)?;
            }
            Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
            Err(mpsc::TryRecvError::Empty) => {}
        }
        // Polling may synchronously recheck the source catalog.
        let gate = if state.ms147() {
            polled_at
        } else {
            Instant::now()
        };
        if turns.responding(gate) && !turns.input_allowed(state, gate, subscription::now()?)? {
            thread::sleep(Duration::from_millis(2));
            continue;
        }
        if waiting.is_none()
            && let Some(source) = &mut source
        {
            waiting = source.next(0)?;
        }
        let pending_at_entry = state.pending();
        if waiting.is_some() && !turns.before_input(authority, state).await? {
            thread::sleep(Duration::from_millis(2));
            continue;
        }
        if let Some(tx) = waiting.take() {
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("pending") {
                eprintln!("HIT pending");
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(20) {
                    if let Some(source) = &mut source
                        && source.next(50)?.is_some()
                    {
                        return Err("unexpected test input".into());
                    }
                }
                return Err("pending timeout".into());
            }

            if state.pending() {
                let pending_ok = bounded("extend build", authority.admit_pending(state)).await?
                    && authority.admit_ms147_pending_extension(
                        state.pending_tail_len().unwrap_or(0),
                        state.pending_snapshot_count().unwrap_or(0),
                    )?;
                if !pending_ok {
                    state.abort_view(state::lifecycle::Reason::Capacity)?;
                    let (batch, rows, head_bytes, put_bytes) = state.control_batch_measured()?;
                    bounded(
                        "cancel under pressure",
                        authority.commit(batch, BatchKind::Cancel, rows),
                    )
                    .await?;
                    authority.record_control_bytes(head_bytes, put_bytes)?;
                }
            }
            if !state.pending() {
                authority
                    .try_preventive_maintenance(
                        db::PreventiveMaintenanceMode::Disabled,
                        &mut maintenance,
                        state.pending(),
                        turns.responding(Instant::now()),
                    )
                    .await?;
                if !authority.admit_ms147_ordinary_data()? {
                    let _ = pending_at_entry;
                    // MS-153A.2: barrier mode defaults to Disabled and never installs credits.
                    return Err("MS-147 recovery version reserve".into());
                }
                if state.delivering() {
                    bounded("source admission", subscription::barrier(authority)).await?;
                } else {
                    let started = profile.now();
                    bounded("authority.admit", authority.admit()).await?;
                    profile.finish("admission", started)?;
                }
            }
            let prior = state.cut;
            let r3_failed = state.r3_failed();
            let batch = if authority.ms110() {
                let source = source.as_mut().ok_or("missing CDC source")?;
                source.recheck(tx.lsn)?;
                state.apply_bound(engine, &tx, source.incarnation(), source.mapping_version())?
            } else {
                state.apply(engine, &tx)?
            };
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if tx.lsn == prior
                && batch.is_empty()
                && env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("redeliver")
            {
                eprintln!("HIT duplicate {} {}", prior.0, state.sequence.0);
            }
            // No selection or feedback between private evaluation and durable commit.
            let batch_rows = state.batch_rows();
            let wal_rows = state.wal_rows();
            let publishing = profile.now();
            bounded(
                "authority.commit",
                authority.commit_with_wal_rows(batch, BatchKind::Data, batch_rows, wal_rows),
            )
            .await?;
            profile.finish("commit", publishing)?;
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            hit("after")?;
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            let hold_checkpoints =
                env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("hold-checkpoints");
            #[cfg(not(all(debug_assertions, feature = "test-publication-gate")))]
            let hold_checkpoints = false;
            if state.online() && !state.pending() {
                bounded("source checkpoint", online::checkpoint(&authority.db)).await?;
            } else if !state.online()
                && prior != state.cut
                && state.sequence.0.is_multiple_of(16)
                && !hold_checkpoints
            {
                let started = profile.now();
                bounded("authority.flush", authority.flush()).await?;
                profile.finish("flush", started)?;
            }
            if prior != state.cut {
                reader.after_publication(state, r3_failed);
            }
            authority.check()?;
            online::expire(authority, state).await?;
            state.check_delivery_time()?;
            if let Some(source) = &mut source {
                source.ack(state.cut, None)?;
            }
            if prior != state.cut
                && let Some(socket) = &trace
            {
                let message = format!("MS106_COMMIT {}", state.cut.0);
                if socket
                    .send(message.as_bytes())
                    .map_err(|_| "publication trace unavailable")?
                    != message.len()
                {
                    return Err("publication trace incomplete".into());
                }
            }
        } else {
            thread::sleep(Duration::from_millis(2))
        }
    }
}

#[cfg(test)]
mod inspection_tests {
    use super::*;

    #[tokio::test]
    async fn resume_failure_closes_and_preserves_both_errors() {
        use std::cell::Cell;
        let closed = Cell::new(false);
        let result = close_on_resume_error::<()>(Err("replication slot missing".into()), async {
            closed.set(true);
            Ok(())
        })
        .await;
        assert!(closed.get());
        assert_eq!(result.unwrap_err().to_string(), "replication slot missing");
        let result = close_on_resume_error::<()>(Err("replication slot missing".into()), async {
            Err("storage reserve exhausted".into())
        })
        .await;
        assert_eq!(
            result.unwrap_err().to_string(),
            "replication slot missing; close failed: storage reserve exhausted"
        );
        let result =
            close_on_resume_error(Ok(7), async { panic!("successful resume must not close") })
                .await;
        assert_eq!(result.unwrap(), 7);
    }

    #[test]
    fn ready_refuses_a_full_pipe_at_deadline() -> Outcome<()> {
        use std::os::unix::net::UnixStream;
        let (mut writer, mut reader) = UnixStream::pair()?;
        writer.set_nonblocking(true)?;
        while writer.write(&[1; 4096]).is_ok() {}
        writer.set_nonblocking(false)?;
        let start = Instant::now();
        assert!(ready_write(&writer, b"ready\n", start + Duration::from_millis(20)).is_err());
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(!rustix::fs::fcntl_getfl(&writer)?.contains(rustix::fs::OFlags::NONBLOCK));
        reader.set_nonblocking(true)?;
        let mut drained = [0; 8192];
        loop {
            match reader.read(&mut drained) {
                Ok(0) => return Err("unexpected EOF".into()),
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e.into()),
            }
        }
        reader.set_nonblocking(false)?;
        ready_write(&writer, b"ready\n", Instant::now() + Duration::from_secs(2))?;
        assert!(!rustix::fs::fcntl_getfl(&writer)?.contains(rustix::fs::OFlags::NONBLOCK));
        let mut actual = [0; 6];
        reader.read_exact(&mut actual)?;
        assert_eq!(&actual, b"ready\n");
        writer.set_nonblocking(true)?;
        ready_write(&writer, b"again\n", Instant::now() + Duration::from_secs(2))?;
        assert!(rustix::fs::fcntl_getfl(&writer)?.contains(rustix::fs::OFlags::NONBLOCK));
        reader.read_exact(&mut actual)?;
        assert_eq!(&actual, b"again\n");
        Ok(())
    }

    #[test]
    fn inspection_counts_results_and_preserves_original_shape() -> Outcome<()> {
        let (plan, schemas) = super::super::w1g_profile()?;
        let mut engine = Engine {
            sales: JoinCountEngine::new(&plan, LIMITS).map_err(|_| "plan")?,
            filtered: Some(JoinCountEngine::new(&plan, LIMITS).map_err(|_| "plan")?),
            schemas,
            counters: counters::Counters::default(),
        };
        let mut state = State::new_overlap("a:1".into(), 5);
        state.apply(
            &mut engine,
            &Tx {
                xid: 0,
                lsn: SourceEnd(1),
                bytes: 0,
                changes: vec![
                    Change {
                        note: None,
                        old: None,
                        new: Some(Row::C(1, "North".into())),
                    },
                    Change {
                        note: None,
                        old: None,
                        new: Some(Row::O(1, 1, 100)),
                    },
                ],
            },
        )?;
        let mut counts = counters::Counters::default();
        let result = inspection_result(&state, "orders", Some(5), &mut counts)?;
        assert_eq!(result["access"]["read_state_rows"], json!(6));
        assert_eq!(result["access"]["read_copied_rows"], json!(6));
        assert_eq!(result["r5"]["rows"], json!([["North", "100"]]));
        let old = inspection_result(&state, "orders", None, &mut counts)?;
        assert_eq!(
            old,
            json!({"sales":state.read("sales"),"orders":state.read("orders"),
            "source":"a:1","cut":1,"sequence":1})
        );
        assert_eq!(counts.json()["read_state_rows"], json!(6));
        Ok(())
    }

    #[test]
    fn replacement_engine_is_constructed_only_after_work_reservation() -> Outcome<()> {
        let work = 17;
        let mut exact = counters::Counters::default();
        exact.begin_work();
        exact.charge_work(LIMITS.work - work)?;
        let mut constructed = false;
        construct_after_seed(&mut exact, work, || {
            constructed = true;
            Ok(())
        })?;
        assert!(constructed);

        let mut short = counters::Counters::default();
        short.begin_work();
        short.charge_work(LIMITS.work - work + 1)?;
        let mut constructed = false;
        assert!(
            construct_after_seed(&mut short, work, || {
                constructed = true;
                Ok(())
            })
            .is_err()
        );
        assert!(!constructed);
        Ok(())
    }
}
