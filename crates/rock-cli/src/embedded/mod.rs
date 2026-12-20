//! Opt-in MS-105 local process. One thread owns publication, feedback
//! and the single bounded native read transaction.
mod cdc;
mod store;

use cdc::Source;
use rock_engine::{JoinCountEngine, Limits};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Value, json};
use std::{
    env,
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::Path,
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
}
#[derive(Clone, Debug, PartialEq, Eq)]
struct Tx {
    xid: u32,
    lsn: u64,
    bytes: usize,
    changes: Vec<Change>,
}

const LIMITS: Limits = Limits {
    input_rows: store::MAX_ROWS,
    state_rows: 2048,
    output_rows: 1024,
    bytes: 32 * 1024 * 1024,
    work: 100_000_000,
};

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
fn hit(site: &str) -> Result<()> {
    if env::var("ROCKSTREAM_EMBEDDED_FAULT").as_deref() == Ok(site) {
        eprintln!("HIT {site}");
        thread::sleep(Duration::from_secs(20));
        return Err("test gate timed out".into());
    }
    Ok(())
}

fn space(dir: &Path) -> Outcome<()> {
    let fs = rustix::fs::statvfs(dir)?;
    if fs.f_bavail.checked_mul(fs.f_frsize).ok_or("volume size")? < 64 * 1024 * 1024 {
        return Err("insufficient recovery headroom".into());
    }
    Ok(())
}

fn open(dir: &Path, fresh: bool) -> Outcome<(File, Connection)> {
    if fresh {
        fs::DirBuilder::new().mode(0o700).create(dir)?;
    }
    let meta = dir.symlink_metadata()?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 {
        return Err("private directory required".into());
    }
    let mut owner = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(fresh)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(dir.join("owner"))?;
    owner.try_lock().map_err(|_| "owner busy")?;
    space(dir)?;
    let path = dir.join("state.sqlite");
    if fresh {
        File::create_new(&path)?.sync_all()?;
    }
    let file = path.symlink_metadata()?;
    if !file.is_file() || file.nlink() != 1 || file.len() > 2 * 1024 * 1024 {
        return Err("invalid authority".into());
    }
    let identity = format!(
        "rockstream-embedded-1 {} {} {}\n",
        meta.dev(),
        meta.ino(),
        file.ino()
    );
    if fresh {
        owner.write_all(identity.as_bytes())?;
        owner.sync_all()?;
        File::open(dir)?.sync_all()?;
    } else {
        let mut actual = String::new();
        (&owner).take(128).read_to_string(&mut actual)?;
        if actual != identity {
            return Err("wrong store identity".into());
        }
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    db.busy_timeout(Duration::ZERO)?;
    db.execute_batch(
        "PRAGMA trusted_schema=OFF; PRAGMA cache_size=-2048; PRAGMA cache_spill=OFF;
        PRAGMA temp_store=MEMORY; PRAGMA mmap_size=0; PRAGMA hard_heap_limit=33554432;",
    )?;
    if fresh {
        db.execute_batch("PRAGMA page_size=4096; PRAGMA journal_mode=WAL;")?;
    }
    db.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0; PRAGMA max_page_count=512;",
    )?;
    let ok: bool = db.query_row(
        "SELECT journal_mode='wal' AND synchronous=2 AND page_size=4096 AND max_page_count=512
        FROM pragma_journal_mode,pragma_synchronous,pragma_page_size,pragma_max_page_count",
        [],
        |r| r.get(0),
    )?;
    if !ok {
        return Err("SQLite operating profile".into());
    }
    if fresh {
        db.execute_batch(store::SCHEMA)?;
    } else {
        let mut statement = db.prepare(
            "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY rowid LIMIT 6",
        )?;
        let ddl = statement
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if ddl.iter().map(String::as_str).ne(store::SCHEMA
            .trim_end_matches([';', '\n'])
            .split(';')
            .map(str::trim))
            || db.query_row("PRAGMA quick_check(1)", [], |r| r.get::<_, String>(0))? != "ok"
        {
            return Err("incompatible or damaged store".into());
        }
    }
    Ok((owner, db))
}

enum Pin {
    None,
    Held(Instant),
    Expired,
}

struct Reader {
    db: Connection,
    pin: Pin,
    checkpoints: u64,
    peak_wal: u64,
}

impl Reader {
    fn expire(&mut self, force: bool) -> Outcome<()> {
        if matches!(self.pin,Pin::Held(start) if force || start.elapsed()>=Duration::from_secs(2)) {
            self.db.execute_batch("ROLLBACK")?;
            self.pin = Pin::Expired;
        }
        Ok(())
    }

    fn maintain(&mut self, writer: &Connection, wal: u64) -> Outcome<()> {
        self.peak_wal = self.peak_wal.max(wal);
        self.expire(wal >= 1024 * 1024)?;
        if wal >= 256 * 1024 && !matches!(self.pin, Pin::Held(_)) {
            let busy: i64 =
                writer.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
            if busy != 0 {
                return Err("checkpoint blocked".into());
            }
            self.checkpoints = self
                .checkpoints
                .checked_add(1)
                .ok_or("checkpoint counter")?;
        }
        Ok(())
    }

    fn query(&mut self, cmd: &str, wal: u64) -> Outcome<Value> {
        if cmd == "end" {
            if matches!(self.pin, Pin::Held(_)) {
                self.db.execute_batch("ROLLBACK")?
            }
            let expired = matches!(self.pin, Pin::Expired);
            self.pin = Pin::None;
            return Ok(if expired {
                json!({"error":"expired"})
            } else {
                json!({"ok":true})
            });
        }
        if matches!(self.pin, Pin::Expired) {
            return Ok(json!({"error":"expired"}));
        }
        if cmd == "begin" {
            if matches!(self.pin, Pin::Held(_)) {
                return Ok(json!({"error":"already pinned"}));
            }
            self.db.execute_batch("BEGIN; SELECT cut FROM head")?;
            self.pin = Pin::Held(Instant::now());
            return Ok(json!({"ok":true}));
        }
        let single = matches!(self.pin, Pin::None);
        if single {
            self.db.execute_batch("BEGIN")?
        }
        let (cut, orders_cut, failed): (u64, u64, Option<u64>) = self.db.query_row(
            "SELECT cut,orders_cut,failed FROM head WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let value = match cmd {
            "sales" => {
                json!({"cut":cut,"definition":1,"status":"active","rows":store::sales(&self.db)?})
            }
            "orders" if failed.is_some() => json!({"error":"quarantined"}),
            "orders" | "orders stale" => {
                let rows = self
                    .db
                    .prepare("SELECT id,cents,narrow FROM paired ORDER BY id LIMIT 257")?
                    .query_map([], |r| Ok([r.get::<_, i64>(0)?, r.get(1)?, r.get(2)?]))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                json!({"cut":orders_cut,"definition":1,"failed":failed,"rows":rows,
                    "status":if failed.is_some() {"quarantined"} else {"active"},
                    "error_code":failed.map(|_|"22003")})
            }
            "stats" => {
                let (pages,free,receipts):(u64,u64,u64)=self.db.query_row(
                    "SELECT page_count,freelist_count,(SELECT count(*) FROM head) FROM pragma_page_count,pragma_freelist_count",[],
                    |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                json!({"cut":cut,"floor":cut,"receipts":receipts,"checkpoints":self.checkpoints,"pages":pages,"free":free,"wal":wal,"peak_wal":self.peak_wal})
            }
            _ => json!({"error":"unsupported command"}),
        };
        if single {
            self.db.execute_batch("ROLLBACK")?
        }
        self.expire(false)?;
        if matches!(self.pin, Pin::Expired) {
            return Ok(json!({"error":"expired"}));
        }
        Ok(value)
    }
}

fn command(input: &mut impl BufRead) -> Result<String> {
    let mut line = String::new();
    input.take(64).read_line(&mut line).map_err(|_| "input")?;
    if !line.ends_with('\n') {
        return Err("input closed or command too long".into());
    }
    Ok(line.trim().to_owned())
}

pub(super) fn run() -> Outcome<()> {
    let mut args = env::args_os().skip(2);
    let mode = args.next().ok_or("expected init or resume")?;
    let path = args.next().ok_or("expected data directory")?;
    if args.next().is_some() || (mode != "init" && mode != "resume") {
        return Err("expected init or resume and directory".into());
    }
    let fresh = mode == "init";
    let dir = Path::new(&path);
    let (plan, schemas) = super::w1g_profile()?;
    let mut engine = store::Engine {
        sales: JoinCountEngine::new(&plan, LIMITS).map_err(|_| "W1-G plan")?,
        schemas,
    };
    let (_owner, mut db) = open(dir, fresh)?;
    let (mut source, id, mut cut) = if fresh {
        let (source, tx, id) = Source::bootstrap(|| {
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if env::var("ROCKSTREAM_EMBEDDED_FAULT").as_deref() == Ok("snapshot") {
                eprintln!("HIT snapshot");
                if command(&mut io::stdin().lock())? != "continue" {
                    return Err("snapshot gate".into());
                }
            }
            Ok(())
        })?;
        db.execute("INSERT INTO head VALUES(1,?,0,0,'',0,NULL)", params![id])?;
        engine.publish(&mut db, &id, 0, &tx)?;
        (source, id, tx.lsn)
    } else {
        let (id, cut) = store::boundary(&db)?;
        engine.restore(&db)?;
        (Source::resume(&id, cut)?, id, cut)
    };
    let mut reader = Reader {
        db: Connection::open_with_flags(
            dir.join("state.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?,
        pin: Pin::None,
        checkpoints: 0,
        peak_wal: 0,
    };
    let mut lag = source.retention()?;
    let mut monitored = Instant::now();
    source.ack(cut)?;
    let (requests, inbox) = mpsc::sync_channel(1);
    let (outbox, replies) = mpsc::sync_channel(1);
    // Slow clients cannot hold the writer or an expired SQLite snapshot.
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
    outbox.try_send(json!({"ready":cut}))?;
    let wal = dir.join("state.sqlite-wal");
    loop {
        if monitored.elapsed() >= Duration::from_secs(1) {
            lag = source.retention()?;
            monitored = Instant::now();
        }
        let bytes = wal.metadata()?.len();
        reader.maintain(&db, bytes)?;
        match inbox.try_recv() {
            Ok(cmd) if cmd == "quit" => return Ok(()),
            Ok(cmd) => {
                let mut reply = reader.query(&cmd, wal.metadata()?.len())?;
                if cmd == "stats" && reply.get("cut").is_some() {
                    reply["queued"] = json!(source.queued());
                    reply["source_restart_lag"] = json!(lag);
                }
                outbox.try_send(reply)?;
            }
            Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
            Err(mpsc::TryRecvError::Empty) => {}
        }
        if let Some(tx) = source.next(0)? {
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            if env::var("ROCKSTREAM_EMBEDDED_FAULT").as_deref() == Ok("pending") {
                eprintln!("HIT pending");
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(20) {
                    if source.next(50)?.is_some() {
                        return Err("unexpected test input".into());
                    }
                }
                return Err("pending timeout".into());
            }
            space(dir)?;
            engine.publish(&mut db, &id, cut, &tx)?;
            if matches!(reader.pin, Pin::Held(_))
                && db.query_row("SELECT failed IS ? FROM head", [tx.lsn], |r| {
                    r.get::<_, bool>(0)
                })?
            {
                reader.expire(true)?;
            }
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            hit("after")?;
            cut = tx.lsn;
            source.ack(cut)?;
        } else {
            thread::sleep(Duration::from_millis(2))
        }
    }
}
