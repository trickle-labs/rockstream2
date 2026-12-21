//! Private, local PostgreSQL 18.7 W1-G ingress, adapted from WF-10
//! (code/cdc.rs, e37626e8) and rock-cli/src/postgres_source.rs (87e5652).
//! Original slot bootstrap from Rockstream v1 postgres_cdc.rs at
//! d3f973a84f4263bedd6505039d7f469d4708c478 (Apache-2.0).
//! Requires uninterrupted trusted custody of the cluster, socket, slot and
//! publication. Catalog checks alone cannot detect every replacement.

use super::{Change, Result, Row, SourceEnd, Tx};
use rock_core::decimal::{Decimal, DecimalType};
use std::{
    collections::VecDeque,
    io::{self, Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const ROWS: usize = 32;
const PENDING: usize = 2;
const BYTES: usize = 16 * 1024;
const LIMIT: Duration = Duration::from_secs(2);

fn require(ok: bool, error: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(error.into()) }
}
fn msg(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = buf
        .split_at_checked(n)
        .ok_or("truncated postgres message")?;
    *buf = tail;
    Ok(head)
}
fn byte(buf: &mut &[u8]) -> Result<u8> {
    Ok(take(buf, 1)?[0])
}
fn number<const N: usize>(buf: &mut &[u8]) -> Result<[u8; N]> {
    take(buf, N)?.try_into().map_err(msg)
}
fn word(buf: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_be_bytes(number(buf)?))
}
fn long(buf: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(number(buf)?))
}
fn count(buf: &mut &[u8]) -> Result<usize> {
    Ok(usize::from(u16::from_be_bytes(number(buf)?)))
}
fn cstr<'a>(buf: &mut &'a [u8]) -> Result<&'a str> {
    let n = buf
        .iter()
        .position(|&b| b == 0)
        .ok_or("unterminated postgres field")?;
    let name = std::str::from_utf8(take(buf, n)?).map_err(msg)?;
    take(buf, 1)?;
    Ok(name)
}
fn lsn(s: &str) -> Result<u64> {
    let (hi, lo) = s.split_once('/').ok_or("invalid LSN")?;
    Ok((u64::from(u32::from_str_radix(hi, 16).map_err(msg)?) << 32)
        | u64::from(u32::from_str_radix(lo, 16).map_err(msg)?))
}

struct Connection {
    socket: UnixStream,
    pid: u32,
    buf: [u8; BYTES + 30],
    used: usize,
}
impl Connection {
    fn connect(replication: bool) -> Result<Self> {
        let directory = PathBuf::from(
            std::env::var_os("ROCKSTREAM_PG_SOCKET").ok_or("missing ROCKSTREAM_PG_SOCKET")?,
        );
        let meta = directory.symlink_metadata().map_err(msg)?;
        require(
            directory.is_absolute() && meta.is_dir() && meta.permissions().mode() & 0o077 == 0,
            "private absolute PostgreSQL socket directory required",
        )?;
        let socket = UnixStream::connect(directory.join(".s.PGSQL.5432")).map_err(msg)?;
        socket.set_write_timeout(Some(LIMIT)).map_err(msg)?;
        let mut wire = Self {
            socket,
            pid: 0,
            buf: [0; BYTES + 30],
            used: 0,
        };
        let mut startup = Vec::from(
            b"\0\x03\0\0user\0postgres\0database\0postgres\0\
              application_name\0rockstream\0client_encoding\0UTF8\0",
        );
        if replication {
            startup.extend_from_slice(b"replication\0database\0");
        }
        startup.push(0);
        wire.send(None, &startup)?;
        let mut auth = false;
        for _ in 0..64 {
            let (tag, body) = wire.blocking()?;
            match tag {
                b'R' if body == [0; 4] && !auth => auth = true,
                b'K' if auth && body.len() == 8 => {
                    let pid = u32::from_be_bytes(body[..4].try_into().map_err(msg)?);
                    wire.pid = pid;
                }
                b'S' | b'N' => (),
                b'Z' if auth && body == b"I" => {
                    require(wire.pid != 0, "postgres backend pid")?;
                    return Ok(wire);
                }
                _ => return Err("unexpected postgres startup".into()),
            }
        }
        Err("postgres startup limit".into())
    }

    fn send(&mut self, tag: Option<u8>, body: &[u8]) -> Result<()> {
        require(body.len() <= BYTES, "oversize postgres command")?;
        let mut out = Vec::with_capacity(body.len() + 5);
        if let Some(t) = tag {
            out.push(t);
        }
        out.extend_from_slice(&u32::try_from(body.len() + 4).map_err(msg)?.to_be_bytes());
        out.extend_from_slice(body);
        self.socket.write_all(&out).map_err(msg)
    }

    // Preserve even a partial five-byte header when a poll times out.
    fn frame(&mut self, deadline: Option<Instant>) -> Result<Option<(u8, &[u8])>> {
        loop {
            let end = if self.used < 5 {
                5
            } else {
                let n =
                    usize::try_from(u32::from_be_bytes(self.buf[1..5].try_into().map_err(msg)?))
                        .map_err(msg)?;
                require((4..self.buf.len()).contains(&n), "postgres frame length")?;
                n + 1
            };
            if self.used == end {
                self.used = 0;
                let body = &self.buf[5..end];
                if self.buf[0] == b'E' {
                    let code = body
                        .split(|b| *b == 0)
                        .find(|f| f.starts_with(b"C") && f.len() == 6);
                    return Err(format!(
                        "postgres error {:?}",
                        code.and_then(|f| std::str::from_utf8(&f[1..]).ok())
                    ));
                }
                return Ok(Some((self.buf[0], body)));
            }
            if let Some(until) = deadline {
                let remaining = until.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(None);
                }
                self.socket.set_read_timeout(Some(remaining)).map_err(msg)?;
            }
            if deadline.is_none() {
                self.socket.set_nonblocking(true).map_err(msg)?;
            }
            let read = self.socket.read(&mut self.buf[self.used..end]);
            if deadline.is_none() {
                self.socket.set_nonblocking(false).map_err(msg)?;
            }
            match read {
                Ok(0) => return Err("postgres closed".into()),
                Ok(n) => self.used += n,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    return Ok(None);
                }
                Err(e) => return Err(msg(e)),
            }
        }
    }
    fn blocking(&mut self) -> Result<(u8, &[u8])> {
        self.frame(Some(Instant::now() + LIMIT))?
            .ok_or_else(|| "postgres timeout".into())
    }
    fn command(&mut self, sql: &str) -> Result<()> {
        self.send(Some(b'Q'), format!("{sql}\0").as_bytes())
    }
    fn query(&mut self, sql: &str) -> Result<Vec<Vec<String>>> {
        self.command(sql)?;
        let mut rows = Vec::new();
        let mut completed = false;
        let mut remaining = BYTES;
        let deadline = Instant::now() + LIMIT;
        for _ in 0..64 {
            let (tag, mut buf) = self
                .frame(Some(deadline))?
                .ok_or("postgres query timeout")?;
            match tag {
                b'D' if !completed => {
                    remaining = remaining
                        .checked_sub(buf.len())
                        .ok_or("postgres result byte limit")?;
                    let n = count(&mut buf)?;
                    require(rows.len() < ROWS && n <= 8, "postgres row count")?;
                    let mut row = Vec::with_capacity(n);
                    for _ in 0..n {
                        let len = usize::try_from(word(&mut buf)?).map_err(msg)?;
                        require(len <= 128, "null or long postgres field")?;
                        row.push(
                            std::str::from_utf8(take(&mut buf, len)?)
                                .map_err(msg)?
                                .to_owned(),
                        );
                    }
                    require(buf.is_empty(), "postgres trailing data")?;
                    rows.push(row);
                }
                b'T' | b'N' | b'S' => (),
                b'C' if !completed => completed = true,
                b'Z' if completed && (buf == b"I" || buf == b"T") => return Ok(rows),
                _ => return Err("unexpected postgres reply".into()),
            }
        }
        Err("postgres result limit".into())
    }
    fn one<const N: usize>(&mut self, sql: &str) -> Result<[String; N]> {
        let mut rows = self.query(sql)?;
        require(rows.len() == 1, "postgres expected one row")?;
        rows.remove(0)
            .try_into()
            .map_err(|_| "postgres column count".into())
    }
}

const COLUMNS: [&[(&str, u32, u32)]; 2] = [
    &[("customer_id", 20, u32::MAX), ("region", 25, u32::MAX)],
    &[
        ("order_id", 20, u32::MAX),
        ("customer_id", 20, u32::MAX),
        ("amount", 1700, 4 + (18 << 16) + 2),
    ],
];
const TABLES: [&str; 2] = ["customers", "orders"];

fn catalog(sql: &mut Connection) -> Result<(String, [u32; 2])> {
    let [db, pubid] = sql.one(
        r#"
        SELECT d.oid,p.oid FROM pg_database d,pg_publication p
        WHERE d.datname=current_database() AND d.datname='postgres'
          AND d.datcollate='C' AND d.datctype='C' AND NOT pg_is_in_recovery()
          AND current_setting('server_version_num')='180007'
          AND current_setting('server_encoding')='UTF8'
          AND current_setting('wal_level')='logical'
          AND current_setting('synchronous_commit')='on'
          AND (SELECT setting::int FROM pg_settings WHERE name='max_slot_wal_keep_size')>0
          AND current_setting('fsync')='on' AND current_setting('full_page_writes')='on'
          AND p.pubname='wfpub' AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
          AND NOT p.puballtables AND NOT p.pubviaroot AND p.pubgencols='n'
          AND NOT EXISTS(SELECT FROM pg_publication_namespace WHERE pnpubid=p.oid)
          AND 2=(SELECT count(*) FROM pg_publication_rel WHERE prpubid=p.oid)"#,
    )?;
    let rows = sql.query(
        r#"
        SELECT c.oid,c.relname,a.attnum,a.attname,a.atttypid,a.atttypmod
        FROM pg_class c JOIN pg_publication_rel pr ON pr.prrelid=c.oid
        JOIN pg_publication p ON p.oid=pr.prpubid
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0
        JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary AND i.indisvalid
        WHERE p.pubname='wfpub' AND pr.prattrs IS NULL AND pr.prqual IS NULL
          AND c.relnamespace='public'::regnamespace AND c.relkind='r' AND c.relpersistence='p'
          AND c.relreplident='f' AND NOT c.relhassubclass AND NOT c.relispartition
          AND c.relnatts=CASE c.relname WHEN 'customers' THEN 2 WHEN 'orders' THEN 3 END
          AND i.indnatts=1 AND i.indkey[0]=1 AND i.indimmediate
          AND a.attnotnull AND NOT a.attisdropped AND a.attgenerated=''
          AND (a.atttypid<>25 OR a.attcollation='"C"'::regcollation)
        ORDER BY c.relname,a.attnum LIMIT 6"#,
    )?;
    let mut rel = [0; 2];
    let mut actual = rows.iter();
    for i in 0..2 {
        for (j, &(name, oid, typmod)) in COLUMNS[i].iter().enumerate() {
            let [id, table, num, attr, ty, tm] = actual
                .next()
                .ok_or("publication schema missing")?
                .as_slice()
            else {
                return Err("publication shape".into());
            };
            if j == 0 {
                rel[i] = id.parse().map_err(msg)?
            }
            require(
                id == &rel[i].to_string()
                    && table == TABLES[i]
                    && num == &(j + 1).to_string()
                    && attr == name
                    && ty == &oid.to_string()
                    && tm == &i32::from_be_bytes(typmod.to_be_bytes()).to_string(),
                "publication schema mismatch",
            )?;
        }
    }
    require(
        actual.next().is_none() && rel[0] != rel[1],
        "publication ambiguity",
    )?;
    Ok((
        format!("postgres:{db}:wfpub:{pubid}:{}:{}:wfslot", rel[0], rel[1]),
        rel,
    ))
}

fn slot(sql: &mut Connection, base: u64, durable: u64, pid: u32) -> Result<u64> {
    let [status] = sql.one(
        "SELECT coalesce((SELECT CASE \
         WHEN invalidation_reason='idle_timeout' THEN 'idle_timeout' \
         WHEN invalidation_reason='wal_removed' THEN 'wal_removed' \
         WHEN invalidation_reason IS NOT NULL THEN 'invalid' \
         WHEN active THEN 'active' ELSE 'present' END FROM pg_replication_slots \
         WHERE slot_name='wfslot'), 'missing')",
    )?;
    match status.as_str() {
        "missing" => return Err("replication slot missing".into()),
        "idle_timeout" => return Err("replication slot invalid: idle_timeout".into()),
        "wal_removed" => return Err("replication slot invalid: wal_removed".into()),
        "invalid" => return Err("replication slot invalid".into()),
        "active" if pid == 0 => return Err("replication slot active".into()),
        "active" | "present" => (),
        _ => return Err("replication slot status".into()),
    }
    let [confirmed, restart, actual] = sql.one(
        "
        SELECT confirmed_flush_lsn,restart_lsn,coalesce(active_pid,0)
        FROM pg_replication_slots WHERE slot_name='wfslot' AND slot_type='logical'
          AND plugin='pgoutput' AND database=current_database() AND NOT temporary
          AND NOT two_phase AND NOT failover AND NOT synced
          AND invalidation_reason IS NULL AND NOT conflicting
          AND wal_status IN ('reserved','extended') AND safe_wal_size>0
          AND active=(active_pid IS NOT NULL)",
    )?;
    let confirmed = lsn(&confirmed)?;
    let restart = lsn(&restart)?;
    require(
        actual == pid.to_string()
            && restart > 0
            && restart <= confirmed
            && base <= confirmed
            && confirmed <= durable,
        "slot active, unavailable or ahead",
    )?;
    Ok(confirmed)
}

struct Startup {
    sql: Connection,
    repl: Connection,
    id: String,
    rel: [u32; 2],
    flush: u64,
}
impl Startup {
    fn connect() -> Result<Self> {
        let mut sql = Connection::connect(false)?;
        let mut repl = Connection::connect(true)?;
        let [sys, tli, pos, db] = repl.one("IDENTIFY_SYSTEM")?;
        let sys = sys.parse::<u64>().map_err(msg)?;
        let tli = tli.parse::<u32>().map_err(msg)?;
        require(sys > 0 && tli > 0 && db == "postgres", "system identity")?;
        sql.query("SET search_path TO pg_catalog")?;
        let (catalog, rel) = catalog(&mut sql)?;
        Ok(Self {
            sql,
            repl,
            id: format!("{sys}:{tli}:{catalog}"),
            rel,
            flush: lsn(&pos)?,
        })
    }

    fn stream(mut self, base: u64, durable: u64) -> Result<Source> {
        let confirmed = slot(&mut self.sql, base, durable, 0)?;
        let request = durable;
        // The test asks PostgreSQL to resend the one committed UPDATE
        // behind lost feedback. Normal recovery never depends on old WAL.
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        let request = if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("redeliver") {
            require(confirmed < durable, "missing redelivery window")?;
            confirmed
        } else {
            request
        };
        let pos = format!("{:X}/{:X}", request >> 32, request & 0xffff_ffff);
        self.repl.command(&format!(
            "START_REPLICATION SLOT wfslot LOGICAL {pos} (\"proto_version\" '1', \"publication_names\" 'wfpub')"
        ))?;
        let (tag, body) = self.repl.blocking()?;
        require(tag == b'W' && body == [0; 3], "START_REPLICATION")?;
        let (schema, rel) = catalog(&mut self.sql)?;
        require(
            self.id.ends_with(&format!(":{schema}:{base}"))
                && rel == self.rel
                && slot(&mut self.sql, base, durable, self.repl.pid)? == confirmed,
            "identity changed through startup",
        )?;
        let mut pending = VecDeque::with_capacity(PENDING);
        pending.push_back(durable);
        Ok(Source {
            control: self.sql,
            conn: self.repl,
            decoder: Decoder {
                rel,
                seen: [false; 2],
                tx: None,
                latest: durable,
                replay: durable > base,
            },
            confirmed: None,
            peak_queued: 1,
            pending,
        })
    }
}

fn cents(text: &str) -> Result<i64> {
    let (whole, frac) = text
        .strip_prefix('-')
        .unwrap_or(text)
        .split_once('.')
        .ok_or("amount scale")?;
    require(
        !whole.is_empty()
            && whole.len() <= 16
            && frac.len() == 2
            && whole
                .bytes()
                .chain(frac.bytes())
                .all(|v| v.is_ascii_digit()),
        "amount shape",
    )?;
    let n = whole.parse::<i128>().map_err(msg)? * 100 + frac.parse::<i128>().map_err(msg)?;
    let ty = DecimalType::new(18, 2).map_err(|_| "decimal type")?;
    let d = Decimal::new(ty, if text.starts_with('-') { -n } else { n })
        .map_err(|_| "amount outside decimal")?;
    d.coefficient().try_into().map_err(msg)
}

fn row(i: usize, fields: &[&str]) -> Result<Row> {
    match (i, fields) {
        (0, [id, region]) if region.len() <= 32 && !region.contains('\0') => {
            Ok(Row::C(id.parse().map_err(msg)?, region.to_string()))
        }
        (1, [id, cust, amt]) => Ok(Row::O(
            id.parse().map_err(msg)?,
            cust.parse().map_err(msg)?,
            cents(amt)?,
        )),
        _ => Err("invalid source row".into()),
    }
}

fn tuple(data: &mut &[u8], i: usize, tag: u8) -> Result<Row> {
    require(
        byte(data)? == tag && count(data)? == COLUMNS[i].len(),
        "full image required",
    )?;
    let mut fields = [""; 3];
    for field in fields.iter_mut().take(COLUMNS[i].len()) {
        require(byte(data)? == b't', "null, unchanged TOAST or binary value")?;
        let n = usize::try_from(word(data)?).map_err(msg)?;
        *field = std::str::from_utf8(take(data, n)?).map_err(msg)?;
    }
    row(i, &fields[..COLUMNS[i].len()])
}

struct Decoder {
    rel: [u32; 2],
    seen: [bool; 2],
    tx: Option<(Tx, u64, u64)>,
    latest: u64,
    // The caller must compare any redelivery to the durable receipt (INV-05).
    replay: bool,
}
impl Decoder {
    fn event(&mut self, mut data: &[u8], wal_end: u64) -> Result<Option<Tx>> {
        let size = data.len();
        let tag = byte(&mut data)?;
        if tag == b'B' {
            let commit = long(&mut data)?;
            let timestamp = long(&mut data)?;
            let xid = word(&mut data)?;
            require(
                self.tx.is_none()
                    && commit != 0
                    && (self.replay || commit >= self.latest)
                    && xid != 0
                    && data.is_empty(),
                "pgoutput BEGIN",
            )?;
            self.tx = Some((
                Tx {
                    xid,
                    lsn: SourceEnd(0),
                    bytes: size,
                    changes: Vec::with_capacity(ROWS),
                },
                commit,
                timestamp,
            ));
            return Ok(None);
        }
        let (tx, commit, time) = self.tx.as_mut().ok_or("pgoutput outside transaction")?;
        tx.bytes = tx
            .bytes
            .checked_add(size)
            .filter(|&n| n <= BYTES)
            .ok_or("transaction bytes")?;
        if tag == b'C' {
            require(
                byte(&mut data)? == 0 && long(&mut data)? == *commit,
                "commit identity",
            )?;
            let end = long(&mut data)?;
            require(
                end > *commit
                    && end == wal_end
                    && (end == self.latest && self.replay
                        || end > self.latest && *commit >= self.latest)
                    && long(&mut data)? == *time
                    && data.is_empty()
                    && !tx.changes.is_empty(),
                "commit boundary",
            )?;
            tx.lsn = SourceEnd(end);
            self.latest = end;
            self.replay = false;
            return Ok(self.tx.take().map(|(tx, _, _)| tx));
        }
        let id = word(&mut data)?;
        let i = self
            .rel
            .iter()
            .position(|&r| r == id)
            .ok_or("unexpected table")?;
        if tag == b'R' {
            require(
                cstr(&mut data)? == "public"
                    && cstr(&mut data)? == TABLES[i]
                    && byte(&mut data)? == b'f'
                    && count(&mut data)? == COLUMNS[i].len(),
                "relation identity",
            )?;
            for &(name, ty, tm) in COLUMNS[i] {
                require(
                    byte(&mut data)? == 1
                        && cstr(&mut data)? == name
                        && word(&mut data)? == ty
                        && word(&mut data)? == tm,
                    "pgoutput schema",
                )?;
            }
            self.seen[i] = true;
        } else {
            require(
                self.seen[i] && matches!(tag, b'I' | b'U' | b'D'),
                "unsupported change",
            )?;
            require(tx.changes.len() < ROWS, "transaction mutation limit")?;
            let old = if tag != b'I' {
                Some(tuple(&mut data, i, b'O')?)
            } else {
                None
            };
            let new = if tag != b'D' {
                Some(tuple(&mut data, i, b'N')?)
            } else {
                None
            };
            let key = |r: &Row| match r {
                Row::C(id, _) | Row::O(id, _, _) => *id,
            };
            if let (Some(a), Some(b)) = (&old, &new) {
                require(key(a) == key(b), "primary key update")?;
            }
            // Preserve each physical mutation in input order for preimage checks.
            tx.changes.push(Change { old, new });
        }
        require(data.is_empty(), "pgoutput trailing bytes")?;
        Ok(None)
    }
}

fn append_snapshot(tx: &mut Tx, i: usize, rows: Vec<Vec<String>>) -> Result<()> {
    for fields in rows {
        require(tx.changes.len() < ROWS, "snapshot count")?;
        // Query parser caps each of the eight fields at 128 bytes.
        let size = fields.iter().map(|s| s.len() + 5).sum::<usize>() + 8;
        tx.bytes = tx
            .bytes
            .checked_add(size)
            .filter(|&n| n <= BYTES)
            .ok_or("snapshot bytes")?;
        let image = row(i, &fields.iter().map(String::as_str).collect::<Vec<_>>())?;
        tx.changes.push(Change {
            old: None,
            new: Some(image),
        });
    }
    Ok(())
}

pub(super) struct Source {
    control: Connection,
    conn: Connection,
    decoder: Decoder,
    confirmed: Option<u64>,
    pending: VecDeque<u64>,
    pub(super) peak_queued: usize,
}
impl Source {
    pub(super) fn bootstrap(pause: impl FnOnce() -> Result<()>) -> Result<(Source, Tx, String)> {
        let mut setup = Startup::connect()?;
        require(
            setup
                .sql
                .query("SELECT 1 FROM pg_replication_slots LIMIT 1")?
                .is_empty(),
            "unexpected slot",
        )?;
        let [name, point, snapshot, plugin] = setup
            .repl
            .one("CREATE_REPLICATION_SLOT wfslot LOGICAL pgoutput EXPORT_SNAPSHOT")?;
        require(
            name == "wfslot"
                && plugin == "pgoutput"
                && !snapshot.is_empty()
                && snapshot.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'),
            "snapshot identity",
        )?;
        let base = lsn(&point)?;
        require(base > 0 && base >= setup.flush, "snapshot point")?;
        setup.id.push_str(&format!(":{base}"));
        setup
            .sql
            .query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
        setup
            .sql
            .query(&format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))?;
        let mut tx = Tx {
            xid: 0,
            lsn: SourceEnd(base),
            bytes: 0,
            changes: Vec::with_capacity(ROWS),
        };
        // Read one too many so a full source cannot silently become a prefix.
        let limit = ROWS + 1;
        let customers = setup.sql.query(&format!(
            "SELECT customer_id, CASE WHEN octet_length(region)<=32 THEN region END
             FROM public.customers ORDER BY customer_id LIMIT {limit}"
        ))?;
        append_snapshot(&mut tx, 0, customers)?;
        pause()?;
        let orders = setup.sql.query(&format!(
            "SELECT order_id, customer_id, amount::text
             FROM public.orders ORDER BY order_id LIMIT {limit}"
        ))?;
        append_snapshot(&mut tx, 1, orders)?;
        setup.sql.query("COMMIT")?;
        let id = setup.id.clone();
        require(id.is_ascii() && id.len() <= 300, "source identity size")?;
        let src = setup.stream(base, base)?;
        Ok((src, tx, id))
    }

    pub(super) fn resume(id: &str, SourceEnd(durable): SourceEnd) -> Result<Source> {
        require(id.is_ascii() && id.len() <= 300, "source identity size")?;
        let (prefix, base) = id.rsplit_once(':').ok_or("source identity")?;
        let base = base.parse::<u64>().map_err(msg)?;
        let mut setup = Startup::connect()?;
        require(
            prefix == setup.id && base > 0 && base <= durable && durable <= setup.flush,
            "source continuity",
        )?;
        setup.id = id.to_owned();
        setup.stream(base, durable)
    }

    pub(super) fn queued(&self) -> usize {
        self.pending.len() + usize::from(self.decoder.tx.is_some())
    }

    // Check retention even while idle. Server-side limits apply independently
    // during process death and blocked I/O.
    pub(super) fn retention(&mut self) -> Result<u64> {
        let [pid, lag] = self.control.one(
            "SELECT active_pid, pg_current_wal_insert_lsn() - restart_lsn
             FROM pg_replication_slots WHERE slot_name='wfslot'
             AND invalidation_reason IS NULL AND safe_wal_size>0
             AND wal_status IN ('reserved','extended')",
        )?;
        let bytes = lag.parse::<u64>().map_err(msg)?;
        require(
            pid == self.conn.pid.to_string() && bytes <= 32 * 1024 * 1024,
            "source retention limit",
        )?;
        Ok(bytes)
    }

    pub(super) fn next(&mut self, timeout_ms: u64) -> Result<Option<Tx>> {
        let confirmed = self.confirmed.ok_or("source boundary not acknowledged")?;
        let deadline = if timeout_ms == 0 {
            None
        } else {
            Some(
                Instant::now()
                    .checked_add(Duration::from_millis(timeout_ms))
                    .ok_or("source timeout")?,
            )
        };
        for _ in 0..64 {
            let frame = self.conn.frame(deadline)?;
            let Some((tag, mut body)) = frame else {
                return Ok(None);
            };
            require(tag == b'd', "replication stopped")?;
            match byte(&mut body)? {
                b'k' => {
                    require(body.len() == 17 && body[16] <= 1, "keepalive shape")?;
                    if body[16] == 1 {
                        self.feedback(confirmed)?;
                        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
                        if std::env::var("ROCKSTREAM_NATIVE_FAULT").as_deref() == Ok("pending") {
                            writeln!(io::stderr(), "KEEPALIVE {confirmed}").map_err(msg)?;
                        }
                    }
                }
                b'w' => {
                    let _start = long(&mut body)?;
                    let end = long(&mut body)?;
                    let _time = long(&mut body)?;
                    let decoded = self.decoder.event(body, end)?;
                    let depth = self.pending.len() + 1;
                    require(depth <= PENDING, "unacknowledged source limit")?;
                    self.peak_queued = self.peak_queued.max(depth);
                    if let Some(tx) = decoded {
                        self.pending.push_back(tx.lsn.0);
                        return Ok(Some(tx));
                    }
                }
                _ => return Err("unexpected replication payload".into()),
            }
        }
        Err("replication frame limit".into())
    }

    // INV-03/05. Only the caller can establish that the next object WAL commit
    // is durable. A requested keepalive cannot consume a queued boundary.
    pub(super) fn ack(&mut self, SourceEnd(lsn): SourceEnd) -> Result<()> {
        require(
            self.pending.front() == Some(&lsn) && self.confirmed.is_none_or(|prior| lsn >= prior),
            "feedback outside complete prefix",
        )?;
        self.feedback(lsn)?;
        self.confirmed = Some(lsn);
        self.pending.pop_front();
        Ok(())
    }

    fn feedback(&mut self, lsn: u64) -> Result<()> {
        let instant = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(msg)?
            .as_micros()
            .checked_sub(946_684_800_000_000)
            .ok_or("feedback time")?;
        let mut payload = [0u8; 34];
        payload[0] = b'r';
        for buf in payload[1..25].as_chunks_mut::<8>().0 {
            buf.copy_from_slice(&lsn.to_be_bytes());
        }
        payload[25..33].copy_from_slice(&i64::try_from(instant).map_err(msg)?.to_be_bytes());
        self.conn.send(Some(b'd'), &payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const BEGIN: &[u8] = b"B\0\0\0\0\0\0\0\x0b\0\0\0\0\0\0\0\0\0\0\0\x05";
    const INSERT: &[u8] = b"I\0\0\0\x01N\0\x02t\0\0\0\x011t\0\0\0\x05North";
    const COMMIT: &[u8] = b"C\0\0\0\0\0\0\0\0\x0b\0\0\0\0\0\0\0\x0c\0\0\0\0\0\0\0\0";

    fn decoder() -> Decoder {
        Decoder {
            rel: [1, 2],
            seen: [true, true],
            tx: None,
            latest: 10,
            replay: false,
        }
    }

    #[test]
    fn exact_images_and_commit_boundary() {
        assert_eq!(cents("-9999999999999999.99"), Ok(-999999999999999999));
        for val in ["NaN", "11.010", "1.0", "10000000000000000.00"] {
            assert!(cents(val).is_err());
        }
        let mut d = decoder();
        assert_eq!(d.event(BEGIN, 0), Ok(None));
        assert_eq!(d.event(INSERT, 0), Ok(None));
        assert!(d.event(COMMIT, 11).is_err());
        assert_eq!(d.latest, 10);
    }

    #[test]
    fn only_first_recovered_delivery_can_repeat_the_end() {
        for latest in [12, 13] {
            let mut d = Decoder {
                latest,
                replay: true,
                ..decoder()
            };
            assert_eq!(d.event(BEGIN, 0), Ok(None));
            assert_eq!(d.event(INSERT, 0), Ok(None));
            let tx = d.event(COMMIT, 12);
            if latest == 12 {
                let tx = tx.unwrap().unwrap();
                assert_eq!((tx.xid, tx.lsn.0), (5, 12));
                assert_eq!(
                    tx.changes,
                    [Change {
                        old: None,
                        new: Some(Row::C(1, "North".into()))
                    }]
                );
                assert!(d.event(BEGIN, 0).is_err());
            } else {
                assert!(tx.is_err());
            }
            assert_eq!(d.latest, latest);
        }
    }

    #[test]
    fn snapshot_and_live_limits_fail_before_exposing_a_prefix() {
        let mut tx = Tx {
            xid: 0,
            lsn: SourceEnd(10),
            bytes: 0,
            changes: vec![],
        };
        let customers = (0..32)
            .map(|id| vec![id.to_string(), "North".into()])
            .collect();
        append_snapshot(&mut tx, 0, customers).unwrap();
        assert!(
            append_snapshot(
                &mut tx,
                1,
                vec![vec!["1".into(), "1".into(), "1.00".into()]]
            )
            .is_err()
        );

        let mut d = decoder();
        assert_eq!(d.event(BEGIN, 0), Ok(None));
        for _ in 0..32 {
            assert_eq!(d.event(INSERT, 0), Ok(None));
        }
        assert!(d.event(INSERT, 0).is_err());
        assert_eq!(d.latest, 10);

        let mut d = decoder();
        assert_eq!(d.event(BEGIN, 0), Ok(None));
        assert_eq!(d.event(&[0; 16384], 0), Err("transaction bytes".into()));
        assert_eq!(d.latest, 10);
    }

    #[test]
    fn partial_keepalive_replies_only_at_the_last_durable_end() {
        let (socket, mut peer) = UnixStream::pair().unwrap();
        peer.set_read_timeout(Some(LIMIT)).unwrap();
        let mut source = Source {
            control: Connection {
                socket: socket.try_clone().unwrap(),
                pid: 1,
                buf: [0; BYTES + 30],
                used: 0,
            },
            conn: Connection {
                socket,
                pid: 1,
                buf: [0; BYTES + 30],
                used: 0,
            },
            decoder: decoder(),
            confirmed: None,
            peak_queued: 1,
            pending: VecDeque::from([10]),
        };
        assert!(source.next(0).is_err());
        let mut response = [0; 39];
        source.ack(SourceEnd(10)).unwrap();
        peer.read_exact(&mut response).unwrap();
        source.pending.extend([12, 15]);
        assert!(source.ack(SourceEnd(15)).is_err());
        peer.write_all(b"d\0").unwrap();
        assert_eq!(source.next(0), Ok(None));
        peer.write_all(b"\0\0\x16k\0\0\0\0\0\0\0\xff\0\0\0\0\0\0\0\0\x01")
            .unwrap();
        assert_eq!(source.next(0), Ok(None));
        peer.read_exact(&mut response).unwrap();
        assert_eq!(&response[..6], b"d\0\0\0\x26r");
        for offset in [6, 14, 22] {
            assert_eq!(&response[offset..offset + 8], &10u64.to_be_bytes());
        }
        assert_eq!(response[38], 0);
        assert_eq!(source.pending, [12, 15]);
        source.ack(SourceEnd(12)).unwrap();
        source.ack(SourceEnd(15)).unwrap();
        assert!(source.ack(SourceEnd(12)).is_err());
        peer.write_all(b"d\x7f\xff\xff\xff").unwrap();
        assert_eq!(source.next(0), Err("postgres frame length".into()));
    }
}
