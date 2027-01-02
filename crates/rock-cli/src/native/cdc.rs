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
const MS147_ROWS: usize = 1_024;
const MS147_ORDER_ROWS: usize = 32;
const SALES128_ORDER_ROWS: usize = 128;
const MS147_CANONICAL_BYTES: usize = 64 << 10;
const MS147_WIRE_BYTES: usize = MS147_CANONICAL_BYTES + 1024;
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
        Self::startup(socket, replication)
    }

    fn startup(socket: UnixStream, replication: bool) -> Result<Self> {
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
                b'R' => return Err("unsupported PostgreSQL authentication".into()),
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
        self.query_bounded(sql, ROWS, BYTES, 64)
    }

    fn query_bounded(
        &mut self,
        sql: &str,
        max_rows: usize,
        max_bytes: usize,
        max_frames: usize,
    ) -> Result<Vec<Vec<String>>> {
        self.command(sql)?;
        let mut rows = Vec::new();
        let mut completed = false;
        let mut remaining = max_bytes;
        let deadline = Instant::now() + LIMIT;
        for _ in 0..max_frames {
            let (tag, mut buf) = self
                .frame(Some(deadline))?
                .ok_or("postgres query timeout")?;
            match tag {
                b'D' if !completed => {
                    remaining = remaining
                        .checked_sub(buf.len())
                        .ok_or("postgres result byte limit")?;
                    let n = count(&mut buf)?;
                    require(rows.len() < max_rows && n <= 8, "postgres row count")?;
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

const NOTE: (&str, u32, u32) = ("note", 25, u32::MAX);

fn fresh_slot(name: &str) -> bool {
    name.strip_prefix("wfslot_").is_some_and(|suffix| {
        suffix.len() == 48
            && suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

// The first mapping is immutable. Later additions advance the mapping at
// their wire boundary, which can lag the live catalog on restart.
pub(super) fn binding(id: &str) -> Result<(u8, &str, &str, u64)> {
    require(id.is_ascii() && id.len() <= 300, "source identity size")?;
    let (version, rest) = id
        .strip_prefix("ms110:")
        .and_then(|v| v.split_once(':'))
        .ok_or("source format")?;
    let (source, base) = rest.rsplit_once(':').ok_or("source identity")?;
    let (origin, name) = source.rsplit_once(':').ok_or("source identity")?;
    let version = match version {
        "1" => 1,
        "2" => 2,
        _ => return Err("source mapping".into()),
    };
    require(name == "wfslot" || fresh_slot(name), "invalid slot name")?;
    let mut fields = origin.split(':');
    let [
        Some(sys),
        Some(tli),
        Some("postgres"),
        Some(db),
        Some("wfpub"),
        Some(publication),
        Some(customers),
        Some(orders),
    ] = std::array::from_fn(|_| fields.next())
    else {
        return Err("source identity".into());
    };
    require(
        fields.next().is_none() && customers != orders,
        "source identity",
    )?;
    for field in [sys, tli, db, publication, customers, orders, base] {
        require(
            field
                .as_bytes()
                .first()
                .is_some_and(|b| matches!(b, b'1'..=b'9'))
                && field.bytes().all(|b| b.is_ascii_digit()),
            "source identity",
        )?;
    }
    sys.parse::<u64>().map_err(msg)?;
    for field in [tli, db, publication, customers, orders] {
        field.parse::<u32>().map_err(msg)?;
    }
    Ok((version, origin, name, base.parse().map_err(msg)?))
}

// The MS-110 additive column can appear before any orders message.
fn catalog_mapping(native: bool, online: bool, attributes: usize) -> Result<u8> {
    if online {
        require(native && attributes == 5, "online source mapping")?;
    }
    Ok(if !native {
        0
    } else if attributes == 6 {
        2
    } else {
        1
    })
}

#[test]
fn online_mapping_is_fixed_even_without_an_orders_event() {
    assert_eq!(catalog_mapping(true, true, 5).unwrap(), 1);
    assert!(catalog_mapping(true, true, 6).is_err());
    assert!(catalog_mapping(false, true, 5).is_err());
    assert_eq!(catalog_mapping(true, false, 6).unwrap(), 2);
    assert_eq!(catalog_mapping(false, false, 5).unwrap(), 0);
}

fn read_catalog(sql: &mut Connection, native: bool) -> Result<(String, [u32; 2], u8)> {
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
        SELECT c.oid,c.relname,a.attnum,a.attname,a.atttypid,a.atttypmod,c.relnatts
        FROM pg_class c JOIN pg_publication_rel pr ON pr.prrelid=c.oid
        JOIN pg_publication p ON p.oid=pr.prpubid
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0
        JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary AND i.indisvalid
        WHERE p.pubname='wfpub' AND pr.prattrs IS NULL AND pr.prqual IS NULL
          AND c.relnamespace='public'::regnamespace AND c.relkind='r' AND c.relpersistence='p'
          AND c.relreplident='f' AND NOT c.relhassubclass AND NOT c.relispartition
          AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhrelid=c.oid)
          AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
          AND i.indnatts=1 AND i.indkey[0]=1 AND i.indimmediate
          AND a.attnotnull=(a.attnum<4) AND NOT a.attisdropped AND a.attgenerated=''
          AND (a.atttypid<>25 OR a.attcollation='"C"'::regcollation)
        ORDER BY c.relname,a.attnum LIMIT 6"#,
    )?;
    let mapping = catalog_mapping(
        native,
        super::online_profile().map_err(msg)? && !super::subscription::enabled(),
        rows.len(),
    )?;
    let mut rel = [0; 2];
    let mut actual = rows.iter();
    for i in 0..2 {
        let note = (i == 1 && mapping == 2).then_some(&NOTE);
        let len = COLUMNS[i].len() + usize::from(note.is_some());
        for (j, &(name, oid, typmod)) in COLUMNS[i].iter().chain(note).enumerate() {
            let [id, table, num, attr, ty, tm, width] = actual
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
                    && width == &len.to_string()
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
    let mut origin = format!("postgres:{db}:wfpub:{pubid}:{}:{}", rel[0], rel[1]);
    if native {
        // AuthenticationOk alone also covers peer. This fixture permits only
        // private Unix sockets with trusted local administration.
        let [sys, tli, trust] = sql.one(
            "SELECT system_identifier,timeline_id,
               current_setting('listen_addresses')='' AND inet_client_addr() IS NULL
               AND EXISTS (SELECT FROM pg_hba_file_rules WHERE type='local' AND auth_method='trust')
               AND NOT EXISTS (SELECT FROM pg_hba_file_rules WHERE error IS NOT NULL
                               OR (type='local' AND auth_method IS DISTINCT FROM 'trust'))
             FROM pg_control_system(),pg_control_checkpoint()",
        )?;
        require(trust == "t", "private PostgreSQL trust required")?;
        origin = format!("{sys}:{tli}:{origin}");
    }
    Ok((origin, rel, mapping))
}

fn catalog(sql: &mut Connection, native: bool) -> Result<(String, [u32; 2], u8)> {
    read_catalog(sql, native).map_err(|e| format!("publication coverage: {e}"))
}

// A failed catalog read, unrecognized slot or competing owner never proves loss.
fn status(sql: &mut Connection, name: &str) -> Result<String> {
    let [status] = sql.one(&format!(
        "SELECT coalesce((SELECT CASE
         WHEN (slot_type='logical' AND plugin='pgoutput' AND database=current_database()
          AND NOT temporary AND NOT two_phase AND NOT failover AND NOT synced
          AND active=(active_pid IS NOT NULL)) IS NOT TRUE THEN 'foreign'
         WHEN active THEN 'active'
         WHEN invalidation_reason IN ('idle_timeout','wal_removed') THEN invalidation_reason
         WHEN invalidation_reason IS NOT NULL THEN 'invalid'
         ELSE 'present' END FROM pg_replication_slots WHERE slot_name='{name}'), 'missing')"
    ))?;
    Ok(status)
}

fn proven_loss(status: &str) -> Result<&'static str> {
    match status {
        "missing" => Ok("missing"),
        "idle_timeout" => Ok("idle_timeout"),
        "wal_removed" => Ok("wal_removed"),
        "active" => Err("replication slot active".into()),
        _ => Err("replication slot loss not established".into()),
    }
}

fn discard_request_slot(name: &str, base: Option<u64>) -> Result<()> {
    require(fresh_slot(name), "invalid request slot")?;
    let mut sql = Connection::connect(false)?;
    match status(&mut sql, name)?.as_str() {
        "missing" => return Ok(()),
        "present" => (),
        _ => return Err("request slot is not safe to discard".into()),
    }
    if let Some(base) = base {
        let [confirmed] = sql.one(&format!(
            "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{name}'"
        ))?;
        require(lsn(&confirmed)? == base, "request slot cut changed")?;
    }
    sql.query(&format!("SELECT pg_drop_replication_slot('{name}')"))?;
    require(status(&mut sql, name)? == "missing", "request slot cleanup")
}

fn lag_bytes(lag: &str) -> Result<u64> {
    let bytes = lag.parse::<u64>().map_err(msg)?;
    require(bytes <= 32 * 1024 * 1024, "source retention limit")?;
    Ok(bytes)
}

fn slot(sql: &mut Connection, name: &str, base: u64, durable: u64, pid: u32) -> Result<u64> {
    let status = status(sql, name)?;
    match status.as_str() {
        "missing" => return Err("replication slot missing".into()),
        "idle_timeout" => return Err("replication slot invalid: idle_timeout".into()),
        "wal_removed" => return Err("replication slot invalid: wal_removed".into()),
        "invalid" => return Err("replication slot invalid".into()),
        "active" if pid == 0 => return Err("replication slot active".into()),
        "active" | "present" => (),
        _ => return Err("replication slot status".into()),
    }
    let [confirmed, restart, actual, lag] = sql.one(&format!(
        "
        SELECT confirmed_flush_lsn,restart_lsn,coalesce(active_pid,0),pg_current_wal_insert_lsn() - restart_lsn
        FROM pg_replication_slots WHERE slot_name='{name}' AND slot_type='logical'
          AND plugin='pgoutput' AND database=current_database() AND NOT temporary
          AND NOT two_phase AND NOT failover AND NOT synced
          AND invalidation_reason IS NULL AND NOT conflicting
          AND wal_status IN ('reserved','extended') AND safe_wal_size>0
          AND active=(active_pid IS NOT NULL)",
    ))?;
    lag_bytes(&lag)?;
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
    origin: String,
    mapping: u8,
    rel: [u32; 2],
    flush: u64,
    slot_name: String,
}
impl Startup {
    fn connect(slot_name: &str, native: bool) -> Result<Self> {
        require(
            slot_name == "wfslot" || native && fresh_slot(slot_name),
            "invalid slot name",
        )?;
        let mut sql = Connection::connect(false)?;
        let mut repl = Connection::connect(true)?;
        let [sys, tli, pos, db] = repl.one("IDENTIFY_SYSTEM")?;
        let sys = sys.parse::<u64>().map_err(msg)?;
        let tli = tli.parse::<u32>().map_err(msg)?;
        require(sys > 0 && tli > 0 && db == "postgres", "system identity")?;
        sql.query("SET search_path TO pg_catalog")?;
        let (schema, rel, mapping) = catalog(&mut sql, native)?;
        let origin = if native {
            require(
                schema.starts_with(&format!("{sys}:{tli}:")),
                "source continuity",
            )?;
            schema
        } else {
            format!("{sys}:{tli}:{schema}")
        };
        Ok(Self {
            sql,
            repl,
            origin,
            mapping,
            rel,
            flush: lsn(&pos)?,
            slot_name: slot_name.to_owned(),
        })
    }

    fn recover(id: &str, durable: u64) -> Result<(Self, u64, u8)> {
        require(id.is_ascii() && id.len() <= 300, "source identity size")?;
        let (version, origin, name, base) = if id.starts_with("ms110:") {
            binding(id)?
        } else {
            let (prefix, base) = id.rsplit_once(':').ok_or("source identity")?;
            let origin = prefix.strip_suffix(":wfslot").ok_or("source identity")?;
            (0, origin, "wfslot", base.parse::<u64>().map_err(msg)?)
        };
        let setup = Self::connect(name, version > 0)?;
        require(
            origin == setup.origin
                && setup.mapping >= version
                && base > 0
                && base <= durable
                && durable <= setup.flush,
            "source continuity",
        )?;
        Ok((setup, base, version))
    }

    fn stream(mut self, id: String, base: u64, durable: u64, version: u8) -> Result<Source> {
        let confirmed = slot(&mut self.sql, &self.slot_name, base, durable, 0)?;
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
            "START_REPLICATION SLOT {} LOGICAL {pos} (\"proto_version\" '1', \"publication_names\" 'wfpub')", self.slot_name
        ))?;
        let (tag, body) = self.repl.blocking()?;
        require(tag == b'W' && body == [0; 3], "START_REPLICATION")?;
        let (schema, rel, mapping) = catalog(&mut self.sql, self.mapping > 0)?;
        require(
            (if mapping == 0 {
                self.origin.ends_with(&format!(":{schema}"))
            } else {
                self.origin == schema
            }) && mapping == self.mapping
                && rel == self.rel
                && slot(&mut self.sql, &self.slot_name, base, durable, self.repl.pid)? == confirmed,
            "identity changed through startup",
        )?;
        let mut pending = VecDeque::with_capacity(PENDING);
        pending.push_back(durable);
        Ok(Source {
            identity: id,
            catalog_mapping: self.mapping,
            slot_name: self.slot_name,
            control: self.sql,
            conn: self.repl,
            decoder: Decoder {
                mapping: version,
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

fn tuple(data: &mut &[u8], i: usize, tag: u8, mapped: bool) -> Result<(Row, Option<String>)> {
    require(
        byte(data)? == tag && count(data)? == COLUMNS[i].len() + usize::from(mapped),
        "full image required",
    )?;
    let mut fields = [""; 3];
    for field in fields.iter_mut().take(COLUMNS[i].len()) {
        require(byte(data)? == b't', "null, unchanged TOAST or binary value")?;
        let n = usize::try_from(word(data)?).map_err(msg)?;
        *field = std::str::from_utf8(take(data, n)?).map_err(msg)?;
    }
    let note = if mapped {
        match byte(data)? {
            b'n' => None,
            b't' => {
                let len = usize::try_from(word(data)?).map_err(msg)?;
                let text = std::str::from_utf8(take(data, len)?).map_err(msg)?;
                require(!text.contains('\0'), "invalid note image")?;
                Some(text.to_owned())
            }
            _ => return Err("missing or invalid note image".into()),
        }
    } else {
        None
    };
    Ok((row(i, &fields[..COLUMNS[i].len()])?, note))
}

struct Decoder {
    mapping: u8,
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
        require(
            matches!(tag, b'R' | b'I' | b'U' | b'D'),
            "unsupported change",
        )?;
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
                    && byte(&mut data)? == b'f',
                "relation identity",
            )?;
            let width = count(&mut data)?;
            let note = i == 1 && width == 4 && self.mapping != 0;
            require(
                width == COLUMNS[i].len() + usize::from(note)
                    && !(i == 1 && self.mapping == 2 && !note),
                "relation identity",
            )?;
            for &(name, ty, tm) in COLUMNS[i].iter().chain(note.then_some(&NOTE)) {
                require(
                    byte(&mut data)? == 1
                        && cstr(&mut data)? == name
                        && word(&mut data)? == ty
                        && word(&mut data)? == tm,
                    "pgoutput schema",
                )?;
            }
            if note && self.mapping == 1 {
                require(
                    !tx.changes
                        .iter()
                        .any(|c| matches!(c.old.as_ref().or(c.new.as_ref()), Some(Row::O(..)))),
                    "mixed order mappings",
                )?;
                self.mapping = 2;
            }
            self.seen[i] = true;
        } else {
            require(self.seen[i], "unsupported change")?;
            require(tx.changes.len() < ROWS, "transaction mutation limit")?;
            let mapped = i == 1 && self.mapping == 2;
            let mut image =
                |kind| tuple(&mut data, i, kind, mapped).map(|(row, note)| (Some(row), note));
            let (old, old_note) = if tag == b'I' {
                (None, None)
            } else {
                image(b'O')?
            };
            let (new, new_note) = if tag == b'D' {
                (None, None)
            } else {
                image(b'N')?
            };
            let note = mapped.then_some((old_note, new_note));
            let key = |r: &Row| match r {
                Row::C(id, _) | Row::O(id, _, _) => *id,
            };
            if let (Some(a), Some(b)) = (&old, &new) {
                require(key(a) == key(b), "primary key update")?;
            }
            // Preserve each physical mutation in input order for preimage checks.
            tx.changes.push(Change { old, new, note });
        }
        require(data.is_empty(), "pgoutput trailing bytes")?;
        Ok(None)
    }
}

#[cfg(test)]
fn append_snapshot(tx: &mut Tx, i: usize, rows: Vec<Vec<String>>) -> Result<()> {
    append_snapshot_for_format(tx, i, rows, super::NativeFormat::Legacy)
}

fn append_snapshot_for_format(
    tx: &mut Tx,
    i: usize,
    rows: Vec<Vec<String>>,
    format: super::NativeFormat,
) -> Result<()> {
    let ms147 = format == super::NativeFormat::Ms147;
    let sales128 = ms147 && super::sales128_profile();
    let max_rows = if ms147 { MS147_ROWS } else { ROWS };
    let max_orders = if sales128 {
        SALES128_ORDER_ROWS
    } else {
        MS147_ORDER_ROWS
    };
    let max_bytes = if ms147 { MS147_CANONICAL_BYTES } else { BYTES };
    let mut orders = if ms147 && i == 1 {
        tx.changes
            .iter()
            .filter(|c| matches!(c.new, Some(Row::O(..))))
            .count()
    } else {
        0
    };
    for fields in rows {
        require(tx.changes.len() < max_rows, "snapshot count")?;
        if ms147 && i == 1 {
            require(orders < max_orders, "snapshot order count")?;
            orders += 1;
        }
        let image = row(i, &fields.iter().map(String::as_str).collect::<Vec<_>>())?;
        let size = if ms147 {
            let encoded = serde_json::to_vec(&image).map_err(msg)?;
            image
                .key()
                .len()
                .checked_add(encoded.len())
                .ok_or("snapshot bytes")?
        } else {
            // Query parser caps each of the eight fields at 128 bytes.
            fields.iter().map(|s| s.len() + 5).sum::<usize>() + 8
        };
        tx.bytes = tx
            .bytes
            .checked_add(size)
            .filter(|&n| n <= max_bytes)
            .ok_or("snapshot bytes")?;
        tx.changes.push(Change {
            note: None,
            old: None,
            new: Some(image),
        });
    }
    Ok(())
}

pub(super) struct Source {
    identity: String,
    catalog_mapping: u8,
    slot_name: String,
    control: Connection,
    conn: Connection,
    decoder: Decoder,
    confirmed: Option<u64>,
    pending: VecDeque<u64>,
    pub(super) peak_queued: usize,
}
pub(super) enum SnapshotPhase {
    CustomerScanComplete,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    SnapshotComplete,
    #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
    StreamStarted,
}

impl Source {
    pub(super) fn incarnation(&self) -> &str {
        &self.identity
    }

    pub(super) fn bootstrap(
        pause: impl FnMut(SnapshotPhase) -> Result<()>,
    ) -> Result<(Source, Tx, String)> {
        Self::snapshot(false, "wfslot", None, super::NativeFormat::Legacy, pause)
    }

    pub(super) fn bootstrap_native_for_format(
        format: super::NativeFormat,
        pause: impl FnMut(SnapshotPhase) -> Result<()>,
    ) -> Result<(Source, Tx, String)> {
        Self::snapshot(true, "wfslot", None, format, pause)
    }

    fn snapshot(
        native: bool,
        slot_name: &str,
        prior: Option<&str>,
        format: super::NativeFormat,
        mut pause: impl FnMut(SnapshotPhase) -> Result<()>,
    ) -> Result<(Source, Tx, String)> {
        let mut setup = Startup::connect(slot_name, native)?;
        let query = if let Some(prior) = prior {
            let (version, origin, old_slot, base) = binding(prior)?;
            require(
                origin == setup.origin
                    && version <= setup.mapping
                    && base <= setup.flush
                    && old_slot != slot_name
                    && fresh_slot(slot_name),
                "source continuity",
            )?;
            proven_loss(&status(&mut setup.sql, old_slot)?)?;
            format!("SELECT 1 FROM pg_replication_slots WHERE slot_name<>'{old_slot}' LIMIT 1")
        } else {
            "SELECT 1 FROM pg_replication_slots LIMIT 1".into()
        };
        require(setup.sql.query(&query)?.is_empty(), "unexpected slot")?;
        let [name, point, snapshot, plugin] = setup.repl.one(&format!(
            "CREATE_REPLICATION_SLOT {slot_name} LOGICAL pgoutput EXPORT_SNAPSHOT"
        ))?;
        // This successful CREATE reply, not the deterministic name, proves ownership.
        let owned_slot = native && prior.is_some() && name == slot_name && plugin == "pgoutput";
        let cleanup_base = lsn(&point).ok();
        let result = (move || -> Result<(Source, Tx, String)> {
            require(
                name == slot_name
                    && plugin == "pgoutput"
                    && !snapshot.is_empty()
                    && snapshot.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'),
                "snapshot identity",
            )?;
            let base = lsn(&point)?;
            require(base > 0 && base >= setup.flush, "snapshot point")?;
            let version = setup.mapping;
            let mut id = format!("{}:{slot_name}:{base}", setup.origin);
            if native {
                id = format!("ms110:{version}:{id}");
                binding(&id)?;
            } else {
                require(id.is_ascii() && id.len() <= 300, "source identity size")?;
            }
            setup
                .sql
                .query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
            setup
                .sql
                .query(&format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))?;
            let ms147 = format == super::NativeFormat::Ms147;
            let sales128 = ms147 && super::sales128_profile();
            let mut tx = Tx {
                xid: 0,
                lsn: SourceEnd(base),
                bytes: 0,
                changes: Vec::with_capacity(if ms147 { MS147_ROWS } else { ROWS }),
            };
            // Read one too many so a full source cannot silently become a prefix.
            let customer_limit = (if ms147 { MS147_ROWS } else { ROWS }) + 1;
            let order_max = if sales128 {
                SALES128_ORDER_ROWS
            } else if ms147 {
                MS147_ORDER_ROWS
            } else {
                ROWS
            };
            let order_limit = order_max + 1;
            let customers_sql = format!(
                "SELECT customer_id, CASE WHEN octet_length(region)<=32 THEN region END
                 FROM public.customers ORDER BY customer_id LIMIT {customer_limit}"
            );
            let customers = if ms147 {
                setup.sql.query_bounded(
                    &customers_sql,
                    MS147_ROWS,
                    MS147_WIRE_BYTES,
                    MS147_ROWS + 32,
                )?
            } else {
                setup.sql.query(&customers_sql)?
            };
            append_snapshot_for_format(&mut tx, 0, customers, format)?;
            pause(SnapshotPhase::CustomerScanComplete)?;
            let orders_sql = format!(
                "SELECT order_id, customer_id, amount::text
                 FROM public.orders ORDER BY order_id LIMIT {order_limit}"
            );
            let orders = if sales128 {
                setup.sql.query_bounded(
                    &orders_sql,
                    SALES128_ORDER_ROWS,
                    MS147_WIRE_BYTES,
                    SALES128_ORDER_ROWS + 32,
                )?
            } else {
                setup.sql.query(&orders_sql)?
            };
            append_snapshot_for_format(&mut tx, 1, orders, format)?;
            setup.sql.query("COMMIT")?;
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            pause(SnapshotPhase::SnapshotComplete)?;
            let src = setup.stream(id.clone(), base, base, version)?;
            #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
            pause(SnapshotPhase::StreamStarted)?;
            Ok((src, tx, id))
        })();
        match result {
            Err(error) if owned_slot => {
                discard_request_slot(slot_name, cleanup_base).map_err(|cleanup| {
                    format!("{error}; failed to clean unselected replacement slot: {cleanup}")
                })?;
                Err(error)
            }
            result => result,
        }
    }

    // The caller owns exclusion, the exact-parent check, loss at the
    // committed cut and proof that this new slot belongs to its request.
    pub(super) fn replacement_snapshot(
        prior: &str,
        slot_name: &str,
        pause: impl FnMut(SnapshotPhase) -> Result<()>,
    ) -> Result<(Source, Tx, String)> {
        Self::snapshot(
            true,
            slot_name,
            Some(prior),
            super::NativeFormat::Legacy,
            pause,
        )
    }

    pub(super) fn loss(
        prior: &str,
        SourceEnd(cut): SourceEnd,
        prior_mapping: u8,
    ) -> Result<&'static str> {
        let (mut setup, _, version) = Startup::recover(prior, cut)?;
        require(
            version > 0 && (version..=setup.mapping).contains(&prior_mapping),
            "source mapping",
        )?;
        proven_loss(&status(&mut setup.sql, &setup.slot_name)?)
    }

    pub(super) fn resume(id: &str, SourceEnd(durable): SourceEnd) -> Result<Source> {
        Startup::recover(id, durable)
            .and_then(|(setup, base, version)| setup.stream(id.to_owned(), base, durable, version))
            .map_err(|e| format!("{e} (last committed cut {durable})"))
    }

    pub(super) fn mapping_version(&self) -> u8 {
        self.decoder.mapping
    }

    // On resume bind the durable wire version before initial feedback.
    pub(super) fn require_mapping(&mut self, prior: u8) -> Result<()> {
        require(
            self.decoder.mapping > 0
                && (self.decoder.mapping..=self.catalog_mapping).contains(&prior),
            "source mapping",
        )?;
        self.decoder.mapping = prior;
        Ok(())
    }

    fn coverage(&mut self) -> Result<()> {
        if self.catalog_mapping != 0 {
            let (current, rel, mapping) = catalog(&mut self.control, true)?;
            let (_, origin, _, _) = binding(self.incarnation())?;
            require(
                origin == current
                    && rel == self.decoder.rel
                    && mapping >= self.catalog_mapping
                    && mapping >= self.mapping_version(),
                "publication coverage",
            )?;
            self.catalog_mapping = mapping;
        }
        Ok(())
    }

    pub(super) fn recheck(&mut self, SourceEnd(cut): SourceEnd) -> Result<()> {
        let (_, _, name, base) = binding(&self.identity)?;
        require(
            self.pending.front() == Some(&cut) || self.confirmed == Some(cut),
            "unknown source boundary",
        )?;
        slot(
            &mut self.control,
            name,
            base,
            self.confirmed.unwrap_or(cut),
            self.conn.pid,
        )?;
        self.coverage()
    }

    pub(super) fn queued(&self) -> usize {
        self.pending.len() + usize::from(self.decoder.tx.is_some())
    }

    // Check retention even while idle. Server-side limits apply independently
    // during process death and blocked I/O.
    pub(super) fn retention(&mut self) -> Result<u64> {
        self.coverage()?;
        let [pid, lag] = self.control.one(&format!(
            "SELECT active_pid, pg_current_wal_insert_lsn() - restart_lsn
             FROM pg_replication_slots WHERE slot_name='{}'
             AND invalidation_reason IS NULL AND safe_wal_size>0
             AND wal_status IN ('reserved','extended')",
            self.slot_name
        ))?;
        require(pid == self.conn.pid.to_string(), "source retention limit")?;
        lag_bytes(&lag)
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
                        self.feedback(confirmed, None)?;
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
                        if self.catalog_mapping != 0 {
                            self.recheck(SourceEnd(confirmed))?;
                        }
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
    pub(super) fn ack(
        &mut self,
        SourceEnd(lsn): SourceEnd,
        deadline: Option<Instant>,
    ) -> Result<()> {
        require(
            self.confirmed.is_none() == deadline.is_some(),
            "initial feedback deadline",
        )?;
        require(
            self.pending.front() == Some(&lsn) && self.confirmed.is_none_or(|prior| lsn >= prior),
            "feedback outside complete prefix",
        )?;
        self.feedback(lsn, deadline)?;
        self.confirmed = Some(lsn);
        self.pending.pop_front();
        Ok(())
    }

    fn feedback(&mut self, lsn: u64, deadline: Option<Instant>) -> Result<()> {
        if self.catalog_mapping != 0 {
            self.recheck(SourceEnd(lsn))?;
        }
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
        if let Some(end) = deadline {
            let remaining = end
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or("activation deadline")?;
            self.conn
                .socket
                .set_write_timeout(Some(remaining.min(LIMIT)))
                .map_err(msg)?;
        }
        self.conn.send(Some(b'd'), &payload)?;
        #[cfg(all(debug_assertions, feature = "test-publication-gate"))]
        if self.confirmed.is_none() && super::step_source_enabled() {
            eprintln!("HIT ms148-source-sent {lsn}");
        }
        if deadline.is_some() {
            self.conn
                .socket
                .set_write_timeout(Some(LIMIT))
                .map_err(msg)?;
        }
        Ok(())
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
            mapping: 0,
            rel: [1, 2],
            seen: [true, true],
            tx: None,
            latest: 10,
            replay: false,
        }
    }

    #[test]
    fn canonical_binding_and_confirmed_loss_only() {
        let origin = "9:2:postgres:4:wfpub:3:1:2";
        let slot = "wfslot_00000000000000010123456789abcdef0123456789abcdef";
        let id = format!("ms110:2:{origin}:{slot}:20");
        assert_eq!(binding(&id).unwrap(), (2, origin, slot, 20));
        assert_eq!(
            binding(&format!("ms110:1:{origin}:wfslot:5")).unwrap(),
            (1, origin, "wfslot", 5)
        );
        for bad in [
            id.replace("ms110:2", "ms110:3"),
            id.replace(":3:1:2:", ":3:2:2:"),
            id.replace(":20", ":020"),
            id.replace(":20", ":0"),
            id.replace("postgres:4", "postgres:4294967296"),
            id.replace("wfpub", "other"),
            id.replace("wfslot_", "slot_"),
            id.replace("abc", "ABC"),
            id.replace("abc", "'--"),
            id.replace("abc", "ab"),
            id.replace("abc", "abcd"),
            format!("{id}:1"),
        ] {
            assert!(binding(&bad).is_err());
        }
        for reason in ["missing", "idle_timeout", "wal_removed"] {
            assert_eq!(proven_loss(reason).unwrap(), reason);
        }
        for reason in ["present", "active", "invalid", "foreign", "42501", ""] {
            assert!(proven_loss(reason).is_err());
        }
        assert_eq!(lag_bytes("33554432"), Ok(32 << 20));
        assert!(lag_bytes("33554433").is_err());
    }

    #[test]
    fn authentication_challenge_never_writes_credentials() {
        for request in [3, 5, 10] {
            let (client, mut peer) = UnixStream::pair().unwrap();
            peer.set_read_timeout(Some(LIMIT)).unwrap();
            peer.write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, request])
                .unwrap();
            assert!(matches!(Connection::startup(client, true), Err(e)
                if e == "unsupported PostgreSQL authentication"));
            let mut sent = vec![];
            peer.read_to_end(&mut sent).unwrap();
            assert_eq!(
                u32::from_be_bytes(sent[..4].try_into().unwrap()) as usize,
                sent.len()
            );
        }
    }

    #[test]
    fn slot_confirmation_and_retention_fence_the_stream() {
        fn check(
            status: &str,
            confirmed: &str,
            restart: &str,
            pid: &str,
            lag: &str,
        ) -> Result<u64> {
            let (socket, mut peer) = UnixStream::pair().unwrap();
            let mut control = Connection {
                socket,
                pid: 1,
                buf: [0; BYTES + 30],
                used: 0,
            };
            for fields in [&[status][..], &[confirmed, restart, pid, lag][..]] {
                let mut body = (fields.len() as u16).to_be_bytes().to_vec();
                for field in fields {
                    body.extend_from_slice(&(field.len() as u32).to_be_bytes());
                    body.extend_from_slice(field.as_bytes());
                }
                peer.write_all(b"D").unwrap();
                peer.write_all(&((body.len() + 4) as u32).to_be_bytes())
                    .unwrap();
                peer.write_all(&body).unwrap();
                peer.write_all(b"C\0\0\0\x04Z\0\0\0\x05I").unwrap();
            }
            slot(&mut control, "wfslot", 10, 12, 2)
        }
        assert_eq!(check("active", "0/C", "0/A", "2", "33554432"), Ok(12));
        assert!(check("active", "0/D", "0/A", "2", "1").is_err());
        assert!(check("active", "0/9", "0/8", "2", "1").is_err());
        assert!(check("active", "0/C", "0/D", "2", "1").is_err());
        assert!(check("active", "0/C", "0/A", "3", "1").is_err());
        assert!(check("active", "0/C", "0/A", "2", "33554433").is_err());
        assert_eq!(
            check("missing", "0/C", "0/A", "2", "1"),
            Err("replication slot missing".into())
        );
    }

    #[test]
    fn nullable_order_mapping_is_one_way_and_charged() {
        let mut base = b"R\0\0\0\x02public\0orders\0f\0\x03".to_vec();
        for (name, oid, typmod) in [
            ("order_id", 20u32, -1i32),
            ("customer_id", 20, -1),
            ("amount", 1700, 1_179_654),
        ] {
            base.push(1);
            base.extend_from_slice(name.as_bytes());
            base.push(0);
            base.extend_from_slice(&oid.to_be_bytes());
            base.extend_from_slice(&typmod.to_be_bytes());
        }
        let mut extended = base.clone();
        extended[21] = 4;
        extended.extend_from_slice(b"\x01note\0\0\0\0\x19\xff\xff\xff\xff");
        let insert = b"I\0\0\0\x02N\0\x04t\0\0\0\x011t\0\0\0\x012t\0\0\0\x041.00";
        for note in [&b"n"[..], &b"t\0\0\0\x02ok"[..]] {
            let mut d = Decoder {
                mapping: 1,
                ..decoder()
            };
            d.event(BEGIN, 0).unwrap();
            d.event(&base, 0).unwrap();
            d.event(&extended, 0).unwrap();
            d.event(&[&insert[..], note].concat(), 0).unwrap();
            let tx = d.event(COMMIT, 12).unwrap().unwrap();
            assert_eq!(tx.changes[0].new, Some(Row::O(1, 2, 100)));
            assert_eq!(
                tx.bytes,
                BEGIN.len()
                    + base.len()
                    + extended.len()
                    + insert.len()
                    + note.len()
                    + COMMIT.len()
            );
            assert_eq!(d.mapping, 2);
        }
        let decoded = |text: &[u8]| {
            let mut d = Decoder {
                mapping: 2,
                ..decoder()
            };
            d.event(BEGIN, 0).unwrap();
            d.event(&[&insert[..], b"t\0\0\0\x02", text].concat(), 0)
                .unwrap();
            d.event(COMMIT, 12).unwrap().unwrap().changes
        };
        assert_ne!(decoded(b"ok"), decoded(b"no"));
        let mut mixed = Decoder {
            mapping: 1,
            ..decoder()
        };
        mixed.event(BEGIN, 0).unwrap();
        let mut prior = insert.to_vec();
        prior[7] = 3;
        mixed.event(&prior, 0).unwrap();
        assert_eq!(
            mixed.event(&extended, 0),
            Err("mixed order mappings".into())
        );
        assert_eq!(mixed.latest, 10);

        // An UPDATE without the old tuple may never advance the certified end.
        for tag in *b"NK" {
            let mut missing = decoder();
            missing.event(BEGIN, 0).unwrap();
            let mut update = insert.to_vec();
            update[0] = b'U';
            update[5] = tag;
            assert_eq!(missing.event(&update, 0), Err("full image required".into()));
            assert_eq!(missing.latest, 10);
        }

        let mut update = b"U\0\0\0\x02O".to_vec();
        update.extend_from_slice(&insert[6..]);
        update.extend_from_slice(b"t\0\0\0\x03old");
        update.extend_from_slice(&insert[5..]);
        update.push(b'n');
        let mut d = Decoder {
            mapping: 2,
            ..decoder()
        };
        d.event(BEGIN, 0).unwrap();
        d.event(&update, 0).unwrap();
        let tx = d.event(COMMIT, 12).unwrap().unwrap();
        assert_eq!(tx.changes[0].note, Some((Some("old".into()), None)));
        for (mapping, relation) in [(0, &extended), (2, &base)] {
            let mut d = Decoder {
                mapping,
                ..decoder()
            };
            d.event(BEGIN, 0).unwrap();
            assert!(d.event(relation, 0).is_err());
            assert_eq!(d.latest, 10);
        }
        let mut wrong = extended;
        wrong[23] = b'x';
        for event in [
            wrong,
            [&insert[..], b"u"].concat(),
            b"T\0\0\0\x01".to_vec(),
            b"U\0\0\0\x02N\0\x04".to_vec(),
        ] {
            let mut d = Decoder {
                mapping: 2,
                ..decoder()
            };
            d.event(BEGIN, 0).unwrap();
            assert!(d.event(&event, 0).is_err());
            assert_eq!(d.latest, 10);
        }
    }

    #[test]
    fn exact_images_and_commit_boundary() {
        assert_eq!(cents("90071992547409.93"), Ok(9007199254740993));
        assert_eq!(cents("90071992547409.92"), Ok(9007199254740992));
        assert_eq!(cents("-90071992547409.92"), Ok(-9007199254740992));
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
                        note: None,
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
    fn transaction_byte_limit_includes_commit_without_advancing_on_excess() {
        // Repeated valid Relation frames isolate aggregate decoder admission
        // from the independent per-image and per-message limits.
        let relation = b"R\0\0\0\x01public\0customers\0f\0\x02\x01customer_id\0\0\0\0\x14\xff\xff\xff\xff\x01region\0\0\0\0\x19\xff\xff\xff\xff";
        assert_eq!(relation.len(), 62);
        for extra in [0u8, 1] {
            let mut d = decoder();
            assert_eq!(d.event(BEGIN, 0), Ok(None));
            for _ in 0..263 {
                assert_eq!(d.event(relation, 0), Ok(None));
            }
            let mut insert = INSERT[..INSERT.len() - 6].to_owned();
            insert.push(12 + extra);
            insert.extend_from_slice(&b"ABCDEFGHIJKLM"[..usize::from(12 + extra)]);
            assert_eq!(d.event(&insert, 0), Ok(None));
            assert_eq!(
                d.tx.as_ref().unwrap().0.bytes + COMMIT.len(),
                16_384 + usize::from(extra)
            );
            let committed = d.event(COMMIT, 12);
            if extra == 0 {
                assert_eq!(committed.unwrap().unwrap().bytes, 16_384);
                assert_eq!(d.latest, 12);
            } else {
                assert_eq!(committed, Err("transaction bytes".into()));
                assert_eq!(d.latest, 10);
            }
        }
    }

    #[test]
    fn partial_keepalive_replies_only_at_the_last_durable_end() {
        let (socket, mut peer) = UnixStream::pair().unwrap();
        peer.set_read_timeout(Some(LIMIT)).unwrap();
        let mut source = Source {
            identity: "test".into(),
            catalog_mapping: 0,
            slot_name: "wfslot".into(),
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
        assert!(source.ack(SourceEnd(10), None).is_err());
        assert_eq!(
            source.ack(SourceEnd(10), Some(Instant::now())),
            Err("activation deadline".into())
        );
        assert_eq!(source.pending, [10]);
        assert_eq!(source.confirmed, None);
        peer.set_nonblocking(true).unwrap();
        assert_eq!(
            peer.read(&mut response).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        peer.set_nonblocking(false).unwrap();
        source
            .ack(SourceEnd(10), Some(Instant::now() + LIMIT))
            .unwrap();
        peer.read_exact(&mut response).unwrap();
        source.pending.extend([12, 15]);
        assert!(source.ack(SourceEnd(15), None).is_err());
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
        source.ack(SourceEnd(12), None).unwrap();
        source.ack(SourceEnd(15), None).unwrap();
        assert!(source.ack(SourceEnd(12), None).is_err());
        peer.write_all(b"d\x7f\xff\xff\xff").unwrap();
        assert_eq!(source.next(0), Err("postgres frame length".into()));
    }

    fn write_pg_frame(stream: &mut UnixStream, tag: u8, body: &[u8]) {
        let len = u32::try_from(body.len() + 4).unwrap();
        stream.write_all(&[tag]).unwrap();
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(body).unwrap();
    }

    fn write_data_row(stream: &mut UnixStream, fields: &[&str]) {
        let mut body = Vec::new();
        body.extend_from_slice(&(u16::try_from(fields.len()).unwrap()).to_be_bytes());
        for field in fields {
            body.extend_from_slice(&(i32::try_from(field.len()).unwrap()).to_be_bytes());
            body.extend_from_slice(field.as_bytes());
        }
        write_pg_frame(stream, b'D', &body);
    }

    fn queue_active_slot_and_catalog(sql: &mut UnixStream) {
        let mut reply = |rows: &[&[&str]]| {
            for row in rows {
                write_data_row(sql, row);
            }
            write_pg_frame(sql, b'C', b"SELECT\0");
            write_pg_frame(sql, b'Z', b"I");
        };
        reply(&[&["active"]]);
        reply(&[&["0/A", "0/9", "3", "4"]]);
        reply(&[&["4", "3"]]);
        reply(&[
            &["1", "customers", "1", "customer_id", "20", "-1", "2"],
            &["1", "customers", "2", "region", "25", "-1", "2"],
            &["2", "orders", "1", "order_id", "20", "-1", "3"],
            &["2", "orders", "2", "customer_id", "20", "-1", "3"],
            &["2", "orders", "3", "amount", "1700", "1179654", "3"],
        ]);
        reply(&[&["9", "2", "t"]]);
    }

    #[test]
    fn native_feedback_rechecks_slot_owner_after_takeover() {
        fn connection(pid: u32) -> (Connection, UnixStream) {
            let (socket, peer) = UnixStream::pair().unwrap();
            socket.set_write_timeout(Some(LIMIT)).unwrap();
            peer.set_write_timeout(Some(LIMIT)).unwrap();
            peer.set_read_timeout(Some(LIMIT)).unwrap();
            (
                Connection {
                    socket,
                    pid,
                    buf: [0; BYTES + 30],
                    used: 0,
                },
                peer,
            )
        }

        // Replay one attempt at a time against the same post-takeover slot
        // (PID 3). Exclusion of real predecessors remains a supervisor duty.
        for pid in [2, 3] {
            for (confirmed, keepalive) in [(None, false), (Some(10), false), (Some(10), true)] {
                let (control, mut sql) = connection(1);
                let (conn, mut peer) = connection(pid);
                queue_active_slot_and_catalog(&mut sql);
                let mut source = Source {
                    identity: "ms110:1:9:2:postgres:4:wfpub:3:1:2:wfslot:10".into(),
                    catalog_mapping: 1,
                    slot_name: "wfslot".into(),
                    control,
                    conn,
                    decoder: Decoder {
                        mapping: 1,
                        latest: 12,
                        replay: confirmed.is_none(),
                        seen: [confirmed.is_some(); 2],
                        ..decoder()
                    },
                    confirmed,
                    peak_queued: 1,
                    pending: VecDeque::from([12]),
                };
                let result = if keepalive {
                    write_pg_frame(&mut peer, b'd', b"k\0\0\0\0\0\0\0\x0d\0\0\0\0\0\0\0\0\x01");
                    source.next(0).map(|tx| assert!(tx.is_none()))
                } else {
                    let deadline = confirmed.is_none().then(|| Instant::now() + LIMIT);
                    source.ack(SourceEnd(12), deadline)
                };
                if pid == 2 {
                    assert_eq!(result, Err("slot active, unavailable or ahead".into()));
                } else {
                    result.unwrap();
                    let mut frame = [0; 39];
                    peer.read_exact(&mut frame).unwrap();
                    assert_eq!(&frame[..6], b"d\0\0\0\x26r");
                    let end = if keepalive { 10_u64 } else { 12_u64 };
                    for offset in [6, 14, 22] {
                        assert_eq!(&frame[offset..offset + 8], &end.to_be_bytes());
                    }
                    assert_eq!(frame[38], 0);
                }
                if pid == 2 || keepalive {
                    assert_eq!(source.confirmed, confirmed);
                    assert_eq!(source.pending, [12]);
                } else {
                    assert_eq!(source.confirmed, Some(12));
                    assert!(source.pending.is_empty());
                }
                drop(source);
                assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            }
        }
    }

    #[test]
    fn ms147_cdc_snapshot_bounds_and_legacy_query_isolation() {
        // 1. append_snapshot_for_format(Ms147) admits exact 1,024 rows (992 C + 32 O)
        // and refuses 1,025th row, 33rd order, and 65,537th canonical byte.
        let mut tx = Tx {
            xid: 0,
            lsn: SourceEnd(10),
            bytes: 0,
            changes: vec![],
        };
        let customers: Vec<Vec<String>> = (0..992)
            .map(|id| vec![id.to_string(), format!("R{id:031}")])
            .collect();
        let orders: Vec<Vec<String>> = (0..32)
            .map(|id| vec![(10_000 + id).to_string(), id.to_string(), "2.00".into()])
            .collect();
        append_snapshot_for_format(&mut tx, 0, customers, crate::native::NativeFormat::Ms147)
            .unwrap();
        append_snapshot_for_format(&mut tx, 1, orders, crate::native::NativeFormat::Ms147).unwrap();
        assert_eq!(tx.changes.len(), 1_024);
        assert!(tx.bytes <= MS147_CANONICAL_BYTES);

        // 1,025th row refused.
        assert_eq!(
            append_snapshot_for_format(
                &mut tx,
                0,
                vec![vec!["9999".into(), "North".into()]],
                crate::native::NativeFormat::Ms147,
            ),
            Err("snapshot count".into())
        );

        // 33rd order refused even when total rows < 1,024.
        let mut order_tx = Tx {
            xid: 0,
            lsn: SourceEnd(10),
            bytes: 0,
            changes: vec![],
        };
        let too_many_orders: Vec<Vec<String>> = (0..33)
            .map(|id| vec![(20_000 + id).to_string(), "0".into(), "1.00".into()])
            .collect();
        assert_eq!(
            append_snapshot_for_format(
                &mut order_tx,
                1,
                too_many_orders,
                crate::native::NativeFormat::Ms147,
            ),
            Err("snapshot order count".into())
        );

        // Canonical 65,536-byte exact vs 65,537-byte refused.
        let escaped_region = "\u{1}".repeat(32);
        let mut byte_tx = Tx {
            xid: 0,
            lsn: SourceEnd(10),
            bytes: 0,
            changes: vec![],
        };
        let heavy_customers: Vec<Vec<String>> = (0..992)
            .map(|id| vec![id.to_string(), escaped_region.clone()])
            .collect();
        assert_eq!(
            append_snapshot_for_format(
                &mut byte_tx,
                0,
                heavy_customers,
                crate::native::NativeFormat::Ms147,
            ),
            Err("snapshot bytes".into())
        );

        // 2. Wire-level query_bounded admits 992 customers on MS-147 snapshot bounds
        // while ordinary non-snapshot Connection::query() still rejects 33 rows.
        let (client, mut server) = UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let handle = std::thread::spawn(move || {
            let mut req = [0u8; 64];
            let _ = server.read(&mut req).unwrap();
            for id in 0..992 {
                let id_s = id.to_string();
                let region = format!("R{:031}", id % 16);
                write_data_row(&mut server, &[&id_s, &region]);
            }
            write_pg_frame(&mut server, b'C', b"SELECT 992\0");
            write_pg_frame(&mut server, b'Z', b"I");
            let _ = done_rx.recv();
        });
        let mut conn = Connection {
            socket: client,
            pid: 1,
            buf: [0; BYTES + 30],
            used: 0,
        };
        let rows = conn
            .query_bounded("SELECT 1", MS147_ROWS, MS147_WIRE_BYTES, MS147_ROWS + 32)
            .unwrap();
        let _ = done_tx.send(());
        handle.join().unwrap();
        assert_eq!(rows.len(), 992);

        // Non-snapshot Connection::query() rejects 33 rows (preserves legacy 32-row guard).
        let (client, mut server) = UnixStream::pair().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let handle = std::thread::spawn(move || {
            let mut req = [0u8; 64];
            let _ = server.read(&mut req).unwrap();
            for id in 0..33 {
                let id_s = id.to_string();
                write_data_row(&mut server, &[&id_s, "N"]);
            }
            write_pg_frame(&mut server, b'C', b"SELECT 33\0");
            write_pg_frame(&mut server, b'Z', b"I");
            let _ = done_rx.recv();
        });
        let mut conn = Connection {
            socket: client,
            pid: 1,
            buf: [0; BYTES + 30],
            used: 0,
        };
        assert_eq!(conn.query("SELECT 1"), Err("postgres row count".into()));
        let _ = done_tx.send(());
        let _ = handle.join();
    }
}
