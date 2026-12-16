//! Bounded PostgreSQL 18 pgoutput ingress for the local W1-G profile.
//!
//! The slot bootstrap and authentication sequence is adapted from
//! `crates/rockstream-connectors/src/postgres_cdc.rs` at Rockstream v1 commit
//! `d3f973a84f4263bedd6505039d7f469d4708c478` (Apache-2.0). This slice keeps
//! only exported-snapshot startup and complete pgoutput transactions.

use bytes::{BufMut, BytesMut};
use postgres_protocol::{
    authentication::{md5_hash, sasl},
    message::{backend::Message, frontend},
};
use rock_core::{
    RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_meta::{
    ClientGeneration, ClientId, DurableError, PkChange, PrimaryKey, RelationSchema, SourcePosition,
    SourceTransactionIdentity,
};
use rock_runtime::{AcceptResult, RuntimeError};
use rock_server::{ServerError, SourceAdmissionHandle};
use std::{
    collections::{BTreeMap, HashMap},
    error::Error,
    io,
    net::IpAddr,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};
#[cfg(feature = "test-publication-gate")]
use std::{path::PathBuf, time::Duration};
#[cfg(feature = "test-publication-gate")]
use tokio::time::sleep;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::fallible_iterator::FallibleIterator;
use tokio_postgres::{Config as PgConfig, IsolationLevel, NoTls};

const SOURCE_URL_ENV: &str = "ROCKSTREAM_POSTGRES_SOURCE_URL";
const PUBLICATION_ENV: &str = "ROCKSTREAM_POSTGRES_PUBLICATION";
const SOURCE_GENERATION: ClientGeneration = ClientGeneration(1);
const MAX_TRANSACTION_CHANGES: usize = 32;
const MAX_TRANSACTION_BYTES: usize = 64 * 1024;
const MAX_FRAME_BYTES: usize = MAX_TRANSACTION_BYTES + 64;
const MAX_REGION_BYTES: usize = 4096;
const POSTGRES_EPOCH_UNIX_SECONDS: u64 = 946_684_800;
type SourceColumn = (
    String,
    String,
    String,
    Option<i32>,
    Option<i32>,
    String,
    String,
);

#[derive(Clone)]
pub struct Config {
    connection: PgConfig,
    publication: String,
}

impl Config {
    pub fn from_env() -> Result<Option<Self>, Box<dyn Error>> {
        let url = std::env::var(SOURCE_URL_ENV).ok();
        let publication = std::env::var(PUBLICATION_ENV).ok();
        let (url, publication) = match (url, publication) {
            (None, None) => return Ok(None),
            (Some(url), Some(publication)) => (url, publication),
            _ => {
                return Err(invalid(
                    "configure both PostgreSQL source URL and publication",
                ));
            }
        };
        if url.len() > 2048 || !valid_identifier(&publication) {
            return Err(invalid("invalid PostgreSQL source configuration"));
        }
        let connection =
            PgConfig::from_str(&url).map_err(|_| invalid("invalid PostgreSQL source URL"))?;
        if connection.get_ssl_mode() != SslMode::Disable
            || connection.get_hosts().len() != 1
            || connection.get_ports().len() != 1
            || !connection.get_user().is_some_and(|user| !user.is_empty())
            || !connection
                .get_dbname()
                .is_some_and(|database| !database.is_empty())
        {
            return Err(invalid(
                "the bounded W1-G source currently requires one loopback host, user, database, and sslmode=disable",
            ));
        }
        let Host::Tcp(host) = &connection.get_hosts()[0] else {
            return Err(invalid("PostgreSQL source requires a loopback TCP host"));
        };
        if host != "localhost"
            && !host
                .parse::<IpAddr>()
                .is_ok_and(|address| address.is_loopback())
        {
            return Err(invalid(
                "PostgreSQL source must be loopback for this profile",
            ));
        }
        Ok(Some(Self {
            connection,
            publication,
        }))
    }
}

pub struct Stream {
    socket: TcpStream,
    source: ClientId,
    last_acknowledged: u64,
    schemas: [RelationSchema; 2],
    relations: HashMap<u32, Relation>,
    transaction: Option<Transaction>,
}

struct Transaction {
    xid: u32,
    bytes: usize,
    changes: BTreeMap<PrimaryKey, (Option<Row>, Option<Row>)>,
}

#[derive(Clone)]
struct Relation {
    relation_id: RelationId,
    name: String,
    columns: Vec<(String, u32, i32)>,
}

enum Event {
    Begin(u32),
    Relation(u32, String, String, u8, Vec<(String, u32, i32)>),
    Insert(u32, Vec<Option<String>>),
    Update(u32, Vec<Option<String>>, Vec<Option<String>>),
    Delete(u32, Vec<Option<String>>),
    Commit(u32, u64),
}

pub async fn start(
    config: Config,
    admission: &SourceAdmissionHandle,
    schemas: [RelationSchema; 2],
) -> Result<Stream, Box<dyn Error>> {
    let (mut client, connection) = config.connection.connect(NoTls).await?;
    eprintln!("PostgreSQL source connected");
    let sql_task = tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("PostgreSQL source SQL connection ended: {error}");
        }
    });
    let version: i32 = client
        .query_one("SHOW server_version_num", &[])
        .await?
        .get::<_, String>(0)
        .parse()?;
    if !(180000..180100).contains(&version) {
        sql_task.abort();
        return Err(invalid("the W1-G PostgreSQL source requires PostgreSQL 18"));
    }
    let wal_level: String = client.query_one("SHOW wal_level", &[]).await?.get(0);
    if wal_level != "logical" {
        sql_task.abort();
        return Err(invalid("PostgreSQL wal_level must be logical"));
    }
    validate_publication(&client, &config.publication).await?;
    validate_source_tables(&client).await?;
    eprintln!("PostgreSQL source schema and publication validated");
    let database_oid: u32 = client
        .query_one(
            "SELECT oid FROM pg_database WHERE datname = current_database()",
            &[],
        )
        .await?
        .get(0);

    let mut replication = Replication::connect(&config.connection).await?;
    let system_identifier = replication.identify_system().await?;
    let source = ClientId((u128::from(system_identifier) << 32) | u128::from(database_oid));
    let slot = format!("rockstream_w1g_{system_identifier:016x}_{database_oid:08x}");
    admission
        .register_generation(source, SOURCE_GENERATION)
        .await?;
    let accepted = admission
        .latest_accepted_source_transaction(source, SOURCE_GENERATION)
        .await?;
    let slot_state = read_slot(&client, &slot).await?;
    let (start_lsn, last_durable, last_acknowledged) = match (accepted, slot_state) {
        (None, None) => {
            let (consistent_lsn, snapshot) = replication.create_slot(&slot).await?;
            eprintln!("PostgreSQL source exported snapshot lsn={consistent_lsn:016X}");
            let changes = read_snapshot(&mut client, &snapshot, &schemas).await?;
            eprintln!("PostgreSQL source snapshot rows={}", changes.len());
            let identity = SourceTransactionIdentity {
                source,
                incarnation: SOURCE_GENERATION,
                commit_position: SourcePosition(consistent_lsn),
            };
            accept_and_publish(admission, identity, &schemas, changes).await?;
            eprintln!("PostgreSQL source snapshot durably admitted and published");
            (consistent_lsn, consistent_lsn, consistent_lsn)
        }
        (Some(cursor), Some(slot_state)) => {
            if slot_state.active {
                return Err(invalid(
                    "the Rockstream PostgreSQL replication slot is already active",
                ));
            }
            if slot_state
                .confirmed_flush
                .is_some_and(|lsn| lsn > cursor.commit_position.0)
            {
                return Err(invalid(
                    "PostgreSQL slot feedback is ahead of Rockstream durable source admission",
                ));
            }
            let start_lsn = slot_state
                .confirmed_flush
                .or(slot_state.restart)
                .ok_or_else(|| invalid("PostgreSQL slot has no recoverable WAL position"))?;
            (
                start_lsn,
                cursor.commit_position.0,
                slot_state.confirmed_flush.unwrap_or(start_lsn),
            )
        }
        (None, Some(_)) => {
            return Err(invalid(
                "a PostgreSQL slot exists without a durable Rockstream snapshot; inspect and reset the task-owned slot explicitly",
            ));
        }
        (Some(_), None) => {
            return Err(invalid(
                "the durable PostgreSQL source cursor exists but its slot is missing; source WAL cannot be certified",
            ));
        }
    };
    drop(client);
    sql_task.abort();
    eprintln!("PostgreSQL source starting logical replication lsn={start_lsn:016X}");
    replication
        .start_replication(&slot, start_lsn, &config.publication)
        .await?;
    eprintln!(
        "PostgreSQL source ready source={:032x} slot={slot} durable_lsn={last_durable:016X} feedback_lsn={last_acknowledged:016X}",
        source.0
    );
    Ok(Stream {
        socket: replication.socket,
        source,
        last_acknowledged,
        schemas,
        relations: HashMap::new(),
        transaction: None,
    })
}

impl Stream {
    pub async fn run(mut self, admission: &SourceAdmissionHandle) -> Result<(), Box<dyn Error>> {
        #[cfg(feature = "test-publication-gate")]
        pause_source_stream_for_test().await?;
        loop {
            let (tag, body) = read_frame(&mut self.socket, MAX_FRAME_BYTES).await?;
            if tag != b'd' {
                if tag == b'E' {
                    return Err(invalid(&backend_error(&body)));
                }
                return Err(invalid("unexpected PostgreSQL logical replication frame"));
            }
            match body.first().copied() {
                Some(b'w') => self.apply_xlog_data(admission, &body).await?,
                Some(b'k') => self.reply_keepalive(&body).await?,
                _ => return Err(invalid("unsupported PostgreSQL replication payload")),
            }
        }
    }

    async fn apply_xlog_data(
        &mut self,
        admission: &SourceAdmissionHandle,
        body: &[u8],
    ) -> Result<(), Box<dyn Error>> {
        if body.len() < 25 {
            return Err(invalid("truncated PostgreSQL XLogData frame"));
        }
        let payload = &body[25..];
        let wal_end = u64::from_be_bytes(body[9..17].try_into()?);
        let event = decode_event(&mut self.transaction, payload)?;
        match event {
            Event::Begin(xid) => {
                self.transaction = Some(Transaction {
                    xid,
                    bytes: payload.len(),
                    changes: BTreeMap::new(),
                });
            }
            Event::Relation(id, namespace, name, replica_identity, columns) => {
                let relation =
                    relation_for(&self.schemas, &namespace, &name, replica_identity, columns)?;
                if !self.relations.contains_key(&id) && self.relations.len() >= 2 {
                    return Err(invalid("pgoutput has more relations than the W1-G profile"));
                }
                self.relations.insert(id, relation);
                account_bytes(
                    self.transaction
                        .as_mut()
                        .ok_or_else(|| invalid("pgoutput RELATION outside transaction"))?,
                    payload.len(),
                )?;
            }
            Event::Insert(id, values) => {
                self.add_change(id, None, Some(values), payload.len())?;
            }
            Event::Update(id, before, after) => {
                self.add_change(id, Some(before), Some(after), payload.len())?;
            }
            Event::Delete(id, before) => {
                self.add_change(id, Some(before), None, payload.len())?;
            }
            Event::Commit(xid, end_lsn) => {
                let mut transaction = self
                    .transaction
                    .take()
                    .filter(|transaction| transaction.xid == xid)
                    .ok_or_else(|| {
                        invalid("PostgreSQL commit does not match active transaction")
                    })?;
                account_bytes(&mut transaction, payload.len())?;
                if end_lsn <= self.last_acknowledged || end_lsn > wal_end {
                    return Err(invalid(
                        "PostgreSQL commit LSN is outside the acknowledged WAL range",
                    ));
                }
                let mut changes = Vec::new();
                changes.try_reserve_exact(transaction.changes.len())?;
                for (key, (before, after)) in transaction.changes {
                    if before != after {
                        changes.push(PkChange::new(key, before, after));
                    }
                }
                let identity = SourceTransactionIdentity {
                    source: self.source,
                    incarnation: SOURCE_GENERATION,
                    commit_position: SourcePosition(end_lsn),
                };
                accept_and_publish(admission, identity, &self.schemas, changes).await?;
                self.send_feedback(end_lsn, end_lsn).await?;
                self.last_acknowledged = end_lsn;
                eprintln!(
                    "PostgreSQL source published source={:032x} xid={xid} lsn={end_lsn:016X} feedback={end_lsn:016X}",
                    self.source.0
                );
            }
        }
        Ok(())
    }

    fn add_change(
        &mut self,
        relation_id: u32,
        before: Option<Vec<Option<String>>>,
        after: Option<Vec<Option<String>>>,
        bytes: usize,
    ) -> Result<(), Box<dyn Error>> {
        account_bytes(
            self.transaction
                .as_mut()
                .ok_or_else(|| invalid("pgoutput row arrived outside a transaction"))?,
            bytes,
        )?;
        let relation = self
            .relations
            .get(&relation_id)
            .ok_or_else(|| invalid("pgoutput row references an unknown relation"))?;
        let before = before
            .as_deref()
            .map(|tuple| row_for(relation, tuple, &self.schemas))
            .transpose()?;
        let after = after
            .as_deref()
            .map(|tuple| row_for(relation, tuple, &self.schemas))
            .transpose()?;
        let key_row = before
            .as_ref()
            .or(after.as_ref())
            .ok_or_else(|| invalid("empty row change"))?;
        let key_schema = self
            .schemas
            .iter()
            .find(|schema| schema.relation == relation.relation_id)
            .ok_or_else(|| invalid("unknown W1-G relation"))?
            .key
            .clone();
        let key = key_from_row(relation.relation_id, key_row, &key_schema)?;
        if before
            .as_ref()
            .zip(after.as_ref())
            .is_some_and(|(old, new)| old.values().first() != new.values().first())
        {
            return Err(invalid("W1-G primary-key updates are unsupported"));
        }
        let transaction = self
            .transaction
            .as_mut()
            .ok_or_else(|| invalid("pgoutput row arrived outside a transaction"))?;
        match transaction.changes.get_mut(&key) {
            Some((_, current_after)) => {
                if current_after != &before {
                    return Err(invalid(
                        "pgoutput transaction has a discontinuous row preimage",
                    ));
                }
                *current_after = after;
            }
            None => {
                transaction.changes.insert(key.clone(), (before, after));
                if transaction.changes.len() > MAX_TRANSACTION_CHANGES {
                    return Err(invalid(
                        "PostgreSQL source transaction exceeds the W1-G change limit",
                    ));
                }
            }
        }
        Ok(())
    }

    async fn reply_keepalive(&mut self, body: &[u8]) -> Result<(), Box<dyn Error>> {
        if body.len() != 18 {
            return Err(invalid("malformed PostgreSQL keepalive frame"));
        }
        if body[17] != 0 {
            self.send_feedback(self.last_acknowledged, self.last_acknowledged)
                .await?;
        }
        Ok(())
    }

    async fn send_feedback(
        &mut self,
        durable_lsn: u64,
        published_lsn: u64,
    ) -> Result<(), Box<dyn Error>> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_micros()
            .checked_sub(u128::from(POSTGRES_EPOCH_UNIX_SECONDS) * 1_000_000)
            .and_then(|value| i64::try_from(value).ok())
            .ok_or_else(|| invalid("system clock cannot encode PostgreSQL feedback time"))?;
        let mut payload = BytesMut::with_capacity(34);
        payload.put_u8(b'r');
        payload.put_u64(durable_lsn);
        payload.put_u64(durable_lsn);
        payload.put_u64(published_lsn);
        payload.put_i64(timestamp);
        payload.put_u8(0);
        write_copy_data(&mut self.socket, &payload).await?;
        Ok(())
    }
}

async fn accept_and_publish(
    admission: &SourceAdmissionHandle,
    identity: SourceTransactionIdentity,
    schemas: &[RelationSchema; 2],
    changes: Vec<PkChange>,
) -> Result<(), Box<dyn Error>> {
    let source = identity.source.0;
    let position = identity.commit_position.0;
    let accepted = match admission
        .accept_transaction(identity, schemas.to_vec(), changes)
        .await
    {
        Ok(accepted) => accepted,
        Err(error) => {
            let outcome = match &error {
                ServerError::Runtime(RuntimeError::Metadata(error))
                    if matches!(error.as_ref(), DurableError::ResourceLimit) =>
                {
                    "ResourceLimit"
                }
                _ => "error",
            };
            eprintln!(
                "PostgreSQL source admission failed source={source:032x} lsn={position:016X} outcome={outcome}"
            );
            return Err(error.into());
        }
    };
    let token = match accepted {
        AcceptResult::Accepted(token) => {
            eprintln!("PostgreSQL source admitted source={source:032x} lsn={position:016X}");
            token
        }
        AcceptResult::Rejected(outcome) => {
            eprintln!(
                "PostgreSQL source rejected source={source:032x} lsn={position:016X} outcome={outcome:?}"
            );
            return Err(invalid(&format!(
                "PostgreSQL source transaction rejected: {outcome:?}"
            )));
        }
    };
    admission.wait_for_publication(token).await?;
    Ok(())
}

async fn validate_publication(
    client: &tokio_postgres::Client,
    publication: &str,
) -> Result<(), Box<dyn Error>> {
    let rows = client
        .query(
            "SELECT p.pubinsert, p.pubupdate, p.pubdelete, p.pubtruncate, pt.schemaname, pt.tablename, pr.prpubid IS NOT NULL, pr.prattrs IS NULL, pt.rowfilter IS NULL FROM pg_publication p JOIN pg_publication_tables pt USING (pubname) JOIN pg_namespace n ON n.nspname = pt.schemaname JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename LEFT JOIN pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = c.oid WHERE p.pubname = $1 ORDER BY pt.schemaname, pt.tablename",
            &[&publication],
        )
        .await?;
    if rows.is_empty()
        || rows.iter().any(|row| {
            !(row.get::<_, bool>(0)
                && row.get::<_, bool>(1)
                && row.get::<_, bool>(2)
                && row.get::<_, bool>(3))
        })
    {
        return Err(invalid(
            "W1-G publication must publish INSERT, UPDATE, DELETE, and TRUNCATE",
        ));
    }
    let tables = rows
        .iter()
        .map(|row| (row.get::<_, String>(4), row.get::<_, String>(5)))
        .collect::<Vec<_>>();
    if tables
        != [
            ("public".to_owned(), "customers".to_owned()),
            ("public".to_owned(), "orders".to_owned()),
        ]
    {
        return Err(invalid(
            "W1-G publication must contain exactly public.customers and public.orders",
        ));
    }
    if rows.iter().any(|row| !row.get::<_, bool>(6)) {
        return Err(invalid(
            "W1-G publication must explicitly list both source tables",
        ));
    }
    if rows
        .iter()
        .any(|row| !row.get::<_, bool>(7) || !row.get::<_, bool>(8))
    {
        return Err(invalid("W1-G publication cannot filter rows or columns"));
    }
    Ok(())
}

async fn validate_source_tables(client: &tokio_postgres::Client) -> Result<(), Box<dyn Error>> {
    let columns: Vec<SourceColumn> = client
        .query(
            "SELECT table_name, column_name, data_type, numeric_precision, numeric_scale, is_nullable, COALESCE(collation_name::text, '') FROM information_schema.columns WHERE table_schema = 'public' AND table_name IN ('customers', 'orders') ORDER BY table_name, ordinal_position",
            &[],
        )
        .await?
        .iter()
        .map(|row| {
            (
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
                row.get(6),
            )
        })
        .collect();
    let expected_columns = [
        (
            "customers",
            "customer_id",
            "bigint",
            Some(64),
            Some(0),
            "NO",
            "",
        ),
        ("customers", "region", "text", None, None, "NO", "C"),
        ("orders", "order_id", "bigint", Some(64), Some(0), "NO", ""),
        (
            "orders",
            "customer_id",
            "bigint",
            Some(64),
            Some(0),
            "NO",
            "",
        ),
        ("orders", "amount", "numeric", Some(18), Some(2), "NO", ""),
    ];
    if columns.len() != expected_columns.len()
        || columns.iter().zip(expected_columns).any(
            |((table, name, data_type, precision, scale, nullable, collation), expected)| {
                (
                    table.as_str(),
                    name.as_str(),
                    data_type.as_str(),
                    *precision,
                    *scale,
                    nullable.as_str(),
                    collation.as_str(),
                ) != expected
            },
        )
    {
        return Err(invalid(
            "PostgreSQL source columns do not match the certified W1-G schema",
        ));
    }
    let identities = client
        .query(
            "SELECT c.relname, c.relreplident FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname IN ('customers', 'orders') ORDER BY c.relname",
            &[],
        )
        .await?;
    if identities.len() != 2
        || identities
            .iter()
            .any(|row| row.get::<_, i8>(1) != b'f' as i8)
    {
        return Err(invalid(
            "public.customers and public.orders must use REPLICA IDENTITY FULL",
        ));
    }
    let primary_keys: Vec<(String, String)> = client
        .query(
            "SELECT c.relname, string_agg(a.attname, ',' ORDER BY k.ordinality) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ordinality) JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum WHERE n.nspname = 'public' AND c.relname IN ('customers', 'orders') GROUP BY c.relname ORDER BY c.relname",
            &[],
        )
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    if primary_keys
        != [
            ("customers".to_owned(), "customer_id".to_owned()),
            ("orders".to_owned(), "order_id".to_owned()),
        ]
    {
        return Err(invalid(
            "W1-G source tables require their declared primary keys",
        ));
    }
    Ok(())
}

async fn read_snapshot(
    client: &mut tokio_postgres::Client,
    snapshot: &str,
    schemas: &[RelationSchema; 2],
) -> Result<Vec<PkChange>, Box<dyn Error>> {
    if snapshot.is_empty()
        || !snapshot
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    {
        return Err(invalid(
            "PostgreSQL returned an invalid exported snapshot name",
        ));
    }
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    transaction
        .batch_execute(&format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))
        .await?;
    #[cfg(feature = "test-publication-gate")]
    pause_snapshot_for_test().await?;
    let max_region_bytes = i32::try_from(MAX_REGION_BYTES)?;
    let customers = transaction
        .query(
            "SELECT customer_id, CASE WHEN octet_length(region) <= $1 THEN region END, octet_length(region) > $1 FROM public.customers ORDER BY customer_id LIMIT 33",
            &[&max_region_bytes],
        )
        .await?;
    let orders = transaction
        .query(
            "SELECT order_id, customer_id, amount::text FROM public.orders ORDER BY order_id LIMIT 33",
            &[],
        )
        .await?;
    if customers.len() + orders.len() > MAX_TRANSACTION_CHANGES {
        return Err(invalid(
            "W1-G source snapshot exceeds the durable input change limit",
        ));
    }
    let mut changes = Vec::new();
    changes.try_reserve_exact(customers.len() + orders.len())?;
    let mut snapshot_bytes = 0usize;
    for row in customers {
        if row.get::<_, bool>(2) {
            return Err(invalid(
                "W1-G source snapshot contains a customer region above 4096 bytes",
            ));
        }
        let customer_id: i64 = row.get(0);
        let region: String = row.get(1);
        snapshot_bytes = snapshot_bytes
            .checked_add(region.len() + 64)
            .filter(|bytes| *bytes <= MAX_TRANSACTION_BYTES)
            .ok_or_else(|| invalid("W1-G source snapshot exceeds the durable input byte limit"))?;
        let image = Row::new(
            &schemas[0].image,
            vec![Value::BigInt(customer_id), Value::Text(region)],
        )
        .map_err(|_| invalid("W1-G customer snapshot row violates its bound schema"))?;
        changes.push(PkChange::new(
            PrimaryKey::new(
                schemas[0].relation,
                Row::new(&schemas[0].key, vec![Value::BigInt(customer_id)])
                    .map_err(|_| invalid("W1-G customer key violates its bound schema"))?,
            ),
            None,
            Some(image),
        ));
    }
    for row in orders {
        let order_id: i64 = row.get(0);
        let customer_id: i64 = row.get(1);
        let amount: String = row.get(2);
        snapshot_bytes = snapshot_bytes
            .checked_add(amount.len() + 96)
            .filter(|bytes| *bytes <= MAX_TRANSACTION_BYTES)
            .ok_or_else(|| invalid("W1-G source snapshot exceeds the durable input byte limit"))?;
        let image = Row::new(
            &schemas[1].image,
            vec![
                Value::BigInt(order_id),
                Value::BigInt(customer_id),
                Value::Decimal(parse_decimal_18_2(&amount)?),
            ],
        )
        .map_err(|_| invalid("W1-G order snapshot row violates its bound schema"))?;
        changes.push(PkChange::new(
            PrimaryKey::new(
                schemas[1].relation,
                Row::new(&schemas[1].key, vec![Value::BigInt(order_id)])
                    .map_err(|_| invalid("W1-G order key violates its bound schema"))?,
            ),
            None,
            Some(image),
        ));
    }
    transaction.commit().await?;
    Ok(changes)
}

#[cfg(feature = "test-publication-gate")]
async fn pause_snapshot_for_test() -> Result<(), Box<dyn Error>> {
    let Some(directory) = std::env::var_os("ROCKSTREAM_TEST_SNAPSHOT_GATE_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    std::fs::write(directory.join("snapshot-exported"), b"snapshot imported")?;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !directory.join("snapshot-resume").is_file() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| invalid("timed out waiting for the test snapshot gate"))?;
    Ok(())
}

#[cfg(feature = "test-publication-gate")]
async fn pause_source_stream_for_test() -> Result<(), Box<dyn Error>> {
    let Some(directory) = std::env::var_os("ROCKSTREAM_TEST_SOURCE_GATE_DIR") else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    if !directory.join("source-stream-gate").is_file() {
        return Ok(());
    }
    std::fs::write(directory.join("source-stream-ready"), b"replication paused")?;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !directory.join("source-stream-resume").is_file() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| invalid("timed out waiting for the test replication gate"))?;
    Ok(())
}

#[derive(Clone, Copy)]
struct SlotState {
    active: bool,
    confirmed_flush: Option<u64>,
    restart: Option<u64>,
}

async fn read_slot(
    client: &tokio_postgres::Client,
    slot: &str,
) -> Result<Option<SlotState>, Box<dyn Error>> {
    let row = client
        .query_opt(
            "SELECT slot_type, plugin, database, active, confirmed_flush_lsn::text, restart_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?;
    let Some(row) = row else { return Ok(None) };
    let database: String = client
        .query_one("SELECT current_database()", &[])
        .await?
        .get(0);
    if row.get::<_, String>(0) != "logical"
        || row.get::<_, Option<String>>(1).as_deref() != Some("pgoutput")
        || row.get::<_, Option<String>>(2).as_deref() != Some(database.as_str())
    {
        return Err(invalid(
            "Rockstream PostgreSQL slot has incompatible source ownership",
        ));
    }
    Ok(Some(SlotState {
        active: row.get(3),
        confirmed_flush: row
            .get::<_, Option<String>>(4)
            .map(|value| parse_lsn(&value))
            .transpose()?,
        restart: row
            .get::<_, Option<String>>(5)
            .map(|value| parse_lsn(&value))
            .transpose()?,
    }))
}

struct Replication {
    socket: TcpStream,
}

impl Replication {
    async fn connect(config: &PgConfig) -> Result<Self, Box<dyn Error>> {
        let Host::Tcp(host) = &config.get_hosts()[0] else {
            return Err(invalid("PostgreSQL replication requires TCP"));
        };
        let port = config.get_ports()[0];
        let mut socket = TcpStream::connect((host.as_str(), port)).await?;
        let mut output = BytesMut::new();
        frontend::startup_message(
            [
                (
                    "user",
                    config.get_user().expect("validated PostgreSQL user"),
                ),
                (
                    "database",
                    config.get_dbname().expect("validated PostgreSQL database"),
                ),
                ("replication", "database"),
            ],
            &mut output,
        )?;
        socket.write_all(&output).await?;
        authenticate(&mut socket, config).await?;
        Ok(Self { socket })
    }

    async fn identify_system(&mut self) -> Result<u64, Box<dyn Error>> {
        self.query("IDENTIFY_SYSTEM").await?;
        let mut system_id = None;
        loop {
            match read_message(&mut self.socket).await? {
                Message::DataRow(body) => {
                    let columns = data_row_values(&body)?;
                    system_id = columns
                        .first()
                        .and_then(Option::as_deref)
                        .map(str::parse)
                        .transpose()?;
                }
                Message::ErrorResponse(body) => return Err(invalid(&error_message(&body))),
                Message::ReadyForQuery(_) => break,
                _ => {}
            }
        }
        system_id.ok_or_else(|| invalid("IDENTIFY_SYSTEM returned no system identifier"))
    }

    async fn create_slot(&mut self, slot: &str) -> Result<(u64, String), Box<dyn Error>> {
        self.query(&format!(
            "CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput EXPORT_SNAPSHOT"
        ))
        .await?;
        let mut result = None;
        loop {
            match read_message(&mut self.socket).await? {
                Message::DataRow(body) => {
                    let columns = data_row_values(&body)?;
                    let lsn = columns.get(1).and_then(Option::as_deref).ok_or_else(|| {
                        invalid("CREATE_REPLICATION_SLOT omitted its consistency LSN")
                    })?;
                    let snapshot = columns.get(2).and_then(Option::as_deref).ok_or_else(|| {
                        invalid("CREATE_REPLICATION_SLOT did not export a snapshot")
                    })?;
                    result = Some((parse_lsn(lsn)?, snapshot.to_owned()));
                }
                Message::ErrorResponse(body) => return Err(invalid(&error_message(&body))),
                Message::ReadyForQuery(_) => break,
                _ => {}
            }
        }
        result.ok_or_else(|| invalid("CREATE_REPLICATION_SLOT returned no result"))
    }

    async fn start_replication(
        &mut self,
        slot: &str,
        start_lsn: u64,
        publication: &str,
    ) -> Result<(), Box<dyn Error>> {
        let lsn = format!("{:X}/{:X}", start_lsn >> 32, start_lsn as u32);
        self.query(&format!(
            "START_REPLICATION SLOT {slot} LOGICAL {lsn} (\"proto_version\" '1', \"publication_names\" '{publication}')"
        ))
        .await?;
        loop {
            let (tag, body) = read_frame(&mut self.socket, MAX_FRAME_BYTES).await?;
            match tag {
                b'W' if body.len() == 3 && body[0] == 0 && body[1..] == [0, 0] => return Ok(()),
                b'N' => {}
                b'E' => return Err(invalid(&backend_error(&body))),
                _ => return Err(invalid("PostgreSQL did not start logical replication")),
            }
        }
    }

    async fn query(&mut self, query: &str) -> Result<(), Box<dyn Error>> {
        let mut output = BytesMut::new();
        frontend::query(query, &mut output)?;
        self.socket.write_all(&output).await?;
        Ok(())
    }
}

async fn authenticate(socket: &mut TcpStream, config: &PgConfig) -> Result<(), Box<dyn Error>> {
    let mut scram: Option<sasl::ScramSha256> = None;
    loop {
        match read_message(socket).await? {
            Message::AuthenticationOk
            | Message::ParameterStatus(_)
            | Message::BackendKeyData(_)
            | Message::NoticeResponse(_) => {}
            Message::AuthenticationCleartextPassword => {
                let mut output = BytesMut::new();
                frontend::password_message(config.get_password().unwrap_or_default(), &mut output)?;
                socket.write_all(&output).await?;
            }
            Message::AuthenticationMd5Password(body) => {
                let hashed = md5_hash(
                    config
                        .get_user()
                        .expect("validated PostgreSQL user")
                        .as_bytes(),
                    config.get_password().unwrap_or_default(),
                    body.salt(),
                );
                let mut output = BytesMut::new();
                frontend::password_message(hashed.as_bytes(), &mut output)?;
                socket.write_all(&output).await?;
            }
            Message::AuthenticationSasl(body) => {
                let mut mechanisms = body.mechanisms();
                let mut supports_scram = false;
                while let Some(mechanism) = mechanisms.next()? {
                    supports_scram |= mechanism == "SCRAM-SHA-256";
                }
                if !supports_scram {
                    return Err(invalid(
                        "PostgreSQL source requires SCRAM-SHA-256 or a supported password method",
                    ));
                }
                let state = sasl::ScramSha256::new(
                    config.get_password().unwrap_or_default(),
                    sasl::ChannelBinding::unsupported(),
                );
                let mut output = BytesMut::new();
                frontend::sasl_initial_response("SCRAM-SHA-256", state.message(), &mut output)?;
                socket.write_all(&output).await?;
                scram = Some(state);
            }
            Message::AuthenticationSaslContinue(body) => {
                let state = scram
                    .as_mut()
                    .ok_or_else(|| invalid("unexpected PostgreSQL SCRAM continue"))?;
                state.update(body.data())?;
                let mut output = BytesMut::new();
                frontend::sasl_response(state.message(), &mut output)?;
                socket.write_all(&output).await?;
            }
            Message::AuthenticationSaslFinal(body) => {
                scram
                    .as_mut()
                    .ok_or_else(|| invalid("unexpected PostgreSQL SCRAM final"))?
                    .finish(body.data())?;
            }
            Message::ErrorResponse(body) => return Err(invalid(&error_message(&body))),
            Message::ReadyForQuery(_) => return Ok(()),
            _ => {
                return Err(invalid(
                    "unsupported PostgreSQL replication authentication message",
                ));
            }
        }
    }
}

async fn read_message(socket: &mut TcpStream) -> Result<Message, Box<dyn Error>> {
    let (tag, body) = read_frame(socket, 64 * 1024).await?;
    let mut bytes = BytesMut::with_capacity(body.len() + 5);
    bytes.put_u8(tag);
    bytes.put_u32(u32::try_from(body.len() + 4)?);
    bytes.extend_from_slice(&body);
    Message::parse(&mut bytes)?.ok_or_else(|| invalid("truncated PostgreSQL backend frame"))
}

async fn read_frame(
    socket: &mut TcpStream,
    max_bytes: usize,
) -> Result<(u8, Vec<u8>), Box<dyn Error>> {
    let mut header = [0; 5];
    socket.read_exact(&mut header).await?;
    let length = usize::try_from(u32::from_be_bytes(header[1..5].try_into()?))?;
    if length < 4 || length - 4 > max_bytes {
        return Err(invalid(
            "PostgreSQL message exceeds the configured W1-G frame bound",
        ));
    }
    let body_len = length - 4;
    let mut body = Vec::new();
    body.try_reserve_exact(body_len)?;
    body.resize(body_len, 0);
    socket.read_exact(&mut body).await?;
    Ok((header[0], body))
}

async fn write_copy_data(socket: &mut TcpStream, payload: &[u8]) -> Result<(), Box<dyn Error>> {
    let length = u32::try_from(
        payload
            .len()
            .checked_add(4)
            .ok_or_else(|| invalid("feedback length overflow"))?,
    )?;
    let mut frame = BytesMut::with_capacity(payload.len() + 5);
    frame.put_u8(b'd');
    frame.put_u32(length);
    frame.extend_from_slice(payload);
    socket.write_all(&frame).await?;
    Ok(())
}

fn data_row_values(
    body: &postgres_protocol::message::backend::DataRowBody,
) -> Result<Vec<Option<String>>, Box<dyn Error>> {
    let mut columns = Vec::new();
    let mut ranges = body.ranges();
    while let Some(range) = ranges.next()? {
        columns
            .push(range.map(|range| String::from_utf8_lossy(&body.buffer()[range]).into_owned()));
    }
    Ok(columns)
}

fn error_message(body: &postgres_protocol::message::backend::ErrorResponseBody) -> String {
    let mut fields = body.fields();
    while let Ok(Some(field)) = fields.next() {
        if field.type_() == b'M' {
            return String::from_utf8_lossy(field.value_bytes()).into_owned();
        }
    }
    "unknown PostgreSQL source error".to_owned()
}

fn backend_error(body: &[u8]) -> String {
    let mut bytes = BytesMut::with_capacity(body.len() + 5);
    bytes.put_u8(b'E');
    bytes.put_u32((body.len() + 4) as u32);
    bytes.extend_from_slice(body);
    match Message::parse(&mut bytes) {
        Ok(Some(Message::ErrorResponse(body))) => error_message(&body),
        _ => "unknown PostgreSQL replication error".to_owned(),
    }
}

fn parse_lsn(value: &str) -> Result<u64, Box<dyn Error>> {
    let (high, low) = value
        .split_once('/')
        .ok_or_else(|| invalid("invalid PostgreSQL LSN"))?;
    Ok(
        (u64::from(u32::from_str_radix(high, 16)?) << 32)
            | u64::from(u32::from_str_radix(low, 16)?),
    )
}

fn valid_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte == b'_' || byte.is_ascii_lowercase())
        && bytes.all(|byte| byte == b'_' || byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && value.len() <= 63
}

fn invalid(message: &str) -> Box<dyn Error> {
    Box::new(io::Error::new(
        io::ErrorKind::InvalidData,
        message.to_owned(),
    ))
}

fn account_bytes(transaction: &mut Transaction, bytes: usize) -> Result<(), Box<dyn Error>> {
    transaction.bytes = transaction
        .bytes
        .checked_add(bytes)
        .filter(|total| *total <= MAX_TRANSACTION_BYTES)
        .ok_or_else(|| invalid("PostgreSQL source transaction exceeds the W1-G byte limit"))?;
    Ok(())
}

fn decode_event(
    transaction: &mut Option<Transaction>,
    payload: &[u8],
) -> Result<Event, Box<dyn Error>> {
    let (tag, mut data) = payload
        .split_first()
        .ok_or_else(|| invalid("empty pgoutput message"))?;
    match tag {
        b'B' => {
            if transaction.is_some() {
                return Err(invalid("nested pgoutput BEGIN"));
            }
            take(&mut data, 16)?;
            let xid = take_u32(&mut data)?;
            if !data.is_empty() {
                return Err(invalid("malformed pgoutput BEGIN"));
            }
            Ok(Event::Begin(xid))
        }
        b'C' => {
            let xid = transaction
                .as_ref()
                .ok_or_else(|| invalid("pgoutput COMMIT outside transaction"))?
                .xid;
            take(&mut data, 1)?;
            take(&mut data, 8)?;
            let end_lsn = take_u64(&mut data)?;
            take(&mut data, 8)?;
            if !data.is_empty() {
                return Err(invalid("malformed pgoutput COMMIT"));
            }
            Ok(Event::Commit(xid, end_lsn))
        }
        b'R' => {
            if transaction.is_none() {
                return Err(invalid("pgoutput RELATION outside transaction"));
            }
            let relation_id = take_u32(&mut data)?;
            let namespace = take_cstring(&mut data)?;
            let name = take_cstring(&mut data)?;
            let replica_identity = take_byte(&mut data)?;
            let count = usize::from(take_u16(&mut data)?);
            if count > 3 {
                return Err(invalid("W1-G source relation has too many columns"));
            }
            let mut columns = Vec::new();
            columns.try_reserve_exact(count)?;
            for _ in 0..count {
                take_byte(&mut data)?;
                let name = take_cstring(&mut data)?;
                let oid = take_u32(&mut data)?;
                let typmod = take_u32(&mut data)? as i32;
                columns.push((name, oid, typmod));
            }
            if !data.is_empty() {
                return Err(invalid("malformed pgoutput RELATION"));
            }
            Ok(Event::Relation(
                relation_id,
                namespace,
                name,
                replica_identity,
                columns,
            ))
        }
        b'I' => {
            let relation_id = take_u32(&mut data)?;
            if take_byte(&mut data)? != b'N' {
                return Err(invalid("pgoutput INSERT lacks its new tuple"));
            }
            let values = take_tuple(&mut data)?;
            if !data.is_empty() {
                return Err(invalid("malformed pgoutput INSERT"));
            }
            Ok(Event::Insert(relation_id, values))
        }
        b'U' => {
            let relation_id = take_u32(&mut data)?;
            if take_byte(&mut data)? != b'O' {
                return Err(invalid("pgoutput UPDATE requires full before-images"));
            }
            let old = take_tuple(&mut data)?;
            if take_byte(&mut data)? != b'N' {
                return Err(invalid("pgoutput UPDATE lacks its new tuple"));
            }
            let new = take_tuple(&mut data)?;
            if !data.is_empty() {
                return Err(invalid("malformed pgoutput UPDATE"));
            }
            Ok(Event::Update(relation_id, old, new))
        }
        b'D' => {
            let relation_id = take_u32(&mut data)?;
            if take_byte(&mut data)? != b'O' {
                return Err(invalid("pgoutput DELETE requires full before-images"));
            }
            let old = take_tuple(&mut data)?;
            if !data.is_empty() {
                return Err(invalid("malformed pgoutput DELETE"));
            }
            Ok(Event::Delete(relation_id, old))
        }
        b'T' => Err(invalid(
            "pgoutput TRUNCATE is unsupported; source remains unacknowledged",
        )),
        _ => Err(invalid(
            "unsupported pgoutput message; source remains unacknowledged",
        )),
    }
}

fn relation_for(
    schemas: &[RelationSchema; 2],
    namespace: &str,
    name: &str,
    replica_identity: u8,
    columns: Vec<(String, u32, i32)>,
) -> Result<Relation, Box<dyn Error>> {
    let (relation_id, expected_name, expected_columns): (RelationId, &str, &[(&str, u32)]) =
        match name {
            "customers" => (
                schemas[0].relation,
                "customers",
                &[("customer_id", 20), ("region", 25)],
            ),
            "orders" => (
                schemas[1].relation,
                "orders",
                &[("order_id", 20), ("customer_id", 20), ("amount", 1700)],
            ),
            _ => {
                return Err(invalid(
                    "pgoutput contains a relation outside the W1-G profile",
                ));
            }
        };
    if namespace != "public"
        || name != expected_name
        || replica_identity != b'f'
        || columns.len() != expected_columns.len()
        || columns.iter().zip(expected_columns).any(
            |((actual, oid, typmod), (expected, expected_oid))| {
                actual != expected
                    || oid != expected_oid
                    || (*expected == "amount" && *typmod != 4 + (18 << 16) + 2)
            },
        )
    {
        return Err(invalid(
            "pgoutput relation does not match the certified W1-G schema",
        ));
    }
    Ok(Relation {
        relation_id,
        name: name.to_owned(),
        columns,
    })
}

fn row_for(
    relation: &Relation,
    values: &[Option<String>],
    schemas: &[RelationSchema; 2],
) -> Result<Row, Box<dyn Error>> {
    if values.len() != relation.columns.len() || values.iter().any(Option::is_none) {
        return Err(invalid("pgoutput W1-G row has missing required values"));
    }
    let values = match relation.name.as_str() {
        "customers" => {
            let region = values[1]
                .as_deref()
                .ok_or_else(|| invalid("missing region"))?;
            if region.len() > MAX_REGION_BYTES {
                return Err(invalid("PostgreSQL customer region exceeds 4096 bytes"));
            }
            vec![
                Value::BigInt(
                    values[0]
                        .as_deref()
                        .ok_or_else(|| invalid("missing customer id"))?
                        .parse()?,
                ),
                Value::Text(region.to_owned()),
            ]
        }
        "orders" => vec![
            Value::BigInt(
                values[0]
                    .as_deref()
                    .ok_or_else(|| invalid("missing order id"))?
                    .parse()?,
            ),
            Value::BigInt(
                values[1]
                    .as_deref()
                    .ok_or_else(|| invalid("missing customer id"))?
                    .parse()?,
            ),
            Value::Decimal(parse_decimal_18_2(
                values[2]
                    .as_deref()
                    .ok_or_else(|| invalid("missing amount"))?,
            )?),
        ],
        _ => return Err(invalid("unknown W1-G relation")),
    };
    let schema = schemas
        .iter()
        .find(|schema| schema.relation == relation.relation_id)
        .ok_or_else(|| invalid("pgoutput relation ID is not in the W1-G binding"))?;
    Row::new(&schema.image, values)
        .map_err(|_| invalid("pgoutput row violates its bound W1-G schema"))
}

fn key_from_row(
    relation: RelationId,
    row: &Row,
    key_schema: &Schema,
) -> Result<PrimaryKey, Box<dyn Error>> {
    let value = row
        .values()
        .first()
        .ok_or_else(|| invalid("W1-G row has no key"))?;
    let key = match value {
        Value::BigInt(value) => Value::BigInt(*value),
        _ => return Err(invalid("W1-G primary key must be bigint")),
    };
    Ok(PrimaryKey::new(
        relation,
        Row::new(key_schema, vec![key])
            .map_err(|_| invalid("W1-G key violates its bound schema"))?,
    ))
}

fn parse_decimal_18_2(text: &str) -> Result<Decimal, Box<dyn Error>> {
    let (negative, unsigned) = text
        .strip_prefix('-')
        .map_or((false, text), |value| (true, value));
    let unsigned = unsigned.strip_prefix('+').unwrap_or(unsigned);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.len() > 2
    {
        return Err(invalid(
            "PostgreSQL NUMERIC value is outside the W1-G decimal shape",
        ));
    }
    let fraction = if fraction.len() == 1 {
        format!("{fraction}0")
    } else {
        fraction.to_owned()
    };
    let coefficient = whole
        .parse::<i128>()?
        .checked_mul(100)
        .and_then(|value| value.checked_add(fraction.parse::<i128>().ok()?))
        .ok_or_else(|| invalid("PostgreSQL NUMERIC coefficient overflow"))?;
    let coefficient = if negative {
        coefficient
            .checked_neg()
            .ok_or_else(|| invalid("NUMERIC sign overflow"))?
    } else {
        coefficient
    };
    let decimal_type = DecimalType::new(18, 2).map_err(|_| invalid("invalid W1-G decimal type"))?;
    Decimal::new(decimal_type, coefficient)
        .map_err(|_| invalid("PostgreSQL NUMERIC exceeds DECIMAL(18,2)"))
}

fn take_byte(data: &mut &[u8]) -> Result<u8, Box<dyn Error>> {
    Ok(take(data, 1)?[0])
}

fn take_u16(data: &mut &[u8]) -> Result<u16, Box<dyn Error>> {
    Ok(u16::from_be_bytes(take(data, 2)?.try_into()?))
}

fn take_u32(data: &mut &[u8]) -> Result<u32, Box<dyn Error>> {
    Ok(u32::from_be_bytes(take(data, 4)?.try_into()?))
}

fn take_u64(data: &mut &[u8]) -> Result<u64, Box<dyn Error>> {
    Ok(u64::from_be_bytes(take(data, 8)?.try_into()?))
}

fn take<'a>(data: &mut &'a [u8], count: usize) -> Result<&'a [u8], Box<dyn Error>> {
    if data.len() < count {
        return Err(invalid("truncated pgoutput message"));
    }
    let (selected, rest) = data.split_at(count);
    *data = rest;
    Ok(selected)
}

fn take_cstring(data: &mut &[u8]) -> Result<String, Box<dyn Error>> {
    let length = data
        .iter()
        .position(|byte| *byte == 0)
        .ok_or_else(|| invalid("unterminated pgoutput identifier"))?;
    let value = std::str::from_utf8(take(data, length)?)?.to_owned();
    take(data, 1)?;
    Ok(value)
}

fn take_tuple(data: &mut &[u8]) -> Result<Vec<Option<String>>, Box<dyn Error>> {
    let count = usize::from(take_u16(data)?);
    if count > 3 {
        return Err(invalid("pgoutput W1-G row has too many fields"));
    }
    let mut values = Vec::new();
    values.try_reserve_exact(count)?;
    for _ in 0..count {
        match take_byte(data)? {
            b'n' => values.push(None),
            b't' => {
                let length = usize::try_from(i32::from_be_bytes(take(data, 4)?.try_into()?))?;
                if length > MAX_TRANSACTION_BYTES {
                    return Err(invalid("pgoutput field exceeds transaction bound"));
                }
                values.push(Some(std::str::from_utf8(take(data, length)?)?.to_owned()));
            }
            b'u' => {
                return Err(invalid(
                    "pgoutput unchanged TOAST value lacks a complete before-image",
                ));
            }
            _ => return Err(invalid("pgoutput binary or unsupported tuple value")),
        }
    }
    Ok(values)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    fn tuple(values: &[&str]) -> Vec<u8> {
        let mut bytes = Vec::from(*b"N");
        bytes.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for value in values {
            bytes.push(b't');
            bytes.extend_from_slice(&(value.len() as i32).to_be_bytes());
            bytes.extend_from_slice(value.as_bytes());
        }
        bytes
    }

    #[test]
    fn pgoutput_preserves_complete_transaction_and_end_lsn() {
        let mut active = None;
        let mut begin = vec![b'B'];
        begin.extend_from_slice(&10_u64.to_be_bytes());
        begin.extend_from_slice(&0_i64.to_be_bytes());
        begin.extend_from_slice(&17_u32.to_be_bytes());
        assert!(matches!(
            decode_event(&mut active, &begin),
            Ok(Event::Begin(17))
        ));
        active = Some(Transaction {
            xid: 17,
            bytes: begin.len(),
            changes: BTreeMap::new(),
        });

        let mut insert = vec![b'I'];
        insert.extend_from_slice(&22_u32.to_be_bytes());
        insert.extend(tuple(&["1", "North"]));
        assert!(matches!(
            decode_event(&mut active, &insert),
            Ok(Event::Insert(22, values)) if values == [Some("1".to_owned()), Some("North".to_owned())]
        ));

        let end_lsn = 0x1_0000_0010_u64;
        let mut commit = vec![b'C', 0];
        commit.extend_from_slice(&0x1_0000_0008_u64.to_be_bytes());
        commit.extend_from_slice(&end_lsn.to_be_bytes());
        commit.extend_from_slice(&0_i64.to_be_bytes());
        assert!(matches!(
            decode_event(&mut active, &commit),
            Ok(Event::Commit(17, lsn)) if lsn == end_lsn
        ));
    }

    #[test]
    fn pgoutput_rejects_missing_full_before_images_and_unsupported_truncate() {
        let mut active = Some(Transaction {
            xid: 3,
            bytes: 0,
            changes: BTreeMap::new(),
        });
        let mut update = vec![b'U'];
        update.extend_from_slice(&22_u32.to_be_bytes());
        update.push(b'K');
        update.extend(tuple(&["1", "North"]));
        update.push(b'N');
        update.extend(tuple(&["1", "South"]));
        assert!(decode_event(&mut active, &update).is_err());
        assert!(decode_event(&mut active, b"T").is_err());
    }

    #[test]
    fn pgoutput_rejects_oversized_tuple_and_trailing_bytes() {
        let mut tuple_data = Vec::from(*b"N");
        tuple_data.extend_from_slice(&1_u16.to_be_bytes());
        tuple_data.push(b't');
        tuple_data.extend_from_slice(&((MAX_TRANSACTION_BYTES + 1) as i32).to_be_bytes());
        assert!(take_tuple(&mut tuple_data.as_slice()).is_err());

        let mut active = Some(Transaction {
            xid: 3,
            bytes: 0,
            changes: BTreeMap::new(),
        });
        let mut delete = vec![b'D'];
        delete.extend_from_slice(&22_u32.to_be_bytes());
        delete.push(b'O');
        delete.extend(tuple(&["1", "North"]));
        delete.push(0xff);
        assert!(decode_event(&mut active, &delete).is_err());
    }

    #[test]
    fn decimal_text_is_exact_and_bounded() {
        assert_eq!(parse_decimal_18_2("12.34").unwrap().coefficient(), 1234);
        assert_eq!(parse_decimal_18_2("-0.50").unwrap().coefficient(), -50);
        assert!(parse_decimal_18_2("1.234").is_err());
        assert!(parse_decimal_18_2("10000000000000000.00").is_err());
    }

    #[test]
    fn source_values_and_lsns_keep_their_bounds() {
        let (_, schemas) = crate::w1g_profile().expect("fixed W1-G profile");
        let relation = Relation {
            relation_id: schemas[0].relation,
            name: "customers".to_owned(),
            columns: vec![
                ("customer_id".to_owned(), 20, -1),
                ("region".to_owned(), 25, -1),
            ],
        };
        assert!(
            row_for(
                &relation,
                &[Some("1".to_owned()), Some("x".repeat(MAX_REGION_BYTES + 1))],
                &schemas,
            )
            .is_err()
        );

        assert_eq!(parse_lsn("1/10").expect("valid LSN"), 0x1_0000_0010);
        assert!(parse_lsn("100000000/0").is_err());
        assert!(parse_lsn("0/100000000").is_err());
    }
}
