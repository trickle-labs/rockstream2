# Continuous PostgreSQL on a Mac

[MS-105](planning/implementation-plan.md#ms-105--continuous-local-postgresql-view) implements one local development profile. A Rockstream process follows a private PostgreSQL 18.7 cluster and maintains [W1-G](../fixtures/w1g/query.sql) and a second atomic publication group. SQLite 3.54.1 is compiled into the binary. Use the [default quickstart](quickstart-local.md) for v11 and pgwire. The embedded command uses private standard input and JSON lines so it needs no second server, credentials, port or v11 catalog.

## Run the process regression

Use the repository Rust toolchain, a C compiler, Python 3 with SQLite and a native PostgreSQL 18.7 installation including pg_walinspect. Run as an ordinary user on a Mac. The script starts and removes its own disposable clusters under /private/tmp.

```sh
export PATH="/opt/homebrew/opt/postgresql@18/bin:$PATH"
postgres --version
cargo build --locked -p rock-cli --features test-publication-gate
python3 -u scripts/check-embedded.py --binary target/debug/rockstream
```

Expect snapshot and A–D positions, process exits, three churn windows and a final pass. Fault sites require the debug build and test feature. The normal build below omits them.

## Try a live update

Use a fresh private directory on an intact local volume. Keep exclusive control of the files, socket, source, schema, publication and replication slot throughout downtime. This example uses local trust inside the private directory. Never use a shared or production source. Run from the repository root.

```sh
export PATH="/opt/homebrew/opt/postgresql@18/bin:$PATH"
cargo build --locked -p rock-cli
export ROCKSTREAM_PG_SOCKET="$(mktemp -d /private/tmp/rockstream.XXXXXXXX)"
echo "$ROCKSTREAM_PG_SOCKET"
initdb -D "$ROCKSTREAM_PG_SOCKET/pg" -U postgres --locale=C -E UTF8 -A trust
cat >> "$ROCKSTREAM_PG_SOCKET/pg/postgresql.conf" <<SQL
listen_addresses = ''
unix_socket_directories = '$ROCKSTREAM_PG_SOCKET'
port = 5432
wal_level = logical
max_slot_wal_keep_size = '64MB'
SQL
pg_ctl -D "$ROCKSTREAM_PG_SOCKET/pg" -l "$ROCKSTREAM_PG_SOCKET/log" -w start
psql -X -v ON_ERROR_STOP=1 -h "$ROCKSTREAM_PG_SOCKET" -p 5432 -U postgres -d postgres <<'SQL'
CREATE TABLE customers(customer_id bigint PRIMARY KEY, region text COLLATE "C" NOT NULL);
CREATE TABLE orders(order_id bigint PRIMARY KEY, customer_id bigint NOT NULL, amount numeric(18,2) NOT NULL);
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;
CREATE PUBLICATION wfpub FOR TABLE customers, orders;
INSERT INTO customers VALUES (1,'North');
INSERT INTO orders VALUES (101,1,10.00);
SQL
target/debug/rockstream embedded init "$ROCKSTREAM_PG_SOCKET/store"
```

Wait for `ready` and enter `sales`. Expect `["North",1,"1000"]` in the rows. In another terminal set PGHOST to the directory printed above and run

```sh
/opt/homebrew/opt/postgresql@18/bin/psql -X -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c "BEGIN; UPDATE customers SET region='West' WHERE customer_id=1; UPDATE orders SET amount=12.34 WHERE order_id=101; COMMIT"
```

Enter `sales` again after publication. Expect `["West",1,"1234"]` at a later cut. A cut is a PostgreSQL WAL position in decimal bytes within this source incarnation. It can lag the source. Each command returns one JSON object. Use one command at a time.

| Command | Result |
| --- | --- |
| `sales` | Latest committed region, BIGINT count and exact revenue in cents as a decimal string, with cut, status and definition version 1 |
| `orders` | Two coupled projections keyed by order ID, amount in cents and its NUMERIC(4,2) cast in cents. An out-of-range amount at a transaction boundary freezes both projections and returns a quarantine error. Sales continues. |
| `orders stale` | Explicit consent to the protected prior order rows, original cut and definition, failing position and SQLSTATE 22003 when quarantined. Reversal cannot clear the failure. |
| `begin` / `end` | Hold or release one SQLite read snapshot. After two seconds, 1 MiB of WAL or a new quarantine the pin expires. Reads return an error until `end` clears it and reports expiry. |
| `stats` | Receipt floor and count, database and free pages, WAL bytes and observed peak, completed truncations, queued source transactions and sampled source restart lag in bytes |
| `quit` | Exit. Closing standard input also ends the session. |

After exit or process death, reopen in the first terminal with the same source running. Keep the database and its sidecars together.

```sh
target/debug/rockstream embedded resume "$ROCKSTREAM_PG_SOCKET/store"
```

After the last `quit`, stop this disposable PostgreSQL instance with `pg_ctl -D "$ROCKSTREAM_PG_SOCKET/pg" -m fast -w stop`. Retain the whole directory to restart it. Discard the entire disposable environment only when its data and slot are no longer needed.

## Limits and recovery

- One local owner, fixed UTF-8 schema and publication, no other slots at initialization. Never replace or roll back files, consume, advance or recreate wfslot externally, or change and restore the publication. Current metadata cannot prove continuous custody. Resume checks the private directory and file identity, format, source system, timeline, database, relation and publication IDs, slot and WAL coverage. Missing custody or storage requires stopping. No migration, online repair, backup, host-loss or production guarantee.
- A failed initialization may leave the permanent slot and an incomplete store. Do not initialize over either one. Stop new writes and monitor retained WAL. For this disposable example stop and retire the private cluster and directory together and start fresh with a new source. Never silently substitute a fresh snapshot for a previously acknowledged database. A failed group needs a fresh build under new lineage. Existing results remain protected.
- Initial amounts must fit NUMERIC(4,2) (−99.99 through 99.99). Initialization rejects an overflow because there is no earlier order result to freeze. After initialization, a cast overflow quarantines the order group while sales continues.
- At most 32 snapshot rows or 32 mutations per complete transaction, 16 KiB decoded transaction budget, 32 UTF-8 bytes per region and 256 current source rows total. No key changes, NULLs, truncate, arbitrary SQL or DDL. LSNs must fit a signed SQLite integer. The engine work limit can reject smaller batches too, including 14 distinct matching customer and order pairs in one transaction. Unadmitted input stops ingestion at the previous durable boundary. Do not skip it. Recovery loads current customers first, then one order at a time and checks sales before feedback.
- One WAL/FULL writer and one reader. The engine budgets 32 MiB and 100 million work units per apply. SQLite uses a 32 MiB heap ceiling, 512 main pages of 4 KiB, no writer cache spill and native truncate checkpoints starting at 256 KiB when unpinned. The WAL may grow by a whole admitted transaction before the next check. Keep the volume exclusive with at least 64 MiB available for ordinary admission, leaving room for completion and recovery. Free-space checks cannot reserve storage against other users. Process RSS and filesystem cache are measured separately from logical budgets.
- With the example's finite slot limit, check source retention independently even during outages. The binary samples live slot health and stops above 32 MiB restart lag or on lost coverage. Stop source writes before exhausting the slot or disk, investigate any refusal and resume only with uninterrupted continuity. A rejected transaction will still block after restart. A successful FULL commit precedes feedback, including the position used for requested replies. The latest receipt accepts exact boundary redelivery and rejects conflicting or expired input.

The [regression](../scripts/check-embedded.py) uses original PostgreSQL SQL, WAL records and slot observations. Its small local rates include oracle and client overhead. Disk samples can miss transient peaks. The run cannot establish physical I/O, workloads larger than memory, WF-05 capacity, or other deployment profiles.
