# Run the two-group object-native developer profile

[MS-105](../planning/implementation-plan.md#ms-105--continuous-object-native-postgresql-view)
uses one Unix binary, PostgreSQL 18.7 and an isolated local Silo endpoint.
The [v11 path](../../README.md) stays the default. Neither profile is qualified
for production. Use only disposable fixtures on a trusted, single-user Mac.
The local services use public test credentials.

## Run the regression

Install the repository's pinned Rust toolchain, Python 3.11+, curl with
`--aws-sigv4`, Docker and native PostgreSQL **18.7** including `pg_walinspect`.
Put `initdb`, `pg_ctl` and `psql` on PATH. From the repository root run

```sh
pg_config --version
cargo build --locked -p rock-cli --features test-publication-gate
python3 -Bu scripts/check-native.py --binary target/debug/rockstream
```

The [driver](../../scripts/check-native.py) creates private PostgreSQL
clusters and a [disposable Silo](../../scripts/native_silo.py), compares
real commits to PostgreSQL SQL and exercises interruption and replacement.
It destroys its fixtures on exit. Fault gates require the debug test build.
The Apple RSS check compares peak usage to 384 MiB, leaving 128 MiB of
512 MiB. This measures headroom without enforcing a process memory limit.

## Try live changes

Use an unused port 19021. Each run needs a new directory, bucket and
cluster. Keep this shell open. All data here is temporary.

```sh
cargo build --locked -p rock-cli
export LC_ALL=C TZ=UTC
export ROCKSTREAM_PG_SOCKET="$(mktemp -d /private/tmp/rs.XXXXXXXX)"
export PGHOST="$ROCKSTREAM_PG_SOCKET" PGUSER=postgres PGDATABASE=postgres PGPORT=5432
export PGDATA="$PGHOST/pg"
initdb -D "$PGDATA" -U postgres -A trust --locale=C -E UTF8
pg_ctl -w -l "$PGHOST/log" -o "-k $PGHOST -p 5432 -c listen_addresses='' -c wal_level=logical -c max_slot_wal_keep_size=64MB" start
psql -X -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE customers(customer_id bigint PRIMARY KEY, region text COLLATE "C" NOT NULL);
CREATE TABLE orders(order_id bigint PRIMARY KEY, customer_id bigint NOT NULL, amount numeric(18,2) NOT NULL);
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;
CREATE PUBLICATION wfpub FOR TABLE customers, orders;
INSERT INTO customers VALUES (1,'North');
INSERT INTO orders VALUES (101,1,10);
SQL
bucket="native-$(uuidgen | tr A-Z a-z)"
docker run -d --rm --name "$bucket" -p 127.0.0.1:19021:9000 \
  -e MINIO_ROOT_USER=rockstream-local -e MINIO_ROOT_PASSWORD=rockstream-local-test-only \
  pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329 server /data
curl --retry 10 --retry-connrefused -fsS --aws-sigv4 aws:amz:us-east-1:s3 \
  -u rockstream-local:rockstream-local-test-only -X PUT "http://127.0.0.1:19021/$bucket"
echo "$PGHOST"
ROCKSTREAM_NATIVE_EXCLUSIVE=confirmed target/debug/rockstream native init 19021 "$bucket"
```

After `ready`, enter `sales` and `orders` on separate lines. In a second
terminal replace PATH_FROM_ECHO with the printed directory and run

```sh
psql -X -h PATH_FROM_ECHO -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c "BEGIN; UPDATE customers SET region='West'; INSERT INTO orders VALUES (102,1,20); COMMIT;"
```

Poll `sales` until West has count 2 and revenue `"3000"` in cents.
`orders` returns ID, amount cents and checked numeric(4,2) cents. Set order
102 to 100.00 to freeze both projections with 22003. Only `orders stale`
can now return the preceding result in this session. Reversal leaves this group frozen.
`begin` holds a copied snapshot until `end`, two seconds or a new group
failure. After expiry use `end` before reading again. `stats`, `maintain`
(flush and collect) and `collect` report current administrative state
outside the read snapshot. `quit` stops the worker.

## Handoff and limits

**Confirm exclusion for every launch.** The operator owns uninterrupted
custody of this bucket, source, slot, publication and launch rights. Stop the
old process, close its clients, verify its PostgreSQL sessions are gone and
drain all endpoint requests, including delayed uploads. The regression
closes and joins the old proxy and verifies session exit. A shell flag,
a free host port or a timeout cannot establish those facts. If uncertain,
remain stopped. Only after exclusion, with the original bucket still running,
use either command. Each claims a fresh epoch. `inspect` prints results,
sequence, cut and source without connecting to PostgreSQL. It refuses
failed orders. Use `inspect-stale` in its place to request the frozen
orders, original cut and failure explicitly.

```sh
ROCKSTREAM_NATIVE_EXCLUSIVE=confirmed target/debug/rockstream native inspect 19021 "$bucket"
ROCKSTREAM_NATIVE_EXCLUSIVE=confirmed target/debug/rockstream native resume 19021 "$bucket"
```

One native process may hold loopback TCP 45483. No cross-host failover,
DDL, slot manipulation, bucket reuse, versioning, external deletion, rollback,
migration, source resnapshot or automatic repair. Keep source WAL available
through downtime. A failed bootstrap can leave a slot and a partial database.
Preserve them for diagnosis and use a new fixture. Stopping this disposable
Silo **destroys the authority**. To retire this example after stopping the worker,
run `pg_ctl -m fast -w stop` and `docker stop "$bucket"`. The private
PostgreSQL directory remains available for manual removal.

* The [decoder](../../crates/rock-cli/src/native/cdc.rs) admits up to 32
  mutations and 16 KiB per transaction including bootstrap, fixed keys,
  32-byte regions and at most 32 MiB sampled source restart lag. A large
  or invalid transaction stops the stream at its parent even across restart.
* [Execution](../../crates/rock-cli/src/native/state.rs) keeps up to 256
  current source rows and bounded results, one receipt and one reader.
  Recovery rebuilds from those images. The 32 MiB and 100 million work
  kernel limits can reject smaller inputs, including 16 distinct new
  customer/order pairs together. Use eight pairs per transaction for
  the 128-region fixture.
* [Storage](../../crates/rock-cli/src/native/db.rs) lists the dedicated
  bucket before admission, charges undeleted objects and stops at 256
  objects or 16 MiB if collection cannot relieve pressure. Reserve 1,024
  objects and 64 MiB total for this fixture, including one interrupted
  operation, compaction, fencing and recovery. Above 768 objects, 48 MiB
  or 64 replay files, halt before writable reopen. Stop failed launch loops
  and correct the underlying condition before using the reserve again.
  Recovery targets 20 seconds under the [declared local envelope](https://github.com/trickle-labs/rockstream2/issues/683#issuecomment-7887027700).
  A one-second maintenance poll checks inventory even without input.
  Stop at the first sample showing 32 or more compaction metadata
  revisions without progress on compacted runs or the L0 watermark.
  A replacement may try again after the underlying fault clears.
  The harness supervises worker deadlines. Object operations have a 12-second
  stage timeout. Confirmed remote creation and accurate, durable presence of
  the latest prefix are required. A silently removed terminal WAL object
  could resemble an older valid database.

## Experimental MS-110 recovery

Use `ROCKSTREAM_NATIVE_MS110=1` only for a new isolated development
bucket. Never change formats on an existing store. Preserve the same
result count, exclusive supervisor and private endpoint across launches.
[Replacement](../design/consistency-and-storage.md#explicit-source-replacement-ms-110-proposal)
remains disabled.

The [admission ledger](../../crates/rock-cli/src/native/recovery_budget.rs)
counts every outgoing HTTP attempt through close, including background
tasks. It holds ambiguous PUTs until excluded recovery. Reconciliation uses
confirmed writes sampled before listing, plus subsequent and unconfirmed
writes. Only actual disappearance releases failed-deletion debt.
Ordinary work stops at 256 objects or 16 MiB and cannot spend the
recovery allowance. From there the total must stay strictly below
768 objects and 48 MiB, including reservations.

| Allowance | Maximum PUT attempts | Maximum PUT bytes |
| --- | ---: | ---: |
| Ordinary work between reconciliations | 120 | 5 MiB |
| Each of six recovery attempts | 64 | 4 MiB |
| Each of two offline cleanup passes | 4 | 512 KiB |

A recovery attempt includes the writer, fencing, compaction, owner flush,
shutdown and separate inventory and collection calls. The writer and
control handles each have 1,024 calls excluding WAL PUTs per grant after a read-only
preflight with 1,024 calls. Only WAL PUTs use separate slots, two at
activation, one for ordinary input and none during the offline drain. Refusal terminates the affected authority.
Stop launch loops. Exclude all processes, sessions, relaunch rights and
pending I/O before inspecting or retrying. An error or timeout never
proves an outstanding PUT failed.

Ordinary input leaves at most 64 replay files. Writable recovery requires
[verified continuity](../../crates/rock-cli/src/native/recovery_tail.rs)
through 66 and can append only one fence and one owner, at most 68 in
flight. For 67 or 68, run `rockstream native drain PORT BUCKET` under the
same exclusion and format settings. The [drain](../../crates/rock-cli/src/native/recovery_drain.rs)
replays without a WAL append, flushes a new owner through SlateDB and
checks every non-owner record against the selected tables after close.
It never serves or contacts PostgreSQL. Confirm process exit and drain
endpoint I/O before the next ordinary invocation.

Recovery recomputes whole remaining attempts from physical inventory and
unused identifiers. Normal opens require four attempts, maintenance
requires three. When space prevents entry, a bounded offline collection
may run alone and report failure. Resolve the cause and recheck exclusion.
For the terminal part of an interrupted recovery only, an excluded
supervisor may set `ROCKSTREAM_NATIVE_TERMINAL=confirmed` when the normal
minimum no longer fits. This requires one remaining attempt through 64,
three at 65–66 and two at 67–68. A terminal attempt has no promise of
another interruption. A further interruption can leave no safe activation.
It cannot increase any grant or admit ordinary
work without full replenishment. No unbounded retry guarantee applies.

## Overlapping results

The [MS-106 fixture](../design/native-overlap.md) is an opt-in development
path. Set `ROCKSTREAM_NATIVE_RESULTS` to `1`, `2` or `5` for init,
resume and inspection. Use a new private bucket. The count and definitions
are checked on reopen. Read `sales` and, when enabled, `r2` through `r5`.
The original `orders` group remains present in every mode. If R3 fails,
`r3` refuses and `r3 stale` reports its prior result and failure. An
initial failure has no prior result.

Five-result mode uses two independently bounded kernels. Each admits at most
32 MiB of logical kernel state and 100 million work units per application.
The combined kernel limits are therefore 64 MiB and 200 million work units,
in addition to source maps, result maps, serialization and the reader copy.
The source remains limited to 256 rows, the overlap head to 512 KiB encoded,
and a reader copy to 2 MiB encoded. Exceeding a bound stops the affected
operation. These are logical bounds, not a process memory limit. Use the
existing RSS containment measurement and report observed peaks.

For the comparison harness, `ROCKSTREAM_NATIVE_TRACE` may name a private
Unix datagram receiver. After durable commitment and feedback, the worker
sends the source cut using a nonblocking datagram. A full or unavailable
receiver stops the worker. Trace errors use the exit status rather than
writing to a potentially blocked diagnostic pipe. The harness must verify
that it received every expected cut. Receiver timestamps include scheduling,
feedback and tracing overhead.
