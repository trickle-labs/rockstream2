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

## Experimental MS-120 online view

Use `ROCKSTREAM_NATIVE_MS120=1` in a fresh, exclusively supervised
`ms120-v1` installation. Leave `ROCKSTREAM_NATIVE_MS110` and
`ROCKSTREAM_NATIVE_TERMINAL` unset. Keep `ROCKSTREAM_NATIVE_RESULTS`
unset for two groups or set it to `5` on every launch. The same exclusion,
drained endpoint, inspected owner, PostgreSQL continuity and
[recovery procedure](#experimental-ms-110-recovery) apply. A writable
inspection also changes the owner and may require an offline drain.
Resnapshot, cross-format migration and logical query replacement are disabled.

The extra `view` is the [regional COUNT](../design/native-overlap.md#workload).
It starts absent. Its first physical plan scans orders for a customer
change. Each replacement alternates between that plan and a customer
index. Reading `view` inside `begin` and `end` uses a copied result
(including absence), generation and cut. Existing session expiry applies.
`status` always describes the writer's latest operation.

| Line command | Effect |
| --- | --- |
| `build ID PARENT CUT` | Start from the current complete source cut. Use 0 for an absent parent, otherwise the active generation. |
| `status` | Check the operation, original and current boundaries, active identity, pending offsets or terminal outcome. |
| `step ID` | Request one private turn. Backfill copies at most four rows per turn. Replay applies one whole transaction per turn. |
| `verify ID` | Finish bounded work and verify at the current cut. Normal builds also advance automatically. |
| `activate ID CUT` | Select the verified generation. If the source advances, verify again at its new cut. |
| `cancel ID` | End the pending operation and retain the old binding. |
| `drop ID PARENT CUT` | Remove the active binding at the current cut while no build is pending. |

Use the decimal end position reported by the writer as `CUT`. Start with
operation 1 and increment once per admitted build or drop. The build ID
becomes the generation. Only the latest operation is retryable. After an
uncertain reply, exclude and drain the old writer, reopen and check
`status`. Retry the original command only with its original arguments.
A pending operation retains its snapshot and full suffix in the database.
Private offsets and verification restart from zero. The original 20-second
deadline continues under the supervised clock. Expiry or capacity
cancellation requires a new operation to build again.

The [reservation](../design/consistency-and-storage.md#online-view-lifecycle-ms-120)
covers 32 current rows, four retained transactions and 32 retained changes
in total. The head is capped at 32 KiB for two groups and 96 KiB for
five results. The [ledger](../../crates/rock-cli/src/native/recovery_budget.rs)
admits a pending append through 56 replay files, 26 effective objects
and strictly below 3.25 MiB, subject also to all identifier and successor
checks. Temporary growth during compaction or outstanding deletes can
prevent renewal. Let maintenance reclaim space before starting a new
operation. Budgeting takes no advance credit for deletion.

Only this fresh profile limits stock writers to four L0 tables to reserve
space for mandatory offline flushes. One job merges the oldest L0 inputs
with the sole existing sorted run (at most eight sources). Rewriting
that run avoids a separate competing job. Stock startup allows 25 work
PUTs and the pending grant allows 21. Both retain four GC PUTs and
two WAL slots. Recovery can finish a scheduled merge and clear a full L0.
After flushing the owner, startup waits for fewer than four L0 tables
and no active merge before collection. No new data can enter during this
wait. At most two checkpoint prunes may be due during collection,
leaving two writes for the GC boundaries. During service the monitor
and explicit maintenance defer busy passes and refresh the ordinary
grant against actual inventory. The wait shares the 12-second collection timeout and
20-second activation deadline. A failed collection earns no deletion
credit. Online admission uses the resulting inventory without another
GC pass. An older experimental store already at eight L0 tables
can stall in a mandatory offline drain with compaction disabled. Stop at
the deadline and preserve the store for investigation. Do not loop
restarts, delete live objects or change formats to recover it.

## Experimental MS-130 application SQL

Use a fresh isolated `ms130-v1` installation under the same exclusive
[online supervisor and bounds](#experimental-ms-120-online-view). Set
`ROCKSTREAM_NATIVE_MS120=1`, `ROCKSTREAM_NATIVE_RESULTS=5` and one
`ROCKSTREAM_NATIVE_SQL` definition on every invocation, including inspection
and drain. For example, select customers and their orders with

```sh
export ROCKSTREAM_NATIVE_SQL='SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id;'
```

The [seven fixed queries](../planning/implementation-plan.md#application-sql-contract)
are numbered 1–7 in display order. The bounded PostgreSQL parser accepts
the specified syntax trees against the exact catalog. The input limit is
512 bytes. Changed expressions, additional clauses, NOT IN and other
subqueries are unsupported. Changing the definition requires a fresh
installation. There is no import from earlier formats or migration on open.

The five base groups remain active. The extra group uses the same
`build`, `verify`, `activate`, read, cancel and drop controls as the
online count. An active `view` reports the generation, physical plan,
source cut and sequence, query number, PostgreSQL type names, scale and
weighted rows. Each entry is a pair of a cell array and a positive
multiplicity. Numeric cells are signed cents at scale 2. JSON null denotes
SQL NULL. Row order is unspecified.

The scan plan inspects the bounded images for affected keys. The indexed
plan uses order IDs grouped by customer, or by amount for scalar extrema.
Both keep all current rows, including unmatched orders. The last active
update's `status.access` counts copied images, affected customer keys,
logical probes and visited images. It excludes tree internals, staging
of index changes, encoding and physical I/O. Lifecycle and recovery also
pay for copying and validating complete state. These measurements carry
no general locality or production performance guarantee.

## Experimental MS-140 application profile

The [MS-140 contract](../planning/ms140.md) selects a fresh `ms140-v2`
development installation. It is not a qualified deployment or a migration of
an earlier installation. Use the existing exclusive supervisor, endpoint,
MS-120 settings and five-result configuration with one fixed MS-140 SQL
binding. Set `ROCKSTREAM_NATIVE_MS140` to a private 32-byte key file, mode
`0600`, `ROCKSTREAM_NATIVE_TARGET` to `sales`, `view` or `group`, and
`ROCKSTREAM_NATIVE_PRINCIPAL_0` through `_2` to distinct `file:/...` credential
references. The debug binary requires `test-publication-gate`. Keep the same
configuration, key and supervised `ROCKSTREAM_NATIVE_CLOCK_ORIGIN_MS` through
activation, inspection, drain and recovery. The [fixture](../../scripts/check-native-ms140.py)
and [supervisor](../../scripts/native_ms140_supervisor.py) show the local
setup and command exchange; the administrative pipe is private to the owner.
The supervised clock combines the origin with monotonic elapsed time and stops
on regression, overflow or disagreement with wall time over 100 ms. Expiry
wins at equality. See [configuration and clock](../../crates/rock-cli/src/native/subscription.rs).

The owner grants SELECT by `grant SLOT REVISION MASK`: mask 1 grants a
single-member target; the two-member group requires mask 3. Revisions increase
by one. Changing a grant terminates that principal's existing subscription;
regrant does not revive it. Applications authenticate each request using the
configured credential. The private supervisor forwards typed commands as
`app SLOT CREDENTIAL GENERATION REQUEST OPERATION [TOKEN]`, where operations
are `register`, `pull`, `ack`, `renew`, `cancel` and `status`; pull and status
use request 0, and pull and ack require a token. Never expose the owner pipe or
credentials in logs. See [authentication](../../crates/rock-cli/src/native/identity.rs),
[grants](../../crates/rock-cli/src/native/state/delivery/access.rs) and
[protocol](../../crates/rock-cli/src/native/state/delivery/protocol.rs).

Register protects a complete snapshot and its following history. Pull the
snapshot from its beginning through its end, acknowledge its end, then pull and
acknowledge each complete successor. Interrupted units replay from their last
acknowledged boundary; unchanged results still advance and group delivery
includes an empty member frame. A client must stage and validate the complete
unit and atomically persist its bags and cursor before acknowledgement; replay
is at least once, not exactly once for external effects. The [example client](../../scripts/native_ms140_app.py)
uses local durable state. Tokens use domain-separated HMAC-SHA-256 with the
installation key and are bound to identity and position; tokens are not
authentication. Wrong scope, revocation, expiry and missing protected history
fail explicitly. A durable read pin is separate from subscription retention.

Start a fresh slot at generation 0 and mutation request 1. Registration returns
its new generation, a snapshot handle and a binding. Each begin, rows and end
frame repeats the binding, snapshot flag, source sequence, cut and xid. The
binding identifies the schema with `v1.sales.`, `v1.orders-balances.` or
`v1.view.N.` for query N, followed by the tag. The last cell of each row
is its signed multiplicity. Pass the most recent token to each pull within a
unit. Only an end token can acknowledge that unit. An interrupted client
discards uncommitted frames and starts again from its snapshot handle or
previous acknowledged end. A lost acknowledgement can be retried with the
same request number and token. A pending acknowledgement makes no durable
promise. Resolve it before consuming the next unit. On `RS_CURSOR_EXPIRED`
(SQLSTATE `55000`) register a new snapshot. If a renewal reply was
lost, ask for `status` on the same generation first. With uninterrupted
authorization, the expiry error on `status` includes `generation` and the last
committed `request`. Register with that generation and the next request number.
Expired cursors cannot pull frames. At the upper, `current` means no successor
yet and `end` means the stream has been sealed by drop.

The owner uses `protect N`, `protected N` and `release N` with increasing pin
IDs beginning at 1. For a view the response identifies the logical generation,
physical plan at publication, sequence, xid and mapping revision. The old cut
stays readable across same-semantics replacement and drop until release or
expiry. A pin is independent of grants on application slots. An expired read
returns `RS_SNAPSHOT_EXPIRED`.

For a separate direct-source installation set `ROCKSTREAM_NATIVE_MS140_DIRECT=1`.
The trusted owner uses `direct status GENERATION_TOKEN` and
`direct write GENERATION_TOKEN SEQUENCE JSON` with the registered generation
token. JSON is a nonempty array of keyed customer or order insert, update and
delete mutations; updates provide the complete new image and the engine derives
the old image. The [direct proof driver](../../scripts/native_ms140_direct_proof.py)
shows the initial generation token and runnable transaction examples. Exact
retries resolve the durable receipt; conflicting or skipped identities fail.
The response token follows the selected remote commit. Direct and CDC sources
use separate installations and cannot be mixed. See [direct commands](../../crates/rock-cli/src/native/direct.rs)
and [mutation validation](../../crates/rock-cli/src/native/state/direct.rs).

The group target publishes orders and customer balances together; last-order
removal removes the balance. There are three subscription slots, one separate
pin, up to three unacknowledged successors per slot and four retained positions.
Each position is bounded to 32 weighted rows and 8 KiB; pages contain at most
eight rows. Leases last 60 seconds with a 120-second hard lifetime; pins last
120 seconds. Direct transactions allow at most 32 mutations and 16 KiB. These
limits coexist with the inherited 32-image, 32 MiB, 100-million-work and
physical recovery limits; capacity can reject earlier. Pending builds defer
some controls and preserve their terminal reservation. Consult the
[full admission and recovery contract](../planning/ms140.md#admission-and-cold-recovery)
for the complete bounds and failure actions.

### MS-140 re-registration after a grant revision

A grant revision ends the old subscription, even if the owner later restores
the same SELECT rights. Discard incomplete frames. Do not delay revocation
to settle an outstanding request. The expiry procedure above requires
uninterrupted authorization.

* **Before a revision**, if access still permits it, stop further mutations
  for that slot and resolve any uncertain submission with the selected
  owner. After a writer failure, first follow the
  [handoff and recovery rules](#handoff-and-limits). Use authenticated
  `status` for the same generation once the earlier request can no longer
  commit later. Keep the confirmed generation and request together with
  the installation, principal and slot. An attempted request or a pending
  reply is insufficient.
* **After full regrant**, the same principal can register a fresh snapshot
  if it already knows the last committed generation and request and can
  exclude any intervening slot mutation. Use that generation and exactly
  the next request number, subject to the normal admission limits. Stop
  if the counter is exhausted. Use the new binding, discard the old cursor
  and apply the complete snapshot before acknowledging. The snapshot
  cannot establish which transitions occurred during the gap.
* **If the predecessor is uncertain**, stop using the slot. Do not guess
  request numbers, restart at generation zero or use registration as a
  probe. Keep the slot unavailable pending a separately reviewed recovery
  mechanism. A fresh worker restores the selected request from object
  storage, but the existing supervisor cannot retrieve it for a revoked
  generation. Repeating a grant confirms only its revision. Neither
  delivery statistics nor pin inspection identifies the request.

For example, if renewal request 4 was lost in transit, request 3 may still be
current. If only the reply was lost, request 4 may have committed. Registration
then needs request 4 or 5 respectively. After revocation and regrant both
histories reject old status and renewal attempts, even at hard expiry.
[The recovery test](../../crates/rock-cli/src/native/state/delivery/tests.rs)
exercises both histories. No revoked progress becomes available to a newly
authorized recipient. See [MS-140](../planning/ms140.md#protection-and-client-state)
and [ADR 0019](../adr/0019-security-and-tenant-isolation.md).

### MS-147 immutable subscription access

For `ms147-v1/`, the [MS-148 contract](../planning/ms148.md#incarnation-bound-subscription-grants)
supersedes the renewable lease rules above. The writer issues a grant for up
to 60 elapsed seconds. The deadline is fixed at acquisition. Restart, recovery,
ownership transfer, retirement or uncertain elapsed time can end access sooner.
Subscription validity across an incarnation change needs no clock continuity.
The supervised clock and original seal inputs still apply to independently
timed durable obligations and store verification.

Use the same authenticated `register` command to acquire a new subscription.
Start at generation 0, request 1. To reacquire after access ends, use the last
selected generation and the next request number. Inspect `status` on your last
known generation, or retry an ambiguous registration with its original
generation and request. An exact retry recovers the original binding only
while its grant is valid. The `RS_CURSOR_EXPIRED` response gives the selected
generation and request for an expired status or registration retry. A minimum
of five seconds between acquisitions per slot still applies. `renew` returns
`{"error":"renew unsupported"}` without consuming a request number.

A fresh registration returns a new binding and the snapshot handle for the
current complete result. Start a fresh staging bag, apply the complete snapshot
in one transaction and commit its cursor before acknowledging. Use only the
new binding for subsequent signed edits. The [reference fixture](../../scripts/native_ms148_ack.py)
uses a separate SQLite application image per generation. Intervening events
may be missing between the last old acknowledgement and the new snapshot.

If you already received a complete unit, retain its signed end receipt and
retry the exact acknowledgement when needed, including after a worker loss.
This can settle the protected old unit while it is still retained. It grants
no new reads. Finish any such acknowledgement you need before explicitly
replacing the slot. Reacquisition retires the old position and stale
generations cannot acknowledge the replacement. Independent `protect` pins
keep their own retirement rules. Supported stores are opened in place and old
renewable handles have no active grant after upgrade.

## MS-149 regional Sales dashboard

[MS-149](../planning/implementation-plan.md)
is a [formally accepted local dogfood example](https://github.com/trickle-labs/rockstream2/issues/858#issuecomment-8178826360) tracked in [#858](https://github.com/trickle-labs/rockstream2/issues/858).
Use a prepared macOS host with Docker Desktop running and its socket accessible
to the launch process. Confirm access with `docker info` before launching; a
sandbox that cannot reach the socket will fail preflight before creating a
fixture. Stop on that failure and use the documented prepared host rather than
weakening fixture checks or changing socket permissions.
Build the debug binary with the publication test gate, then launch the disposable
PostgreSQL 18.7 / pinned Silo demonstration:

```sh
cargo build --package rock-cli --locked --offline --features test-publication-gate
python3 -Bu scripts/native_ms149_dashboard.py target/debug/rockstream
```

The driver prepares only its fresh source fixture, then prints the committed
SQLite Sales bag and source position through seed, four transactions, a client
reopen, and supervised writer replacement. PostgreSQL expectations and the Q4
`EXISTS` companion check stay in the external fixture. Normal exit verifies
subscription-slot retirement and removes the disposable Silo and PostgreSQL
resources. If the driver reports uncertain fixture custody or a failed cleanup,
preserve its redacted output and follow the fixture reconciliation instructions;
do not reuse or manually clear that fixture. This example is not a deployment
or production qualification.

## PostgreSQL condition monitor (#873)

The [scoped implementation](https://github.com/trickle-labs/rockstream2/issues/873)
adds a disposable application-side monitor on the existing opt-in
`ms147-v1/` Sales subscription. The offline terminal example needs only
Python 3 and SQLite from its standard library; it starts no service or
live fixture:

```sh
python3 -B scripts/native_condition_monitor.py --offline-demo
python3 -B -m unittest discover -s scripts -p 'native_ms140_condition*_tests.py'
```

The demonstration supplies synthetic complete delivery units for the
five illustrative Sales cuts from #873. It shows the committed bag,
source sequence/cut, OPEN/CLEAR for West revenue strictly above 2,900
cents, and counts since the snapshot baseline. Sampling seed, step 2
and step 4 sees no openings; the complete synthetic history records one
opening and one resolution. These are offline expectations, not new
PostgreSQL workload, throughput, availability or prepared-host evidence.

The application entry point is [ConditionClient and observe_unit](../../scripts/native_condition_monitor.py).
For the separately authorized prepared-host demonstration, a trusted
authenticated supervisor may construct one ConditionClient in a fresh private
0700 directory with its immutable Sales registration binding. Only one owner
and connection may use the application image; concurrent image writers are
unsupported. Supply `observe_unit(client, pull, start_token)`, where
`pull(token, remaining_seconds, max_response_bytes)` makes one actual
authenticated request on that grant. The supervisor must enforce the passed
remaining timeout and 8 KiB serialized response bound before JSON decoding.
The application bounds an episode to six frames and 20 seconds and discards
a late response rather than committing it. Do not connect an application
directly to the administrative pipe, export signing keys, pass PostgreSQL
oracle rows into this adapter, or use cached responses as authorization.
The returned observation exposes a report and, only after a complete
unit commits, an opaque receipt for the supervisor to acknowledge.
Resolve ambiguous Ack using the existing exact request/receipt protocol;
replay from the last acknowledged boundary with the same local image.
The app neither issues grants nor changes retention or permissions.
The live recovery demonstration requires separate authorization. Offline
checks of the transport and client do not qualify the prepared-host run.

### Prepared-host live runner

The [live fixture runner](../../scripts/native_condition_live.py) reuses the
[MS-149 prepared-host prerequisites](../../evidence/ms149/README.md#reproduction),
exclusive fixture custody, source pinning, request and deadline bounds, and
normal drain/replacement/cleanup paths. Run only within the separately
authorized scope, on the verified PostgreSQL 18.7 and pinned local Silo
host with a fresh disposable fixture and no protected historical key access.
From a clean checkout of the reviewed candidate:

```sh
cargo build --package rock-cli --locked --offline --features test-publication-gate
python3 -Bu scripts/native_condition_live.py target/debug/rockstream
```

The runner independently checks the complete PostgreSQL bag and exact cut
after the monitor processes each authenticated signed delivery unit. It
simulates a client disconnect between complete partial-unit replies and a
lost Ack response, then checks same-grant reopen and exact replay. After
one supervised, finalized writer replacement it requires old-grant refusal,
observes two distinguishing source cuts without a valid grant, and checks
UNKNOWN across that interval. Reacquisition starts a separate baseline;
the next committed update must advance its count correctly. It records
elapsed time and fixture resource counters. A failed real transport request
stops the fixture; no automatic retry is attempted. The script remains a
prepared-host candidate until live evidence and review are recorded in #873.
No production or historical event-retention claim follows.

The SQLite application transaction advances the complete signed bag,
condition state, counters and cursor together before Ack. Unchanged
complete successors count as covered without creating transitions.
A snapshot is a baseline (even when already OPEN), exact replay counts
nothing, and interrupted pages are discarded. An authenticated current
response can confirm the exact local cursor but does not prove subsequent
freshness. Reports describe only the observed committed cut. A disconnect
hides the current result until a successful same-grant observation.
A refused, expired, replaced, incompatible or missing-history grant
invalidates the image; never bridge the gap. Reacquire explicitly with a
new binding/private image and start a snapshot baseline with unknown
pre-baseline coverage, even if both endpoint values match. If local
state is lost, do not infer historical counts from a fresh bag.

This is a single-consumer reference for the fixed rule, not Rockstream
durable incident history, an alert service, independent client-side token
authentication, or a supported production contract. It uses the existing
trusted transport and signed opaque cursor format; no engine changes or
new version credits. All MS-153 safeguards remain in force.

## Experimental MS-140 sales retention

This earlier sales-only experiment is historical; the application profile above supersedes its scope.

The first [retention experiment](../../evidence/ms140/README.md) uses the
five-result configuration above with query 1, a fresh `ms140-v1` installation,
and a debug binary with `test-publication-gate`. The fixture supplies
`ROCKSTREAM_NATIVE_MS140` as the path of its private 32-byte key file on
every activation. Treat the owner and its stdin and stdout as trusted.
There is no public authentication endpoint. The supervisor simulates three
principals. Never connect an application directly to this administrative pipe.

A subscription selects base sales at a committed source boundary. The head
stores each complete bag once, retaining the suffix from the oldest active
position through the published head. In this schema each region needs at
least one customer and one order, so 32 current images allow 16 sales rows.
Adjacent bags yield at most 32 signed edits, served in pages of eight.
An unchanged result still has a distinct transaction and an empty page.
Only the end token acknowledges a unit. Restart an interrupted snapshot
at its original beginning, or an interrupted commit from its predecessor.
Keep client state through worker loss. The first client stages a complete
unit in memory and does not cover loss of the application itself.

The private [driver](../../scripts/check-native-ms140.py) registers, fetches,
acknowledges, cancels and revokes. Each control commits in the same store
as the data. The fixture uses continuous supervised UTC, a 60-second lease,
a 120-second maximum lifetime and expiry on the fourth unacknowledged
successor. A terminal or revoked slot cannot replay. The test checks expiry
while the original lease would still permit delivery. Missing history
inside live protection fails closed. No surviving worker files participate
in recovery. Configure a new key and namespace for a new run.

The first experiment separates active subscriptions from pending builds.
The five-result head and all recovery and physical limits remain in force.
The 32-image ceiling is independent of kernel work admission. Some legal
image sets can be reached through small commits even when a single large
transaction exceeds the work limit. A refused transaction must never be
split by the service. The [full contract](../planning/ms140.md) also requires
group delivery, application grants, simultaneous lifecycle changes and
pinned reads. These are outside this experiment.

## Experimental MS-110 recovery

Use `ROCKSTREAM_NATIVE_MS110=1` only for a new isolated development
bucket. Never change formats on an existing store. Preserve the same
result count, exclusive supervisor and private endpoint across launches.
The current recovery format uses the `ms110-v3` prefix; prior candidate
formats are not migrated and a bucket containing another MS-110 prefix is
rejected before SlateDB opens it.
The selected owner row uses a canonical `:n`, `:h` or `:l` continuation suffix
for normal, high-tail and low-tail recovery. Unstaged owner rows are rejected;
the continuation changes in the same durable owner flush as the verified drain.
[Replacement](../design/consistency-and-storage.md#explicit-source-replacement-ms-110-proposal)
remains disabled.

**MS-147 installations under MS-148 (supervised operational baseline).** Use the [revised allocations and
recovery procedure](../planning/ms148.md#ms-148-resource-contract) for
`ms147-v1/`. The earlier numerical grants below describe the older profiles.
Following the [formally accepted MS-153 architectural closeout](https://github.com/trickle-labs/rockstream2/issues/924#issuecomment-8303430823)
(documentation integrated at `c189c434abfbba167c209d01d4a2874768a1bb4d`),
**supervised writer replacement**
remains the operational baseline: width one, zero new version credits, no
automated restart, no same-writer replenishment, and preventive maintenance
explicitly disabled by default.

* **Exclusive custody and finality.** Before every launch, inspection, drain,
  or replacement, the operator must establish exclusive control of the bucket,
  source, slot, publication and launch rights, exclude all prior senders
  (including paused workers), and confirm completion or irrevocable suppression
  of their mutations. A stopped process, timeout, free port, credential rotation
  or clean listing alone cannot establish finality. Pause while finality,
  provider consistency, or time continuity is uncertain.
* **Admission thresholds and fail-closed behavior.** Under restored service use
  the existing verified open and eligible drain paths; never remove objects by
  hand. Budget supervised service at **1,024 remaining versions**, **384 objects**
  or **80 MiB** (and earlier for a pending Build, which projects `2N + 646 + 135`
  versions — `2,829` at `N=1,024`; ordinary data requires `129`, control `1`).
  Ordinary grants stop at effective inventory `E >= 1,536` objects or
  `>= 160 MiB`, and hard stops remain strictly below `2,560` objects and
  `256 MiB` including dispatched exposure. Missing, conflicting or stale
  evidence fails closed before affected cleanup, epoch claim, fence, `ready`, or
  source feedback.
* **Accepted recovery guarantees vs. historical endurance evidence.**
  Distinguish the historical **SlateDB 0.18.1** MS-148 three-window assisted
  endurance evidence ([sustained report](../../evidence/ms148/sustained.md):
  6,084 changes in each of six assisted live histories; uninterrupted runs
  stopped before one window) from the scoped **SlateDB 0.19.0** recovery
  acceptance (`#900` detectable contradictory `LIST` pagination refusal and one
  bounded object-only recovery history, [accepted](https://github.com/trickle-labs/rockstream2/issues/924#issuecomment-8292156832);
  `#901` pre-epoch WAL-end agreement on ordinary reopen including sparse
  visibility controls, [accepted](https://github.com/trickle-labs/rockstream2/issues/924#issuecomment-8299163913);
  parent `#727` closed as completed). Neither `#900` nor `#901` requalifies
  long `0.18.1` endurance runs on `0.19.0` or establishes unrestricted provider
  fault tolerance or production readiness. Internally consistent unwitnessed
  `LIST` omissions remain governed by the qualified provider strong-consistency
  assumption.
* **Subscription reacquisition.** A replacement writer starts with zero active
  subscription grants. Clients follow
  [immutable subscription access](#ms-147-immutable-subscription-access):
  `renew` returns `{"error":"renew unsupported"}`; reacquisition uses
  authenticated `register` with the last selected generation and next request
  ID (subject to the 5-second per-slot throttle) and applies the new snapshot
  atomically before signed edits. Previously issued signed end receipts may
  settle protected units before replacement or retirement.
* **Preserved limitations.** Keep the hold on historical `Renew` selected at or
  after expiry, retain all historical failures and the MS-153A.2 32-image
  observe-only evidence ([#953 archive](../../evidence/ms153a/a2-final/README.md),
  [#954 corrected archive](../../evidence/ms153a/a2-verified/README.md)); the
  funding preflight correction is not credit installation, live qualification
  or authority to resume warm replenishment (`authorizes_a3: false`, `#897`
  deferred). Keep the historical protected key directory untouched with
  unresolved custody. See
  [MS-153 closeout and roadmap disposition](../planning/implementation-plan.md#ms-153--architectural-closeout-and-roadmap-disposition).

The [admission ledger](../../crates/rock-cli/src/native/recovery_budget.rs)
counts every outgoing HTTP attempt through close, including background
tasks. It holds ambiguous PUTs until excluded recovery. Reconciliation uses
confirmed writes sampled before listing, plus subsequent and unconfirmed
writes. Only actual disappearance releases failed-deletion debt.
Ordinary work stops at 256 objects or 16 MiB and cannot spend the
recovery allowance. From there the total must stay strictly below
768 objects and 48 MiB, including reservations.
During an explicit replacement, the 100-million-unit evaluation ledger
starts before authority open. It charges bounded recovery-tail object bytes
and record/head validation before predecessor hydration and candidate work use
the remaining budget.

| Allowance | Reserved object/PUT grant | Reserved PUT bytes |
| --- | ---: | ---: |
| Ordinary work between reconciliations | 120 | 5 MiB |
| Each of six recovery attempts | 64 | 4 MiB |
| Each of two offline cleanup passes | 4 | 512 KiB |

The active recovery grant counts as one of the six available attempts. Reopen
preflight reserves the current grant plus the remaining attempts, and each
confirmed retry recomputes available credits from retained inventory and
monotone identifier highwaters.

Within a cleanup grant, dispatch admits at most one manifest rewrite when
expiry pruning was reserved, plus one write to each 20-byte GC boundary key.
That is at most three dispatched PUTs; failed or ambiguous attempts still
consume their grant and identifier.

Manifest objects are capped at 512 KiB minus 40 bytes. This leaves room in
either cleanup grant for a full manifest rewrite and both fixed GC boundary
values (at most 20 bytes each). Inventory and the dispatch layer enforce the
same manifest cap; other objects retain their 2 MiB per-object limit.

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
flight. An ordinary open also requires the manifest writer epoch to match
the epoch reconstructed from the verified tail. If an open advanced the
manifest without leaving its fence or owner in the WAL, stop ordinary
opens and run `rockstream native drain PORT BUCKET` under the same
exclusion and format settings. This prevents another stock open from
making that incomplete epoch indistinguishable from an interrupted drain.
The [drain](../../crates/rock-cli/src/native/recovery_drain.rs) is allowed
for that interrupted-open state, for a verified 67–68-file suffix, and
explicitly at 63–66 files when stock admission does not fit and the drain's
own reserve does. It replays without a
WAL append, flushes a new owner through SlateDB and checks every non-owner
record against the selected tables after close. It never serves or contacts
PostgreSQL. Confirm process exit and drain endpoint I/O before the next
ordinary invocation.

For Normal and Low maintenance, each durable manifest epoch gap debits one
attempt even when it came from a stock open. The generic suffix carries five
drain attempts and stops before an admission that cannot retain a current and
successor recovery grant. High continuation and the Low/896 sentinel keep
their separately funded three-pass sequence. The manifest-only stock-open
case and two further interrupted drains are included in the recovery runner.
A Low continuation with one or two manifest-only open gaps is retried only
after the current physical inventory and unused identifiers fund a new
complete horizon; the stale owner tail does not grant additional capacity.

Before a fresh writable worker acknowledges the current source cut or emits
`ready`, it verifies that the current grant plus six future recovery attempts
fit. Later activations consume one of the current-inclusive grants retained by
the previous ready writer; they recompute the remaining finite horizon from
physical inventory and unused identifiers. A storage or successor limit
discovered at startup refuses the worker before feedback or `ready`.

Recovery recomputes remaining attempts from physical inventory and unused
identifiers. A fresh writable open reserves its current 64-object/4 MiB
startup grant plus six future recovery attempts, the 120-object/5 MiB ordinary
pool and two cleanup passes: 576 objects/34 MiB before startup. After spending
the current grant, it preserves the six-future-grant reserve and ordinary
allowance. The complete fresh continuation requires 1,264 unused identifiers.
At or above the
256-object/16 MiB pressure trigger, startup still runs bounded collection;
failed deletions remain charged, and MS-110 admits recovery only when the
remaining current, ordinary, recovery and cleanup budgets fit under the
existing physical ceilings. After a 67–68-file High drain, the High-to-Low
maintenance continuation is three drain passes, so its physical admission
reserves the current 62-object/3.5 MiB drain, two future 64-object/4 MiB
grants, and the ordinary and cleanup pools: 318 objects/17.5 MiB. The first
67–68-file drain reserves its current 62-object grant plus five future
64-object recovery grants, ordinary work and cleanup: 510 objects/29.5 MiB.
That covers two interrupted drains and a successful third, then the three-pass
High-to-Low drain while all six drain grants remain physically retained. At
the pressure trigger the initial reserve projects to 766 objects/45.5 MiB,
below both strict ceilings. Prior
interrupted drains debit those grants before retry. At 441 objects/18.5 MiB,
the full reserve peaks at 759 objects/36 MiB and remains admissible even if a
previous deletion failed; the failure earns no credit. After three maximum
drain grants, later Low stock admission can still require measured collection
before it fits. Low stock admission reserves its current 64-object/4 MiB grant,
six future grants, ordinary work and two cleanup passes: 576 objects/34 MiB.
A nonfresh writable reopen consumes one of the grants retained by the prior
ready writer and keeps the remaining grants, so
repeated interruption consumes a finite horizon without charging the same
current grant twice. A Low owner at the 896-ID pre-cleanup sentinel also
reserves three passes: 318 objects/17.5 MiB for the current drain, two future
grants, ordinary and cleanup pools, plus one ID for an expiry prune before the
drain. After that prune, the three-pass drain suffix is 895 IDs. A normal
low-suffix maintenance open reserves
its current 62-object/3.5 MiB drain plus five recovery attempts and those
ordinary and cleanup pools: 510 objects/29.5 MiB. Every later
activation rechecks its own current grant and the remaining horizon. When
space prevents entry, a bounded offline collection may run alone and report
failure. Resolve the cause and recheck exclusion.

Before any activation can write, admission checks unused headroom in each
monotone identifier namespace against the complete continuation demand. The
manifest, compactions revision, writer epoch, compactor epoch, sequence row,
WAL and sorted-run counters are checked independently; headroom in one cannot
cover exhaustion in another. Stock activation is capped at 64 PUTs and an
offline drain at 62. Physical object and byte admission remains a separate
check:

The physical reserve also includes the next stage. A Normal or Low stock activation
at 63–64 files reserves two 64-object startup grants and the 510-object
67–68-file High horizon: 638 objects/37.5 MiB. At 65–66 files it reserves one
startup grant plus that High horizon: 574 objects/33.5 MiB. If stock admission
does not fit at 63–66, it refuses before writing; an explicit offline drain is
available at those suffixes when its own reserve fits. This composes the two
startup interruptions with the later drain under the existing strict ceilings.
The scalar values below describe projected operation tails from the staged
trace. They are not production admission thresholds: production admission
uses the per-namespace highwater vector and demand for the current verified
state. A Low owner below the High-to-Low staged tails recomputes its successor
from actual inventory and per-namespace headroom on every cold open. The owner
tail does not replenish identifier headroom.

| State before activation | Projected scalar tail marker, not an admission floor |
| --- | ---: |
| Fresh store before the first writable open | 1,264 |
| Carried Normal continuation, 0–62 files before a writable open | 1,080 |
| 63–64 files before a stock open | 2,006 |
| 65–66 files before a stock open | 1,822 |
| 63–66 files with one initial epoch gap, before maintenance and an expiry prune | 958 |
| 67–68 files before the first High drain and an expiry prune | 1,638 |
| After one interrupted High drain, with one cleanup ID | 1,576 |
| After two interrupted High drains, with one cleanup ID | 1,514 |
| After successful High drain, with a High owner and before the Low/0 drain | 1,451 |
| High/0 Low-transition drain entry | 1,451 |
| After one interrupted High/0 Low-transition drain | 1,388 |
| After two interrupted High/0 Low-transition drains | 1,326 |
| After successful High/0 Low-transition drain, before writable reopen | 1,264 |
| After the first Low writable reopen | 1,080 |
| Low pre-cleanup sentinel after the next Low writable reopen | 896 |
| After one interrupted Low drain | 834 |
| After two interrupted Low drains | 772 |
| After successful Low drain, before writable reopen | 709 |

The earlier scalar model gave an uncarried nonfresh open one cleanup ID above
its computed admission tail while keeping the persisted owner tail at the
no-prune marker. For the 63–64 to 65–66 sequence, it projected R=2,006 to
R=1,822 and owner tail=1,821. Those values explain the historical trace; they
do not replace the current typed admission check.

The typed demand is checked before SlateDB can append a fence, owner or
maintenance object. Each interruption consumes its actual PUT identifiers;
deletion never restores them. The High owner records the projected remaining
tail. A High continuation
always goes to the exclusive drain, including after a successful drain at
67–68 files; it cannot enter a stock open before the Low owner is durable.
The initial High drain therefore leaves a 1,451-ID High tail. The subsequent
High/0 drain retains enough room for two further interrupted drain attempts
and a successful Low owner flush. After that owner is durable, the 1,264-ID
tail carries the first writable reopen and Low continuation. Two interrupted
High drains at 67–68 remain recoverable by the next drain. If that recovery
attempt is interrupted too, another ordinary retry is refused before mutation.
The Low drain similarly allows two interruptions before refusing another attempt.
Physical inventory and its reserves are checked separately on every
admission and refresh. The values in this table are identifier floors, not
proof of physical enforcement; the physical object and byte checks remain
separate requirements.

Offline cleanup is a separate invocation. Each pass is bounded to four PUTs
and 512 KiB and checks that the projected physical inventory stays below both
ceilings. SlateDB writes fixed GC boundary keys, so these writes consume
physical capacity but do not consume the monotone identifier headroom in the
table. This also applies to in-process maintenance overwrites of those keys.
Checkpoint expiry pruning may append one manifest object. Cleanup waits up to
the configured two-second checkpoint lifetime for all finite checkpoints to
expire, then reserves one identifier for the single pruning update. A later
deletion retry sees the pruned manifest and needs no new identifier. Each pass
allows at most one manifest PUT and one 20-byte PUT to each fixed GC boundary;
the dispatch layer enforces these limits before storage. The 67–68 High tail
includes one expiry-prune identifier before the High/0 Low-transition drain.
Failed deletions remain charged in the inventory; cleanup can be retried after
the fault clears, and each new invocation rechecks the continuation floor and
physical reserve.

For the terminal part of an interrupted recovery only, an excluded supervisor
may set `ROCKSTREAM_NATIVE_TERMINAL=confirmed` when the normal minimum no
longer fits. Recovery-only admission is limited to the explicit drain command.
The grant count includes the current drain: six through 66 files and five for
the first 67–68 drain. Each interrupted drain consumes a grant; at 67–68 the
remaining minimum is four after one interruption and three after two. The next
drain can therefore recover from two interruptions; if it is interrupted, a
further ordinary retry refuses before mutation. Ordinary opens are
refused while High is selected, above 66 files, or when the writer epoch has a
gap. Terminal admission cannot start a writable worker or emit `ready`. After
a successful High drain, the Low/0 drain is still required; once the Low owner
is durable, a writable reopen must pass the full ordinary reserve. Each
ordinary grant rechecks actual inventory and unused identifiers. Failed
deletions cannot restore consumed identifiers. Repeated interruption is
bounded by charged attempts; no unbounded retry guarantee applies.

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
