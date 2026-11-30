# Local Silo conditional-write smoke probe

The SlateDB probe can also use Azure Blob Storage. Select it with
`ROCKSTREAM_G02_BACKEND=azure` and set `AZURE_STORAGE_ACCOUNT`,
`AZURE_STORAGE_CONTAINER`, and `AZURE_STORAGE_ACCESS_KEY` in the process
environment. Set `ROCKSTREAM_G02_RUN_ID` to a freshly generated UUID v4 and
reuse that same ID for all processes belonging to one test run. The probe
requires this ID and confines all object-store operations, including SlateDB
operations, to `rockstream-g02-<uuid>/` within the container. The Silo backend
remains the default and uses `rockstream-g02-local/` in its disposable bucket.
An account key grants account-wide data access; use only a dedicated test
account and never commit or print credentials.

The Azure backend additionally requires `ROCKSTREAM_G02_JOURNAL_DIR` to name an
absolute, existing directory owned by the writer with no group or other access.
All path components must be real directories, not symlinks; each ancestor must
be owned by root or the writer and must not be group/other writable unless it
has the sticky bit. Directory and file descriptors are opened without following
symlinks, and the directory/file bindings are rechecked before each record.
This is a **trusted-directory contract**: the writer and every process with the
same OS identity or administrative access must not rename, replace, unlink, or
otherwise alter the directory or journal while a run is active. Binding checks
cannot defend against an adversary changing paths after a check. A separate
watchdog must be able to access the same durable directory.

Before invoking its configured HTTP transport for a mutation, the connector
appends and fsyncs a versioned JSONL intent in a new per-process journal file.
If recording fails, it does not call that transport. It
fsyncs a corresponding outcome after the response; failure to record an outcome
stops later mutations in that process, and the intent remains unresolved.
The journal records a random attempt ID, HTTP method, SHA-256 of the encoded
request path and declared body length; it never records URL queries, headers,
credentials, signed source URLs, request bodies or error text. Path hashes are
identifiers, not secrecy guarantees. A missing, truncated, malformed or
`ambiguous` outcome must be treated as unresolved. HTTP 202, 408, 429, 5xx,
transport errors, copy requests, and any query-bearing mutation (including
multipart) are conservatively ambiguous. A terminal record describes only the
observed response for one HTTP attempt, not a prefix-level cleanup verdict or
proof that other attempts cannot complete later. Each process journal is capped
at 8 MiB; exhaustion stops further writes and can leave an outcome unresolved.
The Azure HTTP transport disables automatic redirects, reqwest's retry policy,
connection pooling, and proxies; it uses HTTP/1, requires HTTPS, and has a
30-second request timeout. The pinned underlying Hyper client can retry a request
cancelled before it starts on a reused connection; HTTP/1 with no idle pool avoids
that reuse path, but this has not been verified against every transport fault.
SDK retries above that transport produce separate journaled attempts. These
records track transport calls and assume the configured client does not send
extra requests internally. A timeout leaves provider completion unresolved.

The `journal_status.inspect` reader counts total and unresolved attempts
from a directory descriptor pinned by the supervisor before launch. It expects
a dedicated directory and stopped writers. It rejects partial or malformed
records and cannot account for missing files.

This journal is evidence for a future independent watchdog, not a watchdog,
cleanup tool, automatic retry reconciliation, complete mutation inventory, or
cloud-run authorization. A separate durable run record and a verified process
or service in the required fault domain are still needed. Local fsync and the
SIGKILL regression cover process death; they do not establish host-loss or
power-loss durability. The journal has no credential management, and unverified
restarts or outstanding asynchronous provider operations remain inconclusive.

`journal_supervisor.py DIRECTORY RUN_ID TIMEOUT WRITER [ARGS...]` is a local-only
single-child observation harness. It pins an initially empty private directory,
starts the child with a minimal Silo-only environment, waits or sends SIGKILL on
timeout, reaps that child, and feeds the pinned directory to `journal_status`.
It reports process state separately from journal parse failures and unresolved
attempts. Even `no_unresolved_observed` means only that the inspected files
contain no unresolved records; quiescence and provider lifecycle remain
unverified, cleanup is always disabled, and the command always exits 2. It does
not sandbox the supplied executable or inspect/stop descendant processes. It
is not an independent persistent service, has no durable run record or restart
recovery, does not verify Azure lifecycle settings, and cannot authorize cleanup
or cloud writes. A local regression runs the actual journal connector in a
child, withholds a loopback server response until after the supervisor SIGKILLs
and reaps it, and checks that the attempt remains unresolved while cleanup stays
disabled. The trusted-directory contract above still applies.

To preserve the writer's raw output, put
`--evidence-directory DIR --evidence-limit BYTES` before the positional
arguments. Use a separate, initially empty, owner-only directory. The
supervisor creates private `stdout.bin` and `stderr.bin` files exclusively and
drains both pipes within the writer's existing timeout. The cap applies to
each stream and must be at most 8 MiB. On a cap breach, the supervisor preserves
only the bounded prefixes, kills and reaps the direct child, and reports the
evidence as inconclusive. A timeout, capture failure, or changed output binding
also leaves evidence inconclusive. Capture reports byte counts separately from
the journal and can contain sensitive writer data, so keep these files private.


Azure support is an adapter for these exploratory probe modes, not a completed
qualification harness. Before any cloud run, the requirements and resource
policy in [ADR 0015](../../docs/adr/0015-azure-first-object-storage.md)
still apply, including predeclared budgets and independent cleanup. This adapter
does not provide a watchdog, cleanup, cost accounting, or resource verification.
See the [disposable Azure environment](disposable-azure.md) for the separate
container approach and its provider evidence requirements.

A standalone fake-transport regression checks the pinned Azure adapter's copy
response handling without contacting Azure:

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml --test azure_copy_status
```

For fake HTTP 202 responses the adapter returns success for both `pending` and
`success` copy status. Malformed `202/failed` and missing-status controls also
return success, while fake HTTP 500 is an error. Thus an accepted copy is not
proof that server-side copying completed. The test-only guard rejects requests
with `x-ms-copy-source` before the fake transport; ordinary PUT still passes.
This test's HTTP-layer guard is **not installed in the probe** and does not establish that any
previously accepted operation has stopped, cancel a copy, or make cleanup safe.
The test does not contact Azure, prove provider behavior, or qualify G0.2.

The Azure diagnostic store currently rejects copy and rename operations with
`NotSupported` before sending a request. This intentionally blocks Azure runs of
copy-dependent modes, including the synthetic instrumentation copy and some
SlateDB checkpoint/WAL clone paths; Silo retains its normal copy behavior. The
restriction avoids interpreting an Azure `202/pending` copy as completed or
retrying an already-started copy. It does not cancel previously accepted copies,
settle ordinary in-flight writes, provide the independent watchdog or make Azure
runs safe. A local fake-transport regression exercises the actual SlateDB Admin
retry path and the pre-dispatch rejection without contacting Azure:

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml --test copy_retry
```

The regression shows that a hypothetical post-response `Unknown` error is not
retried by the object-store HTTP layer but is retried by SlateDB's Admin layer.
Its pre-dispatch `NotSupported` control is truthful because nothing was sent; it
must not be used to relabel an already-accepted pending copy. This is a bounded
local test, not provider conformance or cleanup evidence.

The standalone Rust probe tests run in a separate CI job on every pull request
and main push. To run the same suite locally:

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml
```

This suite does not run the Silo smoke test or qualify Azure.

`python3 probes/g0-2/azure_preflight.py CONFIG.json SNAPSHOTS.json` performs an
**offline snapshot comparison only**. It reads no credentials and makes no
network requests. Add `--capture` to collect the three snapshots through an
already signed-in Azure CLI with read access to the named resources. Capture
uses three ARM GETs pinned to `2025-08-01` and writes a new private snapshot file
at `SNAPSHOTS.json`. Keep the file outside the checkout because raw resource
properties can contain private metadata. A storage account key cannot authorize
these ARM requests. Exit 0 means the snapshots match the frozen config. Exit 2
means **inconclusive**. The checker does not establish snapshot authenticity,
verify nonproduction status, check blob-level policies or existing data, check
costs, test a cleanup watchdog, or authorize cloud writes. Those remain separate
requirements. Do not put credentials in either input or in the repository.

The nonsecret frozen config explicitly records `subscription_id`,
`resource_group`, `account`, `container`, canonical Azure `region` (for example
`norwayeast`), `kind` (`StorageV2`), `sku` (`Standard_ZRS` or `Standard_GZRS`),
`access_tier` (`Hot`), `primary_blob_endpoint` (the account's public Azure
Blob HTTPS endpoint), and `max_snapshot_age_seconds` (1–3600). The existing
account uses `{"scope":"prefix-only","delete_container":false}` for `cleanup`.
The [disposable Azure profile](disposable-azure.md) uses
`{"scope":"disposable-container","delete_container":true}`. The checker only
compares evidence. A separate watchdog enforces the selected cleanup scope.
The `settings` object must explicitly contain each field below.
The owner-account profile permits either `container_soft_delete` value when it
matches the snapshot. All other fields must be `false`:

```json
{
  "blob_soft_delete": false,
  "container_soft_delete": false,
  "versioning": false,
  "point_in_time_restore": false,
  "account_object_immutability": false,
  "container_object_immutability": false,
  "container_immutability_policy": false,
  "container_legal_hold": false
}
```

Container soft delete may remain enabled for the preserved owner container.
The disposable profile instead requires every listed setting to be `false`,
including container soft delete. It also verifies exact run-derived resource
names, the run and purpose tags on the account, and explicit disabling of Shared
Key and blob public access. It does not prove that the scope was newly created
for this run, so preserve the provisioning records separately.

The snapshot bundle has three keys, `account`, `service`, and `container`. Each
contains `captured_at` as a UTC ISO-8601 timestamp ending in `Z`, and `resource`
as the corresponding unmodified Azure Resource Manager GET response body. The
resource IDs must identify the configured account, its `blobServices/default`,
and its specified container. In the `resource` bodies the checker requires the
ARM fields `properties.immutableStorageWithVersioning.enabled`, service
`properties.deleteRetentionPolicy.enabled`,
`properties.containerDeleteRetentionPolicy.enabled`,
`properties.isVersioningEnabled`, `properties.restorePolicy.enabled`, and
container `properties.immutableStorageWithVersioning.enabled`,
`properties.hasImmutabilityPolicy`, and `properties.hasLegalHold`. Missing,
null, stale, or otherwise ambiguous fields are inconclusive rather than treated
as disabled; some Azure accounts may not return all required fields. See the
[account](https://learn.microsoft.com/en-us/rest/api/storagerp/storage-accounts/get-properties),
[blob service](https://learn.microsoft.com/en-us/rest/api/storagerp/blob-services/get-service-properties),
and [container](https://learn.microsoft.com/en-us/rest/api/storagerp/blob-containers/get)
management API definitions for their response shapes. Matching `Standard_ZRS`
does not imply GZRS: the frozen SKU and observed SKU must match exactly.

Run `python3 probes/g0-2/silo_smoke.py` with Python 3, Docker and a curl build
supporting `--aws-sigv4`. Docker must be running and localhost port 19020 must
be free. The script pulls the pinned Silo image if necessary, starts a disposable
container bound to loopback, creates a test bucket, and stops the container in a
`finally` block. Its fixed credentials are only for this temporary local instance;
it has no option to target a remote endpoint. If the process itself is forcibly
killed, remove any remaining `rockstream-g0-2-*` container manually.
Startup makes up to 30 attempts to reach `/minio/health/cluster`, each with a
one-second HTTP timeout and a one-second pause after an unsuccessful attempt. Silo documents
that `/minio/health/ready` can succeed before storage or IAM is initialized.
See https://silo.pgsty.com/compatibility/feature/healthcheck/.

Run the standalone readiness regression tests with:

```sh
python3 -B -m unittest discover -s probes/g0-2 -p 'test_*.py' -v
```

These tests use fake child processes and a loopback HTTP server, do not require
Docker, and run in the workspace fast gate. Loopback socket access is required.

The assertions cover create-if-absent, duplicate creation, read-after-write,
matching and stale expected-version writes, and two competing writes from the
same version. The output includes individual local timings for diagnostics, not
latency distributions or performance conclusions. The duplicate and stale
writes must fail, and exactly one competing write must succeed.

A loopback proxy also forwards an expected-parent PUT, reads Silo's successful
response, and drops it before curl receives any response. The probe checks the
proxy's recorded upstream status, advances the observed root with another
operation, and confirms that a stale retry conflicts while the original outcome
remains in the current root. Its negative control drops the request before it
reaches Silo: a later update causes the same retry conflict, but the original
outcome is absent and therefore unresolved. These are local HTTP transport faults
for curl, not SDK retry tests or evidence of Azure behavior.

The separate `azure-metadata-loss` diagnostic exercises the pinned Azure SDK
with the delegated SAS stack and the existing worker caps. On a known root it
suppresses one conditional PUT response above the transport after observing an
HTTP 201. The control stops the same bounded operation before transport. Both
return an unknown outcome to the SDK. The probe reads each root directly,
advances a second operation, requires a stale retry to fail, and reconciles
both durable outcomes without LIST. The transport counters distinguish the
suppressed 201 from the withheld attempt, while the mutation journal retains
both attempted operations as ambiguous. The injected fault is at the client
transport boundary. The tests use independent fake Azure state and include a
false 201 that must fail reconciliation. The non-test SAS gate still applies.

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml azure_metadata_response_loss
```

To also exercise a small SlateDB recovery slice, build the pinned standalone
probe and pass its executable to the same runner:

```sh
cargo build --locked --manifest-path probes/g0-2/slate/Cargo.toml
python3 probes/g0-2/silo_smoke.py probes/g0-2/slate/target/debug/g0-2-slate-probe
```

The runner checks the Silo bucket after the production probe runs: its group
root must exist under the local run prefix and must not exist outside it.

The Rust probe stages one immutable counter delta and an unreferenced decoy,
conditionally creates a published root naming the delta and its SHA-256, and
verifies that digest before applying the delta and applied-cut marker in one durable
SlateDB batch. The runner delivers SIGKILL after publication and after the
durable batch, reopens the writable instance and verifies the count is one.
A deliberate recovery mutation ignores the marker and must fail the same
count check. A corrupt referenced delta must fail digest validation. The
probe also creates a non-expiring checkpoint, conditionally registers its ID in
the root and checks that a stale root version cannot overwrite the registration.
One in-memory overlay instance rejects byte- and count-cap exhaustion, stays
full after a failed registration, and is trimmed only after registration succeeds.
This is a synthetic admission exercise, not a complete serving overlay.
An additional focused overlay diagnostic publishes two immutable deltas,
fills independent count and byte limits, and creates a real SlateDB checkpoint
at cut 1. A stale root CAS must leave that checkpoint unregistered and the
overlay full, blocking cut 3. After a successful registration, the diagnostic
loads the checkpoint named by the root, trims only cut 1, and verifies that
checkpoint plus remaining overlay still serves both published keys; cut 3 can
then be admitted. Separate negative controls deliberately trim before
registration or discard the trailing cut and check that each loses an expected
key. This is a small single-owner diagnostic, not a production serving path or
proof for concurrent registration, crash recovery, or physical memory use.
For a split update it kills the writer after its first durable chunk and dirty
marker; a fresh instance replays from the empty initial base, while a negative
control that reuses the dirty instance fails. This tests one interval and one
writer; it does not exercise competing ownership or recovery from a registered
checkpoint.

The optional Rust probe also consumes the G0.1 `fixtures/w1g` transactions,
expected cuts and independent `w1g-oracle`. At each cut it batch-recomputes the
join separately, verifies both oracle and frozen result, stores changed output
rows in immutable objects with a capped overlay over a checkpointed SlateDB
index, and stores per-cut keyed snapshots in a second SlateDB instance. It
checks both layouts at each cut and a retained cut-2 read. The second path is
an exploratory keyed-history representation, not a qualified pure-SlateDB
history implementation. A separate read reconstructs each cut by reading the
root's upper and replaying its conventionally named immutable deltas; it ignores
an unreferenced later object and fails when a required delta is removed. Both
SlateDB instances are closed and reopened for retained-state checks. The W1-G
root binds the ordered deltas by SHA-256; corrupt and missing deltas are rejected.
Another W1-G run receives SIGKILL after publishing cut 3 and durably writing
only the first chunk to the cut-2 index. Recovery clones the registered cut-2
checkpoint, verifies its applied-cut and clean markers as well as its baseline
rows, and applies the cut-3 changes from the root-selected history. A focused
SlateDB regression rejects missing or wrong applied-cut and dirty markers even
when the baseline rows match. Reusing the dirty live instance fails the baseline
negative control. The local runner also kills the hybrid writer after staging
delta 3 before the root CAS, and again after the CAS before applying delta 3.
Recovery checks which cuts are visible, verifies the unreferenced delta against
the input fixture, and clones the same registered cut-2 checkpoint. Each
hybrid crash case reopens the recovered cut-3 index, publishes cut 4 from
the transaction fixture, and verifies the reopened index and all four retained
cuts. A separate run kills the keyed-history writer after cut-3
publication but before applying the history batch; recovery reconstructs that
cut, writes its rows and checks them after reopening. Skipping replay fails its
negative control. Both layouts receive writes derived from the same batch
result. The printed delta payload bytes and history value bytes omit keys,
metadata, SlateDB internals and requests, so they are not comparable write
amplification or cost measurements.

The standalone pure-history diagnostic applies the W1-G transaction fixture to
its batch oracle at each complete epoch, then stores the resulting rows in a
SlateDB instance using separate attempt keys and its own conditional object
root, without reading hybrid delta objects. It compares each complete generated
row map to the frozen results before staging, and checks all four root-selected
cuts after closing and reopening the database. It rejects a stale parent and an
unpublished cut, and fails on a missing published row. In the same run a
separate hybrid root registers an empty cut-0 SlateDB checkpoint and up to four
digest-bound immutable deltas; it limits their total serialized size to 128 bytes.
At every cut the two representations are independently read and compared with
each other and the frozen results. After closing both instances, the test clones
the root-selected checkpoint rather than a deliberately dirtied live index,
reconstructs all four retained cuts, and writes cut 3 into a writable clone that
is closed and reopened. Corrupt or missing referenced deltas fail; an unreferenced
cut 5 is not readable. Run it with:

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml --test pure_history
```

The test uses an in-memory object store in one process and is not in the root
fast gate. Passing the probe binary to the Silo runner also executes this same
comparison against its disposable object server, using the isolated run prefix.
It also kills two independent pure-history writers after cut 3's attempt is
durable. One stops before the pure root CAS and must recover cut 2. The other
stops after the CAS and must recover cut 3. Recovery checks every published cut
against the W1-G fixture, reuses the durable cut-3 attempt, and publishes cut 4.
A second reopen verifies all four retained cuts. Negative controls reject
reading the unpublished attempt directly or selecting cut 2 after cut 3 was
published.
The local runner also prepares a separate intact copy of the same W1-G dataset,
then opens each layout in a fresh process and checks all rows at the same frozen
cut 3 before measuring. The pure index retains four published keyed versions and
a stale attempt; the hybrid has a recovered cut-3 clone and retains its dirty
working index, cut-0 checkpoint and four immutable deltas separately. Those physical states
differ, so this does not establish equivalent retained-byte or idle costs. It reports
HTTP service-call attempts and 4xx, 5xx and transport-error completions during a
two-second post-open idle interval for each instance; setup, validation and
close are outside the interval. Requests may cross the interval boundary, so
attempt and response counts need not correspond. Background work from opening
may continue during the interval. The two windows run sequentially,
with the same local server and cache state; this is not a cold-cache test,
steady-state measurement, billed request count or cloud cost estimate.

The Silo run also prepares a fresh pair and launches each cold recovery in a
separate process with a new temporary working directory, removed afterward.
On Linux and macOS a fresh resource observer reports the probe's process peak
RSS in bytes, samples allocated bytes within that directory about every 20 ms,
and reports the final allocation before deletion. Sub-sample disk peaks and
data outside that directory are outside the measurement.
Both verify the exact frozen cut-3 rows. The hybrid open clones the registered
cut-0 checkpoint; its replay reads and validates the first three committed
deltas, then writes the final rows and applied-cut marker together in one durable
batch. The pure open uses its already materialized versioned index and has no replay phase.
Each reports elapsed time and HTTP counter differences for open, replay,
read/validation, and close separately. These include connector-declared request body bytes
and response body bytes consumed by the SDK, summed across HTTP classes; they
are neither transmitted wire bytes nor billed usage. Pure replay is explicitly
non-applicable with zero counters. Asynchronous calls can cross phase boundaries,
and snapshots across classes are not atomic. The
process-local memory and temporary directories are fresh, but the shared Silo
server and OS caches are not cleared. The layouts retain different physical data,
and their open and replay work differ, so this is neither equal-work or physical
retention parity nor an Azure, cold-hardware, or billing measurement.
`layout-*` modes reject Azure until copy-completion handling is safe; the shared
store parameter does not authorize or qualify cloud testing. The fixed cut-0
checkpoint and four-delta limit are a small fixture,
not a production serving overlay or bounded long-term retention. Replaying
absolute row values does not prove zero double-apply. The test does not run a
real process crash, establish Azure behavior, measure cost, or establish a full
equal-work layout comparison. A test
changes a valid transaction and confirms that generated rows differ from the
frozen expected result; others reject a valid extra output region, invalid
preimages and a missing epoch. Separate manual source mutations of the transaction
input, complete-row comparison, retained-cut selection, stale-parent CAS,
hybrid delta replay and cloning the dirty live instance were observed to fail the
frozen-result or safety checks; those source mutations are not injected by the
test itself.

The standalone native SlateDB snapshot check uses the W1-G transaction fixture,
independent batch oracle and frozen results. It retains in-process snapshots at
all four cuts, then checks each after later writes and deletes. Run it with:

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml --test native_history
```

This test uses SlateDB's in-memory object store and is not part of the root fast
gate. It checks only in-process retained-cut reads; it does not test restart or
crash recovery, Azure, bounded retention, resource or cost amplification, or an
equivalent comparison between layouts. A separate manual substitution of live
reads for snapshot reads was observed to fail the cut-1 oracle; that substitution
is not a fault injected by the test itself.

A separate local group-commit exercise accepts two concurrently enqueued
same-domain operations, composes their distinct outcomes in memory, and writes
both in one conditional root update. It checks rejection of a stale CAS and
that outcomes remain present after a later root advance. This is a two-operation
experiment, not a production scheduler, fairness, bounded retry, or throughput
qualification. A separate diagnostic discards a successful CAS result,
advances the root with another operation, and verifies that the original
operation's durable outcome is still discoverable even when retrying its old
parent receives a precondition failure. A negative control with no recorded
outcome remains unresolved. The diagnostic discards the result in-process; it
does not inject a lost network response, exercise SDK retries, or qualify
ambiguous-response handling.

An independent serialized-CAS baseline submits eight distinct operations
concurrently in one preallocated owner namespace. Each operation attempts its
own root CAS, retries definitive conflicts using a GET of the known root key,
and records its stable ID in the root. The experiment checks one distinct
outcome per operation, at least one real conflicting attempt, a duplicate
submission that performs no additional write, and zero object-store list calls.
Retry attempts are bounded; other errors stop the probe. The
`SERIALIZED-CAS` record covers the overlapping submission window. It reports
elapsed time, observed positions, and logical write attempts. This success
marker follows validation. A returned submission or validation error after
measurement emits `SERIALIZED-CAS-FAILED`.
Each `SERIALIZED-CAS-SAMPLE` records a position and execution time from the
operation's first poll to its result. The position is `none` when completion
was unobserved. The `SERIALIZED HTTP_CLASS` records show connector request and
body-counter changes during the same window, including retries that reached
that connector. Setup and the final duplicate, retention and read-path checks
run outside the timing window. These observations cover eight operations and
connector-visible bytes. The local harness verifies every operation record and
HTTP class, checks that the positions form one complete sequence, and reconciles
the observed writes and conflict reads against the batch. It also checks the
minimum body bytes implied by the observed root operations. Sustained throughput
and billed requests require separate evidence.

The Silo runner also emits eight `FRESHNESS_SAMPLE` lines for a sequential
diagnostic. Each round creates an immutable value, conditionally updates one
root, then reads and verifies the root and value before the next round starts.
`published_us` is monotonic elapsed time from the start of the round through
the successful root update; `elapsed_us` continues through both verified reads.
A ten-second timeout bounds initialization and each round. A round timeout or
error emits and flushes a sample before stopping;
`published_us=none` means publication was not observed as successful. Initial
root creation is outside the samples. The runner allows 120 seconds, preserves
partial output if its process deadline expires, and treats incomplete runs as
failures. These are local client-side round trips,
not source-commit-to-durable-input, serving, network-wire, cloud latency, or
percentile evidence. They do not establish a throughput or freshness budget,
compare batching, or replace the serialized metadata baseline qualification.

A separate exact-parent diagnostic records a real SlateDB checkpoint with
value 10, creates an unregistered checkpoint with a different value, and stages
different immutable deltas under old and new owner namespaces. A metadata CAS
advances the owner generation; the stale owner's expected-parent CAS must fail
both before and after the new owner publishes. Recovery reads the current root,
clones the checkpoint named there, applies its named delta and verifies the
independent expected value 15 after writable reopen. Negative controls produce
105 from the unregistered checkpoint and 13 from the stale owner's delta.
This is a bounded sequential takeover diagnostic, not a concurrent ownership
protocol, crash interleaving, or provider qualification.

The `dispatch_cap` connector in the [test-only SAS writer](SAS_WRITER.md)
admits HTTP attempts and declared request bytes atomically across services
sharing a worker budget. Rejected admissions consume no allowance and reach
neither metrics nor transport. Admitted attempts stay charged after failure
or cancellation. For each admitted attempt it also limits response body
delivery to the SDK. An oversized body fails the response and stops later
admissions to that budget. The metrics layer can observe the frame rejected
by the body limit. Transport buffering, headers and provider billing need
separate measurement. A rejected mutation can leave an unresolved journal
intent. Both this budget and its response-overflow flag are process-local.

The offline `worker_allotments.py` primitive writes one canonical frozen plan
and exclusive, fsynced worker tickets in a dedicated private directory, separate
from the writer journal directory. Version 1 reserves request attempts and body
bytes for local use. Version 2 also checks the sum of each worker's allocated
attempts times its response limit per attempt against `max_response_bytes`.
Once a reservation returns successfully,
the durable ticket prevents the same worker ID from being issued again after a
process restart. The returned plan SHA-256 and directory device/inode anchor must
be recorded in an independently durable immutable campaign record before any
reservation, and supplied again after restart; a missing or changed anchor is
inconclusive.

The primitive does not launch workers. Launchers durably mark each reservation
in progress before attempting it and launch only after reservation succeeds.
They treat an interrupted or failed reservation as
consumed even if its partially written ticket disappears after a machine crash:
the ticket is not guaranteed durable until both file and directory fsync succeed.
The directory must remain private, bound to the same inode, and protected from
modification by other processes with the same operating-system identity. Losing
or replacing this directory, deleting tickets, or restoring an older snapshot
defeats non-reissue: the supervisor must treat those events as fatal and never
recreate or roll back the directory for the same campaign.

The separate `local_worker_launcher.py` function reads the matching watchdog
registration, durably creates a one-use launch intent, reserves the worker ticket,
rechecks the registration and deadline, and invokes the local journal supervisor
with the exact allotment in a minimal child environment. It forces the Silo backend
and does not forward the watchdog credential or the parent environment. The Silo
backend does not enforce these cap variables; the local tests verify their values.
An intent or reservation failure prevents launch, and a prior intent prevents reuse after
restart. The watcher registration does not prove an independent task was actually
scheduled; the result explicitly marks the schedule unverified. This is a local
process integration test, not a SAS launcher, a host-loss test, a cleanup service,
or authorization for an Azure operation. The same protected directory and
independently durable campaign anchor assumptions above still apply.

The [owner Azure launcher](SAS_WRITER.md) admits one fixed diagnostic per run,
using protected inputs, current provider readback, and prior containment and
cost evidence. The metadata suite covers create-if-absent, serialized CAS,
sequential freshness and response loss. The layout diagnostic checks a nonempty
checkpoint clone and retained W1-G cuts in both layouts. Its private receipt
records connector attempts and body counters separately for pure history,
hybrid, the copy control, and unattributed requests. Cloud results require a
live run through the owner launcher.

The primitive does not allocate cleanup automatically; the frozen plan must
include disjoint writer and cleanup allowances. Independent scheduled cleanup,
provider network and cost bounds, and a verified SAS launcher remain
prerequisites for any cloud run.

The synthetic mode also prints one `HTTP_SYNTHETIC_AGGREGATE` line from the
actual object-store HTTP connector. It counts calls to its HTTP service,
including SDK retries, the declared request-body length for each attempt,
returned status classes and service errors before a response. The line covers
instrumentation setup and both candidate runs together, not one layout. The
body-length sum is not bytes actually sent; a failed request can send fewer or
none. Status counts describe returned headers, not whether a response body was
fully read. Concurrent work may still be in flight when counters are sampled.
This aggregate does not count headers, TLS/wire bytes, provider
billed transactions, retained bytes or network cost. It records no URLs,
headers, bodies, credentials or object names. Independent transport and
provider-meter evidence is still required for G0.2 cost comparisons.

The same report emits `HTTP_CLASS` lines for known GET, HEAD, list, PUT,
delete, copy, block and block-list request shapes, plus an `other` class for
unknown or ambiguous shapes. Each includes attempt and response-status counts,
pre-header transport errors, declared request-body bytes, response body bytes
polled by the downstream HTTP consumer, response-body errors observed during
polling, and response `Content-Length` bytes where a single valid value is
present; missing or invalid lengths are counted separately. The HTTP consumer
can be SDK retry/error handling rather than the final probe caller. A response
can count as 2xx and later report a body error; dropped or partly read bodies do
not contribute unread bytes or unobserved errors. Neither the consumed count
nor `Content-Length` measures network traffic. A HEAD response can
advertise the object size even though no response body is transferred.
`Content-Length` is untrusted header metadata. Classification examines known request
markers without recording their values; it is not an Azure billing-operation
mapping, and the `other` class must not be silently ignored. Counters use checked
arithmetic. Per-class snapshots support checked differences, but are not atomic
across counters: compare only after the measured activity has stopped. For Azure
the counter wraps the one-shot transport inside the journal, so a journal error
before transport invocation is not an HTTP attempt. Silo uses its existing
transport, which may perform internal redirect or retry work not visible to
the connector counter. None of these counters measures billed transactions,
actual wire bytes, retained data, cross-region transfer or compute cost.

The synthetic experiment is predeclared as 32 sequential updates to one
integer, incremented by one at each new exclusive cut. The delta prototype writes
one immutable value object and one conditional root update per cut, keeping at
most eight pending entries and registering a checkpoint at cuts 8, 16 and 24,
leaving cuts 25–32 pending. The history prototype writes each value under its
cut in a durable SlateDB batch, then conditionally publishes its root. Each closes and reopens its instance,
reads the root and checks all 32 stored cuts or replays the delta values. Both
writers run in fresh processes on the same disposable Silo instance. Counters wrap the `object_store` interface,
including calls issued by SlateDB: PUT attempts and successes and their payload
sizes, GET calls and successes and response-advertised range sizes, LIST,
delete-stream and COPY calls, and multipart starts. The experiment fails if a
multipart upload starts because its payload is not instrumented. The counters
are API-boundary observations, not HTTP request counts, bytes consumed or wire
bytes: retries, pagination, bulk operations and streaming may differ. They
include setup, checkpointing, and clean close; they do not include idle costs
or cloud billing. The separate `SYNTHETIC-BASELINE` records freeze these API
counters after each path's initial reopen, validation, and close, before the
delta-only checkpoint recovery and negative controls. This removes those later
controls from the pair, but their retained data and validation work still differ;
background requests can cross the sampling boundary. The original `SYNTHETIC`
delta counts also include checkpoint recovery; the separate
process-crash test below is outside those counts. The synthetic schemas and
checkpoint schedules are minimal and are not a provider qualification or
layout vote.
Neither path validates receipts or full ownership fencing. The delta recovery
clones the root-registered cut-24 checkpoint, checks its applied cut and value,
and applies only cuts 25–32 before closing and reopening it. Deleting a
pre-checkpoint delta does not prevent recovery, whereas deleting a required
trailing delta makes it fail. A zero or doubled middle increment is also
rejected by the per-cut expected count. These recovery and negative-control
operations are included in the delta counts only. The paths have different
validation reads, so their counts do not establish equivalent end-to-end
behavior.

The paired synthetic writer measures each session from its initial open through
successful writer close, including the 32 sequential root publications and
layout-specific checkpoint work. `PAIRED-WRITE` reports elapsed time, the published
and retained cut counts and the registered checkpoint cuts. The write-phase
`PAIRED-HTTP` records report checked per-class connector deltas. The probe checks
both final roots, every retained cut and the delta checkpoint schedule before
emitting the observation. Reopen, verification, recovery and negative controls
happen after the write-phase snapshot. The writers share the local server and
OS caches, and asynchronous activity can cross the snapshot boundary. This
compares the two synthetic write sessions under the same logical schedule.

The local paired synthetic read diagnostic uses two fresh processes, one per
layout. Each opens its index, checks the published root is cut 32 for each
query, and reads cuts 8, 16, 24 and 32 in that order, comparing each integer
with the independently expected cut number. A preflight outside the timed phase
reads and verifies all 32 retained history values or delta objects; the delta-1 negative control restores its object before
this check. The history layout looks up each saved cut; the delta
layout reconstructs each cut by reading its retained increments from cut 1.
Opening and closing the measured instance and the four reads are included in
each candidate's elapsed time and object-store API class counts. HTTP counts by operation class and byte observations are reported separately
for preflight and the same measured read phase.
The preflight warms caches before the measured reads, and the two sequential
processes share the local server and OS caches. Object-store API counts and
aggregate HTTP attempts are not provider billing meters, and asynchronous calls can cross observation boundaries.
This equal logical query schedule does not equalize physical retention, data
representation, cache state, checkpoints, integrity protection or writes; the
delta synthetic root does not digest-bind its increments. It is a bounded local
diagnostic, not a qualified benchmark or evidence of Azure cost.

After the synthetic experiment, two additional processes each clone the
registered cut-24 checkpoint and begin replaying non-idempotent `+1` deltas.
The runner sends SIGKILL after the cut-27 value and applied-cut marker are
durable and checks the process actually exited due to SIGKILL. A new process
opens the same writable clone and resumes from cut 28, obtaining the independently
expected count 32; another writable reopen increments that value by 5 and
verifies 37 after reopening. A negative control restarts replay at cut 25 and
must report the double-applied count 35. This tests one selected crash boundary,
not every possible crash or concurrent owner transition.

The same synthetic history writer is also killed at cut 27, once after its
value and applied-cut marker become durable but before the conditional root
update, and once immediately after that update succeeds. The former is the
pure layout's visibility boundary corresponding to the hybrid's cut-27
mid-replay check; SlateDB's atomic batch does not expose a separate durable
mid-batch boundary here. A new process reads the root-selected value (26 before
publication, 27 after), verifies the staged cut 27 survives, advances the root
and a writable instance to cut 28, then reopens and checks the root, value and
marker. A negative control that exposes the staged value before its root update
fails. These selected local process crashes do not establish full parity with the
hybrid crash or cloud qualification.

This smoke test is **not G0.2 qualification**: it does not exercise a real
provider, ambiguous responses, a complete group-commit scheduler, a full comparison of both storage layouts,
general mid-apply recovery, complete checkpoint-based recovery or an integrated serving
overlay. It cannot select a storage
layout or establish cloud latency, cost, or durability. Apply the predeclared
qualification rubric and budgets separately for the real-provider run.

Silo image and usage: https://github.com/pgsty/silo
