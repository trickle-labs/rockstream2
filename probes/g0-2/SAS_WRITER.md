# User-delegation SAS writer prototype

The explicit `delegation-sas` writer uses a container-scoped Azure user-delegation
SAS. Direct invocation keeps the existing SAS restriction. The owner-side
launcher below supplies a checked one-use handoff for the metadata suite.
Existing Shared Key behavior remains the default.

The test path accepts only a canonical UUIDv4 run, a container named
`rockstream-g02-<uuid>`, and an account named `rockstreamg02` followed by the
first 11 hex digits of that UUID. The SAS comes from an absolute-path private,
owner-only regular file under a trusted parent directory. It requires container
scope (`sr=c`), HTTPS-only (`spr=https`), `rcwdl` permissions, delegation fields,
RFC 3339 start/expiry times, a currently valid delegation interval and a maximum
24-hour remaining validity. It rejects duplicates and unsupported SAS fields.
This is intentionally narrower than the full Azure SAS format.

The SDK is configured with an empty SAS credential so it builds request URLs
without the secret. The validated query is attached only beneath the journal,
worker dispatch cap and HTTP metrics. The test path requires explicit worker
attempt and request-body-byte allotments in `ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS`
and `ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES`. It also requires
`ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT`, a maximum number of
response body bytes delivered to the SDK for each admitted request. A stream
that exceeds the limit fails even without a Content-Length header and blocks
later admissions. Requests already admitted remain charged. The frozen
campaign can sum attempts times response allowance across workers before launch.
Transport buffering, HTTP framing, headers, and provider-side operations are
outside this body limit and need their own cost evidence. The trusted launcher
must reserve each allotment durably before launch and refrain from reissuing it
on a restart. SAS-mode mutations are all
recorded as ambiguous. Provider error
bodies are discarded and SAS-backed object-store errors, including streaming and
multipart errors, are sanitized while preserving common error categories. The
transport rejects other hosts and containers. Fake SDK tests verify request
attachment, error and journal redaction, scope and file handling; they do not
prove Azure acceptance, provider cleanup, all external logging configuration, or
cloud readiness. No SAS or signing key is printed in test output.

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin g0-2-slate-probe sas_
```

## Launch one Azure metadata suite

The owner-side launcher runs one fixed suite after the required live trial,
cost, ownership and cleanup evidence is available. It checks duplicate
create-if-absent, measures serialized CAS and eight sequential freshness
rounds, then proves both a suppressed accepted response and a withheld
request. It uses one anchored allotment, journal and deadline. Allow for all
phases, including the withheld request that consumes a slot without reaching
transport. Admission rejects caps below 75 attempts, 186 total request-body
bytes, or 15 response-body bytes per attempt because the suite cannot finish
with less. The live allotment also needs headroom for provider error bodies,
contention and retries.
Follow the [disposable Azure environment](disposable-azure.md) procedure
for nonproduction scope, owner authorization, locks and policy, separate roles,
cleanup, and the frozen pricing assumptions. Preserve those records alongside
the owner plan and scope all claims to this one worker.

Save the distinct, successfully composed trial's canonical receipt and its
protected underlying records. In the same private trial directory, save the
exact trial account's observed Azure Cost Management result with
`azure_cost_evidence.py --owner-authorized-subscription-history` as
`RUN_ID.storage-cost.json`. Use the UTC dates from the trial group's creation
through its verified ARM absence and the billing currency. The launcher
requires actual rows and revalidates this result against the exact prior
account, scope and date range. It also checks a new account in the same
provider profile, its current lease and retention state, and both live
cleanup jobs.

Freeze exactly one version-2 worker in the current allocation directory with
the existing allotment helper. Keep the existing anchored plan digest and
directory device and inode in the owner record. The separate budget
specification records positive worker and cleanup allowances and estimates
for requests, storage, compute, ingress, egress and other expenses. Include
prior spending from this campaign in the estimate and retain the prices and
assumptions used for each component. The total must be below USD 25.

Use an absolute, owner-private JSON specification containing these fields.

- `registration_directory`, `run_id`, and the current two-job `plan`.
- `trial_directory`, `trial_run_id`, `trial_plan`, and the three-letter
  billing `currency`.
- `allocation_directory`, `worker_id`, `anchor`, the frozen `budget`, and
  integer `timeout` in seconds from one through 120.
- Separate empty private `journal_directory` and `evidence_directory`, and
  absolute `sas_file` for the current scoped user-delegation SAS.
- Absolute `binary` in an owner-private directory and the frozen
  `binary_sha256` of the exact reviewed probe build.

The `budget` object uses `version`, `run_id`, `worker_id`, `cleanup`, and
`estimated_micro_usd`. The cleanup fields are `attempts`, `body_bytes`, and
`response_bytes`. The estimate fields are `worker_requests`,
`cleanup_requests`, `storage`, `compute`, `ingress`, `egress`, and `other`.
All values are positive integer allowances or micro-USD estimates.

```sh
python3 probes/g0-2/azure_serialized_launch.py /absolute/private/launch.json
```

The launcher verifies the binary, persists the one-use intent, reservation and
preflight evidence, and supplies the exact version-2 private grant through standard input
with a minimal child environment. The probe verifies the allocation identity,
frozen source of its caps, token digest and expiry, then claims this worker
before opening transport. It expires the worker and further HTTP admissions
at the fixed deadline. Keep the exclusive same-owner filesystem trust
assumption of the allocation and journal. A failed or interrupted launch
consumes the reservation. Leave the scheduled cleanup armed even if the
worker exits successfully.

Each admitted child starts in its own empty temporary working directory, which
is also its `TMPDIR`. The owner report records peak process RSS on Linux and
macOS, CPU time and supported process I/O counters. Scratch scans record
filesystem-reported allocated blocks per inode during execution and after
exit. Scans may miss short-lived files and exclude journals, captured
output, files outside the scratch directory, and provider storage. A scan
that exceeds its bounds yields an inconclusive scratch observation.

The launcher checks the full ordered measurement, the connector counters
and the journal count, which includes the deliberately withheld write. Raw
bounded stdout and stderr stay in the private evidence directory. Live
layout measurements and actual billed usage require separate evidence.

## Launch one Azure W1-G layout diagnostic

Use the same owner launcher and admission inputs with one additional field
`copy`. Give it an absolute path `directory` to a separate, empty, private
copy-claims directory named by the run UUID, and a positive integer
`max_bytes` of at most 268,435,456. Freeze this logical copy allowance with
the request, transport byte and cost ceilings. The request body of Put Blob
From URL is empty. Allow for the copy's provider-side reads and writes in the
cost estimate as well as the connector requests.

The version-3 handoff binds the copy directory identity and allowance in the
grant and preflight. Each registration can admit one worker across both
diagnostics. Run the metadata suite and the layout diagnostic on separately
registered disposable runs.

The layout worker writes a nonempty checkpoint, advances the source, and
verifies that the reopened clone sees the older value and marker. It also
runs both W1-G layouts against the frozen rows and checks all four retained
cuts. The two stages use separate namespaces inside the authorized run prefix.
The combined layout and control workload requires at least 88 attempts,
1,474 declared request-body bytes, and a 298-byte response cap per attempt.
These are direct-operation floors. Allow additional capacity for SlateDB
traffic, provider responses and retries.
It verifies that a positive number of logical bytes were copied and retains
connector counts for pure history, hybrid, and the checkpoint copy control in
the bounded private evidence. Requests without an exact blob or listing scope
are recorded as unattributed. Each copy request and its successfully copied
logical bytes are attributed to the destination's scope.
The same worker also tests stale-parent rejection and count and byte overlay
limits, then checks admission after registering a checkpoint. Include their
requests and any copies in the frozen allowance.
If any copy is ambiguous, the whole worker stops. Leave cleanup armed after
exit as for metadata.

These observations cover the fixed W1-G comparison and copy conformance.
Cross-process crash recovery, phase-specific latency and resource use, the
synthetic workload, and real billing need their own live evidence.

## Launch the Azure paired synthetic write diagnostic

Add `"synthetic": "paired-write"` to the owner launcher specification for a
separately registered disposable run. The launcher binds that value into
the version-6 grant and preflight and selects the fixed synthetic worker.
Freeze one request, byte, response, time and cost allowance for the whole
paired run, including both reopen checks. The admission floor of 133
requests covers the minimum fixture operations. Use a larger allowance for
SlateDB storage operations and provider overhead. The grant has no copy
capability.

The worker runs the delta layout first and pure history second in one process,
with independent object namespaces. Each applies the same 32 increments.
The delta layout registers checkpoints at cuts 8, 16 and 24. Each layout
closes its writer, reopens, verifies every retained cut, and closes again.
The report splits elapsed time and connector counters at the first close.
Leave the scheduled cleanup armed after exit.

These measurements cover writing and verification in a shared process and
fixed order.

## Launch the Azure fresh-process historical lookup comparison

Use `synthetic_plan` in place of `synthetic` for a separately registered run.
The plan has three entries named `write`, `delta`, and `history`, each with
positive `attempts` and `body_bytes` caps. Both reader entries also specify
absolute private `journal_directory` and `evidence_directory` paths. Give
each stage its own directories. The summed quotas must fit the single frozen
worker allotment. All stages share its response cap and original deadline.
The admission floors are 133 writer attempts and 1,154 writer body bytes,
116 delta reader attempts, and 5 history reader attempts. Allow additional
headroom for SlateDB and provider traffic.

The writer applies the fixed increments and verifies all 32 cuts. After its
clean exit and evidence validation, the launcher seals its journal and report
digests. It then starts a separate process for each layout under a one-use
grant. Each reader verifies retained data, then measures lookups at cuts
8, 16, 24, and 32. The report separates preflight requests from measured
lookup requests. Preflight may warm the reader's connection and data before
the measured interval. Writable SlateDB open and close operations remain
in the counters and journal. Keep cleanup armed throughout the run.

The fresh-process results cover historical lookups after preflight. Cold
recovery, idle, and billing measurements require their own live evidence.

## Launch the Azure cold recovery comparison

Use `cold_plan` in place of `synthetic_plan` for a separate registered
run. Its `write`, `delta`, and `history` entries have the same quota
and private directory fields as the fresh-process historical lookup plan.
The `delta` entry runs the pure-history reader, and the `history` entry
runs the hybrid reader.
Add `copy` with a UUID-named private claims `directory`, `max_bytes`,
`write_bytes`, and `history_bytes`. The two positive stage allowances
must sum to no more than `max_bytes`. Freeze all request, body, response,
copy, time and cost allowances before launch. The deadline must accommodate
both two-second idle observations and all preparation and recovery work.

The prepare worker produces both layouts and verifies their retained cuts.
After a clean, verified exit, separate fresh processes recover pure history
and hybrid from the same frozen data. Each reports open, replay, read, idle,
and close phases. The root publishes cut 4 while both readers recover cut 3.
Hybrid reports the verified cut-4 delta as deferred. Process memory and
sampled scratch use accompany the reports. The idle samples describe the
measured windows and do not establish a full lifetime cost.

## Launch the Azure pure W1-G post-publication crash diagnostic

Use the same owner launcher and admission inputs with the additional field
`crash` in place of `copy`. Give it separate positive integer `attempts`
and `body_bytes` allowances for `publish` and `recover`. Each pair must fit
within the corresponding allowance of the single frozen worker. Both phases
use its response-byte cap per attempt. Set `journal_directory` and
`evidence_directory` inside `crash` to the recovery paths. The top-level
paths remain the publisher paths. All four directories must be distinct,
private and empty.

The initial grant reserves the whole disposable run and binds both quotas
and journal directory identities. The publisher stages cut 3 and conditionally
publishes its root, then emits a readiness record and waits. The supervisor
kills and reaps that exact child and seals the recovery grant only if it
verified the readiness record, exit signal and private publisher journal.
The recovery worker verifies that proof before using its separate quota and
the original expiry. It opens the same namespace, advances to cut 4 using
the transaction fixture, then reopens and checks all four retained cuts.

Both crash diagnostics record recovery elapsed time and per-class HTTP
observations after the final writable reopen and retained-cut validation.
The timer starts before the first recovery operation. The private report
records elapsed time, attempts, response statuses and body counters for
restoring the published state, advancing to cut 4 and closing, and reopening
to verify retained cuts and closing again. It also reports total copied
logical bytes where applicable. Publisher work and process startup are
outside the measured interval. A request can start in one phase and return
its status in the next. Attempts and outcomes reconcile across recovery.
Reconcile server-side work against billed meters separately.

A refused, interrupted or expired run cannot issue another worker from the
same registration. Preserve both journals, the two output directories and
the private grant archive. The observed local process exit does not establish
that every provider request settled. Leave the independent cleanup jobs armed.
Other crash boundaries and the hybrid layout need separate live evidence.

## Launch the Azure hybrid W1-G crash diagnostic

Use the same two-phase `crash` specification with two additional fields.
Set `point` to `after-cas` or `mid-apply`. Set `recover_copy` to an object
with `directory` and `max_bytes`, using the private UUID-named directory
and logical byte limit described for the layout diagnostic. Keep the claims
directory separate from both journals and output directories and budget for
the provider's copy work.

The version-5 grant binds the crash point and directory identity before the
publisher starts. Only the recovery worker receives synchronous-copy access.
The publisher stops after the cut-3 CAS for `after-cas`, or after writing
a durable partial index apply for `mid-apply`. Recovery checks the corresponding
marker, reopens from the registered cut-2 checkpoint, advances to cut 4 and
verifies all four retained cuts. An ambiguous copy stops recovery.

Use a distinct registered disposable run for each crash point. The fake Blob
integration of these W1-G cases observed zero synchronous copy attempts. The
separate nonempty copy fixture exercises copy completion and pending responses.
The synthetic increments, recovery and resource measurements, and billed
provider comparison require their own live runs.

## Launch the Azure synthetic replay crash diagnostic

Use the two-phase `crash` specification with `point` set to
`synthetic-replay` and `publish_copy` set to the private UUID-named claims
directory and `max_bytes` allowance. Keep that directory distinct from the
journals and evidence directories. Freeze and budget copy work for the
publisher. Recovery has no copy allowance.

The publisher writes 32 increments and begins replay from its registered
cut-24 checkpoint. After it durably applies cut 27, the supervisor kills
and reaps the process. Recovery verifies the durable value and applied cut,
continues from cut 28 through 32, then writes five more and reopens to
verify 37. A repeated increment changes the expected result and fails the
test. Use a distinct registered disposable run and leave cleanup armed.
