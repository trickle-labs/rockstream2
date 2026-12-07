# Azure G0.2 qualification record — 2026-12-05

This record captures the bounded Azure qualification increment for issue #139.
It does not close the provider qualification or select a production layout.
The experiment used the pinned SlateDB 0.18.1 probes and the dedicated
`grovetest3/rockstream-g2-qualification` container in North Europe. No account
keys were retrieved. Workers used short-lived HTTPS user-delegation SAS tokens
with container scope and `rcwdl`; the temporary SAS files were removed after
each run.

## Frozen target, authority and limits

The preflight verified StorageV2, Hot, Standard_GZRS, HTTPS-only, blob and
container soft delete of 7 days, point-in-time restore of 6 days, and change
feed enabled. Effective roles were Storage Blob Data Contributor at container
scope and Storage Blob Delegator plus Reader at account scope. Account,
container, role assignments and retention settings were left unchanged.

The owner-approved [issue #139 preflight freeze](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7438532826)
estimated USD $2.00 incremental campaign cost, within ADR 0015's estimated USD
$25 limit, and instructed a stop/reforecast near USD $20. This is not a billing
cap; no live charge query or final bill was measured. Retained blob versions
and soft-deleted data were not removed and may continue to incur charges.

The preflight plan froze the following limits before its first data-plane
write: one restart smoke; one metadata worker (80 attempts, 1,024 cumulative
request-body bytes, 4,096 response bytes per attempt); one layout worker (2,048
attempts, 128 KiB cumulative request bodies, 64 KiB response per attempt, and
4 KiB synchronous-copy cap); paired synthetic phases (1,024 attempts and 128
KiB request bodies per phase, 64 KiB response per attempt; 3,072 attempts and
384 KiB request bodies total); cold recovery under the same per-phase limits
and at most 900 logical copied bytes; and three crash/reopen cases with 512
attempts and 512 KiB request bodies per publish/recovery phase, 64 KiB response
per attempt and at most 4 MiB copy. No phase was retried after a provider
failure or inconclusive result.

Probe source candidate fingerprint from base
`0aa8922a9c17cdf3e62a4c7a58094d5267e745ee`:
`7f20bef44bb39203364e861ae92d592c0065868687e5890c327cd1524dfb92b7` (13
changed/new source files, excluding generated build output and this evidence
record). Pinned SlateDB 0.18.1 worker binary SHA-256:
`acf2bb455c028b7ab2e4053c6462e8c163a6774dc017be3371153c3ad77278d7`.

All Azure data-plane runs recorded below predate this branch's rebase onto
current `main` at `b44e6cc51f1137e60dd0e35c69116b2dbdc6e62e` (including #449,
#450 and #451). Each run's source manifest and worker binary fingerprints
remain the authoritative candidate identity for that observation. No Azure
run was executed from this rebased PR head; post-rebase local verification is
recorded in [PR #453](https://github.com/trickle-labs/rockstream2/pull/453).

## Results

### Restart smoke — passed

The write, separate-process read and cleanup succeeded for
`rockstream-g02-smoke-555bb96d-89b9-4d77-a85f-d6b1f987560e`. An independent
exact-prefix Azure CLI listing found zero current blobs. The smoke executable
does not emit HTTP connector metrics; its 120-second per-process timeout is not
a request-count or billing cap. The smoke binary SHA-256 is
`7c35ee4457e6e327eeaddf516d692638e03e94cf4379462c6a56d17f67a432c5`; the
smoke used the preceding source candidate fingerprint
`7ecbdb01f6603962a9888f41357488b2bf30bc043613f446992c73a0d1ce907b`.

### Serialized metadata provider — failed/inconclusive

Run `c19dacd5-54b7-40f3-9643-842d08b981cb`, worker
`9503a603-142b-4ff4-9a73-7c793f800f80`, stayed within the 80-attempt grant.
Conditional create preserved the first value after the expected duplicate
409. Eight serialized CAS operations completed in 36 PUT attempts without
LIST. Freshness rounds 1 and 2 passed; in round 3 the delta PUT succeeded, but
the root PUT returned a transport error without a provider status. HTTP metrics
recorded 79 total attempts. The mutation journal recorded 46 PUT dispatches /
239 request-body bytes, with 16 responses 201, one expected 409, 28 expected
412 and one dispatched PUT with no status. The run stopped before the
accepted-then-dropped fault control.

After conditional cleanup, an exact-prefix version listing and download found
the latest retained `freshness/root` value was 2; there was no later root
version following `delta-3`. This does not prove the missing HTTP response was
unaccepted and does not satisfy the controlled response-loss criterion.
Cleanup conditionally removed six current blobs and an independent listing
verified zero current blobs. Sixteen versions remained; no versions, delete
markers or retention settings were changed. This phase was not repeated.

### Provider/layout — passed

Run `776c75eb-6d13-4168-8a39-cee68a50e8be`, worker
`f76b621f-77ea-4050-ac25-e9105cd9860c`, completed in 102.739 seconds. It used
1,417/2,048 attempts, 58,961/131,072 request-body bytes, 367,574 response bytes
consumed and 249/4,096 logical copied bytes, with no 5xx or transport errors.
The real nonempty copy control passed. Pure-history versus hybrid output and
the exact-parent, orphan-parent, stale-delta, overlay exhaustion, checkpoint
registration and publication controls all passed. The control totals were
`exact_parent=15`, `orphan_parent=105`, `stale_delta=13`, `denied_count=1`,
`denied_bytes=1`, `registered_cut=1`, `published_cut=3`. Cleanup conditionally
removed 186 current blobs and an independent exact-prefix listing found zero.

### Paired synthetic — passed

Run `0f431f2f-803e-4a66-8c86-af5cfab690c2`, worker
`453a6a05-a35e-4836-829c-34e692ca8437`, published 32 updates for delta and
history, retained cut 32, and registered delta checkpoints 8/16/24 with an
8-entry overlay cap. Two fresh reader processes passed their fixed four-query
schedule at root 32. Write, delta-reader and history-reader times were 42.012,
21.768 and 8.809 seconds. Across measured classes the run used 966 attempts,
30,620 request-body bytes and 377,730 response bytes consumed, with no 5xx or
transport errors. Cleanup conditionally removed 129 current blobs and an
independent exact-prefix listing found zero.

### Cold writable recovery — passed

Run `7c17068f-7868-4fe3-ae70-93a7ca0c6242`, worker
`2f45aa7a-68db-41fd-96c4-f7e9a9fc75e6`, stayed within the per-phase grants and
900-byte copy partition. Preparation took 46.074 seconds and its real
nonempty copy control copied 249 bytes. The pure reader took 6.204 seconds
(open 3.005, read 0.513, idle 2.004, close 0.635; replay not applicable) and
verified cut 4 to recovered cut 3 with zero logical copy. The hybrid reader
took 10.062 seconds (open 5.467, replay 0.660, read 0.259, idle 2.002, close
1.630) and verified cut 4 to recovered cut 3, one deferred delta and zero
logical copy. No 5xx or transport errors were reported. Cleanup conditionally
removed 109 current blobs and an independent exact-prefix listing found zero.

### Crash/reopen — all three correctness cases passed

Each publisher emitted the exact `READY` line, was still running, and was
reaped by SIGKILL (exit signal 9). The recovery proof bound the original grant,
run and worker IDs, `READY\n`, SIGKILL exit, and the writer mutation-journal
digest. Fresh recovery workers passed the existing W1-G state assertions:
visible cut 3, progressed to cut 4, and retained cut 4. Recovery reported no
5xx or transport errors and used zero logical copy in all three cases.

| Case | Run / worker | Recovery | Recovery HTTP totals | Cleanup |
| --- | --- | --- | --- | --- |
| Pure exact-parent | `a5d5a77f-d538-49e0-96c4-adb23e358073` / `11fa74bc-2af6-4784-a7f3-1ae5007b289c` | 10.593 s | 147 attempts; 3,668 request-body bytes; 59,175 response bytes consumed | 26 conditional deletes; zero current blobs verified |
| Hybrid after CAS | `3cd7de60-221b-4c63-893e-e821c6281665` / `b0ea1677-1850-4353-ae9b-2afc59b7e80f` | 23.742 s | 301 attempts; 14,840 request-body bytes; 112,111 response bytes consumed | 58 conditional deletes; zero current blobs verified |
| Hybrid mid-apply | `24a99eef-61d0-479b-bcce-64ad7589965c` / `6816a34b-81ad-4027-b413-b32ebda6fee5` | 24.989 s | 317 attempts; 16,318 request-body bytes; 127,231 response bytes consumed | 62 conditional deletes; zero current blobs verified |

The earlier writer journals recorded 13, 26 and 28 successful PUTs respectively
(all 201), with 1,330, 3,349 and 3,818 request-body bytes. They do not record
GET/HEAD attempts or response-body consumption. The worker-side dispatch and
response caps were active, so the frozen ceilings were enforced, but actual
publisher-wide attempt/body/response totals cannot be reconstructed for those
earlier SIGKILL runs. This is an evidence gap, not a cap overrun. The run
coordinator and full private raw receipts remain outside the repository under
the owner's private temporary directory. The controller was invoked once per
case with:

```sh
python3 -B /private/tmp/issue139-crash-runner.py pure
python3 -B /private/tmp/issue139-crash-runner.py after-cas
python3 -B /private/tmp/issue139-crash-runner.py mid-apply
```

The redacted [crash receipt manifest](azure-crash-receipts-2026-12-05.json)
contains per-phase class counters, recovery-output hashes, writer-journal
digests, proof fields, confirmed running-state/SIGKILL results, limits and
cleanup counts; its SHA-256 is
`2015832a34d1ae0411d361678f8c8e4fe1d564d2843cdee4846e206c72991587`. SAS
values were not included in the manifest, and the temporary SAS files were
removed after each run.

## Implementation checks and remaining qualification

The SAS parser now accepts Azure CLI's exact UTC minute form for `st` and `se`
alongside RFC3339; delegation-key timestamps remain second precision. The
regression covers that form.

The raw pinned `object_store 0.14.2` Azure client's `copy` method still accepts
HTTP 202 even when a fake response reports `pending`, `failed`, or no copy
status. The [raw SDK regression](../../probes/g0-2/slate/tests/azure_copy_status.rs)
preserves that historical transport anomaly and does not establish Azure
behavior. The qualification executable
routes its synchronous copy control through [`AzureSyncCopyStore`](../../probes/g0-2/slate/src/azure_sync_copy.rs),
which sends a direct `Put Blob From URL` request and accepts only HTTP 201 as a
completed copy. It treats every other status, including HTTP 202 regardless of
`x-ms-copy-status` and HTTP 500, as ambiguous; only a narrowly checked
create-mode 412/`TargetConditionNotMet` is classified as a destination
conflict. The wrapper's fake controls cover HTTP 202 with pending, failed, and
missing copy status plus HTTP 500, and assert no successful byte
credit, redispatch, or source deletion. These fake controls establish the
wrapper's response classification only. The real Azure nonempty synchronous
copy control passed and copied 249 logical bytes in the recorded layout run;
this establishes only that tested control's adapter path.

The pinned `object_store 0.14.2` Blob Batch parser can treat absent or
misidentified success parts as successful deletes. The probe now validates the
outer 202 response, bounded complete multipart body, exact unique Content-ID
coverage, and each subrequest status before replaying the unchanged response
to the SDK for its existing per-path mapping. Local tests cover reordered
parts, valid per-part failures, missing/duplicate/extra/out-of-range IDs,
malformed/truncated/oversized responses, unknown-length capture, and
redaction. The validator borrows inner target paths/queries only until
dispatch and preallocates a checked 64 KiB capture buffer per response; for
the pinned 20-batch concurrency this bounds retained capture storage to about
1.25 MiB. Transport-owned response frames and allocator overhead are excluded
and not bounded by that estimate. Publisher snapshots
include validated/2xx/invalid part counts, and the crash receipt parser checks
all three fields. This local evidence does not replace the separately frozen
real-Azure retention comparison.

The original layout, paired, cold and crash/reopen runs passed their frozen
correctness criteria. A later freeze specified case-specific crash minimums.
The 2026-12-06 publisher-accounting coordinator captured complete snapshots
but did not enforce those minimums; its raw pass statuses are reclassified
against the frozen criteria in the current-source crash section below. The
original metadata run remains failed/inconclusive; its separate response-loss
and freshness confirmation passes the controls without resolving the original
request's commit outcome. The initial serialized-capacity comparison also
remains failed/inconclusive; the later current-candidate confirmation is
recorded below.

## Separately frozen follow-up (2026-12-05; before new blob writes)

The original metadata run remains failed/inconclusive and its evidence above is
unchanged. The private raw journal and worker grant for
`c19dacd5-54b7-40f3-9643-842d08b981cb` were not retained. The available receipt
establishes a statusless root PUT after the `delta-3` PUT, a 10-second per-round
freshness deadline, a 30-second one-shot HTTP timeout, and a 110-second worker
grant, but does not bind that old attempt to an exact path hash/timestamp or
establish whether the call ended by the round deadline, transport timeout,
cancellation, or another transport error. The worker used a container-scoped
user-delegation SAS; the surviving receipt does not include its expiry time, so
the call cannot be compared with the SAS validity window. The seven-day
service-principal certificate authenticates the CLI session that obtains the
delegation; its lifetime does not establish the worker SAS lifetime. The
reported post-cleanup version observation was root value 2 and no later root
version after `delta-3`; without the original journal and version receipt this
is not used to infer the missing response's Azure commit result. No claim about
that result is made. The later confirmation's precisely timed accepted-then-
dropped and never-dispatched controls are separate runs and do not resolve it.

The smallest follow-up that closes the instrumentation and response-loss gaps
uses fresh UUID prefixes and three separately scoped experiment types:

1. **Metadata confirmation:** rerun the fixed conditional-create, eight
   serialized operations, accepted-then-dropped and never-dispatched controls,
   then all eight sequential freshness rounds. The fault controls run before
   freshness so an earlier provider failure cannot skip them. The accepted
   control must show one wire attempt and Azure 201 before the response is
   suppressed; the never-dispatched control must show zero wire attempts. The
   freshness acceptance remains all eight correct rounds with no LIST. Cap:
   256 HTTP attempts, 4,096 cumulative request-body bytes, 4,096 response bytes
   per attempt, one-use 110-second grant, no copy. The run's journal records
   hashed paths, dispatch/outcome offsets, transport-error class, elapsed
   request time and run start; the coordinator correlates the path and offset
   with grant/SAS expiry and downloads retained root/delta-3 versions after
   exact-prefix cleanup. Missing status, timeout, or any failed/incomplete
   criterion remains failed/inconclusive; it is not retried.
2. **Serialized capacity comparison:** compare 80 logical operations each at
   1 group/8 offered operations per second, 10 groups/8 per second, and 10
   groups/16 per second. Use at most eight submitters, a sparse singleton,
   burst, idle and steady schedule, and a reserved read-only control GET every
   500 ms. Each cell must reconcile every input and root outcome; each control
   cell requires at least ten successful reads and no read over 2 seconds.
   The original comparison used 2,048 attempts, 131,072 request-body bytes,
   65,536 response bytes per attempt and a one-use 110-second grant. Its
   admission floor reserved 96 control reads (619 attempts total). After that
   comparison failed and a separate diagnosis showed that a 110-second
   schedule at 500 ms can require 220 control reads, the current-candidate
   confirmation used a separately reviewed reserve of 224 and a 747-attempt
   admission floor. Neither profile makes a claim for 100/1,000 groups or
   production capacity.
3. **Crash publisher accounting confirmation:** separately repeat the pure
   exact-parent, hybrid after-CAS and hybrid mid-apply process-kill cases only
   to retain publisher-wide HTTP snapshots across SIGKILL. Each publish and
   recovery phase retains the original 512-attempt / 512-KiB request-body /
   64-KiB-per-response limits; hybrid recovery copy remains capped at 4 MiB.
   The publisher must emit a complete sanitized nine-class snapshot, then the
   coordinator must observe it still running at exact `READY` before SIGKILL,
   bind the proof to the journal, and retain the existing fresh-reopen state
   assertions. Snapshot counters are sampled field-by-field and need not form
   a transactional equality; any discrepancy is recorded, not normalized.
   The later freeze set case-specific attempt/request-byte minima. A post-run
   audit found that the coordinator did not enforce those minima; see the
   current-source crash accounting section for the preserved run outcomes and
   corrected qualification classification.

The metadata and capacity cases use the existing 0.18.1 source, candidate and
container-scoped HTTPS user-delegation SAS flow; each process receives a
separate one-use grant. The crash cases each have their own run prefix. The
candidate contains 24 Rust files under `probes/g0-2/slate/src`; its source
manifest SHA-256 is
`6f117e3861d77950b9cb707107c2323e074a8813f5c7565ba8d2b338f155ad44` (sorted
lines of each file's SHA-256 and repository-relative path). The built worker
binary SHA-256 is
`420c3e32131fa8919743ba0adef69bf2cb83ffc11afd45f5bcf1e2a07e0a2e31`.
The coordinator first verifies the fresh prefix, waits for each process to settle,
conditionally deletes only current objects under that exact prefix using
their ETags, independently verifies zero current objects, and records but
retains versions/delete markers. An unsettled process is not cleaned up or
stripped of its token file. Account settings, roles, infrastructure and other
prefixes are not changed or accessed by the workers.

The prior campaign estimate was USD $2.00. Reserve a further estimated USD
$1.75 for this follow-up ($0.25 metadata, $0.75 capacity, and $0.25 for each
crash case), bringing the first reforecast to USD $3.75 against ADR 0015's
estimated USD $25 limit and $20 reforecast marker. A separately frozen pure
crash telemetry correction then added $0.25; the separately frozen restart
smoke added another $0.25, producing the current cumulative estimate of $4.25.
These additions and their distinct run limits are recorded in issue comments
[7442592896](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7442592896)
and [7443023959](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7443023959).
This is not a billing cap or live billing observation. The bound is 5,376 worker attempts and 3,280,896 request
body bytes across the five follow-up runs, plus up to 8 MiB logical hybrid-copy
bytes. On 2026-12-05 the public Microsoft retail-price feed reported EU North
Hot GZRS storage at USD $0.0426/GB-month, Hot GZRS writes and list/create at
USD $0.1165/10,000, Hot ZRS reads and other operations at USD $0.004/10,000,
and GZRS geo-replication transfer at USD $0.02/GB. Applying the highest
transaction rate to every attempt gives a conservative request estimate below
USD $0.07; the full body/copy bound is under 12 MB, below USD $0.001 for one
month of storage plus geo replication at those rates. The remaining estimate
covers CLI listing/deletion, version retention and pricing/billing uncertainty.
Azure compute is not provisioned for these local probe processes. No account
invoice or charge query is authorized or claimed.

### Metadata follow-up — passed; prior failure preserved

The frozen metadata confirmation passed under fresh run
`9ed21721-3f38-40a7-8d46-461793d831bd`, prefix
`rockstream-g02-9ed21721-3f38-40a7-8d46-461793d831bd/`, worker
`5031cc17-403c-4d32-8846-92c1830e0aa7`, source manifest
`6f117e3861d77950b9cb707107c2323e074a8813f5c7565ba8d2b338f155ad44` and
binary `420c3e32131fa8919743ba0adef69bf2cb83ffc11afd45f5bcf1e2a07e0a2e31`.
It completed in 21.353 seconds within the 110-second grant. The worker used 116
of 256 HTTP attempts, 314 of 4,096 request-body bytes and consumed 269 response
bytes; no 5xx or transport errors were observed. Sampled maximum process RSS
was 25,504 KiB at 250-ms intervals (sampled maximum, not a guaranteed true
peak). It made 53 GETs and 63 PUTs, no HEAD/LIST/copy; the PUT class returned
32 2xx and 31 4xx responses, including the expected duplicate-create/CAS
rejections.

Both fault controls ran before freshness. The accepted-then-dropped marker
records one HTTP attempt and provider 201 before the response was suppressed;
the never-dispatched marker records zero attempts. All eight freshness rounds
passed. The independent retained-version downloads found root values 0 through
8 and `freshness/delta-3=value-3`; the round-3 root PUT returned status 201.
The mutation journal retained 64 dispatches and 64 outcomes: 31 status 201, 1
status 409, 30 status 412 and two `status:null` outcomes, with no unmatched
dispatches. A separate path-hash reanalysis bound those two null outcomes to
`metadata-response-loss/accepted-then-dropped` and
`metadata-response-loss/never-dispatched`; every `freshness/root` call and the
`delta-3` call had a 201 outcome. These two null outcomes are the intentionally
injected controls, not transport failures. The accepted-control injected error
was journaled at 8.60 seconds after journal start with about 99.5 seconds left
on its grant and 19.8 minutes on the SAS; the never-dispatched error was
journaled at 10.18 seconds with about 98.2 seconds and 19.8 minutes left. The
corrected analysis is a separate private receipt; it does not rewrite the
original `result.json`.

Cleanup conditionally deleted 13 current objects under this run prefix and an
independent listing verified zero current objects. The version/deleted listing
retained 32 records; no version, delete marker or retention setting was
deleted or changed. The coordinator made 3 exact-prefix current listings, 1
version/deleted listing, 10 exact-version reads and 13 conditional deletes.
Raw private results and hashes remain under
`/private/tmp/issue-139-metadata-runs/9ed21721-3f38-40a7-8d46-461793d831bd/`:
the raw journal SHA-256 is
`969425010743a900579face5e65cf26b1e7a265974f9c5ed5788b069cca97f65`,
initial corrected journal-reanalysis SHA-256 is
`196a687e98ebc9054c7f671a2462fe7887bc10c7926afd8320c73e330a978fbc`, retained
version receipt SHA-256 is
`65725c2cbc2028aa8c4e3ce6f52093db1d9168f8994e7f47553ea9c4459199d2`, and
worker stdout SHA-256 is
`bcce4d8f16c96540949b1530852e1eb43263a597a950f87ac1d23d2a4017c900`. The
path-hash, control-timing reanalysis SHA-256 is
`1b72d7e4a0e98b72391591b81e74e774180f8ef14ead044a8ee0adf1b00cf4bd`. The
temporary SAS file was removed after the worker settled. This fresh pass
establishes the controlled loss behavior and freshness on this run; it does not
retroactively determine whether Azure committed the statusless root PUT in the
original failed run.

### Serialized capacity follow-up — failed in first cell; no retry

The separately frozen run `beda2de2-baf2-4a82-af75-b0aa4cb6bb9e`, prefix
`rockstream-g02-beda2de2-baf2-4a82-af75-b0aa4cb6bb9e/`, worker
`5cbc629d-fe1a-4b65-bb75-c5f6eeb3c600`, candidate source manifest
`6f117e3861d77950b9cb707107c2323e074a8813f5c7565ba8d2b338f155ad44`, and
binary `420c3e32131fa8919743ba0adef69bf2cb83ffc11afd45f5bcf1e2a07e0a2e31`
failed in the first cell (1 group, 8 offered operations/second) and stopped
before the two 10-group cells. After 38.151 seconds, the worker returned
`serialized capacity operation did not complete`; the required input/root
reconciliation failed. The worker used 914/2,048 attempts and 43,511/131,072
request-body bytes, consuming 42,663 response bytes. HTTP metrics recorded 493
GETs (492 2xx, one transport error) and 421 PUTs (81 2xx, 340 expected stale
CAS 412s); no HEAD/LIST/copy, 5xx or other HTTP class. Sampled maximum process
RSS was 25,984 KiB at 250-ms intervals. The one GET transport error has no
path-specific journal entry; these receipts do not establish whether it was a
workload read or reserved control read, nor why its transport returned no
response.

An exact-prefix, post-cleanup version listing found 80 versions for the
first-cell root. A read-only download of its latest retained version contained
79 unique IDs and omitted logical ID 14 (226-byte root, SHA-256
`507383dc09beacbf9af240ab955f4300668e47bbe475deccc1d62ce5ef4bc4d9`). The
run's full exact-prefix version/deleted listing retained 81 records including
the separate control blob. This establishes the observed missing root outcome;
it does not prove that the statusless GET caused it. No later group/rate cell
was run and this failed comparison will not be repeated.

Cleanup conditionally deleted the two current blobs under this prefix and an
independent exact-prefix listing verified zero current objects. The failed
run's version/deleted listing and diagnostic download retained all versions;
the temporary SAS file was removed after the worker settled. Private receipts
are under `/private/tmp/issue-139-metadata-runs/beda2de2-baf2-4a82-af75-
b0aa4cb6bb9e/`; the HTTP journal SHA-256 is
`ec1f4c2231a8f46437a890cd3c5cac56bdaae4d1c9cc8d133f7d8d66d972dd1c`, worker
stdout SHA-256 is
`36d4e39781d278fcb6f30d865a83c37cfcafc126db5026326e657315a15bd81d`, and
the retained-version listing SHA-256 recorded by the coordinator is
`1f6c1540ab2e4eb8f5106c4ccf1ca26d8272884c7535a1e72b52c18a5367d56e`. The
root receipt SHA-256 is
`0afa394f4977c5fe62c54b726b2cbccc154ead497c8a35a13b14a82665fcd0d1`.

### Follow-up publisher-wide crash accounting (2026-12-05)

The first pure telemetry attempt `fa3d40a2-0c9a-49f6-88a5-d5f3e8e602c3` is preserved as inconclusive. Its pre-READY snapshot recorded 58 attempts, 1,330 declared request-body bytes, 6,732 response bytes consumed, 19 status 2xx, 37 status 4xx, zero 5xx and zero transport errors; two attempts had no classified outcome in the snapshot. The complete 5,336-byte writer journal hashes to `d318cb64b86b88ac9d2ba62f0a8f4ce60418363404dd500d537a7fa3c005483f`. The coordinator missed the live READY line because its selector observed the OS pipe while `BufferedReader.readline()` had prefetched the remaining bytes into a Python buffer. The publisher already flushes both snapshot and READY. The process later returned after the 115-second Azure grant deadline; no SIGKILL or recovery was claimed. Cleanup conditionally removed 11 current objects and an independent exact-prefix listing verified zero. No Azure commit outcome is inferred for the two unclassified attempts.

A fresh pure run with the corrected explicit-buffer pipe reader, `c7927a7d-84c7-4f43-8703-a089645df31b`, passed. It emitted all nine class records, was observed alive at READY, and exited by SIGKILL (signal 9). Recovery passed `PURE-W1G-RECOVERED visible=3 progressed=4 retained=4`. Publisher totals: 60 attempts, 1,330 request-body bytes, 6,732 response bytes consumed, 19 status 2xx, 39 status 4xx, zero 5xx/transport errors, and two unclassified attempts. All 13 writer PUTs returned 201; journal SHA-256 `ca86cb936cf401656763e4a8a007119fd4d613e73ea2713de320f0cad89805e8`. Recovery totals: 156 attempts, 3,668 request-body bytes, 58,701 response bytes consumed, zero 5xx/transport errors and zero logical copy; recovery took 18.276 seconds. Cleanup conditionally removed 26 current objects and verified zero current objects. Maximum sampled RSS was 34,032 KiB for publish (sampling interval at most 500 ms) and 36,160 KiB for recovery (250 ms sampling); these are sampled maxima, not exact process peaks.

The hybrid after-CAS run `79aa0485-705e-4ed3-abab-143534ea554a` passed its live READY/SIGKILL proof and recovery assertion `HYBRID-W1G-RECOVERED visible=3 progressed=4 retained=4`. Publisher totals: 216 attempts, 3,349 request-body bytes, 20,249 response bytes consumed, 56 status 2xx, 159 status 4xx, zero 5xx/transport errors, and one unclassified attempt. All 26 journaled PUTs returned 201; journal SHA-256 `e408d416ecc12e409f2167e4eb77b05926890ab3d1738f0e92a0a348a891bf4a`. Recovery totals: 320 attempts, 14,840 request-body bytes, 111,397 response bytes consumed, zero 5xx/transport errors and zero logical copy; it took 40.067 seconds. Cleanup removed 58 current objects and independently verified zero. Maximum sampled RSS was 35,760 KiB for publish (up to 500 ms) and 36,512 KiB for recovery (250 ms).

The hybrid mid-apply run `5fa39882-a3a9-410c-8356-144623e83290` also passed READY/SIGKILL and `HYBRID-W1G-RECOVERED visible=3 progressed=4 retained=4`. Publisher totals: 220 attempts, 3,818 request-body bytes, 20,249 response bytes consumed, 58 status 2xx, 159 status 4xx, zero 5xx/transport errors, and three unclassified attempts. All 28 journaled PUTs returned 201; journal SHA-256 `69d0211f6de7091eab02bb4f49008346799512fe577f710a585d3c4243e82b1b`. Recovery totals: 332 attempts, 16,318 request-body bytes, 119,958 response bytes consumed, zero 5xx/transport errors and zero logical copy; it took 40.491 seconds. Cleanup removed 62 current objects and independently verified zero. Maximum sampled RSS was 36,096 KiB for publish (up to 500 ms) and 36,512 KiB for recovery (250 ms).

The per-phase recovery classes and raw publisher class snapshots are preserved in the extended [crash receipt manifest](azure-crash-receipts-2026-12-05.json). Metrics are sampled field-by-field; attempt/outcome discrepancies are retained and not normalized. The pure attempt floors are now 60 publish / 156 recovery; after-CAS floors are 216 / 320; mid-apply floors are 220 / 332. Their body-byte floors remain derived from the successful existing receipts: pure 1,330 / 3,668; after-CAS 3,349 / 14,840; mid-apply 3,818 / 16,318. No Azure retries were needed for these three settled cases.

A separate setup attempt `29d649f4-5cf6-45b5-81e5-684be49d574a` failed before any Azure data action because sandbox policy prevented Azure CLI from creating a command log under the dedicated `AZURE_CONFIG_DIR`; it is not provider evidence. The subsequent authorized host execution used a fresh prefix and succeeded. Including the later diagnostic-only worker, the observations across metadata, capacity, crash, restart-smoke and diagnostic follow-ups used 3,574 worker attempts, 187,979 request-body bytes and 502,026 response bytes consumed. This observed subtotal excludes earlier campaign runs and Azure CLI control/list/delete/version-download operations; it is not a billing total. Applying the frozen highest transaction rate to these worker attempts gives an estimated USD $0.0416, excluding Azure CLI activity. The diagnostic worker itself used 1,049 attempts, 56,208 request-body bytes and 55,060 response bytes consumed, or about USD $0.0122 at that same rate.

The separate one-cell diagnostic reservation adds USD $0.25 to the estimated campaign total, from USD $4.25 to USD $4.50, below ADR 0015's USD $25 estimated limit. The resulting conservative worker-request upper bound is 9,216 attempts at USD $0.1165 per 10,000 operations, or about USD $0.1074 before retained storage and CLI activity. The maximum request-body plus existing 8 MiB logical-copy bound is 13,635,584 bytes (about 13.0 MiB); at the frozen public storage and geo-replication rates, one month remains below USD $0.001. This is an estimate, not a billing cap. Azure CLI control/list/delete/version-download costs remain separately uncertain; no invoice or billing endpoint was queried.

The original capacity comparison remains failed in its first cell, with the other cells not run. It recorded one unclassified GET transport error and 79 of 80 unique IDs in the retained root. Because GET paths were not recorded in that mutation journal, the transport error is not attributed to the missing ID. The one-cell diagnostic below did not reproduce that failure; it cannot replace the frozen comparison. The earlier statusless metadata root PUT likewise remains unresolved; its reported post-cleanup root value and missing later root version do not prove whether Azure committed it. The metadata response-loss confirmation passed separately, but neither ambiguity is retroactively resolved.

### Current-candidate serialized capacity comparison — passed; earlier outcomes preserved

The separately frozen current-candidate run `ddad838a-a27c-4b27-b930-0697ffd9909d` used prefix `rockstream-g02-ddad838a-a27c-4b27-b930-0697ffd9909d/`, worker `b17eaa73-0bfc-4424-ba7f-1b2e83efbcfa`, source commit `fcb3d8744d1b079c50491a78daf1b19e7d90076b`, sorted source manifest SHA-256 `99b00333aeff81198134a116da60e8d5976d0ea7edb310ad5927140916ce6e21`, worker binary SHA-256 `2ec842ce5bff78ff17e52ca0b7bfa8b42f002a841eec5766bbc5217b08a14f15`, and coordinator SHA-256 `4a90dcd5a58b53f085cdd4ad1753b2d65b00a427a57d3c6e8f20974769f6788d`. The coordinator self-test passed and verified the pinned source, binary, dedicated service-principal identity, and qualification-profile markers.

The three cells each reconciled all 80 logical inputs, owners, positions, and per-group roots. They ran with at most eight submitters and the frozen singleton/burst/idle/steady/finish/idle schedule. The control GETs were reserved by the corrected 224-attempt allowance (220 half-second ticks plus four boundary slots). The one-group cell passed 67/67 controls, maximum latency 898,553 microseconds; the ten-group at 8/s cell passed 26/26, maximum 244,277 microseconds; the ten-group at 16/s cell passed 17/17, maximum 244,140 microseconds. All were below the two-second control limit. No worker LIST or copy occurred.

| Cell | Operations | Attempts | Request bytes | Response bytes consumed | Queue P50/P95 | Execution P50/P95 | Elapsed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 group, 8/s | 80/80 | 1,117 | 52,007 | 50,846 | 7.256/17.464 s | 1.081/11.922 s | 34.003 s |
| 10 groups, 8/s | 80/80 | 206 | 640 | 666 | 2.808/8.575 ms | 0.349/0.521 s | 13.502 s |
| 10 groups, 16/s | 80/80 | 197 | 640 | 657 | 2.375/8.154 ms | 0.345/0.393 s | 9.003 s |

Across the worker, including one initial one-byte control-probe PUT, there were 1,521 attempts, 53,288 declared request-body bytes, and 52,169 response-body bytes consumed. Counters recorded 815 successful GETs and 706 PUTs: 262 status 201 and 444 expected stale-CAS 412 outcomes. There were zero 5xx responses, other statuses, transport errors, or response-body errors. The mutation journal contains 706 matched PUT dispatch/outcome pairs and no unmatched dispatches; its SHA-256 is `d9cb76a434447d16b538b55309aec260e0bc6c95c28ae8cb14b44aeefb402fa2`.

The worker ran for 62.254 seconds under the 110-second grant. Sampled maximum RSS was 26,896 KiB at 250-ms intervals; this is not an enforced memory ceiling. Cleanup conditionally deleted 22 current objects under this exact prefix and independently verified zero current objects. The version listing contained 262 rows: 241 rows with known size totaling 10,244 bytes, and 21 rows with unknown size. It reported no delete markers; `isCurrentVersion` values were null, so the listing does not establish current-object state. No retained payload was downloaded. The worker's in-run root oracle establishes this comparison's logical result.

Preflight rechecked StorageV2, Hot, Standard_GZRS, North Europe, HTTPS-only, versioning, change feed, seven-day blob/container soft delete, six-day point-in-time restore, and the three intended RBAC scopes. The active CLI principal matched the dedicated application ID and service-principal type. The worker used a short-lived HTTPS container-scoped user-delegation SAS with `rcwdl`; the SAS file was removed after settlement. No account keys, settings, role assignments, infrastructure, or other prefixes were accessed or changed.

The freeze clarification in issue comment [#7444963412](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7444963412) corrected an imprecise sentence in the pre-write freeze. The actual implementation and tests already enforced the clarified mapping: global IDs 0–79 exactly once; owner `id % groups`; local position `id / groups + 1`; and each group root's local sequence. The clarification was posted after the run (freeze comment #7444892236 at 20:31:33 UTC; run ended 20:33:27.904 UTC; clarification at 20:36:46 UTC). Independent reviewers found this a wording correction to the already-implemented oracle, not a changed criterion. Preserve that chronology; the clarification was not pre-run.

The post-rebase layout-source equivalence review found that rebase added `durable_input.rs`, explicit mode branches, and rock-core/rock-meta dependency entries, while leaving the `azure-layout-worker` and `layout_compare` code paths and pinned SlateDB/ObjectStore/Tokio dependencies unchanged. The current `MetadataCapacity` reserve change is confined to that worker profile and did not alter layout behavior. Thus the older layout results remain attributed to their original source manifest `7f20bef44bb39203364e861ae92d592c0065868687e5890c327cd1524dfb92b7` and binary `acf2bb455c028b7ab2e4053c6462e8c163a6774dc017be3371153c3ad77278d`; the later capacity pass is a separate current-candidate result. No claim is made that the older layout worker binary was rerun.

The separately reserved increment was USD $0.75, moving the recorded estimated campaign total from USD $4.50 to USD $5.25. Applying the previously recorded highest transaction rate of USD $0.1165/10,000 to all 1,521 worker attempts estimates USD $0.01771965 for worker transactions; request-byte geo-replication is estimated at USD $0.000001066. The 10,244 known retained bytes correspond to about USD $0.00000044 for one month of Hot GZRS storage, plus about USD $0.00000021 of geo-replication at the recorded rates. Those estimates omit 21 retained version rows with unknown size. Azure CLI control/list/delete charges and actual billing were not queried. These are estimates, not a hard billing cap or bill.

This pass qualifies only the three serialized-capacity cells and the measured resource envelope. It does not resolve the original metadata PUT or capacity GET ambiguity, establish a production capacity claim, or select a layout. The layout candidates still lack a bounded latest/pinned/recent retained-history comparison and per-instance idle/storage-cost evidence; their existing four-cut and 32-update samples retain all cuts. The current disposition remains no layout selected pending that bounded retention/cost evidence. The current worker receipt is [azure-capacity-confirmation-receipt-2026-12-05.json](azure-capacity-confirmation-receipt-2026-12-05.json), SHA-256 `00e1a638dce0b70fbf6870a5a8565d047dc34bfb0d7eb6398ef21b5dde1758e5`.

### Initial layout disposition after the first capacity comparison — historical

The pure-history and hybrid layout runs passed their recorded comparison,
recovery and negative-control checks. The cold-recovery and crash/reopen
follow-ups also passed for both paths. At this point, the serialized-root
capacity comparison had failed its first cell and the later one-cell diagnostic
was explicitly non-qualifying. The layout run used source fingerprint
`7f20bef44bb39203364e861ae92d592c0065868687e5890c327cd1524dfb92b7`, while
the capacity run used
`6f117e3861d77950b9cb707107c2323e074a8813f5c7565ba8d2b338f155ad44`;
they are retained as separate candidate evidence and are not represented as
one exact-candidate comparison. The later current-candidate capacity result
and its limited source-equivalence review are recorded below. This historical
disposition does not include that later result.

### Bounded restart smoke with request accounting — passed

The separately frozen one-time smoke used run
`c4238fdc-f480-4f4c-8221-5283248a8e2c`, prefix
`rockstream-g02-smoke-c4238fdc-f480-4f4c-8221-5283248a8e2c/`, source manifest
`4da9f454907077252e9fe2ed4ad6ac646aca1fd70ffa809d4809f239fec33839` and
worker binary
`9efeca723f059f51f15d78c004a0eabe7c45d34df4b66c881ab7cffc87b58fd0`. This
source manifest was frozen for that run and predates later test-only copy-
status and capacity-diagnostic edits; it is not the current worktree
fingerprint. The coordinator verified the exact binary digest before launch.
The three phase processes completed in 8.543 seconds total. The write phase
confirmed the exact UUID prefix was empty, flushed and closed the fixed value;
a distinct process reopened and verified it; cleanup passed. The worker used
133 HTTP attempts, 43,293 request-body bytes and consumed 60,016 response
bytes. There were 56 2xx and 77 4xx responses, zero 5xx, zero transport errors
and no per-attempt response-body errors. The cleanup metrics reported 19
successful 2xx requests; an independent exact-prefix current-object listing
found zero rows. A separately scoped retained-version listing found 17 rows,
17 version IDs and 3,426 known bytes. No version was deleted. The short-lived
Entra token was held only in process memory and is absent from the receipt.

The complete sanitized phase counters, timestamps, worker-output hashes and
independent listing hashes are in the [restart-smoke receipt](azure-restart-smoke-receipt-2026-12-05.json).
The coordinator's raw result remains in the owner's private temporary
directory. The worker did not measure process RSS; its resource envelope was
enforced by the frozen 256-attempt, 262,144-byte request-body and 65,536-byte
per-response caps for each process.

### One-cell capacity diagnosis — worker passed; original comparison remains failed

The separately reviewed [diagnostic freeze](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7443953832) authorized exactly one diagnostic-only cell, not a qualification comparison. Run `aaa152d8-2118-4b02-881f-8135693492d5` used prefix `rockstream-g02-aaa152d8-2118-4b02-881f-8135693492d5/`, worker `418e2e93-7cd8-4c15-a283-a2f38661ff09`, source manifest `6a387e82c6a1dec2a2dac2e13c97318fd926524a21e9752e0368ab36fd577957`, binary `53adb6ac370329c8bd527b70cb93e2842f7af30b6e8e2da057c8aecd3e9619db`, and coordinator `7393b12f7b542dea877b773b59670e42dd8bfdb43f30e2580cdae621204a21f2`. The worker mode was `azure-metadata-capacity-diagnostic-worker`; output was marked `profile=diagnostic-only`.

Preflight reverified tenant, subscription, StorageV2 account, North Europe endpoint, Standard_GZRS, Hot tier, HTTPS-only, versioning, seven-day blob/container soft delete, six-day restore, change feed, and the three intended RBAC assignments. The fresh exact prefix was empty. The worker used the container-scoped HTTPS user-delegation SAS, with a 110-second grant, 2,048-attempt, 131,072-request-byte, and 65,536-response-byte-per-attempt limits. The SAS expired at 19:44:21 UTC; its value was not recorded. The worker completed in 32.001 seconds and sampled maximum RSS of 26,240 KiB at 250-ms intervals; CPU was not measured.

The single cell used one group, 80 operations at 8 offered operations/second, eight submitters and the frozen singleton/burst/idle/steady/finish/idle schedule. All 80 operations completed and reconciled to the expected root. All 60 reserved control reads succeeded; maximum latency was 1.220 seconds, under the two-second limit. The cell reported queue P50/P95 of 5.474/14.057 seconds and execution P50/P95 of 0.905/9.306 seconds. The workload had 553 GET and 493 PUT attempts; the full worker, including setup and control-probe writes, used 1,049 attempts, 56,208 request-body bytes and 55,060 response bytes consumed. Full-worker counters recorded 636 HTTP 2xx and 413 HTTP 4xx responses; all 413 were expected stale-CAS PUT 412s. The mutation journal separately recorded 82 status-201 and 413 status-412 outcomes across 495 dispatches. There were no 5xx, transport errors, other statuses, LISTs, copies or response-body errors. No `CAPACITY-OP-FAIL` record was emitted because this run had no failed operation. Therefore it did not reproduce the old unclassified GET error or identify whether the original error belonged to a logical operation or the reserved control read. It does not establish the old run's cause.

The worker passed its correctness marker, but the coordinator preserved its final result as `passed_worker_cleanup_incomplete`, with `cleanup_error_category=capacity_root_identity_mismatch`. Cleanup itself deleted two current objects by ETag and verified zero current objects. Its exact-prefix version/deleted listing retained 82 rows and 8,896 known bytes. The coordinator initially chose a 226-byte intermediate root version (`2026-12-05T19:24:52.0053803Z`) because several versions shared the same second-resolution `lastModified`; that downloaded body contained 79 IDs and missed ID 66.

**Read-only post-run reanalysis:** two additional exact-version downloads under the same run prefix found the one-byte control value `0` and the 229-byte root version `2026-12-05T19:24:52.4185699Z`, which contains all 80 unique IDs 0–79. Root SHA-256 is `890789550713dedf45c9ba6deaf042fc32c2eeb48923d8e46514872c7aeb1f85`; the reanalysis receipt SHA-256 is `ba2e4eefad788f1d68996cd0b44a4e37f5088c61a90ff24cfb487a5b031aeb18`. The original coordinator `result.json` and its incomplete status remain unchanged. The local private coordinator was corrected to use the largest retained data-bearing root body and now tests same-second version ties (SHA-256 `595f114af4b4e8a38da83d1856355e829ea8d285cb3696e4291def371d18986f`); that correction was not used in an Azure worker run.

This extra reanalysis was a process deviation: the posted freeze said to preserve the result and stop if retained-version verification was incomplete. Two read-only version downloads were made after that condition triggered. No new worker, blob write, deletion, or cleanup was performed, and the original result was preserved; no further Azure actions are planned. The sanitized [diagnostic receipt](azure-capacity-diagnostic-receipt-2026-12-05.json) records both the initial coordinator classification and the separate read-only reanalysis. It remains diagnostic-only and does not replace the failed original comparison or qualify either layout.

### Retained-version and cost accounting

At 2026-12-05 18:03 UTC, a read-only `az storage blob list --include vd --auth-mode login` audit queried only the following 14 known run-specific prefixes in the dedicated container. No blob bodies were downloaded. Each row had a version ID and a known content length. The Azure CLI response returned null `isCurrentVersion`, `deleted`, and `deletedTime` fields for the retained rows, so this listing is not used to classify a row as current or deleted. Current-object cleanup status comes from each run's separate exact-prefix current listing after conditional deletion.

| Run ID | Retained version rows | Known bytes |
| --- | ---: | ---: |
| `555bb96d-89b9-4d77-a85f-d6b1f987560e` | 0 | 0 |
| `c19dacd5-54b7-40f3-9643-842d08b981cb` | 16 | 93 |
| `776c75eb-6d13-4168-8a39-cee68a50e8be` | 199 | 58,419 |
| `0f431f2f-803e-4a66-8c86-af5cfab690c2` | 194 | 30,620 |
| `7c17068f-7868-4fe3-ae70-93a7ca0c6242` | 116 | 29,784 |
| `a5d5a77f-d538-49e0-96c4-adb23e358073` | 29 | 4,998 |
| `3cd7de60-221b-4c63-893e-e821c6281665` | 62 | 18,189 |
| `24a99eef-61d0-479b-bcce-64ad7589965c` | 66 | 20,136 |
| `9ed21721-3f38-40a7-8d46-461793d831bd` | 32 | 159 |
| `beda2de2-baf2-4a82-af75-b0aa4cb6bb9e` | 81 | 8,757 |
| `fa3d40a2-0c9a-49f6-88a5-d5f3e8e602c3` | 13 | 1,330 |
| `c7927a7d-84c7-4f43-8703-a089645df31b` | 29 | 4,998 |
| `79aa0485-705e-4ed3-abab-143534ea554a` | 62 | 18,189 |
| `5fa39882-a3a9-410c-8356-144623e83290` | 66 | 20,136 |
| `c4238fdc-f480-4f4c-8221-5283248a8e2c` | 17 | 3,426 |
| `aaa152d8-2118-4b02-881f-8135693492d5` | 82 | 8,896 |
| **Total** | **1,064** | **228,130** |

The corresponding raw version-list receipt digests, in table order, are: `37517e5f3dc66819f61f5a7bb8ace1921282415f10551d2defa5c3eb0985b570`, `c864946122e80870ed197f57d9fd10dc9976a173f4b29b20e187bd22612acee4`, `bdedb5beb560da63d474efbd53a0819ca037ca19e03d723f97b18938c4422ea0`, `0b720f9855a6a407df6c7a5d6be31a71b3a23ca4f31998e91cf89654ba031220`, `fd6bbab111676b02dc72beb0ffbd97c3cac160a18e44857558c8530d2b78f660`, `4af5c4dfb35b756c3f437218b52406e8594f14599a5fb2879a63954a3c22cf0c`, `8f3684df489a12e3e9d12ec888d6acb59941243ca0574c844b44bca15c82b49a`, `4fe724069b7c33ae67f27a73188a9c6e20cfa92924c818472231437bb53db71b`, `fe645405b40cb402ef9f2d12e1e1966471f49ef3480a868e9bb54d99c021a203`, `1da47c79ea63917267cdab2bc6a3284006e33eea5c152417b9e4af8dbad5cc8c`, `0a09232fabd5640c521bcc04189c674ec621b1c679316430a16f73b51f037ec0`, `d36bf027de656ec64a1bc959e3a23e40d8599066da82eaa713953cf31b14ef8f`, `c64766c30539ec5d607222dc0236ba4cff395d59e5a27dbbf7a00131e1a634e0`, `d463944d53d35efc913648099e73d293b6029814aec664234824e42aaa353fc4`, and `463b690c232e08fef61336b795eaaf34a2c021fed259ac3716db118adb9cd74b`. The first audit returned no rows outside its 14 requested prefixes. The
restart-smoke and diagnostic runs each made a separate retained-version query
scoped only to their own exact prefix. The diagnostic receipt digest for the
sixteenth row is `117bedc20aac61924d318cb771beee22c1eb571f604bad9c73ea0bfb1710b048`.
The original 18:03 audit downloaded no blob bodies; the diagnostic later
downloaded three exact versions under its own prefix. Totals combine only
these scoped receipts and are not an account-wide or container-wide inventory.

### Current-candidate retention run and exact-prefix cleanup (2026-12-06)

The separately frozen current-source retention writer ran once as run
`a7eb63e3-58a0-46a2-9038-f0ba6a482bc7`, worker
`911a0887-0728-43eb-b101-217bfa924294`, prefix
`rockstream-g02-a7eb63e3-58a0-46a2-9038-f0ba6a482bc7/`, source commit
`840f5392d014177cb59451c5bffb8b97291207cb`, source manifest
`eee8c7be5476dc634b07e7a330d90615a87d4694670afa5c9df0c48191d93912`, worker
binary `af720cafa45eb332e62e9cbee2235eb8359c67db9c379a3d8b9d69d5f0780f67`,
and coordinator `44a7160aec1b3b42cc8f4f096ae34855787f273d705b0c4152f30ad93455a80d`.
The exact target, effective RBAC, account properties, versioning, change feed,
and seven-day soft-delete / six-day restore settings were rechecked. The
initial prefix was empty. The worker used a one-use HTTPS container-scoped
user-delegation SAS with `rcwdl`; it settled in 69.245 seconds, before its
110-second worker grant expired. Sampled peak RSS was 23,824 KiB at 250-ms
intervals.

The publisher recorded 821 HTTP attempts, 33,827 declared request-body bytes,
and 498,428 response-body bytes consumed: 395 2xx, 425 4xx, no 5xx or other
statuses, and one transport error. Response-body errors and incomplete bodies
were zero. Classes were GET 523, HEAD 56, LIST 49, PUT 192 and OTHER 1. The
history writer emitted latest cut 32, pinned cut 24 and recent cuts 29–32;
the observation contained 58 current objects / 15,490 bytes after 36.639
seconds of writes. The hybrid marker was not emitted and neither reader phase
started. The worker returned `writer_layout_markers`; the run is
failed/inconclusive and earns no layout-comparison credit.

The mutation journal is structurally complete: 193 dispatch/outcome pairs,
192 PUTs with status 201, and one 359-byte POST with no provider status. The
POST dispatch was recorded 68.797 seconds after mutation-journal start (the
journal offset is not a wall-clock timestamp). Its sanitized transport
category is `unknown`; the journal retains the method and path hash
`e1b3f16a6522eb19194caa286c289e573af5efac19f8a738b12463471d9ae474`, but not
the query or batch members. That hash exactly matches SHA-256 of the known
container path `/rockstream-g2-qualification`. The worker uses the SAS
connector with `object_store` 0.14.2 from the exact candidate lockfile; in that Azure client, the
container-level `POST` is `bulk_delete_request` from `delete_stream`, which
sends `restype=container&comp=batch`. The journal is outside the
dispatch-budget, SAS-guard and one-shot transport layers. The SAS guard
allowed a container-root GET only, rejected this container-root POST before
calling the one-shot connector, and returned the generic `unknown` transport
category. The source call order and path establish that Azure received no
request or batch subrequest and this POST caused no Azure mutation. The
attempted operation family is Blob Batch deletion, likely during SlateDB
compaction or cleanup; the query and batch members were not retained. The
worker settled by 01:33:14.940Z, while its grant expired at 01:33:55Z and SAS
at 01:47Z, so at least 40.060 seconds of grant lifetime and 825.060 seconds
of SAS lifetime remained at settlement and at the earlier POST; expiry is
ruled out as its cause. There is no provider status or request ID because the
request never reached Azure. This local rejection is separate from the
original statusless root PUT in run `c19dacd5`, whose Azure commit outcome
remains undetermined.

The private result retains the journal digest and sanitized worker output;
the raw journal is not present in the retained `c19dacd5` artifacts. For that
original request, the receipt gives a 10-second freshness-round deadline, a
30-second one-shot HTTP timeout and a 110-second worker grant, but no exact
dispatch/outcome time, path hash, transport error category or original SAS
expiry. The seven-day CLI certificate lifetime authenticates the principal
that obtains a delegation and says nothing about the delegated SAS lifetime.
Its latest retained root value was 2 with no later root version following
`delta-3`; that observation, like the receipt, does not establish whether the
missing root PUT committed. The later metadata confirmation
`9ed21721-3f38-40a7-8d46-461793d831bd` remains a separate pass: it observed
one Azure 201 before suppressing the accepted response, observed zero wire
attempts for the never-dispatched control, and passed all eight freshness
rounds. It does not repair or classify `c19dacd5`.

The first retention result was preserved unchanged and remains failed as a
layout qualification because the hybrid marker and both reader phases were
absent. After the publisher settled, a separate one-time Entra-authenticated reconciliation listed only
this run's exact prefix, conditionally deleted 125 current objects by ETag,
and independently verified zero current objects. Its later version listing
contained 192 rows: 186 known sizes totaling 33,468 bytes and six unknown
sizes. No versions or delete markers were directly deleted. Azure exposed no
deleted-state field for those rows, so their marker state is unknown. Cleanup
does not change the run result or grant layout credit. The run and cleanup receipts
are in [the sanitized retention receipt](azure-retention-failure-receipt-2026-12-06.json)
and issue comments [#7449367509](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7449367509)
and [#7449421763](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7449421763).
The source-correlated transport analysis is in issue comment
[#7449620075](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7449620075).

The publisher made 821 counted attempts: 820 provider HTTP requests and one
local SAS-guard rejection. The 820 provider requests estimate to USD $0.0096
using the recorded highest regional transaction rate; the rejected POST and
its unissued Blob Batch subrequests incurred no provider transaction charge.
Its 125
conditional deletes plus four inventory calls are estimated at USD $0.0015.
The 33,468 known retained bytes have an estimated one-month storage and
replication cost below USD $0.000003 at the dated rates; six unknown-size rows
are excluded. Azure CLI/ARM and actual billing were not queried. Adding this
worker to the previously reported follow-up subtotal gives 4,395 counted attempts,
221,806 request-body bytes and 1,000,454 response-body bytes consumed. These
follow-up attempts include that local rejection and estimate to USD $0.0512
at the same per-request rate, with no Blob Batch subrequest adjustment for
this event. The enumerated retained-version
observations add 192 rows and 33,468 known bytes
to the earlier 1,064-row / 228,130-byte scoped subtotal, giving 1,256 rows and
261,598 known bytes; at least 27 rows have unknown sizes. These are scoped
observations, not an account-wide inventory or bill. The latest frozen
campaign estimate remains USD $6.75 against ADR 0015's USD $25 estimated
limit and USD $20 reforecast marker; it is not a hard billing cap.

### Layout disposition after current-candidate retention failure

The prior pure-history and hybrid comparison, paired workload, cold recovery,
crash/reopen and current-source serialized-capacity comparison retain their
original scoped passes and fingerprints. The new current-source retention
writer did not finish both layouts or launch either reader, so it cannot
qualify either layout under the frozen retained-history, recovery and
cost/resource criteria. A successful old-source layout run or the separate
capacity pass cannot substitute for that missing comparison. No single
qualifying layout is selected; the simpler pure-history path remains the
baseline to compare, not a qualified choice. ADR 0004 and the storage
specification stay unchanged. Do not retry this writer into green; any future
confirmation needs a distinct run identity and a separately reviewed freeze
grounded in new discriminating instrumentation. The issue remains open.

Before the 2026-12-06 current-source retention run, the measured follow-up subtotal was 3,574 worker attempts, 187,979 request-body bytes and 502,026 response-body bytes consumed. Applying the frozen highest transaction rate of USD $0.1165 per 10,000 operations gives a conservative estimate of about USD $0.0416 for those worker requests, excluding Azure CLI control/list/delete/version-download transactions. The frozen maximum of 9,216 attempts gives about USD $0.1074 at that same rate. Applying the frozen North Europe Hot GZRS storage and replication rates to the maximum 13,635,584-byte body-plus-copy bound gives an estimated USD $0.00086 for one month of storage plus geo-replication; the observed 228,130 retained bytes alone correspond to about USD $0.000014 per month at those rates. Prices were taken from the [Microsoft Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices) and [Blob Storage pricing](https://azure.microsoft.com/en-us/pricing/details/storage/blobs/) on 2026-12-05. These are estimates, not a billing query; no account invoice or usage endpoint was accessed. At that time the campaign estimate was USD $4.50; the newer cumulative estimate is USD $6.75, as recorded in the 2026-12-06 retention section above.

### Retrospective metadata diagnosis and Blob Batch accounting (2026-12-06)

The original serialized-metadata run `c19dacd5-54b7-40f3-9643-842d08b981cb`
remains failed/inconclusive. Its receipt establishes that freshness round 3's
delta PUT succeeded and the following root PUT returned a transport error with
no provider status. It also records 79 HTTP attempts and 46 PUT dispatches /
239 request-body bytes, with 16 responses 201, one expected 409, 28 expected
412 and one dispatched PUT without a status. The original raw mutation journal
and grant/SAS expiry record were not retained, so the statusless call cannot be
bound to a path hash and exact dispatch time. The probe had a 10-second
freshness-round deadline and a 30-second one-shot HTTP timeout; without the
missing monotonic timing and error category, cancellation at the round
deadline cannot be distinguished from the client timeout or another transport
failure. The 110-second grant is known, but the original SAS expiry is not.
The seven-day service-principal certificate lifetime authenticates the CLI
session that obtains delegation and does not establish the worker SAS lifetime.
The post-cleanup observation of `freshness/root=2` and no later root version
after `delta-3` does not establish whether the missing request committed.
No commit result is inferred. The separately identified metadata confirmation
`9ed21721-3f38-40a7-8d46-461793d831bd` passed the accepted-then-dropped control
(one wire attempt with provider 201 before suppression), the never-dispatched
control (zero wire attempts), and all eight freshness rounds. That pass does
not resolve `c19dacd5` and will not be rerun.

The current probe keeps the frozen outer HTTP-attempt limit and gives Blob
Batch delete parts a separate cap of the same size per worker phase. The
bounded 125-part request test exercises the pinned SDK's multipart shape; the
generated 256-part request exceeds Rockstream's stricter 128-KiB body cap and
is rejected locally before transport. Azure permits up to 256 subrequests and
counts both the parent request and every subrequest as transactions, so
provider-cost accounting uses `outer HTTP attempts + Blob Batch delete parts`;
`blob_batch_requests` is already part of the outer attempt count and is not
added again. Metrics are recorded at the connector and can include local SAS
guard rejections; they are reported as conservative transaction upper bounds
unless the mutation journal establishes provider dispatch. [Microsoft's Blob
Batch billing and request documentation](https://learn.microsoft.com/en-us/rest/api/storageservices/blob-batch#billing)
also notes that each subrequest has its own response status, which is not
separately counted by the outer HTTP metrics.

The source-based diagnosis of the preserved
`a7eb63e3-58a0-46a2-9038-f0ba6a482bc7` local SAS-guard rejection is recorded in
issue comment [#7449620075](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7449620075).
The later freeze authorized retention run `2ccb8bf2-6177-457e-9134-af87f05a1f9b`
and three crash-accounting confirmations. The retention result is preserved
as inconclusive above. The crash-phase upper caps were 512 HTTP attempts and
512 Blob Batch parts, each, with 512 KiB request bodies and 64 KiB per
response. The case-specific crash minima were 60/1330 publish and 156/3668
recovery for pure, 216/3349 and 320/14840 for after-CAS, and 220/3818 and
332/16318 for mid-apply (attempts/request-body bytes). A later source review
found the coordinator enforced only upper bounds and its self-test did not
exercise these minima. The minima remain the frozen criteria; the crash
results below are reclassified against them.

For the outstanding retention confirmation and three crash cases, the maximum
worker transaction count is 12,288 (6,144 outer requests plus 6,144 batch
subrequests). At the already recorded North Europe highest transaction rate
of USD $0.1165 per 10,000 operations, the added batch-part ceiling is estimated
at USD $0.0716. The previous USD $7.50 campaign estimate therefore reforecasts
to USD $7.58, below ADR 0015's USD $20 reforecast marker and USD $25 estimated
limit. This is an estimate, not a bill or hard cap; CLI/ARM requests, internal
pagination, retained-version uncertainty and actual billing remain unobserved.
At the time of the freeze no Azure data-plane write had been made from this
candidate; the three crash confirmations below followed it. No layout is
selected by the accounting changes alone.

### Current-source publisher-wide crash confirmations (2026-12-06)

The three separately frozen confirmations in issue comment
[#7452342513](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7452342513)
ran sequentially on commit `323ec4ea0b1fad00146e2e196be55cde14bde2ed`,
source manifest
`f1231e3e4d7fa25eadc2d3c4b85dfbb76359c025db3059ddf1e3290dc513a8a8`, release
worker `b98e4e7efb7c6a3520a8a11733f00c97aa02683f3c437e2483b3867cae79ea16`,
and crash coordinator
`0a6e9c70e71d03d31015b4dbcc19ef0ad705ddc918aa877ef7e50b148b2c4859`. Each
publisher emitted the complete nine-class snapshot and exact `READY`, remained
alive, and was terminated by SIGKILL (signal 9). Each fresh recovery worker
passed `visible=3 progressed=4 retained=4`; no double-apply, 5xx, transport
error, response-body error/incomplete body or logical copy was observed. The
coordinator recorded `status=passed` for each raw run, but a post-run comparison
against the freeze found every case below its minimum attempt count. These runs
therefore receive no crash qualification credit; the raw coordinator status
and measured accounting remain preserved here and in the private receipts.
The runner verified the source manifest and binary before each launch. An
independent reviewer reproduced manifest `f1231e3e…` from the clean Git tree at
commit `323ec4ea…` (26 Rust files); the retained release binary still matches
its recorded SHA-256. The build itself was not reproduced.

| Case / run | Publish attempts / request bytes / response bytes | Recovery attempts / request bytes / response bytes | Sampled max RSS, publish / recovery | Cleanup |
| --- | --- | --- | --- | --- |
| Pure exact-parent `e7a3f8e2-f213-4b81-b286-31271a5e0f07` | 58 / 1,330 / 6,732 | 147 / 3,668 / 59,175 | 21,632 / 23,408 KiB | 26 conditional deletes; zero current blobs verified |
| Hybrid after-CAS `17714571-cb9f-413b-936c-9e5371df6c11` | 182 / 3,349 / 20,249 | 302 / 14,840 / 113,233 | 22,672 / 23,168 KiB | 58 conditional deletes; zero current blobs verified |
| Hybrid mid-apply `b4c1b985-cca5-4d46-be1d-cf9478f08291` | 187 / 3,818 / 20,249 | 314 / 16,318 / 120,158 | 22,768 / 23,360 KiB | 62 conditional deletes; zero current blobs verified |

Against the frozen minimums, pure publish/recovery were 58/60 and 147/156
attempts; after-CAS were 182/216 and 302/320; mid-apply were 187/220 and
314/332. Every phase met its frozen request-body byte minimum, but every phase
missed its observed-attempt credit minimum. Rust worker admission separately
enforced each case-specific minimum grant quota; all six phases received the
frozen 512-attempt allowance, above those admission floors. The coordinator
now distinguishes admission from observed usage: raw `passed` is preserved
as the execution result, while qualification remains inconclusive with no
crash credit because the separately frozen observed-attempt minima were not
met. Its tests reject one-below and accept exact grant-admission floors.
The audit is recorded in issue comment
[#7453814521](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7453814521).
These three run IDs remain immutable under that no-retry freeze. Any later
confirmatory crash attempt must use fresh IDs and a separate pre-write freeze.

The writer mutation journals were complete with matched dispatch/outcome pairs
(13, 26 and 28); recovery journals were complete (16, 36 and 38). No Blob
Batch requests or parts were observed. The 512-attempt, 512-KiB request-body,
64-KiB-per-response phase ceilings remained in force; hybrid recovery copy was
capped at 4 MiB per case. Publisher RSS sampling was at most 500 ms and
recovery sampling was 250 ms. These sampled maxima are not guaranteed process
peaks; CPU and temporary-disk usage were not measured.

Across the six publisher/recovery phases, observed totals were 1,190 attempts,
43,323 declared request-body bytes and 339,796 consumed response-body bytes.
The connector observed 34,587 advertised response bytes and 862 responses
without an advertised length; all bodies were complete and consumed within
the configured per-attempt cap. Status totals were 422 2xx and 768 4xx, with
zero 5xx, other statuses or transport errors. The raw snapshots retain the
per-class counters and are not normalized into transactional counters.

The scoped version receipts contain 157 retained versions totaling 43,323
known bytes; all version IDs and sizes were present, while current/delete
state remains unknown. The runs did not delete versions or delete markers.
Worker request-cost estimate is USD $0.0138635 at the previously recorded
highest regional rate. The 146 conditional deletes, nine current listings and
three version listings give a USD $0.0018407 one-request-per-command CLI
proxy; Azure CLI pagination and internal requests are not observed. The
known retained bytes estimate to about USD $0.0000037 for one month of storage
and replication. No invoice or billing endpoint was queried. The frozen
campaign estimate remains USD $7.58, below ADR 0015's USD $20 reforecast
marker and USD $25 estimated limit; these figures are estimates, not a bill
or hard cap.

The sanitized [current-source crash receipts](azure-crash-accounting-receipts-2026-12-06.json)
preserve per-phase classes, caps, sampled resources, journal/proof digests,
cleanup verification and cost estimates. The earlier crash cases and the
inconclusive telemetry attempt remain unchanged.

### PR-candidate follow-up runs and retained-history confirmation (2026-12-06)

The five separately frozen runs on PR candidate `b66a08904e989257f0f050bb2a67a05c79e96865`
are preserved in [the sanitized follow-up receipt](azure-followup-attempts-2026-12-06.json).
That candidate used source manifest
`ab80ee5c453ae3dab4f603594c1b9a1f49a5a3fffaabe3741c58518e2068f8b3` and release
binary `1713f66aef9150db6c20e22f9d379f51e10a4e738c11822b4be9deb86f330a75`.

The retention run `0c1c1cf9-835b-4506-9ab4-1ed05630ec58` passed its writer
markers and completed 217/217 mutation-journal outcomes, including 25
validated successful Blob Batch parts. Its delta reader was refused before
transport, created no reader journal or claim, and made no HTTP request. The
coordinator withheld cleanup because the reader phase had no journal receipt;
this original inconclusive result and its prefix were not reused. The separate
capacity run `412123b3-c71d-44eb-b30f-544a413648b3` passed all three 80-operation
cells and their control-read criteria, using 1,491 attempts, 55,477 request
bytes and 54,304 consumed response bytes. It conditionally deleted 22 current
objects and independently verified zero; 262 version rows remained, with
10,244 known bytes and 21 unknown-size rows.

The three b66 crash runs retained complete publisher-wide nine-class HTTP
snapshots in the mutation journal before the exact `READY` barrier. The
publisher counters were sealed and quiescent before the coordinator observed
the still-running process and sent SIGKILL. All recovery assertions passed and
all three prefixes were independently verified to have zero current objects.
However, all six publish/recovery phases missed their frozen attempt minima;
each met its request-body-byte minimum. Their status remains
`inconclusive_case_minimums_not_met`, with no crash qualification credit:

| Case | Run | Publish attempts / request / response bytes | Recovery attempts / request / response bytes | Frozen attempt minima publish / recovery |
| --- | --- | ---: | ---: | ---: |
| Pure exact-parent | `45a6c83f-eead-41aa-94d4-d4f7a4aabeee` | 57 / 1,330 / 6,732 | 147 / 3,668 / 59,175 | 60 / 156 |
| Hybrid after CAS | `5760edbc-ebeb-4456-b6e4-550378507f1f` | 184 / 3,349 / 20,249 | 306 / 14,840 / 115,085 | 216 / 320 |
| Hybrid mid-apply | `98458755-101d-44b1-a9e6-fa6f4cb2935d` | 189 / 3,818 / 20,249 | 315 / 16,318 / 120,880 | 220 / 332 |

The source rejects grants whose case-specific publish or recovery quota is
below the frozen values. Tests reject one-below and accept exact-floor quotas;
this proves admission behavior, not a minimum number of requests the workload
will dispatch. An independent source review found no deterministic derivation
from the pinned workload and connector path for the receipt-derived attempt
values. The semantic operation sequence does not fix SlateDB's runtime HTTP
request count. Connector snapshots count dispatches and were sealed before
READY; they are not wire-level or billing counts. Keep the attempt thresholds
and all six observed misses unchanged. The failure cause is unknown; do not
attribute it to undercounting or repeat the crash cases merely to try to clear
the threshold.

A separately frozen follow-up on `cdbdeae61582419c6dedecc28ae308229a3c0dba`
ran as `97b66c20-d8f9-48c0-8ba5-86fb80c533a4`. The writer passed its 32-update
retention markers in 80.201 seconds with 894 HTTP attempts, 49,984 request
bytes and 610,239 consumed response bytes. Its 25 Blob Batch parts were all
validated as successful; the writer journal had 217 dispatches and 217
outcomes. The delta reader settled after 0.25 seconds and made one GET. Azure
returned a 4xx response class; the response had no retained body and the
receipt lacks the numeric status, `x-ms-error-code`, and request-path hash.
The reader journal had zero dispatches and zero outcomes because the GET was
not a mutation. This is evidence that the worker passed handoff validation and
reached Azure, correcting the earlier pre-transport-refusal hypothesis for
this run. It does not identify the cause of the 4xx or change the earlier
`0c1c1cf9` result.

Cleanup for `97b66c20` conditionally deleted 100 current objects and an
independent exact-prefix listing verified zero current objects. The scoped
version inventory contained 192 rows: all had version IDs; 186 had known sizes
totalling 33,468 bytes and six sizes were unknown. The `deleted` state is
unknown for all 192 rows. Cleanup issued no version-specific deletes; no
versions or delete markers were intentionally removed. The worker's
provider-transaction upper bound was 920 (895 HTTP attempts plus 25 Blob
Batch parts), estimated at USD $0.010718 using the frozen highest regional
rate. The 100 deletes and four inventory calls add a one-command-per-request
proxy of USD $0.0012116. CLI/ARM preflight transactions and actual billing were
not measured. Known retained bytes estimate below USD $0.000003 per month at
the recorded Hot GZRS rates; six unknown-size rows are excluded.

Across the five b66 runs and the separate cdb retention run, observed totals
were 4,469 HTTP attempts, 50 Blob Batch parts, 198,768 declared request-body
bytes, and 1,617,513 consumed response bytes. The provider-transaction upper
bound is 4,519, or about USD $0.05264635 at the frozen rate, excluding CLI/ARM
and retained-data charges. Five of these run prefixes had independently
verified cleanup: 268 current objects were conditionally deleted, and 611
version rows with 87,035 known bytes were observed; 27 version sizes remain
unknown. The earlier b66 retention prefix remains cleanup-unverified under its
original stop decision. At that point in the campaign, before the metadata
diagnostic, the estimate was USD $8.75 against ADR 0015's USD $25 estimated
limit and USD $20 reforecast marker; it was an estimate, not a billing cap or
an observed bill.

No layout is selected. The cdb reader failed and the three crash cases did not
meet frozen attempt minima. The existing accepted-then-dropped and
never-dispatched metadata controls remain passed in run
`9ed21721-3f38-40a7-8d46-461793d831bd`; they are not being repeated. The
original third-freshness root PUT in `c19dacd5-54b7-40f3-9643-842d08b981cb`
still has no provider status. Its old raw journal and grant/SAS expiry were
not retained, so available timing bounds (10-second round deadline,
30-second HTTP timeout and 110-second grant) cannot distinguish cancellation,
timeout or another transport failure. The certificate's seven-day lifetime
does not establish that SAS's lifetime. Later root-version observations do
not establish whether Azure committed the write.

PR #453 adds only sanitized GET-error evidence: numeric HTTP status, a small
allowlist of Azure error-code categories, and SHA-256 of the request path
without its query. The separately frozen run below used this instrumentation;
its new 404 does not recover missing fields from the original c19 root PUT or
the earlier cdb reader receipt.

### Sanitized GET-error retention diagnostic (2026-12-06; failed/inconclusive)

The separately frozen run `6c952200-98bc-4aed-a539-14eec22afd81` used the
exact candidate in PR #453 at commit `cc4c1c7e1c3fa04fdae1793aa4739c313e3f4fb5`,
source manifest `4dad13f44ab67eb33d2d3c98f12bdc1d52403708c6342f3edea0396b155303c2`,
and release binary `66e4d294e5b53931fb8362ad888a775328776f5977987f82f96a58759dcd99df`.
The run had its own prefix
`rockstream-g02-6c952200-98bc-4aed-a539-14eec22afd81/`; the prefix was empty
before the run and was never reused. The sanitized [run receipt](azure-metadata-diagnostic-2026-12-06.json)
records the exact worker/resource limits, authority verification, response
metrics, journals, cleanup, version inventory, artifact hashes, and labelled
cost estimates.

The preflight reverified the dedicated service principal, exact subscription,
StorageV2 account, North Europe, Hot, Standard_GZRS, HTTPS-only, versioning,
change feed, seven-day blob/container soft delete, six-day restore window, and
the intended account/container role scopes. The worker used HTTPS container-
scoped user-delegation SAS (`rcwdl`) expiring at 11:42 UTC; the private SAS file
was removed after settlement. No account keys, settings, or role assignments
were changed.

The writer passed all markers in 102.741 seconds; sampled peak RSS was 23,616
KiB at 250 ms intervals. It made 923 HTTP attempts and 25 Blob Batch requests
containing 25 validated successful parts, with 49,934 declared request bytes
and 610,689 consumed response bytes. The writer journal had 217 dispatches and
217 outcomes. Its HTTP results were 438 2xx and 485 4xx, with no 5xx,
transport errors, response-body errors, incomplete responses, or copy traffic.

The fresh delta reader settled in 0.399 seconds and failed its correctness
marker on one GET. Azure returned numeric status 404 with the allowlisted
`BlobNotFound` code; the response had no consumed body, unknown content length,
and no transport error. The new diagnostic retained only the SHA-256 of the
request path, `d4042715ae0735dd893ec9bf5714f1473c6661fabba57e7edd55301733daae36`;
it does not identify the requested object name. The missing key and reason it
was requested remain unknown. This narrows this run to an Azure missing-blob
response but does not establish the cause, reclassify the prior cdb 4xx, or
retroactively resolve the original c19 root PUT. The delta reader journal was
complete with zero mutation dispatches and outcomes. The history reader was
not started after the delta failure; no reader-idle estimate or layout
acceptance was recorded. The accepted-then-dropped control was not repeated.

Across the executed workers, 924 HTTP attempts plus 25 Batch parts give a
provider-transaction upper bound of 949. Request and response bytes remained
below the frozen aggregate ceilings. After settlement, the coordinator
conditionally deleted 100 current objects and independently listed the exact
prefix as empty; a separate Entra-authenticated exact-prefix listing also
returned zero current blobs. The version listing contained 192 rows with all
version IDs; 186 sizes totalled 33,468 bytes and six sizes were unknown. The
`deleted` state was unknown for all rows. Cleanup issued no version-specific
deletes; no versions or delete markers were intentionally removed. Known
sizes split into 90 history rows / 15,545 bytes and 102 hybrid rows / 17,923
bytes; this is inventory only, not a layout vote.

The coordinator preserved its failed status, but its final cost/idle
post-processing expected a history-reader phase that did not exist after the
reader failure. It therefore set the aggregate version-row count to null and
retained an empty post-processing error string. The private version receipt
was separately counted and its canonical SHA-256 matched the coordinator's
recorded digest. The sanitized receipt reports these reconciled counts and
explicitly records that no history-reader or idle cost was observed.

The worker transaction proxy is USD $0.01105585 at the recorded highest rate.
The 104 Azure CLI data-command invocations plus the independent relist add a
one-request-per-command proxy of USD $0.00122325, for a combined request proxy
of USD $0.01227910. These are estimates: pagination, ARM/control-plane calls,
response egress, retained unknown-size rows, retention charges, and actual
billing were not observed. Known retained-byte storage and geo-replication
are estimated at approximately USD $0.00000210 per month; unknown-size rows
are excluded. The campaign estimate remains USD $9.50 including the reserved
USD $0.75 allowance, below the USD $20 reforecast marker and ADR 0015's USD
$25 estimated limit.

This run remains failed/inconclusive and earns no retention or layout credit.
It does not change any frozen criterion or prior result. No additional Azure
retry is authorized by this freeze.

### Preserved pure-history-only alias failure 15586b4c (2026-12-06)

The pre-write freeze is issue comment
[#7457833432](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7457833432).
Run `15586b4c-766d-4ee1-9191-318579ecd3d6` used source
`9598c3d01b4b0690e4f1b12a9c14a05ffa31de86`, SlateDB 0.18.1, and the pinned
history-only coordinator. Its sanitized, additive
[receipt](azure-retention-history-only-15586-2026-12-06.json) records the
saved result, worker output and complete version-inventory hashes. The writer
passed in 77.073 seconds at 23,712 KiB sampled RSS, with 885 HTTP attempts,
25 validated Blob Batch parts, 50,034 declared request bytes, 609,565
consumed response bytes and 217/217 terminal mutation outcomes. The pure
history reader failed after 0.249 seconds on one GET: 404 `BlobNotFound`, no
request or consumed response body, and unknown response length. Its output
had no `RETENTION-REOPEN` marker, so the history assertions and idle phase did
not run. The hybrid reader was intentionally not started.

The original path digest
`a2412b7aae5441e9e7f814efdc8f1b1230a92b43beaf491b2ca7802b18b96068` was later mapped to the unintended
`/history/root` alias. The paired writer stored the root beneath the physical
`synthetic-history` namespace, while this source passed the display label as
the namespace. The diagnosis is recorded in issue comment
[#7458632504](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7458632504).
The later `c2b8e16` correction separates display labels from physical
namespaces and has an in-memory caller regression. This explains the 15586
404 but does not change its failed status or qualify pure history.

Cleanup conditionally deleted the 100 current objects under the unique prefix
and verified zero current objects afterward. The complete version listing
contained 192 IDs, 33,468 known bytes and six unknown sizes; deleted-state is
unknown for every row. No versions or delete markers were deleted. The
original coordinator incorrectly required `writable_idle` after the early
reader failure, raised `KeyError('writable_idle')`, and nulled the aggregate
count and cost output despite the saved inventory. The receipt reconciles the
192 rows. Its 911 worker transactions plus 104 one-request-per-CLI-command
proxies estimate to $0.01182475; known-byte storage and replication estimate
to $0.0000020950968 for a 30-day month. Unknown sizes, CLI pagination and
actual billing are not observed. The frozen campaign estimate moved from
$9.50 to $10.25, remaining below the $20 reforecast marker and $25 estimated
limit.

The current coordinator records an idle projection as `not_observed` when a
reader phase or its idle marker is absent. Offline post-processing against
this run and c4 preserves their separate failed statuses and both saved
version inventories (192 and 244 rows); it does not rerun Azure or alter either
original result.

### Pure-history completion attempt and final G2 disposition (2026-12-06)

The separately frozen fresh-prefix run fd1ed572-7dab-408a-99d9-0bbeefdc7344
used the same pinned SlateDB 0.18.1 source and corrected physical namespaces.
Its pre-write freeze is issue comment
[#7459884556](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7459884556);
the result and cleanup reconciliation are in
[#7460261736](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7460261736)
and the sanitized
[history follow-up receipt](azure-retention-history-followup-2026-12-06.json).
The writer passed all 32-update markers in 75.409 seconds with 217/217
terminal mutation outcomes. The pure-history reader then failed its correctness
marker after 16 Azure 404 BlobNotFound responses. It settled without forced
termination and its 20 PUT mutations all had terminal 201 outcomes.

The history reader recorded 279 HTTP starts: 110 2xx, 167 4xx and two
unclassified starts (one GET and one LIST), plus one incomplete LIST response
body. There were no 5xx, other statuses or transport errors. The writer
recorded 878 classified HTTP attempts. In total, the run observed 1,157 HTTP
starts plus 25 validated successful Blob Batch parts (a 1,182 provider
transaction upper bound), 58,564 declared request bytes and 1,183,714 consumed
response bytes. Aggregate classifications were 547 2xx and 608 4xx, with no
5xx, other statuses or transport errors; two starts remain unclassified. The
worker-level complete field only indicates that its configured caps were
observed; it does not mean every started request has a classified response.

The sanitized 404 path digests overlap three successful PUT paths and three
names in the complete 212-row version inventory: history manifests 14 and 15,
and history compactions 10. Two other digests match no inventory name. The
digests exclude query and version identifiers, and the inventory does not
record which version was current. This establishes the missing-blob responses
and the path overlap, but not which version was requested, why Azure returned
404, or a provider inconsistency. The corrected root namespace mapping explains
the earlier /hybrid/root and /history/root failures; it does not explain these
different history-internal paths. The failed result remains immutable and
earns no history or layout credit.

The runner conditionally deleted 120 current objects. A separate
Entra-authenticated exact-prefix listing returned zero current objects. Its
version inventory contained 212 rows with IDs, 42,098 known bytes and nine
unknown sizes; no versions or delete markers were deleted. The observed worker
transaction upper bound estimates to USD $0.0137703. The 124 cleanup and
inventory CLI commands estimate to $0.0014446, and the separate verification
listing adds a $0.00001165 one-command proxy. Known retained-byte storage and
geo-replication estimate to $0.00000264 per month, excluding nine unknown-size
rows. Sampled RSS was 23,456 KiB at 250 ms intervals; CPU and temporary disk
were not measured. These costs are estimates, not billing observations.

For run 7b037758-defc-48d5-8b71-63c3790f2c84, the original result remains
inconclusive_unresolved_mutation_outcome; a supplemental whole-worker replay
supports a passing hybrid-reader observation but does not make it a paired
history comparison. After preserving the result and obtaining independent
review, its exact-prefix cleanup conditionally deleted 131 listed current
objects and a separate Entra-authenticated listing returned zero. The 224-row
version inventory had all IDs, 54,231 known bytes and nine unknown sizes.
Versions and delete markers were not deleted. See the sanitized follow-up
receipt and issue comment
[#7460261736](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7460261736).

The 7b hybrid reader ran for 98.905 seconds with 23,856 KiB sampled peak RSS.
In the separate 30-second hybrid writable-idle observation, the current
inventory grew from 66 objects / 32,389 bytes to 72 / 36,599 bytes. The cause
is unknown; the added 4,210 bytes estimate to about $0.000000264/month for Hot
GZRS storage and replication at the frozen rates. The 80.001-second writer
sampled at 23,648 KiB maximum RSS. For the separate fd1 history run, neither
history nor hybrid idle instance costs were observed; per-layout transaction
estimates in its receipt are not a comparable layout result.

The original c19 third-freshness root PUT remains unknown. Its retained receipt
has one statusless dispatched PUT among 46 PUT dispatches, but the raw
mutation journal, exact dispatch time, transport error category and worker SAS
expiry were not retained. The 10-second round deadline, 30-second HTTP timeout
and 110-second grant do not distinguish cancellation, timeout or another
transport failure. The service-principal certificate lifetime does not
establish the SAS lifetime. Neither the later root value nor the absence of a
subsequent root version proves whether Azure committed that PUT. The separate
accepted-then-dropped response control and never-dispatched control passed
with all eight freshness rounds in run
9ed21721-3f38-40a7-8d46-461793d831bd; these controls do not classify c19 and
are not repeated.

The publisher-wide crash accounting gap is addressed by a nine-class connector
snapshot that is sealed and waits for in-flight requests and response bodies
to settle, then is written to the mutation journal before the READY barrier
and SIGKILL. The three 2026-12-06 crash cases produced complete snapshots and
terminal publisher/recovery journals. Admission now maps the frozen
publish/recovery minimums by crash case and phase; tests reject a one-below
attempt or byte quota and accept each exact floor. This validates grant
admission only. All six observed crash phases still missed their frozen
attempt minima while meeting their request-byte minima, so they remain
inconclusive with no crash credit. The thresholds and outcomes are preserved;
no case is rerun to clear them.

In the historical receipts produced before this change, snapshot
`outcome=complete` meant collection completed after sealing and quiescence,
with no incomplete/error response bodies or Blob Batch validation errors; it
did not itself assert that attempts equaled classified outcome counts or that
counters formed a transactional snapshot. The frozen protocol preserved any
counter mismatch as evidence. This candidate additionally requires each
request class's attempt count to equal its checked sum of 2xx, 4xx, 5xx, other
status and transport outcomes before reporting `outcome=complete`. The
separate offline audit of the three 2026-12-06 crash receipts confirms that
their saved publisher counters do reconcile; it does not retroactively apply
the new guard or award credit. Likewise, the history-run
worker-observed-totals complete flag is only a cap check, not complete
request-outcome accounting.

### Layout decision

At the initial 2026-12-06 review, no layout satisfied the frozen G2 acceptance
criteria. The history reader
failed; the 7b hybrid evidence is an incomplete cross-run observation; the
six crash phases missed their minimum attempt counts. Older provider, capacity,
synthetic and cold-recovery passes remain scoped to their own candidates and
do not substitute for the failed current-source retention comparison. The
simpler pure-history path remains the baseline for a future comparison, not a
qualified selection. The campaign estimate is USD $12.50, below ADR 0015's
$20 reforecast marker and $25 estimated limit; this is not a hard billing cap,
and actual billing, CPU and temporary-disk use remain unobserved. At that
review point no further Azure workload was justified by the available
evidence. The later, separately frozen diagnostic follow-up below was
authorized after the retention trace showed that the 64-event cap dropped 367
provider diagnostics and prevented both reader arms from starting.

The later one-run reserves carry forward as frozen estimates, not observed
bills: e057's $12.50 pre-run estimate plus $0.75 reserve gave $13.25
([freeze](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7462933005));
6f's $13.25 plus $0.75 gave $14.00
([freeze](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7463737197));
83985's $14.00 plus $0.75 gave $14.75
([freeze](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7464753619));
and c4's $14.75 plus $0.75 gave $15.50
([fresh freeze](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7465552277)).
The c4 sandbox-only preflight failure used no Storage/Blob calls; its $0.75
reserve remained unused and was reassigned to the distinct c4 run ID.

### Bounded retention trace attempt e057 (2026-12-06)

The pre-write freeze is issue comment
[#7462933005](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7462933005).
Run `e0570d9b-e60f-4d21-ba78-8737f8c19b78` used the pinned SlateDB 0.18.1
candidate `4bf4c04c77b2f9ee173d07424ecfe66527d6152f` and its frozen
`bounded-retention-v1` workload. The writer settled normally in 94.194 seconds
with a 23,600 KiB sampled maximum RSS. It recorded 908 HTTP attempts and 25
Blob Batch requests / parts (933 estimated provider transactions), 49,934
declared request-body bytes, 600,430 consumed response bytes and 60,037
advertised response bytes. There were 558 unknown response lengths, 431 2xx,
477 4xx, zero 5xx or transport errors, and no response-body errors or
incomplete bodies.

The writer emitted 431 GET error diagnostics, retained only 64, and dropped
367. The 64 retained records were GET 404 `BlobNotFound` responses with no
version or snapshot selector. The other 367 diagnostic outcomes are not
classified. The writer result therefore remains
`inconclusive_unresolved_mutation_outcome`; neither reader arm ran, and no
retention or layout credit is assigned. The sanitized, additive
[reconciliation receipt](azure-retention-trace-reconciliation-2026-12-06.json)
binds the original result, stdout and journal hashes to the independent batch
reconciliation and cleanup observation. It does not change the original
result or infer a provider commit outcome from the truncated diagnostics.

The journal had 217 dispatches and 217 outcomes: 192 PUT 201s and 25 outer
POST 202 responses. The saved worker output records 25 batch requests and
parts, all 25 response parts validated as successful 2xx, with zero response
validation errors or incomplete bodies. The pinned coordinator's
post-run reconciliation, independently reviewed, resolves those 25 outer
202 outcomes for cleanup only. It does not remove the run's diagnostic failure.

Before cleanup, the exact run prefix contained 100 current objects and 192
version rows (33,468 known bytes; six version rows had unknown size). The
verified authorization, account configuration and retention settings still
matched the freeze. Cleanup conditionally deleted those 100 current objects by
ETag; an independent exact-prefix listing returned zero. A second version
inventory still contained all 192 prior version IDs, and no versions or
delete markers were deleted. The cleanup made 104 data-action CLI invocations
(100 deletes, two current listings, two version listings). At the frozen
USD 0.1165 / 10,000 upper transaction rate, the 933 worker transactions and
104 cleanup invocations estimate to USD $0.01208105. The known retained bytes
estimate to USD $0.00000213 for one month of storage and replication; six
unknown-size rows are excluded. Actual billing was not observed.

The follow-up makes the truncation actionable: at most one diagnostic is
recorded per GET attempt, and the existing per-worker attempt limit is 1,024.
The next separately frozen confirmation raises the bounded diagnostic cap to
that same 1,024-event ceiling and updates the coordinator parser accordingly;
it does not repeat c19, the accepted-then-dropped control, or a crash case.

### Current disposition after e057

The original c19 statusless root PUT remains unknown. The separate
accepted-then-dropped and never-dispatched controls and all eight freshness
rounds still pass only for their own run. All six current-source crash phases
still miss their frozen attempt minima and receive no crash credit; no crash
case is rerun to clear those floors. No layout is selected by e057 because no
reader arm ran. The bounded diagnostic correction is justified by the 367
dropped events and is the only basis for the next paired confirmation. Issue
#139 remains open while that evidence and the frozen G2 acceptance criteria
are completed.

### Preserved paired-retention outcomes 6f and 83985

The two separately frozen retention attempts below remain immutable; their
original statuses are not upgraded by later offline reconciliation.

Run `6f96d003-9d81-478a-8571-9fbc17f77f7f` used source `a8ac06d`
and SlateDB 0.18.1. Its writer settled in 80.351 seconds with 896 HTTP
attempts plus 25 validated Batch parts, 50,034 declared request bytes and
610,239 consumed response bytes. The hybrid reader settled in 98.108 seconds
with 541 attempts plus one validated Batch part, 21,426 request bytes and
756,491 response bytes. The original result remains
`inconclusive_unresolved_mutation_outcome` because its one-part Batch POST was
recorded as outer 202/ambiguous. The additive terminal proof and independent
review bind that POST to a validated inner 2xx part and the missing-delta,
fail-closed, byte-verified restore sequence. They support safe cleanup only;
the original status is preserved. The offline aggregate replay found
phase-attribution gaps of +2, +1, -3, +1 and -1 attempts (net zero); the
aggregate totals agree, but the phase gaps remain visible and the history arm
did not run. After the terminal proof, 131 current objects were conditionally
deleted by fresh ETags and a separate exact-prefix Entra list returned zero.
The 224-row version inventory has IDs, 54,231 known bytes and nine unknown
sizes; deleted-state is unknown for every row. No versions or delete markers
were deleted. The worker transaction proxy is USD $0.01704395 and the 135
cleanup/list CLI actions add a one-request-per-command proxy of $0.00157275,
for $0.01861670 total. Known retained storage and geo-replication estimate to
$0.00000231024 and $0.00000108462 per 30-day month; unknown sizes and actual
billing are not observed. Original result SHA-256:
`68079d55ffa5b462870301b2689f77ba53f952f2e76c7efb6a00619ef9e65e06`;
terminal proof SHA-256:
`1113fa7a70c2e4f3de96303f9c261405f5b0a18c6606a64b1b027c5b7af89812`;
cleanup receipt SHA-256:
`48e170af22b73f182a38abc7b4ca1318c7b49a6af7a2df59e7074f575d0db91a`.

Run `83985e4f-cbd9-4902-8b3a-7e73ec120f79` used the same pinned source and
binary. Its writer passed in 100.941 seconds with 918 attempts plus 25
validated Batch parts, 49,984 request bytes and 599,774 response bytes. Its
hybrid reader reached the retained read/scan and missing-delta fault/restore
markers, but the frozen 110-second worker lease ended at 108.733 seconds
before writable reopen/idle completed. The history arm did not start. The
settled reader had 542 attempts plus one Batch part, 21,424 request bytes and
752,381 response bytes. It emitted 281 `BlobNotFound` GET diagnostics with
zero dropped; all had no Azure version or snapshot selector. Those records do
not identify the logical retained read that produced each GET. A separate
terminal proof reconciles its one-part Batch POST for cleanup only. The
original result remains `inconclusive_unresolved_mutation_outcome`; its
SHA-256 is
`18900cb6f9904de75bb310332abdde48e4fcae4b24a281fca0ae68530ced773f`.
After terminal review, 131 exact-prefix current objects were conditionally
deleted and a separate Entra listing found zero. Its 224 retained version
rows have all IDs, 54,231 known bytes and nine unknown sizes; deleted-state
is unknown, and no version was deleted. The worker transaction proxy is
$0.01731190; 134 CLI cleanup/inventory actions estimate to $0.00156110, for
$0.01887300 total. Known retained storage and geo-replication use the same
$0.00000231024/$0.00000108462 per-month estimates; actual billing is not
observed. The additive terminal proof SHA-256 is
`87251292db1b19c99082ac0305d57f9a6dd5d80465770c77da7580cc5004a9a6`, and
the cleanup receipt SHA-256 is
`d7193f1d026f58392317529f5c5f5f3c4507755bea22ef9109c28ad5de5f9fd1`.

The 83985 settlement was therefore a bounded diagnostic failure, not evidence
that a completed hybrid/history pair passed. Extending only the bounded
retention worker grant/deadline to 150 seconds and preserving a safe path from
a settled delta result to the history arm was reviewed before the next
separately frozen confirmation. No prior result was retried or reclassified.

### Fresh same-prefix retention confirmation c4d4300b

The exact candidate, limits, one-run workload and USD $0.75 reserve were
frozen before Azure data writes in issue comment
[#7465552277](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7465552277).
The first allocated ID `9332c9d6-458f-4aa1-bb79-18c5f8d44ba9` remains an
inconclusive preflight result: the sandbox could not select the dedicated
Azure CLI subscription, so it stopped before authority verification, prefix
listing, SAS creation or any Storage/Blob call. That prefix is not reused or
accessed. The authorized host-context CLI identity check succeeded; a fresh
run ID and separately frozen prefix were then used. Run
`c4d4300b-cf39-4544-81e2-d4c6d9329667` used source
`892be3124418b1d0d70f60bd2db5fcf5c597dd12`, the pinned 0.18.1 release binary,
and reviewed coordinator `41979e4fe1e33362d15a4d05b568a11c7671f13294bf5191258334984e0d81df`.
Its additive, credential-free [receipt](azure-retention-paired-followup-2026-12-06.json)
records source/build/coordinator pins, per-phase results, resource/cost
reconciliation, diagnostics and cleanup hashes. The original result SHA-256
is `c9b803701edb40934e2a301a3aefc3a3e2a5cfde1411d5d6444c095da40271df`; it
remains `failed_or_inconclusive_worker` and is unchanged.

Preflight verified the exact dedicated principal, tenant/subscription, three
existing role assignments, StorageV2/North Europe/Hot/Standard_GZRS/HTTPS-only
configuration, versioning, seven-day soft deletes, six-day restore and change
feed. The unique prefix was empty. No account keys, settings, roles or other
resources were changed. The writer passed in 77.151 seconds at 24,096 KiB
sampled peak RSS: 879 HTTP attempts plus 25 validated Batch parts, 49,984
declared request bytes and 611,569 consumed response bytes; its journal had
217/217 terminal outcomes. The hybrid reader passed its frozen read, scan,
reopen, idle and missing-delta fail-closed/restore markers in 98.590 seconds
at 24,080 KiB. It had 546 HTTP attempts plus one validated Batch part, 21,424
request bytes, 752,549 response bytes and 33/33 terminal mutation outcomes.
Its 285 `BlobNotFound` GET diagnostics covered 22 unique hashed paths; no
Azure version/snapshot selector was present and no diagnostic was dropped.
Two failed GET events matched the current inventory before the reader and
108 matched its post-reader inventory, consistent with the explicit
delete/restore control; the aggregate counts alone do not assign every
404 to that control.

The pure-history reader settled in 21.378 seconds at 23,680 KiB, but failed
the correctness marker. Its 279 attempts included 111 2xx, 167 4xx and one
unclassified attempt; it consumed 584,341 response bytes and one LIST body was
incomplete. There were no 5xx, transport errors or response-body errors. Its
20/20 journaled PUTs all returned 201 with no unresolved mutation. It emitted
144 `BlobNotFound` GET diagnostics across 13 unique hashed paths; all had no
version/snapshot selector and none were dropped. None matched a current path
before the reader. Forty-three events matched a same-run version/path row in
the post-reader inventory; 101 matched neither the post-reader current
inventory nor version rows. Since the after-inventory follows the failed
reader's own writes and the diagnostics identify only hashed paths, this does
not establish which requested cut caused each 404 or prove a provider defect.
The exact failed result remains preserved; no layout credit is assigned to
the pure-history arm.

Across the three settled workers the run recorded 1,704 HTTP attempts plus
26 validated Batch parts (1,730 provider-transaction upper bound), 80,038
declared request bytes, 1,948,459 consumed response bytes, 787 2xx, 916 4xx
and one unclassified attempt. One response body was incomplete. There were
zero 5xx, transport errors, body errors or dropped diagnostics. Peak sampled
RSS was 24,096 KiB at 250 ms intervals; CPU and temporary disk were not
measured. The private result contains 244 retained version rows with all
version IDs, 62,861 known bytes and 12 unknown sizes; deleted-state is unknown
and `is_current_version` is unknown for all 244 rows; no delete marker was
observed. No retained version or delete marker was deleted.

The coordinator conditionally deleted the 151 current objects under this
exact prefix using ETags and its post-delete listing found zero. An earlier
Entra-authenticated exact-prefix listing was observed to return zero, but its
raw output, hash and timestamp were not retained. Two later independent
listings at 2026-12-06T22:14:37Z and 22:21:44Z each returned exactly `0\n`;
the [sanitized listing receipt](azure-retention-paired-followup-2026-12-06.json)
records both outputs and hashes. The `sas` handoff file was removed.
The preserved result shows the retained inventory completed, but its final cost postprocessor
raised `KeyError('writable_idle')` when the history phase failed before idle;
it therefore left `retained_version_count` and `cost_estimates` null. The
additive receipt recomputes these values from the saved result and inventory
without changing the original run. A focused quota test command also passed:
`cargo test --manifest-path probes/g0-2/slate/Cargo.toml --locked --offline crash_grants`
(3 passed), covering pure/hybrid below-floor rejection and exact-floor
admission.

The worker transaction proxy estimates to $0.02015450 at the frozen
$0.1165/10,000 rate. The runner recorded 159 data-command invocations; three
independent exact-prefix listings add three more (the earliest has no retained
raw output). At one request per CLI command the combined transaction proxy is
$0.02204180. Known retained storage estimates
to $0.0000026778786 per 30-day month and geo-replication to $0.00000125722;
12 unknown-size rows are excluded. The request-body replication estimate is
$0.00000160076. These are proxies, not billing observations; the campaign
estimate remains $15.50, below the $20 reforecast marker and $25 estimated
limit. Actual billing and response-egress charges were not observed.

In the 30.001728-second hybrid writable-idle sample, 168 requests and 4,210
declared request bytes accompanied growth from 66 objects/32,389 bytes to 72
objects/36,599 bytes. The 30.001466-second hybrid reader-idle sample had zero
requests. A mechanical 30-day linear extrapolation of the writable-idle
request count is 14,514,364 attempts and a $169.092341 transaction proxy;
this is a single synthetic idle sample, not a validated production instance
or billing estimate. The known 4,210-byte growth estimates to $0.000000263546
per month for storage plus geo-replication. Pure-history idle cost was not
observed because its correctness phase failed before idle.

### Crash accounting, metadata and final layout disposition

Independent source review traced the publisher's nine-class HTTP snapshot
through seal, request/response quiescence, durable journal write and READY
before SIGKILL. Attempts and declared request bodies are recorded before
connector dispatch; response statuses/body consumption are separately
recorded. Cancellation can leave an attempt unclassified, and mutation journal
row counts are not substitutes for HTTP attempts. No aggregate publisher
accounting defect was found. Per-case grant admission is verified by the
three focused crash quota tests above. The six frozen current-source crash
publish/recovery phases still miss their per-case attempt minima while meeting
the byte floors; they receive no crash credit and are not rerun to clear the
minimums.

Metadata run `9ed21721-3f38-40a7-8d46-461793d831bd` remains a separate pass for
its eight freshness rounds, accepted-then-dropped response (one accepted
Azure 201 before suppression) and never-dispatched control (zero wire
attempts). It does not classify c19's statusless third-round root PUT and is
not repeated. For c19 the available receipt proves one dispatched root PUT
without provider status, but the raw journal, request time, transport error
category and SAS expiry are not retained. Later root value/version inventory
cannot prove whether that PUT committed. Its outcome remains unknown.

The current same-prefix confirmation has a passing hybrid observation and a
failed pure-history correctness observation; earlier incomplete/cross-run
retention and crash-floor results remain in force. No layout satisfies the
full frozen G2 contract. Pure history remains the simpler baseline candidate,
not a selected or qualified layout. The 150-second source-bound change is
reviewed and checks passed for exact source commit
`892be3124418b1d0d70f60bd2db5fcf5c597dd12` ([fast](https://github.com/trickle-labs/rockstream2/actions/runs/47704700127),
[audit](https://github.com/trickle-labs/rockstream2/actions/runs/47704700144)); broader #139 stays open pending a
correctness-level resolution of the pure-history reads and crash-phase
minimums. No result supports changing the frozen acceptance criteria.

### 2026-12-07 response-cap diagnosis and updated disposition

The separately frozen run `481e1152-e2ad-4c7d-b672-37304c30bc6e` used source
`0cf74b67a9c02096a33f8253709957c2cf9e9e6b`. Its writer and hybrid reader
passed, including the hybrid idle observations. The pure-history worker
failed at `pre-idle-inventory` before the outer pure-history point/scan/idle
checks. The stage recorded four attempts, two 2xx and two 4xx, one incomplete
LIST body, 79,385 connector-observed response bytes, and no body errors, 5xx,
or transport errors. Its mutation journal was complete (20/20 PUT outcomes,
all 201); the worker was not force-killed. The response body was not correlated
to a specific request in this run. Its original result SHA-256 is
`a7f348ecfe0dc333c9e27b2eb12ebd53f3c460006465dbe38c7f2c18a6b20b09`.

Run `2237d623-2f64-4707-914b-73303cb56c59` was a separate, one-time
request-level diagnostic on source
`dce1190af8a795b838e2f16d2b039b2fcaf99dc6`, SlateDB 0.18.1 source manifest
`a9378b269e00dd51608f78c16418108513fc16f8294c1b4887b959a3a9a0b016`, release
binary `c5c11a60f9f70b2e6778476c31d273364bd449e0bb92fb90be9d63a159d55c56`,
and coordinator `cf65a7e05466a5af4f0bc9f51b982da56b94b4243e402bd1a894ad7dcda1d987`.
Its original result SHA-256 is
`743ccd5032d1551ba24df3df503cd24ff131b9e4e2b867ec5393b12a4b8303f6`; the
sanitized, additive [receipt](azure-retention-stage-diagnostic-2026-12-07.json)
preserves both runs and their original outcome hashes.

The 2237 writer and hybrid reader passed; their mutation journals were
complete at 217/217 and 33/33, with statuses 192 PUT 201 plus 25 validated
Batch 202, and 32 PUT 201 plus one validated Batch 202 respectively. The
pure-history worker again failed before its outer historical point/scan/idle
checks. Its pre-idle inventory stage overlapped one HTTP 200 LIST response
whose advertised length was unknown and whose inner connector body counted
67,703 bytes. This exceeds the frozen 65,536-byte response allowance. The
response-body terminal was `early_drop`; there was one `list_item` error in
the same stage, with no body read error, 5xx or transport error. The stage
association is strong but not a direct request-to-SDK-error link: its local
attempt fingerprint is synthetic, not an Azure request ID, and background
requests may overlap stage intervals. The history mutation journal was
complete (20/20 PUT outcomes, all 201) and had no unresolved mutation.

The source explains the observed failure. The `CappedService` wraps
`CountedResponseBody` in `http_body_util::Limited`. Once the per-response
allowance is exceeded, `Limited` returns its own length-limit error outside
the inner counter and drops that body, which records `early_drop`. The 67,703
bytes are lower-layer frames observed before rejection, not the complete
response length or proof that all those bytes reached SlateDB. Pinned Azure
`object_store 0.14.2` reads a LIST response with `body.bytes()` and maps
body-read errors into its list result. The response-cap error is therefore a
strong explanation for the pre-idle `list_item` error, but the attempt-to-stage
overlap does not directly link that response to that SDK error; no Azure
request ID or original SDK error was retained. The evidence does not show
Azure truncated the body or returned a provider transport error. This
diagnosis does not turn either history failure into a pass.

Run 2237's connector observed 1,699 HTTP attempts, plus 26 validated Batch
parts (1,725 upper-bound provider transactions), 79,986 declared request
bytes and 1,936,374 response bytes. Status totals were 784 2xx and 913 4xx;
two attempts remained unclassified, with zero 5xx or transport errors and one
incomplete response body. These are connector observations, not billing
records. Peak sampled RSS was 24,464 KiB at 250-ms intervals; CPU and
temporary-disk use were not measured. The 30.001788-second hybrid writable
idle sample recorded 163 attempts, 4,210 request bytes and 47,912 response
bytes while current objects grew from 66 / 32,389 bytes to 72 / 36,599 bytes.
The 30.000751-second hybrid reader-idle sample recorded zero attempts. Pure
history idle was not reached.

Preflight again verified the dedicated service principal, the existing
container-scoped Blob Data Contributor role and account-scoped Blob Delegator
and Reader roles, StorageV2 / North Europe / Hot / Standard_GZRS /
HTTPS-only configuration, seven-day blob/container soft delete, six-day
restore, versioning and change feed. No account, role or retention setting
was changed. The run started with zero current objects under its unique
prefix. Cleanup conditionally deleted the 151 current objects created there;
the coordinator verified zero remaining and a separate Entra listing at
`2026-12-07T01:27:10Z` returned zero. The version inventory had 244 rows,
62,861 known bytes and 12 unknown sizes; deleted state is unknown for all
rows. No version or delete marker was deleted.

The worker transaction proxy was $0.02009625. The coordinator's 159 CLI
commands proxy to $0.00185235; the additional independent listing adds one
more command proxy ($0.00001165). Known retained storage plus geo-replication
estimates to $0.0000039351 per 30-day month; 12 unknown-size rows are excluded.
The campaign estimate moved from $17.00 to $17.75 including the $0.75 run
reserve, below the $20 reforecast marker and $25 estimated limit. Actual
billing and response-egress charges were not observed. These remain estimates,
not a hard cap.

The c19 third-freshness root PUT remains unresolved: its receipt has one
dispatched PUT without provider status, but no original raw journal, exact
dispatch time, transport error class or delegated-SAS expiry. The 10-second
round deadline, 30-second one-shot client timeout and seven-day certificate
lifetime cannot determine cancellation versus transport timeout, or the
worker SAS validity at dispatch. Later root/version observations do not prove
whether the write committed. The separate `9ed21721-3f38-40a7-8d46-461793d831bd`
run passed the accepted-then-dropped control (one Azure 201 before suppression),
never-dispatched control (zero wire attempts), and all eight freshness rounds;
it does not classify c19 and is not repeated.

Publisher-wide request/response snapshots remain complete across SIGKILL and
are durably recorded before READY; case-specific grant admission rejects
one-below floors and accepts exact floors. The six frozen crash publish and
recovery phases still miss observed-attempt minima, so none earns crash
qualification credit. No further crash run is justified without an
independent contract basis for those minima; they are not lowered or filled
with extra traffic.

The hybrid retention arm passed its observed markers in the 481 and 2237
runs. Pure history failed before its outer retained-read/scan checks in both;
run 2237's 67,703-byte LIST observation exceeds the 65,536-byte response
allowance and supports cap rejection, but its link to the generic list failure
is not direct. The 128 KiB run c32 stopped in the writer phase after one
statusless GET transport error, before either reader ran, so it does not test
the larger allowance on pure-history inventory. The crash criteria also remain
unmet. No single layout qualifies against the full frozen G2 acceptance
criteria, so no layout is selected. Pure history remains the simpler
comparison candidate; hybrid remains a candidate. Do not treat c32 as a cap
confirmation or rerun into green; any later confirmation needs a separate
evidence-based freeze and must remain within the campaign budget. All prior
statuses remain intact.


### 2026-12-07 128 KiB response-cap confirmation stopped in writer phase

Run `c32af5f4-2657-4a7b-b188-ade257c0f5b1` was separately frozen after run
2237. It used the same pinned SlateDB 0.18.1 source (`dce1190af8a795b838e2f16d2b039b2fcaf99dc6`), source manifest
`a9378b269e00dd51608f78c16418108513fc16f8294c1b4887b959a3a9a0b016`, release
worker `c5c11a60f9f70b2e6778476c31d273364bd449e0bb92fb90be9d63a159d55c56`, and
a separately pinned coordinator with the per-response downstream allowance
raised from 64 to 128 KiB. Its coordinator SHA-256 is
`c31b3ce4a294fd1175c25c77969db5ea856da86527673869a05edf3e803885a9`; the
original coordinator and pin were preserved. The workload, attempt and request
body quotas, correctness criteria, cleanup boundary and $0.75 reserve were
unchanged. The response allowance was a downstream frame-consumption limit,
not a hard wire-byte, transport-allocation or RSS bound.

The run started with zero current objects under its exact prefix, and its
read-only preflight verified the dedicated principal, existing role scopes,
StorageV2 / North Europe / Hot / Standard_GZRS / HTTPS-only account, versioning,
change feed, seven-day blob/container soft delete and six-day restore. The
worker settled with return code 0 after 75.159 seconds, before its 150-second
deadline; peak sampled RSS was 23,936 KiB at 250-ms sampling. It emitted both
layout writer markers and the writer profile marker. However, the history
writer HTTP counters contained one GET transport error with no provider status.
The strict coordinator parser rejected that phase and omitted the history
per-layout HTTP snapshot, classifying it `writer_measurement_missing`. The
worker emitted 881 HTTP attempts, 25 Batch requests/parts, 50,034 declared
request bytes, 610,239 lower-layer polled response bytes, 437 2xx, 443 4xx and
one transport error. It recorded no 5xx, other status, body-read errors,
incomplete response bodies or dropped diagnostics. The 397 captured provider
error records were `BlobNotFound`; the response diagnostic set had 210 complete
records, including 57 complete LIST bodies, with a largest polled LIST body of
50,337 bytes. Those LIST measurements belong to the writer phase only. Neither
the hybrid nor pure-history reader launched, so this run did not exercise the
128 KiB limit on the pure-history retained inventory and earns no reader or
layout credit. The failed GET had no request identity/status/error class that
establishes its cause; the worker completed well before its grant/deadline
expiry, which does not prove whether the transport error was a transient
connection problem or another condition.

The original coordinator result remains byte-for-byte unchanged at SHA-256
`45af18be1b01db9c5384707898695dd4d3d89b78ac656706e612e64a80849520` and keeps
its `inconclusive_unresolved_mutation_outcome` classification. The terminal
journal has 217 dispatch/outcome pairs: 192 PUTs with terminal 201 outcomes
and 25 POSTs with outer 202/ambiguous outcomes. A separate offline
reconciliation used the raw per-layout HTTP records and the existing
batch-completion predicate: history had zero batch calls; hybrid had exactly
25 calls/parts, 25 validated successful 2xx parts, and no validation or body
errors. The journal predicate then matched all 25 POSTs by batch-root path
hash and count, resolving all mutations for cleanup. This association is
count/path based, not a request-ID join. Independent review approved the
additive reconciliation. It does not turn the writer phase into a pass or
change the original result.

Cleanup was initially withheld by the coordinator while the POST outcomes
were unresolved. After review, a fresh Entra listing of the exact run prefix
found 100 current objects; 100 conditional deletes used those rows' ETags and
stayed within that prefix. The first local addendum writer raised an
`AttributeError` after the delete loop, so per-command return-code totals were
not persisted; the original run result was not modified. A separate Entra
current-object and version listing then found zero current objects and 192
retained version rows across 125 unique object names. Of those rows, 186 had
known sizes totaling 33,468 bytes and six sizes were unknown; version IDs were
present on every row, while current/deleted state was unknown on all 192. No
version-specific or delete-marker-specific deletion was attempted. The
sanitized [run receipt](azure-retention-cap-confirmation-2026-12-07.json)
preserves the original result hash, additive reconciliation, cleanup limitation,
independent zero-current result and version inventory hash.

For the writer phase, 881 HTTP attempts plus 25 Batch parts give an upper-bound
transaction proxy of USD $0.0105549 at USD $0.1165 per 10,000 operations. The
107 known storage CLI list/delete/version-list commands add a coarse
one-transaction-per-command proxy of USD $0.00124655; pagination and internal
requests are not observed. The 610,239 connector-observed response bytes would
be about USD $0.000053 at the published gross North Europe internet-egress rate
of USD $0.087/GB, ignoring the monthly free allowance. For the 881 dispatched
attempts, the derived 128 KiB downstream allowance is 110.125 MiB and about
USD $0.0101 at that gross rate; it is not a strict wire-transfer cap because a
full crossing frame and already-admitted requests can complete. The separately
frozen three-phase maximum remains 384 MiB (about USD $0.04 gross). Known
retained storage plus geo-replication estimates to USD $0.0000020951 per
30-day month; six unknown-size rows are excluded. Request-body replication is
estimated at USD $0.00000100068. Actual billing and egress were not observed;
CPU and temporary disk were not measured. The campaign estimate remains USD
$17.75 before this run plus the USD $0.75 reserve, or USD $18.50, below the
USD $20 reforecast marker and USD $25 estimate limit. These values are
estimates, not a hard billing cap.

The separate `9ed21721-3f38-40a7-8d46-461793d831bd` run remains the pass for
the accepted-then-dropped control, never-dispatched control and all eight
freshness rounds. It does not classify c19's statusless third-round root PUT.
The original c19 dispatch receipt still lacks its raw mutation journal, exact
dispatch/outcome time, transport class and delegated-SAS expiry; deadlines and
the seven-day certificate validity cannot establish whether Azure committed
the write. Grant admission and durable publisher accounting are fixed, but all
six frozen crash publish/recovery phases remain below their observed-attempt
floors. Neither layout meets the complete frozen criteria, and this writer-only
run cannot select one. Preserve every failed and inconclusive run; do not
repeat or increase the cap without a new evidence-based freeze.


### 2026-12-07 128 KiB response-cap confirmation passed both retention readers

This separately frozen confirmation follows run 2237's failed pure-history inventory and c32's writer-only transport failure. It does not change either result. The pre-write freeze is [issue comment 7470292464](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7470292464).

Run `9fc238e9-4799-4b94-868f-bdd46a354213` used exact prefix `rockstream-g02-9fc238e9-4799-4b94-868f-bdd46a354213/`, source commit `dce1190af8a795b838e2f16d2b039b2fcaf99dc6`, SlateDB 0.18.1, source manifest `a9378b269e00dd51608f78c16418108513fc16f8294c1b4887b959a3a9a0b016`, release worker `c5c11a60f9f70b2e6778476c31d273364bd449e0bb92fb90be9d63a159d55c56`, and coordinator `85fa3979f05b73f0b33a3ec7b98b091b2efd0d6fcf677495ddd5a14c1eac760e`. It started with zero current objects under that prefix. Preflight reverified the designated service principal and subscription, the three intended role assignments, StorageV2 / North Europe / Hot / Standard_GZRS / HTTPS-only, versioning, change feed, seven-day blob/container soft delete and six-day restore. The workers used only container-scoped HTTPS user-delegation SAS. No account keys or unrelated prefixes were accessed, and no account, role, container or infrastructure settings were changed.

The existing `bounded-retention-v1` workload completed in order: one writer, one fresh hybrid reader and one pure-history reader over 32 updates, checkpoints 8/16/24, latest cut 32, pinned cut 24 and retained cuts 29–32. All three workers settled with return code 0, no forced termination, and below the 150-second deadline. The writer recorded both layout markers. The hybrid and history readers passed point and scan reads at cuts 24/29/30/31/32, rejected cut 28, reopened and wrote the durable marker, and completed the 30-second idle observations. The hybrid missing-delta delete/restore control passed. No statusless transport error occurred in this run.

| Phase | HTTP attempts (2xx / 4xx / 5xx / transport) | Batch parts validated | Declared request bytes | Consumed response bytes | Elapsed / sampled max RSS | Mutation journal |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| Writer | 872 (431 / 441 / 0 / 0) | 25 / 25 | 50,034 | 599,614 | 73.445 s / 23,712 KiB | 217 dispatches, 217 outcomes, terminal |
| Hybrid delta reader | 542 (240 / 302 / 0 / 0) | 1 / 1 | 21,426 | 755,497 | 97.582 s / 24,352 KiB | 33 dispatches, 33 outcomes, terminal |
| Pure-history reader | 480 (167 / 313 / 0 / 0) | 0 / 0 | 9,552 | 681,975 | 86.127 s / 23,616 KiB | 21 dispatches, 21 outcomes, terminal |

Aggregate worker accounting was 1,894 HTTP attempts plus 26 Batch parts, 81,012 declared request bytes and 2,037,086 consumed response bytes. All attempt outcomes were classified; there were no 5xx statuses, transport errors, response-body errors, incomplete bodies, Batch validation errors, unresolved mutation outcomes or dropped diagnostics. The three workers recorded 204, 202 and 121 response-body diagnostics respectively, all with zero drops. Stage counter deltas can overlap background requests; worker-wide snapshots are the accounting authority and per-stage attempt attribution is approximate. Maximum sampled RSS was 24,352 KiB at 250-ms sampling; CPU and temporary disk were not measured.

Pure-history inventory contained an unknown-length 67,703-byte HTTP 200 LIST body with terminal `complete` under the 128 KiB allowance. Its writer's inventory stages consumed 79,385 bytes before idle and 67,703 bytes after idle; the pure-history reader's retained-inventory stage consumed 63,360 bytes. The 67,703-byte body is larger than the earlier 64 KiB limit, where run 2237 observed the same byte count with `early_drop`. This confirms that the response cap admits a list body of that size at 128 KiB and strongly supports the cap-rejection explanation for 2237. The earlier `list_item` error still has no direct request-ID/error-chain link, so the cause of that particular SDK error remains unproven. c32 remains its separate inconclusive writer-phase result.

Both layouts passed this retention comparison. Their combined writer plus reader measurements were:

| Layout | HTTP attempts + Batch parts | Declared request bytes | Consumed response bytes | Known retained bytes | Unknown-size version rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Pure history | 904 + 0 | 25,097 | 1,039,075 | 25,097 | 6 |
| Hybrid | 990 + 26 | 55,915 | 998,011 | 38,686 | 6 |

The 245-row retained-version inventory had 177 unique names, 233 known-size rows totaling 63,783 bytes, and 12 unknown sizes. Version IDs were present for all rows, but current/deleted state was unknown for all 245; no version or delete-marker deletion was attempted. By layout, pure history had 111 version rows and hybrid 134. The coordinator conditionally deleted 152 current objects under this exact prefix and verified zero. A separate Entra-authenticated CLI recheck of only this prefix at `2026-12-07T03:21:05Z` also returned zero current blobs. This is a later current-state check, not a timestamp for the original cleanup; its sanitized private invocation record SHA-256 is `1ebcff874d38c0a36eb774500ae268980c3737564a3ee509e53d09243f144c57`.

During the 30-second writable-idle sample, pure history made 96 requests and stayed at 78 objects / 24,120 bytes; hybrid made 163 requests and grew from 66 objects / 32,389 bytes to 72 / 36,599 bytes. The separate reader-idle samples observed 39 history requests and zero hybrid requests. A one-sample, 30-day linear extrapolation at the frozen highest transaction rate estimates USD $96.62/month for history writable polling, $164.04/month for hybrid writable polling, $39.25/month for history reader polling and $0/month for hybrid reader polling. These are request-cost proxies, not billing observations; they omit provisioned compute and were not compared against a frozen per-layout monthly cost limit. They do not establish an economic winner.

At the frozen transaction rate, worker requests/Batch parts proxy to USD $0.022368. The coordinator counted 160 Azure CLI data-command invocations; two independent post-run exact-prefix listings bring the known command count to 162 and the coarse proxy to USD $0.0018873. Gross egress estimated from observed response bytes is USD $0.00017723; the full frozen 384 MiB downstream allowance estimates to about USD $0.04 gross. The 63,783 known retained bytes estimate to USD $0.00000272 per 30-day month of storage at the captured Hot GZRS rate, excluding 12 unknown-size rows. Geo-replication transfer is a one-time write estimate, not a monthly storage charge: the request-body proxy is USD $0.00000162, while a separate retained-byte proxy is USD $0.00000128 and overlaps it, so the two transfer estimates are not additive. Actual billing was not queried. Campaign estimate moved from USD $18.50 to USD $19.25 including the USD $0.75 run reserve, below the USD $20 reforecast marker and USD $25 estimated limit. These figures are estimates/proxies, not a billing cap. The [sanitized receipt](azure-retention-response-cap-confirmation-2026-12-07.json) preserves per-class counters, phase journals, body diagnostics, inventory, cleanup and cost evidence.

For the retention comparison, pure history is the simpler passing arm and showed fewer provider transactions, fewer request bytes, fewer known retained bytes and lower writable-idle request activity. This is not an overall G2 layout selection: the six frozen crash phases still miss their observed-attempt credit minima and receive no crash credit. The quota-admission floors and observed-attempt credit minima are distinct; the 512-attempt grants passed admission, while actual attempt counts remained below the frozen credit thresholds. The previously recorded crashes remain unchanged and are not rerun. The accepted-then-dropped/never-dispatched/eight-round metadata pass remains `9ed21721-3f38-40a7-8d46-461793d831bd`; c19's original statusless third-round root PUT remains unresolved, with no Azure commit result inferred. No single layout currently qualifies against the full #139 criteria, so the overall layout remains unselected and issue #139 remains open.

### Offline semantic audit of preserved crash accounting (2026-12-07)

The maintainer-authorized, separately identified audit in issue comment
[#7473992819](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7473992819)
reconciled the private stdout and mutation journals for
`e7a3f8e2-f213-4b81-b286-31271a5e0f07`,
`17714571-cb9f-413b-936c-9e5371df6c11`, and
`b4c1b985-cca5-4d46-be1d-cf9478f08291` against the unchanged sanitized crash
receipt. The hash-bound [audit sidecar](azure-crash-semantic-audit-2026-12-07.json)
contains hashes, per-class counters and status assertions. The six terminal
mutation journals are also preserved byte-for-byte in
`azure-crash-raw-journals-2026-12-06/`; their schema contains hashed paths and
request metadata but no URLs, payloads, credentials or SAS material. Original
stdout and proof files remain private and are bound by their hashes. No Azure
requests or writes were made for this review.

For each publisher, the complete nine-class snapshot in stdout exactly
matches its journaled snapshot, reports `sealed=true`, `in_flight=0` and
quiescence pass, and precedes `READY`. The snapshot counters reconcile to the
receipt. All 13, 26 and 28 publisher mutation dispatches have one terminal
outcome, each an HTTP 201; the crash proof binds the publisher journal and
READY marker and records SIGKILL (signal 9). The recovery journals likewise
have paired terminal outcomes (16, 36 and 38), all HTTP 201, and the saved
stdout hashes match the receipts. Each recovery asserted
`visible=3 progressed=4 retained=4`. This closes the earlier uncertainty
about whether the saved publisher receipt omitted terminal PUT outcomes and
supports complete connector-level accounting for these runs.

It does not change the qualification result. The six frozen observed-attempt
minima remain missed (pure publish/recovery 58/60 and 147/156; after-CAS
182/216 and 302/320; mid-apply 187/220 and 314/332). All original run records
and `inconclusive_case_attempt_minimums_not_met` classifications remain
unchanged, and no crash credit is granted. The case-specific Rust floors are
minimum grant-admission budgets: tests reject one-below and accept exact
per-case values, but do not predict or certify observed HTTP attempt counts.
An independent code review found no deterministic derivation of the frozen
observed counts from the semantic workload, so this audit does not treat a
counter reconciliation as permission to lower those thresholds or rerun the
same crash cases.

| Case | Minimum admitted publisher grant (attempts / body bytes) | Minimum admitted recovery grant (attempts / body bytes) | Actual grant per phase |
| --- | ---: | ---: | ---: |
| Pure exact-parent | 60 / 1,330 | 156 / 3,668 | 512 attempts / 524,288 bytes |
| Hybrid after-CAS | 216 / 3,349 | 320 / 14,840 | 512 attempts / 524,288 bytes |
| Hybrid mid-apply | 220 / 3,818 | 332 / 16,318 | 512 attempts / 524,288 bytes |

The current candidate also fails closed if a future publisher snapshot's
attempt count does not equal the checked sum of status and transport outcomes
for every request class. Its focused regression covers missing, duplicate and
overflowed classifications. This code change is not retroactive evidence for
the Azure runs above. The c19 third-freshness root PUT remains inconclusive:
the receipt has one dispatched PUT without provider status, and the original
transport class, exact dispatch timing, raw mutation journal and delegated-SAS
expiry are unavailable. Neither deadline nor certificate lifetime establishes
whether Azure committed it. The separate accepted-then-dropped run remains its
own passing control and does not classify c19.

### SlateDB 0.18.1 upstream API evaluation (2026-12-07)

This source and existing-test review records how the upgraded APIs fit the
current contracts. It adds no acceptance criterion and does not claim new
Azure or process-crash coverage.

| Upstream change | Existing evidence | Disposition and remaining limit |
| --- | --- | --- |
| [Two-phase checkpoints](https://github.com/slatedb/slatedb/pull/2084) | `synthetic.rs` covers an exact cut excluding later writes, accepted work continuing after a dropped handle, finite expiry/orphan GC, and checkpoint registration before overlay trim. `overlay_probe.rs` checks stale registration and cap backpressure. | Keep the existing checkpoint path for now; no measured benefit justifies switching. These are local in-memory tests, not process-kill tests before/after registration or exact-parent recovery after interruption. |
| [Epoch-checked manifest acquisition](https://github.com/slatedb/slatedb/pull/2153) and [writer validation after WAL replay](https://github.com/slatedb/slatedb/pull/2231) | `tests/fenced_open.rs` rejects a stale expected backend epoch after takeover; `durable_input.rs` separately checks Rockstream generation/fence rejection on reopen. | Keep both backend epoch fencing and Rockstream root/generation authority. No test pauses an old writer during WAL replay while a successor takes ownership, so the upstream replay race is not claimed closed. |
| [Point-read source concurrency](https://github.com/slatedb/slatedb/pull/2218) | The retention reader uses `max_concurrent_sources(1)`; the Azure reader run records its bounded point/scan schedule and aggregate HTTP totals. | Keep the one-source setting. The Azure evidence does not separate point versus scan bytes, requests, retries or memory, so it does not justify raising concurrency. |
| [Iterator fetch cancellation](https://github.com/slatedb/slatedb/pull/2140) | `tests/iterator_cancel.rs` cancels a scan blocked on ranged reads and observes all local range futures dropped and in-flight count return to zero before close. | Reuse SlateDB's cancellation behavior. The fake store proves local future cancellation only; it does not prove Azure stopped dispatched requests or charges, and there is no provider-side reservation-release measurement. |
| [Caller-configured Foyer cache](https://github.com/slatedb/slatedb/pull/2121) | SlateDB 0.18.1 is built with its default Foyer feature. The pinned default capacities are 512 MiB for blocks and 128 MiB for metadata; the probes do not install a custom cache. Azure RSS figures are sampled process maxima. | Keep the upstream default. No cache admission, shared-allocation or hard process-memory bound was measured; sampled RSS is not that bound. |

The upgraded pin is used without introducing a second checkpoint protocol,
higher read concurrency, custom cache or provider-cancellation claim. The
unverified process-crash, provider-side cancellation and physical-memory
containment questions remain visible for the owning P2.5 evidence. They do not
change this run's results or establish a qualifying G2 layout.

### Current-source serialized-capacity confirmation (2026-12-07) — preserved failed/inconclusive

The separately frozen run [`e1f69c37-4b97-419f-a1b5-74771730dcd5`](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7475064694) used source commit `a342ea6a2fed9b778911b8f58a3f67ca7b63a840`, sorted source-manifest SHA-256 `5294d18c9a8ff4fad590a78b6976f827b9ea3ca647e2e682ab5c473ae4b36d9d`, SlateDB 0.18.1 worker SHA-256 `b331458b78b20376edd9d53c53f9fad567f4f837b84c39d8c6f634b1590c437c`, and independently reviewed coordinator SHA-256 `24ba19105f8916950c0d8e04afd198923b2733182a9f8a0401bcb7bb618fcedd`. The sanitized [receipt](azure-capacity-current-source-confirmation-2026-12-07.json) binds the original private result, worker stdout, mutation journal and version inventory hashes. The original result remains `failed_or_inconclusive`; it has no qualification credit and is not rerun.

The worker exited 0 within 48.077 seconds; its three correctness markers reported 80 operations each and all controls passed. Per-cell request/latency measurements were:

| Cell | HTTP attempts | Request / response bytes | Control GETs | Control max latency | Queue P50 / P95 | Execution P50 / P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 group, 8/s | 905 | 48,240 / 47,270 | 41/41 | 218.637 ms | 1.907 / 5.125 s | 0.889 / 5.237 s |
| 10 groups, 8/s | 206 | 640 / 666 | 26/26 | 209.366 ms | 1.563 / 5.729 ms | 279.181 / 385.942 ms |
| 10 groups, 16/s | 199 | 649 / 664 | 17/17 | 187.277 ms | 1.953 / 4.532 ms | 275.091 / 343.288 ms |

Worker-wide HTTP accounting is authoritative: 1,311 attempts = 959 2xx + 352 4xx, with zero 5xx, other statuses, transport errors, response-body errors or incomplete bodies. The nine class counters reconcile exactly to the aggregate. GETs were 697/697 status 200; 614 PUT dispatches each had one unique terminal journal outcome (262 status 201 and 352 expected stale-CAS 412). There were zero diagnostic drops. The cell markers sum to 1,310 attempts and 49,529 request-body bytes. The raw journal records one earlier PUT to `serialized/capacity/control/probe` (path SHA-256 `0b50ce781a74761c240004ac24312cd7e148730df404c700adefbb0bb725f602`), with a one-byte body and terminal status 201. The worker source sends this setup probe before the per-cell snapshots, so it is outside the cell markers and reconciles both totals: 1,310 + 1 attempt and 49,529 + 1 byte = 1,311 and 49,530. This accounting correction does not change the original failed/inconclusive classification.

The coordinator nevertheless recorded `http_metrics.quality_pass=false` and the run `failed_or_inconclusive`: its predicate required zero `HTTP_RESPONSE_BODY` diagnostic lines. Independent offline review verified that all 676 such lines were informational GET traces with status 200, `terminal=complete`, and advertised bytes equal to consumed bytes; their sum is 48,600 bytes. This is not a body failure and was not a frozen stop condition. The result remains failed/inconclusive as recorded, with no retroactive pass or retry.

The worker used a 110-second grant and a 20-minute container-scoped SAS; it settled in 48.077 seconds and its local SAS file was removed. Sampled maximum RSS was 19,280 KiB at 250-ms intervals; it is not a hard memory bound. CPU and temporary disk were not measured. The run declared 49,530 request-body bytes. The coordinator conditionally deleted 22 current objects by ETag and verified zero. A separate Entra-authenticated listing of only this prefix at `2026-12-07T07:33:50Z` also returned zero. The retained inventory has 262 version rows for 22 object names; 241 rows have known sizes totaling 10,189 bytes, and 21 sizes are unknown. Version IDs are present, while current/deleted state is unknown for every row. No versions or delete markers were deleted.

The coordinator recorded 33 Azure CLI command invocations; the independent cleanup listing added one. Applying the captured highest worker transaction rate to 1,311 attempts gives an estimated USD $0.015273 worker-request proxy. A coarse one-transaction-per-command proxy for 34 CLI invocations is USD $0.000396; pagination/internal requests are unobserved. Gross egress estimated from 48,600 response bytes at USD $0.087/GB is USD $0.00000423. Known retained bytes estimate to USD $0.00000043 per 30-day month at USD $0.0426/GB-month; this excludes the 21 unknown-size rows. Request-byte geo-replication is estimated at USD $0.00000099. These are estimates, not billing observations; actual billing was not queried. The frozen USD $0.35 reserve moved the campaign estimate from USD $19.25 to USD $19.60, below the USD $20 reforecast marker and USD $25 estimated limit. The pre-write modeled run estimate was USD $0.1545 and is not a hard cost cap.

This result adds current-source capacity measurements but does not resolve c19, any crash attempt minimum, or the no-layout-qualifies disposition.
