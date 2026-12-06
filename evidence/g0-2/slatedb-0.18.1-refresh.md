# SlateDB 0.18.1 pre-G1 refresh

This is separate from the historical 0.17.0 G0.2 evidence. The complete
acceptance, candidate revision and run records are tracked in
[#148](https://github.com/trickle-labs/rockstream2/issues/148). This probe is not
a storage-layout decision or provider qualification.

The standalone lockfile resolves SlateDB, `slatedb-common`, and
`slatedb-txn-obj` to 0.18.1 with both AWS and Azure features retained.
`object_store` remains 0.14.2 and Tokio 1.54.1. The update also resolves
`rand_xoshiro` 0.8.2, `hex` 0.4.3 and `slatedb-mirror` 0.18.1; the latter is a
transitive dependency, not an enabled mirror configuration. No format
upgrade/downgrade compatibility is claimed.

The upstream [0.18.0](https://github.com/slatedb/slatedb/releases/tag/v0.18.0)
and [0.18.1](https://github.com/slatedb/slatedb/releases/tag/v0.18.1) changes
include synchronous snapshots, two-phase checkpoints, epoch-checked acquisition,
iterator fetch cancellation, clone/WAL fixes and cache deprecations. The existing
history test now calls the synchronous snapshot API without changing its frozen
cuts. The [post-replay ownership fix](https://github.com/slatedb/slatedb/pull/2231)
validates the writer epoch after WAL replay before returning an open database;
[epoch-checked acquisition](https://github.com/slatedb/slatedb/pull/2153)
rejects a mismatched expected backend epoch. The new bounded in-memory test
checks a stale expected epoch after a successful takeover and verifies the
successor still reads the previously durable value. It does not reproduce the
upstream four-writer WAL/GC race or establish Rockstream ownership: its metadata
generation and publication CAS remain authoritative. The probe uses write
batches rather than SlateDB transactions, so the transactional `put_bytes` API
has no existing transaction call to replace. Two-phase checkpoint protection,
cache accounting and iterator cancellation under unresponsive storage remain
G2/P2.5 work in [#139](https://github.com/trickle-labs/rockstream2/issues/139).

The fake Azure-adapter regression preserves the historical behavior of the
pinned upstream `MicrosoftAzureBuilder`: a simulated HTTP 202 response is
accepted as success even when `x-ms-copy-status` is `pending`, `failed`, or
missing; HTTP 500 is rejected. This is a fake-transport observation, not Azure
behavior. The G2 probe's synchronous copy path uses `AzureSyncCopyStore`, which
counts only HTTP 201 as a completed copy. Its simulated adapter tests reject
202-without-status, 202-with-failed-status, and 500; the SlateDB clone control
aborts on an ambiguous result without redispatching. In Azure run
[`776c75eb`](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7439059596),
the nonempty copy control succeeded and recorded 249 logical bytes. That is a
live positive control, not evidence about how Azure would answer 202 with a
pending, failed, or missing copy status. The #148 closeout still records that
simulated upstream behavior as unresolved and blocks the affected copy-dependent
G2 path
([closeout](https://github.com/trickle-labs/rockstream2/issues/148#issuecomment-7302625124)).
The upstream `ObjectStore::copy` path remains unsuitable for this
correctness-sensitive use; the overall #139 provider/layout qualification
remains open.

The #148 refresh session did not execute the documented bounded Azure smoke;
the owner then directed that session to use Silo. Later, under #139, the pinned
SlateDB 0.18.1 smoke passed a write, separate-process read, scoped cleanup, and
an independent exact-prefix listing with zero current objects
([result](https://github.com/trickle-labs/rockstream2/issues/139#issuecomment-7438564049)).
That smoke emits no request-class metrics, and its per-process timeout is not a
request or billing cap. Subsequent #139 preflights verified the dedicated
account configuration and retention settings; run receipts inventory retained
versions and label request/storage prices as estimates. Actual billing was not
observed. The latest retention trace attempt `e0570d9b` remains
inconclusive: its writer dropped 367 of 431 GET error diagnostics, so no
reader phase ran. An independently reviewed batch reconciliation allowed
conditional cleanup of 100 current objects; the exact prefix relisted empty,
with all 192 versions retained. The sanitized
[trace reconciliation](azure-retention-trace-reconciliation-2026-12-06.json)
preserves hashes and measured resource totals without reclassifying the run.
The bounded diagnostic cap now matches the existing 1,024-attempt worker
limit; a separately frozen run is required before any paired-reader result can
be claimed. The six crash phases remain inconclusive against their attempt
minima, and c19's statusless root PUT remains unknown. No layout qualifies, so
#139 stays open. Silo and simulated tests do not replace those Azure results.
