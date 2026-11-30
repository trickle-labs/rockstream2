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

The existing fake Azure adapter tests retain the historical observation: HTTP
202 with pending, failed, or missing copy status returns success; HTTP 500 is
rejected. The guarded probe's separate simulated controls stop on an ambiguous
copy and do not redispatch. These are local simulated responses, not live Azure
behavior. The unresolved raw adapter behavior blocks relying on a copy-dependent
G2 path until addressed and independently verified.

The documented bounded Azure smoke for 0.18.1 was not executed. This session
has none of the runner's account, container or credential environment inputs,
and the owner directed: “Just use Silo for this.” The earlier dedicated account
was recorded as retained, so absent session inputs do not establish that all
resources or credentials are unavailable. Independent review of the owner-led
deferral is recorded in #148; no infrastructure was provisioned. The gap is
tracked in #139; neither provider qualification nor cleanup of a new run is
claimed. Soft delete, retained versions and cost remain unmeasured. Local Silo
and simulated tests do not fill that gap.
