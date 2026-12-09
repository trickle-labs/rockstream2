# ADR 0011: pragmatic risk reduction and lean G0 validation

**Status:** Proposed for review, 2026-11-26. Refines ADRs [0003](0003-publication-and-metadata.md)–[0010](0010-operation-and-hibernation.md) to eliminate physics contradictions, storage impedance mismatch, and pre-implementation G0 bloat. Gate placement is further refined by [ADR 0012](0012-staged-mechanism-adoption.md); [ADR 0013](0013-minimum-mechanisms-and-independent-qualification.md) supersedes the bundled G3b/release sequence, storage-selection preference and G0.4 scope.

## Context

An earlier draft piled ten G0 packages, dual full runtime prototypes, three attempt-isolation mechanisms, 1,000-view sharing benchmarks, full zero-process hibernation, and a FoundationDB-style cluster simulator onto G0 *before writing G1*. It also created irreconcilable physical contradictions (demanding two synchronous S3 root GETs per warm read while targeting 5 ms latency, and forbidding intra-batch composition while putting shared tenant quotas in one S3 root).

Building a reliable, economical cloud-native IVM database requires **proving the existential physics with bounded probes**, then shipping clean incremental vertical slices.

## Decisions

The mechanism contracts in this record remain in force when selected, with adoption restaged by ADRs 0012 and 0013; [ADR 0014](0014-incremental-delivery-and-earned-complexity.md) further makes early group commit conditional on measured need, with serialized CAS as the baseline. The table preserves earlier risk-reduction decisions. [ADR 0004](0004-arrangement-storage.md) subsequently selected pure SlateDB history with one pending descriptor per group; the hybrid and namespace-only staging below remain unselected alternatives. See [ADR 0003](0003-publication-and-metadata.md); native feasibility is separate from mandatory physical runtime evidence before G2 preview qualification. Reader leases and grace-window GC arrive with out-of-process readers at G4; arbitrary-cut logical MVCC arrives at G3b-I. G0 is split so its foundation track unlocks G1 while its durability-physics track runs in parallel and unlocks G2. Invariants are unchanged.

| Area | Earlier trap | Practical decision |
| --- | --- | --- |
| Read latency & GC | Two synchronous S3 root GETs on every read would be incompatible with the unmeasured `<5 ms` warm-read target; distributed wall-clock tombstones & VM pauses create subtle races | At G4, use a sweeper-observed monotonic GC grace window (`Δ_gc_grace >> Δ_read_lease`) + post-read monotonic deadline check (`monotonic_now() < lease_deadline`) with zero post-read object-store round trips; opt-in `strict-immediate-revocation` |
| Metadata root & profiles | Conflict-disjoint batching fails on shared quotas/`input_head`; per-interval intent CAS & heartbeats inflate S3 round trips; OpenRaft metadata alone does not remove S3 Standard data-write latency | Pre-allocated owner-generation namespaces (no hot-path intent CAS) as the historical optimization proposal; selected G2 retains pending-descriptor reservation (ADR 0003/0004); serialized one-operation CAS from G2, compositional group commit only on measured need under ADR 0014; G4 out-of-root heartbeats and advisory preferred-committer fallback; Object-Native (~150 ms–1.5 s object-store freshness; prior S3-derived target, not an Azure prediction), OpenRaft `<10 ms` strict-read and `≤100 ms` fast-WAL figures remain unmeasured hypotheses |
| Storage & MVCC | Co-locating domains in one SlateDB writer + per-interval clones / LSM attempt namespaces + unspecified overlay between checkpoints | Immutable delta segments + per-domain SlateDB working index + **explicit bounded in-memory delta overlay** `(Cp_ckpt, Cp]` (post-commit SlateDB apply, nearest-checkpoint historical lookup in `[S_hot, Cp]`, uniform PK index recovery) |
| Direct DML & poison records | Hidden two-store PK index atomicity; single derived view overflow wedged an entire domain or pinned shared history forever | Uniform checkpoint + input-log overlay for Direct-DML PK index; default per-view result publication head (explicit `publication_group` when joint atomicity is required) with quota-bounded quarantine pins |
| Hibernation | Full zero-process sleep constrained online low-latency/CDC profiles that cannot hibernate anyway | Stateless compute scales to zero on all profiles; full zero-process hibernation is an Object-Native capability for eligible workloads |
| Runtime selection | Mandatory upfront double-build of native AND Timely/Differential before G1 | Build and validate the lean acyclic scalar-epoch native kernel in G0.4 (with Rockstream-owned checked widened numeric accumulators); only prototype Timely/Differential if native hits a concrete predeclared wall |
| Gate sequencing & optimizer | Overloaded G3 with premature 9-term monetary cost advisor while `LEFT JOIN`/`DISTINCT` waited for G5; delete-safe `MIN`/`MAX` bloated G2 | Move `MIN`/`MAX` out of G2; split G3 into **G3a** (table-stakes SQL: `LEFT JOIN`, `DISTINCT`, semi/anti joins, `MIN`/`MAX` + live PG CDC with additive-DDL tolerance and subscriptions; Kafka independently selected) and **G3b-S/F/I/P** (separable sharing, factorization, independent consumers and measured pipelining); defer monetary cost advisor to G5 |
| Verification & review | Contradictory Quint vs. FizzBee tooling; pretending a simulator covers Tokio/SlateDB/S3; auto-merging unbridged `rock-meta`/`rock-state` internals | Standardize on **Quint** + `proptest` + independent PostgreSQL/batch oracle + pure state-machine replay + **real-process/real-backend crash tests**; keep core protocol/recovery (`rock-meta`, `rock-state`) at High risk with independent agent safety review and required evidence before integration, followed by human milestone review |
| G0 scope | 10 heavy work packages + 1,000-view benchmarks + full hibernation + joint harness before G1 | Cut G0 to **4 focused kill-switch deliverables (G0.1–G0.4)** in two tracks; the timebox bounds scope, not delivery. The foundation track unlocks G1, durability physics unlocks G2; move reader-lease probes to G4.0, sharing benchmarks to G3b, single-process hibernation to G2, fleet-wide drain and activation to G4, and heavy governance to actual need |

## Consequences

- G0 comprises two timeboxed tracks: foundation unlocks G1, and durability physics unlocks G2 in parallel with G1.
- Every architectural invariant (`INV-01`–`INV-10`) remains intact; none of these simplifications weakens exact SQL semantics, atomic publication, ownership fencing, or GC safety.
- Unproven claims remain unmeasured until the relevant G0/G4.0 and later gates produce real artifacts. If G2 qualification finds conditional writes unavailable or SlateDB index maintenance misses its profile budget, reject the provider/profile or change the layout before full-engine investment; consider OpenRaft only through the evidence gate.

## G0.3 bounded observation (draft)

The Quint model at source commit `f4424cffbc53d0a9513f5b6720b184d51b1ee541`
was checked through ten steps with recorded witnesses and negative
controls. The [captured run](../../evidence/g0-3/README.md) identifies the
model and tool versions and retains raw output and traces. This is bounded
model evidence, not a proof of the implementation or a G0.3 gate decision.
The model's documented abstractions, independent safety review, current
integration-candidate checks and human milestone review remain required; no
storage or runtime choice is changed by this observation.

The later G0.3 source commit `9bd35ec0b6cb280b96eea20cdb1eb2c70081224c`
adds an abstract staged-data and recovery-closure durability fact, receipt
object identities and staging protection that survives abandonment until close.
Its [recorded bounded run](../../evidence/g0-3/README.md#staged-durability-model-9bd35ec)
completed with the stated witnesses and controls. The model still abstracts the
object graph, namespace acquisition, data bytes and durable storage protocol;
this observation does not qualify an implementation or approve the G0.3 gate.

## G0.3 bounded model decision

**Verdict: pass for the bounded protocol-model scope.** The model merged in
[PR #44](https://github.com/trickle-labs/rockstream2/pull/44) has SHA-256
`4f052d1c73d18bce4331ab64c0706ac0bd7b0d8e50a81f12b252b1cc1c772650`;
its checker has SHA-256
`a7e585923d4861340f313efcb30ef898a741e0edf9ee1385cfe9ec775ec4e234`.
The [full campaign record](../../evidence/g0-3/README.md) preserves its
commands, environment, traces and earlier failed bounds. The checker passed
the three invariants through 16 steps, witnessed 64 observations and detected
58 deliberate negative controls; selected witnesses and controls use up to 19
steps. Independent agents audited the campaign and reviewed the model's stated
abstractions for this bounded decision. The actual merged revision
`8986733ef087fa6fda3fa51b21cab025d5924420` passed the
[fast integration check](https://github.com/trickle-labs/rockstream2/actions/runs/46236683098).

The model represents lost responses as delayed reconciliation, and GC as one
logical object and pin with abstract age and deletion state. It does not prove
real crash recovery, provider behavior, physical deletion or an unbounded
protocol. Some negative controls combine guard bypasses; their witnesses do not
isolate each guard. The model's [full limitations](../../models/g0/README.md)
and the historical observations above remain part of this decision. This is
not a storage-layout choice or qualification of the G0 milestone, G2, a
provider, or a release. Human review of the completed milestone remains
separate.

## Initial G0.1 observation (inconclusive)

The initial workspace, frozen W1-G fixture, independent batch and PostgreSQL
checks, negative controls, and seeded donor register are available for review.
The bounded observations and exact source identities are recorded in
[preliminary G0.1 evidence](../../evidence/g0-1/preliminary.md). They do not
approve the implementation or unlock G1. Successful checks on actual main
integration revisions are now recorded alongside a queue-inclusive timing
miss; G0.4 remains required, and the human reviews the completed milestone.
This observation does not change the decisions or invariants in this ADR.

The owner subsequently removed ordinary-PR timing-sample completion and timing
objective attainment from the G0.1 and G1 prerequisites. Successful local and
exact-integration CI checks, the independent oracle, negative controls and
independent review remain required. The existing queue-inclusive CI timing
objective remains an objective, with measurement and investigation continuing
as traffic permits; it is not claimed to have passed. This scope change does
not itself decide G0.1 or change the historical observations.

The [scoped G0.1 correctness decision](../../evidence/g0-1/scoped-correctness-decision.md)
records an independently reviewed scoped pass from the local and exact-main
fast checks, subject to applicable checks on its integration revision. The
queue-inclusive timing objective remains under observation and is not claimed
to have passed. This does not qualify the G0 milestone or a release.
