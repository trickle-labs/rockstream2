# ADR 0018: bounded resource ownership, admission and failure containment

**Status:** Accepted for the initial single-process G2 profile, 2026-12-15. **Owners:** runtime, storage and verification roles. [#505](https://github.com/trickle-labs/rockstream2/issues/505), [#483](https://github.com/trickle-labs/rockstream2/issues/483).

## Context and decision

Logical row counts do not bound retained Arrow backing, temporary work or dependency allocations. Keep explicit logical byte/work limits for Rockstream-owned inputs, state, queues and outputs; reserve before growth where fallible APIs exist; and preserve ordinary overload, cancellation, control-progress and view/group quarantine behavior. Use ordinary Rust ownership and the existing durable replay boundaries.

For the initial single-process G2 profile, enforce one aggregate Linux cgroup v2 `memory.max` on the Rockstream container. It is the hard process-memory containment boundary. Physical attribution by allocation category (shared, temporary, retained and dependency) remains diagnostic and is not a separate acceptance requirement. The cgroup limit does not replace logical admission limits or guarantee a typed allocation error.

If allocator or dependency pressure reaches the cgroup limit, the process may be OOM-killed. Treat that as process loss: do not acknowledge an unreturned durable write, confirm predecessor termination before replacement, acquire a fresh fence, reconcile the durable outcome and replay accepted input exactly. Recurring pressure fails closed into unavailable/repair handling; process death does not replace ordinary per-view quarantine.

The 128 MiB recovery requirement applies to a fresh recovery container: `memory.max - memory.peak >= 128 MiB` over the verified recovery workload. It is recovery-mode headroom, not a concurrently isolated process pool, node reserve or host-memory guarantee.

## Alternatives and consequences

Reject logical-only process containment, unqualified typed-OOM promises, mandatory startup-only allocation, per-category physical partitions and generic allocator or coordination frameworks. An aggregate cgroup cap is simpler to enforce and includes dependency and shared-process memory; category measurements still help diagnose the cause. Keep the existing cancellation, overload and durable-recovery contracts. Add a custom allocator, replacement dependency or finer physical isolation only if a demonstrated profile requirement cannot be met by this boundary.

## Contract and evidence

The binding details are in [runtime resource policy](../design/runtime-and-operations.md#2-memory-state-and-backpressure), [qualification](../planning/qualification.md#g0-feasibility-decisions) and [RockStyle](../../ROCK_STYLE.md#2-bounded-work-and-predictable-performance). G0.4 establishes bounded native feasibility, not physical containment. P2.5 must verify the actual cgroup cap, ordinary overload/cancellation, an observed process-termination path, exact durable recovery and the fresh-recovery headroom above; category attribution is diagnostic. This scoped decision does not close R1/R4, qualify Azure or Kubernetes, establish a host reserve, or complete G2. Preserve prior #483 failures and evidence.
