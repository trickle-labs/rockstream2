# ADR 0018: bounded resource ownership, admission and failure containment

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09. No new mechanism, gate or resource qualification. **Owners:** runtime, storage and verification roles. [Tracking issue #505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context

Logical row counts alone do not bound process memory or work: Arrow aliases retain backing buffers, collections can grow and copy, dependencies may allocate infallibly, and fanout, I/O, retained history and cancellation can outlive a request. A resource error must not partially mutate an epoch, advance publication, forget accepted input or consume the capacity needed to recover.

## Decision

Use bounded dynamic allocation and explicit admission with ordinary Rust ownership as the baseline. Every operator/strategy declares the applicable resource unit, limit, owner, reservation/release boundary, observable exhaustion action and verification. Include actual retained backing capacity, aliases, resident and temporary state, dependency allocations, staging, queues/in-flight work, output/fanout, I/O, spill and process headroom. Reserve before growth; conservative per-owner charging is allowed if all live aliases remain covered. Do not trust caller-supplied logical Arrow byte counts as physical bounds.

Prefer affected-key preparation, checked arithmetic and fallible allocation where available; commit only after preparation succeeds or under a bounded proven rollback contract. Keep fixed-delta work local to affected state; separately account for inherently broader reads, builds, independent verification and recovery. Maintain bounded control/recovery capacity; new admission backpressures or rejects before it jeopardizes already accepted work. Enforce existing per-view/group quarantine and protection obligations under [ADR 0007](0007-product-guarantees.md).

A qualified process-level limit is a **containment boundary**, not a typed allocator error handler. Infallible allocation or process death fails closed, preserves durable outcomes and recovers through the existing fences/replay. Bound recovery episodes and surface unavailable/repair state on recurring pressure; never silently skip accepted work or use process death as a substitute for ordinary view-level quarantine. A read at an already available cut must not need an idle writer queue interval; budget serving separately and preserve authoritative selection/pins.

The [runtime resource specification](../design/runtime-and-operations.md#2-memory-state-and-backpressure) and [ROCK_STYLE.md](../../ROCK_STYLE.md) own detailed bounds and rules. This ADR preserves the mechanism staging in [ADR 0005](0005-runtime-selection.md) and [ADR 0013](0013-minimum-mechanisms-and-independent-qualification.md).

## Alternatives and consequences

Startup-only allocation and a general custom allocator/reservation framework are not mandatory. They add broad complexity before the actual retained/temporary/dependency costs are known. A logical-only limit or unqualified promise of typed OOM is insufficient. Conservative charging can reduce usable capacity; admit a smaller correct envelope rather than hide bytes or work. Add shared reservation machinery, spill, a replacement dependency or a narrower isolation mechanism only when a named workload exposes a measured bound or safety gap and the alternative satisfies the same guarantees.

## Evidence and reconsideration

G0.4 is bounded native feasibility, not physical containment. G1 establishes its admitted semantic/resource contract; P2.2/P2.5 retain physical allocation, headroom, cancellation, overload and recovery qualification before G2 preview, and each selected G6 profile repeats applicable evidence. [#483](https://github.com/trickle-labs/rockstream2/issues/483) tracks local durable resource/recovery work. [PR #486](https://github.com/trickle-labs/rockstream2/pull/486) and [PR #500](https://github.com/trickle-labs/rockstream2/pull/500) are scoped increments, not P2.5 completion. Use the existing work IDs, negative controls, fixed-delta benchmark and process-failure evidence in the [qualification plan](../planning/qualification.md) and [verification ledger](../../VERIFICATION.md). A passing logical test or one OS measurement cannot promote a physical envelope.
