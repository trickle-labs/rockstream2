# ADR 0018: bounded resource ownership, admission and failure containment

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09; no new mechanism or qualification. **Owners:** runtime, storage and verification roles. [#505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context and decision

Logical row counts do not bound actual retained Arrow backing, dependency allocations, temporary work or recovery headroom. Choose bounded dynamic allocation, explicit admission and ordinary Rust ownership. Charge actual live capacity conservatively, reserve before growth, and preserve control/recovery capacity; affected-key preparation must fail without partial epoch mutation. Use the existing view/group quarantine and durable replay boundaries.

A qualified process limit contains infallible allocation/abort failures; it is not a typed OOM handler. Recover accepted work through the same fences and outcomes, with bounded recovery and explicit unavailability on recurring pressure. Never substitute process death for ordinary view quarantine.

## Alternatives and consequences

Reject logical-only accounting, unqualified typed-OOM promises and mandatory startup-only allocation or generic allocator frameworks. Conservative charging trades some usable capacity for simpler trustworthy attribution. Reconsider a shared reservation framework, spill, replacement dependency or narrower isolation only for a demonstrated resource/safety gap or measured benefit with equivalent guarantees.

## Contract and evidence

The binding details are in [runtime resource policy](../design/runtime-and-operations.md#2-memory-state-and-backpressure) and [RockStyle](../../ROCK_STYLE.md#2-bounded-work-and-predictable-performance). G0.4 establishes bounded native feasibility, not physical containment; P2.2/P2.5 and applicable G6 profiles retain the actual resource/failure qualification ([ADR 0013](0013-minimum-mechanisms-and-independent-qualification.md), [#483](https://github.com/trickle-labs/rockstream2/issues/483)). Local increments #486/#500 do not complete P2.5. Reuse existing tests, fixed-delta work and process-failure evidence.
