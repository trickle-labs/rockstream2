# ADR 0018: bounded resource ownership, admission and failure containment

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09; no new mechanism or qualification. **Owners:** runtime, storage and verification roles. [#505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context and decision

Logical row counts do not bound actual retained Arrow backing, dependency allocations, temporary work or recovery headroom. Choose bounded dynamic allocation, explicit admission and ordinary Rust ownership. Charge actual live capacity conservatively, reserve before growth, and preserve control/recovery capacity; affected-key preparation must fail without partial epoch mutation. Use the existing view/group quarantine and durable replay boundaries.

A qualified process limit contains infallible allocation/abort failures; it is not a typed OOM handler. Recover accepted work through the same fences and outcomes, with bounded recovery and explicit unavailability on recurring pressure. Never substitute process death for ordinary view quarantine.

## Alternatives and consequences

Reject logical-only accounting, unqualified typed-OOM promises and mandatory startup-only allocation or generic allocator frameworks. Conservative charging trades some usable capacity for simpler trustworthy attribution. Reconsider a shared reservation framework, spill, replacement dependency or narrower isolation only for a demonstrated resource/safety gap or measured benefit with equivalent guarantees.

## Contract and evidence

The binding details are in [runtime resource policy](../design/runtime-and-operations.md#2-memory-state-and-backpressure) and [RockStyle](../../ROCK_STYLE.md#2-bounded-work-and-predictable-performance). G0.4 establishes bounded native feasibility, not physical containment; P2.2/P2.5 and applicable G6 profiles retain the actual resource/failure qualification ([ADR 0013](0013-minimum-mechanisms-and-independent-qualification.md), [#483](https://github.com/trickle-labs/rockstream2/issues/483)). Local increments #486/#500 do not complete P2.5. Reuse existing tests, fixed-delta work and process-failure evidence.

### P2.5 physical-accounting source assessment (2026-12-14)

This source-only reassessment adds no mechanism, changes no acceptance criterion, and closes neither R1 nor R4. The latest independent assessments and the full failure history are recorded in [#483](https://github.com/trickle-labs/rockstream2/issues/483#issuecomment-7688249934).

The #567 `g2-memory-ledger` is test support installed as a dedicated test binary's global allocator. It records caller-labeled Rust allocation requests while delegating storage to `System`; its own contract excludes allocator overhead and fragmentation, native allocations, mappings, and process/cgroup residency. A reallocation's old/new physical overlap is not recorded, and category high-water marks are not a coincident vector at a physical peak. These labels and totals are useful diagnostics, not enforceable physical partitions.

The public CLI and server run the runtime, authorization/pgwire and selected storage backend in one process. Connection, operation, input, engine, snapshot and SlateDB settings bound useful work, but they do not reserve disjoint physical pages. In particular, one process cgroup limit `M` only bounds aggregate cgroup usage. Subtracting logical caps from `M` does not establish a residual because those caps do not reserve physical memory. Calling all of `M` the residual overlaps every category. The existing `RLIMIT_AS` reserve is virtual-address headroom; it is not a separate physical recovery reserve. The CA bundle copied into the image by #575 adds a fixed runtime asset for the Azure profile, but its file size does not establish loaded verifier memory.

Conservative accounting could avoid tracking every pointer's physical owner only if the implementation first creates enforceable, non-overlapping backing domains. A candidate would need a hard backing limit for each required category, a separate hard bound for all uncategorized allocator/native/mapped/dependency and OS overhead, and a rule that shared aliases stay charged once to one domain through their final release. Ownership transfer must not release the old charge before the last alias ends; old and replacement allocations must both count during reallocation or staging overlap. Its complete worst-case inequality would be `sum(B_i) + B_residual + 128 MiB <= M`, where every `B_i` and `B_residual` is an enforced physical maximum, and the 128 MiB recovery reserve remains separate. Logical caps, unrelated sampled peaks, and an aggregate cgroup limit do not meet that definition.

No such partition or isolated recovery boundary exists in the current single-process source. A custom global allocator or arenas would need to cover all runtime and dependency allocations, make backing and transfer rules enforceable, and bound bypassing native allocations, mappings, allocator metadata, stacks, page tables and kernel charges in the residual. A process/cgroup split could supply another boundary only after its shared-backing rules, public CLI/auth/pgwire composition and recovery supervisor were designed and qualified; the current G2 profile does not contain that boundary. Neither option is selected by this reassessment.

**Disposition:** no source-supported method currently yields frozen, non-overlapping physical category limits and a separately bounded residual for the actual configured executable. Keep R1 partial, R4 unmet, the existing 128 MiB reserve, all resource caps/assertions and historical failures unchanged. Do not rerun consumed experiments or infer qualification from the local deployment smoke. A future implementation proposal must first identify the physical isolation mechanism and show every allocation path is either in one bounded domain or in the independently bounded residual; only then can a new exact-public-executable qualification method be considered under separate bounded authorization.
