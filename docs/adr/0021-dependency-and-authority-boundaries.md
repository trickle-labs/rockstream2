# ADR 0021: enforce architectural dependency and authority boundaries

**Status:** Proposed consolidation of existing contracts and integrated safeguards for independent review, 2026-12-09. No new crate, checker framework or production path. **Owners:** compiler, engine, storage and verification roles. [Tracking issue #505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context

A pure semantic kernel that depends on an executor or storage adapter is harder to verify independently. An operator, transport or storage backend able to publish outside the checked metadata transition can bypass the system's safety contracts. A test-only oracle entering the production dependency graph risks self-confirming verification and unnecessary dependencies.

## Decision

Keep one canonical typed semantic contract and one correctness-critical authority path. Core/algebra and the engine's applicable pure semantic logic do not depend on runtime/server/storage/connector infrastructure; SQL binding and executable lowering consume the owned semantic contracts without an engine-to-SQL dependency. Reuse upstream components behind natural narrow boundaries only where the applicable semantics, resource behavior and verification qualify. Independent oracles and experimental reference implementations are not production dependencies.

SQL lowering, optimization, execution and placement may propose work, but only the owning checked transitions establish durable admission, publication, fencing, pin/protection, recovery and retirement. Storage stages/verifies data, not a second publication authority; public transports use the same binder, authorization, admission and snapshot/publication boundaries. Keep preparation/commit internals inaccessible to external callers; dependency direction, types, visibility and negative controls enforce critical boundaries. These are responsibilities, not a mandated generic trait, fixed crate count or seven-function API.

Create modules/crates only for actual consumers; use the dependency direction in [DESIGN.md](../../DESIGN.md#11-implementation-boundaries), [RockStyle](../../ROCK_STYLE.md#3-simplicity-and-dependencies) and [development policy](../../DEVELOPMENT.md#7-complexity-and-architectural-integrity). Keep reviewed exceptions scoped and documented. No separate architecture-test framework or speculative extension boundary is required.

## Alternatives and consequences

Allowing a production dependency on an oracle or SQL adapter to ease tests, or letting transports/physical strategies own separate acknowledgement/publication paths, reduces immediate wiring but creates hidden coupling and bypass risk. A fixed elaborate crate/trait hierarchy would front-load cost without proving the contract. Prefer natural boundaries, compiler visibility and the existing executable dependency checks; add focused enforcement only for demonstrated gaps.

## Evidence and reconsideration

[Issue #491](https://github.com/trickle-labs/rockstream2/issues/491) and merged [PR #492](https://github.com/trickle-labs/rockstream2/pull/492) enforce resolved normal/build dependency edges separately from all-kinds workspace checks, distinguish dev-only oracles, and check external inability to use admission preparation/commit internals. The current package denylist is not proof of absence of I/O, and visibility/graph checks are not protocol-safety proofs. Intra-crate transition I/O separation remains a known enforcement boundary; evaluate a focused negative control/compiler-aware rule only when concrete violation risk warrants it. Preserve independent semantic and protocol tests plus existing risk-specific checks. No new gate or self-certification.
