# ADR 0021: enforce architectural dependency and authority boundaries

**Status:** Proposed consolidation of existing contracts and safeguards for independent review, 2026-12-09; no new crate, checker or execution path. **Owners:** compiler, engine, storage and verification roles. [#505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context and decision

Semantic verification loses independence if pure logic depends on execution/storage or production imports its oracle. Keep a canonical typed semantic contract, enforce dependency direction and independent test-only oracles, and expose only the owning checked transitions for durable admission, publication, fencing, protection, recovery and retirement. Transports, optimizers and storage may propose/prepare work, not establish alternate authority.

## Alternatives and consequences

Reject engine-to-SQL dependencies merely for tests, production oracle imports, separate publication/acknowledgement paths and speculative crate/trait hierarchies. Natural boundaries, compiler visibility and existing graph checks impose small review costs while preventing bypasses. Add focused enforcement only for demonstrated gaps; do not make a fixed module or API shape a contract.

## Contract and evidence

Binding boundaries: [DESIGN.md](../../DESIGN.md#11-implementation-boundaries), [RockStyle](../../ROCK_STYLE.md#3-simplicity-and-dependencies), [development policy](../../DEVELOPMENT.md#7-complexity-and-architectural-integrity). [#491](https://github.com/trickle-labs/rockstream2/issues/491)/[PR #492](https://github.com/trickle-labs/rockstream2/pull/492) enforce resolved normal/build edges, preserve dev-only verification and test preparation/commit privacy. The package denylist is not proof of absence of I/O; intra-crate transition I/O separation remains a known enforcement gap, and graph/visibility checks do not prove protocol safety. Reconsider a targeted compiler-aware negative control only for concrete violation risk.
