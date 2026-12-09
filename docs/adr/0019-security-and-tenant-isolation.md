# ADR 0019: security, authorization and tenant isolation

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09; no new policy language, mechanism or support claim. **Owners:** API, runtime, storage and operations roles. [#505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context and decision

Sharing, caching, resumable delivery and disposable compute cross trust boundaries. Start with authenticated tenant/database identities and object grants; separate admin privileges from queries, and disable cross-tenant sharing. A token, ticket, cursor or query predicate is not authorization; sharing identity includes tenant/security context. Keep workload credentials separate from durable ownership fencing. Anonymous access is local development only.

Fine-grained row policies and cross-tenant sharing require separate qualification; use isolated authorized objects/deployments in the meantime. Strict immediate revocation is the staged G4 opt-in in [ADR 0003](0003-publication-and-metadata.md), not a property of a cached read.

## Alternatives and consequences

Reject filter-as-grant and credential-as-publication-authority. General policy engines and cross-tenant sharing enlarge invalidation, inference and recovery risks. The narrower initial scope can duplicate computation; strict revocation costs a remote validation. Reconsider only for a named workload with threat analysis and independent isolation, invalidation, resource and recovery evidence.

## Contract and evidence

The [security specification](../design/runtime-and-operations.md#7-security-and-isolation) owns authentication, TLS/mTLS, encryption, audit, secrets, egress and production requirements; the [delivery specification](../design/runtime-and-operations.md#delivery-subscriptions-and-optional-keyed-routing) owns binding and revocation details. [#498](https://github.com/trickle-labs/rockstream2/issues/498)/[PR #501](https://github.com/trickle-labs/rockstream2/pull/501) cover a scoped pgwire identity increment. Existing G2/G3a, selected G4 and G6 security evidence remains required.
