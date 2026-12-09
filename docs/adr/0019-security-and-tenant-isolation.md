# ADR 0019: security, authorization and tenant isolation

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09. No new authentication mechanism, policy language, support claim or gate. **Owners:** product/API, runtime, storage and operations roles. [Tracking issue #505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context

Shared computations, caches, replayable tokens, subscriptions and disposable workers can accidentally couple otherwise isolated users. Credentials, Kubernetes identity and a query predicate do not establish authorization to data or authority to publish.

## Decision

Begin with authenticated sessions, explicit catalog ownership, tenant/database roles and object grants; keep administrative/control privileges separate from ordinary queries. Anonymous access is explicitly local development only. Bind authorization to the actual authenticated principal, scope, catalog/schema and relevant policy generation; check access before selection and on applicable use/resume/policy changes. Signed or opaque tokens, tickets, cursors and filters are not grants. A key-filtered subscription may not disclose an unauthorized relation, another binding's payload, or unauthorized progress.

Use tenant/security context and full canonical descriptor equality in shared state and cache identities. Disable cross-tenant sharing initially. Row-level security and arbitrary policy predicates remain later separately qualified capabilities; use separate authorized objects or deployments when finer isolation is required. Authorization changes require reauthorization and invalidation/rebuild of incompatible identities. Preserve the staged revocation contract: immediate synchronous post-read revalidation is the G4 opt-in mode in [ADR 0003](0003-publication-and-metadata.md); a cached read must not silently claim immediate revocation.

Separate workload identity from durable generation fencing. Production requires the existing TLS/mTLS, encryption, least-privilege object/metadata access, key rotation, audit and provenance obligations. Use secret references and redaction; restrict unapproved SQL providers/functions and connector destinations/egress. Bound resource-abuse paths and fail closed on unsupported scope or corrupt/incompatible state. Audit actor, operation, scope and outcome without credentials or raw row data. Access revocation is distinct from physical reclamation ([ADR 0020](0020-recovery-compatibility-and-lifecycle.md)).

The [security and isolation specification](../design/runtime-and-operations.md#7-security-and-isolation), [delivery contract](../design/runtime-and-operations.md#delivery-subscriptions-and-optional-keyed-routing) and [SQL/API specification](../reference/sql-and-apis.md) own precise semantics. Kubernetes supervises processes but is not the database correctness authority ([ADR 0016](0016-kubernetes-production-deployment.md)).

## Alternatives and consequences

Do not infer access from a filter, shared relation membership, possession of an opaque handle or an authenticated worker alone. General row-policy engines and cross-tenant sharing would enlarge descriptor, invalidation, inference and recovery obligations before a qualified consumer requires them. The narrower initial object-grant scope can require more isolated objects and less sharing. Strict revocation has an explicit latency trade-off; never trade it silently for cache hits. Reconsider additional policy/sharing modes only with a named workload, threat analysis and independent isolation, invalidation, resource and recovery evidence.

## Evidence

G2 retains authenticated-session, authorization and isolation evidence for the actual public path; [#498](https://github.com/trickle-labs/rockstream2/issues/498) and [PR #501](https://github.com/trickle-labs/rockstream2/pull/501) cover a scoped pgwire identity-binding increment, not full security qualification. G3a and selected delivery/connector capabilities preserve authorization on snapshot, replay and live delivery. G4 qualifies the applicable lease/revocation and distributed boundaries; G6-S/G6-D require their actual security and operational envelope. Use existing qualification cases; no new gate or claim of supported row policies.
