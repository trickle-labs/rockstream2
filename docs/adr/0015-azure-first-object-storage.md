# ADR 0015: Silo development and bounded Azure integration

**Status:** Updated by owner direction for G0, 2026-11-30. This restages the G0.2 scope in earlier ADRs; it does not qualify a production provider or choose a storage layout. [ADR 0016](0016-kubernetes-production-deployment.md) clarifies that this is scoped test evidence only, not a preferred production vendor, and does not reopen or waive the historical G0.2 obligations.

## Decision

Use [Silo](https://github.com/pgsty/silo) as the default object store for local development and routine tests. Exercise the actual pinned SlateDB dependency against Silo. Keep the local service and its data disposable, and document the command and pinned version needed to reproduce the tests.

G0.2 also requires a small, bounded integration test against a dedicated Azure Blob Storage test account. Using the pinned SlateDB build and Azure adapter, write and read known data, stop the process, reopen it in a new process, and verify the data after restart. Record the exact dependency versions, region, storage profile, commands and outcomes. A failure or an unavailable Azure run is a failure or inconclusive result, not a pass.

The current smoke uses one fixed key/value, a 120-second timeout per phase and a 1,000-object cleanup limit. These limits do not cap underlying provider requests or billed cost.

This test establishes only the behavior it actually exercises. Silo does not establish Azure latency, durability, concurrency semantics or cost. The bounded Azure test does not qualify conditional-write conformance, lost-response recovery, all crash points, economic limits, zone-loss durability, or a production storage layout. Measure and qualify the relevant behavior and select the single storage layout as part of G2, before claiming the affected durable preview capability. The full comparative workload and cloud measurements formerly assigned to G0.2 are not prerequisites for completing G0.

## Test scope and cleanup

Use only the owner's dedicated test resources and a unique run-specific container or prefix. The owner has authorized creating new test resources in the Sesam R&D subscription; existing resources outside the designated test scope must not be changed or deleted. Never delete or modify another account, group, container, prefix, or unrelated data. Do not request broader credentials. Keep credentials out of code, arguments, logs, receipts and chat.

Keep the integration workload small with fixed test data and bounded process time. Record the test scope and cleanup action, then remove only resources or objects created for the run and check the result. Use straightforward scoped cleanup; independently scheduled watchdogs, cost-query polling and a separate cleanup rehearsal are not G0.2 prerequisites. If a run is interrupted or cleanup fails, retain the evidence, report what may remain, and arrange follow-up cleanup. Soft deletion, immutability, delayed billing, or an interrupted machine can leave resources or charges behind; elapsed time does not bound provider requests or cost, and deletion time is not guaranteed. Stop before the estimated campaign cost reaches the previously authorized USD 25 limit; this is not a hard billing ceiling.

## Prior evidence and later qualification

Preserve the existing local, Azure configuration, pricing, failed and inconclusive observations in [G0.2 evidence](../../evidence/g0-2/README.md). The earlier run-specific empty-container exception and elaborate watchdog experiments were authorized under the previous plan; they do not constitute a passing integration test. This decision does not require further use of those mechanisms or authorize changing resources outside the designated dedicated test scope.

Before the relevant G2 durable preview or production claim, establish the actual provider's required conditional writes and read-after-write behavior, ambiguous-outcome handling, exact recovery, bounded resources and applicable costs. Compare storage options only to the extent needed for an informed single-layout decision. Preserve failures, and qualify other providers separately when needed.
