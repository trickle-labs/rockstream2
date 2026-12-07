# ADR 0004: pure SlateDB history for the initial bounded G2 profile

**Status:** Pure SlateDB history selected for the initial bounded G2 storage profile; the full G2 durable-preview profile remains unqualified. **Decision date:** 2026-12-07. **Owners:** storage and engine roles. G0.2 is restaged by [ADR 0015](0015-azure-first-object-storage.md).

## Decision

Keep one authoritative metadata root and explicit durable-history, recovery, fencing, and outcome-resolution contracts. For the initial bounded profile, select **pure SlateDB history**: SlateDB holds the arrangement history for one publication group, and the authoritative metadata root selects the visible parent and published cut. Snapshot keys include the scope and staging owner generation. Before writing snapshot bytes, the root records one pending descriptor for the next cut. After takeover, the new owner replays the accepted input and reuses that key only if its recomputed bytes match the recorded size and digest. This bounds unpublished staging to one key per publication group and avoids leaving a new orphan on each restart. A pending descriptor is never query-visible; only a successful expected-parent publication CAS advances visibility. The profile retains published interval-boundary cuts only. The bounded-retention test reads latest cut 32, pinned cut 24, and recent cuts 29–32, and rejects cut 28; unsupported cuts fail explicitly.

The frozen functional envelope is one process, one ingestion domain, one publication group, and one logical operation per root CAS, exercised over the complete W1-G history from empty through epochs 0–3 and cuts 0–4. The separate 32-update retention test remains a bounded-history check, not an added throughput workload. The selection does not claim a product rate, freshness target, group count, monthly cost, or full G2 public-path qualification. #448 integrates this layout into the public write, status, publication, and read paths; P2.5 retains the physical resource-containment gate.

Pure history is selected because it satisfies the revised correctness-first storage-profile criteria with fewer storage and recovery mechanisms than the hybrid, and the preserved comparison used fewer requests, request bytes, known retained bytes, and writable-idle requests. These are one-run observations, not billing evidence or proof of lower total cost. See the additive [#139 reassessment](../../evidence/g0-2/azure-revised-methodology-assessment-2026-12-07.md).

## Unselected hybrid alternative

The deferred alternative stores authoritative immutable input and interval-delta objects while maintaining a SlateDB working index with a bounded in-memory overlay. It requires post-publication index apply, checkpoint registration before overlay trimming, takeover-only clone or fresh-prefix recovery after dirty/chunked apply, and hard overlay-cap backpressure. The full conditional contract remains in the [storage specification](../design/consistency-and-storage.md#5-slatedb-history-and-the-unselected-hybrid-alternative). It is not part of the initial profile. Pure history is the starting implementation, not a permanent architectural constraint or a requirement to store every kind of state in SlateDB. Reconsider the hybrid or another complementary representation when a named workload exposes an unmet requirement or a bounded comparison demonstrates a material end-to-end benefit (incremental work, sharing, replay, history, recovery, latency, resource use, or total lifecycle cost), even if the current layout meets its minimum requirements.

## Storage evolution

Choose the simplest complete architecture that achieves the product objectives, considering lifetime implementation, verification, recovery and operating costs, not the number of components or the success of a small probe alone. A single coherent production architecture may use different physical representations for different access patterns. Rockstream owns exact logical cuts, atomic visibility, fencing, durable outcomes, protected retention and bounded recovery regardless of the library or representation used. Any changed layout must satisfy the applicable contracts and comparable workload evidence, including versioned recovery closure and a reviewed migration/rollback approach appropriate to the declared support envelope. Retire superseded production paths rather than keep them as insurance. Reuse existing P2.5/G3b and partner-workload evidence; this clarification does not reopen #139, add a gate, authorize another Azure campaign, or change the #448 implementation choice.

## Consequences and boundaries

- Keep one SlateDB instance per result publication group in the initial profile.
- Preserve exact-parent root transitions, generation fencing, durable accepted-operation outcomes, pinned reads, and bounded retention. Pure layout selection does not relax any of these invariants.
- Use one-source point-read concurrency and the existing SlateDB 0.18.1 checkpoint behavior. No custom checkpoint protocol, higher read concurrency, cache, experimental compaction, or mirroring is selected.
- Keep arbitrary-cut history at G3b-I, separate-process readers and reader leases at G4.0/G4, and Direct-DML PK-index recovery in P2.1.
- Do not use observed request-attempt minima as correctness criteria. The case-specific grant floors remain preflight admission checks; enforced request, byte, response, copy, and deadline ceilings remain binding.
- Treat the selected profile as a storage decision only. Public API integration and hard physical process-resource containment remain required before any G2 durable-preview claim.

## Gate

**G0.2** checks a bounded pinned-SlateDB read/write/restart path on Silo and Azure. The #139 selection fixes the initial bounded storage layout for #448. The full G2 gate still requires the public durable path and P2.5 resource evidence. Direct-DML PK-index recovery is in P2.1; arbitrary-cut and live-reader deletion evidence belongs to G3b-I and G4.0 respectively.

## G2 evidence status (2026-12-07)

The revised [#139 reassessment](../../evidence/g0-2/azure-revised-methodology-assessment-2026-12-07.md) selects pure history for the narrow storage profile while preserving original run labels, including the crash attempt-minimum inconclusive classifications, the capacity failed/inconclusive classification, and c19's permanently unknown commit outcome. The separate accepted-then-dropped control remains a pass. The pure Azure crash receipt covers post-publication recovery; the empty baseline and staged-but-unreferenced negative controls are offline, and no Azure pure-path owner-generation fence or pre-CAS SIGKILL receipt is claimed. The campaign estimate is USD $19.60; actual billing was not queried.

This is a storage-layout decision, not a full G2 preview decision. The public write/status/read path, public-path ambiguity reconciliation, hard process-memory and shared/dependency-allocation bounds, CPU and temporary-disk limits, overload/cancellation behavior, and recovery within those limits remain material work for #448/P2.5. No numeric throughput, freshness, group-count, or monthly-cost target is qualified.
