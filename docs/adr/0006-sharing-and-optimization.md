# ADR 0006: independently qualified sharing, isolation, and eligible F-IVM

**Status:** Proposed; capability dependencies refined by [ADR 0013](0013-minimum-mechanisms-and-independent-qualification.md). **Date:** 2026-11-27. **Owners:** optimizer, storage, and runtime roles.

## Decision

Maintain a canonical workload graph with reusable subexpressions and arrangements behind the SQL-first product. After a digest lookup, compare full canonical descriptors (normalized expression, schema, key/equality/collation version, numeric profile, source lineage, tenant/security context). Physical layout variants remain distinct from logical equivalence. Cross-tenant sharing is disabled initially.

### Same-cadence sharing first (G3b-S)

Qualify canonical arrangement reuse within one explicitly selected publication group and maintenance cadence. Preserve exact descriptors, security eligibility, bounded shared-state accounting, durable lifecycle and recovery. Views in the group share atomic publication and quarantine; do not imply independent schedules or failure isolation. Never silently merge existing independent groups to enable sharing. Initial unsharing can use qualified create/backfill/replace at a published boundary; it need not implement a universal online isolation protocol.

### Retention-aware admission and reversible isolation (G3b-I)

Sharing is a placement choice made *after* semantic and security eligibility—never an automatic mandate, and never gated on an error-prone speculative dollar-cost model:
- **Independent consumer schedules:** G3b-I logical MVCC lets fast and slow consumers read different retained cuts without merging their publication groups; G3b-S does not make this promise.
- **Deterministic rule-based admission (G3b-I):** Share an arrangement when semantic/security descriptors match and the new consumer's retention window and freshness cadence fit within the shared arrangement's configured retention/memory budget; otherwise isolate or reject with explicit diagnostics in `EXPLAIN INCREMENTAL`. Defer a multi-term monetary cost-model advisor to G5 once real production telemetry exists.
- **Safe consumer isolation (G3b-I):** Support explicit or rule-based isolation from a shared arrangement using a pinned snapshot, protected replay, exact-cut equality verification, and atomic consumer-binding cutover comparing the live consumer head/cursor and fencing old-plan attempts. Reserve peak coexistence capacity before starting, and retain required old-history references until every promised historical cut and rollback obligation is safely covered. Budget exhaustion never silently discards promised history.

### First-order baseline and eligible factorization

First-order IVM is the semantic and performance baseline. In **G3b-F**, qualify a bounded family of **eligible partial aggregation and factorization (F-IVM)** rules backed by explicit machine-readable strategy contracts (semantic side conditions, uniqueness/nullability/multiplicity proofs, fallback plan, and independent positive/negative tests). A fixed, explicitly selected eligible rule may qualify without G3b-S sharing, G3b-I independent scheduling/isolation, or a global cost planner. It still needs exact NULL/empty/retraction/numeric behavior, durable recovery, resource/skew bounds and measured lifetime benefit against first-order and independent batch baselines. Statistics rank semantically valid plans but never establish semantic preconditions such as uniqueness. Broader higher-order derivatives, automated monetary cost-model advisory, and online adaptive replanning advance independently in **G5** with hysteresis, cooldown, and changeover budgets.

Depth-one pipelining is the independent **G3b-P** optimization in [ADR 0005](0005-runtime-selection.md). It is not a prerequisite for sharing or factorization.

### Constraint-aware IVM

**Proposed post-G2 direction (P2.12), 2026-12-14.** Use enforced, trusted-source certified or algebraically proven facts only when they establish the exact required side condition (including NULLs, equality/collation, multiplicity, match existence and errors). Statistics, declarations and physical indexes alone are not proof. Bind facts to applicable relation, schema/plan/constraint generation, lineage and cut coverage. Proof MUST cover every logical state and probe on which the rule relies, including pre/post and intermediate cuts when used; uniqueness at two published endpoints does not establish it between them.

When a fact changes or is lost (drop, schema/lineage change, restore, failed certification), do not merely replan against potentially incomplete operator state. Before affected execution uses the weaker facts, verify compatible state reuse or rebuild/replay to complete replacement state at a protected cut and atomically switch using the existing fenced lifecycle; otherwise stop/quarantine. Preserve the old generation and facts for protected cuts, or apply the existing explicit error/expiry contract. Test same-cut results **and the next update**, including the first duplicate-bearing update after dropping a key, against independent SQL and first-order execution across restart.

Use existing qualified facts without waiting for [P2.12](../planning/implementation-plan.md#unique-constraints). A new optimization must earn measured benefit; enforcement of integrity need only meet its declared correctness/resource/service envelope. No new inference or state framework is selected.

### Autonomous workload optimization

**Proposed direction for P5.6, 2026-12-12.** [FR-28](../planning/requirements.md#long-term-application-and-workload-requirements) asks whether one workload can meet freshness, latency and spend objectives together. Extend the [existing advisor](../design/semantics-and-compiler.md#g5-multi-term-monetary-cost-advisor-and-online-adaptive-replacement) in stages. A fixed plan remains available. Neither G3b nor the [three optimization tracks](../planning/implementation-plan.md#workload-optimization-tracks) requires an always-running controller. This proposal grants no new authority.

1. **Observe.** Collect bounded windows of update density, read frequency, skew, fanout, queue age, retained bytes, misses, object traffic and recovery work by authorized workload. Record coverage, age, price version and uncertainty. Missing or stale inputs suppress automatic action. Do not wake a dormant database to gather samples.
2. **Generate and filter.** Always include keeping the current plan. Bound candidate count, planning time, memory and I/O. Consider only qualified combinations of sharing, indexing, materialization, refresh strategy, cadence and placement within explicit policy. Check semantics, lineage, security, consistency, fault isolation, retention, peak capacity and service obligations before costing. Statistics cannot prove eligibility. If none fits, expose the binding constraint, protect accepted work and decline unsustainable new commitments.
3. **Rank the whole workload.** At a common horizon compare each eligible candidate's recurring bill with the incumbent, counting shared work once. Subtract incremental build, verification, overlap, expected recovery, rollback and retirement costs from gross savings. Respect a declared spending ceiling over its billing period, including costs already incurred and reserved. When a price or upper bound is unavailable, report an estimate and decline automatic action under a hard cap. Check peak reserves separately. Require the conservative lower bound on net savings to exceed the configured minimum across consecutive windows. Emit the alternatives, assumptions, reasons for rejection and expected break-even time. Advice alone cannot reserve resources or mutate the catalog.
4. **Trial and switch.** Start with an opt-in workload and one bounded change at a time. Recheck policy and catalog versions, source coverage, ownership and live heads. Reserve coexistence and rollback resources before building. Verify the replacement at a common protected cut, including state for the next update. Revalidate the predicates at the existing atomic cutover. A stale proposal cannot publish. Recover an ambiguous operation by its durable identity. Keep old state and replay coverage for the rollback window.
5. **Observe the result.** Compare measured cost and service against the prediction and the frozen regression limits. Enforce cooldown, hysteresis and a change budget. On regression, stop new actions and use the fenced replacement path to return to a verified plan at a current cut. Never rewind accepted input. An operator can disable automation without disabling maintenance. Unknown correctness follows incident handling even during rollback.

For example, saving three cost units per hour for six hours with twelve units of transition cost leaves six units. If conservative savings are only two per hour, net benefit is zero and no switch is justified. A per-view optimizer could also recommend dropping an index still needed by another consumer. Keep fixed rules and read-only advice until the [held-out trials](../planning/qualification.md#measuring-the-optimization-tracks) demonstrate stable workload-wide benefit and safe recovery. Reconsider automation when the demand distribution or price schedule changes.

## Alternatives and consequences

- **Per-view isolated circuits:** Simpler ownership, but duplicates state and compute across overlapping read models (W2).
- **Mandatory global sharing:** Couples slow/long-retention consumers to fast ones and bloats shared history; bounded admission plus reversible isolation avoids this trap.
- **Premature 9-term monetary cost advisor in G3:** Rejected; future update distributions, skew, and failure rates are unknown at `CREATE MATERIALIZED VIEW` time. Simple deterministic rules + explicit `EXPLAIN INCREMENTAL` state/fanout visibility + manual/rule-based isolation deliver the value cleanly in G3b.
- **Deferring heavy 1,000-view benchmarks from G0 to G3b:** Keeps G0 focused on existential storage/metadata physics instead of premature sharing benchmarks before the shared graph even exists.

## Evidence

G3b-S qualifies shared versus isolated placement at 100 and 1,000 overlapping views (W2) under the same publication/cadence guarantees, including build, history, recovery and idle cost. G3b-I adds heterogeneous W2/W14, independent consumer schedules and isolation under concurrent progress/GC. G3b-F qualifies each eligible factorization family against first-order and independent batch oracles. Evidence records the selected capabilities and their combined path; passing one never promotes the others. [Semantics and compiler](../design/semantics-and-compiler.md) defines the optimizer and eligibility contracts.
