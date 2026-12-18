---
name: to-spec
description: Synthesize established decisions into a reviewable Rockstream specification when explicitly requested.
---

# To Spec

Read [AGENTS.md](../../../AGENTS.md) and the required policies before acting. This skill does not authorize implementation, experiments, qualification, infrastructure, spending, promotion or resumption of paused work. The [roadmap](../../../docs/planning/implementation-plan.md) and existing delegation determine scope.

Read the supplied conversation or decision map, underlying resolutions and current specifications. Recover actual maintainer decisions and their scope. Do not conduct a new interview, silently decide open questions or use a recommendation as an approved contract. If a missing decision prevents a coherent specification, state it and hand it back to [grilling](../grilling/SKILL.md) or [Wayfinder](../wayfinder/SKILL.md).

Synthesize only the required sections in the owning issue or proposed specification. Reuse existing normative documents and linked decision traces. For an explicitly authorized specification update, use the normal reviewed PR workflow and reconcile the owning ADRs. Otherwise present a draft in the authorized destination. Do not add implementation-ready labels or create a duplicate roadmap. Publication of a draft requires the requested tracker or document scope.

## Specification template

- **Problem and outcome** — customer need, observable behavior, scope and non-goals.
- **Decisions and boundaries** — accepted decisions with provenance, affected responsibilities, APIs, deployment/failure model, versions and compatibility. Clearly label proposals and unresolved choices.
- **Correctness** — applicable invariants, exact SQL semantics and cut, transaction and authority rules, retry and identity, concurrency, recovery, fencing and safe publication.
- **Resources and economics** — logical and physical bounds, units, reserve and ownership, exhaustion, maintenance, fairness, cost and freshness targets, measurement assumptions.
- **Lifecycle** — installation, migration, rollback, rebuild, backup/restore and retirement where applicable. Preserve current supported behavior unless a changed contract is explicitly accepted.
- **Verification and rejection** — independent expected results, applicable existing regressions, smallest useful runnable tests, negative controls, failure boundaries, resource and cost evidence, explicit stop criteria. Prefer existing test seams and the lowest effective verification layer, including real-backend evidence where the contract requires it. Confirm any consequential new verification obligations with the owner.
- **Handoff** — remaining gaps, prerequisites, scope of existing authorization and the next decision or runnable outcome.

Do not inflate the document with exhaustive generic stories or speculative interfaces. Use concrete cases that differentiate behavior. The [ADR maintenance rule](../../../docs/adr/README.md#maintaining-the-decision-record), [development policy](../../../DEVELOPMENT.md) and [verification policy](../../../VERIFICATION.md) retain authority. A reviewed specification may be input to [to-tickets](../to-tickets/SKILL.md) when delivery planning is requested.

Adapted for Rockstream from Matt Pocock's [to-spec](https://github.com/mattpocock/skills/blob/61703f8f71d668e40369940cc95e0d758d02e67b/skills/engineering/to-spec/SKILL.md) at `61703f8f71d668e40369940cc95e0d758d02e67b`. See the [upstream MIT notice](LICENSE).
