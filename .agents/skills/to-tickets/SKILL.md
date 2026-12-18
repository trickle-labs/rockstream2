---
name: to-tickets
description: Turn a reviewed specification or authorized milestone into dependency-aware runnable slices when explicitly requested.
---

# To Tickets

Read [AGENTS.md](../../../AGENTS.md) and the required policies before acting. This skill does not authorize implementation, experiments, qualification, infrastructure, spending, promotion or resumption of paused work. The [roadmap](../../../docs/planning/implementation-plan.md) and existing delegation determine scope.

Read the source specification, all relevant decisions and comments, and the [implementation plan](../../../docs/planning/implementation-plan.md). Check existing issues, active PRs, ownership and actual prerequisites. Reuse existing work IDs and owning issues. Do not create implementation tickets from open Wayfinder questions or unapproved proposals. If a missing decision prevents decomposition, return that question to its owner.

1. Identify the smallest complete runnable outcomes that demonstrate actual behavior and evidence. Prefer vertical slices through the relevant semantic, runtime, durability and public boundaries. Keep each slice independently testable and sized for one agent context. Use preparatory or mechanical steps only where they enable a necessary outcome. For a wide incompatible refactor, consider a staged expansion, migration and cleanup under the existing integration policy; avoid speculative abstraction or an unnecessary alternate implementation.
2. Draft a compact breakdown. For each slice name the behavior, owning milestone/work ID, acceptance evidence, explicit blockers, constraints and stop conditions. Protect applicable correctness, failure, resource and economic guarantees. Use the existing verification and release gates. Avoid turning implementation activities into qualification claims.
3. Review the graph with the owner within the authorized delivery scope. Remove false dependencies, duplicates and speculative future slices. The [roadmap](../../../docs/planning/implementation-plan.md) and normal milestone review determine authorization. When the user asks only for a draft, return it without tracker writes. When publication is authorized, publish the agreed slices to the existing owning issue or GitHub as appropriate. Do not impose routine extra approval for technical decomposition already delegated to the owner.
4. Search before creating. Reuse open issues that represent the same outcome. When creating agreed sub-issues use native parent and blocking relationships, for example `gh issue create --parent PARENT` and `gh issue edit CHILD --add-blocked-by BLOCKER`; create identifiers before wiring edges. If native relationships are unavailable, record the parent and `Blocked by` issue references in the issue body and inspect them explicitly. Do not give delivery issues Wayfinder metadata. Reread and check cycles, missing blockers and scope. Existing ownership, milestone and integration policies apply.
5. Record the runnable frontier and hand it back to the owner. Do not claim or execute the slices by default. Do not auto-apply `ready-for-agent`, delivery milestones or coding-bot assignments. Only use delivery labels or assign work when separately authorized by existing project conventions. Never attach implementation labels to Wayfinder decision tickets.

## Ticket template

- **Outcome** — observable end-to-end behavior and owning work ID.
- **Evidence and acceptance** — exact applicable invariants and tests, independent oracle, relevant negative and resource controls; link existing criteria.
- **Prerequisites** — real dependencies and the reviewed specification or decision.
- **Scope and limits** — exclusions, authorization and compatibility, protected baseline, stop and handoff conditions.

No parallel roadmap, automatic implementation launch, or automatic closure of the source issue. A ticket or an empty blocker list does not grant authority.

Adapted for Rockstream from Matt Pocock's [to-tickets](https://github.com/mattpocock/skills/blob/61703f8f71d668e40369940cc95e0d758d02e67b/skills/engineering/to-tickets/SKILL.md) at `61703f8f71d668e40369940cc95e0d758d02e67b`. See the [upstream MIT notice](LICENSE).
