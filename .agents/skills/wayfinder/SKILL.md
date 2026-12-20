---
name: wayfinder
description: Use only when explicitly asked to chart, inspect or work through a consequential multi-session product or architecture decision on GitHub.
---

# Wayfinder

Start with [AGENTS.md](../../../AGENTS.md) and its required policies. Choose the requested mode. If unclear, inspect read-only. For example, `$wayfinder inspect #662` finds the pilot frontier. Keep ordinary delivery, fixes, updates and specified milestones in the existing issue workflow.

- **Chart** a destination and open questions. Stop before investigating them.
- **Inspect** a map or find the next question. No writes, claims or research.
- **Work** one named or available decision within the assignment. Only independent research questions may run in parallel in a session. Stop after the decision or handoff.

A map coordinates planning. Neither a ticket, its label, a recommendation nor closure grants authority. Check actual delegation before tracker writes or research. Implementation, experiments, qualification runs, infrastructure, expense, resuming paused work, promotion and release require their own authorization. Preserve correctness guarantees. The [implementation plan](../../../docs/planning/implementation-plan.md) owns the roadmap and gates. Changes to commitments require the maintainer and normal reviewed [ADR and specification updates](../../../docs/adr/README.md#maintaining-the-decision-record).

## Companion skills

When explicitly working a map, use [grilling](../grilling/SKILL.md) for maintainer decisions, [domain-modeling](../domain-modeling/SKILL.md) when the domain vocabulary or invariants need clarification, and [research](../research/SKILL.md) for scoped evidence gaps. Read the relevant companion only when it helps the active question. Inspect remains read-only and chart still stops before research. The companions inherit the map's scope and authority; they neither start automatic sessions nor create independent evidence stores. Use [to-spec](../to-spec/SKILL.md) to synthesize resolved decisions and [to-tickets](../to-tickets/SKILL.md) for separately requested delivery planning after a reviewed specification. Neither closes or advances the map automatically.

## Chart one map per investigation

Check the target repository, existing maps (including closed ones), related issues, PRs and decisions first. Reuse a matching map. Agree on the destination, scope and decision owner. Identify the applicable [binding product invariants (P0)](../../../docs/planning/requirements.md#binding-product-invariants-p0) in Notes, by reference rather than duplicating them. Distinguish binding constraints from provisional targets, candidate mechanisms and experiment-only assumptions. If the path is already clear, skip the map.

Create one GitHub issue labelled `wayfinder:map`. Use these headings as the template.

- **Destination** — what decision would let us stop, including a negative answer?
- **Notes** — scope, constraints, how to find the frontier and links to existing evidence.
- **Decisions so far** — one line per answer with a descriptive link to its resolution. Distinguish inherited decisions from proposals.
- **Not yet specified** — in-scope uncertainties that depend on missing evidence before they can even be phrased precisely.
- **Out of scope** — exclusions and why. A different destination is a new effort.

Keep the map an operational index, not an investigation report. In Notes summarize the destination, current working hypothesis, decisive uncertainty, next action and authorization boundary. Aim for 300–500 words in this operational summary, not a hard limit on the complete map. Keep decision entries to their disposition, material limitation and resolution link; preserve detailed evidence, corrections and alternatives in the owning records.

Survey questions across the destination before going deep. Open a child when a precise question could materially change the destination, a consequential decision or the next justified investment, even if blocked. Prefer deferral or an explicitly provisional, reversible assumption within existing authority when answering now has little value. Do not treat an assumption as evidence or weaken a binding contract. Do not turn every uncertainty into a ticket. Use a question as the title. Include the map link, stakes, relevant evidence, constraints versus assumptions, prerequisites, expected output, who decides and limits of authority. Keep each answer small enough for one session.

Use only `wayfinder:` labels. Never add implementation labels, a delivery milestone or a coding bot assignee.

| Child label | How to proceed |
| --- | --- |
| `wayfinder:research` | Investigate technical, customer or workload evidence independently within the authorized scope. Feed findings into the relevant decision. |
| `wayfinder:grilling` | Prepare facts and trade-offs. Discuss specific choices with the maintainer and wait for their answer. |
| `wayfinder:prototype` | Identify discriminating prototype evidence and link separately commissioned results. |
| `wayfinder:task` | Track a prerequisite and its completion evidence. Execution stays with its authorized owner. |

Use `gh issue create --parent MAP` or `gh issue edit CHILD --parent MAP`. Once IDs exist, link only necessary prerequisites with `gh issue edit CHILD --add-blocked-by FIRST,SECOND`. Check for a path back to the child before adding edges. Verify membership and blockers afterwards. Keep independent questions open in parallel. Use conditional findings where a pending decision only changes interpretation.

## Inspect and select

From the target checkout, replace MAP and CHILD with issue numbers. Read the map once, then load relevant tickets and linked comments on demand.

```sh
gh repo view --json nameWithOwner
gh issue list --state all --label wayfinder:map
gh issue view MAP --json title,state,body,comments
gh api --paginate 'repos/{owner}/{repo}/issues/MAP/sub_issues' --jq '.[] | [.number,.title,.state,[.assignees[].login],.issue_dependencies_summary.blocked_by]'
gh issue view CHILD --json state,parent,labels,assignees,blockedBy,body,comments
```

The frontier consists of open, unclaimed children of an active map with no open blockers or unresolved holds. If a named ticket is ineligible, report the blocker and stop. When no ticket is named, respect maintainer priorities and other authorized priorities in Notes. Otherwise, from the available evidence prefer the eligible question whose answer could most efficiently eliminate an alternative, expose a decisive constraint or justify the next meaningful investment. Consider consequence, reversibility, investigation cost and dependent decisions. Use map order to break ties. Do not research to rank questions in Inspect mode. Verify the full blocker list and resolutions. A closed duplicate, abandoned prerequisite or missing result cannot supply evidence. Unknown or truncated data requires further inspection. If none qualify, identify the hold or sharpen a remaining question.

**Fallback only when native relationships are unavailable.** Declare the affected relation in Notes. For missing hierarchy use a `## Children` list of `- #123` lines and a child line `Wayfinder-Map: #100`. For missing blocking use a child line `Wayfinder-Blocked-By: #101, #102` or `Wayfinder-Blocked-By: none`. Substitute real IDs. Read each referenced issue, apply the same frontier and cycle checks, and reconcile any discrepancy before proceeding. A failed lookup never means zero blockers.

## Work one decision

1. **Claim before work.** Recheck state, dependencies, comments and assignment. Assign the driving developer (`gh issue edit CHILD --add-assignee @me` for yourself) and comment with a unique session reference and scope. Reread both. Assignment is nonexclusive, including across sessions sharing an account. If claims overlap, pause and reconcile with the owners. Never displace a stale claim on age alone. Verify release or stopped work and record transfer under existing authority.
2. **Recover evidence.** Check current main and subsequent decisions against the pinned baseline. For every material conclusion distinguish verified facts, measured observations and source-derived conclusions from assumptions, hypotheses and outstanding evidence gaps. Cite exact commits, sections, comment permalinks, experiment conditions or authoritative primary sources. Retain failures, corrections, inconclusive results, costs, rejection reasons and reconsideration triggers. Repeat only for a material change or named gap. Use existing records. A branch is useful only for separately authorized durable artifacts.
3. **Challenge the premise.** Which customer need justifies the lifetime cost? Test architectural commitments, historical choices and deployment assumptions against concrete failure cases. Challenge whether an optional product objective is worth its cost, but treat binding product invariants as feasibility predicates, not negotiable comparison dimensions. If no candidate can satisfy them, report that finding and hold affected decisions unless the maintainer explicitly authorizes a reviewed product-contract change; a weaker experiment is evidence only, not a new destination. Compare operations, economics, reuse, elimination and keeping the baseline at equivalent guarantees. Distinguish evidenced customer needs from maintainer preferences, provisional comparison targets and inherited commitments. Identify missing customer, workload or operating evidence that could reverse the recommendation. Seek the strongest counterexample to the preferred direction, including whether dropping an optional requirement or retaining the baseline is better. Avoid duplicate investigations. Follow [independent reassessment](../reassess-architecture/SKILL.md) when required by the [operating model](../../../docs/design/agent-development.md#autonomous-technical-adaptation). Respect scope, spent budgets and stop conditions.
4. **Separate advice from decisions.** Agents can report technical findings. The maintainer owns positioning, customer priorities, durability, availability, deployment, cost and operational trade-offs, changed or weaker contracts, architecture and substantial investment. Present options, recommendation and what could change it. Stop desk research when further analysis is unlikely to change the recommendation, the decision depends on empirical observation, or the authorized budget is exhausted. Identify the smallest discriminating next observation (bounded experiment, customer evidence or external decision), what result would change the recommendation and what would justify stopping. Hand off for separate authorization where required; do not create another research ticket merely to postpone a decision or reset an exhausted budget. Keep material unresolved gaps and blockers visible. Record actual direction with provenance and explain how a recommended destination preserves the binding invariants, or identify the precise conflict, missing decision and affected hold. Never infer consent. If blocked, comment with the missing evidence or decision, owner and resume condition. Mark an unresolved external hold with `Hold:` in the body until cleared. Release your claim when handing off.
5. **Resolve once.** Post a resolution comment using the [existing decision trace](../../../docs/design/agent-development.md#decision-traces-and-learning). Give the answer, authority, evidence, alternatives, limits, next owner and trigger. Adoption or rejection, recommending a bounded test or contract change, explicit deferral and no viable solution are valid outcomes. Verify the comment, then close within authority and index its permalink on the map. For abandoned or misplaced tickets record the reason, reconcile dependents and link the disposition outside the resolved index.
6. **Refresh the map.** Keep Notes' operational summary current and compact. Graduate newly precise, decision-changing questions into children, wire dependencies and remove their entries from Not yet specified. Record material deferrals or provisional assumptions with a revisit trigger in Notes or the owning record linked there; remove their stale Not yet specified entries once accounted for. Search before and after creating to catch concurrent duplicates. Link duplicates to one canonical ticket and preserve evidence. Serialize edits to the shared body, reread before and after, merge intervening changes and stop conflicting edits until reconciled. On material new evidence link the prior resolution, reopen within authority or create a superseding question, flag the old index entry and recheck affected decisions and blockers.
7. **Finish or retire.** When the destination is answered and all remaining questions are accounted for, link the final disposition and handoff. If work stops early, record why, unresolved gaps and restart conditions. Reconcile open children and claims before closing the map within authority. An empty frontier alone establishes neither completion nor authorization. For material decisions handed into delivery, link the expected outcome and rejection criteria to the owning decision trace. Use existing [delivery review](../../../DEVELOPMENT.md#1-fast-and-safe-delivery), milestone review and [decision traces and learning](../../../docs/design/agent-development.md#decision-traces-and-learning) to compare expectations with subsequent verified outcomes and costs, including investigation effort and mistaken assumptions, and to sample Wayfinder's own effectiveness. Do not keep a resolved map open solely for measurement or create a separate reporting requirement.

Adapted for Rockstream from Matt Pocock’s [Wayfinder](https://github.com/mattpocock/skills/blob/61703f8f71d668e40369940cc95e0d758d02e67b/skills/engineering/wayfinder/SKILL.md) and [GitHub instructions](https://github.com/mattpocock/skills/blob/61703f8f71d668e40369940cc95e0d758d02e67b/skills/engineering/setup-matt-pocock-skills/issue-tracker-github.md) at `61703f8f71d668e40369940cc95e0d758d02e67b`. See the [upstream MIT notice](LICENSE).
