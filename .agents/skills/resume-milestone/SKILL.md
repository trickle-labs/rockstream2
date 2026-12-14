---
name: resume-milestone
description: Resume an authorized Rockstream milestone or capability after interruption, context loss or handoff. Reconcile ownership, integrated work and remaining acceptance before continuing.
---

# Resume a milestone

Start with [AGENTS.md](../../../AGENTS.md) and its required policies. Follow the [operating model](../../../docs/design/agent-development.md#autonomous-technical-adaptation). Recover state read-only before changing shared work.

1. **Find the assignment.** Follow the [implementation plan](../../../docs/planning/implementation-plan.md) to the owning issue and its latest updates. Check the actual delegation, exit criteria, remaining budgets and stop conditions. Keep proposed successors separate.
2. **Reconcile ownership.** Compare active claims and dependencies with open and stacked PRs, worktrees and available session state. A stale claim or expired Goal cannot establish that a worker stopped. Hold overlapping changes until ownership is clear. Continue unaffected authorized work.
3. **Check what runs.** Compare the checkpoint with current remote main, intervening merges and outstanding heads. For each affected obligation, trace the runnable behavior to its tested revision, environment, independent review and [integration evidence](../../../DEVELOPMENT.md#3-risk-based-required-checks). Check closed issues for unfinished acceptance. Keep branch-only results, failed checks and missing evidence explicit. Recover the last relevant assessment’s scope, revision and deferred triggers from the owning issue or PR. Preserve spent experiment budgets.
4. **Continue.** When material facts changed, update the owning issue within authority, linking evidence once. Identify the owner, integrated revision, outstanding obligations, blockers and next runnable action or condition for resumption. If read-only, report discrepancies to the owner. Proceed within the assignment or apply the existing wait and stop rules.
