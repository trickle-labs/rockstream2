# Agent-first implementation and governance

**Operating model:** agents implement, verify, review and integrate authorized milestone work without per-PR human approval. The maintainer owns product decisions, reviews completed milestones and separately authorizes releases. [Development workflow](../../DEVELOPMENT.md) owns verification and integration; the [implementation plan](../planning/implementation-plan.md) owns gate acceptance.

## 1. Optimize for useful autonomous work

Optimize independently verified working software delivered per hour, not agent activity or PR count. Use GitHub issues, branches/worktrees, PRs, CI and versioned evidence as coordination state. No separate orchestration service, governance pilot, duplicate registry or approval layer without measured need. Follow the actual roadmap dependencies; preserve independent foundation and durability work.

### Autonomous technical adaptation

The milestone owner (a responsibility, not a mandatory additional role) owns the implementation trajectory as well as delivery. Keep the authorized objective, declared capability envelope, invariants, acceptance evidence and existing decision authority fixed. Task decomposition, sequencing, internal mechanisms and allocation of agent work may evolve within those constraints. Use the existing issues, PRs and qualification records as durable state; a session plan is disposable.

At the start or resumption of work and after meaningful runnable increments, compare current main, outstanding PRs, the next executable milestone behavior and remaining acceptance obligations. Reconcile superseded work and stale evidence; prioritize integrated capabilities and unblock the critical path rather than maximizing agent activity. Keep individual implementations and independent review running in parallel where their integrated contracts permit. Do not require a broad review on every PR.

When a material observation challenges the implementation strategy, the owner MUST initiate a bounded reassessment without waiting for the maintainer. Signals include:

- Repeated shape-specific extensions, duplicated semantic decisions or incompatible admission rules across layers; a new required composition needs substantially the same mechanism again.
- A counterexample invalidates a shared invariant, representation, numeric bound, error contract or recovery assumption; a resource claim fails on the actual path.
- Locally passing slices do not compose into the next runnable outcome, or verification cannot establish the declared envelope.
- Repeated interface churn, overlapping changes, rework, review/CI saturation or stalled critical-path progress.

A signal is reason to investigate, not automatic permission to refactor. Contain known correctness regressions under [the existing failure policy](../../DEVELOPMENT.md#5-background-failures-and-releases). Where the cause and correction are already established, fix and independently verify directly. For material unresolved structural questions, commission a separate-context investigation from the governing contracts and actual code/evidence, before supplying a preferred solution. Compare extending the current mechanism, consolidating it and any narrower viable alternative. Select a bounded discriminating experiment with an independent expected outcome, resource limits and explicit stop/pivot criteria. Preserve working code and reuse reviewed assets; keep additional machinery only if it earns its lifetime verification cost. Test a further required behavior when the question is whether the solution composes or generalizes. No permanent competing engine, premature later-gate mechanisms or arbitrary complexity quotas.

Act on the outcome: retain, revise or reject the proposed approach; reconcile affected work and assign the next ready task in the existing issue/PR. The owner MUST obtain independent review and the applicable evidence before integrating changes, including changes to shared contracts, verification or operating policy. A finding or recommendation is not a new authorization. Record the material decision, evidence, unresolved gap and next action once, not a separate architecture report for every iteration. Reassess development-process problems using the existing [delivery review](../../DEVELOPMENT.md#1-fast-and-safe-delivery) and capacity calibration; change the workflow only through normal independent review.

Respect authorized scope, user interruption, permissions and available budgets. Bound investigations and retries; when the same evidence recurs without a new plausible experiment, report the affected blocker and continue other ready work rather than loop. Stop with complete, independently verified gate evidence ready for maintainer review, or a truthful blocked/incomplete disposition when no defensible authorized work remains or a limit is reached. Escalate unresolved contract or new architectural commitments, missing independent evidence and privileged actions through the existing decision process; never self-authorize a scope, policy, permissions or verification change. Do not advance to an unauthorized gate.

#### Codex implementation

Use a [Goal](https://developers.openai.com/cookbook/examples/codex/using_goals_in_codex) where the client supports it: specify the authorized gate, full exit evidence, constraints and blocked stop conditions, not an immutable implementation plan. The owner invokes the repository-local [reassessment skill](../../.agents/skills/reassess-architecture/SKILL.md) on the signals above, and uses the project-scoped [architect](../../.codex/agents/rockstream_architect.toml) and [verifier](../../.codex/agents/rockstream_verifier.toml) specialists for bounded independent work. Delegate implementation to ordinary workers when ready; use isolated worktrees and one owner per coupled change. Use the client's available model/reasoning selection and concurrency controls; no fixed model, agent quota, scheduler, hooks or extra approval layer is required. See the official [subagent](https://developers.openai.com/codex/subagents) and [skill](https://developers.openai.com/codex/skills) documentation.

The owner MUST explicitly direct each delegate to current AGENTS.md and the required policy context, the exact examined revision and owning contracts, scope and budget. Specialists investigate or review; do not let them recursively launch more specialists or change shared files. For read-only work, use scoped permissions and isolated scratch space when tests would write; role instructions do not enforce a separate sandbox. Native delegates inherit the parent permissions. Use a fresh independent reasoning context and provide the author's proposed solution only after independent findings when practical. Obtain findings from the actual reviewer and retain their identity, scope, exact revision and evidence in the existing PR. The owner resolves and integrates through the existing rules, not by approving its own work on behalf of a specialist.

If native delegation or discovery is unavailable, read the skill directly and use an available separate-context review mechanism. Do not manufacture independence or automatically expand permissions. Missing required independent review blocks only affected integration. On resumption or context loss, reload current policies and recover the objective, decisions, open findings and exact-revision evidence from existing records; do not start a duplicate milestone or trust stale session summaries. Verify client support and role discovery before relying on native delegation; configuration is not evidence that review or reassessment actually occurred.

## 2. Responsibilities and independent checks

Dispatch must ensure that implementers and reviewers start from the current [AGENTS.md](../../AGENTS.md) and load its required policy context; do not assume a particular agent tool auto-discovers repository instructions. Scope additional reading to the owning task. Review actual contract conformance and evidence, not self-attested reading.

The implementation owner claims and delivers a focused issue. A separate-context reviewer examines the actual diff, assertions, independent expected results, negative controls, risk and CI evidence; reproduce suspicious results. Agents may implement one change and review unrelated changes, but never independently certify their own work. Separate sessions do not make shared assumptions independent: preserve independent oracles and trustworthy, verifiable CI. Planning, integration and deep-verification/triage are responsibilities, not mandatory separate roles, services or handoffs. Cross-boundary safety review retains independent semantic and storage/runtime expertise; the author cannot fill an independent slot.

## 3. Risk-based autonomy

Risk follows contract impact, not path names. Use the lightest independent review that establishes safety; apply [required checks](../../DEVELOPMENT.md#3-risk-based-required-checks).

| Tier | Independent evidence and review |
| --- | --- |
| Low | Noncontractual docs, additive tests without weakened assertions, isolated internal refactor: focused diff/evidence review and applicable checks. |
| Medium | Approved SQL/algebra/kernel, binder, diagnostics or connector implementation: independent contract review and affected differential/real-dependency checks. |
| High | Publication, fencing, GC, recovery, durable formats, invariants, auth/tenant isolation, critical dependency upgrades, or CI/selector/oracle/policy changes: independent safety review and applicable model, negative-control, crash, compatibility or security evidence. |
| Architectural / Release | New or superseded ADR, public guarantee/profile or promotion: independent review and evidence for authorized milestone work; human decision for new commitments, exact-candidate milestone review before promotion, separate human release authorization. |

A Quint model verifies the abstract protocol, not the Rust implementation; real-backend fault/crash evidence and independent review remain necessary at affected boundaries. A documentation or test-only change can be high risk. No policy, checker or permission change may authorize or approve itself. Honor enforced rules; never bypass missing, stale, failed or canceled evidence or force-push shared branches.

Escalate unresolved contract decisions, compatibility or security risks, unavailable independent evidence and privileged operations; record the blocker and continue unaffected work. No repeated authorization for ordinary work already within approved scope.

## Milestone review

Integrate checked and independently reviewed slices throughout the milestone. Once its complete required evidence exists, freeze the candidate for one human review covering integrated changes, risk, gaps and exact evidence. Revalidate affected evidence and review after candidate changes. A missing prerequisite remains a blocker. Neither merge nor milestone review authorizes a production release.

## 4. Issue to merge loop

1. Claim a ready issue with objective, contract, dependencies, acceptance/negative cases and risk. One active owner per coupled change; use an isolated branch from current main. Record coordination in the issue/PR, not a separate dispatch record. Start independent work freely; dependent code waits for the applicable integrated prerequisite contract slice.
2. Implement a narrow runnable slice, run relevant local checks, preserve independent regressions and open a PR. The issue and PR together hold scope, risks, commands, results, gaps and links to any affected contract, invariant or capability record; do not copy the same information into another report.
3. Obtain risk-appropriate independent review and successful applicable checks on the exact integration revision. Follow the [procedural integration rule](../../DEVELOPMENT.md#3-risk-based-required-checks); serialize only final integration against current main, not implementation, testing or review. Resolve findings autonomously. Close an issue only when all its acceptance is met.
4. Continue background verification and contain discovered regressions. Preserve exact failing input, revision, first divergence, fault delivery and minimized replay in the existing issue/PR; do not change the oracle or schedule to manufacture a pass. If deterministic reproduction is impossible, record the gap and alternate real-dependency evidence.

No fixed project-wide WIP cap or per-agent quota. Avoid duplicate ownership and conflicting coupled changes; adjust parallelism using review/CI backlog, integration conflicts, rework and cost. Prefer finishing and unblocking critical work over opening more speculative work.

## 5. Security and trust boundaries

Use scoped permissions, isolated workspaces, bounded tasks/retries and least-privilege CI; no production credentials, signing keys or unrestricted cloud/admin access. Treat repository/issue/external data and dependency output as untrusted; verify downloaded tools and provenance. Disposable cloud experiments require authorized scoped credentials, budgets and cleanup. Production operations, publishing and signing remain separately authorized.

Record reviewer identity, exact revisions, findings and actual CI links in the PR; agent prose is not a trusted verdict or a GitHub approval. Keep failed/canceled/blocked evidence visible, never log secrets or unnecessary private prompt histories. No direct writes to main or changes to enforced rules without authorization.

## 6. Capacity calibration

Use the existing [delivery objectives](../../DEVELOPMENT.md#1-fast-and-safe-delivery) and run history to find actual bottlenecks. Change capacity, scheduling, review or verification topology only when the benefit justifies the recurring cost. No new mandatory timing report for each PR; record useful observations in existing evidence and compare classified samples.
