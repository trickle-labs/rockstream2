# Development workflow and CI strategy

**Operating policy:** development integration and verification objectives. Actual commands/workflows are in the repository; objectives are not claims of measured performance. The [implementation plan](docs/planning/implementation-plan.md) owns roadmap and gate acceptance; [testing and verification](VERIFICATION.md) owns the test pyramid; [qualification](docs/planning/qualification.md) owns release evidence.

## 1. Fast and safe delivery

Autonomous coding agents are the primary implementation workforce; the [agent operating model](docs/design/agent-development.md) defines issue ownership, independent review, human decision authority and risk-based autonomy. Keep issue-to-merged-PR lead time low. Favor small independently reviewable vertical changes, explicit contracts, stable dependency boundaries, trunk-based integration and automated checks. Merge and release are separate decisions: passing bounded PR checks permits an appropriate merge, not a production guarantee. Incomplete capabilities remain unsupported and disabled on supported paths; release promotion requires the full applicable evidence at the exact candidate commit/binary. Never trade a known correctness violation for a timing objective.

Initial objectives (measure and recalibrate after G0, not hard deadlines that bypass checks):

| Metric | Objective |
| --- | --- |
| Focused local feedback on warm development builds | 1–10 seconds |
| Required CI wall clock, median / P95 | Under 5 / 10 minutes for ordinary PRs, including queue and all required jobs |
| Small ready issue to merge | Under one hour where practical; track end-to-end lead time, including review and CI |
| Accepted safe change | Track agent/CI cost, rework, human review wait, escaped defects and qualification backlog; baseline in G0 |
| Simulation replay | Every deterministic failure reproducible from the archived inputs |
| Correctness regression prevention | Every fixed correctness defect has regression evidence; every critical invariant mapped |
| Flaky deterministic checks / known correctness violations in releases | Zero |

Measure independently verified working software delivered per hour through classified issue-to-merge lead time, queue delay, job execution, cold/warm compilation, review wait, cancellations/failures, rework, escaped defects, verification cost and background backlog. Use existing GitHub run/PR history and bounded representative samples (ordinary, docs-only, high-risk); record useful measurements once, not a mandatory timing report per PR. Include queue time and incomplete runs. The timing objective is operational, not a gate prerequisite. Prioritize current required evidence when queues dominate; avoid retrying assertion failures or deleting necessary tests to improve timing. See [G0.1 evidence](evidence/g0-1/preliminary.md).

## 2. Verification lanes

| Lane | Trigger and scope | Gate |
| --- | --- | --- |
| Local | Focused unit/property/component/seed replay; same commands as CI | Developer feedback |
| PR fast | Every PR and final integration revision: docs/link checks as applicable; code build, formatting/lint, deterministic unit/property/component corpus, fixed critical simulation seeds and small real-dependency/public-path smoke suite for available supported capabilities | Required |
| PR extended | Contract/dependency/risk-based integration, fault, model/proof, compatibility or focused benchmark checks; author or reviewer can escalate | Required for affected risk; otherwise opt-in |
| Background (post-merge or scheduled) | Broader regression, randomized/fault/model exploration, fuzzing, mutation, real cloud/connector/format checks, performance, recovery drills and soaks as the relevant suites exist | Asynchronous; failures require action |
| Release/capability promotion | Full relevant workload/fault/upgrade/restore/security/performance matrix, including required long soaks, exact independent evidence and signoff | Required for release/promotion |

Choose background cadence, seed count and concurrency from measured cost and coverage; do not create a workflow for a suite that does not yet exist. Retain a bounded deterministic PR corpus and historical counterexamples. Required risk checks stay pre-merge; other deep evidence may complete after merge against the exact relevant revision. A previous green revision is not qualification for the next candidate.

## 3. Risk-based required checks

Maintain a versioned contract-to-test and dependency-to-suite mapping, with transitive reverse dependencies. Compute scope from the full change against the integration base, including manifests, lockfiles, build scripts, feature flags, fixtures, workflows and test/checker changes. Use conservative defaults: unknown paths, mapping errors, shared infrastructure changes or an uncertain impact require broader checks, not silent skips. Reviewers may always escalate; a PR author cannot unilaterally exempt a required check. Changes to the selector or oracle need independent review and negative controls proving relevant jobs cannot be silently skipped.

| Change | Required additions to the fast baseline |
| --- | --- |
| Documentation only | Markdown/link/contract consistency checks; no engine build if genuinely docs-only |
| Algebra, SQL, optimizer | Affected generated histories, rewrite counterexamples, SQL compatibility and independent oracle |
| Metadata, storage, logical MVCC, recovery, ownership, GC or suspension | Applicable bounded models/critical schedules, real durable reopen and stale-owner/fault smoke cases |
| Public API, connectors, formats, dependencies or security | Impacted integration, protocol/compatibility, security and upgrade smoke cases |
| Runtime scheduling, sharing or performance-sensitive optimization | Deterministic fault/progress scenarios, reference-path equivalence and focused resource/performance checks |

For high-risk changes require all evidence necessary for the changed safety contract before merge, even if that exceeds the ordinary budget. Split a risky implementation into inert preparatory work and separately verified activation where possible. A feature flag cannot conceal risk to existing supported behavior or durable state.

Use the [agent operating model](docs/design/agent-development.md#3-risk-based-autonomy) to scale independent review and evidence with actual risk, including policy/checker changes. No self-certification; no policy may approve itself.

**Integration authority (all milestones):** the [maintainer decision in #95](https://github.com/trickle-labs/rockstream2/issues/95) (2026-11-30, independently reviewed) accepts procedural integration to `main` for G1 and later, continuing the G0 procedure without changing repository settings. Agents integrate authorized work after risk-appropriate independent review and successful applicable evidence on the actual integration revision and its parents. No routine human approval, separate protection prerequisite or repeated authorization. GitHub does not mechanically enforce these safeguards on unprotected main; every enforced rule still applies.

**Policy application:** implementers and independent reviewers follow the required policy context in [AGENTS.md](AGENTS.md). The issue/PR identifies the applicable contracts and constraints, and the PR links actual enforcement and verification evidence. Reviewers check the actual diff and evidence against those policies, including any deviations or weakened checks. Unresolved mandatory constraint violations and missing required evidence block affected integration; a read receipt or policy-compliance claim is not evidence.

**IP and contribution rights:** [IP_POLICY.md](IP_POLICY.md) and [CONTRIBUTING.md](CONTRIBUTING.md) use existing autonomous implementation/review and release evidence. Routine work adds no IP check or approval. For new IP-sensitive mechanisms, do bounded screening alongside design research; for changed third-party material, verify rights and notice obligations. Independent agents review actual evidence and contain only affected unresolved credible concerns through verified rights, authorized alternatives or deferral. Reuse release inventory and known-concern disposition; no separate FTO certificate, mandatory counsel or human IP gate at any milestone. No agent signs for a human or certifies legal clearance. Existing integration, technical qualification and release authority are unchanged.

**Final integration:** use the PR as the evidence record. The integrator checks reviewer identity, findings and scope, exact current head/base and tested integration tree/parents, applicable successful CI (including reviewer-requested scope), and resolves material findings. Legitimately inapplicable evidence is distinct from missing, skipped incorrectly, failed, canceled or stale evidence. Serialize the final merge against current main; if the base/head changes, revalidate the new integration revision and invalidate affected review/evidence after material changes. Unchanged reviewed content need not be reviewed from scratch: the independent reviewer verifies the reconciliation and any changed interaction. Recheck head/base immediately before merging; verify actual merged identity and main checks afterward, and contain discrepancies/regressions. No direct main writes, self-approval, assertion retries into green or bypass of enforced rules. Missing evidence blocks only affected integration. Human milestone review and separate release authorization remain required.

## 4. CI implementation

Use the commands in [README](README.md#full-fast-baseline) locally and in CI. Expose concise failures with command, seed, expected/actual result, trace and affected contract. Extend existing commands when a real test requires it, not a parallel harness. Documentation/link checks currently run locally; do not skip the engine baseline for docs until independently reviewed selection and actual checks establish that it is safe.

Keep pure kernels independent of storage/server/connector dependencies. Profile build graph, service setup, queue and test execution before tuning. Use pinned toolchains/locks, clean-build checks and trust-isolated caches with verified provenance only where measured benefit justifies them. Reuse compatible exact artifacts; do not add runner jobs, test runners, compiler caches or sharding by default.

Use stable required status checks and a final gate that distinguishes passed, legitimately not applicable, failed, canceled and missing expected jobs. Test the selection logic itself. Use native GitHub Actions workflow concurrency to supersede first-attempt PR runs within each workflow and PR; keep explicit reruns, main pushes (exact-revision evidence), and scheduled/manual runs independent. Keep reviewer-requested `full-probe` runs separate from ordinary fast runs so an ordinary event cannot cancel an escalated check. GitHub schedules by concurrency-group arrival, not commit order, so a delayed event can cancel the current revision's run. This is a recoverable scheduling failure, not a passing gate. Before integration, the integrator MUST verify successful applicable checks on the exact current integration revision, including the current reviewer-requested scope; a canceled, missing, stale, or failed result MUST NOT qualify. If a required current run is inadvertently canceled, obtain successful replacement evidence for that revision and scope (rerun a canceled attempt only when appropriate; never retry assertion failures into green). Retain cancellation outcomes in timing evidence. Prioritize PR/merge jobs with reserved capacity and isolate deep verification runner pools, cloud budgets, credentials and concurrency. Serialize final integration or use a merge queue when concurrency warrants it; validate the actual integration revision, not a stale PR head. No routine requirement to rerun the complete release matrix on each PR.

Use least-privilege workflow permissions and isolated environments. Establish reproducible clean bootstrap with pinned Rust toolchain, committed lockfile, declared native tools and service versions, deterministic build inputs and checksums. Distinguish reproducible instructions from bit-for-bit reproducibility (measure the latter before claiming it). Run dependency/license/vulnerability checks and record reviewed exceptions with owners and expiry. Automate small dependency updates; upgrades to critical SlateDB, DataFusion, Arrow and runtime components trigger contract/conformance, format compatibility and performance checks as applicable. Keep pinned upgrades isolated; start with the upstream-supported behavior behind narrow existing boundaries. A fork or new abstraction requires a demonstrated blocker, comparison with supported versions or replacement, ongoing security/upgrade ownership, and a reviewed removal or upstreaming path. Generate dependency inventory/SBOM and build provenance; sign or attest release artifacts in a separately protected release workflow. Do not give an implementation agent administrative or signing credentials. Never expose cloud credentials or privileged caches to untrusted PR code. Use scoped temporary cloud credentials and bounded disposable resources for trusted qualification jobs; capture cleanup and costs. Set timeouts, report partial/canceled evidence as incomplete and avoid silent background backlog.

## 5. Background failures and releases

A verified correctness, durability, isolation or security violation blocks promotion of affected code immediately. Notify the responsible maintainer, create or update a tracked incident with exact commit/seed/trace, classify severity, and stop affected merges until contained. For main regressions, normally revert promptly or land a verified fix; if isolation is demonstrated, unrelated development may proceed. Keep known-good artifacts available and prevent releases carrying the defect. Do not allow background results to disappear or be marked green by retries.

Distinguish test/harness failures and infrastructure failures from product assertions; investigate flaky checks with ownership and an expiry. Retry only classified transient infrastructure failures, record attempts, and fail closed on missing required evidence. Critical invariant regressions are not waivable for speed. Performance regressions follow the predeclared workload limits and explicit decision process in [qualification](docs/planning/qualification.md).

The release gate consumes exact-candidate qualification evidence, not just main's PR status. Record pass, fail, running, missing, and stale states; a changed candidate invalidates affected evidence, with reuse only where exact identities and scope meet the qualification contract. Do not promote a supported capability until its public path, backfill, live changes, failure/restart and applicable qualification are complete. Keep all existing G0–G6 exit criteria and independent safety review.

## 6. Issue-to-PR discipline

Use the issue and PR together as the scope and evidence record; link existing contract and acceptance cases rather than restating them. Record only affected invariant, format, capability and resource changes and actual reproduction commands. Review risk rather than paperwork. See the [agent operating model](docs/design/agent-development.md#4-issue-to-merge-loop).

Keep root [AGENTS.md](AGENTS.md) concise, scoped instructions only when needed, and bootstrap/test/replay discoverable. No separate compliance or review registry. Tests must not substitute for independent oracles or review.

## 7. Complexity and architectural integrity

Choose the simplest design satisfying the established contract and measured resource needs. Extra abstraction, dependency, configuration, alternate execution path or general framework must earn its lifetime verification and maintenance cost. Prefer composition, explicit state transitions, mature dependencies where justified, small cohesive modules, narrow APIs and one canonical production behavior; preserve independent reference implementations for verification. Delete failed prototypes, expired feature flags and obsolete paths rather than accumulating them. Document experiment owner, hypothesis, timebox/compute budget, exit criterion and cleanup decision.

The [pre-G1 dependency refresh (#148)](https://github.com/trickle-labs/rockstream2/issues/148) is integrated; its recorded evidence and deferred G2 provider gaps remain scoped. Review upstream capabilities before duplicating them; retain independent oracles and affected conformance/negative controls on new pins. Automatic dependency proposals do not waive review or tests. Coordinate further caching/selection and measurement through [#95](https://github.com/trickle-labs/rockstream2/issues/95).

Enforce the dependency direction in [DESIGN.md](DESIGN.md) with an executable crate-graph rule in G0, including transitive/prohibited dependencies and cycle checks; extend to important module/visibility boundaries as warranted. Add negative controls for violations. An exception is scoped, justified, recorded and reviewed; do not add a general dependency to make a local test convenient. Track meaningful dependency growth, duplicate paths, review/rework time and build graph cost as signals, not arbitrary line-count or crate-count quotas.

Keep main integrated through narrow vertical slices; retire unused scaffolding. Independent work proceeds in parallel, bounded by observed integration/review/CI capacity rather than fixed quotas. Simplify within the scope of a change when safe; propose larger simplifications as separate issues with regression evidence. The project values useful behavior and sustainable complexity, not generated code volume.

## 8. Compatibility and sources of truth

Version durable formats from the first persistent prototype; identify disposable experimental formats and isolated datasets explicitly. No compatibility commitment is implied by experimental internals. Never silently interpret an incompatible format or erase durable data; reject unknown/incompatible versions and provide an explicit reset/export/migration path appropriate to the declared profile. Preview releases name their supported API/format versions, upgrade/downgrade and migration limits. Supported production releases enforce their declared compatibility, rollback window, data retention and upgrade promises with tests. Changes to supported contracts require a reviewed ADR/migration plan; this policy does not weaken existing G2–G6 durability or recovery gates.

| Authority | Responsibility |
| --- | --- |
| Detailed design contracts and ADRs | Intended semantics, invariants, alternatives and approved decisions |
| GitHub issues and PRs | Work scope, dependencies, acceptance and actual change/review history |
| Executable tests/models and verification ledger | Reproducible observations and bounded evidence of behavior |
| Versioned capability record (maintained table, release/qualification bundle or registry as needed) | Supported entry points, combinations, guarantees, status and evidence; generate user-facing capability docs and conformance cases where practical when an actual consumer warrants it |
| Qualification bundles and release record | Exact commit/binary, environments, measured limits, provenance and approved public support envelope |

Tests cannot silently redefine a contract, and documentation cannot promote an unverified feature. If sources disagree, stop affected promotion, reconcile them in one reviewed change, and retain the counterexample. A capability begins Planned, may be Implemented (internal/public path exists), Verified (applicable correctness/recovery checks), Qualified (required production-profile evidence), and Supported (explicit approved release commitment). Stages are scoped to specific versions, combinations and deployment profiles; regressions can revoke qualification. Use the existing capability table and owning conformance tests during G0/G1. At preview/release qualification record the full declared support envelope and exact-candidate evidence in a versioned record, reusing the qualification bundle where suitable. Adopt a separate machine-readable registry or generator only when an actual consumer cannot be served by the simpler record; do not duplicate the verification ledger. See [SQL and APIs](docs/reference/sql-and-apis.md).

## 9. Continuous performance engineering and diagnosability

Establish representative microbenchmarks with independent semantic checks for kernel CPU, allocations, codecs, indexes and I/O; run affected ones on performance-sensitive changes when required, with larger regression benchmarks in background. Freeze comparable workload, revision, correctness/retention/durability guarantees and hardware; quantify noise and use repetitions before declaring significant regressions. Track throughput, freshness, tail latency, state/memory and write amplification, object requests, CPU and network across commits. Set resource/performance budgets from G0 measurements, not arbitrary targets; protect named baselines with predeclared limits, bisect suspect revisions, and use the full [qualification protocol](docs/planning/qualification.md) for release and cost claims.

Diagnosability is part of done for significant operations. Produce structured errors and traces with stable operation/contract IDs, logical cut, attempt/generation, blocking dependency and resource/timing context where applicable; expose actionable test/diagnostic commands. Redact credentials, tenant data and sensitive payloads. Test error/metric behavior and keep the overhead bounded. Instrument from the first vertical slice; agents and operators should be able to explain failed tests, stalled progress and resource regressions from retained evidence rather than guess.
