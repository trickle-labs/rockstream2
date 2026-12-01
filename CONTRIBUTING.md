# Contributing to Rockstream 2

Thank you for your interest in Rockstream 2. We welcome bug reports, minimal
reproductions, workload descriptions, correctness investigations, benchmarks,
design feedback, and documentation corrections.

Rockstream 2 is a cloud-native, SQL-first incremental view maintenance (IVM)
database. We are building and verifying it incrementally; see the
[README](README.md) for the current state of the project.

## How we develop Rockstream 2

Rockstream 2 uses an **issue-first, maintainer-led, agent-first contribution
model**. Implementation of project code is reserved to the maintainers, who
use coding agents as their primary implementation workforce.

**We do not accept external code pull requests, whether written by hand or
with AI assistance.** This includes small fixes, committed tests, build
scripts, CI and other executable implementation material.

External contributors help us understand what to build and why. Maintainers
own product and architectural decisions, prioritize work, and authorize
implementation. Their coding agents implement, test, independently review,
and integrate authorized work under the existing project policies.

This model keeps implementation within a consistent architectural and
verification context. A useful counterexample or well-described workload is
often more valuable than a patch.

## Ways to contribute

| Type | Where to start |
| --- | --- |
| Bug or correctness discrepancy | [Open an issue](https://github.com/trickle-labs/rockstream2/issues/new) with a minimal reproduction and expected versus actual behavior. |
| Feature request or design idea | [Open an issue](https://github.com/trickle-labs/rockstream2/issues/new) describing your use case and desired outcome. |
| Usage question | Search [existing issues](https://github.com/trickle-labs/rockstream2/issues), then open an issue if needed. |
| Benchmark or investigation | Share the revision, workload, environment, methodology, and findings in an issue. |
| Documentation correction | Report the file, section, and suggested correction in an issue. |
| Proposed implementation or fix | Describe your approach in an issue; maintainers arrange implementation. |
| Security vulnerability | Follow [Security vulnerabilities](#security-vulnerabilities); do not report it publicly. |
| Licensing or IP concern | Follow [IP_POLICY.md](IP_POLICY.md#5-releases-and-concern-handling); keep confidential details private. |

Minimal SQL examples, test scripts, and benchmark programs are welcome as
evidence in issues. They do not need to be PRs or ready to merge. Maintainers
decide whether to incorporate material under the
[contribution rights and sign-off](#contribution-rights-and-sign-off) policy.

## Reporting a bug

Search existing issues first. If the problem is new, include what is relevant:

- Expected and actual behavior, affected component, and exact revision.
- Minimal schema, SQL query, fixture, or transaction history, including
  transaction boundaries and a reproduction command.
- For correctness discrepancies, the input cut or epoch, observed rows or
  emitted changes, and independently established expected results.
- For recovery or concurrency problems, fault site, seed, schedule,
  acknowledgements, and state before and after restart.
- Relevant platform, dependency versions, storage backend, resource limits,
  logs, errors, or traces.

Distinguish observed failures from hypotheses. If possible, reduce the problem
to a deterministic replay. You do not need to know the root cause or provide a
fix. Redact credentials, private data, and sensitive payloads.

## Suggesting an improvement

Check the [implementation plan](docs/planning/implementation-plan.md),
[requirements](docs/planning/requirements.md), and existing issues.

Start from the problem rather than a particular implementation. Explain what
you want to accomplish, why current behavior is insufficient, who benefits,
and any known correctness, compatibility, resource, or performance constraints.
Examples, workarounds, and design suggestions are welcome. Maintainers may
choose a different approach or defer work that does not fit the roadmap.

## Pull requests and forks

An open issue is not an invitation to implement project code. External code
PRs may be closed without code review, regardless of their size or quality.
Please describe the problem and share your reasoning or evidence instead.

External non-code PRs are exceptional and require an explicit maintainer
invitation and agreement on scope. Reporting a typo or missing documentation
in an issue is already a complete contribution.

Maintainers and their authorized agents follow the existing
[agent operating model](docs/design/agent-development.md). Repository-authorized
automation, such as Dependabot, may continue to propose updates; it is not an
external contribution channel and does not bypass independent review or
applicable verification.

This upstream contribution policy does not restrict anyone's rights under
[Apache-2.0](LICENSE), including the right to use, modify, redistribute, or
maintain a fork of the software.

## AI-assisted contributions

We welcome the use of AI tools to investigate problems, minimize reproductions,
evaluate ideas, and prepare useful reports. AI assistance does not create an
exception to the policy against external code PRs.

You remain responsible for your submissions. Verify claims and commands against
the actual repository, distinguish planned features from supported ones, and
never invent test results or benchmarks. Avoid speculative or high-volume
reports that create disproportionate triage work.

Follow [IP_POLICY.md](IP_POLICY.md#2-provenance-and-third-party-materials) for
AI-generated and third-party material. Do not submit confidential or restricted
material, expose secrets, or fabricate rights attestations.

## Security vulnerabilities

**Do not disclose suspected security vulnerabilities publicly.** Use the
[Security tab](https://github.com/trickle-labs/rockstream2/security) for private
vulnerability reporting if enabled. Otherwise, contact a maintainer through an
established private channel or request private contact in a minimal public
issue without including vulnerability details.

Include the affected revision, impact, prerequisites, and reproduction in
the private report. Test only systems you are authorized to use.

## Community expectations

Keep discussions constructive and focused on the technical problem. Use public
issues for ordinary coordination. Avoid duplicate reports, repeated status
requests, unnecessary maintainer mentions, and unsolicited PRs.

Maintainers may close or defer issues that are out of scope, insufficiently
reproducible, inactive, or incompatible with project constraints. An open
issue is not a promise of implementation or a response by a particular date.

## Licensing

Rockstream 2 is licensed under [Apache-2.0](LICENSE). Unless explicitly
designated otherwise under section 5, intentional contributions for inclusion
are submitted under that license. The project does not accept contributions
with additional or incompatible terms without explicit review and agreement.
See [IP_POLICY.md](IP_POLICY.md) for provenance, reuse and IP escalation.

## Contribution rights and sign-off

These requirements govern material submitted for inclusion, including invited
non-code contributions. They do not establish an external code PR path.

External human contributors must confirm that they have the right to submit
their contribution under the indicated license, including any required
employer or third-party permission. Use the
[Developer Certificate of Origin, version 1.1](https://developercertificate.org/)
(DCO) as the standard confirmation: read it before signing and add your
own truthful sign-off to each contribution commit using:

```sh
git commit -s
```

Use an identity and email you are authorized to use (GitHub's noreply address
is fine if it identifies your own account). The sign-off is a rights
attestation, not a cryptographic signature, copyright assignment or a new
patent license. For web-editor or squash workflows, an explicit DCO 1.1
confirmation by the actual contributor in the PR covering the submitted
commits is acceptable after reviewer verification. Do not sign for another
person. Existing history is not retroactively certified or rewritten.

For authorized agent-authored changes, record human authorization and
provenance in the existing issue/PR as applicable. Agents may not fabricate
a personal DCO sign-off or certify a human's rights. The maintainer remains
responsible for authorized internal contributions; if rights or contributor
authority are uncertain, hold the affected change until the responsible
human resolves them. This preserves normal authorized agent integration
without treating agent output as a legal attestation. For external
agent-assisted contributions, the submitting human must provide the same
confirmation as any other external contributor.

No blanket CLA or copyright assignment is required. A specific permission or
agreement may be necessary where the rights to a contribution are unclear.

Before incorporating material directly contributed outside a contribution PR
(for example, SQL reproductions or benchmark scripts in issues), verify its
provenance and rights. Obtain the actual contributor's explicit, truthful
DCO 1.1 confirmation identifying the material; record it in the implementation
PR or link to their confirmation in the original issue. Reviewers verify that
the confirmation covers the actual material. A maintainer's or agent's commit
cannot substitute for the contributor's confirmation. If rights are uncertain,
hold incorporation; consider an independently authored reproduction in
accordance with [IP_POLICY.md](IP_POLICY.md).

Reuse of independently published third-party material under verified compatible
licenses follows [IP_POLICY.md](IP_POLICY.md) and does not require a new DCO
confirmation from the upstream author.

Follow [IP_POLICY.md](IP_POLICY.md) for provenance, license compatibility,
notices, patent-risk escalation, and release IP assessment; see [NOTICE](NOTICE).
Unresolved rights or credible IP concerns block affected adoption or distribution.
Routine authorized work within reviewed scope needs no new legal approval.

---

## Engineering workflow

Start with [AGENTS.md](AGENTS.md) and [DEVELOPMENT.md](DEVELOPMENT.md);
use the existing issue, PR and independent review workflow. Include relevant
third-party sources, permissions, licenses and notices with the PR when
introducing or changing external material. Report suspected licensing or IP
issues as described in [IP_POLICY.md](IP_POLICY.md#5-releases-and-concern-handling).

This workflow is for maintainers and their authorized coding agents; invited
external non-code contributors follow the applicable parts only.

- [AGENTS.md](AGENTS.md) is the mandatory entry point for implementation and
  independent review agents, including its required foundational policies.
- [DEVELOPMENT.md](DEVELOPMENT.md) owns risk-based checks and integration;
  use the commands and prerequisites in the [README](README.md#full-fast-baseline).
- Use the existing [PR template](.github/pull_request_template.md) for evidence,
  applicable contribution rights, and review.

No separate routine human approval is required for authorized work. Independent
review and successful applicable checks on the exact current integration
revision remain required. Merge is not qualification or release authorization.

Thank you for helping make Rockstream 2 more correct, simpler, and easier to
operate.
