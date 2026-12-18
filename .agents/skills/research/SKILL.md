---
name: research
description: Investigate a scoped question using primary sources and preserve decision-quality evidence when explicitly invoked or selected by Wayfinder.
---

# Research

Read [AGENTS.md](../../../AGENTS.md) and the required policies before acting. This skill does not authorize implementation, experiments, qualification, infrastructure, spending, promotion or resumption of paused work. The [roadmap](../../../docs/planning/implementation-plan.md) and existing delegation determine scope.

Define the question, decision that depends on it, pinned baseline, scope, budget and stop conditions. Read the existing owning issue, relevant repository code, decisions, failures and corrected findings before researching. Avoid repeating evidence unless a material change or specific gap warrants it.

- Use primary sources: exact source revisions, official documentation, standards, original papers and existing verified experiments. Read enough context to check the claim and whether it applies to the selected version, configuration and failure model.
- Separate measurements, source observations, analytical bounds, assumptions, untested hypotheses and outstanding evidence. Link precise source references. Explain what the evidence rules out and what it cannot establish.
- Seek the strongest competing explanation and meaningful counterexample. Compare alternatives under the same guarantees and include operational and economic consequences where material.
- Use independent research or correctness review when the [agent operating model](../../../docs/design/agent-development.md) calls for it or the authorized work benefits. Give delegates a narrow question, baseline, required policy context, budget and evidence destination. Do not duplicate the owner's work or automatically launch additional sessions.
- Record findings once in the existing owning issue or PR using the [decision trace](../../../docs/design/agent-development.md#decision-traces-and-learning), or return them to the authorized owner if posting is outside scope. Link durable artifacts only where genuinely needed and authorized. Preserve failures and corrections. No mandatory research branch or duplicate report.

End with a supported answer or an explicit unresolved gap, its consequence, and the smallest discriminating next observation. A source review is not an experiment or qualification. Leave maintainer-owned decisions to the maintainer.

Adapted for Rockstream from Matt Pocock's [research](https://github.com/mattpocock/skills/blob/61703f8f71d668e40369940cc95e0d758d02e67b/skills/engineering/research/SKILL.md) at `61703f8f71d668e40369940cc95e0d758d02e67b`. See the [upstream MIT notice](LICENSE).
