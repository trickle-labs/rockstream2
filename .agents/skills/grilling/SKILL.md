---
name: grilling
description: Interview the maintainer to resolve consequential product or design decisions, when explicitly invoked or selected by Wayfinder.
---

# Grilling

Read [AGENTS.md](../../../AGENTS.md) and the required policies before acting. This skill does not authorize implementation, experiments, qualification, infrastructure, spending, promotion or resumption of paused work. The [roadmap](../../../docs/planning/implementation-plan.md) and existing delegation determine scope.

Use the existing decision question and evidence. Build a tree of decisions: each answer can unlock narrower questions. Recover settled decisions first and ask only what remains open.

1. Inspect the owning specifications, code, prior decisions and current evidence. Look up facts yourself. Use [research](../research/SKILL.md) for substantial gaps within the authorized scope. Use [domain-modeling](../domain-modeling/SKILL.md) for ambiguous concepts.
2. Determine which questions can be answered now without assuming other unanswered decisions. Ask one substantive question at a time by default. Group genuinely independent questions only if the maintainer prefers it.
3. For each question explain the stakes, viable options, your recommendation, evidence, counterarguments and implications. Make the recommendation easy to accept, reject or amend. Avoid leading questions that hide alternatives.
4. Wait for the maintainer's answer before treating the question as resolved. Recompute the remaining questions. Surface contradictions, changed assumptions and missing facts. Do not infer consent from silence or from an agent's recommendation.
5. Summarize the confirmed choices, still-open questions, risks, and affected contracts. Obtain explicit confirmation of the resulting decision when it changes product commitments or authorizes investment. Record the answer in the existing authorized decision trace or hand it back to [Wayfinder](../wayfinder/SKILL.md) for resolution.

Stop when the scoped question is answered or a real hold is identified. A confirmed interview is not an implementation commission. Preserve the maintainer's actual decisions and allow rejection or deferral.

Adapted for Rockstream from Matt Pocock's [grilling](https://github.com/mattpocock/skills/blob/61703f8f71d668e40369940cc95e0d758d02e67b/skills/productivity/grilling/SKILL.md) at `61703f8f71d668e40369940cc95e0d758d02e67b`. See the [upstream MIT notice](LICENSE).
