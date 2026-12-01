# Intellectual property and open-source safeguards

This policy governs contributions, reuse, public technical disclosures and release
IP hygiene. It is an engineering and escalation process, not a legal opinion,
patent clearance, extra license restriction or promise of non-infringement.
[LICENSE](LICENSE) remains the license for Rockstream's first-party work;
third-party material retains its applicable terms. Rockstream is not an Apache
Software Foundation project merely because it uses that license.

**Autonomous default:** IP hygiene is part of the existing agent development,
independent review and release-evidence workflow, not a separate milestone,
approval queue, legal project or routine human handoff. This policy requires
no human IP reviewer, paid search, attorney assessment, separate patent
sign-off or recurring per-PR search. Agents have standing authority to apply
the procedures below, choose a compatible alternative within the authorized
design scope, and defer an affected optional mechanism. Existing architecture,
integration and release authority remains unchanged. No agent may waive a
known rights obligation, issue a legal opinion or claim clearance.

## 1. Contributions and rights

Follow [CONTRIBUTING.md](CONTRIBUTING.md). Apache-2.0 sections 2, 3 and 5
provide the applicable copyright and limited contributor patent grants;
section 3 includes patent-litigation termination in the specified circumstances.
Neither these grants nor independent implementation cover unrelated third-party
patent claims. Do not imply universal patent permission, indemnification or
ownership of all contributors' copyrights. Preserve ownership and attribution
evidence; do not invent a copyright owner or year.

For authorized agent work, use existing task authority and provenance; do not
seek repeated human confirmation. Never fabricate authorship, a DCO sign-off,
employer consent or a grant of rights. If third-party or donor rights cannot
be established from available evidence, do not incorporate that material:
use an authorized alternative or defer it. External contributors provide
their own truthful DCO confirmation; independent agents can check it. No CLA
or blanket assignment is required.

## 2. Provenance and third-party materials

Apply the independent implementation boundary in
[research sources](docs/research/sources.md). Public access does not authorize
copying code, tests, diagrams, documentation, data or other assets. Cite
research ideas and independently implement them, or deliberately reuse
material under verified compatible terms. These measures address provenance,
not patent clearance.

For new or materially changed third-party material, use the existing PR,
dependency metadata or donor record to identify the exact upstream
version/commit/path, applicable license and selected alternative where
relevant, permission, modifications and required notices. Reuse lockfiles,
upstream license texts and existing inventory/checks rather than duplicate
records. Include relevant transitive, native, build/test and bundled assets;
distinguish redistribution from build/test use. Review only the changed
rights and obligations; an SPDX expression alone is not conclusive.

Prefer well-understood permissive terms. Preserve required license, patent,
trademark, attribution and modification notices. Check applicable patent
grants and standards obligations; do not infer them from a permissive
copyright license. If terms are missing, incompatible or uncertain, replace
or defer the material instead of requesting an exception or new permission.
Apply the same rules to AI output; investigate suspicious similarity, avoid
confidential or restricted inputs, and never strip attribution or launder
copied material. No routine AI receipt or private prompt history is needed.

## 3. Patent risk and freedom to operate

Prior art is potential evidence about patent validity; freedom to operate
(FTO) concerns rights relevant to actual implementation, activity and
jurisdiction. Neither an old or published idea, an open-source implementation,
an independent rewrite, nor a standard primitive guarantees non-infringement.
Patent rights may affect open-source development, use, distribution and
hosting. Agents conduct preliminary factual screening, not legal clearance.

Use the lightest relevant check in the existing work item and independent
review. No new patent-search job, checklist, report or approval for routine
work within existing reviewed scope.

| Situation | Agent action |
| --- | --- |
| Routine implementation, fixes, refactors, established mechanism within reviewed scope | Continue; cite existing sources only where needed. No repeat search or IP report. |
| New IP-sensitive algorithm, protocol, optimization or material change of scope | Alongside normal design research, run a bounded, targeted search of dated research and potentially relevant patent families; compare actual technical behavior and available status evidence. Reuse prior findings and narrow to the selected mechanism. Run in parallel with unrelated implementation, not as a milestone-wide prerequisite. Record meaningful factual sources and limitations in the existing work item or appropriate restricted evidence. Independent agents review the affected evidence as part of normal review. |
| Concrete credible rights concern | Contain only the affected material/mechanism or distribution; preserve evidence and use a compatible alternative, verified existing permission or omission/deferral. Continue unrelated work. Do not activate or distribute an affected mechanism while a credible concern is unresolved. |
| Release/capability promotion | Reuse current scoped evidence; check distribution-specific license/notice obligations and known unresolved concerns. Refresh only material changes in implementation, deployment territories, distribution, patent status or known claims. No separate FTO certificate, mandatory external counsel or legal approval for a preview or production release. |

A credible concern is supported by specific evidence, e.g. a relevant
potentially enforceable claim whose limitations plausibly map to the selected
behavior, a specific license conflict, uncertain rights to imported material
or an actual rights assertion. A keyword/title match, a competitor patent
portfolio, inability to prove universal freedom to operate or a published
paper alone is not such a finding. Document material uncertainty without
calling it clearance; use a bounded, risk-proportionate search rather than
an open-ended investigation.

Initial research priorities, not new gate prerequisites:

| Adoption point | Mechanisms for targeted screening as selected |
| --- | --- |
| G1 | First-order delta and weighted-bag execution; DBSP-based compilation and lowering |
| G2 | Immutable object data/metadata, conditional publication, admission, checkpoint/overlay and exact-parent recovery |
| G3a | Online view lifecycle, CDC and resumable delivery |
| G3b-S/F/I/P and G5 | Shared arrangements, factorized/higher-order maintenance, logical MVCC, independent scheduling, parameter lifting, pipelining and advanced optimization |
| G4 and selected deployment profiles | Distributed ownership/fencing, reader leases/GC, serving separation, suspension/wake and alternative coordination |

Prioritize G1/G2 and the already-public baseline in parallel with existing
work; do not delay unrelated increments or research all future alternatives
before choosing one. If specific findings warrant deeper investigation,
identify the examined revision/configuration, relevant claim/family,
priority/publication dates, relevant territories, available official status
evidence, technical behavior and alternatives. Use actual claims, not just
abstracts; distinguish granted rights, pending applications, unknown status
and published prior art. Check official registers when relying on status;
record gaps instead of guessing. Patent scope, equivalents, validity,
enforceability and unpublished applications limit what screening can establish.

Independent agents may verify a factual permission or a genuinely distinct
implementation and select it within existing authorization; they may not
declare a disputed claim invalid, unenforceable or legally non-infringed.
If a credible issue cannot be resolved on that basis, leave the affected
mechanism out of the supported scope or stop affected use/distribution,
including reconsidering already-public affected material as appropriate.
A feature flag alone does not resolve existing distribution. Preserve exact
semantic contracts and reference paths where possible; if no authorized
alternative meets the contract, report the scoped blocker. Do not make
human/counsel availability a dependency of unaffected development. A formal
legal opinion, negotiated permission, filing or response to an actual legal
demand is outside agent authority; this policy does not authorize or require
commissioning those services.

## 4. Technical publications and defensive prior art

Extend [the existing research index](docs/research/sources.md) when useful:
record a stable public version, supported publication date, precise technical
teaching, applicable ADR or implementation and limitations. Distinguish a
commit timestamp from actual public availability. Later research does not
automatically invalidate earlier patent claims.

Default to defensive publication through the existing authorized public
design/implementation workflow, not a separate disclosure approval. Preserve
versioned technical explanations, invariants, limitations and reproducible
examples in existing docs, commits and releases. Do not backdate evidence
or expose confidential inventions or restricted material. Public disclosure
can destroy novelty in many jurisdictions; do not publish anything outside
authorized public scope, promise patent ownership or initiate patent filings.

## 5. Releases and concern handling

Use the existing release evidence for the exact distributed source/binary
revision: resolved dependency inventory/SBOM, applicable license texts,
attribution/NOTICE and modification notices, and disposition of known rights
concerns. Include Apache-2.0 and applicable third-party obligations for the
actual distribution, including vendored or linked material. Reuse the
existing pinned dependency/license checks and build provenance; no separate
IP release report or additional legal sign-off. Missing applicable license
obligations or unresolved credible rights concerns still block the affected
distribution. An SBOM and a screening result are not patent clearance.
Existing release authorization remains separate.

A contributor or rights holder may use an established private contact channel,
or request private contact via a minimal public issue without confidential
details. Preserve relevant evidence and report a concrete blocker through
existing project channels; do not delete evidence, make admissions, negotiate
rights or contact asserting parties on behalf of the project. Use existing
authorized containment and alternative-design procedures; an actual legal
demand cannot be adjudicated by agents.

Keep sensitive claim analysis and correspondence in an authorized restricted
location if available; do not create or publish such a record in a public
repository. Do not claim privilege for agent research. If no authorized
restricted location exists, record only non-sensitive factual scope and the
necessary blocker/disposition; do not fabricate or conceal material facts.
Independent agents review evidence and technical choices, not legal clearance.

## References

- [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0.html),
  especially sections 2–5, 7–9.
- [Apache licensing FAQ](https://www.apache.org/foundation/license-faq) and
  [license application guidance](https://www.apache.org/legal/apply-license.html).
  ASF-specific governance requirements do not automatically apply to this project.
- [Developer Certificate of Origin 1.1](https://developercertificate.org/).
- [Patentstyret FTO search service](https://www.patentstyret.no/en/patent/search-services/freedom-to-operate-search)
  (search results require separate interpretation).
- [European Patent Register](https://register.epo.org/),
  [Espacenet](https://worldwide.espacenet.com/),
  [WIPO PATENTSCOPE](https://patentscope.wipo.int/) and
  [USPTO Patent Center](https://patentcenter.uspto.gov/) for discovery/status
  research; check the official register for each relevant jurisdiction.
- [EPO guidance on prior art and public availability](https://www.epo.org/en/legal/guidelines-pct/2026/g_iv_1.html).
