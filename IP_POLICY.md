# Intellectual property and open-source safeguards

This policy governs contributions, reuse, public technical disclosures and release
IP hygiene. It is an engineering and escalation process, not a legal opinion,
patent clearance, extra license restriction or promise of non-infringement.
[LICENSE](LICENSE) remains the license for Rockstream's first-party work;
third-party material retains its applicable terms. Rockstream is not an Apache
Software Foundation project merely because it uses that license.

## 1. Contributions and rights

Follow [CONTRIBUTING.md](CONTRIBUTING.md). Apache-2.0 sections 2, 3 and 5
provide the applicable contribution copyright and limited contributor patent
grants. Section 3 includes patent-litigation termination for the work in the
circumstances specified there. Neither these grants nor an independent
implementation confer permission under unrelated third-party patents.
Do not imply that the project owns all contributors' copyrights, that every
dependency grants patent rights, or that the license offers indemnification.
Preserve existing ownership and attribution evidence. Do not add a copyright
owner or year without a factual basis.

Humans are responsible for rights to material they submit, including authorized
agent-assisted work. Record the actual source and permission for imported
material, and do not attribute authorship, sign a certificate, assert an
employer's consent or accept legal terms on somebody else's behalf. Escalate
uncertain employment, contractor, corporate, commissioned-work or donor rights
to the maintainer; obtain appropriate written permission before accepting the
affected material. No blanket copyright assignment or CLA is required by this
policy; a specific grant or agreement may be needed for unusual contributions.

## 2. Provenance and third-party materials

- Apply the independent implementation boundary in
  [research sources](docs/research/sources.md). Public accessibility is not
  permission to copy code, tests, diagrams, documentation, data or other assets.
  Cite technical ideas and use independently authored implementations/tests,
  or deliberately reuse material under verified compatible terms.
- For a new or changed dependency, vendored asset, donor port or generated
  artifact containing third-party material, record upstream identity, exact
  version/commit and path, applicable license(s) and selected alternative
  where relevant, modifications, required notices and permission/approval
  evidence in the existing PR or donor record. Include build/test dependencies,
  native libraries, bundled tools, images and assets in the relevant inventory;
  distinguish what is actually redistributed from what is only used to build
  or test. Check transitive obligations and the intended integration and
  distribution model. A declared SPDX expression or registry label alone is
  not conclusive evidence of rights.
- Prefer well-understood permissive licenses with compatible obligations.
  Do not import material with unknown, missing, incompatible, source-available
  or otherwise restrictive terms without resolving actual rights and
  compatibility; seek maintainer and legal review where needed. Do not
  assume a permissive copyright license supplies a third-party patent grant.
  Review standards-related licensing obligations when adopting a mechanism
  that may require them. Preserve upstream license, patent, trademark and
  attribution notices and mark modified upstream files as required.
- AI output is subject to the same policy: no copying from unauthorized
  sources, no confidential or restricted material in prompts or commits,
  no laundering through translation or regeneration. Investigate suspicious
  similarity or uncertain provenance; replace or obtain permission rather
  than silently stripping attribution. Record meaningful external sources
  and imported material, not private prompts or routine AI usage receipts.

## 3. Patent risk and freedom to operate

Distinguish technical prior art (potential evidence about patent validity)
from freedom to operate (FTO: rights relevant to a specific implementation,
activity and jurisdiction). Independent development, research publication,
open-source availability, a different language, elapsed time or use of a
standard primitive is not by itself a defense or a clearance finding.
Patent rights can affect development, distribution, use and commercial hosting,
including open-source and noncommercial activities. Counsel determines the
applicable law and scope.

Use the existing ADR/issue/PR workflow to identify IP-sensitive mechanisms
when a new algorithm, storage/publication protocol, reuse decision or release
changes the risk. Routine implementation of an already reviewed mechanism
within its reviewed scope does not require a new blanket patent search.
Do not introduce a separate approval queue or a public patent watchlist.

Initial targeted review scope (not findings of infringement and not an
amendment to technical gate acceptance):

| Adoption point | Mechanisms to screen before affected adoption |
| --- | --- |
| G1 | First-order delta and weighted-bag execution; DBSP-based incremental compilation, join/aggregate lowering |
| G2 | Immutable object data/metadata, conditional publication, admission, checkpoint/overlay and exact-parent recovery |
| G3a | Online view lifecycle, CDC and resumable delivery |
| G3b-S/F/I/P and G5 | Shared arrangements, factorized/higher-order maintenance, logical MVCC, independent scheduling, parameter lifting, pipelining and advanced optimization, as selected |
| G4 and selected deployment profiles | Distributed ownership/fencing, reader leases/GC, serving separation, suspension/wake and alternative coordination |

The maintainer owns the scope, including the actual implementation and intended
countries of development, distribution, use and deployment. Start with G1/G2
because work is underway; review the existing public baseline too. Use a
qualified patent professional for targeted FTO searches and claim interpretation
when the risk warrants it, and obtain a release-specific counsel assessment
before the first external runnable preview or commercial deployment (whichever
is earlier) covering the mechanisms actually offered and intended territories.
Refresh at material changes in architecture, distribution, claims/status,
territories or release scope; confirm disposition at release authorization
rather than repeat unchanged searches for each PR.

For a credible issue or counsel-directed search, the restricted working record
should identify the examined revision/configuration, claim and patent family,
priority/publication dates, relevant jurisdictions, verified legal status,
claim limitations mapped to actual behavior, possible alternatives or licenses,
owner, disposition and review triggers. Check official national/regional
registers; a search result or abstract is not an infringement conclusion.
Published applications and unavailable/unpublished applications remain
limitations of any search. Do not claim universal patent safety. Counsel
evaluates claims, applicable equivalents, validity, enforceability and
permissions. Agents can support factual research, not provide clearance.

Keep the affected adoption or release on hold when a credible concern is
unresolved; unrelated authorized work may proceed. Options include an
appropriately reviewed alternative design, a verified license/permission,
omission or other counsel-advised resolution. Preserve the semantic contracts
and independent baseline where possible; a fallback or feature flag does not
itself make existing public distribution or use safe. The maintainer
authorizes the disposition, with qualified advice where needed. Do not
announce a non-infringement finding or negotiate rights on behalf of the project.

## 4. Technical publications and defensive prior art

Extend [the existing research index](docs/research/sources.md) rather than
maintain a duplicate registry. For substantive mechanisms, record a stable
versioned public reference, documented publication date (distinguish a
submission/commit date from evidence of actual public availability), precise
technical teaching, applicable ADR or implementation and limitations. Prior art
must be evaluated against the relevant claim and date; later publications do
not automatically invalidate earlier patents.

Publish technically reproducible design explanations and versioned code for
approved open mechanisms, with invariants, algorithms, limitations and
examples. Keep public tags/releases and dated references to establish what
was disclosed and when; do not backdate evidence. For potentially patentable
new project inventions, the maintainer decides whether to publish defensively
or seek advice about filing before public disclosure. Disclosure can destroy
novelty in many jurisdictions. Do not publish confidential inventions,
counsel communications, or a third party's restricted material in order to
create prior art. No patent filing or licensing commitment is authorized by
this policy.

## 5. Releases and concern handling

Before an external runnable distribution, the release owner records the
exact source/binary revision, distribution contents, resolved dependency
inventory/SBOM, license compatibility disposition, relevant license texts,
attributions and applicable NOTICE material. Include the full Apache-2.0
license with source and binary distributions; include applicable NOTICE and
other required third-party notices, including for vendored or statically
linked material, and upstream modification notices. An SBOM is an inventory,
not license compliance or patent clearance. Use the existing development
license/dependency checks and approved, pinned tools; missing obligations or
unresolved rights block affected distribution. No routine publication of
crates, signing or release is authorized here.

A rights holder or contributor with a credible concern can contact a
maintainer through an established private channel; if none is available,
request private contact via a minimal public GitHub issue without posting
confidential details. Do not promise confidentiality through a public issue.
Preserve relevant commits, sources, dependency identities and communications,
notify the maintainer promptly, and do not delete evidence, make admissions,
offer a license or contact an asserting party on the project's behalf.
The maintainer coordinates counsel and any appropriate containment, correction,
notice, redesign or release decision. Preserve accurate public engineering
records; do not suppress known concerns or use confidentiality as a reason to
continue an unresolved affected adoption.

Keep claim charts, legal opinions and sensitive correspondence in a
maintainer-controlled restricted location, with confidentiality/privilege
arrangements directed by counsel. Public PRs need only the technical scope and
review disposition necessary for integration, not speculative legal conclusions
or confidential materials. Independent reviewers verify relevant engineering
and provenance evidence; they do not certify legal clearance.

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
