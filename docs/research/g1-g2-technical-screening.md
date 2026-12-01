# G1/G2 mechanism and technical-precedent investigation

**Date:** 2026-12-01. **Work item:** [#210](https://github.com/trickle-labs/rockstream2/issues/210).
**Examined main revision:** [`1691f2e51bff393af189e4f8b11c86cf2ab3a8f8`](https://github.com/trickle-labs/rockstream2/commit/1691f2e51bff393af189e4f8b11c86cf2ab3a8f8).
This is bounded technical screening under [IP_POLICY.md](../../IP_POLICY.md),
not a legal opinion, freedom-to-operate certification or capability promotion.
The initial research budget was approximately two aggregate agent-hours,
excluding independent review and ordinary repository checks.

## 1. Decision and scope

Continue the inspected first-order, plan-local G1 implementation and unaffected
G2 semantic/protocol work. The investigation found a specific unresolved concern
in the durable composition of changing table-data file sets and regenerated
metadata-file sets, including backend manifests. Resolve that representation
within the existing G2 layout work through
[#211](https://github.com/trickle-labs/rockstream2/issues/211). It covers both the
unselected G2 layout and already-public G0 SlateDB-backed paths; their experimental
status is not a resolution. No replacement is selected or qualified here.

The public record contains observed behavior, dated technical sources, necessary
engineering dispositions and limitations. No authorized restricted destination
was verified for a reusable detailed claim record. Accordingly, this document
does not publish a claim chart, speculative infringement assessment or patent
watchlist. It does not assert privilege or conceal the scoped unresolved blocker.
The existing [concern-handling policy](../../IP_POLICY.md#5-releases-and-concern-handling)
governs that boundary.

Reading covered the required policies, owning semantics/storage specifications,
implementation plan, relevant ADRs and evidence, actual G1 crates and G0 storage
probes. Code links below are navigation into this repository; the observations
refer to the exact revision above. No new tests, benchmarks or provider
qualification were executed as part of the research itself. PR verification is
recorded separately in the PR, not inferred from historical evidence.

## 2. Mechanism inventory

### G1: implemented paths and remaining compiler work

| Mechanism | Observed status and implementation evidence | Technical precedent / engineering implication |
| --- | --- | --- |
| Weighted multisets, insertions, retractions and updates | [Core types](../../crates/rock-core/src/lib.rs) use checked signed weights and typed rows. Updates are old-row retraction plus new-row insertion; completed source bags cannot contain negative multiplicities. Numeric descriptors and widened preparation exist, but the complete SQL numeric matrix is unfinished. | Bag IVM and signed Z-relations predate DBSP; retain checked machine arithmetic and declared SQL behavior. |
| Typed relational IR | [Algebra](../../crates/rock-algebra/src/lib.rs) represents typed source/project/filter/inner-join/count semantics with an independent complete-bag evaluator. The [SQL adapter](../../crates/rock-sql/src/lib.rs) exposes only a bounded subset. | Codd, duplicate-aware IVM and DBSP inform different layers. This is not a completed general SQL incremental compiler. |
| First-order linear delta execution | [`Engine`](../../crates/rock-engine/src/lib.rs) transforms changed rows through a fixed projection/filter chain, consolidates deltas and prepares fallible changes before commit. Its constructor rejects join/count plans. | Continue direct first-order lowering; no higher-order materialized derivative hierarchy was observed. |
| Incremental inner join and indexed state | [`JoinEngine`](../../crates/rock-engine/src/join.rs) supports two distinct direct sources with optional positional renaming. Current state is indexed by key in plan-local maps. It computes `delta_left JOIN old_right + new_left JOIN delta_right`. | This includes the required simultaneous-change cross term. That term is not a recursively maintained higher-order derivative hierarchy. Preserve it, key-local work and resource checks. General composition and self-joins remain open. |
| Aggregation and initialization | COUNT's grouped/ungrouped, NULL and empty-input semantics exist in the [batch reference and tests](../../crates/rock-algebra/tests/count.rs). The [W1-G kernel](../../crates/w1g-kernel/src/lib.rs) implements a fixed join/aggregate fixture. | `Q(empty)` can contain COUNT's zero row. Do not describe these as a general incremental aggregate/compiler implementation. |
| Complete epochs and result visibility | `Engine` and `JoinEngine` prepare then commit a complete epoch; errors retain the previous state and permit retry. Empty epochs have explicit behavior. | Preserve complete transactions and atomic in-memory visibility. This does not establish G2 durable atomic publication. |
| Logical time and runtime | Checked domain-local scalar `Epoch`, fixed acyclic routines and current-state arrangements are implemented. No retained lattice-indexed difference history or runtime-generated general differential-dataflow graph was observed in these paths. | This full behavioral distinction matters more than the word “scalar”: a total order alone is not a general patent distinction. |
| DBSP direction and later mechanisms | [Semantic design](../design/semantics-and-compiler.md) commits to semantic laws and direct first-order lowering. Shared arrangements, factorization, independent consumers, arbitrary-cut history, recursion and broader higher-order compilation are later capabilities. | Continue the current scope. Those optional mechanisms are not prerequisites for G1 and are not cleared by this investigation. |

The relevant donor check used Rockstream v1 at
[`d3f973a84f4263bedd6505039d7f469d4708c478`](https://github.com/trickle-labs/rockstream/tree/d3f973a84f4263bedd6505039d7f469d4708c478),
including weighted-set and join behavior. The
[existing donor register](../planning/g0-donor-register.md) remains the provenance
record: retained semantic regressions do not import the donor's coupled storage
architecture. This research imports no third-party implementation, test fixtures
or expressive material and makes no new permission claim from independent work.

### G2: contracts, candidates and executed prototypes

| Mechanism | Actual status and evidence | Boundary to preserve |
| --- | --- | --- |
| Object-native authority and conditional metadata root | [Storage specification](../design/consistency-and-storage.md) and [ADR 0003](../adr/0003-publication-and-metadata.md) propose one logical root, initially one operation per CAS and a compact immutable metadata manifest. Bounded root-CAS probes exist; production metadata/storage crates do not. | Atomic expected-parent, generation, catalog, pin and operation-outcome validation is a contract; the physical metadata representation is the affected open choice. |
| Accepted input versus published results | Architecture commits accepted input separately from complete result intervals. | Acceptance cannot certify result publication; recovery retains accepted obligations even with zero views. |
| Immutable transaction/output traces and publication | [`w1g.rs`](../../probes/g0-2/slate/src/w1g.rs) writes actual per-cut query-result deltas, digests and a conditionally replaced root. Both `delta-index` and `pure-history` use SlateDB. | This is already-public executable behavior. Its outer root is mutable; backend manifests still require separate examination. |
| Checkpoints and bounded overlay | [`overlay_probe.rs`](../../probes/g0-2/slate/src/overlay_probe.rs) exercises post-publication apply, count/byte caps and checkpoint registration before trimming. The hybrid layout remains a candidate under [ADR 0013](../adr/0013-minimum-mechanisms-and-independent-qualification.md). | Preserve durable registration/protection, atomic applied-cut accounting and backpressure. A probe is not full layout qualification. |
| Exact-parent recovery | [`exact_parent.rs`](../../probes/g0-2/slate/src/exact_parent.rs) exercises registered checkpoint selection, orphan exclusion, ownership takeover and stale/wrong-parent negative paths. | Reopening backend latest state is not authority to serve; retain exact committed lineage. |
| Logical MVCC | G2 promises retained published interval-boundary cuts and protected pins; arbitrary interior cuts belong to G3b-I. | Preserve exact retained results, including nonlinear outputs, without importing the later arbitrary-cut mechanism. |
| Ownership and stale writers | Root generation predicates and backend writer epochs have separate roles. | A write fence does not protect an old process's local read pins. G2 retains confirmed predecessor stop/drain before replacement serving or physical GC. |
| Idempotency and ambiguous responses | [`serialized.rs`](../../probes/g0-2/slate/src/serialized.rs) and [`metadata_response_loss.rs`](../../probes/g0-2/slate/src/metadata_response_loss.rs) exercise stable operation identities and outcome reconciliation. | Every alternative must preserve durable outcomes and bounded retry/retention; a timeout is not evidence of failure to commit. |
| Maintenance/serving and suspension | Distinct logical roles inside one owning G2 process, with stop/recovery from authoritative storage. | Separate pools, distributed leases, fleet drain/wake and optional Raft remain G4; single-process recovery does not imply those capabilities. |

### SlateDB primitives versus Rockstream composition

The actual probe pin is **SlateDB 0.18.1**, upstream commit
`7351512d73244c6254a0349b3d1a88e5a3420eb5`, released 2026-11-07. The
[dated source index](sources.md#persistence-concurrency-and-recovery) links its
original license, manifest store and transaction-object implementation. The
manifest store uses numbered immutable objects and create-if-absent publication;
latest-version discovery includes a LIST fallback. It is not simply an overwrite
of Rockstream's root. The older 0.17.0 documentation link in the architectural
research index is not the current probe dependency or proof of a no-LIST path.

Apache 2.0 section 3 grants defined contributor-licensable patent rights for the
contribution and submitted work combination. It does not establish permission
for every third-party claim or Rockstream composition. No applicable permission
resolving the identified metadata concern was verified. Preserve Apache 2.0 and
all current notices. The [0.18.1 refresh evidence](../../evidence/g0-2/slatedb-0.18.1-refresh.md)
also leaves provider/checkpoint/ownership qualification scoped; this research
does not turn bounded Silo observations into live Azure or production evidence.

## 3. Dated research and bounded patent coverage

The expanded [dated reference set](sources.md#5-dated-technical-disclosure-and-prior-art-research)
records original papers and pinned repository sources. It separates relational
algebra, duplicate-aware first-order maintenance and signed Z-relations from later
DBToaster, Differential/Naiad, shared-arrangement and DBSP contributions. It also
separates long-established versioning, optimistic validation, logging, shadow
state and stale-request fencing from contemporary object-store compositions.
Later publications are not automatically invalidating prior art against earlier
priority dates. Repository timestamps are not proof of first public availability.

**Search performed:** the four supplied patent references were independently
resolved to publication/application records and their independent claims read.
Dependent limitations were checked where they could otherwise create a false
distinction. Focused continuation/parent review covered the strongest metadata
and materialized-refresh families. Additional discovery addressed stream-based
query compilation, symbolic incremental expressions, DML-sequence simplification,
file-level transaction conflicts, deletion vectors and conditional object writes.
Discovered titles without retrieved claims were not classified as cleared.

| Coverage dimension | Completed scope and remaining limit |
| --- | --- |
| Organization leads | Focused Microsoft, Snowflake, Cornell, Databricks, Oracle, IBM, Google, Amazon, Materialize and Feldera queries; Starcounter emerged through technical discovery. These were not exhaustive portfolio searches or ownership presumptions. |
| Reproducible discovery terms | Combinations of organization/inventor names with `incremental view maintenance`, `differential dataflow`, `DBSP`, `immutable storage`, `database metadata`, `transaction log`, `compare-and-swap` and `manifest`; exact identifiers and continuation/family links for the supplied leads. |
| Strongest metadata family | Initial grant and four related US grants received independent-claim inspection; two additional cache/transfer grants and international edges were identified but not fully claim-examined. A correction notice was found, but its operative text was not retrieved. This gap was not treated as clearance. |
| Refresh and concurrent-file families | Initial refresh grant plus two parents inspected; a child application was discovery-only. Selected related US file-conflict grants were compared with serialized expected-root validation, not presumed equivalent from their titles. |
| United States | Google Patents supplied discovery, bibliographic relationships and grant text. Official Gazette notices provided limited historical evidence. Patent Center, assignment/current-fee and official document retrieval did not yield complete current records. Current enforceability and ownership were not verified. |
| Europe, PCT and Norway | Relevant WO/EP counterparts were identified. Espacenet, PATENTSCOPE, European Patent Register and Norwegian register attempts were blocked or returned no usable case record. No complete European prosecution, national validation or Norwegian status finding was established. |
| Stop rule | Further discovery was stopped when results repeated examined families, concerned optional mechanisms, or would not change the immediate engineering decision. The next useful effort is the one scoped representation decision, not a larger portfolio inventory. |

Territorial assumptions are the United States, Norway and relevant European
deployments/distributions as initial screening priorities, not worldwide coverage.
A WO publication is not a worldwide grant. An EP record is not proof of effect
in every country; [Patentstyret's validation guidance](https://www.patentstyret.no/en/patent/european-patent/about-validation)
explains the separate Norwegian validation requirement. Norway is outside the
Unitary Patent system. No deployment territory is represented as cleared.

## 4. Engineering dispositions

These are the task's operational classifications, not legal verdicts.

| Finding / classification | Evidence and practical decision |
| --- | --- |
| **Established technical precedent:** relational operations, duplicate-aware first-order changes, signed bags, versioning, logging and optimistic validation | Dated sources establish teachings, not patent rights. Continue using the simplest contract-satisfying form and independently verified semantics. No redesign is justified merely by patents in these broad fields. |
| **Material technical distinction:** current fixed G1 execution versus the examined general differential/higher-order mechanisms | Fixed current-state routines, no maintained higher-order derivative hierarchy and no observed general lattice-indexed execution graph support continuing the inspected code. Scalar time, implementation language and different names alone would not establish this distinction. Future compiler lowering needs mechanism-specific reuse/refresh when it changes these facts. |
| **Material technical distinction:** explicit logged changes and serialized root checks versus examined refresh-discovery/file-conflict mechanisms | The current design does not discover missing updates by merging the source table with its materialized view, or rebase concurrent file transactions using predicate-derived read sets. Continue explicit delta ingestion and exact-parent conditional publication. |
| **Potential overlap; unresolved credible concern:** persisted table-data/version metadata composition | Claim inspection and actual probe/backend behavior justified [#211](https://github.com/trickle-labs/rockstream2/issues/211). Do not select, further activate, extend or newly support/distribute this affected composition while unresolved. Existing executable use/distribution, including public probes, requires an explicit disposition; neither a documentation statement nor an experimental label completes containment. |
| **Verified permission, limited scope:** upstream Apache 2.0 contributor grant | The actual pinned license text establishes that grant's terms. It does not resolve the identified third-party composition concern. No new code or license change is required by this research. |
| **Insufficient evidence:** operative corrections, current status, national coverage, future general compiler and replacement layout | Record the specific gaps. Do not transform inaccessible registers, an old fee event, a later paper or the absence of an identified conflict into clearance. |
| **Not materially relevant to the selected path:** optional shared/factorized/recursive/distributed capabilities and tangential search results | Do not expand G1/G2 to investigate or implement them now. Discovery-only records remain unassessed, rather than receiving a blanket irrelevant verdict. |

### One bounded representation follow-up

First compare a **bounded complete metadata state conditionally replaced at one
root key**, self-describing immutable data, and disposable local indexes rebuilt
from protected checkpoint data plus a bounded tail. This is a candidate to
evaluate, not a verified patent design-around or selected replacement.

| Option | Correctness, resources and roadmap consequences | Disposition |
| --- | --- | --- |
| Full mutable metadata root and reconstructed local index | Could retain one authority and durable outcomes, but must retain pinned descriptors, exact cuts, recovery lineage and backup/GC protection. Measure root growth/write amplification, cold replay, index memory/spill and indexed-work costs. Examine provider versioning and metadata inside checkpoint objects and backend components. | Smallest first alternative to evaluate in #211. Possible cost to the existing P2 layout work, no G1 dependency. No contract weakening permitted. |
| Current hybrid or pure SlateDB with verified applicable rights or a complete factual distinction | Lowest implementation churn if sufficient evidence exists; neither the upstream license nor the current screening establishes it. | Remains unresolved. Changing the outer root or calling rows key/value entries is insufficient by itself. |
| Two alternating metadata slots or log-only replay | Slots can still select different retained metadata sets; log-only replay must establish deterministic complete discovery, protected retention and bounded cold recovery. | Do not adopt merely for different terminology. Reject any form that loses resource or recovery guarantees. |
| Defer optional metadata pages, query-driven subset caches and later sharing | Avoids adding unneeded mechanisms and verification work. | Continue existing staged adoption; this does not resolve the core representation concern. |

The follow-up includes the already-public W1-G, overlay and checkpoint/recovery
paths, not only future production code. Preserve historical source/evidence;
preservation does not establish permission for continued execution/distribution.
The current [Fast checks workflow](../../.github/workflows/fast.yml) runs the
standalone storage probe and Silo even for docs; its
[selector](../../scripts/select-probe.py) has no docs exemption. This research
does not change that workflow, invent a passing skip, or authorize affected
execution to obtain green CI. A draft evidence PR can remain unmerged with
explicit missing required checks while that conflict is unresolved. Unrelated
implementation and checks are not canceled by this investigation.

## 5. Residual uncertainty, reuse and self-assessment

The practical reduction is a smaller, evidence-backed decision surface: current
G1 can proceed on its inspected behavior; dated sources no longer conflate
longstanding bag algebra with newer compiler/runtime contributions; the strongest
G2 issue is attached to an actual composition and concrete follow-up rather than
all object storage. No working production engine is redesigned. Correctness,
durability, resource and performance contracts remain binding.

Coverage is incomplete for current official status/ownership, the correction's
operative text, all continuations, national validations, unexamined pending or
unpublished applications, claim construction/equivalents and future compiler or
layout choices. The representation concern remains unresolved, and no complete
alternative was implemented or qualified. Detailed sensitive claim records were
not deposited in a public repository or an unverified restricted destination.

Reuse the mechanism inventory and dated sources until a material change:
changed implementation behavior; adoption of a later capability; a changed
dependency/license; a material known patent-status change; a newly identified
credible claim; or changed distribution/deployment territory. Do not repeat
portfolio searches for routine work within this inspected scope. This creates
no standing agent, new milestone, legal sign-off or routine IP approval.

The investigation is proportionate only if #211 remains a bounded representation
and existing-use decision. Expanding it into a general patent program would not
improve the immediate G1/G2 choice. The recommendation is to keep building the
unaffected path, preserve the exact contracts, and resolve the specific durable
composition before adoption or further affected use/distribution. Absence of an
identified conflict elsewhere is not guaranteed freedom to operate.
