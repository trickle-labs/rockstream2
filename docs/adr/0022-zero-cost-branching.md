# ADR 0022: zero-cost branching of incremental databases

**Proposed for review, 2026-12-11.** [P2.10](../planning/implementation-plan.md#zero-cost-branching) remains Planned and qualifies independently after G2. No storage change, public syntax, benchmark result or implementation is approved by this record.

## Decision proposed

Design each published database version so it can become the shared base of an independently writable branch. Give the branch a stable identity and a mutable head pointing to an immutable version. Fork by reference through the [existing metadata authority](0003-publication-and-metadata.md). The first divergent transaction must be able to use the same protected state as cold recovery. Creating, activating and suspending a branch are separate operations.

A version binds its exact catalog and plan generations, complete source cut and transaction history, admission state, group publications and recovery indexes. The [branch contract](../design/consistency-and-storage.md#branch-versions-and-retention) defines eligibility, lineage and release. These are logical responsibilities. A second metadata service, separate engine per branch and eagerly cloned storage instances would all add avoidable work to a dormant fork.

## Why share computation

At fork cut `C`, each branch starts with relation `R(C)` and view `Q(R(C))`. Its later relation is `R(C) + ΔR_branch`. When both sides of a join change in one transaction, compute the signed change against the branch's **pre-transaction** state.

```text
Δ(R ⋈ S) = (ΔR ⋈ S_old) + (R_old ⋈ ΔS) + (ΔR ⋈ ΔS)
```

The old inputs include inherited arrangements and that branch's committed changes. A regional revenue total cannot tell us which customer's orders to move when the customer changes region. Preserve the join indexes, row multiplicities, aggregate accumulators and NULL support needed to retract correctly. Other operators may require DISTINCT counts, ordered extrema, outer-join match counts or recursive recovery state. Exclude an operator from zero-replay eligibility until its complete state is accessible and verified.

## Physical options

| Candidate | What to test | Cost or failure to expose |
| --- | --- | --- |
| Logical sharing on the selected SlateDB path, first investigation | Resolve inherited immutable records by original identity and put new changes under child identities. Probe shared indexes plus bounded local changes. | Physical writer fencing, lookup depth, read amplification, retention and compaction across branches |
| Lazy native SlateDB clone | When independent mutable placement is justified, compare activation from a protected physical checkpoint covering the selected logical state. | Checkpoint coordination, referenced WAL copies, open instances, external pins and duplication through independent compaction |
| Persistent immutable indexed blocks | If measured access or amplification warrants it, compare shared roots and replacement of only affected blocks. | Additional formats, recovery, migration, maintenance and verification costs |

SlateDB's [clone design](https://slatedb.io/docs/design/clones/) describes shared data SSTs, separate manifests and WALs, nested clones and [checkpoints](https://slatedb.io/docs/design/checkpoints/) protecting external files. It also describes copying referenced WAL files. A storage checkpoint alone cannot certify a coherent Rockstream cut. Verify the [pinned SlateDB version](../../Cargo.lock), backend and settings before relying on these properties. Reject eager physical cloning as the fork contract. Count any activation work even when it happens after create.

### From a sandbox to a deployment

**Proposed FR-29 extension, 2026-12-12.** [The follow-up milestones](../planning/implementation-plan.md#development-simulation-and-deployment) use a branch to test a change. Production adopts a versioned definition through its own lifecycle. A direct pointer swap could import simulation writes, stale source positions or invalid permissions. Branch-head promotion and divergent data merging remain deferred. [P2.10](../planning/implementation-plan.md#zero-cost-branching) still qualifies independently.

- **Develop and compare.** Pin the immutable base, candidate, schema, semantic versions and input lineage. Authorize both sides. Report definition changes separately from signed row differences, with bounded output and explicit incomplete coverage. A temporary branch can expire without a resident process. At or after expiry reject new use, retire through the existing authority when active and honor valid pins and descendants until safe reclamation.
- **Simulate.** Replay an explicitly retained history from a certified base in isolation. Record input order, clock inputs where applicable and hypothetical edits. Compare a control replay with the variant at corresponding boundaries. Reject missing history or unqualified semantics. Charge replay as scenario work separately from fork and first activation.
- **Rehearse.** Start a clean shadow with separately authorized, bounded access to a certified source history. Never copy production credentials, source acknowledgement authority, cursors or sink effects. Compare each definition with its own oracle at common cuts while writes continue. Stop if coverage, authorization or retention headroom is lost.
- **Deploy and undo.** Recheck the target catalog, permissions, dependency closure and generation. Build on the live target, reusing only state whose identity, coverage and recovery have been validated. Reserve overlap and rollback history. Switch the selected definitions together at a complete cut under the existing publication authority. Preserve pinned readers and require a compatible cursor transition or explicit rebootstrap. Rollback catches the prior definition up to a current cut before a fenced reverse switch. If safe reversal cannot be established, stop the operation and follow the qualified recovery path.

Keep ordinary target-side rebuild and manual deployment as the comparison. Revisit automated reuse only when [rehearsal evidence](../planning/qualification.md#branch-deployment-rehearsal) shows a material benefit with full isolation. A branch diff alone cannot establish that either result is correct.

## Evidence and reconsideration

At [the planning baseline](https://github.com/trickle-labs/rockstream2/commit/1f68643825b6df9ecd433a5ff684da4879d843e1), [DurableAdmission](../../crates/rock-meta/src/durable.rs) rebuilds primary-key images from accepted input. In [the runtime](../../crates/rock-runtime/src/lib.rs), ordinary `recover_group` replays input and `PinnedResult::read` folds publications from epoch zero through one database handle. Signed result history enables a read experiment. A writable fork also needs indexed admission and operator recovery.

Keep [ADR 0004](0004-arrangement-storage.md#storage-evolution) and its bounded G2 selection intact. Reuse [#508](https://github.com/trickle-labs/rockstream2/issues/508) for idle cost and cold access. Revisit placement only on [W15 evidence](../planning/qualification.md#w15-branching) of an unmet bound or material lifecycle improvement at equal guarantees. Defer branch-head promotion and merging. Any future divergent merge needs source-level conflict semantics and incremental maintenance of derived results.
