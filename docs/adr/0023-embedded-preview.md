# 0023 · Embedded SQLite for continuous local development

**Selected development direction, 20 December 2026.** The [maintainer handoff](https://github.com/trickle-labs/rockstream2/issues/662) authorizes isolated implementation under [#683](https://github.com/trickle-labs/rockstream2/issues/683). The maintainer accepted the [MS-105 contract and roadmap](../planning/implementation-plan.md#ms-105--continuous-local-postgresql-view) at 633a4969 after independent review by rockstream_verifier (contract_review) in [PR #684](https://github.com/trickle-labs/rockstream2/pull/684), integrated as [3b793c21](https://github.com/trickle-labs/rockstream2/commit/3b793c217fc75a6808cf309c927c4691a475d715). See the [implementation and limits](../quickstart-embedded.md).

## Decision

Use one Rockstream process and one SQLite database on exclusive, intact persistent local storage. Commit each complete PostgreSQL transaction's effects and all publication group decisions in one WAL/FULL transaction. Keep typed incremental execution in Rockstream. Use native indexes, transactional snapshots and page reuse. The [storage contract](../design/consistency-and-storage.md#embedded-authority), [runtime limits](../design/runtime-and-operations.md#embedded-operation) and [read contract](../reference/sql-and-apis.md#embedded-reads) govern this profile wherever the broader specifications differ.

The [accepted baseline](../planning/implementation-plan.md) retains v11, its default invocation, formats and guarantees. This separate development profile refines the scope of existing decisions without superseding those profiles.

| Decision area | Scope for MS-105 |
| --- | --- |
| 0003, 0004, 0020 | Native commit replaces object CAS, staged descriptors, immutable segment history and full replay. No early acknowledgement, second log, dual writes or custom WAL. |
| 0002, 0006, 0007 | Explicit groups with distinct failure outcomes may advance inside one writer transaction. Protect the last good cut. Serving a failed group requires explicit stale consent. |
| 0009, 0018 | Bound active native snapshots and retained replay evidence. No transferable pins, arbitrary history or indefinite reader debt. Preserve exhaustion safety and recovery capacity. |
| 0010, 0013, 0016 | Local CDC requires running compute and persistent storage. No object-only restart, Kubernetes deployment, hibernation or HA claim. |

## Evidence and alternatives

A snapshot and three commits can exhaust v11. The [Silo predecessor counterexample](https://github.com/trickle-labs/rockstream2/issues/624#issuecomment-7834345168) blocks the tested reusable object scheme. A native transaction avoids that particular name-reuse requirement. It does not establish an object-store solution. [WF-10](https://github.com/trickle-labs/rockstream2/issues/674#issuecomment-7857166571) demonstrated small local continuity, recovery and requested replies. [WF-12](https://github.com/trickle-labs/rockstream2/issues/678#issuecomment-7868279616) reduced pending join work but added scratch and sometimes slowed sparse updates. Reuse verified code and regressions where compatible. Recheck the composed binary.

The [service miss](https://github.com/trickle-labs/rockstream2/issues/679#issuecomment-7884972052) and [interrupted setup](https://github.com/trickle-labs/rockstream2/issues/682#issuecomment-7885280692) leave capacity unresolved. Preserve the stopped environment. No further campaign or inherited allocation. Defer [remote backup](https://github.com/trickle-labs/rockstream2/issues/675#issuecomment-7866252204), replication and external storage management. Return to [the decision map](https://github.com/trickle-labs/rockstream2/issues/662) only for material evidence such as inability to maintain safe progress or needing a second storage manager.

The [product comparison](https://github.com/trickle-labs/rockstream2/issues/663#issuecomment-7849659133) retains [source protection](https://github.com/trickle-labs/rockstream2/issues/670#issuecomment-7854458956) as revised by [WF-09](https://github.com/trickle-labs/rockstream2/issues/672#issuecomment-7854901266). Initial production comparison includes reboot and host replacement on surviving qualified storage. The development failure envelope covers process death only. Production selection, all [WF-05 criteria](https://github.com/trickle-labs/rockstream2/issues/667#issuecomment-7850135405), G3a and G6 gates, v11 retirement and release remain separate.
