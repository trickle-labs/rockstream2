# ADR 0020: coherent recovery, durable compatibility and data lifecycle

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09. No new backup service, migration mechanism, retention promise or qualification. **Owners:** storage, consistency, operations and verification roles. [Tracking issue #505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context

An object-store copy is not automatically a consistent backup. Old writers, restored tokens, incompatible plan/state versions, external delivery and newer retirement decisions can invalidate a seemingly successful restore. Logical row deletion is not physical erasure.

## Decision

Capture one coherent, protected recovery root with the full reachable metadata/data/input/history/checkpoint graph, format/plan versions, compatible readers, source cuts, required key references and checksums. Hold durable protection until verification and the completion marker establish the capture; incomplete or uncoordinated bucket copies are not usable backups. Same-account zero-copy references are not independent protection against account deletion or malicious credentials.

Restore into an empty deployment under a new run incarnation, validate the complete graph and exact results before serving, and fence/quarantine the old deployment (including old write credentials and namespace). Reject pre-restore worker identities, attempts, tokens and cursors. Reconcile source lineage/offsets and external sink ownership/outcomes; keep sinks paused until duplicate-effect reconciliation is complete. An incarnation alone does not stop an old writer. Compute/zone-loss recovery and regional DR are separate claims: asynchronous regional backup requires measured RPO/RTO and does not promise zero acknowledged-data loss on region destruction.

Version persistent formats and semantic/plan contracts from their first use; label disposable experimental formats and datasets explicitly. Reject unreadable versions rather than reinterpret or erase data. Supported profiles declare actual readable/writable versions, upgrade/downgrade and rollback limits. Migrate through validated new state and atomic activation with pinned rollback roots; rollback requires compatible protected state and input. G6-S qualifies single-process stop/restart, interrupted migration and rollback; G6-D separately qualifies mixed-version rolling transitions. No additional compatibility promise for experimental internals.

Retire database/object/tenant scopes through an authorized, audited, idempotent lifecycle transition; reject new references and admissions, fence old authority, resolve outstanding delivery/protection obligations, and reclaim only through the committed reachability/retirement protocol. Distinguish access disabled, logical retirement, retained obligations, physical cleanup and verified completion. Reconcile applicable newer retirement/access decisions before reopening older backups; if evidence is unavailable, fail closed for affected data pending recovery review. Report external or unverifiable copies separately; do not claim immediate erasure or delete still-protected data.

The [durable-state specification](../design/consistency-and-storage.md#13-backup-restore-and-upgrades), [customer data lifecycle](../design/consistency-and-storage.md#customer-data-lifecycle-and-retirement), [runtime operations](../design/runtime-and-operations.md#10-backup-restore-and-disaster-recovery) and [compatibility policy](../../DEVELOPMENT.md#8-compatibility-and-sources-of-truth) own detailed rules. [ADRs 0003](0003-publication-and-metadata.md), [0004](0004-arrangement-storage.md), [0009](0009-logical-mvcc.md) and [0019](0019-security-and-tenant-isolation.md) retain their authority, history and access boundaries.

## Alternatives and consequences

Uncoordinated backup, in-place restoration over active writers, or interpreting unknown formats may be simpler operationally but cannot meet coherent recovery. A general distributed transaction or synchronous multi-region write protocol is not required for the initial profile. Durable protection and rollback retention cost storage and may limit reclamation; expose those costs rather than drop obligations. Select a stronger backup/DR or migration mechanism only for a named profile with demonstrated need and matched recovery, security, latency and cost evidence.

## Evidence

G2 supplies published-boundary pins and exact durable recovery; neither arbitrary-cut history nor distributed readers is a prerequisite for single-node backup. Both G6-S and G6-D retain complete applicable backup/empty-environment restore, interrupted restore, old-process/credential fencing, newer-retirement reconciliation, migration/rollback and measured recovery evidence. Qualify the actual provider, failure scope and supported format envelope, including applicable regional backup and external-delivery limits. No claim of DR, physical erasure or production compatibility is made by this record. See the [qualification plan](../planning/qualification.md) and [verification ledger](../../VERIFICATION.md).
