# ADR 0020: coherent recovery, durable compatibility and data lifecycle

**Status:** Proposed consolidation of existing contracts for independent review, 2026-12-09; no new service, retention promise or qualification. **Owners:** storage, consistency, operations and verification roles. [#505](https://github.com/trickle-labs/rockstream2/issues/505).

## Context and decision

Uncoordinated object copies, incompatible readers, surviving writers and external effects can invalidate a restore. Capture one protected coherent recovery graph with a verified completion marker; restore into an empty, newly incarnated deployment with old authority fenced, exact integrity checked and source/sink effects reconciled. Separate compute/zone recovery from regional RPO/RTO; asynchronous backup is not zero-loss regional durability.

Version persistent contracts from first use, distinguish experimental formats from supported compatibility, and fail closed on unknown versions. Migrate via validated new state and atomic activation; rollback requires compatible protected roots. Logical deletion/access revocation, retirement and physical reclamation are different states. Honor pins and reconcile newer retirement/access decisions before opening older backups; fail closed when that evidence is missing.

## Alternatives and consequences

Reject bucket-copy-as-consistent-backup, in-place restore over active writers, silent format reinterpretation and immediate-erasure claims. Protection and rollback retention cost storage; independent backup must survive its declared failure scope. Reconsider stronger DR or migration mechanisms only for named requirements with matched recovery/security/cost evidence.

## Contract and evidence

Binding rules: [backup/restore/upgrade](../design/consistency-and-storage.md#13-backup-restore-and-upgrades), [retirement](../design/consistency-and-storage.md#customer-data-lifecycle-and-retirement), [operations](../design/runtime-and-operations.md#10-backup-restore-and-disaster-recovery), [compatibility](../../DEVELOPMENT.md#8-compatibility-and-sources-of-truth). G2 provides published-boundary protection; G6-S/G6-D require actual restore, fencing, migration/rollback and applicable DR/retirement evidence. Single-node backup requires neither G3b-I nor G4; rolling upgrades qualify separately at G6-D. No physical erasure, DR or production compatibility is established here.
