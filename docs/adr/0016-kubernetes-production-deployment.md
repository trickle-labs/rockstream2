# ADR 0016: Kubernetes-only portable production deployment

**Status:** Proposed owner-directed deployment decision, 2026-12-01. Requires independent architectural review and applicable evidence before integration; no production capability or supported Kubernetes distribution is claimed.

## Context

Rockstream 2 currently specifies a portable single binary, qualified object-backed authority and a staged single-node/distributed production roadmap. Earlier decisions deliberately avoided a mandatory orchestrator. Supporting many production launchers would multiply lifecycle, resource, recovery and operational verification paths. The owner has selected Kubernetes as the single portable production target, without cloud-vendor-specific deployment integrations.

## Decision

- Kubernetes MUST be the sole supported production deployment and orchestration platform for G6-S and G6-D. Keep the native Rust runtime and standalone binary for local development, embedded testing and focused verification, not a parallel production support path.
- Ship one OCI image containing the same Rockstream binary and one versioned Helm chart with profile-specific values. Use standard Kubernetes workload, Service, configuration/Secret, resource, security and lifecycle APIs. Require no managed Kubernetes offering, proprietary annotations, cloud IAM integration, provider-specific ingress, managed database or proprietary launcher. Use portable configuration/credentials and a configured qualified object-store endpoint, independently of where that store runs. Never require a particular cloud provider; the chart does not provision storage infrastructure. Use ordinary Kubernetes storage interfaces if a separately qualified profile requires durable voter disks. Do not bundle an object store or add a custom controller by default.
- Kubernetes schedules and supervises workloads, provides networking and resource isolation, and drives explicit lifecycle actions. Rockstream MUST retain authority for SQL semantics, admission, progress, publication, fencing, read protection, durability and recovery. Do not use Kubernetes Leases, readiness, pod identity, deletion, or a controller's reported replica count as substitutes for the durable metadata protocol or proof of predecessor termination. Use least-privilege workload security; the database engine needs no Kubernetes API dependency for correctness.
- G6-S uses one active owning/serving process. Choose conservative single-owner rollout and replacement behavior; prevent replacement serving/GC while predecessor drain/termination is uncertain, including force deletion or node partition. A Recreate strategy or one replica alone is insufficient proof. Allow downtime rather than claiming unqualified overlapping failover. Distributed G6-D uses the same image with independently scalable role workloads only after the relevant G4 contracts qualify.
- Expose bounded startup/readiness/liveness and diagnostics; readiness requires the actual profile's safe serving boundary, not just a running container. Handle termination by closing admission and draining under a declared grace period. Abrupt termination must recover safely; no probe or timeout can weaken fencing, resource accounting, durable protection or read guarantees.
- Preserve eligible scale-to-zero: perform Rockstream's durable drain before stopping compute; activate manually via Kubernetes first. A Service alone cannot wake zero replicas. Optional portable autoscaling or event/schedule activation is evidence-triggered; no operator, KEDA, gateway or other additional controller is a baseline dependency. Continuous source/sink/timer and freshness obligations may prohibit full suspension.

## Delivery and qualification

| Existing gate | Deployment artifact and evidence |
| --- | --- |
| G0/G1 | Existing local probes and pure tests remain unchanged. No cluster required to start or complete semantic implementation. |
| G2 | Standalone quickstart, pinned OCI image and minimal Helm chart. Qualify the actual object backend, storage layout, database correctness, recovery and resource contracts under existing G2 criteria using direct processes or containers where appropriate. |
| G3a | At entry, install the chart and run the single-owner restart/recovery smoke on a named conformant Kubernetes test configuration before extending the installation for the supported SQL, lifecycle and connector preview; check recovery after losing local state, competing activation, fencing and confirmed predecessor termination before replacement serving/GC. Fail closed if termination is uncertain. No separate launcher. |
| G4 | Extend the chart for distributed roles and controlled scaling/drain only with qualified distributed semantics. |
| G6-S / G6-D | Run applicable P6.1–P6.6 on the actual Kubernetes profile, including chart install, upgrades/rollback, graceful and abrupt pod/node loss, resource exhaustion, backup/restore, competing starts, uncertain predecessor termination, readiness, eligible suspension and activation failures, 72-hour soak and two-partner economics. Include platform costs and exact versions/configuration. |

No new milestone or distribution prerequisite for G6-S. Keep all INV-01–INV-10, existing gate evidence, negative controls and separate release authorization. Portability is a design constraint, not a claim that every cluster, version or object store is qualified. Publish the exact supported envelope and qualify additional materially different environments before supporting them.

The maintainer approved moving only the Kubernetes installation and lifecycle smoke from G2 to G3a entry; [#507](https://github.com/trickle-labs/rockstream2/issues/507) tracks the affected public-path evidence. Direct-process or container tests do not establish chart or Kubernetes lifecycle behavior; an emulator does not qualify the real provider. The G2 database correctness, durability, physical-resource and actual-backend evidence remains required; preserve prior attempts and failures. This sequence enables earlier database feedback but defers detection of Kubernetes deployment defects until G3a entry.

[ADR 0015](0015-azure-first-object-storage.md) remains the record of the bounded Azure experiment and Silo local tests; it neither selects a production vendor nor warrants qualification. Preserve the historical results and existing obligations. G2 selects and qualifies one object-store backend/API/configuration against the existing observable contracts; do not assume an S3-compatible label is conformance. No vendor-specific production infrastructure or alternate deployment matrix is implied by that experiment.

## Alternatives and consequences

- Separate VM, bare-metal and managed-service deployment paths: rejected for production support because they expand the operational and verification surface. The standalone binary remains useful for fast tests.
- Kubernetes operator or cloud-specific controllers as baseline: rejected until a concrete lifecycle requirement cannot be met by the chart and standard APIs.
- Treat Kubernetes as the database coordinator: rejected; orchestration is not the database correctness protocol.

The existing [runtime and operations](../design/runtime-and-operations.md), [implementation plan](../planning/implementation-plan.md) and [qualification](../planning/qualification.md) own the detailed contracts and evidence. This ADR supersedes the no-mandatory-Kubernetes production portions of ADR 0010 and earlier design prose only; it does not replace their durability or hibernation contracts.
