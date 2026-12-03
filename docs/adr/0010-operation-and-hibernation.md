# ADR 0010: single binary, stateless compute scale-to-zero, and workload-eligible hibernation

**Status:** Proposed operational architecture; qualified progressively in G2, G6-S and G4/G6-D under [ADR 0013](0013-minimum-mechanisms-and-independent-qualification.md). **Date:** 2026-11-26. **Owners:** runtime, storage, connectors, and operations roles. The deployment-platform portion is superseded by [ADR 0016](0016-kubernetes-production-deployment.md): Kubernetes only for supported production; the execution and hibernation contracts below remain binding.

## Context

Rockstream should be effortless to run locally and in the cloud, with one binary and no separately operated external etcd, ZooKeeper, Redis or SQL catalog. Local development does not require Kubernetes; supported production does. At the same time, **forcing zero-process full hibernation onto every online workload distorts read latency and metadata design** for workloads that cannot sleep anyway (continuous PostgreSQL CDC holding replication slots, interactive reads with an unmeasured sub-5 ms target, active subscriptions, and Kafka sinks).

## Decision

Ship **one binary with composable roles** across three simple topologies: embedded local development/test process, single-process Kubernetes deployment (one active owner + qualified object store), and distributed Kubernetes deployment (multiple instances of the same binary). Separate two distinct elasticity capabilities so neither distorts the other:

1. **Stateless compute scale-to-zero (all cloud profiles):** Maintenance and serving worker pools hold no authoritative state and scale down to zero whenever their workload is idle, while required ingestion or optional Raft voters remain active.
2. **Full zero-process hibernation (`Active → Draining → Dormant → Restoring → Active`, Object-Native profile only):** Supported for **eligible workloads**—scheduled, intermittent, dev/staging, or batch-replayed pipelines that have no live continuous-ingestion slot, due timer, active subscription, or tight cold-read latency SLA, and have a documented manual or external platform activation trigger.

### Full hibernation contract (for eligible Object-Native workloads)

Before entering `Dormant`: serialize admissions/wake requests against the transition, protect all accepted input, published roots, history, and outbox state via non-expiring metadata/checkpoint references, and fence retiring owners in metadata. On resume, an external caller or launcher starts the binary; it reads the authoritative root, acquires fresh ownership generations via CAS, verifies source/cursor continuity, and replays accepted unpublished input. Concurrent activators and crashes mid-drain use the exact same fencing and recovery protocol as crash recovery.

### Honest eligibility boundaries

| Workload characteristic | Supported elasticity mode |
| --- | --- |
| Scheduled/intermittent views, dev/staging, replayable Kafka with long retention | Full zero-process hibernation (Object-Native profile) |
| Continuous PostgreSQL CDC (holding WAL slots), active Kafka sinks, durable timers | Partial suspension (stateless maintenance/serving scale to zero; ingester/sink stays active) |
| Low-latency interactive read models (unmeasured `<10 ms` strict-latest target; or unmeasured `≤100 ms` P99 freshness target with optional fast WAL tier) | Low-Latency Cloud profile (Embedded OpenRaft voters resident with durable voter disks; stateless workers elastic), only after G4.0 evidence |

Single-node G6-S qualifies this lifecycle for its selected eligible workloads, including competing cold activation, rejection of uncertain predecessor termination and loss of every local file. Before replacement serving/GC, confirm the predecessor has drained/terminated; a paused process is not presumed dead. Overlapping failover requires separately qualified durable read protection. It uses G2/G3a durable pins and fencing, without requiring independent shared-consumer schedules or distributed drain. G4 adds fleet/pool coordination; G6-D repeats the applicable operations evidence. A continuous source or tight availability SLO can make hibernation ineligible even though the object state is durable.

## Alternatives and consequences

- **Making full zero-process hibernation a hard P0 veto over every online profile:** Rejected; penalizes the primary online read-model and CDC workloads for a dormancy capability those workloads cannot legally enter.
- **Requiring an external coordinator cluster:** Rejected; both Object-Native and optional Embedded Raft profiles run entirely inside the single Rockstream binary.

## Evidence

G2 qualifies single-process durable stop/restart from object storage with empty local caches. G6-S qualifies its complete production lifecycle, restore/rollback/runbooks and measured active/idle economics. G3b-I adds independent shared-consumer cursor obligations only when selected. G4 qualifies distributed drain, concurrent activation and stale-owner fencing across pools; G6-D qualifies that production profile. No unmeasured availability, latency or full-suspension guarantee follows from the topology alone. [Runtime and operations](../design/runtime-and-operations.md) defines the detailed lifecycle.
