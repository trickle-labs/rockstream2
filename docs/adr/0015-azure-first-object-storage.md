# ADR 0015: Azure-first object storage qualification

**Status:** Proposed for review, 2026-11-27, under [issue #36](https://github.com/trickle-labs/rockstream2/issues/36). Extends [ADR 0014](0014-incremental-delivery-and-earned-complexity.md); replaces AWS-specific first-provider assumptions in [ADR 0003](0003-publication-and-metadata.md) and the owning specification. No backend, layout, gate or cloud profile is qualified by this decision.

## Context and decision

AWS S3 access is not currently practical; the project owner confirms Azure Blob Storage access can be obtained. Select Azure Blob Storage as the first real provider for G0.2 and use [Pigsty Silo](https://github.com/pgsty/silo) as the local S3-compatible test service. Preserve one production runtime and one storage layout chosen on comparable real-provider evidence. AWS and other providers remain optional later qualifications, not initial dependencies or implied supported targets.

Use the existing narrow storage/root boundary and the pinned Rust `object_store` implementation shared with SlateDB where compatible. Its [conditional put modes](https://docs.rs/object_store/latest/object_store/enum.PutMode.html) and SlateDB's [Azure integration](https://slatedb.io/docs/tutorials/abs/) are evidence of available interfaces, not conformance of the future pinned build. No custom multi-cloud framework, Azure-specific coordination service or alternate authority protocol is needed. Test the actual client and dependency behavior rather than assuming API compatibility.

## Required object-store capability contract

- Strong, linearizable reads of the authoritative current root at a known key without listing; complete immutable data/manifest writes are readable before publication.
- Atomic create-if-absent and conditional replacement against an opaque expected-version token. Azure's [concurrency contract](https://learn.microsoft.com/en-us/azure/storage/blobs/concurrency-manage) and [conditional headers](https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-conditional-headers-for-blob-service-operations) describe `If-None-Match: *` and `If-Match` using ETags. Use `PutMode::Create` and `PutMode::Update` where the actual adapter satisfies the contract; never fall back to unconditional replacement. ETags are opaque, not content hashes or ordered epochs.
- Correctly distinguish definitive conflicts from ambiguous outcomes (including timeouts, lost success responses, throttling, and SDK retries); reconcile ambiguity using stable operation identity and durable outcomes even after later root advancement. A failed retry is not proof that the original write failed. Preserve stale-owner fencing, publication dependency closure, GC protection and every existing invariant.
- Durability for the explicitly selected failure envelope; bounded retries/backpressure on provider or network faults. Measure provider-specific error mappings, request and byte amplification, retained versions, cleanup and pricing. Do not rely on provider lifecycle deletion of protected objects.

Propose a disposable Standard GPv2 Hot block-blob account/container with zone-redundant storage (ZRS) in one region, using the primary endpoint. [Azure redundancy documentation](https://learn.microsoft.com/en-us/azure/storage/common/storage-redundancy) describes synchronous multi-zone ZRS replication. Freeze the actual region, SKU, redundancy, client/runner placement, account/container lifecycle/versioning settings, and numeric budgets before confirmatory runs. A locally redundant or single-zone tier can be a diagnostic or separately named weaker profile; it cannot qualify the default zone-loss envelope. Asynchronous secondary-region reads are not authoritative current-root reads; cross-region DR retains its separate RPO/RTO, fencing and restore requirements.

## Local versus real-cloud evidence

Silo is for local development, CI and bounded fault/latency injection. Run the same logical conformance and crash harness on it and on Azure with isolated datasets. Pin the Silo image/version; record actual fault delivery, seed/configuration, request/byte counters and any differences in adapter behavior. Silo is a real local object server, not a replica of Azure's regional service. Artificial delay and local request counts support debugging, sensitivity analysis and provisional estimates, not cloud latency, durability or billed cost claims.

While obtaining scoped access, continue G1 when its own foundation prerequisites pass and extend disposable G0.2 probes, including equivalent candidate representations, negative controls and crash/recovery tests. Do not lock a layout, merge dependent G2 implementation or qualify a cloud profile using local evidence alone. On real Azure, complete the full G0.2 rubric: serialized one-operation-per-CAS metadata baseline, conditional create/update and lost-response reconciliation, sequential round trips, exact equivalent candidate work and complete costs, bounded overlays/trailing state, post-publication and mid-apply process kill/reopen, retained-cut lookup, and cold recovery. Batching/paging still require ADR 0014's measured triggers. Record real request charges and relevant compute/network/retained-state cost under the chosen pricing configuration; preserve inconclusive runs.

## Autonomous disposable test authority

For G0.2 the owner authorizes an agent to provision, use and delete only its
own disposable Azure test resources without further per-step approval. Prefer
Norway East with Standard GPv2 Hot ZRS and the primary endpoint; if unavailable,
select an available European region with the same ZRS profile and record why.
LRS is a separately named weaker diagnostic, not a substitute for the default
zone-loss envelope. Select an unambiguous enabled subscription with a verified
disposable-test or nonproduction designation; mere uniqueness or access does
not establish that scope. If none is identifiable, stop rather than choose a
production target. Create a fresh,
uniquely named and tagged `rockstream-g02` resource group and storage account;
never delete an existing account, group, or unrelated data. Reuse an account
and container only as authorized below. Use a unique container/prefix and,
except for the explicitly authorized account key below, a scoped short-lived
identity and least privilege.

For the owner-designated G0.2 test account `grovetest3` in resource group
`grove`, the owner separately authorizes use of the existing `rockstream-two`
container and use of an account access key. This exception applies only to that test
account and container. The key grants account-wide data access; it does not
provide container-scoped isolation or management-plane access. Use a unique
run prefix enforced at the storage boundary, never delete the account or
container, and delete only objects created under that run prefix. Keep the key
in a private, untracked local file, never print it or include it in commands,
logs, artifacts or repository files; remove the local copy after the campaign.
Confirm the test-only scope, actual account configuration, cost visibility and
the independent, prefix-scoped cleanup watchdog before billable probe runs.
The owner may rotate the key after the campaign; do not rotate it autonomously
because other clients could depend on it.

The default authorization is a maximum **USD 25 estimated total** for this G0.2
campaign, including storage, requests, compute and network, with a 24-hour
maximum lifetime for campaign resources or the owner-designated run prefix and
its data. The owner-designated account and container persist after the campaign.
Before creation record the pricing assumptions, request/byte/workload caps,
timeouts, resource identities and cleanup owner;
stop before estimated cost reaches the limit or a cap is exhausted. [Azure Cost
Management budgets](https://learn.microsoft.com/en-us/azure/cost-management/tutorial-acm-create-budgets)
are delayed alerts, not hard spending stops: use explicit
workload limits and an independent automatic cleanup watchdog as well, and
do not claim a guaranteed billing ceiling. Before creating billable resources
or writing campaign data,
verify the watchdog deletes only this run's tagged resources or, for the
owner-designated account, objects under the exact run prefix after expiry even
if the test process stops. For the owner-designated account key, the prefix
restriction is enforced by software, not by credential permissions: test exact
run-prefix boundaries including adversarial sibling prefixes and verify an
independent watchdog drill after the test process is killed. Before writing,
inspect versioning, soft deletion, immutability and leases; prove bounded
cleanup of all created versions or refuse configurations that cannot meet the
lifetime and cost limits. Delete campaign resources or the run prefix promptly
after the run or on failure, verify deletion, and record retained versions,
retained-byte charges, cleanup and final cost evidence. If access, cost
visibility or dependable cleanup is unavailable, record the blocker and
continue independent work; do not create resources speculatively.

For the owner-approved trial run `bd5012ff-0690-41e8-87f9-1f531e50437b` only,
in subscription `f8630753-f67d-4346-85ea-086f6f825ba4`, the owner permits a
short setup interval in its fresh test account and group:
after the independent group finalizer is verified, create at most the run's
empty target container and empty control container and acquire their leases
while the separate container cleanup jobs are being armed and verified. No blob
writes, snapshots, versions, user data, or probe workload are permitted during
this interval. All independent cleanup jobs and their required readbacks must
pass before the first blob write. If setup stops or cleanup cannot be armed,
preserve the partial evidence and treat the trial as inconclusive.

The account-level versioned-immutability capability is unknown. The owner
understands that a setup-machine failure could leave an empty container without
its independent cleanup job, and the group finalizer might then fail to delete
the account. Resources could remain beyond 24 hours and require manual recovery
and incur additional charges. Cleanup within 24 hours remains the goal for
this run, but the exception does not establish it will be met. The 24-hour
maximum remains in force for all other runs. The USD 25 estimated campaign
budget, scoped access, ownership checks, deletion verification, and G0.2
qualification gates remain unchanged. This consent does not authorize an
unprotected setup interval for any other run or existing resource.

Never put credentials in the repository, issue, PR or logs. The local
[Silo probe](https://github.com/trickle-labs/rockstream2/pull/18) remains a
diagnostic; real Azure evidence and the existing rubric still govern G0.2.

## Consequences and qualification

Use Silo to shorten the feedback loop, Azure to establish reality, and one provider-independent logical contract. Existing S3-motivated latency numbers are retained as unmeasured comparison targets, not estimates or promises for Azure. The selected Azure configuration must independently pass conformance, layout selection and subsequent applicable G2/G6 safety, recovery, security, physical resource, operational and economic gates. A provider failure or inconclusive experiment blocks the affected decision; revise the configuration/workload or choose another provider explicitly, never weaken the contract. Qualify S3 or another provider only when a workload requires it and the same applicable contract and provider-specific evidence exist.
