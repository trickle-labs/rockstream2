# Disposable Azure qualification environment

The owner-designated account's refreshed Blob service configuration had blob
versioning, point-in-time restore and seven-day blob soft delete enabled. It
fails the prefix-only cleanup preflight. For the alternative authorized by
[ADR 0015](../../docs/adr/0015-azure-first-object-storage.md), use fresh,
uniquely named and tagged resources in a verified nonproduction subscription.
Prefer standard GPv2 Hot ZRS in Norway East and record the actual region, SKU,
tier and primary endpoint before any confirmatory run.

## Provisioning and access

1. Record the resource group, account, one-time container name, run UUID,
   cleanup deadline, watchdog identity and cost visibility. Reserve fresh names
   for every run. Provision only the tagged run resources. Keep the owner
   account and its container outside these bindings. The preflight binds the
   canonical `run_id` UUIDv4 to group and container `rockstream-g02-<run_id>`
   and to an account named `rockstreamg02` plus the first 11 UUID hex digits.
   Record the account tags `purpose=rockstream-g02` and `run=<run_id>` at
   creation. Disable Shared Key authorization and public blob access on the
   disposable account.
2. Verify account, Blob service and exact container configuration via read-only
   checks. For this environment, disable creation-time retention features and
   verify blob and container soft delete, versioning, point-in-time restore,
   immutability policies, legal holds, leases, inherited locks and applicable
   policy before writing. Keep raw configuration evidence private. Use the
   account's primary Blob endpoint for all workload and verification requests.
3. Give the writer a short-lived HTTPS-only user-delegation SAS scoped to the
   run container, with the blob operations required by the measured workload.
   The writer can create and delete blobs within that container and cannot
   create or delete the container. Send the credential directly to the writer
   through private configuration. Keep it out of process arguments, journals
   and measurement output. [Azure user-delegation SAS](https://learn.microsoft.com/en-us/rest/api/storageservices/create-user-delegation-sas)
4. Give the independent watchdog Entra container read and delete access scoped
   to that exact container. Bind deletion to the registered run and acquire an
   active watchdog-owned container lease to identify its generation. The
   provider rejects a wrong lease ID. The credential that owns
   the resource group and account stays with the scoped provisioning and final
   cleanup process. [Azure container deletion and lease preconditions](https://learn.microsoft.com/en-us/rest/api/storageservices/delete-container)

## Before provisioning storage

Verify the nonproduction subscription independently of its display name. In
that subscription, create a fresh empty group for the scheduler drill. Record
a successful creation receipt for an unused UUID-bound name. Azure's group
create-or-update API distinguishes HTTP 201 creation from HTTP 200 update.
Keep that receipt with the exact scope and UTC deadline somewhere the writer
cannot modify or remove. [Azure group creation API](https://learn.microsoft.com/en-us/rest/api/resources/resource-groups/create-or-update)

Inspect the exact group and its unfiltered ARM resource inventory with the
frozen disposable configuration:

```sh
python3 probes/g0-2/azure_preflight.py --empty-group --capture CONFIG.json EMPTY_GROUP.json
```

The command requires the configured ID, region, run tags, and a complete empty
inventory. It performs two GETs and saves the observations privately. An empty
inventory with a continuation link is inconclusive. Ownership evidence still
requires the creation receipt, an exclusive provisioning identity, and a
guarantee that no writer can add resources or recreate that name. ARM group
deletion applies to every child and the documented DELETE has no conditional
generation parameter. [Azure inventory API](https://learn.microsoft.com/en-us/rest/api/resources/resources/list-by-resource-group) ·
[Azure group deletion API](https://learn.microsoft.com/en-us/rest/api/resources/resource-groups/delete)

Scope the independent scheduler identity to the empty drill group. Stop the
writer and use the scheduler to delete the group at its registered deadline.
From a separate read identity, require a typed `ResourceGroupNotFound` and
confirm that a disposable sibling still exists. Save the receipts. Repeat
arming for the campaign's own group before provisioning billable storage. The
empty group drill verifies the scheduler and control-plane scope. The later
lease-bound Blob drill verifies data-plane containment.

## Cost Management receipt

Query only the disposable run's resource group with the qualified billing-read
identity. Capture a specified range of UTC usage dates in a private directory:

```sh
python3 probes/g0-2/azure_cost_evidence.py CONFIG.json FROM_UTC_DATE THROUGH_UTC_DATE COST_EVIDENCE.json
```

Dates use `YYYY-MM-DD`. The receipt preserves the scoped query, returned JSON,
and classification. The command prints status only. No rows, missing access,
or a continuation link leave evidence inconclusive. Confirm access through a
previously authorized disposable drill with reported charges if the fresh
group has no billing rows. After the campaign, allow for billing latency and
collect the complete cost record at an authorized scope that remains visible
after cleanup. The receipt represents one query result, and cannot establish
that charges are final or account for charges outside the group.
If the group has been deleted before delayed storage charges appear, a separately
authorized owner with subscription-level Cost Management read access may run:

```sh
python3 probes/g0-2/azure_cost_evidence.py CONFIG.json FROM_UTC_DATE THROUGH_UTC_DATE COST_EVIDENCE.json --owner-authorized-subscription-history --expected-currency NOK
```

Replace `NOK` with the expected billing currency. This explicit option asserts
the caller has separate owner authorization; the helper does not establish the
caller's identity or grant access. The current group-scoped reader never expands
its scope automatically. The subscription query has mandatory server-side
`ResourceGroup` and `ResourceId` filters for the canonical run group and exact
storage account; each returned row must match both, the requested dates, and the
expected currency. Unsupported dimensions, no rows, continuation, or any
mismatch are inconclusive; rejected responses are not retained. The result is
only account-specific historical evidence, not a complete group cost record or
proof that billing is final, and does not change campaign acceptance.
[Cost Management filter dimensions](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/group-filter)

[Azure Cost Management Query API](https://learn.microsoft.com/en-us/rest/api/cost-management/query/usage?view=rest-cost-management-2025-03-01)

For the comparison, collect a second receipt with the same account filters,
expected currency and date range. Add `--billed-meters` and use a separate
output file. This mode groups by `ResourceId` and `MeterId`. Each row must
name the exact account and have a unique meter and UTC usage date. If Azure
rejects the dimension or returns an incomplete page, the receipt is
inconclusive. Use the admitted historical receipt without this option for
worker admission. The meter receipt preserves daily pre-tax cost grouped by
meter for reconciliation with the forecast and request observations.
[Azure Cost Management Query API](https://learn.microsoft.com/en-us/rest/api/cost-management/query/usage?view=rest-cost-management-2025-03-01)

## Containment and evidence

Use container deletion to fence late requests at the provider. Azure documents
that blob operations can continue for up to 30 seconds after a container DELETE
is accepted. After that interval they fail with 404. The provisioning process
must never recreate the run name. Verify deletion through the primary endpoint
after this interval. A missing blob inside a reachable container or an
authorization failure leaves deletion inconclusive. [Azure Delete Container](https://learn.microsoft.com/en-us/rest/api/storageservices/delete-container#remarks)

`python3 probes/g0-2/disposable_watchdog.py REGISTERED_CONFIG.json` is the
cleanup worker for a previously verified and registered container. Its trusted
launcher supplies the independent scoped Entra bearer token and active
container lease through `ROCKSTREAM_G02_WATCHDOG_BEARER_TOKEN` and
`ROCKSTREAM_G02_CONTAINER_LEASE_ID`. It attempts one lease-conditional DELETE,
waits at least 30 seconds after a 202 response, and requires a primary
`ContainerNotFound` observation. An unavailable response, failed precondition
or different 404 is inconclusive. The worker does not schedule itself or
verify fresh ownership at invocation. Use the registered configuration so
snapshot expiry cannot prevent the scheduled cleanup of its exact target.

Before creating billable resources or writing campaign data, verify the
independent watchdog against ADR 0015. The only setup exception is the
owner-approved empty-container interval for run
`bd5012ff-0690-41e8-87f9-1f531e50437b` in that ADR; it permits no blob writes
and does not apply to other runs. The local drill must cover target
binding, the cleanup deadline and writer death. The live provider drill is
subject to the same pre-creation gate outside that interval. Preserve a
successful scoped operation before deletion, the DELETE outcome and provider
request ID if available, and
authorized operations after the cutoff. Keep the same scoped writer credential
valid through those cutoff observations. Check the exact container's absence
and the continued existence of a sibling control. Record ambiguous outcomes
and provider errors. Do not report successful containment from a timeout or
successful dispatch alone.

The 30-second contract covers API accessibility. Verify final deletion of the
owned account and group and record retained data and charges separately. Before
provisioning, freeze workload, request and byte caps within ADR 0015's USD 25
estimate, and schedule cleanup with margin inside the 24-hour lifetime. Use
resource-specific Cost Management evidence and allow for reporting delay. If
the watchdog, independent verification, or cost visibility is unavailable, the
campaign stays inconclusive. [Azure storage cost accounting](https://learn.microsoft.com/en-us/azure/storage/common/storage-plan-manage-costs)

The metadata worker admission also rereads the current target group and the
two exact cleanup assignments, including assignments inherited at each scope.
Use dedicated system-assigned identities and keep their permissions fixed
throughout the run. Have the owner verify any delegation outside the RBAC
scope visible to the scoped reader. Admission confirms the exact encrypted
lease asset's name and metadata. The owner still installs the exact registered
private lease as described in the [Blob cutoff runbook](AZURE_BLOB_CUTOFF_RUNBOOK.md).
The runbook validates that lease before sending its conditional delete.
[Azure RBAC readback scope](https://learn.microsoft.com/en-us/azure/role-based-access-control/role-assignments-list-rest)

The standalone preflight checks the run names, tags, access and retention
settings in supplied snapshots. Keep provisioning receipts and verify the
remaining provider settings and scope separately. Scoped writer authentication,
independent watchdog activation and the live drill remain required before
qualifying this environment. Local Silo evidence applies to local diagnostics.

For a disposable containment trial only, `watchdog_schedule.py register` accepts
`--trial-only` when Azure omits the account or container versioned-immutability
field. The signed-in owner must be able to read the exact container with Entra:
registration and the pre-cutoff witness independently require a successful live
HEAD reporting false for versioned immutability, policy and legal hold. All other
retention checks remain strict. The private version-2 registration records the
account capability as unknown and binds the observed request IDs; it does not
claim the account capability is disabled. A separate campaign may use this
registration only after a completed independent trial with the same unknown
account capability and historical cost evidence pass admission. Before issuing a worker grant, the owner must observe
exactly the target container in a complete account inventory, refresh the
effective container protection and verify the distinct cleanup identities and
both schedules. A registration with an attempted cutoff witness cannot become a
campaign. The owner must keep the account exclusive so no other container or
retention protection can be added. The scheduled Blob cleanup must remove the
target before account finalization. Include these extra reads in the budget.
This does not prove the omitted account capability or replace verified trial
containment, account deletion, or cost evidence.

## Owner retained-object inventory diagnostic

After all campaign writers and background writers are confirmed stopped, and
before the registered cutoff, the separately signed-in owner may run:

```sh
python3 probes/g0-2/azure_retained_inventory.py PRIVATE_REGISTRATION_DIRECTORY RUN_ID --writers-stopped
```

The flag is an owner assertion, not verified writer fencing. The helper uses the
owner Entra CLI identity, never the writer SAS, and issues only List Blobs reads
for the exact registered primary account, container, and `rockstream-g02-RUN_ID/`
prefix. It requests snapshots, versions, deleted and uncommitted blobs. Its
private receipt binds the registration and records per-page response digests,
request identifiers and redacted per-object identities and observed logical
lengths. The receipt gives separate object counts and logical lengths for pure
history, hybrid, the copy control, and unattributed objects. It also reports
`synthetic-delta` and `synthetic-history` for objects under the exact
`synthetic-delta/` and `synthetic-history/` namespaces within the run prefix.
The breakdown includes uncommitted blob counts whose byte sizes remain unknown. The receipt
excludes names, opaque continuation markers, credentials and
raw provider XML. It caps the complete traversal at 16 pages of at most 100
items, 1 MB of response data and 45 seconds after the bounded token read, and
refuses incomplete pages, unexpected scope, malformed states or duplicate
entries. An incomplete traversal yields an inconclusive receipt; totals in it
are partial observations, not an inventory.

`complete_listing` means complete only for the requested include set.
Unexpected version-only placeholders are rejected.

Even a complete list reports **inconclusive**, with uncommitted block bytes
unknown: List Blobs can expose uncommitted-only blobs but does not establish
whether committed blobs have uncommitted blocks. The reported current, version,
snapshot and deleted logical lengths are not physical or billed retained bytes;
sharing, retention, partial uncommitted blocks, charges and concurrent writes
cannot be inferred from them. Raw responses are represented only by digests,
so the receipt cannot independently reconstruct Azure's XML. The registration
directory and the owner CLI identity must remain exclusively trusted; the
helper does not verify the operator identity. This diagnostic does not change
the retained-cost gate or replace billing evidence. See [List Blobs](https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs).
