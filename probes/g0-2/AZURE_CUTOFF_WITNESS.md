# Disposable Azure writer cutoff witness

Use the verified source checkout and the owner terminal described in the
[Blob runbook guide](AZURE_BLOB_CUTOFF_RUNBOOK.md). Preserve the separate
subscription, resource ownership, spend, authorization, and scheduler drill
evidence required by [ADR 0015](../../docs/adr/0015-azure-first-object-storage.md).
The disposable trial needs an infinite lease and the two armed Azure Automation
jobs. Keep owner access and the Blob watchdog's credentials separate from the
writer's short-lived user-delegation SAS. Use an owner-only SAS file valid
through the planned finalizer start and expiring within the trial lifetime.

Create the empty control container separately as part of the owner drill;
its only permitted name is `rockstream-g02-control-` plus the first eight hex
digits of the run UUID. No writes to that control are authorized during the
drill. Sign the owner Azure CLI into a separate Entra identity with Blob read
permission on the control; the writer SAS is never used for this observation.
Before starting the witness, capture the control HEAD:

```sh
python3 probes/g0-2/azure_sibling_evidence.py before PRIVATE_REGISTRATION_DIRECTORY RUN_ID owner-plan.json
```

The observer uses the exact disposable account's primary endpoint and records
only the container ETag digest and request identifiers in a private receipt. It
does not establish who controls the signed-in CLI identity or independently
prove that the control is empty; preserve that separate provisioning evidence.

```sh
python3 probes/g0-2/azure_cutoff_witness.py before \
  PRIVATE_REGISTRATION_DIRECTORY RUN_ID owner-plan.json PRIVATE_SAS_FILE
```

The first invocation rereads the storage account, lease state and both schedules
through the owner CLI, reserves one attempt sequence in the private registration
directory, and issues one create-only PUT and one version-matched HEAD at the
exact primary endpoint. A successful first phase exits with
`before_witness_observed`. Allow the independent Blob job to run after the local
writer exits.

Retrieve the completed Blob Automation job resource name with the signed-in
owner identity. Use the full observed name in the form
`SCH_<link UUID>_<UUID>_<scheduled UTC ticks>`. Invoke the after phase after the Blob
job completes and with time remaining before the ARM finalizer.

```sh
python3 probes/g0-2/azure_cutoff_witness.py after \
  PRIVATE_REGISTRATION_DIRECTORY RUN_ID owner-plan.json PRIVATE_SAS_FILE SCHEDULED_JOB_NAME
```

The second invocation verifies the exact job identity, timing, source at
execution, and the lease-conditional delete report, then uses the same
still-valid SAS for a HEAD on the original marker and a create-only PUT on a
distinct marker. Both must return typed `ContainerNotFound` for
`cutoff_witness_observed`. A late readable marker or successful late create
produces `cutoff_witness_failed`. A 403, ordinary missing-blob response,
ambiguous request, expired window, or incomplete job evidence is inconclusive.
For a 403, the witness records a recognized Azure authorization error code when
available; unknown or duplicated error headers are omitted. It does not retain
the response body or credential. [Azure 403 troubleshooting](https://learn.microsoft.com/en-us/troubleshoot/azure/azure-storage/blobs/authentication/storage-troubleshoot-403-errors)
Keep exclusive control of the verified schedules and record the automatic
trigger in the owner drill evidence. [Job metadata](https://learn.microsoft.com/en-us/rest/api/automation/job/get?view=rest-automation-2024-10-23) · [Job source](https://learn.microsoft.com/en-us/rest/api/automation/job/get-runbook-content?view=rest-automation-2024-10-23) · [Job output](https://learn.microsoft.com/en-us/rest/api/automation/job/get-output?view=rest-automation-2024-10-23)

After the witness reports `cutoff_witness_observed`, and before the finalizer,
use the same owner CLI identity to read the control again:

```sh
python3 probes/g0-2/azure_sibling_evidence.py after PRIVATE_REGISTRATION_DIRECTORY RUN_ID owner-plan.json
```

The second observation checks the sealed local witness and schedule linkage,
requires the same ETag and records the exact completed job and SHA-256
digests of the two canonical target receipts it validated. Missing, changed,
unauthorized, ambiguous or late reads are inconclusive. It trusts the same
exclusively controlled private registration directory as the witness; it does
not independently re-fetch the completed job. Keep the account, registration,
and directory exclusive throughout the drill.

Each phase has a durable one-use intent and a private JSON outcome. Keep the
intents, results, and protected registration directory for the whole drill.
Each intent binds the same SAS and plan without storing the SAS itself. Count
a maximum of four Blob dispatches and two fixed 22-byte request bodies, alongside
the independently budgeted cleanup and control-plane reads. Preserve any
partial run as inconclusive. Use a fresh authorized scope for a new trial.
Collect the sibling-control, finalizer, and retained-cost evidence before qualification. The full writer remains gated.

## Join the completed trial evidence

After the paired sibling observation and finalizer complete, run the read-only
join from the same owner terminal and verified source checkout.

```sh
python3 probes/g0-2/azure_containment_evidence.py \
  PRIVATE_REGISTRATION_DIRECTORY RUN_ID owner-plan.json SCHEDULED_FINALIZER_JOB_NAME
```

For a version-2 trial, also pass `--sibling-plan SIBLING_PLAN.json` and
`--sibling-job-name SCHEDULED_SIBLING_JOB_NAME`. The join verifies that the exact
scheduled sibling job executed its frozen source, observed the control's
absence, and ran after the sibling witness and before the group finalizer. It
records the job and provider request IDs without recording the lease. A missing,
failed, late or different job leaves the trial inconclusive.

The join uses the generated target and sibling receipts in the pinned private
registration directory. It matches the target receipt bytes to the sibling
record, verifies their run, frozen plan, primary endpoint and ordered Blob
cutoff job, then invokes the live finalizer verifier itself to check the
named job and typed ARM absence. Keep the directory under exclusive owner
control. A complete join writes `RUN_ID.containment.json` once, with hashes of
the input receipts and the finalizer observation. An inconclusive result prints
a scoped diagnostic. Treat any partial file left by a write or sync failure as
inconclusive and preserve it under the same owner protection.

The joined receipt covers containment of this disposable trial. Keep the
campaign's own authorization, live checks, actual costs and measurements with
the existing qualification evidence.
