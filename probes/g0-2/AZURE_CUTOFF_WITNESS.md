# Disposable Azure writer cutoff witness

Use the verified source checkout and the owner terminal described in the
[Blob runbook guide](AZURE_BLOB_CUTOFF_RUNBOOK.md). Preserve the separate
subscription, resource ownership, spend, authorization, and scheduler drill
evidence required by [ADR 0015](../../docs/adr/0015-azure-first-object-storage.md).
The disposable trial needs an infinite lease and the two armed Azure Automation
jobs. Keep owner access and the Blob watchdog's credentials separate from the
writer's short-lived user-delegation SAS. Use an owner-only SAS file valid
through the planned finalizer start and expiring within the trial lifetime.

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
Keep exclusive control of the verified schedules and record the automatic
trigger in the owner drill evidence. [Job metadata](https://learn.microsoft.com/en-us/rest/api/automation/job/get?view=rest-automation-2024-10-23) · [Job source](https://learn.microsoft.com/en-us/rest/api/automation/job/get-runbook-content?view=rest-automation-2024-10-23) · [Job output](https://learn.microsoft.com/en-us/rest/api/automation/job/get-output?view=rest-automation-2024-10-23)

Each phase has a durable one-use intent and a private JSON outcome. Keep the
intents, results, and protected registration directory for the whole drill.
Each intent binds the same SAS and plan without storing the SAS itself. Count
a maximum of four Blob dispatches and two fixed 22-byte request bodies, alongside
the independently budgeted cleanup and control-plane reads. Preserve any
partial run as inconclusive. Use a fresh authorized scope for a new trial.
Collect the separate sibling-control observation and finalizer and retained-cost
evidence before qualification. The full writer remains gated.
