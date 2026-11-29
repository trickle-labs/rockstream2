# Azure Automation Blob cutoff runbook

The empty-group drill establishes control-plane cleanup only. For a disposable
storage run, arm the separately reviewed cleanup for the owning resource group
before creating the billable account. The Blob cutoff runbook below deletes
only the registered container. It leaves account and group cleanup to that
separate job.

## Qualify the runtime and permissions

Use a dedicated Automation account with the `Python-3.10` cloud runtime. Its
runbooks share its asset scope. Before storing the real lease, run a harmless
probe in that exact account and runtime. Create an encrypted variable with a
known dummy string and confirm `automationassets.get_automation_variable`
returns that string. Emit only pass or fail, avoid Storage calls in the probe,
and retain the returned runtime and status. Microsoft's variable guide shows
the Python 3 asset API. Keep the live probe as an explicit prerequisite for the
runtime-linked Python 3.10 runbook. If the import or encrypted read fails, leave
the Blob job unarmed. [Automation variables](https://learn.microsoft.com/en-us/azure/automation/shared-resources/variables) ·
[Python runbook types](https://learn.microsoft.com/en-us/azure/automation/automation-runbook-types)

Give the Automation managed identity the container read and delete actions
only at the exact run container. The owner acquires and records the active
infinite lease separately. Require a scoped live drill to establish that
post-delete HEAD produces the typed `ContainerNotFound` under that identity.
An authorization denial leaves the cutoff inconclusive. Preserve exclusive
control of both cleanup identities and scopes during the trial.
[Delete Container authorization](https://learn.microsoft.com/en-us/rest/api/storageservices/delete-container) ·
[Get Container Properties authorization](https://learn.microsoft.com/en-us/rest/api/storageservices/get-container-properties)

## Render and arm

Register the exact disposable account and container with the owner-side
[watchdog registration](WATCHDOG_SCHEDULE.md), including the active lease and
the Blob cutoff deadline. Store the same lease string in the encrypted
Automation variable `rockstream-g02-lease-<RUN_ID>`. Use owner-side protected
input and exclude the value from console output, job parameters, source and
deployment receipts. REST variable creation accepts `properties.isEncrypted`
and a JSON-serialized string in `properties.value`. Verify and record only the
asset name and encryption flag. [Variable creation API](https://learn.microsoft.com/en-us/rest/api/automation/variable/create-or-update?view=rest-automation-2024-10-23)

From the verified source tree, render a standalone script:

```sh
python3 probes/g0-2/azure_blob_cutoff_runbook.py PRIVATE_REGISTRATION_DIRECTORY RUN_ID EXPIRES_UTC > runbook.py
```

The source embeds the immutable registered scope, interval, asset name and a
SHA-256 fingerprint to bind the retrieved lease to the registration. Preserve
the receipt separately. The generated script includes the repository's
existing cutoff worker and obtains a Storage-audience token at runtime via
managed identity. It needs the platform's Automation asset module and the
Python standard library. [Automation managed identity](https://learn.microsoft.com/en-us/azure/automation/enable-managed-identity-for-automation)

Set `EXPIRES_UTC` inside the registered account lifetime and after the start
by at least the worker's planned I/O and cutoff interval. Publish the reviewed
source and verify its readback, then link a one-time schedule at the registered
deadline. Leave time for the separate account and group cleanup. The runbook
checks the start and remaining verification time before obtaining credentials
and again before the first Storage request. It uses one lease-conditional
DELETE, a 30-second cutoff wait on accepted DELETE, and one HEAD. Its typed
post-delete evidence remains inconclusive if it arrives outside the window.
Capture the UTC outcome, job and request IDs, and independent observations with
the same unexpired writer capability before allowing qualification.

## Verify the finalizer schedule before provisioning storage

Once the finalizer is published and scheduled, use the frozen disposable config
and the exact finalizer manifest described below. For this command, save the
finalizer entry itself as `finalizer-plan.json`.

```sh
python3 probes/g0-2/azure_schedule_readback.py --finalizer-only \
  frozen-config.json finalizer-plan.json finalizer-receipt.json
```

This checks that the trial group is empty, that Azure has the expected
finalizer source and job link, and that the finalizer starts at least two
minutes in the future. The receipt has status `finalizer_schedule_observed`.
Use it before provisioning, alongside the separate ownership, role assignment,
and budget evidence. Run the two-schedule check before starting the writer.

## Verify both live schedules before a writer launch

After linking the Blob cutoff and ARM finalizer, run the owner-side check from
the same verified source tree that generated their published Python. Use the
owner's signed-in Azure CLI in a POSIX terminal with a writable `/dev/stdout`
alias and retain the result in a private directory. Azure CLI uses that alias
to transfer raw published bytes through a bounded pipe. An environment that
blocks opening the alias leaves either schedule readback inconclusive.

```sh
python3 probes/g0-2/azure_schedule_readback.py \
  PRIVATE_REGISTRATION_DIRECTORY RUN_ID owner-plan.json schedule-receipt.json
```

Freeze the two entries in `owner-plan.json` before verification. Use these
fields for both `blob` and `finalizer`:

- `automation_account_id` is the full ARM ID of the dedicated Automation
  account in a separate `rockstream-g02-automation-<UUID>` group in the trial
  subscription. Tag each group with `purpose=rockstream-g02-automation`
  and its suffix UUID as `run`.
- `principal_id` is the exact owner-verified system-assigned principal ID.
  Use different accounts and principals for Blob and ARM.
- `runbook` and `schedule` are their exact names. `link_id` is the UUID
  returned in the last component of the linked job schedule's ARM ID.
- `source_sha256` is the SHA-256 of the exact generated source before upload.
  `expires` is the UTC expiry embedded in that source.

For `finalizer`, also include `group_created`, `account_not_before`, and
`starts` from its frozen render inputs. The Blob start comes from the
registration deadline. Both schedules must start on whole UTC minutes.
The check requires two minutes of margin before Blob cutoff, two minutes
between Blob expiry and finalizer start, and two minutes between finalizer
expiry and the campaign group's 24-hour limit.

The check regenerates both sources and compares their hashes and exact
published bytes. It permits only the final newline omission observed in the
live drill. It independently reads the group, account, published Python 3.10
runbook, and enabled one-time schedule and checks that each job has exactly
one link. Schedule windows and account ownership must stay fixed. Run the
check again if its receipt expires or the owner changes an Azure resource.
The receipt records what Azure exposes before launch. Keep the separate
authorization, budget, ownership, and live cleanup evidence.

## Observe the writer across cutoff

Use the [disposable writer witness](AZURE_CUTOFF_WITNESS.md) before cutoff and
again after the completed Blob job. It shares the existing private registration
and verifies the exact scheduled job before issuing late requests.
