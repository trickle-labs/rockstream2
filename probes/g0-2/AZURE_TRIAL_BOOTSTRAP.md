# Bootstrap one disposable trial group

`azure_trial_bootstrap.py` is an owner-side first stage for a previously
approved nonproduction subscription. It creates a UUID-named empty group, an
exact group-scoped finalizer role and assignment, and a new finalizer runbook
and one-time schedule in an existing owned Automation account. It validates
the account identity, source, role and schedule and saves owner-private
receipts. It does not create a storage account, container, or test data.

Run it with an already authenticated Azure CLI session:

```sh
python3 probes/g0-2/azure_trial_bootstrap.py SUBSCRIPTION_ID AUTOMATION_ACCOUNT_ID \
  AUTOMATION_PRINCIPAL_ID AUTOMATION_GROUP_CREATED_BOUND_UTC PRIVATE_PARENT PRIOR_ESTIMATE_MICRO_USD
```

The private parent must already exist, be owner-only, and have a trusted path.
The creation bound must be an owner-recorded UTC instant no later than creation
of the existing Automation group; the script also checks the Automation
account's reported creation time. The earlier bound protects that group's
24-hour lifetime. The prior estimate must include earlier campaign costs; the
new trial's USD 2 estimate and pricing assumptions are recorded separately.
Estimates do not enforce a spending limit. Enforce the recorded workload and
cleanup bounds independently before provisioning billable storage.

The script generates names before requests, checks the group is absent, uses
`If-None-Match: *`, and requires HTTP 201. Azure's resource-group-specific API
does not document conditional creation, so the owner must retain exclusive
control and treat ambiguous responses as inconclusive; the header is not a
provider-proven atomic-creation guarantee. It does not retry failed assertions
or mutating requests. If it stops after creating any resource, retain the printed
private directory, inspect its planned IDs and Azure state, and do not rerun
blindly. Custom role definitions persist separately and require cleanup after
the group is deleted. The finalizer readback is short-lived and must be
refreshed immediately before any storage account is provisioned.

An inconclusive result includes a fixed stage name without Azure response data
or credentials. The stage identifies the operation being attempted, not whether
it succeeded; inspect that exact resource before resuming.

If inspection shows the exact planned runbook is still `New`, its draft matches
`finalizer.py`, and the planned schedule and link are absent, resume once with
`python3 probes/g0-2/azure_finalizer_recovery.py PRIVATE_RECEIPTS SUBSCRIPTION_ID`.
The command rechecks scope, role, empty group, source, and timing, then writes a
one-use recovery intent before publishing. It preserves partial state on failure;
do not repeat it blindly. Automation schedule creation is create-or-update and
Azure does not document that `If-None-Match` provides atomic create-only
semantics; exclusive owner control of the frozen runbook and unique schedule
names remains required between inventory checks and creation.
