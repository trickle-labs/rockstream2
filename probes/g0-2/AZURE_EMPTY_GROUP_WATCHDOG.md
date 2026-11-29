# Azure Automation empty-group cleanup drill

Run this drill in the owner-approved nonproduction subscription before
provisioning billable test storage. The target is a freshly created
`rockstream-g02-<UUID>` group with the matching run tags and a complete empty
inventory. Record its successful creation receipt and creation time in UTC.
Use a separate disposable group for the Automation account so it can execute
and retain evidence while deleting the target. Keep both groups under exclusive
management and never recreate a name during the drill. Cleanup never applies to
any existing account or group.

The owner uses their signed-in Azure CLI for setup and final verification.
Create the new Automation account with a system-assigned managed identity.
Record the returned SKU. Azure can return `Basic` even when the request asks for
`Free`. For Basic, budget one initial cloud job invocation plus up to three
provider infrastructure retries, using the applicable paid rate and the maximum
sandbox runtime for each invocation. Treat the subscription's free runtime
allowance as unknown unless separately verified. Record that estimate against
the authorized campaign budget before linking the one-time schedule. Keep
watchers and optional paid integrations disabled. Free quota exhaustion leaves
the drill inconclusive. Verify the `Python-3.10` runtime exists in the new
account before upload.
[Automation account API](https://learn.microsoft.com/en-us/rest/api/automation/automation-account/create-or-update?view=rest-automation-2024-10-23) ·
[Managed identities](https://learn.microsoft.com/en-us/azure/automation/enable-managed-identity-for-automation) ·
[Automation pricing](https://learn.microsoft.com/en-us/azure/automation/overview#pricing-for-azure-automation) ·
[Sandbox runtime and retries](https://learn.microsoft.com/en-us/azure/automation/automation-runbook-execution#job-statuses)

## Install and arm

Set these shell variables from the two freshly created groups and the verified
Automation account. `SUBSCRIPTION`, `RUN`, `REGION`, and `CREATED` identify
the drill target. `AUTOMATION_URL` identifies the new Automation account on
`https://management.azure.com`, without a query. `AUTOMATION_REGION` identifies
the Automation account's region. Set `START` on a whole UTC minute, sufficiently
far ahead to complete upload and ARM readback, and at least five minutes ahead
when registering the schedule. Azure truncated the seconds in the live drill
schedule. `EXPIRES` must be after `START` and within 24 hours of `CREATED`.
Use UTC timestamps in `YYYY-MM-DDTHH:MM:SSZ` form. Work in a private directory
for evidence and use approved, verified repository source.

Create a new custom role whose assignable scopes contain only
`/subscriptions/$SUBSCRIPTION/resourceGroups/rockstream-g02-$RUN`. Grant its
three actions to the new Automation account's identity at that exact group
scope. Leave data actions empty. Retain the assignment and definition IDs for
final cleanup.

- `Microsoft.Resources/subscriptions/resourceGroups/read`
- `Microsoft.Resources/subscriptions/resourceGroups/resources/read`
- `Microsoft.Resources/subscriptions/resourceGroups/delete`

Verify the assignment and ensure the identity has no broader grants. Stop if the
owner cannot set this scope. Azure group DELETE cascades to children and offers
no documented generation precondition. The runbook checks the complete empty
inventory immediately before DELETE. Only the owner may manage that group, and
it must remain empty from creation through deletion.
[Azure custom roles](https://learn.microsoft.com/en-us/azure/role-based-access-control/custom-roles) ·
[Resource group DELETE API](https://learn.microsoft.com/en-us/rest/api/resources/resource-groups/delete)

Run the following in stages from the repository root. Check each command result
before continuing. `EVIDENCE_DIR` is a fresh private directory.

```sh
umask 077
api='api-version=2024-10-23'
book=G02EmptyDrillCleanup
book_url="$AUTOMATION_URL/runbooks/$book"

python3 probes/g0-2/azure_empty_group_watchdog.py --render \
  "$SUBSCRIPTION" "$RUN" "$REGION" "$CREATED" "$START" "$EXPIRES" \
  > "$EVIDENCE_DIR/runbook.py" &&
az rest --method put --subscription "$SUBSCRIPTION" --url "$book_url?$api" \
  --body "{\"location\":\"$AUTOMATION_REGION\",\"properties\":{\"runbookType\":\"Python\",\"runtimeEnvironment\":\"Python-3.10\",\"logVerbose\":false,\"logProgress\":false}}" \
  --output json &&
az rest --method put --subscription "$SUBSCRIPTION" --url "$book_url/draft/content?$api" \
  --headers Content-Type=text/plain --body "@$EVIDENCE_DIR/runbook.py"
```

The runtime-linked Python job uses `runbookType: Python`. Azure rejects
`Python3` when `runtimeEnvironment` is supplied.

Draft upload and publish are asynchronous. After draft upload, read back the
draft and compare bytes before publishing. Wait for the published state, then
read back the published source and compare again. The live upload returned
the source without its final newline. The comparison accepts that single
representation difference and rejects every other change.

```sh
verify_source() {
  python3 - "$EVIDENCE_DIR/runbook.py" "$1" <<'PYTHON'
import sys
from pathlib import Path

expected, actual = [Path(name).read_bytes() for name in sys.argv[1:]]
if actual != expected and not (expected.endswith(b"\n") and actual == expected[:-1]):
    raise SystemExit("Source differs by more than the final newline")
PYTHON
}

az rest --method get --subscription "$SUBSCRIPTION" --url "$book_url/draft/content?$api" \
  --output-file "$EVIDENCE_DIR/draft.py" &&
verify_source "$EVIDENCE_DIR/draft.py" &&
az rest --method post --subscription "$SUBSCRIPTION" --url "$book_url/publish?$api"
```

Create one UTC schedule and link it with a fresh `LINK_UUID`. Retain the returned
schedule and link, and re-read both to verify the intended association. Set up
no other trigger, and do not start the job manually.

```sh
schedule=G02EmptyDrillCleanupOnce
published=$(az rest --method get --subscription "$SUBSCRIPTION" --url "$book_url?$api" \
  --query "properties.state=='Published' && properties.runtimeEnvironment=='Python-3.10'" --output json) &&
[ "$published" = true ] &&
az rest --method get --subscription "$SUBSCRIPTION" --url "$book_url/content?$api" \
  --output-file "$EVIDENCE_DIR/published.py" &&
verify_source "$EVIDENCE_DIR/published.py" &&
az rest --method put --subscription "$SUBSCRIPTION" --url "$AUTOMATION_URL/schedules/$schedule?$api" \
  --body "{\"name\":\"$schedule\",\"properties\":{\"frequency\":\"OneTime\",\"timeZone\":\"UTC\",\"startTime\":\"$START\"}}" \
  --output json &&
schedule_readback=$(az rest --method get --subscription "$SUBSCRIPTION" \
  --url "$AUTOMATION_URL/schedules/$schedule?$api" \
  --query '{start:properties.startTime,enabled:properties.isEnabled,frequency:properties.frequency}' --output json) &&
python3 - "$START" "$schedule_readback" <<'PYTHON' &&
import datetime as dt
import json
import sys

start = dt.datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00"))
schedule = json.loads(sys.argv[2])
actual = dt.datetime.fromisoformat(schedule["start"].replace("Z", "+00:00"))
if schedule["enabled"] is not True or schedule["frequency"] != "OneTime" or actual != start:
    raise SystemExit("Schedule readback differs; no job linked")
PYTHON
az rest --method put --subscription "$SUBSCRIPTION" --url "$AUTOMATION_URL/jobSchedules/$LINK_UUID?$api" \
  --body "{\"properties\":{\"runbook\":{\"name\":\"$book\"},\"schedule\":{\"name\":\"$schedule\"}}}" \
  --output json
```

[Runbook upload API](https://learn.microsoft.com/en-us/rest/api/automation/runbook-draft/replace-content?view=rest-automation-2024-10-23) ·
[Runbook publish API](https://learn.microsoft.com/en-us/rest/api/automation/runbook/publish?view=rest-automation-2024-10-23) ·
[Schedule link API](https://learn.microsoft.com/en-us/rest/api/automation/job-schedule/create?view=rest-automation-2024-10-23)

## Observe and clean up

Stop the test process and let the one-time schedule fire. Capture the job
metadata and output from Azure. Each invocation sends at most one DELETE, and
`delete_accepted` records acceptance only. From a separate authorized read
session, verify a typed `ResourceGroupNotFound` for the drill target after the
scheduled job and continued existence of a separate, owner-created disposable
control group. A timeout, 403, or failed or late job leaves the drill
inconclusive. Remove only the dedicated drill assets, disposable control, and
custom role after retaining the results. Revalidate the actual campaign
schedule, Blob containment, and billing evidence before test storage is seeded.

## Arm the campaign group finalizer

After the empty-group drill passes, create a new, exclusively managed campaign
group and record its own creation receipt. Arm a separate one-time runbook for
that group before provisioning its storage account. Use the same upload,
readback, publication, and schedule verification procedure above with a fresh
private `EVIDENCE_DIR`, distinct runbook and schedule names, and a fresh link ID.
In place of `--render`, use:

```sh
python3 probes/g0-2/azure_empty_group_watchdog.py --render-finalizer \
  "$SUBSCRIPTION" "$RUN" "$REGION" "$CREATED" "$START" "$EXPIRES" \
  "$ACCOUNT_NOT_BEFORE" > "$EVIDENCE_DIR/runbook.py"
```

Record `ACCOUNT_NOT_BEFORE` independently in UTC after group creation and
before the first account provisioning request. The finalizer accepts a complete
empty inventory or exactly the derived `StorageV2` account named `rockstreamg02`
plus the run UUID's first eleven hexadecimal digits. It reads that account's
exact ARM ID and checks its type, location, run tags, and provider creation time
against `ACCOUNT_NOT_BEFORE` and the current observation. Other inventory,
pagination, unavailable account properties, and out-of-window execution leave
cleanup inconclusive. The empty drill's `--render` mode still requires an empty
inventory. [Storage account properties API](https://learn.microsoft.com/en-us/rest/api/storagerp/storage-accounts/get-properties?view=rest-storagerp-2025-08-01)

Use the three group actions above plus `Microsoft.Storage/storageAccounts/read`
in a separate custom role whose only assignable scope is this campaign group.
Assign it to the finalizer's managed identity only at that scope. The finalizer
uses no Blob credentials or data actions. Keep the scheduler outside the group
it deletes, and keep the campaign group under exclusive ownership from creation
through deletion. Only the authorized owner may provision its single account.
Stop provisioning before the finalizer can start, and never reuse or recreate
the group or account. ARM inventory and metadata checks are observations, so
they cannot protect against a concurrent resource change before DELETE.

Budget the linked finalizer and any separate Blob job before provisioning.
Choose `START` after the lease-conditional Blob watchdog and its verification
window. Leave time for ARM deletion and independent verification before the
campaign's 24-hour ceiling. The finalizer still runs if the earlier Blob
watchdog is inconclusive. Preserve that verdict and verify final account and
group absence independently. ARM DELETE acceptance alone does not establish
deletion, Blob cutoff, or final billing.

## Read the completed finalizer and verify ARM absence

After the campaign finalizer completes, use the same verified source checkout,
frozen disposable config, finalizer plan entry, and signed-in owner terminal
used for schedule readback. Supply the full observed scheduled job resource
name. Keep the new output file in an absolute private directory.

```sh
python3 probes/g0-2/azure_finalizer_evidence.py \
  CONFIG.json finalizer-plan.json SCHEDULED_FINALIZER_JOB_NAME PRIVATE_OUTPUT.json
```

The verifier reads the job, exact executed source, and accepted DELETE report.
It then performs up to two ARM GETs before the lifetime deadline. The group
requires typed `ResourceGroupNotFound`. The account lookup requires a typed
resource or parent-group absence. The receipt includes available request IDs,
status codes, and the observation time. Missing authorization, a generic 404,
or accepted deletion without subsequent typed absence is inconclusive.
[Automation job content](https://learn.microsoft.com/en-us/rest/api/automation/job/get-runbook-content?view=rest-automation-2024-10-23) · [Resource group GET](https://learn.microsoft.com/en-us/rest/api/resources/resource-groups/get?view=rest-resources-2021-04-01)

This receipt has `arm_absence_only` scope. Pair it with the exact trial's prior
account and Blob witness and with retained-cost evidence to establish storage
qualification. The owner ARM bearer travels only in memory to the pinned ARM
endpoint. Retain any partial receipt and preserve the disposition if it
remains inconclusive.
