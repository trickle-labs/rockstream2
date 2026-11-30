"""Read the current owner's scoped cleanup assignments and lease asset metadata."""

import re
import subprocess

from azure_cutoff_witness import uuid_text
from azure_preflight import (
    RESOURCE_GROUP_API_VERSION, Inconclusive, check_group_identity, empty_group_ids, field, read_cli_json,
    require, validate_config,
)
from azure_schedule_readback import API, fetch, job_scope, verify_id

ROLE_API = "2022-04-01"
ASSIGNMENTS = "/providers/Microsoft.Authorization/roleAssignments/"
DEFINITIONS = "/providers/Microsoft.Authorization/roleDefinitions/"
BLOB_ACTIONS = {
    "Microsoft.Storage/storageAccounts/blobServices/containers/read",
    "Microsoft.Storage/storageAccounts/blobServices/containers/delete",
}
ARM_ACTIONS = {
    "Microsoft.Resources/subscriptions/resourceGroups/read",
    "Microsoft.Resources/subscriptions/resourceGroups/resources/read",
    "Microsoft.Resources/subscriptions/resourceGroups/delete",
    "Microsoft.Storage/storageAccounts/read",
}


def cli_json(command):
    try:
        return read_cli_json(command)
    except (OSError, subprocess.SubprocessError):
        raise Inconclusive("cannot verify cleanup authorization") from None


def scoped_resource_id(value, prefix):
    require(isinstance(value, str) and value.casefold().startswith(prefix.casefold())
            and uuid_text(value[len(prefix):]), "invalid cleanup RBAC resource ID")


def check_assignment(subscription, group, scope, principal_id, actions, data_actions=frozenset()):
    require(uuid_text(principal_id) == principal_id and isinstance(principal_id, str),
            "invalid cleanup principal ID")
    rows = cli_json(["az", "role", "assignment", "list", "--subscription", subscription,
                     "--assignee-object-id", principal_id, "--scope", scope,
                     "--include-inherited", "--include-groups", "--fill-principal-name", "false",
                     "--fill-role-definition-name", "false", "--only-show-errors", "--output", "json"])
    require(isinstance(rows, list) and len(rows) == 1, "cleanup principal lacks one exact assignment")
    assignment = rows[0]
    assigned_scope = field(assignment, "scope")
    require(uuid_text(field(assignment, "principalId")) == principal_id
            and field(assignment, "principalType") == "ServicePrincipal"
            and isinstance(assigned_scope, str) and assigned_scope.casefold() == scope.casefold()
            and all(assignment.get(key) is None for key in (
                "condition", "conditionVersion", "delegatedManagedIdentityResourceId",
            )), "cleanup role is broader than or differs from its exact direct scope")
    assignment_id = field(assignment, "id")
    scoped_resource_id(assignment_id, scope + ASSIGNMENTS)
    role_id = field(assignment, "roleDefinitionId")
    require(isinstance(role_id, str), "invalid cleanup role definition ID")
    role_scope = re.fullmatch(r"(.+)/providers/Microsoft\.Authorization/roleDefinitions/([^/]+)", role_id, re.IGNORECASE)
    require(role_scope is not None and any(role_scope[1].casefold() == allowed.casefold()
                                         for allowed in (f"/subscriptions/{subscription}", group, scope))
            and uuid_text(role_scope[2]), "unsupported cleanup role definition scope")
    definition = fetch(subscription, role_id, ROLE_API)
    verify_id(definition, role_id)
    permissions = field(definition, "properties", "permissions")
    require(isinstance(permissions, list) and len(permissions) == 1, "unexpected cleanup role permissions")
    permission = permissions[0]
    actual = field(permission, "actions")
    require(isinstance(actual, list) and all(isinstance(action, str) for action in actual)
            and len(actual) == len(actions) and {action.casefold() for action in actual} == {
                action.casefold() for action in actions}
            and all(field(permission, key) == [] for key in ("notActions", "notDataActions"))
            and isinstance(field(permission, "dataActions"), list)
            and len(field(permission, "dataActions")) == len(data_actions)
            and all(isinstance(value, str) for value in field(permission, "dataActions"))
            and {value.casefold() for value in field(permission, "dataActions")} == {
                value.casefold() for value in data_actions},
            "cleanup role permissions differ from the exact actions")
    result = {"scope": scope, "principal_id": principal_id, "assignment_id": assignment_id,
              "role_definition_id": role_id, "actions": sorted(actions)}
    if data_actions:
        result["data_actions"] = sorted(data_actions)
    return result


def observe_cleanup_authorization(config, plan):
    ids = validate_config(config)
    group = empty_group_ids(config)["group"]
    subscription = config["subscription_id"]
    blob = field(plan, "blob")
    finalizer = field(plan, "finalizer")
    _, _, automation = job_scope(blob, subscription)
    job_scope(finalizer, subscription)
    require(blob["principal_id"] != finalizer["principal_id"], "cleanup managed identities must be separate")
    observed = fetch(subscription, group, RESOURCE_GROUP_API_VERSION)
    check_group_identity(config, observed)
    group_evidence = {
        "id": group, "location": config["region"], "purpose": "rockstream-g02", "run_id": config["run_id"],
        "provisioning_state": "Succeeded", "managed_by": None,
    }
    blob_assignment = check_assignment(subscription, group, ids["container"], blob["principal_id"], BLOB_ACTIONS)
    finalizer_assignment = check_assignment(subscription, group, group, finalizer["principal_id"], ARM_ACTIONS)
    asset = f"rockstream-g02-lease-{config['run_id']}"
    asset_id = f"{automation}/variables/{asset}"
    metadata = cli_json(["az", "rest", "--method", "get", "--url",
                         f"https://management.azure.com{asset_id}?api-version={API}",
                         "--subscription", subscription, "--query", "{id:id,name:name,encrypted:properties.isEncrypted}",
                         "--only-show-errors", "--output", "json"])
    verify_id(metadata, asset_id)
    require(set(metadata) == {"id", "name", "encrypted"} and field(metadata, "name") == asset
            and field(metadata, "encrypted") is True, "cleanup lease asset metadata differs")
    return {"group": group_evidence, "blob_role": blob_assignment, "finalizer_role": finalizer_assignment,
            "lease_asset": {"id": asset_id, "name": asset, "encrypted": True}}
