import copy
import subprocess
import unittest
from unittest.mock import patch

import azure_cleanup_authorization as cleanup
import test_azure_schedule_readback as schedule
from azure_preflight import Inconclusive, RESOURCE_GROUP_API_VERSION, validate_config
from test_watchdog_schedule import RUN

ASSIGNMENT = "e60b82a8-788b-46e2-8d26-20a7d5df92a2"
ROLE = "28bee679-07a2-41aa-9b39-dcc56c7f2ca2"


class CleanupAuthorizationTests(unittest.TestCase):
    def setUp(self):
        self.schedule = schedule.AzureScheduleReadbackTests()
        self.schedule.setUp()
        self.addCleanup(self.schedule.doCleanups)
        self.config = self.schedule.registration["config"]
        self.plan = self.schedule.plan
        self.subscription = self.config["subscription_id"]
        self.group, self.container = self.schedule.add_empty_group()["group"], validate_config(self.config)["container"]
        self.observed_group = self.schedule.azure[self.group]
        self.role_id = f"/subscriptions/{self.subscription}{cleanup.DEFINITIONS}{ROLE}"
        self.asset_name = f"rockstream-g02-lease-{RUN}"
        self.asset_id = f"{self.plan['blob']['automation_account_id']}/variables/{self.asset_name}"
        self.asset = {"id": self.asset_id, "name": self.asset_name, "encrypted": True}
        self.blob = self.assignment("blob", self.container)
        self.arm = self.assignment("finalizer", self.group)
        self.blob_role = self.role(cleanup.BLOB_ACTIONS)
        self.arm_role = self.role(cleanup.ARM_ACTIONS)
        self.reads = self.patch("azure_cleanup_authorization.fetch")
        self.cli = self.patch("azure_cleanup_authorization.read_cli_json")
        self.reset()

    def patch(self, target):
        patcher = patch(target)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def assignment(self, kind, scope):
        return {"id": scope + cleanup.ASSIGNMENTS + ASSIGNMENT, "scope": scope,
                "principalId": self.plan[kind]["principal_id"], "principalType": "ServicePrincipal",
                "roleDefinitionId": self.role_id, "condition": None}

    def role(self, actions):
        return {"id": self.role_id, "properties": {"permissions": [
            {"actions": sorted(actions), "notActions": [], "dataActions": [], "notDataActions": []},
        ]}}

    def reset(self, *, group=None, blob=None, arm=None, blob_role=None, arm_role=None, asset=None):
        self.reads.reset_mock()
        self.cli.reset_mock()
        self.reads.side_effect = [self.observed_group if group is None else group,
                                  self.blob_role if blob_role is None else blob_role,
                                  self.arm_role if arm_role is None else arm_role]
        self.cli.side_effect = [[self.blob] if blob is None else blob,
                                [self.arm] if arm is None else arm,
                                self.asset if asset is None else asset]

    def invoke(self):
        return cleanup.observe_cleanup_authorization(self.config, self.plan)

    def test_exact_current_group_role_scopes_and_metadata_only_asset_request(self):
        proof = self.invoke()
        self.assertEqual(proof["group"]["id"], self.group)
        self.assertEqual(proof["blob_role"]["scope"], self.container)
        self.assertEqual(proof["finalizer_role"]["scope"], self.group)
        self.assertEqual(proof["blob_role"]["actions"], sorted(cleanup.BLOB_ACTIONS))
        self.assertEqual(proof["finalizer_role"]["actions"], sorted(cleanup.ARM_ACTIONS))
        self.assertEqual(proof["lease_asset"], self.asset)
        calls = [call.args[0] for call in self.cli.call_args_list]
        for command, expected in zip(calls, (self.blob, self.arm)):
            self.assertEqual(command[:4], ["az", "role", "assignment", "list"])
            self.assertEqual(command[command.index("--scope") + 1], expected["scope"])
            self.assertEqual(command[command.index("--assignee-object-id") + 1], expected["principalId"])
            self.assertIn("--include-inherited", command)
            self.assertIn("--include-groups", command)
            self.assertNotIn("--all", command)
        self.assertEqual(calls[2][:5], ["az", "rest", "--method", "get", "--url"])
        self.assertEqual(calls[2][5], f"https://management.azure.com{self.asset_id}?api-version={cleanup.API}")
        self.assertEqual(calls[2][calls[2].index("--query") + 1], "{id:id,name:name,encrypted:properties.isEncrypted}")
        self.assertEqual([call.args for call in self.reads.call_args_list], [
            (self.subscription, self.group, RESOURCE_GROUP_API_VERSION),
            (self.subscription, self.role_id, cleanup.ROLE_API),
            (self.subscription, self.role_id, cleanup.ROLE_API),
        ])

    def test_refuses_group_identity_ownership_or_managed_scope_before_role_reads(self):
        for changed in ({"id": self.group + "-sibling"}, {"location": "eastus"},
                        {"tags": {"purpose": "rockstream-g02", "run": ROLE}},
                        {"properties": {"provisioningState": "Deleting"}}, {"managedBy": "service"}):
            with self.subTest(changed=changed):
                self.reset(group={**self.observed_group, **changed})
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.cli.assert_not_called()

    def test_refuses_missing_inherited_alternative_and_conditioned_assignments(self):
        for blob in ([], [self.blob, {**self.blob, "scope": self.group}], [{**self.blob, "scope": self.group}],
                     [{**self.blob, "principalId": ROLE}], [{**self.blob, "principalType": "Group"}],
                     [{**self.blob, "condition": "1==1"}], [{**self.blob, "roleDefinitionId": "/outside"}]):
            with self.subTest(blob=blob):
                self.reset(blob=blob)
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.assertEqual(self.reads.call_count, 1)

    def test_refuses_wrong_role_actions_data_actions_or_subtractive_permissions(self):
        for key, value in (("actions", ["*"]), ("actions", []), ("dataActions", ["*"]), ("notActions", ["x"])):
            with self.subTest(key=key, value=value):
                role = copy.deepcopy(self.blob_role)
                role["properties"]["permissions"][0][key] = value
                self.reset(blob_role=role)
                with self.assertRaises(Inconclusive):
                    self.invoke()
                self.assertEqual(self.cli.call_count, 1)

    def test_refuses_wrong_or_unencrypted_lease_metadata_and_cli_error(self):
        for change in ({"encrypted": False}, {"encrypted": 1}, {"id": self.asset_id + "-sibling"},
                       {"name": self.asset_name + "-sibling"}, {"value": "unexpected raw data"}):
            with self.subTest(change=change):
                self.reset(asset={**self.asset, **change})
                with self.assertRaises(Inconclusive):
                    self.invoke()
        self.reset()
        self.cli.side_effect = subprocess.CalledProcessError(1, ["az"], output="private provider detail")
        with self.assertRaisesRegex(Inconclusive, "cannot verify cleanup authorization"):
            self.invoke()


if __name__ == "__main__":
    unittest.main()
