import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from test_azure_preflight import SUB, example


RUN = "36a4a6ed-0ce8-478c-a831-655d9b187bdd"
GROUP = f"rockstream-g02-{RUN}"
SCOPE = f"/subscriptions/{SUB}/resourceGroups/{GROUP}"
URL = f"https://management.azure.com{SCOPE}/providers/Microsoft.CostManagement/query?api-version=2025-03-01"
START, END = "2026-11-28", "2026-11-29"
COST = 0.763241


def config():
    value, _ = example()
    account = "rockstreamg0236a4a6ed0ce"
    value.update(run_id=RUN, resource_group=GROUP, container=GROUP, account=account,
                 primary_blob_endpoint=f"https://{account}.blob.core.windows.net/",
                 cleanup={"scope": "disposable-container", "delete_container": True})
    return value


def response():
    return {
        "id": f"{SCOPE}/providers/Microsoft.CostManagement/Query/9af9459d-441d-4055-9ed0-83d4c4a363fb",
        "properties": {
            "columns": [
                {"name": "PreTaxCost", "type": "Number"},
                {"name": "ResourceType", "type": "String"},
                {"name": "UsageDate", "type": "Number"},
                {"name": "Currency", "type": "String"},
            ],
            "rows": [[COST, "Microsoft.Storage/storageAccounts", 20261129, "NOK"]],
            "nextLink": None,
        },
    }


class AzureCostEvidenceTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        az = self.directory / "az"
        az.write_text(
            f"#!{sys.executable}\n"
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "Path(os.environ['G02_FAKE_AZ_CALL']).write_text(json.dumps(sys.argv[1:]))\n"
            "print(os.environ['G02_FAKE_AZ_RESPONSE'])\n"
            "if os.environ.get('G02_FAKE_AZ_ERROR'):\n"
            "    print(os.environ['G02_FAKE_AZ_ERROR'], file=sys.stderr)\n"
            "    sys.exit(4)\n"
        )
        az.chmod(0o700)
        self.output = self.directory / "cost.json"
        self.call = self.directory / "call.json"

    def invoke(self, reply=None, *, frozen=None, start=START, end=END, error="", extra=()):
        frozen_path = self.directory / "config.json"
        frozen_path.write_text(json.dumps(config() if frozen is None else frozen))
        script = Path(__file__).with_name("azure_cost_evidence.py")
        env = dict(os.environ, PATH=f"{self.directory}:{os.environ.get('PATH', '')}",
                   G02_FAKE_AZ_CALL=str(self.call), G02_FAKE_AZ_RESPONSE="" if reply is None else json.dumps(reply),
                   G02_FAKE_AZ_ERROR=error)
        result = subprocess.run([sys.executable, str(script), str(frozen_path), start, end, str(self.output), *extra],
                                capture_output=True, text=True, env=env, timeout=5)
        self.assertEqual(result.stderr, "")
        return result.returncode, json.loads(result.stdout)

    def test_scoped_query_saves_private_evidence_and_only_reports_status(self):
        reply = response()
        code, status = self.invoke(reply)
        self.assertEqual((code, status), (0, {"result": "cost_rows_observed"}))
        argv = json.loads(self.call.read_text())
        evidence = json.loads(self.output.read_text())
        self.assertEqual(argv[:7], ["rest", "--method", "post", "--url", URL, "--subscription", SUB])
        self.assertEqual(json.loads(argv[argv.index("--body") + 1]), evidence["request"])
        self.assertEqual(evidence["request"]["type"], "Usage")
        self.assertEqual(evidence["request"]["timePeriod"], {
            "from": f"{START}T00:00:00Z", "to": f"{END}T23:59:59Z",
        })
        self.assertEqual(evidence["url"], URL)
        self.assertEqual(evidence["response"], reply)
        self.assertEqual(evidence["status"], status)
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o600)

    def test_empty_partial_and_unrelated_responses_are_preserved_but_inconclusive(self):
        for change in ("no_rows", "no_content", "pagination", "wrong_scope", "wrong_date", "unavailable"):
            with self.subTest(change=change):
                reply = response()
                error = ""
                if change == "no_rows":
                    reply["properties"]["rows"] = []
                if change == "no_content":
                    reply = None
                if change == "pagination":
                    reply["properties"]["nextLink"] = "https://irrelevant.invalid/?sensitive=opaque"
                if change == "wrong_scope":
                    reply["id"] = reply["id"].replace(GROUP, "unrelated")
                if change == "wrong_date":
                    reply["properties"]["rows"][0][2] = 20261130
                if change == "unavailable":
                    error = "provider diagnostic must stay private"
                code, status = self.invoke(reply, error=error)
                self.assertEqual(code, 2)
                self.assertEqual(status["result"], "inconclusive")
                self.assertNotIn("irrelevant", repr(status))
                self.assertNotIn("diagnostic", repr(status))
                saved = json.loads(self.output.read_text())
                self.assertEqual(saved["response"], None if error else reply)
                self.assertEqual(saved["status"], status)
                self.output.unlink()

    def test_rejects_unowned_scope_invalid_dates_and_existing_output_before_cli(self):
        owner, _ = example()
        for kwargs in ({"frozen": owner}, {"frozen": dict(config(), resource_group=GROUP + "-sibling")},
                       {"start": "2026-11-30"}, {"start": "20261128"}):
            with self.subTest(kwargs=kwargs):
                code, _ = self.invoke(response(), **kwargs)
                self.assertEqual(code, 2)
                self.assertFalse(self.output.exists())
                self.assertFalse(self.call.exists())
        self.output.write_text("existing")
        code, _ = self.invoke(response())
        self.assertEqual(code, 2)
        self.assertEqual(self.output.read_text(), "existing")
        self.assertFalse(self.call.exists())

    def test_owner_history_filters_and_checks_exact_identity(self):
        account = f"{SCOPE}/providers/Microsoft.Storage/storageAccounts/{config()['account']}"
        subscription = f"/subscriptions/{SUB}"
        reply = {"id": f"{subscription}/providers/Microsoft.CostManagement/query/9af9459d-441d-4055-9ed0-83d4c4a363fb",
                 "properties": {"columns": [{"name": n, "type": t} for n, t in (
                     ("PreTaxCost", "Number"), ("ResourceGroup", "String"), ("ResourceId", "String"),
                     ("UsageDate", "Number"), ("Currency", "String"))],
                     "rows": [[COST, GROUP, account, 20261129, "NOK"]], "nextLink": None}}
        flags = ("--owner-authorized-subscription-history", "--expected-currency", "NOK")
        code, status = self.invoke(reply, extra=flags)
        self.assertEqual((code, status), (0, {"result": "cost_rows_observed"}))
        argv = json.loads(self.call.read_text())
        self.assertIn(f"https://management.azure.com{subscription}/providers/Microsoft.CostManagement/query?api-version=2025-03-01", argv)
        dataset = json.loads(argv[argv.index("--body") + 1])["dataset"]
        self.assertEqual(dataset["filter"], {"and": [
            {"dimensions": {"name": "ResourceGroup", "operator": "In", "values": [GROUP]}},
            {"dimensions": {"name": "ResourceId", "operator": "In", "values": [account]}},
        ]})
        self.assertEqual([g["name"] for g in dataset["grouping"]], ["ResourceGroup", "ResourceId"])
        self.assertEqual(json.loads(self.output.read_text())["response"], reply)
        self.output.unlink()
        for kind in ("empty", "sibling_group", "sibling_account", "other_subscription", "date", "currency", "pagination", "columns", "provider_error"):
            with self.subTest(kind=kind):
                bad = json.loads(json.dumps(reply))
                row = bad["properties"]["rows"][0]
                if kind == "empty": bad["properties"]["rows"] = []
                if kind == "sibling_group": row[1] += "-sibling"
                if kind == "sibling_account": row[2] += "-sibling"
                if kind == "other_subscription": bad["id"] = bad["id"].replace(SUB, "00000000-0000-0000-0000-000000000000")
                if kind == "date": row[3] = 20261130
                if kind == "currency": row[4] = "USD"
                if kind == "pagination": bad["properties"]["nextLink"] = "secret opaque continuation"
                if kind == "columns": bad["properties"]["columns"][2]["name"] = "ResourceType"
                code, result = self.invoke(bad, extra=flags, error="secret provider error" if kind == "provider_error" else "")
                self.assertEqual(code, 2)
                self.assertEqual(result["result"], "inconclusive")
                self.assertNotIn("secret", repr(result))
                self.assertIsNone(json.loads(self.output.read_text())["response"])
                self.output.unlink()

    def test_billed_meter_rows_are_exact_account_daily_evidence(self):
        account = f"{SCOPE}/providers/Microsoft.Storage/storageAccounts/{config()['account']}"
        subscription = f"/subscriptions/{SUB}"
        meter = "020a1002-0b76-498d-bac9-c3ae0329ee44"
        reply = {
            "id": f"{subscription}/providers/Microsoft.CostManagement/query/9af9459d-441d-4055-9ed0-83d4c4a363fb",
            "properties": {
                "columns": [{"name": name, "type": kind} for name, kind in (
                    ("UsageDate", "Number"), ("MeterId", "String"), ("Currency", "String"),
                    ("ResourceId", "String"), ("PreTaxCost", "Number"))],
                "rows": [[20261129, meter, "NOK", account, COST],
                         [20261128, meter, "NOK", account, 0]],
                "nextLink": None,
            },
        }
        flags = ("--billed-meters", "--owner-authorized-subscription-history", "--expected-currency", "NOK")
        code, status = self.invoke(reply, extra=flags)
        self.assertEqual((code, status), (0, {"result": "cost_meter_rows_observed"}))
        evidence = json.loads(self.output.read_text())
        self.assertEqual(evidence["response"], reply)
        dataset = evidence["request"]["dataset"]
        self.assertEqual([group["name"] for group in dataset["grouping"]], ["ResourceId", "MeterId"])
        self.assertEqual(dataset["filter"], {"and": [
            {"dimensions": {"name": "ResourceGroup", "operator": "In", "values": [GROUP]}},
            {"dimensions": {"name": "ResourceId", "operator": "In", "values": [account]}},
        ]})
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o600)
        self.output.unlink()
        for change in ("malformed trace", "different account", "unexpected currency", "duplicate day and meter", "paginated"):
            with self.subTest(change=change):
                bad = json.loads(json.dumps(reply))
                rows = bad["properties"]["rows"]
                if change == "malformed trace": rows[0][1] = "invalid-meter"
                if change == "different account": rows[0][3] += "-sibling"
                if change == "unexpected currency": rows[0][2] = "USD"
                if change == "duplicate day and meter": rows[1][:2] = [rows[0][0], meter.upper()]
                if change == "paginated": bad["properties"]["nextLink"] = "opaque private continuation"
                code, status = self.invoke(bad, extra=flags)
                self.assertEqual((code, status["result"]), (2, "inconclusive"))
                self.assertIsNone(json.loads(self.output.read_text())["response"])
                self.output.unlink()

    def test_history_requires_currency_and_canonical_disposable_before_dispatch(self):
        for frozen, flags in (
            (config(), ("--owner-authorized-subscription-history",)),
            (config(), ("--owner-authorized-subscription-history", "--expected-currency", "nok")),
            (config(), ("--expected-currency", "NOK")),
            (config(), ("--billed-meters",)),
            (config(), ("--billed-meters", "--expected-currency", "NOK")),
            (dict(config(), account="rockstreamg0236a4a6ed0cf"),
             ("--owner-authorized-subscription-history", "--expected-currency", "NOK")),
        ):
            with self.subTest(frozen=frozen, flags=flags):
                code, _ = self.invoke(response(), frozen=frozen, extra=flags)
                self.assertEqual(code, 2)
                self.assertFalse(self.call.exists())
                self.assertFalse(self.output.exists())
