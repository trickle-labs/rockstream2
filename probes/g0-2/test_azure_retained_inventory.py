import datetime as dt
import json
import unittest
from unittest.mock import Mock, patch

import azure_retained_inventory as inventory
from azure_preflight import Inconclusive
from test_watchdog_schedule import RUN
import test_azure_schedule_readback as schedule


def page(config, prefix, records="", marker="", request_marker=""):
    marker_field = f"<Marker>{request_marker}</Marker>" if request_marker else ""
    return (f'<EnumerationResults ServiceEndpoint="{config["primary_blob_endpoint"]}" ContainerName="{config["container"]}">'
            f'<Prefix>{prefix}</Prefix>{marker_field}<MaxResults>100</MaxResults><Blobs>{records}</Blobs>'
            f'<NextMarker>{marker}</NextMarker></EnumerationResults>').encode()


def blob(name, size=5, extra="", committed=True):
    props = (f'<Etag>"e"</Etag><Last-Modified>Sun, 01 Nov 2026 00:00:00 GMT</Last-Modified>' if committed else "")
    return f'<Blob><Name>{name}</Name>{extra}<Properties>{props}<Content-Length>{size}</Content-Length></Properties></Blob>'


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.fixture = schedule.AzureScheduleReadbackTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.registration = self.fixture.registration
        self.config = self.registration["config"]
        self.prefix = f"rockstream-g02-{RUN}/"

    def parse(self, records, marker=""):
        return inventory.parse_page(page(self.config, self.prefix, records, marker), self.config, self.prefix, "", set())

    def test_states_and_incomplete_sizes(self):
        records = (blob(self.prefix + "a", 5) + blob(self.prefix + "b", 6, "<VersionId>v1</VersionId><IsCurrentVersion>false</IsCurrentVersion>")
                   + blob(self.prefix + "c", 7, "<Snapshot>s1</Snapshot>") + blob(self.prefix + "d", 8, "<Deleted>true</Deleted>")
                   + blob(self.prefix + "e", 9, committed=False))
        entries, marker = self.parse(records)
        self.assertEqual(marker, "")
        self.assertEqual([(x["state"], x["logical_bytes"]) for x in entries],
                         [("current", 5), ("version", 6), ("snapshot", 7), ("deleted", 8), ("uncommitted_unknown", None)])
        self.assertNotIn(self.prefix, repr(entries))

    def test_rejects_outside_duplicate_missing_and_ambiguous(self):
        cases = (blob(self.prefix + "x", "unknown"), blob(self.prefix + "x", "-1"),
                 blob(self.prefix + "x", 1, "<IsCurrentVersion>false</IsCurrentVersion>"),
                 blob(self.prefix + "x", "1" * 21),
                 blob(self.prefix + "x", 1, "<HasVersionsOnly>true</HasVersionsOnly>"),
                 blob(self.prefix[:-1] + "-sibling/x"), blob(self.prefix + "x") * 2,
                 blob(self.prefix + "x").replace("<Name>", '<Name Encoded="true">'))
        for value in cases:
            with self.subTest(value=value), self.assertRaises(Inconclusive):
                self.parse(value)
        with self.assertRaises(Inconclusive):
            inventory.parse_page(b'<!DOCTYPE a [<!ENTITY x "boom">]><a>&x;</a>', self.config, self.prefix, "", set())

    def test_two_pages_preserve_sanitized_evidence_but_do_not_claim_total(self):
        answers = [page(self.config, self.prefix, blob(self.prefix + "one"), "next"),
                   page(self.config, self.prefix, blob(self.prefix + "two", 9), "", "next")]
        def fake_fetch(config, token, prefix, marker, max_bytes, timeout):
            raw = answers.pop(0)
            return raw, {"request_id": RUN, "client_request_id": RUN,
                         "response_sha256": "a" * 64, "response_bytes": len(raw)}
        with patch("azure_retained_inventory.read_cli_bytes", return_value=b"fake.owner.token"), \
                patch("azure_retained_inventory.fetch_page", side_effect=fake_fetch):
            report = inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now)
        self.assertTrue(report["complete_listing"])
        self.assertEqual(report["result"], "inconclusive")
        self.assertEqual(report["totals"]["current"], {"count": 2, "logical_bytes": 14})
        self.assertIsNone(report["uncommitted_block_bytes"])
        saved = (self.fixture.directory / f"{RUN}.retained-inventory.json").read_text()
        self.assertNotIn("fake.owner.token", saved)
        self.assertNotIn("one", saved)
        self.assertEqual(json.loads(saved), report)

    def test_exact_layout_scopes_reconcile_all_retained_states_across_pages(self):
        pure = self.prefix + "layout-comparison/pure-history/"
        hybrid = self.prefix + "layout-comparison/hybrid/"
        control = self.prefix + "copy-control/"
        retained_version = "<VersionId>old</VersionId><IsCurrentVersion>false</IsCurrentVersion>"
        first = (blob(pure + "private-pure-object", 4)
                 + blob(hybrid + "private-hybrid-object", 5, retained_version)
                 + blob(control + "private-control-object", 6, "<Snapshot>s1</Snapshot>")
                 + blob(self.prefix + "layout-comparison/pure-history-other/lookalike", 7)
                 + blob(self.prefix + "synthetic-delta/private-delta-root", 13)
                 + blob(self.prefix + "synthetic-history-sibling/lookalike", 17))
        second = (blob(pure + "private-pure-object", 8, retained_version)
                  + blob(hybrid + "private-hybrid-object", 9, "<Deleted>true</Deleted>")
                  + blob(hybrid + "private-uncommitted-object", 10, committed=False)
                  + blob(pure, 11)
                  + blob(self.prefix + "pure-w1g-post-crash/pure-history/crash-object", 12)
                  + blob(self.prefix + "synthetic-delta/private-delta-root", 14, retained_version)
                  + blob(self.prefix + "synthetic-history/private-history-root", 15))
        answers = [page(self.config, self.prefix, first, "next"),
                   page(self.config, self.prefix, second, "", "next")]

        def fake_fetch(*args):
            raw = answers.pop(0)
            return raw, {"request_id": RUN, "client_request_id": RUN,
                         "response_sha256": "a" * 64, "response_bytes": len(raw)}

        with patch("azure_retained_inventory.read_cli_bytes", return_value=b"fake.owner.token"), \
             patch("azure_retained_inventory.fetch_page", side_effect=fake_fetch):
            report = inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now)
        self.assertTrue(report["complete_listing"])
        self.assertEqual(report["reason"], "uncommitted_block_bytes_unknown")
        self.assertEqual([entry["layout_scope"] for entry in report["entries"]],
                         ["pure-history", "hybrid", "copy-control", "unattributed", "synthetic-delta", "unattributed",
                          "pure-history", "hybrid", "hybrid", "unattributed", "unattributed", "synthetic-delta",
                          "synthetic-history"])
        groups = report["layout_totals"]
        self.assertEqual(groups["pure-history"]["totals"]["current"], {"count": 1, "logical_bytes": 4})
        self.assertEqual(groups["pure-history"]["totals"]["version"], {"count": 1, "logical_bytes": 8})
        self.assertEqual(groups["hybrid"]["totals"]["version"], {"count": 1, "logical_bytes": 5})
        self.assertEqual(groups["hybrid"]["totals"]["deleted"], {"count": 1, "logical_bytes": 9})
        self.assertEqual(groups["hybrid"]["uncommitted_blob_count"], 1)
        self.assertEqual(groups["copy-control"]["totals"]["snapshot"], {"count": 1, "logical_bytes": 6})
        self.assertEqual(groups["synthetic-delta"]["totals"]["current"], {"count": 1, "logical_bytes": 13})
        self.assertEqual(groups["synthetic-delta"]["totals"]["version"], {"count": 1, "logical_bytes": 14})
        self.assertEqual(groups["synthetic-history"]["totals"]["current"], {"count": 1, "logical_bytes": 15})
        self.assertEqual(groups["unattributed"]["totals"]["current"], {"count": 4, "logical_bytes": 47})
        self.assertEqual(sum(group["uncommitted_blob_count"] for group in groups.values()),
                         report["uncommitted_blob_count"])
        for state, metrics in report["totals"].items():
            for metric, total in metrics.items():
                self.assertEqual(sum(group["totals"][state][metric] for group in groups.values()), total)
        saved = (self.fixture.directory / f"{RUN}.retained-inventory.json").read_text()
        for name in ("private-pure-object", "private-hybrid-object", "private-delta-root", "private-history-root",
                     "lookalike", "crash-object", self.prefix):
            self.assertNotIn(name, saved)

    def test_layout_partition_cannot_hide_campaign_total_overflow(self):
        records = (blob(self.prefix + "layout-comparison/pure-history/a", inventory.MAX_U64)
                   + blob(self.prefix + "layout-comparison/hybrid/b", 1))
        raw = page(self.config, self.prefix, records)
        with patch("azure_retained_inventory.read_cli_bytes", return_value=b"fake.owner.token"), \
             patch("azure_retained_inventory.fetch_page", return_value=(raw, {
                 "request_id": RUN, "client_request_id": RUN,
                 "response_sha256": "a" * 64, "response_bytes": len(raw)})):
            with self.assertRaisesRegex(Inconclusive, "total overflow"):
                inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now)
        self.assertFalse((self.fixture.directory / f"{RUN}.retained-inventory.json").exists())

    def test_repeated_marker_is_inconclusive_and_scope_checked(self):
        answers = [page(self.config, self.prefix, "", "same"), page(self.config, self.prefix, "", "same", "same")]
        def fake_fetch(*args):
            raw = answers.pop(0)
            return raw, {"request_id": RUN, "client_request_id": RUN,
                         "response_sha256": "a" * 64, "response_bytes": len(raw)}
        with patch("azure_retained_inventory.read_cli_bytes", return_value=b"fake.owner.token"), \
                patch("azure_retained_inventory.fetch_page", side_effect=fake_fetch):
            report = inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now)
        self.assertFalse(report["complete_listing"])
        self.assertEqual(report["reason"], "incomplete_inventory")

    def test_writer_assertion_and_deadline_before_dispatch(self):
        with patch("azure_retained_inventory.read_cli_bytes") as token:
            with self.assertRaises(Inconclusive):
                inventory.run(str(self.fixture.directory), RUN, False, lambda: self.fixture.now)
            with self.assertRaises(Inconclusive):
                inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now + dt.timedelta(hours=1))
            token.assert_not_called()

    def test_actual_http_request_pins_scope_and_rejects_oversize(self):
        body = page(self.config, self.prefix)
        reply = Mock(status=200)
        reply.getheaders.return_value = [("x-ms-request-id", RUN)]
        reply.read.return_value = body
        with patch("azure_retained_inventory.http.client.HTTPSConnection") as connector:
            connector.return_value.getresponse.return_value = reply
            raw, receipt = inventory.fetch_page(self.config, b"fake.owner.token", self.prefix, "a+b/=&", len(body), 4)
            self.assertEqual(raw, body)
            self.assertEqual(receipt["response_bytes"], len(body))
            args = connector.return_value.request.call_args
            self.assertEqual(args.args[0], "GET")
            self.assertTrue(args.args[1].startswith(f"/{self.config['container']}?"))
            self.assertIn("marker=a%2Bb%2F%3D%26", args.args[1])
            self.assertIn("prefix=rockstream-g02-", args.args[1])
            self.assertEqual(args.kwargs["headers"]["Authorization"], "Bearer fake.owner.token")
            self.assertNotIn("fake.owner.token", repr(receipt))
            with self.assertRaises(Inconclusive):
                inventory.fetch_page(self.config, b"fake.owner.token", self.prefix, "", len(body) - 1, 4)
            connector.return_value.close.assert_called()

    def test_page_and_byte_caps_report_partial_inventory(self):
        raw = page(self.config, self.prefix, "", "next")
        with patch("azure_retained_inventory.MAX_PAGES", 1), \
                patch("azure_retained_inventory.read_cli_bytes", return_value=b"fake.owner.token"), \
                patch("azure_retained_inventory.fetch_page", return_value=(raw, {
                    "request_id": RUN, "client_request_id": RUN,
                    "response_sha256": "a" * 64, "response_bytes": len(raw)})):
            report = inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now)
        self.assertFalse(report["complete_listing"])
        self.assertEqual(len(report["pages"]), 1)

    def test_non_utf8_doctype_and_oversized_page_are_rejected(self):
        dangerous = '<!DOCTYPE a [<!ENTITY x "boom">]><a>&x;</a>'
        for encoding in ("utf-16", "utf-32"):
            with self.subTest(encoding=encoding), self.assertRaises(Inconclusive):
                inventory.parse_page(dangerous.encode(encoding), self.config, self.prefix, "", set())
        with self.assertRaises(Inconclusive):
            self.parse("".join(blob(self.prefix + str(n)) for n in range(101)))

    def test_deadline_after_parsing_refuses_completion(self):
        raw = page(self.config, self.prefix)
        def fake_fetch(*args):
            return raw, {"request_id": RUN, "client_request_id": RUN,
                         "response_sha256": "a" * 64, "response_bytes": len(raw)}
        moments = iter((0, 1, 2, 46))
        with patch("azure_retained_inventory.read_cli_bytes", return_value=b"fake.owner.token"), \
                patch("azure_retained_inventory.fetch_page", side_effect=fake_fetch):
            report = inventory.run(str(self.fixture.directory), RUN, True, lambda: self.fixture.now,
                                   monotonic=lambda: next(moments))
        self.assertFalse(report["complete_listing"])
        self.assertEqual(report["reason"], "incomplete_inventory")

    def test_historical_version_can_omit_current_marker(self):
        records = blob(self.prefix + "x", 17, "<VersionId>2026-11-29T10:00:00.0000000Z</VersionId>")
        entries, _ = self.parse(records)
        self.assertEqual([(item["state"], item["logical_bytes"]) for item in entries], [("version", 17)])

    def test_optional_false_deleted_marker_cannot_hide_duplicate(self):
        records = blob(self.prefix + "same") + blob(self.prefix + "same", extra="<Deleted>false</Deleted>")
        with self.assertRaises(Inconclusive):
            self.parse(records)
