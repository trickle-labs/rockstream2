"""Offline negative controls for the MS-110 real-process comparator."""

import importlib.util
import io
import unittest
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    "replacement", Path(__file__).with_name("check-native-replacement.py")
)
driver = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(driver)


class ReplacementOracle(unittest.TestCase):
    def test_interrupted_gate_exit_drains_and_records_inventory_before_reraising(self):
        class Child:
            stderr = object()
            stdout = io.StringIO("child output")
            returncode = 1
            pid = 321

            def poll(self):
                return self.returncode

        class Bucket:
            def __init__(self):
                self._exchange = lambda *args: (200, [], b"")
                self.drained = False

            def inventory(self):
                return {"wal/before.sst": 1}

            def inventory_snapshot(self):
                return {"wal/after.sst": 2}

            def stats(self):
                return {
                    "operations": {"GET": {"requests": 3}},
                    "live_count": 1,
                    "live_bytes": 2,
                    "peak_count": 1,
                    "peak_bytes": 2,
                    "failed_deletes": 0,
                    "transport_failures": {},
                }

        class Run:
            case = "tail67-two"

            def __init__(self):
                self.bucket = Bucket()
                self.child = Child()
                self.process_unwound = False

            @contextmanager
            def process(self, *_args, **_kwargs):
                try:
                    yield None, self.child
                finally:
                    self.process_unwound = True

            def drain(self):
                if not self.process_unwound:
                    raise AssertionError("drain ran before process unwind")
                self.bucket.drained = True

        run = Run()
        original_exchange = run.bucket._exchange
        events = []
        with patch.object(driver.base, "line", side_effect=RuntimeError("EOF")), patch.object(
            driver, "record", side_effect=lambda name, **fields: events.append((name, fields))
        ):
            with self.assertRaisesRegex(RuntimeError, "EOF"):
                driver.interrupt_at(run, "resume", "owner-durable")
        self.assertTrue(run.bucket.drained)
        self.assertIs(run.bucket._exchange, original_exchange)
        self.assertEqual([name for name, _ in events], ["fault_gate_process_exit", "fault_gate_failure_inventory"])
        failure = events[-1][1]
        self.assertEqual(failure["before"], {"wal/before.sst": 1})
        self.assertEqual(failure["after"], {"wal/after.sst": 2})
        self.assertTrue(failure["drain_completed"])
        self.assertTrue(failure["inventory_reconciled"])
        self.assertTrue(failure["inventory_verified_by_drain"])

    def test_failed_object_trace_is_bounded_and_omits_bucket_identity(self):
        def exchange(method, path, headers, body):
            if path.endswith("error"):
                raise OSError("transport")
            return 404, [], b""

        observe, failures, total = driver.observed_object_failures(exchange, limit=2)
        for key in ("one.sst", "two.sst", "three.sst"):
            observe("GET", f"/bucket-secret/ms110-v3/test/wal/{key}?versionId=hidden", {}, b"")
        with self.assertRaisesRegex(OSError, "transport"):
            observe("GET", "/bucket-secret/ms110-v3/test/wal/error", {}, b"")
        self.assertEqual(total(), 4)
        self.assertEqual(
            failures,
            [
                {"method": "GET", "path": "ms110-v3/test/wal/three.sst", "status": 404},
                {"method": "GET", "path": "ms110-v3/test/wal/error", "outcome": "OSError"},
            ],
        )

    def test_silo_fixture_requires_its_own_local_bridge_and_only_peer(self):
        container = "1" * 64
        fixture = "2" * 32
        network = {
            "Name": "ms110-fixture",
            "Internal": True,
            "Scope": "local",
            "Driver": "bridge",
            "Labels": {"rockstream.ms110.fixture": fixture},
            "Containers": {container: {}},
        }
        self.assertTrue(driver.fixture_network_matches(network, container, fixture))
        for key, value in (
            ("Name", "bridge"),
            ("Internal", False),
            ("Scope", "swarm"),
            ("Driver", "overlay"),
            ("Labels", {}),
            ("Containers", {container: {}, "other": {}}),
        ):
            with self.subTest(key=key):
                self.assertFalse(
                    driver.fixture_network_matches(dict(network, **{key: value}), container, fixture)
                )

    def test_silo_fixture_requires_only_the_bounded_volatile_data_tmpfs(self):
        container = {
            "HostConfig": {"Tmpfs": {"/data": driver.SILO_DATA_TMPFS}},
            "Mounts": [],
        }
        self.assertTrue(driver.silo_data_is_ephemeral(container))
        for bad in (
            {"HostConfig": {"Tmpfs": {}}, "Mounts": []},
            {
                "HostConfig": {"Tmpfs": {"/data": "rw,noexec,nosuid,size=134217727"}},
                "Mounts": [],
            },
            {
                "HostConfig": {"Tmpfs": {"/data": driver.SILO_DATA_TMPFS}},
                "Mounts": [{"Type": "volume", "Destination": "/data"}],
            },
        ):
            with self.subTest(container=bad):
                self.assertFalse(driver.silo_data_is_ephemeral(bad))

    def test_receipt_preserves_order_and_detects_omitted_change(self):
        before = [{"C": [1, "West"]}, {"O": [8, 1, 900]}]
        after = [{"C": [2, "North"]}, {"O": [8, 1, -500]}]
        keys = [("O", 8), ("C", 1), ("C", 2)]
        self.assertEqual(
            driver.receipt(before, after, keys),
            [
                {"old": before[1], "new": after[1]},
                {"old": before[0], "new": None},
                {"old": None, "new": after[0]},
            ],
        )
        self.assertEqual(driver.receipt([], after, None), [{"old": None, "new": row} for row in after])
        for wrong in [keys[1:], [*keys, keys[1]]]:
            with self.assertRaises(AssertionError):
                driver.receipt(before, after, wrong)

    def test_request_epoch_is_encoded_in_the_operation(self):
        prior = {"source": "old", "cut": 60}
        req = driver.request("fixture", prior, 0xE2)
        self.assertEqual(req["epoch"], 226)
        self.assertRegex(req["operation"], r"^00000000000000e2[0-9a-f]{32}$")
        for epoch in (0, -1, 1 << 64):
            with self.assertRaises(AssertionError):
                driver.request("fixture", prior, epoch)

    def test_note_only_update_distinguishes_null_and_empty_text(self):
        row = {"O": [1, 2, 3]}
        receipt = driver.receipt([row], [row], [("O", 1)], ({"1": None}, {"1": ""}))
        self.assertEqual(receipt, [{"old": row, "new": row, "note": [None, ""]}])
        with self.assertRaises(AssertionError):
            driver.receipt([row], [row], [], ({"1": None}, {"1": ""}))
        self.assertEqual(driver.receipt([], [row], None), [{"old": None, "new": row}])

    def test_replacement_seed_omits_note_but_next_order_receipt_keeps_it(self):
        seed = [{"C": [2, "South"]}, {"O": [103, 2, 700]}]
        current = [{"C": [2, "East"]}, {"O": [103, 2, 800]}, {"O": [104, 3, 600]}]
        notes = ({"103": "gap"}, {"103": "live", "104": None})
        self.assertTrue(all("note" not in change for change in driver.receipt([], seed, None)))
        changes = driver.receipt(seed, current, [("C", 2), ("O", 103), ("O", 104)], notes)
        self.assertNotIn("note", changes[0])
        self.assertEqual(changes[1]["note"], ["gap", "live"])
        self.assertEqual(changes[2]["note"], [None, None])

    def test_confirmation_cannot_hide_ahead_write_or_apply(self):
        for field in range(3):
            positions = [40] * 3
            positions[field] += 1
            status = {"confirmed": 40, "positions": positions, "active": True}

            class Source:
                @staticmethod
                def slot_status(sample=status):
                    return sample

            with self.subTest(position=field), self.assertRaisesRegex(AssertionError, "feedback ahead"):
                driver.Run.feedback(Source(), 40)

    def test_reference_highwater_sample_checks_available_object_evidence(self):
        refs = {
            "head": {
                "id": 4,
                "writer_epoch": 7,
                "compactor_epoch": 10,
                "last_l0_seq": 100,
                "replay_after_wal_id": 50,
                "compacted": [{"id": 2}, {"id": 5}],
            },
            "gc": {
                "compactions_revision": 8,
                "compactions_compactor_epoch": 11,
                "compactions": [{"destination": 6}, {"destination": None}],
            },
            "inventory": {
                "manifest_revision": 4,
                "compactions_revision": 8,
                "last_wal_id": 52,
                "verified_suffix_files": 2,
            },
            "highwaters": {
                "manifest_revision": 4,
                "compactions_revision": 8,
                "writer_epoch": 7,
                "compactor_epoch": 11,
                "sequence_row": 101,
                "wal_id": 52,
                "sorted_run_id": 6,
            },
        }
        self.assertEqual(
            driver.check_id_highwater_sample(refs), refs["highwaters"]
        )
        at_wal_boundary = deepcopy(refs)
        at_wal_boundary["inventory"]["last_wal_id"] = 114
        at_wal_boundary["inventory"]["verified_suffix_files"] = 64
        at_wal_boundary["highwaters"]["wal_id"] = 114
        driver.check_id_highwater_sample(at_wal_boundary)
        for path, value in (
            (("highwaters", "wal_id"), 49),
            (("highwaters", "wal_id"), 53),
            (("highwaters", "compactions_revision"), 9),
            (("highwaters", "compactor_epoch"), 12),
            (("highwaters", "sorted_run_id"), 5),
            (("highwaters", "writer_epoch"), 8),
            (("highwaters", "sequence_row"), -1),
        ):
            wrong = deepcopy(refs)
            wrong[path[0]][path[1]] = value
            with self.subTest(path=path), self.assertRaises(AssertionError):
                driver.check_id_highwater_sample(wrong)
        missing = deepcopy(refs)
        del missing["highwaters"]["compactions_revision"]
        with self.assertRaisesRegex(AssertionError, "missing ID highwaters"):
            driver.check_id_highwater_sample(missing)
        for field, value in (
            ("manifest_revision", 5),
            ("compactions_revision", 9),
            ("last_wal_id", 53),
            ("verified_suffix_files", 65),
        ):
            wrong = deepcopy(refs)
            wrong["inventory"][field] = value
            with self.subTest(sample=field), self.assertRaises(AssertionError):
                driver.check_id_highwater_sample(wrong)

    def test_cold_read_detects_mixed_lineage_and_hidden_state(self):
        expected = {
            "source": "new",
            "sequence": 2,
            "cut": 40,
            "lineage": {
                "gaps": [{"seed": 15}, {"seed": 30}],
                "gap": {"request": {"operation": "selected"}, "seed": 30, "mapping": 1},
                "images": [{"O": [105, 9, -200]}],
                "receipt": [40, 92, []],
                "floor": 40,
            },
            "orders": {
                "source": "old",
                "failed": 20,
                "cut": 10,
                "status": "quarantined",
                "rows": [[8, 900, 900]],
            },
        }
        value = dict(expected, epoch=5)
        self.assertEqual(driver.verify_inspection(value, expected, 0), 5)
        for path, changed in [
            (("epoch",), True),
            (("sequence",), 3),
            (("source",), "old"),
            (("lineage", "gap", "request", "operation"), "other"),
            (("lineage", "gap", "seed"), 40),
            (("lineage", "gaps", 0, "seed"), 10),
            (("lineage", "gap", "mapping"), 2),
            (("lineage", "images", 0, "O", 2), -700),
            (("lineage", "floor"), 30),
            (("lineage", "receipt", 1), 91),
            (("orders", "source"), "new"),
            (("orders", "rows"), []),
            (("orders", "failed"), None),
        ]:
            with self.subTest(path=path), self.assertRaises(AssertionError):
                wrong = deepcopy(value)
                at = wrong
                for key in path[:-1]:
                    at = at[key]
                at[path[-1]] = changed
                driver.verify_inspection(wrong, expected, 0)


if __name__ == "__main__":
    unittest.main()
