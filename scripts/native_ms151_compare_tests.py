import unittest
import native_ms151_compare as ms
from contextlib import contextmanager, redirect_stdout
import io
import hashlib
import json
import subprocess
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from native_ms151_compare import (
    CADENCE_APPROVAL_REF,
    EXTRA_CUSTOMERS,
    DirectClient,
    HARDCODED_ROWS,
    READ_OFFSETS_NS,
    assert_rows,
    close_app_resources,
    marker_value,
    estimate_canonical_source_bytes,
    paired_order,
    seed_unmatched_customers_sql,
    self_check,
    unit_without_oracle,
    verify_pilot,
    verify_direct_display,
    verify_hardcoded,
    native_arm,
    main,
    campaign_manifest,
    pg_snapshot,
    offer_timing_fields,
    validate_cadence_bounds,
    approved_cadence_bounds,
    cadence_protocol_record,
    offer_target_ns,
    validate_offer_time,
    verify_cadence,
    readiness_response,
    readiness_event,
    readiness_failure_events,
    TimedContext,
    child_poll_state,
    process_sample,
    run_attempt,
    require_frozen_storage_pin,
    verify_original_grid,
)
from native_lifecycle_fixture import replacement as replacement_harness


TEST_BOUNDS = {"max_lateness_ns": 100, "max_paired_offset_difference_ns": 40,
               "approval": {"decision_ref": "synthetic-test-only", "approved_by": "test"}}
APPROVED_BOUNDS = {"max_lateness_ns": 100_000_000,
                   "max_paired_offset_difference_ns": 50_000_000,
                   "approval": {"decision_ref": CADENCE_APPROVAL_REF, "approved_by": "Grove"}}


def frozen_lock(version="0.18.1"):
    return "\n".join(
        f'[[package]]\nname = "{name}"\nversion = "{version}"\n'
        'source = "registry+https://github.com/rust-lang/crates.io-index"\n'
        for name in ("slatedb", "slatedb-common", "slatedb-mirror", "slatedb-txn-obj")
    )


class Ms151ComparisonTests(unittest.TestCase):
    def test_frozen_storage_pin_rejects_candidate_and_mixed_versions(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            lock = root / "Cargo.lock"
            lock.write_text(frozen_lock(), encoding="utf-8")
            require_frozen_storage_pin(root)
            for disallowed in (frozen_lock("0.19.0"),
                               frozen_lock().replace('version = "0.18.1"', 'version = "0.19.0"', 1),
                               frozen_lock().replace('registry+https://github.com/rust-lang/crates.io-index',
                                                     'git+https://github.com/slatedb/slatedb', 1),
                               frozen_lock() + frozen_lock("0.19.0"),
                               frozen_lock().rsplit("[[package]]", 1)[0]):
                lock.write_text(disallowed, encoding="utf-8")
                with self.assertRaises(ValueError):
                    require_frozen_storage_pin(root)

    @staticmethod
    @contextmanager
    def worker_temp_directory(scratch):
        temporary_directory = tempfile.TemporaryDirectory
        with patch.object(replacement_harness.tempfile, "TemporaryDirectory",
                          side_effect=lambda **_kwargs: temporary_directory(dir=scratch)):
            yield

    @staticmethod
    def mock_ms151_worker(scratch, poll_states):
        run = replacement_harness.Run.__new__(replacement_harness.Run)
        run.case, run.count, run.root = "ms140", 0, Path(scratch)
        run.workers, run.max_workers = 0, 1
        run.deadline = time.monotonic() + 30
        run.binary = "reviewed-binary"
        run.bucket = SimpleNamespace(port=9000, name="fixture")
        run.ms151_observability = True
        key = Path(scratch) / "key"
        principals = [Path(scratch) / f"principal-{index}" for index in range(3)]
        for path in [key, *principals]:
            path.write_bytes(b"x" * 32)
            path.chmod(0o600)
        run.ms140_key = key
        run.ms140_key_identity = (key.stat().st_dev, key.stat().st_ino)
        run.ms140_principal_files = principals
        run.ms140_principal_identities = [(path.stat().st_dev, path.stat().st_ino) for path in principals]
        run.ms140_credentials = ["x" * 32 for _ in principals]
        run.ms140_origin = (time.time_ns() - time.clock_gettime_ns(time.CLOCK_MONOTONIC)) // 1_000_000
        run.ms140_sql, run.ms140_target, run.ms140_direct = "SELECT 1", "sales", False
        child = MagicMock()
        child.pid = 12345
        child.poll.side_effect = poll_states
        child.returncode = -9
        child.stderr = io.BytesIO(b"private-secret-material")
        return run, child

    def test_offer_timing_uses_immutable_absolute_grid_and_actual_spacing(self):
        from native_ms151_compare import TX_SPACING_NS

        seed_ack_ns = 1_000_000_000
        previous_offer_ns = seed_ack_ns + TX_SPACING_NS + 100
        offer_ns = seed_ack_ns + 2 * TX_SPACING_NS + 750_000_000
        self.assertEqual(offer_timing_fields(2, seed_ack_ns, offer_ns, previous_offer_ns), {
            "offer_id": 2,
            "offer_target_ns": seed_ack_ns + 2 * TX_SPACING_NS,
            "offer_actual_ns": offer_ns,
            "offer_offset_ns": 750_000_000,
            "actual_offer_spacing_ns": offer_ns - previous_offer_ns,
            "offer_spacing_basis": "previous_offer",
        })
        self.assertEqual(offer_target_ns(seed_ack_ns, 3), seed_ack_ns + 3 * TX_SPACING_NS)

    def test_bounds_fail_closed_and_synthetic_parameters_validate(self):
        self.assertEqual(approved_cadence_bounds(), APPROVED_BOUNDS)
        record = cadence_protocol_record()
        self.assertTrue(record["bounds_approved"])
        self.assertEqual(record["max_lateness_ns"], 100_000_000)
        self.assertEqual(validate_cadence_bounds(TEST_BOUNDS), TEST_BOUNDS)
        synthetic_record = cadence_protocol_record(TEST_BOUNDS)
        self.assertFalse(synthetic_record["bounds_approved"])
        self.assertIsNone(synthetic_record["max_lateness_ns"])
        with patch("native_ms151_compare.CADENCE_BOUNDS", TEST_BOUNDS), \
             self.assertRaisesRegex(AssertionError, "approved #863 decision"):
            approved_cadence_bounds()
        with patch("native_ms151_compare.CADENCE_BOUNDS", {**APPROVED_BOUNDS, "max_lateness_ns": 200_000_000}), \
             self.assertRaisesRegex(AssertionError, "approved #863 decision"):
            approved_cadence_bounds()
        for invalid in (
            None,
            {**TEST_BOUNDS, "max_lateness_ns": True},
            {**TEST_BOUNDS, "max_lateness_ns": 0},
            {**TEST_BOUNDS, "max_lateness_ns": 4_000_000_000},
            {**TEST_BOUNDS, "max_paired_offset_difference_ns": 100},
            {**TEST_BOUNDS, "approval": None},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(AssertionError):
                validate_cadence_bounds(invalid)

    @staticmethod
    def cadence_arm(arm, offsets=(0, 0, 0, 0), ack=1_000_000_000):
        from native_ms151_compare import TX_SPACING_NS
        result = {
            "arm": arm, "seed_commit_ack_ns": ack,
            "seed": {"reads": [{"display_start_ns": ack + 1, "display_end_ns": ack + 2,
                                  "display_deadline_met": True}]},
            "seed_oracle_start_ns": ack + 3, "seed_oracle_complete_ns": ack + 4,
            "transactions": [],
        }
        previous_offer = None
        for step, offset in enumerate(offsets, start=1):
            target = ack + step * TX_SPACING_NS
            actual = target + offset
            transaction = offer_timing_fields(step, ack, actual, previous_offer)
            transaction_begin = actual + 5
            commit_ack = actual + 10
            first_start = commit_ack + 1
            first_end = commit_ack + 2
            oracle_start = first_end + 1
            transaction.update({"step": step, "source_transaction_begin_ns": transaction_begin,
                                "commit_ack_ns": commit_ack,
                                "first_display_start_ns": first_start,
                                "first_display_end_ns": first_end,
                                "display_deadline_met": True,
                                "oracle_start_ns": oracle_start,
                                "oracle_complete_ns": oracle_start + 10})
            result["transactions"].append(transaction)
            previous_offer = actual
        return result

    def test_absolute_grid_lateness_and_paired_bounds_inside_on_outside(self):
        arms = [self.cadence_arm("A", (0, 99, 100, 0)),
                self.cadence_arm("B", (40, 59, 60, 40))]
        self.assertTrue(verify_cadence(arms, TEST_BOUNDS)["passed"])
        arms[0]["transactions"][0]["offer_actual_ns"] -= 1
        with self.assertRaisesRegex(AssertionError, "early"):
            verify_cadence(arms, TEST_BOUNDS)
        arms = [self.cadence_arm("A", (0, 0, 0, 0)), self.cadence_arm("B", (41, 0, 0, 0))]
        with self.assertRaisesRegex(AssertionError, "paired offer offsets"):
            verify_cadence(arms, TEST_BOUNDS)

    def test_approved_numeric_bound_edges_and_distinct_arm_origins(self):
        bounds = approved_cadence_bounds()
        ack = 5_000_000_000
        target = offer_target_ns(ack, 1)
        for offset in (0, 1, bounds["max_lateness_ns"] - 1, bounds["max_lateness_ns"]):
            with self.subTest(offset=offset):
                self.assertEqual(validate_offer_time(1, ack, target + offset, bounds)["offer_offset_ns"], offset)
        with self.assertRaisesRegex(AssertionError, "early"):
            validate_offer_time(1, ack, target - 1, bounds)
        with self.assertRaisesRegex(AssertionError, "maximum lateness"):
            validate_offer_time(1, ack, target + bounds["max_lateness_ns"] + 1, bounds)
        for difference in (bounds["max_paired_offset_difference_ns"] - 1,
                           bounds["max_paired_offset_difference_ns"]):
            arms = [self.cadence_arm("A", ack=1_000_000_000),
                    self.cadence_arm("B", (difference, 0, 0, 0), ack=8_000_000_000)]
            self.assertTrue(verify_cadence(arms, bounds)["passed"])
        arms = [self.cadence_arm("A", ack=1_000_000_000),
                self.cadence_arm("B", (bounds["max_paired_offset_difference_ns"] + 1, 0, 0, 0),
                                 ack=8_000_000_000)]
        with self.assertRaisesRegex(AssertionError, "paired offer offsets"):
            verify_cadence(arms, bounds)

    def test_cumulative_offset_drift_does_not_retime_later_targets(self):
        arm = self.cadence_arm("A", (1, 20, 60, 99))
        self.assertEqual([item["offer_target_ns"] for item in arm["transactions"]],
                         [arm["seed_commit_ack_ns"] + step * 4_000_000_000
                          for step in range(1, 5)])
        self.assertEqual([item["offer_offset_ns"] for item in arm["transactions"]], [1, 20, 60, 99])
        self.assertNotEqual(arm["transactions"][1]["actual_offer_spacing_ns"], 4_000_000_000)
        with self.assertRaisesRegex(AssertionError, "maximum lateness"):
            validate_offer_time(4, arm["seed_commit_ack_ns"],
                                arm["seed_commit_ack_ns"] + 4 * 4_000_000_000 + 101, TEST_BOUNDS)

    def test_missing_duplicate_offers_deadline_overrun_and_oracle_order_fail(self):
        arms = [self.cadence_arm("A"), self.cadence_arm("B")]
        arms[0]["seed_oracle_complete_ns"] = arms[0]["seed_commit_ack_ns"] - 1
        with self.assertRaisesRegex(AssertionError, "seed ACK, display or independent oracle"):
            verify_cadence(arms, TEST_BOUNDS)
        arms = [self.cadence_arm("A"), self.cadence_arm("B")]
        arms[0]["transactions"].pop()
        with self.assertRaisesRegex(AssertionError, "incomplete or duplicated"):
            verify_cadence(arms, TEST_BOUNDS)
        arms = [self.cadence_arm("A"), self.cadence_arm("B")]
        arms[0]["transactions"][2]["step"] = 2
        with self.assertRaisesRegex(AssertionError, "incomplete or duplicated"):
            verify_cadence(arms, TEST_BOUNDS)
        arms = [self.cadence_arm("A"), self.cadence_arm("B")]
        item = arms[0]["transactions"][0]
        item["source_transaction_begin_ns"] = item["offer_actual_ns"] - 3
        item["commit_ack_ns"] = item["offer_actual_ns"] - 2
        item["first_display_start_ns"] = item["commit_ack_ns"] + 1
        item["first_display_end_ns"] = item["commit_ack_ns"] + 2
        item["oracle_start_ns"] = item["first_display_end_ns"] + 1
        item["oracle_complete_ns"] = item["oracle_start_ns"] + 10
        with self.assertRaisesRegex(AssertionError, "offer, transaction begin, ACK"):
            verify_cadence(arms, TEST_BOUNDS)
        arms = [self.cadence_arm("A"), self.cadence_arm("B")]
        item = arms[0]["transactions"][0]
        item["first_display_end_ns"] = item["commit_ack_ns"] + 2_000_000_001
        item["display_deadline_met"] = False
        with self.assertRaisesRegex(AssertionError, "two-second display deadline"):
            verify_cadence(arms, TEST_BOUNDS)
        arms = [self.cadence_arm("A"), self.cadence_arm("B")]
        arms[0]["transactions"][0]["oracle_complete_ns"] = arms[0]["seed_commit_ack_ns"] + 8_000_000_001
        with self.assertRaisesRegex(AssertionError, "offered before the preceding oracle"):
            verify_cadence(arms, TEST_BOUNDS)

    def test_readiness_and_stderr_diagnostics_are_bounded_and_secret_safe(self):
        self.assertEqual(readiness_response(17, None)["state"], "missing")
        self.assertEqual(readiness_response(17, '{"ready":\n')["state"], "malformed")
        self.assertEqual(readiness_response(17, '{"ready":18}\n')["state"], "invalid")
        self.assertEqual(readiness_response(17, '{"ready":17}\n')["state"], "valid")
        secret = "private-secret-material"
        diagnostic = readiness_response(17, f"{secret}x" * 40000)
        self.assertTrue(diagnostic["truncated"])
        self.assertNotIn(secret, repr(diagnostic))
        running = type("Child", (), {"poll": lambda self: None})()
        exited = type("Child", (), {"poll": lambda self: -9})()
        wrong_ready = readiness_event(17, '{"ready":18}\n', running)
        self.assertEqual((wrong_ready["state"], wrong_ready["child_poll_state"]), ("invalid", "running"))
        malformed = readiness_failure_events(17, readiness_response(17, '{"ready":\n'),
                                             running, RuntimeError())
        self.assertEqual((malformed[0]["state"], malformed[0]["child_poll_state"]),
                         ("malformed", "running"))
        termination = readiness_failure_events(17, None, exited, RuntimeError())
        self.assertEqual(termination[0]["state"], "missing")
        self.assertEqual(termination[0]["child_returncode"], -9)
        self.assertNotIn("cause", termination[0])
        timeout = readiness_failure_events(17, readiness_response(17, None), running, TimeoutError())
        self.assertEqual([event["event"] for event in timeout], ["readiness_failure", "readiness_timeout"])
        recognized = replacement_harness.ms151_stderr_classification(b"activation deadline")
        unknown = replacement_harness.ms151_stderr_classification(secret.encode())
        self.assertEqual(recognized["classification"], "recognized")
        self.assertEqual(unknown["classification"], "unknown")
        self.assertNotIn(secret, repr(unknown))
        self.assertTrue(replacement_harness.ms151_stderr_classification(b"x" * 4097)["truncated"])
        self.assertTrue(replacement_harness.ms151_stderr_classification("ø" * 2049)["truncated"])

    def test_cleanup_signal_and_watchdog_events_retain_outcomes_without_cause_inference(self):
        usage = SimpleNamespace(ru_maxrss=1024, ru_utime=0.0, ru_stime=0.0)
        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None] * 4 + [-9] * 8)
            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness, "record") as record, \
                 patch.object(replacement_harness.os, "killpg") as killpg, \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), run.worker("init"):
                    pass
            killpg.assert_called_once()
            events = [call.args[0] for call in record.call_args_list]
            signal_event = next(call.kwargs for call in record.call_args_list
                                if call.args[0] == "signal_attempt")
            self.assertEqual((signal_event["phase"], signal_event["outcome"]), ("cleanup", "sent"))
            stderr = next(call.kwargs for call in record.call_args_list
                          if call.args[0] == "stderr_classification")
            self.assertEqual(stderr["classification"], "unknown")
            self.assertNotIn("private-secret-material", repr(record.call_args_list))
            self.assertIn("child_exit", events)

        class ImmediateTimer:
            def __init__(self, _seconds, callback):
                self.callback = callback
            def start(self):
                self.callback()
            def cancel(self):
                pass

        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None] * 5 + [-9] * 8)
            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness.threading, "Timer", ImmediateTimer), \
                 patch.object(replacement_harness, "record") as record, \
                 patch.object(replacement_harness.os, "killpg") as killpg, \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), self.assertRaisesRegex(RuntimeError, "readiness failed"):
                    with run.worker("init"):
                        raise RuntimeError("readiness failed")
            self.assertEqual(killpg.call_count, 1)
            self.assertIn("watchdog_expired", [call.args[0] for call in record.call_args_list])
            watchdog_signal = next(call.kwargs for call in record.call_args_list
                                   if call.args[0] == "signal_attempt")
            self.assertEqual(watchdog_signal["phase"], "watchdog")
            failure_events = [(call.args[0], call.kwargs.get("phase"))
                              for call in record.call_args_list
                              if call.args[0] in ("first_failure", "subsequent_failure")]
            self.assertEqual(failure_events, [("first_failure", "watchdog"),
                                               ("subsequent_failure", "worker")])
            self.assertLess([call.args[0] for call in record.call_args_list].index("first_failure"),
                            [call.args[0] for call in record.call_args_list].index("signal_attempt"))

        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None] * 5 + [-9] * 8)
            def fail_watchdog_event(event, **_fields):
                if event == "watchdog_expired":
                    raise OSError("trace write failed")

            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness.threading, "Timer", ImmediateTimer), \
                 patch.object(replacement_harness, "record", side_effect=fail_watchdog_event) as record, \
                 patch.object(replacement_harness.os, "killpg") as killpg, \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), self.assertRaisesRegex(RuntimeError, "readiness failed"):
                    with run.worker("init"):
                        raise RuntimeError("readiness failed")
            killpg.assert_called_once()
            watchdog_signal = next(call.kwargs for call in record.call_args_list
                                   if call.args[0] == "signal_attempt")
            self.assertEqual(watchdog_signal["phase"], "watchdog")
            telemetry_failure = next(call.kwargs for call in record.call_args_list
                                     if call.args[0] == "observability_write_failure")
            self.assertEqual(telemetry_failure["failures"],
                             [{"event": "watchdog_expired", "error_type": "OSError"}])

        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None] * 5 + [-9] * 8)
            def fail_child_started(event, **_fields):
                if event == "child_started":
                    raise OSError("trace write failed")

            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness, "record", side_effect=fail_child_started) as record, \
                 patch.object(replacement_harness.os, "killpg") as killpg, \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), self.assertRaisesRegex(RuntimeError, "child-start observation"):
                    with run.worker("init"):
                        raise RuntimeError("readiness failed")
            killpg.assert_called_once()
            telemetry_failure = next(call.kwargs for call in record.call_args_list
                                     if call.args[0] == "observability_write_failure")
            self.assertEqual(telemetry_failure["failures"],
                             [{"event": "child_started", "error_type": "OSError"}])

        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None, OSError("poll failed"), None, None] + [-9] * 20)
            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness.threading, "Timer", ImmediateTimer), \
                 patch.object(replacement_harness, "record") as record, \
                 patch.object(replacement_harness.os, "killpg") as killpg, \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), self.assertRaisesRegex(RuntimeError, "readiness failed"):
                    with run.worker("init"):
                        raise RuntimeError("readiness failed")
            killpg.assert_called_once()
            watchdog_event = next(call.kwargs for call in record.call_args_list
                                  if call.args[0] == "watchdog_expired")
            self.assertEqual((watchdog_event["poll_state"], watchdog_event["poll_error_type"]),
                             ("unavailable", "OSError"))
            watchdog_signal = next(call.kwargs for call in record.call_args_list
                                   if call.args[0] == "signal_attempt")
            self.assertEqual(watchdog_signal["phase"], "watchdog")

        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None] * 8 + [-9] * 8)
            def fail_first_failure(event, **_fields):
                if event == "first_failure":
                    raise OSError("trace write failed")

            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness, "record", side_effect=fail_first_failure) as record, \
                 patch.object(replacement_harness.os, "killpg"), \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), self.assertRaisesRegex(RuntimeError, "readiness failed"):
                    with run.worker("init"):
                        raise RuntimeError("readiness failed")
            telemetry_failure = next(call.kwargs for call in record.call_args_list
                                     if call.args[0] == "observability_write_failure")
            self.assertEqual(telemetry_failure["failures"],
                             [{"event": "worker_failure", "error_type": "OSError"}])

        with tempfile.TemporaryDirectory() as scratch:
            run, child = self.mock_ms151_worker(scratch, [None] * 8 + [-9] * 8)
            child.wait.side_effect = subprocess.TimeoutExpired("native", 5)
            with patch.object(replacement_harness.subprocess, "Popen") as popen, \
                 patch.object(replacement_harness, "record") as record, \
                 patch.object(replacement_harness.os, "killpg"), \
                 patch.object(replacement_harness.resource, "getrusage", return_value=usage):
                popen.return_value.__enter__.return_value = child
                with self.worker_temp_directory(scratch), self.assertRaisesRegex(RuntimeError, "readiness failed"):
                    with run.worker("init"):
                        raise RuntimeError("readiness failed")
            events = [(call.args[0], call.kwargs) for call in record.call_args_list]
            names = [event for event, _ in events]
            self.assertLess(names.index("first_failure"), names.index("cleanup_failure"))
            self.assertEqual(next(fields["outcome"] for event, fields in events
                                  if event == "signal_attempt"), "sent")

    def test_resource_sample_labels_cumulative_and_unavailable_measurements(self):
        usage = type("Usage", (), {"ru_utime": 1.0, "ru_stime": 2.0, "ru_maxrss": 4096})()
        with patch("native_ms140_costs.process_sample", return_value={"worker": None,
              "postgres_postmaster": None, "silo_cgroup": None}), \
             patch("native_ms151_compare.resource.getrusage", return_value=usage):
            sample = process_sample(type("Run", (), {"root": Path("/no-postgres-fixture")})())
        self.assertEqual(sample["worker_sample_status"], "unavailable")
        self.assertEqual(sample["silo_cgroup_status"], "unavailable")
        self.assertEqual(sample["supervisor"]["cumulative_self_cpu_seconds"], 3.0)
        self.assertIn("all reaped supervisor children", sample["reaped_children_cumulative"]["scope"])
        self.assertEqual(sample["reaped_children_cumulative"]["cumulative_rss_high_water_platform_units"], 4096)

        worker = {"pid": 123, "cpu_time": "00:00:01", "rss_kib": 2048}
        with patch("native_ms140_costs.process_sample", return_value={"worker": worker,
              "postgres_postmaster": None, "silo_cgroup": "cpu 10 20"}), \
             patch("native_ms151_compare.resource.getrusage", return_value=usage):
            sample = process_sample(type("Run", (), {"root": Path("/no-postgres-fixture")})())
        self.assertEqual(sample["worker_sample_status"], "attributed_pid_sample")
        self.assertEqual(sample["worker"]["cpu_time_scope"],
                         "cumulative CPU time for this exact PID; ps resolution")
        self.assertEqual(sample["worker"]["rss_scope"],
                         "instantaneous resident set in KiB; not a high-water mark")
        self.assertEqual(sample["silo_cgroup_status"], "attributed_fixture_sample")

    def test_timed_context_retains_cleanup_interval_when_attempt_fails(self):
        class ExitContext:
            def __init__(self, failure=None):
                self.failure = failure

            def __exit__(self, _kind, _error, _trace):
                if self.failure:
                    raise self.failure
                return False

        result = {}
        context = TimedContext(ExitContext(), "postgres_fixture")
        context.result = result
        output = io.StringIO()
        primary = RuntimeError("private-secret-material")
        with patch("native_ms151_compare.time.monotonic_ns", side_effect=(100, 150)), \
             redirect_stdout(output):
            context.__exit__(RuntimeError, primary, None)
        event = json.loads(output.getvalue())
        self.assertEqual((event["scope"], event["duration_ns"], event["triggering_failure_type"]),
                         ("postgres_fixture", 50, "RuntimeError"))
        self.assertAlmostEqual(result["cleanup_seconds"], 50 / 1_000_000_000)
        self.assertNotIn("private-secret-material", output.getvalue())

        cleanup_failure = RuntimeError("cleanup failed")
        context = TimedContext(ExitContext(cleanup_failure), "native_fixture")
        output = io.StringIO()
        with patch("native_ms151_compare.time.monotonic_ns", side_effect=(200, 275)), \
             redirect_stdout(output), self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            context.__exit__(None, None, None)
        event = json.loads(output.getvalue())
        self.assertEqual((event["duration_ns"], event["context_exit_returned"],
                          event["context_exit_error_type"]), (75, False, "RuntimeError"))

        context = TimedContext(ExitContext(cleanup_failure), "native_fixture")
        primary = RuntimeError("readiness failed")
        output = io.StringIO()
        with patch("native_ms151_compare.time.monotonic_ns", side_effect=(300, 375)), \
             redirect_stdout(output):
            self.assertFalse(context.__exit__(RuntimeError, primary, None))
        event = json.loads(output.getvalue())
        self.assertEqual((event["triggering_failure_type"], event["context_exit_error_type"]),
                         ("RuntimeError", "RuntimeError"))
        self.assertNotIn("cleanup failed", output.getvalue())

    def test_incomplete_attempt_retains_total_elapsed_time(self):
        def fail():
            raise TimeoutError("readiness timeout")

        with tempfile.TemporaryDirectory() as scratch, \
             patch("native_ms151_compare.time.monotonic_ns", side_effect=(100, 250)):
            result = run_attempt(Path(scratch), "arm-B", fail)
            events = [json.loads(line) for line in (Path(scratch) / "arm-B.jsonl").read_text().splitlines()]
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(events[-1]["event"], "attempt_end")
        self.assertEqual((events[-1]["status"], events[-1]["duration_ns"]), ("incomplete", 150))

    def test_exact_result_and_negative_controls(self):
        self.assertEqual(self_check(), {
            "positive_exact_cut": True,
            "rejected": {"wrong_cents": True, "stale": True, "partial": True},
        })
        self.assertEqual(len(READ_OFFSETS_NS), 7)
        self.assertEqual(verify_hardcoded(list(HARDCODED_ROWS[4].values()), 4, "small"),
                         HARDCODED_ROWS[4])

    def test_large_cohort_preserves_existing_limits_and_pattern(self):
        sql = seed_unmatched_customers_sql(EXTRA_CUSTOMERS)
        self.assertEqual(sql.count("West-CH-Region-Unmatched-"), 1_019)
        self.assertIn("(9, 'West-CH-Region-Unmatched-0000009')", sql)
        self.assertIn("(1027, 'West-CH-Region-Unmatched-0001027')", sql)
        self.assertLessEqual(estimate_canonical_source_bytes(EXTRA_CUSTOMERS), 65_536)

    def test_pair_order_is_counterbalanced_within_each_cell(self):
        for cohort in ("small", "large"):
            for demand in (1, 8):
                orders = [paired_order(cohort, demand, repeat, 0) for repeat in (1, 2, 3)]
                self.assertEqual(orders[0], orders[2])
                self.assertNotEqual(orders[0], orders[1])
                self.assertIn(sum(order[0] == "A" for order in orders), (1, 2))

    def test_pilot_gate_stops_on_an_incomplete_arm(self):
        with self.assertRaisesRegex(AssertionError, "pilot pair is incomplete"):
            verify_pilot([{"status": "incomplete"}])

    @staticmethod
    def complete_pilot():
        indexes = [
            {"schema": "public", "table": "customers", "name": "customers_pkey",
             "definition": "CREATE UNIQUE INDEX customers_pkey"},
            {"schema": "public", "table": "orders", "name": "orders_pkey",
             "definition": "CREATE UNIQUE INDEX orders_pkey"},
        ]
        plans = [[f"Seq Scan on table {index}"] for index in range(5)]
        worker = {"pid": 123, "cpu_time": "00:00:01", "rss_kib": 2048}
        def arm(name):
            snapshot = {"indexes": [dict(index) for index in indexes],
                        "plans": [list(plan) for plan in plans]}
            cadence = Ms151ComparisonTests.cadence_arm(name)
            cadence["transactions"] = [dict(item, offer_original_grid_offset_ns=0)
                                        for item in cadence["transactions"]]
            result = {**cadence, "correct_transactions": 4, "completed_reads": 5,
                      "logical_changes": 5, "slot_count": 0, "cleanup_seconds": 0.1,
                      "process_samples": {"ready": {"worker": worker,
                                                      "postgres_processes": [{"pid": 456}]}},
                      "silo": None}
            result["setup_postgres" if name == "A" else "postgres_start"] = snapshot
            if name == "B":
                result["silo"] = {"wire_totals": {"requests": 1, "request_bytes": 10,
                                                   "response_bytes": 10},
                                  "after_drain_and_slot_drop": {"transport_failure_total": 0}}
                result["process_samples"]["ready"]["silo_cgroup"] = "cpu 1"
                result["process_samples"]["after_drain"] = {
                    "worker": None, "postgres_processes": [{"pid": 456}], "silo_cgroup": "cpu 2"}
            return {"status": "complete", "result": result}
        return [arm("A"), arm("B")]

    def test_pilot_gate_rejects_lateness_before_expansion(self):
        pilot = self.complete_pilot()
        item = pilot[0]["result"]["transactions"][2]
        item["offer_actual_ns"] += 101
        with self.assertRaisesRegex(AssertionError, "maximum lateness"):
            verify_pilot(pilot, TEST_BOUNDS)

    def test_every_confirmatory_pair_requires_original_grid_alignment(self):
        arms = [item["result"] for item in self.complete_pilot()]
        self.assertTrue(verify_original_grid(arms)["passed"])
        arms[1]["transactions"][0]["offer_original_grid_offset_ns"] = -1
        with self.assertRaisesRegex(AssertionError, "fixed-cadence comparison is inconclusive"):
            verify_original_grid(arms)

    def test_pilot_gate_requires_stable_worker_identity_and_matching_setup_plans(self):
        pilot = self.complete_pilot()
        self.assertTrue(verify_pilot(pilot, TEST_BOUNDS)["passed"])

        missing_worker = self.complete_pilot()
        del missing_worker[0]["result"]["process_samples"]["ready"]["worker"]
        with self.assertRaisesRegex(AssertionError, "worker process attribution"):
            verify_pilot(missing_worker, TEST_BOUNDS)

        changed_worker = self.complete_pilot()
        changed_worker[0]["result"]["process_samples"]["later"] = {
            "worker": {"pid": 124, "cpu_time": "00:00:01", "rss_kib": 2048},
            "postgres_processes": [{"pid": 456}]}
        with self.assertRaisesRegex(AssertionError, "worker process identity changed"):
            verify_pilot(changed_worker, TEST_BOUNDS)

        changed_plan = self.complete_pilot()
        changed_plan[1]["result"]["postgres_start"]["plans"][0] = ["Unexpected plan"]
        with self.assertRaisesRegex(AssertionError, "query plans differ"):
            verify_pilot(changed_plan, TEST_BOUNDS)

        changed_indexes = self.complete_pilot()
        changed_indexes[1]["result"]["postgres_start"]["indexes"] = []
        with self.assertRaisesRegex(AssertionError, "index identities"):
            verify_pilot(changed_indexes, TEST_BOUNDS)

    def test_native_arm_rechecks_the_reviewed_cli_digest_before_fixture(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"reviewed cli")
            expected_sha256 = hashlib.sha256(binary.read_bytes()).hexdigest()
            binary.write_bytes(b"replaced cli")
            with patch("native_ms151_compare.fixture") as fixture:
                with self.assertRaisesRegex(AssertionError, "CLI binary differs from reviewed build record"):
                    native_arm("pilot-small-1-B", "small", 1, binary, expected_sha256)
                fixture.assert_not_called()

    def test_missing_binary_is_retained_as_a_preflight_failure(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "missing-rockstream"
            output = Path(scratch) / "pilot"
            with patch("native_ms151_compare.self_check", return_value={}), \
                 patch("native_ms151_compare.CADENCE_BOUNDS", APPROVED_BOUNDS), \
                 patch("native_ms151_compare.replacement.source_pin", return_value=("b" * 40, "c" * 64)), \
                 patch("native_ms151_compare.subprocess.run", return_value=type("Result", (), {"stdout": ""})()), \
                 patch("native_ms151_compare.signal.signal"):
                self.assertEqual(main([str(binary), "--pilot-only", "--output", str(output),
                                       "--expected-cli-sha256", "a" * 64]), 1)
            campaign = json.loads((output / "campaign.json").read_text())
            self.assertEqual(campaign["status"], "preflight_failed")
            self.assertIn("missing-rockstream", campaign["preflight_error"]["error"])

    def test_main_fails_closed_before_host_preflight_when_bounds_are_unapproved(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "unused-rockstream"
            output = Path(scratch) / "pilot"
            with patch("native_ms151_compare.CADENCE_BOUNDS", None), \
                 patch("native_ms151_compare.campaign_manifest") as manifest, \
                 patch("native_ms151_compare.signal.signal"):
                self.assertEqual(main([str(binary), "--pilot-only", "--output", str(output)]), 1)
            manifest.assert_not_called()
            campaign = json.loads((output / "campaign.json").read_text())
            self.assertEqual(campaign["status"], "preflight_failed")
            self.assertFalse(campaign["prospective_cadence"]["bounds_approved"])

    @staticmethod
    def phase_manifest(binary, controls, output, pilot_only, expected=None):
        return {"cli": {"sha256": hashlib.sha256(binary.read_bytes()).hexdigest()},
                "execution_scope": "one gated small A/B pilot pair only" if pilot_only else "three confirmation pairs only",
                "fixture_custody": {"output_directory": str(output)},
                "source_revision": "a" * 40, "confirmation_order": ms.confirmation_order(),
                "host": {"load_average": [1], "private_tmp_free_bytes": 123},
                "supervisor_process_identity": {"start_time": [1, 2]}}

    def complete_arm(self, name, cohort, demand, *_args):
        result = self.complete_pilot()[int(name.endswith("B"))]["result"]
        return dict(result, arm_id=name, cohort=cohort, read_demand=demand)

    def test_pilot_only_success_records_exactly_one_gated_pair(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"cli")
            output = Path(scratch) / "pilot"
            with patch("native_ms151_compare.self_check", return_value={}), \
                 patch("native_ms151_compare.CADENCE_BOUNDS", APPROVED_BOUNDS), \
                 patch("native_ms151_compare.campaign_manifest", side_effect=self.phase_manifest), \
                 patch("native_ms151_compare.verify_pilot", return_value={"passed": True}), \
                 patch("native_ms151_compare.direct_arm", side_effect=self.complete_arm) as direct, \
                 patch("native_ms151_compare.native_arm", side_effect=self.complete_arm) as native, \
                 patch("native_ms151_compare.signal.signal"):
                self.assertEqual(main([str(binary), "--pilot-only", "--output", str(output)]), 0)
            direct.assert_called_once()
            native.assert_called_once()
            self.assertEqual(direct.call_args.args[1:3], ("small", 1))
            self.assertEqual(native.call_args.args[1:3], ("small", 1))
            campaign = json.loads((output / "campaign.json").read_text())
            self.assertEqual(campaign["status"], "pilot_only_passed")
            self.assertEqual([item["id"] for item in campaign["pilot"]],
                             ["pilot-small-1-A", "pilot-small-1-B"])
            self.assertEqual(campaign["pairs"], [])
            self.assertEqual(campaign["fairness_controls"], [])
            self.assertEqual(sorted(path.name for path in output.glob("*.jsonl")),
                             ["pilot-small-1-A.jsonl", "pilot-small-1-B.jsonl"])

    def test_pilot_only_failure_stops_and_preserves_cleanup_error(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"cli")
            output = Path(scratch) / "pilot"
            with patch("native_ms151_compare.self_check", return_value={}), \
                 patch("native_ms151_compare.CADENCE_BOUNDS", APPROVED_BOUNDS), \
                 patch("native_ms151_compare.campaign_manifest", side_effect=self.phase_manifest), \
                 patch("native_ms151_compare.direct_arm", side_effect=RuntimeError("cleanup failed")) as direct, \
                 patch("native_ms151_compare.native_arm") as native, \
                 patch("native_ms151_compare.verify_pilot") as gate, \
                 patch("native_ms151_compare.signal.signal"):
                self.assertEqual(main([str(binary), "--pilot-only", "--output", str(output)]), 1)
            direct.assert_called_once()
            native.assert_not_called()
            gate.assert_not_called()
            campaign = json.loads((output / "campaign.json").read_text())
            self.assertEqual(campaign["status"], "pilot_failed")
            self.assertEqual(len(campaign["pilot"]), 1)
            raw = (output / campaign["pilot"][0]["raw_file"]).read_text()
            self.assertIn("cleanup failed", raw)

    def test_pilot_only_gate_failure_does_not_expand(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"cli")
            output = Path(scratch) / "pilot"
            with patch("native_ms151_compare.self_check", return_value={}), \
                 patch("native_ms151_compare.CADENCE_BOUNDS", APPROVED_BOUNDS), \
                 patch("native_ms151_compare.campaign_manifest", side_effect=self.phase_manifest), \
                 patch("native_ms151_compare.direct_arm", side_effect=self.complete_arm), \
                 patch("native_ms151_compare.native_arm", side_effect=self.complete_arm), \
                 patch("native_ms151_compare.verify_pilot", side_effect=AssertionError("deadline failed")), \
                 patch("native_ms151_compare.signal.signal"):
                self.assertEqual(main([str(binary), "--pilot-only", "--output", str(output)]), 1)
            campaign = json.loads((output / "campaign.json").read_text())
            self.assertEqual(campaign["status"], "pilot_measurement_failed")
            self.assertFalse(campaign["pilot_gate"]["passed"])
            self.assertEqual(campaign["pairs"], [])
            self.assertEqual(campaign["fairness_controls"], [])
            self.assertEqual(len(list(output.glob("pilot-*.jsonl"))), 2)

    def test_pilot_only_preflight_failure_is_retained_before_any_arm(self):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"cli")
            output = Path(scratch) / "pilot"
            with patch("native_ms151_compare.self_check", return_value={}), \
                 patch("native_ms151_compare.CADENCE_BOUNDS", APPROVED_BOUNDS), \
                 patch("native_ms151_compare.campaign_manifest", side_effect=RuntimeError("identity mismatch")), \
                 patch("native_ms151_compare.direct_arm") as direct, \
                 patch("native_ms151_compare.native_arm") as native, \
                 patch("native_ms151_compare.signal.signal"):
                self.assertEqual(main([str(binary), "--pilot-only", "--output", str(output)]), 1)
            direct.assert_not_called()
            native.assert_not_called()
            campaign = json.loads((output / "campaign.json").read_text())
            self.assertEqual(campaign["status"], "preflight_failed")
            self.assertEqual(campaign["preflight_error"]["error"], "identity mismatch")
            self.assertFalse((output / "manifest.json").exists())

    def test_campaign_manifest_records_and_rejects_identity_inputs(self):
        from contextlib import nullcontext
        import native_ms151_diagnostic as diagnostic
        from native_ms151_compare import DEFAULT_DAEMON

        with tempfile.TemporaryDirectory() as scratch:
            root = (Path(scratch) / "repo").resolve()
            binary = root / "target" / "debug" / "rockstream"
            binary.parent.mkdir(parents=True)
            binary.write_bytes(b"reviewed cli")
            binary.chmod(0o700)
            lock_contents = frozen_lock()
            (root / "Cargo.lock").write_text(lock_contents)
            (root / "rust-toolchain.toml").write_text("toolchain")
            output = Path(scratch) / "pilot"
            output.mkdir(mode=0o700)
            output.chmod(0o700)
            pg = {name: {"path": "/p/" + name, "version": "PostgreSQL 18.7", "sha256": "a" * 64}
                  for name in ("psql", "initdb", "pg_ctl", "postgres")}
            def command(args, **_kwargs):
                if args[:2] == ["git", "status"]:
                    return type("Result", (), {"stdout": ""})()
                if args == ["rustup", "--version"]:
                    return type("Result", (), {"stdout": "rustup 1.28.2\n"})()
                if args[0:4] == ["rustup", "run", "1.100.1", "rustc"]:
                    return type("Result", (), {"stdout": "rustc 1.100.1\nrelease: 1.100.1\n"})()
                return type("Result", (), {"stdout": "cargo 1.100.1 (abc 2026-01-01)\n"})()

            with patch("native_ms151_compare.ROOT", root), \
                 patch("native_ms151_compare.CADENCE_BOUNDS", APPROVED_BOUNDS), \
                 patch("native_ms151_compare.replacement.source_pin", return_value=("b" * 40, "c" * 64)), \
                 patch("native_ms151_compare.subprocess.run", side_effect=command), \
                 patch("native_ms151_compare.local_endpoint", return_value=nullcontext()), \
                 patch("native_ms151_compare.docker", return_value=DEFAULT_DAEMON), \
                 patch("native_ms151_compare.shutil.disk_usage",
                       return_value=type("DiskUsage", (), {"free": 1 << 30})()), \
                 patch("native_ms151_compare.platform.platform", return_value="Darwin"), \
                 patch("native_ms151_compare.platform.machine", return_value="arm64"), \
                 patch.object(diagnostic, "postgres_identities", return_value=pg), \
                 patch.object(diagnostic, "process_identity", return_value=(Path("/python"), (1, 2))):
                expected_sha256 = hashlib.sha256(b"reviewed cli").hexdigest()
                manifest = campaign_manifest(binary, {}, output, True, expected_sha256)
                self.assertEqual(json.loads(json.dumps(manifest))["supervisor_process_identity"]["path"],
                                 "/python")
                self.assertEqual(manifest["execution_scope"], "one gated small A/B pilot pair only")
                self.assertEqual(manifest["read_demands"], [1])
                self.assertEqual(manifest["confirmation_order"], [list(order) for order in ("AB", "BA", "AB")])
                self.assertEqual(manifest["primary_pairs"], 3)
                self.assertEqual(manifest["fairness_control"]["runs"], 0)
                self.assertEqual(manifest["postgres"]["executables"], pg)
                with self.assertRaisesRegex(AssertionError, "reviewed CLI"):
                    campaign_manifest(binary, {}, output, False)
                self.assertEqual(manifest["cli"]["reviewed_sha256"], expected_sha256)
                self.assertEqual(manifest["cli"]["build_provenance"]["cargo_lock_sha256"],
                                 hashlib.sha256(lock_contents.encode()).hexdigest())
                self.assertEqual(manifest["cache"]["os_cache_state"], "unknown")
                with self.assertRaisesRegex(AssertionError, "reviewed build record"):
                    campaign_manifest(binary, {}, output, True, "d" * 64)
                with patch("native_ms151_compare.subprocess.run", side_effect=lambda args, **kwargs:
                           type("Result", (), {"stdout": "rustc 1.99.0\nrelease: 1.99.0\n"})()
                           if args[0:4] == ["rustup", "run", "1.100.1", "rustc"] else command(args, **kwargs)):
                    with self.assertRaisesRegex(AssertionError, "pinned Rust 1.100.1"):
                        campaign_manifest(binary, {}, output, True, expected_sha256)

    def test_setup_snapshot_records_actual_indexes_without_adding_later_probes(self):
        from native_ms151_compare import RESULTS

        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "pg" / "pg_wal").mkdir(parents=True)
            names = ("autovacuum", "listen_addresses", "log_temp_files", "max_connections",
                     "max_parallel_workers", "max_replication_slots", "max_wal_senders", "max_wal_size",
                     "max_worker_processes", "max_slot_wal_keep_size", "port", "shared_buffers",
                     "temp_file_limit", "unix_socket_directories", "unix_socket_permissions", "wal_level",
                     "wal_sender_timeout")
            settings = {name: "value" for name in names}
            settings["unix_socket_directories"] = "<fixture-root>"
            settings_digest = hashlib.sha256(json.dumps(settings, sort_keys=True,
                                                         separators=(",", ":")).encode()).hexdigest()
            indexes = [{"schema": "public", "table": "orders", "name": "orders_customer_idx",
                        "definition": "CREATE INDEX orders_customer_idx ON public.orders USING btree (customer_id)"}]

            def sql(statement):
                if statement.startswith("SHOW "):
                    name = statement.removeprefix("SHOW ")
                    return str(root) if name == "unix_socket_directories" else "180007" if name == "server_version_num" else "value"
                if "FROM pg_indexes" in statement:
                    return json.dumps(indexes)
                if statement.startswith("EXPLAIN "):
                    return "Index Scan"
                if "pg_stat_wal" in statement or "pg_stat_database" in statement:
                    return "{}"
                if "pg_stat_io" in statement:
                    return "[]"
                if "pg_database_size" in statement:
                    return "7"
                raise AssertionError(statement)

            with patch("native_ms151_compare.PG_SETTINGS", settings_digest):
                setup = pg_snapshot(sql, root, include_plans=True)
                later = pg_snapshot(sql, root)
            self.assertEqual(setup["indexes"], indexes)
            self.assertEqual(setup["server_version_num"], "180007")
            self.assertEqual(len(setup["plans"]), len(RESULTS))
            self.assertIsNone(later["indexes"])
            self.assertIsNone(later["plans"])

    def test_no_implicit_campaign_or_mixed_phases(self):
        for flags in ([], ["--pilot-only", "--confirm-pilot-sha256", "f" * 64]):
            with patch.object(ms, "campaign_manifest") as preflight, self.assertRaises(SystemExit):
                main(["unused", "--output", "unused", *flags])
            preflight.assert_not_called()

    @contextmanager
    def passed_pilot(self):
        with tempfile.TemporaryDirectory() as scratch, redirect_stdout(io.StringIO()), \
             patch.object(ms, "campaign_manifest", side_effect=self.phase_manifest), \
             patch.object(ms, "signal"), patch.object(ms, "fairness_control") as fairness:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"cli")
            root = Path(scratch) / "pilot"
            args = [str(binary), "--output", str(root), "--expected-cli-sha256",
                    hashlib.sha256(binary.read_bytes()).hexdigest()]
            with patch.object(ms, "direct_arm", side_effect=self.complete_arm), \
                 patch.object(ms, "native_arm", side_effect=self.complete_arm):
                self.assertEqual(main([*args, "--pilot-only"]), 0)
            digest = hashlib.sha256((root / "campaign.json").read_bytes()).hexdigest()
            yield root, [*args, "--confirm-pilot-sha256", digest]
            fairness.assert_not_called()

    def test_confirmation_is_six_fresh_arms_in_frozen_order_once(self):
        calls = []

        def complete(name, cohort, demand, *args):
            calls.append((name, cohort, demand))
            return self.complete_arm(name, cohort, demand, *args)

        with self.passed_pilot() as (root, args), patch.object(ms, "native_arm", side_effect=complete), \
             patch.object(ms, "direct_arm", side_effect=complete):
            self.assertEqual(main(args), 0)
            with self.assertRaises(FileExistsError):
                main(args)
            self.assertEqual(calls, [(f"small-1read-rep{i}-{arm}", "small", 1)
                                     for i, order in enumerate(("AB", "BA", "AB"), 1) for arm in order])
            record = json.loads((root / "confirmation/campaign.json").read_text())
            self.assertEqual(record["status"], "complete")
            self.assertTrue(all(pair["pair_gate"]["passed"] for pair in record["pairs"]))
            self.assertEqual(record["pilot_campaign_sha256"], args[-1])
            self.assertIsNone(record["pilot"])
            self.assertEqual(record["fairness_controls"], [])
            self.assertEqual(hashlib.sha256((root / "campaign.json").read_bytes()).hexdigest(), args[-1])

    def test_confirmation_rejects_stale_or_failed_pilot_before_dispatch(self):
        for case in ("digest", "log", "identity", "failed", "gate", "missing"):
            with self.subTest(case=case), self.passed_pilot() as (root, args), \
                 patch.object(ms, "run_attempt") as attempt:
                path = root / "campaign.json"
                old = json.loads(path.read_text())
                if case == "digest":
                    args[-1] = "0" * 64
                elif case == "log":
                    (root / "pilot-small-1-B.jsonl").write_text("changed")
                elif case == "missing":
                    (root / "pilot-small-1-A.jsonl").unlink()
                else:
                    if case == "failed":
                        old["status"] = "pilot_failed"
                    elif case == "identity":
                        old["manifest"]["source_revision"] = "d" * 40
                        (root / "manifest.json").write_text(json.dumps(old["manifest"]))
                    else:
                        old["pilot"][0]["result"]["cleanup_seconds"] = 0
                    path.write_text(json.dumps(old))
                    args[-1] = hashlib.sha256(path.read_bytes()).hexdigest()
                self.assertEqual(main(args), 1)
                attempt.assert_not_called()
                record = json.loads((root / "confirmation/campaign.json").read_text())
                self.assertEqual(record["status"], "preflight_failed")

    def test_confirmation_stops_on_first_failed_arm_or_pair(self):
        for case in ("incomplete", "slot", "cadence", "plan"):
            def bad(name, *args):
                result = self.complete_arm(name, *args)
                if case == "incomplete":
                    raise RuntimeError("drain failed")
                if case == "slot":
                    result["slot_count"] = 1
                elif case == "cadence":
                    result.update(self.cadence_arm("A", (50_000_001, 0, 0, 0)))
                else:
                    result["setup_postgres"]["plans"][0] = ["different"]
                return result

            with self.subTest(case=case), self.passed_pilot() as (root, args), \
                 patch.object(ms, "direct_arm", side_effect=bad) as a, \
                 patch.object(ms, "native_arm", side_effect=self.complete_arm) as b:
                self.assertEqual(main(args), 1)
                self.assertEqual((a.call_count, b.call_count), (1, int(case in ("cadence", "plan"))))
                record = json.loads((root / "confirmation/campaign.json").read_text())
                self.assertEqual(len(record["pairs"]), 1)
                self.assertFalse(record["pairs"][0]["pair_gate"]["passed"])
                self.assertEqual(record["status"], "primary_incomplete" if case == "incomplete"
                                 else "primary_inconclusive")

    def test_text_slot_count_and_snapshot_readiness(self):
        self.assertEqual(ms.checked_slot_count(lambda _: "0"), 0)
        for bad in ("1", "", "00", None):
            with self.assertRaises(AssertionError):
                ms.checked_slot_count(lambda _: bad)
        for cut, status in ((20, "valid"), (19, "invalid"), (21, "invalid")):
            record = readiness_response(None, json.dumps({"ready": cut}) + "\n")
            self.assertEqual(ms.snapshot_readiness(10, 20, [record])["state"], status)
        with self.assertRaises(AssertionError):
            ms.snapshot_readiness(21, 20, [])

    def test_producer_spacing_survives_cadence_gate(self):
        arms = [self.cadence_arm(name, (3, 7, 1, 2)) for name in "AB"]
        for arm in arms:
            prior = None
            for item in arm["transactions"]:
                item.update(validate_offer_time(item["step"], arm["seed_commit_ack_ns"],
                                                item["offer_actual_ns"], APPROVED_BOUNDS, prior))
                prior = item["offer_actual_ns"]
        self.assertTrue(verify_cadence(arms, APPROVED_BOUNDS)["passed"])

    def test_native_history_uses_slot_snapshot_and_committed_sqlite(self):
        """Synthetic source and wire, real registration, frame application and display."""
        from contextlib import nullcontext
        clock = SimpleNamespace(ns=1000)
        run = MagicMock()
        run.ms140_credentials = ["synthetic"]
        run.slot_status.return_value = {"confirmed": 20}
        run.sql.return_value = "0"
        run.bucket.active.return_value = 0
        run.bucket.stats.return_value = {
            "operations": {"GET": 2}, "transport_failure_total": 0,
            "wire_operations": {"GET": {"requests": 1, "request_bytes": 5, "response_bytes": 7}},
            "peak_count": 1, "peak_bytes": 1, "live_count": 1, "live_bytes": 1}
        states, frames = [], []
        previous = []
        for step, (region, amounts) in enumerate((
                ("North", [1000]), ("West", [1000, 2000]), ("West", [1000, 1850]),
                ("West", [1850]), ("West", [1850, 500]))):
            cut, xid = 20 + step, step
            images = [{"C": [1, region]}, *({"O": [i, 1, value]} for i, value in enumerate(amounts))]
            rows = {key: {"status": "active", "rows": value} for key, value in HARDCODED_ROWS[step].items()}
            states.append(dict(rows, cut=cut, sequence=step + 1, source="synthetic",
                               lineage={"gap": None, "receipt": [cut, xid, []], "images": images}))
            sales = [region, len(amounts), str(sum(amounts))]
            edits = ([previous + [-1]] if previous else []) + [sales + [1]]
            previous = sales
            for kind, ordinal, tag in (("begin", 0, "A"), ("rows", 1, "B"), ("end", 2, "e")):
                frames.append(dict(kind=kind, ordinal=ordinal, token=tag + str(step) * 64, cut=cut,
                                   sequence=step + 1, xid=xid, binding="synthetic", snapshot=step == 0,
                                   member="sales" if kind == "rows" else None, last=kind == "rows",
                                   rows=edits if kind == "rows" else []))
        run.snapshot.return_value = states[0]
        run.capture.side_effect = states[1:]

        def ask(command=None):
            if command is None:
                run.ms151_response_observer('{"ready":20}\n')
                return {"ready": 20}
            if command == "grant 0 1 1":
                return {"status": "granted", "revision": 1}
            operation = command.split()[5]
            if operation == "register":
                return dict(status="registered", generation=1, token="initial", binding="synthetic")
            if operation == "ack":
                return {"status": "acked"}
            self.assertEqual(operation, "pull")
            return frames.pop(0)

        run.process.return_value = nullcontext((ask, SimpleNamespace(poll=lambda: None)))
        seed = dict(cut=10, xid=9, commit_ack_ns=1000, counts={}, begin_ns=1, cut_resolution_seconds=0)
        changes = [(20 + i, i, 1000 + i * ms.TX_SPACING_NS, 1000 + i * ms.TX_SPACING_NS, 0)
                   for i in range(1, 5)]
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            binary = Path(tmp) / "cli"
            binary.write_bytes(b"cli")
            make_dir = tempfile.mkdtemp
            with patch.object(ms, "fixture", return_value=nullcontext((run, None, None))), \
                 patch.object(ms.replacement, "source_pin", return_value=("rev", "tree")), \
                 patch.object(ms, "seed_and_history", return_value=seed), \
                 patch.object(ms, "source_commit_ack", side_effect=changes), \
                 patch.object(ms, "process_sample", return_value={}), \
                 patch.object(ms, "pg_snapshot", return_value={}), \
                 patch.object(ms.tempfile, "mkdtemp", side_effect=lambda **kw: make_dir(dir=tmp)), \
                 patch.object(ms, "wait_until", side_effect=lambda ns: setattr(clock, "ns", ns)), \
                 patch.object(ms.time, "monotonic_ns", side_effect=lambda: clock.ns), \
                 patch.object(ms.time, "sleep"):
                result = native_arm("B", "small", 1, binary, hashlib.sha256(b"cli").hexdigest())
            self.assertEqual(list(Path(tmp).iterdir()), [binary])
        self.assertEqual((result["seed"]["cut"], result["seed"]["commit_cut"]), (20, 10))
        self.assertEqual(result["completed_reads"], 5)
        self.assertEqual(result["slot_count"], 0)
        self.assertEqual(result["idle_bucket_delta"], {"GET": 0})
        self.assertEqual(frames, [])
        self.assertEqual(run.observe.call_count, 5)
        run.drop.assert_called_once_with(24)
        self.assertTrue(verify_cadence([self.cadence_arm("A"), result], APPROVED_BOUNDS)["passed"])

    def test_delivery_timeout_keeps_elapsed_time(self):
        class Client:
            def frame(self, _value):
                raise AssertionError("current response must not reach the client")

        class Sub:
            token = "before"
            client = Client()

            def pull(self, _ask, _token):
                return {"status": "current"}

        output = io.StringIO()
        with redirect_stdout(output), self.assertRaisesRegex(TimeoutError, "elapsed_ns="):
            unit_without_oracle(Sub(), None, 2, 14, 7, deadline_ns=time.monotonic_ns() - 1)
        self.assertIn('"event": "delivery_timeout"', output.getvalue())

    def test_source_ack_markers_are_strict(self):
        self.assertEqual(marker_value("__MS151_START__ 0/1A", "START"), "0/1A")
        self.assertEqual(marker_value("__MS151_ACK__", "ACK"), "")
        with self.assertRaisesRegex(RuntimeError, "expected __MS151_ACK__"):
            marker_value("unexpected", "ACK")

    def test_native_unit_rejects_wrong_cut_before_display(self):
        class Client:
            def frame(self, value):
                return value["token"] if value["kind"] == "end" else None

        class Sub:
            token = "before"
            client = Client()

            def __init__(self, cut, pending=0):
                self.frames = ([{"status": "current"}] * pending) + [
                    {"kind": "rows", "sequence": 2, "cut": cut, "xid": 7,
                     "snapshot": False, "ordinal": 1, "member": "sales", "token": "row"},
                    {"kind": "end", "sequence": 2, "cut": cut, "xid": 7,
                     "snapshot": False, "token": "complete"},
                ]

            def pull(self, _ask, _token):
                return self.frames.pop(0)

        sub = Sub(14)
        self.assertEqual(unit_without_oracle(sub, None, 2, 14, 7), "complete")
        sub = Sub(14, pending=2)
        with redirect_stdout(io.StringIO()):
            self.assertEqual(unit_without_oracle(sub, None, 2, 14, 7), "complete")
        self.assertEqual(sub.frames, [])
        with self.assertRaisesRegex(AssertionError, "wrong-cut"):
            unit_without_oracle(Sub(13), None, 2, 14, 7)

    def test_row_mismatch_is_not_accepted(self):
        with self.assertRaisesRegex(AssertionError, "complete result differs"):
            assert_rows({"sales": [["North", 1, "1001"]]},
                        {"sales": [["North", 1, "1000"]]}, "wrong cents")

    def test_direct_display_checks_the_bag_it_actually_fetched(self):
        class Client:
            last_bag = {("West", 2, "3000"): 1}

        verify_direct_display(Client(), 1)
        Client.last_bag = {("West", 2, "3001"): 1}
        with self.assertRaisesRegex(AssertionError, "direct display cut 1"):
            verify_direct_display(Client(), 1)

    def test_direct_client_retains_duplicate_rows(self):
        client = DirectClient.__new__(DirectClient)
        client.position = (1, 7)
        client.trace = None
        with patch.object(client, "_query", return_value=["North\x1f1\x1f10.00"] * 2):
            self.assertEqual(client.bag("sales"), {("North", 1, "1000"): 2})
        with self.assertRaisesRegex(AssertionError, "complete result differs"):
            verify_direct_display(client, 0)

    def test_client_constructor_closes_process_when_readiness_fails(self):
        class Process:
            def __init__(self):
                self.stdin = io.StringIO()
                self.stderr = io.StringIO()
                self.returncode = 0
                self.waited = False

            def poll(self):
                return self.returncode if self.waited else None

            def wait(self, timeout):
                self.waited = True
                return self.returncode

        process = Process()
        with patch("native_ms151_compare.subprocess.Popen", return_value=process), \
             patch.object(DirectClient, "_query", side_effect=RuntimeError("readiness failed")):
            with self.assertRaisesRegex(RuntimeError, "readiness failed"):
                DirectClient(Path("/private/tmp"))
        self.assertTrue(process.waited)
        self.assertIn("\\q", process.stdin.getvalue())

    def test_app_directory_is_removed_on_partial_setup_or_close_failure(self):
        class FailedSubscription:
            def close(self):
                raise RuntimeError("close failed")

        with tempfile.TemporaryDirectory() as scratch:
            app_dir = Path(scratch) / "app"
            app_dir.mkdir()
            (app_dir / "partial.sqlite3").write_text("partial")
            close_app_resources(None, app_dir)
            self.assertFalse(app_dir.exists())

            app_dir.mkdir()
            (app_dir / "partial.sqlite3").write_text("partial")
            with self.assertRaisesRegex(RuntimeError, "close failed"):
                close_app_resources(FailedSubscription(), app_dir)
            self.assertFalse(app_dir.exists())


class Ms151OfflineDiagnosticTests(unittest.TestCase):
    def setUp(self):
        original_mkdtemp = tempfile.mkdtemp
        def portable_mkdtemp(*args, **kwargs):
            if kwargs.get("dir") == "/private/tmp":
                kwargs["dir"] = None
            return original_mkdtemp(*args, **kwargs)
        patcher = patch.object(tempfile, "mkdtemp", side_effect=portable_mkdtemp)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_manifest_requires_exact_identities_and_unknown_cache(self):
        import hashlib
        import native_ms151_diagnostic as diagnostic

        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            binary = root / "rockstream"
            binary.write_bytes(b"cli")
            binary.chmod(0o700)
            (root / "Cargo.lock").write_text(frozen_lock(), encoding="utf-8")
            (root / "rust-toolchain.toml").write_text("toolchain", encoding="utf-8")
            sha = hashlib.sha256(b"cli").hexdigest()
            identity = {name: {"path": "/p/" + name, "version": "18.7", "sha256": "a" * 64}
                        for name in ("psql", "initdb", "pg_ctl", "postgres")}
            with patch.object(diagnostic.ms, "ROOT", root), \
                 patch.object(diagnostic.ms.replacement, "source_pin", return_value=("b" * 40, "c" * 64)), \
                 patch.object(diagnostic, "postgres_identities", return_value=identity):
                manifest = diagnostic.manifest(binary, "b" * 40, "c" * 64, sha)
                self.assertEqual(manifest["cache"]["os_cache_state"], "unknown")
                for revision, tree, cli in (("", "c" * 64, sha), ("b" * 40, "", sha),
                                            ("b" * 40, "c" * 64, "0" * 64)):
                    with self.assertRaises(AssertionError):
                        diagnostic.manifest(binary, revision, tree, cli)

    def test_postgres_executable_identities_reject_missing_and_wrong_versions(self):
        from types import SimpleNamespace
        import native_ms151_diagnostic as diagnostic
        with tempfile.TemporaryDirectory() as scratch:
            paths = {}
            for name in ("psql", "initdb", "pg_ctl", "postgres"):
                executable = Path(scratch) / name
                executable.write_bytes(name.encode())
                executable.chmod(0o700)
                paths[name] = str(executable)
            with patch.object(diagnostic.shutil, "which", side_effect=lambda name: paths.get(name)), \
                 patch.object(diagnostic.subprocess, "run", return_value=SimpleNamespace(stdout="PostgreSQL 18.7\n")):
                actual = diagnostic.postgres_identities()
                self.assertEqual(set(actual), set(paths))
                self.assertTrue(all(len(item["sha256"]) == 64 for item in actual.values()))
            with patch.object(diagnostic.shutil, "which", return_value=None):
                with self.assertRaisesRegex(AssertionError, "missing PostgreSQL executable"):
                    diagnostic.postgres_identities()
            with patch.object(diagnostic.shutil, "which", side_effect=lambda name: paths.get(name)), \
                 patch.object(diagnostic.subprocess, "run", return_value=SimpleNamespace(stdout="PostgreSQL 18.6\n")):
                with self.assertRaisesRegex(AssertionError, "18.7 required"):
                    diagnostic.postgres_identities()

    def test_preflight_failure_cannot_create_fixture(self):
        from contextlib import nullcontext
        import native_ms151_diagnostic as diagnostic

        with tempfile.TemporaryDirectory() as scratch, \
             patch.object(diagnostic, "manifest", return_value={}), \
             patch.object(diagnostic.ms, "lock_fixture", return_value=nullcontext()), \
             patch.object(diagnostic.ms, "local_endpoint", return_value=nullcontext()), \
             patch.object(diagnostic, "preflight", side_effect=RuntimeError("preflight refused")), \
             patch.object(diagnostic.ms.BASE, "postgres") as postgres, \
             redirect_stdout(io.StringIO()) as output:
            with self.assertRaisesRegex(RuntimeError, "preflight refused"):
                diagnostic.diagnostic(Path("unused"), "", "", "", Path(scratch))
        postgres.assert_not_called()
        self.assertIn('"event": "first_failure"', output.getvalue())

    def test_preflight_rejects_unsupported_process_identity_before_fixture(self):
        import hashlib
        import native_ms151_diagnostic as diagnostic

        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "rockstream"
            binary.write_bytes(b"cli")
            identity = {"postgres": {"path": "/postgres", "sha256": "a" * 64}}
            expected = {"postgres_executables": identity, "cli_path": str(binary),
                        "cli_sha256": hashlib.sha256(b"cli").hexdigest(),
                        "source_revision": "b" * 40, "source_tree_sha256": "c" * 64}
            with patch.object(diagnostic, "postgres_identities", return_value=identity), \
                 patch.object(diagnostic.ms.replacement, "source_pin", return_value=("b" * 40, "c" * 64)), \
                 patch.object(diagnostic, "process_identity",
                              side_effect=RuntimeError("Darwin proc_pidpath unavailable")), \
                 patch.object(diagnostic.subprocess, "run") as process_list, \
                 patch.object(diagnostic.ms, "ids") as fixture_ids:
                with self.assertRaisesRegex(RuntimeError, "proc_pidpath unavailable"):
                    diagnostic.preflight(expected)
            process_list.assert_not_called()
            fixture_ids.assert_not_called()

    def test_process_identity_rejects_malformed_darwin_record(self):
        import ctypes
        from unittest.mock import Mock
        import native_ms151_diagnostic as diagnostic

        record = [12346, 1700000000, 42]
        def process_info(pid, flavor, extra, buffer, size):
            info = ctypes.cast(buffer, ctypes.POINTER(diagnostic.ProcessBsdInfo)).contents
            info.pbi_pid, info.pbi_start_tvsec, info.pbi_start_tvusec = record
            return size
        def process_path(*args):
            self.fail("malformed process record must fail before path lookup")
        libproc = Mock()
        libproc.proc_pidinfo.side_effect = process_info
        libproc.proc_pidpath.side_effect = process_path
        with patch.object(diagnostic.sys, "platform", "darwin"), \
             patch.object(diagnostic.ctypes, "CDLL", return_value=libproc):
            for malformed_record in ((12346, 1700000000, 42), (12345, 0, 0),
                                     (12345, 1700000000, 1_000_000)):
                record[:] = malformed_record
                with self.assertRaisesRegex(AssertionError, "malformed or ambiguous"):
                    diagnostic.process_identity(12345)

    def test_server_identity_uses_owned_pid_actual_path_and_hash(self):
        import hashlib
        import json
        import os
        import native_ms151_diagnostic as diagnostic

        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            data = root / "pg"
            data.mkdir()
            executable = root / "postgres"
            executable.write_bytes(b"known PostgreSQL executable bytes")
            executable.chmod(0o700)
            other = root / "other"
            other.write_bytes(b"other executable")
            other.chmod(0o700)
            pid_file = data / "postmaster.pid"
            pid_file.write_text(f"12345\n{data}\n")
            path = executable.resolve()
            expected = {"path": str(path), "sha256": hashlib.sha256(executable.read_bytes()).hexdigest()}
            sql = lambda statement: str(data)

            with patch.object(diagnostic, "process_identity", return_value=(path, (1700000000, 42))), \
                 redirect_stdout(io.StringIO()) as output:
                diagnostic.verify_server_executable(root, expected, sql)
            event = json.loads(output.getvalue())
            self.assertEqual(event["path"], str(path))
            self.assertEqual(event["sha256"], expected["sha256"])
            self.assertEqual(event["process_start"], [1700000000, 42])

            with patch.object(diagnostic, "process_identity", return_value=(path, (1700000000, 42))) as process_path:
                with self.assertRaisesRegex(AssertionError, "live SQL server"):
                    diagnostic.verify_server_executable(root, expected, lambda statement: str(root))
            process_path.assert_called_once_with(12345)

            with patch.object(diagnostic, "process_identity", return_value=(other.resolve(), (1700000000, 42))):
                with self.assertRaisesRegex(AssertionError, "identity mismatch"):
                    diagnostic.verify_server_executable(root, expected, sql)
            with patch.object(diagnostic, "process_identity", return_value=(path, (1700000000, 42))):
                with self.assertRaisesRegex(AssertionError, "identity mismatch"):
                    diagnostic.verify_server_executable(root, {**expected, "sha256": "0" * 64}, sql)
            with patch.object(diagnostic, "process_identity", side_effect=PermissionError("denied")):
                with self.assertRaisesRegex(PermissionError, "denied"):
                    diagnostic.verify_server_executable(root, expected, sql)
            with patch.object(diagnostic, "process_identity", side_effect=ProcessLookupError("gone")):
                with self.assertRaisesRegex(ProcessLookupError, "gone"):
                    diagnostic.verify_server_executable(root, expected, sql)
            with patch.object(diagnostic, "process_identity", side_effect=[(path, (1700000000, 42)),
                                                                            (path, (1700000001, 7))]) as identity:
                def hash_after_first_sample(executable):
                    self.assertEqual(identity.call_count, 1)
                    return expected["sha256"]
                with patch.object(diagnostic, "digest", side_effect=hash_after_first_sample) as hashed:
                    def verify_sql(statement):
                        self.assertEqual(statement, "SHOW data_directory")
                        self.assertEqual(identity.call_count, 1)
                        return sql(statement)
                    with self.assertRaisesRegex(AssertionError, "changed during verification"):
                        diagnostic.verify_server_executable(root, expected, verify_sql)
                hashed.assert_called_once_with(path)
                self.assertEqual(identity.call_count, 2)
            for malformed in ({}, {"path": "postgres", "sha256": "a" * 64},
                              {"path": str(path), "sha256": "bad"}):
                with self.assertRaises(AssertionError):
                    diagnostic.verify_server_executable(root, malformed, sql)

            pid_file.write_text("not-a-pid\n")
            with self.assertRaisesRegex(AssertionError, "PID file is missing or malformed"):
                diagnostic.verify_server_executable(root, expected, sql)
            pid_file.write_text(f"12345\n{root}\n")
            with self.assertRaisesRegex(AssertionError, "different data directory"):
                diagnostic.verify_server_executable(root, expected, sql)
            pid_file.write_text(f"12345\n{data}\n")
            with patch.object(diagnostic.os, "geteuid", return_value=os.geteuid() + 1), \
                 patch.object(diagnostic, "process_identity") as process_path:
                with self.assertRaisesRegex(AssertionError, "PID ownership is uncertain"):
                    diagnostic.verify_server_executable(root, expected, sql)
            process_path.assert_not_called()
            pid_file.unlink()
            with self.assertRaisesRegex(RuntimeError, "PID ownership is unavailable"):
                diagnostic.verify_server_executable(root, expected, sql)

    def test_fresh_output_is_never_overwritten(self):
        import native_ms151_diagnostic as diagnostic
        with tempfile.TemporaryDirectory() as scratch:
            output = Path(scratch) / "evidence"
            output.mkdir()
            (output / "existing").write_text("preserve")
            with self.assertRaises(FileExistsError):
                diagnostic.main(["unused", "--output", str(output), "--source-revision", "x",
                                 "--source-tree-sha256", "x", "--binary-sha256", "x"])
            self.assertEqual((output / "existing").read_text(), "preserve")

    def test_trace_records_partial_failure_and_deadline_overrun(self):
        import json
        import native_ms151_diagnostic as diagnostic
        trace = diagnostic.Trace()
        output = io.StringIO()
        with patch.object(diagnostic.time, "monotonic_ns", side_effect=iter(range(10, 60))), \
             patch.object(diagnostic.signal, "setitimer"), redirect_stdout(output):
            trace.mark("seed_ack", 1)
            with self.assertRaisesRegex(ValueError, "failed"):
                with trace.phase("query"):
                    raise ValueError("failed")
            trace.failure(ValueError("failed"))
        events = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([event.get("phase") for event in events[:3]],
                         ["seed_ack", "query_start", "query_end"])
        self.assertGreater(events[-1]["ack_to_failure_ns"], 0)
        self.assertEqual(events[-1]["overrun_at_failure_ns"], 0)
        second = diagnostic.Trace()
        second.marks["seed_ack"] = 1
        with patch.object(diagnostic.time, "monotonic_ns", return_value=3_000_000_001), \
             redirect_stdout(output):
            second.failure(TimeoutError("deadline"))
        self.assertIn('"overrun_at_failure_ns": 1000000000', output.getvalue())

    def test_temporary_directory_phase_times_mkdtemp_and_cleans_after_trace_error(self):
        import shutil
        import native_ms151_diagnostic as diagnostic

        with tempfile.TemporaryDirectory() as scratch:
            trace = diagnostic.Trace()
            clock = [100]
            created = []
            def create_directory(*, dir, prefix):
                self.assertEqual(dir, "/private/tmp")
                self.assertTrue(prefix.startswith("ms151-pg-"))
                self.assertIn("temporary_directory_start", trace.marks)
                self.assertNotIn("temporary_directory_end", trace.marks)
                clock[0] += 37
                path = Path(scratch) / "created"
                path.mkdir()
                created.append(path)
                return str(path)

            with patch.object(diagnostic.time, "monotonic_ns", side_effect=lambda: clock[0]), \
                 patch.object(diagnostic.tempfile, "mkdtemp", side_effect=create_directory), \
                 redirect_stdout(io.StringIO()):
                with diagnostic.fixture_directory(trace, {"stopped": True}) as actual:
                    self.assertEqual(Path(actual), created[0])
                    self.assertEqual(trace.marks["temporary_directory_end"] -
                                     trace.marks["temporary_directory_start"], 37)
            self.assertFalse(created[0].exists())

            class TraceEndFailure(diagnostic.Trace):
                def mark(self, name, at=None):
                    if name == "temporary_directory_end":
                        raise RuntimeError("trace recording failed")
                    super().mark(name, at)

            failing_trace = TraceEndFailure()
            failure_created = []
            def create_for_failure(*, dir, prefix):
                path = Path(scratch) / "created-on-failure"
                path.mkdir()
                failure_created.append(path)
                return str(path)
            with patch.object(diagnostic.tempfile, "mkdtemp", side_effect=create_for_failure), \
                 patch.object(diagnostic.time, "monotonic_ns", return_value=100), \
                 redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, "trace recording failed"):
                    with diagnostic.fixture_directory(failing_trace, {"stopped": True}):
                        self.fail("fixture directory must not be yielded after a trace failure")
            self.assertEqual(len(failure_created), 1)
            self.assertFalse(failure_created[0].exists())

    def test_direct_result_preserves_duplicate_multiplicity(self):
        from native_ms151_compare import bag_rows
        self.assertEqual(bag_rows({("North", 1, "1000"): 2}),
                         [["North", 1, "1000"], ["North", 1, "1000"]])

    def test_seed_only_flow_and_cleanup_on_failure(self):
        from contextlib import ExitStack, contextmanager, nullcontext
        import itertools
        import json
        import native_ms151_diagnostic as diagnostic

        for mode in ("success", "read_failure", "late_wrong", "expired_before_read"):
            fail = mode == "read_failure"
            calls = []
            class Clock:
                value = 1
                def __call__(self):
                    self.value += 1_000_000
                    return self.value
            clock = Clock()

            @contextmanager
            def postgres(*args, **kwargs):
                calls.append("fixture")
                root = args[0]
                (root / "pg").mkdir()
                (root / "pg" / "postmaster.pid").write_text("12345\n")
                try:
                    yield lambda statement: "0", None
                finally:
                    (root / "pg" / "postmaster.pid").unlink()
                    calls.append("postgres_cleanup")

            def seed(sql, cohort, root, trace):
                self.assertEqual(cohort, "small")
                trace.mark("seed_begin")
                trace.mark("seed_ack")
                if mode == "expired_before_read":
                    clock.value += 3_000_000_000
                trace.mark("cut_resolved")
                return {"cut": 7, "commit_ack_ns": trace.marks["seed_ack"]}

            class Client:
                process = type("Process", (), {"pid": 1})()
                last_bag = {("North", 1, "1001" if mode == "late_wrong" else "1000"): 1}
                def __init__(self, root, trace):
                    trace.mark("client_launch")
                    trace.mark("client_ready")
                def close(self):
                    calls.append("client_cleanup")

            def display(*args):
                calls.append("display")
                if fail:
                    raise RuntimeError("read failed")
                if mode == "late_wrong":
                    clock.value += 3_000_000_000
                return "display"

            with tempfile.TemporaryDirectory() as scratch, ExitStack() as stack:
                patches = [
                    patch.object(diagnostic, "manifest", return_value={"postgres_executables": {"postgres": {}}}),
                    patch.object(diagnostic, "preflight"),
                    patch.object(diagnostic, "postgres_identities", return_value={"postgres": {}}),
                    patch.object(diagnostic, "verify_server_executable"),
                    patch.object(diagnostic, "process_exists", return_value=False),
                    patch.object(diagnostic.ms, "lock_fixture", return_value=nullcontext()),
                    patch.object(diagnostic.ms, "local_endpoint", return_value=nullcontext()),
                    patch.object(diagnostic.ms, "ids", return_value=[]),
                    patch.object(diagnostic.ms.BASE, "postgres", side_effect=postgres),
                    patch.object(diagnostic.ms, "seed_and_history", side_effect=seed),
                    patch.object(diagnostic.ms, "pg_snapshot", return_value={"track_commit_timestamp": "on"}),
                    patch.object(diagnostic.ms, "DirectClient", Client),
                    patch.object(diagnostic.ms, "process_sample", return_value={"postgres_processes": [{"pid": 1}], "worker": {"pid": 1}}),
                    patch.object(diagnostic.ms, "display", side_effect=display),
                    patch.object(diagnostic.ms, "row_values", return_value=list(HARDCODED_ROWS[0].values())),
                    patch.object(diagnostic.ms, "native_arm", side_effect=AssertionError("campaign expansion")),
                    patch.object(diagnostic.ms, "fairness_control", side_effect=AssertionError("campaign expansion")),
                    patch.object(diagnostic.time, "monotonic_ns", side_effect=clock),
                    patch.object(diagnostic.signal, "setitimer"),
                ]
                for item in patches:
                    stack.enter_context(item)
                output = stack.enter_context(redirect_stdout(io.StringIO()))
                if fail:
                    with self.assertRaisesRegex(RuntimeError, "read failed"):
                        diagnostic.diagnostic(Path("unused"), "", "", "", Path(scratch))
                elif mode in ("late_wrong", "expired_before_read"):
                    expected_error = AssertionError if mode == "late_wrong" else TimeoutError
                    with self.assertRaisesRegex(expected_error, "two-second deadline"):
                        diagnostic.diagnostic(Path("unused"), "", "", "", Path(scratch))
                else:
                    result = diagnostic.diagnostic(Path("unused"), "", "", "", Path(scratch))
                    self.assertEqual(result["completed_reads"], 1)
                events = [json.loads(line) for line in output.getvalue().splitlines()]
                phases = [event.get("phase") for event in events if event["event"] == "phase"]
                if mode == "expired_before_read":
                    self.assertNotIn("display_start", phases)
                    self.assertNotIn("postgres_observation_start", phases)
                else:
                    self.assertLess(phases.index("seed_ack"), phases.index("display_start"))
                self.assertIn("fixture_reconciled", phases)
                if mode != "success":
                    self.assertEqual(sum(event["event"] == "first_failure" for event in events), 1)
                    self.assertNotIn("independent_oracle_start", phases)
                    if mode == "late_wrong":
                        self.assertNotIn("expected_result_start", phases)
                        read = next(event for event in events if event["event"] == "first_read")
                        self.assertGreater(read["deadline_overrun_ns"], 0)
                else:
                    self.assertIn("independent_oracle_end", phases)
            if mode == "expired_before_read":
                self.assertEqual(calls, ["fixture", "postgres_cleanup"])
            else:
                self.assertEqual(calls, ["fixture", "display", "client_cleanup", "postgres_cleanup"])

    def test_telemetry_errors_cannot_skip_postgres_teardown(self):
        from contextlib import contextmanager
        import native_ms151_diagnostic as diagnostic

        for failure_phase in ("fixture_initialization_end", "postgres_cleanup_start"):
            stopped = []
            class BrokenTrace:
                def mark(self, phase):
                    if phase == failure_phase:
                        raise RuntimeError("trace failed")
                def failure(self, error):
                    pass
                def disarm(self):
                    pass
            @contextmanager
            def postgres(root, **kwargs):
                (root / "pg").mkdir()
                (root / "pg" / "postmaster.pid").write_text("12345\n")
                try:
                    yield None, None
                finally:
                    stopped.append(True)
            with tempfile.TemporaryDirectory() as scratch, \
                 patch.object(diagnostic.ms.BASE, "postgres", side_effect=postgres):
                state = {}
                with self.assertRaisesRegex(RuntimeError, "trace failed"):
                    with diagnostic.postgres_fixture(BrokenTrace(), scratch, state):
                        pass
            self.assertTrue(stopped)
            self.assertTrue(state["stopped"])

    def test_readiness_failure_precedes_client_cleanup_failure(self):
        import json
        import native_ms151_diagnostic as diagnostic
        trace = diagnostic.Trace()
        output = io.StringIO()
        with patch.object(diagnostic.ms.subprocess, "Popen", return_value=object()), \
             patch.object(DirectClient, "_query", side_effect=TimeoutError("deadline first")), \
             patch.object(DirectClient, "close", side_effect=RuntimeError("cleanup second")), \
             redirect_stdout(output):
            with self.assertRaisesRegex(RuntimeError, "cleanup second"):
                DirectClient(Path("/private/tmp"), trace)
        events = [json.loads(line) for line in output.getvalue().splitlines()]
        first = next(event for event in events if event["event"] == "first_failure")
        cleanup = next(event for event in events if event["event"] == "client_cleanup_failure")
        self.assertEqual(first["error"], "deadline first")
        self.assertEqual(cleanup["error"], "cleanup second")

    def test_source_failure_precedes_client_cleanup_failure(self):
        import json
        import native_ms151_diagnostic as diagnostic
        class Process:
            stdin = io.StringIO()
            stdout = io.StringIO()
            def poll(self):
                return None
            def kill(self):
                raise RuntimeError("kill second")
        trace = diagnostic.Trace()
        output = io.StringIO()
        with patch.object(diagnostic.ms.subprocess, "Popen", return_value=Process()), \
             patch.object(diagnostic.ms.BASE, "line", side_effect=TimeoutError("timeout first")), \
             redirect_stdout(output):
            with self.assertRaisesRegex(RuntimeError, "kill second"):
                diagnostic.ms.source_commit_ack(None, Path("/private/tmp"), "", trace)
        events = [json.loads(line) for line in output.getvalue().splitlines()]
        first = next(event for event in events if event["event"] == "first_failure")
        cleanup = next(event for event in events if event["event"] == "source_client_cleanup_failure")
        self.assertEqual(first["error"], "timeout first")
        self.assertEqual(cleanup["error"], "kill second")

    def test_blocking_client_timeout_disarms_before_cleanup(self):
        class Output:
            def readline(self, size):
                raise TimeoutError("deadline during read")
        class Process:
            stdin = io.StringIO()
            stdout = Output()
            def poll(self):
                return None
        class Trace:
            disarmed = False
            def mark(self, name):
                pass
            def disarm(self):
                self.disarmed = True
        client = DirectClient.__new__(DirectClient)
        client.process = Process()
        client.trace = Trace()
        with self.assertRaisesRegex(TimeoutError, "deadline during read"):
            client._query("select", "__MS151_RESULT_END__")
        self.assertTrue(client.trace.disarmed)

    def test_setup_failure_is_recorded_before_cleanup_failure(self):
        import native_ms151_diagnostic as diagnostic
        events = []
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            def run(args, **kwargs):
                if args[0] == "initdb":
                    (root / "pg").mkdir()
                    (root / "pg" / "postgresql.conf").write_text("")
                elif args[0] == "pg_ctl" and args[-1] == "start":
                    (root / "pg" / "postmaster.pid").write_text("12345\n")
                elif args[0] == "psql":
                    raise RuntimeError("first setup failure")
                elif args[0] == "pg_ctl" and args[-1] == "stop":
                    events.append("cleanup")
                    raise RuntimeError("cleanup failure")
            with patch.object(diagnostic.ms.BASE.subprocess, "run", side_effect=run):
                with self.assertRaisesRegex(RuntimeError, "cleanup failure"):
                    with diagnostic.ms.BASE.postgres(root, on_failure=lambda error: events.append(str(error))):
                        self.fail("setup must fail")
        self.assertEqual(events, ["first setup failure", "cleanup"])

    def test_deadline_timer_is_armed_and_cancelled(self):
        import native_ms151_diagnostic as diagnostic
        trace = diagnostic.Trace()
        with patch.object(diagnostic.signal, "setitimer") as timer, \
             patch.object(diagnostic.time, "monotonic_ns", return_value=100), \
             redirect_stdout(io.StringIO()):
            trace.mark("seed_ack", 100)
            trace.disarm()
        self.assertEqual(timer.call_args_list[0].args, (diagnostic.signal.ITIMER_REAL, 2.0))
        self.assertEqual(timer.call_args_list[1].args, (diagnostic.signal.ITIMER_REAL, 0))

    def test_unresolved_client_prevents_fixture_removal(self):
        import shutil
        import native_ms151_diagnostic as diagnostic
        class Client:
            pid = 12345
            def __init__(self, unknown):
                self.unknown = unknown
            def poll(self):
                if self.unknown:
                    raise OSError("cannot inspect client")
                return None
        for unknown in (False, True):
            root = None
            trace = diagnostic.Trace()
            try:
                with self.assertRaisesRegex(RuntimeError, "12345"):
                    with redirect_stdout(io.StringIO()), \
                         diagnostic.fixture_directory(trace, {"stopped": True}, [Client(unknown)]) as scratch:
                        root = Path(scratch)
                self.assertTrue(root.exists())
            finally:
                if root is not None:
                    shutil.rmtree(root)

    def test_interrupted_sql_retains_uncertain_process_custody(self):
        import shutil
        import native_ms151_diagnostic as diagnostic
        trace = diagnostic.Trace()
        def interrupted(statement):
            raise TimeoutError("observer interrupted")
        with self.assertRaisesRegex(TimeoutError, "observer interrupted"):
            diagnostic.guarded_sql(interrupted, trace)("query")
        self.assertTrue(trace.launch_uncertain)
        root = None
        try:
            with self.assertRaisesRegex(RuntimeError, "launch uncertain=True"):
                with redirect_stdout(io.StringIO()), diagnostic.fixture_directory(trace, {"trace": trace}) as scratch:
                    root = Path(scratch)
        finally:
            if root is not None:
                shutil.rmtree(root)
        self.assertEqual(diagnostic.guarded_sql(lambda statement: "ok", trace)("query"), "ok")
        self.assertFalse(trace.launch_uncertain)

    def test_interrupted_client_launch_retains_fixture(self):
        import shutil
        import native_ms151_diagnostic as diagnostic
        trace = diagnostic.Trace()
        trace.launch_uncertain = True
        root = None
        try:
            with self.assertRaisesRegex(RuntimeError, "launch uncertain=True"):
                with redirect_stdout(io.StringIO()), diagnostic.fixture_directory(trace, {"trace": trace}) as scratch:
                    root = Path(scratch)
            self.assertTrue(root.exists())
        finally:
            if root is not None:
                shutil.rmtree(root)

    def test_uncertain_cleanup_retains_fixture(self):
        import shutil
        import native_ms151_diagnostic as diagnostic
        state = {"attempted": True, "stopped": False}
        trace = diagnostic.Trace()
        root = None
        try:
            with self.assertRaisesRegex(RuntimeError, "fixture retained"):
                with redirect_stdout(io.StringIO()), diagnostic.fixture_directory(trace, state) as scratch:
                    root = Path(scratch)
            self.assertTrue(root.exists())
        finally:
            if root is not None:
                shutil.rmtree(root)


if __name__ == "__main__":
    unittest.main()
