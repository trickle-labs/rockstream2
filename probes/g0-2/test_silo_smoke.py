import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import io
import contextlib
import http.client
import http.server
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from silo_smoke import (expect_http_metrics, expect_negative, expect_probe_isolation, request,
                        run_freshness, slate_recovery, validate_freshness_output, validate_layout_cold,
                        validate_layout_idle, validate_paired_read, validate_paired_write, validate_serialized,
                        validate_synthetic_baselines, validate_cli_smoke_output,
                        validate_cli_smoke_result, wait_for_ready, start_postgres, report_postgres_logs)
from transport_fault import SingleFaultProxy


class PostgresReadinessTests(unittest.TestCase):
    def test_log_diagnostics_are_redacted_and_timeout_is_contained(self):
        output = io.StringIO()
        result = SimpleNamespace(stdout=(b"2026-01-01 00:00:00 UTC [42] 00000 LOG: database system is ready to accept connections\n"
                                         b"2026-01-01 00:00:01 UTC [42] 00000 STATEMENT: secret query\n"
                                         b"2026-01-01 00:00:02 UTC [42] 00000 LOG: database system is shut down\n"), returncode=0)
        process = MagicMock()
        process.wait.return_value = 0
        with patch("silo_smoke.subprocess.Popen", return_value=process), \
             patch("silo_smoke.subprocess.run", return_value=result) as run, contextlib.redirect_stderr(output):
            report_postgres_logs("fixture")
        self.assertIn("2026-01-01 00:00:00 UTC [42] 00000 LOG database system is ready to accept connections", output.getvalue())
        self.assertIn("2026-01-01 00:00:01 UTC [42] 00000 STATEMENT [redacted]", output.getvalue())
        self.assertIn("2026-01-01 00:00:02 UTC [42] 00000 LOG database system is shut down", output.getvalue())
        self.assertNotIn("secret", output.getvalue())
        self.assertEqual(run.call_args.args[0], ["tail", "-c", "8193"])
        self.assertEqual(run.call_args.kwargs["timeout"], 5)
        with patch("silo_smoke.subprocess.Popen", return_value=process), \
             patch("silo_smoke.subprocess.run", side_effect=subprocess.TimeoutExpired("head", 5)), \
             contextlib.redirect_stderr(output):
            report_postgres_logs("fixture")
        self.assertIn("unavailable", output.getvalue())

    def test_recent_truncated_logs_reject_spoofed_severity_and_secrets(self):
        output = io.StringIO()
        raw = (b"x" * 8180 + b"\n2026-01-01 00:00:01 UTC [4] 00000 STATEMENT: "
               b"FATAL: password authentication failed secret\n"
               b"missing timestamp FATAL: secret\n"
               b"2026-01-01 00:00:02 UTC [5] 28P01 FATAL: password authentication failed for secret\n")
        process = MagicMock()
        process.wait.return_value = 0
        with patch("silo_smoke.subprocess.Popen", return_value=process), \
             patch("silo_smoke.subprocess.run", return_value=SimpleNamespace(stdout=raw[-8193:], returncode=0)), \
             contextlib.redirect_stderr(output):
            report_postgres_logs("fixture")
        text = output.getvalue()
        self.assertIn("truncated=True", text)
        self.assertIn("STATEMENT [redacted]", text)
        self.assertIn("[unparsed record redacted]", text)
        self.assertIn("28P01 FATAL password authentication failed", text)
        self.assertNotIn("secret", text)

    def test_invalid_sanitized_record_fails_before_output(self):
        output = io.StringIO()
        process = MagicMock()
        process.wait.return_value = 0
        result = SimpleNamespace(stdout=b"2026-01-01 00:00:00 UTC [4] 00000 LOG: connection received\n", returncode=0)
        with patch("silo_smoke.subprocess.Popen", return_value=process), \
             patch("silo_smoke.subprocess.run", return_value=result), \
             patch("silo_smoke.re.fullmatch", return_value=None), contextlib.redirect_stderr(output):
            report_postgres_logs("fixture")
        self.assertEqual(output.getvalue(), "PostgreSQL fixture log summary unavailable\n")

    def test_waits_for_tcp_not_temporary_socket_server(self):
        probes = []

        def run(command, **kwargs):
            if command[:2] == ["docker", "exec"]:
                probes.append(command)
                return SimpleNamespace(returncode=1 if len(probes) == 1 else 0)
            return SimpleNamespace(returncode=0)

        with patch("silo_smoke.subprocess.run", side_effect=run), patch("silo_smoke.time.sleep") as sleep, \
             patch("silo_smoke.socket.socket") as socket:
            socket.return_value.__enter__.return_value.getsockname.return_value = ("127.0.0.1", 12345)
            start_postgres()
        self.assertEqual(len(probes), 2)
        self.assertTrue(all(command[-4:] == ["-h", "127.0.0.1", "-U", "postgres"] for command in probes))
        sleep.assert_called_once_with(1)


class CliEvidenceTests(unittest.TestCase):
    def test_requires_the_named_test_to_pass(self):
        validate_cli_smoke_output(b"test silo_w1g_accepts_publishes_and_recovers ... ok\n"
                                  b"test result: ok. 1 passed; 0 failed; 0 ignored\n")
        for output in (b"test result: ok. 0 passed; 0 failed;\n",
                       b"test result: ok. 1 passed; 0 failed;\n"):
            with self.subTest(output=output), self.assertRaises(AssertionError):
                validate_cli_smoke_output(output)

    def test_requires_the_crash_test_not_another_success(self):
        name = "silo_w1g_recovers_accepted_input_after_sigkill_before_publication"
        validate_cli_smoke_output(f"test {name} ... ok\ntest result: ok. 1 passed; 0 failed;".encode(), name)
        with self.assertRaises(AssertionError):
            validate_cli_smoke_output(b"test silo_w1g_accepts_publishes_and_recovers ... ok\n"
                                      b"test result: ok. 1 passed; 0 failed;", name)

    def test_failure_includes_bounded_captured_diagnostics(self):
        result = SimpleNamespace(
            returncode=1,
            stdout=b"stdout-head" + b"x" * 9000 + b"stdout-tail",
            stderr=b"stderr-head" + b"y" * 9000 + b"stderr-tail",
        )
        with self.assertRaisesRegex(AssertionError, "exited 1") as failure:
            validate_cli_smoke_result(result)
        diagnostic = str(failure.exception)
        self.assertNotIn("stdout-head", diagnostic)
        self.assertNotIn("stderr-head", diagnostic)
        self.assertIn("stdout-tail", diagnostic)
        self.assertIn("stderr-tail", diagnostic)


class SerializedEvidenceTests(unittest.TestCase):
    def fixture(self):
        lines = ["SERIALIZED-CAS operations=8 attempts=15 list_calls=0 observed=8 elapsed_us=15"]
        lines.extend(f"SERIALIZED-CAS-SAMPLE id={index} position={8-index} execution_us={index+1}"
                     for index in range(8))
        classes = ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other")
        for name in classes:
            attempts, ok, conflicts = {"get": (7, 7, 0), "put": (15, 8, 7)}.get(name, (0, 0, 0))
            sent = 71 if name == "put" else 0
            received = 49 if name == "get" else 0
            lines.append(
                f"SERIALIZED HTTP_CLASS class={name} attempts={attempts} request_body_declared_bytes={sent} "
                f"status_2xx={ok} status_4xx={conflicts} status_5xx=0 status_other=0 transport_errors=0 "
                f"response_content_length_advertised_bytes={received} response_body_consumed_bytes={received} "
                "response_body_errors=0 response_body_incomplete=0 response_length_unknown=0 "
                "blob_batch_requests=0 blob_batch_delete_parts=0 blob_batch_response_parts_validated=0 "
                "blob_batch_response_2xx_parts_validated=0 blob_batch_response_validation_errors=0")
        return lines

    def result(self, lines, *, returncode=0):
        return SimpleNamespace(returncode=returncode, stdout=("\n".join(lines) + "\n").encode(), stderr=b"")

    def test_missing_operation_or_request_class_cannot_pass(self):
        lines = self.fixture()
        validate_serialized(self.result(lines))
        for index in (3, len(lines)-1):
            with self.subTest(index=index), self.assertRaises(AssertionError):
                validate_serialized(self.result(lines[:index] + lines[index+1:]))

    def test_impossible_or_incomplete_measurements_cannot_pass(self):
        lines = self.fixture()
        controls = (
            (0, "observed=8", "observed=7"),
            (1, "position=8", "position=7"),
            (1, "id=0", "id=1"),
            (1, "execution_us=1", "execution_us=16"),
            (9, "attempts=7", "attempts=6"),
            (11, "attempts=0", "attempts=1"),
            (10, "request_body_declared_bytes=0", "request_body_declared_bytes=1"),
            (12, "status_2xx=8", "status_2xx=9"),
            (12, "attempts=15", "attempts=x"),
            (12, "request_body_declared_bytes=71", "request_body_declared_bytes=-1"),
            (12, "blob_batch_response_2xx_parts_validated=0", "blob_batch_response_2xx_parts_validated=1"),
            (12, "blob_batch_response_parts_validated=0", "blob_batch_response_parts_validated=1"),
            (12, "blob_batch_response_validation_errors=0", "blob_batch_response_validation_errors=1"),
        )
        for index, prior, changed in controls:
            altered = list(lines)
            self.assertIn(prior, altered[index])
            altered[index] = altered[index].replace(prior, changed)
            with self.subTest(changed=changed), self.assertRaises(AssertionError):
                validate_serialized(self.result(altered))
        misattributed = list(lines)
        for field in ("blob_batch_requests", "blob_batch_delete_parts",
                      "blob_batch_response_parts_validated", "blob_batch_response_2xx_parts_validated"):
            misattributed[12] = misattributed[12].replace(f"{field}=0", f"{field}=1")
        with self.assertRaises(AssertionError):
            validate_serialized(self.result(misattributed))
        for result in (self.result(lines + [lines[-1]]), self.result(lines, returncode=1)):
            with self.subTest(result=result.returncode), self.assertRaises(AssertionError):
                validate_serialized(result)

    def test_eight_same_parent_writers_require_seven_conflicts(self):
        lines = self.fixture()
        lines[0] = lines[0].replace("attempts=15", "attempts=14")
        with self.assertRaises(AssertionError):
            validate_serialized(self.result(lines))

    def test_disconnected_body_counters_cannot_pass(self):
        lines = self.fixture()
        for index, before, after in ((9, "response_body_consumed_bytes=49", "response_body_consumed_bytes=0"),
                                     (12, "request_body_declared_bytes=71", "request_body_declared_bytes=70"),
                                     (9, "response_body_errors=0", "response_body_errors=1"),
                                     (9, "response_body_incomplete=0", "response_body_incomplete=1")):
            altered = list(lines)
            altered[index] = altered[index].replace(before, after)
            with self.subTest(after=after), self.assertRaises(AssertionError):
                validate_serialized(self.result(altered))

    def test_retains_measurements_by_operation_and_request_class(self):
        evidence = validate_serialized(self.result(self.fixture()))
        self.assertEqual(evidence["batch"]["elapsed_us"], 15)
        self.assertEqual(evidence["operations"][0], {"id": 0, "position": 8, "execution_us": 1})
        self.assertEqual(evidence["http"]["put"]["status_4xx"], 7)


class FreshnessSampleTests(unittest.TestCase):
    def line(self, n, result="ok", published="1", elapsed="2"):
        return f"FRESHNESS_SAMPLE round={n} result={result} published_us={published} elapsed_us={elapsed}\n".encode()

    def test_complete_and_failed_partial_records(self):
        validate_freshness_output(b"".join(self.line(n) for n in range(1, 9)), True)
        validate_freshness_output(self.line(1) + self.line(2, "timeout", "none"), False)
        validate_freshness_output(self.line(1, "error", "1", "2"), False)
        validate_freshness_output(b"", False)

    def test_malformed_and_impossible_records_rejected(self):
        for record in (self.line(1, published="oops"), self.line(1, published="-1"),
                       self.line(1, elapsed="NaN"), self.line(1, elapsed="-1"),
                       self.line(1, published="3", elapsed="2"), self.line(1, published="none"),
                       self.line(2), self.line(1, "error") + self.line(2)):
            with self.subTest(record=record), self.assertRaises(AssertionError):
                validate_freshness_output(record, False)
        with self.assertRaises(AssertionError):
            validate_freshness_output(self.line(1), True)

    def test_process_timeout_preserves_partial_samples(self):
        output = self.line(1)
        failure = subprocess.TimeoutExpired("probe", 120, output=output)
        with patch("silo_smoke.subprocess.run", side_effect=failure), contextlib.redirect_stdout(io.StringIO()) as captured:
            with self.assertRaisesRegex(AssertionError, "process deadline"):
                run_freshness("probe", {})
        self.assertEqual(captured.getvalue().encode(), output)

    def test_failed_process_preserves_failed_sample(self):
        output = self.line(1, "timeout", "none")
        result = SimpleNamespace(stdout=output, stderr=b"timeout", returncode=1)
        with patch("silo_smoke.subprocess.run", return_value=result), contextlib.redirect_stdout(io.StringIO()) as captured:
            with self.assertRaisesRegex(AssertionError, "diagnostic failed"):
                run_freshness("probe", {})
        self.assertEqual(captured.getvalue().encode(), output)


class ReadinessTests(unittest.TestCase):
    def run_child(self, code, timeout):
        process = subprocess.Popen(
            [sys.executable, "-c", code], stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        try:
            started = time.monotonic()
            line, stderr = wait_for_ready(process, timeout)
            return line, stderr, time.monotonic() - started
        finally:
            process.kill()
            process.communicate(timeout=5)

    def test_partial_stdout_obeys_deadline(self):
        line, _, elapsed = self.run_child(
            "import sys,time; sys.stdout.write('REA'); sys.stdout.flush(); time.sleep(5)",
            0.25,
        )
        self.assertIsNone(line)
        self.assertLess(elapsed, 2)

    def test_stderr_is_drained_before_ready(self):
        line, stderr, _ = self.run_child(
            "import sys,time; sys.stderr.write('x' * 262144); sys.stderr.flush(); "
            "sys.stdout.write('READY\\n'); sys.stdout.flush(); time.sleep(5)",
            5,
        )
        self.assertEqual(line, b"READY\n")
        self.assertTrue(stderr)
        self.assertLessEqual(len(stderr), 65536)


class NegativeControlTests(unittest.TestCase):
    def test_unrelated_assertion_is_not_the_expected_fault(self):
        marker = b"negative-control: double-apply count mismatch"
        with self.assertRaises(AssertionError):
            expect_negative(SimpleNamespace(returncode=1, stderr=b"assertion failed in setup"), marker, "control")
        expect_negative(SimpleNamespace(returncode=1, stderr=marker), marker, "control")
        with self.assertRaises(AssertionError):
            expect_negative(SimpleNamespace(returncode=0, stderr=marker), marker, "control")


class TransportFaultTests(unittest.TestCase):
    def test_proxy_records_upstream_status_and_suppresses_client_response(self):
        for drop_response, status in ((True, 200), (True, 412), (False, 200)):
            with self.subTest(drop_response=drop_response, status=status):
                received = []

                class Origin(http.server.BaseHTTPRequestHandler):
                    def log_message(self, *_):
                        pass

                    def do_PUT(self):
                        received.append(self.rfile.read(int(self.headers["Content-Length"])))
                        self.send_response(status)
                        self.send_header("Content-Length", "0")
                        self.end_headers()

                server = http.server.HTTPServer(("127.0.0.1", 0), Origin)
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    proxy = SingleFaultProxy(server.server_port, "/root", drop_response)
                    with proxy as endpoint:
                        port = int(endpoint.rsplit(":", 1)[1])
                        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                        try:
                            connection.request("PUT", "/root", b"value", {"If-Match": '"v1"'})
                            with self.assertRaises((http.client.RemoteDisconnected, ConnectionResetError)):
                                connection.getresponse()
                        finally:
                            connection.close()
                    self.assertEqual(proxy.result, ("response", status) if drop_response else ("request", None))
                    self.assertEqual(received, [b"value"] if drop_response else [])
                finally:
                    server.shutdown()
                    thread.join(timeout=5)
                    server.server_close()


class HttpMetricTests(unittest.TestCase):
    def test_actual_probe_output_must_include_nonzero_http_attempts(self):
        expect_http_metrics(b"SYNTHETIC layout=delta\nHTTP_SYNTHETIC_AGGREGATE outcome=pass attempts=2\n")
        for bad in (b"", b"HTTP_SYNTHETIC_AGGREGATE outcome=fail attempts=1\n", b"HTTP_SYNTHETIC_AGGREGATE outcome=pass attempts=0\n",
                    b"HTTP_SYNTHETIC_AGGREGATE outcome=pass attempts=1\nHTTP_SYNTHETIC_AGGREGATE outcome=pass attempts=2\n"):
            with self.subTest(output=bad), self.assertRaises(AssertionError):
                expect_http_metrics(bad)


class BackendIsolationTests(unittest.TestCase):
    def test_curl_uses_silo_and_does_not_inherit_azure_key(self):
        response = MagicMock(returncode=0, stdout=b"HTTP/1.1 200 OK\r\n\r\n")
        with patch.dict("os.environ", {"ROCKSTREAM_G02_BACKEND": "azure", "AZURE_STORAGE_ACCESS_KEY": "dummy"}), \
             patch("silo_smoke.subprocess.run", return_value=response) as run:
            self.assertEqual(request("GET")[0], 200)
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["ROCKSTREAM_G02_BACKEND"], "silo")
        self.assertNotIn("AZURE_STORAGE_ACCESS_KEY", env)

    def test_probe_isolation_rejects_unwrapped_store(self):
        with patch("silo_smoke.request", side_effect=[(200,), (404,)]):
            expect_probe_isolation()
        with patch("silo_smoke.request", side_effect=[(404,), (200,)]):
            with self.assertRaisesRegex(AssertionError, "inside the run prefix"):
                expect_probe_isolation()
        with patch("silo_smoke.request", side_effect=[(200,), (200,)]):
            with self.assertRaisesRegex(AssertionError, "outside the run prefix"):
                expect_probe_isolation()

    def test_recovery_processes_override_inherited_azure_backend(self):
        child = MagicMock(returncode=-9)
        child.communicate.return_value = (b"", b"")
        completed_fault_check = SimpleNamespace(
            returncode=0,
            stdout=b"DURABLE-INPUT-FAULTS delivered=4 lost-response-root-advance=pass\n",
            stderr=b"",
        )
        with patch.dict(os.environ, {"ROCKSTREAM_G02_BACKEND": "azure",
                                    "AZURE_STORAGE_ACCESS_KEY": "sentinel-secret"}), \
             patch("silo_smoke.subprocess.Popen", return_value=child) as popen, \
             patch("silo_smoke.subprocess.run",
                   side_effect=[completed_fault_check, RuntimeError("stop")]) as run, \
             patch("silo_smoke.wait_for_ready", return_value=(b"READY\n", b"")):
            with self.assertRaisesRegex(RuntimeError, "stop"):
                slate_recovery("probe")
        for call in (popen.call_args, run.call_args):
            self.assertEqual(call.kwargs["env"]["ROCKSTREAM_G02_BACKEND"], "silo")
            self.assertNotIn("AZURE_STORAGE_ACCESS_KEY", call.kwargs["env"])


class LayoutIdleTests(unittest.TestCase):
    def test_only_expected_numeric_complete_observations_pass(self):
        good = b"LAYOUT-IDLE layout=pure elapsed_ms=2000 http_attempts=0 status_4xx=0 status_5xx=0 transport_errors=0\n"
        validate_layout_idle(SimpleNamespace(returncode=0, stdout=good, stderr=b""), "pure")
        for output in (good.replace(b"pure", b"hybrid"),
                       good.replace(b"2000", b"1999"),
                       good.replace(b"attempts=0", b"attempts=x")):
            with self.subTest(output=output), self.assertRaises(AssertionError):
                validate_layout_idle(SimpleNamespace(returncode=0, stdout=output, stderr=b""), "pure")
        with self.assertRaises(AssertionError):
            validate_layout_idle(SimpleNamespace(returncode=1, stdout=good, stderr=b"bad"), "pure")


class LayoutColdTests(unittest.TestCase):
    def test_phase_records_and_negative_controls(self):
        def line(phase, applicable, elapsed, attempts=0):
            return (f"LAYOUT-COLD layout=pure cut=3 phase={phase} applicable={applicable} "
                    f"elapsed_us={elapsed} http_attempts={attempts} status_4xx=0 status_5xx=0 transport_errors=0 "
                    f"request_body_declared_bytes=0 response_body_consumed_bytes=0\n")
        close = line("close", 1, 4, attempts=1)
        good = (line("open", 1, 5) + line("replay", 0, 0) + line("read", 1, 9)
                + close
                + "LAYOUT-COLD-RESOURCES layout=pure peak_rss_bytes=1000 "
                  "sampled_temp_peak_bytes=512 remaining_temp_bytes=0 samples=2\n").encode()
        validate_layout_cold(SimpleNamespace(returncode=0, stdout=good, stderr=b""), "pure")
        with_bytes = good.replace(b"request_body_declared_bytes=0", b"request_body_declared_bytes=7", 1)
        with_bytes = with_bytes.replace(b"response_body_consumed_bytes=0", b"response_body_consumed_bytes=11", 1)
        validate_layout_cold(SimpleNamespace(returncode=0, stdout=with_bytes, stderr=b""), "pure")
        for output in (good.replace(b"cut=3", b"cut=2", 1),
                       good.replace(b"phase=replay", b"phase=read"),
                       good.replace(close.encode(), b""),
                       good.replace(b"phase=close applicable=1", b"phase=close applicable=0"),
                       good.replace(b"phase=close", b"phase=read"),
                       good.replace(b"applicable=0", b"applicable=1"),
                       good.replace(b"elapsed_us=0", b"elapsed_us=1"),
                       good.replace(b"request_body_declared_bytes=0", b"request_body_declared_bytes=1", 2).replace(b"request_body_declared_bytes=1", b"request_body_declared_bytes=0", 1),
                       good.replace(b"response_body_consumed_bytes=0", b"response_body_consumed_bytes=x", 1),
                       good.replace(b"response_body_consumed_bytes=0", b"response_body_consumed_bytes=1", 2).replace(b"response_body_consumed_bytes=1", b"response_body_consumed_bytes=0", 1),
                       good.replace(b"peak_rss_bytes=1000", b"peak_rss_bytes=0"),
                       good.replace(b"remaining_temp_bytes=0", b"remaining_temp_bytes=1024"), good[:-8]):
            with self.subTest(output=output), self.assertRaises(AssertionError):
                validate_layout_cold(SimpleNamespace(returncode=0, stdout=output, stderr=b""), "pure")
        with self.assertRaises(AssertionError):
            validate_layout_cold(SimpleNamespace(returncode=1, stdout=good, stderr=b"failed"), "pure")

    def test_resource_worker_reports_its_child_and_allocated_disk(self):
        worker = Path(__file__).with_name("silo_smoke.py")
        with tempfile.TemporaryDirectory() as directory:
            fixture = Path(directory) / "cold-child"
            fixture.write_text("#!/bin/sh\nprintf 'fixture\\n'\ndd if=/dev/zero of=spill bs=4096 count=8 2>/dev/null\n")
            fixture.chmod(0o700)
            result = subprocess.run([sys.executable, str(worker), "--cold-resource-worker", str(fixture), "probe", "pure"],
                                    capture_output=True, timeout=5, check=True)
        output = result.stdout.decode("ascii").splitlines()
        self.assertEqual(output[0], "fixture")
        header, layout, *counters = output[1].split()
        self.assertEqual((header, layout), ("LAYOUT-COLD-RESOURCES", "layout=pure"))
        values = {name: int(value) for name, value in (counter.split("=") for counter in counters)}
        self.assertGreater(values["peak_rss_bytes"], 0)
        self.assertGreater(values["remaining_temp_bytes"], 0)
        self.assertGreaterEqual(values["sampled_temp_peak_bytes"], values["remaining_temp_bytes"])


class SyntheticBaselineTests(unittest.TestCase):
    def test_recovery_controls_are_excluded_and_missing_pairs_fail(self):
        def record(label, layout, puts, gets):
            return f"{label} layout=synthetic-{layout} updates=32 object_put_calls={puts} object_get_calls={gets}\n"
        good = (record("SYNTHETIC-BASELINE", "delta", 2, 3) + record("SYNTHETIC", "delta", 4, 5)
                + record("SYNTHETIC-BASELINE", "history", 6, 7) + record("SYNTHETIC", "history", 6, 7)).encode()
        validate_synthetic_baselines(good)
        for output in (good.replace(b"object_put_calls=2", b"object_put_calls=4", 1),
                       good.replace(b"object_get_calls=3", b"object_get_calls=6", 1),
                       good.replace(b"SYNTHETIC-BASELINE layout=synthetic-history", b"SYNTHETIC layout=synthetic-history")):
            with self.subTest(output=output), self.assertRaises(AssertionError):
                validate_synthetic_baselines(output)


class PairedWriteTests(unittest.TestCase):
    def test_requires_exact_writer_cut_schedule_and_bounded_complete_http_evidence(self):
        def validate(output, kind="delta", returncode=0):
            validate_paired_write(SimpleNamespace(returncode=returncode, stdout=output, stderr=b""), kind)

        header = b"PAIRED-WRITE layout=delta published=32 retained=32 checkpoints=8,16,24 elapsed_us=4\n"
        records = []
        for cls in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
            puts, sent = (67, 1099) if cls == "put" else (0, 0)
            records.append((f"PAIRED-HTTP layout=delta phase=write class={cls} attempts={puts} "
                            f"request_body_declared_bytes={sent} status_2xx={puts} status_4xx=0 "
                            "status_5xx=0 status_other=0 transport_errors=0 "
                            "response_content_length_advertised_bytes=0 response_body_consumed_bytes=0 "
                "response_body_errors=0 response_body_incomplete=0 response_length_unknown=0 "
                "blob_batch_requests=0 blob_batch_delete_parts=0 blob_batch_response_parts_validated=0 "
                "blob_batch_response_2xx_parts_validated=0 blob_batch_response_validation_errors=0\n").encode())
        good = header + b"".join(records)
        validate(good)
        history = (good.replace(b"layout=delta", b"layout=history")
                   .replace(b"checkpoints=8,16,24", b"checkpoints=none")
                   .replace(b"attempts=67", b"attempts=32")
                   .replace(b"status_2xx=67", b"status_2xx=32")
                   .replace(b"request_body_declared_bytes=1099", b"request_body_declared_bytes=55"))
        validate(history, "history")
        with self.assertRaises(AssertionError):
            validate(history.replace(b"request_body_declared_bytes=55", b"request_body_declared_bytes=54"),
                     "history")
        with self.assertRaises(AssertionError):
            validate(good, returncode=1)
        misattributed = good.splitlines(keepends=True)
        for field in (b"blob_batch_requests", b"blob_batch_delete_parts",
                      b"blob_batch_response_parts_validated", b"blob_batch_response_2xx_parts_validated",
                      b"blob_batch_response_validation_errors"):
            misattributed[4] = misattributed[4].replace(field + b"=0", field + b"=1")
        with self.assertRaises(AssertionError):
            validate(b"".join(misattributed))
        for bad in (
            good.replace(b"published=32", b"published=31"),
            good.replace(b"retained=32", b"retained=31"),
            good.replace(b"8,16,24", b"8,16,32"),
            good.replace(b"elapsed_us=4", b"elapsed_us=0"),
            good.replace(b"elapsed_us=4", b"elapsed_us=18446744073709551616"),
            good.replace(b"elapsed_us=4", b"elapsed_us=04"),
            good.replace(b"elapsed_us=4", b"elapsed_us=4 elapsed_us=5"),
            good.replace(b"attempts=67", b"attempts=-67"),
            good.replace(b"status_2xx=67", b"status_2xx=66"),
            good.replace(b"request_body_declared_bytes=1099", b"request_body_declared_bytes=1098"),
            good.replace(b"response_body_errors=0", b"response_body_errors=1", 1),
            good.replace(b"response_body_incomplete=0", b"response_body_incomplete=1", 1),
            good.replace(b"attempts=67", b"attempts=32")
                .replace(b"status_2xx=67", b"status_2xx=32")
                .replace(b"request_body_declared_bytes=1099", b"request_body_declared_bytes=32"),
            good.replace(b"phase=write", b"phase=read", 1),
            good.replace(b"class=get", b"class=head"),
            good + header,
            good + records[0],
            good.removesuffix(records[-1]),
        ):
            with self.subTest(bad=bad), self.assertRaises(AssertionError):
                validate(bad)


class PairedReadTests(unittest.TestCase):
    def test_requires_both_records_and_exact_workload(self):
        header = b"PAIRED-READ layout=delta root=32 retained=32 queries=4 elapsed_us=4 object_get_calls=80 object_get_success=80 advertised_get_bytes=80 object_put_calls=0 list_calls=0 delete_stream_calls=0 copy_calls=0 multipart_starts=0\n"
        records = []
        for phase in ("preflight", "read"):
            for cls in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
                records.append((f"PAIRED-HTTP layout=delta phase={phase} class={cls} attempts=80 request_body_declared_bytes=0 status_2xx=0 status_4xx=0 status_5xx=0 status_other=0 transport_errors=0 response_content_length_advertised_bytes=0 response_body_consumed_bytes=0 response_body_errors=0 response_body_incomplete=0 response_length_unknown=0 blob_batch_requests=0 blob_batch_delete_parts=0 blob_batch_response_parts_validated=0 blob_batch_response_2xx_parts_validated=0 blob_batch_response_validation_errors=0\n").encode())
        good = header + b"".join(records)
        validate_paired_read(SimpleNamespace(returncode=0, stdout=good, stderr=b""), "delta")
        for output in (good.replace(b"retained=32", b"retained=31"), good.replace(b"queries=4", b"queries=3"), good.replace(b"attempts=80", b"attempts=x", 1), good.replace(b"phase=read", b"phase=preflight", 1), good.replace(b"class=get attempts=80", b"class=get attempts=0", 1), good.replace(b"response_body_errors=0", b"response_body_errors=1", 1), good.replace(b"response_body_incomplete=0", b"response_body_incomplete=1", 1), good.rsplit(b"\n", 2)[0]):
            with self.subTest(output=output), self.assertRaises(AssertionError):
                validate_paired_read(SimpleNamespace(returncode=0, stdout=output, stderr=b""), "delta")


if __name__ == "__main__":
    unittest.main()
