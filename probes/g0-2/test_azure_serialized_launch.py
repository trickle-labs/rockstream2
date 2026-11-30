import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import uuid

from azure_metadata_admission import pin_cold_copy, pin_empty_journal
from azure_preflight import Inconclusive
from azure_serialized_launch import (
    guarded_layout_measurement, launch, launch_crash, layout_measurement,
    validate_cold_reader_output, validate_metadata_output, validate_reader_output,
    validate_recovery_output, validate_synthetic_output,
)
from journal_supervisor import COLD_COMMANDS, SYNTHETIC_COMMANDS, supervise
import test_silo_smoke


class AzureSerializedLaunchTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        for name in ("current", "prior", "allocation", "journal", "evidence", "installed"):
            (self.root / name).mkdir(mode=0o700)
        self.now = dt.datetime(2026, 11, 30, 12, 0, tzinfo=dt.timezone.utc)
        self.run = str(uuid.uuid4())
        self.worker = str(uuid.uuid4())
        journal = self.root / "journal"
        output = (
            b"AZURE-CONDITIONAL-CREATE result=preserved create_us=5 duplicate_us=3 read_us=2\n"
            + test_silo_smoke.SerializedEvidenceTests().result(
                test_silo_smoke.SerializedEvidenceTests().fixture()).stdout
            + b"".join(test_silo_smoke.FreshnessSampleTests().line(n) for n in range(1, 9))
            + b"AZURE-METADATA-LOSS case=accepted-then-dropped delivered=201 transport_attempts=1 "
              b"sdk_error=unknown stale_retry=precondition outcome_a=present\n"
            + b"AZURE-METADATA-LOSS case=never-dispatched delivered=0 transport_attempts=0 "
              b"sdk_error=unknown stale_retry=precondition outcome_a=absent\n"
            + b"AZURE-METADATA-SUITE get_attempts=32 get_successes=32 get_consumed_bytes=178 "
              b"put_attempts=42 put_successes=32 put_rejections=10 put_declared_bytes=181\n"
        )
        binary = self.root / "installed" / "probe"
        binary.write_text(
            f"#!{sys.executable}\n"
            "import json, os, pathlib, sys, uuid\n"
            "assert sys.argv[1:] == ['azure-serialized-worker']\n"
            "assert 'AZURE_STORAGE_ACCESS_KEY' not in os.environ\n"
            "assert 'ROCKSTREAM_G02_BACKEND' not in os.environ\n"
            "packet = json.load(sys.stdin)\n"
            f"assert packet['expires_unix'] == {int(self.now.timestamp()) + 20}\n"
            f"root = pathlib.Path({str(journal)!r})\n"
            f"path = root / ({self.run!r} + '-' + str(uuid.uuid4()) + '.jsonl')\n"
            f"body = [{{'version': 1, 'event': 'run', 'run_id': {self.run!r}}}]\n"
            "for counter in range(43):\n"
            "    entry = str(uuid.uuid4())\n"
            "    body.extend([{'version': 1, 'event': 'dispatch', 'id': entry, 'method': 'PUT', "
            "'path_sha256': 'a' * 64, 'body_bytes': 1}, {'version': 1, 'event': 'outcome', "
            "'id': entry, 'state': 'ambiguous', 'status': 201}])\n"
            "fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)\n"
            "with os.fdopen(fd, 'w') as stream:\n"
            "    for record in body: stream.write(json.dumps(record) + '\\n')\n"
            f"sys.stdout.buffer.write({output!r})\n"
        )
        binary.chmod(0o700)
        self.output = output
        self.binary = binary
        self.spec = {
            "registration_directory": str(self.root / "current"), "run_id": self.run, "plan": {},
            "trial_directory": str(self.root / "prior"), "trial_run_id": str(uuid.uuid4()), "trial_plan": {},
            "currency": "USD", "timeout": 20, "allocation_directory": str(self.root / "allocation"),
            "worker_id": self.worker, "budget": {"example": "owner protected data"},
            "journal_directory": str(journal), "evidence_directory": str(self.root / "evidence"),
            "sas_file": str(self.root / "current" / "sas"), "binary": str(binary),
            "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "anchor": {
                "plan_sha256": "a" * 64, "directory_device": (self.root / "allocation").stat().st_dev,
                "directory_inode": (self.root / "allocation").stat().st_ino,
            },
        }
        self.prepared = SimpleNamespace(
            owner_plan_sha256="b" * 64, budget_sha256="c" * 64, containment_sha256="d" * 64,
            cost_sha256="e" * 64, estimated_total_micro_usd=10_000_000, live_readback=b'{"schedules":"fixture"}',
        )
        self.packet = json.dumps({"version": 2, "expires_unix": int(self.now.timestamp()) + 20}).encode()

    def test_only_approved_fixed_worker_uses_private_input_and_validates_evidence(self):
        archive = self.root / "allocation" / f"launch-{self.worker}.preflight.json"

        def issue_grant(prepared, *, budget, binary_sha256, **_):
            self.assertEqual(binary_sha256, self.spec["binary_sha256"])
            archive.write_text(json.dumps({"budget": budget, "readback": json.loads(prepared.live_readback)}))
            archive.chmod(0o600)
            return self.packet

        with patch("azure_serialized_launch.prepare", return_value=self.prepared) as prepare, \
             patch("azure_serialized_launch.issue_grant", side_effect=issue_grant) as issue, \
             patch.dict(os.environ, {"AZURE_STORAGE_ACCESS_KEY": "excluded"}):
            result = launch(self.spec, lambda: self.now)
        self.assertEqual(prepare.call_args.kwargs["budget"], self.spec["budget"])
        self.assertEqual(issue.call_args.args, (self.prepared,))
        self.assertEqual(result["process"]["state"], "exited")
        self.assertEqual(result["journal"]["state"], "unresolved")
        self.assertEqual(result["measurement"], {
            "state": "observed", "stdout_sha256": hashlib.sha256(self.output).hexdigest()})
        contents = json.loads(archive.read_text())
        self.assertEqual(contents["budget"], self.spec["budget"])
        self.assertEqual(contents["readback"], {"schedules": "fixture"})
        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)

    def layout_output(self):
        records = []
        for scope in ("pure-history", "hybrid", "copy-control", "unattributed"):
            for kind in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
                count = (4 if scope == "pure-history" and kind == "put" else
                         9 if scope == "hybrid" and kind == "put" else
                         int((scope in ("pure-history", "hybrid") and kind == "get") or
                             (scope == "copy-control" and kind in ("head", "copy"))))
                rejected = int(scope == "pure-history" and kind == "put")
                records.append((f"LAYOUT {scope} HTTP_CLASS class={kind} attempts={count + rejected} request_body_declared_bytes=0 "
                                f"status_2xx={count} status_4xx={rejected} status_5xx=0 status_other=0 transport_errors=0 "
                                "response_content_length_advertised_bytes=0 response_body_consumed_bytes=0 "
                                "response_body_errors=0 response_length_unknown=0\n").encode())
        return (b"".join(records) + b"AZURE-LAYOUT-COMPARED copies=1 logical_bytes=17 "
                b"pure_history_bytes=0 hybrid_bytes=0 copy_control_bytes=17 unattributed_bytes=0\n")

    def layout_controls_output(self, *, copied=0):
        records = []
        for kind in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
            successes = {"get": 1, "put": 13, "copy": int(copied > 0)}.get(kind, 0)
            rejected = 3 if kind == "put" else 0
            records.append((f"LAYOUT-CONTROL HTTP_CLASS class={kind} attempts={successes + rejected} "
                            f"request_body_declared_bytes=0 status_2xx={successes} status_4xx={rejected} status_5xx=0 "
                            "status_other=0 transport_errors=0 response_content_length_advertised_bytes=0 "
                            "response_body_consumed_bytes=0 response_body_errors=0 response_length_unknown=0\n").encode())
        return (self.layout_output() + b"".join(records)
                + b"AZURE-LAYOUT-CONTROLS exact_parent=15 orphan_parent=105 stale_delta=13 denied_count=1 "
                  b"denied_bytes=1 registered_cut=1 published_cut=3 copied_logical_bytes="
                + str(copied).encode() + b"\n")

    def test_layout_uses_exact_private_v3_handoff_and_checks_success(self):
        claims = self.root / self.run
        claims.mkdir(mode=0o700)
        self.spec["copy"] = {"directory": str(claims), "max_bytes": 17}
        output = self.layout_controls_output()
        program = self.binary.read_bytes().replace(b"azure-serialized-worker", b"azure-layout-worker")
        program = program.replace(repr(self.output).encode(), repr(output).encode()).replace(b"range(43)", b"range(31)")
        self.binary.write_bytes(program)
        self.spec["binary_sha256"] = hashlib.sha256(program).hexdigest()
        packet = json.dumps({**json.loads(self.packet), "version": 3, "copy": self.spec["copy"]}).encode()
        with patch("azure_serialized_launch.prepare", return_value=self.prepared) as prepare, \
             patch("azure_serialized_launch.issue_grant", return_value=packet) as issue:
            result = launch(self.spec, lambda: self.now)
        self.assertEqual(prepare.call_args.kwargs["workload"], "layout")
        self.assertEqual(issue.call_args.kwargs["copy"], self.spec["copy"])
        self.assertEqual(result["measurement"], {
            "state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest(),
            "layout": {"copied_logical_bytes": 17, "http_attempts": 35, "known_mutation_attempts": 31,
                       "request_body_declared_bytes": 0, "response_body_consumed_bytes": 0,
                       "controls": {"exact_parent": 15, "orphan_parent": 105, "stale_delta": 13, "denied_count": 1,
                                    "denied_bytes": 1, "registered_cut": 1, "published_cut": 3, "copied_logical_bytes": 0}}})

    def test_layout_rejects_journal_outside_combined_http_bounds(self):
        claims = self.root / self.run
        claims.mkdir(mode=0o700)
        self.spec["copy"] = {"directory": str(claims), "max_bytes": 17}
        output = self.layout_controls_output()
        program = self.binary.read_bytes().replace(b"azure-serialized-worker", b"azure-layout-worker")
        program = program.replace(repr(self.output).encode(), repr(output).encode())
        packet = json.dumps({**json.loads(self.packet), "version": 3, "copy": self.spec["copy"]}).encode()
        for count in (30, 36):
            child = program.replace(b"range(43)", f"range({count})".encode())
            self.binary.write_bytes(child)
            self.spec["binary_sha256"] = hashlib.sha256(child).hexdigest()
            with self.subTest(count=count), patch("azure_serialized_launch.prepare", return_value=self.prepared), \
                 patch("azure_serialized_launch.issue_grant", return_value=packet):
                result = launch(self.spec, lambda: self.now)
            self.assertEqual(result["process"]["state"], "exited")
            self.assertEqual(result["journal"]["attempts"], count)
            self.assertEqual(result["measurement"], {"state": "inconclusive"})
            for name in ("journal", "evidence"):
                for path in (self.root / name).iterdir():
                    path.unlink()

    def test_layout_output_requires_complete_ordered_rows_and_positive_bounded_copy(self):
        output = self.layout_output()
        self.assertEqual(layout_measurement(output, 17)["known_mutation_attempts"], 15)
        rows = output.splitlines(keepends=True)
        for scope, kind in (("pure-history", "get"), ("pure-history", "put"),
                            ("hybrid", "get"), ("hybrid", "put"), ("copy-control", "copy")):
            index = next(i for i, row in enumerate(rows) if row.startswith(f"LAYOUT {scope} HTTP_CLASS class={kind} ".encode()))
            changed = list(rows)
            # Remove successes, preserving the status/attempt equation.
            count = int(changed[index].split(b"status_2xx=")[1].split()[0])
            changed[index] = changed[index].replace(f"status_2xx={count}".encode(), b"status_2xx=0")
            rejected = int(scope == "pure-history" and kind == "put")
            changed[index] = changed[index].replace(f"attempts={count + rejected}".encode(), f"attempts={rejected}".encode())
            with self.subTest(scope=scope, kind=kind), self.assertRaises((Inconclusive, ValueError)):
                layout_measurement(b"".join(changed), 17)
        for changed in (
            output.replace(b"LAYOUT pure-history HTTP_CLASS class=get", b"LAYOUT hybrid HTTP_CLASS class=get", 1),
            output.replace(b"class=get", b"class=head", 1),
            output.replace(b"copies=1", b"copies=0"),
            output.replace(b"copies=1", b"copies=2"),
            output.replace(b"class=put attempts=5", b"class=put attempts=6", 1),
            output.replace(b"LAYOUT pure-history HTTP_CLASS class=put attempts=5 request_body_declared_bytes=0 status_2xx=4 status_4xx=1",
                           b"LAYOUT pure-history HTTP_CLASS class=put attempts=5 request_body_declared_bytes=0 status_2xx=5 status_4xx=0"),
            output.replace(b"logical_bytes=17", b"logical_bytes=18"),
            output.replace(b"logical_bytes=17", b"logical_bytes=0"),
            output.replace(b"logical_bytes=17", b"logical_bytes=18446744073709551616"),
            output.replace(b"copy_control_bytes=17", b"copy_control_bytes=16"),
            output.replace(b"copy_control_bytes=17", b"copy_control_bytes=16").replace(b"hybrid_bytes=0", b"hybrid_bytes=1"),
            output.replace(b"copies=1 ", b"copies=1  "),
            output[:-1],
            b"x" * 16385,
        ):
            with self.subTest(changed=changed[-120:]), self.assertRaises((Inconclusive, ValueError)):
                layout_measurement(changed, 17)

    def test_layout_rejects_aggregate_counter_overflow(self):
        output = self.layout_output()
        rows = output.splitlines(keepends=True)
        for scope in ("copy-control", "unattributed"):
            index = next(i for i, row in enumerate(rows) if row.startswith(f"LAYOUT {scope} HTTP_CLASS class=list ".encode()))
            rows[index] = rows[index].replace(b"request_body_declared_bytes=0", b"request_body_declared_bytes=18446744073709551615")
        with self.assertRaisesRegex(Inconclusive, "aggregate counter overflow"):
            layout_measurement(b"".join(rows), 17)

    def test_guarded_layout_requires_full_controls_with_bounded_copy_and_reconciled_attempts(self):
        baseline = self.layout_output()
        output = self.layout_controls_output(copied=1)
        measured = guarded_layout_measurement(output, 18)
        self.assertEqual((measured["known_mutation_attempts"], measured["copied_logical_bytes"]), (32, 18))
        for changed in (
            baseline, output[:-1], output + b"extra\n",
            output.replace(b"orphan_parent=105", b"orphan_parent=15"),
            output.replace(b"stale_delta=13", b"stale_delta=15"),
            output.replace(b"denied_count=1", b"denied_count=0"),
            output.replace(b"denied_bytes=1", b"denied_bytes=0"),
            output.replace(b"registered_cut=1", b"registered_cut=2"),
            output.replace(b"published_cut=3", b"published_cut=2"),
            output.replace(b"LAYOUT-CONTROL HTTP_CLASS class=put attempts=16", b"LAYOUT-CONTROL HTTP_CLASS class=put attempts=17"),
            output.replace(b"class=put attempts=16 request_body_declared_bytes=0 status_2xx=13 status_4xx=3",
                           b"class=put attempts=15 request_body_declared_bytes=0 status_2xx=13 status_4xx=2"),
            output.replace(b"class=put attempts=16 request_body_declared_bytes=0 status_2xx=13 status_4xx=3",
                           b"class=put attempts=15 request_body_declared_bytes=0 status_2xx=12 status_4xx=3"),
            output.replace(b"LAYOUT-CONTROL HTTP_CLASS class=get attempts=1 request_body_declared_bytes=0 status_2xx=1",
                           b"LAYOUT-CONTROL HTTP_CLASS class=get attempts=0 request_body_declared_bytes=0 status_2xx=0"),
            output.replace(b"LAYOUT-CONTROL HTTP_CLASS class=copy attempts=1 request_body_declared_bytes=0 status_2xx=1",
                           b"LAYOUT-CONTROL HTTP_CLASS class=copy attempts=0 request_body_declared_bytes=0 status_2xx=0"),
        ):
            with self.subTest(changed=changed[-170:]), self.assertRaises((Inconclusive, ValueError)):
                guarded_layout_measurement(changed, 18)
        with self.assertRaisesRegex(Inconclusive, "copy bound"):
            guarded_layout_measurement(output, 17)

    def synthetic_output(self):
        records = []
        for kind, checkpoints, puts, gets in (("delta", "8,16,24", 67, 33), ("history", "none", 32, 1)):
            records.append(f"SYNTHETIC-WRITE layout={kind} published=32 retained=32 checkpoints={checkpoints} write_elapsed_us=20 verify_elapsed_us=10\n")
            for phase in ("write", "verify"):
                for cls in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
                    count = puts if cls == "put" and phase == "write" else gets * int(cls == "get" and phase == "verify")
                    records.append(f"SYNTHETIC {kind} {phase} HTTP_CLASS class={cls} attempts={count} request_body_declared_bytes=0 "
                                   f"status_2xx={count} status_4xx=0 status_5xx=0 status_other=0 transport_errors=0 "
                                   "response_content_length_advertised_bytes=0 response_body_consumed_bytes=0 "
                                   "response_body_errors=0 response_length_unknown=0\n")
        return "".join(records).encode()

    def test_synthetic_output_requires_both_complete_bounded_layouts(self):
        output = self.synthetic_output()
        self.assertEqual(validate_synthetic_output(output, 20), 99)
        for bad in (
            output[:-1], output + b"extra\n", b"x" * 16385,
            output.replace(b"layout=delta", b"layout=history", 1),
            output.replace(b"checkpoints=8,16,24", b"checkpoints=none", 1),
            output.replace(b"published=32", b"published=31", 1),
            output.replace(b"write_elapsed_us=20", b"write_elapsed_us=0", 1),
            output.replace(b"write_elapsed_us=20", b"write_elapsed_us=20000001", 1),
            output.replace(b"SYNTHETIC delta verify HTTP_CLASS class=get attempts=33",
                           b"SYNTHETIC delta verify HTTP_CLASS class=get attempts=32", 1).replace(b"status_2xx=33", b"status_2xx=32", 1),
            output.replace(b"class=put attempts=67", b"class=put attempts=66", 1).replace(b"status_2xx=67", b"status_2xx=66", 1),
            output.replace(b"SYNTHETIC history write HTTP_CLASS class=get", b"SYNTHETIC history verify HTTP_CLASS class=get", 1),
            output.replace(b"class=get", b"class=head", 1),
        ):
            with self.subTest(case=bad[:160]), self.assertRaises((Inconclusive, ValueError)):
                validate_synthetic_output(bad, 20)

    def test_synthetic_grant_uses_fixed_worker_and_journal_floor(self):
        self.spec["synthetic"] = "paired-write"
        output = self.synthetic_output()
        program = self.binary.read_bytes().replace(b"azure-serialized-worker", b"azure-synthetic-write-worker")
        program = program.replace(repr(self.output).encode(), repr(output).encode()).replace(b"range(43)", b"range(99)")
        self.binary.write_bytes(program)
        self.spec["binary_sha256"] = hashlib.sha256(program).hexdigest()
        packet = json.dumps({**json.loads(self.packet), "version": 6, "synthetic": "paired-write"}).encode()
        with patch("azure_serialized_launch.prepare", return_value=self.prepared), \
             patch("azure_serialized_launch.issue_grant", return_value=packet) as issue:
            result = launch(self.spec, lambda: self.now)
        self.assertEqual(issue.call_args.kwargs["synthetic"], "paired-write")
        self.assertEqual(result["measurement"]["state"], "observed")
        self.assertEqual(result["journal"]["attempts"], 99)

    def test_synthetic_journal_shortfall_is_inconclusive(self):
        self.spec["synthetic"] = "paired-write"
        output = self.synthetic_output()
        program = self.binary.read_bytes().replace(b"azure-serialized-worker", b"azure-synthetic-write-worker")
        program = program.replace(repr(self.output).encode(), repr(output).encode()).replace(b"range(43)", b"range(98)")
        self.binary.write_bytes(program)
        self.spec["binary_sha256"] = hashlib.sha256(program).hexdigest()
        packet = json.dumps({**json.loads(self.packet), "version": 6, "synthetic": "paired-write"}).encode()
        with patch("azure_serialized_launch.prepare", return_value=self.prepared), \
             patch("azure_serialized_launch.issue_grant", return_value=packet):
            result = launch(self.spec, lambda: self.now)
        self.assertEqual(result["measurement"], {"state": "inconclusive"})
        self.assertEqual(result["journal"]["attempts"], 98)

    def test_mismatched_synthetic_handoff_never_starts_worker(self):
        self.spec["synthetic"] = "paired-write"
        for packet in (
            {"version": 2, "synthetic": "paired-write"},
            {"version": 6, "synthetic": "wrong"},
            {"version": 6, "synthetic": "paired-write", "copy": {}},
            {"version": 6, "synthetic": "paired-write", "crash": {}},
        ):
            packet["expires_unix"] = int(self.now.timestamp()) + 20
            with self.subTest(packet=packet), patch("azure_serialized_launch.prepare", return_value=self.prepared), \
                 patch("azure_serialized_launch.issue_grant", return_value=json.dumps(packet).encode()), \
                 patch("azure_serialized_launch.supervise") as supervise:
                with self.assertRaises(Inconclusive):
                    launch(self.spec, lambda: self.now)
                supervise.assert_not_called()

    def test_invalid_synthetic_spec_rejected_before_preparation(self):
        for options in ({"synthetic": "unknown"}, {"synthetic": True}, {"synthetic": "paired-write", "copy": {}}):
            with self.subTest(options=options), patch("azure_serialized_launch.prepare") as prepare:
                with self.assertRaises(Inconclusive):
                    launch({**self.spec, **options}, lambda: self.now)
                prepare.assert_not_called()

    @staticmethod
    def reader_output(role, *, writes=0, body=0):
        retained, measured = {"delta": (32, 84), "history": (1, 4)}[role]
        records = [f"PAIRED-READ layout={role} root=32 retained=32 queries=4 elapsed_us=5 "
                   f"object_get_calls={measured} object_get_success={measured} advertised_get_bytes={measured} "
                   f"object_put_calls={writes} list_calls=0 delete_stream_calls=0 copy_calls=0 multipart_starts=0"]
        for phase, gets in (("preflight", retained), ("read", measured)):
            for kind in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
                # Keep response bytes distinct from request bytes for quota checks.
                expected_writes = writes if kind == "put" and phase == "read" else 0
                count = gets if kind == "get" else expected_writes
                records.append(f"PAIRED-HTTP layout={role} phase={phase} class={kind} attempts={count} "
                               f"request_body_declared_bytes={body if expected_writes else 0} status_2xx={count} "
                               "status_4xx=0 status_5xx=0 status_other=0 transport_errors=0 "
                               f"response_content_length_advertised_bytes={count} response_body_consumed_bytes={count} "
                               "response_body_errors=0 response_length_unknown=0")
        return ("\n".join(records) + "\n").encode()

    def test_reader_requires_measured_get_floor_and_exact_cut_and_phase(self):
        for role, floor in (("delta", 84), ("history", 4)):
            output = self.reader_output(role)
            measurement = validate_reader_output(output, role, 1)
            self.assertEqual(measurement["object_get_success"], floor)
            self.assertEqual(measurement["http_phases"]["preflight"]["get"]["status_2xx"],
                             {"delta": 32, "history": 1}[role])
            self.assertEqual(measurement["http_phases"]["read"]["get"]["status_2xx"], floor)
            lower_gets = output.replace(f"attempts={floor} ".encode(), b"attempts=0 ", 1).replace(
                f"status_2xx={floor} ".encode(), b"status_2xx=0 ", 1)
            for malformed in (
                lower_gets, output.replace(b"root=32", b"root=31"),
                output.replace(b"queries=4", b"queries=3"),
                output.replace(b"phase=preflight", b"phase=read", 1),
                output.replace(b" class=get", b" class=head", 1),
                output.replace(b"elapsed_us=5", b"elapsed_us=1000001"),
                output.replace(b"transport_errors=0", b"transport_errors=1", 1),
                output[:-1],
            ):
                with self.subTest(role=role, sample=malformed[:160]), self.assertRaises((Inconclusive, ValueError)):
                    validate_reader_output(malformed, role, 1)

    def paired_fixture(self, case, *, writer_requests=1154, delta_body=0, delta_journal=1, delta_limit=117, cold=False, hybrid_copied=8, pure_bad_cut=False):
        directory = self.root / case
        directory.mkdir(mode=0o700)
        mode = "cold" if cold else "synthetic"
        commands = COLD_COMMANDS if cold else SYNTHETIC_COMMANDS
        output = {
            "write": self.synthetic_output().replace(b"request_body_declared_bytes=0",
                                                    f"request_body_declared_bytes={writer_requests}".encode(), 1),
            "delta": self.reader_output("delta", writes=1, body=delta_body),
            "history": self.reader_output("history"),
        }
        spec = {**self.spec, mode + "_plan": {}}
        frozen = {}
        limits = (("write", 18, 980), ("delta", 1, 1), ("history", 8, 1)) if cold else (
            ("write", 133, 1154), ("delta", delta_limit, 5), ("history", 5, 1))
        for role, attempts, byte_limit in limits:
            journal, evidence = (directory / f"{role}-{kind}" for kind in ("journal", "evidence"))
            for path in (journal, evidence):
                path.mkdir(mode=0o700)
            quota = {"attempts": attempts, "body_bytes": byte_limit}
            paths = {"journal_directory": str(journal), "evidence_directory": str(evidence)}
            spec[mode + "_plan"][role] = quota if role == "write" else {**quota, **paths}
            if role == "write":
                spec.update(paths)
            frozen[role], frozen[role + "_journal"] = quota, pin_empty_journal(str(journal))

        copy_binding = {}
        counts = {"write": 99, "delta": delta_journal, "history": 0}
        if cold:
            claims = directory / self.run
            claims.mkdir(mode=0o700)
            copy = {"directory": str(claims), "max_bytes": 25, "write_bytes": 17, "history_bytes": 8}
            copy_binding = {"cold_copy": pin_cold_copy(copy, self.run, ())}
            spec["cold_plan"]["copy"] = copy
            pure = self.cold_output("pure")
            output = {"write": self.layout_output().replace(b"request_body_declared_bytes=0",
                                                            b"request_body_declared_bytes=980", 1),
                      "delta": pure.replace(b"recovered=3", b"recovered=4") if pure_bad_cut else pure,
                      "history": self.cold_output("hybrid", copied=hybrid_copied)}
            counts = {"write": 15, "delta": 0, "history": 1}

        binary = directory / "probe"
        binary.write_text(
            f"#!{sys.executable}\n"
            "import json, os, pathlib, sys, uuid\n"
            "packet = json.load(sys.stdin)\n"
            f"role = packet[{mode + '_role'!r}]\n"
            f"assert sys.argv[1:] == [{commands!r}[role]]\n"
            f"assert packet[{mode + '_plan'!r}] == {frozen!r}\n"
            f"assert packet.get('cold_copy') == {copy_binding.get('cold_copy')!r}\n"
            f"assert packet['expires_unix'] == {int(self.now.timestamp()) + 20}\n"
            "root = pathlib.Path(packet['journal_directory'])\n"
            "run = packet['run_id']\n"
            "path = root / (run + '-' + str(uuid.uuid4()) + '.jsonl')\n"
            "fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)\n"
            "with os.fdopen(fd, 'w') as stream:\n"
            "    stream.write(json.dumps({'version': 1, 'event': 'run', 'run_id': run}) + '\\n')\n"
            f"    for _ in range({counts!r}[role]):\n"
            "        entry = str(uuid.uuid4())\n"
            "        stream.write(json.dumps({'version': 1, 'event': 'dispatch', 'id': entry, 'method': 'PUT', "
            "'path_sha256': 'a' * 64, 'body_bytes': 1}) + '\\n')\n"
            "        stream.write(json.dumps({'version': 1, 'event': 'outcome', 'id': entry, "
            "'state': 'ambiguous', 'status': 201}) + '\\n')\n"
            f"sys.stdout.buffer.write({output!r}[role])\n"
        )
        binary.chmod(0o700)
        spec.update(binary=str(binary), binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest())
        grant = {**json.loads(self.packet), "version": 8 if cold else 7, "run_id": self.run,
                 mode + "_role": "write", mode + "_plan": frozen, **copy_binding,
                 **{f"journal_{key}": value for key, value in frozen["write_journal"].items()}}
        readers = {
            role: json.dumps({**grant, mode + "_role": role, "proof_sha256": "f" * 64,
                              **{f"journal_{key}": value for key, value in frozen[role + "_journal"].items()}}).encode()
            for role in ("delta", "history")}
        return spec, json.dumps(grant).encode(), readers, output

    def test_synthetic_pair_runs_three_real_children_with_one_deadline_and_private_evidence(self):
        spec, packet, readers, output = self.paired_fixture("success", writer_requests=1154, delta_body=5)
        with patch("azure_serialized_launch.prepare", return_value=self.prepared), \
             patch("azure_serialized_launch.issue_grant", return_value=packet) as issue, \
             patch("azure_serialized_launch.seal_synthetic_readers", return_value=readers) as seal, \
             patch("azure_serialized_launch.supervise", wraps=supervise) as runner:
            result = launch(spec, lambda: self.now)
        self.assertEqual(issue.call_args.kwargs["synthetic_plan"], spec["synthetic_plan"])
        self.assertEqual(seal.call_args.args[:3], (packet, result["write"], output["write"]))
        writer_journal, = Path(spec["journal_directory"]).glob("*.jsonl")
        self.assertEqual(result["write"]["journal"]["journal_sha256"], hashlib.sha256(writer_journal.read_bytes()).hexdigest())
        self.assertEqual(result["measurement"]["state"], "observed")
        calls = runner.call_args_list
        self.assertEqual([call.args[2][1] for call in calls], list(SYNTHETIC_COMMANDS.values()))
        self.assertEqual([call.kwargs["handoff"] for call in calls], [packet, *readers.values()])
        self.assertEqual(len({call.kwargs["absolute_deadline"] for call in calls}), 1)
        self.assertGreater(calls[0].args[3], calls[1].args[3])
        self.assertGreater(calls[1].args[3], calls[2].args[3])
        for role, (attempts, writes, body), call in zip(SYNTHETIC_COMMANDS, ((133, 99, 1154), (117, 1, 5), (5, 0, 0)), calls):
            with self.subTest(role=role):
                phase = result["measurement"]["phases"][role]
                self.assertEqual((phase["http_attempts"], phase["known_mutation_attempts"],
                                  phase["request_body_declared_bytes"]), (attempts, writes, body))
                self.assertEqual(phase["stdout_sha256"], hashlib.sha256(output[role]).hexdigest())
                self.assertEqual(result[role]["journal"]["attempts"], writes)
                private_output = Path(call.kwargs["evidence_directory"]) / "stdout.bin"
                self.assertEqual(private_output.read_bytes(), output[role])
                self.assertEqual(private_output.stat().st_mode & 0o777, 0o600)

    def test_synthetic_pair_stops_at_failing_quota_or_journal(self):
        for case, options, launches in (
            ("writer-quota", {"writer_requests": 1155}, 1),
            ("reader-byte-quota", {"delta_body": 6}, 2),
            ("reader-attempt-quota", {"delta_limit": 116}, 2),
            ("reader-journal", {"delta_journal": 0}, 2),
            ("reader-journal-too-many", {"delta_journal": 118}, 2),
        ):
            spec, packet, readers, _ = self.paired_fixture(case, **options)
            with self.subTest(case=case), patch("azure_serialized_launch.prepare", return_value=self.prepared), \
                 patch("azure_serialized_launch.issue_grant", return_value=packet), \
                 patch("azure_serialized_launch.seal_synthetic_readers", return_value=readers) as seal, \
                 patch("azure_serialized_launch.supervise", wraps=supervise) as runner:
                result = launch(spec, lambda: self.now)
            self.assertEqual(result["measurement"], {"state": "inconclusive"})
            self.assertEqual(runner.call_count, launches)
            self.assertEqual(seal.call_count, launches - 1)

    def test_synthetic_pair_refuses_changed_or_expired_handoff_before_readers(self):
        for case in ("different_proof", "expired"):
            spec, packet, readers, _ = self.paired_fixture(case)
            clock = self.now

            def seal(*_):
                nonlocal clock
                if case == "different_proof":
                    readers["history"] = readers["history"].replace(b"f" * 64, b"e" * 64)
                else:
                    clock += dt.timedelta(seconds=20)
                return readers

            with self.subTest(case=case), patch("azure_serialized_launch.prepare", return_value=self.prepared), \
                 patch("azure_serialized_launch.issue_grant", return_value=packet), \
                 patch("azure_serialized_launch.seal_synthetic_readers", side_effect=seal), \
                 patch("azure_serialized_launch.supervise", wraps=supervise) as runner:
                result = launch(spec, lambda: clock)
            self.assertEqual(result["measurement"], {"state": "inconclusive"})
            self.assertEqual(runner.call_count, 1)

    def test_synthetic_pair_rejects_reused_directories_and_exclusive_modes_before_preparation(self):
        spec, _, _, _ = self.paired_fixture("aliases")
        spec["synthetic_plan"]["delta"]["evidence_directory"] = spec["journal_directory"]
        for invalid in (spec, {**spec, "synthetic": "paired-write"}):
            with patch("azure_serialized_launch.prepare") as prepare, self.assertRaises(Inconclusive):
                launch(invalid, lambda: self.now)
            prepare.assert_not_called()

    @staticmethod
    def cold_output(layout, *, copied=0):
        records = []
        for phase in ("open", "replay", "read", "idle", "close"):
            active = layout == "hybrid" or phase != "replay"
            elapsed = 2_000_000 if phase == "idle" else 2 * int(active)
            records.append(f"COLD-PHASE layout={layout} phase={phase} applicable={int(active)} elapsed_us={elapsed}")
            for kind in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
                gets = {("hybrid", "open"): 1, ("hybrid", "replay"): 4, ("hybrid", "read"): 2, ("pure", "read"): 1}.get((layout, phase), 0)
                count = gets if kind == "get" else int(layout == "hybrid" and phase == "open" and kind == "copy")
                records.append(f"COLD {layout} {phase} HTTP_CLASS class={kind} attempts={count} request_body_declared_bytes=0 "
                               f"status_2xx={count} status_4xx=0 status_5xx=0 status_other=0 transport_errors=0 "
                               "response_content_length_advertised_bytes=0 response_body_consumed_bytes=0 "
                               "response_body_errors=0 response_length_unknown=0")
        records.append(f"AZURE-COLD-COMPARED layout={layout} published=4 recovered=3 "
                       f"deferred_deltas={int(layout == 'hybrid')} copied_logical_bytes={copied}")
        return ("\n".join(records) + "\n").encode()

    def test_cold_receipt_reconciles_cross_phase_outcomes_and_bounds(self):
        output = self.cold_output("hybrid", copied=8)
        baseline = validate_cold_reader_output(output, "hybrid", 3, 8)
        self.assertEqual((baseline["published_cut"], baseline["recovered_cut"], baseline["deferred_deltas"]), (4, 3, 1))
        self.assertEqual((baseline["http_attempts"], baseline["copied_logical_bytes"]), (8, 8))
        early_attempt = output.replace(b"phase=idle applicable=1 elapsed_us=2000000",
                                       b"phase=idle applicable=1 elapsed_us=2000001")
        early_attempt = early_attempt.replace(b"hybrid idle HTTP_CLASS class=head attempts=0",
                                              b"hybrid idle HTTP_CLASS class=head attempts=1")
        settled = early_attempt.replace(b"hybrid close HTTP_CLASS class=head attempts=0 request_body_declared_bytes=0 status_2xx=0",
                                        b"hybrid close HTTP_CLASS class=head attempts=0 request_body_declared_bytes=0 status_2xx=1")
        self.assertEqual(validate_cold_reader_output(settled, "hybrid", 3, 8)["http_attempts"], 9)
        for bad in (
            early_attempt, output[:-1], output.replace(b"recovered=3", b"recovered=4"),
            output.replace(b"published=4", b"published=3"), output.replace(b"deferred_deltas=1", b"deferred_deltas=0"),
            output.replace(b"elapsed_us=2000000", b"elapsed_us=1999999"),
            output.replace(b"replay HTTP_CLASS class=get attempts=4", b"replay HTTP_CLASS class=get attempts=3")
                  .replace(b"status_2xx=4", b"status_2xx=3"),
            output.replace(b"copied_logical_bytes=8", b"copied_logical_bytes=9"),
        ):
            with self.subTest(receipt=bad[-80:]), self.assertRaises((Inconclusive, ValueError)):
                validate_cold_reader_output(bad, "hybrid", 3, 8)
        pure = self.cold_output("pure")
        self.assertFalse(validate_cold_reader_output(pure, "pure", 3, 0)["http_phases"]["replay"]["applicable"])
        unexpected = pure.replace(b"replay applicable=0 elapsed_us=0", b"replay applicable=0 elapsed_us=1")
        with self.assertRaises(Inconclusive):
            validate_cold_reader_output(unexpected, "pure", 3, 0)

    def test_cold_plan_refuses_impossible_idle_window_before_preparation(self):
        spec, _, _, _ = self.paired_fixture("cold-impossible-window", cold=True)
        with patch("azure_serialized_launch.prepare") as prepare, self.assertRaisesRegex(Inconclusive, "idle"):
            launch({**spec, "timeout": 4}, lambda: self.now)
        prepare.assert_not_called()

    def test_cold_plan_uses_fixed_commands_private_evidence_and_partitioned_copy_cap(self):
        for case, options, expected_roles in (
            ("cold-ok", {}, ("write", "delta", "history")),
            ("cold-pure-rejected", {"pure_bad_cut": True}, ("write", "delta")),
            ("cold-hybrid-copy-exhausted", {"hybrid_copied": 9}, ("write", "delta", "history")),
        ):
            spec, packet, readers, output = self.paired_fixture(case, cold=True, **options)
            with self.subTest(case=case), patch("azure_serialized_launch.prepare", return_value=self.prepared) as prepare, \
                 patch("azure_serialized_launch.issue_grant", return_value=packet) as issue, \
                 patch("azure_serialized_launch.seal_cold_readers", return_value=readers) as seal, \
                 patch("azure_serialized_launch.supervise", wraps=supervise) as runner:
                result = launch(spec, lambda: self.now)
            self.assertNotIn("workload", prepare.call_args.kwargs)
            self.assertEqual(issue.call_args.kwargs["cold_plan"], spec["cold_plan"])
            self.assertEqual(seal.call_args.args[:3], (packet, result["write"], output["write"]))
            self.assertEqual([call.args[2][1] for call in runner.call_args_list],
                             [COLD_COMMANDS[role] for role in expected_roles])
            self.assertEqual(len({call.kwargs["absolute_deadline"] for call in runner.call_args_list}), 1)
            if options:
                self.assertEqual(result["measurement"], {"state": "inconclusive"})
            else:
                self.assertEqual(result["measurement"]["state"], "observed")
                measurements = result["measurement"]["phases"]
                self.assertEqual([measurements[role]["copied_logical_bytes"] for role in expected_roles], [17, 0, 8])
                self.assertEqual(measurements["history"]["stdout_sha256"],
                                 hashlib.sha256(output["history"]).hexdigest())

    @staticmethod
    def recovery_output(hybrid=False, wrong_marker=False, synthetic=False):
        layout = "HYBRID" if hybrid and not wrong_marker else "PURE"
        marker = "SYNTHETIC-REPLAY-RECOVERED resumed=27 completed=32 writable=37" if synthetic and not wrong_marker else (
            f"{layout}-W1G-RECOVERED visible=3 progressed=4 retained=4")
        rows = [marker, f"W1G-RECOVERY-MEASUREMENT elapsed_us=17 copied_logical_bytes={9 if hybrid else 0}"]
        phases = {}
        for phase, duration in (("restore", 4), ("advance", 6), ("verify", 7)):
            rows.append(f"RECOVERY-PHASE phase={phase} elapsed_us={duration}")
            phase_attempts = phase_request = phase_response = phase_writes = 0
            for kind in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
                attempts = int((kind == "get" and phase in ("restore", "verify")) or (kind == "put" and phase == "advance")
                               or (kind == "copy" and hybrid and phase == "restore"))
                if synthetic and phase == "advance" and kind in ("get", "put"):
                    attempts = 5
                if synthetic and phase == "verify" and kind == "put":
                    attempts = 1
                sent = 4 if kind == "put" and phase == "advance" else 0
                received = 3 if kind == "get" and phase == "verify" else 0
                phase_attempts += attempts
                phase_request += sent
                phase_response += received
                if kind in ("put", "delete", "copy", "block", "blocklist"):
                    phase_writes += attempts
                rows.append(f"RECOVERY {phase} HTTP_CLASS class={kind} attempts={attempts} request_body_declared_bytes={sent} "
                            f"status_2xx={attempts} status_4xx=0 status_5xx=0 status_other=0 transport_errors=0 "
                            f"response_content_length_advertised_bytes={received} response_body_consumed_bytes={received} "
                            "response_body_errors=0 response_length_unknown=0")
            phases[phase] = {"elapsed_us": duration, "http_attempts": phase_attempts,
                             "request_body_declared_bytes": phase_request,
                             "response_body_consumed_bytes": phase_response, "known_mutation_attempts": phase_writes,
                             "copy_attempts": int(hybrid and phase == "restore"),
                             "copy_successes": int(hybrid and phase == "restore")}
        totals = {"elapsed_us": 17, "copied_logical_bytes": 9 if hybrid else 0, "http_attempts": 4 if hybrid else 3,
                  "request_body_declared_bytes": 4, "response_body_consumed_bytes": 3,
                  "known_mutation_attempts": 2 if hybrid else 1, "phases": phases}
        if synthetic:
            totals.update(http_attempts=13, known_mutation_attempts=6)
            totals.update(resumed_cut=27, completed_cut=32, writable_value=37)
        return ("\n".join(rows) + "\n").encode(), totals

    def test_recovery_output_checks_order_bounds_success_and_journal_coverage(self):
        output, totals = self.recovery_output(hybrid=True)
        limits = {"recover": {"attempts": 4, "body_bytes": 4}, "point": "mid-apply", "recover_copy": {"max_bytes": 9}}
        journal = {"state": "unresolved", "files": 1, "attempts": 2, "unresolved": 2}
        self.assertEqual(validate_recovery_output(output, limits, journal, 1), totals)
        for changed in (
            output.removesuffix(output.splitlines(keepends=True)[-1]),
            output.replace(b"copied_logical_bytes=", b"unknown="),
            output.replace(b"elapsed_us=17", b"elapsed_us=0"),
            output.replace(b"elapsed_us=17", b"elapsed_us=1000001"),
            output.replace(b"elapsed_us=17", b"elapsed_us=18446744073709551616"),
            output.replace(b"phase=restore elapsed_us=4", b"phase=restore elapsed_us=0"),
            output.replace(b"phase=restore elapsed_us=4", b"phase=advance elapsed_us=4"),
            output.replace(b"phase=restore elapsed_us=4", b"phase=restore elapsed_us=5"),
            output.replace(b"RECOVERY verify HTTP_CLASS class=get", b"RECOVERY advance HTTP_CLASS class=get"),
            output.replace(b"copied_logical_bytes=9", b"copied_logical_bytes=10"),
            output.replace(b"class=head", b"class=list"),
            output.replace(b"get attempts=1", b"get attempts=2"),
            output.replace(b"put attempts=1 request_body_declared_bytes=4 status_2xx=1",
                           b"put attempts=0 request_body_declared_bytes=4 status_2xx=0"),
            output.replace(b"request_body_declared_bytes=4", b"request_body_declared_bytes=5"),
        ):
            with self.subTest(changed=changed[40:120]), self.assertRaises((Inconclusive, ValueError)):
                validate_recovery_output(changed, limits, journal, 1)
        for changed in ({**journal, "files": 2}, {**journal, "attempts": 1, "unresolved": 1}):
            with self.assertRaisesRegex(Inconclusive, "journal does not cover"):
                validate_recovery_output(output, limits, changed, 1)
        with self.assertRaisesRegex(Inconclusive, "exceeds its bounds"):
            validate_recovery_output(output, {**limits, "recover": {"attempts": 3, "body_bytes": 4}}, journal, 1)
        pure, _ = self.recovery_output()
        with self.assertRaisesRegex(Inconclusive, "unexpected pure recovery copy"):
            validate_recovery_output(pure.replace(b"copied_logical_bytes=0", b"copied_logical_bytes=1"),
                                     {"recover": limits["recover"]}, journal, 1)

    def test_recovery_counts_background_outcomes_in_later_phases(self):
        output, _ = self.recovery_output()
        output = output.replace(b"RECOVERY restore HTTP_CLASS class=head attempts=0",
                                b"RECOVERY restore HTTP_CLASS class=head attempts=1", 1)
        prefix = b"RECOVERY advance HTTP_CLASS class=head attempts=0 request_body_declared_bytes=0 status_2xx="
        output = output.replace(prefix + b"0", prefix + b"1", 1)
        limits = {"recover": {"attempts": 4, "body_bytes": 4}}
        journal = {"state": "unresolved", "files": 1, "attempts": 1, "unresolved": 1}
        self.assertEqual(validate_recovery_output(output, limits, journal, 1)["http_attempts"], 4)
        with self.assertRaisesRegex(Inconclusive, "outcomes differ"):
            validate_recovery_output(output.replace(prefix + b"1", prefix + b"2", 1), limits, journal, 1)

    def exercise_crash_launch(self, point=None, expected_error=None, wrong_marker=False):
        recover_journal = self.root / "recover-journal"
        recover_evidence = self.root / "recover-evidence"
        recover_journal.mkdir(mode=0o700)
        recover_evidence.mkdir(mode=0o700)
        synthetic = point == "synthetic-replay"
        limits = {"attempts": 13 if synthetic else 10, "body_bytes": 64}
        publish_limits = {"attempts": 104, "body_bytes": 1099} if synthetic else limits
        self.spec["crash"] = {"publish": publish_limits, "recover": limits,
                              "journal_directory": str(recover_journal), "evidence_directory": str(recover_evidence)}
        bound_recover_journal = {"directory": str(recover_journal), "device": recover_journal.stat().st_dev,
                                 "inode": recover_journal.stat().st_ino}
        publish_journal = Path(self.spec["journal_directory"])
        frozen = {"publish": publish_limits, "recover": limits, "recover_journal": bound_recover_journal,
                  "publish_journal": {"directory": str(publish_journal), "device": publish_journal.stat().st_dev,
                                      "inode": publish_journal.stat().st_ino}}
        copy_key = "publish_copy" if synthetic else "recover_copy"
        if point is not None:
            copy = self.root / self.run
            copy.mkdir(mode=0o700)
            options = {"directory": str(copy), "max_bytes": 4096}
            self.spec["crash"].update(point=point, **{copy_key: options})
            frozen.update(point="mid-apply" if expected_error else point,
                          **{copy_key: {**options, "device": copy.stat().st_dev, "inode": copy.stat().st_ino}})
        packet = json.dumps({**json.loads(self.packet), **self.spec["anchor"],
                             "version": 9 if synthetic else 4 if point is None else 5, "role": "publish",
                             "run_id": self.run, "worker_id": self.worker,
                             "allocation_directory": self.spec["allocation_directory"],
                             "journal_directory": self.spec["journal_directory"],
                             "sas_file": self.spec["sas_file"], "crash": frozen,
                             "journal_device": publish_journal.stat().st_dev,
                             "journal_inode": publish_journal.stat().st_ino}).encode()
        initial = Path(self.spec["allocation_directory"], f"grant-{self.worker}.json")
        initial.write_bytes(packet)
        initial.chmod(0o600)
        recovery_stdout, totals = self.recovery_output(point is not None and not synthetic, wrong_marker, synthetic)
        self.binary.write_text(
            f"#!{sys.executable}\n"
            "import hashlib, json, os, pathlib, sys, time, uuid\n"
            "grant = json.load(sys.stdin)\n"
            "role = grant['role']\n"
            "assert sys.argv[1:] == ['azure-crash-' + role + '-worker']\n"
            f"assert grant['expires_unix'] == {int(self.now.timestamp()) + 20}\n"
            "root = pathlib.Path(grant['journal_directory'])\n"
            "run = grant['run_id']\n"
            "path = root / (run + '-' + str(uuid.uuid4()) + '.jsonl')\n"
            "with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), 'w') as journal:\n"
            "    journal.write(json.dumps({'version':1,'event':'run','run_id':run})+'\\n')\n"
            f"    for _ in range({totals['known_mutation_attempts']} if role == 'recover' else {67 if synthetic else 1}):\n"
            "        entry = str(uuid.uuid4())\n"
            "        journal.write(json.dumps({'version':1,'event':'dispatch','id':entry,'method':'PUT',"
            "'path_sha256':'a'*64,'body_bytes':1})+'\\n')\n"
            "        journal.write(json.dumps({'version':1,'event':'outcome','id':entry,'state':'ambiguous',"
            "'status':201})+'\\n')\n"
            "    journal.flush()\n"
            "    os.fsync(journal.fileno())\n"
            "if role == 'publish':\n"
            "    if 'publish_copy' in grant['crash']:\n"
            "        (pathlib.Path(grant['crash']['publish_copy']['directory']) / 'used-copy').touch()\n"
            "    os.write(1, b'READY\\n')\n"
            "    time.sleep(10)\n"
            "else:\n"
            "    p = pathlib.Path(grant['allocation_directory']) / ('crash-proof-'+grant['worker_id']+'.json')\n"
            "    assert hashlib.sha256(p.read_bytes()).hexdigest() == grant['proof_sha256']\n"
            f"    os.write(1, {recovery_stdout!r})\n"
        )
        self.spec["binary_sha256"] = hashlib.sha256(self.binary.read_bytes()).hexdigest()
        with patch("azure_serialized_launch.prepare", return_value=self.prepared), \
             patch("azure_serialized_launch.issue_grant", return_value=packet):
            if expected_error:
                with self.assertRaisesRegex(Inconclusive, expected_error), \
                     patch("azure_serialized_launch.supervise") as supervise:
                    launch(self.spec, lambda: self.now)
                supervise.assert_not_called()
                return
            result = launch(self.spec, lambda: self.now)
        self.assertEqual(result["publish"]["process"], {"state": "killed_at_ready", "returncode": -9})
        self.assertEqual(result["recover"]["process"], {"state": "exited", "returncode": 0})
        if wrong_marker:
            self.assertEqual(result["measurement"], {"state": "inconclusive"})
            return
        self.assertEqual(result["measurement"], {"state": "observed",
                         "stdout_sha256": hashlib.sha256(recovery_stdout).hexdigest(), "recovery": totals})
        self.assertEqual((recover_evidence / "stdout.bin").read_bytes(), recovery_stdout)

    def test_crash_launch_kills_real_publisher_then_seals_and_launches_recovery(self):
        self.exercise_crash_launch()

    def test_hybrid_after_cas_uses_hybrid_recovery_marker(self):
        self.exercise_crash_launch("after-cas")

    def test_hybrid_mid_apply_uses_hybrid_recovery_marker(self):
        self.exercise_crash_launch("mid-apply")

    def test_hybrid_mixed_point_never_spawns(self):
        self.exercise_crash_launch("after-cas", expected_error="differs from selected point")

    def test_hybrid_recovery_cannot_accept_pure_marker(self):
        self.exercise_crash_launch("mid-apply", wrong_marker=True)

    def test_synthetic_replay_kills_publisher_and_verifies_recovery_marker(self):
        self.exercise_crash_launch("synthetic-replay")
        claims = Path(self.spec["crash"]["publish_copy"]["directory"])
        self.assertTrue((claims / "used-copy").is_file())

    def test_synthetic_replay_refuses_older_marker(self):
        self.exercise_crash_launch("synthetic-replay", wrong_marker=True)

    def test_synthetic_replay_recovery_rejects_bad_cut_value_copy_and_overreported_journal(self):
        output, totals = self.recovery_output(synthetic=True)
        limits = {"recover": {"attempts": 13, "body_bytes": 8}, "point": "synthetic-replay"}
        journal = {"state": "unresolved", "files": 1, "attempts": 6, "unresolved": 6}
        self.assertEqual(validate_recovery_output(output, limits, journal, 1), totals)
        for before, after in ((b"resumed=27", b"resumed=26"), (b"completed=32", b"completed=33"),
                              (b"writable=37", b"writable=38"), (b"copied_logical_bytes=0", b"copied_logical_bytes=1"),
                              (b"class=copy attempts=0 request_body_declared_bytes=0 status_2xx=0",
                               b"class=copy attempts=1 request_body_declared_bytes=0 status_2xx=1")):
            with self.subTest(field=before), self.assertRaises(Inconclusive):
                validate_recovery_output(output.replace(before, after, 1), limits, journal, 1)
        with self.assertRaisesRegex(Inconclusive, "journal does not cover"):
            validate_recovery_output(output, limits, {**journal, "attempts": 14, "unresolved": 14}, 1)
        with self.assertRaisesRegex(Inconclusive, "trailing delta reads"):
            validate_recovery_output(output.replace(b"attempts=5", b"attempts=4", 1).replace(
                b"status_2xx=5", b"status_2xx=4", 1), limits, journal, 1)
        for phase, required in (("advance", 5), ("verify", 1)):
            prefix = f"RECOVERY {phase} HTTP_CLASS class=put attempts=".encode()
            lines = output.splitlines(keepends=True)
            index = next(index for index, line in enumerate(lines) if line.startswith(prefix))
            lines[index] = lines[index].replace(prefix + str(required).encode(),
                                                prefix + str(required - 1).encode()).replace(
                f"status_2xx={required} ".encode(), f"status_2xx={required - 1} ".encode())
            with self.subTest(phase=phase), self.assertRaisesRegex(Inconclusive, "writable verification PUTs"):
                validate_recovery_output(b"".join(lines), limits, journal, 1)

    def test_hybrid_copy_alias_rejected_before_live_preparation(self):
        claims = self.root / self.run
        claims.mkdir(mode=0o700)
        recovery = self.root / "recovery"
        recovery.mkdir(mode=0o700)
        limits = {"attempts": 10, "body_bytes": 64}
        self.spec["crash"] = {"publish": limits, "recover": limits, "journal_directory": str(recovery),
                              "evidence_directory": self.spec["evidence_directory"], "point": "mid-apply",
                              "recover_copy": {"directory": str(claims), "max_bytes": 4096}}
        self.spec["evidence_directory"] = str(claims)
        with patch("azure_serialized_launch.prepare") as prepare, \
             self.assertRaisesRegex(Inconclusive, "directories must be separate"):
            launch(self.spec, lambda: self.now)
        prepare.assert_not_called()

    def test_crash_never_seals_after_incidental_kill_or_expired_budget(self):
        failed = {"process": {"state": "signaled", "returncode": -9}}
        ready = {"process": {"state": "killed_at_ready", "returncode": -9}}
        self.spec["crash"] = {"journal_directory": "unused", "evidence_directory": "unused"}
        expiry = int(self.now.timestamp()) + 20
        for writer, clock in ((failed, (0, 0)), (ready, (0, 0, 21))):
            with self.subTest(writer=writer), \
                 patch("azure_serialized_launch.time.monotonic", side_effect=clock), \
                 patch("azure_serialized_launch.supervise", return_value=writer) as spawn, \
                 patch("azure_serialized_launch.captured_stdout", return_value=b"READY\n"), \
                 patch("azure_serialized_launch.seal_crash_recovery") as seal:
                result = launch_crash(self.spec, b"publisher", lambda: self.now, lambda: None, expiry)
            self.assertEqual(result, {"publish": writer, "measurement": {"state": "inconclusive"}})
            spawn.assert_called_once()
            seal.assert_not_called()

    def test_wrong_or_incomplete_suite_fail_closed(self):
        for changed in (
            self.output.split(b"AZURE-METADATA-SUITE")[0],
            self.output.replace(b"result=preserved", b"result=overwritten"),
            self.output.replace(b"outcome_a=absent", b"outcome_a=present"),
            self.output.replace(b"round=8", b"round=7"),
            self.output.replace(b"put_attempts=42", b"put_attempts=41"),
            self.output.replace(b"get_consumed_bytes=178", b"get_consumed_bytes=177"),
        ):
            with self.subTest(changed=changed[-150:]), self.assertRaises((AssertionError, Inconclusive)):
                validate_metadata_output(changed)

    def test_unjournaled_or_extra_write_cannot_pass(self):
        for writes in (42, 44):
            with self.subTest(writes=writes):
                self.binary.write_bytes(self.binary.read_bytes().replace(b"range(43)", f"range({writes})".encode()))
                self.spec["binary_sha256"] = hashlib.sha256(self.binary.read_bytes()).hexdigest()
                with patch("azure_serialized_launch.prepare", return_value=self.prepared), \
                     patch("azure_serialized_launch.issue_grant", return_value=self.packet):
                    result = launch(self.spec, lambda: self.now)
                self.assertEqual(result["process"]["state"], "exited")
                self.assertEqual(result["journal"]["attempts"], writes)
                self.assertEqual(result["measurement"], {"state": "inconclusive"})
                self.binary.write_bytes(self.binary.read_bytes().replace(f"range({writes})".encode(), b"range(43)"))
                for name in ("journal", "evidence"):
                    for file in (self.root / name).iterdir():
                        file.unlink()

    def test_refusal_changed_binary_and_expired_grant_never_spawn(self):
        options = (("refused", Inconclusive("no billing rows")), ("changed", None), ("expired", None))
        for name, error in options:
            with self.subTest(name=name), \
                 patch("azure_serialized_launch.prepare", return_value=self.prepared, side_effect=error), \
                 patch("azure_serialized_launch.issue_grant") as issue, patch("azure_serialized_launch.supervise") as spawn:
                if name == "changed":
                    def changed(*args, **kwargs):
                        self.binary.write_bytes(self.binary.read_bytes() + b"\n")
                        return self.prepared
                    with patch("azure_serialized_launch.prepare", side_effect=changed):
                        with self.assertRaises(Inconclusive):
                            launch(self.spec, lambda: self.now)
                    self.binary.write_bytes(self.binary.read_bytes()[:-1])
                else:
                    issue.return_value = b'{"expires_unix":1}'
                    with self.assertRaises(Inconclusive):
                        launch(self.spec, lambda: self.now)
                if name != "expired":
                    issue.assert_not_called()
                spawn.assert_not_called()
