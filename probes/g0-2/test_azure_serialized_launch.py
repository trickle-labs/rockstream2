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

from azure_preflight import Inconclusive
from azure_serialized_launch import launch, validate_layout_output, validate_metadata_output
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
        for kind in ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other"):
            count = 13 if kind == "put" else int(kind in ("get", "head", "copy"))
            rejected = int(kind == "put")
            records.append((f"LAYOUT HTTP_CLASS class={kind} attempts={count + rejected} request_body_declared_bytes=0 "
                            f"status_2xx={count} status_4xx={rejected} status_5xx=0 status_other=0 transport_errors=0 "
                            "response_content_length_advertised_bytes=0 response_body_consumed_bytes=0 "
                            "response_body_errors=0 response_length_unknown=0\n").encode())
        return b"".join(records) + b"AZURE-LAYOUT-COMPARED copies=1 logical_bytes=17\n"

    def test_layout_uses_exact_private_v3_handoff_and_checks_success(self):
        claims = self.root / self.run
        claims.mkdir(mode=0o700)
        self.spec["copy"] = {"directory": str(claims), "max_bytes": 17}
        output = self.layout_output()
        program = self.binary.read_bytes().replace(b"azure-serialized-worker", b"azure-layout-worker")
        program = program.replace(repr(self.output).encode(), repr(output).encode())
        self.binary.write_bytes(program)
        self.spec["binary_sha256"] = hashlib.sha256(program).hexdigest()
        packet = json.dumps({**json.loads(self.packet), "version": 3, "copy": self.spec["copy"]}).encode()
        with patch("azure_serialized_launch.prepare", return_value=self.prepared), \
             patch("azure_serialized_launch.issue_grant", return_value=packet) as issue:
            result = launch(self.spec, lambda: self.now)
        self.assertEqual(issue.call_args.kwargs["copy"], self.spec["copy"])
        self.assertEqual(result["measurement"], {
            "state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest()})

    def test_layout_output_requires_complete_ordered_rows_and_positive_bounded_copy(self):
        output = self.layout_output()
        self.assertEqual(validate_layout_output(output, 17), 15)
        for changed in (
            output.replace(b"class=get", b"class=head", 1),
            output.replace(b"copies=1", b"copies=0"),
            output.replace(b"copies=1", b"copies=2"),
            output.replace(b"class=put attempts=14", b"class=put attempts=15"),
            output.replace(b"class=put attempts=14", b"class=put attempts=13").replace(b"status_2xx=13", b"status_2xx=12"),
            output.replace(b"status_2xx=1", b"status_2xx=0"),
            output.replace(b"logical_bytes=17", b"logical_bytes=18"),
            output.replace(b"logical_bytes=17", b"logical_bytes=0"),
            output.replace(b"logical_bytes=17", b"logical_bytes=18446744073709551616"),
            output.replace(b"copies=1 ", b"copies=1  "),
            output[:-1],
        ):
            with self.subTest(changed=changed[-120:]), self.assertRaises((Inconclusive, ValueError)):
                validate_layout_output(changed, 17)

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
