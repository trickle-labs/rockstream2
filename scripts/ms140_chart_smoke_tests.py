#!/usr/bin/env python3
"""Offline contract tests for the bounded MS-140 G2 chart smoke."""
from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MethodType

import ms140_chart_smoke as smoke


def owner_pod(identity: smoke.OwnerIdentity, state=None, resource_version="9876"):
    return {
        "metadata": {"uid": identity.pod_uid, "resourceVersion": resource_version},
        "spec": {"nodeName": identity.node},
        "status": {"containerStatuses": [{
            "name": "rockstream",
            "containerID": identity.container_id,
            "restartCount": identity.restart_count,
            "state": state or {"running": {"startedAt": "now"}},
        }]},
    }


def watch_event(kind, identity, state, *, uid=None, node=None, container=None, restarts=None,
                name="release-0"):
    pod = owner_pod(identity, state)
    pod["metadata"]["name"] = name
    if uid is not None:
        pod["metadata"]["uid"] = uid
    if node is not None:
        pod["spec"]["nodeName"] = node
    app = pod["status"]["containerStatuses"][0]
    if container is not None:
        app["containerID"] = container
    if restarts is not None:
        app["restartCount"] = restarts
    return json.dumps({"type": kind, "object": pod}).encode()


def bare_runner(results: Path, seconds: float = 10.0) -> smoke.Run:
    runner = smoke.Run.__new__(smoke.Run)
    runner.results = results
    deadline = smoke.time.monotonic() + seconds
    runner.task_deadline = deadline
    runner.work_deadline = deadline
    runner.cleanup_mode = False
    runner.operator_env = None
    runner.kubeconfig = results / "kubeconfig"
    runner.tokens = results / "tokens"
    runner.secrets = []
    runner.command_count = 0
    runner.work_command_count = 0
    runner.safety_command_count = 0
    runner.port_forward_count = 0
    runner.inventory_calls = 0
    runner.progress_queries = 0
    runner.driver_phases = []
    runner.total_log_bytes = 0
    runner.work_log_bytes = 0
    runner.safety_log_bytes = 0
    runner.isolated_env = MethodType(lambda self, **kwargs: {"PATH": smoke.os.environ.get("PATH", "")}, runner)
    return runner


class SmokeTests(unittest.TestCase):
    def test_candidate_requires_index_manifest_and_config_digests(self):
        digest = "sha256:" + "a" * 64
        config_digest = "sha256:" + "c" * 64
        manifest_digest = "sha256:" + "d" * 64
        candidate = smoke.candidate_from_inputs(
            "g2-new-arm64", "b" * 40, digest, manifest_digest, config_digest,
        )
        self.assertEqual(candidate.reference, "rockstream2:g2-new-arm64")
        self.assertEqual(candidate.revision, "b" * 40)
        self.assertEqual(candidate.manifest_digest, manifest_digest)
        self.assertEqual(candidate.config_digest, config_digest)
        for args in (
            ("bad tag", "b" * 40, digest, manifest_digest, config_digest),
            ("g2", "b" * 39, digest, manifest_digest, config_digest),
            ("g2", "b" * 40, "sha256:short", manifest_digest, config_digest),
            ("g2", "b" * 40, digest, "sha256:short", config_digest),
            ("g2", "b" * 40, digest, manifest_digest, "sha256:short"),
        ):
            with self.assertRaises(smoke.SmokeError):
                smoke.candidate_from_inputs(*args)

    def test_candidate_image_identity_binds_platform_index_manifest_and_revision(self):
        candidate = {
            "Os": "linux",
            "Architecture": "arm64",
            "Id": "sha256:" + "d" * 64,
            "RepoDigests": ["rockstream2@sha256:" + "a" * 64],
            "Config": {"Labels": {"org.opencontainers.image.revision": "b" * 40}},
        }
        smoke.image_identity(
            json.dumps([candidate]), platform_name="linux/arm64",
            digest="sha256:" + "a" * 64, manifest_digest="sha256:" + "d" * 64,
            revision="b" * 40,
        )
        for kwargs in (
            {"platform_name": "linux/amd64"},
            {"digest": "sha256:" + "d" * 64},
            {"manifest_digest": "sha256:" + "c" * 64},
            {"revision": "d" * 40},
        ):
            with self.assertRaises(smoke.SmokeError):
                smoke.image_identity(json.dumps([candidate]), **kwargs)

    def test_status_image_requires_exact_normalized_name_and_config_digest(self):
        candidate = smoke.candidate_from_inputs(
            "ms140-292cdd65-feqyi", "d" * 40, "sha256:" + "a" * 64,
            "sha256:" + "c" * 64, "sha256:" + "b" * 64,
        )
        status = {
            "image": "docker.io/library/rockstream2:ms140-292cdd65-feqyi",
            "imageID": "sha256:" + "b" * 64,
        }
        self.assertTrue(smoke.image_status_matches(status, candidate))
        status["imageID"] = "sha256:" + "c" * 64
        self.assertFalse(smoke.image_status_matches(status, candidate))
        status["imageID"] = candidate.config_digest
        status["image"] = candidate.reference
        self.assertFalse(smoke.image_status_matches(status, candidate))

    def test_command_enforces_combined_output_limit_and_reaps_process_groups(self):
        cases = (
            ("stdout", f"sys.stdout.buffer.write(b'x'*{smoke.MAX_COMMAND_OUTPUT + 1});sys.stdout.flush()"),
            ("stderr", f"sys.stderr.buffer.write(b'y'*{smoke.MAX_COMMAND_OUTPUT + 1});sys.stderr.flush()"),
            ("combined", f"sys.stdout.buffer.write(b'x'*{smoke.MAX_COMMAND_OUTPUT // 2});sys.stdout.flush();"
                          f"sys.stderr.buffer.write(b'y'*{smoke.MAX_COMMAND_OUTPUT // 2 + 1});sys.stderr.flush()"),
        )
        real_popen = smoke.subprocess.Popen
        for label, writes in cases:
            with self.subTest(stream=label), tempfile.TemporaryDirectory(prefix="ms140-command-cap-") as temp:
                runner = bare_runner(Path(temp))
                processes = []

                def recording_popen(*args, **kwargs):
                    process = real_popen(*args, **kwargs)
                    processes.append(process)
                    return process

                code = f"import sys,time;{writes};time.sleep(30)"
                with unittest.mock.patch.object(smoke.subprocess, "Popen", side_effect=recording_popen):
                    with self.assertRaisesRegex(smoke.SmokeError, "1 MiB combined"):
                        runner.command(label, [smoke.sys.executable, "-c", code],
                                       timeout=5, env={})
                self.assertEqual(len(processes), 1)
                self.assertIsNotNone(processes[0].returncode)
                self.assertLess((Path(temp) / f"{label}-output-limit.log").stat().st_size, 256)

    def test_command_requires_isolated_environment_when_none_is_passed(self):
        with tempfile.TemporaryDirectory(prefix="ms140-command-env-") as temp:
            runner = bare_runner(Path(temp))
            with self.assertRaisesRegex(smoke.SmokeError, "isolated operator environment"):
                runner.command("no-env", [smoke.sys.executable, "-c", "pass"])

    def test_preflight_sets_isolated_environment_before_version_and_git(self):
        with tempfile.TemporaryDirectory(prefix="ms140-preflight-env-") as temp:
            runner = bare_runner(Path(temp))
            isolated = {"HOME": str(Path(temp) / "tool-home"), "KUBECONFIG": str(Path(temp) / "kubeconfig")}
            runner.isolated_env = MethodType(lambda self, **kwargs: dict(isolated), runner)
            events = []

            def fake_command(self, label, argv, **kwargs):
                if self.operator_env != isolated:
                    raise AssertionError("preflight command did not receive isolated environment")
                events.append(label)
                return subprocess.CompletedProcess(argv, 0, b"k3d version v5.9.0", b"")

            def fake_source(self, candidate):
                if self.operator_env != isolated:
                    raise AssertionError("source checks did not receive isolated environment")
                events.append("source")

            runner.command = MethodType(fake_command, runner)
            runner.verify_candidate_source = MethodType(fake_source, runner)
            runner.verify_image = MethodType(lambda self, *args, **kwargs: {"Id": "local"}, runner)
            candidate = smoke.candidate_from_inputs(
                "tag", "a" * 40, "sha256:" + "b" * 64,
                "sha256:" + "c" * 64, "sha256:" + "d" * 64,
            )
            with unittest.mock.patch.object(smoke.shutil, "which", return_value="/bin/tool"):
                with unittest.mock.patch.object(smoke.platform, "machine", return_value="arm64"):
                    runner.verify_tooling(candidate)
            self.assertEqual(events[:2], ["k3d-version", "source"])

    def test_port_forward_partial_line_obeys_short_monotonic_deadline(self):
        with tempfile.TemporaryDirectory(prefix="ms140-forward-partial-") as temp:
            runner = bare_runner(Path(temp), seconds=0.3)
            real_popen = smoke.subprocess.Popen
            real_read = smoke.os.read
            processes = []
            read_chunks = []

            class FakeSocket:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return None

                def bind(self, address):
                    pass

                def getsockname(self):
                    return ("127.0.0.1", 45678)

            def recording_popen(argv, **kwargs):
                process = real_popen(
                    [smoke.sys.executable, "-c",
                     "import sys,time;sys.stdout.write('Forwarding from 127.0.0.1:');"
                     "sys.stdout.flush();time.sleep(30)"],
                    **kwargs,
                )
                processes.append(process)
                return process

            def recording_read(fd, size):
                chunk = real_read(fd, size)
                read_chunks.append(chunk)
                return chunk

            started = smoke.time.monotonic()
            with unittest.mock.patch.object(smoke.subprocess, "Popen", side_effect=recording_popen):
                with unittest.mock.patch.object(smoke.socket, "socket", return_value=FakeSocket()):
                    with unittest.mock.patch.object(smoke.os, "read", side_effect=recording_read):
                        with self.assertRaisesRegex(smoke.SmokeError, "before timeout"):
                            runner.port_forward("ctx", "ns", "pod", 55432, "partial")
            self.assertLess(smoke.time.monotonic() - started, 2)
            self.assertTrue(any(b"Forwarding from 127.0.0.1:" in chunk for chunk in read_chunks))
            self.assertEqual(len(processes), 1)
            self.assertIsNotNone(processes[0].returncode)

    def test_port_forward_output_limit_reaps_owned_process_group(self):
        with tempfile.TemporaryDirectory(prefix="ms140-forward-cap-") as temp:
            runner = bare_runner(Path(temp))
            real_popen = smoke.subprocess.Popen
            processes = []

            class FakeSocket:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return None

                def bind(self, address):
                    pass

                def getsockname(self):
                    return ("127.0.0.1", 45680)

            def recording_popen(argv, **kwargs):
                process = real_popen(
                    [smoke.sys.executable, "-c",
                     f"import sys,time;sys.stdout.buffer.write(b'x'*{smoke.MAX_COMMAND_OUTPUT + 1});"
                     "sys.stdout.flush();time.sleep(30)"],
                    **kwargs,
                )
                processes.append(process)
                return process

            with unittest.mock.patch.object(smoke.subprocess, "Popen", side_effect=recording_popen):
                with unittest.mock.patch.object(smoke.socket, "socket", return_value=FakeSocket()):
                    with self.assertRaisesRegex(smoke.SmokeError, "1 MiB port-forward output"):
                        runner.port_forward("ctx", "ns", "pod", 55432, "over-limit")
            self.assertEqual(len(processes), 1)
            self.assertIsNotNone(processes[0].returncode)

    def test_port_forward_logging_failure_reaps_owned_process_group(self):
        with tempfile.TemporaryDirectory(prefix="ms140-forward-log-") as temp:
            runner = bare_runner(Path(temp))
            real_popen = smoke.subprocess.Popen
            processes = []

            class FakeSocket:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return None

                def bind(self, address):
                    pass

                def getsockname(self):
                    return ("127.0.0.1", 45679)

            def recording_popen(argv, **kwargs):
                local, remote = argv[-1].split(":")
                line = f"Forwarding from 127.0.0.1:{local} -> {remote}\n"
                process = real_popen(
                    [smoke.sys.executable, "-c",
                     f"import sys,time;sys.stdout.write({line!r});sys.stdout.flush();time.sleep(30)"],
                    **kwargs,
                )
                processes.append(process)
                return process

            def fail_log(self, *args, **kwargs):
                raise OSError("synthetic log write failure")

            runner._log = MethodType(fail_log, runner)
            with unittest.mock.patch.object(smoke.subprocess, "Popen", side_effect=recording_popen):
                with unittest.mock.patch.object(smoke.socket, "socket", return_value=FakeSocket()):
                    with self.assertRaisesRegex(OSError, "synthetic log write failure"):
                        runner.port_forward("ctx", "ns", "pod", 55432, "logging")
            self.assertEqual(len(processes), 1)
            self.assertIsNotNone(processes[0].returncode)

    def test_inventory_setup_failures_stop_forward_and_remove_config(self):
        with tempfile.TemporaryDirectory(prefix="ms140-inventory-setup-") as temp:
            runner = bare_runner(Path(temp))
            forwards = []
            stopped = []

            def fake_port_forward(self, *args):
                forward = object()
                forwards.append(forward)
                return forward, 19000

            runner.port_forward = MethodType(fake_port_forward, runner)
            runner.stop_forward = MethodType(lambda self, forward: stopped.append(forward), runner)
            runner.command = MethodType(
                lambda self, *args, **kwargs: self.fail("inventory command must not run after setup failure"),
                runner,
            )
            real_chmod = Path.chmod
            for failure in ("write", "chmod"):
                config = runner.results / "silo-curl.conf"
                config.unlink(missing_ok=True)
                if failure == "write":
                    patcher = unittest.mock.patch.object(Path, "write_text", side_effect=OSError("write failed"))
                else:
                    def fail_config_chmod(path, mode, *args, **kwargs):
                        if path == config:
                            raise OSError("chmod failed")
                        return real_chmod(path, mode, *args, **kwargs)
                    patcher = unittest.mock.patch.object(Path, "chmod", fail_config_chmod)
                with self.subTest(failure=failure), patcher:
                    with self.assertRaises(OSError):
                        runner.inventory("ctx", "ns", "pod", "bucket", failure)
                self.assertEqual(len(forwards), len(stopped))
                self.assertFalse(config.exists())

    def test_driver_environment_setup_failure_stops_forward(self):
        with tempfile.TemporaryDirectory(prefix="ms140-driver-setup-") as temp:
            runner = bare_runner(Path(temp))
            forwards = []
            stopped = []
            runner.driver_phases = []
            runner.port_forward = MethodType(
                lambda self, *args: (forwards.append(object()) or forwards[-1], 55432), runner,
            )
            runner.stop_forward = MethodType(lambda self, forward: stopped.append(forward), runner)
            runner.cargo_env = MethodType(
                lambda self: (_ for _ in ()).throw(OSError("synthetic cargo env failure")), runner,
            )
            with self.assertRaisesRegex(OSError, "synthetic cargo env failure"):
                runner.run_driver("write", "ctx", "ns", "pod")
            self.assertEqual(stopped, forwards)

    def test_task_password_bytes_match_pgpass_and_w1g_driver_trim(self):
        with tempfile.TemporaryDirectory(prefix="ms140-password-test-") as temp:
            root = Path(temp)
            runner = smoke.Run.__new__(smoke.Run)
            runner.password = root / "password"
            runner.pgpass = root / "pgpass"
            runner.secrets = [smoke.TEST_PASSWORD]
            runner.progress_queries = 0
            runner.isolated_env = MethodType(lambda self: {}, runner)
            forwards = []
            stopped = []

            def fake_port_forward(self, *args):
                forward = object()
                forwards.append(forward)
                return forward, 55432

            runner.port_forward = MethodType(fake_port_forward, runner)
            runner.stop_forward = MethodType(lambda self, forward: stopped.append(forward), runner)
            observed = {}
            row = b"0|0|0|2||||f|12|1|0|20|33\n"

            def fake_command(self, label, argv, **kwargs):
                pgpass_path = Path(kwargs["env"]["PGPASSFILE"])
                observed["pgpass"] = pgpass_path.read_bytes()
                observed["pgpass_mode"] = pgpass_path.stat().st_mode & 0o777
                return subprocess.CompletedProcess(argv, 0, row, b"")

            runner.command = MethodType(fake_command, runner)
            with unittest.mock.patch.object(smoke.secrets, "token_urlsafe", return_value="x" * 43):
                runner.write_task_password()
            mounted = runner.password.read_bytes()
            self.assertEqual(mounted, b"x" * smoke.TASK_PASSWORD_BYTES)
            self.assertEqual(runner.password.stat().st_mode & 0o777, 0o600)
            self.assertEqual(runner.read_task_password().encode("ascii"), mounted)
            self.assertEqual(runner.progress("ctx", "ns", "pod", "progress"), row.decode().strip())
            fields = observed["pgpass"].rstrip(b"\r\n").split(b":", 4)
            self.assertEqual(len(fields), 5)
            pgpass_password = fields[4]
            driver_trim = mounted.decode("ascii").rstrip("\r\n").encode("ascii")
            self.assertEqual(pgpass_password, mounted)
            self.assertEqual(pgpass_password, driver_trim)
            self.assertEqual(observed["pgpass_mode"], 0o600)
            self.assertEqual(stopped, forwards)
            legacy_mounted = mounted + b"\n"
            self.assertNotEqual(legacy_mounted, pgpass_password)
            self.assertEqual(legacy_mounted.decode("ascii").rstrip("\r\n").encode(), pgpass_password)
            runner.password.write_bytes(legacy_mounted)
            with self.assertRaises(smoke.SmokeError):
                runner.progress("ctx", "ns", "pod", "malformed-password")
            self.assertEqual(len(forwards), 2)
            self.assertEqual(stopped, forwards)
            self.assertEqual(runner.pgpass.exists(), False)
            runner.password.write_bytes(mounted)
            with unittest.mock.patch.object(Path, "write_text", side_effect=PermissionError):
                with self.assertRaises(PermissionError):
                    runner.progress("ctx", "ns", "pod", "pgpass-write-failure")
            self.assertEqual(len(forwards), 3)
            self.assertEqual(stopped, forwards)
            self.assertEqual(runner.pgpass.exists(), False)
            self.assertEqual(observed["pgpass"], b"127.0.0.1:55432:rockstream:rockstream_local:" + mounted + b"\n")

    def test_task_password_rejects_generated_newline(self):
        with tempfile.TemporaryDirectory(prefix="ms140-password-reject-") as temp:
            runner = smoke.Run.__new__(smoke.Run)
            runner.password = Path(temp) / "password"
            runner.secrets = []
            with unittest.mock.patch.object(smoke.secrets, "token_urlsafe",
                                            return_value="x" * 43 + "\n"):
                with self.assertRaises(smoke.SmokeError):
                    runner.write_task_password()
            self.assertFalse(runner.password.exists())

    def test_inventory_accepts_nonempty_idle_bucket_and_is_bounded(self):
        listing = (
            b"<ListBucketResult><IsTruncated>false</IsTruncated>"
            b"<Contents><Key>meta/a</Key><Size>3</Size><ETag>one</ETag></Contents>"
            b"<Contents><Key>meta/b</Key><Size>5</Size><ETag>two</ETag></Contents>"
            b"</ListBucketResult>"
        )
        result = smoke.parse_inventory(listing)
        self.assertEqual(result.objects, (("meta/a", 3, "one"), ("meta/b", 5, "two")))
        self.assertEqual(result.total_bytes, 8)
        self.assertEqual(len(result.digest), 64)
        with self.assertRaises(smoke.SmokeError):
            smoke.parse_inventory(listing.replace(b"false", b"true"))
        with self.assertRaises(smoke.SmokeError):
            smoke.parse_inventory(b"x" * (smoke.MAX_INVENTORY_BYTES + 1))
        many = b"<ListBucketResult><IsTruncated>false</IsTruncated>" + (
            b"<Contents><Key>a</Key><Size>1</Size></Contents>" * 33
        ) + b"</ListBucketResult>"
        with self.assertRaises(smoke.SmokeError):
            smoke.parse_inventory(many)

    def test_owner_identity_rejects_missing_node_container_and_restart(self):
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        pod = owner_pod(identity)
        self.assertEqual(smoke.owner_identity(pod), identity)
        self.assertTrue(smoke.owner_matches(pod, identity))
        missing_id = json.loads(json.dumps(pod))
        del missing_id["status"]["containerStatuses"][0]["containerID"]
        self.assertFalse(smoke.owner_matches(missing_id, identity))
        missing_node = json.loads(json.dumps(pod))
        del missing_node["spec"]["nodeName"]
        self.assertFalse(smoke.owner_matches(missing_node, identity))
        restarted = json.loads(json.dumps(pod))
        restarted["status"]["containerStatuses"][0]["restartCount"] = 1
        self.assertFalse(smoke.owner_matches(restarted, identity))

    def test_ready_capture_preserves_owner_identity_before_image_mismatch(self):
        runner = smoke.Run.__new__(smoke.Run)
        runner.owner = None
        runner.candidate_image = {"Id": "sha256:" + "c" * 64}
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        candidate = smoke.Candidate(
            "tag", "d" * 40, "sha256:" + "a" * 64,
            "sha256:" + "b" * 64, "sha256:" + "c" * 64,
        )
        pod = owner_pod(identity)
        pod["spec"].update({
            "securityContext": {"runAsUser": 10001, "runAsGroup": 10001},
            "containers": [{
                "name": "rockstream", "image": candidate.reference,
                "imagePullPolicy": "Never", "resources": {"limits": {"memory": "512Mi"}},
                "env": [{"name": "HOME", "value": "/tmp"}],
            }],
            "initContainers": [
                {"name": "silo", "image": smoke.SILO_IMAGE, "imagePullPolicy": "IfNotPresent",
                 "resources": {"limits": {"memory": "256Mi"}}},
                {"name": "silo-bucket", "image": smoke.CURL_IMAGE,
                 "imagePullPolicy": "IfNotPresent", "resources": {"limits": {"memory": "64Mi"}},
                 "args": ["curl --silent --show-error --max-time 5 PUT; "
                          "curl --silent --show-error --max-time 5 GET"]},
            ],
        })
        pod["status"]["initContainerStatuses"] = [
            {"name": "silo-bucket", "restartCount": 0,
             "state": {"terminated": {"exitCode": 0}}},
            {"name": "silo", "restartCount": 0},
        ]
        pod["status"]["containerStatuses"][0]["image"] = "docker.io/library/rockstream2:wrong-tag"
        runner.wait_for_pod = MethodType(lambda self, *args: None, runner)
        runner.kubectl = MethodType(
            lambda self, *args, **kwargs: subprocess.CompletedProcess([], 0, b"", b""), runner,
        )
        runner.pod_json = MethodType(lambda self, *args, **kwargs: pod, runner)
        with self.assertRaises(smoke.SmokeError):
            runner.assert_ready("ctx", "ns", "pod", "ready", candidate)
        self.assertEqual(runner.owner, identity)

    def test_historical_watch_requires_exact_terminal_and_deletion_events(self):
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        running = {"running": {"startedAt": "now"}}
        terminated = {"terminated": {"exitCode": 0, "reason": "Completed", "finishedAt": "now"}}
        stream = b"\n".join((
            watch_event("MODIFIED", identity, running),
            watch_event("MODIFIED", identity, terminated),
            watch_event("DELETED", identity, terminated),
        ))
        evidence = smoke.parse_terminal_watch(stream, identity, "release-0")
        self.assertEqual(evidence["pod_uid"], identity.pod_uid)
        self.assertEqual(evidence["exit_code"], 0)
        self.assertEqual(evidence["watch_events"], 3)
        supplied_exact_id = {"terminated": {
            "exitCode": 0, "reason": "Completed", "containerID": identity.container_id,
        }}
        exact_id_stream = b"\n".join((
            watch_event("MODIFIED", identity, supplied_exact_id),
            watch_event("DELETED", identity, supplied_exact_id),
        ))
        self.assertEqual(smoke.parse_terminal_watch(exact_id_stream, identity)["exit_code"], 0)
        contradictory_id_stream = b"\n".join((
            watch_event("MODIFIED", identity, {"terminated": {
                "exitCode": 0, "reason": "Completed", "containerID": "containerd://other",
            }}),
            watch_event("DELETED", identity, {"terminated": {
                "exitCode": 0, "reason": "Completed", "containerID": "containerd://other",
            }}),
        ))
        with self.assertRaises(smoke.SmokeError):
            smoke.parse_terminal_watch(contradictory_id_stream, identity)
        invalid = (
            b"\n".join((
                watch_event("MODIFIED", identity, running, uid="other"),
                watch_event("DELETED", identity, terminated),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, running, name="other"),
                watch_event("DELETED", identity, terminated),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, running, node="other"),
                watch_event("DELETED", identity, terminated),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, running, container="containerd://other"),
                watch_event("DELETED", identity, terminated),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, running, restarts=1),
                watch_event("DELETED", identity, terminated),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, running),
                watch_event("DELETED", identity, running),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, running),
                watch_event("MODIFIED", identity, terminated),
            )),
            b"\n".join((
                watch_event("MODIFIED", identity, terminated),
                watch_event("DELETED", identity, running),
            )),
            b'{"type":"ERROR","object":{"code":410}}',
            b'{"type":"MODIFIED","object":{"metadata":null,"spec":{},"status":{}}}',
            b'{"type":"MODIFIED","object":{"metadata":{},"spec":{},"status":{"containerStatuses":null}}}',
            b"not-json",
            b"\n".join((
                watch_event("DELETED", identity, terminated),
                watch_event("MODIFIED", identity, terminated),
            )),
        )
        for raw in invalid:
            with self.subTest(raw=raw[:40]), self.assertRaises(smoke.SmokeError):
                smoke.parse_terminal_watch(raw, identity, "release-0")

    def test_graceful_stop_replays_pre_scale_resource_version_and_checks_empty_lists(self):
        class FakeRun(smoke.Run):
            @property
            def deadline(self):
                return 10**20

        runner = FakeRun.__new__(FakeRun)
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        runner.pod_json = MethodType(lambda self, *args, **kwargs: owner_pod(identity), runner)
        calls = []
        watch_evidence = {
            "pod_uid": identity.pod_uid, "node": identity.node,
            "container_id": identity.container_id, "restart_count": 0,
            "exit_code": 0, "reason": "Completed",
        }

        def fake_kubectl(self, context, namespace, args, label, **kwargs):
            calls.append((args, label, kwargs))
            if args[:2] == ["get", "pods"]:
                return subprocess.CompletedProcess(args, 0, b'{"items":[]}', b"")
            return subprocess.CompletedProcess(args, 0, b"", b"")

        runner.kubectl = MethodType(fake_kubectl, runner)
        watched = []
        runner.historical_terminal_watch = MethodType(
            lambda self, context, namespace, pod, rv, owner, label, **kwargs: (
                watched.append((pod, rv, owner, label)) or watch_evidence
            ),
            runner,
        )
        self.assertTrue(runner.graceful_stop("ctx", "ns", "release", "stop", identity))
        self.assertEqual(sum(label.endswith("pods-before-watch") for _, label, _ in calls), 1)
        self.assertEqual(sum(label.endswith("pods-after-watch") for _, label, _ in calls), 1)
        self.assertTrue(all(kwargs.get("timeout") == smoke.STOP_POD_LIST_TIMEOUT
                            for args, label, kwargs in calls if args[:2] == ["get", "pods"]))
        self.assertTrue(any("get" in args and "pods" in args for args, _, _ in calls))
        self.assertTrue(any(label.endswith("absence-poll-1") for _, label, _ in calls))
        self.assertEqual(watched, [("release-0", "9876", identity, "stop")])

    def test_historical_watch_uses_pre_scale_resource_version_and_redacts_output(self):
        runner = smoke.Run.__new__(smoke.Run)
        runner.results = Path("/private/tmp/ms140-watch-test")
        runner.termination_evidence = []
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        event = b"\n".join((
            watch_event("MODIFIED", identity,
                        {"terminated": {"exitCode": 0, "reason": "Completed"}}),
            watch_event("DELETED", identity,
                        {"terminated": {"exitCode": 0, "reason": "Completed"}}),
        ))
        calls = []
        runner.kubectl = MethodType(
            lambda self, context, namespace, args, label, **kwargs: (
                calls.append((context, namespace, args, label, kwargs))
                or subprocess.CompletedProcess(args, 0, event, b"")),
            runner,
        )
        with unittest.mock.patch.object(Path, "write_text", return_value=1):
            evidence = runner.historical_terminal_watch(
                "ctx", "ns one", "release-0", "9876/7", identity, "stop",
            )
        self.assertEqual(evidence["exit_code"], 0)
        _, namespace, args, _, kwargs = calls[0]
        self.assertIsNone(namespace)
        self.assertIn("resourceVersion=9876%2F7", args[-1])
        self.assertIn("fieldSelector=metadata.name%3Drelease-0", args[-1])
        self.assertIn("/namespaces/ns%20one/pods?watch=1&timeoutSeconds=3", args[-1])
        self.assertTrue(kwargs["sensitive_stdout"])

    def test_disappearance_poll_rejects_replacement_and_is_bounded(self):
        runner = smoke.Run.__new__(smoke.Run)
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        calls = []
        sequence = [
            [owner_pod(identity)],
            [owner_pod(identity, {"terminated": {"exitCode": 0, "reason": "Completed"}})],
            [],
        ]

        def fake_pod_list(self, context, namespace, release, label, **kwargs):
            calls.append(label)
            return sequence.pop(0)

        runner.pod_list = MethodType(fake_pod_list, runner)
        with unittest.mock.patch.object(smoke.time, "sleep", return_value=None):
            self.assertTrue(runner.wait_for_pod_absence("ctx", "ns", "release", identity, "stop"))
        self.assertEqual(len(calls), 3)
        poll_calls = []

        def perpetual_predecessor(self, context, namespace, release, label, **kwargs):
            poll_calls.append(label)
            return [owner_pod(identity)]

        runner.pod_list = MethodType(perpetual_predecessor, runner)
        with unittest.mock.patch.object(smoke.time, "sleep", return_value=None):
            self.assertFalse(runner.wait_for_pod_absence("ctx", "ns", "release", identity, "stop"))
        self.assertEqual(len(poll_calls), smoke.MAX_STOP_ABSENCE_POLLS)
        replacement = owner_pod(smoke.OwnerIdentity("pod-2", "task-node", "containerd://xyz", 0))
        runner.pod_list = MethodType(lambda self, *args, **kwargs: [replacement], runner)
        self.assertFalse(runner.wait_for_pod_absence("ctx", "ns", "release", identity, "stop"))

    def test_cri_inspection_uses_node_crictl_and_suppresses_stdout(self):
        runner = smoke.Run.__new__(smoke.Run)
        runner.isolated_env = MethodType(lambda self, **kwargs: {"isolated": "yes"}, runner)
        identity = smoke.OwnerIdentity("pod-1", "k3d-task-server-0", "containerd://abc", 0)
        calls = []
        payload = json.dumps({"status": {"id": "abc", "state": "CONTAINER_RUNNING"}}).encode()
        runner.command = MethodType(
            lambda self, label, argv, **kwargs: (
                calls.append((argv, kwargs)) or subprocess.CompletedProcess(argv, 0, payload, b"")),
            runner,
        )
        result = runner.cri_inspect(identity, "cri")
        self.assertEqual(result["status"]["id"], "abc")
        argv, kwargs = calls[0]
        self.assertEqual(argv[0:4], ["docker", "exec", "k3d-task-server-0", "crictl"])
        self.assertTrue(kwargs["sensitive_stdout"])

    def test_cli_requires_exact_candidate_config_digest(self):
        script = str(Path(smoke.__file__))
        common = [
            smoke.sys.executable, script,
            "--candidate-tag", "ms140-292cdd65-feqyi",
            "--candidate-revision", "2" * 40,
            "--candidate-digest", "sha256:" + "3" * 64,
        ]
        missing = subprocess.run(common, capture_output=True, check=False)
        self.assertEqual(missing.returncode, 2)
        self.assertIn(b"candidate-manifest-digest", missing.stderr)
        with_manifest = common + ["--candidate-manifest-digest", "sha256:" + "4" * 64]
        missing_config = subprocess.run(with_manifest, capture_output=True, check=False)
        self.assertEqual(missing_config.returncode, 2)
        self.assertIn(b"candidate-config-digest", missing_config.stderr)
        valid = subprocess.run(with_manifest + ["--candidate-config-digest", "sha256:" + "6" * 64],
                               capture_output=True, check=False)
        self.assertEqual(valid.returncode, 0, valid.stderr.decode())
        self.assertIn(b'"index_digest": "sha256:', valid.stdout)
        self.assertIn(b'"manifest_digest": "sha256:', valid.stdout)
        self.assertIn(b'"config_digest": "sha256:', valid.stdout)

    def test_pause_cleanup_is_armed_before_stop_signal(self):
        runner = smoke.Run.__new__(smoke.Run)
        runner.paused = None
        runner.isolated_env = MethodType(lambda self, **kwargs: {}, runner)
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        pod = owner_pod(identity)
        runner.pod_json = MethodType(lambda self, *args, **kwargs: pod, runner)
        runner.owner_pid = MethodType(lambda self, _: 4242, runner)
        runner.process_state = MethodType(lambda self, *args, **kwargs: "T", runner)

        def fake_command(self, label, argv, **kwargs):
            if label == "owner-stop":
                if self.paused != smoke.PausedOwner(identity, 4242):
                    raise AssertionError("cleanup was not armed before SIGSTOP")
            return subprocess.CompletedProcess(argv, 0, b"", b"")

        runner.command = MethodType(fake_command, runner)
        self.assertEqual(runner.pause_owner("ctx", "ns", "pod", identity), 4242)
        self.assertEqual(runner.paused, smoke.PausedOwner(identity, 4242))

    def test_resume_refuses_changed_exact_pid_before_sigcont(self):
        runner = smoke.Run.__new__(smoke.Run)
        identity = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        runner.paused = smoke.PausedOwner(identity, 4242)
        runner.cri_inspect = MethodType(lambda self, *args, **kwargs: {
            "status": {"state": "CONTAINER_RUNNING"}, "info": {"pid": 5252},
        }, runner)
        called = []
        runner.command = MethodType(lambda self, label, argv, **kwargs: called.append(argv), runner)
        with self.assertRaises(smoke.SmokeError):
            runner.resume_owner()
        self.assertEqual(called, [])
        self.assertIsNotNone(runner.paused)

    def test_progress_signature_ignores_rolling_diagnostics(self):
        first = smoke.progress_signature("0|0|0|2||||f|12|1|0|20|33")
        changed = smoke.progress_signature("0|0|0|2||||f|99|5|0|80|90")
        self.assertEqual(first, changed)
        self.assertEqual(smoke.progress_signature("4|4|4|3||||f|99|5|0|80|90"),
                         ("4", "4", "4", 3))
        with self.assertRaises(smoke.SmokeError):
            smoke.progress_signature("bad|0|0|2")

    def test_cleanup_retains_cluster_when_exact_stop_proof_fails(self):
        class FakeRun(smoke.Run):
            def graceful_stop(self, *args, **kwargs):
                return False

        runner = FakeRun.__new__(FakeRun)
        runner.cleanup_mode = False
        runner.paused = None
        runner.cluster_created = True
        runner.cluster_creation_uncertain = False
        runner.chart_may_exist = True
        runner.owner = smoke.OwnerIdentity("pod-1", "task-node", "containerd://abc", 0)
        runner.target_dir = Path("/nonexistent-ms140-target")
        runner.kubeconfig = Path("/nonexistent-ms140-kubeconfig")
        runner.password = Path("/nonexistent-ms140-password")
        runner.pgpass = Path("/nonexistent-ms140-pgpass")
        runner.tokens = Path("/nonexistent-ms140-tokens")
        runner.termination_evidence = []
        called = []
        runner.command = MethodType(lambda self, *args, **kwargs: called.append(args), runner)
        summary = {}
        runner.cleanup(summary, "task-cluster", "ctx", "ns", "release")
        self.assertTrue(runner.cluster_created)
        self.assertEqual(called, [])
        self.assertIn("cleanup_error", summary)

    def test_cli_work_budget_preserves_cleanup_reserve(self):
        runner = smoke.Run.__new__(smoke.Run)
        runner.command_count = 0
        runner.work_command_count = 0
        runner.safety_command_count = 0
        for _ in range(smoke.WORK_COMMAND_LIMIT):
            runner._reserve_cli()
        with self.assertRaises(smoke.SmokeError):
            runner._reserve_cli()
        runner._reserve_cli(safety=True)
        self.assertEqual(runner.command_count, smoke.WORK_COMMAND_LIMIT + 1)
        self.assertEqual(runner.safety_command_count, 1)

    def test_parse_cluster_list_fails_closed(self):
        self.assertEqual(smoke.parse_cluster_list(b'[{"name":"one"}]'), [{"name": "one"}])
        with self.assertRaises(smoke.SmokeError):
            smoke.parse_cluster_list(b'{"not_clusters": []}')

    def test_plan_declares_fixed_g2_bounds_and_unmetered_gap(self):
        details = smoke.plan()
        self.assertEqual(details["limits"]["w1g_fixture_driver_api_calls"], 86)
        self.assertEqual(details["limits"]["w1g_driver_api_calls_by_phase"],
                         {"write": 40, "recover": 34, "winner": 12})
        self.assertEqual(details["limits"]["silo_inventory_gets"], 5)
        self.assertEqual(details["limits"]["loopback_port_forwards"], 12)
        self.assertEqual(details["limits"]["stop_pod_absence_poll_attempts"], 18)
        self.assertEqual(details["limits"]["stop_pod_list_timeout_seconds"], 5)
        self.assertEqual(details["limits"]["task_password_bytes"], 43)
        self.assertEqual(details["limits"]["stop_pod_absence_max_seconds"], 124)
        self.assertIn("unmetered", details["coverage"]["internal_silo_requests"])
        self.assertIn("unmodified pinned Helm chart", details["in_place"])
        self.assertIn("not a hard request ceiling", details["chart_probe_configuration"]["note"])


if __name__ == "__main__":
    unittest.main()
