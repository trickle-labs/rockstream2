"""Mock-only supervisor checks; these tests never invoke a service."""
import hashlib
import os
import tempfile
import unittest
from contextlib import contextmanager, nullcontext
from pathlib import Path
from unittest.mock import Mock, patch

import native_lifecycle_fixture as fixture


@contextmanager
def unlocked():
    yield


class FixtureTests(unittest.TestCase):
    def test_local_endpoint_uses_unix_socket_and_restores_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            endpoint = home / ".docker/run/docker.sock"
            endpoint.parent.mkdir(parents=True)
            endpoint.touch()
            original = {"PATH": "/usr/bin:/bin", "HOME": str(home), "HTTP_PROXY": "http://proxy.invalid",
                        "DOCKER_HOST": "tcp://remote.invalid"}
            temporary_directory = tempfile.TemporaryDirectory

            def local_home(*, dir):
                self.assertEqual(dir, "/private/tmp")
                return temporary_directory(dir=tmp)

            with (patch.object(fixture.tempfile, "TemporaryDirectory", local_home),
                  patch.dict(os.environ, original, clear=True), patch.object(Path, "home", return_value=home),
                  patch.object(Path, "is_socket", return_value=True), patch.object(fixture, "check_daemon") as check,
                  patch.object(fixture.replacement, "silo_attestation") as attest,
                  patch.object(fixture.replacement, "inspect_fixture_container", return_value=None) as inspect,
                  patch.object(fixture.replacement, "fixture_network_ids", return_value=[]),
                  patch.object(fixture.replacement, "record")):
                with fixture.local_endpoint():
                    self.assertEqual(os.environ["DOCKER_HOST"], "unix://" + str(endpoint))
                    self.assertNotIn("HTTP_PROXY", os.environ)
                    self.assertEqual(os.environ["NO_PROXY"], "*")
                    self.assertNotEqual(os.environ["HOME"], str(home))
                    check.assert_called_once()
                    with fixture.replacement.backend(1234, "c" * 64, "a" * 32, require_internal=False):
                        attest.assert_called_once_with("c" * 64, "a" * 32, 1234, require_internal=False)
                        self.assertEqual(os.environ["DOCKER_HOST"], "unix://" + str(endpoint))
                    inspect.assert_called_once_with("c" * 64)
                self.assertEqual(dict(os.environ), original)
                with self.assertRaisesRegex(RuntimeError, "case failed"):
                    with fixture.local_endpoint():
                        raise RuntimeError("case failed")
                self.assertEqual(dict(os.environ), original)

    def test_snapshot_crash_waits_for_idle_after_observed_catchup(self):
        proof = fixture.replacement
        run, child = Mock(), Mock()
        run.request = {"epoch": 1}
        run.snapshot.return_value = {"cut": 10}
        run.slot_status.return_value = {"positions": [None] * 3}
        order = []
        run.observe.side_effect = lambda *_: order.append("observed")
        run.inspect.side_effect = lambda *_: order.append("inspect")

        @contextmanager
        def process(mode, fault, kill):
            self.assertEqual((mode, fault, kill), ("resnapshot", "snapshot", True))
            yield Mock(return_value={"ready": 10}), child
            order.append("kill")

        run.process = process
        with (patch.object(proof, "gate"), patch.object(proof.base, "line", return_value="SEEDED {}"),
              patch.object(proof, "record"), patch.object(proof, "verify_inspection", return_value=2),
              patch.object(proof, "stop_at_idle", side_effect=lambda *_: order.append("idle")) as idle):
            proof.replace(run, {}, concurrent=False)
            self.assertEqual(order, ["observed", "idle", "kill", "inspect"])
            idle.assert_called_once_with(child, run.bucket)

    def test_recovery_quit_waits_for_stable_idle_after_update(self):
        proof = fixture.replacement
        run = Mock(case="tail67fence-two")
        run.change.return_value = {"cut": 11}
        order = []
        @contextmanager
        def process(mode):
            yield Mock(side_effect=[{"ready": 10}, {}]), Mock()
            order.append("quit")
        run.process = process
        run.observe.side_effect = lambda *_: order.append("observed")
        idle = dict(wire_handler_iterations=0, operations_inflight=0, transport_failure_total=0, requests=5)
        idle.update(operations={}, peak_count=0, peak_bytes=0, live_count=0, live_bytes=0, failed_deletes=0)
        samples = iter([dict(idle, operations_inflight=1), idle, dict(idle, requests=6),
                        dict(idle, requests=6), dict(idle, requests=6)])
        run.bucket.stats.side_effect = lambda: next(samples, idle)
        with (patch.object(proof, "assert_protected_references"), patch.object(proof.time, "sleep"),
              patch.object(proof, "record", side_effect=lambda event, **_: order.append(event))):
            proof.continue_after_physical_boundary(run, {"cut": 10}, inspect_after=False)
            self.assertEqual(order, ["observed", "observed", "recovery_idle", "quit", "continuation_update_storage"])
            run.bucket.stats.side_effect = [dict(idle, transport_failure_total=1)]
            with self.assertRaisesRegex(AssertionError, "transport failure"):
                proof.wait_for_recovery_idle(run.bucket)
            with patch.object(proof.time, "monotonic", side_effect=[0, 0.5, 1.1]):
                run.bucket.stats.side_effect = [dict(idle, wire_handler_iterations=1)]
                with self.assertRaisesRegex(AssertionError, "idle proxy"):
                    proof.wait_for_recovery_idle(run.bucket)

    def test_manual_stop_waits_for_worker_and_proxy(self):
        proof = fixture.replacement
        child, bucket = Mock(pid=42), Mock()
        idle = dict(wire_handler_iterations=0, operations_inflight=0, transport_failure_total=0, requests=3)
        bucket.stats.side_effect = [dict(idle, wire_handler_iterations=1),
                                    dict(idle, requests=2), idle, idle,
                                    dict(idle, operations_inflight=1), idle, idle]
        child.send_signal.side_effect = lambda _: self.assertEqual(bucket.stats.call_count, 4)
        stopped = (proof.signal.SIGSTOP << 8) | 0x7f
        with (patch.object(os, "waitpid", side_effect=[(0, 0), (42, stopped), (42, stopped), (42, stopped)]),
              patch.object(proof, "record") as record, patch.object(proof.time, "sleep")):
            proof.stop_at_idle(child, bucket)
            child.send_signal.assert_called_once_with(proof.signal.SIGSTOP)
            record.assert_called_once_with("manual_stop", requests=3, before=3)
            self.assertEqual(bucket.stats.call_count, 7)
            bucket.stats.side_effect = [dict(idle, transport_failure_total=1)]
            with self.assertRaisesRegex(AssertionError, "transport failure"):
                proof.stop_at_idle(child, bucket)
            with patch.object(proof.time, "monotonic", side_effect=[0, 0.5, 1.1]):
                bucket.stats.side_effect = [dict(idle, operations_inflight=1)]
                with self.assertRaisesRegex(AssertionError, "idle proxy"):
                    proof.stop_at_idle(child, bucket)
            self.assertEqual(record.call_count, 2)
            record.assert_called_with("manual_timeout", signalled=False, stopped=False, handlers=0, operations=1)
            child.send_signal.assert_called_once_with(proof.signal.SIGSTOP)
            child.send_signal.side_effect = None
            with patch.object(proof.time, "monotonic", side_effect=[0, 0.1, 0.2, 0.3, 1.1]):
                bucket.stats.side_effect = [idle, idle, dict(idle, wire_handler_iterations=1)]
                with self.assertRaisesRegex(AssertionError, "idle proxy"):
                    proof.stop_at_idle(child, bucket)
            record.assert_called_with("manual_timeout", signalled=True, stopped=True, handlers=1, operations=0)

    def test_freeze_at_one_stalled_wal_excludes_unrelated_reads(self):
        proof = fixture.replacement
        held = dict(wire_handler_iterations=1, operations_inflight=1, transport_failure_total=0, requests=7)
        stopped = (proof.signal.SIGSTOP << 8) | 0x7f
        for changed in (False, True):
            child, bucket = Mock(pid=42), Mock(fault='stall')
            bucket.hit.is_set.return_value = True
            bucket.discard.is_set.return_value = False
            after = dict(held, requests=8) if changed else held
            bucket.stats.side_effect = [dict(held, operations_inflight=2, wire_handler_iterations=2),
                                        held, held, after, after]
            with (patch.object(os, "waitpid", return_value=(42, stopped)),
                  patch.object(proof.time, "sleep"), patch.object(proof, "record") as record):
                if changed:
                    with self.assertRaisesRegex(AssertionError, "stalled WAL changed"):
                        proof.stop_at_idle(child, bucket, held_wal=True)
                    record.assert_not_called()
                else:
                    proof.stop_at_idle(child, bucket, held_wal=True)
                    record.assert_called_once_with("ms140_held_stop", requests=7, before=7, handlers=1, operations=1)
                child.send_signal.assert_called_once_with(proof.signal.SIGSTOP)

    def test_sql_stop_releases_one_empty_connection_within_original_deadline(self):
        proof = fixture.replacement
        idle = dict(wire_handler_iterations=0, operations_inflight=0, transport_failure_total=0, requests=3)
        busy = dict(idle, wire_handler_iterations=1)
        stopped = (proof.signal.SIGSTOP << 8) | 0x7f
        for again in (False, True):
            child, bucket = Mock(pid=42), Mock()
            samples = iter([idle, idle, busy, busy, idle, idle])
            bucket.stats.side_effect = lambda: next(samples, busy if again else idle)
            with (patch.object(os, "waitpid", return_value=(42, stopped)),
                  patch.object(proof.time, "sleep"), patch.object(proof, "record"),
                  patch.object(proof.time, "monotonic", side_effect=[i/10 for i in range(11)])):
                if again:
                    with self.assertRaisesRegex(AssertionError, "idle proxy"):
                        proof.stop_at_idle(child, bucket, sql_gate=True)
                else:
                    proof.stop_at_idle(child, bucket, sql_gate=True)
                self.assertEqual([c.args[0] for c in child.send_signal.call_args_list],
                                 [proof.signal.SIGSTOP, proof.signal.SIGCONT, proof.signal.SIGSTOP])

    def test_online_cutoff_drives_two_flushes_but_requires_completed_job(self):
        proof = fixture.replacement
        run = Mock(case="lifecycle")
        run.change.side_effect = [{"cut": 2}, {"cut": 3}]
        gc = dict(compaction_low_watermark_ms=50, newest_l0_ms=100, min_age_ms=1000)
        samples = [dict(gc=dict(gc, compactions=[dict(status=s)]))
                   for s in ("Scheduled", "Scheduled", "Running", "Completed")]
        with (patch.object(proof, "reference_keys", return_value=[]),
              patch.object(proof, "record") as record, patch.object(proof.time, "sleep")):
            self.assertEqual(proof.gc_boundary(run, {"cut": 1}, lambda cmd: samples.pop(0)
                             if cmd == "references" else None), ({"cut": 3}, 50))
            self.assertFalse(samples)
            self.assertEqual([c.args[1] for c in run.change.call_args_list],
                             [f"UPDATE orders SET amount={v} WHERE order_id=102;" for v in (38, 46)])
            self.assertEqual(record.call_args.args[0], "gc_cutoff_evidence")
            with patch.object(proof.time, "monotonic", side_effect=[0, 11, 11]):
                with self.assertRaisesRegex(AssertionError, "late compaction"):
                    proof.gc_boundary(run, {"cut": 1}, lambda _: dict(gc=dict(gc, compactions=[])))

    def test_peer_refused_before_launch(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.write_bytes(b"fixture")
            digest = hashlib.sha256(b"fixture").hexdigest()
            with (patch.object(fixture, "lock_fixture", unlocked),
                  patch.object(fixture, "local_endpoint", unlocked),
                  patch.object(fixture.replacement, "source_pin", return_value=("a" * 40, "b" * 64)),
                  patch.object(fixture, "ids", return_value=["peer"]),
                  patch.object(fixture, "docker") as docker):
                with self.assertRaisesRegex(RuntimeError, "another"):
                    with fixture.fixture("a" * 40, "b" * 64, binary, digest, 5, "case"):
                        self.fail("admitted a peer")
                docker.assert_not_called()

    def test_setup_failure_invokes_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.write_bytes(b"fixture")
            digest = hashlib.sha256(b"fixture").hexdigest()
            with (patch.object(fixture, "lock_fixture", unlocked),
                  patch.object(fixture, "local_endpoint", unlocked),
                  patch.object(fixture.replacement, "source_pin", return_value=("a" * 40, "b" * 64)),
                  patch.object(fixture, "ids", return_value=[]),
                  patch.object(fixture, "docker", side_effect=RuntimeError("failed")),
                  patch.object(fixture, "check_daemon"),
                  patch.object(fixture, "cleanup") as cleanup):
                with self.assertRaisesRegex(RuntimeError, "raw diagnostics suppressed"):
                    with fixture.fixture("a" * 40, "b" * 64, binary, digest, 0, "case"):
                        self.fail("setup should fail")
                cleanup.assert_called_once()

    def test_successful_setup_pins_before_yield_and_cleans(self):
        @contextmanager
        def backend(*args, **kwargs):
            self.assertEqual(kwargs, {"require_internal": False, "preserve_on_failure": False})
            yield "store"

        @contextmanager
        def scenario(binary, store, case, bounded):
            self.assertEqual((store, case, bounded), ("store", "case", True))
            yield "raw", None

        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.write_bytes(b"fixture")
            digest = hashlib.sha256(b"fixture").hexdigest()
            container = {"NetworkSettings": {"Ports": {"9000/tcp": [{"HostIp": "127.0.0.1", "HostPort": "1234"}]}}}
            with (patch.object(fixture, "lock_fixture", unlocked),
                  patch.object(fixture, "local_endpoint", unlocked),
                  patch.object(fixture.replacement, "source_pin", return_value=("a" * 40, "b" * 64)),
                  patch.object(fixture, "ids", return_value=[]),
                  patch.object(fixture, "docker", side_effect=["image", "network", "c" * 64]),
                  patch.object(fixture.replacement, "inspect_fixture_container", return_value=container),
                  patch.object(fixture.replacement, "backend", backend),
                  patch.object(fixture, "healthy", return_value=True),
                  patch.object(fixture.base, "scenario", scenario),
                  patch.object(fixture.replacement, "Run", return_value="run"),
                  patch.object(fixture.replacement, "record_fixture_pin") as pin,
                  patch.object(fixture, "check_daemon"),
                  patch.object(fixture, "cleanup") as cleanup):
                with fixture.fixture("a" * 40, "b" * 64, binary, digest, 5, "case") as (run, _, _):
                    self.assertEqual(run, "run")
                    pin.assert_called_once_with("run", "case", "a" * 40, "b" * 64, digest, fixture.PG_SETTINGS)
                cleanup.assert_called_once()

    def test_ambiguous_launch_requires_external_reconciliation(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.write_bytes(b"fixture")
            digest = hashlib.sha256(b"fixture").hexdigest()
            with (patch.object(fixture, "lock_fixture", unlocked),
                  patch.object(fixture, "local_endpoint", unlocked),
                  patch.object(fixture.replacement, "source_pin", return_value=("a" * 40, "b" * 64)),
                  patch.object(fixture, "ids", return_value=[]),
                  patch.object(fixture, "docker", side_effect=["image", RuntimeError("timeout")]),
                  patch.object(fixture, "cleanup") as cleanup,
                  patch.object(fixture.replacement, "record") as record):
                with self.assertRaisesRegex(RuntimeError, "timeout"):
                    with fixture.fixture("a" * 40, "b" * 64, binary, digest, 0, "case"):
                        self.fail("ambiguous launch should fail")
                cleanup.assert_not_called()
                events = [(call.args[0], call.kwargs) for call in record.call_args_list]
                start = next(fields for event, fields in events if event == "fixture_start")
                pending = next(fields for event, fields in events if event == "reconciliation_required")
                self.assertEqual(pending["stage"], "network-create")
                self.assertEqual(start["network_name"], pending["network_name"])
                self.assertEqual(start["container_name"], pending["container_name"])
                self.assertNotIn("cleanup_verified", [event for event, _ in events])

    def test_health_is_bounded_and_sanitized(self):
        with patch.object(fixture.subprocess, "run", return_value=type("R", (), {"returncode": 0, "stdout": "200"})()) as run:
            self.assertTrue(fixture.healthy(1234))
            args, kwargs = run.call_args
            self.assertEqual(kwargs["timeout"], 2)
            self.assertIn("--max-time", args[0])
            self.assertEqual(kwargs["stderr"], fixture.subprocess.DEVNULL)

    def test_daemon_identity_is_required(self):
        with patch.object(fixture, "docker", return_value="wrong Docker Desktop 29.10.1"):
            with self.assertRaisesRegex(RuntimeError, "unexpected Docker daemon"):
                fixture.check_daemon()

    def test_subprocess_interruption_propagates(self):
        with patch.object(fixture.subprocess, "run", side_effect=InterruptedError("signal")):
            with self.assertRaises(InterruptedError):
                fixture.healthy(1234)
            with self.assertRaises(InterruptedError):
                fixture.docker("info")

    def test_nested_interruption_is_not_lost(self):
        try:
            try:
                raise InterruptedError("signal")
            except InterruptedError:
                raise RuntimeError("teardown failed")
        except RuntimeError as error:
            self.assertTrue(fixture.interrupted(error))

    def test_cleanup_failure_never_claims_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "binary"
            binary.write_bytes(b"fixture")
            digest = hashlib.sha256(b"fixture").hexdigest()
            with (patch.object(fixture, "lock_fixture", unlocked),
                  patch.object(fixture, "local_endpoint", unlocked),
                  patch.object(fixture.replacement, "source_pin", return_value=("a" * 40, "b" * 64)),
                  patch.object(fixture, "ids", return_value=[]),
                  patch.object(fixture, "docker", side_effect=RuntimeError("image failure")),
                  patch.object(fixture, "check_daemon"),
                  patch.object(fixture, "cleanup", side_effect=RuntimeError("cleanup failure")),
                  patch.object(fixture.replacement, "record") as record):
                with self.assertRaisesRegex(RuntimeError, "raw diagnostics suppressed"):
                    with fixture.fixture("a" * 40, "b" * 64, binary, digest, 0, "case"):
                        self.fail("setup should fail")
                events = [(call.args[0], call.kwargs) for call in record.call_args_list]
                self.assertNotIn("cleanup_verified", [event for event, _ in events])
                self.assertIn("first_failure", [event for event, _ in events])
                cleanup_failure = next(fields for event, fields in events if event == "cleanup_failure")
                self.assertEqual(cleanup_failure["kind"], "RuntimeError")
                self.assertEqual(cleanup_failure["first_failure_kind"], "RuntimeError")
                self.assertEqual(next(fields["stage"] for event, fields in events
                                      if event == "reconciliation_required"), "cleanup")

    def test_cleanup_removes_only_owned_partial_network(self):
        nid = "a" * 64
        network = {"Id": nid, "Name": "network", "Labels": {fixture.LABEL: "token"},
                   "Driver": "bridge", "Scope": "local", "Containers": {}}
        with (patch.object(fixture, "ids", side_effect=[[], [], [nid], []]),
              patch.object(fixture.replacement, "inspect_fixture_network", side_effect=[network, None]),
              patch.object(fixture, "docker") as docker):
            fixture.cleanup("token", "container", "network")
            docker.assert_called_once_with("network", "rm", nid)

    def test_cleanup_refuses_foreign_or_nonempty_network(self):
        nid = "a" * 64
        network = {"Id": nid, "Name": "network", "Labels": {fixture.LABEL: "token"},
                   "Driver": "bridge", "Scope": "local", "Containers": {"peer": {}}}
        with (patch.object(fixture, "ids", side_effect=[[], [], [nid]]),
              patch.object(fixture.replacement, "inspect_fixture_network", return_value=network),
              patch.object(fixture, "docker") as docker):
            with self.assertRaisesRegex(RuntimeError, "custody"):
                fixture.cleanup("token", "container", "network")
            docker.assert_not_called()

    def test_cleanup_refuses_wrong_container_identity(self):
        cid = "b" * 64
        container = {"Id": cid, "Name": "/other", "Config": {"Labels": {fixture.LABEL: "token"}}}
        with (patch.object(fixture, "ids", return_value=[cid]),
              patch.object(fixture.replacement, "inspect_fixture_container", return_value=container),
              patch.object(fixture, "docker") as docker):
            with self.assertRaisesRegex(RuntimeError, "custody"):
                fixture.cleanup("token", "container", "network")
            docker.assert_not_called()

    def test_cleanup_verifies_removal(self):
        cid = "b" * 64
        container = {"Id": cid, "Name": "/container", "Config": {"Labels": {fixture.LABEL: "token"}}}
        with (patch.object(fixture, "ids", return_value=[cid]),
              patch.object(fixture.replacement, "inspect_fixture_container", return_value=container),
              patch.object(fixture, "docker") as docker):
            with self.assertRaisesRegex(RuntimeError, "remains"):
                fixture.cleanup("token", "container", "network")
            docker.assert_called_once_with("rm", "--force", cid)

    def test_key_cleanup_validates_every_expected_file_before_unlinking(self):
        with tempfile.TemporaryDirectory() as tmp:
            key_dir = Path(tmp) / "keys"
            key_dir.mkdir(mode=0o700)
            paths = [key_dir / "key", key_dir / "key-successor"]
            expected = []
            for path in paths:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as key:
                    key.write(b"k" * 32)
                info = path.lstat()
                expected.append((path, (info.st_dev, info.st_ino)))
            paths[1].chmod(0o640)
            with self.assertRaisesRegex(RuntimeError, "key custody"):
                fixture.remove_key_material(key_dir, expected)
            self.assertTrue(all(path.exists() for path in paths))
            paths[1].chmod(0o600)
            extra = key_dir / "unexpected"
            extra.write_bytes(b"unowned")
            with self.assertRaisesRegex(RuntimeError, "key custody"):
                fixture.remove_key_material(key_dir, expected)
            self.assertTrue(all(path.exists() for path in paths))
            extra.unlink()
            fixture.remove_key_material(key_dir, expected)
            self.assertFalse(key_dir.exists())

    def test_ms140_cleanup_removes_successor_key_after_silo_cleanup(self):
        self.check_ms140_key_removal(False)

    def test_ms140_failed_key_removal_retains_custody(self):
        self.check_ms140_key_removal(True)

    def check_ms140_key_removal(self, fail):
        @contextmanager
        def backend(*args, **kwargs):
            self.assertEqual(kwargs, {"require_internal": False, "preserve_on_failure": True})
            yield "store"

        @contextmanager
        def scenario(binary, store, case, bounded):
            self.assertEqual((store, case, bounded), ("store", "ms140", True))
            yield "raw", None

        class Bucket:
            trace_mutations = False
            marker_puts = []
            mutation_events = []
            mutation_truncated = False

            @staticmethod
            def inventory():
                return {}

            @staticmethod
            def stats():
                return {}

        class Run:
            bucket = Bucket()

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "binary"
            binary.write_bytes(b"fixture")
            digest = hashlib.sha256(b"fixture").hexdigest()
            key_dir = root / "keys"
            key_dir.mkdir(mode=0o700)
            container = {"NetworkSettings": {"Ports": {"9000/tcp": [
                {"HostIp": "127.0.0.1", "HostPort": "1234"}]}}}
            saw_keys_during_silo_cleanup = []

            def cleanup(*_args):
                self.assertTrue((key_dir / "key").is_file())
                self.assertTrue((key_dir / "key-successor").is_file())
                self.assertEqual(len(list(key_dir.iterdir())), 5)
                saw_keys_during_silo_cleanup.append(True)

            with (patch.object(fixture, "lock_fixture", unlocked),
                  patch.object(fixture, "local_endpoint", unlocked),
                  patch.object(fixture.replacement, "source_pin", return_value=("a" * 40, "b" * 64)),
                  patch.object(fixture, "ids", return_value=[]),
                  patch.object(fixture, "docker", side_effect=["image", "network", "c" * 64]),
                  patch.object(fixture.replacement, "inspect_fixture_container", return_value=container),
                  patch.object(fixture.replacement, "backend", backend),
                  patch.object(fixture, "healthy", return_value=True),
                  patch.object(fixture.base, "scenario", scenario),
                  patch.object(fixture.replacement, "Run", return_value=Run()),
                  patch.object(fixture.tempfile, "mkdtemp", return_value=str(key_dir)),
                  patch.object(fixture.replacement, "record_fixture_pin"),
                  patch.object(fixture, "check_daemon"),
                  patch.object(fixture.replacement, "record") as record,
                  patch.object(fixture, "cleanup", side_effect=cleanup),
                  self.assertRaisesRegex(OSError, "key removal") if fail else nullcontext(),
                  patch.object(fixture, "remove_key_material", side_effect=OSError("key removal"))
                  if fail else nullcontext()):
                with fixture.fixture("a" * 40, "b" * 64, binary, digest, 5, "ms140") as (run, _, _):
                    successor = key_dir / "key-successor"
                    fd = os.open(successor, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    with os.fdopen(fd, "wb") as key:
                        key.write(b"s" * 32)
                    info = successor.lstat()
                    run.ms140_additional_key_files.append((successor, (info.st_dev, info.st_ino)))
                    self.assertTrue(successor.is_file())
            self.assertEqual(saw_keys_during_silo_cleanup, [True])
            self.assertEqual(key_dir.exists(), fail)
            events = {call.args[0]: call.kwargs for call in record.call_args_list}
            self.assertEqual("cleanup_verified" in events, not fail)
            if fail:
                self.assertEqual(events["reconciliation_required"]["stage"], "cleanup")
                self.assertEqual(events["key_custody"]["directory"], str(key_dir))

    def test_lock_rejects_symlink(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "lock"
            target = Path(tmp) / "target"
            target.touch()
            path.symlink_to(target)
            with patch.object(fixture, "LOCK", path), self.assertRaises(OSError):
                with fixture.lock_fixture():
                    self.fail("followed symlink")


if __name__ == "__main__":
    unittest.main()
