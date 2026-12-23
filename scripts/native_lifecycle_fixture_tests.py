"""Mock-only supervisor checks; these tests never invoke a service."""
import hashlib
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import native_lifecycle_fixture as fixture


@contextmanager
def unlocked():
    yield


class FixtureTests(unittest.TestCase):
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
                  patch.object(fixture, "docker", side_effect=["image", RuntimeError("failed")]),
                  patch.object(fixture, "cleanup") as cleanup):
                with self.assertRaisesRegex(RuntimeError, "raw diagnostics suppressed"):
                    with fixture.fixture("a" * 40, "b" * 64, binary, digest, 0, "case"):
                        self.fail("setup should fail")
                cleanup.assert_called_once()

    def test_successful_setup_pins_before_yield_and_cleans(self):
        @contextmanager
        def backend(*args, **kwargs):
            self.assertEqual(kwargs, {"require_internal": False})
            yield "store"

        @contextmanager
        def scenario(binary, store, case, bounded):
            self.assertEqual((store, case, bounded), ("store", "case", True))
            yield "raw", None

        class Connection:
            def __init__(self, *args, **kwargs):
                pass

            def request(self, *args):
                pass

            def getresponse(self):
                return type("Response", (), {"status": 200})()

            def close(self):
                pass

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
                  patch.object(fixture, "HTTPConnection", Connection),
                  patch.object(fixture.base, "scenario", scenario),
                  patch.object(fixture.replacement, "Run", return_value="run"),
                  patch.object(fixture.replacement, "record_fixture_pin") as pin,
                  patch.object(fixture, "cleanup") as cleanup):
                with fixture.fixture("a" * 40, "b" * 64, binary, digest, 5, "case") as (run, _, _):
                    self.assertEqual(run, "run")
                    pin.assert_called_once_with("run", "case", "a" * 40, "b" * 64, digest, fixture.PG_SETTINGS)
                cleanup.assert_called_once()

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
