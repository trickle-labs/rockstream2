"""Bounded, disposable MS-120 fixture supervisor; never run against user data."""
import fcntl
import hashlib
import importlib.util
import json
import os
import re
import stat
import tempfile
import subprocess
import time
import traceback
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from pathlib import Path
from uuid import uuid4

PG_SETTINGS = "5c07ee5cf774cbd4a27ee152c00d361ae10d163b9804ddbdc5671640b7178086"
LOCK = Path("/private/tmp/ms110-single-runner.lock")
LABEL = "rockstream.ms110.fixture"

spec = importlib.util.spec_from_file_location("native_replacement", Path(__file__).with_name("check-native-replacement.py"))
replacement = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replacement)
base = replacement.base


def docker(*args):
    try:
        result = subprocess.run(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                text=True, timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise RuntimeError("Docker command unavailable or timed out") from None
    if result.returncode:
        raise RuntimeError("Docker command failed")
    return result.stdout.strip()


@contextmanager
def local_endpoint():
    # All inherited Docker and curl calls run in this single-purpose process.
    endpoint = Path.home() / ".docker/run/docker.sock"
    if not endpoint.is_socket() or endpoint.stat().st_uid != os.getuid():
        raise RuntimeError("local Desktop socket unavailable")
    original = dict(os.environ)
    with tempfile.TemporaryDirectory(dir="/private/tmp") as home:
        try:
            os.environ.clear()
            os.environ.update(PATH=original["PATH"], HOME=home, CURL_HOME=home,
                              NO_PROXY="*", DOCKER_HOST=endpoint.as_uri(), LC_ALL="C", TZ="UTC")
            if docker("info", "--format", "{{.OperatingSystem}} {{.ServerVersion}}") != "Docker Desktop 29.10.1":
                raise RuntimeError("unexpected Docker daemon")
            yield
        finally:
            os.environ.clear()
            os.environ.update(original)


@contextmanager
def lock_fixture():
    flags = os.O_RDWR | os.O_NOFOLLOW
    try:
        fd = os.open(LOCK, flags | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        fd = os.open(LOCK, flags)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
            raise RuntimeError("unsafe fixture lock")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current = os.stat(LOCK, follow_symlinks=False)
        if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
            raise RuntimeError("fixture lock identity changed")
        yield
    finally:
        os.close(fd)


@contextmanager
def quiet_diagnostics():
    # The reused PostgreSQL subprocesses inherit fd 2; do not expose their raw diagnostics.
    saved = os.dup(2)
    null = os.open(os.devnull, os.O_WRONLY)
    original_record = replacement.record

    def safe_record(event, **values):
        text = values.pop("stderr", None)
        if text is not None:
            values["bytes"] = len(text.encode())
            values["digest"] = hashlib.sha256(text.encode()).hexdigest()
            values["sites"] = re.findall(r"^HIT ([a-z0-9-]{1,40})$", text, re.M)
        original_record(event, **values)

    try:
        os.dup2(null, 2)
        replacement.record = safe_record
        yield
    finally:
        replacement.record = original_record
        os.dup2(saved, 2)
        os.close(null)
        os.close(saved)


def ids(kind, fixture_id=None):
    label = LABEL if fixture_id is None else f"{LABEL}={fixture_id}"
    args = ("ps", "-aq", "--no-trunc") if kind == "container" else ("network", "ls", "-q", "--no-trunc")
    return docker(*args, "--filter", f"label={label}").splitlines()


def cleanup(fixture_id, container_name, network_name):
    """Delete only uniquely identified, labelled resources, including partial launches."""
    containers = ids("container", fixture_id)
    if len(containers) > 1:
        raise RuntimeError("ambiguous fixture containers")
    if containers:
        cid = containers[0]
        if not re.fullmatch(r"[0-9a-f]{64}", cid):
            raise RuntimeError("invalid fixture container ID")
        container = replacement.inspect_fixture_container(cid)
        if container is not None:
            if (container.get("Id") != cid or container.get("Name") != "/" + container_name
                    or container.get("Config", {}).get("Labels", {}).get(LABEL) != fixture_id):
                raise RuntimeError("container custody lost")
            try:
                docker("rm", "--force", cid)
            except RuntimeError:
                pass
            if replacement.inspect_fixture_container(cid) is not None:
                raise RuntimeError("fixture container remains")
    if ids("container", fixture_id):
        raise RuntimeError("fixture container remains")
    networks = ids("network", fixture_id)
    if len(networks) > 1:
        raise RuntimeError("ambiguous fixture networks")
    if networks:
        nid = networks[0]
        if not re.fullmatch(r"[0-9a-f]{64}", nid):
            raise RuntimeError("invalid fixture network ID")
        network = replacement.inspect_fixture_network(nid)
        if network is not None:
            if (network.get("Id") != nid or network.get("Name") != network_name
                    or network.get("Labels", {}).get(LABEL) != fixture_id
                    or network.get("Driver") != "bridge" or network.get("Scope") != "local"
                    or network.get("Containers")):
                raise RuntimeError("network custody lost or peers remain")
            try:
                docker("network", "rm", nid)
            except RuntimeError:
                pass
            if replacement.inspect_fixture_network(nid) is not None:
                raise RuntimeError("fixture network remains")
    if ids("network", fixture_id):
        raise RuntimeError("fixture network remains")


@contextmanager
def fixture(revision, tree_sha256, binary: Path, binary_sha256, count, case):
    if (not re.fullmatch(r"[0-9a-f]{40}", revision or "")
            or not re.fullmatch(r"[0-9a-f]{64}", tree_sha256 or "")
            or not re.fullmatch(r"[0-9a-f]{64}", binary_sha256 or "")
            or type(count) is not int or count not in (0, 5)
            or type(case) is not str or not re.fullmatch(r"[a-z0-9_-]{1,32}", case)):
        raise ValueError("invalid fixture parameters")
    binary = binary.resolve(strict=True)
    if not binary.is_file() or hashlib.sha256(binary.read_bytes()).hexdigest() != binary_sha256:
        raise ValueError("binary pin mismatch")
    with lock_fixture(), local_endpoint(), quiet_diagnostics():
        if replacement.source_pin(replacement.ROOT) != (revision, tree_sha256):
            raise ValueError("source pin changed before launch")
        if ids("container") or ids("network"):
            raise RuntimeError("another MS-110 or MS-120 fixture exists")
        fixture_id = uuid4().hex
        network_name, container_name = f"ms120-fixture-{fixture_id}", f"ms120-silo-{fixture_id}"
        replacement.record("fixture_start", fixture_id=fixture_id, case=case, count=count,
                           revision=revision, binary_sha256=binary_sha256)
        try:
            docker("image", "inspect", "--format", "{{.Id}}", replacement.SILO_IMAGE)
            docker("network", "create", "--driver", "bridge", "--label", f"{LABEL}={fixture_id}", network_name)
            cid = docker("run", "-d", "--rm", "--pull=never", "--name", container_name,
                         "--label", f"{LABEL}={fixture_id}", "--network", network_name,
                         "--publish", "127.0.0.1::9000", "--memory=1g", "--memory-swap=1g",
                         "--cpus=2", "--pids-limit=128", "--tmpfs", f"/data:{replacement.SILO_DATA_TMPFS}",
                         "-e", "MINIO_ROOT_USER=rockstream-local", "-e", "MINIO_ROOT_PASSWORD=rockstream-local-test-only",
                         replacement.SILO_IMAGE, "server", "/data")
            if not re.fullmatch(r"[0-9a-f]{64}", cid):
                raise RuntimeError("invalid Silo container ID")
            container = replacement.inspect_fixture_container(cid)
            bindings = container["NetworkSettings"]["Ports"]["9000/tcp"]
            if len(bindings) != 1 or bindings[0]["HostIp"] != "127.0.0.1":
                raise RuntimeError("Silo endpoint is not loopback-only")
            port = int(bindings[0]["HostPort"])
            with replacement.backend(port, cid, fixture_id, require_internal=False) as store:
                deadline = time.monotonic() + 30
                for attempt in range(1, 31):
                    try:
                        with closing(HTTPConnection("127.0.0.1", port, timeout=1)) as conn:
                            conn.request("GET", "/minio/health/cluster")
                            if conn.getresponse().status == 200:
                                break
                    except OSError:
                        pass
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Silo readiness deadline")
                    time.sleep(0.25)
                else:
                    raise RuntimeError("Silo health request cap")
                replacement.record("health", setup_requests=attempt)
                with base.scenario(binary, store, case, bounded=True) as (raw, _):
                    run = replacement.Run(raw, count, case)
                    replacement.record_fixture_pin(run, case, revision, tree_sha256, binary_sha256, PG_SETTINGS)
                    yield run, base, replacement
        except Exception as error:
            frames = traceback.extract_tb(error.__traceback__, limit=-12)
            replacement.record("failure", kind=type(error).__name__,
                               locations=[(Path(f.filename).name, f.lineno, f.name) for f in frames])
            raise RuntimeError("fixture or case failed; raw diagnostics suppressed") from None
        finally:
            cleanup(fixture_id, container_name, network_name)
            replacement.record("cleanup_verified", fixture_id=fixture_id)
