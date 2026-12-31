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
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

PG_SETTINGS = "5c07ee5cf774cbd4a27ee152c00d361ae10d163b9804ddbdc5671640b7178086"
LOCK = Path("/private/tmp/ms110-single-runner.lock")
LABEL = "rockstream.ms110.fixture"
DAEMON_ID = "5cfbcc23-d323-498f-a0bd-d841b48ff27a"
DEFAULT_DAEMON = f"{DAEMON_ID} Docker Desktop 29.10.1"

spec = importlib.util.spec_from_file_location("native_replacement", Path(__file__).with_name("check-native-replacement.py"))
replacement = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replacement)
base = replacement.base


def _daemon_spec(expected_daemon=None):
    expected = DEFAULT_DAEMON if expected_daemon is None else expected_daemon
    if type(expected) is not str or not expected.strip():
        raise ValueError("invalid Docker daemon identity")
    return expected, expected.split()[0]


def docker(*args):
    try:
        result = subprocess.run(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                text=True, timeout=10, check=False)
    except InterruptedError:
        raise
    except (OSError, subprocess.TimeoutExpired):
        raise RuntimeError("Docker command unavailable or timed out") from None
    if result.returncode:
        raise RuntimeError("Docker command failed")
    return result.stdout.strip()


def check_daemon(expected_daemon=None):
    expected, _ = _daemon_spec(expected_daemon)
    if docker("info", "--format", "{{.ID}} {{.OperatingSystem}} {{.ServerVersion}}") != expected:
        raise RuntimeError("unexpected Docker daemon")


@contextmanager
def local_endpoint(expected_daemon=None):
    # All inherited Docker and curl calls run in this single-purpose process.
    endpoint = Path.home() / ".docker/run/docker.sock"
    if not endpoint.is_socket() or endpoint.stat().st_uid != os.getuid():
        raise RuntimeError("local Desktop socket unavailable")
    original = dict(os.environ)
    with tempfile.TemporaryDirectory(dir="/private/tmp") as home:
        try:
            os.environ.clear()
            os.environ.update(PATH=original["PATH"], HOME=home, CURL_HOME=home,
                              NO_PROXY="*", DOCKER_HOST=f"unix://{endpoint}", LC_ALL="C", TZ="UTC")
            if expected_daemon is None:
                check_daemon()
            else:
                check_daemon(expected_daemon=expected_daemon)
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
        if "diagnostics" in values:
            text = values.pop("diagnostics")
        for key in ("lines", "stderr_lines"):
            if key in values:
                text = "\n".join(values.pop(key))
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


def healthy(port):
    try:
        result = subprocess.run(
            ["curl", "-q", "--silent", "--output", os.devnull, "--write-out", "%{http_code}",
             "--connect-timeout", "1", "--max-time", "1", f"http://127.0.0.1:{port}/minio/health/cluster"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=2, check=False,
        )
    except InterruptedError:
        raise
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0 and result.stdout == "200"


def remove_key_material(key_dir, expected_files):
    """Remove only the private fixture key files whose custody was recorded."""
    directory = key_dir.lstat()
    if (not stat.S_ISDIR(directory.st_mode) or directory.st_uid != os.getuid()
            or stat.S_IMODE(directory.st_mode) != 0o700):
        raise RuntimeError("key custody lost")
    expected_files = [(Path(path), identity) for path, identity in expected_files]
    expected_paths = [path for path, _ in expected_files]
    if (len(set(expected_paths)) != len(expected_paths)
            or any(path.parent != key_dir for path in expected_paths)
            or set(key_dir.iterdir()) != set(expected_paths)):
        raise RuntimeError("key custody lost")
    for path, identity in expected_files:
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size != 32 or (info.st_dev, info.st_ino) != identity):
            raise RuntimeError("key custody lost")
    for path in expected_paths:
        path.unlink()
    key_dir.rmdir()


def record_pending_ms140(run):
    """Retain diagnostics from every store that has not completed shutdown."""
    stores = [("predecessor", run.bucket)]
    successor = getattr(run, "ms140_successor_bucket", None)
    if successor is not None and not getattr(run, "ms140_successor_closed", False):
        stores.append(("successor", successor))
    for installation, bucket in stores:
        replacement.record(
            "ms140_pending_mutations", installation=installation, store=bucket.name,
            inventory=bucket.inventory_snapshot(), stats=bucket.stats(allow_error=True),
            marker_puts=list(bucket.marker_puts), mutations=list(bucket.mutation_events),
            truncated=bucket.mutation_truncated,
        )


def interrupted(error):
    while error is not None:
        if isinstance(error, (InterruptedError, KeyboardInterrupt, SystemExit)):
            return True
        error = error.__context__
    return False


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
def fixture(revision, tree_sha256, binary: Path, binary_sha256, count, case, *, predecessor=False,
            expected_daemon=None, profile=None):
    if case in ("ms148", "ms148-extended") or (profile is not None and (
            profile not in ("ms148", "ms148-extended") or case != "ms140" or count != 5 or predecessor)):
        raise ValueError("invalid MS-148 profile")
    if (not re.fullmatch(r"[0-9a-f]{40}", revision or "")
            or not re.fullmatch(r"[0-9a-f]{64}", tree_sha256 or "")
            or not re.fullmatch(r"[0-9a-f]{64}", binary_sha256 or "")
            or type(count) is not int or count not in (0, 5)
            or type(case) is not str or not re.fullmatch(r"[a-z0-9_-]{1,32}", case)):
        raise ValueError("invalid fixture parameters")
    _, daemon_id = _daemon_spec(expected_daemon)
    if predecessor and case != "lifecycle":
        raise ValueError("invalid predecessor fixture")
    guarded = predecessor or case == "ms140"
    binary = binary.resolve(strict=True)
    if not binary.is_file() or hashlib.sha256(binary.read_bytes()).hexdigest() != binary_sha256:
        raise ValueError("binary pin mismatch")
    endpoint_ctx = (local_endpoint() if expected_daemon is None
                    else local_endpoint(expected_daemon=expected_daemon))
    def verify_daemon():
        if expected_daemon is None:
            check_daemon()
        else:
            check_daemon(expected_daemon=expected_daemon)
    with lock_fixture(), endpoint_ctx, quiet_diagnostics():
        if replacement.source_pin(replacement.ROOT) != (revision, tree_sha256):
            raise ValueError("source pin changed before launch")
        if ids("container") or ids("network"):
            raise RuntimeError("another MS-110 or MS-120 fixture exists")
        fixture_id = uuid4().hex
        network_name, container_name = f"ms120-fixture-{fixture_id}", f"ms120-silo-{fixture_id}"
        replacement.record("fixture_start", fixture_id=fixture_id, case=case, count=count,
                           network_name=network_name, container_name=container_name,
                           daemon_id=daemon_id, image=replacement.SILO_IMAGE,
                           revision=revision, binary_sha256=binary_sha256,
                           docker_timeout_seconds=10, health_attempts=30, health_seconds=30,
                           cleanup_max_commands=16)
        launch_pending = False
        reconcile = False
        key_dir = None
        run = None
        first_error = None
        stage = "image"
        try:
            docker("image", "inspect", "--format", "{{.Id}}", replacement.SILO_IMAGE)
            stage = "network-create"
            launch_pending = True
            docker("network", "create", "--driver", "bridge", "--label", f"{LABEL}={fixture_id}", network_name)
            launch_pending = False
            stage = "container-create"
            launch_pending = True
            cid = docker("run", "-d", "--rm", "--pull=never", "--name", container_name,
                         "--label", f"{LABEL}={fixture_id}", "--network", network_name,
                         "--publish", "127.0.0.1::9000", "--memory=1g", "--memory-swap=1g",
                         "--cpus=2", "--pids-limit=128", "--tmpfs", f"/data:{replacement.SILO_DATA_TMPFS}",
                         "-e", "MINIO_ROOT_USER=rockstream-local", "-e", "MINIO_ROOT_PASSWORD=rockstream-local-test-only",
                         replacement.SILO_IMAGE, "server", "/data")
            launch_pending = False
            stage = "attestation"
            if not re.fullmatch(r"[0-9a-f]{64}", cid):
                raise RuntimeError("invalid Silo container ID")
            verify_daemon()
            container = replacement.inspect_fixture_container(cid)
            bindings = container["NetworkSettings"]["Ports"]["9000/tcp"]
            if len(bindings) != 1 or bindings[0]["HostIp"] != "127.0.0.1":
                raise RuntimeError("Silo endpoint is not loopback-only")
            port = int(bindings[0]["HostPort"])
            with replacement.backend(port, cid, fixture_id, require_internal=False,
                                     preserve_on_failure=guarded) as store:
                stage = "health"
                deadline = time.monotonic() + 30
                for attempt in range(1, 31):
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Silo readiness deadline")
                    ready = healthy(port)
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Silo readiness deadline")
                    if ready:
                        break
                    time.sleep(0.25)
                else:
                    raise RuntimeError("Silo health request cap")
                replacement.record("health", setup_requests=attempt)
                stage = "scenario"
                label = profile or case
                with base.scenario(binary, store, label, bounded=True) as (raw, _):
                    run = replacement.Run(raw, count, case)
                    if case == "ms140":
                        run.silo_id = cid
                        run.ms140_origin = (time.time_ns() - time.clock_gettime_ns(time.CLOCK_MONOTONIC)) // 1_000_000
                        replacement.record("ms140_clock", origin_ms=run.ms140_origin, uncertainty_ms=100)
                    if guarded:
                        run.bucket.trace_mutations = True
                        initial = run.bucket.inventory()
                        replacement.require(not initial, "MS-140 fixture bucket is not empty")
                        replacement.record("ms140_store_open", inventory=initial, stats=run.bucket.stats())
                        recorded = [0]
                        def record_close(inventory, stats):
                            replacement.record("ms140_store_close", inventory=inventory, stats=stats,
                                               marker_puts=run.bucket.marker_puts,
                                               mutations=run.bucket.mutation_events[recorded[0]:],
                                               truncated=run.bucket.mutation_truncated)
                            recorded[0] = len(run.bucket.mutation_events)
                            if predecessor:
                                replacement.require(not run.bucket.mutation_truncated
                                                    and stats["transport_failure_total"] == 0,
                                                    "incomplete predecessor trace or failed transport")
                        run.bucket.stop_observer = record_close
                    replacement.record_fixture_pin(run, case, revision, tree_sha256, binary_sha256, PG_SETTINGS)
                    if case == "ms140":
                        key_dir = Path(tempfile.mkdtemp(dir="/private/tmp", prefix="ms140-key-"))
                        directory_info = key_dir.lstat()
                        run.ms140_key = key_dir / "key"
                        run.ms140_additional_key_files = []
                        fd = os.open(run.ms140_key, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                        with os.fdopen(fd, "wb") as key:
                            key.write(os.urandom(32))
                        info = run.ms140_key.lstat()
                        run.ms140_key_identity = (info.st_dev, info.st_ino)
                        run.ms140_principal_files = [key_dir / f"principal-{i}" for i in range(3)]
                        run.ms140_principal_identities = []
                        run.ms140_credentials = []
                        for path in run.ms140_principal_files:
                            credential = os.urandom(16).hex()
                            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                            with os.fdopen(fd, "w", encoding="ascii") as principal:
                                principal.write(credential)
                            info = path.lstat()
                            run.ms140_principal_identities.append((info.st_dev, info.st_ino))
                            run.ms140_credentials.append(credential)
                        replacement.record(
                            "key_custody_metadata",
                            directory={"name": key_dir.name, "device": directory_info.st_dev,
                                       "inode": directory_info.st_ino, "uid": directory_info.st_uid,
                                       "mode": stat.S_IMODE(directory_info.st_mode)},
                            files=[{"name": path.name, "device": info.st_dev, "inode": info.st_ino,
                                    "uid": info.st_uid, "mode": stat.S_IMODE(info.st_mode),
                                    "size": info.st_size, "links": info.st_nlink}
                                   for path in [run.ms140_key, *run.ms140_principal_files]
                                   for info in [path.lstat()]])
                        from native_ms130_oracle import SQL
                        run.ms140_sql = SQL[0]
                        run.ms140_target = "sales"
                        run.ms140_direct = False
                        yield run, base, replacement
                    else:
                        yield run, base, replacement
        except BaseException as error:
            first_error = error
            reconcile = launch_pending or interrupted(error) or guarded
            frames = traceback.extract_tb(error.__traceback__, limit=-12)
            replacement.record("first_failure", stage=stage, kind=type(error).__name__,
                               locations=[(Path(f.filename).name, f.lineno, f.name) for f in frames])
            replacement.record("failure", kind=type(error).__name__,
                               locations=[(Path(f.filename).name, f.lineno, f.name) for f in frames])
            if guarded and run is not None:
                record_pending_ms140(run)
            if launch_pending or interrupted(error):
                raise
            raise RuntimeError("fixture or case failed; raw diagnostics suppressed") from None
        finally:
            if reconcile:
                replacement.record("reconciliation_required", fixture_id=fixture_id, stage=stage,
                                   network_name=network_name, container_name=container_name,
                                   daemon_id=daemon_id)
                if key_dir is not None:
                    replacement.record("key_custody", directory=str(key_dir))
            else:
                try:
                    verify_daemon()
                    cleanup(fixture_id, container_name, network_name)
                    verify_daemon()
                    if key_dir is not None:
                        expected_keys = [(run.ms140_key, run.ms140_key_identity)]
                        expected_keys.extend(zip(run.ms140_principal_files,
                                                 run.ms140_principal_identities))
                        expected_keys.extend(run.ms140_additional_key_files)
                        remove_key_material(key_dir, expected_keys)
                except BaseException as cleanup_error:
                    replacement.record("reconciliation_required", fixture_id=fixture_id, stage="cleanup",
                                       network_name=network_name, container_name=container_name,
                                       daemon_id=daemon_id)
                    replacement.record("cleanup_failure", stage="cleanup",
                                       kind=type(cleanup_error).__name__,
                                       first_failure_kind=type(first_error).__name__ if first_error else None)
                    if key_dir is not None:
                        replacement.record("key_custody", directory=str(key_dir))
                    if first_error is None:
                        raise
                else:
                    replacement.record("cleanup_verified", fixture_id=fixture_id)
