#!/usr/bin/env python3
"""Bounded one-run MS-140 G2 Silo chart lifecycle smoke; omit --run for the offline plan."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import secrets
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote

SCRIPT_ROOT = Path(__file__).resolve().parents[1]
CANDIDATE_REPOSITORY = "rockstream2"
SILO_IMAGE = "pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329"
CURL_IMAGE = "curlimages/curl@sha256:94e9e444bcba979c2ea12e27ae39bee4cd10bc7041a472c4727a558e213744e6"
NODE_IMAGE = "rancher/k3s:v1.35.5-k3s1"
TASK_TIMEOUT = 900
CLEANUP_TIME_RESERVE = 240
WORK_TIMEOUT = TASK_TIMEOUT - CLEANUP_TIME_RESERVE
PHASE_TIMEOUT = 125
MAX_OPERATOR_COMMANDS = 200
CLEANUP_COMMAND_RESERVE = 64
WORK_COMMAND_LIMIT = MAX_OPERATOR_COMMANDS - CLEANUP_COMMAND_RESERVE
MAX_PORT_FORWARDS = 12
MAX_INVENTORY_CALLS = 5
MAX_PROGRESS_QUERIES = 4
MAX_DRIVER_PHASES = 3
DRIVER_BUILD_TIMEOUT = 180
MAX_COMMAND_OUTPUT = 1 << 20
COMMAND_READ_CHUNK = 64 << 10
PORT_FORWARD_READY_TIMEOUT = 15
MAX_STOP_WATCH_EVENTS = 64
MAX_STOP_ABSENCE_POLLS = 18
STOP_ABSENCE_POLL_INTERVAL = 2
STOP_POD_LIST_TIMEOUT = 5
STOP_ABSENCE_MAX_SECONDS = (
    MAX_STOP_ABSENCE_POLLS * STOP_POD_LIST_TIMEOUT
    + (MAX_STOP_ABSENCE_POLLS - 1) * STOP_ABSENCE_POLL_INTERVAL
)
STOP_WATCH_TIMEOUT = 3
MAX_TOTAL_LOG_BYTES = 16 << 20
CLEANUP_LOG_RESERVE = 2 << 20
WORK_LOG_LIMIT = MAX_TOTAL_LOG_BYTES - CLEANUP_LOG_RESERVE
MAX_INVENTORY_OBJECTS = 32
MAX_INVENTORY_BYTES = 1 << 20
MAX_TOKENS_BYTES = 4096
TASK_PASSWORD_BYTES = 43
MAX_CLUSTER_MEMORY = "2g"
ROCKSTREAM_MEMORY = "512Mi"
SILO_MEMORY = "256Mi"
BOOTSTRAP_MEMORY = "64Mi"
PVC_SIZE = "1Gi"
TEST_PASSWORD = "rockstream-local-test-only"
DRIVER_API_CALLS = {"write": 40, "recover": 34, "winner": 12}
DRIVER_CONNECTION_ATTEMPTS = 4  # three authenticated connections and one expected 28P01
# Probe intervals describe kubelet scheduling, not hard request ceilings.
CHART_PROBE_CONFIGURATION = {
    "silo_startup": {"failure_threshold": 30, "period_seconds": 2},
    "silo_readiness": {"failure_threshold": 3, "period_seconds": 5},
    "rockstream_startup": {"failure_threshold": 90, "period_seconds": 2},
    "rockstream_readiness": {"failure_threshold": 3, "period_seconds": 5},
    "rockstream_liveness": {"failure_threshold": 6, "period_seconds": 10},
    "note": "Configured probe cadence is recorded; kubelet scheduling is not a hard request ceiling.",
}


class SmokeError(RuntimeError):
    pass


class _CommandOutputTooLarge(Exception):
    pass


@dataclass(frozen=True)
class Candidate:
    tag: str
    revision: str
    digest: str
    manifest_digest: str
    config_digest: str

    @property
    def reference(self) -> str:
        return f"{CANDIDATE_REPOSITORY}:{self.tag}"


@dataclass(frozen=True)
class Inventory:
    objects: tuple[tuple[str, int, str], ...]
    total_bytes: int

    @property
    def digest(self) -> str:
        canonical = json.dumps(self.objects, ensure_ascii=False, separators=(",", ":")).encode()
        return hashlib.sha256(canonical).hexdigest()


@dataclass(frozen=True)
class OwnerIdentity:
    pod_uid: str
    node: str
    container_id: str
    restart_count: int


@dataclass(frozen=True)
class PausedOwner:
    identity: OwnerIdentity
    pid: int


def candidate_from_inputs(tag: str, revision: str, digest: str,
                          manifest_digest: str, config_digest: str) -> Candidate:
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", tag):
        raise SmokeError("candidate tag is malformed")
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise SmokeError("candidate revision must be a full lowercase 40-character Git commit")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise SmokeError("candidate index/repository digest must be a full lowercase SHA-256")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", manifest_digest):
        raise SmokeError("candidate platform manifest digest must be a full lowercase SHA-256")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", config_digest):
        raise SmokeError("candidate config digest must be a full lowercase SHA-256")
    return Candidate(tag, revision, digest, manifest_digest, config_digest)


def private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, parents=True, exist_ok=False)
    path.chmod(0o700)


def parse_inventory(xml: bytes) -> Inventory:
    if len(xml) > MAX_INVENTORY_BYTES:
        raise SmokeError("Silo inventory response exceeded 1 MiB")
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as error:
        raise SmokeError("Silo inventory response was malformed XML") from error
    if root.findtext("{*}IsTruncated") != "false":
        raise SmokeError("Silo inventory must be a complete ListObjectsV2 response")
    entries: list[tuple[str, int, str]] = []
    total = 0
    for item in root.findall("{*}Contents"):
        key = item.findtext("{*}Key")
        size_text = item.findtext("{*}Size")
        etag = item.findtext("{*}ETag", default="")
        if (key is None or size_text is None or not size_text.isascii()
                or not size_text.isdecimal() or len(size_text) > 7):
            raise SmokeError("Silo inventory contains malformed or oversized object metadata")
        size = int(size_text)
        if size > MAX_INVENTORY_BYTES:
            raise SmokeError("Silo inventory object exceeded the 1 MiB byte cap")
        total += size
        entries.append((key, size, etag))
    if (len(entries) > MAX_INVENTORY_OBJECTS or total > MAX_INVENTORY_BYTES
            or len({key for key, _, _ in entries}) != len(entries)):
        raise SmokeError("task Silo bucket exceeded 32 objects or 1 MiB")
    return Inventory(tuple(sorted(entries)), total)


def image_identity(raw: str, *, platform_name: str | None = None,
                   digest: str | None = None, manifest_digest: str | None = None,
                   revision: str | None = None) -> dict[str, Any]:
    images = json.loads(raw)
    if len(images) != 1 or not isinstance(images[0], dict):
        raise SmokeError("candidate Docker image inspection was ambiguous")
    image = images[0]
    if platform_name and f"{image.get('Os')}/{image.get('Architecture')}" != platform_name:
        raise SmokeError("candidate OCI image is not linux/arm64")
    if digest and not any(digest == value or value.endswith("@" + digest)
                          for value in (image.get("RepoDigests") or [])):
        raise SmokeError("local candidate image does not match the supplied index/repository digest")
    if manifest_digest and image.get("Id") != manifest_digest:
        raise SmokeError("local candidate image Id does not match the supplied platform manifest digest")
    if revision and (image.get("Config", {}).get("Labels") or {}).get(
        "org.opencontainers.image.revision"
    ) != revision:
        raise SmokeError("local candidate image has the wrong source revision label")
    return image


def owner_identity(pod: dict[str, Any]) -> OwnerIdentity:
    metadata = pod.get("metadata") if isinstance(pod, dict) else None
    spec = pod.get("spec") if isinstance(pod, dict) else None
    status = pod.get("status") if isinstance(pod, dict) else None
    if not all(isinstance(value, dict) for value in (metadata, spec, status)):
        raise SmokeError("Rockstream Pod, node, or container identity is malformed")
    uid = metadata.get("uid")
    node = spec.get("nodeName")
    containers = status.get("containerStatuses")
    if not isinstance(containers, list):
        raise SmokeError("Rockstream Pod has no container status list")
    app = next((item for item in containers
                if isinstance(item, dict) and item.get("name") == "rockstream"), None)
    if (not isinstance(uid, str) or not uid or not isinstance(node, str) or not node
            or not isinstance(app, dict)):
        raise SmokeError("Rockstream Pod, node, or container identity is missing")
    container_id = app.get("containerID")
    restarts = app.get("restartCount")
    state = app.get("state")
    if (not isinstance(container_id, str) or not container_id.startswith("containerd://")
            or not isinstance(restarts, int) or restarts != 0 or not isinstance(state, dict)
            or not state.get("running")):
        raise SmokeError("Rockstream owner is not the expected running zero-restart container")
    return OwnerIdentity(uid, node, container_id, restarts)


def owner_matches(pod: dict[str, Any], identity: OwnerIdentity) -> bool:
    try:
        return owner_identity(pod) == identity
    except SmokeError:
        return False


def pod_identity_fields_match(pod: dict[str, Any], identity: OwnerIdentity) -> bool:
    if not isinstance(pod, dict):
        return False
    metadata = pod.get("metadata")
    spec = pod.get("spec")
    status = pod.get("status")
    containers = status.get("containerStatuses") if isinstance(status, dict) else None
    if not isinstance(metadata, dict) or not isinstance(spec, dict) or not isinstance(containers, list):
        return False
    app = next((item for item in containers
                if isinstance(item, dict) and item.get("name") == "rockstream"), None)
    return (isinstance(app, dict)
            and metadata.get("uid") == identity.pod_uid
            and spec.get("nodeName") == identity.node
            and app.get("containerID") == identity.container_id
            and app.get("restartCount") == identity.restart_count)


def normalized_status_image(candidate: Candidate) -> str:
    return f"docker.io/library/{candidate.reference}"


def image_status_matches(status: dict[str, Any], candidate: Candidate) -> bool:
    return (status.get("image") == normalized_status_image(candidate)
            and status.get("imageID") == candidate.config_digest)


def parse_terminal_watch(raw: bytes, identity: OwnerIdentity,
                         expected_pod: str | None = None) -> dict[str, Any]:
    if not raw or len(raw) > MAX_COMMAND_OUTPUT:
        raise SmokeError("Pod watch replay was empty or exceeded 1 MiB")
    terminal: dict[str, Any] | None = None
    deleted = False
    count = 0
    for line in raw.splitlines():
        if not line:
            continue
        count += 1
        if count > MAX_STOP_WATCH_EVENTS:
            raise SmokeError("Pod watch replay exceeded 64 events")
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise SmokeError("Pod watch replay contained malformed JSON") from error
        if not isinstance(event, dict) or event.get("type") not in ("MODIFIED", "DELETED"):
            raise SmokeError("Pod watch replay contained an error, gap, or unexpected event type")
        if deleted:
            raise SmokeError("Pod watch replay contained an event after predecessor deletion")
        pod = event.get("object")
        if not isinstance(pod, dict):
            raise SmokeError("Pod watch event omitted its object")
        metadata = pod.get("metadata")
        spec = pod.get("spec")
        status = pod.get("status")
        statuses = status.get("containerStatuses") if isinstance(status, dict) else None
        if (not isinstance(metadata, dict) or not isinstance(spec, dict)
                or not isinstance(statuses, list)):
            raise SmokeError("Pod watch event omitted identity or container status fields")
        app = next((item for item in statuses
                    if isinstance(item, dict) and item.get("name") == "rockstream"), None)
        if (metadata.get("uid") != identity.pod_uid
                or (expected_pod is not None and metadata.get("name") != expected_pod)
                or spec.get("nodeName") != identity.node
                or not isinstance(app, dict)
                or app.get("containerID") != identity.container_id
                or app.get("restartCount") != identity.restart_count):
            raise SmokeError("Pod watch replay changed predecessor UID, node, container, or restart count")
        state = app.get("state")
        if not isinstance(state, dict):
            raise SmokeError("Pod watch event omitted the exact container state")
        terminated = state.get("terminated")
        if terminal is not None and terminated is None:
            raise SmokeError("Pod watch replay reverted after graceful termination")
        if terminated is not None:
            if (not isinstance(terminated, dict) or terminated.get("exitCode") != 0
                    or terminated.get("reason") != "Completed"):
                raise SmokeError("Pod watch replay did not confirm graceful exit 0")
            terminated_container = terminated.get("containerID")
            if terminated_container is not None and terminated_container != identity.container_id:
                raise SmokeError("Pod watch termination state named a different container")
            terminal = {
                "pod_uid": identity.pod_uid,
                "node": identity.node,
                "container_id": identity.container_id,
                "restart_count": identity.restart_count,
                "exit_code": terminated.get("exitCode"),
                "reason": terminated.get("reason"),
                "finished_at": terminated.get("finishedAt"),
            }
        if event["type"] == "DELETED":
            deleted = True
    if terminal is None or not deleted:
        raise SmokeError("Pod watch replay lacked exact Completed/0 and DELETED events")
    terminal["watch_events"] = count
    return terminal


def progress_signature(raw: str) -> tuple[str, str, str, int]:
    fields = raw.strip().split("|")
    if len(fields) < 4 or any(not fields[index].isdecimal() for index in range(4)):
        raise SmokeError("rockstream_progress() returned malformed core progress fields")
    return fields[0], fields[1], fields[2], int(fields[3])


def plan(candidate: Candidate | None = None, source_checkout: Path | None = None,
         docker_socket: str | None = None) -> dict[str, Any]:
    return {
        "versions": {"k3d": "5.9.0", "k3s_image": NODE_IMAGE},
        "candidate": ({"image": candidate.reference, "revision": candidate.revision,
                       "index_digest": candidate.digest, "manifest_digest": candidate.manifest_digest,
                       "config_digest": candidate.config_digest}
                      if candidate else None),
        "source_checkout": str(source_checkout) if source_checkout else None,
        "docker_socket": docker_socket,
        "cluster": {"servers": 1, "agents": 0, "server_memory": MAX_CLUSTER_MEMORY,
                    "node_architecture": "arm64", "api_bind_address": "127.0.0.1"},
        "limits": {
            "task_seconds": TASK_TIMEOUT,
            "work_seconds": WORK_TIMEOUT,
            "cleanup_reserve_seconds": CLEANUP_TIME_RESERVE,
            "driver_phase_timeout_seconds": PHASE_TIMEOUT,
            "operator_cli_invocations_total": MAX_OPERATOR_COMMANDS,
            "operator_cli_work_invocations": WORK_COMMAND_LIMIT,
            "reserved_safety_and_cleanup_invocations": CLEANUP_COMMAND_RESERVE,
            "loopback_port_forwards": MAX_PORT_FORWARDS,
            "silo_inventory_gets": MAX_INVENTORY_CALLS,
            "progress_selects": MAX_PROGRESS_QUERIES,
            "w1g_driver_phases": MAX_DRIVER_PHASES,
            "w1g_fixture_driver_api_calls": sum(DRIVER_API_CALLS.values()),
            "w1g_driver_api_calls_by_phase": DRIVER_API_CALLS,
            "w1g_driver_connection_attempts": DRIVER_CONNECTION_ATTEMPTS,
            "silo_inventory_objects": MAX_INVENTORY_OBJECTS,
            "silo_inventory_response_bytes": MAX_INVENTORY_BYTES,
            "token_file_bytes": MAX_TOKENS_BYTES,
            "task_password_bytes": TASK_PASSWORD_BYTES,
            "command_output_bytes_each": MAX_COMMAND_OUTPUT,
            "port_forward_ready_timeout_seconds": PORT_FORWARD_READY_TIMEOUT,
            "port_forward_output_bytes": MAX_COMMAND_OUTPUT,
            "combined_command_log_bytes": MAX_TOTAL_LOG_BYTES,
            "work_command_log_bytes": WORK_LOG_LIMIT,
            "reserved_cleanup_log_bytes": CLEANUP_LOG_RESERVE,
            "driver_prebuild_timeout_seconds": DRIVER_BUILD_TIMEOUT,
            "driver_prebuild_jobs": 2,
            "replacement_pod_poll_interval_seconds": 2,
            "stop_pod_absence_poll_attempts": MAX_STOP_ABSENCE_POLLS,
            "stop_pod_absence_poll_interval_seconds": STOP_ABSENCE_POLL_INTERVAL,
            "stop_pod_list_timeout_seconds": STOP_POD_LIST_TIMEOUT,
            "stop_pod_absence_max_seconds": STOP_ABSENCE_MAX_SECONDS,
            "stop_watch_timeout_seconds": STOP_WATCH_TIMEOUT,
            "stop_watch_event_limit": MAX_STOP_WATCH_EVENTS,
            "rockstream_memory": ROCKSTREAM_MEMORY,
            "silo_memory": SILO_MEMORY,
            "bucket_bootstrap_memory": BOOTSTRAP_MEMORY,
            "silo_pvc": PVC_SIZE,
            "k3d_server_memory": MAX_CLUSTER_MEMORY,
        },
        "operator_controls": {
            "inventory": "five bounded S3 ListObjectsV2 GETs via task-only loopback port-forwards",
            "chart_init": "successful init has one PUT and only on 409 one location GET; kubelet retries after failure are outside the operator request cap",
            "progress": "four read-only SELECT * FROM rockstream_progress() via task-only PGPASSFILE using the exact 43-byte mounted task password",
            "driver": "existing frozen G2 W1-G chart fixture: write/recover/winner; no fixture redesign",
            "deletion": "no S3 object or bucket DELETE, no Helm uninstall, no kubectl delete, no force-delete; exact task k3d cluster deletion only after owner exit 0 and Pod absence",
            "stop_proof": "scale replicas to zero; allow at most 18 Pod-list polls at 2 seconds each, each with a 5-second timeout (124 seconds total maximum); replay exact pre-scale resourceVersion watch and independently check selected Pod list empty",
        },
        "coverage": {
            "scope": "one task-owned k3d server, one chart Pod at a time, one Silo PVC, G2 W1-G restart/recovery plus same-Pod owner checks",
            "internal_silo_requests": "G2 fixture API-method calls and operator GETs are counted separately; Rockstream-to-Silo requests are unmetered, while kubelet image pulls, probe scheduling, and failed init retries are not counted",
            "not_claimed": ["G3a full qualification", "cross-Pod or cross-home fencing", "live stale-writer fencing",
                            "provider qualification", "multi-node behavior", "production readiness"],
        },
        "chart_probe_configuration": CHART_PROBE_CONFIGURATION,
        "network": "candidate OCI imported locally; kubelet may pull the exact digest-pinned Silo/curl chart dependencies; app pullPolicy Never and task namespace deny-all",
        "in_place": "unmodified pinned Helm chart and its native Silo sidecar, no post-renderer or request meter",
    }


def parse_cluster_list(raw: bytes) -> list[dict[str, Any]]:
    data = json.loads(raw)
    if isinstance(data, dict):
        data = data.get("clusters")
    if not isinstance(data, list) or any(
        not isinstance(item, dict) or not isinstance(item.get("name"), str) for item in data
    ):
        raise SmokeError("k3d cluster list was malformed; refusing ownership-sensitive action")
    return data


def safe_output(data: bytes, secrets_to_redact: list[str]) -> bytes:
    text = data.decode("utf-8", errors="replace")
    for secret in secrets_to_redact:
        if secret:
            text = text.replace(secret, "[redacted]")
    return text.encode("utf-8")[-MAX_COMMAND_OUTPUT:]


class Run:
    def __init__(self, results: Path, source_checkout: Path, docker_socket: str):
        self.results = results
        self.source_checkout = source_checkout
        self.task_deadline = time.monotonic() + TASK_TIMEOUT
        self.work_deadline = self.task_deadline - CLEANUP_TIME_RESERVE
        self.cleanup_mode = False
        self.secrets = [TEST_PASSWORD]
        self.command_count = 0
        self.work_command_count = 0
        self.safety_command_count = 0
        self.port_forward_count = 0
        self.inventory_calls = 0
        self.progress_queries = 0
        self.driver_phases: list[str] = []
        self.total_log_bytes = 0
        self.work_log_bytes = 0
        self.safety_log_bytes = 0
        self.termination_evidence: list[dict[str, Any]] = []
        self.cluster_created = False
        self.cluster_creation_uncertain = False
        self.chart_may_exist = False
        self.operator_env: dict[str, str] | None = None
        self.candidate_image: dict[str, Any] | None = None
        self.paused: PausedOwner | None = None
        self.owner: OwnerIdentity | None = None
        self.kubeconfig = results / "kubeconfig"
        self.password = results / "password"
        self.tokens = results / "tokens"
        self.pgpass = results / "pgpass"
        self.target_dir = results / "cargo-target"
        self.docker_socket = docker_socket
        if not docker_socket.startswith("unix://") or not docker_socket[7:]:
            raise SmokeError("Docker endpoint must be an explicit unix:///path socket")
        socket_path = Path(docker_socket[7:])
        if not socket_path.is_absolute() or not socket_path.exists():
            raise SmokeError("explicit local Docker Unix socket does not exist")
        if not socket_path.is_socket():
            raise SmokeError("explicit Docker endpoint is not a Unix socket")

    @property
    def deadline(self) -> float:
        return self.task_deadline if self.cleanup_mode else self.work_deadline

    def isolated_env(self, *, docker: bool = False) -> dict[str, str]:
        env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": str(self.results / "tool-home"),
            "KUBECONFIG": str(self.kubeconfig),
            "DOCKER_CONFIG": str(self.results / "docker-config"),
        }
        if docker:
            env["DOCKER_HOST"] = self.docker_socket
        return env

    def _log(self, label: str, output: bytes, *, safety: bool = False) -> None:
        clean_label = re.sub(r"[^A-Za-z0-9_.-]", "_", label)
        redacted = safe_output(output, self.secrets)
        if safety:
            self.safety_log_bytes += len(redacted)
            if self.safety_log_bytes > CLEANUP_LOG_RESERVE:
                raise SmokeError("reserved 2 MiB safety/cleanup log allowance was exhausted")
        else:
            self.work_log_bytes += len(redacted)
            if self.work_log_bytes > WORK_LOG_LIMIT:
                raise SmokeError("work logs exhausted the 14 MiB allowance reserved before cleanup")
        self.total_log_bytes = self.work_log_bytes + self.safety_log_bytes
        (self.results / f"{clean_label}.log").write_bytes(redacted)

    def _reserve_cli(self, *, safety: bool = False) -> None:
        if safety:
            if self.safety_command_count >= CLEANUP_COMMAND_RESERVE:
                raise SmokeError("reserved 64 safety/cleanup CLI invocations were exhausted")
            self.safety_command_count += 1
        else:
            if self.work_command_count >= WORK_COMMAND_LIMIT:
                raise SmokeError("work reached its 136 CLI invocation limit; 64 remain for safety/cleanup")
            self.work_command_count += 1
        self.command_count += 1

    @staticmethod
    def _close_process_pipes(process: subprocess.Popen[bytes]) -> None:
        for stream in (process.stdout, process.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass

    @staticmethod
    def _signal_process_group(process: subprocess.Popen[bytes], sig: int) -> None:
        try:
            if os.name == "posix":
                os.killpg(process.pid, sig)
            elif sig == signal.SIGTERM:
                process.terminate()
            else:
                process.kill()
        except ProcessLookupError:
            pass

    def _stop_process(self, process: subprocess.Popen[bytes]) -> None:
        try:
            # A fresh session gives this operation an owned process group. Signal it
            # only while its leader PID has not been reaped, then wait at most 3s.
            if process.returncode is None:
                self._signal_process_group(process, signal.SIGKILL)
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired as error:
                raise SmokeError("task subprocess group did not reap within its 3-second kill bound") from error
        finally:
            self._close_process_pipes(process)

    def _collect_process_output(
        self, process: subprocess.Popen[bytes], argv: list[str], deadline: float, timeout: float,
    ) -> tuple[bytes, bytes, int]:
        if process.stdout is None or process.stderr is None:
            raise SmokeError("command pipes were not created")
        streams = [process.stdout, process.stderr]
        for stream in streams:
            os.set_blocking(stream.fileno(), False)
        out = bytearray()
        err = bytearray()
        buffers = {process.stdout: out, process.stderr: err}
        while streams:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(argv, timeout)
            try:
                readable, _, _ = select.select(streams, [], [], remaining)
            except InterruptedError:
                continue
            if not readable:
                raise subprocess.TimeoutExpired(argv, timeout)
            for stream in readable:
                available = MAX_COMMAND_OUTPUT - len(out) - len(err)
                try:
                    chunk = os.read(stream.fileno(), min(COMMAND_READ_CHUNK, available + 1))
                except BlockingIOError:
                    continue
                if not chunk:
                    streams.remove(stream)
                    continue
                if len(chunk) > available:
                    raise _CommandOutputTooLarge
                buffers[stream].extend(chunk)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(argv, timeout)
        try:
            returncode = process.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            raise subprocess.TimeoutExpired(argv, timeout) from None
        return bytes(out), bytes(err), returncode

    def command(self, label: str, argv: list[str], *, timeout: int = 30,
                env: dict[str, str] | None = None, check: bool = True,
                cwd: Path | None = None, sensitive_stdout: bool = False,
                safety: bool = False) -> subprocess.CompletedProcess[bytes]:
        safety = safety or self.cleanup_mode
        self._reserve_cli(safety=safety)
        started = time.monotonic()
        remaining = self.deadline - started
        if remaining <= 0:
            raise SmokeError("15-minute task deadline exhausted")
        effective_timeout = min(timeout, remaining)
        deadline = started + effective_timeout
        if env is not None:
            actual_env = env
        elif self.operator_env is not None:
            actual_env = self.isolated_env(docker=bool(argv and argv[0] in ("docker", "k3d")))
        else:
            raise SmokeError("isolated operator environment was not initialized")
        process = subprocess.Popen(
            argv, cwd=cwd or SCRIPT_ROOT, env=actual_env, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        )
        try:
            try:
                stdout_bytes, stderr_bytes, returncode = self._collect_process_output(
                    process, argv, deadline, effective_timeout,
                )
            except subprocess.TimeoutExpired as error:
                self._stop_process(process)
                self._log(f"{label}-timeout", b"[command timed out]", safety=safety)
                raise SmokeError(f"{label} exceeded its named timeout") from error
            except _CommandOutputTooLarge as error:
                self._stop_process(process)
                self._log(f"{label}-output-limit", b"[combined command output exceeded 1 MiB]",
                          safety=safety)
                raise SmokeError(f"{label} exceeded the 1 MiB combined command-output bound") from error
            except BaseException:
                self._stop_process(process)
                raise
        finally:
            self._close_process_pipes(process)
        result = subprocess.CompletedProcess(argv, returncode, stdout_bytes, stderr_bytes)
        if self.tokens.exists():
            if self.tokens.stat().st_size > MAX_TOKENS_BYTES:
                raise SmokeError("driver token file exceeded its 4 KiB bound")
            self.secrets.extend(self.tokens.read_text(encoding="utf-8", errors="ignore").splitlines())
        stdout = b"[sensitive stdout omitted]" if sensitive_stdout else result.stdout
        self._log(label, stdout + b"\n--- stderr ---\n" + result.stderr, safety=safety)
        if check and result.returncode:
            raise SmokeError(f"{label} failed with exit {result.returncode}; see private results")
        return result

    def kubectl(self, context: str, namespace: str | None, args: list[str], label: str,
                *, timeout: int = 30, check: bool = True, safety: bool = False,
                sensitive_stdout: bool = False) -> subprocess.CompletedProcess[bytes]:
        command = ["kubectl", "--kubeconfig", str(self.kubeconfig), "--context", context]
        if namespace:
            command += ["--namespace", namespace]
        return self.command(
            label, command + args, timeout=timeout, check=check, safety=safety,
            sensitive_stdout=sensitive_stdout,
        )

    def port_forward(self, context: str, namespace: str, pod: str, remote_port: int,
                     label: str) -> tuple[subprocess.Popen[bytes], int]:
        if self.port_forward_count >= MAX_PORT_FORWARDS:
            raise SmokeError("loopback port-forward ceiling of 12 was exhausted")
        self._reserve_cli()
        self.port_forward_count += 1
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            local_port = int(reserve.getsockname()[1])
        command = ["kubectl", "--kubeconfig", str(self.kubeconfig), "--context", context,
                   "--namespace", namespace, "port-forward", "--address", "127.0.0.1",
                   f"pod/{pod}", f"{local_port}:{remote_port}"]
        process = subprocess.Popen(command, cwd=SCRIPT_ROOT, env=self.isolated_env(),
                                   stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        handed_off = False
        captured = bytearray()
        deadline = min(self.deadline, time.monotonic() + PORT_FORWARD_READY_TIMEOUT)
        marker = f"127.0.0.1:{local_port} -> {remote_port}".encode()
        try:
            if process.stdout is None:
                raise SmokeError(f"{label} port-forward output pipe was not created")
            os.set_blocking(process.stdout.fileno(), False)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise SmokeError(f"{label} did not bind the requested loopback port before timeout")
                try:
                    readable, _, _ = select.select([process.stdout], [], [], remaining)
                except InterruptedError:
                    continue
                if not readable:
                    raise SmokeError(f"{label} did not bind the requested loopback port before timeout")
                available = MAX_COMMAND_OUTPUT - len(captured)
                try:
                    chunk = os.read(process.stdout.fileno(), min(COMMAND_READ_CHUNK, available + 1))
                except BlockingIOError:
                    continue
                if not chunk:
                    raise SmokeError(f"{label} exited before binding the requested loopback port")
                if len(chunk) > available:
                    raise SmokeError(f"{label} exceeded the 1 MiB port-forward output bound")
                captured.extend(chunk)
                if marker in captured:
                    self._log(f"{label}-forward", bytes(captured))
                    handed_off = True
                    return process, local_port
        finally:
            if not handed_off:
                self.stop_forward(process)

    def stop_forward(self, process: subprocess.Popen[bytes]) -> None:
        self._stop_process(process)

    def inventory(self, context: str, namespace: str, pod: str,
                  bucket: str, label: str) -> Inventory:
        if self.inventory_calls >= MAX_INVENTORY_CALLS:
            raise SmokeError("Silo inventory GET ceiling of five was exhausted")
        self.inventory_calls += 1
        forward, port = self.port_forward(context, namespace, pod, 9000, label)
        config = self.results / "silo-curl.conf"
        try:
            config.write_text(
                f'aws-sigv4 = "aws:amz:us-east-1:s3"\n'
                f'user = "rockstream-local:{TEST_PASSWORD}"\n'
                f'max-time = 5\nmax-filesize = {MAX_INVENTORY_BYTES}\nhttp1.1\n'
                f'url = "http://127.0.0.1:{port}/{bucket}?list-type=2"\n',
                encoding="utf-8",
            )
            config.chmod(0o600)
            env = self.isolated_env()
            env["NO_PROXY"] = "127.0.0.1,localhost"
            output = self.command("inventory-" + label, [
                "curl", "--noproxy", "*", "--config", str(config), "--silent", "--show-error",
                "--max-time", "5", "--max-filesize", str(MAX_INVENTORY_BYTES),
            ], timeout=8, env=env, sensitive_stdout=True)
            return parse_inventory(output.stdout)
        finally:
            try:
                self.stop_forward(forward)
            finally:
                config.unlink(missing_ok=True)

    def write_task_password(self) -> None:
        if self.password.exists():
            raise SmokeError("private task password path unexpectedly exists")
        secret = secrets.token_urlsafe(32)
        if re.fullmatch(r"[A-Za-z0-9_-]{43}", secret) is None:
            raise SmokeError("generated task password did not match its 43-byte URL-safe bound")
        self.password.write_text(secret, encoding="ascii")
        self.password.chmod(0o600)
        self.secrets.append(secret)

    def read_task_password(self) -> str:
        try:
            raw = self.password.read_bytes()
        except OSError as error:
            raise SmokeError("private task password file is unavailable") from error
        if re.fullmatch(rb"[A-Za-z0-9_-]{43}", raw) is None:
            raise SmokeError("private task password file is not the exact 43-byte URL-safe secret")
        return raw.decode("ascii")

    def progress(self, context: str, namespace: str, pod: str, label: str) -> str:
        if self.progress_queries >= MAX_PROGRESS_QUERIES:
            raise SmokeError("read-only progress SELECT ceiling of four was exhausted")
        self.progress_queries += 1
        forward, port = self.port_forward(context, namespace, pod, 55432, label)
        try:
            self.pgpass.write_text(
                f"127.0.0.1:{port}:rockstream:rockstream_local:{self.read_task_password()}\n",
                encoding="utf-8",
            )
            self.pgpass.chmod(0o600)
            env = self.isolated_env()
            env["PGPASSFILE"] = str(self.pgpass)
            result = self.command("progress-" + label, [
                "psql", "--no-psqlrc", "--no-password", "--quiet", "--tuples-only",
                "--no-align", "--set=ON_ERROR_STOP=1", "--host=127.0.0.1",
                f"--port={port}", "--username=rockstream_local", "--dbname=rockstream",
                "--command=SELECT * FROM rockstream_progress()",
            ], timeout=10, env=env)
            return result.stdout.decode("utf-8", errors="replace").strip()
        finally:
            try:
                self.stop_forward(forward)
            finally:
                self.pgpass.unlink(missing_ok=True)

    def verify_candidate_source(self, candidate: Candidate) -> None:
        head = self.command("candidate-source-head", ["git", "rev-parse", "HEAD"], timeout=5,
                            cwd=self.source_checkout).stdout.decode().strip()
        if head != candidate.revision:
            raise SmokeError("explicit source checkout HEAD does not equal candidate revision")
        self.command("candidate-source-commit", [
            "git", "cat-file", "-e", f"{candidate.revision}^{{commit}}",
        ], timeout=5, cwd=self.source_checkout)
        status = self.command("candidate-source-clean", ["git", "status", "--porcelain"], timeout=5,
                              cwd=self.source_checkout).stdout
        if status:
            raise SmokeError("candidate source checkout is not clean")
        # The image, chart and test fixture must all name the same immutable revision.
        if not (self.source_checkout / "deploy/helm/rockstream/Chart.yaml").is_file():
            raise SmokeError("candidate checkout does not contain the pinned Helm chart")

    def cargo_env(self) -> dict[str, str]:
        env = self.isolated_env()
        env["CARGO_HOME"] = os.environ.get("CARGO_HOME", str(Path.home() / ".cargo"))
        env["RUSTUP_HOME"] = os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup"))
        if os.environ.get("RUSTUP_TOOLCHAIN"):
            env["RUSTUP_TOOLCHAIN"] = os.environ["RUSTUP_TOOLCHAIN"]
        env["CARGO_TARGET_DIR"] = str(self.target_dir)
        env["CARGO_BUILD_JOBS"] = "2"
        env["CARGO_NET_OFFLINE"] = "true"
        return env

    def prebuild_driver(self) -> None:
        if self.target_dir.exists():
            raise SmokeError("private prebuild target already exists; refusing reuse")
        self.command("driver-prebuild", [
            "cargo", "test", "--quiet", "-p", "rock-cli", "--locked", "--offline",
            "--test", "local_quickstart", "--no-run",
        ], timeout=DRIVER_BUILD_TIMEOUT, env=self.cargo_env(), cwd=self.source_checkout)

    def verify_tooling(self, candidate: Candidate) -> None:
        self.operator_env = self.isolated_env(docker=True)
        for tool in ("docker", "k3d", "kubectl", "helm", "cargo", "rustc", "curl", "psql"):
            if shutil.which(tool) is None:
                raise SmokeError(f"missing local executable: {tool}")
        k3d_version = self.command("k3d-version", ["k3d", "version"], timeout=5).stdout.decode()
        if "v5.9.0" not in k3d_version:
            raise SmokeError("k3d must be exactly v5.9.0")
        if platform.machine().lower() not in ("arm64", "aarch64"):
            raise SmokeError("the candidate OCI image and k3s node require an arm64 host")
        self.verify_candidate_source(candidate)
        self.candidate_image = self.verify_image(
            candidate.reference, platform_name="linux/arm64",
            digest=candidate.digest, manifest_digest=candidate.manifest_digest,
            revision=candidate.revision,
        )
        self.verify_image(SILO_IMAGE, platform_name="linux/arm64", digest=SILO_IMAGE.split("@", 1)[1])
        self.verify_image(CURL_IMAGE, platform_name="linux/arm64", digest=CURL_IMAGE.split("@", 1)[1])
        self.verify_image(NODE_IMAGE, platform_name="linux/arm64")

    def verify_image(self, reference: str, **expected: str) -> dict[str, Any]:
        raw = self.command("image-inspect-" + re.sub(r"[^A-Za-z0-9_.-]", "_", reference),
                           ["docker", "image", "inspect", "--platform", "linux/arm64", reference],
                           timeout=15, env=self.isolated_env(docker=True), sensitive_stdout=True)
        return image_identity(raw.stdout.decode(), **expected)

    def run_driver(self, phase: str, context: str, namespace: str, pod: str) -> None:
        if phase not in DRIVER_API_CALLS or len(self.driver_phases) >= MAX_DRIVER_PHASES:
            raise SmokeError("unexpected or excess W1-G driver phase")
        forward, port = self.port_forward(context, namespace, pod, 55432, "driver-" + phase)
        try:
            env = self.cargo_env()
            env.update({
                "ROCKSTREAM_G2_ISOLATED": "1",
                "ROCKSTREAM_G2_PORT": str(port),
                "ROCKSTREAM_G2_PASSWORD_FILE": str(self.password),
                "ROCKSTREAM_G2_TOKENS_FILE": str(self.tokens),
                "ROCKSTREAM_G2_PHASE": phase,
                "CARGO_TARGET_DIR": str(self.target_dir),
            })
            result = self.command("driver-" + phase, [
                "cargo", "test", "-p", "rock-cli", "--locked", "--offline",
                "--test", "local_quickstart", "chart_w1g_task_driver", "--",
                "--ignored", "--exact", "--nocapture",
            ], timeout=PHASE_TIMEOUT, env=env, cwd=self.source_checkout)
            output = (result.stdout + result.stderr).decode("utf-8", errors="replace")
            if "1 passed; 0 failed" not in output:
                raise SmokeError(f"W1-G {phase} phase did not pass exactly one test")
            self.driver_phases.append(phase)
        finally:
            self.stop_forward(forward)

    def pod_json(self, context: str, namespace: str, pod: str, label: str,
                 *, check: bool = True, safety: bool = False) -> dict[str, Any] | None:
        result = self.kubectl(
            context, namespace, ["get", "pod", pod, "-o", "json"],
            label, check=check, safety=safety, sensitive_stdout=True,
        )
        if result.returncode:
            return None
        return json.loads(result.stdout)

    def wait_for_pod(self, context: str, namespace: str, pod: str, label: str) -> None:
        deadline = min(self.deadline, time.monotonic() + 120)
        while time.monotonic() < deadline:
            current = self.pod_json(context, namespace, pod, label + "-created", check=False)
            if current is not None:
                return
            time.sleep(2)
        raise SmokeError(f"{label} Pod was not created within 120 seconds")

    def assert_ready(self, context: str, namespace: str, pod: str, label: str,
                     candidate: Candidate) -> dict[str, Any]:
        self.wait_for_pod(context, namespace, pod, label)
        self.kubectl(context, namespace, [
            "wait", "--for=condition=Ready", f"pod/{pod}", "--timeout=120s",
        ], label + "-ready", timeout=125)
        data = self.pod_json(context, namespace, pod, label + "-status")
        assert data is not None
        identity = owner_identity(data)
        self.owner = identity
        spec_containers = {c["name"]: c for c in data["spec"]["containers"]}
        init = {c["name"]: c for c in data["spec"].get("initContainers", [])}
        pod_security = data["spec"].get("securityContext", {})
        if pod_security.get("runAsUser") != 10001 or pod_security.get("runAsGroup") != 10001:
            raise SmokeError("chart Pod does not preserve the same-home uid/gid 10001")
        app_spec = spec_containers.get("rockstream", {})
        app_env = {item["name"]: item.get("value") for item in app_spec.get("env", [])}
        if app_env.get("HOME") != "/tmp":
            raise SmokeError("chart app HOME is not /tmp")
        if app_spec.get("image") != candidate.reference or app_spec.get("imagePullPolicy") != "Never":
            raise SmokeError("chart app is not the local-only candidate with pullPolicy Never")
        if app_spec.get("resources", {}).get("limits", {}).get("memory") != ROCKSTREAM_MEMORY:
            raise SmokeError("Rockstream memory limit is not 512Mi")
        silo = init.get("silo", {})
        bucket_init = init.get("silo-bucket", {})
        if (silo.get("image") != SILO_IMAGE or silo.get("imagePullPolicy") != "IfNotPresent"
                or bucket_init.get("image") != CURL_IMAGE
                or bucket_init.get("imagePullPolicy") != "IfNotPresent"):
            raise SmokeError("chart Silo and curl dependencies differ from imported pinned images")
        if silo.get("resources", {}).get("limits", {}).get("memory") != SILO_MEMORY:
            raise SmokeError("Silo sidecar memory limit is not 256Mi")
        if bucket_init.get("resources", {}).get("limits", {}).get("memory") != BOOTSTRAP_MEMORY:
            raise SmokeError("Silo bucket-init memory limit is not 64Mi")
        init_script = "\n".join(bucket_init.get("args", []))
        if (init_script.count("curl --silent --show-error --max-time 5") != 2
                or "--retry" in init_script or "--retry-all-errors" in init_script):
            raise SmokeError("bucket init no longer matches the reviewed PUT/conditional-GET shape")
        init_status = {c["name"]: c for c in data["status"].get("initContainerStatuses", [])}
        if (init_status.get("silo-bucket", {}).get("restartCount") != 0
                or init_status.get("silo-bucket", {}).get("state", {}).get("terminated", {}).get("exitCode") != 0
                or init_status.get("silo", {}).get("restartCount") != 0):
            raise SmokeError("bucket init did not complete once or Silo restarted")
        app_status = next((c for c in data["status"].get("containerStatuses", [])
                           if c.get("name") == "rockstream"), None)
        if not isinstance(app_status, dict) or app_status.get("restartCount") != 0:
            raise SmokeError("candidate app is absent or has restarted")
        if self.candidate_image is None:
            raise SmokeError("candidate OCI identity was not captured in local preflight")
        if not image_status_matches(app_status, candidate):
            raise SmokeError("running container status name or imageID differs from the exact candidate")
        return data

    def cri_inspect(self, identity: OwnerIdentity, label: str, *, safety: bool = False) -> dict[str, Any]:
        container = identity.container_id.removeprefix("containerd://")
        output = self.command(label, [
            "docker", "exec", identity.node, "crictl", "inspect", container,
        ], timeout=10, env=self.isolated_env(docker=True), safety=safety,
            sensitive_stdout=True)
        data = json.loads(output.stdout)
        if data.get("status", {}).get("id") != container:
            raise SmokeError("CRI did not return the exact expected app container")
        return data

    def process_state(self, identity: OwnerIdentity, pid: int, label: str, *, safety: bool = False) -> str:
        output = self.command(label, [
            "docker", "exec", identity.node, "sh", "-c",
            "awk '/^State:/ {print $2}' \"/proc/$1/status\"", "sh", str(pid),
        ], timeout=5, env=self.isolated_env(docker=True), safety=safety)
        return output.stdout.decode().strip()

    def owner_pid(self, identity: OwnerIdentity) -> int:
        data = self.cri_inspect(identity, "cri-owner-before-pause")
        if data.get("status", {}).get("state") not in ("CONTAINER_RUNNING", "Running", "running"):
            raise SmokeError("the exact app container is not running before pause")
        pid = data.get("info", {}).get("pid")
        if isinstance(pid, str) and pid.isdecimal():
            pid = int(pid)
        if not isinstance(pid, int) or pid <= 1:
            raise SmokeError("CRI did not provide a safe exact app PID")
        command = self.command("owner-cmdline", [
            "docker", "exec", identity.node, "sh", "-c",
            "tr '\\000' ' ' < \"/proc/$1/cmdline\"", "sh", str(pid),
        ], timeout=5, env=self.isolated_env(docker=True), sensitive_stdout=True).stdout.decode()
        if "/usr/local/bin/rockstream" not in command or "--backend silo" not in command:
            raise SmokeError("exact CRI PID is not the task Rockstream Silo owner")
        return pid

    def pause_owner(self, context: str, namespace: str, pod: str,
                    identity: OwnerIdentity) -> int:
        current = self.pod_json(context, namespace, pod, "pause-owner-pod")
        assert current is not None
        if not owner_matches(current, identity):
            raise SmokeError("Pod/container identity changed before pause")
        pid = self.owner_pid(identity)
        # Arm cleanup before SIGSTOP so even an uncertain signal result is resumed safely.
        self.paused = PausedOwner(identity, pid)
        self.command("owner-stop", [
            "docker", "exec", identity.node, "kill", "-STOP", str(pid),
        ], timeout=5, env=self.isolated_env(docker=True))
        if self.process_state(identity, pid, "owner-stopped-state") not in ("T", "t"):
            raise SmokeError("the exact task owner did not enter a stopped state")
        return pid

    def resume_owner(self) -> None:
        paused = self.paused
        if paused is None:
            return
        identity, pid = paused.identity, paused.pid
        data = self.cri_inspect(identity, "cri-owner-before-resume", safety=True)
        actual_pid = data.get("info", {}).get("pid")
        if isinstance(actual_pid, str) and actual_pid.isdecimal():
            actual_pid = int(actual_pid)
        if actual_pid != pid or data.get("status", {}).get("state") not in (
            "CONTAINER_RUNNING", "Running", "running",
        ):
            raise SmokeError("refusing SIGCONT because exact container/PID identity changed")
        if self.process_state(identity, pid, "owner-pre-resume-state", safety=True) not in ("T", "t"):
            raise SmokeError("refusing SIGCONT because exact owner is not stopped")
        self.command("owner-resume", [
            "docker", "exec", identity.node, "kill", "-CONT", str(pid),
        ], timeout=5, env=self.isolated_env(docker=True), safety=True)
        if self.process_state(identity, pid, "owner-resumed-state", safety=True) in ("T", "t"):
            raise SmokeError("exact owner remained stopped after SIGCONT")
        self.paused = None

    def pod_list(self, context: str, namespace: str, release: str,
                 label: str, *, safety: bool = False) -> list[Any]:
        result = self.kubectl(context, namespace, [
            "get", "pods", "-l", f"app.kubernetes.io/instance={release}", "-o", "json",
        ], label, timeout=STOP_POD_LIST_TIMEOUT, safety=safety, sensitive_stdout=True)
        try:
            response = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise SmokeError("task Pod inventory was not valid JSON") from error
        items = response.get("items") if isinstance(response, dict) else None
        if not isinstance(items, list):
            raise SmokeError("task Pod inventory did not contain an items list")
        return items

    def pod_list_empty(self, context: str, namespace: str, release: str,
                       label: str, *, safety: bool = False) -> bool:
        return self.pod_list(context, namespace, release, label, safety=safety) == []

    def wait_for_pod_absence(self, context: str, namespace: str, release: str,
                             identity: OwnerIdentity, label: str,
                             *, safety: bool = False) -> bool:
        for attempt in range(MAX_STOP_ABSENCE_POLLS):
            items = self.pod_list(context, namespace, release,
                                  f"{label}-absence-poll-{attempt + 1}", safety=safety)
            if not items:
                return True
            if len(items) != 1 or not pod_identity_fields_match(items[0], identity):
                return False
            if attempt + 1 < MAX_STOP_ABSENCE_POLLS:
                time.sleep(STOP_ABSENCE_POLL_INTERVAL)
        return False

    def historical_terminal_watch(self, context: str, namespace: str, pod: str,
                                  resource_version: str, identity: OwnerIdentity,
                                  label: str, *, safety: bool = False) -> dict[str, Any]:
        if not resource_version:
            raise SmokeError("initial Pod resourceVersion is missing")
        path = (
            f"/api/v1/namespaces/{quote(namespace, safe='')}/pods?watch=1&timeoutSeconds={STOP_WATCH_TIMEOUT}"
            f"&resourceVersion={quote(resource_version, safe='')}"
            f"&fieldSelector=metadata.name%3D{quote(pod, safe='')}"
        )
        response = self.kubectl(
            context, None, ["get", "--raw", path], f"{label}-historical-watch",
            timeout=8, safety=safety, sensitive_stdout=True,
        )
        evidence = parse_terminal_watch(response.stdout, identity, pod)
        evidence_path = self.results / f"{label}-terminal.json"
        evidence_path.write_text(json.dumps(evidence, sort_keys=True, indent=2) + "\n")
        self.termination_evidence.append(evidence)
        return evidence

    def graceful_stop(self, context: str, namespace: str, release: str, label: str,
                      identity: OwnerIdentity) -> bool:
        pod = f"{release}-0"
        safety = label == "cleanup"
        initial = self.pod_json(
            context, namespace, pod, f"{label}-before", check=False, safety=safety,
        )
        if initial is None or not owner_matches(initial, identity):
            return False
        resource_version = initial.get("metadata", {}).get("resourceVersion")
        if not isinstance(resource_version, str) or not resource_version:
            return False
        self.kubectl(context, namespace, [
            "scale", f"statefulset/{release}", "--replicas=0",
        ], f"{label}-scale-zero", safety=safety)
        if not self.wait_for_pod_absence(context, namespace, release, identity, label,
                                         safety=safety):
            return False
        if not self.pod_list_empty(context, namespace, release, f"{label}-pods-before-watch",
                                   safety=safety):
            return False
        evidence = self.historical_terminal_watch(
            context, namespace, pod, resource_version, identity, label, safety=safety,
        )
        if not self.pod_list_empty(context, namespace, release, f"{label}-pods-after-watch",
                                   safety=safety):
            return False
        return (evidence["pod_uid"] == identity.pod_uid
                and evidence["node"] == identity.node
                and evidence["container_id"] == identity.container_id
                and evidence["restart_count"] == identity.restart_count
                and evidence["exit_code"] == 0 and evidence["reason"] == "Completed")

    def contender(self, context: str, namespace: str, pod: str, bucket: str, label: str) -> None:
        result = self.kubectl(context, namespace, [
            "exec", "--container", "rockstream", pod, "--",
            "/usr/local/bin/rockstream", "--port", "55433",
            "--backend", "silo", "--silo-port", "9000", "--silo-bucket", bucket,
        ], label, timeout=10, check=False)
        output = (result.stdout + result.stderr).decode("utf-8", errors="replace")
        if (result.returncode == 0
                or "another Silo owner already holds the per-user lock" not in output
                or "READY" in output):
            raise SmokeError(f"{label}: same-home contender did not fail before READY")

    def verify_node(self, context: str) -> None:
        result = self.kubectl(context, None, ["get", "nodes", "-o", "json"], "node-identity")
        nodes = json.loads(result.stdout).get("items", [])
        if len(nodes) != 1:
            raise SmokeError("task k3d cluster must have exactly one server and no agents")
        info = nodes[0].get("status", {}).get("nodeInfo", {})
        if (info.get("architecture") != "arm64"
                or info.get("kubeletVersion") != "v1.35.5+k3s1"):
            raise SmokeError("task node is not arm64 K3s v1.35.5+k3s1")
        conditions = {c["type"]: c["status"] for c in nodes[0]["status"].get("conditions", [])}
        if (conditions.get("Ready") != "True" or conditions.get("MemoryPressure") != "False"
                or conditions.get("DiskPressure") != "False"):
            raise SmokeError("task node is not ready or has memory/disk pressure")

    def run(self, candidate: Candidate, cluster: str, namespace: str, release: str,
            bucket: str, context: str, api_port: int) -> dict[str, Any]:
        summary: dict[str, Any] = {
            "candidate": {"image": candidate.reference, "revision": candidate.revision,
                          "index_digest": candidate.digest, "manifest_digest": candidate.manifest_digest,
                          "config_digest": candidate.config_digest},
            "limits": plan(candidate)["limits"],
            "operator_controls": plan(candidate)["operator_controls"],
            "coverage": plan(candidate)["coverage"],
            "phases": [],
        }
        if os.environ.get("DOCKER_HOST") or os.environ.get("DOCKER_CONTEXT"):
            raise SmokeError("ambient Docker endpoint overrides are refused")
        if os.environ.get("KUBECONFIG"):
            raise SmokeError("ambient kubeconfig is refused; task config is private")
        if os.environ.get("HOME"):
            # Host HOME is not propagated to any operator process.
            summary["host_home_isolated"] = True
        self.verify_tooling(candidate)
        self.write_task_password()
        if self.tokens.exists():
            raise SmokeError("private W1-G token path unexpectedly exists")
        self.tokens.unlink(missing_ok=True)
        self.prebuild_driver()

        self.operator_env = self.isolated_env(docker=True)
        preexisting = self.command("cluster-list-before", [
            "k3d", "cluster", "list", "-o", "json",
        ], timeout=15, env=self.operator_env, sensitive_stdout=True).stdout
        if any(item["name"] == cluster for item in parse_cluster_list(preexisting)):
            raise SmokeError("random task cluster name already exists; no resource reused")
        self.cluster_creation_uncertain = True
        self.command("cluster-create", [
            "k3d", "cluster", "create", cluster, "--image", NODE_IMAGE,
            "--servers", "1", "--agents", "0", "--servers-memory", MAX_CLUSTER_MEMORY,
            "--no-lb", "--api-port", f"127.0.0.1:{api_port}", "--wait", "--timeout", "120s",
            "--kubeconfig-update-default=false", "--kubeconfig-switch-context=false",
        ], timeout=180, env=self.operator_env)
        self.cluster_creation_uncertain = False
        self.cluster_created = True
        kube = self.command("kubeconfig-get", ["k3d", "kubeconfig", "get", cluster],
                            timeout=15, env=self.operator_env, sensitive_stdout=True)
        self.kubeconfig.write_bytes(kube.stdout)
        self.kubeconfig.chmod(0o600)
        current = self.command("kubeconfig-current-context", [
            "kubectl", "--kubeconfig", str(self.kubeconfig), "config", "current-context",
        ], timeout=5, env=self.isolated_env()).stdout.decode().strip()
        if current != context:
            raise SmokeError("fresh task kubeconfig context does not match task cluster")
        self.command("image-import", [
            "k3d", "image", "import", candidate.reference,
            "--mode", "direct", "--cluster", cluster,
        ], timeout=120, env=self.operator_env)
        self.verify_node(context)

        self.kubectl(context, None, ["create", "namespace", namespace], "namespace-create")
        policy_path = self.results / "deny-all.yaml"
        policy_path.write_text(
            f"apiVersion: networking.k8s.io/v1\nkind: NetworkPolicy\nmetadata:\n"
            f"  name: deny-all\n  namespace: {namespace}\n"
            "spec:\n  podSelector: {}\n  policyTypes: [Ingress, Egress]\n",
            encoding="utf-8",
        )
        self.kubectl(context, None, ["apply", "-f", str(policy_path)], "network-policy")
        policy_path.unlink()
        self.kubectl(context, namespace, [
            "create", "secret", "generic", "rockstream-local-password", "--from-file",
            f"password={self.password}",
        ], "secret-create")

        chart = self.source_checkout / "deploy/helm/rockstream"
        self.chart_may_exist = True
        self.command("chart-install", [
            "helm", "install", release, str(chart),
            "--kubeconfig", str(self.kubeconfig), "--kube-context", context,
            "--namespace", namespace, "--wait", "--timeout", "180s",
            "--set", "backend=silo",
            "--set", f"image.repository={CANDIDATE_REPOSITORY}",
            "--set", f"image.tag={candidate.tag}",
            "--set", "image.pullPolicy=Never",
            "--set", f"resources.limits.memory={ROCKSTREAM_MEMORY}",
        ], timeout=200, env=self.isolated_env())
        pod = f"{release}-0"
        ready = self.assert_ready(context, namespace, pod, "initial-pod", candidate)
        service = self.kubectl(context, namespace, ["get", "services", "-o", "json"], "services")
        service_items = json.loads(service.stdout).get("items")
        if service_items != []:
            raise SmokeError("pinned Silo chart service list was malformed or unexpectedly nonempty")
        pvc_name = f"silo-data-{release}-0"
        pvc = self.kubectl(context, namespace, ["get", "pvc", pvc_name, "-o", "json"], "pvc-initial")
        pvc_data = json.loads(pvc.stdout)
        pvc_uid = pvc_data.get("metadata", {}).get("uid")
        if pvc_data.get("spec", {}).get("resources", {}).get("requests", {}).get("storage") != PVC_SIZE:
            raise SmokeError("Silo PVC request is not the pinned 1Gi")
        initial_progress = self.progress(context, namespace, pod, "progress-before-active-contender")
        initial_signature = progress_signature(initial_progress)
        self.contender(context, namespace, pod, bucket, "active-contender")
        after_active_signature = progress_signature(
            self.progress(context, namespace, pod, "progress-after-active-contender")
        )
        if after_active_signature != initial_signature:
            raise SmokeError("active same-home contender changed core progress or generation")
        initial_inventory = self.inventory(context, namespace, pod, bucket, "initial-inventory")
        summary["initial_inventory"] = {
            "objects": len(initial_inventory.objects), "bytes": initial_inventory.total_bytes,
            "sha256": initial_inventory.digest,
        }
        before_pause = self.inventory(context, namespace, pod, bucket, "before-pause-inventory")
        identity = owner_identity(ready)
        expected_node = f"k3d-{cluster}-server-0"
        if identity.node != expected_node:
            raise SmokeError("Rockstream Pod is not assigned to the task k3d server container")
        self.pause_owner(context, namespace, pod, identity)
        try:
            self.contender(context, namespace, pod, bucket, "stopped-owner-contender")
            desired = self.kubectl(context, namespace, [
                "get", "statefulset", release, "-o", "json",
            ], "paused-statefulset")
            if json.loads(desired.stdout)["spec"]["replicas"] != 1:
                raise SmokeError("StatefulSet changed while predecessor was stopped")
            pod_list = self.kubectl(context, namespace, ["get", "pods", "-o", "json"], "paused-pods")
            items = json.loads(pod_list.stdout).get("items", [])
            if (not isinstance(items, list) or len(items) != 1
                    or items[0].get("metadata", {}).get("uid") != identity.pod_uid):
                raise SmokeError("replacement Pod appeared while predecessor was stopped")
            during_pause = self.inventory(context, namespace, pod, bucket, "during-pause-inventory")
            if during_pause != before_pause:
                raise SmokeError("Silo inventory changed while predecessor was stopped")
        finally:
            self.resume_owner()
        after_resume_signature = progress_signature(
            self.progress(context, namespace, pod, "progress-after-resume")
        )
        if after_resume_signature != initial_signature:
            raise SmokeError("owner progress changed during stopped-predecessor check")
        after_resume = self.inventory(context, namespace, pod, bucket, "after-resume-inventory")
        if after_resume != before_pause:
            raise SmokeError("Silo inventory changed across stopped-owner check")
        resumed = self.assert_ready(context, namespace, pod, "resumed-pod", candidate)
        if owner_identity(resumed) != identity:
            raise SmokeError("resumed owner Pod/container identity changed")
        summary["same_home_active_contender_rejected"] = True
        summary["same_home_stopped_predecessor_contender_rejected"] = True
        summary["stopped_predecessor_inventory_unchanged"] = {
            "objects": len(before_pause.objects), "bytes": before_pause.total_bytes,
            "sha256": before_pause.digest,
        }

        self.run_driver("write", context, namespace, pod)
        self.check_tokens()
        summary["phases"].append("write")
        if not self.graceful_stop(context, namespace, release, "scale-down", identity):
            raise SmokeError("exact predecessor exit 0 and Pod absence were not confirmed; no replacement started")
        summary["predecessor_graceful_exit_zero"] = True
        self.kubectl(context, namespace, [
            "scale", f"statefulset/{release}", "--replicas=1",
        ], "scale-up")
        replaced = self.assert_ready(context, namespace, pod, "replacement-pod", candidate)
        replacement_identity = owner_identity(replaced)
        if replacement_identity.node != expected_node:
            raise SmokeError("replacement Pod is not assigned to the task k3d server")
        if replacement_identity.pod_uid == identity.pod_uid:
            raise SmokeError("replacement reused predecessor Pod UID")
        summary["replacement_uid"] = replacement_identity.pod_uid
        summary["predecessor_uid"] = identity.pod_uid
        pvc_after = self.kubectl(context, namespace, ["get", "pvc", pvc_name, "-o", "json"], "pvc-after-restart")
        if json.loads(pvc_after.stdout).get("metadata", {}).get("uid") != pvc_uid:
            raise SmokeError("Silo PVC identity changed across the Rockstream restart")

        self.run_driver("recover", context, namespace, pod)
        summary["phases"].append("recover")
        self.run_driver("winner", context, namespace, pod)
        summary["phases"].append("winner")
        final_inventory = self.inventory(context, namespace, pod, bucket, "final-inventory")
        summary["final_inventory"] = {
            "objects": len(final_inventory.objects), "bytes": final_inventory.total_bytes,
            "sha256": final_inventory.digest,
        }
        final = self.assert_ready(context, namespace, pod, "final-pod", candidate)
        if owner_identity(final) != replacement_identity:
            raise SmokeError("replacement owner identity changed during recovery/winner phases")
        final_signature = progress_signature(
            self.progress(context, namespace, pod, "progress-final"),
        )
        if final_signature[:3] != ("4", "4", "4"):
            raise SmokeError("winner phase did not publish the exact W1-G cut 4")
        if initial_signature[3] != 2 or final_signature[3] != 3:
            raise SmokeError("Silo owner generation did not advance exactly from 2 to 3")
        summary["progress_core"] = {
            "initial": list(initial_signature),
            "final": list(final_signature),
        }
        self.check_tokens()
        summary["observed_limits"] = {
            "operator_cli_invocations": self.command_count,
            "loopback_port_forwards": self.port_forward_count,
            "silo_inventory_gets": self.inventory_calls,
            "progress_selects": self.progress_queries,
            "w1g_driver_phases": self.driver_phases,
            "w1g_fixture_driver_api_calls": sum(DRIVER_API_CALLS[p] for p in self.driver_phases),
            "combined_command_log_bytes": self.total_log_bytes,
            "work_cli_invocations": self.work_command_count,
            "reserved_safety_cleanup_invocations": self.safety_command_count,
        }
        summary["termination_evidence"] = self.termination_evidence
        summary["result"] = "passed"
        return summary

    def check_tokens(self) -> None:
        if (not self.tokens.is_file() or self.tokens.stat().st_size > MAX_TOKENS_BYTES
                or self.tokens.stat().st_mode & 0o777 != 0o600):
            raise SmokeError("W1-G token file is missing, oversized, or not mode 0600")

    def cleanup(self, summary: dict[str, Any], cluster: str, context: str,
                namespace: str, release: str) -> None:
        self.cleanup_mode = True
        if self.paused is not None:
            try:
                self.resume_owner()
            except Exception as error:
                summary["cleanup_error"] = f"could not safely resume exact owner: {error}"
        if self.cluster_created and self.paused is None:
            try:
                if self.chart_may_exist:
                    if self.owner is None:
                        raise SmokeError(
                            "chart may have launched an owner but no exact Pod/container identity was captured"
                        )
                    if not self.graceful_stop(
                        context, namespace, release, "cleanup", self.owner,
                    ):
                        raise SmokeError("could not confirm exact graceful owner exit and Pod absence")
                self.command(
                    "cluster-delete", ["k3d", "cluster", "delete", cluster],
                    timeout=120, env=self.isolated_env(docker=True), safety=True,
                )
                remaining = parse_cluster_list(self.command(
                    "cluster-list-after", ["k3d", "cluster", "list", "-o", "json"],
                    timeout=15, env=self.isolated_env(docker=True), safety=True,
                    sensitive_stdout=True,
                ).stdout)
                if any(item["name"] == cluster for item in remaining):
                    raise SmokeError("exact task cluster remains after deletion")
                self.cluster_created = False
            except Exception as error:
                summary["cleanup_error"] = f"task-owned cluster cleanup failed: {error}"
        if self.cluster_created or self.cluster_creation_uncertain:
            summary["retained_cluster"] = cluster
        else:
            self.kubeconfig.unlink(missing_ok=True)
            self.password.unlink(missing_ok=True)
            self.pgpass.unlink(missing_ok=True)
            self.tokens.unlink(missing_ok=True)
        if self.target_dir.exists():
            try:
                shutil.rmtree(self.target_dir)
            except OSError as error:
                summary["target_cleanup_error"] = str(error)


def reserve_api_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def run_once(results: Path, candidate: Candidate, source_checkout: Path,
             docker_socket: str) -> None:
    results = results.resolve()
    source_checkout = source_checkout.resolve()
    os.umask(0o077)
    private_dir(results)
    for name in ("tool-home", "docker-config"):
        private_dir(results / name)
    runner = Run(results, source_checkout, docker_socket)
    run_id = secrets.token_hex(8)
    cluster = f"ms140-{run_id}"
    namespace = cluster
    release = cluster
    bucket = f"rs-{release}"
    context = f"k3d-{cluster}"
    api_port = reserve_api_port()
    summary: dict[str, Any] = {
        "run_id": run_id,
        "candidate": {"image": candidate.reference, "revision": candidate.revision,
                      "index_digest": candidate.digest, "manifest_digest": candidate.manifest_digest,
                      "config_digest": candidate.config_digest},
        "limits": plan(candidate)["limits"],
        "result": "blocked-or-failed",
    }
    try:
        summary.update(runner.run(candidate, cluster, namespace, release, bucket, context, api_port))
    except BaseException as error:
        summary["result"] = "blocked-or-failed"
        summary["error"] = str(error)
        raise
    finally:
        runner.cleanup(summary, cluster, context, namespace, release)
        summary["observed_limits"] = {
            "operator_cli_invocations": runner.command_count,
            "work_cli_invocations": runner.work_command_count,
            "reserved_safety_cleanup_invocations": runner.safety_command_count,
            "loopback_port_forwards": runner.port_forward_count,
            "silo_inventory_gets": runner.inventory_calls,
            "progress_selects": runner.progress_queries,
            "w1g_driver_phases": runner.driver_phases,
            "w1g_fixture_driver_api_calls": sum(
                DRIVER_API_CALLS[phase] for phase in runner.driver_phases
            ),
            "combined_command_log_bytes": runner.total_log_bytes,
        }
        summary["termination_evidence"] = runner.termination_evidence
        if (runner.cluster_created or runner.cluster_creation_uncertain or summary.get("cleanup_error")
                or summary.get("target_cleanup_error")):
            if summary.get("result") == "passed":
                summary["result"] = "cleanup-incomplete"
        summary["resources"] = {
            "cluster": cluster if runner.cluster_created or runner.cluster_creation_uncertain else "deleted",
            "namespace": namespace,
            "release": release,
        }
        (results / "summary.json").write_text(
            json.dumps(summary, sort_keys=True, indent=2) + "\n", encoding="utf-8",
        )
    if summary.get("result") == "cleanup-incomplete":
        raise SmokeError(f"workload passed but exact cluster cleanup is incomplete: {cluster}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true", help="execute one task-owned local smoke")
    parser.add_argument("--candidate-tag", help="actual local OCI image tag built from candidate revision")
    parser.add_argument("--candidate-revision", help="full source Git commit recorded in image label")
    parser.add_argument("--candidate-digest", help="full image index/repository SHA-256")
    parser.add_argument("--candidate-manifest-digest", help="exact linux/arm64 platform manifest SHA-256")
    parser.add_argument("--candidate-config-digest", help="exact Kubernetes container config SHA-256")
    parser.add_argument("--source-checkout", type=Path,
                        help="clean isolated source checkout at exactly --candidate-revision")
    parser.add_argument("--docker-socket", help="explicit local unix:///path Docker endpoint")
    parser.add_argument("--results-dir", type=Path, help="new private path for sanitized results")
    args = parser.parse_args()
    supplied = (args.candidate_tag, args.candidate_revision, args.candidate_digest,
                args.candidate_manifest_digest, args.candidate_config_digest)
    candidate = None
    if any(supplied):
        if not all(supplied):
            parser.error("--candidate-tag, --candidate-revision, --candidate-digest, --candidate-manifest-digest, and --candidate-config-digest are all required")
        try:
            candidate = candidate_from_inputs(*supplied)
        except SmokeError as error:
            parser.error(str(error))
    if not args.run:
        source = args.source_checkout.resolve() if args.source_checkout else None
        print(json.dumps(plan(candidate, source, args.docker_socket), sort_keys=True, indent=2))
        return
    if candidate is None or args.source_checkout is None or args.docker_socket is None:
        parser.error("--run requires candidate tag/revision/index digest/platform manifest digest/config digest, --source-checkout, and --docker-socket")
    if not args.source_checkout.is_dir():
        parser.error("--source-checkout must name an existing isolated working tree")
    results = args.results_dir or Path(tempfile.gettempdir()) / f"ms140-chart-{secrets.token_hex(6)}"
    try:
        run_once(results, candidate, args.source_checkout, args.docker_socket)
    except (SmokeError, OSError, subprocess.SubprocessError, json.JSONDecodeError) as error:
        print(f"MS140 chart smoke stopped: {error}; private results: {results}", file=sys.stderr)
        raise SystemExit(1) from error
    print(f"MS140 chart smoke passed; private sanitized results: {results}")


if __name__ == "__main__":
    main()
