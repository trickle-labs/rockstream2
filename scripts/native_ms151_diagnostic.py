"""One seed-only MS-151 direct PostgreSQL diagnostic; never starts the campaign."""
import argparse
from contextlib import contextmanager
import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import resource
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time

import native_ms151_compare as ms

PROC_PIDTBSDINFO = 3


class ProcessBsdInfo(ctypes.Structure):
    _fields_ = (("pbi_flags", ctypes.c_uint32), ("pbi_status", ctypes.c_uint32),
                ("pbi_xstatus", ctypes.c_uint32), ("pbi_pid", ctypes.c_uint32),
                ("pbi_ppid", ctypes.c_uint32), ("pbi_uid", ctypes.c_uint32),
                ("pbi_gid", ctypes.c_uint32), ("pbi_ruid", ctypes.c_uint32),
                ("pbi_rgid", ctypes.c_uint32), ("pbi_svuid", ctypes.c_uint32),
                ("pbi_svgid", ctypes.c_uint32), ("rfu_1", ctypes.c_uint32),
                ("pbi_comm", ctypes.c_char * 16), ("pbi_name", ctypes.c_char * 32),
                ("pbi_nfiles", ctypes.c_uint32), ("pbi_pgid", ctypes.c_uint32),
                ("pbi_pjobc", ctypes.c_uint32), ("e_tdev", ctypes.c_uint32),
                ("e_tpgid", ctypes.c_uint32), ("pbi_nice", ctypes.c_int32),
                ("pbi_start_tvsec", ctypes.c_uint64), ("pbi_start_tvusec", ctypes.c_uint64))


class Trace:
    def __init__(self):
        self.marks = {}
        self.logging_ns = 0
        self.deadline_ns = None
        self.failed = False
        self.clients = []
        self.launch_uncertain = False

    def track_client(self, process):
        self.clients.append(process)
        self.launch_uncertain = False

    def disarm(self):
        if self.deadline_ns is not None:
            signal.setitimer(signal.ITIMER_REAL, 0)
            self.deadline_ns = None

    def mark(self, name, at=None):
        at = time.monotonic_ns() if at is None else at
        if name == "seed_ack":
            self.deadline_ns = at + ms.FIRST_DISPLAY_DEADLINE_NS
            remaining = self.deadline_ns - time.monotonic_ns()
            if remaining > 0:
                signal.setitimer(signal.ITIMER_REAL, remaining / 1e9)
        self.marks[name] = at
        before = time.monotonic_ns()
        print(json.dumps({"event": "phase", "phase": name, "monotonic_ns": at}), flush=True)
        self.logging_ns += time.monotonic_ns() - before
        if self.deadline_ns is not None and time.monotonic_ns() >= self.deadline_ns:
            self.disarm()
            raise TimeoutError("first direct PostgreSQL display exceeded two-second deadline")

    @contextmanager
    def phase(self, name):
        self.mark(name + "_start")
        try:
            yield
        except BaseException:
            self.disarm()
            raise
        finally:
            self.mark(name + "_end")

    def failure(self, error):
        self.disarm()
        if self.failed:
            return
        self.failed = True
        now = time.monotonic_ns()
        ack = self.marks.get("seed_ack")
        elapsed = None if ack is None else now - ack
        print(json.dumps({"event": "first_failure", "monotonic_ns": now,
                          "error_type": type(error).__name__, "error": str(error)[:512],
                          "ack_to_failure_ns": elapsed,
                          "overrun_at_failure_ns": None if elapsed is None else max(0, elapsed - ms.FIRST_DISPLAY_DEADLINE_NS),
                          "trace_logging_ns": self.logging_ns}), flush=True)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def postgres_identities():
    identities = {}
    for name in ("psql", "initdb", "pg_ctl", "postgres"):
        found = shutil.which(name)
        ms.require(found is not None, f"missing PostgreSQL executable: {name}")
        path = Path(found).resolve(strict=True)
        ms.require(path.is_file() and os.access(path, os.X_OK), f"invalid PostgreSQL executable: {name}")
        version = subprocess.run([str(path), "--version"], check=True, capture_output=True,
                                 text=True, timeout=10).stdout.strip()
        ms.require(re.search(r"\b18\.7(?:\s|$)", version) is not None,
                   f"PostgreSQL 18.7 required: {name}")
        identities[name] = {"path": str(path), "version": version, "sha256": digest(path),
                            "provenance": "resolved local executable; package provenance not independently established"}
    ms.require(len({str(Path(item["path"]).parent) for item in identities.values()}) == 1,
               "PostgreSQL executables must resolve to one installation")
    return identities


def manifest(binary, revision, tree_sha256, binary_sha256):
    ms.require_frozen_storage_pin(ms.ROOT)
    ms.require(re.fullmatch(r"[0-9a-f]{40}", revision) is not None, "invalid source revision")
    ms.require(re.fullmatch(r"[0-9a-f]{64}", tree_sha256) is not None, "invalid source tree digest")
    ms.require(re.fullmatch(r"[0-9a-f]{64}", binary_sha256) is not None, "invalid CLI digest")
    actual_revision, actual_tree = ms.replacement.source_pin(ms.ROOT)
    ms.require((actual_revision, actual_tree) == (revision, tree_sha256), "source identity mismatch")
    binary = binary.resolve(strict=True)
    ms.require(binary.is_file() and os.access(binary, os.X_OK), "CLI binary unavailable")
    ms.require(digest(binary) == binary_sha256, "CLI binary identity mismatch")
    host = {"system": platform.platform(), "machine": platform.machine(), "python": sys.version,
            "path": os.environ.get("PATH"), "locale": "C", "timezone": "UTC"}
    ms.require(all(host.values()), "host identity unavailable")
    return {
        "protocol": "MS-151 diagnostic: arm A, original small seed, one complete Sales read",
        "source_revision": revision, "source_tree_sha256": tree_sha256,
        "cli_path": str(binary), "cli_sha256": binary_sha256,
        "cli_build_provenance": "must be established by reviewed build record; digest alone does not attest source",
        "build_inputs": {"cargo_lock_sha256": digest(ms.ROOT / "Cargo.lock"),
                         "rust_toolchain_sha256": digest(ms.ROOT / "rust-toolchain.toml")},
        "postgres_executables": postgres_identities(), "host": host,
        "postgres_settings_sha256": ms.PG_SETTINGS,
        "fixture": {"setup_sql": ms.BASE.SETUP, "seed_cleanup_sql": ms.CLEANUP_SQL,
                    "source_images": 2, "orders": 1, "cohort": "small"},
        "queries": list(ms.RESULTS), "query_plans": "collected in fixture snapshot",
        "host_rlimits": {name: list(resource.getrlimit(getattr(resource, name)))
                         for name in ("RLIMIT_FSIZE", "RLIMIT_NOFILE", "RLIMIT_CPU", "RLIMIT_AS")},
        "limits": {"source_images": ms.MAX_SOURCE_IMAGES, "orders": ms.MAX_ORDERS,
                   "canonical_bytes": ms.MAX_CANONICAL_BYTES, "postgres_file_bytes": 64 << 20,
                   "postgres_tree_bytes": 512 << 20, "first_display_deadline_ns": ms.FIRST_DISPLAY_DEADLINE_NS},
        "cache": {"procedure": "fresh isolated database; no cache flush", "os_cache_state": "unknown",
                  "postgres_cache_state": "unknown until observed in fixture"},
        "counters": {"postgres": "snapshot statistics, plans, data and WAL sizes after fixture startup",
                     "processes": "ps CPU and RSS samples for client and PostgreSQL process tree",
                     "cache": "PostgreSQL database and I/O counters; OS page-cache state unknown",
                     "silo_and_rockstream": "not applicable to direct PostgreSQL arm"},
        "measurement": {"clock": "time.monotonic_ns", "server_execution": "unobservable separately from client round trip",
                        "rendering": "decode completion to display return includes dashboard work",
                        "observer": "snapshot, sampling and trace writes remain on the original timed path; never subtract their cost"},
        "controls": ms.self_check(),
    }


def preflight(expected):
    ms.require(postgres_identities() == expected["postgres_executables"], "PostgreSQL identity changed")
    ms.require(digest(Path(expected["cli_path"])) == expected["cli_sha256"], "CLI identity changed")
    ms.require(ms.replacement.source_pin(ms.ROOT) == (expected["source_revision"], expected["source_tree_sha256"]),
               "source identity changed")
    process_identity(os.getpid())
    subprocess.run(["ps", "-A", "-o", "pid=,ppid=,time=,rss="], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=2)
    if ms.ids("container") or ms.ids("network"):
        raise RuntimeError("another owned PostgreSQL/Silo fixture is active")


def process_identity(pid):
    ms.require(sys.platform == "darwin", "Darwin proc_pidpath is required")
    ms.require(type(pid) is int and 0 < pid <= 2**31 - 1, "invalid process PID")
    libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    proc_pidinfo = libproc.proc_pidinfo
    proc_pidinfo.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int)
    proc_pidinfo.restype = ctypes.c_int
    info = ProcessBsdInfo()
    info_size = ctypes.sizeof(info)
    result = proc_pidinfo(pid, PROC_PIDTBSDINFO, 0, ctypes.byref(info), info_size)
    error_number = ctypes.get_errno()
    if result != info_size:
        raise OSError(error_number or errno.EIO, f"proc_pidinfo failed for PID {pid}")
    ms.require(info.pbi_pid == pid and info.pbi_start_tvsec > 0 and info.pbi_start_tvusec < 1_000_000,
               "proc_pidinfo returned a malformed or ambiguous process identity")
    proc_pidpath = libproc.proc_pidpath
    proc_pidpath.argtypes = (ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32)
    proc_pidpath.restype = ctypes.c_int
    buffer = ctypes.create_string_buffer(4096)
    length = proc_pidpath(pid, buffer, len(buffer))
    error_number = ctypes.get_errno()
    if length <= 0:
        raise OSError(error_number or errno.EIO, f"proc_pidpath failed for PID {pid}")
    ms.require(length < len(buffer), "malformed or truncated proc_pidpath result")
    raw = buffer.raw[:length]
    ms.require(raw and b"\0" not in raw, "malformed proc_pidpath result")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise RuntimeError("malformed proc_pidpath result") from error
    path = Path(text)
    ms.require(path.is_absolute(), "proc_pidpath returned a non-absolute executable path")
    actual = path.resolve(strict=True)
    ms.require(actual.is_file() and os.access(actual, os.X_OK), "process executable is unavailable")
    return actual, (info.pbi_start_tvsec, info.pbi_start_tvusec)


def verify_server_executable(root, expected, sql):
    ms.require(isinstance(expected, dict), "PostgreSQL executable identity is malformed")
    expected_text = expected.get("path")
    expected_sha256 = expected.get("sha256")
    ms.require(isinstance(expected_text, str) and Path(expected_text).is_absolute(),
               "PostgreSQL executable path is missing or malformed")
    ms.require(isinstance(expected_sha256, str) and re.fullmatch(r"[0-9a-f]{64}", expected_sha256) is not None,
               "PostgreSQL executable hash is missing or malformed")
    expected_path = Path(expected_text).resolve(strict=True)
    ms.require(str(expected_path) == expected_text, "PostgreSQL executable path is not canonical")

    pid_file = Path(root) / "pg" / "postmaster.pid"
    try:
        before = pid_file.lstat()
        contents = pid_file.read_text(encoding="utf-8")
        after = pid_file.lstat()
    except OSError as error:
        raise RuntimeError("PostgreSQL PID ownership is unavailable") from error
    file_identity = lambda value: (value.st_dev, value.st_ino, value.st_uid, value.st_size, value.st_mtime_ns)
    ms.require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid()
               and file_identity(before) == file_identity(after),
               "PostgreSQL PID ownership is uncertain")
    lines = contents.splitlines()
    ms.require(len(lines) >= 2 and re.fullmatch(r"[1-9][0-9]*", lines[0]) is not None
               and lines[1] and Path(lines[1]).is_absolute(),
               "PostgreSQL PID file is missing or malformed")
    pid = int(lines[0])
    ms.require(pid <= 2**31 - 1 and pid != os.getpid(), "PostgreSQL PID ownership is uncertain")
    data_directory = (Path(root) / "pg").resolve(strict=True)
    ms.require(Path(lines[1]).resolve(strict=True) == data_directory,
               "PostgreSQL PID file names a different data directory")

    actual, incarnation = process_identity(pid)
    ms.require(Path(sql("SHOW data_directory")).resolve(strict=True) == data_directory,
               "live SQL server does not use the owned PostgreSQL data directory")

    actual_sha256 = digest(actual)
    ms.require(process_identity(pid) == (actual, incarnation)
               and file_identity(pid_file.lstat()) == file_identity(after),
               "PostgreSQL process identity changed during verification")
    ms.require(actual == expected_path and actual_sha256 == expected_sha256,
               "running PostgreSQL server identity mismatch")
    print(json.dumps({"event": "postgres_server_identity", "pid": pid, "path": str(actual),
                      "sha256": actual_sha256, "process_start": list(incarnation)}), flush=True)


def process_exists(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@contextmanager
def fixture_directory(trace, state, clients=()):
    root = None
    try:
        with trace.phase("temporary_directory"):
            root = Path(tempfile.mkdtemp(dir="/private/tmp", prefix="ms151-pg-"))
        yield str(root)
    finally:
        if root is not None:
            pid = state.get("pid")
            unresolved_clients = []
            for client in clients:
                try:
                    stopped = client.poll() is not None
                except BaseException:
                    stopped = False
                if not stopped:
                    unresolved_clients.append(getattr(client, "pid", None))
            if (unresolved_clients or (state.get("trace") and state["trace"].launch_uncertain) or
                    (root / "pg" / "postmaster.pid").exists() or
                    (state.get("attempted") and not state.get("stopped")) or
                    (pid is not None and process_exists(pid))):
                raise RuntimeError(f"fixture process cleanup uncertain; fixture retained at {root}; "
                                   f"unresolved client pids={unresolved_clients}; "
                                   f"launch uncertain={bool(state.get('trace') and state['trace'].launch_uncertain)}")
            shutil.rmtree(root)


@contextmanager
def postgres_fixture(trace, scratch, state):
    trace.mark("fixture_initialization_start")
    def first_failure(error):
        if not state.get("failure_recorded"):
            trace.failure(error)
            state["failure_recorded"] = True
            state["first_error"] = error

    postgres = ms.BASE.postgres(Path(scratch), bounded=True, timestamps=True, on_failure=first_failure)
    state["attempted"] = True
    try:
        connection = postgres.__enter__()
    except BaseException as error:
        if state.get("failure_recorded") and state.get("first_error") is not error:
            print(json.dumps({"event": "postgres_setup_cleanup_failure", "error_type": type(error).__name__,
                              "error": str(error)[:512]}), flush=True)
        raise
    state["entered"] = True
    try:
        state["pid"] = int((Path(scratch) / "pg" / "postmaster.pid").read_text().splitlines()[0])
        trace.mark("fixture_initialization_end")
        yield connection
    except BaseException as error:
        first_failure(error)
        raise
    finally:
        trace.disarm()
        error = sys.exc_info()
        try:
            try:
                trace.mark("postgres_cleanup_start")
            finally:
                try:
                    postgres.__exit__(*error)
                except BaseException as cleanup_error:
                    print(json.dumps({"event": "postgres_cleanup_failure", "error_type": type(cleanup_error).__name__,
                                      "error": str(cleanup_error)[:512]}), flush=True)
                    raise
                state["stopped"] = True
        finally:
            trace.mark("postgres_cleanup_end")


def guarded_sql(sql, trace):
    def execute(statement):
        trace.launch_uncertain = True
        result = sql(statement)
        trace.launch_uncertain = False
        return result
    return execute


def diagnostic(binary, revision, tree_sha256, binary_sha256, output):
    trace = Trace()
    failed = False
    try:
        expected = manifest(binary, revision, tree_sha256, binary_sha256)
        with (output / "manifest.json").open("x", encoding="utf-8") as stream:
            json.dump(expected, stream, indent=2, sort_keys=True)
            stream.write("\n")
        with ms.lock_fixture(), ms.local_endpoint(expected_daemon=ms.DEFAULT_DAEMON):
            with trace.phase("preflight"):
                preflight(expected)
            scratch = None
            state = {"trace": trace}
            try:
                with fixture_directory(trace, state, trace.clients) as scratch:
                    try:
                        with postgres_fixture(trace, scratch, state) as (sql, _):
                            sql = guarded_sql(sql, trace)
                            ms.require(postgres_identities() == expected["postgres_executables"],
                                       "PostgreSQL identity changed during fixture initialization")
                            verify_server_executable(scratch, expected["postgres_executables"]["postgres"], sql)
                            source = ms.seed_and_history(sql, "small", scratch, trace)
                            with trace.phase("postgres_observation"):
                                snapshot = ms.pg_snapshot(sql, scratch, include_plans=True)
                                ms.require(snapshot["track_commit_timestamp"] == "on", "commit timestamps disabled")
                            print(json.dumps({"event": "postgres_snapshot", "snapshot": snapshot}), flush=True)
                            client = ms.DirectClient(scratch, trace)
                            try:
                                dashboard = ms.Dashboard()
                                process_run = type("Run", (), {"root": Path(scratch), "worker_pid": client.process.pid,
                                                               "silo_id": None})()
                                with trace.phase("process_sampling"):
                                    sample = ms.process_sample(process_run)
                                ms.require(isinstance(sample.get("postgres_processes"), list)
                                           and sample["postgres_processes"] and sample.get("worker"),
                                           "PostgreSQL or client process attribution unavailable")
                                print(json.dumps({"event": "process_sample", "sample": sample}), flush=True)
                                trace.mark("display_start")
                                rendered = ms.display(dashboard, client, (1, source["cut"]))
                                finished = time.monotonic_ns()
                                trace.disarm()
                                trace.mark("first_display", finished)
                                elapsed = finished - source["commit_ack_ns"]
                                print(json.dumps({"event": "first_read", "ack_to_display_ns": elapsed,
                                                  "launch_to_display_ns": finished - trace.marks["client_launch"],
                                                  "complete_read_ns": finished - trace.marks["display_start"],
                                                  "deadline_overrun_ns": max(0, elapsed - ms.FIRST_DISPLAY_DEADLINE_NS),
                                                  "display_sha256": hashlib.sha256(rendered.encode()).hexdigest()}), flush=True)
                                ms.require(elapsed <= ms.FIRST_DISPLAY_DEADLINE_NS,
                                           "first direct PostgreSQL display exceeded two-second deadline")
                                with trace.phase("expected_result"):
                                    ms.verify_direct_display(client, 0)
                                print(json.dumps({"event": "sales_result", "rows": ms.bag_rows(client.last_bag)}), flush=True)
                                with trace.phase("independent_oracle"):
                                    oracle = ms.row_values(sql)
                                    ms.verify_hardcoded(oracle, 0, "small")
                                    ms.assert_rows(ms.bag_rows(client.last_bag), oracle[0], "direct seed versus PostgreSQL oracle")
                                ms.require(sql("SELECT count(*) FROM pg_replication_slots") == "0", "unexpected replication slot")
                            except BaseException as error:
                                trace.failure(error)
                                state["failure_recorded"] = True
                                failed = True
                                raise
                            finally:
                                try:
                                    trace.mark("client_cleanup_start")
                                finally:
                                    try:
                                        client.close()
                                    except BaseException as cleanup_error:
                                        print(json.dumps({"event": "client_cleanup_failure", "error_type": type(cleanup_error).__name__,
                                                          "error": str(cleanup_error)[:512]}), flush=True)
                                        raise
                                    finally:
                                        trace.mark("client_cleanup_end")
                    except BaseException as error:
                        if not failed and not state.get("failure_recorded"):
                            trace.failure(error)
                            state["failure_recorded"] = True
                        failed = True
                        raise
            finally:
                pending_error = sys.exc_info()[0] is not None
                try:
                    trace.mark("fixture_cleanup_finished")
                finally:
                    try:
                        ms.require(scratch is None or not Path(scratch).exists(), "fixture directory remains")
                        ms.require(not ms.ids("container") and not ms.ids("network"), "owned fixtures remain")
                    except BaseException as cleanup_error:
                        print(json.dumps({"event": "reconciliation_failure", "error_type": type(cleanup_error).__name__,
                                          "error": str(cleanup_error)[:512]}), flush=True)
                        if not pending_error:
                            raise
                    else:
                        trace.mark("fixture_reconciled")
    except BaseException as error:
        if not failed:
            trace.failure(error)
        raise
    print(json.dumps({"event": "trace_overhead", "logging_ns": trace.logging_ns}), flush=True)
    return {"cleanup_seconds": (trace.marks["fixture_reconciled"] - trace.marks["postgres_cleanup_start"]) / 1e9,
            "completed_reads": 1, "source_transactions_completed": 0, "drain_seconds": 0}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--source-tree-sha256", required=True)
    parser.add_argument("--binary-sha256", required=True)
    args = parser.parse_args(argv)
    output = args.output.resolve()
    ms.require(output != ms.ROOT and ms.ROOT not in output.parents, "output must be outside checkout")
    output.mkdir(mode=0o700, exist_ok=False)
    signal.signal(signal.SIGALRM, ms.BASE.timeout)
    result = ms.run_attempt(output, "diagnostic-small-A", diagnostic, args.binary, args.source_revision,
                            args.source_tree_sha256, args.binary_sha256, output)
    return 0 if result["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
