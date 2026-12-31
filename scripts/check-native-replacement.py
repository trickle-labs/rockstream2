"""One MS-110 case. Requires PostgreSQL 18.7 and a debug test-publication-gate build.

Use check-native.py's Mac setup, or --silo-port 9000 inside a private disposable
Linux image with an empty Silo on loopback and /private/tmp pointing to /tmp.
"""

import argparse
import hashlib
import json
import os
import re
import resource
import select
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4

sys.dont_write_bytecode = True

import benchmark_native_overlap as overlap
from native_silo import IMAGE as SILO_IMAGE, Store, fixture_ulid, gc_cutoff_ms, request as silo_request, ulid_timestamp_ms

base = overlap.checks
ROOT = base.ROOT
equal = base.equal
MAX_MANIFEST_BYTES = (512 << 10) - 40
SILO_DATA_TMPFS_BYTES = 128 << 20
SILO_DATA_TMPFS = f"rw,noexec,nosuid,size={SILO_DATA_TMPFS_BYTES}"

# Each streamed statement affects a single row. The key order below is the receipt oracle.
A = """
    UPDATE orders SET amount=110 WHERE order_id=102;
    INSERT INTO customers VALUES (3,'Lost');
    INSERT INTO orders VALUES (104,3,4);
"""
B = """
    UPDATE orders SET amount=-3 WHERE order_id=102;
    DELETE FROM orders WHERE order_id=104;
    DELETE FROM customers WHERE customer_id=3;
    INSERT INTO orders VALUES (105,9,{hidden});
"""
C = """
    UPDATE customers SET region='East' WHERE customer_id=2;
    INSERT INTO customers VALUES (3,'West');
    UPDATE orders SET amount=8 WHERE order_id=103;
    INSERT INTO orders VALUES (104,3,6);
"""
D = """
    INSERT INTO customers VALUES (9,'East');
    UPDATE orders SET amount=4 WHERE order_id=102;
"""


def native_namespace(run):
    if getattr(run, "ms146", False) and getattr(run, "ms147", False):
        raise AssertionError("ms146 and ms147 are mutually exclusive")
    if run.case == "ms140" and getattr(run, "ms147", False):
        return "ms147-v1"
    if run.case == "ms140" and getattr(run, "ms146", False):
        return "ms146-v1"
    if run.case == "ms140":
        return "ms140-v2"
    if run.case.startswith("ms130-"):
        return "ms130-v1"
    if run.case == "lifecycle":
        return "ms120-v1"
    return "ms110-v3"


def record(event, **values):
    print(json.dumps(dict(event=event, ns=time.monotonic_ns(), **values)), flush=True)


MS140_EXIT_GUARDS = (
    "verified WAL or writer epoch requires exclusive native drain",
    "invalid online compaction", "invalid online binding", "delivery clock uncertain",
    "publication coverage", "activation deadline", "delivery image capacity",
    "snapshot count", "snapshot order count", "MS-147 recovery version reserve",
    "MS-147 WAL identifier reserve", "MS-147 sequence identifier reserve",
    "storage pressure", "identifier reserve", "compaction stalled", "replay reserve",
    "postgres row count", "sales output capacity", "source capacity",
    "MS-147 seed row capacity", "MS-147 order capacity", "wrong store identity",
    "discontinuous selected head",
)


def ms151_stderr_classification(data):
    raw = data if isinstance(data, bytes) else data.encode("utf-8", "replace")
    sample = raw[:4096]
    text = sample.decode("utf-8", "replace")
    guard = next((name for name in MS140_EXIT_GUARDS if name in text), None)
    return {"classification": "empty" if not data else "recognized" if guard else "unknown",
            "guard": guard, "captured_bytes": len(sample), "truncated": len(raw) > len(sample)}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def images(sql):
    return json.loads(
        sql("""
        SELECT coalesce(json_agg(row_value ORDER BY kind,id),'[]') FROM (
            SELECT 1 AS kind,customer_id AS id,json_build_object('C',json_build_array(customer_id,region)) AS row_value
            FROM customers UNION ALL
            SELECT 2,order_id,json_build_object('O',json_build_array(order_id,customer_id,(amount*100)::bigint))
            FROM orders
        ) AS source
    """)
    )


def receipt(before, after, order, notes=None):
    def index(rows):
        return {(tag, values[0]): row for row in rows for tag, values in row.items()}

    old, new = index(before), index(after)
    keys = list(new) if order is None else order
    changed = {k for k in old.keys() | new.keys() if old.get(k) != new.get(k)}
    if notes is not None:
        first, last = notes
        changed.update(("O", int(k)) for k in first.keys() | last.keys() if first.get(k) != last.get(k))
    equal(sorted(keys), sorted(changed))
    result = []
    for k in keys:
        change = {"old": old.get(k), "new": new.get(k)}
        if notes is not None and k[0] == "O":
            change["note"] = [version.get(str(k[1])) for version in notes]
        result.append(change)
    return result


def oracle(sql, count, cut, source, prior, freeze):
    # No other writers have access. Hold the fixture at this cut until all queries return.
    frozen = prior and prior["orders"]["status"] == "quarantined"
    if freeze:
        for expression in ("amount", "sum(amount)"):
            sql(f"""DO $$ BEGIN
                PERFORM CAST({expression} AS numeric(4,2)) FROM orders WHERE customer_id=1;
                RAISE EXCEPTION 'expected SQL overflow';
                EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;""")
    sales, orders = base.oracle(sql, cut, prior["orders"] if freeze or frozen else None)
    values = {
        "sales": dict(sales, source=source),
        "orders": dict(orders, source=source),
    }
    for i in range(1, count):
        name = f"r{i + 1}"
        if name == "r3" and (freeze or frozen):
            continue
        values[name] = {
            "cut": cut,
            "source": source,
            "definition": 1,
            "status": "active",
            "rows": overlap.expected(sql, i),
        }
        if name == "r3":
            values[name].update(failed=None, error_code=None)
    for name in ("orders", "r3") if count == 5 else ("orders",):
        if freeze:
            values[name] = dict(prior[name], failed=cut, status="quarantined", error_code="22003")
        elif frozen:
            values[name] = prior[name]
    return values


def verify_inspection(value, expected, count):
    epoch = value["epoch"]
    require(type(epoch) is int and epoch > 0, "missing writer epoch")
    got = dict(value)
    if count:
        record("access", counters=got.pop("access"))
    equal(got, dict(expected, epoch=epoch))
    return epoch


def stop_at_idle(child, bucket, *, sql_gate=False, held_wal=False):
    # One intentionally stalled WAL stays in flight across the crash. Require
    # two quiet samples on both sides of the stop for all other traffic.
    target = int(held_wal)
    deadline = time.monotonic() + 1
    signalled = stopped = False
    waiting = resumed = False
    idle_at = None
    handlers = operations = None
    while time.monotonic() < deadline:
        if signalled and not stopped:
            pid, status = os.waitpid(child.pid, os.WUNTRACED | os.WNOHANG)
            if pid:
                if not os.WIFSTOPPED(status):
                    child.returncode = os.waitstatus_to_exitcode(status)
                    raise AssertionError("worker exited before manual crash")
                equal(os.WSTOPSIG(status), signal.SIGSTOP)
                stopped = True
        if not signalled or stopped:
            stats = bucket.stats()
            require(not stats["transport_failure_total"], "transport failure before manual crash")
            handlers, operations = stats["wire_handler_iterations"], stats["operations_inflight"]
            # A manual SQL crash can catch a maintenance connection before
            # send. Let that worker finish once, still inside the same second.
            if (sql_gate or held_wal) and stopped and not resumed and handlers == target + 1 and operations == target:
                if waiting and stats["requests"] == before:
                    record("manual_resume", requests=before, handlers=handlers)
                    child.send_signal(signal.SIGCONT)
                    resumed = True
                    signalled = stopped = False
                waiting = True
            else:
                waiting = False
            # A stopped client cannot finish sending a partially written request.
            quiet = stats["requests"] if handlers == operations == target else None
            if quiet is not None and idle_at == quiet:
                if stopped:
                    if held_wal:
                        require(before == quiet and bucket.fault == "stall" and bucket.hit.is_set()
                                and not bucket.discard.is_set(), "stalled WAL changed during freeze")
                        record("ms140_held_stop", requests=quiet, before=before, handlers=handlers,
                               operations=operations)
                        return
                    record("manual_stop", requests=quiet, before=before)
                    return
                before = quiet
                child.send_signal(signal.SIGSTOP)
                signalled = True
                quiet = None
            idle_at = quiet
        time.sleep(0.02)
    record("manual_timeout", signalled=signalled, stopped=stopped,
           handlers=handlers, operations=operations)
    raise AssertionError("manual crash did not reach idle proxy")


class Run(base.Run):
    def __init__(self, run, count, case):
        super().__init__(run.binary, run.root, run.sql, run.bucket)
        self.count = count
        self.case = case
        self.slot = "wfslot"
        self.request = None
        self.reason = "missing"
        self.started = time.monotonic()
        self.max_seconds = self.bucket.max_seconds
        self.deadline = self.started + self.max_seconds
        self.workers = 0
        self.previous = run.bucket.stats()
        self.expected_failed_deletes = 0
        self._sql = self.sql
        self.sql = self.bounded_sql
        self.last_drain_reconciled = False
        self.low_sentinel_drained = False
        self.max_workers = 21 if self.case == "settle" else self.bucket.max_workers
        self.bucket.set_deadline(self.deadline)

    def bounded_sql(self, script):
        self.check_budget(10)
        result = self._sql(script)
        self.check_budget()
        return result

    @contextmanager
    def worker(
        self,
        mode,
        fault=None,
        exclusive=True,
        diagnostics=subprocess.PIPE,
        output=subprocess.PIPE,
    ):
        self.workers += 1
        require(
            self.workers <= self.max_workers and time.monotonic() + 1 < self.deadline,
            "fixture budget",
        )
        with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
            env = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_NATIVE_MS110": "1"}
            if self.case in ("lifecycle", "ms140") or self.case in {f"ms130-{i}" for i in range(1, 8)}:
                env["ROCKSTREAM_NATIVE_MS120"] = "1"
                if self.case.startswith("ms130-"):
                    from native_ms130_oracle import SQL
                    env["ROCKSTREAM_NATIVE_SQL"] = SQL[int(self.case[-1]) - 1]
                elif self.case == "ms140":
                    info = self.ms140_key.lstat()
                    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
                            and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600
                            and info.st_size == 32
                            and (info.st_dev, info.st_ino) == self.ms140_key_identity,
                            "MS-140 key custody lost")
                    require(type(self.ms140_sql) is str and self.ms140_target in ("sales", "group", "view")
                            and type(self.ms140_direct) is bool, "invalid MS-140 settings")
                    require(len(self.ms140_principal_files) == len(self.ms140_principal_identities) == 3,
                            "MS-140 principal custody lost")
                    for i, (path, identity) in enumerate(zip(self.ms140_principal_files, self.ms140_principal_identities)):
                        info = path.lstat()
                        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
                                and info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600
                                and info.st_size == 32 and (info.st_dev, info.st_ino) == identity,
                                "MS-140 principal custody lost")
                        env[f"ROCKSTREAM_NATIVE_PRINCIPAL_{i}"] = f"file:{path}"
                    env["ROCKSTREAM_NATIVE_SQL"] = self.ms140_sql
                    elapsed = time.clock_gettime_ns(time.CLOCK_MONOTONIC) // 1_000_000
                    require(abs(time.time_ns() // 1_000_000 - elapsed - self.ms140_origin) <= 100,
                            "delivery clock custody lost")
                    env["ROCKSTREAM_NATIVE_CLOCK_ORIGIN_MS"] = str(self.ms140_origin)
                    env["ROCKSTREAM_NATIVE_TARGET"] = self.ms140_target
                    if self.ms140_direct:
                        env["ROCKSTREAM_NATIVE_MS140_DIRECT"] = "1"
                    if getattr(self, "ms146", False) and getattr(self, "ms147", False):
                        raise AssertionError("ms146 and ms147 are mutually exclusive")
                    if getattr(self, "ms146", False):
                        env["ROCKSTREAM_NATIVE_MS146"] = "1"
                    if getattr(self, "ms147", False):
                        env["ROCKSTREAM_NATIVE_MS147"] = "1"
                    env["ROCKSTREAM_NATIVE_MS140"] = str(self.ms140_key)
                del env["ROCKSTREAM_NATIVE_MS110"]
            elif self.case in ("ms105-twin0", "ms105-twin1", "ms105-unavailable",
                                "ms106-group-positive", "ms106-group-negative"):
                del env["ROCKSTREAM_NATIVE_MS110"]
            if exclusive:
                env["ROCKSTREAM_NATIVE_EXCLUSIVE"] = "confirmed"
            if self.count:
                env["ROCKSTREAM_NATIVE_RESULTS"] = str(self.count)
            if not mode.startswith("inspect"):
                env["ROCKSTREAM_PG_SOCKET"] = str(self.root)
            if mode == "resnapshot":
                env["ROCKSTREAM_NATIVE_REQUEST"] = json.dumps(self.request)
            if fault:
                env["ROCKSTREAM_NATIVE_FAULT"] = fault
            record("start", mode=mode, worker=self.workers, fault=fault)
            with subprocess.Popen(
                [self.binary, "native", mode, str(self.bucket.port), self.bucket.name],
                cwd=scratch,
                env=env,
                text=True,
                stdin=subprocess.PIPE,
                stdout=output,
                stderr=diagnostics,
                start_new_session=True,
            ) as child:
                if self.case == "ms140":
                    self.worker_pid = child.pid

                def sample_child_poll():
                    try:
                        return child.poll(), None
                    except Exception as error:
                        return None, error

                telemetry_failures = []
                telemetry_lock = threading.Lock()

                def record_observed(event, **fields):
                    try:
                        record(event, **fields)
                        return True
                    except Exception as error:
                        with telemetry_lock:
                            telemetry_failures.append({
                                "event": event, "error_type": type(error).__name__
                            })
                        return False

                def report_telemetry_failures():
                    with telemetry_lock:
                        failures = list(telemetry_failures)
                    if failures and record_observed("observability_write_failure", failures=failures):
                        with telemetry_lock:
                            del telemetry_failures[:len(failures)]

                if getattr(self, "ms151_observability", False):
                    poll_state, poll_error = sample_child_poll()
                    child_started_recorded = record_observed(
                        "child_started", mode=mode, pid=child.pid,
                        poll_state="unavailable" if poll_error else
                        "running" if poll_state is None else "exited",
                        returncode=poll_state,
                        poll_error_type=type(poll_error).__name__ if poll_error else None)
                    report_telemetry_failures()
                else:
                    child_started_recorded = True
                deadline_hit = threading.Event()
                failure_lock = threading.Lock()
                first_failure = [None]

                def record_failure(phase, error_type, poll_state):
                    with failure_lock:
                        event = "first_failure" if first_failure[0] is None else "subsequent_failure"
                        if first_failure[0] is None:
                            first_failure[0] = (phase, error_type)
                    record(event, phase=phase, error_type=error_type, poll_state=poll_state)

                def kill_group(reason):
                    if getattr(self, "ms151_observability", False):
                        poll_before, poll_before_error = sample_child_poll()
                    else:
                        poll_before, poll_before_error = child.poll(), None
                    outcome = "not_attempted"
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                        outcome = "sent"
                    except ProcessLookupError:
                        outcome = "process_group_absent"
                    except PermissionError:
                        # macOS returns EPERM when signaling a process group whose
                        # leader has already entered zombie/exit before wait() reaps it.
                        outcome = "permission_denied"
                        try:
                            child.wait(timeout=1)
                        except subprocess.TimeoutExpired:
                            raise
                        outcome = "already_exited"
                    except OSError as error:
                        outcome = f"error_{error.errno}"
                        raise
                    finally:
                        if getattr(self, "ms151_observability", False):
                            poll_after, poll_after_error = sample_child_poll()
                            fields = {"phase": reason, "signal": "SIGKILL", "pid": child.pid,
                                      "poll_before": poll_before, "poll_before_error_type":
                                      type(poll_before_error).__name__ if poll_before_error else None,
                                      "poll_before_state": "unavailable" if poll_before_error else
                                      "running" if poll_before is None else "exited",
                                      "outcome": outcome, "poll_after": poll_after,
                                      "poll_after_error_type": type(poll_after_error).__name__
                                      if poll_after_error else None,
                                      "poll_after_state": "unavailable" if poll_after_error else
                                      "running" if poll_after is None else "exited"}
                            if reason == "watchdog":
                                record_observed("signal_attempt", **fields)
                            else:
                                record("signal_attempt", **fields)
                    return outcome

                def expire_group():
                    deadline_hit.set()
                    if getattr(self, "ms151_observability", False):
                        poll_state, poll_error = sample_child_poll()
                        record_observed("watchdog_expired", mode=mode, pid=child.pid,
                                        poll_state="unavailable" if poll_error else
                                        "running" if poll_state is None else "exited",
                                        returncode=poll_state,
                                        poll_error_type=type(poll_error).__name__ if poll_error else None,
                                        deadline_ns=int(self.deadline * 1_000_000_000))
                        try:
                            record_failure("watchdog", "TimeoutError",
                                           "unavailable" if poll_error else
                                           "running" if poll_state is None else poll_state)
                        except Exception as error:
                            with telemetry_lock:
                                telemetry_failures.append({
                                    "event": "watchdog_failure", "error_type": type(error).__name__
                                })
                    try:
                        kill_group("watchdog")
                    except BaseException as error:
                        if getattr(self, "ms151_observability", False):
                            record_observed("cleanup_failure", phase="watchdog_signal",
                                            error_type=type(error).__name__)
                    if getattr(self, "ms151_observability", False):
                        report_telemetry_failures()

                timer = threading.Timer(max(0, self.deadline - time.monotonic()), expire_group)
                timer.daemon = True
                timer.start()
                primary_failure = None
                try:
                    if not child_started_recorded:
                        raise RuntimeError("MS-151 child-start observation could not be recorded")
                    yield child
                except BaseException as error:
                    primary_failure = error
                    if getattr(self, "ms151_observability", False):
                        poll_state, poll_error = sample_child_poll()
                        try:
                            record_failure("worker", type(error).__name__,
                                           "unavailable" if poll_error else
                                           "running" if poll_state is None else poll_state)
                        except Exception as telemetry_error:
                            with telemetry_lock:
                                telemetry_failures.append({
                                    "event": "worker_failure", "error_type": type(telemetry_error).__name__
                                })
                            report_telemetry_failures()
                    raise
                finally:
                    timer.cancel()
                    if self.case == "ms140":
                        self.worker_pid = None
                    cleanup_error = None
                    try:
                        if child.poll() is None:
                            kill_group("cleanup")
                        elif getattr(self, "ms151_observability", False):
                            record("cleanup_signal_skipped", mode=mode, pid=child.pid,
                                   poll_state="exited", returncode=child.poll())
                        child.wait(timeout=5)
                    except BaseException as error:
                        cleanup_error = error
                        if getattr(self, "ms151_observability", False):
                            record("cleanup_failure", phase="worker_wait", error_type=type(error).__name__,
                                   poll_state=child.poll(), returncode=child.returncode)
                        else:
                            raise
                    if (self.case == "ms140" and child.poll() is not None
                            and (child.returncode or getattr(self, "ms151_observability", False))
                            and child.stderr and not child.stderr.closed):
                        if getattr(self, "ms151_observability", False):
                            try:
                                diagnostic = child.stderr.read(4097)
                                record("stderr_classification", returncode=child.returncode,
                                       **ms151_stderr_classification(diagnostic))
                            except Exception as error:
                                record("stderr_classification", classification="unavailable",
                                       error_type=type(error).__name__)
                        elif child.returncode:
                            diagnostic = child.stderr.read(4096)
                            guard = next((name for name in MS140_EXIT_GUARDS if name in diagnostic), None)
                            self.last_exit_guard = guard
                            record("ms140_exit", mode=mode, worker=self.workers,
                                   code=child.returncode, guard=guard)
                    if getattr(self, "ms151_observability", False):
                        record("child_exit", mode=mode, pid=child.pid, poll_state=child.poll(),
                               returncode=child.returncode, watchdog_fired=deadline_hit.is_set())
                    if self.case != "ms140" and child.returncode and child.stderr and not child.stderr.closed:
                        try:
                            text = child.stderr.read(4096)
                            if text:
                                record("worker_stderr", returncode=child.returncode, stderr=text)
                        except Exception:
                            pass
                    # Darwin reports bytes; Linux reports KiB. This cumulative maximum
                    # conservatively includes workers that exited before this context.
                    try:
                        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
                        peak = usage.ru_maxrss
                        if os.uname().sysname == "Linux":
                            peak *= 1024
                        if getattr(self, "ms151_observability", False):
                            record("supervisor_reaped_children_cumulative",
                                   rss_high_water_bytes=peak,
                                   cpu_seconds=usage.ru_utime + usage.ru_stime,
                                   scope="all reaped supervisor children since start; includes unrelated children")
                        else:
                            record("child_high_water", cumulative_peak_rss_bytes=peak,
                                   cumulative_child_cpu_seconds=usage.ru_utime + usage.ru_stime)
                        require(0 < peak <= 384 << 20, "child RSS over recovery limit")
                        require(
                            not deadline_hit.is_set() and time.monotonic() < self.deadline,
                            "fixture wall-clock deadline",
                        )
                    except BaseException as error:
                        if getattr(self, "ms151_observability", False):
                            record("post_cleanup_failure", error_type=type(error).__name__)
                        if (primary_failure is None and cleanup_error is None) or not getattr(
                                self, "ms151_observability", False):
                            raise
                    if cleanup_error is not None and (primary_failure is None or not getattr(
                            self, "ms151_observability", False)):
                        raise cleanup_error

    @contextmanager
    def process(self, *args, **kwargs):
        self.check_budget(20)
        with super().process(*args, **kwargs) as (ask, child):
            def bounded_ask(command=None):
                self.check_budget(20)
                result = ask(command)
                if self.case=="ms140":
                    sent, received=self.wire_bytes
                    record("ms140_wire",sent=sent,received=received,worker=self.workers)
                self.check_budget()
                return result

            yield bounded_ask, child
            if ((self.case in ("lifecycle", "ms140") or self.case.startswith("ms130-")) and kwargs.get("kill") and kwargs.get("fault") == "manual"
                    and not kwargs.get("delayed")):
                if self.case == "ms140" and getattr(self, "ms140_sql_gate", False):
                    stop_at_idle(child, self.bucket, sql_gate=True)
                else:
                    stop_at_idle(child, self.bucket)
        self.check_budget()

    def reject(self, reason, mode="resume", exclusive=True):
        start = time.monotonic()
        super().reject(reason, mode, exclusive)
        self.check_budget()
        record("rejected", mode=mode, reason=reason, seconds=time.monotonic() - start)

    def drain(self):
        self.last_drain_reconciled = False
        super().drain()
        self.last_drain_reconciled = True
        self.check_budget()
        stats = self.bucket.stats()
        limits = self.bucket.request_budget
        postgres_disk = self.check_postgres_disk()
        previous_transport_total = self.previous.get("transport_failure_total", 0)
        record(
            "drain",
            attempts=overlap.delta(self.previous["operations"], stats["operations"]),
            wire=overlap.delta(self.previous["wire_operations"], stats["wire_operations"]),
            request_budget=stats["request_budget"],
            live=[stats["live_count"], stats["live_bytes"]],
            peak=[stats["peak_count"], stats["peak_bytes"]],
            failed_deletes=stats["failed_deletes"],
            failures=stats["transport_failures"],
            transport_failure_events=[
                event for event in stats["transport_failure_events"]
                if event["sequence"] > previous_transport_total
            ],
            postgres_disk=postgres_disk,
        )
        require(
            stats["peak_count"] < 768 and stats["peak_bytes"] < 48 << 20 and stats["requests"] <= limits.request_limit,
            "object or attempt budget",
        )
        require(
            sum(op["requests"] for op in stats["wire_operations"].values()) <= limits.request_limit,
            "wire attempt budget",
        )
        equal(stats["wire_handler_iterations"], 0)
        equal(stats["operations_inflight"], 0)
        require(
            stats["request_budget"]["total"] <= limits.request_limit
            and stats["request_budget"]["product"] <= limits.product_limit
            and stats["request_budget"]["control"] <= limits.control_limit
            and stats["request_budget"]["control"] - stats["request_budget"]["cleanup"] <= limits.control_limit - limits.cleanup_reserve
            and stats["request_budget"]["cleanup"] <= limits.cleanup_reserve
            and stats["failed_deletes"] == self.expected_failed_deletes,
            "request or deletion budget",
        )
        if self.case in RECOVERY or self.case == "ms140":
            require(not stats["transport_failures"], "unexpected recovery transport failure")
        self.previous = stats

    def check_budget(self, reserve_seconds=0):
        require(
            self.workers <= self.max_workers and time.monotonic() + reserve_seconds < self.deadline,
            "fixture budget",
        )
        stats = self.bucket.stats()
        limits = self.bucket.request_budget
        require(
            stats["peak_count"] < 768
            and stats["peak_bytes"] < 48 << 20
            and stats["request_budget"]["total"] <= limits.request_limit
            and stats["request_budget"]["product"] <= limits.product_limit
            and stats["request_budget"]["control"] <= limits.control_limit
            and stats["request_budget"]["cleanup"] <= limits.cleanup_reserve,
            "physical or request budget",
        )

    def check_postgres_disk(self):
        sizes = [path.stat().st_size for path in self.root.rglob("*") if path.is_file()]
        require(sum(sizes) <= 512 << 20 and max(sizes, default=0) <= 64 << 20, "PostgreSQL disk budget")
        return {"bytes": sum(sizes), "max_file_bytes": max(sizes, default=0)}

    def slot_status(self):
        require(re.fullmatch(r"wfslot(_[0-9a-f]{48})?", self.slot), "invalid fixture slot")
        result = self.sql(f"""
            SELECT json_build_object('active',s.active, 'confirmed',s.confirmed_flush_lsn-'0/0',
                'lag',pg_current_wal_insert_lsn()-s.restart_lsn,
                'positions',json_build_array(r.write_lsn-'0/0',r.flush_lsn-'0/0',r.replay_lsn-'0/0'))
            FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON s.active_pid=r.pid
            WHERE s.slot_name='{self.slot}' AND s.plugin='pgoutput' AND s.database=current_database()
              AND s.slot_type='logical' AND NOT s.temporary AND s.invalidation_reason IS NULL
              AND NOT s.two_phase AND NOT s.failover AND NOT s.synced AND s.active=(s.active_pid IS NOT NULL)
        """)
        status = json.loads(result)
        require(0 <= status["lag"] <= 32 << 20, "retained WAL lag")
        return status

    def feedback(self, cut):
        start = time.monotonic()
        for _ in range(100):
            status = self.slot_status()
            values = [status["confirmed"], *status["positions"]]
            require(
                all(v is None or 0 <= v <= cut for v in values),
                "feedback ahead of durability",
            )
            if status["active"] and values == [cut] * 4:
                record(
                    "feedback",
                    slot=self.slot,
                    cut=cut,
                    seconds=time.monotonic() - start,
                    **status,
                )
                return
            if time.monotonic() - start >= 3:
                break
            time.sleep(0.01)
        raise AssertionError(f"feedback not confirmed at {cut}: {status}")

    def drop(self, cut):
        # Only the single verified, inactive slot in this exclusively administered disposable cluster.
        require(type(cut) is int and cut > 0, "unverified slot point")
        equal(self.sql("SELECT slot_name FROM pg_replication_slots"), self.slot)
        if self.slot != "wfslot":
            equal(self.slot, "wfslot_" + self.request["operation"])
            equal(self.request["installation"], self.bucket.name)
        status = self.slot_status()
        equal([status["active"], status["confirmed"]], [False, cut])
        self.sql(f"SELECT pg_drop_replication_slot('{self.slot}')")
        equal(self.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        record("dropped", slot=self.slot, cut=cut)

    def capture(
        self,
        cut,
        source,
        sequence,
        gap,
        prior=None,
        xid=0,
        keys=None,
        freeze=False,
        mapping=1,
        notes=None,
    ):
        start = time.monotonic()
        rows = images(self.sql)
        old = prior["lineage"]["images"] if keys is not None else []
        values = oracle(self.sql, self.count, cut, source, prior, freeze)
        gaps = [] if prior is None else prior["lineage"]["gaps"]
        if keys is None and gap is not None:
            gaps = [*gaps, gap]
        receipt_changes = (
            []
            if getattr(self, "ms147", False) and sequence == 1 and keys is None
            else receipt(old, rows, keys, notes)
        )
        lineage = {
            "source": source,
            "mapping": mapping,
            "cut": cut,
            "floor": cut,
            "sequence": sequence,
            "receipt": [cut, xid, receipt_changes],
            "images": rows,
            "gap": gap,
            "gaps": gaps,
            "orders_source": values["orders"]["source"],
            "r3_source": values.get("r3", {}).get("source"),
        }
        expected = dict(cut=cut, source=source, sequence=sequence, lineage=lineage, **values)
        record("oracle", seconds=time.monotonic() - start, expected=expected)
        return expected

    def snapshot(self, prior=None):
        slots = self.sql("SELECT slot_name FROM pg_replication_slots ORDER BY slot_name").splitlines()
        equal(slots, [self.slot] if self.reason == "missing" else ["wfslot", self.slot])
        status = self.slot_status()
        cut = status["confirmed"]
        require(type(cut) is int and cut > 0, "missing slot point")
        record("slot_initial", slot=self.slot, **status)
        mapping = int(
            self.sql("""
            SELECT 1 + count(*) FROM pg_attribute
            WHERE attrelid='orders'::regclass AND attname='note' AND NOT attisdropped
        """)
        )
        source = self.sql(f"""
            SELECT concat_ws(':','ms110',{mapping},system_identifier,timeline_id,'postgres',d.oid,
                             'wfpub',p.oid,'customers'::regclass::oid,'orders'::regclass::oid,
                             '{self.slot}',{cut})
            FROM pg_control_system(),pg_control_checkpoint(),pg_database d,pg_publication p
            WHERE d.datname=current_database() AND p.pubname='wfpub'
        """)
        gap = (
            None
            if prior is None
            else {
                "request": self.request,
                "sequence": prior["sequence"],
                "mapping": prior["lineage"]["mapping"],
                "reason": self.reason,
                "seed": cut,
            }
        )
        return self.capture(cut, source, 1, gap, prior, mapping=mapping)

    def change(self, prior, dml, keys, freeze=False, mapping=1, *, writer=None):
        self.check_budget()
        def notes():
            return json.loads(
                self.sql("SELECT coalesce(json_object_agg(order_id, to_jsonb(o)->'note'),'{}') FROM orders o")
            )

        before = notes() if mapping == 2 else None
        start = self.sql("SELECT pg_current_wal_insert_lsn()")
        require(re.fullmatch(r"[0-9A-F]+/[0-9A-F]+", start), "invalid WAL position")
        cut = base.commit(self.sql if writer is None else writer, dml)
        require(cut > prior["cut"], "regressing commit")
        xid = int(
            self.sql(f"""
            SELECT xid FROM pg_get_wal_records_info('{start}',pg_current_wal_flush_lsn())
            WHERE end_lsn-'0/0'={cut} AND resource_manager='Transaction' AND record_type='COMMIT'
        """)
        )
        result = self.capture(
            cut,
            prior["source"],
            prior["sequence"] + 1,
            prior["lineage"]["gap"],
            prior,
            xid,
            keys,
            freeze,
            mapping,
            (before, notes()) if mapping == 2 else None,
        )
        self.check_budget()
        return result

    def observe(self, ask, expected):
        self.check_budget()
        cut = expected["cut"]
        self.feedback(cut)
        observed = {}
        for name in ("sales", "orders", "r2", "r3", "r4", "r5"):
            if name not in expected:
                continue
            if expected[name]["status"] == "quarantined":
                equal(ask(name), {"error": "quarantined"})
                observed[name] = ask(name + " stale")
            else:
                observed[name] = ask(name)
            equal(observed[name], expected[name])
        stats = ask("stats")
        record("observed", cut=cut, results=observed, stats=stats)
        equal(
            [stats[k] for k in ("cut", "floor", "sequence", "receipts", "queued")],
            [cut, cut, expected["sequence"], 1, 0],
        )
        require(
            stats["peak_queued"] <= 2 and stats["source_restart_lag"] <= 32 << 20,
            "queue or lag",
        )
        self.check_budget()

    def inspect(self, expected):
        self.check_budget()
        if (
            self.case not in RECOVERY
            and self.case not in PHYSICAL
            and self.case != "admission"
            and not self.low_sentinel_drained
            and self.workers == 2
        ):
            _, result = drain_process(
                self,
                expected_files=0,
                expected_continuation="Low",
                expected_ready_tail=896,
            )
            require(
                result["continuation"] == "Low" and result["ready_tail"] == 709,
                "Low/896 sentinel drain did not reach Low/709",
            )
            self.low_sentinel_drained = True
        start = time.monotonic()
        with self.worker("inspect-stale") as child:
            value = json.loads(base.line(child.stdout))
            equal(child.wait(timeout=20), 0)
            equal(child.stdout.read(1), "")
        elapsed = time.monotonic() - start
        require(elapsed <= 20, "inspection deadline")
        record("inspection", seconds=elapsed, actual=value)
        epoch = verify_inspection(value, expected, self.count)
        self.drain()
        self.check_budget()
        return epoch


@contextmanager
def initialized_process(run, healthy=False, fault=None, kill=False):
    start = time.monotonic()
    with run.process("init", fault=fault, kill=kill) as (ask, _):
        ready = ask()
        record("initial_ready", seconds=time.monotonic() - start)
        require(time.monotonic() - start <= 20, "initial activation deadline")
        initial = run.snapshot()
        equal(ready, {"ready": initial["cut"]})
        run.observe(ask, initial)
        a = run.change(
            initial,
            A.replace("110", "21") if healthy else A,
            [("O", 102), ("C", 3), ("O", 104)],
            freeze=not healthy,
        )
        run.observe(ask, a)
        yield a, ask


def setup(run, healthy=False):
    with initialized_process(run, healthy) as (a, _):
        return a


def request(installation, prior, epoch):
    require(0 < epoch < 1 << 64, "invalid request epoch")
    return {
        "installation": installation,
        "parent": prior["source"],
        "cut": prior["cut"],
        "epoch": epoch,
        "operation": f"{epoch:016x}" + uuid4().hex,
    }


def prepare(run, prior, offline, stale=False):
    run.drop(prior["cut"])
    gap_commit = base.commit(run.sql, offline)
    start = time.monotonic()
    run.reject(f"replication slot missing (last committed cut {prior['cut']})")
    record(
        "loss",
        reason="missing",
        cut=prior["cut"],
        gap_commit=gap_commit,
        seconds=time.monotonic() - start,
    )
    run.drain()
    equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
    epoch = run.inspect(prior)
    if stale:
        run.request = request(run.bucket.name, prior, epoch - 1)
        run.reject("stale replacement request", mode="resnapshot")
        run.drain()
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        epoch = run.inspect(prior)
    fresh_request(run, prior, epoch)


def invalidated(run, reason):
    a = setup(run)
    gap = base.commit(run.sql, B.format(hidden=-2))
    equal(run.slot_status()["confirmed"], a["cut"])
    run.reason = reason
    idle = reason == "idle_timeout"
    setting, value = ("idle_replication_slot_timeout", "1s") if idle else ("max_slot_wal_keep_size", "1MB")

    def configure(command, expected):
        run.sql(command)
        equal(run.sql("SELECT pg_reload_conf()"), "t")
        equal(run.sql("SHOW " + setting), expected)

    configure(f"ALTER SYSTEM SET {setting} = '{value}'", value)
    sql = """
        SELECT json_build_object('inactive',NOT active AND active_pid IS NULL,
            'since',inactive_since,'reason',invalidation_reason,'status',wal_status,
            'restart',restart_lsn-'0/0','confirmed',confirmed_flush_lsn-'0/0',
            'insert',pg_current_wal_insert_lsn()-'0/0',
            'idle',current_setting('idle_replication_slot_timeout'),
            'keep',current_setting('max_slot_wal_keep_size'))
        FROM pg_replication_slots WHERE slot_name='wfslot' AND database=current_database()
          AND plugin='pgoutput' AND NOT temporary AND NOT two_phase AND NOT failover AND NOT synced
    """
    before = json.loads(run.sql(sql))
    require(
        before["inactive"] and before["since"] and before["reason"] is None,
        "inactive slot",
    )
    equal(before["confirmed"], a["cut"])
    record("before_fault", **before)
    if not idle:
        equal(before["idle"], "0")
        equal(run.sql("SHOW wal_segment_size"), "16MB")
        for _ in range(2):
            run.sql("SELECT pg_logical_emit_message(false,'fixture','x'),pg_switch_wal()")
    for attempt in range(6 if idle else 3):
        started = time.monotonic()
        run.sql("CHECKPOINT")
        status = json.loads(run.sql(sql))
        record(
            "checkpoint",
            attempt=attempt + 1,
            seconds=time.monotonic() - started,
            **status,
        )
        require(
            status["inactive"] and 0 <= status["insert"] - before["insert"] <= 34 << 20,
            "fault WAL",
        )
        if status["reason"]:
            break
        time.sleep(1)
    equal(status["reason"], reason)
    if not idle:
        equal(status["status"], "lost")
    configure("ALTER SYSTEM RESET " + setting, "0" if idle else "64MB")
    start = time.monotonic()
    run.reject(f"replication slot invalid: {reason} (last committed cut {a['cut']})")
    record(
        "loss",
        reason=reason,
        cut=a["cut"],
        gap_commit=gap,
        seconds=time.monotonic() - start,
    )
    run.drain()
    after = json.loads(run.sql(sql))
    equal(after["reason"], reason)
    require(
        after["confirmed"] in (None, a["cut"]) and after["inactive"],
        "feedback after loss",
    )
    record("invalidated", **after)
    fresh_request(run, a, run.inspect(a))
    replace(run, a)
    # Only the original, proven-invalid fixture slot can be retired after selection.
    final = json.loads(run.sql(sql))
    equal(final["reason"], reason)
    require(
        final["inactive"] and final["confirmed"] == after["confirmed"],
        "changed predecessor",
    )
    run.sql("SELECT pg_drop_replication_slot('wfslot')")
    equal(run.sql("SELECT slot_name FROM pg_replication_slots"), run.slot)
    record("retired", slot="wfslot", reason=reason)


def fresh_request(run, prior, epoch):
    run.request = request(run.bucket.name, prior, epoch)
    run.slot = "wfslot_" + run.request["operation"]
    record("request", payload=run.request)


def gate(child, name):
    equal(base.line(child.stderr), "HIT " + name)
    record("gate", site=name)


def replace(run, prior, concurrent=True):
    start = time.monotonic()
    with run.process("resnapshot", fault="snapshot", kill=True) as (ask, child):
        gate(child, "snapshot")
        run.reject("owner busy", mode="resnapshot")
        s = run.snapshot(prior)
        equal(run.slot_status()["positions"], [None] * 3)
        expected = s
        if concurrent:
            mapping = s["lineage"]["mapping"]
            dml = C if mapping == 1 else C.replace("amount=8", "amount=8,note='live'")
            expected = run.change(s, dml, [("C", 2), ("C", 3), ("O", 103), ("O", 104)], mapping=mapping)
            equal(run.slot_status()["confirmed"], s["cut"])
        print("continue", file=child.stdin, flush=True)
        marker, value = base.line(child.stderr).split(" ", 1)
        equal(marker, "SEEDED")
        actual = json.loads(value)
        record("seeded", seconds=time.monotonic() - start, actual=actual)
        equal(verify_inspection(actual, s, run.count), run.request["epoch"] + 1)
        run.feedback(s["cut"])
        equal(ask("continue"), {"ready": s["cut"]})
        record("ready", seconds=time.monotonic() - start, cut=s["cut"])
        require(time.monotonic() - start <= 20, "resnapshot deadline")
        run.observe(ask, expected)
        record("caught_up", seconds=time.monotonic() - start, cut=expected["cut"])
        # This crash tests the committed cut. Keep GC replies out of the kill window.
        stop_at_idle(child, run.bucket)
    run.inspect(expected)
    return expected


def settlement(run):
    a = setup(run)
    prepare(run, a, B.format(hidden=-2))
    c = replace(run, a)
    prepare(run, c, "UPDATE orders SET amount=9 WHERE order_id=103;")
    seed = replace(run, c, concurrent=False)
    for cycle in range(8):
        with run.process() as (ask, _):
            equal(ask(), {"ready": seed["cut"]})
            run.observe(ask, seed)
            if cycle == 0:
                checkpoint_sequence = (seed["sequence"] // 16 + 1) * 16
                checkpoint_identity = lambda refs: sorted(
                    (
                        checkpoint["id"],
                        checkpoint["manifest_id"],
                        checkpoint["expire_time"],
                    )
                    for checkpoint in refs["head"]["checkpoints"]
                )
                before_refs = None
                checkpoints = []
                checked_checkpoint_gate = False

                def check_checkpoint_gate(candidate, found):
                    nonlocal checked_checkpoint_gate
                    assert_protected_references(run, candidate)
                    ask("collect")
                    after_refs = ask("references")
                    now_ms = int(time.time() * 1000)
                    still_live = [
                        item
                        for item in found
                        if item[2] is None
                        or int(datetime.fromisoformat(item[2].replace("Z", "+00:00")).timestamp() * 1000) > now_ms
                    ]
                    after_ids = checkpoint_identity(after_refs)
                    for item in still_live:
                        require(item in after_ids, f"still-live checkpoint removed by collect: {item}")
                    assert_protected_references(run, after_refs)
                    record(
                        "protected_checkpoint_collection",
                        checkpoints=found,
                        still_live=still_live,
                        expired_during_collect=len(found) - len(still_live),
                        before=candidate,
                        after=after_refs,
                    )
                    checked_checkpoint_gate = True

                while seed["sequence"] < checkpoint_sequence:
                    next_cut = seed["sequence"]
                    seed = run.change(
                        seed,
                        f"UPDATE orders SET amount={20 + next_cut % 50} WHERE order_id=102;",
                        [("O", 102)],
                    )
                    run.observe(ask, seed)
                    if not checked_checkpoint_gate:
                        candidate = ask("references")
                        found = checkpoint_identity(candidate)
                        if found:
                            check_checkpoint_gate(candidate, found)
                if not checked_checkpoint_gate:
                    before_refs = ask("references")
                    checkpoints = checkpoint_identity(before_refs)
                    for _ in range(30):
                        if checkpoints:
                            break
                        time.sleep(0.05)
                        before_refs = ask("references")
                        checkpoints = checkpoint_identity(before_refs)
                    require(checkpoints, "no checkpoint at the protected-object gate")
                    check_checkpoint_gate(before_refs, checkpoints)
            for phase in ("open", "settled"):
                if phase == "settled":
                    time.sleep(4)
                    equal(ask("collect")["cut"], seed["cut"])
                refs = ask("references")
                inventory = run.bucket.inventory()
                record("objects", cycle=cycle, phase=phase, refs=refs, inventory=inventory)
                head = refs["head"]
                equal(
                    sorted(p["id"] for p in refs["protected"]),
                    sorted(p["manifest_id"] for p in head["checkpoints"]),
                )
                prefix = f"ms110-v3/{run.bucket.name}/"
                required = set()
                for manifest in [head, *refs["protected"]]:
                    require(not manifest["segments"] and not manifest["external_dbs"], "unexpected reference")
                    require(prefix + f"manifest/{manifest['id']:020}.manifest" in inventory, "lost manifest")
                    views = manifest["l0"] + [v for r in manifest["compacted"] for v in r["sst_views"]]
                    required.update(prefix + "compacted/" + v["sst"]["id"] + ".sst" for v in views)
                physical = {k for k in inventory if "/compacted/" in k}
                require(required and required <= physical, "lost protected table")
                if phase == "settled":
                    equal(head["checkpoints"], [])
                    extra = physical - required
                    gc_info = refs["gc"]
                    cutoff = gc_cutoff_ms(gc_info, int(time.time() * 1000)) or 0
                    wm = gc_info["compaction_low_watermark_ms"]
                    min_age = gc_info["min_age_ms"]
                    eligible_debt = sorted(
                        k for k in extra if ulid_timestamp_ms(Path(k).stem) < cutoff
                    )
                    if extra:
                        require(
                            cutoff > 0,
                            f"unreferenced SSTs remain without a completed compaction watermark: {sorted(extra)}",
                        )
                        record(
                            "watermark_protected_ssts",
                            cycle=cycle,
                            extra={k: ulid_timestamp_ms(Path(k).stem) for k in sorted(extra)},
                            cutoff_ms=cutoff,
                            compaction_low_watermark_ms=wm,
                            newest_l0_ms=gc_info["newest_l0_ms"],
                            min_age_ms=min_age,
                            eligible_debt=eligible_debt,
                        )
                    equal(eligible_debt, [])
    run.inspect(seed)


def continuation(run, hidden, repeat=False):
    a = setup(run, healthy=run.count in (1, 2))
    prepare(run, a, B.format(hidden=hidden), stale=True)
    c = replace(run, a)
    start = time.monotonic()
    with run.process() as (ask, _):
        equal(ask(), {"ready": c["cut"]})
        record("cold_ready", seconds=time.monotonic() - start)
        require(time.monotonic() - start <= 20, "cold activation deadline")
        run.observe(ask, c)
        d = run.change(c, D, [("C", 9), ("O", 102)])
        run.observe(ask, d)
        record("first_verified_update", seconds=time.monotonic() - start)
    run.inspect(d)
    # Across both twins the hidden row is invisible at C, then contributes at D.
    equal(
        c["sales"]["rows"],
        [["East", 1, "800"], ["North", 2, "700"], ["West", 1, "600"]],
    )
    equal(
        d["sales"]["rows"],
        [
            ["East", 2, str((8 + hidden) * 100)],
            ["North", 2, "1400"],
            ["West", 1, "600"],
        ],
    )
    if repeat:
        prepare(
            run,
            d,
            "UPDATE customers SET region='Restored' WHERE customer_id=9; "
            "UPDATE orders SET amount=9 WHERE order_id=103;",
        )
        next_seed = replace(run, d, concurrent=False)
        with run.process() as (ask, _):
            equal(ask(), {"ready": next_seed["cut"]})
            updated = run.change(
                next_seed,
                "UPDATE orders SET amount=5 WHERE order_id=102;",
                [("O", 102)],
            )
            run.observe(ask, updated)
        run.inspect(updated)
    record("witness", hidden=hidden, c=c["sales"]["rows"], d=d["sales"]["rows"])


def interrupted(run, fault):
    a = setup(run)
    prepare(run, a, B.format(hidden=-2))
    stalled = fault in ("drop", "lose", "late")
    site = "snapshot" if stalled else "selected" if fault == "lostselected" else fault
    with run.process("resnapshot", fault=site, kill=True, delayed=stalled) as (
        _,
        child,
    ):
        gate(child, site)
        s = run.snapshot(a)
        cut = s["cut"]
        if stalled:
            run.bucket.arm("stall")
            print("continue", file=child.stdin, flush=True)
            run.bucket.wait()
            require(
                not select.select([child.stdout], [], [], 0.15)[0],
                "READY during stalled replacement",
            )
            if fault == "lose":
                run.bucket.release("lose")
        if fault == "feedback":
            run.feedback(cut)
        else:
            status = run.slot_status()
            equal(status["confirmed"], cut)
            equal(status["positions"], [None] * 3)
        require(not select.select([child.stdout], [], [], 0)[0], "premature READY")
    if stalled:
        require(run.bucket.active(), "no delayed WAL request")
        added = None
        if fault == "drop":
            run.bucket.release("drop")
        elif fault == "late":
            # wait4 has reaped the worker. Only now let the proxy forward the held WAL PUT.
            equal(child.returncode, -signal.SIGKILL)
            before = run.bucket.stats()
            run.bucket.release("lose")
            after = run.bucket.stats()
            equal(after["wal_count"], before["wal_count"] + 1)
            added = after["wal_bytes"] - before["wal_bytes"]
            require(added > 0, "late WAL did not reach Silo")
        record("wal_delivery", action=fault, wal_bytes_added=added)
        run.drain()
    # Resolve the exact operation from object storage before any orphan cleanup or source reconnection.
    if fault in ("snapshot", "preselect", "drop"):
        epoch = run.inspect(a)
        run.drop(cut)
        if fault == "preselect":
            # Even after verified orphan cleanup, the operation cannot move to a new epoch.
            require(epoch > run.request["epoch"], "unadvanced writer epoch")
            run.request = dict(run.request, epoch=epoch)
            run.reject("stale replacement request", mode="resnapshot")
            run.drain()
            equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
            old_slot = run.slot
            fresh_request(run, a, run.inspect(a))
            require(run.slot != old_slot, "reused orphan")
            replace(run, a)
    elif fault == "lostselected":
        # Resolve S before acting on the selected slot. Even the exact request
        # may not recreate it or roll the operation back to the old lineage.
        run.inspect(s)
        run.drop(cut)
        for mode in ("resume", "resnapshot"):
            run.reject(f"replication slot missing (last committed cut {cut})", mode=mode)
            run.drain()
            equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
            run.inspect(s)
    else:
        run.inspect(s)
        # The durable operation ID cannot be rebound. An exact retry reuses the selected
        # lineage and slot even though inspection has advanced the writer epoch.
        selected = run.request
        run.request = dict(selected, cut=selected["cut"] + 1)
        run.reject("operation already used", mode="resnapshot")
        run.drain()
        run.request = selected
        run.inspect(s)
        with run.process("resnapshot") as (ask, _):
            equal(ask(), {"ready": cut})
            equal(run.sql("SELECT slot_name FROM pg_replication_slots"), run.slot)
            run.observe(ask, s)
            c = run.change(s, C, [("C", 2), ("C", 3), ("O", 103), ("O", 104)])
            run.observe(ask, c)
        run.inspect(c)


def snapshot_timeout(run):
    a = setup(run)
    prepare(run, a, B.format(hidden=-2))
    timeout_setting = "idle_in_transaction_session_timeout"

    def configure(command, expected):
        run.sql(command)
        equal(run.sql("SELECT pg_reload_conf()"), "t")
        equal(run.sql("SHOW " + timeout_setting), expected)

    configure("ALTER SYSTEM SET idle_in_transaction_session_timeout = '1s'", "1s")
    log = run.root / "postgres.log"
    log_offset = log.stat().st_size
    try:
        with run.process(
            "resnapshot", fault="snapshot", error="Broken pipe"
        ) as (_, child):
            gate(child, "snapshot")
            activity_sql = """
                SELECT coalesce(json_agg(json_build_object('pid',pid,'query',query) ORDER BY pid),'[]')
                FROM pg_stat_activity
                WHERE application_name='rockstream' AND state LIKE 'idle in transaction%'
                  AND position('public.customers' in query)>0
            """
            importing = json.loads(run.sql(activity_sql))
            equal(len(importing), 1)
            pid = importing[0]["pid"]
            require(
                not select.select([child.stdout], [], [], 0)[0],
                "READY during timed-out snapshot",
            )
            deadline = time.monotonic() + 5
            timeout_lines = []
            log_lines = []
            remaining = importing
            while time.monotonic() < deadline:
                log_lines = log.read_bytes()[log_offset:].decode("utf-8", "replace").splitlines()
                timeout_lines = [line for line in log_lines if "idle-in-transaction timeout" in line]
                remaining = json.loads(run.sql(activity_sql))
                if timeout_lines and not remaining:
                    break
                time.sleep(0.05)
            record(
                "timeout_observation",
                importer_pid=pid,
                server_log_tail=log_lines[-10:],
                remaining_importers=remaining,
            )
            require(
                any(re.search(
                    rf"\[{pid}\] FATAL:\s+terminating connection due to idle-in-transaction timeout",
                    line,
                )
                    for line in timeout_lines)
                and not remaining,
                "PostgreSQL importer timeout not observed",
            )
            record("importer_timeout", server_log=timeout_lines[-1], importing_backend=pid)
            try:
                print("continue", file=child.stdin, flush=True)
            except BrokenPipeError:
                require(child.poll() is not None, "snapshot worker closed input while still running")
        orphan_slot = run.slot
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        record("request_slot_cleanup", slot=orphan_slot, status="absent")
    finally:
        configure("ALTER SYSTEM RESET idle_in_transaction_session_timeout", "0")

    orphan_slot = run.slot
    request = run.request
    with run.process("resnapshot", error="stale replacement request"):
        pass
    equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
    record("same_operation_retry", request=request, error="stale replacement request")

    epoch = run.inspect(a)
    fresh_request(run, a, epoch)
    require(run.request["operation"] != request["operation"], "fresh retry reused operation")
    record("fresh_operation_retry", operation=run.request["operation"], slot=run.slot,
           disposition="explicit retry after automatic owned-slot cleanup")
    with run.process("resnapshot", fault="snapshot") as (ask, child):
        gate(child, "snapshot")
        seed = run.snapshot(a)
        concurrent = run.change(seed, "UPDATE orders SET amount=25 WHERE order_id=102;", [("O", 102)])
        print("continue", file=child.stdin, flush=True)
        marker, value = base.line(child.stderr).split(" ", 1)
        equal(marker, "SEEDED")
        actual = json.loads(value)
        equal(verify_inspection(actual, seed, run.count), run.request["epoch"] + 1)
        run.feedback(seed["cut"])
        equal(ask("continue"), {"ready": seed["cut"]})
        run.observe(ask, concurrent)
    run.inspect(concurrent)


def lost_seed_reply(run):
    prior = setup(run)
    prepare(run, prior, B.format(hidden=-2))
    with run.process(
        "resnapshot", fault="handoff-lostreply", error="test lost seed commit reply"
    ) as (_, child):
        gate(child, "handoff-after-final-scan")
        seed = run.snapshot(prior)
        x = run.change(seed, "UPDATE customers SET region='East' WHERE customer_id=1;", [("C", 1)])
        require(seed["cut"] < x["cut"], "X after replacement snapshot")
        print("continue", file=child.stdin, flush=True)

        gate(child, "handoff-after-stream-start")
        status = run.slot_status()
        equal([status["active"], status["confirmed"]], [True, seed["cut"]])
        y = run.change(x, "UPDATE orders SET amount=25 WHERE order_id=102;", [("O", 102)])
        require(x["cut"] < y["cut"], "Y after X")
        print("continue", file=child.stdin, flush=True)
        gate(child, "handoff-seed-reply-lost")

    run.inspect(seed)
    status = run.slot_status()
    equal([status["active"], status["confirmed"]], [False, seed["cut"]])

    with run.process(fault="after", kill=True) as (ask, child):
        equal(ask(), {"ready": seed["cut"]})
        gate(child, "after")
        equal(run.slot_status()["confirmed"], seed["cut"])
    run.inspect(x)
    with run.process(fault="redeliver") as (ask, child):
        equal(ask(), {"ready": x["cut"]})
        equal(base.line(child.stderr), f"HIT duplicate {x['cut']} {x['sequence']}")
        run.observe(ask, y)
        deleted = run.change(y, "DELETE FROM orders WHERE order_id=101;", [("O", 101)])
        run.observe(ask, deleted)
    run.inspect(deleted)
    record("lost_seed_commit_reply", seed=seed["cut"], x=x["cut"], y=y["cut"],
           deletion=deleted["cut"], resolution="cold object inspection selected complete replacement")


def replacement_guard(run, name):
    a = setup(run)
    offline = B.format(hidden=-2)
    if name in ("rows32", "rows33"):
        # B leaves two customers and four orders. Each scan separately fits the limit.
        n = int(name[4:])
        offline += f"INSERT INTO customers SELECT i,'Extra' FROM generate_series(1001,{1000 + n - 6}) i;"
    prepare(run, a, offline)
    if name in ("rows32", "rows33"):
        equal(len(images(run.sql)), n)
        if n == 32:
            replace(run, a, concurrent=False)
        else:
            run.reject("snapshot count", mode="resnapshot")
            run.drain()
            run.inspect(a)
            run.drop(run.slot_status()["confirmed"])
    elif name == "slotlost":
        with run.process("resnapshot", fault="snapshot", error="replication slot missing") as (_, child):
            gate(child, "snapshot")
            status = run.slot_status()
            equal(status["positions"], [None] * 3)
            run.drop(status["confirmed"])
            print("continue", file=child.stdin, flush=True)
            require(select.select([child.stdout], [], [], 20)[0], "refusal timeout")
            equal(child.stdout.read(1), "")
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        run.inspect(a)
    elif name == "unknown":
        # A matching slot name does not prove this operation created it.
        run.sql(f"SELECT pg_create_logical_replication_slot('{run.slot}', 'pgoutput')")
        before = run.slot_status()
        equal(before["active"], False)
        run.reject("unexpected slot", mode="resnapshot")
        run.drain()
        run.inspect(a)
        equal(run.sql("SELECT slot_name FROM pg_replication_slots"), run.slot)
        equal(run.slot_status()["confirmed"], before["confirmed"])
        # Never remove the unknown slot. The enclosing disposable cluster is torn down.
    elif name == "unavailable":
        c = replace(run, a)
        bucket = run.bucket
        before = bucket.stats()["operations"]
        bucket.arm("deny")
        run.reject("native: ", mode="inspect-stale")
        bucket.release()
        run.drain()
        delta = overlap.delta(before, bucket.stats()["operations"])
        require(delta["GET"]["statuses"]["403"] > 0, "missing denied dependency")
        for method in ("PUT", "DELETE", "MULTI_DELETE"):
            equal(delta.get(method, {}).get("requests", 0), 0)
        unchanged(run, c)
    else:
        raise AssertionError("unhandled replacement guard")


def verified_wal_ids(run, replay_after, inventory=None):
    inventory = run.bucket.inventory() if inventory is None else inventory
    prefix = f"ms110-v3/{run.bucket.name}/wal/"
    ids = sorted(
        int(Path(key).stem)
        for key in inventory
        if key.startswith(prefix) and int(Path(key).stem) > replay_after
    )
    equal(ids, list(range(replay_after + 1, replay_after + len(ids) + 1)))
    return ids


def assert_fence_owner(run, inventory, ids):
    prefix = f"ms110-v3/{run.bucket.name}/wal/"
    require(len(ids) >= 2, "missing open fence and owner WAL")
    equal(inventory[f"{prefix}{ids[-2]:020}.sst"], 0)
    require(inventory[f"{prefix}{ids[-1]:020}.sst"] > 0, "empty owner WAL")


def observed_object_failures(exchange, limit=64):
    failures = []
    total = 0

    def observe(method, path, headers, body):
        nonlocal total
        try:
            result = exchange(method, path, headers, body)
        except Exception as error:
            total += 1
            failures.append({"method": method, "path": path.split("?", 1)[0].lstrip("/").partition("/")[2][:512],
                             "outcome": type(error).__name__})
            del failures[:-limit]
            raise
        if result is None or not 200 <= result[0] < 300:
            total += 1
            failures.append({"method": method, "path": path.split("?", 1)[0].lstrip("/").partition("/")[2][:512],
                             "status": "lost" if result is None else result[0]})
            del failures[:-limit]
        return result

    return observe, failures, lambda: total


def interrupt_at(run, mode, fault, expected_epoch=None, protected=()):
    before = run.bucket.inventory()
    prior = run.bucket.stats()
    start = time.monotonic()
    failures = None
    failure_total = None
    original_exchange = run.bucket._exchange
    observed_exchange, failures, failure_total = observed_object_failures(original_exchange)
    run.bucket._exchange = observed_exchange
    child = None
    try:
        try:
            with run.process(mode, fault=fault, kill=True) as (_, child):
                seen = []
                while len(seen) < 32:
                    try:
                        line = base.line(child.stderr)
                    except RuntimeError as error:
                        if child.poll() is not None and child.stdout is not None:
                            record(
                                "fault_gate_process_exit",
                                mode=mode,
                                fault=fault,
                                exit_code=child.returncode,
                                stderr_lines=seen,
                                stdout=child.stdout.read(),
                                error=str(error),
                                object_failures=failures,
                                object_failure_total=failure_total(),
                            )
                        raise
                    seen.append(line)
                    if line == f"HIT {fault}":
                        break
                require(seen and seen[-1] == f"HIT {fault}", f"missed {fault} gate: {seen}")
                require(child.poll() is None, f"worker exited before {fault} kill")
                epoch = None
                if expected_epoch is not None:
                    matches = [re.fullmatch(r"OWNER_EPOCH (\d+)", line) for line in seen]
                    matches = [match for match in matches if match is not None]
                    require(len(matches) == 1, "missing interrupted-open manifest epoch")
                    epoch = int(matches[0].group(1))
                    require(epoch == expected_epoch + 1, "interrupted open did not advance writer epoch once")
                record(
                    "fault_gate",
                    mode=mode,
                    fault=fault,
                    lines=seen,
                    pid=child.pid,
                    manifest_epoch_before=expected_epoch,
                    manifest_epoch_after=epoch,
                    object_failures=failures,
                    object_failure_total=failure_total(),
                )
        except Exception as error:
            drain_error = None
            drained = False
            if child is not None and child.poll() is not None:
                try:
                    run.drain()
                    drained = True
                except Exception as failure:
                    drain_error = {"type": type(failure).__name__, "message": str(failure)[:256]}
                try:
                    stats = run.bucket.stats()
                except Exception as failure:
                    stats = {"unavailable": {"type": type(failure).__name__, "message": str(failure)[:256]}}
                inventory_error = None
                try:
                    after = run.bucket.inventory_snapshot()
                except Exception as failure:
                    after = None
                    inventory_error = {"type": type(failure).__name__, "message": str(failure)[:256]}
                inventory_reconciled = getattr(run, "last_drain_reconciled", drained)
                record(
                    "fault_gate_failure_inventory",
                    mode=mode,
                    fault=fault,
                    child_exit_code=child.returncode,
                    before=before,
                    after=after,
                    drain_completed=drained,
                    inventory_reconciled=inventory_reconciled,
                    inventory_verified_by_drain=inventory_reconciled and after is not None,
                    drain_error=drain_error,
                    inventory_error=inventory_error,
                    prior_operations=prior["operations"],
                    operations=stats.get("operations"),
                    live=[stats.get("live_count"), stats.get("live_bytes")],
                    peak=[stats.get("peak_count"), stats.get("peak_bytes")],
                    failed_deletes=stats.get("failed_deletes"),
                    transport_failures=stats.get("transport_failures"),
                    transport_failure_total_before=prior.get("transport_failure_total", 0),
                    transport_failure_total_after=stats.get("transport_failure_total"),
                    transport_failure_events=[
                        event for event in stats.get("transport_failure_events", [])
                        if event["sequence"] > prior.get("transport_failure_total", 0)
                    ],
                    object_failures=failures,
                    object_failure_total=failure_total(),
                    error_type=type(error).__name__,
                    error=str(error)[:256],
                )
            raise
    finally:
        run.bucket._exchange = original_exchange
    after = run.bucket.inventory()
    required = set(protected)
    require(required <= set(after), "interrupted open lost protected objects")
    stats = run.bucket.stats()
    record(
        "interrupted_inventory",
        mode=mode,
        fault=fault,
        seconds=time.monotonic() - start,
        before=before,
        after=after,
        prior_operations=prior["operations"],
        operations=stats["operations"],
        live=[stats["live_count"], stats["live_bytes"]],
        peak=[stats["peak_count"], stats["peak_bytes"]],
        failed_deletes=stats["failed_deletes"],
        transport_failures=stats["transport_failures"],
        protected=sorted(required),
    )
    return after


def manifest_only_open_gap(run, expected_epoch, protected=(), inspect=True):
    before = run.bucket.inventory()
    prior = run.bucket.stats()
    run.bucket.arm("fence")
    with run.worker("resume") as child:
        run.bucket.wait()
        _, diagnostics = child.communicate(timeout=10)
        require(child.returncode != 0, "stock open survived a refused fence PUT")
    run.bucket.release()
    run.drain()
    interrupted = run.bucket.inventory()
    current = run.bucket.stats()
    manifest_prefix = f"ms110-v3/{run.bucket.name}/manifest/"
    before_ids = [
        int(Path(key).stem) for key in before if key.startswith(manifest_prefix)
    ]
    after_ids = [
        int(Path(key).stem) for key in interrupted if key.startswith(manifest_prefix)
    ]
    require(before_ids and after_ids, "missing manifest around refused fence PUT")
    equal(max(after_ids), max(before_ids) + 1)
    new_objects = {key: size for key, size in interrupted.items() if key not in before}
    manifest_key = f"{manifest_prefix}{max(after_ids):020}.manifest"
    require(
        set(interrupted) == set(before) | {manifest_key}
        and all(interrupted[key] == size for key, size in before.items())
        and set(new_objects) == {manifest_key},
        "manifest-only interruption left an unexpected object class",
    )
    required = set(protected)
    require(required <= set(interrupted), "manifest-only interruption lost protected objects")
    operation_delta = overlap.delta(prior["operations"], current["operations"])
    class_delta = overlap.delta(prior["operations_by_class"], current["operations_by_class"])
    equal(operation_delta["PUT"]["requests"], 2)
    equal({k: v for k, v in operation_delta["PUT"]["statuses"].items() if v}, {"200": 1, "503": 1})
    require(
        all(operation_delta.get(kind, {}).get("requests", 0) == 0 for kind in ("DELETE", "MULTI_DELETE")),
        "manifest-only interruption attempted deletion",
    )
    equal(class_delta["manifest"]["PUT"]["requests"], 1)
    equal({k: v for k, v in class_delta["wal"]["PUT"]["statuses"].items() if v}, {"503": 1})
    require(current["fences_failed"] == prior["fences_failed"] + 1,
            "refused fence PUT was not observed exactly once")
    observed_epoch = None
    if inspect:
        with run.worker("inspect-stale") as child:
            observed = json.loads(base.line(child.stdout))
            equal(child.wait(timeout=20), 0)
        # inspect-stale itself activates a writer epoch after the manifest-only gap.
        equal(observed["epoch"], expected_epoch + 2)
        observed_epoch = observed["epoch"]
    run.drain()
    settled = run.bucket.inventory()
    if not inspect:
        equal(settled, interrupted)
    record(
        "stock_manifest_only_gap",
        expected_epoch=expected_epoch,
        observed_epoch=observed_epoch,
        manifest_id_before=max(before_ids),
        manifest_id_after=max(after_ids),
        new_objects=new_objects,
        operation_delta=operation_delta,
        operation_class_delta=class_delta,
        interrupted_inventory=interrupted,
        settled_inventory=settled,
        diagnostics=diagnostics,
    )
    return settled


def drain_state(line):
    match = re.fullmatch(
        r"DRAIN VERIFIED files=(\d+) after=(\d+) through=(\d+) seq=(\d+) "
        r"manifest_epoch=(\d+) verified_epoch=(\d+) continuation=(Normal|High|Low) "
        r"ready_tail=(\d+) "
        r"checkpoints=([-\da-f:,]+)",
        line,
    )
    require(match is not None, f"invalid verified drain line: {line}")
    files, after, through, seq, manifest_epoch, verified_epoch = map(int, match.groups()[:6])
    return (
        files,
        after,
        through,
        seq,
        manifest_epoch,
        verified_epoch,
        match.group(7),
        int(match.group(8)),
        checkpoint_state(match.group(9)),
    )


def checkpoint_state(value):
    if value == "-":
        return {}
    result = {}
    for item in value.split(","):
        checkpoint_id, manifest_id, expiry = item.split(":")
        result[(str(checkpoint_id), int(manifest_id))] = None if expiry == "-" else int(expiry)
    return result


def expected_checkpoint_state(refs):
    result = {}
    for checkpoint in refs["head"]["checkpoints"]:
        expire_time = checkpoint["expire_time"]
        expiry = (
            None
            if expire_time is None
            else int(datetime.fromisoformat(expire_time.replace("Z", "+00:00")).timestamp() * 1000)
        )
        result[(str(checkpoint["id"]), int(checkpoint["manifest_id"]))] = expiry
    return result


def assert_checkpoint_state(refs, observed, now_ms=None, allow_prior_expiring=False):
    if refs is None:
        return
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    actual = checkpoint_state(observed) if isinstance(observed, str) else observed
    expected = expected_checkpoint_state(refs)
    for identity, expiry in actual.items():
        if identity in expected:
            equal(expiry, expected[identity])
        elif allow_prior_expiring and expiry is not None:
            continue
        else:
            require(False, "unexpected checkpoint reference appeared during drain")
    for identity, expiry in expected.items():
        if expiry is None or expiry > now_ms:
            require(identity in actual, "still-live checkpoint reference was removed")
            equal(actual[identity], expiry)


def drain_process(
    run,
    fault=None,
    expected_files=None,
    protected=(),
    expected_manifest_epoch=None,
    expected_verified_epoch=None,
    expected_continuation=None,
    expected_replay_after=None,
    expected_refs=None,
    expected_ready_tail=None,
    allow_prior_expiring=False,
):
    before = run.bucket.inventory()
    prior_stats = run.bucket.stats()
    prior_operations = prior_stats["operations"]
    start = time.monotonic()
    result = None
    with run.worker("drain", fault=fault) as child:
        if fault:
            seen = []
            while len(seen) < 64:
                line = base.line(child.stderr)
                seen.append(line)
                if line == f"HIT {fault}":
                    break
            require(seen and seen[-1] == f"HIT {fault}", f"missed {fault} gate: {seen}")
            verified = next((line for line in seen if line.startswith("DRAIN VERIFIED ")), None)
            require(verified is not None, "missing verified drain range")
            (
                files,
                after,
                through,
                seq,
                manifest_epoch,
                verified_epoch,
                continuation,
                ready_tail,
                checkpoints,
            ) = drain_state(verified)
            require(files == expected_files and through - after == files, "wrong verified drain range")
            require(expected_replay_after is None or after == expected_replay_after, "wrong prior replay watermark")
            assert_checkpoint_state(
                expected_refs, checkpoints, allow_prior_expiring=allow_prior_expiring
            )
            require(
                expected_manifest_epoch is None or manifest_epoch == expected_manifest_epoch,
                "unexpected pre-drain manifest epoch",
            )
            require(
                expected_verified_epoch is None or verified_epoch == expected_verified_epoch,
                "unexpected verified epoch",
            )
            require(
                expected_continuation is None or continuation == expected_continuation,
                "unexpected selected continuation",
            )
            require(
                expected_ready_tail is None or ready_tail == expected_ready_tail,
                "unexpected selected recovery tail",
            )
            opened = next((line for line in seen if line.startswith("DRAIN OPENED ")), None)
            require(opened is not None, "missing post-fence drain observation")
            opened_match = re.fullmatch(
                r"DRAIN OPENED prior_epoch=(\d+) writer_epoch=(\d+) files=(\d+) "
                r"continuation=(Normal|High|Low) checkpoints=([-\da-f:,]+)",
                opened,
            )
            require(opened_match is not None, f"invalid post-fence drain observation: {opened}")
            prior_epoch, writer_epoch, opened_files = map(int, opened_match.groups()[:3])
            require(writer_epoch == prior_epoch + 1 and opened_files == files, "wrong interrupted drain epoch")
            require(opened_match.group(4) == continuation, "drain continuation changed during open")
            opened_checkpoints = checkpoint_state(opened_match.group(5))
            if allow_prior_expiring:
                require(opened_checkpoints == checkpoints, "checkpoints changed during drain open")
            else:
                assert_checkpoint_state(expected_refs, opened_checkpoints)
            record(
                "drain_fault_gate",
                lines=seen,
                files=files,
                after=after,
                through=through,
                seq=seq,
                manifest_epoch=manifest_epoch,
                verified_epoch=verified_epoch,
                continuation=continuation,
                ready_tail=ready_tail,
                post_open_epoch=writer_epoch,
                pid=child.pid,
            )
            child.kill()
        else:
            output, diagnostics = child.communicate("", timeout=30)
            equal(child.returncode, 0)
            equal(json.loads(output), {"drained": True})
            complete = next(
                (line for line in diagnostics.splitlines() if line.startswith("DRAIN COMPLETE ")),
                None,
            )
            require(complete is not None, "missing durable drain confirmation")
            verified = next(
                (line for line in diagnostics.splitlines() if line.startswith("DRAIN VERIFIED ")),
                None,
            )
            require(verified is not None, "missing verified drain range")
            (
                verified_files,
                after,
                through,
                verified_seq,
                manifest_epoch,
                verified_epoch,
                continuation_before,
                ready_tail,
                checkpoints,
            ) = drain_state(verified)
            require(expected_replay_after is None or after == expected_replay_after, "wrong prior replay watermark")
            assert_checkpoint_state(
                expected_refs, checkpoints, allow_prior_expiring=allow_prior_expiring
            )
            require(
                expected_manifest_epoch is None or manifest_epoch == expected_manifest_epoch,
                "unexpected pre-drain manifest epoch",
            )
            require(
                expected_verified_epoch is None or verified_epoch == expected_verified_epoch,
                "unexpected verified epoch",
            )
            require(
                expected_continuation is None or continuation_before == expected_continuation,
                "unexpected selected continuation",
            )
            require(
                expected_ready_tail is None or ready_tail == expected_ready_tail,
                "unexpected selected recovery tail",
            )
            opened = next((line for line in diagnostics.splitlines() if line.startswith("DRAIN OPENED ")), None)
            require(opened is not None, "missing post-fence drain observation")
            opened_match = re.fullmatch(
                r"DRAIN OPENED prior_epoch=(\d+) writer_epoch=(\d+) files=(\d+) "
                r"continuation=(Normal|High|Low) checkpoints=([-\da-f:,]+)",
                opened,
            )
            require(opened_match is not None, f"invalid post-fence drain observation: {opened}")
            prior_epoch, writer_epoch, opened_files = map(int, opened_match.groups()[:3])
            require(writer_epoch == prior_epoch + 1 and opened_files == verified_files, "wrong drain epoch")
            require(opened_match.group(4) == continuation_before, "drain continuation changed during open")
            opened_checkpoints = checkpoint_state(opened_match.group(5))
            if allow_prior_expiring:
                require(opened_checkpoints == checkpoints, "checkpoints changed during drain open")
            else:
                assert_checkpoint_state(expected_refs, opened_checkpoints)
            match = re.fullmatch(
                r"DRAIN COMPLETE files=(\d+) epoch=(\d+) replay_after=(\d+) last_l0_seq=(\d+) "
                r"next_wal=(\d+) continuation=(Normal|High|Low) ready_tail=(\d+) checkpoints=([-\da-f:,]+)",
                complete,
            )
            require(match is not None, f"invalid drain confirmation: {complete}")
            files, epoch, replay_after, last_l0_seq, next_wal = map(int, match.groups()[:5])
            continuation = match.group(6)
            ready_tail = int(match.group(7))
            require(files == expected_files == verified_files and epoch > 0, "wrong drain confirmation identity")
            require(
                expected_manifest_epoch is None or epoch == expected_manifest_epoch + 1,
                "wrong successful drain epoch",
            )
            require(through - after == files and replay_after == through, "wrong drained WAL watermark")
            require(
                expected_replay_after is None or replay_after == expected_replay_after + files,
                "wrong final replay watermark",
            )
            complete_checkpoints = checkpoint_state(match.group(8))
            if allow_prior_expiring:
                require(complete_checkpoints == checkpoints, "checkpoints changed during drain completion")
            else:
                assert_checkpoint_state(expected_refs, complete_checkpoints)
            require(next_wal == replay_after + 1 and last_l0_seq == verified_seq + 1, "wrong drain result")
            record(
                "drain_result",
                output=output.strip(),
                diagnostics=diagnostics,
                files=files,
                epoch=epoch,
                replay_after=replay_after,
                last_l0_seq=last_l0_seq,
                next_wal=next_wal,
                continuation=continuation,
                ready_tail=ready_tail,
                manifest_epoch_before=manifest_epoch,
                owner_epoch_before=verified_epoch,
                continuation_before=continuation_before,
            )
            result = {
                "files": files,
                "epoch": epoch,
                "replay_after": replay_after,
                "last_l0_seq": last_l0_seq,
                "next_wal": next_wal,
                "continuation": continuation,
                "ready_tail": ready_tail,
            }
    run.drain()
    interrupted_inventory = run.bucket.inventory()
    interrupted_stats = run.bucket.stats()
    operation_delta = overlap.delta(prior_operations, interrupted_stats["operations"])
    operation_class_delta = overlap.delta(
        prior_stats["operations_by_class"], interrupted_stats["operations_by_class"]
    )
    after = interrupted_inventory
    required = set(protected)
    require(required <= set(after), "drain interruption lost protected objects")
    stats = run.bucket.stats()
    if fault:
        equal(operation_delta["PUT"]["requests"], 1)
        equal({k: v for k, v in operation_delta["PUT"]["statuses"].items() if v}, {"200": 1})
        require(
            all(operation_delta.get(kind, {}).get("requests", 0) == 0 for kind in ("DELETE", "MULTI_DELETE")),
            "interrupted drain attempted deletion",
        )
        equal(operation_class_delta["manifest"]["PUT"]["requests"], 1)
        new_objects = {key: size for key, size in interrupted_inventory.items() if key not in before}
        namespace = native_namespace(run)
        manifest_prefix = f"{namespace}/{run.bucket.name}/manifest/"
        before_manifest_ids = [
            int(Path(key).stem) for key in before if key.startswith(manifest_prefix)
        ]
        after_manifest_ids = [
            int(Path(key).stem) for key in interrupted_inventory if key.startswith(manifest_prefix)
        ]
        require(before_manifest_ids and after_manifest_ids, "missing drain manifest inventory")
        equal(max(after_manifest_ids), max(before_manifest_ids) + 1)
        manifest_key = f"{manifest_prefix}{max(after_manifest_ids):020}.manifest"
        require(
            set(interrupted_inventory) == set(before) | {manifest_key}
            and all(interrupted_inventory[key] == size for key, size in before.items())
            and set(new_objects) == {manifest_key},
            "interrupted drain created an unexpected object class",
        )
    record(
        "drain_inventory",
        fault=fault,
        seconds=time.monotonic() - start,
        before=before,
        interrupted_inventory=interrupted_inventory,
        after=after,
        operation_delta=operation_delta,
        operation_class_delta=operation_class_delta,
        new_objects=(new_objects if fault else None),
        operations=stats["operations"],
        live=[stats["live_count"], stats["live_bytes"]],
        peak=[stats["peak_count"], stats["peak_bytes"]],
        failed_deletes=stats["failed_deletes"],
        transport_failures=stats["transport_failures"],
        protected=sorted(required),
    )
    return after, result


def source_pin(root):
    source = subprocess.run(
        ["git", "-C", root, "rev-parse", "HEAD"],
        check=True,
        text=True,
        capture_output=True,
    ).stdout.strip()
    tree = subprocess.run(
        ["git", "-C", root, "rev-parse", "HEAD^{tree}"],
        check=True,
        text=True,
        capture_output=True,
    ).stdout.strip()
    diff = subprocess.run(
        ["git", "-C", root, "diff", "--binary", "HEAD", "--"],
        check=True,
        capture_output=True,
    ).stdout
    untracked = subprocess.run(
        ["git", "-C", root, "ls-files", "--others", "--exclude-standard", "-z"],
        check=True,
        capture_output=True,
    ).stdout.split(b"\0")
    digest = hashlib.sha256(bytes.fromhex(tree))
    digest.update(diff)
    for name in sorted(filter(None, untracked)):
        path = Path(root, os.fsdecode(name))
        digest.update(b"\0" + name + b"\0")
        digest.update(os.fsencode(os.readlink(path)) if path.is_symlink() else path.read_bytes())
    return source, digest.hexdigest()


def record_fixture_pin(run, case, source_revision, source_tree_sha256, binary_sha256, pg_settings_sha256):
    silo = getattr(run.bucket, "attestation", None)
    require(silo is not None, "missing supervisor-owned Silo attestation")
    source, tree = source_pin(ROOT)
    binary_hash = hashlib.sha256(run.binary.read_bytes()).hexdigest()
    pg_config = run.root / "pg" / "postgresql.conf"
    observed_settings = {
        name: run.sql(f"SHOW {name}")
        for name in (
            "autovacuum",
            "listen_addresses",
            "log_temp_files",
            "max_connections",
            "max_parallel_workers",
            "max_replication_slots",
            "max_wal_senders",
            "max_wal_size",
            "max_worker_processes",
            "max_slot_wal_keep_size",
            "port",
            "shared_buffers",
            "temp_file_limit",
            "unix_socket_directories",
            "unix_socket_permissions",
            "wal_level",
            "wal_sender_timeout",
        )
    }
    require(observed_settings["unix_socket_directories"] == str(run.root), "wrong PostgreSQL socket path")
    observed_settings["unix_socket_directories"] = "<fixture-root>"
    settings_hash = hashlib.sha256(
        json.dumps(observed_settings, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    require(binary_hash == binary_sha256, "binary hash mismatch")
    require(settings_hash == pg_settings_sha256, "PostgreSQL settings hash mismatch")
    if case=="ms140":
        equal(run.sql("SHOW track_commit_timestamp"),"on")
        record("ms140_commit_clock",enabled=True)
    require(source_revision == source, "source revision mismatch")
    require(source_tree_sha256 == tree, "source tree hash mismatch")
    starting_inventory = run.bucket.inventory()
    equal(starting_inventory, {})
    record(
        "fixture_pin",
        case=case,
        source_revision=source_revision,
        source_tree_sha256=source_tree_sha256,
        binary_sha256=binary_hash,
        postgresql_config_sha256=hashlib.sha256(pg_config.read_bytes()).hexdigest(),
        postgresql_settings=observed_settings,
        postgresql_settings_sha256=settings_hash,
        postgresql_version=run.sql("SHOW server_version_num"),
        silo_image=SILO_IMAGE,
        silo=silo,
        bucket=run.bucket.name,
        starting_inventory=starting_inventory,
        max_workers=run.max_workers,
        max_seconds=run.max_seconds,
        max_requests=run.bucket.request_budget.request_limit,
        object_ceiling=768,
        byte_ceiling=48 << 20,
        outbound_egress="permitted by dedicated bridge; not filtered or measured",
        containment_stop_is_failure=True,
        cleanup_grace_seconds=5,
        worker_rss_observation=384 << 20,
    )
    space = os.statvfs(run.root)
    free = space.f_bavail * space.f_frsize
    require(free >= 1 << 30, "insufficient PostgreSQL disk headroom")
    record("postgres_disk_headroom", free_bytes=free, observed_cap=512 << 20, max_file_bytes=64 << 20)
    run.check_postgres_disk()
    require(run.sql("SHOW server_version_num") == "180007", "requires PostgreSQL 18.7")
    equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
    equal(
        run.sql("SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class "
                "WHERE relkind IN ('r','p') AND relnamespace='public'::regnamespace"),
        "customers,orders",
    )
    equal(
        run.sql("SELECT count(*) FROM ((SELECT customer_id,region FROM customers "
                "EXCEPT ALL VALUES (1,'North'),(2,'South')) UNION ALL "
                "(VALUES (1,'North'),(2,'South') EXCEPT ALL SELECT customer_id,region FROM customers)) d"),
        "0",
    )
    equal(
        run.sql("SELECT count(*) FROM ((SELECT order_id,customer_id,amount FROM orders "
                "EXCEPT ALL VALUES (101,1,10.00::numeric),(102,1,20.00),(103,2,7.00)) UNION ALL "
                "(VALUES (101,1,10.00::numeric),(102,1,20.00),(103,2,7.00) "
                "EXCEPT ALL SELECT order_id,customer_id,amount FROM orders)) d"),
        "0",
    )
    equal(
        run.sql("SELECT string_agg(c.relname, ',' ORDER BY c.relname) "
                "FROM pg_publication_tables p JOIN pg_class c ON c.relname=p.tablename "
                "WHERE p.pubname='wfpub' AND p.schemaname='public'"),
        "customers,orders",
    )
    equal(
        run.sql("SELECT count(*) FROM pg_class WHERE relkind IN ('r','p') "
                "AND relnamespace='public'::regnamespace AND relreplident <> 'f'"),
        "0",
    )


def recovery_tail(run, target, source_revision, source_tree_sha256, binary_sha256, pg_settings_sha256):
    require(target in (63, 64, 65, 66), "invalid recovery fixture boundary")
    record_fixture_pin(
        run,
        run.case,
        source_revision,
        source_tree_sha256,
        binary_sha256,
        pg_settings_sha256,
    )
    pressure_cutoff = None
    with initialized_process(run, healthy=True, fault="hold-checkpoints", kill=True) as (
        initial,
        ask,
    ):
        if run.case == "tail68pressure":
            initial, pressure_cutoff = gc_boundary(run, initial, ask)
        baseline = ask("stats")
        replay_after = baseline["replay_after"]
        initial_wal_ids = verified_wal_ids(run, replay_after)
        require(
            (0 if run.case == "tail68pressure" else 1) <= len(initial_wal_ids) <= target,
            "initial WAL tail exceeds target",
        )
        if run.case != "tail68pressure":
            equal(initial_wal_ids, [replay_after + 1])
        current = initial
        for index in range(len(initial_wal_ids), target):
            current = run.change(
                current,
                f"UPDATE orders SET amount={21 + index % 50} WHERE order_id=102;",
                [("O", 102)],
            )
            run.feedback(current["cut"])
            run.check_budget()
            if index % 8 == 7:
                record("postgres_disk", **run.check_postgres_disk())
        refs = ask("references")
        equal(
            refs["recovery"],
            {"continuation": "Normal", "ready_tail": 1080},
        )
        protected = reference_keys(run, refs)
        inventory = run.bucket.inventory()
        staged = verified_wal_ids(run, replay_after, inventory)
        equal(staged, list(range(replay_after + 1, replay_after + target + 1)))
        equal(refs["head"]["replay_after_wal_id"], replay_after)
        run.observe(ask, current)
        record(
            "staged_tail",
            target=target,
            replay_after=replay_after,
            initial_wal_ids=initial_wal_ids,
            wal_ids=staged,
            inventory=inventory,
            manifest=refs["head"],
            manifest_epoch_before=baseline["epoch"],
            protected=refs["protected"],
            expected=current,
        )
    staged_after = run.bucket.inventory()
    equal(verified_wal_ids(run, replay_after, staged_after), staged)

    if run.case == "tail66gap":
        first = interrupt_at(run, "resume", "owner-durable", baseline["epoch"], protected)
        first_ids = verified_wal_ids(run, replay_after, first)
        equal(first_ids, list(range(replay_after + 1, replay_after + target + 3)))
        assert_fence_owner(run, first, first_ids)
        gap = manifest_only_open_gap(run, baseline["epoch"] + 1, protected, inspect=False)
        gap_ids = verified_wal_ids(run, replay_after, gap)
        equal(gap_ids, first_ids)
        record(
            "writable_suffix_interruption_boundary",
            files=len(gap_ids),
            manifest_epoch_before=baseline["epoch"] + 1,
            manifest_epoch_after=baseline["epoch"] + 2,
            inventory=gap,
        )
        interrupted = None
        for attempt in range(2):
            interrupted, _ = drain_process(
                run,
                "drain-owner-before-flush",
                len(gap_ids),
                protected,
                expected_manifest_epoch=baseline["epoch"] + 2 + attempt,
                expected_verified_epoch=baseline["epoch"] + 1,
                expected_continuation="Normal",
                expected_replay_after=replay_after,
                expected_refs=refs,
                expected_ready_tail=1821,
            )
            equal(verified_wal_ids(run, replay_after, interrupted), gap_ids)
            record("interrupted_normal_suffix_drain", attempt=attempt + 1, inventory=interrupted)
        drained, low_result = drain_process(
            run,
            expected_files=len(gap_ids),
            protected=protected,
            expected_manifest_epoch=baseline["epoch"] + 4,
            expected_verified_epoch=baseline["epoch"] + 1,
            expected_continuation="Normal",
            expected_replay_after=replay_after,
            expected_refs=refs,
            expected_ready_tail=1821,
        )
        require(drained != interrupted, "successful high-suffix drain made no durable mutation")
        require(
            low_result["continuation"] == "Low"
            and low_result["ready_tail"] == 709
            and low_result["epoch"] == baseline["epoch"] + 5,
            "Normal/66 drain did not preserve Low/709 continuation",
        )
        require_physical_reserve(run, "Normal_66_after_three_gap_drain", 576, 34 << 20)
        recovered = continue_after_physical_boundary(
            run,
            current,
            inspect_after=False,
            dml="UPDATE orders SET amount=7 WHERE order_id=102;",
            keys=[("O", 102)],
            expected_refs=refs,
        )
        epoch = run.inspect(recovered)
        require(epoch == low_result["epoch"] + 2, "recovered source epoch did not advance cleanly")
        return

    fresh_fence_only = run.case.startswith("tail67freshfence")
    fence_only = fresh_fence_only or run.case.startswith("tail67fence")
    if fresh_fence_only:
        second = interrupt_at(run, "resume", "owner-before-write", baseline["epoch"], protected)
        second_ids = verified_wal_ids(run, replay_after, second)
        equal(second_ids, list(range(replay_after + 1, replay_after + target + 2)))
        assert_fence_only(run, second, second_ids)
        equal(len(second_ids), target + 1)
        owner_epoch = baseline["epoch"]
        owner_tail = 1080
        second_manifest_epoch = baseline["epoch"] + 1
        interruption = "fresh-owner-fence-only"
    else:
        first = interrupt_at(run, "resume", "owner-durable", baseline["epoch"], protected)
        first_ids = verified_wal_ids(run, replay_after, first)
        equal(first_ids, list(range(replay_after + 1, replay_after + target + 3)))
        assert_fence_owner(run, first, first_ids)
        if run.case in ("tail65", "tail66"):
            equal(len(first_ids), target + 2)
            record("writable_suffix_boundary", files=len(first_ids), inventory=first)
            continue_after_physical_boundary(run, current)
            return

        second = interrupt_at(
            run,
            "resume",
            "owner-before-write" if fence_only else "owner-durable",
            baseline["epoch"] + 1,
            protected,
        )
        second_ids = verified_wal_ids(run, replay_after, second)
        extra_files = 3 if fence_only else 4
        equal(second_ids, list(range(replay_after + 1, replay_after + target + extra_files + 1)))
        if fence_only:
            assert_fence_only(run, second, second_ids)
        else:
            assert_fence_owner(run, second, second_ids)
        equal(len(second_ids), target + extra_files)
        owner_epoch = baseline["epoch"] + (1 if fence_only else 2)
        owner_tail = 1821 if fence_only else 1637
        second_manifest_epoch = baseline["epoch"] + 2
        interruption = "fence-only" if fence_only else "owner-durable"
    record(
        "second_interruption_boundary",
        target=target,
        wal_ids=second_ids,
        prior_owner_epoch=owner_epoch,
        prior_owner_tail=owner_tail,
        manifest_epoch=second_manifest_epoch,
        interruption=interruption,
    )
    verified_epoch = owner_epoch + (1 if fence_only else 0)

    interrupted = None
    for attempt in range(2):
        interrupted, _ = drain_process(
            run,
            "drain-owner-before-flush",
            len(second_ids),
            protected,
            expected_manifest_epoch=second_manifest_epoch + attempt,
            expected_verified_epoch=verified_epoch,
            expected_continuation="Normal",
            expected_replay_after=replay_after,
            expected_refs=refs,
            expected_ready_tail=owner_tail,
        )
        equal(verified_wal_ids(run, replay_after, interrupted), second_ids)
        record("interrupted_drain", attempt=attempt + 1, files=len(second_ids), inventory=interrupted)
    drained, high_result = drain_process(
        run,
        expected_files=len(second_ids),
        protected=protected,
        expected_manifest_epoch=second_manifest_epoch + 2,
        expected_verified_epoch=verified_epoch,
        expected_continuation="Normal",
        expected_replay_after=replay_after,
        expected_refs=refs,
        expected_ready_tail=owner_tail,
    )
    require(drained != interrupted, "successful drain made no durable mutation")
    if fresh_fence_only:
        require(
            high_result["continuation"] == "Low" and high_result["ready_tail"] == 709,
            "fresh-fence Normal/65 drain did not land at Low/709",
        )
        recovered = continue_after_physical_boundary(
            run,
            current,
            inspect_after=False,
            dml="UPDATE orders SET amount=7 WHERE order_id=102;",
            keys=[("O", 102)],
            expected_refs=refs,
        )
        run.inspect(recovered)
        return
    if run.case in (
        "tail67",
        "tail67fence",
        "tail67fence-two",
        "tail68",
        "tail68pressure",
        "tail67-two",
        "tail68-two",
    ):
        finish_high_continuation(run, current, high_result, refs, pressure_cutoff)
        return
    with run.process("resume") as (ask, _):
        equal(ask(), {"ready": current["cut"]})
        assert_protected_references(run, ask("references"))
        run.observe(ask, current)
        next_state = run.change(
            current,
            "UPDATE orders SET amount=7 WHERE order_id=102;",
            [("O", 102)],
        )
        run.observe(ask, next_state)
    require(time.monotonic() - run.started < 180, "fixture execution budget")


def assert_fence_only(run, inventory, ids):
    require(bool(ids), "expected an unopened writer fence")
    key = f"ms110-v3/{run.bucket.name}/wal/{ids[-1]:020}.sst"
    equal(inventory[key], 0)


def finish_high_continuation(run, current, high_result, refs, pressure_cutoff):
    replay_after = high_result["replay_after"]
    protected = reference_keys(run, refs)
    require(high_result["continuation"] == "High", "high drain did not retain continuation")
    require(high_result["ready_tail"] == 1451, "high drain did not persist the low-maintenance runway")
    if pressure_cutoff is None:
        before = run.bucket.inventory()
        prior = run.bucket.stats()
        run.reject("verified WAL or writer epoch requires exclusive native drain", mode="resume")
        run.drain()
        refused = run.bucket.inventory()
        equal(refused, before)
        delta = overlap.delta(prior["operations"], run.bucket.stats()["operations"])
        require(
            all(delta.get(kind, {}).get("requests", 0) == 0 for kind in ("PUT", "DELETE", "MULTI_DELETE")),
            "High continuation refusal mutated storage",
        )
        require(verified_wal_ids(run, replay_after, refused) == [], "High continuation changed WAL coverage")
        require(protected <= set(refused), "High continuation refusal lost protected objects")
        record("high_continuation_requires_maintenance", previous_drain=high_result, inventory=refused, requests=delta)
    if pressure_cutoff is not None:
        settled = failed_delete_reclamation(
            run,
            pressure_cutoff,
            "post_high_before_low_maintenance",
            required_before=protected,
            refs=refs,
            inject_failure=True,
            mode="drain",
            target_objects=575,
            target_bytes=27 << 20,
        )
        # Re-anchor protected set to objects still retained after eligible GC.
        protected = tuple(key for key in protected if key in settled)
        require(protected, "no protected keys survived eligible GC")
    interrupted = None
    for attempt in range(2):
        interrupted, _ = drain_process(
            run,
            "drain-owner-before-flush",
            0,
            protected,
            expected_manifest_epoch=high_result["epoch"] + attempt,
            expected_verified_epoch=high_result["epoch"],
            expected_continuation="High",
            expected_replay_after=replay_after,
            expected_refs=refs,
            expected_ready_tail=1451,
        )
        equal(verified_wal_ids(run, replay_after, interrupted), [])
        record("interrupted_low_gap_drain", attempt=attempt + 1, files=0, inventory=interrupted)
    low_inventory, low_result = drain_process(
        run,
        expected_files=0,
        protected=protected,
        expected_manifest_epoch=high_result["epoch"] + 2,
        expected_verified_epoch=high_result["epoch"],
        expected_continuation="High",
        expected_replay_after=replay_after,
        expected_refs=refs,
        expected_ready_tail=1451,
    )
    require(low_inventory != interrupted, "successful low-gap drain made no durable mutation")
    require(
        low_result["continuation"] == "Low"
        and low_result["ready_tail"] == 1264
        and low_result["epoch"] == high_result["epoch"] + 3
        and low_result["replay_after"] == replay_after,
        "low-gap drain did not commit the exact durable boundary",
    )
    equal(verified_wal_ids(run, low_result["replay_after"], low_inventory), [])
    if pressure_cutoff is not None:
        failed_delete_reclamation(
            run,
            pressure_cutoff,
            "post_low_before_ready",
            required_before=protected,
            refs=refs,
            mode="resume",
            target_objects=700,
            target_bytes=40 << 20,
        )
    require_physical_reserve(run, "first_low_stock_open", 576, 34 << 20)
    first = continue_after_physical_boundary(
        run,
        current,
        inspect_after=False,
        expected_refs=refs,
        expected_ready_tail_before=1264,
        expected_ready_tail_after=1080,
        stage="Low_1264_to_1080",
    )
    require_physical_reserve(run, "second_low_stock_open", 576, 34 << 20)
    second, low_refs = continue_after_physical_boundary(
        run,
        first,
        inspect_after=False,
        dml="UPDATE orders SET amount=9 WHERE order_id=103;",
        keys=[("O", 103)],
        expected_refs=refs,
        expected_ready_tail_before=1080,
        expected_ready_tail_after=896,
        stage="Low_1080_to_896",
        return_refs=True,
    )
    require_physical_reserve(
        run,
        "Low_896_sentinel",
        318,
        17 * (1 << 20) + (1 << 19),
    )
    if pressure_cutoff is None:
        before = run.bucket.inventory()
        prior = run.bucket.stats()
        run.reject("verified WAL or writer epoch requires exclusive native drain", mode="resume")
        run.drain()
        refused = run.bucket.inventory()
        equal(refused, before)
        delta = overlap.delta(prior["operations"], run.bucket.stats()["operations"])
        require(
            all(delta.get(kind, {}).get("requests", 0) == 0 for kind in ("PUT", "DELETE", "MULTI_DELETE")),
            "Low sentinel refusal mutated storage",
        )
        record("low_sentinel_requires_drain", inventory=refused, requests=delta)
    low_protected = reference_keys(run, low_refs)
    interrupted = None
    for attempt in range(2):
        interrupted, _ = drain_process(
            run,
            "drain-owner-before-flush",
            0,
            low_protected,
            expected_continuation="Low",
            expected_replay_after=None,
            expected_refs=low_refs if pressure_cutoff is None else None,
            allow_prior_expiring=True,
        )
        record("interrupted_low_sentinel_drain", attempt=attempt + 1, inventory=interrupted)
    low_inventory, low_result = drain_process(
        run,
        expected_files=0,
        protected=low_protected,
        expected_continuation="Low",
        expected_replay_after=None,
        expected_refs=low_refs if pressure_cutoff is None else None,
        allow_prior_expiring=True,
    )
    require(low_result["continuation"] == "Low" and low_result["ready_tail"] == 709,
            "Low sentinel drain did not preserve the final ready tail")
    require(low_inventory != interrupted, "successful Low sentinel drain made no durable mutation")
    require_physical_reserve(run, "post_Low_709_reopen", 576, 34 << 20)
    if pressure_cutoff is None:
        run.inspect(second)
    continue_after_physical_boundary(
        run,
        second,
        inspect_after=False,
        dml="UPDATE orders SET amount=8 WHERE order_id=102;",
        keys=[("O", 102)],
    )
    require(time.monotonic() - run.started < 180, "fixture execution budget")


def low577_recovery(run, source_revision, source_tree_sha256, binary_sha256, pg_settings_sha256):
    record_fixture_pin(
        run,
        run.case,
        source_revision,
        source_tree_sha256,
        binary_sha256,
        pg_settings_sha256,
    )
    with initialized_process(run, healthy=True, fault="hold-checkpoints", kill=True) as (
        current,
        ask,
    ):
        baseline = ask("stats")
        replay_after = baseline["replay_after"]
        for index in range(63):
            current = run.change(
                current,
                f"UPDATE orders SET amount={20 + index % 50} WHERE order_id=102;",
                [("O", 102)],
            )
            run.feedback(current["cut"])
            run.check_budget()
        refs = ask("references")
        equal(
            refs["recovery"],
            {"continuation": "Normal", "ready_tail": 1080},
        )
        protected = reference_keys(run, refs)
        inventory = run.bucket.inventory()
        staged = verified_wal_ids(run, replay_after, inventory)
        equal(staged, list(range(replay_after + 1, replay_after + 65)))
        run.observe(ask, current)
        record(
            "low577_staged_suffix",
            replay_after=replay_after,
            wal_ids=staged,
            manifest_epoch=baseline["epoch"],
            inventory=inventory,
            references=refs,
        )
    staged_after = run.bucket.inventory()
    equal(verified_wal_ids(run, replay_after, staged_after), staged)
    low_inventory, low_result = drain_process(
        run,
        expected_files=64,
        protected=protected,
        expected_manifest_epoch=baseline["epoch"],
        expected_verified_epoch=baseline["epoch"],
        expected_continuation="Normal",
        expected_replay_after=replay_after,
        expected_refs=refs,
        expected_ready_tail=1080,
    )
    require(
        low_result["continuation"] == "Low"
        and low_result["ready_tail"] == 709
        and low_result["epoch"] == baseline["epoch"] + 1,
        "clean 64-file drain did not persist the Low/709 owner",
    )
    equal(verified_wal_ids(run, low_result["replay_after"], low_inventory), [])

    manifest_prefix = f"ms110-v3/{run.bucket.name}/manifest/"
    manifest_ids = [
        int(Path(key).stem) for key in low_inventory if key.startswith(manifest_prefix)
    ]
    require(manifest_ids, "Low/709 manifest inventory is empty")
    prior_inventory = low_inventory
    prior_manifest = max(manifest_ids)
    for attempt in range(2):
        interrupted = manifest_only_open_gap(
            run,
            low_result["epoch"] + attempt,
            protected,
            inspect=False,
        )
        equal(verified_wal_ids(run, low_result["replay_after"], interrupted), [])
        manifest_ids = [
            int(Path(key).stem) for key in interrupted if key.startswith(manifest_prefix)
        ]
        current_manifest = max(manifest_ids)
        equal(current_manifest, prior_manifest + 1)
        new_objects = {key: size for key, size in interrupted.items() if key not in prior_inventory}
        require(len(new_objects) == 1, "manifest-only retry did not create exactly one object")
        require(
            set(new_objects) == {f"{manifest_prefix}{current_manifest:020}.manifest"},
            "manifest-only retry created an unaccounted object class",
        )
        record(
            "low577_manifest_only_interruption",
            attempt=attempt + 1,
            manifest_id_before=prior_manifest,
            manifest_id_after=current_manifest,
            new_objects=new_objects,
            inventory=interrupted,
        )
        prior_inventory = interrupted
        prior_manifest = current_manifest

    tails = (709, 392, 328, 264, 200, 136, 72, 392)
    for attempt, (ready_tail, next_tail) in enumerate(zip(tails, tails[1:]), 1):
        require_physical_reserve(
            run,
            f"Low_ready_tail_{ready_tail}_before_open_{attempt}",
            576,
            34 << 20,
        )
        next_state = continue_after_physical_boundary(
            run,
            current,
            inspect_after=False,
            dml=f"UPDATE orders SET amount={20 + attempt} WHERE order_id=102;",
            keys=[("O", 102)],
            expected_refs=refs,
            expected_ready_tail_before=ready_tail,
            expected_ready_tail_after=next_tail,
            stage=f"low_ready_tail_{ready_tail}_open_{attempt}",
        )
        record(
            "low_persisted_tail_successful_reopen",
            attempt=attempt,
            persisted_tail_before_open=ready_tail,
            persisted_tail_after_open=next_tail,
            cut=next_state["cut"],
            inventory=run.bucket.inventory(),
        )
        current = next_state
    epoch = run.inspect(current)
    equal(epoch, low_result["epoch"] + 2 + (len(tails) - 1) + 1)
    require(time.monotonic() - run.started < 180, "fixture execution budget")


def reference_keys(run, refs):
    namespace = native_namespace(run)
    marker = "direct-" if run.case == "ms140" and getattr(run, "ms140_direct", False) else ""
    prefix = f"{namespace}/{marker}{run.bucket.name}/"
    required = set()
    for manifest in [refs["head"], *refs["protected"]]:
        require(not manifest["segments"] and not manifest["external_dbs"], "unexpected reference")
        required.add(prefix + f"manifest/{manifest['id']:020}.manifest")
        views = manifest["l0"] + [view for run_ in manifest["compacted"] for view in run_["sst_views"]]
        required.update(prefix + "compacted/" + view["sst"]["id"] + ".sst" for view in views)
    return required


def failed_delete_reclamation(
    run,
    cutoff_ms,
    boundary,
    required_before=(),
    inject_failure=False,
    refs=None,
    mode="drain",
    target_objects=575,
    target_bytes=None,
):
    started = time.monotonic()
    before = run.bucket.inventory()
    require(set(required_before) <= set(before), "required refs missing before cleanup")
    prefix = f"ms110-v3/{run.bucket.name}/manifest/"
    before_manifest_id = max(int(Path(key).stem) for key in before if key.startswith(prefix))
    expiring_checkpoint = refs is not None and any(
        checkpoint["expire_time"] is not None for checkpoint in refs["head"]["checkpoints"]
    )
    if expiring_checkpoint:
        record("finite_checkpoint_observed_before_cleanup", boundary=boundary)
    eligible, newer = seed_inventory(
        run,
        target_objects,
        sum(before.values()) if target_bytes is None else target_bytes,
        cutoff_ms,
    )
    seeded = run.bucket.inventory()
    require(len(seeded) == target_objects and newer in seeded, "recovery debt fixture missed boundary")
    time.sleep(1.1)
    if inject_failure:
        failures = run.bucket.stats()["failed_deletes"]
        run.bucket.arm("deletes")
        first = time.monotonic()
        run.reject("after offline collection", mode=mode)
        run.bucket.release()
        run.bucket.drain()
        failed = run.bucket.stats()["failed_deletes"] - failures
        require(failed > 0, "failed deletion was not observed")
        after_failure = assert_failed_delete_inventory(run, seeded, eligible, newer)
        record(
            "failed_delete_reserve",
            boundary=boundary,
            attempts=failed,
            seeded=seeded,
            after_failure=after_failure,
            seconds=time.monotonic() - first,
        )
        run.expected_failed_deletes = run.bucket.stats()["failed_deletes"]
        retry_start = time.monotonic()
        run.reject("after offline collection", mode=mode)
        run.bucket.drain()
    else:
        retry_start = time.monotonic()
        run.reject("after offline collection", mode=mode)
        run.bucket.drain()
    settled = run.bucket.inventory()
    settled_manifest_id = max(int(Path(key).stem) for key in settled if key.startswith(prefix))
    if expiring_checkpoint:
        require(settled_manifest_id > before_manifest_id, "expired checkpoints were not durably pruned")
    require(not set(eligible) & set(settled), "eligible recovery debt remains")
    require(newer in settled, "newer noneligible SST was reclaimed")
    record(
        "eligible_recovery_debt_reclaimed",
        boundary=boundary,
        mode=mode,
        eligible=eligible,
        newer=newer,
        seeded=seeded,
        settled=settled,
        manifest_ids=[before_manifest_id, settled_manifest_id],
        expired_checkpoint_pruned=expiring_checkpoint,
        reclaimed_objects=len(set(eligible) - set(settled)),
        settled_bytes=sum(settled.values()),
        seconds=time.monotonic() - retry_start,
        total_seconds=time.monotonic() - started,
    )
    return settled


def check_id_highwater_sample(refs):
    highwaters = refs.get("highwaters")
    fields = {
        "manifest_revision",
        "compactions_revision",
        "writer_epoch",
        "compactor_epoch",
        "sequence_row",
        "wal_id",
        "sorted_run_id",
    }
    require(type(highwaters) is dict and set(highwaters) == fields, "missing ID highwaters")
    require(
        all(type(value) is int and value >= 0 for value in highwaters.values()),
        "invalid ID highwater",
    )
    head = refs["head"]
    sample = refs.get("inventory")
    sample_fields = {
        "manifest_revision",
        "compactions_revision",
        "last_wal_id",
        "verified_suffix_files",
    }
    require(
        type(sample) is dict and set(sample) == sample_fields,
        "missing reference inventory sample",
    )
    require(
        all(type(value) is int and value >= 0 for value in sample.values()),
        "invalid reference inventory sample",
    )
    require(sample["verified_suffix_files"] <= 64, "invalid verified suffix count")
    equal(highwaters["manifest_revision"], head["id"])
    equal(highwaters["manifest_revision"], sample["manifest_revision"])
    equal(highwaters["writer_epoch"], head["writer_epoch"])
    equal(
        highwaters["compactor_epoch"],
        max(head["compactor_epoch"], refs["gc"]["compactions_compactor_epoch"]),
    )
    # Sequence is reported by the same verified WAL replay used by admission;
    # this diagnostic does not independently decode SlateDB WAL payloads.
    require(highwaters["sequence_row"] >= head["last_l0_seq"], "sequence highwater")
    equal(highwaters["compactions_revision"], refs["gc"]["compactions_revision"])
    equal(highwaters["compactions_revision"], sample["compactions_revision"])
    equal(
        highwaters["wal_id"],
        max(
            head["replay_after_wal_id"] + sample["verified_suffix_files"],
            sample["last_wal_id"],
        ),
    )
    run_ids = [run["id"] for run in head["compacted"]]
    run_ids.extend(
        job["destination"] for job in refs["gc"]["compactions"] if job["destination"] is not None
    )
    equal(highwaters["sorted_run_id"], max(run_ids, default=0))
    return highwaters


def assert_protected_references(run, refs):
    inventory = run.bucket.inventory()
    highwaters = check_id_highwater_sample(refs)
    required = reference_keys(run, refs)
    manifest_sizes = {
        key: size
        for key, size in inventory.items()
        if key.startswith(f"ms110-v3/{run.bucket.name}/manifest/")
    }
    require(all(size <= MAX_MANIFEST_BYTES for size in manifest_sizes.values()), "manifest byte cap")
    require(required <= set(inventory), "lost protected object")
    record(
        "protected_reference_evidence",
        highwaters=highwaters,
        references=refs,
        required=sorted(required),
        manifest_sizes=manifest_sizes,
        inventory=inventory,
    )


def gc_boundary(run, current, ask=None):
    deadline = time.monotonic() + 10

    def find_cutoff(ask, check_ready):
        nonlocal current
        if check_ready:
            equal(ask(), {"ready": current["cut"]})
        for attempt in range(40):
            run.check_budget(20)
            ask("maintain")
            refs = ask("references")
            gc = refs["gc"]
            cutoff_ms = gc_cutoff_ms(gc, int(time.time() * 1000))
            if run.case == "lifecycle":
                record("gc_sample", attempt=attempt, cut=current["cut"], gc=gc,
                       remaining_seconds=deadline-time.monotonic())
                require(time.monotonic() <= deadline, "late compaction sample")
            if cutoff_ms is not None:
                record(
                    "gc_cutoff_evidence",
                    gc=gc,
                    cutoff_ms=cutoff_ms,
                    current_cut=current["cut"],
                    references=sorted(reference_keys(run, refs)),
                    reference_scope="cutoff sample only; post-cleanup references are checked separately",
                )
                return current, cutoff_ms
            # The online seed and active view already fill two of four
            # L0 slots. Supply the same two updates before polling the job.
            schedule = {0: 38, 1: 46} if run.case == "lifecycle" else {7: 38, 15: 46, 23: 54}
            if attempt in schedule:
                current = run.change(
                    current,
                    f"UPDATE orders SET amount={schedule[attempt]} WHERE order_id=102;",
                    [("O", 102)],
                )
                run.observe(ask, current)
            if time.monotonic() + 0.25 > deadline:
                break
            time.sleep(0.25)
        raise AssertionError("no completed compaction cutoff within 10 seconds")

    if ask is not None:
        return find_cutoff(ask, False)
    with run.process("resume") as (worker, _):
        return find_cutoff(worker, True)


def seed_inventory(run, objects, byte_count, cutoff_ms, eligible_objects=None, eligible_bytes=0):
    run.check_budget(10)
    require(0 <= objects <= 700 and 0 <= byte_count <= 40 << 20, "physical fixture target")
    before = run.bucket.inventory()
    require(len(before) <= objects, "physical fixture object target below baseline")
    current_bytes = sum(before.values())
    require(current_bytes <= byte_count, "physical fixture byte target below baseline")
    additions = objects - len(before)
    remaining = byte_count - current_bytes
    require(additions >= 2 and cutoff_ms > 0, "insufficient SST fixture space")
    explicit_eligibility = eligible_objects is not None
    if eligible_objects is None:
        eligible_objects = additions - 1
    require(0 <= eligible_objects < additions, "invalid eligible fixture count")
    require(0 <= eligible_bytes <= remaining, "invalid eligible fixture bytes")
    if explicit_eligibility:
        newer_count = additions - eligible_objects
        require(eligible_bytes <= eligible_objects * (2 << 20), "eligible fixture payload capacity")
        require(remaining - eligible_bytes <= newer_count * (2 << 20), "newer fixture payload capacity")
    else:
        require(remaining <= additions * (2 << 20), "physical fixture object payload capacity")
    namespace = native_namespace(run)
    prefix = f"{namespace}/{run.bucket.name}/compacted/"
    ids = {Path(key).stem for key in before if key.startswith(prefix)}
    eligible, newer = [], None
    future_ms = max(cutoff_ms + 60_000, int(time.time() * 1000) + 3_600_000)
    require(future_ms < 1 << 48, "future fixture ULID timestamp overflow")
    eligible_left = eligible_bytes
    newer_left = remaining - eligible_bytes
    for index in range(additions):
        run.check_budget(10)
        is_eligible = index < eligible_objects
        value = None if is_eligible else (future_ms << 80) | (uuid4().int & ((1 << 80) - 1))
        object_id = fixture_ulid(value)
        require(object_id not in ids, "fixture ULID collision")
        require(len(object_id) == 26 and object_id[0] <= "7", "noncanonical fixture ULID")
        require(ulid_timestamp_ms(object_id) > cutoff_ms if value is not None else ulid_timestamp_ms(object_id) < cutoff_ms,
                "fixture SST timestamp misses GC cutoff")
        ids.add(object_id)
        key = prefix + object_id + ".sst"
        if explicit_eligibility:
            if is_eligible:
                size = min(2 << 20, eligible_left)
                eligible_left -= size
            else:
                size = min(2 << 20, newer_left)
                newer_left -= size
        else:
            size = min(2 << 20, remaining)
        status, _, _, _ = silo_request(
            "PUT",
            f"/{run.bucket.name}/{key}",
            value=b"\0" * size,
            base=f"http://127.0.0.1:{run.bucket.port}",
        )
        equal(status, 200)
        run.check_budget()
        remaining -= size
        if is_eligible:
            eligible.append(key)
        elif index == additions - 1:
            newer = key
    equal(remaining, 0)
    if explicit_eligibility:
        equal(eligible_left, 0)
        equal(newer_left, 0)
    after = run.bucket.inventory()
    require(len(after) == objects and sum(after.values()) == byte_count, "physical fixture boundary")
    record(
        "physical_inventory_seed",
        inventory=after,
        objects=len(after),
        bytes=sum(after.values()),
        cutoff_ms=cutoff_ms,
        eligible=eligible,
        newer=newer,
    )
    run.check_budget()
    return eligible, newer


def assert_writable_checkpoints(expected_refs, references):
    prior = expected_checkpoint_state(expected_refs)
    actual = expected_checkpoint_state(references)
    now_ms = int(time.time() * 1000)
    for identity, expiry in prior.items():
        if expiry is None or expiry > now_ms:
            require(identity in actual, "still-live checkpoint reference was removed")
            equal(actual[identity], expiry)
    for identity, expiry in actual.items():
        if identity not in prior:
            # A writable owner's compactor may create a short-lived expiring checkpoint.
            require(
                expiry is not None,
                "unexpected non-expiring checkpoint reference appeared during writable reopen",
            )


def wait_for_recovery_idle(bucket):
    # Allow one compactor poll after the observed update before normal quit.
    # The independent post-exit drain still rejects every incomplete response.
    deadline = time.monotonic() + 1
    time.sleep(0.25)
    prior = None
    stable = 0
    while time.monotonic() < deadline:
        stats = bucket.stats()
        require(not stats["transport_failure_total"], "transport failure before recovery quit")
        if stats["operations_inflight"] or stats["wire_handler_iterations"]:
            prior = None
        else:
            requests = stats["requests"]
            stable = stable + 1 if requests == prior else 1
            if stable == 3:
                record("recovery_idle", requests=requests)
                return
            prior = requests
        time.sleep(0.02)
    raise AssertionError("recovery quit did not reach idle proxy")


def continue_after_physical_boundary(
    run,
    current,
    inspect_after=True,
    dml="UPDATE orders SET amount=7 WHERE order_id=102;",
    keys=None,
    expected_refs=None,
    expected_ready_tail_before=None,
    expected_ready_tail_after=None,
    stage=None,
    return_refs=False,
    drain_before_inspect=False,
):
    updated_references = None
    with run.process("resume") as (ask, _):
        equal(ask(), {"ready": current["cut"]})
        references = ask("references")
        assert_protected_references(run, references)
        if expected_ready_tail_after is not None:
            equal(
                references["recovery"],
                {"continuation": "Low", "ready_tail": expected_ready_tail_after},
            )
        if stage is not None:
            record(
                "reopen_ready_observation",
                stage=stage,
                stats=ask("stats"),
                references=references,
                inventory=run.bucket.inventory(),
            )
        if expected_refs is not None:
            assert_writable_checkpoints(expected_refs, references)
        run.observe(ask, current)
        next_state = run.change(current, dml, keys or [("O", 102)])
        run.observe(ask, next_state)
        if stage is not None:
            updated_references = ask("references")
            assert_protected_references(run, updated_references)
            if expected_ready_tail_after is not None:
                equal(
                    updated_references["recovery"],
                    {"continuation": "Low", "ready_tail": expected_ready_tail_after},
                )
            record(
                "reopen_update_observation",
                stage=stage,
                stats=ask("stats"),
                references=updated_references,
                inventory=run.bucket.inventory(),
            )
            if expected_refs is not None:
                assert_writable_checkpoints(expected_refs, updated_references)
        if run.case in RECOVERY:
            wait_for_recovery_idle(run.bucket)
    stats = run.bucket.stats()
    record(
        "continuation_update_storage",
        cut=next_state["cut"],
        inventory=run.bucket.inventory(),
        operations=stats["operations"],
        peak=[stats["peak_count"], stats["peak_bytes"]],
        live=[stats["live_count"], stats["live_bytes"]],
        failed_deletes=stats["failed_deletes"],
    )
    if inspect_after:
        if drain_before_inspect:
            run.reject("verified WAL or writer epoch requires exclusive native drain", mode="inspect-stale")
            drain_process(run, expected_files=0)
        run.inspect(next_state)
    if return_refs:
        return next_state, updated_references
    return next_state


def require_physical_reserve(run, stage, objects, byte_count):
    inventory = run.bucket.inventory()
    observed = (len(inventory), sum(inventory.values()))
    projected = (observed[0] + objects, observed[1] + byte_count)
    require(projected[0] < 768 and projected[1] < 48 << 20, f"{stage} physical reserve")
    record(
        "physical_reserve_before_recovery",
        stage=stage,
        inventory=inventory,
        observed=list(observed),
        reserve=[objects, byte_count],
        projected=list(projected),
    )


def initial_admission(run):
    initial = setup(run, healthy=True)
    pending = run.change(
        initial,
        "UPDATE orders SET amount=31 WHERE order_id=102;",
        [("O", 102)],
    )
    prior_feedback = run.slot_status()["confirmed"]
    equal(prior_feedback, initial["cut"])
    require(pending["cut"] > prior_feedback, "admission fixture has no pending WAL")
    with run.worker("resume", fault="initial-admission") as child:
        output, diagnostics = child.communicate("", timeout=20)
        equal(child.returncode, 1)
        equal(output, "")
        require("initial WAL admission" in diagnostics, "admission refusal was not reported")
    run.drain()
    equal(run.slot_status()["confirmed"], prior_feedback)
    run.reject("verified WAL or writer epoch requires exclusive native drain", mode="inspect-stale")
    drain_process(run, expected_files=0)
    run.inspect(initial)
    with run.process("resume") as (ask, _):
        equal(ask(), {"ready": initial["cut"]})
        run.observe(ask, pending)
        next_state = run.change(
            pending,
            "UPDATE orders SET amount=7 WHERE order_id=102;",
            [("O", 102)],
        )
        run.observe(ask, next_state)
    run.inspect(next_state)


def assert_failed_delete_inventory(run, before, eligible, newer):
    after = run.bucket.inventory()
    require(set(eligible) <= set(after), "failed delete removed eligible SST")
    require(newer in after, "failed delete removed newer SST")
    changed = {
        key
        for key in set(before) | set(after)
        if before.get(key) != after.get(key)
    }
    non_meta = {
        key
        for key in changed
        if "/manifest/" not in key and "/gc/" not in key
    }
    require(not non_meta, f"failed delete changed non-metadata objects: {sorted(non_meta)}")
    return after


def physical_boundary(run, name, source_revision, source_tree_sha256, binary_sha256, pg_settings_sha256):
    record_fixture_pin(
        run, name, source_revision, source_tree_sha256, binary_sha256, pg_settings_sha256
    )
    with initialized_process(run, healthy=True) as (initial, ask):
        current, cutoff_ms = gc_boundary(run, initial, ask)
    baseline = run.bucket.inventory()
    if name in ("objects191_exact", "objects192_exact"):
        target = 191 if name == "objects191_exact" else 192
        eligible, newer = seed_inventory(
            run,
            target,
            sum(baseline.values()),
            cutoff_ms,
            eligible_objects=0 if target == 191 else 1,
        )
        seeded = run.bucket.inventory()
        require(len(seeded) == target, "object reserve fixture missed exact inventory")
        if target == 191:
            require(not eligible and newer in seeded, "191-object fixture is not protected")
            record("object_admission_boundary", objects=target, inventory=seeded, admitted=True)
            continue_after_physical_boundary(run, current, inspect_after=False)
            drain_process(run, expected_files=0)
            run.reject("recovery reserve after offline collection", mode="inspect-stale")
            return

        require(len(eligible) == 1, "192-object fixture must have one collectible SST")
        failures = run.bucket.stats()["failed_deletes"]
        time.sleep(1.1)
        run.bucket.arm("deletes")
        run.reject("after offline collection")
        run.bucket.release()
        run.bucket.drain()
        assert_failed_delete_inventory(run, seeded, eligible, newer)
        require(run.bucket.stats()["failed_deletes"] > failures, "boundary deletion fault was missed")
        record(
            "failed_delete_reserve",
            boundary="objects192",
            attempts=run.bucket.stats()["failed_deletes"] - failures,
            inventory=seeded,
        )
        run.expected_failed_deletes = run.bucket.stats()["failed_deletes"]
        run.reject("after offline collection")
        collected = run.bucket.inventory()
        require(eligible[0] not in collected and newer in collected, "wrong boundary object was deleted")
        non_meta_before = {k for k in seeded if "/manifest/" not in k and "/gc/" not in k}
        non_meta_after = {k for k in collected if "/manifest/" not in k and "/gc/" not in k}
        require(len(non_meta_after) <= len(non_meta_before) - 1, "successful deletion did not release at least one SST credit")
        record("object_admission_boundary_reclaimed", inventory=collected)
        continue_after_physical_boundary(run, current, inspect_after=False)
        drain_process(run, expected_files=0)
        run.reject("recovery reserve after offline collection", mode="inspect-stale")
        return
    if name in ("bytes14m_minus1", "bytes14m_exact"):
        target_bytes = (14 << 20) - (1 if name == "bytes14m_minus1" else 0)
        require(sum(baseline.values()) < target_bytes, "byte reserve fixture baseline too large")
        eligible, newer = seed_inventory(
            run,
            max(64, len(baseline)),
            target_bytes,
            cutoff_ms,
            eligible_objects=0 if name == "bytes14m_minus1" else 1,
            eligible_bytes=0 if name == "bytes14m_minus1" else 1,
        )
        seeded = run.bucket.inventory()
        require(sum(seeded.values()) == target_bytes, "byte reserve fixture missed exact inventory")
        if name == "bytes14m_minus1":
            require(not eligible and newer in seeded, "14 MiB-minus-one fixture is not protected")
            record("byte_admission_boundary", bytes=target_bytes, inventory=seeded, admitted=True)
            continue_after_physical_boundary(run, current, drain_before_inspect=True)
            return

        require(len(eligible) == 1, "14 MiB fixture must have one collectible byte")
        failures = run.bucket.stats()["failed_deletes"]
        time.sleep(1.1)
        run.bucket.arm("deletes")
        run.reject("after offline collection")
        run.bucket.release()
        run.bucket.drain()
        assert_failed_delete_inventory(run, seeded, eligible, newer)
        require(run.bucket.stats()["failed_deletes"] > failures, "byte-boundary deletion fault was missed")
        record(
            "failed_delete_reserve",
            boundary="bytes14m",
            attempts=run.bucket.stats()["failed_deletes"] - failures,
            inventory=seeded,
        )
        run.expected_failed_deletes = run.bucket.stats()["failed_deletes"]
        run.reject("after offline collection")
        collected = run.bucket.inventory()
        non_meta_before = sum(v for k, v in seeded.items() if "/manifest/" not in k and "/gc/" not in k)
        non_meta_after = sum(v for k, v in collected.items() if "/manifest/" not in k and "/gc/" not in k)
        require(non_meta_after <= non_meta_before - 1, "successful deletion did not release at least one byte")
        require(eligible[0] not in collected and newer in collected, "wrong boundary object was deleted")
        record("byte_admission_boundary_reclaimed", inventory=collected)
        continue_after_physical_boundary(run, current, drain_before_inspect=True)
        return
    if name == "objects255":
        seed_inventory(run, 255, sum(baseline.values()), cutoff_ms)
        before = run.bucket.inventory()
        run.reject("after offline collection")
        after = run.bucket.inventory()
        require(len(after) < len(before), "pre-admission object debt was not reclaimed")
        record("pre_admission_collection", before=before, after=after)
        continue_after_physical_boundary(run, current, drain_before_inspect=True)
        return
    if name == "objects256":
        eligible, newer = seed_inventory(run, 256, sum(baseline.values()), cutoff_ms)
        time.sleep(1.1)  # SlateDB's collector only deletes objects older than its one-second grace.
        before = run.bucket.inventory()
        failures = run.bucket.stats()["failed_deletes"]
        run.bucket.arm("deletes")
        run.reject("after offline collection")
        run.bucket.release()
        run.bucket.drain()
        failed = run.bucket.stats()["failed_deletes"] - failures
        require(failed > 0, "failed deletion was not observed")
        assert_failed_delete_inventory(run, before, eligible, newer)
        record("failed_delete_reserve", attempts=failed, inventory=before)
        run.expected_failed_deletes = run.bucket.stats()["failed_deletes"]
        run.reject("after offline collection")
        after = run.bucket.inventory()
        require(len(after) < len(before), "eligible debt was not reclaimed")
        require(not set(eligible) & set(after), "eligible fixture SSTs remain")
        require(newer in after, "newer noneligible SST was reclaimed")
        record("eligible_debt_reclaimed", eligible=eligible, newer=newer, inventory=after)
        continue_after_physical_boundary(run, current, drain_before_inspect=True)
        return
    if name in ("bytes18m_minus1", "bytes18m"):
        target = (18 << 20) - (1 if name == "bytes18m_minus1" else 0)
        eligible, newer = seed_inventory(run, max(64, len(baseline)), target, cutoff_ms)
        if name == "bytes18m_minus1":
            before = run.bucket.inventory()
            run.reject("after offline collection")
            after = run.bucket.inventory()
            require(sum(after.values()) < sum(before.values()), "pre-admission byte debt was not reclaimed")
            require(newer in after, "newer noneligible SST was reclaimed")
            record("pre_admission_collection", before=before, after=after)
            continue_after_physical_boundary(run, current, drain_before_inspect=True)
        else:
            time.sleep(1.1)
            before = run.bucket.inventory()
            run.reject("after offline collection")
            after = run.bucket.inventory()
            require(len(after) < len(before) and sum(after.values()) < 18 << 20,
                    "byte-boundary debt was not reclaimed")
            require(not set(eligible) & set(after), "eligible fixture SSTs remain")
            require(newer in after, "newer noneligible SST was reclaimed")
            record("eligible_debt_reclaimed", eligible=eligible, newer=newer, inventory=after)
            continue_after_physical_boundary(run, current, drain_before_inspect=True)
        return
    raise AssertionError("unhandled physical boundary")


def ahead(run):
    a = setup(run)
    newer = base.commit(run.sql, B.format(hidden=-2))
    run.sql("SELECT pg_replication_slot_advance('wfslot', pg_current_wal_flush_lsn())")
    advanced = run.slot_status()["confirmed"]
    require(advanced >= newer > a["cut"], "slot-ahead fault not delivered")
    run.reject("slot active, unavailable or ahead")
    run.drain()
    epoch = run.inspect(a)
    run.request = request(run.bucket.name, a, epoch)
    run.reject("replication slot loss not established", mode="resnapshot")
    run.drain()
    equal(run.sql("SELECT slot_name FROM pg_replication_slots"), "wfslot")
    equal(run.slot_status()["confirmed"], advanced)
    run.inspect(a)


DDL = {
    "renamed": "ALTER TABLE orders RENAME COLUMN amount TO cost",
    "membership": "ALTER PUBLICATION wfpub DROP TABLE orders",
    "filter": "ALTER PUBLICATION wfpub SET TABLE customers, orders WHERE (amount>0)",
    "options": "ALTER PUBLICATION wfpub SET (publish_via_partition_root=true)",
    "inheritance": "CREATE TABLE omitted() INHERITS(orders); INSERT INTO omitted VALUES(901,1,8)",
    "identity": "ALTER TABLE orders REPLICA IDENTITY DEFAULT",
    "generated": "ALTER TABLE orders ADD COLUMN projected bigint GENERATED ALWAYS AS (customer_id+1) STORED",
}

NOTE = 'ALTER TABLE orders ADD COLUMN note text COLLATE "C";'
STREAM = {
    "truncate": ("TRUNCATE orders;", "unsupported change"),
    "mutations": (
        "INSERT INTO orders SELECT n,1,1 FROM generate_series(501,533) n;",
        "transaction mutation limit",
    ),
    "bytes": (
        NOTE + "INSERT INTO orders VALUES(501,1,1,repeat('a',17000));",
        "postgres frame length",
    ),
}


def unchanged(run, a):
    equal(run.slot_status()["confirmed"], a["cut"])
    run.inspect(a)


def reject_ddl(run, name):
    a = setup(run, healthy=True)
    run.sql(DDL[name])
    run.reject("publication coverage")
    run.drain()
    unchanged(run, a)


def schema_cycle(run):
    a = setup(run, healthy=True)
    rows_a = images(run.sql)
    to_b = "UPDATE orders SET amount=13 WHERE order_id=102;"
    to_a = "UPDATE orders SET amount=21 WHERE order_id=102;"
    keys = [("O", 102)]

    # The same row changes must succeed under A across a worker restart.
    with run.process() as (ask, _):
        equal(ask(), {"ready": a["cut"]})
        moved = run.change(a, to_b, keys)
        run.observe(ask, moved)
    run.inspect(moved)
    with run.process() as (ask, _):
        equal(ask(), {"ready": moved["cut"]})
        reset = run.change(moved, to_a, keys)
        run.observe(ask, reset)
    run.inspect(reset)
    equal(images(run.sql), rows_a)

    # Record the same row updates under A -> B -> A for retained-WAL replay.
    equal(run.sql("SELECT relreplident FROM pg_class WHERE oid='public.orders'::regclass"), "f")
    run.sql("ALTER TABLE orders REPLICA IDENTITY DEFAULT;")
    equal(run.sql("SELECT relreplident FROM pg_class WHERE oid='public.orders'::regclass"), "d")
    b_start = run.sql("SELECT pg_current_wal_insert_lsn()")
    b_cut = base.commit(run.sql, to_b)
    b_xid = int(run.sql(f"""
        SELECT xid FROM pg_get_wal_records_info('{b_start}',pg_current_wal_flush_lsn())
        WHERE end_lsn-'0/0'={b_cut} AND resource_manager='Transaction' AND record_type='COMMIT'
    """))
    run.sql("ALTER TABLE orders REPLICA IDENTITY FULL;")
    equal(run.sql("SELECT relreplident FROM pg_class WHERE oid='public.orders'::regclass"), "f")
    final_a_start = run.sql("SELECT pg_current_wal_insert_lsn()")
    final_a_cut = base.commit(run.sql, to_a)
    final_a_xid = int(run.sql(f"""
        SELECT xid FROM pg_get_wal_records_info('{final_a_start}',pg_current_wal_flush_lsn())
        WHERE end_lsn-'0/0'={final_a_cut} AND resource_manager='Transaction' AND record_type='COMMIT'
    """))
    require(reset["cut"] < b_cut < final_a_cut, "schema-cycle WAL order")
    equal(images(run.sql), rows_a)
    equal(run.slot_status()["confirmed"], reset["cut"])
    require(not run.slot_status()["active"], "schema-cycle worker still active")

    frames = json.loads(
        run.sql("""
        SELECT coalesce(
            json_agg(json_build_object('lsn',lsn-'0/0','xid',xid,'data',encode(data,'hex'))
                ORDER BY lsn),
            '[]'
        )
        FROM pg_logical_slot_peek_binary_changes('wfslot',NULL,NULL,
            'proto_version','1','publication_names','wfpub')
        WHERE get_byte(data,0)=82
    """)
    )
    order_relations = []
    for message in frames:
        frame = bytes.fromhex(message["data"])
        require(frame.startswith(b"R"), "invalid retained relation frame")
        schema_end = frame.find(b"\0", 5)
        require(schema_end >= 5, "missing retained relation namespace")
        table_start = schema_end + 1
        table_end = frame.find(b"\0", table_start)
        require(table_end >= table_start, "missing retained relation name")
        if frame[5:schema_end] == b"public" and frame[table_start:table_end] == b"orders":
            identity_at = table_end + 1
            require(identity_at < len(frame), "missing retained relation identity")
            order_relations.append(
                dict(message, identity=chr(frame[identity_at]))
            )
    record(
        "retained_schema_cycle",
        durable_cut=reset["cut"],
        replica_identity_b_start=b_start,
        replica_identity_b_cut=b_cut,
        replica_identity_b_xid=b_xid,
        final_a_start=final_a_start,
        final_a_cut=final_a_cut,
        final_a_xid=final_a_xid,
        confirmed=run.slot_status()["confirmed"],
        catalog_replica_identity=run.sql(
            "SELECT relreplident FROM pg_class WHERE oid='public.orders'::regclass"
        ),
        relation_frames=frames,
        orders_relation_frames=order_relations,
    )
    require(
        any(frame["identity"] == "d" and frame["xid"] == str(b_xid) for frame in order_relations),
        "retained B relation identity frame not visible",
    )
    require(
        any(frame["identity"] == "f" and frame["xid"] == str(final_a_xid) for frame in order_relations),
        "retained final A relation identity frame not visible",
    )
    with run.process(error="relation identity") as (ask, _):
        equal(ask(), {"ready": reset["cut"]})
    unchanged(run, reset)
    print("A->B->A retained replica identity refused at the prior cut", reset["cut"], b_cut, final_a_cut)


def reject_stream(run, name):
    a = setup(run, healthy=True)
    dml, reason = STREAM[name]
    with run.process(error=reason) as (ask, _):
        equal(ask(), {"ready": a["cut"]})
        rejected = base.commit(run.sql, dml)
        record("rejected_input", reason=reason, cut=rejected)
    unchanged(run, a)


def exact_bytes(run, size):
    a = setup(run, healthy=True)
    # pgoutput v1, text 501, 1, 1.00, note. Count the messages through COMMIT,
    # excluding the CopyData and XLogData envelopes, as the transaction decoder does.
    n = size - (21 + 91 + 36 + 26)
    dml = NOTE + f"INSERT INTO orders VALUES(501,1,1,repeat('x',{n}));"
    if size == 16384:
        expected = run.change(a, dml, [("O", 501)], mapping=2)
    else:
        base.commit(run.sql, dml)
    # Observe framing independently before activation. Peeking must not acknowledge.
    equal(run.slot_status()["active"], False)
    lengths = json.loads(
        run.sql("""
        SELECT json_agg(octet_length(data) ORDER BY ordinality)
        FROM pg_logical_slot_peek_binary_changes('wfslot',NULL,NULL,
            'proto_version','1','publication_names','wfpub') WITH ORDINALITY
    """)
    )
    record("pgoutput", lengths=lengths, total=sum(lengths))
    equal(lengths, [21, 91, 36 + n, 26])
    equal(sum(lengths), size)
    equal(run.slot_status()["confirmed"], a["cut"])
    if size == 16384:
        with run.process() as (ask, _):
            equal(ask(), {"ready": a["cut"]})
            run.observe(ask, expected)
        run.inspect(expected)
    else:
        with run.process(error="transaction bytes") as (ask, _):
            equal(ask(), {"ready": a["cut"]})
        unchanged(run, a)


def additive(run):
    a = setup(run, healthy=True)
    with run.process() as (ask, _):
        equal(ask(), {"ready": a["cut"]})
        mapped = run.change(
            a,
            NOTE + "UPDATE orders SET amount=3,note='first' WHERE order_id=102;",
            [("O", 102)],
            mapping=2,
        )
        run.observe(ask, mapped)
    run.inspect(mapped)
    with run.process() as (ask, _):
        equal(ask(), {"ready": mapped["cut"]})
        next_cut = run.change(
            mapped,
            "UPDATE orders SET amount=4,note=NULL WHERE order_id=102;",
            [("O", 102)],
            mapping=2,
        )
        run.observe(ask, next_cut)
    run.inspect(next_cut)
    with run.process() as (ask, _):
        equal(ask(), {"ready": next_cut["cut"]})
        empty = run.change(
            next_cut,
            "UPDATE orders SET note='' WHERE order_id=102;",
            [("O", 102)],
            mapping=2,
        )
        run.observe(ask, empty)
    run.inspect(empty)
    prepare(
        run,
        empty,
        B.format(hidden=-2) + "UPDATE orders SET note='gap' WHERE order_id=103;",
    )
    current = replace(run, empty)
    equal(current["lineage"]["mapping"], 2)
    equal(
        [c["note"] for c in current["lineage"]["receipt"][2] if "note" in c],
        [["gap", "live"], [None, None]],
    )


def authentication(run):
    # This fresh disposable cluster has no password. Never consult a user passfile.
    a = setup(run, healthy=True)
    data = run.root / "pg"
    hba = data / "pg_hba.conf"
    saved = hba.read_text()
    env = {
        "PATH": os.environ["PATH"],
        "LC_ALL": "C",
        "TZ": "UTC",
        "PGPASSFILE": str(run.root / "absent"),
    }

    def switch(contents, trust):
        hba.write_text(contents)
        subprocess.run(["pg_ctl", "-D", data, "-s", "reload"], env=env, timeout=5, check=True)
        deadline = time.monotonic() + 3
        for _ in range(30):
            p = subprocess.run(
                [
                    "psql",
                    "-XqAtw",
                    "-h",
                    run.root,
                    "-p",
                    "5432",
                    "-U",
                    "postgres",
                    "-d",
                    "postgres",
                    "-c",
                    "SELECT 1",
                ],
                check=False,
                env=env,
                text=True,
                capture_output=True,
                timeout=5,
            )
            if trust and p.returncode == 0 and p.stdout.strip() == "1":
                return
            if not trust and p.returncode == 2 and "no password supplied" in p.stderr:
                return
            if time.monotonic() > deadline:
                break
            time.sleep(0.05)
        raise AssertionError("fixture authentication reload failed")

    try:
        switch("local all postgres scram-sha-256\n" + saved, False)
        run.reject("unsupported PostgreSQL authentication")
    finally:
        switch(saved, True)
    run.drain()
    unchanged(run, a)


FAULTS = (
    "snapshot",
    "preselect",
    "drop",
    "lose",
    "late",
    "selected",
    "lostselected",
    "feedback",
)


TWINS = ("twin5a", "twin5b", "twin0a", "twin0b", "twin1a", "twin2a")
GUARDS = ("rows32", "rows33", "slotlost", "unknown", "unavailable")
TWO_GROUP_RECOVERY = (
    "tail67-two",
    "tail68-two",
    "tail67fence-two",
    "tail67freshfence-two",
)
RECOVERY = (
    "tail65",
    "tail66",
    "tail66gap",
    "tail67",
    "tail67fence",
    "tail67freshfence",
    "tail68",
    "tail68pressure",
    *TWO_GROUP_RECOVERY,
    "tail577",
)
PHYSICAL = (
    "objects191_exact",
    "objects192_exact",
    "bytes14m_minus1",
    "bytes14m_exact",
    "objects255",
    "objects256",
    "bytes18m_minus1",
    "bytes18m",
)
PINNED = ("admission",) + RECOVERY + PHYSICAL
INVALIDATED = ("idle_timeout", "wal_removed")
CASES = (
    "settle",
    "handoff-lostreply",
    *INVALIDATED,
    *TWINS,
    *FAULTS,
    *GUARDS,
    "admission",
    *RECOVERY,
    *PHYSICAL,
    "ahead",
    "bytes16384",
    "bytes16385",
    "auth",
    "note",
    "schema-cycle",
    "snapshot-timeout",
    *DDL,
    *STREAM,
)


def fixture_network_matches(network, container_id, fixture_id, require_internal=True):
    return (
        network.get("Name") != "bridge"
        and (
            network.get("Internal") is True
            if require_internal
            else isinstance(network.get("Internal"), bool)
        )
        and network.get("Scope") == "local"
        and network.get("Driver") == "bridge"
        and network.get("Labels", {}).get("rockstream.ms110.fixture") == fixture_id
        and set((network.get("Containers") or {}).keys()) == {container_id}
    )


def silo_data_is_ephemeral(container):
    return (
        not container.get("Mounts")
        and container.get("HostConfig", {}).get("Tmpfs") == {"/data": SILO_DATA_TMPFS}
    )


def silo_attestation(container_id, fixture_id, port, require_internal=True):
    require(re.fullmatch(r"[0-9a-f]{64}", container_id), "Silo container must use its full ID")
    require(re.fullmatch(r"[0-9a-f]{32}", fixture_id), "invalid Silo fixture ID")
    result = subprocess.run(
        ["docker", "inspect", container_id],
        check=True,
        text=True,
        capture_output=True,
        timeout=10,
    )
    containers = json.loads(result.stdout)
    require(len(containers) == 1, "Silo container identity is ambiguous")
    container = containers[0]
    config = container["Config"]
    host = container["HostConfig"]
    require(container["Id"] == container_id and container["State"]["Running"], "Silo is not the pinned running container")
    require(config["Image"] == SILO_IMAGE, "Silo image reference mismatch")
    require(
        config.get("Labels", {}).get("rockstream.ms110.fixture") == fixture_id,
        "Silo fixture ownership label mismatch",
    )
    ports = container["NetworkSettings"].get("Ports") or {}
    bindings = ports.get("9000/tcp") or []
    require(
        len(bindings) == 1
        and bindings[0].get("HostIp") == "127.0.0.1"
        and int(bindings[0].get("HostPort", "0")) == port
        and set(ports) <= {"9000/tcp"},
        "Silo endpoint is not an exclusive loopback port",
    )
    attached = container["NetworkSettings"].get("Networks") or {}
    require(len(attached) == 1, "Silo must attach to one dedicated fixture bridge")
    network_name, endpoint = next(iter(attached.items()))
    network_result = subprocess.run(
        ["docker", "network", "inspect", endpoint["NetworkID"]],
        check=True,
        text=True,
        capture_output=True,
        timeout=10,
    )
    network = json.loads(network_result.stdout)[0]
    # Docker Desktop cannot publish ports from an internal bridge network.
    require(
        fixture_network_matches(network, container_id, fixture_id, require_internal=require_internal),
        "Silo network is not a dedicated fixture bridge",
    )
    labeled = subprocess.run(
        ["docker", "ps", "-aq", "--no-trunc", "--filter", f"label=rockstream.ms110.fixture={fixture_id}"],
        check=True,
        text=True,
        capture_output=True,
        timeout=10,
    ).stdout.splitlines()
    require(labeled == [container_id], "fixture label is not unique to the pinned Silo")
    require(host["Memory"] == 1 << 30 and host["MemorySwap"] == 1 << 30, "Silo memory limit mismatch")
    require(host["NanoCpus"] == 2_000_000_000, "Silo CPU limit mismatch")
    require(host["PidsLimit"] == 128, "Silo process limit mismatch")
    require(
        host["AutoRemove"] and silo_data_is_ephemeral(container),
        "Silo data must use its bounded disposable tmpfs",
    )
    return {
        "container_id": container_id,
        "fixture_id": fixture_id,
        "image_reference": config["Image"],
        "image_id": container["Image"],
        "loopback_port": port,
        "network_id": endpoint["NetworkID"],
        "network_name": network_name,
        "network_internal": network["Internal"],
        "network_peers": sorted((network.get("Containers") or {}).keys()),
        "memory_bytes": host["Memory"],
        "memory_swap_bytes": host["MemorySwap"],
        "nano_cpus": host["NanoCpus"],
        "pids_limit": host["PidsLimit"],
        "auto_remove": host["AutoRemove"],
        "data_tmpfs_bytes": SILO_DATA_TMPFS_BYTES,
        "mounts": container.get("Mounts", []),
    }


def inspect_fixture_container(container_id):
    result = subprocess.run(
        ["docker", "inspect", container_id],
        check=False,
        text=True,
        capture_output=True,
        timeout=10,
    )
    if result.returncode == 0:
        containers = json.loads(result.stdout)
        require(len(containers) == 1, "Silo container identity is ambiguous")
        return containers[0]
    diagnostic = f"{result.stdout}\n{result.stderr}".lower()
    if "no such object" in diagnostic or "no such container" in diagnostic:
        daemon = subprocess.run(
            ["docker", "info"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        require(daemon.returncode == 0, "Docker daemon is unavailable while checking Silo removal")
        return None
    raise AssertionError("Docker inspect failed while checking Silo fixture state")


def inspect_fixture_network(network_id):
    result = subprocess.run(
        ["docker", "network", "inspect", network_id],
        check=False,
        text=True,
        capture_output=True,
        timeout=10,
    )
    if result.returncode == 0:
        networks = json.loads(result.stdout)
        require(len(networks) == 1, "Silo network identity is ambiguous")
        return networks[0]
    diagnostic = f"{result.stdout}\n{result.stderr}".lower()
    if "no such network" in diagnostic or "not found" in diagnostic:
        daemon = subprocess.run(
            ["docker", "info"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        require(daemon.returncode == 0, "Docker daemon is unavailable while checking Silo network removal")
        return None
    raise AssertionError("Docker inspect failed while checking Silo network removal")


def fixture_network_ids(fixture_id):
    result = subprocess.run(
        [
            "docker",
            "network",
            "ls",
            "-q",
            "--no-trunc",
            "--filter",
            f"label=rockstream.ms110.fixture={fixture_id}",
        ],
        check=True,
        text=True,
        capture_output=True,
        timeout=10,
    )
    return result.stdout.splitlines()


@contextmanager
def backend(port, container_id=None, fixture_id=None, require_internal=True, *, preserve_on_failure=False):
    if port is None:
        with base.silo() as store:
            yield store
    else:
        require(container_id is not None and fixture_id is not None, "pinned Silo needs container and fixture IDs")
        attestation = None

        def teardown():
            container = inspect_fixture_container(container_id)
            if container is None:
                record("silo_teardown", container_id=container_id, removed=True, reason="already absent")
            else:
                owned = (
                    container.get("Id") == container_id
                    and container.get("Config", {}).get("Labels", {}).get("rockstream.ms110.fixture")
                    == fixture_id
                )
                require(owned, "refusing to stop a container without the pinned fixture label")
                stop_status = "returned"
                try:
                    stopped = subprocess.run(
                        ["docker", "stop", "--time=5", container_id],
                        check=False,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                        timeout=10,
                    )
                    stop_status = stopped.returncode
                except subprocess.TimeoutExpired:
                    stop_status = "timeout"
                remaining = inspect_fixture_container(container_id)
                if remaining is not None:
                    require(
                        remaining.get("Id") == container_id
                        and remaining.get("Config", {}).get("Labels", {}).get("rockstream.ms110.fixture")
                        == fixture_id,
                        "refusing to remove a container without the pinned fixture label",
                    )
                    try:
                        subprocess.run(
                            ["docker", "rm", "--force", container_id],
                            check=False,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE,
                            timeout=10,
                        )
                    except subprocess.TimeoutExpired:
                        pass
                    remaining = inspect_fixture_container(container_id)
                removed = remaining is None
                if not removed:
                    deadline = time.monotonic() + 3
                    while remaining is not None and time.monotonic() < deadline:
                        time.sleep(0.2)
                        remaining = inspect_fixture_container(container_id)
                    removed = remaining is None
                record("silo_teardown", container_id=container_id, removed=removed)
                record("silo_stop", container_id=container_id, returncode=stop_status)
                require(removed, "owned Silo container remained after teardown")
            network_ids = fixture_network_ids(fixture_id)
            require(len(network_ids) <= 1, "fixture network label is not unique")
            if network_ids:
                network_id = network_ids[0]
                if attestation is not None:
                    require(network_id == attestation["network_id"], "fixture network identity changed")
                network = inspect_fixture_network(network_id)
                if network is None:
                    record("silo_network_teardown", network_id=network_id, removed=True, reason="already absent")
                else:
                    owned = (
                        network.get("Id") == network_id
                        and network.get("Labels", {}).get("rockstream.ms110.fixture") == fixture_id
                        and network.get("Scope") == "local"
                        and network.get("Driver") == "bridge"
                        and network.get("Name") != "bridge"
                        and not (network.get("Containers") or {})
                    )
                    require(owned, "refusing to remove a network without exact empty fixture ownership")
                    try:
                        subprocess.run(
                            ["docker", "network", "rm", network_id],
                            check=False,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE,
                            timeout=10,
                        )
                    except subprocess.TimeoutExpired:
                        pass
                    remaining_network = inspect_fixture_network(network_id)
                    record("silo_network_teardown", network_id=network_id, removed=remaining_network is None)
                    require(remaining_network is None, "owned Silo network remained after teardown")
            elif attestation is not None:
                record(
                    "silo_network_teardown",
                    network_id=attestation["network_id"],
                    removed=True,
                    reason="already absent",
                )

        completed = False
        try:
            attestation = silo_attestation(container_id, fixture_id, port, require_internal=require_internal)
            yield Store(port, attestation)
            completed = True
        finally:
            # Stopping the container destroys its tmpfs, including reconciliation evidence.
            if completed or not preserve_on_failure:
                teardown()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--case", choices=CASES)
    parser.add_argument("--silo-port", type=int)
    parser.add_argument("--silo-container-id")
    parser.add_argument("--fixture-id")
    parser.add_argument("--source-revision")
    parser.add_argument("--source-tree-sha256")
    parser.add_argument("--binary-sha256")
    parser.add_argument("--pg-settings-sha256")
    parser.add_argument("--allow-non-internal-bridge", action="store_true")
    parser.add_argument("--print-source-pin", action="store_true")
    args = parser.parse_args()
    if args.print_source_pin:
        source, tree = source_pin(ROOT)
        record("source_pin", source_revision=source, source_tree_sha256=tree)
        return
    require(args.binary is not None and args.case is not None, "--binary and --case are required")
    binary = args.binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, base.timeout)
    name = args.case
    if name in PINNED:
        require(args.silo_port is not None, "pinned cases require supervisor-owned Silo")
        require(args.silo_container_id is not None and args.fixture_id is not None, "pinned cases need Silo custody attestation")
        require(
            all((args.source_revision, args.source_tree_sha256, args.binary_sha256, args.pg_settings_sha256)),
            "recovery case requires externally pinned source, binary and PostgreSQL settings",
        )
    count = 0 if name in TWO_GROUP_RECOVERY else int(name[4]) if name in TWINS else 5
    with (
        backend(
            args.silo_port,
            args.silo_container_id,
            args.fixture_id,
            require_internal=not args.allow_non_internal_bridge,
        ) as store,
        base.scenario(binary, store, name, bounded=True) as (raw, _),
    ):
        run = Run(raw, count, name)
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        if name in TWINS:
            continuation(run, -2 if name.endswith("a") else -7, repeat=name == "twin5a")
        elif name == "settle":
            settlement(run)
        elif name == "handoff-lostreply":
            lost_seed_reply(run)
        elif name in INVALIDATED:
            invalidated(run, name)
        elif name in FAULTS:
            interrupted(run, name)
        elif name in GUARDS:
            replacement_guard(run, name)
        elif name == "admission":
            record_fixture_pin(
                run,
                name,
                args.source_revision,
                args.source_tree_sha256,
                args.binary_sha256,
                args.pg_settings_sha256,
            )
            initial_admission(run)
        elif name in RECOVERY:
            if name == "tail577":
                low577_recovery(
                    run,
                    args.source_revision,
                    args.source_tree_sha256,
                    args.binary_sha256,
                    args.pg_settings_sha256,
                )
            else:
                recovery_tail(
                    run,
                    63 if name in ("tail65", "tail67", "tail67-two") else 64,
                    args.source_revision,
                    args.source_tree_sha256,
                    args.binary_sha256,
                    args.pg_settings_sha256,
                )
        elif name in PHYSICAL:
            physical_boundary(
                run,
                name,
                args.source_revision,
                args.source_tree_sha256,
                args.binary_sha256,
                args.pg_settings_sha256,
            )
        elif name == "ahead":
            ahead(run)
        elif name in ("bytes16384", "bytes16385"):
            exact_bytes(run, int(name[5:]))
        elif name == "auth":
            authentication(run)
        elif name == "note":
            additive(run)
        elif name == "schema-cycle":
            schema_cycle(run)
        elif name == "snapshot-timeout":
            snapshot_timeout(run)
        elif name in DDL:
            reject_ddl(run, name)
        elif name in STREAM:
            reject_stream(run, name)
        else:
            raise AssertionError("unhandled case")
        record(
            "fixture_complete",
            label=name,
            workers=run.workers,
            seconds=time.monotonic() - run.started,
        )
    record("complete", case=name)


if __name__ == "__main__":
    main()
