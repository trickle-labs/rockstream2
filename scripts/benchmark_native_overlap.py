"""Shared helpers for the bounded native overlap comparison."""
import argparse
import hashlib
import importlib.util
import json
import math
import os
import platform
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from compactions_capture import CompactionsCapture
from native_silo import silo

MODULE = importlib.util.spec_from_file_location("native_checks", Path(__file__).with_name("check-native.py"))
checks = importlib.util.module_from_spec(MODULE)
MODULE.loader.exec_module(checks)

JOINS = "FROM customers c JOIN orders o ON c.customer_id=o.customer_id"
RESULTS = (
    f"SELECT c.region, COUNT(*), SUM(o.amount) {JOINS} GROUP BY c.region",
    f"SELECT c.region, COUNT(*) {JOINS} GROUP BY c.region",
    f"SELECT c.region, CAST(SUM(o.amount) AS numeric(4,2)) {JOINS} GROUP BY c.region",
    f"SELECT c.region, COUNT(*) {JOINS} WHERE o.amount > 0 GROUP BY c.region",
    f"SELECT c.region, SUM(o.amount) {JOINS} WHERE o.amount > 0 GROUP BY c.region",
)


def _expected_query(index):
    query = RESULTS[index]
    fields = ("region, n, (amount * 100)::numeric(30,0)::text",
              "region, n", "region, (amount * 100)::numeric(30,0)::text",
              "region, n", "region, (amount * 100)::numeric(30,0)::text")[index]
    aliases = ("region,n,amount", "region,n", "region,amount", "region,n", "region,amount")[index]
    return f"""
        SELECT coalesce(json_agg(json_build_array({fields}) ORDER BY region), '[]')
        FROM ({query}) AS expected({aliases})
    """


def expected(sql, index):
    """Execute the independent SQL definition and return sorted typed rows."""
    return json.loads(sql(_expected_query(index)))


def expected_snapshot(sql, count):
    """Read all selected PostgreSQL results at one statement snapshot."""
    queries = ", ".join(f"({_expected_query(i)})" for i in range(count))
    snapshot = json.loads(sql(f"SELECT json_build_array({queries})"))
    if (not isinstance(snapshot, list) or len(snapshot) != count
            or any(not isinstance(rows, list) for rows in snapshot)):
        raise AssertionError(f"expected {count} PostgreSQL result arrays")
    return snapshot


def delta(before, after):
    """Subtract operation snapshots without treating a missing operation as a failure."""
    if set(before) - set(after):
        raise ValueError("counter disappeared")
    result = {}
    for name, value in after.items():
        previous = before.get(name, {} if isinstance(value, dict) else 0)
        if isinstance(value, dict):
            if not isinstance(previous, dict):
                raise TypeError("counter type changed")
            result[name] = delta(previous, value)
        else:
            if not isinstance(previous, int) or value < previous:
                raise ValueError("operation counters regressed")
            result[name] = value - previous
    return result


def percentile(samples, probability):
    if not samples or not 0 < probability <= 1:
        raise ValueError("invalid percentile")
    return sorted(samples)[math.ceil(len(samples) * probability) - 1]


def snapshot_period(rate):
    if rate not in (5, 10):
        raise ValueError("snapshot rate must be 5 or 10 per second")
    return 1 / rate


def check_snapshot_lateness(target, now):
    if now - target >= .1:
        raise AssertionError("snapshot read schedule missed")


def diagnostic_result(action):
    try:
        return action()
    except Exception as error:  # noqa: BLE001 - diagnostics cannot mask the original failure
        return {"diagnostic_error": type(error).__name__}


def timed_request(ask, command, timings):
    start = time.monotonic_ns()
    try:
        return ask(command)
    finally:
        timings.append((command, start, time.monotonic_ns()))


def read_snapshot(ask, count):
    """Read and validate the same result set used by the scheduled benchmark loop."""
    started = time.monotonic()
    commands = []
    checks.equal(timed_request(ask, "begin", commands), {"ok": True})
    values = [timed_request(ask, "sales" if i == 0 else f"r{i + 1}", commands) for i in range(count)]
    padding = [timed_request(ask, "sales", commands) for _ in range(5 - count)]
    for value in padding:
        checks.equal(value, values[0])
    orders = timed_request(ask, "orders", commands)
    checks.equal(timed_request(ask, "end", commands), {"ok": True})
    return values, orders, {"snapshot": time.monotonic() - started, "commands_ns": commands}


def process_cpu_diagnostic(pid):
    result = subprocess.run(["ps", "-p", str(pid), "-o", "%cpu=,time=,state="],
                            capture_output=True, text=True, timeout=1, check=False)
    if result.returncode:
        raise RuntimeError("process CPU sample unavailable")
    return result.stdout.strip()[:512]


def check_diagnostic_lateness(target, now, context):
    try:
        check_snapshot_lateness(target, now)
    except AssertionError as error:
        detail = diagnostic_result(context)
        raise AssertionError(f"{error}: " + json.dumps({"target": target, "actual": now,
                             "lateness": now - target, "context": detail})) from error


def require_snapshot_schedule(begin, rate, samples):
    period = snapshot_period(rate)
    if not samples or len(samples) > 1024:
        raise AssertionError("snapshot schedule sample capacity")
    previous = None
    for index, (target, actual) in enumerate(samples):
        if (not math.isfinite(target) or not math.isfinite(actual)
                or abs(target - (begin + index * period)) > .000001
                or actual < target or (previous is not None and actual < previous)):
            raise AssertionError("invalid snapshot schedule sample")
        check_snapshot_lateness(target, actual)
        previous = actual


def class_delta(before, after):
    if set(before) - set(after):
        raise ValueError("object class disappeared")
    return {name: delta(before.get(name, {}), operations) for name, operations in after.items()}


def require_event_cuts(expected, actual):
    if set(expected) != set(actual):
        raise AssertionError(f"publication event cut mismatch: expected {sorted(expected)}, got {sorted(actual)}")


def retry_sample(stats):
    """Require both bounded scheduled-notification counters in the opt-in profile."""
    value = stats.get("retry_notifications")
    if not isinstance(value, dict) or set(value) != {"scheduled_object", "scheduled_multipart"}:
        raise AssertionError("missing retry notification counters")
    if any(type(count) is not int or count < 0 for count in value.values()):
        raise AssertionError("invalid retry notification counters")
    return value


def retry_cold_samples(ready, final):
    first, last = retry_sample(ready), retry_sample(final)
    delta(first, last)
    return {"ready": first, "final": last}


def require_latency_samples(expected, samples):
    cuts = [cut for cut, _ in samples]
    if len(cuts) != len(set(cuts)) or set(cuts) != set(expected):
        raise AssertionError("latency sample cut mismatch")
    if any(not math.isfinite(value) or value < 0 for _, value in samples):
        raise AssertionError("invalid latency sample")


def workload_and_trace_time(start, workload_finish, trace_finish):
    if not start <= workload_finish <= trace_finish:
        raise AssertionError("invalid workload or trace timing")
    return workload_finish - start, trace_finish - workload_finish


def measured_reads(commits, responses, offsets):
    if not offsets or max(offsets) - min(offsets) > 10_000_000:
        raise AssertionError("realtime clock offset changed by more than 10 ms")
    if len({xid for _, xid, _ in commits}) != len(commits):
        raise AssertionError("duplicate transaction identity")
    if len({cut for cut, _, _ in commits}) != len(commits):
        raise AssertionError("duplicate transaction cut")
    if any(responses[i][0] > responses[i + 1][0] or responses[i][2] > responses[i + 1][2]
           for i in range(len(responses) - 1)):
        raise AssertionError("response cut or monotonic clock regressed")
    output = []
    for cut, xid, commit_ns in commits:
        matches = [response for response in responses if response[0] >= cut]
        if commit_ns is None or not matches:
            raise AssertionError("missing commit time or readable cut")
        _, read_ns, *_ = matches[0]
        if read_ns < commit_ns:
            raise AssertionError("read response precedes source commit")
        output.append((cut, xid, commit_ns, read_ns, read_ns - commit_ns))
    return output


def clock_pair():
    first = time.monotonic_ns()
    wall = time.time_ns()
    last = time.monotonic_ns()
    if last - first > 10_000_000:
        raise AssertionError("clock sample exceeded 10 ms")
    return (first + last) // 2, wall, last - first


def source_commit(sql, dml):
    value = sql(rf"""
        SELECT pg_current_wal_insert_lsn() AS start \gset
        BEGIN;
        SELECT pg_current_xact_id() AS tx \gset
        {dml}
        COMMIT;
        SELECT (end_lsn - '0/0')::text || '|' || :'tx' FROM
        pg_get_wal_records_info(:'start', pg_current_wal_flush_lsn())
        WHERE xid=:'tx' AND resource_manager='Transaction' AND record_type='COMMIT';
    """)
    cut, xid = value.split("|")
    return int(cut), int(xid)


def receive_datagram(receiver):
    try:
        return receiver.recv(129)
    except socket.timeout:  # noqa: UP041 - Python 3.9 uses a distinct timeout type.
        return None


def access_delta(before, after):
    if before["instrumented"] != after["instrumented"]:
        raise ValueError("instrumentation changed")
    result = {"instrumented": before["instrumented"]}
    for name in ("source_map_accesses", "read_state_rows", "read_copied_rows", "recovery_source_rows",
                 "recovery_result_rows", "head_serialized_bytes"):
        result[name] = after[name] - before[name]
        if result[name] < 0:
            raise ValueError("access counter regressed")
    name = "result_map_accesses"
    result[name] = delta({name: before[name]}, {name: after[name]})[name]
    for name in ("unfiltered", "filtered"):
        if (before[name] is None) != (after[name] is None):
            raise ValueError("engine counter presence changed")
        result[name] = None if before[name] is None else delta({name: before[name]}, {name: after[name]})[name]
    return result


@contextmanager
def worker(binary, root, bucket, count, mode):
    with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
        socket_path = str(Path(scratch) / "trace")
        receiver.bind(socket_path)
        receiver.settimeout(.2)
        environment = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_PG_SOCKET": str(root),
                       "ROCKSTREAM_NATIVE_EXCLUSIVE": "confirmed",
                       "ROCKSTREAM_NATIVE_TRACE": socket_path,
                       "ROCKSTREAM_NATIVE_RESULTS": str(count)}
        if os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") == "confirmed":
            environment["ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS"] = "confirmed"
        with subprocess.Popen([str(binary), "native", mode, str(bucket.port), bucket.name],
                              cwd=scratch, env=environment, text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            process.commit_events = {}
            process.event_lock = threading.Lock()
            process.event_error = []
            process.diagnostics = []

            def read_events():
                while True:
                    payload = receive_datagram(receiver)
                    if payload is None:
                        if process.poll() is not None:
                            return
                        continue
                    timestamp = time.monotonic_ns()
                    try:
                        if len(payload) > 128 or not payload.startswith(b"MS106_COMMIT "):
                            raise ValueError("invalid publication event")
                        cut = int(payload.removeprefix(b"MS106_COMMIT ").strip())
                        with process.event_lock:
                            if cut in process.commit_events or len(process.commit_events) >= 1024:
                                raise ValueError("duplicate event or event capacity")
                            process.commit_events[cut] = timestamp
                    except ValueError as error:
                        if not process.event_error:
                            process.event_error.append(str(error))

            def read_diagnostics():
                while line := process.stderr.readline(65537):
                    if len(line) > 65536 or not line.endswith("\n"):
                        if not process.event_error:
                            process.event_error.append("oversized or unterminated stderr line")
                        continue
                    remaining = 65536 - sum(map(len, process.diagnostics))
                    if remaining:
                        process.diagnostics.append(line[:remaining])

            reader = threading.Thread(target=read_events, daemon=True)
            diagnostics = threading.Thread(target=read_diagnostics, daemon=True)
            reader.start()
            diagnostics.start()

            def ask(command=None):
                if command is not None:
                    print(command, file=process.stdin, flush=True)
                return json.loads(checks.line(process.stdout))

            try:
                yield process, ask
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                reader.join(timeout=5)
                diagnostics.join(timeout=5)
                if reader.is_alive() or diagnostics.is_alive():
                    raise RuntimeError("reader did not stop")
                if process.event_error:
                    raise RuntimeError(process.event_error[0])
                if process.returncode and process.diagnostics:
                    print("".join(process.diagnostics), file=sys.stderr)


def verify(sql, ask, count, cut):
    for index in range(count):
        actual = ask("sales" if index == 0 else f"r{index + 1}")
        if actual["cut"] != cut or actual["status"] != "active":
            raise AssertionError(f"wrong publication boundary {actual}")
        checks.equal(actual["rows"], expected(sql, index))
    checks.equal(ask("orders"), checks.oracle(sql, cut)[1])


def require_commit_bracket(commit_ns, start, feedback, verified):
    clocks = (start, feedback, verified)
    offsets = [wall - mono for mono, wall, _ in clocks]
    if max(offsets) - min(offsets) > 10_000_000:
        raise AssertionError("cold-update clock offset changed by more than 10 ms")
    uncertainty = max(clock[2] for clock in clocks) + 1000  # PG timestamp is in microseconds.
    if not (start[0] + min(offsets) - uncertainty <= commit_ns
            <= feedback[0] + max(offsets) + uncertainty):
        raise AssertionError("cold-update commit outside start/feedback bracket")


def measure_first_cold_update(sql, ask, count):
    """Measure the existing cold transaction through independent SQL verification."""
    start = clock_pair()
    cut, xid = source_commit(sql, """
        INSERT INTO customers VALUES (8,'New');
        UPDATE orders SET amount=1 WHERE order_id=105;
    """)
    checks.drain(sql, cut)
    feedback = clock_pair()
    verify(sql, ask, count, cut)
    verified = clock_pair()
    commit_us = sql(f"SELECT (extract(epoch FROM pg_xact_commit_timestamp('{xid}'::xid)) "
                    "* 1000000)::numeric(30,0)::text")
    if not commit_us:
        raise AssertionError("missing cold-update commit timestamp")
    commit_ns = int(commit_us) * 1000
    require_commit_bracket(commit_ns, start, feedback, verified)
    offsets = [wall - mono for mono, wall, _ in (start, feedback, verified)]
    measured_reads([(cut, xid, commit_ns)], [(cut, verified[1], verified[0])], offsets)
    if not start[0] <= feedback[0] <= verified[0]:
        raise AssertionError("cold-update monotonic clock regressed")
    return {"cut": cut, "xid": xid, "commit_realtime_ns": commit_ns,
            "start_clock": start, "feedback_clock": feedback, "verified_clock": verified,
            "start_to_verified_ns": verified[0] - start[0],
            "commit_to_verified_ns": verified[1] - commit_ns}

def change(index):
    amount = (-100, 0, 100)[index % 3]
    return f"""
        UPDATE customers SET region=CASE region WHEN 'North' THEN 'West' ELSE 'North' END
        WHERE customer_id=1;
        UPDATE orders SET amount={amount}/100.0 WHERE order_id=102;
        DELETE FROM orders WHERE order_id=103;
        INSERT INTO orders VALUES (103,2,7);
    """


def run_arm(binary, store, count, repetition, unrelated, decoder=None, capture_root=None,
            decoder_source=None, decoder_build=None, snapshot_rate=10):
    read_period = snapshot_period(snapshot_rate)
    if os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") not in (None, "confirmed"):
        raise ValueError("invalid retry notification option")
    retry_enabled = os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") == "confirmed"
    with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
          checks.postgres(Path(name)) as (sql, restart)):
        root = Path(name)
        postgresql_server_version = sql("SELECT version()")
        sql("ALTER SYSTEM SET track_commit_timestamp = 'on'")
        restart()
        checks.equal(sql("SHOW track_commit_timestamp"), "on")
        capture_dir = capture_root / f"rep-{repetition}-unrelated-{unrelated}-results-{count}" if decoder else None
        capture = CompactionsCapture(capture_dir) if decoder else None
        bucket.compactions_capture = capture
        sql("INSERT INTO orders VALUES (105,8,-1);")
        extras = f"""
            INSERT INTO customers SELECT n, 'Unrelated' FROM generate_series(200, {199 + unrelated}) n;
            INSERT INTO orders SELECT n, n, 1 FROM generate_series(200, {199 + unrelated}) n;
        """
        sql(extras)
        oracle = []
        for index in range(96):
            sql("BEGIN;" + change(index) + "COMMIT;")
            oracle.append(([expected(sql, i) for i in range(count)],
                           checks.oracle(sql, 1)[1]["rows"]))
        sql("""
            TRUNCATE customers,orders;
            INSERT INTO customers VALUES (1,'North'),(2,'South');
            INSERT INTO orders VALUES (101,1,10),(102,1,20),(103,2,7),(105,8,-1);
        """)
        sql(extras)
        expected_event_cuts = set()
        with worker(binary, root, bucket, count, "init") as (process, ask):
            start = ask()["ready"]
            verify(sql, ask, count, start)
            baseline = ask("stats")
            if retry_enabled:
                retry_sample(baseline)
            windows = []
            for window in range(3):
                before = ask("stats")
                prior = bucket.stats()
                latencies = []
                raw_latencies = []
                begin = time.monotonic()
                cut = start
                lock = threading.Lock()
                boundaries = {}
                producer_metrics = {}
                clock_offsets = []
                clock_brackets = []
                read_responses = []
                def produce(begin=begin, lock=lock, boundaries=boundaries, clock_offsets=clock_offsets,
                            clock_brackets=clock_brackets):
                    late = []
                    for index in range(96):
                        target = begin + index / 5
                        time.sleep(max(0, target - time.monotonic()))
                        start_mono, start_wall, start_bracket = clock_pair()
                        transaction_start = start_mono / 1_000_000_000
                        late.append(transaction_start - target)
                        position, xid = source_commit(sql, change(index))
                        with lock:
                            producer_metrics["last_commit_and_wal_lookup_seconds"] = time.monotonic() - transaction_start
                            if position in boundaries or any(item[2] == xid for item in boundaries.values()):
                                raise AssertionError("duplicate source transaction")
                            boundaries[position] = (index, transaction_start, xid, start_mono, start_wall, start_bracket)
                            clock_offsets.append(start_wall - start_mono)
                            clock_brackets.append(start_bracket)
                    return position, max(late)

                seen = set()
                snapshot_schedule = []
                next_read = begin
                previous_stages = {}
                with ThreadPoolExecutor(1) as pool:
                    producer = pool.submit(produce)
                    while True:
                        time.sleep(max(0, next_read - time.monotonic()))
                        actual_start = time.monotonic()
                        def context():
                            source = {"error": "producer lock deadline"}
                            if lock.acquire(timeout=.25):
                                try:
                                    source = {"boundaries": len(boundaries), "producer_metrics": dict(producer_metrics)}
                                finally:
                                    lock.release()
                            proxy = {"error": "proxy lock deadline"}
                            if bucket.lock.acquire(timeout=.25):
                                try:
                                    proxy = {"operations_inflight": bucket.operations_inflight,
                                             "handler_iterations": bucket.wire_handler_iterations}
                                finally:
                                    bucket.lock.release()
                            return {"window": window, "wall_time_ns": time.time_ns(), "completed_reads": len(read_responses),
                                    "worker_status": process.poll(), "producer_done": producer.done(),
                                    "source": source, "proxy": proxy, "previous_stages": previous_stages,
                                    "worker_ps_after_failure": diagnostic_result(lambda: process_cpu_diagnostic(process.pid))}
                        check_diagnostic_lateness(next_read, actual_start, context)
                        if len(snapshot_schedule) == 1024:
                            raise AssertionError("snapshot schedule sample capacity")
                        snapshot_schedule.append((next_read, actual_start))
                        next_read = begin + len(snapshot_schedule) * read_period
                        values, orders, previous_stages = read_snapshot(ask, count)
                        response_mono, response_wall, response_bracket = clock_pair()
                        clock_offsets.append(response_wall - response_mono)
                        clock_brackets.append(response_bracket)
                        published = values[0]["cut"]
                        if read_responses and published < read_responses[-1][0]:
                            raise AssertionError("snapshot cut regressed")
                        read_responses.append((published, response_wall, response_mono, response_bracket))
                        if published != start and published not in seen:
                            boundary_started = time.monotonic()
                            deadline = time.monotonic() + 20
                            while True:
                                with lock:
                                    entry = boundaries.get(published)
                                if entry is not None:
                                    break
                                if producer.done() or time.monotonic() > deadline:
                                    raise AssertionError("no source transaction for cut")
                                time.sleep(.001)
                            previous_stages["boundary_wait"] = time.monotonic() - boundary_started
                            oracle_started = time.monotonic()
                            index, _, _, _, _, _ = entry
                            rows, order_rows = oracle[index]
                            for i, value in enumerate(values):
                                if value["cut"] != published or value["status"] != "active":
                                    raise AssertionError("unmatched snapshot")
                                checks.equal(value["rows"], rows[i])
                            checks.equal(orders["cut"], published)
                            checks.equal(orders["rows"], order_rows)
                            seen.add(published)
                            previous_stages["oracle"] = time.monotonic() - oracle_started
                        if producer.done():
                            cut, offer_lateness = producer.result()
                            if published == cut:
                                workload_finished = response_mono / 1_000_000_000
                                break
                        if time.monotonic() - begin > 60:
                            raise TimeoutError("producer or publication failed to drain")
                    cut, offer_lateness = producer.result()
                after = ask("stats")
                steady = bucket.stats()
                deadline = time.monotonic() + 20
                event_receipts = []
                for position, (_, _, _, start_mono, _, _) in boundaries.items():
                    while True:
                        with process.event_lock:
                            event_time = process.commit_events.get(position)
                        if process.event_error:
                            raise AssertionError(process.event_error[0])
                        if event_time is not None:
                            break
                        if time.monotonic() >= deadline:
                            raise AssertionError(f"missing durable publication event {position}")
                        time.sleep(.001)
                    if event_time < start_mono:
                        raise AssertionError("publication event precedes source transaction")
                    duration = (event_time - start_mono) / 1_000_000_000
                    latencies.append(duration)
                    raw_latencies.append((position, duration))
                    event_receipts.append((position, event_time))
                if len(latencies) != 96:
                    raise AssertionError(f"missing source boundaries: {len(latencies)}/96")
                require_latency_samples(boundaries, raw_latencies)
                require_snapshot_schedule(begin, snapshot_rate, snapshot_schedule)
                elapsed, trace_collection_seconds = workload_and_trace_time(begin, workload_finished, time.monotonic())
                postprocess_start = time.monotonic()
                xids = [item[2] for item in boundaries.values()]
                xid_values = ",".join(f"('{xid}'::xid)" for xid in xids)
                timestamp_rows = json.loads(sql(f"""
                    SELECT json_agg(json_build_array(x::text,
                        (extract(epoch FROM pg_xact_commit_timestamp(x)) * 1000000)::numeric(30,0)::text))
                    FROM (VALUES {xid_values}) AS tx(x)
                """))
                timestamps = {int(xid): None if micros is None else int(micros) * 1000
                              for xid, micros in timestamp_rows}
                if len(timestamps) != 96 or set(timestamps) != set(xids):
                    raise AssertionError("missing or duplicate commit timestamp identity")
                commits = [(position, item[2], timestamps[item[2]]) for position, item in boundaries.items()]
                read_latencies = measured_reads(commits, read_responses, clock_offsets)
                postprocess_seconds = time.monotonic() - postprocess_start
                expected_event_cuts.update(boundaries)
                if offer_lateness >= .2:
                    raise AssertionError(f"producer missed offer schedule by {offer_lateness}s")
                ask("maintain")
                time.sleep(4)
                settled = ask("collect")
                if retry_enabled:
                    before_retry, after_retry, settled_retry = map(retry_sample, (before, after, settled))
                    delta(before_retry, after_retry)
                    delta(after_retry, settled_retry)
                collected = bucket.stats()
                if (settled["last_compacted"] == before["last_compacted"]
                        or settled["replay_after"] <= before["replay_after"]
                        or collected["sst_deleted"] <= prior["sst_deleted"]):
                    raise AssertionError("missing compaction or physical deletion")
                if settled["objects"] > 32 or settled["bytes"] > 256 * 1024:
                    raise AssertionError("post-drain storage budget")
                windows.append({"window": window, "elapsed_seconds": elapsed,
                                "transactions_per_second": 96 / elapsed,
                                "latency_p50": percentile(latencies, .5),
                                "latency_p99": percentile(latencies, .99),
                                "latency_max": max(latencies),
                                "event_latency_samples": raw_latencies,
                                "event_receipt_monotonic_ns": event_receipts,
                                "sampled_snapshot_cut_ids": sorted(seen),
                                "snapshot_schedule": snapshot_schedule,
                                "read_responses": read_responses,
                                "source_clock_samples": [(cut, item[2], item[3], item[4], item[5])
                                                         for cut, item in boundaries.items()],
                                "commit_to_observed_read_ns": read_latencies,
                                "commit_to_observed_read_summary_ns": {
                                    "p50": percentile([row[4] for row in read_latencies], .5),
                                    "p99": percentile([row[4] for row in read_latencies], .99),
                                    "max": max(row[4] for row in read_latencies)},
                                "clock_offset_ns": [min(clock_offsets), max(clock_offsets)],
                                "max_clock_bracket_ns": max(clock_brackets),
                                "timestamp_postprocess_seconds": postprocess_seconds,
                                "trace_collection_seconds": trace_collection_seconds,
                                "sampled_snapshot_cuts": len(seen),
                                "access": access_delta(before["access"], after["access"]),
                                "retry_notification_samples": [before_retry, after_retry, settled_retry]
                                if retry_enabled else None,
                                "operations": delta(prior["operations"], steady["operations"]),
                                "worker_proxy_http": delta(prior["wire_operations"], steady["wire_operations"]),
                                "operations_by_class": class_delta(prior["operations_by_class"],
                                                                   steady["operations_by_class"]),
                                "admin_operations": delta(steady["operations"], collected["operations"]),
                                "admin_worker_proxy_http": delta(steady["wire_operations"], collected["wire_operations"]),
                                "admin_operations_by_class": class_delta(steady["operations_by_class"],
                                                                         collected["operations_by_class"]),
                                "phase_boundary_inflight": [prior["operations_inflight"],
                                                            steady["operations_inflight"],
                                                            collected["operations_inflight"]],
                                "http_phase_boundary_handler_iterations": [prior["wire_handler_iterations"], steady["wire_handler_iterations"],
                                                                  collected["wire_handler_iterations"]],
                                "settled": settled, "peak_queued": after.get("peak_queued")})
                start = cut
            for field, allowance in (("objects", 8), ("bytes", 65536)):
                values = [window["settled"][field] for window in windows]
                if max(values) - min(values) > allowance:
                    raise AssertionError(f"growing settled {field}: {values}")
            print("quit", file=process.stdin, flush=True)
            _, status, usage = os.wait4(process.pid, 0)
            process.returncode = os.waitstatus_to_exitcode(status)
            checks.equal(process.returncode, 0)
        require_event_cuts(expected_event_cuts, process.commit_events)
        bucket.drain()
        cold_before = bucket.stats()
        cold_start = time.monotonic()
        with worker(binary, root, bucket, count, "resume") as (process, ask):
            checks.equal(ask()["ready"], cut)
            cold_ready = time.monotonic() - cold_start
            cold_stats = ask("stats")
            if retry_enabled:
                retry_sample(cold_stats)
            cold_recovered = bucket.stats()
            verify(sql, ask, count, cut)
            cold_update = measure_first_cold_update(sql, ask, count)
            next_cut = cold_update["cut"]
            cold_retry = retry_cold_samples(cold_stats, ask("stats")) if retry_enabled else None
            print("quit", file=process.stdin, flush=True)
            checks.equal(process.wait(timeout=20), 0)
        require_event_cuts({next_cut}, process.commit_events)
        bucket.drain()
        cold_after = bucket.stats()
        if cold_after["transport_failures"]:
            raise AssertionError(f"incomplete proxy transfer: {cold_after['transport_failures']}")
        if any(value["incomplete"] for value in cold_after["wire_operations"].values()):
            raise AssertionError(f"incomplete worker-proxy HTTP: {cold_after['wire_operations']}")
        capture_result = None
        if capture:
            capture_result = capture.result()
            if (not capture_result["complete"] or capture_result["records"] == 0
                    or cold_after["compactions_capture_incomplete"]):
                raise AssertionError(f"incomplete compaction capture: {capture_result}")
            capture_result["transitions"] = json.loads(subprocess.check_output(
                [str(decoder), str(capture_dir), str(capture_result["last"])], text=True, timeout=60))
            capture_result["directory"] = str(capture_dir)
            capture_result["proxy_incomplete"] = cold_after["compactions_capture_incomplete"]
            capture_result["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            capture_result["decoder_sha256"] = hashlib.sha256(decoder.read_bytes()).hexdigest()
            capture_result["reported_decoder_source_commit_unverified"] = decoder_source
            capture_result["reported_decoder_build_command_unverified"] = decoder_build
            (capture_dir / "metadata.json").write_text(json.dumps(capture_result, indent=2) + "\n")
        return {
            "results": count, "repetition": repetition, "unrelated_pairs": unrelated,
            "postgresql_server_version": postgresql_server_version,
            "snapshot_rate_per_second": snapshot_rate,
            "transactions": 288, "windows": windows,
            "final_window_elapsed_seconds": elapsed, "final_window_transactions_per_second": 96 / elapsed,
            "maximum_offer_lateness_seconds": offer_lateness,
            "event_latency_upper_seconds": {"p50": percentile(latencies, .5), "p99": percentile(latencies, .99),
                                      "max": max(latencies)},
            "worker_cpu_seconds": usage.ru_utime + usage.ru_stime,
            "peak_rss_bytes_darwin": usage.ru_maxrss,
            "state_counters_start": baseline, "state_counters_end": after,
            "final_window_steady_operations": delta(prior["operations"], steady["operations"]),
            "final_window_admin_operations": delta(steady["operations"], collected["operations"]),
            "cold_recovery_operations": delta(cold_before["operations"], cold_recovered["operations"]),
            "cold_recovery_worker_proxy_http": delta(cold_before["wire_operations"], cold_recovered["wire_operations"]),
            "cold_recovery_operations_by_class": class_delta(cold_before["operations_by_class"],
                                                              cold_recovered["operations_by_class"]),
            "cold_check_and_update_operations": delta(cold_recovered["operations"], cold_after["operations"]),
            "cold_check_and_update_worker_proxy_http": delta(cold_recovered["wire_operations"],
                                                               cold_after["wire_operations"]),
            "cold_check_and_update_operations_by_class": class_delta(cold_recovered["operations_by_class"],
                                                                      cold_after["operations_by_class"]),
            "phase_boundary_inflight": [prior["operations_inflight"], steady["operations_inflight"],
                                        collected["operations_inflight"], cold_before["operations_inflight"],
                                        cold_recovered["operations_inflight"], cold_after["operations_inflight"]],
            "http_phase_boundary_handler_iterations": [prior["wire_handler_iterations"], steady["wire_handler_iterations"],
                                             collected["wire_handler_iterations"], cold_before["wire_handler_iterations"],
                                             cold_recovered["wire_handler_iterations"], cold_after["wire_handler_iterations"]],
            "cold_ready_seconds": cold_ready, "cold_access": cold_stats["access"],
            "first_cold_update": cold_update, "settled_state": settled,
            "retry_notification_cold_samples": cold_retry,
            "compactions_capture": capture_result,
            "transport_failures": cold_after["transport_failures"],
            "peak_objects": collected["peak_count"], "peak_bytes": collected["peak_bytes"],
            "settled_objects": collected["live_count"], "settled_bytes": collected["live_bytes"],
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--snapshot-rate", type=int, choices=(5, 10), default=10,
                        help="fixed snapshot batches per second (default 10)")
    parser.add_argument("--compaction-decoder", type=Path,
                        help="enable bounded synchronous capture in a separate instrumented run")
    parser.add_argument("--capture-output", type=Path, help="new directory for persistent per-arm captures")
    parser.add_argument("--decoder-source-commit", help="caller-reported decoder source commit, not verified")
    parser.add_argument("--decoder-build-command", help="caller-reported decoder build command, not verified")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    decoder = args.compaction_decoder.resolve(strict=True) if args.compaction_decoder else None
    if bool(decoder) != bool(args.capture_output):
        parser.error("--compaction-decoder and --capture-output must be supplied together")
    if bool(decoder) != bool(args.decoder_source_commit and args.decoder_build_command):
        parser.error("capture requires decoder source and build provenance")
    capture_output = args.capture_output.resolve() if args.capture_output else None
    if capture_output:
        capture_output.mkdir(parents=True, exist_ok=False)
    signal.signal(signal.SIGALRM, checks.timeout)
    print(json.dumps({"binary": str(binary), "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                      "platform": platform.platform(), "python": platform.python_version(),
                      "postgresql": subprocess.check_output(["pg_config", "--version"], text=True).strip(),
                      "fixture": "3 repetitions, 0/8 unrelated pairs, 1/2/5 results, 3 windows of 96 at 5/s",
                      "snapshot_rate_per_second": args.snapshot_rate,
                      "retry_notifications_enabled": os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") == "confirmed",
                      "compaction_decoder": str(decoder) if decoder else None,
                      "compaction_decoder_sha256": hashlib.sha256(decoder.read_bytes()).hexdigest() if decoder else None,
                      "compaction_capture_scope": "whole arm, including startup and cold handoff; phase attribution unavailable"
                      if decoder else None,
                      "note": "Latency is transaction-start through receipt of the post-durability and feedback "
                      "event, an upper bound from source commit to trace receipt after durable commit. "
                      "It is not client read-response latency. "
                      "It includes event queue, datagram, trace and reader scheduling overhead. The producer runs independently at "
                      "5/s; every cut must have one event. Snapshots independently sample complete cuts. "
                      "Commit-to-read uses PostgreSQL track_commit_timestamp and the first completed sampled "
                      "snapshot batch at or beyond each cut. Clock-offset sampling detects observed changes over 10 ms "
                      "but cannot detect a step and reversal between samples. PostgreSQL timestamps have "
                      "microsecond precision; first observed response is not earliest possible visibility. "
                      "Trace-collection duration starts at the last sampled response and includes subsequent "
                      "oracle checks and one stats call. "
                       f"At {args.snapshot_rate} snapshots/s, each issues five result reads; smaller arms repeat sales. "
                       "Snapshot and source schedules share the same initial target; starts and targets are "
                       "retained, each start must be less than 100 ms late. Equal rates may coalesce cuts. "
                      "Steady operations include continuous maintenance "
                       "and result reads. Admin phase includes maintenance. Cold recovery phase "
                       "includes one stats request. Counters cover complete "
                       "proxy requests and upstream response bodies, including responses whose "
                       "client may have disconnected. No HTTP header or physical TCP bytes. "
                       "Separately worker_proxy_http counts plaintext HTTP request/response bytes "
                       "including headers between worker and proxy, not physical TCP or proxy-to-Silo. "
                       "Response writes are accepted by the proxy stream, not proven received by the worker. "
                       "Handler iteration counts at boundaries include idle keep-alive waits; "
                       "requests can cross boundaries and incomplete transfers fail the arm. "
                       "Completed operations are charged to their completion phase; concurrent "
                       "operations may cross phase boundaries. Partial uploads are excluded. "
                       "Object classes reflect paths, not causal task identity; lists and mixed "
                       "deletes remain shared or unclassified. "
                       "The configured object-store client and SlateDB worker per-call retries are zero. "
                       "Recovery Admin uses its own default retry policy under an outer deadline; "
                       "attempts and independent maintenance reschedules are not generally attributable. "
                       "Optional cumulative notification samples count scheduled SlateDB retries, "
                       "not completed retries, and do not cover other retry layers or unsampled shutdown events. "
                       "Counter snapshots are separate relaxed atomic reads while background tasks continue, "
                       "not an atomic cross-counter or exact phase cut. "
                       "A prior initial LIST 503 negative control observed no retry on that path. CPU and RSS cover the "
                       "entire first worker lifetime, including checks and collection."}))
    with silo() as store:
        for repetition in range(3):
            for unrelated in (0, 8):
                for count in (1, 2, 5):
                    print(json.dumps(run_arm(binary, store, count, repetition, unrelated, decoder, capture_output,
                                             args.decoder_source_commit, args.decoder_build_command,
                                             args.snapshot_rate)), flush=True)
