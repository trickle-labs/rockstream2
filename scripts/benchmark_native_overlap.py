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
from bisect import bisect_left, bisect_right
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


def snapshot_phase(rate, offset_ms, wait_ms):
    period_ms = round(snapshot_period(rate) * 1000)
    if type(offset_ms) is not int or not 0 <= offset_ms < period_ms:
        raise ValueError("snapshot offset must be within one period")
    if type(wait_ms) is not int or not 0 <= wait_ms <= period_ms:
        raise ValueError("snapshot wait must be between zero and one period")
    return offset_ms / 1000


def wait_for_publication(process, previous, poll_start, wait_ms):
    """One reader-side hint per poll. Always issue the ordinary snapshot afterwards."""
    if not wait_ms:
        return "disabled", previous
    with process.event_lock:
        if process.event_error:
            raise AssertionError(process.event_error[0])
        if process.latest_cut > previous:
            return "ready", process.latest_cut
        remaining = poll_start + wait_ms / 1000 - monotonic_seconds()
        if remaining <= 0 or not process.event_lock.wait_for(
                lambda: process.latest_cut > previous or process.event_error, remaining):
            return "timeout", previous
        if process.event_error:
            raise AssertionError(process.event_error[0])
        return "woken", process.latest_cut


def check_snapshot_lateness(target, now):
    if now - target >= .1:
        raise AssertionError("snapshot read schedule missed")


def diagnostic_result(action):
    try:
        return action()
    except Exception as error:  # noqa: BLE001 - diagnostics cannot mask the original failure
        return {"diagnostic_error": type(error).__name__}


def monotonic_ns():
    # Match rustix and the proxy explicitly, including on Darwin.
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


def monotonic_seconds():
    return monotonic_ns() / 1_000_000_000


def timed_request(ask, command, timings):
    start = monotonic_ns()
    try:
        return ask(command)
    finally:
        timings.append((command, start, monotonic_ns()))


def read_snapshot(ask, count, single=False):
    """Read and validate the same result set used by the scheduled benchmark loop."""
    started = monotonic_seconds()
    commands = []
    if single:
        response = timed_request(ask, "snapshot", commands)
        if not isinstance(response, list) or len(response) != 6:
            raise AssertionError(f"incomplete snapshot: {response!r}")
        values, orders = response[:5], response[5]
    else:
        checks.equal(timed_request(ask, "begin", commands), {"ok": True})
        values = [timed_request(ask, "sales" if i == 0 or i >= count else f"r{i + 1}", commands)
                  for i in range(5)]
        orders = timed_request(ask, "orders", commands)
        checks.equal(timed_request(ask, "end", commands), {"ok": True})
    for value in values[count:]:
        checks.equal(value, values[0])
    return values[:count], orders, {"snapshot": monotonic_seconds() - started, "commands_ns": commands}


def verify_read(values, orders, published, oracle):
    rows, order_rows = oracle
    checks.equal(len(values), len(rows))
    for i, (value, expected_rows) in enumerate(zip(values, rows)):
        envelope = checks.active_orders if i == 2 else checks.active_sales
        checks.equal(value, envelope(published, expected_rows))
    checks.equal(orders, checks.active_orders(published, order_rows))


def read_summary(schedule, responses, events):
    if not schedule or len(schedule) != len(responses):
        raise AssertionError("incomplete read schedule")
    receipts = sorted((stamp, cut) for cut, stamp in events)
    durations = []
    overlaps = 0
    for (_, actual), (cut, _, end, *_) in zip(schedule, responses):
        start = round(actual * 1e9)
        if end < start:
            raise AssertionError("read clock regressed")
        durations.append(end - start)
        overlaps += any(start <= stamp < end and newer > cut for stamp, newer in receipts)
    return {"p95_ns": percentile(durations, .95), "p99_ns": percentile(durations, .99),
            "over_60ms": sum(d > 60_000_000 for d in durations),
            "newer_receipt_during_read": overlaps, "samples": len(durations)}


def record_span(payload, spans):
    fields = payload.split()
    if (len(payload) > 128 or len(fields) != 4 or fields[0] != b"MS106_SPAN"
            or fields[1] not in (b"retention", b"inventory", b"collection", b"flush", b"admin_flush", b"admin_collection",
                                 b"admission", b"commit", b"read", b"stats") or len(spans) >= 8192):
        raise ValueError("invalid or excessive worker spans")
    start, end = map(int, fields[2:])
    if start < 0 or end < start or (spans and start < spans[-1][2]):
        raise ValueError("worker span clock regressed")
    spans.append((fields[1].decode(), start, end))


def require_maintenance(spans, phases, changes, reuse_stats):
    starts = [stamp for phase, stamp, *_ in phases if phase == "before"]
    ends = [stamp for phase, stamp, *_ in phases if phase == "workload"]
    checks.equal((len(starts), len(ends)), (3, 3))
    stages = [name for name, _, _ in spans]
    # Baseline plus per-window [before], after, maintain and collect.
    checks.equal(stages.count("stats"), 10 if reuse_stats else 13)
    checks.equal(stages.count("admin_flush"), 3)
    checks.equal(stages.count("admin_collection"), 6)
    for begin, finish in zip(starts, ends):
        during = [name for name, start, end in spans if begin <= start <= end <= finish]
        checks.equal(during.count("flush"), changes // 16)
        for stage in ("retention", "collection", "inventory"):
            if stage not in during:
                raise AssertionError(f"missing {stage} span")
    # Each maintenance turn samples inventory. Pressure can add a second
    # sample around a forced collection. No other command can interleave.
    polls = 0
    pending = []
    for stage in [*stages, "end"]:
        if stage in ("inventory", "collection"):
            if not pending or len(pending) >= 4:
                raise AssertionError("orphan maintenance span")
            pending.append(stage)
            continue
        if pending:
            if polls == 0:
                checks.equal(pending, ["retention", "collection", "inventory"])
                polls = 2
            elif pending == ["retention", "inventory"]:
                polls -= 1
            else:
                checks.equal(pending, ["retention", "inventory", "collection", "inventory"])
                polls = 2
        pending = [stage] if stage == "retention" else []


def profile_reads(windows, spans, proxy, totals):
    """Join half-open intervals. A concurrent request is not necessarily caused by the stage."""
    for method in ("GET", "LIST"):
        reads = [row for row in proxy if row[2] == method]
        counts = totals.get(method, {})
        for field, actual in (("requests", len(reads)), ("request_bytes", sum(r[5] for r in reads)),
                              ("response_bytes", sum(r[6] for r in reads))):
            checks.equal(actual, counts.get(field, 0))
    intervals = {}
    for name, start, end in spans:
        intervals.setdefault(name, []).append((start, end))
    for start, end, method, *_ in proxy:
        intervals.setdefault(method, []).append((start, end))
    changes = sum(len(w["event_receipt_monotonic_ns"]) for w in windows)
    for stage in ("commit", "admission"):
        checks.equal(len(intervals.get(stage, [])), changes)
    reads = intervals.get("read", [])
    starts = [start for start, _ in reads]
    for window in windows:
        batches = window["commands_ns"]
        waits = []
        for commands in batches:
            for _, start, end in commands:
                i = bisect_left(starts, start)
                if i >= len(reads) or reads[i][1] > end or bisect_right(starts, end) != i + 1:
                    raise AssertionError("unmatched worker read")
                waits.append(reads[i][0] - start)
        window["request_to_dispatch_ns"] = waits
        window["overlapping_batches"] = {}
        for name, pairs in intervals.items():
            left, right = sorted(s for s, _ in pairs), sorted(e for _, e in pairs)
            window["overlapping_batches"][name] = [
                i for i, commands in enumerate(batches)
                if bisect_left(left, commands[-1][2]) > bisect_right(right, commands[0][1])]
    return {"worker_spans_ns": spans, "proxy_reads_ns": proxy}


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


def polling_summary(baseline, oracle, events, schedule, responses, dispatches, observed):
    """Use only first exact matches for freshness. All batches already passed verify_read."""
    if len(events) != len(oracle) or len(schedule) != len(responses) or len(dispatches) != len(responses):
        raise AssertionError("incomplete polling evidence")
    receipts = dict(events)
    commits = {cut: commit for cut, _, commit, *_ in observed}
    if len(receipts) != len(events) or len(commits) != len(observed):
        raise AssertionError("duplicate polling cut")
    require_event_cuts(receipts, commits)
    # The fixture starts clear and ends each six-change cycle clear. Derive
    # openings from PostgreSQL's sales rows, independently of the sampled cuts.
    active = {cut for (cut, _), (results, _) in zip(events, oracle)
              if any(region == "West" and int(cents) > 1000 for region, _, cents in results[0])}
    cuts = [baseline, *receipts]
    openings = sum(cut in active and prior not in active for prior, cut in zip(cuts, cuts[1:]))
    seen = set()
    detected = delayed = 0
    previous = baseline
    intervals = {"trace_to_poll": [], "trace_to_dispatch": [], "trace_to_completion": [],
                 "commit_to_completion": [], "poll_to_dispatch": [], "dispatch_to_completion": []}
    for i, (cut, wall, end, *_) in enumerate(responses):
        target, actual = schedule[i]
        start = round(actual * 1e9)
        _, dispatch, minimum_cut = dispatches[i]
        if not start <= dispatch <= end:
            raise AssertionError("invalid polling clocks")
        # MS106_COMMIT follows publication. Include receipts racing with
        # dispatch, but never require a trace that arrived during a pinned read.
        if cut < minimum_cut or any(newer > cut and stamp < dispatch for newer, stamp in events):
            raise AssertionError(f"stale snapshot at poll {i}: cut {cut}, dispatch {dispatch}")
        delayed += i > 0 and responses[i - 1][2] > round(target * 1e9)
        intervals["poll_to_dispatch"].append(dispatch - start)
        intervals["dispatch_to_completion"].append(end - dispatch)
        if cut == previous:
            continue
        if cut < previous or cut not in receipts:
            raise AssertionError("invalid sampled cut")
        detected += cut in active and previous not in active
        previous = cut
        seen.add(cut)
        intervals["trace_to_poll"].append(start - receipts[cut])
        intervals["trace_to_dispatch"].append(dispatch - receipts[cut])
        intervals["trace_to_completion"].append(end - receipts[cut])
        intervals["commit_to_completion"].append(wall - commits[cut])

    def summary(samples):
        return ({"p50": percentile(samples, .5), "p95": percentile(samples, .95),
                 "p99": percentile(samples, .99), "max": max(samples)} if samples else None)

    return {"published": len(events), "matched": len(seen), "skipped_cut_ids": sorted(receipts.keys() - seen),
            "west_openings": openings, "missed_west_openings": openings - detected,
            "polls": len(responses), "prior_response_past_target": delayed,
            "outcomes": {state: sum(outcome == state for outcome, _, _ in dispatches)
                         for state in ("disabled", "ready", "woken", "timeout")},
            "intervals_ns": {name: summary(values) for name, values in intervals.items()}}


def clock_pair():
    first = monotonic_ns()
    wall = time.time_ns()
    last = monotonic_ns()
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
def worker(binary, root, bucket, count, mode, profile=False):
    with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
        socket_path = str(Path(scratch) / "trace")
        receiver.bind(socket_path)
        receiver.settimeout(.2)
        environment = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_PG_SOCKET": str(root),
                       "ROCKSTREAM_NATIVE_EXCLUSIVE": "confirmed",
                       "ROCKSTREAM_NATIVE_TRACE": socket_path,
                       "ROCKSTREAM_NATIVE_RESULTS": str(count)}
        if profile:
            environment["ROCKSTREAM_NATIVE_PROFILE"] = "1"
        if os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") == "confirmed":
            environment["ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS"] = "confirmed"
        with subprocess.Popen([str(binary), "native", mode, str(bucket.port), bucket.name],
                              cwd=scratch, env=environment, text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            process.commit_events = {}
            process.spans = []
            process.event_lock = threading.Condition()
            process.latest_cut = 0
            process.event_error = []
            process.diagnostics = []

            def read_events():
                while True:
                    payload = receive_datagram(receiver)
                    if payload is None:
                        if process.poll() is not None:
                            return
                        continue
                    timestamp = monotonic_ns()
                    try:
                        if profile and payload.startswith(b"MS106_SPAN "):
                            record_span(payload, process.spans)
                            continue
                        if len(payload) > 128 or not payload.startswith(b"MS106_COMMIT "):
                            raise ValueError("invalid publication event")
                        cut = int(payload.removeprefix(b"MS106_COMMIT ").strip())
                        with process.event_lock:
                            if cut in process.commit_events or len(process.commit_events) >= 1024:
                                raise ValueError("duplicate event or event capacity")
                            process.commit_events[cut] = timestamp
                            process.latest_cut = max(process.latest_cut, cut)
                            process.event_lock.notify_all()
                    except ValueError as error:
                        with process.event_lock:
                            if not process.event_error:
                                process.event_error.append(str(error))
                            process.event_lock.notify_all()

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


def workload(changes, rate):
    # Hold the maximum window duration and the six-update fixture cycle fixed.
    if (changes, rate) not in ((48, 2.5), (48, 5), (96, 5)):
        raise ValueError("unsupported workload or window duration")
    return 1 / rate


def window_baseline(ask, previous, reuse):
    # Both stats and collect already include access and compaction counters.
    return previous if reuse else ask("stats")


def http_rates(wire, seconds, changes):
    result = {}
    for name, counts in wire.items():
        requests = counts["requests"]
        size = counts["request_bytes"] + counts["response_bytes"]
        result[name] = {"requests_per_second": requests / seconds, "bytes_per_second": size / seconds,
                        "requests_per_change": requests / changes, "bytes_per_change": size / changes}
    return result


def run_arm(binary, store, count, repetition, unrelated, decoder=None, capture_root=None,
            decoder_source=None, decoder_build=None, snapshot_rate=10, *, changes=96, rate=5,
            single=False, reuse_stats=False, profile=False, idle=False,
            snapshot_offset_ms=0, snapshot_wait_ms=0):
    read_offset = snapshot_phase(snapshot_rate, snapshot_offset_ms, snapshot_wait_ms)
    read_period = snapshot_period(snapshot_rate)
    offer_period = workload(changes, rate)
    if os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") not in (None, "confirmed"):
        raise ValueError("invalid retry notification option")
    retry_enabled = os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") == "confirmed"
    if reuse_stats and retry_enabled:
        raise ValueError("retry samples need fresh window boundaries")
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
        for index in range(changes):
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
        initial = ([expected(sql, i) for i in range(count)], checks.oracle(sql, 1)[1]["rows"])
        if profile:
            bucket.read_trace = []
        phases = []

        def mark(phase, stats):
            phases.append((phase, monotonic_ns(), stats["wire_operations"], stats["operations_inflight"]))

        mark("initial", bucket.stats())
        with worker(binary, root, bucket, count, "init", profile) as (process, ask):
            start = ask()["ready"]
            verify(sql, ask, count, start)
            baseline = ask("stats")
            mark("startup", bucket.stats())
            if idle:
                time.sleep(2)
                mark("idle", bucket.stats())
            if retry_enabled:
                retry_sample(baseline)
            windows = []
            previous = baseline
            selected = initial
            for window in range(3):
                before = window_baseline(ask, previous, reuse_stats)
                prior = bucket.stats()
                mark("before", prior)
                latencies = []
                raw_latencies = []
                begin = monotonic_seconds()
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
                    for index in range(changes):
                        target = begin + index * offer_period
                        time.sleep(max(0, target - monotonic_seconds()))
                        start_mono, start_wall, start_bracket = clock_pair()
                        transaction_start = start_mono / 1_000_000_000
                        late.append(transaction_start - target)
                        position, xid = source_commit(sql, change(index))
                        with lock:
                            producer_metrics["last_commit_and_wal_lookup_seconds"] = monotonic_seconds() - transaction_start
                            if position in boundaries or any(item[2] == xid for item in boundaries.values()):
                                raise AssertionError("duplicate source transaction")
                            boundaries[position] = (index, transaction_start, xid, start_mono, start_wall, start_bracket)
                            clock_offsets.append(start_wall - start_mono)
                            clock_brackets.append(start_bracket)
                    return position, max(late)

                seen = set()
                snapshot_schedule = []
                batches = []
                dispatches = []
                first_read = next_read = begin + read_offset
                previous_stages = {}
                with ThreadPoolExecutor(1) as pool:
                    producer = pool.submit(produce)
                    while True:
                        time.sleep(max(0, next_read - monotonic_seconds()))
                        actual_start = monotonic_seconds()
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
                        next_read = first_read + len(snapshot_schedule) * read_period
                        last_cut = read_responses[-1][0] if read_responses else start
                        outcome, minimum_cut = wait_for_publication(
                            process, last_cut, actual_start, snapshot_wait_ms)
                        values, orders, previous_stages = read_snapshot(ask, count, single)
                        response_mono, response_wall, response_bracket = clock_pair()
                        dispatch = previous_stages["commands_ns"][0][1]
                        dispatches.append((outcome, dispatch, minimum_cut))
                        previous_stages["poll_outcome"] = outcome
                        previous_stages["poll_to_dispatch_ns"] = dispatch - round(actual_start * 1e9)
                        if profile:
                            batches.append(previous_stages["commands_ns"])
                        clock_offsets.append(response_wall - response_mono)
                        clock_brackets.append(response_bracket)
                        published = values[0]["cut"]
                        if read_responses and published < read_responses[-1][0]:
                            raise AssertionError("snapshot cut regressed")
                        read_responses.append((published, response_wall, response_mono, response_bracket))
                        if published != start and published not in seen:
                            boundary_started = monotonic_seconds()
                            deadline = monotonic_seconds() + 20
                            while True:
                                with lock:
                                    entry = boundaries.get(published)
                                if entry is not None:
                                    break
                                if producer.done() or monotonic_seconds() > deadline:
                                    raise AssertionError("no source transaction for cut")
                                time.sleep(.001)
                            previous_stages["boundary_wait"] = monotonic_seconds() - boundary_started
                            index, _, _, _, _, _ = entry
                            selected = oracle[index]
                            seen.add(published)
                        oracle_started = monotonic_seconds()
                        verify_read(values, orders, published, selected)
                        previous_stages["oracle"] = monotonic_seconds() - oracle_started
                        if producer.done():
                            cut, offer_lateness = producer.result()
                            if published == cut:
                                workload_finished = response_mono / 1_000_000_000
                                break
                        if monotonic_seconds() - begin > 60:
                            raise TimeoutError("producer or publication failed to drain")
                    cut, offer_lateness = producer.result()
                if profile:
                    mark("workload", bucket.stats())
                after = ask("stats")
                steady = bucket.stats()
                mark("steady", steady)
                deadline = monotonic_seconds() + 20
                event_receipts = []
                for position, (_, _, _, start_mono, _, _) in boundaries.items():
                    while True:
                        with process.event_lock:
                            event_time = process.commit_events.get(position)
                        if process.event_error:
                            raise AssertionError(process.event_error[0])
                        if event_time is not None:
                            break
                        if monotonic_seconds() >= deadline:
                            raise AssertionError(f"missing durable publication event {position}")
                        time.sleep(.001)
                    if event_time < start_mono:
                        raise AssertionError("publication event precedes source transaction")
                    duration = (event_time - start_mono) / 1_000_000_000
                    latencies.append(duration)
                    raw_latencies.append((position, duration))
                    event_receipts.append((position, event_time))
                if len(latencies) != changes:
                    raise AssertionError(f"missing source boundaries: {len(latencies)}/{changes}")
                require_latency_samples(boundaries, raw_latencies)
                require_snapshot_schedule(first_read, snapshot_rate, snapshot_schedule)
                elapsed, trace_collection_seconds = workload_and_trace_time(begin, workload_finished, monotonic_seconds())
                postprocess_start = monotonic_seconds()
                xids = [item[2] for item in boundaries.values()]
                xid_values = ",".join(f"('{xid}'::xid)" for xid in xids)
                timestamp_rows = json.loads(sql(f"""
                    SELECT json_agg(json_build_array(x::text,
                        (extract(epoch FROM pg_xact_commit_timestamp(x)) * 1000000)::numeric(30,0)::text))
                    FROM (VALUES {xid_values}) AS tx(x)
                """))
                timestamps = {int(xid): None if micros is None else int(micros) * 1000
                              for xid, micros in timestamp_rows}
                if len(timestamps) != changes or set(timestamps) != set(xids):
                    raise AssertionError("missing or duplicate commit timestamp identity")
                commits = [(position, item[2], timestamps[item[2]]) for position, item in boundaries.items()]
                read_latencies = measured_reads(commits, read_responses, clock_offsets)
                postprocess_seconds = monotonic_seconds() - postprocess_start
                expected_event_cuts.update(boundaries)
                if offer_lateness >= offer_period:
                    raise AssertionError(f"producer missed offer schedule by {offer_lateness}s")
                ask("maintain")
                time.sleep(4)
                settled = ask("collect")
                if retry_enabled:
                    before_retry, after_retry, settled_retry = map(retry_sample, (before, after, settled))
                    delta(before_retry, after_retry)
                    delta(after_retry, settled_retry)
                collected = bucket.stats()
                mark("drain", collected)
                previous = settled
                if (settled["last_compacted"] == before["last_compacted"]
                        or settled["replay_after"] <= before["replay_after"]
                        or collected["sst_deleted"] <= prior["sst_deleted"]):
                    raise AssertionError("missing compaction or physical deletion")
                if settled["objects"] > 32 or settled["bytes"] > 256 * 1024:
                    raise AssertionError("post-drain storage budget")
                windows.append({"window": window, "elapsed_seconds": elapsed,
                                "transactions_per_second": changes / elapsed,
                                "maximum_offer_lateness_seconds": offer_lateness,
                                "read_summary": read_summary(snapshot_schedule, read_responses, event_receipts),
                                "commands_ns": batches if profile else None,
                                "latency_p50": percentile(latencies, .5),
                                "latency_p99": percentile(latencies, .99),
                                "latency_max": max(latencies),
                                "event_latency_samples": raw_latencies,
                                "event_receipt_monotonic_ns": event_receipts,
                                "sampled_snapshot_cut_ids": sorted(seen),
                                "snapshot_schedule": snapshot_schedule,
                                "read_responses": read_responses,
                                "poll_dispatches_ns": dispatches,
                                "polling": polling_summary(start, oracle, event_receipts, snapshot_schedule,
                                                           read_responses, dispatches, read_latencies),
                                "source_clock_samples": [(cut, item[2], item[3], item[4], item[5])
                                                         for cut, item in boundaries.items()],
                                "commit_to_observed_read_ns": read_latencies,
                                "commit_to_observed_read_summary_ns": {
                                    "p50": percentile([row[4] for row in read_latencies], .5),
                                    "p95": percentile([row[4] for row in read_latencies], .95),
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
                windows[-1]["worker_proxy_rates"] = http_rates(windows[-1]["worker_proxy_http"], elapsed, changes)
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
        spans = process.spans
        if profile:
            require_maintenance(spans, phases, changes, reuse_stats)
        bucket.drain()
        cold_before = bucket.stats()
        mark("shutdown", cold_before)
        cold_start = monotonic_seconds()
        with worker(binary, root, bucket, count, "resume") as (process, ask):
            checks.equal(ask()["ready"], cut)
            cold_ready = monotonic_seconds() - cold_start
            cold_stats = ask("stats")
            if retry_enabled:
                retry_sample(cold_stats)
            cold_recovered = bucket.stats()
            mark("cold_recovery", cold_recovered)
            verify(sql, ask, count, cut)
            cold_update = measure_first_cold_update(sql, ask, count)
            next_cut = cold_update["cut"]
            cold_retry = retry_cold_samples(cold_stats, ask("stats")) if retry_enabled else None
            print("quit", file=process.stdin, flush=True)
            checks.equal(process.wait(timeout=20), 0)
        require_event_cuts({next_cut}, process.commit_events)
        bucket.drain()
        cold_after = bucket.stats()
        mark("cold_update_and_shutdown", cold_after)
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
            "snapshot_offset_ms": snapshot_offset_ms, "snapshot_wait_ms": snapshot_wait_ms,
            "transactions": changes * 3, "windows": windows, "source_rate_per_second": rate,
            "single_request": single, "reuse_stats": reuse_stats, "idle_seconds": 2 if idle else 0,
            "monotonic_clock": "CLOCK_MONOTONIC", "phase_ends": phases, "lifecycle_worker_proxy_http": cold_after["wire_operations"],
            "profile": profile_reads(windows, spans, bucket.read_trace, cold_after["wire_operations"])
            if profile else None,
            "final_window_elapsed_seconds": elapsed, "final_window_transactions_per_second": changes / elapsed,
            "maximum_offer_lateness_seconds": max(w["maximum_offer_lateness_seconds"] for w in windows),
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
    parser.add_argument("--probe", action="store_true", help="one arm with five results and no unrelated pairs")
    parser.add_argument("--profile-reads", action="store_true", help="record worker and proxy timing spans")
    parser.add_argument("--single-request", action="store_true", help="use one bounded request per snapshot")
    parser.add_argument("--reuse-stats", action="store_true", help="skip redundant pre-window inventories")
    parser.add_argument("--idle", action="store_true", help="include a two-second idle baseline")
    parser.add_argument("--changes", type=int, choices=(48, 96), default=96)
    parser.add_argument("--source-rate", type=float, choices=(2.5, 5), default=5)
    parser.add_argument("--snapshot-rate", type=int, choices=(5, 10), default=10,
                        help="fixed snapshot batches per second (default 10)")
    parser.add_argument("--snapshot-offset-ms", type=int, default=0, help="delay the first poll within one period")
    parser.add_argument("--snapshot-wait-ms", type=int, default=0, help="wait up to one period for a newer trace")
    parser.add_argument("--compaction-decoder", type=Path,
                        help="enable bounded synchronous capture in a separate instrumented run")
    parser.add_argument("--capture-output", type=Path, help="new directory for persistent per-arm captures")
    parser.add_argument("--decoder-source-commit", help="caller-reported decoder source commit, not verified")
    parser.add_argument("--decoder-build-command", help="caller-reported decoder build command, not verified")
    args = parser.parse_args()
    workload(args.changes, args.source_rate)
    try:
        snapshot_phase(args.snapshot_rate, args.snapshot_offset_ms, args.snapshot_wait_ms)
    except ValueError as error:
        parser.error(str(error))
    arms = [(0, 0, 5)] if args.probe else [
        (rep, extra, count) for rep in range(3) for extra in (0, 8) for count in (1, 2, 5)]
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
                      "fixture": f"{len(arms)} arms, 3 windows of {args.changes} at {args.source_rate}/s",
                      "arms": arms, "profile_reads": args.profile_reads, "single_request": args.single_request,
                      "reuse_stats": args.reuse_stats, "idle": args.idle,
                      "snapshot_rate_per_second": args.snapshot_rate,
                      "snapshot_offset_ms": args.snapshot_offset_ms, "snapshot_wait_ms": args.snapshot_wait_ms,
                      "retry_notifications_enabled": os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") == "confirmed",
                      "compaction_decoder": str(decoder) if decoder else None,
                      "compaction_decoder_sha256": hashlib.sha256(decoder.read_bytes()).hexdigest() if decoder else None,
                      "compaction_capture_scope": "whole arm, including startup and cold handoff; phase attribution unavailable"
                      if decoder else None,
                      "note": "Latency is transaction-start through receipt of the post-durability and feedback "
                      "event, an upper bound from source commit to trace receipt after durable commit. "
                      "It is not client read-response latency. "
                      "It includes event queue, datagram, trace and reader scheduling overhead. The producer runs independently at "
                      f"{args.source_rate}/s; every cut must have one event. Snapshots independently sample complete cuts. "
                      "Commit-to-read uses PostgreSQL track_commit_timestamp and the first completed sampled "
                      "snapshot batch at or beyond each cut. Clock-offset sampling detects observed changes over 10 ms "
                      "but cannot detect a step and reversal between samples. PostgreSQL timestamps have "
                      "microsecond precision; first observed response is not earliest possible visibility. "
                      "Trace-collection duration starts at the last sampled response and includes subsequent "
                      "oracle checks and one stats call. "
                       f"At {args.snapshot_rate} snapshots/s, each issues five result reads; smaller arms repeat sales. "
                       "Snapshot targets start snapshot_offset_ms after the source target. Each poll must start "
                       "less than 100 ms late. The schedule and read_summary include any reader-side wait. "
                       "poll_dispatches_ns records the outcome, first command start and minimum cut from "
                       "the previous snapshot or wake hint. Polling freshness uses first exact matches only. "
                       "Equal rates may coalesce cuts. "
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
                       "entire first worker lifetime, including checks and collection."}), flush=True)
    with silo() as store:
        for repetition, unrelated, count in arms:
            result = run_arm(binary, store, count, repetition, unrelated, decoder, capture_output,
                             args.decoder_source_commit, args.decoder_build_command, args.snapshot_rate,
                             changes=args.changes, rate=args.source_rate, single=args.single_request,
                             reuse_stats=args.reuse_stats, profile=args.profile_reads, idle=args.idle,
                             snapshot_offset_ms=args.snapshot_offset_ms, snapshot_wait_ms=args.snapshot_wait_ms)
            print(json.dumps(result), flush=True)
