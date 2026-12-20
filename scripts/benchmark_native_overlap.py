"""Shared helpers for the bounded native overlap comparison."""
import argparse
import hashlib
import importlib.util
import json
import math
import os
import platform
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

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


def expected(sql, index):
    """Execute the independent SQL definition and return sorted typed rows."""
    query = RESULTS[index]
    fields = ("region, n, (amount * 100)::numeric(30,0)::text",
              "region, n", "region, (amount * 100)::numeric(30,0)::text",
              "region, n", "region, (amount * 100)::numeric(30,0)::text")[index]
    aliases = ("region,n,amount", "region,n", "region,amount", "region,n", "region,amount")[index]
    return json.loads(sql(f"""
        SELECT coalesce(json_agg(json_build_array({fields}) ORDER BY region), '[]')
        FROM ({query}) AS expected({aliases})
    """))


def delta(before, after):
    """Subtract operation snapshots without treating a missing operation as a failure."""
    result = {}
    for operation, counters in after.items():
        previous = before.get(operation, {})
        result[operation] = {name: value - previous.get(name, 0) for name, value in counters.items()}
        if any(value < 0 for value in result[operation].values()):
            raise ValueError("operation counters regressed")
    if set(before) - set(after):
        raise ValueError("operation disappeared")
    return result


def percentile(samples, probability):
    if not samples or not 0 < probability <= 1:
        raise ValueError("invalid percentile")
    return sorted(samples)[math.ceil(len(samples) * probability) - 1]


def class_delta(before, after):
    if set(before) - set(after):
        raise ValueError("object class disappeared")
    return {name: delta(before.get(name, {}), operations) for name, operations in after.items()}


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
    with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
        environment = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_PG_SOCKET": str(root),
                       "ROCKSTREAM_NATIVE_EXCLUSIVE": "confirmed",
                       "ROCKSTREAM_NATIVE_RESULTS": str(count)}
        with subprocess.Popen([str(binary), "native", mode, str(bucket.port), bucket.name],
                              cwd=scratch, env=environment, text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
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
                if process.returncode and process.stderr:
                    print(process.stderr.read(4096), file=sys.stderr)


def verify(sql, ask, count, cut):
    for index in range(count):
        actual = ask("sales" if index == 0 else f"r{index + 1}")
        if actual["cut"] != cut or actual["status"] != "active":
            raise AssertionError(f"wrong publication boundary {actual}")
        checks.equal(actual["rows"], expected(sql, index))
    checks.equal(ask("orders"), checks.oracle(sql, cut)[1])

def change(index):
    amount = (-100, 0, 100)[index % 3]
    return f"""
        UPDATE customers SET region=CASE region WHEN 'North' THEN 'West' ELSE 'North' END
        WHERE customer_id=1;
        UPDATE orders SET amount={amount}/100.0 WHERE order_id=102;
        DELETE FROM orders WHERE order_id=103;
        INSERT INTO orders VALUES (103,2,7);
    """


def run_arm(binary, store, count, repetition, unrelated):
    with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
          checks.postgres(Path(name)) as (sql, _)):
        root = Path(name)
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
        with worker(binary, root, bucket, count, "init") as (process, ask):
            start = ask()["ready"]
            verify(sql, ask, count, start)
            baseline = ask("stats")
            windows = []
            for window in range(3):
                before = ask("stats")
                prior = bucket.stats()
                latencies = []
                begin = time.monotonic()
                cut = start
                lock = threading.Lock()
                boundaries = {}
                def produce(begin=begin, lock=lock, boundaries=boundaries):
                    late = []
                    for index in range(96):
                        target = begin + index / 5
                        time.sleep(max(0, target - time.monotonic()))
                        transaction_start = time.monotonic()
                        late.append(transaction_start - target)
                        position = checks.commit(sql, change(index))
                        with lock:
                            boundaries[position] = (index, transaction_start)
                    return position, max(late)

                seen = set()
                next_read = begin
                with ThreadPoolExecutor(1) as pool:
                    producer = pool.submit(produce)
                    while len(seen) < 96:
                        time.sleep(max(0, next_read - time.monotonic()))
                        if time.monotonic() - next_read >= .1:
                            raise AssertionError("snapshot read schedule missed")
                        next_read += .1
                        checks.equal(ask("begin"), {"ok": True})
                        values = [ask("sales" if i == 0 else f"r{i + 1}") for i in range(count)]
                        padding = [ask("sales") for _ in range(5 - count)]
                        for value in padding:
                            checks.equal(value, values[0])
                        orders = ask("orders")
                        checks.equal(ask("end"), {"ok": True})
                        observed = time.monotonic()
                        published = values[0]["cut"]
                        if published != start and published not in seen:
                            deadline = time.monotonic() + 20
                            while True:
                                with lock:
                                    entry = boundaries.get(published)
                                if entry is not None:
                                    break
                                if producer.done() or time.monotonic() > deadline:
                                    raise AssertionError("no source transaction for cut")
                                time.sleep(.001)
                            index, transaction_start = entry
                            rows, order_rows = oracle[index]
                            for i, value in enumerate(values):
                                if value["cut"] != published or value["status"] != "active":
                                    raise AssertionError("unmatched snapshot")
                                checks.equal(value["rows"], rows[i])
                            checks.equal(orders["cut"], published)
                            checks.equal(orders["rows"], order_rows)
                            seen.add(published)
                            latencies.append(observed - transaction_start)
                        if producer.done():
                            cut, offer_lateness = producer.result()
                            if published == cut:
                                break
                        if time.monotonic() - begin > 60:
                            raise TimeoutError("producer or publication failed to drain")
                    cut, offer_lateness = producer.result()
                if len(seen) != 96:
                    raise AssertionError(f"latency observation missed cuts: {len(seen)}/96")
                if offer_lateness >= .2:
                    raise AssertionError(f"producer missed offer schedule by {offer_lateness}s")
                elapsed = time.monotonic() - begin
                after = ask("stats")
                steady = bucket.stats()
                ask("maintain")
                time.sleep(4)
                settled = ask("collect")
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
                                "access": access_delta(before["access"], after["access"]),
                                "operations": delta(prior["operations"], steady["operations"]),
                                "operations_by_class": class_delta(prior["operations_by_class"],
                                                                   steady["operations_by_class"]),
                                "admin_operations": delta(steady["operations"], collected["operations"]),
                                "admin_operations_by_class": class_delta(steady["operations_by_class"],
                                                                         collected["operations_by_class"]),
                                "phase_boundary_inflight": [prior["operations_inflight"],
                                                            steady["operations_inflight"],
                                                            collected["operations_inflight"]],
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
        bucket.drain()
        cold_before = bucket.stats()
        cold_start = time.monotonic()
        with worker(binary, root, bucket, count, "resume") as (process, ask):
            checks.equal(ask()["ready"], cut)
            cold_ready = time.monotonic() - cold_start
            cold_stats = ask("stats")
            cold_recovered = bucket.stats()
            verify(sql, ask, count, cut)
            next_cut = checks.commit(sql, """
                INSERT INTO customers VALUES (8,'New');
                UPDATE orders SET amount=1 WHERE order_id=105;
            """)
            checks.drain(sql, next_cut)
            verify(sql, ask, count, next_cut)
            print("quit", file=process.stdin, flush=True)
            checks.equal(process.wait(timeout=20), 0)
        bucket.drain()
        cold_after = bucket.stats()
        return {
            "results": count, "repetition": repetition, "unrelated_pairs": unrelated,
            "transactions": 288, "windows": windows,
            "final_window_elapsed_seconds": elapsed, "final_window_transactions_per_second": 96 / elapsed,
            "maximum_offer_lateness_seconds": offer_lateness,
            "latency_upper_seconds": {"p50": percentile(latencies, .5), "p99": percentile(latencies, .99),
                                      "max": max(latencies)},
            "worker_cpu_seconds": usage.ru_utime + usage.ru_stime,
            "peak_rss_bytes_darwin": usage.ru_maxrss,
            "state_counters_start": baseline, "state_counters_end": after,
            "final_window_steady_operations": delta(prior["operations"], steady["operations"]),
            "final_window_admin_operations": delta(steady["operations"], collected["operations"]),
            "cold_recovery_operations": delta(cold_before["operations"], cold_recovered["operations"]),
            "cold_recovery_operations_by_class": class_delta(cold_before["operations_by_class"],
                                                              cold_recovered["operations_by_class"]),
            "cold_check_and_update_operations": delta(cold_recovered["operations"], cold_after["operations"]),
            "cold_check_and_update_operations_by_class": class_delta(cold_recovered["operations_by_class"],
                                                                      cold_after["operations_by_class"]),
            "phase_boundary_inflight": [prior["operations_inflight"], steady["operations_inflight"],
                                        collected["operations_inflight"], cold_before["operations_inflight"],
                                        cold_recovered["operations_inflight"], cold_after["operations_inflight"]],
            "cold_ready_seconds": cold_ready, "cold_access": cold_stats["access"], "settled_state": settled,
            "peak_objects": collected["peak_count"], "peak_bytes": collected["peak_bytes"],
            "settled_objects": collected["live_count"], "settled_bytes": collected["live_bytes"],
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, checks.timeout)
    print(json.dumps({"binary": str(binary), "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                      "platform": platform.platform(), "python": platform.python_version(),
                      "postgresql": subprocess.check_output(["pg_config", "--version"], text=True).strip(),
                      "fixture": "3 repetitions, 0/8 unrelated pairs, 1/2/5 results, 3 windows of 96 at 5/s",
                      "note": "Latency is transaction-start through a complete snapshot read, including "
                      "polling. The producer runs independently at 5/s; all cuts must be observed. "
                       "At 10 snapshots/s, each issues five result reads; smaller arms repeat sales. "
                      "Steady operations include continuous maintenance "
                       "and result reads. Admin phase includes maintenance. Cold recovery phase "
                       "includes one stats request. Counters cover complete "
                       "proxy requests and upstream response bodies, including responses whose "
                       "client may have disconnected. No HTTP header bytes. "
                       "Completed operations are charged to their completion phase; concurrent "
                       "operations may cross phase boundaries. Partial uploads are excluded. "
                       "Object classes reflect paths, not causal task identity; lists and mixed "
                       "deletes remain shared or unclassified. "
                       "Object-store retries are configured to zero at client and SlateDB layers. "
                       "One initial LIST 503 negative control observed no retry; other calls "
                       "and maintenance reschedules are not independently classified. CPU and RSS cover the "
                       "entire first worker lifetime, including checks and collection."}))
    with silo() as store:
        for repetition in range(3):
            for unrelated in (0, 8):
                for count in (1, 2, 5):
                    print(json.dumps(run_arm(binary, store, count, repetition, unrelated)), flush=True)
