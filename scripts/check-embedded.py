#!/usr/bin/env python3
"""Mac MS-105 process regression. Requires native PostgreSQL 18.7 on PATH."""
import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import time
from contextlib import contextmanager


QUERY = (Path(__file__).resolve().parents[1] / "fixtures/w1g/query.sql").read_text().strip().rstrip(";")
SETUP = """
CREATE EXTENSION pg_walinspect;
CREATE TABLE customers(customer_id bigint PRIMARY KEY, region text COLLATE "C" NOT NULL);
CREATE TABLE orders(order_id bigint PRIMARY KEY, customer_id bigint NOT NULL, amount numeric(18,2) NOT NULL);
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders REPLICA IDENTITY FULL;
CREATE PUBLICATION wfpub FOR TABLE customers, orders;
BEGIN;
INSERT INTO customers VALUES (1,'North'), (2,'South');
INSERT INTO orders VALUES (101,1,10), (102,1,20), (103,2,7);
COMMIT;
"""
# MS-100 and WF-10 live replay. C repeats A's payload at a different position.
A = """
UPDATE customers SET region='South' WHERE customer_id=1;
UPDATE orders SET amount=25 WHERE order_id=102;
INSERT INTO orders VALUES (104,2,8);
"""
B = """
UPDATE customers SET region='North' WHERE customer_id=1;
UPDATE orders SET amount=20 WHERE order_id=102;
DELETE FROM orders WHERE order_id=104;
"""
D = "UPDATE orders SET amount=9 WHERE order_id=104;"
SLOT = " FROM pg_replication_slots WHERE slot_name='wfslot' AND invalidation_reason IS NULL"


def equal(actual, expected):
    if json.dumps(actual, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise AssertionError(f"got {actual!r}, expected {expected!r}")


@contextmanager
def postgres(root):
    data = root / "pg"
    env = {"PATH": os.environ["PATH"], "LC_ALL": "C", "TZ": "UTC"}
    ctl = ["pg_ctl", "-D", data, "-w", "-t", "20", "-s"]
    subprocess.run(["initdb", "-D", data, "-U", "postgres", "-A", "trust", "--locale=C", "-E", "UTF8"],
                   env=env, timeout=30, stdout=subprocess.DEVNULL, check=True)
    with (data / "postgresql.conf").open("a") as config:
        config.write(f"""
listen_addresses = ''
unix_socket_directories = '{root}'
port = 5432
wal_level = logical
max_slot_wal_keep_size = '64MB'
wal_sender_timeout = '4s'
autovacuum = off
""")

    def sql(script):
        result = subprocess.run(
            ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", "5432",
             "-U", "postgres", "-d", "postgres"],
            input=script, text=True, env=env, timeout=10, check=True, stdout=subprocess.PIPE)
        return result.stdout.strip()

    try:
        subprocess.run([*ctl, "-l", root / "postgres.log", "start"], env=env, timeout=25, check=True)
        equal(sql("SHOW server_version_num"), "180007")
        sql(SETUP)
        yield sql
    finally:
        if (data / "postmaster.pid").exists():
            subprocess.run([*ctl, "-m", "fast", "stop"], env=env, timeout=25, check=True)


def commit(sql, dml):
    # Observe the actual COMMIT record, independent of CDC and unrelated WAL.
    return int(sql(rf"""
        SELECT pg_current_wal_insert_lsn() AS start \gset
        BEGIN;
        SELECT pg_current_xact_id() AS tx \gset
        {dml}
        COMMIT;
        SELECT end_lsn - '0/0' FROM pg_get_wal_records_info(:'start', pg_current_wal_flush_lsn())
        WHERE xid=:'tx' AND resource_manager='Transaction' AND record_type='COMMIT';
    """))


def oracle(sql, cut, frozen=None):
    sales = json.loads(sql(f"""
        SELECT coalesce(json_agg(json_build_array(region,order_count,
                   CASE WHEN pg_typeof(order_count)='bigint'::regtype
                         AND pg_typeof(revenue)='numeric'::regtype AND scale(revenue)=2
                        THEN (revenue*100)::numeric(30,0)::text END)
                        ORDER BY region), '[]') FROM ({QUERY}) AS original
    """))
    if frozen is None:
        rows = json.loads(sql("""
            SELECT coalesce(json_agg(json_build_array(order_id,(amount*100)::bigint,
                            (amount::numeric(4,2)*100)::bigint) ORDER BY order_id), '[]') FROM orders
        """))
        frozen = {"cut": cut, "failed": None, "rows": rows, "definition": 1,
                  "status": "active", "error_code": None}
    return {"cut": cut, "definition": 1, "status": "active", "rows": sales}, frozen


def confirmed(sql):
    return int(sql("SELECT confirmed_flush_lsn - '0/0'" + SLOT))


def drain(sql, cut):
    deadline = time.monotonic() + 5
    while True:
        got = confirmed(sql)
        if got >= cut or time.monotonic() >= deadline:
            equal(got, cut)
            return
        time.sleep(0.01)


def line(pipe):
    signal.alarm(10)
    try:
        message = pipe.readline(65536)
    finally:
        signal.alarm(0)
    if not message.endswith("\n"):
        raise RuntimeError(f"missing or truncated response {message!r}")
    return message.rstrip("\n")


def timeout(*_):
    raise TimeoutError("candidate response deadline")


@contextmanager
def process(binary, root, fault=None, diagnostics=None):
    store = root / "store"
    env = {"ROCKSTREAM_PG_SOCKET": str(root)}
    if fault:
        env["ROCKSTREAM_EMBEDDED_FAULT"] = fault
    crash = fault in ("before", "after", "pending")
    mode = "resume" if store.exists() else "init"
    with subprocess.Popen([binary, "embedded", mode, store], env=env, text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE if fault else diagnostics) as child:

        def ask(command=None):
            if command:
                print(command, file=child.stdin, flush=True)
            return json.loads(line(child.stdout))

        try:
            yield ask, child.stderr
            if crash:
                child.kill()
            else:
                print("quit", file=child.stdin, flush=True)
            # wait4 returns this child's actual peak RSS (bytes on Darwin).
            signal.alarm(10)
            try:
                _, status, usage = os.wait4(child.pid, 0)
                child.returncode = os.waitstatus_to_exitcode(status)
            finally:
                signal.alarm(0)
            equal(child.returncode, -signal.SIGKILL if crash else 0)
            print("exit", fault or "normal", "peak_rss_bytes", usage.ru_maxrss)
        except BaseException:
            child.kill()
            if child.stderr:
                print(child.stderr.read(4096))
            raise


def check(ask, expected):
    sales, orders = expected
    equal(ask("sales"), sales)
    if orders["failed"] is not None:
        equal(ask("orders"), {"error": "quarantined"})
        equal(ask("orders stale"), orders)
    else:
        equal(ask("orders"), orders)


def keepalive(sql, stderr, cut):
    pid, last = map(int, sql("""
        SELECT pid,(extract(epoch from reply_time)*1000000)::bigint
        FROM pg_stat_replication WHERE pid=(SELECT active_pid
            FROM pg_replication_slots WHERE slot_name='wfslot')
    """).split("|"))
    for _ in range(2):
        equal(line(stderr), f"KEEPALIVE {cut}")
        # Read the sender's view of all three feedback positions, including
        # write/apply which confirmed_flush_lsn alone cannot establish.
        status = sql("""
            SELECT pid,write_lsn-'0/0',flush_lsn-'0/0',replay_lsn-'0/0',
                   (extract(epoch from reply_time)*1000000)::bigint
            FROM pg_stat_replication WHERE pid=(SELECT active_pid
                FROM pg_replication_slots WHERE slot_name='wfslot')
        """)
        actual_pid, write, flush, apply, stamp = map(int, status.split("|"))
        equal(actual_pid, pid)
        equal((write, flush, apply, confirmed(sql)), (cut,) * 4)
        if stamp <= last:
            raise AssertionError("no new feedback")
        last = stamp


def live(binary, root, sql):
    with process(binary, root, "snapshot") as (ask, stderr):
        equal(line(stderr), "HIT snapshot")
        seed = confirmed(sql)
        initial = oracle(sql, seed)
        equal(initial[0]["rows"], [["North", 2, "3000"], ["South", 1, "700"]])
        a = commit(sql, A)
        equal(ask("continue"), {"ready": seed})
        drain(sql, a)
        moved = oracle(sql, a)
        equal(moved[0]["rows"], [["South", 4, "5000"]])
        check(ask, moved)
        equal(ask("begin"), {"ok": True})
        b = commit(sql, B)
        drain(sql, b)
        check(ask, moved)
        equal(ask("end"), {"ok": True})
        restored = oracle(sql, b)
        equal(restored[0]["rows"], initial[0]["rows"])
        check(ask, restored)
        c = commit(sql, A)
        drain(sql, c)
        check(ask, oracle(sql, c))
        d = commit(sql, D)
        drain(sql, d)
        check(ask, oracle(sql, d))
        if not seed < a < b < c < d:
            raise AssertionError("source cut order")
        print("S A B C D", seed, a, b, c, d)
    return d


def recovery(binary, root, sql, cut):
    for fault in ("before", "after", "pending"):
        with process(binary, root, fault) as (ask, stderr):
            equal(ask(), {"ready": cut})
            new = commit(sql, "UPDATE orders SET amount=amount+1 WHERE order_id=104;")
            equal(line(stderr), "HIT " + fault)
            if fault == "pending":
                keepalive(sql, stderr, cut)
            equal(confirmed(sql), cut)
        equal(confirmed(sql), cut)
        with process(binary, root) as (ask, _):
            equal(ask(), {"ready": new if fault == "after" else cut})
            drain(sql, new)
            check(ask, oracle(sql, new))
            cut = commit(sql, """
                UPDATE customers SET region=CASE region WHEN 'South' THEN 'East' ELSE 'South' END
                WHERE customer_id=2;
            """)
            drain(sql, cut)
            check(ask, oracle(sql, cut))
    return cut


def reject(binary, root, reason):
    result = subprocess.run([binary, "embedded", "resume", root / "store"],
                            env={"ROCKSTREAM_PG_SOCKET": str(root)}, timeout=10,
                            input="", capture_output=True, text=True)
    if result.returncode <= 0 or result.stdout or reason not in result.stderr:
        raise AssertionError(f"expected rejection {reason}: {result}")


def churn(ask, root, sql, frozen):
    for window in range(3):
        start = time.monotonic()
        previous = ask("stats")
        disk_peak = wal_peak = 0
        for n in range(96):
            # Request a source restart point before the drain transaction.
            if n == 95:
                sql("CHECKPOINT")
            cut = commit(sql, """
                UPDATE customers SET region=CASE region WHEN 'South' THEN 'West' ELSE 'South' END
                WHERE customer_id=1;
                UPDATE orders SET amount=51-amount WHERE order_id=102;
            """)
            drain(sql, cut)
            check(ask, oracle(sql, cut, frozen))
            stats = ask("stats")
            equal((stats["floor"], stats["cut"], stats["receipts"]), (cut, cut, 1))
            equal(stats["queued"], 0)
            disk = sum(f.stat().st_blocks * 512 for f in (root / "store").iterdir())
            disk_peak = max(disk_peak, disk)
            wal_peak = max(wal_peak, stats["wal"])
        rate = 96 / (time.monotonic() - start)
        lag = int(sql("SELECT pg_current_wal_insert_lsn()-restart_lsn" + SLOT))
        if not 0 <= lag <= 1024 * 1024:
            raise AssertionError(f"source restart lag after drain: {lag}")
        print("window", window, "tx/s including oracle", round(rate, 2),
              "sampled_peak_allocated_bytes", disk_peak, "sampled_peak_wal_bytes", wal_peak,
              "source_restart_lag", lag, "drained", stats)
        if (stats["checkpoints"] <= previous["checkpoints"] or stats["wal"] >= 256 * 1024
                or stats["pages"] - stats["free"] != previous["pages"] - previous["free"]):
            raise AssertionError(f"no checkpoint or growing live state: {previous} -> {stats}")
    return cut


@contextmanager
def full_pipe():
    # Regression for a requested keepalive blocking reader expiry on stderr.
    read, write = os.pipe()
    try:
        os.set_blocking(write, False)
        try:
            while os.write(write, b"x" * 4096):
                pass
        except BlockingIOError:
            pass
        os.set_blocking(write, True)
        yield write
    finally:
        os.close(read)
        os.close(write)


def groups(binary, root, sql, cut):
    # Queue a deterministic group error and its reversal before reconnect.
    _, good = oracle(sql, cut)
    failed = commit(sql, """
        UPDATE orders SET amount=17 WHERE order_id=101;
        UPDATE orders SET amount=100 WHERE order_id=102;
    """)
    sql("""DO $$ BEGIN
               PERFORM amount::numeric(4,2) FROM orders;
               RAISE EXCEPTION 'expected 22003';
           EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;""")
    frozen = dict(good, failed=failed, status="quarantined", error_code="22003")
    reversed_cut = commit(sql, "UPDATE orders SET amount=11 WHERE order_id=102;")
    with full_pipe() as pipe, process(binary, root, diagnostics=pipe) as (ask, _):
        equal(ask(), {"ready": cut})
        drain(sql, reversed_cut)
        check(ask, oracle(sql, reversed_cut, frozen))
        reject(binary, root, "owner busy")
        attempt = subprocess.run([binary, "embedded", "init", root / "store"],
                                 env={"ROCKSTREAM_PG_SOCKET": str(root)},
                                 timeout=10, input="", capture_output=True, text=True)
        equal(attempt.returncode, 1)
        equal(attempt.stdout, "")
        equal(ask("begin"), {"ok": True})
        time.sleep(2.5)
        equal(ask("sales"), {"error": "expired"})
        equal(ask("end"), {"error": "expired"})
        cut = churn(ask, root, sql, frozen)
    with process(binary, root) as (ask, _):
        equal(ask(), {"ready": cut})
        check(ask, oracle(sql, cut, frozen))
        new = commit(sql, "DELETE FROM customers WHERE customer_id=1;")
        drain(sql, new)
        check(ask, oracle(sql, new, frozen))
    sql("DROP PUBLICATION wfpub; CREATE PUBLICATION wfpub FOR TABLE customers,orders;")
    reject(binary, root, "source continuity")
    equal(confirmed(sql), new)


def continuation(binary, root, sql):
    # WF-12 history pair. The unmatched order is invisible to sales. Only
    # the first of two equal publications must respond to customer 8.
    with process(binary, root) as (ask, _):
        seed = ask()["ready"]
        equal(seed, confirmed(sql))
        check(ask, oracle(sql, seed))
        cut = commit(sql, "INSERT INTO orders VALUES (105,8,8);")
        drain(sql, cut)
        before = oracle(sql, cut)
        check(ask, before)
    for customer in (8, 9):
        with process(binary, root) as (ask, _):
            equal(ask(), {"ready": cut})
            expected = oracle(sql, cut)
            for result, prior in zip(expected, before):
                equal(result["rows"], prior["rows"])
            check(ask, expected)
            cut = commit(sql, "INSERT INTO customers VALUES (8,'New');")
            drain(sql, cut)
            expected = oracle(sql, cut)
            equal(["New", 1, "800"] in expected[0]["rows"], customer == 8)
            check(ask, expected)
            if customer == 8:
                cut = commit(sql, """
                    DELETE FROM customers WHERE customer_id=8;
                    UPDATE orders SET customer_id=9 WHERE order_id=105;
                """)
                drain(sql, cut)
            else:
                equal(ask("begin"), {"ok": True})
                cut = commit(sql, "UPDATE orders SET amount=100 WHERE order_id=102;")
                drain(sql, cut)
                equal(ask("orders"), {"error": "expired"})
                equal(ask("end"), {"error": "expired"})
                equal(ask("orders"), {"error": "quarantined"})

    # B exceeds the source limit. C cannot overtake it, even on reopen.
    commit(sql, "INSERT INTO orders SELECT n,1,1 FROM generate_series(200,232) n;")
    commit(sql, "UPDATE orders SET amount=12 WHERE order_id=101;")
    for _ in range(2):
        with subprocess.Popen([binary, "embedded", "resume", root / "store"],
                              env={"ROCKSTREAM_PG_SOCKET": str(root)}, text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as child:
            try:
                equal(child.wait(timeout=10), 1)
                if "transaction mutation limit" not in child.stderr.read():
                    raise AssertionError("expected input limit")
            finally:
                if child.poll() is None:
                    child.kill()
        equal(confirmed(sql), cut)
        # Let the independent reader recover any WAL on a private copy only.
        with tempfile.TemporaryDirectory(dir=root) as copy:
            for name in ("state.sqlite", "state.sqlite-wal"):
                original = root / "store" / name
                if original.exists():
                    shutil.copyfile(original, Path(copy) / name)
            db = sqlite3.connect(f"file:{copy}/state.sqlite?mode=rw", uri=True)
            try:
                equal(db.execute("SELECT cut FROM head").fetchall(), [(cut,)])
            finally:
                db.close()
    sql("SELECT pg_replication_slot_advance('wfslot', pg_current_wal_flush_lsn())")
    if confirmed(sql) <= cut:
        raise AssertionError("slot-ahead control did not fire")
    reject(binary, root, "slot active, unavailable or ahead")
    print("equal-output recovery, rejection barrier and slot-ahead refusal passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    binary = parser.parse_args().binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, timeout)
    with tempfile.TemporaryDirectory(dir="/private/tmp") as name:
        root = Path(name)
        with postgres(root) as sql:
            continuation(binary, root, sql)
    with tempfile.TemporaryDirectory(dir="/private/tmp") as name:
        root = Path(name)
        with postgres(root) as sql:
            cut = live(binary, root, sql)
            cut = recovery(binary, root, sql, cut)
            groups(binary, root, sql, cut)
    print("MS-105 process checks passed")
