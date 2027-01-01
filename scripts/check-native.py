"""Mac MS-105 process regression. Requires native PostgreSQL 18.7 on PATH."""
# Adapted from the #685 real PostgreSQL oracle and process harness at f436254e.
import argparse
import json
import os
import resource
import select
import signal
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from native_silo import silo

ROOT = Path(__file__).resolve().parents[1]
QUERY = (ROOT / "fixtures/w1g/query.sql").read_text().strip().rstrip(";")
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


def bound_pg_file_size():
    cap = 64 << 20
    resource.setrlimit(resource.RLIMIT_FSIZE, (cap, cap))


def equal(actual, expected):
    if json.dumps(actual, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise AssertionError(f"got {actual!r}, expected {expected!r}")


@contextmanager
def postgres(root, separate_admin=False, bounded=False, *, timestamps=False, on_failure=None):
    data = root / "pg"
    env = {"PATH": os.environ["PATH"], "LC_ALL": "C", "TZ": "UTC"}
    ctl = ["pg_ctl", "-D", data, "-w", "-t", "20", "-s"]
    bootstrap = "fixture_admin" if separate_admin else "postgres"
    subprocess.run(["initdb", "-D", data, "-U", bootstrap, "-A", "trust", "--locale=C", "-E", "UTF8"],
                   env=env, timeout=30, stdout=subprocess.DEVNULL, check=True,
                   preexec_fn=bound_pg_file_size if bounded else None)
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
        if timestamps:
            config.write("track_commit_timestamp = on\n")
        if bounded:
            config.write("""
max_connections = 16
max_replication_slots = 4
max_wal_senders = 4
max_worker_processes = 4
max_parallel_workers = 2
shared_buffers = '32MB'
temp_file_limit = '64MB'
max_wal_size = '128MB'
log_temp_files = -1
""")

    def sql(script):
        result = subprocess.run(
            ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", "5432",
             "-U", "postgres", "-d", "postgres"],
            input=script, text=True, env=env, timeout=10, check=True, stdout=subprocess.PIPE)
        return result.stdout.strip()

    try:
        subprocess.run([*ctl, "-l", root / "postgres.log", "start"], env=env, timeout=25, check=True,
                       preexec_fn=bound_pg_file_size if bounded else None)
        if separate_admin:
            subprocess.run(["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", root, "-p", "5432",
                            "-U", bootstrap, "-d", "postgres", "-c", "CREATE ROLE postgres SUPERUSER LOGIN"],
                           env=env, timeout=10, check=True)
        equal(sql("SHOW server_version_num"), "180007")
        sql(SETUP)

        def restart():
            subprocess.run([*ctl, "-m", "fast", "-l", root / "postgres.log", "restart"],
                           env=env, timeout=45, check=True,
                           preexec_fn=bound_pg_file_size if bounded else None)

        yield sql, restart
    except BaseException as error:
        if on_failure is not None:
            on_failure(error)
        raise
    finally:
        if (data / "postmaster.pid").exists():
            subprocess.run([*ctl, "-m", "fast", "stop"], env=env, timeout=25, check=True,
                           preexec_fn=bound_pg_file_size if bounded else None)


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


SALES_SQL = f"""
    SELECT coalesce(json_agg(json_build_array(region,order_count,
               CASE WHEN pg_typeof(order_count)='bigint'::regtype
                     AND pg_typeof(revenue)='numeric'::regtype AND scale(revenue)=2
                    THEN (revenue*100)::numeric(30,0)::text END)
                    ORDER BY region), '[]') FROM ({QUERY}) AS original
"""
ORDERS_SQL = """
    SELECT coalesce(json_agg(json_build_array(order_id,(amount*100)::bigint,
                    (amount::numeric(4,2)*100)::bigint) ORDER BY order_id), '[]') FROM orders
"""
CONFIRMED_SQL = "SELECT confirmed_flush_lsn - '0/0'" + SLOT


def active_orders(cut, rows):
    return {"cut": cut, "failed": None, "rows": rows, "definition": 1,
            "status": "active", "error_code": None}


def active_sales(cut, rows):
    return {"cut": cut, "definition": 1, "status": "active", "rows": rows}


def oracle(sql, cut, frozen=None):
    sales = active_sales(cut, json.loads(sql(SALES_SQL)))
    if frozen is None:
        frozen = active_orders(cut, json.loads(sql(ORDERS_SQL)))
    return sales, frozen


def confirmed(sql):
    return int(sql(CONFIRMED_SQL))


def drain(sql, cut):
    deadline = time.monotonic() + 5
    while True:
        got = confirmed(sql)
        if got >= cut or time.monotonic() >= deadline:
            equal(got, cut)
            return
        time.sleep(0.01)


def line(pipe, on_response=None):
    signal.alarm(20)
    try:
        message = pipe.readline(65536)
    finally:
        signal.alarm(0)
    if on_response is not None:
        on_response(message)
    if not message.endswith("\n"):
        if on_response is not None:
            raise RuntimeError("missing or truncated response")
        raise RuntimeError(f"missing or truncated response {message!r}")
    return message.rstrip("\n")


def timeout(*_):
    raise TimeoutError("candidate response deadline")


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
            SELECT pid,sent_lsn-'0/0',write_lsn-'0/0',flush_lsn-'0/0',replay_lsn-'0/0',
                   (extract(epoch from reply_time)*1000000)::bigint
            FROM pg_stat_replication WHERE pid=(SELECT active_pid
                FROM pg_replication_slots WHERE slot_name='wfslot')
        """)
        actual_pid, sent, write, flush, apply, stamp = map(int, status.split("|"))
        equal(actual_pid, pid)
        equal((write, flush, apply, confirmed(sql)), (cut,) * 4)
        if stamp <= last or sent <= cut:
            raise AssertionError("no new feedback with queued work")
        print("requested reply pid sent write flush apply time_us", status)
        last = stamp


@contextmanager
def full_pipe():
    # Exercise a client that never drains the output or diagnostic pipe.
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


class Run:
    def __init__(self, binary, root, sql, bucket):
        self.binary, self.root, self.sql, self.bucket = binary, root, sql, bucket

    def seed(self):
        cut = confirmed(self.sql)
        self.source = self.sql(f"""
            SELECT concat_ws(':', system_identifier, timeline_id, 'postgres', d.oid,
                      'wfpub', p.oid, 'customers'::regclass::oid, 'orders'::regclass::oid,
                      'wfslot', {cut})
            FROM pg_control_system(), pg_control_checkpoint(), pg_database d, pg_publication p
            WHERE d.datname=current_database() AND p.pubname='wfpub'
        """)
        self.cuts = [cut]
        return cut

    def change(self, dml):
        cut = commit(self.sql, dml)
        if cut <= self.cuts[-1]:
            raise AssertionError("source cut order")
        self.cuts.append(cut)
        return cut

    def check_pressure(self, ask, cut):
        check(ask, oracle(self.sql, cut))

    @contextmanager
    def worker(self, mode, fault=None, exclusive=True, diagnostics=subprocess.PIPE,
               output=subprocess.PIPE):
        # PI-01. No files, home, caches or spill shared between invocations.
        with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
            env = {"HOME": scratch, "TMPDIR": scratch}
            if not mode.startswith("inspect"):
                env["ROCKSTREAM_PG_SOCKET"] = str(self.root)
            if exclusive:
                env["ROCKSTREAM_NATIVE_EXCLUSIVE"] = "confirmed"
            if fault:
                env["ROCKSTREAM_NATIVE_FAULT"] = fault
            cmd = [self.binary, "native", mode, str(self.bucket.port), self.bucket.name]
            with subprocess.Popen(cmd, cwd=scratch, env=env, text=True, stdin=subprocess.PIPE,
                                  stdout=output, stderr=diagnostics) as child:
                try:
                    yield child
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=5)
                    if child.returncode and child.stderr and not child.stderr.closed:
                        print(child.stderr.read(4096), end="")

    @contextmanager
    def process(self, mode="resume", fault=None, kill=False, diagnostics=subprocess.PIPE,
                error=None, delayed=False, list_failure=False):
        start = time.monotonic()
        with self.worker(mode, fault, diagnostics=diagnostics) as child:
            captured_stderr = []
            def ask(command=None):
                if command:
                    print(command, file=child.stdin, flush=True)
                body=line(child.stdout, getattr(self, "ms151_response_observer", None))
                if getattr(self,"case",None)=="ms140":
                    self.wire_bytes=(len(command.encode())+1 if command else 0,len(body.encode())+1)
                return json.loads(body)

            if list_failure:
                deadline = time.monotonic() + 10
                while True:
                    ready, _, _ = select.select([child.stderr], [], [], max(0, deadline - time.monotonic()))
                    if not ready:
                        raise AssertionError("startup collector fault gate did not arrive")
                    line_text = child.stderr.readline()
                    if not line_text:
                        raise AssertionError("worker exited before startup collector fault gate")
                    captured_stderr.append(line_text)
                    if sum(map(len, captured_stderr)) > 64 << 10:
                        raise AssertionError("startup collector diagnostics exceeded limit")
                    if "HIT startup-collect-" in line_text:
                        self.list_failure_site = line_text.strip().split("HIT ", 1)[1]
                        self.bucket.arm("list503")
                        break

            yield ask, child
            if kill:
                child.kill()
            elif not error:
                print("quit", file=child.stdin, flush=True)
            signal.alarm(20)
            try:
                _, status, usage = os.wait4(child.pid, 0)
                child.returncode = os.waitstatus_to_exitcode(status)
            finally:
                signal.alarm(0)
            equal(child.returncode, -signal.SIGKILL if kill else 1 if error else 0)
            if error:
                reason = "".join(captured_stderr) + child.stderr.read(4096)
                if error not in reason:
                    raise AssertionError(f"expected {error!r}, got {reason!r}")
            # Darwin reports ru_maxrss in bytes.
            print("exit", mode, fault or error or "normal", "peak_rss_bytes", usage.ru_maxrss,
                  "cpu_s", round(usage.ru_utime + usage.ru_stime, 3),
                  "elapsed_s", round(time.monotonic() - start, 3))
            if not 0 < usage.ru_maxrss <= 384 * 1024**2:
                raise AssertionError("worker consumed 128 MiB recovery reserve")
        if not delayed:
            self.drain()

    def drain(self):
        self.bucket.drain()
        deadline = time.monotonic() + 2
        while self.sql("SELECT count(*) FROM pg_stat_activity WHERE application_name='rockstream'") != "0":
            if time.monotonic() >= deadline:
                raise AssertionError("prior source session not excluded")
            time.sleep(0.01)

    def reject(self, reason, mode="resume", exclusive=True):
        with self.worker(mode, exclusive=exclusive) as child:
            output, err = child.communicate("", timeout=20)
            equal(child.returncode, 1)
            equal(output, "")
            if reason not in err:
                raise AssertionError(f"expected {reason!r}, got {err!r}")

    def inspect(self, expected, stale=False):
        sales, orders = expected
        cut = sales["cut"]
        start = time.monotonic()
        with self.worker("inspect-stale" if stale else "inspect") as child:
            result = json.loads(line(child.stdout))
            equal(child.wait(timeout=20), 0)
            equal(child.stdout.read(), "")
        equal(result, {"sales": sales, "cut": cut, "source": self.source,
                       "orders": orders if stale or orders["failed"] is None else {"error": "quarantined"},
                       "sequence": self.cuts.index(cut) + 1})
        elapsed = time.monotonic() - start
        if elapsed > 20:
            raise AssertionError("empty-worker recovery deadline")
        print("cold", cut, "seconds_to_result", round(elapsed, 3))
        self.drain()
        if orders["failed"] is not None and not stale:
            return self.inspect(expected, stale=True)
        return result["cut"]


def live(run):
    sql = run.sql
    with run.process("init", "snapshot") as (ask, child):
        equal(line(child.stderr), "HIT snapshot")
        seed = run.seed()
        initial = oracle(sql, seed)
        equal(initial[0]["rows"], [["North", 2, "3000"], ["South", 1, "700"]])
        a = run.change(A)
        equal(ask("continue"), {"ready": seed})
        drain(sql, a)
        moved = oracle(sql, a)
        equal(moved[0]["rows"], [["South", 4, "5000"]])
        check(ask, moved)
        equal(ask("begin"), {"ok": True})
        b = run.change(B)
        drain(sql, b)
        check(ask, moved)
        equal(ask("end"), {"ok": True})
        restored = oracle(sql, b)
        equal(restored[0]["rows"], initial[0]["rows"])
        check(ask, restored)
        c = run.change(A)
        drain(sql, c)
        check(ask, oracle(sql, c))
        d = run.change(D)
        drain(sql, d)
        check(ask, oracle(sql, d))
        if not seed < a < b < c < d:
            raise AssertionError("source cut order")
        print("S A B C D", seed, a, b, c, d)
    return d


def dropped_slot(run):
    with run.process("init", "snapshot") as (ask, child):
        equal(line(child.stderr), "HIT snapshot")
        seed = run.seed()
        cut = run.change(A)
        equal(ask("continue"), {"ready": seed})
        drain(run.sql, cut)
        expected = oracle(run.sql, cut)
        check(ask, expected)
    run.change(B)
    run.sql("SELECT pg_drop_replication_slot('wfslot')")
    equal(run.sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='wfslot'"), "0")
    run.reject("replication slot missing")
    equal(run.sql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='wfslot'"), "0")
    run.inspect(expected)
    print("actual dropped slot refused; offline state preserved", cut)


def permission_failure(run):
    def admin(script):
        return subprocess.run(
            ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", run.root, "-p", "5432",
             "-U", "fixture_admin", "-d", "postgres", "-c", script],
            env={"PATH": os.environ["PATH"], "LC_ALL": "C", "TZ": "UTC"},
            timeout=10, check=True, text=True, stdout=subprocess.PIPE).stdout.strip()

    with run.process("init", "snapshot") as (ask, child):
        equal(line(child.stderr), "HIT snapshot")
        seed = run.seed()
        cut = run.change(A)
        equal(ask("continue"), {"ready": seed})
        drain(run.sql, cut)
        expected = oracle(run.sql, cut)
        check(ask, expected)
    new = run.change(B)
    equal(confirmed(run.sql), cut)
    run.sql("ALTER ROLE postgres NOSUPERUSER NOREPLICATION")
    equal(run.sql("SELECT rolsuper OR rolreplication FROM pg_roles WHERE rolname='postgres'"), "f")
    run.reject('postgres error Some("42501")')
    equal(admin("SELECT count(*) FROM pg_replication_slots WHERE slot_name='wfslot' AND invalidation_reason IS NULL"), "1")
    equal(int(admin("SELECT confirmed_flush_lsn-'0/0' FROM pg_replication_slots WHERE slot_name='wfslot'")), cut)
    run.inspect(expected)
    admin("ALTER ROLE postgres SUPERUSER REPLICATION")
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        drain(run.sql, new)
        check(ask, oracle(run.sql, new))
        equal(ask("stats")["sequence"], len(run.cuts))
    run.inspect(oracle(run.sql, new))
    print("actual replication permission denied; slot preserved and offline B resumed", cut, new)


def retained_slot(run):
    with run.process("init", "snapshot") as (ask, child):
        equal(line(child.stderr), "HIT snapshot")
        seed = run.seed()
        cut = run.change(A)
        equal(ask("continue"), {"ready": seed})
        drain(run.sql, cut)
        check(ask, oracle(run.sql, cut))
    new = run.change(B)
    equal(confirmed(run.sql), cut)
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        drain(run.sql, new)
        check(ask, oracle(run.sql, new))
    with run.process(fault="after", kill=True) as (ask, child):
        equal(ask(), {"ready": new})
        latest = run.change(A)
        equal(line(child.stderr), "HIT after")
        equal(confirmed(run.sql), new)
    with run.process(fault="redeliver", kill=True) as (ask, child):
        equal(ask(), {"ready": latest})
        equal(line(child.stderr), f"HIT duplicate {latest} {len(run.cuts)}")
        equal(ask("stats")["sequence"], len(run.cuts))
        drain(run.sql, latest)
        check(ask, oracle(run.sql, latest))
    run.inspect(oracle(run.sql, latest))
    print("healthy retained slot applied offline B and suppressed lost-feedback replay", latest)


def schedule_handoff(run, child):
    equal(line(child.stderr), "HIT handoff-after-final-scan")
    seed = run.seed()
    seed_expected = oracle(run.sql, seed)
    x = run.change("UPDATE customers SET region='South' WHERE customer_id=1;")
    x_expected = oracle(run.sql, x)
    equal(confirmed(run.sql), seed)
    print("continue", file=child.stdin, flush=True)

    equal(line(child.stderr), "HIT handoff-after-stream-start")
    equal(run.sql("SELECT active FROM pg_replication_slots WHERE slot_name='wfslot'"), "t")
    y = run.change("UPDATE orders SET amount=25 WHERE order_id=102;")
    y_expected = oracle(run.sql, y)
    if not seed < x < y:
        raise AssertionError(f"handoff commit order {seed}, {x}, {y}")
    equal(confirmed(run.sql), seed)

    def skipped_x(script):
        return run.sql(f"""
            BEGIN;
            UPDATE customers SET region='North' WHERE customer_id=1;
            {script};
            ROLLBACK;
        """)

    if (seed_expected[0]["rows"] == x_expected[0]["rows"]
            or x_expected[0]["rows"] == y_expected[0]["rows"]
            or oracle(skipped_x, y)[0]["rows"] == y_expected[0]["rows"]):
        raise AssertionError("handoff cuts or skipped-X control were not distinguishing")
    print("continue", file=child.stdin, flush=True)
    return seed, x, y, seed_expected, x_expected, y_expected


def snapshot_handoff_recovery(run):
    with run.process("init", fault="handoff-after", kill=True) as (ask, child):
        seed, x, y, _, x_expected, y_expected = schedule_handoff(run, child)
        equal(ask(), {"ready": seed})
        equal(line(child.stderr), "HIT after")
        equal(confirmed(run.sql), seed)

    run.drain()
    run.inspect(x_expected)
    with run.process(fault="redeliver") as (ask, child):
        equal(ask(), {"ready": x})
        equal(line(child.stderr), f"HIT duplicate {x} {len(run.cuts) - 1}")
        drain(run.sql, y)
        check(ask, y_expected)
        deleted = run.change("DELETE FROM orders WHERE order_id=101;")
        drain(run.sql, deleted)
        deleted_expected = oracle(run.sql, deleted)
        check(ask, deleted_expected)
        stats = ask("stats")
        equal((stats["cut"], stats["floor"], stats["receipts"], stats["sequence"]),
              (deleted, deleted, 1, len(run.cuts)))
    run.inspect(deleted_expected)
    print("snapshot-to-live S-X-Y, durable X, redelivery and distinguishing deletion passed",
          seed, x, y, deleted)


def snapshot_handoff_uninterrupted(run):
    with run.process("init", fault="handoff") as (ask, child):
        seed, x, y, seed_expected, x_expected, y_expected = schedule_handoff(run, child)
        equal(ask(), {"ready": seed})
        drain(run.sql, y)
        check(ask, y_expected)
        stats = ask("stats")
        equal((stats["cut"], stats["floor"], stats["receipts"], stats["sequence"]),
              (y, y, 1, len(run.cuts)))
    run.inspect(y_expected)

    with run.process() as (ask, _):
        equal(ask(), {"ready": y})
        reset = run.change("""
            UPDATE customers SET region='North' WHERE customer_id=1;
            UPDATE orders SET amount=20 WHERE order_id=102;
        """)
        drain(run.sql, reset)
        reset_expected = oracle(run.sql, reset)
        check(ask, reset_expected)
        equal((reset_expected[0]["rows"], reset_expected[1]["rows"]),
              (seed_expected[0]["rows"], seed_expected[1]["rows"]))
        control_x = run.change("UPDATE customers SET region='South' WHERE customer_id=1;")
        drain(run.sql, control_x)
        control_x_expected = oracle(run.sql, control_x)
        check(ask, control_x_expected)
        equal((control_x_expected[0]["rows"], control_x_expected[1]["rows"]),
              (x_expected[0]["rows"], x_expected[1]["rows"]))
        control_y = run.change("UPDATE orders SET amount=25 WHERE order_id=102;")
        drain(run.sql, control_y)
        control_y_expected = oracle(run.sql, control_y)
        check(ask, control_y_expected)
        equal((control_y_expected[0]["rows"], control_y_expected[1]["rows"]),
              (y_expected[0]["rows"], y_expected[1]["rows"]))
    run.inspect(control_y_expected)
    print("uninterrupted handoff and post-ready S-X-Y control passed", seed, x, y,
          reset, control_x, control_y)


def idle_invalidated_slot(run):
    run.sql("ALTER SYSTEM SET idle_replication_slot_timeout = '1s'")
    run.sql("SELECT pg_reload_conf()")
    with run.process("init", "snapshot") as (ask, child):
        ready, _, _ = select.select([child.stdout, child.stderr], [], [], 20)
        if child.stdout in ready:
            raise AssertionError(f"snapshot gate absent: {line(child.stdout)}")
        if child.stderr not in ready:
            raise AssertionError("snapshot gate timed out before any output")
        equal(line(child.stderr), "HIT snapshot")
        seed = run.seed()
        cut = run.change(A)
        equal(ask("continue"), {"ready": seed})
        drain(run.sql, cut)
        expected = oracle(run.sql, cut)
        check(ask, expected)
    run.change(B)
    print("idle setting and slot state", run.sql("SHOW idle_replication_slot_timeout"),
          run.sql("SELECT active, inactive_since FROM pg_replication_slots WHERE slot_name='wfslot'"),
          "confirmed", confirmed(run.sql))
    equal(confirmed(run.sql), cut)
    deadline = time.monotonic() + 25
    while True:
        checkpoint_start = time.monotonic()
        run.sql("CHECKPOINT")
        reason = run.sql("SELECT coalesce(invalidation_reason, '') FROM pg_replication_slots WHERE slot_name='wfslot'")
        print("idle checkpoint", round(checkpoint_start, 3), round(time.monotonic() - checkpoint_start, 3), reason)
        if reason == "idle_timeout":
            break
        if time.monotonic() >= deadline:
            raise AssertionError(f"idle invalidation not observed: {reason!r}")
        time.sleep(1)
    run.reject("replication slot invalid: idle_timeout")
    after = run.sql("SELECT coalesce((confirmed_flush_lsn-'0/0')::text, 'NULL') FROM pg_replication_slots WHERE slot_name='wfslot'")
    if after not in (str(cut), "NULL"):
        raise AssertionError(f"feedback advanced across lost slot: {after}")
    print("idle confirmed after refusal", after)
    run.inspect(expected)
    print("actual idle slot invalidation refused; offline state preserved", cut)


def wal_removed_slot(run):
    run.sql("ALTER SYSTEM SET idle_replication_slot_timeout = '0'")
    run.sql("SELECT pg_reload_conf()")
    equal(run.sql("SHOW idle_replication_slot_timeout"), "0")
    with run.process("init", "snapshot") as (ask, child):
        equal(line(child.stderr), "HIT snapshot")
        seed = run.seed()
        cut = run.change(A)
        equal(ask("continue"), {"ready": seed})
        drain(run.sql, cut)
        expected = oracle(run.sql, cut)
        check(ask, expected)
    run.change(B)
    before = int(run.sql("SELECT pg_current_wal_insert_lsn() - '0/0'"))
    print("wal control before", "idle_timeout", run.sql("SHOW idle_replication_slot_timeout"),
          "max_slot_wal_keep_size", run.sql("SHOW max_slot_wal_keep_size"),
          "confirmed", confirmed(run.sql), "cut", cut, "wal", before)
    equal(confirmed(run.sql), cut)
    started = time.monotonic()
    # 16,000 messages bound generated payload to 125 MiB, plus WAL overhead.
    run.sql("SELECT count(*) FROM generate_series(1,16000) WHERE pg_logical_emit_message(false,'load',repeat('x',8192)) IS NOT NULL")
    after = int(run.sql("SELECT pg_current_wal_insert_lsn() - '0/0'"))
    print("wal generated", after - before, "bytes in", round(time.monotonic() - started, 3), "s")
    reason = ""
    for attempt in range(3):
        started = time.monotonic()
        run.sql("CHECKPOINT")
        reason = run.sql("SELECT coalesce(invalidation_reason, '') FROM pg_replication_slots WHERE slot_name='wfslot'")
        print("wal checkpoint", attempt + 1, "seconds", round(time.monotonic() - started, 3), "reason", reason)
        if reason == "wal_removed":
            break
    equal(reason, "wal_removed")
    run.reject("replication slot invalid: wal_removed")
    after = run.sql("SELECT coalesce((confirmed_flush_lsn-'0/0')::text, 'NULL') FROM pg_replication_slots WHERE slot_name='wfslot'")
    if after not in (str(cut), "NULL"):
        raise AssertionError(f"feedback advanced across removed WAL: {after}")
    print("wal confirmed after refusal", after)
    run.inspect(expected)
    print("actual removed WAL refused; offline state preserved", cut)


def recovery(run, cut):
    sql = run.sql
    traces = json.loads((ROOT / "models/g2/native.traces").read_text())
    for fault in ("before", "after", "pending"):
        trace = traces[fault]
        parent = oracle(sql, cut)
        with run.process(fault=fault, kill=True) as (ask, child):
            equal(ask(), {"ready": cut})
            new = run.change("UPDATE orders SET amount=amount+1 WHERE order_id=104;")
            equal(line(child.stderr), "HIT " + fault)
            if fault == "pending":
                keepalive(sql, child.stderr, cut)
            equal(confirmed(sql), cut)
        equal(confirmed(sql), cut)
        cuts = cut, new
        equal(confirmed(sql), cuts[trace["feedback"]])
        reopened = run.inspect(oracle(sql, new) if fault == "after" else parent)
        equal(reopened, cuts[trace["reopen"]])
        replay = "redeliver" if fault == "after" else None
        with run.process(kill=True, fault=replay) as (ask, child):
            equal(ask(), {"ready": new if fault == "after" else cut})
            if replay:
                equal(line(child.stderr), f"HIT duplicate {new} {len(run.cuts)}")
                equal(ask("stats")["sequence"], len(run.cuts))
                print("suppressed PostgreSQL redelivery", new)
            drain(sql, new)
            equal(confirmed(sql), cuts[trace["resume"]])
            check(ask, oracle(sql, new))
            cut = run.change("""
                UPDATE customers SET region=CASE region WHEN 'South' THEN 'East' ELSE 'South' END
                WHERE customer_id=2;
            """)
            drain(sql, cut)
            check(ask, oracle(sql, cut))
        run.inspect(oracle(sql, cut))
    return cut


def stalled(run, cut):
    sql, bucket = run.sql, run.bucket
    for fate in ("drop", "lose", "late"):
        prior = oracle(sql, cut)
        with run.process(kill=True, delayed=True) as (ask, child):
            equal(ask(), {"ready": cut})
            bucket.arm("stall")
            new = run.change("UPDATE orders SET amount=amount+1 WHERE order_id=104;")
            bucket.wait()
            print("sales", file=child.stdin, flush=True)
            if select.select([child.stdout], [], [], 0.15)[0]:
                raise AssertionError("reader escaped stalled WAL write")
            equal(confirmed(sql), cut)
            run.reject("owner busy")
            if fate == "lose":
                bucket.release("lose")
            equal(confirmed(sql), cut)
        if not bucket.active():
            raise AssertionError("no delayed request to exclude")
        if fate == "late":
            # Cross the physical GC age with an outstanding predecessor PUT.
            deleted = bucket.stats()["deletions"]
            time.sleep(1.1)
            equal(bucket.stats()["deletions"], deleted)
        run.reject("exclusion required", exclusive=False)
        equal(confirmed(sql), cut)
        if fate == "drop":
            bucket.release("drop")
        if fate == "late":
            # The old PUT completes successfully after the owner has died.
            bucket.release("lose")
        run.drain()
        expected = oracle(sql, new)
        reopened = run.inspect(prior if fate == "drop" else expected)
        with run.process() as (ask, _):
            equal(ask(), {"ready": reopened})
            drain(sql, new)
            check(ask, expected)
        cut = new
    deleted = bucket.stats()["deletions"]
    bucket.arm("deny")
    run.reject("native: ", mode="inspect")
    bucket.wait()
    bucket.release()
    run.drain()
    equal(bucket.stats()["deletions"], deleted)
    equal(confirmed(sql), cut)
    run.inspect(expected)
    return cut


def settled(run, ask, cut):
    ask("maintain")
    time.sleep(4)
    stats = ask("collect")
    inventory = run.bucket.inventory()
    equal((stats["objects"], stats["bytes"]), (len(inventory), sum(inventory.values())))
    equal((stats["cut"], stats["floor"], stats["receipts"], stats["queued"]), (cut, cut, 1, 0))
    equal(stats["sequence"], run.cuts.index(cut) + 1)
    if stats["objects"] > 32 or stats["bytes"] > 256 * 1024:
        raise AssertionError(f"post-drain budget {stats}")
    return stats


def churn(run, ask, cut, frozen):
    sql, bucket = run.sql, run.bucket
    minima = []
    for window in range(3):
        before = ask("stats")
        counts = bucket.stats()
        expected = {cut: oracle(sql, cut, frozen)}
        reads = []
        peak_queue = peak_source_lag = 0
        start = time.monotonic()

        def offer(start, expected):
            for n in range(96):
                time.sleep(max(0, start + n / 5 - time.monotonic()))
                if n == 95:
                    sql("CHECKPOINT")
                position = run.change("""
                    UPDATE customers SET region=CASE region WHEN 'South' THEN 'West' ELSE 'South' END
                    WHERE customer_id=1;
                    UPDATE orders SET amount=51-amount WHERE order_id=102;
                """)
                expected[position] = oracle(sql, position, frozen)
            return position, time.monotonic() - start

        # Neither a slow read nor worker backpressure throttles the producer.
        with ThreadPoolExecutor(1) as pool:
            producing = pool.submit(offer, start, expected)
            for n in range(96):
                time.sleep(max(0, start + (n + 0.5) / 5 - time.monotonic()))
                equal(ask("begin"), {"ok": True})
                reads.append((ask("sales"), ask("orders stale")))
                equal(ask("orders"), {"error": "quarantined"})
                equal(ask("end"), {"ok": True})
                usage = ask("stats")
                peak_queue = max(peak_queue, usage["peak_queued"])
                peak_source_lag = max(peak_source_lag, usage["source_restart_lag"])
            cut, offered = producing.result()
        if offered > 96 / 5:
            raise AssertionError(f"missed offers at 5/s in {offered}s")
        last = before["cut"]
        for sales, orders in reads:
            if sales["cut"] < last:
                raise AssertionError("retrograde reader")
            last = sales["cut"]
            equal((sales, orders), expected[last])
        drain(sql, cut)
        check(ask, expected[cut])
        stats = settled(run, ask, cut)
        elapsed = time.monotonic() - start
        current = bucket.stats()
        lag = int(sql("SELECT pg_current_wal_insert_lsn()-restart_lsn" + SLOT))
        print("window", window, "offered_seconds", round(offered, 3), "reads", len(reads),
              "including_drain_seconds", round(elapsed, 3), "restart_lag", lag,
              "peak_queued", peak_queue, "sampled_peak_lag", peak_source_lag, stats, current)
        if not 1 <= peak_queue <= 2 or peak_source_lag > 32 * 1024**2:
            raise AssertionError("queue or source limit")
        if not 0 <= lag <= 1024**2 or elapsed > 96 / 5 + 15:
            raise AssertionError("source lag or drain deadline")
        if (stats["last_compacted"] == before["last_compacted"]
                or stats["replay_after"] <= before["replay_after"]
                or current["sst_deleted"] <= counts["sst_deleted"]):
            raise AssertionError(f"missing native compaction/reclaim since {before} {counts}")
        minima.append(stats)
    for field, allowance in (("objects", 8), ("bytes", 65536)):
        values = [m[field] for m in minima]
        if max(values) - min(values) > allowance:
            raise AssertionError(f"growing settled {field} {values}")
    return cut


def blocked(run):
    # Block even the initial ready reply. The CDC thread must make progress.
    with full_pipe() as pipe, run.worker("resume", output=pipe) as child:
        cut = run.change("UPDATE orders SET amount=15 WHERE order_id=104;")
        drain(run.sql, cut)
        child.kill()
        equal(child.wait(timeout=5), -signal.SIGKILL)
    run.drain()
    run.inspect(oracle(run.sql, cut))
    return cut


def groups(run, cut):
    sql = run.sql
    _, good = oracle(sql, cut)
    failed = run.change("""
        UPDATE orders SET amount=17 WHERE order_id=101;
        UPDATE orders SET amount=100 WHERE order_id=102;
    """)
    sql("""DO $$ BEGIN
               PERFORM amount::numeric(4,2) FROM orders;
               RAISE EXCEPTION 'expected 22003';
           EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;""")
    frozen = dict(good, failed=failed, status="quarantined", error_code="22003")
    reversed_cut = run.change("UPDATE orders SET amount=11 WHERE order_id=102;")
    with full_pipe() as pipe, run.process(diagnostics=pipe) as (ask, _):
        equal(ask(), {"ready": cut})
        drain(sql, reversed_cut)
        previous = oracle(sql, reversed_cut, frozen)
        check(ask, previous)
        run.reject("owner busy")
        run.reject("owner busy", mode="init")
        equal(ask("begin"), {"ok": True})
        first = ask("stats")["last_compacted"]
        for amount in range(18, 26):
            cut = run.change(f"UPDATE orders SET amount={amount} WHERE order_id=101;")
            drain(sql, cut)
            stats = ask("maintain")
            equal(stats["cut"], cut)
            if stats["last_compacted"] != first:
                break
        else:
            raise AssertionError("pinned read did not cross compaction")
        check(ask, previous)
        time.sleep(2.5)
        equal(ask("sales"), {"error": "expired"})
        equal(ask("end"), {"error": "expired"})
        check(ask, oracle(sql, cut, frozen))
    run.inspect(oracle(sql, cut, frozen))
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        check(ask, oracle(sql, cut, frozen))
        cut = churn(run, ask, cut, frozen)
    run.inspect(oracle(sql, cut, frozen))
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        new = run.change("DELETE FROM customers WHERE customer_id=1;")
        drain(sql, new)
        check(ask, oracle(sql, new, frozen))
    sql("DROP PUBLICATION wfpub; CREATE PUBLICATION wfpub FOR TABLE customers,orders;")
    run.reject("source continuity")
    equal(confirmed(sql), new)


def wal_ids(bucket):
    return {int(Path(k).stem) for k, size in bucket.inventory().items() if "/wal/" in k and size}


def twins(run, variant, w1):
    # Equal regional outputs, different hidden owners. No read in the
    # replacement worker may warm the state needed by the first change.
    sql = run.sql
    if w1:
        amount, other = ((25, 4), (4, 25))[variant]
        setup = f"""
            UPDATE customers SET region='South' WHERE customer_id=1;
            UPDATE orders SET amount={amount} WHERE order_id=102;
            DELETE FROM orders WHERE order_id=103;
            INSERT INTO orders VALUES (104,2,{other});
        """
        move = "UPDATE customers SET region='North' WHERE customer_id=1;"
    else:
        setup = f"INSERT INTO orders VALUES (105,{8 + variant},8);"
        move = "INSERT INTO customers VALUES (8,'New');"
    with run.process("init", kill=True) as (ask, _):
        equal(ask(), {"ready": run.seed()})
        cut = run.change(setup)
        drain(sql, cut)
        check(ask, oracle(sql, cut))
        watermark = ask("stats")["replay_after"]
        changed = ask("maintain")["replay_after"]
        if changed <= watermark:
            raise AssertionError("changed base did not flush")
        time.sleep(1.2)
        ask("collect")
        retained = wal_ids(run.bucket)
        if not retained or min(retained) < changed:
            raise AssertionError(f"old WAL survived collection {retained} {changed}")
        for amount in (11, 10):
            cut = run.change(f"UPDATE orders SET amount={amount} WHERE order_id=101;")
            drain(sql, cut)
            prior = oracle(sql, cut)
            check(ask, prior)
            if w1:
                equal(prior[0]["rows"], [["South", 3, "4000" if amount == 11 else "3900"]])
        suffix = {n for n in wal_ids(run.bucket) if n > changed}
        equal(sorted(suffix), [changed + 1, changed + 2])
    reads = run.bucket.replayed.copy()
    run.inspect(prior)
    if not suffix <= run.bucket.replayed - reads:
        raise AssertionError("replacement did not read both WALs")
    start = time.monotonic()
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        new = run.change(move)
        drain(sql, new)
        result = oracle(sql, new)
        check(ask, result)
        if w1:
            north, south = (("3500", "400"), ("1400", "2500"))[variant]
            equal(result[0]["rows"], [["North", 2, north], ["South", 1, south]])
        else:
            equal(["New", 1, "800"] in result[0]["rows"], variant == 0)
        print("cold update", w1, variant, "seconds", round(time.monotonic() - start, 3))
    if not w1 and variant:
        rejection(run, new)
    return prior, result


def rejection(run, cut):
    sql = run.sql
    _, good = oracle(sql, cut)
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        equal(ask("begin"), {"ok": True})
        cut = run.change("UPDATE orders SET amount=100 WHERE order_id=102;")
        drain(sql, cut)
        equal(ask("orders"), {"error": "expired"})
        equal(ask("end"), {"error": "expired"})
        equal(ask("orders"), {"error": "quarantined"})
        frozen = dict(good, failed=cut, status="quarantined", error_code="22003")
        expected = oracle(sql, cut, frozen)
        check(ask, expected)
    run.change("INSERT INTO orders SELECT n,1,1 FROM generate_series(200,232) n;")
    run.change("UPDATE orders SET amount=12 WHERE order_id=101;")
    for _ in range(2):
        with run.process(error="transaction mutation limit") as (ask, _):
            equal(ask(), {"ready": cut})
        equal(confirmed(sql), cut)
        run.inspect(expected)
    sql("SELECT pg_replication_slot_advance('wfslot', pg_current_wal_flush_lsn())")
    if confirmed(sql) <= cut:
        raise AssertionError("slot-ahead control did not fire")
    run.reject("slot active, unavailable or ahead")
    print("rejection barrier and slot-ahead refusal passed")


def capacity(run):
    sql = run.sql
    sql("TRUNCATE customers,orders")
    with run.process("init", kill=True) as (ask, _):
        equal(ask(), {"ready": run.seed()})
        for start in range(1, 129, 8):
            cut = run.change(f"""
                INSERT INTO customers SELECT n,lpad(n::text,32,'0')
                    FROM generate_series({start},{start + 7}) n;
                INSERT INTO orders SELECT n,n,1 FROM generate_series({start},{start + 7}) n;
            """)
            drain(sql, cut)
            check(ask, oracle(sql, cut))
    run.inspect(oracle(sql, cut))
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        new = run.change("UPDATE orders SET amount=2 WHERE order_id=128;")
        drain(sql, new)
        check(ask, oracle(sql, new))


def stalled_compaction(run):
    # Let L0 flushes succeed, but fail compacted input reads and deletion.
    # Input stops completely after the fourth flush. Only maintenance can fail.
    with run.process("init", error="compaction stalled") as (ask, _):
        equal(ask(), {"ready": run.seed()})
        run.bucket.arm("compact")
        for n in range(4):
            cut = run.change(f"UPDATE orders SET amount={n} WHERE order_id=101;")
            drain(run.sql, cut)
            equal(ask("maintain")["cut"], cut)
        run.bucket.wait()
    counts = run.bucket.stats()
    if counts["failed_reads"] < 2 or not counts["failed_deletes"] or counts["peak_count"] >= 256:
        raise AssertionError(f"unbounded or unobserved idle compaction failure {counts}")
    equal(confirmed(run.sql), cut)
    print("stalled compaction", counts)
    expected = oracle(run.sql, cut)
    run.inspect(expected)
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        if not settled(run, ask, cut)["last_compacted"]:
            raise AssertionError("no compaction after relief")
        check(ask, expected)


def pressure_feedback(sql, child, cut, new):
    deadline = time.monotonic() + 5
    while (position := confirmed(sql)) == cut:
        if select.select([child.stdout], [], [], 0.01)[0]:
            # Acknowledgement can race the pressure refusal.
            position = confirmed(sql)
            break
        if time.monotonic() >= deadline:
            raise AssertionError("missing pressure decision")
    if position == cut:
        return None
    equal(position, new)
    feedback, sales, rows = json.loads(sql(
        f"SELECT json_build_array(({CONFIRMED_SQL}), ({SALES_SQL}), ({ORDERS_SQL}))"))
    equal(feedback, new)
    return active_sales(new, sales), active_orders(new, rows)


def pressure_stats(_inventory, stats):
    print("pressure drain", stats["request_budget"], "peak", stats["peak_count"],
          "failed deletes", stats["failed_deletes"], stats["operations"], flush=True)


def pressure(run):
    sql, bucket = run.sql, run.bucket
    bucket.stop_observer = pressure_stats
    change = "UPDATE orders SET amount=21-amount WHERE order_id=101;"
    # The idle monitor and the next admission can both detect pressure.
    # Require the real refusal, then kill a replacement under the same debt
    # with one unacknowledged transaction queued at a deterministic barrier.
    with run.process("init", error="storage pressure") as (ask, child):
        ready = ask()
        cut = run.seed()
        equal(ready, {"ready": cut})
        bucket.arm("deletes")
        bucket.wait()
        prior = oracle(sql, cut)
        for _ in range(256):
            new = run.change(change)
            current = pressure_feedback(sql, child, cut, new)
            if current is None:
                break
            cut, prior = new, current
            if bucket.stats()["live_count"] >= 256:
                break
        else:
            raise AssertionError("ordinary storage pressure not reached")
    if bucket.stats()["live_count"] < 256:
        raise AssertionError("refused before ordinary capacity")
    equal(confirmed(sql), cut)
    bucket.arm("deletes")
    run.inspect(prior)
    if cut == new:
        new = run.change(change)
    bucket.arm("deletes")
    with run.process(fault="pending", kill=True) as (ask, child):
        equal(ask(), {"ready": cut})
        equal(line(child.stderr), "HIT pending")
        bucket.wait()
        equal(confirmed(sql), cut)
    bucket.arm("deletes")
    with run.process(error="storage pressure"):
        bucket.wait()
    equal(confirmed(sql), cut)
    run.inspect(prior)
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        drain(sql, new)
        run.check_pressure(ask, new)
        print("pressure", settled(run, ask, new), bucket.stats())
        cut = run.change(change)
        drain(sql, cut)
        run.check_pressure(ask, cut)


def idle(run, cut):
    expected = oracle(run.sql, cut)
    before = run.bucket.stats()
    for _ in range(3):
        run.inspect(expected)
    with run.process() as (ask, _):
        equal(ask(), {"ready": cut})
        stats = settled(run, ask, cut)
        check(ask, expected)
        equal(confirmed(run.sql), cut)
        current = run.bucket.stats()
        if (current["fences_created"] - before["fences_created"] < 3
                or current["fences_deleted"] - before["fences_deleted"] < 3):
            raise AssertionError(f"missing idle fence reclamation {before} -> {current}")
        print("idle", stats, current)


@contextmanager
def scenario(binary, store, label, separate_admin=False, bounded=False):
    print("scenario", label)
    if label == "live":
        bucket_ctx = store.bucket(request_limit=16384, cleanup_reserve=64)
    elif label in ("ms148", "ms148-extended"):
        bucket_ctx = store.bucket(profile=label)
    else:
        bucket_ctx = store.bucket()
    with (bucket_ctx as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
          postgres(Path(name), separate_admin, bounded,
                   timestamps=label in ("ms140", "ms148", "ms148-extended")) as (sql, restart)):
        yield Run(binary, Path(name), sql, bucket), restart
        peak = bucket.stats()
        print("inventory", label, peak)
        if peak["peak_count"] > 1024 or peak["peak_bytes"] > 64 * 1024**2:
            raise AssertionError("physical storage limit")


def handoff_cases(binary, store):
    with scenario(binary, store, "handoff recovery") as (run, _):
        snapshot_handoff_recovery(run)
    with scenario(binary, store, "handoff uninterrupted") as (run, _):
        snapshot_handoff_uninterrupted(run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--handoff", action="store_true")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, timeout)
    if args.handoff:
        with silo() as store:
            handoff_cases(binary, store)
        raise SystemExit(0)
    with silo() as store:
        handoff_cases(binary, store)
        with scenario(binary, store, "dropped slot") as (run, _):
            dropped_slot(run)
        with scenario(binary, store, "replication permission", separate_admin=True) as (run, _):
            permission_failure(run)
        with scenario(binary, store, "retained slot") as (run, _):
            retained_slot(run)
        with scenario(binary, store, "idle invalidation") as (run, _):
            idle_invalidated_slot(run)
        with scenario(binary, store, "WAL removed") as (run, _):
            wal_removed_slot(run)
        with scenario(binary, store, "live") as (run, restart):
            run.reject("wrong store identity")
            run.drain()
            cut = live(run)
            restart()
            with store.copy(run.bucket) as duplicate:
                Run(binary, run.root, run.sql, duplicate).reject("wrong store identity")
            cut = recovery(run, cut)
            cut = stalled(run, cut)
            idle(run, cut)
            groups(run, blocked(run))
        for w1 in (False, True):
            results = []
            for variant in (0, 1):
                with scenario(binary, store, ("twins", w1, variant)) as (run, _):
                    prior, result = twins(run, variant, w1)
                    results.append((prior, result))
            (a, moved), (b, other) = results
            equal(a[0]["rows"], b[0]["rows"])
            if not w1:
                equal(a[1]["rows"], b[1]["rows"])
            if moved[0]["rows"] == other[0]["rows"]:
                raise AssertionError("swapped continuation control failed")
        with scenario(binary, store, "full") as (run, _):
            capacity(run)
        with scenario(binary, store, "idle compaction failure") as (run, _):
            stalled_compaction(run)
        with scenario(binary, store, "deletion failure") as (run, _):
            pressure(run)
    print("MS-105 process checks passed")
