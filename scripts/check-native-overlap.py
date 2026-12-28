"""Exercise MS-106 recovery and failure against disposable PostgreSQL and Silo."""
import argparse
import array
import errno
import fcntl
import json
import os
import select
import signal
import socket
import subprocess
import tempfile
import termios
import time
from contextlib import contextmanager
from pathlib import Path

import benchmark_native_overlap as bench

base = bench.checks


def inspection_line(pipe):
    signal.alarm(20)
    try:
        message = pipe.readline(2 * 1024 * 1024 + 1)
    finally:
        signal.alarm(0)
    if not message.endswith("\n") or len(message) > 2 * 1024 * 1024:
        raise RuntimeError("missing or oversized inspection response")
    return message


def recovered_result(value, cut, expected):
    base.equal(value["cut"], cut)
    base.equal(value["definition"], 1)
    base.equal(value["status"], "active")
    base.equal(value["rows"], expected)


class Run(base.Run):
    def count(self):
        return int(getattr(self, "result_count", "5"))

    def seed(self):
        cut = super().seed()
        self.snapshots = {cut: bench.expected_snapshot(self.sql, self.count())}
        self.cache_snapshots = True
        return cut

    def change(self, dml):
        cut = super().change(dml)
        if self.cache_snapshots:
            self.snapshots[cut] = bench.expected_snapshot(self.sql, self.count())
        return cut

    def check_pressure(self, ask, cut):
        super().check_pressure(ask, cut)
        for i in range(1, self.count()):
            recovered_result(ask(f"r{i + 1}"), cut, self.snapshots[cut][i])

    @contextmanager
    def worker(self, mode, fault=None, exclusive=True, diagnostics=subprocess.PIPE,
               output=subprocess.PIPE):
        with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
            env = {"HOME": scratch, "TMPDIR": scratch,
                   "ROCKSTREAM_NATIVE_RESULTS": getattr(self, "result_count", "5")}
            if not mode.startswith("inspect"):
                env["ROCKSTREAM_PG_SOCKET"] = str(self.root)
            if exclusive:
                env["ROCKSTREAM_NATIVE_EXCLUSIVE"] = "confirmed"
            if fault:
                env["ROCKSTREAM_NATIVE_FAULT"] = fault
            if getattr(self, "trace", None):
                env["ROCKSTREAM_NATIVE_TRACE"] = self.trace
            cmd = [str(self.binary), "native", mode, str(self.bucket.port), self.bucket.name]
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

    def inspect(self, expected, stale=False):
        sales, orders = expected
        cut = sales["cut"]
        snapshot = self.snapshots[cut]
        with self.worker("inspect-stale" if stale else "inspect") as child:
            result = json.loads(inspection_line(child.stdout))
            base.equal(child.wait(timeout=20), 0)
        base.equal(result["sales"], sales)
        base.equal(result["cut"], cut)
        base.equal(result["source"], self.source)
        base.equal(result["sequence"], self.cuts.index(cut) + 1)
        for i in range(self.count()):
            recovered_result(result["sales" if i == 0 else f"r{i + 1}"], cut, snapshot[i])
        base.equal(result["orders"], orders if stale or orders["failed"] is None
                   else {"error": "quarantined"})
        self.drain()
        if orders["failed"] is not None and not stale:
            return self.inspect(expected, True)
        return cut


def verify(run, ask, cut, frozen=None):
    for i in range(run.count()):
        command = "sales" if i == 0 else f"r{i + 1}"
        value = ask(command)
        if i == 2 and frozen is not None:
            base.equal(value, {"error": "quarantined"})
            value = ask("r3 stale")
            base.equal(value, frozen)
        else:
            base.equal(value["cut"], cut)
            base.equal(value["rows"], bench.expected(run.sql, i))


def assert_decimal_oracle(run, total_cents, positive_cents):
    total = {row[0]: row[2] for row in bench.expected(run.sql, 0)}
    positive = {row[0]: row[1] for row in bench.expected(run.sql, 4)}
    observed = total["East"], positive["East"]
    base.equal(observed, (str(total_cents), str(positive_cents)))
    print("East total and positive cents", *observed)


def verify_decimal(run, ask, cut, r3_frozen=None, orders_stale=None):
    verify(run, ask, cut, r3_frozen)
    if orders_stale is not None:
        base.equal(ask("orders"), {"error": "quarantined"})
        base.equal(ask("orders stale"), orders_stale)


def verify_decimal_inspection(run, cut, r3_frozen, orders_stale):
    for mode, stale in (("inspect", False), ("inspect-stale", True)):
        with run.worker(mode) as child:
            result = json.loads(inspection_line(child.stdout))
            base.equal(child.wait(timeout=20), 0)
        base.equal(result["cut"], cut)
        base.equal(result["source"], run.source)
        base.equal(result["sequence"], run.cuts.index(cut) + 1)
        for i in (0, 1, 3, 4):
            command = "sales" if i == 0 else f"r{i + 1}"
            recovered_result(result[command], cut, bench.expected(run.sql, i))
        if r3_frozen is None:
            recovered_result(result["r3"], cut, bench.expected(run.sql, 2))
        else:
            base.equal(result["r3"], r3_frozen if stale else {"error": "quarantined"})
        base.equal(result["orders"], orders_stale if stale else {"error": "quarantined"})
        run.drain()


def decimal_initial_overflow(run):
    run.sql("""
        INSERT INTO customers VALUES (3, 'East');
        INSERT INTO orders VALUES
            (104, 3, 90071992547409.93),
            (105, 3, -90071992547409.92);
    """)
    assert_decimal_oracle(run, 1, 9007199254740993)
    east_r3 = {row[0]: row[1] for row in bench.expected(run.sql, 2)}
    base.equal(east_r3["East"], "1")
    run.reject("invalid initial order projection", mode="init")
    print("initial narrow order overflow refused before READY")


def decimal_cancellation(run):
    exact_cents = 9007199254740993 - 9007199254740992
    rounded_control_cents = 9007199254740992 - 9007199254740992
    base.equal((exact_cents, rounded_control_cents), (1, 0))
    print("exact and rounded coefficient control cents", exact_cents, rounded_control_cents)
    orders_stale = None
    with run.process("init") as (ask, _):
        ready = ask()
        cut = run.seed()
        base.equal(ready, {"ready": cut})
        orders_before = ask("orders")

        large = run.change("""
            INSERT INTO customers VALUES (3, 'East');
            INSERT INTO orders VALUES
                (104, 3, 90071992547409.93),
                (105, 3, -90071992547409.92);
        """)
        base.drain(run.sql, large)
        assert_decimal_oracle(run, 1, 9007199254740993)
        orders_stale = dict(orders_before, failed=large, status="quarantined", error_code="22003")
        verify_decimal(run, ask, large, orders_stale=orders_stale)

    verify_decimal_inspection(run, large, None, orders_stale)
    run.cache_snapshots = False
    with run.process(fault="after", kill=True) as (ask, child):
        base.equal(ask(), {"ready": large})
        balanced = run.change(
            "UPDATE orders SET amount=90071992547409.92 WHERE order_id=104;"
        )
        base.equal(base.line(child.stderr), "HIT after")
        base.equal(base.confirmed(run.sql), large)
        assert_decimal_oracle(run, 0, 9007199254740992)

    verify_decimal_inspection(run, balanced, None, orders_stale)
    previous_r3 = bench.expected(run.sql, 2)
    with run.process(fault="redeliver") as (ask, child):
        base.equal(ask(), {"ready": balanced})
        base.equal(base.line(child.stderr), f"HIT duplicate {balanced} {len(run.cuts)}")
        base.equal(ask("stats")["sequence"], len(run.cuts))
        verify_decimal(run, ask, balanced, orders_stale=orders_stale)
        failed = run.change("DELETE FROM orders WHERE order_id=105;")
        base.drain(run.sql, failed)
        assert_decimal_oracle(run, 9007199254740992, 9007199254740992)
        r3_frozen = {"cut": balanced, "definition": 1, "failed": failed,
                     "rows": previous_r3, "status": "quarantined", "error_code": "22003"}
        verify_decimal(run, ask, failed, r3_frozen, orders_stale)

    verify_decimal_inspection(run, failed, r3_frozen, orders_stale)
    with run.process() as (ask, _):
        base.equal(ask(), {"ready": failed})
        base.drain(run.sql, failed)
        verify_decimal(run, ask, failed, r3_frozen, orders_stale)
        resumed = run.change(
            "UPDATE orders SET amount=90071992547409.93 WHERE order_id=104;"
        )
        base.drain(run.sql, resumed)
        assert_decimal_oracle(run, 9007199254740993, 9007199254740993)
        verify_decimal(run, ask, resumed, r3_frozen, orders_stale)
        reversed_values = run.change("""
            UPDATE orders SET amount=-90071992547409.92 WHERE order_id=104;
            INSERT INTO orders VALUES (105, 3, 90071992547409.93);
        """)
        base.drain(run.sql, reversed_values)
        assert_decimal_oracle(run, 1, 9007199254740993)
        verify_decimal(run, ask, reversed_values, r3_frozen, orders_stale)
    verify_decimal_inspection(run, reversed_values, r3_frozen, orders_stale)
    print("one-cent decimal cancellation, independent freezes and cold continuation passed",
          cut, large, balanced, failed, resumed, reversed_values)


def group_failure(run, amount):
    with run.process("init") as (ask, _):
        ready = ask()
        cut = run.seed()
        base.equal(ready, {"ready": cut})
        verify(run, ask, cut)
        prior = bench.expected(run.sql, 2)
        run.cache_snapshots = False
        failed = run.change(f"UPDATE orders SET amount={amount} WHERE order_id IN (101,102);")
        base.drain(run.sql, failed)
        base.equal(run.sql(f"SELECT count(*) FROM orders WHERE amount={amount}"), "2")
        run.sql("""DO $$ BEGIN PERFORM CAST(SUM(amount) AS numeric(4,2)) FROM orders
                  WHERE customer_id=1; RAISE EXCEPTION 'expected overflow';
                  EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;""")
        frozen = {"cut": cut, "definition": 1, "failed": failed, "rows": prior,
                  "status": "quarantined", "error_code": "22003"}
        verify(run, ask, failed, frozen)
        reversal = run.change("UPDATE orders SET amount=10 WHERE order_id IN (101,102);")
        base.drain(run.sql, reversal)
        verify(run, ask, reversal, frozen)
    with run.process() as (ask, _):
        base.equal(ask(), {"ready": reversal})
        verify(run, ask, reversal, frozen)
        next_cut = run.change("UPDATE orders SET amount=-1 WHERE order_id=102;")
        base.drain(run.sql, next_cut)
        verify(run, ask, next_cut, frozen)
    with run.worker("inspect-stale") as child:
        result = json.loads(inspection_line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
    run.drain()
    base.equal(result["cut"], next_cut)
    base.equal(result["r3"], frozen)
    with run.worker("inspect") as child:
        result = json.loads(inspection_line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
    run.drain()
    base.equal(result["r3"], {"error": "quarantined"})
    print("R3 overflow, reversal, restart and sign change passed", failed, reversal, next_cut)


def capacity(run):
    run.sql("TRUNCATE customers,orders;")
    with run.process("init") as (ask, _):
        ready = ask()
        cut = run.seed()
        base.equal(ready, {"ready": cut})
        for start in range(1, 129, 8):
            cut = run.change(f"""
                INSERT INTO customers SELECT n,lpad(n::text,3,'0')||repeat(chr(1),29)
                    FROM generate_series({start},{start + 7}) n;
                INSERT INTO orders SELECT n,n,0.01 FROM generate_series({start},{start + 7}) n;
            """)
            base.drain(run.sql, cut)
        base.equal(ask("begin"), {"ok": True})
        verify(run, ask, cut)
        base.equal(ask("end"), {"ok": True})
    run.inspect(base.oracle(run.sql, cut))
    with run.process() as (ask, _):
        base.equal(ask(), {"ready": cut})
        verify(run, ask, cut)
        cut = run.change("UPDATE orders SET amount=-0.01 WHERE order_id=128;")
        base.drain(run.sql, cut)
        verify(run, ask, cut)
    print("128 escaped regions, pinned read, cold update passed", cut)


def pipe_capacity(read_fd, write_fd):
    os.set_blocking(write_fd, False)
    capacity = 0
    try:
        while True:
            capacity += os.write(write_fd, b"x" * 4096)
    except BlockingIOError:
        pass
    finally:
        os.set_blocking(write_fd, True)
    remaining = capacity
    while remaining:
        data = os.read(read_fd, min(remaining, 65536))
        if not data:
            raise AssertionError("pipe closed while measuring capacity")
        remaining -= len(data)
    if capacity <= 0:
        raise AssertionError("empty output pipe")
    return capacity


def pipe_pending(read_fd):
    available = array.array("i", [0])
    fcntl.ioctl(read_fd, termios.FIONREAD, available, True)
    return available[0]


def wait_pipe_full(read_fd, capacity, child):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        pending = pipe_pending(read_fd)
        if pending == capacity:
            if child.poll() is not None:
                raise AssertionError(f"worker exited with a full pipe: {child.returncode}")
            return
        if pending > capacity or child.poll() is not None:
            raise AssertionError(f"invalid blocked output state: {pending}/{capacity}")
        time.sleep(0.01)
    raise AssertionError(f"worker did not fill output pipe: {pipe_pending(read_fd)}/{capacity}")


def resident_kib(pid):
    value = subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True).strip()
    return int(value)


def active_result(cut, rows):
    return {"cut": cut, "definition": 1, "status": "active", "rows": rows}


def encoded_line_bytes(value):
    return len(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()) + 1


def pinned_snapshot(run, cut):
    sales, orders = base.oracle(run.sql, cut)
    values = [sales, orders]
    values.extend(active_result(cut, bench.expected(run.sql, i)) for i in range(1, run.count()))
    size = sum(len(json.dumps(value, sort_keys=True, separators=(",", ":")).encode())
               for value in values)
    return sales, orders, size


def ask_pipe(child, stdout, command=None, expected_bytes=None):
    if command:
        print(command, file=child.stdin, flush=True)
    line = inspection_line(stdout)
    if expected_bytes is not None and len(line.encode()) != expected_bytes:
        raise AssertionError("released reply byte size differed from the SQL prediction")
    return json.loads(line)


def advance_source(run, receiver):
    cuts = []
    for update in range(3):
        if update:
            time.sleep(1.05)
        cut = run.change("UPDATE orders SET amount=amount+1 WHERE order_id=101;")
        base.drain(run.sql, cut)
        base.equal(receiver.recv(128).decode(), f"MS106_COMMIT {cut}")
        cuts.append(cut)
    return cuts


def blocked_reply(run):
    run.sql("TRUNCATE customers,orders;")
    run.sql("""
        INSERT INTO customers
            SELECT n,lpad(n::text,3,'0')||repeat(chr(1),29)
            FROM generate_series(1,16) n;
        INSERT INTO orders SELECT n,n,0.01 FROM generate_series(1,16) n;
    """)
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
        run.trace = str(run.root / "blocked-reply-trace.sock")
        receiver.bind(run.trace)
        receiver.settimeout(10)
        read_fd, write_fd = os.pipe()
        capacity = pipe_capacity(read_fd, write_fd)
        stdout = None
        try:
            with run.process("init") as (ask, child):
                ready = ask()
                cut = run.seed()
                base.equal(ready, {"ready": cut})
                for start in range(17, 129, 16):
                    next_cut = run.change(f"""
                        INSERT INTO customers
                            SELECT n,lpad(n::text,3,'0')||repeat(chr(1),29)
                            FROM generate_series({start},{start + 15}) n;
                        INSERT INTO orders
                            SELECT n,n,0.01 FROM generate_series({start},{start + 15}) n;
                    """)
                    base.drain(run.sql, next_cut)
                    base.equal(receiver.recv(128).decode(), f"MS106_COMMIT {next_cut}")
                cut = run.cuts[-1]
                sales, orders, snapshot_bytes = pinned_snapshot(run, cut)
                if not 0 < snapshot_bytes <= 2 * 1024 * 1024:
                    raise AssertionError(f"positive escaped snapshot outside limit: {snapshot_bytes}")
                reply_bytes = encoded_line_bytes(sales)

                base.equal(ask("sales"), sales)
                base.equal(ask("begin"), {"ok": True})
                base.equal(ask("sales"), sales)
                base.equal(ask("end"), {"ok": True})
                prompt_rss = []
                for cycle in range(3):
                    cycle_sales = base.oracle(run.sql, run.cuts[-1])[0]
                    cycle_reply_bytes = encoded_line_bytes(cycle_sales)
                    cycle_target_replies = capacity // cycle_reply_bytes + 1
                    base.equal(ask("begin"), {"ok": True})
                    pinned_at = time.monotonic()
                    for _ in range(cycle_target_replies):
                        base.equal(ask("sales"), cycle_sales)
                    cuts = advance_source(run, receiver)
                    if time.monotonic() - pinned_at < 2:
                        raise AssertionError("source progress did not continue beyond pin expiry")
                    base.equal(ask("sales"), {"error": "expired"})
                    base.equal(ask("end"), {"error": "expired"})
                    prompt_rss.append(resident_kib(child.pid))
                    print("prompt cycle", cycle + 1, "cuts", cuts, "rss_kib", prompt_rss[-1])

            stdout = os.fdopen(read_fd, "r", encoding="utf-8")
            pipe_fd = stdout.fileno()
            read_fd = None
            with run.worker("resume", output=write_fd) as child:
                base.equal(ask_pipe(child, stdout), {"ready": run.cuts[-1]})
                blocked_rss = []
                held_rss = []
                released_rss = []
                blocked_reply_bytes = []
                blocked_prior_replies = []
                for cycle in range(3):
                    cycle_sales = base.oracle(run.sql, run.cuts[-1])[0]
                    cycle_reply_bytes = encoded_line_bytes(cycle_sales)
                    cycle_prior_replies = capacity // cycle_reply_bytes
                    cycle_target_replies = cycle_prior_replies + 1
                    if cycle_prior_replies * cycle_reply_bytes >= capacity:
                        raise AssertionError("blocked reply would have no prior response margin")
                    blocked_reply_bytes.append(cycle_reply_bytes)
                    blocked_prior_replies.append(cycle_prior_replies)
                    base.equal(ask_pipe(child, stdout, "begin"), {"ok": True})
                    pinned_at = time.monotonic()
                    for _ in range(cycle_target_replies):
                        print("sales", file=child.stdin, flush=True)
                    wait_pipe_full(pipe_fd, capacity, child)
                    blocked_rss.append(resident_kib(child.pid))
                    cuts = advance_source(run, receiver)
                    if pipe_pending(pipe_fd) != capacity:
                        raise AssertionError("blocked output pipe drained during source progress")
                    if time.monotonic() - pinned_at < 2:
                        raise AssertionError("source progress did not continue beyond pin expiry")
                    held_rss.append(resident_kib(child.pid))
                    for _ in range(cycle_target_replies):
                        base.equal(ask_pipe(child, stdout, expected_bytes=cycle_reply_bytes), cycle_sales)
                    released_rss.append(resident_kib(child.pid))
                    base.equal(ask_pipe(child, stdout, "sales"), {"error": "expired"})
                    base.equal(ask_pipe(child, stdout, "end"), {"error": "expired"})
                    print("cycle", cycle + 1, "cuts", cuts, "blocked_rss_kib", blocked_rss[-1],
                          "expired_but_blocked_rss_kib", held_rss[-1],
                          "released_rss_kib", released_rss[-1])

                base.equal(ask_pipe(child, stdout, "begin"), {"ok": True})
                final_sales = base.oracle(run.sql, run.cuts[-1])[0]
                final_target_replies = capacity // encoded_line_bytes(final_sales) + 1
                for _ in range(final_target_replies):
                    print("sales", file=child.stdin, flush=True)
                wait_pipe_full(pipe_fd, capacity, child)
                stdout.close()
                read_fd = None
                child.stdin.close()
                base.equal(child.wait(timeout=5), 0)
            previous_cut = run.cuts[-1]
            disconnected_cut = run.change("UPDATE orders SET amount=amount+1 WHERE order_id=101;")
            with run.process("resume") as (ask, _):
                base.equal(ask(), {"ready": previous_cut})
                base.drain(run.sql, disconnected_cut)
                base.equal(receiver.recv(128).decode(), f"MS106_COMMIT {disconnected_cut}")
                verify(run, ask, disconnected_cut)
        finally:
            if stdout is not None and not stdout.closed:
                stdout.close()
            elif read_fd is not None:
                os.close(read_fd)
            os.close(write_fd)
        run.trace = None
        run.inspect(base.oracle(run.sql, disconnected_cut))
        print("blocked-reply process evidence", {"pipe_capacity_bytes": capacity,
              "pinned_snapshot_encoded_bytes": snapshot_bytes,
              "initial_reply_encoded_bytes": reply_bytes,
              "blocked_reply_encoded_bytes": blocked_reply_bytes,
              "prior_responses_before_blocked_write": blocked_prior_replies,
              "prompt_rss_kib": prompt_rss,
              "blocked_rss_kib": blocked_rss, "expired_but_blocked_rss_kib": held_rss,
              "released_rss_kib": released_rss,
              "cycles": 3})


def initial_failure(run):
    run.sql("UPDATE orders SET amount=60 WHERE order_id IN (101,102);")
    run.sql("""DO $$ BEGIN PERFORM CAST(SUM(amount) AS numeric(4,2)) FROM orders
              WHERE customer_id=1; RAISE EXCEPTION 'expected overflow';
              EXCEPTION WHEN numeric_value_out_of_range THEN NULL; END $$;""")
    with run.process("init") as (ask, _):
        ready = ask()
        cut = base.Run.seed(run)
        run.snapshots = {}
        run.cache_snapshots = False
        base.equal(ready, {"ready": cut})
        base.equal(ask("r3"), {"error": "quarantined"})
        base.equal(ask("r3 stale")["error"], "no prior result")
        for i in (0, 1, 3, 4):
            value = ask("sales" if i == 0 else f"r{i + 1}")
            base.equal(value["rows"], bench.expected(run.sql, i))
        new = run.change("UPDATE orders SET amount=10 WHERE order_id IN (101,102);")
        base.drain(run.sql, new)
        base.equal(ask("r3 stale")["error"], "no prior result")
        for i in (0, 1, 3, 4):
            value = ask("sales" if i == 0 else f"r{i + 1}")
            base.equal(value["cut"], new)
            base.equal(value["rows"], bench.expected(run.sql, i))
    with run.worker("inspect-stale") as child:
        result = json.loads(inspection_line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
    run.drain()
    base.equal(result["cut"], new)
    base.equal(result["r3"]["error"], "no prior result")
    run.result_count = "2"
    with run.worker("resume") as child:
        output, error = child.communicate("", timeout=20)
        base.equal(child.returncode, 1)
        base.equal(output, "")
        if not error:
            raise AssertionError("wrong result mode did not report refusal")
    run.drain()
    base.equal(base.confirmed(run.sql), new)
    print("initial R3 failure, healthy siblings, cold reopen and wrong-mode refusal passed", cut, new)


def orders_isolation(run):
    with run.process("init") as (ask, _):
        ready = ask()
        cut = run.seed()
        base.equal(ready, {"ready": cut})
        verify(run, ask, cut)
        if run.count() == 1:
            base.equal(ask("r2"), {"error": "unsupported command"})
        previous = ask("orders")
        base.equal(ask("begin"), {"ok": True})
        failed = run.change("UPDATE orders SET amount=100 WHERE order_id=102;")
        base.drain(run.sql, failed)
        base.equal(ask("sales"), {"error": "expired"})
        base.equal(ask("end"), {"error": "expired"})
        frozen = dict(previous, failed=failed, status="quarantined", error_code="22003")
        base.equal(ask("orders"), {"error": "quarantined"})
        base.equal(ask("orders stale"), frozen)
        verify(run, ask, failed)
        reversal = run.change("UPDATE orders SET amount=10 WHERE order_id=102;")
        base.drain(run.sql, reversal)
        verify(run, ask, reversal)
        base.equal(ask("orders stale"), frozen)
    run.inspect(base.oracle(run.sql, reversal, frozen))
    with run.process() as (ask, _):
        base.equal(ask(), {"ready": reversal})
        verify(run, ask, reversal)
        base.equal(ask("orders stale"), frozen)
        cut = run.change("UPDATE orders SET amount=-1 WHERE order_id=101;")
        base.drain(run.sql, cut)
        verify(run, ask, cut)
        base.equal(ask("orders stale"), frozen)
    print("orders isolation, expired pin and cold continuation passed", run.count(), failed, cut)


def modes(binary, store):
    for mode in (1, 2):
        print("result-count", mode)
        with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
              base.postgres(Path(name)) as (sql, _)):
            run = Run(binary, Path(name), sql, bucket)
            run.result_count = str(mode)
            sql("INSERT INTO orders VALUES (104,2,8);")
            with run.process("init") as (ask, _):
                ready = ask()
                cut = run.seed()
                base.equal(ready, {"ready": cut})
                verify(run, ask, cut)
            cut = base.recovery(run, cut)
            base.stalled(run, cut)
            print("interrupted commits, redelivery and drained handoff passed", mode)
        with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
              base.postgres(Path(name)) as (sql, _)):
            run = Run(binary, Path(name), sql, bucket)
            run.result_count = str(mode)
            orders_isolation(run)
        with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
              base.postgres(Path(name)) as (sql, _)):
            run = Run(binary, Path(name), sql, bucket)
            run.result_count = str(mode)
            base.pressure(run)
        print("deletion pressure, refusal and cold recovery passed", mode, bucket.request_budget.stats())


def publication_trace(run, receiver):
    with run.process("init") as (ask, _):
        ready = ask()
        cut = run.seed()
        base.equal(ready, {"ready": cut})
        prior = base.oracle(run.sql, cut)
    with run.worker("resume", fault="before") as child:
        base.equal(json.loads(base.line(child.stdout)), {"ready": cut})
        new = run.change("UPDATE orders SET amount=11 WHERE order_id=101;")
        base.equal(base.line(child.stderr), "HIT before")
        if select.select([receiver], [], [], 0.2)[0]:
            raise AssertionError("trace before durability")
        base.equal(base.confirmed(run.sql), cut)
        child.kill()
        base.equal(child.wait(timeout=5), -signal.SIGKILL)
    run.drain()
    run.inspect(prior)
    with run.worker("resume") as child:
        base.equal(json.loads(base.line(child.stdout)), {"ready": cut})
        base.drain(run.sql, new)
        receiver.settimeout(5)
        base.equal(receiver.recv(128).decode(), f"MS106_COMMIT {new}")
        print("quit", file=child.stdin, flush=True)
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stderr.read(), "")
    run.drain()
    with run.worker("resume", fault="after") as child:
        base.equal(json.loads(base.line(child.stdout)), {"ready": new})
        selected = run.change("UPDATE orders SET amount=12 WHERE order_id=101;")
        base.equal(base.line(child.stderr), "HIT after")
        base.equal(base.confirmed(run.sql), new)
        if select.select([receiver], [], [], 0.2)[0]:
            raise AssertionError("trace before feedback")
        child.kill()
        base.equal(child.wait(timeout=5), -signal.SIGKILL)
    run.drain()
    with run.worker("resume", fault="redeliver") as child:
        base.equal(json.loads(base.line(child.stdout)), {"ready": selected})
        base.equal(base.line(child.stderr), f"HIT duplicate {selected} {len(run.cuts)}")
        if select.select([receiver], [], [], 0.2)[0]:
            raise AssertionError("duplicate generated a publication trace")
        next_cut = run.change("UPDATE orders SET amount=13 WHERE order_id=101;")
        base.drain(run.sql, next_cut)
        base.equal(receiver.recv(128).decode(), f"MS106_COMMIT {next_cut}")
        if select.select([receiver], [], [], 0.2)[0]:
            raise AssertionError("unexpected duplicate publication trace")
        print("quit", file=child.stdin, flush=True)
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stderr.read(), "")
    run.drain()
    print("trace after durable commit and no duplicate on redelivery passed", cut, new, next_cut)


def inspect_trace_cut(run, cut, sequence):
    expected = [bench.expected(run.sql, i) for i in range(5)]
    with run.worker("inspect") as child:
        result = json.loads(inspection_line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
    run.drain()
    base.equal((result["cut"], result["source"], result["sequence"]),
               (cut, run.source, sequence))
    for i, name in enumerate(("sales", "r2", "r3", "r4", "r5")):
        base.equal(result[name]["cut"], cut)
        base.equal(result[name]["rows"], expected[i])
    base.equal(result["orders"], base.oracle(run.sql, cut)[1])


def unavailable_trace(run, receiver):
    confirmed = base.confirmed(run.sql)
    with base.full_pipe() as diagnostics, run.worker("resume", diagnostics=diagnostics) as child:
        base.equal(json.loads(base.line(child.stdout)), {"ready": confirmed})
        print("stats", file=child.stdin, flush=True)
        initial_sequence = json.loads(base.line(child.stdout))["sequence"]
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as probe:
            probe.connect(run.trace)
            probe.setblocking(False)
            filled = 0
            for _ in range(512):
                try:
                    probe.send(b"queue-full-negative-control")
                    filled += 1
                except OSError as error:
                    if error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS):
                        raise
                    break
            else:
                raise AssertionError("could not saturate receiver within 512 datagrams")
            if filled == 0:
                raise AssertionError("receiver was already full")
            last = run.change("UPDATE orders SET amount=10 WHERE order_id=101;")
            if child.wait(timeout=10) != 1:
                raise AssertionError(f"full trace receiver did not refuse: {child.returncode}")
            try:
                probe.send(b"queue-full-negative-control")
            except OSError as error:
                if error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS):
                    raise
            else:
                raise AssertionError("receiver queue was not full at refusal")
    run.drain()
    base.equal(base.confirmed(run.sql), last)
    receiver.setblocking(False)
    messages = []
    while True:
        try:
            messages.append(receiver.recv(128).decode())
        except BlockingIOError:
            break
    base.equal(messages, ["queue-full-negative-control"] * filled)
    last_sequence = initial_sequence + 1
    inspect_trace_cut(run, last, last_sequence)
    receiver.close()
    run.trace = str(run.root / "missing-trace.sock")
    before = base.confirmed(run.sql)
    with base.full_pipe() as diagnostics, run.worker("resume", diagnostics=diagnostics) as child:
        output, _ = child.communicate("", timeout=20)
        if child.returncode != 1 or output:
            raise AssertionError(f"missing receiver did not refuse: {child.returncode}")
    run.drain()
    base.equal(base.confirmed(run.sql), before)
    run.trace = None
    with run.process() as (ask, _):
        ask()
        base.drain(run.sql, last)
        verify(run, ask, last)
        next_cut = run.change("UPDATE orders SET amount=13 WHERE order_id=101;")
        base.drain(run.sql, next_cut)
        verify(run, ask, next_cut)
    with tempfile.TemporaryDirectory(dir="/private/tmp") as name:
        run.trace = str(Path(name) / "trace.sock")
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as disappearing:
            disappearing.bind(run.trace)
            with base.full_pipe() as diagnostics, run.worker("resume", diagnostics=diagnostics) as child:
                base.equal(json.loads(base.line(child.stdout)), {"ready": next_cut})
                disappearing.close()
                lost_cut = run.change("UPDATE orders SET amount=14 WHERE order_id=101;")
                if child.wait(timeout=10) != 1:
                    raise AssertionError(f"disappeared receiver did not stop worker: {child.returncode}")
            run.drain()
    base.equal(base.confirmed(run.sql), lost_cut)
    run.trace = None
    inspect_trace_cut(run, lost_cut, last_sequence + 2)
    with run.process() as (ask, _):
        base.equal(ask(), {"ready": lost_cut})
        verify(run, ask, lost_cut)
        final_cut = run.change("UPDATE orders SET amount=15 WHERE order_id=101;")
        base.drain(run.sql, final_cut)
        verify(run, ask, final_cut)
    print("full, missing and disappeared trace receivers refused; exact recovery passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--capacity", action="store_true")
    parser.add_argument("--decimal", action="store_true")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--modes", action="store_true")
    parser.add_argument("--blocked-reply", action="store_true")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, base.timeout)
    with bench.silo() as store:
        if args.decimal:
            with base.scenario(binary, store, "decimal initial overflow") as (base_run, _):
                run = Run(binary, base_run.root, base_run.sql, base_run.bucket)
                decimal_initial_overflow(run)
            with base.scenario(binary, store, "decimal cancellation") as (base_run, _):
                run = Run(binary, base_run.root, base_run.sql, base_run.bucket)
                decimal_cancellation(run)
            return
        if args.modes:
            modes(binary, store)
            print("MS-106 one- and two-result process checks passed")
            return
        if args.trace:
            with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
                  base.postgres(Path(name)) as (sql, _)):
                run = Run(binary, Path(name), sql, bucket)
                with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
                    receiver.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
                    run.trace = str(run.root / "trace.sock")
                    receiver.bind(run.trace)
                    publication_trace(run, receiver)
                    unavailable_trace(run, receiver)
            return
        if args.capacity:
            with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
                  base.postgres(Path(name)) as (sql, _)):
                capacity(Run(binary, Path(name), sql, bucket))
            return
        if args.blocked_reply:
            with base.scenario(binary, store, "blocked result reply") as (base_run, _):
                blocked_reply(Run(binary, base_run.root, base_run.sql, base_run.bucket))
            return
        with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
              base.postgres(Path(name)) as (sql, _)):
            run = Run(binary, Path(name), sql, bucket)
            sql("INSERT INTO orders VALUES (104,2,8);")
            with run.process("init") as (ask, _):
                ready = ask()
                cut = run.seed()
                base.equal(ready, {"ready": cut})
                verify(run, ask, cut)
            cut = base.recovery(run, cut)
            base.stalled(run, cut)
            print("Interrupted writes and delayed upload recovery passed")
        for amount in (60, -60):
            with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
                  base.postgres(Path(name)) as (sql, _)):
                group_failure(Run(binary, Path(name), sql, bucket), amount)
        with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
              base.postgres(Path(name)) as (sql, _)):
            initial_failure(Run(binary, Path(name), sql, bucket))
        with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
              base.postgres(Path(name)) as (sql, _)):
            base.pressure(Run(binary, Path(name), sql, bucket))
        print("Deletion pressure and recovery passed", bucket.request_budget.stats())
    print("MS-106 focused process checks passed")


if __name__ == "__main__":
    main()
