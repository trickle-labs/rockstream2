"""Exercise MS-106 recovery and failure against disposable PostgreSQL and Silo."""
import argparse
import json
import signal
import subprocess
import tempfile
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


class Run(base.Run):
    def seed(self):
        cut = super().seed()
        self.snapshots = {cut: [bench.expected(self.sql, i) for i in range(5)]}
        self.cache_snapshots = True
        return cut

    def change(self, dml):
        if self.cache_snapshots:
            self.snapshots[self.cuts[-1]] = [bench.expected(self.sql, i) for i in range(5)]
        cut = super().change(dml)
        if self.cache_snapshots:
            self.snapshots[cut] = [bench.expected(self.sql, i) for i in range(5)]
        return cut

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
        with self.worker("inspect-stale" if stale else "inspect") as child:
            result = json.loads(inspection_line(child.stdout))
            base.equal(child.wait(timeout=20), 0)
        base.equal(result["sales"], sales)
        base.equal(result["cut"], cut)
        base.equal(result["source"], self.source)
        base.equal(result["sequence"], self.cuts.index(cut) + 1)
        if cut in self.snapshots:
            for i in range(1, 5):
                base.equal(result[f"r{i + 1}"]["rows"], self.snapshots[cut][i])
        base.equal(result["orders"], orders if stale or orders["failed"] is None
                   else {"error": "quarantined"})
        self.drain()
        if orders["failed"] is not None and not stale:
            return self.inspect(expected, True)
        return cut


def verify(run, ask, cut, frozen=None):
    for i in range(5):
        command = "sales" if i == 0 else f"r{i + 1}"
        value = ask(command)
        if i == 2 and frozen is not None:
            base.equal(value, {"error": "quarantined"})
            value = ask("r3 stale")
            base.equal(value, frozen)
        else:
            base.equal(value["cut"], cut)
            base.equal(value["rows"], bench.expected(run.sql, i))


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--capacity", action="store_true")
    binary = parser.parse_args().binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, base.timeout)
    with bench.silo() as store:
        if parser.parse_args().capacity:
            with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
                  base.postgres(Path(name)) as (sql, _)):
                capacity(Run(binary, Path(name), sql, bucket))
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
            print("Deletion pressure and recovery passed")
    print("MS-106 focused process checks passed")


if __name__ == "__main__":
    main()
