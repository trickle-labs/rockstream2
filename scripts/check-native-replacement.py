"""One MS-110 case. Requires PostgreSQL 18.7 and a debug test-publication-gate build.

Use check-native.py's Mac setup, or --silo-port 9000 inside a private disposable
Linux image with an empty Silo on loopback and /private/tmp pointing to /tmp.
"""

import argparse
import json
import os
import re
import resource
import select
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import benchmark_native_overlap as overlap
from native_silo import Store

base = overlap.checks
equal = base.equal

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


def record(event, **values):
    print(json.dumps(dict(event=event, ns=time.monotonic_ns(), **values)), flush=True)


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


def receipt(before, after, order):
    def index(rows):
        return {(tag, values[0]): row for row in rows for tag, values in row.items()}

    old, new = index(before), index(after)
    keys = list(new) if order is None else order
    equal(sorted(keys), sorted(k for k in old.keys() | new.keys() if old.get(k) != new.get(k)))
    return [{"old": old.get(k), "new": new.get(k)} for k in keys]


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
    values = {"sales": dict(sales, source=source), "orders": dict(orders, source=source)}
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


class Run(base.Run):
    def __init__(self, run, count):
        super().__init__(run.binary, run.root, run.sql, run.bucket)
        self.count = count
        self.slot = "wfslot"
        self.request = None
        self.started = time.monotonic()
        self.workers = 0
        self.previous = run.bucket.stats()

    @contextmanager
    def worker(self, mode, fault=None, exclusive=True, diagnostics=subprocess.PIPE, output=subprocess.PIPE):
        self.workers += 1
        require(self.workers <= 20 and time.monotonic() - self.started < 180, "fixture budget")
        with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
            env = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_NATIVE_MS110": "1"}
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
            ) as child:
                try:
                    yield child
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=5)
                    if os.uname().sysname == "Linux":
                        # The inherited exit line assumes Darwin bytes. Linux reports KiB.
                        peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024
                        record("child_high_water", cumulative_peak_rss_bytes=peak)
                        require(0 < peak <= 384 << 20, "child RSS over recovery limit")

    def reject(self, reason, mode="resume", exclusive=True):
        start = time.monotonic()
        super().reject(reason, mode, exclusive)
        record("rejected", mode=mode, reason=reason, seconds=time.monotonic() - start)

    def drain(self):
        super().drain()
        stats = self.bucket.stats()
        record(
            "drain",
            attempts=overlap.delta(self.previous["operations"], stats["operations"]),
            wire=overlap.delta(self.previous["wire_operations"], stats["wire_operations"]),
            live=[stats["live_count"], stats["live_bytes"]],
            peak=[stats["peak_count"], stats["peak_bytes"]],
            failed_deletes=stats["failed_deletes"],
            failures=stats["transport_failures"],
        )
        require(
            stats["peak_count"] < 768 and stats["peak_bytes"] < 48 << 20 and stats["requests"] <= 8192,
            "object or attempt budget",
        )
        require(sum(op["requests"] for op in stats["wire_operations"].values()) <= 8192, "wire attempt budget")
        equal(stats["wire_handler_iterations"], 0)
        equal(stats["operations_inflight"], 0)
        self.previous = stats

    def slot_status(self):
        require(re.fullmatch(r"wfslot(_[0-9a-f]{32})?", self.slot), "invalid fixture slot")
        result = self.sql(f"""
            SELECT json_build_object('active',s.active, 'confirmed',s.confirmed_flush_lsn-'0/0',
                'lag',pg_current_wal_insert_lsn()-s.restart_lsn,
                'positions',json_build_array(r.write_lsn-'0/0',r.flush_lsn-'0/0',r.replay_lsn-'0/0'))
            FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON s.active_pid=r.pid
            WHERE s.slot_name='{self.slot}' AND s.plugin='pgoutput' AND s.database=current_database()
              AND s.slot_type='logical' AND NOT s.temporary AND s.invalidation_reason IS NULL
        """)
        status = json.loads(result)
        require(0 <= status["lag"] <= 32 << 20, "retained WAL lag")
        return status

    def feedback(self, cut):
        start = time.monotonic()
        for _ in range(100):
            status = self.slot_status()
            values = [status["confirmed"], *status["positions"]]
            require(all(v is None or 0 <= v <= cut for v in values), "feedback ahead of durability")
            if status["active"] and values == [cut] * 4:
                record("feedback", slot=self.slot, cut=cut, seconds=time.monotonic() - start, **status)
                return
            if time.monotonic() - start >= 3:
                break
            time.sleep(0.01)
        raise AssertionError(f"feedback not confirmed at {cut}: {status}")

    def drop(self, cut):
        # Only the single verified, inactive slot in this exclusively administered disposable cluster.
        equal(self.sql("SELECT slot_name FROM pg_replication_slots"), self.slot)
        if self.slot != "wfslot":
            equal(self.slot, "wfslot_" + self.request["operation"])
            equal(self.request["installation"], self.bucket.name)
        status = self.slot_status()
        equal([status["active"], status["confirmed"]], [False, cut])
        self.sql(f"SELECT pg_drop_replication_slot('{self.slot}')")
        equal(self.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        record("dropped", slot=self.slot, cut=cut)

    def capture(self, cut, source, sequence, gap, prior=None, xid=0, keys=None, freeze=False, mapping=1):
        start = time.monotonic()
        rows = images(self.sql)
        old = prior["lineage"]["images"] if keys is not None else []
        values = oracle(self.sql, self.count, cut, source, prior, freeze)
        gaps = [] if prior is None else prior["lineage"]["gaps"]
        if keys is None and gap is not None:
            gaps = [*gaps, gap]
        lineage = {
            "source": source,
            "mapping": mapping,
            "cut": cut,
            "floor": cut,
            "sequence": sequence,
            "receipt": [cut, xid, receipt(old, rows, keys)],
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
        equal(self.sql("SELECT slot_name FROM pg_replication_slots"), self.slot)
        status = self.slot_status()
        cut = status["confirmed"]
        require(type(cut) is int and cut > 0, "missing slot point")
        record("slot_initial", slot=self.slot, **status)
        source = self.sql(f"""
            SELECT concat_ws(':','ms110',1,system_identifier,timeline_id,'postgres',d.oid,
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
                "reason": "missing",
                "seed": cut,
            }
        )
        return self.capture(cut, source, 1, gap, prior)

    def change(self, prior, dml, keys, freeze=False, mapping=1):
        start = self.sql("SELECT pg_current_wal_insert_lsn()")
        require(re.fullmatch(r"[0-9A-F]+/[0-9A-F]+", start), "invalid WAL position")
        cut = base.commit(self.sql, dml)
        require(cut > prior["cut"], "regressing commit")
        xid = int(
            self.sql(f"""
            SELECT xid FROM pg_get_wal_records_info('{start}',pg_current_wal_flush_lsn())
            WHERE end_lsn-'0/0'={cut} AND resource_manager='Transaction' AND record_type='COMMIT'
        """)
        )
        return self.capture(
            cut,
            prior["source"],
            prior["sequence"] + 1,
            prior["lineage"]["gap"],
            prior,
            xid,
            keys,
            freeze,
            mapping,
        )

    def observe(self, ask, expected):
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
        require(stats["peak_queued"] <= 2 and stats["source_restart_lag"] <= 32 << 20, "queue or lag")

    def inspect(self, expected):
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
        return epoch


def setup(run, healthy=False):
    start = time.monotonic()
    with run.process("init") as (ask, _):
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
    return a


def prepare(run, prior, offline, stale=False):
    run.drop(prior["cut"])
    gap_commit = base.commit(run.sql, offline)
    start = time.monotonic()
    run.reject(f"replication slot missing (last committed cut {prior['cut']})")
    record("loss", reason="missing", cut=prior["cut"], gap_commit=gap_commit, seconds=time.monotonic() - start)
    run.drain()
    equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
    epoch = run.inspect(prior)
    if stale:
        run.request = {
            "installation": run.bucket.name,
            "parent": prior["source"],
            "cut": prior["cut"],
            "epoch": epoch - 1,
            "operation": uuid4().hex,
        }
        run.reject("stale replacement request", mode="resnapshot")
        run.drain()
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        epoch = run.inspect(prior)
    run.request = {
        "installation": run.bucket.name,
        "parent": prior["source"],
        "cut": prior["cut"],
        "epoch": epoch,
        "operation": uuid4().hex,
    }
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
            expected = run.change(s, C, [("C", 2), ("C", 3), ("O", 103), ("O", 104)])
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
    run.inspect(expected)
    return expected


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
    equal(c["sales"]["rows"], [["East", 1, "800"], ["North", 2, "700"], ["West", 1, "600"]])
    equal(d["sales"]["rows"], [["East", 2, str((8 + hidden) * 100)], ["North", 2, "1400"], ["West", 1, "600"]])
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
            updated = run.change(next_seed, "UPDATE orders SET amount=5 WHERE order_id=102;", [("O", 102)])
            run.observe(ask, updated)
        run.inspect(updated)
    record("witness", hidden=hidden, c=c["sales"]["rows"], d=d["sales"]["rows"])


def interrupted(run, fault):
    a = setup(run)
    prepare(run, a, B.format(hidden=-2))
    stalled = fault in ("drop", "lose")
    site = "snapshot" if stalled else fault
    with run.process("resnapshot", fault=site, kill=True, delayed=stalled) as (_, child):
        gate(child, site)
        s = run.snapshot(a)
        cut = s["cut"]
        if stalled:
            run.bucket.arm("stall")
            print("continue", file=child.stdin, flush=True)
            run.bucket.wait()
            require(not select.select([child.stdout], [], [], 0.15)[0], "READY during stalled replacement")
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
        if fault == "drop":
            run.bucket.release("drop")
        record("wal_delivery", action=fault)
        run.drain()
    # Resolve the exact operation from object storage before any orphan cleanup or source reconnection.
    if fault in ("snapshot", "preselect", "drop"):
        run.inspect(a)
        run.drop(cut)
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
    "bytes": (NOTE + "INSERT INTO orders VALUES(501,1,1,repeat('a',17000));", "postgres frame length"),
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


def reject_stream(run, name):
    a = setup(run, healthy=True)
    dml, reason = STREAM[name]
    with run.process(error=reason) as (ask, _):
        equal(ask(), {"ready": a["cut"]})
        rejected = base.commit(run.sql, dml)
        record("rejected_input", reason=reason, cut=rejected)
    unchanged(run, a)


def additive(run):
    a = setup(run, healthy=True)
    with run.process() as (ask, _):
        equal(ask(), {"ready": a["cut"]})
        mapped = run.change(
            a, NOTE + "UPDATE orders SET amount=3,note='first' WHERE order_id=102;", [("O", 102)], mapping=2
        )
        run.observe(ask, mapped)
    run.inspect(mapped)
    with run.process() as (ask, _):
        equal(ask(), {"ready": mapped["cut"]})
        next_cut = run.change(
            mapped, "UPDATE orders SET amount=4,note=NULL WHERE order_id=102;", [("O", 102)], mapping=2
        )
        run.observe(ask, next_cut)
    run.inspect(next_cut)


def authentication(run):
    # This fresh disposable cluster has no password. Never consult a user passfile.
    a = setup(run, healthy=True)
    data = run.root / "pg"
    hba = data / "pg_hba.conf"
    saved = hba.read_text()
    env = {"PATH": os.environ["PATH"], "LC_ALL": "C", "TZ": "UTC", "PGPASSFILE": str(run.root / "absent")}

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


FAULTS = ("snapshot", "preselect", "drop", "lose", "selected", "feedback")


TWINS = ("twin5a", "twin5b", "twin0a", "twin0b", "twin1a", "twin2a")
CASES = (*TWINS, *FAULTS, "auth", "note", *DDL, *STREAM)


@contextmanager
def backend(port):
    if port is None:
        with base.silo() as store:
            yield store
    else:
        yield Store(port)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--silo-port", type=int, choices=(9000,))
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, base.timeout)
    name = args.case
    count = int(name[4]) if name in TWINS else 5
    with backend(args.silo_port) as store, base.scenario(binary, store, name) as (raw, _):
        run = Run(raw, count)
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        if name in TWINS:
            continuation(run, -2 if name.endswith("a") else -7, repeat=name == "twin5a")
        elif name in FAULTS:
            interrupted(run, name)
        elif name == "auth":
            authentication(run)
        elif name == "note":
            additive(run)
        elif name in DDL:
            reject_ddl(run, name)
        elif name in STREAM:
            reject_stream(run, name)
        else:
            raise AssertionError("unhandled case")
        record("fixture_complete", label=name, workers=run.workers, seconds=time.monotonic() - run.started)
    record("complete", case=name)


if __name__ == "__main__":
    main()
