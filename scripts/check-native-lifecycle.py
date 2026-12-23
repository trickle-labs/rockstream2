"""MS-120 process replay on the bounded PostgreSQL and Silo fixture."""
import argparse
import json
import signal
import time
from pathlib import Path

import native_lifecycle_faults
import native_lifecycle_predecessors
from native_lifecycle_fixture import PG_SETTINGS, fixture
from native_lifecycle_oracle import snapshot, verify_view


def exercise(run, base, proof, *, verify_settlement=False):
    equal, record = base.equal, proof.record
    a = """
        UPDATE customers SET region='South' WHERE customer_id=1;
        UPDATE orders SET amount=25 WHERE order_id=102;
        INSERT INTO orders VALUES (104,2,4);
        DELETE FROM orders WHERE order_id=103;
    """
    seed_rows = [["North", 2, "3000"], ["South", 1, "700"]]
    moved_rows = [["South", 3, "3900"]]
    b = base.B + "INSERT INTO orders VALUES (103,2,7);"
    keys = [("C", 1), ("O", 102), ("O", 104), ("O", 103)]

    def view(expected, generation, plan):
        counts, positive = snapshot(run.sql)
        start = time.monotonic_ns()
        value = ask("view")
        elapsed = time.monotonic_ns() - start
        verify_view(value, generation=generation, plan=plan, cut=expected["cut"],
                    sequence=expected["sequence"], counts=counts)
        record("view", latency_ns=elapsed, value=value, counts=counts, positive=positive)
        if run.count == 5:
            equal(ask("r4")["rows"], [list(pair) for pair in sorted(positive.items())])
        return value

    def control(command, outcome):
        start = time.monotonic_ns()
        got = ask(command)
        elapsed = time.monotonic_ns() - start
        equal(got["status"], outcome)
        record("control", command=command, latency_ns=elapsed, status=outcome)

    def settle(cycle):
        if verify_settlement:
            from native_lifecycle_costs import settle as verify_debt
            verify_debt(run, ask, proof, cycle, run.bucket.inventory())
            return
        ask("maintain")
        time.sleep(2.3)
        record("settled", objects=ask("collect")["objects"])

    def advance(prior, statement, order):
        start = time.monotonic_ns()
        result = run.change(prior, statement, order)
        run.observe(ask, result)
        record("advanced", cut=result["cut"], elapsed_ns=time.monotonic_ns() - start,
               mutations=len(order))
        return result

    with run.process("init", fault="manual", kill=True) as (ask, _):
        ready = ask()
        s = run.snapshot()
        equal(s["sales"]["rows"], seed_rows)
        equal(ready, {"ready": s["cut"]})
        run.observe(ask, s)
        view(s, None, None)
        control(f"build 1 0 {s['cut']}", "pending")
        control("step 1", "pending")
        first = advance(s, a, keys)
        equal(first["sales"]["rows"], moved_rows)
        view(first, None, None)
        control("verify 1", "verified")
        equal(ask("begin"), {"ok": True})
        control(f"activate 1 {first['cut']}", "active")
        equal(ask("view"), {"error": "absent"})
        equal(ask("end"), {"ok": True})
        old = view(first, 1, "scan")
        control(f"build 2 1 {first['cut']}", "pending")
        control("verify 2", "verified")
        middle = advance(first, b, keys)
        equal(middle["sales"]["rows"], seed_rows)
        view(middle, 1, "scan")
        latest = advance(middle, a, keys)
        equal(latest["sales"]["rows"], moved_rows)
        current = view(latest, 1, "scan")
        equal(old["rows"], current["rows"])
        proof.require(first["cut"] != latest["cut"], "equal-cut fixture")
        control(f"activate 2 {first['cut']}", "rejected")
        control(f"activate 2 {latest['cut']}", "rejected")
        equal(ask("view"), current)
        control("verify 2", "verified")
        equal(ask("begin"), {"ok": True})
        control(f"activate 2 {latest['cut']}", "active")
        equal(ask("view"), current)
        equal(ask("end"), {"ok": True})
        view(latest, 2, "indexed")
        hidden = advance(latest, "INSERT INTO orders VALUES (105,9,-1);", [("O", 105)])
        counts, positive = snapshot(run.sql)
        equal(counts, positive)
        view(hidden, 2, "indexed")
    cold = time.monotonic_ns()
    with run.worker("inspect-stale") as child:
        value = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), "")
    inspection_ns = time.monotonic_ns() - cold
    proof.require(inspection_ns <= 20_000_000_000, "cold inspection deadline")
    run.drain()
    record("inspection", elapsed_ns=inspection_ns, drain_ns=time.monotonic_ns() - cold - inspection_ns)
    observed = value.pop("view")
    status = value.pop("lifecycle")
    proof.verify_inspection(value, hidden, run.count)
    equal(status["status"], "active")
    verify_view(observed, generation=2, plan="indexed", cut=hidden["cut"],
                sequence=hidden["sequence"], counts=counts)
    record("cold", elapsed_ns=time.monotonic_ns() - cold, status=status["status"], view=observed)
    # The source-disabled inspection is a writable activation. It selects
    # Low/896, requiring an exclusive owner flush before stock resume.
    _, drained = proof.drain_process(run, expected_files=0, expected_continuation="Low",
                                     expected_ready_tail=896, allow_prior_expiring=True)
    equal(drained["continuation"], "Low")
    time.sleep(1.2)
    record("recovery_gc_age", seconds=1.2)
    with run.process(fault="manual") as (ask, _):
        equal(ask(), {"ready": hidden["cut"]})
        run.observe(ask, hidden)
        control(f"activate 2 {latest['cut']}", "active")
        next_cut = advance(hidden, "INSERT INTO customers VALUES (9,'North');", [("C", 9)])
        record("cold_next", elapsed_ns=time.monotonic_ns() - cold)
        counts, positive = snapshot(run.sql)
        proof.require(counts != positive, "predicate control")
        before = view(next_cut, 2, "indexed")
        cut = next_cut["cut"]
        settle(1)
        control(f"build 3 2 {cut}", "pending")
        control("step 3", "pending")
        control("cancel 3", "cancelled")
        control(f"activate 3 {cut}", "rejected")
        equal(ask("view"), before)
        control(f"build 4 2 {cut}", "pending")
        control("verify 4", "verified")
        control(f"activate 4 {cut}", "active")
        after = advance(next_cut, "DELETE FROM orders WHERE order_id=105;", [("O", 105)])
        prior = view(after, 4, "scan")
        settle(2)
        equal(ask("begin"), {"ok": True})
        control(f"drop 5 4 {after['cut']}", "dropped")
        equal(ask("view"), prior)
        control(f"build 6 0 {after['cut']}", "pending")
        control("verify 6", "verified")
        control(f"activate 6 {after['cut']}", "active")
        equal(ask("view"), prior)
        equal(ask("end"), {"ok": True})
        view(after, 6, "scan")
        run.observe(ask, after)


def interrupted(signum, _frame):
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, signal.SIG_IGN)
    raise InterruptedError(f"supervisor interrupted by signal {signum}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--source-revision", required=True)
    parser.add_argument("--source-tree-sha256", required=True)
    parser.add_argument("--count", type=int, choices=(0, 5), required=True)
    parser.add_argument("--site", default="w5", choices=(
        "w5", "automatic", "race", "schema-init", "schema-live", "exhaustion", "pressure", "expiry", "retention", "reclaim",
        *sorted(native_lifecycle_faults.SITES), *native_lifecycle_predecessors.COUNTS))
    args = parser.parse_args()
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, interrupted)
    with fixture(args.source_revision, args.source_tree_sha256, args.binary,
                 args.binary_sha256, args.count, "lifecycle") as resources:
        signal.signal(signal.SIGALRM, resources[1].timeout)
        resources[2].record("scenario_start", site=args.site)
        if args.site == "w5":
            exercise(*resources)
        elif args.site in ("schema-init", "schema-live"):
            native_lifecycle_faults.fixed_schema(*resources, args.site)
        elif args.site == "race":
            import native_lifecycle_costs
            native_lifecycle_costs.race(*resources)
        elif args.site == "automatic":
            import native_lifecycle_costs
            native_lifecycle_costs.exercise(*resources)
        elif args.site in ("exhaustion", "pressure", "expiry", "retention", "reclaim"):
            import native_lifecycle_pressure
            native_lifecycle_pressure.exercise(*resources, args.site)
        elif args.site in native_lifecycle_predecessors.COUNTS:
            pins = (args.source_revision, args.source_tree_sha256, args.binary_sha256, PG_SETTINGS)
            native_lifecycle_predecessors.exercise(*resources, args.site, pins)
        else:
            native_lifecycle_faults.exercise(*resources, args.site)
