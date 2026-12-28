"""One supervised MS-120 fault/recovery case, using the native process fixture."""
import json
import select
import time

from native_lifecycle_oracle import snapshot, verify_view

REMOTE = {"activate-remote-drop": "drop", "activate-remote-lost": "lose"}
SITES = {
    *REMOTE,
    "before-build", "build-durable", "backfill", "catchup", "before-activate",
    "activate-submitted", "activate-durable", "cancel-submitted", "cancel-durable",
    "drop-submitted", "drop-durable",
}


REPLACE = "replace-remote-lost"


def outcomes(site):
    return {
        "activate-remote-drop": {"pending"}, "activate-remote-lost": {"active"}, REPLACE: {"active"}, "after": {"active"},
        "before-build": {"absent"},
        "build-durable": {"pending"}, "backfill": {"pending"}, "catchup": {"pending"},
        "before-activate": {"pending"}, "activate-submitted": {"pending", "active"},
        "activate-durable": {"active"}, "cancel-submitted": {"pending", "cancelled"},
        "cancel-durable": {"cancelled"}, "drop-submitted": {"active", "dropped"},
        "drop-durable": {"dropped"},
    }[site]


def boundary(expected):
    return {"end": expected["cut"], "sequence": expected["sequence"],
            "xid": expected["lineage"]["receipt"][1]}


def check_status(status, site, initial, current, equal, require):
    require(type(status) is dict and status.get("status") in outcomes(site), "illegal fault outcome")
    phase = status["status"]
    if phase == "absent":
        equal(status, {"status": "absent"})
        return phase
    drop = phase == "dropped" or site == REPLACE
    equal(status["operation"], 2 if drop else 1)
    equal(status["parent"], {"generation": 1, "plan": "scan"} if drop else None)
    active = {"generation": 2, "plan": "indexed"} if site == REPLACE else {"generation": 1, "plan": "scan"}
    equal(status["active"], active if phase == "active" else None)
    equal(status["start"], boundary(current if drop else initial))
    equal(status["at"], boundary(initial if site == "after" else current))
    equal(status["reason"], "operator" if phase == "cancelled" else None)
    equal([status["copied"], status["applied"]], [0, 0])
    equal(status["retained"], int(site == "catchup") if phase == "pending" else 0)
    if phase == "pending":
        require(type(status["started_ms"]) is int and status["started_ms"] > 0, "missing build deadline")
    else:
        equal(status["started_ms"], None)
    return phase


def exercise(run, base, proof, site, ms130_query=None):
    replace = site == REPLACE and ms130_query in (6, 7)
    replay = site == "after" and ms130_query in (1, 3)
    if site not in SITES and not replace and not replay:
        raise ValueError("unknown lifecycle fault site")
    equal, require, record = base.equal, proof.require, proof.record

    def check_view(value, *, generation, plan, cut, sequence, counts):
        if ms130_query is None:
            verify_view(value, generation=generation, plan=plan, cut=cut, sequence=sequence, counts=counts)
        else:
            from native_ms130_oracle import snapshot as sql_bag, verify_view as check_bag
            check_bag(value, query=ms130_query, generation=generation, plan=plan, cut=cut,
                      sequence=sequence, bag=sql_bag(run.sql, ms130_query))

    def control(ask, command, status):
        got = ask(command)
        equal(got["status"], status)
        record("fault_control", site=site, command=command.split()[0], status=status)
        return got

    remote = site in REMOTE or replace
    with run.process("init", fault="manual" if remote else site, kill=True, delayed=remote) as (ask, child):
        ready = ask()
        initial = run.snapshot()
        equal(ready, {"ready": initial["cut"]})
        run.observe(ask, initial)
        check_view(ask("view"), generation=None, plan=None, cut=None, sequence=None, counts=None)
        current = initial
        build = f"build 1 0 {initial['cut']}"
        if site != "before-build" and site != "build-durable":
            control(ask, build, "pending")
        if site == "backfill":
            blocked = "step 1"
        elif site == "catchup":
            control(ask, "step 1", "pending")
            current = run.change(initial, "INSERT INTO orders VALUES (105,9,-1);", [("O", 105)])
            run.observe(ask, current)
            blocked = "verify 1"
        elif site in ("before-build", "build-durable"):
            blocked = build
        elif site.startswith("cancel-"):
            blocked = "cancel 1"
        else:
            control(ask, "verify 1", "verified")
            if replay:
                control(ask, f"activate 1 {current['cut']}", "active")
                blocked = "source"
            elif replace:
                control(ask, f"activate 1 {current['cut']}", "active")
                control(ask, f"build 2 1 {current['cut']}", "pending")
                control(ask, "verify 2", "verified")
                blocked = f"activate 2 {current['cut']}"
            elif site.startswith("drop-"):
                control(ask, f"activate 1 {current['cut']}", "active")
                blocked = f"drop 2 1 {current['cut']}"
            else:
                blocked = f"activate 1 {current['cut']}"
        expected_generation = 1 if replay or replace or site.startswith("drop-") else None
        counts, positive = snapshot(run.sql)
        check_view(ask("view"), generation=expected_generation,
                    plan="scan" if expected_generation else None, cut=current["cut"],
                    sequence=current["sequence"], counts=counts)
        if run.count == 5:
            equal(ask("r4")["rows"], [list(pair) for pair in sorted(positive.items())])
        if remote:
            run.bucket.arm("stall")
        if replay:
            current = run.change(initial, "INSERT INTO orders VALUES (105,9,-1);", [("O", 105)])
        else:
            print(blocked, file=child.stdin, flush=True)
        if remote:
            run.bucket.wait()
            require(not select.select([child.stdout], [], [], 0.15)[0], "reply during WAL upload")
            equal(run.slot_status()["confirmed"], current["cut"])
        else:
            equal(base.line(child.stderr), f"HIT {site}")
            if site == "cancel-durable" and getattr(run, "case", None) == "ms140":
                proof.stop_at_idle(child, run.bucket)
                require(not select.select([child.stdout], [], [], 0)[0], "premature cancellation reply")
        if replay:
            equal(run.slot_status()["confirmed"], initial["cut"])
        record("fault_hit", site=site, command=blocked.split()[0], cut=current["cut"])

    if remote:
        require(run.bucket.active(), "missing predecessor PUT")
        action = "lose" if replace else REMOTE[site]
        run.bucket.release(action)
        run.drain()
        record("upload_resolved", site=site, action=action)

    # No PostgreSQL connection is supplied to this worker. It must recover from Silo.
    cold = time.monotonic_ns()
    with run.worker("inspect-stale") as child:
        value = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), "")
    require(time.monotonic_ns() - cold <= 20_000_000_000, "cold inspection deadline")
    run.drain()
    observed, status = value.pop("view"), value.pop("lifecycle")
    proof.verify_inspection(value, current, run.count)
    phase = check_status(status, site, initial, current, equal, require)
    counts, _ = snapshot(run.sql)
    generation = (2 if replace else 1) if phase == "active" else None
    plan = "indexed" if replace else "scan"
    check_view(observed, generation=generation, plan=plan if generation else None,
                cut=current["cut"], sequence=current["sequence"], counts=counts)
    slot = run.slot_status()
    equal([slot["active"], slot["confirmed"]], [False, initial["cut"] if replay else current["cut"]])
    record("fault_inspection", site=site, phase=phase, cut=current["cut"],
           sequence=current["sequence"], elapsed_ns=time.monotonic_ns() - cold)
    _, drained = proof.drain_process(run, expected_files=0, expected_continuation="Low",
                                     expected_ready_tail=896, allow_prior_expiring=True)
    equal(drained["continuation"], "Low")
    # Let the superseded logs reach GC age before renewing the build grant.
    time.sleep(1.2)
    record("recovery_gc_age", seconds=1.2)

    with run.process(fault="redeliver" if replay else "manual") as (ask, child):
        equal(ask(), {"ready": current["cut"]})
        if replay:
            equal(base.line(child.stderr), f"HIT duplicate {current['cut']} {current['sequence']}")
            record("ms130_duplicate", cut=current["cut"], sequence=current["sequence"])
        run.observe(ask, current)
        if replace:
            control(ask, f"activate 2 {current['cut']}", "active")
            current = run.change(current, "DELETE FROM orders WHERE order_id=102;", [("O", 102)])
            run.observe(ask, current)
            check_view(ask("view"), generation=2, plan="indexed", cut=current["cut"],
                       sequence=current["sequence"], counts=None)
            record("fault_continuation", site=site, generation=2, cut=current["cut"])
            return
        if phase == "absent":
            control(ask, build, "pending")
            phase = "pending"
        if phase == "pending":
            control(ask, build, "pending")
            control(ask, f"activate 1 {current['cut']}", "rejected")
            if site.startswith("cancel-"):
                control(ask, "cancel 1", "cancelled")
                phase = "cancelled"
            else:
                control(ask, "verify 1", "verified")
                control(ask, f"activate 1 {current['cut']}", "active")
                phase = "active"
        if phase == "cancelled":
            control(ask, "cancel 1", "cancelled")
            control(ask, f"activate 1 {current['cut']}", "rejected")
            operation = 2
        elif phase == "dropped":
            control(ask, f"drop 2 1 {current['cut']}", "dropped")
            control(ask, "step 1", "rejected")
            operation = 3
        else:
            activation = initial if replay else current
            control(ask, f"activate 1 {activation['cut']}", "active")
            control(ask, "step 1", "rejected")
            operation = 1
        if operation != 1:
            control(ask, f"build {operation} 0 {current['cut']}", "pending")
            control(ask, f"verify {operation}", "verified")
            control(ask, f"activate {operation} {current['cut']}", "active")
        if site != "catchup" and not replay:
            current = run.change(current, "INSERT INTO orders VALUES (105,9,-1);", [("O", 105)])
            run.observe(ask, current)
        current = run.change(current, "INSERT INTO customers VALUES (9,'North');", [("C", 9)])
        run.observe(ask, current)
        counts, positive = snapshot(run.sql)
        require(counts != positive, "missing sign/predicate control")
        check_view(ask("view"), generation=operation, plan="scan", cut=current["cut"],
                    sequence=current["sequence"], counts=counts)
        record("fault_continuation", site=site, generation=operation, cut=current["cut"])


def fixed_schema(run, base, proof, site, *, capture=False):
    """No orders message is needed to notice an incompatible catalog."""
    reason = "online source mapping"
    equal = base.equal
    if site == "schema-init":
        run.sql(proof.NOTE)
        run.reject(reason, mode="init")
        run.drain()
        equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
        proof.record("schema_refusal", stage="before-slot")
        return

    with run.process("init", fault="manual", error=reason) as (ask, _):
        ready = ask()
        current = run.snapshot()
        cut = current["cut"]
        equal(ready, {"ready": cut})
        run.observe(ask, current)
        equal(ask(f"build 1 0 {cut}")["status"], "pending")
        equal(ask("verify 1")["status"], "verified")
        run.sql(proof.NOTE)
        change = base.commit(run.sql, "UPDATE customers SET region='South' WHERE customer_id=1;")
        proof.require(change > cut, "missing customer change")
    equal(run.slot_status()["confirmed"], cut)
    run.reject(reason)
    run.drain()
    equal(run.slot_status()["confirmed"], cut)
    proof.drain_process(run, expected_files=0, expected_continuation="Low",
                        expected_ready_tail=896, allow_prior_expiring=True)
    time.sleep(1.2)
    with run.worker("inspect-stale") as child:
        value = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), "")
    run.drain()
    status, view = value.pop("lifecycle"), value.pop("view")
    proof.verify_inspection(value, current, run.count)
    if capture:
        proof.record("inspection", actual=value)
    equal(view, {"error": "absent"})
    check_status(status, "before-activate", current, current, equal, proof.require)
    equal(run.slot_status()["confirmed"], cut)
    proof.record("schema_refusal", stage="live-and-resume", rejected=change, committed=cut, status=status)
