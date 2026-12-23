"""MS-120 loss of the worker while a lifecycle obligation is still outstanding."""
import json
import time

from native_lifecycle_oracle import snapshot, verify_view


def exercise(run, base, proof, site):
    equal, require, record = base.equal, proof.require, proof.record
    reason = {"exhaustion": "capacity", "expiry": "timeout", "pressure": "capacity", "retention": "capacity", "reclaim": None}[site]

    def active(value):
        counts, _ = snapshot(run.sql)
        verify_view(value, generation=1, plan="scan", cut=current["cut"],
                    sequence=current["sequence"], counts=counts)

    with run.process("init", fault="reclaim" if site == "reclaim" else "manual", kill=True) as (ask, child):
        ready = ask()
        current = run.snapshot()
        cut = current["cut"]
        equal(ready, {"ready": cut})
        run.observe(ask, current)
        equal(ask(f"build 1 0 {cut}")["status"], "pending")
        equal(ask("verify 1")["status"], "verified")
        equal(ask(f"activate 1 {cut}")["status"], "active")
        active(ask("view"))
        if site == "reclaim":
            # Capture the old generation's WAL before retiring its only binding.
            retired = {k for k, n in run.bucket.inventory().items() if "/wal/" in k and n}
            require(retired, "missing old WAL")
            run.bucket.arm("deletes")
            equal(ask(f"drop 2 1 {cut}")["status"], "dropped")
            equal(ask("view"), {"error": "absent"})
            ask("maintain")
            time.sleep(1.2)
            ask("collect")
            run.bucket.release()
            run.expected_failed_deletes = run.bucket.stats()["failed_deletes"]
            require(run.expected_failed_deletes > 0 and retired <= run.bucket.inventory().keys(),
                    "deletion fault or charge missing")
            record("failed_deletes", retired=sorted(retired), attempts=run.expected_failed_deletes)
            print("collect", file=child.stdin, flush=True)
            equal(base.line(child.stderr), "HIT reclaim")
            record("fault_hit", site=site)
        else:
            if site == "exhaustion":
                current, cutoff = proof.gc_boundary(run, current, ask)
                cut = current["cut"]
                active(ask("view"))
                time.sleep(2.3)
                record("settled", objects=ask("collect")["objects"])
                refs = ask("references")
                equal(refs["inventory"]["verified_suffix_files"], 0)
                equal(refs["recovery"], {"continuation": "Normal", "ready_tail": 1080})
                watermark = refs["head"]["replay_after_wal_id"]
            status = ask(f"build 2 1 {cut}")
            equal(status["status"], "pending")
            equal(ask("step 2")["copied"], 4)
            for i in range(5 if site == "retention" else 1):
                if i == 0 and site == "retention":
                    equal(ask("begin"), {"ok": True})
                    current = run.change(current, proof.A, [("O", 102), ("C", 3), ("O", 104)], freeze=True)
                    run.feedback(current["cut"])
                    equal(ask("sales"), {"error": "expired"})
                    equal(ask("end"), {"error": "expired"})
                else:
                    current = run.change(current, f"UPDATE orders SET amount={11+i} WHERE order_id=101;",
                                         [("O", 101)])
                run.observe(ask, current)
                active(ask("view"))
                progress = ask("status")
                record("pending_progress", status=progress)
                if i < 4:
                    equal((progress["retained"], progress["status"]), (i+1, "pending"))
                else:
                    equal((progress["retained"], progress["status"], progress["reason"]),
                          (0, "cancelled", "capacity"))
                    equal(ask(f"activate 2 {current['cut']}")["status"], "rejected")

    if site == "exhaustion":
        # Start at ordinary pressure. Reclaim exactly the old synthetic SSTs,
        # keeping enough ineligible debt to require terminal cancellation.
        before = run.bucket.inventory()
        eligible, sentinel = proof.seed_inventory(run, 256, sum(before.values()), cutoff,
                                                   eligible_objects=256 - len(before) - 80)
        time.sleep(1.1)
        before = run.bucket.inventory()
        equal(len(before), 256)
        run.bucket.arm("deletes")
        run.reject("after offline collection", mode="inspect-stale")
        run.bucket.release()
        run.expected_failed_deletes = run.bucket.stats()["failed_deletes"]
        require(run.expected_failed_deletes > 0, "missing deletion failure")
        run.drain()
        proof.assert_failed_delete_inventory(run, before, eligible, sentinel)
        record("failed_deletes", attempts=run.expected_failed_deletes, objects=len(before))
        run.reject("after offline collection", mode="inspect-stale")
        run.drain()
        after = run.bucket.inventory()
        require(80 <= len(after) < 192 and sentinel in after and set(eligible).isdisjoint(after),
                "unconfirmed pressure relief")
        record("pressure_relief", objects=len(after), released=len(eligible))
        # Interrupt the durable owner before its flush, then interrupt mandatory maintenance.
        with run.worker("inspect-stale", fault="owner-durable") as child:
            require(base.line(child.stderr).startswith("OWNER_EPOCH "), "missing owner")
            equal(base.line(child.stderr), "HIT owner-durable")
            child.kill()
            equal(child.wait(timeout=5), -9)
        run.drain()
        record("fault_hit", site="owner-durable")
        # Build, input, fence and the unflushed owner.
        bounds = dict(expected_files=4, expected_replay_after=watermark, expected_continuation="Low",
                      expected_ready_tail=896, allow_prior_expiring=True)
        for _ in range(2):
            proof.drain_process(run, fault="drain-owner-before-flush", **bounds)
        _, drained = proof.drain_process(run, **bounds)
        equal((drained["ready_tail"], drained["continuation"]), (709, "Low"))
    elif site == "pressure":
        # No live worker. These unreachable future SSTs cannot earn deletion credit.
        before = run.bucket.inventory()
        _, sentinel = proof.seed_inventory(run, 80, sum(before.values()), int(time.time()*1000),
                                           eligible_objects=0)
    elif site == "expiry":
        time.sleep(20.1)
    cold = time.monotonic_ns()
    with run.worker("inspect-stale") as child:
        value = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), "")
    require(time.monotonic_ns() - cold <= 20_000_000_000, "cold inspection deadline")
    run.drain()
    status, view = value.pop("lifecycle"), value.pop("view")
    proof.verify_inspection(value, current, run.count)
    equal((status["operation"], status["parent"], status["reason"], status["retained"]),
          (2, {"plan": "scan", "generation": 1}, reason, 0))
    equal(status["at"]["end"], current["cut"])
    if site == "reclaim":
        equal((view, status["status"], status["active"]), ({"error":"absent"}, "dropped", None))
    else:
        active(view)
        equal(status["status"], "cancelled")
        equal(status["active"], {"generation": 1, "plan": "scan"})
    record("pressure_recovered", site=site, status=status, elapsed_ns=time.monotonic_ns()-cold)
    if site != "exhaustion":
        proof.drain_process(run, expected_files=0, expected_continuation="Low",
                            expected_ready_tail=896, allow_prior_expiring=True)
    with run.process(fault="manual") as (ask, _):
        equal(ask(), {"ready": current["cut"]})
        run.observe(ask, current)
        equal(ask(f"activate 2 {current['cut']}")["status"], "rejected")
        if site in ("exhaustion", "pressure"):
            require(sentinel in run.bucket.inventory(), "premature reclamation")
            equal(ask(f"build 3 1 {current['cut']}")["status"], "rejected")
        current = run.change(current, "INSERT INTO orders VALUES (106,1,2);", [("O", 106)])
        run.observe(ask, current)
        if site == "reclaim":
            equal(ask("view"), {"error":"absent"})
            time.sleep(1.2)
            settled = ask("collect")
            require(retired.isdisjoint(run.bucket.inventory()), "retired WAL not reclaimed")
            record("reclaimed", objects=settled["objects"], bytes=settled["bytes"])
        else:
            active(ask("view"))
        record("pressure_continuation", cut=current["cut"], elapsed_ns=time.monotonic_ns()-cold)
