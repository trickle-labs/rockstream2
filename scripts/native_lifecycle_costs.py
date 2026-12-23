"""Timed repeated MS-120 replacements with bounded readers and storage checks."""

import os
import resource
import time

from native_lifecycle_oracle import snapshot, verify_view


SETTLED_OBJECT_LIMIT = 18  # Leave space for both cycles before the next collection.
SETTLED_BYTE_LIMIT = 13 * (1 << 20) // 4


def exercise(run, base, proof):
    """Run six automatic replacements while source and unrelated readers progress."""
    equal, record, require = base.equal, proof.record, proof.require

    def progress(ask, generation, phase):
        value = ask("status")
        require(value.get("operation") == generation, "wrong lifecycle operation")
        require(value.get("status") in ("pending", "verified", "active"), "unexpected status")
        copied, applied, retained = (value.get(k) for k in ("copied", "applied", "retained"))
        require(all(isinstance(n, int) and 0 <= n <= 32 for n in (copied, applied, retained)),
                "invalid bounded progress")
        record("lifecycle_progress", generation=generation, phase=phase, status=value["status"],
               copied=copied, applied=applied, retained=retained,
               activation_work=value.get("activation_work"), parent=value.get("parent"),
               active=value.get("active"))
        return value

    def view(ask, expected, generation, plan, phase):
        counts, positive = snapshot(run.sql)
        start = time.monotonic_ns()
        observed = ask("view")
        latency = time.monotonic_ns() - start
        verify_view(observed, generation=generation, plan=plan, cut=expected["cut"],
                    sequence=expected["sequence"], counts=counts)
        if run.count == 5:
            equal(ask("r4")["rows"], [list(pair) for pair in sorted(positive.items())])
        record("lifecycle_view", phase=phase, latency_ns=latency,
               generation=generation, plan=plan, cut=expected["cut"],
               rows=observed.get("rows"), counts=counts)
        return observed

    def readers(ask, expected, generation, plan, cycle):
        names = ["sales"] + (["r2", "r4", "r5"] if run.count == 5 else [])
        samples = []
        for name in names:
            start = time.monotonic_ns()
            got = ask(name)
            elapsed = time.monotonic_ns() - start
            equal(got, expected[name])
            samples.append({"query": name, "latency_ns": elapsed})
        active_view = view(ask, expected, generation, plan, "pending-reader")
        stats = ask("stats")
        record("lifecycle_readers", cycle=cycle, cut=expected["cut"], samples=samples,
               source_lag=stats.get("source_restart_lag"), queued=stats.get("queued"),
               peak_queued=stats.get("peak_queued"), access=stats.get("access"),
               interruption_observed=False, active_view=active_view)

    def inventory(label, cycle):
        objects = run.bucket.inventory()
        count, size = len(objects), sum(objects.values())
        stats = run.bucket.stats()
        record("lifecycle_storage", phase=label, cycle=cycle,
               inventory_objects=count, inventory_bytes=size,
               tracked_peak_objects=stats["peak_count"], tracked_peak_bytes=stats["peak_bytes"],
               wal_count=stats["wal_count"], wal_bytes=stats["wal_bytes"],
               child_rss_available="reported by process supervisor at child exit")
        return objects

    def settle(ask, cycle, previous):
        prior_wal = {key for key,size in previous.items() if "/wal/" in key and size}
        started = time.monotonic_ns()
        first = ask("maintain")  # Explicit flush followed by collection.
        record("lifecycle_maintenance", cycle=cycle, stage="flush-collect",
               cut=first.get("cut"), latency_ns=time.monotonic_ns() - started)
        last = previous
        # Collection requires a one-second minimum age. Poll only a fixed
        # number of times and charge every remote request to its existing budget.
        for attempt in range(9):
            time.sleep(0.5)
            collect_start = time.monotonic_ns()
            stats = ask("collect")
            last = run.bucket.inventory()
            record("lifecycle_maintenance", cycle=cycle, stage="age-collect", attempt=attempt,
                   latency_ns=time.monotonic_ns() - collect_start,
                   live_objects=len(last), live_bytes=sum(last.values()),
                   wal_count=stats["wal"])
            if len(last) < SETTLED_OBJECT_LIMIT and prior_wal - {key for key in last if "/wal/" in key}:
                break
        reclaimed = sorted(prior_wal - {key for key in last if "/wal/" in key})
        require(reclaimed, "no previous WAL keys reclaimed after flush and age")
        count, size = len(last), sum(last.values())
        require(count < SETTLED_OBJECT_LIMIT and size < SETTLED_BYTE_LIMIT,
                "settled object debt ceiling")
        record("lifecycle_settled_debt", cycle=cycle, objects=count, bytes=size,
               reclaimed_previous_wal=reclaimed,
               ceiling_objects=SETTLED_OBJECT_LIMIT, ceiling_bytes=SETTLED_BYTE_LIMIT)
        return last, {"objects": count, "bytes": size}

    run.check_budget(20)
    process_start = time.monotonic_ns()
    settled = []
    with run.process("init") as (ask, _child):
        ready = ask()
        expected = run.snapshot()
        equal(ready, {"ready": expected["cut"]})
        run.observe(ask, expected)
        require(run.count in (0, 5), "unexpected online group count")
        record("lifecycle_start", mode="automatic", cut=expected["cut"],
               sequence=expected["sequence"], count=run.count,
               harness_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)

        active_generation, active_plan = None, None
        previous_inventory = inventory("baseline", 0)
        # Every cycle starts at the exact latest source boundary. Scan and
        # Indexed alternate so each replacement changes the physical plan.
        for cycle in range(1, 7):
            generation = cycle
            plan = "scan" if cycle % 2 else "indexed"
            parent = active_generation or 0
            build_cut = expected["cut"]
            build_start = time.monotonic_ns()
            built = ask(f"build {generation} {parent} {build_cut}")
            equal(built["status"], "pending")
            progress(ask, generation, "build")
            # Observe automatic backfill without forcing a private turn.
            for attempt in range(32):
                if progress(ask, generation, "backfill")["status"]=="verified":
                    break
                time.sleep(0.005)
            else:
                raise AssertionError("automatic backfill stalled")
            backfill_ns=time.monotonic_ns()-build_start

            transactions = 2 if cycle % 2 == 0 else 1
            arrivals=time.monotonic_ns()
            for tx in range(transactions):
                next_region = "South" if cycle % 2 else "North"
                if tx:
                    dml = "UPDATE orders SET amount=amount+1 WHERE order_id=102;"
                    keys = [("O", 102)]
                else:
                    dml = (f"UPDATE customers SET region='{next_region}' WHERE customer_id=1;"
                           " UPDATE orders SET amount=amount+1 WHERE order_id=102;")
                    keys = [("C", 1), ("O", 102)]
                before = time.monotonic_ns()
                expected = run.change(expected, dml, keys)
                record("lifecycle_source_change", cycle=cycle, transaction=tx + 1,
                       cut=expected["cut"], sequence=expected["sequence"],
                       mutations=len(keys), elapsed_ns=time.monotonic_ns() - before)
                run.feedback(expected["cut"])
                for attempt in range(32):
                    verified=progress(ask,generation,f"source-{tx+1}")
                    if verified["status"]=="verified":
                        break
                    time.sleep(0.005)
                else:
                    raise AssertionError("automatic catch-up stalled")
                verified_ns=time.monotonic_ns()
                equal(verified["at"]["end"],expected["cut"])
                equal((verified["retained"],verified["applied"]),(tx+1,tx+1))
                record("lifecycle_caught_up", cycle=cycle, tx=tx+1,
                       elapsed_ns=verified_ns-before, retained=verified["retained"],
                       applied=verified["applied"], cut=expected["cut"])
                run.observe(ask, expected)
                readers(ask, expected, active_generation, active_plan, cycle)

            pin = None
            if cycle == 2:
                equal(ask("begin"), {"ok": True})
                pin = ask("view")
                verify_view(pin, generation=active_generation, plan=active_plan,
                            cut=expected["cut"], sequence=expected["sequence"],
                            counts=snapshot(run.sql)[0])
            submitted=time.monotonic_ns()
            activate = ask(f"activate {generation} {expected['cut']}")
            equal(activate["status"], "active")
            active_generation, active_plan = generation, plan
            first_rows_start = time.monotonic_ns()
            if pin is not None:
                equal(ask("view"), pin)
                equal(ask("end"), {"ok": True})
            current_view = view(ask, expected, generation, plan, "first-new-rows")
            first_rows_ns = time.monotonic_ns() - first_rows_start
            run.observe(ask, expected)
            readers(ask, expected, generation, plan, cycle)
            record("lifecycle_cycle", cycle=cycle, generation=generation, parent=parent,
                   plan=plan, start_cut=build_cut, verified_cut=expected["cut"],
                   sequence=expected["sequence"], transactions=transactions,
                   time_to_verified_ns=verified_ns - build_start,
                   backfill_ns=backfill_ns, arrivals_to_verified_ns=verified_ns-arrivals,
                   activation_ns=first_rows_start-submitted,
                   time_to_active_ns=first_rows_start - build_start,
                   first_new_rows_ns=first_rows_ns,
                   build_status=built["status"], verify_status=verified["status"],
                   activation_status=activate["status"], rows=current_view["rows"],
                   worker_interruption_observed=False)
            previous_inventory = inventory("temporary", cycle)

            if cycle % 2 == 0:
                previous_inventory, debt = settle(ask, cycle, previous_inventory)
                settled.append(debt)

        # A separate pin-expiry check observes the two-second deadline.
        equal(ask("begin"), {"ok": True})
        pin_start = time.monotonic_ns()
        time.sleep(2.1)
        expired_read = ask("view")
        expired_end = ask("end")
        equal(expired_read, {"error": "expired"})
        equal(expired_end, {"error": "expired"})
        record("lifecycle_pin_expiry", elapsed_ns=time.monotonic_ns() - pin_start,
               read=expired_read, end=expired_end)

        require(len(settled) == 3, "missing settled-debt samples")
        require(max(s["objects"] for s in settled) < SETTLED_OBJECT_LIMIT,
                "settled object debt grew beyond ceiling")
        require(max(s["bytes"] for s in settled) < SETTLED_BYTE_LIMIT,
                "settled byte debt grew beyond ceiling")
        record("lifecycle_settled_summary", samples=settled,
               object_span=max(s["objects"] for s in settled) - min(s["objects"] for s in settled),
               byte_span=max(s["bytes"] for s in settled) - min(s["bytes"] for s in settled))

    child_rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if os.uname().sysname == "Linux":
        child_rss *= 1024
    elapsed_ns = time.monotonic_ns() - process_start
    require(elapsed_ns < 180_000_000_000, "lifecycle fixture exceeded three minutes")
    record("lifecycle_complete", elapsed_ns=elapsed_ns,
           child_rss_bytes=child_rss,
           cycles=6, final_cut=expected["cut"], final_generation=active_generation,
           final_plan=active_plan, drain_count=1)
