"""Runnable MS-149 Sales dashboard on the disposable PostgreSQL/Silo fixture."""
import argparse
import hashlib
import json
from pathlib import Path
import signal
import tempfile
import time

from benchmark_native_overlap import clock_pair, source_commit
from native_lifecycle_fixture import fixture, replacement
from native_ms140_faults import Subscription
from native_ms140_oracle import boundary, sales
from native_ms145_diagnostic import Q4_SQL, check_exclusion


equal, require = replacement.base.equal, replacement.require
ROOT = Path(__file__).resolve().parents[1]
CLEANUP_SQL = """
    DELETE FROM orders WHERE order_id IN (102, 103);
    DELETE FROM customers WHERE customer_id = 2;
"""
TRANSACTIONS = (
    ("move customer 1 to West and insert order 102",
     "UPDATE customers SET region='West' WHERE customer_id=1; INSERT INTO orders VALUES (102,1,20);",
     [('C', 1), ('O', 102)], ('West', 2, 3000)),
    ("correct order 102 to 18.50",
     "UPDATE orders SET amount=18.50 WHERE order_id=102;",
     [('O', 102)], ('West', 2, 2850)),
    ("delete order 101",
     "DELETE FROM orders WHERE order_id=101;",
     [('O', 101)], ('West', 1, 1850)),
    ("insert order 103 for 5.00",
     "INSERT INTO orders VALUES (103,1,5.00);",
     [('O', 103)], ('West', 2, 2350)),
)
SEED = ('North', 1, 1000)


class Dashboard:
    """Text output cached only from complete, committed SQLite application state."""

    def __init__(self):
        self.position = None
        self.bag = None
        self.connected = False
        self.reason = "waiting for the seed snapshot"

    def stale(self, reason, *, connected):
        self.connected, self.reason = connected, reason
        return self.render()

    def commit(self, client):
        if client.position is None or client.cursor is None:
            raise AssertionError("cannot display an uncommitted client position")
        self.position = client.position
        self.bag = dict(client.bag('sales'))
        self.connected, self.reason = True, None
        return self.render()

    def render(self):
        lines = [
            "Regional Sales",
            f"Connection: {'CONNECTED' if self.connected else 'DISCONNECTED'}",
        ]
        if self.position is None:
            lines.append(f"Freshness: STALE — {self.reason}")
            lines.append("No committed Sales snapshot")
            return "\n".join(lines)
        sequence, cut = self.position
        freshness = (f"Caught up through sequence={sequence} cut={cut}"
                     if self.reason is None else f"STALE — {self.reason}")
        lines.extend((f"Freshness: {freshness}", "Region · orders · revenue (cents) · multiplicity"))
        if not self.bag:
            lines.append("(no regions)")
        for row, multiplicity in sorted(self.bag.items()):
            if (type(row) is not tuple or len(row) != 3 or type(row[0]) is not str
                    or type(row[1]) is not int or type(row[2]) is not str
                    or type(multiplicity) is not int or multiplicity <= 0):
                raise AssertionError("invalid committed Sales row")
            lines.append(f"{row[0]} · {row[1]} · {row[2]} · {multiplicity}")
        return "\n".join(lines)


def expected_bag(value):
    region, count, cents = value
    return {(region, count, str(cents)): 1}


def verify_state(state, expected, label):
    actual = sales(state)
    if actual != expected_bag(expected):
        raise AssertionError(f"{label}: independent PostgreSQL Sales result differs")
    return actual


def commit_mono_ns(run, xid):
    value = run.sql(
        f"SELECT (extract(epoch FROM pg_xact_commit_timestamp('{xid}'::xid))"
        " * 1000000000)::numeric(30,0)::text"
    )
    require(value.isdigit(), "source commit timestamp unavailable")
    mono, wall, bracket = clock_pair()
    require(bracket <= 10_000_000, "commit clock sample exceeded 10 ms")
    return mono + int(value) - wall, bracket


def verify_application_state(sub, state, expected, label):
    actual = verify_state(state, expected, label)
    equal(sub.client.position, boundary(state)[:2])
    require(sub.client.bag('sales') == actual, f"{label}: committed client bag differs")


def display_committed(dashboard, client):
    output = dashboard.commit(client)
    print(output, flush=True)
    return time.monotonic_ns()


def q4_check(state, proof):
    # run.observe checks the configured Q4 EXISTS result against its separate PostgreSQL query.
    require('r4' in state and state['r4']['status'] == 'active', "Q4 EXISTS companion unavailable")
    proof.record("ms149_q4_exists", boundary=boundary(state), rows=len(state['r4']['rows']))


def wire_totals(stats):
    operations = stats.get('wire_operations')
    if not isinstance(operations, dict):
        return None
    return {
        "requests": sum(value["requests"] for value in operations.values()),
        "request_bytes": sum(value["request_bytes"] for value in operations.values()),
        "response_bytes": sum(value["response_bytes"] for value in operations.values()),
    }


def exercise(run, proof, directory, launch_ns):
    run.ms140_sql = Q4_SQL
    run.ms147 = True
    equal(run.sql("SHOW server_version_num"), "180007")
    setup_cut, setup_xid = source_commit(run.sql, CLEANUP_SQL)
    cleaned = run.sql("""
        SELECT json_build_object(
          'customers', (SELECT coalesce(json_agg(json_build_array(customer_id,region)
                             ORDER BY customer_id),'[]') FROM customers),
          'orders', (SELECT coalesce(json_agg(json_build_array(order_id,customer_id,(amount*100)::bigint)
                          ORDER BY order_id),'[]') FROM orders))
    """)
    equal(json.loads(cleaned),
          {"customers": [[1, "North"]], "orders": [[101, 1, 1000]]})
    proof.record("ms149_seed_preflight", cleanup_cut=setup_cut, source_rows=2,
                 customer_ids=[1], order_ids=[101])

    root = directory / "slot-0"
    root.mkdir(mode=0o700)
    sub = Subscription(0, run.ms140_credentials[0], str(root), proof)
    dashboard = Dashboard()
    measurements = {"transactions": []}
    initial_registration_ns = None
    try:
        with run.process("init", fault="manual", kill=True) as (ask, _):
            ready = ask()
            seed = run.snapshot()
            equal(ready, {"ready": seed["cut"]})
            run.observe(ask, seed)
            q4_check(seed, proof)
            seed_expected = expected_bag(SEED)
            require(verify_state(seed, SEED, "seed") == seed_expected,
                    "seed: complete Sales bag differs")
            equal(ask("grant 0 1 1"), {"status": "granted", "revision": 1})
            sub.register(ask)
            initial_registration_ns = time.monotonic_ns()
            sub.unit(ask, seed, snapshot=True)
            sub.ack(ask)
            equal(sub.ack_token, sub.applied_token)
            seed_commit_ns, seed_clock_uncertainty = commit_mono_ns(run, setup_xid)
            verify_application_state(sub, seed, SEED, "seed")
            seed_display_ns = display_committed(dashboard, sub.client)
            seed_latency = seed_display_ns - seed_commit_ns
            measurements["seed_commit_to_display_seconds"] = seed_latency / 1e9
            measurements["seed_clock_bracket_ns"] = seed_clock_uncertainty
            measurements["launch_to_first_display_seconds"] = (time.monotonic_ns() - launch_ns) / 1e9
            proof.record("ms149_first_display", position=dashboard.position,
                         seed_commit_to_display_seconds=measurements["seed_commit_to_display_seconds"],
                         launch_to_first_display_seconds=measurements["launch_to_first_display_seconds"])

            states = [seed]
            for index, (label, statement, keys, expected) in enumerate(TRANSACTIONS[:3], start=1):
                if index == 2:
                    previous_generation, previous_binding = sub.generation, sub.binding
                    previous_directory, previous_position = sub.client_directory, sub.client.position
                    disconnect_ns = time.monotonic_ns()
                    sub.close()
                    print(dashboard.stale("client disconnected; retaining last committed result",
                                          connected=False), flush=True)
                    state = run.change(states[-1], statement, keys)
                    run.observe(ask, state)
                    q4_check(state, proof)
                    equal(dashboard.position, previous_position)
                    sub.reopen()
                    reconnect_seconds = (time.monotonic_ns() - disconnect_ns) / 1e9
                    equal((sub.generation, sub.binding, sub.client_directory),
                          (previous_generation, previous_binding, previous_directory))
                    equal(sub.client.position, previous_position)
                    print(dashboard.stale("transport reconnected; waiting for a complete delivery unit",
                                          connected=True), flush=True)
                    proof.record("ms149_same_grant_resume",
                                 generation=sub.generation, binding_reused=True,
                                 cursor_before=previous_position, disconnected_seconds=reconnect_seconds)
                else:
                    state = run.change(states[-1], statement, keys)
                    run.observe(ask, state)
                    q4_check(state, proof)

                commit_ns, uncertainty = commit_mono_ns(run, state["lineage"]["receipt"][1])
                sub.unit(ask, state, snapshot=False)
                sub.ack(ask)
                equal(sub.ack_token, sub.applied_token)
                verify_application_state(sub, state, expected, f"step {index}")
                latency = display_committed(dashboard, sub.client) - commit_ns
                measurements["transactions"].append({
                    "step": index, "commit_to_display_seconds": latency / 1e9,
                    "clock_bracket_ns": uncertainty,
                })
                proof.record("ms149_transaction",
                             step=index, source_position=dashboard.position,
                             commit_to_display_seconds=latency / 1e9,
                             multiplicities=[list(row) + [weight] for row, weight in sorted(dashboard.bag.items())])
                states.append(state)

            state3 = states[-1]
            require(sub.applied_token == sub.ack_token, "protected signed acknowledgement unsettled")
            replacement_started_ns = time.monotonic_ns()
            print(dashboard.stale("supervised writer replacement; awaiting recovery",
                                  connected=False), flush=True)

        require(run.last_drain_reconciled and not run.bucket.active(), "old writer did not drain")
        require(not run.bucket.pending_puts and not run.bucket.unresolved_puts,
                "old writer mutation finality is uncertain")
        old_slot = run.slot_status()
        equal((old_slot["active"], old_slot["confirmed"]), (False, state3["cut"]))
        proof.record("ms149_writer_excluded", confirmed_cut=old_slot["confirmed"],
                     active=old_slot["active"], pending_mutations=0, unresolved_mutations=0)

        with run.process(fault="manual") as (ask, _):
            ready = ask()
            writer_ready_ns = time.monotonic_ns()
            equal(ready, {"ready": state3["cut"]})
            measurements["writer_stop_to_ready_seconds"] = (writer_ready_ns - replacement_started_ns) / 1e9
            run.observe(ask, state3)
            equal(sub.pull(ask)["error"], "RS_CURSOR_EXPIRED")
            proof.record("ms149_old_grant_denied", generation=sub.generation,
                         result="RS_CURSOR_EXPIRED")
            wait_seconds = max(0, (initial_registration_ns + 5_100_000_000 - time.monotonic_ns()) / 1e9)
            if wait_seconds:
                time.sleep(wait_seconds)
            acquisition_gap = (time.monotonic_ns() - initial_registration_ns) / 1e9
            require(acquisition_gap >= 5.1, "subscription reacquisition throttle was not observed")
            proof.record("ms149_acquisition_throttle", minimum_seconds=5.0,
                         measured_gap_seconds=acquisition_gap, explicit_wait_seconds=wait_seconds)
            old_binding = sub.binding
            old_generation = sub.generation
            sub.register(ask)
            require(sub.binding != old_binding and sub.generation == old_generation + 1,
                    "reacquisition did not create a new binding and generation")
            print(dashboard.stale("new grant registered; waiting for a fresh snapshot",
                                  connected=True), flush=True)
            sub.unit(ask, state3, snapshot=True)
            sub.ack(ask)
            equal(sub.ack_token, sub.applied_token)
            verify_application_state(sub, state3, TRANSACTIONS[2][3], "reacquired step 3 snapshot")
            display_committed(dashboard, sub.client)
            proof.record("ms149_reacquired_snapshot", generation=sub.generation,
                         source_position=dashboard.position,
                         source_state=TRANSACTIONS[2][3], snapshot=True)

            _, statement, keys, expected = TRANSACTIONS[3]
            state4 = run.change(state3, statement, keys)
            run.observe(ask, state4)
            q4_check(state4, proof)
            commit_ns, uncertainty = commit_mono_ns(run, state4["lineage"]["receipt"][1])
            sub.unit(ask, state4, snapshot=False)
            sub.ack(ask)
            equal(sub.ack_token, sub.applied_token)
            verify_application_state(sub, state4, expected, "step 4")
            latency = display_committed(dashboard, sub.client) - commit_ns
            measurements["transactions"].append({
                "step": 4, "commit_to_display_seconds": latency / 1e9,
                "clock_bracket_ns": uncertainty,
            })
            proof.record("ms149_transaction", step=4, source_position=dashboard.position,
                         commit_to_display_seconds=latency / 1e9,
                         multiplicities=[list(row) + [weight] for row, weight in sorted(dashboard.bag.items())])

        run.drop(state4["cut"])
        run.check_budget()
        stats = run.bucket.stats()
        metrics = {
            "silo_requests": stats["requests"],
            "peak_objects": stats["peak_count"],
            "peak_object_bytes": stats["peak_bytes"],
            "wire": wire_totals(stats),
            "optional_object_request_byte_counters": "available" if wire_totals(stats) is not None else "unavailable",
            "worker_rss_source": "per-worker peak_rss_bytes exit records in the run log",
            "writer_stop_to_ready_seconds": measurements["writer_stop_to_ready_seconds"],
        }
        measurements["resources"] = metrics
        proof.record("ms149_measurements", **metrics,
                     transactions=measurements["transactions"],
                     launch_to_first_display_seconds=measurements["launch_to_first_display_seconds"],
                     seed_commit_to_display_seconds=measurements["seed_commit_to_display_seconds"])
        proof.record("ms149_complete", exact_states=5, same_grant_live_resume=True,
                     replacement_snapshot=True, final_live_update=True)
        return measurements
    finally:
        sub.close()


def main():
    launch_ns = time.monotonic_ns()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    check_exclusion()
    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    source_revision, tree_sha256 = replacement.source_pin(ROOT)
    signal.signal(signal.SIGALRM, replacement.base.timeout)
    with fixture(source_revision, tree_sha256, binary, digest, 5, "ms140",
                 profile="ms148-extended") as resources:
        run, _, proof = resources
        with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
            measurements = exercise(run, proof, Path(scratch), launch_ns)
    print(f"MS-149 demo passed: 5/5 exact Sales states; setup {measurements['launch_to_first_display_seconds']:.3f}s; "
          "disposable PostgreSQL/Silo cleanup verified.", flush=True)


if __name__ == "__main__":
    main()
