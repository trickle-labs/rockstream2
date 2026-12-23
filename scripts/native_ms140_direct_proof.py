"""Integrated direct-write receipt and protected-read cold-recovery proof."""
import importlib.util
import json
import re
import time
from collections import Counter
from pathlib import Path

import benchmark_native_overlap as overlap
import native_ms140_sql as sql_matrix
from native_ms140_oracle import sales

_spec = importlib.util.spec_from_file_location(
    "ms140_direct_sales", Path(__file__).with_name("check-native-ms140.py")
)
_driver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_driver)

CASES = ("direct-pin-cold",)
QUERY = 8  # The accepted W1-G regional count and revenue SQL.


def _images(sql):
    customers, orders = json.loads(sql("""SELECT json_build_array(
      (SELECT coalesce(json_agg(json_build_array(customer_id,region)), '[]'::json) FROM customers),
      (SELECT coalesce(json_agg(json_build_array(order_id,customer_id,(amount*100)::bigint)), '[]'::json) FROM orders))"""))
    rows = ([{"C": row} for row in customers] + [{"O": row} for row in orders])
    return sorted(rows, key=lambda value: (0 if "C" in value else 1,
                                           next(iter(value.values()))[0]))


def _changes(before, operations):
    current = {(tag, row[0]): {tag: row}
               for image in before for tag, row in image.items()}
    result = []
    for operation in operations:
        table, key = operation["table"], operation["id"]
        tag = "C" if table == "customers" else "O"
        old = current.get((tag, key))
        if operation["op"] == "delete":
            new = None
            current.pop((tag, key), None)
        elif table == "customers":
            new = {"C": [key, operation["region"]]}
            current[(tag, key)] = new
        else:
            new = {"O": [key, operation["customer_id"], operation["amount"]]}
            current[(tag, key)] = new
        result.append({"old": old, "new": new})
    return result


def _capture(run, base, cut, before, operations):
    images = _images(run.sql)
    bag = sql_matrix.snapshot(run.sql, QUERY, images)
    source = f"direct-ms140:{run.bucket.name}:1"
    sql_sales, sql_orders = base.oracle(run.sql, cut)
    values = {"sales": dict(sql_sales, source=source),
              "orders": dict(sql_orders, source=source)}
    for index in range(1, run.count):
        name = f"r{index + 1}"
        values[name] = {"cut": cut, "source": source, "definition": 1,
                        "status": "active", "rows": overlap.expected(run.sql, index)}
        if name == "r3":
            values[name].update(failed=None, error_code=None)
    if Counter(tuple(row) for row in values["sales"]["rows"]) != bag:
        raise AssertionError("direct W1-G output differs from PostgreSQL and raw images")
    lineage = {
        "source": source,
        "mapping": 1,
        "sequence": cut,
        "cut": cut,
        "floor": cut,
        "receipt": [cut, 1, _changes(before, operations)],
        "images": images,
        "gap": None,
        "gaps": [],
        "orders_source": source,
        "r3_source": source,
    }
    return dict(cut=cut, source=source, sequence=cut, lineage=lineage, **values)


def _check(ask, run, base, proof, state):
    for name in ("sales", "orders", "r2", "r3", "r4", "r5"):
        base.equal(ask(name), state[name])
    expected = sales(state)
    query_bag = sql_matrix.snapshot(run.sql, QUERY, state["lineage"]["images"])
    proof.require(query_bag == Counter(expected), "direct query differs from raw sales")
    proof.record("ms140_direct_results", cut=state["cut"], rows=state["sales"]["rows"],
                 lineage_receipt=state["lineage"]["receipt"])
    return expected


def _status(ask, proof, generation, floor, cut, write_token):
    value = ask(f"direct status {generation}")
    proof.require(type(value) is dict and value.get("status") == "active"
             and value.get("generation") == 1 and value.get("generation_token") == generation
             and value.get("floor") == floor and value.get("cut") == cut
             and value.get("last_token") == write_token,
             "direct status does not confirm its durable receipt")
    return value


def _write(ask, run, base, proof, generation, sequence, operations, statement, before):
    command = (f"direct write {generation} {sequence} "
               + json.dumps(operations, separators=(",", ":")))
    reply = ask(command)
    cut = before["cut"] + 1
    if (type(reply) is not dict or set(reply) != {"status", "cut", "token"}
            or reply["status"] != "accepted" or reply["cut"] != cut
            or not re.fullmatch(rf"w1\.{sequence}\.{cut}\.[0-9a-f]{{64}}", reply["token"])):
        raise AssertionError("direct request lacks its durable boundary receipt")
    _status(ask, proof, generation, sequence, cut, reply["token"])
    if statement:  # The PostgreSQL fixture already includes the seed.
        base.commit(run.sql, statement)
    state = _capture(run, base, cut, before["lineage"]["images"], operations)
    expected = _check(ask, run, base, proof, state)
    proof.record("ms140_direct_receipt", sequence=sequence, parent=before["cut"],
                 cut=cut, xid=1, replayable=True)
    return command, reply, state, expected


def _row(op, table, identity, **values):
    return dict(op=op, table=table, id=identity, **values)


def exercise(run, base, proof, case):
    """Carry a pin and sales consumer across direct cold recovery and a denied read."""
    if case not in CASES:
        raise ValueError("unknown direct proof case")
    if (getattr(run, "count", None) != 5 or getattr(run, "case", None) != "ms140"
            or getattr(run, "workers", None) != 0):
        raise ValueError("direct proof needs a fresh five-result MS-140 fixture")
    run.ms140_target, run.ms140_sql, run.ms140_direct = "sales", sql_matrix.SQL[QUERY - 1], True
    proof.require(type(run.ms140_credentials) is list and len(run.ms140_credentials) == 3,
             "missing fixture principals")
    sub = _driver.Subscription(0, run.ms140_credentials[0], proof.record)
    generation = None
    registered_at = pin_at = None

    seed_ops = [
        _row("insert", "customers", 1, region="North"),
        _row("insert", "customers", 2, region="South"),
        _row("insert", "orders", 101, customer_id=1, amount=1000),
        _row("insert", "orders", 102, customer_id=1, amount=2000),
        _row("insert", "orders", 103, customer_id=2, amount=700),
    ]
    a_ops = [_row("update", "orders", 102, customer_id=1, amount=2500),
             _row("insert", "orders", 104, customer_id=2, amount=400)]
    b_ops = [_row("update", "customers", 1, region="West"),
             _row("delete", "orders", 103)]
    c_ops = [_row("update", "orders", 104, customer_id=2, amount=450)]
    a_sql = ("UPDATE orders SET amount=25 WHERE order_id=102; "
             "INSERT INTO orders VALUES (104,2,4);")
    b_sql = ("UPDATE customers SET region='West' WHERE customer_id=1; "
             "DELETE FROM orders WHERE order_id=103;")
    c_sql = "UPDATE orders SET amount=4.5 WHERE order_id=104;"

    try:
        with run.process("init", fault="manual", kill=True) as (ask, _):
            ready = ask()
            if (type(ready) is not dict or ready.get("ready") != 1
                    or not re.fullmatch(r"g1\.1\.[0-9a-f]{64}", ready.get("generation_token", ""))):
                raise AssertionError("invalid direct installation receipt")
            generation = ready["generation_token"]
            empty = {"cut": 1, "lineage": {"images": []}}
            _, _, state, expected = _write(ask, run, base, proof, generation, 1,
                                            seed_ops, None, empty)
            grant = ask("grant 0 1 1")
            base.equal(grant, {"status": "granted", "revision": 1})
            sub.register(ask)
            registered_at = time.monotonic_ns()
            sub.unit(ask, state, snapshot=True)
            sub.ack(ask)
            pin_at = time.monotonic_ns()
            pin = {"status": "protected", "id": 1, "cut": state["cut"],
                   "rows": [list(row) for row in sorted(expected)]}
            base.equal(ask("protect 1"), pin)

            command2, reply2, state2, _ = _write(ask, run, base, proof, generation, 2,
                                                  a_ops, a_sql, state)
            command3, reply3, state3, _ = _write(ask, run, base, proof, generation, 3,
                                                  b_ops, b_sql, state2)
            base.equal(state2["cut"], state["cut"] + 1)
            base.equal(state3["cut"], state2["cut"] + 1)
            proof.require(sales(state) != sales(state2) and sales(state2) != sales(state3),
                     "direct history does not distinguish each committed result")
            proof.record("ms140_direct_protection", pin_cut=state["cut"],
                         subscribed_from=[state["sequence"], state["cut"]])

        cold_start = time.monotonic_ns()
        with run.worker("inspect-stale") as child:
            observed = json.loads(base.line(child.stdout))
            base.equal(child.wait(timeout=20), 0)
            base.equal(child.stdout.read(1), "")
        proof.require(time.monotonic_ns() - cold_start <= 20_000_000_000,
                 "direct cold inspection deadline")
        run.drain()
        base.equal(observed.pop("view"), {"error": "absent"})
        base.equal(observed.pop("lifecycle"), {"status": "absent", "protection": {
            "pin_cut": state["cut"], "cuts": [state["cut"], state2["cut"], state3["cut"]],
            "acknowledged": [state["cut"], None, None]}})
        proof.verify_inspection(observed, state3, run.count)
        proof.drain_process(run, expected_files=0, expected_continuation="Low",
                            expected_ready_tail=896, allow_prior_expiring=True)

        # The proxy returns 403 for an existing SST GET. It never removes or rewrites the object.
        before_ops = run.bucket.stats()["operations"]
        run.bucket.arm("deny")
        run.reject("native: ", mode="inspect-stale")
        run.bucket.wait()
        run.bucket.release()
        run.drain()
        fault_delta = overlap.delta(before_ops, run.bucket.stats()["operations"])
        proof.require(fault_delta.get("GET", {}).get("statuses", {}).get("403", 0) > 0,
                 "required SST read denial did not fire")
        for method in ("PUT", "DELETE", "POST", "MULTI_DELETE"):
            proof.require(fault_delta.get(method, {}).get("requests", 0) == 0,
                     "failed cold read changed remote state")
        proof.record("ms140_direct_missing_required_object", status=403,
                     writes_during_failure=0, deletes_during_failure=0)

        proof.require(registered_at is not None and
                 time.monotonic_ns() - registered_at < 60_000_000_000,
                 "subscription lease could expire before resume")
        proof.require(pin_at is not None and time.monotonic_ns() - pin_at < 120_000_000_000,
                 "durable pin could expire before resume")
        with run.process(fault="manual") as (ask, _):
            ready = ask()
            proof.require(type(ready) is dict and ready.get("ready") == state3["cut"]
                     and ready.get("generation_token") == generation,
                     "direct generation or cut changed across cold recovery")
            base.equal(ask("sales"), state3["sales"])
            _status(ask, proof, generation, 3, state3["cut"], reply3["token"])
            base.equal(ask("protected 1"), pin)
            replay = ask(command3)
            proof.require(type(replay) is dict and replay.get("status") == "accepted"
                     and replay.get("cut") == reply3["cut"]
                     and replay.get("token") == reply3["token"]
                     and replay.get("replayed") is True,
                     "latest exact direct request did not replay its stored receipt")
            conflict = command3.replace("West", "Mismatch")
            base.equal(ask(conflict), {"error": "conflicting identity"})
            base.equal(ask(command2), {"error": "RS_IDEMPOTENCY_EXPIRED"})
            skip = f"direct write {generation} 5 " + json.dumps(c_ops, separators=(",", ":"))
            base.equal(ask(skip), {"error": "invalid request sequence"})
            _status(ask, proof, generation, 3, state3["cut"], reply3["token"])

            sub.unit(ask, state2, snapshot=False)
            sub.ack(ask)
            sub.unit(ask, state3, snapshot=False)
            sub.ack(ask)
            base.equal(ask("protected 1"), pin)
            _, reply4, state4, _ = _write(ask, run, base, proof, generation, 4,
                                           c_ops, c_sql, state3)
            sub.unit(ask, state4, snapshot=False)
            sub.ack(ask)
            base.equal(ask("protected 1"), pin)
            base.equal(sub.mutate(ask, "cancel"), {"status": "cancelled"})
            base.equal(ask("release 1"), {"status": "released", "id": 1})
            base.equal(ask("protected 1"), {"error": "RS_SNAPSHOT_EXPIRED"})
            proof.record("ms140_direct_recovered", boundaries=[state2["cut"], state3["cut"], state4["cut"]],
                         final_token_present=bool(reply4["token"]), pin_released=True)
    finally:
        if sub.client is not None:
            sub.client.discard()
