"""Offline protocol and fault-placement checks for MS-140 direct recovery."""
import copy
import io
import json
import re
import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

import native_ms140_direct_proof as proof


def sales_bag(customers, orders):
    totals = {}
    for _, customer, amount in orders:
        region = customers.get(customer)
        if region is not None:
            count, total = totals.get(region, (0, 0))
            totals[region] = (count + 1, total + amount)
    return { (region, count, str(total)): 1
             for region, (count, total) in totals.items() }


def expected_extra(run, index):
    groups = {}
    for _, (customer, amount) in run.pg_orders.items():
        if customer in run.pg_customers:
            region = run.pg_customers[customer]
            count, total, positive_count, positive_total = groups.get(region, (0, 0, 0, 0))
            groups[region] = (count + 1, total + amount,
                              positive_count + int(amount > 0),
                              positive_total + (amount if amount > 0 else 0))
    if index == 1:
        return [[region, values[0]] for region, values in sorted(groups.items())]
    if index == 2:
        return [[region, str(values[1])] for region, values in sorted(groups.items())]
    if index == 3:
        return [[region, values[2]] for region, values in sorted(groups.items()) if values[2]]
    if index == 4:
        return [[region, str(values[3])] for region, values in sorted(groups.items()) if values[2]]
    raise AssertionError(index)


class FakeBucket:
    def __init__(self):
        self.name = "direct-proof"
        self.operations = {}
        self.fault = None
        self.hit = False

    def stats(self):
        return {"operations": copy.deepcopy(self.operations)}

    def arm(self, fault):
        if self.fault is not None or fault != "deny":
            raise AssertionError("invalid fault")
        self.fault, self.hit = fault, False

    def wait(self):
        if not self.hit:
            raise AssertionError("denied required read was not observed")

    def release(self):
        self.wait()
        self.fault = None


class FakeBase:
    def __init__(self, run, test):
        self.run, self.test = run, test
        from native_lifecycle_fixture import base
        self.equal = base.equal
        self.line = lambda pipe: pipe.readline().rstrip("\n")

    def commit(self, sql, statement):
        self.test.assertTrue(statement)
        self.test.assertNotIn("INSERT INTO customers", statement)
        for operation in self.run.pending_operations:
            table = operation["table"]
            key = operation["id"]
            if operation["op"] == "delete":
                if table == "customers":
                    del self.run.pg_customers[key]
                else:
                    del self.run.pg_orders[key]
            elif table == "customers":
                self.run.pg_customers[key] = operation["region"]
            else:
                self.run.pg_orders[key] = [operation["customer_id"], operation["amount"]]
        return self.run.cut

    def oracle(self, sql, cut):
        orders = [[key, customer, amount] for key, (customer, amount) in sorted(self.run.pg_orders.items())]
        rows = [[*row] for row in sorted(sales_bag(self.run.pg_customers, orders))]
        sale = {"cut": cut, "definition": 1, "status": "active", "rows": rows}
        order_result = {"cut": cut, "failed": None,
                        "rows": [[key, amount, amount] for key, (_, amount) in sorted(self.run.pg_orders.items())],
                        "definition": 1, "status": "active", "error_code": None}
        return sale, order_result


class FakeRun:
    count = 5
    case = "ms140"
    ms140_credentials = ["credential-0", "credential-1", "credential-2"]

    def __init__(self):
        self.bucket = FakeBucket()
        self.workers = 0
        self.cut = 1
        self.floor = 0
        self.generation = "g1.1." + "a" * 64
        self.last_command = None
        self.last_reply = None
        self.pending_operations = []
        self.direct_customers = {}
        self.direct_orders = {}
        self.pg_customers = {1: 'North', 2: 'South'}
        self.pg_orders = {101: [1, 1000], 102: [1, 2000], 103: [2, 700]}
        self.before_last = []
        self.last_operations = []
        self.history = []
        self.consumer_generation = 0
        self.consumer_request = 0
        self.consumer_cursor = None
        self.unit = None
        self.protected = None
        self.drain_calls = []

    def _images(self):
        rows = [{"C": [key, region]} for key, region in sorted(self.direct_customers.items())]
        rows += [{"O": [key, customer, amount]}
                 for key, (customer, amount) in sorted(self.direct_orders.items())]
        return rows

    def _history_state(self):
        rows = self._images()
        sale = [[*row] for row in sorted(sales_bag(self.direct_customers,
                  [[key, customer, amount] for key, (customer, amount) in self.direct_orders.items()]))]
        return {"cut": self.cut, "sequence": self.cut,
                "lineage": {"images": rows, "receipt": [self.cut, 1, []]},
                "sales": {"rows": sale}}

    def _apply_direct(self, operations):
        self.before_last = self._images()
        self.last_operations = copy.deepcopy(operations)
        self.pending_operations = copy.deepcopy(operations)
        for operation in operations:
            table, key = operation["table"], operation["id"]
            target = self.direct_customers if table == "customers" else self.direct_orders
            if operation["op"] == "delete":
                del target[key]
            elif table == "customers":
                target[key] = operation["region"]
            else:
                target[key] = [operation["customer_id"], operation["amount"]]
        self.cut += 1
        self.history.append(self._history_state())

    def _status(self):
        return {"status": "active", "generation": 1, "generation_token": self.generation,
                "floor": self.floor, "cut": self.cut,
                "last_token": None if self.last_reply is None else self.last_reply["token"]}

    def _direct_write(self, command):
        _, _, token, sequence_text, payload = command.split(" ", 4)
        if token != self.generation:
            return {"error": "invalid generation"}
        sequence = int(sequence_text)
        if sequence == self.floor:
            if command == self.last_command:
                return dict(self.last_reply, replayed=True)
            return {"error": "conflicting identity"}
        if sequence <= self.floor:
            return {"error": "RS_IDEMPOTENCY_EXPIRED"}
        if sequence != self.floor + 1:
            return {"error": "invalid request sequence"}
        operations = json.loads(payload)
        self._apply_direct(operations)
        self.floor = sequence
        self.last_command = command
        self.last_reply = {"status": "accepted", "cut": self.cut,
                           "token": f"w1.{sequence}.{self.cut}." + "b" * 64}
        return self.last_reply

    def _app(self, command):
        parts = command.split()
        _, _, credential, generation, request_text, operation, *tail = parts
        if credential != self.ms140_credentials[0]:
            return {"error": "invalid principal"}
        request = int(request_text)
        if operation == "register":
            self.consumer_generation += 1
            self.consumer_request = request
            self.consumer_cursor = None
            return {"status": "registered", "generation": self.consumer_generation,
                    "token": "registration-token", "binding": "direct-proof-binding"}
        if int(generation) != self.consumer_generation:
            return {"error": "invalid generation"}
        if operation == "pull":
            if self.unit is None:
                if self.consumer_cursor is None:
                    target = self.history[0]
                    snapshot = True
                else:
                    target = next((value for value in self.history
                                   if value["cut"] > self.consumer_cursor), None)
                    if target is None:
                        return {"status": "progress", "token": "progress"}
                    snapshot = False
                old = {} if snapshot else self.unit_bag
                current = {tuple(row): 1 for row in target["sales"]["rows"]}
                changes = [[*row, current.get(row, 0) - old.get(row, 0)]
                           for row in sorted(current.keys() | old.keys())
                           if current.get(row, 0) != old.get(row, 0)]
                self.unit = {"target": target, "snapshot": snapshot,
                             "rows": changes, "index": 0, "bag": current}
            value = self.unit
            target, snapshot = value["target"], value["snapshot"]
            index = value["index"]
            identity = {"sequence": target["sequence"], "cut": target["cut"],
                        "xid": 1, "snapshot": snapshot, "binding": "direct-proof-binding"}
            tokens = [f"frame-{target['cut']}-0", f"frame-{target['cut']}-1",
                      f"end-{target['cut']}"]
            if index == 0:
                frame = dict(kind="begin", ordinal=0, rows=[], member=None, last=False,
                             token=tokens[0], **identity)
            elif index == 1:
                frame = dict(kind="rows", ordinal=1, rows=value["rows"], member="sales",
                             last=True, token=tokens[1], **identity)
            else:
                frame = dict(kind="end", ordinal=2, rows=[], member=None, last=False,
                             token=tokens[2], **identity)
            value["index"] += 1
            return frame
        if request != self.consumer_request + 1:
            return {"error": "invalid request sequence"}
        self.consumer_request = request
        if operation == "ack":
            if self.unit is None or tail != [f"end-{self.unit['target']['cut']}"]:
                return {"error": "invalid acknowledgement"}
            self.consumer_cursor = self.unit["target"]["cut"]
            self.unit_bag = self.unit["bag"]
            self.unit = None
            return {"status": "acked"}
        if operation == "cancel":
            return {"status": "cancelled"}
        return {"error": "unsupported operation"}

    def _ask(self, command=None):
        if command is None:
            return {"ready": self.cut, "generation_token": self.generation}
        if command.startswith("direct status "):
            return self._status()
        if command.startswith("direct write "):
            return self._direct_write(command)
        if command.startswith("grant "):
            return {"status": "granted", "revision": 1}
        if command.startswith("app "):
            return self._app(command)
        if command == "protect 1":
            if self.protected is not None:
                return {"error": "pin exists"}
            state = self._history_state()
            bag = {tuple(row): 1 for row in state["sales"]["rows"]}
            self.protected = {"status": "protected", "id": 1, "cut": self.cut,
                              "rows": [list(row) for row in sorted(bag)]}
            return self.protected
        if command == "protected 1":
            return self.protected or {"error": "RS_SNAPSHOT_EXPIRED"}
        if command == "release 1":
            self.protected = None
            return {"status": "released", "id": 1}
        if command == "sales":
            sale = self._base.oracle(self.sql, self.cut)[0]
            return dict(sale, source=f"direct-ms140:{self.bucket.name}:1")
        if command in ("orders", "r2", "r3", "r4", "r5"):
            _, orders = self._base.oracle(self.sql, self.cut)
            if command == "orders":
                return dict(orders, source=f"direct-ms140:{self.bucket.name}:1")
            return {"cut": self.cut, "source": f"direct-ms140:{self.bucket.name}:1",
                    "definition": 1, "status": "active",
                    "rows": expected_extra(self, int(command[1]) - 1),
                    **({"failed": None, "error_code": None} if command == "r3" else {})}
        return {"error": "unsupported command"}

    def sql(self, statement):
        customers = [[key, region] for key, region in sorted(self.pg_customers.items())]
        orders = [[key, customer, amount]
                  for key, (customer, amount) in sorted(self.pg_orders.items())]
        if statement.startswith("WITH q("):
            rows = [list(row) for row in sorted(sales_bag(self.pg_customers, orders))]
            return json.dumps([list(("text", "bigint", "numeric")), rows, customers, orders])
        if statement.startswith("SELECT json_build_array("):
            return json.dumps([customers, orders])
        raise AssertionError(f"unexpected SQL: {statement[:80]}")

    @contextmanager
    def process(self, mode="resume", fault=None, kill=False):
        self.workers += 1
        if mode == "resume" and self.unreconciled:
            raise AssertionError("resume before rejected reader drain")
        yield self._ask, None

    @contextmanager
    def worker(self, mode):
        state = proof._capture(self, self._base, self.cut,
                               self.before_last, self.last_operations)
        observed = dict(state, epoch=1, access={"reads": 1}, view={"error": "absent"}, lifecycle={
            "status": "absent", "protection": {"pin_cut": 2, "cuts": [2, 3, 4],
            "acknowledged": [None if getattr(self, "lose_ack", False) else 2, None, None]}})
        child = SimpleNamespace(stdout=io.StringIO(json.dumps(observed) + "\n"),
                                wait=lambda timeout=None: 0)
        yield child

    def reject(self, reason, mode="resume"):
        if self.bucket.fault != "deny" or mode != "inspect-stale":
            raise AssertionError("unexpected rejection request")
        self.unreconciled = True
        self.bucket.hit = True
        counts = self.bucket.operations.setdefault("GET", {
            "requests": 0, "success": 0, "failed": 0, "lost": 0, "statuses": {}})
        counts["requests"] += 1
        counts["failed"] += 1
        counts["statuses"]["403"] = counts["statuses"].get("403", 0) + 1

    def drain(self):
        self.unreconciled = False


class DirectProofTests(unittest.TestCase):
    def setUp(self):
        self.run = FakeRun()
        self.base = FakeBase(self.run, self)
        self.run._base = self.base

        def extra(sql, index):
            return expected_extra(self.run, index)

        self.patch = patch.object(proof.overlap, "expected", side_effect=extra)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.events = []
        self.check_proof = SimpleNamespace(
            record=lambda *args, **kwargs: self.events.append((args, kwargs)),
            require=lambda condition, message: self.assertTrue(condition, message),
            verify_inspection=self.verify_inspection,
            drain_process=self.drain_process,
        )

    def verify_inspection(self, value, expected, count):
        actual = dict(value)
        actual.pop("epoch")
        actual.pop("access")
        self.assertEqual(actual, expected)

    def drain_process(self, run, **kwargs):
        self.assertIs(run, self.run)
        self.assertEqual(kwargs, {"expected_files": 0, "expected_continuation": "Low",
                                  "expected_ready_tail": 896, "allow_prior_expiring": True})
        run.drain_calls.append(kwargs)

    def test_integrated_direct_history_survives_pin_subscription_and_denial(self):
        proof.exercise(self.run, self.base, self.check_proof, "direct-pin-cold")
        self.assertEqual(self.run.floor, 4)
        self.assertEqual(self.run.cut, 5)
        self.assertEqual(len(self.run.drain_calls), 1)
        self.assertIsNone(self.run.protected)
        self.assertTrue(any(event[0][0] == "ms140_direct_missing_required_object"
                            for event in self.events))
        self.assertTrue(any(event[0][0] == "ms140_direct_recovered"
                            for event in self.events))

    def test_cold_inspection_requires_the_old_acknowledgement(self):
        self.run.lose_ack = True
        with self.assertRaises(AssertionError):
            proof.exercise(self.run, self.base, self.check_proof, "direct-pin-cold")
        self.assertFalse(self.run.drain_calls)

    def test_unknown_case_refuses_without_touching_fixture(self):
        with self.assertRaises(ValueError):
            proof.exercise(self.run, self.base, self.check_proof, "other")
        self.assertEqual(self.run.workers, 0)
        self.assertEqual(self.run.floor, 0)


if __name__ == "__main__":
    unittest.main()
