import copy
import unittest

from azure_budget import USD_LIMIT_MICRO, validate_serialized_budget
from azure_preflight import Inconclusive
from worker_allotments import MAX_U64

RUN = "36a4a6ed-0ce8-478c-a831-655d9b187bdd"
WORKER = "68c82e68-a4da-4d78-8a50-b4a8c40bcdd9"


def example():
    plan = {"version": 2, "run_id": RUN, "max_attempts": 83, "max_body_bytes": 236,
            "max_response_bytes": 1175, "workers": [{"id": WORKER, "attempts": 75, "body_bytes": 186,
                                                        "response_bytes_per_attempt": 15}]}
    budget = {"version": 1, "run_id": RUN, "worker_id": WORKER,
              "cleanup": {"attempts": 8, "body_bytes": 50, "response_bytes": 50},
              "estimated_micro_usd": dict.fromkeys(("worker_requests", "cleanup_requests", "storage", "compute", "ingress", "egress", "other"), 100)}
    return plan, budget


class AzureBudgetTests(unittest.TestCase):
    def test_exact_caps_and_estimate(self):
        plan, budget = example()
        self.assertEqual(validate_serialized_budget(plan, budget),
                         {"estimated_total_micro_usd": 700, "worker_response_bytes": 1125})
        budget["estimated_micro_usd"]["other"] = USD_LIMIT_MICRO - 601
        self.assertEqual(validate_serialized_budget(plan, budget)["estimated_total_micro_usd"], USD_LIMIT_MICRO - 1)
        budget["estimated_micro_usd"]["other"] += 1
        with self.assertRaises(Inconclusive):
            validate_serialized_budget(plan, budget)

    def test_mismatches_missing_fields_and_unallocated_cleanup_rejected(self):
        plan, budget = example()
        cases = []
        for field in ("run_id", "worker_id"):
            bad = copy.deepcopy(budget)
            bad[field] = "wrong"
            cases.append((plan, bad))
        for field in ("attempts", "body_bytes", "response_bytes"):
            bad = copy.deepcopy(budget)
            bad["cleanup"][field] += 1
            cases.append((plan, bad))
            bad = copy.deepcopy(budget)
            bad["cleanup"][field] = 0
            cases.append((plan, bad))
        for component in budget["estimated_micro_usd"]:
            bad = copy.deepcopy(budget)
            del bad["estimated_micro_usd"][component]
            cases.append((plan, bad))
            bad = copy.deepcopy(budget)
            bad["estimated_micro_usd"][component] = True
            cases.append((plan, bad))
        cases.append((plan, {**budget, "extra": 1}))
        cases.append(({**plan, "version": 1}, budget))
        for p, b in cases:
            with self.subTest(plan=p, budget=b), self.assertRaises(Inconclusive):
                validate_serialized_budget(p, b)

    def test_nonpositive_limits_overflow_and_multiple_workers_rejected(self):
        plan, budget = example()
        for field in ("attempts", "body_bytes", "response_bytes_per_attempt"):
            bad = copy.deepcopy(plan)
            bad["workers"][0][field] = 0
            with self.subTest(field=field), self.assertRaises(Inconclusive):
                validate_serialized_budget(bad, budget)
        bad = copy.deepcopy(budget)
        bad["estimated_micro_usd"]["other"] = MAX_U64
        with self.assertRaises(Inconclusive):
            validate_serialized_budget(plan, bad)
        bad = copy.deepcopy(plan)
        bad["workers"][0]["response_bytes_per_attempt"] = MAX_U64
        bad["max_response_bytes"] = MAX_U64
        with self.assertRaises(Inconclusive):
            validate_serialized_budget(bad, budget)
        bad = copy.deepcopy(plan)
        bad["workers"].append(copy.deepcopy(bad["workers"][0]))
        with self.assertRaises(Inconclusive):
            validate_serialized_budget(bad, budget)

    def test_below_any_fixed_workload_minimum_is_refused(self):
        plan, budget = example()
        for field in ("attempts", "body_bytes", "response_bytes_per_attempt"):
            bad = copy.deepcopy(plan)
            bad["workers"][0][field] -= 1
            with self.subTest(field=field), self.assertRaisesRegex(Inconclusive, "fixed metadata workload"):
                validate_serialized_budget(bad, budget)

    def test_two_distinct_valid_workers_do_not_fit_serialized_launch(self):
        plan, budget = example()
        second = {"id": "78c82e68-a4da-4d78-8a50-b4a8c40bcdd9", "attempts": 1,
                  "body_bytes": 1, "response_bytes_per_attempt": 1}
        plan["workers"].append(second)
        with self.assertRaisesRegex(Inconclusive, "single version-2 worker"):
            validate_serialized_budget(plan, budget)

    def test_rejects_float_string_negative_extra_cost_components(self):
        plan, budget = example()
        for value in (1.0, "1", -1, None, 0):
            with self.subTest(value=value):
                bad = copy.deepcopy(budget)
                bad["estimated_micro_usd"]["ingress"] = value
                with self.assertRaises(Inconclusive):
                    validate_serialized_budget(plan, bad)
        budget["estimated_micro_usd"]["unreviewed"] = 1
        with self.assertRaises(Inconclusive):
            validate_serialized_budget(plan, budget)

    def test_cleanup_requires_at_least_eight_attempts(self):
        plan, budget = example()
        budget["cleanup"]["attempts"] = 7
        with self.assertRaises(Inconclusive):
            validate_serialized_budget(plan, budget)
        budget["cleanup"]["attempts"] = 8
        self.assertEqual(validate_serialized_budget(plan, budget)["estimated_total_micro_usd"], 700)
