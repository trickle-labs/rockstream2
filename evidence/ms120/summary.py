"""Reduce sanitized MS-120 pilot logs into per-run and grouped JSON/CSV."""

import argparse
import ast
import csv
import gzip
import json
import math
import re
import statistics
import sys
from pathlib import Path

DEFAULT_INPUTS = (
    Path("/private/tmp/ms120-pilot-evidence/04-w5-0.jsonl"),
    Path("/private/tmp/ms120-pilot-evidence/04-w5-5.jsonl"),
)
EXIT_LINE = re.compile(
    r"exit (\S+) (\S+) peak_rss_bytes (\d+) cpu_s ([0-9.]+) elapsed_s ([0-9.]+)"
)
INVENTORY_LINE = "inventory lifecycle "


class EvidenceError(ValueError):
    """The supplied pilot log is incomplete, inconsistent or over a bound."""


def _open(path):
    return gzip.open(path, "rt", encoding="utf-8") if str(path).endswith(".gz") else open(
        path, "rt", encoding="utf-8"
    )


def read_log(path):
    """Read JSONL plus the fixture's three documented plain-text diagnostics."""
    records = []
    with _open(path) as stream:
        for line_number, line in enumerate(stream, 1):
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                if line == "scenario lifecycle":
                    continue
                match = EXIT_LINE.fullmatch(line)
                if match:
                    mode, fault, rss, cpu, elapsed = match.groups()
                    records.append({"event": "worker_exit", "mode": mode, "fault": fault,
                                    "peak_rss_bytes": int(rss), "cpu_s": float(cpu),
                                    "elapsed_s": float(elapsed)})
                    continue
                if line.startswith(INVENTORY_LINE):
                    try:
                        inventory = ast.literal_eval(line[len(INVENTORY_LINE):])
                    except (ValueError, SyntaxError) as error:
                        raise EvidenceError(f"{path}:{line_number}: malformed inventory") from error
                    if type(inventory) is not dict:
                        raise EvidenceError(f"{path}:{line_number}: inventory is not an object")
                    records.append({"event": "inventory_summary", "inventory": inventory})
                    continue
                raise EvidenceError(f"{path}:{line_number}: unsupported non-JSON record")
            if type(record) is not dict:
                raise EvidenceError(f"{path}:{line_number}: record is not an object")
            records.append(record)
    return records


def _single(records, event, *, required=True):
    rows = [row for row in records if row.get("event") == event]
    if len(rows) > 1 or (required and len(rows) != 1):
        raise EvidenceError(f"expected one {event!r} record, found {len(rows)}")
    return rows[0] if rows else None


def _mean(values):
    return statistics.fmean(values) if values else None


def _percentile(values, percentile):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[math.ceil(percentile * len(ordered)) - 1]


def reduce_case(path):
    records = read_log(path)
    start = _single(records, "fixture_start")
    pin = _single(records, "fixture_pin")
    inventory_record = _single(records, "inventory_summary")
    inventory = inventory_record["inventory"]
    cleanup = [r for r in records if r.get("supervisor") == "cleanup" and "code" in r]
    if len(cleanup) != 1:
        raise EvidenceError(f"{path}: expected one final cleanup record")
    cleanup = cleanup[0]
    count = start.get("count")
    if type(count) is not int or count not in (0, 5):
        raise EvidenceError(f"{path}: invalid run count")
    filename_count = re.search(r"04-w5-([05])(?:\.jsonl(?:\.gz)?)$", Path(path).name)
    if filename_count and int(filename_count.group(1)) != count:
        raise EvidenceError(f"{path}: filename count disagrees with fixture record")
    if pin.get("case") != "lifecycle" or pin.get("source_revision") != start.get("revision"):
        raise EvidenceError(f"{path}: fixture pin does not match lifecycle run")
    if pin.get("starting_inventory") != {} or pin.get("containment_stop_is_failure") is not True:
        raise EvidenceError(f"{path}: invalid fixture pin/starting inventory")
    object_limit, byte_limit = pin.get("object_ceiling"), pin.get("byte_ceiling")
    pin_limits = (pin.get("max_seconds"), pin.get("max_workers"), pin.get("max_requests"))
    if (not isinstance(object_limit, int) or not isinstance(byte_limit, int)
            or any(type(value) is not int for value in pin_limits)):
        raise EvidenceError(f"{path}: missing pinned storage ceilings")
    if (pin_limits[0] > 180 or pin_limits[1] > 20 or pin_limits[2] > 8192 or object_limit > 768
            or byte_limit > 48 * 1024 * 1024):
        raise EvidenceError(f"{path}: fixture pin exceeds required limits")

    drains = [r for r in records if r.get("event") == "drain"]
    drain_failures = sum(int(r.get("failed_deletes", 0)) for r in drains)
    drain_failures += sum(len(r.get("failures", {})) for r in drains)
    drain_failures += sum(len(r.get("transport_failure_events", [])) for r in drains)
    if len(drains) != cleanup.get("drains"):
        raise EvidenceError(f"{path}: cleanup/drain count mismatch")
    if cleanup.get("code") != 0 or cleanup.get("ok") is not True:
        raise EvidenceError(f"{path}: cleanup did not verify")
    if _single(records, "cleanup_verified", required=False) is None:
        raise EvidenceError(f"{path}: cleanup verification record missing")
    teardown = _single(records, "silo_teardown")
    network = _single(records, "silo_network_teardown")
    stop = _single(records, "silo_stop")
    if teardown.get("removed") is not True or network.get("removed") is not True or stop.get("returncode") != 0:
        raise EvidenceError(f"{path}: fixture resources did not clean up")
    if drain_failures:
        raise EvidenceError(f"{path}: drain failures recorded")

    peak_count, peak_bytes = inventory.get("peak_count"), inventory.get("peak_bytes")
    live_count, live_bytes = inventory.get("live_count"), inventory.get("live_bytes")
    budget = inventory.get("request_budget", {})
    if not all(isinstance(n, int) for n in (peak_count, peak_bytes, live_count, live_bytes)):
        raise EvidenceError(f"{path}: missing physical inventory bounds")
    if peak_count >= object_limit or peak_bytes >= byte_limit:
        raise EvidenceError(f"{path}: physical inventory exceeded pinned ceiling")
    if budget.get("total", 0) > pin.get("max_requests", 8192):
        raise EvidenceError(f"{path}: request budget exceeded")
    if inventory.get("failed_deletes", 0) or inventory.get("failed_reads", 0):
        raise EvidenceError(f"{path}: Silo operation failure recorded")
    if (inventory.get("fences_failed", 0) or inventory.get("containment_stops", 0)
            or inventory.get("transport_failures")):
        raise EvidenceError(f"{path}: transport/containment failure recorded")

    wire = inventory.get("wire_operations", {})
    wire_requests = sum(op.get("requests", 0) for op in wire.values())
    wire_bytes = sum(op.get("request_bytes", 0) + op.get("response_bytes", 0)
                     for op in wire.values())
    if any(op.get("incomplete", 0) for op in wire.values()):
        raise EvidenceError(f"{path}: incomplete wire accounting")

    advanced = [r for r in records if r.get("event") == "advanced"]
    controls = [r for r in records if r.get("event") == "control"]
    views = [r for r in records if r.get("event") == "view"]
    observed = [r for r in records if r.get("event") == "observed"]
    view_ns = [r["latency_ns"] for r in views if isinstance(r.get("latency_ns"), int)]
    control_ns = [r["latency_ns"] for r in controls if isinstance(r.get("latency_ns"), int)]
    advance_ns = [r["elapsed_ns"] for r in advanced if isinstance(r.get("elapsed_ns"), int)]
    results = [r.get("results", {}) for r in observed]
    reader_names = sorted({name for result in results for name in result})
    scenario = next((r for r in records if r.get("supervisor") == "scenario"), {})
    scenario_seconds = scenario.get("elapsed")
    if not isinstance(scenario_seconds, (int, float)) or scenario_seconds <= 0:
        raise EvidenceError(f"{path}: missing scenario duration")

    exits = [r for r in records if r.get("event") == "worker_exit"]
    child_rss = [r.get("cumulative_peak_rss_bytes") for r in records
                 if r.get("event") == "child_high_water"]
    rss_values = [r["peak_rss_bytes"] for r in exits] + [n for n in child_rss if isinstance(n, int)]
    if any(value <= 0 or value > 384 * 1024 * 1024 for value in rss_values):
        raise EvidenceError(f"{path}: worker RSS exceeded observed ceiling")
    cpu_seconds = sum(r.get("cpu_s", 0.0) for r in exits)
    cold = _single(records, "cold", required=False)
    inspection = _single(records, "inspection", required=False)
    drain_result = _single(records, "drain_result", required=False)
    if drain_result and (drain_result.get("files") != 0 or drain_result.get("continuation") != "Low"):
        raise EvidenceError(f"{path}: expected Low continuation drain not found")

    return {
        "case": "lifecycle",
        "count": count,
        "run_label": Path(path).name,
        "scenario_site": next((r.get("site") for r in records
                                if r.get("event") == "scenario_start"), None),
        "worker_exit_labels": sorted({r.get("fault") for r in exits if r.get("fault")}),
        "automation_qualification": "not established by these log fields",
        "scenario_seconds": scenario_seconds,
        "source_changes": len(advanced),
        "source_mutations": sum(r.get("mutations", 0) for r in advanced),
        "source_changes_per_second": len(advanced) / scenario_seconds,
        "mean_change_elapsed_ms": _mean(advance_ns) / 1_000_000 if advance_ns else None,
        "control_count": len(controls),
        "mean_control_latency_ms": _mean(control_ns) / 1_000_000 if control_ns else None,
        "view_samples": len(view_ns),
        "mean_view_latency_ms": _mean(view_ns) / 1_000_000 if view_ns else None,
        "p95_view_latency_ms": _percentile(view_ns, 0.95) / 1_000_000 if view_ns else None,
        "reader_observations": len(observed),
        "reader_result_count": sum(len(result) for result in results),
        "reader_query_names": reader_names,
        "inspection_ms": inspection.get("elapsed_ns") / 1_000_000 if inspection else None,
        "cold_result_ms": cold.get("elapsed_ns") / 1_000_000 if cold else None,
        "worker_cpu_seconds_sum": cpu_seconds,
        "worker_peak_rss_bytes": max(rss_values, default=None),
        "physical_peak_objects": peak_count,
        "physical_peak_bytes": peak_bytes,
        "physical_live_objects": live_count,
        "physical_live_bytes": live_bytes,
        "settled_objects": None,
        "settled_bytes": None,
        "wire_requests": wire_requests,
        "wire_bytes": wire_bytes,
        "budget_total_requests": budget.get("total"),
        "drain_count": len(drains),
        "cleanup_ok": True,
        "pin_ok": True,
        "failures": 0,
    }


METRICS = (
    "scenario_seconds", "source_changes_per_second", "mean_change_elapsed_ms",
    "mean_control_latency_ms", "mean_view_latency_ms", "inspection_ms", "cold_result_ms",
    "worker_cpu_seconds_sum", "worker_peak_rss_bytes", "physical_peak_objects",
    "physical_peak_bytes", "physical_live_objects", "physical_live_bytes", "wire_requests",
    "wire_bytes", "budget_total_requests",
)


def group_cases(cases, expected_runs=3):
    if expected_runs < 1:
        raise ValueError("expected_runs must be positive")

    def summarize(rows):
        metrics = {}
        for name in METRICS:
            values = [row[name] for row in rows if isinstance(row.get(name), (int, float))]
            metrics[name] = {
                "n": len(values), "mean": _mean(values),
                "sample_stdev": statistics.stdev(values) if len(values) > 1 else None,
                "min": min(values) if values else None, "max": max(values) if values else None,
            }
        return metrics

    groups = []
    for count in sorted({case["count"] for case in cases}):
        rows = [case for case in cases if case["count"] == count]
        automatic = [row for row in rows if row.get("automation_qualification") == "established"]
        groups.append({"count": count, "runs_seen": len(rows), "expected_runs": expected_runs,
                       "coverage_rate": len(rows) / expected_runs,
                       "automatic_runs_seen": len(automatic),
                       "automatic_coverage_rate": len(automatic) / expected_runs,
                       "three_run_summary_ready": len(automatic) >= expected_runs,
                       "metric_population": "all validated provided pilot files",
                       "metrics": summarize(rows),
                       "automatic_metrics": summarize(automatic)})
    return groups


def reduce_paths(paths):
    cases = [reduce_case(path) for path in paths]
    if len({(case["count"], case["run_label"]) for case in cases}) != len(cases):
        raise EvidenceError("duplicate input case")
    return {"schema": "ms120-pilot-summary-v1", "inputs": len(cases), "cases": cases,
            "groups": group_cases(cases),
            "limits": {"runs_per_count_for_variability": 3,
                       "interpretation": "pilot summaries; single-run stdev is unavailable"}}


def write_csv(path, cases):
    fields = [key for key in cases[0] if key != "reader_query_names"] if cases else []
    with open(path, "w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in cases:
            writer.writerow({key: row.get(key) for key in fields})


def self_test():
    """Negative bound check used without pilot inputs or external services."""
    import tempfile

    records = [
        {"event": "fixture_start", "count": 0, "revision": "r"},
        {"event": "fixture_pin", "case": "lifecycle", "source_revision": "r",
         "starting_inventory": {}, "containment_stop_is_failure": True,
         "max_seconds": 180, "max_workers": 20, "max_requests": 8192,
         "object_ceiling": 768, "byte_ceiling": 50331648},
        {"event": "inventory_summary", "inventory": {"peak_count": 768,
         "peak_bytes": 100, "live_count": 1, "live_bytes": 100}},
        {"event": "drain"}, {"event": "cleanup_verified"},
        {"event": "silo_teardown", "removed": True},
        {"event": "silo_network_teardown", "removed": True},
        {"event": "silo_stop", "returncode": 0},
        {"supervisor": "cleanup", "code": 0, "ok": True, "drains": 1},
        {"supervisor": "scenario", "elapsed": 1.0},
    ]
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "oversized.jsonl"
        path.write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
        try:
            reduce_case(path)
        except EvidenceError as error:
            if "physical inventory exceeded" in str(error):
                return True
            raise AssertionError(f"unexpected negative self-test failure: {error}") from error
    raise AssertionError("negative self-test accepted an over-ceiling inventory")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="*", type=Path, default=list(DEFAULT_INPUTS))
    parser.add_argument("--json-out", type=Path)
    parser.add_argument("--csv-out", type=Path)
    parser.add_argument("--expected-runs", type=int, default=3)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        self_test()
        print("negative self-test: passed")
        return 0
    if args.expected_runs < 1:
        parser.error("--expected-runs must be positive")
    summary = reduce_paths(args.inputs)
    summary["groups"] = group_cases(summary["cases"], args.expected_runs)
    encoded = json.dumps(summary, indent=2, sort_keys=True, allow_nan=False) + "\n"
    if args.json_out:
        args.json_out.write_text(encoded, encoding="utf-8")
    else:
        sys.stdout.write(encoded)
    if args.csv_out:
        write_csv(args.csv_out, summary["cases"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
