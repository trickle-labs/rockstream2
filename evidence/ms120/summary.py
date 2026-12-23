"""Summarize complete automatic MS-120 lifecycle runs from JSONL event logs."""

import argparse
import ast
import re
import gzip
import json
import statistics
from pathlib import Path


class EvidenceError(ValueError):
    pass


def load(path):
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as stream:
        rows = []
        for line in stream:
            if line.startswith("scenario lifecycle"):
                continue
            if line.startswith("exit "):
                match = re.fullmatch(r"exit init normal peak_rss_bytes (\d+) cpu_s ([0-9.]+) elapsed_s [0-9.]+",line.strip())
                if not match:
                    raise EvidenceError("unexpected worker exit")
                rows.append(dict(event="worker_exit", cpu_s=float(match[2])))
            elif line.startswith("inventory lifecycle "):
                inventory = ast.literal_eval(line.split(" ",2)[2])
                rows.append(dict(event="inventory", **inventory))
            elif line.strip():
                rows.append(json.loads(line))
    if not rows or rows[-1].get("ok") is not True or rows[-1].get("code") != 0:
        raise EvidenceError("missing successful supervision")
    one(rows, "cleanup_verified")
    if any(type(row) is not dict for row in rows):
        raise EvidenceError(f"{path}: expected JSON objects")
    return rows


def one(rows, event):
    found = [row for row in rows if row.get("event") == event]
    if len(found) != 1:
        raise EvidenceError(f"expected one {event} event, found {len(found)}")
    return found[0]


def _positive(value, label):
    if type(value) is not int or value < 0:
        raise EvidenceError(f"invalid {label}")
    return value


def reduce_run(path):
    rows = load(path)
    start, end = one(rows, "lifecycle_start"), one(rows, "lifecycle_complete")
    if start.get("mode") != "automatic":
        raise EvidenceError(f"{path}: run is not explicitly automatic")
    count = start.get("count")
    if type(count) is not int or count not in (0, 5):
        raise EvidenceError(f"{path}: invalid group count")
    elapsed = _positive(end.get("ns"), "completion timestamp") - _positive(start.get("ns"), "start timestamp")
    if elapsed <= 0:
        raise EvidenceError(f"{path}: nonpositive elapsed delta")

    cycles = [r for r in rows if r.get("event") == "lifecycle_cycle"]
    if [r.get("cycle") for r in cycles] != list(range(1, 7)):
        raise EvidenceError(f"{path}: expected six ordered cycles")
    if any(r.get("plan") != ("scan" if r["cycle"] % 2 else "indexed") for r in cycles):
        raise EvidenceError(f"{path}: physical plans do not alternate")

    offered = [r for r in rows if r.get("event") == "lifecycle_source_change"]
    caught = [r for r in rows if r.get("event") == "lifecycle_caught_up"]
    if not offered or len(caught) != len(offered):
        raise EvidenceError(f"{path}: offered mutations lack exact catch-up observations")
    expected = [(cycle, tx, 3-tx) for cycle in range(1, 7)
                for tx in ([1] if cycle % 2 else [1, 2])]
    if [(r.get("cycle"), r.get("transaction"), r.get("mutations")) for r in offered] != expected:
        raise EvidenceError(f"{path}: wrong transaction or mutation schedule")
    unused = list(caught)
    catchup_ns = []
    for source in offered:
        key = (source.get("cycle"), source.get("cut"), source.get("transaction"))
        match = next((r for r in unused if
                      (r.get("cycle"), r.get("cut"), r.get("tx")) == key), None)
        if match is None:
            raise EvidenceError(f"{path}: unmatched offered source cut")
        unused.remove(match)
        delta = _positive(match.get("ns"), "catch-up timestamp") - _positive(source.get("ns"), "source timestamp")
        if delta < 0:
            raise EvidenceError(f"{path}: catch-up precedes offered mutation")
        # The automatic worker can catch up before the SQL oracle returns.
        # Measure from the beginning of the write through observed verification.
        elapsed_ns = _positive(match.get("elapsed_ns"), "write through verification")
        if not elapsed_ns:
            raise EvidenceError("empty write window")
        catchup_ns.append(elapsed_ns)
    if unused:
        raise EvidenceError(f"{path}: catch-up without an offered mutation")

    by_cycle = lambda event: {r.get("cycle") for r in rows if r.get("event") == event}
    if by_cycle("lifecycle_readers") != set(range(1, 7)):
        raise EvidenceError(f"{path}: missing reader observations")
    if {r["generation"] for r in rows if r.get("event") == "lifecycle_progress"} != set(range(1, 7)):
        raise EvidenceError(f"{path}: missing lifecycle progress")
    debt_rows = [r for r in rows if r.get("event") == "lifecycle_settled_debt"]
    if {r.get("cycle") for r in debt_rows} != {2, 4, 6}:
        raise EvidenceError(f"{path}: missing two-cycle settlement samples")
    for debt in debt_rows:
        _positive(debt.get("objects"), "settled objects")
        _positive(debt.get("bytes"), "settled bytes")
        if not debt.get("reclaimed_previous_wal"):
            raise EvidenceError(f"{path}: settlement has no reclaimed WAL evidence")

    readers = [sample for row in rows if row.get("event") == "lifecycle_readers"
               for sample in row.get("samples", [])]
    reader_ns = [_positive(r.get("latency_ns"), "reader latency") for r in readers]
    if not reader_ns:
        raise EvidenceError(f"{path}: empty reader observations")
    storage = [r for r in rows if r.get("event") == "lifecycle_storage"]
    physical_objects = [r.get("tracked_peak_objects", r.get("inventory_objects")) for r in storage]
    physical_bytes = [r.get("tracked_peak_bytes", r.get("inventory_bytes")) for r in storage]
    if not storage or any(type(n) is not int for n in physical_objects + physical_bytes):
        raise EvidenceError(f"{path}: missing physical inventory observations")
    inv=one(rows, "inventory")
    physical_objects.append(inv["peak_count"])
    physical_bytes.append(inv["peak_bytes"])
    wire_requests = end.get("wire_requests")
    wire_bytes = end.get("wire_bytes")
    if wire_requests is None or wire_bytes is None:
        drains = [r for r in rows if r.get("event") == "drain"]
        wire = [op for drain in drains for op in drain.get("wire", {}).values()]
        if not wire:
            raise EvidenceError(f"{path}: missing wire accounting")
        wire_requests = sum(op.get("requests", 0) for op in wire)
        wire_bytes = sum(op.get("request_bytes", 0) + op.get("response_bytes", 0) for op in wire)
    cpu = end.get("worker_cpu_seconds")
    if cpu is None:
        cpu_rows = [r.get("cpu_s") for r in rows if r.get("event") == "worker_exit"]
        cpu = sum(cpu_rows) if cpu_rows else None
    rss = [end.get("child_rss_bytes")]
    rss.extend(r.get("cumulative_peak_rss_bytes") for r in rows if r.get("event") == "child_high_water")
    rss = [n for n in rss if type(n) is int]

    activations = [_positive(r.get("time_to_active_ns"), "activation time") for r in cycles]
    verified = [_positive(r.get("time_to_verified_ns"), "verification time") for r in cycles]
    mutations = sum(_positive(r.get("mutations"), "offered mutations") for r in offered)
    settled_objects = [r["objects"] for r in debt_rows]
    settled_bytes = [r["bytes"] for r in debt_rows]
    return {
        "count": count, "run": Path(path).name, "elapsed_ns": elapsed,
        "cycle_count": len(cycles), "offered_transactions": len(offered),
        "offered_mutations": mutations, "caught_up_transactions": len(caught),
        "offered_mutations_per_second": mutations * 1_000_000_000 / elapsed,
        "catchup_min_ns": min(catchup_ns), "catchup_max_ns": max(catchup_ns),
        "activation_pause_max_ns": max(r["activation_ns"] for r in cycles),
        "backfill_max_ns": max(r["backfill_ns"] for r in cycles),
        "mutations_per_write_window_second": mutations * 1_000_000_000 / sum(catchup_ns),
        "activation_mean_ns": statistics.fmean(activations),
        "activation_max_ns": max(activations), "verified_max_ns": max(verified),
        "reader_samples": len(reader_ns), "reader_mean_ns": statistics.fmean(reader_ns),
        "reader_max_ns": max(reader_ns), "cpu_seconds": cpu,
        "peak_rss_bytes": max(rss, default=None),
        "physical_peak_objects": max(physical_objects), "physical_peak_bytes": max(physical_bytes),
        "settled_objects_max": max(settled_objects), "settled_bytes_max": max(settled_bytes),
        "requests": wire_requests, "wire_bytes": wire_bytes,
    }


METRICS = ("activation_pause_max_ns", "backfill_max_ns", "mutations_per_write_window_second",
           "elapsed_ns", "offered_mutations_per_second", "catchup_min_ns", "catchup_max_ns",
           "activation_mean_ns", "activation_max_ns", "verified_max_ns", "reader_mean_ns",
           "reader_max_ns", "cpu_seconds", "peak_rss_bytes", "physical_peak_objects",
           "physical_peak_bytes", "settled_objects_max", "settled_bytes_max", "requests", "wire_bytes")


def summarize(paths):
    runs = [reduce_run(path) for path in paths]
    groups = []
    for count in sorted({r["count"] for r in runs}):
        selected = [r for r in runs if r["count"] == count]
        ranges = {}
        for metric in METRICS:
            values = [r[metric] for r in selected if isinstance(r.get(metric), (int, float))]
            ranges[metric] = {"n": len(values), "min": min(values) if values else None,
                              "max": max(values) if values else None}
        groups.append({"count": count, "sample_size": len(selected), "ranges": ranges})
    return {"kind": "descriptive MS-120 automatic-run evidence", "runs": runs, "groups": groups}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path, help="complete .jsonl or .jsonl.gz run logs")
    args = parser.parse_args(argv)
    print(json.dumps(summarize(args.inputs), indent=2, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
