"""Opt-in MS-106 GET/LIST diagnostics. No keys, tokens, headers or bodies in output."""
import hashlib
import threading
import xml.etree.ElementTree as ET
from bisect import bisect_right
from collections import Counter
from urllib.parse import parse_qs, unquote, urlsplit


def resource(key):
    for name in ("manifest", "compactions"):
        if key.endswith("/gc/" + name + ".boundary"):
            return name + "_boundary"
        if key.endswith("." + name):
            return name + "_version"
    return "other"


def list_class(prefix):
    if not prefix:
        return "root"
    leaf = prefix.rstrip("/").rsplit("/", 1)[-1]
    return {"wal": "wal", "manifest": "manifest", "compactions": "compactions",
            "compacted": "sst"}.get(leaf, "unknown")


def _page(data):
    if len(data) > 2 ** 21:
        raise AssertionError("LIST response exceeds diagnostic limit")
    try:
        root = ET.fromstring(data)
    except (ET.ParseError, LookupError, ValueError):
        raise AssertionError("invalid LIST response") from None
    if root.tag.split("}")[-1] != "ListBucketResult" or len(root.findall("{*}IsTruncated")) != 1:
        raise AssertionError("invalid LIST response")
    truncated = root.findtext("{*}IsTruncated")
    token = root.findtext("{*}NextContinuationToken")
    if (truncated not in ("true", "false") or bool(token) != (truncated == "true")
            or len(root.findall("{*}NextContinuationToken")) != int(truncated == "true")):
        raise AssertionError("incomplete LIST pagination evidence")
    return token


class ReadLedger:
    """Follow the server's opaque continuation, never adjacent timestamps."""

    def __init__(self, limit):
        self.limit = limit
        self.details = []
        self.pending = {}
        self.completed = {}
        self.lock = threading.Lock()
        self.traversals = 0

    def observe(self, path, headers, status, data):
        url = urlsplit(path)
        key = unquote(url.path).lstrip("/").partition("/")[2]
        if key:
            conditional = any(h.lower() == "if-none-match" for h in headers)
            return (resource(key), conditional, None, None)
        args = parse_qs(url.query, keep_blank_values=True, max_num_fields=32)
        if any(len(args.get(k, ())) > 1 for k in ("prefix", "continuation-token")):
            raise AssertionError("ambiguous LIST request")
        prefix = args.get("prefix", [""])[0]
        token = args.get("continuation-token", [None])[0]
        if status != 200 or args.get("list-type") != ["2"] or token == "":
            raise AssertionError("unaccounted LIST response")
        following = _page(data)

        def identity(value):
            # Private, bounded join state. Discard on consumption. Never export it.
            return hashlib.sha256(prefix.encode() + b"\0" + value.encode()).digest()

        with self.lock:
            if token is None:
                if self.traversals >= self.limit:
                    raise AssertionError("LIST traversal capacity")
                self.traversals += 1
                traversal, page = self.traversals, 1
            else:
                prior = self.pending.pop(identity(token), None)
                if prior is None:
                    raise AssertionError("orphan LIST continuation")
                traversal, page = prior
            if following:
                ident = identity(following)
                if following == token or ident in self.pending or page >= self.limit:
                    raise AssertionError("ambiguous or excessive LIST continuation")
                self.pending[ident] = (traversal, page + 1)
            else:
                self.completed[traversal] = page
            return (list_class(prefix), False, traversal, page)

    def finish_worker(self):
        # Called after the listener has drained. A cold worker cannot finish
        # an earlier worker's traversal.
        if self.pending or len(self.completed) != self.traversals:
            raise AssertionError("missing LIST continuation page")


def _stages(spans):
    """Label owner activity. A background task may run in the same interval."""
    result = []
    for i, (name, start, end) in enumerate(spans):
        if end < start or (result and start < result[-1][2]):
            raise AssertionError("overlapping owner stages")
        prior = spans[i - 1][0] if i else None
        if name == "collection" and prior == "inventory":
            name = "pressure_collection"
        if name == "inventory" and prior == "retention":
            name = "pressure_sample" if i + 1 < len(spans) and spans[i + 1][0] == "collection" else "inventory_only"
        result.append((name, start, end))
    return result


def _context(stages, starts, start, end):
    index = bisect_right(starts, start) - 1
    if index >= 0 and start < stages[index][2]:
        return (stages[index][0], index) if end <= stages[index][2] else ("crossing", None)
    if index + 1 < len(starts) and starts[index + 1] < end:
        return "crossing", None
    return "unknown", None


def _check_wire(counts, wire):
    for method in ("GET", "LIST"):
        expected = wire.get(method, {})
        if expected.get("incomplete", 0) or any(
                counts[method, field] != expected.get(field, 0)
                for field in ("requests", "request_bytes", "response_bytes")):
            raise AssertionError("phase GET/LIST wire mismatch")


GET_CLASSES = {
    "manifest_version": ("manifest",),
    "compactions_version": ("compaction_metadata",),
    "manifest_boundary": ("other/mixed",),
    "compactions_boundary": ("other/mixed",),
    "other": ("other/mixed", "wal", "sst"),
}


def report(ledger, reads, spans, phases, classes, windows):
    """Validate the whole lifetime. Charge wire bytes on completion under bucket.lock."""
    ledger.finish_worker()
    if len(ledger.details) != len(reads) or len(reads) > ledger.limit:
        raise AssertionError("missing read detail or capacity exceeded")
    if len(windows) != sum(name == "workload" for name, *_ in phases):
        raise AssertionError("missing workload phase")
    stages = _stages(spans)
    starts = [row[1] for row in stages]
    groups = {}
    observed = Counter()
    counts = Counter()
    page_numbers = set()
    traversal_sizes = Counter()
    phase_rows = []
    cursor = 0
    window_index = 0
    for phase_index, (name, end, wire, _) in enumerate(phases):
        begin = phases[phase_index - 1][1] if phase_index else 0
        if end < begin:
            raise AssertionError("phase clock regressed")
        # Completion order is the wire ledger's order, even on clock ties.
        limit = sum(wire.get(m, {}).get("requests", 0) for m in ("GET", "LIST"))
        if not cursor <= limit <= len(reads):
            raise AssertionError("missing phase requests")
        first = cursor
        while cursor < limit:
            start, stop, method, category, status, incoming, outgoing = reads[cursor]
            kind, conditional, traversal, page = ledger.details[cursor]
            if not (0 <= start <= stop <= end and begin <= stop) or not status:
                raise AssertionError("invalid proxy interval or status")
            if method == "LIST":
                if category != "shared" or kind not in ("root", "wal", "manifest", "compactions", "sst", "unknown"):
                    raise AssertionError("LIST class mismatch")
                if not traversal or not page or (traversal, page) in page_numbers:
                    raise AssertionError("invalid or repeated LIST page")
                page_numbers.add((traversal, page))
                traversal_sizes[traversal] += 1
            elif method != "GET" or traversal is not None or page is not None:
                raise AssertionError("invalid read method")
            elif category not in GET_CLASSES.get(kind, ()):
                raise AssertionError("GET class mismatch")
            stage, index = _context(stages, starts, start, stop)
            group = (phase_index, method, kind, conditional, status, stage, start < begin)
            item = groups.setdefault(group, [0, 0, 0])
            item[0] += 1
            item[1] += incoming
            item[2] += outgoing
            observed[category, method, str(status)] += 1
            counts[method, "requests"] += 1
            counts[method, "request_bytes"] += incoming
            counts[method, "response_bytes"] += outgoing
            phase_rows.append((phase_index, index, start < begin))
            cursor += 1
        _check_wire(counts, wire)
        if name == "workload":
            # This sample precedes the observer's final stats request.
            if not phase_index or phases[phase_index - 1][0] != "before":
                raise AssertionError("missing pre-workload sample")
            _window_summary(windows[window_index], stages, reads[first:cursor],
                            ledger.details[first:cursor], begin, end)
            window_index += 1
    if cursor != len(reads) or len(traversal_sizes) != ledger.traversals:
        raise AssertionError("unreconciled reads or traversals")
    if dict(traversal_sizes) != ledger.completed or any(p > traversal_sizes[t] for t, p in page_numbers):
        raise AssertionError("missing LIST page")
    expected = Counter()
    for category, methods in classes.items():
        for method in ("GET", "LIST"):
            for status, n in methods.get(method, {}).get("statuses", {}).items():
                expected[category, method, status] += n
    if observed != expected:
        raise AssertionError("lifecycle read class/status mismatch")
    return {
        "detail_fields": ["resource", "if_none_match", "traversal", "page"],
        "details": ledger.details,
        "context_fields": ["phase_index", "owner_span_index_or_null", "crossed_phase"],
        "contexts": phase_rows,
        "owner_spans_ns": stages,
        "group_fields": ["phase_index", "method", "resource", "if_none_match", "status",
                         "concurrent_owner_stage", "crossed_phase", "requests", "request_bytes", "response_bytes"],
        "groups": [(*key, *values) for key, values in groups.items()],
        "pages_per_traversal": dict(traversal_sizes),
        "scope": "Indices refer to phase_ends and owner_spans_ns. Owner overlap does not prove caller identity. "
                 "Version 404s are candidate probes. No refresh pairs are inferred from HTTP order.",
    }


def snapshot_intervals(schedule, responses):
    """Use actual wakeup through response sampling, including client overhead."""
    if not schedule or len(schedule) != len(responses):
        raise AssertionError("incomplete read schedule")
    intervals = [(round(actual * 1e9), row[2]) for (_, actual), row in zip(schedule, responses)]
    if any(end < start for start, end in intervals):
        raise AssertionError("read clock regressed")
    return intervals


def _window_summary(window, stages, reads, details, begin, finish):
    changes = len(window["event_receipt_monotonic_ns"])
    elapsed = window["elapsed_seconds"]
    if changes == 0 or elapsed <= 0:
        raise AssertionError("invalid window denominators")
    metrics = Counter(dict.fromkeys(("GET_requests", "GET_bytes", "LIST_requests", "LIST_bytes",
                                    "LIST_first_pages", "LIST_continuations", "version_misses",
                                    "conditional_boundaries"), 0))
    starts = [row[1] for row in stages]
    by_stage = Counter()
    for row, detail in zip(reads, details):
        start, end, method, _, status, incoming, outgoing = row
        resource_name, conditional, traversal, page = detail
        metrics[method + "_requests"] += 1
        metrics[method + "_bytes"] += incoming + outgoing
        if traversal:
            metrics["LIST_first_pages" if page == 1 else "LIST_continuations"] += 1
            _, index = _context(stages, starts, start, end)
            by_stage[index] += 1
        elif resource_name.endswith("_version") and status == 404:
            metrics["version_misses"] += 1
        elif resource_name.endswith("_boundary") and conditional:
            metrics["conditional_boundaries"] += 1
    # Pair the leading retention check with its serialized monitor work.
    # Include turns crossing a window boundary but exclude partials from
    # comparisons of per-turn totals.
    turns = []
    batches = snapshot_intervals(window["snapshot_schedule"], window["read_responses"])
    for i, (name, start, end) in enumerate(stages):
        if name != "retention":
            continue
        last = i
        while last + 1 < len(stages) and stages[last + 1][0] in (
                "inventory", "inventory_only", "collection", "pressure_sample", "pressure_collection"):
            last += 1
            end = stages[last][2]
        if start >= finish or end <= begin or last == i:
            continue
        kind = stages[i + 1][0]
        if kind == "pressure_sample":
            kind = "pressure_collection"
        overlaps = [j for j, (left, right) in enumerate(batches) if start < right and left < end]
        slow = [j for j in overlaps if batches[j][1] - batches[j][0] > 60_000_000]
        turns.append({"kind": kind, "first_span": i, "last_span": last,
                      "partial": start < begin or end > finish,
                      "contained_list_pages": sum(by_stage[j] for j in range(i, last + 1)),
                      "overlapping_batches": overlaps, "over_60ms": slow})
    window["read_activity"] = {
        "scope": "Pre-stats workload. Count by completion. Concurrent owner work is contextual only.",
        "rates": {k: {"total": n, "per_second": n / elapsed, "per_change": n / changes}
                  for k, n in metrics.items()},
        "monitor_turns": turns,
        "list_pages_outside_single_owner_span": by_stage[None],
    }
