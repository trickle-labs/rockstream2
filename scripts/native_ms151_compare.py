"""Frozen, bounded MS-151 comparison of direct PostgreSQL and native Sales reads."""
import argparse
from contextlib import redirect_stdout
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import resource
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib

sys.dont_write_bytecode = True

from benchmark_native_overlap import RESULTS, delta, expected_snapshot, source_commit
from native_lifecycle_fixture import DEFAULT_DAEMON, PG_SETTINGS, docker, fixture, ids, local_endpoint, lock_fixture, replacement
from native_ms140_faults import Subscription
from native_ms147_diagnostic import estimate_canonical_source_bytes, seed_unmatched_customers_sql
from native_ms149_dashboard import CLEANUP_SQL, Dashboard, SEED, TRANSACTIONS, q4_check, verify_application_state, wire_totals
from native_ms145_diagnostic import Q4_SQL


ROOT = Path(__file__).resolve().parents[1]
BASE = replacement.base
PAIR_ORDER_SEED = "ms151-2026-01"
EXTRA_CUSTOMERS = 1_019
MAX_SOURCE_IMAGES = 1_024
MAX_ORDERS = 32
MAX_CANONICAL_BYTES = 65_536
READ_OFFSETS_NS = tuple(int(value * 1_000_000_000) for value in (2.00, 2.15, 2.30, 2.45, 2.60, 2.75, 2.90))
READ_WINDOW_NS = 3_000_000_000
TX_SPACING_NS = 4_000_000_000
FIRST_DISPLAY_DEADLINE_NS = 2_000_000_000
IDLE_NS = 5_000_000_000
ROW_END = "__MS151_RESULT_END__"
CADENCE_PROTOCOL_VERSION = "ms151-absolute-grid-v2"
CADENCE_APPROVAL_REF = "https://github.com/trickle-labs/rockstream2/issues/863#issuecomment-8257494163"
CADENCE_BOUNDS = {
    "max_lateness_ns": 100_000_000,
    "max_paired_offset_difference_ns": 50_000_000,
    "approval": {"decision_ref": CADENCE_APPROVAL_REF, "approved_by": "Grove"},
}
MAX_MONOTONIC_NS = (1 << 63) - 1


class TimedContext:
    def __init__(self, context, scope="fixture_context"):
        self.context = context
        self.scope = scope
        self.result = None

    def __enter__(self):
        return self.context.__enter__()

    def __exit__(self, kind, error, trace):
        started = time.monotonic_ns()
        exit_error = None
        try:
            return self.context.__exit__(kind, error, trace)
        except BaseException as failure:
            exit_error = failure
            if kind is not None:
                return False
            raise
        finally:
            completed = time.monotonic_ns()
            duration = completed - started
            if self.result is not None:
                self.result["cleanup_seconds"] = self.result.get("cleanup_seconds", 0.0) + duration / 1e9
            print(json.dumps({"event": "timed_context_exit", "scope": self.scope,
                              "started_ns": started, "completed_ns": completed,
                              "duration_ns": duration,
                              "triggering_failure_type": kind.__name__ if kind else None,
                              "context_exit_returned": exit_error is None,
                              "context_exit_error_type": type(exit_error).__name__ if exit_error else None}),
                  flush=True)

NAMES = ("sales", "r2", "r3", "r4", "r5")
HARDCODED_ROWS = (
    {
        "sales": [["North", 1, "1000"]], "r2": [["North", 1]],
        "r3": [["North", "1000"]], "r4": [["North", 1]], "r5": [["North", "1000"]],
    },
    {
        "sales": [["West", 2, "3000"]], "r2": [["West", 2]],
        "r3": [["West", "3000"]], "r4": [["West", 2]], "r5": [["West", "3000"]],
    },
    {
        "sales": [["West", 2, "2850"]], "r2": [["West", 2]],
        "r3": [["West", "2850"]], "r4": [["West", 2]], "r5": [["West", "2850"]],
    },
    {
        "sales": [["West", 1, "1850"]], "r2": [["West", 1]],
        "r3": [["West", "1850"]], "r4": [["West", 1]], "r5": [["West", "1850"]],
    },
    {
        "sales": [["West", 2, "2350"]], "r2": [["West", 2]],
        "r3": [["West", "2350"]], "r4": [["West", 2]], "r5": [["West", "2350"]],
    },
)


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def assert_rows(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: complete result differs from independent expected rows")


def verify_cli_identity(binary, expected_sha256):
    require(re.fullmatch(r"[0-9a-f]{64}", expected_sha256 or "") is not None,
            "invalid reviewed CLI SHA-256")
    actual_sha256 = hashlib.sha256(binary.read_bytes()).hexdigest()
    require(actual_sha256 == expected_sha256, "CLI binary differs from reviewed build record")


def validate_cadence_bounds(bounds):
    require(type(bounds) is dict, "prospective cadence bounds are unset or invalid")
    lateness = bounds.get("max_lateness_ns")
    paired = bounds.get("max_paired_offset_difference_ns")
    require(type(lateness) is int and 0 < lateness < TX_SPACING_NS,
            "maximum offer lateness must be an approved integer in (0, four seconds)")
    require(type(paired) is int and 0 <= paired < lateness,
            "paired-offset bound must be an approved integer in [0, maximum lateness)")
    approval = bounds.get("approval")
    require(type(approval) is dict
            and isinstance(approval.get("decision_ref"), str) and approval["decision_ref"].strip()
            and isinstance(approval.get("approved_by"), str) and approval["approved_by"].strip(),
            "prospective cadence bounds lack separate maintainer approval")
    return {"max_lateness_ns": lateness,
            "max_paired_offset_difference_ns": paired,
            "approval": {"decision_ref": approval["decision_ref"],
                         "approved_by": approval["approved_by"]}}


def cadence_protocol_record(bounds=None):
    result = {
        "version": CADENCE_PROTOCOL_VERSION,
        "target_definition": "T_k = seed_commit_ack_ns + k * 4000000000",
        "offset_definition": "O_k = actual_offer_ns - T_k (signed nanoseconds)",
        "target_retiming": False,
        "bounds_approved": False,
        "max_lateness_ns": None,
        "max_paired_offset_difference_ns": None,
        "approval": None,
    }
    try:
        approved = approved_cadence_bounds()
        validated = approved if bounds is None else validate_cadence_bounds(bounds)
    except AssertionError:
        return result
    if validated != approved:
        return result
    result.update(bounds_approved=True, max_lateness_ns=validated["max_lateness_ns"],
                  max_paired_offset_difference_ns=validated["max_paired_offset_difference_ns"],
                  approval=validated["approval"])
    return result


def approved_cadence_bounds():
    bounds = validate_cadence_bounds(CADENCE_BOUNDS)
    require(bounds["max_lateness_ns"] == 100_000_000
            and bounds["max_paired_offset_difference_ns"] == 50_000_000
            and bounds["approval"]["decision_ref"] == CADENCE_APPROVAL_REF
            and bounds["approval"]["approved_by"] == "Grove",
            "prospective cadence bounds do not match the approved #863 decision")
    return bounds


def offer_target_ns(seed_commit_ack_ns, step):
    require(type(seed_commit_ack_ns) is int and 0 <= seed_commit_ack_ns <= MAX_MONOTONIC_NS,
            "invalid seed commit-ack monotonic timestamp")
    require(type(step) is int and 1 <= step <= len(TRANSACTIONS), "invalid offer step")
    target = seed_commit_ack_ns + step * TX_SPACING_NS
    require(target <= MAX_MONOTONIC_NS, "offer target exceeds monotonic timestamp range")
    return target


def offer_timing_fields(step, seed_commit_ack_ns, offer_ns, previous_offer_ns=None):
    target = offer_target_ns(seed_commit_ack_ns, step)
    require(type(offer_ns) is int and 0 <= offer_ns <= MAX_MONOTONIC_NS,
            "invalid actual offer monotonic timestamp")
    previous = seed_commit_ack_ns if previous_offer_ns is None else previous_offer_ns
    require(type(previous) is int and 0 <= previous <= MAX_MONOTONIC_NS and offer_ns >= previous,
            "actual offer timestamp is duplicate or out of order")
    return {
        "offer_id": step,
        "offer_target_ns": target,
        "offer_actual_ns": offer_ns,
        "offer_offset_ns": offer_ns - target,
        "actual_offer_spacing_ns": offer_ns - previous,
        "offer_spacing_basis": "seed_commit_ack" if previous_offer_ns is None else "previous_offer",
    }


def validate_offer_time(step, seed_commit_ack_ns, offer_ns, bounds, previous_offer_ns=None):
    bounds = validate_cadence_bounds(bounds)
    timing = offer_timing_fields(step, seed_commit_ack_ns, offer_ns, previous_offer_ns)
    offset = timing["offer_offset_ns"]
    require(offset >= 0, f"step {step} offer was early by {-offset}ns")
    require(offset <= bounds["max_lateness_ns"],
            f"step {step} offer missed the maximum lateness bound; offset_ns={offset}")
    return timing


def verify_cadence(arms, bounds):
    bounds = validate_cadence_bounds(bounds)
    require(len(arms) == 2, "prospective cadence comparison requires both arms")
    by_arm = {result["arm"]: result for result in arms}
    require(set(by_arm) == {"A", "B"}, "prospective cadence comparison is missing an arm")
    offsets = {}
    for arm, result in by_arm.items():
        seed_ack = result.get("seed_commit_ack_ns")
        oracle_complete = result.get("seed_oracle_complete_ns")
        require(type(oracle_complete) is int and type(seed_ack) is int,
                f"comparison {arm} seed oracle completion is missing")
        seed_evidence = result.get("seed")
        seed_reads = seed_evidence.get("reads") if isinstance(seed_evidence, dict) else None
        require(isinstance(seed_reads, list) and seed_reads and isinstance(seed_reads[0], dict),
                f"comparison {arm} seed display evidence is missing")
        seed_display_start = seed_reads[0].get("display_start_ns")
        seed_display_end = seed_reads[0].get("display_end_ns")
        seed_oracle_start = result.get("seed_oracle_start_ns")
        require(type(seed_display_start) is int and type(seed_display_end) is int
                and type(seed_oracle_start) is int
                and seed_ack <= seed_display_start <= seed_display_end <= seed_oracle_start <= oracle_complete,
                f"comparison {arm} seed ACK, display or independent oracle timestamps are missing or out of order")
        seed_deadline_met = seed_display_end - seed_ack <= FIRST_DISPLAY_DEADLINE_NS
        require(seed_reads[0].get("display_deadline_met") is seed_deadline_met and seed_deadline_met,
                f"comparison {arm} missed the seed display deadline")
        transactions = result.get("transactions")
        require(isinstance(transactions, list) and len(transactions) == len(TRANSACTIONS)
                and [item.get("step") for item in transactions if isinstance(item, dict)] == [1, 2, 3, 4],
                f"comparison {arm} transaction offer schedule is incomplete or duplicated")
        previous_offer = None
        previous_oracle = oracle_complete
        offsets[arm] = []
        for step, item in enumerate(transactions, start=1):
            timing = validate_offer_time(step, seed_ack, item.get("offer_actual_ns"), bounds)
            require(item.get("offer_id") == step and item.get("offer_target_ns") == timing["offer_target_ns"]
                    and item.get("offer_offset_ns") == timing["offer_offset_ns"],
                    f"comparison {arm} step {step} offer identity or immutable target differs")
            actual_spacing = item["offer_actual_ns"] - (seed_ack if previous_offer is None else previous_offer)
            require(item.get("actual_offer_spacing_ns") == actual_spacing
                    and item.get("offer_spacing_basis") == ("seed_commit_ack" if previous_offer is None else "previous_offer"),
                    f"comparison {arm} step {step} actual offer spacing is missing or invalid")
            require(item["offer_actual_ns"] >= previous_oracle,
                    f"comparison {arm} step {step} offered before the preceding oracle completed")
            transaction_begin = item.get("source_transaction_begin_ns")
            ack = item.get("commit_ack_ns")
            display_start = item.get("first_display_start_ns")
            display_end = item.get("first_display_end_ns")
            require(type(transaction_begin) is int and type(ack) is int
                    and type(display_start) is int and type(display_end) is int
                    and item["offer_actual_ns"] <= transaction_begin <= ack <= display_start <= display_end,
                    f"comparison {arm} step {step} offer, transaction begin, ACK or first-display timestamps are missing or out of order")
            deadline_met = display_end - ack <= FIRST_DISPLAY_DEADLINE_NS
            require(item.get("display_deadline_met") is deadline_met and deadline_met,
                    f"comparison {arm} step {step} missed the two-second display deadline")
            oracle_start = item.get("oracle_start_ns")
            oracle_end = item.get("oracle_complete_ns")
            require(type(oracle_start) is int and type(oracle_end) is int
                    and display_end <= oracle_start <= oracle_end,
                    f"comparison {arm} step {step} independent oracle timestamps are missing")
            offsets[arm].append(timing["offer_offset_ns"])
            previous_offer = item["offer_actual_ns"]
            previous_oracle = oracle_end
    for step, (offset_a, offset_b) in enumerate(zip(offsets["A"], offsets["B"]), start=1):
        difference = abs(offset_a - offset_b)
        require(difference <= bounds["max_paired_offset_difference_ns"],
                f"step {step} paired offer offsets exceed the approved bound; difference_ns={difference}")
    return {"passed": True, "version": CADENCE_PROTOCOL_VERSION, "offer_offsets_ns": offsets,
            "maximum_lateness_ns": bounds["max_lateness_ns"],
            "maximum_paired_offset_difference_ns": bounds["max_paired_offset_difference_ns"]}


def readiness_response(expected_cut, wire):
    """Classify one bounded readiness line without retaining its payload."""
    if wire is None or wire == "":
        return {"state": "missing", "expected_ready_cut": expected_cut,
                "actual_ready_cut": None, "wire_bytes": 0, "truncated": False}
    text = wire.decode("utf-8", "replace") if isinstance(wire, bytes) else wire
    byte_count = len(text.encode("utf-8", "replace"))
    if not text.endswith("\n"):
        return {"state": "malformed", "expected_ready_cut": expected_cut,
                "actual_ready_cut": None, "wire_bytes": byte_count,
                "truncated": byte_count >= 65_536}
    try:
        value = json.loads(text)
    except (json.JSONDecodeError, TypeError, ValueError):
        return {"state": "malformed", "expected_ready_cut": expected_cut,
                "actual_ready_cut": None, "wire_bytes": byte_count, "truncated": False}
    actual = value.get("ready") if type(value) is dict else None
    valid = type(value) is dict and set(value) == {"ready"} and type(actual) is int
    state = "invalid"
    if valid:
        state = "unverified" if expected_cut is None else ("valid" if actual == expected_cut else "invalid")
    return {"state": state,
            "expected_ready_cut": expected_cut,
            "actual_ready_cut": actual if type(actual) is int else None,
            "wire_bytes": byte_count, "truncated": False}


def child_poll_state(child):
    returncode = child.poll()
    return {"child_poll_state": "running" if returncode is None else "exited",
            "child_returncode": returncode}


def readiness_event(expected_cut, wire, child):
    return {"event": "readiness_response", **readiness_response(expected_cut, wire),
            **child_poll_state(child)}


def readiness_failure_events(expected_cut, response, child, error):
    response = readiness_response(expected_cut, None) if response is None else response
    state = child_poll_state(child)
    events = [{"event": "readiness_failure", **response, **state,
               "error_type": type(error).__name__}]
    if isinstance(error, TimeoutError):
        events.append({"event": "readiness_timeout", "deadline_seconds": 20,
                       "child_poll_state": state["child_poll_state"]})
    return events


def self_check():
    """Exercise the exact comparator with wrong-cents, stale and partial controls."""
    actual = {name: rows[:] for name, rows in HARDCODED_ROWS[1].items()}
    assert_rows(actual, HARDCODED_ROWS[1], "positive control")
    wrong_cents = {name: rows[:] for name, rows in actual.items()}
    wrong_cents["sales"] = [["West", 2, "3001"]]
    stale = {name: rows[:] for name, rows in HARDCODED_ROWS[0].items()}
    partial = {name: rows[:] for name, rows in actual.items()}
    partial["sales"] = []
    rejected = {}
    for label, candidate in (("wrong_cents", wrong_cents), ("stale", stale), ("partial", partial)):
        try:
            assert_rows(candidate, HARDCODED_ROWS[1], label)
        except AssertionError:
            rejected[label] = True
        else:
            raise AssertionError(f"negative control escaped comparator: {label}")
    require(all(rejected.values()), "negative control failed")
    return {"positive_exact_cut": True, "rejected": rejected}


def marker_value(line, marker):
    prefix = f"__MS151_{marker}__"
    if line == prefix:
        return ""
    if not line.startswith(prefix + " "):
        raise RuntimeError(f"expected {prefix} marker, got {line[:128]!r}")
    return line[len(prefix) + 1:]


def source_commit_ack(sql, root, dml, trace=None):
    env = {"PATH": os.environ["PATH"], "LC_ALL": "C", "TZ": "UTC",
           "PGOPTIONS": "-c statement_timeout=10s"}
    if trace is not None:
        trace.launch_uncertain = True
    process = subprocess.Popen(
        ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", str(root), "-p", "5432",
         "-U", "postgres", "-d", "postgres"],
        cwd="/private/tmp", env=env, text=True, stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=1, start_new_session=True,
    )
    start_lsn = xid = None
    begin_ns = ack_ns = None
    try:
        if trace is not None:
            trace.track_client(process)
        process.stdin.write("SELECT pg_current_wal_insert_lsn()::text AS start \\gset\n"
                            "\\echo __MS151_START__ :start\n")
        process.stdin.flush()
        start_lsn = marker_value(BASE.line(process.stdout), "START")
        begin_ns = time.monotonic_ns()
        if trace is not None:
            trace.mark("seed_begin", begin_ns)
        process.stdin.write("BEGIN;\n\\echo __MS151_BEGIN__\n")
        process.stdin.flush()
        marker_value(BASE.line(process.stdout), "BEGIN")
        process.stdin.write("SELECT pg_current_xact_id()::text AS tx \\gset\n"
                            "\\echo __MS151_XID__ :tx\n")
        process.stdin.flush()
        xid = marker_value(BASE.line(process.stdout), "XID")
        process.stdin.write(dml + "\nCOMMIT;\n\\echo __MS151_ACK__\n")
        process.stdin.flush()
        marker_value(BASE.line(process.stdout), "ACK")
        ack_ns = time.monotonic_ns()
        if trace is not None:
            trace.mark("seed_ack", ack_ns)
        print(json.dumps({"event": "source_commit_ack", "xid": xid, "begin_ns": begin_ns,
                          "commit_ack_ns": ack_ns, "source_transaction_ns": ack_ns - begin_ns}), flush=True)
        process.stdin.write("\\q\n")
        process.stdin.flush()
        process.wait(timeout=5)
        if process.returncode != 0:
            raise RuntimeError("source PostgreSQL client failed: " + process.stderr.read(512))
    except BaseException as error:
        if trace is not None:
            trace.failure(error)
        raise
    finally:
        if process.poll() is None:
            try:
                process.kill()
                process.wait(timeout=5)
            except BaseException as cleanup_error:
                if trace is not None:
                    print(json.dumps({"event": "source_client_cleanup_failure",
                                      "error_type": type(cleanup_error).__name__,
                                      "error": str(cleanup_error)[:512]}), flush=True)
                raise
    if not start_lsn or not xid or begin_ns is None or ack_ns is None:
        raise RuntimeError("source PostgreSQL client missed a commit marker")
    cut = sql(f"""
        SELECT (end_lsn - '0/0')::text FROM pg_get_wal_records_info(
          '{start_lsn}', pg_current_wal_flush_lsn())
        WHERE xid='{xid}' AND resource_manager='Transaction' AND record_type='COMMIT'
    """)
    cut_resolved_ns = time.monotonic_ns()
    if trace is not None:
        trace.mark("cut_resolved", cut_resolved_ns)
    if not cut.isdigit() or not xid.isdigit():
        raise RuntimeError("source commit WAL record was not identified")
    print(json.dumps({"event": "source_cut_resolved", "cut": int(cut), "xid": int(xid),
                      "ack_to_cut_resolution_ns": cut_resolved_ns - ack_ns}), flush=True)
    return int(cut), int(xid), begin_ns, ack_ns, cut_resolved_ns


def seed_and_history(sql, cohort, root, trace=None):
    cleanup_cut, cleanup_xid, begin_ns, commit_ack_ns, cut_resolved_ns = source_commit_ack(sql, root, CLEANUP_SQL, trace)
    cut, xid = cleanup_cut, cleanup_xid
    if cohort == "large":
        statement = seed_unmatched_customers_sql(EXTRA_CUSTOMERS)
        require(statement.count("West-CH-Region-Unmatched-") == EXTRA_CUSTOMERS,
                "large cohort customer count")
        cut, xid, begin_ns, commit_ack_ns, cut_resolved_ns = source_commit_ack(sql, root, statement)
    elif cohort != "small":
        raise ValueError("invalid cohort")
    if trace is not None:
        trace.mark("source_validation_start")
    current = replacement.images(sql)
    counts = {"customers": sum(1 for row in current if "C" in row),
              "orders": sum(1 for row in current if "O" in row), "images": len(current)}
    expected_images = 2 if cohort == "small" else 2 + EXTRA_CUSTOMERS
    require(counts == {"customers": expected_images - 1, "orders": 1, "images": expected_images},
            "source fixture did not match the exact cohort")
    require(counts["images"] <= MAX_SOURCE_IMAGES and counts["orders"] <= MAX_ORDERS,
            "existing source admission limits")
    estimate = estimate_canonical_source_bytes(EXTRA_CUSTOMERS if cohort == "large" else 0)
    require(estimate <= MAX_CANONICAL_BYTES, "existing canonical source byte limit")
    if trace is not None:
        trace.mark("source_validation_end")
    return {"cut": cut, "xid": xid, "begin_ns": begin_ns, "commit_ack_ns": commit_ack_ns,
            "cut_resolution_seconds": (cut_resolved_ns - commit_ack_ns) / 1e9,
            "cleanup_cut": cleanup_cut, "cleanup_xid": cleanup_xid,
            "counts": counts, "canonical_source_bytes_upper_bound": estimate}


def row_values(sql):
    return expected_snapshot(sql, 5)


def verify_hardcoded(actual, cut_index, cohort):
    expected = HARDCODED_ROWS[cut_index]
    rows = {name: actual[index] for index, name in enumerate(NAMES)}
    if cohort == "large":
        # The extra 32-byte customers have no orders and must not affect any configured result.
        pass
    assert_rows(rows, expected, f"cut {cut_index} ({cohort})")
    return rows


def pg_snapshot(sql, root, include_plans=False):
    setting_names = (
        "autovacuum", "listen_addresses", "log_temp_files", "max_connections",
        "max_parallel_workers", "max_replication_slots", "max_wal_senders", "max_wal_size",
        "max_worker_processes", "max_slot_wal_keep_size", "port", "shared_buffers",
        "temp_file_limit", "unix_socket_directories", "unix_socket_permissions", "wal_level",
        "wal_sender_timeout",
    )
    settings = {name: sql("SHOW " + name) for name in setting_names}
    require(settings["unix_socket_directories"] == str(root), "PostgreSQL fixture socket path changed")
    settings["unix_socket_directories"] = "<fixture-root>"
    settings_sha256 = hashlib.sha256(json.dumps(settings, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    require(settings_sha256 == PG_SETTINGS, "PostgreSQL settings differ from the accepted fixture")
    wal = json.loads(sql("SELECT to_jsonb(s) FROM pg_stat_wal AS s"))
    database = json.loads(sql("SELECT to_jsonb(s) FROM pg_stat_database AS s WHERE datname=current_database()"))
    io = json.loads(sql("SELECT coalesce(json_agg(to_jsonb(s) ORDER BY backend_type,object,context),'[]') FROM pg_stat_io AS s"))
    plans = ([sql("EXPLAIN (COSTS TRUE, FORMAT TEXT) " + query).splitlines() for query in RESULTS]
             if include_plans else None)
    indexes = (json.loads(sql("SELECT coalesce(json_agg(json_build_object('schema',schemaname,'table',tablename,'name',indexname,'definition',indexdef) ORDER BY schemaname,tablename,indexname),'[]') FROM pg_indexes WHERE schemaname NOT IN ('pg_catalog','information_schema')"))
               if include_plans else None)
    files = [path for path in (Path(root) / "pg").rglob("*") if path.is_file()]
    wal_files = [path for path in (Path(root) / "pg" / "pg_wal").rglob("*") if path.is_file()]
    data_bytes = sum(path.stat().st_size for path in files)
    wal_bytes = sum(path.stat().st_size for path in wal_files)
    largest_file = max((path.stat().st_size for path in files), default=0)
    require(data_bytes <= 512 << 20 and largest_file <= 64 << 20,
            "existing PostgreSQL fixture disk limits")
    server_version_num = sql("SHOW server_version_num")
    require(server_version_num == "180007", "PostgreSQL 18.7 is required")
    return {
        "server_version_num": server_version_num,
        "wal_level": sql("SHOW wal_level"),
        "track_commit_timestamp": sql("SHOW track_commit_timestamp"),
        "settings": settings,
        "settings_sha256": settings_sha256,
        "wal": wal,
        "database": database,
        "io": io,
        "indexes": indexes,
        "database_bytes": int(sql("SELECT pg_database_size(current_database())")),
        "pg_data_bytes": data_bytes,
        "pg_wal_bytes": wal_bytes,
        "largest_file_bytes": largest_file,
        "plans": plans,
    }


def process_sample(run):
    from native_ms140_costs import process_sample as sample
    value = sample(run)
    value["worker_sample_status"] = "attributed_pid_sample" if value["worker"] is not None else "unavailable"
    if value["worker"] is not None:
        value["worker"]["cpu_time_scope"] = "cumulative CPU time for this exact PID; ps resolution"
        value["worker"]["rss_scope"] = "instantaneous resident set in KiB; not a high-water mark"
    value["silo_cgroup_status"] = "attributed_fixture_sample" if value["silo_cgroup"] is not None else "unavailable"
    try:
        pg_pid = int((Path(run.root) / "pg" / "postmaster.pid").read_text().splitlines()[0])
        rows = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,time=,rss="],
                              capture_output=True, text=True, timeout=2, check=True).stdout.splitlines()
        processes = {}
        for line in rows:
            parts = line.split()
            if len(parts) == 4:
                pid, ppid, cpu_time, rss_kib = parts
                processes[int(pid)] = {"pid": int(pid), "ppid": int(ppid),
                                       "cpu_time": cpu_time, "rss_kib": int(rss_kib)}
        owned = {pg_pid}
        while True:
            children = {pid for pid, item in processes.items() if item["ppid"] in owned}
            if children <= owned:
                break
            owned.update(children)
        value["postgres_processes"] = [processes[pid] for pid in sorted(owned) if pid in processes]
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        value["postgres_processes"] = None
    own = resource.getrusage(resource.RUSAGE_SELF)
    child = resource.getrusage(resource.RUSAGE_CHILDREN)
    value["supervisor"] = {
        "cumulative_self_cpu_seconds": own.ru_utime + own.ru_stime,
        "self_rss_high_water_platform_units": own.ru_maxrss,
        "scope": "supervisor process since start",
    }
    value["reaped_children_cumulative"] = {
        "cumulative_cpu_seconds": child.ru_utime + child.ru_stime,
        "cumulative_rss_high_water_platform_units": child.ru_maxrss,
        "scope": "all reaped supervisor children since start, including unrelated children",
    }
    return value


def wait_until(target_ns):
    while True:
        remaining = target_ns - time.monotonic_ns()
        if remaining <= 0:
            return
        time.sleep(min(remaining / 1_000_000_000, 0.25))


def display(dashboard, client, position):
    client.position = position
    return dashboard.commit(client)


def bag_rows(bag):
    return [list(row) for row in sorted(bag) for _ in range(bag[row])]


def close_app_resources(sub, app_dir):
    try:
        if sub is not None:
            sub.close()
    finally:
        shutil.rmtree(app_dir)


def verify_direct_display(client, cut_index):
    if client.last_bag is None:
        raise AssertionError("direct display did not retain the fetched Sales bag")
    assert_rows(bag_rows(client.last_bag), HARDCODED_ROWS[cut_index]["sales"],
                f"direct display cut {cut_index}")


class DirectClient:
    """One persistent psql connection; every bag read fetches the full direct query result."""

    def __init__(self, root, trace=None):
        self.trace = trace
        if trace is not None:
            trace.mark("client_launch")
        env = {"PATH": os.environ["PATH"], "LC_ALL": "C", "TZ": "UTC"}
        self.process = None
        try:
            if trace is not None:
                trace.launch_uncertain = True
            self.process = subprocess.Popen(
                ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-F", "\x1f", "-h", str(root),
                 "-p", "5432", "-U", "postgres", "-d", "postgres"],
                cwd="/private/tmp", env=env, text=True, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=1, start_new_session=True,
            )
            if trace is not None:
                trace.track_client(self.process)
            self.position = None
            self.cursor = "direct-postgresql-session"
            self.last_bag = None
            self._query("SET statement_timeout='10s'; SELECT '__MS151_READY__';", "__MS151_READY__")
            if trace is not None:
                trace.mark("client_ready")
        except BaseException as error:
            if trace is not None:
                trace.failure(error)
            try:
                if self.process is not None:
                    self.close()
            except BaseException as cleanup_error:
                if trace is not None:
                    print(json.dumps({"event": "client_cleanup_failure", "error_type": type(cleanup_error).__name__,
                                      "error": str(cleanup_error)[:512]}), flush=True)
                raise RuntimeError(f"direct client readiness failed and cleanup failed: {cleanup_error}") from error
            raise

    def _query(self, statement, marker):
        if self.process.poll() is not None:
            raise RuntimeError("direct PostgreSQL client exited")
        if self.trace is not None and marker == ROW_END:
            self.trace.mark("query_submit")
        self.process.stdin.write(statement + "\n")
        self.process.stdin.flush()
        rows = []
        last_row_ns = None
        while True:
            if self.trace is None:
                line = BASE.line(self.process.stdout)
            else:
                try:
                    line = self.process.stdout.readline(65536)
                    if not line.endswith("\n"):
                        raise RuntimeError("missing or truncated direct client response")
                    line = line.rstrip("\n")
                except BaseException:
                    self.trace.disarm()
                    raise
            now = time.monotonic_ns() if self.trace is not None and marker == ROW_END else None
            if line == marker:
                if now is not None:
                    if last_row_ns is not None:
                        self.trace.mark("last_row", last_row_ns)
                    self.trace.mark("query_complete_marker", now)
                return rows
            if now is not None:
                if not rows:
                    self.trace.mark("first_row", now)
                last_row_ns = now
            rows.append(line)

    def bag(self, member):
        if member != "sales" or self.position is None:
            raise ValueError("direct client can read only its positioned Sales result")
        query = f"SELECT region,n,amount FROM ({RESULTS[0]}) AS complete_sales(region,n,amount) ORDER BY region;"
        rows = self._query(query + f" SELECT '{ROW_END}';", ROW_END)
        if self.trace is not None:
            self.trace.mark("decode_start")
        bag = {}
        for row in rows:
            fields = row.split("\x1f")
            if len(fields) != 3:
                raise AssertionError("direct query returned a partial Sales row")
            region, count, amount = fields
            cents = Decimal(amount) * 100
            if cents != cents.to_integral_value():
                raise AssertionError("direct query returned fractional cents")
            key = (region, int(count), str(int(cents)))
            bag[key] = bag.get(key, 0) + 1
        self.last_bag = bag
        if self.trace is not None:
            self.trace.mark("decode_complete")
        return bag

    def close(self):
        if self.process.poll() is None:
            self.process.stdin.write("\\q\n")
            self.process.stdin.flush()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
            raise RuntimeError("direct PostgreSQL client did not stop")
        if self.process.returncode != 0:
            diagnostic = self.process.stderr.read(4096)
            raise RuntimeError("direct PostgreSQL client failed: " + diagnostic[:512])


def unit_without_oracle(sub, ask, sequence, cut, xid, snapshot=False, deadline_ns=None):
    """Apply a complete signed unit without passing PostgreSQL result rows to the client."""
    token = sub.token
    identity = (sequence, cut, xid)
    row_pages = 0
    frames = 0
    polls = 0
    started = time.monotonic_ns()
    deadline_ns = time.monotonic_ns() + FIRST_DISPLAY_DEADLINE_NS if deadline_ns is None else deadline_ns
    while frames < 12:
        frame = sub.pull(ask, token)
        polls += 1
        if frame == {"status": "current"}:
            if time.monotonic_ns() >= deadline_ns:
                elapsed_ns = time.monotonic_ns() - started
                print(json.dumps({"event": "delivery_timeout", "sequence": sequence, "cut": cut,
                                  "pull_requests": polls, "elapsed_ns": elapsed_ns}), flush=True)
                raise TimeoutError(f"native delivery missed the two-second deadline; elapsed_ns={elapsed_ns}")
            time.sleep(0.002)
            continue
        if (type(frame) is not dict or "error" in frame
                or (frame.get("sequence"), frame.get("cut"), frame.get("xid")) != identity
                or frame.get("snapshot") is not snapshot):
            raise AssertionError("native delivery was wrong-cut, stale, partial or refused")
        frames += 1
        if frame["kind"] == "rows":
            row_pages += 1
            if frame["ordinal"] != 1 or frame["member"] != "sales":
                raise AssertionError("native Sales delivery page mismatch")
        end = sub.client.frame(frame)
        token = frame["token"]
        if end is not None:
            if row_pages != 1:
                raise AssertionError("native delivery did not contain exactly one complete Sales page")
            sub.token = sub.applied_token = end
            elapsed = time.monotonic_ns() - started
            print(json.dumps({"event": "delivery_unit", "sequence": sequence, "cut": cut,
                              "snapshot": snapshot, "pull_requests": polls,
                              "elapsed_ns": elapsed}), flush=True)
            return end
    raise AssertionError("native complete delivery unit exceeded the existing frame bound")


def read_window(demand, ack_ns, dashboard, client, position):
    samples = []
    offsets = (0,) if demand == 1 else (0, *READ_OFFSETS_NS)
    for index, offset in enumerate(offsets, start=1):
        target = ack_ns + offset
        if offset:
            wait_until(target)
        started = time.monotonic_ns()
        rendered = display(dashboard, client, position)
        finished = time.monotonic_ns()
        sample = {
            "read": index,
            "scheduled_offset_ns": offset,
            "display_start_ns": started,
            "display_end_ns": finished,
            "actual_start_offset_ns": started - ack_ns,
            "schedule_lateness_ns": max(0, started - target),
            "duration_ns": finished - started,
            "display_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
            "display": rendered,
            "sales_rows": bag_rows(client.last_bag),
            "complete": True,
        }
        if index == 1:
            sample.update(display_deadline_ns=ack_ns + FIRST_DISPLAY_DEADLINE_NS,
                          display_deadline_met=finished - ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                          display_deadline_overrun_ns=max(0, finished - ack_ns - FIRST_DISPLAY_DEADLINE_NS))
        samples.append(sample)
        print(json.dumps({"event": "read", **sample}), flush=True)
        verify_direct_display(client, position[0] - 1)
        if index == 1 and finished - ack_ns > FIRST_DISPLAY_DEADLINE_NS:
            raise TimeoutError("first PostgreSQL display exceeded two-second deadline")
    wait_until(ack_ns + READ_WINDOW_NS)
    return samples


def checked_slot_count(sql):
    count = sql("SELECT count(*) FROM pg_replication_slots")
    require(count == "0", "expected no remaining replication slots")
    return int(count)


def direct_arm(arm_id, cohort, demand, binary, expected_cli_sha256):
    verify_cli_identity(binary, expected_cli_sha256)
    approved_cadence_bounds()
    started = time.monotonic_ns()
    with lock_fixture(), local_endpoint(expected_daemon=DEFAULT_DAEMON):
        if ids("container") or ids("network"):
            raise RuntimeError("another owned PostgreSQL/Silo fixture is active")
        temporary = TimedContext(tempfile.TemporaryDirectory(dir="/private/tmp", prefix="ms151-pg-"),
                                 "temporary_postgres_directory")
        with temporary as scratch:
            postgres = TimedContext(BASE.postgres(Path(scratch), bounded=True, timestamps=True),
                                    "postgres_fixture")
            with postgres as (sql, _restart):
                source = seed_and_history(sql, cohort, scratch)
                setup_done = time.monotonic_ns()
                snapshot_before = pg_snapshot(sql, scratch, include_plans=True)
                launch_ns = time.monotonic_ns()
                client = DirectClient(scratch)
                try:
                    dashboard = Dashboard()
                    process_run = type("Run", (), {"root": Path(scratch), "worker_pid": client.process.pid, "silo_id": None})()
                    process_samples = {"client_ready": process_sample(process_run)}
                except BaseException:
                    client.close()
                    raise
                try:
                    position = (1, source["cut"])
                    initial_ack_ns = source["commit_ack_ns"]
                    first_start = time.monotonic_ns()
                    initial_display = display(dashboard, client, position)
                    first_display_ns = time.monotonic_ns()
                    initial_reads = [{
                        "read": 1, "scheduled_offset_ns": 0,
                        "display_start_ns": first_start, "display_end_ns": first_display_ns,
                        "actual_start_offset_ns": first_start - initial_ack_ns,
                        "schedule_lateness_ns": 0,
                        "duration_ns": first_display_ns - first_start,
                        "display_sha256": hashlib.sha256(initial_display.encode()).hexdigest(),
                        "display": initial_display, "sales_rows": bag_rows(client.last_bag), "complete": True,
                        "display_deadline_ns": initial_ack_ns + FIRST_DISPLAY_DEADLINE_NS,
                        "display_deadline_met": first_display_ns - initial_ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                        "display_deadline_overrun_ns": max(0, first_display_ns - initial_ack_ns - FIRST_DISPLAY_DEADLINE_NS),
                    }]
                    print(json.dumps({"event": "read", "cut": source["cut"], **initial_reads[0]}), flush=True)
                    verify_direct_display(client, 0)
                    require(first_display_ns - initial_ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                            f"first direct PostgreSQL display exceeded two-second deadline; elapsed_ns={first_display_ns - initial_ack_ns}")
                    if demand == 8:
                        for index, offset in enumerate(READ_OFFSETS_NS, start=2):
                            target = initial_ack_ns + offset
                            wait_until(target)
                            read_start = time.monotonic_ns()
                            rendered = display(dashboard, client, position)
                            read_end = time.monotonic_ns()
                            sample = {
                                "read": index, "scheduled_offset_ns": offset,
                                "display_start_ns": read_start, "display_end_ns": read_end,
                                "actual_start_offset_ns": read_start - initial_ack_ns,
                                "schedule_lateness_ns": max(0, read_start - target),
                                "duration_ns": read_end - read_start,
                                "display_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
                                "display": rendered, "sales_rows": bag_rows(client.last_bag), "complete": True,
                            }
                            initial_reads.append(sample)
                            print(json.dumps({"event": "read", "cut": source["cut"], **sample}), flush=True)
                            verify_direct_display(client, 0)
                    wait_until(initial_ack_ns + READ_WINDOW_NS)
                    process_samples["after_seed"] = process_sample(process_run)
                    seed_oracle_start_ns = time.monotonic_ns()
                    seed_oracle = row_values(sql)
                    verify_hardcoded(seed_oracle, 0, cohort)
                    for sample in initial_reads:
                        assert_rows(sample["sales_rows"], seed_oracle[0], "direct seed display versus PostgreSQL oracle")
                    seed_oracle_complete_ns = time.monotonic_ns()
                    after_seed = pg_snapshot(sql, scratch)
                    tx = []
                    previous_offer_ns = None
                    for step, (_label, statement, _keys, expected) in enumerate(TRANSACTIONS, start=1):
                        target_offer = offer_target_ns(initial_ack_ns, step)
                        wait_until(target_offer)
                        offer_ns = time.monotonic_ns()
                        candidate = offer_timing_fields(step, initial_ack_ns, offer_ns, previous_offer_ns)
                        print(json.dumps({"event": "cadence_offer_attempt", **candidate,
                                          "within_lateness_bound": 0 <= candidate["offer_offset_ns"] <=
                                          approved_cadence_bounds()["max_lateness_ns"]}), flush=True)
                        timing = validate_offer_time(step, initial_ack_ns, offer_ns, CADENCE_BOUNDS, previous_offer_ns)
                        cut, xid, begin_ns, commit_ack_ns, cut_resolved_ns = \
                            source_commit_ack(sql, scratch, statement)
                        position = (step + 1, cut)
                        reads = read_window(demand, commit_ack_ns, dashboard, client, position)
                        require(reads[0]["actual_start_offset_ns"] + reads[0]["duration_ns"] <= FIRST_DISPLAY_DEADLINE_NS,
                                "first direct PostgreSQL display exceeded two-second deadline")
                        oracle_start_ns = time.monotonic_ns()
                        oracle_rows = row_values(sql)
                        verify_hardcoded(oracle_rows, step, cohort)
                        for sample in reads:
                            assert_rows(sample["sales_rows"], oracle_rows[0],
                                        f"direct cut {step} display versus PostgreSQL oracle")
                        oracle_complete_ns = time.monotonic_ns()
                        previous_offer_ns = offer_ns
                        process_samples[f"after_cut_{step}"] = process_sample(process_run)
                        tx.append({
                            "step": step, "cut": cut, "xid": xid,
                            **timing,
                            "source_transaction_begin_ns": begin_ns,
                            "source_offer_to_begin_seconds": (begin_ns - offer_ns) / 1e9,
                            "source_transaction_seconds": (commit_ack_ns - begin_ns) / 1e9,
                            "source_ack_to_cut_resolution_seconds": (cut_resolved_ns - commit_ack_ns) / 1e9,
                            "commit_ack_ns": commit_ack_ns,
                            "first_display_start_ns": reads[0]["display_start_ns"],
                            "first_display_end_ns": reads[0]["display_end_ns"],
                            "display_deadline_met": reads[0]["display_deadline_met"],
                            "oracle_start_ns": oracle_start_ns,
                            "oracle_complete_ns": oracle_complete_ns,
                            "commit_to_first_display_seconds": (reads[0]["actual_start_offset_ns"] + reads[0]["duration_ns"]) / 1e9,
                            "reads": reads, "correct_transactions": 1,
                            "logical_changes": (2, 1, 1, 1)[step - 1],
                        })
                    idle_before = pg_snapshot(sql, scratch)
                    process_samples["before_idle"] = process_sample(process_run)
                    idle_start = time.monotonic_ns()
                    time.sleep(IDLE_NS / 1_000_000_000)
                    idle_end = time.monotonic_ns()
                    idle_after = pg_snapshot(sql, scratch)
                    final = pg_snapshot(sql, scratch)
                    process_samples["idle_end"] = process_sample(process_run)
                    client_close_start = time.monotonic_ns()
                    client.close()
                    client_close_seconds = (time.monotonic_ns() - client_close_start) / 1e9
                    measurements = {
                        "arm": "A", "arm_id": arm_id, "cohort": cohort, "read_demand": demand,
                        "postgres_fixture_seed_setup_seconds": (setup_done - started) / 1e9,
                        "postgres_setup_snapshot_seconds": (launch_ns - setup_done) / 1e9,
                        "launch_to_first_correct_display_seconds": (first_display_ns - launch_ns) / 1e9,
                        "seed_commit_to_first_display_seconds": (first_display_ns - initial_ack_ns) / 1e9,
                        "seed": {"cut": source["cut"], "counts": source["counts"], "reads": initial_reads},
                        "seed_begin_ns": source["begin_ns"],
                        "seed_commit_ack_ns": source["commit_ack_ns"],
                        "seed_oracle_start_ns": seed_oracle_start_ns,
                        "seed_oracle_complete_ns": seed_oracle_complete_ns,
                        "seed_source_transaction_seconds": (source["commit_ack_ns"] - source["begin_ns"]) / 1e9,
                        "seed_ack_to_cut_resolution_seconds": source["cut_resolution_seconds"],
                        "transactions": tx,
                        "source_transactions_completed": len(tx),
                        "correct_transactions": len(tx),
                        "logical_changes": sum(item["logical_changes"] for item in tx),
                        "completed_reads": len(initial_reads) + sum(len(item["reads"]) for item in tx),
                        "untimed_oracle_query_sets": len(NAMES) * (1 + len(tx)),
                        "resource_sample_scope": "direct reads and independent post-display PostgreSQL oracle combined",
                        "worker_resource_measurements": {"cpu": "exact-PID cumulative ps time samples",
                                                         "rss": "exact-PID current RSS samples in KiB",
                                                         "precise_cpu_total_seconds": None,
                                                         "worker_rss_high_water_bytes": None},
                        "idle_seconds": (idle_end - idle_start) / 1e9,
                        "setup_postgres": snapshot_before,
                        "after_seed_postgres": after_seed,
                        "before_idle_postgres": idle_before,
                        "after_idle_postgres": idle_after,
                        "final_postgres": final,
                        "process_samples": process_samples,
                        "drain_seconds": 0.0,
                        "cleanup_seconds": client_close_seconds,
                        "silo": None,
                        "slot_count": checked_slot_count(sql),
                    }
                    postgres.result = measurements
                    temporary.result = measurements
                    print(json.dumps({"event": "arm_complete", **measurements}), flush=True)
                    return measurements
                finally:
                    client.close()


def snapshot_readiness(seed_cut, snapshot_cut, records):
    require(type(snapshot_cut) is int and snapshot_cut >= seed_cut > 0,
            "initial slot does not cover seed commit")
    response = records[-1] if records else readiness_response(None, None)
    response["expected_ready_cut"] = snapshot_cut
    if response["state"] == "unverified":
        response["state"] = "valid" if response["actual_ready_cut"] == snapshot_cut else "invalid"
    return response


def native_arm(arm_id, cohort, demand, binary, expected_cli_sha256):
    verify_cli_identity(binary, expected_cli_sha256)
    approved_cadence_bounds()
    fixture_start = time.monotonic_ns()
    timed_fixture = TimedContext(fixture(*replacement.source_pin(ROOT), binary=binary,
                                         binary_sha256=expected_cli_sha256,
                                         count=5, case="ms140", profile="ms148-extended",
                                         expected_daemon=DEFAULT_DAEMON), "native_fixture")
    with timed_fixture as (run, _base, _replacement):
        run.ms140_sql = Q4_SQL
        run.ms147 = True
        run.ms151_observability = True
        source = seed_and_history(run.sql, cohort, run.root)
        run.bucket.trace_mutations = True
        store_start = run.bucket.stats()
        postgres_start = pg_snapshot(run.sql, run.root, include_plans=True)
        app_dir = Path(tempfile.mkdtemp(dir="/private/tmp", prefix="ms151-app-"))
        sub = None
        primary_error = None
        try:
            app_dir.chmod(0o700)
            sub_dir = app_dir / "slot-0"
            sub_dir.mkdir(mode=0o700)
            sub = Subscription(0, run.ms140_credentials[0], str(sub_dir), replacement)
            dashboard = Dashboard()
            launch_ns = time.monotonic_ns()
            with run.process("init") as (ask, _child):
                run.ms151_response_records = []
                run.ms151_response_observer = lambda wire: run.ms151_response_records.append(
                    readiness_response(None, wire))
                try:
                    ready = ask()
                except BaseException as error:
                    response = run.ms151_response_records[-1] if run.ms151_response_records else None
                    response_events = readiness_failure_events(None, response, _child, error)
                    for event in response_events:
                        print(json.dumps(event), flush=True)
                    raise RuntimeError(f"MS-151 readiness failed; state={response_events[0]['state']}") from None
                finally:
                    run.ms151_response_observer = None
                # The slot is established after the seed transaction. No writes
                # intervene. Keep the earlier COMMIT ACK as the display origin.
                snapshot_cut = run.slot_status()["confirmed"]
                readiness = snapshot_readiness(source["cut"], snapshot_cut, run.ms151_response_records)
                print(json.dumps({"event": "readiness_response", **readiness,
                                  **child_poll_state(_child)}), flush=True)
                if readiness["state"] != "valid":
                    raise RuntimeError(f"MS-151 readiness response invalid; state={readiness['state']}")
                process_samples = {"worker_ready": process_sample(run)}
                BASE.equal(ready, {"ready": snapshot_cut})
                initial_ack_ns = source["commit_ack_ns"]
                BASE.equal(ask("grant 0 1 1"), {"status": "granted", "revision": 1})
                sub.register(ask)
                unit_without_oracle(sub, ask, 1, snapshot_cut, 0, snapshot=True,
                                    deadline_ns=initial_ack_ns + FIRST_DISPLAY_DEADLINE_NS)
                BASE.equal(sub.client.position, (1, snapshot_cut))
                first_start = time.monotonic_ns()
                rendered = dashboard.commit(sub.client)
                first_display_ns = time.monotonic_ns()
                initial_reads = [{
                    "read": 1, "scheduled_offset_ns": 0,
                    "display_start_ns": first_start, "display_end_ns": first_display_ns,
                    "actual_start_offset_ns": first_start - source["commit_ack_ns"],
                    "schedule_lateness_ns": 0,
                    "duration_ns": first_display_ns - first_start,
                    "display_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
                    "display": rendered, "sales_rows": bag_rows(dashboard.bag), "complete": True,
                    "display_deadline_ns": initial_ack_ns + FIRST_DISPLAY_DEADLINE_NS,
                    "display_deadline_met": first_display_ns - initial_ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                    "display_deadline_overrun_ns": max(0, first_display_ns - initial_ack_ns - FIRST_DISPLAY_DEADLINE_NS),
                }]
                print(json.dumps({"event": "read", "cut": snapshot_cut, **initial_reads[0]}), flush=True)
                require(first_display_ns - initial_ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                        f"first native display exceeded two-second deadline; elapsed_ns={first_display_ns - initial_ack_ns}")
                sub.ack(ask)
                if demand == 8:
                    for index, offset in enumerate(READ_OFFSETS_NS, start=2):
                        target = initial_ack_ns + offset
                        wait_until(target)
                        read_start = time.monotonic_ns()
                        rendered = dashboard.commit(sub.client)
                        read_end = time.monotonic_ns()
                        sample = {
                            "read": index, "scheduled_offset_ns": offset,
                            "display_start_ns": read_start, "display_end_ns": read_end,
                            "actual_start_offset_ns": read_start - initial_ack_ns,
                            "schedule_lateness_ns": max(0, read_start - target),
                            "duration_ns": read_end - read_start,
                            "display_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
                            "display": rendered, "sales_rows": bag_rows(dashboard.bag), "complete": True,
                        }
                        initial_reads.append(sample)
                        print(json.dumps({"event": "read", "cut": snapshot_cut, **sample}), flush=True)
                wait_until(initial_ack_ns + READ_WINDOW_NS)
                seed_oracle_start_ns = time.monotonic_ns()
                seed_state = run.snapshot()
                BASE.equal(seed_state["cut"], snapshot_cut)
                q4_check(seed_state, replacement)
                verify_application_state(sub, seed_state, SEED, "seed")
                for sample in initial_reads:
                    assert_rows(sample["sales_rows"], seed_state["sales"]["rows"],
                                "native seed display versus PostgreSQL oracle")
                run.observe(ask, seed_state)
                verify_hardcoded([seed_state[name]["rows"] for name in NAMES], 0, cohort)
                seed_oracle_complete_ns = time.monotonic_ns()
                post_seed_stats = run.bucket.stats()
                postgres_after_seed = pg_snapshot(run.sql, run.root)
                process_samples["after_seed"] = process_sample(run)
                tx = []
                previous_offer_ns = None
                prior = seed_state
                for step, (_label, statement, keys, expected) in enumerate(TRANSACTIONS, start=1):
                    target_offer = offer_target_ns(initial_ack_ns, step)
                    wait_until(target_offer)
                    offer_ns = time.monotonic_ns()
                    candidate = offer_timing_fields(step, initial_ack_ns, offer_ns, previous_offer_ns)
                    print(json.dumps({"event": "cadence_offer_attempt", **candidate,
                                      "within_lateness_bound": 0 <= candidate["offer_offset_ns"] <=
                                      approved_cadence_bounds()["max_lateness_ns"]}), flush=True)
                    timing = validate_offer_time(step, initial_ack_ns, offer_ns, CADENCE_BOUNDS, previous_offer_ns)
                    cut, xid, begin_ns, commit_ack_ns, cut_resolved_ns = \
                        source_commit_ack(run.sql, run.root, statement)
                    unit_without_oracle(sub, ask, step + 1, cut, xid,
                                        deadline_ns=commit_ack_ns + FIRST_DISPLAY_DEADLINE_NS)
                    BASE.equal(sub.client.position, (step + 1, cut))
                    read_start = time.monotonic_ns()
                    rendered = dashboard.commit(sub.client)
                    first_end = time.monotonic_ns()
                    first_read = {
                        "read": 1, "scheduled_offset_ns": 0,
                        "display_start_ns": read_start, "display_end_ns": first_end,
                        "actual_start_offset_ns": read_start - commit_ack_ns,
                        "schedule_lateness_ns": max(0, read_start - commit_ack_ns),
                        "duration_ns": first_end - read_start,
                        "display_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
                        "display": rendered, "sales_rows": bag_rows(dashboard.bag), "complete": True,
                        "display_deadline_ns": commit_ack_ns + FIRST_DISPLAY_DEADLINE_NS,
                        "display_deadline_met": first_end - commit_ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                        "display_deadline_overrun_ns": max(0, first_end - commit_ack_ns - FIRST_DISPLAY_DEADLINE_NS),
                    }
                    print(json.dumps({"event": "read", "cut": cut, **first_read}), flush=True)
                    require(first_end - commit_ack_ns <= FIRST_DISPLAY_DEADLINE_NS,
                            f"first native display exceeded two-second deadline; elapsed_ns={first_end - commit_ack_ns}")
                    sub.ack(ask)
                    reads = [first_read]
                    if demand == 8:
                        for index, offset in enumerate(READ_OFFSETS_NS, start=2):
                            target = commit_ack_ns + offset
                            wait_until(target)
                            read_start = time.monotonic_ns()
                            rendered = dashboard.commit(sub.client)
                            read_end = time.monotonic_ns()
                            sample = {
                                "read": index, "scheduled_offset_ns": offset,
                                "display_start_ns": read_start, "display_end_ns": read_end,
                                "actual_start_offset_ns": read_start - commit_ack_ns,
                                "schedule_lateness_ns": max(0, read_start - target),
                                "duration_ns": read_end - read_start,
                                "display_sha256": hashlib.sha256(rendered.encode()).hexdigest(),
                                "display": rendered, "sales_rows": bag_rows(dashboard.bag), "complete": True,
                            }
                            reads.append(sample)
                            print(json.dumps({"event": "read", "cut": cut, **sample}), flush=True)
                    wait_until(commit_ack_ns + READ_WINDOW_NS)
                    oracle_start_ns = time.monotonic_ns()
                    state = run.capture(cut, prior["source"], prior["sequence"] + 1,
                                        prior["lineage"]["gap"], prior, xid, keys)
                    q4_check(state, replacement)
                    verify_application_state(sub, state, expected, f"step {step}")
                    for sample in reads:
                        assert_rows(sample["sales_rows"], state["sales"]["rows"],
                                    f"native cut {step} display versus PostgreSQL oracle")
                    run.observe(ask, state)
                    verify_hardcoded([state[name]["rows"] for name in NAMES], step, cohort)
                    oracle_complete_ns = time.monotonic_ns()
                    previous_offer_ns = offer_ns
                    process_samples[f"after_cut_{step}"] = process_sample(run)
                    tx.append({
                        "step": step, "cut": cut, "xid": xid,
                        **timing,
                        "source_transaction_begin_ns": begin_ns,
                        "source_offer_to_begin_seconds": (begin_ns - offer_ns) / 1e9,
                        "source_transaction_seconds": (commit_ack_ns - begin_ns) / 1e9,
                        "source_ack_to_cut_resolution_seconds": (cut_resolved_ns - commit_ack_ns) / 1e9,
                        "commit_ack_ns": commit_ack_ns,
                        "first_display_start_ns": first_read["display_start_ns"],
                        "first_display_end_ns": first_read["display_end_ns"],
                        "display_deadline_met": first_read["display_deadline_met"],
                        "oracle_start_ns": oracle_start_ns,
                        "oracle_complete_ns": oracle_complete_ns,
                        "commit_to_first_display_seconds": (first_end - commit_ack_ns) / 1e9,
                        "reads": reads, "correct_transactions": 1,
                        "logical_changes": (2, 1, 1, 1)[step - 1],
                        "native_results_verified": list(NAMES),
                    })
                    prior = state
                before_idle = run.bucket.stats()
                postgres_before_idle = pg_snapshot(run.sql, run.root)
                process_samples["before_idle"] = process_sample(run)
                idle_start = time.monotonic_ns()
                time.sleep(IDLE_NS / 1_000_000_000)
                idle_end = time.monotonic_ns()
                after_idle = run.bucket.stats()
                process_samples["idle_end"] = process_sample(run)
                postgres_after_idle = pg_snapshot(run.sql, run.root)
                require(run.bucket.active() == 0 and after_idle["transport_failure_total"] == 0,
                        "idle fixture had in-flight or failed Silo requests")
                pre_drain = run.bucket.stats()
                final_cut = prior["cut"]
                process_exit_start = time.monotonic_ns()
            drain_end = time.monotonic_ns()
            run.drop(final_cut)
            run.check_budget()
            final_stats = run.bucket.stats()
            process_samples["after_drain"] = process_sample(run)
            measurements = {
                "arm": "B", "arm_id": arm_id, "cohort": cohort, "read_demand": demand,
                "postgres_silo_native_prelaunch_setup_seconds": (launch_ns - fixture_start) / 1e9,
                "launch_to_first_correct_display_seconds": (first_display_ns - launch_ns) / 1e9,
                "seed_commit_to_first_display_seconds": (first_display_ns - initial_ack_ns) / 1e9,
                "seed": {"cut": snapshot_cut, "commit_cut": source["cut"], "counts": source["counts"], "reads": initial_reads},
                "seed_begin_ns": source["begin_ns"],
                "seed_commit_ack_ns": source["commit_ack_ns"],
                "seed_oracle_start_ns": seed_oracle_start_ns,
                "seed_oracle_complete_ns": seed_oracle_complete_ns,
                "seed_source_transaction_seconds": (source["commit_ack_ns"] - source["begin_ns"]) / 1e9,
                "seed_ack_to_cut_resolution_seconds": source["cut_resolution_seconds"],
                "transactions": tx,
                "source_transactions_completed": len(tx),
                "correct_transactions": len(tx),
                "logical_changes": sum(item["logical_changes"] for item in tx),
                "completed_reads": len(initial_reads) + sum(len(item["reads"]) for item in tx),
                "untimed_application_verification_reads": 2 * (1 + len(tx)),
                "resource_sample_scope": "fixture application and independent post-display verification combined",
                "worker_resource_measurements": {"cpu": "exact-PID cumulative ps time samples",
                                                 "rss": "exact-PID current RSS samples in KiB",
                                                 "precise_cpu_total_seconds": None,
                                                 "worker_rss_high_water_bytes": None},
                "idle_seconds": (idle_end - idle_start) / 1e9,
                "idle_bucket_delta": delta(before_idle["operations"], after_idle["operations"]),
                "postgres_start": postgres_start,
                "postgres_after_seed": postgres_after_seed,
                "postgres_before_idle": postgres_before_idle,
                "postgres_after_idle": postgres_after_idle,
                "postgres_final": pg_snapshot(run.sql, run.root),
                "process_samples": process_samples,
                "drain_seconds": (drain_end - process_exit_start) / 1e9,
                "cleanup_seconds": 0.0,
                "silo": {
                    "start": store_start,
                    "after_seed": post_seed_stats,
                    "before_drain": pre_drain,
                    "after_drain_and_slot_drop": final_stats,
                    "wire_totals": wire_totals(final_stats),
                    "peak_objects": final_stats["peak_count"],
                    "peak_object_bytes": final_stats["peak_bytes"],
                    "live_objects": final_stats["live_count"],
                    "live_object_bytes": final_stats["live_bytes"],
                },
                "slot_count": checked_slot_count(run.sql),
            }
            timed_fixture.result = measurements
            print(json.dumps({"event": "arm_complete", **measurements}), flush=True)
            return measurements
        except BaseException as error:
            primary_error = error
            raise
        finally:
            app_cleanup_start = time.monotonic_ns()
            app_cleanup_error = None
            try:
                close_app_resources(sub, app_dir)
            except BaseException as error:
                app_cleanup_error = error
                if primary_error is None:
                    raise
            finally:
                app_cleanup_end = time.monotonic_ns()
                app_cleanup_ns = app_cleanup_end - app_cleanup_start
                if "measurements" in locals():
                    measurements["cleanup_seconds"] += app_cleanup_ns / 1e9
                print(json.dumps({"event": "application_cleanup", "started_ns": app_cleanup_start,
                                  "completed_ns": app_cleanup_end, "duration_ns": app_cleanup_ns,
                                  "triggering_failure_type": type(primary_error).__name__ if primary_error else None,
                                  "cleanup_failure_type": type(app_cleanup_error).__name__ if app_cleanup_error else None}),
                      flush=True)


def fairness_control(control_id, binary):
    """Historical control, excluded from the reduced comparison."""
    started = time.monotonic_ns()
    with lock_fixture(), local_endpoint(expected_daemon=DEFAULT_DAEMON):
        if ids("container") or ids("network"):
            raise RuntimeError("another owned PostgreSQL/Silo fixture is active")
        with tempfile.TemporaryDirectory(dir="/private/tmp", prefix="ms151-fairness-") as scratch:
            with BASE.postgres(Path(scratch), bounded=True, timestamps=True) as (sql, _restart):
                source = seed_and_history(sql, "large", scratch)
                cut_rows = []
                query_measurements = []
                query_started = time.monotonic_ns()
                actual = verify_hardcoded(row_values(sql), 0, "large")
                query_measurements.append({"cut": source["cut"], "query_sets": len(NAMES),
                                           "duration_seconds": (time.monotonic_ns() - query_started) / 1e9})
                cut_rows.append({"cut": source["cut"], "rows": actual})
                for index, (_label, statement, _keys, _expected) in enumerate(TRANSACTIONS, start=1):
                    cut, _xid = source_commit(sql, statement)
                    query_started = time.monotonic_ns()
                    actual = verify_hardcoded(row_values(sql), index, "large")
                    query_measurements.append({"cut": cut, "query_sets": len(NAMES),
                                               "duration_seconds": (time.monotonic_ns() - query_started) / 1e9})
                    cut_rows.append({"cut": cut, "rows": actual})
                report = {"id": control_id, "setup_seconds": (time.monotonic_ns() - started) / 1e9,
                          "cohort": "large", "read_demand": 8, "query_sets": 5,
                          "query_sets_per_cut": [len(NAMES)] * 5, "cuts": cut_rows,
                          "all_five_query_measurements": query_measurements,
                          "source_transactions": 4, "logical_changes": 5,
                          "final_pg": pg_snapshot(sql, scratch),
                          "slot_count": checked_slot_count(sql)}
                print(json.dumps({"event": "fairness_complete", **report}), flush=True)
                return report


def require_frozen_storage_pin(root):
    # The lockfile is a necessary check, not proof of the binary's build provenance.
    expected = {"slatedb", "slatedb-common", "slatedb-mirror", "slatedb-txn-obj"}
    with (root / "Cargo.lock").open("rb") as lock:
        packages = [p for p in tomllib.load(lock)["package"] if p["name"] in expected]
    if (len(packages) != len(expected)
            or {p["name"] for p in packages} != expected
            or any(p["version"] != "0.18.1"
                   or p.get("source") != "registry+https://github.com/rust-lang/crates.io-index"
                   for p in packages)):
        raise ValueError("MS-151 requires the reviewed SlateDB 0.18.1 checkout and build")


def campaign_manifest(binary, negative_controls, output, pilot_only, expected_cli_sha256=None):
    require_frozen_storage_pin(ROOT)
    revision, tree = replacement.source_pin(ROOT)
    require(re.fullmatch(r"[0-9a-f]{40}", revision) is not None, "invalid source revision")
    require(re.fullmatch(r"[0-9a-f]{64}", tree) is not None, "invalid source tree digest")
    status = subprocess.run(["git", "status", "--porcelain", "--untracked-files=all"], cwd=ROOT,
                            check=True, capture_output=True, text=True, timeout=10).stdout
    require(not status, "source checkout must be clean")
    binary = binary.resolve(strict=True)
    require(binary == ROOT / "target" / "debug" / "rockstream", "CLI must be the reviewed debug build")
    require(binary.is_file() and os.access(binary, os.X_OK), "CLI binary unavailable")
    binary_sha256 = hashlib.sha256(binary.read_bytes()).hexdigest()
    require(re.fullmatch(r"[0-9a-f]{64}", expected_cli_sha256 or "") is not None,
            "both phases require the reviewed CLI SHA-256")
    require(binary_sha256 == expected_cli_sha256, "CLI binary differs from the reviewed build record")
    import native_ms151_diagnostic as diagnostic
    postgres = diagnostic.postgres_identities()
    supervisor_path, supervisor_start = diagnostic.process_identity(os.getpid())
    with local_endpoint(expected_daemon=DEFAULT_DAEMON):
        daemon = docker("info", "--format", "{{.ID}} {{.OperatingSystem}} {{.ServerVersion}}")
    require(daemon == DEFAULT_DAEMON, "Docker daemon identity changed")
    rustup = subprocess.run(["rustup", "--version"], cwd=ROOT, check=True,
                            capture_output=True, text=True, timeout=10).stdout.strip()
    rustc = subprocess.run(["rustup", "run", "1.100.1", "rustc", "--version", "--verbose"], cwd=ROOT, check=True,
                           capture_output=True, text=True, timeout=10).stdout.strip()
    cargo = subprocess.run(["rustup", "run", "1.100.1", "cargo", "--version", "--verbose"], cwd=ROOT, check=True,
                           capture_output=True, text=True, timeout=10).stdout.strip()
    require("release: 1.100.1" in rustc, "pinned Rust 1.100.1 toolchain required")
    require(re.search(r"^cargo 1\.100\.1(?:\s|$)", cargo, re.MULTILINE) is not None,
            "pinned Cargo 1.100.1 required")
    output_info = output.stat()
    require(output_info.st_uid == os.getuid() and output_info.st_mode & 0o777 == 0o700,
            "output directory must be private and owned by this user")
    require(re.fullmatch(r".*@sha256:[0-9a-f]{64}", replacement.SILO_IMAGE) is not None,
            "Silo image must be pinned by digest")
    clock = time.get_clock_info("monotonic")
    return {
        "protocol": "ms151-small-one-read-2027-01-01",
        "prospective_cadence": cadence_protocol_record(approved_cadence_bounds()),
        "historical_cadence": {"version": "ms151-historical-exact-zero-v1",
                               "offer_offset_ns": 0,
                               "applies_to": "historical experiment disposition only"},
        "execution_scope": "one gated small A/B pilot pair only" if pilot_only else "three confirmation pairs only",
        "source_revision": revision,
        "source_tree_sha256": tree,
        "cli": {"path": str(binary), "sha256": binary_sha256,
                "reviewed_sha256": expected_cli_sha256,
                "build_provenance": {"command": "rustup run 1.100.1 cargo build --package rock-cli --locked --offline --features test-publication-gate",
                                     "toolchain_file_sha256": hashlib.sha256((ROOT / "rust-toolchain.toml").read_bytes()).hexdigest(),
                                     "cargo_lock_sha256": hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest(),
                                     "rustup": rustup, "rustc": rustc, "cargo": cargo,
                                     "note": "reviewed build record is required; the binary digest alone does not attest its build inputs"}},
        "host": {"system": platform.platform(), "machine": platform.machine(),
                 "python": sys.version, "locale": os.environ.get("LC_ALL") or os.environ.get("LANG"),
                 "timezone": list(time.tzname),
                 "clock": {"name": "monotonic", "implementation": clock.implementation,
                           "resolution_seconds": clock.resolution, "monotonic": clock.monotonic,
                           "adjustable": clock.adjustable},
                 "cpu_count": os.cpu_count(), "load_average": list(os.getloadavg()),
                 "private_tmp_free_bytes": shutil.disk_usage("/private/tmp").free},
        "supervisor_process_identity": {"path": str(supervisor_path), "start_time": list(supervisor_start)},
        "postgres": {"executables": postgres, "server_version_num_expected": "180007",
                     "settings_sha256": PG_SETTINGS,
                     "server_identity_settings_indexes_and_query_plans": "captured in each arm's setup fixture snapshot"},
        "slatedb_version": "0.18.1",
        "silo_image": replacement.SILO_IMAGE,
        "docker_daemon": {"identity": daemon, "verified": True},
        "fixture_custody": {"owner_uid": output_info.st_uid, "output_directory": str(output),
                            "output_mode": oct(output_info.st_mode & 0o777),
                            "fixture_lock": "/private/tmp/ms110-single-runner.lock",
                            "docker_label": "rockstream.ms110.fixture",
                            "owned_resource_ids": "recorded by each arm; cleanup and drain gates remain mandatory"},
        "host_resource_limits": {name: list(resource.getrlimit(getattr(resource, name)))
                                 for name in ("RLIMIT_FSIZE", "RLIMIT_NOFILE", "RLIMIT_CPU", "RLIMIT_AS")},
        "process_attribution": "per-arm PostgreSQL process tree, exact-PID worker samples and owned Silo cgroup counters; RUSAGE_CHILDREN is cumulative supervisor-wide and not arm-specific",
        "cache": {"procedure": "fresh isolated fixture; no cache flush", "os_cache_state": "unknown",
                  "postgres_cache_state": "unknown unless directly observed"},
        "source_cohorts": {"small_images": 2},
        "read_demands": [1],
        "confirmation_order": confirmation_order(),
        "primary_pairs": 3,
        "measured_arms_including_pilot": 8,
        "pilot": {"cohort": "small", "read_demand": 1, "matched_pairs": 1},
        "fairness_control": {"runs": 0},
        "transactions": [statement for _label, statement, _keys, _expected in TRANSACTIONS],
        "query_definitions": list(RESULTS),
        "query_plans": "retained in each PostgreSQL fixture snapshot; pilot gate requires matching A/B setup plans and expected index identities",
        "commit_clock": "host monotonic time when psql receives its post-COMMIT marker; post-ACK cut lookup delay is recorded separately",
        "schedule": {"reads_at_ack_seconds": [0],
                     "one_read_window_seconds": 3, "transaction_offer_spacing_seconds": 4,
                     "transaction_offer_targets": "immutable absolute grid from seed commit ACK",
                     "first_display_deadline_seconds": 2, "final_idle_seconds": 5},
        "limits": {"source_images": MAX_SOURCE_IMAGES, "orders": MAX_ORDERS,
                   "canonical_bytes": MAX_CANONICAL_BYTES, "native_fixture_seconds": 300,
                   "postgres_file_bytes": 64 << 20, "postgres_tree_bytes": 512 << 20},
        "positive_and_negative_controls": negative_controls,
        "cost_rates": "symbolic only; no provider price or commercial claim",
        "attempt_policy": "append-only attempt files; no retry or selective replacement",
        "counterbalance_seed": PAIR_ORDER_SEED,
    }


def paired_order(cohort, demand, repetition, cell_index):
    bit = sum(PAIR_ORDER_SEED.encode("ascii")) + sum(cohort.encode("ascii")) + demand + cell_index + repetition - 1
    first = "A" if bit % 2 == 0 else "B"
    return (first, "B" if first == "A" else "A")


def confirmation_order():
    return [list(paired_order("small", 1, i, 0)) for i in (1, 2, 3)]


def run_attempt(output, attempt_id, function, *args):
    path = output / f"{attempt_id}.jsonl"
    if path.exists():
        raise FileExistsError(path)
    with path.open("x", encoding="utf-8") as log, redirect_stdout(log):
        started = time.monotonic_ns()
        print(json.dumps({"event": "attempt_start", "id": attempt_id, "started_ns": started}), flush=True)
        try:
            result = function(*args)
            print(json.dumps({"event": "attempt_measurement_summary", "id": attempt_id,
                              "cleanup_seconds": result.get("cleanup_seconds"),
                              "drain_seconds": result.get("drain_seconds"),
                              "source_transactions_completed": result.get("source_transactions_completed"),
                              "completed_reads": result.get("completed_reads")}), flush=True)
            completed = time.monotonic_ns()
            print(json.dumps({"event": "attempt_end", "id": attempt_id, "status": "complete",
                              "completed_ns": completed, "duration_ns": completed - started}), flush=True)
            return {"id": attempt_id, "status": "complete", "result": result, "raw_file": path.name}
        except BaseException as error:
            completed = time.monotonic_ns()
            print(json.dumps({"event": "attempt_end", "id": attempt_id, "status": "incomplete",
                              "error_type": type(error).__name__, "error": str(error)[:512],
                              "completed_ns": completed, "duration_ns": completed - started}), flush=True)
            return {"id": attempt_id, "status": "incomplete", "error_type": type(error).__name__,
                    "error": str(error)[:512], "raw_file": path.name}


def verify_original_grid(arms):
    require(len(arms) == 2, "fixed-cadence comparison requires both arms")
    by_arm = {result["arm"]: result for result in arms}
    require(set(by_arm) == {"A", "B"}, "fixed-cadence comparison is missing an arm")
    for arm, result in by_arm.items():
        transactions = result.get("transactions")
        require(isinstance(transactions, list) and len(transactions) == 4
                and all(isinstance(item, dict) for item in transactions)
                and [item.get("step") for item in transactions] == [1, 2, 3, 4],
                f"comparison {arm} transaction offer schedule is incomplete")
        for transaction in transactions:
            offset_ns = transaction.get("offer_original_grid_offset_ns")
            require(type(offset_ns) is int,
                    f"comparison {arm} step {transaction['step']} original-grid offset is missing")
            require(offset_ns == 0,
                    f"comparison {arm} step {transaction['step']} missed the original four-second grid; "
                    f"offset_ns={offset_ns}; fixed-cadence comparison is inconclusive")
    return {"passed": True}


def verify_arm(result):
    arm = result["arm"]
    expected_indexes = {("public", "customers", "customers_pkey"),
                        ("public", "orders", "orders_pkey")}
    seed_reads = result.get("seed", {}).get("reads")
    require(isinstance(seed_reads, list) and seed_reads and seed_reads[0].get("display_deadline_met") is True,
            f"pilot {arm} missed the seed display deadline")
    require(result["correct_transactions"] == 4 and result["completed_reads"] == 5,
            f"pilot {arm} did not complete the exact one-read history")
    require(result["logical_changes"] == 5 and result["slot_count"] == 0,
            f"pilot {arm} left incorrect changes or an active logical slot")
    require(result["cleanup_seconds"] > 0, f"pilot {arm} cleanup was not measured")
    require(result["process_samples"], f"pilot {arm} has no process attribution samples")
    if arm == "B":
        require("after_drain" in result["process_samples"],
                "pilot B post-drain attribution sample is missing")
    worker_pids = set()
    for sample_name, sample in result["process_samples"].items():
        require(isinstance(sample.get("postgres_processes"), list)
                and sample["postgres_processes"],
                f"pilot {arm} PostgreSQL process attribution is missing")
        worker = sample.get("worker")
        if arm == "B" and sample_name == "after_drain":
            require(worker is None, "pilot B worker remained attributed after normal drain")
            continue
        require(isinstance(worker, dict) and type(worker.get("pid")) is int and worker["pid"] > 0
                and isinstance(worker.get("cpu_time"), str)
                and type(worker.get("rss_kib")) is int and worker["rss_kib"] >= 0,
                f"pilot {arm} worker process attribution is missing or invalid")
        worker_pids.add(worker["pid"])
    require(len(worker_pids) == 1, f"pilot {arm} worker process identity changed during measurement")
    snapshot_key = "setup_postgres" if arm == "A" else "postgres_start"
    snapshot = result.get(snapshot_key)
    require(isinstance(snapshot, dict), f"pilot {arm} PostgreSQL setup snapshot is missing")
    indexes = snapshot.get("indexes")
    require(isinstance(indexes, list)
            and all(isinstance(index, dict) for index in indexes),
            f"pilot {arm} PostgreSQL setup indexes are missing")
    index_ids = {(index.get("schema"), index.get("table"), index.get("name")) for index in indexes}
    require(index_ids == expected_indexes,
            f"pilot {arm} PostgreSQL setup index identities differ from the frozen fixture")
    plans = snapshot.get("plans")
    require(isinstance(plans, list) and len(plans) == len(RESULTS)
            and all(isinstance(plan, list) and plan and all(isinstance(line, str) for line in plan)
                    for plan in plans),
            f"pilot {arm} PostgreSQL setup query plans are missing")
    if arm == "B":
        require(result["silo"]["wire_totals"] is not None
                and result["silo"]["wire_totals"]["requests"] > 0
                and result["silo"]["wire_totals"]["request_bytes"] > 0
                and result["silo"]["wire_totals"]["response_bytes"] > 0,
                "pilot B Silo request and byte attribution is incomplete")
        require(result["silo"]["after_drain_and_slot_drop"]["transport_failure_total"] == 0,
                "pilot B has a failed Silo request")
        require(all(sample.get("silo_cgroup") for sample in result["process_samples"].values()),
                "pilot B Silo cgroup attribution is incomplete")
    return snapshot


def verify_pilot(pilot, bounds=None):
    require(len(pilot) == 2 and all(item["status"] == "complete" for item in pilot),
            "pilot pair is incomplete")
    arms = {item["result"]["arm"]: item["result"] for item in pilot}
    require(set(arms) == {"A", "B"}, "pilot pair is missing an arm")
    cadence_gate = verify_cadence(list(arms.values()), approved_cadence_bounds() if bounds is None else bounds)
    setup_snapshots = {arm: verify_arm(result) for arm, result in arms.items()}
    require(setup_snapshots["A"]["indexes"] == setup_snapshots["B"]["indexes"],
            "pilot PostgreSQL index definitions differ between arms")
    require(setup_snapshots["A"]["plans"] == setup_snapshots["B"]["plans"],
            "pilot PostgreSQL query plans differ between arms")
    return {"passed": True, "cadence": cadence_gate, "arms": ["A", "B"], "correct_transactions_per_arm": 4,
            "display_reads_per_arm": 5, "postgres_process_samples": "present",
            "worker_process_identity": "present and stable during active samples; absent after B drain",
            "postgres_setup_indexes_and_plans": "frozen identities verified; A/B definitions and plans match",
            "silo_cgroup_and_wire_samples": "present", "cleanup": "completed"}


def stable_manifest(manifest):
    # Compare the full JSON representation except per-invocation observations.
    stable = json.loads(json.dumps(manifest))
    stable.pop("execution_scope")
    stable["supervisor_process_identity"].pop("start_time")
    stable["host"].pop("load_average")
    stable["host"].pop("private_tmp_free_bytes")
    return stable


def read_evidence(path, limit):
    require(not path.is_symlink() and path.is_file(), "missing or indirect pilot evidence")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    require(0 < len(data) <= limit, "empty or oversized pilot evidence")
    return data


def check_pilot_record(root, expected_digest, manifest, bounds):
    data = read_evidence(root / "campaign.json", 16 << 20)
    require(hashlib.sha256(data).hexdigest() == expected_digest, "pilot campaign digest mismatch")
    previous = json.loads(data)
    require(previous["status"] == "pilot_only_passed" and previous["pairs"] == []
            and previous["fairness_controls"] == [], "expected a successful standalone pilot")
    old = previous["manifest"]
    require(old == json.loads(read_evidence(root / "manifest.json", 1 << 20))
            and old["execution_scope"] == "one gated small A/B pilot pair only"
            and old["fixture_custody"]["output_directory"] == str(root)
            and stable_manifest(old) == stable_manifest(manifest),
            "pilot manifest or execution identity changed")
    pilot = previous["pilot"]
    require(previous["pilot_gate"] == verify_pilot(pilot, bounds), "pilot gate changed")
    for arm, item in zip(("A", "B"), pilot):
        name = f"pilot-small-1-{arm}"
        require(item["id"] == name and item["raw_file"] == name + ".jsonl",
                "pilot attempt identity changed")
        verify_attempt_identity(item, name, arm)
        require(item["log_sha256"] == log_digest(root / item["raw_file"]), "pilot log changed")


def log_digest(path):
    require(not path.is_symlink() and path.is_file() and 0 < path.stat().st_size <= 64 << 20,
            "missing, indirect or oversized attempt log")
    digest = hashlib.sha256()
    with path.open("rb") as log:
        for _ in range(64):
            chunk = log.read(1 << 20)
            if not chunk:
                break
            digest.update(chunk)
        require(not log.read(1), "attempt log exceeds size limit")
    return digest.hexdigest()


def verify_attempt_identity(item, name, arm):
    result = item["result"]
    require(result["arm_id"] == name and result["arm"] == arm
            and result["cohort"] == "small" and result["read_demand"] == 1,
            "attempt differs from frozen workload")


def measure_pair(output, prefix, order, attempts, binary, manifest, bounds):
    for arm in order:
        name = f"{prefix}-{arm}"
        current = campaign_manifest(binary, self_check(), output if prefix == "pilot-small-1" else output.parent,
                                    prefix == "pilot-small-1", manifest["cli"]["sha256"])
        require(stable_manifest(current) == stable_manifest(manifest), "execution identity changed before arm")
        fn = direct_arm if arm == "A" else native_arm
        item = run_attempt(output, name, fn, name, "small", 1, binary, manifest["cli"]["sha256"])
        attempts.append(item)
        if item["status"] != "complete":
            raise RuntimeError(f"{name} incomplete")
        verify_attempt_identity(item, name, arm)
        verify_arm(item["result"])
        item["log_sha256"] = log_digest(output / item["raw_file"])
    gate = verify_pilot(attempts, bounds)
    require(gate["passed"] is True, "pair failed verification")
    return gate


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--output", type=Path, required=True,
                        help="new private pilot directory, then the same directory for confirmation")
    phase = parser.add_mutually_exclusive_group(required=True)
    phase.add_argument("--pilot-only", action="store_true", help="run the single small A/B pilot")
    phase.add_argument("--confirm-pilot-sha256", metavar="DIGEST",
                       help="reviewed pilot campaign.json SHA-256; run only the three confirmation pairs")
    parser.add_argument("--expected-cli-sha256", help="reviewed CLI SHA-256 from the pinned build record")
    args = parser.parse_args(argv)
    output = args.output.resolve()
    if output == ROOT or ROOT in output.parents:
        raise ValueError("live output must be outside the checkout so source pins stay frozen")
    root = output
    if not args.pilot_only:
        info = root.stat()
        require(root.is_dir() and info.st_uid == os.getuid() and info.st_mode & 0o777 == 0o700,
                "pilot directory must be private and owned by this user")
        output = root / "confirmation"
    # Exclusive creation consumes this phase even if preflight or a later arm fails.
    output.mkdir(mode=0o700, parents=args.pilot_only, exist_ok=False)
    signal.signal(signal.SIGALRM, BASE.timeout)
    results = {"manifest": None, "pilot": None, "pairs": [], "fairness_controls": [], "status": "incomplete",
               "prospective_cadence": cadence_protocol_record()}
    try:
        cadence_bounds = approved_cadence_bounds()
        negative_controls = self_check()
        binary = args.binary.resolve(strict=True)
        manifest = campaign_manifest(binary, negative_controls, root, args.pilot_only,
                                     args.expected_cli_sha256)
        results["manifest"] = manifest
        if not args.pilot_only:
            results["pilot_campaign_sha256"] = args.confirm_pilot_sha256
            check_pilot_record(root, args.confirm_pilot_sha256, manifest, cadence_bounds)
        (output / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except BaseException as error:
        results.update(status="preflight_failed", preflight_error={"type": type(error).__name__,
                                                                   "error": str(error)[:512]})
        (output / "campaign.json").write_text(json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps({"event": "campaign_end", "status": results["status"], "output": str(output)}, sort_keys=True))
        return 1
    print(json.dumps({"event": "manifest", "path": str(output / "manifest.json"), **manifest}, sort_keys=True))
    orders = [["A", "B"]] if args.pilot_only else confirmation_order()
    for index, order in enumerate(orders, 1):
        attempts = []
        if args.pilot_only:
            prefix = "pilot-small-1"
            results["pilot"] = attempts
            record = results
        else:
            prefix = f"small-1read-rep{index}"
            record = {"pair_id": prefix, "cohort": "small", "read_demand": 1,
                      "order": order, "arms": attempts}
            results["pairs"].append(record)
        gate = "pilot_gate" if args.pilot_only else "pair_gate"
        try:
            record[gate] = measure_pair(output, prefix, order, attempts, binary, manifest, cadence_bounds)
        except Exception as error:
            record[gate] = {"passed": False, "error_type": type(error).__name__, "error": str(error)[:512]}
            incomplete = any(item["status"] != "complete" for item in attempts)
            if args.pilot_only:
                results["status"] = "pilot_failed" if incomplete else "pilot_measurement_failed"
            else:
                results["status"] = "primary_incomplete" if incomplete else "primary_inconclusive"
            break
    else:
        results["status"] = "pilot_only_passed" if args.pilot_only else "complete"
    (output / "campaign.json").write_text(json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"event": "campaign_end", "status": results["status"],
                      "pairs": len(results["pairs"]), "fairness_controls": len(results["fairness_controls"]),
                      "output": str(output)}, sort_keys=True))
    return 0 if results["status"] in ("complete", "pilot_only_passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
