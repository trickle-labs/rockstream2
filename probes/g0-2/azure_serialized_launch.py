"""Launch one approved Azure diagnostic and retain its private output."""

import argparse
import datetime as dt
import hashlib
import io
import json
import os
import re
import stat
import sys
import time
from types import SimpleNamespace

from azure_cutoff_witness import private_bytes
from azure_empty_group_watchdog import Refused
from azure_metadata_admission import (
    COLD_IDLE_SECONDS, COLD_PREPARE_MIN_BYTES, SYNTHETIC_CRASH_POINT, SYNTHETIC_CRASH_REPLAY_GETS,
    cold_plan_options, crash_copy_key, crash_options,
    crash_version, issue_grant, layout_copy_options, pin_cold_copy, pin_empty_journal, pin_layout_copy, prepare,
    seal_cold_readers, seal_crash_recovery, seal_synthetic_readers, synthetic_plan_options,
)
from azure_preflight import Inconclusive, read_json, require
from journal_supervisor import COLD_COMMANDS, CRASH_COMMANDS, SYNTHETIC_COMMANDS, supervise
from silo_smoke import ordered_fields, unsigned_counter, validate_freshness_output, validate_serialized
from watchdog_schedule import pinned_directory

MAX_INPUT = 65536
MAX_BINARY = 256 * 1024 * 1024
EVIDENCE_BYTES_PER_STREAM = 128 * 1024
HTTP_CLASSES = ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other")
MUTATION_CLASSES = ("put", "delete", "copy", "block", "blocklist")
LAYOUT_SCOPES = ("pure-history", "hybrid", "copy-control", "unattributed")
FIELDS = {
    "registration_directory", "run_id", "plan", "trial_directory", "trial_run_id", "trial_plan",
    "currency", "timeout", "allocation_directory", "worker_id", "anchor", "budget", "journal_directory",
    "evidence_directory", "sas_file", "binary", "binary_sha256",
}


def binary_identity(path, expected_digest):
    require(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path
            and isinstance(expected_digest, str) and re.fullmatch(r"[0-9a-f]{64}", expected_digest),
            "invalid pinned probe identity")
    parent, name = os.path.split(path)
    directory = pinned_directory(parent)
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        with os.fdopen(os.open(name, flags, dir_fd=directory), "rb") as source:
            before = os.fstat(source.fileno())
            require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid() and before.st_nlink == 1
                    and before.st_mode & 0o177 == 0o100 and 0 < before.st_size <= MAX_BINARY,
                    "probe must be a private executable")
            digest = hashlib.sha256()
            unread = before.st_size
            while unread:
                block = source.read(min(unread, 1024 * 1024))
                require(bool(block), "probe changed while reading")
                digest.update(block)
                unread -= len(block)
            after = os.stat(name, dir_fd=directory, follow_symlinks=False)
            def identity(info):
                return info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns, info.st_mode
            require(not source.read(1) and identity(before) == identity(after)
                    and digest.hexdigest() == expected_digest, "probe binary differs from the frozen digest")
            return identity(before)
    finally:
        os.close(directory)


def validate_metadata_output(output):
    lines = output.splitlines(keepends=True)
    require(len(lines) == 30, "incomplete metadata suite")
    creation = re.fullmatch(rb"AZURE-CONDITIONAL-CREATE result=preserved create_us=([0-9]{1,39}) "
                            rb"duplicate_us=([0-9]{1,39}) read_us=([0-9]{1,39})\n", lines[0])
    require(creation and all(int(value) < 2**128 for value in creation.groups()),
            "invalid conditional-create result")
    serialized = validate_serialized(SimpleNamespace(returncode=0, stdout=b"".join(lines[1:19])))
    require(all(len(line) <= 160 and line.endswith(b"\n") for line in lines[19:27]),
            "invalid freshness sample length")
    validate_freshness_output(b"".join(lines[19:27]), True)
    require(lines[27:29] == [
        b"AZURE-METADATA-LOSS case=accepted-then-dropped delivered=201 transport_attempts=1 "
        b"sdk_error=unknown stale_retry=precondition outcome_a=present\n",
        b"AZURE-METADATA-LOSS case=never-dispatched delivered=0 transport_attempts=0 "
        b"sdk_error=unknown stale_retry=precondition outcome_a=absent\n",
    ], "invalid response-loss outcomes")
    summary = re.fullmatch(
        rb"AZURE-METADATA-SUITE get_attempts=([0-9]{1,20}) get_successes=([0-9]{1,20}) "
        rb"get_consumed_bytes=([0-9]{1,20}) put_attempts=([0-9]{1,20}) put_successes=([0-9]{1,20}) "
        rb"put_rejections=([0-9]{1,20}) put_declared_bytes=([0-9]{1,20})\n", lines[29],
    )
    require(summary, "invalid metadata suite counters")
    counters = tuple(map(int, summary.groups()))
    require(all(value < 2**64 for value in counters), "metadata counter exceeds u64")
    get_attempts, get_successes, get_bytes, put_attempts, put_successes, put_rejections, put_bytes = counters
    get, put = serialized["http"]["get"], serialized["http"]["put"]
    # Outside the serialized round there are two final root reads plus 23
    # other reads, and 27 connector PUTs. The withheld PUT is counted above transport.
    require(get_attempts >= get["attempts"] + 25 and get_attempts >= get_successes
            and get_successes == get["status_2xx"] + 25 and get_bytes >= get["response_body_consumed_bytes"] + 129
            and put_attempts >= put["attempts"] + 27 and put_attempts >= put_successes + put_rejections
            and put_successes == put["status_2xx"] + 24 and put_rejections >= put["status_4xx"] + 3
            and put_bytes >= put["request_body_declared_bytes"] + 110, "incomplete metadata suite counters")
    return put_attempts + 1


def evidence_lines(output, count, max_bytes=8192):
    require(len(output) <= max_bytes and output.isascii(), "HTTP evidence exceeds the bounded ASCII record")
    lines = output.decode("ascii").splitlines(keepends=True)
    require(len(lines) == count and all(line == " ".join(line.split()) + "\n" for line in lines),
            "incomplete or noncanonical HTTP evidence")
    return lines


def http_outcomes(row):
    return sum(row[key] for key in ("status_2xx", "status_4xx", "status_5xx", "status_other", "transport_errors"))


def http_class_rows(lines, label, *, complete=True, paired=False):
    keys = ("class", "attempts", "request_body_declared_bytes", "status_2xx", "status_4xx",
            "status_5xx", "status_other", "transport_errors", "response_content_length_advertised_bytes",
            "response_body_consumed_bytes", "response_body_errors", "response_length_unknown")
    measurements = {}
    for kind, line in zip(HTTP_CLASSES, lines):
        require(line.startswith(label + " "), "unexpected HTTP class record")
        record = line.removeprefix(label + " ")
        if paired:
            record = "HTTP_CLASS " + record
        fields = ordered_fields(record, "HTTP_CLASS", keys)
        require(fields["class"] == kind, "invalid HTTP class order")
        row = {key: unsigned_counter(fields[key]) for key in keys[1:]}
        if complete:
            require(http_outcomes(row) == row["attempts"], "HTTP outcomes differ from attempts")
        measurements[kind] = row
    return measurements


def layout_measurement(output, max_bytes):
    scopes = LAYOUT_SCOPES
    lines = evidence_lines(output, len(HTTP_CLASSES) * len(scopes) + 1, max_bytes=16384)
    scoped = {}
    for index, scope in enumerate(scopes):
        start = index * len(HTTP_CLASSES)
        scoped[scope] = http_class_rows(lines[start:start + len(HTTP_CLASSES)], "LAYOUT " + scope)
    # Four pure roots, one hybrid setup root, four hybrid updates and four deltas.
    for scope, minimum_puts in (("pure-history", 4), ("hybrid", 9)):
        require(scoped[scope]["get"]["status_2xx"] > 0
                and scoped[scope]["put"]["status_2xx"] >= minimum_puts,
                "missing candidate reads or fixed writes")
    require(scoped["pure-history"]["put"]["status_4xx"] > 0, "missing stale-root rejection")
    require(scoped["copy-control"]["copy"]["status_2xx"] > 0,
            "missing copy-control copy")
    measurements = {}
    for kind in HTTP_CLASSES:
        names = scoped[scopes[0]][kind]
        totals = {name: sum(scoped[scope][kind][name] for scope in scopes) for name in names}
        require(all(value < 2**64 for value in totals.values()), "layout aggregate counter overflow")
        measurements[kind] = totals
    require(measurements["head"]["status_2xx"] > 0, "missing layout HEAD")
    byte_fields = ("pure_history_bytes", "hybrid_bytes", "copy_control_bytes", "unattributed_bytes")
    summary = ordered_fields(lines[-1], "AZURE-LAYOUT-COMPARED", ("copies", "logical_bytes", *byte_fields))
    copies = unsigned_counter(summary["copies"])
    logical_bytes = unsigned_counter(summary["logical_bytes"])
    copy = measurements["copy"]
    require(0 < copies == copy["status_2xx"] <= copy["attempts"]
            and 0 < logical_bytes <= max_bytes, "invalid layout copy totals")
    scoped_bytes = [unsigned_counter(summary[name]) for name in byte_fields]
    require(sum(scoped_bytes) == logical_bytes and scoped_bytes[2] > 0
            and all(size == 0 or scoped[scope]["copy"]["status_2xx"] > 0
                    for scope, size in zip(scopes, scoped_bytes)), "invalid scoped logical copy bytes")
    return {**http_totals((measurements,)), "copy_attempts": copy["attempts"], "copy_successes": copies,
            "copied_logical_bytes": logical_bytes, "http_phases": scoped}


def guarded_layout_measurement(output, max_bytes):
    baseline_end = len(HTTP_CLASSES) * len(LAYOUT_SCOPES) + 1
    lines = evidence_lines(output, baseline_end + len(HTTP_CLASSES) + 1, max_bytes=32768)
    baseline = layout_measurement("".join(lines[:baseline_end]).encode("ascii"), max_bytes)
    rows = http_class_rows(lines[baseline_end:-1], "LAYOUT-CONTROL")
    require(rows["put"]["status_2xx"] >= 13 and rows["put"]["status_4xx"] >= 3
            and rows["get"]["status_2xx"] > 0, "missing guarded layout control requests")
    keys = ("exact_parent", "orphan_parent", "stale_delta", "denied_count", "denied_bytes",
            "registered_cut", "published_cut", "copied_logical_bytes")
    summary = ordered_fields(lines[-1], "AZURE-LAYOUT-CONTROLS", keys)
    proof = {key: unsigned_counter(summary[key]) for key in keys}
    require(tuple(proof[key] for key in keys[:-1]) == (15, 105, 13, 1, 1, 1, 3),
            "invalid guarded layout control proof")
    copied = proof["copied_logical_bytes"]
    logical_bytes = baseline["copied_logical_bytes"] + copied
    require(logical_bytes <= max_bytes and (copied == 0 or rows["copy"]["status_2xx"] > 0),
            "guarded layout controls exceed copy bound or lack a successful copy")
    return {**http_totals((*baseline["http_phases"].values(), rows)), "copied_logical_bytes": logical_bytes,
            "controls": proof}


def http_totals(phases):
    totals = {"known_mutation_attempts": sum(
        phase[kind]["attempts"] for phase in phases for kind in MUTATION_CLASSES)}
    for name in ("attempts", "request_body_declared_bytes", "response_body_consumed_bytes"):
        output_name = "http_attempts" if name == "attempts" else name
        totals[output_name] = sum(row[name] for phase in phases for row in phase.values())
    require(all(value < 2**64 for value in totals.values()), "HTTP aggregate counter overflow")
    return totals


def bounded_http_totals(phases, elapsed, timeout):
    require(0 < elapsed < 2**64 and elapsed <= timeout * 1_000_000, "HTTP phases exceed time bound")
    return {**http_totals(phases), "elapsed_us": elapsed}


def synthetic_write_measurement(output, timeout):
    lines = evidence_lines(output, 2 * (1 + 2 * len(HTTP_CLASSES)), max_bytes=16384)
    durations = []
    phases = []
    width = 1 + 2 * len(HTTP_CLASSES)
    # Delta verification directly fetches the root and 32 retained deltas.
    for index, (kind, checkpoints, minimum_puts, minimum_verify_gets) in enumerate((
            ("delta", "8,16,24", 67, 33), ("history", "none", 32, 1))):
        start = index * width
        summary = ordered_fields(lines[start], "SYNTHETIC-WRITE", (
            "layout", "published", "retained", "checkpoints", "write_elapsed_us", "verify_elapsed_us"))
        require((summary["layout"], summary["published"], summary["retained"], summary["checkpoints"])
                == (kind, "32", "32", checkpoints), "invalid synthetic workload summary")
        elapsed = [unsigned_counter(summary[name]) for name in ("write_elapsed_us", "verify_elapsed_us")]
        require(all(0 < value <= timeout * 1_000_000 for value in elapsed), "invalid synthetic timing")
        durations.extend(elapsed)
        write_start = start + 1
        verify_start = write_start + len(HTTP_CLASSES)
        write = http_class_rows(lines[write_start:verify_start], "SYNTHETIC " + kind + " write")
        verify = http_class_rows(lines[verify_start:verify_start + len(HTTP_CLASSES)],
                                 "SYNTHETIC " + kind + " verify")
        require(write["put"]["status_2xx"] >= minimum_puts
                and verify["get"]["status_2xx"] >= minimum_verify_gets,
                "synthetic layout lacks expected writes or verification reads")
        phases.extend((write, verify))
    return bounded_http_totals(phases, sum(durations), timeout)


def validate_synthetic_output(output, timeout):
    return synthetic_write_measurement(output, timeout)["known_mutation_attempts"]


def validate_reader_output(output, role, timeout):
    width = len(HTTP_CLASSES)
    lines = evidence_lines(output, 1 + 2 * width, max_bytes=16384)
    cuts = ("layout", "root", "retained", "queries")
    counts = ("elapsed_us", "object_get_calls", "object_get_success", "advertised_get_bytes", "object_put_calls",
              "list_calls", "delete_stream_calls", "copy_calls", "multipart_starts")
    summary = ordered_fields(lines[0], "PAIRED-READ", (*cuts, *counts))
    require(tuple(summary[key] for key in cuts) == (role, "32", "32", "4"), "invalid synthetic reader summary")
    measurements = {key: unsigned_counter(summary[key]) for key in counts}
    preflight = http_class_rows(lines[1:1 + width], f"PAIRED-HTTP layout={role} phase=preflight", paired=True)
    read = http_class_rows(lines[1 + width:], f"PAIRED-HTTP layout={role} phase=read", paired=True)
    before, measured = {"delta": (32, 84), "history": (1, 4)}[role]
    require(preflight["get"]["status_2xx"] >= before and read["get"]["status_2xx"] >= measured
            and measurements["object_get_calls"] >= measurements["object_get_success"] >= measured,
            "synthetic reader lacks expected reads")
    return {**measurements, **bounded_http_totals((preflight, read), measurements["elapsed_us"], timeout),
            "http_phases": {"preflight": preflight, "read": read}}


def validate_cold_reader_output(output, layout, timeout, copy_cap):
    phase_names = ("open", "replay", "read", "idle", "close")
    width = 1 + len(HTTP_CLASSES)
    lines = evidence_lines(output, len(phase_names) * width + 1, max_bytes=32768)
    phases = {}
    for index, phase in enumerate(phase_names):
        start = index * width
        summary = ordered_fields(lines[start], "COLD-PHASE", ("layout", "phase", "applicable", "elapsed_us"))
        applicable = layout == "hybrid" or phase != "replay"
        require((summary["layout"], summary["phase"], summary["applicable"]) == (layout, phase, str(int(applicable))),
                "invalid cold reader phase")
        elapsed = unsigned_counter(summary["elapsed_us"])
        rows = http_class_rows(lines[start + 1:start + width], f"COLD {layout} {phase}", complete=False)
        if not applicable:
            require(elapsed == 0 and not any(value for row in rows.values() for value in row.values()),
                    "pure cold replay must have no observed activity")
        phases[phase] = {"applicable": applicable, "elapsed_us": elapsed, "http": rows}
    for kind in HTTP_CLASSES:
        require(sum(phase["http"][kind]["attempts"] - http_outcomes(phase["http"][kind])
                    for phase in phases.values()) == 0, "cold HTTP outcomes differ from attempts")
    require(phases["idle"]["elapsed_us"] >= COLD_IDLE_SECONDS * 1_000_000, "cold read lacks fixed idle observation")
    get_floors = (("read", 1),) if layout == "pure" else (("open", 1), ("replay", 4), ("read", 2))
    require(all(phases[phase]["http"]["get"]["status_2xx"] >= minimum for phase, minimum in get_floors),
            "cold read lacks expected root or replay reads")
    bookends = ("layout", "published", "recovered", "deferred_deltas")
    summary = ordered_fields(lines[-1], "AZURE-COLD-COMPARED", (*bookends, "copied_logical_bytes"))
    deferred = int(layout == "hybrid")
    require(tuple(summary[name] for name in bookends) == (layout, "4", "3", str(deferred)),
            "invalid cold reader published or recovered cut")
    copied = unsigned_counter(summary["copied_logical_bytes"])
    attempts = sum(phase["http"]["copy"]["attempts"] for phase in phases.values())
    successes = sum(phase["http"]["copy"]["status_2xx"] for phase in phases.values())
    require(copied <= copy_cap and (copied == 0 or successes > 0) and (layout == "hybrid" or attempts == 0),
            "invalid cold reader copy measurement")
    totals = bounded_http_totals([phase["http"] for phase in phases.values()],
                                 sum(phase["elapsed_us"] for phase in phases.values()), timeout)
    return {**totals, "published_cut": 4, "recovered_cut": 3, "deferred_deltas": deferred,
            "copied_logical_bytes": copied, "copy_attempts": attempts, "copy_successes": successes, "http_phases": phases}


def validate_recovery_output(output, crash, journal, timeout):
    phases = ("restore", "advance", "verify")
    width = 1 + len(HTTP_CLASSES)
    lines = evidence_lines(output, 2 + len(phases) * width, max_bytes=16384)
    synthetic = crash.get("point") == SYNTHETIC_CRASH_POINT
    hybrid = "recover_copy" in crash
    if synthetic:
        require(not hybrid, "synthetic replay recovery cannot copy")
        marker = "SYNTHETIC-REPLAY-RECOVERED resumed=27 completed=32 writable=37\n"
    else:
        layout = "HYBRID" if hybrid else "PURE"
        marker = f"{layout}-W1G-RECOVERED visible=3 progressed=4 retained=4\n"
    require(lines[0] == marker, "invalid crash recovery marker")
    summary = ordered_fields(lines[1], "W1G-RECOVERY-MEASUREMENT", ("elapsed_us", "copied_logical_bytes"))
    elapsed = unsigned_counter(summary["elapsed_us"])
    copied = unsigned_counter(summary["copied_logical_bytes"])
    breakdown = {}
    all_rows = {}
    for index, phase in enumerate(phases):
        start = 2 + index * width
        item = ordered_fields(lines[start], "RECOVERY-PHASE", ("phase", "elapsed_us"))
        require(item["phase"] == phase, "invalid recovery phase")
        phase_elapsed = unsigned_counter(item["elapsed_us"])
        require(phase_elapsed > 0, "invalid recovery phase elapsed time")
        rows = http_class_rows(lines[start + 1:start + width], "RECOVERY " + phase, complete=False)
        all_rows[phase] = rows
        breakdown[phase] = {
            "elapsed_us": phase_elapsed,
            "http_attempts": sum(row["attempts"] for row in rows.values()),
            "request_body_declared_bytes": sum(row["request_body_declared_bytes"] for row in rows.values()),
            "response_body_consumed_bytes": sum(row["response_body_consumed_bytes"] for row in rows.values()),
            "known_mutation_attempts": sum(rows[kind]["attempts"] for kind in MUTATION_CLASSES),
            "copy_attempts": rows["copy"]["attempts"],
            "copy_successes": rows["copy"]["status_2xx"],
        }
        require(all(value < 2**64 for value in breakdown[phase].values()), "recovery phase totals overflow")
    # A background request can complete in a later phase than its dispatch.
    for kind in HTTP_CLASSES:
        require(sum(all_rows[phase][kind]["attempts"] - http_outcomes(all_rows[phase][kind])
                    for phase in phases) == 0, "recovery HTTP outcomes differ from attempts")
    require(0 < elapsed <= timeout * 1_000_000
            and sum(breakdown[phase]["elapsed_us"] for phase in phases) == elapsed
            and all(all_rows[phase]["get"]["status_2xx"] > 0 for phase in ("restore", "verify"))
            and all_rows["advance"]["put"]["status_2xx"] > 0,
            "recovery lacks bounded phase time or successful reads and writes")
    if synthetic:
        require(all_rows["advance"]["get"]["status_2xx"] >= SYNTHETIC_CRASH_REPLAY_GETS,
                "synthetic replay lacks all trailing delta reads")
        # Each replay write waits for its WAL PUT before starting the next write.
        require(all_rows["advance"]["put"]["status_2xx"] >= SYNTHETIC_CRASH_REPLAY_GETS
                and all_rows["verify"]["put"]["status_2xx"] > 0,
                "synthetic replay lacks durable advance or writable verification PUTs")
    copy_attempts = sum(all_rows[phase]["copy"]["attempts"] for phase in phases)
    copy_successes = sum(all_rows[phase]["copy"]["status_2xx"] for phase in phases)
    if hybrid:
        require(copied <= crash["recover_copy"]["max_bytes"] and (not copied or copy_successes > 0),
                "invalid hybrid recovery copy bytes")
    else:
        require(copied == 0 and copy_attempts == 0,
                "unexpected synthetic recovery copy" if synthetic else "unexpected pure recovery copy")
    limits = crash["recover"]
    attempts = sum(breakdown[phase]["http_attempts"] for phase in phases)
    request_bytes = sum(breakdown[phase]["request_body_declared_bytes"] for phase in phases)
    response_bytes = sum(breakdown[phase]["response_body_consumed_bytes"] for phase in phases)
    writes = sum(breakdown[phase]["known_mutation_attempts"] for phase in phases)
    require(attempts <= limits["attempts"] and request_bytes <= limits["body_bytes"] and response_bytes < 2**64,
            "recovery HTTP evidence exceeds its bounds")
    journal_cap = attempts if synthetic else limits["attempts"]
    require(journal.get("state") == "unresolved" and journal["files"] == 1
            and 0 < writes <= journal["attempts"] == journal["unresolved"] <= journal_cap,
            "recovery journal does not cover the observed mutations")
    result = {"elapsed_us": elapsed, "copied_logical_bytes": copied, "http_attempts": attempts,
              "request_body_declared_bytes": request_bytes, "response_body_consumed_bytes": response_bytes,
              "known_mutation_attempts": writes, "phases": breakdown}
    if synthetic:
        result.update(resumed_cut=27, completed_cut=32, writable_value=37)
    return result


def captured_stdout(result, path, expected=None):
    require(result.get("evidence", {}).get("state") == "complete", "worker evidence is incomplete")
    directory = pinned_directory(path)
    try:
        if expected is not None:
            info = os.fstat(directory)
            require((info.st_dev, info.st_ino) == (expected["device"], expected["inode"]),
                    "worker evidence directory changed")
        output = private_bytes(directory, "stdout.bin", EVIDENCE_BYTES_PER_STREAM)
    finally:
        os.close(directory)
    require(len(output) == result["evidence"]["stdout_bytes"], "worker evidence length changed")
    return output


def launch_crash(spec, packet, now, verify_executable, expires_unix, bindings=None):
    crash = spec["crash"]
    deadline = time.monotonic() + (expires_unix - now().timestamp())

    def remaining_time():
        remaining = min(deadline - time.monotonic(), expires_unix - now().timestamp())
        require(0 < remaining <= spec["timeout"], "crash phase handoff expired")
        return remaining

    def check_bound(role):
        if bindings is not None:
            verify_phase_directory(bindings[role + "_journal"])
            verify_phase_directory(bindings[role + "_evidence"])
            if role == "publish":
                verify_phase_directory(bindings["publish_copy"])

    def run(role, payload, journal, evidence):
        def verify_phase():
            verify_executable()
            check_bound(role)
            remaining_time()

        check_bound(role)
        return supervise(journal, spec["run_id"], [spec["binary"], CRASH_COMMANDS[role]], remaining_time(),
                         evidence_directory=evidence, evidence_limit=EVIDENCE_BYTES_PER_STREAM, handoff=payload,
                         verify_executable=verify_phase, absolute_deadline=deadline)

    result = {"measurement": {"state": "inconclusive"}}
    try:
        published = run("publish", packet, spec["journal_directory"], spec["evidence_directory"])
        result["publish"] = published
        if published["process"]["state"] != "killed_at_ready":
            return result
        check_bound("publish")
        ready = captured_stdout(published, spec["evidence_directory"], bindings and bindings["publish_evidence"])
        remaining_time()
        recovery = seal_crash_recovery(packet, published, ready, now)
        recovery_grant = json.loads(recovery)
        if bindings is not None:
            proof = recovery_grant.get("proof_sha256")
            journal = bindings["recover_journal"]
            require(isinstance(proof, str) and re.fullmatch(r"[0-9a-f]{64}", proof)
                    and recovery_grant == {**json.loads(packet), "role": "recover", "proof_sha256": proof,
                                           **{f"journal_{name}": value for name, value in journal.items()}},
                    "synthetic crash recovery handoff differs from verified publisher")
        recovery_time = remaining_time()
        recovered = run("recover", recovery, crash["journal_directory"], crash["evidence_directory"])
        result["recover"] = recovered
        if recovered["process"]["state"] != "exited":
            return result
        check_bound("recover")
        output = captured_stdout(recovered, crash["evidence_directory"], bindings and bindings["recover_evidence"])
        if bindings is not None:
            remaining_time()
        totals = validate_recovery_output(output, recovery_grant["crash"], recovered["journal"],
                                          recovery_time if bindings is not None else spec["timeout"])
        result["measurement"] = {"state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest(),
                                 "recovery": totals}
    except (Inconclusive, Refused, OSError, ValueError):
        return result
    return result


def staged_bindings(spec, kind):
    plan = spec[kind + "_plan"]
    cold = kind == "cold"
    if cold:
        cold_plan_options(plan, spec["run_id"], spec["timeout"])
    else:
        synthetic_plan_options(plan)
    roles = ("write", "delta", "history")
    frozen = {role: {key: plan[role][key] for key in ("attempts", "body_bytes")}
              for role in roles}
    evidence = {}
    paths = [spec[key] for key in ("registration_directory", "trial_directory", "allocation_directory")]
    inputs = {os.path.dirname(spec[key]) for key in ("binary", "sas_file")}
    identities = set()
    for role in roles:
        settings = spec if role == "write" else plan[role]
        journal_and_evidence = [settings[key] for key in ("journal_directory", "evidence_directory")]
        require(all(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path
                    and path not in inputs for path in journal_and_evidence), "invalid synthetic phase directory")
        journal, output = map(pin_empty_journal, journal_and_evidence)
        paths.extend(journal_and_evidence)
        identities.update((binding["device"], binding["inode"]) for binding in (journal, output))
        frozen[role + "_journal"], evidence[role] = journal, output
    require(len(identities) == 2 * len(roles), "staged diagnostic directories must be separate")
    require(len(set(map(os.path.realpath, paths))) == len(paths), "staged diagnostic directories must be separate")
    copy = pin_cold_copy(plan["copy"], spec["run_id"], (*paths, *inputs)) if cold else None
    if copy is not None:
        require((copy["device"], copy["inode"]) not in identities, "cold copy claims directory must be separate")
    return frozen, evidence, copy


def verify_phase_directory(binding):
    directory = pinned_directory(binding["directory"])
    try:
        info = os.fstat(directory)
        require((info.st_dev, info.st_ino) == (binding["device"], binding["inode"]),
                "synthetic phase directory changed")
    finally:
        os.close(directory)


def launch_staged(spec, packet, now, verify_executable, frozen, evidence, remaining, kind, copy):
    cold = kind == "cold"
    commands = COLD_COMMANDS if cold else SYNTHETIC_COMMANDS
    plan_key, role_key = kind + "_plan", kind + "_role"
    writer = json.loads(packet)
    expires = writer["expires_unix"]
    deadline = time.monotonic() + remaining

    def phase_time(minimum=0):
        seconds = min(deadline - time.monotonic(), expires - now().timestamp())
        require(minimum < seconds <= spec["timeout"], "staged diagnostic time budget exhausted")
        return seconds

    def journal_fields(binding):
        return {f"journal_{key}": binding[key] for key in ("directory", "device", "inode")}

    binding = frozen["write_journal"]
    excluded = {"role", "copy", "crash", "synthetic", "proof_sha256"}
    excluded |= {"synthetic_role", "synthetic_plan"} if cold else {"cold_role", "cold_plan", "cold_copy"}
    require(writer.get("version") == (8 if cold else 7) and writer.get(role_key) == "write"
            and writer.get(plan_key) == frozen and writer.get("cold_copy") == copy
            and not excluded.intersection(writer)
            and all(writer.get(key) == value for key, value in journal_fields(binding).items()),
            "staged writer handoff differs from selection")
    result = {"measurement": {"state": "inconclusive"}}
    measurements = {}

    def run(role, payload):
        binding = frozen[role + "_journal"]
        stdout_binding = evidence[role]
        journal, stdout = binding["directory"], stdout_binding["directory"]

        def check_directories():
            verify_phase_directory(binding)
            verify_phase_directory(stdout_binding)
            if copy is not None:
                verify_phase_directory(copy)

        minimum = COLD_IDLE_SECONDS * (1 if role == "history" else 2) if cold else 0

        def verify_phase():
            verify_executable()
            check_directories()
            phase_time(minimum)

        phase_timeout = phase_time(minimum)
        check_directories()
        observed = supervise(journal, spec["run_id"], [spec["binary"], commands[role]], phase_timeout,
                             evidence_directory=stdout, evidence_limit=EVIDENCE_BYTES_PER_STREAM, handoff=payload,
                             verify_executable=verify_phase, absolute_deadline=deadline)
        result[role] = observed
        require(observed["process"] == {"state": "exited", "returncode": 0},
                "staged worker did not exit cleanly")
        output = captured_stdout(observed, stdout, stdout_binding)
        check_directories()
        phase_time()
        if cold:
            if role == "write":
                totals = layout_measurement(output, copy["write_bytes"])
                require(totals["request_body_declared_bytes"] >= COLD_PREPARE_MIN_BYTES,
                        "cold prepare evidence lacks direct publication bodies")
            else:
                layout = "pure" if role == "delta" else "hybrid"
                totals = validate_cold_reader_output(output, layout, phase_timeout,
                                                     0 if role == "delta" else copy["history_bytes"])
        else:
            totals = (synthetic_write_measurement(output, phase_timeout) if role == "write"
                      else validate_reader_output(output, role, phase_timeout))
        quota = frozen[role]
        require(totals["http_attempts"] <= quota["attempts"]
                and totals["request_body_declared_bytes"] <= quota["body_bytes"],
                "staged HTTP evidence exceeds phase quota")
        attempts = observed["journal"].get("attempts")
        state = "unresolved" if attempts else "no_unresolved_observed"
        require(observed["journal"].get("state") == state and observed["journal"].get("files") == 1
                and type(attempts) is int and attempts == observed["journal"].get("unresolved")
                and totals["known_mutation_attempts"] <= attempts <= totals["http_attempts"],
                "staged journal does not cover the observed mutations")
        measurements[role] = {**totals, "stdout_sha256": hashlib.sha256(output).hexdigest()}
        return observed, output

    try:
        observed, output = run("write", packet)
        phase_time(2 * COLD_IDLE_SECONDS if cold else 0)
        seal = seal_cold_readers if cold else seal_synthetic_readers
        readers = seal(packet, observed, output, now)
        require(set(readers) == {"delta", "history"}, "incomplete staged reader handoffs")
        grants = {role: json.loads(payload) for role, payload in readers.items()}
        proof = grants["delta"].get("proof_sha256")
        require(isinstance(proof, str) and re.fullmatch(r"[0-9a-f]{64}", proof),
                "invalid staged reader proof")
        for role, grant in grants.items():
            require(grant == {**writer, role_key: role, "proof_sha256": proof,
                              **journal_fields(frozen[role + "_journal"])},
                    "staged reader handoff differs from selection")
        for role in ("delta", "history"):
            run(role, readers[role])
        phase_time()
        if copy is not None:
            require(sum(phase["copied_logical_bytes"] for phase in measurements.values()) <= copy["max_bytes"],
                    "cold copy aggregate exceeds grant")
            require(sum(measurements[role]["elapsed_us"] for role in ("delta", "history")) <= remaining * 1_000_000,
                    "cold reader measurements exceed the original grant window")
    except (Inconclusive, Refused, OSError, ValueError, TypeError, KeyError):
        return result
    result["measurement"] = {"state": "observed", "phases": measurements}
    return result


def launch(spec, now):
    require(isinstance(spec, dict) and (set(spec) == FIELDS or
            any(set(spec) == FIELDS | {mode} for mode in ("copy", "crash", "synthetic", "synthetic_plan", "cold_plan"))),
            "invalid Azure launch specification")
    layout = "copy" in spec
    synthetic = "synthetic" in spec
    staged = next((kind for kind in ("synthetic", "cold") if kind + "_plan" in spec), None)
    if staged is not None:
        frozen, evidence, cold_copy = staged_bindings(spec, staged)
    require(not synthetic or spec["synthetic"] == "paired-write", "invalid synthetic workload")
    if layout:
        copy_directory, copy_cap = layout_copy_options(spec["copy"], spec["run_id"])
        require(os.path.realpath(copy_directory) not in {
            os.path.realpath(spec[name]) for name in ("trial_directory", "evidence_directory")
        }, "worker copy claims directory must be separate")
    crash_bindings = None
    if "crash" in spec:
        crash = spec["crash"]
        crash_options(crash, spec["run_id"])
        directories = [spec[name] for name in ("trial_directory", "registration_directory", "allocation_directory",
                                                "journal_directory", "evidence_directory")]
        directories += [crash["journal_directory"], crash["evidence_directory"]]
        version = crash_version(crash)
        copy_key = crash_copy_key(version)
        if copy_key is not None:
            copy_path = os.path.realpath(crash[copy_key]["directory"])
            inputs = [os.path.dirname(spec[name]) for name in ("sas_file", "binary")]
            require(copy_path not in set(map(os.path.realpath, inputs)),
                    "crash copy claims directory must be separate from private inputs")
            if version == 9:
                crash_bindings = {"publish_copy": pin_layout_copy(crash[copy_key], spec["run_id"], (*directories, *inputs))}
                for role, settings in (("publish", spec), ("recover", crash)):
                    for name in ("journal", "evidence"):
                        path = settings[f"{name}_directory"]
                        require(isinstance(path, str) and os.path.isabs(path) and os.path.normpath(path) == path,
                                "invalid synthetic crash phase directory")
                        crash_bindings[f"{role}_{name}"] = pin_empty_journal(path)
                require(len({(value["device"], value["inode"]) for value in crash_bindings.values()}) == len(crash_bindings),
                        "synthetic crash phase directories must be separate")
            directories.append(copy_path)
        require(len(set(map(os.path.realpath, directories))) == len(directories),
                "crash phase directories must be separate")
    binary = spec["binary"]
    expected = spec["binary_sha256"]
    original = binary_identity(binary, expected)
    prepared = prepare(
        spec["registration_directory"], spec["run_id"], spec["plan"],
        trial_directory=spec["trial_directory"], trial_run_id=spec["trial_run_id"],
        trial_plan=spec["trial_plan"], currency=spec["currency"], timeout=spec["timeout"],
        allocation_directory=spec["allocation_directory"], worker_id=spec["worker_id"],
        anchor=spec["anchor"], budget=spec["budget"], now=now,
        **({"workload": "layout"} if layout else {}),
    )
    require(binary_identity(binary, expected) == original, "probe binary changed after admission")
    packet = issue_grant(prepared, journal_directory=spec["journal_directory"], sas_file=spec["sas_file"],
                         binary_sha256=expected, budget=spec["budget"], now=now,
                         **{name: spec[name] for name in ("copy", "crash", "synthetic", "synthetic_plan", "cold_plan") if name in spec})
    grant = json.loads(packet)
    expires_unix = grant["expires_unix"]
    require({7: "synthetic", 8: "cold"}.get(grant.get("version")) == staged, "staged grant differs from selection")
    if synthetic:
        require(grant.get("version") == 6 and grant.get("synthetic") == spec["synthetic"]
                and "copy" not in grant and "crash" not in grant, "synthetic grant differs from selection")
    if "crash" in spec:
        require(grant["version"] == version and grant["crash"].get("point") == crash.get("point"),
                "crash grant differs from selected point")
        if copy_key is not None:
            require(all(grant["crash"][copy_key][name] == crash[copy_key][name] for name in ("directory", "max_bytes")),
                    "crash grant differs from selected copy bound")
        if crash_bindings is not None:
            expected_crash = {name: crash[name] for name in ("point", "publish", "recover")}
            expected_crash.update({name: crash_bindings[name] for name in ("publish_journal", "recover_journal", "publish_copy")})
            require(grant.get("role") == "publish" and grant["crash"] == expected_crash
                    and all(grant.get(f"journal_{name}") == value for name, value in crash_bindings["publish_journal"].items())
                    and not {"copy", "synthetic", "proof_sha256"}.intersection(grant),
                    "synthetic crash grant differs from selected bindings")

    def verify_executable():
        require(binary_identity(binary, expected) == original, "probe binary changed before launch")
        require(now().timestamp() < expires_unix, "worker handoff expired before launch")
    remaining = expires_unix - now().timestamp()
    require(0 < remaining <= spec["timeout"], "worker handoff expired before launch")
    if staged is not None:
        return launch_staged(spec, packet, now, verify_executable, frozen, evidence, remaining, staged, cold_copy)
    if "crash" in spec:
        return launch_crash(spec, packet, now, verify_executable, expires_unix, crash_bindings)
    if synthetic:
        command = "azure-synthetic-write-worker"
    elif layout:
        command = "azure-layout-worker"
    else:
        command = "azure-serialized-worker"
    result = supervise(
        spec["journal_directory"], spec["run_id"], [binary, command], remaining,
        evidence_directory=spec["evidence_directory"], evidence_limit=EVIDENCE_BYTES_PER_STREAM, handoff=packet,
        verify_executable=verify_executable,
    )
    result["measurement"] = {"state": "inconclusive"}
    if result["process"]["state"] == "exited" and result.get("evidence", {}).get("state") == "complete":
        try:
            output = captured_stdout(result, spec["evidence_directory"])
            journal = result["journal"]
            require(journal.get("state") == "unresolved" and journal["files"] == 1
                    and journal["attempts"] == journal["unresolved"], "worker journal is incomplete")
            if layout:
                measured = guarded_layout_measurement(output, copy_cap)
                observed = measured["known_mutation_attempts"] <= journal["attempts"] <= measured["http_attempts"]
            elif synthetic:
                observed = journal["attempts"] >= validate_synthetic_output(output, spec["timeout"])
            else:
                observed = journal["attempts"] == validate_metadata_output(output)
            require(observed, "worker journal does not match the observed mutations")
        except (AssertionError, Inconclusive, OSError, ValueError):
            return result
        result["measurement"] = {"state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest()}
        if layout:
            result["measurement"]["layout"] = measured
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spec", help="absolute path to the frozen owner-private launch specification")
    args = parser.parse_args()
    try:
        parent, name = os.path.split(args.spec)
        directory = pinned_directory(parent)
        try:
            spec = read_json(io.BytesIO(private_bytes(directory, name, MAX_INPUT)))
        finally:
            os.close(directory)
        result = launch(spec, lambda: dt.datetime.now(dt.timezone.utc))
    except (Inconclusive, Refused, OSError, ValueError, TypeError, OverflowError):
        result = {"process": {"state": "not_started"}, "result": "inconclusive"}
    print(json.dumps(result, sort_keys=True))
    return 0 if result.get("measurement", {}).get("state") == "observed" else 2


if __name__ == "__main__":
    sys.exit(main())
