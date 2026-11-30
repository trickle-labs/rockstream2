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
from azure_metadata_admission import crash_options, issue_grant, layout_copy_options, prepare, seal_crash_recovery
from azure_preflight import Inconclusive, read_json, require
from journal_supervisor import CRASH_COMMANDS, supervise
from silo_smoke import ordered_fields, unsigned_counter, validate_freshness_output, validate_serialized
from watchdog_schedule import pinned_directory

MAX_INPUT = 65536
MAX_BINARY = 256 * 1024 * 1024
EVIDENCE_BYTES_PER_STREAM = 128 * 1024
HTTP_CLASSES = ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other")
MUTATION_CLASSES = ("put", "delete", "copy", "block", "blocklist")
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


def http_class_rows(lines, label, *, complete=True):
    keys = ("class", "attempts", "request_body_declared_bytes", "status_2xx", "status_4xx",
            "status_5xx", "status_other", "transport_errors", "response_content_length_advertised_bytes",
            "response_body_consumed_bytes", "response_body_errors", "response_length_unknown")
    measurements = {}
    for kind, line in zip(HTTP_CLASSES, lines):
        require(line.startswith(label + " "), "unexpected HTTP class record")
        fields = ordered_fields(line.removeprefix(label + " "), "HTTP_CLASS", keys)
        require(fields["class"] == kind, "invalid HTTP class order")
        row = {key: unsigned_counter(fields[key]) for key in keys[1:]}
        if complete:
            require(http_outcomes(row) == row["attempts"], "HTTP outcomes differ from attempts")
        measurements[kind] = row
    return measurements


def validate_layout_output(output, max_bytes):
    scopes = ("pure-history", "hybrid", "copy-control", "unattributed")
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
    writes = sum(measurements[kind]["attempts"] for kind in MUTATION_CLASSES)
    require(writes < 2**64, "layout aggregate mutation count overflow")
    return writes


def validate_synthetic_output(output, timeout):
    lines = evidence_lines(output, 2 * (1 + 2 * len(HTTP_CLASSES)), max_bytes=16384)
    durations = []
    writes = 0
    all_attempts = 0
    all_request_bytes = 0
    all_response_bytes = 0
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
        for phase in (write, verify):
            writes += sum(phase[name]["attempts"] for name in MUTATION_CLASSES)
            all_attempts += sum(row["attempts"] for row in phase.values())
            all_request_bytes += sum(row["request_body_declared_bytes"] for row in phase.values())
            all_response_bytes += sum(row["response_body_consumed_bytes"] for row in phase.values())
    require(sum(durations) <= timeout * 1_000_000
            and all(value < 2**64 for value in (writes, all_attempts, all_request_bytes, all_response_bytes)),
            "synthetic totals exceed bounds")
    return writes


def validate_recovery_output(output, crash, journal, timeout):
    phases = ("restore", "advance", "verify")
    width = 1 + len(HTTP_CLASSES)
    lines = evidence_lines(output, 2 + len(phases) * width, max_bytes=16384)
    hybrid = "point" in crash
    expected = "HYBRID" if hybrid else "PURE"
    require(lines[0] == f"{expected}-W1G-RECOVERED visible=3 progressed=4 retained=4\n",
            "invalid W1-G recovery marker")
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
    copy_attempts = sum(all_rows[phase]["copy"]["attempts"] for phase in phases)
    copy_successes = sum(all_rows[phase]["copy"]["status_2xx"] for phase in phases)
    if hybrid:
        require(copied <= crash["recover_copy"]["max_bytes"] and (not copied or copy_successes > 0),
                "invalid hybrid recovery copy bytes")
    else:
        require(copied == 0 and copy_attempts == 0, "unexpected pure recovery copy")
    limits = crash["recover"]
    attempts = sum(breakdown[phase]["http_attempts"] for phase in phases)
    request_bytes = sum(breakdown[phase]["request_body_declared_bytes"] for phase in phases)
    response_bytes = sum(breakdown[phase]["response_body_consumed_bytes"] for phase in phases)
    writes = sum(breakdown[phase]["known_mutation_attempts"] for phase in phases)
    require(attempts <= limits["attempts"] and request_bytes <= limits["body_bytes"] and response_bytes < 2**64,
            "recovery HTTP evidence exceeds its bounds")
    require(journal.get("state") == "unresolved" and journal["files"] == 1
            and 0 < writes <= journal["attempts"] == journal["unresolved"] <= limits["attempts"],
            "recovery journal does not cover the observed mutations")
    return {"elapsed_us": elapsed, "copied_logical_bytes": copied, "http_attempts": attempts,
            "request_body_declared_bytes": request_bytes, "response_body_consumed_bytes": response_bytes,
            "known_mutation_attempts": writes, "phases": breakdown}


def captured_stdout(result, path):
    require(result.get("evidence", {}).get("state") == "complete", "worker evidence is incomplete")
    directory = pinned_directory(path)
    try:
        output = private_bytes(directory, "stdout.bin", EVIDENCE_BYTES_PER_STREAM)
    finally:
        os.close(directory)
    require(len(output) == result["evidence"]["stdout_bytes"], "worker evidence length changed")
    return output


def launch_crash(spec, packet, now, verify_executable, expires_unix):
    crash = spec["crash"]
    deadline = time.monotonic() + (expires_unix - now().timestamp())

    def run(role, payload, journal, evidence):
        remaining = min(deadline - time.monotonic(), expires_unix - now().timestamp())
        require(0 < remaining <= spec["timeout"], "crash phase handoff expired")
        return supervise(journal, spec["run_id"], [spec["binary"], CRASH_COMMANDS[role]], remaining,
                         evidence_directory=evidence, evidence_limit=EVIDENCE_BYTES_PER_STREAM, handoff=payload,
                         verify_executable=verify_executable, absolute_deadline=deadline)

    result = {"publish": run("publish", packet, spec["journal_directory"], spec["evidence_directory"]),
              "measurement": {"state": "inconclusive"}}
    try:
        published = result["publish"]
        if published["process"]["state"] != "killed_at_ready":
            return result
        ready = captured_stdout(published, spec["evidence_directory"])
        require(time.monotonic() < deadline, "crash deadline expired before recovery")
        recovery = seal_crash_recovery(packet, published, ready, now)
        recovered = run("recover", recovery, crash["journal_directory"], crash["evidence_directory"])
        result["recover"] = recovered
        if recovered["process"]["state"] != "exited":
            return result
        output = captured_stdout(recovered, crash["evidence_directory"])
        totals = validate_recovery_output(output, json.loads(recovery)["crash"], recovered["journal"], spec["timeout"])
        result["measurement"] = {"state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest(),
                                 "recovery": totals}
    except (Inconclusive, OSError, ValueError):
        return result
    return result


def launch(spec, now):
    require(isinstance(spec, dict) and set(spec) in (FIELDS, FIELDS | {"copy"}, FIELDS | {"crash"}, FIELDS | {"synthetic"}),
            "invalid Azure launch specification")
    layout = "copy" in spec
    synthetic = "synthetic" in spec
    require(not synthetic or spec["synthetic"] == "paired-write", "invalid synthetic workload")
    if layout:
        copy_directory, copy_cap = layout_copy_options(spec["copy"], spec["run_id"])
        require(os.path.realpath(copy_directory) not in {
            os.path.realpath(spec[name]) for name in ("trial_directory", "evidence_directory")
        }, "worker copy claims directory must be separate")
    if "crash" in spec:
        crash = spec["crash"]
        crash_options(crash, spec["run_id"])
        directories = [spec[name] for name in ("trial_directory", "registration_directory", "allocation_directory",
                                                "journal_directory", "evidence_directory")]
        directories += [crash["journal_directory"], crash["evidence_directory"]]
        if "point" in crash:
            copy_path = os.path.realpath(crash["recover_copy"]["directory"])
            require(copy_path not in {os.path.realpath(os.path.dirname(spec[name])) for name in ("sas_file", "binary")},
                    "recovery copy claims directory must be separate from private inputs")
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
    )
    require(binary_identity(binary, expected) == original, "probe binary changed after admission")
    packet = issue_grant(prepared, journal_directory=spec["journal_directory"], sas_file=spec["sas_file"],
                         binary_sha256=expected, budget=spec["budget"], now=now,
                         **{name: spec[name] for name in ("copy", "crash", "synthetic") if name in spec})
    grant = json.loads(packet)
    expires_unix = grant["expires_unix"]
    if synthetic:
        require(grant.get("version") == 6 and grant.get("synthetic") == spec["synthetic"]
                and "copy" not in grant and "crash" not in grant, "synthetic grant differs from selection")
    if "crash" in spec:
        require(grant["version"] == (5 if "point" in crash else 4)
                and grant["crash"].get("point") == crash.get("point"), "crash grant differs from selected point")
        if "point" in crash:
            require(all(grant["crash"]["recover_copy"][name] == crash["recover_copy"][name]
                        for name in ("directory", "max_bytes")), "crash grant differs from selected copy bound")

    def verify_executable():
        require(binary_identity(binary, expected) == original, "probe binary changed before launch")
        require(now().timestamp() < expires_unix, "worker handoff expired before launch")
    remaining = expires_unix - now().timestamp()
    require(0 < remaining <= spec["timeout"], "worker handoff expired before launch")
    if "crash" in spec:
        return launch_crash(spec, packet, now, verify_executable, expires_unix)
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
                observed = journal["attempts"] >= validate_layout_output(output, copy_cap)
            elif synthetic:
                observed = journal["attempts"] >= validate_synthetic_output(output, spec["timeout"])
            else:
                observed = journal["attempts"] == validate_metadata_output(output)
            require(observed, "worker journal does not match the observed mutations")
        except (AssertionError, Inconclusive, OSError, ValueError):
            return result
        result["measurement"] = {"state": "observed", "stdout_sha256": hashlib.sha256(output).hexdigest()}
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
