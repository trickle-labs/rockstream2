#!/usr/bin/env python3
"""Local, disposable Silo conditional-write smoke test; not provider qualification."""

import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import resource
import re
import selectors
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from transport_fault import SingleFaultProxy

IMAGE = "pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329"
POSTGRES_IMAGE = "postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328"
POSTGRES_PASSWORD = "rockstream-postgres-source-test-only"
USER = "rockstream-local"
PASSWORD = "rockstream-local-test-only"
NAME = "rockstream-g0-2-" + uuid.uuid4().hex[:12]
PORT = 19020
BASE = f"http://127.0.0.1:{PORT}/g0-probe"
BLOB_BATCH_COUNTERS = (
    "blob_batch_requests", "blob_batch_delete_parts", "blob_batch_response_parts_validated",
    "blob_batch_response_2xx_parts_validated", "blob_batch_response_validation_errors",
)


def silo_environment():
    env = os.environ.copy()
    env["ROCKSTREAM_G02_BACKEND"] = "silo"
    env.pop("AZURE_STORAGE_ACCESS_KEY", None)
    return env


def request(method, path="", value=None, condition=None, base=BASE, expect_drop=False):
    command = ["curl", "--silent", "--show-error", "--max-time", "10", "--http1.1",
               "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", f"{USER}:{PASSWORD}",
               "--request", method, "--include"]
    if condition:
        command += ["--header", condition]
    input_body = None
    if isinstance(value, bytes):
        command += ["--data-binary", "@-"]
        input_body = value
    elif value is not None:
        command += ["--data-binary", value]
    started = time.monotonic()
    result = subprocess.run(
        command + [base + path], capture_output=True, env=silo_environment(), input=input_body
    )
    if expect_drop:
        if result.returncode == 0 or result.stdout:
            raise AssertionError("faulted request unexpectedly received a response")
        return None
    result.check_returncode()
    output = result.stdout
    elapsed_ms = (time.monotonic() - started) * 1000
    headers, body = output.split(b"\r\n\r\n", 1)
    lines = headers.decode("iso-8859-1").split("\r\n")
    status = int(lines[0].split()[1])
    fields = dict(line.split(": ", 1) for line in lines[1:] if ": " in line)
    return status, fields.get("ETag"), body, round(elapsed_ms, 3)


def expect(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")


def validate_cli_smoke_output(output, test="silo_w1g_accepts_publishes_and_recovers"):
    if (f"test {test} ... ok\n".encode() not in output
            or b"test result: ok. 1 passed; 0 failed;" not in output):
        raise AssertionError("CLI Silo test did not report exactly one passing test")


def validate_cli_smoke_result(result, test="silo_w1g_accepts_publishes_and_recovers"):
    if result.returncode:
        stdout = result.stdout[-8192:].decode("utf-8", errors="replace")
        stderr = result.stderr[-8192:].decode("utf-8", errors="replace")
        raise AssertionError(
            f"CLI Silo test exited {result.returncode}; stdout tail={stdout!r}; stderr tail={stderr!r}"
        )
    validate_cli_smoke_output(result.stdout, test)


def start_postgres():
    name = "rockstream-ms100-postgres-" + uuid.uuid4().hex[:12]
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    subprocess.run(
        ["docker", "run", "--detach", "--rm", "--name", name,
         "-p", f"127.0.0.1:{port}:5432", "-e", f"POSTGRES_PASSWORD={POSTGRES_PASSWORD}",
         POSTGRES_IMAGE, "postgres", "-c", "wal_level=logical",
         "-c", "max_replication_slots=4", "-c", "max_wal_senders=4",
         "-c", "log_line_prefix=%m [%p] %e ",
         "-c", "log_connections=on", "-c", "log_disconnections=on"],
        check=True, capture_output=True, env=silo_environment(),
    )
    try:
        for _ in range(30):
            ready = subprocess.run(
                ["docker", "exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                capture_output=True, env=silo_environment(),
            )
            if ready.returncode == 0:
                return name, port
            time.sleep(1)
        report_postgres_logs(name)
        raise RuntimeError("PostgreSQL 18.7 did not become ready")
    except BaseException:
        subprocess.run(["docker", "stop", name], check=False,
                       stdout=subprocess.DEVNULL, env=silo_environment())
        raise


def report_postgres_logs(name):
    process = None
    try:
        process = subprocess.Popen(["docker", "logs", name],
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   env=silo_environment())
        logs = subprocess.run(["tail", "-c", "8193"], stdin=process.stdout,
                              capture_output=True, timeout=5)
        if logs.returncode != 0:
            raise RuntimeError("fixture log capture failed")
        if process.wait(timeout=1) != 0:
            raise RuntimeError("docker logs failed")
        events = (b"database system is ready to accept connections", b"database system is shut down",
                  b"received fast shutdown request", b"database system was interrupted",
                  b"connection reset by peer", b"broken pipe", b"password authentication failed",
                  b"no pg_hba.conf entry", b"terminating connection due to administrator command",
                  b"connection received", b"connection authorized", b"disconnection:",
                  b"could not receive data from client", b"unexpected eof on client connection")
        truncated = len(logs.stdout) > 8192
        data = logs.stdout[-8192:]
        if truncated:
            data = data.partition(b"\n")[2]
        records = []
        for line in data.splitlines():
            prefix = re.match(rb"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? (?:UTC|GMT)) "
                              rb"\[(\d+)\] ([0-9A-Z]{5}) "
                              rb"(LOG|FATAL|PANIC|ERROR|WARNING|DETAIL|STATEMENT):\s*", line)
            if prefix is None:
                records.append("[unparsed record redacted]")
                continue
            stamp, pid, sqlstate, severity = prefix.groups()
            message = line[prefix.end():].lower()
            event = next((item.decode() for item in events if message.startswith(item)), "[redacted]") \
                if severity in (b"LOG", b"FATAL", b"ERROR", b"PANIC", b"WARNING") else "[redacted]"
            records.append(f"{stamp.decode()} [{pid.decode()}] {sqlstate.decode()} {severity.decode()} {event}")
        grammar = (r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)? (?:UTC|GMT) "
                   r"\[\d+\] [0-9A-Z]{5} (?:LOG|FATAL|PANIC|ERROR|WARNING|DETAIL|STATEMENT) "
                   r"(?:" + "|".join(re.escape(item.decode()) for item in events) + r"|\[redacted\])")
        if any(record != "[unparsed record redacted]" and re.fullmatch(grammar, record) is None
               for record in records):
            raise RuntimeError("unsafe fixture diagnostic")
        print(f"PostgreSQL fixture log (redacted, truncated={truncated}):", file=sys.stderr)
        for record in records:
            print(record, file=sys.stderr)
        print("PostgreSQL fixture log end (latest at most 8192 bytes)", file=sys.stderr, flush=True)
    except Exception:
        print("PostgreSQL fixture log summary unavailable", file=sys.stderr, flush=True)
    finally:
        if process is not None:
            try:
                if process.stdout is not None:
                    process.stdout.close()
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=1)
            except Exception:
                pass


def expect_negative(result, marker, label):
    if result.returncode == 0 or marker not in result.stderr:
        raise AssertionError(f"{label}: {result.stderr!r}")


def expect_http_metrics(output):
    lines = [line for line in output.splitlines() if line.startswith(b"HTTP_SYNTHETIC_AGGREGATE ")]
    if len(lines) != 1:
        raise AssertionError("synthetic HTTP metrics missing or duplicated")
    fields = dict(field.split(b"=", 1) for field in lines[0].split()[1:])
    if fields.get(b"outcome") != b"pass":
        raise AssertionError("synthetic HTTP metrics report an incomplete run")
    if int(fields[b"attempts"]) <= 0:
        raise AssertionError("synthetic HTTP attempt counter did not observe any requests")


def transport_reconciliation():
    for drop_response, name in ((True, "committed"), (False, "uncommitted")):
        path = f"/transport-{name}"
        created = request("PUT", path, "0", "If-None-Match: *")
        expect(created[0], 200, f"{name} create")
        proxy = SingleFaultProxy(PORT, "/g0-probe" + path, drop_response)
        with proxy as endpoint:
            request("PUT", path, "1:a", f"If-Match: {created[1]}",
                    base=endpoint + "/g0-probe", expect_drop=True)
        expected = ("response", 200) if drop_response else ("request", None)
        expect(proxy.result, expected, f"{name} delivered fault")

        observed = request("GET", path)
        expect(observed[0], 200, f"{name} observed root")
        expect(observed[2], b"1:a" if drop_response else b"0", f"{name} initial outcome")
        # Derive the later root from the observed state; do not fabricate A's outcome.
        advanced = observed[2].decode() + ":b"
        later = request("PUT", path, advanced, f"If-Match: {observed[1]}")
        expect(later[0], 200, f"{name} later update")
        expect(request("PUT", path, "1:a", f"If-Match: {created[1]}")[0],
               412, f"{name} stale retry")
        current = request("GET", path)
        expect(current[2], advanced.encode(), f"{name} reconciled root")
        expect(b":a" in current[2], drop_response, f"{name} outcome present")


def expect_probe_isolation():
    expect(request("GET", "/rockstream-g02-local/group/root")[0], 200,
           "probe root must be inside the run prefix")
    expect(request("GET", "/group/root")[0], 404,
           "probe root must not be outside the run prefix")


def wait_for_ready(process, timeout):
    deadline = time.monotonic() + timeout
    stdout = bytearray()
    stderr = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ, stdout)
        selector.register(process.stderr, selectors.EVENT_READ, stderr)
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            events = selector.select(remaining)
            if not events:
                break
            for key, _ in events:
                chunk = os.read(key.fd, 4096)
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                key.data.extend(chunk)
                if key.data is stderr and len(stderr) > 65536:
                    del stderr[:-65536]
                if key.data is stdout:
                    if b"\n" in stdout:
                        return bytes(stdout.split(b"\n", 1)[0] + b"\n"), bytes(stderr)
                    if len(stdout) > 65536:
                        return None, bytes(stderr)
    return None, bytes(stderr)


def validate_freshness_output(output, success):
    lines = output.decode("ascii").splitlines()
    if len(lines) > 8 or (success and len(lines) != 8):
        raise AssertionError("incorrect freshness sample count")
    for index, sample in enumerate(lines, 1):
        fields = sample.split()
        if len(fields) != 5 or fields[:2] != ["FRESHNESS_SAMPLE", f"round={index}"]:
            raise AssertionError(f"invalid freshness sample: {sample!r}")
        if fields[2] not in ("result=ok", "result=error", "result=timeout"):
            raise AssertionError(f"invalid freshness outcome: {sample!r}")
        if fields[2] != "result=ok" and (success or index != len(lines)):
            raise AssertionError(f"invalid failed sample position: {sample!r}")
        if not fields[3].startswith("published_us=") or not fields[4].startswith("elapsed_us="):
            raise AssertionError(f"invalid freshness timing: {sample!r}")
        published, elapsed = fields[3][13:], fields[4][11:]
        if not elapsed.isascii() or not elapsed.isdecimal():
            raise AssertionError(f"invalid elapsed time: {sample!r}")
        if published == "none":
            if fields[2] == "result=ok":
                raise AssertionError(f"missing publication time: {sample!r}")
        elif (not published.isascii() or not published.isdecimal()
              or int(published) > int(elapsed)):
            raise AssertionError(f"invalid publication time: {sample!r}")


def run_freshness(binary, env):
    try:
        result = subprocess.run([binary, "freshness", "freshness"], capture_output=True,
                                timeout=120, env=env)
    except subprocess.TimeoutExpired as error:
        output = error.stdout or b""
        print(output.decode("utf-8", errors="replace"), end="", flush=True)
        validate_freshness_output(output, False)
        raise AssertionError("freshness diagnostic exceeded its process deadline") from error
    print(result.stdout.decode("utf-8", errors="replace"), end="", flush=True)
    validate_freshness_output(result.stdout, result.returncode == 0)
    if result.returncode != 0:
        raise AssertionError(f"freshness diagnostic failed: {result.stderr!r}")


def validate_serialized(result):
    """Decode one complete successful serialized CAS measurement."""
    classes = ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other")
    response_counts = ("status_2xx", "status_4xx", "status_5xx", "status_other", "transport_errors")
    counters = ("attempts", "request_body_declared_bytes", *response_counts,
                "response_content_length_advertised_bytes", "response_body_consumed_bytes",
                "response_body_errors", "response_body_incomplete", "response_length_unknown",
                "blob_batch_requests", "blob_batch_delete_parts",
                "blob_batch_response_parts_validated", "blob_batch_response_2xx_parts_validated",
                "blob_batch_response_validation_errors")

    def record(line, label, names):
        parts = line.split()
        if parts[:len(label)] != label or len(parts) != len(label) + len(names):
            raise ValueError("unexpected record shape")
        values = {}
        for name, part in zip(names, parts[len(label):]):
            key, _, value = part.partition("=")
            if key != name or not value.isdecimal() or len(value) > 39:
                raise ValueError("invalid record field")
            parsed = int(value)
            bits = 128 if name in ("elapsed_us", "execution_us") else 64
            if parsed >= 2**bits:
                raise ValueError("record field exceeds its integer range")
            values[name] = parsed
        return values

    try:
        if result.returncode != 0 or len(result.stdout) > 32768:
            raise ValueError("worker failed or output exceeds the record limit")
        lines = result.stdout.decode("ascii").splitlines()
        if len(lines) != 1 + 8 + len(classes):
            raise ValueError("missing or extra measurement records")
        batch = record(lines[0], ["SERIALIZED-CAS"],
                       ("operations", "attempts", "list_calls", "observed", "elapsed_us"))
        # Eight first attempts share one parent, so at least seven must conflict.
        if (batch["operations"] != 8 or batch["observed"] != 8 or batch["list_calls"]
                or not 15 <= batch["attempts"] <= 8 * 64):
            raise ValueError("incomplete or unbounded serialized batch")
        samples = [record(line, ["SERIALIZED-CAS-SAMPLE"], ("id", "position", "execution_us"))
                   for line in lines[1:9]]
        if ([sample["id"] for sample in samples] != list(range(8))
                or {sample["position"] for sample in samples} != set(range(1, 9))
                or any(sample["execution_us"] > batch["elapsed_us"] for sample in samples)):
            raise ValueError("invalid operation positions or timing window")
        http = {name: record(line, ["SERIALIZED", "HTTP_CLASS", f"class={name}"], counters)
                for name, line in zip(classes, lines[9:])}
        if any(sum(row[name] for name in response_counts) != row["attempts"] for row in http.values()):
            raise ValueError("HTTP requests and outcomes differ")
        if any(row[field] for row in http.values() for field in BLOB_BATCH_COUNTERS):
            raise ValueError("unexpected Blob Batch activity in serialized CAS workload")
        if any(row["response_body_errors"] or row["response_body_incomplete"] for row in http.values()):
            raise ValueError("HTTP response body did not settle")
        puts, reads = http["put"], http["get"]
        conflicts = batch["attempts"] - 8
        if any(any(row.values()) for name, row in http.items() if name not in ("put", "get")):
            raise ValueError("unexpected connector activity outside root writes and reads")
        if (puts["attempts"] < batch["attempts"] or puts["status_2xx"] != 8
                or puts["status_4xx"] < conflicts or reads["status_2xx"] < conflicts):
            raise ValueError("connector did not observe the expected writes and conflict reads")
        # The eight accepted root bodies are 1, 3, ..., 15 bytes. Every other PUT
        # has a nonempty root body, and every conflict read sees a nonempty root.
        minimum_write_bytes = 64 + puts["attempts"] - 8
        if (puts["request_body_declared_bytes"] < minimum_write_bytes
                or reads["response_body_consumed_bytes"] < conflicts):
            raise ValueError("connector body counters miss required root data")
        return {"batch": batch, "operations": samples, "http": http}
    except (ValueError, UnicodeError) as error:
        raise AssertionError(f"invalid serialized CAS evidence: {error}") from error


def validate_layout_idle(result, kind):
    fields = result.stdout.decode("ascii").split()
    names = ("elapsed_ms", "http_attempts", "status_4xx", "status_5xx", "transport_errors")
    if (result.returncode != 0 or len(fields) != 7 or
            fields[:2] != ["LAYOUT-IDLE", f"layout={kind}"] or
            any(not field.startswith(name + "=") or
                not field[len(name) + 1:].isascii() or
                not field[len(name) + 1:].isdecimal()
                for name, field in zip(names, fields[2:])) or
            int(fields[2][11:]) < 2000):
        raise AssertionError(f"idle observation failed: {result.stdout!r} {result.stderr!r}")


def validate_layout_cold(result, kind):
    try:
        lines = result.stdout.decode("ascii").splitlines()
        phases = ("open", "replay", "read", "close")
        if result.returncode != 0 or len(lines) != len(phases) + 1:
            raise ValueError("expected four successful phase records and process resources")
        names = ("layout", "cut", "phase", "applicable", "elapsed_us", "http_attempts", "status_4xx", "status_5xx", "transport_errors", "request_body_declared_bytes", "response_body_consumed_bytes")
        for line, phase in zip(lines, phases):
            parts = line.split()
            if len(parts) != 12 or parts[0] != "LAYOUT-COLD":
                raise ValueError("invalid phase record")
            fields = dict(item.split("=", 1) for item in parts[1:])
            if tuple(fields) != names or fields["layout"] != kind or fields["cut"] != "3" or fields["phase"] != phase:
                raise ValueError("invalid phase identity")
            applicable = not (kind == "pure" and phase == "replay")
            if fields["applicable"] != str(int(applicable)):
                raise ValueError("incorrect applicability")
            for name in names[4:]:
                if not fields[name].isascii() or not fields[name].isdecimal():
                    raise ValueError("invalid counter")
                if not applicable and int(fields[name]) != 0:
                    raise ValueError("non-applicable phase has observations")
        parts = lines[-1].split()
        counters = ("peak_rss_bytes", "sampled_temp_peak_bytes", "remaining_temp_bytes", "samples")
        if len(parts) != 6 or parts[:2] != ["LAYOUT-COLD-RESOURCES", f"layout={kind}"]:
            raise ValueError("invalid process resource record")
        observed = dict(item.split("=", 1) for item in parts[2:])
        if tuple(observed) != counters or any(not value.isdecimal() for value in observed.values()):
            raise ValueError("invalid process resource counters")
        rss, peak, remaining, samples = (int(observed[name]) for name in counters)
        if rss <= 0 or remaining > peak or samples < 1:
            raise ValueError("inconsistent process resource counters")
    except (ValueError, UnicodeError) as exc:
        raise AssertionError(f"cold observation failed: {result.stdout!r} {result.stderr!r}") from exc


def allocated_temp_bytes(directory):
    total = 0
    for entry in Path(directory).rglob("*"):
        try:
            total += entry.lstat().st_blocks * 512
        except FileNotFoundError:
            # A worker can remove an entry between enumeration and sampling.
            continue
    return total


def cold_resource_worker(binary, prefix, kind):
    # This process waits for only this probe, so RUSAGE_CHILDREN is per probe.
    rss_multiplier = {"darwin": 1, "linux": 1024}[sys.platform]
    args = [os.path.abspath(binary), "layout-cold", prefix, kind]
    with tempfile.TemporaryDirectory(prefix="rockstream-g02-cold-") as directory, \
            tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        env = {"PATH": os.defpath, "ROCKSTREAM_G02_BACKEND": "silo", "TMPDIR": directory}
        peak = samples = 0
        with subprocess.Popen(args, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                              stdout=stdout, stderr=stderr) as child:
            deadline = time.monotonic() + 60
            try:
                while child.poll() is None:
                    peak = max(peak, allocated_temp_bytes(directory))
                    samples += 1
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise subprocess.TimeoutExpired(args, 60)
                    time.sleep(min(0.02, remaining))
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()
        last = allocated_temp_bytes(directory)
        peak = max(peak, last)
        samples += 1
        rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * rss_multiplier
        for file, output in ((stdout, sys.stdout.buffer), (stderr, sys.stderr.buffer)):
            file.seek(0)
            while chunk := file.read(65536):
                output.write(chunk)
        if child.returncode == 0:
            print(f"LAYOUT-COLD-RESOURCES layout={kind} peak_rss_bytes={rss} "
                  f"sampled_temp_peak_bytes={peak} remaining_temp_bytes={last} samples={samples}")
        return child.returncode


def validate_synthetic_baselines(output):
    try:
        records = {}
        for line in output.decode("ascii").splitlines():
            parts = line.split()
            if not parts or parts[0] not in ("SYNTHETIC", "SYNTHETIC-BASELINE"):
                continue
            fields = dict(part.split("=", 1) for part in parts[1:])
            key = (parts[0], fields["layout"])
            if key in records or fields["updates"] != "32":
                raise ValueError("duplicate or invalid record")
            records[key] = fields
        for layout in ("synthetic-delta", "synthetic-history"):
            baseline = records[("SYNTHETIC-BASELINE", layout)]
            complete = records[("SYNTHETIC", layout)]
            for field in ("object_put_calls", "object_get_calls"):
                if not baseline[field].isascii() or not baseline[field].isdecimal() or not complete[field].isascii() or not complete[field].isdecimal():
                    raise ValueError("invalid counters")
                if int(baseline[field]) > int(complete[field]):
                    raise ValueError("baseline exceeds complete run")
                if layout == "synthetic-delta" and int(baseline[field]) == int(complete[field]):
                    raise ValueError("delta recovery controls not excluded")
    except (ValueError, UnicodeError, KeyError) as exc:
        raise AssertionError(f"invalid synthetic baseline records: {output!r}") from exc


def ordered_fields(line, tag, keys):
    parts = line.split()
    fields = dict(part.split("=", 1) for part in parts[1:])
    if len(parts) != len(keys) + 1 or parts[0] != tag or tuple(fields) != keys:
        raise ValueError("invalid evidence record")
    return fields


def unsigned_counter(value):
    if not value.isascii() or not value.isdecimal() or len(value) > 20:
        raise ValueError("invalid unsigned counter")
    counter = int(value)
    if not 0 <= counter <= 2**64 - 1 or str(counter) != value:
        raise ValueError("noncanonical or out-of-range counter")
    return counter


def validate_paired_http(lines, kind, phases, required_class):
    classes = ("get", "head", "list", "put", "delete", "copy", "block", "blocklist", "other")
    if len(lines) != len(phases) * len(classes):
        raise ValueError("missing or extra HTTP phase record")
    keys = ("layout", "phase", "class", "attempts", "request_body_declared_bytes", "status_2xx",
            "status_4xx", "status_5xx", "status_other", "transport_errors",
            "response_content_length_advertised_bytes", "response_body_consumed_bytes",
            "response_body_errors", "response_body_incomplete", "response_length_unknown",
            "blob_batch_requests", "blob_batch_delete_parts",
            "blob_batch_response_parts_validated", "blob_batch_response_2xx_parts_validated",
            "blob_batch_response_validation_errors")
    for line, (phase, cls) in zip(lines, ((p, c) for p in phases for c in classes)):
        fields = ordered_fields(line, "PAIRED-HTTP", keys)
        if (fields["layout"], fields["phase"], fields["class"]) != (kind, phase, cls):
            raise ValueError("invalid HTTP phase or class")
        counters = {key: unsigned_counter(fields[key]) for key in keys[3:]}
        if counters["response_body_errors"] or counters["response_body_incomplete"]:
            raise ValueError("HTTP response body did not settle")
        if any(counters[field] for field in BLOB_BATCH_COUNTERS):
            raise ValueError("unexpected Blob Batch activity in paired Silo workload")
        if cls == required_class and counters["attempts"] == 0:
            raise ValueError("required HTTP activity missing from phase")
        if cls == required_class == "put":
            # Count only direct publications, independent of SlateDB's internal PUTs.
            min_puts = 32
            min_bytes = sum(len(str(cut)) for cut in range(1, 33))
            if kind == "delta":
                # Each cut adds a one-byte delta and a colon in its root body.
                # Cuts 9–32 carry a 36-byte UUID. Each checkpoint adds its own root PUT.
                min_puts += 32 + 3
                min_bytes += 32 + 32 + 24 * 36
                min_bytes += sum(len(str(cut)) + 1 + 36 for cut in (8, 16, 24))
            if not (counters["attempts"] >= counters["status_2xx"] >= min_puts
                    and counters["request_body_declared_bytes"] >= min_bytes):
                raise ValueError("write phase has fewer PUTs or bytes than direct publications require")


def validate_paired_write(result, kind):
    try:
        if result.returncode != 0:
            raise ValueError("paired writer failed")
        lines = [line for line in result.stdout.decode("ascii").splitlines()
                 if line.startswith("PAIRED-")]
        keys = ("layout", "published", "retained", "checkpoints", "elapsed_us")
        fields = ordered_fields(lines[0], "PAIRED-WRITE", keys)
        checkpoints = {"delta": "8,16,24", "history": "none"}[kind]
        expected = (kind, "32", "32", checkpoints)
        if tuple(fields[key] for key in keys[:-1]) != expected:
            raise ValueError("incorrect writer cuts or checkpoints")
        if unsigned_counter(fields["elapsed_us"]) == 0:
            raise ValueError("missing writer elapsed time")
        validate_paired_http(lines[1:], kind, ("write",), "put")
    except (IndexError, ValueError, UnicodeError, KeyError) as exc:
        raise AssertionError(f"invalid paired write: {result.stdout!r} {result.stderr!r}") from exc


def validate_paired_read(result, kind):
    try:
        if result.returncode != 0:
            raise ValueError("paired read failed")
        lines = result.stdout.decode("ascii").splitlines()
        keys = ("layout", "root", "retained", "queries", "elapsed_us", "object_get_calls", "object_get_success", "advertised_get_bytes", "object_put_calls", "list_calls", "delete_stream_calls", "copy_calls", "multipart_starts")
        fields = ordered_fields(lines[0], "PAIRED-READ", keys)
        if (fields["layout"], fields["root"], fields["retained"], fields["queries"]) != (kind, "32", "32", "4"):
            raise ValueError("wrong workload")
        for key in keys[4:]:
            unsigned_counter(fields[key])
        validate_paired_http(lines[1:], kind, ("preflight", "read"), "get")
    except (IndexError, ValueError, UnicodeError, KeyError) as exc:
        raise AssertionError(f"invalid paired read: {result.stdout!r} {result.stderr!r}") from exc


def slate_recovery(binary):
    env = silo_environment()

    def kill_at_ready(mode, prefix):
        process = subprocess.Popen([binary, mode, prefix], stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
        line = None
        stderr = b""
        try:
            line, stderr = wait_for_ready(process, 60)
        finally:
            process.kill()
            _, remaining_stderr = process.communicate(timeout=10)
            stderr += remaining_stderr
        if line != b"READY\n":
            raise RuntimeError(f"{mode} failed to reach its crash boundary: {line!r} {stderr!r}")
        expect(process.returncode, -9, f"{mode} SIGKILL")

    def recover(prefix, mode="recover"):
        return subprocess.run([binary, mode, prefix], capture_output=True, timeout=60, env=env)

    faults = recover("durable-input-faults", "durable-input-check")
    expect(
        (faults.returncode, faults.stdout),
        (0, b"DURABLE-INPUT-FAULTS delivered=4 lost-response-root-advance=pass\n"),
        f"durable input fault checks: {faults.stderr!r}",
    )
    kill_at_ready("durable-input-crash", "durable-input-crash")
    accepted = recover("durable-input-crash", "durable-input-recover")
    expect(
        (accepted.returncode, accepted.stdout),
        (0, b"INPUT-RECOVERED head=2 retry=position-0\n"),
        f"durable accepted-input recovery after root advance: {accepted.stderr!r}",
    )

    kill_at_ready("publish", "crash-after-publish")
    result = recover("crash-after-publish")
    expect((result.returncode, result.stdout), (0, b"RECOVERED\n"), f"post-publish recovery: {result.stderr!r}")
    kill_at_ready("publish", "crash-after-apply")
    kill_at_ready("apply-and-wait", "crash-after-apply")
    result = recover("crash-after-apply")
    expect((result.returncode, result.stdout), (0, b"RECOVERED\n"), f"post-apply recovery: {result.stderr!r}")
    mutant = recover("crash-after-apply", "recover-reapply")
    expect_negative(mutant, b"negative-control: double-apply count mismatch", "double-apply negative control was not detected")
    kill_at_ready("publish-corrupt", "corrupt-delta")
    corrupt = recover("corrupt-delta")
    if corrupt.returncode == 0 or b"delta digest mismatch" not in corrupt.stderr:
        raise AssertionError(f"corrupt committed delta was not rejected: {corrupt.stderr!r}")
    kill_at_ready("publish", "checkpoint-registration")
    kill_at_ready("apply-and-wait", "checkpoint-registration")
    result = recover("checkpoint-registration", "checkpoint")
    expect((result.returncode, result.stdout), (0, b"CHECKPOINTED\n"), f"checkpoint: {result.stderr!r}")
    for prefix in ("split-good", "split-bad"):
        kill_at_ready("publish", prefix)
        kill_at_ready("split-apply", prefix)
    result = recover("split-good", "takeover")
    expect((result.returncode, result.stdout), (0, b"RECOVERED\n"), f"split takeover: {result.stderr!r}")
    mutant = recover("split-bad", "takeover-bad")
    expect_negative(mutant, b"negative-control: dirty takeover count mismatch", "dirty-instance negative control was not detected")
    comparison = recover("w1g", "w1g")
    if comparison.returncode != 0 or not comparison.stdout.startswith(b"W1G-COMPARED "):
        raise AssertionError(f"W1-G layouts failed: {comparison.stdout!r} {comparison.stderr!r}")
    print(comparison.stdout.decode().strip())
    for prefix in ("layout-compare-a", "layout-compare-b"):
        layouts = recover(prefix, "layout-compare")
        expect((layouts.returncode, layouts.stdout), (0, b"LAYOUT-COMPARED\n"),
               f"layout comparison for {prefix}: {layouts.stderr!r}")
    prepared = recover("layout-idle", "layout-prepare")
    expect((prepared.returncode, prepared.stdout), (0, b"LAYOUT-PREPARED\n"),
           f"idle preparation: {prepared.stderr!r}")
    for kind in ("pure", "hybrid"):
        idle = subprocess.run([binary, "layout-idle", "layout-idle", kind],
                              capture_output=True, timeout=60, env=env)
        validate_layout_idle(idle, kind)
        print(idle.stdout.decode().strip())
    prepared = recover("layout-cold", "layout-prepare")
    expect((prepared.returncode, prepared.stdout), (0, b"LAYOUT-PREPARED\n"),
           f"cold preparation: {prepared.stderr!r}")
    for kind in ("pure", "hybrid"):
        cold = subprocess.run([sys.executable, __file__, "--cold-resource-worker", binary, "layout-cold", kind],
                              capture_output=True, timeout=65)
        validate_layout_cold(cold, kind)
        print(cold.stdout.decode().strip())
    group = recover("group", "group")
    expect((group.returncode, group.stdout), (0, b"GROUP-COMMIT\n"), f"group commit: {group.stderr!r}")
    serialized = recover("serialized", "serialized")
    validate_serialized(serialized)
    print(serialized.stdout.decode().strip())
    run_freshness(binary, env)
    overlay = recover("overlay", "overlay")
    expect((overlay.returncode, overlay.stdout), (0, b"OVERLAY-CHECKPOINT\n"),
           f"overlay registration: {overlay.stderr!r}")
    exact_parent = recover("exact-parent", "exact-parent")
    expect((exact_parent.returncode, exact_parent.stdout), (0, b"EXACT-PARENT\n"),
           f"exact-parent recovery: {exact_parent.stderr!r}")
    expect_probe_isolation()
    for stage, visible in (("pre", 2), ("post", 3), ("mid", 3)):
        prefix = f"hybrid-w1g-{stage}"
        kill_mode = f"w1g-hybrid-{stage}-crash"
        recover_mode = f"w1g-hybrid-{stage}-recover"
        for mode in (kill_mode, recover_mode):
            azure = subprocess.run([binary, mode, prefix], capture_output=True, timeout=10,
                                   env={"ROCKSTREAM_G02_BACKEND": "azure"})
            expect_negative(azure, b"hybrid W1-G crash diagnostic is local-only",
                            f"hybrid W1-G mode {mode} was admitted on Azure")
        kill_at_ready(kill_mode, prefix)
        if stage != "mid":
            wrong_phase = "post" if stage == "pre" else "pre"
            mutant = recover(prefix, f"w1g-hybrid-{wrong_phase}-recover")
            expect_negative(mutant, b"wrong published hybrid W1-G cut after crash",
                            f"hybrid W1-G {stage} recovery accepted the wrong publication")
        recovered = recover(prefix, recover_mode)
        marker = f"HYBRID-W1G-RECOVERED visible={visible} progressed=4 retained=4\n".encode()
        expect((recovered.returncode, recovered.stdout), (0, marker),
               f"hybrid W1-G {stage} recovery: {recovered.stderr!r}")
    kill_at_ready("w1g-crash", "w1g-crash-bad")
    mutant = recover("w1g-crash-bad", "w1g-recover-bad")
    expect_negative(mutant, b"negative-control: dirty checkpoint baseline mismatch", "W1-G dirty-instance negative control was not detected")
    for prefix in ("history-crash", "history-crash-bad"):
        kill_at_ready("w1g-root-crash", prefix)
    recovered = recover("history-crash", "w1g-history-recover")
    expect((recovered.returncode, recovered.stdout), (0, b"HISTORY-RECOVERED\n"), f"history recovery: {recovered.stderr!r}")
    mutant = recover("history-crash-bad", "w1g-history-bad")
    expect_negative(mutant, b"negative-control: missing history replay", "history replay negative control was not detected")
    kill_at_ready("layout-pure-w1g-pre", "pure-w1g-before-cas")
    mutant = recover("pure-w1g-before-cas", "layout-pure-w1g-pre-bad")
    expect_negative(mutant, b"negative-control: unpublished W1-G history became visible",
                    "pure W1-G recovery did not detect bypass of the publication root")
    recovered = recover("pure-w1g-before-cas", "layout-pure-w1g-pre-recover")
    expect((recovered.returncode, recovered.stdout), (0, b"PURE-W1G-RECOVERED visible=2 progressed=4 retained=4\n"),
           f"pure W1-G pre-CAS recovery: {recovered.stderr!r}")
    kill_at_ready("layout-pure-w1g-post", "pure-w1g-after-cas")
    mutant = recover("pure-w1g-after-cas", "layout-pure-w1g-pre-recover")
    expect_negative(mutant, b"wrong published W1-G cut after crash",
                    "pure W1-G post-CAS recovery accepted the prior cut")
    recovered = recover("pure-w1g-after-cas", "layout-pure-w1g-post-recover")
    expect((recovered.returncode, recovered.stdout), (0, b"PURE-W1G-RECOVERED visible=3 progressed=4 retained=4\n"),
           f"pure W1-G post-CAS recovery: {recovered.stderr!r}")
    kill_at_ready("pure-crash-pre", "pure-crash-before-cas")
    mutant = recover("pure-crash-before-cas", "pure-crash-pre-bad")
    expect_negative(mutant, b"negative-control: unpublished history became visible",
                    "unpublished staged value was not detected")
    recovered = recover("pure-crash-before-cas", "pure-crash-pre-recover")
    expect((recovered.returncode, recovered.stdout), (0, b"PURE-HISTORY-RECOVERED visible=26 progressed=28\n"),
           f"pure pre-CAS recovery: {recovered.stderr!r}")
    kill_at_ready("pure-crash-post", "pure-crash-after-cas")
    mutant = recover("pure-crash-after-cas", "pure-crash-pre-recover")
    expect_negative(mutant, b"wrong published cut after crash",
                    "post-CAS recovery accepted the prior cut")
    recovered = recover("pure-crash-after-cas", "pure-crash-post-recover")
    expect((recovered.returncode, recovered.stdout), (0, b"PURE-HISTORY-RECOVERED visible=27 progressed=28\n"),
           f"pure post-CAS recovery: {recovered.stderr!r}")
    synthetic_outputs = []
    for kind in ("delta", "history"):
        writer = subprocess.run([binary, "synthetic-paired-write", "unused", kind],
                                capture_output=True, timeout=60, env=env)
        validate_paired_write(writer, kind)
        expect_http_metrics(writer.stdout)
        synthetic_outputs.append(writer.stdout)
    validate_synthetic_baselines(b"".join(synthetic_outputs))
    for output in synthetic_outputs:
        print(output.decode().strip())
    for kind in ("delta", "history"):
        paired = subprocess.run([binary, "synthetic-paired-read", "unused", kind],
                                capture_output=True, timeout=60, env=env)
        validate_paired_read(paired, kind)
        print(paired.stdout.decode().strip())
    for prefix in ("replay-good", "replay-bad"):
        kill_at_ready("replay-crash", prefix)
    resumed = recover("replay-good", "replay-resume")
    expect((resumed.returncode, resumed.stdout), (0, b"REPLAY-RECOVERED\n"),
           f"writable replay recovery: {resumed.stderr!r}")
    mutant = recover("replay-bad", "replay-resume-bad")
    expect_negative(mutant, b"negative-control: replayed increments produced 35 instead of 32",
                    "double replay negative control was not detected")


def main():
    started = False
    postgres_name = None
    postgres_source_evidence = None
    try:
        subprocess.run(["docker", "run", "-d", "--rm", "--name", NAME,
                        "-p", f"127.0.0.1:{PORT}:9000", "-e", f"MINIO_ROOT_USER={USER}",
                        "-e", f"MINIO_ROOT_PASSWORD={PASSWORD}", IMAGE, "server", "/data"],
                       check=True, stdout=subprocess.DEVNULL, env=silo_environment())
        started = True
        for attempt in range(30):
            try:
                connection = http.client.HTTPConnection("127.0.0.1", PORT, timeout=1)
                connection.request("GET", "/minio/health/cluster")
                response = connection.getresponse()
                ready = response.status == 200
                connection.close()
                if ready:
                    break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("Silo cluster did not become ready after 30 attempts")

        bucket = request("PUT")
        expect(bucket[0], 200, f"create bucket: {bucket[2]!r}")
        first = request("PUT", "/root", "first", "If-None-Match: *")
        expect(first[0], 200, "create-if-absent")
        expect(request("PUT", "/root", "duplicate", "If-None-Match: *")[0], 412, "duplicate create")
        expect(request("GET", "/root")[2], b"first", "read after create")
        second = request("PUT", "/root", "second", f"If-Match: {first[1]}")
        expect(second[0], 200, "matching update")
        expect(request("PUT", "/root", "stale", f"If-Match: {first[1]}")[0], 412, "stale update")
        expect(request("GET", "/root")[2], b"second", "read after update")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            writes = list(pool.map(lambda value: request("PUT", "/root", value, f"If-Match: {second[1]}"),
                                   ["racer-a", "racer-b"]))
        expect(sorted(result[0] for result in writes), [200, 412], "concurrent expected-parent updates")
        current = request("GET", "/root")
        if current[2] not in (b"racer-a", b"racer-b"):
            raise AssertionError(f"unexpected winning value: {current[2]!r}")
        expect(current[1], next(result[1] for result in writes if result[0] == 200), "current version")
        transport_reconciliation()
        if len(sys.argv) == 2:
            slate_recovery(sys.argv[1])
            cli_bucket = "g2-cli-smoke"
            created = request("PUT", base=f"http://127.0.0.1:{PORT}/{cli_bucket}")
            expect(created[0], 200, "create isolated CLI bucket")
            cli_env = silo_environment()
            cli_env.update(ROCKSTREAM_SILO_ISOLATED="1", ROCKSTREAM_SILO_PORT=str(PORT),
                           ROCKSTREAM_SILO_BUCKET=cli_bucket)
            cli_result = subprocess.run(["cargo", "test", "-p", "rock-cli", "--locked", "--test", "local_quickstart",
                                         "silo_w1g_accepts_publishes_and_recovers", "--", "--ignored", "--exact"],
                                        timeout=460, env=cli_env, capture_output=True)
            validate_cli_smoke_result(cli_result)
            list_bucket = "g2-cli-list-contract"
            list_base = f"http://127.0.0.1:{PORT}/{list_bucket}"
            created = request("PUT", base=list_base)
            expect(created[0], 200, "create isolated CLI list-contract bucket")
            for object_id in range(1_001):
                key = f"/ms147-v1/list-contract/compacted/{object_id:026X}.sst"
                uploaded = request("PUT", key, b"x", base=list_base)
                expect(uploaded[0], 200, f"seed list-contract object {object_id}")
            cli_env["ROCKSTREAM_SILO_BUCKET"] = list_bucket
            list_test = "native::recovery_dispatch::tests::pinned_silo_list_metadata_passes_the_budgeted_connector"
            list_result = subprocess.run(
                ["cargo", "test", "-p", "rock-cli", "--locked", list_test, "--", "--ignored", "--exact"],
                timeout=460, env=cli_env, capture_output=True,
            )
            validate_cli_smoke_result(list_result, list_test)
            crash_bucket = "g2-cli-crash"
            created = request("PUT", base=f"http://127.0.0.1:{PORT}/{crash_bucket}")
            expect(created[0], 200, "create isolated CLI crash bucket")
            cli_env["ROCKSTREAM_SILO_BUCKET"] = crash_bucket
            crash_test = "silo_w1g_recovers_accepted_input_after_sigkill_before_publication"
            crash_result = subprocess.run(["cargo", "test", "-p", "rock-cli", "--locked", "--features",
                                           "test-publication-gate", "--test", "local_quickstart", crash_test,
                                           "--", "--ignored", "--exact"],
                                          timeout=460, env=cli_env, capture_output=True)
            validate_cli_smoke_result(crash_result, crash_test)
            postgres_name, postgres_port = start_postgres()
            postgres_bucket = "g2-cli-postgres-" + uuid.uuid4().hex[:12]
            created = request("PUT", base=f"http://127.0.0.1:{PORT}/{postgres_bucket}")
            expect(created[0], 200, "create isolated PostgreSQL CDC Silo bucket")
            cli_env["ROCKSTREAM_SILO_BUCKET"] = postgres_bucket
            cli_env["ROCKSTREAM_TEST_POSTGRES_SOURCE_URL"] = (
                f"postgresql://postgres:{POSTGRES_PASSWORD}@127.0.0.1:{postgres_port}/postgres?sslmode=disable"
            )
            cdc_test = "silo_postgres_w1g_replays_accepted_transaction_before_feedback"
            cdc_result = subprocess.run(
                ["cargo", "test", "-p", "rock-cli", "--locked", "--features",
                 "test-publication-gate", "--test", "local_quickstart", cdc_test,
                 "--", "--show-output", "--ignored", "--exact"],
                timeout=460, env=cli_env, capture_output=True,
            )
            validate_cli_smoke_result(cdc_result, cdc_test)
            evidence_lines = [line for line in cdc_result.stdout.decode("utf-8").splitlines()
                              if line.startswith("MS100_SOURCE_EVIDENCE ")]
            if len(evidence_lines) != 1:
                raise AssertionError("PostgreSQL Silo test did not emit one sanitized evidence line")
            postgres_source_evidence = evidence_lines[0]
        elif len(sys.argv) > 2:
            raise ValueError("usage: silo_smoke.py [slate-probe-binary]")
        print(json.dumps({"result": "pass", "image": IMAGE,
                          "slatedb_recovery": "pass" if len(sys.argv) == 2 else "not run",
                          "cli_silo_w1g": "pass" if len(sys.argv) == 2 else "not run",
                          "budgeted_dispatch_list_pagination": "pass" if len(sys.argv) == 2 else "not run",
                          "cli_silo_pending_crash": "pass" if len(sys.argv) == 2 else "not run",
                          "postgres_silo_w1g_replay": "pass" if len(sys.argv) == 2 else "not run",
                          "postgres_source_evidence": postgres_source_evidence,
                          "lost_response_transport": "pass",
                          "scope": "local smoke only; not G0.2 qualification",
                          "sample_ms": {"create": first[3], "matching_update": second[3],
                                        "concurrent_updates": [r[3] for r in writes], "read": current[3]}}, indent=2))
    except BaseException:
        if postgres_name is not None:
            report_postgres_logs(postgres_name)
        raise
    finally:
        if postgres_name is not None:
            subprocess.run(["docker", "stop", postgres_name], check=True,
                           stdout=subprocess.DEVNULL, env=silo_environment())
        if started:
            subprocess.run(["docker", "stop", NAME], check=True, stdout=subprocess.DEVNULL,
                           env=silo_environment())


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--cold-resource-worker":
        sys.exit(cold_resource_worker(*sys.argv[2:]))
    main()
