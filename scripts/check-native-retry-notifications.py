"""Exercise SlateDB Admin manifest-read retries on disposable object storage."""
import argparse
import importlib.util
import json
import os
import select
import signal
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import native_silo

SPEC = importlib.util.spec_from_file_location("overlap", Path(__file__).with_name("check-native-overlap.py"))
overlap = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(overlap)
base = overlap.base


class FaultBucket(native_silo.Bucket):
    def __init__(self, *args, **kwargs):
        self.capture_lock = threading.Lock()
        self.records = []
        self.capture_overflow = False
        self.armed = False
        self.failures = 0
        self.persistent = False
        self.target = None
        self.done_admin = False
        super().__init__(*args, **kwargs)

    def arm_admin(self, mode):
        with self.capture_lock:
            self.records = []
            self.capture_overflow = False
            self.armed = True
            self.failures = 0
            self.persistent = mode == "persistent"
            self.inject_enabled = mode != "none"
            self.target = None
            self.done_admin = False

    def disarm(self):
        with self.capture_lock:
            self.armed = False
            if self.capture_overflow:
                raise AssertionError("Admin capture exceeded 64 requests")
            return sorted(self.records, key=lambda entry: entry["ordinal"])

    def _exchange(self, method, path, headers, body):
        url = urlsplit(path)
        key = unquote(url.path).lstrip("/").partition("/")[2]
        with self.capture_lock:
            capture = self.armed and not self.done_admin
            if capture and len(self.records) >= 64:
                self.capture_overflow = True
                capture = False
            ordinal = len(self.records) + 1
            target = capture and method == "GET" and "/manifest/" in key and key.endswith(".manifest")
            if target and self.target is None:
                self.target = key
            target = target and key == self.target
            inject = target and self.inject_enabled and (self.persistent or self.failures == 0)
            if inject:
                self.failures += 1
            if capture:
                entry = {"ordinal": ordinal, "method": method, "path": path,
                         "target": target, "status": None}
                self.records.append(entry)
        response = (503, [], b"") if inject else super()._exchange(method, path, headers, body)
        if capture:
            with self.capture_lock:
                entry["status"] = None if response is None else response[0]
                if target and response is not None and 200 <= response[0] < 300:
                    self.done_admin = True
        return response


def validate_records(records, mode):
    targets = [record for record in records if record["target"]]
    if mode == "none":
        if len(targets) != 1 or targets[0]["status"] != 200:
            raise AssertionError(f"expected one successful manifest GET: {records}")
    elif len(targets) < 2 or targets[0]["status"] != 503:
        raise AssertionError(f"Admin retry was not demonstrated: {records}")
    if len({record["path"] for record in targets}) != 1:
        raise AssertionError("manifest retry changed target")
    if mode == "persistent":
        if any(record["status"] != 503 for record in targets):
            raise AssertionError("persistent fault did not cover every manifest attempt")
    elif mode == "transient" and (targets[-1]["status"] not in (200, 206) or any(record["status"] != 503 for record in targets[:-1])):
        raise AssertionError("transient manifest retry did not recover")
    prior = [record for record in records if record["ordinal"] < targets[0]["ordinal"]]
    inventory = []
    discovery = []
    for record in prior:
        url = urlsplit(record["path"])
        key = unquote(url.path).lstrip("/").partition("/")[2]
        if record["method"] == "GET" and not key and record["status"] == 200:
            prefixes = parse_qs(url.query).get("prefix", [])
            (discovery if any("/manifest" in prefix for prefix in prefixes) else inventory).append(record)
    if not inventory or not discovery:
        raise AssertionError(f"missing distinct inventory and manifest discovery: {records}")
    if inventory[0]["ordinal"] >= discovery[0]["ordinal"]:
        raise AssertionError("manifest discovery preceded inventory")
    if any(record["method"] in ("PUT", "POST", "DELETE") for record in records):
        raise AssertionError("writer mutated objects before Admin read completed")
    return targets


def expect_results(run, ask, cut):
    base.equal(ask()["ready"], cut)
    overlap.verify(run, ask, cut)


def validate_terminal(returncode, output, error, elapsed):
    if (returncode != 1 or output or "Authority::open deadline" not in error
            or not 11 <= elapsed <= 16):
        raise AssertionError(f"persistent failure did not reach the open deadline: {returncode}, {elapsed}, {output!r}, {error!r}")



class Run(overlap.Run):
    @contextmanager
    def worker(self, mode, fault=None, exclusive=True, diagnostics=subprocess.PIPE,
               output=subprocess.PIPE):
        with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
            env = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_NATIVE_RESULTS": "5",
                   "ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS": "confirmed"}
            if not mode.startswith("inspect"):
                env["ROCKSTREAM_PG_SOCKET"] = str(self.root)
            if exclusive:
                env["ROCKSTREAM_NATIVE_EXCLUSIVE"] = "confirmed"
            if fault:
                env["ROCKSTREAM_NATIVE_FAULT"] = fault
            cmd = [str(self.binary), "native", mode, str(self.bucket.port), self.bucket.name]
            with subprocess.Popen(cmd, cwd=scratch, env=env, text=True, stdin=subprocess.PIPE,
                                  stdout=output, stderr=diagnostics) as child:
                try:
                    yield child
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=5)
                    if child.returncode and child.stderr and not child.stderr.closed:
                        print(child.stderr.read(4096), end="")


def validate_counter(value, mode, attempts):
    expected = 0 if mode == "none" else 1
    base.equal(attempts, expected + 1)
    base.equal(value, {"scheduled_object": expected, "scheduled_multipart": 0})


@contextmanager
def full_diagnostics(enabled):
    if not enabled:
        yield subprocess.PIPE
        return
    read_fd, write_fd = os.pipe()
    os.set_blocking(write_fd, False)
    written = 0
    try:
        while written < 4 * 1024 * 1024:
            try:
                written += os.write(write_fd, b"X" * 4096)
            except BlockingIOError:
                break
        else:
            raise AssertionError("stderr pipe did not fill within bound")
        if written == 0 or select.select([], [write_fd], [], 0)[1]:
            raise AssertionError("stderr pipe was not full")
        os.set_blocking(write_fd, True)
        if not os.get_blocking(write_fd):
            raise AssertionError("stderr pipe was not blocking")
        yield write_fd
    finally:
        os.close(write_fd)
        contents = bytearray()
        while chunk := os.read(read_fd, 65536):
            contents.extend(chunk)
        os.close(read_fd)
        if contents != b"X" * written:
            raise AssertionError("worker wrote unexpected diagnostic bytes")
        print(json.dumps({"stderr_full_prefill_bytes": written,
                          "stderr_additional_bytes": 0}), flush=True)

def run_case(binary, store, mode):
    persistent = mode == "persistent"
    with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
          base.postgres(Path(name)) as (sql, _)):
        run = Run(binary, Path(name), sql, bucket)
        with run.process("init") as (ask, _):
            ready = ask()
            cut = run.seed()
            base.equal(ready, {"ready": cut})
            cut = run.change("UPDATE orders SET amount=11 WHERE order_id=101;")
            base.drain(sql, cut)
            overlap.verify(run, ask, cut)
        expected = base.oracle(sql, cut)
        run.inspect(expected)
        before_objects = bucket.inventory()
        before_feedback = base.confirmed(sql)
        base.equal(before_feedback, cut)
        bucket.arm_admin(mode)
        counter = None
        start = time.monotonic()
        with full_diagnostics(mode == "transient") as diagnostics, run.worker("resume", diagnostics=diagnostics) as child:
            if persistent:
                output, error = child.communicate("", timeout=18)
                elapsed = time.monotonic() - start
                validate_terminal(child.returncode, output, error, elapsed)
            else:
                def ask(command=None):
                    if command:
                        print(command, file=child.stdin, flush=True)
                    return json.loads(base.line(child.stdout))
                base.equal(ask()["ready"], cut)
                counter = ask("stats")["retry_notifications"]
                overlap.verify(run, ask, cut)
                print("quit", file=child.stdin, flush=True)
                output, error = child.communicate(timeout=20)
                if child.returncode != 0 or output:
                    raise AssertionError(f"transient recovery failed: {child.returncode}, {output!r}, {error!r}")
                elapsed = time.monotonic() - start
        # Include requests already in flight at exit before freezing the evidence.
        run.drain()
        base.equal(bucket.active(), 0)
        records = bucket.disarm()
        targets = validate_records(records, mode)
        if not persistent:
            validate_counter(counter, mode, len(targets))
        base.equal(base.confirmed(sql), cut)
        if persistent:
            base.equal(bucket.inventory(), before_objects)
        run.inspect(expected)
        with run.process() as (ask, _):
            expect_results(run, ask, cut)
            next_cut = run.change("UPDATE orders SET amount=12 WHERE order_id=101;")
            base.drain(sql, next_cut)
            overlap.verify(run, ask, next_cut)
        print(json.dumps({"mode": mode, "counter": counter,
                          "counter_limit": "terminal process count unavailable" if persistent else None,
                          "elapsed_seconds": elapsed,
                          "target_attempts": len(targets), "records": records,
                          "confirmed_cut": cut, "next_cut": next_cut,
                          "terminal_error": error if persistent else None,
                          "outstanding_after_drain": bucket.active()}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    binary = parser.parse_args().binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, base.timeout)
    original = native_silo.Bucket
    native_silo.Bucket = FaultBucket
    try:
        with native_silo.silo() as store:
            run_case(binary, store, "none")
            run_case(binary, store, "transient")
            run_case(binary, store, "persistent")
    finally:
        native_silo.Bucket = original
    print("Admin retry notification controls passed")


if __name__ == "__main__":
    main()
