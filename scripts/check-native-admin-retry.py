"""Exercise SlateDB Admin manifest-read retries on disposable object storage."""
import argparse
import importlib.util
import json
import signal
import tempfile
import threading
import time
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
        self.armed = False
        self.failures = 0
        self.persistent = False
        self.target = None
        self.done_admin = False
        super().__init__(*args, **kwargs)

    def arm_admin(self, persistent):
        with self.capture_lock:
            self.records = []
            self.armed = True
            self.failures = 0
            self.persistent = persistent
            self.target = None
            self.done_admin = False

    def disarm(self):
        with self.capture_lock:
            self.armed = False
            return sorted(self.records, key=lambda entry: entry["ordinal"])

    def _exchange(self, method, path, headers, body):
        url = urlsplit(path)
        key = unquote(url.path).lstrip("/").partition("/")[2]
        with self.capture_lock:
            capture = self.armed and not self.done_admin
            ordinal = len(self.records) + 1
            target = capture and method == "GET" and "/manifest/" in key and key.endswith(".manifest")
            if target and self.target is None:
                self.target = key
            target = target and key == self.target
            inject = target and (self.persistent or self.failures == 0)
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


def validate_records(records, persistent):
    targets = [record for record in records if record["target"]]
    if len(targets) < 2 or targets[0]["status"] != 503:
        raise AssertionError(f"Admin retry was not demonstrated: {records}")
    if len({record["path"] for record in targets}) != 1:
        raise AssertionError("manifest retry changed target")
    if persistent:
        if any(record["status"] != 503 for record in targets):
            raise AssertionError("persistent fault did not cover every manifest attempt")
    elif targets[-1]["status"] not in (200, 206) or any(record["status"] != 503 for record in targets[:-1]):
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


def run_case(binary, store, persistent):
    with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as name,
          base.postgres(Path(name)) as (sql, _)):
        run = overlap.Run(binary, Path(name), sql, bucket)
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
        bucket.arm_admin(persistent)
        start = time.monotonic()
        with run.worker("resume") as child:
            if persistent:
                output, error = child.communicate("", timeout=18)
                elapsed = time.monotonic() - start
                validate_terminal(child.returncode, output, error, elapsed)
            else:
                def ask(command=None):
                    if command:
                        print(command, file=child.stdin, flush=True)
                    return json.loads(base.line(child.stdout))
                expect_results(run, ask, cut)
                print("quit", file=child.stdin, flush=True)
                output, error = child.communicate(timeout=20)
                if child.returncode != 0 or output:
                    raise AssertionError(f"transient recovery failed: {child.returncode}, {output!r}, {error!r}")
                elapsed = time.monotonic() - start
        # Include requests already in flight at exit before freezing the evidence.
        run.drain()
        base.equal(bucket.active(), 0)
        records = bucket.disarm()
        targets = validate_records(records, persistent)
        base.equal(base.confirmed(sql), cut)
        if persistent:
            base.equal(bucket.inventory(), before_objects)
        run.inspect(expected)
        with run.process() as (ask, _):
            expect_results(run, ask, cut)
            next_cut = run.change("UPDATE orders SET amount=12 WHERE order_id=101;")
            base.drain(sql, next_cut)
            overlap.verify(run, ask, next_cut)
        print(json.dumps({"persistent": persistent, "elapsed_seconds": elapsed,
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
            run_case(binary, store, False)
            run_case(binary, store, True)
    finally:
        native_silo.Bucket = original
    print("Admin manifest retry controls passed")


if __name__ == "__main__":
    main()
