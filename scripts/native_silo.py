"""Disposable MS-105 Silo endpoint. Observe real operations outside the worker."""
import select
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
from contextlib import closing, contextmanager
from copy import deepcopy
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "probes/g0-2"))
from silo_smoke import IMAGE, PASSWORD, USER, expect, request


REQUEST_LIMIT = 8192
CONTROL_LIMIT = 120
CLEANUP_RESERVE = 32
PRODUCT_LIMIT = REQUEST_LIMIT - CONTROL_LIMIT
OBJECT_STOP = 768
BYTE_STOP = 48 << 20
ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def fixture_ulid(value=None):
    value = uuid4().int & ((1 << 80) - 1) if value is None else value
    if not 0 <= value < 1 << 128:
        raise ValueError("fixture ULID out of range")
    return "".join(ULID_ALPHABET[(value >> (5 * shift)) & 31] for shift in range(25, -1, -1))


def ulid_timestamp_ms(object_id):
    value = 0
    for char in object_id[:10]:
        value = value * 32 + ULID_ALPHABET.index(char)
    return value


def gc_cutoff_ms(gc, now_ms):
    if not any(job["status"] == "Completed" for job in gc["compactions"]):
        return None
    cutoff = min(
        gc["compaction_low_watermark_ms"],
        gc["newest_l0_ms"],
        now_ms - gc["min_age_ms"],
    )
    return cutoff if cutoff > 0 else None


class RequestBudget:
    """Charge fixture requests before they reach the Silo endpoint."""

    def __init__(
        self,
        request_limit=REQUEST_LIMIT,
        control_limit=CONTROL_LIMIT,
        cleanup_reserve=CLEANUP_RESERVE,
    ):
        if not 0 <= cleanup_reserve <= control_limit <= request_limit:
            raise ValueError("invalid RequestBudget bounds")
        self.lock = threading.Lock()
        self.request_limit = request_limit
        self.control_limit = control_limit
        self.cleanup_reserve = cleanup_reserve
        self.product_limit = request_limit - control_limit
        self.total = 0
        self.product = 0
        self.control = 0
        self.cleanup = 0
        self.refused = 0
        self.product_stopped = False
        self.control_stopped = False

    def product_request(self):
        with self.lock:
            if (
                self.product_stopped
                or self.product >= self.product_limit
                or self.total >= self.request_limit
            ):
                self.product_stopped = True
                self.refused += 1
                return False
            self.product += 1
            self.total += 1
            return True

    def control_request(self, cleanup=False):
        with self.lock:
            ordinary_limit = self.control_limit - self.cleanup_reserve
            if self.total >= self.request_limit or (cleanup and self.cleanup >= self.cleanup_reserve):
                self.refused += 1
                return False
            if not cleanup and (self.control - self.cleanup >= ordinary_limit or self.control_stopped):
                self.control_stopped = True
                self.refused += 1
                return False
            self.control += 1
            self.cleanup += int(cleanup)
            self.total += 1
            return True

    def stats(self):
        with self.lock:
            return {
                "total": self.total,
                "product": self.product,
                "control": self.control,
                "cleanup": self.cleanup,
                "refused": self.refused,
                "product_stopped": self.product_stopped,
                "control_stopped": self.control_stopped,
            }


def object_class(method, key, body):
    """Classify object paths, retaining lists and mixed deletes as shared."""
    if not key and method != "POST":
        return "shared"
    if method == "POST":
        try:
            root = ET.fromstring(body)
        except ET.ParseError:
            return "other/mixed"
        if root.tag.split("}")[-1] != "Delete":
            return "other/mixed"
        targets = []
        for node in root:
            tag = node.tag.split("}")[-1]
            if tag == "Quiet":
                continue
            if tag != "Object" or len(node) != 1 or node[0].tag.split("}")[-1] != "Key" or not node[0].text:
                return "other/mixed"
            targets.append(node[0].text)
        classes = {object_class("DELETE", target, b"") for target in targets}
        return classes.pop() if len(classes) == 1 else "other/mixed"
    if "/wal/" in f"/{key}":
        return "wal"
    if "/compacted/" in f"/{key}":
        return "sst"
    if key.endswith(".manifest"):
        return "manifest"
    if key.endswith(".compactions"):
        return "compaction_metadata"
    return "other/mixed"


@contextmanager
def silo():
    name = "ms105-" + uuid4().hex
    subprocess.run(["docker", "run", "-d", "--rm", "--name", name,
                    "-p", "127.0.0.1::9000", "-e", f"MINIO_ROOT_USER={USER}",
                    "-e", f"MINIO_ROOT_PASSWORD={PASSWORD}", IMAGE, "server", "/data"],
                   check=True, stdout=subprocess.DEVNULL, timeout=90)
    try:
        address = subprocess.check_output(["docker", "port", name, "9000/tcp"],
                                          text=True, timeout=10).strip()
        host, port = address.split(":")
        expect(host, "127.0.0.1", "Silo bind address")
        for _ in range(30):
            try:
                with closing(HTTPConnection(host, int(port), timeout=1)) as conn:
                    conn.request("GET", "/minio/health/cluster")
                    if conn.getresponse().status == 200:
                        break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("Silo unready")
        yield Store(int(port))
    finally:
        subprocess.run(["docker", "stop", name], check=True, stdout=subprocess.DEVNULL, timeout=30)


class Store:
    def __init__(self, port, attestation=None):
        self.port = port
        self.attestation = attestation

    @contextmanager
    def bucket(self, request_limit=REQUEST_LIMIT, cleanup_reserve=CLEANUP_RESERVE, *,
               predecessor=None, profile=None):
        b = Bucket(
            self.port,
            self.attestation,
            request_limit=request_limit,
            cleanup_reserve=cleanup_reserve,
            predecessor=predecessor,
            profile=profile,
        )
        try:
            yield b
        finally:
            b.stop()

    @contextmanager
    def copy(self, source):
        with self.bucket() as b:
            original = source.inventory()
            for key in original:
                status, _, data, _ = b.control_request(
                    "PUT", "/" + key,
                    condition=f"x-amz-copy-source: /{source.name}/{key}",
                )
                expect(status, 200, "Silo COPY")
                expect(ET.fromstring(data).tag.split("}")[-1], "CopyObjectResult", "COPY response")
            expect(b.inventory(), original, "copied bucket")
            b.objects.update(original)
            b.counts.update(peak_count=len(original), peak_bytes=sum(original.values()))
            yield b


class Proxy(ThreadingHTTPServer):
    # server_close joins every accepted request, including requests from a dead client.
    daemon_threads = False
    request_queue_size = 128

    def __init__(self, bucket):
        self.idle = []
        super().__init__(("127.0.0.1", 0), Handler)
        self.bucket = bucket
        self.slots = threading.BoundedSemaphore(32)

    def server_close(self):
        super().server_close()
        while self.idle:
            self.idle.pop()[1].close()

    def process_request(self, sock, address):
        self.slots.acquire()
        super().process_request(sock, address)

    def process_request_thread(self, sock, address):
        try:
            super().process_request_thread(sock, address)
        finally:
            self.slots.release()


class CountedStream:
    """Count bytes delivered by the buffered HTTP stream, not physical TCP bytes."""
    def __init__(self, stream):
        self.stream = stream
        self.bytes = 0
        self.failed = False

    def read(self, *args):
        try:
            data = self.stream.read(*args)
        except OSError:
            self.failed = True
            raise
        self.bytes += len(data)
        return data

    def readline(self, *args):
        try:
            data = self.stream.readline(*args)
        except OSError:
            self.failed = True
            raise
        self.bytes += len(data)
        return data

    def write(self, data):
        try:
            written = self.stream.write(data)
        except OSError:
            self.failed = True
            raise
        if written != len(data):
            self.failed = True
            raise OSError("partial HTTP write")
        self.bytes += written
        return written

    def flush(self):
        try:
            return self.stream.flush()
        except OSError:
            self.failed = True
            raise


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_message(self, *_):
        pass

    def handle_one_request(self):
        original_read, original_write = self.rfile, self.wfile
        incoming, outgoing = CountedStream(original_read), CountedStream(original_write)
        self.rfile, self.wfile = incoming, outgoing
        self.command = None
        self.read_start = None
        self.read_status = None
        self.read_detail = None
        self.wire_finished = False
        self._product_charged = self.server.bucket.request_budget.product_request()
        with self.server.bucket.lock:
            self.server.bucket.wire_handler_iterations += 1
            if not self._product_charged:
                self.server.bucket.error = AssertionError("Silo product request budget")
        try:
            if not self._product_charged:
                self.close_connection = True
                return
            super().handle_one_request()
        finally:
            self.rfile, self.wfile = original_read, original_write
            with self.server.bucket.lock:
                b = self.server.bucket
                b.wire_handler_iterations -= 1
                if incoming.bytes or outgoing.bytes or incoming.failed or outgoing.failed:
                    operation = self.command if self.command in ("GET", "HEAD", "DELETE", "POST", "PUT") else "UNKNOWN"
                    if operation == "GET" and not unquote(urlsplit(getattr(self, "path", "")).path).lstrip("/").partition("/")[2]:
                        operation = "LIST"
                    elif operation == "POST":
                        operation = "MULTI_DELETE"
                    counts = b.wire_operations.setdefault(operation, {"requests": 0, "request_bytes": 0,
                                                                        "response_bytes": 0, "incomplete": 0})
                    counts["requests"] += 1
                    counts["request_bytes"] += incoming.bytes
                    counts["response_bytes"] += outgoing.bytes
                    if self.read_start is not None:
                        if len(b.read_trace) >= REQUEST_LIMIT:
                            b.error = AssertionError("proxy read trace capacity")
                        else:
                            key = unquote(urlsplit(self.path).path).lstrip("/").partition("/")[2]
                            b.read_trace.append((self.read_start, time.clock_gettime_ns(time.CLOCK_MONOTONIC),
                                                 operation, object_class("GET", key, b""), self.read_status,
                                                 incoming.bytes, outgoing.bytes))
                            if self.read_detail is not None:
                                b.read_ledger.details.append(self.read_detail)
                    if not self.wire_finished or incoming.failed or outgoing.failed:
                        counts["incomplete"] += 1

    def forward(self):
        b = self.server.bucket
        # Start after request headers so keep-alive waits do not look like reads.
        if getattr(b, "read_trace", None) is not None and self.command == "GET":
            self.read_start = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        tracing = getattr(b, "trace_mutations", False)

        def incomplete(body=b""):
            if tracing:
                event = b.mutation_start(self.command, self.path, body, incomplete=True)
                b.mutation_end(event, None)

        try:
            if not getattr(self, "_product_charged", False) and not b.request_budget.product_request():
                raise AssertionError("Silo product request budget")
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 2**21 or "Transfer-Encoding" in self.headers:
                incomplete()
                raise AssertionError("unexpected request size or encoding")
            try:
                body = self.rfile.read(length)
            except OSError:
                incomplete()
                b.transport_failure("incomplete_request", self.command, self.path)
                return
            if len(body) != length:  # death during upload, nothing forwarded
                incomplete(body)
                b.transport_failure("incomplete_request", self.command, self.path)
                return
            response = b.exchange(self.command, self.path, dict(self.headers), body, True)
        except Exception as error:  # noqa: BLE001 - relay handler failures to the test thread
            b.error = error
            return
        if response is None:
            return
        status, headers, data = response
        self.read_status = status
        try:
            if getattr(b, "read_ledger", None) is not None and self.read_start is not None:
                try:
                    self.read_detail = b.read_ledger.observe(self.path, self.headers, status, data)
                except Exception:
                    # Finish the original response, but invalidate the diagnostic.
                    b.error = AssertionError("incomplete proxy read detail")
            self.send_response_only(status)
            for name, value in headers:
                if name.lower() not in ("connection", "transfer-encoding"):
                    self.send_header(name, value)
            if self.protocol_version == "HTTP/1.0":
                self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data)
            self.wire_finished = True
            if tracing:
                b.mutation_delivery(True)
        except OSError:
            if tracing:
                b.mutation_delivery(False)
            b.transport_failure("delivery_failure", self.command, self.path, status)

    do_GET = do_HEAD = do_DELETE = do_POST = do_PUT = forward


class Bucket:
    upstream_sends = None
    marker = None
    stop_observer = None
    trace_mutations = False
    max_seconds = 180
    max_workers = 20
    mutation_limit = REQUEST_LIMIT
    mutation_byte_limit = 4 << 20
    prior_count = prior_bytes = 0

    def __init__(
        self,
        port,
        attestation=None,
        request_limit=REQUEST_LIMIT,
        cleanup_reserve=CLEANUP_RESERVE,
        *,
        predecessor=None,
        profile=None,
    ):
        self.upstream = port
        self.attestation = attestation
        self.name = "native-" + uuid4().hex
        self.base = f"http://127.0.0.1:{port}/{self.name}"
        self.deadline = None
        if profile is not None:
            if (profile not in ("ms148", "ms148-extended")
                    or predecessor is not None or request_limit != REQUEST_LIMIT
                    or cleanup_reserve != CLEANUP_RESERVE):
                raise ValueError("MS-148 requires one fresh bucket")
        if profile == "ms148":
            self.upstream_sends = dict(fresh=0, reused=0)
            self.max_seconds = 5400
            self.max_workers = 64
            self.request_budget = RequestBudget(1_048_576 + 2048, 2048, 256)
            self.mutation_limit = 262_144
            self.mutation_byte_limit = 256 << 20
        elif profile == "ms148-extended":
            self.max_seconds = 300
            self.request_budget = RequestBudget(16_384 + 120, 120, 32)
        elif predecessor is None:
            self.request_budget = RequestBudget(
                request_limit=request_limit, cleanup_reserve=cleanup_reserve)
        else:
            # The supervised source break keeps the old namespace immutable.
            # Retire its listener before the new bucket can spend any budget.
            expect(predecessor.upstream, port, "different Silo upstream")
            expect(predecessor.fault, None, "unresolved predecessor fault")
            predecessor.stop()
            retained = predecessor.inventory_snapshot()
            self.prior_count = predecessor.prior_count + len(retained)
            self.prior_bytes = predecessor.prior_bytes + sum(retained.values())
            self.request_budget = predecessor.request_budget
            self.deadline = predecessor.deadline
        self.lock = threading.Lock()
        expect(self.control_request("PUT")[0], 200, "create Silo bucket")
        self.objects = {}
        self.pending_puts = {}
        self.unresolved_puts = set()
        self.next_reservation = 0
        self.replayed = set()
        self.counts = dict.fromkeys((
            "requests", "peak_count", "peak_bytes", "peak_inflight", "fences_created",
            "fences_deleted", "fences_failed", "sst_created", "sst_deleted", "compaction_records",
            "wal_reads", "wal_bytes_read", "deletions", "failed_deletes", "failed_reads",
            "containment_stops",
        ), 0)
        self.inflight = 0
        self.operations = {}
        self.operations_by_class = {}
        self.transport_failures = {}
        self.transport_failure_events = []
        self.transport_failure_total = 0
        self.wire_operations = {}
        self.wire_handler_iterations = 0
        self.compactions_capture = None
        self.compactions_capture_incomplete = False
        self.operations_inflight = 0
        self.marker_puts = []
        self.mutation_events = []
        self.mutation_bytes = 0
        self.mutation_truncated = False
        self.mutation_context = threading.local()
        self.error = None
        self.start()

    def set_deadline(self, deadline):
        with self.lock:
            self.deadline = deadline

    def start(self):
        self.fault = self.action = None
        self.hit = threading.Event()
        self.resume = threading.Event()
        self.done = threading.Event()
        self.discard = threading.Event()
        self.proxy = Proxy(self)
        self.port = self.proxy.server_port
        self.thread = threading.Thread(target=self.proxy.serve_forever, args=(0.01,))
        self.thread.start()

    def stop(self):
        self.discard.set()
        self.resume.set()
        self.proxy.shutdown()
        self.thread.join()
        self.proxy.server_close()
        expect(self.active(), 0, "outstanding Silo requests")
        observed = self.inventory(cleanup=True)
        self.reconcile_unresolved(observed)
        if self.stop_observer is not None:
            self.stop_observer(observed, self.stats(allow_error=True))
        expect(observed, self.inventory_snapshot(), "Silo LIST vs successful mutations")
        if self.error:
            raise self.error
        if self.upstream_sends is not None:
            expect(sum(self.upstream_sends.values()), self.counts["requests"], "upstream send count")
            expect(sum(v["lost"] for v in self.operations.values()), 0, "lost upstream response")
            expect(sum(v["incomplete"] for v in self.wire_operations.values()), 0, "incomplete proxy reply")

    def drain(self):
        """Only after worker death. Close the old listener before permitting takeover."""
        self.stop()
        if self.fault:
            expect(self.hit.is_set(), True, f"undelivered {self.fault}")
            if self.fault == "stall":
                expect(self.action in ("lose", "drop"), True, "unresolved stalled PUT")
        self.start()

    def control_request(self, method, path="", condition=None, cleanup=False):
        if not cleanup:
            with self.lock:
                deadline = getattr(self, "deadline", None)
                if deadline is not None and time.monotonic() + 10 >= deadline:
                    self.error = AssertionError("fixture wall-clock deadline")
                    raise self.error
        if not self.request_budget.control_request(cleanup):
            error = AssertionError("Silo control request budget")
            with self.lock:
                self.error = error
            raise error
        return request(method, path, base=self.base, condition=condition)

    def inventory(self, cleanup=False):
        status, _, data, _ = self.control_request("GET", "?list-type=2", cleanup=cleanup)
        expect(status, 200, "Silo inventory")
        root = ET.fromstring(data)
        expect(root.findtext("{*}IsTruncated"), "false", "one-page Silo inventory")
        result = {entry.findtext("{*}Key"): int(entry.findtext("{*}Size"))
                  for entry in root.findall("{*}Contents")}
        expect(len(result), int(root.findtext("{*}KeyCount")), "Silo object count")
        return result

    def active(self):
        with self.lock:
            return self.inflight

    def reconcile_unresolved(self, observed):
        """Replace ambiguous PUT accounting only after workers stop and a full LIST."""
        with self.lock:
            for key in self.unresolved_puts:
                if key in observed:
                    self.objects[key] = observed[key]
                else:
                    self.objects.pop(key, None)
            self.pending_puts = {
                reservation: value
                for reservation, value in self.pending_puts.items()
                if value[0] not in self.unresolved_puts
            }
            self.counts["peak_count"] = max(self.counts["peak_count"], len(observed))
            self.counts["peak_bytes"] = max(self.counts["peak_bytes"], sum(observed.values()))
            self.unresolved_puts.clear()

    def inventory_snapshot(self):
        with self.lock:
            return dict(self.objects)

    def arm(self, fault):
        with self.lock:
            expect(self.fault, None, "fault already armed")
            if fault not in ("deny", "stall", "deletes", "compact", "list503", "fence"):
                raise ValueError(fault)
            self.hit.clear()
            self.done.clear()
            self.resume.clear()
            self.fault = fault

    def wait(self):
        expect(self.hit.wait(15), True, f"did not deliver {self.fault}")

    def release(self, action=None):
        self.wait()
        with self.lock:
            if self.fault != "stall":
                expect(action, None, "non-stall release")
                self.fault = None
                return
            if action not in ("drop", "lose"):
                raise ValueError(action)
            self.action = action
            self.resume.set()
        expect(self.done.wait(15), True, f"stalled PUT did not complete ({self.error})")

    def mutation_start(self, method, path, body, incomplete=False):
        if not self.trace_mutations or method not in ("PUT", "DELETE", "POST"):
            return None
        key = unquote(urlsplit(path).path).lstrip("/").partition("/")[2]
        keys = [key] if method != "POST" else []
        malformed = False
        if method == "POST" and not incomplete:
            try:
                root = ET.fromstring(body)
                if root.tag.split("}")[-1] != "Delete":
                    raise ValueError("invalid multi-delete")
                for obj in root:
                    tag = obj.tag.split("}")[-1]
                    if tag == "Quiet":
                        continue
                    if tag != "Object" or len(obj) != 1 or obj[0].tag.split("}")[-1] != "Key" or not obj[0].text:
                        raise ValueError("invalid multi-delete object")
                    keys.append(obj[0].text)
                if not keys:
                    raise ValueError("empty multi-delete")
            except (ET.ParseError, ValueError):
                malformed = True
        if (len(keys) > 768 or any(not k or len(k.encode()) > 512 for k in keys)):
            malformed = True
            keys = []
        size = 512 + sum(256 + 3 * len(k.encode()) for k in keys)
        with self.lock:
            if (len(self.mutation_events) >= self.mutation_limit
                    or self.mutation_bytes + size > self.mutation_byte_limit):
                self.mutation_truncated = True
                self.error = AssertionError("mutation inventory capacity")
                raise self.error
            event = {"started_ns": time.monotonic_ns(), "ended_ns": None,
                     "method": "MULTI_DELETE" if method == "POST" else method,
                     "keys": keys, "request_bytes": len(body),
                     "before": {k: self.objects.get(k) for k in keys},
                     "marker": bool(method == "PUT" and self.marker is not None and self.marker in body),
                     "status": None, "delivery": "unobserved",
                     "outcome": "incomplete" if incomplete else "pending"}
            self.mutation_events.append(event)
            self.mutation_bytes += size
        if malformed:
            event["outcome"] = "invalid"
            event["ended_ns"] = time.monotonic_ns()
            raise AssertionError("invalid mutation inventory request")
        return event

    def mutation_end(self, event, result):
        if event is None:
            return
        with self.lock:
            if result is not None and event["status"] is None:
                event["status"] = result[0]
            event["ended_ns"] = time.monotonic_ns()
            if event["outcome"] != "incomplete":
                submitted = getattr(self.mutation_context, "submitted", False)
                event["outcome"] = ("ambiguous" if submitted else "not_sent") if result is None else (
                    "ambiguous" if result[0] >= 500 and submitted else "response")
            event["after"] = {k: self.objects.get(k) for k in event["keys"]}

    def mutation_delivery(self, delivered):
        event = getattr(self.mutation_context, "last_event", None)
        if event is not None:
            with self.lock:
                event["delivery"] = "delivered" if delivered else "failed"
            self.mutation_context.last_event = None

    def exchange(self, method, path, headers, body, charged=False):
        if not self.trace_mutations:
            return self.exchange_observed(method, path, headers, body, charged)
        event = self.mutation_start(method, path, body)
        self.mutation_context.last_event = event
        try:
            return self.exchange_observed(method, path, headers, body, charged)
        finally:
            if event is not None:
                event["status"] = getattr(self.mutation_context, "upstream_status", None)
            self.mutation_end(event, getattr(self.mutation_context, "result", None))
            self.mutation_context.result = None
            self.mutation_context.upstream_status = None
            self.mutation_context.submitted = False

    def exchange_observed(self, method, path, headers, body, charged=False):
        with self.lock:
            if self.trace_mutations and self.error is not None:
                raise self.error
            deadline = getattr(self, "deadline", None)
            if deadline is not None and time.monotonic() + 10 >= deadline:
                self.error = AssertionError("fixture wall-clock deadline")
                raise self.error
            if getattr(self, "unresolved_puts", ()):
                self.counts["containment_stops"] += 1
                self.error = AssertionError("ambiguous PUT requires worker stop and full LIST reconciliation")
                raise self.error
        if not charged and not self.request_budget.product_request():
            error = AssertionError("Silo product request budget")
            with self.lock:
                self.error = error
            raise error
        url = urlsplit(path)
        key = unquote(url.path).lstrip("/").partition("/")[2]
        operation = ("LIST" if method == "GET" and not key else
                     "MULTI_DELETE" if method == "POST" else method)
        category = object_class(method, key, body)
        with self.lock:
            counters = self.operations.setdefault(operation, {
                "requests": 0, "request_bytes": 0, "response_bytes": 0,
                "success": 0, "failed": 0, "lost": 0, "statuses": {},
            })
            self.operations_inflight += 1
            by_class = self.operations_by_class.setdefault(category, {}).setdefault(operation, {
                "requests": 0, "request_bytes": 0, "response_bytes": 0,
                "success": 0, "failed": 0, "lost": 0, "statuses": {},
            })
        result = None
        try:
            result = self._exchange(method, path, headers, body)
            if self.trace_mutations:
                self.mutation_context.result = result
            return result
        finally:
            with self.lock:
                self.operations_inflight -= 1
                counters["requests"] += 1
                counters["request_bytes"] += len(body)
                by_class["requests"] += 1
                by_class["request_bytes"] += len(body)
                if result is None:
                    counters["lost"] += 1
                    by_class["lost"] += 1
                    if method == "PUT" and key.endswith(".compactions") and self.compactions_capture:
                        self.compactions_capture_incomplete = True
                else:
                    status, _, data = result
                    if not 100 <= status <= 599:
                        raise ValueError("invalid HTTP status")
                    status_key = str(status)
                    counters["statuses"][status_key] = counters["statuses"].get(status_key, 0) + 1
                    by_class["statuses"][status_key] = by_class["statuses"].get(status_key, 0) + 1
                    counters["response_bytes"] += len(data)
                    counters["success" if 200 <= status < 300 else "failed"] += 1
                    by_class["response_bytes"] += len(data)
                    by_class["success" if 200 <= status < 300 else "failed"] += 1
                if method == "PUT" and self.marker is not None:
                    self.marker_puts.append((key, self.marker in body,
                                             None if result is None else result[0]))

    def transport_failure(self, kind, method, path=None, status=None):
        with self.lock:
            counts = self.transport_failures.setdefault(kind, {})
            counts[method] = counts.get(method, 0) + 1
            self.transport_failure_total += 1
            if self.trace_mutations:
                self.error = AssertionError("unexpected MS-140 transport failure")
            event = {
                "sequence": self.transport_failure_total,
                "ns": time.monotonic_ns(),
                "kind": kind,
                "method": method,
            }
            if path is not None:
                event["path"] = urlsplit(path).path.lstrip("/").partition("/")[2][:512]
            if status is not None:
                event["status"] = status
            self.transport_failure_events.append(event)
            del self.transport_failure_events[:-64]

    def upstream_request(self, method, path, headers, body):
        # Long histories only. One exclusive socket per handler, no pipelining
        # or transparent retry. A failed send can already have taken effect.
        sends = self.upstream_sends
        conn = None
        if sends is not None:
            with self.lock:
                if self.proxy.idle:
                    since, conn = self.proxy.idle.pop()
            if conn is not None:
                # No pipelining. Readability before the next request can mean
                # EOF. A disconnect after checkout must still fail the attempt.
                try:
                    poll = select.poll()
                    poll.register(conn.sock, select.POLLIN)
                    discard = time.monotonic() - since > 1 or poll.poll(0)
                except (OSError, ValueError):
                    discard = True
                if discard:
                    conn.close()
                    conn = None
            with self.lock:
                sends["fresh" if conn is None else "reused"] += 1
        if conn is None:
            conn = HTTPConnection("127.0.0.1", self.upstream, timeout=10)
        response = None
        try:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            if self.trace_mutations:
                self.mutation_context.upstream_status = response.status
            data = response.read(2**21 + 1)
            if len(data) > 2**21:
                raise AssertionError("oversized Silo response")
            if response.length:
                raise AssertionError("incomplete Silo response")
            result = response.status, response.getheaders(), data
            if (sends is not None and response.isclosed() and not response.will_close
                    and conn.sock is not None and response.version == 11 and 200 <= response.status < 500):
                lengths = response.headers.get_all("Content-Length", [])
                persistent = not any(k.lower() == "connection" and "close" in v.lower()
                                     for k, v in [*headers.items(), *result[1]])
                if persistent and (
                        (len(lengths) == 1 and lengths[0].isdigit() and not response.headers.get("Transfer-Encoding"))
                        or (not lengths and response.chunked)
                        or (not lengths and response.status in (204, 304))):
                    with self.lock:
                        if len(self.proxy.idle) < 32:
                            self.proxy.idle.append((time.monotonic(), conn))
                            conn = None
            return result
        except Exception as error:
            if sends is not None:
                self.transport_failure("upstream_" + type(error).__name__, method, path)
            raise
        finally:
            if response is not None:
                response.close()
            if conn is not None:
                conn.close()

    def _exchange(self, method, path, headers, body):
        url = urlsplit(path)
        bucket, _, key = unquote(url.path).lstrip("/").partition("/")
        expect(bucket, self.name, "wrong Silo bucket")
        if method == "POST":
            expect(url.query.split("=")[0], "delete", "unknown S3 POST")
        wal = method == "PUT" and "/wal/" in key and bool(body)
        reservation = None
        upstream_started = False
        known_outcome = False
        with self.lock:
            self.unresolved_puts = getattr(self, "unresolved_puts", set())
            if self.unresolved_puts:
                self.counts["containment_stops"] += 1
                self.error = AssertionError("ambiguous PUT requires worker stop and full LIST reconciliation")
                raise self.error
            if method == "PUT":
                projected = dict(self.objects)
                for pending_key, pending_size in self.pending_puts.values():
                    projected[pending_key] = max(projected.get(pending_key, 0), pending_size)
                projected[key] = max(projected.get(key, 0), len(body))
                projected_count = self.prior_count + len(projected)
                projected_bytes = self.prior_bytes + sum(projected.values())
                if projected_count >= OBJECT_STOP or projected_bytes >= BYTE_STOP:
                    # A hit fails the experiment; this guard is not product-enforcement evidence.
                    self.counts["containment_stops"] += 1
                    self.error = AssertionError(
                        f"fixture containment stop at {projected_count} objects/{projected_bytes} bytes"
                    )
                    raise self.error
                reservation = self.next_reservation
                self.next_reservation += 1
                self.pending_puts[reservation] = (key, len(body))
            self.inflight += 1
            self.counts["requests"] += 1
            self.counts["peak_inflight"] = max(self.counts["peak_inflight"], self.inflight)
            fault = self.fault
            list503 = fault == "list503" and method == "GET" and not key
            if list503:
                self.fault = None
                self.hit.set()
            stalled = fault == "stall" and wal
            retry = stalled and self.hit.is_set()
            fence_denied = fault == "fence" and method == "PUT" and "/wal/" in key and not body
            denied = fault == "deny" and method == "GET" and key.endswith(".sst") and self.objects.get(key)
            if fault == "compact" and method == "GET" and "/compacted/" in key:
                denied = True
                self.counts["failed_reads"] += 1
            failed = fault in ("deletes", "compact") and method in ("DELETE", "POST")
            if stalled or denied or failed or fence_denied:
                self.hit.set()
            if failed:
                self.counts["failed_deletes"] += 1
            if fence_denied:
                self.counts["fences_failed"] += 1
        try:
            if list503:
                return 503, [], b""
            if fence_denied:
                return 503, [], b""
            if denied or failed:
                return 403, [], b""
            if retry:
                return None
            if stalled:
                expect(self.resume.wait(45), True, "unreleased WAL PUT")
                if self.action in (None, "drop"):
                    self.done.set()
                    return None
            if method == "PUT" and not headers:
                upstream_started = True
                if self.trace_mutations:
                    self.mutation_context.submitted = True
                status, etag, data, _ = request(method, "/" + key, body, base=self.base)
                known_outcome = True
                response_headers = [("ETag", etag)] if etag else []
            else:
                upstream_started = True
                if self.trace_mutations:
                    self.mutation_context.submitted = True
                status, response_headers, data = self.upstream_request(method, path, headers, body)
                known_outcome = status < 500
            if self.trace_mutations:
                self.mutation_context.upstream_status = status
            if 200 <= status < 300:
                with self.lock:
                    self.observe(method, key, body, data)
                if method == "PUT" and key.endswith(".compactions") and self.compactions_capture:
                    try:
                        self.compactions_capture(key, body)
                    except Exception:  # noqa: BLE001 - diagnostics must not affect object I/O
                        with self.lock:
                            self.compactions_capture_incomplete = True
            if stalled:
                expect(status, 200, "real WAL PUT")
                self.done.set()
                expect(self.discard.wait(45), True, "worker did not stop after lost response")
                return None
            return status, response_headers, data
        finally:
            with self.lock:
                if reservation is not None and upstream_started and not known_outcome:
                    self.unresolved_puts.add(key)
                elif reservation is not None:
                    self.pending_puts.pop(reservation, None)
                self.inflight -= 1

    def observe(self, method, key, body, data):
        c = self.counts
        if method == "PUT":
            self.objects[key] = len(body)
            c["peak_count"] = max(c["peak_count"], len(self.objects))
            c["peak_bytes"] = max(c["peak_bytes"], sum(self.objects.values()))
            c["fences_created"] += "/wal/" in key and not body
            c["sst_created"] += "/compacted/" in key
            c["compaction_records"] += key.endswith(".compactions")
        elif method == "GET" and "/wal/" in key:
            if data:
                self.replayed.add(int(Path(key).stem))
            c["wal_reads"] += 1
            c["wal_bytes_read"] += len(data)
        elif method in ("DELETE", "POST"):
            targets = [key]
            if method == "POST":
                expect(ET.fromstring(data).find("{*}Error"), None, "Silo multi-delete")
                targets = [node.text for node in ET.fromstring(body).iterfind(".//{*}Key")]
            for target in targets:
                size = self.objects.pop(target, None)
                if size is not None:
                    c["deletions"] += 1
                    c["sst_deleted"] += "/compacted/" in target
                    c["fences_deleted"] += "/wal/" in target and size == 0

    def stats(self, allow_error=False):
        if self.error and not allow_error:
            raise self.error
        with self.lock:
            wal = [n for key, n in self.objects.items() if "/wal/" in key]
            result = dict(self.counts, live_bytes=sum(self.objects.values()),
                          live_count=len(self.objects), wal_count=len(wal), wal_bytes=sum(wal),
                          fences=wal.count(0), sst_count=sum("/compacted/" in k for k in self.objects),
                          operations=deepcopy(self.operations),
                          operations_by_class=deepcopy(self.operations_by_class),
                          transport_failures=deepcopy(self.transport_failures),
                          transport_failure_events=deepcopy(self.transport_failure_events),
                          transport_failure_total=self.transport_failure_total,
                          wire_operations=deepcopy(self.wire_operations), wire_handler_iterations=self.wire_handler_iterations,
                          compactions_capture_incomplete=self.compactions_capture_incomplete,
                          operations_inflight=self.operations_inflight)
            if self.upstream_sends is not None:
                result["upstream_sends"] = self.upstream_sends.copy()
            if getattr(self, "read_ledger", None) is not None:
                result["read_sample_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        result["request_budget"] = self.request_budget.stats()
        return result
