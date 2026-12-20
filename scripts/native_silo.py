"""Disposable MS-105 Silo endpoint. Observe real operations outside the worker."""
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
    def __init__(self, port):
        self.port = port

    @contextmanager
    def bucket(self):
        b = Bucket(self.port)
        try:
            yield b
        finally:
            b.stop()

    @contextmanager
    def copy(self, source):
        with self.bucket() as b:
            original = source.inventory()
            for key in original:
                status, _, data, _ = request("PUT", "/" + key, base=b.base,
                                             condition=f"x-amz-copy-source: /{source.name}/{key}")
                expect(status, 200, "Silo COPY")
                expect(ET.fromstring(data).tag.split("}")[-1], "CopyObjectResult", "COPY response")
            expect(b.inventory(), original, "copied bucket")
            b.objects.update(original)
            b.counts.update(peak_count=len(original), peak_bytes=sum(original.values()))
            yield b


class Proxy(ThreadingHTTPServer):
    # server_close joins every accepted request, including requests from a dead client.
    daemon_threads = False
    request_queue_size = 64

    def __init__(self, bucket):
        super().__init__(("127.0.0.1", 0), Handler)
        self.bucket = bucket
        self.slots = threading.BoundedSemaphore(32)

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
        self.wire_finished = False
        with self.server.bucket.lock:
            self.server.bucket.wire_handler_iterations += 1
        try:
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
                    if not self.wire_finished or incoming.failed or outgoing.failed:
                        counts["incomplete"] += 1

    def forward(self):
        b = self.server.bucket
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 2**21 or "Transfer-Encoding" in self.headers:
                raise AssertionError("unexpected request size or encoding")
            try:
                body = self.rfile.read(length)
            except OSError:
                b.transport_failure("incomplete_request", self.command)
                return
            if len(body) != length:  # death during upload, nothing forwarded
                b.transport_failure("incomplete_request", self.command)
                return
            response = b.exchange(self.command, self.path, dict(self.headers), body)
        except Exception as error:  # noqa: BLE001 - relay handler failures to the test thread
            b.error = error
            return
        if response is None:
            return
        status, headers, data = response
        try:
            self.send_response_only(status)
            for name, value in headers:
                if name.lower() not in ("connection", "transfer-encoding"):
                    self.send_header(name, value)
            self.end_headers()
            self.wfile.write(data)
            self.wire_finished = True
        except OSError:
            b.transport_failure("delivery_failure", self.command)

    do_GET = do_HEAD = do_DELETE = do_POST = do_PUT = forward


class Bucket:
    def __init__(self, port):
        self.upstream = port
        self.name = "native-" + uuid4().hex
        self.base = f"http://127.0.0.1:{port}/{self.name}"
        expect(request("PUT", base=self.base)[0], 200, "create Silo bucket")
        self.lock = threading.Lock()
        self.objects = {}
        self.replayed = set()
        self.counts = dict.fromkeys((
            "requests", "peak_count", "peak_bytes", "peak_inflight", "fences_created",
            "fences_deleted", "sst_created", "sst_deleted", "compaction_records",
            "wal_reads", "wal_bytes_read", "deletions", "failed_deletes", "failed_reads",
        ), 0)
        self.inflight = 0
        self.operations = {}
        self.operations_by_class = {}
        self.transport_failures = {}
        self.wire_operations = {}
        self.wire_handler_iterations = 0
        self.compactions_capture = None
        self.compactions_capture_incomplete = False
        self.operations_inflight = 0
        self.error = None
        self.start()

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
        if self.error:
            raise self.error
        expect(self.active(), 0, "outstanding Silo requests")
        expect(self.inventory(), self.objects, "Silo LIST vs successful mutations")

    def drain(self):
        """Only after worker death. Close the old listener before permitting takeover."""
        self.stop()
        if self.fault:
            expect(self.hit.is_set(), True, f"undelivered {self.fault}")
            if self.fault == "stall":
                expect(self.action in ("lose", "drop"), True, "unresolved stalled PUT")
        self.start()

    def inventory(self):
        status, _, data, _ = request("GET", "?list-type=2", base=self.base)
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

    def arm(self, fault):
        with self.lock:
            expect(self.fault, None, "fault already armed")
            if fault not in ("deny", "stall", "deletes", "compact", "list503"):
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

    def exchange(self, method, path, headers, body):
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

    def transport_failure(self, kind, method):
        with self.lock:
            counts = self.transport_failures.setdefault(kind, {})
            counts[method] = counts.get(method, 0) + 1

    def _exchange(self, method, path, headers, body):
        url = urlsplit(path)
        bucket, _, key = unquote(url.path).lstrip("/").partition("/")
        expect(bucket, self.name, "wrong Silo bucket")
        if method == "POST":
            expect(url.query.split("=")[0], "delete", "unknown S3 POST")
        wal = method == "PUT" and "/wal/" in key and bool(body)
        with self.lock:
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
            denied = fault == "deny" and method == "GET" and key.endswith(".sst") and self.objects.get(key)
            if fault == "compact" and method == "GET" and "/compacted/" in key:
                denied = True
                self.counts["failed_reads"] += 1
            failed = fault in ("deletes", "compact") and method in ("DELETE", "POST")
            if stalled or denied or failed:
                self.hit.set()
            if failed:
                self.counts["failed_deletes"] += 1
        try:
            if list503:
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
            with closing(HTTPConnection("127.0.0.1", self.upstream, timeout=10)) as conn:
                conn.request(method, path, body, headers)
                response = conn.getresponse()
                data = response.read(2**21 + 1)
                if len(data) > 2**21:
                    raise AssertionError("oversized Silo response")
                if response.length:
                    raise AssertionError("incomplete Silo response")
                status = response.status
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
            return status, response.getheaders(), data
        finally:
            with self.lock:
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

    def stats(self):
        if self.error:
            raise self.error
        with self.lock:
            wal = [n for key, n in self.objects.items() if "/wal/" in key]
            return dict(self.counts, live_bytes=sum(self.objects.values()),
                        live_count=len(self.objects), wal_count=len(wal), wal_bytes=sum(wal),
                        fences=wal.count(0), sst_count=sum("/compacted/" in k for k in self.objects),
                        operations=deepcopy(self.operations),
                        operations_by_class=deepcopy(self.operations_by_class),
                        transport_failures=deepcopy(self.transport_failures),
                        wire_operations=deepcopy(self.wire_operations), wire_handler_iterations=self.wire_handler_iterations,
                        compactions_capture_incomplete=self.compactions_capture_incomplete,
                        operations_inflight=self.operations_inflight)
