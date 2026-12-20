"""Bounded capture of successful native compaction metadata writes.

Install before a fresh worker starts. Copying payloads affects timing, so use
this only in a separately identified instrumented run. Decode after shutdown.
"""
import re
import threading
import time
from pathlib import Path


class CompactionsCapture:
    def __init__(self, root, max_files=4096, max_bytes=64 * 1024 * 1024):
        self.root = Path(root)
        self.directory = self.root / "fixture" / "compactions"
        self.directory.mkdir(parents=True, exist_ok=False)
        self.max_files = max_files
        self.max_bytes = max_bytes
        self.lock = threading.Lock()
        self.ids = set()
        self.bytes = 0
        self.callback_ns = 0
        self.incomplete = False

    def __call__(self, key, body):
        start = time.monotonic_ns()
        with self.lock:
            if self.incomplete:
                raise RuntimeError("compactions capture already incomplete")
            match = re.fullmatch(r".+/compactions/([0-9]{20})\.compactions", key)
            if not match:
                self.incomplete = True
                raise ValueError("unexpected compactions key")
            number = int(match[1])
            if (number == 0 or number in self.ids or len(self.ids) >= self.max_files
                    or len(body) > self.max_bytes - self.bytes):
                self.incomplete = True
                raise ValueError("duplicate or exhausted compactions capture")
            try:
                with (self.directory / (match[1] + ".compactions")).open("xb") as stream:
                    stream.write(body)
            except OSError:
                self.incomplete = True
                raise
            self.ids.add(number)
            self.bytes += len(body)
            self.callback_ns += time.monotonic_ns() - start

    def result(self):
        with self.lock:
            ordered = sorted(self.ids)
            continuous = not ordered or ordered == list(range(1, ordered[-1] + 1))
            return {"records": len(ordered), "bytes": self.bytes, "last": ordered[-1] if ordered else 0,
                    "callback_ns": self.callback_ns, "complete": not self.incomplete and continuous}
