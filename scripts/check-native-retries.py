"""Observe exact-path repeats after one injected 503 on native init and resume.

Each scenario owns a private PostgreSQL cluster and bucket. The proxy observes
HTTP requests, not logical call IDs. A same-path request from another SlateDB
task can therefore look like a retry; compactor rescheduling is not classified.
"""
import importlib.util
import os
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from urllib.parse import unquote, urlsplit

from native_silo import silo

spec = importlib.util.spec_from_file_location("native_checks", Path(__file__).with_name("check-native.py"))
checks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checks)
binary = os.path.abspath(sys.argv[1])


def launch(root, bucket, mode):
    with tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
        env = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_PG_SOCKET": str(root),
               "ROCKSTREAM_NATIVE_EXCLUSIVE": "confirmed", "ROCKSTREAM_NATIVE_RESULTS": "5"}
        return subprocess.run([binary, "native", mode, str(bucket.port), bucket.name],
                              input="quit\n", env=env, cwd=scratch, capture_output=True,
                              text=True, timeout=30, check=False)


def scenario(store, method, mode):
    with (store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as directory,
          checks.postgres(Path(directory))):
        root = Path(directory)
        if mode == "resume":
            seed = launch(root, bucket, "init")
            assert seed.returncode == 0, seed.stderr
            bucket.drain()
        original = bucket._exchange
        lock = threading.Lock()
        observed = []
        injected = []

        def fail_once(verb, path, headers, body):
            key = unquote(urlsplit(path).path).lstrip("/").partition("/")[2]
            eligible = verb == method and ("/wal/" in key if method == "PUT" else key.endswith(".sst"))
            with lock:
                if eligible and not injected:
                    injected.append((verb, path))
                    observed.append((verb, path, "injected"))
                    return 503, [], b""
                if injected and (verb, path) == injected[0]:
                    observed.append((verb, path, "subsequent"))
            return original(verb, path, headers, body)

        bucket._exchange = fail_once
        result = launch(root, bucket, mode)
        bucket.drain()
        assert injected, f"no matching {method}: {result.stderr}"
        assert result.returncode != 0, f"{method} failure was not terminal"
        assert len(observed) == 1, f"same-path requests after injected 503: {observed}"
        print({"mode": mode, "operation": method, "event": observed,
               "worker_exit": result.returncode, "stderr": result.stderr[-400:]})


with silo() as store:
    scenario(store, "PUT", "init")
    scenario(store, "GET", "resume")
