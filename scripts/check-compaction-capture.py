"""Validate compaction capture against a real stalled job, then decode offline."""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import unquote, urlsplit

from compactions_capture import CompactionsCapture
from native_silo import silo

spec = importlib.util.spec_from_file_location("native_checks", Path(__file__).with_name("check-native.py"))
checks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checks)
if len(sys.argv) not in (3, 4):
    raise SystemExit("usage: check-compaction-capture.py BINARY DECODER [SPOOL_DIRECTORY]")
binary, decoder = map(os.path.abspath, sys.argv[1:3])
spool_context = nullcontext(os.path.abspath(sys.argv[3])) if len(sys.argv) == 4 else tempfile.TemporaryDirectory(dir="/private/tmp")

with (silo() as store, store.bucket() as bucket,
      tempfile.TemporaryDirectory(dir="/private/tmp") as name,
      spool_context as spool,
      checks.postgres(Path(name)) as (sql, _)):
    capture = CompactionsCapture(spool)
    original = bucket._exchange
    ambiguous = []

    def observe(method, path, headers, body):
        key = unquote(urlsplit(path).path).lstrip("/").partition("/")[2]
        result = original(method, path, headers, body)
        if method == "PUT" and key.endswith(".compactions"):
            if result is None:
                ambiguous.append(key)
            elif 200 <= result[0] < 300:
                capture(key, body)
        return result

    bucket._exchange = observe
    run = checks.Run(binary, Path(name), sql, bucket)
    checks.stalled_compaction(run)
    bucket.drain()
    status = capture.result()
    assert status["complete"] and status["records"] > 0 and not ambiguous, (status, ambiguous)
    output = subprocess.run([decoder, spool, str(status["last"])], capture_output=True,
                            text=True, timeout=30, check=True)
    decoded = json.loads(output.stdout)
    assert decoded["running_to_scheduled"] > 0, decoded
    assert decoded["repeated_running_claims"] > 0, decoded
    print(json.dumps({"capture": status, "transitions": decoded,
                      "ambiguities": len(ambiguous), "fault": bucket.stats()["failed_reads"]}))
