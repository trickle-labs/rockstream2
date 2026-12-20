"""Check that a transient list failure is not retried by the native authority."""
import os
import subprocess
import sys
import tempfile

from native_silo import silo

binary = os.path.abspath(sys.argv[1])
with silo() as store, store.bucket() as bucket, tempfile.TemporaryDirectory(dir="/private/tmp") as scratch:
    bucket.arm("list503")
    env = {"HOME": scratch, "TMPDIR": scratch, "ROCKSTREAM_NATIVE_EXCLUSIVE": "confirmed",
           "ROCKSTREAM_NATIVE_RESULTS": "1"}
    result = subprocess.run([binary, "native", "init", str(bucket.port), bucket.name],
                            env=env, cwd=scratch, capture_output=True, text=True, timeout=20, check=False)
    fired = bucket.hit.is_set()
    bucket.drain()
    counts = bucket.stats()["operations"]["LIST"]
    assert fired, f"injected 503 did not fire: {result.stderr}"
    assert result.returncode != 0, "worker accepted failed object listing"
    assert counts["requests"] == 1 and counts["failed"] == 1 and counts["success"] == 0, counts
    assert counts["statuses"] == {"503": 1}, counts
    print({"worker_exit": result.returncode, "list": counts})
