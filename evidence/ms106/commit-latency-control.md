# Local commit-to-observed-read method control

Synthetic local PostgreSQL 18.7 and Silo fixture. Candidate implementation `183ef21b6c4ae0c9b14582019e2576d2390a0b46`, ordinary release binary SHA-256 `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`. Runner `ceeb02c`, benchmark script SHA-256 `b9574826674d8e7e00b6ea13c18b0c2308c855024313051fc3d58c6e6661a082`. Python 3.9, arm64 macOS.

A single five-result arm exited 0 with three 96-transaction windows. [Raw JSON](commit-latency-control.json) retains XIDs, commit timestamps, source and sampled response clock pairs, publication-event receipts and results. [Stderr](commit-latency-control.stderr) is empty. Every source cut had one publication event. The runner matched each source commit to the first sampled completed correct snapshot batch at or beyond the cut. Clock offsets were checked for observed steps over 10 ms, and the largest sampling bracket was below 5 µs.

The command was run from the runner checkout. It invokes `run_arm` directly, so this control JSON does not include the normal CLI provenance header.

```sh
python3 -c 'import signal,sys,json;from pathlib import Path;sys.path.insert(0,"scripts");import benchmark_native_overlap as b;signal.signal(signal.SIGALRM,b.checks.timeout);c=b.silo();s=c.__enter__();print(json.dumps(b.run_arm(Path("/private/tmp/rs106-merged-release/release/rockstream"),s,5,0,0)),flush=True);c.__exit__(None,None,None)' > /private/tmp/ms106-commit-latency-control.json 2> /private/tmp/ms106-commit-latency-control.stderr
```

The driver enables and checks `track_commit_timestamp` before the source transactions. The JSON alone does not independently establish the PostgreSQL setting, binary identity or SQL-oracle correctness. Two reviewers independently recomputed cut sets, durations, percentiles and clock ranges from this artifact.

This checks the method. It does not compare workloads or establish earliest possible visibility, unsampled clock stability or production performance. The first observed response includes 10 Hz sampling and full snapshot-batch processing. The separate event measurement includes tracing and scheduling overhead.
