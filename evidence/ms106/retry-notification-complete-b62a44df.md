# MS-106 fresh retry-notification comparison

## Result

A fresh, separately labeled 5 Hz retry-notification profile completed all **18 of 18** configurations with exit code 0 and empty launch stderr on merged source `b62a44df99deb2daadeca537f1f8eea08d48553c`. Each arm ran three windows of 96 source transactions with one, two or five results and zero or eight additional customer/order pairs. The previously missing rep 0 / eight-pair / five-result configuration passed in this fresh profile.

All 54 windows passed their independent PostgreSQL oracle checks for all 96 matched cuts. Independent recomputation found 5,238 snapshot-start observations; the largest lateness was **32.134709 ms**, below the unchanged 100 ms guard. No schedule miss occurred in this run.

There were 216 retained object/multipart counter pairs (the initial sample, three before/after/settled samples in each window, and two cold-boundary samples per arm; the report also retains duplicate end/settled fields). Every sampled `scheduled_object` and `scheduled_multipart` value was zero. These are SlateDB retry notifications at selected log sites and recorded boundaries. Zero samples do **not** prove that no retries occurred through other mechanisms, between samples, after final sampling, or with accounting loss.

The earlier 10 Hz schedule miss and the prior 5 Hz rep 0 / eight-pair / five-result failure remain in the evidence record with unknown causes. This complete fresh run supplies a valid new sample for every required configuration; it neither replaces the old artifacts nor explains either historical miss. The schedule, offer rate, read rate and guard were not relaxed.

## Pinned run

- Source: `b62a44df99deb2daadeca537f1f8eea08d48553c`, clean at launch.
- Opt-in executable SHA-256: `1bc40cd1961a59410729b66d867446e70a5f06f4f8cac47ac46e9b28286dc418`.
- `scripts/benchmark_native_overlap.py` SHA-256: `61b43f90a4ba81b8ec2dfc7340c3052d3cf57e5f8b1e00dde6337601a3546366`.
- `scripts/native_silo.py` SHA-256: `4bfda490c5ce333cfda462dce1a9bd53020def4aab6d6c28a8613b0a3e16b617`.
- `scripts/benchmark_native_retry_complete.py` SHA-256: `b63eb36ef8c36b9192556be2918c975ceb3e5660eac806f51456d94b933ffa39`.
- Environment: macOS 27.2.1 arm64; Python 3.9.6; Docker server 29.10.1; PostgreSQL client and actual server 18.7 (Homebrew, aarch64).

The profile records its input identities, source HEAD, versions, arm order and historical-failure labels in [`manifest.json`](retry-notification-complete-b62a44df/manifest.json). All 18 full raw arm records are retained alongside stdout, empty stderr and [`exit-status.txt`](retry-notification-complete-b62a44df/exit-status.txt) (`0`); [`SHA256SUMS`](retry-notification-complete-b62a44df/SHA256SUMS) records the artifact digests.

## Reproduction

From a clean checkout of the pinned source with the named executable available:

```sh
ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS=confirmed PYTHONDONTWRITEBYTECODE=1 python3 -u scripts/benchmark_native_retry_complete.py --binary /private/tmp/ms106-retry-notify/target/release/rockstream --output /private/tmp/ms106-retry-complete-b62a44df --expect-binary-sha256 1bc40cd1961a59410729b66d867446e70a5f06f4f8cac47ac46e9b28286dc418 --expect-runner-sha256 61b43f90a4ba81b8ec2dfc7340c3052d3cf57e5f8b1e00dde6337601a3546366 --expect-proxy-sha256 4bfda490c5ce333cfda462dce1a9bd53020def4aab6d6c28a8613b0a3e16b617 > /private/tmp/ms106-retry-complete-b62a44df.stdout 2> /private/tmp/ms106-retry-complete-b62a44df.stderr
```

The wrapper rejects hash mismatches or a dirty source checkout, saves each completed arm, and stops at the first arm failure without retrying it. A manifest left at `running` or any missing record is incomplete evidence.

## Review and limits

The delay-localization negative control injects 350 ms into one named `sales` command through the shared production snapshot reader, then verifies that the unchanged 100 ms lateness checker reports that command interval. It is a helper-path control, not a full live `run_arm` failure reproduction. Its focused test and all 19 benchmark/retry helper tests passed after merge. The Fast, Formal, advisory and exact-merge checks for PR #708 passed.

Independent reviewers checked the exact merged source, profile hashes, all 18 arm identities, 54 windows, 5,238 start observations, 216 notification pairs, cuts and caveats against the raw archive. They did not rerun the services. SQL oracle comparisons were executed inside each arm, but expected/actual rows are not retained for offline replay. The 5 Hz development run does not explain the earlier 10 Hz or 5 Hz misses, qualify a production provider, or establish that SlateDB had no retries outside the sampled notification mechanism.
