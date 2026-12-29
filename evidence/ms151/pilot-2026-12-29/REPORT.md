# MS-151 pilot result — 2026-12-29

## Status

MS-151 is **not ready for formal acceptance**. The frozen pilot stopped in arm A before any confirmatory pair or arm B began. The campaign runner correctly withheld expansion.

The observed failure was that the first complete direct PostgreSQL display crossed the frozen two-second commit-to-display deadline. The attempt log records the failure, but the harness revision used for this run did not persist the measured overrun before raising, so the exact elapsed time is missing. That revision also based its schedule on the server commit timestamp rather than the client-observed COMMIT acknowledgement. No comparison or economic conclusion can be drawn from this pilot.

A prior launcher invocation failed before any fixture started because the PostgreSQL settings hash was referenced from the wrong helper module. That startup failure is preserved separately. The reference was corrected before the pilot run recorded here.

## Reproduction and identity

Prepared host: macOS 27.2.1 arm64, Python 3.9.6, PostgreSQL client/server 18.7, Docker Desktop 29.10.1. The pilot manifest pins the Silo image digest, PostgreSQL settings, source revision, source tree hash and CLI binary hash. It does not record the host `initdb`, `pg_ctl` or PostgreSQL server binary identities or cache state, so campaign reproducibility remains partial.

Build and focused checks:

```sh
cargo build --package rock-cli --locked --offline --features test-publication-gate
python3 -B -m unittest discover -s scripts -p 'native_ms151_compare_tests.py'
```

The preserved campaign invocation was:

```sh
python3 -B scripts/native_ms151_compare.py target/debug/rockstream \
  --output /private/tmp/ms151-run-2026-12-29-02
```

It ended with `status: pilot_failed`, one incomplete attempt (`pilot-small-1-A`), zero matched pairs and zero fairness controls. The exact source revision is `780a7d4dae4e5ec1b2bcf4ef806f77690ec1c07f`; the CLI SHA-256 is in `manifest.json`.

Do not reuse either preserved output directory. The run evidence was copied from the original append-only directories without editing the JSON or JSONL contents.

## Evidence and limits

- The comparator positive control passed, and wrong-cents, stale-cut and partial-output controls were rejected.
- Arm A did not finish its initial read window or independent five-result oracle check. Arm B did not start.
- No completed cut, native result, repeated-read latency, resource delta, paired difference, median, range, WAL/I/O comparison, Silo cost, or symbolic cost calculation is available.
- The first-display failure's exact latency is missing from the raw attempt log. This is an evidence gap in the harness.
- After this recorded attempt, the candidate harness was updated to write first-read and delivery-timeout measurements before enforcing deadlines, time source transactions from a psql-observed COMMIT acknowledgement, record the separate post-ACK cut-lookup delay, and compare each actual display bag with the independent expected cut. Focused tests cover the direct-bag mismatch, timeout/marker paths, process cleanup after readiness failure, and application-directory cleanup after partial setup or close failure. These code changes do not recover the missing latency, and no fixture was run again.
- Cleanup reconciliation found no owned Docker containers or networks and no remaining MS-151 PostgreSQL or application temp directories.
- The frozen experiment was not retried after the deadline failure.
- After the pilot, `python3 -B -m unittest discover -s scripts -p 'native_ms151_compare_tests.py'` passed 11 tests on candidate `e94b931`; Python syntax, `bash -n scripts/check-fast.sh`, and `git diff --check` passed. The pinned docs-link suite could not start locally because Lychee 0.24.2 was absent; hosted Fast checks later passed Markdown and local-link validation.
- Fresh-context independent review covered exact PR head `fe215703a0594ca2fbaca75e00b805410685c167` against base `1afae6af71bf77df5114eac4c2473788f0e03dce`; it confirmed the direct-output exactness, failure-timing, client-ACK, gate and cleanup corrections. It noted the PostgreSQL binary/cache manifest gap and recommended merging as an incomplete harness implementation. The reviewer ran no fixtures.

## Acceptance matrix

| Requirement | Status | Evidence |
| --- | --- | --- |
| Maintainer authorization and frozen planning | Complete | #861 approval; merged planning PR #862; `docs/planning/ms151.md` |
| Reproducible harness, manifest and comparison command | Partial | Harness and `manifest.json` exist; manifest lacks host PostgreSQL binary identities/cache state, and the pilot failed before a complete comparison |
| Exact completed cuts against independent PostgreSQL oracle | Incomplete | No cut completed through the full read and oracle boundary |
| All five configured native results | Not run | Arm B did not start |
| Wrong, stale and partial negative controls | Complete for comparator | `manifest.json` records all three rejected controls |
| Required performance and resource measurements | Incomplete | First-display deadline failure; no valid paired measurements |
| Fixture custody and cleanup | Complete for attempted arm | `pilot-reconciliation.json` |
| All failures and incomplete attempts preserved | Complete for this campaign | Launcher failure, manifest, campaign and attempt log are retained |
| Comparative analysis and cost characterization | Not possible | No matched data; no economic claim made |
| Fresh-context independent implementation review | Complete | Exact PR head `fe215703a0594ca2fbaca75e00b805410685c167`; reviewer confirmed candidate fixes and recorded the remaining manifest gap |
| Applicable CI on exact integration revision | Complete | Fast checks, selector, Rust advisories and formal proofs passed on `fe215703a0594ca2fbaca75e00b805410685c167` |
| Main integration and post-merge checks | Complete | PR #866 merged at `60180ed88c5bc92c61384490f19b733e81b1e69e`; Fast checks, Rust advisories and formal verification passed on that main revision |
| Formal maintainer acceptance | Not requested | Acceptance criteria are not met |

## Recommendation

Do not optimize Rockstream or make a comparative cost claim from this result. The next evidence task is to diagnose why the direct arm missed the frozen first-display boundary and to retain the exact elapsed time and phase measurements. Any new experiment or protocol change needs a maintainer decision because the current pilot hit a specified stopping condition.

MS-150 remains reserved for Flight SQL. MS-200 remains paused and MS-210 remains deferred.
