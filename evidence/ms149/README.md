# MS-149 regional Sales dashboard dogfood

**Status:** The corrected graceful-shutdown candidate completed one full live demonstration at `d5dba345e7df37b93f6f29824d9265bef921c7e2`. All five states, same-grant resume, supervised replacement, explicit reacquisition, step 4 delivery and cleanup passed. The earlier one-second manual-stop timeout and its cleanup evidence remain preserved. A sandbox-only Docker access preflight also failed before creating a fixture; the same candidate passed when run with host access. Independent implementation review is complete and all applicable hosted checks passed on the code candidate. [PR #859](https://github.com/trickle-labs/rockstream2/pull/859) integrated at main `45b6f47dbd4df9754115b5db7af9fe36583762c3`; the maintainer [formally accepted MS-149](https://github.com/trickle-labs/rockstream2/issues/858#issuecomment-8178826360) within the bounded charter. All five PR-head checks and the integrated revision's applicable hosted checks passed. The accepted live source differs from the integrated tree only by documentation and evidence records; see the acceptance comment for the exact identity and scope.

**Authority and boundaries:** Maintainer-approved [proposal PR #857](https://github.com/trickle-labs/rockstream2/pull/857), integrated at `817d039c2532ad70215c5f05796334c15af56c60`; tracking issue [#858](https://github.com/trickle-labs/rockstream2/issues/858). The fixture used the accepted `ms147-v1/` + MS-148 extended supervised profile, official unmodified SlateDB 0.18.1 and the existing five-result/Q4 EXISTS configuration. No engine, storage, subscription contract, format, workload limit or dependency changed. MS-200 remains paused. This local developer run is not production qualification.

## Reproduction

On a prepared macOS host with access to its Docker Desktop socket, build the existing gated debug binary and launch the disposable run:

```sh
cargo build --package rock-cli --locked --offline --features test-publication-gate
python3 -Bu scripts/native_ms149_dashboard.py target/debug/rockstream
```

The driver prepares only its fresh source fixture, applies four separate PostgreSQL transactions, and prints the committed SQLite Sales bag and position. Independent PostgreSQL comparisons and Q4 EXISTS checks stay in the fixture. The corrected driver uses the existing normal `quit` path; its successful fixture drain verifies slot retirement and mutation finality before the supervised replacement starts. The final redacted trace is [live-run-graceful.jsonl](live-run-graceful.jsonl). The initial sandbox-only Docker socket preflight failure is [failure-docker-sandbox-preflight.log](failure-docker-sandbox-preflight.log); it created no fixture. Clean-checkout clone/build effort and launch-to-first-display are separately recorded in [onboarding.json](onboarding.json). Historical successful traces remain in [live-run.jsonl](live-run.jsonl) and [live-run-first-pass.jsonl](live-run-first-pass.jsonl). The earlier one-second manual-stop timeout and its exact-resource cleanup evidence remain in [failure-manual-stop.log](failure-manual-stop.log) and [cleanup-manual-stop-verified.log](cleanup-manual-stop-verified.log). Other preserved failed attempts are [failure-preflight.log](failure-preflight.log), [failure-harness.log](failure-harness.log), [failure-workspace-binary.log](failure-workspace-binary.log) and [failure-doc-links-local.log](failure-doc-links-local.log).

## Acceptance matrix

| Criterion | Result | Evidence |
|---|---|---|
| One documented command after prerequisites, safe teardown, first-display time | **Pass** | On a clean checkout, clone + gated offline build took 71.838 s on the prepared host. The separate script-launch-to-first-display interval was 4.845 s. `cleanup_verified` followed normal teardown. |
| Five complete Sales states match PostgreSQL at exact cuts | **Pass** | Seed North / 1 / 1,000; step 1 West / 2 / 3,000; step 2 West / 2 / 2,850; step 3 West / 1 / 1,850; step 4 West / 2 / 2,350. Each row multiplicity is 1. The client bag was compared at its committed position before the next source transaction. Q4 EXISTS (`r4`) was independently checked at all five cuts. |
| Same-grant disconnect and live resume | **Pass** | Step 1 was acknowledged; client closed; step 2 committed while disconnected; reopen reused generation 1, binding and SQLite cursor at step 1. Step 2 arrived as a live unit, not a snapshot. The display stayed stale through transport reconnect and cleared after the complete unit/cursor commit. |
| Supervised replacement and explicit reacquisition | **Pass** | Normal `quit` exited cleanly. The fixture drained with no active slot, pending PUTs, unresolved PUTs or inflight operations; the retired slot was inactive and confirmed at the acknowledged step 3 cut `25269976`. Old pull returned `RS_CURSOR_EXPIRED`. The driver issued the new registration request only after at least 5.110 s from the original registration; the timer stops immediately before the request, so this is a lower bound. It then asserted a different binding and generation 2. Its complete step 3 snapshot and independently checked client bag committed at the unchanged position `[4, 25269976]`. Step 4 arrived live at `[5, 25270168]`. No protected signed Ack remained unsettled at replacement. |
| Measurements, operator actions and obstacles | **Pass** | The complete run records clone/build onboarding effort, launch-to-first-display, all four transaction commit-to-display times, disconnect and writer-restart durations, peak RSS, Silo requests/bytes, and zero manual mid-run interventions. Snapshot-apply-to-display was not separately measured; the charter requires transaction commit-to-display measurements. |
| Failure controls and cleanup | **Pass with preserved failures** | The corrected complete run exited 0, verified slot retirement and logged `cleanup_verified`. The original bounded-stop timeout and exact-resource cleanup evidence remain. A later sandbox socket preflight stopped before fixture creation; the host-access run is the one complete corrected-candidate demonstration. Earlier preflight, harness and binary-configuration failures remain linked below. |

## Measured results

Environment: macOS 27.2.1 arm64, Python 3.9.6, Rust/Cargo 1.101.0, PostgreSQL 18.7 (`server_version_num=180007`), Docker Desktop 29.10.1, and Silo image `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`. The corrected successful fixture pinned source revision `d5dba345e7df37b93f6f29824d9265bef921c7e2`, source-tree digest `76726a9d31accabe8ff5a2db99ec9495db00ac58152338eaf72d9d47ff6d32c4`, and binary SHA-256 `c9c1e01f24b3b0d5ee98aae49c158175ec771198275f9c331413b24d25878633`.

| Measurement | Result |
|---|---:|
| Clean checkout clone | 12.694 s |
| Gated offline build | 58.783 s |
| Checkout to binary ready | 71.838 s |
| Launch to first seed display (binary already built) | 4.845 s |
| Seed cleanup commit to first display | 1.404 s |
| Step 1 commit to display | 0.234 s |
| Step 2 commit to display | 0.233 s |
| Step 3 commit to display | 0.297 s |
| Step 4 commit to display | 0.239 s |
| Client disconnected (close to same-state reopen) | 0.232 s |
| Graceful writer stop to replacement writer ready | 1.024 s |
| Original registration to immediately before new registration request | At least 5.110 s |
| Largest per-worker `peak_rss_bytes` at process exit | 37,371,904 B (about 35.6 MiB) |
| Cumulative child high-water RSS | 54,345,728 B (about 51.8 MiB) |
| Silo proxy requests | 646 |
| Silo request / response bytes | 417,397 B / 729,987 B |
| Peak Silo objects / bytes | 36 / 41,085 B |

Clone/build onboarding and launch-to-first-display are separate measurements: 71.838 s to a binary-ready clean checkout, then 4.845 s from script launch to display. These used an already prepared host with an offline dependency cache; they do not measure installing PostgreSQL, Docker or Rust. Silo totals cover the whole disposable fixture run, not a provider bill or per-transaction cost. No performance target was set. There were no manual operator actions after launch. Earlier successful runs took 3.782 s and 5.488 s to first display; these samples show prepared-host variation, not a service-level target.

The complete trace's `snapshot_to_display_seconds` field has been renamed to `render_only_seconds`: it measured only the final render call because the timer began after apply and verification. No end-to-end replacement-snapshot latency is claimed; it is not a charter acceptance measurement.

## Obstacles and preserved failures

1. The first preflight wrote its evidence log inside the checkout while the fixture was pinning the source tree. The source digest check stopped before subscription data was used. The failure remains in [failure-preflight.log](failure-preflight.log). Moving run output outside the checkout fixed the pin race. The exact empty Silo fixture was removed with the repository's label/custody-checked cleanup helper.
2. A later harness attempt passed a Sales bag keyed by tuples into the fixture's JSON-only `equal()` helper, which raised `TypeError` before grant registration. The failure remains in [failure-harness.log](failure-harness.log). The harness now compares those Python bags structurally. Its labeled Silo container/network and private key files were removed after the fixture cleanup helpers verified their identities, modes and ownership. The first cleanup-helper invocation lacked `PYTHONPATH=scripts` and made no resource changes; adding that module path let the exact cleanup complete.
3. The workspace test run rebuilt `target/debug/rockstream` without `test-publication-gate`; its first native startup exited before registration. This attempt remains in [failure-workspace-binary.log](failure-workspace-binary.log). Rebuilding with the documented feature restored the pinned binary and the final run completed. The failure was in local build sequencing, not a Sales mismatch.
4. The historical instrumentation-boundary run passed the seed and first three transaction comparisons, then the reused supervised writer harness failed to observe two idle proxy samples within its existing one-second stop window (`handlers=1`, `operations=0`). It stopped and preserved the failure. The fixture and private keys were reconciled by exact identity with repository cleanup helpers; the remaining-resource check is retained in [cleanup-manual-stop-verified.log](cleanup-manual-stop-verified.log). The corrected driver now uses normal `quit` and the same post-exit drain/finality checks; its complete run passed without changing that one-second deadline.
5. The first invocation on the clean checkout could not access the Docker Desktop socket inside the sandbox and exited in `check_exclusion()` before fixture creation. The traceback is retained in [failure-docker-sandbox-preflight.log](failure-docker-sandbox-preflight.log). A read-only host check confirmed the expected daemon; the one complete live run then passed with host socket access. No container, network or fixture key was created by the sandbox failure.
6. The standalone documentation link test could not start because official Lychee 0.24.2 was not installed on `PATH`; zero test cases ran. Its output is retained in [failure-doc-links-local.log](failure-doc-links-local.log). Hosted required checks are the integration gate for the documentation change.

None of the retained failures was a PostgreSQL/Sales mismatch. The corrected candidate demonstrated all five states and cleanup. The expected-row oracle never feeds the dashboard display path.

## Follow-up and limits

The prepared-host clean checkout measured clone/build effort and the runner measured launch-to-first-display separately; setup on an unprepared host is still unknown. The [native quickstart](../../docs/reference/native.md#ms-149-regional-sales-dashboard) documents Docker Desktop socket access and why sandboxed launch can fail before any fixture exists. No partner workload, acceptable real disconnect distribution, incumbent baseline or economic result was measured. No successor milestone or production claim is authorized.
