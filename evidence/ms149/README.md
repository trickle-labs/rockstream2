# MS-149 regional Sales dashboard dogfood

**Status:** A complete live demonstration passed once. A later run with a corrected post-registration throttle timer passed the seed and first three transactions, then timed out in the existing one-second manual-stop idle fence before replacement; that failure was preserved and the exact fixture was reconciled. Independent implementation review, applicable CI and integration are pending. Formal maintainer acceptance has not been requested or granted.

**Authority and boundaries:** Maintainer-approved [proposal PR #857](https://github.com/trickle-labs/rockstream2/pull/857), integrated at `817d039c2532ad70215c5f05796334c15af56c60`; tracking issue [#858](https://github.com/trickle-labs/rockstream2/issues/858). The fixture used the accepted `ms147-v1/` + MS-148 extended supervised profile, official unmodified SlateDB 0.18.1 and the existing five-result/Q4 EXISTS configuration. No engine, storage, subscription contract, format, workload limit or dependency changed. MS-200 remains paused. This local developer run is not production qualification.

## Reproduction

On the prepared macOS host, build the existing gated debug binary and launch the disposable run:

```sh
cargo build --package rock-cli --locked --offline --features test-publication-gate
python3 -Bu scripts/native_ms149_dashboard.py target/debug/rockstream
```

The driver prepares only its fresh source fixture, applies four separate PostgreSQL transactions, and prints the committed SQLite Sales bag and position. Independent PostgreSQL comparisons and Q4 EXISTS checks stay in the fixture. A normal exit verifies slot retirement and removes the disposable PostgreSQL and Silo resources. The complete redacted trace for the latest full pass is [live-run.jsonl](live-run.jsonl); an earlier complete pass is [live-run-first-pass.jsonl](live-run-first-pass.jsonl). A later instrumentation run reached the seed and first three transactions, then the existing one-second manual-stop idle fence timed out; its preserved failure is [failure-manual-stop.log](failure-manual-stop.log). Failed preflight, harness and binary-configuration attempts remain in [failure-preflight.log](failure-preflight.log), [failure-harness.log](failure-harness.log) and [failure-workspace-binary.log](failure-workspace-binary.log).

## Acceptance matrix

| Criterion | Result | Evidence |
|---|---|---|
| One documented command after prerequisites, safe teardown, first-display time | **Pass** | Docs show build + one launch command. Seed appeared 5.488 s after script launch; build time is excluded. `cleanup_verified` follows normal teardown. |
| Five complete Sales states match PostgreSQL at exact cuts | **Pass** | Seed North / 1 / 1,000; step 1 West / 2 / 3,000; step 2 West / 2 / 2,850; step 3 West / 1 / 1,850; step 4 West / 2 / 2,350. Each row multiplicity is 1. The client bag was compared at its committed position before the next source transaction. Q4 EXISTS (`r4`) was independently checked at all five cuts. |
| Same-grant disconnect and live resume | **Pass** | Step 1 was acknowledged; client closed; step 2 committed while disconnected; reopen reused generation 1, binding and SQLite cursor at step 1. Step 2 arrived as a live unit, not a snapshot. The display stayed stale through transport reconnect and cleared after the complete unit/cursor commit. |
| Supervised replacement and explicit reacquisition | **Pass in the complete run** | Step 3 was acknowledged before shutdown. The old slot was inactive at the step 3 cut with zero pending/unresolved mutations. Old pull returned `RS_CURSOR_EXPIRED`. Generation 2 acquired a new binding 5.082 s after the original registration event (derived from the two registration timestamps in the trace); a complete step 3 snapshot committed at the unchanged cut before the dashboard reported caught up. Step 4 arrived live. No protected signed Ack remained unsettled at replacement. |
| Measurements, operator actions and obstacles | **Pass** | The complete run records launch-to-display, all four transaction commit-to-display times, disconnect and writer-restart durations, peak RSS, Silo requests/bytes, and zero manual mid-run interventions. Snapshot-apply-to-display was not separately measured; the charter requires transaction commit-to-display measurements. |
| Failure controls and cleanup | **Pass with preserved timeout** | The complete run exited 0, verified slot retirement and logged `cleanup_verified`. The later bounded-stop timeout is retained; its exact labeled Silo resources and private fixture keys were reconciled with repository custody helpers. Three other failed attempts are retained and described below. |

## Measured results

Environment: Darwin 27.2.0 arm64, Python 3.9.6, Rust/Cargo 1.101.0, PostgreSQL 18.7 (`server_version_num=180007`), Docker Desktop 29.10.1, and Silo image `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`. The final successful fixture pinned source revision `817d039c2532ad70215c5f05796334c15af56c60`, source-tree digest `2af5be76889b9bf37a82dd2e878232b5cfa9333c75258c905f761d896c046f53`, and binary SHA-256 `ca9764af13ff22752c8b610c4ca992b9cabe077ebf9091b2def057b977b329af`.

| Measurement | Result |
|---|---:|
| Launch to first seed display (binary already built) | 5.488 s |
| Seed cleanup commit to first display | 1.674 s |
| Step 1 commit to display | 0.252 s |
| Step 2 commit to display | 0.470 s |
| Step 3 commit to display | 0.263 s |
| Step 4 commit to display | 0.279 s |
| Client disconnected (close to same-state reopen) | 0.249 s |
| Old writer stop to replacement writer ready | 1.398 s |
| Original registration event to new registration event | 5.082 s (derived from the two exact event timestamps) |
| Largest per-worker `peak_rss_bytes` at process exit | 37,355,520 B (about 35.6 MiB) |
| Silo proxy requests | 600 |
| Silo request / response bytes | 388,143 B / 673,095 B |
| Peak Silo objects / bytes | 33 / 38,615 B |

Silo totals cover the whole disposable fixture run, not a provider bill or per-transaction cost. No performance target was set. There were no manual operator actions after launch. The earlier successful run took 3.782 s to first display; these two samples show prepared-host variation, not an onboarding estimate.

The complete trace's `snapshot_to_display_seconds` field has been renamed to `render_only_seconds`: it measured only the final render call because the timer began after apply and verification. No end-to-end replacement-snapshot latency is claimed; it is not a charter acceptance measurement.

## Obstacles and preserved failures

1. The first preflight wrote its evidence log inside the checkout while the fixture was pinning the source tree. The source digest check stopped before subscription data was used. The failure remains in [failure-preflight.log](failure-preflight.log). Moving run output outside the checkout fixed the pin race. The exact empty Silo fixture was removed with the repository's label/custody-checked cleanup helper.
2. A later harness attempt passed a Sales bag keyed by tuples into the fixture's JSON-only `equal()` helper, which raised `TypeError` before grant registration. The failure remains in [failure-harness.log](failure-harness.log). The harness now compares those Python bags structurally. Its labeled Silo container/network and private key files were removed after the fixture cleanup helpers verified their identities, modes and ownership. The first cleanup-helper invocation lacked `PYTHONPATH=scripts` and made no resource changes; adding that module path let the exact cleanup complete.
3. The workspace test run rebuilt `target/debug/rockstream` without `test-publication-gate`; its first native startup exited before registration. This attempt remains in [failure-workspace-binary.log](failure-workspace-binary.log). Rebuilding with the documented feature restored the pinned binary and the final run completed. The failure was in local build sequencing, not a Sales mismatch.
4. The latest instrumentation-boundary run passed the seed and first three transaction comparisons, then the reused supervised writer harness failed to observe two idle proxy samples within its existing one-second stop window (`handlers=1`, `operations=0`). It stopped and preserved the failure rather than retrying. The fixture and private keys were reconciled by exact identity with repository cleanup helpers; the remaining-resource check is retained in [cleanup-manual-stop-verified.log](cleanup-manual-stop-verified.log). This is an inconclusive final reacquisition attempt, not a PostgreSQL/Sales mismatch.

None of the retained failures was a PostgreSQL/Sales mismatch. The complete live run demonstrated all five states and cleanup. A later run with the corrected throttle measurement reached step 3 but did not finish replacement and cleanup autonomously; its exact resources were reconciled safely. The expected-row oracle never feeds the dashboard display path.

## Follow-up and limits

The prepared-host run demonstrates the example after prerequisites, not onboarding from an unprepared checkout. The existing workload record recommends one fresh-checkout developer rehearsal focused on PostgreSQL/Docker/Silo prerequisites and safe cleanup before deciding whether to consolidate the local quickstart. No partner workload, acceptable real disconnect distribution, incumbent baseline or economic result was measured. No successor milestone or production claim is authorized.
