# G1 preparation: test-pyramid baseline (2026-11-30)

Refs [#95](https://github.com/trickle-labs/rockstream2/issues/95).
This is an observation and command-interface change, not a new gate or an
efficiency pass. G0 is closed within [#16](https://github.com/trickle-labs/rockstream2/issues/16).
G1 integration still follows the existing policy or a separately reviewed
maintainer decision. No branch settings, Azure resources, product contracts,
or required suites are changed here.

## Exact-main hosted observation

Base: `28cec360e990eaa2a6656fec6e623165501f742e`.
[Fast checks run 46453718583](https://github.com/trickle-labs/rockstream2/actions/runs/46453718583),
push event, first attempt, both jobs successful. Read the public GitHub Actions
run and jobs metadata on 2026-11-30 through the GitHub connector. Reproduce
with `gh api repos/trickle-labs/rockstream2/actions/runs/46453718583` and
`gh api repos/trickle-labs/rockstream2/actions/runs/46453718583/jobs`.
Workflow blob: `51111c6a491c30a9486f6991970cc2401d9183c1`.
All timestamps UTC.

This historical run used PostgreSQL 17.6. The candidate now selects
PostgreSQL 18.7; the historical observations remain evidence only for the
original workflow and are not measurements of the new service version.

| Observation | Start | End | Elapsed |
| --- | --- | --- | ---: |
| Run creation to first required job start | 15:44:06 | 16:03:07 | 19m 01s |
| [g0-2-probe job 141970862644](https://github.com/trickle-labs/rockstream2/actions/runs/46453718583/job/141970862644) | 16:03:07 | 16:06:40 | 3m 33s |
| Standalone storage Rust test step | 16:03:26 | 16:05:53 | 2m 27s |
| Silo smoke step | 16:05:53 | 16:06:38 | 45s |
| [fast job 141970863170](https://github.com/trickle-labs/rockstream2/actions/runs/46453718583/job/141970863170) | 16:06:43 | 16:07:48 | 1m 05s |
| Initialize PostgreSQL containers | 16:06:44 | 16:07:05 | 21s |
| Run fast checks step | 16:07:16 | 16:07:45 | 29s |
| Creation to last required job completion | 15:44:06 | 16:07:48 | 23m 42s |
| Creation to run updated_at | 15:44:06 | 16:07:49 | 23m 43s |

Queue from run creation to fast job start was 22m 37s. This includes
time while the other job ran; do not add overlapping queue durations.
The first wait dominates this observation; the jobs happened to execute
nearly sequentially. No conclusion about the cause of runner allocation,
cache warmth, cold/warm compilation, representative PR median/P95, or costs
follows from this one main push.

Retain the [prospective timing plan](prospective-timing-plan.md) and its
original population/stratum. For the current workflow record both required
jobs (fast and g0-2-probe) as a distinct stratum, rather than applying the
older fast-only job set. For any subsequent workflow or selection change
freeze the actual job set and workflow hash, retain incomplete/failed/canceled
runs, and preserve queue-inclusive wall time. Record clean and warm local
runs separately using the same pinned toolchain and declared services.

## Current test placement

| Check | Layer and dependency | Routine disposition |
| --- | --- | --- |
| Workspace Rust tests, including W1-G oracle and spike | In-process semantic/component; Rust | Fast; focused offline iteration |
| Cross-term / donor negative control | Independent Python bag check; no service | Fast; semantic iteration |
| Root Python tests | Checker and negative controls; some exercise real Cargo metadata; PostgreSQL malformed-fixture checks reject before database access or use an accepting stub | Fast; workspace |
| Workspace formatting, Clippy, all-features dependency graph | Build/static boundary; Cargo | Fast; workspace |
| PostgreSQL W1-G comparison | Real external SQL oracle; pinned service | Full fast baseline; focused SQL/semantic boundary |
| G0.2 Python tests | Storage probe harness/validation | Full fast baseline; standalone local mode |
| Standalone SlateDB Rust + Silo smoke | Real dependency and local process/storage boundary; Docker for Silo | Existing separate hosted job; still run on every PR/main |
| Quint G0 model, real Azure and later G2 qualification | Protocol/real-provider evidence | As required by owning contract; not newly added to ordinary fast checks |

Existing W1-G expected values and independent checkers remain unchanged.
No test is removed, demoted, or marked not applicable by this change.

## First bounded improvement

The full command retains the exact original eight-command order. Add
semantic/workspace/probe-python/postgres modes, timing output, invalid-mode
rejection and a dispatcher regression. Five new Python test methods
exercise default/explicit full mode, focused modes, failure at each of the
eight steps, invalid arguments and help. They use command stubs, not a
simulated correctness oracle. Local `sh -n scripts/check-fast.sh` and
`python3 -B -m unittest discover -s tests -p 'test_fast_commands.py'`
passed in an isolated Linux shell/Python environment; the latter took
approximately 0.22 seconds in one run. Removing the cross-term invocation
from the dispatcher caused the test suite to fail (six subtest failures);
restoring it passed. This proves command wiring, not product correctness.

Cargo, PostgreSQL, full repository and network access were unavailable in
that environment. No new Rust, real PostgreSQL or Silo result, or local
full-suite warm/cold benchmark, is claimed. Hosted checks, independent review
and exact-integration evidence remain required.

## Next work under #95

- Measure clean/warm local workspace and full runs (after bootstrap), separate
  build and suite time, and record the slowest steps. Continue the prospective
  queue-inclusive CI sample; investigate runner capacity before buying or
  adding infrastructure.
- Cancel superseded PR runs only, preserve main evidence. Keep both jobs
  until an independently reviewed dependency map, documentation checks and
  stable aggregate gate can prove safe selection. Unknown/mixed changes,
  manifests, locks, shared fixtures/scripts, selector/workflow and checker
  changes broaden or fail closed. Test missing, failed, canceled and skipped
  required results, and a deliberately wrong selector.
- Grow bounded deterministic properties in P1.1–P1.3 and P1.5
  ([#141](https://github.com/trickle-labs/rockstream2/issues/141),
  [#142](https://github.com/trickle-labs/rockstream2/issues/142),
  [#143](https://github.com/trickle-labs/rockstream2/issues/143),
  [#145](https://github.com/trickle-labs/rockstream2/issues/145)).
  Prefer pure exact comparisons at every complete cut, then targeted
  PostgreSQL adapter checks. Preserve failing seeds and independent
  negative controls; do not create a second engine or a fixed test-count ratio.
- After a reviewed change to CI selection, compare like-for-like timing
  strata, including failures/cancellations and remaining gaps. Attaining
  timing objectives is not a new G1 prerequisite.

The G2 provider/layout work remains [#139](https://github.com/trickle-labs/rockstream2/issues/139).
