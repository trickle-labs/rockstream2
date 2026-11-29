# Prospective G0.1 ordinary-PR timing observation plan

This plan records a repeatable observation, not a new release gate or a pass.
The existing [delivery objective](../../docs/design/development-workflow.md#1-fast-and-safe-delivery)
and [G0.1 exit criteria](../../docs/planning/qualification.md#g0-feasibility-decisions)
remain authoritative. The [preliminary record](preliminary.md) explains why
selected historical runs and same-head reruns do not establish the ordinary-PR
distribution.

## Boundary and population

Start at GitHub's server-recorded `merged_at` UTC timestamp for the PR that
integrates this plan into `main`. Record that PR number, `merged_at`, and its
GitHub-reported merge commit before collecting. The planned observation window
is the next 14 elapsed days, half-open from `merged_at` to the same UTC time 14
days later. Independent review may assess available evidence earlier; this
observation runs alongside other work; completing the sample or attaining the
timing objective is not a prerequisite for the G0.1 decision or G1.
Record every `pull_request`-triggered Fast checks run created in the window,
including runs on PRs opened earlier, and every attempt of those runs. Do not
manufacture PRs or rerun checks for this study. After the window closes, allow
up to 24 hours to capture terminal states; mark anything still incomplete or
unavailable as censored. Capture attempts that start after the window for runs
created within it separately, with their request timing if independently known.

Freeze the workflow path `.github/workflows/fast.yml`, its content hash and the
required job set (`fast`) from the plan's integration commit. Record each
run's workflow content hash and head/base and checkout identities where
available. A workflow or required-job change creates a new stratum: retain all
records, report each stratum separately, and do not pool them without an
independent review. A checkout identity change is also recorded and assessed;
ordinary PR heads are expected to differ. No historical run is backfilled into
the prospective window.

Classify each run from its immutable, recorded base and head commit IDs and
their changed-file diff before interpreting timings: documentation/evidence-only
changes, high-risk changes affecting
protocol, durable state, security, compatibility or architecture, and other
implementation changes (ordinary). If a PR spans categories, use the highest
risk; if its exact run-specific base/head or diff cannot be established, mark
it unclassified. Current PR files are contextual only and cannot classify a
superseded revision. Record the decision and basis, rather than silently
excluding a case. Main pushes,
reruns and superseded revisions are reported separately; a superseded original
run remains in the count and outcome table. Canceled, failed, incomplete and
missing cases remain visible and are never replaced with successes.

## Capture and calculation

Retain the exact read-only collection commands and UTC collection times, PR
metadata, run-specific immutable head/base and their comparison, the frozen
workflow and hash, all matching run metadata, and attempt-specific job and
check identities, timestamps and conclusions. Also collect `push`-triggered
Fast checks runs on `main` created in the same window for the separate main
stratum. Paginate API results and record empty pages or counts so omissions
can be detected; an unavailable page or API error is missing evidence, never
an empty page. For example, use
`gh api --paginate 'repos/trickle-labs/rockstream2/actions/workflows/fast.yml/runs?per_page=100&event=pull_request'`,
`gh api --paginate 'repos/trickle-labs/rockstream2/actions/workflows/fast.yml/runs?per_page=100&event=push'`,
`gh api --paginate 'repos/trickle-labs/rockstream2/compare/BASE...HEAD?per_page=100'`,
and `gh api --paginate 'repos/trickle-labs/rockstream2/actions/runs/RUN/attempts/ATTEMPT/jobs?per_page=100'`
with actual IDs substituted. Capture each run and each available attempt's
metadata as well; record errors and missing pages rather than treating them as
empty. The compare API can limit the returned file list: establish its
completeness from available metadata or a complete immutable local comparison;
otherwise mark the run unclassified. Capture public metadata, not credentials
or unredacted secret-bearing logs. Record job/runner/cache details available
from those responses and do not infer cache warmth if it is not observed.

For attempt 1, calculate queue from run creation to the first required job's
start, each required job's execution, and wall time from run creation to the
last required job's completion. Include queue in wall time. Original run
creation is not the start of a later attempt: report reruns separately and
calculate their queue-inclusive wall only if an independently recorded request
or attempt-creation time is available. Reject impossible or missing timestamps
and unexpected/missing job sets as missing measurements, not zero or success.
Retain failures and cancellations with measurable completions as their actual
outcomes; report incomplete/censored attempts and their denominator explicitly.

Report the ordinary original-run sample by workflow stratum, number of distinct
PRs and attempts, outcomes, superseded status, missing/censored count, and
sample median and nearest-rank P95 of measurable wall times. Report queue and
execution separately, and show documentation-only, high-risk, unclassified,
rerun and main-push observations separately. Quantiles describe the measurable
sample only; their selection and censoring can bias them. Compare to the
existing median under 5 minutes and P95 under 10 minutes without subtracting
queue or interpreting a canceled/missing result as a pass.

## Stopping and review

An independent reviewer may assess and report the evidence at any time,
including an early inconclusive result or a sufficiency decision against the
existing criteria; this plan does not require waiting for the window to close.
If collection continues, stop enrolling runs at the end of the 14-day window,
complete the 24-hour capture allowance, and publish the full evidence and
collection limitations.
Twenty distinct ordinary PRs is a practical observation target, not a new
acceptance threshold or a claim of statistical confidence. If fewer arrive,
still stop and report the available data and uncertainty; do not create work to
fill the sample. Do not drop slow runs to hit the objective or retry assertion
failures into green. An independent reviewer assesses population classification,
completeness, censoring, representativeness, workflow changes and sufficiency
against the existing acceptance criteria; missing or insufficient evidence
remains inconclusive. A separate successful exact-integration check is still
required. The completed milestone remains subject to the owner's review.
