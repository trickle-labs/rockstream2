# G0.1 scoped correctness decision

**Verdict: pass for the scoped correctness criteria, subject to applicable
checks on the decision's integration revision.** Independent review covered the
recorded evidence and its limitations. The owner-directed policy keeps the
queue-inclusive CI timing objective and ongoing measurement, without making
representative ordinary-PR timing or attainment a prerequisite for this
correctness decision. No timing pass or overall G0 qualification is claimed.

## Local observation

The retained [fast-check log](local-ac868514-fast.log) (SHA-256
`aff64e84f46bdaba8b6039341c464d6cb2c5adcf3769e19ff043a0956fc9efbf`)
and [metadata](local-ac868514-fast.json) (SHA-256
`964343aff33873bada13364a1674b596bcf920d7e7b4ac7e47b5af93c8176617`)
record `scripts/check-fast.sh` exiting 0 in 2.242 seconds with a warm build;
the metadata reports a disposable loopback `postgres:17.6` container and
its subsequent removal. Server version and cleanup were not independently
captured. The log reports 21 kernel
unit tests, one batch-oracle unit test, a kernel compile-fail doctest, ten
Python tests and three local probe tests passed. Direct and transitive
synthetic dependency negatives, the omitted cross-term negative and PostgreSQL
comparisons at all frozen complete cuts passed. The duration is a local
observation, not queue-inclusive CI timing or a process performance claim.

The run metadata reports source revision
`ac8685147f6dda5f1e2f4708cc4fd150e7ca3ff4` and PostgreSQL image ID
`sha256:00bc86618629af00d2937fdc5a5d63db3ff8450acf52f0636ec813c7f4902929`.
[Post-run HEAD](local-ac868514-post-head.txt), [status](local-ac868514-post-status.txt)
and [image ID](local-ac868514-image-id.json) were captured after the run and
are not a pre-run source or image manifest. The donor register is seeded, not
exhaustive; no donor implementation was imported or executed, and dependency
closure and notices remain required before a future port. The dependency
negative controls use synthetic graphs; they are not a Cargo manifest mutation.

## Exact main integration

The push-triggered [hosted fast check](https://github.com/trickle-labs/rockstream2/actions/runs/46260161054)
passed on `ac8685147f6dda5f1e2f4708cc4fd150e7ca3ff4`. The job ran from
12:09:48 to 12:10:43 UTC on 2026-11-29; the run was created at 12:02:03,
so run creation to job completion was 8 minutes 40 seconds, including queue. This is one correctness
observation, not a timing-objective pass. The retained public
[run metadata](ci-ac868514-run.json), [job metadata](ci-ac868514-job.json)
and [selected log lines](ci-ac868514-selected.log) have SHA-256 values
`3d776293c44f00fa848d41d9c72408e2def63af6c25d73aa447c51b4803035ba`,
`3c5ef2fa005680f9a918d16a40b10a7239841c6ce6f56b1e7ec72c29db28df25` and
`2892e23be8e7543117d28f5412ecedc200ea166d4f192e8a9ffe5456cc8f5317`.
The log is a filtered selection, not the full hosted job log. It records the
same test counts and negative-control and PostgreSQL check messages as the
local observation. The earlier [preliminary evidence](preliminary.md) and
queue-inclusive timing limitations remain valid. This decision does not
qualify G0, G1, a runtime profile, a provider, or a release.
