# MS-151 prepared-host preflight — 2026-12-30

## Disposition

**Blocked before build and fixture creation.** The authorized diagnostic was not invoked. The one reserved live attempt remains unspent. No PostgreSQL fixture, diagnostic output directory, container, or network was created by this preflight. The historical pilot's exact first-display elapsed time and cause remain unknown; no new phase timing or correctness result exists.

The execution candidate stayed pinned at `c30afb3836a8eb849528f437c092c49044f7ee44` in a clean isolated checkout. It was not changed. The working checkout at `9adaf4877d18764c643cdf2e925df57d6bc4fb40` contained an unrelated untracked `upload.sh`; it was left untouched and excluded from the isolated candidate.

## Environment observations

| Check | Observation |
| --- | --- |
| Docker context and daemon | `desktop-linux`; expected daemon ID `5cfbcc23-d323-498f-a0bd-d841b48ff27a`, Docker Desktop 29.10.1; server architecture `aarch64`, 10 CPUs, 15.63 GiB reported memory. |
| Running containers | `vigorous_joliot` (`pg_trickle_e2e:latest`) and `pgt-cdc-reinit-pgtest-a447bf1-runas` (`pg_trickle_builder:cdc-reinit-a447bf1`). Neither had the MS-151 fixture label. Both were left running and untouched. |
| Owned Docker fixture inventory | `docker ps -aq --filter label=rockstream.ms110.fixture` and the corresponding `docker network ls` label filter returned no IDs. The network listing contained only Docker's default `bridge`, `host`, and `none`. |
| Resource contention | A one-shot Docker stats read showed the `pgt-cdc-reinit…` container active at 37.30%, 98.29%, then 157.92% CPU across observations (memory 1.716 GiB, 1.521 GiB, then 847.6 MiB). A process snapshot also showed active Rust compilation and a busy Docker VM. These were unrelated, unlabelled workloads; no attempt was made to identify or stop their owners. |
| Process preflight | The diagnostic's exact `ps -A -o pid=,ppid=,time=,rss=` command exited successfully. RTK condensed the large output, so a complete raw process listing was not retained. A separate top-30 CPU snapshot confirmed active competing work. |
| PostgreSQL binaries | All resolved to `/opt/homebrew/Cellar/postgresql@18/18.7/bin`, report 18.7, and were SHA-256 checked: `psql` `e9a0d6fdcbe01f711f50630277beb072b2a62ba9d27830020814c9ca75edac6f`; `initdb` `eecffa6baacd1ab5c4133662c8fa8299b4956f43c1cd2c88fbe3921f1a5d473e`; `pg_ctl` `b6cb9e907240b094be4b31fb2f1088246079507adcd5cc392442d71a4e9c84b0`; `postgres` `ce4ee5a2aa52bc5712b029912ecd4b42d92e8f4706450ec4bc8ff7614f881048`. The binaries share one installation. Their version output includes `(Homebrew)`; no separate package attestation was collected. |
| Source | `git rev-parse HEAD` matched `c30afb3836a8eb849528f437c092c49044f7ee44`; `replacement.source_pin` returned tree digest `c985746b9c1f8b088f59ceb97feeccd7b6b11836ba3650464463841269a1086f`. |
| Rust toolchain | The pinned checkout selects `1.100.1-aarch64-apple-darwin`. Cargo metadata and the CLI build were not run, so locked offline dependency availability and build provenance remain unverified. |
| Cache state | Not measured. OS cache remains unknown; no cache flush or PostgreSQL configuration change occurred. |

The previous preflight observations in #863 were not reused as current identity evidence. The two active containers are not inferred to be MS-151 resources or to belong to #804/#814. #804 is assigned to another repository owner; #814 remains open. No competing container or process was modified.

## Independent exact-candidate review

Fresh-context verifier `/root/ms151_exact_review` read the required policies and P0 and reviewed the exact pinned diagnostic, direct-client, PostgreSQL custody, and failure paths. Its result was to **not spend the attempt yet**.

In `scripts/native_ms151_diagnostic.py`, `verify_server_executable` runs `ps -p PID -o comm=`, then resolves the result as a path and hashes it. Darwin `comm` is a command/title field, not a reliable executable-path interface. A host probe for the already-running wrapper process returned `rtk`, not a path; no PostgreSQL process was started, so this concern was not experimentally confirmed for the fixture PID. The reviewer considers it a likely failure after PostgreSQL starts, when the fixture would already exist and the one attempt would be consumed. The candidate's mocked tests do not cover that host behavior. This exact-candidate check is therefore a blocker until the identity method is fixed in an appropriately authorized candidate or an allowed prepared-host observation establishes it works.

The reviewer found the one-seed/one-read dispatch and conservative cleanup structure otherwise consistent with the authorized boundary. It also found that the `temporary_directory` trace phase wraps creation of a context-manager object; `mkdtemp` happens later on entry, so the phase does not measure directory creation. This does not supply any missing timing from the historical pilot.

The reviewer ran the existing offline comparator tests (29 passed) and fast selector tests (20 passed). It did not run Docker, PostgreSQL, a fixture, or the diagnostic. Its review does not establish host readiness. The earlier #869 pre-merge policy-reading gap and later post-merge policy/remediation recheck remain preserved in the existing handoff; that later recheck is not a substitute for this exact-candidate review.

The #863 issue record notes a failed current-main G2 npm/tar advisory run. The independent review found no npm lockfile or npm runtime path in the pinned MS-151 diagnostic; this is a static applicability assessment only. The failed current-main workflow remains failed and is not claimed as green.

## Attempt and cleanup accounting

The diagnostic command was not run, its output path was not created, and a read-only `/private/tmp/ms151-pg-*` inventory found no PostgreSQL fixture directories. The harness-scoped Docker label inventories were empty. No diagnostic cleanup was required. This establishes that this preflight did not consume the allowance; the earlier pilot remains preserved and is not retried.

## Recommendation

**Defer the live diagnostic as blocked.** Do not run the pinned command while its post-start server identity check is unresolved or the host is under substantial unrelated test/compile load. Any candidate correction needs separate authorization, exact review, and its own allowed evidence path; this report does not authorize another run or a candidate switch. MS-151 remains unaccepted, #863 stays open, MS-152 remains conditional, MS-200 remains paused, MS-150 remains reserved for Flight SQL, and Kafka/MS-210 remain deferred. No comparative performance, economics, or production-readiness claim follows.
