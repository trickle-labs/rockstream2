# Rockstream 2

**A cloud-native, SQL-first incremental view maintenance (IVM) database.**

Rockstream 2 maintains exact SQL materialized views over changing data, shares computation and state across an entire workload, and separates maintenance from serving on object storage. Its core contract is simple: every published result equals the declared query evaluated at its declared input cut, within explicit numeric semantics.

## Why Rockstream 2

Existing streaming databases typically force a painful trade-off between operational complexity (running external ZooKeeper/etcd/catalog clusters), single-view duplication (maintaining separate state per view), or weak cloud economics. Rockstream 2 targets a distinct design point:

1. **Single binary, portable Kubernetes production:** Run locally with one command. Kubernetes is the sole supported production deployment platform, using one OCI image, a Helm chart and qualified object storage. No separately operated etcd, ZooKeeper, Redis, SQL catalog or proprietary cloud service is required by Rockstream. See [ADR 0016](docs/adr/0016-kubernetes-production-deployment.md).
2. **Workload-wide shared and factorized IVM:** DBSP semantics over Apache Arrow and DataFusion with shared canonical arrangements and algebraically verified partial aggregation/factorization (F-IVM) where it cuts lifetime cost.
3. **Cloud-native durability with a measured storage choice:** Object-backed authority, atomic publication and exact-parent recovery are fixed contracts. [ADR 0004](docs/adr/0004-arrangement-storage.md) selects pure SlateDB history for the initial bounded G2 profile, with signed result deltas and pending-descriptor staging. The hybrid immutable-delta/working-index/overlay layout remains unselected; full G2 qualification remains required. [ADR 0015](docs/adr/0015-azure-first-object-storage.md) records the bounded Azure storage experiment and Silo for local development and routine tests; neither establishes a production provider preference or qualification.
4. **Honest cloud latency profiles:** An **Object-Native** default (zero resident coordination, generation-fenced staging, scale-to-zero eligible) and an optional G4+ **Low-Latency Cloud** profile (embedded OpenRaft metadata tier and optional cross-AZ fast WAL tier, adopted only on measured evidence). Latency targets remain unmeasured: sub-5 ms warm cached reads, `<10 ms` strict-latest and `≤100 ms` end-to-end freshness for the optional profile. The prior ~150 ms–1.5 s object-store freshness hypothesis assumed the earlier S3-derived namespace-only publication protocol, not the selected pending-descriptor path or Azure performance. Measure the selected path including reservation and reconciliation under [ADR 0003](docs/adr/0003-publication-and-metadata.md).
5. **Exact, independently verified SQL semantics:** Checked widened integer/decimal arithmetic, retractions, `Q(empty)` initialization, and independent PostgreSQL/batch oracle verification from day one.

**Repository status:** G0 is complete and G1 is accepted for its declared semantic envelope at [the recorded baseline](VERIFICATION.md#g1-maintainer-acceptance-and-baseline). No production engine or qualified deployment profile. The Rust workspace, independent W1-G oracle, native-kernel spike and bounded Quint model have scoped evidence records. G1 acceptance does not qualify the G2 storage/runtime profile or public API/deployment capabilities; performance targets remain unmeasured hypotheses. Baseline audit was prepared against Rockstream commit [`d3f973a`](https://github.com/trickle-labs/rockstream/commit/d3f973a84f4263bedd6505039d7f469d4708c478) (`0.72.0`).

**Where to resume.** The [implementation plan](docs/planning/implementation-plan.md) points to the current milestone and its live issue. Agents choose how to deliver the authorized outcome. At [milestone review](docs/design/agent-development.md#milestone-review), the maintainer assesses the evidence and decides what to authorize next. PostgreSQL 18.7 remains the selected oracle baseline.

## Start here

For external contributors, start with [CONTRIBUTING.md](CONTRIBUTING.md) for the issue-first contribution process and development guidance.

For coding agents, [AGENTS.md](AGENTS.md) is the mandatory entry point. It requires the four foundational policies below; detailed specifications and planning remain scoped to the task.

| Foundational document | Purpose |
| --- | --- |
| [AGENTS.md](AGENTS.md) | Agent entry point and task operating instructions |
| [DESIGN.md](DESIGN.md) | Architecture, product contracts and invariants |
| [ROCK_STYLE.md](ROCK_STYLE.md) | Engineering principles and enforceable constraints |
| [VERIFICATION.md](VERIFICATION.md) | Verification architecture and correctness evidence |
| [DEVELOPMENT.md](DEVELOPMENT.md) | Workflow, CI and integration policy |

| Further reading | Purpose |
| --- | --- |
| [Requirements](docs/planning/requirements.md) | Product thesis, guarantees, target workloads, and honest profile SLOs |
| [Implementation plan](docs/planning/implementation-plan.md) | The single roadmap: gate ladder, work IDs, exit evidence, and stop/pivot signals (`G0 → G1 → G2 → G3a`, independent IVM capabilities, and profile-based `G6-S`/`G6-D`) |
| [Implementation start](docs/planning/implementation-start.md) | Two-track G0 kill-switch probes, canonical `W1-G` golden workload, and initial issue seeds |
| [Local W1-G quickstart](docs/quickstart-local.md) | Runnable single-process PostgreSQL-wire profile, supported SQL envelope, explicit resource bounds, and stop/restart recovery steps |
| [Decision records](docs/adr/README.md) | Architectural commitments, alternatives, and decision gates (`ADR 0001`–`0014`) |
| [Current-system audit](docs/research/current-system-audit.md) | Evidence-based comparison with Rockstream v1 |
| [Implementation experience report](docs/research/implementation-experience-report.md) | Lessons from Rockstream v1's delivery history, verification, and CI |

## Engineering specifications

| Document | Questions it answers |
| --- | --- |
| [Semantics and compiler](docs/design/semantics-and-compiler.md) | What does a query mean, how is it incrementalized, and what makes a rewrite safe? |
| [Consistency and storage](docs/design/consistency-and-storage.md) | What is durable, how do single-root metadata CAS, measured batching, immutable deltas, SlateDB indexes, logical MVCC, reader leases (G4), and grace-window GC work? |
| [Runtime and operations](docs/design/runtime-and-operations.md) | How do execution, memory/spill, connectors, view fault isolation, elasticity, suspension, and DR work? |
| [Agent-first development](docs/design/agent-development.md) | How do autonomous agents and human maintainers collaborate without turning review into a bottleneck? |
| [SQL and API contract](docs/reference/sql-and-apis.md) | Which capabilities arrive when, and what do reads, writes, subscriptions, and errors mean? |
| [Qualification](docs/planning/qualification.md) | How are correctness, resilience, economics, and performance proved before promotion? |
| [Migration](docs/planning/migration.md) | How do Rockstream v1 workloads move with three-way reconciliation and rollback? |
| [Risks and open questions](docs/planning/risks-and-open-questions.md) | What remains uncertain, how G0 resolves existential physics risks, and what triggers fallbacks? |
| [Research and sources](docs/research/sources.md) | Primary references, source provenance, and limits on external conclusions |

## Incremental build philosophy

Build Rockstream 2 **step by step** from one executable vertical slice. [ADR 0013](docs/adr/0013-minimum-mechanisms-and-independent-qualification.md) preserves the ambition of workload-wide cloud-native IVM while removing unrelated release dependencies: single-node production can qualify without distribution, and useful sharing/factorization can qualify without independent scheduling. Every profile keeps its full applicable correctness, recovery, security, resource and economic evidence. Each mechanism is adopted at the first gate whose acceptance needs it ([ADR 0012](docs/adr/0012-staged-mechanism-adoption.md)); every gate ends in an artifact a named audience can run. The [implementation plan](docs/planning/implementation-plan.md) is the single authority for gate contents, exit evidence, and stop/pivot signals; this is the summary.

[ADR 0014](docs/adr/0014-incremental-delivery-and-earned-complexity.md) starts metadata with a compact manifest and one operation per root CAS. Batching and paging require a measured need. The [product milestones](docs/planning/implementation-plan.md#incremental-build-sequence) follow one application through durable recovery, live PostgreSQL updates and resumable subscriptions. Use workload costs to choose where to share state, factorize computation or scale reads and maintenance. The gates below define which claims need independent evidence.

| Gate | Release artifact | Headline scope |
| --- | --- | --- |
| **G0** | Contributors | Two parallel tracks. Foundation (`G0.1`, `G0.4`): Rust workspace, fast CI, `W1-G` golden workload with an independent PostgreSQL/batch oracle, scoped native feasibility decision; unlocks G1 only after independent review. Complete physical runtime resource evidence remains a blocker to G2 preview qualification, not to starting P2.2/P2.5. Durability physics (`G0.2`, `G0.3`): pinned SlateDB on Silo and a bounded Azure read/write/process-restart test, one concise Quint model; unlocks G2 |
| **G1** | Contributors | Typed IR, exact Z-set operators, DataFusion SQL adapter, checked widened numeric/NULL/`Q(empty)` semantics, property tests; no network or cloud |
| **G2** | Design-partner developer preview | One binary, `pgwire`, durable single-node object-store state using the one selected layout, per-view fault quarantine, crash recovery, 5-minute local quickstart, OCI image and minimal Kubernetes Helm installation |
| **G3a** | First public single-node preview | `LEFT OUTER JOIN`, `DISTINCT`, semi/anti joins, delete-safe `MIN`/`MAX`, online view lifecycle, PostgreSQL CDC and resumable subscriptions; Kafka source/sink independently qualifies when selected |
| **G3b-S/F/I/P** | Independently qualified IVM capabilities | Same-group/cadence sharing; eligible factorization; independent schedules with arbitrary-cut MVCC and online isolation; evidence-triggered depth-one pipelining. Measure each selected capability and combination |
| **G4** | Distributed preview | Multi-node execution, reader leases and grace-window GC, independent serving pools, cross-domain imports, distributed suspension/wake, optional Embedded OpenRaft |
| **G5** | Independent | `FULL OUTER JOIN`, Top-K, windows, temporal SQL, full recursive SQL (P5.5a–f), broader F-IVM and cost advisory graduate individually |
| **G6-S** | Single-node Object-Native production on Kubernetes | After G3a plus selected capabilities; full applicable security, resource, backup/restore, upgrade/rollback, eligible suspension, 72-hour soak and two-partner economic evidence; no mandatory G4 |
| **G6-D** | Distributed production on Kubernetes | After G4 plus selected capabilities; the same production contract applied to the distributed topology and advertised guarantees |

**Committed future capability:** [full PostgreSQL-compatible read-only recursive SQL](docs/adr/0017-full-recursive-sql.md), including durable recursive materialized views under inserts, updates and deletes. G1 and the initial G2/G3a path remain unchanged; restricted recursive subsets are intermediate gates, and initial production profiles may qualify without claiming full recursion.

**Interface direction:** prioritize SQL/pgwire, the single-binary CLI and core diagnostics in G2, then PostgreSQL CDC and resumable subscriptions in G3a. Qualify native Arrow Flight SQL with upstream ADBC drivers independently after G2, without requiring distribution or a proprietary driver. See the [interface priorities](docs/reference/sql-and-apis.md#interface-priorities) and [adapter work item](docs/planning/implementation-plan.md#independently-qualified-client-adapters). All remain planned.

The project uses the [Apache-2.0 license](LICENSE). See [NOTICE](NOTICE), [contribution guidelines](CONTRIBUTING.md) and the [IP and open-source safeguards](IP_POLICY.md) for contribution rights, reuse, attribution and patent-risk handling. Migration from Rockstream v1 is an explicit, verified logical-replay workflow rather than implicit on-disk compatibility.

**Reactive application direction (planned):** separate maintained relations from delivery subscriptions. P3.4 provides bounded resumable consumption of committed results; optional equality-key routing over existing views and workload-driven shared-result maintenance may let many consumers reuse a small number of computations. Neither is required for the first production profile. See the [implementation plan](docs/planning/implementation-plan.md#6-g3a-real-world-single-node-sql-and-live-connectors) and [subscription contract](docs/reference/sql-and-apis.md#5-subscriptions-and-external-delivery).

### Two-group PostgreSQL development profile

[Run MS-105 on a Mac](docs/reference/native.md) with PostgreSQL 18.7 and
local Silo. The opt-in `rockstream native` command continuously maintains
the W1-G join and two coupled order projections. The process regression
discards the worker, verifies results using object storage alone and
continues at the next source transaction. v11 stays the default.

### Developer feedback commands

After installing the pinned Rust toolchain and fetching locked dependencies
(`cargo fetch --locked`), use the smallest applicable command while iterating.
Focused results do not replace applicable integration evidence.

| Command | Scope / prerequisites |
| --- | --- |
| `cargo test -p w1g-kernel --locked --offline TEST_NAME` | Focused native-kernel test; no database, Docker or cloud credentials |
| `scripts/check-fast.sh semantic` | Offline locked workspace tests, independent in-process oracle and cross-term control; no service |
| `scripts/check-fast.sh workspace` | Formatting, Clippy, workspace tests, root Python checks, dependency graph and cross-term controls; no live PostgreSQL or storage service |
| `scripts/check-fast.sh postgres` | PostgreSQL W1-G comparison; disposable PostgreSQL and `psql` |
| `scripts/check-fast.sh probe-python` | Existing G0.2 Python test suite |
| `scripts/check-fast.sh` (or `all`) | Full fast baseline, including PostgreSQL and G0.2 Python checks |
| `cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml` and `scripts/check-silo.sh` | Standalone storage probe and local Silo smoke; Silo requires Docker |

The dispatcher reports POSIX `time -p` timings, fails on the first unsuccessful
step, and rejects unknown modes. These timings are observations, not deadlines.
See the [G1 preparation baseline](evidence/g0-1/g1-test-pyramid-baseline-2026-11-30.md)
and [test pyramid issue #95](https://github.com/trickle-labs/rockstream2/issues/95).

### Full fast baseline

The hosted Fast workflow always runs the selector/contract regressions and
pinned documentation/link checks on the checked-out integration revision. On
first-attempt PRs, only nonempty diffs modifying existing regular Markdown files
directly under `docs/adr/` or `docs/planning/` may omit the engine baseline.
All other changes, uncertainty, main pushes and full workflow reruns retain the
full fast baseline, standalone storage probe and local Silo smoke. The final
`fast` job requires a successful selection/check job and exactly the applicable
engine outcome; missing, failed, canceled or unexpectedly skipped evidence
cannot qualify. Reviewers can demand full evidence via **Re-run all jobs** on
the exact current integration revision. A partial rerun is not a full override.
Qualification and independent semantic/contract review requirements are unchanged.

CI pins the official PostgreSQL 18.7 multi-platform image index to
`sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328`
and checks the server reports `server_version_num = 180007` before the fast
gate. Its database is disposable; this is not a persistent data migration.

For local documentation checks, install the official [Lychee 0.24.2
release](https://github.com/lycheeverse/lychee/releases/tag/lychee-v0.24.2)
and put its `lychee` executable on `PATH`. Verify the archive before extracting
it; the checker also verifies the executable against the pinned release hashes.

| Official archive | SHA-256 |
| --- | --- |
| `lychee-aarch64-apple-darwin.tar.gz` | `c9d3740ea2d891854d37116c9fba840f37b6e7c89d330e7db84ac333631c4977` |
| `lychee-x86_64-apple-darwin.tar.gz` | `887503a9cff667d322b8d0892b40bf49976eb9507af8483220a3706cdad55978` |
| `lychee-aarch64-unknown-linux-musl.tar.gz` | `5d0b0e3aeab240f41920c633a6eaf97599be6eedda034b36e858ede7dba5e535` |
| `lychee-x86_64-unknown-linux-musl.tar.gz` | `73657a111819a30c47c08352896796f23d64e4eb2b3ed39b6d32149241566fc5` |

For example, on macOS arm64 (replace the archive and hash for another platform):

```sh
lychee_archive=lychee-aarch64-apple-darwin.tar.gz
lychee_sha=c9d3740ea2d891854d37116c9fba840f37b6e7c89d330e7db84ac333631c4977
lychee_dir="$(mktemp -d)" &&
curl --fail --location -o "$lychee_dir/$lychee_archive" "https://github.com/lycheeverse/lychee/releases/download/lychee-v0.24.2/$lychee_archive" &&
python3 -c 'import hashlib,sys; p,e=sys.argv[1:]; actual=hashlib.sha256(open(p,"rb").read()).hexdigest(); sys.exit("Lychee archive checksum mismatch" if actual!=e else 0)' "$lychee_dir/$lychee_archive" "$lychee_sha" &&
tar -xzf "$lychee_dir/$lychee_archive" -C "$lychee_dir" &&
export PATH="$lychee_dir/${lychee_archive%.tar.gz}:$PATH"
```

Then run
`python3 -B -m unittest discover -s tests -p 'docs_links_test.py'` and
`python3 -B scripts/check_doc_links.py`.

The checker validates tracked local targets and supported Markdown/HTML anchor
fragments offline. It isolates Lychee from repository configuration and fails
on warnings, untracked or escaping paths, unsupported/text fragment formats,
and ambiguous percent or glob paths. It limits each text file to 4 MiB, total text
to 32 MiB, each subprocess output to 16 MiB and each subprocess to 30 seconds.
External URLs, undefined references and semantic/contract consistency are not
checked. Hosted Fast uses the same pinned checker and regression suite.

After that bootstrap, run `scripts/check-all.sh` for the complete local
baseline, with disposable PostgreSQL, Docker and Silo prerequisites as
described below and in [the probe guide](probes/g0-2/README.md). It runs the
documentation checks and the hosted aggregate's checks: the full fast baseline,
the standalone probe tests and the Silo smoke. The local command always runs
the complete baseline, independently of hosted selection.

Revalidate the current integration revision if the PR head or base changes;
independently review material changes or reconciliation rather than repeating
unchanged review work. A base advance or retarget need not start a new run;
obtain fresh evidence for the current integration revision (for example, by
updating the PR branch against main). Rerunning an older run does not test a
newer integration tree. Reviewers can still request additional risk-specific
checks; record their successful exact-revision evidence before integration.
Main always runs the full fast baseline, standalone
storage probe and local Silo smoke.

With Rust 1.100.1, Python 3, PostgreSQL 18.7 and `psql` installed, start a
local PostgreSQL instance and set the usual `PGHOST`, `PGPORT`, `PGUSER` and
`PGPASSWORD` variables for a disposable test database. Run
`scripts/check-fast.sh`. The check creates only temporary tables in database
`postgres`. It checks formatting, clippy, Rust batch results, dependency and
cross-term negative controls, and the PostgreSQL W1-G cuts. This is not G0
qualification; the queue-inclusive CI timing objective and broader donor inventory remain open. See the [scoped G0.1 decision](evidence/g0-1/scoped-correctness-decision.md). The dependency
policy checks the complete all-features resolved graph for paths between
workspace crates, including paths through external dependencies. Resolved path
dependencies must be workspace members. A separate normal/build-edge traversal
prevents production crates from depending on independent verification crates
and excludes selected infrastructure packages from the pure semantic crates.
This all-features, all-targets graph is conservative, not the composition of a
particular target or feature build; its package exclusions do not prove the
absence of all I/O.
