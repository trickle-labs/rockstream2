# Sources, provenance, and interpretation

**Research date:** 2026-11-25. This document distinguishes observed source evidence, published research, external component documentation, and this proposal's own design choices. Live documentation can change; implementation work must pin exact dependency revisions and revalidate the needed APIs.

## 1. Project input and repository baseline

The user supplied the starting essay **“Rockstream 2 — the ultimate cloud-native IVM engine”** as `Pasted text(2).txt`. Its architectural ambitions informed this proposal. Its illustrative syntax, mock metrics, competitive comparisons and targets are not treated as measured results. The [risk register's ambition mapping](../planning/risks-and-open-questions.md#4-ambition-versus-first-implementation) records where ideas are adopted, narrowed or gated.

The subsequent **“De-risking Rockstream 2”** review supplied the five-risk refinement agenda: amortize coordination, separate logical history from physical persistence, constrain the runtime, transfer donor correctness knowledge and make sharing retention-aware/reversible. Its example retention sizes, sharing savings and qualitative risk improvements are illustrations or hypotheses. [ADR 0011](../adr/0011-risk-reduction-before-implementation.md) consolidated these into the [four lean G0 kill-switch decisions](../planning/qualification.md#g0-feasibility-decisions) (`G0.1`–`G0.4`), not executed benchmark evidence or resolved risk status.

The source URL `grove/rockstream` resolves to `trickle-labs/rockstream`. The audited baseline is commit [`d3f973a84f4263bedd6505039d7f469d4708c478`](https://github.com/trickle-labs/rockstream/commit/d3f973a84f4263bedd6505039d7f469d4708c478), with workspace version `0.72.0`. Read-only source inspection covered top-level design/capability documents and selected compiler, storage, control, runtime and qualification paths. The audit is not exhaustive, and no original-engine benchmark or production qualification was executed for this design PR.

| Baseline source | Use in this design |
| --- | --- |
| [Cargo.toml](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/Cargo.toml) | Actual workspace version and dependency baseline; not successor version choices |
| [README](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/README.md) and [control election implementation](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/crates/rockstream-control/src/raft.rs) | Single-binary operation, conflicting capability descriptions and the actual scope of existing election machinery; no inference of a replicated metadata log or fully qualified hibernation |
| [Architecture](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/ARCHITECTURE.md) and [design](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/DESIGN.md) | Existing execution/storage/control boundaries; reconcile stale prose against code |
| [IVM](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/IVM.md) | Existing semantic approach; no inference that every planned path is publicly supported |
| [Capability matrix](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/docs/capability-matrix.md) | Public support/reachability distinctions and reusable regression pointers |
| [Scale qualification](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/benchmarks/scale-qualification/README.md) | Qualified throughput, complete costs and negative-controlled evidence design |
| [Project focus](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/ROCKSTREAM_PROJECT_FOCUS.md) | Strategic scope; later connector amendment governs conflicting older passages |

The [current-system audit](current-system-audit.md) provides more precise implementation links and identifies features to retain or redesign. Documentation inconsistencies are reported as such; they are not evidence of runtime bugs without a reproducer.

## 2. Primary research

The [IVM research candidates](ivm-opportunities.md) note (2026-11-30) distinguishes maintenance change-impact routing, compact published results and exact-cut partial materialization from the existing roadmap and records bounded optional experiments, research provenance and limits. It does not add a gate, contract or implementation commitment.

| Source | What it supports | What this proposal does not infer |
| --- | --- | --- |
| Budiu et al., [DBSP, PVLDB 2023](https://docs.feldera.com/vldb23.pdf); [extended 2025 article](https://doi.org/10.1007/s00778-025-00922-y) | Compositional formulation of incremental computation and rich query languages | That this compiler or every SQL feature is already correct, efficient, implemented or production-ready |
| McSherry et al., [Shared Arrangements](https://arxiv.org/abs/1812.02639) | Reuse of indexed maintained state across compatible dataflows | Universal 10× savings or free cloud durability/retention integration |
| Kara et al., [F-IVM](https://arxiv.org/abs/2303.08583) | Combining higher-order maintenance, factorization and algebraic payloads | That every join can avoid its inherent output size or every aggregate supports the same factorization |
| Zhou et al., [FoundationDB, SIGMOD 2021](https://www.foundationdb.org/files/fdb-paper.pdf) | Deterministic simulation as a foundation for distributed-system engineering | A proof of Rockstream's new protocol or an automatic transfer of FoundationDB's reliability |
| FoundationDB [Engineering](https://apple.github.io/foundationdb/engineering.html) and [Simulation and Testing](https://apple.github.io/foundationdb/testing.html) | Shared production/simulated execution, aggressive environmental faults, feedback-driven admission and prioritization | A requirement to port Flow, a simulation model of SlateDB/object-store internals, or evidence for Rockstream's performance |
| FoundationDB [client testing and workloads](https://github.com/apple/foundationdb/blob/main/documentation/sphinx/source/client-testing.rst) | Seeded BUGGIFY-style site activation/firing and reusable workloads across simulated and live testing | A requirement to use FoundationDB's exact probabilities, fault implementation or workload interface |
| FoundationDB [Recovery Internals](https://github.com/apple/foundationdb/blob/main/design/recovery-internals.md) and [Anti-Features](https://apple.github.io/foundationdb/anti-features.html) | Generation replacement and deliberately bounded core scope | A requirement for replicated transaction logs, coordinators, its transaction size/time limits or a FoundationDB backend |
| TigerBeetle, [TigerStyle](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md) and [Safety](https://docs.tigerbeetle.com/concepts/safety/) | Explicit safety checks, bounded resources, simple control flow and a small operating surface | A requirement to adopt Zig, startup-only allocation, a fixed-size transaction model, zero dependencies or TigerBeetle's replication/storage engine |
| TigerBeetle, [Protocol-aware deterministic simulation testing](https://tigerbeetle.com/blog/2026-08-20-protocol-aware-dst/) and [Simulation testing for liveness](https://tigerbeetle.com/blog/2023-07-06-simulation-testing-for-liveness/) | Production-path simulation with protocol-aware assertions and separate conditional progress checks | Identical physical replicas, a complete model of object-store dependencies or proof of Rockstream safety/liveness |
| TigerBeetle, [A tale of four fuzzers](https://tigerbeetle.com/blog/2025-11-28-tale-of-four-fuzzers/) and [A descent into the Vörtex](https://tigerbeetle.com/blog/2025-02-13-a-descent-into-the-vortex/) | Complementary subsystem, swarm, performance-diagnostic and non-deterministic full-system testing | Simulator timings as production latency evidence, or one harness replacing independent real-dependency qualification |

The proposed kernel, publication rules, rollout sequence and budget targets are design judgments informed by these sources. [RockStyle](../../ROCK_STYLE.md) and the simulation additions adapt these engineering ideas to Rust, variable-sized SQL/Arrow workloads, immutable object references and logical determinism. They do not adopt TigerBeetle's physical layout or quorum architecture. They remain subject to the stated prototype and qualification gates.

## 3. Component and semantic documentation

| Source inspected | Relevant boundary |
| --- | --- |
| [Timely operator/capability guide](https://timelydataflow.github.io/timely-dataflow/chapter_2/chapter_2_4.html) | Explicit capabilities and progress obligations; Timely/Differential is a comparison and fallback for the preferred Rockstream-native runtime, subject to the same persistence/lifecycle experiments |
| [Differential shared arrangements](https://timelydataflow.github.io/differential-dataflow/chapter_5/chapter_5_3.html) and [TraceReader API](https://docs.rs/differential-dataflow/latest/differential_dataflow/trace/trait.TraceReader.html) | Consumer-held logical compaction frontiers and separate physical compaction; a precedent for retention cost, not Rockstream durable pin/GC correctness |
| [Feldera publications](https://docs.feldera.com/literature/papers/) | Primary DBSP references and implementation precedent; adopting DBSP semantics does not require adopting Feldera's runtime or compiler |
| [DataFusion SQL reference](https://datafusion.apache.org/user-guide/sql/index.html), [configuration](https://datafusion.apache.org/user-guide/configs.html), [security](https://datafusion.apache.org/library-user-guide/securing-datafusion.html) | SQL/kernel reuse, dialect/configuration checks, application-owned access/resource boundaries |
| [Apache ADBC Flight SQL driver](https://arrow.apache.org/adbc/25/driver/flight_sql.html) | Standard client reuse for native Arrow Flight SQL; Rockstream compatibility, exact versions and performance need actual public-path qualification |
| [Arrow Flight SQL protocol](https://arrow.apache.org/docs/format/FlightSql.html) | Arrow result transport and SQL metadata/query operations; reuse the compatible Rust implementation when selected, preserve Rockstream authorization, snapshot and resource contracts |
| PostgreSQL [aggregate functions](https://www.postgresql.org/docs/current/functions-aggregate.html), [date/time functions](https://www.postgresql.org/docs/current/functions-datetime.html), [recursive queries](https://www.postgresql.org/docs/current/queries-with.html) | Compatibility oracle for explicitly supported semantics, including empty aggregates and transaction time |
| PostgreSQL [logical decoding concepts](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html) | Consistent snapshot/stream handoff, replication identities, retransmission and retained-log obligations |
| [Kafka 4.4 design](https://kafka.apache.org/44/design/design/) | Ordering, transactional visibility and producer/consumer delivery boundaries; exact connector version still needs qualification |
| SlateDB [introduction](https://slatedb.io/docs/get-started/introduction/), [writes](https://slatedb.io/docs/design/writes/), [checkpoints](https://slatedb.io/docs/design/checkpoints/), [GC](https://slatedb.io/docs/design/gc/), and [0.16.0 `DbReader` API](https://docs.rs/slatedb/0.16.0/slatedb/struct.DbReader.html) | Preferred storage backend; physical checkpoint/fencing and retention primitives must be composed with Rockstream's logical MVCC and publication contracts |
| SlateDB [clones](https://slatedb.io/docs/design/clones/) and [readers](https://slatedb.io/docs/design/readers/) | Shared SSTs still have manifest/WAL/external-pin costs; explicit-checkpoint readers leave lifetime management to the caller; immutable attempt isolation remains a Rockstream hypothesis |
| [`slatedb-txn-obj` 0.17.0](https://docs.rs/slatedb-txn-obj/0.17.0/slatedb_txn_obj/) | Reusable transactional-object and epoch-fencing primitives; one atomic object boundary, not a general multi-object transaction service |
| Amazon S3 [consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel), [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), and [`PutObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) | Per-key atomicity, strong consistency and conditional write semantics; each supported storage backend still needs qualification |
| Amazon S3 [error handling guidance](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/ErrorBestPractices.html) | A PUT error can have an unknown committed outcome; batch retries must resolve individual logical operations through Rockstream's durable identities |
| OpenRaft 0.9.21 [integration guide](https://docs.rs/openraft/0.9.21/openraft/docs/getting_started/index.html) and [FAQ](https://docs.rs/openraft/0.9.21/openraft/docs/faq/index.html) | Optional embedded consensus alternative; application-owned persistence, networking, membership and recovery remain necessary |
| [Materialize Persist design](https://github.com/MaterializeInc/materialize/blob/main/doc/developer/design/20220330_persist.md) | Historical design precedent for immutable blob data and consensus-controlled state; the document itself is a point-in-time design, not a current API guarantee |

**Public operational observations (2026-11-29).** Materialize's [release history](https://materialize.com/docs/releases/) reports serving concurrency improvements and fixes involving reader starvation and spill/commit interactions (v26.52.0), substantial changes in source reconstruction resource use (v26.48.2), and reduced duplicate indexed state (v26.15.0). Its [isolation documentation](https://materialize.com/docs/serve-results/isolation-level/) also illustrates the application need for freshness-bounded reads. These are vendor-reported observations about a different architecture and workload; they motivate questions, not Rockstream performance targets, required APIs, or implementation choices. See the [Rockstream-native qualification cases](../planning/qualification.md#production-informed-qualification-cases).

**Independent implementation boundary:** use publicly documented symptoms and general database principles as research inputs. Derive Rockstream contracts, algorithms and synthetic test histories from its own invariants, SQL semantics, primary research and independently evaluated results. This review uses no Materialize implementation code, internal documents, copied SQL/test fixtures, diagrams, or reproduced API design. Do not treat public access as permission to reuse implementation assets; any proposed third-party reuse requires separate provenance, applicable license/IP review and explicit approval before incorporation. This is a project safeguard, not a legal clearance or a claim about patent rights.

No competitor ranking or performance advantage is claimed from this reading. The new architecture's advantages must be demonstrated on equivalent workloads with the evidence protocol in [qualification](../planning/qualification.md).

### Primitive guarantees and Rockstream responsibilities

**SlateDB:** a durable checkpoint names a manifest and protects its reachable files. An in-process `DbSnapshot` is not that durable protection. A reader pinned to a supplied checkpoint differs from a reader following newer state; the latter must not be substituted for an exact published version. Clones start from checkpointed state while sharing source files. These are useful building blocks, but they do not establish Rockstream's logical cut, cross-arrangement atomicity, or retained per-epoch output history. The arrangement layer must preserve those semantics through compaction and recovery. See the [checkpoint documentation](https://slatedb.io/docs/design/checkpoints/) and [versioned reader API](https://docs.rs/slatedb/0.16.0/slatedb/struct.DbReader.html).

The [clone design](https://slatedb.io/docs/design/clones/) also describes referenced WAL SST copying and external checkpoint dependencies; administrative creation does not flush the live source writer. Qualify exact durable source selection and full clone/cleanup cost. An explicit-checkpoint reader does not refresh or delete its caller-managed checkpoint. Zero-pin-write follow-latest behavior cannot substitute for GC-safe Rockstream protection. Reader-group amortization and manifest-selected attempt namespaces are proposed compositions that require their own models and exact-version conformance tests.

**Transactional objects:** `slatedb-txn-obj` exposes version-conditional updates of one object through a supplied storage protocol, with an optional fencing wrapper. Its object-store protocol represents a sequence of numbered versions; reuse must not assume that its implementation is an overwrite of a single key. Rockstream proposes one logical metadata root pointing to immutable metadata nodes. Admission, ownership, publication, pin eligibility and reclamation conditions that must change atomically belong to that root transition. The library does not supply the application state machine, a cross-object transaction, a wall-clock lease, or Rockstream's retry/GC proof. See the [0.17.0 API](https://docs.rs/slatedb-txn-obj/0.17.0/slatedb_txn_obj/).

**Object storage:** S3 documents strong consistency and atomic updates to an individual key. `If-Match` checks the current ETag; `If-None-Match` supports conditional creation. There is no implied multi-key transaction. Rockstream must qualify the selected client's actual conditional operations, read/list behavior, conflict and unknown-outcome handling, durable retention, and initialization rules. An S3-compatible API name alone is insufficient. A metadata root CAS is a design built on these primitives, not evidence that a particular backend or deployment already meets the full contract. See [S3 consistency](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel) and [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).

**Embedded Raft:** OpenRaft provides a consensus implementation, while the application implements storage and network interfaces. Its restart/data-loss guidance assumes preservation of the necessary durable log, vote, snapshot and membership state. A majority-based group cannot commit new decisions while every voter is asleep. Consequently, embedding a library removes a separately operated service but does not itself deliver disposable authority state or automatic wake-up. It remains an evidence-triggered alternative to the proposed object-store metadata kernel, with its own recovery and operating-cost qualification. See the [integration guide](https://docs.rs/openraft/0.9.21/openraft/docs/getting_started/index.html) and [FAQ](https://docs.rs/openraft/0.9.21/openraft/docs/faq/index.html).

The versions above identify documentation inspected for this design; they are not a compatible dependency lockfile or a recommendation to use these exact releases. G0 must select and pin a mutually compatible set. No external etcd, ZooKeeper, Redis or PostgreSQL catalog service is required by the proposed deployment contract.

## 4. Evidence classifications for future work

Use **Observed implementation** for a pinned code path actually inspected; **Declared support** for a versioned capability contract; **Research precedent** for a cited result; **Proposed requirement** for this repository's design; and **Measured result** only for a reproducible executed bundle. A unit fixture, mock UI number, unexecuted test specification or model with unstated bounds must never be labelled a measured result.

When a source changes, preserve the qualified dependency revision in the evidence bundle. When a design inference changes, update the ADR and affected contracts. Keep primary sources close to factual claims; keep this index as a navigation aid rather than a substitute for local reasoning.

## 5. Dated technical disclosure and prior-art research

Added 2026-12-01 under the [IP policy](../../IP_POLICY.md#4-technical-publications-and-defensive-prior-art).
The following dated bibliographic records seed the technical research index.
Dates are documented publication/submission dates, not a determination of the
earliest possible public disclosure, patent priority or legal prior-art status.
Link the specific version and teaching when relying on a source; retain
evidence of public availability if a date matters.

| Dated reference | Technical relevance |
| --- | --- |
| June 1995: [Gupta and Mumick, Maintenance of Materialized Views](https://www.vldb.org/dblp/db/journals/debu/GuptaM95.html) | Established survey of view maintenance problems and approaches; first-order baseline and maintenance taxonomy |
| 2018-12-06: [Shared Arrangements, arXiv v1](https://arxiv.org/abs/1812.02639v1) | Reuse of indexed maintained state among concurrent dataflows; sharing and retention research |
| 2022-03-30: [DBSP, arXiv v1](https://arxiv.org/abs/2203.16684v1) | Compositional incrementalization of rich query languages; semantic and compiler foundations |
| 2023-03-15: [F-IVM, arXiv v1](https://arxiv.org/abs/2303.08583v1) | Factorized and higher-order maintenance with algebraic payloads; optional optimization research |

Continue to use the source-specific limitations above and owning ADRs. For
Rockstream disclosures, preserve the exact public revision/release, date
evidence, technical mechanism and limitations; do not treat a private commit
timestamp as proof of public availability. Research and public descriptions
are not permission to copy expressive material, a patent license or a
non-infringement conclusion. Claim interpretation and legal assessments belong
in the process in the IP policy, not this public technical index.
