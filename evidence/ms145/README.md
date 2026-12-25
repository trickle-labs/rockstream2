# MS-145 · Workload Fit and Cold Recovery Evidence

[Tracking issue #752](https://github.com/trickle-labs/rockstream2/issues/752) · [Specification](../../docs/planning/ms145.md) · [WF-16 decision #751](https://github.com/trickle-labs/rockstream2/issues/751#issuecomment-8026840834) · [Sanitized report](report.json) · [Diagnostic driver](../../scripts/native_ms145_diagnostic.py) · [Reducer](report.py)

**Disposition B accepted for the bounded workload assessment** at main `160805c287ef40f365e38d404f0dc00ae6272c5d` ([maintainer decision](https://github.com/trickle-labs/rockstream2/issues/752#issuecomment-8061205936)). MS-146 authorization and production release remain separate decisions. This is **public benchmark and synthetic diagnostic evidence** — not official CH-benCHmark compliance, real design-partner validation, sustainable production throughput, long-run reclamation equilibrium, or competitive production economics.

---

## 1. Provenance & Pinned Identities

| Artifact | Verified Identity |
| --- | --- |
| Upstream BenchBase (`cmu-db/benchbase`) | Commit `33c00473807ebd49304d114a6d769d2d2b2bbb34` (`2025-12-13`, `sample_chbenchmark_config.xml` SHA-256 `f7d73418c0f2fe698a0686ff7874cf23bb3795f2296ddffeac99a9753b7b5375`, 23-file query manifest SHA-256 `2eadc448b6e5980c832baff27eb86ddda2dd982bd10a2bb02e66f1ff9b7c1611`; see [ms145.md](../../docs/planning/ms145.md#1-pinned-public-workload-provenance)) |
| Rockstream reviewed live candidate | Commit `7767dade37771383e0fa06ca4a34ff68bbf2d831` (merged as PR `#754` at `59c0c368584ae2f6fcc6840f1e8435738efc45e3`; zero Rust engine, format, limit, or architectural changes) |
| Source tree pin SHA-256 | `aa54e92753f433ceda39b44f37a478a7541414fb929a5f9a40d3d87059452100` |
| Unmodified debug binary SHA-256 (`--features test-publication-gate`) | `26437ac98bb1def3cbc408851a9f24a0fbf56e7cd9a7c477b5c3a4237f67d5ea` |
| Private live JSONL trace (`3,354` lines, `2,831,761` B) | SHA-256 `2138a31e4036fbe7759a5ae99be26cbee5d7d59127be0bc5c6298dd8021ed67e` |
| PostgreSQL 18.7 & settings pin | `server_version_num = 180007`, settings SHA-256 `5c07ee5cf774cbd4a27ee152c00d361ae10d163b9804ddbdc5671640b7178086` |
| Pinned Silo image & local Docker daemon | `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`, daemon `d603234e-2e51-44cc-a405-055c0683ea8d Docker Desktop 29.10.2` |

---

## 2. Profile A Summary — Why Full CH-benCHmark Is Excluded Up Front

The [static fit assessment](../../docs/planning/ms145.md#22-10-dimension-requirement-to-capability-matrix) excludes the full SF=1 workload without running it. The fixed two-table catalog cannot represent the 12-table schema. None of the 22 queries fits the native SQL surface. The 609,118 initial rows exceed the 32-image bootstrap limit. A 15-line NewOrder and a Delivery covering ten active districts exceed 32 changes. Transaction frequencies, encoded sizes and time to refusal were not measured.

**Throughput remains unknown.** The sample configuration targets 200 TPC-C offers/s plus 200 analytical requests/s. The projected ~183 writes/s assumes the reference mix. [MS-106 offered five transactions/s](../ms106/read5-comparison.md) and [observed about 4.99/s](../ms106/read5-results.md). [MS-140 targeted one/s within windows](../ms140/economics.md) and observed 0.389–0.431/s through forced drains. MS-145 also paced offers and reserved time for recovery and drains. None swept load to saturation. Neither a remote durability wait nor a sampled latency establishes sustainable throughput. The three-successor lag allowance and 64 ordinary replay files are count limits. Their duration depends on actual publication, acknowledgement, WAL creation and reclamation.

---

## 3. Profile B Live Campaign Results (`H3` — Split Regime)

The [sanitized report](report.json) records six fresh local fixtures in order `small-0, large-0, large-1, small-1, small-2, large-2`. Each pair varied 26 initially unmatched customers with 32-byte regions. Small had 5 seed images and peaked at 6, Large had 31 and peaked at 32. Both ran five base results, Q4 `EXISTS` (scan build then indexed replacement), SQLite delivery and a Window 3 restart.

Ten matched A/B transactions per fixture kept relevant keys and outputs equal. After B publication, the driver kills the worker before delivery, inspects without the source, drains, waits for age, resumes, then delivers B. D1 deliberately matches customer 9 only in Large and changes sales and Q4. D2 restores equality. These two continuation checks contribute to the 12-cut totals, so the totals include different necessary output. The matched read medians alone were 248.46 and 251.14 ms.

The reducer marked all six fixtures observed with no campaign issues. Maximum offer lateness was 10.040 ms against 100 ms. All 18 settled inventories held 9, 7 and 10 objects in successive windows (9,789–26,247 bytes), below 18 objects and 3.25 MiB. They show no eligible or unreferenced objects at those samples. Long-run equilibrium remains open.

**Evidence boundary.** The [original raw review](https://github.com/trickle-labs/rockstream2/pull/755#issuecomment-8049349865) reported agreement with the private trace. The original campaign record also reports 78 contiguous SQLite units, the kill and recovery sequence, WAL IDs 36–45 and cleanup. The published report retains summaries and flags. It omits individual event times, cut bags, WAL IDs and teardown events. In particular, the driver logs a precomputed 10 of 21 Low/709 IDs. These raw observations cannot be independently reconstructed from that field or from a trace digest.

**Review provenance.** [Roadmap](https://github.com/trickle-labs/rockstream2/pull/753#issuecomment-8047379472), [assessment and campaign admission](https://github.com/trickle-labs/rockstream2/pull/754#issuecomment-8048974833) and [results](https://github.com/trickle-labs/rockstream2/pull/755#issuecomment-8049349865) record four reviews that requested Astra 6.3 High and ran on Gemini 4 Neon. The separate pre-acceptance review of `c70ee721857299a770d455f1251a88ff26aa2523` covers the retained evidence. It does not retroactively change the admission review or repeat the private trace audit.

### 3.1 Per-Pair Comparative Measurements (`Δ_i = Large_i − Small_i`, `Δ_row = +26`)

| Metric | Small median | Large median | Median Δ | `[min Δ, max Δ]` | Large / Small | Δ / Δ_row |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| **Incremental work & timing** | | | | | | |
| `affected_keys_median` / `probes_median` / `visits_median` | `2 / 14 / 6` | `2 / 14 / 6` | `+0 / +0 / +0` | `[0, 0]` | `1.000×` | `0.00` |
| `copied_images_median` / `copied_images_max` | `5.0` / `6` | `31.0` / `32` | `+26.0` / `+26` | `[+26, +26]` | `6.200×` / `5.333×` | `+1.000` |
| `commit_to_read_ms` *(harness-inclusive)* | 248.832 | 252.548 | +3.716 | `[-5.024, +8.466]` | 1.015× | +0.143 |
| `commit_to_client_ms` *(12 cuts incl. W3 `B` recovery)* | 263.461 | 263.872 | +0.411 | `[-4.301, +8.999]` | 1.002× | +0.016 |
| `work_worker_cpu_s` *(0.01 s `ps` quantized)* | 0.590 | 0.600 | +0.010 | `[-0.030, +0.040]` | 1.017× | +0.0004 |
| `worker_exit_cpu_seconds` *(0.001 s exit resolution)* | 2.554 | 2.590 | +0.036 | `[-0.014, +0.229]` | 1.014× | +0.0014 |
| **State serialization, remote bytes & physical peaks** | | | | | | |
| `head_serialized_bytes` *(12 data commits across restart)* | **27,160** | **41,821** | **+14,661** | `[+14,615, +14,678]` | **1.540×** | **+563.9** |
| `work_put_bytes` *(all work-phase PUT bodies)* | **85,771** | **124,270** | **+38,499** | `[+38,443, +39,020]` | **1.449×** | **+1,480.7** |
| `total_put_bytes` | **186,616** | **282,676** | **+96,062** | `[+96,028, +96,065]` | **1.515×** | **+3,694.7** |
| `proxy_peak_bytes` (`proxy_peak_objects` = 34 both) | **36,560** | **73,997** | **+37,437** | `[+37,436, +37,449]` | **2.024×** | **+1,439.9** |
| `settled_bytes_max` (`settled_objects_max` = 10 both) | **17,119** | **26,231** | **+9,125** | `[+9,101, +9,128]` | **1.532×** | **+351.0** |
| **Phase-separated proxy request counts** | | | | | | |
| `total_proxy_requests` | 4,294 | 4,272 | -21 | `[-23, -13]` | 0.995× | -0.81 |
| `work_proxy_requests` (median 49 PUTs in both arms) | 858 | 850 | -10 | `[-33, +4]` | 0.991× | -0.38 |
| `drain_proxy_requests` *(3 forced drains)* | 2,325 | 2,334 | +24 | `[+5, +30]` | 1.004× | +0.92 |
| `recovery_proxy_requests` / `idle_proxy_requests` / `warmup` | `370 / 553 / 110` | `388 / 522 / 108` | `+16 / -31 / -2` | — | `1.049× / 0.944× / 0.982×` | — |
| **Cold recovery & lifecycle** | | | | | | |
| `activation_work` *(vs. `100M` hard cap)* | **22,408,821** | **27,035,576** | **+4,626,889** | `[+4,626,637, +4,626,907]` | **1.206×** | **+177,957** |
| `inspect_plus_resume_ms` *(cold timing used by classifier)* | 981.551 | 971.791 | -10.285 | `[-13.646, +292.179]` | 0.990× | -0.396 |
| `inspect_stale_ms` / `offline_drain_ms` / `age_wait_ms` | `175.3 / 195.1 / 1210.0` | `172.7 / 194.3 / 1209.1` | `-2.4 / -2.5 / -0.9` | — | `0.985× / 0.996× / 0.999×` | — |
| `resume_ms` *(includes `large-1` outlier `1,089.9 ms`)* | 803.422 | 799.114 | -4.309 | `[-11.983, +294.626]` | 0.995× | -0.166 |
| `total_ex_age_wait_ms` | 1,180.552 | 1,171.527 | -14.285 | `[-16.148, +301.154]` | 0.992× | -0.549 |
| `first_cold_update_ms` *(harness-inclusive)* | 255.560 | 257.453 | +4.386 | `[-9.398, +18.756]` | 1.007× | +0.169 |
| `init_ready_ms` *(includes `small-0` outlier `1,346.2 ms`)* | 425.084 | 423.878 | -1.206 | `[-918.161, -0.524]` | 0.997× | -0.046 |
| `scan_build_ms` / `indexed_replace_ms` / `initial_snapshot_ms` | `29.3 / 27.4 / 40.8` | `30.0 / 28.1 / 42.9` | `+1.6 / +0.2 / +3.7` | — | `1.024× / 1.025× / 1.053×` | — |
| `worker_exit_peak_rss_bytes` *(vs. `384 MiB` ceiling)* | 35,799,040 | 36,028,416 | +229,376 | `[+147,456, +262,144]` | 1.006× | +8,822 |
| **Matched PostgreSQL 18.7 comparator *(query-only, warm cache)*** | | | | | | |
| `pg_matched_tx_ms` / `pg_matched_recompute_ms` (6 queries) | `0.152` / `0.311` | `0.176` / `0.352` | `+0.018` / `+0.041` | `[+0.035, +0.078]` | `1.158×` / `1.132×` | `+0.0016` |
| `pg_distinguishing_tx_ms` / `pg_distinguishing_recompute_ms` | `0.100` / `0.305` | `0.093` / `0.332` | `-0.007` / `+0.026` | `[-0.084, +0.077]` | `0.930×` / `1.087×` | `+0.0010` |

### 3.2 Attribution Precision, Outliers & Measurement Limits (Required Disclosures)

**What triggered H3.** In all three pairs, commit to read, commit to client and work request counts stayed within 4% of Small, inside the 10% band. Data-head bytes rose 53.8–54.1% (threshold 35%) and work PUT bytes rose 44.8–45.5% (threshold 15%). Both byte tests passed independently. The [reducer](report.py) returns H3 before its mixed-sign fallback. The [protocol](../../docs/planning/ms145.md#32-stage-2-gate--predeclared-competing-explanations-measurements--outcomes) also flags disagreement or unexplained variance as inconclusive. H3 here identifies the consistent byte increases. Directional timing effects remain inconclusive. The frozen `next_action` text records a proposed response to the signature, without establishing causation or authorization.

**Cold timing and counters.** Inspection plus resume changed −1.4%, +30.1% and −1.0%. The 1,089.9 ms Large-1 resume and 1,346.2 ms Small-0 initial readiness remain in the data. Charged activation work grew 20.6%, below 25%, and stayed below 70M. No cold trigger passed across all pairs. This counter includes [fixed reservations](../../crates/rock-cli/src/native/state/lifecycle.rs) and does not measure elapsed time.

**Latency boundaries.** Read timing includes harness and oracle work. Client timing includes the interrupted B delivery. The earlier private-trace analysis reported 14.50 and 15.01 ms from source commit to local Silo WAL PUT completion. The sanitized data cannot verify event pairing, clock alignment or error. That interval establishes neither the full durable acknowledgement path nor a fixed harness overhead. PostgreSQL measured six warm-cache queries over a persistent connection without equivalent remote durability, recovery and delivery. A speed comparison would mix guarantees.

**Attribution.** The data-head counter sums 12 data commits across the restart. The proxy counts work-phase PUT bodies, including control writes. [Coverage](../../crates/rock-cli/src/native/state/lifecycle.rs) and [head sealing](../../crates/rock-cli/src/native/state/seal.rs) explain how unchanged images can be serialized again. The difference between counters cannot isolate control cost. Three forced drains accounted for roughly 54% of requests. Between 51 and 73 requests per fixture fall outside the listed phase totals including close, with zero residual PUT bytes. Work CPU uses 0.01 s samples. Neither the request mix nor small timing differences isolate the cost of polling.

---

## 4. Economics and single proposed successor

### 4.1 Measured differences and extrapolations

[WF-16 §9](https://github.com/trickle-labs/rockstream2/issues/751#issuecomment-8026124896) requires comparable cost V and an independently justified estimate of removable cost U. Large minus Small includes required work, and neither arm removes the copying mechanism. There is no measured savings percentage for requests, CPU, latency, wire bytes or storage. The U/V screen and comparison with a priced incumbent remain open.

The observed paired median difference was 4,626,889 charged units across 26 extra images, or about 177,957 per image **over this interval only**. Extending that slope linearly gives `5 + (100,000,000 − 22,408,821) / 177,957 ≈ 441` images. This is an unvalidated extrapolation beyond the enforced 32-image cap. The two sizes cannot establish the curve. The earlier 1,000–2,000-image head estimate is also unverified. A cumulative data-head counter cannot establish where a single encoded head reaches 96 KiB.

### 4.2 Proposed MS-146 under ADR 0024

Consider **affected-key warm persistence with bounded cold reconstruction** as a structural change if a larger workload is needed. No work is commissioned. Retain SlateDB 0.18.1, one serialized owner and [one remotely durable batch](../../docs/adr/0024-object-native-commit.md). Preserve [PI-01](../../docs/planning/requirements.md#binding-product-invariants-p0), v11 and default-off MS-110 source replacement.

- **Warm writes.** [Current source rows](../../crates/rock-cli/src/native/state.rs) already have keys. Target the [whole-view clone](../../crates/rock-cli/src/native/view.rs) and repeated full images in `0head` on data and control commits (register, acknowledge, renew and cancel). Include the seed receipt and pending build snapshot. At fixed changed keys, fanout and necessary output, compare copies, individual head sizes and PUT bytes separately for matched updates and controls. Count bootstrap, deferred work and reclamation separately.
- **Cold reconstruction.** Permit an explicitly bounded full scan and eager rebuild. Linear work in selected rows is compatible with this goal. Measure replay, verification, memory, requests and time through the first correct update. Examine repeated [Q4 verification scans](../../crates/rock-cli/src/native/view/application.rs) and single-image replay without assuming larger batches cost less. Preserve exact predecessor and receipt validation, pinned builds, hidden rows, delivery history and [surviving head checks](../../crates/rock-cli/src/native/recovery_tail.rs). After complete worker loss require the exact cut, B delivery and D1/D2 divergence and convergence. Refuse missing or inconsistent dependencies.
- **Future demand-driven hydration.** Loading only the keys needed for the first read or update is a separate decision if measured reconstruction misses an agreed recovery or memory budget. It would require independent evidence of coverage and later access to unloaded keys. An unloaded key cannot be assumed absent.

If separately authorized, start inside the existing 5 versus 31→32 envelope. The proposed 1,000 and 10,000-row points require separate review of admission, format, work, memory, replay and recovery limits. Retain the baseline if warm work still copies unrelated state, exact continuation or protection weakens, a second authority is required, or resource and settlement bounds fail. Revisit polling and reclamation separately when measured costs warrant it. Keep MS-200 (#624) paused and MS-210, MS-230, P2.11 and G6-S deferred.

---

## 5. Reproduction & Verification Commands

```sh
# Offline unit & all 7 negative-control tests (run in clean checkout):
python3 -B -m unittest discover -s scripts -p 'native_ms145*_tests.py'
python3 -B -m unittest discover -s evidence/ms145 -p '*test*.py'

# Historical campaign only. The single run budget is spent.
# Any rerun requires separate maintainer authorization and the original pins.
# Build unmodified debug binary outside the clean checkout:
cargo build --locked --offline -p rock-cli --features test-publication-gate --bin rockstream

# Execute the bounded 6-fixture live campaign (private trace outside checkout):
python3 -B scripts/native_ms145_diagnostic.py \
  --binary "$BINARY" --binary-sha256 "$BINARY_SHA256" \
  --source-revision "$REVISION" --source-tree-sha256 "$TREE_SHA256" \
  --docker-daemon "$DOCKER_DAEMON" --output "$PRIVATE_TRACE"

# Deterministically regenerate sanitized report from private trace:
python3 -B evidence/ms145/report.py "$PRIVATE_TRACE" \
  --json-out evidence/ms145/report.json --markdown-out /tmp/ms145-summary.md
```
