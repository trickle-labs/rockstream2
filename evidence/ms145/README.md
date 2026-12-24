# MS-145 · Workload Fit and Cold Recovery Evidence

[Tracking issue #752](https://github.com/trickle-labs/rockstream2/issues/752) · [Specification](../../docs/planning/ms145.md) · [WF-16 decision #751](https://github.com/trickle-labs/rockstream2/issues/751#issuecomment-8026840834) · [Sanitized report](report.json) · [Diagnostic driver](../../scripts/native_ms145_diagnostic.py) · [Reducer](report.py)

**Disposition: B — Completed with verified comparative evidence (supplemented by Profile A fit limitations).** Maintainer acceptance and authorization of any successor milestone remain separate decisions. This is **public benchmark and synthetic diagnostic evidence** — not official CH-benCHmark compliance, real design-partner validation, sustainable production throughput, long-run reclamation equilibrium, or competitive production economics.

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

Code-verified against the accepted MS-140 native executable and G1–G3a SQL contracts ([ms145.md §2](../../docs/planning/ms145.md#2-profile-a--reference-ch-benchmark-workload--fit-assessment)), full PostgreSQL CH-benCHmark (`SF=1`, 12 tables, 107 columns, **609,118** initial rows / ~91 MB raw payload, 200 tx/s, 22 OLAP queries) fails deterministically at six ordered fail-closed gates:

1. **SQL binding & 2-table catalog:** `0 / 22` unmodified queries bind against MS-140 (or broader G1–G3a `rock-sql`): `ORDER BY` (18/22), `timestamp` (15/22), >2 table occurrences (15/22), `MOD` (10/22), `LIKE` (9/22), `substring` (6/22), >512 B SQL (6/22), `CASE`/`HAVING`/`extract` (3/22 each), `COUNT(DISTINCT)` (1/22), `CREATE/DROP VIEW` (1/22).
2. **CDC schema gate (`cdc.rs:340-410`):** Requires 2 fixed tables (`customers`, `orders`) with single-column `bigint` PKs vs. 12 tables, 6 composite PKs, 1 PK-less table (`history`), `int`, `float`, `char(n)`, `varchar(n)`, `timestamp`.
3. **32-row / 16 KiB snapshot ceiling:** `609,118` initial rows exceed the MS-140 cap by **19,035×** (~91 MB raw data exceeds the 48 MiB hard object-store stop).
4. **32-change / 16 KiB transaction cap:** `100%` of TPC-C `Delivery` txns (80–180 mutations, ~26–49 KiB under `REPLICA IDENTITY FULL`) and `9.09%` of `NewOrder` txns (`ol_cnt=15` → 33 mutations) halt ingestion (~60 ms at 200 tx/s).
5. **Throughput, freshness & retention:** Single synchronous remote commit caps rate to ~5 tx/s (MS-106 release) vs. 183 write tx/s; 3-commit subscriber lag expires in ~16 ms offline; 64-file WAL reserve fills in <0.35 s.
6. **Whole-image cold hydration, 100M work budget & request/settlement caps:** Full-state `chunks(1)` replay, `0head` embedding, and `8,192` request / `< 18` settled-object ceilings exclude SF=1.

---

## 3. Profile B Live Campaign Results (`H3` — Split Regime)

One bounded local campaign executed **6 fresh isolated fixtures** in counterbalanced order (`small-0, large-0, large-1, small-1, small-2, large-2`) on the unmodified MS-140 executable, varying only 26 unrelated unmatched customers (`9..34`, exact 32-byte UTF-8 regions, `5` vs. `31` seed / `32` peak images) while holding changed keys, matched fanout, all 6 maintained query outputs (5 MS-106 base results + MS-130 Query 4 `EXISTS` via `scan`→`indexed`), real SQLite transactional client delivery (`scripts/native_ms140_app.py`), fixed monotonic schedule, single Window 2 renewal, Window 3 post-publication pre-delivery `SIGKILL` recovery, and 3 settlement drains identical.

**Integrity, schedule, recovery & cleanup checks (6/6 passed, independently verified directly on raw JSONL):**
- Zero failures, zero `reconciliation_required` events, zero skipped envelopes (`78/78` units verified in SQLite with contiguous sequences), max schedule lateness **`10.040 ms`** vs. `100 ms` limit.
- All 6 Window 3 interruptions confirmed exact `B` publication → `SIGKILL` before `B` delivery → cold `inspect-stale` (`172.4–182.0 ms`, `<= 20 s`) → offline drain reaching `Low/709` (`files=0`, `next_wal=36`) → `1.2 s` age wait → writable `resume` → `B` delivered & acked before `33.0 s` (`2,664–2,958 ms` headroom) → exact `D1` divergence (`Large` at `32/32` images adds `'West-CH-Region-Unmatched-0000009'` to `Q4 EXISTS` and `('West-CH-Region-Unmatched-0000009', 1, '100')` to `sales`; `Small` unchanged) → exact `D2` convergence.
- All `18/18` settlements stayed strictly below ceilings: **`9 / 7 / 10` settled objects** (`< 18`), `9.8–26.2 KiB` (`< 3.25 MiB`), `0` unreferenced/eligible/pending debt, verified physical WAL deletion and Window 2 L0 compaction disappearance, and exact **`10 / 21`** post-drain `Low/709` WAL IDs (`wal/36..45` independently verified from `ms140_store_close.mutations`).
- Verified cleanup: `0` fixture containers, `0` fixture networks, loopback port `45483` free.

### 3.1 Per-Pair Comparative Measurements (`Δ_i = Large_i − Small_i`, `Δ_row = +26`)

| Metric | Small median | Large median | Median Δ | `[min Δ, max Δ]` | Large / Small | Δ / Δ_row |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| **Warm incremental work & timing** | | | | | | |
| `affected_keys_median` / `probes_median` / `visits_median` | `2 / 14 / 6` | `2 / 14 / 6` | `+0 / +0 / +0` | `[0, 0]` | `1.000×` | `0.00` |
| `copied_images_median` / `copied_images_max` | `5.0` / `6` | `31.0` / `32` | `+26.0` / `+26` | `[+26, +26]` | `6.200×` / `5.333×` | `+1.000` |
| **`commit → WAL PUT complete` ms *(trace-derived engine)*** | **14.50** | **15.01** | **+0.51** | `[-0.04, +2.00]` | **1.035×** | `+0.020` |
| `commit_to_read_ms` *(harness-inclusive, ~235 ms `psql` floor)* | 248.832 | 252.548 | +3.716 | `[-5.024, +8.466]` | 1.015× | +0.143 |
| `commit_to_client_ms` *(12 cuts incl. W3 `B` ~3.0 s recovery)* | 263.461 | 263.872 | +0.411 | `[-4.301, +8.999]` | 1.002× | +0.016 |
| `work_worker_cpu_s` *(0.01 s `ps` quantized)* | 0.590 | 0.600 | +0.010 | `[-0.030, +0.040]` | 1.017× | +0.0004 |
| `worker_exit_cpu_seconds` *(0.001 s exit resolution)* | 2.554 | 2.590 | +0.036 | `[-0.014, +0.229]` | 1.014× | +0.0014 |
| **State serialization, remote bytes & physical peaks** | | | | | | |
| `head_serialized_bytes` *(12 data commits; resets on restart)* | **27,160** | **41,821** | **+14,661** | `[+14,615, +14,678]` | **1.540×** | **+563.9** |
| `work_put_bytes` *(data + `ack`/`renew` `0head` WAL PUTs)* | **85,771** | **124,270** | **+38,499** | `[+38,443, +39,020]` | **1.449×** | **+1,480.7** |
| `total_put_bytes` | **186,616** | **282,676** | **+96,062** | `[+96,028, +96,065]` | **1.515×** | **+3,694.7** |
| `proxy_peak_bytes` (`proxy_peak_objects` = 34 both) | **36,560** | **73,997** | **+37,437** | `[+37,436, +37,449]` | **2.024×** | **+1,439.9** |
| `settled_bytes_max` (`settled_objects_max` = 10 both) | **17,119** | **26,231** | **+9,125** | `[+9,101, +9,128]` | **1.532×** | **+351.0** |
| **Phase-separated proxy request counts (`93.2%` GET + LIST)** | | | | | | |
| `total_proxy_requests` | 4,294 | 4,272 | -21 | `[-23, -13]` | 0.995× | -0.81 |
| `work_proxy_requests` (`PUT` = 49 both) | 858 | 850 | -10 | `[-33, +4]` | 0.991× | -0.38 |
| `drain_proxy_requests` *(3 forced `settle()` drains = 54.6%)* | 2,325 | 2,334 | +24 | `[+5, +30]` | 1.004× | +0.92 |
| `recovery_proxy_requests` / `idle_proxy_requests` / `warmup` | `370 / 553 / 110` | `388 / 522 / 108` | `+16 / -31 / -2` | — | `1.049× / 0.944× / 0.982×` | — |
| **Cold recovery & lifecycle** | | | | | | |
| `activation_work` *(vs. `100M` hard cap)* | **22,408,821** | **27,035,576** | **+4,626,889** | `[+4,626,637, +4,626,907]` | **1.206×** | **+177,957** |
| `recovery_source_rows` / cold `probes` *(trace-derived)* | `21` / `11` | `99` / `115` | `+78` / `+104` | exact | **4.71×** / **10.45×** | `+3.0` / `+4.0` |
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

1. **Harness `psql` floor inside `commit_to_read_ms` (~235 ms of ~250 ms):** `run.change()` + oracle verification spawn ~8–10 `psql` subprocesses after `pg_xact_commit_timestamp`. Direct trace correlation of `source_commit` to Silo data-WAL `PUT` completion establishes true local-Silo Rockstream commit latency as **`14.50 ms` (Small, `[12.06, 74.24]`) vs. `15.01 ms` (Large, `[11.71, 76.44]`)** (Silo HTTP `PUT` RTT `1.69–2.31 ms`; `ack` IPC+WAL `8.6–10.2 ms`). Do **not** compare `~250 ms` against `0.35 ms` persistent-connection PostgreSQL; the true local-Silo durable-commit vs. query-only-PG ratio is `~42–48×`, reflecting CDC + remote object-store WAL durability vs. warm-cache local query evaluation (which omits PI-01 durability, resumable delivery envelopes, transactional client cursors, group quarantine, and empty-worker recovery).
2. **`W3:1` post-recovery delivery inside `commit_to_client_ms`:** Window 3 `B` deliberately traverses `SIGKILL` + recovery + `1.2 s` age wait (`2,980–3,282 ms`). The 11-cut uninterrupted warm-only median is `258.8–267.8 ms` (also harness-inclusive).
3. **Exact `H3` trigger booleans & preserved outliers:** `report.py` classified **`H3`** strictly on `head_rise=True` (`+54.0% >= 35%`) and `put_rise=True` (`+44.9% >= 15%`), while `cold_compute_rise=False`, `activation_work_rise=False` (`+20.6% < 25%`), and `activation_work_ge_70m=False` (`27.0M < 70M`). Two single-fixture outliers are preserved verbatim: `small-0` (first fixture) `init_ready_ms = 1,346.2 ms` (vs. `423.1–428.0 ms` on the other 5 fixtures), and `large-1` `resume_ms = 1,089.9 ms` (vs. `794.3–806.3 ms` on the other 5 fixtures, driving `+30.1%` on Pair 1 while Pairs 0 & 2 were `-1.4%` and `-1.0%`).
4. **Control-commit write amplification (`ack` WALs):** `work_put_bytes` grew `2.63×` faster than `head_serialized_bytes` (`+38,499 B` vs. `+14,661 B`) because even delivery control commits (`ack`/`renew`) rewrite all `31–32` full source images inside `0head` (`2,267 B → 3,484 B` per `ack` WAL).
5. **Why `4,272` proxy requests occurred:** `93.2%` are `GET` (`73.5%`) + `LIST` (`19.7%`), driven by `crates/rock-cli/src/native/db.rs:119-147`'s `250 ms` dev/test polling intervals (`50 ms` GC loop at `db.rs:1280`) and 3 forced `settle()` drains (`54.6%` of requests = `2,334`, plus `12.2%` idle = `522`, and only `3.4%` `PUT`).
6. **CPU quantization & inter-phase request gap:** `work_worker_cpu_s` sums 4 `ps` segments quantized to `0.01 s` (`±0.04 s` rounding error across `0.59 s` total; `worker_exit_cpu_seconds` has `0.001 s` resolution). Between `51` and `73` GET/LIST requests (`1.2–1.7%` of total, `0` unattributed PUT bytes) occur during the `60–101 ms` inter-phase `measure()` subprocess windows.
7. **Reducer audit note:** `scripts/native_ms145_diagnostic.py` logs `POST_DRAIN_WAL_IDS = 10`; independent raw-trace inspection directly confirmed actual `wal/36..45` = `10/21` post-drain WAL `PUT`s, `Low/709` (`files=0`), and contiguous `ms145_applied` sequences across all 6 fixtures.

---

## 4. `U / V` Screen & Single Recommended Next Milestone

### 4.1 `U / V` Screen (Honest Cost Attribution)

Inside the 32-row envelope, eliminating whole-image copying/serialization removes **`U ≈ 0%` of proxy requests** (`-0.5%`), **`U < 4%` of true engine warm commit latency** (`14.5→15.0 ms`), **`U < 2%` of worker CPU**, and **`U ≈ 7%` of total wire bytes**, while removing **`31–51%` of `PUT` and physical peak bytes at 31 rows** (approaching `>99%` as state scales toward Scenario `S-1`). Meanwhile, the measured cold-hydration slope (`+177,957 activation_work / unrelated row`) hits the `100M` work ceiling at **`~441` rows** and `0head` hits `96 KiB` at **`~1k–2k` rows**. State locality is therefore commissioned as a **structural scalability prerequisite** to lift the 32-row / ~441-row wall — **not** as a warm-request or warm-latency win at 32 rows.

### 4.2 Single Recommended Next Milestone: **MS-146 — Bounded State-Locality and Keyed Persistence under ADR 0024**

- **Scope (2–4 active engineering days, retaining SlateDB `0.18.1`, ADR `0024`, PI-01, `v11` unchanged, default-off MS-110 replacement, paused MS-200 `#624`):**
  1. Decouple full source images (`Lifecycle.coverage` / `Build.snapshot`) from `0head` across **both data commits and delivery control commits** (`ack`/`renew`/`register`/`cancel`), replacing whole-image double-JSON HMAC sealing with compact keyed/versioned commitment under the same single SlateDB batch (no second authority).
  2. Replace `View::apply`'s full `self.clone()` (`view.rs:118`) with affected-key delta staging and replace $O(N^2)$ `View::verify` (`view.rs:241-295`) and `chunks(1)` replay (`state.rs:1116`) with bounded keyed incremental state verification/reopen.
  3. **Explicit staging boundary:** Deliver keyed warm persistence + decoupled `0head` + bounded keyed cold verification tested at **`1,000–10,000` unrelated rows** (proving flat `O(affected)` `PUT` bytes, `0head` bytes, and `copied_images` across `5 → 1,000 → 10,000` unrelated rows with exact PI-01 cold continuation on distinguishing updates). Explicitly separate **full zero-preload demand-driven cold hydration** (replacing in-memory `JoinCountEngine`/`View` maps with SlateDB-backed point-probe state) as a distinct subsequent increment rather than silently bundling both.
- **Tracked paired follow-up (separate from paused `#624` / MS-200):** Address **ADR 0024 / SlateDB `0.18.1` operational polling, commit/flush amortization, and long-run Low-ID / settlement equilibrium** (`db.rs:119-147` 250 ms polling ticks, 100-cycle reclamation debt) once keyed persistence establishes the real storage shape. Keep **MS-200 (`#624`) paused** and keep **MS-210** (sharing), **MS-230** (factorization), **P2.11** (secondary indexes), and **G6-S** deferred until state scale and partner/operational evidence justify them.
- **Reversal conditions:** Stop/redirect if keyed `0head` commitment cannot preserve exact PI-01 cold continuation and distinguishing-update parity without a second authority, if `PUT` bytes or `activation_work` still scale linearly with unrelated rows at `1,000` rows, or if settled objects / physical reserves regress under the existing strict ceilings.

---

## 5. Reproduction & Verification Commands

```sh
# Offline unit & all 7 negative-control tests (run in clean checkout):
python3 -B -m unittest discover -s scripts -p 'native_ms145*_tests.py'
python3 -B -m unittest discover -s evidence/ms145 -p '*test*.py'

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
