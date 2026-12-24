# MS-140 bounded economics observations

Attempt 6 used 24 fresh fixtures, three per arm, interleaved; the [sanitized report](economics.json) marks all 24 observed. The in-memory W5 client excludes SQLite transaction costs. These are bounded development observations, not production qualification, capacity or lifecycle savings. The zero-reader arm is a maintenance baseline, not equivalent delivery service.

Candidate `cb2434fc850bcc10fdbb3913d87a8a66c4306c1d`; source-tree SHA-256 `0854b19ad034cb24f1d111dcede89262378175d38e65bb1c0177d5e2dc571d56`; executable SHA-256 `b85f6e0ac45f74adbdd9543fa27e09e7d449d6d634790c3e8bf00316057457c0`; private trace SHA-256 `e3b26f5ab238ffcd77c20de5ac06e9dfdf82aa0e77f2cf89ce14ce5e90988564`. The sanitized report was produced by reducer revision `3288283b`. The [protocol](../../docs/planning/ms140.md#bounded-delivery-experiment-and-economics) specifies the fixture, limits and review.

Each rate is the median of three case rates from first window start through final drain. Commit latencies pool samples, including replay; read time includes oracle verification and client time precedes acknowledgement. Per-case byte totals, worker exit CPU sums, peak RSS and proxy requests are medians. History/metadata figures are maximum sampled values across cases. JSON units exclude snapshots and are not network bytes. Requests include all statuses through the sampled worker-close counters.

| Arm | Verified tx/s through drain | Commit → read ms | Commit → client ms | Delivery + replay JSON bytes | Worker CPU s | Worker peak RSS MiB | Proxy requests | Max history / metadata bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| absent | 0.43 | 193.33 | — | 0 | 3.11 | 35.17 | 3,095 | 171 / 697 |
| zero | 0.43 | 212.34 | — | 0 | 3.08 | 35.30 | 3,104 | 171 / 697 |
| one | 0.42 | 211.16 | 219.95 | 10,902 | 3.43 | 35.66 | 3,441 | 171 / 722 |
| three | 0.42 | 216.41 | 247.45 | 32,706 | 3.71 | 35.73 | 3,672 | 171 / 770 |
| slow | 0.42 | 212.51 | 783.26 | 10,902 | 3.40 | 35.45 | 3,417 | 492 / 722 |
| recovery | 0.39 | 212.08 | 223.79 | 10,902 | 3.49 | 35.42 | 3,636 | 171 / 722 |
| expiry | 0.40 | 212.48 | — | 0 | 3.32 | 35.48 | 3,318 | 644 / 708 |
| pin | 0.43 | 215.62 | — | 0 | 3.31 | 35.30 | 3,153 | 171 / 862 |

The schedule targeted one transaction per second within each window, resetting the deadline after late offers. All 288 offers (1,152 logical changes) reached verified publication. The achieved offer and publication counts therefore match over the combined work and drain interval. There is no independent admission timestamp. Compared with zero subscribers, the three-reader median added 568 proxy requests per fixture, while adding the maintained view with no subscribers changed the median by nine. Three subscribers consumed three times the encoded nonsnapshot bytes of one subscriber. Slow delivery replayed nine of twelve changes per fixture. Its maximum sampled shared history grew by 321 bytes over zero. The three active readers added 73 bytes of sampled metadata over zero. The comparisons have only three repetitions per arm and different terminal obligations.

| Product operation | Attempts | Request body bytes | Response body bytes | HTTP status and count |
| --- | ---: | ---: | ---: | --- |
| GET | 58,686 | 0 | 20,111,845 | 200 × 14,827 · 206 × 942 · 304 × 20,570 · 404 × 22,347 |
| HEAD | 308 | 0 | 0 | 200 × 50 · 404 × 258 |
| LIST | 16,899 | 0 | 23,899,423 | 200 × 16,899 |
| MULTI_DELETE | 1,947 | 344,742 | 447,933 | 200 × 1,947 |
| PUT | 2,669 | 3,869,828 | 1,192 | 200 × 2,667 · 412 × 2 |

Summing the per-fixture cumulative worker-close counters gives 4,214,570 request bytes and 44,460,393 response bytes. GET includes conditional checks and absent objects. Median request and response bytes were 100,918 and 1,619,591 for zero, 195,331 and 1,887,107 for one, and 349,402 and 2,338,893 for three. These are proxy payload counts. HTTP headers, lower transport layers and full process-tree attribution are outside these counters.

The 24 verified rates through drain ranged from 0.389 to 0.431 transactions/s. The proxy recorded peaks of 46 objects and 75,526 bytes. The nine half-second collection polls in each of three drains impose at least 13.5 seconds of waiting per fixture; these observations do not estimate unconstrained capacity.

- Registration: pooled median 9.35 ms.
- Acknowledgement: pooled median 10.43 ms.
- Renewal: pooled median 10.06 ms.
- Replay processing: pooled median 9.14 ms.
- Cold recovery: pooled median 2,634.33 ms.
- Expiry and resnapshot: pooled median 35.70 ms.
- Initial snapshot transfer from first pull start through completed unit: median 9.15 ms across 21 samples. Expiry resnapshot transfer is not isolated because rejected probes cannot be distinguished.
- Recovery record to first verified subsequent update: median 268.15 ms across 3 cases; this begins after recovery, not at failure.

The report contains 144 work/drain interval samples, including verified publication, delivered/replayed units and nonduplicate nonsnapshot unit counts, mutation request attempts and successful request bytes, and sampled worker, PostgreSQL postmaster and supervisor CPU deltas where both endpoints allow attribution. Boundary-overlapping mutations are counted separately rather than assigned to either phase. Supervisor-to-worker command/response bytes are measured, but they are not subscriber or network wire bytes. Proxy-observed mutation intervals yield lower and upper storage byte-time bounds; they exclude time outside the first and last recorded mutations and are not full-lifecycle storage byte-time.

These samples do not independently time admission or a complete client drain. Phase delivery unit counts do not by themselves establish complete client drain. CPU and object-operation attribution to roles remains incomplete, as do true process-tree peaks, internal delete queue, queue and retained-history high-water, matching terminal obligations and total lifecycle cost. Missing or unmeasured fields remain explicit in the JSON. The finite run cannot establish long-run equilibrium, partner economics or a production cost target.

Independent Astra review checked 315 observations and 246 complete units: 216 nonsnapshot units, including 27 replay units, and 30 snapshots, including nine replacements. All 288 offers were late; 51 were more than one second late, including 48 after drains and three after recovery. The 0.3893–0.4312 verified transactions/s range includes the final drain; it is not an admission or drained-unit rate.

The same review accounted for 4,616 physical mutation attempts over 57 closes and 216 listings. Four drain-start listings had background writes between timestamp and listing; the listing-interval evidence reconciled them. All 72 settlements contained 7–11 objects and 9,048–21,319 bytes, with no unused eligible object or attempted deletion still present. It checked 27 watermark proofs; 36 adjacent settlement comparisons removed all 60 earlier L0 files and changed the sorted run, with at least one per fixture. The 18 positive settled object deltas reflected active stock; close inventories contained 11–14 objects. Proxy peaks were 46 objects, 75,526 bytes and 21 WAL files; observed worker peak RSS was 37,486,592 bytes. The largest last samples were 3,741 total requests, 3,700 product requests and 46 controls, including up to five cleanup controls. These are separate maxima. Each Low/709 resume consumed 11 WAL IDs, including one zero-fence, from 21 available.

Across 144 work/drain phases, the review counted 80,509 operations. Work phases contained 2,087 fully enclosed mutations and 2,362,281 successful request bytes. Drain phases contained 2,054 fully enclosed mutations and 1,203,391 attempted request bytes, of which 1,201,867 were successful; two were conditional manifest 412s (zero and pin), preserving the preceding 498-byte object until subsequent deletion. One mutation overlapped both phases, and 474 PUTs fell outside them. Drain durations were 5.813–6.467 seconds. These are request-byte and interval counts, not full network transfer or complete lifecycle cost.

The reducer validates recorded structure and accounting and relies on the driver for its checks. Astra's independent trace review supplies the separate observations above; neither alone establishes unmeasured gate requirements or production readiness.

The [failed attempt 5](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8011244029) and [subsequent record](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8011467479) remain part of the evidence. Attempt 4 below is a separate historical candidate and is not merged into attempt 6 statistics.

## Reproduction and prior attempts

Use the [live procedure](application.md#reproduction) with `--campaign economics` at the attempt 6 revision above. Run `python3 -B evidence/ms140/cost_report.py TRACE` on the private trace. The stricter peak and request checks at `8fee2c5e` reproduced the checked-in JSON byte for byte. These measurements use five fixed results. Only the absent arm omitted the additional online LEFT query. Slow replay started after the third change. Recovery interrupted window three after B. The pin arm held a read across each window. Every settlement also acquired and released protection. The commit timestamp comes from PostgreSQL.

The [first two attempts](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8007625651) and [third attempt](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8008317353) document early collection, the age cutoff and finite Low-ID exhaustion. No ceiling changed.

[Attempt 4](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8008738224) ran 24 fixtures. Its contemporaneous review found 72 settlements at 7–11 objects. It lacks the later watermark evidence required by the current reducer and cannot substitute for attempt 6.

The attempt 4 candidate was revision `2e113213f5ba9148956b7dc3faf022f4250f9def`, tree `765b25359afae302c5720f4cb95a463169bd7012`, source pin SHA-256 `0df9b6527950d2bfb0b6557e77a07f776488939db6bc7e9bc11d416962e3a7a1`, binary SHA-256 `ffa70e1967f419b15fa023ba723b35cf6ec76c82967653286edae35f889e629f`. The private W5 log SHA-256 is `dd1ef88e15eb4c7f1c659c2b1810fee10706f544fa76da456ddbd7fefa8700bc`. PostgreSQL was 18.7; the pinned Silo image digest was `c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`.
