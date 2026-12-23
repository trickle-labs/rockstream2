# MS-140 bounded economics observations

One and three active readers each needed at most 171 bytes of sampled
sales history. Three readers tripled the encoded changes and added 276
median proxy requests per fixture. Slow replay increased sampled history
to 492 bytes. A fourth unacknowledged change required a new snapshot.

[Schedule](../../scripts/native_ms140_costs.py) and
[measurements](economics.json) cover 24 fresh fixtures, three per arm
in rotating order. All ran five fixed results. Only the absent arm omitted
the additional online LEFT query. The zero-reader case measures maintenance
alone. Slow replay started after the third change. Recovery interrupted
window three after B. The pin arm held a read across each window. Every
settlement also acquired and released protection. This campaign used the
in-memory W5 client and excludes SQLite transaction costs.

The executable candidate was revision `2e113213f5ba9148956b7dc3faf022f4250f9def`, tree `765b25359afae302c5720f4cb95a463169bd7012`, source pin SHA-256 `0df9b6527950d2bfb0b6557e77a07f776488939db6bc7e9bc11d416962e3a7a1`, binary SHA-256 `ffa70e1967f419b15fa023ba723b35cf6ec76c82967653286edae35f889e629f`. The private W5 log SHA-256 is `dd1ef88e15eb4c7f1c659c2b1810fee10706f544fa76da456ddbd7fefa8700bc`. PostgreSQL was 18.7; the pinned Silo image digest was `c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`.

The owner verified an Apple M1 Pro with 32 GiB, macOS 27.2.1 (26B131),
Docker Desktop engine 29.10.1 on arm64 and Rust 1.100.1. Use the
[reviewed protocol](../../docs/planning/ms140.md#bounded-delivery-experiment-and-economics)
with `--campaign economics` on that revision. Run the
[report reducer](cost_report.py) as `python3 -B evidence/ms140/cost_report.py TRACE`
at the evidence revision. The commit timestamp comes from PostgreSQL.
Read time includes oracle verification and bounds the publication time
from above. Client time ends before acknowledgement. Delivery bytes
exclude snapshot units. The expiry arm delivered snapshots only.

Rates, byte counts, worker CPU, worker exit peak RSS and proxy requests are
medians across three cases per arm. Rates include the final drain. Latencies
pool all samples per arm, including replay. History and metadata are sample
maxima. CPU sums exit measurements, RSS uses the highest observed exit peak
in each case and requests include all recorded statuses through close.

| Arm | Verified tx/s | Commit → read ms | Commit → client ms | Delivery + replay JSON bytes | Worker CPU s | Worker peak RSS MiB | Proxy requests | Max history / metadata bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| absent | 0.43 | 193.21 | — | 0 | 3.35 | 35.19 | 3,098 | 171 / 697 |
| zero | 0.43 | 217.67 | — | 0 | 3.23 | 35.14 | 3,112 | 171 / 697 |
| one | 0.42 | 215.11 | 224.26 | 10,578 | 3.37 | 35.44 | 3,403 | 171 / 722 |
| three | 0.42 | 221.09 | 254.68 | 31,734 | 3.77 | 35.52 | 3,679 | 171 / 770 |
| slow | 0.42 | 216.54 | 780.72 | 10,578 | 3.48 | 35.23 | 3,388 | 492 / 722 |
| recovery | 0.39 | 213.77 | 222.76 | 10,578 | 3.61 | 35.28 | 3,674 | 171 / 722 |
| expiry | 0.40 | 217.28 | — | 0 | 3.47 | 35.27 | 3,337 | 644 / 708 |
| pin | 0.43 | 219.65 | — | 0 | 3.35 | 35.16 | 3,191 | 171 / 862 |

The target was one transaction per second. All 288 offers were late, 51 by
over a second. Median lateness was 7.63 ms and maximum lateness 7.01 s.
The fixture never caught up in bursts. Verified throughput including drain
ranged from 0.388 to 0.429 transactions/s. This does not estimate capacity.

## Recovery and retention

* Registration, acknowledgement and renewal took median 9.16, 10.46 and
  10.21 ms over 30, 246 and 36 successful calls. Initial snapshot transfer
  took 8.03–9.62 ms across 21 snapshots. The 27 slow replay units took
  median 8.97 ms each after the client returned. Across nine expiries the
  full refusal, registration wait and fresh snapshot took 34–1,637 ms.
  Rejected probes prevent isolating transfer time for those snapshots.
* Cold recovery took 2.58–2.65 s. The next verified update followed the
  recovery record by 271–285 ms. Each recovery used 11 WAL IDs.
* The 72 drains took 5.82–6.69 s each. All settled inventories contained
  7–11 objects, at most 21,328 bytes. Independent replay found only active
  references, zero eligible objects and no attempted deletes still present.
  Counts rose in 18 successive-window comparisons with changes in referenced
  stock. Every fixture showed compaction. The reviewer counted 36
  cross-window L0 disappearances. Proxy peaks were 46 objects and 75,539
  bytes. Post-close inventories held 11–16 objects.
* Across 57 store closes there were 4,628 mutation attempts, four conditional
  412 responses and otherwise 200. Pre-drain counts exclude settlement pins.
  Including those operations in replay changed 582 WAL writes and 537
  reclaims to 726 and 564. Reclamation required observed disappearance.

## Limits

The [first two attempts](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8007625651)
and [third attempt](https://github.com/trickle-labs/rockstream2/pull/748#issuecomment-8008317353)
document early collection, the age cutoff and finite Low-ID exhaustion.
No ceiling changed.

Encoded JSON sizes omit transport overhead. Precise wire bytes, storage
byte-time, the internal delete queue, true process-tree peaks, per-role
attribution, separate admission rates and matching terminal obligations
remain unavailable. These observations cannot establish long-run
equilibrium, total lifecycle savings or partner economics.
