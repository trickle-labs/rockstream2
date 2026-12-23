# MS-140 bounded economics observations

The completed W5 campaign contains 24 independently initialized cases: three repetitions of each arm, interleaved. All completed cases pass the reducer checks in [economics.json](economics.json); the independent raw-trace review is summarized below. These are finite local observations, not production qualification or a lifecycle savings claim. Zero subscribers is a maintenance baseline, not equivalent delivery service.

The executable candidate was revision `2e113213f5ba9148956b7dc3faf022f4250f9def`, tree `765b25359afae302c5720f4cb95a463169bd7012`, source pin SHA-256 `0df9b6527950d2bfb0b6557e77a07f776488939db6bc7e9bc11d416962e3a7a1`, binary SHA-256 `ffa70e1967f419b15fa023ba723b35cf6ec76c82967653286edae35f889e629f`. The private W5 log SHA-256 is `dd1ef88e15eb4c7f1c659c2b1810fee10706f544fa76da456ddbd7fefa8700bc`. PostgreSQL was 18.7; the pinned Silo image digest was `c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`.

Hardware and OS: the sanitized report does not record a verified hardware or OS description; host inspection was unavailable. Do not compare these numbers across machines as normalized performance.

Each rate is the median of the three per-case verified transaction rates over the first window start through the third drain end. Latencies are medians of all recorded samples pooled across the three cases, in milliseconds; client latency combines delivery and replay. Byte, worker CPU, worker peak RSS and proxy request figures are medians of three per-case totals or peaks. History and metadata are the maximum sampled values across the three cases, not total retained physical storage. Worker CPU sums recorded exit CPU for worker processes, and RSS is the maximum exit peak within a case. Requests sum reported GET, HEAD, LIST, PUT, DELETE and MULTI_DELETE counters through worker close; they include expected non-success statuses. Encoded units are application JSON measurements, not network wire bytes.

| Arm | Verified tx/s | Commit → read ms | Commit → client ms | Delivery + replay JSON bytes | Worker CPU s | Worker peak RSS MiB | Proxy requests | Max history / metadata bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| absent | 0.43 | 193.21 | — | 0.00 | 3.35 | 35.19 | 3,098.00 | 171 / 697 |
| zero | 0.43 | 217.67 | — | 0.00 | 3.23 | 35.14 | 3,112.00 | 171 / 697 |
| one | 0.42 | 215.11 | 224.26 | 10,578.00 | 3.37 | 35.44 | 3,403.00 | 171 / 722 |
| three | 0.42 | 221.09 | 254.68 | 31,734.00 | 3.77 | 35.52 | 3,679.00 | 171 / 770 |
| slow | 0.42 | 216.54 | 780.72 | 10,578.00 | 3.48 | 35.23 | 3,388.00 | 492 / 722 |
| recovery | 0.39 | 213.77 | 222.76 | 10,578.00 | 3.61 | 35.28 | 3,674.00 | 171 / 722 |
| expiry | 0.40 | 217.28 | — | 0.00 | 3.47 | 35.27 | 3,337.00 | 644 / 708 |
| pin | 0.43 | 219.65 | — | 0.00 | 3.35 | 35.16 | 3,191.00 | 171 / 862 |

The source offered 288 transactions; all were late and 51 were more than one second late. Observed rates ranged from 0.388 to 0.429 transactions/s through drain. There was no burst catch-up. Each case ran 12 verified transactions in three windows, with settlement after each. The independent review found 72 settlements with only active references, 36 cross-window L0 disappearances and 18 positive object deltas attributable to active stock. Across the log it counted 4,628 mutation attempts: four conditional 412 responses and the rest 200, across 57 closes. Every recovery used 11 WAL PUTs. WAL writes/reclaims were 582/537 in the pre-drain subset and 726/564 including drain. The latter totals include protection-control work.

- Registration: pooled median 9.16 ms.
- Acknowledgement: pooled median 10.46 ms.
- Renewal: pooled median 10.21 ms.
- Replay processing: pooled median 8.97 ms.
- Cold recovery: pooled median 2,628.24 ms.
- Expiry and resnapshot: pooled median 39.24 ms.
- Initial snapshot, first pull start through completed unit: pooled median 8.92 ms (21 samples). Expiry resnapshot transfer samples are excluded because rejected pulls cannot be distinguished from accepted pulls.
- Recovery record to first verified subsequent update: median 278.47 ms (3 cases). This interval starts after the recovery record, not at failure.

The proxy high-water reached 46 objects; sampled inventories can miss such transient peaks. The complete raw inventory review observed disappearance rather than relying on delete responses. The pre-drain WAL counts in the machine-readable report exclude later drain and protection-control writes.

The report does not establish complete worker or PostgreSQL process-tree CPU, full-lifecycle Silo CPU or peak RSS, storage byte-time, network wire bytes, per-role object operations, actual pending-delete queue, queue/history high-water, admitted and drained rates, matched terminal obligations or total lifecycle cost. Snapshot and client JSON sizes are not wire sizes. Sampled history and metadata maxima can miss peaks. The bounded run does not establish long-run equilibrium, production cost or a subscriber-count target.

Earlier failed or incomplete trials remain part of the record: [issue #748 comment 8007625651](https://github.com/trickle-labs/rockstream2/issues/748#issuecomment-8007625651) and [comment 8008317353](https://github.com/trickle-labs/rockstream2/issues/748#issuecomment-8008317353). They are not included as successful repetitions above.
