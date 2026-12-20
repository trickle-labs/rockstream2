# Overlapping native results

The maintainer accepted [MS-105](https://github.com/trickle-labs/rockstream2/issues/683#issuecomment-7887808691) and separately authorized five overlapping results. This synthetic local diagnostic does not qualify a production engine, provider or deployment.

## Workload

Use the MS-105 schema, C collation and exact numeric semantics. The following SQL defines five separate publication groups. Compare arms containing the first one, first two and all five results.

```sql
SELECT c.region, COUNT(*), SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.region;
SELECT c.region, COUNT(*) FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.region;
SELECT c.region, CAST(SUM(o.amount) AS numeric(4,2)) FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.region;
SELECT c.region, COUNT(*) FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE o.amount > 0 GROUP BY c.region;
SELECT c.region, SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE o.amount > 0 GROUP BY c.region;
```

Retain the existing coupled orders projections and their overflow failure control identically in every arm. Include and disclose their fixed cost. Exercise negative, zero and positive amounts, unmatched rows, sign crossings, deletes and changes on both sides. Independently compare all results with these PostgreSQL queries at matched transaction cuts. Reject mode or definition mismatches. Preserve the original native entry point and its regressions.

The current engine rejects combined count and sum above a post-join filter. Filtering order images before a second W1-G engine is specific to this fixed fixture and must match PostgreSQL at sign crossings. This does not establish a general filter optimization.

## Guarantees

Commit affected results or group-local failures, source identity, progress, receipt and continuation together to remote storage before publication or acknowledgement. Failed-group ordinary reads refuse. Explicit stale reads identify the previous cut and failure. Healthy groups advance while the failed group remains frozen through reversal and restart. Recovery cannot rebuild frozen results from later source images.

Shared execution must preserve the separate failure boundary of each of the five groups. If one result fails, every healthy result, including another result using the same join and aggregate state, must continue at its own correct cut. Apply the R3 cast after SUM. Check both positive and negative numeric boundaries and induce actual R3 overflow from multiple individually valid orders. Verify reversal leaves R3 frozen while healthy siblings advance, including after restart, against independent PostgreSQL results.

After the predecessor and all its local state are gone, recover exact results and process a distinguishing next transaction. Preserve supervised predecessor exclusion and endpoint drain, reader expiry, resource bounds, failed-delete accounting, compaction, pressure refusal and recovery reserves. Use separate buckets for incompatible fixtures. Existing MS-105 qualification limits apply.

## Measurement and acceptance

Freeze the fixture, transaction history, offered rate, result definitions, duration, warmup, repetitions, machine, binary, source revision, versions, read load, recovery and drain windows before comparison. Run each arm under equal durability, freshness, retention and fault assumptions. Report every repetition, variability and reproducible commands. Include fixed common work and attribute per-result work when measurable.

Report source-image and result-map access counts, identifying what they exclude, especially join-engine internal arrangements. Report object requests by operation and status, retries and body bytes in both directions. Account for reads, administrative traffic, recovery and maintenance separately where possible. Measure actual ingestion throughput, correlated source-commit-to-readable publication latency including tails, worker CPU and peak RSS, peak and settled physical objects and bytes, cold recovery time and bytes, and the first correct cold update. Compare one-to-two and two-to-five changes, including sensitivity to unrelated state.

Count relevant join arrangement probes and visits as well as native maps. If those counts cannot be obtained, state-access amplification is unmeasured and the milestone's measurement acceptance remains open. The cold next-update cases must include previously unmatched rows and a sign crossing, each checked against independent PostgreSQL SQL.

The existing `rockstream_w1_ladder` instrumentation may count engine probes, visits, matches and copied bytes. Identify instrumented builds and measure ordinary throughput separately. Attribute each engine and state map without double counting.

Run independent PostgreSQL SQL oracles with distinguishing negative controls. Exercise interrupted durable writes, lost responses, duplicate feedback, complete local loss, exclusive handoff, reader expiry and wrong source. Freeze the orders group through overflow and reversal while healthy groups continue. Refuse safely under failed deletion, recover after relief and demonstrate bounded physical debt through repeated churn and compaction. Report failures and unavailable measurements. Incorrect SQL, lost continuation, unsafe feedback, unexcluded writers, hidden local dependencies or growing unbounded debt block the affected claim. Do not select optimizations before measurement establishes a bottleneck and protected guarantees.
