# MS-140 sales retention experiment

[Tracking issue](https://github.com/trickle-labs/rockstream2/issues/745) ·
[Approved design and gate matrix](../../docs/planning/ms140.md) ·
[Native recovery limits](../../docs/reference/native.md#experimental-ms-110-recovery)

## Question and decision

Can one bounded sequence of complete sales bags survive a worker crash,
retain a disconnected reader through three commits and release the obsolete
version under the existing compaction and recovery limits? A skipped commit,
wrong result, unsupported protection, failed drain, unexplained growth or
missed fault stops the experiment. Preserve the failed attempt. A successful
run permits further investigation of the application surface. It cannot
establish equilibrium, partner suitability or G3a.

## Scope

This is a fresh `ms140-v1` installation. Only a debug build with
`test-publication-gate` accepts the supervisor configuration. The private
supervisor holds an installation key outside the worker and acts for three
fixed synthetic slots. The key authenticates the selected head and cursors.
The supervisor supplies no recovered database rows.

This first test exercises sales with the five-result workload and MS-130's
ordinary LEFT query online. It separates the backfill and subscription
phases. A pending build bars delivery commands and a live subscriber bars a
new build. There is no public authentication endpoint here. Independent
principals, durable client transactions, delivery across an active replacement,
pins, additive DDL and the orders and balances group need separate evidence.

## Replay

Use the [exclusive Mac fixture](../../scripts/native_lifecycle_fixture.py)
with PostgreSQL 18.7, its pinned Docker Desktop daemon and Silo image.
Only run a reviewed revision with a reviewed schedule and stop conditions.
Use a clean tree and record the source commit, source tree digest and actual binary digest.

```sh
cargo build --locked --offline -p rock-cli --features test-publication-gate --bin rockstream
python3 -B scripts/check-native-replacement.py --print-source-pin
shasum -a 256 target/debug/rockstream
python3 -B scripts/check-native-ms140.py --binary target/debug/rockstream \
  --binary-sha256 "$binary_sha256" --source-revision "$revision" \
  --source-tree-sha256 "$tree_sha256"
```

Allow one fixture within the [campaign limits](../../docs/planning/ms140.md#bounded-delivery-experiment-and-economics).
The supervisor retains the 180-second fixture deadline, 20-worker limit,
384 MiB child RSS ceiling, 8,192/120/32 request budgets and physical limits.
Its dedicated bridge permits unmeasured outbound traffic. Keep the loopback
endpoint, private socket and synthetic data isolated. Never reuse a namespace.
On interruption or failure preserve the isolated fixture and reconcile
ownership before cleanup. Keep private keys and raw diagnostics out of evidence.

The [driver](../../scripts/check-native-ms140.py) consumes real PostgreSQL
commit ends and transaction IDs. It starts snapshot transfer at S, advances
to A, interrupts a consumer during A and kills the worker after the second
consumer acknowledges B. Source-disabled inspection precedes resume.
A and C have equal results and distinct positions. The [client](../../scripts/native_ms140_client.py)
stages frames and checks each complete boundary against
[raw customer and order images](../../scripts/native_ms140_oracle.py)
and the original SQL. The slow consumer then exceeds lag three. Replay the
surviving consumer's last transaction after settlement and require another
online build. The [Silo observer](../../scripts/native_silo.py) checks the
literal version marker in uncompressed uploads and reconciles inventory
through shutdown. Retain worker exit status, drain observations and both
object and byte counts. Missing marker evidence is inconclusive.

Run the offline checks with
`python3 -B -m unittest discover -s scripts -p 'native_ms140*_tests.py'`.
They exercise the driver with synthetic responses. Only an actual live run can
establish process, storage and cleanup behavior.
