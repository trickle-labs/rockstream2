# MS-130 application SQL on the native development path

[Assignment and reviews](https://github.com/trickle-labs/rockstream2/issues/741) ·
[Admitted queries in numerical order](../../docs/planning/implementation-plan.md#application-sql-contract) ·
[CLI and limits](../../docs/reference/native.md#experimental-ms-130-application-sql) ·
[Guards and negative controls](../../VERIFICATION.md#embedded-preview-obligations)

The hypothesis was that current keyed images suffice for exact retractions and
cold continuation of all seven definitions within the existing MS-120 envelope.
Each installation maintains one chosen definition alongside five base results.
The comparison requires the complete cut, types, multiplicities, receipts,
group outcomes and subsequent update. A stale switch, early feedback, missing
fault, unexpected transport error, failed drain or exceeded bound stops the run.

All 44 distinct required cases passed across three reviewed revisions.
Use campaign 1 cases 00–24, campaign 2 cases 00–05 and campaign 3 cases
00–12 for the non-overlapping set (259 endpoint drains). Including five
repeated controls, 49 cases passed with 306 drains and verified cleanup.
Two additional attempts stopped and are retained below. Final exclusive
inspection found zero fixture containers or networks, no remaining workers
and an available port.

## What distinguished the histories

The [live driver](../../scripts/check-native-ms130.py) compares the maintained
bag with [PostgreSQL and independent raw rows](../../scripts/native_ms130_oracle.py).
Each of the 14 W5 histories creates a scan generation while writes advance,
replays the suffix, then builds the indexed replacement. A and C produce the
same bag across an intervening B. Activation with stale evidence fails, fresh
verification and activation at C succeed. The worker is killed. Source-disabled
inspection checks the committed state before a writable restart. The [pair
checker](../../scripts/native_ms130_compare.py) requires two distinct installations
with equal visible bags before the change and unequal, correct results after.

| Query | Support at the cold cut, absent vs present | First subsequent transaction |
| --- | --- | --- |
| 1 plain and 2 nullable LEFT | 5 vs 6 orders, no vs one unmatched order for customer 9 | Insert customer 9. Observe NULL extension vs 20.00. Then insert two identical matches and delete one at a time for customer 3. |
| 3 DISTINCT | 4 vs 5 orders, one vs two for key 1 | Delete order 102. Key 1 disappears vs survives. Key zero maps to one NULL class. |
| 4 EXISTS and 5 NOT EXISTS | One vs two matches for key 1 | Delete 102. Only the one-match case crosses zero, with opposite effects on the two region bags. |
| 6 grouped and 7 scalar MIN/MAX | 5 vs 6 orders. An extra 20.00 lies between 10.00 and 25.00. | Delete 101 and 102 together. Group 1 disappears vs survives. The scalar maximum becomes 4.00 vs 20.00. Then check all-NULL and empty results. |

Every W5 run also freezes the failing narrow-cast sibling, advances a healthy
group, cancels a build, rejects its activation, retains a protected copy across
drop and checks absence after release. Settlement removed one earlier WAL object
per run for queries 1–5 and three for 6–7. The 11 additional process cases
exercise lost feedback and duplicate delivery for 1 and 3, interrupted backfill
and dropped activation upload for 1, durable cancel and drop plus lost activation
response for 3, interrupted catch-up for 4, durable activation for 5 and lost
replacement responses followed by deletion for 6 and 7. These are selected
cuts through the shared [fault driver](../../scripts/native_lifecycle_faults.py).

The [Rust oracle](../../crates/rock-cli/src/native/view/histories.rs) generates
small exhaustive transitions and checks every complete cut on both plans.
It challenges spurious extension, NULL equality, duplicate weights, retraction,
existence and successor errors. The [cold tests](../../crates/rock-cli/src/native/online/tests/application.rs)
exercise the durable batch and replay checks including equal results with lost
support. [Binding controls](../../crates/rock-sql/tests/application.rs) include
wrong catalog identities. No direct SQL writes enter the native owner. Direct
change batches test the evaluator and the existing workspace direct-write cases
remain separate.

## Measured costs

The tables show the larger observation per column across one present and one
absent run per query. Each run includes both plans and all five base results.
Workloads differ between families. Values are descriptive, with no ranking or
steady-state inference. The [reducer](summary.py) exposes both individual
measurements, image multiplicities, observed access counters and timing scope.

CPU seconds sum the init and resume workers. RSS is the larger of their peaks.
Inspect, drain, PostgreSQL and Silo are excluded from those two columns.
Objects and bytes are peak physical inventory. Requests use the supervisor
budget total. Sent and received sum the request and response bytes across
wire operations. The last two columns describe post-drop settlement.

| Query | CPU-s | RSS-MiB | Objects | Bytes | Requests | Sent | Received | Settled | Bytes-settled |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 0.98 | 33.91 | 38 | 30912 | 1147 | 716151 | 1346640 | 10 | 10534 |
| 2 | 0.99 | 34.11 | 38 | 30509 | 1143 | 713047 | 1353624 | 10 | 10655 |
| 3 | 0.80 | 33.97 | 37 | 27258 | 987 | 596187 | 1154271 | 11 | 11171 |
| 4 | 0.83 | 34.02 | 37 | 27146 | 983 | 593796 | 1150543 | 11 | 11149 |
| 5 | 1.00 | 34.16 | 38 | 28506 | 1056 | 631163 | 1152488 | 11 | 11083 |
| 6 | 1.50 | 34.11 | 37 | 27055 | 1208 | 729403 | 1351050 | 14 | 14339 |
| 7 | 0.98 | 33.97 | 37 | 26725 | 1091 | 663530 | 1276565 | 14 | 14336 |

All timings below are milliseconds. Advance is the slowest recorded successful
source transaction through observed publication, including PostgreSQL, oracle
and feedback. Read includes view validation. Cold includes fresh inspection,
drain and comparison. Next measures the first subsequent advance separately
from writable startup. Create sums build, step and verification including
catch-up. Replace sums build and first verification. Catch-up measures the
second verification after writes. Activate and switch are the successful
generation selections. Settle includes maintenance and the age wait.

| Query | Advance | Read | Cold | Next | Create | Activate | Replace | Catch-up | Switch | Cancel | Drop | Settle |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 348.40 | 79.28 | 294.47 | 222.70 | 19.94 | 14.44 | 19.43 | 3.15 | 12.33 | 6.39 | 10.08 | 772.52 |
| 2 | 318.06 | 47.08 | 291.31 | 238.56 | 21.36 | 11.83 | 19.53 | 3.17 | 13.01 | 6.59 | 9.85 | 734.31 |
| 3 | 226.90 | 3.25 | 300.06 | 213.75 | 21.80 | 13.32 | 19.11 | 3.26 | 13.24 | 6.10 | 9.80 | 770.06 |
| 4 | 229.76 | 3.54 | 301.27 | 229.76 | 20.98 | 12.85 | 15.97 | 3.17 | 16.69 | 6.10 | 9.69 | 760.20 |
| 5 | 423.81 | 11.76 | 303.53 | 423.81 | 19.34 | 13.68 | 18.49 | 3.14 | 12.91 | 5.92 | 9.69 | 764.12 |
| 6 | 483.03 | 105.71 | 339.07 | 483.03 | 19.60 | 12.16 | 17.94 | 3.19 | 12.21 | 8.63 | 13.37 | 1363.16 |
| 7 | 233.40 | 103.45 | 311.38 | 219.51 | 22.88 | 12.89 | 18.92 | 3.14 | 12.18 | 6.13 | 10.82 | 1332.33 |


### Work and admission

[Release measurements](access.jsonl) at `171ce7dffe50237c337b7a4c0af4487ceb9b175e`
vary unrelated rows and real fanout independently. With one match and 2, 10
and 32 total images, scans visited 4, 20 and 64 images across old and new
contributions. Indexed queries 1–6 visited two at each size and 62 at 31
matches. Indexed scalar extrema used four endpoint probes and zero image visits
for these nonzero values. Both plans copied 2, 10 and 32 images. These logical
counters exclude tree internals, index staging, serialization and I/O.
The complete image copy and bounded verification scans remain real costs.

The 20-control recovery test charged 56,291,575 hydration units for the
escaped LEFT fixture and 55,917,768 for its predecessor against one 100 million
budget. Exact and excess image, change and work tests include 32 images,
31 matches and deletion of 30 equal extrema. The [reservation](../../crates/rock-cli/src/native/recovery_budget.rs)
continues to cover active, building and retiring state, retained transactions,
read copies, WAL, manifests, checkpoint and compaction work, outstanding I/O
and recovery reserves. The [contract](../../docs/planning/implementation-plan.md#application-sql-contract)
keeps 64 ordinary and 68 in-flight replay files, writable reopen through 66,
interruption bound k + g ≤ 2, checked Low exhaustion, 768 objects, 48 MiB,
8192/120/32 requests, 384 MiB supervised RSS and strict settlement below
18 objects. These observations cannot qualify a larger envelope, long-run
reclamation, production, logical replacement, historical reads or full G3a.

## Trace provenance and replay

The host was an Apple M1 Pro with 32 GiB, arm64 Darwin 27.2, Rust 1.100.1,
Python 3.9.6 and Docker Desktop engine 29.10.1. Each case used PostgreSQL
18.7 over a private socket and disposable, isolated Silo
`pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`.
See each fixture_pin event for the effective PostgreSQL settings, config
digest, Silo identity, empty inventory and budgets. Each supervisor serialized
cases, checked the prior raw trace hash and capped the campaign at 2,700 s,
with at most 180 s setup, 180 s scenario, 300 s cleanup and 8 MiB captured
per case. The inner fixture enforces at most 20 workers and 180 s. Each
numbered archive contains its own supervisor and sanitized, compressed
event streams with checksums. The original stops are part of the record.

1. [First campaign](1/) · [review](https://github.com/trickle-labs/rockstream2/issues/741#issuecomment-7998116206).
   Cases 00–24 completed all SQL and interruption checks with 100 drains.
   Four more predecessor fixtures passed. Case 29 stopped on a 304 GET
   delivery failure adjacent to the post-catch-up SIGKILL at cut 25293616.
   The [ordering test](../../scripts/native_lifecycle_fixture_tests.py) failed
   on the old path. The fix requires idle checks on both sides of suspension
   before killing the resnapshot worker. Intentional faults are unchanged.
2. [Second campaign](2/) · [review](https://github.com/trickle-labs/rockstream2/issues/741#issuecomment-7998528984).
   Seven passed including additive and two confirmed suspensions on twin5a.
   Case 07 stopped at the first Low reopen update of tail67fence-two.
   Four 206 SST responses failed delivery about 21 ms after the update
   observation, consistent with normal shutdown overlapping background reads.
   The timing alone cannot establish causation. The normal quit regression
   failed before the fixture allowed one 250 ms compactor poll and required
   three stable idle samples within one second. The drain still checks all
   responses. The wait cannot rule out later background I/O.
3. [Third campaign](3/) · [review](https://github.com/trickle-labs/rockstream2/issues/741#issuecomment-7998699069).
   The revised supervisor requires recovery idle events and includes all four
   tail cases and the remaining MS-105, MS-106 and MS-120 fixtures.
   All 13 passed. Tail 66, 67 with fence interruption, 68 and Low 577
   recorded respectively 1, 3, 3 and 7 recovery idle events. MS-105 twins
   and unavailable dependency, both MS-106 group outcomes, both MS-120 W5
   runs and both six-cycle automatic runs passed. At cycles 2, 4 and 6 the
   maximum settled inventory was 17 objects in each configuration with
   14,336 and 16,548 bytes respectively (two and five base results). The
   margin under 18 is one object. This repeats selected regressions from
   [MS-120](../ms120/README.md), with one automatic run per configuration.

The failed logs end in a reconciliation requirement. Their suppressed tails
are represented by length and SHA-256 only (1,284 and 1,225 bytes). Neither
case counts as a pass. Subsequent exclusive checks found no fixture containers,
networks, Rockstream workers or temporary PostgreSQL workers and a free port.
The operator, publication, recovery and lifecycle code is unchanged since
campaign 1. Campaigns 2 and 3 used identical executables. After the live
runs, review found that the parser erased an extra `LIMIT ALL` clause.
The [binder regression](../../crates/rock-sql/tests/application.rs) first
observed an incorrect Scalar admission. The application binder now rejects
the ALL keyword before parsing, including in nested queries. Tests preserve
all seven original query identities and allow comments containing that word.
This admission correction has local and CI coverage separate from the live
pins. No campaign used the rejected syntax.

### Commands

From the repository root, verify the archives and regenerate descriptive data.

```sh
for n in 1 2 3; do (cd "evidence/ms130/$n" && shasum -a 256 -c SHA256SUMS) || exit 1; done
python3 -B -m unittest discover -s evidence/ms130 -p test_summary.py
python3 -B evidence/ms130/summary.py evidence/ms130/1/*ms130-w5*.jsonl.gz
python3 -B evidence/ms120/summary.py evidence/ms130/3/*automatic*.jsonl.gz
python3 -B -m unittest discover -s scripts -p 'native_*tests.py'
cargo test --locked --offline -p rock-sql
cargo test --locked --offline -p rock-cli --bin rockstream --features test-publication-gate native:: -- --nocapture --test-threads=1
cargo test --locked --offline --release -p rock-cli --bin rockstream native:: -- --nocapture --test-threads=1
```

For live reproduction use a fresh, detached, clean checkout at the respective
revision in `/private/tmp/rockstream-ms130` and the [native fixture prerequisites](../../docs/reference/native.md#run-the-regression).
Build with `cargo build --locked --offline -p rock-cli --features test-publication-gate --bin rockstream`.
Use `python3 -B scripts/check-native-replacement.py --print-source-pin` and
`shasum -a 256 target/debug/rockstream` to verify inputs. Extract the corresponding
`campaign.py.gz` outside the checkout to a fresh private directory, verify its
uncompressed digest, and run the following preview there. Omit `--dry-run`
only for a separately reviewed live run with exclusive fixture ownership.
Each block belongs to its own directory and checkout. A different build
requires new pins and review. The original failures are timing dependent.

```sh
# 1 supervisor SHA-256 2e5ae560ecd3c1137dcb587a927a54db8cd8badbfbcdd6f71b7bf7212e2eedf3
python3 -u -B campaign.py --dry-run --source-revision e8f2fad67d1a633aebbcf9de0b78f5aeed4feb01 \
  --source-tree-sha256 773f7f6f8a36a0ff609e8fc1af253c92dddd5c2d21aec93f6104fbdd2203cc52 \
  --binary-sha256 a496415d746367eb0afd37db280832e9257d76c560b29e8a481f1ff85ef846a2
# 2 supervisor SHA-256 0278244d035481a10cb64ba4b1c100a33c77e0668d13f98032cb92da80943aec
python3 -u -B campaign.py --dry-run --source-revision d77c928dba5f3f653887de07323d41e924d093bc \
  --source-tree-sha256 8e152f5401316b90271417cdf246842f489c1806bc73422455f1c1b439b111e5 \
  --binary-sha256 a0a8025516113db1ab3242bbce7c82f83c74b6e3d3745cda867c8f19edaf2a04
# 3 supervisor SHA-256 fe5983de3cb50eb832711af09f97effc125af88d44063b84abee965edde3f38b
python3 -u -B campaign.py --dry-run --source-revision 66a0b76f2a74516319fa6084b25a9d9847f08af2 \
  --source-tree-sha256 91fe85ccbbc7511d179ea5d77e27de0fb59a748d757995083c508fcf8b990856 \
  --binary-sha256 a0a8025516113db1ab3242bbce7c82f83c74b6e3d3745cda867c8f19edaf2a04
```
