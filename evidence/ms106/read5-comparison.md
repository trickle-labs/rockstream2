# Five-hertz overlap comparison

The blanket retry statement in the retained JSONL headers needs the [recovery Admin correction](retry-accounting-correction.md). The raw records remain unchanged.

The [separately declared profile](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7891654683) completed both matrices with exit 0. [Ordinary JSONL](read5-ordinary.jsonl), [ordinary stderr](read5-ordinary.stderr), [instrumented JSONL](read5-instrumented.jsonl), [instrumented stderr](read5-instrumented.stderr), and the [lossless compaction spool archive](read5-instrumented-spools.tar.gz) are the raw outputs.

| Artifact | SHA-256 |
| --- | --- |
| Ordinary JSONL | `d5395354c45a77163d237365ca273331e59eea405c3d4d96110a17b60239d778` |
| Instrumented JSONL | `269b6743534cd61f93934450bbff3b17b6b5ee448231d15b0f2205ba433e150a` |
| Both empty stderr files | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| Spool archive | `daff27851581d965c8694292160fecd7024fec8a74fa1a44494cb512f575b53f` |

The runner was `e1922e53bd91094e0dc8e6df3c9b474c63baf844`, with benchmark script SHA-256 `2eb2ca76030818f08fbceebf46bf9f11ee1af3c0771a01f6cbcbd089aa356d4f` and Silo proxy `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`. Binary and decoder identities, host, Python and PostgreSQL versions are recorded in the JSONL headers. Decoder source and build text in spool metadata are caller-reported and remain unverified by the runner.

Each matrix includes 18 independent arms, three repetitions, 0/8 unrelated customer-order pairs, 1/2/5 results and three windows of 96 transactions. Source offers and snapshot batches each target 5/s from the same initial target. Every batch reads five results, padding smaller arms with sales reads. The unchanged 100 ms read-start lateness gate, matched complete-cut SQL checks, durable publication events, recovery, first cold update, compaction, deletion and bounded post-drain storage remain enforced. Actual snapshot targets and starts are retained. Same-phase 5 Hz sampling can coalesce cuts.

```sh
python3 -u scripts/benchmark_native_overlap.py --snapshot-rate 5 --binary /private/tmp/rs106-merged-release/release/rockstream > /private/tmp/ms106-read5-ordinary.jsonl 2> /private/tmp/ms106-read5-ordinary.stderr
python3 -u scripts/benchmark_native_overlap.py --snapshot-rate 5 --binary /private/tmp/rs106-merged-instrument/release/rockstream --compaction-decoder /private/tmp/ms106-f0a-source/target/debug/examples/compaction-transitions --capture-output /private/tmp/ms106-read5-instrumented-spools --decoder-source-commit f0a47a9fda73331f54ad135092b0d9fcafd4c3aa --decoder-build-command 'cargo build -p rock-cli --locked --offline --example compaction-transitions' > /private/tmp/ms106-read5-instrumented.jsonl 2> /private/tmp/ms106-read5-instrumented.stderr
```

The archive contains one directory and metadata sidecar per instrumented arm. To replay one arm after extracting it into a new directory, supply the decoder the arm directory and its metadata `last` value. For example, the first arm had 37 revisions.

```sh
replay_dir=$(mktemp -d /private/tmp/rs106-replay.XXXXXXXX)
tar -xzf evidence/ms106/read5-instrumented-spools.tar.gz -C "$replay_dir"
/private/tmp/ms106-f0a-source/target/debug/examples/compaction-transitions "$replay_dir/ms106-read5-instrumented-spools/rep-0-unrelated-0-results-1" 37
```

Recompute the [per-repetition report](read5-results.md) from the retained JSONL with `python3 evidence/ms106/read5-summarize.py`.

Ordinary timing has no spool capture. Instrumented timings include synchronous capture overhead and must be analyzed separately. Commit-to-first-observed-correct-batch latency includes 5 Hz sampling, PostgreSQL timestamp precision and observed clock uncertainty. It is not earliest possible visibility. Trace receipt is a separate upper bound and adds event overhead. Object classes identify paths, not causal internal tasks. Request/response payload bytes omit HTTP headers, physical TCP bytes and incomplete transfers. Status histograms include expected 304/404 responses.

The incomplete 10 Hz instrumented matrix, its schedule failure and subsequent diagnostics remain in [the prior evidence](instrumented-partial.md). This additional local synthetic profile does not erase those observations or establish cloud-provider or production qualification.
