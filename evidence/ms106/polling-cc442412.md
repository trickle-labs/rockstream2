# MS-106 publication polling counterexample

Synthetic, private fixture. Candidate source `cc442412`, ordinary release binary SHA-256 `eb33549687d7ab85a9412a74614d08aae08ffafc20c08c0be90eba7131c40d8b`. Driver at `300bdfa4`.

```sh
python3 -u scripts/benchmark_native_overlap.py --binary /private/tmp/rs-five-impl/target/release/rockstream > /private/tmp/ms106-cc442412-class-release.jsonl 2> /private/tmp/ms106-cc442412-class-release.stderr
```

The process exited 1. [Raw records](polling-cc442412.jsonl) contain the header and completed one- and two-result arms for repetition 0 with zero unrelated pairs. The [error](polling-cc442412.stderr) records a later arm where 10 snapshots per second observed only 95 of 96 complete cuts. The failed arm did not emit a result record, so its identity cannot be established from these logs. This is a benchmark observation failure. It does not establish a product result error. The result must not be used as passing comparison evidence. A subsequent reviewed trace reports every durable publication cut and retains snapshot reads as sampled correctness checks.
