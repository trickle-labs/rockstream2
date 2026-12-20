# Incomplete instrumented comparison at f0a47a9

The instrumented comparison exited 1 after seven complete arms. The eighth arm, repetition 1 with zero unrelated pairs and two results, failed the frozen 10 Hz snapshot schedule assertion. The [raw stderr](instrumented-partial.stderr) does not report lateness or the failed window, so the cause is not established. [Raw JSONL](instrumented-partial.jsonl) contains the metadata and seven completed arms. The [lossless spool archive](instrumented-partial-spools.tar.gz) includes their compaction metadata and the incomplete eighth spool. Do not treat this as a complete 18-arm comparison.

Runner source `b4027aec71e4fda457336cd693c139ea7ae3356e`, benchmark script SHA-256 `b9574826674d8e7e00b6ea13c18b0c2308c855024313051fc3d58c6e6661a082`, proxy SHA-256 `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`. Instrumented binary source `f0a47a9fda73331f54ad135092b0d9fcafd4c3aa`, SHA-256 `a355f1329a29e24f0be0479cda7441cf83d774d879ef7f28a59c2f8cfddfc4d6`. Decoder built from clean f0a source using `cargo build -p rock-cli --locked --offline --example compaction-transitions`, SHA-256 `210a45143c1686a527543ef1ae052b6f6e806bd56905cea8a503660c36c00a21`.

```sh
python3 -u scripts/benchmark_native_overlap.py --binary /private/tmp/rs106-merged-instrument/release/rockstream --compaction-decoder /private/tmp/ms106-f0a-source/target/debug/examples/compaction-transitions --capture-output /private/tmp/ms106-f0a-full-spools --decoder-source-commit f0a47a9fda73331f54ad135092b0d9fcafd4c3aa --decoder-build-command 'cargo build -p rock-cli --locked --offline --example compaction-transitions' > /private/tmp/ms106-f0a-instrumented.jsonl 2> /private/tmp/ms106-f0a-instrumented.stderr
```

SHA-256 values are `3df5a35b76d63b296297f9f9896e41c49d4c77bdcb4257da8eff2f643b91c446` for JSONL, `88292374ed1091eda533ecfd6363d55acfe2e706bdd161ce4c13f986808a89e9` for stderr and `9d1b30fa9db3eee4e16c30bd4f176760334fda961a13f04945779ce6c2055b22` for the archive. These are synthetic local observations and do not qualify a production engine.
