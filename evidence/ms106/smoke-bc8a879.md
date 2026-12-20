# Five-result post-merge smoke at bc8a879

A clean detached checkout of `bc8a879bad7a255638149dc03fe4d39c6b5963d3`, tree `f82574def5e22577f55d77461723aab0501e4974`, supplied the runner and binary. The ordinary release binary was built with `cargo build -p rock-cli --release --locked --offline`. Its SHA-256 was `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`. This is the same binary hash recorded for the preceding first-update measurements.

On arm64 macOS with Rust 1.100.1, Python 3.9.6, native PostgreSQL 18.7 and digest-pinned disposable Silo, the following checks exited 0. The fixture checks the PostgreSQL server version; `pg_config --version` in the raw header reports tooling version.

```sh
# Run from a clean checkout of the named source.
cargo build -p rock-cli --release --locked --offline
PYTHONDONTWRITEBYTECODE=1 python3 evidence/ms106/smoke-bc8a879.py "$PWD" target/release/rockstream
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s scripts -p test_benchmark_native_overlap.py
python3 evidence/ms106/check-cold-report-bc8a879.py "$PWD"
```

The [raw smoke output](smoke-bc8a879.jsonl) has SHA-256 `242cf01ee8224f93ce0c657aac695983c59b88a8e284763de25f8443504f5d74`. The [wrapper](smoke-bc8a879.py) SHA-256 was `bc6c89d6aed5f704d3281df6ba6da05b4b3e038267dd517af5f005fffd159fda`, and the merged workload runner SHA-256 was `292bab301b341083910b511beb693a1498150a5f2c256c2a8f279c3bbd712f66`. The [offline test log](smoke-tests-bc8a879.log), SHA-256 `4f60a2c9ce1ab522f198755170677b9bc93b112d593440a20c133acad2719394`, shows 13 passing tests. The [report reconstruction checker](check-cold-report-bc8a879.py), SHA-256 `42da70f600ef5f825a2e5da548890c47cb45ae05920589ec53d710d4125d5d30`, confirmed all 18 rows in the retained first-update table match its JSONL records.

This single five-result arm used no extra pairs and processed 288 transactions in three 96-transaction windows at 5/s, followed by a fresh-worker replacement and a distinguishing first update verified against PostgreSQL. Cold ready took 0.1982 seconds. The first update took 138.425 ms from PostgreSQL commit through feedback and completed SQL-oracle verification. The raw run includes three windows and detailed operation counts. Total wrapper elapsed time was 90.188 seconds.

The recovered results were read before that first update. The reported duration includes feedback polling, driver and serial SQL-oracle work; it is not an untouched-cache or pure engine latency. The JSON records retain cuts and times, not complete oracle rows, so they do not support independent offline replay of SQL results. A single arm does not replace the full comparison, resolve the earlier 10 Hz miss or qualify production.
