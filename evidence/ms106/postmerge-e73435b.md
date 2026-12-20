# Local post-merge process checks at e73435b

All five commands exited 0 against clean detached source `e73435b0c06735c18e5907fd5db1e73ee3242398`, tree `6be7e728811596bf285f8f1253348ee36c19ce82`. The debug binary was built in that checkout with `cargo build -p rock-cli --locked --offline --features test-publication-gate`. Binary SHA-256 was `ad380c5acf60b7706193c2042eedcbf3ad769c8bf15213cf561e887b906b7ec8`.

The environment was arm64 macOS, Rust 1.100.1, native PostgreSQL 18.7 and digest-pinned disposable Silo. Each replacement worker used fresh HOME and temporary directories. The harness drained the object endpoint and waited for predecessor PostgreSQL sessions before handoff.

Run from the named clean source checkout:

```sh
python3 -Bu scripts/check-native.py --binary target/debug/rockstream
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --modes
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --capacity
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --trace
```

All scripts came from the same merged commit. The inherited script SHA-256 was `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`, overlap script `4e7cf73a2cbb07aab2f105bbc0314bbf00b8d36bdfa697ea0c0eb9eb4ead6056`, Silo helper `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`, SQL-oracle helper `b9574826674d8e7e00b6ea13c18b0c2308c855024313051fc3d58c6e6661a082` and mode negative-control test `abf9c73ba56396f3b826d5c370064acece76dcf4fe57a99f7d3fa905d7889bae`.

- [Inherited MS-105 log](ms105-final-e73435b.log), SHA-256 `b65290d2bd6bd7b13367515b3761dcfeade279661bd9610ee146d0dd566eb942`.
- [One- and two-result log](modes-final-e73435b.log), SHA-256 `c68fff306d79d4c25deedc7f33c73ab19f7c53dd68d556b30063af60896cc4aa`. Both modes exercised interrupted commits, duplicate UPDATE redelivery and requested feedback, delayed and lost uploads, drained handoff, group freeze/reversal, pin expiry, cold continuation and failed-deletion recovery.
- [Capacity log](capacity-final-e73435b.log), SHA-256 `950df8ef93e003e00a161e74fb924b2a8f507ca850555d215412b7d6e424d197`. The 128 escaped-region pinned read, cold inspection and next update passed. Peak worker RSS was 35,078,144 bytes.
- [Five-result fault log](fault-final-e73435b.log), SHA-256 `383a0e5821e7bcabc0a5fede82c84f0e72b5334d7698039f418be1d2cf3eac95`. It covers interrupted commits, actual PostgreSQL redelivery, delayed and lost uploads, all five SQL results at recovered cuts, both R3 overflow signs, initial failure, wrong mode and failed-delete recovery.
- [Trace log](trace-final-e73435b.log), SHA-256 `438f6a6f3b2550c2c02b7f34be7381ad3b2527de1ef9859287e799fa56e3e0c4`. It covers deterministic receiver saturation, full stderr, object-only recovery, missing and disappearing receivers, the durability gate and duplicate suppression.

These observations apply to the named revision and local configuration. They do not qualify a cloud provider, cross-host ownership or production deployment.
