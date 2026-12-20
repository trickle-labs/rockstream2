# MS-106 post-merge process checks at 5bee66e

All four commands exited 0 against clean detached source `5bee66e8565719e3927050ac88342be74e286642`, tree `c5464ed85a7b8850f0fe154175881d451df704be`. The debug binary was built in that checkout with `cargo build -p rock-cli --locked --offline --features test-publication-gate`. Binary SHA-256 was `2e37e463eecc4e829fd599304fd85099e78c21914ec3ee528e963c81bc4e0034`.

The environment was arm64 macOS with native PostgreSQL 18.7 and digest-pinned disposable Silo. Each replacement worker had a fresh HOME and temporary directory. Before replacement the harness drained the object endpoint and waited for prior PostgreSQL sessions to exit.

Run all commands from the exact merged source checkout:

```sh
python3 -Bu scripts/check-native.py --binary target/debug/rockstream
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --capacity
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --trace
```

The inherited process script SHA-256 was `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`; the overlap script was `6cf7fb166139c7045edd746d4c957f7a587f91a27a4fbb2b8ce93e9448693715`. The merged Silo helper SHA-256 was `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`, and the SQL-oracle benchmark helper was `fc72d7e244bc2d8862237fb3d711585a052f75d997dbde242e6a69a9ee482c30`.

- [Inherited MS-105 raw log](ms105-final-5bee66e.log), SHA-256 `e9daca86cce79a01e232afadceac90862a2a02b24a66e2d3a9b8bbffd54772d2`.
- [Capacity raw log](capacity-final-5bee66e.log), SHA-256 `4336455e5a609d33375dcdf4ad44110e933dc4b76a7e0e6d25a84b981e6ebf8e`. The 128 escaped-region pinned read, cold inspection and next update passed. Peak worker RSS was 34,832,384 bytes.
- [MS-106 fault raw log](fault-final-5bee66e.log), SHA-256 `981fca61472936d2bd86deb2618e5801210b4876055afdfa288ac49109c205e9`. It covers interrupted commits, actual duplicate UPDATE redelivery and requested feedback at the prior durable cut, delayed and lost uploads, all five SQL results at recovered cuts, both R3 overflow signs, initial failure, wrong mode and failed-delete recovery.
- [Trace raw log](trace-final-5bee66e.log), SHA-256 `32406b44bf5d57dacd95787965d72dbbfe8aa59c3d5aaaf924cb7a3b30d7178f`. It covers deterministic receiver saturation, full stderr, object-only recovery, missing and disappearing receivers, the durability gate and duplicate suppression.

These observations apply to the named implementation and local configuration. They do not qualify a cloud provider, cross-host ownership or production deployment.
