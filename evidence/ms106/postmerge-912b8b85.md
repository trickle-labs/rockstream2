# Local post-merge process checks at 912b8b85

All five commands exited 0 against clean detached source `912b8b85d36f5e31416cdfcabed5f99a83cc7494`, tree `529c3421263e6d2d48ae93f7bc41f2158d6b906f`. The debug binary was built in that checkout with `cargo build -p rock-cli --locked --offline --features test-publication-gate`. Binary SHA-256 was `c7431d47724e0d9827fe185b00ba4bb9290230ec53f99381151169141b68f48c`.

The environment was arm64 macOS, Rust 1.100.1, native PostgreSQL 18.7 and digest-pinned disposable Silo. Each replacement worker used fresh HOME and temporary directories. The harness drained the object endpoint and waited for predecessor PostgreSQL sessions before handoff.

Run from the named clean source checkout:

```sh
python3 -Bu scripts/check-native.py --binary target/debug/rockstream
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --modes
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --capacity
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream
python3 -Bu scripts/check-native-overlap.py --binary target/debug/rockstream --trace
```

All scripts came from the same merged commit. The inherited script SHA-256 was `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`, overlap script `4e7cf73a2cbb07aab2f105bbc0314bbf00b8d36bdfa697ea0c0eb9eb4ead6056`, Silo helper `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`, SQL-oracle helper `2eb2ca76030818f08fbceebf46bf9f11ee1af3c0771a01f6cbcbd089aa356d4f` and mode negative-control test `abf9c73ba56396f3b826d5c370064acece76dcf4fe57a99f7d3fa905d7889bae`.

- [Inherited MS-105 log](ms105-final-912b8b85.log), SHA-256 `73a13fcfad0d35d241314645553aa59334843cfc76a5316f5b3ea68e8afa5cd5`.
- [One- and two-result log](modes-final-912b8b85.log), SHA-256 `198f3c29a414c4ab8d656e5e82bacd6855a3e476637f116a0ec186608a8a215d`. Both modes exercised interrupted commits, duplicate UPDATE redelivery and requested feedback, delayed and lost uploads, drained handoff, group freeze/reversal, pin expiry, cold continuation and failed-deletion recovery.
- [Capacity log](capacity-final-912b8b85.log), SHA-256 `4c0e52575ec751b8d437b66ef92628b3c4ac6aeea5f800c51e5e6c4ab4644f7f`. The 128 escaped-region pinned read, cold inspection and next update passed. Peak worker RSS was 35,389,440 bytes.
- [Five-result fault log](fault-final-912b8b85.log), SHA-256 `dd555af6d607dece7917b0b5163312bd8f83abdab53291fdaab4e905b2e30387`. It covers interrupted commits, actual PostgreSQL redelivery, delayed and lost uploads, all five SQL results at recovered cuts, both R3 overflow signs, initial failure, wrong mode and failed-delete recovery.
- [Trace log](trace-final-912b8b85.log), SHA-256 `5312953b063320e3ed07b5f38fb4e445f3a5181104fef1fc6fd270c02cfe78a1`. It covers deterministic receiver saturation, full stderr, object-only recovery, missing and disappearing receivers, the durability gate and duplicate suppression.

These observations apply to the named revision and local configuration. They do not qualify a cloud provider, cross-host ownership or production deployment.
