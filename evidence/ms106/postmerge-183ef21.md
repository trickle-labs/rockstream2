# Post-merge local process checks at 183ef21b

All four commands exited 0 against clean detached source `183ef21b6c4ae0c9b14582019e2576d2390a0b46`, tree `8201814bc206fc71e274ea796e99123ad31f3ccb`. The debug test-gated binary was built by `cargo build -p rock-cli --locked --offline --features test-publication-gate`. Its SHA-256 was `89852647c263dd59bb42b60667921723e8d6ae3c6064e68e7fc677582ce532df`. The binary was available for independent hashing at `/private/tmp/ms106-merged/target/debug/rockstream`.

The environment was arm64 macOS, native PostgreSQL 18.7 and digest-pinned disposable Silo. Each worker had a fresh HOME and temporary directory. Before handoff the harness drained the object endpoint and waited for prior PostgreSQL sessions to exit.

```sh
# From the merged source checkout.
python3 -Bu scripts/check-native.py --binary /absolute/path/to/rockstream
# From the frozen harness checkout at 828a638255f86ceb17ddd2f087a2d14583003d97.
python3 -Bu scripts/check-native-overlap.py --binary /absolute/path/to/rockstream --capacity
python3 -Bu scripts/check-native-overlap.py --binary /absolute/path/to/rockstream
python3 -Bu scripts/check-native-overlap.py --binary /absolute/path/to/rockstream --trace
```

The inherited script SHA-256 was `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`. The frozen overlap script was `6cf7fb166139c7045edd746d4c957f7a587f91a27a4fbb2b8ce93e9448693715`, its Silo helper `2132603ae3a16d96ccd681e5a29a3dc5c208e8349837c94ba7881b365ea525bc`, and benchmark SQL-oracle helper `028f66c7f1cab2324064051697f7b345718eca15eff6a4222915b677d0244c13`.

- [Inherited MS-105 raw log](ms105-postmerge-183ef21.log), SHA-256 `dce0d15c3e8ecd87831363c6b39cceb76f855046bb7d8402126142646047f47e`.
- [Capacity raw log](capacity-postmerge-183ef21.log), SHA-256 `7a69faf79fbf7c0a7d03175c2c33d84b762c3076f43529d4500f4c5b944fc1f6`. The 128 escaped-region pinned read, cold inspection and next update passed. Peak worker RSS was 34,766,848 bytes.
- [MS-106 fault raw log](fault-postmerge-183ef21.log), SHA-256 `56f601cfdb5e7e61285b09f3c30003fcd177efeba1ef5e83302eadd8d3fedde6`. It covers interrupted commits, duplicate UPDATE redelivery and requested feedback at the prior durable cut, delayed and lost uploads, all five results at recovered cuts, both R3 overflow signs, initial failure, wrong mode and failed-delete recovery.
- [Trace raw log](trace-postmerge-183ef21.log), SHA-256 `4f17564cd8d13b27f709d67caa87a1ac6540732ebb20deeac70a71b90be10f41`. It covers deterministic receiver saturation, full stderr, object-only recovery, missing and disappearing receiver, the durability gate and duplicate suppression.

These observations apply to the named implementation and local configuration. The harness is on a separate, not-yet-merged branch. Repeat applicable checks after the harness and any further implementation changes are integrated. This is not cloud-provider, cross-host or production qualification.
