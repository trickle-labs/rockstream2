# MS-106 local process evidence at cc442412

The test binary was built from `cc4424124ecbe7ae148c30f56eade732a6f4c55f` using `cargo build -p rock-cli --locked --offline --features test-publication-gate`. Binary SHA-256 was `c814e134d2dd9aef1ab86846dbabf1d1ba57b9aef45e55b4e387ee9c53e6fc91`. The script SHA-256 was `4f4548975df07ff265223c4ae1836ebf003c46de19adbaa3d7f8f0f0a0254916`.

On arm64 macOS with disposable PostgreSQL 18.7 and digest-pinned Silo, the following commands each exited 0:

```sh
python3 -Bu scripts/check-native-overlap.py --binary /path/to/rockstream --capacity
python3 -Bu scripts/check-native-overlap.py --binary /path/to/rockstream
```

[Capacity log](capacity-cc442412.log) SHA-256 `f2c166f072d79b12fdb4b40990ba3c116b5cfc4a233ebd8cd314c353460584ad` covers 128 distinct 32-byte escaped regions, pinned reads, local-state loss and a cold sign change. Its peak worker RSS was 35,291,136 bytes.

[Fault log](fault-cc442412.log) SHA-256 `021aa67556979e2da084df20b427affab856e749dc8ce4832b2693317bc1acd7` covers interrupted commits, duplicate feedback, delayed and lost uploads, PostgreSQL result oracles at recovered cuts, positive and negative R3 overflow, failure provenance through reversal and inspection, initial R3 failure, wrong-mode refusal and failed-deletion pressure with recovery. All replacement processes used fresh HOME and temporary directories, and the predecessor endpoint and source sessions were drained.

These observations cover this local development configuration and this exact source. They do not qualify production or cross-host ownership. Applicable evidence must be repeated on the merged candidate.
