# MS-106 local process evidence

Source commit `2f4f9d10628f32818c6da6297b0bef46bdd7e335` was built with `cargo build -p rock-cli --locked --offline --features test-publication-gate`. The test binary SHA-256 was `6558b9a0bd8b8bf86c8dfc2145465c77fdb12910496061bafabba0d90408ed9b`. The synthetic fixture used native PostgreSQL 18.7, the digest-pinned Silo in `scripts/native_silo.py`, and fresh process HOME and temporary directories on arm64 macOS.

Both commands exited 0:

```sh
python3 -Bu scripts/check-native-overlap.py --binary /path/to/rockstream --capacity
python3 -Bu scripts/check-native-overlap.py --binary /path/to/rockstream
```

[Capacity log](capacity-2f4f9d10.log) SHA-256 `9e871a14ccc30cd8aa4b8f7670fc1fb05ee820938d6afe82acf76a9211fc91e6`. [Fault log](fault-2f4f9d10.log) SHA-256 `84ad6e064f23e0e1b52b0c97660c472078739b4888dad6e18ca8202ac796326a`. The script contents used for these runs have SHA-256 `4f4548975df07ff265223c4ae1836ebf003c46de19adbaa3d7f8f0f0a0254916`.

The capacity case checked 128 distinct regions with 32-byte escaped names, a pinned read, inspection on empty local state and a cold sign change. The full suite checked original PostgreSQL queries on five results at selected cuts, durable-write interruptions, actual duplicate feedback, delayed and lost uploads, positive and negative R3 overflow, frozen provenance through reversal and inspection, initial R3 failure, wrong-mode refusal, and failed-deletion pressure with recovery. Endpoint drain and absent prior PostgreSQL sessions were enforced before replacement. The peak worker RSS in the capacity case was 35,274,752 bytes; this is a sample, not an enforced process memory limit.

Earlier harness attempts failed because the fixture lacked order 104, then because another local test held the owner port. A provisional capacity run failed because the inherited test reader truncated the larger inspection response. The harness now constructs the required fixture and uses a bounded 2 MiB inspection reader. Those failures do not establish passing evidence for their original runs.

These local tests do not qualify cloud providers, cross-host fencing, production scale, or all possible faults. The full MS-105 process suite and comparative measurement acceptance are separate.
