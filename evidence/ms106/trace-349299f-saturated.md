# MS-106 deterministic trace saturation control

On arm64 macOS, the local process test used PostgreSQL 18.7, digest-pinned disposable Silo and source commit `349299f38693b0c12510fe7bcd321c99fc9a5806`. The debug binary was built with `test-publication-gate` and had SHA-256 `f78c8f73402d497cc8188e78910a7aa5f370a1afe934c83b3f8df947a8f3d058`.

```sh
python3 -Bu scripts/check-native-overlap.py --binary /path/to/rockstream --trace
```

The script SHA-256 was `6cf7fb166139c7045edd746d4c957f7a587f91a27a4fbb2b8ce93e9448693715`. The command exited 0. The [raw log](trace-349299f-saturated.log) has SHA-256 `61c2aec01396bfd0c1f0c4612be0bcb7dfc2196c548a07b797e5c10568f371fd`.

A separate nonblocking datagram sender filled the actual trace receiver until the operating system refused further sends. With stderr also full, the test submitted one source transaction and required bounded worker refusal. It checked the source confirmed cut, verified that the receiver remained full and contained only the synthetic fill messages, and performed source-disconnected inspection of the exact source identity, cut, sequence and five PostgreSQL-oracle results before resuming. Missing and disappearing receivers, real duplicate redelivery, the before-durability gate and subsequent correct updates were also checked.

The [earlier trace runs](trace-349299f.md) preserve a failed harness schedule and the corrected initial control. The [prior recovery control](trace-349299f-verified.md) is superseded by this explicit saturation control. This local observation is scoped to the named source and must be repeated where required on the integrated candidate.
