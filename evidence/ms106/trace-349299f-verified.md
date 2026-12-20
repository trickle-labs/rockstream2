# MS-106 strengthened trace recovery control

Source `349299f38693b0c12510fe7bcd321c99fc9a5806` was built in debug mode with `test-publication-gate`. The binary SHA-256 was `f78c8f73402d497cc8188e78910a7aa5f370a1afe934c83b3f8df947a8f3d058`. The test script SHA-256 was `feb377c84f55a61d5b1cd406b5f234fb89546a9fd67e988693b32d4c23f9ee12`.

```sh
python3 -Bu scripts/check-native-overlap.py --binary /path/to/rockstream --trace
```

The command exited 0 on arm64 macOS with disposable PostgreSQL 18.7 and digest-pinned Silo. The [raw log](trace-349299f-verified.log) SHA-256 is `a425e94a3262a9e7f292b870ea2503f6c99085549971c57c6e7d7f48de5657d9`.

The test checks no trace before remote durability, an exact trace after recovery and feedback, and no duplicate trace for a real redelivery. It fills a Unix datagram receiver and stderr, waits for bounded refusal, checks the PostgreSQL confirmed cut, then starts inspection without source configuration and compares object-only source identity, sequence, cut and all five results to independent PostgreSQL queries. It checks a missing receiver and an actively disappearing receiver with full stderr, and verifies recovery and a subsequent update after each failure.

The [earlier trace control](trace-349299f.md) records the initial invalid redelivery schedule and its corrected run. These are local candidate observations. Repeat applicable checks on the final integrated revision.
