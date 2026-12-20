# Local Silo accounting controls

On the synthetic local fixture, both commands exited 0 using proxy source `4ffa583f` and digest-pinned Silo. The short-upload control script was added in `9ff43e5b` and its SHA-256 was `7360634dd320a2dc36f14a12fdcf549b94bef5fd4dac9b4c7f760b2494549464`.

```sh
python3 scripts/check-native-silo-metrics.py
python3 scripts/check-native-no-retry.py /private/tmp/ms106-merged/target/debug/rockstream
```

The first [raw log](silo-status-partial-live.log) reports real PUT, GET 200/404, LIST and DELETE from a snapshot taken before the short upload. The successful command includes an assertion that a raw socket PUT closed after three of four declared bytes increments the incomplete-request counter. The second [raw log](silo-503-live.log) records one initial LIST 503, one failed request and worker exit 1. The exact merged source was `183ef21b6c4ae0c9b14582019e2576d2390a0b46`. The binary SHA-256 was `89852647c263dd59bb42b60667921723e8d6ae3c6064e68e7fc677582ce532df`.

These controls do not measure physical TCP or prove retry behavior for other operations. A downstream write failure is tested with a controlled Python stub, not a live peer reset.
