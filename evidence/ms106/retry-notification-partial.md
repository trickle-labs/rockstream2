# Partial retry-notification comparison

The [predeclared 18-arm profile](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7894797177) exited 1 on repetition 0, eight extra pairs, five results. The five preceding arms completed; the failed arm produced no result, so its retry notification counts are unavailable. The traceback identifies the unchanged 100 ms snapshot-start guard but does not record the actual lateness or cause. It is not evidence of an engine failure, and no cause is established. The remaining 12 arms were not attempted in this run.

The [raw JSONL](retry-notification-partial.jsonl) SHA-256 is `ec71158947eda5cce283ec6875cb4fdb339d513abe729a43d3c1ea34b70ba6c8`; the [traceback](retry-notification-partial.stderr) SHA-256 is `bd660d4f20455386d7680fa0feef4b1cc51eeb8ae99747642f007179f85ba9cd`. The runner was `3d4e690e4919af6f8ac311dc31459d97bef348c7`, release binary SHA-256 `1bc40cd1961a59410729b66d867446e70a5f06f4f8cac47ac46e9b28286dc418`. The header records local host, Python and PostgreSQL versions.

```sh
ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS=confirmed PYTHONDONTWRITEBYTECODE=1 python3 -u scripts/benchmark_native_overlap.py --snapshot-rate 5 --binary /private/tmp/ms106-retry-notify/target/release/rockstream > /private/tmp/ms106-retry-profile.jsonl 2> /private/tmp/ms106-retry-profile.stderr
```

All sampled object and multipart scheduled-notification counters in the five completed arms were zero. These samples do not cover events after each final sample or process exit, and their separate relaxed atomic reads do not constitute an atomic cross-counter cut. They do not count completed retries, network-layer retry attempts or independently rescheduled maintenance work. The failed run is retained and must not be retried into green. The original 5 Hz comparison, prior 10 Hz miss and production qualification limits remain separate.
