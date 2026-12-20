# Previously unattempted retry-notification arms

The [predeclared wrapper](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7894955873) at `382d0f68883b1ecff8731183f54b6b9c58492569` ran the 12 previously unattempted rep 1/2 × extra-pair 0/8 × result-count 1/2/5 arms once each. It exited 0; [stdout](retry-notification-remaining.stdout) records 12 passes and [stderr](retry-notification-remaining.stderr) is empty. The [archive](retry-notification-remaining.tar.gz) retains the manifest and all per-arm JSON records; its SHA-256 is `63e586f8f6248daea5169b752ec5466621b52eaed8aa16f22c6bc14175e53b61`. Stdout SHA-256 is `9408dbfd9f1abbe10be2631970d292b950618c3bd322573bd21e275ac889d591`.

```sh
ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS=confirmed PYTHONDONTWRITEBYTECODE=1 python3 -u scripts/benchmark_native_retry_remaining.py --binary /private/tmp/ms106-retry-notify/target/release/rockstream --prior /private/tmp/ms106-retry-profile.jsonl --failure /private/tmp/ms106-retry-profile.stderr --output /private/tmp/ms106-retry-remaining > /private/tmp/ms106-retry-remaining.stdout 2> /private/tmp/ms106-retry-remaining.stderr
```

All sampled scheduled-object and multipart notification counters were zero in these 12 arms and the [five earlier completed arms](retry-notification-partial.md). The original rep 0 / eight extra pairs / five results arm failed the unchanged snapshot-start guard and remains missing; its counter, lateness and cause are unknown. This is 17 sampled arms plus one retained failure, not a complete successful matrix.

Counters identify scheduled notifications, not completed retries or all retry layers, and do not classify individual operation or key. Their separate relaxed atomic samples are not an atomic phase cut; events or accounting loss after the last sample or process exit are unobserved. The release binary and source identity are recorded in the partial run and archive manifest. These local synthetic observations do not establish production readiness, and the earlier 10 Hz miss remains unresolved.
