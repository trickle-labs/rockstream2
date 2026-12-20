# Retry-profile schedule diagnosis

The [predeclared diagnostic](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7895303536) used [source `1e96d363cfdffa302007c985736570f587722de8`](https://github.com/trickle-labs/rockstream2/tree/1e96d363cfdffa302007c985736570f587722de8) and ran three trials of the original failed fixture using opt-in binary SHA-256 `1bc40cd1961a59410729b66d867446e70a5f06f4f8cac47ac46e9b28286dc418`. All three passed the unchanged 100 ms snapshot-start guard; the process exited 0 and stderr was empty. The [archive](retry-schedule-diagnosis.tar.gz) SHA-256 is `00c6f0f635b0e3ec1c65834b7a85cebdbf0986134a88babdd21fd04473abaeb1`; [stdout](retry-schedule-diagnosis.stdout) SHA-256 is `81e544fc820f4df38201e08d0cf867c240a208db68d5a9155f5068f83e7cbd54`.

Run from a checkout of that exact diagnostic source:

```sh
ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS=confirmed PYTHONDONTWRITEBYTECODE=1 python3 -u scripts/diagnose_native_retry_schedule.py --binary /private/tmp/ms106-retry-notify/target/release/rockstream --failure /private/tmp/ms106-retry-profile.stderr --output /private/tmp/ms106-retry-schedule-diagnosis > /private/tmp/ms106-retry-schedule-diagnosis.stdout 2> /private/tmp/ms106-retry-schedule-diagnosis.stderr
```

Recorded maximum read-start lateness was 15.596, 14.162 and 12.812 ms respectively. Command and boundary timings are kept only as failure context, so no per-command timings were retained in these passing trials. The additional clock calls perturb the workload. A miss would capture context before executor teardown, which can wait for the current producer to finish its 96-item window; no later trial starts after a miss.

The original failure did not recur, and its lateness, stage and cause remain unknown. These three passes do not replace the [failed acceptance arm](retry-notification-partial.md), complete the retry-notification matrix, or establish production readiness. The diagnostic samples scheduled notifications only, not all retry classes, and may omit events or accounting loss after the last sample.
