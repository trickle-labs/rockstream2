# Admin retry notification control

Protocol predeclared at https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7894675294. Two independent reviewers cleared the pre-run harness at `447dcb20f04d048513c9e1b571f0b8eb86c07f9b` after correction of blocking-stderr and capture-bound findings. The three helper tests and Ruff passed, including a subprocess negative control confirming that a write to the filled blocking diagnostic pipe does block.

The candidate native source was `3d4e690e4919af6f8ac311dc31459d97bef348c7`, tree `c983c19631b6373f731bafd3e714c0c2c01781ed`. The debug binary with `test-retry-notifications` feature was `/private/tmp/ms106-retry-notify/target/debug/rockstream`, SHA-256 `5db15b75159380641ddb846f3a66c36afe134795bb192b987cb0e8911a3bf5ea`. The fixture uses disposable PostgreSQL 18.7 and Silo.

```sh
python3 -Bu scripts/check-native-retry-notifications.py --binary /private/tmp/ms106-retry-notify/target/debug/rockstream
```

The command exited 0. No fault yielded one successful manifest GET and zero object and multipart scheduled notifications. One transient 503 followed by a 200 at the same key yielded one object and zero multipart scheduled notifications; the worker progressed and exited with a 65,536-byte full, blocking stderr pipe left unread, and its contents were unchanged. Persistent 503 yielded twelve same-key attempts and the Authority open deadline at 12.018 seconds. That terminating process cannot provide a final stats response, so its notification count is unavailable, not zero. Each case drained the previous worker, checked exact object-only recovery, source feedback and the next transaction against PostgreSQL SQL. The full ordered request paths and cuts are in [the raw log](retry-notifications-447dcb20.log). This control does not establish stdout-blocking behavior, general transport cancellation or competing-writer fencing. Its SQL oracle rows are not retained for independent offline replay.

- Raw log SHA-256: `9c581a40f92bc9da6605351423a01c4768bab843a02d2f88448384f4ded72d77`.
- Harness SHA-256: `796080662df7f23bf0911381e2cefb9493d16649847f507734e1928eda6bdade`.
- Helper test SHA-256: `b6628631317c7509fad3c83ac2bddc5ad68d1de4bae255e6f0a435c1ab25f8da`.
