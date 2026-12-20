# Post-merge retry notification controls

This is focused post-merge verification of `67393ea5af9ff1dbbde65bb5b246b20ccf65bd0d`, tree `11c2d642727e0a52c5d4b31809143940e9deb462`. The detached source checkout `/private/tmp/ms106-postmerge-67393ea` was clean before and after the run. The debug executable was freshly built from that checkout and has SHA-256 `51745d2853efaa2e63a5aef0d204c5a7ed36a30d95cda12389ec045bb52d2686`. Disposable PostgreSQL 18.7 and Silo fixtures were used.

Commands from that checkout:

```sh
cargo build -p rock-cli --locked --offline --features test-retry-notifications
cargo test -p rock-cli --locked --offline --features test-retry-notifications retry_notifications
PYTHONPYCACHEPREFIX=/private/tmp/ms106-postmerge-pycache python3 -m unittest discover -s scripts -p test_native_retry_notifications_control.py
python3 -Bu scripts/check-native-retry-notifications.py --binary /private/tmp/ms106-postmerge-67393ea/target/debug/rockstream
```

All four commands exited 0; five focused Rust tests and three Python controls passed. The live process control checked zero notifications without fault and one object notification for a same-key manifest 503→200, while stderr was full and blocking. The persistent 503 case recorded eleven attempts and an `Authority::open deadline` at 12.013 seconds. The final notification count is unavailable for a terminating worker. All three cases checked exact object-only recovery, unchanged feedback and a subsequent PostgreSQL SQL-checked update. Raw logs do not preserve SQL oracle rows for independent replay. No general stdout-blocking, transport cancellation or competing-writer claim follows from this test.

SHA-256:

- `build.log`: `b1284aee85cad3d1dbbc777c414a46ca15213e9eea6f24af2044ccf7a0bbef69`.
- `rust.log`: `024654b9835a794b413a2d280a7d2c9ce24ea034cb60425438d63bc51d39cc16`.
- `python.log`: `0cf592eaf548c1701231947a92c700857aeb9eaea3c6783b840e02f9b984f6c8`.
- `control.log`: `dd3a4058cd56340031f412c4d1e47ad3850d0ba577a9f4e8d258c9c8ef0e1c3e`.
- `scripts/check-native-retry-notifications.py`: `796080662df7f23bf0911381e2cefb9493d16649847f507734e1928eda6bdade`.
- `scripts/test_native_retry_notifications_control.py`: `b6628631317c7509fad3c83ac2bddc5ad68d1de4bae255e6f0a435c1ab25f8da`.
- `scripts/native_silo.py`: `4bfda490c5ce333cfda462dce1a9bd53020def4aab6d6c28a8613b0a3e16b617`.
- `scripts/check-native-overlap.py`: `4e7cf73a2cbb07aab2f105bbc0314bbf00b8d36bdfa697ea0c0eb9eb4ead6056`.
- `scripts/check-native.py`: `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`.
- `scripts/benchmark_native_overlap.py`: `dc4df1fa4a47bcb157c45d448c430bb1039dd61af63f3bee299a22028f63587a`.
